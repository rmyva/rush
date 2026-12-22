package runopts_test

// Fork patch (runopts): end-to-end tests for the shared run-input
// conveniences (--until-review-pass retry loop, --prompt-file ordering,
// --system-prompt-include persistence) through the REAL `rush run` RunE
// against a local fake openai-compat provider. Same fixture pattern as
// internal/serve/cmd/run's run_stop_inflight_test.go, re-implemented here
// (external package runopts_test, no access to run's unexported fixtures).

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	"github.com/PHPCraftdream/rush/internal/config"
	rushlog "github.com/PHPCraftdream/rush/internal/kit/diag/log"
	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	run "github.com/PHPCraftdream/rush/internal/serve/cmd/run"
	runfinish "github.com/PHPCraftdream/rush/internal/serve/cmd/run/finish"
)

// ---- SSE helpers ----

// sseText is one OpenAI-compatible SSE delta carrying text content.
func sseText(id, content string) string {
	bts, err := json.Marshal(content)
	if err != nil {
		panic(err)
	}
	return "data: {\"id\":\"" + id + "\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":" + string(bts) + "},\"finish_reason\":null}]}\n\n"
}

// sseToolCallView is one SSE delta carrying a scripted `view` tool call.
func sseToolCallView() string {
	args, err := json.Marshal(`{"file_path":"task.md"}`)
	if err != nil {
		panic(err)
	}
	return "data: {\"id\":\"t1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"tool_calls\":[{\"index\":0,\"id\":\"call-view\",\"type\":\"function\",\"function\":{\"name\":\"view\",\"arguments\":" + string(args) + "}}]},\"finish_reason\":null}]}\n\n"
}

// sseFinish closes the stream with the given finish reason plus usage.
func sseFinish(id, reason string) string {
	return "data: {\"id\":\"" + id + "\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"" + reason + "\"}],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2,\"total_tokens\":7}}\n\n"
}

const sseDone = "data: [DONE]\n\n"

// sseCompletion is a full plain-text SSE completion.
func sseCompletion(id, content string) string {
	return sseText(id, content) + sseFinish(id, "stop") + sseDone
}

// ---- fake provider ----

// providerFixture is the recording openai-compat server: no-tools requests
// (title generation) get a canned titled completion; every model request
// (tools present) is recorded per model and handed to the test handler.
type providerFixture struct {
	server *httptest.Server

	mu     sync.Mutex
	bodies map[string][]string
}

func (f *providerFixture) count(model string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.bodies[model])
}

func (f *providerFixture) bodiesOf(model string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.bodies[model]...)
}

func (f *providerFixture) lastBody() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var last string
	for _, list := range f.bodies {
		if len(list) > 0 {
			last = list[len(list)-1]
		}
	}
	return last
}

// newProviderServer builds the recording fake provider; onModel receives the
// 1-based per-model request number, the model id, the raw body and the
// response writer. Runs on httptest goroutines: report via t.Errorf only.
func newProviderServer(t *testing.T, onModel func(reqNo int, model string, body []byte, w http.ResponseWriter)) *providerFixture {
	t.Helper()
	fx := &providerFixture{bodies: map[string][]string{}}
	fx.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read provider request: %v", err)
			http.Error(w, "read error", http.StatusInternalServerError)
			return
		}
		var payload struct {
			Model  string `json:"model"`
			Stream bool   `json:"stream"`
			Tools  []struct {
				Function struct {
					Name string `json:"name"`
				} `json:"function"`
			} `json:"tools"`
			Messages []struct {
				Role    string          `json:"role"`
				Content json.RawMessage `json:"content"`
			} `json:"messages"`
		}
		if err := json.Unmarshal(body, &payload); err != nil {
			t.Errorf("decode provider request: %v", err)
			http.Error(w, "decode error", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		if len(payload.Tools) == 0 {
			_, _ = io.WriteString(w, sseCompletion("title", "title"))
			return
		}
		fx.mu.Lock()
		fx.bodies[payload.Model] = append(fx.bodies[payload.Model], string(body))
		reqNo := len(fx.bodies[payload.Model])
		fx.mu.Unlock()
		onModel(reqNo, payload.Model, body, w)
	}))
	t.Cleanup(fx.server.Close)
	return fx
}

// ---- fixture setup ----

// isolateRunEnv points the global Rush state at fresh temp dirs, pre-inits
// the once-only logger (no rush.log handle inside a temp dir: that would
// block its cleanup on Windows) and installs the no-op command load options.
func isolateRunEnv(t *testing.T) {
	t.Helper()
	t.Setenv("RUSH_GLOBAL_DATA", t.TempDir())
	t.Setenv("RUSH_GLOBAL_CONFIG", t.TempDir())
	t.Setenv("RUSH_GLOBAL_DIR", "")
	rushlog.Setup("", false)
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	if !cmdkit.LoadOptionsInstalled() {
		cmdkit.UseCommandLoadOptions(func(*cobra.Command) []config.LoadOption { return nil })
		t.Cleanup(func() { cmdkit.UseCommandLoadOptions(nil) })
	}
}

// writeRunConfig writes the workspace-local .rush/rush.json: one local
// openai-compat provider at serverURL with executor model "m" and reviewer
// model "r"; the reviewer slot is only configured when withReviewer is set.
func writeRunConfig(t *testing.T, workspace, serverURL string, withReviewer bool) {
	t.Helper()
	models := `"models":{"smart":{"provider":"local","model":"m"},"fast":{"provider":"local","model":"m"}`
	if withReviewer {
		models += `,"reviewer":{"provider":"local","model":"r"}`
	}
	models += "}"
	cfg := fmt.Sprintf(`{"options":{"disable_default_providers":true},"providers":{"local":{"id":"local","name":"Local","type":"openai-compat","base_url":%q,"api_key":"test-only","discover_models":false,"models":[{"id":"m","name":"M","context_window":200000,"default_max_tokens":128},{"id":"r","name":"R","context_window":200000,"default_max_tokens":128}]}},%s}`, serverURL, models)
	require.NoError(t, os.MkdirAll(filepath.Join(workspace, ".rush"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(workspace, ".rush", "rush.json"), []byte(cfg), 0o600))
}

// setupRunFixture prepares a temp workspace with the fake-provider config,
// isolated global state and the process cwd inside the workspace (restored
// by cleanup, registered after every t.TempDir so it runs first).
func setupRunFixture(t *testing.T, serverURL string, withReviewer bool) (workspace, dataDir string) {
	t.Helper()
	workspace = t.TempDir()
	isolateRunEnv(t)
	dataDir = filepath.Join(workspace, ".rush")
	writeRunConfig(t, workspace, serverURL, withReviewer)
	old, err := os.Getwd()
	require.NoError(t, err)
	require.NoError(t, os.Chdir(workspace))
	t.Cleanup(func() { _ = os.Chdir(old) })
	return workspace, dataDir
}

// isolateVerifyLock points the machinelock directory at a test-local temp
// dir and returns a UNIQUE --verify-lock name, so no e2e run contends for
// the machine's real "verify" lock.
func isolateVerifyLock(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	t.Setenv("TMP", dir)
	t.Setenv("TEMP", dir)
	name := "runopts-e2e-verify-" + strings.ReplaceAll(t.Name(), "/", "-") + "-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	return name
}

// runOne drives one real RunE invocation. The process's real stdout is
// redirected into a temp regular file while RunE runs (the app binds its
// JSON envelope writer to os.Stdout during RunE setup, not to the Cobra
// command writer, so SetOut is deliberately NOT called) and its content is
// returned together with RunE's error.
func runOne(t *testing.T, workspace, dataDir string, flags map[string][]string, args []string) (string, error) {
	t.Helper()
	cmd := run.NewRunCmd()
	if _, worktree := flags["worktree"]; !worktree {
		// --worktree is incompatible with --cwd, so worktree invocations
		// resolve the workspace via the process cwd (set by the fixture).
		cmd.Flags().String("cwd", workspace, "")
		cmd.Flags().String("data-dir", dataDir, "")
	}
	set := func(name, value string) {
		require.NoError(t, cmd.Flags().Set(name, value))
	}
	set("json", "true")
	set("quiet", "false")
	set("stream", "false")
	set("agents", "agent-allow")
	set("timeout", "2m")
	set("no-supervision", "true")
	for name, values := range flags {
		for _, value := range values {
			// Repeated StringArray flags (--prompt-file, --system-prompt-include)
			// are applied with one Set per value, in order.
			set(name, value)
		}
	}
	cmd.SetErr(io.Discard)
	cmd.SetContext(context.Background())
	capFile, err := os.CreateTemp(t.TempDir(), "run-stdout-*")
	require.NoError(t, err)
	oldStdout := os.Stdout
	os.Stdout = capFile
	runErr := func() (err error) {
		defer func() {
			os.Stdout = oldStdout
			_ = capFile.Close()
		}()
		return cmd.RunE(cmd, args)
	}()
	captured, readErr := os.ReadFile(capFile.Name())
	require.NoError(t, readErr)
	return string(captured), runErr
}

// ---- envelope decoding ----

// e2eAttempt mirrors one entry of the envelope's attempts list.
type e2eAttempt struct {
	Attempt       int     `json:"attempt"`
	ExitReason    string  `json:"exit_reason"`
	ReviewVerdict string  `json:"review_verdict"`
	DurationMS    int64   `json:"duration_ms"`
	CostUSD       float64 `json:"cost_usd"`
}

// e2eVerifyRound mirrors one verify round of the envelope.
type e2eVerifyRound struct {
	Round int `json:"round"`
	RC    int `json:"rc"`
}

// e2eEnvelope is the subset of the run envelope these tests assert on.
type e2eEnvelope struct {
	SessionID     string           `json:"session_id"`
	ExitReason    string           `json:"exit_reason"`
	FinalText     string           `json:"final_text"`
	ReviewVerdict string           `json:"review_verdict"`
	Attempts      []e2eAttempt     `json:"attempts"`
	Verify        []e2eVerifyRound `json:"verify"`
}

// parseE2EEnvelope asserts the stdout is exactly one JSON object and decodes it.
func parseE2EEnvelope(t *testing.T, out string) e2eEnvelope {
	t.Helper()
	trimmed := strings.TrimSpace(out)
	var env e2eEnvelope
	dec := json.NewDecoder(strings.NewReader(trimmed))
	require.NoError(t, dec.Decode(&env), "stdout must be one JSON object: %q", out)
	require.False(t, dec.More(), "stdout must contain exactly one JSON value: %q", out)
	return env
}

// ---- Test 1: --until-review-pass retries on fail then passes ----

func TestE2ERunUntilReviewPassRetriesFailThenPass(t *testing.T) {
	lock := isolateVerifyLock(t)
	var execN, reviewN atomic.Int32
	fx := newProviderServer(t, func(_ int, model string, body []byte, w http.ResponseWriter) {
		w.Header().Set("Content-Type", "text/event-stream")
		switch model {
		case "m":
			n := execN.Add(1)
			_, _ = io.WriteString(w, sseCompletion("a"+strconv.Itoa(int(n)), "answer-"+strconv.Itoa(int(n))))
		default: // reviewer "r"
			hasToolResult := strings.Contains(string(body), `"role":"tool"`) || strings.Contains(string(body), "read-file")
			if !hasToolResult {
				_, _ = io.WriteString(w, sseToolCallView()+sseFinish("t", "tool_calls")+sseDone)
				return
			}
			if reviewN.Add(1) == 1 {
				_, _ = io.WriteString(w, sseCompletion("v1", "VERDICT: FAIL\n\nfinding: missing test"))
				return
			}
			_, _ = io.WriteString(w, sseCompletion("v2", "VERDICT: PASS\n\nlooks good"))
		}
	})
	workspace, dataDir := setupRunFixture(t, fx.server.URL, true)
	require.NoError(t, os.WriteFile(filepath.Join(workspace, "task.md"), []byte("design notes"), 0o644))

	stdout, err := runOne(t, workspace, dataDir, map[string][]string{
		"role":              {"smart"},
		"until-review-pass": {"true"},
		"max-attempts":      {"3"},
		"verify":            {"exit 0"},
		"verify-rounds":     {"0"},
		"verify-lock":       {lock},
	}, []string{"do the task"})
	require.NoError(t, err)

	env := parseE2EEnvelope(t, stdout)
	require.NotEmpty(t, env.SessionID)
	require.Equal(t, "end_turn", env.ExitReason)
	require.Equal(t, "answer-2", env.FinalText)
	require.Equal(t, "pass", env.ReviewVerdict)
	require.Len(t, env.Attempts, 2)
	require.Equal(t, 1, env.Attempts[0].Attempt)
	require.Equal(t, "end_turn", env.Attempts[0].ExitReason)
	require.Equal(t, "fail", env.Attempts[0].ReviewVerdict)
	require.GreaterOrEqual(t, env.Attempts[0].DurationMS, int64(0))
	require.GreaterOrEqual(t, env.Attempts[0].CostUSD, float64(0))
	require.Equal(t, 2, env.Attempts[1].Attempt)
	require.Equal(t, "end_turn", env.Attempts[1].ExitReason)
	require.Equal(t, "pass", env.Attempts[1].ReviewVerdict)
	require.GreaterOrEqual(t, env.Attempts[1].DurationMS, int64(0))
	require.GreaterOrEqual(t, env.Attempts[1].CostUSD, float64(0))
	require.Len(t, env.Verify, 1)
	require.Equal(t, 1, env.Verify[0].Round)
	require.Equal(t, 0, env.Verify[0].RC)

	// Two executor turns (one per attempt); the second carries the review
	// findings and the first attempt's answer in the same session history.
	execBodies := fx.bodiesOf("m")
	require.Len(t, execBodies, 2)
	for _, marker := range []string{
		"## Findings from previous review", "verdict: fail", "finding: missing test",
		"do the task", "answer-1",
	} {
		require.Contains(t, execBodies[1], marker)
	}
	// The reviewer ran twice (tool call + verdict per review).
	require.GreaterOrEqual(t, fx.count("r"), 4)
}

// ---- Test 2: verify failure stops the loop before the reviewer ----

func TestE2EUntilReviewPassStopsOnVerifyFailed(t *testing.T) {
	lock := isolateVerifyLock(t)
	fx := newProviderServer(t, func(_ int, model string, _ []byte, w http.ResponseWriter) {
		w.Header().Set("Content-Type", "text/event-stream")
		if model == "m" {
			_, _ = io.WriteString(w, sseCompletion("a1", "answer-1"))
			return
		}
		// Never reached: the verify failure must stop before any review.
		_, _ = io.WriteString(w, sseCompletion("v", "VERDICT: FAIL\n\nfinding: unreachable"))
	})
	workspace, dataDir := setupRunFixture(t, fx.server.URL, true)
	require.NoError(t, os.WriteFile(filepath.Join(workspace, "fail-marker"), []byte("fail\n"), 0o644))

	stdout, err := runOne(t, workspace, dataDir, map[string][]string{
		"role":              {"smart"},
		"until-review-pass": {"true"},
		"max-attempts":      {"3"},
		"verify":            {"if [ -f fail-marker ]; then exit 7; fi"},
		"verify-rounds":     {"0"},
		"verify-lock":       {lock},
	}, []string{"do the task"})
	require.Error(t, err)
	require.Contains(t, err.Error(), "verify")

	env := parseE2EEnvelope(t, stdout)
	require.Equal(t, "verify_failed", env.ExitReason)
	require.Len(t, env.Attempts, 1)
	require.Equal(t, 1, env.Attempts[0].Attempt)
	require.Equal(t, "verify_failed", env.Attempts[0].ExitReason)
	require.Empty(t, env.Attempts[0].ReviewVerdict)
	// One executor turn; the reviewer never ran (verify runs BEFORE the
	// reviewer and a verify failure stops the loop, no retry).
	require.Equal(t, 1, fx.count("m"))
	require.Equal(t, 0, fx.count("r"))
}

// ---- Test 3: --fail-on-review maps an exhausted review loop to exit 3 ----

func TestE2EUntilReviewPassFailOnReviewExhausted(t *testing.T) {
	var execN atomic.Int32
	fx := newProviderServer(t, func(_ int, model string, body []byte, w http.ResponseWriter) {
		w.Header().Set("Content-Type", "text/event-stream")
		switch model {
		case "m":
			n := execN.Add(1)
			_, _ = io.WriteString(w, sseCompletion("a"+strconv.Itoa(int(n)), "answer-"+strconv.Itoa(int(n))))
		default: // reviewer "r": view tool call, then ALWAYS a fail verdict
			hasToolResult := strings.Contains(string(body), `"role":"tool"`) || strings.Contains(string(body), "read-file")
			if !hasToolResult {
				_, _ = io.WriteString(w, sseToolCallView()+sseFinish("t", "tool_calls")+sseDone)
				return
			}
			_, _ = io.WriteString(w, sseCompletion("v", "VERDICT: FAIL\n\nfinding: still broken"))
		}
	})
	workspace, dataDir := setupRunFixture(t, fx.server.URL, true)
	require.NoError(t, os.WriteFile(filepath.Join(workspace, "task.md"), []byte("design notes"), 0o644))

	stdout, err := runOne(t, workspace, dataDir, map[string][]string{
		"role":              {"smart"},
		"until-review-pass": {"true"},
		"max-attempts":      {"2"},
		"fail-on-review":    {"true"},
	}, []string{"do the task"})
	var reviewErr *runfinish.ReviewFailError
	require.ErrorAs(t, err, &reviewErr)
	require.Equal(t, 3, reviewErr.ExitCode())

	env := parseE2EEnvelope(t, stdout)
	require.Equal(t, "answer-2", env.FinalText)
	require.Equal(t, "fail", env.ReviewVerdict)
	require.Len(t, env.Attempts, 2)
	for _, att := range env.Attempts {
		require.Equal(t, "fail", att.ReviewVerdict)
	}
	// Exactly two executor turns: no third attempt after the budget.
	require.Equal(t, 2, fx.count("m"))
}

// ---- Test 4: --system-prompt-include persists and is replaced on resume ----

func TestE2ESystemPromptIncludePersistedAndReplacedOnResume(t *testing.T) {
	fx := newProviderServer(t, func(_ int, _ string, _ []byte, w http.ResponseWriter) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseCompletion("a", "ok-answer"))
	})
	workspace, dataDir := setupRunFixture(t, fx.server.URL, false)
	incDir := t.TempDir()
	inc1 := filepath.Join(incDir, "inc1.md")
	inc2 := filepath.Join(incDir, "inc2.md")
	require.NoError(t, os.WriteFile(inc1, []byte("INCLUDE-ONE-MARKER-111\n"), 0o600))
	require.NoError(t, os.WriteFile(inc2, []byte("INCLUDE-TWO-MARKER-222\n"), 0o600))

	stdout, err := runOne(t, workspace, dataDir, map[string][]string{
		"role":                  {"fast"},
		"session":               {"inc-session-1"},
		"system-prompt-include": {inc1},
	}, []string{"first"})
	require.NoError(t, err)
	require.Contains(t, fx.lastBody(), "INCLUDE-ONE-MARKER-111")
	require.NotContains(t, fx.lastBody(), "INCLUDE-TWO-MARKER-222")
	require.Equal(t, "inc-session-1", parseE2EEnvelope(t, stdout).SessionID)

	stdout, err = runOne(t, workspace, dataDir, map[string][]string{
		"role":                  {"fast"},
		"session":               {"inc-session-1"},
		"system-prompt-include": {inc2},
	}, []string{"second"})
	require.NoError(t, err)
	require.Contains(t, fx.lastBody(), "INCLUDE-TWO-MARKER-222")
	require.NotContains(t, fx.lastBody(), "INCLUDE-ONE-MARKER-111")
	require.Equal(t, "inc-session-1", parseE2EEnvelope(t, stdout).SessionID)

	// Third resume with NO system-prompt flags: the stored prompt persists.
	stdout, err = runOne(t, workspace, dataDir, map[string][]string{
		"role":    {"fast"},
		"session": {"inc-session-1"},
	}, []string{"third"})
	require.NoError(t, err)
	require.Contains(t, fx.lastBody(), "INCLUDE-TWO-MARKER-222")
	require.NotContains(t, fx.lastBody(), "INCLUDE-ONE-MARKER-111")
	require.Equal(t, "inc-session-1", parseE2EEnvelope(t, stdout).SessionID)
}

// ---- Test 5: --prompt-file order then the argument prompt ----

func TestE2EPromptFilesOrderThenArgPrompt(t *testing.T) {
	fx := newProviderServer(t, func(_ int, _ string, _ []byte, w http.ResponseWriter) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseCompletion("a", "ok-answer"))
	})
	workspace, dataDir := setupRunFixture(t, fx.server.URL, false)
	p1 := filepath.Join(workspace, "p1.md")
	p2 := filepath.Join(workspace, "p2.md")
	require.NoError(t, os.WriteFile(p1, []byte("FILE-ONE\n"), 0o600))
	require.NoError(t, os.WriteFile(p2, []byte("FILE-TWO\n"), 0o600))

	stdout, err := runOne(t, workspace, dataDir, map[string][]string{
		"role":        {"fast"},
		"prompt-file": {p1, p2},
	}, []string{"ARG-PROMPT"})
	require.NoError(t, err)
	require.Contains(t, fx.lastBody(), "FILE-ONE\\n\\nFILE-TWO\\n\\nARG-PROMPT")
	env := parseE2EEnvelope(t, stdout)
	require.Equal(t, "ok-answer", env.FinalText)
}

// ---- Test 6: refusals change nothing in the repo ----

// runGit runs one git command in dir through platform.Command.
func runGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := platform.Command(context.Background(), "git", args...)
	cmd.Dir = dir
	out, err := cmd.Output()
	require.NoError(t, err, "git %v in %s: %v", args, dir, err)
	return string(out)
}

// gitFails reports whether the git command fails (used for --quiet probes).
func gitFails(t *testing.T, dir string, args ...string) bool {
	t.Helper()
	cmd := platform.Command(context.Background(), "git", args...)
	cmd.Dir = dir
	_, err := cmd.Output()
	return err != nil
}

// gitState snapshots everything a refusal must not change.
func gitState(t *testing.T, workspace string) string {
	t.Helper()
	return gitOutJoin(
		runGit(t, workspace, "status", "--porcelain"),
		runGit(t, workspace, "show-ref"),
		runGit(t, workspace, "rev-parse", "HEAD"),
		runGit(t, workspace, "ls-files", "-s"),
	)
}

func gitOutJoin(parts ...string) string {
	return strings.Join(parts, "\x00")
}

// makeGitRepo creates a committed temp git repo with the fake-provider
// rush.json inside, isolates global state and chdirs the process into it
// (cwd restore registered after every t.TempDir so it runs first).
func makeGitRepo(t *testing.T, serverURL string, withReviewer bool) string {
	t.Helper()
	workspace := filepath.Join(t.TempDir(), "repo")
	require.NoError(t, os.MkdirAll(workspace, 0o700))
	isolateRunEnv(t)
	runGit(t, workspace, "init")
	runGit(t, workspace, "config", "core.autocrlf", "false")
	runGit(t, workspace, "config", "user.email", "test@example.com")
	runGit(t, workspace, "config", "user.name", "Test")
	require.NoError(t, os.WriteFile(filepath.Join(workspace, "a.txt"), []byte("hello\n"), 0o644))
	writeRunConfig(t, workspace, serverURL, withReviewer)
	runGit(t, workspace, "add", "-A")
	runGit(t, workspace, "-c", "commit.gpgsign=false", "commit", "-m", "init")
	old, err := os.Getwd()
	require.NoError(t, err)
	require.NoError(t, os.Chdir(workspace))
	t.Cleanup(func() { _ = os.Chdir(old) })
	return workspace
}

// assertNothingChanged asserts the refusal left the repo untouched: the git
// state is identical, no worktree dir, no lane-refuse branch, and the
// provider server never received a request.
func assertNothingChanged(t *testing.T, workspace string, before string, fx *providerFixture, reqsBefore int) {
	t.Helper()
	require.Equal(t, before, gitState(t, workspace), "the refusal must not change the repo")
	require.NoDirExists(t, filepath.Join(workspace, "worktrees", "lane-refuse"))
	require.True(t, gitFails(t, workspace, "show-ref", "--verify", "--quiet", "refs/heads/lane-refuse"),
		"branch lane-refuse must not exist")
	require.Equal(t, reqsBefore, fx.count("m")+fx.count("r")+fx.count(""), "the provider must receive zero requests")
}

func TestE2EUntilReviewPassRefusalsChangeNothing(t *testing.T) {
	t.Run("role reviewer with until-review-pass is refused", func(t *testing.T) {
		fx := newProviderServer(t, func(_ int, _ string, _ []byte, _ http.ResponseWriter) {
			t.Errorf("provider must not receive any request on a refusal")
		})
		workspace := makeGitRepo(t, fx.server.URL, true)
		before := gitState(t, workspace)
		stdout, err := runOne(t, workspace, "", map[string][]string{
			"worktree":          {"lane-refuse"},
			"until-review-pass": {"true"},
			"role":              {"reviewer"},
		}, []string{"do"})
		require.Error(t, err)
		require.Contains(t, err.Error(), "--role reviewer")
		require.Contains(t, err.Error(), "incompatible")
		require.Empty(t, stdout)
		assertNothingChanged(t, workspace, before, fx, 0)
	})

	t.Run("missing reviewer model is refused", func(t *testing.T) {
		fx := newProviderServer(t, func(_ int, _ string, _ []byte, _ http.ResponseWriter) {
			t.Errorf("provider must not receive any request on a refusal")
		})
		workspace := makeGitRepo(t, fx.server.URL, false)
		before := gitState(t, workspace)
		stdout, err := runOne(t, workspace, "", map[string][]string{
			"worktree":          {"lane-refuse"},
			"until-review-pass": {"true"},
			"role":              {"smart"},
		}, []string{"do"})
		require.Error(t, err)
		require.Contains(t, err.Error(), "no reviewer model is configured")
		require.Contains(t, err.Error(), "models.reviewer")
		require.Empty(t, stdout)
		assertNothingChanged(t, workspace, before, fx, 0)
	})

	t.Run("missing prompt file is refused", func(t *testing.T) {
		fx := newProviderServer(t, func(_ int, _ string, _ []byte, _ http.ResponseWriter) {
			t.Errorf("provider must not receive any request on a refusal")
		})
		workspace := makeGitRepo(t, fx.server.URL, false)
		before := gitState(t, workspace)
		missing := filepath.Join(workspace, "missing.md")
		stdout, err := runOne(t, workspace, "", map[string][]string{
			"worktree":    {"lane-refuse"},
			"role":        {"fast"},
			"prompt-file": {missing},
		}, []string{"do"})
		require.Error(t, err)
		require.Contains(t, err.Error(), "--prompt-file")
		require.Contains(t, err.Error(), "cannot read")
		require.Empty(t, stdout)
		assertNothingChanged(t, workspace, before, fx, 0)
	})

	t.Run("non-utf8 prompt file is refused", func(t *testing.T) {
		fx := newProviderServer(t, func(_ int, _ string, _ []byte, _ http.ResponseWriter) {
			t.Errorf("provider must not receive any request on a refusal")
		})
		workspace := makeGitRepo(t, fx.server.URL, false)
		bad := filepath.Join(workspace, "bad.md")
		require.NoError(t, os.WriteFile(bad, []byte{0xff, 0xfe, 'a'}, 0o600))
		// The fixture file itself must not dirty the snapshot.
		before := gitState(t, workspace)
		stdout, err := runOne(t, workspace, "", map[string][]string{
			"worktree":    {"lane-refuse"},
			"role":        {"fast"},
			"prompt-file": {bad},
		}, []string{"do"})
		require.Error(t, err)
		require.Contains(t, err.Error(), "--prompt-file")
		require.Contains(t, err.Error(), "not valid UTF-8")
		require.Empty(t, stdout)
		assertNothingChanged(t, workspace, before, fx, 0)
	})

	t.Run("prompt over the size limit is refused", func(t *testing.T) {
		fx := newProviderServer(t, func(_ int, _ string, _ []byte, _ http.ResponseWriter) {
			t.Errorf("provider must not receive any request on a refusal")
		})
		workspace := makeGitRepo(t, fx.server.URL, false)
		big1 := filepath.Join(workspace, "big1.md")
		big2 := filepath.Join(workspace, "big2.md")
		require.NoError(t, os.WriteFile(big1, []byte(strings.Repeat("x", 60000)), 0o600))
		require.NoError(t, os.WriteFile(big2, []byte(strings.Repeat("x", 60000)), 0o600))
		before := gitState(t, workspace)
		stdout, err := runOne(t, workspace, "", map[string][]string{
			"worktree":    {"lane-refuse"},
			"role":        {"fast"},
			"prompt-file": {big1, big2},
		}, []string{"do"})
		require.Error(t, err)
		require.Contains(t, err.Error(), "120002")
		require.Contains(t, err.Error(), "100000")
		require.Empty(t, stdout)
		assertNothingChanged(t, workspace, before, fx, 0)
	})
}
