package app

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"charm.land/catwalk/pkg/catwalk"
	"charm.land/fantasy/providers/openaicompat"
	"github.com/PHPCraftdream/rush/internal/app/apprun/review"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

// Task #480 — the `usage.session` object in the `rush run --json` envelope.
//
// The envelope is a public contract for wrapper scripts, so two things matter
// beyond the arithmetic:
//
//  1. cache_hit_ratio must serialize as null when it cannot be stated. A
//     consumer that reads 0 there cannot tell "this provider does not report
//     caching" from "the cache missed every time".
//  2. usage.session must be ABSENT rather than an all-zero object when nothing
//     was recorded, so a pre-tracking session is not reported as a measured
//     run that consumed nothing.

func TestRunEnvelope_SessionUsageAbsentWhenNothingRecorded(t *testing.T) {
	require.Nil(t, buildSessionUsageInfo(message.UsageReport{}),
		"a report with no recorded messages must produce no usage.session object")

	// And the envelope must omit the key entirely.
	raw, err := json.Marshal(UsageInfo{DeltaTokens: 10, DeltaCostUSD: 0.5})
	require.NoError(t, err)
	var decoded map[string]any
	require.NoError(t, json.Unmarshal(raw, &decoded))
	_, present := decoded["session"]
	require.False(t, present, "omitempty must drop usage.session when nothing was measured")
}

func TestRunEnvelope_SessionUsageSumsAndReportsCoverage(t *testing.T) {
	report := message.UsageReport{
		ByModel: []message.ModelUsage{
			{
				Messages: 2,
				Usage: message.TokenUsage{
					InputTokens: 20, CacheReadTokens: 170, CacheCreationTokens: 10,
					OutputTokens: 30, TotalTokens: 230, CostUSD: 0.25,
					Provider: "local-cli", Model: "cli-claude-sonnet",
					CacheSupport: message.CacheSupportNative,
				},
			},
		},
		MissingUsage: 7,
	}

	got := buildSessionUsageInfo(report)
	require.NotNil(t, got)
	require.Equal(t, int64(200), got.PromptTokens, "prompt is 20 fresh + 170 read + 10 write")
	require.Equal(t, int64(30), got.OutputTokens)
	require.InDelta(t, 0.25, got.CostUSD, 1e-9)
	require.Equal(t, int64(2), got.MessagesRecorded)
	require.Equal(t, int64(7), got.MessagesMissingUsage,
		"the caller must be able to see the figures cover 2 of 9 messages")

	require.NotNil(t, got.CacheHitRatio)
	require.InDelta(t, 170.0/200.0, *got.CacheHitRatio, 1e-9)
}

// TestRunEnvelope_NullRatioSerializesAsNull is the contract check an
// orchestrator depends on.
func TestRunEnvelope_NullRatioSerializesAsNull(t *testing.T) {
	report := message.UsageReport{
		ByModel: []message.ModelUsage{
			{
				Messages: 1,
				Usage: message.TokenUsage{
					InputTokens: 500, OutputTokens: 5, TotalTokens: 505,
					CacheSupport: message.CacheSupportNone, // provider is silent about caching
				},
			},
		},
	}

	raw, err := json.Marshal(UsageInfo{Session: buildSessionUsageInfo(report)})
	require.NoError(t, err)

	var decoded struct {
		Session map[string]any `json:"session"`
	}
	require.NoError(t, json.Unmarshal(raw, &decoded))

	ratio, present := decoded.Session["cache_hit_ratio"]
	require.True(t, present, "the key must be emitted so a consumer can branch on null")
	require.Nil(t, ratio, "an unsupported provider must be null, never 0")
}

// TestRunEnvelope_MeasuredZeroIsStillAnswer distinguishes a real cache miss
// from an unknown, in the opposite direction.
func TestRunEnvelope_MeasuredZeroIsStillAnswer(t *testing.T) {
	report := message.UsageReport{
		ByModel: []message.ModelUsage{
			{
				Messages: 1,
				Usage: message.TokenUsage{
					InputTokens: 1000, OutputTokens: 10, TotalTokens: 1010,
					CacheSupport: message.CacheSupportNative,
				},
			},
		},
	}
	got := buildSessionUsageInfo(report)
	require.NotNil(t, got.CacheHitRatio, "a measured zero IS answerable")
	require.Zero(t, *got.CacheHitRatio)
}

// TestRunEnvelope_MixedModelsDegradeRatherThanBlend guards the aggregate: a
// session that used both a cache-reporting and a silent model must not present
// a hit rate derived from partial visibility.
func TestRunEnvelope_MixedModelsDegradeRatherThanBlend(t *testing.T) {
	report := message.UsageReport{
		ByModel: []message.ModelUsage{
			{Messages: 1, Usage: message.TokenUsage{
				InputTokens: 10, CacheReadTokens: 990, TotalTokens: 1000,
				Provider: "local-cli", Model: "a", CacheSupport: message.CacheSupportNative,
			}},
			{Messages: 1, Usage: message.TokenUsage{
				InputTokens: 1000, TotalTokens: 1000,
				Provider: "local-cli", Model: "b", CacheSupport: message.CacheSupportNone,
			}},
		},
	}

	got := buildSessionUsageInfo(report)
	require.Nil(t, got.CacheHitRatio,
		"half the sample has no cache visibility; the session-level ratio must be withheld")
	// Withholding the ratio must not withhold the counts: the tokens are
	// still measured, only their cache interpretation is unavailable.
	require.Equal(t, int64(2), got.MessagesRecorded)
	require.Equal(t, int64(1010), got.InputTokens, "10 + 1000 fresh across both models")
	require.Equal(t, int64(990), got.CacheReadTokens)
	require.Equal(t, int64(2000), got.PromptTokens)
}

// TestRunEnvelope_EstimatedIsFlagged keeps synthesized numbers from reading as
// measurements.
func TestRunEnvelope_EstimatedIsFlagged(t *testing.T) {
	report := message.UsageReport{
		ByModel: []message.ModelUsage{
			{Messages: 1, Estimated: 1, Usage: message.TokenUsage{
				InputTokens: 100, TotalTokens: 100, Estimated: true,
				CacheSupport: message.CacheSupportNone,
			}},
		},
	}
	require.True(t, buildSessionUsageInfo(report).Estimated)
}

// ---------------------------------------------------------------------------
// changed_files envelope acceptance tests (Task #514 lane RUSH-ENVELOPE pt 2).
//
// These drive the REAL run path — config.Init + app.New + ExecuteRun (and the
// real `rush run --json` loop for the CLI-loop test) — against a mock
// openaicompat SSE provider, with the working directory inside a real git
// repository. The primary request's handler mutates the repo exactly once, so
// the before/after GitSnapshot pair used by changed_files brackets a real,
// timed mutation.
// ---------------------------------------------------------------------------

// changedFilesHarness is the shared app+git harness; everything prefixed
// changedFiles* below is unique in package app.
type changedFilesHarness struct {
	app   *App
	store *config.ConfigStore
	dir   string // the git working directory the run executes in

	mu     sync.Mutex
	bodies []string
	models []string
	mutErr error
	mutted bool

	mutateOnce sync.Once
	mutate     func(dir string) error

	// toolCallsArmed, when true, makes the FIRST primary (non-reviewer)
	// request return a delete_files tool-call delta and the SECOND return the
	// plain content answer; nil/old tests keep the exact current behavior.
	toolCallsArmed bool
	primaryN       int
}

func (h *changedFilesHarness) primaryMutationRan() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.mutted
}

func (h *changedFilesHarness) mutationErr() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.mutErr
}

func (h *changedFilesHarness) recordedBodies() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.bodies...)
}

// changedFilesGitRun runs one git command in dir, failing the test on error.
func changedFilesGitRun(t *testing.T, dir string, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := platform.Command(ctx, "git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GIT_OPTIONAL_LOCKS=0")
	var out strings.Builder
	cmd.Stdout = &out
	require.NoError(t, cmd.Run(), "git %v", args)
	return out.String()
}

// changedFilesInitRepo creates a git repo with the four tracked files the
// status tests need, committed on main.
func changedFilesInitRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	changedFilesGitRun(t, dir, "init", "--initial-branch=main")
	changedFilesGitRun(t, dir, "config", "user.email", "test@example.com")
	changedFilesGitRun(t, dir, "config", "user.name", "Test")
	changedFilesGitRun(t, dir, "config", "core.autocrlf", "false")
	for _, name := range []string{"edit.txt", "delete.txt", "rename_old.txt", "reviewed.txt"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("one\n"), 0o644))
	}
	changedFilesGitRun(t, dir, "add", ".")
	changedFilesGitRun(t, dir, "commit", "-m", "initial")
	return dir
}

// newChangedFilesTestApp isolates global config/data, points an
// openaicompat provider at an httptest SSE server, and builds a real App
// whose working directory is workingDir. mutate runs exactly once on the
// primary (non-reviewer) request, inside the handler goroutine, so it must
// not call require; its error surfaces via mutationErr().
func newChangedFilesTestApp(t *testing.T, workingDir string, withReviewer bool, mutate func(dir string) error) *changedFilesHarness {
	t.Helper()
	isolationTmp := t.TempDir()
	t.Setenv("XDG_DATA_HOME", isolationTmp)
	t.Setenv("RUSH_GLOBAL_DATA", isolationTmp)
	configDir := filepath.Join(isolationTmp, "config")
	require.NoError(t, os.MkdirAll(configDir, 0o755))
	t.Setenv("XDG_CONFIG_HOME", configDir)
	t.Setenv("RUSH_GLOBAL_CONFIG", configDir)
	t.Setenv("RUSH_PROVIDER_CACHE_ONLY", "1")

	h := &changedFilesHarness{dir: workingDir, mutate: mutate}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req struct {
			Model string `json:"model"`
		}
		if uerr := json.Unmarshal(body, &req); uerr != nil {
			req.Model = "unknown"
		}
		isReviewer := strings.Contains(string(body), reviewerPassMarker)
		h.mu.Lock()
		h.models = append(h.models, req.Model)
		h.bodies = append(h.bodies, string(body))
		if !isReviewer && h.mutate != nil && !h.mutted {
			h.mutted = true
			if merr := h.mutate(h.dir); merr != nil {
				h.mutErr = merr
			}
		}
		h.mu.Unlock()

		if !isReviewer {
			h.mu.Lock()
			h.primaryN++
			first := h.primaryN == 1
			h.mu.Unlock()
			// Armed scripted tool-call phase: the first primary request
			// invokes delete_files; the second answers plainly. Chunk shape
			// copied from release_gate_test.go's openaicompat SSE format.
			if h.toolCallsArmed && first {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = fmt.Fprintf(w, "data: %s\n\n", `{"id":"c1","object":"chat.completion.chunk","created":1,"model":"probe","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"call_del","type":"function","function":{"name":"delete_files","arguments":"{\"paths\":[\"gone.txt\",\"keep.txt\"]}"}}]},"finish_reason":null}]}`)
				_, _ = fmt.Fprintf(w, "data: %s\n\n", `{"id":"c1","object":"chat.completion.chunk","created":1,"model":"probe","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":5,"completion_tokens":2,"total_tokens":7}}`)
				_, _ = fmt.Fprintln(w, "data: [DONE]")
				return
			}
		}

		content := "PRIMARY ANSWER"
		if isReviewer {
			content = "VERDICT: PASS"
		}
		w.Header().Set("Content-Type", "text/event-stream")
		contentJSON, mErr := json.Marshal(content)
		if mErr != nil {
			return
		}
		_, _ = fmt.Fprintf(w, "data: %s\n\n", `{"id":"c1","object":"chat.completion.chunk","created":1,"model":"probe","choices":[{"index":0,"delta":{"role":"assistant","content":`+string(contentJSON)+`},"finish_reason":null}]}`)
		_, _ = fmt.Fprintf(w, "data: %s\n\n", `{"id":"c1","object":"chat.completion.chunk","created":1,"model":"probe","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":11,"completion_tokens":3,"total_tokens":14}}`)
		_, _ = fmt.Fprintln(w, "data: [DONE]")
	}))
	t.Cleanup(srv.Close)

	dataDir := t.TempDir()
	store, err := config.Init(workingDir, dataDir, false)
	require.NoError(t, err)
	store.Config().Providers.Set("openaicompat", config.ProviderConfig{
		ID:      "openaicompat",
		Type:    openaicompat.Name,
		BaseURL: srv.URL,
		APIKey:  "probe",
		Models: []catwalk.Model{
			{ID: "probe", Name: "probe", ContextWindow: 200000, DefaultMaxTokens: 1000},
		},
	})
	store.SetSelectedModelRuntime(config.SelectedModelTypeSmart, config.SelectedModel{Provider: "openaicompat", Model: "probe"})
	store.SetSelectedModelRuntime(config.SelectedModelTypeFast, config.SelectedModel{Provider: "openaicompat", Model: "probe"})
	if withReviewer {
		store.SetSelectedModelRuntime(config.SelectedModelTypeReviewer, config.SelectedModel{Provider: "openaicompat", Model: "probe"})
	}
	store.SetupAgents()

	conn, err := db.Connect(context.Background(), dataDir)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Release(dataDir) }) // pool accounting, not conn.Close
	application, err := New(context.Background(), conn, store)
	require.NoError(t, err)
	t.Cleanup(application.Shutdown)
	h.app = application
	h.store = store
	return h
}

// changedFilesWire decodes only the changed_files slice and warnings of a
// marshalled envelope.
type changedFilesWire struct {
	ChangedFiles []struct {
		Path   string `json:"path"`
		Status string `json:"status"`
		From   string `json:"from,omitempty"`
	} `json:"changed_files"`
	Warnings []string `json:"warnings"`
}

func TestRunEnvelopeChangedFiles_Statuses(t *testing.T) {
	dir := changedFilesInitRepo(t)
	h := newChangedFilesTestApp(t, dir, false, func(d string) error {
		if err := os.WriteFile(filepath.Join(d, "edit.txt"), []byte("two\n"), 0o644); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(d, "new.txt"), []byte("fresh\n"), 0o644); err != nil {
			return err
		}
		if err := os.Remove(filepath.Join(d, "delete.txt")); err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		cmd := platform.Command(ctx, "git", "mv", "rename_old.txt", "rename_new.txt")
		cmd.Dir = d
		cmd.Env = append(os.Environ(), "GIT_OPTIONAL_LOCKS=0")
		return cmd.Run()
	})
	sess := createModelOverrideSession(t, h.app, "changed-files-statuses")

	result, err := h.app.ExecuteRun(context.Background(), RunRequest{
		Prompt:            "do it",
		ContinueSessionID: sess.ID,
		Overrides:         RunOverrides{ModelRole: config.SelectedModelTypeFast},
		Mode:              RunModeJSON,
		Stdout:            io.Discard,
		Stderr:            io.Discard,
		HideSpinner:       true,
	})
	require.NoError(t, err)
	require.NoError(t, h.mutationErr())
	require.True(t, h.primaryMutationRan())

	require.NotNil(t, result.ChangedFiles)
	require.Equal(t, []review.ChangedFile{
		{Path: "delete.txt", Status: "deleted"},
		{Path: "edit.txt", Status: "modified"},
		{Path: "new.txt", Status: "added"},
		{Path: "rename_new.txt", Status: "renamed", From: "rename_old.txt"},
	}, *result.ChangedFiles)

	raw, mErr := json.Marshal(result)
	require.NoError(t, mErr)
	var wire changedFilesWire
	require.NoError(t, json.Unmarshal(raw, &wire))
	require.Len(t, wire.ChangedFiles, 4)
	for _, f := range wire.ChangedFiles {
		require.NotEmpty(t, f.Path)
		require.NotEmpty(t, f.Status)
		require.False(t, filepath.IsAbs(f.Path), "paths must be relative, got %q", f.Path)
		require.NotContains(t, f.Path, " => ")
	}
	require.Equal(t, "renamed", wire.ChangedFiles[3].Status)
	require.Equal(t, "rename_old.txt", wire.ChangedFiles[3].From)
	for _, warning := range wire.Warnings {
		require.NotContains(t, warning, "changed_files")
	}
}

func TestRunEnvelopeChangedFiles_NoChange(t *testing.T) {
	dir := changedFilesInitRepo(t)
	h := newChangedFilesTestApp(t, dir, false, nil)
	sess := createModelOverrideSession(t, h.app, "changed-files-nochange")

	result, err := h.app.ExecuteRun(context.Background(), RunRequest{
		Prompt: "do nothing", ContinueSessionID: sess.ID,
		Overrides: RunOverrides{ModelRole: config.SelectedModelTypeFast},
		Mode:      RunModeJSON, Stdout: io.Discard, Stderr: io.Discard, HideSpinner: true,
	})
	require.NoError(t, err)
	require.NotNil(t, result.ChangedFiles)
	require.Len(t, *result.ChangedFiles, 0)

	raw, mErr := json.Marshal(result)
	require.NoError(t, mErr)
	require.Contains(t, string(raw), `"changed_files":[]`)
	require.NotContains(t, string(raw), "changed_files_total")
	require.NotContains(t, string(raw), "changed_files_truncated")
}

func TestRunEnvelopeChangedFiles_NonGit(t *testing.T) {
	dir := t.TempDir() // not a git repository
	h := newChangedFilesTestApp(t, dir, false, nil)
	sess := createModelOverrideSession(t, h.app, "changed-files-nongit")

	result, err := h.app.ExecuteRun(context.Background(), RunRequest{
		Prompt: "do it", ContinueSessionID: sess.ID,
		Overrides: RunOverrides{ModelRole: config.SelectedModelTypeFast},
		Mode:      RunModeJSON, Stdout: io.Discard, Stderr: io.Discard, HideSpinner: true,
	})
	require.NoError(t, err)
	require.Nil(t, result.ChangedFiles)

	var warnings []string
	for _, warning := range result.Warnings {
		if strings.Contains(warning, "changed_files") {
			warnings = append(warnings, warning)
		}
	}
	require.Len(t, warnings, 1)

	raw, mErr := json.Marshal(result)
	require.NoError(t, mErr)
	require.NotContains(t, string(raw), `"changed_files"`)
}

func TestRunEnvelopeChangedFiles_Truncated(t *testing.T) {
	dir := changedFilesInitRepo(t)
	h := newChangedFilesTestApp(t, dir, false, func(d string) error {
		// Flat root-level names ONLY: porcelain collapses untracked
		// directories into one entry, which would not produce 501 paths.
		for i := 1; i <= 501; i++ {
			name := fmt.Sprintf("f-%04d.txt", i)
			if err := os.WriteFile(filepath.Join(d, name), []byte("x\n"), 0o644); err != nil {
				return err
			}
		}
		return nil
	})
	sess := createModelOverrideSession(t, h.app, "changed-files-truncated")

	result, err := h.app.ExecuteRun(context.Background(), RunRequest{
		Prompt: "make many files", ContinueSessionID: sess.ID,
		Overrides: RunOverrides{ModelRole: config.SelectedModelTypeFast},
		Mode:      RunModeJSON, Stdout: io.Discard, Stderr: io.Discard, HideSpinner: true,
	})
	require.NoError(t, err)
	require.NoError(t, h.mutationErr())
	require.NotNil(t, result.ChangedFiles)
	require.Len(t, *result.ChangedFiles, 500)
	require.True(t, result.ChangedFilesTruncated)
	require.Equal(t, 501, result.ChangedFilesTotal)

	raw, mErr := json.Marshal(result)
	require.NoError(t, mErr)
	require.Contains(t, string(raw), `"changed_files_truncated":true`)
	require.Contains(t, string(raw), `"changed_files_total":501`)
	var wire changedFilesWire
	require.NoError(t, json.Unmarshal(raw, &wire))
	require.Len(t, wire.ChangedFiles, 500)
}

func TestRunEnvelopeChangedFiles_CLILoopJSONPath(t *testing.T) {
	dir := changedFilesInitRepo(t)
	h := newChangedFilesTestApp(t, dir, false, func(d string) error {
		return os.WriteFile(filepath.Join(d, "edit.txt"), []byte("two\n"), 0o644)
	})
	sess := createModelOverrideSession(t, h.app, "changed-files-cli-loop")

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var out bytes.Buffer
	result, runErr := h.app.RunNonInteractiveWithResult(ctx, &out, "edit a file",
		RunOverrides{Origin: message.OriginCLI, ModelRole: config.SelectedModelTypeFast}, true, RunModeJSON, sess.ID, false)
	require.NoError(t, runErr)
	require.NoError(t, h.mutationErr())

	require.NotNil(t, result.ChangedFiles)
	require.Contains(t, *result.ChangedFiles, review.ChangedFile{Path: "edit.txt", Status: "modified"})

	var wire changedFilesWire
	require.NoError(t, json.Unmarshal(out.Bytes(), &wire))
	require.Len(t, wire.ChangedFiles, 1)
	require.Equal(t, "edit.txt", wire.ChangedFiles[0].Path)
	require.Equal(t, "modified", wire.ChangedFiles[0].Status)
}

func TestRunEnvelopeChangedFiles_ReviewerPathKeepsEvidence(t *testing.T) {
	dir := changedFilesInitRepo(t)
	h := newChangedFilesTestApp(t, dir, true, func(d string) error {
		return os.WriteFile(filepath.Join(d, "reviewed.txt"), []byte("two\n"), 0o644)
	})
	sess := createModelOverrideSession(t, h.app, "changed-files-reviewer")

	result, err := h.app.ExecuteRun(context.Background(), RunRequest{
		Prompt: "do the reviewed work", ContinueSessionID: sess.ID,
		Overrides: RunOverrides{ModelRole: config.SelectedModelTypeSmart},
		Mode:      RunModeJSON, Stdout: io.Discard, Stderr: io.Discard, HideSpinner: true,
	})
	require.NoError(t, err)
	require.NoError(t, h.mutationErr())

	require.NotNil(t, result.ChangedFiles)
	require.Contains(t, *result.ChangedFiles, review.ChangedFile{Path: "reviewed.txt", Status: "modified"})
	require.NotEmpty(t, result.Review)
	require.NotEmpty(t, result.ReviewVerdict)

	var reviewerBody string
	for _, body := range h.recordedBodies() {
		if strings.Contains(body, reviewerPassMarker) {
			reviewerBody = body
			break
		}
	}
	require.NotEmpty(t, reviewerBody, "a reviewer request must have been recorded")
	require.Contains(t, reviewerBody, "computed changes (before/after snapshots and diff)")
	require.Contains(t, reviewerBody, "reviewed.txt")
}

// ---------------------------------------------------------------------------
// deleted_files envelope wire contract (Task #515 lane RUSH-DELETE chunk 2).
//
// Wire-contract tests pin RunResult's deleted_files through
// review.AttachDeletedFiles with a minimal message.Service fake; the
// end-to-end test below drives the real delete_files tool through a
// scripted mock provider.
// ---------------------------------------------------------------------------

// deletedFilesFakeMessages is AttachDeletedFiles's minimal message.Service.
type deletedFilesFakeMessages struct {
	message.Service
	rows []message.Message
}

func (f *deletedFilesFakeMessages) List(ctx context.Context, sessionID string) ([]message.Message, error) {
	return f.rows, nil
}

func TestRunEnvelopeDeletedFiles_WirePresence(t *testing.T) {
	rows := []message.Message{{Parts: []message.ContentPart{message.ToolResult{
		Name: "delete_files", IsError: false,
		Metadata: `{"deleted_files":["gone.txt","keep.txt"]}`,
		ResultAt: time.Now().Unix(),
	}}}}
	r := &RunResult{}
	review.AttachDeletedFiles(context.Background(), r,
		nil, &deletedFilesFakeMessages{rows: rows}, "sess", time.Unix(0, 0))
	require.Equal(t, []string{"gone.txt", "keep.txt"}, r.DeletedFiles)

	raw, err := json.Marshal(r)
	require.NoError(t, err)
	require.Contains(t, string(raw), `"deleted_files":["gone.txt","keep.txt"]`)
	require.NotContains(t, string(raw), "deleted_files_truncated")
	require.NotContains(t, string(raw), "deleted_files_total")
}

func TestRunEnvelopeDeletedFiles_WireOmittedWhenNone(t *testing.T) {
	r := &RunResult{}
	review.AttachDeletedFiles(context.Background(), r,
		nil, &deletedFilesFakeMessages{}, "sess", time.Unix(0, 0))
	require.Nil(t, r.DeletedFiles)

	raw, err := json.Marshal(r)
	require.NoError(t, err)
	require.NotContains(t, string(raw), `"deleted_files"`)
}

// TestRunEnvelopeDeletedFiles_PresentAndOrdered drives the REAL delete_files
// tool end to end: the mock provider's first primary request issues a
// delete_files tool call, the agent executes it against the working dir, and
// the envelope's deleted_files field reports the two paths in order.
func TestRunEnvelopeDeletedFiles_PresentAndOrdered(t *testing.T) {
	dir := changedFilesInitRepo(t)
	h := newChangedFilesTestApp(t, dir, false, nil)
	h.toolCallsArmed = true
	// Written before the run: the before-snapshot sees them as untracked
	// files, so delete_files (and changed_files) can bracket the removal.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "gone.txt"), []byte("bye\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "keep.txt"), []byte("stay\n"), 0o644))
	sess := createModelOverrideSession(t, h.app, "deleted-files-e2e")

	result, err := h.app.ExecuteRun(context.Background(), RunRequest{
		Prompt:            "delete the files",
		ContinueSessionID: sess.ID,
		Overrides:         RunOverrides{ModelRole: config.SelectedModelTypeFast},
		Mode:              RunModeJSON,
		Stdout:            io.Discard,
		Stderr:            io.Discard,
		HideSpinner:       true,
	})
	require.NoError(t, err)

	// The tool really ran: both targets are gone from disk.
	_, goneErr := os.Stat(filepath.Join(dir, "gone.txt"))
	require.True(t, os.IsNotExist(goneErr), "gone.txt must have been deleted")
	_, keepErr := os.Stat(filepath.Join(dir, "keep.txt"))
	require.True(t, os.IsNotExist(keepErr), "keep.txt must have been deleted")

	// The sanctioned subset, in deletion order.
	require.Equal(t, []string{"gone.txt", "keep.txt"}, result.DeletedFiles)

	raw, mErr := json.Marshal(result)
	require.NoError(t, mErr)
	require.Contains(t, string(raw), `"deleted_files":["gone.txt","keep.txt"]`)
	require.NotContains(t, string(raw), "deleted_files_truncated")
	require.NotContains(t, string(raw), "deleted_files_total")

	// changed_files remains the full superset, including the deletions.
	require.NotNil(t, result.ChangedFiles)
	require.Contains(t, *result.ChangedFiles, review.ChangedFile{Path: "gone.txt", Status: "deleted"})
	require.Contains(t, *result.ChangedFiles, review.ChangedFile{Path: "keep.txt", Status: "deleted"})
}
