package run

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/config"
	rushlog "github.com/PHPCraftdream/rush/internal/kit/diag/log"
	stopctl "github.com/PHPCraftdream/rush/internal/kit/fs/stopcontrol"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

// ---- Task #144 phase 1: stop envelope determinism and in-flight tool gate ----

// stopRunFixture is the outcome of one RunE call against the fake provider
// fixture below. totalRequests counts every provider request (title
// generation included), modelRequests only requests that carried tools.
type stopRunFixture struct {
	// counters are read through closures: atomic.Int32 must not be copied
	// between the fixture values (vet: literal copies lock value).
	totalRequests func() int32
	modelRequests func() int32
	dataDir       string
	// output is the process's real OS stdout during RunE: in --json mode the
	// app binds its batch-fault envelope writer to os.Stdout (run_setup.go
	// WithBatchFaultJSONOutput) and replaces the command output with it
	// (app_run_async.go), so the envelope lands on real stdout — NOT on the
	// Cobra command writer.
	output        string
	commandOutput string
	err           error
	// resume runs RunE once more in the SAME workspace/data directory with
	// --session <id> (JSON mode, no stop record on disk), so the exact
	// session named by the caller is continued.
	resume func(sessionID string) stopRunFixture
}

// sseChatChunk is one OpenAI-compatible SSE delta carrying text content.
func sseChatChunk(id, content string) string {
	return "data: {\"id\":\"" + id + "\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":" + strconv.Quote(content) + "},\"finish_reason\":null}]}\n\n"
}

// sseToolCallChunk is one SSE delta carrying a scripted tool call.
func sseToolCallChunk(id, name, args string) string {
	return "data: {\"id\":\"" + id + "\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"" + name + "\",\"arguments\":" + strconv.Quote(args) + "}}]},\"finish_reason\":null}]}\n\n"
}

// sseFinishChunk closes the stream with finish reason "stop"/"tool_calls".
func sseFinishChunk(id, finish string) string {
	return "data: {\"id\":\"" + id + "\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"" + finish + "\"}],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2,\"total_tokens\":7}}\n\ndata: [DONE]\n\n"
}

func writeStopRecord(dataDir, reason string) error {
	return stopctl.Write(dataDir, stopctl.Stop{
		End:       time.Now().Add(time.Hour).UTC().Truncate(time.Second),
		Reason:    reason,
		CreatedAt: time.Now().UTC().Truncate(time.Second),
		Scope:     "local",
	})
}

// runStopFixture drives the real RunE in --json mode (role fast) against a
// workspace whose only provider is a local openai-compat server. The
// fixture answers the no-tools title request with an SSE completion and
// hands every model request (tools present) to serveModel, which receives
// the 1-based model request number, the workspace data directory (the
// provider handler runs while RunE is still executing, so the caller
// cannot learn the directory any other way), the raw request (so handlers
// can gate on request-context cancellation) and the raw body.
//
// runStopFixtureWithFlags is the parameterized form: extra runs inside the
// inner run closure (once per RunE invocation, after the standard flags are
// set and before RunE executes) so callers can override the role or add
// model/effort flags; serveModel is variadic so callers that do not care
// about model requests may omit it (a plain completing handler is used).
func runStopFixtureWithFlags(t *testing.T, sessionID string, extra func(*cobra.Command), serveModel ...func(requestNo int32, dataDir string, w http.ResponseWriter, r *http.Request, body []byte)) stopRunFixture {
	t.Helper()
	var handler func(requestNo int32, dataDir string, w http.ResponseWriter, r *http.Request, body []byte)
	if len(serveModel) > 0 {
		handler = serveModel[0]
	} else {
		handler = func(_ int32, _ string, w http.ResponseWriter, _ *http.Request, _ []byte) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, sseChatChunk("c1", "answer")+sseFinishChunk("c1", "stop"))
		}
	}
	var totalRequests, modelRequests atomic.Int32
	// The workspace and its data directory exist before the server so the
	// handler closure below can hand the directory to serveModel.
	workspace, global, globalConfig := t.TempDir(), t.TempDir(), t.TempDir()
	t.Setenv("RUSH_GLOBAL_DATA", global)
	t.Setenv("RUSH_GLOBAL_CONFIG", globalConfig)
	t.Setenv("RUSH_GLOBAL_DIR", "")
	dataDir := filepath.Join(workspace, ".rush")
	require.NoError(t, os.MkdirAll(dataDir, 0o700))
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, readErr := io.ReadAll(r.Body)
		if readErr != nil {
			t.Errorf("read provider request: %v", readErr)
			return
		}
		tools, stream := decodeProviderRequest(t, body)
		if !stream {
			t.Errorf("provider request was not streaming (agent.Stream contract): tools=%d", tools)
		}
		totalRequests.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		if tools == 0 {
			_, _ = io.WriteString(w, sseChatChunk("title", "title")+sseFinishChunk("title", "stop"))
			return
		}
		handler(modelRequests.Add(1), dataDir, w, r, body)
	}))
	t.Cleanup(server.Close)
	fixture := fmt.Sprintf(`{"options":{"disable_default_providers":true},"providers":{"local":{"id":"local","name":"Local","type":"openai-compat","base_url":%q,"api_key":"test-only","discover_models":false,"models":[{"id":"m","name":"M","context_window":200000,"default_max_tokens":128,"can_reason":true,"reasoning_levels":["low","medium","high"]},{"id":"f","name":"F","context_window":200000,"default_max_tokens":128,"can_reason":true,"reasoning_levels":["low","medium","high"]}]}},"models":{"smart":{"provider":"local","model":"m"},"fast":{"provider":"local","model":"m"}}}`, server.URL)
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, "rush.json"), []byte(fixture), 0o600))
	old, err := os.Getwd()
	require.NoError(t, err)
	require.NoError(t, os.Chdir(workspace))
	t.Cleanup(func() { _ = os.Chdir(old) })
	// Pre-initialise the once-only logger so setup does not open rush.log
	// inside the temp directory (the handle would block its cleanup on Windows).
	rushlog.Setup("", false)
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	if !cmdkit.LoadOptionsInstalled() {
		cmdkit.UseCommandLoadOptions(func(*cobra.Command) []config.LoadOption { return nil })
		t.Cleanup(func() { cmdkit.UseCommandLoadOptions(nil) })
	}
	run := func(sessionID string) stopRunFixture {
		cmd := NewRunCmd()
		cmd.Flags().String("cwd", workspace, "")
		cmd.Flags().String("data-dir", dataDir, "")
		require.NoError(t, cmd.Flags().Set("json", "true"))
		if sessionID != "" {
			require.NoError(t, cmd.Flags().Set("session", sessionID))
		}
		require.NoError(t, cmd.Flags().Set("role", "fast"))
		require.NoError(t, cmd.Flags().Set("agents", "agent-allow"))
		require.NoError(t, cmd.Flags().Set("stream", "false"))
		require.NoError(t, cmd.Flags().Set("quiet", "false"))
		if extra != nil {
			extra(cmd)
		}
		var stdout bytes.Buffer
		cmd.SetOut(&stdout)
		cmd.SetErr(&bytes.Buffer{})
		cmd.SetContext(t.Context())
		// Capture the process's real stdout with a temp regular file while
		// RunE runs: the app constructs its batch-fault envelope writer over
		// os.Stdout during RunE setup, so this captures its bound writer.
		capFile, capErr := os.CreateTemp(t.TempDir(), "run-stdout-*")
		require.NoError(t, capErr)
		oldStdout := os.Stdout
		os.Stdout = capFile
		runErr := func() (err error) {
			defer func() {
				os.Stdout = oldStdout
				_ = capFile.Close()
			}()
			return cmd.RunE(cmd, []string{"hello"})
		}()
		captured, readErr := os.ReadFile(capFile.Name())
		require.NoError(t, readErr)
		return stopRunFixture{
			totalRequests: totalRequests.Load,
			modelRequests: modelRequests.Load,
			dataDir:       dataDir,
			output:        string(captured),
			commandOutput: stdout.String(),
			err:           runErr,
		}
	}
	first := run(sessionID)
	return stopRunFixture{
		totalRequests: first.totalRequests,
		modelRequests: first.modelRequests,
		dataDir:       first.dataDir,
		output:        first.output,
		commandOutput: first.commandOutput,
		err:           first.err,
		resume: func(id string) stopRunFixture {
			return run(id)
		},
	}
}

// runStopFixture is the thin wrapper over runStopFixtureWithFlags used by
// the existing stop tests: no extra flags, one serveModel handler.
func runStopFixture(t *testing.T, sessionID string, serveModel func(requestNo int32, dataDir string, w http.ResponseWriter, r *http.Request, body []byte)) stopRunFixture {
	t.Helper()
	return runStopFixtureWithFlags(t, sessionID, nil, serveModel)
}

// decodeProviderRequest reads the wire fields the fake provider branches on.
// The openai-compat provider is driven through fantasy's agent.Stream for
// BOTH the title call and the turn calls, so `stream` is expected true and
// responses are SSE; a decoded false is a production-contract violation
// reported via t.Errorf (never require/FailNow: handlers run on httptest
// goroutines).
func decodeProviderRequest(t *testing.T, body []byte) (tools int, stream bool) {
	var payload struct {
		Stream bool `json:"stream"`
		Tools  []struct {
			Function struct {
				Name string `json:"name"`
			} `json:"function"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Errorf("decode provider request: %v", err)
		return 0, true
	}
	return len(payload.Tools), payload.Stream
}

func TestRunCmdRunEStoppedJSONEnvelopeExactFieldsAndSameSessionResume(t *testing.T) {
	// Production revert check (one line): make the turn stop watcher stop canceling a live provider stream on stop (internal/agent/agent_turn.go watcher) and this test's held-request cancellation gate never fires (the 30s safety net errors); alternatively drop the RunModeJSON envelope encoding (internal/app flushLoopExit) and the exact-key-set JSON assertions fail.
	//
	// The provider's first model step streams a partial text answer, then
	// the stop record is written WHILE the request is still live, and the
	// response is held open until the run cancels the request context —
	// the same deterministic gate as the committed stream-mode test, so the
	// stop provably arrives during an in-flight provider stream. The
	// stopped run's own JSON envelope is asserted against the EXACT
	// deterministic key set of app.RunResult (every other field is omitempty
	// and empty for a plain stopped run), and the stop is then lifted so the
	// exact session named by the envelope is resumed and reaches a later
	// model step cleanly.
	provider := func(requestNo int32, providerDataDir string, w http.ResponseWriter, r *http.Request, body []byte) {
		tools, stream := decodeProviderRequest(t, body)
		if !stream {
			t.Errorf("provider request was not streaming (agent.Stream contract): tools=%d", tools)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		if requestNo == 1 {
			_, _ = io.WriteString(w, sseChatChunk("c1", "stopped work"))
			if flusher, ok := w.(http.Flusher); ok {
				flusher.Flush()
			}
			// The stop lands while this request is still live.
			if err := writeStopRecord(providerDataDir, "between steps"); err != nil {
				t.Errorf("write stop record: %v", err)
			}
			// Hold the response open until the run cancels the request —
			// proof the stop arrived mid-stream. The 30s guard is a failure
			// safety net only; it never affects a passing path.
			select {
			case <-r.Context().Done():
			case <-time.After(30 * time.Second):
				t.Error("provider stream was not canceled after the stop was written")
			}
			_, _ = io.WriteString(w, sseFinishChunk("c1", "stop"))
			return
		}
		_, _ = io.WriteString(w, sseChatChunk("c2", "resumed")+sseFinishChunk("c2", "stop"))
	}
	stopped := runStopFixture(t, "", provider)
	var refusal StopError
	require.ErrorAs(t, stopped.err, &refusal)
	require.Equal(t, 75, refusal.ExitCode())
	require.Contains(t, refusal.Error(), "run did not complete cleanly (stopped)")
	require.Contains(t, refusal.Error(), ": between steps")
	require.Equal(t, int32(1), stopped.modelRequests(), "no later model step may start once the stop landed")

	// The envelope goes to the process's real stdout (the app binds its
	// batch-fault envelope writer to os.Stdout in --json mode); the Cobra
	// command writer legitimately stays empty.
	require.Empty(t, stopped.commandOutput, "the Cobra command writer stays empty; the envelope goes to real stdout")
	// --json writes exactly one JSON envelope line to the process's stdout.
	var rawEnvelope map[string]any
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(stopped.output)), &rawEnvelope), "stdout: %q", stopped.output)
	keys := make([]string, 0, len(rawEnvelope))
	for key := range rawEnvelope {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	// app.RunResult wire fields minus every omitempty field that a plain
	// stopped run leaves empty (review*, assistant_notes, stripped_bytes,
	// sub_agent_outputs, recovered*, resume_command, quota_reset_at,
	// finished_work, pending_child_questions). The fixture's working
	// directory is not a git work tree, so changed_files is omitted and the
	// envelope carries its one explaining warning.
	require.Equal(t, []string{"duration_ms", "error", "exit_reason", "final_text", "session_id", "tool_calls", "usage", "warnings"}, keys)
	warnings, ok := rawEnvelope["warnings"].([]any)
	require.True(t, ok, "warnings must be a list: %v", rawEnvelope["warnings"])
	require.Len(t, warnings, 1, "exactly one changed_files warning")
	require.Contains(t, warnings[0], "changed_files omitted")
	var envelope struct {
		SessionID  string         `json:"session_id"`
		ExitReason string         `json:"exit_reason"`
		FinalText  string         `json:"final_text"`
		Error      string         `json:"error"`
		ToolCalls  []any          `json:"tool_calls"`
		Usage      map[string]any `json:"usage"`
		DurationMS int64          `json:"duration_ms"`
	}
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(stopped.output)), &envelope))
	require.Equal(t, "stopped", envelope.ExitReason)
	require.Equal(t, refusal.Error(), envelope.Error)
	require.NotEmpty(t, envelope.SessionID, "the stopped run's envelope must name its session")
	require.NotNil(t, envelope.ToolCalls)
	require.Contains(t, envelope.Usage, "delta_tokens")
	require.Contains(t, envelope.Usage, "delta_cost_usd")
	require.GreaterOrEqual(t, envelope.DurationMS, int64(0))

	// Lift the stop and resume the EXACT session the stopped run named: the
	// resume adds exactly one provider request (its own model step — no new
	// title request) and completes in the same session.
	require.NoError(t, stopctl.Remove(stopped.dataDir))
	beforeResume := stopped.totalRequests()
	resumed := stopped.resume(envelope.SessionID)
	require.NoError(t, resumed.err, "the resumed run must complete cleanly")
	require.Equal(t, beforeResume+1, resumed.totalRequests(), "the resume adds exactly one provider request")
	require.Equal(t, int32(2), resumed.modelRequests(), "the resumed session must reach a later model step")
	var resumedEnvelope struct {
		SessionID  string `json:"session_id"`
		ExitReason string `json:"exit_reason"`
		FinalText  string `json:"final_text"`
	}
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(resumed.output)), &resumedEnvelope), "stdout: %q", resumed.output)
	require.Equal(t, envelope.SessionID, resumedEnvelope.SessionID, "the resume must continue the stopped run's session")
	require.NotEqual(t, "stopped", resumedEnvelope.ExitReason)
	require.Contains(t, resumedEnvelope.FinalText, "resumed")
}

// toolStartSignal carries the tool file paths the provider handler computed.
// It is handed to the stop-and-release goroutine over a channel, so the
// goroutine owns no shared variable and the handoff provides the
// happens-before.
type toolStartSignal struct {
	dataDir string // workspace data directory the tool command writes under
	marker  string // file the executed tool command creates when it starts
	release string // file whose creation releases the tool's busy-wait
	done    string // file the tool writes after the busy-wait, before returning
}

func TestRunCmdRunEStopDuringToolCallCompletesCallBeforeStoppedResult(t *testing.T) {
	// Production revert check (one line): make agent_turn.go's turn stop watcher cancel unconditionally after `toolFlights.LatchStop()` instead of respecting turnstep.ToolFlightCount.LatchStop() while a tool is active (internal/agent/agent_turn.go ~411) and the watcher observes the stop DURING the 1500ms release hold (the release file does not yet exist), cancels genCtx, the mvdan in-process interpreter aborts the busy-wait loop deterministically and `echo done` never executes — so this test's done-file assertion ("the in-flight tool call must have completed its body before RunE returned") fails.
	//
	// The model's first step requests a real bash tool call. The command
	// writes a marker file — the tool-execution-started signal, created by
	// the real tool path — and then busy-waits on a release file (no sleeps,
	// no timing), then writes a done file. The provider handler hands the
	// tool file paths to the stop-and-release goroutine over a buffered
	// channel; that goroutine waits for the marker's existence by polling
	// os.Stat every 10ms under a bounded 30s deadline (a bounded file wait,
	// not a timing-based pass decision), and ONLY once the marker is
	// observed does it write the stop record — so the stop provably lands
	// while the tool call is genuinely in flight. The turn-level stop
	// watcher must NOT cancel an in-flight tool flight (turnstep.
	// ToolFlightCount.LatchStop returns false while a tool runs) and the
	// stop gate lets the call finish, so the tool body completes BEFORE RunE
	// returns the stopped result at the next step boundary — and no later
	// model step may start. File identity is compared with os.SameFile
	// (Windows temp paths may use 8.3 short names).
	//
	// Hold design: the release file is written only after a fixed hold of
	// 1500ms following the stop write. The hold must stay well BELOW
	// production's 5s stop-tool grace (internal/agent/agent_options.go:136
	// stopToolGraceDefault; internal/agent/runtime/policy/toolwrap/
	// tool_decorators.go:81 grace timer) so that under correct
	// production the tool survives the hold and can still be released and
	// finish inside the grace window; 1500ms is 15 periods of production's
	// 100ms stop-watcher ticker (agent_turn.go) and comfortably under the
	// 5s grace. Under correct production the watcher observes the stop
	// during the hold, LatchStop keeps the flight alive, and the tool
	// completes after release. Under the unconditional-cancel mutation the
	// watcher sees the stop during the hold and cancels genCtx; the bash
	// tool body runs in mvdan's IN-PROCESS interp runner
	// (internal/kit/sys/shell/dispatch.go) whose context is the cancelled
	// tool ctx, so the `while [ ! -f release ]` loop aborts
	// deterministically and the trailing `echo done >` never executes — no
	// separate shell process survives cancellation that could still write
	// the done file — so the done-file assertion ("the in-flight tool call
	// must have completed its body before RunE returned") fails.
	markerSeen := make(chan toolStartSignal, 1)
	provider := func(requestNo int32, providerDataDir string, w http.ResponseWriter, r *http.Request, body []byte) {
		if requestNo != 1 {
			t.Error("a later model step started while the stop was active")
			_, _ = io.WriteString(w, sseChatChunk("c2", "resumed")+sseFinishChunk("c2", "stop"))
			return
		}
		_, stream := decodeProviderRequest(t, body)
		if !stream {
			t.Error("provider tool-call request was not streaming (agent.Stream contract)")
		}
		base := filepath.Dir(providerDataDir)
		marker := filepath.ToSlash(filepath.Join(base, "bash-tool-started.marker"))
		release := filepath.ToSlash(filepath.Join(base, "bash-tool-release"))
		done := filepath.ToSlash(filepath.Join(base, "bash-tool-done"))
		command := "echo started > " + strconv.Quote(marker) + " && while [ ! -f " + strconv.Quote(release) + " ]; do :; done && echo done > " + strconv.Quote(done)
		args, argsErr := json.Marshal(map[string]string{"command": command, "description": "block until the stop record is written, then finish"})
		if argsErr != nil {
			t.Errorf("encode tool arguments: %v", argsErr)
			return
		}
		// Hand the tool file paths to the stop-and-release goroutine BEFORE
		// releasing any part of the SSE response; the channel is buffered so
		// the handler never blocks.
		markerSeen <- toolStartSignal{dataDir: providerDataDir, marker: marker, release: release, done: done}
		_, _ = io.WriteString(w, sseToolCallChunk("c1", "bash", string(args))+sseFinishChunk("c1", "tool_calls"))
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
	}
	// The stop-and-release goroutine writes the stop record only AFTER the
	// executed tool command itself has created the marker (observed by
	// polling os.Stat every 10ms under a bounded 30s deadline), so the stop
	// provably lands mid-call; it then holds the release for 1500ms (see the
	// hold comment above) and creates the release file. It uses only t.Error
	// (never FailNow) and always closes stopWritten; every failure path is
	// non-hanging: if the marker handoff never arrives it t.Errors and
	// returns (no dataDir is known, so no stop can be written); on the
	// post-marker timeout it writes the stop and the release best-effort
	// so RunE returns and the test fails via its assertions.
	stopWritten := make(chan struct{})
	var toolFiles toolStartSignal
	go func() {
		defer close(stopWritten)
		// The handoff wait is bounded like the post-marker poll below: if the
		// provider handler never sends the tool-start signal (e.g. the tool
		// call was never issued), this goroutine must not block forever.
		var sig toolStartSignal
		select {
		case sig = <-markerSeen:
		case <-time.After(30 * time.Second):
			t.Error("timed out waiting for the bash-tool-started.marker handoff signal from the provider handler; stop not written mid-call")
			return
		}
		toolFiles = sig
		// Bounded file wait only: poll for the tool-execution-started marker.
		// The 30s deadline is a failure safety net that never decides a pass.
		started := false
		deadline := time.Now().Add(30 * time.Second)
		for !started {
			if _, statErr := os.Stat(filepath.FromSlash(sig.marker)); statErr == nil {
				started = true
				break
			}
			if time.Now().After(deadline) {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if !started {
			t.Error("the bash tool call never started (marker never appeared); stop not written mid-call")
		}
		if err := writeStopRecord(sig.dataDir, "tool in flight"); err != nil {
			t.Errorf("write %s stop record: %v", map[bool]string{true: "in-flight", false: "best-effort"}[started], err)
		}
		if started {
			// Hold the release for 1500ms so the production stop watcher has
			// provably had time to observe the stop record and execute its
			// cancel-vs-LatchStop decision while the tool body is still in
			// flight (see the hold comment above). The hold stays well below
			// production's 5s stop-tool grace so a correct production can
			// still release and finish the tool.
			time.Sleep(1500 * time.Millisecond)
		}
		if err := os.WriteFile(filepath.FromSlash(sig.release), []byte("go\n"), 0o600); err != nil {
			t.Errorf("write tool release file: %v", err)
		}
	}()
	stopped := runStopFixture(t, "", provider)
	<-stopWritten
	markerPath := filepath.Join(filepath.Dir(stopped.dataDir), "bash-tool-started.marker")
	markerInfo, markerStatErr := os.Stat(markerPath)
	require.NoError(t, markerStatErr, "the bash tool call must have started")
	doneInfo, doneStatErr := os.Stat(filepath.FromSlash(toolFiles.done))
	require.NoError(t, doneStatErr, "the in-flight tool call must have completed its body before RunE returned")
	require.False(t, os.SameFile(markerInfo, doneInfo), "marker and done must be distinct files")
	var refusal StopError
	require.ErrorAs(t, stopped.err, &refusal)
	require.Equal(t, 75, refusal.ExitCode())
	require.Contains(t, refusal.Error(), "run did not complete cleanly (stopped)")
	require.Contains(t, refusal.Error(), ": tool in flight")
	require.Equal(t, int32(1), stopped.modelRequests(), "no later model step may start once the stop landed")
	var envelope struct {
		ExitReason string `json:"exit_reason"`
		Error      string `json:"error"`
	}
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(stopped.output)), &envelope), "stdout: %q", stopped.output)
	require.Equal(t, "stopped", envelope.ExitReason)
	require.Contains(t, envelope.Error, "tool in flight")
}
