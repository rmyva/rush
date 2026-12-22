package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"charm.land/catwalk/pkg/catwalk"
	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/prompt/skills"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/drainctl"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/sessionprompt"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/retrycls"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/diag/log"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

type stallRetryToolModel struct {
	mu       sync.Mutex
	requests []fantasy.Prompt
	second   chan struct{}
	third    chan struct{}
}

func (m *stallRetryToolModel) Provider() string { return "stall-retry-test" }
func (m *stallRetryToolModel) Model() string    { return "stall-retry-test" }
func (m *stallRetryToolModel) Generate(context.Context, fantasy.Call) (*fantasy.Response, error) {
	panic("unexpected Generate")
}

func (m *stallRetryToolModel) GenerateObject(context.Context, fantasy.ObjectCall) (*fantasy.ObjectResponse, error) {
	panic("unexpected GenerateObject")
}

func (m *stallRetryToolModel) StreamObject(context.Context, fantasy.ObjectCall) (fantasy.ObjectStreamResponse, error) {
	panic("unexpected StreamObject")
}

func (m *stallRetryToolModel) Stream(ctx context.Context, call fantasy.Call) (fantasy.StreamResponse, error) {
	if isTitleRequest(call.Prompt) {
		return func(yield func(fantasy.StreamPart) bool) {
			yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeTextStart, ID: "title"})
			yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeTextDelta, ID: "title", Delta: "Stall retry"})
			yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeFinish, FinishReason: fantasy.FinishReasonStop})
		}, nil
	}
	m.mu.Lock()
	m.requests = append(m.requests, call.Prompt)
	n := len(m.requests)
	m.mu.Unlock()
	return func(yield func(fantasy.StreamPart) bool) {
		switch n {
		case 1:
			yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeToolCall, ID: "side-effect-1", ToolCallName: "side_effect", ToolCallInput: `{}`})
			yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeFinish, FinishReason: fantasy.FinishReasonToolCalls})
		case 2:
			yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeReasoningStart, ID: "reasoning-2"})
			close(m.second)
			<-ctx.Done()
		case 3:
			yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeTextStart, ID: "text-3"})
			yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeTextDelta, ID: "text-3", Delta: "recovered"})
			yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeFinish, FinishReason: fantasy.FinishReasonStop})
			close(m.third)
		default:
			panic("unexpected provider request")
		}
	}, nil
}

// TestRunTurnStallRetryKeepsCompletedToolResult is a red/green regression
// for retry history reconstruction: request 1 runs a side effect, request 2
// sees its result then stalls while reasoning, and request 3 must retain that
// result without replaying the tool. Channels and the stall-clock seam drive
// the retry deterministically without sleep-based correctness windows.
func TestRunTurnStallRetryKeepsCompletedToolResult(t *testing.T) {
	env := testEnv(t)
	t.Cleanup(drainctl.StallWaitDumps)
	model := &stallRetryToolModel{second: make(chan struct{}), third: make(chan struct{})}
	var toolCalls int
	tool := fantasy.NewAgentTool("side_effect", "count side effect", func(context.Context, struct{}, fantasy.ToolCall) (fantasy.ToolResponse, error) {
		toolCalls++
		return fantasy.NewTextResponse("side-effect-result"), nil
	})
	sa := testSessionAgent(env, model, model, "test", tool).(*sessionAgent)
	sa.SetTimeoutOptions(false, time.Hour)
	sa.streamWatchdogTick = time.Hour
	session, err := env.sessions.Create(t.Context(), "New Session")
	require.NoError(t, err)

	// The fake clock stays at t0, so every progress mark is t0 and the
	// elapsed time the sampler sees is exactly what the test sets.
	t0 := time.Now()
	setNow := drainctl.InstallFakeStallNow(t)
	setNow(t0)
	done := make(chan error, 1)
	go func() {
		_, runErr := sa.Run(t.Context(), SessionAgentCall{SessionID: session.ID, Prompt: "run it", MaxOutputTokens: 100, CallOptions: &CallOptions{TurnStallTimeout: time.Second}})
		done <- runErr
	}()
	<-model.second
	clock, ok := drainctl.StallClockForTest(session.ID)
	require.True(t, ok, "runTurn must arm the lower stall clock for the session")
	setNow(t0.Add(11 * time.Minute))
	drainctl.StallSamplerCheck(session.ID, clock)
	<-model.third
	require.NoError(t, <-done)

	model.mu.Lock()
	requests := append([]fantasy.Prompt(nil), model.requests...)
	model.mu.Unlock()
	require.Len(t, requests, 3)
	require.True(t, promptHasToolResultText(requests[1], "side-effect-result"), "request 2 must observe the completed side-effect result")
	require.True(t, promptHasToolResultText(requests[2], "side-effect-result"), "retry request 3 must include the completed side-effect result")
	require.Equal(t, 1, toolCalls, "stall retry must not replay the side-effect tool")
	require.Len(t, userTexts(requests[2]), len(userTexts(requests[1])), "the retry must not repeat the user's request")
}

// isTitleRequest recognises the first-message title request, which the agent
// sends to a configured model and which must not consume a script step.
func isTitleRequest(prompt fantasy.Prompt) bool {
	for _, msg := range prompt {
		if msg.Role != fantasy.MessageRoleSystem {
			continue
		}
		for _, part := range msg.Content {
			if text, ok := fantasy.AsMessagePart[fantasy.TextPart](part); ok && strings.Contains(text.Text, "short title") {
				return true
			}
		}
	}
	return false
}

func promptHasToolResultText(prompt fantasy.Prompt, text string) bool {
	for _, msg := range prompt {
		if msg.Role != fantasy.MessageRoleTool {
			continue
		}
		for _, part := range msg.Content {
			if result, ok := fantasy.AsMessagePart[fantasy.ToolResultPart](part); ok {
				if output, ok := fantasy.AsToolResultOutputType[fantasy.ToolResultOutputContentText](result.Output); ok && strings.Contains(output.Text, text) {
					return true
				}
			}
		}
	}
	return false
}

var _ fantasy.LanguageModel = (*stallRetryToolModel)(nil)

// TestProviderStreamDecoratorStampsPerStreamCall drives the runTurn model
// decorator's Stream twice under the fake stall clock — first at t0, second
// at t0+5m — then captures the synchronous stall warning at t0+11m and
// asserts provider_stream_age_ms == 6m (age from the LAST provider Stream
// stamp at t0+5m) while turn_age_ms == 11m (age from the turn-open stamp at
// t0). The clock is a standalone, never-registered &drainctl.StallClock{},
// so the process-wide sampler can never see it and the capture is fully
// synchronous and deterministic.
//
// Revert checks (DO NOT RUN): remove the decorator's per-Stream
// MarkStreamOpened and provider_stream_age_ms falls back to the outer stamp
// below — 11m instead of 6m; omit MarkTurnOpened and turn_age_ms is -1
// (never opened) instead of 11m.
func TestProviderStreamDecoratorStampsPerStreamCall(t *testing.T) {
	t0 := time.Now()
	set := drainctl.InstallFakeStallNow(t)
	set(t0)
	log.SetLogDirForTest(t, t.TempDir())
	t.Cleanup(drainctl.StallWaitDumps)

	clock := &drainctl.StallClock{}
	clock.MarkProgress()
	clock.MarkByte()
	clock.SetPhase("internal", "preamble", "")
	clock.MarkTurnOpened()

	var model stallRetryToolModel
	decorated := providerStreamModel{LanguageModel: &model, stall: clock}
	// Old outer-turn stamp: taken once at t0 before step preparation. The
	// decorator must supersede it per provider Stream call.
	clock.MarkStreamOpened()
	titleCall := fantasy.Call{Prompt: fantasy.Prompt{{Role: fantasy.MessageRoleSystem, Content: []fantasy.MessagePart{fantasy.TextPart{Text: "give me a short title"}}}}}
	_, err := decorated.Stream(t.Context(), titleCall)
	require.NoError(t, err)
	set(t0.Add(5 * time.Minute))
	_, err = decorated.Stream(t.Context(), titleCall)
	require.NoError(t, err)

	set(t0.Add(11 * time.Minute))
	var buf bytes.Buffer
	prevHandler := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prevHandler) })
	drainctl.StallSamplerCheck("sess-decorator-age", clock)
	drainctl.StallWaitDumps()

	var rec map[string]any
	found := false
	for _, line := range bytes.Split(bytes.TrimRight(buf.Bytes(), "\n"), []byte("\n")) {
		var m map[string]any
		if err := json.Unmarshal(line, &m); err != nil {
			continue
		}
		if m["session_id"] == "sess-decorator-age" && m["provider_stream_age_ms"] != nil {
			rec, found = m, true
		}
	}
	require.True(t, found, "no structured turn-stall warning captured, got:\n%s", buf.String())
	require.Equal(t, float64(6*time.Minute/time.Millisecond), rec["provider_stream_age_ms"], "provider stream age must be measured from the LAST decorator Stream stamp")
	require.Equal(t, float64(11*time.Minute/time.Millisecond), rec["turn_age_ms"], "turn age must be measured from the arm-time turn-open stamp")
}

// ---- Incomplete-stream retry tests (lane RUSH-EMPTYTURN, chunk A1) ----
// A provider stream that closes WITHOUT a finish reason after content
// arrived (reasoning, text, or a complete tool call) is an INCOMPLETE step:
// it must be retried inside the existing stream_stall_retries loop, its
// streamed content discarded exactly like a stall retry does, and — when
// the retry budget is exhausted — surfaced as a typed
// retrycls.IncompleteStreamError the app maps to exit_reason
// "incomplete_stream".

// incompleteStreamModel replays a fixed script of stream parts per provider
// request. Title requests are answered nil-safely with a plain text finish.
type incompleteStreamModel struct {
	mu       sync.Mutex
	steps    [][]fantasy.StreamPart
	requests int
	prompts  []fantasy.Prompt
}

func (m *incompleteStreamModel) Provider() string { return "incomplete-stream-test" }
func (m *incompleteStreamModel) Model() string    { return "test-model" }

func (m *incompleteStreamModel) Generate(context.Context, fantasy.Call) (*fantasy.Response, error) {
	panic("unexpected Generate")
}

func (m *incompleteStreamModel) GenerateObject(context.Context, fantasy.ObjectCall) (*fantasy.ObjectResponse, error) {
	panic("unexpected GenerateObject")
}

func (m *incompleteStreamModel) StreamObject(context.Context, fantasy.ObjectCall) (fantasy.ObjectStreamResponse, error) {
	panic("unexpected StreamObject")
}

func (m *incompleteStreamModel) Stream(_ context.Context, call fantasy.Call) (fantasy.StreamResponse, error) {
	if isTitleRequest(call.Prompt) {
		return func(yield func(fantasy.StreamPart) bool) {
			yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeTextStart, ID: "title"})
			yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeTextDelta, ID: "title", Delta: "Title"})
			yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeFinish, FinishReason: fantasy.FinishReasonStop})
		}, nil
	}
	m.mu.Lock()
	m.requests++
	m.prompts = append(m.prompts, call.Prompt)
	n := m.requests
	parts := m.steps[len(m.steps)-1]
	if n <= len(m.steps) {
		parts = m.steps[n-1]
	}
	m.mu.Unlock()
	return func(yield func(fantasy.StreamPart) bool) {
		for _, p := range parts {
			if !yield(p) {
				return
			}
		}
	}, nil
}

func (m *incompleteStreamModel) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.requests
}

func incompleteReasoningParts() []fantasy.StreamPart {
	return []fantasy.StreamPart{
		{Type: fantasy.StreamPartTypeReasoningStart, ID: "r1"},
		{Type: fantasy.StreamPartTypeReasoningDelta, ID: "r1", Delta: "incomplete-stream-secret-reasoning"},
		{Type: fantasy.StreamPartTypeReasoningEnd, ID: "r1"},
	}
}

func incompleteProbeToolParts() []fantasy.StreamPart {
	return []fantasy.StreamPart{
		{Type: fantasy.StreamPartTypeToolInputStart, ID: "call-1", ToolCallName: "probe_tool"},
		{Type: fantasy.StreamPartTypeToolInputDelta, ID: "call-1", Delta: "{}"},
		{Type: fantasy.StreamPartTypeToolInputEnd, ID: "call-1"},
		{Type: fantasy.StreamPartTypeToolCall, ID: "call-1", ToolCallName: "probe_tool", ToolCallInput: "{}"},
	}
}

func incompleteTextParts(text string, reason fantasy.FinishReason) []fantasy.StreamPart {
	return []fantasy.StreamPart{
		{Type: fantasy.StreamPartTypeTextStart, ID: "t1"},
		{Type: fantasy.StreamPartTypeTextDelta, ID: "t1", Delta: text},
		{Type: fantasy.StreamPartTypeTextEnd, ID: "t1"},
		{Type: fantasy.StreamPartTypeFinish, FinishReason: reason},
	}
}

// newIncompleteStreamFixture wires a real coordinator + real sessionAgent
// around the given fake provider model, exactly like the recovery-failure
// harness does. The tests that use it shrink the retry backoff first and
// must NOT run in parallel.
func newIncompleteStreamFixture(t *testing.T, fake fantasy.LanguageModel, tools ...fantasy.AgentTool) (*attemptFixture, *resolvedOverrides) {
	t.Helper()
	origBackoff := modelkit.StreamStallRetryBaseBackoff
	modelkit.StreamStallRetryBaseBackoff = time.Millisecond
	t.Cleanup(func() { modelkit.StreamStallRetryBaseBackoff = origBackoff })

	f := newAttemptFixture(t, "incomplete-stream-test", attemptFixtureOpts{noIdle: true, tools: tools})
	cfg, err := config.Init(f.env.workingDir, "", false)
	require.NoError(t, err)
	providerID := "incomplete-stream-test"
	providerCfg := config.ProviderConfig{ID: providerID, Type: "openai", Models: []catwalk.Model{{ID: "test-model", Name: "Test Model", DefaultMaxTokens: 4096}}}
	cfg.Config().Providers.Set(providerID, providerCfg)
	sel := config.SelectedModel{Provider: providerID, Model: "test-model"}
	cfg.Config().Models[config.SelectedModelTypeSmart] = sel
	cfg.Config().Models[config.SelectedModelTypeFast] = sel
	if cfg.Config().Options == nil {
		cfg.Config().Options = &config.Options{}
	}
	f.coord.cfg = cfg
	f.coord.sessions, f.coord.messages, f.coord.permissions = f.env.sessions, f.env.messages, f.env.permissions
	f.coord.history, f.coord.filetracker = f.env.history, *f.env.filetracker
	f.coord.skillTracker = skills.NewTracker(nil)
	model := Model{Model: fake, CatwalkCfg: catwalk.Model{ContextWindow: 200000, DefaultMaxTokens: 1000}, ModelCfg: sel}
	f.sa.config = cfg
	f.sa.SetModels(model, model)
	f.coord.currentAgent = f.sa
	pinned := &resolvedOverrides{smart: model, fast: model, providerCfg: providerCfg}
	return f, pinned
}

func incompleteStreamAssistantRows(t *testing.T, f *attemptFixture) []message.Message {
	t.Helper()
	msgs, err := f.env.messages.List(t.Context(), f.sessID)
	require.NoError(t, err)
	var rows []message.Message
	for _, m := range msgs {
		if m.Role == message.Assistant {
			rows = append(rows, m)
		}
	}
	return rows
}

func TestRunTurnIncompleteStreamReasoningOnlyRetried(t *testing.T) {
	fake := &incompleteStreamModel{steps: [][]fantasy.StreamPart{
		incompleteReasoningParts(), // stream closes without a Finish part
		incompleteTextParts("recovered", fantasy.FinishReasonStop),
	}}
	f, pinned := newIncompleteStreamFixture(t, fake)
	res, err := f.coord.runInternal(t.Context(), f.sessID, "do the work", pinned)
	require.NoError(t, err)
	require.NotNil(t, res)
	require.Equal(t, 2, fake.count(), "provider must be called exactly twice (one retry)")
	rows := incompleteStreamAssistantRows(t, f)
	require.NotEmpty(t, rows)
	require.Equal(t, "recovered", rows[len(rows)-1].FullText(), "the retried step's text must be the final assistant row")
	reasoningOccurrences := 0
	for _, row := range rows {
		if strings.Contains(row.FullReasoningText(), "incomplete-stream-secret-reasoning") {
			reasoningOccurrences++
		}
	}
	require.LessOrEqual(t, reasoningOccurrences, 1, "the discarded incomplete step's reasoning must appear at most once across persisted assistant rows")
}

func TestRunTurnIncompleteStreamToolCallRetriedNotExecuted(t *testing.T) {
	var toolCalls int
	tool := fantasy.NewAgentTool("probe_tool", "count probe calls", func(context.Context, struct{}, fantasy.ToolCall) (fantasy.ToolResponse, error) {
		toolCalls++
		return fantasy.NewTextResponse("probe-result"), nil
	})
	fake := &incompleteStreamModel{steps: [][]fantasy.StreamPart{
		append(incompleteReasoningParts(), incompleteProbeToolParts()...), // no Finish part
		append(append([]fantasy.StreamPart{}, incompleteProbeToolParts()...), fantasy.StreamPart{Type: fantasy.StreamPartTypeFinish, FinishReason: fantasy.FinishReasonToolCalls}),
		incompleteTextParts("done", fantasy.FinishReasonStop),
	}}
	f, pinned := newIncompleteStreamFixture(t, fake, tool)
	res, err := f.coord.runInternal(t.Context(), f.sessID, "do the work", pinned)
	require.NoError(t, err)
	require.NotNil(t, res)
	require.Equal(t, 1, toolCalls, "the tool must execute exactly once — never from the unfinished step")
	require.Equal(t, 3, fake.count(), "provider must be called three times (one retry, then the post-tool step)")
	rows := incompleteStreamAssistantRows(t, f)
	require.NotEmpty(t, rows)
	require.Equal(t, "done", rows[len(rows)-1].FullText())
}

func TestRunTurnIncompleteStreamExhaustionTypedError(t *testing.T) {
	zero, one := 0, 1
	t.Run("zero retries", func(t *testing.T) {
		fake := &incompleteStreamModel{steps: [][]fantasy.StreamPart{incompleteReasoningParts()}}
		f, pinned := newIncompleteStreamFixture(t, fake)
		f.coord.cfg.Config().Options.StreamStallRetries = &zero
		_, err := f.coord.runInternal(t.Context(), f.sessID, "do the work", pinned)
		var inc *retrycls.IncompleteStreamError
		require.ErrorAs(t, err, &inc)
		require.Equal(t, "incomplete-stream-test", inc.Provider)
		require.Equal(t, "test-model", inc.Model)
		require.Equal(t, 0, inc.Retries)
		require.Contains(t, err.Error(), "incomplete-stream-test")
		require.Contains(t, err.Error(), "test-model")
		require.Contains(t, err.Error(), "retried 0 time(s)")
		require.Equal(t, 1, fake.count(), "no retry when the budget is 0")
	})
	t.Run("one retry", func(t *testing.T) {
		fake := &incompleteStreamModel{steps: [][]fantasy.StreamPart{incompleteReasoningParts()}}
		f, pinned := newIncompleteStreamFixture(t, fake)
		f.coord.cfg.Config().Options.StreamStallRetries = &one
		_, err := f.coord.runInternal(t.Context(), f.sessID, "do the work", pinned)
		var inc *retrycls.IncompleteStreamError
		require.ErrorAs(t, err, &inc)
		require.Equal(t, 1, inc.Retries)
		require.Contains(t, err.Error(), "retried 1 time(s)")
		require.Equal(t, 2, fake.count(), "exactly one retry when the budget is 1")
	})
}

// A Drain whose first step ran a tool has already reacted to its notice, so the
// launch gate never re-runs it: a stream cut on a later step must be retried here.
// Revert-check: drop the drainIncompleteStep term and the run ends after two calls.
func TestRunTurnIncompleteStreamDrainAfterToolRetried(t *testing.T) {
	var toolCalls int
	tool := fantasy.NewAgentTool("probe_tool", "count probe calls", func(context.Context, struct{}, fantasy.ToolCall) (fantasy.ToolResponse, error) {
		toolCalls++
		return fantasy.NewTextResponse("probe-result"), nil
	})
	toolStep := append(incompleteProbeToolParts(), fantasy.StreamPart{Type: fantasy.StreamPartTypeFinish, FinishReason: fantasy.FinishReasonToolCalls})
	run := func(t *testing.T, steps ...[]fantasy.StreamPart) (*incompleteStreamModel, error) {
		toolCalls = 0
		fake := &incompleteStreamModel{steps: steps}
		f, pinned := newIncompleteStreamFixture(t, fake, tool)
		f.sa.coord = f.coord
		bindBatchNodeFacts(t, f.coord, f.env.conn, f.env.dbDir)
		seedFixtureJobDebt(t, f.env.conn, f.sessID, "call-"+f.sessID, true)
		_, err := f.coord.runInternal(sessionprompt.WithDrainCall(t.Context()), f.sessID, "", pinned)
		return fake, err
	}
	fake, err := run(t, toolStep, incompleteReasoningParts(), incompleteTextParts("done", fantasy.FinishReasonStop))
	require.NoError(t, err)
	require.Equal(t, 3, fake.count(), "tool step, cut step, retry")
	require.Equal(t, 1, toolCalls, "the completed tool must not run twice")

	fake, err = run(t, incompleteReasoningParts())
	var inc *retrycls.IncompleteStreamError
	require.ErrorAs(t, err, &inc)
	require.Equal(t, 1, fake.count(), "a first-step cut leaves the debt open: the launch gate retries it")
}

func userTexts(prompt fantasy.Prompt) []string {
	var texts []string
	for _, msg := range prompt {
		if msg.Role != fantasy.MessageRoleUser {
			continue
		}
		for _, part := range msg.Content {
			if text, ok := fantasy.AsMessagePart[fantasy.TextPart](part); ok {
				texts = append(texts, text.Text)
			}
		}
	}
	return texts
}

func probeCall(id, input string) []fantasy.StreamPart {
	return []fantasy.StreamPart{
		{Type: fantasy.StreamPartTypeToolInputStart, ID: id, ToolCallName: "probe_tool"},
		{Type: fantasy.StreamPartTypeToolInputDelta, ID: id, Delta: input},
		{Type: fantasy.StreamPartTypeToolInputEnd, ID: id},
		{Type: fantasy.StreamPartTypeToolCall, ID: id, ToolCallName: "probe_tool", ToolCallInput: input},
	}
}

// A step that streams tool-call arguments past the limit runs none of its calls,
// is retried once with a hint, and leaves none of those arguments in the history.
func TestRunTurnRunawayToolInput(t *testing.T) {
	const marker = "degenerate"
	toolCalls := 0
	tool := fantasy.NewAgentTool("probe_tool", "count probe calls", func(context.Context, struct{}, fantasy.ToolCall) (fantasy.ToolResponse, error) {
		toolCalls++
		return fantasy.NewTextResponse("probe-result"), nil
	})
	finish := fantasy.StreamPart{Type: fantasy.StreamPartTypeFinish, FinishReason: fantasy.FinishReasonToolCalls}
	junk := `{"x":"` + strings.Repeat(marker, 10<<10) + `"}` // 100 KB
	runaway := append(append(append(probeCall("a", junk), probeCall("b", junk)...), probeCall("c", junk)...), finish)

	t.Run("recovers after the hint", func(t *testing.T) {
		toolCalls = 0
		fake := &incompleteStreamModel{steps: [][]fantasy.StreamPart{
			append(probeCall("ok", "{}"), finish),
			runaway,
			append(probeCall("ok2", `{"x":"`+strings.Repeat("y", 96<<10)+`"}`), finish), // a legitimate large call
			incompleteTextParts("done", fantasy.FinishReasonStop),
		}}
		f, pinned := newIncompleteStreamFixture(t, fake, tool)
		_, err := f.coord.runInternal(t.Context(), f.sessID, "do the work", pinned)
		require.NoError(t, err)
		require.Equal(t, 4, fake.count())
		require.Equal(t, 2, toolCalls, "only the two good calls ran")
		retry := userTexts(fake.prompts[2])
		require.Contains(t, retry[len(retry)-1], "Nothing was executed", "the hint is the last thing the model reads")
		require.Len(t, retry, len(userTexts(fake.prompts[1]))+1, "the request itself is not repeated")
		for _, row := range incompleteStreamAssistantRows(t, f) {
			for _, call := range row.ToolCalls() {
				require.NotContains(t, call.Input, marker)
			}
		}
	})
	t.Run("a second hit ends the turn", func(t *testing.T) {
		toolCalls = 0
		fake := &incompleteStreamModel{steps: [][]fantasy.StreamPart{runaway}}
		f, pinned := newIncompleteStreamFixture(t, fake, tool)
		_, err := f.coord.runInternal(t.Context(), f.sessID, "do the work", pinned)
		require.Equal(t, retrycls.ExitRunawayToolInput, retrycls.StreamExitReason(err, ""))
		require.Equal(t, 2, fake.count(), "one retry, and the coordinator adds none")
		require.Zero(t, toolCalls)
		rows := incompleteStreamAssistantRows(t, f)
		last := rows[len(rows)-1]
		require.Equal(t, retrycls.RunawayToolInputFinishTitle, last.FinishPart().Message)
		require.Empty(t, last.ToolCalls())
	})
	t.Run("output limit inside a call gets the same hint", func(t *testing.T) {
		toolCalls = 0
		fake := &incompleteStreamModel{steps: [][]fantasy.StreamPart{
			{
				{Type: fantasy.StreamPartTypeToolInputStart, ID: "cut", ToolCallName: "probe_tool"},
				{Type: fantasy.StreamPartTypeToolInputDelta, ID: "cut", Delta: `{"x":"abc`},
				{Type: fantasy.StreamPartTypeFinish, FinishReason: fantasy.FinishReasonLength},
			},
			incompleteTextParts("done", fantasy.FinishReasonStop),
		}}
		f, pinned := newIncompleteStreamFixture(t, fake, tool)
		_, err := f.coord.runInternal(t.Context(), f.sessID, "do the work", pinned)
		require.NoError(t, err)
		require.Equal(t, 2, fake.count())
		retry := userTexts(fake.prompts[1])
		require.Contains(t, retry[len(retry)-1], "output token limit")
	})
}
