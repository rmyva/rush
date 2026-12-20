// Loop-level rate-limit coverage continued: continuation prompts, queued
// admission, the armed-stall-clock invariant, and the wait WARN log. The
// tests shrink package-level timing vars, so NONE may use t.Parallel().
package agent

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"

	"charm.land/catwalk/pkg/catwalk"
	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/drainctl"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/sessionprompt"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/retrycls"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/sync/csync"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestRunInternal_RateLimitContinuationPrompt: the rate-limit leg keeps the
// continuation branch — a partial-content 429 attempt's retry goes through
// shouldContinueTurn, so the next call's prompt is a continuation prompt.
//
// Revert-check: hoisting the `attempt > maxRetries { break }` (or the
// transient-only continuation) above the rate-limit branch so a 429 never
// continues — the second prompt stays the original and this test goes red.
func TestRunInternal_RateLimitContinuationPrompt(t *testing.T) {
	shrinkRateLimitVars(t, time.Millisecond, 10*time.Millisecond, time.Second, time.Millisecond, time.Millisecond)
	partial := []message.ContentPart{message.TextContent{Text: "partial answer so far"}}
	res, calls, prompts, err := rateLimitLoopRun(t, t.Context(), "test-rl-continuation", nil,
		func(t *testing.T, env *fakeEnv, sess session.Session, ctx context.Context, n int, call SessionAgentCall) (*fantasy.AgentResult, error) {
			if n == 0 {
				return rateLimitAttemptWithParts(t, env, sess, ctx, call, partial, rateLimit429Err())
			}
			return &fantasy.AgentResult{}, nil
		})
	require.NoError(t, err)
	require.NotNil(t, res)
	require.Equal(t, 2, calls)
	require.Len(t, prompts, 2)
	hasPrefix := strings.HasPrefix(prompts[1], retrycls.ContinuationPromptPrefixPartialText) ||
		strings.HasPrefix(prompts[1], retrycls.ContinuationPromptPrefixNoText)
	require.True(t, hasPrefix, "the retry after a partial-content 429 must send a continuation prompt, got %q", prompts[1])
}

// TestRunInternal_RateLimitQueuedAdmissionNotRetried: the R7-1 wasQueued
// break fires before any rate-limit classification, so a queued admission
// with a 429 evidence row is never waited on or retried.
//
// Revert-check: moving the rate-limit branch above the wasQueued break (or
// dropping the break) makes the mock run twice.
func TestRunInternal_RateLimitQueuedAdmissionNotRetried(t *testing.T) {
	shrinkRateLimitVars(t, time.Millisecond, 10*time.Millisecond, time.Second, time.Millisecond, time.Millisecond)
	const providerID = "test-rl-queued"
	const prompt = "queued prompt that dies a 429 death"
	env := testEnv(t)
	cfg, err := config.Init(env.workingDir, "", false)
	require.NoError(t, err)
	// Default config: maxRetries = 2, so a retried 429 would re-call.
	coord, sess, calls := func() (*coordinator, session.Session, *int) {
		cfg.Config().Providers.Set(providerID, config.ProviderConfig{
			ID: providerID, Type: "openai",
			Models: []catwalk.Model{{ID: "test-model", Name: "Test Model", DefaultMaxTokens: 4096}},
		})
		sel := config.SelectedModel{Provider: providerID, Model: "test-model"}
		cfg.Config().Models[config.SelectedModelTypeSmart] = sel
		cfg.Config().Models[config.SelectedModelTypeFast] = sel
		coord := &coordinator{
			cfg: cfg, sessions: env.sessions, messages: env.messages,
			modelCache: csync.NewMap[string, cachedModelPair](),
		}
		sess, err := env.sessions.Create(t.Context(), "rl-queued")
		require.NoError(t, err)
		calls := 0
		coord.currentAgent = newMockAgent(providerID, 4096, func(ctx context.Context, call SessionAgentCall) (*fantasy.AgentResult, error) {
			calls++
			badRow, err := env.messages.Create(t.Context(), sess.ID, message.CreateMessageParams{
				Role: message.Assistant,
				Parts: []message.ContentPart{
					message.Finish{Reason: message.FinishReasonError, Message: "Rate limit reached for requests"},
				},
			})
			require.NoError(t, err)
			require.NotNil(t, call.OnAssistantMessageCreated)
			call.OnAssistantMessageCreated(badRow.ID)
			if adm := agentcall.TurnAdmissionFrom(ctx); adm != nil {
				adm.MarkQueued()
			}
			return nil, nil
		})
		return coord, sess, &calls
	}()
	pinned, err := coord.resolveSessionModels(t.Context(), sess.ID)
	require.NoError(t, err)
	res, err := coord.runInternal(t.Context(), sess.ID, prompt, pinned)
	require.NoError(t, err, "the queued contract must be preserved upward: (nil, nil)")
	assert.Nil(t, res)
	require.Equal(t, 1, *calls, "a queued admission ends the loop before the rate-limit branch ever waits")
}

// TestRunInternal_RateLimitNoArmedStallClock observes the rate-limit wait
// after its timer is created and verifies the stall clock is disarmed there.
// Cancellation from the hook prevents another provider attempt.
//
// Revert-check: arming the stall clock before the wait makes the recorded
// state true and this test fails after runInternal returns.
func TestRunInternal_RateLimitNoArmedStallClock(t *testing.T) {
	shrinkRateLimitVars(t, time.Minute, time.Minute, time.Hour, time.Minute, time.Millisecond)
	var sessID string
	var armedDuringWait bool
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	observed := false
	ctx = retrycls.WithRateLimitWaitObservation(ctx, func() {
		observed = true
		if sessID != "" {
			_, armedDuringWait = drainctl.StallClockForTest(sessID)
		}
		cancel()
	})
	_, calls, _, err := rateLimitLoopRun(t, ctx, "test-rl-no-stall-clock", nil,
		func(t *testing.T, env *fakeEnv, sess session.Session, callCtx context.Context, n int, call SessionAgentCall) (*fantasy.AgentResult, error) {
			if n == 0 {
				sessID = sess.ID
				return rateLimitErrorAttempt(t, env, sess, callCtx, call, rateLimit429Err())
			}
			t.Fatal("cancelled rate-limit wait must not start another provider attempt")
			return nil, nil
		})
	require.True(t, observed, "wait observation must execute")
	require.NotEmpty(t, sessID, "wait hook must run after the failed attempt")
	require.False(t, armedDuringWait, "stall clock must be disarmed inside the rate-limit wait")
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, calls)
}

// TestRunInternal_RateLimitWaitWarnLog: the rate-limit branch emits exactly
// its one WARN with attempt=1 and a wait_until=HH:MM field.
//
// Revert-check: removing the slog.Warn("coordinator: provider rate limit,
// waiting before next attempt") call — or logging attempt as the loop's
// attempt counter — turns an assertion red.
func TestRunInternal_RateLimitWaitWarnLog(t *testing.T) {
	shrinkRateLimitVars(t, 5*time.Millisecond, 10*time.Millisecond, time.Second, time.Millisecond, time.Millisecond)
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	_, calls, _, err := rateLimitLoopRun(t, t.Context(), "test-rl-warn-log", nil,
		func(t *testing.T, env *fakeEnv, sess session.Session, ctx context.Context, n int, call SessionAgentCall) (*fantasy.AgentResult, error) {
			if n == 0 {
				return rateLimitErrorAttempt(t, env, sess, ctx, call, rateLimit429Err())
			}
			return &fantasy.AgentResult{}, nil
		})
	require.NoError(t, err)
	require.Equal(t, 2, calls)

	out := buf.String()
	require.Contains(t, out, "provider rate limit", "the dedicated rate-limit WARN must be logged")
	require.Regexp(t, regexp.MustCompile(`attempt=1\b`), out, "the wait counter, not the transient attempt counter, is logged")
	require.Regexp(t, regexp.MustCompile(`wait_until=\d{2}:\d{2}`), out)
	require.NotContains(t, out, "retrying transient turn failure", "a 429 must not take the transient log line")
}

// multiStepRateLimitModel scripts a multi-step turn: step 1 calls a
// side-effect tool, step 2's request fails with err, and every later request
// answers final text only when the tool result is still in the prompt
// (otherwise it re-issues the tool call, so a retry that loses completed
// tool results shows up as a second tool execution).
type multiStepRateLimitModel struct {
	mu       sync.Mutex
	requests int
	err      *fantasy.ProviderError
}

func (m *multiStepRateLimitModel) Provider() string { return "multi-step-rl" }
func (m *multiStepRateLimitModel) Model() string    { return "test-model" }
func (m *multiStepRateLimitModel) Generate(context.Context, fantasy.Call) (*fantasy.Response, error) {
	panic("unexpected Generate")
}

func (m *multiStepRateLimitModel) GenerateObject(context.Context, fantasy.ObjectCall) (*fantasy.ObjectResponse, error) {
	panic("unexpected GenerateObject")
}

func (m *multiStepRateLimitModel) StreamObject(context.Context, fantasy.ObjectCall) (fantasy.ObjectStreamResponse, error) {
	panic("unexpected StreamObject")
}

func (m *multiStepRateLimitModel) requestCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.requests
}

func multiStepToolCallStream() fantasy.StreamResponse {
	return func(yield func(fantasy.StreamPart) bool) {
		yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeToolCall, ID: "side-1", ToolCallName: "side_effect", ToolCallInput: `{}`})
		yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeFinish, FinishReason: fantasy.FinishReasonToolCalls})
	}
}

func multiStepTextStream(text string) fantasy.StreamResponse {
	return func(yield func(fantasy.StreamPart) bool) {
		yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeTextStart, ID: "final"})
		yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeTextDelta, ID: "final", Delta: text})
		yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeFinish, FinishReason: fantasy.FinishReasonStop})
	}
}

func (m *multiStepRateLimitModel) Stream(_ context.Context, call fantasy.Call) (fantasy.StreamResponse, error) {
	if isTitleRequest(call.Prompt) {
		return multiStepTextStream("title"), nil
	}
	m.mu.Lock()
	m.requests++
	n := m.requests
	m.mu.Unlock()
	switch {
	case n == 1:
		return multiStepToolCallStream(), nil
	case n == 2:
		return nil, m.err
	case promptHasToolResultText(call.Prompt, "side-effect-result"):
		return multiStepTextStream("final answer"), nil
	default:
		return multiStepToolCallStream(), nil
	}
}

// multiStepRLFixture is a Drain turn driven through the real sessionAgent,
// with the batch facts and seeded debt a Drain needs to commit, and the
// coordinator retry loop wrapped around it.
type multiStepRLFixture struct {
	coord     *coordinator
	sessID    string
	pinned    *resolvedOverrides
	model     *multiStepRateLimitModel
	toolCalls *int
	logs      *bytes.Buffer
}

func newMultiStepRLFixture(t *testing.T, providerErr *fantasy.ProviderError, name string, budget time.Duration) *multiStepRLFixture {
	t.Helper()
	shrinkRateLimitVars(t, time.Millisecond, 10*time.Millisecond, budget, time.Millisecond, time.Millisecond)
	prevRetries := agentcall.ProviderMaxRetries
	agentcall.ProviderMaxRetries = 0
	t.Cleanup(func() { agentcall.ProviderMaxRetries = prevRetries })
	var buf bytes.Buffer
	prevLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prevLogger) })

	env := testEnv(t)
	cfg, err := config.Init(env.workingDir, "", false)
	require.NoError(t, err)
	const providerID = "multi-step-rl"
	cfg.Config().Providers.Set(providerID, config.ProviderConfig{
		ID: providerID, Type: "openai",
		Models: []catwalk.Model{{ID: "test-model", Name: "Test Model", DefaultMaxTokens: 4096}},
	})
	sel := config.SelectedModel{Provider: providerID, Model: "test-model"}
	cfg.Config().Models[config.SelectedModelTypeSmart] = sel
	cfg.Config().Models[config.SelectedModelTypeFast] = sel

	var toolCalls int
	tool := fantasy.NewAgentTool("side_effect", "count side effect", func(context.Context, struct{}, fantasy.ToolCall) (fantasy.ToolResponse, error) {
		toolCalls++
		return fantasy.NewTextResponse("side-effect-result"), nil
	})
	model := &multiStepRateLimitModel{err: providerErr}
	sa := testSessionAgent(env, model, model, "test system prompt", tool).(*sessionAgent)
	sa.SetTimeoutOptions(false, time.Hour)
	sa.streamWatchdogTick = time.Hour

	coord := &coordinator{
		cfg: cfg, sessions: env.sessions, messages: env.messages,
		modelCache: csync.NewMap[string, cachedModelPair](),
	}
	coord.currentAgent = sa
	sa.coord = coord
	bindBatchNodeFacts(t, coord, env.conn, env.dbDir)
	sess, err := env.sessions.Create(t.Context(), name)
	require.NoError(t, err)
	seedFixtureJobDebt(t, env.conn, sess.ID, "call-"+name, true)
	_, err = env.messages.Create(t.Context(), sess.ID, message.CreateMessageParams{
		Role: message.User, Parts: []message.ContentPart{message.TextContent{Text: "do the thing"}},
	})
	require.NoError(t, err)
	pinned, err := coord.resolveSessionModels(t.Context(), sess.ID)
	require.NoError(t, err)
	pinned.smart.Model = model
	pinned.fast.Model = model
	return &multiStepRLFixture{coord: coord, sessID: sess.ID, pinned: pinned, model: model, toolCalls: &toolCalls, logs: &buf}
}

// TestRunInternal_MultiStepRateLimitAfterToolRetries: a non-quota 429 on a
// later step of a Drain turn (after step 1 already ran a tool) must use the
// coordinator's rate-limit wait and retry the turn, not end the run.
func TestRunInternal_MultiStepRateLimitAfterToolRetries(t *testing.T) {
	f := newMultiStepRLFixture(t, rateLimit429Err(), "multi-step-rl", time.Second)
	res, err := f.coord.runInternal(sessionprompt.WithDrainCall(t.Context()), f.sessID, "", f.pinned)
	require.NoError(t, err, "a later-step 429 after tools ran must be waited out, not end the run")
	require.NotNil(t, res)
	require.Equal(t, 1, *f.toolCalls, "the completed tool must not run twice on the rate-limit retry")
	require.Equal(t, 3, f.model.requestCount(), "tool call, one 429, then the successful retry")
	logs := f.logs.String()
	require.Contains(t, logs, "coordinator: provider rate limit, waiting before next attempt")
	require.Regexp(t, regexp.MustCompile(`attempt=1\b`), logs)

	msgs, err := f.coord.messages.List(t.Context(), f.sessID)
	require.NoError(t, err)
	userPrompts := 0
	finalText := ""
	for _, m := range msgs {
		if m.Role == message.User && m.FullText() == "do the thing" {
			userPrompts++
		}
		if m.Role == message.Assistant && m.FinishReason() == message.FinishReasonEndTurn {
			finalText = m.FullText()
		}
	}
	require.Equal(t, 1, userPrompts, "the user prompt must not be duplicated in history")
	require.Equal(t, "final answer", finalText)
}

// TestRunInternal_MultiStepQuotaLimitFailsFast: a hard quota/usage-limit 429
// on the same later step must still fail fast, with no rate-limit wait.
func TestRunInternal_MultiStepQuotaLimitFailsFast(t *testing.T) {
	f := newMultiStepRLFixture(t, quotaLimitProviderErr, "multi-step-quota", time.Second)
	res, err := f.coord.runInternal(sessionprompt.WithDrainCall(t.Context()), f.sessID, "", f.pinned)
	require.Error(t, err, "a quota-wall 429 must fail fast")
	var pe *fantasy.ProviderError
	require.ErrorAs(t, err, &pe)
	require.Equal(t, http.StatusTooManyRequests, pe.StatusCode)
	require.Nil(t, res)
	require.Equal(t, 2, f.model.requestCount(), "a quota wall must not be retried")
	require.Equal(t, 1, *f.toolCalls)
	require.NotContains(t, f.logs.String(), "provider rate limit")
}

// TestRunInternal_MultiStepExplicitZeroRetriesFailsFast: an operator's explicit
// stream_stall_retries=0 disables the later-step wait too.
func TestRunInternal_MultiStepExplicitZeroRetriesFailsFast(t *testing.T) {
	f := newMultiStepRLFixture(t, rateLimit429Err(), "multi-step-zero", time.Second)
	zero := 0
	opts := f.coord.cfg.Config().Options
	require.NotNil(t, opts)
	opts.StreamStallRetries = &zero
	res, err := f.coord.runInternal(sessionprompt.WithDrainCall(t.Context()), f.sessID, "", f.pinned)
	require.Error(t, err)
	require.Nil(t, res)
	require.Equal(t, 2, f.model.requestCount(), "explicit zero retries: no wait and no retry")
	require.NotContains(t, f.logs.String(), "provider rate limit")
}

// TestRunInternal_MultiStepRateLimitBudgetExhausted: the rate-limit budget
// still bounds the later-step wait; exhaustion surfaces the original 429.
func TestRunInternal_MultiStepRateLimitBudgetExhausted(t *testing.T) {
	f := newMultiStepRLFixture(t, rateLimit429Err(), "multi-step-budget", 0)
	res, err := f.coord.runInternal(sessionprompt.WithDrainCall(t.Context()), f.sessID, "", f.pinned)
	require.Error(t, err)
	var pe *fantasy.ProviderError
	require.ErrorAs(t, err, &pe)
	require.Equal(t, http.StatusTooManyRequests, pe.StatusCode)
	require.Equal(t, "Rate limit reached for requests", pe.Message, "the original 429 must surface")
	require.Nil(t, res)
	require.Equal(t, 2, f.model.requestCount(), "budget exhaustion must not retry")
	require.Contains(t, f.logs.String(), "provider rate limit", "the wait path must be reached")
}

// TestRunInternal_MultiStepRateLimitWaitContextCanceled: context
// cancellation during the later-step wait still ends the run with ctx.Err().
func TestRunInternal_MultiStepRateLimitWaitContextCanceled(t *testing.T) {
	f := newMultiStepRLFixture(t, rateLimit429Err(), "multi-step-cancel", time.Hour)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	waits := 0
	f.coord.SetRateLimitNotify(func(_ string, _ time.Time, attempt int) {
		waits++
		require.Equal(t, 1, attempt)
		cancel()
	})
	_, err := f.coord.runInternal(sessionprompt.WithDrainCall(ctx), f.sessID, "", f.pinned)
	require.Equal(t, 1, waits, "the rate-limit wait must be reached")
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 2, f.model.requestCount())
}
