// Regression coverage for the coordinator's dedicated 429-non-quota
// rate-limit wait budget (coordinator_rate_limit.go and the rate-limit leg
// of the retry loop in coordinator_run.go). Each test's header comment names
// the single production line it must catch. The tests shrink package-level
// timing vars, so NONE of them may use t.Parallel().
package agent

import (
	"context"
	"math"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/sessionprompt"

	"charm.land/catwalk/pkg/catwalk"
	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/retrycls"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/sync/csync"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

// shrinkRateLimitVars replaces the package-level rate-limit timing vars (and
// the transient backoff) with test-sized values. Global state: NEVER call
// from a t.Parallel() test.
func shrinkRateLimitVars(t *testing.T, base, maxWait, budget, tick, backoff time.Duration) {
	t.Helper()
	obu, ot, osb := rateLimitBudget, rateLimitWaitTick, modelkit.StreamStallRetryBaseBackoff
	restoreSchedule := retrycls.SetRateLimitScheduleForTest(base, maxWait)
	rateLimitBudget, rateLimitWaitTick, modelkit.StreamStallRetryBaseBackoff = budget, tick, backoff
	t.Cleanup(func() {
		restoreSchedule()
		rateLimitBudget, rateLimitWaitTick, modelkit.StreamStallRetryBaseBackoff = obu, ot, osb
	})
}

// rateLimit429Err is the canonical non-quota 429 provider error (no quota
// substring, so isQuotaLimit is false).
func rateLimit429Err() *fantasy.ProviderError {
	return &fantasy.ProviderError{
		StatusCode: http.StatusTooManyRequests,
		Title:      "rate_limit_exceeded",
		Message:    "Rate limit reached for requests",
	}
}

// rateLimitLoopRun wires the standard retry-loop harness (testEnv, config
// init, mock agent) with a default-config coordinator whose n-th mock call
// (0-based) is handled by fn. It returns the runInternal outcome plus the
// call count and prompts seen.
func rateLimitLoopRun(t *testing.T, ctx context.Context, providerID string, cfgMut func(*config.Config), fn func(t *testing.T, env *fakeEnv, sess session.Session, callCtx context.Context, n int, call SessionAgentCall) (*fantasy.AgentResult, error)) (*fantasy.AgentResult, int, []string, error) {
	t.Helper()
	return rateLimitLoopRunWith(t, ctx, providerID, cfgMut, nil, fn)
}

// rateLimitLoopRunWith is rateLimitLoopRun with a hook on the coordinator
// before the run starts.
func rateLimitLoopRunWith(t *testing.T, ctx context.Context, providerID string, cfgMut func(*config.Config), coordMut func(*coordinator), fn func(t *testing.T, env *fakeEnv, sess session.Session, callCtx context.Context, n int, call SessionAgentCall) (*fantasy.AgentResult, error)) (*fantasy.AgentResult, int, []string, error) {
	t.Helper()
	env := testEnv(t)
	cfg, err := config.Init(env.workingDir, "", false)
	require.NoError(t, err)
	cfg.Config().Providers.Set(providerID, config.ProviderConfig{
		ID: providerID, Type: "openai",
		Models: []catwalk.Model{{ID: "test-model", Name: "Test Model", DefaultMaxTokens: 4096}},
	})
	sel := config.SelectedModel{Provider: providerID, Model: "test-model"}
	cfg.Config().Models[config.SelectedModelTypeSmart] = sel
	cfg.Config().Models[config.SelectedModelTypeFast] = sel
	if cfgMut != nil {
		cfgMut(cfg.Config())
	}
	// permissions/history/filetracker are required: when cfg.Agents ends up
	// with a coder entry (e.g. after a cfgMut sets Options), resolveSessionModels
	// runs pinCallTools -> buildTools, and buildTools hands c.permissions to
	// tools.NewBashTool — a nil there is a guaranteed panic.
	coord := &coordinator{
		cfg: cfg, sessions: env.sessions, messages: env.messages,
		permissions: env.permissions, history: env.history, filetracker: *env.filetracker,
		modelCache: csync.NewMap[string, cachedModelPair](),
	}
	if coordMut != nil {
		coordMut(coord)
	}
	sess, err := env.sessions.Create(t.Context(), "rl-loop-"+providerID)
	require.NoError(t, err)

	calls := 0
	var prompts []string
	coord.currentAgent = newMockAgent(providerID, 4096, func(ctx context.Context, call SessionAgentCall) (*fantasy.AgentResult, error) {
		n := calls
		calls++
		prompts = append(prompts, call.Prompt)
		return fn(t, &env, sess, ctx, n, call)
	})
	pinned, err := coord.resolveSessionModels(t.Context(), sess.ID)
	require.NoError(t, err)
	res, err := coord.runInternal(ctx, sess.ID, "do the thing", pinned)
	return res, calls, prompts, err
}

// rateLimitErrorAttempt writes an error-finish, no-progress assistant row,
// fires OnAssistantMessageCreated, and returns a 429 provider error.
func rateLimitErrorAttempt(t *testing.T, env *fakeEnv, sess session.Session, ctx context.Context, call SessionAgentCall, err429 error) (*fantasy.AgentResult, error) {
	return rateLimitAttemptWithParts(t, env, sess, ctx, call, nil, err429)
}

// rateLimitAttemptWithParts is rateLimitErrorAttempt with extra leading
// content parts (the partial-content continuation shape).
func rateLimitAttemptWithParts(t *testing.T, env *fakeEnv, sess session.Session, ctx context.Context, call SessionAgentCall, extra []message.ContentPart, err429 error) (*fantasy.AgentResult, error) {
	t.Helper()
	parts := append([]message.ContentPart{}, extra...)
	parts = append(parts, message.Finish{Reason: message.FinishReasonError, Message: "Rate limit reached for requests"})
	row, err := env.messages.Create(ctx, sess.ID, message.CreateMessageParams{
		Role: message.Assistant, Parts: parts,
	})
	require.NoError(t, err)
	if call.OnAssistantMessageCreated != nil {
		call.OnAssistantMessageCreated(row.ID)
	}
	return nil, err429
}

// TestClassifyProviderError_RateLimitClass: the non-quota 429 branch of
// classifyProviderError must return classRateLimit (not classTransient,
// not classTerminal), with quota 429 staying terminal.
//
// Revert-check: reverting the 429 non-quota return to classTransient turns
// the first assertion red; reverting isQuotaLimit's classification turns the
// second red.
func TestClassifyProviderError_RateLimitClass(t *testing.T) {
	require.Equal(t, classRateLimit, classifyProviderError(rateLimit429Err()))
	require.Equal(t, classTerminal, classifyProviderError(quotaLimitProviderErr))
	retryErr := &fantasy.RetryError{Errors: []error{rateLimit429Err()}}
	require.Equal(t, classRateLimit, classifyProviderError(retryErr), "errors.As must reach the ProviderError through RetryError")
	require.Equal(t, classTransient, classifyProviderError(&fantasy.ProviderError{StatusCode: http.StatusServiceUnavailable}))
	require.Equal(t, classTerminal, classifyProviderError(&fantasy.ProviderError{StatusCode: http.StatusUnauthorized}))
}

// TestRetryAfter_Table: retryAfter's header parsing — retry-after-ms wins
// over retry-after, seconds and HTTP-date both parse, everything positive is
// capped at the per-wait cap, missing/unparseable/past-date yields false.
//
// Revert-check: removing the retry-after-ms pass (or the cap) flips an
// assertion red.
func TestRetryAfter_Table(t *testing.T) {
	restoreMax := retrycls.SetRateLimitScheduleForTest(retrycls.RateLimitBaseWait(), time.Minute)
	t.Cleanup(restoreMax)

	pe := func(headers map[string]string) *fantasy.ProviderError {
		return &fantasy.ProviderError{StatusCode: 429, ResponseHeaders: headers}
	}

	d, ok := retrycls.RetryAfter(pe(map[string]string{"retry-after": "30"}))
	require.True(t, ok)
	require.Equal(t, 30*time.Second, d)

	// Revert-check: an exact-key lookup misses net/http's canonical header names.
	d, ok = retrycls.RetryAfter(pe(map[string]string{"Retry-After": "30"}))
	require.True(t, ok)
	require.Equal(t, 30*time.Second, d)
	d, ok = retrycls.RetryAfter(pe(map[string]string{"Retry-After-Ms": "1500", "Retry-After": "30"}))
	require.True(t, ok)
	require.Equal(t, 1500*time.Millisecond, d)

	d, ok = retrycls.RetryAfter(pe(map[string]string{"retry-after-ms": "1500"}))
	require.True(t, ok)
	require.Equal(t, 1500*time.Millisecond, d)

	d, ok = retrycls.RetryAfter(pe(map[string]string{"retry-after-ms": "1500", "retry-after": "30"}))
	require.True(t, ok)
	require.Equal(t, 1500*time.Millisecond, d, "ms key must win when both are present")

	future := time.Now().Add(2 * time.Hour).UTC().Format(http.TimeFormat)
	d, ok = retrycls.RetryAfter(pe(map[string]string{"retry-after": future}))
	require.True(t, ok)
	require.Positive(t, d)
	require.LessOrEqual(t, d, retrycls.RateLimitMaxWait(), "HTTP-date waits are capped too")

	for _, tc := range []struct {
		header string
		want   time.Duration
	}{
		{"59999", 59999 * time.Millisecond},
		{"60000", time.Minute},
		{"60001", time.Minute},
		{"9223372036855", time.Minute},
		{"9223372036854775808", time.Minute},
		{"+9223372036854775808", time.Minute},
	} {
		d, ok = retrycls.RetryAfter(pe(map[string]string{"retry-after-ms": tc.header}))
		require.True(t, ok, tc.header)
		require.Equal(t, tc.want, d, tc.header)
	}
	for _, bad := range []string{"1.5", "1e3", "-1", "NaN", "+Inf", "-Inf"} {
		d, ok = retrycls.RetryAfter(pe(map[string]string{"retry-after-ms": bad, "retry-after": "2"}))
		require.True(t, ok, bad)
		require.Equal(t, 2*time.Second, d, bad)
	}
	for _, header := range []string{"NaN", "+Inf", "-Inf", "-1", "0", "1e309"} {
		_, ok = retrycls.RetryAfter(pe(map[string]string{"retry-after": header}))
		require.False(t, ok, header)
	}
	for _, header := range []string{"1e300", "9223372036854775807", "99999"} {
		d, ok = retrycls.RetryAfter(pe(map[string]string{"retry-after": header}))
		require.True(t, ok, header)
		require.Equal(t, time.Minute, d, header)
	}
	_, ok = retrycls.RetryAfter(pe(map[string]string{"retry-after-ms": "-1", "retry-after": "2"}))
	require.True(t, ok)
	_, ok = retrycls.RetryAfter(pe(map[string]string{"retry-after-ms": "1.5"}))
	require.False(t, ok)

	restoreTiny := retrycls.SetRateLimitScheduleForTest(retrycls.RateLimitBaseWait(), 1500*time.Microsecond)
	t.Cleanup(restoreTiny)
	for _, tc := range []struct {
		header string
		want   time.Duration
	}{{"1", time.Millisecond}, {"2", 1500 * time.Microsecond}} {
		d, ok = retrycls.RetryAfter(pe(map[string]string{"retry-after-ms": tc.header}))
		require.True(t, ok)
		require.Equal(t, tc.want, d)
	}

	_, ok = retrycls.RetryAfter(pe(nil))
	require.False(t, ok)
	_, ok = retrycls.RetryAfter(pe(map[string]string{"x-other": "1"}))
	require.False(t, ok)

	past := time.Now().Add(-time.Hour).UTC().Format(http.TimeFormat)
	_, ok = retrycls.RetryAfter(pe(map[string]string{"retry-after": past}))
	require.False(t, ok, "a past HTTP date is no usable wait")

	_, ok = retrycls.RetryAfter(pe(map[string]string{"retry-after": "not-a-number"}))
	require.False(t, ok)
}

func TestRateLimitWaitForSaturates(t *testing.T) {
	restoreJitter := retrycls.SetRateLimitJitterSourceForTest(func() float64 { return 0.5 })
	t.Cleanup(restoreJitter)
	restoreSaturate := retrycls.SetRateLimitScheduleForTest(4_000_000_000_000_000_000, 9_000_000_000_000_000_000)
	t.Cleanup(restoreSaturate)
	require.Equal(t, time.Duration(9_000_000_000_000_000_000), retrycls.RateLimitWaitFor(nil, 1))
	restoreSaturate()
	restoreProd := retrycls.SetRateLimitScheduleForTest(10*time.Second, 5*time.Minute)
	t.Cleanup(restoreProd)
	for _, tc := range []struct {
		prior int
		want  time.Duration
	}{
		{0, 10 * time.Second},
		{1, 30 * time.Second},
		{2, 90 * time.Second},
		{3, 270 * time.Second},
		{4, 5 * time.Minute},
		{19, 5 * time.Minute},
		{math.MaxInt - 1, 5 * time.Minute},
		{math.MaxInt, 5 * time.Minute},
	} {
		require.Equal(t, tc.want, retrycls.RateLimitWaitFor(nil, tc.prior), "prior waits %d", tc.prior)
	}
}

// TestRunInternal_RateLimitRetriesBeyondMaxRetries: the rate-limit leg does
// NOT increment attempt, so 4x429-then-success succeeds even though
// maxRetries is the default 2 (5 provider calls total).
//
// Revert-check: incrementing attempt in the rate-limit branch (or letting
// the 429 hit the transient `attempt > maxRetries` break) stops at 3 calls
// and this test goes red.
func TestRunInternal_RateLimitRetriesBeyondMaxRetries(t *testing.T) {
	shrinkRateLimitVars(t, time.Millisecond, 10*time.Millisecond, time.Second, time.Millisecond, time.Millisecond)
	rlErr := rateLimit429Err()
	res, calls, _, err := rateLimitLoopRun(t, t.Context(), "test-rl-beyond-max", nil,
		func(t *testing.T, env *fakeEnv, sess session.Session, ctx context.Context, n int, call SessionAgentCall) (*fantasy.AgentResult, error) {
			if n < 4 {
				return rateLimitErrorAttempt(t, env, sess, ctx, call, rlErr)
			}
			return &fantasy.AgentResult{}, nil
		})
	require.NoError(t, err)
	require.NotNil(t, res)
	require.Equal(t, 5, calls, "4 rate-limit waits + the success call, regardless of maxRetries=2")
}

// TestRunInternal_RateLimitBudgetExhausted: waitRateLimit's
// `*spent >= rateLimitBudget` exhaustion check ends the loop with the
// ORIGINAL 429 error after exactly one call.
//
// Revert-check: ignoring the exhausted error (or surfacing the budget error
// instead of the original 429) turns an assertion red.
func TestRunInternal_RateLimitBudgetExhausted(t *testing.T) {
	shrinkRateLimitVars(t, time.Millisecond, 10*time.Millisecond, 0, time.Millisecond, time.Millisecond)
	rlErr := rateLimit429Err()
	res, calls, _, err := rateLimitLoopRun(t, t.Context(), "test-rl-budget-zero", nil,
		func(t *testing.T, env *fakeEnv, sess session.Session, ctx context.Context, n int, call SessionAgentCall) (*fantasy.AgentResult, error) {
			return rateLimitErrorAttempt(t, env, sess, ctx, call, rlErr)
		})
	require.Error(t, err)
	require.ErrorIs(t, err, rlErr, "the ORIGINAL 429 must surface, not the budget error")
	require.Nil(t, res)
	require.Equal(t, 1, calls)
}

// TestRunInternal_RateLimitFailingFactsEndsAfterOneAttempt pins the F3
// END-TO-END bound: with the batch runtime ON and a BOUND fact source whose
// liveness read fails at runtime, the retry loop must end with the ORIGINAL
// provider error after at most one attempt. Before the fix the loop's
// rate-limit branch had no attempt cap and the failed read paused the budget
// forever: the fixture spun re-running the attempt and re-reading the
// ever-growing history (the CI 600s hang, run 39139589128).
//
// Revert-check: restoring hasLiveTreeWork's `if err != nil { return true }`
// makes the wait never exhaust the (zero) budget: the mock is called a second
// time and the test never returns (the CI hang).
func TestRunInternal_RateLimitFailingFactsEndsAfterOneAttempt(t *testing.T) {
	shrinkRateLimitVars(t, time.Millisecond, 10*time.Millisecond, 0, time.Millisecond, time.Millisecond)
	rlErr := rateLimit429Err()
	res, calls, _, err := rateLimitLoopRunWith(t, t.Context(), "test-rl-failing-facts", nil,
		func(c *coordinator) {
			BindCoordinatorBatchCutoverFacts(c, rateLimitFailedBatchFacts{})
			t.Cleanup(func() { coordinatorBatchCutoverFactsBindings.Delete(c) })
		},
		func(t *testing.T, env *fakeEnv, sess session.Session, ctx context.Context, n int, call SessionAgentCall) (*fantasy.AgentResult, error) {
			return rateLimitErrorAttempt(t, env, sess, ctx, call, rlErr)
		})
	require.Error(t, err)
	require.ErrorIs(t, err, rlErr, "the ORIGINAL 429 must surface, not a facts error")
	require.Nil(t, res)
	require.Equal(t, 1, calls, "a failed liveness read buys no second attempt")
}

// TestRunInternal_RateLimitWaitContextDeadline: the ctx.Done() select inside
// waitRateLimit must surface ctx.Err().
//
// Revert-check: removing the ctx.Done() case from waitRateLimit's select
// makes the wait run to completion and this test goes red.
func TestRunInternal_RateLimitWaitContextDeadline(t *testing.T) {
	shrinkRateLimitVars(t, time.Minute, time.Minute, time.Hour, 10*time.Millisecond, time.Millisecond)
	// Cancel at the wait notification, after retry evidence has been read.
	// Cancelling in the provider can instead abort those DB reads and return
	// the original 429 without ever entering waitRateLimit.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	waits := 0
	_, calls, _, err := rateLimitLoopRunWith(t, ctx, "test-rl-ctx-deadline", nil,
		func(c *coordinator) {
			c.SetRateLimitNotify(func(_ string, _ time.Time, attempt int) {
				waits++
				require.Equal(t, 1, attempt)
				cancel()
			})
		},
		func(t *testing.T, env *fakeEnv, sess session.Session, callCtx context.Context, n int, call SessionAgentCall) (*fantasy.AgentResult, error) {
			return rateLimitErrorAttempt(t, env, sess, callCtx, call, rateLimit429Err())
		})
	require.Equal(t, 1, waits, "the rate-limit wait must actually be reached")
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, calls)
}

// TestRunInternal_RateLimitDrainIsOneAttempt: the IsDrain maxRetries=0
// override disables the rate-limit wait too.
//
// Revert-check: dropping the `if maxRetries == 0 { break }` inside the
// rate-limit branch makes the Drain wait and re-call — this test goes red.
func TestRunInternal_RateLimitDrainIsOneAttempt(t *testing.T) {
	shrinkRateLimitVars(t, time.Millisecond, 10*time.Millisecond, time.Second, time.Millisecond, time.Millisecond)
	rlErr := rateLimit429Err()
	_, calls, _, err := rateLimitLoopRun(t, sessionprompt.WithDrainCall(t.Context()), "test-rl-drain", nil,
		func(t *testing.T, env *fakeEnv, sess session.Session, ctx context.Context, n int, call SessionAgentCall) (*fantasy.AgentResult, error) {
			return rateLimitErrorAttempt(t, env, sess, ctx, call, rlErr)
		})
	require.Error(t, err)
	require.ErrorIs(t, err, rlErr)
	require.Equal(t, 1, calls, "a Drain is one provider attempt, no rate-limit wait")
}

// TestRunInternal_RateLimitZeroRetriesDisablesWait: explicit
// stream_stall_retries=0 disables the rate-limit wait too.
//
// Revert-check: the `if maxRetries == 0 { break }` in the rate-limit branch
// is what this exercises — remove it and the mock is called twice.
func TestRunInternal_RateLimitZeroRetriesDisablesWait(t *testing.T) {
	shrinkRateLimitVars(t, time.Millisecond, 10*time.Millisecond, time.Second, time.Millisecond, time.Millisecond)
	// Keep the existing Options pointer and set only StreamStallRetries:
	// replacing Options wholesale drops Options.Attribution, and when this
	// cfg also resolves the coder agent, buildTools hands that nil
	// attribution to tools.NewBashTool -> bashDescription, which
	// dereferences it (`*attribution`) and panics.
	zero := 0
	rlErr := rateLimit429Err()
	_, calls, _, err := rateLimitLoopRun(t, t.Context(), "test-rl-zero-retries",
		func(cfg *config.Config) {
			if cfg.Options == nil {
				cfg.Options = &config.Options{}
			}
			cfg.Options.StreamStallRetries = &zero
		},
		func(t *testing.T, env *fakeEnv, sess session.Session, ctx context.Context, n int, call SessionAgentCall) (*fantasy.AgentResult, error) {
			return rateLimitErrorAttempt(t, env, sess, ctx, call, rlErr)
		})
	require.ErrorIs(t, err, rlErr)
	require.Equal(t, 1, calls, "stream_stall_retries=0 must disable the rate-limit wait entirely")
}

// firstStepRateLimitModel is a fake provider model: the first failCount
// requests fail with err (a 429) and later requests answer final text.
type firstStepRateLimitModel struct {
	mu        sync.Mutex
	requests  int
	failCount int
	err       *fantasy.ProviderError
}

func (m *firstStepRateLimitModel) Provider() string { return "first-step-rl" }
func (m *firstStepRateLimitModel) Model() string    { return "test-model" }

func (m *firstStepRateLimitModel) Generate(context.Context, fantasy.Call) (*fantasy.Response, error) {
	panic("unexpected Generate")
}

func (m *firstStepRateLimitModel) GenerateObject(context.Context, fantasy.ObjectCall) (*fantasy.ObjectResponse, error) {
	panic("unexpected GenerateObject")
}

func (m *firstStepRateLimitModel) StreamObject(context.Context, fantasy.ObjectCall) (fantasy.ObjectStreamResponse, error) {
	panic("unexpected StreamObject")
}

func (m *firstStepRateLimitModel) requestCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.requests
}

func (m *firstStepRateLimitModel) Stream(_ context.Context, call fantasy.Call) (fantasy.StreamResponse, error) {
	if isTitleRequest(call.Prompt) {
		return multiStepTextStream("title"), nil
	}
	m.mu.Lock()
	m.requests++
	n := m.requests
	m.mu.Unlock()
	if n <= m.failCount {
		return nil, m.err
	}
	return multiStepTextStream("final answer"), nil
}

// firstStepRLFixture drives runInternal through the real sessionAgent with
// firstStepRateLimitModel, so the first provider call is a real first step.
type firstStepRLFixture struct {
	coord  *coordinator
	sessID string
	pinned *resolvedOverrides
	model  *firstStepRateLimitModel
}

func newFirstStepRLFixture(t *testing.T, err *fantasy.ProviderError, failCount int, name string, base, maxWait, budget time.Duration, cfgMut func(*config.Config)) *firstStepRLFixture {
	t.Helper()
	shrinkRateLimitVars(t, base, maxWait, budget, time.Millisecond, time.Millisecond)
	prevRetries := agentcall.ProviderMaxRetries
	agentcall.ProviderMaxRetries = 0
	t.Cleanup(func() { agentcall.ProviderMaxRetries = prevRetries })
	env := testEnv(t)
	cfg, initErr := config.Init(env.workingDir, "", false)
	require.NoError(t, initErr)
	const providerID = "first-step-rl"
	cfg.Config().Providers.Set(providerID, config.ProviderConfig{
		ID: providerID, Type: "openai",
		Models: []catwalk.Model{{ID: "test-model", Name: "Test Model", DefaultMaxTokens: 4096}},
	})
	sel := config.SelectedModel{Provider: providerID, Model: "test-model"}
	cfg.Config().Models[config.SelectedModelTypeSmart] = sel
	cfg.Config().Models[config.SelectedModelTypeFast] = sel
	if cfgMut != nil {
		cfgMut(cfg.Config())
	}
	model := &firstStepRateLimitModel{err: err, failCount: failCount}
	sa := testSessionAgent(env, model, model, "test system prompt").(*sessionAgent)
	sa.SetTimeoutOptions(false, time.Hour)
	sa.streamWatchdogTick = time.Hour
	coord := &coordinator{
		cfg: cfg, sessions: env.sessions, messages: env.messages,
		modelCache: csync.NewMap[string, cachedModelPair](),
	}
	coord.currentAgent = sa
	sa.coord = coord
	sess, sessErr := env.sessions.Create(t.Context(), name)
	require.NoError(t, sessErr)
	pinned, pinErr := coord.resolveSessionModels(t.Context(), sess.ID)
	require.NoError(t, pinErr)
	pinned.smart.Model = model
	pinned.fast.Model = model
	return &firstStepRLFixture{coord: coord, sessID: sess.ID, pinned: pinned, model: model}
}

func TestRunInternal_FirstStepRateLimitRetryAfterSuccess(t *testing.T) {
	pe := &fantasy.ProviderError{
		StatusCode:      http.StatusTooManyRequests,
		Title:           "rate_limit_exceeded",
		Message:         "Rate limit reached for requests",
		ResponseHeaders: map[string]string{"Retry-After": "0.03"},
	}
	restoreJitter := retrycls.SetRateLimitJitterSourceForTest(func() float64 { return 0.5 })
	t.Cleanup(restoreJitter)
	f := newFirstStepRLFixture(t, pe, 1, "first-step-retry-after", 10*time.Millisecond, 5*time.Second, time.Minute, nil)
	start := time.Now()
	res, err := f.coord.runInternal(t.Context(), f.sessID, "do the thing", f.pinned)
	elapsed := time.Since(start)
	require.NoError(t, err)
	require.NotNil(t, res)
	require.Equal(t, 2, f.model.requestCount(), "the first-step 429 must be retried once")
	require.GreaterOrEqual(t, elapsed, 30*time.Millisecond, "the retry must wait at least the Retry-After")
	msgs, listErr := f.coord.messages.List(t.Context(), f.sessID)
	require.NoError(t, listErr)
	userPrompts := 0
	finalText := ""
	for _, m := range msgs {
		if m.Role == message.User {
			userPrompts++
		}
		if m.Role == message.Assistant && m.FinishReason() == message.FinishReasonEndTurn {
			finalText = m.FullText()
		}
	}
	require.Equal(t, 1, userPrompts, "the retry must reuse the original user message")
	require.Equal(t, "final answer", finalText)
}

func TestRunInternal_RateLimitWaitSpreadByJitterSource(t *testing.T) {
	const base = 200 * time.Millisecond
	const maxWait = 2 * time.Second
	waitFor := func(t *testing.T, sample float64, name string) time.Duration {
		restore := retrycls.SetRateLimitJitterSourceForTest(func() float64 { return sample })
		defer restore()
		f := newFirstStepRLFixture(t, rateLimit429Err(), 1, name, base, maxWait, time.Minute, nil)
		var wait time.Duration
		f.coord.SetRateLimitNotify(func(_ string, until time.Time, attempt int) {
			require.Equal(t, 1, attempt)
			wait = time.Until(until)
		})
		_, err := f.coord.runInternal(t.Context(), f.sessID, "do the thing", f.pinned)
		require.NoError(t, err)
		require.Equal(t, 2, f.model.requestCount())
		return wait
	}
	low := waitFor(t, 0, "spread-low")
	high := waitFor(t, 1, "spread-high")
	require.Greater(t, low, base/2, "low source must wait near -20%%: %s", low)
	require.Less(t, low, base, "low source must wait below the nominal base: %s", low)
	require.Greater(t, high, base, "high source must wait above the nominal base: %s", high)
	require.Less(t, high, 2*base, "high source must stay near +20%%: %s", high)
	require.Greater(t, high, low, "different sources must spread the waits: low=%s high=%s", low, high)
}

func TestRunInternal_RateLimitBudgetExhaustedTypedError(t *testing.T) {
	restoreJitter := retrycls.SetRateLimitJitterSourceForTest(func() float64 { return 0.5 })
	t.Cleanup(restoreJitter)
	pe := rateLimit429Err()
	f := newFirstStepRLFixture(t, pe, 1, "budget-typed", 80*time.Millisecond, 5*time.Second, 0, nil)
	_, err := f.coord.runInternal(t.Context(), f.sessID, "do the thing", f.pinned)
	require.Error(t, err)
	var rl *retrycls.RateLimitExhaustedError
	require.ErrorAs(t, err, &rl)
	require.Equal(t, "first-step-rl", rl.Provider)
	require.Equal(t, 80*time.Millisecond, rl.RetryAfter, "no Retry-After: the next scheduled wait (center sample)")
	require.ErrorIs(t, err, pe)
	var gotPE *fantasy.ProviderError
	require.ErrorAs(t, err, &gotPE)
	require.Equal(t, http.StatusTooManyRequests, gotPE.StatusCode)
	require.Equal(t, 1, f.model.requestCount(), "budget 0 ends the loop without a second provider call")
}

func TestRunInternal_RateLimitBudgetExhaustedRetryAfter(t *testing.T) {
	restoreJitter := retrycls.SetRateLimitJitterSourceForTest(func() float64 { return 1 })
	t.Cleanup(restoreJitter)
	pe := &fantasy.ProviderError{
		StatusCode:      http.StatusTooManyRequests,
		Title:           "rate_limit_exceeded",
		Message:         "Rate limit reached for requests",
		ResponseHeaders: map[string]string{"Retry-After": "45"},
	}
	f := newFirstStepRLFixture(t, pe, 1, "budget-typed-ra", 10*time.Millisecond, 5*time.Minute, 0, nil)
	_, err := f.coord.runInternal(t.Context(), f.sessID, "do the thing", f.pinned)
	var rl *retrycls.RateLimitExhaustedError
	require.ErrorAs(t, err, &rl)
	require.Equal(t, 45*time.Second, rl.RetryAfter, "the provider Retry-After is reported exactly")
	require.Equal(t, "first-step-rl", rl.Provider)
	require.Equal(t, 1, f.model.requestCount())
}

func TestRunInternal_RateLimitRetriesOffTypedError(t *testing.T) {
	restoreJitter := retrycls.SetRateLimitJitterSourceForTest(func() float64 { return 0.5 })
	t.Cleanup(restoreJitter)
	pe := rateLimit429Err()
	f := newFirstStepRLFixture(t, pe, 1, "retries-off-typed", 10*time.Millisecond, 5*time.Second, time.Minute,
		func(cfg *config.Config) {
			if cfg.Options == nil {
				cfg.Options = &config.Options{}
			}
			zero := 0
			cfg.Options.StreamStallRetries = &zero
		})
	_, err := f.coord.runInternal(t.Context(), f.sessID, "do the thing", f.pinned)
	require.Error(t, err)
	var rl *retrycls.RateLimitExhaustedError
	require.ErrorAs(t, err, &rl)
	require.Equal(t, "first-step-rl", rl.Provider)
	require.Equal(t, 10*time.Millisecond, rl.RetryAfter)
	require.ErrorIs(t, err, pe)
	require.Equal(t, 1, f.model.requestCount())
}
