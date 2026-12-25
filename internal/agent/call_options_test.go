package agent

// Regression tests for R1-1 (P0, per-call execution context) and R1-4
// (P1, atomic fail-fast session reservation).
//
// R1-1: ExecuteRun used to pin per-invocation settings onto SHARED
// coordinator state and the shared runAllowlistGate; two overlapping runs
// raced for every one of those fields. The per-call CallOptions carried in
// the run's context govern that run only, including under concurrent runs.
//
// R1-4: mailbox.Submit is the single atomic check-and-set that grants
// session ownership. A call with FailIfSessionBusy that loses the race
// must neither queue nor mutate the mailbox; exactly one of two
// simultaneous starters on an idle session can win.

import (
	"context"
	"sync"
	"testing"
	"time"

	mailboxpkg "github.com/PHPCraftdream/rush/internal/agent/runtime/exec/mailbox"

	"charm.land/catwalk/pkg/catwalk"
	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/sync/csync"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// callOptionsPeakCoordinator builds a coordinator whose provider sits
// inside a peak_hours window covering "now" (so checkPeakHours refuses
// unless the run bypasses it), with a call-capturing mock agent wired in.
type callCaptureAgent struct {
	mu    sync.Mutex
	calls []SessionAgentCall
}

func (c *callCaptureAgent) record(call SessionAgentCall) {
	c.mu.Lock()
	c.calls = append(c.calls, call)
	c.mu.Unlock()
}

func (c *callCaptureAgent) reset() {
	c.mu.Lock()
	c.calls = nil
	c.mu.Unlock()
}

func (c *callCaptureAgent) snapshot() []SessionAgentCall {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]SessionAgentCall, len(c.calls))
	copy(out, c.calls)
	return out
}

func newCallOptionsTestCoordinator(t *testing.T) (*coordinator, *callCaptureAgent) {
	t.Helper()

	const providerID = "test-peak"
	providerCfg := config.ProviderConfig{
		ID:        providerID,
		Type:      "openai",
		PeakHours: &config.ProviderPeakHours{Legacy: peakWindowAroundNow()},
		Models: []catwalk.Model{
			{ID: "test-model", Name: "Test Model", DefaultMaxTokens: 4096},
		},
	}

	env := testEnv(t)
	cfg, err := config.Init(env.workingDir, "", false)
	require.NoError(t, err)
	cfg.Config().Providers.Set(providerID, providerCfg)
	selected := config.SelectedModel{Provider: providerID, Model: "test-model"}
	cfg.Config().Models[config.SelectedModelTypeSmart] = selected
	cfg.Config().Models[config.SelectedModelTypeFast] = selected

	capture := &callCaptureAgent{}
	magent := newMockAgent(providerID, 4096, func(_ context.Context, call SessionAgentCall) (*fantasy.AgentResult, error) {
		capture.record(call)
		return agentResultWithText("ok"), nil
	})

	coord := &coordinator{
		cfg:        cfg,
		sessions:   env.sessions,
		messages:   env.messages,
		modelCache: csync.NewMap[string, cachedModelPair](),
	}
	coord.currentAgent = magent
	return coord, capture
}

// TestRunInternal_PerCallOptions_GovernOnlyTheirRun pins the precedence
// rules: a run reads its caps and bypass from its own CallOptions, and
// nothing carries over to a later run.
func TestRunInternal_PerCallOptions_GovernOnlyTheirRun(t *testing.T) {
	coord, capture := newCallOptionsTestCoordinator(t)

	sessA, err := coord.sessions.Create(t.Context(), "per-call-a")
	require.NoError(t, err)
	sessB, err := coord.sessions.Create(t.Context(), "per-call-b")
	require.NoError(t, err)
	pinnedA, err := coord.resolveSessionModels(t.Context(), sessA.ID)
	require.NoError(t, err)
	pinnedB, err := coord.resolveSessionModels(t.Context(), sessB.ID)
	require.NoError(t, err)

	t.Run("per-call bypass reaches the agent with its own caps", func(t *testing.T) {
		capture.reset()
		ctx := WithCallOptions(t.Context(), &CallOptions{
			AllowPeakHours:    true,
			MaxCost:           1.5,
			MaxTokens:         111,
			FailIfSessionBusy: true,
		})
		res, err := coord.runInternal(ctx, sessA.ID, "A", pinnedA)
		require.NoError(t, err, "per-call AllowPeakHours must bypass the in-window refusal")
		require.NotNil(t, res)

		snap := capture.snapshot()
		require.Len(t, snap, 1)
		call := snap[0]
		assert.Equal(t, 1.5, call.MaxCost, "caps must come from CallOptions")
		assert.Equal(t, int64(111), call.MaxTokens)
		assert.True(t, call.FailIfSessionBusy, "fail-fast flag must travel onto the call")
		require.NotNil(t, call.CallOptions)
		assert.True(t, call.CallOptions.AllowPeakHours)
	})

	t.Run("per-call no-bypass refuses", func(t *testing.T) {
		capture.reset()
		ctx := WithCallOptions(t.Context(), &CallOptions{AllowPeakHours: false})
		_, err := coord.runInternal(ctx, sessB.ID, "B", pinnedB)
		require.Error(t, err, "CallOptions{AllowPeakHours:false} must refuse inside the window")
		assert.ErrorIs(t, err, errProviderPeakHours)
		assert.Empty(t, capture.snapshot(), "agent must not be reached when the per-call gate refuses")
	})

	t.Run("bypass and caps do not carry over to the next run", func(t *testing.T) {
		capture.reset()
		ctx := WithCallOptions(t.Context(), &CallOptions{AllowPeakHours: true, MaxCost: 4.5, MaxTokens: 44})

		res, err := coord.runInternal(ctx, sessB.ID, "capped", pinnedB)
		require.NoError(t, err)
		require.NotNil(t, res)

		snap := capture.snapshot()
		require.Len(t, snap, 1)
		assert.Equal(t, 4.5, snap[0].MaxCost)
		assert.Equal(t, int64(44), snap[0].MaxTokens)

		capture.reset()
		_, err = coord.runInternal(t.Context(), sessB.ID, "plain", pinnedB)
		require.ErrorIs(t, err, errProviderPeakHours, "the bypass is per call")
		assert.Empty(t, capture.snapshot())

		ctx = WithCallOptions(t.Context(), &CallOptions{AllowPeakHours: true})
		_, err = coord.runInternal(ctx, sessB.ID, "uncapped", pinnedB)
		require.NoError(t, err)
		snap = capture.snapshot()
		require.Len(t, snap, 1)
		assert.Zero(t, snap[0].MaxCost, "caps are per call")
		assert.Zero(t, snap[0].MaxTokens)
	})
}

// TestRunInternal_PerCallOptions_ConcurrentIsolated hammers the actual
// race shape: two simultaneous runInternal calls on ONE coordinator with
// opposite per-call policies. Each call must be served exclusively by its
// own options.
func TestRunInternal_PerCallOptions_ConcurrentIsolated(t *testing.T) {
	coord, capture := newCallOptionsTestCoordinator(t)

	sessA, err := coord.sessions.Create(t.Context(), "concurrent-a")
	require.NoError(t, err)
	sessB, err := coord.sessions.Create(t.Context(), "concurrent-b")
	require.NoError(t, err)
	pinnedA, err := coord.resolveSessionModels(t.Context(), sessA.ID)
	require.NoError(t, err)
	pinnedB, err := coord.resolveSessionModels(t.Context(), sessB.ID)
	require.NoError(t, err)

	const iterations = 25
	for i := 0; i < iterations; i++ {
		ctxA := WithCallOptions(t.Context(), &CallOptions{
			AllowPeakHours: true,
			MaxCost:        1.5,
			MaxTokens:      111,
		})
		ctxB := WithCallOptions(t.Context(), &CallOptions{
			AllowPeakHours: false,
			MaxCost:        2.5,
			MaxTokens:      222,
		})

		barrier := make(chan struct{})
		type outcome struct {
			res *fantasy.AgentResult
			err error
		}
		outA := make(chan outcome, 1)
		outB := make(chan outcome, 1)
		go func() {
			<-barrier
			res, err := coord.runInternal(ctxA, sessA.ID, "A", pinnedA)
			outA <- outcome{res, err}
		}()
		go func() {
			<-barrier
			res, err := coord.runInternal(ctxB, sessB.ID, "B", pinnedB)
			outB <- outcome{res, err}
		}()
		close(barrier)

		resA := <-outA
		resB := <-outB
		require.NoError(t, resA.err, "iteration %d: bypassing call must run", i)
		require.NotNil(t, resA.res)
		require.ErrorIs(t, resB.err, errProviderPeakHours, "iteration %d: non-bypassing call must refuse", i)

		for _, call := range capture.snapshot() {
			switch call.Prompt {
			case "A":
				assert.Equal(t, 1.5, call.MaxCost, "iteration %d: A's caps", i)
				assert.Equal(t, int64(111), call.MaxTokens, "iteration %d: A's tokens", i)
			case "B":
				t.Fatalf("iteration %d: refused call must never reach the agent", i)
			default:
				t.Fatalf("unexpected call prompt %q", call.Prompt)
			}
		}
		capture.mu.Lock()
		capture.calls = nil
		capture.mu.Unlock()
	}
}

// TestWorkerSubAgentActiveForCall_ContextRoleWins pins the per-call model
// role: the CallOptions role decides; no role means smart.
func TestWorkerSubAgentActiveForCall_ContextRoleWins(t *testing.T) {
	env := testEnv(t)
	coord := newRoleModelTestCoordinator(t, env, true) // worker configured
	cfg := coord.cfg.Config()

	ctxSmart := WithCallOptions(t.Context(), &CallOptions{ModelRole: config.SelectedModelTypeSmart})
	ctxFast := WithCallOptions(t.Context(), &CallOptions{ModelRole: config.SelectedModelTypeFast})

	assert.True(t, coord.workerSubAgentActiveForCall(ctxSmart, cfg),
		"per-call smart role must prefer the Worker slot")
	assert.False(t, coord.workerSubAgentActiveForCall(ctxFast, cfg))

	ctxReviewer := WithCallOptions(t.Context(), &CallOptions{ModelRole: config.SelectedModelTypeReviewer})
	ctxWorker := WithCallOptions(t.Context(), &CallOptions{ModelRole: config.SelectedModelTypeWorker})
	assert.False(t, coord.workerSubAgentActiveForCall(ctxReviewer, cfg))
	assert.False(t, coord.workerSubAgentActiveForCall(ctxWorker, cfg))

	// No options, or options without a role, mean smart.
	assert.True(t, coord.workerSubAgentActiveForCall(context.Background(), cfg))
	assert.True(t, coord.workerSubAgentActiveForCall(WithCallOptions(t.Context(), &CallOptions{}), cfg))
}

// TestMailboxSubmit_FailFastNeverQueues pins the R1-4 atomicity contract
// at the state-machine level: a FailIfSessionBusy call either becomes the
// owner in submit's single critical section, or returns without touching
// the mailbox — it must never land in the submitted queue.
func TestMailboxSubmit_FailFastNeverQueues(t *testing.T) {
	t.Run("idle mailbox: fail-fast call becomes owner", func(t *testing.T) {
		mb := &mailboxpkg.Mailbox{}
		became, epoch := mb.Submit(SessionAgentCall{FailIfSessionBusy: true}, func() {})
		assert.True(t, became)
		assert.NotZero(t, epoch)
		assert.True(t, mb.State == mailboxpkg.MbOwned, "state must be mailboxpkg.MbOwned after winning")
	})

	t.Run("owned mailbox: fail-fast call is rejected without queueing", func(t *testing.T) {
		mb := &mailboxpkg.Mailbox{}
		_, epoch := mb.Submit(SessionAgentCall{}, func() {}) // first caller owns
		became, epoch2 := mb.Submit(SessionAgentCall{FailIfSessionBusy: true, Prompt: "loser"}, func() {})
		assert.False(t, became)
		assert.Zero(t, epoch2, "a losing fail-fast call never holds ownership")
		assert.Empty(t, mb.Submitted, "a losing fail-fast call must NOT be queued")
		assert.Equal(t, epoch, mb.Epoch, "epoch must not move for a rejected call")
	})

	t.Run("owned mailbox: legacy call still queues silently", func(t *testing.T) {
		mb := &mailboxpkg.Mailbox{}
		mb.Submit(SessionAgentCall{}, func() {})
		became, _ := mb.Submit(SessionAgentCall{Prompt: "queued"}, func() {})
		assert.False(t, became)
		require.Len(t, mb.Submitted, 1, "non-fail-fast callers keep the historical queue behavior")
		assert.Equal(t, "queued", mb.Submitted[0].Prompt)
	})

	t.Run("releasing mailbox: fail-fast call is rejected as busy", func(t *testing.T) {
		mb := &mailboxpkg.Mailbox{}
		_, epoch := mb.Submit(SessionAgentCall{}, func() {})
		require.True(t, mb.BeginRelease(epoch), "enter mbReleasing")
		became, _ := mb.Submit(SessionAgentCall{FailIfSessionBusy: true}, func() {})
		assert.False(t, became, "mbReleasing reads as busy")
		assert.Empty(t, mb.Submitted)
	})
}

// TestRunWithCallOptions_ContextRoundTrip is a trivial guard on the
// context plumbing itself: the exact pointer comes back, absent contexts
// yield nil.
func TestRunWithCallOptions_ContextRoundTrip(t *testing.T) {
	assert.Nil(t, callOptionsFrom(context.Background()))

	opts := &CallOptions{MaxCost: 3.25, TimeoutHardCap: 5 * time.Minute}
	ctx := WithCallOptions(context.Background(), opts)
	got := callOptionsFrom(ctx)
	require.Same(t, opts, got, "the exact CallOptions pointer must round-trip")
	assert.Equal(t, 3.25, got.MaxCost)
}

// TestWatchdogTimeoutPolicyForCall_DeliberateZeroIsNotInheritance is the
// R3-6 regression test: the turn loop used to decide via an
// (o.TimeoutExtendsOnProgress || o.TimeoutHardCap > 0) heuristic, so a
// non-nil CallOptions with BOTH timeout fields zero — a deliberate "no
// extension, no cap" policy — was indistinguishable from "unset" and fell
// back to the sessionAgent's shared SetTimeoutOptions fields, potentially
// another run's. Presence (TimeoutOptionsSet), not zero-ness, must decide.
func TestWatchdogTimeoutPolicyForCall_DeliberateZeroIsNotInheritance(t *testing.T) {
	env := testEnv(t)
	sa := testSessionAgent(env, nil, nil, "test prompt").(*sessionAgent)
	// A DIFFERENT run's policy on the shared fields, deliberately
	// non-zero so any fallback onto it is visible in the resolved values.
	sa.SetTimeoutOptions(true, 30*time.Minute)

	t.Run("deliberate zero does not inherit the shared policy", func(t *testing.T) {
		extends, hardCap := sa.watchdogTimeoutPolicyForCall(&CallOptions{TimeoutOptionsSet: true})
		assert.False(t, extends, "deliberate all-zero CallOptions must NOT inherit the shared extends flag")
		assert.Zero(t, hardCap, "deliberate all-zero CallOptions must NOT inherit the shared hard cap")
	})

	t.Run("explicit per-call values win", func(t *testing.T) {
		extends, hardCap := sa.watchdogTimeoutPolicyForCall(&CallOptions{
			TimeoutOptionsSet:        true,
			TimeoutExtendsOnProgress: true,
			TimeoutHardCap:           5 * time.Minute,
		})
		assert.True(t, extends)
		assert.Equal(t, 5*time.Minute, hardCap)
	})

	t.Run("CallOptions without the bit inherits the shared policy", func(t *testing.T) {
		extends, hardCap := sa.watchdogTimeoutPolicyForCall(&CallOptions{})
		assert.True(t, extends, "timeout fields present but not marked set keep the legacy shared fallback")
		assert.Equal(t, 30*time.Minute, hardCap)
	})

	t.Run("nil CallOptions inherits the shared policy", func(t *testing.T) {
		extends, hardCap := sa.watchdogTimeoutPolicyForCall(nil)
		assert.True(t, extends, "legacy callers keep the shared SetTimeoutOptions fallback")
		assert.Equal(t, 30*time.Minute, hardCap)
	})
}

// TestWatchdogTimeoutPolicyForCall_ConcurrentCallsAreIsolated hammers the
// race shape R3-6 closed: simultaneous calls with opposite timeout
// policies resolve each from its OWN CallOptions while the shared fields
// hold a third, non-zero policy — the deliberate-zero call must never
// observe it. The shared fields are armed once up front and never
// rewritten during the test (SetTimeoutOptions is unsynchronized legacy
// state; the per-call READ path is what is under test here).
func TestWatchdogTimeoutPolicyForCall_ConcurrentCallsAreIsolated(t *testing.T) {
	env := testEnv(t)
	sa := testSessionAgent(env, nil, nil, "test prompt").(*sessionAgent)
	sa.SetTimeoutOptions(true, 30*time.Minute)

	deliberateZero := &CallOptions{TimeoutOptionsSet: true}
	explicit := &CallOptions{
		TimeoutOptionsSet:        true,
		TimeoutExtendsOnProgress: true,
		TimeoutHardCap:           5 * time.Minute,
	}

	const iterations = 50
	var wg sync.WaitGroup
	for range iterations {
		wg.Add(2)
		go func() {
			defer wg.Done()
			extends, hardCap := sa.watchdogTimeoutPolicyForCall(deliberateZero)
			assert.False(t, extends, "deliberate-zero call must not inherit the shared extends flag")
			assert.Zero(t, hardCap, "deliberate-zero call must not inherit the shared hard cap")
		}()
		go func() {
			defer wg.Done()
			extends, hardCap := sa.watchdogTimeoutPolicyForCall(explicit)
			assert.True(t, extends, "explicit call must keep its own extends flag")
			assert.Equal(t, 5*time.Minute, hardCap, "explicit call must keep its own hard cap")
		}()
	}
	wg.Wait()
}

// TestEffectiveIdleTimeoutForCall_PrecedenceOrder pins the idle-stall
// threshold precedence for `rush run --idle-timeout`: a positive per-call
// override wins over the sessionAgent's shared streamIdleTimeout, which in
// turn wins over the package default. Mirrors
// TestWatchdogTimeoutPolicyForCall_DeliberateZeroIsNotInheritance's shape
// for the sibling watchdog knob.
func TestEffectiveIdleTimeoutForCall_PrecedenceOrder(t *testing.T) {
	env := testEnv(t)

	t.Run("no override anywhere falls back to the package default", func(t *testing.T) {
		sa := testSessionAgent(env, nil, nil, "test prompt").(*sessionAgent)
		assert.Equal(t, streamIdleTimeoutDefault, sa.effectiveIdleTimeoutForCall(nil))
		assert.Equal(t, streamIdleTimeoutDefault, sa.effectiveIdleTimeoutForCall(&CallOptions{}))
	})

	t.Run("shared streamIdleTimeout wins over the package default", func(t *testing.T) {
		sa := testSessionAgent(env, nil, nil, "test prompt").(*sessionAgent)
		sa.streamIdleTimeout = 3 * time.Minute
		assert.Equal(t, 3*time.Minute, sa.effectiveIdleTimeoutForCall(nil))
		assert.Equal(t, 3*time.Minute, sa.effectiveIdleTimeoutForCall(&CallOptions{}))
	})

	t.Run("per-call override wins over everything", func(t *testing.T) {
		sa := testSessionAgent(env, nil, nil, "test prompt").(*sessionAgent)
		sa.streamIdleTimeout = 3 * time.Minute
		got := sa.effectiveIdleTimeoutForCall(&CallOptions{IdleTimeout: 15 * time.Minute})
		assert.Equal(t, 15*time.Minute, got)
	})
}
