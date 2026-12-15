package drainctl

// Unit coverage for DrainComponent and ReactionComponent contracts that no
// test pinned before the move out of the agent root (found by the production
// revert checks of the move): the failed-turn and refusal pacing, the
// bg-shell-only debt gate, the nil-coordinator guard of the accounting, the
// reaction chain marker dedupe, the hint wait cap, the earliest once-wake pick
// and the chain-guard flag of the CLI scope.

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/session"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

type fakeDrainFacts struct {
	agentcall.BatchCutoverFacts
	hasJobDebt bool
	kinds      []string
}

func (f fakeDrainFacts) PendingInclusiveDebtSummary(context.Context, string) (bool, []string, error) {
	return f.hasJobDebt, f.kinds, nil
}

// fakeDrainPort satisfies DrainPort with no coordinator; calls counts every
// member the component reaches for.
type fakeDrainPort struct {
	arb      *Arbiter
	nilCoord bool
	external bool
	facts    agentcall.BatchCutoverFacts
	calls    int
	rechecks []string
}

func (p *fakeDrainPort) CoordinatorIsNil() bool                         { return p.nilCoord }
func (p *fakeDrainPort) Arbiter() *Arbiter                              { p.calls++; return p.arb }
func (p *fakeDrainPort) SessionsService() coresession.Service           { return nil }
func (p *fakeDrainPort) BatchCutoverFacts() agentcall.BatchCutoverFacts { p.calls++; return p.facts }

func (p *fakeDrainPort) IsExternalDriver(string) bool { p.calls++; return p.external }
func (p *fakeDrainPort) HintSeqOf(string) uint64      { p.calls++; return 7 }
func (p *fakeDrainPort) IsUnauthorized(error) bool    { p.calls++; return false }
func (p *fakeDrainPort) PublishReauthenticate(string) { p.calls++ }
func (p *fakeDrainPort) RefreshAfterUnauthorized(context.Context, string) bool {
	p.calls++
	return false
}

func (p *fakeDrainPort) AddToRecheckSet(sid string) {
	p.calls++
	p.rechecks = append(p.rechecks, sid)
}

func newDrainFixture() (*DrainComponent, *fakeDrainPort, time.Time) {
	t0 := time.Unix(1_700_000_000, 0)
	arb := &Arbiter{}
	arb.SetClockForTest(func() time.Time { return t0 })
	port := &fakeDrainPort{arb: arb}
	return &DrainComponent{Port: port}, port, t0
}

func TestNoteTurnFailedPacesByRetryAfterWithoutCounting(t *testing.T) {
	w, port, t0 := newDrainFixture()
	require.Positive(t, RetryAfter())

	w.NoteTurnFailed("s")

	gate := port.arb.Snapshot("s").Gate
	require.Equal(t, t0.Add(RetryAfter()), gate.RetryAt, "no paid reaction turn right behind a failed user turn")
	require.False(t, gate.HintOpens, "a newer fact must not open the gate early after a paid failure")
	require.Zero(t, gate.FreeStreak)
	require.Zero(t, gate.PaidStreak, "nothing is counted")
}

func TestNoteTurnFailedIgnoresAMissingCoordinatorOrSession(t *testing.T) {
	w, port, _ := newDrainFixture()
	w.NoteTurnFailed("")
	port.nilCoord = true
	w.NoteTurnFailed("s")
	require.Zero(t, port.calls)
	require.False(t, port.arb.Snapshot("s").Gate.Paced)
}

func TestNoteDrainRefusedPacesTheGateAndQueuesARecheck(t *testing.T) {
	w, port, t0 := newDrainFixture()
	w.NoteDrainRefused("s", errors.New("refused"))

	gate := port.arb.Snapshot("s").Gate
	require.Equal(t, t0.Add(RetryAfter()), gate.RetryAt)
	require.True(t, gate.HintOpens, "a newer fact opens the gate after a refusal")
	require.Equal(t, uint64(7), gate.HintSeen)
	require.Equal(t, []string{"s"}, port.rechecks, "an internally driven session is queued for the re-check tick")
}

func TestNoteDrainRefusedForAnExternalDriverUsesTheShortPause(t *testing.T) {
	w, port, t0 := newDrainFixture()
	port.external = true
	w.NoteDrainRefused("s", errors.New("refused"))

	require.Equal(t, t0.Add(RefusalPause()), port.arb.Snapshot("s").Gate.RetryAt)
	require.Empty(t, port.rechecks, "the driving loop re-reads on its own")
}

func TestAccountAttemptDoesNothingWithoutACoordinator(t *testing.T) {
	w, port, _ := newDrainFixture()
	port.nilCoord = true
	att := &DrainAttempt{SessionID: "s", Outcome: DrainNotAttempted}

	w.AccountAttempt(context.Background(), att, errors.New("admission refused"), func(error, bool) bool { return false })

	require.Zero(t, port.calls, "a detached ctx without a coordinator must not reach any port member")
	require.False(t, port.arb.Snapshot("s").Gate.Paced)
}

func TestSessionDebtIsBGShellOnly(t *testing.T) {
	cases := []struct {
		name       string
		hasJobDebt bool
		kinds      []string
		want       bool
	}{
		{"bg-shell notices only", false, []string{session.NoticeKindBGShellDone, session.NoticeKindBGShellDone}, true},
		{"no debt at all", false, nil, false},
		{"job debt disqualifies even with bg-shell notices", true, []string{session.NoticeKindBGShellDone}, false},
		{"a different notice kind disqualifies", false, []string{session.NoticeKindBGShellDone, session.NoticeKindReactionChain}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w, port, _ := newDrainFixture()
			port.facts = fakeDrainFacts{hasJobDebt: tc.hasJobDebt, kinds: tc.kinds}
			got, err := w.SessionDebtIsBGShellOnly(context.Background(), "s")
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

// recordingNoticeStore captures the notices the reaction component inserts.
type recordingNoticeStore struct {
	kinds []string
	wakes []bool
}

func (s *recordingNoticeStore) InsertSessionNotice(_ context.Context, _, kind, _ string, wake bool, _ string) error {
	s.kinds = append(s.kinds, kind)
	s.wakes = append(s.wakes, wake)
	return nil
}

// deadlineHints records the deadline of the wait context WaitForHint receives.
type deadlineHints struct {
	fakeReactionHints
	deadline time.Time
	has      bool
}

func (h *deadlineHints) WaitForHint(ctx context.Context, _ string, _ uint64) bool {
	h.deadline, h.has = ctx.Deadline()
	return false
}

// hintsHost is a fakeReactionHost whose hint table is replaceable.
type hintsHost struct {
	fakeReactionHost
	hints2  ReactionHints
	notices ReactionNoticeStore
	verdict Verdict
	debt2   bool
}

func (h *hintsHost) Hints() ReactionHints         { return h.hints2 }
func (h *hintsHost) Notices() ReactionNoticeStore { return h.notices }
func (h *hintsHost) SelectedDebtExists(context.Context, string) (bool, error) {
	return h.debt2, nil
}

func (h *hintsHost) CLIScopeVerdict(context.Context, string) (Verdict, error) {
	return h.verdict, nil
}

func TestChainGuardMarkerWarnsOncePerEpisode(t *testing.T) {
	store := &recordingNoticeStore{}
	host := &hintsHost{fakeReactionHost: fakeReactionHost{arb: &Arbiter{}}, notices: store}
	w := &ReactionComponent{Port: host}

	w.ChainGuardMarker(context.Background(), "s")
	w.ChainGuardMarker(context.Background(), "s")

	require.Equal(t, []string{session.NoticeKindReactionChain}, store.kinds, "the advisory marker is inserted once")
	require.Equal(t, []bool{false}, store.wakes, "the marker never wakes the session")
}

func TestWaitForHintIsBoundedByTheFallbackAndByUntil(t *testing.T) {
	cases := []struct {
		name  string
		until func() time.Time
		min   time.Duration
		max   time.Duration
	}{
		{"no until waits the fallback", func() time.Time { return time.Time{} }, 4 * time.Second, reactionDebtSourceHintFallback + time.Second},
		{"a far until is capped by the fallback", func() time.Time { return time.Now().Add(time.Hour) }, 4 * time.Second, reactionDebtSourceHintFallback + time.Second},
		{"a near until wins", func() time.Time { return time.Now().Add(300 * time.Millisecond) }, 0, 2 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hints := &deadlineHints{}
			host := &hintsHost{fakeReactionHost: fakeReactionHost{arb: &Arbiter{}}, hints2: hints}
			w := &ReactionComponent{Port: host}
			start := time.Now()
			w.WaitForHint(context.Background(), "s", tc.until())
			require.True(t, hints.has, "the wait context carries a deadline")
			wait := hints.deadline.Sub(start)
			require.GreaterOrEqual(t, wait, tc.min)
			require.LessOrEqual(t, wait, tc.max)
		})
	}
}

// fakeMaintenanceStore pins the retention purge: RunMaintenanceSweep must
// call BatchPurgeExpiredWithin exactly once with the retention cutoff and the
// sweep budget.
type fakeMaintenanceStore struct {
	purges  int
	cutoffs []int64
	budgets []time.Duration
}

func (f *fakeMaintenanceStore) BatchPurgeExpiredWithin(_ context.Context, cutoff int64, budget time.Duration) (int64, error) {
	f.purges++
	f.cutoffs = append(f.cutoffs, cutoff)
	f.budgets = append(f.budgets, budget)
	return 0, nil
}

// TestRunMaintenanceSweepUsesItsOwnMaintenanceStore pins the split: the purge
// store arrives through the component's Maintenance field (never through
// ReactionPort), a missing store (nil interface or typed-nil
// *session.BatchStore, the root's unbound case) is a no-op, and a bound store
// is purged exactly once with the retention cutoff.
func TestRunMaintenanceSweepUsesItsOwnMaintenanceStore(t *testing.T) {
	// No Maintenance set: nothing panics and no purge happens.
	var typedNil *session.BatchStore
	for name, store := range map[string]ReactionMaintenanceStore{
		"nil interface": nil,
		"typed nil":     typedNil,
	} {
		t.Run(name, func(t *testing.T) {
			w := &ReactionComponent{Port: &fakeReactionHost{arb: &Arbiter{}}, Maintenance: store}
			require.NotPanics(t, func() { w.RunMaintenanceSweep(context.Background()) })
		})
	}
	// A bound store: one purge, at the retention cutoff.
	store := &fakeMaintenanceStore{}
	w := &ReactionComponent{Port: &fakeReactionHost{arb: &Arbiter{}}, Maintenance: store}
	before := session.BatchRetentionCutoff(time.Now())
	w.RunMaintenanceSweep(context.Background())
	after := session.BatchRetentionCutoff(time.Now())
	require.Equal(t, 1, store.purges, "the retention purge runs once per sweep")
	require.Len(t, store.cutoffs, 1)
	// The bracket prevents a Unix-second-boundary sampling flake.
	require.GreaterOrEqual(t, store.cutoffs[0], before)
	require.LessOrEqual(t, store.cutoffs[0], after)
	require.Equal(t, []time.Duration{MaintenanceSweepBudget}, store.budgets, "the start-time sweep is time-boxed")
}

// TestReactionPortStaysFlat is the revert guard for #406: ReactionPort is
// flattened and counted; if a hypothetical revert re-adds ReactionStore (or
// any other member) to the interface (and the root adapter), the count
// assertion fails and names every flattened method.
func TestReactionPortStaysFlat(t *testing.T) {
	typ := reflect.TypeFor[ReactionPort]()
	names := make([]string, 0, typ.NumMethod())
	for i := range typ.NumMethod() {
		names = append(names, typ.Method(i).Name)
	}
	sort.Strings(names)
	t.Logf("flattened ReactionPort methods (%d): %v", len(names), names)
	require.LessOrEqual(t, len(names), 12,
		"ReactionPort grew past 12 methods: %v", names)
	require.NotContains(t, names, "ReactionStore",
		"the maintenance store must stay outside ReactionPort (#406)")
}

func TestCLIScopePicksTheEarliestOnceWake(t *testing.T) {
	host := &fakeReactionHost{arb: &Arbiter{}, once: []db.WakeSchedule{
		{ID: "late", NextRunAt: 200},
		{ID: "early", NextRunAt: 100},
		{ID: "mid", NextRunAt: 150},
	}}
	w := &ReactionComponent{Port: host}
	state, err := w.CLIScope(context.Background(), "s")
	require.NoError(t, err)
	require.Equal(t, "early", state.OnceWakeID)
	require.True(t, state.OnceWakeAt.Equal(time.Unix(100, 0).UTC()))
}

func TestCLIScopeChainGuardFlagIsOnlyForTheChainReason(t *testing.T) {
	deferred := func(reason string) CLIScopeState {
		host := &hintsHost{
			fakeReactionHost: fakeReactionHost{arb: &Arbiter{}},
			hints2:           &fakeReactionHints{},
			debt2:            true,
			verdict:          Verdict{Kind: VDefer, Reason: reason},
		}
		state, err := (&ReactionComponent{Port: host}).CLIScope(context.Background(), "s")
		require.NoError(t, err)
		require.Equal(t, DebtDeferred, state.Drain)
		return state
	}
	require.True(t, deferred(ReactionChainReason).ChainGuard, "the chain guard deferral is typed")
	require.False(t, deferred("another process drives the session").ChainGuard, "any other deferral is not the chain guard")
}
