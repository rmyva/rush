package drainctl

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/session"
	sessionwake "github.com/PHPCraftdream/rush/internal/session/state/sessionwake"
	"github.com/PHPCraftdream/rush/internal/store/db"
)

// fakeReactionHost is a fake-host component test for the moved reaction
// component: it satisfies ReactionPort structurally with no coordinator at
// all, proving the child API needs nothing from package agent.
type fakeReactionHost struct {
	arb      *Arbiter
	hints    fakeReactionHints
	debt     bool
	workOpen bool
	pending  bool
	once     []db.WakeSchedule
}

func (f *fakeReactionHost) Arbiter() *Arbiter                        { return f.arb }
func (f *fakeReactionHost) Hints() ReactionHints                     { return &f.hints }
func (f *fakeReactionHost) StartRecheckTicker()                      {}
func (f *fakeReactionHost) Notices() ReactionNoticeStore             { return nil }
func (f *fakeReactionHost) DriverMarkers() ReactionMarkerStore       { return nil }
func (f *fakeReactionHost) PersistentMode() bool                     { return false }
func (f *fakeReactionHost) BackgroundPendingCompletions(string) bool { return f.pending }
func (f *fakeReactionHost) OpenOnceWakeSchedules(context.Context, string) ([]db.WakeSchedule, error) {
	return f.once, nil
}

func (f *fakeReactionHost) SelectedDebtExists(context.Context, string) (bool, error) {
	return f.debt, nil
}

func (f *fakeReactionHost) LiveScopeForOwners(_ context.Context, _ []string) ([]agentcall.BatchLiveScopeEntry, error) {
	return []agentcall.BatchLiveScopeEntry{{Live: f.workOpen}}, nil
}
func (f *fakeReactionHost) RecoverBatchScopeDeadCandidates(context.Context, string) {}

// ReactionStore is deliberately NOT part of ReactionPort (#406): keeping it on
// the fake means a hypothetical revert that re-adds it to the interface (and
// the root adapter) still compiles here, so TestReactionPortStaysFlat can fail
// on its count/name assertions instead of dying in compilation.
func (f *fakeReactionHost) ReactionStore() *session.BatchStore { return nil }

func (f *fakeReactionHost) CLIScopeVerdict(context.Context, string) (Verdict, error) {
	return Verdict{}, errors.New("not exercised: debt-free CLIScope short-circuits")
}

type fakeReactionHints struct{ seq uint64 }

func (h *fakeReactionHints) ClaimExternalDriver(string)   { h.seq++ }
func (h *fakeReactionHints) ReleaseExternalDriver(string) {}
func (h *fakeReactionHints) HintSeqOf(string) uint64      { return h.seq }
func (h *fakeReactionHints) WaitForHint(context.Context, string, uint64) bool {
	return false
}

// TestReactionComponentFakeHost covers the fake-host component contract: the
// chain count reads through the arbiter, the claim rides the hints table,
// and a debt-free CLIScope still reports the once-wake schedule as open work
// without consulting the root's verdict half.
func TestReactionComponentFakeHost(t *testing.T) {
	host := &fakeReactionHost{arb: &Arbiter{}, once: []db.WakeSchedule{{ID: "w1", NextRunAt: 42}}}
	w := &ReactionComponent{Port: host}
	if got := w.ReactionChainCount("s"); got != 0 {
		t.Fatalf("ReactionChainCount = %d, want 0", got)
	}
	if err := w.ClaimExternalDriver(context.Background(), "s"); err != nil {
		t.Fatalf("ClaimExternalDriver: %v", err)
	}
	if host.hints.seq != 1 {
		t.Fatalf("hints claim marker not set: seq = %d", host.hints.seq)
	}
	state, err := w.CLIScope(context.Background(), "s")
	if err != nil {
		t.Fatalf("CLIScope: %v", err)
	}
	if !state.OnceWakeOpen || state.OnceWakeID != "w1" || !state.WorkOpen {
		t.Fatalf("CLIScope = %+v; want once wake w1 open as work", state)
	}
	if !state.OnceWakeAt.Equal(time.Unix(42, 0).UTC()) {
		t.Fatalf("OnceWakeAt = %v", state.OnceWakeAt)
	}
	if state.Drain != DebtNone {
		t.Fatalf("Drain = %v, want DebtNone for a debt-free scope", state.Drain)
	}
}

// An await_tasks max_wait timer counts as open work only while something can
// still run; a model-owned once schedule always does.
func TestCLIScopeAwaitMaxWaitTimerNeedsLiveWork(t *testing.T) {
	timer := db.WakeSchedule{ID: "max-wait", NextRunAt: 7, Message: sessionwake.AwaitTasksMaxWaitPrefix + " 1 task(s)"}
	model := db.WakeSchedule{ID: "model", NextRunAt: 42, Message: "reminder"}
	for _, tc := range []struct {
		name          string
		live, pending bool
		once          []db.WakeSchedule
		wantWake      string
	}{
		{name: "nothing live", once: []db.WakeSchedule{timer}},
		{name: "running work", live: true, once: []db.WakeSchedule{timer}, wantWake: "max-wait"},
		{name: "completion in flight", pending: true, once: []db.WakeSchedule{timer}, wantWake: "max-wait"},
		{name: "model schedule beside it", once: []db.WakeSchedule{timer, model}, wantWake: "model"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host := &fakeReactionHost{arb: &Arbiter{}, workOpen: tc.live, pending: tc.pending, once: tc.once}
			state, err := (&ReactionComponent{Port: host}).CLIScope(context.Background(), "s")
			if err != nil {
				t.Fatalf("CLIScope: %v", err)
			}
			open := tc.live || tc.pending || tc.wantWake != ""
			if state.WorkOpen != open || state.OnceWakeOpen != (tc.wantWake != "") || state.OnceWakeID != tc.wantWake {
				t.Fatalf("CLIScope = %+v; want work open %v, once wake %q", state, open, tc.wantWake)
			}
		})
	}
}
