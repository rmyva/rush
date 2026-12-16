package jobbatch

import (
	"context"
	"errors"
	"fmt"
	"math"
	"testing"

	"github.com/PHPCraftdream/rush/internal/session/jobbatch/park"
	"github.com/stretchr/testify/require"
)

// adoptTestImage builds a complete valid image: root "ar" (parallel), two
// terminal siblings (completed, failed), one parked answered leaf (its own
// saved park dispatch "d2p", distinct from the adoption dispatch "d2"), one
// queued leaf. Terminal siblings carry saved control columns verbatim.
func adoptTestImage() AdoptedRoot {
	aimg := &park.SavedImage{
		Version: park.AdoptImageVersion,
		Image: park.Image{
			RootID: "ar", NodeID: "ar.3", Token: 7, QuestionToken: 5,
			Seq: 1, Phase: park.PhaseAnswered, Quiesced: true, Cursor: 1,
		},
		Cursor: 1, Steps: 1, Epoch: 3, ClaimHostID: "host-b", DispatchID: "d2p",
		ProjectionSeq: 65,
	}
	return AdoptedRoot{
		RootID: "ar", Epoch: 3, DispatchID: "d2",
		SeqFloor: 40, TokenFloor: 50, ProjectionFloor: 9, ParkSeqFloor: 1, DispatchFloor: 9,
		Nodes: []AdoptedNode{
			{ID: "ar", Ordinal: 0, Spec: runtimeTestBatch(ModeParallel, NotifyAll, runtimeTestTask(), runtimeTestTask(), runtimeTestTask(), runtimeTestTask()), State: StatePending},
			{ID: "ar.1", Parent: "ar", Ordinal: 1, Spec: runtimeTestTask(), State: StateCompleted, Outcome: Outcome{State: StateCompleted, Code: "saved_ok", Summary: "saved summary"}, Token: 3, Attempts: 1, Control: ControlFailed, ControlError: "ctl_err"},
			{ID: "ar.2", Parent: "ar", Ordinal: 2, Spec: runtimeTestTask(), State: StateFailed, Outcome: Outcome{State: StateFailed, Code: "saved_fail"}, Token: 4, Attempts: 1},
			{ID: "ar.3", Parent: "ar", Ordinal: 3, Spec: runtimeTestTask(), State: StateRunning, Token: 7, Attempts: 2, Park: aimg},
			{ID: "ar.4", Parent: "ar", Ordinal: 4, Spec: runtimeTestTask(), State: StatePending},
		},
	}
}

// adoptTestNew builds a fresh non-durable runner with a dispatch probe.
func adoptTestNew(t *testing.T) (*Runner, *runtimeTestExecutor, *[]Launch, context.Context) {
	t.Helper()
	r, e, _, ctx := runtimeTestNew(t, 4, 64, nil)
	seen := &[]Launch{}
	r.dispatchProbe = func(l Launch) { *seen = append(*seen, l) }
	return r, e, seen, ctx
}

// adoptTestFingerprint is the byte-for-byte pre/post refusal oracle.
type adoptTestFingerprint struct {
	cp        *engineCheckpoint
	views     map[ID]NodeView
	snapshots map[ID]BatchView
	batches   map[ID]bool
	feedKnown int
	feedHead  uint64
	closing   bool
	faulted   bool
}

func adoptTestObserve(r *Runner) adoptTestFingerprint {
	f := adoptTestFingerprint{cp: r.engine.checkpoint(), views: make(map[ID]NodeView, len(r.views)), snapshots: make(map[ID]BatchView, len(r.snapshots)), batches: make(map[ID]bool, len(r.batches)), feedKnown: len(r.feed.known), closing: r.closing}
	for id, v := range r.views {
		f.views[id] = v
	}
	for id, s := range r.snapshots {
		f.snapshots[id] = s
	}
	for id := range r.batches {
		f.batches[id] = true
	}
	f.feedHead = r.feed.head
	select {
	case <-r.faulted:
		f.faulted = true
	default:
	}
	return f
}

func TestAdoptTwoHostsImport(t *testing.T) {
	t.Parallel()
	img2 := adoptTestImage()
	img1 := adoptTestImage()
	img1.Epoch = 1
	img1.DispatchID = "d1"
	for i := range img1.Nodes {
		if img1.Nodes[i].Park != nil {
			img1.Nodes[i].Park.Epoch = 1
			img1.Nodes[i].Park.DispatchID = "d1p"
		}
	}
	r1, exec1, seen1, ctx1 := adoptTestNew(t)
	r2, exec2, seen2, ctx2 := adoptTestNew(t)
	require.NoError(t, r1.importAdopted(ctx1, img1))
	require.NoError(t, r2.importAdopted(ctx2, img2))
	for _, id := range []ID{"ar", "ar.1", "ar.2", "ar.3", "ar.4"} {
		v1, err := r1.View(ctx1, id)
		require.NoError(t, err)
		v2, err := r2.View(ctx2, id)
		require.NoError(t, err)
		require.Equal(t, v1, v2, "resting imports preserve the same logical view")
	}
	require.Empty(t, *seen1)
	require.Empty(t, *seen2)
	// Adoption itself is resting-only. Once each receiver independently gets
	// an ordinary capacity notification, its queued leaf enters normal live
	// dispatch; no imported callback/dispatch identity is reused.
	for _, host := range []struct {
		runner *Runner
		exec   *runtimeTestExecutor
		seen   *[]Launch
		ctx    context.Context
	}{{r1, exec1, seen1, ctx1}, {r2, exec2, seen2, ctx2}} {
		require.NoError(t, host.runner.CapacityAvailable(host.ctx, ""))
		require.Len(t, *host.seen, 1)
		require.Equal(t, ID("ar.4"), (*host.seen)[0].ID)
		require.Greater(t, (*host.seen)[0].Token, img2.TokenFloor)
		attempt := runtimeTestReceive(t, host.ctx, host.exec.starts)
		require.Equal(t, ID("ar.4"), attempt.launch.ID)
		require.Greater(t, host.runner.attempts[attempt.launch.Token].dispatchID, img2.DispatchFloor)
		attempt.decision <- runtimeTestDecision{execution: &runtimeTestExecution{}}
		attempt.report(Result{State: StateCompleted})
		runtimeTestRecordToken(t, host.ctx, host.runner, RecordSettled, "ar.4", attempt.launch.Token)
		runtimeTestClose(t, host.ctx, host.runner)
	}
}

func TestAdoptCompleteImage(t *testing.T) {
	t.Parallel()
	ctx := runtimeTestContext(t)
	r, exec, seen, actx := adoptTestNew(t)
	img := adoptTestImage()
	require.NoError(t, r.importAdopted(actx, img))
	require.Empty(t, *seen, "import dispatches nothing")
	// Views equal the saved values, terminal siblings preserved verbatim.
	for _, id := range []ID{"ar", "ar.1", "ar.2", "ar.3", "ar.4"} {
		v, err := r.View(ctx, id)
		require.NoError(t, err, id)
		imgNode := img.Nodes[idToIndex(img, id)]
		require.Equal(t, imgNode.ID, v.ID)
		require.Equal(t, imgNode.Ordinal, v.Ordinal, id)
		require.Equal(t, imgNode.State, v.State, id)
		if imgNode.State.Terminal() {
			require.Equal(t, imgNode.Outcome, v.Outcome, id)
			require.Equal(t, imgNode.Token, v.Token, id)
			require.Equal(t, imgNode.Attempts, v.Attempts, id)
			require.Equal(t, imgNode.Control, v.Control, id)
			require.Equal(t, imgNode.ControlError, v.ControlError, id)
		}
	}
	s, err := r.Snapshot(ctx, "ar")
	require.NoError(t, err)
	require.Len(t, s.Descendants, 4)
	require.Equal(t, Counts{Pending: 1, Active: 1, Completed: 1, Failed: 1, AnsweredNotConsumed: 1}, s.Counts)
	require.Len(t, s.ParkQuestions, 1)
	require.Equal(t, ID("ar.3"), s.ParkQuestions[0].Node)
	require.Equal(t, park.PhaseAnswered, s.ParkQuestions[0].Phase)
	require.Equal(t, uint64(65), s.Sequence, "snapshot exposes imported park watermark")
	// Terminal nodes never dispatch; the parked leaf continues through the
	// ordinary admission path (the queued leaf is a second candidate). The
	// two launches are independent scheduler picks, so only membership is
	// asserted — the executor's start-arrival order is racy by contract.
	require.NoError(t, r.CapacityAvailable(ctx, ""))
	require.Len(t, *seen, 1)
	require.Equal(t, ID("ar.4"), (*seen)[0].ID, "unconsumed Answered question stays dormant")
	for _, l := range *seen {
		require.NotContains(t, []string{"ar.1", "ar.2"}, string(l.ID), "terminal nodes never dispatch")
		require.Greater(t, l.Token, img.TokenFloor, "physical token above every imported logical token")
	}
	a := runtimeTestReceive(t, ctx, exec.starts)
	require.Equal(t, ID("ar.4"), a.launch.ID)
	require.Greater(t, r.attempts[a.launch.Token].dispatchID, img.DispatchFloor, "new physical dispatch ids start above imported floor")
	a.decision <- runtimeTestDecision{execution: &runtimeTestExecution{}}
	a.report(Result{State: StateCompleted})
	rec := runtimeTestRecordToken(t, ctx, r, RecordSettled, "ar.4", a.launch.Token)
	require.Greater(t, rec.Sequence, uint64(65), "first post-import event clears park watermark")
	require.Greater(t, rec.Sequence, img.ProjectionFloor)
	runtimeTestClose(t, ctx, r)
}

func idToIndex(img AdoptedRoot, id ID) int {
	for i := range img.Nodes {
		if img.Nodes[i].ID == id {
			return i
		}
	}
	return -1
}

func TestAdoptSavedStatesPreserved(t *testing.T) {
	t.Parallel()
	// Actual schema states: a Running batch root, a terminal node with EMPTY
	// result fields, a cause-wins terminal node whose result state differs
	// from the final state, a Cancelling batch node, and saved control
	// columns — all preserved exactly, in both input orders.
	build := func() AdoptedRoot {
		img := adoptTestImage()
		img.Nodes[0].State = StateRunning // realistic running root
		img.Nodes[3].State, img.Nodes[3].ResumePending = StatePending, true
		img.Nodes[1].State = StateCompleted
		img.Nodes[1].Outcome = Outcome{State: StateCompleted, Code: "saved_ok"} // result fields kept
		img.Nodes[1].Control, img.Nodes[1].ControlError, img.Nodes[1].ControlPending = ControlFailed, "ctl_err", true
		img.Nodes[2].State = StateCancelled                                   // a cause won
		img.Nodes[2].Outcome = Outcome{State: StateCompleted, Code: "res_ok"} // result differs from final state
		img.Nodes[3].State, img.Nodes[3].ResumePending = StateRunning, true
		return img
	}
	forward, reversed := build(), build()
	for i, j := 0, len(reversed.Nodes)-1; i < j; i, j = i+1, j-1 {
		reversed.Nodes[i], reversed.Nodes[j] = reversed.Nodes[j], reversed.Nodes[i]
	}
	ctx := runtimeTestContext(t)
	rf, _, _, fctx := adoptTestNew(t)
	rr, _, _, rctx := adoptTestNew(t)
	require.NoError(t, rf.importAdopted(fctx, forward))
	require.NoError(t, rr.importAdopted(rctx, reversed), "reversed/permuted input order imports identically")
	for _, r := range []*Runner{rf, rr} {
		root, err := r.View(ctx, "ar")
		require.NoError(t, err)
		require.Equal(t, StateRunning, root.State, "nonterminal batch state preserved as saved")
		done, err := r.View(ctx, "ar.1")
		require.NoError(t, err)
		require.Equal(t, StateCompleted, done.State)
		require.Equal(t, ControlFailed, done.Control, "saved control columns preserved")
		require.Equal(t, "ctl_err", done.ControlError)
		require.True(t, done.ControlPending)
		cause, err := r.View(ctx, "ar.2")
		require.NoError(t, err)
		require.Equal(t, StateCancelled, cause.State, "final state preserved")
		require.Equal(t, Outcome{State: StateCompleted, Code: "res_ok"}, cause.Outcome, "a winning cause keeps its differing result verbatim")
		pend, err := r.View(ctx, "ar.4")
		require.NoError(t, err)
		require.Equal(t, StatePending, pend.State)
		require.Empty(t, pend.Outcome, "pending node has no outcome")
		s, err := r.Snapshot(ctx, "ar")
		require.NoError(t, err)
		require.Equal(t, Counts{Pending: 1, Active: 1, Completed: 1, Cancelled: 1, AnsweredNotConsumed: 1}, s.Counts)
	}
	for _, id := range []ID{"ar", "ar.1", "ar.2", "ar.3", "ar.4"} {
		vf, err1 := rf.View(ctx, id)
		vr, err2 := rr.View(ctx, id)
		require.NoError(t, err1)
		require.NoError(t, err2)
		require.Equal(t, vf, vr, "permuted input order yields identical views")
	}
	runtimeTestClose(t, ctx, rf)
	runtimeTestClose(t, ctx, rr)
}

func TestAdoptParkStatePreserved(t *testing.T) {
	t.Parallel()
	ctx := runtimeTestContext(t)
	r, _, seen, actx := adoptTestNew(t)
	img := adoptTestImage()
	require.NoError(t, r.importAdopted(actx, img))
	// The validated saved park image is preserved as a private VALUE COPY in
	// Runner-owned dormant state: durable cursor, steps bound, epoch and the
	// per-node dispatch identity survive the seed's Attempt reconstruction.
	p, ok := r.adoptSavedPark("ar.3")
	require.True(t, ok)
	saved := img.Nodes[idToIndex(img, "ar.3")].Park
	require.Equal(t, *saved, p, "validated saved park image preserved verbatim")
	require.Equal(t, int64(1), p.Cursor)
	require.Equal(t, int64(1), p.Steps)
	require.Equal(t, "d2p", p.DispatchID)
	require.Equal(t, uint64(3), p.Epoch)
	_, ok = r.adoptSavedPark("ar.4")
	require.False(t, ok, "non-parked nodes keep no park image")
	require.Empty(t, *seen)
	runtimeTestClose(t, ctx, r)
}

func TestAdoptConsumedContinuationRestored(t *testing.T) {
	t.Parallel()
	ctx := runtimeTestContext(t)
	r, exec, seen, actx := adoptTestNew(t)
	img := adoptTestImage()
	img.Nodes[3].Park.ProjectionSeq = 65
	n := &img.Nodes[idToIndex(img, "ar.3")]
	n.State, n.ResumePending = StatePending, true
	require.NoError(t, r.importAdopted(actx, img))
	s, err := r.Snapshot(ctx, "ar")
	require.NoError(t, err)
	require.Equal(t, StatePending, s.Descendants[2].State)
	require.Equal(t, Counts{Pending: 2, Completed: 1, Failed: 1, AnsweredNotConsumed: 1}, s.Counts)
	require.NoError(t, r.CapacityAvailable(ctx, ""))
	require.Len(t, *seen, 2)
	require.ElementsMatch(t, []ID{"ar.3", "ar.4"}, []ID{(*seen)[0].ID, (*seen)[1].ID})
	attempts := map[ID]*runtimeTestAttempt{}
	for range 2 {
		x := runtimeTestReceive(t, ctx, exec.starts)
		attempts[x.launch.ID] = x
	}
	for _, x := range attempts {
		x.decision <- runtimeTestDecision{execution: &runtimeTestExecution{}}
		x.report(Result{State: StateCompleted})
	}
	runtimeTestRecordToken(t, ctx, r, RecordSettled, "ar.3", attempts["ar.3"].launch.Token)
	runtimeTestClose(t, ctx, r)
}

func TestAdoptRefusals(t *testing.T) {
	t.Parallel()
	hookCalls := 0
	r, _, _, actx := runtimeTestCommitNew(t, func(context.Context, Transition) error {
		hookCalls++
		return nil
	})
	probeCalls := 0
	r.dispatchProbe = func(Launch) { probeCalls++ }
	b := runtimeTestSubmit(t, actx, r, "live", runtimeTestBatch(ModeParallel, NotifyAll, runtimeTestTask()))
	_ = b
	img := adoptTestImage()
	err := r.importAdopted(actx, img)
	require.ErrorIs(t, err, ErrAdoptNonEmpty, "import into a non-empty Runner")
	require.Equal(t, 1, hookCalls, "only the submit's own commit; the refusal added none")
	require.Equal(t, 1, probeCalls, "only the submit's own dispatch; the refusal dispatched none")

	corrupt := func(mutate func(*AdoptedRoot)) AdoptedRoot {
		img := adoptTestImage()
		mutate(&img)
		return img
	}
	cases := []struct {
		name string
		img  AdoptedRoot
		want error
	}{
		{"unknown_version", corrupt(func(a *AdoptedRoot) { a.Nodes[3].Park.Version = 99 }), park.ErrUnknownVersion},
		{"missing_parts", corrupt(func(a *AdoptedRoot) { a.DispatchID = "" }), park.ErrMissingParts},
		{"missing_node", corrupt(func(a *AdoptedRoot) { a.Nodes[3].Parent = "ar.9" }), ErrAdoptBrokenTree},
		{"corrupt_image", corrupt(func(a *AdoptedRoot) { a.Nodes[3].Park.Image.Token = 0 }), park.ErrSavedImageCorrupt},
		{"cursor_outside", corrupt(func(a *AdoptedRoot) { a.Nodes[3].Park.Cursor = 5 }), park.ErrCursorOutside},
		{"epoch_below_floor", corrupt(func(a *AdoptedRoot) { a.Epoch = 10 }), park.ErrEpochBelowFloor},
		{"seq_below_floor", corrupt(func(a *AdoptedRoot) { a.ParkSeqFloor = 5 }), park.ErrSeqBelowFloor},
		{"projection_below_floor", corrupt(func(a *AdoptedRoot) { a.Nodes[3].Park.ProjectionSeq = 5 }), park.ErrProjectionBelowFloor},
		{"duplicate_id", corrupt(func(a *AdoptedRoot) { a.Nodes[3].ID = "ar.2" }), ErrAdoptBrokenTree},
		{"ordinal_gap", corrupt(func(a *AdoptedRoot) { a.Nodes = []AdoptedNode{a.Nodes[0], a.Nodes[1], a.Nodes[2], a.Nodes[4]} }), ErrAdoptBrokenTree}, // ar.3 is missing
		{"ordinal_gap_noncanonical_id", corrupt(func(a *AdoptedRoot) { a.Nodes[4].Ordinal = 5 }), ErrAdoptBrokenTree},
		{"duplicate_ordinal", corrupt(func(a *AdoptedRoot) { a.Nodes[3].Ordinal = 2 }), ErrAdoptBrokenTree},
		{"cycle_shape_not_canonical", corrupt(func(a *AdoptedRoot) {
			a.Nodes = a.Nodes[:3]
			a.Nodes[1].Spec = runtimeTestBatch(ModeParallel, NotifyAll)
			a.Nodes[2].Spec = runtimeTestBatch(ModeParallel, NotifyAll)
			a.Nodes[1].Control, a.Nodes[1].ControlError, a.Nodes[1].ControlPending = ControlNone, "", false
			a.Nodes[2].Control, a.Nodes[2].ControlError, a.Nodes[2].ControlPending = ControlNone, "", false
			a.Nodes[1].Parent, a.Nodes[1].Ordinal = "ar.2", 1
			a.Nodes[2].Parent, a.Nodes[2].Ordinal = "ar.1", 1
		}), ErrAdoptBrokenTree},
		{"terminal_batch_child", corrupt(func(a *AdoptedRoot) {
			a.Nodes[1].Spec = runtimeTestBatch(ModeParallel, NotifyAll, runtimeTestTask())
			a.Nodes[1].State = StateCompleted
			a.Nodes[1].Outcome = Outcome{State: StateCompleted}
			a.Nodes[1].Control, a.Nodes[1].ControlError, a.Nodes[1].ControlPending = ControlNone, "", false
			a.Nodes = append(a.Nodes, AdoptedNode{ID: "ar.1.1", Parent: "ar.1", Ordinal: 1, Spec: runtimeTestTask(), State: StatePending})
		}), ErrAdoptState},
		{"task_root", corrupt(func(a *AdoptedRoot) {
			a.Nodes = []AdoptedNode{{ID: "ar", Spec: runtimeTestTask(), State: StatePending}}
		}), ErrAdoptBrokenTree},
		{"noncanonical_child_id", corrupt(func(a *AdoptedRoot) { a.Nodes[4].ID = "ar.9" }), ErrAdoptBrokenTree},
		{"seq_floor_at_limit", corrupt(func(a *AdoptedRoot) { a.SeqFloor = math.MaxUint64 }), ErrAdoptOverLimits},
		{"projection_floor_at_limit", corrupt(func(a *AdoptedRoot) { a.ProjectionFloor = math.MaxUint64 }), ErrAdoptOverLimits},
		{"token_floor_at_limit", corrupt(func(a *AdoptedRoot) { a.TokenFloor = math.MaxUint64 }), ErrAdoptOverLimits},
		{"dispatch_floor_at_limit", corrupt(func(a *AdoptedRoot) { a.DispatchFloor = math.MaxUint64 }), ErrAdoptOverLimits},
		{"park_projection_at_limit", corrupt(func(a *AdoptedRoot) { a.Nodes[3].Park.ProjectionSeq = math.MaxUint64 }), ErrAdoptOverLimits},
		{"in_flight_running", corrupt(func(a *AdoptedRoot) { a.Nodes[4].State = StateRunning }), ErrAdoptInFlight},
		{"in_flight_starting", corrupt(func(a *AdoptedRoot) { a.Nodes[4].State = StateStarting }), ErrAdoptInFlight},
		{"in_flight_cancelling", corrupt(func(a *AdoptedRoot) { a.Nodes[4].State = StateCancelling }), ErrAdoptInFlight},
		{"active_missing_park", corrupt(func(a *AdoptedRoot) { a.Nodes[3].Park = nil }), ErrAdoptInFlight},
		{"park_on_pending_without_resume", corrupt(func(a *AdoptedRoot) { a.Nodes[3].State = StatePending }), ErrAdoptInFlight},
		{"resume_pending_waiting", corrupt(func(a *AdoptedRoot) {
			a.Nodes[3].Park.Image.Phase = park.PhaseWaiting
			a.Nodes[3].Park.Image.Cursor = 0
			a.Nodes[3].Park.Cursor, a.Nodes[3].Park.Steps = 0, 0
			a.Nodes[3].ResumePending = true
		}), ErrAdoptInFlight},
		{"parked_batch", corrupt(func(a *AdoptedRoot) { a.Nodes[3].Spec = runtimeTestBatch(ModeParallel, NotifyAll) }), ErrAdoptState},
		{"charged_park", corrupt(func(a *AdoptedRoot) { a.Nodes[3].Park.Image.Charged = true }), ErrAdoptInFlight},
		{"nonquiesced_park", corrupt(func(a *AdoptedRoot) { a.Nodes[3].Park.Image.Quiesced = false }), ErrAdoptInFlight},
		{"park_unsupported_phase", corrupt(func(a *AdoptedRoot) { a.Nodes[3].Park.Image.Phase = park.PhaseResumed }), ErrAdoptInFlight},
		{"outcome_on_pending", corrupt(func(a *AdoptedRoot) { a.Nodes[4].Outcome = Outcome{State: StateCompleted, Code: "x"} }), ErrAdoptState},
		{"outcome_nonterminal", corrupt(func(a *AdoptedRoot) { a.Nodes[1].Outcome.State = StateRunning }), ErrAdoptState},
		{"batch_outcome", corrupt(func(a *AdoptedRoot) {
			a.Nodes[0].State = StateCompleted
			a.Nodes[0].Outcome = Outcome{State: StateCompleted}
		}), ErrAdoptState},
		{"invalid_cause", corrupt(func(a *AdoptedRoot) { a.Nodes[1].Cause = Cause("arbitrary") }), ErrAdoptState},
		{"park_token_mismatch", corrupt(func(a *AdoptedRoot) { a.Nodes[3].Park.Image.Token = 6 }), ErrAdoptState},
		{"park_epoch_mismatch", corrupt(func(a *AdoptedRoot) { a.Nodes[3].Park.Epoch = 5 }), ErrAdoptState},
		{"control_on_batch", corrupt(func(a *AdoptedRoot) { a.Nodes[0].Control = ControlPending }), ErrAdoptState},
		{"bad_control", corrupt(func(a *AdoptedRoot) { a.Nodes[1].Control = ControlState("weird") }), ErrAdoptState},
		{"over_limits", corrupt(func(a *AdoptedRoot) {
			for i := 5; i <= 134; i++ {
				a.Nodes = append(a.Nodes, AdoptedNode{ID: ID(fmt.Sprintf("ar.%d", i)), Parent: "ar", Ordinal: i, Spec: runtimeTestTask(), State: StatePending})
			}
		}), ErrAdoptOverLimits},
		// Sequential child-order refusal driven ONLY by saved Ordinal order:
		// in input slice order (ar.3 running first, then ar.2 pending) the
		// defective input-order scan saw no violation; the Ordinal-ordered
		// scan must still refuse ar.3 (running sibling after a pending one).
		{"sequential_child_order_permuted", corrupt(func(a *AdoptedRoot) {
			a.Nodes[0].Spec = runtimeTestBatch(ModeSequential, NotifyAll, runtimeTestTask(), runtimeTestTask(), runtimeTestTask(), runtimeTestTask())
			a.Nodes[2].State, a.Nodes[2].Outcome = StatePending, Outcome{}
			a.Nodes = []AdoptedNode{a.Nodes[0], a.Nodes[3], a.Nodes[2], a.Nodes[1], a.Nodes[4]}
		}), ErrAdoptState},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fresh, _, freshSeen, fctx := adoptTestNew(t)
			before := adoptTestObserve(fresh)
			err := fresh.importAdopted(fctx, tc.img)
			require.ErrorIs(t, err, tc.want, tc.name)
			after := adoptTestObserve(fresh)
			require.Equal(t, before, after, "refusal left the Runner byte-for-byte unchanged")
			require.Empty(t, *freshSeen, "no dispatch on refusal")
			require.Zero(t, after.feedHead, "feed saw nothing")
		})
	}
}

func TestAdoptAtomicityUnderFault(t *testing.T) {
	t.Parallel()
	ctx := runtimeTestContext(t)
	r, _, seen, actx := adoptTestNew(t)
	img := adoptTestImage()
	before := adoptTestObserve(r)
	// Instance-local fault seam (no package-global mutable race): the failure
	// fires AFTER seedAdopted has mutated nodes and floors, so the restore
	// provably rolls back real imported state — observed via the sequence
	// captured inside the probe.
	mutated := uint64(0)
	r.adoptSeedFault = func() error {
		mutated = r.engine.sequence
		return errors.New("injected seed failure")
	}
	err := r.importAdopted(actx, img)
	r.adoptSeedFault = nil
	require.Error(t, err)
	require.GreaterOrEqual(t, mutated, img.SeqFloor, "fault fired only after at least one Engine mutation")
	after := adoptTestObserve(r)
	require.Equal(t, before, after, "a failing seed step leaves no partially imported nodes")
	require.Empty(t, *seen)
	require.Zero(t, adoptTestObserve(r).feedHead, "feed saw nothing")
	// The Runner still works: the retry without the fault succeeds.
	require.NoError(t, r.importAdopted(actx, img))
	v, err := r.View(ctx, "ar.1")
	require.NoError(t, err)
	require.Equal(t, StateCompleted, v.State)
	runtimeTestClose(t, ctx, r)
}

// TestAdoptParkPhaseDifferential drives a real Runner through W/A/Y and imports
// the image read from its engine (never a hand-built receipt).
func TestAdoptParkPhaseDifferential(t *testing.T) {
	t.Parallel()
	s := adoptSideNew(t)
	runtimeTestSubmit(t, s.ctx, s.r, "phase", OneItem(TaskSpec{Kind: "controlled"}))
	attempt := s.start(t)
	s.accept(t, attempt)
	nodeID, token := attempt.launch.ID, attempt.launch.Token
	require.NoError(t, s.r.parkEvent(s.ctx, Event{Type: EventParkPublished, Node: nodeID, Token: token, Seq: 1}))
	// A1 is allowed while the original Start still owns its slot.
	require.NoError(t, s.r.parkEvent(s.ctx, Event{Type: EventAnswerAccepted, Node: nodeID, Token: token, Seq: 1}))
	attempt.report(Result{State: StateCompleted}) // a stale completion retires the driver
	s.waitMessage(t, runnerCompletion, s.r.identityOf(t, s.ctx, token))
	require.NoError(t, s.r.parkEvent(s.ctx, Event{Type: EventParkAcknowledged, Node: nodeID, Token: token, Seq: 1}))

	image := exportAdopted(t, s.r)
	require.False(t, image.Nodes[idToIndex(image, nodeID)].ResumePending, "the answer is accepted but not consumed")
	fresh, _ := adoptDiffClone(t, s)
	require.Equal(t, StateRunning, runtimeTestView(t, fresh.ctx, fresh.r, nodeID).State)
	snap, err := fresh.r.Snapshot(fresh.ctx, image.RootID)
	require.NoError(t, err)
	require.Len(t, snap.ParkQuestions, 1)
	require.Equal(t, park.PhaseAnswered, snap.ParkQuestions[0].Phase)
	require.NoError(t, fresh.r.CapacityAvailable(fresh.ctx, ""))
	select {
	case <-fresh.exec.starts:
		t.Fatal("an unconsumed answered continuation was dispatched")
	default:
	}
	runtimeTestClose(t, fresh.ctx, fresh.r)
	runtimeTestClose(t, s.ctx, s.r)
}

func TestAdoptAcceptsSkippedAndRunningConsumedLatch(t *testing.T) {
	t.Parallel()
	ctx := runtimeTestContext(t)
	img := adoptTestImage()
	img.Nodes[1].State = StateSkipped
	img.Nodes[1].Outcome = Outcome{State: StateSkipped, Code: "on_fail"}
	img.Nodes[4].State = StateCompleted
	img.Nodes[4].Outcome = Outcome{State: StateCompleted}
	img.Nodes[3].State = StateRunning
	img.Nodes[3].ResumePending = true
	r, exec, _, runctx := adoptTestNew(t)
	require.NoError(t, r.importAdopted(runctx, img))
	skipped, err := r.View(ctx, "ar.1")
	require.NoError(t, err)
	require.Equal(t, StateSkipped, skipped.State)
	require.Equal(t, Outcome{State: StateSkipped, Code: "on_fail"}, skipped.Outcome, "seed preserves skipped outcome verbatim")
	_, err = r.View(ctx, "ar.3")
	require.NoError(t, err)
	require.NoError(t, r.CapacityAvailable(runctx, ""))
	a := runtimeTestReceive(t, ctx, exec.starts)
	a.decision <- runtimeTestDecision{execution: &runtimeTestExecution{}}
	a.report(Result{State: StateCompleted})
	runtimeTestRecordToken(t, ctx, r, RecordSettled, "ar.3", a.launch.Token)
	runtimeTestClose(t, runctx, r)
}

func TestAdoptDormantWaitingParkDoesNotBlockRoot(t *testing.T) {
	t.Parallel()
	ctx := runtimeTestContext(t)
	img := adoptTestImage()
	// Ordinary W is quiesced and uncharged; charged pre-ack images are refused.
	img.Nodes[3].Park.Image.Phase = park.PhaseWaiting
	img.Nodes[3].Park.Image.Charged = false
	img.Nodes[3].Park.Image.Quiesced = true
	img.Nodes[3].Park.Image.Cursor = 1
	img.Nodes[3].Park.Cursor, img.Nodes[3].Park.Steps = 1, 1
	img.Nodes[3].ResumePending = false
	r, exec, seen, runctx := adoptTestNew(t)
	require.NoError(t, r.importAdopted(runctx, img))
	v, err := r.View(ctx, "ar.3")
	require.NoError(t, err)
	require.Equal(t, StateRunning, v.State)
	require.NoError(t, r.Stop(runctx, "ar"))
	runtimeTestWait(t, runctx, r.batches["ar"])
	v, err = r.View(ctx, "ar.3")
	require.NoError(t, err)
	require.Equal(t, StateCancelled, v.State)
	_, err = r.Submit(ctx, SubmitRequest{Root: "new", Spec: runtimeTestBatch(ModeParallel, NotifyAll)})
	require.NoError(t, err)
	require.Empty(t, *seen)
	select {
	case <-exec.starts:
		t.Fatal("charged orphan was redispatched")
	default:
	}
	runtimeTestClose(t, runctx, r)
}

// TestAdoptCapacityRefusalDifferential imports a consumed answer whose
// continuation was refused for capacity (Pending with the resume latch) and
// compares it with the source step by step.
func TestAdoptCapacityRefusalDifferential(t *testing.T) {
	t.Parallel()
	src := adoptSideNew(t)
	batch := runtimeTestSubmit(t, src.ctx, src.r, "diff", OneItem(TaskSpec{Kind: "controlled"}))
	first := src.start(t)
	src.accept(t, first)
	nodeID, token := first.launch.ID, first.launch.Token
	require.NoError(t, src.r.parkEvent(src.ctx, Event{Type: EventParkPublished, Node: nodeID, Token: token, Seq: 1}))
	require.NoError(t, src.r.parkEvent(src.ctx, Event{Type: EventAnswerAccepted, Node: nodeID, Token: token, Seq: 1}))
	first.report(Result{State: StateCompleted})
	src.waitMessage(t, runnerCompletion, src.r.identityOf(t, src.ctx, token))
	require.NoError(t, src.r.parkEvent(src.ctx, Event{Type: EventParkAcknowledged, Node: nodeID, Token: token, Seq: 1}))
	require.NoError(t, src.r.parkEvent(src.ctx, Event{Type: EventAnswerConsumed, Node: nodeID, Token: token, Seq: 1}))
	refused := src.start(t)
	refused.decision <- runtimeTestDecision{err: ErrCapacity}
	waitRecordAfter(t, src.ctx, src.r, RecordStartRejected, nodeID, 1)
	var pending, latched bool
	src.r.onLoop(t, src.ctx, func() {
		n := src.r.engine.nodes[nodeID]
		pending, latched = n.view.State == StatePending, n.parkResume
	})
	require.True(t, pending)
	require.True(t, latched)

	dst, ids := adoptDiffClone(t, src)
	adoptDiffCompare(t, "checkpoint", src, dst, "diff", ids)
	require.Equal(t, StatePending, runtimeTestView(t, dst.ctx, dst.r, nodeID).State)
	require.NoError(t, src.r.CapacityAvailable(src.ctx, ""))
	require.NoError(t, dst.r.CapacityAvailable(dst.ctx, ""))
	a, b := adoptDiffBothStart(t, src, dst, nodeID)
	adoptDiffCompare(t, "continuation started", src, dst, "diff", ids)
	src.settle(t, a, StateCompleted)
	dst.settle(t, b, StateCompleted)
	require.Equal(t, runtimeTestWait(t, src.ctx, batch), runtimeTestWait(t, dst.ctx, dst.r.batches["diff"]))
	adoptDiffCompare(t, "root settled", src, dst, "diff", ids)
	runtimeTestClose(t, src.ctx, src.r)
	runtimeTestClose(t, dst.ctx, dst.r)
}

func TestAdoptImportDoesNotPublishOrCallCommitHook(t *testing.T) {
	t.Parallel()
	calls := 0
	r, _, _, ctx := runtimeTestCommitNew(t, func(context.Context, Transition) error {
		calls++
		return nil
	})
	r.mu.Lock()
	beforeHead, beforeRecords := r.feed.head, len(r.feed.records)
	r.mu.Unlock()
	require.NoError(t, r.importAdopted(ctx, adoptTestImage()))
	r.mu.Lock()
	afterHead, afterRecords := r.feed.head, len(r.feed.records)
	r.mu.Unlock()
	require.Equal(t, beforeHead, afterHead, "import must not fabricate feed history")
	require.Equal(t, beforeRecords, afterRecords, "import must not append feed records")
	require.Zero(t, calls, "import must not call CommitHook")
	runtimeTestClose(t, ctx, r)
}

// TestAdoptSequentialChildOrderOrdinalScan proves the sequential child-order
// validation reads saved Ordinal order, not the input slice order: the same
// valid mid-run tree (completed, running+parked, pending, pending) imports
// identically whether the sibling slice arrives in Ordinal order or in a
// permutation that a slice-order scan would falsely refuse (pending siblings
// encountered before the running one).
func TestAdoptSequentialChildOrderOrdinalScan(t *testing.T) {
	t.Parallel()
	ctx := runtimeTestContext(t)
	build := func() AdoptedRoot {
		img := adoptTestImage()
		img.Nodes[0].Spec = runtimeTestBatch(ModeSequential, NotifyAll, runtimeTestTask(), runtimeTestTask(), runtimeTestTask(), runtimeTestTask())
		// Ordinal order with canonical ids: completed, running+parked, pending, pending.
		img.Nodes[2], img.Nodes[3] = img.Nodes[3], img.Nodes[2]
		img.Nodes[2].ID, img.Nodes[2].Ordinal, img.Nodes[2].Park.Image.NodeID = "ar.2", 2, "ar.2"
		img.Nodes[3].ID, img.Nodes[3].Ordinal = "ar.3", 3
		img.Nodes[3].State, img.Nodes[3].Outcome = StatePending, Outcome{}
		return img
	}
	forward := build()
	permuted := build()
	permuted.Nodes = []AdoptedNode{permuted.Nodes[0], permuted.Nodes[4], permuted.Nodes[2], permuted.Nodes[3], permuted.Nodes[1]}
	rf, _, seenf, fctx := adoptTestNew(t)
	rr, _, seenr, rctx := adoptTestNew(t)
	require.NoError(t, rf.importAdopted(fctx, forward))
	require.NoError(t, rr.importAdopted(rctx, permuted), "permuted input order must not falsely refuse a valid sequential tree")
	for _, id := range []ID{"ar", "ar.1", "ar.2", "ar.3", "ar.4"} {
		vf, err1 := rf.View(ctx, id)
		vr, err2 := rr.View(ctx, id)
		require.NoError(t, err1)
		require.NoError(t, err2)
		require.Equal(t, vf, vr, "permuted input order yields identical views")
	}
	require.Empty(t, *seenf)
	require.Empty(t, *seenr)
	runtimeTestClose(t, ctx, rf)
	runtimeTestClose(t, ctx, rr)
}

// TestAdoptAnnouncedNoticesOmittedFromHookAndFeed: after importing a tree
// whose nodes were all announced on the source host, the first post-import
// settlement must reach BOTH the CommitHook transition and the feed records
// with the prior announcements omitted — only the exact one new node
// (ar.4's leaf notice; the announced root's KindRoot notice is suppressed).
func TestAdoptAnnouncedNoticesOmittedFromHookAndFeed(t *testing.T) {
	t.Parallel()
	hookNotices := make(chan []ID, 8)
	r, e, _, ctx := runtimeTestCommitNew(t, func(_ context.Context, tr Transition) error {
		if len(tr.Notices) > 0 {
			nodes := make([]ID, 0, len(tr.Notices))
			for _, n := range tr.Notices {
				nodes = append(nodes, n.Node)
			}
			hookNotices <- nodes
		}
		return nil
	})
	img := adoptTestImage()
	img.Nodes[0].Spec = runtimeTestBatch(ModeParallel, NotifyEach, runtimeTestTask(), runtimeTestTask(), runtimeTestTask(), runtimeTestTask())
	img.Nodes[3].Park, img.Nodes[3].State = nil, StateCompleted // root settles when ar.4 settles, emitting the announced root notice
	img.Nodes[3].Outcome = Outcome{State: StateCompleted}
	for i := 0; i <= 3; i++ { // prior announcements: root and terminal/parked siblings only
		img.Nodes[i].Announced = true
	}
	require.NoError(t, r.importAdopted(ctx, img))
	require.Len(t, hookNotices, 0, "import published nothing")

	require.NoError(t, r.CapacityAvailable(ctx, ""))
	a := runtimeTestReceive(t, ctx, e.starts)
	require.Equal(t, ID("ar.4"), a.launch.ID)
	a.decision <- runtimeTestDecision{execution: &runtimeTestExecution{}}
	a.report(Result{State: StateCompleted})
	runtimeTestRecordToken(t, ctx, r, RecordSettled, "ar.4", a.launch.Token)

	require.Equal(t, []ID{"ar.4"}, runtimeTestReceive(t, ctx, hookNotices), "hook saw the exact one new node; the announced root notice was omitted")

	page := runtimeTestPage(t, ctx, r)
	var feedNotices []ID
	for _, rec := range page.Records {
		if rec.Type == RecordNotice {
			feedNotices = append(feedNotices, rec.Node)
		}
	}
	require.Equal(t, []ID{"ar.4"}, feedNotices, "feed saw the exact one new node; the announced root notice was omitted")

	// The new node's notice keeps its full payload, and the announced root is
	// suppressed everywhere without changing any other feed row.
	found := false
	for _, rec := range page.Records {
		if rec.Type == RecordNotice && rec.Node == "ar.4" {
			found = true
			require.Equal(t, StateCompleted, rec.State)
			require.Equal(t, KindTask, rec.Kind)
		}
	}
	require.True(t, found)
	for _, rec := range page.Records {
		require.NotEqual(t, ID("ar"), rec.Node, "announced root never appears in any feed row")
	}
	runtimeTestClose(t, ctx, r)
}
