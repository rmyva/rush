package jobbatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/session/jobbatch/park"
	"github.com/stretchr/testify/require"
)

// adoptTestImage: root "ar" (parallel), two terminal siblings, one parked
// answered leaf, one queued leaf; the standard import fixture.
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

func adoptTestNew(t *testing.T) (*Runner, *runtimeTestExecutor, *[]Launch, context.Context) {
	t.Helper()
	r, e, _, ctx := runtimeTestNew(t, 4, 64, nil)
	seen := &[]Launch{}
	r.dispatchProbe = func(l Launch) { *seen = append(*seen, l) }
	return r, e, seen, ctx
}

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

func TestAdoptCompleteImage(t *testing.T) {
	t.Parallel()
	ctx := runtimeTestContext(t)
	r, exec, seen, actx := adoptTestNew(t)
	img := adoptTestImage()
	require.NoError(t, r.importAdopted(actx, img))
	require.Empty(t, *seen, "import dispatches nothing")
	// Views equal the saved values (terminals: TestAdoptSavedStatesPreserved).
	for _, id := range []ID{"ar", "ar.1", "ar.2", "ar.3", "ar.4"} {
		v, err := r.View(ctx, id)
		require.NoError(t, err, id)
		imgNode := img.Nodes[idToIndex(img, id)]
		require.Equal(t, imgNode.ID, v.ID)
		require.Equal(t, imgNode.Ordinal, v.Ordinal, id)
		require.Equal(t, imgNode.State, v.State, id)
	}
	s, err := r.Snapshot(ctx, "ar")
	require.NoError(t, err)
	require.Len(t, s.Descendants, 4)
	require.Equal(t, Counts{Pending: 1, Active: 1, Completed: 1, Failed: 1, AnsweredNotConsumed: 1}, s.Counts)
	require.Len(t, s.ParkQuestions, 1)
	require.Equal(t, ID("ar.3"), s.ParkQuestions[0].Node)
	require.Equal(t, park.PhaseAnswered, s.ParkQuestions[0].Phase)
	require.Equal(t, uint64(65), s.Sequence, "snapshot exposes imported park watermark")
	// Terminal nodes never dispatch; the queued leaf is the only candidate.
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
	// result fields, a cause-wins terminal node, a Cancelling batch node.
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
	// Permuted-input view equality: TestAdoptSequentialChildOrderOrdinalScan.
	runtimeTestClose(t, ctx, rf)
	runtimeTestClose(t, ctx, rr)
}

func TestAdoptParkStatePreserved(t *testing.T) {
	t.Parallel()
	ctx := runtimeTestContext(t)
	r, _, seen, actx := adoptTestNew(t)
	img := adoptTestImage()
	require.NoError(t, r.importAdopted(actx, img))
	// The validated saved park image is preserved as a private VALUE COPY.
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
	r, _, _, actx := runtimeTestCommitNew(t, func(context.Context, Transition) error { hookCalls++; return nil })
	probeCalls := 0
	r.dispatchProbe = func(Launch) { probeCalls++ }
	b := runtimeTestSubmit(t, actx, r, "live", runtimeTestBatch(ModeParallel, NotifyAll, runtimeTestTask()))
	img := adoptTestImage()
	_ = b // silence unused in the refusal-only path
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
			a.Nodes[1].Spec, a.Nodes[2].Spec = runtimeTestBatch(ModeParallel, NotifyAll), runtimeTestBatch(ModeParallel, NotifyAll)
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
			a.Nodes[3].Park.Image.Phase, a.Nodes[3].Park.Image.Cursor, a.Nodes[3].Park.Cursor, a.Nodes[3].Park.Steps, a.Nodes[3].ResumePending = park.PhaseWaiting, 0, 0, 0, true
		}), ErrAdoptInFlight},
		{"parked_batch", corrupt(func(a *AdoptedRoot) { a.Nodes[3].Spec = runtimeTestBatch(ModeParallel, NotifyAll) }), ErrAdoptState},
		{"charged_park", corrupt(func(a *AdoptedRoot) { a.Nodes[3].Park.Image.Charged = true }), ErrAdoptInFlight},
		{"nonquiesced_park", corrupt(func(a *AdoptedRoot) { a.Nodes[3].Park.Image.Quiesced = false }), ErrAdoptInFlight},
		{"park_unsupported_phase", corrupt(func(a *AdoptedRoot) { a.Nodes[3].Park.Image.Phase = park.PhaseResumed }), ErrAdoptInFlight},
		{"outcome_on_pending", corrupt(func(a *AdoptedRoot) { a.Nodes[4].Outcome = Outcome{State: StateCompleted, Code: "x"} }), ErrAdoptState},
		{"outcome_nonterminal", corrupt(func(a *AdoptedRoot) { a.Nodes[1].Outcome.State = StateRunning }), ErrAdoptState},
		{"batch_outcome", corrupt(func(a *AdoptedRoot) {
			a.Nodes[0].State, a.Nodes[0].Outcome = StateCompleted, Outcome{State: StateCompleted}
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
		// Sequential order refusal driven ONLY by saved Ordinal order.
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

// TestAdoptAtomicityUnderFault proves a failing seed step rolls back.
func TestAdoptAtomicityUnderFault(t *testing.T) {
	t.Parallel()
	ctx := runtimeTestContext(t)
	r, _, seen, actx := adoptTestNew(t)
	img := adoptTestImage()
	before := adoptTestObserve(r)
	// Instance-local fault seam (no package-global mutable race): the failure
	// fires AFTER seedAdopted has mutated nodes and floors.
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

// TestAdoptParkPhaseDifferential drives W/A/Y live, then imports the image
// read from its engine (never a hand-built receipt).
func TestAdoptParkPhaseDifferential(t *testing.T) {
	t.Parallel()
	s := adoptSideNew(t)
	runtimeTestSubmit(t, s.ctx, s.r, "phase", OneItem(TaskSpec{Kind: "controlled"}))
	attempt := s.start(t)
	s.accept(t, attempt)
	nodeID, token := attempt.launch.ID, attempt.launch.Token
	require.NoError(t, s.r.parkEvent(s.ctx, Event{Type: EventParkPublished, Node: nodeID, Token: token, Seq: 1}))
	require.NoError(t, s.r.parkEvent(s.ctx, Event{Type: EventAnswerAccepted, Node: nodeID, Token: token, Seq: 1})) // A1 allowed while Start owns the slot
	attempt.report(Result{State: StateCompleted})                                                                  // a stale completion retires the driver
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
	select { // negative assertion: one bounded observation window
	case <-fresh.exec.starts:
		t.Fatal("an unconsumed answered continuation was dispatched")
	case <-time.After(50 * time.Millisecond):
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
	img.Nodes[4].State, img.Nodes[4].Outcome = StateCompleted, Outcome{State: StateCompleted}
	img.Nodes[3].State, img.Nodes[3].ResumePending = StateRunning, true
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
	img.Nodes[3].Park.Image.Phase, img.Nodes[3].Park.Image.Charged = park.PhaseWaiting, false
	img.Nodes[3].Park.Image.Quiesced, img.Nodes[3].Park.Image.Cursor = true, 1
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

// TestAdoptCapacityRefusalDifferential: a capacity-refused continuation
// imports and resumes identically on the clone.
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
	r, _, _, ctx := runtimeTestCommitNew(t, func(context.Context, Transition) error { calls++; return nil })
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

// TestAdoptSequentialChildOrderOrdinalScan: validation reads Ordinal order —
// a permuted valid tree imports.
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
		require.NoError(t, err1)
		vr, err2 := rr.View(ctx, id)
		require.NoError(t, err2)
		require.Equal(t, vf, vr, "permuted input order yields identical views")
	}
	require.Empty(t, *seenf)
	require.Empty(t, *seenr)
	runtimeTestClose(t, ctx, rf)
	runtimeTestClose(t, ctx, rr)
}

// TestAdoptAnnouncedNoticesOmittedFromHookAndFeed: a fully announced tree
// imports; the first settlement reaches hook and feed minus announcements.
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

func handoffTestNew(t *testing.T, hooks *runnerRequestHooks) (*Runner, *runtimeTestExecutor, *[]Launch, *runtimeTestClock, context.Context) {
	t.Helper()
	r, e, c, ctx := runtimeTestNew(t, 4, 64, hooks)
	seen := &[]Launch{}
	r.dispatchProbe = func(l Launch) { *seen = append(*seen, l) }
	return r, e, seen, c, ctx
}

func handoffOK(uint64) error { return nil }

func TestHandoffOneParkedRootSiblingKeepsRunning(t *testing.T) {
	accepted := make(chan struct{}, 1)
	r, e, _, _, ctx := handoffTestNew(t, &runnerRequestHooks{accepted: func(q *runnerRequest) {
		if q.op == runnerRequestHandoff {
			accepted <- struct{}{}
		}
	}})
	require.NoError(t, r.importAdopted(ctx, adoptTestImage()))
	runtimeTestSubmit(t, ctx, r, "sb", OneItem(TaskSpec{Kind: "controlled"}))
	for i := 0; i < 2; i++ {
		st := runtimeTestReceive(t, ctx, e.starts)
		st.decision <- runtimeTestDecision{execution: &runtimeTestExecution{}}
	}
	e.attempt("ar.4").report(Result{State: StateCompleted})
	runtimeTestRecord(t, ctx, r, RecordSettled, "ar.4")
	runtimeTestRecord(t, ctx, r, RecordStarted, "sb.1")
	require.Equal(t, StateRunning, runtimeTestView(t, ctx, r, "sb.1").State)
	release, done := make(chan struct{}), make(chan error, 1)
	go func() { done <- r.Handoff(ctx, "ar", func(uint64) error { <-release; return nil }) }()
	runtimeTestReceive(t, ctx, accepted)
	require.ErrorIs(t, r.Stop(ctx, "ar.3"), ErrHandoffBusy)
	_, err := r.Submit(ctx, SubmitRequest{Root: "ar", Spec: OneItem(TaskSpec{Kind: "controlled"})})
	require.ErrorIs(t, err, ErrHandoffBusy, "submit to the frozen root is refused")
	_, err = r.Add(ctx, AddRequest{Parent: "ar", Items: []Spec{OneItem(TaskSpec{Kind: "controlled"})}})
	require.ErrorIs(t, err, ErrHandoffBusy, "add under the frozen root is refused")
	close(release)
	require.NoError(t, <-done)
	_, err = r.View(ctx, "ar")
	require.ErrorIs(t, err, ErrUnknownNode) // handed off and detached
	e.reportAll(Result{State: StateCompleted})
	runtimeTestClose(t, ctx, r)
}

func TestHandoffJoinsBeforeCommit(t *testing.T) {
	accepted := make(chan struct{}, 1)
	r, e, _, _, ctx := handoffTestNew(t, &runnerRequestHooks{accepted: func(q *runnerRequest) {
		if q.op == runnerRequestHandoff {
			accepted <- struct{}{}
		}
	}})
	runtimeTestSubmit(t, ctx, r, "jz", OneItem(TaskSpec{Kind: "controlled", Timeout: time.Second}))
	a := runtimeTestAccept(t, ctx, r, e, &runtimeTestExecution{})
	revs, done := make(chan uint64, 1), make(chan error, 1)
	go func() { done <- r.Handoff(ctx, "jz", func(rev uint64) error { revs <- rev; return nil }) }()
	runtimeTestReceive(t, ctx, accepted)
	require.ErrorIs(t, r.Stop(ctx, "jz.1"), ErrHandoffBusy, "freeze holds while the join waits")
	a.report(Result{State: StateCompleted})
	require.NoError(t, <-done)
	require.EqualValues(t, 3, <-revs, "commit observes the settled sequence")
	runtimeTestClose(t, ctx, r)
}

func TestHandoffRefusalsThaw(t *testing.T) {
	{ // a pin outstanding on the leaf's driver
		r, e, _, _, ctx := handoffTestNew(t, nil)
		runtimeTestSubmit(t, ctx, r, "pz", OneItem(TaskSpec{Kind: "controlled"}))
		entered, release := make(chan struct{}), make(chan struct{})
		x := &runtimeTestExecution{inject: func(context.Context, json.RawMessage) error { entered <- struct{}{}; <-release; return nil }}
		a := runtimeTestAccept(t, ctx, r, e, x)
		inj := make(chan error, 1)
		go func() { inj <- r.Inject(ctx, "pz.1", json.RawMessage(`{}`)) }()
		runtimeTestReceive(t, ctx, entered)
		require.ErrorIs(t, r.Handoff(ctx, "pz", nil), ErrHandoffBusy, "nil commit is a typed refusal")
		before := adoptTestObserve(r)
		require.ErrorIs(t, r.Handoff(ctx, "pz", handoffOK), ErrHandoffBusy, "pin refuses")
		require.Equal(t, before, adoptTestObserve(r), "refusal thawed unchanged")
		close(release)
		require.NoError(t, <-inj)
		a.report(Result{State: StateCompleted})
		require.NoError(t, r.Handoff(ctx, "pz", handoffOK), "thawed root retries")
		runtimeTestClose(t, ctx, r)
	}
	{ // a node still in starting refuses
		r, e, _, _, ctx := handoffTestNew(t, nil)
		runtimeTestSubmit(t, ctx, r, "sz", OneItem(TaskSpec{Kind: "controlled"}))
		require.ErrorIs(t, r.Handoff(ctx, "sz", handoffOK), ErrHandoffBusy, "starting node refuses")
		a := runtimeTestReceive(t, ctx, e.starts)
		a.decision <- runtimeTestDecision{execution: &runtimeTestExecution{}}
		a.report(Result{State: StateCompleted})
		runtimeTestClose(t, ctx, r)
	}
	{ // a cancelling node refuses and thaws with the store fingerprint unchanged
		r, e, _, _, ctx := handoffTestNew(t, nil)
		runtimeTestSubmit(t, ctx, r, "cc", OneItem(TaskSpec{Kind: "controlled"}))
		stopRelease := make(chan struct{})
		x := &runtimeTestExecution{stop: func(context.Context) error { <-stopRelease; return nil }}
		a := runtimeTestAccept(t, ctx, r, e, x)
		require.NoError(t, r.Stop(ctx, "cc.1"))
		before := adoptTestObserve(r)
		require.ErrorIs(t, r.Handoff(ctx, "cc", handoffOK), ErrHandoffBusy, "cancelling node refuses")
		require.Equal(t, before, adoptTestObserve(r), "cancelling refusal thawed unchanged")
		a.report(Result{State: StateCancelled})
		close(stopRelease)
		runtimeTestClose(t, ctx, r)
	}
}

func TestHandoffCommitFailsDetachesNothing(t *testing.T) {
	r, _, _, _, ctx := handoffTestNew(t, nil)
	img := adoptTestImage()
	img.Nodes[4].State, img.Nodes[4].Outcome = StateCompleted, Outcome{State: StateCompleted} // nothing admittable
	require.NoError(t, r.importAdopted(ctx, img))
	before, boom := adoptTestObserve(r), errors.New("commit boom") // failed commit detaches nothing
	require.ErrorIs(t, r.Handoff(ctx, "ar", func(uint64) error { return boom }), boom)
	require.Equal(t, before, adoptTestObserve(r), "failed commit must not change state")
	require.NoError(t, r.Handoff(ctx, "ar", handoffOK), "retry succeeds")
	require.Equal(t, before.feedHead, adoptTestObserve(r).feedHead, "detach appends no feed record")
	runtimeTestClose(t, ctx, r)
}

// TestHandoffRevisionCreditsEveryTouchedRoot: each touch source advances it.
func TestHandoffRevisionCreditsEveryTouchedRoot(t *testing.T) {
	r, err := newRunnerWithClockAndHooks(context.Background(), RunnerConfig{Limits: Limits{MaxConcurrent: 4, MaxDepth: 16, MaxNodes: 128}, Executor: &runtimeTestExecutor{starts: make(chan *runtimeTestAttempt, 1)}, ControlTimeout: time.Second, RecordRetention: 8, CommitHook: func(context.Context, Transition) error { return nil }, CommitTimeout: time.Second}, &runtimeTestClock{armed: make(chan *runtimeTestTimer, 1)}, nil)
	require.NoError(t, err)
	scenarios := []struct {
		name string
		tr   Transition
		want uint64
	}{
		{"event_root_only", Transition{Sequence: 41, Event: Event{Type: EventSubmit, Root: "ar"}}, 41},
		{"changed_only", Transition{Sequence: 42, Changed: []NodeView{{ID: "ar.3", Root: "ar"}}}, 42},
		{"park_only", Transition{Sequence: 43, Park: []ParkRecord{{Root: "ar"}}}, 43},
		{"settled_roots_only", Transition{Sequence: 44, SettledRoots: []Summary{{Root: "ar"}}}, 44},
	}
	for _, tc := range scenarios {
		hf := &runnerHandoff{root: "ar", commit: handoffOK, done: make(chan error, 1)}
		r.handoff, r.rootSequences = hf, map[ID]uint64{}
		r.handoffAdvanceRevision(&runnerPublication{transition: tc.tr})
		require.EqualValues(t, tc.want, hf.revision, tc.name)
		require.EqualValues(t, tc.want, r.rootSequences["ar"], tc.name)
	}
}

// TestHandoffCommitsAtImportedRootSequence: the commit uses the seeded
// AdoptedRoot.RootSequence revision.
func TestHandoffCommitsAtImportedRootSequence(t *testing.T) {
	t.Parallel()
	r, _, _, ctx := runtimeTestCommitNew(t, func(context.Context, Transition) error { return nil }) // rootSequences seeded
	img := adoptTestImage()
	img.Nodes[4].State, img.Nodes[4].Outcome = StateCompleted, Outcome{State: StateCompleted} // nothing admittable
	img.RootSequence = 77
	require.NoError(t, r.importAdopted(ctx, img))
	var got uint64
	require.NoError(t, r.Handoff(ctx, "ar", func(rev uint64) error { got = rev; return nil }))
	require.EqualValues(t, 77, got, "the handoff commits at the seeded root sequence")
	runtimeTestClose(t, ctx, r)
}

func TestHandoffLateTrafficAfterDetach(t *testing.T) {
	r, e, _, c, ctx := handoffTestNew(t, nil)
	runtimeTestSubmit(t, ctx, r, "dz", OneItem(TaskSpec{Kind: "controlled", Timeout: 5 * time.Second})) // arms a deadline timer
	timer := runtimeTestReceive(t, ctx, c.armed)
	a := runtimeTestAccept(t, ctx, r, e, &runtimeTestExecution{})
	a.report(Result{State: StateCompleted})
	runtimeTestRecord(t, ctx, r, RecordSettled, a.launch.ID)
	head := adoptTestObserve(r).feedHead
	require.NoError(t, r.Handoff(ctx, "dz", handoffOK))
	require.Equal(t, head, adoptTestObserve(r).feedHead, "detach appends no feed record")
	// Re-import so the engine ACCEPTS the deadline; the detached guard must drop it.
	arNode := AdoptedNode{ID: "dz.1", Parent: "dz", Ordinal: 1, Spec: runtimeTestTask(), State: StatePending, Token: a.launch.Token, Attempts: 1}
	rootNode := AdoptedNode{ID: "dz", Ordinal: 0, Spec: runtimeTestBatch(ModeParallel, NotifyAll, runtimeTestTask()), State: StatePending}
	img := AdoptedRoot{RootID: "dz", Epoch: 1, DispatchID: "dd", SeqFloor: 10, TokenFloor: a.launch.Token, ProjectionFloor: 2, ParkSeqFloor: 1, DispatchFloor: 2, Nodes: []AdoptedNode{rootNode, arNode}}
	require.NoError(t, r.importAdopted(ctx, img))
	timer.f()
	require.Equal(t, StatePending, runtimeTestView(t, ctx, r, "dz.1").State, "deadline of a detached root is dropped")
	runtimeTestClose(t, ctx, r)
}

// TestHasAdmittableWorkMatchesEngine: per pending-leaf class (public events
// only), HasAdmittableWork must equal the REAL engine's start-on-free oracle.
func TestHasAdmittableWorkMatchesEngine(t *testing.T) {
	t.Parallel()
	started := func(t *testing.T, e *Engine, id ID) uint64 {
		v, _ := e.View(id)
		coreTestApply(t, e, Event{Type: EventStarted, Node: id, Token: v.Token})
		return v.Token
	}
	parked := func(t *testing.T, e *Engine) uint64 { // P→A→Y: answer ready, unit returned
		tok := started(t, e, "r.1")
		for _, typ := range []EventType{EventParkPublished, EventAnswerAccepted, EventParkAcknowledged} {
			coreTestApply(t, e, Event{Type: typ, Node: "r.1", Token: tok, Seq: 1})
		}
		return tok
	}
	latch := func(t *testing.T, e *Engine, tok uint64) { // C: the resume latch
		coreTestApply(t, e, Event{Type: EventAnswerConsumed, Node: "r.1", Token: tok, Seq: 1})
	}
	starts := func(tr Transition, leaf ID) bool {
		return slices.ContainsFunc(tr.Commands, func(c Command) bool { return c.Type == CommandStartLeaf && c.Node == leaf })
	}
	classes := []struct {
		name  string
		admt  bool
		leaf  ID
		build func(t *testing.T, e *Engine) func() Transition
	}{
		{"fresh_pending", true, "r.2", func(t *testing.T, e *Engine) func() Transition { // r.1 admitted; r.2 queued
			coreTestSubmit(t, e, "r", coreTestBatch(ModeParallel, 0, coreTestTask(""), coreTestTask("")))
			return func() Transition { return coreTestFinish(t, e, "r.1", StateCompleted) }
		}},
		{"capacity_blocked_fresh", true, "r.1", func(t *testing.T, e *Engine) func() Transition { // root h holds the only slot
			coreTestSubmit(t, e, "h", coreTestBatch(ModeParallel, 0, coreTestTask("")))
			coreTestSubmit(t, e, "r", coreTestBatch(ModeParallel, 0, coreTestTask("")))
			return func() Transition { return coreTestFinish(t, e, "h.1", StateCompleted) }
		}},
		{"parked_waiting", false, "r.1", func(t *testing.T, e *Engine) func() Transition { // W: open question
			coreTestSubmit(t, e, "r", coreTestBatch(ModeParallel, 0, coreTestTask("")))
			tok := started(t, e, "r.1")
			coreTestApply(t, e, Event{Type: EventParkPublished, Node: "r.1", Token: tok, Seq: 1})
			return func() Transition { return coreTestFinish(t, e, "r.1", StateCompleted) } // stale completion retires it
		}},
		{"answered_not_consumed", false, "r.1", func(t *testing.T, e *Engine) func() Transition { // A without C: dormant
			coreTestSubmit(t, e, "r", coreTestBatch(ModeParallel, 0, coreTestTask("")))
			tok := started(t, e, "r.1")
			coreTestApply(t, e, Event{Type: EventParkPublished, Node: "r.1", Token: tok, Seq: 1})
			coreTestApply(t, e, Event{Type: EventAnswerAccepted, Node: "r.1", Token: tok, Seq: 1})
			return func() Transition { return coreTestFinish(t, e, "r.1", StateCompleted) }
		}},
		{"consumed_awaiting_capacity", true, "r.1", func(t *testing.T, e *Engine) func() Transition { // h takes the freed slot BEFORE C latches
			coreTestSubmit(t, e, "r", coreTestBatch(ModeParallel, 0, coreTestTask("")))
			tok := parked(t, e)
			coreTestSubmit(t, e, "h", coreTestBatch(ModeParallel, 0, coreTestTask("")))
			latch(t, e, tok)
			return func() Transition { return coreTestFinish(t, e, "h.1", StateCompleted) }
		}},
		{"resumed_continuation", false, "r.1", func(t *testing.T, e *Engine) func() Transition { // R re-armed under the new admission
			coreTestSubmit(t, e, "r", coreTestBatch(ModeParallel, 0, coreTestTask("")))
			tok := parked(t, e)
			coreTestSubmit(t, e, "h", coreTestBatch(ModeParallel, 0, coreTestTask("")))
			latch(t, e, tok)
			coreTestFinish(t, e, "h.1", StateCompleted) // the resume admits r.1
			started(t, e, "r.1")
			return func() Transition { return coreTestApply(t, e, Event{Type: EventCapacityAvailable}) }
		}},
	}
	for _, tc := range classes {
		e, _ := NewEngine(Limits{MaxConcurrent: 1, MaxDepth: 8, MaxNodes: 16})
		release := tc.build(t, e)
		require.Equal(t, tc.admt, e.HasAdmittableWork("r"), tc.name+": predicate must match the real engine")
		require.Equal(t, tc.admt, starts(release(), tc.leaf), tc.name+": the engine starts the leaf iff the predicate holds")
	}
}

// TestHandoffCloseDuringInvariantStartReturns: Close during the commit
// window returns on the dispatchStart invariant path too (success: portable/).
func TestHandoffCloseDuringInvariantStartReturns(t *testing.T) {
	r, e, _, _, ctx := handoffTestNew(t, nil)
	runtimeTestSubmit(t, ctx, r, "iv", runtimeTestBatch(ModeSequential, NotifyAll, runtimeTestTask(), runtimeTestTask()))
	a := runtimeTestAccept(t, ctx, r, e, &runtimeTestExecution{})
	var hf *runnerHandoff
	r.onLoop(t, ctx, func() { // Plant the invariant: commit dispatched, Close deferred.
		hf = &runnerHandoff{root: "iv", done: make(chan error, 1)}
		r.handoff, r.closingPending = hf, true
	})
	a.report(Result{State: StateCompleted}) // iv.1 settles → iv.2 admits → invariant branch.
	select {
	case err := <-hf.done:
		require.ErrorIs(t, err, ErrHandoffBusy, "the invariant start thawed the handoff")
	case <-time.After(2 * time.Second):
		t.Fatal("the invariant branch never resolved the handoff")
	}
	var closing bool
	r.onLoop(t, ctx, func() { closing = r.closing })
	require.True(t, closing, "the deferred Close was applied after the invariant resolution")
	r.onLoop(t, ctx, func() { // Repair the aborted iv.2 dispatch if closing left it live.
		if v, ok := r.engine.View("iv.2"); ok && !v.State.Terminal() {
			r.apply(Event{Type: EventStartRejected, Node: "iv.2", Token: v.Token, Reason: RejectCancelled, Code: CodeStartFailed})
		}
	})
	runtimeTestClose(t, ctx, r)
}
