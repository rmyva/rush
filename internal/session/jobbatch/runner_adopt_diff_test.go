package jobbatch

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/session/jobbatch/park"
	"github.com/stretchr/testify/require"
)

// exportAdopted is test-only: it reads the live Engine and Runner the way a
// store reader would hold them, rather than hand-building the expected state.
// It must only be called at a resting checkpoint (no executor in flight). The
// projection sequence is the engine transition sequence, never the feed cursor
// (one transition may append several feed records).
func exportAdopted(t *testing.T, r *Runner) AdoptedRoot {
	t.Helper()
	var image AdoptedRoot
	r.onLoop(t, runtimeTestContext(t), func() { image = exportAdoptedOnLoop(r) })
	return image
}

// onLoop runs fn on the owner loop and returns when it finished, so Runner
// internals are read without racing the loop.
func (r *Runner) onLoop(t *testing.T, ctx context.Context, fn func()) {
	t.Helper()
	require.NoError(t, r.request(ctx, &runnerRequest{op: runnerRequestProbe, probe: fn}).err)
}

// identityOf returns the physical identity the live attempt of token carries.
func (r *Runner) identityOf(t *testing.T, ctx context.Context, token uint64) runnerIdentity {
	t.Helper()
	var id runnerIdentity
	r.onLoop(t, ctx, func() {
		a := r.attempts[token]
		id = runnerIdentity{epoch: a.epoch, dispatchID: a.dispatchID, node: a.launch.ID}
	})
	return id
}

func exportAdoptedOnLoop(r *Runner) AdoptedRoot {
	rootID := r.engine.roots[0].view.ID
	image := AdoptedRoot{RootID: rootID, Epoch: 4, DispatchID: "source-export", SeqFloor: r.engine.sequence, TokenFloor: r.engine.token, ProjectionFloor: r.engine.sequence, DispatchFloor: r.nextDispatchID}
	nodes := make([]ID, 0, len(r.engine.nodes))
	for id := range r.engine.nodes {
		nodes = append(nodes, id)
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i] < nodes[j] })
	for _, id := range nodes {
		node := r.engine.nodes[id]
		spec := Spec{}
		if node.task != nil {
			task := *node.task
			spec.Task = &task
		} else {
			batch := BatchSpec{Mode: node.view.Mode, OnFail: node.view.OnFail, Notify: node.view.Notify, MaxParallel: node.view.MaxParallel}
			spec.Batch = &batch
		}
		adopted := AdoptedNode{ID: node.view.ID, Parent: node.view.Parent, Ordinal: node.view.Ordinal, Spec: spec, State: node.view.State, Cause: node.view.Cause, Outcome: node.view.Outcome, Token: node.view.Token, Attempts: node.view.Attempts, Control: node.view.Control, ControlError: node.view.ControlError, ControlPending: node.view.ControlPending, ResumePending: node.parkResume}
		if node.park != nil {
			saved := park.ImageOf(*node.park, string(rootID), string(node.view.ID))
			saved.Cursor = 1
			adopted.Park = &park.SavedImage{Version: park.AdoptImageVersion, Image: saved, Cursor: 1, Steps: 1, Epoch: image.Epoch, ClaimHostID: "source-host", DispatchID: fmt.Sprintf("source-%s", node.view.ID), ProjectionSeq: r.engine.sequence}
			if saved.Seq > image.ParkSeqFloor {
				image.ParkSeqFloor = saved.Seq
			}
		}
		image.Nodes = append(image.Nodes, adopted)
	}
	return image
}

// adoptHookRec is what the durable commit hook saw for one transition.
type adoptHookRec struct {
	Seq      uint64
	Event    EventType
	Node     ID
	Changed  []ID
	Notices  []ID
	Commands []string
}

type adoptHookLog struct {
	mu   sync.Mutex
	recs []adoptHookRec
}

func (l *adoptHookLog) commit(_ context.Context, tr Transition) error {
	rec := adoptHookRec{Seq: tr.Sequence, Event: tr.Event.Type, Node: tr.Event.Node}
	for _, v := range tr.Changed {
		rec.Changed = append(rec.Changed, v.ID)
	}
	for _, n := range tr.Notices {
		rec.Notices = append(rec.Notices, n.Node)
	}
	for _, c := range tr.Commands {
		rec.Commands = append(rec.Commands, fmt.Sprintf("%s:%s:%d", c.Type, c.Node, c.Token))
	}
	l.mu.Lock()
	l.recs = append(l.recs, rec)
	l.mu.Unlock()
	return nil
}

func (l *adoptHookLog) take() []adoptHookRec {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]adoptHookRec(nil), l.recs...)
}

func (l *adoptHookLog) reset() {
	l.mu.Lock()
	l.recs = nil
	l.mu.Unlock()
}

// adoptSide is one Runner under comparison, with its commit-hook log and the
// messages its owner loop has processed.
type adoptSide struct {
	r     *Runner
	exec  *runtimeTestExecutor
	ctx   context.Context
	log   *adoptHookLog
	msgs  chan runnerMessage
	floor uint64 // feed head at the checkpoint
}

func adoptSideNew(t *testing.T) *adoptSide {
	t.Helper()
	s := &adoptSide{log: &adoptHookLog{}, msgs: make(chan runnerMessage, 64), exec: &runtimeTestExecutor{starts: make(chan *runtimeTestAttempt, 32)}, ctx: runtimeTestContext(t)}
	clock := &runtimeTestClock{armed: make(chan *runtimeTestTimer, 128)}
	hooks := &runnerRequestHooks{afterMessage: func(m runnerMessage) {
		select {
		case s.msgs <- m:
		default:
		}
	}}
	r, err := newRunnerWithClockAndHooks(context.Background(), RunnerConfig{
		Limits: Limits{MaxConcurrent: 2, MaxDepth: 16, MaxNodes: 128}, Executor: s.exec, ControlTimeout: 50 * time.Second,
		RecordRetention: 128, CommitHook: s.log.commit, CommitTimeout: time.Second,
	}, clock, hooks)
	require.NoError(t, err)
	s.r = r
	return s
}

func (s *adoptSide) head() uint64 {
	s.r.mu.Lock()
	defer s.r.mu.Unlock()
	return s.r.feed.head
}

// waitMessage waits until the owner loop has processed a message matching kind and identity.
func (s *adoptSide) waitMessage(t *testing.T, kind runnerMessageKind, id runnerIdentity) {
	t.Helper()
	for {
		m := runtimeTestReceive(t, s.ctx, s.msgs)
		if m.kind == kind && m.identity == id {
			return
		}
	}
}

func (s *adoptSide) start(t *testing.T) *runtimeTestAttempt {
	t.Helper()
	return runtimeTestReceive(t, s.ctx, s.exec.starts)
}

func (s *adoptSide) accept(t *testing.T, a *runtimeTestAttempt) {
	t.Helper()
	a.decision <- runtimeTestDecision{execution: &runtimeTestExecution{}}
	runtimeTestRecordToken(t, s.ctx, s.r, RecordStarted, a.launch.ID, a.launch.Token)
}

func (s *adoptSide) settle(t *testing.T, a *runtimeTestAttempt, state State) {
	t.Helper()
	a.report(Result{State: state})
	runtimeTestRecordToken(t, s.ctx, s.r, RecordSettled, a.launch.ID, a.launch.Token)
}

// adoptDiffMixed leaves a resting checkpoint: dr.1 failed, dr.2 asked and
// answered (parked, unconsumed), dr.3 completed, dr.4 refused for capacity.
// dr.4 is admitted after the last settlement, so its refusal keeps the group
// blocked (a later settlement would release it at once).
func adoptDiffMixed(t *testing.T, s *adoptSide) *Batch {
	t.Helper()
	b := runtimeTestSubmit(t, s.ctx, s.r, "dr", runtimeTestBatch(ModeParallel, NotifyEach, runtimeTestTask(), runtimeTestTask(), runtimeTestTask(), runtimeTestTask()))
	first := map[ID]*runtimeTestAttempt{}
	for range 2 {
		a := s.start(t)
		first[a.launch.ID] = a
	}
	l1, l2 := first["dr.1"], first["dr.2"]
	require.NotNil(t, l1)
	require.NotNil(t, l2)
	s.accept(t, l1)
	s.accept(t, l2)
	s.settle(t, l1, StateFailed)
	l3 := s.start(t)
	require.Equal(t, ID("dr.3"), l3.launch.ID)
	s.accept(t, l3)
	s.settle(t, l3, StateCompleted)
	l4 := s.start(t)
	require.Equal(t, ID("dr.4"), l4.launch.ID)
	token := l2.launch.Token
	require.NoError(t, s.r.parkEvent(s.ctx, Event{Type: EventParkPublished, Node: "dr.2", Token: token, Seq: 1}))
	require.NoError(t, s.r.parkEvent(s.ctx, Event{Type: EventAnswerAccepted, Node: "dr.2", Token: token, Seq: 1}))
	l2.report(Result{State: StateCompleted}) // a stale completion retires the suspended driver
	s.waitMessage(t, runnerCompletion, s.r.identityOf(t, s.ctx, token))
	require.NoError(t, s.r.parkEvent(s.ctx, Event{Type: EventParkAcknowledged, Node: "dr.2", Token: token, Seq: 1}))
	l4.decision <- runtimeTestDecision{err: ErrCapacity}
	waitRecordAfter(t, s.ctx, s.r, RecordStartRejected, "dr.4", 1)
	return b
}

// adoptDiffSequential leaves sq.1 completed and sq.2, sq.3 pending (sq.2 was
// refused for capacity) in a stop-on-failure sequential batch.
func adoptDiffSequential(t *testing.T, s *adoptSide) *Batch {
	t.Helper()
	b := runtimeTestSubmit(t, s.ctx, s.r, "sq", runtimeTestBatch(ModeSequential, NotifyAll, runtimeTestTask(), runtimeTestTask(), runtimeTestTask()))
	a1 := s.start(t)
	require.Equal(t, ID("sq.1"), a1.launch.ID)
	s.accept(t, a1)
	s.settle(t, a1, StateCompleted)
	a2 := s.start(t)
	require.Equal(t, ID("sq.2"), a2.launch.ID)
	a2.decision <- runtimeTestDecision{err: ErrCapacity}
	waitRecordAfter(t, s.ctx, s.r, RecordStartRejected, "sq.2", 1)
	return b
}

// adoptDiffClone exports the source at its checkpoint and imports the image
// into a fresh Runner; the source keeps running and is not closed first.
func adoptDiffClone(t *testing.T, src *adoptSide) (*adoptSide, []ID) {
	t.Helper()
	image := exportAdopted(t, src.r)
	for _, rec := range src.log.take() {
		for _, id := range rec.Notices {
			for i := range image.Nodes {
				if image.Nodes[i].ID == id {
					image.Nodes[i].Announced = true
				}
			}
		}
	}
	dst := adoptSideNew(t)
	require.NoError(t, dst.r.importAdopted(dst.ctx, image))
	// PORT-F: these differentials resume the imported root, so its gate opens here.
	require.NoError(t, dst.r.EnableAdoptedDispatch(dst.ctx, image.RootID))
	src.floor, dst.floor = src.head(), dst.head()
	src.log.reset()
	ids := make([]ID, 0, len(image.Nodes))
	for _, n := range image.Nodes {
		ids = append(ids, n.ID)
	}
	return dst, ids
}

func adoptDiffRecords(t *testing.T, s *adoptSide) []Record {
	t.Helper()
	if s.head() == 0 {
		return nil // Events would wait for the first record of an empty feed
	}
	var out []Record
	for _, rec := range runtimeTestPage(t, s.ctx, s.r).Records {
		if rec.Cursor > s.floor {
			rec.Cursor = 0 // the receiver's cursors restart; history is not imported
			out = append(out, rec)
		}
	}
	return out
}

// adoptDiffCompare asserts every observable of the two Runners is equal.
func adoptDiffCompare(t *testing.T, step string, src, dst *adoptSide, root ID, ids []ID) {
	t.Helper()
	// The snapshot sequence of the checkpoint is the last transition that touched
	// the root, which is history the image does not carry; it must agree from the
	// first shared transition on.
	atCheckpoint := step == "checkpoint"
	for _, id := range ids {
		require.Equal(t, runtimeTestView(t, src.ctx, src.r, id), runtimeTestView(t, dst.ctx, dst.r, id), "%s: view of %s", step, id)
	}
	ss, err := src.r.Snapshot(src.ctx, root)
	require.NoError(t, err)
	ds, err := dst.r.Snapshot(dst.ctx, root)
	require.NoError(t, err)
	if atCheckpoint {
		ss.Sequence, ds.Sequence = 0, 0
	}
	require.Equal(t, ss, ds, "%s: snapshot", step)
	require.Equal(t, src.log.take(), dst.log.take(), "%s: commit-hook transitions", step)
	require.Equal(t, adoptDiffRecords(t, src), adoptDiffRecords(t, dst), "%s: feed records", step)
}

// adoptDiffBothStart receives the next launch on both sides, requires the same
// node and logical token, and accepts both.
func adoptDiffBothStart(t *testing.T, src, dst *adoptSide, want ID) (*runtimeTestAttempt, *runtimeTestAttempt) {
	t.Helper()
	a, b := src.start(t), dst.start(t)
	require.Equal(t, want, a.launch.ID)
	require.Equal(t, a.launch.ID, b.launch.ID)
	require.Equal(t, a.launch.Token, b.launch.Token, "the next logical token is above the same floor")
	src.accept(t, a)
	dst.accept(t, b)
	return a, b
}

func TestAdoptDifferentialMixedCheckpoint(t *testing.T) {
	t.Parallel()
	src := adoptSideNew(t)
	srcBatch := adoptDiffMixed(t, src)
	require.Equal(t, StateRunning, runtimeTestView(t, src.ctx, src.r, "dr.2").State)
	require.Equal(t, StatePending, runtimeTestView(t, src.ctx, src.r, "dr.4").State)
	dst, ids := adoptDiffClone(t, src)
	adoptDiffCompare(t, "checkpoint", src, dst, "dr", ids)

	require.NoError(t, src.r.CapacityAvailable(src.ctx, ""))
	require.NoError(t, dst.r.CapacityAvailable(dst.ctx, ""))
	a4s, a4d := adoptDiffBothStart(t, src, dst, "dr.4")
	adoptDiffCompare(t, "dr.4 started", src, dst, "dr", ids)
	src.settle(t, a4s, StateCompleted)
	dst.settle(t, a4d, StateCompleted)
	adoptDiffCompare(t, "dr.4 settled", src, dst, "dr", ids)

	token := runtimeTestView(t, src.ctx, src.r, "dr.2").Token
	for _, s := range []*adoptSide{src, dst} {
		require.NoError(t, s.r.parkEvent(s.ctx, Event{Type: EventAnswerConsumed, Node: "dr.2", Token: token, Seq: 1}))
	}
	a2s, a2d := adoptDiffBothStart(t, src, dst, "dr.2")
	adoptDiffCompare(t, "dr.2 continued", src, dst, "dr", ids)
	src.settle(t, a2s, StateCompleted)
	dst.settle(t, a2d, StateCompleted)
	sumSrc, sumDst := runtimeTestWait(t, src.ctx, srcBatch), runtimeTestWait(t, dst.ctx, dst.r.batches["dr"])
	require.Equal(t, sumSrc, sumDst)
	require.Equal(t, StateFailed, sumDst.State, "the failed sibling decides the root")
	adoptDiffCompare(t, "root settled", src, dst, "dr", ids)
	runtimeTestClose(t, src.ctx, src.r)
	runtimeTestClose(t, dst.ctx, dst.r)
}

func TestAdoptDifferentialSequentialStopOnFailure(t *testing.T) {
	t.Parallel()
	src := adoptSideNew(t)
	srcBatch := adoptDiffSequential(t, src)
	dst, ids := adoptDiffClone(t, src)
	adoptDiffCompare(t, "checkpoint", src, dst, "sq", ids)

	require.NoError(t, src.r.CapacityAvailable(src.ctx, ""))
	require.NoError(t, dst.r.CapacityAvailable(dst.ctx, ""))
	a2s, a2d := adoptDiffBothStart(t, src, dst, "sq.2")
	adoptDiffCompare(t, "sq.2 started", src, dst, "sq", ids)
	src.settle(t, a2s, StateFailed)
	dst.settle(t, a2d, StateFailed)
	sumSrc, sumDst := runtimeTestWait(t, src.ctx, srcBatch), runtimeTestWait(t, dst.ctx, dst.r.batches["sq"])
	require.Equal(t, sumSrc, sumDst)
	require.Equal(t, StateFailed, sumDst.State)
	require.Equal(t, StateSkipped, runtimeTestView(t, dst.ctx, dst.r, "sq.3").State, "stop-on-failure reaches the imported pending sibling")
	adoptDiffCompare(t, "root settled", src, dst, "sq", ids)
	runtimeTestClose(t, src.ctx, src.r)
	runtimeTestClose(t, dst.ctx, dst.r)
}

// adoptStaleVariants are the identities a callback must NOT be accepted with.
func adoptStaleVariants(good runnerIdentity) map[string]runnerIdentity {
	return map[string]runnerIdentity{
		"wrong epoch":    {epoch: good.epoch + 1, dispatchID: good.dispatchID, node: good.node},
		"wrong dispatch": {epoch: good.epoch, dispatchID: good.dispatchID + 1, node: good.node},
		"wrong node":     {epoch: good.epoch, dispatchID: good.dispatchID, node: "ar.3"},
	}
}

// adoptLiveLeaf imports the standard image, launches ar.4 and returns its
// attempt plus the identity the real callbacks carry.
func adoptLiveLeaf(t *testing.T, s *adoptSide, img AdoptedRoot) (*runtimeTestAttempt, runnerIdentity) {
	t.Helper()
	require.NoError(t, s.r.importAdopted(s.ctx, img))
	require.NoError(t, s.r.CapacityAvailable(s.ctx, ""))
	a := s.start(t)
	require.Equal(t, ID("ar.4"), a.launch.ID)
	s.accept(t, a)
	return a, s.r.identityOf(t, s.ctx, a.launch.Token)
}

// adoptInjectStale sends every stale variant of every callback kind through the
// real intake and asserts nothing observable changed.
func adoptInjectStale(t *testing.T, s *adoptSide, a *runtimeTestAttempt, good runnerIdentity) {
	t.Helper()
	headBefore, hooksBefore := s.head(), len(s.log.take())
	for name, id := range adoptStaleVariants(good) {
		for _, kind := range []runnerMessageKind{runnerCompletion, runnerStartReturned, runnerDeadline} {
			s.r.enqueue(runnerMessage{kind: kind, token: a.launch.Token, identity: id, result: Result{State: StateCompleted}})
			s.waitMessage(t, kind, id)
			require.Equal(t, StateRunning, runtimeTestView(t, s.ctx, s.r, a.launch.ID).State, "%s kind %v changed the state", name, kind)
		}
	}
	require.Equal(t, headBefore, s.head(), "a stale callback appended a feed record")
	require.Equal(t, hooksBefore, len(s.log.take()), "a stale callback reached the commit hook")
}

func TestAdoptStaleCallbacksThroughIntake(t *testing.T) {
	t.Parallel()
	s := adoptSideNew(t)
	img := adoptTestImage()
	a, good := adoptLiveLeaf(t, s, img)
	require.Equal(t, img.Epoch, good.epoch, "the attempt carries the adopted epoch")
	adoptInjectStale(t, s, a, good)
	hooksBefore := len(s.log.take())
	s.settle(t, a, StateCompleted) // the correct identity is applied
	require.Equal(t, StateCompleted, runtimeTestView(t, s.ctx, s.r, a.launch.ID).State)
	require.Greater(t, len(s.log.take()), hooksBefore)
	runtimeTestClose(t, s.ctx, s.r)
}

func TestAdoptTwoHostsRejectEachOthersIdentity(t *testing.T) {
	t.Parallel()
	img3 := adoptTestImage()
	img1 := adoptTestImage()
	img1.Epoch, img1.DispatchID = 1, "d1"
	img1.Nodes[3].Park.Epoch, img1.Nodes[3].Park.DispatchID = 1, "d1p"
	s1, s3 := adoptSideNew(t), adoptSideNew(t)
	a1, id1 := adoptLiveLeaf(t, s1, img1)
	a3, id3 := adoptLiveLeaf(t, s3, img3)
	require.Equal(t, a1.launch.Token, a3.launch.Token, "equal logical tokens on both hosts")
	require.Equal(t, id1.dispatchID, id3.dispatchID, "equal numeric dispatch ids on both hosts")
	require.NotEqual(t, id1.epoch, id3.epoch)
	// Host 1's real identity, delivered to host 3 for the same token, changes nothing.
	headBefore, hooksBefore := s3.head(), len(s3.log.take())
	for _, kind := range []runnerMessageKind{runnerCompletion, runnerDeadline} {
		s3.r.enqueue(runnerMessage{kind: kind, token: a3.launch.Token, identity: id1, result: Result{State: StateCompleted}})
		s3.waitMessage(t, kind, id1)
	}
	require.Equal(t, StateRunning, runtimeTestView(t, s3.ctx, s3.r, "ar.4").State)
	require.Equal(t, headBefore, s3.head())
	require.Equal(t, hooksBefore, len(s3.log.take()))
	s1.settle(t, a1, StateCompleted)
	s3.settle(t, a3, StateCompleted)
	runtimeTestClose(t, s1.ctx, s1.r)
	runtimeTestClose(t, s3.ctx, s3.r)
}

func TestAdoptFirstTransitionIsAboveEveryFloor(t *testing.T) {
	t.Parallel()
	s := adoptSideNew(t)
	img := adoptTestImage() // SeqFloor 40, ProjectionFloor 9, park projection 65, TokenFloor 50
	require.NoError(t, s.r.importAdopted(s.ctx, img))
	require.Empty(t, s.log.take(), "import reached the commit hook")
	require.NoError(t, s.r.CapacityAvailable(s.ctx, ""))
	recs := s.log.take()
	require.Len(t, recs, 1)
	require.Equal(t, EventCapacityAvailable, recs[0].Event)
	require.Equal(t, uint64(66), recs[0].Seq, "the first new transition is exactly one above the highest imported floor")
	a := s.start(t)
	require.Equal(t, img.TokenFloor+1, a.launch.Token, "the first new token is exactly one above the token floor")
	s.accept(t, a)
	s.settle(t, a, StateCompleted)
	runtimeTestClose(t, s.ctx, s.r)
}

func TestAdoptTerminalReceiptNeverSeedsFloors(t *testing.T) {
	t.Parallel()
	s := adoptSideNew(t)
	img := adoptTestImage()
	stale := *img.Nodes[3].Park
	stale.Image.Charged, stale.Image.Quiesced, stale.ProjectionSeq = true, false, math.MaxUint64
	img.Nodes[1].Park = &stale // ar.1 is terminal: its stale receipt is history
	require.NoError(t, s.r.importAdopted(s.ctx, img))
	require.NoError(t, s.r.CapacityAvailable(s.ctx, ""))
	recs := s.log.take()
	require.Len(t, recs, 1)
	require.Equal(t, uint64(66), recs[0].Seq, "a terminal receipt must not move the floors")
	a := s.start(t)
	s.accept(t, a)
	s.settle(t, a, StateCompleted)
	runtimeTestClose(t, s.ctx, s.r)
}

// TestAdoptEachFloorSeedsTheSequence: whichever floor is the highest decides the
// first new sequence (one above it), so each floor needs its own proof.
func TestAdoptEachFloorSeedsTheSequence(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		mutate func(*AdoptedRoot)
	}{
		{"engine sequence floor", func(a *AdoptedRoot) { a.SeqFloor = 300 }},
		{"projection floor without parked leaf", func(a *AdoptedRoot) {
			a.ProjectionFloor = 300
			a.Nodes[3].State, a.Nodes[3].Park = StateCompleted, nil
			a.Nodes[3].Outcome = Outcome{State: StateCompleted}
		}},
		{"park projection", func(a *AdoptedRoot) { a.Nodes[3].Park.ProjectionSeq = 300 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := adoptSideNew(t)
			img := adoptTestImage()
			tc.mutate(&img)
			require.NoError(t, s.r.importAdopted(s.ctx, img))
			require.NoError(t, s.r.CapacityAvailable(s.ctx, ""))
			recs := s.log.take()
			require.Len(t, recs, 1)
			require.Equal(t, uint64(301), recs[0].Seq)
			a := s.start(t)
			s.accept(t, a)
			s.settle(t, a, StateCompleted)
			runtimeTestClose(t, s.ctx, s.r)
		})
	}
}

// ---------------------------------------------------------------------------
// PORT-C3 white-box tests: the EXPORTED ImportAdopted path. Black-box
// counterparts live in internal/session/batch/portable/adopt_test.go.
// ---------------------------------------------------------------------------

// observeAdopt reads the Runner fingerprint ON the owner loop, so no field
// races the loop (adoptTestObserve itself is lock-free).
func observeAdopt(t *testing.T, r *Runner) adoptTestFingerprint {
	t.Helper()
	var f adoptTestFingerprint
	r.onLoop(t, runtimeTestContext(t), func() { f = adoptTestObserve(r) })
	return f
}

// adoptFloorsSnapshot copies the per-root PORT-C3 adoption maps on the loop.
func adoptFloorsSnapshot(t *testing.T, r *Runner) (epochs, floors map[ID]uint64, nextDispatch uint64, seqs map[ID]uint64) {
	t.Helper()
	r.onLoop(t, runtimeTestContext(t), func() {
		epochs = make(map[ID]uint64, len(r.adoptEpochs))
		for id, e := range r.adoptEpochs {
			epochs[id] = e
		}
		floors = make(map[ID]uint64, len(r.adoptDispatchFloors))
		for id, f := range r.adoptDispatchFloors {
			floors[id] = f
		}
		seqs = make(map[ID]uint64, len(r.rootSequences))
		for id, s := range r.rootSequences {
			seqs[id] = s
		}
		nextDispatch = r.nextDispatchID
	})
	return epochs, floors, nextDispatch, seqs
}

// TestImportAdoptedRefusalsLeaveRunnerUnchanged: every PORT-C3 refusal of the
// exported entry leaves the Runner byte-for-byte what it was and appends no
// commit-hook call.
func TestImportAdoptedRefusalsLeaveRunnerUnchanged(t *testing.T) {
	t.Parallel()

	t.Run("root_present", func(t *testing.T) {
		t.Parallel()
		s := adoptSideNew(t)
		img := adoptTestImage()
		_, err := s.r.ImportAdopted(s.ctx, &img)
		require.NoError(t, err)
		before := observeAdopt(t, s.r)
		_, err = s.r.ImportAdopted(s.ctx, &img)
		require.ErrorIs(t, err, ErrAdoptPresent)
		require.Equal(t, before, observeAdopt(t, s.r), "present-refusal changed the Runner")
		require.Empty(t, s.log.take(), "present-refusal reached the commit hook")
		require.Zero(t, s.head(), "present-refusal appended a feed record")
		runtimeTestClose(t, s.ctx, s.r)
	})

	t.Run("handed_off_tombstone", func(t *testing.T) {
		t.Parallel()
		s := adoptSideNew(t)
		img := adoptTestImage()
		img.RootSequence = 5
		_, err := s.r.ImportAdopted(s.ctx, &img)
		require.NoError(t, err)
		revisions := []uint64{}
		// Quiesce the admittable leaf so the handoff detaches: ar.4 runs and
		// completes; the answered-unconsumed ar.3 stays dormant, not admittable.
		require.NoError(t, s.r.CapacityAvailable(s.ctx, ""))
		a4 := s.start(t)
		require.Equal(t, ID("ar.4"), a4.launch.ID)
		s.accept(t, a4)
		s.settle(t, a4, StateCompleted)
		// The handoff commits at the root's LAST COMMITTED revision, which the
		// settled leaf advanced past the imported RootSequence.
		var wantRev uint64
		s.r.onLoop(t, s.ctx, func() { wantRev = s.r.rootSequences["ar"] })
		require.Greater(t, wantRev, uint64(5), "settling advanced the committed revision")
		require.NoError(t, s.r.Handoff(s.ctx, "ar", func(rev uint64) error { revisions = append(revisions, rev); return nil }))
		require.Equal(t, []uint64{wantRev}, revisions, "handoff commits at the last committed revision")
		before := observeAdopt(t, s.r)
		_, err = s.r.ImportAdopted(s.ctx, &img)
		require.ErrorIs(t, err, ErrAdoptHandedOff, "a process never resumes a root it handed off")
		require.Equal(t, before, observeAdopt(t, s.r), "handed-off refusal changed the Runner (tombstone must stay)")
		runtimeTestClose(t, s.ctx, s.r)
	})

	t.Run("closed", func(t *testing.T) {
		t.Parallel()
		s := adoptSideNew(t)
		img := adoptTestImage()
		_, err := s.r.ImportAdopted(s.ctx, &img)
		require.NoError(t, err)
		runtimeTestClose(t, s.ctx, s.r)
		hooksAtClose := len(s.log.take()) // Close's own host_closing commit
		_, err = s.r.ImportAdopted(s.ctx, &img)
		require.ErrorIs(t, err, ErrClosed)
		require.ErrorIs(t, s.r.AdoptReady(s.ctx), ErrClosed)
		require.Len(t, s.log.take(), hooksAtClose, "closed-refusal reached the commit hook")
	})

	t.Run("faulted", func(t *testing.T) {
		t.Parallel()
		r, _, _, actx := runtimeTestCommitNew(t, func(context.Context, Transition) error { return errors.New("hook boom") })
		// The failing hook faults the Runner ON the submit's commit; Submit
		// surfaces the same failure, so its error is expected here.
		_, _ = r.Submit(actx, SubmitRequest{Root: "live", Spec: OneItem(TaskSpec{Kind: "controlled"})})
		select {
		case <-r.Faulted():
		case <-time.After(5 * time.Second):
			t.Fatal("runner never faulted")
		}
		img := adoptTestImage()
		_, err := r.ImportAdopted(actx, &img)
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrAdoptPresent, "the fault refusal is not a presence refusal")
	})
}

// TestImportAdoptedReturnsTheServedBatch: the exported entry returns the
// Runner's OWN Batch handle (r.batches[root]), the import dispatches nothing,
// appends no feed record and reaches no commit hook.
func TestImportAdoptedReturnsTheServedBatch(t *testing.T) {
	t.Parallel()
	s := adoptSideNew(t)
	img := adoptTestImage()
	b, err := s.r.ImportAdopted(s.ctx, &img)
	require.NoError(t, err)
	require.NotNil(t, b)
	var served *Batch
	s.r.onLoop(t, s.ctx, func() { served = s.r.batches["ar"] })
	require.Same(t, served, b, "ImportAdopted must return the Runner's own handle, never a fresh one")
	require.Empty(t, s.log.take(), "import reached the commit hook")
	require.Zero(t, s.head(), "import appended a feed record")
	// The handle is live: the imported root dispatches through it and the
	// presence refusal of a second import names the same root.
	_, err = s.r.ImportAdopted(s.ctx, &img)
	require.ErrorIs(t, err, ErrAdoptPresent)
	require.NoError(t, s.r.CapacityAvailable(s.ctx, ""))
	a := s.start(t)
	require.Equal(t, ID("ar.4"), a.launch.ID)
	s.accept(t, a)
	s.settle(t, a, StateCompleted)
	runtimeTestClose(t, s.ctx, s.r)
}

// TestImportAdoptedPerRootFloorsStayPut: importing (or refusing) a second
// root never moves the first root's per-root epoch/dispatch floors, and a
// refused import leaves the per-root maps exactly as the first import wrote
// them.
func TestImportAdoptedPerRootFloorsStayPut(t *testing.T) {
	t.Parallel()
	s := adoptSideNew(t)
	img := adoptTestImage() // root "ar": epoch 3, dispatch floor 9
	img.RootSequence = 11
	_, err := s.r.ImportAdopted(s.ctx, &img)
	require.NoError(t, err)
	epochs, floors, nextDispatch, seqs := adoptFloorsSnapshot(t, s.r)
	require.Equal(t, map[ID]uint64{"ar": 3}, epochs)
	require.Equal(t, map[ID]uint64{"ar": 9}, floors)
	require.Equal(t, uint64(9), nextDispatch)
	require.Equal(t, map[ID]uint64{"ar": 11}, seqs, "RootSequence seeds the per-root revision map")

	second := adoptTestImage()
	second.RootID = "br"
	second.Epoch, second.DispatchFloor = 7, 77
	_, err = s.r.ImportAdopted(s.ctx, &second)
	require.ErrorIs(t, err, ErrAdoptNonEmpty, "a fresh Runner takes one root at a time")
	e2, f2, nd2, sq2 := adoptFloorsSnapshot(t, s.r)
	require.Equal(t, epochs, e2, "the refused second root moved the epoch map")
	require.Equal(t, floors, f2, "the refused second root moved the dispatch-floor map")
	require.Equal(t, nextDispatch, nd2, "the refused second root moved nextDispatchID")
	require.Equal(t, seqs, sq2, "the refused second root moved the revision map")

	// The first root still dispatches under ITS floor and epoch.
	require.NoError(t, s.r.CapacityAvailable(s.ctx, ""))
	a := s.start(t)
	require.Equal(t, ID("ar.4"), a.launch.ID)
	s.accept(t, a)
	id := s.r.identityOf(t, s.ctx, a.launch.Token)
	require.Equal(t, uint64(3), id.epoch, "the attempt carries the FIRST root's epoch")
	require.Greater(t, id.dispatchID, uint64(9), "dispatch ids stay above the first root's floor")
	s.settle(t, a, StateCompleted)
	runtimeTestClose(t, s.ctx, s.r)
}

// TestImportAdoptedAtomicUnderSeedFault: the exported path with the seed
// fault hook fired leaves no partial state, INCLUDING the per-root maps, and
// the same image imports cleanly afterwards.
func TestImportAdoptedAtomicUnderSeedFault(t *testing.T) {
	t.Parallel()
	s := adoptSideNew(t)
	img := adoptTestImage()
	img.RootSequence = 11
	before := observeAdopt(t, s.r)
	s.r.adoptSeedFault = func() error { return errors.New("injected seed failure") }
	_, err := s.r.ImportAdopted(s.ctx, &img)
	s.r.adoptSeedFault = nil
	require.Error(t, err)
	require.Equal(t, before, observeAdopt(t, s.r), "the fault left partially imported state")
	epochs, floors, nextDispatch, seqs := adoptFloorsSnapshot(t, s.r)
	require.Empty(t, epochs, "adoptEpochs survived the fault")
	require.Empty(t, floors, "adoptDispatchFloors survived the fault")
	require.Empty(t, seqs, "rootSequences survived the fault")
	require.Zero(t, nextDispatch)
	require.Empty(t, s.log.take())
	require.Zero(t, s.head())
	// The retry without the fault succeeds and returns the served handle.
	b, err := s.r.ImportAdopted(s.ctx, &img)
	require.NoError(t, err)
	var served *Batch
	s.r.onLoop(t, s.ctx, func() { served = s.r.batches["ar"] })
	require.Same(t, served, b)
	epochs, _, _, seqs = adoptFloorsSnapshot(t, s.r)
	require.Equal(t, map[ID]uint64{"ar": 3}, epochs)
	require.Equal(t, map[ID]uint64{"ar": 11}, seqs)
	runtimeTestClose(t, s.ctx, s.r)
}

// TestAdoptedDispatchEnableGate: an imported root refuses dispatch-opening
// events until EnableAdoptedDispatch opens it; non-imported roots are never
// closed. The engine's capacity sweeps launch imported leaves regardless,
// so the enable asserts run before any sweep.
func TestAdoptedDispatchEnableGate(t *testing.T) {
	t.Parallel()
	s := adoptSideNew(t)
	img := adoptTestImage()
	// Park ar.3 in W (ask published, answer pending) so a fresh A1 applies cleanly.
	img.Nodes[3].Park.Image.Phase = park.PhaseWaiting
	_, err := s.r.ImportAdopted(s.ctx, &img)
	require.NoError(t, err)

	// 1. A park event for the imported root is refused and changes nothing.
	before := observeAdopt(t, s.r)
	err = s.r.DeliverParkEvent(s.ctx, Event{Type: EventAnswerAccepted, Node: "ar.3", Token: 7, Seq: 1})
	require.ErrorIs(t, err, ErrAdoptDispatchDisabled)
	require.Equal(t, before, observeAdopt(t, s.r), "the refused event changed the Runner")
	require.Empty(t, s.log.take(), "the refused event reached the commit hook")
	require.Zero(t, s.head(), "the refused event appended a feed record")

	// 2. A root this Runner never imported is refused.
	require.ErrorIs(t, s.r.EnableAdoptedDispatch(s.ctx, "br"), ErrNotAdoptedRoot)

	// 3. Enabling the imported root is idempotent and dispatches nothing.
	require.NoError(t, s.r.EnableAdoptedDispatch(s.ctx, "ar"))
	require.NoError(t, s.r.EnableAdoptedDispatch(s.ctx, "ar"))
	require.Empty(t, s.log.take(), "EnableAdoptedDispatch reached the commit hook")
	require.Equal(t, before.feedHead, observeAdopt(t, s.r).feedHead, "EnableAdoptedDispatch appended a feed record")
	select {
	case att := <-s.exec.starts:
		t.Fatalf("EnableAdoptedDispatch started %s", att.launch.ID)
	default:
	}

	// 4. After the enable, the same park event is no longer refused. The
	// A1 commit may legitimately sweep the admittable ar.4, so no zero-start
	// assertion follows here.
	require.NoError(t, s.r.DeliverParkEvent(s.ctx, Event{Type: EventAnswerAccepted, Node: "ar.3", Token: 7, Seq: 1}))

	// 5. A fresh root still submits and dispatches normally.
	b := runtimeTestSubmit(t, s.ctx, s.r, "br", runtimeTestBatch(ModeParallel, NotifyAll, runtimeTestTask()))
	seen := map[ID]bool{}
	for len(seen) < 2 {
		a := s.start(t)
		seen[a.launch.ID] = true
		s.accept(t, a)
		s.settle(t, a, StateCompleted)
	}
	require.True(t, seen["br.1"], "the fresh root started")
	runtimeTestWait(t, s.ctx, b)
	runtimeTestClose(t, s.ctx, s.r)
}

// A sequential successor counts as admittable only while the head can settle
// without an answer.
func TestHasAdmittableWorkBehindSequentialHead(t *testing.T) {
	t.Parallel()
	e := coreTestEngine(t, 4)
	coreTestSubmit(t, e, "r", coreTestBatch(ModeSequential, 0,
		coreTestBatch(ModeParallel, 0, coreTestTask("")), coreTestTask("")))
	require.True(t, e.HasAdmittableWork("r"), "a running head clears the order gate by itself")
	leaf, ok := e.View("r.1.1")
	require.True(t, ok)
	coreTestApply(t, e, Event{Type: EventStarted, Node: leaf.ID, Token: leaf.Token})
	for _, typ := range []EventType{EventParkPublished, EventParkAcknowledged} {
		coreTestApply(t, e, Event{Type: typ, Node: leaf.ID, Token: leaf.Token, Seq: 1})
	}
	require.False(t, e.HasAdmittableWork("r"), "a parked head holds the successor")
	coreTestApply(t, e, Event{Type: EventAnswerAccepted, Node: leaf.ID, Token: leaf.Token, Seq: 1})
	require.False(t, e.HasAdmittableWork("r"), "an unconsumed answer still holds it")
}
