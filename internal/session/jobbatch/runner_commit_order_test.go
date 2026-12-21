package jobbatch

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRuntimeCommitFinalExactPublication(t *testing.T) {
	t.Parallel()
	entered, release := make(chan struct{}), make(chan struct{})
	var r *Runner
	var b *Batch
	doneSeen := make(chan struct{}, 1)
	disposed := make(chan struct{}, 1)
	var e *runtimeTestExecutor
	var ctx context.Context
	r, e, _, ctx = runtimeTestCommitHooks(t, func(_ context.Context, tr Transition) error {
		if tr.Final {
			close(entered)
			<-release
		}
		return nil
	}, &runnerRequestHooks{donePublished: func(batch *Batch, tr Transition) {
		if !tr.Final {
			return
		}
		page := runtimeTestPage(t, context.Background(), r)
		require.NotZero(t, page.Final)
		require.Equal(t, RecordClosed, page.Records[len(page.Records)-1].Type)
		require.Equal(t, tr.Sequence, page.Records[len(page.Records)-1].Sequence)
		require.False(t, r.isClosed(), "Closed before Done publication")
		require.Empty(t, disposed, "Dispose before Done")
		require.Equal(t, batch, b)
		doneSeen <- struct{}{}
	}})
	b = runtimeTestSubmit(t, ctx, r, "r", OneItem(TaskSpec{Kind: "test"}))
	stopped := make(chan struct{}, 1)
	a := runtimeTestAccept(t, ctx, r, e, &runtimeTestExecution{stop: func(context.Context) error { stopped <- struct{}{}; return nil }, dispose: func(context.Context) error {
		require.True(t, r.isClosed(), "Dispose before Closed")
		select {
		case <-r.exited:
		default:
			t.Error("Dispose before owner exit")
		}
		select {
		case <-b.Done():
		default:
			t.Error("Dispose before Done")
		}
		disposed <- struct{}{}
		return nil
	}})
	reply := make(chan error, 1)
	go func() { reply <- r.Close(ctx) }()
	runtimeTestReceive(t, ctx, stopped)
	a.report(Result{State: StateCancelled})
	runtimeTestReceive(t, ctx, entered)
	require.False(t, r.isClosed())
	require.Empty(t, disposed)
	close(release)
	runtimeTestReceive(t, ctx, doneSeen)
	require.NoError(t, runtimeTestReceive(t, ctx, reply))
	runtimeTestReceive(t, ctx, disposed)
}

func TestRuntimeCommitRejectionAndPinFault(t *testing.T) {
	t.Parallel()
	entered, release := make(chan struct{}), make(chan struct{})
	accepted := make(chan *runnerRequest, 16)
	settled := make(chan struct{}, 1)
	r, e, _, ctx := runtimeTestCommitHooks(t, func(_ context.Context, tr Transition) error {
		if tr.Event.Type == EventCapacityAvailable {
			close(entered)
			<-release
			return ErrCommitFailed
		}
		return nil
	}, &runnerRequestHooks{accepted: func(q *runnerRequest) { accepted <- q }, transitioned: func(tr Transition) {
		if tr.Event.Type == EventSettled {
			settled <- struct{}{}
		}
	}})
	b := runtimeTestSubmit(t, ctx, r, "r", OneItem(TaskSpec{Kind: "test"}))
	runtimeTestReceive(t, ctx, accepted)
	disposed := make(chan struct{}, 1)
	a := runtimeTestAccept(t, ctx, r, e, &runtimeTestExecution{dispose: func(context.Context) error { disposed <- struct{}{}; return nil }})
	go func() { _ = r.CapacityAvailable(ctx, "") }()
	runtimeTestReceive(t, ctx, entered)
	runtimeTestReceive(t, ctx, accepted)
	output := make(chan error, 1)
	go func() { _, err := r.Output(ctx, "r.1", 0); output <- err }()
	runtimeTestReceive(t, ctx, accepted)
	a.report(Result{State: StateCompleted})
	runtimeTestReceive(t, ctx, settled)
	terminal := make(chan error, 1)
	go func() {
		_, err := r.Add(ctx, AddRequest{Parent: "r", Items: []Spec{runtimeTestTask()}})
		terminal <- err
	}()
	runtimeTestReceive(t, ctx, accepted)
	released := make(chan error, 1)
	go func() { released <- r.Release(ctx, "r") }()
	runtimeTestReceive(t, ctx, accepted)
	repeated := make(chan error, 1)
	go func() { repeated <- r.Release(ctx, "r") }()
	runtimeTestReceive(t, ctx, accepted)
	require.Empty(t, disposed)
	close(release)
	for _, answer := range []<-chan error{output, terminal, released, repeated} {
		require.ErrorIs(t, runtimeTestReceive(t, ctx, answer), ErrCommitFailed)
	}
	require.ErrorIs(t, r.Close(ctx), ErrCommitFailed)
	runtimeTestReceive(t, ctx, disposed)
	select {
	case <-b.Done():
		t.Fatal("unpublished settlement Done closed")
	default:
	}
}

func TestRuntimeCommitFaultSignalStopsApply(t *testing.T) {
	t.Parallel()
	entered, release := make(chan struct{}), make(chan struct{})
	queued, resume := make(chan struct{}), make(chan struct{})
	transitions := make(chan EventType, 16)
	r, _, _, ctx := runtimeTestCommitHooks(t, func(_ context.Context, tr Transition) error {
		if tr.Event.Type == EventCapacityAvailable {
			close(entered)
			<-release
			return ErrCommitFailed
		}
		return nil
	}, &runnerRequestHooks{queued: func(q *runnerRequest) {
		if q.event.Type == EventSubmit && q.event.Root == "later" {
			close(queued)
			<-resume
		}
	}, transitioned: func(tr Transition) { transitions <- tr.Event.Type }})
	runtimeTestSubmit(t, ctx, r, "r", runtimeTestBatch(ModeParallel, NotifyAll))
	go func() { _ = r.CapacityAvailable(ctx, "") }()
	runtimeTestReceive(t, ctx, entered)
	later := make(chan error, 1)
	go func() {
		_, err := r.Submit(ctx, SubmitRequest{Root: "later", Spec: runtimeTestBatch(ModeParallel, NotifyAll)})
		later <- err
	}()
	runtimeTestReceive(t, ctx, queued)
	close(release)
	runtimeTestReceive(t, ctx, r.Faulted())
	close(resume)
	require.ErrorIs(t, runtimeTestReceive(t, ctx, later), ErrCommitFailed)
	require.ErrorIs(t, r.Close(ctx), ErrCommitFailed)
	require.Len(t, transitions, 2, "Engine Apply after commit fault signal")
}

func TestRuntimeCommitOwnerFaultFences(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"error", "panic"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			entered, release := make(chan struct{}), make(chan struct{})
			accepted := make(chan *runnerRequest, 8)
			calls := make(chan EventType, 8)
			r, _, _, ctx := runtimeTestCommitHooks(t, func(_ context.Context, tr Transition) error {
				calls <- tr.Event.Type
				if tr.Event.Type == EventCapacityAvailable {
					close(entered)
					<-release
					if mode == "panic" {
						panic("private")
					}
					return ErrCommitFailed
				}
				return nil
			}, &runnerRequestHooks{accepted: func(q *runnerRequest) { accepted <- q }})
			b := runtimeTestSubmit(t, ctx, r, "r", runtimeTestBatch(ModeParallel, NotifyAll))
			runtimeTestReceive(t, ctx, accepted)
			summary := runtimeTestWait(t, ctx, b)
			written := make(chan runnerAnswer, 1)
			// An already-written private reply must not be replaced by a later fault.
			q := &runnerRequest{event: Event{Type: EventStopRequested, Node: "r"}, reply: written}
			q.state.Store(runnerAccepted)
			r.reply(q, runnerAnswer{})
			capacity := make(chan error, 1)
			go func() { capacity <- r.CapacityAvailable(ctx, "") }()
			runtimeTestReceive(t, ctx, entered)
			runtimeTestReceive(t, ctx, accepted)
			rejected := make(chan error, 1)
			fenceCtx, cancelFence := context.WithCancel(ctx)
			go func() { rejected <- r.Stop(fenceCtx, "r") }()
			runtimeTestReceive(t, ctx, accepted)
			cancelFence()
			later := make(chan error, 1)
			go func() { later <- r.CapacityAvailable(ctx, "later") }()
			runtimeTestReceive(t, ctx, accepted)
			barrier := make(chan error, 1)
			go func() { barrier <- r.Stop(ctx, "unknown") }()
			runtimeTestReceive(t, ctx, accepted)
			select {
			case <-rejected:
				t.Fatal("recordless rejection replied before fence")
			default:
			}
			close(release)
			require.ErrorIs(t, runtimeTestReceive(t, ctx, capacity), ErrCommitFailed)
			require.ErrorIs(t, runtimeTestReceive(t, ctx, rejected), ErrCommitFailed, "fault fence unanswered")
			require.ErrorIs(t, runtimeTestReceive(t, ctx, later), ErrCommitFailed)
			require.ErrorIs(t, runtimeTestReceive(t, ctx, barrier), ErrCommitFailed)
			r.reply(q, runnerAnswer{err: ErrCommitFailed})
			require.NoError(t, runtimeTestReceive(t, ctx, written).err, "written reply replaced after fault")
			require.Equal(t, summary, runtimeTestWait(t, ctx, b))
			require.Len(t, calls, 2, "hook called after fault")
			page := runtimeTestPage(t, ctx, r)
			require.Zero(t, page.Final)
			_, err := r.Events(ctx, page.Next)
			require.ErrorIs(t, err, ErrCommitFailed)
			require.ErrorIs(t, r.Close(ctx), ErrCommitFailed)
		})
	}
}

func TestRuntimeCommitOwnerSpeculativeEligibility(t *testing.T) {
	t.Parallel()
	entered, release := make(chan struct{}), make(chan struct{})
	accepted := make(chan *runnerRequest, 16)
	r, e, _, ctx := runtimeTestCommitHooks(t, func(_ context.Context, tr Transition) error {
		if tr.Event.Type == EventCapacityAvailable {
			close(entered)
			<-release
		}
		return nil
	}, &runnerRequestHooks{accepted: func(q *runnerRequest) { accepted <- q }})
	b := runtimeTestSubmit(t, ctx, r, "r", OneItem(TaskSpec{Kind: "test"}))
	runtimeTestReceive(t, ctx, accepted)
	stopped := make(chan struct{}, 1)
	a := runtimeTestAccept(t, ctx, r, e, &runtimeTestExecution{stop: func(context.Context) error { stopped <- struct{}{}; return nil }})
	go func() { _ = r.CapacityAvailable(ctx, "") }()
	runtimeTestReceive(t, ctx, entered)
	runtimeTestReceive(t, ctx, accepted)
	stop := make(chan error, 1)
	go func() { stop <- r.Stop(ctx, "r") }()
	runtimeTestReceive(t, ctx, accepted)
	runtimeTestReceive(t, ctx, stopped)
	injection := make(chan error, 1)
	go func() { injection <- r.Inject(ctx, "r.1", nil) }()
	runtimeTestReceive(t, ctx, accepted)
	view := make(chan runnerAnswer, 1)
	go func() { view <- r.request(ctx, &runnerRequest{op: runnerRequestView, node: "r.1"}) }()
	runtimeTestReceive(t, ctx, accepted)
	close(release)
	require.NoError(t, runtimeTestReceive(t, ctx, stop))
	require.ErrorIs(t, runtimeTestReceive(t, ctx, injection), ErrTerminal)
	require.Equal(t, StateRunning, runtimeTestReceive(t, ctx, view).view.State, "observer read speculative cancellation")
	a.report(Result{State: StateCancelled})
	runtimeTestWait(t, ctx, b)
	runtimeTestClose(t, ctx, r)
}

// TestRuntimeParkOwnerEventPath drives the PARK lane through the private
// same-owner dispatcher (r.parkEvent): the events cross the exact production
// intake — owner loop, single Engine, ordered commit publication, fault
// fencing — exactly like legacy events. No public intake exists: parkEvent
// is unexported, so production callers cannot deliver a park event.
func TestRuntimeParkOwnerEventPath(t *testing.T) {
	t.Parallel()
	t.Run("publish-ack-and-settle-through-owner", func(t *testing.T) {
		t.Parallel()
		calls := make(chan EventType, 16)
		reportDone := make(chan struct{}, 4)
		r, e, _, ctx := runtimeTestCommitHooks(t, func(_ context.Context, tr Transition) error {
			if isParkEvent(tr.Event.Type) {
				calls <- tr.Event.Type
			}
			return nil
		}, &runnerRequestHooks{afterMessage: func(m runnerMessage) {
			if m.kind == runnerCompletion {
				reportDone <- struct{}{}
			}
		}})
		b := runtimeTestSubmit(t, ctx, r, "r", runtimeTestBatch(ModeParallel, NotifyAll, runtimeTestTask()))
		a := runtimeTestAccept(t, ctx, r, e, &runtimeTestExecution{})
		v := runtimeTestView(t, ctx, r, "r.1")
		require.NoError(t, r.parkEvent(ctx, Event{Type: EventParkPublished, Node: "r.1", Token: v.Token, Seq: 1}))
		require.Equal(t, EventParkPublished, runtimeTestReceive(t, ctx, calls))
		// F3 Y barrier: the attempt's driver is live, so the Runner refuses
		// the ack before any engine work, and nothing is published.
		require.ErrorIs(t, r.parkEvent(ctx, Event{Type: EventParkAcknowledged, Node: "r.1", Token: v.Token, Seq: 1}), ErrInvalidEvent)
		require.Len(t, calls, 0, "barrier-refused Y published")
		// Retire the physical driver through a REAL stale completion.
		a.report(Result{State: StateCompleted})
		runtimeTestReceive(t, ctx, reportDone)
		require.True(t, handleTerminated(r, v.Token))
		runtimeTestView(t, ctx, r, "r.1") // Owner-loop barrier after the dropped completion.
		require.NoError(t, r.parkEvent(ctx, Event{Type: EventParkAcknowledged, Node: "r.1", Token: v.Token, Seq: 1}))
		require.Equal(t, EventParkAcknowledged, runtimeTestReceive(t, ctx, calls))
		// Pure question-phase deltas leave the leaf NodeView byte-identical.
		require.Equal(t, v, runtimeTestView(t, ctx, r, "r.1"))
		// A commit failure fences the whole park lane: the failed commit
		// restores the Engine (D2 checkpoint) BEFORE the fault is published,
		// and every later owner work — park or legacy — is refused.
		fenced, eF, _, ctxF := runtimeTestCommitHooks(t, func(_ context.Context, tr Transition) error {
			if tr.Event.Type == EventAnswerAccepted {
				return ErrCommitFailed
			}
			return nil
		}, &runnerRequestHooks{afterMessage: func(m runnerMessage) {
			if m.kind == runnerCompletion {
				reportDone <- struct{}{}
			}
		}})
		bF := runtimeTestSubmit(t, ctxF, fenced, "f", runtimeTestBatch(ModeParallel, NotifyAll, runtimeTestTask()))
		aF := runtimeTestAccept(t, ctxF, fenced, eF, &runtimeTestExecution{})
		vF := runtimeTestView(t, ctxF, fenced, "f.1")
		require.NoError(t, fenced.parkEvent(ctxF, Event{Type: EventParkPublished, Node: "f.1", Token: vF.Token, Seq: 1}))
		aF.report(Result{State: StateCompleted})
		runtimeTestReceive(t, ctxF, reportDone)
		require.NoError(t, fenced.parkEvent(ctxF, Event{Type: EventParkAcknowledged, Node: "f.1", Token: vF.Token, Seq: 1}))
		require.ErrorIs(t, fenced.parkEvent(ctxF, Event{Type: EventAnswerAccepted, Node: "f.1", Token: vF.Token, Seq: 1}), ErrCommitFailed)
		require.ErrorIs(t, fenced.FaultErr(), ErrCommitFailed)
		require.ErrorIs(t, fenced.Stop(ctxF, "f"), ErrCommitFailed)
		require.ErrorIs(t, fenced.parkEvent(ctxF, Event{Type: EventParkAcknowledged, Node: "f.1", Token: vF.Token, Seq: 1}), ErrCommitFailed)
		require.ErrorIs(t, fenced.Close(ctxF), ErrCommitFailed)
		_ = b
		_ = bF
	})
}

// TestRuntimeParkResumeFairnessRoundRobin pins the admission contract under
// REAL contention (cap 1): a fresh rival admitted while the parked leaf
// holds the slot keeps the continuation queued at C ("C must not stop the
// timer / admit while a competitor holds capacity"); when the slot opens the
// round-robin cursor alternates roots — resume, fresh, resume, fresh — so
// neither side starves the other.
//
// The EARLIER-ranked fresh root a (live rank 0) owns a still-pending
// sibling a.2 at the contested opening, while the LATER-ranked root z
// (live rank 1) holds the deferred continuation. The REAL admit scan on
// the first settlement starts at e.cursor = 1 (a.1 was the last
// admitted leaf), so it reaches z's resume
// BEFORE a's fresh sibling; a fixed root-rank-from-zero mutant scans a
// first and admits the fresh sibling a.3 instead — see the first failing
// assertion below.
func TestRuntimeParkResumeFairnessRoundRobin(t *testing.T) {
	t.Parallel()
	reportDone := make(chan struct{}, 8)
	r, e, _, ctx := runtimeTestNew(t, 1, 64, &runnerRequestHooks{afterMessage: func(m runnerMessage) {
		if m.kind == runnerCompletion {
			reportDone <- struct{}{}
		}
	}})
	// Hand-trace against Engine.admit/candidate/eligible (cap 1): cursor=0
	// → scan index 0: candidate(a)=a.1 fresh eligible → admitted, cursor=1.
	ba := runtimeTestSubmit(t, ctx, r, "a", runtimeTestBatch(ModeParallel, NotifyAll, runtimeTestTask(), runtimeTestTask(), runtimeTestTask()))
	a1 := runtimeTestAccept(t, ctx, r, e, &runtimeTestExecution{})
	// Root z is submitted BEFORE a.1 settles, so the settlement's admit runs
	// with live=[a,z] in submit order: a's fresh sibling is still pending,
	// and the ACTUAL cursor scan — not a synthetic one — decides the race.
	bz := runtimeTestSubmit(t, ctx, r, "z", OneItem(TaskSpec{Kind: "controlled"}))
	// a.1 settles → admit scans from cursor=1: index 1 is z → candidate(z)=
	// z.1 fresh eligible (a.2 trails z in the circular scan) → z.1 wins
	// the slot, cursor=2≡0. z.1 runs and parks.
	runtimeTestFinish(t, ctx, r, a1, StateCompleted)
	// a.1's own completion left a token in reportDone: consume it here, or
	// the wait below returns on that stale token before z.1's stale
	// completion is processed and the Y barrier still sees report=false.
	runtimeTestReceive(t, ctx, reportDone)
	z1 := runtimeTestAccept(t, ctx, r, e, &runtimeTestExecution{})
	v := runtimeTestView(t, ctx, r, "z.1")
	require.NoError(t, r.parkEvent(ctx, Event{Type: EventParkPublished, Node: "z.1", Token: v.Token, Seq: 1}))
	// Retire the physical driver (real stale completion) so the Y barrier
	// passes; the parked W supersedes the suspended driver's report. The
	// freed slot re-admits from cursor=2 (scan index (2+0)%2 = 0):
	// candidate(a)=a.2 → the fresh rival holds capacity, cursor=1.
	waitProcessedParkedCompletion(t, ctx, r, z1, reportDone)
	require.NoError(t, r.parkEvent(ctx, Event{Type: EventParkAcknowledged, Node: "z.1", Token: v.Token, Seq: 1}))
	// Y freed the slot: the re-admission scans from cursor=2 (index
	// (2+0)%2 = 0): candidate(a)=a.2 → the fresh rival holds capacity, cursor=1.
	a2 := runtimeTestAccept(t, ctx, r, e, &runtimeTestExecution{})
	// The competitor a.2 holds capacity: the z.1 continuation is queued
	// (AnswerAccepted then AnswerConsumed), no second Start exists, and
	// the fresh sibling a.3 stays pending.
	require.NoError(t, r.parkEvent(ctx, Event{Type: EventAnswerAccepted, Node: "z.1", Token: v.Token, Seq: 1}))
	require.NoError(t, r.parkEvent(ctx, Event{Type: EventAnswerConsumed, Node: "z.1", Token: v.Token, Seq: 1}))
	require.Len(t, e.starts, 0, "continuation dispatched while competitor holds capacity")
	if s := runtimeTestView(t, ctx, r, "a.3").State; s != StatePending {
		t.Fatalf("fresh sibling a.3 state %s", s)
	}
	// When the slot opens the REAL cursor (last admitted competitor = a.2,
	// cursor=1) scans z first: the resume is admitted FIRST and the fresh
	// sibling a.3 stays queued behind it.
	runtimeTestFinish(t, ctx, r, a2, StateCompleted)
	c2 := runtimeTestAccept(t, ctx, r, e, &runtimeTestExecution{})
	if c2.launch.ID != "z.1" {
		t.Fatalf("slot opened to %s, want the queued resume z.1 (a root-rank-from-zero mutant admits a.3)", c2.launch.ID)
	}
	if s := runtimeTestView(t, ctx, r, "a.3").State; s != StatePending {
		t.Fatalf("fresh sibling a.3 jumped the queued resume: %s", s)
	}
	runtimeTestFinish(t, ctx, r, c2, StateCompleted)
	// Next slot: the resume completed z (terminal, retired); the cursor
	// alternates — the fresh sibling a.3 is admitted, showing the
	// resume/fresh alternation.
	a3 := runtimeTestAccept(t, ctx, r, e, &runtimeTestExecution{})
	if a3.launch.ID != "a.3" {
		t.Fatalf("second slot opened to %s, want fresh a.3", a3.launch.ID)
	}
	runtimeTestFinish(t, ctx, r, a3, StateCompleted)
	if s := runtimeTestWait(t, ctx, ba).State; s != StateCompleted {
		t.Fatalf("root a %s", s)
	}
	if s := runtimeTestWait(t, ctx, bz).State; s != StateCompleted {
		t.Fatalf("root z %s", s)
	}
	runtimeTestClose(t, ctx, r)
}

// RC-E intake fence: parkEvent is the ONLY park intake and it refuses every
// non-park type BEFORE the owner loop, the sequence, the feed or any request
// hook is touched — no owner-loop message, no queued request, no sequence
// advance, no feed head movement.
func TestRuntimeParkOwnerEventPathIntakeFence(t *testing.T) {
	t.Parallel()
	var messages, queued int
	r, _, _, ctx := runtimeTestNew(t, 2, 64, &runnerRequestHooks{
		beforeMessage: func(runnerMessage) { messages++ },
		queued:        func(*runnerRequest) { queued++ },
	})
	for _, typ := range []EventType{EventStarted, EventSettled, EventStopRequested, EventAdd, EventRelease} {
		if err := r.parkEvent(ctx, Event{Type: typ, Node: "x.1", Token: 1, Ref: "x"}); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("%s accepted by the park dispatcher: %v", typ, err)
		}
	}
	if r.engine.sequence != 0 {
		t.Fatalf("refused events advanced the sequence: %d", r.engine.sequence)
	}
	// Nonblocking feed snapshot: the feed is EMPTY here (no record was ever
	// appended), so a blocking Events(ctx, 1) would park on the changed
	// channel until the context deadline instead of returning.
	r.feed.mu.Lock()
	head := r.feed.head
	r.feed.mu.Unlock()
	if head != 0 {
		t.Fatalf("refused events moved the feed head: %d", head)
	}
	if messages != 0 || queued != 0 {
		t.Fatalf("refused events crossed the owner loop: messages=%d queued=%d", messages, queued)
	}
	runtimeTestClose(t, ctx, r)
}
