package jobbatch

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/session/jobbatch/park"
	"github.com/stretchr/testify/require"
)

// §§3.1.2/4.5: timeout must claim the one-shot result before cancellation
// wakes an executor returning ctx.Err. Force that schedule without sleeps.
func TestRuntimeTimeoutClaimsBeforeCancel(t *testing.T) {
	for _, op := range []string{"stop", "dispose"} {
		t.Run(op, func(t *testing.T) {
			wrong := 0
			for i := 0; i < 200; i++ {
				returned := make(chan struct{}, 1)
				hooks := &runnerRequestHooks{
					timeoutCancel:   func(cancel context.CancelFunc) { cancel(); <-returned },
					controlReturned: func() { returned <- struct{}{} },
				}
				r, e, c, ctx := runtimeTestNew(t, 1, 128, hooks)
				entered := make(chan struct{}, 1)
				call := func(c context.Context) error { entered <- struct{}{}; <-c.Done(); return c.Err() }
				x := &runtimeTestExecution{}
				if op == "stop" {
					x.stop = call
				} else {
					x.dispose = call
				}
				b := runtimeTestSubmit(t, ctx, r, "R", OneItem(TaskSpec{Kind: "controlled"}))
				a := runtimeTestAccept(t, ctx, r, e, x)
				if op == "stop" {
					if err := r.Stop(ctx, a.launch.ID); err != nil {
						t.Fatal(err)
					}
				} else {
					runtimeTestFinish(t, ctx, r, a, StateCompleted)
					runtimeTestWait(t, ctx, b)
					if err := r.Release(ctx, "R"); err != nil {
						t.Fatal(err)
					}
				}
				runtimeTestReceive(t, ctx, entered)
				runtimeTestReceive(t, ctx, c.armed)
				c.advance(50 * time.Second)
				if op == "stop" {
					rec := runtimeTestRecord(t, ctx, r, RecordControl, a.launch.ID)
					if rec.Code != CodeStopTimeout {
						wrong++
					}
					runtimeTestFinish(t, ctx, r, a, StateCompleted)
					runtimeTestWait(t, ctx, b)
					runtimeTestClose(t, ctx, r)
				} else {
					err := r.Close(ctx)
					var d *DisposeError
					if !errors.As(err, &d) || len(d.Failures) != 1 {
						t.Fatal(err)
					}
					if d.Failures[0].Code != CodeDisposeTimeout {
						wrong++
					}
					if again := r.Close(ctx); again.Error() != err.Error() {
						t.Fatal(again)
					}
				}
			}
			if wrong != 0 {
				t.Fatalf("%s: cancellation won %d/200 timeout latches", op, wrong)
			}
		})
	}
}

// TestRuntimeParkItemDeadline pins the PARK item-deadline contract (dormant
// lane): the deadline is ABSOLUTE from the FIRST Start — C never stops the
// timer while a competitor holds capacity, the continuation dispatch arms
// the REMAINING time under the continuation token, a capacity-refused claim
// keeps/restores the same absolute deadline, and a fired deadline_expired
// carries the leaf's CURRENT admission token (the Engine accepts it for a
// Pending parked A with a refused claim).
func TestRuntimeParkItemDeadline(t *testing.T) {
	t.Run("continuation-arms-remaining-time", func(t *testing.T) {
		reportDone := make(chan struct{}, 4)
		r, e, c, ctx := runtimeTestNew(t, 1, 64, &runnerRequestHooks{afterMessage: func(m runnerMessage) {
			if m.kind == runnerCompletion {
				reportDone <- struct{}{}
			}
		}})
		bt := runtimeTestSubmit(t, ctx, r, "t", OneItem(TaskSpec{Kind: "controlled", Timeout: 5 * time.Second}))
		t1 := runtimeTestReceive(t, ctx, c.armed)
		at := runtimeTestAccept(t, ctx, r, e, &runtimeTestExecution{})
		v := runtimeTestView(t, ctx, r, "t.1")
		requireNoParkErr(t, r.parkEvent(ctx, Event{Type: EventParkPublished, Node: "t.1", Token: v.Token, Seq: 1}))
		waitProcessedParkedCompletion(t, ctx, r, at, reportDone)
		requireNoParkErr(t, r.parkEvent(ctx, Event{Type: EventParkAcknowledged, Node: "t.1", Token: v.Token, Seq: 1}))
		c.advance(1 * time.Second) // one second of the item deadline burned while parked
		// A fresh rival takes the returned slot; the continuation is only a
		// pending request at C.
		bc := runtimeTestSubmit(t, ctx, r, "c", OneItem(TaskSpec{Kind: "controlled"}))
		c1 := runtimeTestAccept(t, ctx, r, e, &runtimeTestExecution{})
		requireNoParkErr(t, r.parkEvent(ctx, Event{Type: EventAnswerAccepted, Node: "t.1", Token: v.Token, Seq: 1}))
		requireNoParkErr(t, r.parkEvent(ctx, Event{Type: EventAnswerConsumed, Node: "t.1", Token: v.Token, Seq: 1}))
		// C must NOT stop the item timer while the competitor holds capacity.
		c.mu.Lock()
		stillArmed := t1.active
		c.mu.Unlock()
		if !stillArmed {
			t.Fatal("C stopped the parked item's timer while a competitor held capacity")
		}
		if len(e.starts) != 0 {
			t.Fatal("continuation dispatched while competitor holds capacity")
		}
		// Slot opens: the continuation dispatch arms the REMAINING time
		// (absolute 5s), not a fresh full timeout from now (6s).
		c1.report(Result{State: StateCompleted})
		t2 := runtimeTestReceive(t, ctx, c.armed)
		if t2.at != t1.at {
			t.Fatalf("continuation timer %s, want the absolute deadline %s", t2.at, t1.at)
		}
		// The re-admitted claim is refused capacity: the group is marked
		// blocked and the rejected attempt's timer dies with it, so apply
		// arms exactly ONE node-keyed re-arm keeping the SAME absolute
		// deadline; no retry dispatch occurs while the generation is blocked.
		a2 := runtimeTestReceive(t, ctx, e.starts)
		a2.decision <- runtimeTestDecision{err: &runtimeTestCodeError{capacity: true}}
		tr := runtimeTestReceive(t, ctx, c.armed) // node-keyed refusal re-arm
		if tr.at != t1.at {
			t.Fatalf("refused claim re-arm %s, want absolute %s", tr.at, t1.at)
		}
		if len(e.starts) != 0 {
			t.Fatal("retry dispatched while the group generation is blocked")
		}
		// CapacityAvailable releases the blocked generation: the retry is
		// dispatched under the SAME absolute deadline (D2 rollback contract
		// covers this exact event).
		requireNoParkErr(t, r.CapacityAvailable(ctx, ""))
		t3 := runtimeTestReceive(t, ctx, c.armed) // retry attempt timer
		if t3.at != t1.at {
			t.Fatalf("retry timer %s, want absolute %s", t3.at, t1.at)
		}
		a3 := runtimeTestAccept(t, ctx, r, e, &runtimeTestExecution{})
		runtimeTestFinish(t, ctx, r, a3, StateCompleted)
		if s := runtimeTestWait(t, ctx, bt).State; s != StateCompleted {
			t.Fatalf("root t %s", s)
		}
		if s := runtimeTestWait(t, ctx, bc).State; s != StateCompleted {
			t.Fatalf("root c %s", s)
		}
		runtimeTestClose(t, ctx, r)
	})
	t.Run("deadline-fires-under-current-token", func(t *testing.T) {
		reportDone := make(chan struct{}, 8)
		r, e, c, ctx := runtimeTestNew(t, 1, 64, &runnerRequestHooks{afterMessage: func(m runnerMessage) {
			if m.kind == runnerCompletion {
				reportDone <- struct{}{}
			}
		}})
		bd := runtimeTestSubmit(t, ctx, r, "d", OneItem(TaskSpec{Kind: "controlled", Timeout: 5 * time.Second}))
		t1 := runtimeTestReceive(t, ctx, c.armed)
		a1 := runtimeTestAccept(t, ctx, r, e, &runtimeTestExecution{})
		v1 := runtimeTestView(t, ctx, r, "d.1")
		requireNoParkErr(t, r.parkEvent(ctx, Event{Type: EventParkPublished, Node: "d.1", Token: v1.Token, Seq: 1}))
		waitProcessedParkedCompletion(t, ctx, r, a1, reportDone)
		requireNoParkErr(t, r.parkEvent(ctx, Event{Type: EventParkAcknowledged, Node: "d.1", Token: v1.Token, Seq: 1}))
		requireNoParkErr(t, r.parkEvent(ctx, Event{Type: EventAnswerAccepted, Node: "d.1", Token: v1.Token, Seq: 1}))
		requireNoParkErr(t, r.parkEvent(ctx, Event{Type: EventAnswerConsumed, Node: "d.1", Token: v1.Token, Seq: 1}))
		runtimeTestReceive(t, ctx, c.armed) // continuation attempt timer
		a2 := runtimeTestReceive(t, ctx, e.starts)
		a2.decision <- runtimeTestDecision{err: &runtimeTestCodeError{capacity: true}}
		tb := runtimeTestReceive(t, ctx, c.armed) // node-keyed refusal re-arm (the ONLY re-arm: generation blocked)
		if tb.at != t1.at {
			t.Fatalf("refusal re-arm %s, want absolute %s", tb.at, t1.at)
		}
		if len(e.starts) != 0 {
			t.Fatal("retry dispatched while the group generation is blocked")
		}
		requireNoParkErr(t, r.CapacityAvailable(ctx, ""))
		tc := runtimeTestReceive(t, ctx, c.armed) // retry attempt timer
		a3 := runtimeTestAccept(t, ctx, r, e, &runtimeTestExecution{})
		// Retire the CURRENT attempt's timers (real Stop), so the ONLY timer
		// that can fire is t1 — armed by the FIRST, historical attempt.
		tb.Stop()
		tc.Stop()
		c.advance(6 * time.Second)
		// The fired deadline_expired carries the leaf's CURRENT token, not
		// the historical token the timer was armed under.
		rec := runtimeTestRecord(t, ctx, r, RecordDeadlineExpired, "d.1")
		v3 := runtimeTestView(t, ctx, r, "d.1")
		if rec.Token != v3.Token || v3.Token == v1.Token {
			t.Fatalf("deadline record token %d, view token %d, first token %d", rec.Token, v3.Token, v1.Token)
		}
		if v3.State != StateCancelling || v3.Cause != CauseTimeout || v3.Outcome.Code != "task_deadline" {
			t.Fatalf("deadline view %+v", v3)
		}
		_ = t1
		runtimeTestFinish(t, ctx, r, a3, StateCompleted)
		// Root expectation is the FIXTURE's, not the leaf's cause: a timed-out
		// child under a ModeParallel root whose cause stays CauseNone yields
		// the failed AGGREGATE (engine.go settle counts), while the LEAF is
		// TimedOut with its own task_deadline outcome.
		if s := runtimeTestWait(t, ctx, bd).State; s != StateFailed {
			t.Fatalf("root d %s", s)
		}
		if v := runtimeTestView(t, ctx, r, "d.1"); v.State != StateTimedOut {
			t.Fatalf("final leaf state %s", v.State)
		}
		runtimeTestClose(t, ctx, r)
	})
	// The missing Pending-A expiry class: after C the admitted continuation's
	// claim is REFUSED by the executor (ErrCapacity) — the settled R receipt
	// stays uncharged+quiesced with parkResume re-armed, and the node-keyed
	// re-arm timer (armed by the capacity StartRejected) must EXPIRE the leaf
	// while it sits in that Pending parked A. The fired deadline_expired is
	// node-keyed (no token); the Runner maps it onto the leaf's CURRENT token
	// (park attempt present) and the Engine accepts it for the Pending parked
	// A with a refused claim. Competing timers are stopped so ONLY the node
	// re-arm fires; the ordered callbacks are hand-traced above.
	t.Run("refused-claim-node-timer-expires-pending-a", func(t *testing.T) {
		reportDone := make(chan struct{}, 8)
		r, e, c, ctx := runtimeTestNew(t, 1, 64, &runnerRequestHooks{afterMessage: func(m runnerMessage) {
			if m.kind == runnerCompletion {
				reportDone <- struct{}{}
			}
		}})
		bp := runtimeTestSubmit(t, ctx, r, "p", OneItem(TaskSpec{Kind: "controlled", Timeout: 5 * time.Second}))
		t1 := runtimeTestReceive(t, ctx, c.armed)
		a1 := runtimeTestAccept(t, ctx, r, e, &runtimeTestExecution{})
		v1 := runtimeTestView(t, ctx, r, "p.1")
		requireNoParkErr(t, r.parkEvent(ctx, Event{Type: EventParkPublished, Node: "p.1", Token: v1.Token, Seq: 1}))
		waitProcessedParkedCompletion(t, ctx, r, a1, reportDone)
		requireNoParkErr(t, r.parkEvent(ctx, Event{Type: EventParkAcknowledged, Node: "p.1", Token: v1.Token, Seq: 1}))
		requireNoParkErr(t, r.parkEvent(ctx, Event{Type: EventAnswerAccepted, Node: "p.1", Token: v1.Token, Seq: 1}))
		requireNoParkErr(t, r.parkEvent(ctx, Event{Type: EventAnswerConsumed, Node: "p.1", Token: v1.Token, Seq: 1}))
		runtimeTestReceive(t, ctx, c.armed) // continuation attempt timer
		a2 := runtimeTestReceive(t, ctx, e.starts)
		a2.decision <- runtimeTestDecision{err: &runtimeTestCodeError{capacity: true}}
		tb := runtimeTestReceive(t, ctx, c.armed) // node-keyed refusal re-arm
		if tb.at != t1.at {
			t.Fatalf("refusal re-arm %s, want absolute %s", tb.at, t1.at)
		}
		if len(e.starts) != 0 {
			t.Fatal("retry dispatched while the group generation is blocked")
		}
		if v := runtimeTestView(t, ctx, r, "p.1"); v.State != StatePending {
			t.Fatalf("refused claim left state %s, want Pending", v.State)
		}
		// Retire the FIRST attempt's absolute timer so the ONLY callback that
		// can fire is the node-keyed re-arm (t2 died with the refused attempt).
		t1.Stop()
		c.advance(6 * time.Second)
		rec := runtimeTestRecord(t, ctx, r, RecordDeadlineExpired, "p.1")
		v2 := runtimeTestView(t, ctx, r, "p.1")
		if rec.Token != v2.Token || v2.Token == v1.Token {
			t.Fatalf("deadline record token %d, view token %d, first token %d", rec.Token, v2.Token, v1.Token)
		}
		if v2.State != StateTimedOut || v2.Outcome.Code != "task_deadline" || v2.Cause != CauseTimeout {
			t.Fatalf("pending-A expiry view %+v", v2)
		}
		if a := r.engine.nodes["p.1"].park; a.Phase != park.PhaseCancelled || a.Charged {
			t.Fatalf("pending-A expiry receipt %+v", a)
		}
		// Root: failed aggregate of the timed-out leaf (fixture rule above).
		if s := runtimeTestWait(t, ctx, bp).State; s != StateFailed {
			t.Fatalf("root p %s", s)
		}
		runtimeTestClose(t, ctx, r)
	})
	// Open #2: the stale-completion policy must extend past W/A to a CHARGED
	// X/K disposition. A live Output pin is acquired BEFORE P (new pins are
	// refused once the question stands); the hard deadline latches X charged
	// with the task_deadline outcome; the suspended driver's old completion
	// must then be dropped — never an EventSettled that would beat the
	// only-Y/task_deadline disposition — and new pins stay refused.
	t.Run("charged-x-supersedes-stale-completion", func(t *testing.T) {
		reportDone := make(chan struct{}, 8)
		entered := make(chan struct{}, 1)
		release := make(chan struct{})
		stopReturned := make(chan runnerMessage, 1)
		r, e, c, ctx := runtimeTestNew(t, 2, 64, &runnerRequestHooks{afterMessage: func(m runnerMessage) {
			if m.kind == runnerCompletion {
				reportDone <- struct{}{}
			}
			if m.kind == runnerStopReturned {
				stopReturned <- m
			}
		}})
		x := &runtimeTestExecution{read: func(context.Context, uint64) (OutputChunk, error) {
			entered <- struct{}{}
			<-release
			return OutputChunk{EOF: true}, nil
		}}
		bx := runtimeTestSubmit(t, ctx, r, "x", OneItem(TaskSpec{Kind: "controlled", Timeout: 5 * time.Second}))
		a := runtimeTestAccept(t, ctx, r, e, x)
		v := runtimeTestView(t, ctx, r, "x.1")
		readDone := make(chan error, 1)
		go func() { _, err := r.Output(ctx, "x.1", 0); readDone <- err }()
		runtimeTestReceive(t, ctx, entered) // pin held on the live execution
		requireNoParkErr(t, r.parkEvent(ctx, Event{Type: EventParkPublished, Node: "x.1", Token: v.Token, Seq: 1}))
		c.advance(6 * time.Second) // hard item deadline
		runtimeTestRecord(t, ctx, r, RecordDeadlineExpired, "x.1")
		vd := runtimeTestView(t, ctx, r, "x.1")
		if vd.Cause != CauseTimeout || vd.Outcome.Code != "task_deadline" {
			t.Fatalf("deadline view %+v", vd)
		}
		if pa := r.engine.nodes["x.1"].park; pa.Phase != park.PhaseExpired || !pa.Charged {
			t.Fatalf("X receipt %+v", pa)
		}
		if _, err := r.Output(ctx, "x.1", 0); !errors.Is(err, ErrInvalidEvent) {
			t.Fatalf("new pin during charged disposition: %v", err)
		}
		// The suspended driver's OLD completion after the charged disposition:
		// dropped, handle terminated, no EventSettled row, phase stays X.
		a.report(Result{State: StateCompleted})
		runtimeTestReceive(t, ctx, reportDone)
		for _, rec := range runtimeTestPage(t, ctx, r).Records {
			if rec.Type == RecordSettled && rec.Node == "x.1" {
				t.Fatal(rec)
			}
		}
		if pa := r.engine.nodes["x.1"].park; pa.Phase != park.PhaseExpired || !pa.Charged {
			t.Fatalf("stale completion moved the X receipt: %+v", pa)
		}
		// Release the pin; the containment stop completes and only the Y
		// returns the unit and settles the disposition (task_deadline stands).
		close(release)
		if err := runtimeTestReceive(t, ctx, readDone); err != nil {
			t.Fatal(err)
		}
		// startOrQueueStop enqueues runnerStopResult (which publishes
		// ControlReported) before dropping the Stop pin, then runnerStopReturned;
		// the handle is terminal here so RecordControl would block on a
		// ControlReported that never comes. Use the already-registered
		// stopReturned barrier (fired after the pin drop) as the physical Stop
		// completion oracle, then Y.
		runtimeTestReceive(t, ctx, stopReturned)
		requireNoParkErr(t, r.parkEvent(ctx, Event{Type: EventParkAcknowledged, Node: "x.1", Token: v.Token, Seq: 1}))
		if s := runtimeTestWait(t, ctx, bx).State; s != StateFailed {
			t.Fatalf("root x %s", s)
		}
		if v := runtimeTestView(t, ctx, r, "x.1"); v.State != StateTimedOut || v.Outcome.Code != "task_deadline" {
			t.Fatalf("final leaf view %+v", v)
		}
		runtimeTestClose(t, ctx, r)
	})
}

func requireNoParkErr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("park event: %v", err)
	}
}

// T1 DeadlineNotWake: a leaf's timeout runs only while its attempt does. The
// capacity wait and the needs wait are free, and dependents see timed_out only
// once the cancelled attempt has stopped.
func TestRuntimeLeafTimeoutRunsOnlyWhileDispatched(t *testing.T) {
	r, e, c, ctx := runtimeTestNew(t, 1, 64, nil)
	queued := logicTestTask("queued")
	after := logicTestTaskIf("after", logicTestStrptr("failure() && needs.queued.result == 'timed_out'"), "queued")
	queued.Task.Timeout, after.Task.Timeout = 5*time.Second, 5*time.Second
	b := runtimeTestSubmit(t, ctx, r, "R", runtimeTestBatch(ModeParallel, NotifyAll, runtimeTestTask(), queued, after))
	holder := runtimeTestAccept(t, ctx, r, e, &runtimeTestExecution{})
	c.advance(time.Hour)
	if len(c.armed) != 0 {
		t.Fatal("a deadline was armed before the first dispatch")
	}
	runtimeTestFinish(t, ctx, r, holder, StateCompleted)

	stopped := make(chan struct{}, 1)
	timer := runtimeTestReceive(t, ctx, c.armed)
	if timer.at != time.Hour+5*time.Second {
		t.Fatalf("deadline %s, want the full budget from the dispatch", timer.at)
	}
	attempt := runtimeTestAccept(t, ctx, r, e, &runtimeTestExecution{stop: func(context.Context) error {
		stopped <- struct{}{}
		return nil
	}})
	if !attempt.launch.Deadline.Equal(time.Unix(0, int64(timer.at))) {
		t.Fatalf("launch deadline %s", attempt.launch.Deadline)
	}
	c.advance(5 * time.Second)
	runtimeTestRecord(t, ctx, r, RecordDeadlineExpired, "R.2")
	runtimeTestReceive(t, ctx, stopped)
	runtimeTestReceive(t, ctx, c.armed) // The stop's own control timer.
	if v := runtimeTestView(t, ctx, r, "R.2"); v.State != StateCancelling || v.Cause != CauseTimeout {
		t.Fatalf("expired leaf %+v", v)
	}
	if v := runtimeTestView(t, ctx, r, "R.3"); v.State != StatePending {
		t.Fatalf("dependent saw the timeout before the leaf stopped: %+v", v)
	}
	attempt.report(Result{State: StateCancelled})
	dependent := runtimeTestReceive(t, ctx, c.armed)
	if dependent.at != time.Hour+10*time.Second {
		t.Fatalf("dependent deadline %s, want the full budget after its needs wait", dependent.at)
	}
	last := runtimeTestAccept(t, ctx, r, e, &runtimeTestExecution{})
	if v := runtimeTestView(t, ctx, r, "R.2"); v.State != StateTimedOut {
		t.Fatalf("leaf %+v", v)
	}
	runtimeTestFinish(t, ctx, r, last, StateCompleted)
	runtimeTestWait(t, ctx, b)
	runtimeTestClose(t, ctx, r)
}

// An adopted continuation arms what is left of the first deadline, never a
// fresh timeout.
func TestRuntimeAdoptedLeafKeepsItsDeadline(t *testing.T) {
	r, e, c, ctx := runtimeTestNew(t, 4, 64, nil)
	img := adoptTestImage()
	img.Nodes[3].Park.ProjectionSeq = 65
	node := &img.Nodes[3]
	node.State, node.ResumePending = StatePending, true
	node.Spec = Spec{Task: &TaskSpec{Kind: "controlled", Timeout: 10 * time.Second}}
	node.Deadline = time.Unix(10, 0)
	c.advance(7 * time.Second)
	if err := r.importAdopted(ctx, img); err != nil {
		t.Fatal(err)
	}
	if err := r.CapacityAvailable(ctx, ""); err != nil {
		t.Fatal(err)
	}
	timer := runtimeTestReceive(t, ctx, c.armed)
	if timer.at != 10*time.Second {
		t.Fatalf("continuation deadline %s, want the first one (10s)", timer.at)
	}
	attempts := map[ID]*runtimeTestAttempt{}
	for range 2 {
		a := runtimeTestReceive(t, ctx, e.starts)
		a.decision <- runtimeTestDecision{execution: &runtimeTestExecution{}}
		runtimeTestRecordToken(t, ctx, r, RecordStarted, a.launch.ID, a.launch.Token)
		attempts[a.launch.ID] = a
	}
	if !attempts["ar.3"].launch.Deadline.Equal(node.Deadline) {
		t.Fatalf("launch deadline %s", attempts["ar.3"].launch.Deadline)
	}
	c.advance(3 * time.Second)
	runtimeTestRecord(t, ctx, r, RecordDeadlineExpired, "ar.3")
	attempts["ar.3"].report(Result{State: StateCancelled})
	runtimeTestRecordToken(t, ctx, r, RecordSettled, "ar.3", attempts["ar.3"].launch.Token)
	if v := runtimeTestView(t, ctx, r, "ar.3"); v.State != StateTimedOut {
		t.Fatalf("adopted leaf %+v", v)
	}
	attempts["ar.4"].report(Result{State: StateCompleted})
	runtimeTestRecordToken(t, ctx, r, RecordSettled, "ar.4", attempts["ar.4"].launch.Token)
	runtimeTestClose(t, ctx, r)
}

func TestRuntimePausedTimeoutRearmsAtAnswerAcceptance(t *testing.T) {
	reportDone := make(chan struct{}, 4)
	r, e, c, ctx := runtimeTestNew(t, 1, 64, &runnerRequestHooks{afterMessage: func(m runnerMessage) {
		if m.kind == runnerCompletion {
			reportDone <- struct{}{}
		}
	}})
	b := runtimeTestSubmit(t, ctx, r, "answer-timeout", OneItem(TaskSpec{Kind: "controlled", Timeout: 5 * time.Second, PauseTimeoutWhenParked: true}))
	first := runtimeTestReceive(t, ctx, c.armed)
	a := runtimeTestAccept(t, ctx, r, e, &runtimeTestExecution{})
	v := runtimeTestView(t, ctx, r, "answer-timeout.1")
	// The original timeout runs until park publication; only the parked interval is paused.
	c.advance(2 * time.Second)
	require.NoError(t, r.DeliverParkEvent(ctx, Event{Type: EventParkPublished, Node: v.ID, Token: v.Token, Seq: 1}))
	c.mu.Lock()
	firstActive := first.active
	c.mu.Unlock()
	require.False(t, firstActive, "park publication must stop the original timer")
	// The answer is accepted, but Y repeatedly fails while the suspended
	// physical execution is still live. The timeout must nevertheless be
	// restored and bound this post-answer containment wait.
	require.NoError(t, r.DeliverParkEvent(ctx, Event{Type: EventAnswerAccepted, Node: v.ID, Token: v.Token, Seq: 1}))
	for i := 0; i < 2; i++ {
		require.ErrorIs(t, r.DeliverParkEvent(ctx, Event{Type: EventParkAcknowledged, Node: v.ID, Token: v.Token, Seq: 1}), ErrInvalidEvent, "Y must remain refused while the physical attempt is live")
	}
	answerTimer := runtimeTestReceive(t, ctx, c.armed)
	require.Equal(t, 3*time.Second, answerTimer.at-time.Duration(c.Now().UnixNano()))
	c.advance(3 * time.Second)
	deadline := runtimeTestRecord(t, ctx, r, RecordDeadlineExpired, v.ID)
	view := runtimeTestView(t, ctx, r, v.ID)
	require.Equal(t, CauseTimeout, view.Cause)
	require.Equal(t, "task_deadline", view.Outcome.Code)
	require.Equal(t, StateCancelling, view.State, "timeout cannot settle before physical Y")
	require.NotZero(t, deadline.Sequence)

	// Physical completion retires the driver; the real Y path then settles
	// the already-latched timeout rather than continuing the answer.
	a.report(Result{State: StateCompleted})
	runtimeTestReceive(t, ctx, reportDone)
	require.NoError(t, r.DeliverParkEvent(ctx, Event{Type: EventParkAcknowledged, Node: v.ID, Token: v.Token, Seq: 1}))
	view = runtimeTestView(t, ctx, r, v.ID)
	require.Equal(t, StateTimedOut, view.State)
	require.Equal(t, CauseTimeout, view.Cause)
	require.Equal(t, "task_deadline", view.Outcome.Code)
	require.Equal(t, StateFailed, runtimeTestWait(t, ctx, b).State, "parallel root aggregates timed-out child as failed")
	runtimeTestClose(t, ctx, r)
}

// A timeout with PauseTimeoutWhenParked counts only outside the park and does
// not bound the question; without the flag it keeps running through the park.
func TestRuntimeParkPausesFlaggedTimeoutOnly(t *testing.T) {
	// park publishes and acknowledges question seq of t.1's current attempt.
	parkLeaf := func(t *testing.T, ctx context.Context, r *Runner, a *runtimeTestAttempt, seq uint64, done chan struct{}) uint64 {
		t.Helper()
		token := runtimeTestView(t, ctx, r, "t.1").Token
		requireNoParkErr(t, r.parkEvent(ctx, Event{Type: EventParkPublished, Node: "t.1", Token: token, Seq: seq}))
		waitProcessedParkedCompletion(t, ctx, r, a, done)
		requireNoParkErr(t, r.parkEvent(ctx, Event{Type: EventParkAcknowledged, Node: "t.1", Token: token, Seq: seq}))
		return token
	}
	answer := func(t *testing.T, ctx context.Context, r *Runner, token, seq uint64) {
		t.Helper()
		requireNoParkErr(t, r.parkEvent(ctx, Event{Type: EventAnswerAccepted, Node: "t.1", Token: token, Seq: seq}))
		requireNoParkErr(t, r.parkEvent(ctx, Event{Type: EventAnswerConsumed, Node: "t.1", Token: token, Seq: seq}))
	}
	start := func(t *testing.T, pauses bool) (*Runner, *runtimeTestExecutor, *runtimeTestClock, context.Context, chan struct{}) {
		t.Helper()
		done := make(chan struct{}, 8)
		r, e, c, ctx := runtimeTestNew(t, 1, 64, &runnerRequestHooks{afterMessage: func(m runnerMessage) {
			if m.kind == runnerCompletion {
				done <- struct{}{}
			}
		}})
		runtimeTestSubmit(t, ctx, r, "t", OneItem(TaskSpec{Kind: "controlled", Timeout: 5 * time.Second, PauseTimeoutWhenParked: pauses}))
		return r, e, c, ctx, done
	}
	armed := func(timer *runtimeTestTimer) bool {
		timer.clock.mu.Lock()
		defer timer.clock.mu.Unlock()
		return timer.active
	}
	remaining := func(c *runtimeTestClock, timer *runtimeTestTimer) time.Duration {
		return timer.at - time.Duration(c.Now().UnixNano())
	}

	t.Run("remainder-after-the-answer", func(t *testing.T) {
		r, e, c, ctx, done := start(t, true)
		first := runtimeTestReceive(t, ctx, c.armed)
		a1 := runtimeTestAccept(t, ctx, r, e, &runtimeTestExecution{})
		require.True(t, a1.launch.Deadline.IsZero(), "a pausing timeout must not bound the question")
		c.advance(2 * time.Second)
		token := parkLeaf(t, ctx, r, a1, 1, done)
		require.False(t, armed(first), "the timeout kept running while parked")
		c.advance(time.Hour)
		require.Equal(t, StateRunning, runtimeTestView(t, ctx, r, "t.1").State)
		answer(t, ctx, r, token, 1)
		require.Equal(t, 3*time.Second, remaining(c, runtimeTestReceive(t, ctx, c.armed)))

		// The post-answer deadline also bounds a capacity-refused continuation; it is node-keyed until re-admission.
		refused := runtimeTestReceive(t, ctx, e.starts)
		refused.decision <- runtimeTestDecision{err: &runtimeTestCodeError{capacity: true}}
		runtimeTestRecord(t, ctx, r, RecordStartRejected, "t.1")
		answerDeadline := runtimeTestReceive(t, ctx, c.armed)
		require.Equal(t, 3*time.Second, remaining(c, answerDeadline))
		c.advance(time.Hour)
		runtimeTestRecord(t, ctx, r, RecordDeadlineExpired, "t.1")
		require.Equal(t, CauseTimeout, runtimeTestView(t, ctx, r, "t.1").Cause)
		runtimeTestClose(t, ctx, r)
	})

	t.Run("declared-timeout-runs-while-parked", func(t *testing.T) {
		r, e, c, ctx, done := start(t, false)
		first := runtimeTestReceive(t, ctx, c.armed)
		a1 := runtimeTestAccept(t, ctx, r, e, &runtimeTestExecution{})
		require.Equal(t, int64(5*time.Second), a1.launch.Deadline.UnixNano())
		parkLeaf(t, ctx, r, a1, 1, done)
		require.True(t, armed(first), "a declared timeout stopped at the park")
		c.advance(5 * time.Second)
		runtimeTestRecord(t, ctx, r, RecordDeadlineExpired, "t.1")
		view := runtimeTestView(t, ctx, r, "t.1")
		require.Equal(t, StateTimedOut, view.State)
		require.Equal(t, "task_deadline", view.Outcome.Code)
		runtimeTestClose(t, ctx, r)
	})
}
