package jobbatch

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRuntimeCommitFaultReturnBeforeOwnerCleanup(t *testing.T) {
	t.Parallel()
	hookEntered, hookRelease := make(chan struct{}), make(chan struct{})
	ownerEntered, ownerResume := make(chan struct{}), make(chan struct{})
	registered, ownerCleanup := make(chan struct{}), make(chan struct{})
	r, e, _, ctx := runtimeTestCommitHooks(t, func(_ context.Context, tr Transition) error {
		if tr.Event.Type == EventCapacityAvailable {
			close(hookEntered)
			<-hookRelease
			return ErrCommitFailed
		}
		return nil
	}, &runnerRequestHooks{beforeMessage: func(m runnerMessage) {
		if m.kind == runnerStartReturned {
			close(ownerEntered)
			<-ownerResume
		}
	}, afterMessage: func(m runnerMessage) {
		if m.kind == runnerStartReturned {
			close(registered)
			<-ownerCleanup
		}
	}})
	b := runtimeTestSubmit(t, ctx, r, "r", OneItem(TaskSpec{Kind: "test"}))
	a := runtimeTestReceive(t, ctx, e.starts)
	go func() { _ = r.CapacityAvailable(ctx, "") }()
	runtimeTestReceive(t, ctx, hookEntered)
	stopped := make(chan struct{}, 2)
	a.decision <- runtimeTestDecision{execution: &runtimeTestExecution{stop: func(context.Context) error {
		stopped <- struct{}{}
		a.report(Result{State: StateCancelled})
		return nil
	}}}
	runtimeTestReceive(t, ctx, ownerEntered)
	close(hookRelease)
	runtimeTestReceive(t, ctx, r.Faulted())
	close(ownerResume)
	runtimeTestReceive(t, ctx, registered)
	defer close(ownerCleanup)
	runtimeTestCommitStopEntered(t, ctx, stopped, "fault-return handle given up before owed Stop")
	runtimeTestReceive(t, ctx, a.ctx.Done())
	require.Empty(t, stopped, "fault return Stop duplicated")
	// Allow the owner to finish containment, then bounded Close must drain.
	ownerCleanup <- struct{}{}
	require.ErrorIs(t, r.Close(ctx), ErrCommitFailed)
	select {
	case <-b.Done():
		t.Fatal("fault published Done")
	default:
	}
}

type runtimeTestImmediateCommitClock struct {
	mu     sync.Mutex
	timers []*runtimeTestImmediateTimer
}
type runtimeTestImmediateTimer struct{}

func (*runtimeTestImmediateTimer) Stop() bool             { return false }
func (c *runtimeTestImmediateCommitClock) Now() time.Time { return time.Unix(0, 0) }
func (c *runtimeTestImmediateCommitClock) AfterFunc(_ time.Duration, callback func()) runnerTimer {
	timer := &runtimeTestImmediateTimer{}
	c.mu.Lock()
	c.timers = append(c.timers, timer)
	c.mu.Unlock()
	callback()
	return timer
}

func TestRuntimeCommitTimeoutBeforeHookStart(t *testing.T) {
	t.Parallel()
	ctx := runtimeTestContext(t)
	calls := make(chan struct{}, 2)
	physicalReturned := make(chan struct{}, 1)
	e := &runtimeTestExecutor{starts: make(chan *runtimeTestAttempt, 4)}
	r, err := newRunnerWithClockAndHooks(context.Background(), RunnerConfig{Limits: Limits{MaxConcurrent: 1, MaxDepth: 8, MaxNodes: 32}, Executor: e, ControlTimeout: time.Second, RecordRetention: 32, CommitHook: func(context.Context, Transition) error { calls <- struct{}{}; return nil }, CommitTimeout: time.Second}, &runtimeTestImmediateCommitClock{}, &runnerRequestHooks{commitReturned: func() { physicalReturned <- struct{}{} }})
	require.NoError(t, err)
	_, err = r.Submit(ctx, SubmitRequest{Root: "r", Spec: OneItem(TaskSpec{Kind: "test"})})
	require.ErrorIs(t, err, ErrCommitFailed)
	runtimeTestReceive(t, ctx, r.Faulted())
	runtimeTestReceive(t, ctx, physicalReturned)
	require.Empty(t, calls, "hook entered after timeout had claimed fault")
	var fault *CommitFault
	require.ErrorAs(t, err, &fault)
	require.Equal(t, "timeout", fault.Details().Kind)
	require.Equal(t, CommitPhaseWaitingHook, fault.Details().Phase)
	require.Equal(t, EventSubmit, fault.Details().Event)
	require.Empty(t, e.starts)
	require.ErrorIs(t, r.Close(ctx), ErrCommitFailed)
}

func TestRuntimeCommitOutputOrdinaryErrorPreservesChunk(t *testing.T) {
	t.Parallel()
	for _, durable := range []bool{false, true} {
		name := "nil"
		if durable {
			name = "durable"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var r *Runner
			var e *runtimeTestExecutor
			var ctx context.Context
			if durable {
				r, e, _, ctx = runtimeTestCommitNew(t, func(context.Context, Transition) error { return nil })
			} else {
				r, e, _, ctx = runtimeTestNew(t, 1, 128, nil)
			}
			b := runtimeTestSubmit(t, ctx, r, "r", OneItem(TaskSpec{Kind: "test"}))
			sentinel := errors.New("ordinary read error")
			expected := OutputChunk{Data: []byte("partial"), Next: 19, Oldest: 3, Truncated: true}
			a := runtimeTestAccept(t, ctx, r, e, &runtimeTestExecution{read: func(context.Context, uint64) (OutputChunk, error) { return expected, sentinel }})
			got, err := r.Output(ctx, "r.1", 3)
			require.ErrorIs(t, err, sentinel)
			require.Equal(t, expected, got, "ordinary executor error discarded partial output")
			runtimeTestFinish(t, ctx, r, a, StateCompleted)
			runtimeTestWait(t, ctx, b)
			runtimeTestClose(t, ctx, r)
		})
	}
}

func TestRuntimeCommitEventsGapFaultPriority(t *testing.T) {
	t.Parallel()
	for _, fault := range []bool{false, true} {
		name := "no_fault"
		if fault {
			name = "fault"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := runtimeTestContext(t)
			e := &runtimeTestExecutor{starts: make(chan *runtimeTestAttempt, 4)}
			r, err := NewRunner(context.Background(), RunnerConfig{Limits: Limits{MaxConcurrent: 1, MaxDepth: 8, MaxNodes: 32}, Executor: e, ControlTimeout: time.Second, RecordRetention: 1, CommitHook: func(_ context.Context, tr Transition) error {
				if fault && tr.Event.Type == EventCapacityAvailable {
					return ErrCommitFailed
				}
				return nil
			}, CommitTimeout: time.Second})
			require.NoError(t, err)
			b := runtimeTestSubmit(t, ctx, r, "r", runtimeTestBatch(ModeParallel, NotifyAll))
			runtimeTestWait(t, ctx, b)
			if fault {
				require.ErrorIs(t, r.CapacityAvailable(ctx, ""), ErrCommitFailed)
				runtimeTestReceive(t, ctx, r.Faulted())
			}
			expired, cancel := context.WithCancel(context.Background())
			cancel()
			for _, c := range []context.Context{ctx, expired} {
				page, err := r.Events(c, 1)
				if fault {
					require.ErrorIs(t, err, ErrCommitFailed, "retention gap masked recorded fault")
				} else {
					require.ErrorIs(t, err, ErrGap)
				}
				require.Empty(t, page.Records)
				require.Greater(t, page.Oldest, uint64(1))
			}
			if fault {
				require.ErrorIs(t, r.Close(ctx), ErrCommitFailed)
			} else {
				runtimeTestClose(t, ctx, r)
			}
		})
	}
}

func TestRuntimeCommitEventsNoFaultCancellationDoesNotDrain(t *testing.T) {
	t.Parallel()
	entered, resume := make(chan struct{}), make(chan struct{})
	var armed atomic.Bool
	r, _, _, ctx := runtimeTestCommitHooks(t, func(context.Context, Transition) error { return nil }, &runnerRequestHooks{beforeEventsContext: func() {
		if armed.CompareAndSwap(true, false) {
			close(entered)
			<-resume
		}
	}})
	runtimeTestSubmit(t, ctx, r, "r", runtimeTestBatch(ModeParallel, NotifyAll))
	before := runtimeTestPage(t, ctx, r)
	expired, cancel := context.WithCancel(context.Background())
	cancel()
	armed.Store(true)
	reply := make(chan error, 1)
	go func() { _, err := r.Events(expired, before.Next); reply <- err }()
	runtimeTestReceive(t, ctx, entered)
	require.NoError(t, r.CapacityAvailable(ctx, ""))
	close(resume)
	require.ErrorIs(t, runtimeTestReceive(t, ctx, reply), context.Canceled, "no-fault cancelled wait drained newly appended records")
	runtimeTestClose(t, ctx, r)
}

func TestRuntimeCommitAllPublicPostFault(t *testing.T) {
	t.Parallel()
	for _, exited := range []bool{false, true} {
		name := "draining"
		if exited {
			name = "exited"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r, e, _, ctx := runtimeTestCommitNew(t, func(_ context.Context, tr Transition) error {
				if tr.Event.Type == EventCapacityAvailable {
					return ErrCommitFailed
				}
				return nil
			})
			cached := runtimeTestSubmit(t, ctx, r, "cached", runtimeTestBatch(ModeParallel, NotifyAll))
			summary := runtimeTestWait(t, ctx, cached)
			live := runtimeTestSubmit(t, ctx, r, "r", OneItem(TaskSpec{Kind: "test"}))
			a := runtimeTestAccept(t, ctx, r, e, &runtimeTestExecution{})
			require.ErrorIs(t, r.CapacityAvailable(ctx, ""), ErrCommitFailed)
			runtimeTestReceive(t, ctx, r.Faulted())
			if exited {
				a.report(Result{State: StateCancelled})
				require.ErrorIs(t, r.Close(ctx), ErrCommitFailed)
				runtimeTestReceive(t, ctx, r.exited)
			}
			expired, cancel := context.WithCancel(context.Background())
			cancel()
			calls := []struct {
				name string
				call func(context.Context) error
			}{
				{"Submit", func(c context.Context) error {
					_, err := r.Submit(c, SubmitRequest{Root: "other", Spec: runtimeTestBatch(ModeParallel, NotifyAll)})
					return err
				}},
				{"Add", func(c context.Context) error {
					_, err := r.Add(c, AddRequest{Parent: "r", Items: []Spec{runtimeTestTask()}})
					return err
				}},
				{"Stop", func(c context.Context) error { return r.Stop(c, "r") }},
				{"Release", func(c context.Context) error { return r.Release(c, "r") }},
				{"Capacity", func(c context.Context) error { return r.CapacityAvailable(c, "") }},
				{"Close", r.Close},
				{"View", func(c context.Context) error { _, err := r.View(c, "r"); return err }},
				{"Snapshot", func(c context.Context) error { _, err := r.Snapshot(c, "r"); return err }},
				{"Output", func(c context.Context) error { _, err := r.Output(c, "r.1", 0); return err }},
				{"Inject", func(c context.Context) error { return r.Inject(c, "r.1", nil) }},
				{"Wait", func(c context.Context) error { _, err := live.Wait(c); return err }},
			}
			for _, c := range []context.Context{ctx, expired} {
				for _, call := range calls {
					// Close is bounded while live work has not reported termination.
					callCtx := c
					if call.name == "Close" && !exited {
						callCtx = expired
					}
					require.ErrorIs(t, call.call(callCtx), ErrCommitFailed, call.name)
				}
				got, err := cached.Wait(c)
				require.NoError(t, err)
				require.Equal(t, summary, got)
				page, err := r.Events(c, 1)
				require.NoError(t, err)
				require.NotEmpty(t, page.Records)
				_, err = r.Events(c, page.Next)
				require.ErrorIs(t, err, ErrCommitFailed)
			}
			require.Equal(t, ID("r"), live.ID())
			require.ErrorIs(t, r.FaultErr(), ErrCommitFailed)
			select {
			case <-live.Done():
				t.Fatal("fault closed unpublished Done")
			default:
			}
			if !exited {
				a.report(Result{State: StateCancelled})
				require.ErrorIs(t, r.Close(ctx), ErrCommitFailed)
			}
		})
	}
}

func TestRuntimeCommitPriorityNoFaultControls(t *testing.T) {
	t.Parallel()
	r, _, _, ctx := runtimeTestCommitNew(t, func(context.Context, Transition) error { return nil })
	expired, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := r.View(expired, "missing")
	require.ErrorIs(t, err, context.Canceled)
	_, err = r.Events(expired, 1)
	require.ErrorIs(t, err, context.Canceled)
	b := runtimeTestSubmit(t, ctx, r, "r", runtimeTestBatch(ModeParallel, NotifyAll))
	runtimeTestWait(t, ctx, b)
	runtimeTestClose(t, ctx, r)
	require.ErrorIs(t, r.Stop(ctx, "r"), ErrClosed)
	_, err = r.View(ctx, "r")
	require.NoError(t, err)
	_, err = r.Snapshot(ctx, "r")
	require.NoError(t, err)
}
