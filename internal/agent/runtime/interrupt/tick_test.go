package interrupt

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst/diskport"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/session"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// fakeTickDurable is a minimal Durable stand-in for the ticker-stop
// classification and the detached-run guard: only the host sentinel and
// the recovery call counts matter.
type fakeTickDurable struct {
	diskUnavailable error
	holds           int
	releases        int
	finalized       []string
}

func (d *fakeTickDurable) HoldDurableContinuationOwner(bindingID, rowKey string) (func(), bool) {
	d.holds++
	return func() {}, true
}
func (d *fakeTickDurable) ReleaseDurableContinuationOwner(bindingID, rowKey string) { d.releases++ }
func (d *fakeTickDurable) RecreatePendingInjectRow(ctx context.Context, call agentcall.SessionAgentCall) error {
	return nil
}

func (d *fakeTickDurable) FinalizationOnCancel(sessionID string) {
	d.finalized = append(d.finalized, sessionID)
}
func (d *fakeTickDurable) DiskUnavailable() error { return d.diskUnavailable }

// fakeDrainOps is a minimal SendOps stand-in for the drain guard: the guard
// must return before ANY port call, so every method records a hit.
type fakeDrainOps struct {
	sessionsCalled  int
	readyWaitCalled bool
	scopes          int
	builtCalls      int
	deletes         int
}

func (o *fakeDrainOps) Sessions() coresession.Service {
	o.sessionsCalled++
	return nil
}
func (o *fakeDrainOps) ReadyWait() error { o.readyWaitCalled = true; return nil }
func (o *fakeDrainOps) OwnDeferredCallScope(ctx context.Context) (context.Context, func(), bool) {
	o.scopes++
	return ctx, nil, false
}

func (o *fakeDrainOps) BuildInterruptCall(ctx context.Context, sessionID, prompt string, smart, fast *agentcall.ModelOverride, attachments []message.Attachment, resolveErrLabel string) (agentcall.SessionAgentCall, error) {
	o.builtCalls++
	return agentcall.SessionAgentCall{}, nil
}

func (o *fakeDrainOps) DeleteInterruptInject(ctx context.Context, sessionID, injectID string) error {
	o.deletes++
	return nil
}

// compile-time assertions: the fakes satisfy the moved components' ports.
var (
	_ Durable                              = (*fakeTickDurable)(nil)
	_ interface{ DiskUnavailable() error } = (*fakeTickDurable)(nil)
	_ SendOps                              = (*fakeDrainOps)(nil)
)

func TestTickStopsForClassification(t *testing.T) {
	hostSentinel := errors.New("disk provider unavailable")
	durable := &fakeTickDurable{diskUnavailable: hostSentinel}

	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"not-durable sentinel", diskport.ErrDiskProviderNotDurable, true},
		{"wrapped not-durable sentinel", fmt.Errorf("wrap: %w", diskport.ErrDiskProviderNotDurable), true},
		{"host sentinel", hostSentinel, true},
		{"wrapped host sentinel", fmt.Errorf("wrap: %w", hostSentinel), true},
		{"plain db error", errors.New("db hiccough"), false},
		{"context deadline", context.DeadlineExceeded, false},
	}
	for _, tc := range cases {
		if got := TickStopsFor(durable, tc.err); got != tc.want {
			t.Fatalf("%s: TickStopsFor = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestStartDetachedRunDrainGuard pins the phase-4 step 3 invariant: a Drain
// call is NEVER durably enqueued — StartDetachedRun returns nil before any
// port call (no pending_injects delete, no holder, no finalization OnCancel,
// no session-service touch).
func TestStartDetachedRunDrainGuard(t *testing.T) {
	durable := &fakeTickDurable{diskUnavailable: errors.New("disk provider unavailable")}
	ops := &fakeDrainOps{}
	err := StartDetachedRun(durable, ops, context.Background(), agentcall.SessionAgentCall{
		SessionID: "s1",
		IsDrain:   true,
	})
	if err != nil {
		t.Fatalf("StartDetachedRun(drain) = %v, want nil", err)
	}
	if ops.deletes != 0 || ops.sessionsCalled != 0 || durable.holds != 0 || len(durable.finalized) != 0 {
		t.Fatalf("drain guard must precede every port call: ops=%+v durable=%+v", ops, durable)
	}
}

// fakeTickTree is a minimal Tree stand-in for the no-pending tick path and
// the ticker: only CurrentAgent is exercised (it must be nil-safe), the rest
// of the method set comes from embedding the host agent interface.
type fakeTickTree struct {
	agentcall.SessionAgent
}

func (t *fakeTickTree) AgentFor(sessionID string) agentcall.SessionAgent { return nil }
func (t *fakeTickTree) CurrentAgent() agentcall.SessionAgent             { return t.SessionAgent }
func (t *fakeTickTree) BatchCutoverFacts() agentcall.BatchCutoverFacts   { return nil }
func (t *fakeTickTree) ReactionStore() *session.BatchStore               { return nil }
func (t *fakeTickTree) StopBatchOwners(ids []string)                     {}
func (t *fakeTickTree) SuspendAutoResume(sessionID string)               {}
func (t *fakeTickTree) ClearSleepAll(sessionID string)                   {}
func (t *fakeTickTree) AddToRecheckSet(sessionID string)                 {}

// fakeTickSessions is a minimal coresession.Service stand-in: only the
// peek is exercised on the no-pending path, everything else is embedded.
type fakeTickSessions struct {
	coresession.Service
	peeks int
}

func (s *fakeTickSessions) PeekInterruptInject(ctx context.Context, sessionID string) (*coresession.PendingInject, error) {
	s.peeks++
	return nil, nil
}

// fakeTickOps is a minimal TickOps stand-in for the no-pending tick path
// and the ticker loop: Sessions is the peek fake, Messages is never
// reached, and only the two timing accessors matter for StartTicker.
type fakeTickOps struct {
	fakeTickSessions
	message.Service
	injectTick  time.Duration
	tickTimeout time.Duration
}

func (o *fakeTickOps) Sessions() coresession.Service { return &o.fakeTickSessions }
func (o *fakeTickOps) Messages() message.Service     { return o.Service }
func (o *fakeTickOps) ReadyWait() error              { return nil }
func (o *fakeTickOps) InjectTick() time.Duration     { return o.injectTick }
func (o *fakeTickOps) TickTimeout() time.Duration    { return o.tickTimeout }
func (o *fakeTickOps) OwnDeferredCallScope(ctx context.Context) (context.Context, func(), bool) {
	return ctx, nil, false
}

func (o *fakeTickOps) PrepareIdleContinuation(ctx context.Context, sessionID, prompt string) (agentcall.SessionAgentCall, func(), error) {
	return agentcall.SessionAgentCall{}, nil, nil
}

func (o *fakeTickOps) RestorePendingInjectRow(ctx context.Context, pi *coresession.PendingInject) error {
	return nil
}

func (o *fakeTickOps) ReconcileInterruptInjectEnqueue(ctx context.Context, pi coresession.PendingInject, idempotencyKey string) error {
	return nil
}

// compile-time assertions for the tick-path fakes.
var (
	_ Tree    = (*fakeTickTree)(nil)
	_ TickOps = (*fakeTickOps)(nil)
)

// TestHandleTickNoPendingInjectNoOp pins the no-op path of both entry
// points: with no pending inject row, HandleTick and HandleTickObserved
// return (false, nil), observe exactly one peek, and never fire the
// delivery observer or the before-delivery hook.
func TestHandleTickNoPendingInjectNoOp(t *testing.T) {
	ops := &fakeTickOps{injectTick: time.Hour, tickTimeout: time.Second}
	ctx := context.Background()

	fired, err := HandleTick(&fakeTickTree{}, &fakeTickDurable{}, ops, ctx, "s1")
	if err != nil || fired {
		t.Fatalf("HandleTick(no pending) = (%v, %v), want (false, nil)", fired, err)
	}
	if ops.peeks != 1 {
		t.Fatalf("HandleTick(no pending): peeks = %d, want 1", ops.peeks)
	}

	observed := ""
	beforeCalled := false
	ops = &fakeTickOps{injectTick: time.Hour, tickTimeout: time.Second}
	fired, err = HandleTickObserved(&fakeTickTree{}, &fakeTickDurable{}, ops, ctx, "s1",
		func(msgID string) { observed = msgID },
		func() error { beforeCalled = true; return nil })
	if err != nil || fired {
		t.Fatalf("HandleTickObserved(no pending) = (%v, %v), want (false, nil)", fired, err)
	}
	if ops.peeks != 1 || beforeCalled || observed != "" {
		t.Fatalf("HandleTickObserved(no pending) must stop after the peek: peeks=%d beforeCalled=%v observed=%q",
			ops.peeks, beforeCalled, observed)
	}
}

// TestStartTickerContextCancelJoins pins the ticker lifecycle: cancelling
// the tick context exits the goroutine even when the poll interval never
// fires, and the returned channel closes so the caller can join it.
func TestStartTickerContextCancelJoins(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	ops := &fakeTickOps{injectTick: time.Hour, tickTimeout: time.Second}
	done := StartTicker(&fakeTickTree{}, &fakeTickDurable{}, ops, ctx, "s1")
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("StartTicker did not exit after ctx cancel")
	}
}
