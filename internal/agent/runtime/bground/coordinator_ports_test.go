package bground

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchcore"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchlife"
	"github.com/PHPCraftdream/rush/internal/session"
	sessionbatchread "github.com/PHPCraftdream/rush/internal/session/batch/sessionbatchread"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/db/dbtest"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

// Focused behavioral tests for the moved await/interrupt/inject/stop-owner
// helpers (newly exported child APIs). Written but NOT executed here (task
// forbids go test in this lane); the equivalent root-package white-box tests
// remain unchanged.

func level(ref session.BatchLiveRef, notify sql.NullString) sessionbatchread.BatchLevelResult {
	return sessionbatchread.BatchLevelResult{Ref: ref, Node: sessionbatchread.BatchLiveNode{Ref: ref, Notify: notify}}
}

func TestBatchAwaitNotifyModesDefaultsToAll(t *testing.T) {
	refA := session.BatchLiveRef{OwnerSessionID: "s", RootID: "a"}
	refB := session.BatchLiveRef{OwnerSessionID: "s", RootID: "b"}
	levels := sessionbatchread.BatchCapturedLevels{Roots: []sessionbatchread.BatchLevelResult{
		level(refA, sql.NullString{}),
		level(refB, sql.NullString{String: "each", Valid: true}),
	}}
	modes := BatchAwaitNotifyModes(levels)
	require.Equal(t, "all", modes[refA], "unset/empty notify defaults to all")
	require.Equal(t, "each", modes[refB], "valid notify passes through")
}

func TestBatchWorkerAwaitNilLiveReaderRefused(t *testing.T) {
	_, err := BatchWorkerAwait(context.Background(), "s", "any", 0, BatchWorkerAwaitDeps{})
	require.EqualError(t, err, "batch live reader unavailable")
}

func TestBatchWorkerAwaitHooksAndHeldQuestionGate(t *testing.T) {
	// The full wait loop through BatchWorkerAwait with a usable fake-backed
	// live reader (fakeBatchLiveSource + NewBatchLiveReader, host alive):
	// one live root with a running task keeps the wait alive. The hint
	// channel and the held-question route holder are both controlled by the
	// test; the poll arm is parked at 1h so the unbuffered hint send is the
	// ONLY ready wake source — no racey select between ready channels.
	var routeMu sync.Mutex
	routes := []batchlife.BatchHeldQuestionRoute{}
	setRoutes := func(r []batchlife.BatchHeldQuestionRoute) {
		routeMu.Lock()
		defer routeMu.Unlock()
		routes = r
	}
	snapshotRoutes := func() []batchlife.BatchHeldQuestionRoute {
		routeMu.Lock()
		defer routeMu.Unlock()
		return routes
	}
	var evtMu sync.Mutex
	var events []string
	appendEvent := func(name string) {
		evtMu.Lock()
		defer evtMu.Unlock()
		events = append(events, name)
	}
	// Only the FIRST completed level read belongs in the ordering log: the
	// initialReadComplete barrier closes before the HeldQuestions callback
	// returns, so later ordinary level refreshes may race the main
	// goroutine's snapshot and must not be recorded.
	var firstLevelReadOnce sync.Once
	hintCh := make(chan struct{}) // unbuffered: send = synchronous handshake
	hintsStopped := make(chan struct{})
	// initialReadComplete closes only after the FIRST HeldQuestions callback
	// has captured its (empty) result snapshot: arming the held route before
	// this event could otherwise let the initial evaluation refuse instead
	// of exercising the mid-wait gate.
	var initialReadOnce sync.Once
	initialReadComplete := make(chan struct{})
	rows := waitingRefRows()
	deps := BatchWorkerAwaitDeps{
		Live: newWaitingRefsReader(&fakeBatchLiveSource{
			liveRows: rows, levelRows: rows,
			onLevel: func() { firstLevelReadOnce.Do(func() { appendEvent("level-read") }) },
		}),
		Hints: func() (<-chan struct{}, func()) {
			return hintCh, func() { close(hintsStopped) }
		},
		CaptureHook: func(sessionID, mode string) { appendEvent("capture-hook") },
		// Park the poll arm; the 5s wait cap is the only other wake source.
		PollInterval: time.Hour,
		WaitCap:      5 * time.Second,
		HeldQuestions: func(context.Context) ([]batchlife.BatchHeldQuestionRoute, error) {
			result := snapshotRoutes()
			appendEvent("question-read")
			initialReadOnce.Do(func() { close(initialReadComplete) })
			return result, nil
		},
	}
	done := make(chan error, 1)
	start := time.Now()
	go func() {
		_, err := BatchWorkerAwait(context.Background(), "s", "all", 0, deps)
		done <- err
	}()
	// The initial (level-triggered) evaluate must have run AND its empty
	// snapshot captured (not merely the counter incremented) before the held
	// route is armed: capture hook once, held-question read once, no refusal
	// with an empty route set.
	select {
	case <-initialReadComplete:
	case <-time.After(5 * time.Second):
		t.Fatal("the held-question read never ran for the initial evaluation")
	}
	// initialReadComplete is a barrier: by the time it closes, the initial
	// evaluation's capture pipeline (level read -> capture hook -> held
	// read) has fully run, so the ordering log is final and can be asserted
	// directly. Only capture-pipeline events belong in this ordering log;
	// held-question reads are recorded in events but excluded here.
	evtMu.Lock()
	ordering := make([]string, 0, len(events))
	questionReadCount := 0
	for _, e := range events {
		switch e {
		case "level-read", "capture-hook":
			ordering = append(ordering, e)
		case "question-read":
			questionReadCount++
		}
	}
	evtMu.Unlock()
	require.Equal(t, []string{"level-read", "capture-hook"}, ordering,
		"first complete level read must precede the capture hook, exactly once each")
	require.EqualValues(t, 1, questionReadCount,
		"exactly one held-question read for the initial evaluation before arming the route")
	select {
	case err := <-done:
		t.Fatalf("empty route set must not refuse the wait; got %v", err)
	default:
	}
	// Arm the refusal and wake the wait with a hint: mid-wait, well before
	// the 5s cap — the refusal must not be a timeout report.
	setRoutes([]batchlife.BatchHeldQuestionRoute{{NoticeID: 1, ChildSessionID: "child-1", NodeID: "n1", Token: 7, Depth: 1, Sequence: 3, Question: "continue?"}})
	hintCh <- struct{}{}
	var err error
	waitUntil(t, 2*time.Second, func() bool {
		select {
		case err = <-done:
			return true
		default:
			return false
		}
	})
	require.ErrorIs(t, err, batchlife.ErrBatchAwaitHeldQuestion)
	require.Contains(t, err.Error(), `held at batch node n1`)
	require.Contains(t, err.Error(), "child-1")
	require.Less(t, time.Since(start), 5*time.Second, "refusal must break the wait before the wait cap")
	evtMu.Lock()
	totalQuestionReads := 0
	for _, e := range events {
		if e == "question-read" {
			totalQuestionReads++
		}
	}
	evtMu.Unlock()
	require.EqualValues(t, 2, totalQuestionReads,
		"exactly two reads: the initial empty evaluation plus the hint-triggered read that observed the held route and broke the wait")
	select {
	case <-hintsStopped:
	default:
		t.Fatal("hint subscription must be stopped when the wait breaks")
	}
}

// waitUntil polls cond every 10ms until it holds or the timeout elapses
// (test-fatal). Deterministic substitute for sleeps.
func waitUntil(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition not reached within timeout")
}

func TestPollExternalInterruptNotExternalOrBusySkips(t *testing.T) {
	p := &fakeInterruptPollPort{external: false, busy: true}
	id, err := PollExternalInterrupt(context.Background(), p, "s", nil)
	require.NoError(t, err)
	require.Empty(t, id)
	require.False(t, p.observed)
	p.external, p.busy = true, true
	id, err = PollExternalInterrupt(context.Background(), p, "s", nil)
	require.NoError(t, err)
	require.Empty(t, id)
	require.False(t, p.observed, "busy session must not observe the tick")
}

func TestPollExternalInterruptFiresWakeAndBump(t *testing.T) {
	p := &fakeInterruptPollPort{external: true, fired: true, messageID: "m1"}
	id, err := PollExternalInterrupt(context.Background(), p, "s", func() error { return nil })
	require.NoError(t, err)
	require.Equal(t, "m1", id)
	require.True(t, p.observed)
	require.Equal(t, "s", p.observedSession)
	require.True(t, p.clearedSleep)
	require.Equal(t, "s", p.bumped)
	require.True(t, p.tickTimeoutUsed > 0 && p.tickTimeoutUsed <= 10*time.Second,
		"tick context must carry the port's 10s deadline")
}

func TestPollExternalInterruptNoFireKeepsSleep(t *testing.T) {
	p := &fakeInterruptPollPort{external: true}
	id, err := PollExternalInterrupt(context.Background(), p, "s", nil)
	require.NoError(t, err)
	require.Empty(t, id)
	require.True(t, p.observed)
	require.False(t, p.clearedSleep, "no fired interrupt must not clear the arbiter sleep")
	require.Empty(t, p.bumped)
}

type fakeInterruptPollPort struct {
	external, busy  bool
	fired           bool
	messageID       string
	observed        bool
	observedSession string
	clearedSleep    bool
	bumped          string
	tickTimeoutUsed time.Duration
}

func (f *fakeInterruptPollPort) IsExternalDriver(sessionID string) bool { return f.external }
func (f *fakeInterruptPollPort) IsSessionBusy(sessionID string) bool    { return f.busy }
func (f *fakeInterruptPollPort) HandleInterruptTickObserved(ctx context.Context, sessionID string, observeDelivery func(string), beforeDelivery func() error) (bool, error) {
	f.observed = true
	f.observedSession = sessionID
	if dl, ok := ctx.Deadline(); ok {
		f.tickTimeoutUsed = time.Until(dl)
	}
	if f.fired && observeDelivery != nil {
		observeDelivery(f.messageID)
	}
	return f.fired, nil
}
func (f *fakeInterruptPollPort) ClearSleepAll(sessionID string) { f.clearedSleep = true }
func (f *fakeInterruptPollPort) BumpHint(sessionID string)      { f.bumped = sessionID }
func (f *fakeInterruptPollPort) TickTimeout() time.Duration     { return 10 * time.Second }

func TestRecreatePendingInjectRowBuildsRow(t *testing.T) {
	p := &fakePendingInjectPort{msg: message.Message{}}
	err := RecreatePendingInjectRow(context.Background(), p, PendingInjectRetry{InjectID: "inj", SessionID: "s", ExistingMessageID: "m"})
	require.NoError(t, err)
	require.Equal(t, "m", p.created.MessageID)
	require.Equal(t, "s", p.created.SessionID)
	require.True(t, p.created.Interrupt)
	require.NotEmpty(t, p.created.ID, "new UNIQUE-safe ID generated")
	require.NotEqual(t, "inj", p.created.ID)
}

func TestRecreatePendingInjectRowGetErrorWrapped(t *testing.T) {
	p := &fakePendingInjectPort{getErr: errors.New("boom")}
	err := RecreatePendingInjectRow(context.Background(), p, PendingInjectRetry{ExistingMessageID: "m"})
	require.Error(t, err)
	require.Contains(t, err.Error(), "could not get message for recreation")
	require.Zero(t, p.createCalls)
}

func TestRecreatePendingInjectRowCreateErrorWrapped(t *testing.T) {
	p := &fakePendingInjectPort{msg: message.Message{}, createErr: errors.New("locked")}
	err := RecreatePendingInjectRow(context.Background(), p, PendingInjectRetry{})
	require.Error(t, err)
	require.Contains(t, err.Error(), "failed to recreate pending_injects row")
}

func TestRestorePendingInjectRowKeepsIdentity(t *testing.T) {
	p := &fakePendingInjectPort{}
	pi := &coresession.PendingInject{ID: "same", SessionID: "s"}
	require.NoError(t, RestorePendingInjectRow(context.Background(), p, pi))
	require.Equal(t, 1, p.createCalls)
	require.Equal(t, "same", p.created.ID, "retry idempotence: exact row put back")
}

func TestRestorePendingInjectRowErrorWrapped(t *testing.T) {
	p := &fakePendingInjectPort{createErr: errors.New("nope")}
	err := RestorePendingInjectRow(context.Background(), p, &coresession.PendingInject{ID: "same"})
	require.Error(t, err)
	require.Contains(t, err.Error(), "failed to restore pending_injects row")
}

func TestReconcileInterruptInjectEnqueueForwards(t *testing.T) {
	p := &fakePendingInjectPort{}
	pi := coresession.PendingInject{ID: "p"}
	require.NoError(t, ReconcileInterruptInjectEnqueue(context.Background(), p, pi, "key"))
	require.Equal(t, pi, p.reconciled, "pending inject row forwarded by value, identity fields intact")
	require.Equal(t, "key", p.reconcileKey)
}

func TestReconcileInterruptInjectEnqueueError(t *testing.T) {
	p := &fakePendingInjectPort{reconcileErr: errors.New("lost race")}
	err := ReconcileInterruptInjectEnqueue(context.Background(), p, coresession.PendingInject{}, "key")
	require.EqualError(t, err, "lost race")
}

type fakePendingInjectPort struct {
	msg          message.Message
	getErr       error
	createErr    error
	created      coresession.PendingInject
	createCalls  int
	reconciled   coresession.PendingInject
	reconcileKey string
	reconcileErr error
}

func (f *fakePendingInjectPort) GetMessage(ctx context.Context, _, id string) (message.Message, error) {
	return f.msg, f.getErr
}

func (f *fakePendingInjectPort) CreatePendingInject(ctx context.Context, inject coresession.PendingInject) error {
	f.created = inject
	f.createCalls++
	return f.createErr
}

func (f *fakePendingInjectPort) ReconcileInterruptInjectEnqueue(ctx context.Context, pi coresession.PendingInject, key string) error {
	f.reconciled = pi
	f.reconcileKey = key
	return f.reconcileErr
}

func TestStopBatchOwnersNilStoreNoop(t *testing.T) {
	require.NotPanics(t, func() {
		StopBatchOwners(batchStopFakePort{}, []string{"r1"})
	})
}

func TestStopBatchOwnersStoreErrorNoExecutorStops(t *testing.T) {
	// A REAL sqlite db (dbtest.OpenFK, production pragmas) with no tables:
	// the fence read errors on the missing batch_nodes table; the moved
	// body must log-and-return without consulting the runner.
	store, err := dbtest.OpenFK(t.TempDir() + "/stopfence.db")
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	r := &fakeRunner{}
	p := batchStopFakePort{store: session.NewBatchStore(store), runner: r}
	require.NotPanics(t, func() {
		StopBatchOwners(p, []string{"r1"})
	})
	require.Empty(t, r.stopped, "failed fence must not issue executor stops")
}

type batchStopFakePort struct {
	store  *session.BatchStore
	runner *fakeRunner
}

func (f batchStopFakePort) StopOwnersStore() *session.BatchStore { return f.store }
func (f batchStopFakePort) RuntimeRunner() (batchcore.RunnerHandle, string) {
	return f.runner, "local"
}

// fakeRunner implements batchcore.RunnerHandle; Stop records the call.
type fakeRunner struct{ stopped []string }

func (f *fakeRunner) Submit(ctx context.Context, req jobbatch.SubmitRequest) (jobbatch.ID, error) {
	return "", nil
}

func (f *fakeRunner) Stop(ctx context.Context, id jobbatch.ID) error {
	f.stopped = append(f.stopped, string(id))
	return nil
}

// ---- BatchAwaitWaitingRefs (fake session.BatchLiveSource) ----

// fakeBatchLiveSource implements sessionbatchread.BatchLiveSource with
// canned rows/errors; session.NewBatchLiveReader wraps it. IsOwnHost is
// overridden to report every host alive so reads complete deterministically.
type fakeBatchLiveSource struct {
	liveRows  []db.BatchNode
	liveErr   error
	levelRows []db.BatchNode
	levelErr  error
	// onLevel, when set, fires synchronously at the end of each completed
	// BatchLevelNodes call (test-observed ordering hook).
	onLevel func()
}

func (f *fakeBatchLiveSource) BatchLiveNodesForOwners(ctx context.Context, owners []string) ([]db.BatchNode, error) {
	return f.liveRows, f.liveErr
}

func (f *fakeBatchLiveSource) BatchLevelNodes(ctx context.Context, p db.BatchLevelNodesParams) ([]db.BatchNode, error) {
	rows, err := f.levelRows, f.levelErr
	if err == nil && f.onLevel != nil {
		f.onLevel()
	}
	return rows, err
}

func waitingRefRows() []db.BatchNode {
	root := db.BatchNode{NodeID: "r1", RootID: "r1", OwnerSessionID: "s", Kind: "batch", HostID: "h1", State: "running", ToolCallID: sql.NullString{String: "call-1", Valid: true}}
	running := db.BatchNode{NodeID: "t1", RootID: "r1", OwnerSessionID: "s", ParentID: sql.NullString{String: "r1", Valid: true}, Kind: "task", TaskKind: sql.NullString{String: "bash", Valid: true}, State: "running", HostID: "h1"}
	done := db.BatchNode{NodeID: "t2", RootID: "r1", OwnerSessionID: "s", ParentID: sql.NullString{String: "r1", Valid: true}, Kind: "task", TaskKind: sql.NullString{String: "bash", Valid: true}, State: "completed", HostID: "h1"}
	structural := db.BatchNode{NodeID: "b1", RootID: "r1", OwnerSessionID: "s", ParentID: sql.NullString{String: "r1", Valid: true}, Kind: "batch", State: "running", HostID: "h1"}
	return []db.BatchNode{root, running, done, structural}
}

func newWaitingRefsReader(src *fakeBatchLiveSource) *session.BatchLiveReader {
	r := session.NewBatchLiveReader(src, "datadir")
	r.IsOwnHost = func(string) bool { return true }
	return r
}

func TestBatchAwaitWaitingRefsLiveNonterminalTaskOnly(t *testing.T) {
	rows := waitingRefRows()
	src := &fakeBatchLiveSource{liveRows: rows, levelRows: rows}
	ref, err := BatchAwaitWaitingRefs(context.Background(), newWaitingRefsReader(src), "s")
	require.NoError(t, err)
	require.Len(t, ref, 1, "terminal task and structural batch excluded")
	require.Equal(t, "bash", ref[0].ToolName)
	require.Equal(t, "call-1", ref[0].ToolCallID, "tool_call_id comes from the root row")
	require.Equal(t, "r1", ref[0].BatchRootID)
	require.Equal(t, "t1", ref[0].BatchNodeID)
	require.GreaterOrEqual(t, ref[0].AgeSeconds, int64(0))
}

func TestBatchAwaitWaitingRefsIncompleteCaptureErrors(t *testing.T) {
	src := &fakeBatchLiveSource{liveErr: errors.New("capture down")}
	_, err := BatchAwaitWaitingRefs(context.Background(), newWaitingRefsReader(src), "s")
	require.EqualError(t, err, "batch live-work capture incomplete")
}

func TestBatchAwaitWaitingRefsIncompleteLevelErrors(t *testing.T) {
	src := &fakeBatchLiveSource{liveRows: waitingRefRows(), levelRows: waitingRefRows(), levelErr: errors.New("level down")}
	_, err := BatchAwaitWaitingRefs(context.Background(), newWaitingRefsReader(src), "s")
	require.EqualError(t, err, "batch level read incomplete")
}
