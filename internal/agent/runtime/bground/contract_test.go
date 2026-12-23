package bground

import (
	"context"
	"database/sql"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchlife"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchmeta"
	"github.com/PHPCraftdream/rush/internal/session"
	sessionbatchread "github.com/PHPCraftdream/rush/internal/session/batch/sessionbatchread"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

// Contract tests for the moved await worker, the interrupt poll, the
// pending-inject helpers and the call-result recorder. Each test names the
// production revert it pins.

func batchRow(nodeID, root, parent, kind, taskKind, state, toolCall string) db.BatchNode {
	n := db.BatchNode{NodeID: nodeID, RootID: root, OwnerSessionID: "s", Kind: kind, State: state, HostID: "h1"}
	if parent != "" {
		n.ParentID = sql.NullString{String: parent, Valid: true}
	}
	if taskKind != "" {
		n.TaskKind = sql.NullString{String: taskKind, Valid: true}
	}
	if toolCall != "" {
		n.ToolCallID = sql.NullString{String: toolCall, Valid: true}
	}
	return n
}

// twoRootRows: root r1 (call-1) with a running task, a finished task and a
// structural batch child; root r2 (call-2) with one running task.
func twoRootRows() []db.BatchNode {
	return []db.BatchNode{
		batchRow("r1", "r1", "", "batch", "", "running", "call-1"),
		batchRow("t1", "r1", "r1", "task", "bash", "running", ""),
		batchRow("t2", "r1", "r1", "task", "bash", "completed", ""),
		batchRow("b1", "r1", "r1", "batch", "", "running", ""),
		batchRow("r2", "r2", "", "batch", "", "running", "call-2"),
		batchRow("u1", "r2", "r2", "task", "grep", "running", ""),
	}
}

// mutableSource is a live source whose rows the test can change mid-wait; the
// level read answers only the asked root, like the real query.
type mutableSource struct {
	mu   sync.Mutex
	rows []db.BatchNode
}

func (s *mutableSource) set(rows []db.BatchNode) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rows = rows
}

func (s *mutableSource) BatchLiveNodesForOwners(context.Context, []string) ([]db.BatchNode, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]db.BatchNode(nil), s.rows...), nil
}

func (s *mutableSource) BatchLevelNodes(_ context.Context, p db.BatchLevelNodesParams) ([]db.BatchNode, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []db.BatchNode
	for _, n := range s.rows {
		if n.RootID == p.RootID {
			out = append(out, n)
		}
	}
	return out, nil
}

var _ sessionbatchread.BatchLiveSource = (*mutableSource)(nil)

func readerOver(src sessionbatchread.BatchLiveSource) *session.BatchLiveReader {
	r := session.NewBatchLiveReader(src, "datadir")
	r.IsOwnHost = func(string) bool { return true }
	return r
}

// Revert: drop the `|| mode == ""` default in BatchAwaitNotifyModes -> a valid
// but empty notify stays "" instead of "all".
func TestBatchAwaitNotifyModesEmptyValidNotifyDefaultsToAll(t *testing.T) {
	ref := session.BatchLiveRef{OwnerSessionID: "s", RootID: "a"}
	levels := sessionbatchread.BatchCapturedLevels{Roots: []sessionbatchread.BatchLevelResult{
		level(ref, sql.NullString{String: "", Valid: true}),
	}}
	require.Equal(t, "all", BatchAwaitNotifyModes(levels)[ref])
}

// Revert: drop `|| level.Disappeared` from BatchAwaitWaitingRefs -> a root
// whose level vanished is skipped silently instead of failing the read.
func TestBatchAwaitWaitingRefsDisappearedLevelErrors(t *testing.T) {
	src := &fakeBatchLiveSource{liveRows: waitingRefRows(), levelRows: []db.BatchNode{}}
	_, err := BatchAwaitWaitingRefs(context.Background(), newWaitingRefsReader(src), "s")
	require.EqualError(t, err, "batch level read incomplete")
}

// Revert: drop the nil-reader guard in BatchWorkerAwait -> the wait runs on a
// nil reader and the bounded context expires instead of the refusal.
func TestBatchWorkerAwaitNilLiveReaderRefusedWithinTheBound(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := BatchWorkerAwait(ctx, "s", "any", 0, BatchWorkerAwaitDeps{})
	require.EqualError(t, err, "batch live reader unavailable")
}

// Revert (any one): Blocked dropped, TimedOut dropped, a terminal task or a
// structural batch listed as waiting, the foreign root's children listed under
// every unit, the tool call id dropped, or the wait cap ignored (the 5s bound
// would then expire against the 40 minute default).
func TestBatchWorkerAwaitTimeoutListsTheRemainingTasksPerRoot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	src := &mutableSource{rows: twoRootRows()}
	res, err := BatchWorkerAwait(ctx, "s", "all", 0, BatchWorkerAwaitDeps{
		Live:         readerOver(src),
		PollInterval: 10 * time.Millisecond,
		WaitCap:      60 * time.Millisecond,
	})
	require.NoError(t, err)
	require.Equal(t, "all", res.Mode)
	require.True(t, res.Blocked, "a worker's wait blocks inside the tool call")
	require.True(t, res.TimedOut)
	require.Zero(t, res.FinishedCount)
	got := map[string]string{}
	for _, ref := range res.WaitingFor {
		got[ref.BatchRootID+"/"+ref.BatchNodeID] = ref.ToolName + "@" + ref.ToolCallID
	}
	require.Len(t, res.WaitingFor, 2, "one entry per running task, none for the finished task or the structural batch")
	require.Equal(t, map[string]string{"r1/t1": "bash@call-1", "r2/u1": "grep@call-2"}, got)
}

// Revert: pass nil Hints to the await worker -> only the poll could wake the
// wait and the 1h poll never does: the 5s cap times out instead of finishing.
func TestBatchWorkerAwaitHintWakesTheWaitAndCountsTheFinishedRoot(t *testing.T) {
	src := &mutableSource{rows: []db.BatchNode{
		batchRow("r1", "r1", "", "batch", "", "running", "call-1"),
		batchRow("t1", "r1", "r1", "task", "bash", "running", ""),
	}}
	hintCh := make(chan struct{})
	initial := make(chan struct{})
	var once sync.Once
	deps := BatchWorkerAwaitDeps{
		Live:         readerOver(src),
		Hints:        func() (<-chan struct{}, func()) { return hintCh, func() {} },
		PollInterval: time.Hour,
		WaitCap:      5 * time.Second,
		HeldQuestions: func(context.Context) ([]batchlife.BatchHeldQuestionRoute, error) {
			once.Do(func() { close(initial) })
			return nil, nil
		},
	}
	type result struct {
		blocked, timedOut bool
		finished          int
		waiting           int
		err               error
	}
	done := make(chan result, 1)
	go func() {
		res, err := BatchWorkerAwait(context.Background(), "s", "all", 0, deps)
		done <- result{res.Blocked, res.TimedOut, res.FinishedCount, len(res.WaitingFor), err}
	}()
	select {
	case <-initial:
	case <-time.After(5 * time.Second):
		t.Fatal("the initial evaluation never ran")
	}
	src.set([]db.BatchNode{
		batchRow("r1", "r1", "", "batch", "", "completed", "call-1"),
		batchRow("t1", "r1", "r1", "task", "bash", "completed", ""),
	})
	select {
	case hintCh <- struct{}{}:
	case <-time.After(2 * time.Second):
		t.Fatal("the await worker never consumed the hint channel")
	}
	select {
	case got := <-done:
		require.NoError(t, got.err)
		require.True(t, got.blocked)
		require.False(t, got.timedOut, "a hint-driven finish is not a timeout")
		require.Equal(t, 1, got.finished)
		require.Zero(t, got.waiting)
	case <-time.After(5 * time.Second):
		t.Fatal("the wait did not finish after the hint")
	}
}

// Revert: drop PollInterval from the await params -> the default 1s poll
// would notice the change only after the 400ms cap: timed out instead of
// finished.
func TestBatchWorkerAwaitPollNoticesAChangeBeforeTheCap(t *testing.T) {
	src := &mutableSource{rows: []db.BatchNode{
		batchRow("r1", "r1", "", "batch", "", "running", "call-1"),
		batchRow("t1", "r1", "r1", "task", "bash", "running", ""),
	}}
	initial := make(chan struct{})
	var once sync.Once
	deps := BatchWorkerAwaitDeps{
		Live:         readerOver(src),
		PollInterval: 10 * time.Millisecond,
		WaitCap:      400 * time.Millisecond,
		HeldQuestions: func(context.Context) ([]batchlife.BatchHeldQuestionRoute, error) {
			once.Do(func() { close(initial) })
			return nil, nil
		},
	}
	type result struct {
		timedOut bool
		finished int
		err      error
	}
	done := make(chan result, 1)
	go func() {
		res, err := BatchWorkerAwait(context.Background(), "s", "all", 0, deps)
		done <- result{res.TimedOut, res.FinishedCount, err}
	}()
	select {
	case <-initial:
	case <-time.After(5 * time.Second):
		t.Fatal("the initial evaluation never ran")
	}
	src.set([]db.BatchNode{
		batchRow("r1", "r1", "", "batch", "", "completed", "call-1"),
		batchRow("t1", "r1", "r1", "task", "bash", "completed", ""),
	})
	select {
	case got := <-done:
		require.NoError(t, got.err)
		require.False(t, got.timedOut)
		require.Equal(t, 1, got.finished)
	case <-time.After(5 * time.Second):
		t.Fatal("the wait did not return")
	}
}

// Revert: drop MaxWaitBounds from the await params -> the bound message names
// the default ceiling instead of the injected one.
func TestBatchWorkerAwaitPassesTheInjectedWaitBounds(t *testing.T) {
	src := &mutableSource{rows: twoRootRows()}
	_, err := BatchWorkerAwait(context.Background(), "s", "all", 5, BatchWorkerAwaitDeps{
		Live:           readerOver(src),
		MinWaitSeconds: 1,
		MaxWaitBounds:  3,
	})
	require.EqualError(t, err, "max_wait_seconds must be between 1 and 3, or omitted")
}

// Revert: poll an external interrupt for a session that is not externally
// driven but is idle -> the tick is observed.
func TestPollExternalInterruptNonDriverIdleSessionSkips(t *testing.T) {
	p := &fakeInterruptPollPort{external: false, busy: false, fired: true, messageID: "m1"}
	id, err := PollExternalInterrupt(context.Background(), p, "s", nil)
	require.NoError(t, err)
	require.Empty(t, id)
	require.False(t, p.observed)
	require.False(t, p.clearedSleep)
}

// ctxInjectPort records, per write, whether the context it was handed was
// already cancelled and whether it carried a deadline.
type ctxInjectPort struct {
	msg         message.Message
	created     coresession.PendingInject
	getErr      error
	createCtx   error
	getCtx      error
	reconCtx    error
	hasDeadline bool
}

func (p *ctxInjectPort) GetMessage(ctx context.Context, _, _ string) (message.Message, error) {
	p.getCtx = ctx.Err()
	_, p.hasDeadline = ctx.Deadline()
	return p.msg, p.getErr
}

func (p *ctxInjectPort) CreatePendingInject(ctx context.Context, inject coresession.PendingInject) error {
	p.createCtx = ctx.Err()
	_, p.hasDeadline = ctx.Deadline()
	p.created = inject
	return nil
}

func (p *ctxInjectPort) ReconcileInterruptInjectEnqueue(ctx context.Context, _ coresession.PendingInject, _ string) error {
	p.reconCtx = ctx.Err()
	_, p.hasDeadline = ctx.Deadline()
	return nil
}

func cancelled() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

// Revert: drop WithoutCancel from RecreatePendingInjectRow -> a cancelled
// caller context reaches the writes and fails them.
func TestRecreatePendingInjectRowWritesOnADetachedBoundedContext(t *testing.T) {
	p := &ctxInjectPort{msg: message.Message{Parts: []message.ContentPart{message.TextContent{Text: "hello"}}}}
	require.NoError(t, RecreatePendingInjectRow(cancelled(), p, PendingInjectRetry{InjectID: "old", SessionID: "s", ExistingMessageID: "m"}))
	require.NoError(t, p.getCtx, "the message read must not inherit the caller's cancellation")
	require.NoError(t, p.createCtx, "the row write must not inherit the caller's cancellation")
	require.True(t, p.hasDeadline, "the recovery writes are bounded")
	require.Equal(t, "hello", p.created.Content, "the row carries the message text")
	require.Equal(t, "m", p.created.MessageID)
	require.NotEqual(t, "old", p.created.ID, "a fresh id avoids the UNIQUE constraint")
	require.True(t, p.created.Interrupt)
}

// Revert: drop WithoutCancel from RestorePendingInjectRow, or build the row
// from the id alone.
func TestRestorePendingInjectRowKeepsTheWholeRowOnADetachedContext(t *testing.T) {
	p := &ctxInjectPort{}
	row := coresession.PendingInject{ID: "same", SessionID: "s", MessageID: "m", Content: "text", Interrupt: true, CreatedAt: 42}
	require.NoError(t, RestorePendingInjectRow(cancelled(), p, &row))
	require.NoError(t, p.createCtx)
	require.True(t, p.hasDeadline)
	require.Equal(t, row, p.created, "the exact consumed row is put back, FIFO position included")
}

// Revert: drop WithoutCancel from ReconcileInterruptInjectEnqueue.
func TestReconcileInterruptInjectEnqueueRunsOnADetachedBoundedContext(t *testing.T) {
	p := &ctxInjectPort{}
	require.NoError(t, ReconcileInterruptInjectEnqueue(cancelled(), p, coresession.PendingInject{ID: "p"}, "key"))
	require.NoError(t, p.reconCtx)
	require.True(t, p.hasDeadline)
}

// Revert: BeginCall keeps the seal / the id / the id set / the generation.
func TestCallResultRecorderBeginCallResetsEverything(t *testing.T) {
	r := NewCallResultRecorder()
	r.Capture()("first")
	r.Seal()
	r.BeginCall()
	require.Empty(t, r.Resolve(), "the id is cleared")
	require.Empty(t, r.IDs(), "the id set is cleared")
	r.Capture()("second")
	require.Equal(t, "second", r.Resolve(), "a new call is no longer sealed")
	require.True(t, r.Owns("second"))
}

// Revert: accept an empty id / a stale generation in Capture.
func TestCallResultRecorderCaptureIgnoresEmptyAndStaleIDs(t *testing.T) {
	r := NewCallResultRecorder()
	r.Capture()("")
	require.Empty(t, r.IDs(), "an empty id is never recorded")
	stale := r.Capture()
	r.BeginCall()
	stale("old")
	require.Empty(t, r.IDs())
	require.Empty(t, r.Resolve())
	r.Capture()("fresh")
	require.Equal(t, "fresh", r.Resolve())
}

// Revert: return the live id map from IDs, or let RecordConfirmed take an
// empty id.
func TestCallResultRecorderIDsIsACopyAndConfirmedRejectsEmpty(t *testing.T) {
	r := NewCallResultRecorder()
	r.RecordConfirmed("a")
	ids := r.IDs()
	ids["intruder"] = struct{}{}
	require.False(t, r.Owns("intruder"), "mutating the returned map must not touch the recorder")
	r.RecordConfirmed("")
	require.Equal(t, "a", r.Resolve())
	require.Len(t, r.IDs(), 1)
}

func TestAwaitIdleSecondsUsesTrackerAndClamps(t *testing.T) {
	now := time.Now()
	batchmeta.NoteJobStarted("idle-tracked", now.Add(-100*time.Second))
	batchmeta.NoteJobOutput("idle-tracked", now.Add(-10*time.Second))
	batchmeta.NoteJobStarted("idle-silent", now.Add(-50*time.Second))
	batchmeta.NoteJobStarted("idle-future", now.Add(time.Hour))
	t.Cleanup(func() {
		batchmeta.ForgetJobProgress("idle-tracked")
		batchmeta.ForgetJobProgress("idle-silent")
		batchmeta.ForgetJobProgress("idle-future")
	})
	if got, ok := awaitIdleSeconds("idle-tracked", now.Add(-100*time.Second)); !ok || got < 8 || got > 20 {
		t.Fatalf("tracked idle = %d, %v, want ok and ~10", got, ok)
	}
	if got, ok := awaitIdleSeconds("idle-silent", now.Add(-50*time.Second)); !ok || got < 49 || got > 60 {
		t.Fatalf("silent tracked idle = %d, %v, want ok and ~50", got, ok)
	}
	if got, ok := awaitIdleSeconds("idle-untracked", now.Add(-50*time.Second)); ok || got != 0 {
		t.Fatalf("untracked idle = %d, %v, want unobserved (no age fallback)", got, ok)
	}
	if got, ok := awaitIdleSeconds("idle-zero", time.Time{}); ok || got != 0 {
		t.Fatalf("zero started idle = %d, %v, want unobserved", got, ok)
	}
	if got, ok := awaitIdleSeconds("idle-future", now.Add(time.Hour)); !ok || got != 0 {
		t.Fatalf("future started idle = %d, %v, want ok and clamped 0", got, ok)
	}
}

// settlingSource lists its live rows once, then settles them: later live reads
// no longer name the root.
type settlingSource struct {
	*mutableSource
	settled []db.BatchNode
	lists   atomic.Int32
}

func (s *settlingSource) BatchLiveNodesForOwners(ctx context.Context, owners []string) ([]db.BatchNode, error) {
	if s.lists.Add(1) > 1 {
		return nil, nil
	}
	rows, err := s.mutableSource.BatchLiveNodesForOwners(ctx, owners)
	s.set(s.settled)
	return rows, err
}

// Revert: assign the retaken capture instead of captured.Extend(it) -> the
// root that settled meanwhile is dropped and the wait refuses "nothing is
// running".
func TestBatchWorkerAwaitRetakeKeepsARootThatSettledMeanwhile(t *testing.T) {
	src := &settlingSource{
		mutableSource: &mutableSource{rows: []db.BatchNode{
			batchRow("r1", "r1", "", "batch", "", "running", "call-1"),
			batchRow("t1", "r1", "r1", "task", "bash", "running", ""),
		}},
		settled: []db.BatchNode{
			batchRow("r1", "r1", "", "batch", "", "completed", "call-1"),
			batchRow("t1", "r1", "r1", "task", "bash", "completed", ""),
		},
	}
	reader := readerOver(src)
	var probes atomic.Int32
	reader.IsOwnHost = func(string) bool { return false }
	reader.ProbeHost = func(string, string) (sessionhosts.HostLockStatus, error) {
		if probes.Add(1) == 1 {
			return session.HostStatusUnknown, nil // the first capture is incomplete
		}
		return session.HostStatusAlive, nil
	}
	res, err := BatchWorkerAwait(context.Background(), "s", "all", 0, BatchWorkerAwaitDeps{
		Live:         reader,
		PollInterval: 10 * time.Millisecond,
		WaitCap:      2 * time.Second,
	})
	require.NoError(t, err)
	require.False(t, res.TimedOut)
	require.Equal(t, 1, res.FinishedCount)
}
