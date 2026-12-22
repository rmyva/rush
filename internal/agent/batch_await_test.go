package agent

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchflow"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	sessionnotice "github.com/PHPCraftdream/rush/internal/session/state/sessionnotice"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

// batchAwaitSource is the agent-test fake of session.BatchLiveSource: one
// in-memory projection whose reads the test mutates between hints.
type batchAwaitSource struct {
	mu         sync.Mutex
	roots      []db.BatchNode
	levels     map[string][]db.BatchNode
	failOwners bool
	queried    []string
}

func (s *batchAwaitSource) BatchLiveNodesForOwners(ctx context.Context, owners []string) ([]db.BatchNode, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failOwners {
		return nil, errors.New("injected owners failure")
	}
	return append([]db.BatchNode(nil), s.roots...), nil
}

func (s *batchAwaitSource) BatchLevelNodes(ctx context.Context, p db.BatchLevelNodesParams) ([]db.BatchNode, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.queried = append(s.queried, p.RootID)
	return append([]db.BatchNode(nil), s.levels[p.RootID]...), nil
}

func batchAwaitNull(s string) sql.NullString { return sql.NullString{String: s, Valid: true} }

func batchAwaitNode(owner, root, node, parent, kind, state string) db.BatchNode {
	n := db.BatchNode{
		NodeID: node, RootID: root, OwnerSessionID: owner, Kind: kind, State: state,
		HostID: "host", ToolCallID: batchAwaitNull("call-" + root),
	}
	if node == root {
		n.Notify = batchAwaitNull(batchflow.BatchNotifyAll)
	}
	if parent != "" {
		n.ParentID = batchAwaitNull(parent)
		n.Ordinal = 1
	}
	return n
}

// batchAwaitHarness wires the fake source into the R10a reader plus the
// await params with a test-controlled hint channel.
type batchAwaitHarness struct {
	t        *testing.T
	src      *batchAwaitSource
	rd       *session.BatchLiveReader
	hint     chan struct{}
	captured session.BatchCapturedRoots
	notify   map[string]string
	mu       sync.Mutex
	calls    int
	session  string
}

func newBatchAwaitHarness(t *testing.T, roots ...db.BatchNode) *batchAwaitHarness {
	h := &batchAwaitHarness{
		t:       t,
		src:     &batchAwaitSource{roots: roots, levels: map[string][]db.BatchNode{}},
		hint:    make(chan struct{}, 64),
		notify:  map[string]string{},
		session: "s1",
	}
	h.rd = session.NewBatchLiveReader(h.src, t.TempDir())
	h.rd.IsOwnHost = func(string) bool { return false }
	h.rd.ProbeHost = func(string, string) (sessionhosts.HostLockStatus, error) {
		return session.HostStatusAlive, nil
	}
	return h
}

func (h *batchAwaitHarness) setLevel(root string, rows ...db.BatchNode) {
	h.src.mu.Lock()
	defer h.src.mu.Unlock()
	h.src.levels[root] = rows
}

func (h *batchAwaitHarness) evalCalls() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.calls
}

func (h *batchAwaitHarness) params(mode string, maxWait int) batchflow.BatchAwaitParams {
	return batchflow.BatchAwaitParams{
		Mode: mode, MaxWaitSeconds: maxWait,
		Capture: func(ctx context.Context) session.BatchCapturedRoots {
			h.captured = h.rd.BatchCaptured(ctx, []string{h.session})
			return h.captured
		},
		Levels: func(ctx context.Context) session.BatchCapturedLevels {
			h.mu.Lock()
			h.calls++
			h.mu.Unlock()
			return h.rd.BatchCapturedLevel(ctx, h.captured)
		},
		Hints: func() (<-chan struct{}, func()) { return h.hint, func() {} },
		NotifyModeOf: func(ref session.BatchLiveRef) string {
			if h.notify[ref.RootID] == "each" {
				return "each"
			}
			return "all"
		},
		PollInterval: time.Hour, // hints only, unless a test overrides it
		WaitCap:      2 * time.Second,
	}
}

func (h *batchAwaitHarness) fireHint() {
	select {
	case h.hint <- struct{}{}:
	default:
	}
}

const batchAwaitOwner = "s1"

func batchAwaitRootRow(root, state string) db.BatchNode {
	return batchAwaitNode(batchAwaitOwner, root, root, "", "batch", state)
}

func batchAwaitChildRow(root, node, state string) db.BatchNode {
	return batchAwaitNode(batchAwaitOwner, root, node, root, "task", state)
}

// TestBatchAwaitNotifyEachStoredRootMode is the AGENT half of the
// notify-each check: the stored root's Notify value flows through the
// production glue batchAwaitNotifyModes. The evaluation half (ChildFinished
// settling) is white-box coverage in runtime/batch/batchflow
// (TestBatchAwaitNotifyEachChildFinished). The end-to-end half here drives the
// real batchflow.BatchAwaitWorker with injected capture/levels/mode hooks.
func TestBatchAwaitNotifyEachStoredRootMode(t *testing.T) {
	root := batchAwaitRootRow("each-root", "running")
	root.Notify = batchAwaitNull("each")
	h := newBatchAwaitHarness(t, root)
	h.setLevel("each-root", root, batchAwaitChildRow("each-root", "each-root.1", "running"))
	levels := h.rd.BatchCapturedLevel(context.Background(), h.rd.BatchCaptured(context.Background(), []string{h.session}))
	ref := session.BatchLiveRef{OwnerSessionID: h.session, RootID: "each-root"}
	require.Equal(t, "each", batchAwaitNotifyModes(levels)[ref])

	// End-to-end: the stored each-mode root flows through the injected hooks
	// into the real worker; the running child holds the root in Remaining
	// until the child completes. The WORKER mode stays "any" (the worker only
	// knows any/all); the notify mode "each" reaches it separately through
	// NotifyModeOf, fed here from the production glue batchAwaitNotifyModes
	// over the live levels so the composed test catches glue regressions.
	// The worker is called synchronously with a small WaitCap: first while
	// the child is still running (deterministic timeout), then again after
	// the child completes (deterministic immediate return).
	p := h.params("any", 0)
	p.WaitCap = 50 * time.Millisecond
	p.NotifyModeOf = func(r session.BatchLiveRef) string {
		lv := h.rd.BatchCapturedLevel(context.Background(), h.captured)
		return batchAwaitNotifyModes(lv)[r]
	}
	res, err := batchflow.BatchAwaitWorker(context.Background(), p)
	require.NoError(t, err)
	require.True(t, res.TimedOut)
	require.Len(t, res.Remaining, 1)
	require.Equal(t, ref, res.Remaining[0].Ref)
	require.False(t, res.Remaining[0].ChildFinished)
	require.Empty(t, res.Finished)

	h.setLevel("each-root", root, batchAwaitChildRow("each-root", "each-root.1", "completed"))
	res, err = batchflow.BatchAwaitWorker(context.Background(), p)
	require.NoError(t, err)
	require.False(t, res.TimedOut)
	require.Equal(t, "any", res.Mode)
	require.Len(t, res.Finished, 1)
	require.Equal(t, ref, res.Finished[0].Ref)
	require.True(t, res.Finished[0].ChildFinished)
	require.Empty(t, res.Remaining)
}

func TestBatchAwaitAnyFirstUnit(t *testing.T) {
	t.Parallel()
	a, b := "r1", "r2"
	h := newBatchAwaitHarness(t, batchAwaitRootRow(a, "running"), batchAwaitRootRow(b, "running"))
	h.setLevel(a, batchAwaitRootRow(a, "running"), batchAwaitChildRow(a, a+".1", "running"))
	h.setLevel(b, batchAwaitRootRow(b, "running"))
	done := make(chan batchflow.BatchAwaitResult, 1)
	errCh := make(chan error, 1)
	go func() {
		res, err := batchflow.BatchAwaitWorker(context.Background(), h.params("any", 0))
		done <- res
		errCh <- err
	}()
	h.setLevel(a, batchAwaitRootRow(a, "completed"))
	h.fireHint()
	res := <-done
	require.NoError(t, <-errCh)
	require.False(t, res.TimedOut)
	require.Equal(t, "any", res.Mode)
	require.Len(t, res.Finished, 1)
	require.Equal(t, a, res.Finished[0].Ref.RootID)
	require.Len(t, res.Remaining, 1)
	require.GreaterOrEqual(t, h.evalCalls(), 1, "evaluated at entry")
}

func TestBatchAwaitAllWaitsForBothRoots(t *testing.T) {
	t.Parallel()
	a, b := "r1", "r2"
	h := newBatchAwaitHarness(t, batchAwaitRootRow(a, "running"), batchAwaitRootRow(b, "running"))
	h.setLevel(a, batchAwaitRootRow(a, "running"))
	h.setLevel(b, batchAwaitRootRow(b, "running"))
	type outcome struct {
		res batchflow.BatchAwaitResult
		err error
	}
	out := make(chan outcome, 1)
	go func() {
		res, err := batchflow.BatchAwaitWorker(context.Background(), h.params("all", 0))
		out <- outcome{res, err}
	}()
	h.setLevel(a, batchAwaitRootRow(a, "completed"))
	h.fireHint()
	select {
	case o := <-out:
		t.Fatalf("all returned after one root: %+v %v", o.res, o.err)
	default:
	}
	h.setLevel(b, batchAwaitRootRow(b, "completed"))
	h.fireHint()
	o := <-out
	require.NoError(t, o.err)
	require.False(t, o.res.TimedOut)
	require.Empty(t, o.res.Remaining)
	require.Len(t, o.res.Finished, 2)
}

func TestBatchAwaitRefusalWhenNothingCaptured(t *testing.T) {
	t.Parallel()
	h := newBatchAwaitHarness(t)
	_, err := batchflow.BatchAwaitWorker(context.Background(), h.params("any", 0))
	require.ErrorContains(t, err, "nothing is running; continue or finish")
}

func TestBatchAwaitIncompleteZeroCaptureWaits(t *testing.T) {
	t.Parallel()
	h := newBatchAwaitHarness(t)
	h.src.mu.Lock()
	h.src.failOwners = true
	h.src.mu.Unlock()
	p := h.params("any", 0)
	p.WaitCap = 20 * time.Millisecond
	res, err := batchflow.BatchAwaitWorker(context.Background(), p)
	require.ErrorContains(t, err, "injected owners failure",
		"a store that never answers ends the wait with its error, not the refusal")
	require.False(t, res.TimedOut)
	require.Empty(t, res.Finished)
	require.Empty(t, res.Remaining)
}

func TestBatchAwaitIncompleteReadRemovesNothing(t *testing.T) {
	t.Parallel()
	a := "r1"
	h := newBatchAwaitHarness(t, batchAwaitRootRow(a, "running"))
	// Owner-mismatched rows make the level read incomplete without a
	// disappearance, so the root must NOT settle.
	h.setLevel(a, batchAwaitNode("other", a, a, "", "batch", "running"))
	p := h.params("any", 0)
	p.WaitCap = 20 * time.Millisecond
	res, err := batchflow.BatchAwaitWorker(context.Background(), p)
	require.NoError(t, err)
	require.True(t, res.TimedOut)
	require.Empty(t, res.Finished, "incomplete read removes nothing")
	require.Len(t, res.Remaining, 1)
}

func TestBatchAwaitTimeoutReportsRemaining(t *testing.T) {
	t.Parallel()
	a := "r1"
	h := newBatchAwaitHarness(t, batchAwaitRootRow(a, "running"))
	h.setLevel(a, batchAwaitRootRow(a, "running"))
	p := h.params("any", 0)
	p.WaitCap = 20 * time.Millisecond
	res, err := batchflow.BatchAwaitWorker(context.Background(), p)
	require.NoError(t, err, "timeout reports remaining without an error")
	require.True(t, res.TimedOut)
	require.Len(t, res.Remaining, 1)
}

func TestBatchAwaitMaxWaitBounds(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		maxWait int
		wantErr string
	}{
		{10, "max_wait_seconds must be between"},
		{30000, "max_wait_seconds must be between"},
		{60, "nothing is running"},
		{21600, "nothing is running"},
		{0, "nothing is running"},
	} {
		h := newBatchAwaitHarness(t)
		_, err := batchflow.BatchAwaitWorker(context.Background(), h.params("any", tc.maxWait))
		require.ErrorContains(t, err, tc.wantErr, "max_wait=%d", tc.maxWait)
	}
	// Injected bounds are validated like the defaults.
	h := newBatchAwaitHarness(t)
	p := h.params("any", 5)
	p.MinWaitSeconds, p.MaxWaitBounds = 10, 20
	_, err := batchflow.BatchAwaitWorker(context.Background(), p)
	require.ErrorContains(t, err, "max_wait_seconds must be between")
}

func TestBatchAwaitContextCancel(t *testing.T) {
	t.Parallel()
	a := "r1"
	h := newBatchAwaitHarness(t, batchAwaitRootRow(a, "running"))
	h.setLevel(a, batchAwaitRootRow(a, "running"))
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		_, err := batchflow.BatchAwaitWorker(ctx, h.params("any", 0))
		errCh <- err
	}()
	cancel()
	select {
	case err := <-errCh:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("cancel did not unblock the wait")
	}
}

func TestBatchAwaitNewRootAfterCaptureExcluded(t *testing.T) {
	t.Parallel()
	a := "r1"
	h := newBatchAwaitHarness(t, batchAwaitRootRow(a, "running"))
	h.setLevel(a, batchAwaitRootRow(a, "running"))
	go func() {
		h.fireHint()
	}()
	res, err := batchflow.BatchAwaitWorker(context.Background(), h.params("any", 0))
	require.NoError(t, err)
	// A second root became visible in the owners read only after capture.
	h.src.mu.Lock()
	defer h.src.mu.Unlock()
	require.NotContains(t, h.src.queried, "r2", "levels never reread uncaptured refs")
	for _, unit := range append(res.Finished, res.Remaining...) {
		require.Equal(t, a, unit.Ref.RootID, "result units are captured roots only")
	}
}

func TestBatchAwaitAllRequiresRootsNotChildren(t *testing.T) {
	t.Parallel()
	a := "r1"
	h := newBatchAwaitHarness(t, batchAwaitRootRow(a, "running"))
	h.setLevel(a, batchAwaitRootRow(a, "running"), batchAwaitChildRow(a, a+".1", "completed"))
	p := h.params("all", 0)
	p.WaitCap = 20 * time.Millisecond
	res, err := batchflow.BatchAwaitWorker(context.Background(), p)
	require.NoError(t, err)
	require.True(t, res.TimedOut, "child settlement must not finish ALL")
	require.Empty(t, res.Finished)
	require.Len(t, res.Remaining, 1)
}

// ALL under NotifyEach: a terminal direct child is the root's first await
// unit for ANY, but it must not finish ALL while the root itself is live.
func TestBatchAwaitAllNotifyEachChildDoesNotFinish(t *testing.T) {
	t.Parallel()
	a := "r1"
	h := newBatchAwaitHarness(t, batchAwaitRootRow(a, "running"))
	h.setLevel(a, batchAwaitRootRow(a, "running"), batchAwaitChildRow(a, a+".1", "completed"))
	h.notify[a] = "each"
	p := h.params("all", 0)
	p.WaitCap = 20 * time.Millisecond
	res, err := batchflow.BatchAwaitWorker(context.Background(), p)
	require.NoError(t, err)
	require.True(t, res.TimedOut, "a settled child alone must not finish ALL under NotifyEach")
	require.Empty(t, res.Finished)
	require.Len(t, res.Remaining, 1)
	require.True(t, res.Remaining[0].ChildFinished, "the child settlement is still reported")

	h.setLevel(a, batchAwaitRootRow(a, "completed"), batchAwaitChildRow(a, a+".1", "completed"))
	p = h.params("all", 0)
	res, err = batchflow.BatchAwaitWorker(context.Background(), p)
	require.NoError(t, err)
	require.False(t, res.TimedOut)
	require.Len(t, res.Finished, 1)
	require.False(t, res.Finished[0].ChildFinished)
}

func TestBatchAwaitNotifyEachLaterChildVisible(t *testing.T) {
	t.Parallel()
	a := "r1"
	h := newBatchAwaitHarness(t, batchAwaitRootRow(a, "running"))
	h.setLevel(a, batchAwaitRootRow(a, "running"))
	h.notify[a] = "each"
	type outcome struct {
		res batchflow.BatchAwaitResult
		err error
	}
	out := make(chan outcome, 1)
	go func() {
		res, err := batchflow.BatchAwaitWorker(context.Background(), h.params("any", 0))
		out <- outcome{res, err}
	}()
	// A later Add appends a direct child that is already terminal.
	h.setLevel(a, batchAwaitRootRow(a, "running"), batchAwaitChildRow(a, a+".1", "completed"))
	h.fireHint()
	o := <-out
	require.NoError(t, o.err)
	require.False(t, o.res.TimedOut)
	require.Len(t, o.res.Finished, 1)
	require.True(t, o.res.Finished[0].ChildFinished)
	require.Equal(t, "call-"+a, o.res.Finished[0].ToolCallID)
}

func TestBatchAwaitDisappearedNeverFinished(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"any", "all"} {
		a := "r1"
		h := newBatchAwaitHarness(t, batchAwaitRootRow(a, "running"))
		// A complete read whose root row is gone means disappearance.
		h.setLevel(a, batchAwaitChildRow(a, a+".1", "completed"))
		res, err := batchflow.BatchAwaitWorker(context.Background(), h.params(mode, 0))
		require.NoError(t, err)
		require.False(t, res.TimedOut, "disappearance breaks the wait immediately")
		require.Empty(t, res.Finished, "a disappeared root is never finished")
		require.Len(t, res.Remaining, 1)
		require.True(t, res.Remaining[0].Disappeared)
	}
}

func TestBatchAwaitNoLostWakeBetweenCaptureAndWait(t *testing.T) {
	t.Parallel()
	a := "r1"
	h := newBatchAwaitHarness(t, batchAwaitRootRow(a, "running"))
	h.setLevel(a, batchAwaitRootRow(a, "completed"))
	// No hint is ever sent; the initial evaluation must catch it.
	res, err := batchflow.BatchAwaitWorker(context.Background(), h.params("any", 0))
	require.NoError(t, err)
	require.False(t, res.TimedOut)
	require.Len(t, res.Finished, 1)
	require.Equal(t, 1, h.evalCalls(), "exactly the initial evaluation")
}

func TestBatchAwaitPollFallbackTick(t *testing.T) {
	t.Parallel()
	a := "r1"
	h := newBatchAwaitHarness(t, batchAwaitRootRow(a, "running"))
	h.setLevel(a, batchAwaitRootRow(a, "completed"))
	p := h.params("any", 0)
	p.PollInterval = 5 * time.Millisecond
	res, err := batchflow.BatchAwaitWorker(context.Background(), p)
	require.NoError(t, err)
	require.False(t, res.TimedOut)
	require.Len(t, res.Finished, 1)
}

func TestBatchAwaitHintStormOneReturn(t *testing.T) {
	t.Parallel()
	a := "r1"
	h := newBatchAwaitHarness(t, batchAwaitRootRow(a, "running"))
	h.setLevel(a, batchAwaitRootRow(a, "running"))
	go func() {
		for i := 0; i < 64; i++ {
			h.fireHint()
		}
	}()
	h.setLevel(a, batchAwaitRootRow(a, "completed"))
	res, err := batchflow.BatchAwaitWorker(context.Background(), h.params("any", 0))
	require.NoError(t, err)
	require.Len(t, res.Finished, 1)
	require.Len(t, res.Remaining, 0)
	require.Less(t, h.evalCalls(), 70, "one return per call despite many hints")
}

func TestBatchAwaitModeValidation(t *testing.T) {
	t.Parallel()
	h := newBatchAwaitHarness(t, batchAwaitRootRow("r1", "running"))
	_, err := batchflow.BatchAwaitWorker(context.Background(), h.params("sometimes", 0))
	require.ErrorContains(t, err, "mode must be")
}

// batchAwaitFakes are the injected fact reads for the arbiter/scope tests.
func batchArbDeps(live session.BatchLiveResult, debt session.BatchPendingDebt, debtErr error) batchflow.BatchArbiterDeps {
	return batchflow.BatchArbiterDeps{
		Live: func(context.Context) session.BatchLiveResult { return live },
		Debt: func(context.Context) (session.BatchPendingDebt, error) { return debt, debtErr },
	}
}

func TestBatchArbiterFactsRuleOneDebt(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f, err := batchflow.ReadBatchArbiterFacts(ctx, batchArbDeps(session.BatchLiveResult{Complete: true}, session.BatchPendingDebt{}, nil))
	require.NoError(t, err)
	require.True(t, f.Complete)
	require.False(t, f.DebtPendingIncl, "empty complete read is no debt")
	f, err = batchflow.ReadBatchArbiterFacts(ctx, batchArbDeps(session.BatchLiveResult{Complete: true},
		session.BatchPendingDebt{Nodes: []session.BatchDebtNodeRef{{RootID: "r", NodeID: "n"}}}, nil))
	require.NoError(t, err)
	require.True(t, f.DebtPendingIncl)
	f, err = batchflow.ReadBatchArbiterFacts(ctx, batchArbDeps(session.BatchLiveResult{Complete: true},
		session.BatchPendingDebt{}, errors.New("debt read failed")))
	require.NoError(t, err)
	require.False(t, f.Complete)
	require.True(t, f.DebtPendingIncl, "unknown debt stays pending")
}

func TestBatchArbiterFactsLiveRoots(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	// Pending, running (held report) and Cancelling roots all stay live.
	for _, state := range []string{"pending", "running", "cancelling"} {
		live := session.BatchLiveResult{Complete: true, Tree: []session.BatchLiveNode{{
			Ref: session.BatchLiveRef{OwnerSessionID: "s1", RootID: "r1"}, State: state,
		}}}
		f, err := batchflow.ReadBatchArbiterFacts(ctx, batchArbDeps(live, session.BatchPendingDebt{}, nil))
		require.NoError(t, err, state)
		require.True(t, f.LiveRoots, state)
	}
	f, err := batchflow.ReadBatchArbiterFacts(ctx, batchArbDeps(
		session.BatchLiveResult{Complete: false}, session.BatchPendingDebt{}, nil))
	require.NoError(t, err)
	require.True(t, f.LiveRoots, "incomplete live read is conservatively live")
	f, err = batchflow.ReadBatchArbiterFacts(ctx, batchArbDeps(session.BatchLiveResult{Complete: true},
		session.BatchPendingDebt{}, nil))
	require.NoError(t, err)
	require.False(t, f.LiveRoots, "complete empty read is not live")
}

func TestBatchArbiterFactsStopIntentNotCompletion(t *testing.T) {
	t.Parallel()
	// Stop intent creates no debt row: complete reads show no debt, so rule
	// 1 gives VNone and the sleep predicate can never hold on stop alone.
	f, err := batchflow.ReadBatchArbiterFacts(context.Background(), batchArbDeps(
		session.BatchLiveResult{Complete: true}, session.BatchPendingDebt{}, nil))
	require.NoError(t, err)
	require.False(t, f.DebtPendingIncl)
	require.False(t, f.StopIntentIsNotCompletion(), "stop intent is not a completion")
	require.False(t, f.SleepHolds(true, batchflow.BatchSleepBreakers{}))
}

func TestBatchArbiterFactsCompletionOnly(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	liveRoots := session.BatchLiveResult{Complete: true, Tree: []session.BatchLiveNode{{
		Ref: session.BatchLiveRef{OwnerSessionID: "s1", RootID: "r1"}, State: "running",
	}}}
	completion := session.BatchPendingDebt{Notices: []sessionnotice.PendingNoticeDebt{{ID: 1, Kind: "task"}}}
	f, err := batchflow.ReadBatchArbiterFacts(ctx, batchArbDeps(liveRoots, completion, nil))
	require.NoError(t, err)
	require.True(t, f.CompletionOnly, "selected completion notices are completion-class")
	require.True(t, f.SleepHolds(true, batchflow.BatchSleepBreakers{}), "completion-only debt with live roots defers")
	f, err = batchflow.ReadBatchArbiterFacts(ctx, batchArbDeps(session.BatchLiveResult{Complete: true}, completion, nil))
	require.NoError(t, err)
	require.False(t, f.SleepHolds(true, batchflow.BatchSleepBreakers{}), "no live roots, no deferral")
	question := session.BatchPendingDebt{Notices: []sessionnotice.PendingNoticeDebt{{ID: 2, Kind: "child_question"}}}
	f, err = batchflow.ReadBatchArbiterFacts(ctx, batchArbDeps(liveRoots, question, nil))
	require.NoError(t, err)
	require.False(t, f.CompletionOnly, "child_question is not completion-class")
	require.False(t, f.SleepHolds(true, batchflow.BatchSleepBreakers{}))
	require.False(t, f.SleepHolds(true, batchflow.BatchSleepBreakers{QuestionDebt: true}), "question breaks sleep")
	require.False(t, f.SleepHolds(true, batchflow.BatchSleepBreakers{WakeFired: true}))
	require.False(t, f.SleepHolds(true, batchflow.BatchSleepBreakers{MaxWaitExpired: true}))
	require.False(t, f.SleepHolds(false, batchflow.BatchSleepBreakers{}), "no sleep armed, no deferral")
}

func TestBatchScopeWorkOpen(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	scope := func(live session.BatchLiveResult, debt session.BatchPendingDebt, debtErr error) batchflow.BatchScopeDeps {
		return batchflow.BatchScopeDeps{
			Live: func(context.Context) session.BatchLiveResult { return live },
			Debt: func(context.Context) (session.BatchPendingDebt, error) { return debt, debtErr },
		}
	}
	f := batchflow.ReadBatchScopeFacts(ctx, scope(session.BatchLiveResult{Complete: true, Tree: []session.BatchLiveNode{{Ref: session.BatchLiveRef{OwnerSessionID: "s1", RootID: "r1"}, State: "running"}}}, session.BatchPendingDebt{}, nil))
	require.True(t, f.WorkOpen && f.Complete)
	f = batchflow.ReadBatchScopeFacts(ctx, scope(session.BatchLiveResult{Complete: true},
		session.BatchPendingDebt{Nodes: []session.BatchDebtNodeRef{{RootID: "r", NodeID: "n"}}}, nil))
	require.True(t, f.WorkOpen, "debt alone keeps the scope open")
	f = batchflow.ReadBatchScopeFacts(ctx, scope(session.BatchLiveResult{Complete: true}, session.BatchPendingDebt{}, nil))
	require.True(t, f.Complete)
	require.False(t, f.WorkOpen, "neither live roots nor debt closes the scope")
	f = batchflow.ReadBatchScopeFacts(ctx, scope(session.BatchLiveResult{Complete: false}, session.BatchPendingDebt{}, nil))
	require.True(t, f.WorkOpen, "incomplete reads keep the scope open")
	f = batchflow.ReadBatchScopeFacts(ctx, scope(session.BatchLiveResult{Complete: true}, session.BatchPendingDebt{}, errors.New("x")))
	require.True(t, f.WorkOpen)
}

// TestBatchScopeIndependentOnceWake pins that scope lifetime (once wakes,
// completion holds) is NOT folded into WorkOpen: the batch scope fact knows
// only roots and debt, and the CLI caller combines them.
func TestBatchScopeIndependentOnceWake(t *testing.T) {
	t.Parallel()
	f := batchflow.ReadBatchScopeFacts(context.Background(), batchflow.BatchScopeDeps{
		Live: func(context.Context) session.BatchLiveResult {
			return session.BatchLiveResult{Complete: true}
		},
		Debt: func(context.Context) (session.BatchPendingDebt, error) {
			return session.BatchPendingDebt{}, nil
		},
	})
	require.True(t, f.Complete)
	require.False(t, f.WorkOpen, "an open once wake alone must not open WorkOpen")
}

// ---- merged verbatim from batch_cutover_await_c_test.go (DM4 file-cap normalization): ----

// ---- AW-a4: Mode ALL stays asleep while another captured root is live. ----

func TestAWa4AllStaysAsleepWhileOtherRootLive(t *testing.T) {
	viewLeaf := newGatedLeaf("view")
	argvLeaf := newGatedLeaf("run_command")
	env := newCutoverEnv(t, jobbatch.Limits{MaxConcurrent: 8, MaxDepth: 8, MaxNodes: 64}, viewLeaf, argvLeaf)
	releaseAllAt(t, viewLeaf, argvLeaf)
	coord := newCutoverCoordinator(t, env)
	cutoverBindFacts(t, coord, env)
	env.invokeDetached("call-a4-r", "view", viewLeaf)
	viewLeaf.waitStarted(t, "call-a4-r")
	rootR := env.rootID("call-a4-r")
	env.invokeDetached("call-a4-b", "run_command", argvLeaf)
	argvLeaf.waitStarted(t, "call-a4-b")
	rootB := env.rootID("call-a4-b")

	// The PRODUCTION top-level ALL arm: both live roots reported, sleepAll
	// set on the arbiter.
	res := armSleepAll(t, coord, env)
	require.Len(t, res.WaitingFor, 2, "both live roots reported")
	facts := readFactsON(t, coord, env)
	require.True(t, facts.Session.SleepAll, "AwaitTasks all armed the sleep")
	require.GreaterOrEqual(t, facts.Session.RunningOwnJobs, 2, "both roots live")

	// Secondary assertion: the batchflow.BatchAwaitWorker ALL mode stays asleep while
	// B is live (NotifyAll semantics over real reads). Capture BEFORE R
	// settles so both live roots are in the set.
	captured := env.capture()
	require.Len(t, captured.Refs(), 2)
	resCh := env.awaitAsync("all", captured, true, 600*time.Millisecond)

	// While B is live, root debt on R would defer with the armed-sleep
	// reason: settle R and assert the production 4b defer.
	viewLeaf.letGo("call-a4-r")
	require.Equal(t, "completed", env.rootTerminal(rootR))
	require.Eventually(t, func() bool { return env.debtExists() },
		5*time.Second, 5*time.Millisecond, "R's root debt")
	pv := coord.drainPolicy(env.ctx, env.sessionID, false)
	require.Equal(t, drainDeferred, pv.Kind)
	require.Equal(t, "sleeping until all tasks finish", pv.Reason,
		"top-level ALL defers while another root is live")

	select {
	case out := <-resCh:
		t.Logf("AW-a4 await mode=%s timedOut=%v finished=%d remaining=%d", out.Mode, out.TimedOut, out.FinishedCount, len(out.Remaining))
		require.True(t, out.TimedOut, "ALL must stay asleep while another root is live")
		require.Equal(t, 1, out.FinishedCount, "R is finished but ALL is not satisfied")
		require.Len(t, out.Remaining, 1)
		require.Equal(t, rootB, out.Remaining[0].Ref.RootID)
		require.True(t, cutoverStateLive(env.nodeState(rootB)), "the other root is untouched")
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not report its timeout")
	}

	// Settle B: the production 4b hold lifts (allow) and ALL's wait is over.
	argvLeaf.letGo("call-a4-b")
	require.Equal(t, "completed", env.rootTerminal(rootB))
	pv = coord.drainPolicy(env.ctx, env.sessionID, false)
	require.Equal(t, drainAllow, pv.Kind, "the hold lifted with the last live root")
	t.Logf("AW-a4 both settled r=%s b=%s kind=%v", env.nodeState(rootR), env.nodeState(rootB), pv.Kind)
	env.logDebtRows(t)
	env.logNodeRows(t, rootR, rootB)
}

// ---- AW-a5: a pending child-question debt breaks the armed sleep without
// settling the question. ----

func TestAWa5ChildQuestionBreaksSleepQuestionStillPending(t *testing.T) {
	leaf := newGatedLeaf("view")
	fast := &countingTool{name: "grep"}
	env := newCutoverEnv(t, jobbatch.Limits{MaxConcurrent: 8, MaxDepth: 8, MaxNodes: 64}, leaf, fast)
	releaseAllAt(t, leaf)
	coord := newCutoverCoordinator(t, env)
	cutoverBindFacts(t, coord, env)
	// A completed detached root (completion debt, delivery held) plus a live
	// root. The plain completion leaf is "grep" (admissible) because "view"
	// is the gated leaf's pinned name.
	env.invokeDetached("call-a5-done", "grep", fast)
	doneRoot := env.rootID("call-a5-done")
	require.Eventually(t, func() bool { return env.debtExists() },
		5*time.Second, 5*time.Millisecond, "completion debt after the detached root settles")
	env.invokeDetached("call-a5-live", "view", leaf)
	leaf.waitStarted(t, "call-a5-live")
	liveRoot := env.rootID("call-a5-live")

	// Arm the sleep through the PRODUCTION top-level ALL path first, so the
	// hold/break below is the production 4b.
	armSleepAll(t, coord, env)

	debt := func(context.Context) (session.BatchPendingDebt, error) {
		return env.store.BatchReactionPendingInclusiveDebtRows(env.ctx, env.sessionID)
	}
	live := func(context.Context) session.BatchLiveResult {
		return env.live.BatchLiveForOwner(env.ctx, env.sessionID)
	}
	facts, err := batchflow.ReadBatchArbiterFacts(env.ctx, batchflow.BatchArbiterDeps{Live: live, Debt: debt})
	require.NoError(t, err)
	t.Logf("AW-a5 facts before question: liveRoots=%v debt=%v completionOnly=%v",
		facts.LiveRoots, facts.DebtPendingIncl, facts.CompletionOnly)
	require.True(t, facts.LiveRoots, "the live root keeps the hold")
	require.True(t, facts.DebtPendingIncl)
	require.True(t, facts.CompletionOnly, "selected completions are completion-class")
	require.True(t, facts.SleepHolds(true, batchflow.BatchSleepBreakers{}), "rule 4b holds on completions only")
	pv := coord.drainPolicy(env.ctx, env.sessionID, false)
	require.Equal(t, drainDeferred, pv.Kind)
	require.Equal(t, "sleeping until all tasks finish", pv.Reason, "the armed sleep defers")

	// Publish the question through the PRODUCTION publisher path: the live
	// TASK CHILD's token fences the incarnation (admission assigns tokens
	// to leaves only; the root token stays 0), and BatchPublishQuestion
	// requires the token of the EXACT node -- so publish against the child
	// node id, not the root.
	var childNodeID string
	var token int64
	require.NoError(t, env.conn.QueryRowContext(env.ctx,
		`SELECT node_id, token FROM batch_nodes WHERE root_id = ?1 AND node_id != root_id AND state IN ('pending','starting','running','cancelling') ORDER BY ordinal LIMIT 1`,
		liveRoot).Scan(&childNodeID, &token))
	require.Greater(t, token, int64(0), "the live task child carries an incarnation token")
	publisher := batchCoordinatorQuestionPublisher{store: env.store}
	require.NoError(t, publisher.PublishChildQuestion(env.ctx, childagent.QuestionNotice{
		Owner: env.sessionID, ChildSessionID: "sess-child-a5", NodeID: childNodeID,
		Token: uint64(token), Depth: 1, Sequence: 1, Question: "continue?",
	}))

	facts, err = batchflow.ReadBatchArbiterFacts(env.ctx, batchflow.BatchArbiterDeps{Live: live, Debt: debt})
	require.NoError(t, err)
	t.Logf("AW-a5 facts after question: completionOnly=%v", facts.CompletionOnly)
	require.False(t, facts.CompletionOnly, "a question is not completion-class")
	require.False(t, facts.SleepHolds(true, batchflow.BatchSleepBreakers{}), "the question breaks the armed sleep")
	// Production 4b: CompletionOnly false falls through rule 4b; with no
	// other gate on the fresh fixture the launch is ADMITTED (the answer/
	// inject path would run).
	pv = coord.drainPolicy(env.ctx, env.sessionID, false)
	require.Equal(t, drainAllow, pv.Kind,
		"the question broke the sleep: one eligible launch (answer admitted)")

	// The question is NOT settled by the wake: still pending and unreacted.
	// ACCEPTANCE SEAM (round 5): the production answer path IS now asserted
	// end to end by TestAWa5AgentChildAnswerViaRunnerInject
	// (batch_answer_inject_test.go): a REAL agent-kind child parks in
	// host.Ask, the production publisher writes this durable notice, and
	// Runner.Inject(node, {"depth":d,...}) is ACCEPTED into the SAME
	// incarnation; the answered node settles completed. THIS test keeps
	// asserting the admission half: a published question breaks the armed
	// sleep and the answer launch is admitted, and the notice itself stays
	// pending/unreacted (acceptance answers the in-memory hold; the
	// durable notice is consumed only by the owner's notice pull).
	var delivery string
	var reacted int64
	require.NoError(t, env.conn.QueryRowContext(env.ctx,
		`SELECT delivery, reacted FROM session_notices WHERE owner = ?1 AND kind = ?2`,
		env.sessionID, session.NoticeKindChildQuestion).Scan(&delivery, &reacted))
	require.Equal(t, "pending", delivery)
	require.EqualValues(t, 0, reacted)
	require.True(t, cutoverStateLive(env.nodeState(liveRoot)), "the live root is untouched")
	require.Zero(t, env.asyncJobsCount())
	env.logDebtRows(t)
	env.logNodeRows(t, doneRoot, liveRoot)
}
