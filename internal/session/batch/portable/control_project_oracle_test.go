package portable

import (
	"context"
	"database/sql"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

// A real jobbatch.Runner commits through the production sessionbatch adapter
// (NewBatchCommitHook → store.Project) on database B; leaves park with real
// waiting questions (DeliverParkEvent) and the stop runs through the engine's
// own entry (Runner.Stop); ProjectStoppedRoot runs against database A seeded
// from B's PRE-stop rows plus the same D1 recorded receipt. Compared
// (normalized): per-node state, cause, control, token, attempts, notice
// selection/kind/state/cause/ordinal/counters/wake/delivery and the final
// cancel park images (phase, charged, quiesced). Host/runner ids and
// timestamps are excluded; the sequence columns are excluded because the
// engine numbers EVERY executor report its own transition (per-node
// projection sequences, root_sequence advanced per projection) while
// ProjectStoppedRoot settles the whole recorded stop in ONE transaction at
// one recorded sequence — the recorded receipt does not preserve the engine's
// per-report transition boundaries, so byte-identity there is impossible by
// construction; the outcome columns are excluded because an engine stop
// settles through the executor's dropped stale completion (no outcome) while
// D1's driverless stop preserves the recorded outcome verbatim — pinned equal
// and empty on the portable side by the unit tests. D1-only tables (control
// requests, questions, events, adoptions) and engine-only tables (checkpoints)
// are compared separately on the portable side.

type oracleExecution struct {
	id      string
	stopped chan<- string
}

func (e *oracleExecution) Stop(context.Context) error { e.stopped <- e.id; return nil }

type oracleExecutor struct {
	starts  chan jobbatch.Launch
	stopped chan string
	mu      sync.Mutex
	reports map[string]func(jobbatch.Result)
}

func (x *oracleExecutor) Start(_ context.Context, l jobbatch.Launch, report func(jobbatch.Result)) (jobbatch.Execution, error) {
	x.mu.Lock()
	x.reports[string(l.ID)] = report
	x.mu.Unlock()
	x.starts <- l
	return &oracleExecution{id: string(l.ID), stopped: x.stopped}, nil
}

func (x *oracleExecutor) report(id string, res jobbatch.Result) {
	x.mu.Lock()
	rep := x.reports[id]
	x.mu.Unlock()
	rep(res)
}

// oracleQuiesceLeaves parks each leaf the way the Y barrier demands: retire
// the suspended driver with a REAL stale completion (dropped by the engine,
// but it provides the physical-completion evidence), then deliver the
// containment Y quiescence acknowledgement (retrying is safe: a refused Y
// mutates nothing and the loop processes the queued completion first). After
// Y the leaf holds an uncharged, quiesced W question — D1's parked state —
// so the engine's stop settles it via parkCancelQuiesced with no stop
// command and no applied outcome.
func oracleQuiesceLeaves(t *testing.T, ctx context.Context, r *jobbatch.Runner,
	e *oracleExecutor, tokens map[string]int64,
) {
	t.Helper()
	for id, token := range tokens {
		e.report(id, jobbatch.Result{State: jobbatch.StateCompleted})
		var err error
		for range 100 {
			if err = r.DeliverParkEvent(ctx, jobbatch.Event{
				Type: jobbatch.EventParkAcknowledged, Node: jobbatch.ID(id), Token: uint64(token), Seq: 1,
			}); err == nil {
				break
			}
		}
		require.NoError(t, err, "park Y for %s", id)
	}
}

func oracleLiveEngine(t *testing.T) (*sql.DB, *jobbatch.Runner, *oracleExecutor, context.Context) {
	t.Helper()
	ctx := context.Background()
	conn, err := db.Connect(ctx, t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(conn)) })
	q := db.New(conn)
	for _, sid := range []string{"owner", "child"} {
		_, err = q.CreateSession(ctx, db.CreateSessionParams{ID: sid, Title: sid})
		require.NoError(t, err)
	}
	e := &oracleExecutor{
		starts: make(chan jobbatch.Launch, 8), stopped: make(chan string, 8),
		reports: map[string]func(jobbatch.Result){},
	}
	hook := sessionbatch.NewBatchCommitHook(sessionbatch.NewBatchStore(conn),
		session.BatchCommitIdentity{Host: "host-1", Runner: "runner-1", Owner: "owner"})
	rctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	t.Cleanup(cancel)
	r, err := jobbatch.NewRunner(rctx, jobbatch.RunnerConfig{
		Limits:   jobbatch.Limits{MaxConcurrent: 8, MaxDepth: 16, MaxNodes: 128},
		Executor: e, ControlTimeout: 30 * time.Second, RecordRetention: 256,
		CommitHook: hook, CommitTimeout: 30 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		// Bounded: a test that failed before draining leaves parked roots
		// and the fake executor never completes a stop, so an unbounded
		// Close would hang instead of reporting the failure.
		cctx, stop := context.WithTimeout(ctx, 10*time.Second)
		defer stop()
		_ = r.Close(cctx)
	})
	return conn, r, e, ctx
}

func oracleSubmit(t *testing.T, ctx context.Context, r *jobbatch.Runner, spec jobbatch.Spec) *jobbatch.Batch {
	t.Helper()
	b, err := r.Submit(ctx, jobbatch.SubmitRequest{Root: "root1", Spec: spec, Ref: "call-root1"})
	require.NoError(t, err)
	return b
}

// oracleParkLeaves consumes the admitted leaf starts and publishes one
// waiting question per leaf (the engine's park P edge), returning tokens.
func oracleParkLeaves(t *testing.T, ctx context.Context, r *jobbatch.Runner, e *oracleExecutor, ids []string) map[string]int64 {
	t.Helper()
	want := map[string]bool{}
	for _, id := range ids {
		want[id] = true
	}
	tokens := map[string]int64{}
	for len(tokens) < len(ids) {
		l := <-e.starts
		if want[string(l.ID)] {
			tokens[string(l.ID)] = int64(l.Token)
		}
	}
	for _, id := range ids {
		oracleWaitRecord(t, ctx, r, jobbatch.RecordStarted, id)
		require.NoError(t, r.DeliverParkEvent(ctx, jobbatch.Event{
			Type: jobbatch.EventParkPublished, Node: jobbatch.ID(id), Token: uint64(tokens[id]), Seq: 1,
		}))
	}
	return tokens
}

// oracleWaitRecord synchronizes on the Runner's published feed: the commit
// hook has durably written the transition's rows before its record
// publishes.
func oracleWaitRecord(t *testing.T, ctx context.Context, r *jobbatch.Runner,
	typ jobbatch.RecordType, id string,
) {
	t.Helper()
	for cursor := uint64(1); ; {
		page, err := r.Events(ctx, cursor)
		require.NoError(t, err)
		for _, rec := range page.Records {
			if rec.Type == typ && rec.Node == jobbatch.ID(id) {
				return
			}
		}
		if page.Final != 0 && page.Next > page.Head {
			t.Fatalf("record %s(%s) not published before Final", typ, id)
		}
		cursor = page.Next
	}
}

func oracleTask() jobbatch.Spec { return jobbatch.Spec{Task: &jobbatch.TaskSpec{Kind: "controlled"}} }

// oraclePreStop reads B's pre-stop root_sequence — the A-side fixture's —
// so both sides stamp the same settlement sequence family.
func oraclePreStop(t *testing.T, conn *sql.DB) int64 {
	t.Helper()
	var seq int64
	require.NoError(t, conn.QueryRowContext(context.Background(),
		`SELECT root_sequence FROM batch_nodes WHERE node_id = 'root1'`).Scan(&seq))
	return seq
}

// oracleSeedFixture rebuilds B's pre-stop tree on a fresh database: the
// same node ids/kinds/ordinals/tokens/attempts, waiting questions with
// route assignments and confirmed park images on the task leaves, and the
// claimed handoff adoption row — everything D1's StopParkedRoot and the
// settlement need.
func oracleSeedFixture(t *testing.T, src *sql.DB, rootSequence int64) *sql.DB {
	t.Helper()
	ctx := context.Background()
	conn, err := db.Connect(ctx, t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(conn)) })
	q := db.New(conn)
	for _, sid := range []string{"owner", "child"} {
		_, err = q.CreateSession(ctx, db.CreateSessionParams{ID: sid, Title: sid})
		require.NoError(t, err)
	}
	rows, err := src.QueryContext(ctx,
		`SELECT node_id, COALESCE(parent_id,''), kind, ordinal, token, attempts
		 FROM batch_nodes WHERE root_id = 'root1'
		 ORDER BY (parent_id IS NULL OR parent_id = '') DESC, ordinal, node_id`)
	require.NoError(t, err)
	defer rows.Close()
	type row struct {
		id, parent, kind    string
		ordinal, token, att int64
	}
	var batchRows []row
	for rows.Next() {
		var n row
		require.NoError(t, rows.Scan(&n.id, &n.parent, &n.kind, &n.ordinal, &n.token, &n.att))
		batchRows = append(batchRows, n)
	}
	require.NoError(t, rows.Err())
	for _, n := range batchRows {
		if n.kind == "task" {
			seedParkedLeaf(t, conn, q, n.id, n.parent, n.token, n.ordinal)
			_, err = conn.ExecContext(ctx,
				`UPDATE batch_nodes SET attempts = ?1 WHERE node_id = ?2`, n.att, n.id)
			require.NoError(t, err)
			continue
		}
		isRoot := n.parent == ""
		node := db.ReserveBatchNodeParams{
			NodeID: n.id, RootID: "root1", OwnerSessionID: "owner", HostID: "host-1",
			RunnerID: "runner-1", ParentID: nullStrOrEmpty(n.parent), Ordinal: n.ordinal,
			Kind: "batch", Mode: nullStr("parallel"),
			State: "running", Token: n.token, Attempts: n.att, CreatedAt: 1, UpdatedAt: 1,
		}
		if isRoot {
			node.ToolCallID = nullStr("call-root1")
			node.InputHash = nullStr("hash-root1")
			node.RootSequence = rootSequence
			node.ProjectionSequence = rootSequence
		}
		seedNode(t, q, node)
	}
	_, err = conn.ExecContext(ctx, `INSERT INTO batch_adoptions
(root_id, epoch, claim_host_id, state, dispatch_host_id, dispatch_epoch, created_at, updated_at)
VALUES ('root1', 1, '`+HandoffClaimHost+`', 'claimed', '', 0, 5, 5)`)
	require.NoError(t, err)
	return conn
}

func nullStrOrEmpty(v string) sql.NullString {
	if v == "" {
		return sql.NullString{}
	}
	return nullStr(v)
}

// oracleNodeFacts is the normalized engine-semantics surface of batch_nodes.
func oracleNodeFacts(t *testing.T, conn *sql.DB) string {
	t.Helper()
	return dumpQuery(t, conn, `SELECT node_id, kind, state, cause, control_state, control_error, control_pending, `+
		`token, attempts, notice_selected, notice_kind, notice_state, notice_cause, notice_ordinal, notice_pending, `+
		`notice_active, notice_completed, notice_failed, notice_cancelled, notice_timed_out, notice_interrupted, `+
		`notice_skipped, delivery, wake FROM batch_nodes WHERE root_id = 'root1' ORDER BY node_id`)
}

// oracleCancelFacts is the normalized final cancel-image surface.
func oracleCancelFacts(t *testing.T, conn *sql.DB) string {
	t.Helper()
	return dumpQuery(t, conn, `SELECT node_id, phase, charged, quiesced
		FROM batch_park_images WHERE kind = 'cancel' ORDER BY node_id, rowid`)
}

// P7 (review finding 3, root target): a live engine stop of a whole parked
// root, committed by the production sessionbatch adapter, produces the
// same node states, causes, counters, root notice and cancel park images
// as ProjectStoppedRoot on the same pre-stop fixture.
func TestProjectStoppedRootLiveEngineOracleRoot(t *testing.T) {
	t.Parallel()
	connB, r, e, ctx := oracleLiveEngine(t)
	spec := jobbatch.Spec{Batch: &jobbatch.BatchSpec{
		Mode:  jobbatch.ModeParallel,
		Items: []jobbatch.Spec{oracleTask(), oracleTask(), oracleTask()},
	}}
	b := oracleSubmit(t, ctx, r, spec)
	tokens := oracleParkLeaves(t, ctx, r, e, []string{"root1.1", "root1.2", "root1.3"})
	require.Len(t, tokens, 3)
	rootSeq := oraclePreStop(t, connB)
	oracleQuiesceLeaves(t, ctx, r, e, tokens)
	require.NoError(t, r.Stop(ctx, "root1"))
	_, err := b.Wait(ctx)
	require.NoError(t, err)
	connA := oracleSeedFixture(t, connB, rootSeq)
	_, err = StopParkedRoot(ctx, connA, stopReq("root1", "p7"))
	require.NoError(t, err)
	_, err = ProjectStoppedRoot(ctx, connA, stopReq("root1", "p7"))
	require.NoError(t, err)
	factsB := oracleNodeFacts(t, connB)
	require.Contains(t, factsB, "root1", "sanity: node facts must not be empty")
	require.Equal(t, 3, strings.Count(strings.TrimRight(oracleCancelFacts(t, connB), "\n"), "\n")+1, "one cancel image per leaf")
	require.Equal(t, factsB, oracleNodeFacts(t, connA))
	require.Equal(t, oracleCancelFacts(t, connB), oracleCancelFacts(t, connA))
	require.Equal(t, "released", adoptionState(t, connA, "root1"))
}

// P7b (review finding 3, subtree target): a live engine stop of an inner
// batch node's subtree matches ProjectStoppedRoot's subtree settlement —
// the target subtree settles cancelled/stop, the root and the sibling stay
// live, and NO notice is selected under the default notify='all' root.
func TestProjectStoppedRootLiveEngineOracleSubtree(t *testing.T) {
	t.Parallel()
	connB, r, e, ctx := oracleLiveEngine(t)
	mid := jobbatch.Spec{Batch: &jobbatch.BatchSpec{
		Mode:  jobbatch.ModeParallel,
		Items: []jobbatch.Spec{oracleTask(), oracleTask()},
	}}
	spec := jobbatch.Spec{Batch: &jobbatch.BatchSpec{
		Mode:  jobbatch.ModeParallel,
		Items: []jobbatch.Spec{mid, oracleTask()},
	}}
	b := oracleSubmit(t, ctx, r, spec)
	leaves := []string{"root1.1.1", "root1.1.2", "root1.2"}
	tokens := oracleParkLeaves(t, ctx, r, e, leaves)
	require.Len(t, tokens, 3)
	rootSeq := oraclePreStop(t, connB)
	oracleQuiesceLeaves(t, ctx, r, e, map[string]int64{"root1.1.1": tokens["root1.1.1"], "root1.1.2": tokens["root1.1.2"]})
	// Runner.Stop replies on the owner loop AFTER the stop transition's
	// commit hook has durably written the settled rows (scratch-verified):
	// no further synchronization is needed before the comparison.
	require.NoError(t, r.Stop(ctx, "root1.1"))
	connA := oracleSeedFixture(t, connB, rootSeq)
	_, err := StopParkedRoot(ctx, connA, stopReq("root1.1", "p7b"))
	require.NoError(t, err)
	_, err = ProjectStoppedRoot(ctx, connA, stopReq("root1.1", "p7b"))
	require.NoError(t, err)
	factsB := oracleNodeFacts(t, connB)
	require.Contains(t, factsB, "root1", "sanity: node facts must not be empty")
	require.Equal(t, 2, strings.Count(strings.TrimRight(oracleCancelFacts(t, connB), "\n"), "\n")+1, "one cancel image per target leaf")
	require.Equal(t, factsB, oracleNodeFacts(t, connA))
	require.Equal(t, oracleCancelFacts(t, connB), oracleCancelFacts(t, connA))
	require.Equal(t, "claimed", adoptionState(t, connA, "root1"))
	// Drain the engine: quiesce the live sibling, stop the whole root.
	oracleQuiesceLeaves(t, ctx, r, e, map[string]int64{"root1.2": tokens["root1.2"]})
	require.NoError(t, r.Stop(ctx, "root1"))
	_, err = b.Wait(ctx)
	require.NoError(t, err)
}
