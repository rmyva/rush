package sessionbatch

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	session "github.com/PHPCraftdream/rush/internal/session/service"

	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

// A purged root takes its runner checkpoint with it; checkpoints are rootless
// (no cascade), so without the explicit delete they outlive every batch.
func TestBatchRetentionPurgesRunnerCheckpointAtomically(t *testing.T) {
	a, _, conn, _, ctx := r9Stores(t)
	snap := batchStoreTestReserve(t, a, ctx)
	_, err := conn.ExecContext(ctx, `UPDATE batch_nodes SET state='completed',updated_at=1 WHERE root_id=?`, snap.Root.RootID)
	require.NoError(t, err)
	root, err := a.Read(ctx, "owner", snap.Root.RootID)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `INSERT INTO batch_runner_checkpoints(host_id,runner_id,sequence,event_type,final,created_at,updated_at) VALUES(?,?,1,'finished',1,1,1)`, root.Root.HostID, root.Root.RunnerID)
	require.NoError(t, err)
	purged, err := a.BatchPurgeExpired(ctx, 50)
	require.NoError(t, err)
	require.EqualValues(t, 1, purged)
	var remaining int
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_runner_checkpoints WHERE host_id=? AND runner_id=?`, root.Root.HostID, root.Root.RunnerID).Scan(&remaining))
	require.Zero(t, remaining)
}

func TestR9RetentionWholeRootsDebtLiveDelegation(t *testing.T) {
	for _, scenario := range []string{"idle", "pending", "starting", "running", "cancelling", "delivery", "debt", "cli-debt", "cli-announced-debt", "child-live", "child-debt", "child-notice", "recent"} {
		t.Run(scenario, func(t *testing.T) {
			a, _, conn, _, ctx := r9Stores(t)
			snap := batchStoreTestReserve(t, a, ctx)
			control, err := a.CreateControl(ctx, "owner", "host", snap.Root.RootID, snap.Nodes[1].NodeID)
			require.NoError(t, err)
			require.NoError(t, a.AnswerControl(ctx, db.AnswerBatchControlRequestParams{RequestID: control.RequestID, OwnerSessionID: "owner", HostID: "host", RootID: control.RootID, NodeID: control.NodeID, AnswerCode: "accepted", AnswerSequence: sql.NullInt64{Int64: 1, Valid: true}, AnsweredAt: sql.NullInt64{Int64: 1, Valid: true}}))
			messages := message.NewService(db.New(conn))
			history, err := messages.Create(ctx, "owner", message.CreateMessageParams{Role: message.Assistant, Parts: []message.ContentPart{message.TextContent{Text: "unrelated history"}}})
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "UPDATE batch_nodes SET state='completed',updated_at=1")
			require.NoError(t, err)
			switch scenario {
			case "pending", "starting", "running", "cancelling":
				_, err = conn.ExecContext(ctx, "UPDATE batch_nodes SET state=? WHERE node_id=?", scenario, snap.Nodes[2].NodeID)
			case "recent":
				_, err = conn.ExecContext(ctx, "UPDATE batch_nodes SET updated_at=1000 WHERE node_id=?", snap.Nodes[2].NodeID)
			case "delivery", "debt":
				delivery, wake := "pending", 0
				if scenario == "debt" {
					delivery, wake = "done", 1
				}
				_, err = conn.ExecContext(ctx, `UPDATE batch_nodes SET notice_selected=1,notice_kind='task',notice_state='completed',notice_cause='',notice_sequence=1,notice_ordinal=0,delivery=?,wake=?,notice_message_id=? WHERE node_id=?`, delivery, wake, history.ID, snap.Nodes[2].NodeID)
			case "cli-debt", "cli-announced-debt":
				// A CLI-origin root: nothing but the live CLI ever settles its
				// debt, and an unannounced root's debt is invisible to every
				// reader, so only the unannounced one expires with age.
				_, err = conn.ExecContext(ctx, `UPDATE batch_nodes SET origin_cli=1 WHERE root_id=?`, snap.Root.RootID)
				require.NoError(t, err)
				if scenario == "cli-announced-debt" {
					_, err = conn.ExecContext(ctx, `UPDATE batch_nodes SET announced=1,announce_message_id=? WHERE node_id=?`, history.ID, snap.Root.RootID)
					require.NoError(t, err)
				}
				_, err = conn.ExecContext(ctx, `UPDATE batch_nodes SET notice_selected=1,notice_kind='task',notice_state='completed',notice_cause='',notice_sequence=1,notice_ordinal=0,delivery='pending',wake=1,notice_message_id=? WHERE node_id=?`, history.ID, snap.Nodes[2].NodeID)
			case "child-live", "child-debt", "child-notice":
				require.NoError(t, seedSession(ctx, db.New(conn), "child"))
				_, err = conn.ExecContext(ctx, "UPDATE batch_nodes SET child_session_id='child' WHERE node_id=?", snap.Nodes[1].NodeID)
				require.NoError(t, err)
				if scenario == "child-notice" {
					_, err = db.New(conn).InsertSessionNotice(ctx, db.InsertSessionNoticeParams{Owner: "child", Kind: "question", Text: "help", Wake: 1, CreatedAt: 1, UpdatedAt: 1})
				} else {
					p := batchStoreTestReservation()
					p.Owner = "child"
					res, e := a.Reserve(ctx, p)
					require.NoError(t, e)
					if scenario == "child-debt" {
						_, err = conn.ExecContext(ctx, `UPDATE batch_nodes SET state='completed',notice_selected=1,notice_kind='root',notice_state='completed',notice_cause='',notice_sequence=1,notice_ordinal=0,delivery='done',wake=1 WHERE node_id=?`, res.Snapshot.Root.RootID)
					}
				}
			}
			require.NoError(t, err)
			count, err := a.BatchCountExpired(ctx, 100)
			require.NoError(t, err)
			want := int64(0)
			if scenario == "idle" || scenario == "cli-debt" {
				want = 1
			}
			require.Equal(t, want, count)
			purged, err := a.BatchPurgeExpired(ctx, 100)
			require.NoError(t, err)
			require.Equal(t, count, purged)
			_, err = a.Read(ctx, "owner", snap.Root.RootID)
			if want == 1 {
				require.ErrorIs(t, err, sql.ErrNoRows)
				_, err = a.BatchReadControl(ctx, BatchControlTarget{"owner", "host", control.RootID, control.NodeID}, control.RequestID)
				require.ErrorIs(t, err, ErrBatchControlStale)
			} else {
				require.NoError(t, err)
			}
			got, err := messages.Get(ctx, history.ID)
			require.NoError(t, err)
			require.Equal(t, history.ID, got.ID)
		})
	}
}

// A CLI root is never announced, so its unconsumed completion is inert (no
// reader sees it) and only the live CLI settles it. When the CLI dies first, the
// debt must not keep the row forever: it expires with age like a settled root.
func TestR9RetentionUnannouncedCLIDebtExpiresWithAge(t *testing.T) {
	a, _, conn, _, ctx := r9Stores(t)
	runner, executor, runCtx := commitHookRunner(t, NewBatchCommitHook(a, session.BatchCommitIdentity{Host: "host", Runner: "runner", Owner: "owner"}))
	batch := commitHookSubmit(t, runCtx, runner, "cli-retention", jobbatch.OneItem(jobbatch.TaskSpec{Kind: "retention"}), "batch-cli:retention")
	attempt := commitHookAccept(t, runCtx, runner, executor, nil)
	commitHookFinish(t, runCtx, runner, attempt, jobbatch.Result{State: jobbatch.StateCompleted})
	commitHookWait(t, runCtx, batch)
	root := "cli-retention"
	var children int
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_nodes WHERE root_id=?`, root).Scan(&children))
	require.Equal(t, 2, children)
	var pending, announced int
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_nodes WHERE root_id=? AND notice_selected=1 AND wake=1 AND delivery='pending'`, root).Scan(&pending))
	require.Equal(t, 1, pending)
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT announced FROM batch_nodes WHERE node_id=root_id AND root_id=?`, root).Scan(&announced))
	require.Zero(t, announced, "a CLI root is never announced")
	count, err := a.BatchCountExpired(ctx, 0)
	require.NoError(t, err)
	require.Zero(t, count, "debt younger than the cutoff is protected by age")
	count, err = a.BatchCountExpired(ctx, 1<<62)
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	purged, err := a.BatchPurgeExpired(ctx, 1<<62)
	require.NoError(t, err)
	require.EqualValues(t, 1, purged, "purge counts delegations, like BatchCountExpired")
}

func TestR9OwnerCascade(t *testing.T) {
	a, _, conn, _, ctx := r9Stores(t)
	snap := batchStoreTestReserve(t, a, ctx)
	_, err := a.CreateControl(ctx, "owner", "host", snap.Root.RootID, snap.Nodes[1].NodeID)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, "DELETE FROM sessions WHERE id='owner'")
	require.NoError(t, err)
	for _, table := range []string{"batch_nodes", "batch_control_requests"} {
		var count int
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT count(*) FROM "+table).Scan(&count))
		require.Zero(t, count)
	}
}

// The retention sweep runs in every rush process on a timer; a pass with
// nothing to purge must not take the write lock, or every process sharing the
// database queues behind the scan (the batch-fault exit-70 storm).
func TestBatchPurgeExpiredWithoutCandidatesNeverTakesWriteLock(t *testing.T) {
	a, b, _, _, ctx := r9Stores(t)
	tx, err := b.writer.BeginTx(ctx, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	_, err = tx.ExecContext(ctx, "UPDATE batch_nodes SET root_sequence = root_sequence WHERE 0")
	require.NoError(t, err, "the second connection now holds the SQLite write lock")
	callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	purged, err := a.BatchPurgeExpired(callCtx, 1<<62)
	require.NoError(t, err, "a pass without candidates must not wait for the write lock")
	require.Zero(t, purged)
}

// A candidate found by the lock-free scan is re-checked under the writer:
// a root that became live in between is never deleted.
func TestPurgeRetentionCandidatesRechecksUnderWriter(t *testing.T) {
	a, _, conn, _, ctx := r9Stores(t)
	snap := batchStoreTestReserve(t, a, ctx)
	_, err := conn.ExecContext(ctx, `UPDATE batch_nodes SET state='completed',updated_at=1 WHERE root_id=?`, snap.Root.RootID)
	require.NoError(t, err)
	candidates, err := db.New(conn).BatchRetentionRoots(ctx, db.BatchRetentionRootsParams{Cutoff: 50, OnlyRootID: ""})
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	_, err = conn.ExecContext(ctx, `UPDATE batch_nodes SET state='running' WHERE node_id=? AND root_id=?`, snap.Nodes[2].NodeID, snap.Root.RootID)
	require.NoError(t, err)
	purged, err := a.purgeRetentionCandidates(ctx, 50, candidates, time.Time{})
	require.NoError(t, err)
	require.Zero(t, purged, "a root that became live after the scan is kept")
	var remaining int
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_nodes WHERE root_id=?`, snap.Root.RootID).Scan(&remaining))
	require.NotZero(t, remaining)
}

func seedExpiredRoots(t *testing.T, a *BatchStore, conn *sql.DB, ctx context.Context, n int) {
	t.Helper()
	for i := range n {
		p := batchStoreTestReservation()
		p.ToolCallID, p.InputHash = fmt.Sprintf("call-%d", i), fmt.Sprintf("hash-%d", i)
		_, err := a.Reserve(ctx, p)
		require.NoError(t, err)
	}
	_, err := conn.ExecContext(ctx, `UPDATE batch_nodes SET state='completed',updated_at=1`)
	require.NoError(t, err)
}

// The purge is chunked: the write lock is free between chunks, so another
// process's write succeeds instead of waiting out BusyTimeout. With a zero
// chunk budget every root is its own transaction.
// Revert: make the chunk loop in purgeRetentionChunk never stop early
// (`if false && time.Since(...)`) -> one chunk, the hook runs once.
func TestPurgeRetentionReleasesWriterBetweenChunks(t *testing.T) {
	a, b, conn, _, ctx := r9Stores(t)
	const roots = 6
	seedExpiredRoots(t, a, conn, ctx, roots)
	oldBudget, oldPause, oldHook := retentionChunkBudget, retentionChunkPause, retentionAfterChunk
	t.Cleanup(func() { retentionChunkBudget, retentionChunkPause, retentionAfterChunk = oldBudget, oldPause, oldHook })
	retentionChunkBudget, retentionChunkPause = 0, 0
	var chunks int
	retentionAfterChunk = func() {
		chunks++
		started := time.Now()
		_, err := b.writer.ExecContext(ctx, `UPDATE sessions SET title = title WHERE id = 'owner'`)
		require.NoError(t, err, "a writer outside the purge is not blocked between chunks")
		require.Less(t, time.Since(started), time.Second)
	}
	purged, err := a.BatchPurgeExpired(ctx, 50)
	require.NoError(t, err)
	require.Equal(t, roots, chunks, "one transaction per root with a zero chunk budget")
	require.EqualValues(t, roots, purged, "every root is deleted")
	var left int
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_nodes`).Scan(&left))
	require.Zero(t, left)
}

// A pass with a spent budget or a cancelled context stops between chunks; what
// committed stays committed and the next pass finishes the work.
// Revert: drop the deadline check in purgeRetentionCandidates -> the first
// call purges everything and the "partial" assertion fails.
func TestPurgeRetentionStopsAtBudgetAndResumes(t *testing.T) {
	a, _, conn, _, ctx := r9Stores(t)
	const roots = 5
	seedExpiredRoots(t, a, conn, ctx, roots)
	oldBudget, oldPause := retentionChunkBudget, retentionChunkPause
	t.Cleanup(func() { retentionChunkBudget, retentionChunkPause = oldBudget, oldPause })
	retentionChunkBudget, retentionChunkPause = 0, 0
	first, err := a.BatchPurgeExpiredWithin(ctx, 50, time.Nanosecond)
	require.NoError(t, err)
	require.EqualValues(t, 1, first, "the first chunk always commits, then the spent budget stops the pass")
	var left int
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_nodes WHERE node_id = root_id`).Scan(&left))
	require.Greater(t, left, 0, "partial: a spent budget leaves roots for the next pass")
	second, err := a.BatchPurgeExpired(ctx, 50)
	require.NoError(t, err)
	require.EqualValues(t, roots, first+second)
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_nodes`).Scan(&left))
	require.Zero(t, left)
}
