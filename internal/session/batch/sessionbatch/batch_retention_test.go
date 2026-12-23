package sessionbatch

import (
	"context"
	"database/sql"
	"fmt"
	"runtime"
	"strings"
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
			got, err := messages.Get(ctx, history.SessionID, history.ID)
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

// seedExpiredFenceRoot seeds one terminal, idle, expired root and returns its
// snapshot: the baseline a fence row must protect from retention.
func seedExpiredFenceRoot(t *testing.T, a *BatchStore, conn *sql.DB, ctx context.Context) BatchSnapshot {
	t.Helper()
	snap := batchStoreTestReserve(t, a, ctx)
	_, err := conn.ExecContext(ctx, `UPDATE batch_nodes SET state='completed',updated_at=1 WHERE root_id=?`, snap.Root.RootID)
	require.NoError(t, err)
	return snap
}

// insertBatchAdoption inserts one adoption row for rootID in the given state.
func insertBatchAdoption(t *testing.T, conn *sql.DB, ctx context.Context, rootID, state string) {
	t.Helper()
	_, err := conn.ExecContext(ctx, `INSERT INTO batch_adoptions(root_id,epoch,claim_host_id,state,created_at,updated_at) VALUES(?,1,'other-host',?,1,1)`, rootID, state)
	require.NoError(t, err)
}

// insertBatchEffectOperation inserts one effect operation row for a node of
// rootID in the given state.
func insertBatchEffectOperation(t *testing.T, conn *sql.DB, ctx context.Context, nodeID, rootID, owner, state string) {
	t.Helper()
	_, err := conn.ExecContext(ctx, `INSERT INTO batch_effect_operations(
		root_id,node_id,owner_session_id,logical_token,step_ordinal,operation_ordinal,plan_digest,input_digest,adapter_name,adapter_version,state,created_at,updated_at
	) VALUES(?,?,?,1,1,1,?,?,?,?,?,1,1)`,
		rootID, nodeID, owner, strings.Repeat("p", 64), strings.Repeat("i", 64), "adapter", "v1", state)
	require.NoError(t, err)
}

// The retention fence: a root is NOT a retention candidate while an adoption
// is active (claimed/imported), a delegation join is unreceipted, or an effect
// operation is not settled to 'recorded'. Resolving the fence releases the
// root to retention; a legacy root (no fence rows) purges as before. Each
// scenario is also re-checked under the writer (OnlyRootID set) so the purge
// path keeps a fenced root that entered the candidate list before the fence.
func TestR9RetentionAdoptJoinEffectFence(t *testing.T) {
	scenarios := []struct {
		name    string
		fence   func(t *testing.T, conn *sql.DB, ctx context.Context, snap BatchSnapshot)
		release func(t *testing.T, conn *sql.DB, ctx context.Context, snap BatchSnapshot)
	}{
		{"legacy", func(t *testing.T, conn *sql.DB, ctx context.Context, snap BatchSnapshot) {}, nil},
		{"adopted-claimed", func(t *testing.T, conn *sql.DB, ctx context.Context, snap BatchSnapshot) {
			insertBatchAdoption(t, conn, ctx, snap.Root.RootID, "claimed")
		}, func(t *testing.T, conn *sql.DB, ctx context.Context, snap BatchSnapshot) {
			_, err := conn.ExecContext(ctx, `UPDATE batch_adoptions SET state='released' WHERE root_id=?`, snap.Root.RootID)
			require.NoError(t, err)
		}},
		{"adopted-imported", func(t *testing.T, conn *sql.DB, ctx context.Context, snap BatchSnapshot) {
			insertBatchAdoption(t, conn, ctx, snap.Root.RootID, "imported")
		}, nil},
		{"join-unreceipted", func(t *testing.T, conn *sql.DB, ctx context.Context, snap BatchSnapshot) {
			_, err := conn.ExecContext(ctx, `INSERT INTO batch_delegation_joins(
				owner_session_id,assistant_message_id,tool_call_id,root_id,node_id,logical_token,call_position,child_session_id,history_cursor,created_at
			) VALUES('owner',?,'tc',?,?,1,0,'child-session',0,1)`, snap.Root.RootID+"-am", snap.Root.RootID, snap.Nodes[1].NodeID)
			require.NoError(t, err)
		}, func(t *testing.T, conn *sql.DB, ctx context.Context, snap BatchSnapshot) {
			// delivery_receipt_message_id has an FK to messages(id): the receipt
			// must point at a real message row.
			messages := message.NewService(db.New(conn))
			msg, err := messages.Create(ctx, "owner", message.CreateMessageParams{Role: message.Assistant, Parts: []message.ContentPart{message.TextContent{Text: "delegation result"}}})
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, `UPDATE batch_delegation_joins SET delivery_receipt_message_id=?,delivery_revision=1,receipt_assistant_message_id='am',receipt_tool_call_id='tc',receipt_call_position=0 WHERE root_id=?`, msg.ID, snap.Root.RootID)
			require.NoError(t, err)
		}},
		{"effect-prepared", func(t *testing.T, conn *sql.DB, ctx context.Context, snap BatchSnapshot) {
			insertBatchEffectOperation(t, conn, ctx, snap.Nodes[1].NodeID, snap.Root.RootID, "owner", "prepared")
		}, nil},
		{"effect-dispatched", func(t *testing.T, conn *sql.DB, ctx context.Context, snap BatchSnapshot) {
			insertBatchEffectOperation(t, conn, ctx, snap.Nodes[1].NodeID, snap.Root.RootID, "owner", "dispatched")
		}, nil},
		{"effect-unknown", func(t *testing.T, conn *sql.DB, ctx context.Context, snap BatchSnapshot) {
			insertBatchEffectOperation(t, conn, ctx, snap.Nodes[1].NodeID, snap.Root.RootID, "owner", "unknown")
		}, nil},
		{"effect-recorded", func(t *testing.T, conn *sql.DB, ctx context.Context, snap BatchSnapshot) {
			insertBatchEffectOperation(t, conn, ctx, snap.Nodes[1].NodeID, snap.Root.RootID, "owner", "recorded")
		}, nil},
	}
	for _, scenario := range scenarios {
		t.Run(scenario.name, func(t *testing.T) {
			a, _, conn, _, ctx := r9Stores(t)
			snap := seedExpiredFenceRoot(t, a, conn, ctx)
			scenario.fence(t, conn, ctx, snap)
			count, err := a.BatchCountExpired(ctx, 50)
			require.NoError(t, err)
			purged, err := a.BatchPurgeExpired(ctx, 50)
			require.NoError(t, err)
			var want int64
			if scenario.name == "legacy" || scenario.name == "effect-recorded" {
				// No fence row (or a settled one): the root purges like before.
				want = 1
				require.Equal(t, want, purged, "unfenced root must purge on the first pass")
			} else {
				// Fenced: the first pass keeps the root.
				require.Zero(t, purged, "a fenced root must be kept on the first pass")
				require.Zero(t, count)
				if scenario.release != nil {
					// Resolve the fence (release the adoption / receipt the join):
					// the next pass purges the root.
					scenario.release(t, conn, ctx, snap)
					purged, err = a.BatchPurgeExpired(ctx, 50)
					require.NoError(t, err)
					want = 1
					require.Equal(t, want, purged, "released root must purge after the fence resolves")
				}
			}
			_, err = a.Read(ctx, "owner", snap.Root.RootID)
			if want == 1 {
				require.ErrorIs(t, err, sql.ErrNoRows)
			} else {
				require.NoError(t, err, "a fenced root must be kept")
			}
		})
	}
}

// The writer-side purge re-check (BatchRetentionRoots with OnlyRootID set)
// must apply the SAME fence terms: a root that entered the candidate list
// before the fence row was inserted is kept, never deleted.
func TestR9RetentionFenceRecheckUnderWriter(t *testing.T) {
	fences := map[string]func(t *testing.T, conn *sql.DB, ctx context.Context, snap BatchSnapshot){
		"adopted-claimed": func(t *testing.T, conn *sql.DB, ctx context.Context, snap BatchSnapshot) {
			insertBatchAdoption(t, conn, ctx, snap.Root.RootID, "claimed")
		},
		"adopted-imported": func(t *testing.T, conn *sql.DB, ctx context.Context, snap BatchSnapshot) {
			insertBatchAdoption(t, conn, ctx, snap.Root.RootID, "imported")
		},
		"join-unreceipted": func(t *testing.T, conn *sql.DB, ctx context.Context, snap BatchSnapshot) {
			_, err := conn.ExecContext(ctx, `INSERT INTO batch_delegation_joins(
				owner_session_id,assistant_message_id,tool_call_id,root_id,node_id,logical_token,call_position,child_session_id,history_cursor,created_at
			) VALUES('owner',?,'tc',?,?,1,0,'child-session',0,1)`, snap.Root.RootID+"-am", snap.Root.RootID, snap.Nodes[1].NodeID)
			require.NoError(t, err)
		},
		"effect-prepared": func(t *testing.T, conn *sql.DB, ctx context.Context, snap BatchSnapshot) {
			insertBatchEffectOperation(t, conn, ctx, snap.Nodes[1].NodeID, snap.Root.RootID, "owner", "prepared")
		},
		"effect-dispatched": func(t *testing.T, conn *sql.DB, ctx context.Context, snap BatchSnapshot) {
			insertBatchEffectOperation(t, conn, ctx, snap.Nodes[1].NodeID, snap.Root.RootID, "owner", "dispatched")
		},
		"effect-unknown": func(t *testing.T, conn *sql.DB, ctx context.Context, snap BatchSnapshot) {
			insertBatchEffectOperation(t, conn, ctx, snap.Nodes[1].NodeID, snap.Root.RootID, "owner", "unknown")
		},
	}
	for name, fence := range fences {
		t.Run(name, func(t *testing.T) {
			a, _, conn, _, ctx := r9Stores(t)
			snap := seedExpiredFenceRoot(t, a, conn, ctx)
			candidates, err := db.New(conn).BatchRetentionRoots(ctx, db.BatchRetentionRootsParams{Cutoff: 50, OnlyRootID: ""})
			require.NoError(t, err)
			require.Len(t, candidates, 1, "the unfenced root is a candidate")
			fence(t, conn, ctx, snap)
			purged, err := a.purgeRetentionCandidates(ctx, 50, candidates, time.Time{})
			require.NoError(t, err)
			require.Zero(t, purged, "the writer-path re-check must keep the now-fenced root")
			var remaining int
			require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_nodes WHERE root_id=?`, snap.Root.RootID).Scan(&remaining))
			require.NotZero(t, remaining)
		})
	}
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
	oldBudget, oldPause, oldHook := retentionChunkBudget, retentionChunkPause, retentionAfterChunk
	t.Cleanup(func() { retentionChunkBudget, retentionChunkPause, retentionAfterChunk = oldBudget, oldPause, oldHook })
	retentionChunkBudget, retentionChunkPause = 0, 0
	// A 1ns budget is spent only once the clock has moved: on a coarse
	// clock (Windows) several chunks fit in one tick and the pass would not
	// stop after the first. Let the clock pass the deadline after each chunk.
	retentionAfterChunk = func() {
		for started := time.Now(); time.Since(started) <= 0; {
			runtime.Gosched()
		}
	}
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
