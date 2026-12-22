package portable

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	"github.com/stretchr/testify/require"
)

// stopFixture's handoff row has updated_at=5.
const (
	expiryAge = sessionbatch.AsyncDataRetentionAge
	expiryNow = 5 + int64(expiryAge/time.Second) + 1
)

func execSQL(t *testing.T, conn *sql.DB, query string, args ...any) {
	t.Helper()
	_, err := conn.ExecContext(context.Background(), query, args...)
	require.NoError(t, err)
}

func expirePass(conn *sql.DB, now int64) (string, error) {
	return ExpireHandoffs(context.Background(), conn, now, expiryAge, "", 10)
}

func listedCandidate(t *testing.T, conn *sql.DB) ExpiryCandidate {
	t.Helper()
	page, err := ListExpiredHandoffs(context.Background(), conn,
		expiryNow-int64(expiryAge/time.Second), "", 10)
	require.NoError(t, err)
	require.Len(t, page, 1)
	require.Equal(t, "root1", page[0].RootID)
	return page[0]
}

func requireExpired(t *testing.T, conn *sql.DB) {
	t.Helper()
	require.Equal(t, "released", adoptionState(t, conn, "root1"))
	for _, node := range []string{"root1", "root1.p", "root1.p.a", "root1.p.b", "root1.s"} {
		state, cause, control, pending, outcomeState, outcomeCode := nodeSettle(t, conn, node)
		require.Equal(t, []any{"cancelled", "stop", "none", int64(0), "cancelled", ExpiredOutcomeCode},
			[]any{state, cause, control, pending, outcomeState, outcomeCode}, node)
	}
	require.EqualValues(t, 1, countRows(t, conn, `SELECT count(*) FROM batch_control_requests`))
}

// A handoff older than the retention age expires, a younger one does not,
// and a root that was never handed off is not touched.
func TestExpireHandoffsAfterRetentionAge(t *testing.T) {
	t.Parallel()
	conn, _, _ := stopFixture(t)
	// One question is past its deadline: only reconciliation reports it expired.
	execSQL(t, conn, `UPDATE batch_questions SET expires_at = 100 WHERE node_id = 'root1.p.a'`)
	const root2 = `SELECT state || '/' || cause || '/' || root_sequence || '/' || updated_at
		FROM batch_nodes WHERE node_id = 'root2'`
	root2Before := dumpQuery(t, conn, root2)

	before := dumpTables(t, conn)
	_, err := expirePass(conn, expiryNow-1)
	require.NoError(t, err)
	require.Equal(t, before, dumpTables(t, conn), "a root exactly at the age is kept")

	_, err = expirePass(conn, expiryNow)
	require.NoError(t, err)
	requireExpired(t, conn)
	require.Equal(t, "expired/question_expired", questionPhase(t, conn, "root1.p.a", 2))
	require.Equal(t, "cancelled/stop_requested", questionPhase(t, conn, "root1.p.b", 3))
	selected, _, state, _, _, wake, _ := noticeRow(t, conn, "root1")
	require.EqualValues(t, 1, selected)
	require.Equal(t, "cancelled", state)
	require.Zero(t, wake, "expiry never wakes a paid turn")
	require.Equal(t, root2Before, dumpQuery(t, conn, root2))
}

// A row claimed by a real host is not a candidate, however old.
func TestListExpiredHandoffsOnlyHandedOff(t *testing.T) {
	t.Parallel()
	conn, _, _ := stopFixture(t)
	execSQL(t, conn, `INSERT INTO batch_adoptions
		(root_id, epoch, claim_host_id, state, dispatch_host_id, dispatch_epoch, created_at, updated_at)
		VALUES ('root2', 1, 'host-2', 'claimed', '', 0, 5, 5)`)
	listedCandidate(t, conn)
}

// Claimed, or handed off again, after the listing: expiry writes nothing.
func TestExpireHandoffLosesToMovedRow(t *testing.T) {
	t.Parallel()
	for name, move := range map[string]func(*testing.T, *sql.DB){
		"claimed": func(t *testing.T, conn *sql.DB) {
			_, err := resume.ClaimHandedOffRoot(context.Background(), conn, handoffClaim(1))
			require.NoError(t, err)
		},
		"new epoch": func(t *testing.T, conn *sql.DB) {
			execSQL(t, conn, `UPDATE batch_adoptions SET epoch = 2 WHERE root_id = 'root1'`)
		},
		"new timestamp": func(t *testing.T, conn *sql.DB) {
			execSQL(t, conn, `UPDATE batch_adoptions SET updated_at = 6 WHERE root_id = 'root1'`)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			conn, _, _ := stopFixture(t)
			seedFloor(t, conn)
			execSQL(t, conn, `UPDATE batch_questions SET expires_at = 100 WHERE node_id = 'root1.p.a'`)
			candidate := listedCandidate(t, conn)
			move(t, conn)
			before := dumpTables(t, conn)
			expired, err := ExpireHandoff(context.Background(), conn, candidate, expiryNow)
			require.NoError(t, err)
			require.False(t, expired)
			require.Equal(t, before, dumpTables(t, conn))
		})
	}
}

// A process dying before the last write leaves nothing behind, and the next
// pass finishes the expiry.
func TestExpireHandoffsAtomicAndRetried(t *testing.T) {
	t.Parallel()
	conn, _, _ := stopFixture(t)
	execSQL(t, conn, `CREATE TRIGGER block_release BEFORE UPDATE ON batch_adoptions
		WHEN NEW.state = 'released' BEGIN SELECT RAISE(ABORT, 'crash before release'); END`)
	before := dumpTables(t, conn)
	_, err := expirePass(conn, expiryNow)
	require.ErrorContains(t, err, "crash before release")
	require.Equal(t, before, dumpTables(t, conn), "no half-stopped root")
	execSQL(t, conn, `DROP TRIGGER block_release`)
	_, err = expirePass(conn, expiryNow)
	require.NoError(t, err)
	requireExpired(t, conn)
}

// A stop already recorded under the expiry request id is projected, not
// recorded twice.
func TestExpireHandoffsFinishesRecordedStop(t *testing.T) {
	t.Parallel()
	conn, _, _ := stopFixture(t)
	_, err := StopParkedRoot(context.Background(), conn, expiryStopRequest(listedCandidate(t, conn), expiryNow))
	require.NoError(t, err)
	require.Equal(t, "claimed", adoptionState(t, conn, "root1"))
	_, err = expirePass(conn, expiryNow+1)
	require.NoError(t, err)
	requireExpired(t, conn)
}

// An accepted, unused answer is kept and holds its root out of retention;
// without one the expired root is ordinary retention material.
func TestExpireHandoffsKeepsUnusedAnswer(t *testing.T) {
	t.Parallel()
	for name, answered := range map[string]bool{"answered": true, "unanswered": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			conn, _, _ := stopFixture(t)
			ctx := context.Background()
			// Portable roots are CLI roots: their unannounced notice is inert.
			execSQL(t, conn, `UPDATE batch_nodes SET origin_cli = 1 WHERE node_id = 'root1'`)
			if answered {
				_, err := resume.Accept(ctx, conn, acceptInput("root1.p.a", 2))
				require.NoError(t, err)
			}
			_, err := expirePass(conn, expiryNow)
			require.NoError(t, err)
			require.Equal(t, "released", adoptionState(t, conn, "root1"))
			_, err = sessionbatch.NewBatchStore(conn).BatchPurgeExpired(ctx, expiryNow+1)
			require.NoError(t, err)
			nodes := countRows(t, conn, `SELECT count(*) FROM batch_nodes WHERE root_id = 'root1'`)
			if !answered {
				require.Zero(t, nodes)
				return
			}
			require.EqualValues(t, 5, nodes)
			require.Equal(t, "answered/resume_unavailable", questionPhase(t, conn, "root1.p.a", 2))
			require.EqualValues(t, 1, countRows(t, conn,
				`SELECT count(*) FROM batch_answers WHERE answer_text = 'yes' AND consumed_message_id IS NULL`))
		})
	}
}

// A root that cannot be stopped is reported and neither blocks the others in
// its pass nor holds the cursor of a small pass.
func TestExpireHandoffsBrokenRootDoesNotBlock(t *testing.T) {
	t.Parallel()
	for name, limit := range map[string]int{"one pass": 10, "cursor": 1} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			conn, _, _ := stopFixture(t)
			ctx := context.Background()
			execSQL(t, conn, `DELETE FROM batch_park_images WHERE node_id = 'root1.s'`)
			execSQL(t, conn, `UPDATE batch_questions SET expires_at = 100 WHERE node_id = 'root1.p.a'`)
			execSQL(t, conn, `INSERT INTO batch_adoptions
				(root_id, epoch, claim_host_id, state, dispatch_host_id, dispatch_epoch, created_at, updated_at)
				VALUES ('root2', 1, '`+HandoffClaimHost+`', 'claimed', '', 0, 5, 5)`)
			next, err := ExpireHandoffs(ctx, conn, expiryNow, expiryAge, "", limit)
			require.ErrorIs(t, err, ErrStopContainment)
			require.ErrorContains(t, err, "root1")
			if limit == 1 {
				require.Equal(t, "root1", next)
				_, err = ExpireHandoffs(ctx, conn, expiryNow, expiryAge, next, limit)
				require.NoError(t, err)
			}
			require.Equal(t, "released", adoptionState(t, conn, "root2"))
			require.Equal(t, "claimed", adoptionState(t, conn, "root1"))
			require.Equal(t, "waiting_for_answer/", questionPhase(t, conn, "root1.p.a", 2),
				"the failed root keeps nothing of its attempt")
		})
	}
}

const insertUndeliveredJoinSQL = `INSERT INTO batch_delegation_joins
	(owner_session_id, assistant_message_id, tool_call_id, root_id, node_id, logical_token,
	 call_position, child_session_id, child_root_id, history_cursor, created_at)
	VALUES ('owner', 'am-join', 'call-join', 'root1', 'root1.p.a', 2, 0, 'child', '', 0, 5)`

// An expired root owes its parent no delivery: the join is closed with it.
func TestExpireHandoffsClosesDelegationJoins(t *testing.T) {
	t.Parallel()
	conn, _, _ := stopFixture(t)
	execSQL(t, conn, insertUndeliveredJoinSQL)

	_, err := expirePass(conn, expiryNow)

	require.NoError(t, err)
	requireExpired(t, conn)
	require.Zero(t, countRows(t, conn, `SELECT count(*) FROM batch_delegation_joins`))
}

// Removal takes the unused answer only when nothing else keeps the root: a
// refusal leaves the answer stored.
func TestRemoveExpiredRootWithUnusedAnswer(t *testing.T) {
	t.Parallel()
	conn, _, ctx := stopFixture(t)
	execSQL(t, conn, `UPDATE batch_nodes SET origin_cli = 1 WHERE node_id = 'root1'`)
	_, err := resume.Accept(ctx, conn, acceptInput("root1.p.a", 2))
	require.NoError(t, err)
	_, err = expirePass(conn, expiryNow)
	require.NoError(t, err)

	store := sessionbatch.NewBatchStore(conn)
	probe := func(status sessionhosts.HostLockStatus) sessionbatch.BatchHostProbe {
		return func(string) (sessionhosts.HostLockStatus, error) { return status, nil }
	}
	dead := probe(sessionhosts.HostStatusDead)
	refused := func(by sessionbatch.BatchHostProbe, want string) {
		t.Helper()
		_, err := store.BatchRemoveFinishedRoot(ctx, "owner", "root1", by)
		require.ErrorContains(t, err, want)
		require.EqualValues(t, 1, countRows(t, conn, `SELECT count(*) FROM batch_answers WHERE root_id = 'root1'`))
		require.EqualValues(t, 5, countRows(t, conn, `SELECT count(*) FROM batch_nodes WHERE root_id = 'root1'`))
	}

	execSQL(t, conn, insertUndeliveredJoinSQL)
	refused(dead, "undelivered results or unsettled work")
	execSQL(t, conn, `DELETE FROM batch_delegation_joins`)

	execSQL(t, conn, `UPDATE batch_adoptions SET state = 'claimed', claim_host_id = 'other' WHERE root_id = 'root1'`)
	refused(probe(sessionhosts.HostStatusAlive), "not known to have exited")
	refused(probe(sessionhosts.HostStatusUnknown), "not known to have exited")

	removed, err := store.BatchRemoveFinishedRoot(ctx, "owner", "root1", dead)
	require.NoError(t, err)
	require.Equal(t, sessionbatch.BatchRemoval{
		State: "cancelled", Nodes: 5, Questions: 3, UnusedAnswers: []string{"root1.p.a"},
	}, removed)
	require.Zero(t, countRows(t, conn, `SELECT count(*) FROM batch_nodes WHERE root_id = 'root1'`))
	require.Zero(t, countRows(t, conn, `SELECT count(*) FROM batch_answers WHERE root_id = 'root1'`))
	require.EqualValues(t, 1, countRows(t, conn, `SELECT count(*) FROM batch_nodes WHERE root_id = 'root2'`))
}
