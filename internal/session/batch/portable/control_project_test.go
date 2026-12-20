package portable

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"

	"github.com/PHPCraftdream/rush/internal/session/batch/resume"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

// controlProjectDumps is the byte-identity surface of the settlement: every
// table ProjectStoppedRoot may touch, one stable column order per query.
// hostIDQuery variants exclude host_id/runner_id (the rebind rewrites them)
// and batch_nodes updated_at (the rebind stamps its own commit time).
var (
	controlNodeCols = `node_id, root_id, owner_session_id, parent_id, ordinal, kind, state, cause, token, attempts, ` +
		`control_state, control_error, control_pending, outcome_state, outcome_code, outcome_summary, root_sequence, ` +
		`projection_sequence, notice_selected, notice_kind, notice_state, notice_cause, notice_sequence, notice_ordinal, ` +
		`notice_pending, notice_active, notice_completed, notice_failed, notice_cancelled, notice_timed_out, ` +
		`notice_interrupted, notice_skipped, delivery, wake`
	controlProjectDumps = []struct {
		name  string
		query string
	}{
		{"nodes", `SELECT ` + controlNodeCols + `, created_at, updated_at FROM batch_nodes ORDER BY node_id`},
		{"nodes_rebind", `SELECT ` + controlNodeCols + `, created_at FROM batch_nodes ORDER BY node_id`},
		{"control_requests", `SELECT request_id, owner_session_id, root_id, node_id, operation, status,
			answer_code, answer_sequence, answered_at, created_at
			FROM batch_control_requests ORDER BY request_id`},
		{"adoptions", `SELECT root_id, epoch, claim_host_id, state, dispatch_host_id, dispatch_epoch, created_at, updated_at
			FROM batch_adoptions ORDER BY root_id`},
		{"park_images", `SELECT root_id, node_id, owner_session_id, logical_token, question_seq, kind, phase,
			question_token, charged, quiesced, projection_sequence, created_at
			FROM batch_park_images ORDER BY node_id, kind, rowid`},
		{"questions", `SELECT node_id, logical_token, question_seq, phase, COALESCE(disposition_reason, '')
			FROM batch_questions ORDER BY node_id, logical_token, question_seq`},
		{"events", `SELECT root_id, kind, question_ref, dedupe_key, created_at FROM batch_resume_events ORDER BY rowid`},
		{"checkpoints", `SELECT sequence, event_type, final FROM batch_runner_checkpoints ORDER BY host_id, runner_id`},
	}
)

func dumpQuery(t *testing.T, conn *sql.DB, query string) string {
	t.Helper()
	rows, err := conn.QueryContext(context.Background(), query)
	require.NoError(t, err)
	defer rows.Close()
	cols, err := rows.Columns()
	require.NoError(t, err)
	var buf string
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(vals))
		for i := range ptrs {
			ptrs[i] = &vals[i]
		}
		require.NoError(t, rows.Scan(ptrs...))
		buf += fmt.Sprint(vals...) + "\n"
	}
	require.NoError(t, rows.Err())
	return buf
}

func dumpTables(t *testing.T, conn *sql.DB, names ...string) map[string]string {
	t.Helper()
	want := controlProjectDumps
	if len(names) > 0 {
		want = nil
		for _, d := range controlProjectDumps {
			for _, n := range names {
				if d.name == n {
					want = append(want, d)
				}
			}
		}
	}
	out := make(map[string]string, len(want))
	for _, d := range want {
		out[d.name] = dumpQuery(t, conn, d.query)
	}
	return out
}

func nodeSettle(t *testing.T, conn *sql.DB, node string) (state, cause, control string, pending int64, outcomeState, outcomeCode string) {
	t.Helper()
	require.NoError(t, conn.QueryRowContext(context.Background(),
		`SELECT state, cause, control_state, control_pending, outcome_state, outcome_code
		 FROM batch_nodes WHERE node_id = ?1`, node).
		Scan(&state, &cause, &control, &pending, &outcomeState, &outcomeCode))
	return
}

// requireCancelledSettled pins the engine's stop settle of one node:
// cancelled/stop, control cleared, and NO outcome written.
func requireCancelledSettled(t *testing.T, conn *sql.DB, nodes ...string) {
	t.Helper()
	for _, node := range nodes {
		state, cause, control, pending, outcomeState, outcomeCode := nodeSettle(t, conn, node)
		require.Equal(t, "cancelled", state, node)
		require.Equal(t, "stop", cause, node)
		require.Equal(t, "none", control, node)
		require.Zero(t, pending, node)
		require.Empty(t, outcomeState, node)
		require.Empty(t, outcomeCode, node)
	}
}

func rootSequence(t *testing.T, conn *sql.DB, root string) int64 {
	t.Helper()
	return countRows(t, conn, `SELECT root_sequence FROM batch_nodes WHERE node_id = ?1`, root)
}

func parkRowsOf(t *testing.T, conn *sql.DB, node string) []string {
	t.Helper()
	rows, err := conn.QueryContext(context.Background(),
		`SELECT kind || '/' || phase || '/q' || question_token || '/c' || charged || '/q' || quiesced ||
		 '/s' || projection_sequence || '/t' || logical_token || '/' || question_seq
		 FROM batch_park_images WHERE node_id = ?1 AND kind = 'cancel'
		 ORDER BY projection_sequence, rowid`, node)
	require.NoError(t, err)
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		require.NoError(t, rows.Scan(&s))
		out = append(out, s)
	}
	require.NoError(t, rows.Err())
	return out
}

func noticeRow(t *testing.T, conn *sql.DB, node string) (selected int64, kind, state, cause string, ordinal, wake, cancelled int64) {
	t.Helper()
	require.NoError(t, conn.QueryRowContext(context.Background(),
		`SELECT notice_selected, COALESCE(notice_kind,''), COALESCE(notice_state,''), COALESCE(notice_cause,''),
		 COALESCE(notice_ordinal, 0), wake, notice_cancelled FROM batch_nodes WHERE node_id = ?1`, node).
		Scan(&selected, &kind, &state, &cause, &ordinal, &wake, &cancelled))
	return
}

func adoptionState(t *testing.T, conn *sql.DB, root string) string {
	t.Helper()
	var state string
	require.NoError(t, conn.QueryRowContext(context.Background(),
		`SELECT state FROM batch_adoptions WHERE root_id = ?1`, root).Scan(&state))
	return state
}

// P1: root target — every node of the tree settles cancelled/stop, each
// live leaf gains exactly ONE 'cancel' park image, the root sequence
// advances and the root notice is selected PENDING at the fresh sequence,
// the adoption is released, and the receipt is D1's stored one.
func TestProjectStoppedRootSettlesRoot(t *testing.T) {
	t.Parallel()
	conn, _, _ := stopFixture(t)
	ctx := context.Background()
	stored, err := StopParkedRoot(ctx, conn, stopReq("root1", "p1"))
	require.NoError(t, err)
	receipt, err := ProjectStoppedRoot(ctx, conn, stopReq("root1", "p1"))
	require.NoError(t, err)
	require.False(t, receipt.Replayed)
	require.Equal(t, stored, receipt) // Same request id, answer code, sequence, answered-at.
	require.Equal(t, "accepted", receipt.AnswerCode)
	require.Equal(t, int64(7), receipt.AnswerSequence)
	requireCancelledSettled(t, conn, "root1", "root1.p", "root1.p.a", "root1.p.b", "root1.s")
	tokens := map[string]int64{"root1.p.a": 2, "root1.p.b": 3, "root1.s": 4}
	for node, token := range tokens {
		require.Equal(t, []string{fmt.Sprintf("cancel/cancelled/q%d/c0/q1/s8/t%d/1", token, token)},
			parkRowsOf(t, conn, node), node)
	}
	require.Equal(t, int64(8), rootSequence(t, conn, "root1"))
	selected, kind, state, cause, ordinal, wake, cancelled := noticeRow(t, conn, "root1")
	require.EqualValues(t, 1, selected)
	require.Equal(t, "root", kind)
	require.Equal(t, "cancelled", state)
	require.Equal(t, "stop", cause)
	require.EqualValues(t, 0, ordinal)
	require.EqualValues(t, 1, wake)
	require.EqualValues(t, 3, cancelled)
	require.Equal(t, "released", adoptionState(t, conn, "root1"))
}

// P1b (review finding 1): a root never handed off has NO batch_adoptions
// row; GetBatchAdoption's sql.ErrNoRows maps to the typed ErrStopOwned
// before anything else, with zero writes.
func TestProjectStoppedRootNeverAdopted(t *testing.T) {
	t.Parallel()
	conn, _, _ := stopFixture(t)
	ctx := context.Background()
	_, err := conn.ExecContext(ctx, `DELETE FROM batch_adoptions WHERE root_id = 'root1'`)
	require.NoError(t, err)
	before := dumpTables(t, conn)
	_, err = ProjectStoppedRoot(ctx, conn, stopReq("root1", "p1b"))
	require.ErrorIs(t, err, ErrStopOwned)
	require.Equal(t, before, dumpTables(t, conn))
}

// P2: subtree-only target — the subtree settles, the root and the sibling
// stay live, the root sequence STILL advances for the settled transition
// (review finding 4), no notice is selected for the default notify='all'
// root, and the adoption row stays CLAIMED (review finding 7: only a stop
// of the whole root releases the handoff) — a subsequent full-root stop
// still works and releases it.
func TestProjectStoppedRootSubtreeOnly(t *testing.T) {
	t.Parallel()
	conn, _, _ := stopFixture(t)
	ctx := context.Background()
	_, err := StopParkedRoot(ctx, conn, stopReq("root1.p", "p2"))
	require.NoError(t, err)
	_, err = ProjectStoppedRoot(ctx, conn, stopReq("root1.p", "p2"))
	require.NoError(t, err)
	requireCancelledSettled(t, conn, "root1.p", "root1.p.a", "root1.p.b")
	state, _, _, _, _, _ := nodeSettle(t, conn, "root1")
	require.Equal(t, "running", state)
	state, _, _, _, _, _ = nodeSettle(t, conn, "root1.s")
	require.Equal(t, "running", state)
	require.Equal(t, int64(8), rootSequence(t, conn, "root1"))
	require.Equal(t, int64(0), countRows(t, conn,
		"SELECT COUNT(*) FROM batch_nodes WHERE notice_selected = 1"))
	require.Empty(t, parkRowsOf(t, conn, "root1.s"))
	require.Len(t, parkRowsOf(t, conn, "root1.p.a"), 1)
	require.Equal(t, "claimed", adoptionState(t, conn, "root1"))
	// The handoff is still claimable in the eyes of the taker: the row is
	// claimed, and a FULL-root D1 stop + settlement of the same root still
	// works and only now releases it.
	full := stopReq("root1", "p2-full")
	_, err = StopParkedRoot(ctx, conn, full)
	require.NoError(t, err)
	_, err = ProjectStoppedRoot(ctx, conn, full)
	require.NoError(t, err)
	require.Equal(t, "released", adoptionState(t, conn, "root1"))
	require.Equal(t, int64(9), rootSequence(t, conn, "root1"))
	// The subtree settlement is idempotent: a repeat call replays with no
	// writes and no further sequence move.
	again := dumpTables(t, conn, "nodes_rebind", "park_images")
	replay, err := ProjectStoppedRoot(ctx, conn, stopReq("root1.p", "p2"))
	require.NoError(t, err)
	require.True(t, replay.Replayed)
	require.Equal(t, again, dumpTables(t, conn, "nodes_rebind", "park_images"))
}

// P2b (review finding 2): the root notice's cancelled counter counts the
// engine's counts() of the whole subtree — leaves ALREADY cancelled before
// the call are included alongside the leaves settled by this call.
func TestProjectStoppedRootNoticeCountsAlreadyCancelled(t *testing.T) {
	t.Parallel()
	conn, _, _ := stopFixture(t)
	ctx := context.Background()
	_, err := conn.ExecContext(ctx,
		`UPDATE batch_nodes SET state = 'cancelled', cause = 'stop' WHERE node_id = 'root1.s'`)
	require.NoError(t, err)
	_, err = StopParkedRoot(ctx, conn, stopReq("root1", "p2b"))
	require.NoError(t, err)
	_, err = ProjectStoppedRoot(ctx, conn, stopReq("root1", "p2b"))
	require.NoError(t, err)
	_, _, _, _, _, _, cancelled := noticeRow(t, conn, "root1")
	require.EqualValues(t, 3, cancelled, "2 live-settled + 1 already-cancelled leaf")
	require.Empty(t, parkRowsOf(t, conn, "root1.s"), "terminal leaf gains no park image")
}

// P2c (review finding 5): notify='each' writes one notice per settled node
// in the engine's postorder (engine.go:771-804 selectNotices walks
// children in ordinal order): the settled parent (ordinal 0), the sibling
// leaf (ordinal 1), the root (ordinal 2); the leaves under the notify='all'
// parent get no notice.
func TestProjectStoppedRootNotifyEachPerNodeNotices(t *testing.T) {
	t.Parallel()
	conn, _, _ := stopFixture(t)
	ctx := context.Background()
	_, err := conn.ExecContext(ctx, `UPDATE batch_nodes SET notify = 'each' WHERE node_id = 'root1'`)
	require.NoError(t, err)
	_, err = StopParkedRoot(ctx, conn, stopReq("root1", "p2c"))
	require.NoError(t, err)
	_, err = ProjectStoppedRoot(ctx, conn, stopReq("root1", "p2c"))
	require.NoError(t, err)
	for node, want := range map[string][5]any{
		"root1.p": {int64(1), "task", int64(0), int64(1), int64(2)},
		"root1.s": {int64(1), "task", int64(1), int64(1), int64(1)},
		"root1":   {int64(1), "root", int64(2), int64(1), int64(3)},
	} {
		selected, kind, _, _, ordinal, wake, cancelled := noticeRow(t, conn, node)
		require.EqualValues(t, want[0], selected, node)
		require.Equal(t, want[1], kind, node)
		require.EqualValues(t, want[2], ordinal, node)
		require.EqualValues(t, want[3], wake, node)
		require.EqualValues(t, want[4], cancelled, node)
	}
	for _, node := range []string{"root1.p.a", "root1.p.b"} {
		selected, _, _, _, _, _, _ := noticeRow(t, conn, node)
		require.Zero(t, selected, node)
	}
}

// P3: a leaf charged between the recorded stop and the settlement (the
// race the containment fence exists for) is a hard refusal with ZERO
// writes on every touched table.
func TestProjectStoppedRootContainmentRefusal(t *testing.T) {
	t.Parallel()
	conn, _, _ := stopFixture(t)
	ctx := context.Background()
	_, err := StopParkedRoot(ctx, conn, stopReq("root1", "p3"))
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `INSERT INTO batch_park_images
(root_id, node_id, owner_session_id, logical_token, question_seq, kind, phase,
 question_token, charged, quiesced, projection_sequence, created_at)
VALUES ('root1', 'root1.p.a', 'owner', 2, 1, 'answer_accepted', 'waiting_for_answer',
 2, 1, 0, 6, 1)`)
	require.NoError(t, err)
	before := dumpTables(t, conn)
	_, err = ProjectStoppedRoot(ctx, conn, stopReq("root1", "p3"))
	require.ErrorIs(t, err, ErrStopContainment)
	require.Equal(t, before, dumpTables(t, conn))
}

// P4: a live ownership verdict refuses with zero writes.
func TestProjectStoppedRootOwnershipRefusal(t *testing.T) {
	t.Parallel()
	conn, _, _ := stopFixture(t)
	ctx := context.Background()
	_, err := StopParkedRoot(ctx, conn, stopReq("root1", "p4"))
	require.NoError(t, err)
	before := dumpTables(t, conn)
	live := stopReq("root1", "p4")
	live.Ownership = StopOwnershipLive
	_, err = ProjectStoppedRoot(ctx, conn, live)
	require.ErrorIs(t, err, ErrStopOwned)
	require.Equal(t, before, dumpTables(t, conn))
}

// P5: a request id that never recorded a stop refuses with zero writes;
// the same recorded id on another node of the same root is a conflict.
func TestProjectStoppedRootNotRecorded(t *testing.T) {
	t.Parallel()
	conn, _, _ := stopFixture(t)
	ctx := context.Background()
	_, err := StopParkedRoot(ctx, conn, stopReq("root1.p", "p5"))
	require.NoError(t, err)
	before := dumpTables(t, conn)
	_, err = ProjectStoppedRoot(ctx, conn, stopReq("root1", "unknown"))
	require.ErrorIs(t, err, ErrStopConflict)
	_, err = ProjectStoppedRoot(ctx, conn, stopReq("root1", "p5"))
	require.ErrorIs(t, err, ErrStopConflict)
	require.Equal(t, before, dumpTables(t, conn))
}

// P6: a second settlement after the release is a no-op returning the same
// stored receipt (Replayed), with no new park rows and no sequence move.
func TestProjectStoppedRootIdempotent(t *testing.T) {
	t.Parallel()
	conn, _, _ := stopFixture(t)
	ctx := context.Background()
	_, err := StopParkedRoot(ctx, conn, stopReq("root1", "p6"))
	require.NoError(t, err)
	first, err := ProjectStoppedRoot(ctx, conn, stopReq("root1", "p6"))
	require.NoError(t, err)
	require.False(t, first.Replayed)
	after := dumpTables(t, conn)
	second, err := ProjectStoppedRoot(ctx, conn, stopReq("root1", "p6"))
	require.NoError(t, err)
	require.True(t, second.Replayed)
	replay := second
	replay.Replayed = false
	require.Equal(t, first, replay)
	require.Equal(t, after, dumpTables(t, conn))
	require.Equal(t, int64(8), rootSequence(t, conn, "root1"))
}

// P6b (review finding 8): the ownership fence applies BEFORE replay. After
// a full stop + settlement (adoption released), a live-verdict request is
// ErrStopOwned with zero writes; only the parked (handed-off) verdict may
// replay the stored receipt.
func TestProjectStoppedRootReplayFence(t *testing.T) {
	t.Parallel()
	conn, _, _ := stopFixture(t)
	ctx := context.Background()
	_, err := StopParkedRoot(ctx, conn, stopReq("root1", "p6b"))
	require.NoError(t, err)
	_, err = ProjectStoppedRoot(ctx, conn, stopReq("root1", "p6b"))
	require.NoError(t, err)
	after := dumpTables(t, conn)
	live := stopReq("root1", "p6b")
	live.Ownership = StopOwnershipLive
	_, err = ProjectStoppedRoot(ctx, conn, live)
	require.ErrorIs(t, err, ErrStopOwned)
	unknown := stopReq("root1", "p6b")
	unknown.Ownership = StopOwnershipUnknown
	_, err = ProjectStoppedRoot(ctx, conn, unknown)
	require.ErrorIs(t, err, ErrStopOwned)
	require.Equal(t, after, dumpTables(t, conn), "refused replays write nothing")
	replay, err := ProjectStoppedRoot(ctx, conn, stopReq("root1", "p6b"))
	require.NoError(t, err)
	require.True(t, replay.Replayed)
	require.Equal(t, "accepted", replay.AnswerCode)
	dead := stopReq("root1", "p6b")
	dead.Ownership = StopOwnershipDead
	replay, err = ProjectStoppedRoot(ctx, conn, dead)
	require.NoError(t, err)
	require.True(t, replay.Replayed)
}

// P2d (review finding 9): the notice state/cause come from the ROOT's
// settled values; a pending owner_stop:* control request on the root
// forces wake=0 (batch_store.go:470-475). Gap (finding 9 permits gaps):
// void-delivery handling is untested/unpinned because the schema CHECK
// makes an unselected void root row unbuildable in a fixture
// (notice_selected=0 requires delivery='none').
func TestProjectStoppedRootNoticeFences(t *testing.T) {
	t.Parallel()
	t.Run("owner_stop pending forces wake zero", func(t *testing.T) {
		t.Parallel()
		conn, _, _ := stopFixture(t)
		ctx := context.Background()
		_, err := conn.ExecContext(ctx, `INSERT INTO batch_control_requests
(request_id, owner_session_id, root_id, node_id, host_id, runner_id, operation, status, answer_code, created_at)
VALUES ('owner_stop:x', 'owner', 'root1', 'root1', 'host-1', 'runner-1', 'stop', 'pending', '', 20)`)
		require.NoError(t, err)
		_, err = StopParkedRoot(ctx, conn, stopReq("root1", "p2d"))
		require.NoError(t, err)
		_, err = ProjectStoppedRoot(ctx, conn, stopReq("root1", "p2d"))
		require.NoError(t, err)
		selected, _, _, _, _, wake, _ := noticeRow(t, conn, "root1")
		require.EqualValues(t, 1, selected)
		require.EqualValues(t, 0, wake, "pending owner_stop:* fences the wake")
	})
}

// ---- P9: the settlement across REAL processes -------------------------------

const projectHelperEnv = "RUSH_PORTABLE_PROJECT_HELPER_PROCESS"

// TestHelperProjectStoppedRoot is the re-exec entry point (a plain `go test`
// run returns immediately). Mode 'seed' ONLY builds a real handed-off parked
// store in a temp dir and EXITS with NO Runner and NO recorded stop; the
// D1 stop is recorded by the TEST process. Mode 'verify' re-opens the same
// store in a fresh process and checks the durable rows and the D1 question
// fence.
func TestHelperProjectStoppedRoot(t *testing.T) {
	if os.Getenv(projectHelperEnv) != "1" {
		return
	}
	dir := os.Getenv("RUSH_PORTABLE_PROJECT_DIR")
	if dir == "" {
		fmt.Println("FAILED missing-env")
		os.Exit(2)
	}
	ctx := context.Background()
	conn, err := db.Connect(ctx, dir)
	if err != nil {
		fmt.Printf("FAILED %v\n", err)
		os.Exit(1)
	}
	defer func() { _ = db.ReleaseConn(conn) }()
	switch os.Getenv("RUSH_PORTABLE_PROJECT_MODE") {
	case "seed":
		seedProjectStopStore(t, conn)
	case "verify":
		verifyProjectStopStore(t, conn)
	default:
		fmt.Println("FAILED mode")
		os.Exit(2)
	}
	fmt.Println("OK")
}

// seedProjectStopStore is stopFixture's tree on a caller-supplied dir.
func seedProjectStopStore(t *testing.T, conn *sql.DB) {
	t.Helper()
	ctx := context.Background()
	q := db.New(conn)
	for _, sid := range []string{"owner", "helper", "stranger", "child"} {
		_, err := q.CreateSession(ctx, db.CreateSessionParams{ID: sid, Title: sid})
		require.NoError(t, err)
	}
	seedNode(t, q, db.ReserveBatchNodeParams{
		NodeID: "root1", RootID: "root1", OwnerSessionID: "owner", HostID: "host-1",
		RunnerID: "runner-1", Ordinal: 0, Kind: "batch", Mode: nullStr("parallel"),
		ToolCallID: nullStr("call-root"), InputHash: nullStr("hash-root"),
		State: "running", Token: 1, RootSequence: 7, ProjectionSequence: 7, CreatedAt: 1, UpdatedAt: 1,
	})
	seedNode(t, q, db.ReserveBatchNodeParams{
		NodeID: "root1.p", RootID: "root1", OwnerSessionID: "owner", HostID: "host-1",
		RunnerID: "runner-1", ParentID: nullStr("root1"), Ordinal: 1, Kind: "task",
		State: "running", Token: 5, TaskKind: nullStr("agent"), CreatedAt: 1, UpdatedAt: 1,
	})
	seedParkedLeaf(t, conn, q, "root1.p.a", "root1.p", 2, 1)
	seedParkedLeaf(t, conn, q, "root1.p.b", "root1.p", 3, 2)
	seedParkedLeaf(t, conn, q, "root1.s", "root1", 4, 3)
	_, err := conn.ExecContext(ctx, `INSERT INTO batch_adoptions
(root_id, epoch, claim_host_id, state, dispatch_host_id, dispatch_epoch, created_at, updated_at)
VALUES ('root1', 1, '`+HandoffClaimHost+`', 'claimed', '', 0, 5, 5)`)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `INSERT INTO messages
(id, session_id, role, parts, created_at, updated_at) VALUES ('msg-1', 'child', 'tool',
 '[{"type":"tool_result","data":{"tool_call_id":"call-root1.p.a","name":"agent","content":"yes"}},
   {"type":"tool_result","data":{"tool_call_id":"call-root1.p.b","name":"agent","content":"yes"}},
   {"type":"tool_result","data":{"tool_call_id":"call-root1.s","name":"agent","content":"yes"}}]', 6, 6)`)
	require.NoError(t, err)
}

// verifyProjectStopStore re-reads the settled store in a fresh process: the
// subtree states, the park images, the root notice, the released adoption
// and — the D1 question fence — that answering a stopped question is
// refused with ErrNotWaiting.
func verifyProjectStopStore(t *testing.T, conn *sql.DB) {
	t.Helper()
	ctx := context.Background()
	requireCancelledSettled(t, conn, "root1", "root1.p", "root1.p.a", "root1.p.b", "root1.s")
	tokens := map[string]int64{"root1.p.a": 2, "root1.p.b": 3, "root1.s": 4}
	for node, token := range tokens {
		require.Equal(t, []string{fmt.Sprintf("cancel/cancelled/q%d/c0/q1/s8/t%d/1", token, token)},
			parkRowsOf(t, conn, node), node)
	}
	require.Equal(t, int64(8), rootSequence(t, conn, "root1"))
	require.EqualValues(t, 1, countRows(t, conn,
		`SELECT notice_selected FROM batch_nodes WHERE node_id = 'root1' AND notice_kind = 'root'
		 AND notice_state = 'cancelled' AND notice_sequence = 8 AND delivery = 'pending'`))
	require.Equal(t, "released", adoptionState(t, conn, "root1"))
	// The D1 question fence: the stop cancelled the question, so a fresh
	// accept on it is refused — the phase fence fires before any write.
	_, err := resume.Accept(ctx, conn, resume.AnswerInput{
		Ref: leafRef("root1.p.a", 2), Text: "yes",
		ActorSessionID: "owner", ActorKind: "session",
		RouteRevision: 1, AcceptedRevision: 1, AcceptedAt: 50,
	})
	require.ErrorIs(t, err, resume.ErrNotWaiting)
	require.Equal(t, resume.PhaseCancelled+"/stop_requested", questionPhase(t, conn, "root1.p.a", 2))
}

// TestProjectStoppedRootRealProcess: a helper PROCESS ONLY builds the
// handed-off store and exits with NO Runner; THIS process (also with no
// Runner) records the D1 stop and settles it with ProjectStoppedRoot; a
// SECOND helper process verifies the rows and the question fence. All
// synchronization is on exec exits — no sleeps, no polling.
func TestProjectStoppedRootRealProcess(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	exe, err := os.Executable()
	require.NoError(t, err)
	run := func(t *testing.T, mode string) {
		t.Helper()
		cmd := platform.Command(context.Background(), exe, "-test.run=^TestHelperProjectStoppedRoot$")
		cmd.Env = append(os.Environ(),
			projectHelperEnv+"=1",
			"RUSH_PORTABLE_PROJECT_DIR="+dir,
			"RUSH_PORTABLE_PROJECT_MODE="+mode,
		)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "helper %s: %s", mode, out)
		require.Contains(t, string(out), "OK")
	}
	run(t, "seed")
	ctx := context.Background()
	conn, err := db.Connect(ctx, dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(conn)) })
	stored, err := StopParkedRoot(ctx, conn, stopReq("root1", "p9"))
	require.NoError(t, err)
	receipt, err := ProjectStoppedRoot(ctx, conn, stopReq("root1", "p9"))
	require.NoError(t, err)
	require.False(t, receipt.Replayed)
	require.Equal(t, stored, receipt)
	require.Equal(t, "accepted", receipt.AnswerCode)
	require.Equal(t, int64(7), receipt.AnswerSequence)
	// Idempotent across processes too: a repeat settlement replays.
	replay, err := ProjectStoppedRoot(ctx, conn, stopReq("root1", "p9"))
	require.NoError(t, err)
	require.True(t, replay.Replayed)
	run(t, "verify")
}

// seedFloor adds the handing-off runner's checkpoint row (floor 7) that the
// taker's rebind must carry forward.
func seedFloor(t *testing.T, conn *sql.DB) {
	t.Helper()
	_, err := conn.ExecContext(context.Background(), `INSERT INTO batch_runner_checkpoints
(host_id, runner_id, sequence, event_type, final, created_at, updated_at)
VALUES ('host-1', 'runner-1', 7, 'park', 0, 1, 1)`)
	require.NoError(t, err)
}

func checkpointRows(t *testing.T, conn *sql.DB) string {
	t.Helper()
	return dumpQuery(t, conn, `SELECT host_id, runner_id, sequence, event_type, final
		FROM batch_runner_checkpoints ORDER BY host_id, runner_id`)
}

func handoffClaim(epoch int64) resume.AdoptClaim {
	return resume.AdoptClaim{
		RootID: "root1", ClaimantHostID: "host-new", NewRunnerID: "runner-new",
		OldHostID: "host-1", Verdict: resume.VerdictDead, ExpectedEpoch: epoch, Now: 60,
	}
}

// P10 (review finding 6, whole root): after a stop of the WHOLE root the
// handoff row is released, so the taker's claim is the typed ErrClaimLost
// and the failed claim writes nothing — the settled nodes, the checkpoint
// floor and every other table stay byte-identical.
func TestProjectStoppedRootRebindProofFullStop(t *testing.T) {
	t.Parallel()
	conn, _, _ := stopFixture(t)
	ctx := context.Background()
	seedFloor(t, conn)
	_, err := StopParkedRoot(ctx, conn, stopReq("root1", "p10"))
	require.NoError(t, err)
	_, err = ProjectStoppedRoot(ctx, conn, stopReq("root1", "p10"))
	require.NoError(t, err)
	require.Equal(t, "released", adoptionState(t, conn, "root1"))
	before := dumpTables(t, conn)
	require.Equal(t, "host-1/runner-1/7/park/0\n", dumpQuery(t, conn,
		`SELECT host_id || '/' || runner_id || '/' || sequence || '/' || event_type || '/' || final
		 FROM batch_runner_checkpoints`), "floor row present before the failed claim")
	_, err = resume.ClaimHandedOffRoot(ctx, conn, handoffClaim(1))
	require.ErrorIs(t, err, resume.ErrClaimLost)
	require.Equal(t, before, dumpTables(t, conn))
}

// P10b (review finding 6, subtree): after a stop of a SUBTREE the row stays
// claimed, so the taker still claims the root; the rebind moves every node
// row to the claimant, keeps the settled subtree and its park rows byte for
// byte (apart from host and runner ids), and the checkpoint floor survives
// at the same sequence under the claimant.
func TestProjectStoppedRootRebindProofSubtree(t *testing.T) {
	t.Parallel()
	conn, _, _ := stopFixture(t)
	ctx := context.Background()
	seedFloor(t, conn)
	_, err := StopParkedRoot(ctx, conn, stopReq("root1.p", "p10b"))
	require.NoError(t, err)
	_, err = ProjectStoppedRoot(ctx, conn, stopReq("root1.p", "p10b"))
	require.NoError(t, err)
	require.Equal(t, "claimed", adoptionState(t, conn, "root1"))
	before := dumpTables(t, conn, "nodes_rebind", "park_images", "questions", "control_requests")
	won, err := resume.ClaimHandedOffRoot(ctx, conn, handoffClaim(1))
	require.NoError(t, err)
	require.EqualValues(t, 2, won.Epoch)
	require.Equal(t, before, dumpTables(t, conn, "nodes_rebind", "park_images", "questions", "control_requests"))
	require.Equal(t, "host-new/runner-new/7/park/0\n", dumpQuery(t, conn,
		`SELECT host_id || '/' || runner_id || '/' || sequence || '/' || event_type || '/' || final
		 FROM batch_runner_checkpoints`), "floor survives under the claimant, old row gone")
	require.EqualValues(t, 5, countRows(t, conn,
		`SELECT COUNT(*) FROM batch_nodes WHERE root_id = 'root1' AND host_id = 'host-new' AND runner_id = 'runner-new'`))
	requireCancelledSettled(t, conn, "root1.p", "root1.p.a", "root1.p.b")
}

// P11: a LEAF target under a notify='each' root still selects its own
// notice (parent each, no 'all' ancestor), ordinal 0, with its own counters.
func TestProjectStoppedRootLeafTargetNotifyEach(t *testing.T) {
	t.Parallel()
	conn, _, _ := stopFixture(t)
	ctx := context.Background()
	_, err := conn.ExecContext(ctx, `UPDATE batch_nodes SET notify = 'each' WHERE node_id = 'root1'`)
	require.NoError(t, err)
	_, err = StopParkedRoot(ctx, conn, stopReq("root1.s", "p11"))
	require.NoError(t, err)
	_, err = ProjectStoppedRoot(ctx, conn, stopReq("root1.s", "p11"))
	require.NoError(t, err)
	selected, kind, state, cause, ordinal, wake, cancelled := noticeRow(t, conn, "root1.s")
	require.EqualValues(t, 1, selected)
	require.Equal(t, "task", kind)
	require.Equal(t, "cancelled", state)
	require.Equal(t, "stop", cause)
	require.EqualValues(t, 0, ordinal)
	require.EqualValues(t, 1, wake)
	require.EqualValues(t, 1, cancelled)
	require.EqualValues(t, 1, countRows(t, conn, `SELECT COUNT(*) FROM batch_nodes WHERE notice_selected = 1`))
	require.Equal(t, "claimed", adoptionState(t, conn, "root1"))
}
