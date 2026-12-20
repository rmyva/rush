package portable

// gate_test.go -- PORT-D3 claim gate on the REAL SQLite store: the typed
// verdicts (open, all_expired), the clock-rollback refusal, the
// not-claimed refusal for a root claimed by another host (including the
// reserved portable owner and a released claim), and the absence of any
// wall-clock read (the passed now is in the far future, so a time.Now
// mutant flips the verdict).

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/store/db"
)

// gateFixture opens a real store with one owner session, one child and one
// resumable root node, with no questions and no adoption row yet.
func gateFixture(t *testing.T) (*sql.DB, context.Context) {
	t.Helper()
	ctx := context.Background()
	conn, err := db.Connect(ctx, t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(conn)) })
	q := db.New(conn)
	_, err = q.CreateSession(ctx, db.CreateSessionParams{ID: "owner", Title: "owner"})
	require.NoError(t, err)
	_, err = q.CreateSession(ctx, db.CreateSessionParams{ID: "child", Title: "child"})
	require.NoError(t, err)
	seedNode(t, q, db.ReserveBatchNodeParams{
		NodeID: "root1", RootID: "root1", OwnerSessionID: "owner", HostID: "host-1",
		RunnerID: "runner-1", Ordinal: 0, Kind: "batch", Mode: nullStr("parallel"),
		Notify: nullStr("all"), ToolCallID: nullStr("call-root"), InputHash: nullStr("hash-root"),
		OriginCli: 1, State: "running", Token: 1, ChildSessionID: nullStr("child"),
		RootSequence: 1, ProjectionSequence: 1, CreatedAt: 1, UpdatedAt: 1,
	})
	return conn, ctx
}

// gateQuestion inserts one direct batch_questions row for root1. The FKs
// demand the addressed node and assistant message rows first.
func gateQuestion(t *testing.T, ctx context.Context, conn *sql.DB, phase string, expires, hard, resumeBy, floor int64) {
	t.Helper()
	q := db.New(conn)
	seedNode(t, q, db.ReserveBatchNodeParams{
		NodeID: "root1.a", RootID: "root1", OwnerSessionID: "owner", HostID: "host-1",
		RunnerID: "runner-1", ParentID: nullStr("root1"), Ordinal: 1, Kind: "task",
		State: "running", Token: 2, ChildSessionID: nullStr("child"),
		ProjectionSequence: 2, TaskKind: nullStr("agent"), CreatedAt: 1, UpdatedAt: 1,
	})
	_, err := q.CreateMessage(ctx, db.CreateMessageParams{
		ID: "alpha-assistant", SessionID: "child", Role: "assistant",
		Parts: `[{"type":"tool_call","data":{"id":"call-child","name":"agent","input":"{}","provider_executed":false,"finished":true}}]`,
	})
	require.NoError(t, err)
	// The question's attempt FK: the (root, node, token) attempt row first.
	require.NoError(t, q.UpsertBatchResumeAttempt(ctx, db.UpsertBatchResumeAttemptParams{
		RootID: "root1", NodeID: "root1.a", OwnerSessionID: "owner", LogicalToken: 2,
		AttemptOrdinal: 1, BoundChildSessionID: "child", LastQuestionSeq: 1, CreatedAt: 11,
	}))
	_, err = conn.ExecContext(ctx, `INSERT INTO batch_questions
(root_id, node_id, owner_session_id, logical_token, question_seq, child_session_id,
 parent_key, assistant_message_id, tool_call_id, call_position, question_text, options_json,
 route_revision, phase, created_at, expires_at, hard_deadline, resume_by, time_floor)
VALUES ('root1', 'root1.a', 'owner', 2, 1, 'child', 'pk-1', 'alpha-assistant', 'call-child', 1,
 'continue?', '[]', 1, ?, 11, ?, ?, ?, ?)`, phase, nullableInt(expires), nullableInt(hard), nullableInt(resumeBy), floor)
	require.NoError(t, err)
}

func nullableInt(v int64) sql.NullInt64 { return sql.NullInt64{Int64: v, Valid: v > 0} }

func gateAdoption(t *testing.T, ctx context.Context, conn *sql.DB, host, state string) {
	t.Helper()
	_, err := resume.CreateAdoptionIfAbsent(ctx, conn, resume.Adoption{
		RootID: "root1", Epoch: 1, ClaimHostID: host, State: state, CreatedAt: 1, UpdatedAt: 1,
	})
	require.NoError(t, err)
}

func gatePhase(t *testing.T, ctx context.Context, conn *sql.DB) string {
	t.Helper()
	var phase string
	require.NoError(t, conn.QueryRowContext(ctx,
		`SELECT phase FROM batch_questions WHERE root_id='root1'`).Scan(&phase))
	return phase
}

// TestGateVerdicts: an unelapsed waiting question is open, an elapsed one
// is expired and the verdict is all_expired. The passed now (3e9, far in
// the future relative to any real wall clock) is the ONLY time source: a
// gate that read time.Now would see the far-future deadline as unelapsed
// and fail these verdicts.
func TestGateVerdicts(t *testing.T) {
	t.Parallel()
	t.Run("open", func(t *testing.T) {
		t.Parallel()
		conn, ctx := gateFixture(t)
		gateAdoption(t, ctx, conn, "host-c", resume.AdoptionClaimed)
		gateQuestion(t, ctx, conn, resume.PhaseWaiting, 3000000001, 0, 0, 1)
		verdict, err := GateBeforeDispatch(ctx, conn, "root1", "host-c", 3000000000)
		require.NoError(t, err)
		require.Equal(t, GateOpen, verdict)
		require.Equal(t, resume.PhaseWaiting, gatePhase(t, ctx, conn))
	})
	t.Run("all_expired", func(t *testing.T) {
		t.Parallel()
		conn, ctx := gateFixture(t)
		gateAdoption(t, ctx, conn, "host-c", resume.AdoptionClaimed)
		gateQuestion(t, ctx, conn, resume.PhaseWaiting, 3000000000, 0, 0, 1)
		verdict, err := GateBeforeDispatch(ctx, conn, "root1", "host-c", 3000000000)
		require.NoError(t, err)
		require.Equal(t, GateAllExpired, verdict, "deadline equality counts as elapsed")
		require.Equal(t, resume.PhaseExpired, gatePhase(t, ctx, conn), "the gate expired the question")
	})
	t.Run("answered_resume_by", func(t *testing.T) {
		t.Parallel()
		conn, ctx := gateFixture(t)
		gateAdoption(t, ctx, conn, "host-c", resume.AdoptionClaimed)
		gateQuestion(t, ctx, conn, resume.PhaseAnswered, 0, 0, 3000000000, 1)
		_, err := conn.ExecContext(ctx, `INSERT INTO batch_answers
(root_id, node_id, logical_token, question_seq, answer_text, text_sha256, actor_session_id,
 actor_kind, accepted_revision, accepted_at, decision_kind, result_reference)
VALUES ('root1','root1.a',2,1,'8080','aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','answerer','human',1,1,'answer','')`)
		require.NoError(t, err)
		verdict, err := GateBeforeDispatch(ctx, conn, "root1", "host-c", 3000000000)
		require.NoError(t, err)
		require.Equal(t, GateAllExpired, verdict, "an elapsed resume-by is not resumable")
	})
}

// TestGateRollbackRefusal: a stored floor above the observed time is a
// typed refusal and writes nothing.
func TestGateRollbackRefusal(t *testing.T) {
	t.Parallel()
	conn, ctx := gateFixture(t)
	gateAdoption(t, ctx, conn, "host-c", resume.AdoptionClaimed)
	gateQuestion(t, ctx, conn, resume.PhaseWaiting, 500, 0, 0, 600)
	verdict, err := GateBeforeDispatch(ctx, conn, "root1", "host-c", 500)
	require.ErrorIs(t, err, ErrGateClockRollback, "a rolled-back clock is refused, never trusted")
	require.Zero(t, int(verdict))
	require.Equal(t, resume.PhaseWaiting, gatePhase(t, ctx, conn), "a refused gate writes nothing")
}

// TestGateNotClaimedRefusal: the durable claim fence. A root claimed by
// another host, still parked on the reserved portable owner, or released
// is refused before any reconciliation; a root with no adoption row at all
// has no claim fence.
func TestGateNotClaimedRefusal(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		host string
	}{{"other_host", "host-other"}, {"portable_owner", resume.PortableOwner}}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			conn, ctx := gateFixture(t)
			gateAdoption(t, ctx, conn, tc.host, resume.AdoptionClaimed)
			gateQuestion(t, ctx, conn, resume.PhaseWaiting, 3000000000, 0, 0, 1)
			verdict, err := GateBeforeDispatch(ctx, conn, "root1", "host-c", 3000000000)
			require.ErrorIs(t, err, ErrGateNotClaimed)
			require.Zero(t, int(verdict))
			require.Equal(t, resume.PhaseWaiting, gatePhase(t, ctx, conn))
		})
	}
	t.Run("released", func(t *testing.T) {
		t.Parallel()
		conn, ctx := gateFixture(t)
		gateAdoption(t, ctx, conn, "host-c", resume.AdoptionReleased)
		gateQuestion(t, ctx, conn, resume.PhaseWaiting, 3000000000, 0, 0, 1)
		_, err := GateBeforeDispatch(ctx, conn, "root1", "host-c", 3000000000)
		require.ErrorIs(t, err, ErrGateNotClaimed)
	})
	t.Run("no_adoption_row", func(t *testing.T) {
		t.Parallel()
		conn, ctx := gateFixture(t)
		gateQuestion(t, ctx, conn, resume.PhaseWaiting, 3000000001, 0, 0, 1)
		verdict, err := GateBeforeDispatch(ctx, conn, "root1", "host-c", 3000000000)
		require.NoError(t, err, "a root never handed off has no claim fence")
		require.Equal(t, GateOpen, verdict)
	})
}
