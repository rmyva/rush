package portable

import (
	"context"
	"database/sql"
	"testing"

	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/db/dbtest"
	"github.com/PHPCraftdream/rush/internal/store/db/storepath"
	"github.com/stretchr/testify/require"
)

// stopFixture builds a real handed-off parked tree on real SQLite: root1
// (batch, running, root_sequence 7) holds parent p (task, running) with two
// parked leaves p.a (token 2) and p.b (token 3), and parked sibling leaf
// root1.s (token 4); root2 is an independent root of the same owner. All
// three leaves carry a waiting question with a persisted route assignment
// to the owner, a LATEST confirmed park image (quiesced=1, charged=0) and
// the root carries the handoff adoption row
// (state 'claimed', claim_host_id = HandoffClaimHost). The second
// connection models an independent racing writer.
func stopFixture(t *testing.T) (*sql.DB, *sql.DB, context.Context) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	conn, err := db.Connect(ctx, dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(conn)) })
	second, err := sql.Open("sqlite", dbtest.DSN(storepath.StoreV1Path(dir))+
		"&_pragma=busy_timeout(10000)&_txlock=immediate&_pragma=foreign_keys(ON)")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, second.Close()) })
	q := db.New(conn)
	for _, sid := range []string{"owner", "helper", "stranger", "child"} {
		_, err = q.CreateSession(ctx, db.CreateSessionParams{ID: sid, Title: sid})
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
	seedNode(t, q, db.ReserveBatchNodeParams{
		NodeID: "root2", RootID: "root2", OwnerSessionID: "owner", HostID: "host-2",
		Ordinal: 0, Kind: "batch", Mode: nullStr("parallel"), State: "running", Token: 1,
		ToolCallID: nullStr("call-root2"), InputHash: nullStr("hash-root2"),
		RootSequence: 1, ProjectionSequence: 1, CreatedAt: 1, UpdatedAt: 1,
	})
	_, err = conn.ExecContext(ctx, `INSERT INTO batch_adoptions
(root_id, epoch, claim_host_id, state, dispatch_host_id, dispatch_epoch, created_at, updated_at)
VALUES ('root1', 1, '`+HandoffClaimHost+`', 'claimed', '', 0, 5, 5)`)
	require.NoError(t, err)
	// The tool-result receipt the racing Consume calls validate against:
	// child session, tool role, and it carries the accepted answer bytes
	// ("yes") for every leaf's provider call id.
	_, err = conn.ExecContext(ctx, `INSERT INTO messages
(id, session_id, role, parts, created_at, updated_at) VALUES ('msg-1', 'child', 'tool',
 '[{"type":"tool_result","data":{"tool_call_id":"call-root1.p.a","name":"agent","content":"yes"}},
   {"type":"tool_result","data":{"tool_call_id":"call-root1.p.b","name":"agent","content":"yes"}},
   {"type":"tool_result","data":{"tool_call_id":"call-root1.s","name":"agent","content":"yes"}}]', 6, 6)`)
	require.NoError(t, err)
	return conn, second, ctx
}

// seedParkedLeaf seeds one parked task leaf with its waiting question, its
// route assignment to the owner session and its confirmed park image.
func seedParkedLeaf(t *testing.T, conn *sql.DB, q *db.Queries, nodeID, parentID string, token, ordinal int64) {
	t.Helper()
	ctx := context.Background()
	seedNode(t, q, db.ReserveBatchNodeParams{
		NodeID: nodeID, RootID: "root1", OwnerSessionID: "owner", HostID: "host-1",
		RunnerID: "runner-1", ParentID: nullStr(parentID), Ordinal: ordinal, Kind: "task",
		State: "running", Token: token, ChildSessionID: nullStr("child"), TaskKind: nullStr("agent"), CreatedAt: 1, UpdatedAt: 1,
	})
	require.NoError(t, q.UpsertBatchResumeAttempt(ctx, db.UpsertBatchResumeAttemptParams{
		RootID: "root1", NodeID: nodeID, OwnerSessionID: "owner", LogicalToken: token,
		AttemptOrdinal: 1, BoundChildSessionID: "child", HardDeadlineUnix: sql.NullInt64{},
		LastQuestionSeq: 1, CreatedAt: 11,
	}))
	_, err := q.InsertBatchQuestion(ctx, db.InsertBatchQuestionParams{
		RootID: "root1", NodeID: nodeID, OwnerSessionID: "owner", LogicalToken: token,
		QuestionSeq: 1, ChildSessionID: "child", ParentKey: "pk",
		AssistantMessageID: "am-" + nodeID, ToolCallID: "call-" + nodeID,
		CallPosition: 1, QuestionText: "continue?", OptionsJson: "[]",
		RouteRevision: 1, Phase: resume.PhaseWaiting, CreatedAt: 11,
		EndpointKind: resume.EndpointParentBatch, EndpointID: "owner",
	})
	require.NoError(t, err)
	_, err = q.InsertBatchQuestionRoute(ctx, db.InsertBatchQuestionRouteParams{
		RootID: "root1", NodeID: nodeID, LogicalToken: token, QuestionSeq: 1,
		RouteRevision: 1, PrincipalKind: "session", PrincipalID: "owner",
		RouteReason: "initial", AssigneeKind: "session", AssigneeID: "owner",
		EndpointKind: resume.EndpointParentBatch, EndpointID: "owner",
		ReachedHopsJson: `[{"kind":"session","id":"owner","endpoint_kind":"parent_batch"}]`,
		AssignedAt:      11, GraceDeadline: 12, TimeFloor: 11,
	})
	require.NoError(t, err)
	_, err = q.CreateBatchAdoptParkCursorIfAbsent(ctx, db.CreateBatchAdoptParkCursorIfAbsentParams{
		RootID: "root1", NodeID: nodeID, LogicalToken: token,
		DispatchID: "dispatch-1", Cursor: 1, Steps: 2, Epoch: 1, CreatedAt: 5, UpdatedAt: 5,
	})
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `INSERT INTO batch_park_images
(root_id, node_id, owner_session_id, logical_token, question_seq, kind, phase,
 question_token, charged, quiesced, projection_sequence, created_at)
VALUES ('root1', ?1, 'owner', ?2, 1, 'park_acknowledged', 'waiting_for_answer',
 ?2, 0, 1, 5, 1)`, nodeID, token)
	require.NoError(t, err)
}

func stopReq(node, id string) StopRequest {
	return StopRequest{
		OwnerSessionID: "owner", RootID: "root1", NodeID: node,
		RequestID: id, Now: 42, Ownership: StopOwnershipHandedOff,
	}
}

func countRows(t *testing.T, conn *sql.DB, query string, args ...any) int64 {
	t.Helper()
	var n int64
	require.NoError(t, conn.QueryRowContext(context.Background(), query, args...).Scan(&n))
	return n
}

func questionPhase(t *testing.T, conn *sql.DB, node string, token int64) string {
	t.Helper()
	var phase string
	require.NoError(t, conn.QueryRowContext(context.Background(),
		`SELECT phase || '/' || COALESCE(disposition_reason, '') FROM batch_questions
		 WHERE root_id = 'root1' AND node_id = ?1 AND logical_token = ?2 AND question_seq = 1`,
		node, token).Scan(&phase))
	return phase
}

func countEvents(t *testing.T, conn *sql.DB, kind string) int64 {
	t.Helper()
	return countRows(t, conn, `SELECT count(*) FROM batch_resume_events WHERE root_id = 'root1' AND kind = ?1`, kind)
}

func nodeStop(t *testing.T, conn *sql.DB, node string) (cause string, pending int64, state string) {
	t.Helper()
	require.NoError(t, conn.QueryRowContext(context.Background(),
		`SELECT cause, control_pending, control_state FROM batch_nodes WHERE node_id = ?1`, node).
		Scan(&cause, &pending, &state))
	return cause, pending, state
}

func leafRef(node string, token int64) resume.QuestionRef {
	return resume.QuestionRef{RootID: "root1", NodeID: node, Token: token, Sequence: 1}
}

// T1: every refusal writes nothing — no control request, no event, and the
// question phases stay exactly as they were.
func TestStopParkedRootRefusalsWriteNothing(t *testing.T) {
	// Serial on purpose: the cases share one fixture and restore the handoff
	// row between them.
	conn, _, _ := stopFixture(t)
	requestsBefore := countRows(t, conn, `SELECT count(*) FROM batch_control_requests`)
	eventsBefore := countRows(t, conn, `SELECT count(*) FROM batch_resume_events`)
	phases := map[string]string{
		"root1.p.a": questionPhase(t, conn, "root1.p.a", 2),
		"root1.p.b": questionPhase(t, conn, "root1.p.b", 3),
		"root1.s":   questionPhase(t, conn, "root1.s", 4),
	}
	refusals := []struct {
		name string
		req  StopRequest
		want error
		mut  func(t *testing.T)
	}{
		{
			name: "foreign owner", want: ErrStopUnknown,
			req: func() StopRequest { r := stopReq("root1", "t1a"); r.OwnerSessionID = "stranger"; return r }(),
		},
		{
			name: "unknown root", want: ErrStopUnknown,
			req: func() StopRequest { r := stopReq("root1", "t1b"); r.RootID = "nope"; return r }(),
		},
		{
			name: "node of another root", want: ErrStopUnknown,
			req: func() StopRequest { r := stopReq("root2", "t1c"); return r }(),
		},
		{
			name: "ownership dead", want: ErrStopOwned,
			req: func() StopRequest { r := stopReq("root1", "t1d"); r.Ownership = StopOwnershipDead; return r }(),
		},
		{
			name: "ownership live", want: ErrStopOwned,
			req: func() StopRequest { r := stopReq("root1", "t1e"); r.Ownership = StopOwnershipLive; return r }(),
		},
		{
			name: "ownership unknown", want: ErrStopOwned,
			req: func() StopRequest { r := stopReq("root1", "t1f"); r.Ownership = StopOwnershipUnknown; return r }(),
		},
		{
			name: "adoption released", want: ErrStopOwned, req: stopReq("root1", "t1g"),
			mut: func(t *testing.T) {
				_, err := conn.ExecContext(context.Background(),
					`UPDATE batch_adoptions SET state = 'released' WHERE root_id = 'root1'`)
				require.NoError(t, err)
			},
		},
		{
			name: "adoption foreign claim", want: ErrStopOwned, req: stopReq("root1", "t1h"),
			mut: func(t *testing.T) {
				_, err := conn.ExecContext(context.Background(),
					`UPDATE batch_adoptions SET claim_host_id = 'host-9' WHERE root_id = 'root1'`)
				require.NoError(t, err)
			},
		},
	}
	for _, tc := range refusals {
		t.Run(tc.name, func(t *testing.T) {
			if tc.mut != nil {
				tc.mut(t)
			}
			_, err := StopParkedRoot(context.Background(), conn, tc.req)
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, requestsBefore, countRows(t, conn, `SELECT count(*) FROM batch_control_requests`))
			require.Equal(t, eventsBefore, countRows(t, conn, `SELECT count(*) FROM batch_resume_events`))
			for node, phase := range phases {
				token := int64(2)
				switch node {
				case "root1.p.b":
					token = 3
				case "root1.s":
					token = 4
				}
				require.Equal(t, phase, questionPhase(t, conn, node, token))
			}
			// restore the handoff row for the next case
			_, err = conn.ExecContext(context.Background(),
				`UPDATE batch_adoptions SET state = 'claimed', claim_host_id = '`+HandoffClaimHost+`'
				 WHERE root_id = 'root1'`)
			require.NoError(t, err)
		})
	}
}

// T2: the actor is the owner session. A route assignee of an open question
// that is not the owner gets the same absence as a stranger.
func TestStopParkedRootAssigneeIsNotAnAuthority(t *testing.T) {
	t.Parallel()
	conn, _, _ := stopFixture(t)
	requestsBefore := countRows(t, conn, `SELECT count(*) FROM batch_control_requests`)
	_, err := conn.ExecContext(context.Background(),
		`UPDATE batch_question_routes SET assignee_id = 'helper', principal_id = 'helper'
		 WHERE node_id = 'root1.p.a'`)
	require.NoError(t, err)
	req := stopReq("root1", "t2")
	req.OwnerSessionID = "helper"
	_, err = StopParkedRoot(context.Background(), conn, req)
	require.ErrorIs(t, err, ErrStopUnknown)
	require.Equal(t, requestsBefore, countRows(t, conn, `SELECT count(*) FROM batch_control_requests`))
	require.Equal(t, resume.PhaseWaiting+"/", questionPhase(t, conn, "root1.p.a", 2))
}

// T3: the fence covers the TARGET's subtree only. Stopping at the root
// fences all three questions; at the parent, exactly its two leaves; at a
// leaf, one; at the sibling, its own one while the parent's two stay
// untouched.
func TestStopParkedRootSubtreeFence(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name      string
		target    string
		wantFence []string
		wantOpen  []string
		wantArm   []string
	}{
		{
			name: "at the root", target: "root1",
			wantFence: []string{"root1.p.a", "root1.p.b", "root1.s"}, wantOpen: nil,
			wantArm: []string{"root1", "root1.p", "root1.p.a", "root1.p.b", "root1.s"},
		},
		{
			name: "at the parent", target: "root1.p",
			wantFence: []string{"root1.p.a", "root1.p.b"}, wantOpen: []string{"root1.s"},
			wantArm: []string{"root1.p", "root1.p.a", "root1.p.b"},
		},
		{
			name: "at the leaf", target: "root1.p.a",
			wantFence: []string{"root1.p.a"}, wantOpen: []string{"root1.p.b", "root1.s"},
			wantArm: []string{"root1.p.a"},
		},
		{
			name: "at the sibling", target: "root1.s",
			wantFence: []string{"root1.s"}, wantOpen: []string{"root1.p.a", "root1.p.b"},
			wantArm: []string{"root1.s"},
		},
	}
	tokens := map[string]int64{"root1.p.a": 2, "root1.p.b": 3, "root1.s": 4}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			conn, _, _ := stopFixture(t)
			receipt, err := StopParkedRoot(context.Background(), conn, stopReq(tc.target, "t3"))
			require.NoError(t, err)
			require.False(t, receipt.Replayed)
			require.Equal(t, "accepted", receipt.AnswerCode)
			require.Equal(t, int64(7), receipt.AnswerSequence)
			require.Equal(t, int64(42), receipt.AnsweredAt)
			require.Equal(t, int64(1), countRows(t, conn,
				`SELECT count(*) FROM batch_control_requests WHERE request_id = 't3'
				 AND status = 'answered' AND answer_code = 'accepted' AND answer_sequence = 7`))
			for _, node := range tc.wantFence {
				require.Equal(t, resume.PhaseCancelled+"/stop_requested", questionPhase(t, conn, node, tokens[node]))
			}
			require.Equal(t, int64(len(tc.wantFence)), countEvents(t, conn, "question_stopped"))
			for _, node := range tc.wantOpen {
				require.Equal(t, resume.PhaseWaiting+"/", questionPhase(t, conn, node, tokens[node]))
			}
			// Node stop intent follows the same subtree scope as the fence:
			// exactly the live nodes of the target's subtree (wantArm).
			// Task leaves arm the control pair; batch nodes and parents
			// never do.
			leaves := map[string]bool{"root1.p.a": true, "root1.p.b": true, "root1.s": true}
			for _, node := range []string{"root1", "root1.p", "root1.p.a", "root1.p.b", "root1.s"} {
				wantCause, wantPending, wantState := "", int64(0), "none"
				for _, armed := range tc.wantArm {
					if armed == node {
						wantCause = "stop"
						if leaves[node] {
							wantPending, wantState = 1, "pending"
						}
					}
				}
				cause, pending, state := nodeStop(t, conn, node)
				require.Equal(t, wantCause, cause, "node %s", node)
				require.Equal(t, wantPending, pending, "node %s", node)
				require.Equal(t, wantState, state, "node %s", node)
			}
		})
	}
}

// T4: an identical replayed request id returns the stored receipt and
// writes nothing; the same id on another node is a conflict.
func TestStopParkedRootRequestIdIdempotency(t *testing.T) {
	t.Parallel()
	conn, _, _ := stopFixture(t)
	first, err := StopParkedRoot(context.Background(), conn, stopReq("root1.p", "t4"))
	require.NoError(t, err)
	events := countEvents(t, conn, "question_stopped")
	requests := countRows(t, conn, `SELECT count(*) FROM batch_control_requests`)
	second, err := StopParkedRoot(context.Background(), conn, stopReq("root1.p", "t4"))
	require.NoError(t, err)
	replay := second
	replay.Replayed = false // only the replay flag differs
	require.Equal(t, first, replay)
	require.True(t, second.Replayed)
	require.Equal(t, requests, countRows(t, conn, `SELECT count(*) FROM batch_control_requests`))
	require.Equal(t, events, countEvents(t, conn, "question_stopped"))
	_, err = StopParkedRoot(context.Background(), conn, stopReq("root1", "t4"))
	require.ErrorIs(t, err, ErrStopConflict)
	require.Equal(t, requests, countRows(t, conn, `SELECT count(*) FROM batch_control_requests`))
}

// T5: a stop before consume keeps the answer bytes and makes the question
// resume_unavailable (C loses with ErrNotWaiting); a stop after consume
// leaves the consumed receipt untouched and the replay replays it.
func TestStopParkedRootAnswerAndConsume(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	t.Run("stopped before consume", func(t *testing.T) {
		t.Parallel()
		conn, _, _ := stopFixture(t)
		_, err := resume.Accept(ctx, conn, resume.AnswerInput{
			Ref: leafRef("root1.p.a", 2), Text: "yes", ActorSessionID: "owner",
			ActorKind: "session", RouteRevision: 1, AcceptedRevision: 1, AcceptedAt: 20,
		})
		require.NoError(t, err)
		_, err = StopParkedRoot(ctx, conn, stopReq("root1.p.a", "t5a"))
		require.NoError(t, err)
		var text string
		var acceptedAt int64
		var consumed sql.NullString
		require.NoError(t, conn.QueryRowContext(ctx,
			`SELECT answer_text, accepted_at, consumed_message_id FROM batch_answers
			 WHERE root_id = 'root1' AND node_id = 'root1.p.a'`).Scan(&text, &acceptedAt, &consumed))
		require.Equal(t, "yes", text)
		require.Equal(t, int64(20), acceptedAt)
		require.False(t, consumed.Valid)
		require.Equal(t, resume.PhaseAnswered+"/resume_unavailable", questionPhase(t, conn, "root1.p.a", 2))
		_, err = resume.Consume(ctx, conn, leafRef("root1.p.a", 2), "msg-1", 1)
		require.ErrorIs(t, err, resume.ErrNotWaiting)
	})
	t.Run("stopped after consume", func(t *testing.T) {
		t.Parallel()
		conn, _, _ := stopFixture(t)
		_, err := resume.Accept(ctx, conn, resume.AnswerInput{
			Ref: leafRef("root1.p.a", 2), Text: "yes", ActorSessionID: "owner",
			ActorKind: "session", RouteRevision: 1, AcceptedRevision: 1, AcceptedAt: 20,
		})
		require.NoError(t, err)
		_, err = resume.Consume(ctx, conn, leafRef("root1.p.a", 2), "msg-1", 1)
		require.NoError(t, err)
		_, err = StopParkedRoot(ctx, conn, stopReq("root1", "t5b"))
		require.NoError(t, err)
		require.Equal(t, resume.PhaseConsumed+"/consumed", questionPhase(t, conn, "root1.p.a", 2))
		var consumed sql.NullString
		require.NoError(t, conn.QueryRowContext(ctx,
			`SELECT consumed_message_id FROM batch_answers WHERE root_id = 'root1' AND node_id = 'root1.p.a'`).
			Scan(&consumed))
		require.Equal(t, "msg-1", consumed.String)
		res, err := resume.Consume(ctx, conn, leafRef("root1.p.a", 2), "msg-1", 1)
		require.NoError(t, err)
		require.True(t, res.Replayed)
	})
}

// T7: containment proof — one leaf whose latest park image is charged is a
// hard refusal with zero writes.
func TestStopParkedRootContainmentRefusal(t *testing.T) {
	t.Parallel()
	conn, _, _ := stopFixture(t)
	ctx := context.Background()
	_, err := conn.ExecContext(ctx, `INSERT INTO batch_park_images
(root_id, node_id, owner_session_id, logical_token, question_seq, kind, phase,
 question_token, charged, quiesced, projection_sequence, created_at)
VALUES ('root1', 'root1.p.a', 'owner', 2, 1, 'answer_accepted', 'waiting_for_answer',
 2, 1, 0, 6, 1)`)
	require.NoError(t, err)
	requestsBefore := countRows(t, conn, `SELECT count(*) FROM batch_control_requests`)
	eventsBefore := countRows(t, conn, `SELECT count(*) FROM batch_resume_events`)
	_, err = StopParkedRoot(ctx, conn, stopReq("root1", "t7"))
	require.ErrorIs(t, err, ErrStopContainment)
	require.Equal(t, requestsBefore, countRows(t, conn, `SELECT count(*) FROM batch_control_requests`))
	require.Equal(t, eventsBefore, countRows(t, conn, `SELECT count(*) FROM batch_resume_events`))
	require.Equal(t, resume.PhaseWaiting+"/", questionPhase(t, conn, "root1.p.a", 2))
}

// T7b: the engine's latest image is ONE row (projection_sequence DESC,
// rowid DESC). A charged row committed after a quiesced one at the SAME
// projection sequence is the latest, so the leaf is not parked: the stop
// refuses even though a quiesced sibling row sits at the maximum sequence.
func TestStopParkedRootContainmentSameSequenceTie(t *testing.T) {
	t.Parallel()
	conn, _, _ := stopFixture(t)
	ctx := context.Background()
	_, err := conn.ExecContext(ctx, `INSERT INTO batch_park_images
(root_id, node_id, owner_session_id, logical_token, question_seq, kind, phase,
 question_token, charged, quiesced, projection_sequence, created_at)
VALUES ('root1', 'root1.p.a', 'owner', 2, 1, 'answer_consumed', 'waiting_for_answer',
 2, 1, 0, 5, 1)`)
	require.NoError(t, err)
	requestsBefore := countRows(t, conn, `SELECT count(*) FROM batch_control_requests`)
	_, err = StopParkedRoot(ctx, conn, stopReq("root1", "t7b"))
	require.ErrorIs(t, err, ErrStopContainment)
	require.Equal(t, requestsBefore, countRows(t, conn, `SELECT count(*) FROM batch_control_requests`))
	require.Equal(t, resume.PhaseWaiting+"/", questionPhase(t, conn, "root1.p.a", 2))
}

// T8: atomicity — a failure inside the fence (a BEFORE UPDATE trigger on
// batch_questions raising ABORT) aborts the WHOLE stop transaction: no
// control request row, no resume event, and every question keeps its
// waiting phase.
func TestStopParkedRootRollback(t *testing.T) {
	t.Parallel()
	conn, _, _ := stopFixture(t)
	ctx := context.Background()
	requestsBefore := countRows(t, conn, `SELECT count(*) FROM batch_control_requests`)
	eventsBefore := countRows(t, conn, `SELECT count(*) FROM batch_resume_events`)
	_, err := conn.ExecContext(ctx,
		"CREATE TRIGGER fail_portd1 BEFORE UPDATE ON batch_questions "+
			"BEGIN SELECT RAISE(ABORT,'root failure'); END")
	require.NoError(t, err)
	_, err = StopParkedRoot(ctx, conn, stopReq("root1", "t8"))
	require.ErrorContains(t, err, "root failure")
	_, err = conn.ExecContext(ctx, "DROP TRIGGER fail_portd1")
	require.NoError(t, err)
	require.Equal(t, requestsBefore, countRows(t, conn,
		`SELECT count(*) FROM batch_control_requests WHERE request_id = 't8'`))
	require.Equal(t, requestsBefore, countRows(t, conn,
		`SELECT count(*) FROM batch_control_requests`))
	require.Equal(t, eventsBefore, countEvents(t, conn, "question_stopped"))
	require.Equal(t, resume.PhaseWaiting+"/", questionPhase(t, conn, "root1.p.a", 2))
	require.Equal(t, resume.PhaseWaiting+"/", questionPhase(t, conn, "root1.p.b", 3))
	require.Equal(t, resume.PhaseWaiting+"/", questionPhase(t, conn, "root1.s", 4))
}
