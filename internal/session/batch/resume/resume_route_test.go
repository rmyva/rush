package resume

import (
	"context"
	"testing"

	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

// Revert: remove `OR q.phase IN (...)` / the unconsumed-answer EXISTS branch in hasOutstandingQuestion -> the Accept assertion below fails.
func TestOutstandingUnconsumedQuestionForChild(t *testing.T) {
	conn, ctx, ref, _ := resumeFixture(t)

	var phase string
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT phase FROM batch_questions WHERE root_id=? AND node_id=?`, ref.RootID, ref.NodeID).Scan(&phase))
	require.Equal(t, PhaseWaiting, phase, "W: the fixture starts waiting_for_answer")
	outstanding, err := HasOutstandingQuestionForChild(ctx, conn, "child")
	require.NoError(t, err)
	require.True(t, outstanding, "W: the durable waiting row is outstanding for the exact child")
	outstanding, err = HasOutstandingQuestionForOwner(ctx, conn, "owner")
	require.NoError(t, err)
	require.True(t, outstanding, "W: the owner scope sees its child's durable question")
	absent, err := HasOutstandingQuestionForChild(ctx, conn, "owner")
	require.NoError(t, err)
	require.False(t, absent, "owner id is not a child id: exact child scope stays exact")
	absent, err = HasOutstandingQuestionForChild(ctx, conn, "unrelated-child")
	require.NoError(t, err)
	require.False(t, absent, "no durable row preserves the legacy path")
	absent, err = HasOutstandingQuestionForOwner(ctx, conn, "unrelated-owner")
	require.NoError(t, err)
	require.False(t, absent, "an unrelated owner has no outstanding question")

	_, err = Accept(ctx, conn, acceptInput(ref, "answer", "answerer"))
	require.NoError(t, err)
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT phase FROM batch_questions WHERE root_id=? AND node_id=?`, ref.RootID, ref.NodeID).Scan(&phase))
	require.Equal(t, PhaseAnswered, phase, "A: Accept moves the row to answered")
	outstanding, err = HasOutstandingQuestionForChild(ctx, conn, "child")
	require.NoError(t, err)
	require.True(t, outstanding, "A: an accepted but unconsumed answer remains outstanding")
	outstanding, err = HasOutstandingQuestionForOwner(ctx, conn, "owner")
	require.NoError(t, err)
	require.True(t, outstanding, "A: the owner scope sees the unconsumed answer")

	seedToolResultMessage(t, ctx, conn, "tool-result-answer", "call-1", "answer")
	_, err = Consume(ctx, conn, ref, "tool-result-answer", 5)
	require.NoError(t, err)
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT phase FROM batch_questions WHERE root_id=? AND node_id=?`, ref.RootID, ref.NodeID).Scan(&phase))
	require.Equal(t, PhaseConsumed, phase, "C: Consume moves the row to consumed")
	outstanding, err = HasOutstandingQuestionForChild(ctx, conn, "child")
	require.NoError(t, err)
	require.False(t, outstanding, "C: consumption clears the outstanding answer")
	outstanding, err = HasOutstandingQuestionForOwner(ctx, conn, "owner")
	require.NoError(t, err)
	require.False(t, outstanding, "C: the owner scope clears too")

	readCtx, cancel := context.WithCancel(ctx)
	cancel()
	outstanding, err = HasOutstandingQuestionForChild(readCtx, conn, "child")
	require.Error(t, err, "unreadable: a failed durable read is not evidence of absence")
	require.False(t, outstanding)
	outstanding, err = HasOutstandingQuestionForOwner(readCtx, conn, "owner")
	require.Error(t, err, "unreadable: a failed owner read is not evidence of absence")
	require.False(t, outstanding)
}

func TestQuestionRouteChain(t *testing.T) {
	conn, ctx, ref, _ := resumeFixture(t)
	_, err := conn.ExecContext(ctx, `UPDATE batch_questions SET route_revision=1, endpoint_kind='parent_batch', endpoint_id='owner'
		WHERE root_id=? AND node_id=? AND logical_token=? AND question_seq=?`, ref.RootID, ref.NodeID, ref.Token, ref.Sequence)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `UPDATE batch_question_routes SET principal_kind='session', principal_id='owner',
		assignee_kind='session', assignee_id='owner', endpoint_kind='parent_batch', endpoint_id='owner',
		reached_hops_json='[{"kind":"session","id":"owner","endpoint_kind":"parent_batch"}]'
		WHERE root_id=? AND node_id=? AND logical_token=? AND question_seq=? AND route_revision=1`, ref.RootID, ref.NodeID, ref.Token, ref.Sequence)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `UPDATE sessions SET parent_session_id='owner-parent' WHERE id='owner'`)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `INSERT INTO sessions (id, parent_session_id, title, workspace_root, updated_at, created_at)
		VALUES ('owner-parent', 'root-agent', 'owner parent', (SELECT workspace_root FROM sessions WHERE id='answerer'), 1, 1)`)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `INSERT INTO sessions (id, parent_session_id, title, workspace_root, updated_at, created_at)
		VALUES ('root-agent', NULL, 'root agent', (SELECT workspace_root FROM sessions WHERE id='owner-parent'), 1, 1)`)
	require.NoError(t, err)
	initial := RouteAssignment{
		Ref: ref, ExpectedRevision: 1, Assignee: RoutePrincipal{Kind: "session", ID: "owner"},
		EndpointKind: EndpointParentBatch, Reason: "initial", At: 110,
	}
	// This store-half initial-assignment entry is intentionally validation-only:
	// P installs the initial row atomically and has no second route insert.
	require.NoError(t, AssignQuestionRoute(ctx, conn, initial))
	initial.Assignee = RoutePrincipal{Kind: "session", ID: "owner"}
	// The initial hop is an already persisted human assignment; reject a
	// sibling/non-owner path without writes and keep the valid Q readable.
	var routesBefore, eventsBefore int64
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_question_routes WHERE root_id=?`, ref.RootID).Scan(&routesBefore))
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_resume_events WHERE root_id=?`, ref.RootID).Scan(&eventsBefore))
	_, err = ReadQuestionByHop(ctx, conn, ref, RoutePrincipal{Kind: "session", ID: "not-reached"}, func(context.Context, RoutePrincipal, db.BatchQuestion) (bool, error) { return true, nil })
	require.ErrorIs(t, err, ErrRouteNotReached)
	var routesAfter, eventsAfter int64
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_question_routes WHERE root_id=?`, ref.RootID).Scan(&routesAfter))
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_resume_events WHERE root_id=?`, ref.RootID).Scan(&eventsAfter))
	require.Equal(t, routesBefore, routesAfter)
	require.Equal(t, eventsBefore, eventsAfter)

	// A same-parent edge in another workspace is still unauthorized; rejected
	// forwarding must preserve route/event rows before the same-tenant retry.
	_, err = conn.ExecContext(ctx, `UPDATE sessions SET workspace_root='other-workspace' WHERE id='owner-parent'`)
	require.NoError(t, err)
	var routeRowsBefore, eventRowsBefore int64
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_question_routes WHERE root_id=?`, ref.RootID).Scan(&routeRowsBefore))
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_resume_events WHERE root_id=?`, ref.RootID).Scan(&eventRowsBefore))
	err = ForwardQuestion(ctx, conn, RouteAssignment{
		Ref: ref, ExpectedRevision: 1, Assignee: RoutePrincipal{Kind: "session", ID: "owner-parent"},
		EndpointKind: EndpointParentBatch, Reason: "cross-tenant", At: 120,
	}, RoutePrincipal{Kind: "session", ID: "owner"})
	require.ErrorIs(t, err, ErrRouteUnauthorized)
	var routeRowsAfter, eventRowsAfter int64
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_question_routes WHERE root_id=?`, ref.RootID).Scan(&routeRowsAfter))
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_resume_events WHERE root_id=?`, ref.RootID).Scan(&eventRowsAfter))
	require.Equal(t, routeRowsBefore, routeRowsAfter)
	require.Equal(t, eventRowsBefore, eventRowsAfter)
	_, err = conn.ExecContext(ctx, `UPDATE sessions SET workspace_root=(SELECT workspace_root FROM sessions WHERE id='owner') WHERE id='owner-parent'`)
	require.NoError(t, err)

	// A valid inspection and the current answerer may forward only to its
	// verified parent. Direct principal guessing cannot cross to a sibling.
	read, err := ReadQuestionByHop(ctx, conn, ref, RoutePrincipal{Kind: "session", ID: "owner"}, func(context.Context, RoutePrincipal, db.BatchQuestion) (bool, error) { return true, nil })
	require.NoError(t, err)
	require.Equal(t, PhaseWaiting, read.Question.Phase)
	err = ForwardQuestion(ctx, conn, RouteAssignment{
		Ref: ref, ExpectedRevision: 1, Assignee: RoutePrincipal{Kind: "session", ID: "root-agent"},
		EndpointKind: EndpointRootAgent, Reason: "escalate", At: 120,
	}, RoutePrincipal{Kind: "session", ID: "owner"})
	require.ErrorIs(t, err, ErrRouteNotReached, "skipping an ownership edge must fail")
	var actualParent string
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT parent_session_id FROM sessions WHERE id='owner'`).Scan(&actualParent))
	require.Equal(t, "owner-parent", actualParent)
	var routesAfterSkip int64
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_question_routes WHERE root_id=?`, ref.RootID).Scan(&routesAfterSkip))
	require.EqualValues(t, 1, routesAfterSkip)
	var currentParent, currentAssignee, currentHops string
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT parent_session_id FROM sessions WHERE id='owner'`).Scan(&currentParent))
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT assignee_id, reached_hops_json FROM batch_question_routes WHERE root_id=? AND node_id=? AND question_seq=? AND route_revision=1`, ref.RootID, ref.NodeID, ref.Sequence).Scan(&currentAssignee, &currentHops))
	err = ForwardQuestion(ctx, conn, RouteAssignment{
		Ref: ref, ExpectedRevision: 1, Assignee: RoutePrincipal{Kind: "session", ID: "owner-parent"},
		EndpointKind: EndpointParentBatch, Reason: "escalate", At: 120,
	}, RoutePrincipal{Kind: "session", ID: "owner"})
	require.NoError(t, err, "the immediate owner is forwarding to its parent")
	_, err = ReadQuestionByHop(ctx, conn, ref, RoutePrincipal{Kind: "session", ID: "owner"}, func(context.Context, RoutePrincipal, db.BatchQuestion) (bool, error) { return true, nil })
	require.NoError(t, err, "the previous hop remains readable")

	stale := acceptInput(ref, "8080", "owner")
	stale.ActorKind, stale.RouteRevision = "session", 1
	_, err = Accept(ctx, conn, stale)
	require.ErrorIs(t, err, ErrRouteStale)
	var staleAnswerRows int64
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_answers WHERE root_id=?`, ref.RootID).Scan(&staleAnswerRows))
	require.Zero(t, staleAnswerRows, "a prior hop cannot answer at its old revision")
	valid := acceptInput(ref, "8080", "owner-parent")
	valid.ActorKind, valid.RouteRevision = "session", 2
	_, err = Accept(ctx, conn, valid)
	require.NoError(t, err, "only the one current assignee may answer")
	var answerRows int64
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_answers WHERE root_id=?`, ref.RootID).Scan(&answerRows))
	require.EqualValues(t, 1, answerRows)
	err = ForwardQuestion(ctx, conn, RouteAssignment{
		Ref: ref, ExpectedRevision: 2, Assignee: RoutePrincipal{Kind: "session", ID: "root-agent"},
		EndpointKind: EndpointRootAgent, Reason: "late", At: 130,
	}, RoutePrincipal{Kind: "session", ID: "owner-parent"})
	require.ErrorIs(t, err, ErrRouteExpired, "an answered question cannot be forwarded")
}

func TestExpiryStopAnswerRace(t *testing.T) {
	for _, order := range []string{"answer_first", "stop_first", "pending_control_stop_first", "expire_first", "answer_at_expiry"} {
		t.Run(order, func(t *testing.T) {
			conn, ctx, ref, _ := resumeFixture(t)
			switch order {
			case "answer_first":
				receipt, err := Accept(ctx, conn, acceptInput(ref, "yes", "answerer"))
				require.NoError(t, err)
				require.False(t, receipt.Replayed)
				unavailable, err := StopQuestion(ctx, conn, ref, 201)
				require.NoError(t, err)
				require.Equal(t, "resume_unavailable", unavailable)
			case "stop_first":
				stopped, err := StopQuestion(ctx, conn, ref, 200)
				require.NoError(t, err)
				require.Equal(t, "question_stopped", stopped)
				_, err = Accept(ctx, conn, acceptInput(ref, "yes", "answerer"))
				require.ErrorIs(t, err, ErrNotWaiting)
			case "pending_control_stop_first":
				// A real durable Stop REQUEST is a fence distinct from
				// StopQuestion's direct transition. This request wins before A1.
				_, err := db.New(conn).CreateBatchControlRequest(ctx, db.CreateBatchControlRequestParams{
					RequestID: "route-pending-stop", OwnerSessionID: "owner", RootID: ref.RootID,
					NodeID: ref.NodeID, HostID: "host-1", CreatedAt: 200,
				})
				require.NoError(t, err)
				_, err = Accept(ctx, conn, acceptInput(ref, "yes", "answerer"))
				require.ErrorIs(t, err, ErrStopRequested)
				require.Contains(t, err.Error(), "stop requested")
				pendingAnswers := int64(0)
				require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_answers WHERE root_id=?`, ref.RootID).Scan(&pendingAnswers))
				require.Zero(t, pendingAnswers, "pending stop rejection writes no answer row")
				_, err = conn.ExecContext(ctx, `UPDATE batch_control_requests SET status='answered', answer_code='stopped', answer_sequence=1, answered_at=201 WHERE request_id='route-pending-stop'`)
				require.NoError(t, err)
				_, err = Accept(ctx, conn, acceptInput(ref, "yes", "answerer"))
				require.NoError(t, err, "valid retry succeeds after stop fence is removed")
			case "expire_first":
				_, err := conn.ExecContext(ctx, `UPDATE batch_questions SET expires_at=200 WHERE root_id=? AND node_id=?`, ref.RootID, ref.NodeID)
				require.NoError(t, err)
				receipt, err := ExpireQuestion(ctx, conn, ref, 200)
				require.NoError(t, err)
				require.Equal(t, "question_expired", receipt)
				_, err = Accept(ctx, conn, acceptInput(ref, "yes", "answerer"))
				require.ErrorIs(t, err, ErrNotWaiting)
			default:
				_, err := conn.ExecContext(ctx, `UPDATE batch_questions SET expires_at=200 WHERE root_id=? AND node_id=?`, ref.RootID, ref.NodeID)
				require.NoError(t, err)
				late := acceptInput(ref, "yes", "answerer")
				late.AcceptedAt = 200
				_, err = Accept(ctx, conn, late)
				require.ErrorIs(t, err, ErrExpired, "deadline equality is elapsed")
			}
			var answers, terminalReceipts int64
			require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_answers WHERE root_id=?`, ref.RootID).Scan(&answers))
			require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_resume_events WHERE root_id=? AND kind IN ('question_expired','question_timed_out','question_stopped','resume_unavailable')`, ref.RootID).Scan(&terminalReceipts))
			switch order {
			case "answer_first":
				require.EqualValues(t, 1, answers, "cancellation retains the accepted answer receipt")
				require.EqualValues(t, 1, terminalReceipts)
				require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_resume_events WHERE root_id=? AND kind='resume_unavailable'`, ref.RootID).Scan(&terminalReceipts))
				require.EqualValues(t, 1, terminalReceipts)
			case "answer_at_expiry":
				require.Zero(t, answers)
				require.Zero(t, terminalReceipts)
			case "pending_control_stop_first":
				require.EqualValues(t, 1, answers, "valid retry accepted after fence removal")
				require.Zero(t, terminalReceipts, "pending intent is not a durable outcome until applied")
			default:
				require.Zero(t, answers)
				require.EqualValues(t, 1, terminalReceipts)
			}
		})
	}
}
