package resume

import (
	"context"
	"database/sql"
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

// PORT-D3 claim-time deadline reconciliation on the
// REAL SQLite store: the three deadlines of every open question are applied
// at the claimant's observed time with equality counted as elapsed, a
// rolled-back clock writes nothing, a 48-hour offline wait expires, a
// repeated pass never rewrites a stored deadline, a consumed question keeps
// its message, and ExpireQuestionTx is behavior-identical to ExpireQuestion.
const deadlineD = int64(500)

type deadlineKind struct {
	name   string
	column string
}

func deadlineKinds() []deadlineKind {
	return []deadlineKind{
		{name: "answer_deadline", column: "expires_at"},
		{name: "hard_deadline", column: "hard_deadline"},
		{name: "resume_by", column: "resume_by"},
	}
}

// seedDeadlineFixture returns a fresh root1 with ONE open question whose
// named deadline column is set to deadlineD. For resume_by the question is
// first answered (the accepted resume window is then overwritten by the
// stored deadline).
func seedDeadlineFixture(t *testing.T, kind deadlineKind) (*sql.DB, context.Context, QuestionRef) {
	t.Helper()
	conn, ctx, ref, _ := resumeFixture(t)
	if kind.name == "resume_by" {
		_, err := Accept(ctx, conn, acceptInput(ref, "8080", "answerer"))
		require.NoError(t, err)
	}
	_, err := conn.ExecContext(ctx,
		`UPDATE batch_questions SET `+kind.column+`=500 WHERE root_id='root1'`)
	require.NoError(t, err)
	return conn, ctx, ref
}

func questionRow(t *testing.T, ctx context.Context, conn *sql.DB, ref QuestionRef) (phase, disposition string, expires, hard, resumeBy, floor int64) {
	t.Helper()
	err := conn.QueryRowContext(ctx, `SELECT phase, disposition_reason, COALESCE(expires_at,0),
		COALESCE(hard_deadline,0), COALESCE(resume_by,0), time_floor
		FROM batch_questions WHERE root_id=? AND node_id=? AND logical_token=? AND question_seq=?`,
		ref.RootID, ref.NodeID, ref.Token, ref.Sequence,
	).Scan(&phase, &disposition, &expires, &hard, &resumeBy, &floor)
	require.NoError(t, err)
	return phase, disposition, expires, hard, resumeBy, floor
}

func eventCount(t *testing.T, ctx context.Context, conn *sql.DB, ref QuestionRef, kinds ...string) int64 {
	t.Helper()
	var n int64
	query := `SELECT count(*) FROM batch_resume_events WHERE root_id=? AND question_ref=?`
	args := []any{ref.RootID, questionRefText(ref)}
	if len(kinds) > 0 {
		query += ` AND kind IN (`
		for i := range kinds {
			if i > 0 {
				query += ","
			}
			query += "?"
			args = append(args, kinds[i])
		}
		query += ")"
	}
	err := conn.QueryRowContext(ctx, query, args...).Scan(&n)
	require.NoError(t, err)
	return n
}

func requireZeroWrites(t *testing.T, ctx context.Context, conn *sql.DB, ref QuestionRef, before [2]string) {
	t.Helper()
	phase, disposition, _, _, _, _ := questionRow(t, ctx, conn, ref)
	require.Equal(t, before[0], phase, "phase must be untouched after a refused pass")
	require.Equal(t, before[1], disposition, "disposition must be untouched after a refused pass")
	require.Zero(t, eventCount(t, ctx, conn, ref, "question_expired", "question_timed_out", "resume_unavailable"), "a refused pass writes no work event")
}

// TestReconcileRootDeadlines applies each of the three deadlines at
// deadline-1s, ==deadline and deadline+1s: only equality and beyond elapse.
func TestReconcileRootDeadlines(t *testing.T) {
	t.Parallel()
	for _, kind := range deadlineKinds() {
		kind := kind
		for _, offset := range []struct {
			name    string
			now     int64
			expired bool
		}{
			{"before", deadlineD - 1, false},
			{"at_equality", deadlineD, true},
			{"after", deadlineD + 1, true},
		} {
			t.Run(kind.name+"/"+offset.name, func(t *testing.T) {
				t.Parallel()
				conn, ctx, ref := seedDeadlineFixture(t, kind)
				open, err := ReconcileRootDeadlines(ctx, conn, "root1", "owner", offset.now)
				require.NoError(t, err)
				require.Equal(t, !offset.expired, open, "open verdict must follow the deadline")
				phase, disposition, expires, hard, resumeBy, _ := questionRow(t, ctx, conn, ref)
				require.EqualValues(t, deadlineD, map[string]int64{
					"expires_at": expires, "hard_deadline": hard, "resume_by": resumeBy,
				}[kind.column], "the stored deadline never moves")
				if !offset.expired {
					wantPhase := PhaseWaiting
					if kind.name == "resume_by" {
						wantPhase = PhaseAnswered
					}
					require.Equal(t, wantPhase, phase, "unelapsed question untouched")
					require.Zero(t, eventCount(t, ctx, conn, ref, "question_expired", "question_timed_out", "resume_unavailable"), "no event before elapsing")
					return
				}
				if kind.name == "resume_by" {
					require.Equal(t, PhaseAnswered, phase, "an elapsed resume-by keeps the answered phase")
					require.Equal(t, "resume_unavailable", disposition)
					var text string
					require.NoError(t, conn.QueryRowContext(ctx,
						`SELECT answer_text FROM batch_answers WHERE root_id=?`, ref.RootID).Scan(&text))
					require.Equal(t, "8080", text, "the accepted bytes are kept")
					require.EqualValues(t, 1, eventCount(t, ctx, conn, ref, "resume_unavailable"))
					return
				}
				require.Equal(t, PhaseExpired, phase)
				want := "question_expired"
				if kind.name == "hard_deadline" {
					want = "hard_deadline_exceeded"
				}
				require.Equal(t, want, disposition, "hard timeout wins over the TTL")
				require.EqualValues(t, 1, eventCount(t, ctx, conn, ref, "question_expired", "question_timed_out"))
			})
		}
	}
}

// TestReconcileRollbackRefused: a floor above the observed time refuses the
// whole pass for every deadline kind; zero writes.
func TestReconcileRollbackRefused(t *testing.T) {
	t.Parallel()
	for _, kind := range deadlineKinds() {
		kind := kind
		t.Run(kind.name, func(t *testing.T) {
			t.Parallel()
			conn, ctx, ref := seedDeadlineFixture(t, kind)
			_, err := conn.ExecContext(ctx, `UPDATE batch_questions SET time_floor=600 WHERE root_id='root1'`)
			require.NoError(t, err)
			phase, disposition, _, _, _, _ := questionRow(t, ctx, conn, ref)
			before := [2]string{phase, disposition}
			_, err = ReconcileRootDeadlines(ctx, conn, "root1", "owner", 500)
			require.ErrorIs(t, err, ErrClockRollback, "a clock below the stored floor is refused")
			requireZeroWrites(t, ctx, conn, ref, before)
		})
	}
}

// TestReconcileOfflineWaitExpires: a 48-hour offline wait past the answer
// deadline still expires; deadlines keep running while handed off.
func TestReconcileOfflineWaitExpires(t *testing.T) {
	t.Parallel()
	conn, ctx, ref := seedDeadlineFixture(t, deadlineKind{name: "answer_deadline", column: "expires_at"})
	now := deadlineD + 48*60*60 // a 48-hour offline wait past the deadline
	open, err := ReconcileRootDeadlines(ctx, conn, "root1", "owner", now)
	require.NoError(t, err)
	require.False(t, open, "a 48-hour offline wait expires the question")
	phase, disposition, _, _, _, _ := questionRow(t, ctx, conn, ref)
	require.Equal(t, PhaseExpired, phase)
	require.Equal(t, "question_expired", disposition)
	require.EqualValues(t, 1, eventCount(t, ctx, conn, ref, "question_expired"))
}

// TestReconcileResumeWindow: a new answer is resumable for 72 hours; a
// stored resume-by (here an older 24-hour one) is honoured, never rewritten.
func TestReconcileResumeWindow(t *testing.T) {
	t.Parallel()
	const hour, acceptedAt = int64(3600), int64(200)
	accepted := func(t *testing.T) (*sql.DB, context.Context, QuestionRef) {
		t.Helper()
		conn, ctx, ref, _ := resumeFixture(t)
		_, err := Accept(ctx, conn, acceptInput(ref, "8080", "answerer"))
		require.NoError(t, err)
		return conn, ctx, ref
	}
	conn, ctx, ref := accepted(t)
	for _, step := range []struct {
		now  int64
		open bool
	}{{acceptedAt + 48*hour, true}, {acceptedAt + 72*hour, false}} {
		open, err := ReconcileRootDeadlines(ctx, conn, "root1", "owner", step.now)
		require.NoError(t, err)
		require.Equal(t, step.open, open)
		_, disposition, _, _, resumeBy, _ := questionRow(t, ctx, conn, ref)
		require.Equal(t, acceptedAt+72*hour, resumeBy)
		require.Equal(t, !step.open, disposition == "resume_unavailable")
	}

	conn, ctx, ref = accepted(t)
	_, err := conn.ExecContext(ctx, `UPDATE batch_questions SET resume_by=? WHERE root_id='root1'`, acceptedAt+24*hour)
	require.NoError(t, err)
	open, err := ReconcileRootDeadlines(ctx, conn, "root1", "owner", acceptedAt+48*hour)
	require.NoError(t, err)
	require.False(t, open)
	_, _, _, _, resumeBy, _ := questionRow(t, ctx, conn, ref)
	require.Equal(t, acceptedAt+24*hour, resumeBy)
}

// TestReconcileRepeatIsNoOp: a second pass rewrites no stored deadline and
// appends no second event, for both a waiting and an answered question.
func TestReconcileRepeatIsNoOp(t *testing.T) {
	t.Parallel()
	conn, ctx, ref := seedDeadlineFixture(t, deadlineKind{name: "answer_deadline", column: "expires_at"})
	_, err := ReconcileRootDeadlines(ctx, conn, "root1", "owner", 600)
	require.NoError(t, err)
	require.EqualValues(t, 1, eventCount(t, ctx, conn, ref, "question_expired", "question_timed_out"))
	_, _, expires, hard, resumeBy, floorAfter := questionRow(t, ctx, conn, ref)
	_, err = ReconcileRootDeadlines(ctx, conn, "root1", "owner", 700)
	require.NoError(t, err)
	_, _, expires2, hard2, resumeBy2, floorAfter2 := questionRow(t, ctx, conn, ref)
	require.Equal(t, expires, expires2, "expires_at never moves")
	require.Equal(t, hard, hard2, "hard_deadline never moves")
	require.Equal(t, resumeBy, resumeBy2, "resume_by never moves")
	require.Equal(t, floorAfter, floorAfter2, "the floor is stable across passes")
	require.EqualValues(t, 1, eventCount(t, ctx, conn, ref, "question_expired", "question_timed_out"), "no duplicate expiry event")

	conn, ctx, ref = seedDeadlineFixture(t, deadlineKind{name: "resume_by", column: "resume_by"})
	_, err = ReconcileRootDeadlines(ctx, conn, "root1", "owner", 600)
	require.NoError(t, err)
	require.EqualValues(t, 1, eventCount(t, ctx, conn, ref, "resume_unavailable"))
	_, err = ReconcileRootDeadlines(ctx, conn, "root1", "owner", 700)
	require.NoError(t, err)
	require.EqualValues(t, 1, eventCount(t, ctx, conn, ref, "resume_unavailable"), "no duplicate resume_unavailable event")
	_, disposition, _, _, _, _ := questionRow(t, ctx, conn, ref)
	require.Equal(t, "resume_unavailable", disposition)
}

// TestReconcileConsumedUntouched: a consumed question keeps its phase and
// its consumed message; the pass writes nothing and reports no open
// question.
func TestReconcileConsumedUntouched(t *testing.T) {
	t.Parallel()
	conn, ctx, ref := seedDeadlineFixture(t, deadlineKind{name: "resume_by", column: "resume_by"})
	seedToolResultMessage(t, ctx, conn, "consumed-msg-1", "call-1", "8080")
	_, err := Consume(ctx, conn, ref, "consumed-msg-1", 1)
	require.NoError(t, err)
	_, err = ReconcileRootDeadlines(ctx, conn, "root1", "owner", 600)
	require.NoError(t, err)
	phase, disposition, _, _, _, _ := questionRow(t, ctx, conn, ref)
	require.Equal(t, PhaseConsumed, phase, "a consumed question is untouched")
	require.Equal(t, "consumed", disposition)
	var text string
	var consumed sql.NullString
	require.NoError(t, conn.QueryRowContext(ctx,
		`SELECT answer_text, consumed_message_id FROM batch_answers WHERE root_id=?`, ref.RootID).Scan(&text, &consumed))
	require.Equal(t, "8080", text, "the accepted bytes survive")
	require.Equal(t, "consumed-msg-1", consumed.String, "the consumed message survives")
	require.Zero(t, eventCount(t, ctx, conn, ref, "question_expired", "question_timed_out", "resume_unavailable"), "a consumed question produces no terminal event")
}

// TestExpireQuestionTxParity: the transactional core returns the same
// receipt and the same stored outcome as the wrapper for the expiry, the
// resume-unavailable and the unelapsed refusals.
func TestExpireQuestionTxParity(t *testing.T) {
	t.Parallel()
	// Waiting past the answer deadline: identical receipt and row.
	txConn, txCtx, txRef := seedDeadlineFixture(t, deadlineKind{name: "answer_deadline", column: "expires_at"})
	wrapConn, wrapCtx, wrapRef := seedDeadlineFixture(t, deadlineKind{name: "answer_deadline", column: "expires_at"})
	txQ, err := txConn.BeginTx(txCtx, nil)
	require.NoError(t, err)
	receiptTx, err := ExpireQuestionTx(txCtx, db.New(txQ), txRef, deadlineD)
	require.NoError(t, err, "the core expires inside the caller transaction")
	require.NoError(t, txQ.Commit())
	receiptWrap, err := ExpireQuestion(wrapCtx, wrapConn, wrapRef, deadlineD)
	require.NoError(t, err)
	require.Equal(t, receiptWrap, receiptTx)
	phaseTx, dispTx, _, _, _, _ := questionRow(t, txCtx, txConn, txRef)
	phaseWrap, dispWrap, _, _, _, _ := questionRow(t, wrapCtx, wrapConn, wrapRef)
	require.Equal(t, phaseWrap, phaseTx)
	require.Equal(t, dispWrap, dispTx)

	// Answered past the resume-by: identical resume_unavailable outcome.
	ansConn, ansCtx, ansRef := seedDeadlineFixture(t, deadlineKind{name: "resume_by", column: "resume_by"})
	txQ2, err := ansConn.BeginTx(ansCtx, nil)
	require.NoError(t, err)
	receiptAns, err := ExpireQuestionTx(ansCtx, db.New(txQ2), ansRef, deadlineD)
	require.NoError(t, err, "the core marks an elapsed resume-by")
	require.NoError(t, txQ2.Commit())
	require.Equal(t, "resume_unavailable", receiptAns)

	// Unelapsed waiting question: identical refusal, nothing written.
	freshConn, freshCtx, freshRef := seedDeadlineFixture(t, deadlineKind{name: "answer_deadline", column: "expires_at"})
	txQ3, err := freshConn.BeginTx(freshCtx, nil)
	require.NoError(t, err)
	_, err = ExpireQuestionTx(freshCtx, db.New(txQ3), freshRef, deadlineD-1)
	require.ErrorIs(t, err, ErrRouteExpired)
	require.NoError(t, txQ3.Rollback())
	phase, _, _, _, _, _ := questionRow(t, freshCtx, freshConn, freshRef)
	require.Equal(t, PhaseWaiting, phase)
	require.Zero(t, eventCount(t, freshCtx, freshConn, freshRef, "question_expired", "question_timed_out"))
	_, err = ExpireQuestion(freshCtx, freshConn, freshRef, deadlineD-1)
	require.ErrorIs(t, err, ErrRouteExpired, "the wrapper refuses identically")
}
