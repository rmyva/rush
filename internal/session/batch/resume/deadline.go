package resume

// deadline.go is the PORT-D3 claim-time deadline reconciliation core: a
// root claimed after a voluntary exit or a dead host must reconcile every
// open question's three wall-clock deadlines (answer deadline, hard
// deadline, resume-by) against the claimant's observed time BEFORE any
// provider call. Deadlines are written once and never rewritten; a clock
// that moved backwards is refused instead of trusted. Decision 3 of
// docs/plans/2026-12-19-resume-port-and-q-decisions.md binds this: no
// pause, a long offline wait simply expires.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/PHPCraftdream/rush/internal/store/db"
)

// ErrClockRollback reports an observed time earlier than a stored time
// floor of the same root. The caller must treat its own clock as
// untrustworthy; nothing is written.
var ErrClockRollback = errors.New("resume: observed time is below a stored time floor")

// ReconcileRootDeadlines applies the three deadlines of every open
// question of one root in ONE transaction: a waiting question past its
// answer or hard deadline is expired exactly like ExpireQuestion (equality
// counts as elapsed, hard timeout wins over the TTL), an answered question
// past its accepted resume-by is marked resume_unavailable keeping the
// accepted bytes, and a consumed question is untouched. An observed time
// below any stored time floor of the root fails with ErrClockRollback and
// writes NOTHING. Stored deadlines never move. It reports whether at least
// one question is still open (answerable or resumable) after the pass.
func ReconcileRootDeadlines(ctx context.Context, conn *sql.DB, rootID, owner string, now int64) (bool, error) {
	if err := validID("root_id", rootID, MaxIDBytes); err != nil {
		return false, err
	}
	if err := validID("owner_session_id", owner, MaxIDBytes); err != nil {
		return false, err
	}
	if now <= 0 {
		return false, ErrValidation
	}
	if conn == nil {
		return false, fmt.Errorf("resume: reconcile connection: %w", ErrValidation)
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	open, err := ReconcileRootDeadlinesTx(ctx, tx, rootID, owner, now)
	if err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return open, nil
}

// ReconcileRootDeadlinesTx is ReconcileRootDeadlines on the caller's
// transaction; the caller validates the address.
func ReconcileRootDeadlinesTx(ctx context.Context, tx *sql.Tx, rootID, owner string, now int64) (bool, error) {
	q := db.New(tx)
	var rolledBack int64
	if err := tx.QueryRowContext(ctx,
		`SELECT count(*) FROM batch_questions WHERE root_id=? AND time_floor > ?`, rootID, now,
	).Scan(&rolledBack); err != nil {
		return false, err
	}
	if rolledBack != 0 {
		return false, ErrClockRollback
	}
	rows, err := tx.QueryContext(ctx, `SELECT root_id, node_id, owner_session_id, logical_token, question_seq,
		child_session_id, parent_key, assistant_message_id, tool_call_id, call_position, question_text, options_json,
		export_id, route_revision, phase, disposition_reason, created_at, expires_at, endpoint_kind, endpoint_id,
		hard_deadline, resume_by, time_floor, recovery_decision_id
		FROM batch_questions WHERE root_id=? AND phase IN (?, ?)
		ORDER BY node_id, logical_token, question_seq`, rootID, PhaseWaiting, PhaseAnswered)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	var open []db.BatchQuestion
	for rows.Next() {
		var question db.BatchQuestion
		if err := rows.Scan(&question.RootID, &question.NodeID, &question.OwnerSessionID, &question.LogicalToken,
			&question.QuestionSeq, &question.ChildSessionID, &question.ParentKey, &question.AssistantMessageID,
			&question.ToolCallID, &question.CallPosition, &question.QuestionText, &question.OptionsJson,
			&question.ExportID, &question.RouteRevision, &question.Phase, &question.DispositionReason,
			&question.CreatedAt, &question.ExpiresAt, &question.EndpointKind, &question.EndpointID,
			&question.HardDeadline, &question.ResumeBy, &question.TimeFloor, &question.RecoveryDecisionID); err != nil {
			return false, err
		}
		open = append(open, question)
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	stillOpen := false
	for _, question := range open {
		ref := QuestionRef{RootID: question.RootID, NodeID: question.NodeID, Token: question.LogicalToken, Sequence: question.QuestionSeq}
		switch question.Phase {
		case PhaseWaiting:
			if _, err := ExpireQuestionTx(ctx, q, ref, now); err != nil {
				if errors.Is(err, ErrRouteExpired) {
					stillOpen = true
					continue
				}
				return false, err
			}
		case PhaseAnswered:
			open, err := reconcileAnsweredQuestion(ctx, q, question, ref, now)
			if err != nil {
				return false, err
			}
			if open {
				stillOpen = true
			}
		}
	}
	return stillOpen, nil
}

// reconcileAnsweredQuestion applies the resume-by deadline of one answered
// question. A question already marked resume_unavailable stays closed, a
// consumed question never reaches this path, and one that can still be
// resumed stays open. The accepted bytes are never touched.
func reconcileAnsweredQuestion(ctx context.Context, q *db.Queries, question db.BatchQuestion, ref QuestionRef, now int64) (bool, error) {
	if question.DispositionReason == "resume_unavailable" || !question.ResumeBy.Valid || now < question.ResumeBy.Int64 {
		return question.DispositionReason != "resume_unavailable", nil
	}
	rows, err := q.TransitionBatchQuestion(ctx, db.TransitionBatchQuestionParams{
		Phase: PhaseAnswered, DispositionReason: "resume_unavailable", TimeFloor: now,
		ResumeBy: question.ResumeBy, ExpectedPhase: PhaseAnswered, RouteRevision: question.RouteRevision,
		RootID: ref.RootID, NodeID: ref.NodeID, LogicalToken: ref.Token, QuestionSeq: ref.Sequence,
	})
	if err != nil {
		return false, err
	}
	if rows != 1 {
		return false, ErrRouteStale
	}
	if _, err := appendWork(ctx, q, ref.RootID, question.OwnerSessionID, "resume_unavailable", ref, now); err != nil {
		return false, err
	}
	return false, nil
}

// Closing at settlement. A node that will never run again closes its question
// in the transaction that settles it; an accepted unused answer keeps its
// bytes (and so keeps its root out of retention).

// settledNodeSQL is true for a batch_nodes row n in a terminalRootStates state.
const settledNodeSQL = `n.state IN ('completed', 'failed', 'cancelled', 'timed_out', 'interrupted', 'skipped')`

// The phase list is literal so the partial index on open questions applies.
const (
	settledQuestionColumns = `SELECT q.root_id, q.node_id, q.logical_token, q.question_seq, q.owner_session_id,
		q.phase, q.route_revision, q.time_floor, q.resume_by, q.expires_at, n.state `
	openSettledSQL = ` AND q.phase IN ('waiting_for_answer', 'answered')
		AND q.disposition_reason <> 'resume_unavailable' AND ` + settledNodeSQL + ` LIMIT ?`
	rootSettledSQL = settledQuestionColumns + `FROM batch_nodes n CROSS JOIN batch_questions q
		ON q.root_id = n.root_id AND q.node_id = n.node_id WHERE n.root_id = ?` + openSettledSQL
	allSettledSQL = settledQuestionColumns + `FROM batch_questions q CROSS JOIN batch_nodes n
		ON n.root_id = q.root_id AND n.node_id = q.node_id WHERE 1` + openSettledSQL
)

// dueQuestionsSQL lists the parked questions of one Runner past their answer
// deadline. Only a delivered park (its image exists) can be expired through
// the engine; a handed-off or adopted root is reconciled at claim instead.
const dueQuestionsSQL = `SELECT q.root_id, q.node_id, q.logical_token, q.question_seq, q.owner_session_id, q.phase
	FROM batch_nodes n CROSS JOIN batch_questions q
		ON q.root_id = n.root_id AND q.node_id = n.node_id AND q.logical_token = n.token
	WHERE n.host_id = ? AND n.runner_id = ? AND n.state IN ('starting', 'running')
		AND q.phase IN ('waiting_for_answer', 'expired') AND q.expires_at <= ?
		AND EXISTS (SELECT 1 FROM batch_park_images p WHERE p.root_id = q.root_id AND p.node_id = q.node_id
			AND p.logical_token = q.logical_token AND p.question_seq = q.question_seq AND p.kind = 'park_published')
		AND NOT EXISTS (SELECT 1 FROM batch_adoptions a WHERE a.root_id = q.root_id AND a.state IN (?, ?))
	ORDER BY q.expires_at LIMIT ?`

type settledQuestion struct {
	question db.BatchQuestion
	state    string
}

func listSettledQuestions(ctx context.Context, q *db.Queries, rootID string, limit int) ([]settledQuestion, error) {
	if limit <= 0 {
		limit = -1
	}
	query, args := allSettledSQL, []any{limit}
	if rootID != "" {
		query, args = rootSettledSQL, []any{rootID, limit}
	}
	rows, err := q.PdbBatchRawQuery(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []settledQuestion
	for rows.Next() {
		var s settledQuestion
		if err := rows.Scan(&s.question.RootID, &s.question.NodeID, &s.question.LogicalToken,
			&s.question.QuestionSeq, &s.question.OwnerSessionID, &s.question.Phase,
			&s.question.RouteRevision, &s.question.TimeFloor, &s.question.ResumeBy,
			&s.question.ExpiresAt, &s.state); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// CloseSettledQuestionsTx closes, on the caller's transaction, at most limit
// (<= 0: all) open questions of settled nodes of rootID ("": every root). A
// waiting question past its TTL expires, one ended by the step's own deadline
// times out, any other is cancelled; an accepted unused answer becomes
// resume_unavailable. It returns the number of questions closed.
func CloseSettledQuestionsTx(ctx context.Context, q *db.Queries, rootID string, now int64, limit int) (int, error) {
	open, err := listSettledQuestions(ctx, q, rootID, limit)
	if err != nil {
		return 0, fmt.Errorf("resume: settled questions: %w", err)
	}
	closed := 0
	for _, s := range open {
		question := s.question
		ref := questionRef(question)
		waiting := question.Phase == PhaseWaiting
		due := question.ExpiresAt.Valid && maxInt64(now, question.TimeFloor) >= question.ExpiresAt.Int64
		switch {
		case waiting && due:
			_, err = ExpireQuestionTx(ctx, q, ref, now)
		case waiting && s.state == "timed_out":
			err = timeOutQuestionTx(ctx, q, question, ref, now)
		default:
			_, err = StopQuestionTx(ctx, q, ref, now)
		}
		// An inconsistent row must not fail the settlement itself.
		if errors.Is(err, ErrNotWaiting) {
			continue
		}
		if err != nil {
			return closed, fmt.Errorf("resume: close question %s: %w", questionRefText(ref), err)
		}
		closed++
	}
	return closed, nil
}

// timeOutQuestionTx records that the step's own deadline ended the wait.
func timeOutQuestionTx(ctx context.Context, q *db.Queries, question db.BatchQuestion, ref QuestionRef, now int64) error {
	floor := maxInt64(now, question.TimeFloor)
	rows, err := q.TransitionBatchQuestion(ctx, db.TransitionBatchQuestionParams{
		Phase: PhaseExpired, DispositionReason: "hard_deadline_exceeded", TimeFloor: floor,
		ResumeBy: question.ResumeBy, ExpectedPhase: PhaseWaiting, RouteRevision: question.RouteRevision,
		RootID: ref.RootID, NodeID: ref.NodeID, LogicalToken: ref.Token, QuestionSeq: ref.Sequence,
	})
	if err != nil {
		return err
	}
	if rows != 1 {
		return ErrRouteStale
	}
	_, err = appendWork(ctx, q, ref.RootID, question.OwnerSessionID, "question_timed_out", ref, floor)
	return err
}

// CloseSettledQuestions is the bounded repair of rows left open on settled
// nodes. Without such a row it takes no write lock.
func CloseSettledQuestions(ctx context.Context, conn *sql.DB, now int64, limit int) (int, error) {
	stuck, err := listSettledQuestions(ctx, db.New(conn), "", limit)
	if err != nil || len(stuck) == 0 {
		return 0, err
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	closed, err := CloseSettledQuestionsTx(ctx, db.New(tx), "", now, limit)
	if err != nil {
		return 0, err
	}
	return closed, tx.Commit()
}

// DueQuestion is an expired parked question whose node the engine must settle.
type DueQuestion struct {
	Ref   QuestionRef
	Owner string
}

// ExpireDueQuestions expires the due parked questions of one Runner and
// returns every expired one whose node is still live. The row transition
// arbitrates against an answer: an accepted one is never returned. A node the
// engine refused stays listed for the next call.
func ExpireDueQuestions(ctx context.Context, conn *sql.DB, host, runner string, now int64, limit int) ([]DueQuestion, error) {
	rows, err := conn.QueryContext(ctx, dueQuestionsSQL, host, runner, now, AdoptionClaimed, AdoptionImported, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var listed []DueQuestion
	var phases []string
	for rows.Next() {
		var d DueQuestion
		var phase string
		if err := rows.Scan(&d.Ref.RootID, &d.Ref.NodeID, &d.Ref.Token, &d.Ref.Sequence, &d.Owner, &phase); err != nil {
			return nil, err
		}
		listed, phases = append(listed, d), append(phases, phase)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows.Close() // the writer pool may hold one connection
	var due []DueQuestion
	var errs []error
	for i, d := range listed {
		if phases[i] == PhaseWaiting {
			receipt, err := ExpireQuestion(ctx, conn, d.Ref, now)
			if errors.Is(err, ErrNotWaiting) || errors.Is(err, ErrRouteStale) || errors.Is(err, ErrRouteExpired) {
				continue
			}
			if err != nil {
				errs = append(errs, err)
				continue
			}
			if receipt == "resume_unavailable" { // answered meanwhile
				continue
			}
		}
		due = append(due, d)
	}
	return due, errors.Join(errs...)
}
