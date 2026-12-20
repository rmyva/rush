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
	open, err := reconcileRootDeadlinesTx(ctx, tx, rootID, owner, now)
	if err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return open, nil
}

// reconcileRootDeadlinesTx is the transactional core of
// ReconcileRootDeadlines on a caller-supplied transaction.
func reconcileRootDeadlinesTx(ctx context.Context, tx *sql.Tx, rootID, owner string, now int64) (bool, error) {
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
