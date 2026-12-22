package resume

// store.go is the transactional P/A1 writer protocol over the generated
// internal/store/db queries (RECEIPTS R-D). Every exported primitive runs on
// ONE caller-provided database handle inside ONE transaction per commit
// point; there is no nested writer, no engine tree borrowing and no second
// scheduler. P = Publish (immutable ask + route fence + ordered work event),
// A1 = Accept (immutable authorized bytes elected once by insert-once CAS on
// the batch_answers primary key), Consume = the unique child tool-result
// receipt CAS, PurgeRoot = the active-debt-gated ordered purge.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/PHPCraftdream/rush/internal/store/db"
)

// HasOutstandingQuestionForChild reports whether the durable resume ledger has
// a question for childSessionID that is waiting/answered or has an unconsumed
// answer. Callers must treat a read error as unknown, not as absence; session
// notices and message text are not authority.
func HasOutstandingQuestionForChild(ctx context.Context, conn *sql.DB, childSessionID string) (bool, error) {
	if childSessionID == "" {
		return false, fmt.Errorf("resume: child question lookup: %w", ErrValidation)
	}
	return hasOutstandingQuestion(ctx, conn, childSessionID, "")
}

// HasOutstandingQuestionForOwner reports whether the durable resume ledger has
// an outstanding question owned by ownerSessionID (any child). It shares the
// fail-closed predicate with HasOutstandingQuestionForChild.
func HasOutstandingQuestionForOwner(ctx context.Context, conn *sql.DB, ownerSessionID string) (bool, error) {
	if ownerSessionID == "" {
		return false, fmt.Errorf("resume: child question lookup: %w", ErrValidation)
	}
	return hasOutstandingQuestion(ctx, conn, "", ownerSessionID)
}

func hasOutstandingQuestion(ctx context.Context, conn *sql.DB, childSessionID, ownerSessionID string) (bool, error) {
	if conn == nil {
		return false, fmt.Errorf("resume: child question lookup: %w", ErrValidation)
	}
	var outstanding bool
	err := conn.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM batch_questions q
		WHERE ((?1 <> '' AND q.child_session_id = ?1) OR (?2 <> '' AND q.owner_session_id = ?2)) AND (
			q.phase IN (?3, ?4) OR EXISTS (
				SELECT 1 FROM batch_answers a
				WHERE a.root_id = q.root_id AND a.node_id = q.node_id
				  AND a.logical_token = q.logical_token AND a.question_seq = q.question_seq
				  AND a.consumed_message_id IS NULL
			)
		)
		-- closed at settlement: the kept answer no longer blocks anything
		AND NOT (q.disposition_reason = 'resume_unavailable' AND EXISTS (SELECT 1 FROM batch_nodes n
			WHERE n.root_id = q.root_id AND n.node_id = q.node_id AND `+settledNodeSQL+`))
	)`, childSessionID, ownerSessionID, PhaseWaiting, PhaseAnswered).Scan(&outstanding)
	if err != nil {
		return false, fmt.Errorf("resume: child question lookup: %w", err)
	}
	return outstanding, nil
}

// terminalRootStates is the batch_nodes state vocabulary of a settled root
// (the complement of the live set pending/starting/running/cancelling).
// Retention may purge a root's resume rows only in these states.
var terminalRootStates = map[string]bool{
	"completed": true, "failed": true, "cancelled": true,
	"timed_out": true, "interrupted": true, "skipped": true,
}

// PublishResult reports the Q elected at P. Replayed marks an identical
// repeated P for the same tool call: the same Q is returned and no new row
// or sequence advance is written.
type PublishResult struct {
	Ref      QuestionRef
	Replayed bool
}

func optionsJSON(options []string) string {
	if len(options) == 0 {
		return "[]"
	}
	b, _ := json.Marshal(options)
	return string(b)
}

func questionRef(q db.BatchQuestion) QuestionRef {
	return QuestionRef{RootID: q.RootID, NodeID: q.NodeID, Token: q.LogicalToken, Sequence: q.QuestionSeq}
}

// eventKey is the full-Q/kind dedupe identity of a work item: kind + the
// complete question address (root row scope + node + token + sequence). Two
// DISTINCT events can therefore never share a key, and a repeated commit of
// the SAME event is idempotent.
func eventKey(kind string, ref QuestionRef, revisions ...int64) string {
	key := fmt.Sprintf("%s:%s:%s:%d:%d", kind, ref.RootID, ref.NodeID, ref.Token, ref.Sequence)
	if len(revisions) > 0 && revisions[0] > 0 {
		key += fmt.Sprintf(":%d", revisions[0])
	}
	return key
}

func questionRefText(ref QuestionRef) string {
	return fmt.Sprintf("%s:%s:%d:%d", ref.RootID, ref.NodeID, ref.Token, ref.Sequence)
}

func validActorKind(kind string) bool {
	return kind == "session" || kind == "token" || kind == "human"
}

// appendWork records one ordered work item for the root with a fresh revision
// and returns the revision the item actually carries. A repeated commit of
// the SAME event (same kind + full Q under the same dedupe key) is
// idempotent and returns the already-recorded revision; a DIFFERENT event
// under the same key is a hard ErrConflict — ON CONFLICT DO NOTHING never
// silently drops a mismatching duplicate. Revision overflow at MaxInt64 is
// refused before any write.
func appendWork(ctx context.Context, q *db.Queries, rootID, ownerID, kind string, ref QuestionRef, createdAt int64, revisions ...int64) (int64, error) {
	validKinds := map[string]bool{
		"question_published": true, "answer_accepted": true, "answer_consumed": true,
		"question_expired": true, "question_cancelled": true, "answer_aborted": true,
		"resume_unavailable": true, "question_forwarded": true, "question_stopped": true,
		"question_timed_out": true,
	}
	if !validKinds[kind] {
		return 0, fmt.Errorf("resume: event kind: %w", ErrValidation)
	}
	dedupe := eventKey(kind, ref, revisions...)
	refText := questionRefText(ref)
	next, err := q.NextBatchResumeEventRevision(ctx, rootID)
	if err != nil {
		return 0, fmt.Errorf("resume: next revision: %w", err)
	}
	if next == math.MaxInt64 {
		return 0, fmt.Errorf("resume: work revision: %w", ErrOverflow)
	}
	rows, err := q.InsertBatchResumeEvent(ctx, db.InsertBatchResumeEventParams{
		RootID: rootID, OwnerSessionID: ownerID, Revision: next + 1,
		Kind: kind, QuestionRef: refText, DedupeKey: dedupe,
		CreatedAt: createdAt,
	})
	if err != nil {
		return 0, err
	}
	if rows == 0 {
		// Lost the UNIQUE (root_id, dedupe_key) race: classify the winner.
		existing, ferr := q.GetBatchResumeEventByKey(ctx, db.GetBatchResumeEventByKeyParams{
			RootID: rootID, DedupeKey: dedupe,
		})
		if ferr != nil {
			return 0, ferr
		}
		if existing.Kind != kind || existing.QuestionRef != refText {
			return 0, fmt.Errorf("resume: work item %q already recorded as %s/%s: %w",
				dedupe, existing.Kind, existing.QuestionRef, ErrConflict)
		}
		return existing.Revision, nil
	}
	return next + 1, nil
}

// validatePublishBinding checks the ask against the reserved tree inside the
// P transaction: the node row must exist for exactly (root, node, owner), the
// ask must carry the node's current token, and the child session binding must
// be the node's bound child with the assistant message really present in that
// child's history and really carrying the ask's tool call as a tool_call part
// at the ask's exact zero-based ordered position. No ask is ever inserted
// against a fabricated address.
// The fetched node row is returned so Publish can derive the node's
// normalized parent identity.
func validatePublishBinding(ctx context.Context, q *db.Queries, ask Ask) (db.BatchNode, error) {
	node, err := q.GetBatchNode(ctx, db.GetBatchNodeParams{
		RootID: ask.RootID, NodeID: ask.NodeID, OwnerSessionID: ask.OwnerSessionID,
	})
	if errors.Is(err, sql.ErrNoRows) {
		return db.BatchNode{}, fmt.Errorf("resume: no reserved node %s/%s for owner %s: %w",
			ask.RootID, ask.NodeID, ask.OwnerSessionID, ErrValidation)
	}
	if err != nil {
		return db.BatchNode{}, err
	}
	if node.Token != ask.Token {
		return db.BatchNode{}, fmt.Errorf("resume: token %d != current %d: %w", ask.Token, node.Token, ErrValidation)
	}
	if !node.ChildSessionID.Valid || node.ChildSessionID.String != ask.ChildSessionID {
		return db.BatchNode{}, fmt.Errorf("resume: child session %q is not the node's bound child: %w", ask.ChildSessionID, ErrValidation)
	}
	message, err := q.GetMessage(ctx, ask.AssistantMessageID)
	if errors.Is(err, sql.ErrNoRows) {
		return db.BatchNode{}, fmt.Errorf("resume: assistant message %s not found: %w", ask.AssistantMessageID, ErrValidation)
	}
	if err != nil {
		return db.BatchNode{}, err
	}
	if message.SessionID != ask.ChildSessionID {
		return db.BatchNode{}, fmt.Errorf("resume: assistant message %s is not in child %s: %w", ask.AssistantMessageID, ask.ChildSessionID, ErrValidation)
	}
	// EXACT placement guard: the ask's tool call must be a real tool_call
	// part of the assistant message at the ask's zero-based ordered position
	// with the ask's exact call id — no ask is bound to a fabricated or
	// misplaced call.
	if !assistantCarriesCall(message.Parts, ask.CallPosition, ask.ToolCallID) {
		return db.BatchNode{}, fmt.Errorf("resume: assistant message %s has no tool_call %s at position %d: %w",
			ask.AssistantMessageID, ask.ToolCallID, ask.CallPosition, ErrValidation)
	}
	return node, nil
}

// NodeQuestionHighWater is the node's highest question sequence across all its
// logical tokens: a resumed continuation asks under a new token, and the
// engine requires the sequence to keep growing.
func NodeQuestionHighWater(ctx context.Context, q *db.Queries, rootID, nodeID string) (int64, error) {
	var high int64
	if err := q.PdbBatchRawQueryRow(ctx, `SELECT COALESCE(MAX(question_seq), 0) FROM batch_questions
		WHERE root_id = ?1 AND node_id = ?2`, rootID, nodeID).Scan(&high); err != nil {
		return 0, fmt.Errorf("resume: question high-water: %w", err)
	}
	return high, nil
}

// Publish commits P: the attempt row, the immutable ask at the next monotone
// sequence, the attempt high-water mark and the ordered work event, together.
// An identical repeated P for the same (child, assistant message, tool call)
// returns the original Q with Replayed=true; a differing body or position for
// the same call fails with ErrConflict; a node that already has an unresolved
// question fails with ErrOpenQuestion.
func Publish(ctx context.Context, conn *sql.DB, ask Ask) (PublishResult, error) {
	if err := ValidateAsk(&ask); err != nil {
		return PublishResult{}, err // refused before any transaction, as before the split
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return PublishResult{}, err
	}
	defer tx.Rollback()
	res, err := PublishTx(ctx, db.New(tx), ask)
	if err != nil {
		return PublishResult{}, err
	}
	if err := tx.Commit(); err != nil {
		return PublishResult{}, err
	}
	return res, nil
}

// PublishTx is Publish's transactional core on a caller-supplied handle
// inside the caller's own transaction (the sessionbatch exact-frame writer
// fuses it with the session_notices marker insert). Behavior is identical to
// the wrapper: validation, replay/conflict classification and every write
// run here; only BeginTx/Commit stay with the wrapper.
func PublishTx(ctx context.Context, q *db.Queries, ask Ask) (PublishResult, error) {
	if err := ValidateAsk(&ask); err != nil {
		return PublishResult{}, err
	}
	node, err := validatePublishBinding(ctx, q, ask)
	if err != nil {
		return PublishResult{}, err
	}
	// The first session assignee is bound at P to the owner itself: a foreign
	// session named by an ask frame is never installed (forwarding moves it
	// up the ancestry later, with its own checks).
	if ask.RoutePrincipalKind == "session" && ask.RoutePrincipalID != ask.OwnerSessionID {
		return PublishResult{}, fmt.Errorf("resume: route principal %s is not the owner %s: %w",
			ask.RoutePrincipalID, ask.OwnerSessionID, ErrRouteUnauthorized)
	}
	// Normalized parent identity for the export uniqueness scope
	// (root, parent, export): parent_key is NOT NULL, and the root node's
	// own parent_id is NULL in batch_nodes, so the root uses the EMPTY
	// STRING as the no-parent sentinel — real node ids are never empty
	// (ValidateAsk and the v1 CHECKs enforce nonempty ids), so '' can never
	// collide with a real parent identity (a NULL parent_key would silently
	// disable the SQLite UNIQUE export scope, which never equates NULLs,
	// and a root_id sentinel would collide with a first-level child whose
	// parent IS the root). Every child node must carry its real parent from
	// the reservation.
	parentKey := ""
	if ask.NodeID != ask.RootID {
		if !node.ParentID.Valid || node.ParentID.String == "" {
			return PublishResult{}, fmt.Errorf("resume: child node %s has no parent: %w", ask.NodeID, ErrValidation)
		}
		parentKey = node.ParentID.String
	}

	if existing, err := q.GetBatchQuestionByCall(ctx, db.GetBatchQuestionByCallParams{
		ChildSessionID: ask.ChildSessionID, AssistantMessageID: ask.AssistantMessageID, ToolCallID: ask.ToolCallID,
	}); err == nil {
		// A replay compares against the INITIAL route: later forwards move the
		// current revision but never rewrite the first assignment.
		initial := ask.RouteRevision
		if initial <= 0 {
			initial = 1
		}
		route, rerr := q.GetBatchQuestionRoute(ctx, db.GetBatchQuestionRouteParams{
			RootID: existing.RootID, NodeID: existing.NodeID, LogicalToken: existing.LogicalToken,
			QuestionSeq: existing.QuestionSeq, RouteRevision: initial,
		})
		if rerr != nil {
			return PublishResult{}, rerr
		}
		same := existing.RootID == ask.RootID && existing.NodeID == ask.NodeID &&
			existing.LogicalToken == ask.Token && existing.QuestionText == ask.QuestionText &&
			existing.CallPosition == ask.CallPosition && existing.RouteRevision >= initial &&
			existing.OptionsJson == optionsJSON(ask.Options) &&
			(existing.ExportID.Valid && existing.ExportID.String == ask.ExportID || !existing.ExportID.Valid && ask.ExportID == "") &&
			route.PrincipalKind == ask.RoutePrincipalKind &&
			route.PrincipalID == ask.RoutePrincipalID &&
			route.RouteReason == ask.RouteReason
		if !same {
			return PublishResult{}, fmt.Errorf("resume: tool call already asked differently: %w", ErrConflict)
		}
		return PublishResult{Ref: questionRef(existing), Replayed: true}, nil
	} else if !errors.Is(err, sql.ErrNoRows) {
		return PublishResult{}, err
	}

	if ask.ExportID != "" {
		var bound int64
		if err := q.PdbBatchRawQueryRow(ctx, `SELECT count(*) FROM batch_questions
			WHERE root_id = ?1 AND parent_key = ?2 AND export_id = ?3`, ask.RootID, parentKey, ask.ExportID).Scan(&bound); err != nil {
			return PublishResult{}, fmt.Errorf("resume: export lookup: %w", err)
		}
		if bound > 0 {
			return PublishResult{}, fmt.Errorf("resume: node %s: %w", ask.NodeID, ErrExportBound)
		}
	}
	if _, err := q.GetOpenBatchQuestionForNode(ctx, ask.NodeID); err == nil {
		return PublishResult{}, fmt.Errorf("resume: node %s: %w", ask.NodeID, ErrOpenQuestion)
	} else if !errors.Is(err, sql.ErrNoRows) {
		return PublishResult{}, err
	}
	// Hard ask caps from the resume design: at most MaxOpenAsksPerOwner open
	// asks per owner session and at most MaxAsksPerRoot questions per root.
	openOwner, err := q.CountOpenBatchQuestionsForOwner(ctx, ask.OwnerSessionID)
	if err != nil {
		return PublishResult{}, err
	}
	if openOwner >= MaxOpenAsksPerOwner {
		return PublishResult{}, fmt.Errorf("resume: %d open asks for owner %s: %w", openOwner, ask.OwnerSessionID, ErrAskCap)
	}
	totalRoot, err := q.CountBatchQuestionsForRoot(ctx, ask.RootID)
	if err != nil {
		return PublishResult{}, err
	}
	if totalRoot >= MaxAsksPerRoot {
		return PublishResult{}, fmt.Errorf("resume: %d questions on root %s: %w", totalRoot, ask.RootID, ErrAskCap)
	}

	attempt, err := q.GetBatchResumeAttempt(ctx, db.GetBatchResumeAttemptParams{
		RootID: ask.RootID, NodeID: ask.NodeID, LogicalToken: ask.Token,
	})
	attemptExisted := true
	if errors.Is(err, sql.ErrNoRows) {
		attemptExisted = false
		high, herr := NodeQuestionHighWater(ctx, q, ask.RootID, ask.NodeID)
		if herr != nil {
			return PublishResult{}, herr
		}
		attempt = db.BatchResumeAttempt{
			OwnerSessionID: ask.OwnerSessionID, AttemptOrdinal: ask.AttemptOrdinal,
			BoundChildSessionID: ask.ChildSessionID, LastQuestionSeq: high,
		}
		if err := q.UpsertBatchResumeAttempt(ctx, db.UpsertBatchResumeAttemptParams{
			RootID: ask.RootID, NodeID: ask.NodeID, OwnerSessionID: ask.OwnerSessionID,
			LogicalToken: ask.Token, AttemptOrdinal: ask.AttemptOrdinal,
			BoundChildSessionID: ask.ChildSessionID, LastQuestionSeq: high, CreatedAt: ask.CreatedAt,
		}); err != nil {
			return PublishResult{}, err
		}
	} else if err != nil {
		return PublishResult{}, err
	}
	// The attempt row's identity is immutable: an EXISTING attempt must
	// belong to the same owner, attempt ordinal and bound child as the ask.
	// A first attempt commits its first question — the freshly written row is
	// never compared against a zero-valued local placeholder.
	if attemptExisted && (attempt.OwnerSessionID != ask.OwnerSessionID ||
		attempt.AttemptOrdinal != ask.AttemptOrdinal ||
		attempt.BoundChildSessionID != ask.ChildSessionID) {
		return PublishResult{}, fmt.Errorf("resume: attempt identity differs from the ask: %w", ErrConflict)
	}
	if attempt.LastQuestionSeq == math.MaxInt64 {
		return PublishResult{}, fmt.Errorf("resume: question sequence: %w", ErrOverflow)
	}

	var exportID sql.NullString
	if ask.ExportID != "" {
		exportID = sql.NullString{String: ask.ExportID, Valid: true}
	}
	if ask.ExpiresAt > 0 && ask.ExpiresAt <= ask.CreatedAt || ask.HardDeadlineAt > 0 && ask.HardDeadlineAt <= ask.CreatedAt {
		return PublishResult{}, fmt.Errorf("resume: deadline is not after publish: %w", ErrValidation)
	}
	if ask.ExpiresAt > 0 && ask.HardDeadlineAt > 0 && ask.ExpiresAt > ask.HardDeadlineAt {
		ask.ExpiresAt = ask.HardDeadlineAt
	}
	questionExpiresAt := ask.ExpiresAt
	if questionExpiresAt == 0 {
		questionExpiresAt = ask.CreatedAt + RouteTTLSeconds
	}
	if ask.HardDeadlineAt > 0 && questionExpiresAt > ask.HardDeadlineAt {
		questionExpiresAt = ask.HardDeadlineAt
	}
	revision := ask.RouteRevision
	if revision <= 0 {
		revision = 1
	}
	inserted, err := q.InsertBatchQuestion(ctx, db.InsertBatchQuestionParams{
		RootID: ask.RootID, NodeID: ask.NodeID, OwnerSessionID: ask.OwnerSessionID,
		LogicalToken: ask.Token, QuestionSeq: attempt.LastQuestionSeq + 1,
		ChildSessionID: ask.ChildSessionID, ParentKey: parentKey,
		AssistantMessageID: ask.AssistantMessageID, ToolCallID: ask.ToolCallID, CallPosition: ask.CallPosition,
		QuestionText: ask.QuestionText, OptionsJson: optionsJSON(ask.Options),
		ExportID: exportID, RouteRevision: revision, Phase: PhaseWaiting,
		CreatedAt: ask.CreatedAt, ExpiresAt: sql.NullInt64{Int64: questionExpiresAt, Valid: true},
		HardDeadline: nullableTime(ask.HardDeadlineAt), TimeFloor: ask.TimeFloor,
		RecoveryDecisionID: ask.RecoveryDecisionID,
		EndpointKind:       endpointKind(ask.EndpointKind), EndpointID: ask.EndpointID,
	})
	if err != nil {
		return PublishResult{}, err
	}
	if err := q.BumpBatchResumeAttemptQuestionSeq(ctx, db.BumpBatchResumeAttemptQuestionSeqParams{
		LastQuestionSeq: inserted.QuestionSeq,
		RootID:          ask.RootID, NodeID: ask.NodeID, LogicalToken: ask.Token,
	}); err != nil {
		return PublishResult{}, err
	}
	// The initial route assignment is durable in the SAME transaction as the
	// question: exactly one immutable row per Q + route revision (primary key).
	hops, _ := json.Marshal([]RouteHop{{
		Kind: ask.RoutePrincipalKind, ID: ask.RoutePrincipalID,
		EndpointKind: endpointKind(ask.EndpointKind),
	}})
	grace := minDeadline(ask.CreatedAt+RouteGraceSeconds, questionExpiresAt)
	if _, err := q.InsertBatchQuestionRoute(ctx, db.InsertBatchQuestionRouteParams{
		RootID: inserted.RootID, NodeID: inserted.NodeID, LogicalToken: inserted.LogicalToken,
		QuestionSeq: inserted.QuestionSeq, RouteRevision: revision,
		PrincipalKind: ask.RoutePrincipalKind, PrincipalID: ask.RoutePrincipalID,
		RouteReason: ask.RouteReason, AssigneeKind: ask.RoutePrincipalKind,
		AssigneeID: ask.RoutePrincipalID, EndpointKind: endpointKind(ask.EndpointKind),
		EndpointID: ask.RoutePrincipalID, ReachedHopsJson: string(hops), AssignedAt: ask.CreatedAt,
		GraceDeadline: grace, TimeFloor: ask.TimeFloor,
	}); err != nil {
		return PublishResult{}, err
	}
	ref := questionRef(inserted)
	if _, err := appendWork(ctx, q, ask.RootID, ask.OwnerSessionID, "question_published", ref, ask.CreatedAt); err != nil {
		return PublishResult{}, err
	}
	return PublishResult{Ref: ref}, nil
}

// receiptFrom answers to a committed batch_answers row.
func receiptFrom(a db.BatchAnswer, replayed bool) Receipt {
	return Receipt{
		Ref:        QuestionRef{RootID: a.RootID, NodeID: a.NodeID, Token: a.LogicalToken, Sequence: a.QuestionSeq},
		AcceptedAt: a.AcceptedAt, AcceptedRevision: a.AcceptedRevision, Replayed: replayed,
	}
}

// replayVerdict classifies an already-committed answer for this question.
// Actor identity is compared FIRST: any actor other than the original one is
// refused with ErrNotOriginalActor and learns nothing about the committed
// payload (not even whether an answer exists). Only the original actor's
// payload is then compared byte-for-byte.
func replayVerdict(ctx context.Context, q *db.Queries, in AnswerInput, existing db.BatchAnswer) (Receipt, error) {
	if existing.ActorSessionID != in.ActorSessionID || existing.ActorKind != in.ActorKind {
		return Receipt{}, fmt.Errorf("resume: replay is not by the original actor: %w", ErrNotOriginalActor)
	}
	if !answerBytesEqual(existing.AnswerText, existing.TextSha256, in.Text) {
		return Receipt{}, fmt.Errorf("resume: answer bytes differ from the committed payload: %w", ErrConflict)
	}
	return receiptFrom(existing, true), nil
}

// authorizedActor enforces the persisted initial route assignment inside the
// accept transaction: the (actor kind, session id) must equal the route's
// (principal kind, principal id) at the question's CURRENT route revision,
// for BOTH a new answer and a replay. A missing route row fails closed.
// NOTE: this is storage-level equality only; the full tenant/ancestry
// authorizer is deliberately NOT implemented here (later ROUTE lane).
func authorizedActor(ctx context.Context, q *db.Queries, question db.BatchQuestion, in AnswerInput) error {
	route, err := q.GetBatchQuestionRoute(ctx, db.GetBatchQuestionRouteParams{
		RootID: question.RootID, NodeID: question.NodeID, LogicalToken: question.LogicalToken,
		QuestionSeq: question.QuestionSeq, RouteRevision: question.RouteRevision,
	})
	if errors.Is(err, sql.ErrNoRows) {
		// Fail closed: no persisted assignment, no answer is ever accepted
		// and no receipt is ever disclosed.
		return fmt.Errorf("resume: no persisted route assignment: %w", ErrValidation)
	}
	if err != nil {
		return err
	}
	if route.PrincipalKind != in.ActorKind || route.PrincipalID != in.ActorSessionID {
		return fmt.Errorf("resume: replay is not by the original actor: %w", ErrNotOriginalActor)
	}
	return nil
}

// Accept commits A1: the immutable authorized answer bytes, elected exactly
// once by insert-once compare-and-set on the batch_answers primary key, the
// W->A phase fence on the current route revision, and the consume-work
// event, together. For an EXISTING answer only the matching ORIGINAL actor
// with the EXACT bytes receives the original receipt — the check runs BEFORE
// the current-route fence, so the original actor's retry still succeeds after
// the question has been reassigned to a new principal, while wrong actors get
// no disclosure. Only a NEW answer is subject to the current assigned-
// principal, stale-route and expiry fences. A lost race against an
// independent writer rolls this transaction back and re-classifies against
// the committed winner. No partial success exists.
func Accept(ctx context.Context, conn *sql.DB, in AnswerInput) (Receipt, error) {
	if err := validateAnswerInput(in); err != nil {
		return Receipt{}, err // refused before any transaction is opened
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return Receipt{}, err
	}
	defer tx.Rollback()
	r, err := AcceptTx(ctx, db.New(tx), in)
	if err != nil {
		var lost *LostRaceReplay
		if errors.As(err, &lost) {
			// Roll back this transaction's partial writes (including the work
			// event appended before the CAS loss); the classified receipt
			// belongs to the committed winner and needs no commit.
			_ = tx.Rollback()
			return lost.Receipt, nil
		}
		return Receipt{}, err
	}
	if err := tx.Commit(); err != nil {
		return Receipt{}, err
	}
	return r, nil
}

// ConsumeResult reports the consume-receipt CAS outcome. Replayed marks a
// repeated consume with the already-recorded message.
type ConsumeResult struct {
	Replayed bool
}

// assistantCallWirePart mirrors the on-disk parts serialization of
// internal/store/message for an assistant tool-call part (parts.go: a
// wrapped "tool_call" part whose data object carries the call's "id",
// the same ToolCall shape content.go serializes with json:"id") without
// importing the package.
type assistantCallWirePart struct {
	Type string `json:"type"`
	Data struct {
		ID string `json:"id"`
	} `json:"data"`
}

// assistantCarriesCall verifies the EXACT placement of the ask's tool call
// inside the assistant message's serialized parts: the zero-based ordered
// position must name a real part that is a tool_call part whose call id is
// exactly the ask's ToolCallID. Any other part type, any other call at that
// position, or a position past the end of the parts array fails.
func assistantCarriesCall(partsJSON string, position int64, toolCallID string) bool {
	var parts []assistantCallWirePart
	if err := json.Unmarshal([]byte(partsJSON), &parts); err != nil {
		return false
	}
	if position < 0 || position >= int64(len(parts)) {
		return false
	}
	return parts[position].Type == "tool_call" && parts[position].Data.ID == toolCallID
}

// consumeWirePart mirrors the on-disk parts serialization of
// internal/store/message (a wrapped "tool_result" part with tool_call_id and
// content in its data object) without importing the package.
type consumeWirePart struct {
	Type string `json:"type"`
	Data struct {
		ToolCallID string `json:"tool_call_id"`
		Content    string `json:"content"`
	} `json:"data"`
}

// toolResultCarries verifies the exact stored answer bytes inside the child
// history message's serialized parts: a tool_result part addressed to this
// question's tool call whose content equals the accepted answer byte-for-byte.
func toolResultCarries(partsJSON, toolCallID, answerText string) bool {
	var parts []consumeWirePart
	if err := json.Unmarshal([]byte(partsJSON), &parts); err != nil {
		return false
	}
	for _, p := range parts {
		if p.Type == "tool_result" && p.Data.ToolCallID == toolCallID && p.Data.Content == answerText {
			return true
		}
	}
	return false
}

// Consume records the unique child tool-result receipt on an answered
// question and advances it to consumed. The consumed message is validated
// against the child history BEFORE any write: it must exist, live in the
// question's child session, carry the tool-result role, and contain the
// exact stored answer bytes for the question's tool call. The WHERE
// consumed_message_id IS NULL predicate is the compare-and-set: a second
// consumer with a different message loses with ErrConflict; the same message
// replays. consumed_revision is NOT caller-supplied: it is the revision of
// the answer_consumed work event appended in the same transaction (mirroring
// accepted_revision, which is the A1 event revision).
func Consume(ctx context.Context, conn *sql.DB, ref QuestionRef, consumedMessageID string, consumedRevision int64) (ConsumeResult, error) {
	if err := ValidateRef(ref); err != nil {
		return ConsumeResult{}, err
	}
	if consumedMessageID == "" || consumedRevision <= 0 {
		return ConsumeResult{}, fmt.Errorf("resume: consume receipt: %w", ErrValidation)
	}
	_ = consumedRevision // receipt revision is derived from the appended event, never the caller input
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return ConsumeResult{}, err
	}
	defer tx.Rollback()
	q := db.New(tx)
	// The wrapper fences on the question's CURRENT route revision, so its
	// observable behavior is exactly the pre-split Consume's: the stale
	// route refusal (ErrRouteStale) can only fire for the exact-frame caller
	// that passes its own observed revision.
	question, err := q.GetBatchQuestion(ctx, db.GetBatchQuestionParams{
		RootID: ref.RootID, NodeID: ref.NodeID, LogicalToken: ref.Token, QuestionSeq: ref.Sequence,
	})
	if errors.Is(err, sql.ErrNoRows) {
		return ConsumeResult{}, fmt.Errorf("resume: no question for ref: %w", ErrUnknownQuestion)
	}
	if err != nil {
		return ConsumeResult{}, err
	}
	res, err := ConsumeTx(ctx, q, ref, question.RouteRevision, consumedMessageID)
	if err != nil {
		return ConsumeResult{}, err
	}
	return res, tx.Commit()
}

// ConsumeTx is Consume's transactional core on a caller-supplied handle
// inside the caller's own transaction (the sessionbatch child-answer
// consumer fuses it with the tool-result message insert). The exact question
// is reloaded here, and a route revision mismatch fails with ErrRouteStale
// BEFORE any write (including the answer_consumed work event). The replay
// classification still precedes the route fence, mirroring Accept: an exact
// same-message replay returns Replayed=true even after a route reassignment.
func ConsumeTx(ctx context.Context, q *db.Queries, ref QuestionRef, routeRev int64, consumedMessageID string) (ConsumeResult, error) {
	if err := ValidateRef(ref); err != nil {
		return ConsumeResult{}, err
	}
	if consumedMessageID == "" || routeRev <= 0 {
		return ConsumeResult{}, fmt.Errorf("resume: consume receipt: %w", ErrValidation)
	}
	answer, err := q.GetBatchAnswer(ctx, db.GetBatchAnswerParams{
		RootID: ref.RootID, NodeID: ref.NodeID, LogicalToken: ref.Token, QuestionSeq: ref.Sequence,
	})
	if errors.Is(err, sql.ErrNoRows) {
		return ConsumeResult{}, fmt.Errorf("resume: no answer for ref: %w", ErrUnknownQuestion)
	}
	if err != nil {
		return ConsumeResult{}, err
	}
	if answer.ConsumedMessageID.Valid {
		if answer.ConsumedMessageID.String != consumedMessageID {
			return ConsumeResult{}, fmt.Errorf("resume: already consumed by %s: %w", answer.ConsumedMessageID.String, ErrConflict)
		}
		return ConsumeResult{Replayed: true}, nil
	}
	question, err := q.GetBatchQuestion(ctx, db.GetBatchQuestionParams{
		RootID: ref.RootID, NodeID: ref.NodeID, LogicalToken: ref.Token, QuestionSeq: ref.Sequence,
	})
	if err != nil {
		return ConsumeResult{}, err
	}
	// Exact-frame route fence: refuses BEFORE any write (message history
	// validation below is read-only; the first write is the work event).
	if question.RouteRevision != routeRev {
		return ConsumeResult{}, fmt.Errorf("resume: route revision %d != current %d: %w",
			routeRev, question.RouteRevision, ErrRouteStale)
	}
	// A stop or an expired resume window leaves the question answered but
	// unavailable: C must lose against it, never both outcomes.
	if question.DispositionReason == "resume_unavailable" {
		return ConsumeResult{}, fmt.Errorf("resume: answer is unavailable for question %s: %w",
			questionRefText(ref), ErrNotWaiting)
	}
	message, err := q.GetMessage(ctx, consumedMessageID)
	if errors.Is(err, sql.ErrNoRows) {
		return ConsumeResult{}, fmt.Errorf("resume: consume message %s not found: %w", consumedMessageID, ErrValidation)
	}
	if err != nil {
		return ConsumeResult{}, err
	}
	if message.SessionID != question.ChildSessionID {
		return ConsumeResult{}, fmt.Errorf("resume: consume message %s is not in the question's child session %s: %w",
			consumedMessageID, question.ChildSessionID, ErrConflict)
	}
	if message.Role != "tool" {
		return ConsumeResult{}, fmt.Errorf("resume: consume message %s has role %s, not a tool result: %w",
			consumedMessageID, message.Role, ErrConflict)
	}
	if !toolResultCarries(message.Parts, question.ToolCallID, answer.AnswerText) {
		return ConsumeResult{}, fmt.Errorf("resume: consume message %s does not carry the stored answer bytes for call %s: %w",
			consumedMessageID, question.ToolCallID, ErrConflict)
	}
	// Append the C work event FIRST and persist its actual revision as the
	// receipt's consumed_revision. Idempotent same-C replay returns the
	// already-recorded revision; a different event under the same dedupe key
	// is ErrConflict and (like every later error here) rolls back the whole
	// transaction, including this append.
	eventRev, err := appendWork(ctx, q, ref.RootID, question.OwnerSessionID, "answer_consumed", ref, question.CreatedAt)
	if err != nil {
		return ConsumeResult{}, err
	}
	rows, err := q.ConsumeBatchAnswer(ctx, db.ConsumeBatchAnswerParams{
		ConsumedMessageID: sql.NullString{String: consumedMessageID, Valid: true},
		ConsumedRevision:  sql.NullInt64{Int64: eventRev, Valid: true},
		RootID:            ref.RootID, NodeID: ref.NodeID, LogicalToken: ref.Token, QuestionSeq: ref.Sequence,
	})
	if err != nil {
		return ConsumeResult{}, err
	}
	if rows == 0 {
		return ConsumeResult{}, fmt.Errorf("resume: consume lost: %w", ErrConflict)
	}
	if err := q.SetBatchQuestionPhase(ctx, db.SetBatchQuestionPhaseParams{
		Phase: PhaseConsumed, DispositionReason: "consumed",
		RootID: ref.RootID, NodeID: ref.NodeID, LogicalToken: ref.Token, QuestionSeq: ref.Sequence,
	}); err != nil {
		return ConsumeResult{}, err
	}
	question, err = q.GetBatchQuestion(ctx, db.GetBatchQuestionParams{
		RootID: ref.RootID, NodeID: ref.NodeID, LogicalToken: ref.Token, QuestionSeq: ref.Sequence,
	})
	if err != nil {
		return ConsumeResult{}, err
	}
	return ConsumeResult{}, nil
}

// StoredAnswerTx loads the exact committed question and its accepted answer
// inside the caller's transaction, for a fused writer that must build the
// child tool-result from the stored bytes BEFORE inserting any message.
func StoredAnswerTx(ctx context.Context, q *db.Queries, ref QuestionRef) (db.BatchQuestion, db.BatchAnswer, error) {
	if err := ValidateRef(ref); err != nil {
		return db.BatchQuestion{}, db.BatchAnswer{}, err
	}
	question, err := q.GetBatchQuestion(ctx, db.GetBatchQuestionParams{
		RootID: ref.RootID, NodeID: ref.NodeID, LogicalToken: ref.Token, QuestionSeq: ref.Sequence,
	})
	if errors.Is(err, sql.ErrNoRows) {
		return db.BatchQuestion{}, db.BatchAnswer{}, fmt.Errorf("resume: no question for ref: %w", ErrUnknownQuestion)
	}
	if err != nil {
		return db.BatchQuestion{}, db.BatchAnswer{}, err
	}
	answer, err := q.GetBatchAnswer(ctx, db.GetBatchAnswerParams{
		RootID: ref.RootID, NodeID: ref.NodeID, LogicalToken: ref.Token, QuestionSeq: ref.Sequence,
	})
	if errors.Is(err, sql.ErrNoRows) {
		return db.BatchQuestion{}, db.BatchAnswer{}, fmt.Errorf("resume: no answer for ref: %w", ErrUnknownQuestion)
	}
	if err != nil {
		return db.BatchQuestion{}, db.BatchAnswer{}, err
	}
	return question, answer, nil
}

// ConsumedReceiptTx reports whether ref's answer is already consumed; when
// it is, the recorded receipt message is validated against the exact
// question (child session, tool role, exact stored answer bytes for the
// question's tool call) before its identity is disclosed, and any mismatch
// is a hard ErrConflict. A not-yet-consumed answer returns ok=false.
func ConsumedReceiptTx(ctx context.Context, q *db.Queries, ref QuestionRef) (string, bool, error) {
	question, answer, err := StoredAnswerTx(ctx, q, ref)
	if err != nil {
		return "", false, err
	}
	if !answer.ConsumedMessageID.Valid {
		return "", false, nil
	}
	messageID := answer.ConsumedMessageID.String
	message, err := q.GetMessage(ctx, messageID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, fmt.Errorf("resume: consume receipt message %s is gone: %w", messageID, ErrConflict)
	}
	if err != nil {
		return "", false, err
	}
	if message.SessionID != question.ChildSessionID {
		return "", false, fmt.Errorf("resume: consume receipt message %s is not in the question's child session %s: %w",
			messageID, question.ChildSessionID, ErrConflict)
	}
	if message.Role != "tool" {
		return "", false, fmt.Errorf("resume: consume receipt message %s has role %s, not a tool result: %w",
			messageID, message.Role, ErrConflict)
	}
	if !toolResultCarries(message.Parts, question.ToolCallID, answer.AnswerText) {
		return "", false, fmt.Errorf("resume: consume receipt message %s does not carry the stored answer bytes for call %s: %w",
			messageID, question.ToolCallID, ErrConflict)
	}
	return messageID, true, nil
}

// PurgeRoot removes a finished root's resume rows (attempts cascade the
// questions, the questions cascade the answers) and its ordered work ledger.
// It refuses a missing or still-live root (not in a terminal batch_nodes
// state) before touching any resume data, and it refuses while any active
// debt remains: an unresolved ask ('waiting_for_answer'/'answered') OR an
// answer row with no consume receipt yet. The answer side is deliberately
// phase-independent: an unconsumed answer stays debt even after its
// question's phase moves to 'aborted'/'cancelled'/'expired' — debt is never
// deleted silently.
// rootID is the node_id of the root row in batch_nodes.
func PurgeRoot(ctx context.Context, conn *sql.DB, rootID string) error {
	if strings.TrimSpace(rootID) == "" {
		return fmt.Errorf("resume: root_id: %w", ErrValidation)
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	q := db.New(tx)
	state, err := q.GetBatchResumeRootState(ctx, rootID)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("resume: root %s not found: %w", rootID, ErrValidation)
	}
	if err != nil {
		return err
	}
	if !terminalRootStates[state] {
		return fmt.Errorf("resume: root %s state %s is not terminal: %w", rootID, state, ErrNotTerminal)
	}
	debt, err := q.CountBatchQuestionsWithDebt(ctx, rootID)
	if err != nil {
		return err
	}
	if debt > 0 {
		return fmt.Errorf("resume: %d questions with active debt: %w", debt, ErrActiveDebt)
	}
	if err := q.DeleteBatchResumeAttempts(ctx, rootID); err != nil {
		return err
	}
	if err := q.DeleteBatchResumeEvents(ctx, rootID); err != nil {
		return err
	}
	return tx.Commit()
}

// ListWork returns the root's ordered durable work ledger (ascending
// revision). Off-process callers poll this instead of scanning notices.
func ListWork(ctx context.Context, conn *sql.DB, rootID string) ([]db.BatchResumeEvent, error) {
	return db.New(conn).ListBatchResumeEvents(ctx, rootID)
}
