package resume

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"

	"github.com/PHPCraftdream/rush/internal/store/db"
)

const (
	EndpointParentBatch     = "parent_batch"
	EndpointRootAgent       = "root_agent"
	EndpointInvokingProcess = "invoking_process"
)

var ErrRouteNotReached = errors.New("resume: principal was not reached by this question")

type RouteHop struct {
	Kind         string `json:"kind"`
	ID           string `json:"id"`
	EndpointKind string `json:"endpoint_kind"`
}

type RoutePrincipal struct {
	Kind string
	ID   string
}

type RouteAssignment struct {
	Ref              QuestionRef
	ExpectedRevision int64
	Assignee         RoutePrincipal
	EndpointKind     string
	Reason           string
	At               int64
}

type RoutedQuestion struct {
	Question db.BatchQuestion
	Current  db.BatchQuestionRoute
	Reached  []RouteHop
}

func endpointKind(kind string) string {
	if kind == "" {
		return EndpointParentBatch
	}
	return kind
}

func nullableTime(t int64) sql.NullInt64 {
	if t <= 0 {
		return sql.NullInt64{}
	}
	return sql.NullInt64{Int64: t, Valid: true}
}

func minDeadline(a, b int64) int64 {
	if a == 0 || b > 0 && b < a {
		return b
	}
	return a
}

func effectiveTime(now, floor int64) (int64, error) {
	if now <= 0 || floor < 0 {
		return 0, fmt.Errorf("resume: invalid route time: %w", ErrValidation)
	}
	if now < floor {
		return floor, nil
	}
	return now, nil
}

func routeParams(ref QuestionRef) db.GetBatchQuestionParams {
	return db.GetBatchQuestionParams{RootID: ref.RootID, NodeID: ref.NodeID, LogicalToken: ref.Token, QuestionSeq: ref.Sequence}
}

func routeKey(ref QuestionRef) string { return questionRefText(ref) }

func loadRoutes(ctx context.Context, q *db.Queries, ref QuestionRef) ([]db.BatchQuestionRoute, error) {
	return q.ListBatchQuestionRoutes(ctx, db.ListBatchQuestionRoutesParams{
		RootID: ref.RootID, NodeID: ref.NodeID, LogicalToken: ref.Token, QuestionSeq: ref.Sequence,
	})
}

func reachedHops(row db.BatchQuestionRoute) ([]RouteHop, error) {
	var hops []RouteHop
	if err := json.Unmarshal([]byte(row.ReachedHopsJson), &hops); err != nil || len(hops) == 0 || len(hops) > MaxQuestionRouteHops {
		return nil, fmt.Errorf("resume: invalid route history: %w", ErrValidation)
	}
	for _, hop := range hops {
		if !validActorKind(hop.Kind) || hop.ID == "" || !endpointOK(hop.EndpointKind) {
			return nil, fmt.Errorf("resume: invalid route hop: %w", ErrValidation)
		}
	}
	return hops, nil
}

func samePrincipal(h RouteHop, p RoutePrincipal) bool { return h.Kind == p.Kind && h.ID == p.ID }

func routeParamsForHop(ref QuestionRef, rev int64, principal RoutePrincipal, endpoint, reason, hops string, at, grace int64) db.InsertBatchQuestionRouteParams {
	return db.InsertBatchQuestionRouteParams{
		RootID: ref.RootID, NodeID: ref.NodeID, LogicalToken: ref.Token, QuestionSeq: ref.Sequence,
		RouteRevision: rev, PrincipalKind: principal.Kind, PrincipalID: principal.ID,
		RouteReason: reason, AssigneeKind: principal.Kind, AssigneeID: principal.ID,
		EndpointKind: endpoint, EndpointID: principal.ID, ReachedHopsJson: hops,
		AssignedAt: at, GraceDeadline: grace, TimeFloor: at,
	}
}

func validateRoutePrincipal(p RoutePrincipal) error {
	if !validActorKind(p.Kind) {
		return fmt.Errorf("resume: assignee kind: %w", ErrValidation)
	}
	return validID("assignee_id", p.ID, MaxIDBytes)
}

func endpointOK(kind string) bool {
	return kind == EndpointParentBatch || kind == EndpointRootAgent || kind == EndpointInvokingProcess
}

func routeAssignmentValid(in RouteAssignment) error {
	if in.At <= 0 || in.Reason == "" || len(in.Reason) > MaxExportBytes || !json.Valid([]byte(`"`+in.Reason+`"`)) {
		return fmt.Errorf("resume: invalid route assignment: %w", ErrValidation)
	}
	return nil
}

type routedSession struct {
	parent    sql.NullString
	workspace string
}

type queryRower interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func readRoutedSession(ctx context.Context, q queryRower, id string) (routedSession, error) {
	var value routedSession
	err := q.QueryRowContext(ctx, `SELECT parent_session_id, workspace_root FROM sessions WHERE id=?`, id).Scan(&value.parent, &value.workspace)
	return value, err
}

func reachedSession(ctx context.Context, q queryRower, owner, target string) (bool, error) {
	if owner == "" || target == "" {
		return false, nil
	}
	root, err := readRoutedSession(ctx, q, owner)
	if err != nil {
		return false, err
	}
	current := owner
	seen := make(map[string]bool, MaxQuestionRouteHops)
	for depth := 0; depth < MaxQuestionRouteHops; depth++ {
		if current == target {
			return true, nil
		}
		if seen[current] {
			return false, ErrRouteNotReached
		}
		seen[current] = true
		session, err := readRoutedSession(ctx, q, current)
		if err != nil {
			return false, err
		}
		if !session.parent.Valid || session.parent.String == "" {
			return false, nil
		}
		next, err := readRoutedSession(ctx, q, session.parent.String)
		if err != nil {
			return false, err
		}
		if next.workspace != root.workspace {
			return false, ErrRouteUnauthorized
		}
		current = session.parent.String
	}
	return false, ErrRouteNotReached
}

func sessionRouteHops(ctx context.Context, q queryRower, owner, target, endpoint string) ([]RouteHop, error) {
	if endpoint == EndpointInvokingProcess {
		return nil, fmt.Errorf("resume: invoking-process identity must be bound at P: %w", ErrRouteUnauthorized)
	}
	if endpoint != EndpointParentBatch && endpoint != EndpointRootAgent {
		return nil, ErrValidation
	}
	if owner == "" || target == "" {
		return nil, ErrValidation
	}
	root, err := readRoutedSession(ctx, q, owner)
	if err != nil {
		return nil, err
	}
	current := owner
	seen := make(map[string]bool, MaxQuestionRouteHops)
	var hops []RouteHop
	for depth := 0; depth < MaxQuestionRouteHops; depth++ {
		if seen[current] {
			return nil, ErrRouteNotReached
		}
		seen[current] = true
		hops = append(hops, RouteHop{Kind: "session", ID: current, EndpointKind: endpoint})
		if current == target {
			return hops, nil
		}
		session, err := readRoutedSession(ctx, q, current)
		if err != nil {
			return nil, err
		}
		if !session.parent.Valid || session.parent.String == "" {
			return nil, ErrRouteNotReached
		}
		next, err := readRoutedSession(ctx, q, session.parent.String)
		if err != nil {
			return nil, err
		}
		if next.workspace != root.workspace {
			return nil, ErrRouteUnauthorized
		}
		current = session.parent.String
	}
	return nil, ErrRouteNotReached
}

func verifyCurrentForward(ctx context.Context, q queryRower, question db.BatchQuestion, current db.BatchQuestionRoute, target RoutePrincipal, endpoint string) error {
	if endpoint == EndpointInvokingProcess {
		if question.EndpointKind != EndpointInvokingProcess || question.EndpointID == "" || question.EndpointID != target.ID || target.Kind != "human" {
			return ErrRouteUnauthorized
		}
		return nil
	}
	if current.AssigneeKind == "session" {
		session, err := readRoutedSession(ctx, q, current.AssigneeID)
		if err != nil {
			return err
		}
		if target.Kind != "session" || !session.parent.Valid || session.parent.String != target.ID {
			return ErrRouteNotReached
		}
		ok, err := reachedSession(ctx, q, question.OwnerSessionID, target.ID)
		if err != nil {
			return err
		}
		if !ok {
			return ErrRouteUnauthorized
		}
		return nil
	}
	if current.AssigneeKind != "human" || target.Kind != "session" {
		return ErrRouteUnauthorized
	}
	return ErrRouteNotReached
}

// AssignQuestionRoute verifies the first assignment already committed with P.
// Assignment is atomic with P; this idempotent store entry point revalidates
// the bound recipient and never inserts a second initial hop.
func AssignQuestionRoute(ctx context.Context, conn *sql.DB, in RouteAssignment) error {
	if err := ValidateRef(in.Ref); err != nil {
		return err
	}
	if err := validateRoutePrincipal(in.Assignee); err != nil {
		return err
	}
	if err := routeAssignmentValid(in); err != nil {
		return err
	}
	if in.ExpectedRevision != 1 {
		return fmt.Errorf("resume: invalid initial route: %w", ErrValidation)
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	q := db.New(tx)
	question, err := q.GetBatchQuestion(ctx, routeParams(in.Ref))
	if err != nil {
		return err
	}
	if question.RouteRevision != 1 {
		return ErrRouteStale
	}
	assign, err := q.GetBatchQuestionRoute(ctx, db.GetBatchQuestionRouteParams{
		RootID: in.Ref.RootID, NodeID: in.Ref.NodeID, LogicalToken: in.Ref.Token,
		QuestionSeq: in.Ref.Sequence, RouteRevision: 1,
	})
	if err != nil {
		return err
	}
	if assign.AssigneeKind != in.Assignee.Kind || assign.AssigneeID != in.Assignee.ID {
		return ErrRouteUnauthorized
	}
	ok, err := reachedSession(ctx, tx, question.OwnerSessionID, in.Assignee.ID)
	if err != nil {
		return err
	}
	if !ok {
		return ErrRouteUnauthorized
	}
	return nil
}

// ForwardQuestion changes the single current assignee with a revision CAS.
// The old assignment is retained as a reached read hop; a forwarded-to
// identity may not already have been reached.
func ForwardQuestion(ctx context.Context, conn *sql.DB, in RouteAssignment, actor RoutePrincipal) error {
	if err := ValidateRef(in.Ref); err != nil {
		return err
	}
	if err := validateRoutePrincipal(actor); err != nil {
		return err
	}
	if err := validateRoutePrincipal(in.Assignee); err != nil {
		return err
	}
	if err := routeAssignmentValid(in); err != nil {
		return err
	}
	endpoint := endpointKind(in.EndpointKind)
	if in.ExpectedRevision <= 0 || !endpointOK(endpoint) {
		return fmt.Errorf("resume: invalid forward: %w", ErrValidation)
	}
	if actor == in.Assignee {
		return fmt.Errorf("resume: cannot forward to self: %w", ErrValidation)
	}
	if in.ExpectedRevision == math.MaxInt64 {
		return ErrOverflow
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	q := db.New(tx)
	question, err := q.GetBatchQuestion(ctx, routeParams(in.Ref))
	if err != nil {
		return err
	}
	if question.RouteRevision != in.ExpectedRevision {
		return ErrRouteStale
	}
	current, err := q.GetBatchQuestionRoute(ctx, db.GetBatchQuestionRouteParams{
		RootID: in.Ref.RootID, NodeID: in.Ref.NodeID, LogicalToken: in.Ref.Token,
		QuestionSeq: in.Ref.Sequence, RouteRevision: in.ExpectedRevision,
	})
	if err != nil {
		return err
	}
	if current.AssigneeKind != actor.Kind || current.AssigneeID != actor.ID {
		return ErrRouteUnauthorized
	}
	if err := verifyCurrentForward(ctx, tx, question, current, in.Assignee, endpoint); err != nil {
		return err
	}
	hops, err := reachedHops(current)
	if err != nil {
		return err
	}
	for _, hop := range hops {
		if samePrincipal(hop, in.Assignee) {
			return ErrRouteNotReached
		}
	}
	if len(hops) >= MaxQuestionRouteHops {
		return ErrAskCap
	}
	floor, err := effectiveTime(in.At, maxInt64(question.TimeFloor, current.TimeFloor))
	if err != nil {
		return err
	}
	hops = append(hops, RouteHop{Kind: in.Assignee.Kind, ID: in.Assignee.ID, EndpointKind: endpoint})
	encoded, err := json.Marshal(hops)
	if err != nil {
		return err
	}
	if in.ExpectedRevision == math.MaxInt64 {
		return ErrOverflow
	}
	next := in.ExpectedRevision + 1
	deadline := question.ExpiresAt.Int64
	if question.HardDeadline.Valid {
		deadline = minDeadline(deadline, question.HardDeadline.Int64)
	}
	if question.Phase != PhaseWaiting || deadline > 0 && floor >= deadline {
		return ErrRouteExpired
	}
	grace := minDeadline(floor+RouteGraceSeconds, deadline)
	if _, err = q.InsertBatchQuestionRoute(ctx, routeParamsForHop(in.Ref, next, in.Assignee, endpoint, in.Reason, string(encoded), floor, grace)); err != nil {
		return err
	}
	rows, err := q.UpdateBatchQuestionRevision(ctx, db.UpdateBatchQuestionRevisionParams{
		RouteRevision: next, TimeFloor: floor, ResumeBy: question.ResumeBy,
		RootID: in.Ref.RootID, NodeID: in.Ref.NodeID, LogicalToken: in.Ref.Token,
		QuestionSeq: in.Ref.Sequence, ExpectedRevision: in.ExpectedRevision,
	})
	if err != nil {
		return err
	}
	if rows != 1 {
		return ErrRouteStale
	}
	if _, err = appendWork(ctx, q, in.Ref.RootID, question.OwnerSessionID, "question_forwarded", in.Ref, floor, next); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	return nil
}

// ReadQuestionByHop returns an exact question to a principal that was
// actually reached. The callback rechecks current authority; absence fails
// closed. Answer bytes are never returned by this read.
func ReadQuestionByHop(ctx context.Context, conn *sql.DB, ref QuestionRef, principal RoutePrincipal, authorized func(context.Context, RoutePrincipal, db.BatchQuestion) (bool, error)) (RoutedQuestion, error) {
	if err := ValidateRef(ref); err != nil {
		return RoutedQuestion{}, err
	}
	if err := validateRoutePrincipal(principal); err != nil {
		return RoutedQuestion{}, err
	}
	if authorized == nil {
		return RoutedQuestion{}, ErrRouteUnauthorized
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return RoutedQuestion{}, err
	}
	defer tx.Rollback()
	q := db.New(tx)
	question, err := q.GetBatchQuestion(ctx, routeParams(ref))
	if err != nil {
		return RoutedQuestion{}, err
	}
	routes, err := loadRoutes(ctx, q, ref)
	if err != nil {
		return RoutedQuestion{}, err
	}
	var reached []RouteHop
	for _, route := range routes {
		hops, err := reachedHops(route)
		if err != nil {
			return RoutedQuestion{}, err
		}
		for _, hop := range hops {
			if samePrincipal(hop, principal) {
				reached = hops
			}
		}
	}
	if reached == nil {
		return RoutedQuestion{}, ErrRouteNotReached
	}
	ok, err := authorized(ctx, principal, question)
	if err != nil {
		return RoutedQuestion{}, err
	}
	if !ok {
		return RoutedQuestion{}, ErrRouteUnauthorized
	}
	if principal.Kind == "session" {
		ok, err := reachedSession(ctx, tx, question.OwnerSessionID, principal.ID)
		if err != nil {
			return RoutedQuestion{}, err
		}
		if !ok {
			return RoutedQuestion{}, ErrRouteUnauthorized
		}
	}
	current, err := q.GetBatchQuestionRoute(ctx, db.GetBatchQuestionRouteParams{
		RootID: ref.RootID, NodeID: ref.NodeID, LogicalToken: ref.Token,
		QuestionSeq: ref.Sequence, RouteRevision: question.RouteRevision,
	})
	if err != nil {
		return RoutedQuestion{}, err
	}
	return RoutedQuestion{Question: question, Current: current, Reached: reached}, nil
}

// LocalInboxMax bounds one enumeration pass regardless of the caller's cap.
const LocalInboxMax = 128

// EnumerateRootQuestionsByHop lists ONE root's persisted questions: waiting
// ones first, then answered, then closed, so the cap never drops an open one for
// a closed one; (node_id, logical_token, question_seq) order within each. It
// applies the same reached-hop and current-grant checks as ReadQuestionByHop.
// Questions whose outstanding marker is disarmed keep their saved status and
// are still returned with that phase; questions the principal was never
// reached by are skipped without disclosing their existence. Any database
// error is returned as an error, never as an empty inbox. At most cap
// questions are returned; truncated reports that more matching rows exist.
func EnumerateRootQuestionsByHop(ctx context.Context, conn *sql.DB, rootID string, principal RoutePrincipal, cap int, authorized func(context.Context, RoutePrincipal, db.BatchQuestion) (bool, error)) ([]RoutedQuestion, bool, error) {
	if err := validID("root_id", rootID, MaxIDBytes); err != nil {
		return nil, false, err
	}
	if err := validateRoutePrincipal(principal); err != nil {
		return nil, false, err
	}
	if authorized == nil {
		return nil, false, ErrRouteUnauthorized
	}
	if cap <= 0 {
		return nil, false, fmt.Errorf("resume: invalid inbox cap: %w", ErrValidation)
	}
	if cap > LocalInboxMax {
		cap = LocalInboxMax
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback()
	q := db.New(tx)
	rows, err := tx.QueryContext(ctx, `SELECT root_id, node_id, owner_session_id, logical_token, question_seq,
		child_session_id, parent_key, assistant_message_id, tool_call_id, call_position, question_text, options_json,
		export_id, route_revision, phase, disposition_reason, created_at, expires_at, endpoint_kind, endpoint_id,
		hard_deadline, resume_by, time_floor, recovery_decision_id
		FROM batch_questions WHERE root_id=?
		ORDER BY CASE phase WHEN 'waiting_for_answer' THEN 0 WHEN 'answered' THEN 1 ELSE 2 END,
			node_id, logical_token, question_seq LIMIT ?`, rootID, cap+1)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var fetched []db.BatchQuestion
	for rows.Next() {
		var question db.BatchQuestion
		if err := rows.Scan(&question.RootID, &question.NodeID, &question.OwnerSessionID, &question.LogicalToken,
			&question.QuestionSeq, &question.ChildSessionID, &question.ParentKey, &question.AssistantMessageID,
			&question.ToolCallID, &question.CallPosition, &question.QuestionText, &question.OptionsJson,
			&question.ExportID, &question.RouteRevision, &question.Phase, &question.DispositionReason,
			&question.CreatedAt, &question.ExpiresAt, &question.EndpointKind, &question.EndpointID,
			&question.HardDeadline, &question.ResumeBy, &question.TimeFloor, &question.RecoveryDecisionID); err != nil {
			return nil, false, err
		}
		fetched = append(fetched, question)
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	truncated := len(fetched) > cap
	var out []RoutedQuestion
	for _, question := range fetched {
		if len(out) == cap {
			break
		}
		ref := QuestionRef{RootID: question.RootID, NodeID: question.NodeID, Token: question.LogicalToken, Sequence: question.QuestionSeq}
		routes, err := loadRoutes(ctx, q, ref)
		if err != nil {
			return nil, false, err
		}
		var reached []RouteHop
		for _, route := range routes {
			hops, err := reachedHops(route)
			if err != nil {
				return nil, false, err
			}
			for _, hop := range hops {
				if samePrincipal(hop, principal) {
					reached = hops
				}
			}
		}
		if reached == nil {
			continue
		}
		ok, err := authorized(ctx, principal, question)
		if err != nil {
			return nil, false, err
		}
		if !ok {
			continue
		}
		if principal.Kind == "session" {
			ok, err := reachedSession(ctx, tx, question.OwnerSessionID, principal.ID)
			if err != nil {
				return nil, false, err
			}
			if !ok {
				continue
			}
		}
		current, err := q.GetBatchQuestionRoute(ctx, db.GetBatchQuestionRouteParams{
			RootID: ref.RootID, NodeID: ref.NodeID, LogicalToken: ref.Token,
			QuestionSeq: ref.Sequence, RouteRevision: question.RouteRevision,
		})
		if err != nil {
			return nil, false, err
		}
		out = append(out, RoutedQuestion{Question: question, Current: current, Reached: reached})
	}
	return out, truncated, nil
}

// ExpireQuestion records exactly one expiry receipt. At equality the
// deadline has elapsed; hard timeout wins over a question TTL.
func ExpireQuestion(ctx context.Context, conn *sql.DB, ref QuestionRef, observedAt int64) (string, error) {
	if err := ValidateRef(ref); err != nil {
		return "", err
	}
	if observedAt <= 0 {
		return "", ErrValidation
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	receipt, err := ExpireQuestionTx(ctx, db.New(tx), ref, observedAt)
	if err != nil {
		return "", err
	}
	if err := tx.Commit(); err != nil {
		return "", err
	}
	return receipt, nil
}

// ExpireQuestionTx is ExpireQuestion's transactional core on a
// caller-supplied Queries handle inside the CALLER's transaction: no begin,
// no commit, no rollback. Behavior is identical to the wrapper, including
// the refusals and the emitted events.
func ExpireQuestionTx(ctx context.Context, q *db.Queries, ref QuestionRef, observedAt int64) (string, error) {
	if err := ValidateRef(ref); err != nil {
		return "", err
	}
	if observedAt <= 0 {
		return "", ErrValidation
	}
	question, err := q.GetBatchQuestion(ctx, routeParams(ref))
	if err != nil {
		return "", err
	}
	floor, err := effectiveTime(observedAt, question.TimeFloor)
	if err != nil {
		return "", err
	}
	if question.Phase == PhaseAnswered && question.ResumeBy.Valid && floor >= question.ResumeBy.Int64 {
		rows, err := q.TransitionBatchQuestion(ctx, db.TransitionBatchQuestionParams{
			Phase: PhaseAnswered, DispositionReason: "resume_unavailable", TimeFloor: floor,
			ResumeBy: question.ResumeBy, ExpectedPhase: PhaseAnswered, RouteRevision: question.RouteRevision,
			RootID: ref.RootID, NodeID: ref.NodeID, LogicalToken: ref.Token, QuestionSeq: ref.Sequence,
		})
		if err != nil {
			return "", err
		}
		if rows != 1 {
			return "", ErrRouteStale
		}
		if _, err := appendWork(ctx, q, ref.RootID, question.OwnerSessionID, "resume_unavailable", ref, floor); err != nil {
			return "", err
		}
		return "resume_unavailable", nil
	}
	if question.Phase != PhaseWaiting {
		return "", ErrNotWaiting
	}
	deadline, kind, receipt := question.ExpiresAt.Int64, "question_expired", "question_expired"
	if question.HardDeadline.Valid && question.HardDeadline.Int64 > 0 && (deadline == 0 || question.HardDeadline.Int64 <= deadline) {
		deadline, kind, receipt = question.HardDeadline.Int64, "question_timed_out", "hard_deadline_exceeded"
	}
	if deadline == 0 || floor < deadline {
		return "", ErrRouteExpired
	}
	if floor > question.TimeFloor {
		if _, err = q.UpdateBatchQuestionRevision(ctx, db.UpdateBatchQuestionRevisionParams{
			RouteRevision: question.RouteRevision, TimeFloor: floor, ResumeBy: question.ResumeBy,
			RootID: ref.RootID, NodeID: ref.NodeID, LogicalToken: ref.Token,
			QuestionSeq: ref.Sequence, ExpectedRevision: question.RouteRevision,
		}); err != nil {
			return "", err
		}
	}
	rows, transitionErr := q.TransitionBatchQuestion(ctx, db.TransitionBatchQuestionParams{
		Phase: PhaseExpired, DispositionReason: receipt, TimeFloor: floor,
		ResumeBy: question.ResumeBy, ExpectedPhase: PhaseWaiting, RouteRevision: question.RouteRevision,
		RootID: ref.RootID, NodeID: ref.NodeID, LogicalToken: ref.Token, QuestionSeq: ref.Sequence,
	})
	if transitionErr != nil {
		return "", transitionErr
	}
	if rows != 1 {
		return "", ErrRouteStale
	}
	if _, err = appendWork(ctx, q, ref.RootID, question.OwnerSessionID, kind, ref, floor); err != nil {
		return "", err
	}
	return receipt, nil
}

// StopQuestion serializes cancellation intent against answer acceptance on
// the same SQLite writer. Existing accepted receipts are not erased.
func StopQuestion(ctx context.Context, conn *sql.DB, ref QuestionRef, observedAt int64) (string, error) {
	if err := ValidateRef(ref); err != nil {
		return "", err
	}
	if observedAt <= 0 {
		return "", ErrValidation
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	receipt, err := StopQuestionTx(ctx, db.New(tx), ref, observedAt)
	if err != nil {
		return "", err
	}
	if err := tx.Commit(); err != nil {
		return "", err
	}
	return receipt, nil
}

// StopQuestionTx is StopQuestion's transactional core on a caller-supplied
// Queries handle inside the CALLER's transaction: no begin, no commit, no
// rollback. Behavior is identical to the wrapper, including the accepted-
// receipt classification: a consumed answer is untouched, an unconsumed
// answer becomes resume_unavailable with one resume_unavailable event, and
// a waiting question is cancelled with one question_stopped event.
func StopQuestionTx(ctx context.Context, q *db.Queries, ref QuestionRef, observedAt int64) (string, error) {
	if err := ValidateRef(ref); err != nil {
		return "", err
	}
	if observedAt <= 0 {
		return "", ErrValidation
	}
	question, err := q.GetBatchQuestion(ctx, routeParams(ref))
	if err != nil {
		return "", err
	}
	floor, err := effectiveTime(observedAt, question.TimeFloor)
	if err != nil {
		return "", err
	}
	answer, answerErr := q.GetBatchAnswer(ctx, db.GetBatchAnswerParams{
		RootID: ref.RootID, NodeID: ref.NodeID, LogicalToken: ref.Token, QuestionSeq: ref.Sequence,
	})
	if answerErr != nil && !errors.Is(answerErr, sql.ErrNoRows) {
		return "", answerErr
	}
	if answerErr == nil {
		if answer.ConsumedMessageID.Valid || question.Phase != PhaseAnswered {
			return "", ErrNotWaiting
		}
		rows, err := q.TransitionBatchQuestion(ctx, db.TransitionBatchQuestionParams{
			Phase: PhaseAnswered, DispositionReason: "resume_unavailable", TimeFloor: floor,
			ResumeBy: question.ResumeBy, ExpectedPhase: PhaseAnswered, RouteRevision: question.RouteRevision,
			RootID: ref.RootID, NodeID: ref.NodeID, LogicalToken: ref.Token, QuestionSeq: ref.Sequence,
		})
		if err != nil {
			return "", err
		}
		if rows != 1 {
			return "", ErrRouteStale
		}
		if _, err = appendWork(ctx, q, ref.RootID, question.OwnerSessionID, "resume_unavailable", ref, floor); err != nil {
			return "", err
		}
		return "resume_unavailable", nil
	}
	if question.Phase != PhaseWaiting {
		return "", ErrNotWaiting
	}
	rows, transitionErr := q.TransitionBatchQuestion(ctx, db.TransitionBatchQuestionParams{
		Phase: PhaseCancelled, DispositionReason: "stop_requested", TimeFloor: floor,
		ResumeBy: question.ResumeBy, ExpectedPhase: PhaseWaiting, RouteRevision: question.RouteRevision,
		RootID: ref.RootID, NodeID: ref.NodeID, LogicalToken: ref.Token, QuestionSeq: ref.Sequence,
	})
	if transitionErr != nil {
		return "", transitionErr
	}
	if rows != 1 {
		return "", ErrRouteStale
	}
	if _, err = appendWork(ctx, q, ref.RootID, question.OwnerSessionID, "question_stopped", ref, floor); err != nil {
		return "", err
	}
	return "question_stopped", nil
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

// OpenQuestion is the identity of a question not yet consumed or closed.
type OpenQuestion struct {
	Token, Sequence, RouteRevision int64
	Phase                          string
}

// OpenNodeQuestion reads the waiting or answered question of one node of a
// root owner holds; the schema allows a node one.
func OpenNodeQuestion(ctx context.Context, conn *sql.DB, owner, rootID, nodeID string) (OpenQuestion, bool, error) {
	var q OpenQuestion
	err := conn.QueryRowContext(ctx, `SELECT logical_token, question_seq, route_revision, phase
		FROM batch_questions WHERE root_id=? AND node_id=? AND owner_session_id=? AND phase IN (?, ?)`,
		rootID, nodeID, owner, PhaseWaiting, PhaseAnswered).Scan(&q.Token, &q.Sequence, &q.RouteRevision, &q.Phase)
	if errors.Is(err, sql.ErrNoRows) {
		return OpenQuestion{}, false, nil
	}
	return q, err == nil, err
}
