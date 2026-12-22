package sessionbatch

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	sessionnotice "github.com/PHPCraftdream/rush/internal/session/state/sessionnotice"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/google/uuid"
)

var (
	ErrBatchControlStale = errors.New("batch control: stale incarnation")
	// ErrBatchControlHostDeadSettled accompanies ErrBatchControlStale when the
	// stop found the host dead and settled the root instead of cancelling it.
	ErrBatchControlHostDeadSettled = errors.New("batch control: the host is dead, the root was settled as interrupted")
	ErrBatchControlHostMismatch    = errors.New("batch control: host mismatch")
	ErrBatchControlTerminal        = errors.New("batch control: terminal target")
	ErrBatchControlUnknownHost     = errors.New("batch control: unknown host")
)

type BatchControlTarget struct{ Owner, Host, Root, Node string }

func batchControlTarget(ctx context.Context, q *db.Queries, t BatchControlTarget) (db.BatchNode, error) {
	n, err := q.GetBatchNode(ctx, db.GetBatchNodeParams{OwnerSessionID: t.Owner, RootID: t.Root, NodeID: t.Node})
	if errors.Is(err, sql.ErrNoRows) {
		return n, ErrBatchControlStale
	}
	if err != nil {
		return n, err
	}
	if n.HostID != t.Host {
		return n, ErrBatchControlHostMismatch
	}
	r, err := q.GetBatchRoot(ctx, db.GetBatchRootParams{RootID: t.Root, OwnerSessionID: t.Owner})
	if err != nil {
		return n, err
	}
	if !batchStateLive(r.State) {
		return n, ErrBatchControlStale
	}
	if !batchStateLive(n.State) {
		return n, ErrBatchControlTerminal
	}
	return n, nil
}

// BatchSettleDeadHostRoot settles ONE root whose host is provably dead through
// the per-root transaction dead-host recovery uses. Only a (HostStatusDead,
// nil probe error) verdict writes; alive, unknown, own, missing hosts and
// non-candidates are no-ops. wake turns the recovery notice into a reaction
// turn naming the root's age and the files left on disk.
func (s *BatchStore) BatchSettleDeadHostRoot(ctx context.Context, owner, root string, probe BatchHostProbe, wake bool) (BatchRecoveryOutcome, error) {
	var out BatchRecoveryOutcome
	if root == "" || probe == nil {
		return out, errors.New("batch settle: missing root or host probe")
	}
	listed, err := s.batchRecoveryCandidateByID(ctx, root)
	if errors.Is(err, sql.ErrNoRows) {
		return out, nil
	}
	if err != nil {
		return out, err
	}
	if owner != "" && listed.OwnerSessionID != owner || listed.HostID == "" || sessionhosts.IsOwnHostID(listed.HostID) {
		return out, nil
	}
	if status, perr := probe(listed.HostID); status != sessionhosts.HostStatusDead || perr != nil {
		return out, perr
	}
	if out, err = s.batchRecoverRoot(ctx, listed); err != nil || !wake || out.Interrupted == 0 {
		return out, err
	}
	var createdAt int64
	if err = s.writer.QueryRowContext(ctx, `SELECT created_at FROM batch_nodes WHERE node_id = ?1 AND owner_session_id = ?2`, listed.RootID, listed.OwnerSessionID).Scan(&createdAt); err != nil {
		return out, err
	}
	now := time.Now().Unix()
	summary := fmt.Sprintf("Host lost after %s; execution was not resumed. Files left on disk are kept.", time.Duration(max(now-createdAt, 0))*time.Second)
	// Root row only: descendants keep their own outcome. A notice another driver
	// has pulled meanwhile is not offered twice.
	_, err = db.New(s.writer).PdbBatchRawExec(ctx, `UPDATE batch_nodes SET wake = 1, outcome_summary = ?1, updated_at = ?2 WHERE root_id = ?3 AND node_id = ?3 AND owner_session_id = ?4 AND notice_selected = 1 AND delivery = 'pending'`, summary, now, listed.RootID, listed.OwnerSessionID)
	return out, err
}

// BatchRequestStop rejects deleted/wrong-owner/wrong-host targets without
// persistence; dead hosts use recovery, never cancellation.
func (s *BatchStore) BatchRequestStop(ctx context.Context, t BatchControlTarget, probe BatchHostProbe) (db.BatchControlRequest, error) {
	var empty db.BatchControlRequest
	if _, err := batchControlTarget(ctx, db.New(s.writer), t); err != nil {
		return empty, err
	}
	if probe == nil {
		return empty, ErrBatchControlUnknownHost
	}
	status, err := probe(t.Host)
	if err != nil {
		return empty, errors.Join(ErrBatchControlUnknownHost, err)
	}
	switch status {
	case sessionhosts.HostStatusDead:
		settled, settleErr := s.BatchSettleDeadHostRoot(ctx, t.Owner, t.Root, probe, true)
		_, err = s.BatchRecoverDeadHost(ctx, t.Host, probe)
		if settleErr == nil && settled.Interrupted > 0 {
			settleErr = ErrBatchControlHostDeadSettled
		}
		return empty, errors.Join(ErrBatchControlStale, settleErr, err)
	case sessionhosts.HostStatusAlive:
	default:
		return empty, ErrBatchControlUnknownHost
	}
	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return empty, err
	}
	defer tx.Rollback()
	q := db.New(tx)
	if err = q.BatchRetentionWriter(ctx); err != nil {
		return empty, err
	}
	if _, err = batchControlTarget(ctx, q, t); err != nil {
		return empty, err
	}
	// The existing creation API is intentionally not called: it owns a different writer.
	r, err := q.CreateBatchControlRequest(ctx, db.CreateBatchControlRequestParams{RequestID: uuid.NewString(), OwnerSessionID: t.Owner, HostID: t.Host, RootID: t.Root, NodeID: t.Node, CreatedAt: time.Now().Unix()})
	if err != nil {
		return empty, err
	}
	return r, tx.Commit()
}

func (s *BatchStore) BatchReadControl(ctx context.Context, t BatchControlTarget, id string) (db.BatchControlRequest, error) {
	r, err := db.New(s.writer).GetBatchControlRequest(ctx, db.GetBatchControlRequestParams{RequestID: id, OwnerSessionID: t.Owner, HostID: t.Host, RootID: t.Root})
	if errors.Is(err, sql.ErrNoRows) || (err == nil && r.NodeID != t.Node) {
		return db.BatchControlRequest{}, ErrBatchControlStale
	}
	return r, err
}

func (s *BatchStore) BatchWaitControl(ctx context.Context, t BatchControlTarget, id string) (db.BatchControlRequest, error) {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		r, err := s.BatchReadControl(ctx, t, id)
		if err != nil || r.Status == "answered" {
			return r, err
		}
		select {
		case <-ctx.Done():
			return r, ctx.Err()
		case <-ticker.C:
		}
	}
}

// BatchControlAccepted is proof of an accepted AND committed exact-node Stop
// (Sequence must be positive; Stop intent never synthesizes settlement).
type BatchControlAccepted struct {
	Code     string
	Sequence int64
}

// BatchControlCommit must fence Owner/Host/Root/Node in the owning Runner and
// deduplicate RequestID; return only after the accepted transition commits.
type BatchControlCommit func(context.Context, db.BatchControlRequest) (BatchControlAccepted, error)

// BatchControlPump is explicitly serial: ONE pump per owning Runner incarnation;
// host identity is supplied by that boundary, not requester input.
type BatchControlPump struct {
	mu     sync.Mutex
	store  *BatchStore
	host   string
	commit BatchControlCommit
}

func NewBatchControlPump(s *BatchStore, owningHost string, commit BatchControlCommit) *BatchControlPump {
	return &BatchControlPump{store: s, host: owningHost, commit: commit}
}

func (p *BatchControlPump) Pump(ctx context.Context, owner, root string) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.host == "" || p.commit == nil {
		return 0, ErrBatchControlHostMismatch
	}
	r, err := db.New(p.store.writer).GetBatchRoot(ctx, db.GetBatchRootParams{RootID: root, OwnerSessionID: owner})
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrBatchControlStale
	}
	if err != nil {
		return 0, err
	}
	if r.HostID != p.host {
		return 0, ErrBatchControlHostMismatch
	}
	requests, err := p.store.PendingControls(ctx, owner, p.host, root)
	if err != nil {
		return 0, err
	}
	count := 0
	for _, request := range requests {
		t := BatchControlTarget{Owner: owner, Host: p.host, Root: root, Node: request.NodeID}
		current, e := p.store.BatchReadControl(ctx, t, request.RequestID)
		if e != nil {
			return count, e
		}
		if current.Status != "pending" {
			continue
		}
		if _, e = batchControlTarget(ctx, db.New(p.store.writer), t); e != nil {
			if errors.Is(e, ErrBatchControlTerminal) || errors.Is(e, ErrBatchControlStale) {
				if e = p.answerClosed(ctx, t, current.RequestID); e != nil {
					return count, e
				}
				count++
				continue
			}
			return count, e
		}
		accepted, e := p.commit(ctx, current)
		if e != nil {
			return count, e
		}
		if accepted.Sequence <= 0 || accepted.Code == "" {
			return count, session.ErrBatchProjectionConflict
		}
		// Exact identity CAS; answered controls are never redelivered by this pump.
		e = p.store.AnswerControl(ctx, db.AnswerBatchControlRequestParams{RequestID: current.RequestID, OwnerSessionID: owner, HostID: p.host, RootID: root, NodeID: current.NodeID, RunnerID: current.RunnerID, AnswerCode: accepted.Code, AnswerSequence: sql.NullInt64{Int64: accepted.Sequence, Valid: true}, AnsweredAt: sql.NullInt64{Int64: time.Now().Unix(), Valid: true}})
		if e != nil {
			return count, e
		}
		count++
	}
	return count, nil
}

// answerClosed validates and answers terminal races in one writer transaction.
func (p *BatchControlPump) answerClosed(ctx context.Context, t BatchControlTarget, id string) error {
	tx, err := p.store.writer.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	q := db.New(tx)
	if err = q.BatchRetentionWriter(ctx); err != nil {
		return err
	}
	root, err := q.GetBatchRoot(ctx, db.GetBatchRootParams{RootID: t.Root, OwnerSessionID: t.Owner})
	if err != nil {
		return err
	}
	node, err := q.GetBatchNode(ctx, db.GetBatchNodeParams{RootID: t.Root, NodeID: t.Node, OwnerSessionID: t.Owner})
	if err != nil {
		return err
	}
	if root.HostID != p.host || node.HostID != p.host {
		return ErrBatchControlHostMismatch
	}
	if node.RunnerID != root.RunnerID {
		return session.ErrBatchProjectionConflict
	}
	code := "terminal"
	if !batchStateLive(root.State) {
		code = "stale"
	} else if batchStateLive(node.State) {
		return session.ErrBatchProjectionConflict
	}
	sequence := root.RootSequence
	if node.ProjectionSequence > sequence {
		sequence = node.ProjectionSequence
	}
	if sequence <= 0 {
		return session.ErrBatchProjectionConflict
	}
	err = session.BatchRequireRow(q.AnswerBatchControlRequest(ctx, db.AnswerBatchControlRequestParams{RequestID: id, OwnerSessionID: t.Owner, RootID: t.Root, NodeID: t.Node, HostID: p.host, RunnerID: node.RunnerID, AnswerCode: code, AnswerSequence: sql.NullInt64{Int64: sequence, Valid: true}, AnsweredAt: sql.NullInt64{Int64: time.Now().Unix(), Valid: true}}))
	if err != nil {
		return err
	}
	return tx.Commit()
}

// BatchPublishQuestion durably publishes one held batch question, resolving
// the node's root, incarnation token and live state in the serialized writer
// transaction before the exact-header idempotency insert.
func (s *BatchStore) BatchPublishQuestion(ctx context.Context, owner, node string, token int64, marker, text string, asks ...resume.Ask) (retErr error) {
	switch len(asks) {
	case 0:
		return s.batchPublishQuestionMarker(ctx, owner, node, token, marker, text)
	case 1:
		return s.BatchPublishQuestionExact(ctx, owner, node, token, marker, text, asks[0])
	default:
		return errors.New("batch store: at most one ask per question")
	}
}

// batchPublishQuestionMarker is the legacy marker-only publish path, kept
// byte-identically for zero-ask BatchPublishQuestion callers.
func (s *BatchStore) batchPublishQuestionMarker(ctx context.Context, owner, node string, token int64, marker, text string) (retErr error) {
	if owner == "" || node == "" || token <= 0 || marker == "" || !strings.HasSuffix(marker, "\n") {
		return errors.New("batch store: invalid question identity")
	}
	// Refusals and duplicates are decided before admission.
	if err := batchQuestionCheckLive(ctx, s.writer, owner, node, token); err != nil {
		return err
	}
	if duplicate, err := batchQuestionDuplicate(ctx, s.writer, owner, marker); err != nil {
		return fmt.Errorf("batch store: question insert: %w", err)
	} else if duplicate {
		return nil
	}
	release, admission, err := session.AdmitFinalizationMutation(ctx, s.writer, owner)
	if release != nil {
		defer func() { retErr = session.BatchCommitReleaseError(retErr, release()) }()
	}
	if err != nil {
		return session.FinalizationFenceError(err)
	}
	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("batch store: question begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := session.ValidateBatchFinalizationTx(ctx, tx, []string{owner}, admission); err != nil {
		return session.FinalizationFenceError(err)
	}
	if err := batchQuestionCheckLive(ctx, tx, owner, node, token); err != nil {
		return err
	}
	inserted, err := insertBatchQuestionMarker(ctx, tx, owner, marker, text)
	if err != nil {
		return err
	}
	if inserted == 0 {
		// Exact identity already durably published: dedup hit, commit the
		// validated read and report success so concurrent publishers agree.
		return tx.Commit()
	}
	if err := session.ValidateBatchFinalizationTx(ctx, tx, []string{owner}, admission); err != nil {
		return session.FinalizationFenceError(err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("batch store: question commit: %w", err)
	}
	return nil
}

// insertBatchQuestionMarker is the exact-header idempotency insert into the
// session_notices outbox; shared by both publish paths.
func insertBatchQuestionMarker(ctx context.Context, tx *sql.Tx, owner, marker, text string) (int64, error) {
	res, err := tx.ExecContext(ctx, `INSERT INTO session_notices (owner, kind, text, wake, delivery, job_tool_call_id, created_at, updated_at)
SELECT ?, ?, ?, 1, 'pending', NULL, ?, ?
WHERE NOT EXISTS (SELECT 1 FROM session_notices WHERE owner = ? AND kind = ? AND substr(text, 1, length(?)) = ?)`,
		owner, sessionnotice.NoticeKindChildQuestion, text, time.Now().Unix(), time.Now().Unix(),
		owner, sessionnotice.NoticeKindChildQuestion, marker, marker)
	if err != nil {
		return 0, fmt.Errorf("batch store: question insert: %w", err)
	}
	inserted, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("batch store: question insert: %w", err)
	}
	return inserted, nil
}

// BatchExportedAnswer reads the sealed exported answer of one node: the
// consumed answer of its exported question, asked by the node's bound child.
// found is false when there is none.
func (s *BatchStore) BatchExportedAnswer(ctx context.Context, node jobbatch.ID) (string, bool, error) {
	var text string
	err := s.writer.QueryRowContext(ctx, `SELECT a.answer_text FROM batch_nodes n
JOIN batch_questions q ON q.root_id = n.root_id AND q.node_id = n.node_id
  AND q.child_session_id = n.child_session_id AND q.export_id IS NOT NULL
JOIN batch_answers a ON a.root_id = q.root_id AND a.node_id = q.node_id
  AND a.logical_token = q.logical_token AND a.question_seq = q.question_seq
WHERE n.node_id = ? AND a.decision_kind = 'answer' AND a.consumed_message_id IS NOT NULL`, string(node)).Scan(&text)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("batch store: exported answer of %s: %w", node, err)
	}
	return text, true, nil
}

// ErrBatchChildAnswerIdentity fences the exact-frame child-answer consume.
var ErrBatchChildAnswerIdentity = errors.New("batch child answer: invalid consume identity")

// batchChildAnswerFence fences caller owner/child against the stored question.
func batchChildAnswerFence(question db.BatchQuestion, owner, childSessionID string) error {
	if question.OwnerSessionID != owner {
		return fmt.Errorf("%w: owner %q is not the question's owner %q",
			ErrBatchChildAnswerIdentity, owner, question.OwnerSessionID)
	}
	if question.ChildSessionID != childSessionID {
		return fmt.Errorf("%w: child session %q is not the question's bound child %q",
			ErrBatchChildAnswerIdentity, childSessionID, question.ChildSessionID)
	}
	return nil
}

// BatchConsumeChildAnswer is the exact-frame C for a resumable batch
// question: ONE writer transaction loads the exact committed question and
// accepted answer (resume.StoredAnswerTx), inserts the child tool-result
// message built from the STORED bytes into the exact child session, then
// records the consume CAS, the answer_consumed event/revision and the phase
// via resume.ConsumeTx. An exact replay returns the saved message
// identity with consumed=true and writes nothing; a receipt that does not
// match the question's frame fails. Any failure after the message insert
// rolls the message back with the receipt.
func (s *BatchStore) BatchConsumeChildAnswer(ctx context.Context, messages message.Service, owner, childSessionID string, ref resume.QuestionRef, routeRev int64, params message.CreateMessageParams) (msg message.Message, consumed bool, retErr error) {
	if owner == "" || childSessionID == "" || routeRev <= 0 || params.Role != message.Tool {
		return message.Message{}, false, ErrBatchChildAnswerIdentity
	}
	// Prepare the batch statement cache BEFORE the tx (one writer connection).
	if err := db.PdaBatchEnsure(ctx, s.writer); err != nil {
		return message.Message{}, false, err
	}
	// Admitted like the live-only consumer: every call writes or classifies.
	release, admission, err := session.AdmitFinalizationMutation(ctx, s.writer, owner)
	if release != nil {
		defer func() { retErr = session.BatchCommitReleaseError(retErr, release()) }()
	}
	if err != nil {
		return message.Message{}, false, err
	}
	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return message.Message{}, false, err
	}
	defer tx.Rollback()
	if err := session.ValidateBatchFinalizationTx(ctx, tx, []string{owner}, admission); err != nil {
		return message.Message{}, false, err
	}
	q := db.PdaBatchTxQueries(ctx, s.writer, tx)
	// Exact replay first: no new identity is minted on a byte-exact receipt.
	if messageID, ok, err := resume.ConsumedReceiptTx(ctx, q, ref); err != nil {
		return message.Message{}, false, err
	} else if ok {
		question, _, err := resume.StoredAnswerTx(ctx, q, ref)
		if err != nil {
			return message.Message{}, false, err
		}
		if err := batchChildAnswerFence(question, owner, childSessionID); err != nil {
			return message.Message{}, false, err
		}
		saved, err := q.GetMessage(ctx, messageID)
		if err != nil {
			return message.Message{}, false, err
		}
		// Saved message IDENTITY (decoded parts stay the stored row's).
		return message.Message{ID: saved.ID, SessionID: saved.SessionID, Role: message.MessageRole(saved.Role)}, true, tx.Commit()
	}
	question, answer, err := resume.StoredAnswerTx(ctx, q, ref)
	if err != nil {
		return message.Message{}, false, err
	}
	if err := batchChildAnswerFence(question, owner, childSessionID); err != nil {
		return message.Message{}, false, err
	}
	// Exact tool-call ToolResult from the STORED bytes.
	params.Parts = []message.ContentPart{message.ToolResult{
		ToolCallID: question.ToolCallID,
		Name:       "question",
		Content:    answer.AnswerText,
		IsError:    false,
	}}
	msg, err = pdcCreateTx(ctx, q, tx, messages, childSessionID, params)
	if err != nil {
		return message.Message{}, false, err
	}
	if _, err := resume.ConsumeTx(ctx, q, ref, routeRev, msg.ID); err != nil {
		// Route stale, lost CAS or any refusal rolls the message back too.
		return message.Message{}, false, err
	}
	if err := session.ValidateBatchFinalizationTx(ctx, tx, []string{owner}, admission); err != nil {
		return message.Message{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return message.Message{}, false, err
	}
	messages.PublishCreated(msg)
	return msg, true, nil
}

type batchQuestionRower interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// batchQuestionCheckLive pins the exact live node incarnation.
func batchQuestionCheckLive(ctx context.Context, q batchQuestionRower, owner, node string, token int64) error {
	var rowToken int64
	var state string
	var rootDelivery string
	err := q.QueryRowContext(ctx,
		`SELECT n.token, n.state, r.delivery FROM batch_nodes n JOIN batch_nodes r ON r.node_id = n.root_id
WHERE n.node_id = ? AND n.owner_session_id = ?`,
		node, owner).Scan(&rowToken, &state, &rootDelivery)
	if err != nil {
		return fmt.Errorf("batch store: question node lookup: %w", err)
	}
	// "starting" is the durable post-admission/pre-EventStarted state; the
	// token fence pins the exact incarnation.
	if rowToken != token || (state != "pending" && state != "starting" && state != "running" && state != "cancelling") {
		return errors.New("batch store: question node incarnation is not live")
	}
	// F3: a retired root owns no live question channel — refusing keeps a
	// still-live child of the retired subtree from publishing a question the
	// new branch could never answer.
	if rootDelivery == "void" {
		return errors.New("batch store: question root is durably retired")
	}
	return nil
}

func batchQuestionDuplicate(ctx context.Context, q batchQuestionRower, owner, marker string) (bool, error) {
	var duplicate bool
	err := q.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM session_notices WHERE owner = ? AND kind = ? AND substr(text, 1, length(?)) = ?)`,
		owner, sessionnotice.NoticeKindChildQuestion, marker, marker).Scan(&duplicate)
	return duplicate, err
}

// parseBatchQuestionMarker extracts (nodeID, token) from a child-question
// notice marker header; mirrors the agent-side parser (session cannot
// import agent).
func parseBatchQuestionMarker(text string) (nodeID string, token int64, ok bool) {
	if !strings.HasPrefix(text, "[batch-question ") {
		return "", 0, false
	}
	header := strings.TrimPrefix(text, "[batch-question ")
	if idx := strings.Index(header, "]"); idx >= 0 {
		header = header[:idx]
	}
	for _, field := range strings.Fields(header) {
		name, value, isField := strings.Cut(field, "=")
		if !isField {
			continue
		}
		switch name {
		case "node":
			nodeID = value
		case "token":
			t, perr := strconv.ParseInt(value, 10, 64)
			if perr != nil {
				return "", 0, false
			}
			token = t
		}
	}
	if nodeID == "" || token == 0 {
		return "", 0, false
	}
	return nodeID, token, true
}

// BatchResolveChildQuestions durably closes (delivery='void', wake=0) every
// pending-or-delivered child_question notice of owner whose marker names
// EXACTLY this incarnation with a sequence in [1, sequence]; rows of a newer
// sequence or a different child are untouched. Unknown identity: no-op (0,nil).
func (s *BatchStore) BatchResolveChildQuestions(ctx context.Context, owner, node, child string, token, sequence int64) (closed int64, retErr error) {
	if owner == "" || node == "" || child == "" || token <= 0 || sequence <= 0 {
		return 0, nil
	}
	// Matching is decided before admission: a no-op resolve is not
	// productive work and must not mint a finalization revision.
	matched, err := batchMatchingChildQuestionIDs(ctx, s.writer, owner, node, child, token, sequence)
	if err != nil {
		return 0, err
	}
	if len(matched) == 0 {
		return 0, nil
	}
	release, admission, err := session.AdmitFinalizationMutation(ctx, s.writer, owner)
	if release != nil {
		defer func() { retErr = session.BatchCommitReleaseError(retErr, release()) }()
	}
	if err != nil {
		return 0, session.FinalizationFenceError(err)
	}
	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("batch store: question resolve begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := session.ValidateBatchFinalizationTx(ctx, tx, []string{owner}, admission); err != nil {
		return 0, session.FinalizationFenceError(err)
	}
	stale, err := batchMatchingChildQuestionIDs(ctx, tx, owner, node, child, token, sequence)
	if err != nil {
		return 0, err
	}
	if len(stale) > 0 {
		placeholders := make([]string, len(stale))
		args := make([]any, 0, len(stale)+3)
		args = append(args, time.Now().Unix(), sessionnotice.NoticeKindChildQuestion)
		for i, id := range stale {
			placeholders[i] = fmt.Sprintf("?%d", i+3)
			args = append(args, id)
		}
		res, err := tx.ExecContext(ctx, fmt.Sprintf(
			`UPDATE session_notices SET delivery = 'void', wake = 0, updated_at = ?1 WHERE kind = ?2 AND id IN (%s)`,
			strings.Join(placeholders, ", ")), args...)
		if err != nil {
			return 0, fmt.Errorf("batch store: question resolve update: %w", err)
		}
		if closed, err = res.RowsAffected(); err != nil {
			return 0, fmt.Errorf("batch store: question resolve affected: %w", err)
		}
		for _, id := range stale {
			if err := batchCancelExactQuestionForNotice(ctx, tx, owner, id); err != nil {
				return 0, err
			}
		}
		if err := session.ValidateBatchFinalizationTx(ctx, tx, []string{owner}, admission); err != nil {
			return 0, session.FinalizationFenceError(err)
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("batch store: question resolve commit: %w", err)
	}
	return closed, nil
}

type batchQuestionQuerier interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// batchMatchingChildQuestionIDs lists the owner's pending-or-delivered
// question notices naming exactly this incarnation (fully drained).
func batchMatchingChildQuestionIDs(ctx context.Context, q batchQuestionQuerier, owner, node, child string, token, sequence int64) ([]int64, error) {
	rows, err := q.QueryContext(ctx,
		`SELECT id, text FROM session_notices WHERE owner = ? AND kind = ? AND delivery IN ('pending','done') AND wake = 1 ORDER BY id`,
		owner, sessionnotice.NoticeKindChildQuestion)
	if err != nil {
		return nil, fmt.Errorf("batch store: question resolve list: %w", err)
	}
	defer rows.Close()
	var stale []int64
	for rows.Next() {
		var id int64
		var text string
		if err := rows.Scan(&id, &text); err != nil {
			return nil, fmt.Errorf("batch store: question resolve scan: %w", err)
		}
		mnode, mtoken, msequence, mchild, ok := parseBatchQuestionMarkerFull(text)
		if !ok || mnode != node || mtoken != token || msequence > sequence || mchild != child {
			continue
		}
		stale = append(stale, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("batch store: question resolve iterate: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("batch store: question resolve close: %w", err)
	}
	return stale, nil
}

// batchRerunVoidChildQuestionsOfVoidRoots voids (delivery='void', wake=0)
// every pending-or-delivered child_question notice whose marker names a node
// of a void-delivery root (R12-EF fix F3); runs inside BatchRerunReconcile's
// transaction after BatchRerunVoidNodesOfVoidedRoots.
func batchRerunVoidChildQuestionsOfVoidRoots(ctx context.Context, tx *sql.Tx, owner string, now int64) error {
	rows, err := tx.QueryContext(ctx,
		`SELECT id, text FROM session_notices WHERE owner = ? AND kind = ? AND delivery IN ('pending','done')`,
		owner, sessionnotice.NoticeKindChildQuestion)
	if err != nil {
		return fmt.Errorf("batch rerun: list child questions: %w", err)
	}
	defer rows.Close()
	var stale []int64
	for rows.Next() {
		var id int64
		var text string
		if err := rows.Scan(&id, &text); err != nil {
			return fmt.Errorf("batch rerun: scan child question: %w", err)
		}
		node, token, ok := parseBatchQuestionMarker(text)
		if !ok {
			continue
		}
		var one int64
		err := tx.QueryRowContext(ctx,
			`SELECT 1 FROM batch_nodes n JOIN batch_nodes r ON r.node_id = n.root_id
WHERE n.node_id = ? AND n.owner_session_id = ? AND n.token = ? AND r.delivery = 'void'`,
			node, owner, token).Scan(&one)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return fmt.Errorf("batch rerun: match child question root: %w", err)
		}
		stale = append(stale, id)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("batch rerun: iterate child questions: %w", err)
	}
	for _, id := range stale {
		if _, err := tx.ExecContext(ctx,
			`UPDATE session_notices SET delivery = 'void', wake = 0, updated_at = ? WHERE id = ? AND kind = ?`,
			now, id, sessionnotice.NoticeKindChildQuestion); err != nil {
			return fmt.Errorf("batch rerun: void child question: %w", err)
		}
	}
	return nil
}

// ErrBatchChildAnswerStaleQuestion: the node owns a question, but not at the
// caller's exact sequence or publishing token.
var ErrBatchChildAnswerStaleQuestion = errors.New("batch child answer: stale question sequence or token")

// BatchAcceptAnswerInput is one exact-frame A1 payload: the exact question
// ref (root, node, publishing token, positive sequence), child session,
// actor, answer bytes, observed route revision and host time. Depth pins the
// marker disarmed after the bytes are inserted.
type BatchAcceptAnswerInput struct {
	Ref            resume.QuestionRef
	ChildSessionID string
	ActorSessionID string
	ActorKind      string
	Text           string
	RouteRevision  int64
	Depth          int64
	AcceptedAt     int64
	Host           string
}

// batchQuestionMarkerHeader is the canonical marker header ("]\n" closed).
func batchQuestionMarkerHeader(node string, token, sequence, depth int64, child string) string {
	return fmt.Sprintf("[batch-question node=%s token=%d sequence=%d depth=%d child=%s]\n", node, token, sequence, depth, child)
}

// BatchAcceptChildAnswerExact is the store half of the exact child answer: one
// writer transaction fences owner/child against the stored question, classifies
// a retained receipt through resume.AcceptTx, and for a new write checks the live
// fence before inserting; only then is exactly this question's marker disarmed.
func (s *BatchStore) BatchAcceptChildAnswerExact(ctx context.Context, owner string, in BatchAcceptAnswerInput) (ret resume.Receipt, retErr error) {
	if err := errors.Join(resume.ValidateRef(in.Ref), resume.ValidateAnswerText(in.Text)); err != nil {
		return resume.Receipt{}, err
	}
	if in.ChildSessionID == "" || in.ActorSessionID == "" || in.RouteRevision <= 0 ||
		in.Depth <= 0 || in.AcceptedAt <= 0 ||
		(in.ActorKind != "session" && in.ActorKind != "token" && in.ActorKind != "human") {
		return resume.Receipt{}, fmt.Errorf("batch child answer: %w", resume.ErrValidation)
	}
	// Statement cache prepared BEFORE the tx (one writer connection).
	if err := db.PdaBatchEnsure(ctx, s.writer); err != nil {
		return resume.Receipt{}, err
	}
	release, admission, err := session.AdmitFinalizationMutation(ctx, s.writer, owner)
	if release != nil {
		defer func() { retErr = session.BatchCommitReleaseError(retErr, release()) }()
	}
	if err != nil {
		return resume.Receipt{}, err
	}
	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return resume.Receipt{}, err
	}
	defer tx.Rollback()
	if err := session.ValidateBatchFinalizationTx(ctx, tx, []string{owner}, admission); err != nil {
		return resume.Receipt{}, err
	}
	q := db.PdaBatchTxQueries(ctx, s.writer, tx)
	question, err := q.GetBatchQuestion(ctx, db.GetBatchQuestionParams{
		RootID: in.Ref.RootID, NodeID: in.Ref.NodeID, LogicalToken: in.Ref.Token, QuestionSeq: in.Ref.Sequence,
	})
	if errors.Is(err, sql.ErrNoRows) {
		// A question of this owner's node at a DIFFERENT sequence or token is
		// a typed stale question; anything else (a foreign owner's question
		// included) is unknown.
		var one int
		serr := tx.QueryRowContext(ctx,
			`SELECT 1 FROM batch_questions WHERE root_id=? AND node_id=? AND owner_session_id=? AND child_session_id=? LIMIT 1`,
			in.Ref.RootID, in.Ref.NodeID, owner, in.ChildSessionID).Scan(&one)
		if serr == nil {
			return resume.Receipt{}, ErrBatchChildAnswerStaleQuestion
		}
		if !errors.Is(serr, sql.ErrNoRows) {
			// A real SQL failure is unavailable, never "unknown".
			return resume.Receipt{}, fmt.Errorf("batch child answer: stale question lookup unavailable: %w", serr)
		}
		return resume.Receipt{}, fmt.Errorf("batch child answer: no question for ref: %w", resume.ErrUnknownQuestion)
	}
	if err != nil {
		return resume.Receipt{}, err
	}
	if question.OwnerSessionID != owner || question.ChildSessionID != in.ChildSessionID {
		return resume.Receipt{}, fmt.Errorf("batch child answer: no question for ref: %w", resume.ErrUnknownQuestion)
	}
	var aerr error
	var a db.BatchAnswer
	a, aerr = q.GetBatchAnswer(ctx, db.GetBatchAnswerParams{
		RootID: in.Ref.RootID, NodeID: in.Ref.NodeID, LogicalToken: in.Ref.Token, QuestionSeq: in.Ref.Sequence,
	})
	if errors.Is(aerr, sql.ErrNoRows) {
		if err := batchAcceptLiveFence(ctx, tx, q, owner, in); err != nil {
			return resume.Receipt{}, err
		}
	} else if aerr != nil {
		return resume.Receipt{}, aerr
	} else {
		if a.ActorSessionID != in.ActorSessionID || a.ActorKind != in.ActorKind {
			return resume.Receipt{}, resume.ErrNotOriginalActor
		}
		if a.AnswerText != in.Text || a.DecisionKind != "answer" {
			return resume.Receipt{}, resume.ErrConflict
		}
		if err := batchDisarmExactQuestionMarker(ctx, tx, owner,
			batchQuestionMarkerHeader(in.Ref.NodeID, in.Ref.Token, in.Ref.Sequence, in.Depth, in.ChildSessionID),
			time.Now().Unix(), false); err != nil {
			return resume.Receipt{}, err
		}
		if err := session.ValidateBatchFinalizationTx(ctx, tx, []string{owner}, admission); err != nil {
			return resume.Receipt{}, err
		}
		if err := tx.Commit(); err != nil {
			return resume.Receipt{}, err
		}
		return resume.Receipt{Ref: in.Ref, AcceptedAt: a.AcceptedAt, AcceptedRevision: a.AcceptedRevision, Replayed: true}, nil
	}
	r, err := resume.AcceptTx(ctx, q, resume.AnswerInput{
		Ref: in.Ref, Text: in.Text, ActorSessionID: in.ActorSessionID, ActorKind: in.ActorKind,
		// The caller-supplied revision is never persisted: AcceptTx assigns the
		// appended A1 event revision; only positivity is checked.
		RouteRevision: in.RouteRevision, AcceptedRevision: 1, AcceptedAt: in.AcceptedAt,
		Host: in.Host,
	})
	if err != nil {
		var lost *resume.LostRaceReplay
		if errors.As(err, &lost) {
			// Roll back this transaction's partial rows (work event included);
			// the classified receipt belongs to the committed winner.
			_ = tx.Rollback()
			return lost.Receipt, nil
		}
		return resume.Receipt{}, err
	}
	// Both paths retire EXACTLY this question's canonical marker only AFTER
	// the bytes are settled: a fresh accept requires exactly one armed match;
	// an authenticated replay (original identity/time/revision) tolerates an
	// already disarmed marker but still retires it when armed — never another
	// marker, never a cancellation helper.
	if err := batchDisarmExactQuestionMarker(ctx, tx, owner,
		batchQuestionMarkerHeader(in.Ref.NodeID, in.Ref.Token, r.Ref.Sequence, in.Depth, in.ChildSessionID),
		time.Now().Unix(), !r.Replayed); err != nil {
		return resume.Receipt{}, err
	}
	if err := session.ValidateBatchFinalizationTx(ctx, tx, []string{owner}, admission); err != nil {
		return resume.Receipt{}, err
	}
	if err := tx.Commit(); err != nil {
		return resume.Receipt{}, err
	}
	return r, nil
}
