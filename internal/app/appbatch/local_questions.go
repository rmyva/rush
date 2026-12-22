package appbatch

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os/user"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/session/batch/portable"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	park "github.com/PHPCraftdream/rush/internal/session/jobbatch/park"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	sessionnotice "github.com/PHPCraftdream/rush/internal/session/state/sessionnotice"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// localQuestionKind is the only record kind this reader returns; the
// durable rows it reads are always batch ask questions.
const localQuestionKind = "question"

// LocalQuestionScope is the explicit typed reader identity of the local
// question inbox. It is built ONLY by the CLI adapter from the
// already-authenticated local workspace operator; it is never read from row
// data, a stored ref, --session or an owner id in a row. Chunk 1 keeps the
// narrowest version: the scope is passed in explicitly, and the CLI adapter
// supplies it only when it can be built from existing authenticated state.
type LocalQuestionScope struct {
	kind string
	id   string
}

// NewLocalQuestionScope validates and wraps an explicit reader identity.
func NewLocalQuestionScope(kind, id string) (LocalQuestionScope, error) {
	if kind != "human" && kind != "session" && kind != "token" {
		return LocalQuestionScope{}, fmt.Errorf("appbatch: invalid local question scope kind %q", kind)
	}
	if id == "" {
		return LocalQuestionScope{}, fmt.Errorf("appbatch: empty local question scope id")
	}
	return LocalQuestionScope{kind: kind, id: id}, nil
}

// IsZero reports that no scope could be built from authenticated state; the
// reader then returns no questions instead of inventing a credential.
func (s LocalQuestionScope) IsZero() bool { return s.kind == "" || s.id == "" }

// Principal exposes the scope as the route principal it must match.
func (s LocalQuestionScope) Principal() resume.RoutePrincipal {
	return resume.RoutePrincipal{Kind: s.kind, ID: s.id}
}

// LocalQuestionScopeFromOperator builds the reader identity from the
// already-authenticated local workspace operator. An empty operator id
// yields the zero scope (no questions) rather than a guessed credential.
func LocalQuestionScopeFromOperator(operatorID string) (LocalQuestionScope, error) {
	if operatorID == "" {
		return LocalQuestionScope{}, nil
	}
	return NewLocalQuestionScope("human", operatorID)
}

// localOSUserID is the seam for the OS user lookup: it returns the raw user
// id (uid, or the username fallback when the uid is empty) and ok=false when
// the lookup fails or both fields are empty.
var localOSUserID = func() (string, bool) {
	u, err := user.Current()
	if err != nil {
		return "", false
	}
	if u.Uid != "" {
		return u.Uid, true
	}
	if u.Username != "" {
		return u.Username, true
	}
	return "", false
}

// LocalOperatorPrincipal builds THE local operator actor principal: kind
// "human", id = a deterministic SHA-256 hash of the OS user's id (stable
// across processes and runs; never a path, never stored or printed raw).
// It grants nothing by itself: a question is readable or answerable only
// when its persisted route reached or currently assigns exactly this
// principal.
func LocalOperatorPrincipal() resume.RoutePrincipal {
	raw, _ := localOSUserID()
	sum := sha256.Sum256([]byte(raw))
	return resume.RoutePrincipal{Kind: "human", ID: hex.EncodeToString(sum[:16])}
}

// LocalOperatorPrincipalChecked is LocalOperatorPrincipal with the failure
// made explicit: when the OS user lookup fails or yields no id, it refuses
// with an error instead of returning a principal derived from the empty
// string (which would look like a valid credential for every such process).
func LocalOperatorPrincipalChecked() (resume.RoutePrincipal, error) {
	raw, ok := localOSUserID()
	if !ok || raw == "" {
		return resume.RoutePrincipal{}, fmt.Errorf("appbatch: local operator identity unavailable")
	}
	sum := sha256.Sum256([]byte(raw))
	return resume.RoutePrincipal{Kind: "human", ID: hex.EncodeToString(sum[:16])}, nil
}

// NewLocalQuestionScopeFromPrincipal wraps an explicit route principal as a
// local question scope (same validation as NewLocalQuestionScope).
func NewLocalQuestionScopeFromPrincipal(p resume.RoutePrincipal) (LocalQuestionScope, error) {
	return NewLocalQuestionScope(p.Kind, p.ID)
}

// LocalQuestion is the whitelisted projection of one persisted question.
// No database row is ever serialized and no answer body is returned.
type LocalQuestion struct {
	RootID        string   `json:"root_id"`
	NodeID        string   `json:"node_id"`
	Token         string   `json:"token"`
	Sequence      string   `json:"sequence"`
	RouteRevision string   `json:"route_revision"`
	Kind          string   `json:"kind"`
	QuestionText  string   `json:"question_text"`
	Options       []string `json:"options"`
	Deadline      int64    `json:"deadline"`
	Phase         string   `json:"phase"`
	// Actionable is true when the scope is the current assignee.
	Actionable bool `json:"actionable"`
	// ReadOnly is true for a reached prior hop that is no longer current.
	ReadOnly bool `json:"read_only"`
}

// ReadLocalRootQuestions returns the exact questions of one root that the
// explicit scope was actually reached by: actionable when the scope is the
// current assignee, read_only for a prior hop, and nothing (without
// disclosing existence) for a foreign, revoked or unreached scope.
// A database error is an error, never an empty inbox. Truncated reports that
// more matching questions exist beyond the cap.
func ReadLocalRootQuestions(ctx context.Context, conn *sql.DB, scope LocalQuestionScope, rootID string, cap int) ([]LocalQuestion, bool, error) {
	if scope.IsZero() {
		// No authenticated local operator identity: no questions, no disclosure.
		return []LocalQuestion{}, false, nil
	}
	principal := scope.Principal()
	routed, truncated, err := resume.EnumerateRootQuestionsByHop(ctx, conn, rootID, principal, cap,
		func(_ context.Context, p resume.RoutePrincipal, _ db.BatchQuestion) (bool, error) {
			return p.Kind == principal.Kind && p.ID == principal.ID, nil
		})
	if err != nil {
		return nil, false, err
	}
	out := make([]LocalQuestion, 0, len(routed))
	for _, r := range routed {
		options, err := decodeLocalOptions(r.Question.OptionsJson)
		if err != nil {
			return nil, false, err
		}
		// Actionable only while the question still waits AND the scope is
		// the current assignee; a reached prior hop (or a disarmed marker
		// with a saved status) is read-only.
		current := r.Question.Phase == resume.PhaseWaiting &&
			r.Current.AssigneeKind == principal.Kind && r.Current.AssigneeID == principal.ID
		out = append(out, LocalQuestion{
			RootID:        r.Question.RootID,
			NodeID:        r.Question.NodeID,
			Token:         strconv.FormatInt(r.Question.LogicalToken, 10),
			Sequence:      strconv.FormatInt(r.Question.QuestionSeq, 10),
			RouteRevision: strconv.FormatInt(r.Question.RouteRevision, 10),
			Kind:          localQuestionKind,
			QuestionText:  r.Question.QuestionText,
			Options:       options,
			Deadline:      effectiveLocalDeadline(r.Question.ExpiresAt.Int64, r.Question.HardDeadline.Int64, r.Question.HardDeadline.Valid),
			Phase:         r.Question.Phase,
			Actionable:    current,
			ReadOnly:      !current,
		})
	}
	return out, truncated, nil
}

// BatchQuestionListCap bounds the served exact-questions list per root; the
// truncated flag reports an overflow beyond it.
const BatchQuestionListCap = 64

// ReadOwnerRootQuestions is the ONE owner-scoped reader behind the App and
// the served exact-questions route: the principal is the owner session
// itself, so a question is listed only when the persisted route reached
// that session. It delegates to ReadLocalRootQuestions.
func ReadOwnerRootQuestions(ctx context.Context, conn *sql.DB, ownerSessionID, rootID string, cap int) ([]LocalQuestion, bool, error) {
	scope, err := NewLocalQuestionScope("session", ownerSessionID)
	if err != nil {
		return nil, false, err
	}
	return ReadLocalRootQuestions(ctx, conn, scope, rootID, cap)
}

// decodeLocalOptions parses the stored options JSON into plain strings.
func decodeLocalOptions(optionsJSON string) ([]string, error) {
	if optionsJSON == "" {
		return []string{}, nil
	}
	var options []string
	if err := json.Unmarshal([]byte(optionsJSON), &options); err != nil {
		return nil, fmt.Errorf("appbatch: invalid question options: %w", err)
	}
	return options, nil
}

// effectiveLocalDeadline is min(question TTL, hard deadline); 0 is unbounded.
func effectiveLocalDeadline(expiresAt, hardDeadline int64, hardValid bool) int64 {
	deadline := int64(0)
	if expiresAt > 0 {
		deadline = expiresAt
	}
	if hardValid && hardDeadline > 0 && (deadline == 0 || hardDeadline < deadline) {
		deadline = hardDeadline
	}
	return deadline
}

// BatchOwnerAnswerReceipt is the exact-answer receipt as served: the store's
// own accepted_at, accepted_revision and replay classification, plus the
// deterministic answer ref and the consumption receipt read after the accept
// (delivery is never claimed from the accept alone).
type BatchOwnerAnswerReceipt struct {
	AcceptedAt       int64
	AcceptedRevision int64
	Replayed         bool
	Ref              string
	Delivered        bool
	ConsumedRevision int64
}

// answerRefDomain separates the answer ref hash from every other use of the
// question identity.
const answerRefDomain = "rush.batch.answer.ref.v1"

// BatchOwnerAnswerRef is the deterministic opaque reference of one accepted
// answer: SHA-256 over the question identity (root, node, token, sequence)
// and the accepted revision, domain-separated and truncated to 128 bits of
// lowercase hex. It is URL-safe, reveals nothing the caller did not already
// know (the input identity and accepted_revision are both on the wire), and
// needs no table: the answer row's own columns reproduce it.
func BatchOwnerAnswerRef(rootID, nodeID string, token, sequence, acceptedRevision int64) string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%s\x00%s\x00%s\x00%d\x00%d\x00%d", answerRefDomain, rootID, nodeID, token, sequence, acceptedRevision)
	return hex.EncodeToString(h.Sum(nil)[:16])
}

// AnswerAccept commits one exact answer and returns its receipt.
type AnswerAccept func(ctx context.Context, owner string, in sessionbatch.BatchAcceptAnswerInput) (resume.Receipt, error)

// BatchActorAnswerExact is the ONE owner-scoped exact answer behind the App:
// the actor, the owner session, the question reference and the bytes all arrive as
// parameters, never from request bodies. It resolves the child session and
// the marker depth from the persisted state exactly like the offline answer
// command, then runs the store's exact writer (BatchAcceptChildAnswerExact),
// or driven when set, which also continues the parked leaf.
// The receipt carries the deterministic answer ref and the consumption
// receipt read after the accept: delivered is true only when the answer row's
// consumed_message_id exists. Typed refusals surface the resume and
// sessionbatch sentinels; any other error is a store fault, never a receipt.
func BatchActorAnswerExact(ctx context.Context, conn *sql.DB, actor resume.RoutePrincipal, owner, rootID, nodeID string, token, sequence, routeRevision int64, text string, driven AnswerAccept) (BatchOwnerAnswerReceipt, error) {
	if conn == nil || owner == "" {
		return BatchOwnerAnswerReceipt{}, fmt.Errorf("appbatch: exact answer: %w", resume.ErrValidation)
	}
	ref := resume.QuestionRef{RootID: rootID, NodeID: nodeID, Token: token, Sequence: sequence}
	if err := resume.ValidateRef(ref); err != nil {
		return BatchOwnerAnswerReceipt{}, err
	}
	if err := resume.ValidateAnswerText(text); err != nil {
		return BatchOwnerAnswerReceipt{}, err
	}
	// The owner must own the root: unknown and foreign are the same refusal
	// without disclosure.
	var rootOwner string
	err := conn.QueryRowContext(ctx,
		`SELECT owner_session_id FROM batch_nodes WHERE node_id = ? AND root_id = ?`, rootID, rootID).Scan(&rootOwner)
	if errors.Is(err, sql.ErrNoRows) {
		return BatchOwnerAnswerReceipt{}, fmt.Errorf("appbatch: exact answer: unknown batch root: %w", resume.ErrUnknownQuestion)
	}
	if err != nil {
		return BatchOwnerAnswerReceipt{}, fmt.Errorf("appbatch: exact answer: root lookup: %w", err)
	}
	if rootOwner != owner {
		return BatchOwnerAnswerReceipt{}, fmt.Errorf("appbatch: exact answer: unknown batch root: %w", resume.ErrUnknownQuestion)
	}
	question, err := db.New(conn).GetBatchQuestion(ctx, db.GetBatchQuestionParams{
		RootID: ref.RootID, NodeID: ref.NodeID, LogicalToken: ref.Token, QuestionSeq: ref.Sequence,
	})
	if errors.Is(err, sql.ErrNoRows) {
		// Same typed stale-vs-unknown split the store applies: another
		// sequence or token of this node's question is stale, anything else
		// is unknown.
		var one int
		serr := conn.QueryRowContext(ctx,
			`SELECT 1 FROM batch_questions WHERE root_id=? AND node_id=? LIMIT 1`, ref.RootID, ref.NodeID).Scan(&one)
		if serr == nil {
			return BatchOwnerAnswerReceipt{}, sessionbatch.ErrBatchChildAnswerStaleQuestion
		}
		if !errors.Is(serr, sql.ErrNoRows) {
			return BatchOwnerAnswerReceipt{}, fmt.Errorf("appbatch: exact answer: stale question lookup: %w", serr)
		}
		return BatchOwnerAnswerReceipt{}, fmt.Errorf("appbatch: exact answer: no question for ref: %w", resume.ErrUnknownQuestion)
	}
	if err != nil {
		return BatchOwnerAnswerReceipt{}, fmt.Errorf("appbatch: exact answer: question lookup: %w", err)
	}
	depth, err := batchOwnerMarkerDepth(ctx, conn, owner, ref, question.ChildSessionID)
	if err != nil {
		return BatchOwnerAnswerReceipt{}, err
	}
	accept := AnswerAccept(sessionbatch.NewBatchStore(conn).BatchAcceptChildAnswerExact)
	// A closed or consumed question stays with the store, which names why.
	open := question.Phase == resume.PhaseWaiting || question.Phase == resume.PhaseAnswered
	if open && driven != nil {
		accept = driven
	}
	receipt, err := accept(ctx, owner, sessionbatch.BatchAcceptAnswerInput{
		Ref: ref, ChildSessionID: question.ChildSessionID, ActorSessionID: actor.ID, ActorKind: actor.Kind,
		Text: text, RouteRevision: routeRevision, Depth: depth, AcceptedAt: time.Now().Unix(),
	})
	if err != nil {
		return BatchOwnerAnswerReceipt{}, err
	}
	out := BatchOwnerAnswerReceipt{
		AcceptedAt: receipt.AcceptedAt, AcceptedRevision: receipt.AcceptedRevision, Replayed: receipt.Replayed,
	}
	out.Ref = BatchOwnerAnswerRef(rootID, nodeID, token, sequence, out.AcceptedRevision)
	answerRow, err := db.New(conn).GetBatchAnswer(ctx, db.GetBatchAnswerParams{
		RootID: rootID, NodeID: nodeID, LogicalToken: token, QuestionSeq: sequence,
	})
	if err != nil {
		return BatchOwnerAnswerReceipt{}, fmt.Errorf("appbatch: exact answer: receipt lookup: %w", err)
	}
	if answerRow.ConsumedMessageID.Valid {
		out.Delivered = true
		out.ConsumedRevision = answerRow.ConsumedRevision.Int64
	}
	return out, nil
}

// batchOwnerMarkerDepth derives the marker depth from the PERSISTED canonical
// question marker in session_notices (never a flag, never a guess). No
// persisted marker, an unparseable depth, or inconsistent depths across rows
// are a typed refusal.
func batchOwnerMarkerDepth(ctx context.Context, conn *sql.DB, owner string, ref resume.QuestionRef, child string) (int64, error) {
	unavailable := func(err error) (int64, error) {
		return 0, fmt.Errorf("appbatch: exact answer: marker depth: %w", err)
	}
	prefix := fmt.Sprintf("[batch-question node=%s token=%d sequence=%d ", ref.NodeID, ref.Token, ref.Sequence)
	rows, err := conn.QueryContext(ctx,
		`SELECT text FROM session_notices WHERE kind = ? AND owner = ? AND substr(text, 1, ?) = ?`,
		sessionnotice.NoticeKindChildQuestion, owner, len(prefix), prefix)
	if err != nil {
		return unavailable(err)
	}
	defer rows.Close()
	depth := int64(0)
	matches := 0
	for rows.Next() {
		var text string
		if err := rows.Scan(&text); err != nil {
			return unavailable(err)
		}
		header, _, _ := strings.Cut(text, "]\n")
		var rowDepth int64
		var rowChild string
		sawDepth := false
		for _, field := range strings.Fields(strings.TrimPrefix(header, "[batch-question ")) {
			if value, ok := strings.CutPrefix(field, "depth="); ok {
				sawDepth = true
				rowDepth, _ = resume.ParsePositiveDecimal(value)
			}
			if value, ok := strings.CutPrefix(field, "child="); ok {
				rowChild = value
			}
		}
		if !sawDepth || rowDepth <= 0 || rowChild != child {
			return unavailable(errors.New("question marker depth not derivable from persisted state"))
		}
		if matches > 0 && rowDepth != depth {
			return unavailable(errors.New("question marker depth not derivable from persisted state"))
		}
		depth = rowDepth
		matches++
	}
	if err := rows.Err(); err != nil {
		return unavailable(err)
	}
	if matches == 0 {
		return unavailable(errors.New("no persisted question marker"))
	}
	return depth, nil
}

// BatchOwnerAnswerStatus is the truthful status of one accepted exact answer.
// State is one of delivered, accepted, expired, stopped, stale or unknown;
// Delivered is true ONLY when the answer's consumption receipt
// (batch_answers.consumed_message_id) exists. The store has no consumed_at
// column; ConsumedRevision is the consume work-event revision already stored
// beside the receipt.
type BatchOwnerAnswerStatus struct {
	State            string
	Delivered        bool
	ConsumedRevision int64
}

// ReadOwnerAnswerStatus resolves one answer ref for a root the owner session
// owns and reports its state from the store. A foreign or missing root and an
// unknown/foreign ref are the same resume.ErrUnknownQuestion (404) with no
// existence oracle; a store fault is an error. The ref is matched against the
// answer rows of exactly this root and node, never another question's.
func ReadOwnerAnswerStatus(ctx context.Context, conn *sql.DB, owner, rootID, nodeID, ref string) (BatchOwnerAnswerStatus, error) {
	if conn == nil || owner == "" {
		return BatchOwnerAnswerStatus{}, fmt.Errorf("appbatch: answer status: %w", resume.ErrValidation)
	}
	var rootOwner string
	err := conn.QueryRowContext(ctx,
		`SELECT owner_session_id FROM batch_nodes WHERE node_id = ? AND root_id = ?`, rootID, rootID).Scan(&rootOwner)
	if errors.Is(err, sql.ErrNoRows) {
		return BatchOwnerAnswerStatus{}, fmt.Errorf("appbatch: answer status: unknown batch root: %w", resume.ErrUnknownQuestion)
	}
	if err != nil {
		return BatchOwnerAnswerStatus{}, fmt.Errorf("appbatch: answer status: root lookup: %w", err)
	}
	if rootOwner != owner {
		return BatchOwnerAnswerStatus{}, fmt.Errorf("appbatch: answer status: unknown batch root: %w", resume.ErrUnknownQuestion)
	}
	rows, err := conn.QueryContext(ctx,
		`SELECT logical_token, question_seq, accepted_revision, consumed_message_id, consumed_revision
		 FROM batch_answers WHERE root_id = ? AND node_id = ?`, rootID, nodeID)
	if err != nil {
		return BatchOwnerAnswerStatus{}, fmt.Errorf("appbatch: answer status: answer lookup: %w", err)
	}
	defer rows.Close()
	var token, sequence int64
	var consumedMessage sql.NullString
	var consumedRevision sql.NullInt64
	matched := false
	for rows.Next() {
		var rowToken, rowSequence, acceptedRevision int64
		var rowConsumedMessage sql.NullString
		var rowConsumedRevision sql.NullInt64
		if err := rows.Scan(&rowToken, &rowSequence, &acceptedRevision, &rowConsumedMessage, &rowConsumedRevision); err != nil {
			return BatchOwnerAnswerStatus{}, fmt.Errorf("appbatch: answer status: answer scan: %w", err)
		}
		if BatchOwnerAnswerRef(rootID, nodeID, rowToken, rowSequence, acceptedRevision) != ref {
			continue
		}
		if matched {
			return BatchOwnerAnswerStatus{}, fmt.Errorf("appbatch: answer status: duplicate ref: %w", resume.ErrConflict)
		}
		matched = true
		token, sequence = rowToken, rowSequence
		consumedMessage, consumedRevision = rowConsumedMessage, rowConsumedRevision
	}
	if err := rows.Err(); err != nil {
		return BatchOwnerAnswerStatus{}, fmt.Errorf("appbatch: answer status: answer rows: %w", err)
	}
	if !matched {
		return BatchOwnerAnswerStatus{}, fmt.Errorf("appbatch: answer status: unknown answer ref: %w", resume.ErrUnknownQuestion)
	}
	if consumedMessage.Valid {
		return BatchOwnerAnswerStatus{State: "delivered", Delivered: true, ConsumedRevision: consumedRevision.Int64}, nil
	}
	question, err := db.New(conn).GetBatchQuestion(ctx, db.GetBatchQuestionParams{
		RootID: rootID, NodeID: nodeID, LogicalToken: token, QuestionSeq: sequence,
	})
	if errors.Is(err, sql.ErrNoRows) {
		return BatchOwnerAnswerStatus{State: "unknown"}, nil
	}
	if err != nil {
		return BatchOwnerAnswerStatus{}, fmt.Errorf("appbatch: answer status: question lookup: %w", err)
	}
	switch {
	case question.DispositionReason == "stop_requested" || question.Phase == resume.PhaseCancelled:
		return BatchOwnerAnswerStatus{State: "stopped"}, nil
	case question.DispositionReason == "question_expired" || question.DispositionReason == "hard_deadline_exceeded" || question.Phase == resume.PhaseExpired:
		return BatchOwnerAnswerStatus{State: "expired"}, nil
	case question.DispositionReason == "resume_unavailable":
		return BatchOwnerAnswerStatus{State: "stale"}, nil
	case question.Phase == resume.PhaseAnswered:
		return BatchOwnerAnswerStatus{State: "accepted"}, nil
	case question.Phase == resume.PhaseWaiting || question.Phase == resume.PhaseAborted || question.Phase == resume.PhaseConsumed:
		return BatchOwnerAnswerStatus{State: "stale"}, nil
	default:
		return BatchOwnerAnswerStatus{State: "unknown"}, nil
	}
}

// ---- PORT-F local drive ----------------------------------------------------

var (
	ErrLocalDriveUnavailable = errors.New("batch drive: runtime unavailable")
	ErrLocalDriveNotAttached = errors.New("batch drive: root is not attached on this host")
	ErrLocalDriveAborted     = errors.New("batch drive: parked question aborted")

	// errLocalDriveCrash is the simulated-process-death sentinel: a hook that
	// returns it aborts the drive with NO compensation (like a killed
	// process); tests retry by driving again.
	errLocalDriveCrash = errors.New("batch drive: simulated crash")
)

// LocalDriveResult is the honest observation of one DriveLocalRoot call.
type LocalDriveResult struct {
	Owner     string
	Root      string
	Verdict   portable.GateVerdict
	Enabled   bool
	Completed bool
	RootState jobbatch.State
	Returns   int
	// Paused is set when the drive handed the paused root off.
	Paused *LocalResumeResult
}

// localDriveState is the per-root drive memory: mutual exclusion, the
// gate-open latch (the gate runs before the FIRST dispatch only) and the time
// running on from the gate's observation.
type localDriveState struct {
	mu       sync.Mutex
	gateOpen bool
	observed func() int64
}

var (
	localDriveStatesMu sync.Mutex
	localDriveStates   = map[string]*localDriveState{}
)

func localDriveStateFor(key string) *localDriveState {
	localDriveStatesMu.Lock()
	defer localDriveStatesMu.Unlock()
	if s, ok := localDriveStates[key]; ok {
		return s
	}
	s := &localDriveState{}
	localDriveStates[key] = s
	return s
}

// DriveLocalRoot gates one attached root (claimant host time via clock), then
// enables adopted dispatch, ends the steps whose question time has closed,
// drives every other parked live leaf to consumption and,
// once the root settled, delivers the owner return points. A driven root that
// pauses again is handed off. Test hooks at the drive_* stages abort on error;
// errLocalDriveCrash models process death.
func DriveLocalRoot(ctx context.Context, p BatchCLIParams, owner, root string, clock func() int64) (LocalDriveResult, error) {
	return driveLocalRoot(ctx, p, owner, root, clock, false)
}

// driveLocalRoot is DriveLocalRoot; releaseUntouched also hands off a root on
// which this drive moved no question.
func driveLocalRoot(ctx context.Context, p BatchCLIParams, owner, root string, clock func() int64, releaseUntouched bool) (LocalDriveResult, error) {
	res := LocalDriveResult{Owner: owner, Root: root}
	install := p.BatchInstall()
	unavailable := func(detail string) error {
		return fmt.Errorf("%w: %s", ErrLocalDriveUnavailable, detail)
	}
	switch {
	case !BatchOwnerRuntime(p):
		return res, unavailable("batch owner runtime not installed")
	case install == nil:
		return res, unavailable("batch install unavailable")
	case install.Runner == nil:
		return res, unavailable("installed runner unavailable")
	case p.DataDir == nil || DataDirectory(p) == "":
		return res, unavailable("data directory unavailable")
	case owner == "" || root == "":
		return res, unavailable("owner or root missing")
	case CutoverWriter(p) == nil:
		return res, unavailable("database writer unavailable")
	case install.ParkResumeRegistry() == nil, install.ParkResumePort() == nil:
		return res, unavailable("park resume profile unavailable")
	case clock == nil:
		return res, unavailable("clock unavailable")
	}
	hs := BatchHostStore(p)
	if hs == nil {
		return res, unavailable("host store unavailable")
	}
	host, err := hs.EnsureHost(ctx)
	if err != nil {
		return res, fmt.Errorf("%w: %v", ErrLocalDriveUnavailable, err)
	}
	iHost, iRunner := install.BatchIdentity()
	if iHost != host {
		return res, unavailable("installed host is not this host")
	}
	writer := CutoverWriter(p)

	// Per-root serialization for the whole call.
	dir := DataDirectory(p)
	state := localDriveStateFor(dir + "\x00" + host + "\x00" + root)
	state.mu.Lock()
	defer state.mu.Unlock()

	// Only a root attached on THIS host by THIS runner is drivable. Read under
	// the drive lock: an earlier drive may have handed the root off.
	driver := localAttachDriverFor(host)
	driver.mu.Lock()
	attached := driver.attached[root]
	driver.mu.Unlock()
	if attached == nil || attached.Owner != owner || attached.Root != root ||
		attached.Host != host || attached.RunnerID != iRunner || attached.Batch == nil {
		return res, fmt.Errorf("%w: %s", ErrLocalDriveNotAttached, root)
	}

	// Gate before the FIRST dispatch only; the clock is read exactly here.
	if !state.gateOpen {
		now := clock()
		verdict, gerr := portable.GateBeforeDispatch(ctx, writer, root, attached.Host, now)
		if gerr != nil {
			return res, gerr
		}
		res.Verdict = verdict
		if err := localAttachStage(dir, root, "drive_after_gate"); err != nil {
			return res, err
		}
		if err := install.Runner.EnableAdoptedDispatch(ctx, jobbatch.ID(root)); err != nil {
			return res, fmt.Errorf("batch drive: enable dispatch: %w", err)
		}
		started := time.Now()
		state.gateOpen, state.observed = true, func() int64 { return now + int64(time.Since(started)/time.Second) }
		// A never-started leaf that only capacity held back gets no other
		// event: run the engine's ordinary scheduling pass once.
		if len(attached.Scope.FreshLeaves) > 0 {
			if err := install.Runner.CapacityAvailable(ctx, ""); err != nil {
				return res, fmt.Errorf("batch drive: schedule: %w", err)
			}
		}
	} else {
		res.Verdict = portable.GateOpen
	}

	res.Enabled = true
	if err := localAttachStage(dir, root, "drive_before_expiry"); err != nil {
		return res, err
	}
	ended, err := endClosedQuestions(ctx, p, owner, root, state.observed())
	if err != nil {
		return res, fmt.Errorf("batch drive: %w", err)
	}
	if err := localAttachStage(dir, root, "drive_before_consume"); err != nil {
		return res, err
	}
	readAnswer, readImages := parkReaders(writer)
	deps := childagent.ExactDriveDeps{
		Park:       install.ParkResumePort(),
		Registry:   install.ParkResumeRegistry(),
		ReadAnswer: readAnswer,
		ReadImages: readImages,
	}
	for _, leaf := range attached.Scope.LiveLeaves {
		if ended[leaf.NodeID] {
			continue
		}
		ref := resume.QuestionRef{
			RootID: root, NodeID: leaf.NodeID,
			Token: leaf.QuestionToken, Sequence: leaf.QuestionSeq,
		}
		addr := childagent.ExactDriveAddress{
			Owner: owner, Ref: ref, ChildSessionID: leaf.ChildSessionID,
			Depth: leaf.Depth, RouteRevision: leaf.RouteRevision,
		}
		progress, derr := childagent.DriveExactAnswer(ctx, deps, addr)
		if derr != nil {
			return res, fmt.Errorf("batch drive: drive leaf %s: %w", leaf.NodeID, derr)
		}
		if progress == childagent.DriveAborted {
			return res, fmt.Errorf("%w: %s/%s", ErrLocalDriveAborted, root, leaf.NodeID)
		}
	}
	if err := localAttachStage(dir, root, "drive_after_consume"); err != nil {
		return res, err
	}

	// Wait when this drive moved a question (or the caller gives the root
	// back): the root then settles or pauses again.
	rootState, err := localDriveRootState(ctx, writer, owner, root)
	if err != nil {
		return res, err
	}
	images, ierr := db.New(writer).ReadBatchParkImages(ctx, owner, root)
	if ierr != nil {
		return res, fmt.Errorf("batch drive: park images: %w", ierr)
	}
	latest := map[string]db.BatchParkImageRow{}
	for i := range images {
		latest[images[i].NodeID] = images[i]
	}
	moved := false
	for _, leaf := range attached.Scope.LiveLeaves {
		image := latest[leaf.NodeID]
		if image.State.Phase != string(park.PhaseWaiting) || image.Seq != leaf.QuestionSeq {
			moved = true
			break
		}
	}
	res.RootState = rootState
	if !rootState.Terminal() && (moved || releaseUntouched) {
		paused, werr := waitRootOrPause(ctx, p, owner, root, state.observed)
		if werr != nil {
			return res, fmt.Errorf("batch drive: wait: %w", werr)
		}
		if paused != nil {
			releaseDrivenRoot(ctx, hs, driver, root, attached.Scope.ChildSessions)
			res.RootState, res.Paused = paused.State, paused
			return res, nil
		}
		if res.RootState, err = localDriveRootState(ctx, writer, owner, root); err != nil {
			return res, err
		}
		if err := localAttachStage(dir, root, "drive_after_done"); err != nil {
			return res, err
		}
	}

	res.Completed = res.RootState.Terminal()
	if res.Completed {
		n, rerr := localDeliverOwnerReturns(ctx, writer, p.Messages(), owner, root, attached.Scope.ParentReturns)
		if rerr != nil {
			return res, rerr
		}
		res.Returns = n
		if err := localAttachStage(dir, root, "drive_after_return"); err != nil {
			return res, err
		}
	}
	return res, nil
}

// releaseDrivenRoot forgets a handed-off root. The child drivers are released
// so the next host can claim them while this process is still alive.
func releaseDrivenRoot(ctx context.Context, hs *sessionhosts.HostStore, driver *localAttachHostDriver, root string, children []string) {
	driver.mu.Lock()
	delete(driver.attached, root)
	driver.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	for _, child := range children {
		_ = hs.ReleaseSessionDriver(ctx, child)
	}
}

// localDriveRootState reads the committed root state.
func localDriveRootState(ctx context.Context, writer *sql.DB, owner, root string) (jobbatch.State, error) {
	node, err := db.New(writer).GetBatchNode(ctx, db.GetBatchNodeParams{
		RootID: root, NodeID: root, OwnerSessionID: owner,
	})
	if err != nil {
		return "", fmt.Errorf("batch drive: root state: %w", err)
	}
	return jobbatch.State(node.State), nil
}

// localDeliverOwnerReturns delivers the recorded owner return points once the
// root settled; idempotent retries reuse the recorded receipt message.
func localDeliverOwnerReturns(ctx context.Context, writer *sql.DB, messages message.Service, owner, root string, keys []resume.JoinKey) (int, error) {
	if len(keys) == 0 {
		return 0, nil
	}
	if messages == nil {
		return 0, fmt.Errorf("%w: message service unavailable", ErrLocalDriveUnavailable)
	}
	q := db.New(writer)
	rootNode, err := q.GetBatchNode(ctx, db.GetBatchNodeParams{
		RootID: root, NodeID: root, OwnerSessionID: owner,
	})
	if err != nil {
		return 0, fmt.Errorf("batch drive: root state: %w", err)
	}
	revision := rootNode.RootSequence
	if revision <= 0 {
		revision = 1
	}
	recorder := resume.EffectRecorder{Conn: writer}
	delivered := 0
	for _, key := range keys {
		row, err := q.GetBatchDelegationJoin(ctx, db.GetBatchDelegationJoinParams{
			OwnerSessionID:     key.OwnerSessionID,
			AssistantMessageID: key.AssistantMessageID,
			ToolCallID:         key.ToolCallID,
			CallPosition:       key.CallPosition,
		})
		if errors.Is(err, sql.ErrNoRows) {
			return delivered, fmt.Errorf("%w: join %s missing", ErrLocalDriveAborted, key.ToolCallID)
		}
		if err != nil {
			return delivered, fmt.Errorf("batch drive: join read: %w", err)
		}
		if row.RootID != root || row.OwnerSessionID != owner {
			return delivered, fmt.Errorf("%w: join %s foreign", ErrLocalDriveAborted, key.ToolCallID)
		}
		if row.DeliveryReceiptMessageID.Valid {
			continue // Idempotent retry: already delivered.
		}
		node, err := q.GetBatchNode(ctx, db.GetBatchNodeParams{
			RootID: root, NodeID: row.NodeID, OwnerSessionID: owner,
		})
		if err != nil {
			return delivered, fmt.Errorf("batch drive: node read: %w", err)
		}
		if !jobbatch.State(node.State).Terminal() {
			continue // Only a terminal result is returnable.
		}
		msgID, err := localOwnerReturnMessage(ctx, messages, owner, row, node)
		if err != nil {
			return delivered, err
		}
		replayed, err := recorder.DeliverJoin(ctx, key, msgID, revision, key)
		if err != nil {
			return delivered, fmt.Errorf("batch drive: owner return: %w", err)
		}
		if !replayed {
			delivered++
		}
	}
	return delivered, nil
}

// localOwnerReturnMessage finds or creates the owner-session tool-result
// receipt message for one delegation join, never crossing into a sibling
// generation.
func localOwnerReturnMessage(ctx context.Context, messages message.Service, owner string, row db.BatchDelegationJoin, node db.BatchNode) (string, error) {
	list, err := messages.List(ctx, owner)
	if err != nil {
		return "", fmt.Errorf("batch drive: owner messages: %w", err)
	}
	seen := false
	for _, m := range list {
		if !seen {
			if m.ID == row.AssistantMessageID {
				seen = true
			}
			continue
		}
		if m.Role == message.Assistant {
			break // Do not cross a sibling generation.
		}
		if m.Role != message.Tool {
			continue
		}
		for _, part := range m.Parts {
			if tr, ok := part.(message.ToolResult); ok && tr.ToolCallID == row.ToolCallID {
				return m.ID, nil // Idempotent retry reuses the recorded receipt.
			}
		}
	}
	if !seen {
		return "", fmt.Errorf("%w: owner generation %s missing", ErrLocalDriveAborted, row.AssistantMessageID)
	}
	content := node.OutcomeSummary
	if content == "" {
		content = node.OutcomeState
	}
	if content == "" {
		content = "completed"
	}
	msg, err := messages.Create(ctx, owner, message.CreateMessageParams{
		Role: message.Tool,
		Parts: []message.ContentPart{message.ToolResult{
			ToolCallID: row.ToolCallID, Name: "agent", Content: content,
			IsError: node.OutcomeState != string(jobbatch.StateCompleted),
		}},
	})
	if err != nil {
		return "", fmt.Errorf("batch drive: owner receipt: %w", err)
	}
	return msg.ID, nil
}
