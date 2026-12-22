// Package resume is the RECEIPTS lane (joint plan #263 row 09, R-D): durable
// storage and the writer protocol for the exact ask and the authorized answer
// of a resumable batch question. It owns the transactional primitives
// Publish (P: immutable ask + route fence) and Accept (A1: immutable answer
// bytes elected once by insert-once compare-and-set) plus the ordered work
// ledger and active-debt purge. There is deliberately NO physical driver, no
// user-facing mode and no Engine wiring here; later lanes (PARK, CHILD,
// ROUTE) call these primitives from their own commit points.
//
// Layer rule: this package imports internal/store/db (generated queries)
// only. Callers pass detached values; the package never borrows engine trees
// and never opens its own long-lived writer beyond the per-call transaction.
package resume

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"unicode"
	"unicode/utf8"
)

// Bounds from the resume design section 5: question and answer text are
// bounded at 16 KiB each, at most 16 options of 256 bytes each. Sizes are
// BYTE counts; valid bytes are never trimmed.
const (
	MaxAskBytes    = 16 * 1024
	MaxAnswerBytes = 16 * 1024
	MaxOptions     = 16
	MaxOptionBytes = 256
	MaxIDBytes     = 512
	MaxExportBytes = 256

	// Hard ask caps from the resume design (section 5): at most 64
	// simultaneously open asks per owner session and at most 256 questions
	// per root over the root's lifetime.
	MaxOpenAsksPerOwner = 64
	MaxAsksPerRoot      = 256
)

// Question phases (the `phase` column vocabulary of batch_questions).
const (
	PhaseWaiting   = "waiting_for_answer"
	PhaseAnswered  = "answered"
	PhaseConsumed  = "consumed"
	PhaseExpired   = "expired"
	PhaseCancelled = "cancelled"
	PhaseAborted   = "aborted"
)

const (
	RouteTTLSeconds      int64 = 24 * 60 * 60
	RouteGraceSeconds    int64 = 5 * 60
	ResumeWindowSeconds  int64 = 72 * 60 * 60
	MaxQuestionRouteHops       = 64
)

// the caller-facing sentinels below are mutually distinct so that a receipt
// caller can distinguish a hard conflict from a retryable unknown question.
var (
	ErrValidation        = errors.New("resume: invalid input")
	ErrConflict          = errors.New("resume: conflicting write")
	ErrNotOriginalActor  = errors.New("resume: replay is not by the original actor")
	ErrUnknownQuestion   = errors.New("resume: unknown question")
	ErrNotWaiting        = errors.New("resume: question is not waiting for an answer")
	ErrRouteStale        = errors.New("resume: route revision mismatch")
	ErrExpired           = errors.New("resume: question expired")
	ErrOpenQuestion      = errors.New("resume: node already has an unresolved question")
	ErrNotTerminal       = errors.New("resume: root is not terminal")
	ErrOverflow          = errors.New("resume: sequence overflow")
	ErrActiveDebt        = errors.New("resume: active question debt")
	ErrAskCap            = errors.New("resume: ask cap exceeded")
	ErrStopRequested     = errors.New("resume: stop requested")
	ErrRouteUnauthorized = errors.New("resume: route principal is not authorized")
	ErrRouteExpired      = errors.New("resume: route deadline elapsed")
	ErrExportBound       = errors.New("resume: the step's answer is already bound to another question")
)

// QuestionRef is Q = (root, node, logical token, positive sequence). It is
// the only address an answerer may use; identity is never parsed out of
// question text.
type QuestionRef struct {
	RootID   string
	NodeID   string
	Token    int64
	Sequence int64
}

// Ask is one P payload: the immutable ask frame. Options must be nil-safe
// (nil and empty both mean no options). ExportID empty means a private ask.
type Ask struct {
	RootID             string
	NodeID             string
	OwnerSessionID     string
	Token              int64
	AttemptOrdinal     int64
	ChildSessionID     string
	AssistantMessageID string
	ToolCallID         string
	CallPosition       int64
	QuestionText       string
	Options            []string
	ExportID           string
	RouteRevision      int64
	// Route is the R-D-minimal INITIAL assignment: the principal kind
	// (session|token|human), the server-derived principal identity and the
	// route reason. It is persisted once per Q/revision and is immutable.
	RoutePrincipalKind string
	RoutePrincipalID   string
	RouteReason        string
	EndpointKind       string
	EndpointID         string
	RecoveryDecisionID string
	CreatedAt          int64
	ExpiresAt          int64 // 0 = default question TTL, capped by the hard deadline.
	HardDeadlineAt     int64
	TimeFloor          int64
}

// AnswerInput is one A1 payload: the authorized answer bytes and the actor.
type AnswerInput struct {
	Ref            QuestionRef
	Text           string
	ActorSessionID string
	ActorKind      string // session | token | human
	// RouteRevision is the caller's observed fence; it must equal the ask's
	// current route revision or the accept refuses without disclosing state.
	RouteRevision int64
	// AcceptedRevision is the caller's monotone input revision for the
	// consume-work receipt; AcceptedAt is the store-observed commit time.
	AcceptedRevision int64
	AcceptedAt       int64
	// Host, when set, scopes the pending-Stop fence to that trusted host: a
	// Stop request recorded under another host never blocks this accept.
	Host string
}

// Receipt is the A1 result. Replayed marks a repeated authorized request for
// the SAME question by the ORIGINAL actor with the SAME bytes: the original
// receipt values are returned and nothing is written.
type Receipt struct {
	Ref              QuestionRef
	AcceptedAt       int64
	AcceptedRevision int64
	Replayed         bool
}

// ParsePositiveDecimal decodes a canonical decimal wire string (token,
// sequence, route revision). It rejects the empty string, a sign, leading
// zeros, non-digits and 64-bit overflow; "0" is not positive.
func ParsePositiveDecimal(s string) (int64, error) {
	if s == "" || (len(s) > 1 && s[0] == '0') {
		return 0, fmt.Errorf("resume: decimal %q: %w", s, ErrValidation)
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, fmt.Errorf("resume: decimal %q: %w", s, ErrValidation)
		}
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v <= 0 {
		return 0, fmt.Errorf("resume: decimal %q: %w", s, ErrValidation)
	}
	return v, nil
}

func validID(field, v string, max int) error {
	if v == "" {
		return fmt.Errorf("resume: %s: %w", field, ErrValidation)
	}
	if len(v) > max {
		return fmt.Errorf("resume: %s: %w", field, ErrValidation)
	}
	if !utf8.ValidString(v) {
		return fmt.Errorf("resume: %s: %w", field, ErrValidation)
	}
	return nil
}

func validText(field, v string, max int) error {
	if err := validID(field, v, max); err != nil {
		return err
	}
	// validID already verified strict UTF-8; any Unicode whitespace rune
	// (ASCII space/tab/newline/CR plus NBSP, and the rest of Zs/Zl/Zp) counts
	// as blank, so whitespace-only asks/answers/reasons are rejected.
	for _, r := range v {
		if !unicode.IsSpace(r) {
			return nil
		}
	}
	return fmt.Errorf("resume: %s: %w", field, ErrValidation) // blank
}

// ValidateAsk enforces every bound before any row is written.
func ValidateAsk(a *Ask) error {
	if err := validID("root_id", a.RootID, MaxIDBytes); err != nil {
		return err
	}
	if err := validID("node_id", a.NodeID, MaxIDBytes); err != nil {
		return err
	}
	if err := validID("owner_session_id", a.OwnerSessionID, MaxIDBytes); err != nil {
		return err
	}
	if a.Token <= 0 {
		return fmt.Errorf("resume: token: %w", ErrValidation)
	}
	if a.AttemptOrdinal <= 0 {
		return fmt.Errorf("resume: attempt_ordinal: %w", ErrValidation)
	}
	if err := validID("child_session_id", a.ChildSessionID, MaxIDBytes); err != nil {
		return err
	}
	if err := validID("assistant_message_id", a.AssistantMessageID, MaxIDBytes); err != nil {
		return err
	}
	if err := validID("tool_call_id", a.ToolCallID, MaxIDBytes); err != nil {
		return err
	}
	if a.CallPosition < 0 {
		return fmt.Errorf("resume: call_position: %w", ErrValidation)
	}
	if err := validText("question_text", a.QuestionText, MaxAskBytes); err != nil {
		return err
	}
	if len(a.Options) > MaxOptions {
		return fmt.Errorf("resume: options: %w", ErrValidation)
	}
	for i, opt := range a.Options {
		if err := validText(fmt.Sprintf("options[%d]", i), opt, MaxOptionBytes); err != nil {
			return err
		}
	}
	if a.ExportID != "" {
		if err := validID("export_id", a.ExportID, MaxExportBytes); err != nil {
			return err
		}
	}
	if a.RouteRevision <= 0 {
		return fmt.Errorf("resume: route_revision: %w", ErrValidation)
	}
	// NOTE: validActorKind is a VOCABULARY check only. The route principal is
	// not semantically authenticated at validation time; the storage-level
	// assigned-principal equality lives in authorizedActor (Accept), and the
	// full tenant/ancestry authorizer is unimplemented (later ROUTE lane).
	if !validActorKind(a.RoutePrincipalKind) {
		return fmt.Errorf("resume: route_principal_kind: %w", ErrValidation)
	}
	if err := validID("route_principal_id", a.RoutePrincipalID, MaxIDBytes); err != nil {
		return err
	}
	if err := validText("route_reason", a.RouteReason, MaxExportBytes); err != nil {
		return err
	}
	if a.TimeFloor < 0 || a.HardDeadlineAt < 0 {
		return fmt.Errorf("resume: deadline: %w", ErrValidation)
	}
	if a.EndpointKind != "" && a.EndpointKind != "parent_batch" && a.EndpointKind != "root_agent" && a.EndpointKind != "invoking_process" {
		return fmt.Errorf("resume: endpoint_kind: %w", ErrValidation)
	}
	if a.EndpointKind == "invoking_process" && a.EndpointID == "" {
		return fmt.Errorf("resume: endpoint_id: %w", ErrValidation)
	}
	if a.EndpointID != "" {
		if err := validID("endpoint_id", a.EndpointID, MaxIDBytes); err != nil {
			return err
		}
	}
	if a.RecoveryDecisionID != "" {
		if err := validID("recovery_decision_id", a.RecoveryDecisionID, MaxIDBytes); err != nil {
			return err
		}
	}
	if a.CreatedAt <= 0 {
		return fmt.Errorf("resume: created_at: %w", ErrValidation)
	}
	if a.ExpiresAt < 0 {
		return fmt.Errorf("resume: expires_at: %w", ErrValidation)
	}
	return nil
}

// ValidateAnswerText enforces the A1 byte rules: strict UTF-8, nonblank,
// at most MaxAnswerBytes. Valid bytes are returned untouched.
func ValidateAnswerText(text string) error {
	return validText("answer_text", text, MaxAnswerBytes)
}

// ValidateRef checks the literal Q identity on every mutation.
func ValidateRef(ref QuestionRef) error {
	if err := validID("root_id", ref.RootID, MaxIDBytes); err != nil {
		return err
	}
	if err := validID("node_id", ref.NodeID, MaxIDBytes); err != nil {
		return err
	}
	if ref.Token <= 0 || ref.Sequence <= 0 {
		return fmt.Errorf("resume: ref identity: %w", ErrValidation)
	}
	return nil
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// answerBytesEqual pins byte equality of a replay against the stored digest
// and the stored text (belt and braces: the digest alone could alias).
func answerBytesEqual(storedText, storedDigest, text string) bool {
	return storedText == text && storedDigest == sha256Hex(text)
}
