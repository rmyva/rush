// Reaction-independent held batch question routing (production hang fix):
// a child_question notice whose answer was never ACCEPTED must stay
// actionable no matter what the owner's reaction flow did to it
// (BatchReactionMarkReactedWithMessageUpdate →
// MarkSessionNoticesReactedForOwner marks EVERY owner notice reacted as
// soon as the parent produces any message — reacted is not "answered").
// The route set below reuses session_notices + batch_nodes (no second
// ledger): a notice is a route exactly while its marker names the CURRENT
// live incarnation, and the answer sink (coordinator_agent_inject_batch.go)
// closes the notice rows on acceptance, so an answered question never
// routes again and never blocks a later await.
package batchlife

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
)

// DurableQuestionScope selects the exact subject of a durable-ledger guard.
// The default is an exact child session; owner scope is used only by the
// awaiting owner, never by child-addressed inject/redelegate controls.
type DurableQuestionScope uint8

const (
	DurableQuestionScopeChild DurableQuestionScope = iota
	DurableQuestionScopeOwner
)

var (
	// ErrDurableQuestionOutstanding classifies a ledger row that blocks a
	// generic action until the held-question answer path handles it.
	ErrDurableQuestionOutstanding = errors.New("outstanding durable batch question")
	// ErrDurableQuestionStateUnavailable classifies an unreadable ledger read.
	// It is fail-closed: unknown is never treated as absence.
	ErrDurableQuestionStateUnavailable = errors.New("durable batch question state unavailable")
)

// RefuseDurableQuestionAction is the one shared fail-closed guard over the
// optional node-facts resume ledger for answerable work. Absent capability
// preserves the legacy no-durable-row behavior; a failed read always refuses.
// The optional scope defaults to exact child scoping.
func RefuseDurableQuestionAction(ctx context.Context, facts any, id string, scope ...DurableQuestionScope) error {
	mode := DurableQuestionScopeChild
	if len(scope) > 0 {
		mode = scope[0]
	}
	var (
		outstanding bool
		err         error
		subject     = "child"
	)
	switch mode {
	case DurableQuestionScopeChild:
		reader, ok := facts.(interface {
			DurableQuestionOutstanding(context.Context, string) (bool, error)
		})
		if !ok {
			return nil
		}
		outstanding, err = reader.DurableQuestionOutstanding(ctx, id)
	case DurableQuestionScopeOwner:
		subject = "owner"
		reader, ok := facts.(interface {
			DurableQuestionOutstandingForOwner(context.Context, string) (bool, error)
		})
		if !ok {
			return nil
		}
		outstanding, err = reader.DurableQuestionOutstandingForOwner(ctx, id)
	default:
		return fmt.Errorf("%w: invalid scope %d", ErrDurableQuestionStateUnavailable, mode)
	}
	if err != nil {
		return fmt.Errorf("%w: %s %q: %w; refusing action", ErrDurableQuestionStateUnavailable, subject, id, err)
	}
	if outstanding {
		return fmt.Errorf("%w: %s %q has an outstanding durable batch question; answer it through the held-question path", ErrDurableQuestionOutstanding, subject, id)
	}
	return nil
}

// BatchHeldQuestionRoute is one actionable held batch question: a
// child_question notice whose marker names the CURRENT live incarnation
// (batch_nodes row exists, state live, token matches). An answer accepted
// through the sink voids the notice, so the route set is exactly the
// questions still awaiting an answer — independent of `reacted`.
type BatchHeldQuestionRoute struct {
	NoticeID       int64
	ChildSessionID string
	RootID         string
	NodeID         string
	Token          int64
	Depth          int
	Sequence       int64
	Question       string // bounded body line after the marker
	// RouteRevision is the durable route fence read from batch_questions;
	// 0 when the hold has no durable route (live-only).
	RouteRevision int64
}

// ErrBatchAwaitHeldQuestion marks a refusal to sleep/await while a held
// child batch question still awaits an answer.
var ErrBatchAwaitHeldQuestion = errors.New("a held child batch question awaits an answer")

// QuestionMarkerSequence extracts the sequence field ("sequence=S") of
// a published question marker header; 0 when absent or unparseable (the
// publisher never writes sequence <= 0, so 0 disqualifies the row, like an
// unparseable marker). Same header-parsing style as
// QuestionMarkerDepth.
func QuestionMarkerSequence(text string) int64 {
	if !strings.HasPrefix(text, "[batch-question ") {
		return 0
	}
	header := strings.TrimPrefix(text, "[batch-question ")
	if idx := strings.Index(header, "]"); idx >= 0 {
		header = header[:idx]
	}
	for _, field := range strings.Fields(header) {
		if name, value, ok := strings.Cut(field, "="); ok && name == "sequence" {
			s, err := strconv.ParseInt(value, 10, 64)
			if err != nil {
				return 0
			}
			return s
		}
	}
	return 0
}

// batchQuestionMarkerBody returns the bounded body line after the marker
// header: the text after "]\n" with the "SUB-AGENT QUESTION: " prefix
// stripped, cut at the guidance sentence ("\nAnswer with") and capped at
// 200 characters.
func batchQuestionMarkerBody(text string) string {
	const maxBody = 200
	_, body, ok := strings.Cut(text, "]\n")
	if !ok {
		return ""
	}
	body = strings.TrimPrefix(body, "SUB-AGENT QUESTION: ")
	body, _, _ = strings.Cut(body, "\nAnswer with")
	if len(body) > maxBody {
		body = body[:maxBody]
	}
	return body
}

// HeldQuestionRouteDeps supplies the durable marker and node-state rules owned
// by the facts layer, plus its unavailable-facts sentinel.
type HeldQuestionRouteDeps struct {
	ParseMarker      func(string) (string, int64, bool)
	MarkerChild      func(string) string
	NodeStateLive    func(string) bool
	FactsUnavailable error
}

// ActionableHeldQuestionRoutes lists the owner's child_question
// notices that still await an ACCEPTED answer: the retained-debt predicate
// (pending OR delivered, wake=1) WITHOUT a reacted predicate — the owner's
// reaction flow marks every notice reacted without answering the child, so
// reacted must never make an undelivered answer invisible (the production
// hang). The close-on-acceptance write in DeliverHeldAnswer (and the
// execution-side resolution) is what keeps this set bounded. Pool
// discipline: the batch writer pool has exactly ONE connection
// (internal/db/connect.go SetMaxOpenConns(1)), so the notice scan is fully
// read and closed BEFORE any per-candidate fence query. Per candidate the
// fence is the ROOT-joined incarnation read (the node's own row plus its
// root's delivery — a retired root owns no live question channel,
// R12-EF F3): a candidate is skipped as PROVEN-dead only when the node is
// not live, the token does not match, or the root delivery is 'void'. A
// fence READ ERROR is never proven absence: it is collected (first wins)
// and returned with the parsed prefix, so consumers treat the whole answer
// as conservative (err non-nil → refuse). The notice-query/scan error
// paths return err directly. A nil writer is conservative: one unknown
// route plus deps.FactsUnavailable.
func ActionableHeldQuestionRoutes(ctx context.Context, writer *sql.DB, owner string, deps HeldQuestionRouteDeps) ([]BatchHeldQuestionRoute, error) {
	if writer == nil {
		return []BatchHeldQuestionRoute{{}}, deps.FactsUnavailable
	}
	rows, err := writer.QueryContext(ctx,
		`SELECT id, text FROM session_notices WHERE owner = ?1 AND kind = ?2 AND delivery IN ('pending','done') AND wake = 1 ORDER BY id`,
		owner, session.NoticeKindChildQuestion)
	if err != nil {
		return []BatchHeldQuestionRoute{}, err
	}
	type noticeRow struct {
		id   int64
		text string
	}
	var pending []noticeRow
	defer rows.Close()
	for rows.Next() {
		var r noticeRow
		if err := rows.Scan(&r.id, &r.text); err != nil {
			return []BatchHeldQuestionRoute{}, err
		}
		pending = append(pending, r)
	}
	if err := rows.Err(); err != nil {
		return []BatchHeldQuestionRoute{}, err
	}
	var out []BatchHeldQuestionRoute
	var firstErr error
	for _, r := range pending {
		node, token, ok := deps.ParseMarker(r.text)
		depth := QuestionMarkerDepth(r.text)
		seq := QuestionMarkerSequence(r.text)
		if !ok || depth <= 0 || seq <= 0 {
			continue
		}
		// Incarnation fence, root-joined like the store's BatchPublishQuestion:
		// the node's own live state + token AND the root's delivery (a
		// retired root owns no live question channel).
		var rowToken int64
		var state string
		var rootDelivery string
		var rootID string
		if err := writer.QueryRowContext(ctx,
			`SELECT n.token, n.state, r.delivery, r.node_id FROM batch_nodes n JOIN batch_nodes r ON r.node_id = n.root_id WHERE n.node_id = ?1 AND n.owner_session_id = ?2`,
			node, owner).Scan(&rowToken, &state, &rootDelivery, &rootID); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				continue // Удалённая incarnation больше не владеет вопросом.
			}
			// Unknown is NOT proven absence: keep scanning, remember the error.
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if !deps.NodeStateLive(state) || rowToken != token || rootDelivery == "void" {
			continue
		}
		// Durable route fence, best-effort: 0 means no durable route (or an
		// unreadable one); the exact path refuses revision 0.
		var routeRev int64
		if dq, qerr := db.New(writer).GetBatchQuestion(ctx, db.GetBatchQuestionParams{
			RootID: rootID, NodeID: node, LogicalToken: token, QuestionSeq: seq,
		}); qerr == nil && dq.OwnerSessionID == owner {
			routeRev = dq.RouteRevision
		}
		out = append(out, BatchHeldQuestionRoute{
			NoticeID:       r.id,
			ChildSessionID: deps.MarkerChild(r.text),
			RootID:         rootID,
			NodeID:         node,
			Token:          token,
			Depth:          depth,
			Sequence:       seq,
			Question:       batchQuestionMarkerBody(r.text),
			RouteRevision:  routeRev,
		})
	}
	return out, firstErr
}

// HeldQuestionAwaitError builds the await refusal for a route set. An
// empty set OR a conservative-unknown first entry (nil-writer shape) reads
// as "the held-question read is unavailable": refuse conservatively and
// point at the answer tool without naming a question we cannot see.
func HeldQuestionAwaitError(routes []BatchHeldQuestionRoute) error {
	if len(routes) == 0 || routes[0].NodeID == "" {
		return fmt.Errorf("%w: the held-question read is unavailable; answer any child_question notice via inject_agent with the exact child_session_id from the notice before awaiting tasks", ErrBatchAwaitHeldQuestion)
	}
	lines := make([]string, 0, len(routes)+2)
	for i, route := range routes {
		if i == 3 {
			lines = append(lines, fmt.Sprintf("(+%d more)", len(routes)-3))
			break
		}
		lines = append(lines, fmt.Sprintf(
			"child session %q is held at batch node %s (token %d, depth %d, sequence %d)",
			route.ChildSessionID, route.NodeID, route.Token, route.Depth, route.Sequence))
	}
	lines = append(lines, "Answer before awaiting: inject_agent(child_session_id=\"<exact child id>\", message=\"<answer>\") releases the held ask in the SAME batch execution; do not resume_session_id and do not re-delegate.")
	return fmt.Errorf("%w:\n%s", ErrBatchAwaitHeldQuestion, strings.Join(lines, "\n"))
}

// HeldQuestionHintText is the one bounded line a resume-error suffix
// carries (plain text, no leading newline — callers add it).
func HeldQuestionHintText(routes []BatchHeldQuestionRoute) string {
	if len(routes) == 0 || routes[0].NodeID == "" {
		return ""
	}
	r := routes[0]
	return fmt.Sprintf(
		"A held batch question still awaits your answer: inject_agent(child_session_id=%q, message=\"<answer>\") releases the held ask at batch node %s (token %d, depth %d, sequence %d); resuming queues a new run behind it.",
		r.ChildSessionID, r.NodeID, r.Token, r.Depth, r.Sequence)
}

// BatchHeldQuestionSource is the optional capability of the bound
// BatchCutoverFacts for the reaction-independent held-question route read.
// It is deliberately NOT part of the BatchCutoverFacts interface: test fakes
// embed that interface with a nil value and must keep compiling.
type BatchHeldQuestionSource interface {
	ActionableHeldQuestions(ctx context.Context, owner string) ([]BatchHeldQuestionRoute, error)
}

// QuestionMarkerDepth extracts the depth field ("depth=D") of a
// published question marker header; 0 when absent or unparseable (the
// publisher never writes depth <= 0, so 0 disqualifies the row, like an
// unparseable marker).
func QuestionMarkerDepth(text string) int {
	if !strings.HasPrefix(text, "[batch-question ") {
		return 0
	}
	header := strings.TrimPrefix(text, "[batch-question ")
	if idx := strings.Index(header, "]"); idx >= 0 {
		header = header[:idx]
	}
	for _, field := range strings.Fields(header) {
		if name, value, ok := strings.Cut(field, "="); ok && name == "depth" {
			d, err := strconv.Atoi(value)
			if err != nil {
				return 0
			}
			return d
		}
	}
	return 0
}

// ---- Legacy held-answer sink (RE part B, task #412: PURE MOVE from
// internal/agent/coordinator_agent_control.go:486-682; the declarations
// below are byte-identical except for the package-local qualification of
// helpers that already lived here). The root package retains the
// BatchHeldAnswerSink interface, the BatchHeldQuestionFact identity, the
// sentinels, the constructor alias and the per-install coordinator binding.

// BatchInjectRunner is the sink's runner seam: only Inject. *jobbatch.Runner
// satisfies it; tests inject a recording fake.
type BatchInjectRunner interface {
	Inject(ctx context.Context, id jobbatch.ID, msg json.RawMessage) error
}

// NewBatchHeldAnswerSink builds the production sink over the batch writer
// pool and the installed Runner. Nil arguments fail closed: the App then
// installs no sink and inject_agent keeps its legacy behaviour.
func NewBatchHeldAnswerSink(writer *sql.DB, runner BatchInjectRunner) (BatchHeldAnswerSink, error) {
	if writer == nil || runner == nil {
		return nil, errors.New("batch inject bridge: writer and runner are required")
	}
	return &batchHeldAnswerStoreSink{writer: writer, runner: runner}, nil
}

// BatchHeldQuestionFact is the fenced identity of the held question an
// answer was delivered to. Token is the CURRENT incarnation's token from
// batch_nodes (int64 -- the column's type), Depth the held nesting depth the
// answer addressed.
type BatchHeldQuestionFact struct {
	Owner, NodeID string
	Token         int64
	Depth         int
}

// ErrBatchHeldAnswerNone: no committed held question names this child
// session for this owner.
var ErrBatchHeldAnswerNone = errors.New("batch inject bridge: no committed held question for this child session")

// BatchHeldAnswerSink routes one inject_agent answer into the CURRENT
// incarnation's held question of the child's batch node.
type BatchHeldAnswerSink interface {
	DeliverHeldAnswer(ctx context.Context, owner, childSessionID, text string) (BatchHeldQuestionFact, error)
	Close()
}

// package-local aliases so the moved sink body stays byte-identical.
func parseBatchQuestionMarker(text string) (string, int64, bool) {
	return ParseBatchQuestionMarker(text)
}

func batchQuestionMarkerChild(text string) string { return BatchQuestionMarkerChild(text) }

func batchNodeStateLive(state string) bool { return BatchNodeStateLive(state) }

// batchHeldAnswerStoreSink is the production sink. The lookup reuses
// LiveHeldQuestions' exact fence (batch_cutover_facts_node.go): the notice
// must be a pending-or-delivered, wake=1 child_question row of the owner
// (NO reacted predicate -- see the file header) carrying a parseable
// production marker, and the named batch_nodes row must exist for this
// owner with a live state and the marker's exact token -- the incarnation
// fence. On top of that fence the sink filters to the marker's child field
// naming THIS child session and extracts the marker's depth (the answer
// addresses exactly the held depth; inject_agent's schema has no depth
// parameter). On acceptance the matched notice rows are closed, which is
// what keeps the reacted-independent lookup set from growing forever.
type batchHeldAnswerStoreSink struct {
	writer *sql.DB
	route  func(context.Context, string) (*sql.DB, func(), error) // tree writer of an owner
	runner BatchInjectRunner
	closed atomic.Bool
}

// Close disarms the sink; see the interface doc. Called by the App's
// release gate BEFORE the Runner drains.
func (s *batchHeldAnswerStoreSink) Close() { s.closed.Store(true) }

// closedErr is the deterministic post-Close rejection: the execution this
// answer was headed for is being released under the caller.
func closedErr() error {
	return fmt.Errorf("batch inject bridge closed: %w", jobbatch.ErrReleased)
}

// batchHeldQuestionNoticeRow is one candidate notice: its row id (for the
// close-on-acceptance UPDATE) and text.
type batchHeldQuestionNoticeRow struct {
	id   int64
	text string
}

// heldQuestionNotices returns the owner's wake=1 child_question notices,
// oldest first. This is the retained-debt predicate WITHOUT the reacted
// predicate (pending OR already-delivered rows still hold the session while
// wake=1): the owner's reaction flow (BatchReactionMarkReactedWithMessageUpdate
// then MarkSessionNoticesReactedForOwner) marks every notice reacted when the
// parent produces any message, so a reacted question whose answer was never
// accepted must stay routable (the production hang). The close-on-acceptance
// UPDATE below is what prevents this set from growing forever. The result
// set is fully read and closed before the caller issues another query on
// the pool.
func (s *batchHeldAnswerStoreSink) heldQuestionNotices(ctx context.Context, writer *sql.DB, owner string) ([]batchHeldQuestionNoticeRow, error) {
	rows, err := writer.QueryContext(ctx,
		`SELECT id, text FROM session_notices WHERE owner = ?1 AND kind = ?2 AND delivery IN ('pending','done') AND wake = 1 ORDER BY id`,
		owner, session.NoticeKindChildQuestion)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var notices []batchHeldQuestionNoticeRow
	for rows.Next() {
		var n batchHeldQuestionNoticeRow
		if err := rows.Scan(&n.id, &n.text); err != nil {
			return nil, err
		}
		notices = append(notices, n)
	}
	return notices, rows.Err()
}

func (s *batchHeldAnswerStoreSink) DeliverHeldAnswer(ctx context.Context, owner, childSessionID, text string) (BatchHeldQuestionFact, error) {
	if s.closed.Load() {
		return BatchHeldQuestionFact{}, closedErr()
	}
	// Phase 1: collect ALL candidate notice rows; the helper closes them
	// before any second query of the single-connection writer, which would
	// otherwise deadlock on the nested batch_nodes reads.
	writer, release, err := s.on(ctx, owner)
	if err != nil {
		return BatchHeldQuestionFact{}, err
	}
	defer release()
	notices, err := s.heldQuestionNotices(ctx, writer, owner)
	if err != nil {
		return BatchHeldQuestionFact{}, err
	}
	// Phase 2: per-candidate fence queries run with NO open rows.
	var (
		candidate bool // some parseable marker names THIS child
		hit       *BatchHeldQuestionFact
		hitSeq    uint64 // the newest fence-in candidate's marker sequence
		fenceErr  error  // deterministic fence failure of the newest candidate
	)
	for _, notice := range notices {
		if childSessionID == "" || batchQuestionMarkerChild(notice.text) != childSessionID {
			continue
		}
		node, token, ok := parseBatchQuestionMarker(notice.text)
		depth := batchQuestionMarkerDepth(notice.text)
		seq := QuestionMarkerSequence(notice.text)
		if !ok || depth <= 0 || seq <= 0 {
			continue
		}
		candidate = true
		hit, hitSeq, fenceErr = nil, 0, nil
		var rowToken int64
		var state, rootDelivery string
		ferr := writer.QueryRowContext(ctx,
			`SELECT n.token, n.state, r.delivery FROM batch_nodes n JOIN batch_nodes r ON r.node_id = n.root_id WHERE n.node_id = ?1 AND n.owner_session_id = ?2`,
			node, owner).Scan(&rowToken, &state, &rootDelivery)
		switch {
		case ferr != nil:
			fenceErr = fmt.Errorf("batch node %s: %w: no live batch_nodes row for this owner", node, batchinst.ErrBatchAgentStaleGeneration)
		case !batchNodeStateLive(state) || rowToken != token || rootDelivery == "void":
			fenceErr = fmt.Errorf("batch node %s: %w: notice token %d vs node token %d state %q", node, batchinst.ErrBatchAgentStaleGeneration, token, rowToken, state)
		default:
			hit = &BatchHeldQuestionFact{Owner: owner, NodeID: node, Token: rowToken, Depth: depth}
			hitSeq = uint64(seq) // safe: seq > 0 was required above
		}
	}
	if hit == nil {
		if candidate && fenceErr != nil {
			return BatchHeldQuestionFact{}, fenceErr
		}
		return BatchHeldQuestionFact{}, ErrBatchHeldAnswerNone
	}
	if !expectedHeldQuestion(ctx, hit.NodeID, hit.Token, hitSeq) {
		return BatchHeldQuestionFact{}, errBatchHeldAddressMismatch
	}
	// Re-check after the (possibly slow) fence reads: a concurrent drain
	// must not receive an answer routed across the closed boundary.
	if s.closed.Load() {
		return *hit, closedErr()
	}
	// The wire shape is the production batchAgentInjectMessage: the depth
	// must name the held depth AND the sequence the exact published question
	// the answer addresses (deliver refuses any other depth or sequence) and
	// the text is the JSON-encoded answer string
	// (batchAgentAskQuestionTool unmarshals it back).
	raw, err := json.Marshal(batchinst.AgentInjectMessage{Depth: hit.Depth, Sequence: hitSeq, Text: mustJSONString(text)})
	if err != nil {
		return *hit, err
	}
	// No rows/tx is open here: the pool connection is free for
	// Runner.Inject's own control request.
	if err := s.runner.Inject(ctx, jobbatch.ID(hit.NodeID), raw); err != nil {
		// Deterministic rejections (ErrBatchAgentStaleGeneration,
		// ErrBatchAgentStopped, ErrBatchAgentNotHeld,
		// jobbatch.ErrReleased, ...) propagate wrapped with the node --
		// never swallowed, never delivered to a new incarnation.
		return *hit, fmt.Errorf("batch node %s: %w", hit.NodeID, err)
	}
	// Accepted: close the matched notice rows with ONE ExecContext (no rows
	// open here). Every open question of this child's incarnation is stale
	// after the answer, so all matched rows close together. If the close
	// fails, the answer WAS delivered: report it -- a retry then fails
	// deterministically (notice gone -> ErrBatchHeldAnswerNone -> legacy
	// mailbox, or the runner's NotHeld), never double-delivering.
	var matchedNotices []int64
	for _, notice := range notices {
		node, token, ok := parseBatchQuestionMarker(notice.text)
		seq := QuestionMarkerSequence(notice.text)
		if ok && node == hit.NodeID && token == hit.Token && seq > 0 && uint64(seq) <= hitSeq &&
			batchQuestionMarkerChild(notice.text) == childSessionID {
			matchedNotices = append(matchedNotices, notice.id)
		}
	}
	placeholders := make([]string, len(matchedNotices))
	args := make([]any, 0, len(matchedNotices)+2)
	args = append(args, time.Now().Unix(), session.NoticeKindChildQuestion)
	for i, id := range matchedNotices {
		placeholders[i] = fmt.Sprintf("?%d", i+3)
		args = append(args, id)
	}
	closeSQL := fmt.Sprintf(
		`UPDATE session_notices SET delivery = 'void', wake = 0, updated_at = ?1 WHERE kind = ?2 AND id IN (%s)`,
		strings.Join(placeholders, ", "))
	if _, cerr := writer.ExecContext(ctx, closeSQL, args...); cerr != nil {
		return *hit, fmt.Errorf("batch node %s: close answered question notice: %w", hit.NodeID, cerr)
	}
	return *hit, nil
}

// mustJSONString encodes one answer string as a JSON string value.
// json.Marshal of a string cannot fail; the helper keeps the error shape
// explicit for the RawMessage field.
func mustJSONString(text string) json.RawMessage {
	raw, err := json.Marshal(text)
	if err != nil {
		return json.RawMessage(`""`)
	}
	return raw
}

func batchQuestionMarkerDepth(text string) int { return QuestionMarkerDepth(text) }

// ---- Exact parked-question answer (RE part B, task #412): the exact
// delegate behind the coordinator's internal AnswerBatchQuestionExact. The
// App installs it under a park-resume profile.

// ExactQuestionKind distinguishes the parked durable question (the only
// supported kind) from the LIVE-only held call (not built in RE).
type ExactQuestionKind uint8

const (
	// ExactQuestionParked: the durable W/A question (resume store rows).
	ExactQuestionParked ExactQuestionKind = iota
	// ExactQuestionLiveHeld: the rowless live held call -- REFUSED (typed
	// unsupported, no change: the notice is not retired and nothing is
	// injected) until the LIVE-only half is built.
	ExactQuestionLiveHeld
)

// ExactQuestionAddress is the full address for ONE parked question. Ref is
// the exact Q = (root, node, publishing token, positive sequence). Owner is
// the trusted call context and is NEVER carried in the address.
type ExactQuestionAddress struct {
	Kind           ExactQuestionKind
	Ref            resume.QuestionRef
	ChildSessionID string
	Depth          int
	RouteRevision  int64
}

// ExactAnswerProgress is the drive observation of one exact answer: an
// observation, never a new identity.
type ExactAnswerProgress uint8

const (
	// ExactAnswerPending (accepted_pending): a nonempty durable receipt
	// exists but the answer is not (yet) consumed -- including a post-commit
	// drive failure. Never surfaced as "answer rejected".
	ExactAnswerPending ExactAnswerProgress = iota
	// ExactAnswerConsumed: the C receipt latched.
	ExactAnswerConsumed
	// ExactAnswerAborted: the parked question is gone or the registry
	// disagrees with the ORIGINAL Q.
	ExactAnswerAborted
)

// ExactAnswerResult is the exact answer result: the echoed address, the
// stable receipt (Q/kind, accepted time, A1 revision -- NO answer text) and
// the drive observation.
type ExactAnswerResult struct {
	Address  ExactQuestionAddress
	Receipt  resume.Receipt
	Progress ExactAnswerProgress
}

// Exact-answer refusals. Absent capability fails closed at the coordinator;
// a notice seen before entry registration is retryable not-ready, never a
// live fallback.
var (
	// ErrBatchExactNotReady: the park registry has no matching entry yet
	// (retry: the watcher registers right after P). NO write happened.
	ErrBatchExactNotReady = errors.New("batch exact answer: park registry entry not registered yet")
	// ErrBatchExactStaleAddress: the address does not match the registered
	// park entry (second question of the same child, another node of the
	// same child, stale token/sequence) -- refused, nothing changed.
	ErrBatchExactStaleAddress = errors.New("batch exact answer: address does not match the registered park entry")
	// ErrBatchExactUnsupportedKind: LiveHeld or unknown kind -- unsupported
	// in RE, no change made.
	ErrBatchExactUnsupportedKind = errors.New("batch exact answer: only parked questions are supported")
	// ErrBatchExactAnswerStopPending: a matching pending Stop control
	// request exists for the addressed node -- the fresh accept refuses
	// before ANY write; the caller may retry after the Stop settles. No
	// Stop/answer precedence is decided here.
	ErrBatchExactAnswerStopPending = errors.New("batch exact answer: a pending stop request exists for this node")
)

// BatchExactQuestionAnswerer is the OPTIONAL exact capability on the
// per-install binding: implemented by ExactAnswerSink; the coordinator
// type-asserts the installed sink value and fails closed when absent.
type BatchExactQuestionAnswerer interface {
	AnswerExact(ctx context.Context, owner string, addr ExactQuestionAddress, text string) (ExactAnswerResult, error)
}

// ExactAnswerDeps are the injected exact-answer ports. Accept wraps
// sessionbatch.BatchStore.BatchAcceptChildAnswerExact (part A) and MUST take
// its time from the HOST, never the caller. ReplayRead is the READ-ONLY
// retained-receipt reread (db.Queries.GetBatchAnswer + GetBatchQuestion
// shape): it serves an authenticated replay (original actor, then bytes)
// WITHOUT any store write when the registry entry is absent or mismatched —
// an existing receipt replays even when the entry is gone, and a mismatch
// WITHOUT a retained receipt refuses before ANY write. ReadImages is the
// read-only committed park-image reread (db.Queries.ReadBatchParkImages
// shape). ReplayRead and ReadImages are REQUIRED (they back the drive's
// fail-closed proofs of receipt and quiescence). The resumed Start owns the
// real child C (state.ConsumeResumedAnswer) — this sink never consumes.
// Nil Accept/Park/Registry/ReplayRead/ReadImages fail closed.
type ExactAnswerDeps struct {
	Accept     func(ctx context.Context, owner string, in sessionbatch.BatchAcceptAnswerInput) (resume.Receipt, error)
	Park       childagent.ParkPort
	Registry   *childagent.ResumeRegistry
	ReplayRead func(ctx context.Context, owner, childSessionID string, ref resume.QuestionRef) (db.BatchAnswer, bool, error)
	ReadImages func(ctx context.Context, owner, root string) ([]db.BatchParkImageRow, error)
	// Host is the install's trusted batch host identity for the
	// pending-Stop preflight (NEVER caller-supplied, and NOT an address
	// field): required non-empty, captured here so an address can never
	// widen or bypass the host fence.
	Host string
	// StopProbe is the pending-Stop preflight over the TRUSTED Host above
	// (sessionbatch.BatchStore.PendingControls shape keyed by (owner, host,
	// root), filtered to status 'pending' and the exact node): a FRESH
	// exact accept refuses BEFORE any write when a matching pending Stop
	// exists; an authenticated receipt replay bypasses it. No Stop/answer
	// precedence is decided beyond the refusal. A probe read error fails
	// closed.
	StopProbe func(ctx context.Context, owner, host, root, node string) (bool, error)
	Wait      childagent.ParkRetryWait
	// HostNow supplies the accept timestamp; nil selects time.Now (still
	// host time -- the caller's timestamp is never consulted).
	HostNow func() int64
	// DurableOnly leaves live holds to the child-only answer (served profile).
	DurableOnly bool
}

// ExactAnswerSink implements BatchExactQuestionAnswerer over part A's store
// accept, the non-mutating registry probe and the drive helper.
type ExactAnswerSink struct{ deps ExactAnswerDeps }

// NewExactAnswerSink builds the exact sink; nil required deps fail closed.
func NewExactAnswerSink(deps ExactAnswerDeps) (*ExactAnswerSink, error) {
	// Fail closed: without BOTH read-only proof readers the drive could
	// deliver A1/C without a committed receipt or proven quiescence.
	if deps.Accept == nil || deps.Park == nil || deps.Registry == nil ||
		deps.ReplayRead == nil || deps.ReadImages == nil || deps.StopProbe == nil {
		return nil, errors.New("batch exact answer: accept, park port, registry, receipt, image and stop readers are required")
	}
	if deps.Host == "" {
		return nil, errors.New("batch exact answer: trusted host identity is required")
	}
	return &ExactAnswerSink{deps: deps}, nil
}

// AnswerExact implements BatchExactQuestionAnswerer. Fresh-accept order:
// validate address+text, probe the registry (non-mutating), call the store
// accept with HOST time, ONLY then drive. An authenticated replay (same
// actor, same bytes) returns the ORIGINAL receipt with Replayed=true and
// repairs a pending drive; different bytes conflict; another actor is
// denied; a foreign owner/child is unknown -- all classified by part A's
// store transaction. A post-commit drive failure returns the nonempty
// receipt with pending progress and a NIL error -- never "answer rejected".
func (s *ExactAnswerSink) AnswerExact(ctx context.Context, owner string, addr ExactQuestionAddress, text string) (ExactAnswerResult, error) {
	if addr.Kind != ExactQuestionParked {
		// LiveHeld/unknown: typed unsupported, no change (no retire, no
		// inject).
		return ExactAnswerResult{}, ErrBatchExactUnsupportedKind
	}
	if err := errors.Join(resume.ValidateRef(addr.Ref), resume.ValidateAnswerText(text)); err != nil {
		return ExactAnswerResult{}, err
	}
	if addr.ChildSessionID == "" || addr.Depth <= 0 || addr.RouteRevision <= 0 {
		return ExactAnswerResult{}, fmt.Errorf("batch exact answer: child/depth/route revision: %w", resume.ErrValidation)
	}
	// Non-mutating probe (Resolve mutates; HeldScope ignores owner and is
	// not authorization). On an ABSENT or MISMATCHED registry entry the
	// ordinary accepting call is NEVER used blind: first a READ-ONLY
	// retained-receipt reread classifies an authenticated replay (original
	// actor, then bytes) -- an existing receipt replays even when the entry
	// is gone, WITHOUT any store write. Only when no retained receipt exists
	// does the probe verdict refuse BEFORE any write: None/NotReady is the
	// retryable not-ready (a notice seen before the watcher's P
	// registration is never a live fallback), Mismatch is the typed stale
	// address (second question of the same child, another node, stale
	// token/sequence/depth) -- both leave the store untouched.
	_, verdict := s.deps.Registry.Probe(owner, addr.Ref.RootID, addr.Ref.NodeID, addr.Ref.Token, addr.Ref.Sequence, addr.ChildSessionID, addr.RouteRevision, addr.Depth)
	if verdict != childagent.ProbeReady {
		receipt, ok, rerr := s.replayOnly(ctx, owner, addr, text)
		if rerr != nil {
			// Classified by the read-only reread: denial or conflict.
			return ExactAnswerResult{}, rerr
		}
		if ok {
			// Authenticated receipt: the ORIGINAL identity is returned even
			// though the registry entry is absent/mismatched. The drive is
			// repaired only where the registry still allows it; at a
			// mismatched entry the drive aborts (never the wrong question).
			progress := ExactAnswerPending
			// Abort ONLY on proven disposition/supersession in the committed
			// park image, whatever the registry verdict (absent, not ready or
			// mismatched); otherwise stay pending.
			if images, ierr := s.deps.ReadImages(ctx, owner, addr.Ref.RootID); ierr == nil {
				_, imageState := childagent.ClassifyImage(images, addr.Ref)
				if imageState == childagent.ExactImageDisposition ||
					imageState == childagent.ExactImageSuperseded {
					progress = ExactAnswerAborted
				}
			}
			// Durable C proof decides consumed (read-only reread).
			if answer, ok2, aerr := s.deps.ReplayRead(ctx, owner, addr.ChildSessionID, addr.Ref); aerr == nil && ok2 && answer.ConsumedMessageID.Valid {
				progress = ExactAnswerConsumed
			}
			return ExactAnswerResult{Address: addr, Receipt: receipt, Progress: progress}, nil
		}
		if verdict == childagent.ProbeMismatch {
			return ExactAnswerResult{}, ErrBatchExactStaleAddress
		}
		return ExactAnswerResult{}, ErrBatchExactNotReady
	}
	// Pending-Stop preflight (fresh accepts only): a retained receipt
	// (ready probe included) bypasses it -- the store replays it and the
	// preflight must never block an authenticated replay. An unreadable
	// receipt state fails closed BEFORE the Stop decision and BEFORE any
	// write: neither a new accept nor a Stop bypass is allowed blind.
	_, retained, rerr := s.deps.ReplayRead(ctx, owner, addr.ChildSessionID, addr.Ref)
	if rerr != nil {
		return ExactAnswerResult{}, fmt.Errorf("batch exact answer: receipt reread unavailable: %w", rerr)
	}
	if !retained {
		stopPending, serr := s.deps.StopProbe(ctx, owner, s.deps.Host, addr.Ref.RootID, addr.Ref.NodeID)
		if serr != nil {
			// Fail closed: an unreadable Stop state refuses, never accepts.
			return ExactAnswerResult{}, fmt.Errorf("batch exact answer: pending stop probe unavailable: %w", serr)
		}
		if stopPending {
			return ExactAnswerResult{}, ErrBatchExactAnswerStopPending
		}
	}
	now := time.Now().Unix()
	if s.deps.HostNow != nil {
		now = s.deps.HostNow()
	}
	receipt, err := s.deps.Accept(ctx, owner, sessionbatch.BatchAcceptAnswerInput{
		Ref: addr.Ref, ChildSessionID: addr.ChildSessionID,
		ActorSessionID: owner, ActorKind: "session",
		Text: text, RouteRevision: addr.RouteRevision, Depth: int64(addr.Depth), AcceptedAt: now,
		Host: s.deps.Host,
	})
	if err != nil {
		return ExactAnswerResult{}, err
	}
	// ONLY after the accept commit: drive the parked execution. A drive
	// failure keeps the nonempty receipt with pending progress -- the
	// receipt is NOT rejected.
	progress, driveErr := childagent.DriveExactAnswer(ctx, childagent.ExactDriveDeps{
		Park: s.deps.Park, Registry: s.deps.Registry, Wait: s.deps.Wait,
		ReadImages: s.deps.ReadImages,
		ReadAnswer: func(ctx context.Context, ref resume.QuestionRef) (db.BatchAnswer, bool, error) {
			return s.deps.ReplayRead(ctx, owner, addr.ChildSessionID, ref)
		},
	}, childagent.ExactDriveAddress{
		Owner: owner, Ref: addr.Ref, ChildSessionID: addr.ChildSessionID,
		Depth: addr.Depth, RouteRevision: addr.RouteRevision,
	})
	result := ExactAnswerResult{Address: addr, Receipt: receipt, Progress: exactProgressOf(progress)}
	// Durable C proof decides consumed: the drive's C request alone is an
	// admission request, so re-read the receipt (read-only) and only a set
	// ConsumedMessageID reports consumed.
	if answer, ok, aerr := s.deps.ReplayRead(ctx, owner, addr.ChildSessionID, addr.Ref); aerr == nil && ok && answer.ConsumedMessageID.Valid {
		result.Progress = ExactAnswerConsumed
	}
	if driveErr != nil && result.Progress != ExactAnswerAborted {
		// A post-commit drive failure never becomes an answer rejection; a
		// PROVEN abort stays aborted, everything else stays pending.
		result.Progress = ExactAnswerPending
	}
	return result, nil
}

// replayOnly is the READ-ONLY replay classification used when the registry
// entry is absent or mismatched: the question's immutable owner/child are
// verified, then the original ACTOR and only then the BYTES are compared --
// never a write. Classification order matches resume.AcceptTx. A missing
// answer row (ok=false) is not an error: the caller refuses on the probe
// verdict instead.
func (s *ExactAnswerSink) replayOnly(ctx context.Context, owner string, addr ExactQuestionAddress, text string) (resume.Receipt, bool, error) {
	if s.deps.ReplayRead == nil {
		return resume.Receipt{}, false, nil
	}
	answer, ok, err := s.deps.ReplayRead(ctx, owner, addr.ChildSessionID, addr.Ref)
	if err != nil || !ok {
		return resume.Receipt{}, false, err
	}
	if answer.ActorSessionID != owner || answer.ActorKind != "session" {
		return resume.Receipt{}, false, fmt.Errorf("resume: replay is not by the original actor: %w", resume.ErrNotOriginalActor)
	}
	if answer.AnswerText != text {
		return resume.Receipt{}, false, fmt.Errorf("resume: answer bytes differ from the committed payload: %w", resume.ErrConflict)
	}
	return resume.Receipt{
		Ref:              addr.Ref,
		AcceptedAt:       answer.AcceptedAt,
		AcceptedRevision: answer.AcceptedRevision,
		Replayed:         true,
	}, true, nil
}

func exactProgressOf(p childagent.ExactDriveProgress) ExactAnswerProgress {
	switch p {
	case childagent.DriveConsumed:
		return ExactAnswerConsumed
	case childagent.DriveAborted:
		return ExactAnswerAborted
	}
	return ExactAnswerPending
}
