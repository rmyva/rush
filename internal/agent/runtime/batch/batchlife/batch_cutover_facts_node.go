package batchlife

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/drainctl"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	sessionnotice "github.com/PHPCraftdream/rush/internal/session/state/sessionnotice"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// ErrBatchFactsUnavailable marks a missing node source dependency. It is a
// terminal condition: callers must surface it as an error, never retry it.
// It is a typed-string CONSTANT (implements error via Error()): a constant
// cannot be reassigned, so the sentinel identity cannot be mutated by a
// stray `ErrBatchFactsUnavailable = ...` in this package or a test. Boxing
// into an error interface preserves the comparable value, so errors.Is
// identity holds for copies such as the root alias
// ErrBatchFactsSourceUnavailable in internal/agent/agent_codex_recovery.go.
type batchFactsUnavailableError string

func (e batchFactsUnavailableError) Error() string { return string(e) }

const ErrBatchFactsUnavailable batchFactsUnavailableError = "batch facts: node source unavailable"

// UnknownBatchCutoverFacts is the flag-ON fail-safe: no node source could be
// constructed (no binding, no live reader). It never touches the ledger and
// answers every question conservatively: debt true, live true.
type UnknownBatchCutoverFacts struct{}

func (UnknownBatchCutoverFacts) SelectedDebtExists(context.Context, string) (bool, error) {
	return true, nil
}

func (UnknownBatchCutoverFacts) CaptureVisibleDebt(context.Context, string) (session.BatchDebtSnapshot, error) {
	return session.BatchDebtSnapshot{}, ErrBatchFactsUnavailable
}

func (UnknownBatchCutoverFacts) PendingInclusiveDebt(context.Context, string) (session.BatchPendingDebt, error) {
	return session.BatchPendingDebt{}, ErrBatchFactsUnavailable
}

func (UnknownBatchCutoverFacts) PendingInclusiveDebtSummary(context.Context, string) (bool, []string, error) {
	return true, nil, ErrBatchFactsUnavailable
}

func (UnknownBatchCutoverFacts) ReactedFailedTexts(context.Context, string) ([]session.BatchReactedFailedText, error) {
	return nil, ErrBatchFactsUnavailable
}

func (UnknownBatchCutoverFacts) LiveWorkSummary(context.Context, string) (int, int, error) {
	return 1, 1, ErrBatchFactsUnavailable
}

func (UnknownBatchCutoverFacts) LiveScopeForOwners(_ context.Context, owners []string) ([]agentcall.BatchLiveScopeEntry, error) {
	out := make([]agentcall.BatchLiveScopeEntry, 0, len(owners))
	for _, o := range owners {
		out = append(out, agentcall.BatchLiveScopeEntry{Owner: o, Live: true})
	}
	return out, ErrBatchFactsUnavailable
}

func (UnknownBatchCutoverFacts) LiveDelegationChildOf(context.Context, string, string) (bool, error) {
	return true, nil
}

func (UnknownBatchCutoverFacts) DelegationChildEver(context.Context, string, string) (bool, error) {
	return true, nil
}

func (UnknownBatchCutoverFacts) LiveNodes(context.Context, string) ([]session.BatchLiveNode, error) {
	return nil, ErrBatchFactsUnavailable
}

func (UnknownBatchCutoverFacts) LiveDelegationNodes(context.Context, string) ([]session.BatchLiveNode, error) {
	return nil, ErrBatchFactsUnavailable
}

func (UnknownBatchCutoverFacts) AttemptRows(context.Context, string, session.BatchDebtSnapshot, int) (agentcall.BatchAttemptRows, error) {
	return agentcall.BatchAttemptRows{}, ErrBatchFactsUnavailable
}

func (UnknownBatchCutoverFacts) IncrementWakeAttempts(context.Context, string, session.BatchDebtSnapshot) error {
	return ErrBatchFactsUnavailable
}

func (UnknownBatchCutoverFacts) SettleReactedFailedWithMarker(context.Context, string, session.BatchDebtSnapshot, string) (int64, error) {
	return 0, ErrBatchFactsUnavailable
}

func (UnknownBatchCutoverFacts) DebtToolCallIDs(context.Context, session.BatchDebtSnapshot) []string {
	return nil
}

func (UnknownBatchCutoverFacts) PullBatchNotices(context.Context, message.Service, string) ([]sessionnotice.PulledNotice, error) {
	return nil, nil
}

func (UnknownBatchCutoverFacts) PullPendingSessionNotices(context.Context, message.Service, string, func(sessionnotice.SessionNoticeRow) message.CreateMessageParams) ([]sessionnotice.PulledNotice, error) {
	return nil, nil
}

func (UnknownBatchCutoverFacts) HeldQuestions(context.Context, string) ([]sessionnotice.PendingNoticeDebt, error) {
	return nil, ErrBatchFactsUnavailable
}

func (UnknownBatchCutoverFacts) LiveHeldQuestions(context.Context, string) ([]sessionnotice.PendingNoticeDebt, error) {
	return []sessionnotice.PendingNoticeDebt{{Kind: session.NoticeKindChildQuestion}}, ErrBatchFactsUnavailable
}

// Node-backed BatchCutoverFacts: every answer comes from batch_nodes, the
// batch outbox and session_notices reads (plus the retained host probe).
// async_jobs is never read and terminal state is never mirrored back. Every
// failed or incomplete read answers conservatively: debt true, live true.
// NodeBatchCutoverFacts is constructed by the installer over one BatchStore,
// its live reader and the same writer conn the store wraps
// (NewBatchCutoverNodeFacts) and bound to a coordinator with
// BindCoordinatorBatchCutoverFacts.
type NodeBatchCutoverFacts struct {
	store  *session.BatchStore
	live   *session.BatchLiveReader
	writer *sql.DB
}

// NewBatchCutoverNodeFacts builds the flag-ON fact source over one batch
// store, its live reader and the store's writer conn (the same *sql.DB
// session.NewBatchStore wraps; R12-H wiring passes it as the third
// argument). A nil live reader degrades liveness answers to conservative
// "live" (never idle); a nil store fails every debt answer; a nil writer
// only degrades DebtToolCallIDs (the settle marker falls back to the
// provider-error wording).
func NewBatchCutoverNodeFacts(store *session.BatchStore, live *session.BatchLiveReader, writer *sql.DB) agentcall.BatchCutoverFacts {
	return NodeBatchCutoverFacts{store: store, live: live, writer: writer}
}

// Store returns the bound batch store (nil when unbound); the retained
// root scope-recovery and reaction-store shims read it after asserting the
// concrete node source.
func (n NodeBatchCutoverFacts) Store() *session.BatchStore { return n.store }

// Live returns the bound live reader (nil when degraded-conservative).
func (n NodeBatchCutoverFacts) Live() *session.BatchLiveReader { return n.live }

// on rebinds the raw reads to the database holding sessionID.
func (n NodeBatchCutoverFacts) on(ctx context.Context, sessionID string) (NodeBatchCutoverFacts, func(), error) {
	if n.store == nil || n.writer == nil {
		return n, func() {}, nil
	}
	writer, release, err := n.store.TreeWriter(ctx, sessionID)
	if writer != nil {
		n.writer = writer
	}
	return n, release, err
}

func (n NodeBatchCutoverFacts) DurableQuestionOutstanding(ctx context.Context, child string) (bool, error) {
	if n.writer == nil {
		return false, ErrBatchFactsUnavailable
	}
	n, release, err := n.on(ctx, child)
	if err != nil {
		return false, err
	}
	defer release()
	return resume.HasOutstandingQuestionForChild(ctx, n.writer, child)
}

func (n NodeBatchCutoverFacts) DurableQuestionOutstandingForOwner(ctx context.Context, owner string) (bool, error) {
	if n.writer == nil {
		return false, ErrBatchFactsUnavailable
	}
	n, release, err := n.on(ctx, owner)
	if err != nil {
		return false, err
	}
	defer release()
	return resume.HasOutstandingQuestionForOwner(ctx, n.writer, owner)
}

func (n NodeBatchCutoverFacts) SelectedDebtExists(ctx context.Context, owner string) (bool, error) {
	if n.store == nil {
		return true, ErrBatchFactsUnavailable
	}
	debt, err := n.store.BatchReactionDebtExists(ctx, owner)
	if err != nil {
		// Unknown debt must not read as "no debt".
		return true, err
	}
	return debt, nil
}

func (n NodeBatchCutoverFacts) CaptureVisibleDebt(ctx context.Context, owner string) (session.BatchDebtSnapshot, error) {
	if n.store == nil {
		return session.BatchDebtSnapshot{Owner: owner}, ErrBatchFactsUnavailable
	}
	snap, err := n.store.BatchReactionCaptureDebtSnapshot(ctx, owner)
	if err != nil {
		return session.BatchDebtSnapshot{Owner: owner}, err
	}
	return snap, nil
}

func (n NodeBatchCutoverFacts) PendingInclusiveDebt(ctx context.Context, owner string) (session.BatchPendingDebt, error) {
	if n.store == nil {
		return session.BatchPendingDebt{}, ErrBatchFactsUnavailable
	}
	rows, err := n.store.BatchReactionPendingInclusiveDebtRows(ctx, owner)
	if err != nil {
		return session.BatchPendingDebt{}, err
	}
	return rows, nil
}

func (n NodeBatchCutoverFacts) PendingInclusiveDebtSummary(ctx context.Context, owner string) (bool, []string, error) {
	if n.store == nil {
		return true, nil, ErrBatchFactsUnavailable
	}
	hasDebt, kinds, err := n.store.BatchReactionPendingInclusiveDebtSummary(ctx, owner)
	if err != nil {
		// Unknown debt stays pending (never "no debt").
		return true, nil, err
	}
	return hasDebt, kinds, nil
}

func (n NodeBatchCutoverFacts) ReactedFailedTexts(ctx context.Context, owner string) ([]session.BatchReactedFailedText, error) {
	if n.store == nil {
		return nil, nil
	}
	return n.store.BatchReactionListReactedFailedText(ctx, owner)
}

func (n NodeBatchCutoverFacts) liveResult(ctx context.Context, owner string) session.BatchLiveResult {
	if n.live == nil {
		// No reader: conservatively live.
		return session.BatchLiveResult{}
	}
	// The reader's TxStarter (set by the app install) routes this through
	// ONE read-only transaction on the writer: single snapshot, index-served.
	return n.live.BatchLiveForOwner(ctx, owner)
}

func (n NodeBatchCutoverFacts) LiveWorkSummary(ctx context.Context, owner string) (int, int, error) {
	res := n.liveResult(ctx, owner)
	if !res.Complete || res.Err != nil {
		// Incomplete read: conservatively live on both halves.
		return 1, 1, res.Err
	}
	return len(res.Own), len(res.Descendants), nil
}

func (n NodeBatchCutoverFacts) LiveScopeForOwners(ctx context.Context, owners []string) ([]agentcall.BatchLiveScopeEntry, error) {
	var firstErr error
	if n.live == nil {
		firstErr = ErrBatchFactsUnavailable
	}
	var results map[string]session.BatchLiveResult
	if n.live != nil {
		results = n.live.BatchLiveForSessions(ctx, owners)
	}
	out := make([]agentcall.BatchLiveScopeEntry, 0, len(owners))
	for _, o := range owners {
		entry := agentcall.BatchLiveScopeEntry{Owner: o, Live: true}
		if res, ok := results[o]; ok && res.Complete && res.Err == nil {
			entry.Live = liveScopeOpen(res)
		}
		out = append(out, entry)
	}
	return out, firstErr
}

// liveScopeOpen reports whether a COMPLETE live read holds work that can still
// run: a root on a provably dead host is settleable, never open work. Unknown
// hosts make the read incomplete, so they never reach this function.
func liveScopeOpen(res session.BatchLiveResult) bool {
	for _, n := range res.Tree {
		if n.HostStatus != sessionhosts.HostStatusDead {
			return true
		}
	}
	return false
}

func (n NodeBatchCutoverFacts) LiveDelegationChildOf(ctx context.Context, parent, child string) (bool, error) {
	res := n.liveResult(ctx, parent)
	if !res.Complete || res.Err != nil {
		// Unknown identity keeps the child delegated (drainPolicy fails closed).
		return true, res.Err
	}
	// Tree carries the parent's root facts; Descendants carries every node
	// naming a delegation child (child_session_id lives on child nodes,
	// never on roots). The live scan includes terminal children of live
	// roots, so only a LIVE-state delegation counts as running.
	for _, node := range res.Descendants {
		if node.ChildSessionID == child && BatchNodeStateLive(node.State) {
			return true, nil
		}
	}
	for _, node := range res.Tree {
		if node.ChildSessionID == child && BatchNodeStateLive(node.State) {
			return true, nil
		}
	}
	return false, nil
}

// DelegationChildEver reports a node under parent naming child, live or
// historical. The live read answers running delegations; the historical
// read (any batch node row of the parent naming child, terminal rows
// included) preserves the released-child identity after the delegation
// completes (rule 7). Root-incarnation views are NOT sufficient here: root
// rows carry no child_session_id, only their descendants do. An unreadable
// read fails closed as delegated (true).
func (n NodeBatchCutoverFacts) DelegationChildEver(ctx context.Context, parent, child string) (bool, error) {
	live, err := n.LiveDelegationChildOf(ctx, parent, child)
	if live || err != nil {
		return true, err
	}
	if n.writer == nil {
		return false, ErrBatchFactsUnavailable
	}
	n, release, err := n.on(ctx, parent)
	if err != nil {
		return true, err
	}
	defer release()
	var one int
	herr := n.writer.QueryRowContext(ctx,
		`SELECT 1 FROM batch_nodes WHERE owner_session_id = ?1 AND child_session_id = ?2 LIMIT 1`,
		parent, child).Scan(&one)
	if errors.Is(herr, sql.ErrNoRows) {
		return false, nil
	}
	if herr != nil {
		return true, herr
	}
	return true, nil
}

func (n NodeBatchCutoverFacts) LiveNodes(ctx context.Context, owner string) ([]session.BatchLiveNode, error) {
	res := n.liveResult(ctx, owner)
	if !res.Complete || res.Err != nil {
		// Conservative non-empty: the summary must not claim a quiet scope.
		return res.Tree, res.Err
	}
	return res.Tree, nil
}

// LiveDelegationNodes lists owner's live delegation descendants (the
// child-session facts carrying ChildSessionID, batch_read_live.go's
// Descendants) for the supervision summary's delegation half. The
// conservative rule mirrors LiveNodes: an incomplete or failed read returns
// what it saw plus the error.
func (n NodeBatchCutoverFacts) LiveDelegationNodes(ctx context.Context, owner string) ([]session.BatchLiveNode, error) {
	res := n.liveResult(ctx, owner)
	if !res.Complete || res.Err != nil {
		return res.Descendants, res.Err
	}
	return res.Descendants, nil
}

func (n NodeBatchCutoverFacts) AttemptRows(ctx context.Context, owner string, snap session.BatchDebtSnapshot, atK int) (agentcall.BatchAttemptRows, error) {
	if n.store == nil {
		return agentcall.BatchAttemptRows{}, ErrBatchFactsUnavailable
	}
	// The GIVEN acted-on set only: rows another settlement closed since the
	// snapshot was taken are never re-captured into this accounting.
	out := agentcall.BatchAttemptRows{AtK: session.BatchDebtSnapshot{Owner: owner}}
	for _, ref := range snap.Nodes {
		count, err := n.store.BatchReactionMaxWakeAttempts(ctx, owner, session.BatchDebtSnapshot{Owner: owner, Nodes: []session.BatchDebtNodeRef{ref}})
		if err != nil {
			return out, err
		}
		if count == 0 {
			continue
		}
		out.Open++
		out.Max = max(out.Max, count)
		if count >= atK {
			out.AtK.Nodes = append(out.AtK.Nodes, ref)
		}
	}
	for _, ref := range snap.Notices {
		count, err := n.store.BatchReactionMaxWakeAttempts(ctx, owner, session.BatchDebtSnapshot{Owner: owner, Notices: []sessionnotice.DebtNoticeRef{ref}})
		if err != nil {
			return out, err
		}
		if count == 0 {
			continue
		}
		out.Open++
		out.Max = max(out.Max, count)
		if count >= atK {
			out.AtK.Notices = append(out.AtK.Notices, ref)
		}
	}
	return out, nil
}

func (n NodeBatchCutoverFacts) IncrementWakeAttempts(ctx context.Context, owner string, snap session.BatchDebtSnapshot) error {
	if n.store == nil {
		return ErrBatchFactsUnavailable
	}
	if snap.Empty() {
		return nil
	}
	return n.store.BatchReactionIncrementWakeAttempts(ctx, owner, snap)
}

func (n NodeBatchCutoverFacts) SettleReactedFailedWithMarker(ctx context.Context, owner string, snap session.BatchDebtSnapshot, text string) (int64, error) {
	if n.store == nil {
		return 0, ErrBatchFactsUnavailable
	}
	if snap.Empty() {
		return 0, nil
	}
	return n.store.BatchReactionSettleReactedFailedWithMarker(ctx, owner, snap, text)
}

// DebtToolCallIDs resolves each snapshot ref's root-row tool_call_id for the
// settle marker (deduped per RootID, NULLs skipped). A nil writer or a
// failed read returns nil: the marker falls back to the provider-error
// wording.
func (n NodeBatchCutoverFacts) DebtToolCallIDs(ctx context.Context, snap session.BatchDebtSnapshot) []string {
	if n.writer == nil {
		return nil
	}
	n, release, err := n.on(ctx, snap.Owner)
	if err != nil {
		return nil
	}
	defer release()
	seen := make(map[string]bool, len(snap.Nodes))
	var ids []string
	for _, ref := range snap.Nodes {
		if seen[ref.RootID] {
			continue
		}
		seen[ref.RootID] = true
		var call sql.NullString
		if err := n.writer.QueryRowContext(ctx,
			`SELECT tool_call_id FROM batch_nodes WHERE root_id = ?1 AND node_id = root_id`,
			ref.RootID).Scan(&call); err != nil {
			return nil
		}
		if call.Valid && call.String != "" {
			ids = append(ids, call.String)
		}
	}
	return ids
}

func (n NodeBatchCutoverFacts) HeldQuestions(ctx context.Context, owner string) ([]sessionnotice.PendingNoticeDebt, error) {
	if n.store == nil {
		return []sessionnotice.PendingNoticeDebt{{Kind: session.NoticeKindChildQuestion}}, ErrBatchFactsUnavailable
	}
	rows, err := n.store.BatchReactionPendingInclusiveDebtRows(ctx, owner)
	if err != nil {
		// Unknown debt: a held question may exist (conservative for sleep
		// breakers), surfaced through the error.
		return []sessionnotice.PendingNoticeDebt{{Kind: session.NoticeKindChildQuestion}}, err
	}
	var out []sessionnotice.PendingNoticeDebt
	for _, notice := range rows.Notices {
		if notice.Kind == session.NoticeKindChildQuestion {
			out = append(out, notice)
		}
	}
	return out, nil
}

// LiveHeldQuestions lists pending-or-delivered unreacted child_question
// notices whose
// marker names a LIVE batch node incarnation of owner: the notice text must
// carry the production marker header, and the named batch_nodes row must
// exist for this owner with a live state and the marker's exact token
// (incarnation fence). Notices without a parseable marker are NOT counted.
func (n NodeBatchCutoverFacts) LiveHeldQuestions(ctx context.Context, owner string) ([]sessionnotice.PendingNoticeDebt, error) {
	if n.writer == nil {
		return []sessionnotice.PendingNoticeDebt{{Kind: session.NoticeKindChildQuestion}}, ErrBatchFactsUnavailable
	}
	n, release, err := n.on(ctx, owner)
	if err != nil {
		return []sessionnotice.PendingNoticeDebt{{Kind: session.NoticeKindChildQuestion}}, err
	}
	defer release()
	rows, err := n.writer.QueryContext(ctx,
		// The retained-debt predicate (BatchOutboxDebtNotices, batch_outbox.sql):
		// pending OR already-delivered rows still hold the session while
		// unreacted and wake=1.
		`SELECT id, text FROM session_notices WHERE owner = ?1 AND kind = ?2 AND delivery IN ('pending','done') AND wake = 1 AND reacted = 0 ORDER BY id`,
		owner, session.NoticeKindChildQuestion)
	if err != nil {
		return []sessionnotice.PendingNoticeDebt{{Kind: session.NoticeKindChildQuestion}}, err
	}
	defer rows.Close()
	type heldRow struct {
		id   int64
		text string
	}
	var pending []heldRow
	for rows.Next() {
		var r heldRow
		if err := rows.Scan(&r.id, &r.text); err != nil {
			return []sessionnotice.PendingNoticeDebt{{Kind: session.NoticeKindChildQuestion}}, err
		}
		pending = append(pending, r)
	}
	if err := rows.Err(); err != nil {
		return []sessionnotice.PendingNoticeDebt{{Kind: session.NoticeKindChildQuestion}}, err
	}
	var out []sessionnotice.PendingNoticeDebt
	for _, r := range pending {
		node, token, ok := ParseBatchQuestionMarker(r.text)
		if !ok {
			continue
		}
		var rowToken int64
		var state string
		err := n.writer.QueryRowContext(ctx,
			`SELECT token, state FROM batch_nodes WHERE node_id = ?1 AND owner_session_id = ?2`,
			node, owner).Scan(&rowToken, &state)
		if err != nil || !BatchNodeStateLive(state) || rowToken != token {
			continue
		}
		out = append(out, sessionnotice.PendingNoticeDebt{ID: r.id, Kind: session.NoticeKindChildQuestion, NodeID: node, ChildSessionID: BatchQuestionMarkerChild(r.text)})
	}
	return out, nil
}

// ActionableHeldQuestions lists the owner's held questions that still await
// an ACCEPTED answer, independent of `reacted` (the owner's reaction flow
// marks every notice reacted without answering the child). The sink lookup
// and the await refusal share this fence. A nil writer is conservative:
// one unknown route plus ErrBatchFactsUnavailable, mirroring
// LiveHeldQuestions.
func (n NodeBatchCutoverFacts) ActionableHeldQuestions(ctx context.Context, owner string) ([]BatchHeldQuestionRoute, error) {
	n, release, err := n.on(ctx, owner)
	if err != nil {
		return nil, err
	}
	defer release()
	return ActionableHeldQuestionRoutes(ctx, n.writer, owner, HeldQuestionRouteDeps{
		ParseMarker:      ParseBatchQuestionMarker,
		MarkerChild:      BatchQuestionMarkerChild,
		NodeStateLive:    BatchNodeStateLive,
		FactsUnavailable: ErrBatchFactsUnavailable,
	})
}

func (n NodeBatchCutoverFacts) PullBatchNotices(ctx context.Context, messages message.Service, owner string) ([]sessionnotice.PulledNotice, error) {
	if n.store == nil {
		return nil, ErrBatchFactsUnavailable
	}
	pulled, err := n.store.BatchPullNotices(ctx, messages, owner, drainctl.BuildBatchNoticeMessageParams)
	if err != nil {
		return nil, err
	}
	out := make([]sessionnotice.PulledNotice, 0, len(pulled))
	for _, p := range pulled {
		// Batch nodes carry no async claim identity: the claim stays "".
		out = append(out, sessionnotice.PulledNotice{Message: p.Message, Wake: p.Wake})
	}
	return out, nil
}

// PullPendingSessionNotices delivers EVERY pending session notice (markers
// included, wake=0 rows like the wake_failed and reaction-chain markers),
// without the legacy async_jobs void validation. A supervision check-in
// voids only when the owner's batch live scope is closed (conservative: an
// unreadable liveness read keeps the check-in); wake_only and
// child_question rows (job_tool_call_id NULL in batch mode) deliver. Tx
// shape mirrors AsyncJobStore.pullOneSessionNotice. The live-scope read runs
// only when a pending supervision row is present; a pull with nothing
// pending never reads batch_nodes.
func (n NodeBatchCutoverFacts) PullPendingSessionNotices(ctx context.Context, messages message.Service, owner string, build func(sessionnotice.SessionNoticeRow) message.CreateMessageParams) ([]sessionnotice.PulledNotice, error) {
	if n.writer == nil {
		return nil, ErrBatchFactsUnavailable
	}
	// Pending rows first (idx_session_notices_owner_pending), the live-scope
	// read second and ONLY when a supervision row needs it: openScope is
	// consumed exclusively by the supervision void in pullOneSessionNotice,
	// so a pull with no pending supervision rows must not read batch_nodes
	// at all (the D11 profile: the unconditional read scanned batch_nodes on
	// every step-boundary pull as the table grew). The live-scope read runs
	// inside ONE read-only transaction on the reader's TxStarter
	// (BatchLiveForSessions' own dispatch); a reader built without a
	// TxStarter falls back to the single-statement join.
	shared := n.writer
	n, release, err := n.on(ctx, owner)
	if err != nil {
		return nil, err
	}
	defer release()
	if n.writer != shared {
		messages = message.OnHandles(messages, n.writer, n.writer)
	}
	rows, err := n.writer.QueryContext(ctx,
		`SELECT id, kind, text, wake FROM session_notices WHERE owner = ?1 AND delivery = 'pending' ORDER BY id`,
		owner)
	if err != nil {
		return nil, err
	}
	type pendingRow struct {
		id       int64
		wake     int64
		kindText sessionnotice.SessionNoticeRow
	}
	var pending []pendingRow
	defer rows.Close()
	for rows.Next() {
		var r pendingRow
		if err := rows.Scan(&r.id, &r.kindText.Kind, &r.kindText.Text, &r.wake); err != nil {
			return nil, err
		}
		r.kindText.ID = r.id
		pending = append(pending, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// The deferred Close's error is intentionally not surfaced: scan/Err
	// errors above already return (the logDebtRows pattern).
	// Lazy live-scope read: only a pending supervision row consumes
	// openScope (the check-in void in pullOneSessionNotice).
	openScope := false
	for _, r := range pending {
		if r.kindText.Kind == session.NoticeKindSupervision {
			live, descendants, lerr := n.LiveWorkSummary(ctx, owner)
			openScope = lerr != nil || live > 0 || descendants > 0
			break
		}
	}
	var out []sessionnotice.PulledNotice
	for _, r := range pending {
		msg, pulled, err := n.pullOneSessionNotice(ctx, messages, owner, r.id, r.kindText, build, openScope)
		if err != nil {
			// The row stays pending and is retried on the next pull.
			continue
		}
		if pulled {
			out = append(out, sessionnotice.PulledNotice{Message: msg, Wake: r.wake == 1})
		}
	}
	return out, nil
}

// pullOneSessionNotice is one row's CAS/void/deliver transaction.
func (n NodeBatchCutoverFacts) pullOneSessionNotice(ctx context.Context, messages message.Service, owner string, id int64, row sessionnotice.SessionNoticeRow, build func(sessionnotice.SessionNoticeRow) message.CreateMessageParams, openScope bool) (message.Message, bool, error) {
	tx, err := n.writer.BeginTx(ctx, nil)
	if err != nil {
		return message.Message{}, false, err
	}
	defer func() { _ = tx.Rollback() }()
	now := time.Now().Unix()
	res, err := tx.ExecContext(ctx,
		`UPDATE session_notices SET delivery = 'done', updated_at = ? WHERE id = ? AND delivery = 'pending'`,
		now, id)
	if err != nil {
		return message.Message{}, false, err
	}
	if affected, aerr := res.RowsAffected(); aerr != nil || affected == 0 {
		// Another leader won this row.
		return message.Message{}, false, aerr
	}
	if row.Kind == session.NoticeKindSupervision && !openScope {
		if _, err := tx.ExecContext(ctx,
			`UPDATE session_notices SET delivery = 'void', updated_at = ? WHERE id = ?`,
			now, id); err != nil {
			return message.Message{}, false, err
		}
		if err := tx.Commit(); err != nil {
			return message.Message{}, false, err
		}
		return message.Message{}, false, nil
	}
	msg, err := messages.CreateTx(ctx, tx, owner, build(row))
	if err != nil {
		return message.Message{}, false, err
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE session_notices SET notice_message_id = ?, updated_at = ? WHERE id = ?`,
		sql.NullString{String: msg.ID, Valid: true}, now, id); err != nil {
		return message.Message{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return message.Message{}, false, err
	}
	// Publish AFTER commit, exactly like message.Service's own path.
	messages.PublishCreated(msg)
	return msg, true, nil
}
