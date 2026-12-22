package sessionbatch

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	sessionnotice "github.com/PHPCraftdream/rush/internal/session/state/sessionnotice"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// batchOutboxPendingVoidAwareRow is the only identity the pull loop needs.
type batchOutboxPendingVoidAwareRow struct{ RootID, NodeID string }

// batchOutboxPendingVoidAware mirrors the canonical BatchOutboxPending
// predicate (notice_selected=1, delivery='pending', root announced=1, same
// ORDER BY) plus the R12-F root-void exclusion (r.delivery != 'void'): a
// root durably retired by a rerun must never surface its selected notices.
// Expressed Go-side because this fork has no pinned sqlc regeneration path;
// fold back into internal/db/sql/batch_outbox.sql when regeneration is
// available.
func batchOutboxPendingVoidAware(ctx context.Context, dbtx db.DBTX, owner string) ([]batchOutboxPendingVoidAwareRow, error) {
	rows, err := dbtx.QueryContext(ctx, `SELECT n.root_id, n.node_id FROM batch_nodes n JOIN batch_nodes r ON r.node_id = n.root_id
WHERE n.owner_session_id = ? AND n.notice_selected = 1
  AND n.delivery = 'pending' AND r.announced = 1 AND r.delivery != 'void'
ORDER BY r.created_at, n.root_id, n.notice_sequence, n.notice_ordinal, n.node_id`, owner)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []batchOutboxPendingVoidAwareRow
	for rows.Next() {
		var row batchOutboxPendingVoidAwareRow
		if err := rows.Scan(&row.RootID, &row.NodeID); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// batchOutboxPullVoidAware is the canonical BatchOutboxPull CAS (root gate,
// oldest-outstanding-order guard) plus the R12-F root-void exclusion: the
// extra NOT EXISTS refuses to deliver a notice whose root was durably
// retired by a rerun (delivery='void'). Expressed Go-side because this fork
// has no pinned sqlc regeneration path; fold back into
// internal/db/sql/batch_outbox.sql when regeneration is available.
const batchOutboxPullVoidAware = `UPDATE batch_nodes SET delivery = 'done', updated_at = ?
WHERE batch_nodes.owner_session_id = ? AND batch_nodes.root_id = ? AND batch_nodes.node_id = ?
  AND batch_nodes.notice_selected = 1 AND batch_nodes.delivery = 'pending'
  AND EXISTS (SELECT 1 FROM batch_nodes r WHERE r.node_id = batch_nodes.root_id AND r.announced = 1)
  AND NOT EXISTS (SELECT 1 FROM batch_nodes r WHERE r.node_id = batch_nodes.root_id AND r.owner_session_id = batch_nodes.owner_session_id AND r.delivery = 'void')
  AND NOT EXISTS (SELECT 1 FROM batch_nodes earlier
    WHERE earlier.root_id = batch_nodes.root_id AND earlier.notice_selected = 1 AND earlier.delivery = 'pending'
      AND (earlier.notice_sequence < batch_nodes.notice_sequence
        OR (earlier.notice_sequence = batch_nodes.notice_sequence AND earlier.notice_ordinal < batch_nodes.notice_ordinal)
        OR (earlier.notice_sequence = batch_nodes.notice_sequence AND earlier.notice_ordinal = batch_nodes.notice_ordinal AND earlier.node_id < batch_nodes.node_id)))
RETURNING *`

// scanBatchNodeRow scans RETURNING * in table column order (the generated
// BatchOutboxPull scan order), so it must be kept in sync with the
// batch_nodes schema until the query folds back into the .sql file.
func scanBatchNodeRow(row *sql.Row) (db.BatchNode, error) {
	var i db.BatchNode
	err := row.Scan(
		&i.NodeID,
		&i.RootID,
		&i.OwnerSessionID,
		&i.HostID,
		&i.ParentID,
		&i.Ordinal,
		&i.Kind,
		&i.ToolCallID,
		&i.InputHash,
		&i.Announced,
		&i.AnnounceMessageID,
		&i.OriginCli,
		&i.Mode,
		&i.OnFail,
		&i.Notify,
		&i.MaxParallel,
		&i.TaskKind,
		&i.TaskGroup,
		&i.TaskPayload,
		&i.TimeoutNs,
		&i.ChildSessionID,
		&i.State,
		&i.Cause,
		&i.Token,
		&i.Attempts,
		&i.ControlState,
		&i.ControlError,
		&i.ControlPending,
		&i.OutcomeState,
		&i.OutcomeCode,
		&i.OutcomeSummary,
		&i.ResponseEnvelopeRef,
		&i.RootSequence,
		&i.ProjectionSequence,
		&i.NoticeSelected,
		&i.NoticeKind,
		&i.NoticeState,
		&i.NoticeCause,
		&i.NoticeSequence,
		&i.NoticeOrdinal,
		&i.NoticePending,
		&i.NoticeActive,
		&i.NoticeCompleted,
		&i.NoticeFailed,
		&i.NoticeCancelled,
		&i.NoticeTimedOut,
		&i.NoticeInterrupted,
		&i.NoticeSkipped,
		&i.Delivery,
		&i.NoticeMessageID,
		&i.Wake,
		&i.Reacted,
		&i.WakeAttempts,
		&i.ReactedFailed,
		&i.CreatedAt,
		&i.UpdatedAt,
		&i.RunnerID,
		&i.ResponseEnvelope,
	)
	return i, err
}

// BatchNoticeRow is a selected notice, not an inferred terminal notification.
// RootID and NodeID identify the incarnation; ToolCallID belongs to the root.
type BatchNoticeRow struct {
	RootID, NodeID, ToolCallID                                                    string
	ChildSessionID                                                                string
	Kind, State, Cause, OutcomeCode, OutcomeSummary, ResponseEnvelopeRef          string
	Sequence, Ordinal                                                             int64
	Pending, Active, Completed, Failed, Cancelled, TimedOut, Interrupted, Skipped int64
	OriginCLI, Tolerated                                                          bool
}

// BatchPulledNotice names the exact durable delivery consumed by a pull.
type BatchPulledNotice struct {
	Message        message.Message
	Wake           bool
	RootID, NodeID string
}

func batchNoticeRow(n, root db.BatchNode) BatchNoticeRow {
	return BatchNoticeRow{
		RootID: n.RootID, NodeID: n.NodeID, ToolCallID: root.ToolCallID.String,
		ChildSessionID: n.ChildSessionID.String,
		Kind:           n.NoticeKind.String, State: n.NoticeState.String, Cause: n.NoticeCause.String,
		OutcomeCode: n.OutcomeCode, OutcomeSummary: n.OutcomeSummary, ResponseEnvelopeRef: n.ResponseEnvelopeRef.String,
		Sequence: n.NoticeSequence.Int64, Ordinal: n.NoticeOrdinal.Int64,
		Pending: n.NoticePending, Active: n.NoticeActive, Completed: n.NoticeCompleted, Failed: n.NoticeFailed,
		Cancelled: n.NoticeCancelled, TimedOut: n.NoticeTimedOut, Interrupted: n.NoticeInterrupted, Skipped: n.NoticeSkipped,
		OriginCLI: root.OriginCli != 0, Tolerated: jobbatch.Tolerated(n.NoticeState.String, n.OutcomeState),
	}
}

// BatchPullNotices consumes selected notices in root sequence/ordinal order.
// A failed row remains pending, blocks later notices of that root, and does
// not fail the caller's turn. The CAS rechecks announcement and ordering.
func (s *BatchStore) BatchPullNotices(ctx context.Context, messages message.Service, owner string, build func(BatchNoticeRow) message.CreateMessageParams) ([]BatchPulledNotice, error) {
	// Go-side predicate: BatchOutboxPending + the root-void exclusion (see
	// batchOutboxPendingVoidAware; fold back into batch_outbox.sql when sqlc
	// regeneration is available).
	rows, err := batchOutboxPendingVoidAware(ctx, s.writer, owner)
	if err != nil {
		return nil, err
	}
	var out []BatchPulledNotice
	for _, row := range rows {
		pulled, ok, err := s.batchPullOneNotice(ctx, messages, owner, row.RootID, row.NodeID, build)
		if err != nil {
			if errors.Is(err, session.ErrAgentFinalizationChanged) {
				return nil, err
			}
			slog.Warn("Batch notice pull failed; row stays pending", "owner", owner, "node", row.NodeID, "err", err)
			continue
		}
		if ok {
			out = append(out, pulled)
		}
	}
	return out, nil
}

func (s *BatchStore) batchPullOneNotice(ctx context.Context, messages message.Service, owner, root, node string, build func(BatchNoticeRow) message.CreateMessageParams) (pulled BatchPulledNotice, ok bool, retErr error) {
	scoped := session.FinalizationScoped(ctx)
	var admission *session.BatchFinalizationAdmission
	if scoped {
		// Only a row still pending is a productive delivery; anything else is
		// the legacy no-op and must not mint a finalization revision.
		pending, err := batchOutboxPendingVoidAware(ctx, s.writer, owner)
		if err != nil {
			return BatchPulledNotice{}, false, err
		}
		candidate := false
		for _, row := range pending {
			if row.RootID == root && row.NodeID == node {
				candidate = true
				break
			}
		}
		if !candidate {
			return BatchPulledNotice{}, false, nil
		}
		var release func() error
		release, admission, err = session.AdmitFinalizationMutation(ctx, s.writer, owner)
		if release != nil {
			defer func() { retErr = session.BatchCommitReleaseError(retErr, release()) }()
		}
		if err != nil {
			return BatchPulledNotice{}, false, err
		}
	}
	// See batch_delivery_store.go: prepare before the tx holds the pool's only
	// connection.
	if err := db.PdaBatchEnsure(ctx, s.writer); err != nil {
		return BatchPulledNotice{}, false, err
	}
	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return BatchPulledNotice{}, false, err
	}
	defer tx.Rollback()
	if err := session.ValidateBatchFinalizationTx(ctx, tx, []string{owner}, admission); err != nil {
		return BatchPulledNotice{}, false, err
	}
	q := db.PdaBatchTxQueries(ctx, s.writer, tx)
	// Go-side CAS: BatchOutboxPull + the root-void NOT EXISTS (see
	// batchOutboxPullVoidAware; fold back into batch_outbox.sql when sqlc
	// regeneration is available). Same statement, same RETURNING * scan.
	n, err := scanBatchNodeRow(q.PdbBatchRawQueryRow(ctx, batchOutboxPullVoidAware, time.Now().Unix(), owner, root, node))
	if errors.Is(err, sql.ErrNoRows) {
		return BatchPulledNotice{}, false, nil
	}
	if err != nil {
		return BatchPulledNotice{}, false, err
	}
	r, err := q.GetBatchRoot(ctx, db.GetBatchRootParams{OwnerSessionID: owner, RootID: root})
	if err != nil {
		return BatchPulledNotice{}, false, err
	}
	// N (package N): the selected notice's content must be the job's real
	// result. Structural settlement (internal/jobbatch/tree_apply.go) does
	// not copy a task outcome into the structural root, so an ordinary
	// one-task root settles with an empty summary while its sole task
	// child carries the output; the sync path projects root -> sole child
	// the same way (batch_adapters.go BatchDeliveryOneItemCompletion).
	// Multi-task roots, nested structural children, and non-root selected
	// notices are never borrowed from: they keep the row's own summary.
	// A root-selected notice also projects one unambiguous bound child ID
	// from its direct children; multiple distinct bindings are omitted.
	projected, err := batchProjectSelectedNoticeSummary(ctx, q, owner, n)
	if err != nil {
		return BatchPulledNotice{}, false, err
	}
	n.OutcomeSummary = projected
	if n.NodeID == n.RootID {
		childID, err := batchProjectSelectedNoticeChildID(ctx, q, owner, n)
		if err != nil {
			return BatchPulledNotice{}, false, err
		}
		n.ChildSessionID = sql.NullString{String: childID, Valid: childID != ""}
	}
	msg, err := pdcCreateTx(ctx, q, tx, messages, owner, build(batchNoticeRow(n, r)))
	if err != nil {
		return BatchPulledNotice{}, false, err
	}
	if err = session.BatchRequireRow(q.BatchOutboxNameMessage(ctx, db.BatchOutboxNameMessageParams{Owner: owner, RootID: root, NodeID: node, MessageID: sql.NullString{String: msg.ID, Valid: true}, UpdatedAt: time.Now().Unix()})); err != nil {
		return BatchPulledNotice{}, false, err
	}
	if err = session.ValidateBatchFinalizationTx(ctx, tx, []string{owner}, admission); err != nil {
		return BatchPulledNotice{}, false, err
	}
	if err = tx.Commit(); err != nil {
		return BatchPulledNotice{}, false, err
	}
	messages.PublishCreated(msg)
	return BatchPulledNotice{Message: msg, Wake: n.Wake != 0, RootID: root, NodeID: node}, true, nil
}

// batchProjectSelectedNoticeSummary resolves the summary a selected notice
// carries. A non-root selected notice (a NotifyEach task) and any root that
// already carries its own summary pass through unchanged. An ordinary
// ONE-TASK root with an empty summary resolves from its sole direct task
// child: the state/cause on the row stay authoritative (a stopped or failed
// root is never reclassified by the child), only the content is projected.
// The read happens inside the caller's pull transaction, after the delivery
// CAS, so a read error rolls the whole delivery back and the row stays
// pending. Everything comes from durable rows; no process-local cache.
// Only the textual summary is projected: the model-visible async completion
// formatter is text-only (agent_notice_pull.go drainctl.BuildBatchNoticeMessageParams
// -> coordinator_background.go FormatAsyncCompletion), and today's
// detached/escaped paths carry text-only results, so a media-only detached
// result is not reachable.
func batchProjectSelectedNoticeSummary(ctx context.Context, q *db.Queries, owner string, n db.BatchNode) (string, error) {
	if n.NodeID != n.RootID || n.OutcomeSummary != "" {
		return n.OutcomeSummary, nil
	}
	children, err := batchDirectChildOutcomes(ctx, q, owner, n.RootID, n.NodeID)
	if err != nil {
		return "", err
	}
	// More than one child, or a structural (non-task) child: the root's
	// own outcome is the only honest aggregate; never borrow one
	// arbitrary task's result for a multi-task batch.
	if len(children) != 1 || children[0].Kind != "task" {
		return n.OutcomeSummary, nil
	}
	return children[0].Summary, nil
}

// batchProjectSelectedNoticeChildID selects a child binding only when all
// non-empty direct-child bindings identify the same child.
func batchProjectSelectedNoticeChildID(ctx context.Context, q *db.Queries, owner string, n db.BatchNode) (string, error) {
	children, err := batchDirectChildOutcomes(ctx, q, owner, n.RootID, n.NodeID)
	if err != nil {
		return "", err
	}
	childID := ""
	for _, child := range children {
		if !child.ChildSessionID.Valid || child.ChildSessionID.String == "" {
			continue
		}
		if childID != "" && childID != child.ChildSessionID.String {
			return "", nil
		}
		childID = child.ChildSessionID.String
	}
	return childID, nil
}

// batchChildOutcome is one direct child's kind, outcome summary and binding.
type batchChildOutcome struct {
	Kind, Summary  string
	ChildSessionID sql.NullString
}

// pdcBatchDirectChildOutcomesSQL is the direct-child outcome read executed
// inside the pull transaction; package-level for the PD11C registration and
// the equivalence test.
const pdcBatchDirectChildOutcomesSQL = `SELECT kind, outcome_summary, child_session_id FROM batch_nodes
WHERE owner_session_id = ? AND root_id = ? AND parent_id = ?`

// batchDirectChildOutcomes reads every direct child of one node in a single
// pass. The writer pool has exactly one connection
// (internal/db/connect.go SetMaxOpenConns(1)), so the rows MUST be fully
// read and closed before the caller runs its next statement; the deferred
// Close inside this helper guarantees that.
func batchDirectChildOutcomes(ctx context.Context, q *db.Queries, owner, root, node string) ([]batchChildOutcome, error) {
	rows, err := q.PdbBatchRawQuery(ctx, pdcBatchDirectChildOutcomesSQL, owner, root, node)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []batchChildOutcome
	for rows.Next() {
		var c batchChildOutcome
		if err := rows.Scan(&c.Kind, &c.Summary, &c.ChildSessionID); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

/*
Batch outbox consumer mapping (R8, inert; no production caller wiring).

Only accepted Engine selections create completion debt. Root announcement
covers internal nodes. Pull rechecks the gate and earlier pending sequence /
ordinal entries inside its CAS, not only while listing. Ordering is per root:
sequences belong to its owning Runner; unrelated Runner sequences are not a
global clock. A failed earlier insert keeps later notices of that root blocked.
History insertion, delivery identity and ack/inline election commit together;
publication follows commit. No method settles execution or accepts stop intent.
Inline is eligible only before ack, for one selected terminal one-task root.
The caller supplies its elected completion envelope, never a control answer.

Full function inventory from the three legacy files follows. Names on the
left are legacy functions, not wrappers used by this implementation.

notice_pull.go:
  PullJobNotices -> BatchPullNotices.
  pullOneJobNotice -> batchPullOneNotice (root/node identity and ordered CAS).
  PullSessionNotices -> retained unchanged (SessionNoticeStore carries it
    since H4); binding delivery deferred to cutover.
  pullOneSessionNotice -> retained unchanged; not duplicated in this package.
  sessionNoticeVoidCondition -> retained unchanged (SessionNoticeStore's
    injected batch facts replace the async_jobs reads at H4). No Batch lookup
    is hidden
    behind job_tool_call_id. Child-question binding delivery is later-cutover
    work; no node question metadata or binding schema is invented here.
  InsertSessionNotice -> retained unchanged (existing notice infrastructure).
  AnnounceStarted -> BatchAnnounceStarted (root-incarnation ack election).
  AnnounceJobKillResult -> dropped: stop intent is not completion delivery.
  AnnounceInlineResult -> BatchAnnounceInlineResult (one-task root election;
    losing consumers do not insert extra history, unlike legacy fallback).
  ListSessionNotices -> retained unchanged (existing notice reader).
  RependJobKillRowWithoutNotice -> dropped: no premature stop settlement or
    historyless done interval exists in the new consumer transactions.

async_job_reaction.go:
  ReactionDebtExists -> BatchReactionDebtExists.
  VisibleReactionDebtExists -> BatchReactionVisibleDebtExists.
  HasRunningDelegationFor -> deferred to R10 node/live-root readers: Pending,
    Starting and Cancelling are not replaced with a running-only predicate.
  MarkReactedWithMessageUpdate -> BatchReactionMarkReactedWithMessageUpdate.
    Caller eligibility remains real content, including an awaiting question;
    error/cancel/empty and compaction finishes do not count. Both selected
    completion rows and retained session_notices react without job lookup.
  DebtSnapshot.Empty -> BatchDebtSnapshot.Empty.
  CaptureDebtSnapshot -> BatchReactionCaptureDebtSnapshot / batchDebtSnapshot.
  PendingInclusiveDebtSummary -> BatchReactionPendingInclusiveDebtSummary.
  IncrementWakeAttempts -> BatchReactionIncrementWakeAttempts.
  MaxWakeAttempts -> BatchReactionMaxWakeAttempts.
  snapshotRowStillDebt -> SQL BatchOutboxAccountNode / AccountNotice plus
    identity-set intersection in BatchReactionMaxWakeAttempts: owner, root,
    node and delivered message are fenced, not a reused tool-call string.
  SettleReactedFailed -> BatchReactionSettleReactedFailed.
  settleSnapshotRows -> batchReactionAccountSnapshot / batchReactionAccount.
  SettleReactedFailedWithMarker -> BatchReactionSettleReactedFailedWithMarker.
  ListReactedFailedText -> BatchReactionListReactedFailedText.
  SetWakeZeroForOwners -> BatchReactionSetWakeZeroForOwners.
  ListRunningForOwners -> deferred to R10 nonterminal root/node readers.
  HostNotDead -> retained host infrastructure; no Batch writer host registration
    or liveness authority is added to consumer transactions.
  hostNotDeadFor -> retained host infrastructure, same reason.
  ReactionDebtOwners -> BatchReactionDebtOwners.

notice_row_ids.go:
  InsertSessionNoticeReturningID -> retained unchanged; AUTOINCREMENT notice
    IDs still identify retained question/wake/marker infrastructure.
  PendingInclusiveDebtRows -> BatchReactionPendingInclusiveDebtRows. Selected
    root/node refs replace archived claim strings; notice IDs/kinds remain.

New multistep consumer operations use one transaction across all participating
rows. Failed ack leaves the controllable reserved identity untouched and cannot
repeat execution. Envelope persistence and Engine-to-projection wiring belong
to other owners; snapshots expose the existing response-envelope reference.
Recovery, retention, rerun/reset, host probes, await, bound-notice delivery and
production activation are later packages. At the H4 cutover the legacy
async_jobs store and its callers were deleted; the batch stores are the sole
execution authority. No migration is required for R8.
*/

// W1 bounded recovery core. Public signatures consumed by W2 (production
// wiring in internal/app and internal/agent). W2 must call exactly these;
// do not re-enumerate recovery roots elsewhere.
//
//	type BatchRecoveryLimits struct{ MaxRoots, PageSize int }
//	type BatchRecoveryCursor string
//	const BatchRecoveryCursorStart BatchRecoveryCursor = ""
//	func (s *BatchStore) BatchRecoverRoot(ctx context.Context, rootID string, probe BatchHostProbe) (BatchRecoveryOutcome, error)
//	func (s *BatchStore) BatchRecoverPass(ctx context.Context, probe BatchHostProbe, limits BatchRecoveryLimits, cursor BatchRecoveryCursor) (BatchRecoveryOutcome, BatchRecoveryCursor, bool, error)
//	func (s *BatchStore) RecoverHostsOnce(ctx context.Context, probe BatchHostProbe, hosts []string, maxRoots int) (BatchRecoveryOutcome, bool, error)
//
// Semantics shared with BatchRecoverDeadHost: only (sessionhosts.HostStatusDead, nil probe
// error) permits recovery; Unknown/Alive/own host write nothing; each root
// commits separately through the per-root writer-election transaction.
// BatchRecoverPass returns done=true only when the whole candidate set has
// been scanned (cursor resets to BatchRecoveryCursorStart); done=false means
// the pass stopped early (budget or context) and cursor is resumable. The
// cursor is a keyset on root_id, so repeated passes rotate through the
// candidate set instead of rescanning from the beginning. RecoverHostsOnce
// returns more=true when its single root budget was exhausted before every
// dead host's roots were attempted; it never leaves a partially recovered
// root behind.

const (
	defaultBatchRecoveryMaxRoots = 64
	defaultBatchRecoveryPageSize = 64
)

// BatchRecoveryCursor is an opaque keyset cursor over candidate root ids.
type BatchRecoveryCursor string

// BatchRecoveryCursorStart begins a fresh pass from the first candidate.
const BatchRecoveryCursorStart BatchRecoveryCursor = ""

// BatchRecoveryLimits bounds one pass. Non-positive values fall back to the
// package defaults (64 roots, 64 rows per page).
type BatchRecoveryLimits struct {
	MaxRoots int
	PageSize int
}

type batchHostVerdict struct {
	status sessionhosts.HostLockStatus
	err    error
}

// batchRecoveryCandidateSQL mirrors the canonical BatchRecoveryRoots
// predicate (internal/db/sql/batch_recovery.sql) with its intentional CLI-root
// exclusion: CLI roots remain history until ordinary retention, while pending
// descendants and controls still select them for recovery. ADOPT-D: the
// active-adoption (claimed/imported) exclusion is mirrored too; the
// in-transaction BatchRecoveryAdoptionFence stays the atomic authority.
const batchRecoveryCandidateSQL = `SELECT r.root_id, r.owner_session_id, r.host_id FROM batch_nodes r
WHERE r.node_id = r.root_id
  AND NOT EXISTS (SELECT 1 FROM batch_adoptions a WHERE a.root_id = r.root_id
    AND a.state IN ('claimed', 'imported') AND a.claim_host_id <> r.host_id)
  AND ((r.announced = 0 AND r.origin_cli = 0) OR EXISTS (
    SELECT 1 FROM batch_nodes n WHERE n.root_id = r.root_id
      AND n.state IN ('pending', 'starting', 'running', 'cancelling'))
    OR EXISTS (SELECT 1 FROM batch_control_requests c WHERE c.root_id = r.root_id AND c.status = 'pending'))`

// batchRecoveryCandidates scans at most limit candidate roots whose root_id
// sorts strictly after after, in deterministic root_id order.
func (s *BatchStore) batchRecoveryCandidates(ctx context.Context, after string, limit int) ([]db.BatchNode, error) {
	rows, err := s.writer.QueryContext(ctx, batchRecoveryCandidateSQL+`
  AND r.root_id > ? ORDER BY r.root_id LIMIT ?`, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []db.BatchNode
	for rows.Next() {
		var r db.BatchNode
		if err := rows.Scan(&r.RootID, &r.OwnerSessionID, &r.HostID); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// batchRecoveryCandidateByID returns one candidate root row by exact id.
func (s *BatchStore) batchRecoveryCandidateByID(ctx context.Context, rootID string) (db.BatchNode, error) {
	var r db.BatchNode
	err := s.writer.QueryRowContext(ctx, batchRecoveryCandidateSQL+`
  AND r.root_id = ?`, rootID).Scan(&r.RootID, &r.OwnerSessionID, &r.HostID)
	return r, err
}

// batchRecoveryRootsForHost scans at most limit candidate roots of one host.
func (s *BatchStore) batchRecoveryRootsForHost(ctx context.Context, host string, limit int) ([]db.BatchNode, error) {
	rows, err := s.writer.QueryContext(ctx, batchRecoveryCandidateSQL+`
  AND r.host_id = ? ORDER BY r.root_id LIMIT ?`, host, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []db.BatchNode
	for rows.Next() {
		var r db.BatchNode
		if err := rows.Scan(&r.RootID, &r.OwnerSessionID, &r.HostID); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// BatchRecoverRoot recovers exactly one named candidate root through the same
// per-root transaction (writer election, interrupt/notice/control semantics)
// that BatchRecoverDeadHost uses. A root that is no longer a recovery
// candidate, an empty or own host, or any probe verdict other than
// (sessionhosts.HostStatusDead, nil) writes nothing; an unknown root id is a no-op, not an
// error.
func (s *BatchStore) BatchRecoverRoot(ctx context.Context, rootID string, probe BatchHostProbe) (BatchRecoveryOutcome, error) {
	var out BatchRecoveryOutcome
	if rootID == "" {
		return out, errors.New("batch recovery: missing root id")
	}
	if probe == nil {
		return out, errors.New("batch recovery: missing host probe")
	}
	root, err := s.batchRecoveryCandidateByID(ctx, rootID)
	if errors.Is(err, sql.ErrNoRows) {
		return out, nil
	}
	if err != nil {
		return out, err
	}
	if root.HostID == "" || sessionhosts.IsOwnHostID(root.HostID) {
		return out, nil
	}
	status, perr := probe(root.HostID)
	if status != sessionhosts.HostStatusDead || perr != nil {
		return out, perr
	}
	return s.batchRecoverRoot(ctx, root)
}

// BatchRecoverPass recovers dead-host roots within limits.MaxRoots attempts,
// probing each distinct host at most once per pass. The context is honored
// between roots: a cancelled or expired context stops cleanly with a
// resumable cursor and no partial-root state, because every root commits
// separately. Budget exhaustion also stops with a resumable cursor, positioned
// at the last processed root so the unattempted root is offered first on the
// next pass. done reports whether the full candidate set was scanned.
func (s *BatchStore) BatchRecoverPass(ctx context.Context, probe BatchHostProbe, limits BatchRecoveryLimits, cursor BatchRecoveryCursor) (BatchRecoveryOutcome, BatchRecoveryCursor, bool, error) {
	var total BatchRecoveryOutcome
	if probe == nil {
		return total, cursor, false, errors.New("batch recovery: missing host probe")
	}
	maxRoots := limits.MaxRoots
	if maxRoots <= 0 {
		maxRoots = defaultBatchRecoveryMaxRoots
	}
	pageSize := limits.PageSize
	if pageSize <= 0 {
		pageSize = defaultBatchRecoveryPageSize
	}
	attempted := 0
	probed := make(map[string]batchHostVerdict)
	processed := string(cursor)
	var errs []error
	for {
		page, err := s.batchRecoveryCandidates(ctx, processed, pageSize)
		if err != nil {
			return total, BatchRecoveryCursor(processed), false, err
		}
		if len(page) == 0 {
			return total, BatchRecoveryCursorStart, true, errors.Join(errs...)
		}
		for _, root := range page {
			if root.HostID == "" || sessionhosts.IsOwnHostID(root.HostID) {
				processed = root.RootID
				continue
			}
			verdict, seen := probed[root.HostID]
			if !seen {
				status, perr := probe(root.HostID)
				verdict = batchHostVerdict{status: status, err: perr}
				probed[root.HostID] = verdict
				if perr != nil {
					errs = append(errs, fmt.Errorf("probe host %s: %w", root.HostID, perr))
				}
			}
			if verdict.status != sessionhosts.HostStatusDead || verdict.err != nil {
				processed = root.RootID
				continue
			}
			if attempted >= maxRoots {
				return total, BatchRecoveryCursor(processed), false, errors.Join(errs...)
			}
			if err := ctx.Err(); err != nil {
				errs = append(errs, err)
				return total, BatchRecoveryCursor(processed), false, errors.Join(errs...)
			}
			out, err := s.batchRecoverRoot(ctx, root)
			attempted++
			processed = root.RootID
			if err != nil {
				errs = append(errs, fmt.Errorf("recover root %s: %w", root.RootID, err))
				continue
			}
			total.Interrupted += out.Interrupted
			total.DeletedRoots += out.DeletedRoots
			total.Notices += out.Notices
			total.Controls += out.Controls
		}
		if len(page) < pageSize {
			return total, BatchRecoveryCursorStart, true, errors.Join(errs...)
		}
	}
}

// RecoverHostsOnce recovers the roots of the given dead-candidate hosts under
// one total budget of maxRoots root attempts. Hosts are probed in order, each
// distinct host once; empty and own hosts are skipped. more reports that the
// budget was exhausted before every dead host's roots were attempted; each
// attempted root commits separately, so nothing partial is ever written.
func (s *BatchStore) RecoverHostsOnce(ctx context.Context, probe BatchHostProbe, hosts []string, maxRoots int) (BatchRecoveryOutcome, bool, error) {
	var total BatchRecoveryOutcome
	if probe == nil {
		return total, false, errors.New("batch recovery: missing host probe")
	}
	if maxRoots <= 0 {
		maxRoots = defaultBatchRecoveryMaxRoots
	}
	more := false
	remaining := maxRoots
	seen := make(map[string]bool, len(hosts))
	var errs []error
	for _, host := range hosts {
		if host == "" || sessionhosts.IsOwnHostID(host) || seen[host] {
			continue
		}
		seen[host] = true
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			return total, true, errors.Join(errs...)
		}
		status, perr := probe(host)
		if status != sessionhosts.HostStatusDead || perr != nil {
			if perr != nil {
				errs = append(errs, fmt.Errorf("probe host %s: %w", host, perr))
			}
			continue
		}
		if remaining <= 0 {
			more = true
			break
		}
		roots, err := s.batchRecoveryRootsForHost(ctx, host, remaining+1)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if len(roots) > remaining {
			more = true
			roots = roots[:remaining]
		}
		for _, root := range roots {
			out, err := s.batchRecoverRoot(ctx, root)
			remaining--
			if err != nil {
				errs = append(errs, fmt.Errorf("recover root %s: %w", root.RootID, err))
				continue
			}
			total.Interrupted += out.Interrupted
			total.DeletedRoots += out.DeletedRoots
			total.Notices += out.Notices
			total.Controls += out.Controls
		}
	}
	return total, more, errors.Join(errs...)
}

// BatchAPIHeldQuestion is one unanswered child question of an owner's batch
// (Token/Sequence identify one question of one incarnation of the node).
type BatchAPIHeldQuestion struct {
	Node, Child, Question string
	Token, Sequence       int64
}

// BatchAPIHeldQuestions lists the owner's CURRENT-incarnation unresolved
// child questions, oldest first: the wake=1 child_question notices of
// pending-or-delivered delivery, regardless of `reacted`. ANSWERED questions
// disappear on their own (delivery='void' on both resolution paths); per
// candidate the same incarnation + root fence as the route reader applies.
func (s *BatchStore) BatchAPIHeldQuestions(ctx context.Context, owner string) ([]BatchAPIHeldQuestion, error) {
	rows, err := s.writer.QueryContext(ctx,
		`SELECT text FROM session_notices WHERE owner = ?1 AND kind = ?2 AND delivery IN ('pending','done') AND wake = 1 ORDER BY id`,
		owner, sessionnotice.NoticeKindChildQuestion)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	type questionRow struct {
		question  BatchAPIHeldQuestion
		node      string
		token     int64
		state     string
		rowToken  int64
		rootDeliv string
	}
	var pending []questionRow
	for rows.Next() {
		var text string
		if err = rows.Scan(&text); err != nil {
			return nil, err
		}
		if question, ok := parseBatchAPIQuestion(text); ok {
			pending = append(pending, questionRow{question: question, node: question.Node, token: question.Token})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	var out []BatchAPIHeldQuestion
	var firstErr error
	for _, r := range pending {
		// Incarnation + root fence per candidate, root-joined like
		// BatchPublishQuestion. Fully drained before these reads: the writer
		// pool has exactly ONE connection.
		if err := s.writer.QueryRowContext(ctx,
			`SELECT n.token, n.state, r.delivery FROM batch_nodes n JOIN batch_nodes r ON r.node_id = n.root_id WHERE n.node_id = ?1 AND n.owner_session_id = ?2`,
			r.node, owner).Scan(&r.rowToken, &r.state, &r.rootDeliv); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				continue // Root/node уже удалён; это не ошибка чтения.
			}
			// Unreadable fence is never proven absence: remember the first
			// error and keep scanning.
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if !BatchAPIRootLive(r.state) || r.rootDeliv == "void" || r.rowToken != r.token {
			continue
		}
		out = append(out, r.question)
	}
	return out, firstErr
}

// parseBatchAPIQuestion reads the publisher's text:
// "[batch-question node=N token=T sequence=S depth=D child=C]\nSUB-AGENT QUESTION: Q\nAnswer with ...".
func parseBatchAPIQuestion(text string) (BatchAPIHeldQuestion, bool) {
	head, rest, found := strings.Cut(text, "]\n")
	if !found || !strings.HasPrefix(head, "[batch-question ") {
		return BatchAPIHeldQuestion{}, false
	}
	var question BatchAPIHeldQuestion
	for _, field := range strings.Fields(strings.TrimPrefix(head, "[batch-question ")) {
		if value, ok := strings.CutPrefix(field, "node="); ok {
			question.Node = value
		}
		if value, ok := strings.CutPrefix(field, "child="); ok {
			question.Child = value
		}
		if value, ok := strings.CutPrefix(field, "token="); ok {
			question.Token, _ = strconv.ParseInt(value, 10, 64)
		}
		if value, ok := strings.CutPrefix(field, "sequence="); ok {
			question.Sequence, _ = strconv.ParseInt(value, 10, 64)
		}
	}
	body, _ := strings.CutPrefix(rest, "SUB-AGENT QUESTION: ")
	question.Question, _, _ = strings.Cut(body, "\nAnswer with inject_agent")
	return question, question.Node != "" && question.Child != ""
}

// batchDisarmExactQuestionMarker retires EXACTLY one question's canonical
// marker (whole header "]\n" equality, owner, kind; never LIKE, never <=, no
// resolver). requireArmed (first accept) demands exactly one armed row and
// UPDATE RowsAffected 1 (a RowsAffected error is unavailable, never a
// conflict); a replay tolerates a GONE marker or the canonical void+wake=0
// retire, refuses noncanonical states; duplicates are ambiguous. Count and
// UPDATE share one transaction.
func batchDisarmExactQuestionMarker(ctx context.Context, tx *sql.Tx, owner, marker string, now int64, requireArmed bool) error {
	var total, armed int
	if err := tx.QueryRowContext(ctx,
		`SELECT count(*), COALESCE(SUM(CASE WHEN wake = 1 AND delivery IN ('pending','done') THEN 1 ELSE 0 END), 0) FROM session_notices WHERE kind = ? AND owner = ? AND substr(text, 1, ?) = ?`,
		sessionnotice.NoticeKindChildQuestion, owner, len(marker), marker).Scan(&total, &armed); err != nil {
		return fmt.Errorf("batch store: question disarm: %w", err)
	}
	if armed > 1 || (armed == 0 && (requireArmed || total > 1)) {
		return fmt.Errorf("batch store: question disarm found %d header rows, %d armed: %w", total, armed, resume.ErrConflict)
	}
	if armed == 0 {
		var delivery string
		var wake int64
		serr := tx.QueryRowContext(ctx,
			`SELECT delivery, wake FROM session_notices WHERE kind = ? AND owner = ? AND substr(text, 1, ?) = ?`,
			sessionnotice.NoticeKindChildQuestion, owner, len(marker), marker).Scan(&delivery, &wake)
		switch {
		case serr == nil:
		case errors.Is(serr, sql.ErrNoRows):
			return nil // gone: an authenticated replay never requires a marker
		default:
			return fmt.Errorf("batch store: question disarm: %w", serr)
		}
		if delivery != "void" || wake != 0 {
			return fmt.Errorf("batch store: question disarm found noncanonical marker (%s,%d): %w", delivery, wake, resume.ErrConflict)
		}
		return nil
	}
	res, err := tx.ExecContext(ctx,
		`UPDATE session_notices SET delivery = 'void', wake = 0, updated_at = ? WHERE kind = ? AND owner = ? AND delivery IN ('pending','done') AND wake = 1 AND substr(text, 1, ?) = ?`,
		now, sessionnotice.NoticeKindChildQuestion, owner, len(marker), marker)
	if err != nil {
		return fmt.Errorf("batch store: question disarm: %w", err)
	}
	affected, aerr := res.RowsAffected()
	if aerr != nil {
		// A RowsAffected driver/SQL error is unavailable, never a conflict.
		return fmt.Errorf("batch store: question disarm: %w", aerr)
	}
	if affected != 1 {
		return fmt.Errorf("batch store: question disarm affected %d armed rows, want 1: %w", affected, resume.ErrConflict)
	}
	return nil
}
