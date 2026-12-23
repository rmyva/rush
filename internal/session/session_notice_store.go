// The ON-runtime session-notice machinery (package R12-D chunk 2): the
// session-notice half of notice_pull.go (pull, void condition, insert,
// list, pending-inclusive debt) re-implemented WITHOUT any async_jobs
// query. Since the H4 cutover the legacy AsyncJobStore is deleted and this
// store is the only session-notice machinery. Selection happens by
// CONSTRUCTION via injected function fields: the store takes its
// bound-notice check, live-roots read, host id and host-liveness predicate
// as injected function fields; NewSessionNoticeStore wires the batch
// implementations (batch_nodes root rows, live-state set
// pending/starting/running/cancelling -- the same set GetLiveBatchRoot and
// ListLiveBatchRootsForOwner encode).
//
// Behavior mirrors the legacy session half exactly: same per-row
// transaction, same CAS, same void/keep decisions, same error propagation
// (a pull error logs and skips; the row stays pending), same publish-after-
// commit rule. The one intentional semantic change is the void condition's
// FACT SOURCE, not its shape: where the legacy condition reads the
// async_jobs row (state != "running" || delivery == "void"), this store
// reads the batch root row and voids when no LIVE root row exists or its
// delivery is 'void'.
package session

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	findebt "github.com/PHPCraftdream/rush/internal/session/batch/findebt"
	finfacts "github.com/PHPCraftdream/rush/internal/session/batch/finfacts"
	finholds "github.com/PHPCraftdream/rush/internal/session/batch/finholds"
	finterm "github.com/PHPCraftdream/rush/internal/session/batch/finterm"
	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatchread"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/session/service/routed"
	sessionfacts "github.com/PHPCraftdream/rush/internal/session/state/sessionfacts"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	sessionnotice "github.com/PHPCraftdream/rush/internal/session/state/sessionnotice"
	sessionwake "github.com/PHPCraftdream/rush/internal/session/state/sessionwake"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// session_bridge.go consolidates the root-package facade re-exports that used
// to live in five separate files (batch read, finalization debt, finalization
// facts, finalization holds, notice/host aliases). Declarations are unchanged:
// external packages keep referring to them as session.<Name>.

type (
	BatchLiveSource     = sessionbatchread.BatchLiveSource
	BatchLiveReader     = sessionbatchread.BatchLiveReader
	BatchLiveTxStarter  = sessionbatchread.BatchLiveTxStarter
	BatchLiveRef        = sessionbatchread.BatchLiveRef
	BatchLiveCounts     = sessionbatchread.BatchLiveCounts
	BatchLiveNode       = sessionbatchread.BatchLiveNode
	BatchLiveResult     = sessionbatchread.BatchLiveResult
	BatchLevelResult    = sessionbatchread.BatchLevelResult
	BatchCapturedRoots  = sessionbatchread.BatchCapturedRoots
	BatchCapturedLevels = sessionbatchread.BatchCapturedLevels
	BatchTimeoutCheckin = sessionbatchread.BatchTimeoutCheckin
	BatchTreeWalk       = sessionbatchread.TreeWalk
)

const (
	DefaultBatchTimeoutCheckinPageSize   = sessionbatchread.DefaultBatchTimeoutCheckinPageSize
	DefaultBatchTimeoutCheckinScanBudget = sessionbatchread.DefaultBatchTimeoutCheckinScanBudget
	DefaultBatchTimeoutCheckinInterval   = sessionbatchread.DefaultBatchTimeoutCheckinInterval
)

var errBatchReadUnavailable = sessionbatchread.ErrBatchReadUnavailable

func NewBatchLiveReader(source BatchLiveSource, dataDir string) *BatchLiveReader {
	return sessionbatchread.NewBatchLiveReader(source, dataDir)
}

func NewBatchTimeoutCheckin(sqlDB *sql.DB) *BatchTimeoutCheckin {
	return sessionbatchread.NewBatchTimeoutCheckin(sqlDB)
}

func SetBatchLiveServedSeamForTest(hook func()) (restore func()) {
	return sessionbatchread.SetBatchLiveServedSeamForTest(hook)
}

type (
	BatchStore              = routed.BatchStore
	BatchReservation        = sessionbatch.BatchReservation
	BatchReservationNode    = sessionbatch.BatchReservationNode
	BatchReservationResult  = sessionbatch.BatchReservationResult
	BatchSnapshot           = sessionbatch.BatchSnapshot
	BatchAddition           = sessionbatch.BatchAddition
	BatchProjection         = sessionbatch.BatchProjection
	BatchRootProjection     = sessionbatch.BatchRootProjection
	BatchLiveProbe          = sessionbatch.BatchLiveProbe
	BatchAPIRoot            = sessionbatch.BatchAPIRoot
	BatchAPIHeldQuestion    = sessionbatch.BatchAPIHeldQuestion
	BatchCLIIdentity        = sessionbatch.BatchCLIIdentity
	BatchControlTarget      = sessionbatch.BatchControlTarget
	BatchControlAccepted    = sessionbatch.BatchControlAccepted
	BatchControlCommit      = sessionbatch.BatchControlCommit
	BatchControlPump        = routed.BatchControlPump
	BatchInlineAnnouncement = sessionbatch.BatchInlineAnnouncement
	BatchToolResultIdentity = sessionbatch.BatchToolResultIdentity
	BatchRerunVoidedNode    = sessionbatch.BatchRerunVoidedNode
	RerunTruncateParams     = sessionbatch.RerunTruncateParams
	BatchRerunTruncation    = sessionbatch.BatchRerunTruncation
	BatchResetOutcome       = sessionbatch.BatchResetOutcome
	BatchHistorySnapshot    = sessionbatch.BatchHistorySnapshot
	BatchHistoryNodeView    = sessionbatch.BatchHistoryNodeView
	BatchResetRefusal       = sessionbatch.BatchResetRefusal
	BatchOwnerDeleteOutcome = sessionbatch.BatchOwnerDeleteOutcome
	BatchNoticeRow          = sessionbatch.BatchNoticeRow
	BatchPulledNotice       = sessionbatch.BatchPulledNotice
	BatchDebtNodeRef        = sessionbatch.BatchDebtNodeRef
	BatchDebtSnapshot       = sessionbatch.BatchDebtSnapshot
	BatchPendingDebt        = sessionbatch.BatchPendingDebt
	BatchReactedFailedText  = sessionbatch.BatchReactedFailedText
	BatchHostProbe          = sessionbatch.BatchHostProbe
	BatchRecoveryOutcome    = sessionbatch.BatchRecoveryOutcome
	BatchRecoveryCursor     = sessionbatch.BatchRecoveryCursor
	BatchRecoveryLimits     = sessionbatch.BatchRecoveryLimits
	BatchStopOwnerTarget    = sessionbatch.BatchStopOwnerTarget
)

const (
	AsyncDataRetentionAge    = sessionbatch.AsyncDataRetentionAge
	BatchRecoveryCursorStart = sessionbatch.BatchRecoveryCursorStart
)

var (
	ErrBatchAnnouncementLost       = sessionbatch.ErrBatchAnnouncementLost
	ErrBatchToolResultIdentity     = sessionbatch.ErrBatchToolResultIdentity
	ErrRerunTargetGone             = sessionbatch.ErrRerunTargetGone
	ErrBatchResetRefused           = sessionbatch.ErrBatchResetRefused
	ErrBatchValueOverflow          = sessionbatch.ErrBatchValueOverflow
	ErrBatchBindNodeUnknown        = sessionbatch.ErrBatchBindNodeUnknown
	ErrBatchBindForeignIdentity    = sessionbatch.ErrBatchBindForeignIdentity
	ErrBatchBindStaleToken         = sessionbatch.ErrBatchBindStaleToken
	ErrBatchBindNodeKind           = sessionbatch.ErrBatchBindNodeKind
	ErrBatchBindNodeNotLive        = sessionbatch.ErrBatchBindNodeNotLive
	ErrBatchBindRootNotLive        = sessionbatch.ErrBatchBindRootNotLive
	ErrBatchBindChildConflict      = sessionbatch.ErrBatchBindChildConflict
	ErrBatchBindChildForeign       = sessionbatch.ErrBatchBindChildForeign
	ErrBatchBindLostUpdate         = sessionbatch.ErrBatchBindLostUpdate
	ErrBatchInputMismatch          = sessionbatch.ErrBatchInputMismatch
	ErrBatchForeignLiveHost        = sessionbatch.ErrBatchForeignLiveHost
	ErrBatchRunnerMismatch         = sessionbatch.ErrBatchRunnerMismatch
	ErrBatchControlStale           = sessionbatch.ErrBatchControlStale
	ErrBatchControlHostDeadSettled = sessionbatch.ErrBatchControlHostDeadSettled
	ErrBatchControlHostMismatch    = sessionbatch.ErrBatchControlHostMismatch
	ErrBatchControlTerminal        = sessionbatch.ErrBatchControlTerminal
	ErrBatchControlUnknownHost     = sessionbatch.ErrBatchControlUnknownHost
)

func NewBatchStore(writer *sql.DB) *BatchStore {
	return routed.NewBatchStore(writer, nil)
}

func NewBatchStoreWithReader(writer, reader *sql.DB) *BatchStore {
	return routed.NewBatchStore(writer, reader)
}

func NewBatchControlPump(s *BatchStore, owningHost string, commit BatchControlCommit) *BatchControlPump {
	return routed.NewBatchControlPump(s, owningHost, commit)
}

func NewBatchCommitHook(store *BatchStore, id session.BatchCommitIdentity) func(context.Context, jobbatch.Transition) error {
	return routed.NewBatchCommitHook(store, id)
}

// RouteBatchLiveReader makes r read tree sessions of sessions from their trees.
func RouteBatchLiveReader(r *BatchLiveReader, sessions any) *BatchLiveReader {
	return routed.RouteLiveReader(r, sessions)
}

// BatchSessionQueries returns the Queries reading sessionID's batch rows.
func BatchSessionQueries(ctx context.Context, sessions any, sessionID string, shared *db.Queries) (*db.Queries, func(), error) {
	return routed.BatchQueries(ctx, sessions, sessionID, shared)
}

func BatchSharedHostProbe(dataDir string) BatchHostProbe {
	return sessionbatch.BatchSharedHostProbe(dataDir)
}

func BatchAPIRootLive(state string) bool {
	return sessionbatch.BatchAPIRootLive(state)
}

func BatchRetentionCutoff(now time.Time) int64 {
	return sessionbatch.BatchRetentionCutoff(now)
}

func BatchRerunVoidedRoots(res BatchRerunTruncation) []BatchRerunVoidedNode {
	return sessionbatch.BatchRerunVoidedRoots(res)
}

type FinalizationDebtStore = findebt.FinalizationDebtStore

type AgentFinalizationDebtSettler = findebt.AgentFinalizationDebtSettler

func NewFinalizationDebtStore(sqlDB *sql.DB) *FinalizationDebtStore {
	return findebt.NewFinalizationDebtStore(sqlDB)
}

type FinalizationDescendantsFacts = finfacts.FinalizationDescendantsFacts

type FinalizationQueuedCallsFacts = finfacts.FinalizationQueuedCallsFacts

type FinalizationPhysicalHoldsFacts = finfacts.FinalizationPhysicalHoldsFacts

type FinalizationReactionDebtFacts = finfacts.FinalizationReactionDebtFacts

type FinalizationDescendantsReader = finfacts.FinalizationDescendantsReader

func NewFinalizationDescendantsReader() FinalizationDescendantsReader {
	return finfacts.NewFinalizationDescendantsReader()
}

func NewFinalizationQueuedCallsFacts() FinalizationQueuedCallsFacts {
	return finfacts.NewFinalizationQueuedCallsFacts()
}

func NewAgentFinalizationScopeReader(
	ownerSessionID string,
	descendants FinalizationDescendantsFacts,
	queued FinalizationQueuedCallsFacts,
	holds FinalizationPhysicalHoldsFacts,
	debt FinalizationReactionDebtFacts,
) finterm.AgentFinalizationScopeReader {
	return finfacts.NewAgentFinalizationScopeReader(ownerSessionID, descendants, queued, holds, debt)
}

var ErrFinalizationPhysicalHoldsUnreadable = finholds.ErrFinalizationPhysicalHoldsUnreadable

func NewFinalizationPhysicalHoldsFacts() FinalizationPhysicalHoldsFacts {
	return finholds.NewFinalizationPhysicalHoldsFacts()
}

func NewFinalizationHostDriverHoldsFacts(dataDir string) FinalizationPhysicalHoldsFacts {
	return finholds.NewFinalizationHostDriverHoldsFacts(dataDir)
}

type FinalizationHoldsProvider = finholds.FinalizationHoldsProvider

func NewFinalizationPhysicalHoldsFactsFromProviders(providers ...FinalizationHoldsProvider) FinalizationPhysicalHoldsFacts {
	return finholds.NewFinalizationPhysicalHoldsFactsFromProviders(providers...)
}

func NewFinalizationPhysicalHoldsFactsSum(a, b FinalizationPhysicalHoldsFacts) FinalizationPhysicalHoldsFacts {
	return finholds.NewFinalizationPhysicalHoldsFactsSum(a, b)
}

func CountFinalizationTrackedProcessHolds() int {
	return finholds.CountFinalizationTrackedProcessHolds()
}

// Notice-kind vocabulary (moved to sessionnotice / sessionwake).
const (
	NoticeKindWakeOnly         = sessionnotice.NoticeKindWakeOnly
	NoticeKindSupervision      = sessionnotice.NoticeKindSupervision
	NoticeKindWakeFailed       = sessionnotice.NoticeKindWakeFailed
	NoticeKindBGShellDone      = sessionnotice.NoticeKindBGShellDone
	NoticeKindChildQuestion    = sessionnotice.NoticeKindChildQuestion
	NoticeKindReactionChain    = sessionnotice.NoticeKindReactionChain
	NoticeKindWakeFired        = sessionwake.NoticeKindWakeFired
	AwaitingAnswerStoppedTitle = sessionnotice.AwaitingAnswerStoppedTitle
)

// Host probe statuses (moved to sessionhosts).
const (
	HostStatusUnknown = sessionhosts.HostStatusUnknown
	HostStatusAlive   = sessionhosts.HostStatusAlive
	HostStatusDead    = sessionhosts.HostStatusDead
)

// WakeLeaseTTL is the moved sessionwake claim-lease TTL.
const WakeLeaseTTL = sessionwake.WakeLeaseTTL

// Host-store / probe helpers and types (moved to sessionhosts).
type (
	HostStore = sessionhosts.HostStore
)

var ProbeHostLock = sessionhosts.ProbeHostLock

// Wake schedule store type (moved to sessionwake).
type WakeScheduleStore = sessionwake.WakeScheduleStore

// WaitSchedule is the moved sessionfacts wait-reason constant.
const WaitSchedule = sessionfacts.WaitSchedule

// Session activity / lock-fact kinds (moved to sessionfacts).
const (
	ActivityIdle         = sessionfacts.ActivityIdle
	ActivityInTurn       = sessionfacts.ActivityInTurn
	ActivityBetweenTurns = sessionfacts.ActivityBetweenTurns
	ActivityEnded        = sessionfacts.ActivityEnded
	ActivityCrashed      = sessionfacts.ActivityCrashed
	ActivityDelegating   = sessionfacts.ActivityDelegating
	LockUnknown          = sessionfacts.LockUnknown
	LockHeld             = sessionfacts.LockHeld
	LockReleased         = sessionfacts.LockReleased
	LockDead             = sessionfacts.LockDead
)

// HostLockStatus keeps its root-package name for external callers.
type HostLockStatus = sessionhosts.HostLockStatus

// SessionNoticeStore is the job-table-independent session-notice pull/
// resolve/debt machinery. All async_jobs couplings are replaced by
// injected function fields, chosen by whoever constructs the store:
//
//   - boundNoticeGone: the void check for a notice bound to a work item by
//     job_tool_call_id. Batch implementation (default): the root row lookup
//     by (owner_session_id, tool_call_id) on batch_nodes via
//     GetLiveBatchRoot; gone/void when no row exists OR the row's state is
//     not in the live set (the query's own filter) OR delivery='void'.
//   - liveRootsForOwner: the supervision arm's read. Batch implementation
//     (default): ListLiveBatchRootsForOwner (same live-state set).
//   - hostID / hostNotDead: the caller's own host id and liveness
//     predicate, captured before any transaction opens. Defaults: empty id
//     and "equal ids are alive" (fail-open keeps the notice only for the own
//     host); production wiring passes HostStore-backed implementations via
//     SetHostIDFunc/SetHostNotDeadFunc.
type SessionNoticeStore struct {
	sqlDB   *sql.DB
	q       *db.Queries
	readQ   atomic.Pointer[db.Queries]
	hostIDF func() string

	boundNoticeGone   func(ctx context.Context, q *db.Queries, ownerSessionID, toolCallID string) (bool, error)
	liveRootsForOwner func(ctx context.Context, q *db.Queries, ownerSessionID string) ([]db.BatchNode, error)
	hostNotDeadF      func(ownHostID, hostID string) bool
	treeWriter        func(context.Context, string) (*sql.DB, func(), error) // nil: shared only
}

// NewSessionNoticeStore builds the store over sqlDB with the batch
// implementations of boundNoticeGone and liveRootsForOwner. SetReadConn
// and the host setters refine it after construction.
func NewSessionNoticeStore(sqlDB *sql.DB) *SessionNoticeStore {
	s := &SessionNoticeStore{
		sqlDB:   sqlDB,
		q:       db.New(sqlDB),
		hostIDF: func() string { return "" },
		hostNotDeadF: func(ownHostID, hostID string) bool {
			return hostID != "" && hostID == ownHostID
		},
	}
	s.boundNoticeGone = batchBoundNoticeGone
	s.liveRootsForOwner = func(ctx context.Context, q *db.Queries, ownerSessionID string) ([]db.BatchNode, error) {
		return q.ListLiveBatchRootsForOwner(ctx, ownerSessionID)
	}
	return s
}

// Routed makes s keep a tree session's notices in its tree database; sessions
// is a session Service. It changes and returns s.
func (s *SessionNoticeStore) Routed(sessions any) *SessionNoticeStore {
	s.treeWriter = NewBatchStore(s.sqlDB).Routed(sessions).TreeWriter
	return s
}

// TreeWriter leases the tree writer holding sessionID, nil for shared. Call
// release once done.
func (s *SessionNoticeStore) TreeWriter(ctx context.Context, sessionID string) (*sql.DB, func(), error) {
	if s.treeWriter == nil {
		return nil, func() {}, nil
	}
	return s.treeWriter(ctx, sessionID)
}

// on returns the store holding owner's notices; call release once done.
func (s *SessionNoticeStore) on(ctx context.Context, owner string) (*SessionNoticeStore, func(), error) {
	if s.treeWriter == nil {
		return s, func() {}, nil
	}
	writer, release, err := s.treeWriter(ctx, owner)
	if err != nil {
		return nil, nil, err
	}
	if writer == nil {
		return s, release, nil
	}
	return &SessionNoticeStore{
		sqlDB: writer, q: db.New(writer), hostIDF: s.hostIDF, hostNotDeadF: s.hostNotDeadF,
		boundNoticeGone: s.boundNoticeGone, liveRootsForOwner: s.liveRootsForOwner,
	}, release, nil
}

// batchBoundNoticeGone is the batch implementation of the bound-notice
// void check: the root row for (ownerSessionID, toolCallID) must exist AND
// be live (GetLiveBatchRoot's state IN pending/starting/running/cancelling
// filter makes a terminal or missing row sql.ErrNoRows) AND not be
// delivery='void'. GetLiveBatchRoot is the exact query batch_store.go's
// own reserve path uses, so the notice's notion of "the work is gone"
// cannot drift from the engine's.
func batchBoundNoticeGone(ctx context.Context, q *db.Queries, ownerSessionID, toolCallID string) (bool, error) {
	root, err := q.GetLiveBatchRoot(ctx, db.GetLiveBatchRootParams{
		OwnerSessionID: ownerSessionID,
		ToolCallID:     sql.NullString{String: toolCallID, Valid: true},
	})
	if errors.Is(err, sql.ErrNoRows) {
		// Missing root or non-live (terminal) root: both are "gone", exactly
		// like the legacy condition's GetAsyncJob ErrNoRows and
		// state != "running" arms respectively.
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return root.Delivery == "void", nil
}

// SetReadConn wires the read pool for read-only readers (PendingChildQuestions),
// without it, the writer is used.
func (s *SessionNoticeStore) SetReadConn(q *db.Queries) { s.readQ.Store(q) }

// SetHostIDFunc wires the own-host-id accessor (captured before any
// transaction opens).
func (s *SessionNoticeStore) SetHostIDFunc(f func() string) {
	if f != nil {
		s.hostIDF = f
	}
}

// SetHostNotDeadFunc wires the host-liveness predicate (the HostNotDead
// rule, doc sec.3.5/3.6, with the caller's own host id supplied).
func (s *SessionNoticeStore) SetHostNotDeadFunc(f func(ownHostID, hostID string) bool) {
	if f != nil {
		s.hostNotDeadF = f
	}
}

// HostID returns the wired own-host id (or "" before wiring).
func (s *SessionNoticeStore) HostID() string { return s.hostIDF() }

func (s *SessionNoticeStore) readQuerier() *db.Queries {
	if q := s.readQ.Load(); q != nil {
		return q
	}
	return s.q
}

// PullSessionNotices pulls every pending session_notices row for owner
// (oldest first), one transaction per row; a row whose void condition fails
// is marked void in the same transaction and produces no message. A per-row
// error is logged and skipped -- the row stays pending, never failing the
// whole pull.
func (s *SessionNoticeStore) PullSessionNotices(ctx context.Context, messages message.Service, owner string, build func(sessionnotice.SessionNoticeRow) message.CreateMessageParams) ([]sessionnotice.PulledNotice, error) {
	// Captured before any transaction opens (R2A-2): nothing a writer
	// transaction runs may wait on store state.
	ownHostID := s.HostID()
	t, done, err := s.on(ctx, owner)
	if err != nil {
		return nil, err
	}
	defer done()
	if t != s {
		s, messages = t, message.OnHandles(messages, t.sqlDB, t.sqlDB)
	}
	rows, err := s.q.ListPendingSessionNoticesForOwner(ctx, owner)
	if err != nil {
		return nil, err
	}
	var out []sessionnotice.PulledNotice
	for _, row := range rows {
		pulled, ok, err := s.pullOneSessionNotice(ctx, messages, owner, ownHostID, row, build)
		if err != nil {
			if errors.Is(err, session.ErrAgentFinalizationChanged) {
				return nil, err
			}
			slog.Warn("session notice store: pull session notice failed; row stays pending",
				"session_id", owner, "notice_id", row.ID, "err", err)
			continue
		}
		if ok {
			out = append(out, pulled)
		}
	}
	return out, nil
}

func (s *SessionNoticeStore) pullOneSessionNotice(ctx context.Context, messages message.Service, owner, ownHostID string, row db.SessionNotice, build func(sessionnotice.SessionNoticeRow) message.CreateMessageParams) (pulled sessionnotice.PulledNotice, ok bool, retErr error) {
	scoped := session.FinalizationScoped(ctx)
	var admission *session.BatchFinalizationAdmission
	if scoped {
		// Voids and rows another leader took are not productive deliveries:
		// only a real delivery is admitted (and mints a revision).
		current, err := s.q.GetSessionNotice(ctx, row.ID)
		if errors.Is(err, sql.ErrNoRows) {
			return sessionnotice.PulledNotice{}, false, nil
		}
		if err != nil {
			return sessionnotice.PulledNotice{}, false, err
		}
		if current.Owner != owner || current.Delivery != "pending" {
			return sessionnotice.PulledNotice{}, false, nil
		}
		void, err := s.sessionNoticeVoidCondition(ctx, s.q, owner, ownHostID, current)
		if err != nil {
			return sessionnotice.PulledNotice{}, false, err
		}
		if !void {
			var release func() error
			release, admission, err = session.AdmitFinalizationMutation(ctx, s.sqlDB, owner)
			if release != nil {
				defer func() { retErr = session.BatchCommitReleaseError(retErr, release()) }()
			}
			if err != nil {
				return sessionnotice.PulledNotice{}, false, err
			}
		}
	}

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return sessionnotice.PulledNotice{}, false, err
	}
	defer func() { _ = tx.Rollback() }()
	q := db.New(tx)

	pulledRow, err := q.PullPendingSessionNotice(ctx, db.PullPendingSessionNoticeParams{
		UpdatedAt: time.Now().Unix(), ID: row.ID,
	})
	if errors.Is(err, sql.ErrNoRows) {
		return sessionnotice.PulledNotice{}, false, nil // another leader already won this row
	}
	if err != nil {
		return sessionnotice.PulledNotice{}, false, err
	}

	void, err := s.sessionNoticeVoidCondition(ctx, q, owner, ownHostID, pulledRow)
	if err != nil {
		return sessionnotice.PulledNotice{}, false, err
	}
	if void {
		// Same downgrade-with-guard as the legacy pull (notice_pull.go):
		// delivery 'done' -> 'void' inside our own transaction; 0 rows is
		// DB corruption, surfaced as a hard error.
		rows, err := q.VoidPendingSessionNotice(ctx, db.VoidPendingSessionNoticeParams{
			UpdatedAt: time.Now().Unix(), ID: pulledRow.ID,
		})
		if err != nil {
			return sessionnotice.PulledNotice{}, false, err
		}
		if rows == 0 {
			return sessionnotice.PulledNotice{}, false, fmt.Errorf("void: row %d not in expected delivery='done' state within its own transaction", pulledRow.ID)
		}
		if err := tx.Commit(); err != nil {
			return sessionnotice.PulledNotice{}, false, err
		}
		return sessionnotice.PulledNotice{}, false, nil
	}

	if scoped && admission == nil {
		// The row was a void when sampled but is a delivery now: unadmitted.
		return sessionnotice.PulledNotice{}, false, session.ErrAgentFinalizationChanged
	}
	if err := session.ValidateBatchFinalizationTx(ctx, tx, []string{owner}, admission); err != nil {
		return sessionnotice.PulledNotice{}, false, err
	}
	params := build(sessionnotice.SessionNoticeRow{ID: pulledRow.ID, Kind: pulledRow.Kind, Text: pulledRow.Text})
	msg, err := messages.CreateTx(ctx, tx, owner, params)
	if err != nil {
		return sessionnotice.PulledNotice{}, false, err
	}
	if _, err := q.SetSessionNoticeMessageID(ctx, db.SetSessionNoticeMessageIDParams{
		NoticeMessageID: sql.NullString{String: msg.ID, Valid: true}, UpdatedAt: time.Now().Unix(), ID: pulledRow.ID,
	}); err != nil {
		return sessionnotice.PulledNotice{}, false, err
	}
	if err := session.ValidateBatchFinalizationTx(ctx, tx, []string{owner}, admission); err != nil {
		return sessionnotice.PulledNotice{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return sessionnotice.PulledNotice{}, false, err
	}
	messages.PublishCreated(msg)
	return sessionnotice.PulledNotice{Message: msg, Wake: pulledRow.Wake != 0}, true, nil
}

// sessionNoticeVoidCondition is the legacy condition (notice_pull.go) with
// the async_jobs reads replaced by the injected batch reads. Shape and
// error semantics are identical: a bound-notice check error aborts the
// pull (the row stays pending); only "the work is gone" voids.
func (s *SessionNoticeStore) sessionNoticeVoidCondition(ctx context.Context, q *db.Queries, owner, ownHostID string, row db.SessionNotice) (bool, error) {
	switch row.Kind {
	case sessionnotice.NoticeKindWakeOnly, sessionnotice.NoticeKindChildQuestion:
		if !row.JobToolCallID.Valid {
			return false, nil
		}
		return s.boundNoticeGone(ctx, q, owner, row.JobToolCallID.String)
	case sessionnotice.NoticeKindSupervision:
		// Same A15/R2A-9 rule as the legacy arm, over batch root rows: a
		// live root on a provably dead host is not open scope; a voided
		// delivery is not open scope either.
		running, err := s.liveRootsForOwner(ctx, q, owner)
		if err != nil {
			return false, err
		}
		for _, r := range running {
			if r.Delivery == "void" {
				continue
			}
			if s.hostNotDeadF(ownHostID, r.HostID) {
				return false, nil
			}
		}
		return true, nil
	default:
		return false, nil
	}
}

// InsertSessionNotice persists a session_notices row with delivery='pending'
// with the given parameters and semantics.
func (s *SessionNoticeStore) InsertSessionNotice(ctx context.Context, owner, kind, text string, wake bool, jobToolCallID string) error {
	_, err := s.insertSessionNotice(ctx, owner, kind, text, wake, jobToolCallID)
	return err
}

// InsertSessionNoticeReturningID is InsertSessionNotice that also returns
// the new row's id (notice_row_ids.go's legacy twin). A failed insert
// returns (0, err): no row exists.
func (s *SessionNoticeStore) InsertSessionNoticeReturningID(ctx context.Context, owner, kind, text string, wake bool, jobToolCallID string) (int64, error) {
	row, err := s.insertSessionNotice(ctx, owner, kind, text, wake, jobToolCallID)
	if err != nil {
		return 0, err
	}
	return row.ID, nil
}

func (s *SessionNoticeStore) insertSessionNotice(ctx context.Context, owner, kind, text string, wake bool, jobToolCallID string) (row db.SessionNotice, retErr error) {
	s, done, err := s.on(ctx, owner)
	if err != nil {
		return db.SessionNotice{}, err
	}
	defer done()
	release, admission, err := session.AdmitFinalizationMutation(ctx, s.sqlDB, owner)
	if release != nil {
		defer func() { retErr = session.BatchCommitReleaseError(retErr, release()) }()
	}
	if err != nil {
		return db.SessionNotice{}, err
	}
	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return db.SessionNotice{}, err
	}
	defer tx.Rollback()
	if err := session.ValidateBatchFinalizationTx(ctx, tx, []string{owner}, admission); err != nil {
		return db.SessionNotice{}, err
	}
	wakeInt := int64(0)
	if wake {
		wakeInt = 1
	}
	var jobToolCallIDParam sql.NullString
	if jobToolCallID != "" {
		jobToolCallIDParam = sql.NullString{String: jobToolCallID, Valid: true}
	}
	now := time.Now().Unix()
	row, err = db.New(tx).InsertSessionNotice(ctx, db.InsertSessionNoticeParams{
		Owner: owner, Kind: kind, Text: text, Wake: wakeInt,
		JobToolCallID: jobToolCallIDParam, CreatedAt: now, UpdatedAt: now,
	})
	if err != nil {
		return db.SessionNotice{}, err
	}
	if err := tx.Commit(); err != nil {
		return db.SessionNotice{}, err
	}
	return row, nil
}

// ListSessionNotices is the legacy reader (notice_pull.go), unchanged:
// every row for owner, oldest first, regardless of delivery state.
func (s *SessionNoticeStore) ListSessionNotices(ctx context.Context, owner string) ([]sessionnotice.SessionNoticeRow, error) {
	s, done, err := s.on(ctx, owner)
	if err != nil {
		return nil, err
	}
	defer done()
	rows, err := s.q.ListSessionNoticesForOwner(ctx, owner)
	if err != nil {
		return nil, err
	}
	out := make([]sessionnotice.SessionNoticeRow, 0, len(rows))
	for _, row := range rows {
		out = append(out, sessionnotice.SessionNoticeRow{ID: row.ID, Kind: row.Kind, Text: row.Text})
	}
	return out, nil
}

// BatchPendingInclusiveDebtRows is PendingInclusiveDebtRows
// (notice_row_ids.go) with the work-debt half re-based on the existing R8
// selected-debt identity-preserving reads: BatchOutboxDebtNodes
// (notice_selected=1, root announced, wake=1, reacted=0, delivery IN
// ('pending','done')) and BatchOutboxDebtNotices (same predicate on
// session_notices). No live-root restriction: a COMPLETED announced root
// with an unanswered wake notice is still debt, and selected CHILD notices
// count -- both are normal R8 outbox facts. Nodes keep their full
// RootID/NodeID/NoticeMessageID identity (BatchDebtNodeRef), exactly like
// BatchReactionPendingInclusiveDebtRows; notices keep id+kind
// (PendingNoticeDebt). Delivery 'void' is never debt (the query filters
// it); delivery 'none' cannot be (notice_selected=0 fails the CHECK).
func (s *SessionNoticeStore) BatchPendingInclusiveDebtRows(ctx context.Context, owner string) (BatchPendingDebt, error) {
	// Go-side predicate: BatchOutboxDebtNodes + the root-void exclusion (see
	// batchOutboxDebtNodesVoidAware in batch_reaction.go; fold back into
	// batch_outbox.sql when sqlc regeneration is available).
	s, done, err := s.on(ctx, owner)
	if err != nil {
		return BatchPendingDebt{}, err
	}
	defer done()
	nodes, err := sessionbatch.ReadBatchDebtNodeRefs(ctx, s.sqlDB, owner)
	if err != nil {
		return BatchPendingDebt{}, fmt.Errorf("session notice store: pending-inclusive debt rows: batch_nodes: %w", err)
	}
	noticeRows, err := s.q.BatchOutboxDebtNotices(ctx, owner)
	if err != nil {
		return BatchPendingDebt{}, fmt.Errorf("session notice store: pending-inclusive debt rows: session_notices: %w", err)
	}
	out := BatchPendingDebt{Nodes: nodes}
	for _, n := range noticeRows {
		out.Notices = append(out.Notices, sessionnotice.PendingNoticeDebt{ID: n.ID, Kind: n.Kind})
	}
	return out, nil
}

// PendingChildQuestions reads the owner's still-pending child_question
// notices and parses each into a ChildQuestion: same drop rules, same
// fail-open on a void-check error -- only the void condition's fact source
// is the injected batch one. Batch-published questions (job_tool_call_id
// NULL, exactly how BatchPublishQuestion inserts them) are parsed with the
// batch frame parser and never run the void rule, mirroring the pull path's
// !row.JobToolCallID short-circuit; bound rows keep the legacy parser and
// the bound-notice void check.
func (s *SessionNoticeStore) PendingChildQuestions(ctx context.Context, owner string) ([]sessionnotice.ChildQuestion, error) {
	s, done, err := s.on(ctx, owner)
	if err != nil {
		return nil, err
	}
	defer done()
	rq := s.readQuerier()
	rows, err := rq.ListPendingSessionNoticesForOwner(ctx, owner)
	if err != nil {
		return nil, err
	}
	out := make([]sessionnotice.ChildQuestion, 0, len(rows))
	for _, row := range rows {
		if row.Kind != sessionnotice.NoticeKindChildQuestion {
			continue
		}
		var q sessionnotice.ChildQuestion
		if row.JobToolCallID.Valid {
			// The pull path's own void rule; an unread job fact keeps the
			// notice (fail-open).
			if void, voidErr := s.sessionNoticeVoidCondition(ctx, rq, owner, "", row); voidErr == nil && void {
				continue
			}
			var ok bool
			if q, ok = sessionnotice.ParseChildQuestionNotice(row.Text, row.JobToolCallID.String); !ok {
				continue
			}
		} else {
			// Batch-published: unbound by design, so the bound-notice void
			// rule never applies (same as the pull path).
			var ok bool
			if q, ok = sessionnotice.ParseBatchChildQuestionNotice(row.Text); !ok {
				continue
			}
		}
		q.NoticeID = row.ID
		out = append(out, q)
	}
	return out, nil
}
