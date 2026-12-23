// The reaction-chain component, moved from package agent
// (reaction_component.go): the chain guard's count/marker/claim reads, the
// ReactionDebtSource surface (ClaimExternalDriver / ReleaseExternalDriver /
// ReactionDebtExists / WaitForHint / RunMaintenanceSweep / CLIScope) and its
// DrainState / CLIScopeState types, all running over the child-owned
// ReactionPort. The ROOT keeps the thin coordinator delegates, the package
// aliases for the moved exported names and the root-implemented adapter
// (coordinatorReactionCtlPort), whose CLIScopeVerdict member executes the
// root-owned policy half (arbiterVerdict = readTurnFacts + decide); the root
// reaction file also keeps the in-turn turnstep guard. No root types appear
// here: every member of ReactionPort is satisfied structurally by the root's
// adapter.

package drainctl

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/service/routed"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	sessionwake "github.com/PHPCraftdream/rush/internal/session/state/sessionwake"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
)

// ReactionHintsPort is the arbiter/hints half of the reaction component's
// surface: the launch-gate arbiter state (link counts, chain claims, the
// marker-episode flag), the in-process driver hints the CLI loop waits on,
// and the 60s recheck ticker ClaimExternalDriver arms.
type ReactionHintsPort interface {
	// Arbiter is the launch-gate state (ChainLinksOf/ChainHasClaim/
	// MarkChainNoticed).
	Arbiter() *Arbiter
	// Hints is the in-process driver-hint table (wakeSession's wait target).
	Hints() ReactionHints
	// StartRecheckTicker arms the same 60s pass the web process runs.
	StartRecheckTicker()
}

// ReactionHints is the driver-hint table's four members the reaction
// component touches: the external-driver in-memory markers and the hint
// counter WaitForHint blocks against.
type ReactionHints interface {
	ClaimExternalDriver(sessionID string)
	ReleaseExternalDriver(sessionID string)
	HintSeqOf(sessionID string) uint64
	WaitForHint(ctx context.Context, sessionID string, since uint64) bool
}

// ReactionSessionPort is the session/notices half: the durable driver
// marker, the session notice store (the chain guard's marker notice), the
// persistent-mode flag (C4), the shell manager's completion hold and the
// once-wake schedules (stage 5a).
type ReactionSessionPort interface {
	// Notices persists the reaction-chain advisory marker notice.
	Notices() ReactionNoticeStore
	// DriverMarkers is the durable session_drivers claim/release store.
	DriverMarkers() ReactionMarkerStore
	// PersistentMode reports whether this coordinator outlives one CLI run
	// (only a persistent coordinator releases its in-memory driver marker).
	PersistentMode() bool
	// BackgroundPendingCompletions reports a completion still in flight (its
	// callback holds) -- open work for the CLI scope.
	BackgroundPendingCompletions(sessionID string) bool
	// OpenOnceWakeSchedules reads the session's ACTIVE once (wakein/wakeon)
	// schedules.
	OpenOnceWakeSchedules(ctx context.Context, sessionID string) ([]db.WakeSchedule, error)
}

// ReactionMarkerStore is the durable session-driver-marker surface (the
// same shape batchflow.BatchDriverClaimer spells; *session.HostStore
// satisfies it structurally, without importing that package from here).
type ReactionMarkerStore interface {
	ClaimSessionDriver(ctx context.Context, sessionID string) error
	ReleaseSessionDriver(ctx context.Context, sessionID string) error
}

// MarkersFor skips the durable driver marker of a tree session:
// session_drivers is not routed yet. A nil store stays nil.
func MarkersFor(sessions any, store ReactionMarkerStore) ReactionMarkerStore {
	if store == nil {
		return nil
	}
	return treeMarkers{ReactionMarkerStore: store, sessions: sessions}
}

type treeMarkers struct {
	ReactionMarkerStore
	sessions any
}

func (m treeMarkers) ClaimSessionDriver(ctx context.Context, sessionID string) error {
	err := routed.RequireShared(ctx, m.sessions, sessionID)
	switch {
	case errors.Is(err, treestore.ErrNotRouted):
		return fmt.Errorf("%w: %w", sessionhosts.ErrDriverMarkerUnavailable, err)
	case err != nil:
		return err
	}
	return m.ReactionMarkerStore.ClaimSessionDriver(ctx, sessionID)
}

// ReactionNoticeStore is the one write the reaction component makes into the
// session notices table.
type ReactionNoticeStore interface {
	InsertSessionNotice(ctx context.Context, owner, kind, text string, wake bool, jobToolCallID string) error
}

// ReactionFactsPort is the batch-facts half: the pending-inclusive debt
// predicate, the running-row scope read, scope-time dead-host recovery, and
// the launch verdict -- computed by the ROOT's
// policy half (readTurnFacts + decide) and passed through as a Verdict.
type ReactionFactsPort interface {
	// SelectedDebtExists is doc sec.3.4's pending-inclusive debt predicate.
	SelectedDebtExists(ctx context.Context, sessionID string) (bool, error)
	// LiveScopeForOwners answers the CLI scope's running-work half per owner.
	LiveScopeForOwners(ctx context.Context, owners []string) ([]agentcall.BatchLiveScopeEntry, error)
	// RecoverBatchScopeDeadCandidates recovers this owner's own dead-host
	// rows to 'interrupted' before the scope answers (best-effort).
	RecoverBatchScopeDeadCandidates(ctx context.Context, sessionID string)
	// CLIScopeVerdict is the launch verdict for the CLI site, computed by the
	// root's arbiterVerdict (readTurnFacts + decide).
	CLIScopeVerdict(ctx context.Context, sessionID string) (Verdict, error)
}

// ReactionPort is the narrow surface the reaction component needs: the three
// cohesive halves above. It is implemented by the ROOT's
// coordinatorReactionCtlPort adapter; the component never holds the raw
// coordinator.
type ReactionPort interface {
	ReactionHintsPort
	ReactionSessionPort
	ReactionFactsPort
}

// ReactionMaintenanceStore is the maintenance-only dependency (the retention
// purge half of RunMaintenanceSweep, doc sec.3.7): it lives OUTSIDE
// ReactionPort so the reaction surface stays flat and the root adapter stays
// free of it; the root passes its currently bound node-backed store at
// maintenance construction (nil: not bound to this coordinator).
type ReactionMaintenanceStore interface {
	BatchPurgeExpiredWithin(ctx context.Context, cutoff int64, budget time.Duration) (int64, error)
}

// MaintenanceSweepBudget bounds the write phase of one retention pass: it runs
// synchronously at the start of every `rush run`, and a backlog must never
// delay that start or hold the database write lock for long.
const MaintenanceSweepBudget = 3 * time.Second

// ReactionComponent hosts the moved reaction-chain implementations over
// ReactionPort (the drainComponent host pattern).
type ReactionComponent struct {
	Port ReactionPort
	// Maintenance is the retention-purge store RunMaintenanceSweep uses. It
	// is set by the ROOT at maintenance construction, never through the ports.
	Maintenance ReactionMaintenanceStore
}

// maintenanceStoreMissing reports a missing purge store: a nil interface OR
// a typed-nil *session.BatchStore (the root's unbound case).
func maintenanceStoreMissing(store ReactionMaintenanceStore) bool {
	if store == nil {
		return true
	}
	v := reflect.ValueOf(store)
	return v.Kind() == reflect.Pointer && v.IsNil()
}

// reactionChainMarkerText is the advisory marker inserted once when the guard
// fires in a web-driven session.
var reactionChainMarkerText = fmt.Sprintf(
	"Автоматические ходы остановлены: %d подряд попытки реакции запускали только sleep/echo без какого-либо прогресса. Чтобы дождаться результата — заверши ход; чтобы подождать и проверить — сделай это одной командой вида `sleep N && <проверка>`.",
	ReactionChainLimit)

// ReactionChainCount returns the current link count for sessionID.
func (w *ReactionComponent) ReactionChainCount(sessionID string) int {
	return w.Port.Arbiter().ChainLinksOf(sessionID)
}

// ChainGuardMarker executes the guard's marker half (the ONLY part of the old
// chainGuardDeferred that survives R-ARB-2 -- the guard's CONDITION is decide's
// rule 5, computed in readTurnFacts): for a web-driven session's first hit it
// inserts one advisory marker notice (wake=0) and logs; a CLI session's loop
// reports the guard itself (CLIScopeState.ChainGuard), so the marker is
// skipped there.
func (w *ReactionComponent) ChainGuardMarker(ctx context.Context, sessionID string) {
	if w.Port.Arbiter().MarkChainNoticed(sessionID) {
		return // already warned this episode
	}
	slog.Warn("reaction chain without progress: automatic turns for this session are deferred",
		"session_id", sessionID, "links", w.Port.Arbiter().ChainLinksOf(sessionID))
	store := w.Port.Notices()
	if store == nil {
		slog.Error("reaction-chain marker not persisted: no session notice store bound", "session_id", sessionID)
		return
	}
	insertCtx, cancel := context.WithTimeout(context.Background(), AccountBudget())
	defer cancel()
	if err := store.InsertSessionNotice(insertCtx, sessionID, session.NoticeKindReactionChain, reactionChainMarkerText, false, ""); err != nil {
		slog.Error("failed to persist the reaction-chain marker notice", "session_id", sessionID, "err", err)
	}
}

// ReactionChainHasClaim reports whether claim belongs to the session's
// current idle-launch chain (pullPendingNotices uses it to keep a pulled link
// completion from resetting the supervision backoff).
func (w *ReactionComponent) ReactionChainHasClaim(sessionID, claim string) bool {
	return w.Port.Arbiter().ChainHasClaim(sessionID, claim)
}

// DrainState is the launch verdict for a session's pending-inclusive reaction
// debt (drainPermitted): policy first, then the per-session launch gate.
type DrainState uint8

const (
	// DebtNone: no reaction debt.
	DebtNone DrainState = iota
	// DebtOwed: debt, and a Drain may be launched now.
	DebtOwed
	// DebtPaced: debt, retrying after an unreacted attempt or a refusal, or
	// held by a rerun in progress (a temporary hold: RetryAt is zero, the tick
	// and the release retry it; it reads as "open", never "drained"). The gate
	// opens at CLIScopeState.RetryAt; a newer event opens it sooner after a
	// refusal or a no-turn Drain, but NOT after a paid failure.
	DebtPaced
	// DebtDeferred: debt the policy will not allow a turn for (bg-shell-only
	// with AutoResumeOnJobDone off, or with the web auto-resume cap reached for
	// a re-check launch, a released delegation child, another live driver,
	// Stop's suspension, a pending question).
	DebtDeferred
	// DebtStuck: dormant gate. Three no-turn Drains over a pull that keeps
	// failing: a newer event or a human message reopens it. Three paid attempts
	// whose close kept failing: only a human message (or a restart) does.
	DebtStuck
)

// CLIScopeState is the ONE answer to "what now" for a session between turns
// (CLIScope), read by the CLI loop and by a delegation child's release.
type CLIScopeState struct {
	// WorkOpen: the session has a running task row on a host not provably
	// dead -- wait for it.
	WorkOpen bool
	// Drain is the launch verdict for its reaction debt.
	Drain DrainState
	// RetryAt is when a Paced gate reopens by itself.
	RetryAt time.Time
	// Reason names why the debt is Deferred/Stuck/Paced.
	Reason string
	// ChainGuard: the Deferred reason is the reaction chain guard (#1113) --
	// N consecutive no-progress links -- not the auto-resume policy. The CLI
	// loop reads this typed flag (never the Reason string) for its one
	// stderr line and envelope warning.
	ChainGuard bool
	// OnceWakeOpen: the session owns an ACTIVE once (wakein/wakeon) schedule
	// -- open work for the CLI lifetime policy (stage 5a): the run waits for
	// it to fire, and it never pulls the wait past the run's own deadline.
	OnceWakeOpen bool
	// OnceWakeID / OnceWakeAt name the earliest open once schedule, for the
	// wait heartbeat and `sessions why` (empty/zero without OnceWakeOpen).
	OnceWakeID string
	OnceWakeAt time.Time
}

// ReactionDebtSource is implemented by *coordinator; internal/app type-
// asserts for it exactly like it used to for AsyncCompletionSource.
type ReactionDebtSource interface {
	// ClaimExternalDriver marks sessionID as externally driven for the
	// lifetime of one `rush run` loop: the durable session_drivers marker
	// first (so no OTHER process starts a reaction turn for it -- see
	// drainPolicy), then the in-memory one wakeSession hints against.
	// A session already driven by another live loop is refused with
	// *sessionhosts.ErrSessionDrivenElsewhere and nothing is set. The ONLY
	// degraded outcome is a data dir that cannot host an OS lock file
	// (sessionhosts.ErrDriverMarkerUnavailable = the lock file cannot be created or
	// locked): a Warn, and the in-memory marker alone is set. Any other
	// failure -- a database error registering the host (SQLITE_BUSY/FULL), a
	// cancelled ctx, a failed marker write -- is returned and nothing is set:
	// the run fails before it touches the session (R3A-1).
	ClaimExternalDriver(ctx context.Context, sessionID string) error
	// ReleaseExternalDriver releases the durable marker once the loop exits
	// (always), and the in-memory one for a persistent coordinator (C4).
	ReleaseExternalDriver(ctx context.Context, sessionID string)
	// CLIScope is the CLI loop's between-turns decision (doc sec.3.5), also
	// read by a delegation child's release: it reads doc sec.3.4's debt
	// predicate PENDING-INCLUSIVE (delivery IN {pending, done} -- a
	// freshly-arrived notice is still 'pending' until a turn's own preamble
	// pull, so VISIBLE-only would wrongly report no debt) and answers with the
	// ONE launch predicate every Drain launch reads (policy, then the
	// per-session launch gate): Owed/Paced/Deferred/Stuck. Running rows are
	// read BEFORE debt: a job's terminal transition and its debt commit
	// atomically, so "row not running" then implies its debt is already
	// visible to the debt read that follows -- reversing the order could let
	// the loop exit between the two.
	CLIScope(ctx context.Context, sessionID string) (CLIScopeState, error)
	// WaitForHint blocks until sessionID's hint counter advances, ctx is
	// done, until (when non-zero) passes, or a bounded same-process fallback
	// elapses. The caller must still re-derive its decision from CLIScope
	// afterward -- a returned hint is a reason to re-check, not itself an
	// answer.
	WaitForHint(ctx context.Context, sessionID string, until time.Time)
	// RunMaintenanceSweep runs the dead-host sweep and retention purge halves
	// of the 60s host-level pass ONCE, best-effort (B12/C14 fix, part 3), at
	// the start of a `rush run` invocation; the 60s pass ClaimExternalDriver
	// starts repeats them (with the recheck-child/recheck-set halves) while
	// the loop waits.
	RunMaintenanceSweep(ctx context.Context)
}

// ClaimExternalDriver implements ReactionDebtSource: the durable claim first (a
// refusal or a real error returns before anything is set), then the in-memory
// marker. An unavailable durable marker (no OS-lock-capable data dir, and only
// that) is logged and the in-memory marker alone is kept -- the pre-durable
// behaviour; every other claim error is returned.
func (w *ReactionComponent) ClaimExternalDriver(ctx context.Context, sessionID string) error {
	if store := w.Port.DriverMarkers(); store != nil {
		if err := store.ClaimSessionDriver(ctx, sessionID); err != nil {
			if !errors.Is(err, sessionhosts.ErrDriverMarkerUnavailable) {
				return err
			}
			slog.Warn("external driver: durable marker unavailable; other processes cannot see this loop",
				"session_id", sessionID, "err", err)
		}
	}
	w.Port.Hints().ClaimExternalDriver(sessionID)
	// The same 60s pass the web process runs (recheck set, parked children,
	// maintenance): the CLI root itself is a hint-only no-op for it, but its
	// delegated children's retries and refusals ride it. Stopped by CancelAll.
	w.Port.StartRecheckTicker()
	return nil
}

// ReleaseExternalDriver implements ReactionDebtSource.
//
// C4 fix (docs/reviews/2026-09-29-async-phase4-round1.md): a NON-persistent
// coordinator (`rush run`, persistentMode never set true) keeps its root
// hint-only for the entire life of the process instead of ever releasing
// it. Before this fix, the CLI loop's own defer (app_run_async.go) released
// the marker the instant runNonInteractiveWithAsyncResults returned --
// strictly BEFORE the on-finish hook and before cmd/run.go's deferred
// App.Shutdown() actually runs (or completes CancelAll) -- so a background
// job finishing in that window found isExternalDriver false and started a
// full, PAID Drain turn on context.Background() in a process that is
// already shutting down. A one-shot CLI process has no "later web-driven
// wake for the same session id" within its own lifetime to restore ordinary
// routing FOR (a different process's coordinator has its own, separate
// in-memory marker) -- so simply never releasing it here is both safe and
// sufficient; the marker dies with the process either way.
func (w *ReactionComponent) ReleaseExternalDriver(ctx context.Context, sessionID string) {
	// The DURABLE marker is released unconditionally: it is what other
	// processes consult, and it must not keep naming a host that stays alive
	// until this process really exits (shutdown can take a while).
	if store := w.Port.DriverMarkers(); store != nil {
		if err := store.ReleaseSessionDriver(ctx, sessionID); err != nil {
			slog.Warn("external driver: releasing the durable marker failed; Close is the backstop",
				"session_id", sessionID, "err", err)
		}
	}
	if !w.Port.PersistentMode() {
		return // C4: the in-memory marker of a one-shot CLI process dies with it
	}
	w.Port.Hints().ReleaseExternalDriver(sessionID)
}

// ReactionDebtExists reads doc sec.3.4's pending-inclusive debt predicate for
// sessionID.
func (w *ReactionComponent) ReactionDebtExists(ctx context.Context, sessionID string) (bool, error) {
	// Pending-inclusive selected-notice debt from batch reads.
	return w.Port.SelectedDebtExists(ctx, sessionID)
}

// reactionDebtSourceHintFallback bounds WaitForHint's wait even without a
// hint or ctx cancellation. Hints live inside one process, so this is also
// the CLI loop's cross-process fallback: it re-reads the DB at least this
// often while its scope is open.
const reactionDebtSourceHintFallback = 5 * time.Second

// WaitForHint implements ReactionDebtSource.
func (w *ReactionComponent) WaitForHint(ctx context.Context, sessionID string, until time.Time) {
	since := w.Port.Hints().HintSeqOf(sessionID)
	wait := reactionDebtSourceHintFallback
	if !until.IsZero() {
		wait = min(wait, max(time.Until(until), 0))
	}
	waitCtx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	w.Port.Hints().WaitForHint(waitCtx, sessionID, since)
}

// RunMaintenanceSweep implements ReactionDebtSource: the dead-host sweep and
// retention purge halves of the 60s pass (doc sec.3.6/3.7), factored out of
// RecheckPass so a `rush run` can run them once at its start.
func (w *ReactionComponent) RunMaintenanceSweep(ctx context.Context) {
	store := w.Maintenance
	if maintenanceStoreMissing(store) {
		return
	}
	// Retention (doc sec.3.7): old terminal batch rows, same pass,
	// best-effort. Dead-host recovery is scope-driven
	// (recoverBatchScopeDeadCandidates / BatchRecoverPass), not a
	// maintenance-table sweep.
	if _, err := store.BatchPurgeExpiredWithin(ctx, session.BatchRetentionCutoff(time.Now()), MaintenanceSweepBudget); err != nil {
		slog.Debug("coordinator: maintenance sweep: retention purge failed", "err", err)
	}
}

// CLIScope implements ReactionDebtSource (see the interface doc for the
// read order and the meaning of each field).
func (w *ReactionComponent) CLIScope(ctx context.Context, sessionID string) (CLIScopeState, error) {
	// Read the shell manager's completion hold BEFORE the DB reads: released
	// only after notifyBackgroundJobDone's notice insert commits, "hold gone"
	// implies the debt read below sees the notice; reading it after that read
	// would let the loop exit in the row-committed, notice-not-yet window.
	pending := w.Port.BackgroundPendingCompletions(sessionID)
	workOpen, err := w.RunningWorkOpen(ctx, sessionID)
	if err != nil {
		return CLIScopeState{}, err
	}
	state := CLIScopeState{WorkOpen: workOpen}
	// Stage 5a: an ACTIVE once schedule is open work too. Read AFTER the
	// running rows (display fields, not a liveness factor) but BEFORE debt:
	// it must keep the scope open even when no debt and no row exists.
	once, err := w.Port.OpenOnceWakeSchedules(ctx, sessionID)
	if err != nil {
		return CLIScopeState{}, err
	}
	// await_tasks' max_wait bounds a wait and is not work of its own. A wait
	// can end with no Drain launch to cancel the timer (dead-host recovery and
	// other wake=0 settlements, a deferred debt), so it holds nothing alone.
	if !workOpen && !pending {
		once = slices.DeleteFunc(once, func(row db.WakeSchedule) bool {
			return strings.HasPrefix(row.Message, sessionwake.AwaitTasksMaxWaitPrefix)
		})
	}
	for _, row := range once {
		at := time.Unix(row.NextRunAt, 0).UTC()
		if state.OnceWakeID == "" || at.Before(state.OnceWakeAt) {
			state.OnceWakeID, state.OnceWakeAt = row.ID, at
		}
	}
	state.OnceWakeOpen = len(once) > 0
	if state.OnceWakeOpen {
		state.WorkOpen = true
	}
	// A completion still in flight (its callback holds) is open work too.
	if pending {
		state.WorkOpen = true
	}
	debt, debtErr := w.Port.SelectedDebtExists(ctx, sessionID)
	if debtErr != nil {
		return CLIScopeState{}, debtErr
	}
	if !debt {
		return state, nil
	}
	v, err := w.Port.CLIScopeVerdict(ctx, sessionID)
	if err != nil {
		// An unreadable launch input is a read error the loop retries with a
		// pause, never a silent exit.
		return CLIScopeState{}, err
	}
	dv := DrainVerdictOf(v)
	state.RetryAt, state.Reason = dv.RetryAt, dv.Reason
	state.ChainGuard = dv.Kind == DrainDeferred && dv.Reason == ReactionChainReason
	switch dv.Kind {
	case DrainAllow:
		state.Drain = DebtOwed
	case DrainPaced:
		state.Drain = DebtPaced
	case DrainDeferred:
		state.Drain = DebtDeferred
	default:
		state.Drain = DebtStuck
	}
	return state, nil
}

// RunningWorkOpen is the running-row half of doc sec.3.5's scope predicate:
// true iff sessionID owns a running task row on a host not provably dead.
func (w *ReactionComponent) RunningWorkOpen(ctx context.Context, sessionID string) (bool, error) {
	// Phase-4 step 5 (doc sec.3.5/3.7): a scope check is also a "scope
	// evaluation" point -- recover this owner's own dead-host rows to
	// 'interrupted' before answering, so a row whose host just died is
	// treated as recoverable-and-gone rather than kept "open" forever (or,
	// once recovered, correctly reported closed if nothing else is
	// outstanding). Best-effort: recovery never fails this call.
	// Scope-time recovery first, then liveness from a FRESH batch live read
	// (conservative: an unreadable read reports open). A failed or
	// budget-exhausted recovery keeps the conservative live answer and the
	// App's background maintenance pass completes it later.
	w.Port.RecoverBatchScopeDeadCandidates(ctx, sessionID)
	entries, scopeErr := w.Port.LiveScopeForOwners(ctx, []string{sessionID})
	if scopeErr != nil {
		return false, scopeErr
	}
	return len(entries) > 0 && entries[0].Live, nil
}
