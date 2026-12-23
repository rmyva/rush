// `rush run` gating applied before the agent starts: the default
// sub-agent tool ban and its smart+worker bypass, plus the
// restricted-run allowlist spec derived from config permissions.
// Moved verbatim from the internal/app root (app_run_gates.go, task #14
// stage M1): every capability the bodies need arrives through GateParams
// — the child reads no root globals.

package apprun

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"time"

	"charm.land/catwalk/pkg/catwalk"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/sessionprompt"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/app/appbatch"
	"github.com/PHPCraftdream/rush/internal/app/apprun/review"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/fs/writescope"
	runq "github.com/PHPCraftdream/rush/internal/session/run/sessionrun"
	core "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
)

// GateParams is the port threaded through every run-gate call from the
// root: the embedded RunEnv plus the seams and retry capability the gate
// bodies used to read as root globals. The root builds a fresh value at
// each wrapper entry so test mutations of the root vars stay observable.
type GateParams struct {
	// Env is the run-cluster capability set (apprun.RunEnv).
	Env RunEnv
	// AfterDrainAttempt closes over the root seam var
	// drainPendingAfterAttemptSeam (root-private, never exported); nil is
	// the production shape.
	AfterDrainAttempt func(string)
	// SubAgentToolNames returns a fresh-slice copy of the sub-agent tool
	// name list; never an exported mutable var.
	SubAgentToolNames func() []string
	// Retry capability for ReviewerPassBlocked: the child reads NO root
	// globals — pause, sleep and retry bound all arrive through the port,
	// built fresh at each root wrapper entry.
	RetryPause               time.Duration                             // old root var cliDBRetryPause
	SleepOrCtxDone           func(context.Context, time.Duration) bool // old root sleepOrCtxDone; nil ⇒ child default copy
	ReviewerScopeOpenRetries int                                       // old root const reviewerPassScopeOpenRetries
	// Stderr receives the lines of an in-process wait (nil: silent);
	// WaitNoticeFirst delays the first one (0: the WaitNoticeFirst const).
	Stderr          io.Writer
	WaitNoticeFirst time.Duration
	// LeaseWait bounds the wait for another owner's lease (0: drainLeaseWait).
	LeaseWait time.Duration
}

// sleepOrCtxDone sleeps for d, or returns false early if ctx is done first.
// The child's own default copy of the root body (timer + ctx.Done()
// select), used only when GateParams.SleepOrCtxDone is nil — no root path
// relies on it because the root wrapper always passes the closure.
func sleepOrCtxDone(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// (p GateParams) sleep dispatches to the root-provided sleep when present,
// falling back to the child's verbatim copy above.
func (p GateParams) sleep(ctx context.Context, d time.Duration) bool {
	if p.SleepOrCtxDone != nil {
		return p.SleepOrCtxDone(ctx, d)
	}
	return sleepOrCtxDone(ctx, d)
}

// subAgentToolNames lists every tool name that the default `rush run`
// sub-agent ban strips from the coder agent's AllowedTools. Split out so
// callers that want to restore a subset (see the smart+worker bypass in
// RunNonInteractive) can strip everything EXCEPT that subset instead of
// duplicating the loop in DisableSubAgentToolsInConfig. The root carries a
// root-local unexported copy (internal/app/app_run_setup.go) and hands a
// fresh copy through GateParams.SubAgentToolNames; drift is guarded by
// run_subagent_bypass_test.go, not by a shim.
var subAgentToolNames = []string{"agent", "agentic_fetch"}

// DisableSubAgentToolsInConfig drops the sub-agent tool names from the
// coder agent's AllowedTools list in the in-memory config. Used by
// RunNonInteractive when overrides.DisableSubAgents (`rush run --agents
// single`, or the implicit default when --agents is unset) is set.
// Mutation does not touch the on-disk config and only outlives this
// process if a future caller reloads the in-memory config from disk —
// `rush run` exits immediately after the agent turn so this is moot in
// practice.
//
// Fork patch (orchestrator UX): see CHANGELOG.fork.md (Section 4.J).
func DisableSubAgentToolsInConfig(p GateParams) {
	DisableToolsInConfig(p, p.SubAgentToolNames())
}

// DisableToolsInConfig drops exactly the named tools from the coder
// agent's AllowedTools list in the in-memory config. Extracted so the
// smart+worker bypass (see ShouldBypassSubAgentBan) can restore just the
// `agent` tool while keeping `agentic_fetch` stripped, without
// duplicating the filter loop.
//
// Reads the currently-published config via Config() (read-only, per its
// documented contract) to compute the filtered tool list, then applies the
// change through ConfigStore.UpdateAgentAllowedTools, which publishes it as
// a new generation via the copy-on-write path instead of writing directly
// into cfg.Agents[...] on the already-published *Config — see
// UpdateAgentAllowedTools's doc comment for why that in-place write was a
// contract violation (a concurrent reader holding the old *Config would see
// the mutation retroactively).
//
// Fork patch (orchestrator UX, plan phase 2): bypass restores `agent` only.
func DisableToolsInConfig(p GateParams, toolNames []string) {
	cfg := p.Env.Config.Config()
	if cfg == nil {
		return
	}
	coder, ok := cfg.Agents[config.AgentCoder]
	if !ok {
		return
	}
	filtered := coder.AllowedTools[:0:0]
	for _, t := range coder.AllowedTools {
		if slices.Contains(toolNames, t) {
			continue
		}
		filtered = append(filtered, t)
	}
	p.Env.Config.UpdateAgentAllowedTools(config.AgentCoder, filtered)
}

// ShouldBypassSubAgentBan decides whether the `rush run` default
// sub-agent ban (DisableSubAgents) should be bypassed for the `agent`
// tool specifically, restoring it to the coder's AllowedTools even
// though the ban is otherwise in effect.
//
// Fork patch (orchestrator UX, plan phase 2): the orchestrator design (a smart
// parent delegating hands-on work to cheap worker sub-agents) depends on
// the `agent` tool being available. The ban exists to stop an
// unsupervised `rush run` from silently fanning out — but when a Worker
// model is configured, that fan-out IS the point, so the ban would
// otherwise block the very feature it was configured for. This applies
// regardless of whether `--agents single` was passed explicitly or left
// unset: a configured worker means the operator's intent is delegation,
// and `--agents single` alone (with no worker unconfigured to back it)
// is not a strong enough signal to override that.
//
// Bypasses only when ALL of:
//   - role == SelectedModelTypeLarge: the run declared --role smart.
//     --role fast (or worker/reviewer) never bypasses; we don't
//     second-guess an explicit non-smart role choice.
//   - a Worker model slot is configured with a non-empty Model. No
//     worker means there is nothing productive for the `agent` tool to
//     delegate to, so the historical (safe) default — sub-agents off —
//     stands. This is the single most important case: worker NOT
//     configured + role smart + flags unset must keep sub-agents
//     disabled exactly as today.
func ShouldBypassSubAgentBan(role config.SelectedModelType, cfg *config.Config) bool {
	if role != config.SelectedModelTypeSmart {
		return false
	}
	if cfg == nil {
		return false
	}
	workerModelCfg, ok := cfg.Models[config.SelectedModelTypeWorker]
	return ok && workerModelCfg.Model != ""
}

// CaptureReviewBasis snapshots the run's git state before its first turn. It
// returns nil unless the run is a candidate for the reviewer pass at all, so
// every run that will not be reviewed pays nothing and stays byte-identical.
func CaptureReviewBasis(p GateParams, ctx context.Context, role config.SelectedModelType, prompt string, start time.Time) *review.ReviewBasis {
	return review.CaptureReviewBasis(ctx, p.Env.Config.WorkingDir(), ShouldRunReviewerPass(role, p.Env.Config.Config()), prompt, start)
}

// ShouldRunReviewerPass decides whether a finished `rush run` invocation
// should be followed by the automatic reviewer pass: one extra agent turn
// on the same session, driven by the Reviewer model slot, whose own
// response becomes the run's final output (the functional equivalent of
// the operator manually running `rush run --role reviewer --session
// <same-id>` right after the smart run finished).
//
// Fork patch (reviewer pass): fires only when ALL of:
//   - role == SelectedModelTypeSmart: the run declared --role smart.
//     An explicit --role fast/worker/reviewer invocation is never
//     auto-followed by a review — the operator already chose a specific
//     slot on purpose.
//   - a Reviewer model slot is configured with a non-empty Model. No
//     reviewer means the run must behave byte-identically to before the
//     feature existed; unconfiguring the reviewer is the off switch (the
//     same design as the worker bypass above — no flag of its own).
func ShouldRunReviewerPass(role config.SelectedModelType, cfg *config.Config) bool {
	if role != config.SelectedModelTypeSmart {
		return false
	}
	if cfg == nil {
		return false
	}
	reviewerModelCfg, ok := cfg.Models[config.SelectedModelTypeReviewer]
	return ok && reviewerModelCfg.Model != ""
}

// ReviewerOutputLimitWarning returns the one-line run-start warning for a
// reviewer whose OPERATOR-CONFIGURED max_tokens (cfg.Models[
// SelectedModelTypeReviewer].MaxTokens) exceeds the model's catalog
// maximum output — i.e. the value the runtime clamp (agent.
// MaxOutputTokensFor) reduces before every provider request. The clamp is
// the single cap authority: the warning derives the reduced value from the
// SAME function the requests use, so it can only fire when a reduction is
// really happening, and never re-derives the cap itself. Empty when no
// reviewer is configured, no model entry is known, no max_tokens is set,
// or the configured value is already within the cap. Pure read: never
// mutates config.
func ReviewerOutputLimitWarning(cfg *config.Config) string {
	if cfg == nil {
		return ""
	}
	reviewerModelCfg, ok := cfg.Models[config.SelectedModelTypeReviewer]
	if !ok || reviewerModelCfg.Model == "" || reviewerModelCfg.MaxTokens <= 0 {
		return ""
	}
	providerCfg, ok := cfg.Providers.Get(reviewerModelCfg.Provider)
	if !ok {
		return ""
	}
	var entry *catwalk.Model
	for i := range providerCfg.Models {
		if providerCfg.Models[i].ID == reviewerModelCfg.Model {
			entry = &providerCfg.Models[i]
			break
		}
	}
	if entry == nil {
		return ""
	}
	limit := agent.MaxOutputTokensFor(*entry, reviewerModelCfg.MaxTokens)
	if limit >= reviewerModelCfg.MaxTokens {
		return ""
	}
	return fmt.Sprintf(
		"rush run: reviewer output limit reduced from %d to %d (the %s/%s catalog maximum output)",
		reviewerModelCfg.MaxTokens, limit, reviewerModelCfg.Provider, reviewerModelCfg.Model)
}

// ReviewerScopeOpenRetries bounds how many times ReviewerPassBlocked
// retries a failed CLIScope read before giving up and defaulting to
// "blocked" (skip the reviewer pass) -- C16 fix: doc sec.3.5 requires a DB
// read error to retry with a pause, never a silent skip on the very first
// error.
const ReviewerScopeOpenRetries = 3

// ReviewerPassBlocked reports whether the automatic reviewer pass must not
// open a new phase on sessionID: it has running work, or owes (Owed), is
// retrying (Paced) or gave up on (Stuck) a reaction turn. Debt the policy
// defers (DrainDeferred: nothing will ever act on it) does not block. Every
// skip is one line on stderr -- the run's own writer (RunRequest.Stderr), never
// the process's -- so a silently missing review is never a mystery.
// A DB read error retries p.ReviewerScopeOpenRetries times (paced by
// p.RetryPause); persistent failure blocks -- running a possibly-conflicting
// reviewer phase while the scope is unknown is the riskier guess.
//
// Only called when every cheap, in-memory gate (ExecuteRun's own error,
// credentials, cancellation, ShouldRunReviewerPass) already passed.
func ReviewerPassBlocked(p GateParams, ctx context.Context, source agent.ReactionDebtSource, sessionID string, stderr io.Writer) bool {
	var lastErr error
	for attempt := 1; attempt <= p.ReviewerScopeOpenRetries; attempt++ {
		state, err := source.CLIScope(ctx, sessionID)
		if err == nil {
			why := ""
			switch {
			case state.WorkOpen:
				why = "it still has running work"
			case state.Drain == agent.DrainOwed:
				why = "it owes a reaction turn"
			case state.Drain == agent.DrainPaced:
				why = "a failed reaction turn is being retried"
			case state.Drain == agent.DrainStuck:
				why = "a notice it stopped reacting to is still pending"
			}
			if why != "" {
				fmt.Fprintf(stderr, "rush run: reviewer pass skipped for session %q: %s\n", sessionID, why)
				return true
			}
			return false
		}
		lastErr = err
		if errors.Is(err, agent.ErrBatchFactsSourceUnavailable) {
			break
		}
		slog.Warn("reviewer pass: scope check failed; retrying", "session_id", sessionID, "attempt", attempt, "err", err)
		if attempt == p.ReviewerScopeOpenRetries || !p.sleep(ctx, p.RetryPause) {
			break
		}
	}
	fmt.Fprintf(stderr, "rush run: reviewer pass skipped for session %q: its scope could not be read (%v)\n", sessionID, lastErr)
	return true
}

// RunAllowlistSpecFromConfig reads the config-derived restricted-run
// allowlist spec (pre-compilation). Returns an inert spec (Restrict =
// false) when permissions.run is absent or disabled, preserving the
// legacy `rush run` auto-approve-everything behaviour.
func RunAllowlistSpecFromConfig(p *config.Permissions) permission.RunAllowlistSpec {
	spec := permission.RunAllowlistSpec{}
	if p == nil || p.Run == nil {
		return spec
	}
	spec.Restrict = p.Run.Restrict
	// Defensive copies so a later config reload can't mutate the spec
	// we hand to the compiler.
	spec.AllowTools = append(spec.AllowTools, p.Run.AllowTools...)
	spec.AllowBash = append(spec.AllowBash, p.Run.AllowBash...)
	return spec
}

// FsToolsForScope returns the fs_* tool names the compiled scope grants,
// for appending to the restricted-run AllowTools table so a
// "scoped + restricted" run's fs_* calls clear the run gate. The
// presence rules mirror the coordinator's applyCallFolderScope exactly
// (one operation per tool; fs_write appears when create OR overwrite is
// granted, because its per-item check picks the operation by path
// existence), so the permission gate and the actual scoped toolset can
// never disagree. A nil scope grants nothing.
func FsToolsForScope(scope *permission.FolderScope) []string {
	if scope == nil {
		return nil
	}
	return tools.FolderScopeToolNames(*scope)
}

// RefuseForeign reports the WS-1 refusal for a session this process does not
// own (#1142 step C, docs/plans/2026-10-01-shared-data-dir.md §1 table).
//
// resolveSession consults this after every successful Get -- before any write,
// and well before the OS-level session lock, so a foreign `--session <id>`
// produces this refusal rather than an "already in use" raised by another
// checkout's running agent.
//
// The wording (owning root, branch, and the two ways forward) and the typed
// runq.ErrForeignWorkspace wrapper live in agent.ForeignWorkspaceError:
// runOwned's guard refuses with the same sentence for every non-CLI entry
// point, and one builder keeps those two unable to drift.
func RefuseForeign(sess core.Session) error {
	return agent.ForeignWorkspaceError(sess)
}

// Owns reports whether this process may drive sess (WS-1, #1142 step C).
// Legacy unbound (”) rows are drivable exactly when the App is a home
// process -- the explicit home flag from config.WorkspaceHome(), never a
// derivation from the workspace root (which is non-empty for every git
// checkout and would otherwise refuse the whole pre-WS-1 history).
func Owns(sess core.Session, workspaceRoot string, home bool) bool {
	return core.Owns(sess.WorkspaceRoot, workspaceRoot, home)
}

// ResolveSession resolves which session to use for a non-interactive run
// If continueSessionID is set, it looks up that session by ID
// If useLast is set, it returns the most recently updated top-level session
// Otherwise, it creates a new session
func ResolveSession(p GateParams, ctx context.Context, continueSessionID string, useLast bool) (core.Session, error) {
	origin := sessionprompt.CallOriginFrom(ctx)
	switch {
	case continueSessionID != "":
		if p.Env.Sessions().IsAgentToolSession(continueSessionID) {
			return core.Session{}, fmt.Errorf("cannot continue an agent tool session: %s", continueSessionID)
		}
		sess, err := p.Env.Sessions().Get(ctx, continueSessionID)
		if err == nil {
			return appbatch.ValidateResolvedSession(sess, continueSessionID, p.Env.WorkspaceRoot, p.Env.ProcessHome())
		}
		// Get-or-create semantics: --session <id> with an unknown id creates
		// a brand-new top-level session with that exact id. Lets CI / scripts
		// pick a deterministic key (e.g. an issue number) and re-run idempotently.
		var created core.Session
		var createErr error
		if oc, ok := p.Env.Sessions().(core.OriginCreator); ok {
			created, createErr = oc.CreateWithIDAndOrigin(ctx, continueSessionID, continueSessionID, origin)
		} else {
			// Test fakes implementing core.Service without the
			// OriginCreator seam keep the legacy behaviour.
			created, createErr = p.Env.Sessions().CreateWithID(ctx, continueSessionID, continueSessionID)
		}
		if createErr == nil {
			slog.Info("Created session on demand from --session id", "session_id", created.ID)
			return created, nil
		}
		// Session-creation race (task #605): several `rush run --session
		// <id>` processes can all miss the Get above for an id that has
		// NEVER existed before (first use of that id) and then all race
		// CreateWithID's INSERT. SQLite's own single-writer serialization
		// still guarantees exactly one INSERT wins — the losers get back a
		// PRIMARY KEY/UNIQUE constraint violation on sessions.id, e.g.
		// "constraint failed: UNIQUE constraint failed: sessions.id
		// (1555)". Before this fix that raw driver error propagated
		// straight to the operator/orchestrator instead of the friendly
		// "session busy, use `sessions inject`" message the already-exists
		// race already gets (see sessionBusyGuidance in app_run_errors.go)
		// — an orchestrator parsing stderr would misclassify a transient,
		// retryable race as a permanent failure.
		//
		// Fix: re-Get once. By the time our own INSERT has been rejected
		// by the UNIQUE/PRIMARY KEY index, the winner's INSERT has
		// necessarily already committed (SQLite's single-writer model
		// serializes the two transactions; ours only sees the conflict
		// because theirs finished first) — so the row is guaranteed to be
		// there for a losing process to attach to. Re-Get is the shape
		// that reuses ALL of the existing, tested busy-rejection path:
		// once attached, this losing process proceeds exactly like the
		// already-exists case above, and the pre-existing OS-level
		// session lock (internal/agent/agent_run.go, checked once this
		// function returns and AgentCoordinator.Run acquires it) is what
		// actually produces the clean "session busy" guidance — no new
		// error-classification branch or wrapping needed here.
		//
		// This intentionally only swallows the constraint violation for
		// THIS table+column (sessions.id) via review.IsSessionsIDConstraintError
		// below, not any database error: a genuinely broken DB (disk
		// full, corruption, permission denied) must still surface as-is
		// rather than being silently retried into a confusing "not
		// found" on the follow-up Get.
		if review.IsSessionsIDConstraintError(createErr) {
			if sess, getErr := p.Env.Sessions().Get(ctx, continueSessionID); getErr == nil {
				// The winner of the create race may have bound the row to its
				// own workspace: same ownership check as the first Get.
				sess, err := appbatch.ValidateResolvedSession(sess, continueSessionID, p.Env.WorkspaceRoot, p.Env.ProcessHome())
				if err == nil {
					slog.Info("Session creation raced another process; attached to the winner's row",
						"session_id", continueSessionID)
				}
				return sess, err
			}
			// The re-Get failed too (extremely unlikely — the row that
			// caused our constraint violation vanished again, e.g. a
			// concurrent `sessions kill`/delete). Fall through to the
			// original wrapped error below rather than hiding the
			// surprise.
		}
		return core.Session{}, fmt.Errorf("session %q not found and could not be created: %w", continueSessionID, createErr)

	case useLast:
		sess, err := p.Env.Sessions().GetLast(ctx)
		if treestore.IsUnreadable(err) {
			return core.Session{}, fmt.Errorf("cannot tell which session is the last: %w", err)
		}
		if err != nil {
			return core.Session{}, fmt.Errorf("no sessions found to continue")
		}
		return sess, nil

	default:
		if oc, ok := p.Env.Sessions().(core.OriginCreator); ok {
			return oc.CreateWithOrigin(ctx, agent.DefaultSessionName, origin)
		}
		return p.Env.Sessions().Create(ctx, agent.DefaultSessionName)
	}
}

// ResolveRunSession resolves the session of one ExecuteRun. A `rush run` loop's
// Drain iteration (drainTurn) continues the session its first turn already
// resolved and claimed: it is read back as is, without the "cannot continue a
// child session" refusal, which guards only what an operator may start.
func ResolveRunSession(p GateParams, ctx context.Context, drainTurn bool, continueSessionID string, useLast bool) (core.Session, error) {
	if drainTurn && continueSessionID != "" {
		return p.Env.Sessions().Get(ctx, continueSessionID)
	}
	return ResolveSession(p, ctx, continueSessionID, useLast)
}

const (
	drainPendingMaxAttempts = 3
	drainLeasePoll          = 500 * time.Millisecond
	// One TTL frees a dead owner's row; a live owner keeps renewing, and the
	// run then fails instead of waiting out its whole deadline.
	drainLeaseWait = runq.RunQueueLeaseTTL + 15*time.Second
)

// DrainPendingBeforeRun executes outstanding durable rows before the new turn.
func DrainPendingBeforeRun(p GateParams, ctx context.Context, sessionID string) error {
	if p.Env.Pump() == nil || p.Env.Sessions() == nil {
		return nil
	}

	leaseWait := WaitNotice{
		Out: p.Stderr, SessionID: sessionID, First: p.WaitNoticeFirst,
		What: "another owner's lease on pending durable work to end",
	}
	var leaseDeadline time.Time
	for attempt := 1; attempt <= drainPendingMaxAttempts; {
		outstanding, err := p.Env.Sessions().HasOutstandingRunQueueEntriesForSession(ctx, sessionID)
		if err != nil {
			return fmt.Errorf("run: failed to check pending durable work before the turn: %w", err)
		}
		if !outstanding {
			leaseWait.End(nil)
			return nil
		}
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("run: canceled before pending durable work drained: %w", err)
		}

		// A dead owner's lapsed lease must not depend on the pump's tick
		// having run first: the drain only executes 'pending' rows.
		if err := p.Env.Pump().RecoverExpiredLeases(ctx); err != nil {
			slog.Warn("run: failed to recover expired run-queue leases", "session_id", sessionID, "err", err)
		}

		slog.Info("run: executing pending durable work for this session before the new turn", "session_id", sessionID)
		result, drainErr := p.Env.Pump().DrainSessionNow(ctx, sessionID)
		if p.AfterDrainAttempt != nil {
			p.AfterDrainAttempt(sessionID)
		}

		// A lease not yet lapsed: its owner is live, or died within one TTL.
		// Wait for it to finish or lapse; this spends no attempt.
		if errors.Is(drainErr, runq.ErrOutstandingRunQueueEntry) {
			if leaseDeadline.IsZero() {
				leaseDeadline = time.Now().Add(cmp.Or(p.LeaseWait, drainLeaseWait))
			}
			if time.Now().Before(leaseDeadline) {
				leaseWait.Tick()
				select {
				case <-ctx.Done():
					leaseWait.End(ctx.Err())
					return fmt.Errorf("run: canceled while waiting for pending durable work: %w", ctx.Err())
				case <-time.After(drainLeasePoll):
				}
				continue
			}
			leaseWait.End(drainErr)
		}

		localBusy := p.Env.Coord() != nil && p.Env.Coord().IsSessionBusy(sessionID)
		if drainErr != nil {
			contention := errors.Is(drainErr, core.ErrCallQueuedNotExecuted) || errors.Is(drainErr, runq.ErrDrainIncomplete)
			if !contention {
				return fmt.Errorf("run: pending durable work drain incomplete (%s): %w", result, drainErr)
			}
		}

		if localBusy {
			if err := WaitLocalOwnerReleased(p, ctx, sessionID); err != nil {
				return fmt.Errorf("run: canceled while waiting for the current session owner: %w", err)
			}
		}

		outstanding, err = p.Env.Sessions().HasOutstandingRunQueueEntriesForSession(ctx, sessionID)
		if err != nil {
			return fmt.Errorf("run: failed to recheck pending durable work after drain: %w", err)
		}
		if !outstanding {
			if drainErr != nil {
				return fmt.Errorf("run: pending durable work drain incomplete (%s): %w", result, drainErr)
			}
			slog.Info("run: pending durable work drained", "session_id", sessionID, "result", result)
			return nil
		}
		if attempt == drainPendingMaxAttempts {
			break
		}
		if !localBusy {
			timer := time.NewTimer(time.Duration(attempt) * 100 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return fmt.Errorf("run: canceled while waiting for pending durable work: %w", ctx.Err())
			case <-timer.C:
			}
		}
		attempt++
	}
	return fmt.Errorf("run: pending durable work remains after %d drain attempts", drainPendingMaxAttempts)
}

// WaitNoticeFirst is how long an in-process wait stays silent before its first
// stderr line; the gap then doubles, up to 20 times this.
const WaitNoticeFirst = 30 * time.Second

// WaitNotice reports a wait that would otherwise be silent. It never ends or
// shortens the wait.
type WaitNotice struct {
	Out       io.Writer // nil: silent
	SessionID string
	What      string           // completes "waiting ... for <What>"
	First     time.Duration    // 0: WaitNoticeFirst
	Now       func() time.Time // nil: time.Now

	since, next time.Time
	gap         time.Duration
	printed     bool
}

func (n *WaitNotice) now() time.Time {
	if n.Now != nil {
		return n.Now()
	}
	return time.Now()
}

// Tick is called on every poll of the wait; the first call starts its clock.
func (n *WaitNotice) Tick() {
	if n.Out == nil {
		return
	}
	first := n.First
	if first <= 0 {
		first = WaitNoticeFirst
	}
	now := n.now()
	if n.since.IsZero() {
		n.since, n.next, n.gap = now, now.Add(first), first
		return
	}
	if now.Before(n.next) {
		return
	}
	fmt.Fprintf(n.Out, "rush run: session %q: still waiting after %s for %s\n",
		n.SessionID, now.Sub(n.since).Round(time.Second), n.What)
	n.printed = true
	n.gap = min(2*n.gap, 20*first)
	n.next = now.Add(n.gap)
}

// End closes the wait, with one line if Tick printed any; the next Tick starts
// a new one. A non-nil cause means the wait was abandoned.
func (n *WaitNotice) End(cause error) {
	if n.printed {
		waited := n.now().Sub(n.since).Round(time.Second)
		if cause == nil {
			fmt.Fprintf(n.Out, "rush run: session %q: done waiting after %s for %s\n", n.SessionID, waited, n.What)
		} else {
			fmt.Fprintf(n.Out, "rush run: session %q: stopped waiting after %s for %s (%v)\n", n.SessionID, waited, n.What, cause)
		}
	}
	n.since, n.printed = time.Time{}, false
}

// WaitLocalOwnerReleased waits until this process no longer owns the session.
func WaitLocalOwnerReleased(p GateParams, ctx context.Context, sessionID string) error {
	if p.Env.Coord() == nil || !p.Env.Coord().IsSessionBusy(sessionID) {
		return nil
	}
	slog.Info("run: waiting for this process's current turn on the session to finish", "session_id", sessionID)
	notice := WaitNotice{
		Out: p.Stderr, SessionID: sessionID, First: p.WaitNoticeFirst,
		What: "another turn of this process to release the session",
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for p.Env.Coord().IsSessionBusy(sessionID) {
		notice.Tick()
		select {
		case <-ctx.Done():
			notice.End(ctx.Err())
			return ctx.Err()
		case <-ticker.C:
		}
	}
	notice.End(nil)
	return nil
}

// ResolveWriteScope merges the config write-scope globs
// (permissions.run.write_paths / write_deny_paths) with this invocation's
// overrides and compiles them against root. A nil scope means unrestricted.
func ResolveWriteScope(perms *config.Permissions, overrides RunOverrides, root string) (*writescope.Scope, error) {
	var cfgScope, cfgDeny []string
	if perms != nil && perms.Run != nil {
		cfgScope = perms.Run.WritePaths
		cfgDeny = perms.Run.WriteDenyPaths
	}
	if err := writescope.ValidateGlobs(cfgScope, "permissions.run.write_paths"); err != nil {
		return nil, err
	}
	if err := writescope.ValidateGlobs(cfgDeny, "permissions.run.write_deny_paths"); err != nil {
		return nil, err
	}
	if err := writescope.ValidateGlobs(overrides.WriteScope, "--write-scope"); err != nil {
		return nil, err
	}
	if err := writescope.ValidateGlobs(overrides.WriteDeny, "--write-deny"); err != nil {
		return nil, err
	}
	allow := append(append([]string{}, cfgScope...), overrides.WriteScope...)
	deny := append(append([]string{}, cfgDeny...), overrides.WriteDeny...)
	if len(allow) == 0 && len(deny) == 0 {
		return nil, nil
	}
	return writescope.Compile(root, allow, deny)
}
