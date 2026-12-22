package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchlife"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/app/appbatch"
	"github.com/PHPCraftdream/rush/internal/app/apprun"
	"github.com/PHPCraftdream/rush/internal/app/apprun/review"
	"github.com/PHPCraftdream/rush/internal/config"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/charmbracelet/x/ansi"
)

const cleanupTimeout = 2 * time.Second

// ExecuteRun computes a single agent turn and returns the result envelope
// without rendering it (see RunMode for the output shapes that shape the
// streaming behaviour). Streaming output goes to req.Stdout, diagnostics to
// req.Stderr; nil falls back to io.Discard. For RunModeJSON the caller is
// responsible for encoding the returned *RunResult.
func executeRun(env RunEnv, ctx context.Context, req RunRequest) (result *RunResult, runErr error) {
	runCtx := ctx
	sessionID := req.ContinueSessionID
	defer func() {
		result, runErr = classifyRunTimeout(runCtx, result, runErr, sessionID, runRoleName(req.Overrides))
	}()
	mode := req.Mode
	continueSessionID := req.ContinueSessionID
	useLast := req.UseLast
	overrides := req.Overrides
	systemPrompt := overrides.SystemPrompt
	prompt := req.Prompt
	slog.Info("Running in non-interactive mode")

	ctx, cancel, setup, err := prepareExecuteRun(env, ctx, req)
	if err != nil {
		return nil, err
	}
	defer cancel()
	// R12-H2 §1.2: the OUTER release of the SDK invocation's Call owner —
	// released when the invocation finishes (setup failures already rolled
	// back inside prepareExecuteRun). Only this owner releases; root and
	// execution owners are independent.
	defer func() {
		if setup.callBindingRelease != nil {
			setup.callBindingRelease()
		}
	}()
	stdout := setup.stdout
	stderr := setup.stderr
	// RUSH-GUARD-REVIEW defect 2 (i): fail visibly at run start, not only
	// when the reviewer pass errors out at run end.
	if warning := apprun.ReviewerOutputLimitWarning(env.Config.Config()); warning != "" {
		fmt.Fprintln(stderr, warning)
	}
	credsRunner := setup.credsRunner
	smartOverride := setup.smartOverride
	fastOverride := setup.fastOverride
	modelOverrideRequested := setup.modelOverrideRequested
	stopSpinner := setup.stopSpinner
	stderrTTY := setup.stderrTTY
	progress := setup.progress
	runSpec := setup.runSpec
	folderScopeSpec := setup.folderScopeSpec
	failIfSessionBusy := setup.failIfSessionBusy

	defer stopSpinner()

	sess, err := apprun.ResolveRunSession(runGateParams(env), ctx, req.MutationFree(), continueSessionID, useLast)
	if err != nil {
		return nil, fmt.Errorf("failed to create session for non-interactive mode: %w", err)
	}
	sessionID = sess.ID
	if setup.callOpts == nil {
		return nil, errors.New("agent depth call options unavailable")
	}
	depth, depthErr := agent.PersistSessionAgentDepth(ctx, env.Sessions(), sess.ID, setup.callOpts.MaxAgentDepth)
	if depthErr != nil {
		return nil, fmt.Errorf("resolve session agent depth: %w", depthErr)
	}
	setup.callOpts.MaxAgentDepth = depth
	setup.callOpts.AgentDepthSet = true
	ctx = agent.WithCallOptions(ctx, setup.callOpts)
	controls := req.LoopControls()
	if controls.OnSessionResolved != nil {
		if err := controls.OnSessionResolved(sess.ID); err != nil {
			return nil, err
		}
	}

	// Durable work accepted earlier for this session runs FIRST (FIFO), in
	// this call, before our own turn. Otherwise this process's own pump
	// admits it concurrently, our turn queues behind it and exits "queued",
	// and that exit cancels the pump's turn — a self-perpetuating hang
	// (2026-09-23, five sessions after a --timeout). Fail-fast callers keep
	// their immediate-busy contract.
	if !failIfSessionBusy {
		if err := apprun.DrainPendingBeforeRun(waitingGateParams(env, stderr), ctx, sess.ID); err != nil {
			return nil, err
		}
	}

	// FailIfSessionBusy (sdk.Client.Run/RunWithCredentials): reject the
	// request when the session already has an in-process owner, instead
	// of silently queueing behind it. Opt-in on purpose: `rush run` and
	// the web server keep their intentional queueing behaviour.
	//
	// This pre-check is only the FAST path — it avoids spawning a turn
	// goroutine in the common already-busy case. It cannot close the
	// check-then-act window by itself: for FailIfSessionBusy callers the
	// atomic mailbox reservation immediately below both decides admission
	// and carries the ownership era into the turn; for queueing callers the
	// contract is still enforced at the session's mailbox reservation inside
	// sessionAgent.Run (mailbox.submit), whose single check-and-set returns
	// without queueing for such a call, so sessionAgent.Run reports
	// ErrSessionBusy (R1-4).
	if failIfSessionBusy && env.Coord().IsSessionBusy(sess.ID) {
		slog.Warn("Run rejected: session already has an in-process owner", "session_id", sess.ID)
		return nil, fmt.Errorf("session %q is already processing another request: %w", sess.ID, agent.ErrSessionBusy)
	}

	// R2-1/R2-3 (round-2 SDK review): for fail-fast callers claim the
	// session's mailbox ownership ATOMICALLY right here — before ANY
	// per-run mutation below (system prompt, reasoning effort, auto-approve,
	// the per-session permission policy, cancel flag, budget, ended_reason,
	// title). The old shape mutated shared session state first and let the
	// real admission decision happen much later, deep inside mailbox.submit
	// (sessionAgent.Run): two simultaneous FailIfSessionBusy callers on one
	// idle session both passed the fast-path check above, both mutated
	// shared state, and the eventual loser's deferred
	// ClearSessionRunAllowlist then deleted the WINNER's armed policy
	// (R2-1), while a caller that was about to be rejected could rewrite
	// the running session's prompt, budget or title before learning it had
	// lost (R2-3). ReserveExclusive is the same atomic mbIdle->mbOwned
	// check-and-set mailbox.submit performs, reused per the review's
	// recommendation ("Move atomic run admission ahead of side effects.
	// This can also provide the owner token needed to solve R2-1
	// cleanly").
	//
	// FailIfSessionBusy == false (`rush run`, the web server) keeps the
	// intentional queueing contract untouched (R1-4): no reservation is
	// attempted, the mutations below run at queue time exactly as before,
	// and mailbox.submit decides ownership/queueing when the turn
	// goroutine reaches it.
	var (
		reservedEpoch   uint64
		reservedCancel  context.CancelFunc
		reservedHandoff atomic.Bool
		// reservedHold is the holdCtx returned by ReserveExclusive
		// (context.WithCancel-derived); Cancel(sessionID)/CancelAll landing
		// during the hold cancels it via the session mailbox.
		reservedHold context.Context
	)
	if failIfSessionBusy {
		holdCtx, epoch, cancel, ok := env.Coord().ReserveExclusive(ctx, sess.ID)
		if !ok {
			slog.Warn("Run rejected: session already has an in-process owner (atomic reservation)", "session_id", sess.ID)
			return nil, fmt.Errorf("session %q is already processing another request: %w", sess.ID, agent.ErrSessionBusy)
		}
		reservedEpoch = epoch
		reservedCancel = cancel
		reservedHold = holdCtx
		// Ownership continues into the turn: the token makes sessionAgent.Run
		// CONTINUE this era (the same rebindDispatcher mechanism /compact and
		// rerun already use) instead of racing a fresh submit() that would
		// find the mailbox owned by this very caller. onHandoff disarms the
		// bail-out release below exactly when the turn takes over:
		// ExecuteRun can return on cancellation while the turn goroutine is
		// still running, so a blind release defer would end a live era under
		// a running turn. Every error return BETWEEN here and the handoff
		// (UpdateSystemPrompt and friends) releases via this defer instead.
		ctx = agent.WithReservedOwnership(ctx, sess.ID, reservedEpoch, reservedCancel, func() {
			reservedHandoff.Store(true)
		})
		defer func() {
			if !reservedHandoff.Load() {
				env.Coord().ReleaseExclusive(sess.ID, reservedEpoch, reservedCancel)
			}
		}()
	}

	// R3-3: mutCtx governs every pre-handoff session mutation below. On
	// the reserved path it is reservedHold, the context ReserveExclusive
	// derives via context.WithCancel and wires into the mailbox as the
	// era's cancel target, so a Cancel(sessionID)/CancelAll landing during
	// the hold window cancels it while caller-ctx cancellation still
	// propagates (it derives from ctx). Previously ExecuteRun discarded
	// holdCtx, so mailbox-directed cancellation in this window fired a
	// placeholder nobody observed and the mutations and turn proceeded
	// anyway. After the handoff holdCtx is intentionally dead
	// (RunWithReservedOwnership / the pre-reserved-ownership path fires it
	// once the turn's own cancel is live), so the turn goroutine and
	// everything downstream keeps the original ctx.
	mutCtx := ctx
	if reservedHold != nil {
		mutCtx = reservedHold
	}

	// checkHoldCanceled is checked before every pre-handoff mutation block
	// and immediately before the handoff, so a canceled hold bails out
	// through the armed ReleaseExclusive defer without mutating session
	// state or starting a turn.
	//
	// F6 (2026-09-01 SDK review): admissionAborted records that a
	// bail-out actually fired. The ended_reason and on-finish-hook
	// defers below are registered before the LAST gate and write
	// through Background-derived contexts on purpose (a started run's
	// cleanup must complete even when its own ctx is already gone), so
	// ctx cancellation cannot stop them in the window where the whole
	// run never started; they check this flag instead. A plain bool is
	// enough: every checkHoldCanceled call site and both defers run on
	// ExecuteRun's goroutine.
	admissionAborted := false
	checkHoldCanceled := func() error {
		if reservedHold == nil {
			return nil
		}
		err := reservedHold.Err()
		if err == nil {
			return nil
		}
		admissionAborted = true
		slog.Warn("Run abandoned: cancellation landed during admission hold", "session_id", sess.ID, "err", err)
		return fmt.Errorf("session %q canceled during run admission: %w", sess.ID, err)
	}

	if continueSessionID != "" || useLast {
		slog.Info("Continuing session for non-interactive run", "session_id", sess.ID)
	} else {
		slog.Info("Created session for non-interactive run", "session_id", sess.ID)
	}

	// Persist the requested system prompt for this session. Coordinator's
	// resolveSessionSystemPrompt will pick it up on the next Run(); leaving
	// systemPrompt empty preserves whatever was previously stored (or causes
	// the default prompt to be built and stored on first run).
	if err := checkHoldCanceled(); err != nil {
		return nil, err
	}
	// A follow-up turn (req.mutationFree: a Drain, the reviewer pass) is
	// mutation-free: the invocation's own setup -- system prompt, reasoning
	// effort, model slots, cancel flag, budget, ended_reason, title -- ran once
	// with the first turn (R2C-7).
	if systemPrompt != "" && !req.MutationFree() {
		if err := env.Sessions().UpdateSystemPrompt(mutCtx, sess.ID, systemPrompt); err != nil {
			return nil, fmt.Errorf("failed to set system prompt for session: %w", err)
		}
	}

	// Automatically approve all permission requests for this non-interactive
	// session.
	// checkHoldCanceled guards both calls below: they have no ctx parameter
	// to carry cancellation, so the hold check is the only gate.
	if err := checkHoldCanceled(); err != nil {
		return nil, err
	}
	env.Perms().AutoApproveSession(sess.ID)

	// Fork patch (run allowlist): the spec merge moved above the
	// per-call CallOptions (T10 — the folder scope's KeepCommandTools
	// decision and the fs_* AllowTools append derive from it). What
	// remains here is the compile and the session/ctx wiring below.
	// Only affects the auto-approve path exercised above; interactive
	// sessions never run this code. R2-1's epoch binding has been
	// superseded by the per-call binding (R3-4), which covers the
	// reserved path too: the reserved call also carries its policy and
	// arms it at turn start.
	compiled, allowErr := permission.BuildRunAllowlist(runSpec)
	if allowErr != nil {
		slog.Warn("Restricted-run allowlist has invalid patterns (skipping them)", "err", allowErr)
	}
	// F2: pin THIS run's compiled policy as the session baseline. It was
	// once the mechanism that kept a durably restarted turn restricted, but
	// it is now a DEMOTED legacy-row fallback: the durable run queue
	// persists each call's own policy spec (WithRunAllowlistSpec below) and
	// the pump recompiles and re-arms it per call, keyed by LogicalCallID —
	// Request consults the per-call entry first — so the baseline no longer
	// governs any NEW row. It now only judges turns rebuilt from rows
	// persisted before the spec field existed (no spec in their JSON), for
	// which nothing better can be reconstructed in-process. Residual: after
	// a real process restart even the in-memory baseline is gone, and a
	// legacy row then falls to the unrestricted process-wide gate — an
	// accepted, documented migration-window behavior that any re-run
	// through ExecuteRun heals. Never cleared on run end — a later run on
	// the same session re-arms it.
	if mgr, ok := env.Perms().(permission.SessionRunAllowlistBaselineManager); ok {
		mgr.SetSessionRunAllowlistBaseline(sess.ID, compiled)
	}
	// R2-1: the unconditional process-wide SetRunAllowlist write is GONE
	// from this path.
	//
	// R3-4: the compiled policy is no longer armed here at call time —
	// that write raced the mailbox: a queued (FailIfSessionBusy=false)
	// call overwrote the ACTIVE owner's entry at queue time and its
	// front-end defer cleared the only entry before the queued turn ever
	// ran, and even the reserved path's entry armed before the turn
	// goroutine had been admitted by the mailbox. The policy now travels
	// with the call (agent.WithRunAllowlist below, stamped onto
	// SessionAgentCall by buildCall/runInternal) and the turn loop arms it
	// — bound to the call's LogicalCallID — only when the call actually
	// becomes the active turn, for BOTH the reserved and the legacy
	// queueing path, and clears it with that same call id at loop end.
	// FailIfSessionBusy==false keeps the queueing contract (R1-4)
	// untouched: queueing no longer has ANY global side effect at call
	// time.
	ctx = agent.WithRunAllowlist(ctx, &compiled)
	// R4-1/R4-2/R4-3: the UNCOMPILED spec travels with the call too, so it
	// is serialized onto any durable run-queue row this call produces
	// (ToSessionAgentCallData). The pump rebuilds the call, recompiles the
	// spec, and arms the restarted turn's OWN policy keyed by its
	// LogicalCallID — replacing the per-session baseline below as the
	// mechanism that keeps a durable restart restricted.
	ctx = agent.WithRunAllowlistSpec(ctx, &runSpec)

	// T12: the folder-scope spec travels with the call too, so it is
	// serialized onto any durable run-queue row this call produces
	// (ToSessionAgentCallData). The pump rebuilds the call, recompiles
	// the spec, and rebinds the restarted turn's scoped filesystem
	// toolset — without this, a durably-restarted scoped call would
	// silently come back with the shared unscoped toolset.
	if folderScopeSpec != nil {
		ctx = agent.WithFolderScopeSpec(ctx, folderScopeSpec)
	}

	// Fork patch: batch 8/30 + peak-hours bypass (R1-1). This run's
	// timeout-extension policy, cost/token caps and peak-hours bypass now
	// travel in callOpts (WithCallOptions above) and are consumed per call
	// by runInternal/agent_turn — the former SetAgentTimeoutOptions /
	// SetRunLimits / SetAllowPeakHours calls wrote coordinator-wide state
	// that a concurrent run could overwrite before this run's turn read
	// it.

	// Fork patch: batch 30 — clear stale cancel flag.
	if err := checkHoldCanceled(); err != nil {
		return nil, err
	}
	// #1101: the invocation's preparatory session writes (the one-shot
	// cancel flag, the operator-visible budget, ended_reason) run at
	// ADMISSION, not before it: runOwned invokes the callback once the
	// mailbox and the inter-process session lock are ours, so a first turn
	// refused by another process's lock leaves the owner's unread cancel,
	// budget and ended_reason untouched. A follow-up turn (mutationFree)
	// is setup-free, as before.
	if !req.MutationFree() {
		sessID := sess.ID
		providerIntent := setup.providerIntent
		customFenceEnabled := setup.callBindingRelease != nil
		var requirement *session.SessionExecutionRequirement
		if setup.callOpts != nil && setup.callOpts.Requirement != nil {
			requirementCopy := *setup.callOpts.Requirement
			requirement = &requirementCopy
		}
		ctx = batchlife.WithExecutionProviderIntent(ctx, sessID, batchlife.ExecutionProviderIntent(providerIntent))
		ctx = agent.WithAdmissionSetup(ctx, func(actx context.Context) error {
			if err := appbatch.PersistSessionExecutionIntent(actx, env.Sessions(), sessID, providerIntent, requirement, customFenceEnabled); err != nil {
				return err
			}
			prepareAdmittedRun(env, actx, sessID, overrides)
			return nil
		})
	}

	// Fork patch (operator UX): auto-title from first user prompt. If the
	// session title is empty or "Untitled Session", set it to the first 60
	// chars of the user prompt. Makes `sessions list` immediately useful
	// without requiring the orchestrator to pass a title.
	if prompt != "" && (sess.Title == "" || sess.Title == "Untitled Session" || sess.Title == sess.ID) {
		autoTitle := prompt
		if len(autoTitle) > 60 {
			autoTitle = autoTitle[:60] + "…"
		}
		// Strip newlines so it fits in one line in `sessions list`.
		autoTitle = strings.Map(func(r rune) rune {
			if r == '\n' || r == '\r' {
				return ' '
			}
			return r
		}, autoTitle)
		if err := env.Sessions().Rename(mutCtx, sess.ID, autoTitle); err != nil {
			slog.Warn("Failed to auto-title session", "session_id", sess.ID, "err", err)
		}
	}

	// Fork patch: batch 24 — on-finish hook support. Captures run
	// metadata as it becomes available and executes the hook on return.
	var (
		hookExitReason string
		hookCost       float64
		hookTokens     int64
	)
	runStart := time.Now()
	tokensBefore := sess.PromptTokens + sess.CompletionTokens
	// #1130: the window is the SUBTREE spend (delegation children included),
	// not the root row's own ledger. A failed read makes the window UNKNOWN
	// (costBeforeKnown): the hook and the envelope then report ZERO instead
	// of the whole history — still under-reporting, not inventing a number.
	costBefore, costBeforeErr := env.Sessions().SubtreeSpent(ctx, sess.ID)
	if costBeforeErr != nil {
		costBefore = 0
	}
	costBeforeKnown := costBeforeErr == nil

	// Fork patch (operator UX): persist ended_reason when the run finishes.
	// hookExitReason is always set before return, so this defer fires after it.
	//
	// A-2 (task #779): these defers deliberately use context.Background()
	// rather than the run's own ctx -- by the time they fire, ctx is
	// already cancelled (cancel() above, or a --timeout/interrupt), so
	// reusing it would make the write fail instantly every time, silently
	// dropping ended_reason/usage bookkeeping on every cancelled run. But
	// an unbounded Background() context can block for the full SQLite
	// busy_timeout (30s, see internal/db/connect.go's pragma map) waiting
	// on a lock -- to the user, who already has their result printed, that
	// looks like a hang. cleanupTimeout gives these best-effort writes a
	// short budget of their own: long enough to clear an ordinary,
	// momentary busy_timeout contention window, short enough that a
	// genuinely stuck writer can't reproduce the 30s freeze this fixes.
	defer func() {
		if admissionAborted {
			slog.Info("Skipping ended_reason write: the run never started (canceled during admission)", "session_id", sess.ID)
			return
		}
		if controls.LoopTurn {
			// The `rush run` loop's exit is the only writer for its turns: the
			// column stays empty while the run is in progress (R8A-1).
			return
		}
		if req.MutationFree() && (agent.IsDrainNotAttempted(runErr) || errors.Is(runErr, ErrRunQueued) || turnRefusedByOwner(runErr)) {
			// A follow-up turn that ran nothing (a Drain refused, or queued
			// behind another owner; a reviewer turn refused by the lock holder)
			// must not rewrite how the session's run ended.
			return
		}
		reason := hookExitReason
		if reason == "" {
			reason = "done"
		}
		// Same retry contract as the loop's persistEndedReason: a one-shot
		// 2s budget was observed dropping the write under concurrent exits.
		if setErr := writeEndedReasonWithRetry(context.Background(), func(ctx context.Context) error {
			return env.Sessions().SetEndedReason(ctx, sess.ID, reason)
		}); setErr != nil {
			slog.Warn("Failed to persist ended_reason", "session_id", sess.ID, "reason", reason, "err", setErr)
		}
	}()
	if overrides.OnFinishHook != "" {
		defer func() {
			if admissionAborted {
				slog.Info("Skipping on-finish hook: the run never started (canceled during admission)", "session_id", sess.ID)
				return
			}
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), cleanupTimeout)
			defer cleanupCancel()
			if freshSess, err := env.Sessions().Get(cleanupCtx, sess.ID); err == nil {
				hookTokens = freshSess.PromptTokens + freshSess.CompletionTokens - tokensBefore
				spentNow, spentErr := env.Sessions().SubtreeSpent(cleanupCtx, sess.ID)
				if spentErr != nil {
					slog.Warn("Failed to refresh session budget for on-finish hook usage", "session_id", sess.ID, "err", spentErr)
				}
				// A failed before- or after-read leaves the window unknown:
				// hookCost stays 0 instead of carrying the whole history (or
				// going negative) (#1130).
				if costBeforeKnown && spentErr == nil {
					hookCost = max(spentNow-costBefore, 0)
				}
			} else {
				slog.Warn("Failed to refresh session for on-finish hook usage", "session_id", sess.ID, "err", err)
			}
			duration := time.Since(runStart)
			runOnFinishHook(overrides.OnFinishHook, sess.ID, hookExitReason, hookCost, hookTokens, duration)
		}()
	}

	defer func() {
		result, runErr = classifyRunTimeout(runCtx, result, runErr, sess.ID, runRoleName(overrides))
		var timeoutErr *RunTimeoutError
		if errors.As(runErr, &timeoutErr) {
			hookExitReason = "timeout"
		}
	}()

	runFn := func(ctx context.Context, sessionID, prompt string) (*fantasy.AgentResult, error) {
		if reservedHold != nil && modelOverrideRequested {
			return env.Coord().RunWithReservedOwnership(ctx, sessionID, prompt,
				reservedEpoch, reservedCancel, func() { reservedHandoff.Store(true) }, smartOverride, fastOverride)
		}
		if modelOverrideRequested {
			return env.Coord().RunWithOverrides(ctx, sessionID, prompt, smartOverride, fastOverride)
		}
		return env.Coord().Run(ctx, sessionID, prompt)
	}
	if credsRunner != nil {
		creds := req.Credentials
		runFn = func(ctx context.Context, sessionID, prompt string) (*fantasy.AgentResult, error) {
			return credsRunner.RunWithCredentials(ctx, sessionID, prompt, creds)
		}
	}
	// Last gate before the turn goroutine launches. A cancel landing in
	// the irreducible window between this check and the turn's mailbox
	// rebind is the accepted design race (identical to the rerun
	// handler's): the turn must not run under holdCtx, since the handoff
	// deliberately retires it.
	if err := checkHoldCanceled(); err != nil {
		hookExitReason = "cancelled"
		return nil, err
	}
	if controls.ReviewerConfig {
		// A Drain after the loop's reviewer turn reacts to that turn's own async
		// work, so it runs as that turn did: reviewer model, sub-agents off.
		runFn, ctx = buildReviewerPassTurn(env, ctx, setup.callOpts)
	}
	// The event loop now lives on RunLoop (apprun/run_loop.go) so
	// it can run twice: once for the primary turn, and — only when the
	// reviewer pass fires — once more for the review turn, whose finish()
	// result becomes this function's return value. The progress-bar/
	// trailing-newline defer below stays registered here (before the
	// first phase) so its LIFO position among this function's defers is
	// unchanged.
	trackChanges := !controls.ReviewerTurn && !controls.DrainTurn && !controls.DeferReviewer
	basis := controls.ReviewBasis
	if basis == nil && trackChanges {
		basis = apprun.CaptureReviewBasis(runGateParams(env), ctx, overrides.ModelRole, prompt, runStart)
	}
	// changed_files envelope fields: capture the pre-run snapshot once, and
	// attach the after-snapshot diff to the final result just before return.
	var changes review.ChangedFilesBaseline
	if trackChanges {
		changes = review.CaptureChangedFilesBaseline(ctx, env.Config.WorkingDir(), basis)
	}
	// C7 (design §3.8): the loop lives in apprun; it is built through the
	// exported construction API instead of a private-field literal.
	loop := apprun.NewRunLoop(apprun.RunConstruction{
		Env:             env,
		Host:            newLoopHost(env),
		Sess:            sess,
		Ctx:             ctx,
		Mode:            mode,
		CaptureResult:   controls.CaptureResult,
		Overrides:       overrides,
		Stdout:          stdout,
		Stderr:          stderr,
		StderrTTY:       stderrTTY,
		Progress:        progress,
		StopSpinner:     stopSpinner,
		RunStart:        runStart,
		TokensBefore:    tokensBefore,
		CostBefore:      costBefore,
		CostBeforeKnown: costBeforeKnown,
		HookExitReason:  &hookExitReason,
	})
	defer func() {
		if progress && stderrTTY {
			_, _ = fmt.Fprintf(stderr, ansi.ResetProgressBar)
		}

		// JSON mode emits its own trailing newline via json.Encoder; the
		// terse/stream modes need a bare \n so a follow-up shell prompt
		// doesn't overwrite the last token.
		if mode != RunModeJSON {
			_, _ = fmt.Fprintln(stdout)
		}
	}()

	if controls.ReviewerTurn {
		if reviewerSessionMode(env.Config.Config()) == "fresh" {
			freshResult, freshErr := runFreshReviewerTurn(env, ctx, sess.ID, basis, controls.ReviewerReport, overrides, failIfSessionBusy, stderr)
			return freshResult, freshErr
		}
		// The loop's own reviewer pass: only the review phase runs, as an
		// ordinary turn (the ctx carries no Drain marker).
		reviewRunFn, reviewCtx := buildReviewerPassTurn(env, ctx, setup.callOpts)
		loop.ResetForReviewerPass(reviewCtx)
		if controls.OnTurnSubmitted != nil {
			controls.OnTurnSubmitted()
		}
		result, resultErr := loop.RunTurnPhase(reviewerTurnPrompt(env, reviewCtx, sess.ID, basis), apprun.TurnRunFunc(reviewRunFn))
		loop.FlushTerseOutput()
		return result, resultErr
	}
	if controls.OnTurnSubmitted != nil {
		controls.OnTurnSubmitted()
	}
	result, resultErr := loop.RunTurnPhase(prompt, runFn)
	// Fork patch (reviewer pass): a CLEAN primary phase (no error — which
	// already excludes failed, canceled, timed-out, max-cost/max-tokens
	// and queued outcomes, since finish() maps every one of those to a
	// non-nil error) on a --role smart run with a Reviewer model
	// configured continues the SAME session with one more turn on the
	// Reviewer model. That turn's own finish() result — envelope,
	// hookExitReason, ended_reason — becomes ExecuteRun's return value;
	// no retry/recovery is attempted if the review turn itself fails.
	//
	// F2 (2026-09-21 weekly audit): a CREDENTIALED run (req.Credentials,
	// sdk.Client.RunWithCredentials) never auto-follows with the review
	// turn. The review turn goes through RunWithOverrides — the GLOBAL
	// config path — so a tenant whose own credential set has no reviewer
	// slot would silently send its session transcript to the operator's
	// globally-configured reviewer provider. Until the reviewer pass
	// participates in the same per-call credential isolation, it is off
	// entirely for credentialed runs.
	// R2-4: the gate refuses to open a new phase for a run the parent
	// canceled — either finish() recorded a committed success that
	// suppressed a cancellation (canceledAfterCommit), or the cancel
	// landed in the window between finish() returning and this check.
	// In both cases the committed primary result is the run's final
	// answer; a review turn would run a new phase under a dead context.
	// Root terminality is transitive here too: a reviewer pass is a NEW
	// phase on the root session, which must not open while any descendant
	// sub-agent or async command it owns is still live at any depth, or
	// while the root itself still owes (or is retrying) a reaction turn. The
	// gate reads the SAME CLIScope answer the CLI loop's own exit condition
	// uses: running work (a delegation armed for sess.ID stays 'running' until
	// the child's scope drains), an owed/paced/stuck reaction all block the
	// pass; debt the policy defers (bg-shell with auto-resume off, a pending
	// question) does not -- nothing will ever act on it, so waiting on it would
	// silently skip the reviewer forever. Every skip says so on stderr.
	//
	// C16 fix: the cheap, in-memory checks below run FIRST, and the scope read
	// is only consulted once they all already pass (it runs recovery writes and
	// exclusive lock probes), so runs with no reviewer configured never pay for
	// it; reviewerPassBlocked retries a DB read error with a pause.
	//
	// R3C-1: never inside a Drain iteration (its ctx is a Drain call: the review
	// turn would inherit it, find nothing to pull and come back as a "queued"
	// no-turn, dropping the run's real answer) and never when the `rush run`
	// loop runs the pass itself, once, at its scope-closed exit.
	loopSnap := loop.PhaseSnapshot()
	reviewerCandidate := resultErr == nil && req.Credentials == nil &&
		!controls.DrainTurn && !controls.DeferReviewer &&
		!loopSnap.CanceledAfterCommit && loop.CtxErr() == nil &&
		apprun.ShouldRunReviewerPass(overrides.ModelRole, env.Config.Config())
	if reviewerCandidate {
		if source, ok := env.Coord().(agent.ReactionDebtSource); ok {
			if apprun.ReviewerPassBlocked(runGateParams(env), ctx, source, sess.ID, stderr) {
				reviewerCandidate = false
			}
		}
	}
	if reviewerCandidate {
		primaryResult := result
		primaryFinalText := loop.PhaseSnapshot().FinalText
		// Each attempt rebuilds the reviewer turn fresh; a stalled attempt
		// restarts the pass, and an always-stalling reviewer ends on failure.
		attemptNumber := 0
		attempt := func() (*RunResult, error) {
			attemptNumber++
			if reviewerSessionMode(env.Config.Config()) == "fresh" {
				return runFreshReviewerAttempt(env, ctx, sess.ID, basis, primaryFinalText, attemptNumber, overrides, failIfSessionBusy, stderr)
			}
			reviewRunFn, reviewCtx := buildReviewerPassTurn(env, ctx, setup.callOpts)
			loop.ResetForReviewerPass(reviewCtx)
			return loop.RunTurnPhase(reviewerTurnPrompt(env, reviewCtx, sess.ID, basis), apprun.TurnRunFunc(reviewRunFn))
		}
		reviewResult, reviewErr := retryStalledReviewerPass(attempt)
		switch {
		case reviewErr == nil && reviewResult != nil && reviewResult.ReviewerSessionID == "" && reviewerSessionMode(env.Config.Config()) == "fresh" && primaryResult != nil:
			primaryResult.Warnings = append(primaryResult.Warnings, reviewResult.Warnings...)
			loop.SetFinalText(primaryFinalText)
			result, resultErr = primaryResult, nil
		case reviewerSessionMode(env.Config.Config()) == "fresh" && reviewErr != nil &&
			!errors.Is(reviewErr, ErrRunQueued) && !errors.Is(reviewErr, agent.ErrSessionBusy) &&
			!turnRefusedByOwner(reviewErr) && ctx.Err() == nil && primaryResult != nil:
			if reviewResult != nil {
				for _, warning := range reviewResult.Warnings {
					if !slices.Contains(primaryResult.Warnings, warning) {
						primaryResult.Warnings = append(primaryResult.Warnings, warning)
					}
				}
			}
			primaryResult.ReviewVerdict = "error"
			recordReviewFailure(primaryResult, stderr, reviewErr)
			loop.SetFinalText(primaryFinalText)
			result, resultErr = primaryResult, nil
		case reviewerSessionMode(env.Config.Config()) == "fresh" && primaryResult != nil && ctx.Err() != nil &&
			!errors.Is(reviewErr, ErrRunQueued) && !errors.Is(reviewErr, agent.ErrSessionBusy) && !turnRefusedByOwner(reviewErr):
			if reviewResult != nil {
				for _, warning := range reviewResult.Warnings {
					if !slices.Contains(primaryResult.Warnings, warning) {
						primaryResult.Warnings = append(primaryResult.Warnings, warning)
					}
				}
			}
			if reviewResult != nil && reviewResult.ReviewerSessionID != "" && (reviewErr == nil || runTimeoutCommitted(reviewErr)) {
				primaryResult.ReviewerSessionID = reviewResult.ReviewerSessionID
				attachReview(env, ctx, primaryResult, reviewResultSessionID(reviewResult, sess.ID), reviewResult.FinalText, stderr)
				primaryResult.Usage.DeltaCostUSD += reviewResult.Usage.DeltaCostUSD
				primaryResult.Usage.DeltaTokens += reviewResult.Usage.DeltaTokens
			} else {
				failure := reviewErr
				if failure == nil {
					failure = ctx.Err()
				}
				primaryResult.ReviewVerdict = "error"
				recordReviewFailure(primaryResult, stderr, failure)
			}
			loop.SetFinalText(primaryFinalText)
			resultErr = reviewErr
			if resultErr == nil {
				resultErr = ctx.Err()
			}
			result = primaryResult
		case reviewErr == nil:
			// A10/C9-21: the executor's answer stays the run's final text
			// in every mode; the reviewer's verdict is additive.
			if primaryResult != nil && reviewResult != nil {
				if reviewerSessionMode(env.Config.Config()) == "fresh" {
					primaryResult.ReviewerSessionID = reviewResult.ReviewerSessionID
				}
				attachReview(env, ctx, primaryResult, reviewResultSessionID(reviewResult, sess.ID), reviewResult.FinalText, stderr)
				if reviewResult.ReviewerSessionID != "" {
					primaryResult.Warnings = append(primaryResult.Warnings, reviewResult.Warnings...)
					primaryResult.Usage.DeltaCostUSD += reviewResult.Usage.DeltaCostUSD
					primaryResult.Usage.DeltaTokens += reviewResult.Usage.DeltaTokens
				}
			} else if primaryResult == nil {
				// No envelope in terse/stream mode without captureResult: surface
				// the verdict's stderr line from a throwaway result. The
				// reviewer's own text is still loop.finalText here.
				reviewText := loop.PhaseSnapshot().FinalText
				if reviewResult != nil {
					reviewText = reviewResult.FinalText
				}
				attachReview(env, ctx, &RunResult{}, reviewResultSessionID(reviewResult, sess.ID), reviewText, stderr)
			}
			loop.SetFinalText(primaryFinalText)
			result, resultErr = primaryResult, nil
		case errors.Is(reviewErr, ErrReviewerUnresponsive):
			if primaryResult != nil && reviewResult != nil {
				if reviewResult.ReviewerSessionID != "" {
					primaryResult.Usage.DeltaCostUSD += reviewResult.Usage.DeltaCostUSD
					primaryResult.Usage.DeltaTokens += reviewResult.Usage.DeltaTokens
				}
			}
			// The reviewer stalled through every attempt: keep the
			// executor's answer and take the existing review-failed path.
			recordReviewFailure(primaryResult, stderr, reviewErr)
			loop.SetFinalText(primaryFinalText)
			result, resultErr = primaryResult, nil
		case reviewFailureKeepsPrimary(ctx, reviewErr):
			if primaryResult != nil && reviewResult != nil && reviewResult.ReviewerSessionID != "" {
				primaryResult.Usage.DeltaCostUSD += reviewResult.Usage.DeltaCostUSD
				primaryResult.Usage.DeltaTokens += reviewResult.Usage.DeltaTokens
			}
			// A review turn that failed for a reason of its own (a provider
			// error, a timeout of the review turn) keeps the executor's
			// answer as the run's outcome; only a canceled run, a
			// fail-fast busy refusal or a queued review replace it.
			slog.Warn("reviewer pass failed", "session", sess.ID, "err", reviewErr)
			// primaryResult is nil in terse/stream mode without captureResult.
			recordReviewFailure(primaryResult, stderr, reviewErr)
			loop.SetFinalText(primaryFinalText)
			result, resultErr = primaryResult, nil
		default:
			result, resultErr = reviewResult, reviewErr
		}
	}
	// R5-3: terse output is published only now — after the gate has
	// decided which phase's result is the run's single final answer.
	loop.FlushTerseOutput()
	if trackChanges {
		// Report-only facts on a fresh, bounded, DETACHED context (see the
		// app_run_async_fsm.go finish site): the run ctx may already be
		// expired/canceled here.
		reportCtx, reportCancel := review.DetachedReportContext(ctx)
		defer reportCancel()
		changes.AttachTo(reportCtx, result)
		review.AttachDeletedFiles(reportCtx, result, env.Sessions(), env.Messages(), sess.ID, runStart)
		review.AttachLastText(reportCtx, result, env.Messages(), sess.ID, runStart)
	}
	return result, resultErr
}

// runRoleName is the requested role label used by resume/error diagnostics.
func runRoleName(overrides RunOverrides) string {
	if overrides.RequestedRole != "" {
		return overrides.RequestedRole
	}
	return string(overrides.ModelRole)
}

// shellQuoteRunRole quotes an exact role name for the POSIX resume command.
func shellQuoteRunRole(role string) string {
	if role == "" {
		return "smart"
	}
	for _, r := range role {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' ||
			r == '-' || r == '_' || r == '.' || r == '@' || r == '/' || r == ':' || r == '+' {
			continue
		}
		return "'" + strings.ReplaceAll(role, "'", `'\''`) + "'"
	}
	return role
}

// resolveRunRole freezes a custom role for one logical execution. A caller
// without an existing snapshot (every new SDK/CLI/API execution) resolves from
// the current pinned config; subsequent turns reuse the immutable snapshot.
func resolveRunRole(env RunEnv, overrides *RunOverrides) error {
	if overrides == nil {
		return nil
	}
	if overrides.RequestedRole == "" {
		switch overrides.ModelRole {
		case "", config.SelectedModelTypeSmart, config.SelectedModelTypeFast,
			config.SelectedModelTypeWorker, config.SelectedModelTypeReviewer:
			return nil
		default:
			return fmt.Errorf("ModelRole %q is not a built-in role; use RequestedRole", overrides.ModelRole)
		}
	}
	if overrides.ModelRole != "" {
		return fmt.Errorf("custom RequestedRole cannot be combined with built-in ModelRole")
	}
	if overrides.SmartModel != "" {
		return fmt.Errorf("custom RequestedRole cannot be combined with SmartModel")
	}
	if overrides.RoleContract() != nil {
		if err := overrides.RoleContract().Validate(); err != nil || overrides.RoleContract().Name != overrides.RequestedRole {
			return fmt.Errorf("invalid snapshot for requested role %q", overrides.RequestedRole)
		}
		return nil
	}
	cfg, _ := env.Config.Snapshot()
	contract, err := agent.ResolveRoleContract(cfg, overrides.RequestedRole, nil)
	if err != nil {
		return fmt.Errorf("resolve custom role %q: %w", overrides.RequestedRole, err)
	}
	if overrides.ReasoningEffort != "" {
		contract.Model.ReasoningEffort = overrides.ReasoningEffort
	}
	overrides.SetRoleContract(contract.Clone())
	return nil
}

// flushLoopExit renders final's envelope through output exactly the way the
// loop's normal "scope closed" exit always did: every exit from the loop --
// refusal give-up, ctx cancellation, a wait error, a stuck debt, or the
// ordinary scope-closed end -- flushes a REAL prior turn's terse text or JSON
// envelope through the SAME path. final == nil is a no-op.
func flushLoopExit(output io.Writer, mode RunMode, final *RunResult, lastBuffered *bytes.Buffer) error {
	if final == nil {
		return nil
	}
	switch mode {
	case RunModeTerse:
		if _, err := io.Copy(output, lastBuffered); err != nil {
			return err
		}
	case RunModeJSON:
		if err := json.NewEncoder(output).Encode(final); err != nil {
			return fmt.Errorf("failed to encode JSON result: %w", err)
		}
	}
	return nil
}
