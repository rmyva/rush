// runTurn: the single-turn body — one fantasy agent.Stream call plus its DB
// preamble, stream watchdog, checkpointing, error/cancel handling, and
// auto-summarize triggering. Extracted helpers live in agent_turn_helpers.go.
package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"sync/atomic"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent/state"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchlife"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchmeta"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/drainctl"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/titlegen"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/turnstep"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/watchdog"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/callbeat"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/promptcache"

	"charm.land/fantasy"
	toolwrap "github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"

	"github.com/PHPCraftdream/rush/internal/agent/provider/cliprovider"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/provauth"
	"github.com/PHPCraftdream/rush/internal/agent/safety/notify"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/agent/tools/mcp"
	"github.com/PHPCraftdream/rush/internal/kit/sync/pubsub"
	"github.com/PHPCraftdream/rush/internal/session/heartbeat"
	sessionlock "github.com/PHPCraftdream/rush/internal/session/proc/sessionlock"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// runTurnToolsSnapshotSeam is a test-only hook — see its call site in
// runTurn. nil (a no-op) in every production path.
var runTurnToolsSnapshotSeam func()

// runTurn executes exactly one agent turn (one call into fantasy's
// agent.Stream, plus all of Run's surrounding bookkeeping: DB preamble,
// stream watchdog, checkpointing, error/cancel handling, and auto-summarize
// triggering). It assumes the caller (Run) already holds call.SessionID's
// busy reservation and, when configured, the inter-process OS lock — runTurn
// itself never acquires either.
//
// hasNext reports whether another turn should run immediately (a message was
// queued during this turn, e.g. via the "interrupt and send" flow, a normal
// end-of-turn queue check, or a /compact drain) with next set to that call;
// the caller's loop is expected to invoke runTurn(ctx, next) again in that
// case. When hasNext is false, result/err are Run's final return values.
//
// The callback set fantasy invokes during the Stream call below lives on
// turnStream (agent_turn_stream.go/agent_turn_step.go; failure handling in
// turnstep) — this function builds it, calls Stream, and dispatches on the result;
// the preamble above and the tail below are deliberately NOT moved there,
// since neither is fantasy callback state.

func (a *sessionAgent) runTurn(ctx context.Context, call SessionAgentCall, lk *sessionlock.SessionLock, epoch uint64, runCancel context.CancelFunc, att *drainAttempt) (res *fantasy.AgentResult, next SessionAgentCall, hasNext bool, resErr error) {
	restoredCtx, authorityErr := a.restoreFinalizationCallContext(ctx, &call)
	if authorityErr != nil {
		return nil, SessionAgentCall{}, false, authorityErr
	}
	// Stop records are checked at each provider/tool boundary; this checker
	// is immutable and shared with descendants through the call context.
	stopChecker := &toolwrap.StopChecker{DataDirectory: a.dataDir}
	ctx = toolwrap.WithStopChecker(restoredCtx, stopChecker)
	// A real turn is starting: any stale keep-alive scheduled for this
	// session's prior idle state is moot and must not race this turn's own
	// request.
	a.CancelCacheKeepAlive(call.SessionID)
	stall := drainctl.ArmTurnStall(call.SessionID, call.CallOptions, batchlife.StallToolStalled)
	defer drainctl.DisarmTurnStall(call.SessionID)

	// R3-1: consume THIS call's pinned tool slice when it carries one, so
	// no concurrent call's SetTools (UpdateModels' global rebuild) can
	// change this turn's tools — not at start, and not between steps
	// (PrepareStep below resolves from the same slice). nil keeps the
	// legacy shared behavior: copy the live slice under its lock to avoid
	// races with SetTools/SetModels.
	agentTools := call.Tools
	if agentTools == nil {
		agentTools = a.tools.Copy()
	}
	// A custom-role ceiling is a live per-turn capability cap, including on
	// calls whose tools came from the shared SetTools generation. Refreshes
	// may publish new tools, but cannot grant them to this invocation.
	if call.CallOptions != nil && call.CallOptions.RoleContract != nil {
		ctx = WithCallRoleContract(ctx, call.CallOptions.RoleContract)
	}
	if call.CallOptions != nil {
		ctx = WithCallOptions(ctx, call.CallOptions)
	}
	if len(toolwrap.RoleToolContractsFrom(ctx)) > 0 {
		agentTools = toolwrap.FilterRoleContractTools(ctx, agentTools)
		call.Tools = agentTools
	}
	// Test-only seam: fires right after the snapshot above, before PrepareStep
	// re-reads a.tools for the actual request (see stepTools' doc). Lets a
	// test deterministically simulate a SetTools/MCP update landing in that
	// exact window, on the same goroutine, without needing real concurrency.
	// nil (a no-op) in every production path.
	if runTurnToolsSnapshotSeam != nil {
		runTurnToolsSnapshotSeam()
	}
	// A batch delegation's question capability travels on the call, not
	// the caller's context: a wake Drain arrives on a background
	// callback context. Re-arm it for the whole turn and, for a no-route
	// incarnation, keep even a fallback toolset stripped of the stale
	// ask tool — fail closed, never a raw ask on an unattended child.
	ctx = batchmeta.ArmBatchQuestionTurnContext(ctx, call, state.WithQuestionContext, withBatchAgentQuestionBinding)
	if state := call.BatchQuestion; state != nil && !state.Route {
		agentTools = batchmeta.StripAskQuestionTools(agentTools)
		call.Tools = agentTools
	}
	// One immutable snapshot for the whole turn (task #265). Resolving these
	// individually here used to mean a concurrent session's
	// applyModelOverrides could land BETWEEN the reads, so a single turn ran
	// with a mismatched model/prompt pair — and the next turn silently
	// inherited another session's model.
	if call.RecoveryContinuation && call.Recovery != nil {
		pinnedModel := call.Recovery.TargetModel
		call.SmartModel = &pinnedModel
		pinnedSystem := call.Recovery.TargetSystem
		call.SystemPrompt = &pinnedSystem
		call.SystemPromptOverride = ""
		pinnedPrefix := call.Recovery.TargetPrefix
		call.SystemPromptPrefix = &pinnedPrefix
		agentTools = append([]fantasy.AgentTool{}, call.Recovery.TargetTools...)
		call.Tools = agentTools
		call.Attachments = append([]message.Attachment(nil), call.Recovery.TargetAttachments...)
	}
	cfg := a.resolveTurnConfig(call)
	smartModel := cfg.smartModel
	systemPrompt := cfg.systemPrompt
	promptPrefix := cfg.promptPrefix
	if toolwrap.RoleToolsConstrained(ctx) {
		allowed := make([]string, 0, len(agentTools))
		for _, tool := range agentTools {
			allowed = append(allowed, tool.Info().Name)
		}
		ctx = cliprovider.WithToolPolicy(ctx, cliprovider.ToolPolicy{Allowed: allowed, Constrained: true})
	}

	slog.Info("SessionAgent.Run: starting", "sessionID", call.SessionID, "model", smartModel.ModelCfg.Model, "promptLen", len(systemPrompt))

	systemPrompt = promptcache.WithTurnMCPInstructions(systemPrompt, call.RecoveryContinuation, a.config, maps.All(mcp.GetStates()))
	// Add Anthropic caching to the last tool. Via a per-turn wrapper, NOT
	// SetProviderOptions on the shared tool object: a.tools' ELEMENTS are one
	// set of pointers shared by every concurrent turn on this agent, and two
	// turns marking "their" last tool wrote the same field (a real -race
	// finding). See toolwrap.WithProviderOptionsOnLast.
	recoveryTools := append([]fantasy.AgentTool{}, agentTools...)
	agentTools = toolwrap.WithStopGate(agentTools, stopChecker, a.effectiveStopToolGrace())
	agentTools = toolwrap.WithProviderOptionsOnLast(agentTools, a.getCacheControlOptions())
	fatalTools := &toolwrap.FatalToolCollector{}
	agentTools = toolwrap.WithFatalToolErrors(agentTools, fatalTools)

	agent := fantasy.NewAgent(
		providerStreamModel{LanguageModel: smartModel.Model, stall: stall},
		fantasy.WithSystemPrompt(systemPrompt),
		fantasy.WithTools(agentTools...),
		fantasy.WithUserAgent(userAgent),
	)

	// Bounded: see sessionPreambleMaxDurationDefault doc. No watchdog is
	// running yet at this point in Run(), so an unbounded ctx here can hang
	// the turn forever with zero diagnostics if the single DB writer
	// connection is wedged.
	preambleCtx, preambleCancel := context.WithTimeout(ctx, a.effectiveSessionPreambleMaxDuration())
	currentSession, err := a.sessions.Get(preambleCtx, call.SessionID)
	if err != nil {
		preambleCancel()
		// #284: the preamble runs inside a per-turn cancelable context
		// (turnCtx, derived from runCtx). An InterruptAndReplace during
		// the preamble cancels that context without killing the
		// dispatcher. If the preamble failed because of a cancellation,
		// the mailbox may hold a replacement that runTurn's own
		// drainAfterCancel path never reached (it only runs after
		// agent.Stream returns, and we never got there). Recover it now
		// so the loop runs it as the next turn.
		if errors.Is(err, context.Canceled) {
			if next, ok := a.getMailbox(call.SessionID).DrainAfterCancel(); ok {
				return nil, next, true, nil
			}
		}
		return nil, SessionAgentCall{}, false, fmt.Errorf("failed to get session: %w", err)
	}
	// #450 TODOAPPEND: snapshot BEFORE the notice pull and the prompt row, so
	// DB order matches provider order (snapshot < notices < prompt).
	a.persistTodoSnapshot(preambleCtx, currentSession)

	if state := call.Recovery; state != nil {
		if call.RecoverySpentTokens > state.Spent.Load() {
			state.Spent.Store(call.RecoverySpentTokens)
		}
	} else if a.coord != nil && a.coord.Cfg() != nil {
		call.Recovery = a.snapshotCodexRecovery(call, currentSession)
		call.Recovery.TargetPrompt = call.Prompt
		call.Recovery.TargetAttachments = cloneRecoveryAttachments(call.Attachments)
		call.Recovery.TargetTools = recoveryTools
		call.Recovery.TargetModel = smartModel
		call.Recovery.TargetPrefix = promptPrefix
		call.Recovery.TargetSystem = systemPrompt
		call.Recovery.TargetMaxOutput = call.MaxOutputTokens
		call.SystemPrompt = &systemPrompt
	}
	// Recovery IDs are tracked independently; do not wrap the caller callback.
	// Recovery is pinned before the notice pull below (DUR-5/DUR-6, doc sec.3.5/3.7): an
	// interruption discovered right now is already delivery='pending' and
	// gets pulled into history in THIS turn, not a later one. Recovery never
	// writes history or wakes anyone itself. Batch-only: this is R9's sweep
	// over the batch facts (batch_scope_recovery.go), bounded and
	// best-effort (one 10ms budget, one candidate root attempt); the
	// background maintenance pass covers the rest.
	recoverBatchScopeDeadCandidates(preambleCtx, a.coord, call.SessionID)

	// Phase-4 step 3 (DUR-3, doc sec.3.3): the driver pulls pending
	// async_jobs/session_notices rows into history BEFORE history loads for
	// the prompt, so a notice lands in msgs below exactly like any other
	// persisted message -- no separate splice path for it. Runs for EVERY
	// turn (not just Drain): a plain user turn that happens to start right
	// after a background job finished picks the notice up here too. Never
	// fails the turn (pullPendingNotices logs and skips per-row).
	a.pullPendingNotices(preambleCtx, call.SessionID)
	if att != nil {
		// Doc sec.3.4 / attempts design 1.5: the visible debt is read AFTER
		// this Drain's own pull (a row pulled by an earlier failed attempt
		// counts too), then the commit decision runs on it. A failing read
		// leaves the leg "not attempted": a refusal, never a count.
		// Batch-only: the decision input is the batch debt (batch nodes +
		// session notices) captured ONCE, and that same capture is the leg's
		// accounting snapshot (att.BatchSnapshot). att.snapshot stays zero:
		// the accounting reads only att.BatchSnapshot, and chainLink's
		// legacy half is inert for a batch-only leg (chainIdleClaims empty).
		var hasVisibleDebt bool
		bfacts := coordinatorBatchCutoverFacts(a.coord)
		bctx, bcancel := context.WithTimeout(preambleCtx, drainAccountBudget())
		bsnap, berr := bfacts.CaptureVisibleDebt(bctx, call.SessionID)
		bcancel()
		switch {
		case berr == nil:
			att.BatchSnapshot, att.BatchCaptured = bsnap, true
			hasVisibleDebt = len(bsnap.Nodes)+len(bsnap.Notices) > 0
		case call.DrainTurnCommitted:
			// A committed continuation runs uncounted, never fails.
			slog.Warn("drain turn: pull-time batch debt capture failed; the leg will run uncounted",
				"session_id", call.SessionID, "err", berr)
		default:
			preambleCancel()
			return nil, SessionAgentCall{}, false, fmt.Errorf("drain turn: reading the visible debt failed: %w", berr)
		}
		if !call.DrainTurnCommitted {
			commit, verdict := a.decideDrainTurn(preambleCtx, call.SessionID, hasVisibleDebt)
			if !commit {
				// No visible debt, or policy forbids a turn: finish through the
				// normal turn end WITHOUT reaching the provider (doc sec.3.4) --
				// no empty assistant message, no Stream call.
				// drainOrReleaseMerged still runs so a call queued behind this
				// Drain executes as the loop's next turn instead of being
				// orphaned. The leg is accounted BEFORE the release: the
				// release hook reads the gate the accounting writes.
				att.Outcome = drainNoTurn
				att.CommitNo = verdict
				if !hasVisibleDebt {
					// Pending-inclusive debt source: the BATCH rows. An
					// unreadable answer counts as "remains" (the same
					// fail-safe as pendingDebtLeft).
					pctx, pcancel := context.WithTimeout(preambleCtx, drainAccountBudget())
					pending, perr := bfacts.PendingInclusiveDebt(pctx, call.SessionID)
					pcancel()
					if perr != nil {
						slog.Warn("drain turn: pending batch debt check failed; treating the debt as remaining",
							"session_id", call.SessionID, "err", perr)
						att.PendingLeft = true
					} else {
						att.PendingLeft = len(pending.Nodes)+len(pending.Notices) > 0
					}
				}
				preambleCancel()
				a.closeDrainAttempt(att, nil)
				next, ok := a.drainOrReleaseMerged(call.SessionID, epoch, lk, runCancel)
				if !ok {
					return nil, SessionAgentCall{}, false, nil
				}
				return nil, next, true, nil
			}
		}
	}

	msgs, err := a.getSessionMessages(preambleCtx, currentSession)
	if err != nil {
		preambleCancel()
		if errors.Is(err, context.Canceled) {
			if next, ok := a.getMailbox(call.SessionID).DrainAfterCancel(); ok {
				return nil, next, true, nil
			}
		}
		return nil, SessionAgentCall{}, false, fmt.Errorf("failed to get session messages: %w", err)
	}

	// Decide whether this turn owes the session a title. Exactly once per
	// session: the persisted title IS the guard, so a session that already
	// carries a real one never generates again (that is what makes the
	// second, third, … user message a no-op here, and what stops a resumed
	// or continued session from re-titling itself).
	//
	// len(msgs) == 0 is the "first user message of a NEW session" signal,
	// and it is OR'd rather than AND'd with the title test on purpose: a
	// brand-new session is born with a PLACEHOLDER name, not an empty one
	// (the web's "New Session", `rush run`'s prompt truncation, the session
	// id). Those are exactly the sessions that still need a generated
	// title, so the first message must fire even though the column is
	// non-empty.
	//
	// The two remaining clauses are the documented self-heal: title
	// generation is best-effort, and a transient provider blip (z.ai
	// overload, a token-limit truncation) on turn 1 used to doom the
	// session to "Untitled Session" forever when it only ever fired at
	// len(msgs)==0. Retrying while the title is still empty/default lets
	// the next message recover it; it stops the moment a real title lands.
	//
	// Notice and auto-resume turns never owe a title: their prompt is a
	// system-authored completion notice, not the user's first message, and
	// titling a session off a notice would name it after the background
	// job rather than the conversation. Both flags travel on the call (not
	// the context) so they survive the mailbox and durable-queue handoffs.
	autoResumed, backgroundJobNotice := call.AutoResumed, call.BackgroundJobNotice
	needsTitle := (len(msgs) == 0 ||
		currentSession.Title == "" ||
		currentSession.Title == DefaultSessionName) &&
		!autoResumed && !backgroundJobNotice

	// Add the user message to the session. Skip creation when the call
	// references a message that already exists in the DB (interrupt-inject
	// path: `rush sessions inject --interrupt` created the row before
	// signalling this process). Creating it again would duplicate it in
	// history — the referenced message is already the newest user message.
	//
	// Track user message creation status for task #339: errors AFTER this
	// point (whether or not currentAssistant is set) should be wrapped in
	// ErrCallAlreadyAttempted to prevent duplicate execution on retry.
	// If call.ExistingMessageID is set, the user message already exists,
	// so we're already in the "attempted" state.
	// Phase-4 step 3 (doc sec.3.4's "empty prompt" rule): a Drain call that
	// reaches here (call.IsDrain && anyWake, checked above) has an empty
	// Prompt by construction (drainctl.NewDrainCall) -- it must NEVER get a
	// createUserMessage call, which would persist an empty user-role row.
	// Its reaction is purely to the notice(s) the turn-start pull already
	// spliced into msgs/history above.
	userMessageCreated := call.ExistingMessageID != ""
	if call.ExistingMessageID != "" && call.Recovery != nil {
		call.Recovery.MarkUser(call.ExistingMessageID)
	}
	skipUserMessage := call.IsDrain && call.Prompt == "" && call.ExistingMessageID == ""
	if call.RecoveryContinuation || call.BatchToolTailContinuation {
		skipUserMessage = true
	}
	if call.ExistingMessageID == "" && !skipUserMessage {
		createdMsg, err := a.createUserMessage(preambleCtx, call)
		if err != nil {
			preambleCancel()
			if errors.Is(err, context.Canceled) {
				if next, ok := a.getMailbox(call.SessionID).DrainAfterCancel(); ok {
					return nil, next, true, nil
				}
			}
			return nil, SessionAgentCall{}, false, err
		}
		userMessageCreated = true
		if call.Recovery != nil {
			call.Recovery.MarkUser(createdMsg.ID)
		}
		if call.OnUserMessageCreated != nil {
			call.OnUserMessageCreated(createdMsg.ID)
		}
	}
	preambleCancel()

	// Add the session to the context.
	ctx = context.WithValue(ctx, tools.SessionIDContextKey, call.SessionID)
	ctx = context.WithValue(ctx, cliprovider.SessionIDContextKey, call.SessionID)
	ctx = context.WithValue(ctx, cliprovider.ReasoningEffortContextKey, provauth.TurnSmartReasoningEffort(smartModel))
	ctx = context.WithValue(ctx, cliprovider.ServiceTierContextKey, turnstep.TurnSmartServiceTier(smartModel))
	// Heartbeat attribution: root run entry or inherited sub-agent root (design pt. 1/2).
	hb := heartbeat.FromContext(ctx)
	ctx = callbeat.WithHeartbeat(ctx, call.SessionID, heartbeat.PurposeTurn, callbeat.HbTurnRole(call, hb), callbeat.HbTurnSource(ctx, hb))
	// Compose this turn's activity-notify callback with any ancestor's (see
	// withActivityNotify) BEFORE deriving genCtx, so every fantasy stream
	// callback below — via bumpActivity -> notifyActivity(genCtx) — records
	// activity on this session's own lock AND propagates up the whole
	// delegation chain to every ancestor session currently blocked waiting
	// on this one (task #214, the "pulse on any activity of the agent OR
	// its sub-agent(s)" directive).
	ctx = withActivityNotify(ctx, lk)

	genCtx, cancel := context.WithCancel(ctx)
	watchCtx := genCtx // Capture the immutable generation context before later local reassignment.
	var toolFlights turnstep.ToolFlightCount
	stopObserved := make(chan error, 1)
	stopWatchDone := make(chan struct{})
	go func() {
		defer close(stopWatchDone)
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-watchCtx.Done():
				return
			case <-ticker.C:
				if stopped, ok := stopChecker.Check(); ok {
					select {
					case stopObserved <- &toolwrap.ErrStopped{Stop: stopped}:
					default:
					}
					if toolFlights.LatchStop() {
						cancel()
					}
					return
				}
			}
		}
	}()
	defer func() { cancel(); <-stopWatchDone }()
	// Overwrite the placeholder no-op CancelFunc that tryReserveSession
	// stored in Run() with the real one for this turn. The reservation
	// itself (i.e. the map entry existing at all under call.SessionID) is
	// owned and released by Run(), not per-turn — see the removed
	// `defer a.activeRequests.Del(call.SessionID)` note below.
	a.activeRequests.Set(call.SessionID, cancel)
	// Record this turn's genCtx cancel as the mailbox's current generation
	// cancel (design §4): InterruptAndReplace returns THIS func (so a
	// mid-stream interrupt cancels only this generation, leaving the Run
	// turn loop alive to drain the replacement), and Cancel(sessionID)
	// targets it for a bare abort. Redundant with Run's loop-level
	// beginGeneration(runCancel) only for the brief preamble window this
	// call closes; from here until the turn returns, THIS is the live
	// cancel an interrupt must hit.
	genID := a.getMailbox(call.SessionID).BeginGeneration(cancel)

	// Launches the title-generation goroutine; joined later via
	// titlegen.Joiner once the stream watchdog exists. See
	// titlegen.Gen.Start's doc for why launch and
	// join are deliberately NOT the same constructor, and why the title's
	// context is detached from genCtx's cancellation.
	titleDone := a.titleGen.Start(genCtx, needsTitle, call.SessionID, call.Prompt, titlegen.Config{
		SmartModel:   cfg.smartModel,
		FastModel:    cfg.fastModel,
		PromptPrefix: cfg.promptPrefix,
	})
	// The bounded join for this goroutine is declared AFTER `defer cancel()`
	// below, which by LIFO makes it run BEFORE it. That ordering is the
	// whole point — see the comment at the join itself.

	// Stream-progress watchdog (see watchdog.StreamWatchdog doc in stream_watchdog.go
	// for the invariant). Every fantasy stream callback below calls
	// bumpActivity(); if no callback fires for idleTimeout, the watchdog
	// cancels genCtx and the agent.Stream call below returns with
	// context.Canceled, routing into the error path that records
	// FinishReasonError("Stream stalled") on the assistant message.
	idleTimeout := a.effectiveIdleTimeoutForCall(call.CallOptions)
	toolMaxDuration := a.effectiveToolMaxDuration()
	toolCleanupGrace := a.effectiveToolCleanupGrace()
	// R1-1: resolve the watchdog's deadline-extension policy per call.
	// The sessionAgent's shared timeoutExtendsOnProgress/timeoutHardCap
	// fields are written by SetTimeoutOptions — previously per-run from
	// ExecuteRun, so two overlapping runs raced: one run's
	// --timeout-extends-on-progress/--timeout-hard-cap could land in the
	// other's watchdog. A call carrying CallOptions uses its own values;
	// everyone else keeps the shared fields exactly as before.
	// R3-6: presence (TimeoutOptionsSet), not zero-ness, decides — the
	// old (extends || hardCap > 0) heuristic made a deliberate "no
	// extension, no cap" CallOptions fall through to the shared fields,
	// possibly another run's.
	timeoutExtends, timeoutHardCap := a.watchdogTimeoutPolicyForCall(call.CallOptions)
	var watchdogCauseVal atomic.Int32 // stores watchdog.Cause
	wd := watchdog.StartStreamWatchdog(
		genCtx, cancel, idleTimeout, a.effectiveStreamWatchdogTick(),
		// The closure itself is deliberately a thin dispatch to a named
		// method (task #243): a unit test can construct a minimal
		// *sessionAgent and call handleWatchdogFire directly, exercising
		// the REAL cause-store/dump-capture/dump-write ordering instead of
		// a test-local copy of this shape that could silently drift from
		// what agent.go actually does.
		func(elapsed time.Duration, cause watchdog.Cause) {
			a.handleWatchdogFire(cause, elapsed, call.SessionID, &watchdogCauseVal, toolMaxDuration, idleTimeout, smartModel)
		},
		timeoutExtends,                    // Fork patch: batch 8 (per-call via CallOptions, R1-1)
		timeoutHardCap,                    // Fork patch: batch 8 (per-call via CallOptions, R1-1)
		toolMaxDuration,                   // never-freeze backstop, applies to every tool
		toolCleanupGrace,                  // buffer for a nested watchdog to unwind first
		func() { notifyActivity(genCtx) }, // task #222/#300: recordActivity is
		// invoked on every REAL bump() (stream progress) only — deliberately
		// NOT on a timer while a tool is merely in flight. See
		// watchdog.StartStreamWatchdog's recordActivity doc for why the tool-tick case
		// was removed.
	)
	// The watchdog now calls recordActivity (== notifyActivity(genCtx))
	// internally on every bump(), so this wrapper can be just wd.Bump.
	bumpActivity := func() { stall.MarkByte(); wd.Bump() } // stall.MarkByte mirrors the watchdog's liveness clock for the stall sampler
	// Turn-stall abort seam: the stall policy's abort closure routes through
	// the existing watchdog fire path (watchdog.CauseStall → finish part) and then
	// cancels genCtx. See turn_stall_policy.go.
	stall.ArmStallAbort(a.stallAbortClosure(call.SessionID, &watchdogCauseVal, toolMaxDuration, idleTimeout, smartModel, cancel, wd.ForceStall))
	// Store wd.Bump in genCtx so runSummarizeBody and runSummarizeSilent
	// can report LLM streaming progress during compaction (task #310).
	genCtx = withWatchdogBump(genCtx, wd.Bump)
	// toolStarted/toolFinished bracket tool execution so the watchdog pauses
	// its idle timer while a (possibly long) tool runs — see watchdog.StreamWatchdog.
	toolStarted := func() {
		toolFlights.Started()
		wd.ToolStarted()
	}
	toolFinished := func() {
		wd.ToolFinished()
		toolFlights.Finished(cancel)
	}
	// Defer order matters: <-wd.Done is deferred FIRST so it runs LAST
	// (LIFO), AFTER cancel() has signalled the goroutine to exit.
	// Without this the wait would deadlock the function return.
	defer func() { <-wd.Done }()
	defer cancel()

	// Bounded join (P1-B) for the title goroutine.
	//
	// It is a named function called from TWO places, and #525 is why. The
	// join used to exist only as a defer, and runTurn calls cancel()
	// EXPLICITLY near its end — before any defer runs — so on the success
	// path titleCtx (derived from genCtx) was already cancelled by the time
	// anything waited for it. The observed failure: a session left
	// "Untitled Session" with "Error generating title with fast model;
	// trying next err=context canceled" for both models. It surfaced as a
	// ~1-in-27 flake only because the mock in the older test answers
	// instantly and usually wins that race.
	//
	// So the success path joins BEFORE that explicit cancel, and the defer
	// remains for every early return that never reaches it. sync.Once keeps
	// a turn from paying the grace period twice.
	//
	// It stays bounded, which is what the original P1-B fix added:
	// generateTitle's attempts are blocking agent.Stream calls with no
	// timeout of their own, so a provider that ignores context cancellation
	// never returns, and waiting unconditionally once held runTurn — and
	// with it Run, the session's mailbox ownership and its OS lock — open
	// forever on a turn whose work had finished. We wait up to a grace
	// period and otherwise abandon it: the goroutine exits whenever its
	// provider unblocks, but abandoning it DOES lose the real title.
	// generateTitle's actual a.sessions.Rename call runs on titleCtx itself
	// (cancellable, derived from genCtx below), not a detached context —
	// only its FALLBACK path (stamping the default "Untitled Session" name)
	// uses context.WithoutCancel, precisely so that fallback can still land
	// after the caller gives up. So once cancel() fires below, a
	// late-finishing title attempt fails to save and the fallback stamps
	// the default instead. See titlegen.JoinGrace's doc for the
	// full accounting.
	titleJoiner := titlegen.NewJoiner(wd, titleDone, a.titleJoinGrace, call.SessionID)
	joinTitle := titleJoiner.Join
	defer joinTitle()
	// NOTE: no `defer a.activeRequests.Del(call.SessionID)` here (unlike the
	// pre-turn-loop code). The busy reservation for call.SessionID is
	// claimed once and released once by Run(), covering every turn in the
	// loop — a per-turn Del here would drop the reservation between queued
	// turns, reopening the exact race tryReserveSession exists to close.
	// runTurn itself never calls a.activeRequests.Del(call.SessionID) at
	// all — only Run()'s own releaseSessionReservation does, exactly once,
	// after the whole turn loop ends (see Run()'s defer). Earlier revisions
	// of this comment described mid-loop Del(call.SessionID) calls inside
	// runTurn (a cancel-drain path and an end-of-turn queue-check); both
	// were removed when the turn loop was extracted into Run() — this
	// comment previously went stale describing code that no longer exists.
	//
	// Fork merge note (origin/main 6938dedd "perf: batch streaming message
	// updates"): upstream introduced a debounced flush layer in
	// message.Service. We removed that layer (see message/message.go fork
	// patch); our Notify() path goes through pubsub directly and Update()
	// writes synchronously, so there is nothing to flush here.

	history, files := a.preparePrompt(msgs, currentSession.Todos, smartModel.Model.Provider(), call.Attachments...)

	// Phase-4 step 3 (doc sec.3.4): a Drain call's empty prompt relies on
	// history already ending in a fresh user-role notice (the turn-start
	// pull above). If it does not -- e.g. the last message is a dangling
	// assistant turn interrupted mid-stream -- append a NON-PERSISTED nudge
	// so the provider still has a well-formed prompt to react to. Never
	// creates a DB row; history/msgs above are untouched.
	if call.IsDrain && call.Prompt == "" {
		last := len(history) - 1
		if last < 0 || (history[last].Role != fantasy.MessageRoleUser && history[last].Role != fantasy.MessageRoleTool) {
			nudge := "Continue based on the notice(s) above."
			if call.DrainTurnCommitted {
				nudge = "The conversation was summarized; continue reacting to the notice(s) above."
			}
			history = append(history, fantasy.NewUserMessage(nudge))
		}
	}

	// historyIDs is the dedup set for mailbox-injected messages (design §5):
	// an inject whose DB row was already loaded into msgs by this turn's
	// preamble must not be spliced again from the mailbox's injects queue.
	// drainInjects + this ID check together guarantee exactly-once delivery
	// regardless of whether the DB write landed before or after the
	// preamble's getSessionMessages call.
	historyIDs := make(map[string]struct{}, len(msgs))
	for _, m := range msgs {
		historyIDs[m.ID] = struct{}{}
	}

	// stepHistory/loopDetected/loopDetail/sanitizedToolCalls/shouldSummarize/
	// silentCompactNeeded/currentAssistant/currentSession/stepMessages/
	// stepTools/the tool-boundary phase tracker all live on turnStream now
	// (agent_turn_stream.go) — the fantasy callbacks that touch them are
	// turnStream methods, not inline closures, so this function no longer
	// declares any of them itself.
	ts := newTurnStream(turnStreamConfig{
		a:                a,
		ctx:              ctx,
		genCtx:           genCtx,
		cancel:           cancel,
		call:             call,
		genID:            genID,
		stall:            stall,
		att:              att,
		fatalTools:       fatalTools,
		smartModel:       smartModel,
		promptPrefix:     promptPrefix,
		historyIDs:       historyIDs,
		currentSession:   currentSession,
		recovery:         call.Recovery,
		bumpActivity:     bumpActivity,
		toolStarted:      toolStarted,
		toolFinished:     toolFinished,
		wd:               wd,
		watchdogCauseVal: &watchdogCauseVal,
		toolMaxDuration:  toolMaxDuration,
		timeoutHardCap:   timeoutHardCap,
		idleTimeout:      idleTimeout,
	})

	ts.toolInput = turnstep.NewToolInputGuard(a.config, smartModel.ModelCfg)

	// The peak-hours gate is pre-flight only (task #56): a window opening
	// mid-turn never aborts a running stream.

	// Mid-stream persistence (Fork patch: batch 8). See
	// turnCheckpointWriter's doc in agent_turn_checkpoint.go for the full
	// design -- generation fencing, why the exit signal is a dedicated
	// channel and not genCtx, and the mu/no-lock-across-Update invariant it
	// shares with turnStream's other callbacks.
	checkpoint := newTurnCheckpointWriter(a, call.SessionID, genCtx, &ts.mu, &ts.currentAssistant, stall)
	ts.startCheckpoint = checkpoint.Start
	ts.stopCheckpoint = checkpoint.Stop
	ts.fenceCheckpoint = checkpoint.FenceFinalization

	// Decouples token arrival from UI render rate. See turnUINotifier's
	// doc in internal/agent/runtime/exec/turnstep/turn_ui.go.
	uiNotifier := turnstep.NewTurnUINotifier(genCtx, &ts.mu, &ts.currentAssistant, func(msg message.Message) { a.messages.Notify(msg) })
	uiNotifier.Start()
	ts.notifyUI = uiNotifier.Notify
	ts.drainPendingUI = uiNotifier.DrainPending

	// Don't send MaxOutputTokens if 0 — some providers (e.g. LM Studio) reject it
	var maxOutputTokens *int64
	if call.MaxOutputTokens > 0 {
		maxOutputTokens = &call.MaxOutputTokens
	}
	// The leg reached the provider from here on: the Stream call itself is
	// the "attempted" mark (a pre-Stream failure stays a refusal).
	if att != nil {
		att.Outcome = drainAttempted
		att.Provider = smartModel.ModelCfg.Provider
		att.Credentialed = call.Credentials != nil
	}
	// runStallRetried re-issues the Stream attempt when the stall abort
	// policy cancelled a stuck provider request (up to stallMaxRetries
	// times); onRetry flags the cut attempt's partial content stale exactly
	// like fantasy's OnRetry path does.
	var result *fantasy.AgentResult
	stallRetryHistory := history
	stallRetryFiles := files
	stallRetryReady := false
	var stallRetryErr error
	attempt := func() (*fantasy.AgentResult, error) {
		attemptHistory := history
		attemptFiles := files
		if stallRetryErr != nil {
			return nil, stallRetryErr
		}
		if stallRetryReady {
			attemptHistory, attemptFiles = stallRetryHistory, stallRetryFiles
		}
		attemptCtx, attemptCancel := context.WithCancel(genCtx)
		stall.ArmAttemptCancel(attemptCancel)
		var streamErr error
		result, streamErr = agent.Stream(attemptCtx, ts.streamCall(attemptHistory, attemptFiles, maxOutputTokens))
		select {
		case stoppedErr := <-stopObserved:
			streamErr = stoppedErr
		default:
		}
		attemptCancel()
		// A tool's Go error ends the turn and is the turn's error.
		if fatal := fatalTools.Take(); fatal != nil {
			streamErr = fatal
		}
		return result, streamErr
	}
	reissue := func(retry int) {
		slog.Warn("re-issuing a cut provider step", "session_id", call.SessionID, "retry", retry)
		// A stalled Stream re-enters fantasy from its initial Messages, not
		// from responseMessages accumulated by earlier completed steps. Reload
		// persisted history so completed tool calls/results are not replayed.
		persisted, loadErr := a.getSessionMessages(ctx, currentSession)
		if loadErr != nil {
			stallRetryErr = fmt.Errorf("reload session history for stall retry: %w", loadErr)
		} else {
			stallRetryHistory, stallRetryFiles = a.preparePrompt(persisted, currentSession.Todos, smartModel.Model.Provider(), call.Attachments...)
			stallRetryReady = true
			// The reloaded history already holds this turn's user message.
			if userMessageCreated && !call.RecoveryContinuation {
				ts.promptInHistory, stallRetryFiles = true, nil
			}
			if ts.promptInHistory || (call.IsDrain && call.Prompt == "") {
				last := len(stallRetryHistory) - 1
				if last < 0 || (stallRetryHistory[last].Role != fantasy.MessageRoleUser && stallRetryHistory[last].Role != fantasy.MessageRoleTool) {
					nudge := "Continue based on the notice(s) above."
					if ts.promptInHistory {
						nudge = "The previous response was cut off. Continue."
					} else if call.DrainTurnCommitted {
						nudge = "The conversation was summarized; continue reacting to the notice(s) above."
					}
					stallRetryHistory = append(stallRetryHistory, fantasy.NewUserMessage(nudge))
				}
			}
			if hint := ts.toolInput.RetryHint(); hint != "" {
				stallRetryHistory = append(stallRetryHistory, fantasy.NewUserMessage(hint))
			}
		}
		ts.markRetryStale()
	}
	err = drainctl.RunStallRetried(stall, func() error {
		return ts.toolInput.Run(attempt, ts.discardCutToolCalls, func() { reissue(1) })
	}, reissue)
	// Defensive: normally OnStepFinish stops the checkpoint ticker (via
	// stopCheckpoint()) before its own final write. But if agent.Stream
	// returned an error before any step completed (e.g. the very first
	// provider call failed), OnStepFinish never ran and the ticker
	// goroutine may still be alive — it would otherwise race with the
	// unlocked currentAssistant touches below. stopCheckpoint() is safe to
	// call more than once: after the first call the stop channel is nil'd,
	// so subsequent calls hit the nil guard and return immediately (no
	// second wait, no double-close).
	ts.stopCheckpoint()
	select {
	case stoppedErr := <-stopObserved:
		err = stoppedErr
	default:
	}
	err = turnstep.NormalizeTurnError(err)
	if err != nil {
		return ts.handleStreamFailure(result, err, userMessageCreated)
	}

	if ts.shouldSummarize {
		// Run the compaction inline (runSummarizeBody, not the public
		// Summarize/runSummarize path) so it never calls back into Run():
		// Run() is still on the stack here, holding the OS lock and the
		// busy reservation for call.SessionID for the whole turn loop. This
		// call already holds the mailbox via the turn loop's submit, so
		// runSummarizeBody does not touch ownership at all — it only performs
		// the summarisation body itself. Anything queued during the summarize
		// stream simply stays parked in mailbox.submitted for THIS function's
		// own end-of-turn drainOrRelease call, a few lines below, to pick up
		// — the single true final drain point for the whole turn, summarize
		// included.
		summarizeErr := a.runSummarizeBody(genCtx, call.SessionID, call.ProviderOptions, smartModel, promptPrefix)
		if summarizeErr != nil {
			return nil, SessionAgentCall{}, false, &ErrCallAlreadyAttempted{Err: summarizeErr}
		}
		// If the agent wasn't done...
		ts.mu.Lock()
		hasPendingToolCalls := len(ts.currentAssistant.ToolCalls()) > 0
		ts.mu.Unlock()
		if hasPendingToolCalls {
			// P0-2 fix: create continuation call and return it directly as the
			// next turn. This is INTERNAL continuation of the same logical execution,
			// NOT a new external submit, so it bypasses the P0-1 durable guard in
			// mailbox.submit. The continuation MUST execute before any Ack, and
			// returning it here guarantees it runs in the same process/loop sequence.
			// Returning early here means drainOrReleaseMerged below is never reached,
			// which is correct: we're not releasing ownership yet, we're continuing.
			continuationCall := call
			if call.IsDrain {
				// A Drain has no user request: its continuation keeps the empty
				// prompt (no user row is persisted) and runTurn's non-persisted
				// nudge says what to do (R2B-15).
				continuationCall.Prompt = ""
			} else {
				continuationCall.Prompt = fmt.Sprintf("The previous session was interrupted because it got too long, the initial user request was: `%s`", call.Prompt)
			}
			// B4 fix: this continuation resumes a Drain turn that ALREADY
			// committed to reaching the provider (its own turn-start pull ran
			// above, before shouldSummarize could even be computed) -- it must
			// never re-gate on decideDrainTurn at the top of the next runTurn
			// call. Without this, a step's real content already marked the
			// pulled notice reacted=1, so the re-gate finds no visible debt and
			// takes the no-turn branch, ending the turn with the compaction's
			// pending tool calls never answered (mirrors coordinator_run.go's
			// own `trackCall.DrainTurnCommitted = trackCall.IsDrain` retry rule).
			continuationCall.DrainTurnCommitted = continuationCall.IsDrain
			continuationCall.CompactionContinuation = true
			return nil, continuationCall, true, nil
		}
	}

	// Silent sliding-window compaction runs synchronously under the turn's
	// mailbox ownership, so no concurrent turn can rewrite history while it
	// is in flight. It preserves the recent tail verbatim and summarizes older
	// context; skip it when a full compaction already ran above.
	if !ts.shouldSummarize && ts.silentCompactNeeded {
		if silentErr := a.runSummarizeSilent(genCtx, call.SessionID, call.ProviderOptions, smartModel, promptPrefix); silentErr != nil {
			slog.Warn("silent summarise failed", "session_id", call.SessionID, "err", silentErr)
		}
	}

	// Finalization (W1a): the turn's terminal outcome is held inside the
	// L5 wait/compose/seal loop until the owner's candidate is sealed; a
	// turn without a finalization execution (queue drain, replacement)
	// passes through unchanged. AwaitingAnswerError propagates as-is.
	if finErr := a.finalizationWiring().finalizeTurn(genCtx, ts); finErr != nil {
		return nil, SessionAgentCall{}, false, &ErrCallAlreadyAttempted{Err: finErr}
	}

	// Wait for the title BEFORE cancelling, so a title that is merely slower
	// than the turn still lands while the turn is still on the stack — that
	// is what #525 was about. Bounded by titleJoinGrace, and a no-op when
	// the title already landed or none was requested. Even when the grace
	// expires, the title is no longer lost: its context is detached from
	// genCtx (titlegen.Gen.Start), so it finishes on its own budget and
	// persists + publishes then. The grace bounds the WAIT, not the result.
	joinTitle()

	cancel()

	// Send notification that agent has finished its turn (skip for
	// nested/non-interactive sessions).
	if !call.NonInteractive && a.notify != nil {
		a.notify.Publish(pubsub.CreatedEvent, notify.Notification{
			SessionID:    call.SessionID,
			SessionTitle: ts.currentSession.Title,
			Type:         notify.TypeAgentFinished,
		})
	}

	// Atomic final drain-or-release (design §3, closes P0-3). Before the
	// mailbox migration, the equivalent check was a separate
	// messageQueue.PopFront call, with the actual reservation release
	// happening SEPARATELY and LATER — only once Run's own deferred
	// releaseSessionReservation ran, after this whole call had already
	// returned hasNext=false. That gap was the lost-wakeup window: a
	// concurrent submit landing in it would see the session still "busy",
	// queue itself, and never be drained by anyone, since this function had
	// already decided "nothing queued" and moved on. drainOrReleaseMerged
	// makes the emptiness check, the ownership release, and the OS lock
	// release one atomic operation under the mailbox's own lock — no
	// concurrent submit can land in a gap that no longer exists.
	// The leg is accounted before the release: the release hook reads the
	// gate this writes (the turn itself ended without error here).
	a.closeDrainAttempt(att, nil)
	firstQueuedMessage, ok := a.drainOrReleaseMerged(call.SessionID, epoch, lk, runCancel)
	if !ok {
		return result, SessionAgentCall{}, false, err
	}
	// There are queued messages — the caller's loop runs another turn. The
	// finished turn's own outcome is NOT dropped: returning it here lets the
	// loop's per-iteration OnQueueResolved hook deliver the real result/err
	// for the call that just completed, instead of a spurious (nil, nil).
	return result, firstQueuedMessage, true, nil
}
