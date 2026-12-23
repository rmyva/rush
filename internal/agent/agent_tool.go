package agent

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/prompt"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchcore/finalize"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent/state"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst/gate"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/drainctl"
	mailboxpkg "github.com/PHPCraftdream/rush/internal/agent/runtime/exec/mailbox"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/watchdog"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/clibridge"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/session"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

//go:embed templates/agent_tool.md
var agentToolDescription string

type AgentParams struct {
	Role   RequestedModelRole `json:"role,omitempty" description:"Optional model profile: smart, fast, worker, or reviewer. Changes only the model and inference settings, not tools or permissions. Omitted preserves automatic legacy selection; explicit smart never selects worker."`
	Prompt string             `json:"prompt" description:"The task for the agent to perform. When resume_session_id is set, this is instead the answer/instruction to send to the paused sub-agent — it is appended to that sub-agent's existing conversation, not a new task."`
	// ResumeSessionID, when set, continues an existing sub-agent session
	// instead of starting a new one. Use this to answer a sub-agent that
	// stopped with a "SUB-AGENT QUESTION" tool result: the sub-agent's full
	// prior context (files it already read, work already done) is preserved,
	// so the task does not have to be restarted from scratch. Must be the
	// exact session id from that tool result, and must be a child of the
	// current session — resuming any other session id is rejected.
	ResumeSessionID string `json:"resume_session_id,omitempty" description:"Optional: the child session id of a paused sub-agent to resume (from a prior \"SUB-AGENT QUESTION (session ...)\" result), instead of starting a new sub-agent. The sub-agent's context is preserved."`
	// Timeout is an optional explicit deadline for this delegation (#1037).
	// See tools.TimeoutParams's doc for the shape.
	Timeout *tools.TimeoutParams `json:"timeout,omitempty" description:"Optional explicit deadline: {\"seconds\": N, \"kind\": \"wake_only\"|\"terminate_and_wake\"}. \"wake_only\" lets the delegated work keep running and just notifies you it's taking a while; \"terminate_and_wake\" stops it and reports partial output. No default -- set it only when you actually want a deadline. A bare number of seconds is also accepted and means {\"seconds\": N, \"kind\": \"wake_only\"}."`
}

func (c *coordinator) agentTool(ctx context.Context) (fantasy.AgentTool, error) {
	agentCfg, ok := c.cfg.Config().Agents[config.AgentTask]
	if !ok {
		return nil, errors.New("task agent not configured")
	}
	prompt, err := prompt.TaskPrompt(prompt.WithWorkingDir(c.cfg.WorkingDir()))
	if err != nil {
		return nil, err
	}

	agentCtx, childScope := toolwrap.ChildToolBuildContext(ctx) // pct: isolate this child's captured tool build scope.
	agent, err := c.buildAgent(agentCtx, prompt, agentCfg, true)
	if err != nil {
		if childScope != nil {
			childScope.Release()
		}
		return nil, err
	}
	tool := fantasy.NewParallelAgentTool(
		modelkit.AgentToolName,
		agentToolDescription,
		func(ctx context.Context, params AgentParams, call fantasy.ToolCall) (fantasy.ToolResponse, error) {
			remaining, depthErr := MaxAgentDepthFrom(ctx)
			if depthErr != nil {
				return fantasy.ToolResponse{}, depthErr
			}
			if params.ResumeSessionID == "" && remaining == 0 {
				return fantasy.NewTextErrorResponse(ErrAgentDepthExceeded.Error()), nil
			}
			if params.Prompt == "" {
				return fantasy.NewTextErrorResponse("prompt is required"), nil
			}

			sessionID := tools.GetSessionFromContext(ctx)
			if sessionID == "" {
				return fantasy.ToolResponse{}, errors.New("session id missing from context")
			}

			agentMessageID := tools.GetMessageFromContext(ctx)
			if agentMessageID == "" {
				return fantasy.ToolResponse{}, errors.New("agent message id missing from context")
			}

			childCtx, depthErr := WithAgentDepth(ctx, remaining)
			if depthErr != nil {
				return fantasy.ToolResponse{}, depthErr
			}
			// RA2b (task #378): ONLY the batch executor's resumed Start
			// stamps the tool-tail continuation marker, bound to the exact
			// resumed child session id — a nested (grandchild) delegation
			// can never match a different resume_session_id, and the public
			// agent tool keeps refusing an empty prompt.
			tailContinuation := state.BatchToolTailContinuationFor(childCtx, params.ResumeSessionID)
			handoff := toolwrap.HandoffFrom(childCtx)
			return c.runSubAgent(childCtx, subAgentParams{
				Agent:                     agent,
				SessionID:                 sessionID,
				AgentMessageID:            agentMessageID,
				ToolCallID:                call.ID,
				Prompt:                    params.Prompt,
				SessionTitle:              "New Agent Session",
				ResumeSessionID:           params.ResumeSessionID,
				RequestedModelRole:        params.Role,
				BatchToolTailContinuation: tailContinuation,
				// slotModel: this agent's model came from the buildAgent
				// cascade (config role slots) — the only dispatch path the
				// dispatch-time slot refresh may rebuild.
				SlotModel:  true,
				PctHandoff: handoff,
			})
		},
	)
	if childScope != nil {
		return childagent.NewPctCapturedAgentTool(tool, childScope), nil
	}
	return tool, nil
}

// ownWorkBatch is the in-turn guard's own-work predicate on batch facts. The
// turn never touches a legacy job store (agent_turn.go), so the guard answers
// the same "does this owner have live work" question CLIActiveWork answers,
// through the same bound cutover-facts seam.
//
// The predicate is CLIActiveWork's flag-ON body WITHOUT
// recoverBatchScopeDeadCandidates: that recovery already ran at this turn's
// preamble, and armProgressGuard runs once per step, so repeating the
// dead-host sweep here would multiply bounded recovery writes per turn. A
// dead host the sweep would have recovered only keeps the conservative
// (active) answer until the next turn.
//
// A failed read fails closed exactly like CLIActiveWork's batch branch: the
// session is treated as having live work (ownWork=true), never as silently
// idle.
func (a *sessionAgent) ownWorkBatch(ctx context.Context, sessionID string) bool {
	if a.coord == nil {
		return false
	}
	coord := a.coord
	if !coord.BatchFactsInstalled() {
		// No batch runtime installed for this coordinator (cli_active_work.go's
		// unbound rule): the guard never answers from batch rows and the
		// caller treats the session as idle -- an unbound coordinator has no
		// durable live-work source to consult.
		return false
	}
	facts := coordinatorBatchCutoverFacts(coord)
	bctx, cancel := context.WithTimeout(ctx, drainAccountBudget())
	defer cancel()
	own, descendants, err := facts.LiveWorkSummary(bctx, sessionID)
	if err != nil {
		slog.Warn("Batch own-work read failed; treating the session as active",
			"session_id", sessionID, "err", err)
		return true
	}
	if own+descendants > 0 {
		active, err := clibridge.NewCliActiveWorkComponent(cliActiveWorkHostAdapter{coord: coord}).DoBatchActiveAfterQuestionPause(bctx, facts, sessionID)
		if err != nil {
			slog.Warn("Batch own-work question-pause read failed; treating the session as active",
				"session_id", sessionID, "err", err)
			return true
		}
		if active {
			return true
		}
	}
	if bg := coord.Background(); bg != nil && (bg.ActiveOwned(sessionID) > 0 || bg.PendingCompletionsOwned(sessionID) > 0) {
		return true
	}
	return false
}

// CLIActiveWork excludes schedules, debt, and question-paused delegations, but
// includes those children's jobs and completion-persistence holds. Batch-only:
// the live scope comes from batch_nodes (the node-backed fact source bound at
// install). An UNBOUND coordinator (no bound facts) answers false: no batch
// runtime means no batch work can be pending for it. A failed read fails
// closed with the error (the quota loop retries it under its bounded window,
// never silently reads "idle").
func (c *coordinator) CLIActiveWork(ctx context.Context, root string) (bool, error) {
	return clibridge.NewCliActiveWorkComponent(c).DoCLIActiveWork(ctx, root)
}

var _ clibridge.CLIActiveWorkSource = (*coordinator)(nil)

func (c *coordinator) cliActiveWorkBatch(ctx context.Context, facts BatchCutoverFacts, root string) (bool, error) {
	return clibridge.NewCliActiveWorkComponent(c).DoCLIActiveWorkBatch(ctx, facts, root)
}

func (c *coordinator) BatchCutoverFacts() agentcall.BatchCutoverFacts {
	return coordinatorBatchCutoverFacts(c)
}

func (c *coordinator) SubAgentQuestionBlockFromFinish(fp *message.Finish) (string, bool) {
	return subAgentQuestionBlockFromFinish(fp)
}

func (c *coordinator) SubAgentQuestionFromFinish(childSessionID string, fp *message.Finish) (string, bool) {
	return subAgentQuestionFromFinish(childSessionID, fp)
}

func (c *coordinator) BatchNodeStateLive(state string) bool {
	return batchNodeStateLive(state)
}

// BatchFactsInstalled reports whether a concrete (node-backed) batch cutover
// facts source is bound for the coordinator.
func (c *coordinator) BatchFactsInstalled() bool {
	if c == nil {
		return false
	}
	facts := coordinatorBatchCutoverFacts(c)
	return !c.UnboundBatchFacts(facts)
}

func (c *coordinator) UnboundBatchFacts(facts agentcall.BatchCutoverFacts) bool {
	_, unbound := facts.(unknownBatchCutoverFacts)
	return unbound
}

func (c *coordinator) RecoverBatchScopeDeadCandidates(ctx context.Context, owner string) {
	c.scopeRecoverySource().recoverDeadCandidates(ctx, owner)
}

func (c *coordinator) BackgroundOwnsWork(root string) bool {
	return c.background != nil && (c.background.ActiveOwned(root) > 0 || c.background.PendingCompletionsOwned(root) > 0)
}

func (c *coordinator) CLIActiveWorkMessages() message.Service { return c.messages }

func (c *coordinator) ChildSessionBusy(child string) bool {
	ag := c.agentFor(child)
	return ag != nil && ag.IsSessionBusy(child)
}

type cliActiveWorkHostAdapter struct{ coord agentcall.CoordinatorPort }

func (a cliActiveWorkHostAdapter) BatchCutoverFacts() agentcall.BatchCutoverFacts {
	return coordinatorBatchCutoverFacts(a.coord)
}

func (a cliActiveWorkHostAdapter) RecoverBatchScopeDeadCandidates(ctx context.Context, owner string) {
	recoverBatchScopeDeadCandidates(ctx, a.coord, owner)
}

func (a cliActiveWorkHostAdapter) BackgroundOwnsWork(root string) bool {
	return a.coord.BackgroundOwnsWork(root)
}

func (a cliActiveWorkHostAdapter) CLIActiveWorkMessages() message.Service {
	return a.coord.CLIActiveWorkMessages()
}

func (a cliActiveWorkHostAdapter) ChildSessionBusy(child string) bool {
	return a.coord.ChildSessionBusy(child)
}

func (a cliActiveWorkHostAdapter) UnboundBatchFacts(facts agentcall.BatchCutoverFacts) bool {
	return a.coord.UnboundBatchFacts(facts)
}

func (a cliActiveWorkHostAdapter) SubAgentQuestionBlockFromFinish(fp *message.Finish) (string, bool) {
	return a.coord.SubAgentQuestionBlockFromFinish(fp)
}

func (a cliActiveWorkHostAdapter) SubAgentQuestionFromFinish(child string, fp *message.Finish) (string, bool) {
	return a.coord.SubAgentQuestionFromFinish(child, fp)
}

func (a cliActiveWorkHostAdapter) BatchNodeStateLive(state string) bool {
	return a.coord.BatchNodeStateLive(state)
}

// deferReleaseRetainedRunScope and turnEndRelease are the two names
// agent_run.go calls; their bodies live in runtime/exec/mailbox. They stay
// in the root as one-line delegates because internal/agent/agent_run.go is
// ratcheted at 919 lines in .githooks/file_size_900_allowlist.txt and may
// not grow, so it cannot take the mailbox import these two names need.
func deferReleaseRetainedRunScope(call *SessionAgentCall) func() {
	return mailboxpkg.DeferReleaseRetainedRunScope(call)
}

var turnEndRelease = mailboxpkg.TurnEndRelease

type activeStallClock = drainctl.StallClock

func stallSetPhase(sessionID, kind, name string) { drainctl.StallSetPhase(sessionID, kind, name) }

// stallAbortClosure builds the abort closure armed onto the turn's stall
// clock: it marks the watchdog stalled (so handleStreamFailure takes the
// watchdog-stall branch), stores watchdog.CauseStall through the existing fire path
// (finish part written there), and cancels genCtx to unblock the turn.
func (a *sessionAgent) stallAbortClosure(
	sessionID string,
	watchdogCauseVal *atomic.Int32,
	toolMaxDuration, idleTimeout time.Duration,
	smartModel Model,
	cancel context.CancelFunc,
	forceStall func(),
) func(elapsed time.Duration) {
	return func(elapsed time.Duration) {
		if forceStall != nil {
			forceStall()
		}
		a.handleWatchdogFire(watchdog.CauseStall, elapsed, sessionID, watchdogCauseVal, toolMaxDuration, idleTimeout, smartModel)
		cancel()
	}
}

// sealFinalizationCandidate stays in the root because it has no production
// caller outside this package and its behavior is exercised by root white-box tests.
// It presents the persisted candidate to session-level TrySeal and must only
// run from the admission gate's publish step while the owner gate is held.
// Without an installed scope or facts reader it refuses without touching the database.
func sealFinalizationCandidate(ctx context.Context, execution *finalize.FinalizationExecution, messages message.Service, identity message.FinalizationIdentity, candidate gate.Candidate) (message.Message, error) {
	if execution == nil || execution.Scope.Store == nil || execution.LogicalID == "" {
		return message.Message{}, gate.ErrFinalizationFactsUnavailable
	}
	if execution.Scope.Store == nil || identity.Key != execution.Scope.Identity.LogicalCallID || execution.Scope.Identity.Generation <= 0 ||
		identity.Generation != uint64(execution.Scope.Identity.Generation) || identity.Revision > uint64(1<<63-1) {
		return message.Message{}, gate.ErrFinalizationScopeChanged
	}
	sealed, ok := coresession.CandidateOf(candidate.MessageID, candidate.Hash, identity)
	if !ok {
		return message.Message{}, gate.ErrFinalizationScopeChanged
	}
	outcome, err := execution.Scope.TrySeal(ctx, sealed, messages, execution.ScopeFacts)
	if err != nil {
		return message.Message{}, err
	}
	if outcome.Sealed || outcome.Accepted {
		return outcome.Message, nil
	}
	if outcome.Reason == coresession.AgentFinalizationSealCancelled {
		return message.Message{}, context.Canceled
	}
	// The owner composes or waits; never latch a failure for a deterministic
	// "not yet".
	return message.Message{}, gate.ErrFinalizationScopeChanged
}

// Keep the agent-side names while the remaining finalization wiring stays
// here; these aliases bridge the established agent surface to finalize.
type (
	FinalizationAuthorityRegistry = finalize.FinalizationAuthorityRegistry
)

func NewFinalizationAuthorityRegistry() *FinalizationAuthorityRegistry {
	return finalize.NewFinalizationAuthorityRegistry()
}

func finalizationExecutionFor(ctx context.Context, call SessionAgentCall) *finalize.FinalizationExecution {
	return finalize.FinalizationExecutionFor(ctx, call)
}

func isFinalizationCandidate(m message.Message) bool {
	return finalize.IsFinalizationCandidate(m)
}

// ErrFinalizationHooksIncomplete marks the installation of a partially filled
// hooks set, which is refused instead of silently running with missing steps.
var ErrFinalizationHooksIncomplete = finalize.FinalizationHooksIncompleteError()

// FinalizationDriverHooks is the single place W1 wires lanes L4 (BindScope,
// RecoverScope), L5 (FinalizeTurn) and L6 (OnCancel) into the driver. The zero
// value keeps the inert legacy behavior: no production call site invokes any
// hook today, and the flag-off path must stay byte-identical to main. With the
// flag on, W1 must install every hook; a partially filled set is an
// installation error (fail-closed), not a quiet no-op.
type FinalizationDriverHooks struct {
	// BindScope binds the finalization scope at driver start, before the
	// first step (L4).
	BindScope func(context.Context, SessionAgentCall) error
	// RecoverScope recovers the persisted candidate at start/restart
	// (RecoverCandidate + resumeCandidateSerial, L4).
	RecoverScope func(context.Context, *finalize.FinalizationExecution) (coresession.AgentFinalizationRecovery, error)
	// FinalizeTurn runs the wait/compose/seal loop at the end of a turn (L5).
	FinalizeTurn func(context.Context, *turnStream) error
	// OnCancel is the cancellation entry from the coordinator interrupt (L6).
	OnCancel func(sessionID string)
}

// IsZero reports whether no hook is installed.
func (h FinalizationDriverHooks) IsZero() bool {
	return h.BindScope == nil && h.RecoverScope == nil && h.FinalizeTurn == nil && h.OnCancel == nil
}

// Validate accepts the fully empty set (inert legacy behavior) and the fully
// installed set, and refuses a partially filled set by naming the unset hooks.
func (h FinalizationDriverHooks) Validate() error {
	var unset []string
	if h.BindScope == nil {
		unset = append(unset, "BindScope")
	}
	if h.RecoverScope == nil {
		unset = append(unset, "RecoverScope")
	}
	if h.FinalizeTurn == nil {
		unset = append(unset, "FinalizeTurn")
	}
	if h.OnCancel == nil {
		unset = append(unset, "OnCancel")
	}
	if len(unset) == 0 || len(unset) == 4 {
		return nil
	}
	return fmt.Errorf("%w: unset hooks: %s", ErrFinalizationHooksIncomplete, strings.Join(unset, ", "))
}

// ErrFinalizationComposeUnavailable refuses to rebuild the answer when there
// is nothing recomposable to rebuild; it is fail-closed, never a silent pass.
var ErrFinalizationComposeUnavailable = errors.New("finalization compose unavailable")

// FinalizationComposeInput carries what a recomposition needs: the turn, its
// execution, the cloned provisional answer, and a fresh stamp from
// gate.BeginCandidate.
type FinalizationComposeInput struct {
	Turn        *turnStream
	Execution   *finalize.FinalizationExecution
	Provisional message.Message
	Stamp       gate.Stamp
}

// FinalizationComposeFunc rebuilds the provisional answer under the fresh
// stamp and returns the persisted candidate; nil deps.Compose uses the
// built-in defaultComposeFinalizationCandidate.
type FinalizationComposeFunc func(context.Context, FinalizationComposeInput) (finalize.PersistedFinalizationCandidate, error)

// composeFinalizationCandidate rebuilds the provisional answer under a fresh
// stamp and writes the fresh stamp and persisted candidate back to the turn.
// FinalizeTurn runs after the callback sequence, so these fields are only
// touched here and by the loop itself.
func composeFinalizationCandidate(ctx context.Context, ts *turnStream, execution *finalize.FinalizationExecution, deps FinalizationWaitDeps) error {
	ts.mu.Lock()
	if ts.currentAssistant == nil {
		ts.mu.Unlock()
		return fmt.Errorf("%w: no provisional assistant answer to recompose", ErrFinalizationComposeUnavailable)
	}
	snapshot := ts.currentAssistant.Clone()
	ts.mu.Unlock()
	stamp, err := execution.Gate.BeginCandidate(ctx, execution.Read)
	if err != nil {
		return fmt.Errorf("finalization fresh stamp failed: %w", err)
	}
	var persisted finalize.PersistedFinalizationCandidate
	if deps.Compose != nil {
		persisted, err = deps.Compose(ctx, FinalizationComposeInput{
			Turn: ts, Execution: execution, Provisional: snapshot, Stamp: stamp,
		})
	} else {
		persisted, err = defaultComposeFinalizationCandidate(ctx, ts, execution, snapshot, stamp)
	}
	if err != nil {
		return err
	}
	ts.finalizationStamp = stamp
	ts.finalizationCandidate = persisted
	return nil
}

// defaultComposeFinalizationCandidate re-marks the cloned provisional answer
// with the fresh stamp identity and persists it; creds, role, tools and
// budgets are preserved by construction because it is the same turnStream.
func defaultComposeFinalizationCandidate(ctx context.Context, ts *turnStream, execution *finalize.FinalizationExecution, snapshot message.Message, stamp gate.Stamp) (finalize.PersistedFinalizationCandidate, error) {
	finish := snapshot.FinishPart()
	if finish == nil || !finish.Partial || finish.FinalizationKey != execution.LogicalID {
		return finalize.PersistedFinalizationCandidate{}, fmt.Errorf("%w: the provisional answer carries no recomposable candidate footer", ErrFinalizationComposeUnavailable)
	}
	identity := message.FinalizationIdentity{
		Key: execution.LogicalID, Generation: stamp.Epoch(),
		Revision: stamp.DurableRevision(), Serial: stamp.Serial(),
	}
	if err := snapshot.MarkFinalizationCandidate(identity); err != nil {
		return finalize.PersistedFinalizationCandidate{}, err
	}
	return finalize.PersistFinalizationCandidate(ctx, ts.a.sessions, ts.a.messages, execution.Scope, identity, snapshot)
}

// finalizationPublishClosure builds the publication gate.TrySeal calls back:
// it presents the turn's persisted candidate, verifies the accepted row, and
// reports a durable scope change through the scopeChanged flag so the loop can
// wait instead of recomposing. It runs only under the gate's mutex.
func finalizationPublishClosure(ts *turnStream, execution *finalize.FinalizationExecution, scopeChanged *bool) func(context.Context, gate.Candidate) error {
	return func(ctx context.Context, candidate gate.Candidate) error {
		persisted := ts.finalizationCandidate
		if candidate.MessageID != persisted.Candidate.MessageID || candidate.Hash != persisted.Candidate.Hash {
			*scopeChanged = true
			return gate.ErrFinalizationScopeChanged
		}
		accepted, err := finalize.PublishFinalizationCandidate(ctx, ts.a.sessions, ts.a.messages, execution.Scope, persisted.Identity, candidate)
		if err != nil {
			if errors.Is(err, gate.ErrFinalizationScopeChanged) {
				*scopeChanged = true
			}
			return err
		}
		// A successful publication clears the flag: the flag survives only
		// while the durable side keeps answering "not yet".
		finish := accepted.FinishPart()
		if !accepted.IsFinished() || accepted.ID != candidate.MessageID || accepted.SessionID != ts.call.SessionID ||
			finish == nil || finish.Reason != message.FinishReasonEndTurn ||
			finish.FinalizationKey != persisted.Identity.Key ||
			finish.FinalizationGeneration != persisted.Identity.Generation ||
			finish.FinalizationRevision != persisted.Identity.Revision ||
			finish.FinalizationSerial != persisted.Identity.Serial ||
			finish.FinalizationHash != candidate.Hash {
			return fmt.Errorf("%w: publisher returned no matching accepted row", gate.ErrFinalizationFactsUnavailable)
		}
		ts.mu.Lock()
		*ts.currentAssistant = accepted
		ts.mu.Unlock()
		return nil
	}
}

// FinalizationQueueCoordinator keeps the established agent-side name for the
// queue admission interface; the interface itself moved to finalize
// (task 114, lane agentfinal). internal/app asserts on this alias.
type FinalizationQueueCoordinator = finalize.QueueCoordinator

// NewFinalizationBindScopeHook builds the driver-start BindScope hook (lane
// L4). The returned hook binds the finalization scope of one logical call
// from an already trusted capability: it resolves the call identity through
// finalizationLogicalIdentity, refuses any conflict with that capability
// (fail-closed), and installs the trusted authorities in the driver registry
// through bindFinalizationDriverCall. A call without bound authorities is
// inert and reports no error, matching the legacy flag-off behavior.
//
// The hook must be invoked in the frozen S1 order: after
// restoreFinalizationCallContext validated the carried capability, and
// before the first provider step. It never duplicates or replaces that
// restore, and it changes identity transport only: frozen policy,
// credentials, tools, budgets and model settings stay untouched.
func NewFinalizationBindScopeHook(agent *sessionAgent) func(context.Context, SessionAgentCall) error {
	return func(ctx context.Context, call SessionAgentCall) error {
		if call.FinalizationAuthorities.Requirement() == nil {
			return nil
		}
		if agent == nil {
			return coresession.ErrAgentFinalizationDriverUnavailable
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		trusted, err := finalize.FinalizationLogicalIdentity(call.FinalizationAuthorities, call.SessionID, call.LogicalCallID)
		if err != nil {
			return err
		}
		if trusted != call.LogicalCallID {
			return coresession.ErrAgentFinalizationChanged
		}
		return agent.bindFinalizationDriverCall(call)
	}
}

// restoreFinalizationCallContext preserves trusted capabilities across mailbox
// handoffs without deriving authority from a session ID or driver generation.
func (a *sessionAgent) restoreFinalizationCallContext(ctx context.Context, call *SessionAgentCall) (context.Context, error) {
	if call == nil {
		return nil, gate.ErrFinalizationFactsUnavailable
	}
	guardCtx, cancel := context.WithTimeout(ctx, a.effectiveSessionPreambleMaxDuration())
	defer cancel()
	validated, err := call.FinalizationAuthorities.RestoreCall(guardCtx, call.SessionID, call.LogicalCallID)
	if err != nil {
		return nil, err
	}
	call.FinalizationAuthorities = coresession.CaptureAgentFinalizationContext(validated)
	// Preserve the caller's lifetime, not the bounded validation context.
	return call.FinalizationAuthorities.Restore(ctx)
}

// bindFinalizationIdentity changes only identity transport, not frozen policy,
// credentials, tools, budgets, model settings or construction owners.
func (a *sessionAgent) bindFinalizationDriverCall(call SessionAgentCall) error {
	requirement := call.FinalizationAuthorities.Requirement()
	if requirement == nil {
		return nil
	}
	for _, identity := range requirement.Authorities {
		if identity.SessionID != call.SessionID {
			continue
		}
		if call.DriverGeneration == 0 {
			if identity.NodeID != "" || call.FinalizationAuthorities.RequiresManagedDriver() || a.isSubAgent {
				return coresession.ErrAgentFinalizationDriverUnavailable
			}
			return nil
		}
		if a.coord == nil {
			return coresession.ErrAgentFinalizationDriverUnavailable
		}
		drivers := a.coord.SubAgentDrivers()
		if drivers == nil {
			return coresession.ErrAgentFinalizationDriverUnavailable
		}
		return drivers.BindFinalizationIdentity(a, call)
	}
	return nil
}

// rootFinalizationGeneration is the durable generation of a root run's
// finalization record: one root incarnation, generation 1.
const rootFinalizationGeneration = 1

// startExecution is the Run entry (agent_run.go): the root bind, then the
// wiring's driver start. A nil wiring (flag off) is the no-op pass-through:
// the context, the call and a no-op cleanup come back unchanged.
func (a *sessionAgent) startExecution(ctx context.Context, call SessionAgentCall) (context.Context, SessionAgentCall, func(), error) {
	return a.finalizationWiring().bindRootFinalization(ctx, a, call)
}

// bindRootFinalization binds the owner's finalization record for a FRESH root
// call: retire stale active incarnations of the session, bind identity
// generation 1, carry the authority in the context and on the call, register
// it in the process registry so runner-side batch commits can admit, then
// run the existing driver start. A call that already carries a requirement
// for its own session (descendants, queue-managed calls), a sub-agent call,
// a driver-bound call, or a session without the finalization service skips
// the bind and passes straight through. Rebinding an identity whose record
// already left the active phases (an accepted rerun) applies no
// finalization and reports no error: the call runs the legacy path. Every
// other bind failure fails closed and refuses the run.
func (w *finalizationWiring) bindRootFinalization(ctx context.Context, a *sessionAgent, call SessionAgentCall) (context.Context, SessionAgentCall, func(), error) {
	if w == nil || w.FinalizationComponent == nil {
		return ctx, call, func() {}, nil
	}
	if !rootBindEligible(a, call) {
		return passThroughExecution(ctx, w, call)
	}
	svc, ok := a.sessions.(coresession.AgentFinalizationService)
	if !ok {
		return passThroughExecution(ctx, w, call)
	}
	if w.Authorities() == nil {
		return nil, call, nil, errors.New("finalization wiring: authority registry unavailable")
	}
	if w.Store() == nil {
		return nil, call, nil, errors.New("finalization wiring: store unavailable")
	}
	if _, err := w.RetireStaleActive(ctx, call.SessionID, call.LogicalCallID); err != nil {
		return nil, call, nil, err
	}
	authority, err := svc.BindAgentFinalization(ctx, coresession.AgentFinalizationIdentity{
		SessionID: call.SessionID, LogicalCallID: call.LogicalCallID, Generation: rootFinalizationGeneration,
	})
	if err != nil {
		if errors.Is(err, coresession.ErrAgentFinalizationChanged) {
			// The logical call's record already left the active phases (an
			// accepted rerun): finalization is not applicable, the call
			// goes legacy without an execution.
			return ctx, call, func() {}, nil
		}
		return nil, call, nil, err
	}
	boundCtx, err := coresession.WithAgentFinalizationContext(ctx, authority)
	if err != nil {
		return nil, call, nil, err
	}
	call.FinalizationAuthorities = coresession.CaptureAgentFinalizationContext(boundCtx)
	unregisterAuthority := w.Authorities().Register(call.SessionID, authority)
	execCtx, unregisterExecution, err := w.startExecution(boundCtx, call)
	if err != nil {
		unregisterAuthority()
		return nil, call, nil, err
	}
	var once sync.Once
	cleanup := func() {
		once.Do(func() {
			unregisterAuthority()
			if execCtx != nil && execCtx.Err() != nil {
				// The run unwound through cancellation while its record is
				// still active: the incarnation is over, mark it cancelled
				// so the terminal vocabulary and the ticket fencing agree.
				retireCtx, retireCancel := context.WithTimeout(context.WithoutCancel(execCtx), 5*time.Second)
				defer retireCancel()
				if _, retireErr := w.RetireCancelledLogical(retireCtx, call.SessionID, call.LogicalCallID); retireErr != nil {
					slog.Warn("Failed to retire the cancelled finalization record",
						"session_id", call.SessionID, "err", retireErr)
				}
			}
			unregisterExecution()
		})
	}
	return execCtx, call, cleanup, nil
}

// rootBindEligible reports whether the call is a fresh root incarnation that
// may bind its own finalization record.
func rootBindEligible(a *sessionAgent, call SessionAgentCall) bool {
	if a == nil || a.isSubAgent || call.DriverGeneration != 0 {
		return false
	}
	if call.SessionID == "" || call.LogicalCallID == "" {
		return false
	}
	if requirement := call.FinalizationAuthorities.Requirement(); requirement != nil {
		for _, identity := range requirement.Authorities {
			if identity.SessionID == call.SessionID {
				return false
			}
		}
	}
	return true
}

// newTurnCheckpointWriter builds the turn's checkpoint writer, adapting the
// sessionAgent-owned collaborators (interval config, runWg accounting,
// message persistence) into the turnstep component's host fields (task
// #114; state and ticker goroutine live in turnstep.TurnCheckpointWriter).
func newTurnCheckpointWriter(a *sessionAgent, sessionID string, genCtx context.Context, sessionLock *sync.Mutex, assistant **message.Message, stall *drainctl.StallClock) *turnCheckpointWriter {
	return &turnCheckpointWriter{
		SessionID: sessionID, GenCtx: genCtx, SessionLock: sessionLock,
		Assistant: assistant, Stall: stall, Interval: a.checkpointInterval,
		RunWgAdd:      func() { a.runWg.Add(1) },
		RunWgDone:     a.runWg.Done,
		UpdateMessage: a.messages.Update,
	}
}

const (
	// defaultFinalizationPollInterval covers changes that are invisible to the
	// in-process change signal (work in other processes, quiet durable moves).
	// Child-owned by finalize.DefaultFinalizationPollInterval (task 225).
	defaultFinalizationPollInterval = finalize.DefaultFinalizationPollInterval
	// defaultFinalizationMaxRecompositions bounds a runaway recompose loop.
	// Child-owned by finalize.DefaultFinalizationMaxRecompositions (task 225).
	defaultFinalizationMaxRecompositions = finalize.DefaultFinalizationMaxRecompositions
)

// The FinalizationWaitPhase/Status surface below keeps its agent-root
// identities; the types are child-owned by runtime/batch/batchcore/finalize
// (task 225 finalwiring lane).
type FinalizationWaitPhase = finalize.FinalizationWaitPhase

const (
	FinalizationPhaseSealing   = finalize.FinalizationPhaseSealing
	FinalizationPhaseWaiting   = finalize.FinalizationPhaseWaiting
	FinalizationPhaseComposing = finalize.FinalizationPhaseComposing
	FinalizationPhasePaused    = finalize.FinalizationPhasePaused
	FinalizationPhaseAccepted  = finalize.FinalizationPhaseAccepted
	FinalizationPhaseFailed    = finalize.FinalizationPhaseFailed
)

type FinalizationWaitStatus = finalize.FinalizationWaitStatus

// FinalizationWaitDeps carries the collaborators of the FinalizeTurn hook.
type FinalizationWaitDeps struct {
	// Settler settles reaction debts once per wait entry (lane L3).
	Settler session.AgentFinalizationDebtSettler
	// Compose rebuilds the provisional answer; nil uses the built-in
	// recomposition (see finalization_recompose.go).
	Compose FinalizationComposeFunc
	// PollInterval bounds every wait; <=0 means defaultFinalizationPollInterval.
	PollInterval time.Duration
	// MaxRecompositions bounds recompositions; <0 means the default, 0
	// legally forbids recomposition.
	MaxRecompositions int
	// OnState is an optional observer of every phase transition.
	OnState func(FinalizationWaitStatus)
}

// ErrFinalizationRecomposeLimit refuses to keep recomposing a candidate that
// can never become fresh enough; the value is child-owned by
// finalize.FinalizationRecomposeLimitError (task 225 finalwiring lane; the
// child sentinel is private behind the accessor, no exported mutable vars).
var ErrFinalizationRecomposeLimit = finalize.FinalizationRecomposeLimitError()

// NewFinalizationFinalizeTurnHook builds the L5 FinalizeTurn hook: the
// wait/compose/seal loop that runs at the end of a finalization-aware turn.
// The loop body is child-owned by finalize.RunFinalizationWait behind the
// finalize.FinalizationWaitTurn port (task 225 finalwiring lane); this
// agent-root function keeps the outside-package identity and adapts the
// turnStream plus the agent-root publish/compose closures to the port.
func NewFinalizationFinalizeTurnHook(deps FinalizationWaitDeps) func(context.Context, *turnStream) error {
	return func(ctx context.Context, ts *turnStream) error {
		return finalize.RunFinalizationWait(ctx, finalizationWaitTurn{ts: ts, deps: deps}, finalize.FinalizationWaitLoopDeps{
			PollInterval:      deps.PollInterval,
			MaxRecompositions: deps.MaxRecompositions,
			Settler:           deps.Settler,
			OnState:           deps.OnState,
		})
	}
}

// finalizationWaitTurn adapts the agent-root turnStream (exec/agentrun
// domain) and the agent-root closures finalizationPublishClosure and
// composeFinalizationCandidate (agent_tool.go, other lane's file) to the
// child-owned finalize.FinalizationWaitTurn port. It exists only inside this
// file; the port has 6 members.
type finalizationWaitTurn struct {
	ts   *turnStream
	deps FinalizationWaitDeps
}

func (t finalizationWaitTurn) Execution() *finalize.FinalizationExecution { return t.ts.finalization }

func (t finalizationWaitTurn) Stamp() gate.Stamp { return t.ts.finalizationStamp }

func (t finalizationWaitTurn) Candidate() gate.Candidate { return t.ts.finalizationCandidate.Candidate }

func (t finalizationWaitTurn) SessionID() string { return t.ts.call.SessionID }

func (t finalizationWaitTurn) Publish(scopeChanged *bool) func(context.Context, gate.Candidate) error {
	return finalizationPublishClosure(t.ts, t.ts.finalization, scopeChanged)
}

func (t finalizationWaitTurn) Compose(ctx context.Context, execution *finalize.FinalizationExecution) error {
	return composeFinalizationCandidate(ctx, t.ts, execution, t.deps)
}

// The three turnStream methods below moved verbatim out of the deleted
// finalization_execution.go (DM6 extracted the pure finalize cluster to
// runtime/batch/batchcore/finalize); they stay in the agent root because
// turnStream/sessionAgent are exec/agentrun domain (DM7 destination:
// finalization_methods.go).

func (ts *turnStream) beginFinalizationStep(ctx context.Context) error {
	ts.finalizationStamp = gate.Stamp{}
	if ts.finalization == nil {
		return nil
	}
	stamp, err := ts.finalization.Gate.BeginCandidate(ctx, ts.finalization.Read)
	if err != nil {
		return err
	}
	ts.finalizationStamp = stamp
	return nil
}

// markFinalizationStep runs under the assistant lock, before adding a final footer.
func (ts *turnStream) markFinalizationStep() error {
	stamp := ts.finalizationStamp
	if !stamp.BelongsTo(ts.finalization.Gate) || stamp.Serial() == 0 || ts.fenceCheckpoint == nil {
		return gate.ErrFinalizationFactsUnavailable
	}
	if err := ts.currentAssistant.MarkFinalizationCandidate(message.FinalizationIdentity{
		Key: ts.finalization.LogicalID, Generation: stamp.Epoch(),
		Revision: stamp.DurableRevision(), Serial: stamp.Serial(),
	}); err != nil {
		return err
	}
	ts.currentAssistant.CheckpointGeneration = ts.fenceCheckpoint()
	return nil
}

// persistFinalizationCandidate replaces the plain step write for a candidate
// footer. A stale candidate is dropped (no candidate is recorded) and is not a
// turn error: the owner composes again.
func (ts *turnStream) persistFinalizationCandidate(snap message.Message) error {
	ts.finalizationCandidate = finalize.PersistedFinalizationCandidate{}
	finish := snap.FinishPart()
	if finish == nil || ts.finalization.Scope.Store == nil {
		return gate.ErrFinalizationFactsUnavailable
	}
	persisted, err := finalize.PersistFinalizationCandidate(ts.genCtx, ts.a.sessions, ts.a.messages, ts.finalization.Scope, finish.FinalizationIdentity(), snap)
	if errors.Is(err, gate.ErrFinalizationScopeChanged) {
		return nil
	}
	if err != nil {
		return err
	}
	ts.finalizationCandidate = persisted
	return nil
}
