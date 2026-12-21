package agent

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchcore"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchcore/modelcontrol"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/batchdispatch"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchmeta"
	mailboxpkg "github.com/PHPCraftdream/rush/internal/agent/runtime/exec/mailbox"
	sessionowner "github.com/PHPCraftdream/rush/internal/agent/runtime/exec/sessionowner"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/sessionprompt"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/interrupt"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/provauth"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	batchsession "github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	sessionlock "github.com/PHPCraftdream/rush/internal/session/proc/sessionlock"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/google/uuid"
)

type (
	batchModelControl = modelcontrol.Control[BatchInvocation]
)

func modelInvocationAtCall(ctx context.Context, inv BatchInvocation, call fantasy.ToolCall) (BatchInvocation, error) {
	inv.SessionID = tools.GetSessionFromContext(ctx)
	inv.MessageID = tools.GetMessageFromContext(ctx)
	inv.CallID = call.ID
	inv.Policy.MessageID = inv.MessageID
	inv.Policy.SupportsImages = tools.GetSupportsImagesFromContext(ctx)
	inv.Policy.ModelName = tools.GetModelNameFromContext(ctx)
	inv.Policy.RoleContract = parentRoleContractFrom(ctx)
	if inv.Policy.RoleContract != nil {
		inv.Policy.RoleContract = inv.Policy.RoleContract.Clone()
	}
	if opts := callOptionsFrom(ctx); opts != nil {
		if opts.AgentDepthSet {
			if inv.AgentDepthSet && opts.MaxAgentDepth > inv.AgentDepth {
				return BatchInvocation{}, errors.New("agent depth cannot be increased")
			}
			inv.AgentDepth = opts.MaxAgentDepth
			inv.AgentDepthSet = true
		} else if !inv.AgentDepthSet {
			inv.AgentDepth = DefaultAgentDepth
			inv.AgentDepthSet = true
		}
		if inv.Policy.DiskBindingID == "" && tools.IsCustomDiskProvider(opts.DiskProvider) {
			if opts.DiskBindingID == "" {
				return BatchInvocation{}, fmt.Errorf("%w: a custom disk provider must carry its binding handle before the call options are shared", ErrDiskProviderUnavailable)
			}
			inv.Policy.DiskBindingID = opts.DiskBindingID
		}
		inv.Policy.DiskProvider = inv.Policy.DiskBindingID != ""
	}
	inv.Policy.FolderScope = folderScopeSpecFrom(ctx)
	inv.Policy.RunAllowlist = runAllowlistSpecFrom(ctx)
	// The calling session's own answer route: absent marker = a
	// top-level session whose operator/UI/orchestrator surface is the
	// established route; present marker = a batch incarnation
	// inheriting its durable payload value. A no-route caller therefore
	// mints only no-route agent leaves.
	inv.QuestionRoute = true
	if route, ok := batchmeta.BatchQuestionRouteFrom(ctx); ok {
		inv.QuestionRoute = route
	}
	// A template-pinned DiskBindingID propagates verbatim: nested batches
	// and Add inherit the binding, never re-resolving to another provider.
	return inv, nil
}

func newBatchModelTools(c batchModelControl, inv BatchInvocation, reg *toolwrap.PolicyLeafRegistry) []fantasy.AgentTool {
	return modelcontrol.NewTools(c, reg, func(ctx context.Context, call fantasy.ToolCall) (BatchInvocation, string, error) {
		bound, err := modelInvocationAtCall(ctx, inv, call)
		return bound, bound.SessionID, err
	}, inv.WorkerStopScope)
}

func modelBatchSpec(raw modelcontrol.Spec, inv BatchInvocation, reg *toolwrap.PolicyLeafRegistry) (jobbatch.Spec, error) {
	return buildModelBatchSpec(raw, inv, reg, nil, false)
}

func modelBatchSpecForAdmission(raw modelcontrol.Spec, inv BatchInvocation, reg *toolwrap.PolicyLeafRegistry, resolver batchinst.MCPCapabilityResolver) (jobbatch.Spec, error) {
	return buildModelBatchSpec(raw, inv, reg, resolver, true)
}

func buildModelBatchSpec(raw modelcontrol.Spec, inv BatchInvocation, reg *toolwrap.PolicyLeafRegistry, resolver batchinst.MCPCapabilityResolver, admission bool) (jobbatch.Spec, error) {
	depth := inv.AgentDepth
	if !inv.AgentDepthSet {
		depth = DefaultAgentDepth
	}
	return modelcontrol.BuildSpec(raw, depth, modelcontrol.SpecDeps{
		HasRegistry: reg != nil, MaxDepth: batchcore.DefaultMaxDepth, MaxNodes: batchcore.DefaultMaxNodes,
		Measure: measureModelBatchSpecs,
		BuildLeaf: func(it modelcontrol.Item, path string, leafCap int) (*jobbatch.TaskSpec, error) {
			return buildModelBatchLeaf(it, path, leafCap, inv, reg, resolver, admission)
		},
	})
}

func measureModelBatchSpecs(specs []jobbatch.Spec) (int, int, error) {
	depth, nodes, _, err := batchinst.SpecNodes(specs, batchAdmissionTool)
	return depth, nodes, err
}

func batchModelSpecNodes(items []modelcontrol.Item, inv BatchInvocation, reg *toolwrap.PolicyLeafRegistry, resolver batchinst.MCPCapabilityResolver) ([]jobbatch.Spec, error) {
	return modelcontrol.BuildAddNodes(items, inv.AgentDepth, inv.CallID, func(raw modelcontrol.Spec, depth int) (jobbatch.Spec, error) {
		wrapped := inv
		wrapped.AgentDepth = depth
		return modelBatchSpecForAdmission(raw, wrapped, reg, resolver)
	}, rewriteModelBatchLeaf)
}

// Keep the executor's full payload encoding so retry hashes stay byte-identical.
func rewriteModelBatchLeaf(task *jobbatch.TaskSpec, callID string, maxDepth *int) error {
	var payload batchLeafPayload
	if err := json.Unmarshal(task.Payload, &payload); err != nil {
		return err
	}
	if maxDepth != nil && (payload.Tool == modelkit.AgentToolName || payload.Tool == tools.AgenticFetchToolName) &&
		(payload.AgentDepth == nil || *payload.AgentDepth > *maxDepth) {
		return errors.New("batch_add agent leaf exceeds trusted depth")
	}
	payload.ToolCallID = callID
	raw, err := json.Marshal(payload)
	if err == nil {
		task.Payload = raw
	}
	return err
}

func buildModelBatchLeaf(it modelcontrol.Item, callPath string, leafCap int, inv BatchInvocation, reg *toolwrap.PolicyLeafRegistry, resolver batchinst.MCPCapabilityResolver, admission bool) (*jobbatch.TaskSpec, error) {
	if batchControlTarget(it.Tool) {
		return nil, fmt.Errorf("control-plane tool %q cannot be a batch leaf", it.Tool)
	}
	leaf, e := reg.ResolveForContext(toolwrap.WithRoleToolContract(context.Background(), inv.Policy.RoleContract), it.Tool)
	if e != nil || leaf == nil {
		return nil, fmt.Errorf("tool %q unavailable in calling pinned toolset", it.Tool)
	}
	input, e := batchCanonicalInput(string(it.Input))
	if e != nil {
		return nil, fmt.Errorf("tool %q input: %w", it.Tool, e)
	}
	var selectedRoleContract *session.RoleContract
	if it.Tool == modelkit.AgentToolName {
		if err := validateAgentRoleInput(input); err != nil {
			return nil, err
		}
		var selected struct {
			Role RequestedModelRole `json:"role"`
		}
		if err := json.Unmarshal(input, &selected); err != nil {
			return nil, err
		}
		if selected.Role != "" && !selected.Role.Builtin() {
			cfg, cfgErr := configForBatchInvocation(inv)
			if cfgErr != nil {
				return nil, cfgErr
			}
			selectedRoleContract, e = ResolveRoleContract(cfg, string(selected.Role), inv.Policy.RoleContract)
			if e != nil {
				return nil, e
			}
		}
	}
	// Normalize the leaf's own tool-input timeout intent once, at
	// ingress, exactly like the direct path: a terminate intent feeds
	// the SAME timeout variable the explicit string form fills, a
	// wake_only intent rides durably in the payload.
	intent, e := batchinst.ParseTimeoutParam(it.Tool, string(input))
	if e != nil {
		return nil, e
	}
	if it.Timeout != "" && intent != nil {
		// An item deadline and a nested tool-input timeout are two
		// unresolvable authorities on one leaf: refuse rather than
		// silently prefer one.
		return nil, errors.New("item timeout and the leaf tool input's timeout are ambiguous; provide at most one")
	}
	leafPayload := batchLeafPayload{Tool: it.Tool, ToolCallID: fmt.Sprintf("%s-item-%s", inv.CallID, callPath), SessionID: inv.SessionID, Input: input, RegistryID: inv.RegistryID, Policy: &inv.Policy, QuestionRoute: inv.QuestionRoute, SelectedRoleContract: cloneRoleContractForCall(selectedRoleContract)}
	if it.Tool == modelkit.AgentToolName || it.Tool == tools.AgenticFetchToolName {
		leafPayload.AgentDepth = &leafCap
	}
	timeout := time.Duration(0)
	if it.Timeout != "" {
		timeout, e = time.ParseDuration(it.Timeout)
		if e != nil || timeout <= 0 {
			return nil, errors.New("timeout must be a positive duration")
		}
	} else if intent != nil {
		if intent.Kind == batchinst.TimeoutTerminateAndWake {
			timeout = intent.Duration
		} else {
			leafPayload.Timeout = &batchLeafTimeoutSpec{
				Kind:    batchinst.TimeoutWakeOnly,
				Seconds: intent.Seconds,
			}
		}
	}
	if it.Tool == tools.BashToolName || it.Tool == tools.RunCommandToolName {
		// Explicit item/tool-input timeouts zero the leaf wall watchdog; idle survives.
		wall, idle := jobTimeoutDefaultsForInvocation(inv)
		wallSeconds := 0
		if it.Timeout == "" && intent == nil && wall > 0 {
			wallSeconds = int(wall / time.Second)
		}
		idleSeconds := max(int(idle/time.Second), 0)
		leafPayload.BackgroundJobWallTimeoutSeconds, leafPayload.BackgroundJobIdleQuietSeconds = &wallSeconds, &idleSeconds
	}
	payload, e := json.Marshal(leafPayload)
	if e != nil {
		return nil, e
	}
	kind := batchLeafKind(it.Tool)
	group := ""
	if kind == batchdispatch.KindMCP {
		if resolver != nil {
			mcp, ok := resolver(kind, it.Tool)
			if !ok {
				return nil, fmt.Errorf("%w: %q", batchinst.ErrBatchMCPCapabilityUnknown, it.Tool)
			}
			group, _, e = batchinst.ClassifyLeaf(kind, it.Tool, mcp, batchAdmissionPolicy())
			if e != nil {
				return nil, e
			}
		} else if admission {
			return nil, fmt.Errorf("%w: %q", batchinst.ErrBatchMCPCapabilityUnknown, it.Tool)
		}
	} else {
		group, _, e = batchinst.ClassifyLeaf(kind, it.Tool, batchinst.MCPCapability{}, batchAdmissionPolicy())
		if e != nil {
			return nil, e
		}
	}
	return &jobbatch.TaskSpec{Kind: kind, Group: group, Payload: payload, Timeout: timeout}, nil
}

// Batch group names. The set is closed; "" is the explicit default group.
// The batch group/profile model moved to batchinst (batch_profile.go,
// 2026-11-30 lane agentbatch); these root aliases keep the anchored root
// callers and tests identical.
const (
	batchGroupIO          = batchinst.BatchGroupIO
	batchGroupCLIDriver   = batchinst.BatchGroupCLIDriver
	batchGroupAgentDriver = batchinst.BatchGroupAgentDriver
	batchGroupDefault     = batchinst.BatchGroupDefault
)

// batchGroupRankOf is the read-only rank lookup replacing the former
// root rank map (batchinst owns the table unexported; 2026-11-30 review
// correction: no exported mutable map).
func batchGroupRankOf(group string) int {
	rank, _ := batchinst.BatchGroupRank(group)
	return rank
}

var (
	errBatchCapInvalid       = batchinst.ErrBatchCapInvalid
	errBatchGlobalTooSmall   = batchinst.ErrBatchGlobalTooSmall
	errBatchMissingGroup     = batchinst.ErrBatchMissingGroup
	errBatchUnknownGroupName = batchinst.ErrBatchUnknownGroupName
	errBatchRankConflict     = batchinst.ErrBatchRankConflict
)

type BatchProfileCaps = batchinst.BatchProfileCaps

type BatchProfile = batchinst.BatchProfile

func validateBatchRanks(ranks map[string]int) error { return batchinst.ValidateBatchRanks(ranks) }

func NewBatchProfile(caps BatchProfileCaps) (*BatchProfile, error) {
	return batchinst.NewBatchProfile(caps)
}

func NewBatchProfileFromMap(groups map[string]int, global int) (*BatchProfile, error) {
	return batchinst.NewBatchProfileFromMap(groups, global)
}

func NewBatchProfileDefault() (*BatchProfile, error) { return batchinst.NewBatchProfileDefault() }

// buildCall assembles the SessionAgentCall for the current agent + model
// state. Extracted so InterruptAndSend can queue a call shaped exactly like
// runInternal would.
//
// pinned is ALWAYS non-nil: every caller resolves from the session DB or
// config defaults before calling buildCall. This ensures session-scoped model
// overrides are respected even on cross-process paths (e.g., interrupt requeue).
func (c *coordinator) buildCall(ctx context.Context, sessionID, prompt string, pinned *resolvedOverrides, attachments []message.Attachment) (SessionAgentCall, error) {
	if pinned == nil {
		return SessionAgentCall{}, errors.New("buildCall: pinned is required; caller must resolve session models first")
	}

	model := pinned.smart

	maxTokens := model.CatwalkCfg.DefaultMaxTokens
	if model.ModelCfg.MaxTokens != 0 {
		maxTokens = model.ModelCfg.MaxTokens
	}

	if !model.CatwalkCfg.SupportsImages && attachments != nil {
		filteredAttachments := make([]message.Attachment, 0, len(attachments))
		for _, att := range attachments {
			if att.IsText() {
				filteredAttachments = append(filteredAttachments, att)
			}
		}
		attachments = filteredAttachments
	}

	// pinned.providerCfg was resolved from the SAME snapshot pinned.smart
	// came from (task #341/P1-1) -- a live c.cfg.Config() read here would
	// reintroduce the torn-read this whole `pinned` threading exists to
	// close, since buildCall may run well after resolveSessionModels did
	// (e.g. for a queued replacement call, per the comment below).
	providerCfg := pinned.providerCfg
	if providerCfg.ID == "" {
		return SessionAgentCall{}, errModelProviderNotConfigured
	}
	// A per-call --allow-peak-hours waives the window here too.
	if opts := callOptionsFrom(ctx); opts == nil || !opts.AllowPeakHours {
		if err := checkPeakHours(providerCfg); err != nil {
			return SessionAgentCall{}, err
		}
	}

	mergedOptions, temp, topP, topK, freqPenalty, presPenalty := mergeCallOptions(sessionID, model, providerCfg)
	sessionSystemPrompt := c.sessionPromptForCall(ctx, sessionID, pinned)

	pinnedSmart := model
	// R1-1: carry whatever per-call options the arming context holds so a
	// queued replacement (InterruptAndSend) keeps its own policy when it
	// eventually starts, however long the queue delay is.
	callOpts := callOptionsFrom(ctx)
	if callOpts != nil {
		EnsureCallBuildScope(callOpts)
	}
	autoResumed, backgroundJobNotice := sessionprompt.NoticeFlagsFrom(ctx)

	call := SessionAgentCall{
		SessionID:            sessionID,
		Prompt:               prompt,
		Attachments:          attachments,
		MaxOutputTokens:      maxTokens,
		ProviderOptions:      mergedOptions,
		Temperature:          temp,
		TopP:                 topP,
		TopK:                 topK,
		FrequencyPenalty:     freqPenalty,
		PresencePenalty:      presPenalty,
		SystemPromptOverride: sessionSystemPrompt,
		// Preserve the accepted call's policy when this run is queued as a
		// mailbox follow-up and later executed under the owner's context.
		CallOptions:  callOpts,
		RoleContract: modelkit.CloneRoleContractFromCallOptions(callOpts),
		// R3-4: this call's restricted-run policy, armed at turn start; the
		// uncompiled spec travels too so the durable queue can persist it.
		RunAllowlist:        runAllowlistFrom(ctx),
		RunAllowlistSpec:    runAllowlistSpecFrom(ctx),
		FolderScopeSpec:     folderScopeSpecFrom(ctx),
		SmartModel:          &pinnedSmart,
		LogicalCallID:       uuid.New().String(), // P2-1: generate stable ID once
		AutoResumed:         autoResumed,
		BackgroundJobNotice: backgroundJobNotice,
		IsDrain:             sessionprompt.IsDrainCallFrom(ctx),
	}
	// Stamp the entry-channel origin at BUILD time, not message-creation
	// time: the call may be queued as an InterruptAndSend replacement and
	// drained much later under a DIFFERENT turn's context, so the sender's
	// origin must travel on the call struct itself.
	call.Origin = sessionprompt.CallOriginFrom(ctx)
	// R12-H2b §2.2: a run armed with an execution requirement envelope
	// stamps it onto the built call so durable producers can persist and
	// carry it (diskRequirementForCall reads this field first).
	if callOpts != nil && callOpts.Requirement != nil {
		call.DiskRequirement = callOpts.Requirement
	}
	// Pinning matters more here than in runInternal: this call is QUEUED as a
	// replacement and may not start for a while, so the gap between "options
	// computed" and "turn starts" is unbounded rather than a few lines.
	pinned.pin(&call)
	// A batch delegation child's freshly built call (interrupt replacement,
	// interrupt tick, InterruptAndSend) must carry the delegation's frozen
	// question capability and its shaped child toolset — buildCall resolves
	// from the caller's context and cannot know them.
	if err := c.inheritBatchQuestionState(ctx, sessionID, &call); err != nil {
		return SessionAgentCall{}, err
	}
	return call, nil
}

// Session ownership delegates and reserved-ownership context plumbing
// moved from agent_ownership.go into this existing root file (task #114).
// promptHash delegates to sessionowner.PromptHash (task #114 pure move:
// the safe-log prompt hashing helper lives with the durable-enqueue
// producer; the agent root's orphan-outbox regression test reaches it by
// the original unexported name).
func promptHash(prompt string) string {
	return sessionowner.PromptHash(prompt)
}

// getMailbox returns the per-session mailbox for sessionID, creating it
// lazily on first touch. Delegate to sessionowner.Component.GetMailbox
// (moved by task #114; see the component's doc there for the full
// lifetime contract).
func (a *sessionAgent) getMailbox(sessionID string) *mailboxpkg.Mailbox {
	return a.sessionOwnershipComponent().GetMailbox(sessionID)
}

// tryReserveSession is now a thin wrapper around mailbox.Submit (design §3,
// stage 2 step 1 of the migration — see
// docs/plans/2026-08-04-session-owner-mailbox-design.md §7).
// Delegate to sessionowner.Component.TryReserveSession (moved by task
// #114; the full epoch-handling contract doc lives on the component).
func (a *sessionAgent) tryReserveSession(call SessionAgentCall, reserveCancel context.CancelFunc) (becomeOwner bool, epoch uint64) {
	return a.sessionOwnershipComponent().TryReserveSession(call, reserveCancel)
}

// ReserveExclusive atomically claims exclusive ownership of sessionID's
// mailbox WITHOUT starting a turn (task #614; delegate to
// sessionowner.Component.ReserveExclusive, moved by task #114 — the full
// hold/cancel/epoch contract doc lives on the component).
func (a *sessionAgent) ReserveExclusive(ctx context.Context, sessionID string) (holdCtx context.Context, epoch uint64, cancel context.CancelFunc, ok bool) {
	return a.sessionOwnershipComponent().ReserveExclusive(ctx, sessionID)
}

// ReleaseExclusive drops a reservation taken by ReserveExclusive WITHOUT
// running a turn — used on every "cannot proceed" bail-out path so the
// session does not stay stuck reporting busy. Delegate to
// sessionowner.Component.ReleaseExclusive (moved by task #114).
func (a *sessionAgent) ReleaseExclusive(sessionID string, epoch uint64, cancel context.CancelFunc) {
	a.sessionOwnershipComponent().ReleaseExclusive(sessionID, epoch, cancel)
}

// releaseSessionReservation clears the busy slot claimed by
// tryReserveSession, atomically checking for and returning any call queued
// in the meantime via mailbox.DrainOrRelease (design §3). Delegate to
// sessionowner.Component.ReleaseSessionReservation (moved by task #114;
// the P0-3 lost-wakeup rationale lives on the component).
func (a *sessionAgent) releaseSessionReservation(sessionID string, epoch uint64) (SessionAgentCall, bool) {
	return a.sessionOwnershipComponent().ReleaseSessionReservation(sessionID, epoch)
}

// drainOrReleaseMerged is runTurn's end-of-turn drain, folding in the OS-level
// session lock release (round 11 review, HIGH-1). Delegate to
// sessionowner.Component.DrainOrReleaseMerged (moved by task #114; the
// four-outcome lk/orphaned contract doc lives on the component).
func (a *sessionAgent) drainOrReleaseMerged(sessionID string, epoch uint64, lk *sessionlock.SessionLock, runCancel context.CancelFunc) (SessionAgentCall, bool) {
	return a.sessionOwnershipComponent().DrainOrReleaseMerged(sessionID, epoch, lk, runCancel)
}

// abandonOwnershipWithHandoff releases mailbox ownership and starts detached
// runs for any work left in the mailbox. This is the correct finalizer for
// error paths that exit ownership without a live turn loop, ensuring that
// queued calls are not stranded without a runner. Delegate to
// sessionowner.Component.AbandonOwnershipWithHandoff (moved by task #114;
// the P2-1/P2-5 rationale lives on the component).
func (a *sessionAgent) abandonOwnershipWithHandoff(sessionID string, epoch uint64) {
	a.sessionOwnershipComponent().AbandonOwnershipWithHandoff(sessionID, epoch)
}

// restartOrphaned starts one detached goroutine per entry in calls — the
// sessionAgent-level equivalent of coordinator.startDetachedRun (P0-B).
// Delegate to sessionowner.Component.RestartOrphaned (moved by task #114;
// kept as a separate alias name for existing call sites and tests).
func (a *sessionAgent) restartOrphaned(calls []SessionAgentCall) error {
	return a.sessionOwnershipComponent().RestartOrphaned(calls)
}

// RestartOrphanedWithRetry durably enqueues calls for recovery by the run
// queue pump (task #340, ROUND 3 migration). Delegate to
// sessionowner.Component.RestartOrphanedWithRetry (moved by task #114;
// the P0-2 sync-enqueue and P0-3 outbox rationale lives on the
// component). Renamed from the unexported restartOrphanedWithRetry: the
// sessionowner.Host port requires the exported name so the root's
// *sessionAgent can implement the port.
func (a *sessionAgent) RestartOrphanedWithRetry(calls []SessionAgentCall) error {
	return a.sessionOwnershipComponent().RestartOrphanedWithRetry(calls)
}

// HoldDurableContinuationOwner pins a row-keyed Continuation owner through
// the agent's bound capability manager so a queued provider-backed call's
// disk binding cannot be pruned before the pump rebuilds. New thin
// delegate for the sessionowner.Host port (task #114): the component
// cannot reach holdDurableContinuationOwner/DiskProviderRegistry directly
// (root-unexported, import cycle), so the port carries bindingID/rowKey
// instead of a registry reference.
func (a *sessionAgent) HoldDurableContinuationOwner(bindingID, rowKey string) (func(), bool) {
	return holdDurableContinuationOwner(a.diskCapsRef(), bindingID, rowKey)
}

// DiskProviderUnavailable returns the agent package's disk-provider
// availability sentinel to the child-owned sessionowner port.
func (a *sessionAgent) DiskProviderUnavailable() error { return ErrDiskProviderUnavailable }

// SummarizeQueuedError returns the agent package's queued-summarize sentinel to
// the child-owned sessionowner port.
func (a *sessionAgent) SummarizeQueuedError() error { return ErrSummarizeQueued }

// The activity-notify and watchdog-bump context plumbing now lives in
// internal/agent/runtime/policy/provauth/notify.go (target_owner=provauth).
// These thin delegates preserve the previous package-agent call sites.

// activityNotifyContextKey and watchdogBumpContextKey are unexported in
// provauth; package agent reaches the plumbing only through the delegates
// below.

// withActivityNotify delegates to provauth.WithActivityNotify.
func withActivityNotify(ctx context.Context, lk *sessionlock.SessionLock) context.Context {
	return provauth.WithActivityNotify(ctx, lk)
}

// notifyActivity delegates to provauth.NotifyActivity.
func notifyActivity(ctx context.Context) { provauth.NotifyActivity(ctx) }

// withWatchdogBump delegates to provauth.WithWatchdogBump.
func withWatchdogBump(ctx context.Context, bump func()) context.Context {
	return provauth.WithWatchdogBump(ctx, bump)
}

// notifyWatchdog delegates to provauth.NotifyWatchdog.
func notifyWatchdog(ctx context.Context) { provauth.NotifyWatchdog(ctx) }

// reservedOwnershipContextKey is the context key under which ExecuteRun
// (internal/app) publishes an already-held mailbox ownership era for
// sessionAgent.Run to CONTINUE instead of re-claiming.
type reservedOwnershipContextKey struct{}

// reservedOwnership is the owner token ExecuteRun obtains by winning the
// atomic mailbox reservation (ReserveExclusive -> mailbox.beginCompact)
// BEFORE any per-run side effects (round-2 SDK review R2-1/R2-3), then
// publishes on the run's context. sessionAgent.Run consumes it to continue
// that era — the same RunWithReservedOwnership-shaped handoff — instead of
// racing a fresh mailbox.Submit() that would either double-reserve or lose
// to the era this very caller already holds.
//
// The token is deliberately ONE-SHOT (claimed): the coordinator's
// 401/transient retry loop calls currentAgent.Run once per attempt, and
// every attempt after the first must do a normal fresh reservation,
// because the previous attempt's runOwned defer has already released the
// era. A stale claim attempt would otherwise present a dead epoch to
// rebindDispatcher.
type reservedOwnership struct {
	sessionID string
	epoch     uint64
	// cancel releases the placeholder context ReserveExclusive created.
	// Run invokes it only AFTER rebindDispatcher has repointed the
	// mailbox's dispatcherCancel at the turn loop's own runCancel, exactly
	// like RunWithReservedOwnership does.
	cancel context.CancelFunc
	// onHandoff, when non-nil, is invoked immediately before ownership's
	// release responsibility transfers into runOwned's defer. ExecuteRun
	// uses it to disarm its own bail-out ReleaseExclusive defer (ExecuteRun
	// can return on cancellation while the turn goroutine is still running,
	// so a blind release defer would end a live era under a running turn).
	onHandoff func()

	claimed atomic.Bool
}

// claim consumes the token exactly once. Returns false for every caller
// after the first.
func (r *reservedOwnership) claim() bool {
	return r.claimed.CompareAndSwap(false, true)
}

// WithReservedOwnership returns a child of ctx carrying the ownership era
// (epoch) the caller already holds for sessionID. See reservedOwnership.
func WithReservedOwnership(ctx context.Context, sessionID string, epoch uint64, cancel context.CancelFunc, onHandoff func()) context.Context {
	return context.WithValue(ctx, reservedOwnershipContextKey{}, &reservedOwnership{
		sessionID: sessionID,
		epoch:     epoch,
		cancel:    cancel,
		onHandoff: onHandoff,
	})
}

// reservedOwnershipFrom returns the token published on ctx, or nil.
func reservedOwnershipFrom(ctx context.Context) *reservedOwnership {
	token, _ := ctx.Value(reservedOwnershipContextKey{}).(*reservedOwnership)
	return token
}

// ClearReservedOwnership returns a child of ctx on which reservedOwnershipFrom
// finds no token (a typed nil under the same key): a later Run on that context
// takes the normal mailbox.Submit path even though an ancestor context carried
// an era. Used by ExecuteRun's reviewer pass — a second turn on the same
// session in the same process must queue like any fresh call, never continue
// (or stale-claim) the primary turn's one-shot era token.
func ClearReservedOwnership(ctx context.Context) context.Context {
	return context.WithValue(ctx, reservedOwnershipContextKey{}, (*reservedOwnership)(nil))
}

// ---------------------------------------------------------------------------
// Tick and send half of the interrupt extraction (task #114): thin delegates
// and port adapters over *coordinator for the interrupt package's ticker,
// tick handling and send paths (Tree/Durable/TickOps/SendOps ports). Pure code
// move from coordinator_interrupt.go — bodies unchanged except for the
// recorded port substitutions (see docs/plans ledger).

// startInterruptTicker delegates to the interrupt package's ticker loop
// over the coordinator's Tick port.
func (c *coordinator) startInterruptTicker(ctx context.Context, sessionID string) <-chan struct{} {
	return interrupt.StartTicker(c, c, c, ctx, sessionID)
}

func (c *coordinator) handleInterruptTick(ctx context.Context, sessionID string) (bool, error) {
	return interrupt.HandleTick(c, c, c, ctx, sessionID)
}

func (c *coordinator) handleInterruptTickObserved(ctx context.Context, sessionID string, observeDelivery func(string), beforeDelivery func() error) (bool, error) {
	return interrupt.HandleTickObserved(c, c, c, ctx, sessionID, observeDelivery, beforeDelivery)
}

// InterruptAndSend delegates to the interrupt package's send path over the
// coordinator's Tree + Durable + SendOps ports.
func (c *coordinator) InterruptAndSend(ctx context.Context, sessionID, prompt string, smart, fast *ModelOverride, attachments ...message.Attachment) error {
	return interrupt.InterruptAndSend(c, c, c, ctx, sessionID, prompt, smart, fast, attachments...)
}

// startDetachedRun delegates to interrupt.StartDetachedRun over the
// coordinator's Durable + SendOps ports. Retained as a coordinator method
// only because the existing root tests call it directly (release_gate_queue_pump_test.go,
// p0_2_cross_process_test.go, interrupt_generation_test.go,
// holder_abandonment_test.go, batch_question_durable_test.go,
// agent_ownership_disk_provider_test.go); classification and behavior live
// entirely in the interrupt package.
func (c *coordinator) startDetachedRun(ctx context.Context, call SessionAgentCall) error {
	return interrupt.StartDetachedRun(c, c, ctx, call)
}

// interruptTickStopsFor delegates to the interrupt package's exported
// TickStopsFor classification (wrap/errors.Is semantics unchanged) over the
// host's exact sentinels: ErrDiskProviderNotDurable (= diskport's sentinel)
// and the host's ErrDiskProviderUnavailable. Retained as a package-level
// helper because the root tests call it directly (drain_epoch_test.go).
func interruptTickStopsFor(err error) bool {
	return interrupt.TickStopsFor(diskSentinelHost{}, err)
}

// diskSentinelHost satisfies interrupt.Durable for interruptTickStopsFor's
// classification-only delegate: it exposes the host's exact sentinels and
// nothing else.
type diskSentinelHost struct{}

func (diskSentinelHost) DiskUnavailable() error { return ErrDiskProviderUnavailable }

// Sessions adapts c.sessions onto interrupt.TickOps/SendOps.
func (c *coordinator) Sessions() session.Service { return c.sessions }

// Messages adapts c.messages onto interrupt.TickOps.
func (c *coordinator) Messages() message.Service { return c.messages }

// ReadyWait adapts c.readyWg.Wait onto interrupt.SendOps.
func (c *coordinator) ReadyWait() error { return c.readyWg.Wait() }

// InjectTick adapts the interruptInjectTick var onto interrupt.TickOps; read
// once at ticker start, matching the pre-move read site.
func (c *coordinator) InjectTick() time.Duration { return interruptInjectTick }

// TickTimeout adapts interruptTickOperationTimeout onto interrupt.TickOps.
func (c *coordinator) TickTimeout() time.Duration { return interruptTickOperationTimeout }

// OwnDeferredCallScope adapts ownDeferredCallScope onto interrupt.TickOps/SendOps;
// the *buildResourceScope close is surfaced as a plain func.
func (c *coordinator) OwnDeferredCallScope(ctx context.Context) (context.Context, func(), bool) {
	ownedCtx, scope := ownDeferredCallScope(ctx)
	if scope == nil {
		return ctx, nil, false
	}
	return ownedCtx, scope.Close, true
}

// PrepareIdleContinuation folds the tick idle branch's resolveSessionModels
// + buildCall + PrepareContinuation + prep.applyTo (the unexported
// resolvedOverrides/preparedContinuation types cannot cross the port); the
// resolve-error label keeps the tick's exact historical text.
func (c *coordinator) PrepareIdleContinuation(ctx context.Context, sessionID, prompt string) (SessionAgentCall, func(), error) {
	resolved, resolveErr := c.resolveSessionModels(ctx, sessionID)
	if resolveErr != nil {
		return SessionAgentCall{}, nil, fmt.Errorf("failed to resolve session models for interrupt tick: %w", resolveErr)
	}
	call, buildErr := c.buildCall(ctx, sessionID, prompt, resolved, nil)
	if buildErr != nil {
		return SessionAgentCall{}, nil, buildErr
	}
	prep, prepErr := c.PrepareContinuation(ctx, sessionID, nil)
	if prepErr != nil {
		return SessionAgentCall{}, nil, prepErr
	}
	prep.applyTo(&call)
	// PrepareContinuation returns a nil preparation for a session without an
	// execution fence (the ordinary idle case); applyTo is nil-safe, the field is not.
	var release func()
	if prep != nil {
		release = prep.release
	}
	return call, release, nil
}

// RestorePendingInjectRow adapts restorePendingInjectRow onto interrupt.TickOps.
func (c *coordinator) RestorePendingInjectRow(ctx context.Context, pi *session.PendingInject) error {
	return c.restorePendingInjectRow(ctx, pi)
}

// ReconcileInterruptInjectEnqueue adapts reconcileInterruptInjectEnqueue onto
// interrupt.TickOps.
func (c *coordinator) ReconcileInterruptInjectEnqueue(ctx context.Context, pi session.PendingInject, idempotencyKey string) error {
	return c.reconcileInterruptInjectEnqueue(ctx, pi, idempotencyKey)
}

// HoldDurableContinuationOwner adapts holdDurableContinuationOwner(c.diskCaps)
// onto interrupt.Durable.
func (c *coordinator) HoldDurableContinuationOwner(bindingID, rowKey string) (func(), bool) {
	return holdDurableContinuationOwner(c.diskCaps, bindingID, rowKey)
}

// ReleaseDurableContinuationOwner adapts releaseDurableContinuationOwner
// onto interrupt.Durable.
func (c *coordinator) ReleaseDurableContinuationOwner(bindingID, rowKey string) {
	releaseDurableContinuationOwner(c.diskCaps, bindingID, rowKey)
}

// RecreatePendingInjectRow adapts recreatePendingInjectRow onto
// interrupt.Durable.
func (c *coordinator) RecreatePendingInjectRow(ctx context.Context, call SessionAgentCall) error {
	return c.recreatePendingInjectRow(ctx, call)
}

// FinalizationOnCancel adapts finalizationOnCancel onto interrupt.Durable.
func (c *coordinator) FinalizationOnCancel(sessionID string) { c.finalizationOnCancel(sessionID) }

// DiskUnavailable adapts ErrDiskProviderUnavailable (agent-owned sentinel)
// onto interrupt.Durable.
func (c *coordinator) DiskUnavailable() error { return ErrDiskProviderUnavailable }

// BuildInterruptCall folds InterruptAndSend's applyModelOverrides /
// resolveSessionModels + buildCall prefix (the unexported resolvedOverrides
// type cannot cross the port); the caller-supplied label keeps each entry
// point's exact historical resolve-error text.
func (c *coordinator) BuildInterruptCall(ctx context.Context, sessionID, prompt string, smart, fast *ModelOverride, attachments []message.Attachment, resolveErrLabel string) (SessionAgentCall, error) {
	var pinned *resolvedOverrides
	if smart != nil || fast != nil {
		resolved, applyErr := c.applyModelOverrides(ctx, sessionID, smart, fast)
		if applyErr != nil {
			return SessionAgentCall{}, applyErr
		}
		pinned = resolved
	} else {
		// No explicit overrides: resolve from session DB or config defaults.
		// This ensures that an interrupt respects the session's persisted model
		// override (if any) rather than falling back to the shared/global model.
		resolved, resolveErr := c.resolveSessionModels(ctx, sessionID)
		if resolveErr != nil {
			return SessionAgentCall{}, fmt.Errorf("%s %w", resolveErrLabel, resolveErr)
		}
		pinned = resolved
	}
	return c.buildCall(ctx, sessionID, prompt, pinned, attachments)
}

// startExecution delegates the driver start to the child-owned component.
// A nil wiring is the flag-off no-op.
func (w *finalizationWiring) startExecution(ctx context.Context, call SessionAgentCall) (context.Context, func(), error) {
	if w == nil || w.FinalizationComponent == nil {
		return ctx, func() {}, nil
	}
	return w.StartExecution(ctx, call)
}

// finalizationTurnTarget adapts the agent-root turnStream (exec/agentrun
// domain) and the agent-owned wait/compose/seal hook to the child-owned
// finalize.FinalizationTurnPort (2 members).
type finalizationTurnTarget struct {
	ts   *turnStream
	deps FinalizationWaitDeps
}

func (t finalizationTurnTarget) HasExecution() bool { return t.ts != nil && t.ts.finalization != nil }

func (t finalizationTurnTarget) Finalize(ctx context.Context) error {
	return NewFinalizationFinalizeTurnHook(t.deps)(ctx, t.ts)
}

// DurableQuestionFacts exposes the coordinator's bound batch facts to the
// optional finalization guard; a coord-less fixture keeps the legacy shape.
func (t finalizationWaitTurn) DurableQuestionFacts() any {
	if t.ts == nil || t.ts.a == nil || t.ts.a.coord == nil {
		return nil
	}
	return t.ts.a.coord.BatchCutoverFacts()
}

// finalizationWaitDeps projects the child component collaborators into the
// agent-root FinalizationWaitDeps used by the FinalizeTurn hook.
func (w *finalizationWiring) finalizationWaitDeps() FinalizationWaitDeps {
	if w == nil || w.FinalizationComponent == nil {
		return FinalizationWaitDeps{}
	}
	return FinalizationWaitDeps{
		Settler:           w.Settler(),
		PollInterval:      w.Poll(),
		MaxRecompositions: -1,
	}
}

// finalizeTurn is the driver exit from runTurn; the nil/legacy-turn policy
// is child-owned (finalize.FinalizationComponent.FinalizeTurn).
func (w *finalizationWiring) finalizeTurn(ctx context.Context, ts *turnStream) error {
	if w == nil || w.FinalizationComponent == nil || ts == nil || ts.finalization == nil {
		return nil
	}
	return w.FinalizeTurn(ctx, finalizationTurnTarget{ts: ts, deps: w.finalizationWaitDeps()})
}

// finalizationOnCancel is the cancellation entry from the coordinator
// interrupt path; a nil wiring keeps it silent.
func (c *coordinator) finalizationOnCancel(sessionID string) {
	if w := c.finalizationWiring(); w != nil && w.FinalizationComponent != nil {
		w.CancelSession(sessionID)
	}
}

// finalizationWiring returns the wiring installed on the agent's coordinator.
func (a *sessionAgent) finalizationWiring() *finalizationWiring {
	if a == nil || a.coord == nil {
		return nil
	}
	finalization, ok := a.coord.Finalization().(coordinatorFinalizationAdapter)
	if !ok {
		return nil
	}
	return finalization.f
}

// passThroughExecution adapts the wiring driver start to the entry
// signature for calls that skip the root bind.
func passThroughExecution(ctx context.Context, w *finalizationWiring, call SessionAgentCall) (context.Context, SessionAgentCall, func(), error) {
	execCtx, unregister, err := w.startExecution(ctx, call)
	return execCtx, call, unregister, err
}

// finalizationWiring returns the wiring installed on the coordinator.
func (c *coordinator) finalizationWiring() *finalizationWiring {
	if c == nil {
		return nil
	}
	return c.finalization
}

// FinalizationWiringDeps carries everything the composition root (internal/app)
// owns and the wiring needs. Enabled=false must produce a nil wiring and zero
// side effects.
type FinalizationWiringDeps struct {
	Enabled     bool
	Conn        *sql.DB
	Messages    message.Service
	NoticeStore *batchsession.SessionNoticeStore
	DataDir     string
	Install     *BatchInstall
	// Authorities is the process-wide owner-to-authority registry the
	// composition root builds once when the flag is on and also hands to
	// the batch commit identity; the root bind registers the bound
	// authority here so runner-side commits can admit without a call
	// context. Optional for direct assembly, required by the root bind.
	Authorities *FinalizationAuthorityRegistry
	ResultGate  session.FinalizationTerminalGate
}
