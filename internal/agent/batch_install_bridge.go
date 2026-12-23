package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/provider/cliprovider"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/batchdispatch"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent/state"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchflow"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst/installwire"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/drainctl"
	mailboxpkg "github.com/PHPCraftdream/rush/internal/agent/runtime/exec/mailbox"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/turnstep"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/callbeat"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	usagepolicy "github.com/PHPCraftdream/rush/internal/agent/runtime/policy/usage"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	batchsession "github.com/PHPCraftdream/rush/internal/session"
	sessionlock "github.com/PHPCraftdream/rush/internal/session/proc/sessionlock"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// coordinatorBridgeFallback wires the trusted invocation and the one ingress
// authority into the CLI bridge. The bridge's call ID and no-fallback behavior
// remain in cliprovider.
func coordinatorBridgeFallback(ctx context.Context) cliprovider.ToolBridge {
	return childagent.CoordinatorBridgeFallback(ctx,
		func(ctx context.Context) (childagent.BridgeInvocation, bool) {
			inv, ok := state.BridgeInvocationFrom(ctx)
			return childagent.BridgeInvocation{
				RegistryID: inv.RegistryID, AgentDepth: inv.AgentDepth, AgentDepthSet: inv.AgentDepthSet,
			}, ok
		},
		func(inv childagent.BridgeInvocation) (*toolwrap.PolicyLeafRegistry, func(*session.RoleContract) childagent.PinnedInvoke, error) {
			bind := installwire.ProcessBinding(processBatchBinding)
			if bind == nil {
				return nil, nil, nil
			}
			ingress := bind.ingress
			registry, err := ingress.Registry(inv.RegistryID)
			if err != nil {
				return nil, nil, err
			}
			return registry, func(roleContract *session.RoleContract) childagent.PinnedInvoke {
				wall, idle := bind.coord.resolveBackgroundJobTimeouts(ctx)
				return func(ctx context.Context, leaf fantasy.AgentTool, call fantasy.ToolCall) (fantasy.ToolResponse, error) {
					if call.Name == tools.AskQuestionToolName {
						return leaf.Run(ctx, call)
					}
					return batchPinnedInvoke(ingress, BatchInvocation{
						RegistryID: inv.RegistryID,
						AgentDepth: inv.AgentDepth, AgentDepthSet: inv.AgentDepthSet,
						Origin:                      "cli_bridge",
						BackgroundJobDefaultTimeout: wall, BackgroundJobDefaultIdleTimeout: idle, BackgroundJobDefaultsSet: true,
						Policy: batchLeafPolicyContext{RegistryID: inv.RegistryID, RestrictedToolset: registry.ToolsetFingerprint(), RoleContract: roleContract},
					})(ctx, leaf, call)
				}
			}, nil
		},
	)
}

// batchInvocationSpec adapts the root-owned BatchInvocation template onto
// the toolwrap.Invocation port: immutable call-site identity ops. Every op
// returns a NEW view; the template value inside is never mutated (same
// semantics as the original by-value copies).
type batchInvocationSpec struct{ inv BatchInvocation }

func (s batchInvocationSpec) RegistryID() string { return s.inv.RegistryID }

func (s batchInvocationSpec) DispatchContext(ctx context.Context) context.Context {
	return toolwrap.WithRoleToolContract(ctx, s.inv.Policy.RoleContract)
}

// ForIdentity names id on both registry identities and defaults an empty
// restricted toolset to id (the original deferred dispatch's first
// assignment block).
func (s batchInvocationSpec) ForIdentity(id string) toolwrap.Invocation {
	next := s.inv
	next.RegistryID = id
	next.Policy.RegistryID = id
	if next.Policy.RestrictedToolset == "" {
		next.Policy.RestrictedToolset = id
	}
	return batchInvocationSpec{next}
}

// ForLiveIdentity re-names ONLY the registry identities (the original
// post-holdPinned re-assignment; the restricted toolset is untouched).
func (s batchInvocationSpec) ForLiveIdentity(id string) toolwrap.Invocation {
	next := s.inv
	next.RegistryID = id
	next.Policy.RegistryID = id
	return batchInvocationSpec{next}
}

// batchIngressInvoke enters the ONE authority for the resolved leaf under
// the identity-rewritten invocation view (invokeBatchWithCallContext with
// the binding's ingress). The ingress is CAPTURED at construction — the
// original tool field was assigned from bind.ingress once at arming —
// while the RegistryKnown probe keeps its late lookup (the original read
// t.bind.ingress.Registry per dispatch). The typed assertion back onto
// batchInvocationSpec is safe: the ingress mints its views only through
// ForIdentity/ForLiveIdentity on the spec installed at construction.
func batchIngressInvoke(bind *batchCoordinatorBinding) func(context.Context, toolwrap.Invocation, fantasy.AgentTool, fantasy.ToolCall) (fantasy.ToolResponse, error) {
	ingress := bind.ingress
	return func(ctx context.Context, inv toolwrap.Invocation, leaf fantasy.AgentTool, call fantasy.ToolCall) (fantasy.ToolResponse, error) {
		return invokeBatchWithCallContext(ctx, ingress, inv.(batchInvocationSpec).inv, leaf, call)
	}
}

// diskConstructionOwners translates the ingress's (registryID, instance)
// owner pair onto the root capability manager's typed owner key. It holds
// the BINDING, not the manager pointer: the original closures read
// t.bind.diskBindings at every acquire/release execution, so a re-bound
// manager stays visible to already-armed tools. The key shape (kind
// diskOwnerConstruction) and therefore liveness/prune timing are identical
// to the original holdConstruction key construction.
type diskConstructionOwners struct {
	bind *batchCoordinatorBinding
}

func (o diskConstructionOwners) Acquire(registryID, instance string) error {
	return o.bind.diskBindings.acquire(diskOwnerKey{kind: diskOwnerConstruction, instance: instance, registryID: registryID})
}

func (o diskConstructionOwners) AcquireConstruction(registryID, instance string) error {
	return o.bind.diskBindings.acquireConstruction("", registryID, instance)
}

func (o diskConstructionOwners) Release(registryID, instance string) {
	o.bind.diskBindings.release(diskOwnerKey{kind: diskOwnerConstruction, instance: instance, registryID: registryID})
}

// newBatchIngressShell arms one work tool through the moved ingress shell,
// passing the root-owned pin, registry and acquisition/release through the
// narrow DeferredBuild/Invocation ports. deferred selects the deferred
// (shared default toolset) binding shape; the pinned shape carries the
// captured task-agent child scope instead.
func newBatchIngressShell(tool fantasy.AgentTool, leaves *toolwrap.PolicyLeafRegistry, bind *batchCoordinatorBinding, inv BatchInvocation, deferred bool) *toolwrap.BatchIngressTool {
	shell := &toolwrap.BatchIngressTool{
		AgentTool: tool,
		Registry:  leaves,
		Inv:       batchInvocationSpec{inv},
		Invoke:    batchIngressInvoke(bind),
		Captured: func(leaf fantasy.AgentTool) toolwrap.CapturedRegistrar {
			// typed-nil normalization: a nil *pctCapturedAgentTool must not
			// arm the registrar interface (the ingress checks nil to pick
			// the no-captured path).
			if captured := childagent.CapturedAgentToolFrom(leaf); captured != nil {
				return captured
			}
			return nil
		},
		DiskUnavailable: func() error { return ErrDiskProviderUnavailable },
	}
	if deferred {
		shell.Bind = &toolwrap.DeferredBuild{
			Pin:           func() (string, error) { return bind.pin(leaves) },
			RegistryKnown: func(id string) bool { _, err := bind.ingress.Registry(id); return err == nil },
			Owners:        diskConstructionOwners{bind},
		}
		return shell
	}
	shell.PctChildScope = toolwrap.CapturedScopeFromTool(tool)
	return shell
}

// R11F (M3): flag-on tool assembly. The decorated tool slice is pinned into
// a fresh leaf registry and every batch-admissible WORK tool is re-armed so
// its invocation enters the ONE authority (batchRuntime.Invoke). The old
// async/stall wrappers are NOT installed on this path; hooks, restricted-run
// gating and permissions run exactly once — inside the pinned leaf the
// executor resolves.

// batchWorkTarget reports whether a constructed tool is a batch-admissible
// work leaf: the D1 complement (never a control-plane tool) restricted to
// the families the R11A admission validator can classify. Tools outside
// every family (todos, rush_info, ...) keep their direct pinned
// leaf — forcing them through the ingress would only convert every call
// into errBatchUnknownTool.
// Completeness inventory (R11F round-2), per non-wrapped tool of the D1
// complement:
//
//   - todos: (iii) WORK — it MUTATES session state (writes the session's
//     todo list that the worker turns read back). It IS wrapped below: it
//     is batch-admissible (batchinst.IsIOTool), so its invocation enters the ONE
//     authority like any other state-changing leaf. The admission validator
//     classifies it in the io group.
//   - batch_status/batch_output/batch_stop: (i) D1 CONTROLS —
//     control-plane (batchControlTarget/BatchNonWorkTarget), never
//     batch-wrapped.
//   - rush_info, rush_logs: (ii) NOT WORK — pure read-only host/process
//     introspection with no external effect and no session-state mutation;
//     direct pinned leaf.
//   - read_delegation_transcript: (ii) NOT WORK — read-only transcript
//     inspection; direct pinned leaf.
//   - list_mcp_resources, read_mcp_resource: (ii) NOT WORK — read-only MCP
//     resource listing/reading (no execution, no external mutation); direct
//     pinned leaf.
//   - ask-adjacent (ask_question and every wake/loop/inspect/inject
//     control): (i) D1 control (batchControlTarget) — never wrapped.
//
// Every category-(iii) tool above is covered by the batchinst.IsIOTool /
// agent / agentic_fetch / mcp_ admission below; if a future WORK tool is
// added, it MUST join one of those families or it silently keeps a direct
// pinned leaf (this comment is the review anchor).
func batchWorkTarget(name string) bool {
	return installwire.WorkTarget(name, batchControlTarget, batchinst.IsIOTool)
}

// batchFamilyDelivery is the per-family delivery choice of a batch-armed work
// tool: agent and agentic_fetch are DETACHED (a delegation returns the batch
// started text in-turn and the child runs detached -- the legacy async_tool
// contract; a synchronous wait would make the parent's tool call wait for a
// child that may itself be waiting for the parent's answer, or for a gate the
// parent turn opens); every other work family stays synchronous.
func batchFamilyDelivery(name string) batchDeliveryChoice {
	return installwire.FamilyDelivery(name, batchDeliveryChoice{Mode: batchDeliveryDetached}, batchDeliveryChoice{Mode: batchDeliverySync})
}

// errBatchIngressTool fails closed: the ingress could not be armed (pin
// failure), so the tool refuses instead of falling back to the old path.
type errBatchIngressTool struct {
	fantasy.AgentTool
	err error
}

func (t errBatchIngressTool) Run(ctx context.Context, call fantasy.ToolCall) (fantasy.ToolResponse, error) {
	return installwire.NewRefusedTool(t.AgentTool, t.err).Run(ctx, call)
}

// newBatchWorkToolBuild uses the default context for shared tool assembly.
func newBatchWorkToolBuild(bind *batchCoordinatorBinding, list []fantasy.AgentTool, scope *buildResourceScope, deferred bool) (toolwrap.PolicyToolBuild, error) {
	return newBatchWorkToolBuildForContext(context.Background(), bind, list, scope, deferred)
}

func newBatchWorkToolBuildForContext(ctx context.Context, bind *batchCoordinatorBinding, list []fantasy.AgentTool, scope *buildResourceScope, deferred bool) (toolwrap.PolicyToolBuild, error) {
	var registerRelease func(func())
	if scope != nil {
		registerRelease = scope.Register
	}
	return installwire.BuildWorkTools(ctx, list, registerRelease, deferred, installwire.WorkToolPorts[*session.RoleContract]{
		Pin:     bind.pin,
		Owners:  diskConstructionOwners{bind},
		Role:    toolwrap.RoleContractForToolBuild,
		Allows:  toolwrap.RoleContractAllowsName,
		Control: batchControlTarget,
		IO:      batchinst.IsIOTool,
		WrapQuestion: func(tool fantasy.AgentTool) fantasy.AgentTool {
			return batchAgentAskQuestionTool{AgentTool: tool}
		},
		NoWindow: func() bool { return inlineWindowDisabledFor(bind) },
		Arm: func(tool fantasy.AgentTool, leaves *toolwrap.PolicyLeafRegistry, role *session.RoleContract, template installwire.WorkToolTemplate, deferred bool) fantasy.AgentTool {
			wall, idle := bind.coord.resolveBackgroundJobTimeouts(ctx)
			inv := BatchInvocation{
				RegistryID:                      template.RegistryID,
				Origin:                          "coordinator",
				Delivery:                        batchDeliveryChoice{Mode: batchDeliverySync},
				BackgroundEscape:                batchEscapeNever,
				BackgroundJobDefaultTimeout:     wall,
				BackgroundJobDefaultIdleTimeout: idle,
				BackgroundJobDefaultsSet:        true,
				Policy: batchLeafPolicyContext{
					RegistryID:        template.RegistryID,
					RestrictedToolset: template.RestrictedToolset,
					RoleContract:      cloneRoleContractForCall(role),
				},
			}
			if template.Detached {
				inv.Delivery.Mode = batchDeliveryDetached
			}
			if template.AutoEscape {
				inv.BackgroundEscape = batchEscapeAuto
				inv.Delivery.Window = installwire.InlineWindow.String()
			}
			return newBatchIngressShell(tool, leaves, bind, inv, deferred)
		},
	})
}

// ErrSummarizeQueued is returned by Summarize when the session is busy and
// the request has been queued for execution after the current task finishes.
var ErrSummarizeQueued = turnstep.SummarizeQueuedError()

var (
	_ turnstep.TurnBudgetPort     = (*sessionAgent)(nil)
	_ turnstep.SummarizeUsagePort = (*sessionAgent)(nil)
	_ turnstep.RecoveryHost       = (*sessionAgent)(nil)
)

// tryAdmitRun atomically admits one unit of work: it returns the matching
// runWg.Done release as a method value alongside the ok flag so the caller
// can `defer done()` at its former defer site without touching runWg
// directly (EX-0H; also the reuse seam for keepalive). ok is false when
// shutdown has already begun and nothing was registered.
func (a *sessionAgent) tryAdmitRun() (done func(), ok bool) {
	if !a.tryAdmitRunWg() {
		return nil, false
	}
	return a.runWg.Done, true
}

func (a *sessionAgent) TryAdmitRun() (func(), bool) { return a.tryAdmitRun() }

func (a *sessionAgent) GetMailbox(sessionID string) *mailboxpkg.Mailbox {
	return a.getMailbox(sessionID)
}

func (a *sessionAgent) AbandonOwnershipWithHandoff(sessionID string, epoch uint64) {
	a.abandonOwnershipWithHandoff(sessionID, epoch)
}

func (a *sessionAgent) EffectiveStreamWatchdogTick() time.Duration {
	return a.effectiveStreamWatchdogTick()
}

func (a *sessionAgent) StreamIdleTimeoutCfg() time.Duration      { return a.streamIdleTimeoutCfg() }
func (a *sessionAgent) TimeoutHardCapCfg() time.Duration         { return a.timeoutHardCapCfg() }
func (a *sessionAgent) TimeoutExtendsOnProgressCfg() bool        { return a.timeoutExtendsOnProgressCfg() }
func (a *sessionAgent) DataDirCfg() string                       { return a.dataDirCfg() }
func (a *sessionAgent) LockOptionsCfg() []sessionlock.LockOption { return a.lockOptionsCfg() }

func (a *sessionAgent) openrouterCost(m fantasy.ProviderMetadata) *float64 {
	return usagepolicy.OpenrouterCost(m)
}

func (a *sessionAgent) updateSessionUsage(model Model, sess *session.Session, u fantasy.Usage, overrideCost *float64) float64 {
	return usagepolicy.UpdateSessionUsage(model, sess, u, overrideCost)
}

func (a *sessionAgent) OpenrouterCost(m fantasy.ProviderMetadata) *float64 {
	return usagepolicy.OpenrouterCost(m)
}

func (a *sessionAgent) UpdateSessionUsage(model agentcall.Model, sess *session.Session, u fantasy.Usage, overrideCost *float64) float64 {
	return a.updateSessionUsage(model, sess, u, overrideCost)
}

func (a *sessionAgent) recordMessageUsage(ctx context.Context, sessionID, messageID string, model Model, usageValue fantasy.Usage, costDelta float64, estimated bool) {
	usagepolicy.NewMessageUsageComponent(a).RecordMessageUsage(ctx, sessionID, messageID, model, usageValue, costDelta, estimated)
}

func (a *sessionAgent) RecordMessageUsage(ctx context.Context, sessionID, messageID string, model agentcall.Model, usage fantasy.Usage, costDelta float64, estimated bool) {
	a.recordMessageUsage(ctx, sessionID, messageID, model, usage, costDelta, estimated)
}

func (a *sessionAgent) RecordMessageUsageStore() usagepolicy.MessageUsageStore { return a.messages }

func (a *sessionAgent) CacheKeepAliveSessions() session.Service { return a.sessions }
func (a *sessionAgent) CacheKeepAlivePeakHours() callbeat.CacheKeepAlivePeakHoursChecker {
	if a.coord == nil {
		return nil
	}
	return a.coord
}

func (a *sessionAgent) streamIdleTimeoutCfg() time.Duration      { return a.streamIdleTimeout }
func (a *sessionAgent) timeoutHardCapCfg() time.Duration         { return a.timeoutHardCap }
func (a *sessionAgent) timeoutExtendsOnProgressCfg() bool        { return a.timeoutExtendsOnProgress }
func (a *sessionAgent) dataDirCfg() string                       { return a.dataDir }
func (a *sessionAgent) lockOptionsCfg() []sessionlock.LockOption { return a.lockOptions }

func (a *sessionAgent) Summarize(ctx context.Context, sessionID string, snapshot *SummarizeSnapshot) error {
	return a.summarizeRequested(a, a, ctx, sessionID, snapshot)
}

func (a *sessionAgent) SummarizeNow(ctx context.Context, sessionID string, snapshot *SummarizeSnapshot) error {
	return a.summarizeNow(a, a, ctx, sessionID, snapshot)
}

func (a *sessionAgent) summarize(ctx context.Context, sessionID string, snapshot *SummarizeSnapshot, queueWhenBusy bool) error {
	return a.turnBudget.Summarize(a, a, ctx, sessionID, snapshot, queueWhenBusy)
}

func (a *sessionAgent) summarizeRequested(h turnstep.TurnBudgetPort, u turnstep.SummarizeUsagePort, ctx context.Context, sessionID string, snapshot *SummarizeSnapshot) error {
	return a.turnBudget.SummarizeRequested(h, u, ctx, sessionID, snapshot)
}

func (a *sessionAgent) summarizeNow(h turnstep.TurnBudgetPort, u turnstep.SummarizeUsagePort, ctx context.Context, sessionID string, snapshot *SummarizeSnapshot) error {
	return a.turnBudget.SummarizeNow(h, u, ctx, sessionID, snapshot)
}

func (a *sessionAgent) runSummarize(ctx context.Context, genCtx context.Context, sessionID string, snapshot *SummarizeSnapshot, mb *mailboxpkg.Mailbox, epoch uint64, cancel context.CancelFunc, queueOnLockFailure bool) error {
	return a.turnBudget.RunSummarize(a, a, ctx, genCtx, sessionID, snapshot, mb, epoch, cancel, queueOnLockFailure)
}

func (a *sessionAgent) requeueSummarizeSnapshot(sessionID string, snapshot *SummarizeSnapshot) {
	a.turnBudget.RequeueSummarizeSnapshot(sessionID, snapshot)
}

func (a *sessionAgent) SummarizeQueued(sessionID string) bool {
	return a.summarizeQueued(sessionID)
}

func (a *sessionAgent) summarizeQueued(sessionID string) bool {
	return a.turnBudget.SummarizeQueued(sessionID)
}

// testBuildSummarizeSnapshot is a test helper that creates a SummarizeSnapshot
// from the agent's current shared state. Used by tests that call Summarize directly.
func (a *sessionAgent) testBuildSummarizeSnapshot() *SummarizeSnapshot {
	model := a.smartModel.Get()
	prefix := a.systemPromptPrefix.Get()

	// Build minimal provider options (same as getProviderOptions but for tests).
	opts := fantasy.ProviderOptions{}

	return &SummarizeSnapshot{
		Model:           model,
		ProviderOptions: opts,
		PromptPrefix:    prefix,
	}
}

func (a *sessionAgent) TakeSummarizeQueue(sessionID string) (*SummarizeSnapshot, bool) {
	return a.takeSummarizeQueue(sessionID)
}

func (a *sessionAgent) takeSummarizeQueue(sessionID string) (*SummarizeSnapshot, bool) {
	return a.turnBudget.TakeSummarizeQueue(sessionID)
}

func (a *sessionAgent) CancelQueuedSummarize(sessionID string) {
	a.cancelQueuedSummarize(sessionID)
}

func (a *sessionAgent) cancelQueuedSummarize(sessionID string) {
	a.turnBudget.CancelQueuedSummarize(sessionID)
}

func (a *sessionAgent) runSummarizeBody(ctx context.Context, sessionID string, opts fantasy.ProviderOptions, smartModel Model, systemPromptPrefix string) error {
	return a.turnBudget.RunSummarizeBody(a, ctx, sessionID, opts, smartModel, systemPromptPrefix)
}

func (a *sessionAgent) PreparePrompt(msgs []message.Message, todos []session.Todo, targetFamily string, attachments ...message.Attachment) ([]fantasy.Message, []fantasy.FilePart) {
	return a.preparePrompt(msgs, todos, targetFamily, attachments...)
}

func (a *sessionAgent) GetSessionMessages(ctx context.Context, sess session.Session) ([]message.Message, error) {
	return a.getSessionMessages(ctx, sess)
}

func (a *sessionAgent) CompactionSessions() session.Service { return a.sessions }

func (a *sessionAgent) CompactionMessages() message.Service { return a.messages }

func (a *sessionAgent) AccountRecoverySummary(ctx context.Context, sessionID, messageID string, model agentcall.Model, usage fantasy.Usage, cost float64, snapshot session.Session) error {
	return a.accountRecoverySummary(ctx, sessionID, messageID, model, usage, cost, snapshot)
}

func (a *sessionAgent) CheckRecoverySummaryInput(ctx context.Context, sessionID string, summary message.Message, tail, pinned []message.Message, todos []session.Todo, state *agentcall.CodexRecoveryState) error {
	return a.checkRecoverySummaryInput(ctx, sessionID, summary, tail, pinned, todos, state)
}

func (a *sessionAgent) CheckRecoverySummaryCost(ctx context.Context, sessionID string, maxCost, delta float64) error {
	return a.checkRecoverySummaryCost(ctx, sessionID, maxCost, delta)
}

// runSummarizeSilent compacts the older portion of the session history
// synchronously under the caller's mailbox ownership without any visible
// change in the UI. It retains the recent tail verbatim, summarizes eligible
// older messages, creates a hidden summary, and deletes only the messages it
// summarized. Pinned messages are never deleted.
//
// DESIGN (intentional, not a bug): The sliding window preserves recent
// messages verbatim for continuity while replacing older context with a
// summary. Summarizing everything defeats that purpose. A prior review
// mistook the summary sorting after the retained tail (which hid it from the
// reader) for a design flaw; the summary belongs before the verbatim tail.
func (a *sessionAgent) runSummarizeSilent(ctx context.Context, sessionID string, opts fantasy.ProviderOptions, smartModel Model, systemPromptPrefix string) error {
	return turnstep.NewRecovery(a).RunSummarizeSilent(ctx, sessionID, opts, smartModel, systemPromptPrefix)
}

func (a *sessionAgent) runSummarizeSilentForRecovery(ctx context.Context, sessionID string, opts fantasy.ProviderOptions, smartModel Model, systemPromptPrefix, retainUserID string, maxOutputTokens int64, state *agentcall.CodexRecoveryState) error {
	return turnstep.NewRecovery(a).RunSummarizeSilentForRecovery(ctx, sessionID, opts, smartModel, systemPromptPrefix, retainUserID, maxOutputTokens, state)
}

// SetBatchDriverClaimer wires the driver-marker store onto a coordinator
// (internal/app composition root). Fails closed on nil receiver or store.
func SetBatchDriverClaimer(c Coordinator, s batchflow.BatchDriverClaimer) error {
	if c == nil {
		return errors.New("batch driver claimer: nil coordinator")
	}
	if s == nil {
		return errors.New("batch driver claimer: nil store")
	}
	co, ok := c.(*coordinator)
	if !ok {
		return errors.New("batch driver claimer: unsupported coordinator type")
	}
	co.batchDriverClaimer = s
	return nil
}

// PscCoordinatorChildReactionFactsLate builds the production child
// reaction facts for an App-level wiring site whose coordinator is
// assigned AFTER the batch install is built: get is re-read on every
// call, so a not-yet-bound coordinator reports the conservative answers
// (scope open/incomplete; initial outcome kept) until it is. The outcome
// half reuses coordinator.refreshSubAgentCompletion — the legacy release
// path's refresh — so reaction-failure markers, the paused-question
// delivery and the empty-final-text notice keep their existing
// semantics.
func PscCoordinatorChildReactionFactsLate(get func() Coordinator) state.BatchChildReactionFacts {
	if get == nil {
		return nil
	}
	return pscChildReactionFacts{
		scope: func(ctx context.Context, childSessionID string) (CLIScopeState, error) {
			c := get()
			if c == nil {
				return CLIScopeState{}, state.ErrChildScopeUnavailable
			}
			src, ok := c.(ReactionDebtSource)
			if !ok {
				return CLIScopeState{}, state.ErrChildScopeUnavailable
			}
			return src.CLIScope(ctx, childSessionID)
		},
		outcome: func(ctx context.Context, childSessionID string, initial batchdispatch.AsyncCompletion) (batchdispatch.AsyncCompletion, bool) {
			cc, ok := get().(*coordinator)
			if !ok || cc == nil {
				return initial, false
			}
			return cc.refreshSubAgentCompletion(childSessionID, initial), true
		},
	}
}

// BindCoordinatorBatchRuntimeBindings binds one coordinator to its specific
// runtime and provider-binding registry; no process-global provider lookup
// is used, so separate App instances remain isolated.
func BindCoordinatorBatchRuntimeBindings(c Coordinator, ingress BatchWorkIngress, controls BatchModelControl, diskBindings *DiskProviderRegistry, live ...*batchsession.BatchLiveReader) error {
	if c == nil || ingress == nil || diskBindings == nil {
		return errors.New("batch coordinator binding: coordinator, ingress and disk registry are required")
	}
	bind := &batchCoordinatorBinding{ingress: ingress, controls: controls, diskBindings: diskBindings}
	if len(live) > 0 {
		bind.live = live[0]
	}
	// Continuations resolve through the SAME App-owned manager, never a
	// process global. The coordinator fields are written BEFORE the binding
	// is published and only after the asynchronous tool builds started at
	// construction have finished: those builds read diskCaps and bind.coord
	// without a lock, so writing them while a build runs is a data race.
	if cc, ok := c.(*coordinator); ok {
		_ = cc.readyWg.Wait() // first build error is reported by its own path
		cc.diskCaps = diskBindings
		bind.coord = cc
	}
	coordinatorBatchBindings.Store(c, bind)
	// The root agent is built before the batch install binds the manager,
	// so propagate the registry onto it here too.
	if cc, ok := c.(*coordinator); ok {
		if cc.currentAgent != nil {
			if sa, ok := cc.currentAgent.(*sessionAgent); ok {
				sa.bindDiskCaps(diskBindings)
			}
		}
	}
	processBatchBinding.CompareAndSwap(nil, bind)
	// MCP executor routing (R7a): names registered by the MCP family resolve
	// through the MCP kind; every other name keeps the built-in mapping.
	setBatchLeafKindOverride(func(tool string) (string, bool) {
		if strings.HasPrefix(tool, "mcp_") {
			return batchdispatch.KindMCP, true
		}
		return "", false
	})
	cliprovider.SetBridgeFallback(coordinatorBridgeFallback)
	return nil
}

// SetCoordinatorSessionNoticeStore binds the retained SessionNoticeStore
// onto a coordinator (internal/app composition root). The completion-notice
// writers (supervision tick, reaction-chain marker, bg-shell done, held
// child question) persist through it; nil store or coordinator is refused.
func SetCoordinatorSessionNoticeStore(c Coordinator, s *batchsession.SessionNoticeStore) error {
	if c == nil {
		return errors.New("session notice store: nil coordinator")
	}
	if s == nil {
		return errors.New("session notice store: nil store")
	}
	co, ok := c.(*coordinator)
	if !ok {
		return errors.New("session notice store: unsupported coordinator type")
	}
	co.noticeStore = s
	return nil
}

// PsvBatchSupervisionArmingLate builds the production batch delivery
// arming func for an app-level wiring site whose coordinator is assigned
// AFTER the batch install is built (get is re-read on every call). The
// returned func calls the late-bound coordinator's noteWorkStarted, which
// already: exempts delegated children
// (subAgentDrivers), resolves config + per-call CallOptions
// (--no-supervision / --supervision-interval) from the PASSED ctx, is
// idempotent for an already-armed session, and resumes a paused session
// with fresh backoff (legacy new-work resume semantics). A not-yet-bound
// or non-concrete coordinator is a silent no-op, matching
// PscCoordinatorChildReactionFactsLate's late-binding discipline.
func PsvBatchSupervisionArmingLate(get func() Coordinator) func(context.Context, string) {
	return func(ctx context.Context, owner string) {
		if get == nil || owner == "" {
			return
		}
		cc, ok := get().(*coordinator)
		if !ok || cc == nil {
			return
		}
		cc.noteWorkStarted(ctx, owner)
	}
}

// SetCoordinatorSessionCredentialRequirementStore binds the optional durable,
// secret-free marker store used to preserve credential boundaries across restarts.
func SetCoordinatorSessionCredentialRequirementStore(c Coordinator, store session.SessionCredentialRequirementStore) error {
	if c == nil {
		return errors.New("session credential requirement store: nil coordinator")
	}
	if store == nil {
		return errors.New("session credential requirement store: nil store")
	}
	co, ok := c.(*coordinator)
	if !ok {
		return errors.New("session credential requirement store: unsupported coordinator type")
	}
	co.credentialReqs = store
	return nil
}

// SetCoordinatorExecutionRequirementStore wires the durable
// session-execution-fence store onto a coordinator (internal/app
// composition root), mirroring the SetBatchDriverClaimer setter pattern.
func SetCoordinatorExecutionRequirementStore(c Coordinator, store session.SessionExecutionRequirementStore) error {
	if c == nil {
		return errors.New("execution requirement store: nil coordinator")
	}
	if store == nil {
		return errors.New("execution requirement store: nil store")
	}
	co, ok := c.(*coordinator)
	if !ok {
		return errors.New("execution requirement store: unsupported coordinator type")
	}
	co.execReqs = store
	return nil
}

// SetCoordinatorDiskCapabilityManager binds an App-owned capability
// manager onto an already-constructed coordinator, mirroring what
// BindCoordinatorBatchRuntimeBindings does for a batch-runtime install:
// the coordinator field AND the already-built root agent both get the
// registry (the root agent is constructed inside NewCoordinator, before
// this bind, so its SessionAgentOptions.diskCaps was nil). internal/app's
// InitCoderAgent calls this for an ephemeral flag-ON App (dataDir == "",
// no batch runtime install) so continuations resolve bindings through the
// SAME registry that app_run_setup.go's per-call BindCallDiskProvider
// bound against. Fails closed on nil arguments or a non-standard
// coordinator.
func SetCoordinatorDiskCapabilityManager(c Coordinator, caps *DiskProviderRegistry) error {
	if c == nil {
		return errors.New("disk capability manager: nil coordinator")
	}
	if caps == nil {
		return errors.New("disk capability manager: nil registry")
	}
	co, ok := c.(*coordinator)
	if !ok {
		return errors.New("disk capability manager: unsupported coordinator type")
	}
	_ = co.readyWg.Wait() // in-flight asynchronous tool builds read diskCaps unlocked
	co.diskCaps = caps
	if sa, ok := co.currentAgent.(*sessionAgent); ok {
		sa.bindDiskCaps(caps)
	}
	return nil
}

// SetCoordinatorFinalizationWiring builds the finalization wiring from deps
// and binds it to the concrete coordinator. A disabled flag builds nothing
// and binds nothing; a partially installable configuration fails closed.
func SetCoordinatorFinalizationWiring(c Coordinator, deps FinalizationWiringDeps) error {
	if !deps.Enabled {
		return nil
	}
	if c == nil {
		return fmt.Errorf("finalization wiring: nil coordinator")
	}
	co, ok := c.(*coordinator)
	if !ok {
		return fmt.Errorf("finalization wiring: unsupported coordinator type %T", c)
	}
	w, err := newFinalizationWiring(deps, co)
	if err != nil {
		return err
	}
	co.finalization = w
	slog.Info("Finalization wiring installed", "session_poll", w.Poll().String())
	return nil
}

// ---- moved from root drain_component.go (file removed; bodies and comments verbatim; db/modelkit/drainctl imports added; service-package alias spelled `session` per this file's imports) ----

// drainHost is the narrow coordinator surface the drain/reaction/arbiter
// component needs (the wakeComponent pattern: the component never holds the
// raw *coordinator, only this host).
type drainHost interface {
	coordinatorIsNil() bool
	arbiter() *arbiter
	driverHints() *batchDriverHints
	sessionNoticeStore() *batchsession.SessionNoticeStore
	driverMarkerStore() batchflow.BatchDriverClaimer
	sessionsService() session.Service
	persistentMode() bool
	backgroundPendingCompletions(sessionID string) bool
	// chainGuardMarker executes the reaction-chain guard's marker half, moved
	// to the child reaction component (#114).
	chainGuardMarker(ctx context.Context, sessionID string)
	openOnceWakeSchedules(ctx context.Context, sessionID string) ([]db.WakeSchedule, error)
	startRecheckTicker()
	batchCutoverFacts() BatchCutoverFacts
	batchCutoverReactionStore() *batchsession.BatchStore
	readTurnFactsBatch(ctx context.Context, facts BatchCutoverFacts, sessionID string, f TurnFacts) (TurnFacts, error)
	recoverBatchScopeDeadCandidates(ctx context.Context, sessionID string)
	clearSleepAll(sessionID string)
	addToRecheckSet(sessionID string)
	isUnauthorized(err error) bool
	refreshAfterUnauthorized(ctx context.Context, providerID string) bool
	publishReauthenticate(providerID string)
}

type (
	drainComponent       struct{ host drainHost }
	coordinatorDrainHost struct{ coordinator *coordinator }
)

func newDrainComponent(c *coordinator) *drainComponent {
	return &drainComponent{host: coordinatorDrainHost{coordinator: c}}
}

func (h coordinatorDrainHost) coordinatorIsNil() bool { return h.coordinator == nil }
func (h coordinatorDrainHost) arbiter() *arbiter      { return &h.coordinator.arb }
func (h coordinatorDrainHost) driverHints() *batchDriverHints {
	return h.coordinator.driverHints
}

func (h coordinatorDrainHost) sessionNoticeStore() *batchsession.SessionNoticeStore {
	return h.coordinator.sessionNoticeStore()
}

func (h coordinatorDrainHost) driverMarkerStore() batchflow.BatchDriverClaimer {
	return newBatchCutoverGlueComponent(h.coordinator).driverMarkerStore()
}

func (h coordinatorDrainHost) sessionsService() session.Service { return h.coordinator.sessions }

func (h coordinatorDrainHost) persistentMode() bool { return h.coordinator.persistentMode.Load() }

func (h coordinatorDrainHost) backgroundPendingCompletions(sessionID string) bool {
	return h.coordinator.background != nil && h.coordinator.background.PendingCompletionsOwned(sessionID) > 0
}

func (h coordinatorDrainHost) openOnceWakeSchedules(ctx context.Context, sessionID string) ([]db.WakeSchedule, error) {
	return h.coordinator.openOnceWakeSchedules(ctx, sessionID)
}
func (h coordinatorDrainHost) startRecheckTicker() { h.coordinator.StartRecheckTicker() }
func (h coordinatorDrainHost) chainGuardMarker(ctx context.Context, sessionID string) {
	newReactionComponent(h.coordinator).ChainGuardMarker(ctx, sessionID)
}

func (h coordinatorDrainHost) batchCutoverFacts() BatchCutoverFacts {
	return coordinatorBatchCutoverFacts(h.coordinator)
}

func (h coordinatorDrainHost) batchCutoverReactionStore() *batchsession.BatchStore {
	return batchCutoverReactionStore(h.coordinator)
}

func (h coordinatorDrainHost) readTurnFactsBatch(ctx context.Context, facts BatchCutoverFacts, sessionID string, f TurnFacts) (TurnFacts, error) {
	return h.coordinator.readTurnFactsBatch(ctx, facts, sessionID, f)
}

func (h coordinatorDrainHost) recoverBatchScopeDeadCandidates(ctx context.Context, sessionID string) {
	recoverBatchScopeDeadCandidates(ctx, h.coordinator, sessionID)
}

func (h coordinatorDrainHost) clearSleepAll(sessionID string) { h.coordinator.clearSleepAll(sessionID) }

func (h coordinatorDrainHost) addToRecheckSet(sessionID string) {
	h.coordinator.addToRecheckSet(sessionID)
}

func (h coordinatorDrainHost) isUnauthorized(err error) bool {
	return modelkit.IsUnauthorized(err)
}

func (h coordinatorDrainHost) refreshAfterUnauthorized(ctx context.Context, providerID string) bool {
	return h.coordinator.refreshAfterUnauthorized(ctx, providerID)
}

func (h coordinatorDrainHost) publishReauthenticate(providerID string) {
	h.coordinator.publishReauthenticate(providerID)
}

// drainAttemptExempt and the account/verdict/terminal/pacing bodies moved to
// drainctl (AccountAttempt, ExecuteAccountVerdict, AttemptTerminal,
// NoteDrainRefused, PaceUnreacted), and the drainComponent's accounting /
// refusal / pacing / delegation / bg-shell methods moved to the child
// drainctl.DrainComponent over the child-owned DrainPort; what stays here
// are the record-level sessionAgent epilogue, the coordinator delegates and
// the root-implemented port adapter below.

// coordinatorDrainCtlPort is the root-implemented adapter: the unexported
// drainHost surface, spelled with the child DrainPort's exported member
// names, folded here (no new root file, no shim package). It satisfies
// drainctl.DrainPort structurally.
type coordinatorDrainCtlPort struct{ host drainHost }

func (h coordinatorDrainCtlPort) CoordinatorIsNil() bool { return h.host.coordinatorIsNil() }
func (h coordinatorDrainCtlPort) Arbiter() *drainctl.Arbiter {
	return h.host.arbiter()
}

func (h coordinatorDrainCtlPort) SessionsService() session.Service {
	return h.host.sessionsService()
}

func (h coordinatorDrainCtlPort) BatchCutoverFacts() agentcall.BatchCutoverFacts {
	return h.host.batchCutoverFacts()
}

func (h coordinatorDrainCtlPort) AddToRecheckSet(sessionID string) {
	h.host.addToRecheckSet(sessionID)
}

func (h coordinatorDrainCtlPort) IsExternalDriver(sessionID string) bool {
	return h.host.driverHints().IsExternalDriver(sessionID)
}

func (h coordinatorDrainCtlPort) HintSeqOf(sessionID string) uint64 {
	return h.host.driverHints().HintSeqOf(sessionID)
}

func (h coordinatorDrainCtlPort) IsUnauthorized(err error) bool {
	return h.host.isUnauthorized(err)
}

func (h coordinatorDrainCtlPort) RefreshAfterUnauthorized(ctx context.Context, providerID string) bool {
	return h.host.refreshAfterUnauthorized(ctx, providerID)
}

func (h coordinatorDrainCtlPort) PublishReauthenticate(providerID string) {
	h.host.publishReauthenticate(providerID)
}

func (h coordinatorDrainCtlPort) RedactURLs(s string) string { return modelkit.RedactNetworkURLs(s) }

// newDrainCtlComponentFromHost builds the child drain component over the
// root host adapter; RedactURLs is injected because modelkit sits above the
// drainctl package (drainctl -> modelkit -> batchflow -> batchlife ->
// drainctl would be an import cycle).
func newDrainCtlComponentFromHost(h drainHost) *drainctl.DrainComponent {
	return &drainctl.DrainComponent{Port: coordinatorDrainCtlPort{host: h}, RedactURLs: modelkit.RedactNetworkURLs}
}
