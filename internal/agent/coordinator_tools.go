package agent

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/prompt"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchcore/finalize"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchcore/modelcontrol"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst/installwire"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/drainctl"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/toolset"
	toolwrap "github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	"github.com/PHPCraftdream/rush/internal/agent/safety/notify"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/agent/tools/hooks"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/sync/pubsub"
	"github.com/PHPCraftdream/rush/internal/kit/sys/shell/shellbg"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	mcpoutput "github.com/PHPCraftdream/rush/internal/session/state/mcpoutput"
	"github.com/PHPCraftdream/rush/internal/store/filetracker"
	"github.com/PHPCraftdream/rush/internal/store/history"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// finishToolAssembly is the final construction boundary. Flag OFF (no batch
// binding): the historical branch, byte-for-byte — async wrappers, then
// hooks/restrictions, then the stall-detach wrapper. Flag ON: hooks and
// restrictions run once here, then every batch-admissible work tool is
// re-armed through the ONE authority (batchRuntime.Invoke) and the old
// async/stall wrappers are NOT installed. allowed is the build's control
// grant list: batchinst.ControlAvailability over the final filtered tools and
// AllowedTools, computed once in buildPolicyTools.
func (c *coordinator) finishToolAssembly(ctx context.Context, filteredTools []fantasy.AgentTool, hookRunner *hooks.Runner, isSubAgent bool, allowed []string, configs ...*config.Config) (toolwrap.PolicyToolBuild, error) {
	return toolset.NewComponent(newToolsComponent(c)).FinishToolAssembly(ctx, filteredTools, hookRunner, isSubAgent, allowed, configs...)
}

// SessionAgent and tool-slice construction, including worker sub-agent
// toolset layering. Extracted from coordinator.go — pure code move,
// bodies unchanged.

func (c *coordinator) buildAgent(ctx context.Context, prompt *prompt.Prompt, agent config.Agent, isSubAgent bool) (SessionAgent, error) {
	return toolset.NewComponent(newToolsComponent(c)).BuildAgent(ctx, prompt, agent, isSubAgent)
}

// workerToolNames is a fresh copy of the worker toolset layering base;
// the authoritative table moved to internal/agent/runtime/exec/toolset
// (task #114 phase 2).
var workerToolNames = toolset.WorkerToolNames()

// orchestratorStrippedToolNames are REMOVED from the top-level coder's
// AllowedTools when workerSubAgentActive(cfg) is true (worker configured AND
// active role empty-or-smart). The orchestrator must delegate all file
// mutation to the worker: as long as edit/multiedit/write are present, rule
// 7 in the prompt is only advice, and three real `rush run --role smart`
// runs showed the smart model doing all the hands-on work itself (0 agent
// calls out of 50/51/24 tool calls) with a configured worker never used.
//
// bash and every read tool are deliberately KEPT: rule 7's zero-trust pass
// requires the orchestrator to re-read files and re-run tests itself, and
// delegating verification would mean trusting a worker's report about
// checking a worker's report. The resulting hole — bash can still write
// files via sed, cat >, redirection — is accepted KNOWINGLY: it turns an
// accidental edit into a deliberate act, it does not make the ban airtight.
var orchestratorStrippedToolNames = toolset.OrchestratorStrippedToolNames()

// buildToolsAgentConfig returns the config.Agent buildTools should use to
// resolve AllowedTools for this build. Two mutations, both gated on
// workerSubAgentActive (worker configured AND active role empty-or-smart):
//
//   - a sub-agent acting as a worker gets a copy of agent with the worker
//     toolset layered on top of whatever was already allowed (today's
//     read-only set, in practice, since this only affects the AgentTask
//     sub-agent);
//   - the top-level coder gets a copy of agent with the edit tools in
//     orchestratorStrippedToolNames removed, so the orchestrator cannot
//     mutate files directly and must go through the `agent` tool.
//
// In every other case — no Worker configured, or an explicit non-smart
// active role (fast/worker/reviewer) — it returns agent unchanged, so
// behavior is byte-identical to before orchestrator mode existed.
// cfg is the caller's pinned snapshot (task #576/P1-3) — buildTools no
// longer takes its own live c.cfg.Config() reads, so this decision now
// agrees with every other config-derived choice buildAgent makes for the
// same build (models, prompt's WorkerAvailable, hooks, MCP, etc.).
//
// R3-1: the gate is now the PER-CALL predicate workerSubAgentActiveForCall,
// so an explicit --role fast/worker/reviewer call's tool set agrees with
// the prompt/model chosen for the SAME call instead of with the shared
// activeModelRole field.
func (c *coordinator) buildToolsAgentConfigForCall(ctx context.Context, cfg *config.Config, agent config.Agent, isSubAgent bool) config.Agent {
	return toolset.NewComponent(newToolsComponent(c)).BuildToolsAgentConfigForCall(ctx, cfg, agent, isSubAgent)
}

// buildToolsAgentConfig is the legacy, context-less form of
// buildToolsAgentConfigForCall, kept for direct tests: it behaves exactly
// like a caller whose context carries no CallOptions.
func (c *coordinator) buildToolsAgentConfig(cfg *config.Config, agent config.Agent, isSubAgent bool) config.Agent {
	return toolset.NewComponent(newToolsComponent(c)).BuildToolsAgentConfig(cfg, agent, isSubAgent)
}

// applyCallDisableSubAgents implements the per-call `--agents single`
// sub-agent ban (R1-1). It replaces ExecuteRun's former mutation of the
// PUBLISHED coder AllowedTools (disableSubAgentToolsInConfig +
// UpdateAgentAllowedTools): that write raced every concurrent run's
// toolset build for the whole duration of the mutating run, so a
// DisableSubAgents:false call could observe the delegating call's
// stripped toolset until its defer restored the list. The per-call
// filter touches nothing shared: it applies to THIS build only, and only
// to the top-level coder (isSubAgent false) — exactly the agent config
// the old mutation targeted (cfg.Agents[AgentCoder]).
//
// Semantics mirror the app-side shouldBypassSubAgentBan: strip both
// delegation tools, except when the run explicitly runs the smart role
// AND a Worker model is configured — delegation IS the intended workflow
// there, so only agentic_fetch stays stripped. A context without
// CallOptions (legacy callers) changes nothing.
func (c *coordinator) applyCallDisableSubAgents(ctx context.Context, cfg *config.Config, agent config.Agent, isSubAgent bool) config.Agent {
	return toolset.NewComponent(newToolsComponent(c)).ApplyCallDisableSubAgents(ctx, cfg, agent, isSubAgent)
}

// folderScopeLegacyFileTools moved to internal/agent/runtime/exec/toolset
// (task #114 phase 2; root reads it via the package-local table there).

// folderScopeEscapeHatchTools moved to internal/agent/runtime/exec/toolset
// (task #114 phase 2).

// folderScopeOpForTool is a fresh copy of the fs_*-to-operation gate map;
// the authoritative table moved to internal/agent/runtime/exec/toolset
// (task #114 phase 2).
var folderScopeOpForTool = toolset.FolderScopeOpForTool()

// withoutFolderScopeTools moved to internal/agent/runtime/exec/toolset
// (task #114 pure move; body preserved as toolset.WithoutFolderScopeTools).

// applyCallFolderScope implements the per-call scoped filesystem
// toolset: when ctx carries CallOptions.FolderScope, the agent's
// AllowedTools is replaced with the tools that scope allows and
// AllowedMCP becomes the "no MCPs" spelling, because an external
// filesystem MCP server would bypass the scope wholesale. It MUST run
// after buildToolsAgentConfigForCall: worker layering ADDS
// bash/edit/write to a worker sub-agent's list, and this filter has to
// see that final list to strip them again. A context without a
// FolderScope only loses the fs_* tools (they would deny every path).
//
// Every fs_* name is decided by the scope's Grants here and never left
// to fall through from the incoming list (which the post-T7 defaults DO
// contain): ungranted fs_* tools are removed, granted ones are
// re-added exactly once, and fs_write additionally requires create OR
// overwrite. Tools outside all four sets -- todos, ask_question, the
// agent delegation tool and so on -- are untouched: the scope narrows
// the filesystem surface, not the conversation.
func (c *coordinator) applyCallFolderScope(ctx context.Context, agent config.Agent) config.Agent {
	return toolset.NewComponent(newToolsComponent(c)).ApplyCallFolderScope(ctx, agent)
}

// noRealWorkspaceForbiddenTools moved to internal/agent/runtime/exec/toolset
// (task #114 phase 2).

// noRealWorkspaceScopedFSTools moved to internal/agent/runtime/exec/toolset
// (task #114 phase 2).

// applyNoRealWorkspaceToolFloor is buildTools' FINAL AllowedTools
// filter (R14-1, P0, SDK review round 14): it runs after
// buildToolsAgentConfigForCall (worker toolset layering) and after
// applyCallFolderScope (folder-scope re-adds), stripping every tool a
// no-real-workspace config must never offer regardless of who added
// it. This makes the ephemeral disabled-tools list a floor later
// layering cannot punch through, rather than a one-time initial
// filter. The call's resolved DiskProvider decides the fs_* half: a
// custom provider keeps the scoped family usable (the README's
// opt-in), nil or the real OSDisk strips it alongside the rest.
func (c *coordinator) applyNoRealWorkspaceToolFloor(cfg *config.Config, agent config.Agent, disk tools.DiskProvider) config.Agent {
	return toolset.NewComponent(newToolsComponent(c)).ApplyNoRealWorkspaceToolFloor(cfg, agent, disk)
}

// rejectScopedCallOnCLIProvider refuses a folder-scoped call whose
// RESOLVED provider for the given role is a CLI provider (Type "cli"):
// that provider executes the file tools inside a CLI subprocess (claude,
// codex, gemini, qwen) whose MCP tool implementations cannot see the
// FolderScope, so the scope would silently mean nothing. The refusal is a
// hard error so it fires BEFORE any provider traffic or subprocess spawn.
// Unscoped calls and non-CLI providers pass untouched.
func (c *coordinator) rejectScopedCallOnCLIProvider(ctx context.Context, role string, providerCfg config.ProviderConfig) error {
	return toolset.NewComponent(newToolsComponent(c)).RejectScopedCallOnCLIProvider(ctx, role, providerCfg)
}

// nestedAgentToolWarnOnce moved to internal/agent/runtime/exec/toolset
// (task #114 phase 2; it rate-limits the nested-delegation warning in
// toolset.Component.BuildPolicyTools).

// buildTools builds the tool slice for agent. cfg is the pinned
// *config.Config the caller captured for this whole buildAgent call (task
// #576/P1-3) -- every config-derived choice below (worker tool layering,
// SSRF escape hatch, model metadata, hooks, background-job notify,
// attribution, grep/ls options, skills paths) now reads from this one
// generation instead of each taking its own, separately timed
// c.cfg.Config() call. c.cfg.WorkingDir() stays live: it is process-stable
// (does not change across a config reload), same precedent as
// prompt.Build's store.WorkingDir()/store.Resolver() reads.
//
// MCP tool schemas are the one deliberate live-data exception (task #591/P2-1):
// the tool set below comes from tools.GetMCPTools, which enumerates the
// package-level mcp.Tools() registry -- live MCP client connections and their
// current schemas, refreshed asynchronously by each server's own
// ToolListChangedHandler, EnableServer/DisableServer/RemoveServer, and startup
// Initialize. The registry cannot be pinned to cfg without
// either freezing it to a stale tool schema/connection set (breaking
// reconnection and live tool-list updates) or snapshotting live network
// state, which is not what config generations represent. So len(cfg.MCP)
// (the presence gate for ListMCPResourcesTool/ReadMCPResourceTool, the only
// MCP-derived value that IS plain config data) is pinned like everything
// else here, while GetMCPTools applies the consuming ConfigStore's name filter
// to the live schemas before the AllowedMCP filter. A reload landing mid-build
// can still pair this build's pinned prompt/options/allow-list with a newer
// schema for an owned server, which is the intended live-update behavior. See
// tools.GetMCPTools's doc for the registry side of this.
//
// R3-1: when ctx carries CallOptions, the returned slice is scoped to that
// ONE call (the DisableSubAgents filter, the per-call role gate and the folder-scope filter above
// read the context). Callers must pin it to the call — resolvedOverrides.tools
// / SessionAgentCall.Tools — and must NOT publish it onto the shared agent
// with SetTools; only UpdateModels (which strips CallOptions from its ctx
// first) may publish a global toolset.
func (c *coordinator) buildTools(ctx context.Context, cfg *config.Config, agent config.Agent, isSubAgent bool) ([]fantasy.AgentTool, error) {
	return toolset.NewComponent(newToolsComponent(c)).BuildTools(ctx, cfg, agent, isSubAgent)
}

func (c *coordinator) buildPolicyTools(ctx context.Context, cfg *config.Config, agent config.Agent, isSubAgent bool) (toolwrap.PolicyToolBuild, error) {
	return toolset.NewComponent(newToolsComponent(c)).BuildPolicyTools(ctx, cfg, agent, isSubAgent)
}

// sharedBuildScopeFor lazily creates the coordinator-level build scope for
// tool assemblies without trusted call state (the shared session toolset).
func (c *coordinator) sharedBuildScopeFor() *buildResourceScope {
	return toolset.NewComponent(newToolsComponent(c)).SharedBuildScopeFor()
}

// Reviewer-role tool gating: the read-only filter for a call whose
// CallOptions.ModelRole is the reviewer slot. Extracted next to
// coordinator_tools.go's other per-call filters (DisableSubAgents, folder
// scope) so the ordering between them is visible at the buildTools call site.

// reviewerReadOnlyToolNames is a fresh copy of the reviewer read-only
// tool allowlist; the authoritative table moved to
// internal/agent/runtime/exec/toolset (task #114 phase 2).
var reviewerReadOnlyToolNames = toolset.ReviewerReadOnlyToolNames()

// ReviewerReadOnlyToolNames returns a copy of the read-only tool names a
// reviewer-role call may hold; external intake uses it as the read-only class.
func ReviewerReadOnlyToolNames() []string { return slices.Clone(reviewerReadOnlyToolNames) }

// applyCallReviewerReadOnly moved to internal/agent/runtime/exec/toolset
// (task #114 pure move; body preserved as toolset.ApplyCallReviewerReadOnly);
// see that function for the preserved doc comment body.

// Coordinator-side implementation of tools.WakeControl — the
// wakein/wakeon/loop/wake_list/wake_cancel tool family (stage 4c of
// docs/plans/2026-09-24-agent-wakes-and-async-job-control.md; contract:
// docs/plans/2026-09-27-wake-tools-contract.md §1/§5/§6). Validation follows
// §1's exact error texts; persistence goes through the stage-4a
// WakeScheduleStore (SCHED-01..05) and every successful mutation recomputes
// the stage-4b worker's timer via Notify (SCHED-06). A coordinator without a
// running worker (SDK/test coordinators) answers with an honest "scheduler
// unavailable" error instead of silently accepting a schedule nobody will
// ever fire.

var _ tools.WakeControl = (*coordinator)(nil)

func (c *coordinator) ScheduleWakeOnceDelay(ctx context.Context, sessionID string, delaySeconds int64, message string) (tools.WakeScheduleView, error) {
	return c.wakeWorker().ScheduleWakeOnceDelay(ctx, sessionID, delaySeconds, message)
}

func (c *coordinator) ScheduleWakeOnceAt(ctx context.Context, sessionID, at, message string) (tools.WakeScheduleView, error) {
	return c.wakeWorker().ScheduleWakeOnceAt(ctx, sessionID, at, message)
}

func (c *coordinator) ScheduleWakeLoop(ctx context.Context, sessionID string, everySeconds int64, message string, maxRuns *int64, until *string) (tools.WakeScheduleView, error) {
	return c.wakeWorker().ScheduleWakeLoop(ctx, sessionID, everySeconds, message, maxRuns, until)
}

func (c *coordinator) ListWakeSchedules(ctx context.Context, sessionID string) ([]tools.WakeScheduleView, error) {
	return c.wakeWorker().ListWakeSchedules(ctx, sessionID)
}

func (c *coordinator) CancelWakeSchedule(ctx context.Context, sessionID, scheduleID string) (string, error) {
	return c.wakeWorker().CancelWakeSchedule(ctx, sessionID, scheduleID)
}

func coordinatorPortFrom(c *coordinator) agentcall.CoordinatorPort {
	if c == nil {
		return nil
	}
	return c
}

func (c *coordinator) ArbiterVerdict(ctx context.Context, id string, site uint8) (agentcall.CoordinatorVerdict, agentcall.CoordinatorTurnFacts, error) {
	v, f, err := c.arbiterVerdict(ctx, id, drainctl.LaunchSite(site))
	return coordinatorVerdictAdapter{v}, coordinatorTurnFactsAdapter{f}, err
}

func (c *coordinator) Arb() agentcall.CoordinatorArbiter { return coordinatorArbiterAdapter{c} }
func (c *coordinator) DriverHints() agentcall.CoordinatorDriverHints {
	return coordinatorDriverHintsAdapter{c.driverHints}
}

func (c *coordinator) Background() agentcall.CoordinatorBackground {
	if c.background == nil {
		return nil
	}
	return coordinatorBackgroundAdapter{c.background}
}

func (c *coordinator) SubAgentDrivers() agentcall.CoordinatorSubAgentDrivers {
	return coordinatorSubAgentDriversAdapter{c.subAgentDrivers}
}

func (c *coordinator) Finalization() agentcall.CoordinatorFinalization {
	if c.finalization == nil {
		return nil
	}
	return coordinatorFinalizationAdapter{c.finalization}
}

func (c *coordinator) RecordProgress(sessionID string)        { c.recordProgress(sessionID) }
func (c *coordinator) PushDeadlineOnTurnEnd(sessionID string) { c.pushDeadlineOnTurnEnd(sessionID) }
func (c *coordinator) ReactionChainHasClaim(sessionID, claim string) bool {
	return c.reactionChainHasClaim(sessionID, claim)
}

type coordinatorArbiterAdapter struct{ c *coordinator }

func (a coordinatorArbiterAdapter) ArbiterVerdict(ctx context.Context, id string, site uint8) (agentcall.CoordinatorVerdict, agentcall.CoordinatorTurnFacts, error) {
	v, f, e := a.c.arbiterVerdict(ctx, id, drainctl.LaunchSite(site))
	return coordinatorVerdictAdapter{v}, coordinatorTurnFactsAdapter{f}, e
}

func (a coordinatorArbiterAdapter) ChainLastLaunch(id, cmd string) bool {
	return a.c.arb.ChainLastLaunch(id, cmd)
}

type coordinatorVerdictAdapter struct{ v drainctl.Verdict }

func (a coordinatorVerdictAdapter) Kind() uint8          { return uint8(a.v.Kind) }
func (a coordinatorVerdictAdapter) Reason() string       { return a.v.Reason }
func (a coordinatorVerdictAdapter) RecheckAt() time.Time { return a.v.RecheckAt }

type coordinatorTurnFactsAdapter struct{ f drainctl.TurnFacts }

func (a coordinatorTurnFactsAdapter) Debt() agentcall.CoordinatorDebtFacts {
	return coordinatorDebtFactsAdapter{a.f.Debt}
}

func (a coordinatorTurnFactsAdapter) Session() agentcall.CoordinatorSessionFacts {
	return coordinatorSessionFactsAdapter{a.f.Session}
}

type coordinatorDebtFactsAdapter struct{ f drainctl.DebtFacts }

func (a coordinatorDebtFactsAdapter) SetPendingInclusive(v bool) { a.f.PendingIncl = v }

type coordinatorSessionFactsAdapter struct{ f drainctl.SessionFacts }

func (a coordinatorSessionFactsAdapter) ChainNoticed() bool         { return a.f.ChainNoticed }
func (a coordinatorSessionFactsAdapter) ExternallyDrivenSelf() bool { return a.f.ExternallyDrivenSelf }

type coordinatorDriverHintsAdapter struct{ h *batchDriverHints }

func (a coordinatorDriverHintsAdapter) HintSeqOf(id string) uint64 {
	if a.h == nil {
		return 0
	}
	return a.h.HintSeqOf(id)
}

func (a coordinatorDriverHintsAdapter) IsExternalDriver(id string) bool {
	return a.h != nil && a.h.IsExternalDriver(id)
}

type coordinatorBackgroundAdapter struct {
	b *shellbg.BackgroundShellManager
}

func (a coordinatorBackgroundAdapter) ActiveOwned(id string) int {
	if a.b == nil {
		return 0
	}
	return a.b.ActiveOwned(id)
}

func (a coordinatorBackgroundAdapter) PendingCompletionsOwned(id string) int {
	if a.b == nil {
		return 0
	}
	return a.b.PendingCompletionsOwned(id)
}

type coordinatorSubAgentDriversAdapter struct{ r *toolwrap.Registry }

func (a coordinatorSubAgentDriversAdapter) BindFinalizationIdentity(agent agentcall.SessionAgent, call agentcall.SessionAgentCall) error {
	return a.r.BindFinalizationIdentity(agent, call)
}

type coordinatorFinalizationAdapter struct{ f *finalizationWiring }

func (a coordinatorFinalizationAdapter) Enabled() bool { return a.f != nil }
func (a coordinatorFinalizationAdapter) FinalizeTurn(ctx context.Context, ts *turnStream) error {
	return a.f.finalizeTurn(ctx, ts)
}

// Activation requires the finalization-aware session service adapter. The base
// service intentionally has no MCPOutputStore method: nil means legacy output,
// never truncation without durable retention or an unrestricted write fallback.
func (c *coordinator) mcpOutputAccess() *tools.MCPOutputAccess {
	access := &tools.MCPOutputAccess{
		Allowed: make(map[string]bool), Permissions: c.permissions, WorkingDir: c.cfg.WorkingDir(),
	}
	if provider, ok := c.sessions.(interface {
		MCPOutputStore() *mcpoutput.MCPOutputStore
	}); ok {
		if store := provider.MCPOutputStore(); store != nil {
			access.Store = store
		}
	}
	return access
}

// admitMCPOutputSources marks every concrete tools.Tool in the final slice
// as an allowed MCP output source (kept in root: mcp_output_access_test.go
// calls it directly; the component-side caller moved to toolset in
// task #114 phase 2).
func admitMCPOutputSources(access *tools.MCPOutputAccess, final []fantasy.AgentTool) {
	for _, tool := range final {
		if source, ok := tool.(*tools.Tool); ok {
			access.Allowed[source.Name()] = true
		}
	}
}

func (c *coordinator) Cfg() *config.ConfigStore { return c.cfg }

// ----------------------------------------------------------------------------
// toolset.Host implementation (task #114 phase 2). The agent/toolset build
// component itself moved to internal/agent/runtime/exec/toolset
// (toolset.Component); this adapter keeps the root-only couplings: the
// coordinator's private fields, the SessionAgentOptions composite literal
// with its private diskCaps field, and the batch-bound assembly branch with
// its BatchInvocation/roleConfig coupling.
// ----------------------------------------------------------------------------

// newToolsComponent returns the toolset.Host port implementation bound to c.
func newToolsComponent(c *coordinator) toolset.Host {
	return coordinatorToolsHost{coordinator: c}
}

type coordinatorToolsHost struct{ coordinator *coordinator }

// --- toolset.CallPolicyPort ---
// (WorkerSubAgentActiveForCall below also serves the per-call filter
// functions' former FilterPort; the FilterPort interface itself was
// dissolved so the component exposes exactly three ports.)

func (h coordinatorToolsHost) WorkerSubAgentActiveForCall(ctx context.Context, cfg *config.Config) bool {
	return h.coordinator.workerSubAgentActiveForCall(ctx, cfg)
}

func (h coordinatorToolsHost) SharedBuildScopeMu() *sync.Mutex {
	return &h.coordinator.sharedBuildScopeMu
}

func (h coordinatorToolsHost) SharedBuildScope() *buildResourceScope {
	return h.coordinator.sharedBuildScope
}

func (h coordinatorToolsHost) SetSharedBuildScope(s *buildResourceScope) {
	h.coordinator.sharedBuildScope = s
}

func (h coordinatorToolsHost) BatchBound() bool {
	return coordinatorBatchBindingFor(h.coordinator) != nil
}

func (h coordinatorToolsHost) BatchControlsBound() bool {
	bind := coordinatorBatchBindingFor(h.coordinator)
	return bind != nil && bind.controls != nil
}

func (h coordinatorToolsHost) BatchWorkTarget(name string) bool {
	return batchWorkTarget(name)
}

// --- toolset.AgentBuildPort ---

func (h coordinatorToolsHost) ConfigStore() *config.ConfigStore { return h.coordinator.cfg }

func (h coordinatorToolsHost) BuildAgentModels(ctx context.Context, cfg *config.Config, isSubAgent bool) (agentcall.Model, agentcall.Model, error) {
	return h.coordinator.buildAgentModelsFromCfg(ctx, cfg, isSubAgent)
}

func (h coordinatorToolsHost) HasCallCredentials(ctx context.Context) bool {
	return callCredentialsFrom(ctx) != nil
}

func (h coordinatorToolsHost) CredentialProviderConfig(ctx context.Context, provider string) (config.ProviderConfig, bool) {
	if creds := callCredentialsFrom(ctx); creds != nil {
		if cred, ok := creds.Credential(provider); ok {
			return credentialProviderConfig(cred), true
		}
	}
	return config.ProviderConfig{}, false
}

func (h coordinatorToolsHost) Permissions() permission.Service { return h.coordinator.permissions }

func (h coordinatorToolsHost) Sessions() coresession.Service { return h.coordinator.sessions }
func (h coordinatorToolsHost) Messages() message.Service     { return h.coordinator.messages }
func (h coordinatorToolsHost) Notify() pubsub.Publisher[notify.Notification] {
	return h.coordinator.notify
}

func (h coordinatorToolsHost) ReadyGate(ctx context.Context) *agentcall.ReadyGate {
	return &h.coordinator.readyWg
}

func (h coordinatorToolsHost) DefaultCheckpointInterval() time.Duration {
	return defaultCheckpointInterval
}

// BuildSessionAgent maps the child-computed spec onto the root
// SessionAgentOptions literal. It is here because SessionAgentOptions has
// the private diskCaps field (R12-H2b §2.4: nil on bare fixtures) and the
// coordinator-owned Coord/OnSessionIdle wiring.
func (h coordinatorToolsHost) BuildSessionAgent(spec toolset.SessionAgentSpec) agentcall.SessionAgent {
	return NewSessionAgent(SessionAgentOptions{
		diskCaps:             h.coordinator.diskCaps,
		SmartModel:           spec.SmartModel,
		FastModel:            spec.FastModel,
		SystemPromptPrefix:   spec.SystemPromptPrefix,
		IsSubAgent:           spec.IsSubAgent,
		DisableAutoSummarize: spec.DisableAutoSummarize,
		IsYolo:               spec.IsYolo,
		Sessions:             spec.Sessions,
		Messages:             spec.Messages,
		Tools:                nil,
		Config:               spec.Config,
		Notify:               spec.Notify,
		StreamIdleTimeout:    spec.StreamIdleTimeout,
		ToolMaxDuration:      spec.ToolMaxDuration,
		DataDirectory:        spec.DataDirectory,
		RunAllowlists:        spec.RunAllowlists,
		Coord:                coordinatorPortFrom(h.coordinator),
		// Phase 3's by-construction release trigger (sessionAgent.
		// onSessionIdle's doc, docs/plans/2026-09-28-async-phase3-spec.md
		// orchestrator decision item 1) PLUS supervision's turn-end deadline
		// push (supervision.go's onSessionIdleHook) -- wired identically for
		// the root agent and every delegated child driver, since BuildAgent
		// builds both; both callees are no-ops for a session with nothing to
		// react to.
		OnSessionIdle:      h.coordinator.onSessionIdleHook,
		RestrictedRuns:     spec.RestrictedRuns,
		CheckpointInterval: spec.CheckpointInterval, // Fork patch: batch 8
	})
}

// --- toolset.ToolAssemblyPort ---

func (h coordinatorToolsHost) AgentTool(ctx context.Context) (fantasy.AgentTool, error) {
	return h.coordinator.agentTool(ctx)
}

func (h coordinatorToolsHost) AgenticFetchTool(ctx context.Context, client *http.Client) (fantasy.AgentTool, error) {
	return h.coordinator.agenticFetchTool(ctx, client)
}

func (h coordinatorToolsHost) MCP() toolset.MCPBundle {
	return toolset.MCPBundle{Owner: h.coordinator.mcpOwner, OutputAccess: h.coordinator.mcpOutputAccess()}
}

func (h coordinatorToolsHost) History() history.Service { return h.coordinator.history }

func (h coordinatorToolsHost) Filetracker() filetracker.Service { return h.coordinator.filetracker }

func (h coordinatorToolsHost) Skills() toolset.SkillSources {
	return toolset.SkillSources{All: h.coordinator.allSkills, Active: h.coordinator.activeSkills, Tracker: h.coordinator.skillTracker}
}

func (h coordinatorToolsHost) Background() *shellbg.BackgroundShellManager {
	return h.coordinator.background
}

func (h coordinatorToolsHost) NotifyBackgroundJobDone(sessionID string, sh *shellbg.BackgroundShell) {
	h.coordinator.notifyBackgroundJobDone(sessionID, sh)
}

func (h coordinatorToolsHost) AgentControl() tools.AgentControl { return h.coordinator }
func (h coordinatorToolsHost) WakeControl() tools.WakeControl   { return h.coordinator }
func (h coordinatorToolsHost) AwaitControl() tools.AwaitControl { return h.coordinator }

// FinishBatchBoundAssembly is finishToolAssembly's batch-bound branch
// (moved verbatim from internal/agent/tools_component.go, task #114 phase
// 2; it stays root because of the batchCoordinatorBinding handle,
// newBatchIngressShell/newBatchWorkToolBuildForContext, and
// BatchInvocation's private roleConfig field). Flag ON: hooks and
// restrictions run once here, then every batch-admissible work tool is
// re-armed through the ONE authority (batchRuntime.Invoke) and the old
// async/stall wrappers are NOT installed. Precondition: BatchBound() true.
func (h coordinatorToolsHost) FinishBatchBoundAssembly(ctx context.Context, filteredTools []fantasy.AgentTool, hookRunner *hooks.Runner, isSubAgent bool, allowed []string, cfg *config.Config) (toolwrap.PolicyToolBuild, error) {
	bind := coordinatorBatchBindingFor(h.coordinator)
	if bind == nil {
		// Defensive: the child only dispatches here when BatchBound() holds.
		return toolwrap.PolicyToolBuild{}, fmt.Errorf("FinishBatchBoundAssembly called without a batch binding")
	}
	allowedControls := allowed
	if toolwrap.RoleToolsConstrained(ctx) {
		allowedControls = toolwrap.FilterRoleToolNames(ctx, allowed)
	}
	filteredTools = modelcontrol.WithoutPlaceholders(filteredTools)
	filteredTools = toolwrap.DecoratePolicyTools(filteredTools, toolwrap.RestrictedRunAuthorizer(h.coordinator.permissions), hookRunner, isSubAgent)
	filteredTools = toolwrap.FilterRoleContractTools(ctx, filteredTools)
	buildCtx := ctx
	if current := toolwrap.RoleContractFromContext(ctx); current != nil {
		buildCtx = toolwrap.WithRoleToolContract(buildCtx, current)
	}
	inheritedContracts := toolwrap.RoleContractsForTools(filteredTools)
	if current := toolwrap.RoleContractFromContext(buildCtx); current != nil && !toolwrap.HasRoleContract(inheritedContracts, current) {
		inheritedContracts = append(inheritedContracts, current.Clone())
	}
	roleContract := toolwrap.RoleContractForToolBuild(buildCtx, filteredTools)
	if roleContract != nil {
		buildCtx = toolwrap.WithRoleToolContract(buildCtx, roleContract)
	}
	scope := callBuildScopeFrom(ctx)
	if scope == nil {
		if opts := callOptionsFrom(ctx); opts != nil && tools.IsCustomDiskProvider(opts.DiskProvider) {
			return toolwrap.PolicyToolBuild{}, ErrDiskProviderUnavailable
		}
	}
	shared := scope == nil
	if shared {
		scope = newBuildResourceScope()
		defer scope.Close()
	}
	failBuildScope := func(err error) (toolwrap.PolicyToolBuild, error) {
		if !shared {
			scope.Close()
		}
		return toolwrap.PolicyToolBuild{}, err
	}
	wall, idle := h.coordinator.resolveBackgroundJobTimeouts(ctx)
	var built toolwrap.PolicyToolBuild
	if shared {
		built = toolwrap.NewPolicyToolBuildForContext(buildCtx, filteredTools)
		fingerprint := installwire.ToolsetFingerprint(built.Tools)
		for i := 0; i < len(built.Tools); i++ {
			tool := built.Tools[i]
			name := tool.Info().Name
			if !toolwrap.RoleContractAllowsName(roleContract, name) {
				built.Tools = append(built.Tools[:i], built.Tools[i+1:]...)
				i--
				continue
			}
			if name == tools.AskQuestionToolName {
				built.Tools[i] = batchAgentAskQuestionTool{AgentTool: tool}
				continue
			}
			if !batchWorkTarget(name) {
				continue
			}
			inv := BatchInvocation{Origin: "coordinator", Delivery: batchFamilyDelivery(name), BackgroundEscape: batchEscapeNever, WaiterRank: 0, BackgroundJobDefaultTimeout: wall, BackgroundJobDefaultIdleTimeout: idle, BackgroundJobDefaultsSet: true, Policy: batchLeafPolicyContext{RestrictedToolset: fingerprint, RoleContract: agentcall.CloneRoleContractForCall(roleContract)}}
			if name == tools.BashToolName {
				if inlineWindowDisabledFor(bind) {
					inv.Delivery = batchDeliveryChoice{Mode: batchDeliveryDetached}
				} else {
					inv.BackgroundEscape = batchEscapeAuto
					inv.Delivery.Window = installwire.InlineWindow.String()
				}
			}
			built.Tools[i] = newBatchIngressShell(tool, built.Leaves, bind, inv, true)
		}
	} else {
		var err error
		built, err = newBatchWorkToolBuildForContext(buildCtx, bind, filteredTools, scope, false)
		if err != nil {
			return failBuildScope(err)
		}
	}
	if bind.controls != nil && !shared {
		effectiveControls := make([]string, 0, len(allowedControls))
		for _, name := range allowedControls {
			if toolwrap.RoleContractAllowsName(roleContract, name) && toolwrap.RoleContractsAllowName(inheritedContracts, name) {
				effectiveControls = append(effectiveControls, name)
			}
		}
		requiredControls := make([]string, 0, len(effectiveControls))
		for _, name := range []string{"batch_run", "batch_add", "batch_status", "batch_output", "batch_stop"} {
			if slices.Contains(effectiveControls, name) {
				requiredControls = append(requiredControls, name)
			}
		}
		if len(effectiveControls) > 0 {
			registry, err := bind.ingress.Registry(built.RegistryID)
			if err != nil {
				return failBuildScope(err)
			}
			inv := BatchInvocation{
				RegistryID:                      built.RegistryID,
				Origin:                          "coordinator",
				Delivery:                        batchDeliveryChoice{Mode: batchDeliveryDetached},
				BackgroundEscape:                batchEscapeNever,
				WorkerStopScope:                 isSubAgent,
				roleConfig:                      cfg,
				BackgroundJobDefaultTimeout:     wall,
				BackgroundJobDefaultIdleTimeout: idle,
				BackgroundJobDefaultsSet:        true,
				Policy:                          batchLeafPolicyContext{RegistryID: built.RegistryID, RestrictedToolset: installwire.ToolsetFingerprint(built.Tools), RoleContract: agentcall.CloneRoleContractForCall(roleContract)},
			}
			inv.SessionID, inv.MessageID = tools.GetSessionFromContext(ctx), tools.GetMessageFromContext(ctx)
			inv.AgentDepth, inv.AgentDepthSet = DefaultAgentDepth, true
			if opts := callOptionsFrom(ctx); opts != nil && opts.AgentDepthSet {
				inv.AgentDepth = opts.MaxAgentDepth
			}
			inv.Policy.MessageID, inv.Policy.SupportsImages, inv.Policy.ModelName = inv.MessageID, tools.GetSupportsImagesFromContext(ctx), tools.GetModelNameFromContext(ctx)
			inv.WaiterRank = batchGroupRankOf(batchGroupDefault)
			inv.Policy.FolderScope, inv.Policy.RunAllowlist = folderScopeSpecFrom(ctx), runAllowlistSpecFrom(ctx)
			if opts := callOptionsFrom(ctx); opts != nil && opts.WriteScope != nil {
				inv.Policy.WriteScope = opts.WriteScope.Spec()
			}
			if opts := callOptionsFrom(ctx); opts != nil && opts.DiskBindingID != "" {
				inv.Policy.DiskBindingID, inv.Policy.DiskProvider = opts.DiskBindingID, true
			}
			controls, err := bind.controls.InstallBatchModelControls(registry, inv)
			if err != nil {
				return failBuildScope(err)
			}
			for _, control := range controls {
				name := control.Info().Name
				if name == tools.AwaitTasksToolName || !slices.Contains(requiredControls, name) {
					continue
				}
				controlContracts := toolwrap.CloneRoleToolContracts(inheritedContracts)
				if roleContract != nil && !toolwrap.HasRoleContract(controlContracts, roleContract) {
					controlContracts = append(controlContracts, roleContract.Clone())
				}
				guard := toolwrap.NewRoleGuardTool(control, controlContracts)
				built.Tools = append(built.Tools, toolwrap.WrapToolsWithHooks(toolwrap.WrapToolsWithRestrictedRun([]fantasy.AgentTool{guard}, toolwrap.RestrictedRunAuthorizer(h.coordinator.permissions)), hookRunner, isSubAgent)[0])
			}
		}
		built.Tools = toolwrap.FilterRoleContractTools(buildCtx, built.Tools)
		for _, name := range requiredControls {
			present := false
			for _, tool := range built.Tools {
				if tool.Info().Name == name {
					present = true
					break
				}
			}
			if !present {
				return failBuildScope(fmt.Errorf("batch control %q was not installed", name))
			}
		}
	}
	// Controls are installed after leaf admission; canonicalize the final
	// model-facing set, not just the earlier placeholder/leaf inventory.
	slices.SortStableFunc(built.Tools, func(a, b fantasy.AgentTool) int {
		return strings.Compare(a.Info().Name, b.Info().Name)
	})
	return built, nil
}

// InitializePrompt preserves the root-package API used by the web server.
func InitializePrompt(cfg *config.ConfigStore) (string, error) {
	return prompt.InitializePrompt(cfg)
}

var _ agentcall.CoordinatorPort = (*coordinator)(nil)

// finalizationWiring is the agent-root wrapper around the child-owned
// finalize.FinalizationComponent (task 225 finalwiring lane): the component
// type, its state and the wiring implementation live in the finalize child
// package; this root type only embeds the component and carries the root
// receiver adapters (bindRootFinalization over *sessionAgent, the
// turnStream-backed FinalizeTurn entry and the thin driver-start delegate).
type finalizationWiring struct {
	*finalize.FinalizationComponent
}

// newFinalizationWiring assembles the wiring from the composition-root deps.
// A disabled flag yields a nil wiring with no side effects; a partially
// installable configuration fails closed. The durable scope/read-facts
// implementation, the execution create/start and the finalize-turn/cancel
// policy are child-owned; this root function only bridges the root-owned
// deps (install holds, authority registry) and the coordinator-resolving
// BindScope hook into the child component ports.
func newFinalizationWiring(deps FinalizationWiringDeps, coord *coordinator) (*finalizationWiring, error) {
	if !deps.Enabled {
		return nil, nil
	}
	scopeFacts, err := newFinalizationScopeFactsAdapter(deps)
	if err != nil {
		return nil, err
	}
	component, err := finalize.NewFinalizationComponent(finalize.FinalizationComponentDeps{
		Conn:        deps.Conn,
		Messages:    deps.Messages,
		NoticeStore: deps.NoticeStore,
		DataDir:     deps.DataDir,
		Authorities: deps.Authorities,
		ResultGate:  deps.ResultGate,
		BindScope:   finalizationBindScopeFor(coord),
		ScopeFacts:  scopeFacts,
		Database:    deps.NoticeStore.TreeWriter,
		Poll:        defaultFinalizationPollInterval,
	})
	if err != nil {
		return nil, err
	}
	return &finalizationWiring{FinalizationComponent: component}, nil
}

// Coordinator-side implementation of tools.AwaitControl — the await_tasks
// tool (#1270): the top-level agent's way to fall asleep while it has live
// work. The tool layer is thin (await_tasks.go); this file owns the state:
// the "until: all" sleep flag in the arbiter (rule 4b of the turn arbiter),
// the optional max_wait once schedule (an uncancelled schedule keeps
// OnceWakeOpen set and would hold the run open, so the pending schedule id
// is remembered and cancelled on every clear path), and the live-work read,
// which reads the batch live reader (batch_nodes only).

var _ tools.AwaitControl = (*coordinator)(nil)

// awaitTasksMaxWaitBounds are await_tasks' max_wait_seconds bounds: a floor
// high enough to be useful and a ceiling of six hours.
const (
	awaitTasksMinWaitSeconds = 60
	awaitTasksMaxWaitSeconds = 21600
)

// workerAwaitBlockCap bounds every worker in-tool wait, with or without
// max_wait: it must stay under the 45m single-tool watchdog (agent.go
// toolExecutionMaxDefault). A var so tests can shrink it.
var workerAwaitBlockCap = 40 * time.Minute

// awaitTasksWorkerPollInterval is the worker path's live-work re-read cadence;
// a package var so tests can shrink it.
var awaitTasksWorkerPollInterval = time.Second

// awaitTasksWorkerSnapshotHook is a test-only synchronization seam. Production
// leaves it nil; callbacks run after each complete legacy snapshot.
var awaitTasksWorkerSnapshotHook atomic.Pointer[func(string, string)]

var (
	awaitTasksWorkerBatchPollIntervalOverride time.Duration
	awaitTasksWorkerBatchWaitCapOverride      time.Duration
	awaitTasksWorkerBatchMinWaitOverride      int
	awaitTasksWorkerBatchMaxWaitOverride      int
)

// RecordDroppedCandidate persists the provisional answer with no provider turn.
func (t finalizationWaitTurn) RecordDroppedCandidate(ctx context.Context) error {
	ts := t.ts
	ts.mu.Lock()
	skip := ts.finalizationCandidate.Candidate.MessageID != "" || ts.currentAssistant == nil || !isFinalizationCandidate(*ts.currentAssistant)
	ts.mu.Unlock()
	if skip {
		return nil
	}
	return composeFinalizationCandidate(ctx, ts, ts.finalization, FinalizationWaitDeps{}) // nil Compose: plain re-mark
}
