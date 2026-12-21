package toolset

// Component is the coordinator's agent/toolset build component (task #114
// lane comptools, phase 2): it holds buildAgent, buildTools/buildPolicyTools,
// finishToolAssembly's orchestration and the shared build-scope accessor,
// moved from internal/agent/tools_component.go. Root-only couplings (the
// coordinator's private fields, the batch-binding assembly branch, and the
// SessionAgentOptions composite literal with its private diskCaps field)
// stay behind the child-owned ports below and the root adapters that
// implement them in internal/agent/coordinator_tools.go.

import (
	"context"
	"log/slog"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/prompt"
	"github.com/PHPCraftdream/rush/internal/agent/prompt/skills"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchadapter/delegation"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchcore/modelcontrol"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchmeta"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit"
	toolwrap "github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	"github.com/PHPCraftdream/rush/internal/agent/safety/notify"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/agent/tools/hooks"
	"github.com/PHPCraftdream/rush/internal/agent/tools/mcp"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/sync/pubsub"
	"github.com/PHPCraftdream/rush/internal/kit/sys/shell/shellbg"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/filetracker"
	"github.com/PHPCraftdream/rush/internal/store/history"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// AgentBuildPort is the child-owned port for the SessionAgent build path
// (buildAgent). The SessionAgentOptions composite literal itself stays in
// the root adapter BuildSessionAgent, because the options struct has
// private fields (diskCaps) and root-only wiring (Coord, OnSessionIdle);
// everything the build DECIDES is computed here and carried in
// SessionAgentSpec.
type AgentBuildPort interface {
	// ConfigStore is the pinned-config entry point (Snapshot/WorkingDir/
	// prompt.Build store).
	ConfigStore() *config.ConfigStore
	// BuildAgentModels resolves this build's smart/fast models.
	BuildAgentModels(ctx context.Context, cfg *config.Config, isSubAgent bool) (agentcall.Model, agentcall.Model, error)
	// HasCallCredentials reports whether the context carries call
	// credentials (callCredentialsFrom != nil).
	HasCallCredentials(ctx context.Context) bool
	// CredentialProviderConfig resolves the credential-path provider
	// config for a provider id (callCredentialsFrom + credentialProviderConfig).
	CredentialProviderConfig(ctx context.Context, provider string) (config.ProviderConfig, bool)
	// Permissions is the permission service (nil on bare test fixtures).
	Permissions() permission.Service
	Sessions() coresession.Service
	Messages() message.Service
	Notify() pubsub.Publisher[notify.Notification]
	// ReadyGate returns the coordinator's fallback build gate
	// (&coordinator.readyWg); agentcall.ReadyGateFor picks ctx's gate over it.
	ReadyGate(ctx context.Context) *agentcall.ReadyGate
	// BuildSessionAgent constructs the SessionAgent from the spec computed
	// by Component.BuildAgent (root adapter: fills the private fields).
	BuildSessionAgent(spec SessionAgentSpec) agentcall.SessionAgent
	// DefaultCheckpointInterval is the root's defaultCheckpointInterval
	// const (fork patch, batch 8).
	DefaultCheckpointInterval() time.Duration
}

// ToolAssemblyPort is the child-owned port for the tool-slice build path
// (buildTools/buildPolicyTools and finishToolAssembly's non-batch tail).
// Root-only couplings (the batch binding handle and its ingress shell /
// work-build constructors, the coordinator-facing control-tool interfaces)
// are port members implemented by the root adapter.
type ToolAssemblyPort interface {
	AgentTool(ctx context.Context) (fantasy.AgentTool, error)
	AgenticFetchTool(ctx context.Context, client *http.Client) (fantasy.AgentTool, error)
	History() history.Service
	Filetracker() filetracker.Service
	// Skills consolidates the coordinator's skill inventory -- the full
	// configured skill list, the active subset, and the skill file tracker
	// -- into one typed aggregate value (coordinator-owned state, not a
	// package table).
	Skills() SkillSources
	Background() *shellbg.BackgroundShellManager
	NotifyBackgroundJobDone(sessionID string, sh *shellbg.BackgroundShell)
	// AgentControl/WakeControl/AwaitControl expose the coordinator under
	// its tools-package control interfaces for tool construction.
	AgentControl() tools.AgentControl
	WakeControl() tools.WakeControl
	AwaitControl() tools.AwaitControl
	// MCP consolidates the two cohesive MCP accessors the tool build path
	// consumes -- the live mcp.Owner registry and the MCPOutputAccess
	// allowlist handle -- into one typed aggregate value.
	MCP() MCPBundle
	// FinishBatchBoundAssembly is the root adapter for finishToolAssembly's
	// batch-bound branch (batch binding handle, BatchInvocation with its
	// private roleConfig field, ingress shell/work-build constructors).
	FinishBatchBoundAssembly(ctx context.Context, filteredTools []fantasy.AgentTool, hookRunner *hooks.Runner, isSubAgent bool, allowed []string, cfg *config.Config) (toolwrap.PolicyToolBuild, error)
}

// CallPolicyPort is the child-owned port for per-call scope/build-scope
// policy state (the coordinator's shared build scope and the batch-binding
// presence probes used by buildPolicyTools/finishToolAssembly).
type CallPolicyPort interface {
	WorkerSubAgentActiveForCall(ctx context.Context, cfg *config.Config) bool
	// SharedBuildScope trio: lazily-created coordinator-level build scope
	// under its own mutex; values are agentcall.BuildResourceScope handles.
	SharedBuildScopeMu() *sync.Mutex
	SharedBuildScope() *agentcall.BuildResourceScope
	SetSharedBuildScope(*agentcall.BuildResourceScope)
	// BatchBound reports a batch binding for the coordinator (bind != nil).
	BatchBound() bool
	// BatchControlsBound reports a binding with model controls (bind != nil
	// && bind.controls != nil).
	BatchControlsBound() bool
	// BatchWorkTarget is the root's batchWorkTarget predicate.
	BatchWorkTarget(name string) bool
}

// SkillSources is the typed aggregate over the coordinator's skill
// inventory returned by ToolAssemblyPort.Skills (full configured list,
// active subset, skill file tracker).
type SkillSources struct {
	All     []*skills.Skill
	Active  []*skills.Skill
	Tracker *skills.Tracker
}

// MCPBundle is the typed aggregate over the coordinator's MCP tool-
// construction state returned by ToolAssemblyPort.MCP (live owner registry
// and MCPOutputAccess allowlist handle).
type MCPBundle struct {
	Owner        *mcp.Owner
	OutputAccess *tools.MCPOutputAccess
}

// Host is the combined port the root coordinatorToolsHost implements:
// exactly three child-owned ports (AgentBuildPort, ToolAssemblyPort,
// CallPolicyPort).
type Host interface {
	AgentBuildPort
	ToolAssemblyPort
	CallPolicyPort
}

// SessionAgentSpec carries everything Component.BuildAgent decides for the
// SessionAgent construction. The root adapter maps it onto the root
// SessionAgentOptions literal (adding Coord, OnSessionIdle and the private
// diskCaps field from coordinator state).
type SessionAgentSpec struct {
	SmartModel           agentcall.Model
	FastModel            agentcall.Model
	SystemPromptPrefix   string
	IsSubAgent           bool
	DisableAutoSummarize bool
	IsYolo               bool
	Sessions             coresession.Service
	Messages             message.Service
	Config               *config.ConfigStore
	Notify               pubsub.Publisher[notify.Notification]
	StreamIdleTimeout    time.Duration
	ToolMaxDuration      time.Duration
	CheckpointInterval   time.Duration
	DataDirectory        string
	RunAllowlists        permission.SessionRunAllowlistManager
	RestrictedRuns       permission.RestrictedRunAuthorizer
}

// nestedAgentToolWarnOnce rate-limits the task #1050 nested-delegation
// warning to once per process, since a misconfigured task agent would
// otherwise log on every buildTools call for every sub-agent turn.
// (moved from internal/agent/coordinator_tools.go)
var nestedAgentToolWarnOnce sync.Once

// Component is the agent/toolset build component; construct with
// NewComponent over a Host implemented by the root coordinatorToolsHost.
type Component struct{ host Host }

// NewComponent binds the component to its host port.
func NewComponent(host Host) *Component { return &Component{host: host} }

// BuildAgent builds the SessionAgent for prompt/agent. Moved from
// internal/agent/tools_component.go (toolsComponent.buildAgent); see the
// original for the full snapshot-consistency rationale (task #576/P1-3).
func (p *Component) BuildAgent(ctx context.Context, buildPrompt *prompt.Prompt, agent config.Agent, isSubAgent bool) (agentcall.SessionAgent, error) {
	// ONE snapshot for the entire build: models, prompt, and tools. Before
	// this (task #576/P1-3), models came from buildAgentModels' own
	// Snapshot() while the provider options/system-prompt-prefix/Options
	// fields below and buildTools' many reads each took a fresh, separately
	// timed cfg store read. A reload landing anywhere in between could hand
	// back an agent whose model, prompt (WorkerAvailable) and toolset
	// (worker tool layering, hooks, grep/ls options, attribution, skills
	// paths) disagreed with each other -- an internally inconsistent agent
	// built across two config generations. Threading this one cfg through
	// closes that gap for all of the above; only explicitly-declared live
	// *policy* reads remain, plus MCP tools,
	// which are deliberately NOT pinned -- see the MCP block in buildTools
	// for why.
	cfg, _ := p.host.ConfigStore().Snapshot()

	smart, fast, err := p.host.BuildAgentModels(ctx, cfg, isSubAgent)
	if err != nil {
		return nil, err
	}

	var smartProviderCfg config.ProviderConfig
	if p.host.HasCallCredentials(ctx) {
		if credCfg, ok := p.host.CredentialProviderConfig(ctx, smart.ModelCfg.Provider); ok {
			smartProviderCfg = credCfg
		}
	} else {
		smartProviderCfg, _ = cfg.Providers.Get(smart.ModelCfg.Provider)
	}
	opts := cfg.Options
	var streamIdleTimeout time.Duration
	if opts != nil && opts.StreamIdleTimeoutSeconds > 0 {
		streamIdleTimeout = time.Duration(opts.StreamIdleTimeoutSeconds) * time.Second
	}
	// Never-freeze backstop: bound the watchdog's tool-pause.
	var toolMaxDuration time.Duration
	if opts != nil && opts.StreamToolTimeoutSeconds > 0 {
		toolMaxDuration = time.Duration(opts.StreamToolTimeoutSeconds) * time.Second
	}
	// Fork patch: batch 8 — mid-stream checkpoint interval.
	var checkpointInterval time.Duration
	if opts != nil {
		switch {
		case opts.CheckpointIntervalSeconds > 0:
			checkpointInterval = time.Duration(opts.CheckpointIntervalSeconds) * time.Second
		case opts.CheckpointIntervalSeconds == -1:
			checkpointInterval = 0 // explicitly disabled
		default:
			checkpointInterval = p.host.DefaultCheckpointInterval()
		}
	}
	// DisableAutoSummarize/DataDirectory must also tolerate a nil Options —
	// the streamIdle/toolMax/checkpointInterval reads above already do.
	var disableAutoSummarize bool
	var dataDirectory string
	if opts != nil {
		disableAutoSummarize = opts.DisableAutoSummarize
		dataDirectory = opts.DataDirectory
	}
	// R3-4: the turn-level activation of per-call restricted-run policies
	// needs the optional permission extension. Nil-safe like
	// Permissions() everywhere else in this function (bare test-fixture
	// coordinators).
	var runAllowlists permission.SessionRunAllowlistManager
	if p.host.Permissions() != nil {
		if mgr, ok := p.host.Permissions().(permission.SessionRunAllowlistManager); ok {
			runAllowlists = mgr
		}
	}
	result := p.host.BuildSessionAgent(SessionAgentSpec{
		SmartModel:           smart,
		FastModel:            fast,
		SystemPromptPrefix:   smartProviderCfg.SystemPromptPrefix,
		IsSubAgent:           isSubAgent,
		DisableAutoSummarize: disableAutoSummarize,
		// permissions can be nil on bare test-fixture coordinators; treat
		// that as fail-closed (not YOLO) rather than panicking.
		IsYolo:            p.host.Permissions() != nil && p.host.Permissions().SkipRequests(),
		Sessions:          p.host.Sessions(),
		Messages:          p.host.Messages(),
		Config:            p.host.ConfigStore(),
		Notify:            p.host.Notify(),
		StreamIdleTimeout: streamIdleTimeout,
		ToolMaxDuration:   toolMaxDuration,
		DataDirectory:     dataDirectory,
		RunAllowlists:     runAllowlists,
		// R12-H2b §2.4 (diskCaps), phase-3 OnSessionIdle and Coord are
		// coordinator-owned; the root BuildSessionAgent adapter adds them.
		RestrictedRuns:     toolwrap.RestrictedRunAuthorizer(p.host.Permissions()),
		CheckpointInterval: checkpointInterval, // Fork patch: batch 8
	})

	// R1-1: resolve the per-call worker-active predicate SYNCHRONOUSLY,
	// before the async build goroutines below are registered — the value
	// they see is fixed at UpdateModels/buildAgent call time, never a lazy
	// read of shared state from inside an already-running goroutine (the
	// hooks/runner.go sync-capture pattern). With a CallOptions-carrying
	// context the value is this call's own ModelRole; without one it is
	// the legacy shared field, read here under its mutex rather than
	// later on a goroutine.
	workerActive := p.host.WorkerSubAgentActiveForCall(ctx, cfg)

	gate := agentcall.ReadyGateFor(ctx, p.host.ReadyGate(ctx))
	gate.Go(func() error {
		// Orchestrator block only ever applies to the top-level coder prompt
		// (isSubAgent false) — a sub-agent renders task.md.tpl via
		// taskPrompt, which doesn't reference WorkerAvailable, but guarding
		// on !isSubAgent here keeps this call's intent explicit rather than
		// relying on the template to ignore the field.
		// Same pinned cfg as the models above and buildTools below — see
		// this function's opening comment.
		systemPrompt, err := buildPrompt.Build(ctx, smart.Model.Provider(), smart.Model.Model(), p.host.ConfigStore(), cfg, !isSubAgent && workerActive)
		if err != nil {
			return err
		}
		result.SetSystemPrompt(systemPrompt)
		return nil
	})

	gate.Go(func() error {
		tools, err := p.BuildTools(ctx, cfg, agent, isSubAgent)
		if err != nil {
			return err
		}
		result.SetTools(tools)
		return nil
	})

	return result, nil
}

// BuildToolsAgentConfigForCall shapes the agent config for THIS call.
// Moved from toolsComponent (thin delegate form).
func (p *Component) BuildToolsAgentConfigForCall(ctx context.Context, cfg *config.Config, agent config.Agent, isSubAgent bool) config.Agent {
	return BuildToolsAgentConfigForCall(p.host, ctx, cfg, agent, isSubAgent)
}

// BuildToolsAgentConfig is the legacy, context-less form of
// BuildToolsAgentConfigForCall, kept for direct tests: it behaves exactly
// like a caller whose context carries no CallOptions.
func (p *Component) BuildToolsAgentConfig(cfg *config.Config, agent config.Agent, isSubAgent bool) config.Agent {
	return p.BuildToolsAgentConfigForCall(context.Background(), cfg, agent, isSubAgent)
}

// ApplyCallDisableSubAgents implements the per-call `--agents single`
// sub-agent ban (R1-1); moved from toolsComponent (thin delegate form).
func (p *Component) ApplyCallDisableSubAgents(ctx context.Context, cfg *config.Config, agent config.Agent, isSubAgent bool) config.Agent {
	return ApplyCallDisableSubAgents(p.host, ctx, cfg, agent, isSubAgent)
}

// ApplyCallFolderScope implements the per-call scoped filesystem toolset;
// moved from toolsComponent (thin delegate form).
func (p *Component) ApplyCallFolderScope(ctx context.Context, agent config.Agent) config.Agent {
	return ApplyCallFolderScope(p.host, ctx, agent)
}

// ApplyNoRealWorkspaceToolFloor is buildTools' final AllowedTools floor;
// moved from toolsComponent (thin delegate form).
func (p *Component) ApplyNoRealWorkspaceToolFloor(cfg *config.Config, agent config.Agent, disk tools.DiskProvider) config.Agent {
	return ApplyNoRealWorkspaceToolFloor(p.host, cfg, agent, disk)
}

var (
	defaultBackgroundJobWall = shellbg.DefaultJobWallTimeout
	defaultBackgroundJobIdle = shellbg.DefaultJobIdleQuietPeriod
)

// resolveBackgroundJobLimits mirrors coordinator.resolveBackgroundJobTimeouts.
// Wall: CallOptions (<0 = explicit off, >0 = wall override), else config
// BackgroundJobDefaultTimeoutSeconds (<=0 = explicit off, >0 = seconds), else
// the safe default wall (30m); an explicit wall OFF disables BOTH limits.
// Idle: config BackgroundJobIdleTimeoutSeconds (nil = default idle 10m;
// <=0 = off; >0 = seconds), ELSE the safe default idle 10m; a positive wall
// override does NOT disable the idle default. Explicit wall off => idle 0.
func resolveBackgroundJobLimits(ctx context.Context, cfg *config.Config) (wall, idle time.Duration) {
	var callWall time.Duration
	if opts := agentcall.CallOptionsFrom(ctx); opts != nil {
		if opts.BackgroundJobDefaultTimeout < 0 {
			return 0, 0
		}
		if opts.BackgroundJobDefaultTimeout > 0 {
			callWall = opts.BackgroundJobDefaultTimeout
		}
	}
	var wallCfg, idleCfg *int
	if cfg != nil && cfg.Options != nil {
		wallCfg, idleCfg = cfg.Options.BackgroundJobDefaultTimeoutSeconds, cfg.Options.BackgroundJobIdleTimeoutSeconds
	}
	wall = callWall
	if wall == 0 {
		if wallCfg != nil {
			if *wallCfg > 0 {
				wall = time.Duration(*wallCfg) * time.Second
			} else {
				return 0, 0 // explicit wall off disables both limits
			}
		} else {
			wall = defaultBackgroundJobWall
		}
	}
	idle = defaultBackgroundJobIdle
	if idleCfg != nil {
		if *idleCfg > 0 {
			idle = time.Duration(*idleCfg) * time.Second
		} else {
			idle = 0
		}
	}
	return wall, idle
}

type backgroundJobLimitsTool struct {
	fantasy.AgentTool
	cfg  *config.Config
	wall time.Duration
	idle time.Duration
}

func (t backgroundJobLimitsTool) Run(ctx context.Context, call fantasy.ToolCall) (fantasy.ToolResponse, error) {
	if _, ok := tools.BackgroundJobLimitsFrom(ctx); ok {
		return t.AgentTool.Run(ctx, call)
	}
	wall, idle := t.wall, t.idle
	if agentcall.CallOptionsFrom(ctx) != nil {
		wall, idle = resolveBackgroundJobLimits(ctx, t.cfg)
	}
	return t.AgentTool.Run(tools.WithBackgroundJobLimits(ctx, wall, idle), call)
}

// BuildTools builds the tool slice for agent. cfg is the pinned
// *config.Config the caller captured for this whole buildAgent call (task
// #576/P1-3). Moved from toolsComponent.buildTools; for the full MCP
// live-data rationale see the original root comment
// (internal/agent/coordinator_tools.go, buildTools doc).
func (p *Component) BuildTools(ctx context.Context, cfg *config.Config, agent config.Agent, isSubAgent bool) ([]fantasy.AgentTool, error) {
	if opts := agentcall.CallOptionsFrom(ctx); opts != nil && buildScopeFrom(ctx) == nil {
		agentcall.EnsureCallBuildScope(opts)
		defer opts.BuildScope.Close()
	}
	built, err := p.BuildPolicyTools(ctx, cfg, agent, isSubAgent)
	return built.Tools, err
}

// buildScopeFrom returns the trusted call state's build-resource scope
// carried by ctx (nil for legacy contexts without per-call options). Tool
// construction registers its Construction releases in this scope.
// (moved from internal/agent/contract_bridge.go's callBuildScopeFrom)
func buildScopeFrom(ctx context.Context) *agentcall.BuildResourceScope {
	if opts := agentcall.CallOptionsFrom(ctx); opts != nil {
		return agentcall.EnsureCallBuildScope(opts)
	}
	return nil
}

// BuildPolicyTools applies the per-call policy filters and constructs the
// tool slice. Moved from toolsComponent.buildPolicyTools.
func (p *Component) BuildPolicyTools(ctx context.Context, cfg *config.Config, agent config.Agent, isSubAgent bool) (toolwrap.PolicyToolBuild, error) {
	if opts := agentcall.CallOptionsFrom(ctx); opts != nil {
		if opts.RoleContract != nil {
			ctx = delegation.WithParentRoleConfigSnapshot(ctx, cfg)
		}
	}
	agent = p.ApplyCallDisableSubAgents(ctx, cfg, agent, isSubAgent)
	agent = p.BuildToolsAgentConfigForCall(ctx, cfg, agent, isSubAgent)
	agent = p.ApplyCallFolderScope(ctx, agent)
	agent = ApplyCallReviewerReadOnly(p.host, ctx, agent, isSubAgent)

	// The scope and disk provider the fs_* tools constructed below are
	// built with: THIS call's FolderScope/DiskProvider, or their zero
	// values for a call with no CallOptions (or a CallOptions that sets
	// neither). The zero scope grants nothing, so the constructions
	// themselves are inert; which fs_* tools reach the returned slice is
	// decided by agent.AllowedTools membership -- ApplyCallFolderScope
	// for a scoped call, the config defaults for an unscoped one. The
	// zero (nil) disk provider means each constructor normalises to the
	// real filesystem (diskOrOS) -- see CallOptions.DiskProvider's doc
	// comment for why it is deliberately not part of that same
	// zero-scope-denies-everything story.
	var scope permission.FolderScope
	var disk tools.DiskProvider
	if callOpts := agentcall.CallOptionsFrom(ctx); callOpts != nil {
		if callOpts.FolderScope != nil {
			scope = *callOpts.FolderScope
		}
		disk = callOpts.DiskProvider
	}

	// R14-1 (P0, SDK review round 14): final capability floor. Must run
	// LAST -- after worker layering and the folder-scope re-adds above
	// -- so the disabled-tools list is a floor no layering can punch
	// through (see ApplyNoRealWorkspaceToolFloor's doc).
	agent = p.ApplyNoRealWorkspaceToolFloor(cfg, agent, disk)
	agent = batchmeta.ApplyBatchQuestionRouteFloor(ctx, agent)

	// SSRF guard escape hatch (Options.AllowPrivateNetworkFetch, off by
	// default): when enabled, every model-facing HTTP tool below gets an
	// explicit allowPrivate=true client instead of letting its own nil
	// fallback build the guarded default. See ssrf_guard.go.
	//
	// Options can be nil on bare test fixtures; every Options read below
	// tolerates that.
	var allowPrivateNetworkFetch bool
	var attribution *config.Attribution
	var skillsPaths []string
	var logFile string
	var dataDirectory string
	if cfg.Options != nil {
		allowPrivateNetworkFetch = cfg.Options.AllowPrivateNetworkFetch
		attribution = cfg.Options.Attribution
		skillsPaths = cfg.Options.SkillsPaths
		dataDirectory = cfg.Options.DataDirectory
		if cfg.Options.DataDirectory != "" {
			logFile = filepath.Join(cfg.Options.DataDirectory, "logs", "rush.log")
		}
	}
	fetchClient := func(timeout time.Duration) *http.Client {
		if !allowPrivateNetworkFetch {
			return nil
		}
		return tools.NewSSRFGuardedClient(timeout, true)
	}

	outputAccess := p.host.MCP().OutputAccess
	var allTools []fantasy.AgentTool
	if slices.Contains(agent.AllowedTools, modelkit.AgentToolName) {
		if isSubAgent {
			// Recursion guard (task #1050): this build is for the task
			// agent itself -- the only isSubAgent=true build in production
			// (see agent_tool.go's buildAgent call). Handing it the
			// "agent" tool would let the agent tool build a fresh copy of the
			// same task agent, whose buildTools would see modelkit.AgentToolName
			// again and recurse forever, each level registering two more
			// goroutines on the shared ready gate that every run entry point
			// blocks on via ReadyGate.Wait(). Deny unconditionally, no matter
			// what AllowedTools says.
			nestedAgentToolWarnOnce.Do(func() {
				slog.Warn("task agent AllowedTools includes the agent tool; denying it to prevent nested delegation recursion", "agent", agent.Name)
			})
		} else {
			agentTool, err := p.host.AgentTool(ctx)
			if err != nil {
				return toolwrap.PolicyToolBuild{}, err
			}
			allTools = append(allTools, agentTool)
		}
	}

	if slices.Contains(agent.AllowedTools, tools.AgenticFetchToolName) {
		agenticFetchTool, err := p.host.AgenticFetchTool(ctx, fetchClient(30*time.Second))
		if err != nil {
			return toolwrap.PolicyToolBuild{}, err
		}
		allTools = append(allTools, agenticFetchTool)
	}

	// Get the model name for the agent
	modelID := ""
	if modelCfg, ok := cfg.Models[agent.Model]; ok {
		if model := cfg.GetModel(modelCfg.Provider, modelCfg.Model); model != nil {
			modelID = model.ID
		}
	}

	// Build hook runner if PreToolUse hooks are configured.
	var hookRunner *hooks.Runner
	if preToolHooks := cfg.Hooks[hooks.EventPreToolUse]; len(preToolHooks) > 0 {
		hookRunner = hooks.NewRunner(preToolHooks, p.host.ConfigStore().WorkingDir(), p.host.ConfigStore().WorkingDir())
	}

	// Background-job completion notification. When a bash command
	// auto-backgrounds and later finishes, NotifyBackgroundJobDone persists a
	// bg_shell_done session_notices row (wake=1); the owning session's next
	// turn pulls it into history (a running turn at a step boundary). A turn
	// is started for it by the web process (AutoResumeOnJobDone, at most
	// maxConsecutiveAutoResumes per human message) or by a `rush run` loop's
	// own reaction turn (the same policy: with AutoResumeOnJobDone off a
	// bg-shell-only notice waits for the next natural turn; the loop has no
	// cap). Kill-switch defaults to ON. A `rush run` process registers this
	// callback too, so the row can also appear while its loop waits.
	opts := cfg.Options
	notifyDone := opts == nil || opts.NotifyOnBackgroundJobDone == nil || *opts.NotifyOnBackgroundJobDone
	backgroundManager := p.host.Background()
	if backgroundManager == nil {
		backgroundManager = shellbg.NewBackgroundShellManager()
	}
	var onBgDone func(string, *shellbg.BackgroundShell)
	if notifyDone {
		onBgDone = func(sessionID string, sh *shellbg.BackgroundShell) {
			p.host.NotifyBackgroundJobDone(sessionID, sh)
		}
	}

	bashWall, bashIdle := resolveBackgroundJobLimits(ctx, cfg)
	bashTool := backgroundJobLimitsTool{
		AgentTool: tools.NewBashTool(p.host.Permissions(), p.host.ConfigStore().WorkingDir(), attribution, modelID, onBgDone, backgroundManager),
		cfg:       cfg, wall: bashWall, idle: bashIdle,
	}
	allTools = append(
		allTools,
		tools.NewAskQuestionTool(),
		bashTool,
		tools.NewRushInfoTool(p.host.ConfigStore(), p.host.Skills().All, p.host.Skills().Active, p.host.Skills().Tracker),
		tools.NewInspectAgentTool(p.host.AgentControl()),
		tools.NewInjectAgentTool(p.host.AgentControl()),
		tools.NewStopAgentTool(p.host.AgentControl()),
		tools.NewWakeinTool(p.host.WakeControl()),
		tools.NewAwaitTasksTool(p.host.AwaitControl()),
		tools.NewWakeonTool(p.host.WakeControl()),
		tools.NewWakeLoopTool(p.host.WakeControl()),
		tools.NewWakeListTool(p.host.WakeControl()),
		tools.NewWakeCancelTool(p.host.WakeControl()),
		tools.NewDownloadTool(p.host.Permissions(), p.host.ConfigStore().WorkingDir(), fetchClient(5*time.Minute)),
		tools.NewEditTool(p.host.Permissions(), p.host.History(), p.host.Filetracker(), p.host.ConfigStore().WorkingDir()),
		tools.NewMultiEditTool(p.host.Permissions(), p.host.History(), p.host.Filetracker(), p.host.ConfigStore().WorkingDir()),
		tools.NewFetchTool(p.host.Permissions(), p.host.ConfigStore().WorkingDir(), fetchClient(30*time.Second)),
		tools.NewGitReadTool(p.host.ConfigStore().WorkingDir()),
		tools.NewGlobTool(p.host.ConfigStore().WorkingDir(), p.host.Permissions()),
		tools.NewGrepTool(p.host.ConfigStore().WorkingDir(), cfg.Tools.Grep, p.host.Permissions()),
		tools.NewLsTool(p.host.Permissions(), p.host.ConfigStore().WorkingDir(), cfg.Tools.Ls),
		tools.NewReadDelegationTranscriptTool(p.host.Sessions(), p.host.Messages()),
		tools.NewRunCommandTool(p.host.Permissions(), p.host.ConfigStore().WorkingDir()),
		tools.NewSourcegraphTool(fetchClient(30*time.Second)),
		tools.NewTodosTool(p.host.Sessions()),
		tools.NewViewTool(p.host.Permissions(), p.host.Filetracker(), p.host.Skills().Tracker, p.host.ConfigStore().WorkingDir(), skillsPaths...),
		tools.NewWriteTool(p.host.Permissions(), p.host.History(), p.host.Filetracker(), p.host.ConfigStore().WorkingDir()),
		// Guarded all-or-nothing delete_files: in-tree files, symlinks and directories; the rush data dir is refused.
		tools.NewDeleteFilesTool(p.host.Permissions(), p.host.ConfigStore().WorkingDir(), dataDirectory),

		// Scoped, batch-capable fs_* family, constructed with THIS
		// call's scope (see the extraction above; the zero value denies
		// everything) and THIS call's disk provider (nil normalises to
		// the real disk inside each constructor). NewFSGrepTool takes
		// workingDir first and scope second; the other seven take scope
		// first. Every constructor's LAST parameter is the DiskProvider
		// precisely because of that reversed-order outlier: a trailing
		// parameter needs no per-constructor special case.
		tools.NewFSListTool(scope, p.host.ConfigStore().WorkingDir(), cfg.Tools.Ls, disk),
		tools.NewFSFindTool(scope, p.host.ConfigStore().WorkingDir(), disk),
		tools.NewFSReadTool(scope, p.host.Filetracker(), p.host.ConfigStore().WorkingDir(), disk),
		tools.NewFSGrepTool(p.host.ConfigStore().WorkingDir(), scope, cfg.Tools.Grep, disk),
		tools.NewFSWriteTool(scope, p.host.Permissions(), p.host.History(), p.host.Filetracker(), p.host.ConfigStore().WorkingDir(), disk),
		tools.NewFSReplaceTool(scope, p.host.Permissions(), p.host.History(), p.host.Filetracker(), p.host.ConfigStore().WorkingDir(), disk),
		tools.NewFSWriteLinesTool(scope, p.host.Permissions(), p.host.History(), p.host.Filetracker(), p.host.ConfigStore().WorkingDir(), disk),
		tools.NewFSDeleteTool(scope, p.host.Permissions(), p.host.ConfigStore().WorkingDir(), disk),
	)

	// R15-1 (P0, SDK review round 15): rush_logs reads a real host
	// file -- Options.DataDirectory's logs/rush.log. With no data
	// directory (an ephemeral SDK session) there is no log file to
	// read, and falling back to the RELATIVE logs/rush.log would
	// resolve against the host process's own working directory, so
	// the tool is simply not constructed or offered at all.
	if logFile != "" {
		allTools = append(allTools, tools.NewRushLogsTool(logFile))
	}

	// cfg.MCP presence is pinned config data (any MCP server configured at
	// all, enabled or not), unlike the tool set itself below -- see the
	// buildTools doc for why.
	if len(cfg.MCP) > 0 {
		allTools = append(
			allTools,
			tools.NewListMCPResourcesTool(p.host.ConfigStore(), p.host.Permissions(), p.host.MCP().Owner),
			tools.NewReadMCPResourceTool(p.host.ConfigStore(), p.host.Permissions(), p.host.MCP().Owner, outputAccess),
		)
	}

	filteredTools := make([]fantasy.AgentTool, 0, len(allTools))
	for _, tool := range allTools {
		if slices.Contains(agent.AllowedTools, tool.Info().Name) {
			filteredTools = append(filteredTools, tool)
		}
	}

	allowedControls := batchinst.ControlAvailability(filteredTools, agent.AllowedTools, p.host.BatchWorkTarget)
	allowedControls = toolwrap.FilterRoleToolNames(ctx, allowedControls)
	{
		if p.host.BatchControlsBound() {
			for _, name := range allowedControls {
				if name == tools.AwaitTasksToolName {
					for i, tool := range filteredTools {
						if tool.Info().Name == name {
							filteredTools[i] = tools.NewBatchAwaitTasksTool(p.host.AwaitControl())
						}
					}
					continue
				}
				filteredTools = append(filteredTools, modelcontrol.NewPlaceholder(name))
			}
		}
	}

	// GetMCPTools reads the live MCP tool registry; apply the configured MCP allowlist below.
	for _, tool := range tools.GetMCPTools(p.host.Permissions(), p.host.ConfigStore(), p.host.ConfigStore().WorkingDir(), p.host.MCP().Owner, outputAccess) {
		if agent.AllowedMCP == nil {
			// No MCP restrictions
			filteredTools = append(filteredTools, tool)
			continue
		}
		if len(agent.AllowedMCP) == 0 {
			// No MCPs allowed
			slog.Debug("No MCPs allowed", "tool", tool.Name(), "agent", agent.Name)
			break
		}

		for mcp, tools := range agent.AllowedMCP {
			if mcp != tool.MCP() {
				continue
			}
			if len(tools) == 0 || slices.Contains(tools, tool.MCPToolName()) {
				filteredTools = append(filteredTools, tool)
				break
			}
			slog.Debug("MCP not allowed", "tool", tool.Name(), "agent", agent.Name)
		}
	}
	filteredTools = toolwrap.FilterRoleContractTools(ctx, filteredTools)
	admitMCPOutputSources(outputAccess, filteredTools)
	slices.SortFunc(filteredTools, func(a, b fantasy.AgentTool) int {
		return strings.Compare(a.Info().Name, b.Info().Name)
	})
	return p.FinishToolAssembly(ctx, filteredTools, hookRunner, isSubAgent, allowedControls, cfg)
}

// RejectScopedCallOnCLIProvider refuses a folder-scoped call whose RESOLVED
// provider for the given role is a CLI provider: the Component spelling of
// the original toolsComponent.rejectScopedCallOnCLIProvider (restored as the
// 11th converted method, task #114 follow-up), delegating to the package
// function it shares a body with.
func (p *Component) RejectScopedCallOnCLIProvider(ctx context.Context, role string, providerCfg config.ProviderConfig) error {
	return RejectScopedCallOnCLIProvider(ctx, role, providerCfg)
}

// SharedBuildScopeFor lazily creates the coordinator-level build scope for
// tool assemblies without trusted call state (the shared session toolset).
// Moved from toolsComponent.sharedBuildScopeFor.
func (p *Component) SharedBuildScopeFor() *agentcall.BuildResourceScope {
	p.host.SharedBuildScopeMu().Lock()
	defer p.host.SharedBuildScopeMu().Unlock()
	if p.host.SharedBuildScope() == nil {
		p.host.SetSharedBuildScope(agentcall.NewBuildResourceScope())
	}
	return p.host.SharedBuildScope()
}

// FinishToolAssembly is the final construction boundary. Flag OFF (no batch
// binding): the historical branch, byte-for-byte — async wrappers, then
// hooks/restrictions, then the stall-detach wrapper. Flag ON: hooks and
// restrictions run once in the root adapter, then every batch-admissible
// work tool is re-armed through the ONE authority (batchRuntime.Invoke) and
// the old async/stall wrappers are NOT installed. allowed is the build's
// control grant list: batchinst.ControlAvailability over the final filtered
// tools and AllowedTools, computed once in BuildPolicyTools.
// Moved from toolsComponent.finishToolAssembly: the batch-bound branch is
// the root adapter FinishBatchBoundAssembly (port member) because it needs
// the batch binding handle and BatchInvocation's private roleConfig field.
func (p *Component) FinishToolAssembly(ctx context.Context, filteredTools []fantasy.AgentTool, hookRunner *hooks.Runner, isSubAgent bool, allowed []string, configs ...*config.Config) (toolwrap.PolicyToolBuild, error) {
	var cfg *config.Config
	if len(configs) > 0 {
		cfg = configs[0]
	}
	if p.host.BatchBound() {
		return p.host.FinishBatchBoundAssembly(ctx, filteredTools, hookRunner, isSubAgent, allowed, cfg)
	}
	// Per-call pinned tool slices bypass sessionAgent.SetTools, so apply the
	// restricted-run gate at this assembly boundary as well as at the agent
	// boundary. This keeps every actual dispatch path fail-closed. Hooks are
	// applied outside this wrapper below so PreToolUse runs first.
	filteredTools = toolwrap.DecoratePolicyTools(filteredTools, toolwrap.RestrictedRunAuthorizer(p.host.Permissions()), hookRunner, isSubAgent)
	filteredTools = toolwrap.FilterRoleContractTools(ctx, filteredTools)
	// The outer role guard must run before hooks and every other policy layer.
	return toolwrap.NewPolicyToolBuild(filteredTools), nil
}

// admitMCPOutputSources marks every concrete tools.Tool in the final slice
// as an allowed MCP output source.
// (moved from internal/agent/coordinator_tools.go)
func admitMCPOutputSources(access *tools.MCPOutputAccess, final []fantasy.AgentTool) {
	for _, tool := range final {
		if source, ok := tool.(*tools.Tool); ok {
			access.Allowed[source.Name()] = true
		}
	}
}
