package toolset

// Tests for the phase-2 component APIs (Component/Host/SessionAgentSpec,
// task #114 lane comptools): every new exported API is exercised over a
// fake host, mirroring how the root coordinatorToolsHost implements the
// port (see internal/agent/coordinator_tools.go).

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/prompt"
	"github.com/PHPCraftdream/rush/internal/agent/provider/cliprovider"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchcore/modelcontrol"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	toolwrap "github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	"github.com/PHPCraftdream/rush/internal/agent/safety/notify"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/agent/tools/hooks"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/sync/csync"
	"github.com/PHPCraftdream/rush/internal/kit/sync/pubsub"
	"github.com/PHPCraftdream/rush/internal/kit/sys/shell/shellbg"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/filetracker"
	"github.com/PHPCraftdream/rush/internal/store/history"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

// fakeLanguageModel satisfies fantasy.LanguageModel with inert stubs so the
// BuildAgent gate goroutines never dereference a nil model.
type fakeLanguageModel struct{ provider, name string }

func (m fakeLanguageModel) Generate(context.Context, fantasy.Call) (*fantasy.Response, error) {
	return nil, nil
}

func (m fakeLanguageModel) Stream(context.Context, fantasy.Call) (fantasy.StreamResponse, error) {
	return nil, nil
}

func (m fakeLanguageModel) GenerateObject(context.Context, fantasy.ObjectCall) (*fantasy.ObjectResponse, error) {
	return nil, nil
}

func (m fakeLanguageModel) StreamObject(context.Context, fantasy.ObjectCall) (fantasy.ObjectStreamResponse, error) {
	return nil, nil
}
func (m fakeLanguageModel) Provider() string { return m.provider }
func (m fakeLanguageModel) Model() string    { return m.name }

// fakeSessionAgent satisfies agentcall.SessionAgent (via a nil embedded
// interface; the build path only calls the setters recorded below) and
// records the setters the build path calls.
type fakeSessionAgent struct {
	agentcall.SessionAgent
	systemPrompt string
	toolsSet     []fantasy.AgentTool
}

func (a *fakeSessionAgent) SetSystemPrompt(systemPrompt string) { a.systemPrompt = systemPrompt }

func (a *fakeSessionAgent) Run(context.Context, agentcall.SessionAgentCall) (*fantasy.AgentResult, error) {
	return nil, nil
}

func (a *fakeSessionAgent) ReserveExclusive(ctx context.Context, sessionID string) (context.Context, uint64, context.CancelFunc, bool) {
	return ctx, 0, func() {}, false
}

func (a *fakeSessionAgent) ReleaseExclusive(sessionID string, epoch uint64, cancel context.CancelFunc) {
}

func (a *fakeSessionAgent) RunWithReservedOwnership(ctx context.Context, call agentcall.SessionAgentCall, epoch uint64, cancel context.CancelFunc, onHandoff func()) (*fantasy.AgentResult, error) {
	return nil, nil
}
func (a *fakeSessionAgent) SetModels(smart agentcall.Model, fast agentcall.Model)           {}
func (a *fakeSessionAgent) SetTools(toolsSet []fantasy.AgentTool)                           { a.toolsSet = toolsSet }
func (a *fakeSessionAgent) SetTimeoutOptions(extendsOnProgress bool, hardCap time.Duration) {}
func (a *fakeSessionAgent) Model() agentcall.Model                                          { return agentcall.Model{} }

// fakeComponentHost implements the full toolset.Host over inert fakes.
type fakeComponentHost struct {
	fakeHost // CallPolicyPort: WorkerSubAgentActiveForCall override
	gate     agentcall.ReadyGate

	specs        []SessionAgentSpec
	agents       []*fakeSessionAgent
	perms        permission.Service
	scopeMu      sync.Mutex
	scope        *agentcall.BuildResourceScope
	scopeSets    int
	batchBound   bool
	batchFinish  int
	sharedScope  *agentcall.BuildResourceScope
	sharedScopeN int
}

func testConfigStore() *config.ConfigStore {
	return config.NewTestStore(&config.Config{
		// Attribution must be set: the bash/fetch tool descriptions
		// dereference it at construction time.
		Options:   &config.Options{Attribution: &config.Attribution{TrailerStyle: "co-authored-by"}},
		Providers: csync.NewMap[string, config.ProviderConfig](),
	})
}

func (h *fakeComponentHost) ConfigStore() *config.ConfigStore {
	return testConfigStore()
}

func (h *fakeComponentHost) BuildAgentModels(context.Context, *config.Config, bool) (agentcall.Model, agentcall.Model, error) {
	smart := agentcall.Model{Model: fakeLanguageModel{provider: "p", name: "m"}}
	return smart, smart, nil
}
func (h *fakeComponentHost) HasCallCredentials(context.Context) bool { return false }
func (h *fakeComponentHost) CredentialProviderConfig(context.Context, string) (config.ProviderConfig, bool) {
	return config.ProviderConfig{}, false
}

func (h *fakeComponentHost) Permissions() permission.Service {
	if h.perms == nil {
		h.perms = permission.NewPermissionService(context.Background(), "", false, nil, nil)
	}
	return h.perms
}
func (h *fakeComponentHost) Sessions() coresession.Service                  { return nil }
func (h *fakeComponentHost) Messages() message.Service                      { return nil }
func (h *fakeComponentHost) Notify() pubsub.Publisher[notify.Notification]  { return nil }
func (h *fakeComponentHost) ReadyGate(context.Context) *agentcall.ReadyGate { return &h.gate }
func (h *fakeComponentHost) DefaultCheckpointInterval() time.Duration       { return 2 * time.Second }

func (h *fakeComponentHost) BuildSessionAgent(spec SessionAgentSpec) agentcall.SessionAgent {
	h.specs = append(h.specs, spec)
	agent := &fakeSessionAgent{}
	h.agents = append(h.agents, agent)
	return agent
}

func (h *fakeComponentHost) AgentTool(context.Context) (fantasy.AgentTool, error) {
	return modelcontrol.NewPlaceholder("agent"), nil
}

func (h *fakeComponentHost) AgenticFetchTool(context.Context, *http.Client) (fantasy.AgentTool, error) {
	return modelcontrol.NewPlaceholder("agentic_fetch"), nil
}

func (h *fakeComponentHost) MCP() MCPBundle {
	return MCPBundle{OutputAccess: &tools.MCPOutputAccess{Allowed: map[string]bool{}}}
}
func (h *fakeComponentHost) History() history.Service                                 { return nil }
func (h *fakeComponentHost) Filetracker() filetracker.Service                         { return nil }
func (h *fakeComponentHost) Skills() SkillSources                                     { return SkillSources{} }
func (h *fakeComponentHost) Background() *shellbg.BackgroundShellManager              { return nil }
func (h *fakeComponentHost) NotifyBackgroundJobDone(string, *shellbg.BackgroundShell) {}
func (h *fakeComponentHost) AgentControl() tools.AgentControl                         { return nil }
func (h *fakeComponentHost) WakeControl() tools.WakeControl                           { return nil }
func (h *fakeComponentHost) AwaitControl() tools.AwaitControl                         { return nil }
func (h *fakeComponentHost) FinishBatchBoundAssembly(ctx context.Context, filteredTools []fantasy.AgentTool, hookRunner *hooks.Runner, isSubAgent bool, allowed []string, cfg *config.Config) (toolwrap.PolicyToolBuild, error) {
	h.batchFinish++
	return toolwrap.NewPolicyToolBuild(filteredTools), nil
}
func (h *fakeComponentHost) SharedBuildScopeMu() *sync.Mutex                 { return &h.scopeMu }
func (h *fakeComponentHost) SharedBuildScope() *agentcall.BuildResourceScope { return h.sharedScope }

func (h *fakeComponentHost) SetSharedBuildScope(s *agentcall.BuildResourceScope) {
	h.sharedScope = s
	h.sharedScopeN++
}
func (h *fakeComponentHost) BatchBound() bool            { return h.batchBound }
func (h *fakeComponentHost) BatchControlsBound() bool    { return false }
func (h *fakeComponentHost) BatchWorkTarget(string) bool { return false }

// TestBuildAgentSpecMappingAndGates: BuildAgent must resolve the timeouts,
// checkpoint default, YOLO/sub-agent flags and models into the spec handed
// to the root BuildSessionAgent adapter, register both build gates on the
// coordinator's fallback gate, and return the constructed agent.
func TestBuildAgentSpecMappingAndGates(t *testing.T) {
	h := &fakeComponentHost{}
	p := NewComponent(h)
	agent, err := p.BuildAgent(context.Background(), testPrompt(), config.Agent{}, false)
	if err != nil {
		t.Fatalf("BuildAgent: %v", err)
	}
	if agent == nil {
		t.Fatal("BuildAgent returned nil agent")
	}
	if len(h.specs) != 1 || len(h.agents) != 1 {
		t.Fatalf("BuildSessionAgent calls = %d, want 1", len(h.specs))
	}
	spec := h.specs[0]
	if spec.IsSubAgent {
		t.Fatal("spec.IsSubAgent = true, want false")
	}
	if spec.IsYolo {
		t.Fatal("nil permissions must be fail-closed, spec.IsYolo = true")
	}
	if spec.SmartModel.Model == nil || spec.FastModel.Model == nil {
		t.Fatal("spec models not populated")
	}
	if spec.CheckpointInterval != 2*time.Second {
		t.Fatalf("spec.CheckpointInterval = %v, want the 2s default", spec.CheckpointInterval)
	}
	// Wait for both registered gates to settle; the gate must be the host's
	// fallback (the context carries no gate of its own).
	deadline := time.Now().Add(5 * time.Second)
	for h.gate.PendingCount() > 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if h.gate.PendingCount() != 0 {
		t.Fatalf("build gates never settled: %d pending", h.gate.PendingCount())
	}
	if h.agents[0].toolsSet == nil {
		t.Fatal("SetTools never called on the built agent")
	}
}

// TestBuildAgentCheckpointOverride: an explicit CheckpointIntervalSeconds
// must flow into the spec instead of the default.
func TestBuildAgentCheckpointOverride(t *testing.T) {
	store := config.NewTestStore(&config.Config{
		Options:   &config.Options{CheckpointIntervalSeconds: 9, Attribution: &config.Attribution{TrailerStyle: "co-authored-by"}},
		Providers: csync.NewMap[string, config.ProviderConfig](),
	})
	h2 := &storeConfigHost{fakeComponentHost: fakeComponentHost{}, store: store}
	p := NewComponent(h2)
	_, err := p.BuildAgent(context.Background(), testPrompt(), config.Agent{}, true)
	if err != nil {
		t.Fatalf("BuildAgent: %v", err)
	}
	if len(h2.specs) != 1 {
		t.Fatalf("BuildSessionAgent calls = %d, want 1", len(h2.specs))
	}
	if got := h2.specs[0].CheckpointInterval; got != 9*time.Second {
		t.Fatalf("spec.CheckpointInterval = %v, want 9s", got)
	}
	if !h2.specs[0].IsSubAgent {
		t.Fatal("spec.IsSubAgent = false, want true")
	}
}

// storeConfigHost overrides ConfigStore to hand the component a pinned
// store with the options under test.
type storeConfigHost struct {
	fakeComponentHost
	store *config.ConfigStore
}

func (h *storeConfigHost) ConfigStore() *config.ConfigStore { return h.store }

// TestSharedBuildScopeFor: the lazily created coordinator scope is created
// once through SetSharedBuildScope and then returned unchanged.
func TestSharedBuildScopeFor(t *testing.T) {
	h := &fakeComponentHost{}
	p := NewComponent(h)
	first := p.SharedBuildScopeFor()
	if first == nil {
		t.Fatal("SharedBuildScopeFor returned nil")
	}
	if h.sharedScopeN != 1 {
		t.Fatalf("SetSharedBuildScope calls = %d, want 1", h.sharedScopeN)
	}
	if again := p.SharedBuildScopeFor(); again != first {
		t.Fatal("SharedBuildScopeFor must return the same scope once created")
	}
	if h.sharedScopeN != 1 {
		t.Fatalf("SetSharedBuildScope calls after reuse = %d, want 1", h.sharedScopeN)
	}
}

// TestFinishToolAssemblyNonBatchTail: without a batch binding the assembly
// tail applies the policy layers and returns a non-nil build.
func TestFinishToolAssemblyNonBatchTail(t *testing.T) {
	h := &fakeComponentHost{}
	p := NewComponent(h)
	built, err := p.FinishToolAssembly(context.Background(), nil, nil, false, nil)
	if err != nil {
		t.Fatalf("FinishToolAssembly: %v", err)
	}
	if built.Tools == nil {
		t.Fatal("FinishToolAssembly returned nil tools for the non-batch tail")
	}
	if h.batchFinish != 0 {
		t.Fatal("FinishBatchBoundAssembly must not be called without a binding")
	}
}

// TestFinishToolAssemblyDelegatesBatchBound: with a binding the whole
// assembly dispatches to the root adapter.
func TestFinishToolAssemblyDelegatesBatchBound(t *testing.T) {
	h := &fakeComponentHost{batchBound: true}
	p := NewComponent(h)
	built, err := p.FinishToolAssembly(context.Background(), nil, nil, false, nil)
	if err != nil {
		t.Fatalf("FinishToolAssembly: %v", err)
	}
	if h.batchFinish != 1 {
		t.Fatalf("FinishBatchBoundAssembly calls = %d, want 1", h.batchFinish)
	}
	if built.Tools == nil {
		t.Fatal("adapter result lost")
	}
}

// TestBuildPolicyToolsAskQuestionOnly: an AllowedTools list with only
// ask_question must produce exactly that tool after the full construct /
// filter pipeline, with the depth budget intact (no depth-0 strip).
func TestBuildPolicyToolsAskQuestionOnly(t *testing.T) {
	h := &fakeComponentHost{}
	p := NewComponent(h)
	agent := config.Agent{AllowedTools: []string{tools.AskQuestionToolName}}
	built, err := p.BuildPolicyTools(context.Background(), pinnedCfg(h.ConfigStore()), agent, false)
	if err != nil {
		t.Fatalf("BuildPolicyTools: %v", err)
	}
	if len(built.Tools) != 1 || built.Tools[0].Info().Name != tools.AskQuestionToolName {
		t.Fatalf("BuildPolicyTools tools = %v, want only %s", toolNames(built.Tools), tools.AskQuestionToolName)
	}
}

// TestBuildToolsAgentConfigForCallDelegatesToFilter: the component method
// must reach the package filter with the component's host (worker layering
// visible through the fake's WorkerSubAgentActiveForCall).
func TestBuildToolsAgentConfigForCallDelegatesToFilter(t *testing.T) {
	h := &fakeComponentHost{}
	h.workerSubAgentActive = true
	p := NewComponent(h)
	got := p.BuildToolsAgentConfig(nil, config.Agent{AllowedTools: []string{"read"}}, true)
	want := append([]string{"read"}, batchinstWorkerNames()...)
	if !slicesEqual(got.AllowedTools, want) {
		t.Fatalf("AllowedTools = %v, want %v", got.AllowedTools, want)
	}
}

// TestComponentRejectScopedCallOnCLIProvider: the restored 11th component
// method must behave like the package function it delegates to -- reject a
// folder-scoped call on a CLI provider, pass unscoped and non-CLI calls.
func TestComponentRejectScopedCallOnCLIProvider(t *testing.T) {
	p := NewComponent(&fakeComponentHost{})
	scope := mustScope(t, permission.FileOpRead)
	ctx := agentcall.WithCallOptions(context.Background(), &agentcall.CallOptions{FolderScope: scope})
	cli := config.ProviderConfig{Type: cliprovider.ProviderType, ID: "cli-1"}
	if err := p.RejectScopedCallOnCLIProvider(ctx, "reviewer", cli); err == nil {
		t.Fatal("component: scoped CLI-provider call must be rejected")
	}
	if err := p.RejectScopedCallOnCLIProvider(ctx, "reviewer", config.ProviderConfig{Type: "api", ID: "api-1"}); err != nil {
		t.Fatalf("component: non-CLI provider must pass: %v", err)
	}
	if err := p.RejectScopedCallOnCLIProvider(context.Background(), "reviewer", cli); err != nil {
		t.Fatalf("component: unscoped call must pass: %v", err)
	}
}

// testPrompt is a minimal rendered prompt; Prompt's zero value has no
// template and would panic inside Build.
func testPrompt() *prompt.Prompt {
	p, err := prompt.NewPrompt("test", "hello {{.Provider}}")
	if err != nil {
		panic(err)
	}
	return p
}

func pinnedCfg(store *config.ConfigStore) *config.Config {
	cfg, _ := store.Snapshot()
	return cfg
}

func batchinstWorkerNames() []string {
	return append(append([]string{}, modelkitWorkerNames()...), "batch_status", "batch_output", "batch_stop")
}

func modelkitWorkerNames() []string { return WorkerToolNames() }

func slicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func toolNames(ts []fantasy.AgentTool) []string {
	out := make([]string, 0, len(ts))
	for _, tool := range ts {
		out = append(out, tool.Info().Name)
	}
	return out
}

func TestResolveBackgroundJobLimitsPrecedence(t *testing.T) {
	sixty, zero := 60, 0
	idle300, idle0, idleNeg := 300, 0, -5
	sevenTwo := 7200
	cfg60 := &config.Config{Options: &config.Options{BackgroundJobDefaultTimeoutSeconds: &sixty}}
	cfgOff := &config.Config{Options: &config.Options{BackgroundJobDefaultTimeoutSeconds: &zero}}
	cfgWallIdle := &config.Config{Options: &config.Options{
		BackgroundJobDefaultTimeoutSeconds: &sevenTwo, BackgroundJobIdleTimeoutSeconds: &idle300,
	}}
	cfgIdleZero := &config.Config{Options: &config.Options{BackgroundJobIdleTimeoutSeconds: &idle0}}
	cfgIdleNeg := &config.Config{Options: &config.Options{BackgroundJobIdleTimeoutSeconds: &idleNeg}}
	cfgWallOutIdle0 := &config.Config{Options: &config.Options{
		BackgroundJobDefaultTimeoutSeconds: &sevenTwo, BackgroundJobIdleTimeoutSeconds: &idle0,
	}}
	cfgWallOutIdle300 := &config.Config{Options: &config.Options{
		BackgroundJobDefaultTimeoutSeconds: &sevenTwo, BackgroundJobIdleTimeoutSeconds: &idle300,
	}}

	wall, idle := resolveBackgroundJobLimits(context.Background(), nil)
	require.Equal(t, shellbg.DefaultJobWallTimeout, wall)
	require.Equal(t, shellbg.DefaultJobIdleQuietPeriod, idle)

	wall, idle = resolveBackgroundJobLimits(context.Background(), cfg60)
	require.Equal(t, 60*time.Second, wall)
	require.Equal(t, shellbg.DefaultJobIdleQuietPeriod, idle, "wall override keeps the idle default")

	wall, idle = resolveBackgroundJobLimits(context.Background(), cfgOff)
	require.Zero(t, wall)
	require.Zero(t, idle, "config wall off disables both limits")

	ctx7 := agentcall.WithCallOptions(context.Background(), &agentcall.CallOptions{BackgroundJobDefaultTimeout: 7 * time.Second})
	wall, idle = resolveBackgroundJobLimits(ctx7, cfgOff)
	require.Equal(t, 7*time.Second, wall)
	require.Equal(t, shellbg.DefaultJobIdleQuietPeriod, idle, "positive CallOptions over wall-off keeps idle default")

	ctxOff := agentcall.WithCallOptions(context.Background(), &agentcall.CallOptions{BackgroundJobDefaultTimeout: -1})
	wall, idle = resolveBackgroundJobLimits(ctxOff, cfg60)
	require.Zero(t, wall)
	require.Zero(t, idle, "explicit off wins over config")

	wall, idle = resolveBackgroundJobLimits(ctx7, nil)
	require.Equal(t, 7*time.Second, wall)
	require.Equal(t, shellbg.DefaultJobIdleQuietPeriod, idle)

	wall, idle = resolveBackgroundJobLimits(context.Background(), cfgWallIdle)
	require.Equal(t, 2*time.Hour, wall)
	require.Equal(t, 300*time.Second, idle)

	for _, cfg := range []*config.Config{cfgIdleZero, cfgIdleNeg} {
		wall, idle = resolveBackgroundJobLimits(context.Background(), cfg)
		require.Equal(t, shellbg.DefaultJobWallTimeout, wall)
		require.Zero(t, idle, "config idle <= 0 turns the idle guard off")
	}

	wall, idle = resolveBackgroundJobLimits(ctx7, cfgWallOutIdle0)
	require.Equal(t, 7*time.Second, wall)
	require.Zero(t, idle, "positive CallOptions keeps config idle off")

	wall, idle = resolveBackgroundJobLimits(ctx7, cfgWallOutIdle300)
	require.Equal(t, 7*time.Second, wall)
	require.Equal(t, 300*time.Second, idle, "positive CallOptions keeps configured idle")
}

type limitsProbeTool struct {
	got tools.BackgroundJobLimits
	ok  bool
}

func (f *limitsProbeTool) Info() fantasy.ToolInfo { return fantasy.ToolInfo{Name: "limits_probe"} }

func (f *limitsProbeTool) Run(ctx context.Context, _ fantasy.ToolCall) (fantasy.ToolResponse, error) {
	f.got, f.ok = tools.BackgroundJobLimitsFrom(ctx)
	return fantasy.NewTextResponse("ok"), nil
}

func (f *limitsProbeTool) ProviderOptions() fantasy.ProviderOptions   { return nil }
func (f *limitsProbeTool) SetProviderOptions(fantasy.ProviderOptions) {}

func TestBackgroundJobLimitsToolInjectsContext(t *testing.T) {
	probe := &limitsProbeTool{}
	wrapped := backgroundJobLimitsTool{
		AgentTool: probe,
		wall:      9 * time.Second,
		idle:      3 * time.Second,
	}

	_, err := wrapped.Run(context.Background(), fantasy.ToolCall{Name: "limits_probe"})
	require.NoError(t, err)
	require.True(t, probe.ok)
	require.Equal(t, tools.BackgroundJobLimits{WallTimeout: 9 * time.Second, IdleQuiet: 3 * time.Second}, probe.got)

	preset := tools.WithBackgroundJobLimits(context.Background(), 4*time.Second, time.Second)
	_, err = wrapped.Run(preset, fantasy.ToolCall{Name: "limits_probe"})
	require.NoError(t, err)
	require.True(t, probe.ok)
	require.Equal(t, tools.BackgroundJobLimits{WallTimeout: 4 * time.Second, IdleQuiet: time.Second}, probe.got)

	ctx5 := agentcall.WithCallOptions(context.Background(), &agentcall.CallOptions{BackgroundJobDefaultTimeout: 5 * time.Second})
	_, err = wrapped.Run(ctx5, fantasy.ToolCall{Name: "limits_probe"})
	require.NoError(t, err)
	require.True(t, probe.ok)
	require.Equal(t, tools.BackgroundJobLimits{WallTimeout: 5 * time.Second, IdleQuiet: shellbg.DefaultJobIdleQuietPeriod}, probe.got)
}
