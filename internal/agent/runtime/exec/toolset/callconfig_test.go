package toolset

// Focused tests for the moved per-call toolset filters (task #114 lane
// comptools). Each test doubles as a production revert-check: the ledger
// maps every guarded behavior below to the root test that covers the same
// path (internal/agent/coordinator_tools_reviewer_test.go,
// r14_no_real_workspace_floor_test.go, coordinator_folder_scope_cli_test.go,
// delegation_depth_tools_test.go, r6_3_tool_shaping_failclosed_test.go).

import (
	"context"
	"slices"
	"testing"

	"github.com/PHPCraftdream/rush/internal/agent/provider/cliprovider"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchadapter/delegation"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchmeta"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/stretchr/testify/require"
)

// fakeHost satisfies CallPolicyPort for the filter functions: only the
// per-call worker-active predicate matters to them, so the remaining port
// members are carried by the embedded interface and never dereferenced.
type fakeHost struct {
	CallPolicyPort
	workerSubAgentActive bool
}

func (h *fakeHost) WorkerSubAgentActiveForCall(context.Context, *config.Config) bool {
	return h.workerSubAgentActive
}

func newFakeHost() *fakeHost { return &fakeHost{} }

func mustScope(t *testing.T, ops ...permission.FileOp) *permission.FolderScope {
	t.Helper()
	scope, err := permission.BuildFolderScope(permission.FolderScopeSpec{
		WorkingDir: "/w",
		// KeepCommandTools=true: the assertions below expect bash (a
		// command tool per batchinst.FolderScopeCommandToolSet) to REMAIN
		// in the scoped toolset, which requires the spec opt-in.
		KeepCommandTools: true,
		Entries:          []permission.FolderScopeEntry{{Dir: "/w", Ops: ops}},
	})
	if err != nil {
		t.Fatalf("BuildFolderScope: %v", err)
	}
	return &scope
}

func callCtx(opts *agentcall.CallOptions) context.Context {
	return agentcall.WithCallOptions(context.Background(), opts)
}

// readOnlyCheck fails if any package-level data table was mutated by a
// filter call: the tables are deliberately immutable inputs (the root
// reads them only through fresh-copy accessors).
func readOnlyCheck(t *testing.T) {
	t.Helper()
	if !slices.Equal(workerToolNames, modelkit.WorkerToolNames()) ||
		!slices.Equal(orchestratorStrippedToolNames, []string{"edit", "multiedit", "write", tools.DeleteFilesToolName}) ||
		!slices.Equal(reviewerReadOnlyToolNames, []string{
			tools.ViewToolName, tools.GrepToolName, tools.GlobToolName, tools.LSToolName,
			tools.GitReadToolName, tools.ReadDelegationTranscriptToolName,
			tools.FSReadToolName, tools.FSListToolName, tools.FSFindToolName, tools.FSGrepToolName,
		}) {
		t.Fatal("package-level slice table mutated by a filter call")
	}
	if len(folderScopeOpForTool) == 0 || len(folderScopeLegacyFileTools) == 0 ||
		len(folderScopeEscapeHatchTools) == 0 || len(noRealWorkspaceForbiddenTools) == 0 ||
		len(noRealWorkspaceScopedFSTools) == 0 {
		t.Fatal("package-level map table emptied by a filter call")
	}
}

// Revert-check for the exported BuildToolsAgentConfig convenience API
// (the legacy context.Background spelling of BuildToolsAgentConfigForCall):
// with no CallOptions on the context and a non-worker host, the config must
// pass through unchanged -- no depth stripping (background context has the
// DefaultAgentDepth budget), no worker layering, no orchestrator strip.
func TestBuildToolsAgentConfigUnchangedForNonWorker(t *testing.T) {
	h := newFakeHost()
	agent := config.Agent{
		AllowedTools: []string{"bash", "read", "grep"},
		// Nonempty AllowedMCP: the unchanged assertion must detect a swap to
		// nil or a non-nil empty map, not just a length change.
		AllowedMCP: map[string][]string{"fs": {"deep"}},
	}
	got := BuildToolsAgentConfig(h, nil, agent, false)
	if !slices.Equal(got.AllowedTools, agent.AllowedTools) {
		t.Fatalf("BuildToolsAgentConfig AllowedTools = %v, want unchanged %v", got.AllowedTools, agent.AllowedTools)
	}
	if len(got.AllowedMCP) != 1 {
		t.Fatalf("BuildToolsAgentConfig AllowedMCP = %v, want exactly one server key", got.AllowedMCP)
	}
	for server, wantTools := range map[string][]string{"fs": {"deep"}} {
		gotTools, ok := got.AllowedMCP[server]
		if !ok {
			t.Fatalf("BuildToolsAgentConfig AllowedMCP missing server %q: %v", server, got.AllowedMCP)
		}
		if !slices.Equal(gotTools, wantTools) {
			t.Fatalf("BuildToolsAgentConfig AllowedMCP[%q] = %v, want %v", server, gotTools, wantTools)
		}
	}
	readOnlyCheck(t)
}

// Revert-check: reviewer narrowing + MCP wholesale drop; ungated when the
// context lacks CallOptions, role is not reviewer, or it is a sub-agent.
func TestApplyCallReviewerReadOnly(t *testing.T) {
	h := newFakeHost()
	agent := config.Agent{
		AllowedTools: []string{tools.ViewToolName, "bash", tools.FSWriteToolName},
		AllowedMCP:   map[string][]string{"fs": {"deep"}},
	}

	scoped := ApplyCallReviewerReadOnly(h, callCtx(&agentcall.CallOptions{ModelRole: config.SelectedModelTypeReviewer}), agent, false)
	if !slices.Equal(scoped.AllowedTools, []string{tools.ViewToolName}) {
		t.Fatalf("reviewer AllowedTools = %v, want [%s]", scoped.AllowedTools, tools.ViewToolName)
	}
	if len(scoped.AllowedMCP) != 0 {
		t.Fatalf("reviewer AllowedMCP not dropped: %v", scoped.AllowedMCP)
	}

	for _, tc := range []struct {
		name  string
		ctx   context.Context
		isSub bool
	}{
		{"no call options", context.Background(), false},
		{"non-reviewer role", callCtx(&agentcall.CallOptions{ModelRole: config.SelectedModelTypeSmart}), false},
		{"sub-agent", callCtx(&agentcall.CallOptions{ModelRole: config.SelectedModelTypeReviewer}), true},
	} {
		got := ApplyCallReviewerReadOnly(h, tc.ctx, agent, tc.isSub)
		if !slices.Equal(got.AllowedTools, agent.AllowedTools) {
			t.Fatalf("%s: AllowedTools = %v, want unchanged %v", tc.name, got.AllowedTools, agent.AllowedTools)
		}
	}
	readOnlyCheck(t)
}

// Revert-check: no-scope path drops fs_* only (would deny every path);
// note the fs_* tools live in folderScopeOpForTool, plus fs_write.
func TestWithoutFolderScopeTools(t *testing.T) {
	h := newFakeHost()
	agent := config.Agent{
		AllowedTools: []string{"bash", tools.FSListToolName, tools.FSWriteToolName, "grep"},
		AllowedMCP:   map[string][]string{"fs": {"deep"}},
	}
	got := WithoutFolderScopeTools(h, agent)
	if !slices.Equal(got.AllowedTools, []string{"bash", "grep"}) {
		t.Fatalf("AllowedTools = %v, want [bash grep]", got.AllowedTools)
	}
	if got.AllowedMCP == nil {
		t.Fatal("no-scope path must keep AllowedMCP")
	}
	readOnlyCheck(t)
}

// Revert-check: with a scope the list is rebuilt from the scope's grants
// (legacy/escape-hatch tools stripped, fs_write re-added on
// create/overwrite grants) and AllowedMCP becomes the no-MCP spelling.
func TestApplyCallFolderScope(t *testing.T) {
	h := newFakeHost()
	scope := mustScope(t, permission.FileOpList, permission.FileOpRead, permission.FileOpCreate)
	agent := config.Agent{
		AllowedTools: []string{
			"bash", tools.ViewToolName, tools.DownloadToolName, // legacy + escape hatch: stripped
			tools.FSListToolName, tools.FSReadToolName, // re-decided by grants
			tools.FSWriteToolName, // re-added (create granted)
			"todos",
		},
		AllowedMCP: map[string][]string{"fs": {"deep"}},
	}
	got := ApplyCallFolderScope(h, callCtx(&agentcall.CallOptions{FolderScope: scope}), agent)

	want := []string{"bash", "todos", tools.FSListToolName, tools.FSReadToolName, tools.FSWriteToolName}
	// Same ordering as the actual list: ApplyCallFolderScope rebuilds the
	// list from a map iteration, so the expectation is compared sorted.
	slices.Sort(want)
	slices.Sort(got.AllowedTools)
	if !slices.Equal(got.AllowedTools, want) {
		t.Fatalf("scoped AllowedTools = %v, want %v", got.AllowedTools, want)
	}
	if got.AllowedMCP == nil || len(got.AllowedMCP) != 0 {
		t.Fatalf("scoped AllowedMCP = %v, want empty map", got.AllowedMCP)
	}
	readOnlyCheck(t)
}

// Revert-check: depth-0 calls lose the agent/agentic_fetch tools.
func TestBuildToolsAgentConfigForCallDepthZeroStrips(t *testing.T) {
	h := newFakeHost()
	ctx, err := delegation.WithAgentDepth(context.Background(), 0)
	if err != nil {
		t.Fatalf("WithAgentDepth: %v", err)
	}
	agent := config.Agent{AllowedTools: []string{"bash", modelkit.AgentToolName, tools.AgenticFetchToolName}}
	got := BuildToolsAgentConfigForCall(h, ctx, nil, agent, false)
	want := []string{"bash"}
	if !slices.Equal(got.AllowedTools, want) {
		t.Fatalf("depth-0 AllowedTools = %v, want %v", got.AllowedTools, want)
	}
	readOnlyCheck(t)
}

// Revert-check: worker layering ADDS the worker tools for sub-agents
// (batchinst.WorkerToolNames appends batch_status/batch_output/batch_stop);
// the top-level coder path strips the orchestrator's direct edit tools.
func TestBuildToolsAgentConfigForCallWorkerLayeringAndOrchestratorStrip(t *testing.T) {
	h := newFakeHost()
	h.workerSubAgentActive = true
	ctx := callCtx(&agentcall.CallOptions{ModelRole: config.SelectedModelTypeWorker})

	sub := BuildToolsAgentConfigForCall(h, ctx, nil, config.Agent{AllowedTools: []string{"read"}}, true)
	wantSub := append(slices.Clone(modelkit.WorkerToolNames()), "batch_status", "batch_output", "batch_stop")
	wantSub = append([]string{"read"}, wantSub...)
	if !slices.Equal(sub.AllowedTools, wantSub) {
		t.Fatalf("sub-agent AllowedTools = %v, want layered %v", sub.AllowedTools, wantSub)
	}
	if !slices.Contains(sub.AllowedTools, "batch_status") ||
		!slices.Contains(sub.AllowedTools, "batch_output") ||
		!slices.Contains(sub.AllowedTools, "batch_stop") {
		t.Fatalf("sub-agent layering missing batch controls: %v", sub.AllowedTools)
	}

	top := BuildToolsAgentConfigForCall(h, ctx, nil, config.Agent{AllowedTools: []string{"read", "write", "edit"}}, false)
	if !slices.Equal(top.AllowedTools, []string{"read"}) {
		t.Fatalf("top-level AllowedTools = %v, want orchestrator edits stripped", top.AllowedTools)
	}
	readOnlyCheck(t)
}

// Revert-check (mirrors batchinst.WorkerToolNames exactly): the layering
// helper never duplicates and always appends the three batch controls.
func TestWorkerToolNamesAppendBatchControls(t *testing.T) {
	got := batchinst.WorkerToolNames(modelkit.WorkerToolNames())
	for _, name := range []string{"batch_status", "batch_output", "batch_stop"} {
		if !slices.Contains(got, name) {
			t.Fatalf("WorkerToolNames missing %s: %v", name, got)
		}
	}
}

// Revert-check: DisableSubAgents strips agent/agentic_fetch unless the
// smart-role worker-model bypass keeps the agent tool.
func TestApplyCallDisableSubAgents(t *testing.T) {
	h := newFakeHost()
	cfg := &config.Config{Models: map[config.SelectedModelType]config.SelectedModel{
		config.SelectedModelTypeWorker: {Model: "worker-x"},
	}}
	ctx := callCtx(&agentcall.CallOptions{DisableSubAgents: true, ModelRole: config.SelectedModelTypeFast})
	agent := config.Agent{AllowedTools: []string{"bash", modelkit.AgentToolName, tools.AgenticFetchToolName}}

	got := ApplyCallDisableSubAgents(h, ctx, cfg, agent, false)
	if !slices.Equal(got.AllowedTools, []string{"bash"}) {
		t.Fatalf("fast-role AllowedTools = %v, want [bash]", got.AllowedTools)
	}

	ctx = callCtx(&agentcall.CallOptions{DisableSubAgents: true, ModelRole: config.SelectedModelTypeSmart})
	got = ApplyCallDisableSubAgents(h, ctx, cfg, agent, false)
	if !slices.Equal(got.AllowedTools, []string{"bash", modelkit.AgentToolName}) {
		t.Fatalf("smart-bypass AllowedTools = %v, want agent kept", got.AllowedTools)
	}

	got = ApplyCallDisableSubAgents(h, context.Background(), cfg, agent, false)
	if !slices.Equal(got.AllowedTools, agent.AllowedTools) {
		t.Fatalf("no-options AllowedTools = %v, want unchanged", got.AllowedTools)
	}

	// A sub-agent keeps its toolset: the strip applies to the top-level call only.
	ctx = callCtx(&agentcall.CallOptions{DisableSubAgents: true, ModelRole: config.SelectedModelTypeFast})
	got = ApplyCallDisableSubAgents(h, ctx, cfg, agent, true)
	if !slices.Equal(got.AllowedTools, agent.AllowedTools) {
		t.Fatalf("sub-agent AllowedTools = %v, want unchanged", got.AllowedTools)
	}

	// The smart-role bypass needs a worker model: a worker entry with no model id keeps nothing.
	noModel := &config.Config{Models: map[config.SelectedModelType]config.SelectedModel{
		config.SelectedModelTypeWorker: {},
	}}
	ctx = callCtx(&agentcall.CallOptions{DisableSubAgents: true, ModelRole: config.SelectedModelTypeSmart})
	got = ApplyCallDisableSubAgents(h, ctx, noModel, agent, false)
	if !slices.Equal(got.AllowedTools, []string{"bash"}) {
		t.Fatalf("smart role with an empty worker model AllowedTools = %v, want [bash]", got.AllowedTools)
	}
	readOnlyCheck(t)
}

// Revert-check: the no-real-workspace floor strips forbidden tools and
// scoped fs tools unless a custom disk provider is in play.
func TestApplyNoRealWorkspaceToolFloor(t *testing.T) {
	h := newFakeHost()
	cfg := &config.Config{Options: &config.Options{NoRealWorkspace: true}}
	agent := config.Agent{AllowedTools: []string{"todos", "bash", tools.FSListToolName}}

	got := ApplyNoRealWorkspaceToolFloor(h, cfg, agent, tools.OSDisk())
	if !slices.Equal(got.AllowedTools, []string{"todos"}) {
		t.Fatalf("floor AllowedTools = %v, want [todos]", got.AllowedTools)
	}
	if unchanged := ApplyNoRealWorkspaceToolFloor(h, nil, agent, tools.OSDisk()); !slices.Equal(unchanged.AllowedTools, agent.AllowedTools) {
		t.Fatalf("nil-config AllowedTools = %v, want unchanged", unchanged.AllowedTools)
	}
	readOnlyCheck(t)
}

// Revert-check: delete_files is classified as file mutation everywhere
// write/edit are, but is NOT in the reviewer read-only allowlist.
func TestDeleteFilesToolClassification(t *testing.T) {
	h := newFakeHost()

	// (a) Reviewer narrowing removes delete_files (allowlist; it must never
	// be added to reviewerReadOnlyToolNames).
	agent := config.Agent{AllowedTools: []string{"bash", tools.DeleteFilesToolName, tools.ViewToolName}}
	got := ApplyCallReviewerReadOnly(h, callCtx(&agentcall.CallOptions{ModelRole: config.SelectedModelTypeReviewer}), agent, false)
	if !slices.Equal(got.AllowedTools, []string{tools.ViewToolName}) {
		t.Fatalf("reviewer AllowedTools = %v, want delete_files stripped", got.AllowedTools)
	}
	if slices.Contains(reviewerReadOnlyToolNames, tools.DeleteFilesToolName) {
		t.Fatal("delete_files must not be in reviewerReadOnlyToolNames")
	}

	// (b) Orchestrator strip: worker-active top-level coder loses it.
	h.workerSubAgentActive = true
	ctx := callCtx(&agentcall.CallOptions{ModelRole: config.SelectedModelTypeWorker})
	top := BuildToolsAgentConfigForCall(h, ctx, nil, config.Agent{AllowedTools: []string{"read", tools.DeleteFilesToolName}}, false)
	if !slices.Equal(top.AllowedTools, []string{"read"}) {
		t.Fatalf("top-level AllowedTools = %v, want delete_files stripped", top.AllowedTools)
	}

	// (c) Worker layering adds it to a sub-agent worker.
	sub := BuildToolsAgentConfigForCall(h, ctx, nil, config.Agent{AllowedTools: []string{"read"}}, true)
	if !slices.Contains(sub.AllowedTools, tools.DeleteFilesToolName) {
		t.Fatalf("sub-agent worker AllowedTools missing delete_files: %v", sub.AllowedTools)
	}

	// (d) No-real-workspace floor strips it.
	h.workerSubAgentActive = false
	floorCfg := &config.Config{Options: &config.Options{NoRealWorkspace: true}}
	floored := ApplyNoRealWorkspaceToolFloor(h, floorCfg, config.Agent{AllowedTools: []string{"todos", tools.DeleteFilesToolName}}, tools.OSDisk())
	if !slices.Equal(floored.AllowedTools, []string{"todos"}) {
		t.Fatalf("floor AllowedTools = %v, want delete_files stripped", floored.AllowedTools)
	}

	// Tables: it sits in the folder-scope legacy and no-real-workspace sets.
	if _, ok := folderScopeLegacyFileTools[tools.DeleteFilesToolName]; !ok {
		t.Fatal("delete_files missing from folderScopeLegacyFileTools")
	}
	if _, ok := noRealWorkspaceForbiddenTools[tools.DeleteFilesToolName]; !ok {
		t.Fatal("delete_files missing from noRealWorkspaceForbiddenTools")
	}
	readOnlyCheck(t)
}

// Revert-check: a folder-scoped call is rejected on a CLI provider with
// the explanatory error; other provider types and unscoped calls pass.
func TestRejectScopedCallOnCLIProvider(t *testing.T) {
	scope := mustScope(t, permission.FileOpRead)
	ctx := callCtx(&agentcall.CallOptions{FolderScope: scope})
	providerCfg := config.ProviderConfig{Type: cliprovider.ProviderType, ID: "cli-1"}
	if err := RejectScopedCallOnCLIProvider(ctx, "reviewer", providerCfg); err == nil {
		t.Fatal("scoped CLI-provider call must be rejected")
	}
	if err := RejectScopedCallOnCLIProvider(ctx, "reviewer", config.ProviderConfig{Type: "api", ID: "api-1"}); err != nil {
		t.Fatalf("non-CLI provider must pass: %v", err)
	}
	if err := RejectScopedCallOnCLIProvider(context.Background(), "reviewer", providerCfg); err != nil {
		t.Fatalf("unscoped call must pass: %v", err)
	}
}

// Direct fresh-copy proofs for every exported table accessor: mutating the
// returned slice/map must never affect the package-level table.

func TestWorkerToolNamesFreshCopy(t *testing.T) {
	want := slices.Clone(workerToolNames)
	got := WorkerToolNames()
	if !slices.Equal(got, want) {
		t.Fatalf("WorkerToolNames = %v, want %v", got, want)
	}
	for i := range got {
		got[i] = "MUTATED"
	}
	if !slices.Equal(workerToolNames, want) {
		t.Fatal("WorkerToolNames leaked the underlying slice")
	}
	readOnlyCheck(t)
}

// Revert-check: mutating a modelkit.WorkerToolNames() result must not
// corrupt either toolset.WorkerToolNames() or the toolset's own retained
// copy (which gates the tools admitted to a worker sub-agent).
func TestWorkerToolNamesIndependentOfModelkitMutation(t *testing.T) {
	want := slices.Clone(workerToolNames)

	mutated := modelkit.WorkerToolNames()
	if len(mutated) == 0 {
		t.Fatal("modelkit.WorkerToolNames returned an empty slice")
	}
	mutated[0] = "MUTATED"

	if slices.Contains(WorkerToolNames(), "MUTATED") {
		t.Fatal("toolset.WorkerToolNames shares backing storage with modelkit.WorkerToolNames")
	}
	if slices.Contains(workerToolNames, "MUTATED") {
		t.Fatal("toolset workerToolNames shares backing storage with modelkit.WorkerToolNames")
	}
	if !slices.Equal(workerToolNames, want) {
		t.Fatal("toolset workerToolNames changed by modelkit mutation")
	}
	readOnlyCheck(t)
}

func TestOrchestratorStrippedToolNamesFreshCopy(t *testing.T) {
	want := slices.Clone(orchestratorStrippedToolNames)
	got := OrchestratorStrippedToolNames()
	if !slices.Equal(got, want) {
		t.Fatalf("OrchestratorStrippedToolNames = %v, want %v", got, want)
	}
	for i := range got {
		got[i] = "MUTATED"
	}
	if !slices.Equal(orchestratorStrippedToolNames, want) {
		t.Fatal("OrchestratorStrippedToolNames leaked the underlying slice")
	}
	readOnlyCheck(t)
}

func TestReviewerReadOnlyToolNamesFreshCopy(t *testing.T) {
	want := slices.Clone(reviewerReadOnlyToolNames)
	got := ReviewerReadOnlyToolNames()
	if !slices.Equal(got, want) {
		t.Fatalf("ReviewerReadOnlyToolNames = %v, want %v", got, want)
	}
	for i := range got {
		got[i] = "MUTATED"
	}
	if !slices.Equal(reviewerReadOnlyToolNames, want) {
		t.Fatal("ReviewerReadOnlyToolNames leaked the underlying slice")
	}
	readOnlyCheck(t)
}

func TestFolderScopeOpForToolFreshCopy(t *testing.T) {
	want := make(map[string]permission.FileOp, len(folderScopeOpForTool))
	for k, v := range folderScopeOpForTool {
		want[k] = v
	}
	got := FolderScopeOpForTool()
	if len(got) != len(want) {
		t.Fatalf("FolderScopeOpForTool len = %d, want %d", len(got), len(want))
	}
	for k, v := range want {
		if got[k] != v {
			t.Fatalf("FolderScopeOpForTool[%s] = %v, want %v", k, got[k], v)
		}
	}
	for k := range got {
		delete(got, k)
	}
	if len(folderScopeOpForTool) != len(want) {
		t.Fatal("FolderScopeOpForTool leaked the underlying map")
	}
	readOnlyCheck(t)
}

// Fails if ApplyChildAsk ignores disabled_tools, the sub-agent flag or the
// durable mark, or appends into the configured agent's slice.
func TestBuildToolsAgentConfigForCallDurableChildAsk(t *testing.T) {
	durable := batchmeta.WithChildAsk(context.Background())
	configured := append(make([]string, 0, 4), tools.ViewToolName)
	agent := config.Agent{AllowedTools: configured}
	build := func(ctx context.Context, cfg *config.Config, isSubAgent bool) []string {
		return BuildToolsAgentConfigForCall(&fakeHost{}, ctx, cfg, agent, isSubAgent).AllowedTools
	}
	plain := &config.Config{Options: &config.Options{}}
	disabled := &config.Config{Options: &config.Options{DisabledTools: []string{tools.AskQuestionToolName}}}

	require.Equal(t, []string{tools.ViewToolName, tools.AskQuestionToolName}, build(durable, plain, true))
	require.Empty(t, configured[:2][1], "the configured slice is not appended to")
	require.Equal(t, []string{tools.ViewToolName}, build(context.Background(), plain, true))
	require.Equal(t, []string{tools.ViewToolName}, build(durable, plain, false))
	require.Equal(t, []string{tools.ViewToolName}, build(durable, disabled, true))
}
