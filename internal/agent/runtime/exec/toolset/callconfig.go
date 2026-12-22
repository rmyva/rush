// Package toolset holds the coordinator's per-call AllowedTools shaping
// and the agent/toolset build components (task #114 lane comptools, moved
// from internal/agent/tools_component.go and internal/agent/coordinator_tools.go).
// Behavior and control flow are preserved; beyond the Host-port and
// package-qualification substitutions the move also (a) brought the eight
// tool-name data tables into this package behind child-owned fresh-copy
// accessors, (b) re-spelled the original private methods as exported
// Component methods plus thin package-function delegates so the root reads
// them back, (c) left the batch-bound assembly branch and the
// SessionAgentOptions literal in the root behind ToolAssemblyPort members,
// and (d) moved explanatory comments with their declarations/logic (the
// originals live in internal/agent/coordinator_tools.go, which keeps its
// own copies alongside the wrapper delegates).
//
// The tool-name data tables live here now (moved from the root package):
// they are pure tool-name data over child packages (tools, modelkit,
// batchinst), so the root reads them back through the exported fresh-copy
// accessors and no table crosses the port by reference.
package toolset

import (
	"context"
	"fmt"
	"slices"

	"github.com/PHPCraftdream/rush/internal/agent/provider/cliprovider"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchadapter/delegation"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchmeta"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/config"
)

// workerToolNames is the worker sub-agent toolset layering base
// (moved from internal/agent/coordinator_tools.go).
var workerToolNames = slices.Clone(modelkit.WorkerToolNames())

// orchestratorStrippedToolNames are REMOVED from the top-level coder's
// AllowedTools when workerSubAgentActive(cfg) is true (worker configured AND
// active role empty-or-smart). The orchestrator must delegate all file
// mutation to the worker: as long as edit/multiedit/write/delete_files are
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
// (moved from internal/agent/coordinator_tools.go)
var orchestratorStrippedToolNames = []string{"edit", "multiedit", "write", tools.DeleteFilesToolName}

// folderScopeLegacyFileTools are the single-target file tools a scoped
// call never sees: the fs_* family replaces all of them, with batch
// items in place of the single path parameter.
// (moved from internal/agent/coordinator_tools.go)
var folderScopeLegacyFileTools = map[string]struct{}{
	tools.ViewToolName: {}, tools.GlobToolName: {}, tools.GrepToolName: {},
	tools.LSToolName: {}, tools.WriteToolName: {}, tools.EditToolName: {},
	tools.MultiEditToolName: {}, tools.DeleteFilesToolName: {},
}

// folderScopeEscapeHatchTools read or write outside any path policy a
// folder scope can express, so a scoped call never sees them: download
// writes arbitrary paths, git_read reads the whole repository, rush_logs
// reads the host log, the MCP resource tools would expose whatever the
// configured servers serve, and agentic_fetch builds its own unscooped
// view/glob/grep in a temp dir.
// (moved from internal/agent/coordinator_tools.go)
var folderScopeEscapeHatchTools = map[string]struct{}{
	tools.DownloadToolName: {}, tools.GitReadToolName: {},
	tools.AgenticFetchToolName: {}, tools.ListMCPResourcesToolName: {},
	tools.ReadMCPResourceToolName: {},
	tools.RushLogsToolName:        {},
}

// folderScopeOpForTool maps each fs_* tool to the single operation that
// gates its presence in a scoped toolset. fs_write is the one
// exception: it appears when EITHER create or overwrite is granted,
// because its per-item check picks the operation by path existence.
// (moved from internal/agent/coordinator_tools.go)
var folderScopeOpForTool = tools.FolderScopeToolOperations()

// noRealWorkspaceForbiddenTools are the tools that can never be offered
// on a config whose Options.NoRealWorkspace is set (sdk.ModeLibrary with
// no WorkingDir): every legacy tool that reads or writes the real host
// filesystem -- for such a session, the synthetic library sentinel, not a
// sandbox -- plus every command-executing and arbitrary-write tool. See the
// original root comment (internal/agent/coordinator_tools.go history) for
// the full rush_logs/git_read/agentic_fetch rationale; the table content is
// unchanged.
// (moved from internal/agent/coordinator_tools.go)
var noRealWorkspaceForbiddenTools = map[string]struct{}{
	tools.BashToolName: {}, tools.RunCommandToolName: {}, tools.DownloadToolName: {},
	tools.EditToolName: {}, tools.MultiEditToolName: {}, tools.WriteToolName: {},
	tools.DeleteFilesToolName: {},
	tools.ViewToolName:        {}, tools.GlobToolName: {}, tools.GrepToolName: {},
	tools.LSToolName:           {},
	tools.RushLogsToolName:     {},
	tools.GitReadToolName:      {},
	tools.AgenticFetchToolName: {},
}

// noRealWorkspaceScopedFSTools is the fs_* family's contribution to the
// same floor. Unlike the legacy tools above, the fs_* family has a
// legitimate opt-in on a no-real-workspace session: a call supplying a
// CUSTOM DiskProvider (not nil and not tools.OSDisk()) backs every fs_*
// operation with caller-supplied storage, and ApplyCallFolderScope has
// already scoped it. When the call carries no custom provider, fs_*
// normalizes to the real OS disk, so the floor strips the whole family
// too (internal/app's ExecuteRun already refuses such calls outright
// for sdk callers -- R14-2; this is the coordinator-side backstop for
// direct internal callers).
// (moved from internal/agent/coordinator_tools.go)
var noRealWorkspaceScopedFSTools = map[string]struct{}{
	tools.FSListToolName: {}, tools.FSFindToolName: {}, tools.FSGrepToolName: {},
	tools.FSReadToolName: {}, tools.FSWriteToolName: {}, tools.FSReplaceToolName: {},
	tools.FSWriteLinesToolName: {}, tools.FSDeleteToolName: {},
}

// reviewerReadOnlyToolNames: the only tools a reviewer-role top-level call may hold.
// (moved from internal/agent/coordinator_tools.go)
var reviewerReadOnlyToolNames = []string{
	tools.ViewToolName, tools.GrepToolName, tools.GlobToolName, tools.LSToolName,
	tools.GitReadToolName, tools.ReadDelegationTranscriptToolName,
	tools.FSReadToolName, tools.FSListToolName, tools.FSFindToolName, tools.FSGrepToolName,
}

// Fresh-copy accessors over the moved tables (task #114: the root package
// reads the data back through these; no mutable data is exported -- every
// call returns a new slice/map the caller cannot use to mutate the table).

// WorkerToolNames returns a fresh copy of the worker toolset layering base.
func WorkerToolNames() []string { return slices.Clone(workerToolNames) }

// OrchestratorStrippedToolNames returns a fresh copy of the tools removed
// from the top-level coder in orchestrator mode.
func OrchestratorStrippedToolNames() []string { return slices.Clone(orchestratorStrippedToolNames) }

// FolderScopeOpForTool returns a fresh copy of the fs_*-to-operation gate map.
func FolderScopeOpForTool() map[string]permission.FileOp {
	out := make(map[string]permission.FileOp, len(folderScopeOpForTool))
	for k, v := range folderScopeOpForTool {
		out[k] = v
	}
	return out
}

// ReviewerReadOnlyToolNames returns a fresh copy of the read-only tool
// names a reviewer-role call may hold.
func ReviewerReadOnlyToolNames() []string { return slices.Clone(reviewerReadOnlyToolNames) }

// The per-call filter functions below take CallPolicyPort: after the data
// tables moved into this package (task #114 phase 2), the only
// coordinator-owned input left is the per-call worker-active predicate;
// every member is a read-only accessor over coordinator-owned state (no
// mutable exports, no upward imports -- the root imports this package and
// implements the port).

// BuildToolsAgentConfigForCall shapes agent.AllowedTools for THIS call:
// depth stripping, durable-batch ask, worker toolset layering, orchestrator
// stripping.
func BuildToolsAgentConfigForCall(h CallPolicyPort, ctx context.Context, cfg *config.Config, agent config.Agent, isSubAgent bool) config.Agent {
	if remaining, err := delegation.MaxAgentDepthFrom(ctx); err != nil || remaining == 0 {
		stripped := make([]string, 0, len(agent.AllowedTools))
		for _, name := range agent.AllowedTools {
			if name != modelkit.AgentToolName && name != tools.AgenticFetchToolName {
				stripped = append(stripped, name)
			}
		}
		agent.AllowedTools = stripped
	}
	agent = batchmeta.ApplyChildAsk(ctx, cfg, agent, isSubAgent)
	if !h.WorkerSubAgentActiveForCall(ctx, cfg) {
		return agent
	}
	if isSubAgent {
		allowed := make([]string, len(agent.AllowedTools), len(agent.AllowedTools)+len(workerToolNames))
		copy(allowed, agent.AllowedTools)
		for _, name := range batchinst.WorkerToolNames(workerToolNames) {
			if !slices.Contains(allowed, name) {
				allowed = append(allowed, name)
			}
		}
		agent.AllowedTools = allowed
		return agent
	}

	// Top-level coder (buildAgent is only ever called with isSubAgent=false
	// for the coder agent): strip the orchestrator's direct edit tools.
	allowed := make([]string, 0, len(agent.AllowedTools))
	for _, name := range agent.AllowedTools {
		if !slices.Contains(orchestratorStrippedToolNames, name) {
			allowed = append(allowed, name)
		}
	}
	agent.AllowedTools = allowed
	return agent
}

func BuildToolsAgentConfig(h CallPolicyPort, cfg *config.Config, agent config.Agent, isSubAgent bool) config.Agent {
	return BuildToolsAgentConfigForCall(h, context.Background(), cfg, agent, isSubAgent)
}

func ApplyCallDisableSubAgents(h CallPolicyPort, ctx context.Context, cfg *config.Config, agent config.Agent, isSubAgent bool) config.Agent {
	opts := agentcall.CallOptionsFrom(ctx)
	if remaining, err := delegation.MaxAgentDepthFrom(ctx); err != nil || remaining == 0 {
		stripped := make([]string, 0, len(agent.AllowedTools))
		for _, name := range agent.AllowedTools {
			if name != modelkit.AgentToolName && name != tools.AgenticFetchToolName {
				stripped = append(stripped, name)
			}
		}
		agent.AllowedTools = stripped
		return agent
	}
	if opts == nil || !opts.DisableSubAgents || isSubAgent {
		return agent
	}

	bypass := opts.ModelRole == config.SelectedModelTypeSmart
	if bypass {
		workerModelCfg, ok := cfg.Models[config.SelectedModelTypeWorker]
		bypass = ok && workerModelCfg.Model != ""
	}

	stripped := make([]string, 0, len(agent.AllowedTools))
	for _, name := range agent.AllowedTools {
		if name == tools.AgenticFetchToolName {
			continue
		}
		if name == modelkit.AgentToolName && !bypass {
			continue
		}
		stripped = append(stripped, name)
	}
	agent.AllowedTools = stripped
	return agent
}

// WithoutFolderScopeTools drops every fs_* tool from agent.AllowedTools.
// (Moved from internal/agent/coordinator_tools.go, task #114.)
func WithoutFolderScopeTools(h CallPolicyPort, agent config.Agent) config.Agent {
	kept := make([]string, 0, len(agent.AllowedTools))
	for _, name := range agent.AllowedTools {
		if _, ok := folderScopeOpForTool[name]; ok || name == tools.FSWriteToolName {
			continue
		}
		kept = append(kept, name)
	}
	agent.AllowedTools = kept
	return agent
}

// ApplyCallFolderScope implements the per-call scoped filesystem
// toolset: when ctx carries CallOptions.FolderScope, the agent's
// AllowedTools is replaced with the tools that scope allows and
// AllowedMCP becomes the "no MCPs" spelling, because an external
// filesystem MCP server would bypass the scope wholesale. It MUST run
// after BuildToolsAgentConfigForCall: worker layering ADDS
// bash/edit/write to a worker sub-agent's list, and this filter has to
// see that final list to strip them again. A context without a
// FolderScope only loses the fs_* tools (they would deny every path).
func ApplyCallFolderScope(h CallPolicyPort, ctx context.Context, agent config.Agent) config.Agent {
	opts := agentcall.CallOptionsFrom(ctx)
	if opts == nil || opts.FolderScope == nil {
		// No scope: fs_* would be built with the zero scope and deny every
		// path, so the model burns turns on refusals. Hide them.
		return WithoutFolderScopeTools(h, agent)
	}
	scope := *opts.FolderScope

	commandTools := batchinst.FolderScopeCommandToolSet()
	stripped := make([]string, 0, len(agent.AllowedTools))
	for _, name := range agent.AllowedTools {
		if _, ok := folderScopeLegacyFileTools[name]; ok {
			continue
		}
		if _, ok := folderScopeEscapeHatchTools[name]; ok {
			continue
		}
		if _, ok := commandTools[name]; ok && !scope.KeepsCommandTools() {
			continue
		}
		if _, ok := folderScopeOpForTool[name]; ok {
			// Re-decided by the Grants pass below; never fall through.
			continue
		}
		if name == tools.FSWriteToolName {
			// create OR overwrite, decided below.
			continue
		}
		stripped = append(stripped, name)
	}
	for toolName, op := range folderScopeOpForTool {
		if scope.Grants(op) {
			stripped = append(stripped, toolName)
		}
	}
	if scope.Grants(permission.FileOpCreate) || scope.Grants(permission.FileOpOverwrite) {
		stripped = append(stripped, tools.FSWriteToolName)
	}
	agent.AllowedTools = stripped
	agent.AllowedMCP = map[string][]string{}
	return agent
}

// ApplyNoRealWorkspaceToolFloor is the buildTools FINAL AllowedTools
// filter (R14-1): it runs after worker layering and the folder-scope
// re-adds, stripping every tool a no-real-workspace config must never
// offer regardless of who added it.
func ApplyNoRealWorkspaceToolFloor(h CallPolicyPort, cfg *config.Config, agent config.Agent, disk tools.DiskProvider) config.Agent {
	if cfg == nil || cfg.Options == nil || !cfg.Options.NoRealWorkspace {
		return agent
	}
	customDisk := tools.IsCustomDiskProvider(disk)
	stripped := make([]string, 0, len(agent.AllowedTools))
	for _, name := range agent.AllowedTools {
		if _, ok := noRealWorkspaceForbiddenTools[name]; ok {
			continue
		}
		if !customDisk {
			if _, ok := noRealWorkspaceScopedFSTools[name]; ok {
				continue
			}
		}
		stripped = append(stripped, name)
	}
	agent.AllowedTools = stripped
	return agent
}

// ApplyCallReviewerReadOnly narrows a reviewer-role top-level call to the
// read-only tool names in reviewerReadOnlyToolNames (the table moved into
// this package). The gate is the per-call CallOptions role, exactly like
// ApplyCallDisableSubAgents: a context without CallOptions, a
// non-reviewer role, or a sub-agent changes nothing.
//
// It MUST run after ApplyCallFolderScope: a scoped call's grants re-add
// fs_* tools to the list, and the read-only filter has to see that final
// list to drop fs_write again. MCP is dropped wholesale -- an external
// filesystem MCP server would read whatever the scope denied.
//
// (Moved from internal/agent/coordinator_tools.go, task #114; the
// MUST-run-after ordering rationale and MCP wholesale-drop rationale are
// the preserved original doc comment.)
func ApplyCallReviewerReadOnly(h CallPolicyPort, ctx context.Context, agent config.Agent, isSubAgent bool) config.Agent {
	opts := agentcall.CallOptionsFrom(ctx)
	if opts == nil || opts.ModelRole != config.SelectedModelTypeReviewer || isSubAgent {
		return agent
	}
	allowed := make([]string, 0, len(reviewerReadOnlyToolNames))
	for _, name := range agent.AllowedTools {
		if slices.Contains(reviewerReadOnlyToolNames, name) {
			allowed = append(allowed, name)
		}
	}
	agent.AllowedTools = allowed
	agent.AllowedMCP = map[string][]string{}
	return agent
}

// RejectScopedCallOnCLIProvider refuses a folder-scoped call whose RESOLVED
// provider for the given role is a CLI provider (Type "cli"): that provider
// executes the file tools inside a CLI subprocess (claude, codex, gemini,
// qwen) whose MCP tool implementations cannot see the FolderScope, so the
// scope would silently mean nothing. The refusal is a hard error so it
// fires BEFORE any provider traffic or subprocess spawn. Unscoped calls and
// non-CLI providers pass untouched.
//
// (The explanatory comment above is the original method doc, moved with the
// logic from the coordinator wrapper in internal/agent/coordinator_tools.go;
// the Component method RejectScopedCallOnCLIProvider delegates here.)
func RejectScopedCallOnCLIProvider(ctx context.Context, role string, providerCfg config.ProviderConfig) error {
	opts := agentcall.CallOptionsFrom(ctx)
	if opts == nil || opts.FolderScope == nil {
		return nil
	}
	if providerCfg.Type != cliprovider.ProviderType {
		return nil
	}
	return fmt.Errorf(
		"folder-scoped call cannot run on the %s role's CLI provider %q (type %q): the subprocess's file tools cannot see the folder scope",
		role, providerCfg.ID, cliprovider.ProviderType)
}
