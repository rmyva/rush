package toolwrap

import (
	"context"
	"encoding/json"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
)

// writeScopeTool is the innermost policy layer: before the wrapped write
// tool touches disk, every path implied by the call input is checked against
// the call context's write scope. On denial the tool returns a typed error
// response to the model and writes nothing; a missing scope is unrestricted.
type writeScopeTool struct {
	inner fantasy.AgentTool
}

func (t *writeScopeTool) Info() fantasy.ToolInfo {
	return t.inner.Info()
}

func (t *writeScopeTool) ProviderOptions() fantasy.ProviderOptions {
	return t.inner.ProviderOptions()
}

func (t *writeScopeTool) SetProviderOptions(options fantasy.ProviderOptions) {
	t.inner.SetProviderOptions(options)
}

func (t *writeScopeTool) RestrictedRunAction() string {
	if restricted, ok := t.inner.(interface{ RestrictedRunAction() string }); ok {
		return restricted.RestrictedRunAction()
	}
	return ""
}

func (t *writeScopeTool) Run(ctx context.Context, call fantasy.ToolCall) (fantasy.ToolResponse, error) {
	if opts := agentcall.CallOptionsFrom(ctx); opts != nil && opts.WriteScope != nil {
		for _, path := range writeScopePaths(call.Name, call.Input) {
			if err := opts.WriteScope.CheckPath(path); err != nil {
				return fantasy.NewTextErrorResponse(err.Error()), nil
			}
		}
	}
	return t.inner.Run(ctx, call)
}

// writeScopePaths extracts every filesystem path the call would touch. An
// input that fails to unmarshal returns nil so the inner tool reports its
// own input error. Tools not handled here (read tools, shell tools, MCP
// tools) return nil; shell is checked after the run.
func writeScopePaths(name, input string) []string {
	switch name {
	case tools.EditToolName, tools.MultiEditToolName, tools.WriteToolName, tools.DownloadToolName:
		var params struct {
			FilePath string `json:"file_path"`
		}
		if json.Unmarshal([]byte(input), &params) != nil || params.FilePath == "" {
			return nil
		}
		return []string{params.FilePath}
	case tools.DeleteFilesToolName:
		var params struct {
			Paths []string `json:"paths"`
		}
		if json.Unmarshal([]byte(input), &params) != nil {
			return nil
		}
		return params.Paths
	case tools.FSWriteToolName, tools.FSReplaceToolName, tools.FSWriteLinesToolName, tools.FSDeleteToolName:
		var params struct {
			Items []struct {
				Path string `json:"path"`
			} `json:"items"`
		}
		if json.Unmarshal([]byte(input), &params) != nil {
			return nil
		}
		paths := make([]string, 0, len(params.Items))
		for _, item := range params.Items {
			if item.Path != "" {
				paths = append(paths, item.Path)
			}
		}
		return paths
	default:
		return nil
	}
}

// writesFiles reports whether writeScopePaths knows the tool's paths.
func writesFiles(name string) bool {
	switch name {
	case tools.EditToolName, tools.MultiEditToolName, tools.WriteToolName, tools.DownloadToolName,
		tools.DeleteFilesToolName, tools.FSWriteToolName, tools.FSReplaceToolName,
		tools.FSWriteLinesToolName, tools.FSDeleteToolName:
		return true
	}
	return false
}

// wrapToolsWithWriteScope wraps the file-writing tools with the write-scope
// check; every other tool keeps its identity. It skips tools that already carry the wrapper anywhere in their stack
// (re-decoration of an already-decorated stack must keep the check
// innermost, not add a second outer copy).
func wrapToolsWithWriteScope(list []fantasy.AgentTool) []fantasy.AgentTool {
	wrapped := make([]fantasy.AgentTool, 0, len(list))
	for _, tool := range list {
		if !writesFiles(tool.Info().Name) || writeScopeWrapped(tool) {
			wrapped = append(wrapped, tool)
			continue
		}
		wrapped = append(wrapped, &writeScopeTool{inner: tool})
	}
	return wrapped
}

// writeScopeWrapped reports whether the wrapper is already present in the
// tool's stack, descending through the known policy wrappers.
func writeScopeWrapped(tool fantasy.AgentTool) bool {
	for tool != nil {
		switch wrapped := tool.(type) {
		case *writeScopeTool:
			return true
		case *hookedTool:
			tool = wrapped.inner
		case *restrictedTool:
			tool = wrapped.AgentTool
		case restrictedTool:
			tool = wrapped.AgentTool
		case roleGuardTool:
			tool = wrapped.AgentTool
		case *roleGuardTool:
			tool = wrapped.AgentTool
		case *loggedTool:
			tool = wrapped.inner
		case *PrivateFetchIngressTool:
			tool = wrapped.AgentTool
		default:
			return false
		}
	}
	return false
}
