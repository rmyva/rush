package toolwrap

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/kit/fs/writescope"
	"github.com/stretchr/testify/require"
)

// recordingWriteTool is a fake inner write tool: Run marks `called` and
// writes known bytes to the path captured from the call input (resolved
// against root), so an enforcment leak is observable on disk.
type recordingWriteTool struct {
	name   string
	root   string
	called *bool
}

func (t *recordingWriteTool) Info() fantasy.ToolInfo { return fantasy.ToolInfo{Name: t.name} }
func (t *recordingWriteTool) ProviderOptions() fantasy.ProviderOptions {
	return nil
}
func (t *recordingWriteTool) SetProviderOptions(fantasy.ProviderOptions) {}

func (t *recordingWriteTool) Run(ctx context.Context, call fantasy.ToolCall) (fantasy.ToolResponse, error) {
	*t.called = true
	path := t.targetPath(call.Input)
	if path == "" {
		return fantasy.NewTextErrorResponse("no target path in input"), nil
	}
	if err := os.WriteFile(path, []byte("written"), 0o644); err != nil {
		return fantasy.NewTextErrorResponse(err.Error()), nil
	}
	return fantasy.NewTextResponse("written"), nil
}

func (t *recordingWriteTool) targetPath(input string) string {
	var params struct {
		FilePath string `json:"file_path"`
		Paths    []string
		Items    []struct {
			Path string `json:"path"`
		} `json:"items"`
	}
	if json.Unmarshal([]byte(input), &params) != nil {
		return ""
	}
	rel := params.FilePath
	if rel == "" && len(params.Paths) > 0 {
		rel = params.Paths[0]
	}
	if rel == "" && len(params.Items) > 0 {
		rel = params.Items[0].Path
	}
	if rel == "" {
		return ""
	}
	if filepath.IsAbs(rel) {
		return rel
	}
	return filepath.Join(t.root, rel)
}

func newRecordingWriteTool(t *testing.T, name string) (*recordingWriteTool, *bool) {
	t.Helper()
	called := new(bool)
	return &recordingWriteTool{name: name, root: t.TempDir(), called: called}, called
}

func scopeCtx(t *testing.T, root string) context.Context {
	t.Helper()
	scope, err := writescope.Compile(root, []string{"allowed/**"}, []string{"allowed/secret.txt"})
	require.NoError(t, err)
	return agentcall.WithCallOptions(t.Context(), &agentcall.CallOptions{WriteScope: scope})
}

func writeInput(t *testing.T, name, path string) string {
	t.Helper()
	switch name {
	case tools.DeleteFilesToolName:
		b, err := json.Marshal(map[string]any{"paths": []string{path}})
		require.NoError(t, err)
		return string(b)
	case tools.FSWriteToolName, tools.FSReplaceToolName, tools.FSWriteLinesToolName, tools.FSDeleteToolName:
		b, err := json.Marshal(map[string]any{"items": []map[string]string{{"path": path}}})
		require.NoError(t, err)
		return string(b)
	default:
		b, err := json.Marshal(map[string]string{"file_path": path})
		require.NoError(t, err)
		return string(b)
	}
}

func writeToolNames(t *testing.T) []string {
	t.Helper()
	return []string{
		tools.EditToolName,
		tools.MultiEditToolName,
		tools.WriteToolName,
		tools.DownloadToolName,
		tools.DeleteFilesToolName,
		tools.FSWriteToolName,
		tools.FSReplaceToolName,
		tools.FSWriteLinesToolName,
		tools.FSDeleteToolName,
	}
}

// assertUntouched checks the enforcement leak observable: a missing target
// stays missing; a pre-existing target keeps its bytes and ModTime.
func assertUntouched(t *testing.T, path string, preExisting bool) {
	t.Helper()
	if !preExisting {
		_, err := os.Stat(path)
		require.True(t, os.IsNotExist(err), "target %s must not be written", path)
		return
	}
	before, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, []byte("known"), before, "target %s bytes changed", path)
}

// assertUnchanged compares bytes and ModTime captured before the call.
func assertUnchanged(t *testing.T, path string, beforeMod time.Time) {
	t.Helper()
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, beforeMod, info.ModTime(), "target %s ModTime changed", path)
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, []byte("known"), data, "target %s bytes changed", path)
}

func prepTarget(t *testing.T, root, rel string, preExisting bool) string {
	t.Helper()
	path := filepath.Join(root, rel)
	if preExisting {
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, []byte("known"), 0o644))
	}
	return path
}

func TestWriteScopeRefusesOutOfScope(t *testing.T) {
	t.Parallel()
	for _, preExisting := range []bool{false, true} {
		for _, name := range writeToolNames(t) {
			t.Run(name+"/preExisting=false", func(t *testing.T) {
				t.Parallel()
				inner, called := newRecordingWriteTool(t, name)
				root := inner.root
				path := prepTarget(t, root, "outside.txt", preExisting)
				rel := "outside.txt"
				var beforeMod time.Time
				if preExisting {
					info, err := os.Stat(path)
					require.NoError(t, err)
					beforeMod = info.ModTime()
				}
				wrapped := wrapToolsWithWriteScope([]fantasy.AgentTool{inner})[0]
				resp, err := wrapped.Run(scopeCtx(t, root), fantasy.ToolCall{ID: "c1", Name: name, Input: writeInput(t, name, rel)})
				require.NoError(t, err)
				require.True(t, resp.IsError)
				require.Contains(t, resp.Content, "path outside the allowed write scope: "+rel+"; allowed: allowed/**")
				require.False(t, *called, "inner tool must not run")
				if preExisting {
					time.Sleep(10 * time.Millisecond)
					assertUnchanged(t, path, beforeMod)
				} else {
					assertUntouched(t, path, false)
				}
			})
			if !preExisting {
				continue
			}
			t.Run(name+"/preExisting=true", func(t *testing.T) {
				t.Parallel()
				inner, called := newRecordingWriteTool(t, name)
				root := inner.root
				path := prepTarget(t, root, "outside.txt", true)
				rel := "outside.txt"
				info, err := os.Stat(path)
				require.NoError(t, err)
				wrapped := wrapToolsWithWriteScope([]fantasy.AgentTool{inner})[0]
				resp, err := wrapped.Run(scopeCtx(t, root), fantasy.ToolCall{ID: "c2", Name: name, Input: writeInput(t, name, rel)})
				require.NoError(t, err)
				require.True(t, resp.IsError)
				require.False(t, *called)
				time.Sleep(10 * time.Millisecond)
				assertUnchanged(t, path, info.ModTime())
			})
		}
	}
}

func TestWriteScopeDenyPath(t *testing.T) {
	t.Parallel()
	for _, name := range writeToolNames(t) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			inner, called := newRecordingWriteTool(t, name)
			root := inner.root
			path := prepTarget(t, root, "allowed/secret.txt", false)
			rel := "allowed/secret.txt"
			wrapped := wrapToolsWithWriteScope([]fantasy.AgentTool{inner})[0]
			resp, err := wrapped.Run(scopeCtx(t, root), fantasy.ToolCall{ID: "c3", Name: name, Input: writeInput(t, name, rel)})
			require.NoError(t, err)
			require.True(t, resp.IsError)
			require.Contains(t, resp.Content, "path outside the allowed write scope: "+rel+"; allowed: allowed/**")
			require.Contains(t, resp.Content, "; denied by: allowed/secret.txt")
			require.False(t, *called)
			assertUntouched(t, path, false)
		})
	}
}

func TestWriteScopeAllowedAndDecorate(t *testing.T) {
	t.Parallel()
	for _, name := range writeToolNames(t) {
		t.Run(name+"/allowed", func(t *testing.T) {
			t.Parallel()
			inner, called := newRecordingWriteTool(t, name)
			root := inner.root
			path := prepTarget(t, root, "allowed/ok.txt", false)
			rel := "allowed/ok.txt"
			require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
			wrapped := wrapToolsWithWriteScope([]fantasy.AgentTool{inner})[0]
			_, err := wrapped.Run(scopeCtx(t, root), fantasy.ToolCall{ID: "c4", Name: name, Input: writeInput(t, name, rel)})
			require.NoError(t, err)
			require.True(t, *called)
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, []byte("written"), data)
		})
		t.Run(name+"/decorate", func(t *testing.T) {
			t.Parallel()
			inner, called := newRecordingWriteTool(t, name)
			root := inner.root
			path := prepTarget(t, root, "outside.txt", false)
			rel := "outside.txt"
			decorated := DecoratePolicyTools([]fantasy.AgentTool{inner}, nil, nil, false)
			require.Len(t, decorated, 1)
			resp, err := decorated[0].Run(scopeCtx(t, root), fantasy.ToolCall{ID: "c5", Name: name, Input: writeInput(t, name, rel)})
			require.NoError(t, err)
			require.True(t, resp.IsError)
			require.False(t, *called)
			assertUntouched(t, path, false)
		})
	}
}

func TestWriteScopeNoScopeUnrestricted(t *testing.T) {
	t.Parallel()
	for _, name := range writeToolNames(t) {
		t.Run(name+"/noCallOptions", func(t *testing.T) {
			t.Parallel()
			inner, called := newRecordingWriteTool(t, name)
			path := filepath.Join(inner.root, "allowed", "ok.txt")
			rel := "allowed/ok.txt"
			require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
			wrapped := wrapToolsWithWriteScope([]fantasy.AgentTool{inner})[0]
			_, err := wrapped.Run(t.Context(), fantasy.ToolCall{ID: "c6", Name: name, Input: writeInput(t, name, rel)})
			require.NoError(t, err)
			require.True(t, *called)
		})
		t.Run(name+"/emptyCallOptions", func(t *testing.T) {
			t.Parallel()
			inner, called := newRecordingWriteTool(t, name)
			path := filepath.Join(inner.root, "allowed", "ok.txt")
			rel := "allowed/ok.txt"
			require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
			wrapped := wrapToolsWithWriteScope([]fantasy.AgentTool{inner})[0]
			ctx := agentcall.WithCallOptions(t.Context(), &agentcall.CallOptions{})
			_, err := wrapped.Run(ctx, fantasy.ToolCall{ID: "c7", Name: name, Input: writeInput(t, name, rel)})
			require.NoError(t, err)
			require.True(t, *called)
		})
	}
}

func TestWriteScopeInheritsFromParentContext(t *testing.T) {
	t.Parallel()
	inner, called := newRecordingWriteTool(t, tools.WriteToolName)
	root := inner.root
	scope, err := writescope.Compile(root, []string{"allowed/**"}, []string{"allowed/secret.txt"})
	require.NoError(t, err)
	parent := agentcall.WithCallOptions(t.Context(), &agentcall.CallOptions{WriteScope: scope})
	child := agentcall.WithCallOptions(parent, &agentcall.CallOptions{})
	got := agentcall.CallOptionsFrom(child)
	require.NotNil(t, got)
	require.Same(t, scope, got.WriteScope)

	// Explicit child scope is not overwritten by the parent's.
	other, err := writescope.Compile(root, []string{"**"}, nil)
	require.NoError(t, err)
	explicit := agentcall.WithCallOptions(parent, &agentcall.CallOptions{WriteScope: other})
	require.Same(t, other, agentcall.CallOptionsFrom(explicit).WriteScope)

	path := prepTarget(t, root, "outside.txt", false)
	rel := "outside.txt"
	wrapped := wrapToolsWithWriteScope([]fantasy.AgentTool{inner})[0]
	resp, err := wrapped.Run(child, fantasy.ToolCall{ID: "c8", Name: tools.WriteToolName, Input: writeInput(t, tools.WriteToolName, rel)})
	require.NoError(t, err)
	require.True(t, resp.IsError)
	require.False(t, *called)
	assertUntouched(t, path, false)
}

func TestWriteScopeBatchLeafRefused(t *testing.T) {
	t.Parallel()
	for _, name := range writeToolNames(t) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			inner, called := newRecordingWriteTool(t, name)
			root := inner.root
			path := prepTarget(t, root, "outside.txt", false)
			rel := "outside.txt"
			built := NewPolicyToolBuild(DecoratePolicyTools([]fantasy.AgentTool{inner}, nil, nil, false))
			leaf, err := built.Leaves.Resolve(name)
			require.NoError(t, err)
			resp, err := leaf.Run(scopeCtx(t, root), fantasy.ToolCall{ID: "c9", Name: name, Input: writeInput(t, name, rel)})
			require.NoError(t, err)
			require.True(t, resp.IsError)
			require.False(t, *called)
			assertUntouched(t, path, false)
		})
	}
}

// Only file-writing tools carry the scope layer, and decorating a stack twice
// must neither add a second scope check nor a second restriction check.
func TestWriteScopeWrapsOnlyWritersAndOnce(t *testing.T) {
	t.Parallel()
	require.False(t, writeScopeWrapped(wrapToolsWithWriteScope([]fantasy.AgentTool{namedTool("view")})[0]))
	require.False(t, writeScopeWrapped(wrapToolsWithWriteScope([]fantasy.AgentTool{namedTool("agent")})[0]))

	once := wrapToolsWithWriteScope([]fantasy.AgentTool{restrictedTool{AgentTool: namedTool("write")}})
	require.True(t, writeScopeWrapped(once[0]))
	require.True(t, restrictedRunWrapped(once[0]), "the restriction below the scope layer stays visible")
	require.Equal(t, once, wrapToolsWithWriteScope(once))
}

func namedTool(name string) fantasy.AgentTool {
	return fantasy.NewAgentTool(name, name, func(context.Context, struct{}, fantasy.ToolCall) (fantasy.ToolResponse, error) {
		return fantasy.NewTextResponse("ok"), nil
	})
}
