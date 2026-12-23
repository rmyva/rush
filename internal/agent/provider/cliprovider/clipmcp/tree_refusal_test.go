package clipmcp

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"charm.land/fantasy"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"
)

// treeSessions reports every session as tree resident; any other call panics.
type treeSessions struct{ session.Service }

func (treeSessions) TreeResident(context.Context, string) (bool, error) { return true, nil }

// Both cases fail if NewRushMCPServer drops AddReceivingMiddleware.
func TestTreeSessionMCPToolsAreRefused(t *testing.T) {
	refused := func(t *testing.T, result *mcp.CallToolResult) {
		t.Helper()
		require.True(t, result.IsError)
		require.Contains(t, result.Content[0].(*mcp.TextContent).Text, "tools and delegation are unavailable")
	}
	t.Run("builtin", func(t *testing.T) {
		dir := t.TempDir()
		perms := &recordingMCPPermissionService{}
		srv, err := newRushMCPServer(t.Context(), perms, treeSessions{}, "session", dir, "test-token", nil)
		require.NoError(t, err)
		t.Cleanup(srv.Stop)
		client := connectMCPTestClient(t, srv)
		refused(t, callMCPTool(t, client, "Write", map[string]any{"path": "out.txt", "content": "x"}))
		require.Empty(t, perms.Requests())
		_, err = os.Stat(filepath.Join(dir, "out.txt"))
		require.ErrorIs(t, err, os.ErrNotExist)
	})
	t.Run("bridge", func(t *testing.T) {
		called := false
		bridge := testToolBridge{tools: []BridgeTool{bridgeTestTool()}, call: func(context.Context, fantasy.ToolCall) (fantasy.ToolResponse, error) {
			called = true
			return fantasy.NewTextResponse("ran"), nil
		}}
		srv, err := newRushMCPServer(WithToolBridge(t.Context(), bridge), nil, treeSessions{}, "session", t.TempDir(), "test-token", nil)
		require.NoError(t, err)
		t.Cleanup(srv.Stop)
		refused(t, callMCPTool(t, connectMCPTestClient(t, srv), "Bash", map[string]any{"command": "echo"}))
		require.False(t, called)
	})
}
