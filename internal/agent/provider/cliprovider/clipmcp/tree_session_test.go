package clipmcp

import (
	"context"
	"testing"

	"charm.land/fantasy"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/session/service/routed"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/stretchr/testify/require"
)

// The bridge serves a tree session like the in-process path. Both cases fail if
// NewRushMCPServer again refuses tools/call for a tree session.
func TestTreeSessionMCPToolsRun(t *testing.T) {
	t.Setenv(treestore.SwitchEnv, "1")
	ctx := context.Background()
	dataDir := t.TempDir()
	conn, err := db.Connect(ctx, dataDir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(conn)) })
	tree := treestore.OpenForLayout(ctx, dataDir, "per_tree")
	require.NotNil(t, tree)
	t.Cleanup(func() { require.NoError(t, tree.Close()) })
	sessions := routed.Wrap(session.NewServiceWithWorkspace(db.New(conn), conn, nil, nil, "", "", true, session.WithTreeStore(tree)), tree)
	_, err = sessions.CreateWithID(ctx, "session", "title")
	require.NoError(t, err)
	require.ErrorIs(t, routed.RequireShared(ctx, sessions, "session"), treestore.ErrNotRouted, "the session must live in its tree")

	t.Run("builtin", func(t *testing.T) {
		srv, err := newRushMCPServer(t.Context(), nil, sessions, "session", t.TempDir(), "test-token", nil)
		require.NoError(t, err)
		t.Cleanup(srv.Stop)
		result := callMCPTool(t, connectMCPTestClient(t, srv), "todos", map[string]any{"todos": []any{
			map[string]any{"content": "ship it", "status": "completed", "active_form": "Shipping it"},
		}})
		require.False(t, result.IsError, result.Content)

		conns, err := tree.Open(ctx, "session")
		require.NoError(t, err)
		defer func() { require.NoError(t, tree.Release("session")) }()
		var n int
		require.NoError(t, conns.Write.QueryRowContext(ctx, `SELECT COUNT(*) FROM sessions WHERE id = 'session' AND todos LIKE '%ship it%'`).Scan(&n))
		require.Equal(t, 1, n)
		require.NoError(t, conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM sessions`).Scan(&n))
		require.Zero(t, n)
	})
	t.Run("bridge", func(t *testing.T) {
		called := false
		bridge := testToolBridge{tools: []BridgeTool{bridgeTestTool()}, call: func(context.Context, fantasy.ToolCall) (fantasy.ToolResponse, error) {
			called = true
			return fantasy.NewTextResponse("ran"), nil
		}}
		srv, err := newRushMCPServer(WithToolBridge(t.Context(), bridge), nil, sessions, "session", t.TempDir(), "test-token", nil)
		require.NoError(t, err)
		t.Cleanup(srv.Stop)
		result := callMCPTool(t, connectMCPTestClient(t, srv), "Bash", map[string]any{"command": "echo"})
		require.False(t, result.IsError, result.Content)
		require.True(t, called)
	})
}
