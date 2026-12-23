package treee2etest

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"
)

// A tree session runs run_command, twice. Fails if the batch store is not
// Routed, or if the step finish bypasses the tree.
func TestRunCommandInTreeSession(t *testing.T) {
	f := newFixture(t)
	f.model.calls["first"] = []string{"first"}
	f.model.calls["second"] = []string{"second"}

	require.Contains(t, f.run(t, "t", "CALL-first"), "output-of-first")
	require.Contains(t, f.run(t, "t", "CALL-second"), "output-of-second")

	f.requireNothingShared(t)
	f.inTree(t, "t", func(count func(string) int) {
		require.Equal(t, 2, count(`SELECT COUNT(*) FROM batch_nodes WHERE node_id = root_id AND state = 'completed'`))
		require.Equal(t, 2, count(`SELECT COUNT(*) FROM messages WHERE role = 'tool' AND parts LIKE '%output-of-%'`))
		require.Zero(t, count(`SELECT COUNT(*) FROM messages WHERE role = 'assistant' AND finished_at IS NULL`))
		require.Equal(t, 2, count(`SELECT COUNT(*) FROM messages WHERE role = 'assistant' AND parts LIKE '%answered: %'`))
	})
	require.Contains(t, f.rush(t, "sessions", "show", "t", "--with-messages"), "output-of-second")
}

// A run killed during a command leaves a live root on a dead host. The next run
// settles it from the tree; an unannounced root is deleted. Fails if the live
// reader is not routed, or BatchSettleDeadHostRoot stays on the shared store.
func TestRunCommandRecoversDeadRunInTree(t *testing.T) {
	f := newFixture(t)
	dir := t.TempDir()
	started, release := filepath.Join(dir, "started"), filepath.Join(dir, "release")
	f.model.calls["hold"] = []string{"hold", started, release}
	f.model.calls["after"] = []string{"after"}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cmd, stdout, stderr := f.command(t, ctx, "run", "--role", "smart", "--json", "--session", "t", "--timeout", "45s", "CALL-hold")
	require.NoError(t, cmd.Start())
	exited := make(chan struct{})
	go func() { _ = cmd.Wait(); close(exited) }()
	// Lets the program end even when the test fails; it holds the workspace.
	t.Cleanup(func() {
		_ = os.WriteFile(release, nil, 0o600)
		_ = cmd.Process.Kill()
		<-exited
		time.Sleep(500 * time.Millisecond)
	})
	require.Eventually(t, func() bool {
		_, err := os.Stat(started)
		return err == nil
	}, 30*time.Second, 20*time.Millisecond, "the command never started")
	require.NoError(t, cmd.Process.Kill())
	<-exited
	t.Logf("killed run, stdout: %s\nstderr: %s", stdout, stderr)
	require.NoError(t, os.WriteFile(release, nil, 0o600))
	f.inTree(t, "t", func(count func(string) int) {
		require.Positive(t, count(`SELECT COUNT(*) FROM batch_nodes WHERE state IN ('pending', 'starting', 'running')`))
	})

	require.Contains(t, f.run(t, "t", "CALL-after"), "output-of-after")

	f.requireNothingShared(t)
	f.inTree(t, "t", func(count func(string) int) {
		require.Zero(t, count(`SELECT COUNT(*) FROM batch_nodes WHERE state IN ('pending', 'starting', 'running', 'cancelling')`))
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM batch_nodes WHERE node_id = root_id`))
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM messages WHERE role = 'assistant' AND parts LIKE '%answered: %' AND finished_at IS NOT NULL`))
	})
}

// bash keeps its job and result in the tree. Fails if agent_turn.go again
// refuses bash for a tree session.
func TestBashInTreeSession(t *testing.T) {
	f := newFixture(t)
	f.model.tools["sh"] = toolCall{"bash", map[string]any{"command": "echo output-of-bash", "description": "echo"}}

	require.Contains(t, f.run(t, "t", "CALL-sh"), "output-of-bash")

	f.requireNothingShared(t)
	f.inTree(t, "t", func(count func(string) int) {
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM batch_nodes WHERE node_id = root_id AND state = 'completed'`))
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM messages WHERE role = 'tool' AND parts LIKE '%output-of-bash%'`))
	})
}

// configure adds a top-level section or option to the fixture's rush.json.
func (f *fixture) configure(t *testing.T, old, replacement string) {
	t.Helper()
	path := filepath.Join(f.cwd, "rush.json")
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Contains(t, string(raw), old)
	require.NoError(t, os.WriteFile(path, []byte(strings.Replace(string(raw), old, replacement, 1)), 0o600))
}

// fetch and download read a local server; agentic_fetch runs a child in the
// same tree whose private web_fetch works too. Fails if agent_turn.go again
// refuses any of the four for a tree session.
func TestNetworkToolsInTreeSession(t *testing.T) {
	f := newFixture(t)
	page := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = io.WriteString(w, "output-of-page")
	}))
	t.Cleanup(page.Close)
	f.configure(t, `"options":{`, `"options":{"allow_private_network_fetch":true,`)
	f.model.tools["get"] = toolCall{"fetch", map[string]any{"url": page.URL, "format": "text"}}
	f.model.tools["save"] = toolCall{"download", map[string]any{"url": page.URL, "file_path": "page.txt"}}
	f.model.scripts["agentic"] = []step{func([]string) toolCall {
		return toolCall{"agentic_fetch", map[string]any{"prompt": "CALL-inner"}}
	}}
	f.model.scripts["inner"] = []step{func([]string) toolCall {
		return toolCall{"web_fetch", map[string]any{"url": page.URL}}
	}}
	run := func(prompt string) string {
		t.Helper()
		// agentic_fetch is a sub-agent tool: a run has none without the flag.
		return f.rush(t, "run", "--role", "worker", "--agents", "agent-allow", "--json", "--session", "t", "--timeout", "45s", prompt)
	}

	require.Contains(t, run("CALL-get"), "output-of-page")
	run("CALL-save")
	saved, err := os.ReadFile(filepath.Join(f.cwd, "page.txt"))
	require.NoError(t, err)
	require.Equal(t, "output-of-page", string(saved))
	require.Contains(t, run("CALL-agentic"), "output-of-page")

	f.requireNothingShared(t)
	f.inTree(t, "t", func(count func(string) int) {
		const child = `LIKE '%$$call-agentic-0'`
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM sessions WHERE parent_session_id = 't' AND id `+child))
		require.Positive(t, count(`SELECT COUNT(*) FROM messages WHERE role = 'tool' AND parts LIKE '%output-of-page%' AND session_id `+child))
	})
}

// A tool of an external MCP server runs in a tree session. Fails if
// agent_turn.go again refuses MCP tools for one.
func TestExternalMCPToolInTreeSession(t *testing.T) {
	f := newFixture(t)
	server := mcp.NewServer(&mcp.Implementation{Name: "ext", Version: "1"}, nil)
	mcp.AddTool(server, &mcp.Tool{Name: "ping", Description: "ping"},
		func(context.Context, *mcp.CallToolRequest, struct{}) (*mcp.CallToolResult, any, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "output-of-mcp"}}}, nil, nil
		})
	remote := httptest.NewServer(mcp.NewStreamableHTTPHandler(
		func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{Stateless: true}))
	t.Cleanup(remote.Close)
	f.configure(t, `"permissions":`, fmt.Sprintf(`"mcp":{"ext":{"type":"http","url":%q,"enabled_in_cli":true}},"permissions":`, remote.URL))
	f.model.tools["ping"] = toolCall{"mcp_ext_ping", map[string]any{}}

	require.Contains(t, f.run(t, "t", "CALL-ping"), "output-of-mcp")

	f.requireNothingShared(t)
	f.inTree(t, "t", func(count func(string) int) {
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM messages WHERE role = 'tool' AND parts LIKE '%output-of-mcp%'`))
	})
}
