package treee2etest

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/stretchr/testify/require"
)

// A tree session delegates; the child writes and reads a file in the parent's
// tree and the report reaches the parent. Fails if
// CreateTaskSessionWithAgentDepth is refused, BatchBindChildSession
// stays on the shared store, or HostStore ignores its session router.
func TestDelegationInTreeSession(t *testing.T) {
	f := newFixture(t)
	held, release := make(chan struct{}), make(chan struct{})
	signal := sync.OnceFunc(func() { close(held) })
	unblock := sync.OnceFunc(func() { close(release) })
	// Runs before the model server closes.
	t.Cleanup(unblock)
	f.model.scripts["deleg"] = []step{func([]string) toolCall {
		return toolCall{"agent", map[string]any{"prompt": "CALL-childrun"}}
	}}
	f.model.scripts["childrun"] = []step{
		func([]string) toolCall {
			signal()
			<-release
			return toolCall{"write", map[string]any{"file_path": "child.txt", "content": "output-of-childfile"}}
		},
		func([]string) toolCall { return toolCall{"view", map[string]any{"file_path": "child.txt"}} },
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cmd, stdout, stderr := f.command(t, ctx, "run", "--role", "smart", "--json", "--session", "t", "--timeout", "45s", "CALL-deleg")
	require.NoError(t, cmd.Start())
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	select {
	case <-held:
	case err := <-exited:
		t.Fatalf("the run ended before the child asked the model: %v\nstdout: %s\nstderr: %s", err, stdout, stderr)
	}
	// The run's driver marker is in the tree while the child works.
	f.inTree(t, "t", func(count func(string) int) {
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM session_drivers WHERE session_id = 't'`))
	})
	func() {
		conn, err := db.Connect(context.Background(), f.data)
		require.NoError(t, err)
		defer func() { require.NoError(t, db.ReleaseConn(conn)) }()
		require.Zero(t, counter(t, conn)(`SELECT COUNT(*) FROM session_drivers`))
	}()
	unblock()
	require.NoError(t, <-exited, "stdout: %s\nstderr: %s", stdout, stderr)
	require.Contains(t, stdout.String(), "output-of-childfile")

	f.requireNothingShared(t)
	f.inTree(t, "t", func(count func(string) int) {
		const child = `LIKE '%$$call-deleg-0'`
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM sessions WHERE parent_session_id = 't' AND id `+child))
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM session_agent_depth WHERE session_id `+child))
		require.Positive(t, count(`SELECT COUNT(*) FROM batch_nodes WHERE owner_session_id = 't' AND child_session_id `+child))
		require.Equal(t, 2, count(`SELECT COUNT(*) FROM batch_nodes WHERE node_id = root_id AND state = 'completed' AND owner_session_id `+child))
		require.Equal(t, 2, count(`SELECT COUNT(*) FROM messages WHERE role = 'tool' AND session_id `+child))
		require.Positive(t, count(`SELECT COUNT(*) FROM files WHERE session_id `+child))
		require.Positive(t, count(`SELECT COUNT(*) FROM read_files WHERE session_id `+child))
		require.Positive(t, count(`SELECT COUNT(*) FROM messages WHERE session_id = 't' AND role != 'assistant' AND parts LIKE '%output-of-childfile%'`))
		require.Zero(t, count(`SELECT COUNT(*) FROM session_drivers`))
	})
}

// logTree prints the tree rows of session for a failed test.
func (f *fixture) logTree(t *testing.T, session string) {
	t.Helper()
	ctx := context.Background()
	store, err := treestore.New(ctx, f.data, 1)
	require.NoError(t, err)
	defer func() { require.NoError(t, store.Close()) }()
	treeID, err := store.Resolve(ctx, session)
	require.NoError(t, err)
	conns, release, err := store.Lease(ctx, treeID)
	require.NoError(t, err)
	defer release()
	for _, table := range []string{"sessions", "messages", "batch_nodes"} {
		logRows(t, conns.Write, table)
	}
}

func logRows(t *testing.T, conn *sql.DB, table string) {
	t.Helper()
	rows, err := conn.QueryContext(context.Background(), "SELECT * FROM "+table)
	require.NoError(t, err)
	defer func() { require.NoError(t, rows.Close()) }()
	columns, err := rows.Columns()
	require.NoError(t, err)
	for rows.Next() {
		values, targets := make([]any, len(columns)), make([]any, len(columns))
		for i := range values {
			targets[i] = &values[i]
		}
		require.NoError(t, rows.Scan(targets...))
		var line strings.Builder
		for i, column := range columns {
			if value := fmt.Sprint(values[i]); value != "" && value != "0" && value != "<nil>" {
				fmt.Fprintf(&line, " %s=%.200s", column, value)
			}
		}
		t.Logf("%s:%s", table, line.String())
	}
	require.NoError(t, rows.Err())
}

// A parent stops its running child and then reads the child's transcript. Fails
// if agent_turn.go again refuses stop_agent or read_delegation_transcript for a
// tree session.
func TestStopAndReadChildInTreeSession(t *testing.T) {
	f := newFixture(t)
	held, release := make(chan struct{}), make(chan struct{})
	signal := sync.OnceFunc(func() { close(held) })
	unblock := sync.OnceFunc(func() { close(release) })
	// Runs before the model server closes.
	t.Cleanup(unblock)
	// The child stays busy in its model request: it has no run_command.
	f.model.scripts["kid"] = []step{func([]string) toolCall {
		signal()
		<-release
		return toolCall{"todos", map[string]any{}}
	}}
	f.model.scripts["halt"] = []step{
		func([]string) toolCall { return toolCall{"agent", map[string]any{"prompt": "CALL-kid"}} },
		func([]string) toolCall {
			select {
			case <-held:
			case <-time.After(30 * time.Second):
			}
			return toolCall{"inspect_agent", map[string]any{}}
		},
		func(r []string) toolCall {
			var child struct {
				ID string `json:"child_session_id"`
			}
			_ = json.NewDecoder(strings.NewReader(r[1])).Decode(&child)
			return toolCall{"stop_agent", map[string]any{"child_session_id": child.ID}}
		},
	}
	var mu sync.Mutex
	var asked []string
	begin := time.Now()
	f.model.hold = func(users string) bool {
		mu.Lock()
		defer mu.Unlock()
		asked = append(asked, fmt.Sprintf("%s %.300q", time.Since(begin).Round(time.Millisecond), users))
		return false
	}
	t.Cleanup(func() {
		if t.Failed() {
			mu.Lock()
			defer mu.Unlock()
			t.Logf("model requests:\n%s", strings.Join(asked, "\n"))
			f.logTree(t, "t")
		}
	})

	f.run(t, "t", "CALL-halt")

	results := f.model.results["halt"]
	require.Len(t, results, 3, "results: %q", results)
	require.Contains(t, results[2], "stopped. Its history is preserved", "results: %q", results)
	child := f.treeText(t, "t", `SELECT id FROM sessions WHERE parent_session_id = 't' AND id LIKE '%$$call-halt-0'`)
	f.model.tools["read"] = toolCall{"read_delegation_transcript", map[string]any{"session_id": child}}
	require.Contains(t, f.run(t, "t", "CALL-read"), "CALL-kid")

	f.requireNothingShared(t)
	f.inTree(t, "t", func(count func(string) int) {
		require.Zero(t, count(`SELECT COUNT(*) FROM batch_nodes WHERE state IN ('pending', 'starting', 'running', 'cancelling')`))
	})
}

// A sub-agent on a CLI provider (a stand-in for claude) works through rush's MCP
// bridge in the parent's tree. Fails without the BatchIngressTool case in
// policyLeafExecution (the call enters the batch twice), or if the bridge's leaf
// keeps its rows in the shared store.
func TestCLIProviderDelegationInTreeSession(t *testing.T) {
	f := cliStandInFixture(t)
	t.Cleanup(func() {
		if t.Failed() {
			f.logTree(t, "t")
		}
	})

	out := f.run(t, "t", "CALL-cli")

	require.Contains(t, out, "output-of-clifile")
	require.Contains(t, out, "output-of-clibash")
	written, err := os.ReadFile(filepath.Join(f.cwd, "cli.txt"))
	require.NoError(t, err)
	require.Equal(t, "output-of-clifile", string(written))
	f.requireNothingShared(t)
	f.inTree(t, "t", func(count func(string) int) {
		const child = `LIKE '%$$call-cli-0'`
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM sessions WHERE parent_session_id = 't' AND id `+child))
		require.Positive(t, count(`SELECT COUNT(*) FROM files WHERE session_id `+child))
		require.Positive(t, count(`SELECT COUNT(*) FROM batch_nodes WHERE state = 'completed' AND owner_session_id `+child))
	})
}

// The same run with the child in the shared store. Fails as the tree test does
// without the BatchIngressTool case in policyLeafExecution.
func TestCLIProviderDelegationInSharedSession(t *testing.T) {
	f := cliStandInFixture(t)
	f.configure(t, `"layout":"per_tree"`, `"layout":"single"`)

	out := f.run(t, "t", "CALL-cli")

	require.Contains(t, out, "output-of-clifile")
	require.Contains(t, out, "output-of-clibash")
}

func cliStandInFixture(t *testing.T) *fixture {
	t.Helper()
	f := newFixture(t)
	dir := t.TempDir()
	name := "claude"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	source, err := os.Open(f.model.exe)
	require.NoError(t, err)
	defer source.Close()
	target, err := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_WRONLY, 0o700)
	require.NoError(t, err)
	_, err = io.Copy(target, source)
	require.NoError(t, err)
	require.NoError(t, target.Close())
	f.configure(t, `"worker":{"provider":"local","model":"probe"}`, `"worker":{"provider":"local-cli","model":"`+standInModel+`"}`)
	f.env = append(f.env, standInEnv+"=1", "PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	f.model.scripts["cli"] = []step{func([]string) toolCall {
		return toolCall{"agent", map[string]any{"prompt": "CALL-standin"}}
	}}

	return f
}
