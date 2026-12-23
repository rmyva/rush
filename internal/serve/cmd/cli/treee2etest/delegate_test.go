package treee2etest

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

// A tree session delegates; the child writes and reads a file in the parent's
// tree and the report reaches the parent. Fails if RefuseTreeTools refuses
// agent, CreateTaskSessionWithAgentDepth is refused, BatchBindChildSession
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
