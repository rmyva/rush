package treee2etest

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A tree session runs run_command, twice. Fails if RefuseTreeTools refuses
// run_command, if the batch store is not Routed, or if the step finish bypasses
// the tree.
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
