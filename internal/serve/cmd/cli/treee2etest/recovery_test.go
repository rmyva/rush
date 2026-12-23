package treee2etest

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/stretchr/testify/require"
)

// A batch of a killed run is interrupted in its tree by the next rush of any
// session, and only once its host is known to be dead. Fails without the
// EachTreeWriterAfter recovery walk in BatchMaintenancePass (the nodes stay
// live); if that walk's probe answers dead for every host (the live run's nodes
// are interrupted); or if it answers dead on a probe error (the unprobeable
// host's nodes are).
func TestKilledRunBatchIsRecoveredInTree(t *testing.T) {
	f := newFixture(t)
	dir := t.TempDir()
	started, release := filepath.Join(dir, "started"), filepath.Join(dir, "release")
	f.model.scripts["live"] = []step{func([]string) toolCall {
		return batchRun(f.program("outlast", started, release))
	}}
	held, unblock := make(chan struct{}, 1), make(chan struct{})
	var requests int // guarded by f.model.mu
	f.model.hold = func(users string) bool {
		if !strings.Contains(users, "CALL-live") {
			return false
		}
		f.model.mu.Lock()
		requests++
		second := requests == 2
		f.model.mu.Unlock()
		if !second {
			return false
		}
		held <- struct{}{}
		<-unblock
		return true
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	t.Cleanup(cancel)
	cmd, stdout, stderr := f.command(t, ctx, "run", "--role", "smart", "--json", "--session", "moved", "--timeout", "60s", "CALL-live")
	require.NoError(t, cmd.Start())
	exited := make(chan struct{})
	go func() { _ = cmd.Wait(); close(exited) }()
	// Runs before the server's Close, which waits for held requests.
	t.Cleanup(func() {
		close(unblock)
		_ = os.WriteFile(release, nil, 0o600)
		_ = cmd.Process.Kill()
		<-exited
		time.Sleep(500 * time.Millisecond)
	})
	select {
	case <-held:
	case <-exited:
		t.Fatalf("run exited before batch_run answered: %s\n%s", stdout, stderr)
	case <-time.After(30 * time.Second):
		t.Fatal("no request after batch_run")
	}
	require.Eventually(t, func() bool {
		_, err := os.Stat(started)
		return err == nil
	}, 20*time.Second, 50*time.Millisecond, "the program did not start")

	const (
		live        = `SELECT COUNT(*) FROM batch_nodes WHERE state IN ('pending', 'starting', 'running', 'cancelling')`
		interrupted = `SELECT COUNT(*) FROM batch_nodes WHERE state = 'interrupted'`
	)
	untouched := func() {
		t.Helper()
		f.inTree(t, "moved", func(count func(string) int) {
			require.Equal(t, 2, count(live))
			require.Zero(t, count(interrupted))
		})
	}
	f.run(t, "peer", "PEER-TEXT")
	untouched()

	require.NoError(t, cmd.Process.Kill())
	<-exited

	// A directory in place of the lock file: the host's state cannot be told.
	host := f.treeText(t, "moved", `SELECT DISTINCT host_id FROM batch_nodes`)
	lock := sessionhosts.HostLockPath(f.data, host)
	if err := os.Remove(lock); !os.IsNotExist(err) {
		require.NoError(t, err)
	}
	require.NoError(t, os.Mkdir(lock, 0o700))
	f.run(t, "unsure", "UNSURE-TEXT")
	untouched()

	require.NoError(t, os.Remove(lock))
	f.run(t, "later", "LATER-TEXT")
	f.inTree(t, "moved", func(count func(string) int) {
		require.Zero(t, count(live))
		require.Equal(t, 2, count(interrupted))
	})
	f.requireNothingShared(t)
}

// treeText reads one text value from the tree database of the session.
func (f *fixture) treeText(t *testing.T, session, query string) (out string) {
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
	require.NoError(t, conns.Write.QueryRowContext(ctx, query).Scan(&out), query)
	return out
}
