package treee2etest

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/stretchr/testify/require"
)

const (
	injectedText = "INJECTED-TEXT"
	nextText     = "NEXT-PROMPT"
)

// An interrupt inject of a tree session goes through the tree's run queue; a
// run killed while executing it is replayed once by the next run. Fails if
// routed.LeaseRunQueueEntry or CleanupExpiredLeases stays on the shared store,
// or doInject still refuses --interrupt.
func TestInterruptInjectSurvivesKillInTreeSession(t *testing.T) {
	f := newFixture(t)
	firstHeld, injectedHeld := make(chan struct{}, 1), make(chan struct{}, 1)
	release := make(chan struct{})
	var injected int // guarded by f.model.mu
	f.model.hold = func(users string) bool {
		switch {
		case strings.Contains(users, nextText):
			return false
		case strings.Contains(users, injectedText):
			f.model.mu.Lock()
			injected++
			n := injected
			f.model.mu.Unlock()
			if n > 1 {
				return false
			}
			injectedHeld <- struct{}{}
		case strings.Contains(users, "CALL-first"):
			select {
			case firstHeld <- struct{}{}:
			default:
			}
		default:
			return false
		}
		<-release
		return true
	}
	injectedRequests := func() int {
		f.model.mu.Lock()
		defer f.model.mu.Unlock()
		return injected
	}

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	cmd, stdout, stderr := f.command(t, ctx, "run", "--role", "smart", "--json", "--session", "moved", "--timeout", "60s", "CALL-first")
	require.NoError(t, cmd.Start())
	exited := make(chan struct{})
	go func() { _ = cmd.Wait(); close(exited) }()
	// Runs before the server's Close, which waits for held requests.
	t.Cleanup(func() {
		close(release)
		_ = cmd.Process.Kill()
		<-exited
		time.Sleep(500 * time.Millisecond)
	})
	wait := func(held <-chan struct{}, what string) {
		t.Helper()
		select {
		case <-held:
		case <-exited:
			t.Fatalf("run exited before %s: %s\n%s", what, stdout, stderr)
		case <-time.After(30 * time.Second):
			t.Fatalf("no %s", what)
		}
	}
	wait(firstHeld, "the first request")
	f.rush(t, "sessions", "inject", "moved", "-m", injectedText, "--interrupt")
	wait(injectedHeld, "the interrupting request")

	f.inTree(t, "moved", func(count func(string) int) {
		require.Equal(t, 1, count(liveQueueRows))
	})
	require.Equal(t, []string{"moved"}, f.queuePointers(t))
	f.requireNoSharedQueue(t)
	require.NoError(t, cmd.Process.Kill())
	<-exited

	// Outlives the run queue lease (30s).
	time.Sleep(32 * time.Second)
	f.run(t, "moved", nextText)

	require.Equal(t, 2, injectedRequests(), "the killed call is replayed once")
	f.inTree(t, "moved", func(count func(string) int) {
		require.Zero(t, count(liveQueueRows))
	})
	require.Empty(t, f.queuePointers(t))

	f.run(t, "moved", nextText)
	require.Equal(t, 2, injectedRequests())
	f.requireNothingShared(t)
	f.requireNoSharedQueue(t)
}

const liveQueueRows = `SELECT COUNT(*) FROM session_run_queue WHERE status IN ('pending', 'leased')`

func (f *fixture) queuePointers(t *testing.T) []string {
	t.Helper()
	ctx := context.Background()
	store, err := treestore.New(ctx, f.data, 1)
	require.NoError(t, err)
	defer func() { require.NoError(t, store.Close()) }()
	trees, err := store.WorkTrees(ctx, treestore.WorkQueue)
	require.NoError(t, err)
	return trees
}

func (f *fixture) requireNoSharedQueue(t *testing.T) {
	t.Helper()
	conn, err := db.Connect(context.Background(), f.data)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.ReleaseConn(conn)) }()
	count := counter(t, conn)
	require.Zero(t, count(`SELECT COUNT(*) FROM session_run_queue`))
	require.Zero(t, count(`SELECT COUNT(*) FROM orphan_call_outbox`))
	require.Zero(t, count(`SELECT COUNT(*) FROM pending_injects`))
}
