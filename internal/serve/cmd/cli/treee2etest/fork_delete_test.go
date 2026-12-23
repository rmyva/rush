package treee2etest

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/stretchr/testify/require"
)

// A fork of a tree session is a tree session of its own with the full history.
// Fails if routed.ForkSessionTx refuses a tree source, or writes the fork to
// the shared store.
func TestForkOfTreeSessionKeepsHistory(t *testing.T) {
	f := newFixture(t)
	f.run(t, "moved", "FIRST-TEXT")
	f.run(t, "moved", "SECOND-TEXT")

	f.rush(t, "sessions", "fork", "moved", "--session", "copy")

	shown := f.rush(t, "sessions", "show", "copy", "--with-messages")
	require.Contains(t, shown, "FIRST-TEXT")
	require.Contains(t, shown, "SECOND-TEXT")
	var source int
	f.inTree(t, "moved", func(count func(string) int) {
		source = count(`SELECT COUNT(*) FROM messages WHERE session_id = 'moved'`)
	})
	f.inTree(t, "copy", func(count func(string) int) {
		require.Equal(t, source, count(`SELECT COUNT(*) FROM messages WHERE session_id = 'copy'`))
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM sessions`), "the fork has its own tree")
	})
	require.Len(t, f.treeDatabases(t), 2)
	f.run(t, "copy", "THIRD-TEXT")
	require.NotContains(t, f.rush(t, "sessions", "show", "moved", "--with-messages"), "THIRD-TEXT")

	// Fails if requireUnused is dropped: the id of a live tree moves.
	f.rush(t, "sessions", "fork", "moved", "--session", "kid", "--child", "--at", "1")
	f.requireFailure(t, "sessions", "fork", "moved", "--session", "kid")
	f.inTree(t, "moved", func(count func(string) int) {
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM messages WHERE session_id = 'kid'`))
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM sessions WHERE id = 'kid' AND parent_session_id = 'moved'`))
	})
	f.requireNothingShared(t)
}

// delete removes the session, its queued work, registry entries and, with the
// last session, the tree folder. Fails if routed.DeleteTreeGuarded refuses a
// tree session, skips deleteSharedRows or never calls DropTrees.
func TestDeleteOfTreeSession(t *testing.T) {
	f := newFixture(t)
	f.run(t, "moved", "FIRST-TEXT")
	f.rush(t, "sessions", "fork", "moved", "--session", "kid", "--child")
	f.rush(t, "sessions", "inject", "moved", "-m", "PENDING-TEXT")
	prompt := filepath.Join(t.TempDir(), "prompt.txt")
	require.NoError(t, os.WriteFile(prompt, []byte("QUEUED-TEXT"), 0o600))
	f.rush(t, "queue", "add", "--session", "moved", "--prompt-file", prompt)
	require.Equal(t, 1, f.sharedCount(t, `SELECT COUNT(*) FROM queue_tasks`))

	// A child goes alone. Fails if CommitDelete ignores empty.
	f.rush(t, "sessions", "delete", "kid")
	f.requireFailure(t, "sessions", "show", "kid")
	require.Len(t, f.treeDatabases(t), 1)
	require.Equal(t, 1, f.sharedCount(t, `SELECT COUNT(*) FROM queue_tasks`))

	f.rush(t, "sessions", "delete", "moved")

	f.requireFailure(t, "sessions", "show", "moved")
	require.Zero(t, f.sharedCount(t, `SELECT COUNT(*) FROM queue_tasks`))
	require.Empty(t, f.treeDatabases(t))
	f.requireUnregistered(t, "moved")

	f.run(t, "moved", "AGAIN-TEXT")
	require.NotContains(t, f.rush(t, "sessions", "show", "moved", "--with-messages"), "FIRST-TEXT")
}

// Another process holds the tree open: the rows go at once, the folder at the
// latest with the next command after it lets go (Windows cannot remove it
// before). Fails if a failed removal forgets the tree_drops row.
func TestDeleteWhileTreeIsOpen(t *testing.T) {
	f := newFixture(t)
	f.run(t, "moved", "FIRST-TEXT")
	ctx := context.Background()
	store, err := treestore.New(ctx, f.data, 1)
	require.NoError(t, err)
	treeID, err := store.Resolve(ctx, "moved")
	require.NoError(t, err)
	_, err = store.Open(ctx, treeID)
	require.NoError(t, err)
	closed := false
	closeStore := func() {
		if !closed {
			closed = true
			require.NoError(t, store.Release(treeID))
			require.NoError(t, store.Close())
		}
	}
	t.Cleanup(closeStore)

	f.rush(t, "sessions", "delete", "moved")
	f.requireFailure(t, "sessions", "show", "moved")

	closeStore()
	f.run(t, "other", "NEXT-TEXT")
	require.Len(t, f.treeDatabases(t), 1)
}

// ageTree runs an update on the tree database of the session.
func (f *fixture) ageTree(t *testing.T, session, query string) {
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
	_, err = conns.Write.ExecContext(ctx, query)
	require.NoError(t, err)
}

func (f *fixture) requireFailure(t *testing.T, args ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cmd, stdout, stderr := f.command(t, ctx, args...)
	require.Error(t, cmd.Run(), "stdout: %s\nstderr: %s", stdout, stderr)
}

func (f *fixture) treeDatabases(t *testing.T) []string {
	t.Helper()
	found, err := filepath.Glob(filepath.Join(f.data, "trees", "*", "tree.db"))
	require.NoError(t, err)
	return found
}

func (f *fixture) sharedCount(t *testing.T, query string) int {
	t.Helper()
	conn, err := db.Connect(context.Background(), f.data)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.ReleaseConn(conn)) }()
	return counter(t, conn)(query)
}

func (f *fixture) requireUnregistered(t *testing.T, session string) {
	t.Helper()
	ctx := context.Background()
	store, err := treestore.New(ctx, f.data, 1)
	require.NoError(t, err)
	defer func() { require.NoError(t, store.Close()) }()
	_, err = store.Resolve(ctx, session)
	require.ErrorIs(t, err, treestore.ErrUnknownSession)
}
