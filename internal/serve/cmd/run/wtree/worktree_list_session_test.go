// Command-level tests for the `rush worktree list` SESSION column when a
// session with a CUSTOM id (not the worktree slug) has recorded the
// worktree as its workspace_root and holds its lock — in the shared main
// store AND in the isolated agent-dbs store (`--isolated-store` runs).
// Each test names the product regression its Revert-check catches.
package wtree

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	sessionlock "github.com/PHPCraftdream/rush/internal/session/proc/sessionlock"
	"github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/db/migrater"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/stretchr/testify/require"
)

// wtWaitRemove removes dir with a retry loop: SQLite -wal/-shm sidecar
// handles from the read-only observer can outlive a closed pool briefly
// on Windows, so TempDir's strict cleanup would race them.
func wtWaitRemove(t *testing.T, dir string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if err := os.RemoveAll(dir); err == nil {
			return
		}
		if time.Now().After(deadline) {
			_ = os.RemoveAll(dir)
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// wtSeedSession inserts one top-level session row (with a recorded
// workspace_root) into a real store created via the store package's
// writer-init connect, closed before any probe runs.
func wtSeedSession(t *testing.T, dataDir, id, workspaceRoot string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(dataDir, 0o755))
	conn, err := db.Connect(context.Background(), dataDir)
	require.NoError(t, err)
	now := time.Now().Unix()
	_, err = conn.ExecContext(context.Background(),
		`INSERT INTO sessions (id, title, created_at, updated_at, ended_reason, workspace_root) VALUES (?, ?, ?, ?, ?, ?)`,
		id, "seeded", now-10, now, "", workspaceRoot)
	require.NoError(t, err)
	require.NoError(t, db.ReleaseConn(conn))
	_ = db.Release(dataDir)
}

func TestWorktreeListShowsSessionForCustomSessionInIsolatedStore(t *testing.T) {
	// Revert-check: drop the isolated-store recorded-session probe
	// (sessions whose row in <main>/.rush/agent-dbs/<id>/.rush names this
	// worktree as workspace_root) and an `--isolated-store` run with a
	// CUSTOM session id (name != slug) becomes invisible: list reports
	// "-" in SESSION and KILL while `sessions list --all-stores` shows
	// the session running. This is the exact reporter repro: slug
	// numeric-fkauthl4a-2210, session numeric-fkauthl4a-2210-1.
	main := makeWorktreeTestRepo(t)
	t.Cleanup(func() { wtWaitRemove(t, filepath.Dir(main)) })
	wtTestGitRun(t, main, "config", "core.autocrlf", "false")
	slug := "numeric-fkauthl4a-2210"
	lane := wtAddWorktree(t, main, slug)
	sessionID := "numeric-fkauthl4a-2210-1"

	isoData := IsolatedWorktreeStorePath(main, sessionID)
	wtSeedSession(t, isoData, sessionID, lane)
	lock, err := sessionlock.TryAcquireSessionLock(isoData, sessionID)
	require.NoError(t, err)
	t.Cleanup(func() { _ = lock.Release() })

	wtMergeMu.Lock()
	require.Equal(t, sessionID, wtListSessionColumn(t, main, slug))
	fields := wtListRowForSlug(t, main, slug)
	kill := strings.Join(fields[3:], " ")
	require.Contains(t, kill, "rush sessions kill "+sessionID+" --data-dir "+isoData,
		"KILL column must carry the isolated store's --data-dir kill command")
	wtMergeMu.Unlock()

	require.NoError(t, lock.Release())
	wtMergeMu.Lock()
	defer wtMergeMu.Unlock()
	require.Equal(t, "-", wtListSessionColumn(t, main, slug),
		"after the lock is released the session is not listed")
}

func TestWorktreeListShowsSessionForCustomSessionInSharedStore(t *testing.T) {
	// Revert-check: drop the shared-main recorded-session probe and a run
	// with a custom session id locked in <main>/.rush becomes invisible.
	main := makeWorktreeTestRepo(t)
	t.Cleanup(func() { wtWaitRemove(t, filepath.Dir(main)) })
	wtTestGitRun(t, main, "config", "core.autocrlf", "false")
	lane := wtAddWorktree(t, main, "task-a")

	mainData := filepath.Join(main, ".rush")
	wtSeedSession(t, mainData, "other-sess", lane)
	lock, err := sessionlock.TryAcquireSessionLock(mainData, "other-sess")
	require.NoError(t, err)
	t.Cleanup(func() { _ = lock.Release() })

	wtMergeMu.Lock()
	require.Equal(t, "other-sess", wtListSessionColumn(t, main, "task-a"))
	fields := wtListRowForSlug(t, main, "task-a")
	kill := strings.Join(fields[3:], " ")
	require.True(t, strings.HasPrefix(kill, "rush sessions kill other-sess"),
		"KILL column should name the bare kill command, got %q", kill)
	require.NotContains(t, kill, "--data-dir")
	wtMergeMu.Unlock()

	require.NoError(t, lock.Release())
	wtMergeMu.Lock()
	defer wtMergeMu.Unlock()
	require.Equal(t, "-", wtListSessionColumn(t, main, "task-a"),
		"after the lock is released the session is not listed")
}

// Revert-check: attempt the lock of every recorded session and the observer
// writes lock files for finished sessions and erases a crashed one's record.
func TestWorktreeListLeavesFinishedSessionLocksAlone(t *testing.T) {
	main := makeWorktreeTestRepo(t)
	t.Cleanup(func() { wtWaitRemove(t, filepath.Dir(main)) })
	lane := wtAddWorktree(t, main, "task-a")
	mainData := filepath.Join(main, ".rush")
	wtSeedSession(t, mainData, "finished-sess", lane)
	wtSeedSession(t, mainData, "crashed-sess", lane)
	crashed := sessionlock.SessionLockPath(mainData, "crashed-sess")
	require.NoError(t, os.MkdirAll(filepath.Dir(crashed), 0o755))
	require.NoError(t, os.WriteFile(crashed, nil, 0o600))
	require.NoError(t, os.WriteFile(sessionlock.PIDSidecarPath(crashed), []byte("999999999\n"), 0o600))

	wtMergeMu.Lock()
	defer wtMergeMu.Unlock()
	require.Equal(t, "-", wtListSessionColumn(t, main, "task-a"))
	require.NoFileExists(t, sessionlock.SessionLockPath(mainData, "finished-sess"))
	record, err := os.ReadFile(sessionlock.PIDSidecarPath(crashed))
	require.NoError(t, err)
	require.Equal(t, "999999999\n", string(record))
}

// Revert-check: swallow the timeout and a slow store hides a live session.
func TestRecordedSessionsReportsAnUnfinishedRead(t *testing.T) {
	t.Parallel()
	dataDir := filepath.Join(t.TempDir(), ".rush")
	t.Cleanup(func() { wtWaitRemove(t, dataDir) })
	wtSeedSession(t, dataDir, "s", "/lane")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := recordedSessions(ctx, dataDir)
	require.ErrorIs(t, err, context.Canceled)
	found, err := recordedSessions(t.Context(), dataDir)
	require.NoError(t, err)
	require.Equal(t, []recordedSession{{id: "s", root: "/lane"}}, found)
}

// Between turns a run holds no session lock, only its driver marker, while its
// sub-agent holds one. Revert-check: ignore the marker and the lane reads idle;
// list child sessions and SESSION names the sub-agent.
func TestWorktreeListShowsTheRunBetweenTurnsNotItsSubAgent(t *testing.T) {
	main := makeWorktreeTestRepo(t)
	t.Cleanup(func() { wtWaitRemove(t, filepath.Dir(main)) })
	lane := wtAddWorktree(t, main, "task-a")
	mainData := filepath.Join(main, ".rush")
	wtSeedSession(t, mainData, "z-run", lane)
	wtSeedSession(t, mainData, "a-child", lane)
	conn, err := db.Connect(t.Context(), mainData)
	require.NoError(t, err)
	_, err = conn.ExecContext(t.Context(), `UPDATE sessions SET parent_session_id = 'z-run' WHERE id = 'a-child'`)
	require.NoError(t, err)
	host := sessionhosts.NewHostStore(conn, mainData, os.Getpid(), "test")
	require.NoError(t, host.ClaimSessionDriver(t.Context(), "z-run"))
	child, err := sessionlock.TryAcquireSessionLock(mainData, "a-child")
	require.NoError(t, err)

	wtMergeMu.Lock()
	defer wtMergeMu.Unlock()
	require.Equal(t, "z-run", wtListSessionColumn(t, main, "task-a"))

	// `worktree commit` shares the check: no commit under a running lane.
	require.NoError(t, os.WriteFile(filepath.Join(lane, "new.txt"), []byte("x\n"), 0o644))
	tree := NewWorktreeCmd()
	tree.PersistentFlags().String("cwd", "", "")
	tree.SilenceUsage, tree.SilenceErrors = true, true
	tree.SetArgs([]string{"commit", "task-a", "--cwd", main, "--all", "-m", "x"})
	require.ErrorContains(t, tree.ExecuteContext(t.Context()), "live run: session z-run")

	require.NoError(t, host.ReleaseSessionDriver(t.Context(), "z-run"))
	require.Equal(t, "-", wtListSessionColumn(t, main, "task-a"), "a released driver ends the run")
	require.NoError(t, child.Release())
	require.NoError(t, host.Close(t.Context()))
	require.NoError(t, db.ReleaseConn(conn))
	_ = db.Release(mainData)
}

// wtSeedTreeSession puts one top-level session in its tree database only.
func wtSeedTreeSession(t *testing.T, dataDir, id, workspaceRoot string) {
	t.Helper()
	ctx := context.Background()
	store, err := treestore.New(ctx, dataDir, 1)
	require.NoError(t, err)
	defer func() { require.NoError(t, store.Close()) }()
	require.NoError(t, store.Create(ctx, id))
	conns, err := store.Open(ctx, id)
	require.NoError(t, err)
	defer func() { require.NoError(t, store.Release(id)) }()
	now := time.Now().Unix()
	_, err = conns.Write.ExecContext(ctx,
		`INSERT INTO sessions (id, title, created_at, updated_at, ended_reason, workspace_root) VALUES (?, ?, ?, ?, ?, ?)`,
		id, "seeded", now-10, now, "", workspaceRoot)
	require.NoError(t, err)
	registry, err := migrater.OpenWriter(ctx, filepath.Join(dataDir, "trees", "tree_registry.db"))
	require.NoError(t, err)
	defer func() { require.NoError(t, registry.Close()) }()
	_, err = registry.ExecContext(ctx, `UPDATE trees SET residency = ? WHERE tree_id = ?`, treestore.ResidencyTree, id)
	require.NoError(t, err)
}

// The check made before a worktree is removed sees a live run whose session is
// in a tree. Revert-check: drop treeRecordedSessions from recordedSessions.
func TestWorktreeLiveCheckSeesATreeSession(t *testing.T) {
	t.Setenv(treestore.SwitchEnv, "1")
	main := makeWorktreeTestRepo(t)
	t.Cleanup(func() { wtWaitRemove(t, filepath.Dir(main)) })
	lane := wtAddWorktree(t, main, "task-a")
	mainData := filepath.Join(main, ".rush")
	// The shared store exists, as it does beside any tree.
	wtSeedSession(t, mainData, "finished-sess", lane)
	wtSeedTreeSession(t, mainData, "tree-sess", lane)
	lock, err := sessionlock.TryAcquireSessionLock(mainData, "tree-sess")
	require.NoError(t, err)
	t.Cleanup(func() { _ = lock.Release() })

	wtMergeMu.Lock()
	defer wtMergeMu.Unlock()
	live, err := worktreeLiveSession(t.Context(), lane, main)
	require.NoError(t, err)
	require.Equal(t, "tree-sess", live.SessionID)

	// Revert-check: swallow the ReadTrees error and a broken tree reads idle.
	trees, err := filepath.Glob(filepath.Join(mainData, "trees", "*", "tree.db"))
	require.NoError(t, err)
	require.Len(t, trees, 1)
	for _, side := range []string{"-wal", "-shm"} {
		if err := os.Remove(trees[0] + side); !os.IsNotExist(err) {
			require.NoError(t, err)
		}
	}
	require.NoError(t, os.WriteFile(trees[0], []byte(strings.Repeat("not a database\n", 512)), 0o600))
	_, err = worktreeLiveSession(t.Context(), lane, main)
	require.ErrorContains(t, err, "tree-sess")
}
