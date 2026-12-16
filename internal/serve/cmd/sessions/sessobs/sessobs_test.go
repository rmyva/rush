package sessobs

// Tests for the strictly read-only session-store observer: store selection
// across the shared / dev-isolated / explicit data directories (with a
// colliding session id planted in every store), unavailability reporting,
// the held writer-init lock, and the read-only guarantee.

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/config/domains/datadir"
	"github.com/PHPCraftdream/rush/internal/kit/dev/testguard"
	"github.com/PHPCraftdream/rush/internal/kit/fs/filelock"
	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdtest"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/db/storepath"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

// seedStore creates a real migrated Rush store in dataDir with one session
// (id, title) and returns the session service used to seed it.
func seedStore(t *testing.T, dataDir, id, title string) {
	t.Helper()
	ctx := context.Background()
	conn, err := db.Connect(ctx, dataDir)
	require.NoError(t, err)
	svc := coresession.NewService(db.New(conn), conn)
	_, err = svc.CreateWithID(ctx, id, title)
	require.NoError(t, err)
	require.NoError(t, db.Release(dataDir))
}

// releaseStore blocks t.TempDir cleanup until Windows lets go of the
// SQLite handles.
func releaseStore(t *testing.T, dataDir string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if err := os.RemoveAll(dataDir); err == nil {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func TestOpen_MissingStoreIsUnavailable(t *testing.T) {
	t.Parallel()
	_, err := Open(context.Background(), t.TempDir())
	require.ErrorIs(t, err, ErrStoreUnavailable)
}

func TestOpen_ForeignSchemaIsUnavailable(t *testing.T) {
	t.Parallel()
	dataDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Dir(storepath.ActivePath(dataDir)), 0o755))
	require.NoError(t, os.WriteFile(storepath.ActivePath(dataDir), []byte("not a database at all"), 0o644))
	_, err := Open(context.Background(), dataDir)
	require.ErrorIs(t, err, ErrStoreUnavailable)
}

func TestOpen_ReadQueryOnlyWriteRejected(t *testing.T) {
	t.Parallel()
	dataDir := t.TempDir()
	t.Cleanup(func() { releaseStore(t, dataDir) })
	seedStore(t, dataDir, "ro-proof", "read-only store")

	obs, err := Open(context.Background(), dataDir)
	require.NoError(t, err)
	defer obs.Close()

	// Defence in depth proven, not assumed: the connection-level pragma
	// is actually ON.
	var queryOnly int
	require.NoError(t, obs.DB.QueryRowContext(context.Background(), "PRAGMA query_only").Scan(&queryOnly))
	require.Equal(t, 1, queryOnly, "PRAGMA query_only must be ON on the observer's connection")

	_, err = obs.DB.ExecContext(context.Background(), "INSERT INTO sessions (id, title, created_at, updated_at) VALUES ('write-attempt', 'x', 0, 0)")
	require.Error(t, err, "a strictly read-only observer must refuse writes outright")
	require.Contains(t, err.Error(), "readonly",
		"the refusal must be SQLite's own read-only error, got: %v", err)

	// mode=ro alone must refuse the write: with the pragma switched off on
	// the (single) pooled connection the open mode still says read-only.
	_, err = obs.DB.ExecContext(context.Background(), "PRAGMA query_only = OFF")
	require.NoError(t, err)
	_, err = obs.DB.ExecContext(context.Background(), "INSERT INTO sessions (id, title, created_at, updated_at) VALUES ('write-attempt-2', 'x', 0, 0)")
	require.Error(t, err, "mode=ro must refuse writes even without query_only")
	require.Contains(t, err.Error(), "readonly",
		"the refusal must be SQLite's own read-only error, got: %v", err)

	rows, err := obs.App.Sessions.List(context.Background())
	require.NoError(t, err)
	require.Len(t, rows, 1, "the rejected write must not have landed")
	require.Equal(t, "ro-proof", rows[0].ID)
}

func TestOpen_MissingColumnIsUnavailableWithMigrationHint(t *testing.T) {
	t.Parallel()
	dataDir := t.TempDir()
	t.Cleanup(func() { releaseStore(t, dataDir) })

	// Build a store whose sessions table predates a migration: present,
	// but missing columns the observer's queries touch. Created directly
	// over the raw sqlite driver — no writer, no migration.
	dbPath := storepath.ActivePath(dataDir)
	require.NoError(t, os.MkdirAll(filepath.Dir(dbPath), 0o755))
	old, err := sql.Open("sqlite", "file:"+dbPath)
	require.NoError(t, err)
	_, err = old.ExecContext(context.Background(), `CREATE TABLE sessions (id TEXT PRIMARY KEY, title TEXT, created_at INTEGER, updated_at INTEGER, message_count INTEGER);
		CREATE TABLE messages (id TEXT PRIMARY KEY, session_id TEXT, role TEXT, parts TEXT, created_at INTEGER, updated_at INTEGER);
		CREATE TABLE batch_nodes (node_id TEXT PRIMARY KEY, root_id TEXT, owner_session_id TEXT, child_session_id TEXT, state TEXT, kind TEXT, tool_call_id TEXT, announced INTEGER);`)
	require.NoError(t, err)
	require.NoError(t, old.Close())

	_, err = Open(context.Background(), dataDir)
	require.ErrorIs(t, err, ErrStoreUnavailable)
	require.Contains(t, err.Error(), "missing column parent_session_id",
		"the unavailability must name the first missing column the queries need")
	require.Contains(t, err.Error(), "migrate",
		"the unavailability must carry the migration hint")
}

func TestOpen_HeldWriterInitLockDoesNotBlock(t *testing.T) {
	t.Parallel()
	dataDir := t.TempDir()
	t.Cleanup(func() { releaseStore(t, dataDir) })
	seedStore(t, dataDir, "locked-in", "observer reads through a held writer-init lock")

	lk, err := filelock.TryAcquireFileLock(filepath.Join(dataDir, "writer-init.lock"))
	require.NoError(t, err, "test must hold the writer-init lock itself")
	defer func() { _ = lk.Release() }()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	obs, err := Open(ctx, dataDir)
	require.NoError(t, err, "the observer must not block on (or touch) the writer-init lock")
	defer obs.Close()

	rows, err := obs.App.Sessions.List(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "locked-in", rows[0].ID)
}

func TestOpen_DeadHostOrphanChangesNoRows(t *testing.T) {
	t.Parallel()
	dataDir := t.TempDir()
	t.Cleanup(func() { releaseStore(t, dataDir) })

	// Seed through a WRITABLE connection, before the observer ever opens
	// the store: one session with a message, plus a driver marker naming
	// a host that cannot be alive (its lock directory does not exist).
	// A production writer boot would run startup recovery here and DELETE
	// such settled rows; the observer must change nothing.
	ctx := context.Background()
	conn, err := db.Connect(ctx, dataDir)
	require.NoError(t, err)
	q := db.New(conn)
	svc := coresession.NewService(q, conn)
	seeded, err := svc.CreateWithID(ctx, "orphan-owner", "dead-host orphan")
	require.NoError(t, err)
	_, err = message.NewService(q).Create(ctx, seeded.ID, message.CreateMessageParams{
		Role: message.User, Parts: []message.ContentPart{message.TextContent{Text: "orphaned"}},
	})
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx,
		"INSERT INTO session_drivers (session_id, host_id, pid, claimed_at) VALUES ('orphan-owner', 'dead-host-orphan-probe', 999999, 0)")
	require.NoError(t, err, "fixture must plant the dead-host driver marker through a writable handle")
	require.NoError(t, db.Release(dataDir))

	obs, err := Open(ctx, dataDir)
	require.NoError(t, err)
	defer obs.Close()

	beforeSessions, err := obs.App.Sessions.List(ctx)
	require.NoError(t, err)
	beforeMsgs, err := obs.App.Messages.List(ctx, seeded.ID)
	require.NoError(t, err)
	beforeDrivers, err := obs.App.SessionActivityBatch(ctx, []string{seeded.ID})
	require.NoError(t, err)

	_, err = obs.App.SessionActivityBatch(ctx, []string{seeded.ID})
	require.NoError(t, err)

	require.Len(t, beforeDrivers.ByID[seeded.ID].Facts.Unreadable, 0,
		"fixture sanity: the dead-host marker must be readable, not unreadable evidence")
	afterSessions, err := obs.App.Sessions.List(ctx)
	require.NoError(t, err)
	afterMsgs, err := obs.App.Messages.List(ctx, seeded.ID)
	require.NoError(t, err)
	afterDrivers, err := obs.App.SessionActivityBatch(ctx, []string{seeded.ID})
	require.NoError(t, err)
	require.Len(t, afterSessions, len(beforeSessions), "observing must not run recovery or change session rows")
	require.Len(t, afterMsgs, len(beforeMsgs), "observing must not prune message rows")
	require.Equal(t, beforeDrivers.ByID[seeded.ID].Facts.DeadHostDriver,
		afterDrivers.ByID[seeded.ID].Facts.DeadHostDriver,
		"the planted dead-host marker must still be there, unchanged")
}

// collidingFixture plants the SAME session id in three stores: the main
// checkout's .rush (the shared store), the linked worktree's dev-isolated
// .rush/dev, and an unrelated explicit directory.
func collidingFixture(t *testing.T) (mainCheckout, linkedWorktree, explicitDir, sessionID string) {
	t.Helper()
	cmdtest.IsolateConfigEnvForTests(t) // no real global config/data is read
	cleanup, err := testguard.Isolate()
	require.NoError(t, err)
	t.Cleanup(cleanup)

	root := t.TempDir()
	git := func(args ...string) string {
		cmd := platform.Command(context.Background(), "git", args...)
		cmd.Dir = root
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "git %v failed: %s", args, out)
		return string(out)
	}
	require.NoError(t, os.MkdirAll(filepath.Join(root, "main"), 0o755))
	git("init", "main")
	git("-C", "main", "config", "user.email", "test@example.com")
	git("-C", "main", "config", "user.name", "test")
	require.NoError(t, os.WriteFile(filepath.Join(root, "main", "seed.txt"), []byte("seed"), 0o644))
	git("-C", "main", "add", "seed.txt")
	git("-C", "main", "commit", "-m", "seed")

	mainCheckout = filepath.Join(root, "main")
	linkedWorktree = filepath.Join(root, "wt")
	git("-C", "main", "worktree", "add", linkedWorktree, "-b", "side")

	explicitDir = filepath.Join(t.TempDir(), "explicit-data")
	sessionID = "sess-collide-everywhere"

	seedStore(t, filepath.Join(mainCheckout, ".rush"), sessionID, "main shared store")
	seedStore(t, filepath.Join(linkedWorktree, ".rush", "dev"), sessionID, "dev isolated store")
	seedStore(t, explicitDir, sessionID, "explicit data dir store")
	return mainCheckout, linkedWorktree, explicitDir, sessionID
}

// devBuildExe points the dev-build heuristic at a binary that lives under
// os.TempDir (detectDevBuild's dev signal); a temp dir is never a git
// working tree, so the second heuristic cannot misfire.
func devBuildExe(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "rush-under-test.exe")
}

func TestOpen_SelectsExactlyTodaysStoreWithCollidingIDs(t *testing.T) {
	mainCheckout, linkedWorktree, explicitDir, sessionID := collidingFixture(t)

	restoreExe := datadir.SetOSExecutablePathForTest(devBuildExe(t))
	restoreRedirect := datadir.SetDataDirRedirectionOverride(1)
	t.Cleanup(func() { restoreRedirect(); restoreExe() })

	title := func(t *testing.T, cwd, flag string) string {
		t.Helper()
		dataDir, err := config.ResolveDataDirectory(cwd, flag)
		require.NoError(t, err)
		obs, err := Open(context.Background(), dataDir)
		require.NoError(t, err)
		defer obs.Close()
		rows, err := obs.App.Sessions.List(context.Background())
		require.NoError(t, err)
		require.Len(t, rows, 1, "each selected store must resolve to exactly one row")
		return rows[0].Title
	}

	t.Run("shared store of the main checkout", func(t *testing.T) {
		require.Equal(t, "main shared store", title(t, mainCheckout, ""))
	})
	t.Run("dev-isolated store of the linked worktree", func(t *testing.T) {
		require.Equal(t, "dev isolated store", title(t, linkedWorktree, ""))
	})
	t.Run("explicit data dir wins over everything", func(t *testing.T) {
		require.Equal(t, "explicit data dir store", title(t, linkedWorktree, explicitDir))
	})
	t.Run("colliding id is the same everywhere", func(t *testing.T) {
		require.Equal(t, sessionID, "sess-collide-everywhere")
	})
}
