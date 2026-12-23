package treestore

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"testing/fstest"

	"github.com/PHPCraftdream/rush/internal/store/db/migrater"
	"github.com/stretchr/testify/require"
)

func sharedConns(t *testing.T) Conns {
	t.Helper()
	ctx := context.Background()
	conn, err := migrater.OpenWriter(ctx, filepath.Join(t.TempDir(), "shared.db"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	require.NoError(t, migrater.Migrate(ctx, conn))
	return Conns{Write: conn, Read: conn}
}

// residentAndShared registers "resident", whose data is in its tree, and
// "indexed", whose data is shared.
func residentAndShared(t *testing.T, dataDir string) *Store {
	t.Helper()
	ctx := context.Background()
	s := OpenForLayout(ctx, dataDir, "per_tree")
	require.NotNil(t, s)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	require.NoError(t, s.Create(ctx, "resident"))
	require.NoError(t, s.Create(ctx, "indexed"))
	_, err := s.registry.ExecContext(ctx, `UPDATE trees SET residency = ? WHERE tree_id = 'resident'`, ResidencyTree)
	require.NoError(t, err)
	return s
}

func requireShared(t *testing.T, s *Store, sessionID string, shared Conns) {
	t.Helper()
	got, release, err := s.Route(context.Background(), sessionID, shared)
	require.NoError(t, err)
	defer release()
	require.Same(t, shared.Write, got.Write, sessionID)
}

func countSessions(t *testing.T, conn *sql.DB) (n int) {
	t.Helper()
	require.NoError(t, conn.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM sessions`).Scan(&n))
	return n
}

// Each block names its own breaking change.
func TestRouteFollowsResidency(t *testing.T) {
	ctx := context.Background()
	t.Setenv(SwitchEnv, "1")
	shared := sharedConns(t)
	s := residentAndShared(t, t.TempDir())

	// Fails if residentTree ignores residency, or an unknown id is an error.
	requireShared(t, s, "indexed", shared)
	requireShared(t, s, "unknown", shared)
	var none *Store
	requireShared(t, none, "resident", shared)

	first, releaseFirst, err := s.Route(ctx, "resident", shared)
	require.NoError(t, err)
	require.NotSame(t, shared.Write, first.Write)
	require.Zero(t, countSessions(t, first.Read))
	_, releaseSecond, err := s.Route(ctx, "resident", shared)
	require.NoError(t, err)
	// Fails if release is not guarded by sync.OnceFunc.
	releaseFirst()
	releaseFirst()
	require.ErrorIs(t, s.Close(), ErrInUse)
	releaseSecond()

	// Fails if TreeResident answers from the index alone.
	for id, want := range map[string]bool{"resident": true, "indexed": false, "unknown": false} {
		got, err := s.TreeResident(ctx, id)
		require.NoError(t, err, id)
		require.Equal(t, want, got, id)
	}
	// Fails if Route stops checking Reserving.
	t.Setenv(SwitchEnv, "")
	off := newStore(t, t.TempDir(), 1)
	require.NoError(t, off.Create(ctx, "resident"))
	_, err = off.registry.ExecContext(ctx, `UPDATE trees SET residency = ?`, ResidencyTree)
	require.NoError(t, err)
	requireShared(t, off, "resident", shared)
}

func TestLostRegistryServesOnlySharedSessions(t *testing.T) {
	ctx := context.Background()
	t.Setenv(SwitchEnv, "1")
	shared := sharedConns(t)
	_, err := shared.Write.ExecContext(ctx, `INSERT INTO sessions(id, title, updated_at, created_at) VALUES('known', 't', 0, 0)`)
	require.NoError(t, err)
	dataDir := t.TempDir()
	first := OpenForLayout(ctx, dataDir, "per_tree")
	require.NotNil(t, first)
	require.NoError(t, first.Create(ctx, "tree"))
	require.NoError(t, first.Close())
	registry := filepath.Join(dataDir, "trees", registryName)
	require.NoError(t, os.Remove(registry))

	// Fails if openByState or OpenReadOnly ignores the tree folders, or
	// openByState looks at the layout before them.
	for _, s := range []*Store{OpenForLayout(ctx, dataDir, "single"), OpenForLayout(ctx, dataDir, "per_tree"), OpenReadOnly(ctx, dataDir)} {
		require.NotNil(t, s)
		require.ErrorContains(t, s.Unavailable(), registryName)
		requireShared(t, s, "known", shared)
		// Fails if Route serves an unknown id from shared.
		_, _, err = s.Route(ctx, "tree", shared)
		require.ErrorContains(t, err, registryName)
		_, err = s.TreeResident(ctx, "tree")
		require.ErrorContains(t, err, registryName)
		require.NoError(t, s.Close())
	}
	require.NoFileExists(t, registry)
}

func TestOpenReadOnlyReadsAndWritesNothing(t *testing.T) {
	ctx := context.Background()
	t.Setenv(SwitchEnv, "1")
	shared := sharedConns(t)

	// Fails if OpenReadOnly creates the trees folder.
	empty := t.TempDir()
	require.Nil(t, OpenReadOnly(ctx, empty))
	require.NoDirExists(t, filepath.Join(empty, "trees"))

	dataDir := t.TempDir()
	residentAndShared(t, dataDir)
	s := OpenReadOnly(ctx, dataDir)
	require.NotNil(t, s)
	defer func() { require.NoError(t, s.Close()) }()
	require.NoError(t, s.Unavailable())
	requireShared(t, s, "indexed", shared)
	conns, release, err := s.Route(ctx, "resident", shared)
	require.NoError(t, err)
	defer release()
	require.Zero(t, countSessions(t, conns.Read))
	// Fails if lease uses openConns for a read-only store.
	_, err = conns.Write.ExecContext(ctx, `CREATE TABLE written(a)`)
	require.ErrorContains(t, err, "readonly")
	// Fails if Create loses its readOnly guard.
	require.ErrorContains(t, s.Create(ctx, "new"), "read-only")
	require.NoDirExists(t, s.treeDir("new"))
}

// Fails if OpenReadOnly opens the registry through openRegistry (migrates it).
func TestOpenReadOnlyDoesNotMigrate(t *testing.T) {
	ctx := context.Background()
	t.Setenv(SwitchEnv, "1")
	dataDir := t.TempDir()
	dir := filepath.Join(dataDir, "trees")
	require.NoError(t, os.MkdirAll(dir, 0o700))
	const firstMigration = "20261222000001_registry.sql"
	script, err := registryMigrations.ReadFile("registry_migrations/" + firstMigration)
	require.NoError(t, err)
	path := filepath.Join(dir, registryName)
	old, err := migrater.OpenWriter(ctx, path)
	require.NoError(t, err)
	defer func() { require.NoError(t, old.Close()) }()
	require.NoError(t, migrater.ApplyLocked(ctx, old, path, fstest.MapFS{firstMigration: {Data: script}}, migrater.MigrateOptions{MayMigrate: true}))

	require.Nil(t, OpenReadOnly(ctx, dataDir))
	var columns int
	require.NoError(t, old.QueryRowContext(ctx, `SELECT COUNT(*) FROM pragma_table_info('trees') WHERE name = 'residency'`).Scan(&columns))
	require.Zero(t, columns)
}

// Each block names its own breaking change.
func TestReserveTreeRoot(t *testing.T) {
	ctx := context.Background()
	t.Setenv(SwitchEnv, "1")
	s := OpenForLayout(ctx, t.TempDir(), "per_tree")
	require.NotNil(t, s)
	defer func() { require.NoError(t, s.Close()) }()
	require.NoError(t, s.Create(ctx, "old"))
	require.NoError(t, s.AddChild(ctx, "left", "old"))

	// Fails if register keeps the members of a shared tree: "left" has its rows
	// in the shared store.
	require.NoError(t, s.ReserveTreeRoot(ctx, "old"))
	requireUnindexed(t, s, "left")
	// Fails if the second reservation drops members, or residency stays shared.
	require.NoError(t, s.AddChild(ctx, "title", "old"))
	require.NoError(t, s.ReserveTreeRoot(ctx, "old"))
	requireTree(t, s, "title", "old")
	resident, err := s.TreeResident(ctx, "old")
	require.NoError(t, err)
	require.True(t, resident)
}
