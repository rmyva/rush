package treestore

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/PHPCraftdream/rush/internal/store/db/migrater"
	"github.com/stretchr/testify/require"
)

// projectTables belong to the project, not to a session tree. Every other table
// of the shared store is tree-scoped.
var projectTables = map[string]bool{
	"async_hosts": true, "queue_tasks": true, "session_permissions": true,
	"goose_db_version": true, "sqlite_sequence": true,
}

func schemaOf(t *testing.T, conn *sql.DB) map[string]string {
	t.Helper()
	rows, err := conn.QueryContext(context.Background(), `SELECT type, name, tbl_name, sql FROM sqlite_master WHERE sql IS NOT NULL`)
	require.NoError(t, err)
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var kind, name, table, text string
		require.NoError(t, rows.Scan(&kind, &name, &table, &text))
		if !projectTables[table] && table != "tree_store_marker" {
			out[kind+" "+name] = strings.Join(strings.Fields(text), " ")
		}
	}
	require.NoError(t, rows.Err())
	return out
}

// Fails if any statement of the tree schema migration is dropped or edited, or
// a shared migration adds a tree-scoped table or column alone.
func TestTreeSchemaMatchesSharedStore(t *testing.T) {
	ctx := context.Background()
	shared, err := migrater.OpenWriter(ctx, filepath.Join(t.TempDir(), "shared.db"))
	require.NoError(t, err)
	defer shared.Close()
	require.NoError(t, migrater.Migrate(ctx, shared))
	tree, err := openTreeDB(ctx, t.TempDir())
	require.NoError(t, err)
	defer tree.Close()

	want, got := schemaOf(t, shared), schemaOf(t, tree)
	require.NotEmpty(t, want["table sessions"])
	for name, text := range want {
		require.Equal(t, text, got[name], "tree_migrations lacks or differs: %s", name)
	}
	for name := range got {
		require.Contains(t, want, name, "only the tree schema has it")
	}
}

// Fails if the residency migration defaults to anything but 'shared'.
func TestRecordsWrittenByR2AreShared(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	dir := filepath.Join(dataDir, "trees")
	require.NoError(t, os.MkdirAll(dir, 0o700))
	const first = "20261222000001_registry.sql"
	script, err := registryMigrations.ReadFile("registry_migrations/" + first)
	require.NoError(t, err)
	path := filepath.Join(dir, registryName)
	old, err := migrater.OpenWriter(ctx, path)
	require.NoError(t, err)
	require.NoError(t, migrater.ApplyLocked(ctx, old, path, fstest.MapFS{first: {Data: script}}, migrater.MigrateOptions{MayMigrate: true}))
	_, err = old.ExecContext(ctx, `INSERT INTO trees(tree_id, created_at) VALUES('r2', 'then')`)
	require.NoError(t, err)
	_, err = old.ExecContext(ctx, `INSERT INTO session_index(session_id, tree_id) VALUES('r2', 'r2')`)
	require.NoError(t, err)
	require.NoError(t, old.Close())

	s := newStore(t, dataDir, 1)
	got, err := s.Residency(ctx, "r2")
	require.NoError(t, err)
	require.Equal(t, ResidencyShared, got)
	require.NoError(t, s.AddChild(ctx, "child", "r2"))
	got, err = s.Residency(ctx, "child")
	require.NoError(t, err)
	require.Equal(t, ResidencyShared, got)
	_, err = s.Residency(ctx, "unknown")
	require.ErrorIs(t, err, ErrUnknownSession)
}

// Each block names its own breaking change.
func TestSwitchOpensAnExistingRegistry(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	t.Setenv(SwitchEnv, "1")
	// Fails if openByState opens single without a registry.
	require.Nil(t, OpenForLayout(ctx, dataDir, "single"))
	require.NoDirExists(t, filepath.Join(dataDir, "trees"))

	first := OpenForLayout(ctx, dataDir, "per_tree")
	require.NotNil(t, first)
	require.NoError(t, first.Create(ctx, "tree"))
	require.NoError(t, first.Close())

	// Fails if openByState looks at the layout before the registry file.
	single := OpenForLayout(ctx, dataDir, "single")
	require.NotNil(t, single)
	require.NoError(t, single.AddChild(ctx, "child", "tree"))
	requireTree(t, single, "child", "tree")
	// Fails if Create ignores sharedRoots, or stops dropping the old entry.
	require.NoError(t, single.Create(ctx, "child"))
	requireUnindexed(t, single, "child")
	require.NoError(t, single.Close())

	// Fails if OpenForLayout stops reading the switch.
	t.Setenv(SwitchEnv, "")
	require.Nil(t, OpenForLayout(ctx, dataDir, "single"))
}

// Fails if openByState returns nil for a registry that exists and cannot be
// opened.
func TestSwitchReportsAnUnopenableRegistry(t *testing.T) {
	ctx := context.Background()
	t.Setenv(SwitchEnv, "1")
	for _, layout := range []string{"single", "per_tree"} {
		dataDir := t.TempDir()
		dir := filepath.Join(dataDir, "trees")
		require.NoError(t, os.MkdirAll(dir, 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(dir, registryName), []byte(strings.Repeat("not a database\n", 512)), 0o600))
		s := OpenForLayout(ctx, dataDir, layout)
		require.NotNil(t, s, layout)
		require.True(t, s.Reserving())
		require.ErrorContains(t, s.Unavailable(), registryName)
		require.ErrorContains(t, s.Create(ctx, "a"), registryName)
		require.ErrorContains(t, s.AddChild(ctx, "a", "b"), registryName)
		_, err := s.Resolve(ctx, "a")
		require.ErrorContains(t, err, registryName)
		require.NoError(t, s.Close())
	}
}
