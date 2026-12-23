package migrater

import (
	"context"
	"path/filepath"
	"testing"
	"testing/fstest"

	"github.com/pressly/goose/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWriterFence(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "rush.db")
	conn := openTestDB(t, dbPath)
	require.NoError(t, Migrate(ctx, conn))
	for _, want := range []int64{1, 0} {
		res, err := conn.ExecContext(ctx, FenceOlderWritersSQL)
		require.NoError(t, err)
		n, err := res.RowsAffected()
		require.NoError(t, err)
		require.Equal(t, want, n, "a repeated fence is a no-op")
	}

	// What an older build keys its refusal on: a version it does not carry,
	// and its own initial migration reported pending by goose.
	versions := dbVersionSet(t, conn)
	assert.True(t, versions[writerFenceVersion])
	assert.False(t, versions[initialVersion])
	fsys, err := ActiveFS()
	require.NoError(t, err)
	provider, err := newMigrationProvider(conn, fsys)
	require.NoError(t, err)
	status, err := provider.Status(ctx)
	require.NoError(t, err)
	require.Equal(t, initialVersion, status[0].Source.Version)
	require.Equal(t, goose.StatePending, status[0].State)

	// This build opens it, with and without the right to migrate.
	for _, may := range []bool{false, true} {
		require.NoError(t, ApplyLocked(ctx, conn, dbPath, fsys, MigrateOptions{MayMigrate: may}))
	}

	// A later migration still applies, without replaying the initial one.
	later := embeddedMigrationsFS(t, nil)
	later["20991231000000_after_fence.sql"] = &fstest.MapFile{Data: []byte(
		"-- +goose Up\nCREATE TABLE after_fence (id INTEGER);\n")}
	require.NoError(t, ApplyLocked(ctx, conn, dbPath, later, MigrateOptions{MayMigrate: true}))
	requireTableExists(t, ctx, conn, "after_fence", true)
	assert.True(t, dbVersionSet(t, conn)[writerFenceVersion], "migrating must keep the fence")
}

func TestTreeFence(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "rush.db")
	conn := openTestDB(t, dbPath)
	require.NoError(t, Migrate(ctx, conn))
	for range 2 {
		require.NoError(t, FenceTreelessBuilds(ctx, conn), "a repeat is a no-op")
	}

	// A build that knows only the writer fence reads an unknown version and
	// finds agent_depth pending.
	versions := dbVersionSet(t, conn)
	assert.True(t, versions[treeFenceVersion])
	assert.True(t, versions[writerFenceVersion], "older builds still need the first fence")
	assert.False(t, versions[agentDepthVersion])
	assert.False(t, versions[initialVersion])
	fsys, err := ActiveFS()
	require.NoError(t, err)
	provider, err := newMigrationProvider(conn, fsys)
	require.NoError(t, err)
	status, err := provider.Status(ctx)
	require.NoError(t, err)
	require.Equal(t, agentDepthVersion, status[1].Source.Version)
	require.Equal(t, goose.StatePending, status[1].State)

	// Fails without the treeFenceVersion case in appliedVersions.
	for _, may := range []bool{false, true} {
		require.NoError(t, ApplyLocked(ctx, conn, dbPath, fsys, MigrateOptions{MayMigrate: may}))
	}

	// Fails if agentDepthVersion is not excluded from the up run: goose replays
	// it into "table already exists".
	later := embeddedMigrationsFS(t, nil)
	later["20991231000000_after_fence.sql"] = &fstest.MapFile{Data: []byte(
		"-- +goose Up\nCREATE TABLE after_fence (id INTEGER);\n")}
	require.NoError(t, ApplyLocked(ctx, conn, dbPath, later, MigrateOptions{MayMigrate: true}))
	requireTableExists(t, ctx, conn, "after_fence", true)
	assert.True(t, dbVersionSet(t, conn)[treeFenceVersion], "migrating must keep the fence")
}

// Fails if FenceTreelessBuilds stops counting the markers it left.
func TestTreeFenceReportsAMissingMarker(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn := openTestDB(t, filepath.Join(t.TempDir(), "rush.db"))
	require.NoError(t, Migrate(ctx, conn))
	_, err := conn.ExecContext(ctx, "DELETE FROM goose_db_version WHERE version_id = 20261107000001")
	require.NoError(t, err)

	require.ErrorContains(t, FenceTreelessBuilds(ctx, conn), "1 of 2 markers")
}
