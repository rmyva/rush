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
