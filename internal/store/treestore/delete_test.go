package treestore

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// A pooled handle must follow a tree deleted and made anew by another process.
// Fails on Linux if lease stops comparing the database file.
func TestPooledHandleFollowsARecreatedTree(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	first, err := New(ctx, dir, 4)
	require.NoError(t, err)
	defer func() { require.NoError(t, first.Close()) }()
	second, err := New(ctx, dir, 4)
	require.NoError(t, err)
	defer func() { require.NoError(t, second.Close()) }()

	require.NoError(t, first.Create(ctx, "root"))
	_, release, err := first.Lease(ctx, "root")
	require.NoError(t, err)
	release()

	unlock, err := second.LockDeletes(ctx)
	require.NoError(t, err)
	require.NoError(t, second.CommitDelete(ctx, "root", []string{"root"}, true))
	require.NoError(t, second.DropTrees(ctx))
	unlock()
	require.NoError(t, second.Create(ctx, "root"))

	writer, release, err := second.Lease(ctx, "root")
	require.NoError(t, err)
	_, err = writer.Write.ExecContext(ctx, `CREATE TABLE seen (x INTEGER)`)
	require.NoError(t, err)
	release()

	reader, release, err := first.Lease(ctx, "root")
	require.NoError(t, err)
	defer release()
	var n int
	require.NoError(t, reader.Write.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE name = 'seen'`).Scan(&n))
	require.Equal(t, 1, n)
}
