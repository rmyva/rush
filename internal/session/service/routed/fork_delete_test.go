package routed_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/session/service/routed"
	"github.com/PHPCraftdream/rush/internal/store/db/migrater"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/stretchr/testify/require"
)

func seedSharedRows(t *testing.T, conn *sql.DB) {
	t.Helper()
	ctx := context.Background()
	_, err := conn.ExecContext(ctx, `INSERT INTO session_permissions (id, session_id, tool_name, action, path) VALUES ('p', 'resident', 'bash', 'execute', '/')`)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `INSERT INTO queue_tasks (id, session_id, prompt, status, created_at) VALUES ('q', 'resident', 'p', 'pending', 1)`)
	require.NoError(t, err)
}

func sharedRows(t *testing.T, conn *sql.DB) (n int) {
	t.Helper()
	require.NoError(t, conn.QueryRowContext(context.Background(),
		`SELECT (SELECT COUNT(*) FROM session_permissions) + (SELECT COUNT(*) FROM queue_tasks)`).Scan(&n))
	return n
}

// Fails if ForkSession stops calling PublishCreated.
func TestForkSessionOfTreeSessionPublishes(t *testing.T) {
	f := newFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	events := f.sessions.Subscribe(ctx)

	fork, err := f.sessions.ForkSession(ctx, "resident", "copy")
	require.NoError(t, err)
	require.Equal(t, fork.ID, (<-events).Payload.ID)
	messages, err := f.messages.List(ctx, fork.ID)
	require.NoError(t, err)
	require.Len(t, messages, 1)
}

// Fails if requireUnused skips the shared lookup: the shared session is
// reserved into a tree and no longer found.
func TestForkDoesNotTakeASharedID(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	_, err := f.base.CreateWithID(ctx, "taken", "kept")
	require.NoError(t, err)

	_, _, err = f.sessions.ForkSessionTx(ctx, "resident", coresession.ForkOptions{NewID: "taken"})
	require.ErrorContains(t, err, "already exists")
	got, err := f.sessions.Get(ctx, "taken")
	require.NoError(t, err)
	require.Equal(t, "kept", got.Title)
}

// Fails if deleteSharedRows is not called, or sharedRowTables names a table a
// tree database does not have.
func TestDeleteOfTreeSessionRemovesSharedRows(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	seedSharedRows(t, f.shared)

	require.NoError(t, f.sessions.Delete(ctx, "resident"))
	require.Zero(t, sharedRows(t, f.shared))
	_, err := f.sessions.Get(ctx, "resident")
	require.ErrorIs(t, err, sql.ErrNoRows)
	// The child keeps the tree.
	_, err = f.sessions.Get(ctx, "child")
	require.NoError(t, err)
	require.NoError(t, f.sessions.Delete(ctx, "child"))
	trees := f.sessions.(*routed.Service).Trees()
	_, err = trees.Resolve(ctx, "child")
	require.ErrorIs(t, err, treestore.ErrUnknownSession)
}

// A process died after recording the deletion. Fails if Wrap drops
// finishDeletes.
func TestRecordedDeleteIsFinishedByTheNextProcess(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	seedSharedRows(t, f.shared)
	trees := f.sessions.(*routed.Service).Trees()
	require.NoError(t, trees.AddDelete(ctx, "resident", []string{"resident"}))

	next := routed.Wrap(f.base, trees)

	require.Zero(t, sharedRows(t, f.shared))
	_, err := next.Get(ctx, "resident")
	require.ErrorIs(t, err, sql.ErrNoRows)
	pending, err := trees.PendingDeletes(ctx)
	require.NoError(t, err)
	require.Empty(t, pending)
}

// A refusing guard and a queued task both leave everything in place.
func TestGuardedDeleteOfResidentSession(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	seedSharedRows(t, f.shared)
	service := f.sessions.(*routed.Service)
	trees := service.Trees()
	intents := -1

	// Fails if the guard is not run in the tree transaction, or the intent is
	// recorded before it passes.
	refused := errors.New("refused")
	err := service.DeleteResidentGuarded(ctx, []string{"resident"}, func(ctx context.Context, _ *sql.Tx) error {
		pending, err := trees.PendingDeletes(ctx)
		intents = len(pending)
		return errors.Join(refused, err)
	})
	require.ErrorIs(t, err, refused)
	require.Zero(t, intents)

	// Fails if deleteSharedRows drops keepQueued.
	pass := func(context.Context, *sql.Tx) error { return nil }
	require.ErrorContains(t, service.DeleteResidentGuarded(ctx, []string{"resident"}, pass), "queued task")
	require.Equal(t, 2, sharedRows(t, f.shared))
	_, err = f.sessions.Get(ctx, "resident")
	require.NoError(t, err)
	pending, err := trees.PendingDeletes(ctx)
	require.NoError(t, err)
	require.Empty(t, pending)

	_, err = f.shared.ExecContext(ctx, `UPDATE queue_tasks SET status = 'done'`)
	require.NoError(t, err)
	require.NoError(t, service.DeleteResidentGuarded(ctx, []string{"resident"}, pass))
	_, err = f.sessions.Get(ctx, "resident")
	require.ErrorIs(t, err, sql.ErrNoRows)
	require.Zero(t, sharedRows(t, f.shared))
}

// Fails if finishDelete records a guarded deletion with AddDelete.
func TestGuardedDeleteRecordsAGuardedIntent(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	registry, err := migrater.OpenWriter(ctx, filepath.Join(f.dataDir, "trees", "tree_registry.db"))
	require.NoError(t, err)
	defer func() { require.NoError(t, registry.Close()) }()
	for _, query := range []string{
		`CREATE TABLE seen (session_id TEXT, guarded INTEGER)`,
		`CREATE TRIGGER see AFTER INSERT ON pending_deletes BEGIN INSERT INTO seen VALUES (NEW.session_id, NEW.guarded); END`,
	} {
		_, err := registry.ExecContext(ctx, query)
		require.NoError(t, err)
	}
	pass := func(context.Context, *sql.Tx) error { return nil }

	require.NoError(t, f.sessions.(*routed.Service).DeleteResidentGuarded(ctx, []string{"child"}, pass))
	require.NoError(t, f.sessions.Delete(ctx, "resident"))

	var child, resident int
	require.NoError(t, registry.QueryRowContext(ctx, `SELECT
		(SELECT guarded FROM seen WHERE session_id = 'child'),
		(SELECT guarded FROM seen WHERE session_id = 'resident')`).Scan(&child, &resident))
	require.Equal(t, 1, child)
	require.Zero(t, resident)
}

// A process died between the guard and the tree commit: the session stays.
// Fails if replayDelete stops calling cancelGuarded. The second half fails if
// addDelete lets a guarded intent overwrite an unguarded one.
func TestGuardedIntentIsCancelledByTheNextProcess(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	trees := f.sessions.(*routed.Service).Trees()
	require.NoError(t, trees.AddGuardedDelete(ctx, "resident", []string{"resident"}))

	next := routed.Wrap(f.base, trees)

	_, err := next.Get(ctx, "resident")
	require.NoError(t, err)
	pending, err := trees.PendingDeletes(ctx)
	require.NoError(t, err)
	require.Empty(t, pending)

	require.NoError(t, trees.AddDelete(ctx, "resident", []string{"resident"}))
	require.NoError(t, trees.AddGuardedDelete(ctx, "resident", []string{"resident"}))
	next = routed.Wrap(f.base, trees)
	_, err = next.Get(ctx, "resident")
	require.ErrorIs(t, err, sql.ErrNoRows)
}

// The tree commit is done, the registry is not: the replay completes it. Fails
// if cancelGuarded cancels without looking for the session.
func TestCommittedGuardedDeleteIsCompleted(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	trees := f.sessions.(*routed.Service).Trees()
	conns, release, err := trees.Lease(ctx, "resident")
	require.NoError(t, err)
	_, err = conns.Write.ExecContext(ctx, `DELETE FROM sessions WHERE id = 'child'`)
	release()
	require.NoError(t, err)
	require.NoError(t, trees.AddGuardedDelete(ctx, "resident", []string{"child"}))

	routed.Wrap(f.base, trees)

	_, err = trees.Resolve(ctx, "child")
	require.ErrorIs(t, err, treestore.ErrUnknownSession)
	pending, err := trees.PendingDeletes(ctx)
	require.NoError(t, err)
	require.Empty(t, pending)
}
