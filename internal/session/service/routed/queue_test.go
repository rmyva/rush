package routed_test

import (
	"context"
	"testing"
	"time"

	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/session/service/routed"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/stretchr/testify/require"
)

// Outbox to queue to ack, all in the tree. Each step names its own breaking
// change: that method left on the shared store, or its pointer not kept.
func TestTreeSessionQueuedWorkStaysInTheTree(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	tree := f.sessions.(*routed.Service).Trees()
	pointed := func(kind treestore.WorkKind) []string {
		t.Helper()
		trees, err := tree.WorkTrees(ctx, kind)
		require.NoError(t, err)
		return trees
	}
	data := []byte(`{"SessionID":"resident"}`)

	require.NoError(t, f.sessions.WriteToOrphanOutbox(ctx, "row", "resident", data))
	require.Equal(t, []string{"resident"}, pointed(treestore.WorkOutbox))
	orphans, err := f.sessions.ListPendingOrphanOutboxEntries(ctx)
	require.NoError(t, err)
	require.Len(t, orphans, 1)
	entry, err := f.sessions.GetOrphanOutboxEntry(ctx, "row")
	require.NoError(t, err)
	require.NotNil(t, entry)
	drained, err := f.sessions.DrainOrphanOutboxEntry(ctx, "row")
	require.NoError(t, err)
	require.True(t, drained)
	require.Empty(t, pointed(treestore.WorkOutbox))
	require.Equal(t, []string{"resident"}, pointed(treestore.WorkQueue))

	pending, err := f.sessions.ListPendingRunQueueEntries(ctx)
	require.NoError(t, err)
	require.Len(t, pending, 1)
	leased, err := f.sessions.LeaseRunQueueEntry(ctx, "resident", "pump", time.Minute)
	require.NoError(t, err)
	require.NotNil(t, leased)
	renewed, err := f.sessions.RenewRunQueueLease(ctx, "row", "pump", time.Now().Add(time.Minute).Unix())
	require.NoError(t, err)
	require.True(t, renewed)
	// The tree row's owner is "resident"; shared has no such row and would pass.
	_, err = f.sessions.(coresession.AgentFinalizationQueueService).RestoreAgentFinalizationQueue(ctx, "row",
		coresession.SessionAgentCallData{SessionID: "child"})
	require.ErrorIs(t, err, coresession.ErrAgentFinalizationChanged)
	require.NoError(t, f.sessions.CleanupExpiredLeases(ctx, time.Now().Add(time.Hour).Unix()))
	leased, err = f.sessions.LeaseRunQueueEntry(ctx, "resident", "pump", time.Minute)
	require.NoError(t, err)
	require.NotNil(t, leased)
	require.NoError(t, f.sessions.NackRunQueueEntry(ctx, "row", "pump", "again"))
	_, err = f.sessions.LeaseRunQueueEntry(ctx, "resident", "pump", time.Minute)
	require.NoError(t, err)
	current, err := f.sessions.GetRunQueueEntry(ctx, "row")
	require.NoError(t, err)
	require.NotNil(t, current)
	require.EqualValues(t, 2, current.Attempts)
	_, err = f.sessions.AckRunQueueEntry(ctx, "row", "pump")
	require.NoError(t, err)
	require.Empty(t, pointed(treestore.WorkQueue))

	// Fails if PurgeQueuedWorkForSession stays on shared or keeps the pointers.
	require.NoError(t, f.sessions.EnqueueRunQueueEntry(ctx, "second", "resident", data))
	purged, err := f.sessions.PurgeQueuedWorkForSession(ctx, "resident")
	require.NoError(t, err)
	require.EqualValues(t, 1, purged.RunQueue)
	require.Empty(t, pointed(treestore.WorkQueue))

	// A writer that died before its commit: the scan drops the pointer. Fails if
	// scanQueue does not settle stale trees.
	require.NoError(t, tree.WithWork(ctx, "resident", treestore.WorkQueue, func() error { return nil }))
	pending, err = f.sessions.ListPendingRunQueueEntries(ctx)
	require.NoError(t, err)
	require.Empty(t, pending)
	require.Empty(t, pointed(treestore.WorkQueue))

	// Fails if RestoreAgentFinalizationQueue stops refusing a bound row.
	_, err = f.sessions.(coresession.AgentFinalizationQueueService).RestoreAgentFinalizationQueue(ctx, "row",
		coresession.SessionAgentCallData{SessionID: "resident", FinalizationRequirement: &coresession.AgentFinalizationRequirement{}})
	require.ErrorIs(t, err, treestore.ErrNotRouted)

	var rows int
	require.NoError(t, f.shared.QueryRowContext(ctx,
		`SELECT (SELECT COUNT(*) FROM session_run_queue) + (SELECT COUNT(*) FROM orphan_call_outbox)`).Scan(&rows))
	require.Zero(t, rows)
}
