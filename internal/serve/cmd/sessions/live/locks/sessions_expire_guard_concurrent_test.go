package sesslocks

import (
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/PHPCraftdream/rush/internal/store/db/storepath"
)

// TestExpireSecondConnectionLateChildCannotOrphan exercises the guarded
// expiry flow against a concurrent writer on a SECOND, independent
// database connection (not a handle owned by the app under test).
//
// Deterministic barrier: the existing expireBeforeProbeTestHook seam in
// expireApp blocks expiry until the writer goroutine has fully committed
// the child on its own connection. The hook seam inside the guarded
// transaction (expireGuardTestHook) cannot host a second-connection
// write: DeleteTreeGuarded begins its transaction with _txlock=immediate,
// so any second-connection write there would only fail after the SQLite
// busy timeout. Committing just before the guarded transaction begins is
// still interleaved mid-expiry (after candidate discovery, before the
// guarded delete), and the guard's tree-changed verification re-reads
// the live tree inside the transaction, so it must observe the late
// child and reject the whole tree without any partial deletion.
//
// Acceptance: no committed orphan-child outcome -- either the child
// creation fails or expiry skips/rolls back -- so the surviving child
// must still have its parent row present.
func TestExpireSecondConnectionLateChildCannotOrphan(t *testing.T) {
	a, ctx := expireTestApp(t, "expire-concurrent-child")
	old := time.Now().Add(-60 * 24 * time.Hour).Unix()
	_, err := a.DB().ExecContext(ctx, "INSERT INTO sessions(id,title,updated_at,created_at) VALUES('conc-root','root',?,?)", old, old)
	require.NoError(t, err)

	// writerStart releases the writer only once expiry has already passed
	// candidate discovery (the hook is the barrier), so the child can only
	// appear between discovery and the guarded delete -- never before it.
	writerStart := make(chan struct{})
	writerDone := make(chan error, 1)
	expireBeforeProbeTestHook = func() error {
		close(writerStart)
		return <-writerDone
	}
	t.Cleanup(func() { expireBeforeProbeTestHook = nil })
	go func() {
		<-writerStart
		writer, werr := sql.Open("sqlite", storepath.ActivePath(a.Config().Options.DataDirectory))
		if werr != nil {
			writerDone <- werr
			return
		}
		_, werr = writer.ExecContext(ctx, "INSERT INTO sessions(id,title,parent_session_id,updated_at,created_at) VALUES('conc-child','child','conc-root',?,?)", old, old)
		if werr != nil {
			_ = writer.Close()
			writerDone <- werr
			return
		}
		writerDone <- writer.Close()
	}()

	err = expireApp(ctx, a, 30*24*time.Hour, time.Now(), "", 0, false, true)
	// The orphan-child invariant is asserted FIRST: even when the guard's
	// tree-changed verification is disabled, this must be the failing
	// assertion, because expiry would delete the root and leave the
	// second-connection child with a dangling parent_session_id.
	var parentPresent int
	require.NoError(t, a.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM sessions WHERE id=(SELECT parent_session_id FROM sessions WHERE id='conc-child')").Scan(&parentPresent))
	require.Equal(t, 1, parentPresent, "no committed orphan-child outcome: the surviving child's parent row must exist")
	require.ErrorContains(t, err, "session tree changed while expiring", "guard must reject the tree after the second-connection writer commits a late child")
	require.Equal(t, 1, expireTreeCount(t, ctx, a, "SELECT COUNT(*) FROM sessions WHERE id='conc-root'"), "guarded expiry must skip/roll back the whole tree without partial deletion")
	require.Equal(t, 1, expireTreeCount(t, ctx, a, "SELECT COUNT(*) FROM sessions WHERE id='conc-child'"), "the writer's committed child must survive")
}

// TestExpireAdoptionRowsAreHistoryAndCascadeWithTree (ADOPT-A #293 D1
// purge classification): a session whose tree carries a batch_adoptions
// row and a batch_adopt_park_cursors row expires and purges like any
// other HISTORY-family session: no FK failure, both rows gone with the
// tree (the composite FKs cascade from the deleted root's nodes).
func TestExpireAdoptionRowsAreHistoryAndCascadeWithTree(t *testing.T) {
	a, ctx := expireTestApp(t, "expire-adopt-rows")
	old := time.Now().Add(-60 * 24 * time.Hour).Unix()
	_, err := a.DB().ExecContext(ctx, "INSERT INTO sessions(id,title,updated_at,created_at) VALUES('adopt-old','old',?,?)", old, old)
	require.NoError(t, err)
	_, err = a.DB().ExecContext(ctx, fmt.Sprintf(`INSERT INTO batch_nodes(node_id,root_id,owner_session_id,host_id,ordinal,kind,tool_call_id,input_hash,mode,state,created_at,updated_at) VALUES('adopt-node-old','adopt-node-old','adopt-old','test-host',0,'batch','call','hash','parallel','completed',%d,%d)`, old, old))
	require.NoError(t, err)
	_, err = a.DB().ExecContext(ctx, fmt.Sprintf(`INSERT INTO batch_adoptions(root_id,epoch,claim_host_id,state,dispatch_host_id,dispatch_epoch,created_at,updated_at) VALUES('adopt-node-old',2,'host-a','released','host-a',2,%d,%d)`, old, old))
	require.NoError(t, err, "an adoption row for a real root must insert")
	_, err = a.DB().ExecContext(ctx, fmt.Sprintf(`INSERT INTO batch_adopt_park_cursors(root_id,node_id,logical_token,dispatch_id,cursor,steps,epoch,created_at,updated_at) VALUES('adopt-node-old','adopt-node-old',7,'disp-1a',3,5,2,%d,%d)`, old, old))
	require.NoError(t, err, "a park cursor row for the same-root node must insert")
	count, err := countSessionWorkReferences(ctx, a.DB(), "adopt-old")
	require.NoError(t, err)
	require.Zero(t, count, "adoption metadata alone must not block session expiry (HISTORY family)")
	// Fail-closed classification contract: both ADOPT tables must stay
	// registered. They carry no session-reference columns/FKs, so the
	// dynamic discovery above never consults them -- removing their
	// classification is observable exactly here.
	for _, table := range []string{"batch_adoptions", "batch_adopt_park_cursors"} {
		class, err := classifySessionRefTable(table)
		require.NoError(t, err, "%s must keep an expiry classification", table)
		require.Equal(t, "HISTORY", class.class, "%s must stay HISTORY", table)
		require.Empty(t, class.active, "history table %s must not carry an active predicate", table)
	}
	require.NoError(t, expireApp(ctx, a, 30*24*time.Hour, time.Now(), "", 0, false, true))
	require.Zero(t, expireTreeCount(t, ctx, a, "SELECT COUNT(*) FROM sessions WHERE id='adopt-old'"), "the expired tree is removed")
	require.Zero(t, expireTreeCount(t, ctx, a, "SELECT COUNT(*) FROM batch_nodes WHERE root_id='adopt-node-old'"), "the tree's nodes are removed")
	require.Zero(t, expireTreeCount(t, ctx, a, "SELECT COUNT(*) FROM batch_adoptions WHERE root_id='adopt-node-old'"), "adoption rows cascade away with the tree")
	require.Zero(t, expireTreeCount(t, ctx, a, "SELECT COUNT(*) FROM batch_adopt_park_cursors WHERE root_id='adopt-node-old'"), "park cursor rows cascade away with the tree")
}
