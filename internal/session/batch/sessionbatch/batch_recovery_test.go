package sessionbatch

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	session "github.com/PHPCraftdream/rush/internal/session/service"

	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	sessionlock "github.com/PHPCraftdream/rush/internal/session/proc/sessionlock"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/db/storepath"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

func r9Stores(t *testing.T) (*BatchStore, *BatchStore, *sql.DB, string, context.Context) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	a, err := db.Connect(ctx, dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(a)) })
	require.NoError(t, seedSession(ctx, db.New(a), "owner"))
	b, err := sql.Open("sqlite", filepath.ToSlash(storepath.DataDirPath(dir, storepath.ActiveFilename))+"?_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)")
	require.NoError(t, err)
	b.SetMaxOpenConns(1)
	t.Cleanup(func() { require.NoError(t, b.Close()) })
	return NewBatchStore(a), NewBatchStore(b), a, dir, ctx
}

func r9Announce(t *testing.T, conn *sql.DB, ctx context.Context, root string) {
	t.Helper()
	_, err := conn.ExecContext(ctx, "UPDATE batch_nodes SET announced=1,announce_message_id='ack' WHERE node_id=?", root)
	require.NoError(t, err)
}

func TestR9RecoveryConcurrentAllStates(t *testing.T) {
	a, b, conn, dir, ctx := r9Stores(t)
	p := batchStoreTestReservation()
	p.Root.Children = nil
	for _, state := range []string{"pending", "starting", "running", "cancelling"} {
		task := batchStoreTestTask()
		task.Values.State = state
		task.Values.Cause = "stop"
		p.Root.Children = append(p.Root.Children, task)
	}
	reservation, err := a.Reserve(ctx, p)
	require.NoError(t, err)
	snap := reservation.Snapshot
	r9Announce(t, conn, ctx, snap.Root.RootID)
	c, err := a.CreateControl(ctx, "owner", "host", snap.Root.RootID, snap.Nodes[1].NodeID)
	require.NoError(t, err)
	lock, err := sessionlock.TryAcquireFileLock(sessionhosts.HostLockPath(dir, "host"))
	require.NoError(t, err)
	require.NoError(t, lock.Release())
	const n = 8
	outcomes := make([]BatchRecoveryOutcome, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			store := a
			if i%2 == 1 {
				store = b
			}
			outcomes[i], errs[i] = store.BatchRecoverDeadHost(ctx, "host", BatchSharedHostProbe(dir))
		}()
	}
	close(start)
	wg.Wait()
	var total BatchRecoveryOutcome
	for i, o := range outcomes {
		require.NoError(t, errs[i])
		total.Interrupted += o.Interrupted
		total.Notices += o.Notices
		total.Controls += o.Controls
	}
	require.EqualValues(t, 5, total.Interrupted)
	require.EqualValues(t, 1, total.Notices)
	require.EqualValues(t, 1, total.Controls)
	got, err := a.Read(ctx, "owner", snap.Root.RootID)
	require.NoError(t, err)
	for _, node := range got.Nodes {
		require.Equal(t, "interrupted", node.State)
		require.Equal(t, "host_lost", node.OutcomeCode)
		require.Zero(t, node.Wake)
	}
	for _, node := range got.Nodes[1:] {
		require.Zero(t, node.NoticeSelected)
		require.Equal(t, "stop", node.Cause)
	}
	require.Equal(t, "pending", got.Root.Delivery)
	answered, err := a.BatchReadControl(ctx, BatchControlTarget{"owner", "host", c.RootID, c.NodeID}, c.RequestID)
	require.NoError(t, err)
	require.Equal(t, "host_lost", answered.AnswerCode)
	require.Positive(t, answered.AnswerSequence.Int64)
	out, err := a.BatchRecoverDeadHost(ctx, "host", BatchSharedHostProbe(dir))
	require.NoError(t, err)
	require.Equal(t, BatchRecoveryOutcome{}, out)
	messages := message.NewService(db.New(conn))
	build := func(row BatchNoticeRow) message.CreateMessageParams {
		return message.CreateMessageParams{Role: message.User, Parts: []message.ContentPart{message.TextContent{Text: row.OutcomeCode}}}
	}
	pulled, err := a.BatchPullNotices(ctx, messages, "owner", build)
	require.NoError(t, err)
	require.Len(t, pulled, 1)
	require.False(t, pulled[0].Wake)
	pulled, err = b.BatchPullNotices(ctx, messages, "owner", build)
	require.NoError(t, err)
	require.Empty(t, pulled)
}

func TestR9RecoveryUnknownAliveOwnNoChanges(t *testing.T) {
	for _, status := range []string{"unknown", "alive", "own"} {
		t.Run(status, func(t *testing.T) {
			a, _, conn, dir, ctx := r9Stores(t)
			snap := batchStoreTestReserve(t, a, ctx)
			c, err := a.CreateControl(ctx, "owner", "host", snap.Root.RootID, snap.Nodes[1].NodeID)
			require.NoError(t, err)
			switch status {
			case "unknown":
				require.NoError(t, os.MkdirAll(sessionhosts.HostLockPath(dir, "host"), 0o755))
			case "alive":
				lock, e := sessionlock.TryAcquireFileLock(sessionhosts.HostLockPath(dir, "host"))
				require.NoError(t, e)
				defer lock.Release()
			case "own":
				sessionhosts.MarkOwnHostIDForTest("host")
				defer sessionhosts.UnmarkOwnHostIDForTest("host")
			}
			out, err := a.BatchRecoverDeadHost(ctx, "host", BatchSharedHostProbe(dir))
			if status == "unknown" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, BatchRecoveryOutcome{}, out)
			got, e := a.Read(ctx, "owner", snap.Root.RootID)
			require.NoError(t, e)
			require.Equal(t, snap, got)
			controls, e := a.PendingControls(ctx, "owner", "host", snap.Root.RootID)
			require.NoError(t, e)
			require.Equal(t, []db.BatchControlRequest{c}, controls)
			var count int
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT count(*) FROM messages").Scan(&count))
			require.Zero(t, count)
		})
	}
}

func TestR9RecoveryPreservesUnannouncedCLIUntilRetention(t *testing.T) {
	a, _, conn, dir, ctx := r9Stores(t)
	// A terminal CLI root remains available to its caller until result delivery;
	// once delivered, recovery is inert and retention can remove the entire tree.
	hook := NewBatchCommitHook(a, session.BatchCommitIdentity{Host: "host", Runner: "runner", Owner: "owner"})
	runner, executor, runCtx := commitHookRunner(t, hook)
	batch := commitHookSubmit(t, runCtx, runner, "cli-root", jobbatch.OneItem(jobbatch.TaskSpec{Kind: "retention"}), "batch-cli:retention")
	attempt := commitHookAccept(t, runCtx, runner, executor, nil)
	commitHookFinish(t, runCtx, runner, attempt, jobbatch.Result{State: jobbatch.StateCompleted})
	commitHookWait(t, runCtx, batch)
	root := "cli-root"
	var pending int
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_nodes WHERE root_id=? AND notice_selected=1 AND delivery='pending'`, root).Scan(&pending))
	require.Equal(t, 1, pending)
	lock, err := sessionlock.TryAcquireFileLock(sessionhosts.HostLockPath(dir, "host"))
	require.NoError(t, err)
	require.NoError(t, lock.Release())

	out, err := a.BatchRecoverDeadHost(ctx, "host", BatchSharedHostProbe(dir))
	require.NoError(t, err)
	require.Equal(t, BatchRecoveryOutcome{}, out)
	var count int
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_nodes WHERE root_id=?`, root).Scan(&count))
	require.Equal(t, 2, count, "undelivered terminal CLI result remains available")
	require.NoError(t, a.BatchSettleCLIWakeDebt(ctx, "owner", root))
	var delivery string
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT delivery FROM batch_nodes WHERE root_id=? AND notice_selected=1`, root).Scan(&delivery))
	require.Equal(t, "done", delivery)
	purged, err := a.BatchPurgeExpired(ctx, 1<<62)
	require.NoError(t, err)
	// Counts delegations like BatchCountExpired; children go by FK cascade.
	require.EqualValues(t, 1, purged, "purge reports deleted delegations")
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_nodes WHERE root_id=?`, root).Scan(&count))
	require.Zero(t, count)
}

func TestR9RecoveryInterruptsLiveUnannouncedCLI(t *testing.T) {
	a, _, conn, dir, ctx := r9Stores(t)
	p := batchStoreTestReservation()
	p.OriginCLI = true
	reservation, err := a.Reserve(ctx, p)
	require.NoError(t, err)
	root := reservation.Snapshot.Root.RootID
	// A live root carries no notice yet: notice_state admits only terminal states.
	_, err = conn.ExecContext(ctx, `UPDATE batch_nodes SET state='running' WHERE root_id=?`, root)
	require.NoError(t, err)
	lock, err := sessionlock.TryAcquireFileLock(sessionhosts.HostLockPath(dir, "host"))
	require.NoError(t, err)
	require.NoError(t, lock.Release())

	out, err := a.BatchRecoverDeadHost(ctx, "host", BatchSharedHostProbe(dir))
	require.NoError(t, err)
	require.EqualValues(t, 3, out.Interrupted)
	got, err := a.Read(ctx, "owner", root)
	require.NoError(t, err)
	require.Equal(t, "interrupted", got.Nodes[1].State)
	require.Equal(t, "host_lost", got.Nodes[1].OutcomeCode)
	require.Zero(t, got.Root.Announced)
}

func TestR9RecoveryUnannouncedTerminalCascade(t *testing.T) {
	a, _, conn, dir, ctx := r9Stores(t)
	snap := batchStoreTestReserve(t, a, ctx)
	_, err := a.CreateControl(ctx, "owner", "host", snap.Root.RootID, snap.Nodes[1].NodeID)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, "UPDATE batch_nodes SET state='completed'")
	require.NoError(t, err)
	out, err := a.BatchSweepDeadHosts(ctx, "", BatchSharedHostProbe(dir))
	require.NoError(t, err)
	require.EqualValues(t, 1, out["host"].DeletedRoots)
	for _, table := range []string{"batch_nodes", "batch_control_requests", "messages"} {
		var count int
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT count(*) FROM "+table).Scan(&count))
		require.Zero(t, count)
	}
}

func TestR9RecoveryPartialCommitTerminalOutboxPreserved(t *testing.T) {
	for _, terminalRoot := range []bool{false, true} {
		t.Run(map[bool]string{false: "live-root", true: "terminal-root"}[terminalRoot], func(t *testing.T) {
			a, _, conn, dir, ctx := r9Stores(t)
			snap := batchStoreTestReserve(t, a, ctx)
			r9Announce(t, conn, ctx, snap.Root.RootID)
			state := "running"
			if terminalRoot {
				state = "completed"
			}
			p := BatchProjection{Host: "host", Sequence: 7, Roots: []BatchRootProjection{{Owner: "owner", Root: snap.Root.RootID, Updates: []db.ProjectBatchNodeParams{batchStoreTestUpdate(snap.Root.NodeID, state), batchStoreTestUpdate(snap.Nodes[1].NodeID, "completed")}, Notices: []db.SelectBatchNodeNoticeParams{batchStoreTestNotice(snap.Nodes[1].NodeID)}}}}
			if terminalRoot {
				p.Roots[0].Notices = append(p.Roots[0].Notices, batchStoreTestNotice(snap.Root.NodeID))
			}
			require.NoError(t, a.Project(ctx, p))
			before, err := a.Read(ctx, "owner", snap.Root.RootID)
			require.NoError(t, err)
			out, err := a.BatchRecoverDeadHost(ctx, "host", BatchSharedHostProbe(dir))
			require.NoError(t, err)
			require.EqualValues(t, map[bool]int{false: 2, true: 1}[terminalRoot], out.Interrupted)
			after, err := a.Read(ctx, "owner", snap.Root.RootID)
			require.NoError(t, err)
			require.Equal(t, before.Nodes[1], after.Nodes[1])
			require.Equal(t, "host_lost", after.Nodes[2].OutcomeCode)
			if terminalRoot {
				require.Equal(t, before.Root, after.Root)
				require.Zero(t, out.Notices)
			} else {
				require.EqualValues(t, 1, out.Notices)
			}
		})
	}
}

func TestR9RecoveryRootRollbackOtherRootSucceeds(t *testing.T) {
	a, _, conn, dir, ctx := r9Stores(t)
	bad := batchStoreTestReserve(t, a, ctx)
	r9Announce(t, conn, ctx, bad.Root.RootID)
	p := batchStoreTestReservation()
	p.ToolCallID = "second"
	r, err := a.Reserve(ctx, p)
	require.NoError(t, err)
	r9Announce(t, conn, ctx, r.Snapshot.Root.RootID)
	c, err := a.CreateControl(ctx, "owner", "host", bad.Root.RootID, bad.Nodes[1].NodeID)
	require.NoError(t, err)
	before, err := a.Read(ctx, "owner", bad.Root.RootID)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `CREATE TRIGGER fail_r9 BEFORE UPDATE ON batch_control_requests WHEN NEW.request_id = '`+c.RequestID+`' BEGIN SELECT RAISE(ABORT,'root failure'); END`)
	require.NoError(t, err)
	out, err := a.BatchRecoverDeadHost(ctx, "host", BatchSharedHostProbe(dir))
	require.ErrorContains(t, err, "root failure")
	require.EqualValues(t, 3, out.Interrupted)
	require.EqualValues(t, 1, out.Notices)
	after, err := a.Read(ctx, "owner", bad.Root.RootID)
	require.NoError(t, err)
	require.Equal(t, before, after)
	controls, err := a.PendingControls(ctx, "owner", "host", bad.Root.RootID)
	require.NoError(t, err)
	require.Len(t, controls, 1)
	good, err := a.Read(ctx, "owner", r.Snapshot.Root.RootID)
	require.NoError(t, err)
	require.Equal(t, "interrupted", good.Root.State)
}

// TestBatchRecoverRootWithRunnerIDInterrupts: production roots always carry a
// runner id, but every other recovery fixture reserves with an empty one.
// AdvanceBatchRootSequence fences on runner_id, so a recovery that does not
// pass the root's runner id advances zero rows, surfaces as a projection
// conflict and rolls the whole root back -- dead-host recovery would never
// succeed for a real root.
// Revert-check: dropping RunnerID from the AdvanceBatchRootSequenceParams in
// batch_recovery.go makes BatchRecoverRoot return session.ErrBatchProjectionConflict
// and Interrupted stay zero.
func TestBatchRecoverRootWithRunnerIDInterrupts(t *testing.T) {
	a, _, conn, dir, ctx := r9Stores(t)
	p := batchStoreTestReservation()
	p.Host = "host"
	p.RunnerID = "runner-1"
	p.Root.Children = nil
	r, err := a.Reserve(ctx, p)
	require.NoError(t, err)
	root := r.Snapshot.Root.RootID
	r9Announce(t, conn, ctx, root)
	budgetDeadHost(t, dir, "host")

	out, err := a.BatchRecoverRoot(ctx, root, BatchSharedHostProbe(dir))
	require.NoError(t, err)
	require.EqualValues(t, 1, out.Interrupted)
	require.EqualValues(t, 1, out.Notices)

	got, err := a.Read(ctx, "owner", root)
	require.NoError(t, err)
	require.Equal(t, "interrupted", got.Root.State)
	require.Equal(t, "host_lost", got.Root.OutcomeCode)
	require.Zero(t, got.Root.Wake)
}

// seedAdoptionRow installs one batch_adoptions row for a root in the given
// state (ADOPT-D fixtures; raw SQL matches the claim-fixture style of the
// resume package tests).
func seedAdoptionRow(t *testing.T, conn *sql.DB, ctx context.Context, root, state, claimHost string) {
	t.Helper()
	_, err := conn.ExecContext(ctx, `INSERT INTO batch_adoptions
		(root_id, epoch, claim_host_id, state, created_at, updated_at)
		VALUES (?, 1, ?, ?, 1, 1)`, root, claimHost, state)
	require.NoError(t, err)
}

// TestR9RecoveryFencedByActiveAdoption (ADOPT-D): an actively adopted
// (claimed/imported) root is fenced out of dead-host recovery BOTH at
// discovery (BatchRecoveryRoots and its batchRecoveryCandidateSQL mirror)
// and atomically inside the per-root writer-election transaction (the
// authoritative fence: adoption can land between listing and recovery).
// Released rows and roots without an adoption row keep the legacy behavior.
func TestR9RecoveryFencedByActiveAdoption(t *testing.T) {
	for _, state := range []string{"claimed", "imported", "released"} {
		t.Run(state, func(t *testing.T) {
			a, _, conn, dir, ctx := r9Stores(t)
			snap := batchStoreTestReserve(t, a, ctx)
			root := snap.Root.RootID
			r9Announce(t, conn, ctx, root)
			seedAdoptionRow(t, conn, ctx, root, state, "host-new")

			// Discovery: an active adoption never appears in the candidate
			// set (canonical query AND the Go-side mirror); released stays.
			active := state == "claimed" || state == "imported"
			cands, err := db.New(conn).BatchRecoveryRoots(ctx)
			require.NoError(t, err)
			seen := false
			for _, c := range cands {
				seen = seen || c.RootID == root
			}
			require.Equal(t, !active, seen, "adopted root must not be a discovery candidate")
			_, err = a.batchRecoveryCandidateByID(ctx, root)
			if active {
				require.ErrorIs(t, err, sql.ErrNoRows, "mirror must exclude the adopted root")
			} else {
				require.NoError(t, err, "released root stays a candidate")
			}

			// Atomic in-transaction fence: recover the root directly through
			// the per-root transaction, bypassing discovery, so this proves
			// the fence inside batchRecoverRoot, not the discovery exclusion.
			budgetDeadHost(t, dir, "host")
			if active {
				out, err := a.batchRecoverRoot(ctx, db.BatchNode{RootID: root, OwnerSessionID: "owner", HostID: "host"})
				require.NoError(t, err)
				require.Equal(t, BatchRecoveryOutcome{}, out, "active adoption must fence recovery atomically")
				got, err := a.Read(ctx, "owner", root)
				require.NoError(t, err)
				require.Len(t, got.Nodes, len(snap.Nodes))
				for _, n := range got.Nodes {
					require.Equal(t, "pending", n.State, "adopted root must be untouched")
				}
				var n int
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT count(*) FROM messages").Scan(&n))
				require.Zero(t, n, "no host_lost notice may be written")
				return
			}
			// Released (legacy behavior unchanged): recovery proceeds.
			out, err := a.BatchRecoverDeadHost(ctx, "host", BatchSharedHostProbe(dir))
			require.NoError(t, err)
			require.EqualValues(t, len(snap.Nodes), out.Interrupted, "released root recovers like a legacy root")
		})
	}
}

// adoptSnapshot dumps the byte-relevant rows of one adopted root (all
// batch_nodes rows and the adoption row) for before/after comparison.
// adoptSnapshot dumps EVERY column of EVERY row of all adoption-relevant
// tables (batch_nodes incl. outbox/sequence columns, batch_control_requests,
// batch_adoptions, session_notices) for exact before/after comparison.
func adoptSnapshot(t *testing.T, conn *sql.DB, ctx context.Context, root string) []string {
	t.Helper()
	var out []string
	for _, table := range []string{"batch_nodes", "batch_control_requests", "batch_adoptions", "session_notices"} {
		where := " WHERE root_id = ?1"
		if table == "session_notices" {
			where = " WHERE owner = ?1"
		}
		rows, err := conn.QueryContext(ctx, "SELECT * FROM "+table+where+" ORDER BY rowid", root)
		require.NoError(t, err)
		defer rows.Close()
		cols, err := rows.Columns()
		require.NoError(t, err)
		for rows.Next() {
			vals := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			require.NoError(t, rows.Scan(ptrs...))
			out = append(out, fmt.Sprintf("%s|%v", table, vals))
		}
		require.NoError(t, rows.Err())
	}
	return out
}

// TestR9RecoveryElectAdoptionFenceAndRelease (ADOPT-D round 2): the
// writer-election itself is the atomic adoption fence -- an ACTIVE
// (claimed/imported) adoption whose claim_host_id differs from the recovering
// host makes the elect return sql.ErrNoRows (nothing written anywhere), while
// a SAME-host active claim passes and is released, epoch unchanged and
// caller-supplied updated_at, in the same transaction as the legacy recovery
// writes (both the no-live early-return branch and the normal path).
func TestR9RecoveryElectAdoptionFenceAndRelease(t *testing.T) {
	t.Run("same-host-claim-recovers-and-releases", func(t *testing.T) {
		a, _, conn, dir, ctx := r9Stores(t)
		snap := batchStoreTestReserve(t, a, ctx)
		root := snap.Root.RootID
		r9Announce(t, conn, ctx, root)
		seedAdoptionRow(t, conn, ctx, root, "claimed", "host")
		// Same-host claimed root stays a DISCOVERY candidate.
		cands, err := db.New(conn).BatchRecoveryRoots(ctx)
		require.NoError(t, err)
		seen := false
		for _, c := range cands {
			seen = seen || c.RootID == root
		}
		require.True(t, seen, "same-host claimed root must remain a candidate")
		budgetDeadHost(t, dir, "host")
		out, err := a.BatchRecoverDeadHost(ctx, "host", BatchSharedHostProbe(dir))
		require.NoError(t, err)
		require.EqualValues(t, len(snap.Nodes), out.Interrupted, "same-host claim must pass the elect")
		var state string
		var epoch, updatedAt int64
		require.NoError(t, conn.QueryRowContext(ctx,
			"SELECT state, epoch, updated_at FROM batch_adoptions WHERE root_id=?", root).Scan(&state, &epoch, &updatedAt))
		require.Equal(t, "released", state)
		require.EqualValues(t, 1, epoch, "release must keep the epoch unchanged")
		require.Greater(t, updatedAt, int64(1), "updated_at must be caller-supplied, not the seeded 1")
		got, err := a.Read(ctx, "owner", root)
		require.NoError(t, err)
		require.Equal(t, "interrupted", got.Root.State, "legacy recovery ran")
	})
	t.Run("same-host-imported-released-no-live-branch", func(t *testing.T) {
		a, _, conn, dir, ctx := r9Stores(t)
		snap := batchStoreTestReserve(t, a, ctx)
		root := snap.Root.RootID
		r9Announce(t, conn, ctx, root)
		seedAdoptionRow(t, conn, ctx, root, "imported", "host")
		// Force the terminal (no-live) early-return branch: settle every node.
		updates := make([]db.ProjectBatchNodeParams, 0, len(snap.Nodes))
		for _, n := range snap.Nodes {
			updates = append(updates, batchStoreTestUpdate(n.NodeID, "completed"))
		}
		require.NoError(t, a.Project(ctx, BatchProjection{Host: "host", Sequence: 2, Roots: []BatchRootProjection{{Owner: "owner", Root: root, Updates: updates}}}))
		budgetDeadHost(t, dir, "host")
		// A settled announced root is not a discovery candidate (legacy
		// semantics), so drive the per-root transaction directly to reach
		// the terminal (no-live) early-return branch.
		out, err := a.batchRecoverRoot(ctx, db.BatchNode{RootID: root, OwnerSessionID: "owner", HostID: "host"})
		require.NoError(t, err)
		require.Equal(t, BatchRecoveryOutcome{Controls: 0}, out)
		var state string
		require.NoError(t, conn.QueryRowContext(ctx,
			"SELECT state FROM batch_adoptions WHERE root_id=?", root).Scan(&state))
		require.Equal(t, "released", state, "no-live early-return branch must commit the release too")
	})
	t.Run("foreign-claim-elect-fence-byte-identical", func(t *testing.T) {
		a, _, conn, dir, ctx := r9Stores(t)
		snap := batchStoreTestReserve(t, a, ctx)
		root := snap.Root.RootID
		r9Announce(t, conn, ctx, root)
		// Deliberately inconsistent store: the root is still on dead host
		// "host" but its adoption row claims a DIFFERENT host.
		seedAdoptionRow(t, conn, ctx, root, "claimed", "host-other")
		before := adoptSnapshot(t, conn, ctx, root)
		budgetDeadHost(t, dir, "host")
		// The public sweep is masked here by the discovery exclusion, so the
		// ELECT-ONLY guard is proven by driving the per-root transaction
		// directly against the deliberately inconsistent store.
		out, err := a.batchRecoverRoot(ctx, db.BatchNode{RootID: root, OwnerSessionID: "owner", HostID: "host"})
		require.NoError(t, err)
		require.Equal(t, BatchRecoveryOutcome{}, out, "foreign claim must fence recovery at the elect")
		sweepOut, err := a.BatchRecoverDeadHost(ctx, "host", BatchSharedHostProbe(dir))
		require.NoError(t, err)
		require.Equal(t, BatchRecoveryOutcome{}, sweepOut)
		require.Equal(t, before, adoptSnapshot(t, conn, ctx, root), "fenced case must be byte-identical")
		// Release keeps its host match: recovering host "host" must never
		// release host-other's claim (the elect-only guard's write side).
		n, err := db.New(conn).BatchRecoveryReleaseAdoption(ctx, db.BatchRecoveryReleaseAdoptionParams{RootID: root, ClaimHost: "host", UpdatedAt: 5})
		require.NoError(t, err)
		require.Zero(t, n, "release must not match a foreign claim host")
		var state string
		require.NoError(t, conn.QueryRowContext(ctx,
			"SELECT state FROM batch_adoptions WHERE root_id=?", root).Scan(&state))
		require.Equal(t, "claimed", state)
	})
	t.Run("claimant-dead-recovery-release-reclaim", func(t *testing.T) {
		a, _, conn, dir, ctx := r9Stores(t)
		snap := batchStoreTestReserve(t, a, ctx)
		root := snap.Root.RootID
		r9Announce(t, conn, ctx, root)
		claimed, err := resume.ClaimBatchRoot(ctx, conn, resume.AdoptClaim{
			RootID: root, ClaimantHostID: "host-claim", NewRunnerID: "runner-new",
			OldHostID: "host", Verdict: resume.VerdictDead, ExpectedEpoch: 0, Now: 7,
		})
		require.NoError(t, err)
		require.Equal(t, resume.AdoptionClaimed, claimed.State)
		require.EqualValues(t, 1, claimed.Epoch)
		budgetDeadHost(t, dir, "host-claim")
		out, err := a.BatchRecoverDeadHost(ctx, "host-claim", BatchSharedHostProbe(dir))
		require.NoError(t, err)
		require.EqualValues(t, len(snap.Nodes), out.Interrupted, "claimant-dead: same-host claim recovers")
		var state string
		var epoch, updatedAt int64
		require.NoError(t, conn.QueryRowContext(ctx,
			"SELECT state, epoch, updated_at FROM batch_adoptions WHERE root_id=?", root).Scan(&state, &epoch, &updatedAt))
		require.Equal(t, "released", state)
		require.EqualValues(t, 1, epoch, "release keeps epoch for the reclaim")
		require.Greater(t, updatedAt, int64(7), "updated_at must move past the claim's timestamp")
		reclaimed, err := resume.ClaimBatchRoot(ctx, conn, resume.AdoptClaim{
			RootID: root, ClaimantHostID: "host-claim2", NewRunnerID: "runner-new2",
			OldHostID: "host-claim", Verdict: resume.VerdictDead, ExpectedEpoch: 1, Now: 9,
		})
		require.NoError(t, err)
		require.EqualValues(t, 2, reclaimed.Epoch, "reclaim at the observed epoch succeeds")
	})
}

// TestR9RecoveryAdoptionDeletionAndMixed (ADOPT-D acceptance gaps):
//  1. same-host active adoption on an UNANNOUNCED non-CLI root: the legacy
//     subtree deletion cascades the batch_adoptions row with the root, so the
//     post-recovery release affects 0 rows -- recovery must keep the legacy
//     deletion and NOT roll back.
//  2. mixed all-or-nothing: a dead host holding one foreign-adopted
//     (protected) root and one legacy root recovers ONLY the legacy root,
//     leaving the protected root byte-identical across every relevant table.
func TestR9RecoveryAdoptionDeletionAndMixed(t *testing.T) {
	t.Run("same-host-claimed-unannounced-deletion-cascade", func(t *testing.T) {
		a, _, conn, dir, ctx := r9Stores(t)
		snap := batchStoreTestReserve(t, a, ctx)
		root := snap.Root.RootID
		seedAdoptionRow(t, conn, ctx, root, "claimed", "host")
		budgetDeadHost(t, dir, "host")
		out, err := a.BatchRecoverDeadHost(ctx, "host", BatchSharedHostProbe(dir))
		require.NoError(t, err, "cascade release no-op must not roll back the deletion")
		require.EqualValues(t, 1, out.DeletedRoots, "legacy unannounced non-CLI deletion preserved")
		require.Zero(t, out.Interrupted)
		var nodes, adoptions int
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT count(*) FROM batch_nodes").Scan(&nodes))
		require.Zero(t, nodes, "whole subtree deleted")
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT count(*) FROM batch_adoptions").Scan(&adoptions))
		require.Zero(t, adoptions, "adoption row cascaded with the root")
	})
	t.Run("mixed-protected-and-legacy-all-or-nothing", func(t *testing.T) {
		a, _, conn, dir, ctx := r9Stores(t)
		protected := batchStoreTestReserve(t, a, ctx)
		r9Announce(t, conn, ctx, protected.Root.RootID)
		p2 := batchStoreTestReservation()
		p2.ToolCallID = "call-2"
		p2.InputHash = "hash-2"
		p2.Sequence = 2
		r2, err := a.Reserve(ctx, p2)
		require.NoError(t, err)
		legacy := r2.Snapshot
		r9Announce(t, conn, ctx, legacy.Root.RootID)
		seedAdoptionRow(t, conn, ctx, protected.Root.RootID, "claimed", "host-other")
		before := adoptSnapshot(t, conn, ctx, protected.Root.RootID)
		budgetDeadHost(t, dir, "host")
		out, err := a.BatchRecoverDeadHost(ctx, "host", BatchSharedHostProbe(dir))
		require.NoError(t, err)
		require.EqualValues(t, len(legacy.Nodes), out.Interrupted, "legacy root recovered")
		require.Zero(t, out.DeletedRoots)
		got, err := a.Read(ctx, "owner", legacy.Root.RootID)
		require.NoError(t, err)
		require.Equal(t, "interrupted", got.Root.State)
		require.Equal(t, before, adoptSnapshot(t, conn, ctx, protected.Root.RootID),
			"protected root must be byte-identical across all relevant tables")
		var state string
		require.NoError(t, conn.QueryRowContext(ctx,
			"SELECT state FROM batch_adoptions WHERE root_id=?", protected.Root.RootID).Scan(&state))
		require.Equal(t, "claimed", state, "foreign adoption untouched")
	})
}

// adoptClaimSnapshot dumps EVERY column of EVERY row of the claim-relevant
// tables for one adopted root: root-scoped rows (batch_nodes incl. outbox and
// sequence columns, batch_control_requests, batch_adoptions,
// batch_timeout_checkins) plus the rootless checkpoint row the claim moved to
// the claimant identity (host_id+runner_id keyed). Ordered by rowid for an
// exact before/after byte comparison.
func adoptClaimSnapshot(t *testing.T, conn *sql.DB, ctx context.Context, root, claimHost, claimRunner string) []string {
	t.Helper()
	var out []string
	dump := func(query string, args ...any) {
		rows, err := conn.QueryContext(ctx, query, args...)
		require.NoError(t, err)
		defer rows.Close()
		cols, err := rows.Columns()
		require.NoError(t, err)
		for rows.Next() {
			vals := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			require.NoError(t, rows.Scan(ptrs...))
			out = append(out, fmt.Sprintf("%v", vals))
		}
		require.NoError(t, rows.Err())
	}
	for _, table := range []string{"batch_nodes", "batch_control_requests", "batch_adoptions", "batch_timeout_checkins"} {
		dump("SELECT * FROM "+table+" WHERE root_id = ?1 ORDER BY rowid", root)
	}
	dump("SELECT * FROM batch_runner_checkpoints WHERE host_id = ?1 AND runner_id = ?2 ORDER BY rowid", claimHost, claimRunner)
	return out
}

// allCheckpointsSnapshot dumps EVERY row of batch_runner_checkpoints for an
// exact before/after comparison across all host/runner identities.
func allCheckpointsSnapshot(t *testing.T, conn *sql.DB, ctx context.Context) []string {
	t.Helper()
	var out []string
	rows, err := conn.QueryContext(ctx, "SELECT * FROM batch_runner_checkpoints ORDER BY rowid")
	require.NoError(t, err)
	defer rows.Close()
	cols, err := rows.Columns()
	require.NoError(t, err)
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		require.NoError(t, rows.Scan(ptrs...))
		out = append(out, fmt.Sprintf("%v", vals))
	}
	require.NoError(t, rows.Err())
	return out
}

// TestR9RecoveryDeadHostSkipsClaimReboundRoot (ADOPT-D round 3, end-to-end):
// two REAL roots on dead host "host"; root A is actively adopted by live
// claimant C through the REAL resume.ClaimBatchRoot, which rebinds A's
// host-keyed rows (batch_nodes, batch_control_requests, checkpoints,
// check-ins) and writes A's adoption row; root B stays legacy on "host".
// The claimant host-claim is held LIVE (file lock) during recovery, so the
// sweep of "host" must recover B while leaving A byte-identical across every
// relevant table -- including session_notices and the FULL
// batch_runner_checkpoints content, covering both the claimant identity
// (host-claim/runner-claim) and the old identity (host/runner-a).
// Revert-check: removing the adoption fence from dead-host recovery makes
// this fail -- A's batch_nodes would flip to interrupted/host_lost on host
// "host" (or the sweep would error), and the byte-identical snapshot breaks.
func TestR9RecoveryDeadHostSkipsClaimReboundRoot(t *testing.T) {
	a, _, conn, dir, ctx := r9Stores(t)
	// Root A: real fixture root on host "host", announced, with runner
	// identity so its checkpoint/check-in rows are exercisable.
	snapA := batchStoreTestReserve(t, a, ctx)
	rootA := snapA.Root.RootID
	r9Announce(t, conn, ctx, rootA)
	_, err := conn.ExecContext(ctx, `UPDATE batch_nodes SET runner_id='runner-a' WHERE root_id=?`, rootA)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `INSERT INTO batch_runner_checkpoints
		(host_id, runner_id, sequence, event_type, final, created_at, updated_at)
		VALUES ('host', 'runner-a', 5, '', 0, 1, 1)`)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `INSERT INTO batch_timeout_checkins
		(root_id, node_id, host_id, token, kind, owner_session_id, created_at)
		VALUES (?, ?, 'host', 0, 'pimCheckin', 'owner', 1)`, rootA, snapA.Root.NodeID)
	require.NoError(t, err)
	// Root B: a second real root left legacy on host "host".
	pB := batchStoreTestReservation()
	pB.ToolCallID = "call-legacy-b"
	pB.InputHash = "hash-legacy-b"
	pB.Sequence = 2
	rB, err := a.Reserve(ctx, pB)
	require.NoError(t, err)
	snapB := rB.Snapshot
	rootB := snapB.Root.RootID
	r9Announce(t, conn, ctx, rootB)

	// Active adoption for A: REAL claim API rebinding host-keyed rows to C.
	claimed, err := resume.ClaimBatchRoot(ctx, conn, resume.AdoptClaim{
		RootID: rootA, ClaimantHostID: "host-claim", NewRunnerID: "runner-claim",
		OldHostID: "host", Verdict: resume.VerdictDead, ExpectedEpoch: 0, Now: 7,
	})
	require.NoError(t, err)
	require.Equal(t, resume.AdoptionClaimed, claimed.State)
	require.EqualValues(t, 1, claimed.Epoch)

	// Baseline AFTER the rebind: everything recovery must not touch.
	// The claimant host is LIVE (held file lock) during recovery of "host".
	lock, err := sessionlock.TryAcquireFileLock(sessionhosts.HostLockPath(dir, "host-claim"))
	require.NoError(t, err)
	defer func() { require.NoError(t, lock.Release()) }()
	before := adoptClaimSnapshot(t, conn, ctx, rootA, "host-claim", "runner-claim")
	noticesBefore := adoptSnapshot(t, conn, ctx, "owner")
	checkpointsBefore := allCheckpointsSnapshot(t, conn, ctx)
	var hostID, runnerID string
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT DISTINCT host_id, runner_id FROM batch_nodes WHERE root_id=?", rootA).Scan(&hostID, &runnerID))
	require.Equal(t, "host-claim", hostID, "claim must rebind A's nodes to claimant C")
	require.Equal(t, "runner-claim", runnerID)
	var oldCheckpoints int
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_runner_checkpoints WHERE host_id='host' AND runner_id='runner-a'").Scan(&oldCheckpoints))
	require.Zero(t, oldCheckpoints, "old checkpoint row moved with the claim")

	budgetDeadHost(t, dir, "host")
	out, err := a.BatchRecoverDeadHost(ctx, "host", BatchSharedHostProbe(dir))
	require.NoError(t, err)
	require.EqualValues(t, len(snapB.Nodes), out.Interrupted, "legacy root B recovered, adopted root A fenced")
	require.EqualValues(t, 1, out.Notices, "exactly one host_lost notice: B's")
	require.Zero(t, out.DeletedRoots)

	// A byte-identical across every relevant table.
	require.Equal(t, before, adoptClaimSnapshot(t, conn, ctx, rootA, "host-claim", "runner-claim"),
		"actively adopted root A must be byte-identical after dead-host recovery")
	require.Equal(t, noticesBefore, adoptSnapshot(t, conn, ctx, "owner"),
		"session_notices must be untouched by the sweep of host")
	require.Equal(t, checkpointsBefore, allCheckpointsSnapshot(t, conn, ctx),
		"no batch_runner_checkpoints row (claimant or old identity) may move")
	// A's claim is still active on claimant C.
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT state, claim_host_id, epoch FROM batch_adoptions WHERE root_id=?", rootA).
		Scan(&hostID, &runnerID, new(int64)))
	require.Equal(t, "claimed", hostID)
	require.Equal(t, "host-claim", runnerID)
	// A's checkpoint/check-in identity rows still live on the claimant.
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT sequence FROM batch_runner_checkpoints WHERE host_id='host-claim' AND runner_id='runner-claim'").Scan(&oldCheckpoints))
	require.EqualValues(t, 5, oldCheckpoints, "checkpoint floor preserved byte-identically")

	// B recovered to the expected literal states.
	got, err := a.Read(ctx, "owner", rootB)
	require.NoError(t, err)
	require.Equal(t, "interrupted", got.Root.State)
	require.Equal(t, "host_lost", got.Root.OutcomeCode)
	require.Zero(t, got.Root.Wake)
	require.Equal(t, "pending", got.Root.Delivery)
	for _, node := range got.Nodes {
		require.Equal(t, "interrupted", node.State)
		require.Equal(t, "host_lost", node.OutcomeCode)
	}
	// Exactly one durable node notice exists overall: B's (A wrote none).
	var notices int
	for _, node := range got.Nodes {
		if node.NoticeSelected == 1 {
			notices++
		}
	}
	require.Equal(t, 1, notices)
}

// TestBatchRequestStopSettlesDeadHostRootThroughSharedSettle: rush batch stop
// on a root of a provably dead host settles it through the same per-root
// settlement the in-session path uses and wakes the owning session's model.
func TestBatchRequestStopSettlesDeadHostRootThroughSharedSettle(t *testing.T) {
	a, _, conn, dir, ctx := r9Stores(t)
	p := batchStoreTestReservation()
	res, err := a.Reserve(ctx, p)
	require.NoError(t, err)
	root := res.Snapshot.Root.RootID
	_, err = conn.ExecContext(ctx, `UPDATE batch_nodes SET host_id = ? WHERE root_id = ?`, "dead-stop-host", root)
	require.NoError(t, err)
	r9Announce(t, conn, ctx, root)
	lk, err := sessionlock.TryAcquireFileLock(sessionhosts.HostLockPath(dir, "dead-stop-host"))
	require.NoError(t, err)
	require.NoError(t, lk.Release())

	target := BatchControlTarget{Owner: "owner", Host: "dead-stop-host", Root: root, Node: root}
	_, err = a.BatchRequestStop(ctx, target, BatchSharedHostProbe(dir))
	require.ErrorIs(t, err, ErrBatchControlStale)
	require.ErrorIs(t, err, ErrBatchControlHostDeadSettled)
	var foreign int
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_nodes WHERE root_id = ? AND node_id <> root_id AND outcome_summary LIKE '%Files left on disk%'`, root).Scan(&foreign))
	require.Zero(t, foreign, "descendants keep their own outcome summary")

	var state, outcome string
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT state, outcome_code FROM batch_nodes WHERE node_id = ?`, root).Scan(&state, &outcome))
	require.Equal(t, "interrupted", state, "the dead host's root must settle terminal")
	require.Equal(t, "host_lost", outcome)
	var wake int
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT wake FROM batch_nodes WHERE node_id = ?`, root).Scan(&wake))
	require.Equal(t, 1, wake, "the dead-host settle must wake the owning session's model")
}
