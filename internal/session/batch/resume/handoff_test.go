package resume

// handoff_test.go -- PORTABLE HANDOFF lane (#handoff) against a REAL SQLite
// store: CommitHandoff's fenced install of the reserved (root, epoch 1,
// PortableOwner, "claimed") row, and ClaimHandedOffRoot's epoch-fenced
// reclaim plus the ordinary host-keyed rebind. Fixture patterns reuse the
// ADOPT-B claim fixture (claimFixture, dumpAll, countFKViolations).

import (
	"context"
	"database/sql"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/db/dbtest"
	"github.com/PHPCraftdream/rush/internal/store/db/storepath"
)

// handoffStamp is a valid portable admission stamp for the fixture roots.
func handoffStamp() RootProfile {
	return RootProfile{
		ProfileVersion: "v1", EndpointKind: "invoking_process",
		PrincipalKind: "human", PrincipalID: "principal-1",
		ScopeKey: "scope-1", CreatedAt: 1,
	}
}

// stampHandoffRoot records the portable stamp of one fixture root.
func stampHandoffRoot(t *testing.T, ctx context.Context, conn *sql.DB, rootID string) {
	t.Helper()
	// The profile row FKs to batch_resume_roots: the mode row comes first
	// (same discipline as the intake tests).
	require.NoError(t, RecordRootModeTx(ctx, db.New(conn), rootID, ModeResumable, "spec-"+rootID))
	require.NoError(t, RecordRootProfileTx(ctx, db.New(conn), rootID, "owner", handoffStamp()))
}

// handoffFor is the CommitHandoff input for fixture root r1: the caller
// observed root_sequence 11 on the root batch_nodes row (claimFixture).
func handoffFor(rev, now int64) Handoff {
	return Handoff{
		RootID: "r1", Owner: "owner", Host: "host-old", Runner: "runner-old",
		ObservedRevision: rev, Now: now,
	}
}

// takerClaim is the ClaimHandedOffRoot input for a handed-off r1: the
// reserved row sits at epoch 1, the rows sit on host-old.
func takerClaim(claimant string, epoch, now int64) AdoptClaim {
	return AdoptClaim{
		RootID: "r1", ClaimantHostID: claimant, NewRunnerID: "runner-new",
		OldHostID: "host-old", Verdict: VerdictDead, ExpectedEpoch: epoch, Now: now,
	}
}

// seedHandoff commits the portable handoff of fixture root r1 (stamp first),
// returning the committed adoption.
func seedHandoff(t *testing.T, ctx context.Context, conn *sql.DB) Adoption {
	t.Helper()
	stampHandoffRoot(t, ctx, conn, "r1")
	got, err := CommitHandoff(ctx, conn, handoffFor(11, 50))
	require.NoError(t, err)
	return got
}

// secondConn opens one independent physical connection with the production
// writer pragmas, for the two-writer duels.
func secondConn(t *testing.T, dir string) *sql.DB {
	t.Helper()
	raced, err := sql.Open("sqlite", dbtest.DSN(storepath.StoreV1Path(dir))+
		"&_pragma=busy_timeout(10000)&_txlock=immediate&_pragma=foreign_keys(ON)")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, raced.Close()) })
	return raced
}

// TestHandoffClaimFixtureTwoWriters: two concurrent CommitHandoff calls at
// ONE observed revision race from independent connections behind a
// deterministic start barrier. Exactly one wins and installs the reserved
// row (epoch 1, PortableOwner, claimed); the loser is the typed root-CAS
// loss ErrHandoffStale and writes nothing.
func TestHandoffClaimFixtureTwoWriters(t *testing.T) {
	t.Parallel()
	conn, ctx, dir := claimFixture(t)
	stampHandoffRoot(t, ctx, conn, "r1")
	raced := secondConn(t, dir)
	results := make(chan error, 2)
	conns := []*sql.DB{conn, raced}
	var winners int
	var wonAdoption Adoption
	var mu sync.Mutex
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range conns {
		wg.Add(1)
		go func(c *sql.DB) {
			defer wg.Done()
			<-start
			got, err := CommitHandoff(ctx, c, handoffFor(11, 50))
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				winners++
				wonAdoption = got
			}
			results <- err
		}(conns[i])
	}
	close(start)
	wg.Wait()
	close(results)
	var losers int
	for err := range results {
		if err != nil {
			require.ErrorIs(t, err, ErrHandoffStale, "loser error: %v", err)
			losers++
		}
	}
	require.Equal(t, 1, winners, "exactly one handoff winner")
	require.Equal(t, 1, losers, "exactly one typed stale loss")
	require.Equal(t, Adoption{
		RootID: "r1", Epoch: 1, ClaimHostID: PortableOwner, State: AdoptionClaimed,
		CreatedAt: 50, UpdatedAt: 50,
	}, wonAdoption, "the winner reports the reserved claim")
	// Exactly one committed row: the reserved owner at epoch 1.
	var n int
	var epoch int64
	var host, state string
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*), COALESCE(max(epoch),0), COALESCE(max(claim_host_id),''), "+
			"COALESCE(max(state),'') FROM batch_adoptions").
		Scan(&n, &epoch, &host, &state))
	require.Equal(t, 1, n, "exactly one adoption row committed")
	require.Equal(t, int64(1), epoch)
	require.Equal(t, PortableOwner, host)
	require.Equal(t, AdoptionClaimed, state)
	require.Equal(t, 0, countFKViolations(t, ctx, conn), "FK integrity clean after the duel")
}

// TestHandoffStaleAfterAdvance: the root already advanced past the caller's
// observed revision, so the CAS fence misses: typed ErrHandoffStale and NO
// adoption row anywhere.
func TestHandoffStaleAfterAdvance(t *testing.T) {
	t.Parallel()
	conn, ctx, _ := claimFixture(t)
	stampHandoffRoot(t, ctx, conn, "r1")
	_, err := conn.ExecContext(ctx,
		"UPDATE batch_nodes SET root_sequence = 12 WHERE node_id='r1'")
	require.NoError(t, err)
	got, err := CommitHandoff(ctx, conn, handoffFor(11, 50))
	require.ErrorIs(t, err, ErrHandoffStale, "stale revision must lose: err=%v", err)
	require.Equal(t, Adoption{}, got, "a loss returns the zero adoption")
	var n int
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_adoptions").Scan(&n))
	require.Equal(t, 0, n, "a stale handoff must write no adoption row")
}

// TestHandoffUnstampedRefused: the portable stamp is missing, so the
// handoff is refused typed ErrHandoffNotPortable and NOTHING changes: the
// full-row snapshot of every host-keyed table plus the adoption table is
// byte-identical before and after.
func TestHandoffUnstampedRefused(t *testing.T) {
	t.Parallel()
	conn, ctx, _ := claimFixture(t)
	before := dumpAll(t, ctx, conn)
	_, err := CommitHandoff(ctx, conn, handoffFor(11, 50))
	require.ErrorIs(t, err, ErrHandoffNotPortable, "unstamped root: err=%v", err)
	require.Equal(t, before, dumpAll(t, ctx, conn),
		"an unstamped handoff must write nothing at all")
}

// TestHandoffExistingAdoptionLost: an existing adoption row (any holder)
// refuses the handoff typed ErrClaimLost, and the whole store -- including
// that adoption row and the root's sequence -- is byte-identical after the
// rollback.
func TestHandoffExistingAdoptionLost(t *testing.T) {
	t.Parallel()
	conn, ctx, _ := claimFixture(t)
	stampHandoffRoot(t, ctx, conn, "r1")
	_, err := conn.ExecContext(ctx, `INSERT INTO batch_adoptions
		(root_id, epoch, claim_host_id, state, dispatch_host_id, dispatch_epoch, created_at, updated_at)
		VALUES ('r1', 4, 'host-elsewhere', 'claimed', '', 0, 3, 3)`)
	require.NoError(t, err)
	before := dumpAll(t, ctx, conn)
	_, err = CommitHandoff(ctx, conn, handoffFor(11, 50))
	require.ErrorIs(t, err, ErrClaimLost, "existing adoption row: err=%v", err)
	require.Equal(t, before, dumpAll(t, ctx, conn),
		"the adoption-loss handoff must roll back to the byte (root_sequence included)")
	var seq int64
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT root_sequence FROM batch_nodes WHERE node_id='r1'").Scan(&seq))
	require.Equal(t, int64(11), seq, "the CAS bump must roll back with the loss")
}

// TestHandoffSecondRootByteIdentical: committing the handoff of r1 must not
// change a single byte of the OTHER root r2's rows (same old host), across
// all four host-keyed tables.
func TestHandoffSecondRootByteIdentical(t *testing.T) {
	t.Parallel()
	conn, ctx, _ := claimFixture(t)
	beforeR2 := dumpOtherRoot(t, ctx, conn, "r2")
	seedHandoff(t, ctx, conn)
	require.Equal(t, beforeR2, dumpOtherRoot(t, ctx, conn, "r2"),
		"the other root's full rows must be byte-identical across all four tables")
	var n int
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_nodes WHERE root_id='r2' AND host_id='host-old'").Scan(&n))
	require.Equal(t, 2, n, "witness root r2 stays untouched on the old host")
}

// TestHandoffFKCheckEmpty: after a successful handoff commit,
// PRAGMA foreign_key_check is empty -- the single reserved row left every
// referenced table consistent.
func TestHandoffFKCheckEmpty(t *testing.T) {
	t.Parallel()
	conn, ctx, _ := claimFixture(t)
	seedHandoff(t, ctx, conn)
	require.Equal(t, 0, countFKViolations(t, ctx, conn),
		"PRAGMA foreign_key_check must be empty after the handoff commit")
}

// TestHandoffClaimTwoConcurrent: two takers race to reclaim the handed-off
// r1 at ExpectedEpoch 1 from independent connections behind one start
// barrier. Exactly one wins at Epoch 2 on its own claimant host; the loser
// is typed ErrClaimLost and committed nothing.
func TestHandoffClaimTwoConcurrent(t *testing.T) {
	t.Parallel()
	conn, ctx, dir := claimFixture(t)
	seedHandoff(t, ctx, conn)
	raced := secondConn(t, dir)
	results := make(chan error, 2)
	conns := []*sql.DB{conn, raced}
	hosts := []string{"host-new", "host-other"}
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range conns {
		wg.Add(1)
		go func(c *sql.DB, host string) {
			defer wg.Done()
			<-start
			_, err := ClaimHandedOffRoot(ctx, c, takerClaim(host, 1, 99))
			results <- err
		}(conns[i], hosts[i])
	}
	close(start)
	wg.Wait()
	close(results)
	var winners, losers int
	for err := range results {
		if err == nil {
			winners++
		} else {
			require.ErrorIs(t, err, ErrClaimLost, "loser error: %v", err)
			losers++
		}
	}
	require.Equal(t, 1, winners, "exactly one handoff-claim winner")
	require.Equal(t, 1, losers, "exactly one typed loss")
	// The committed row names the winner at epoch 2.
	var epoch int64
	var host, state string
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT epoch, claim_host_id, state FROM batch_adoptions WHERE root_id='r1'").
		Scan(&epoch, &host, &state))
	require.Equal(t, int64(2), epoch, "the winner stores observed 1 + 1")
	require.Equal(t, AdoptionClaimed, state)
	require.Contains(t, hosts, host, "the committed claimant must be one of the racers")
}

// TestHandoffClaimRefusals: the pure validator refuses the unknown and self
// verdicts BEFORE any DB work (typed ErrClaimRefusedUnknown /
// ErrClaimRefusedSelf chaining ErrClaimRefused), with zero writes: the full
// row snapshot is byte-identical before and after.
func TestHandoffClaimRefusals(t *testing.T) {
	t.Parallel()
	conn, ctx, _ := claimFixture(t)
	seedHandoff(t, ctx, conn)
	before := dumpAll(t, ctx, conn)
	unknown := takerClaim("host-new", 1, 99)
	unknown.Verdict = VerdictUnknown
	_, err := ClaimHandedOffRoot(ctx, conn, unknown)
	require.ErrorIs(t, err, ErrClaimRefusedUnknown, "unknown verdict: err=%v", err)
	require.ErrorIs(t, err, ErrClaimRefused, "unknown verdict chains the common refusal")
	self := takerClaim("host-new", 1, 99)
	self.Verdict = VerdictSelf
	_, err = ClaimHandedOffRoot(ctx, conn, self)
	require.ErrorIs(t, err, ErrClaimRefusedSelf, "self verdict: err=%v", err)
	require.ErrorIs(t, err, ErrClaimRefused, "self verdict chains the common refusal")
	require.Equal(t, before, dumpAll(t, ctx, conn),
		"the verdict refusals must write nothing at all")
	var epoch int64
	var host string
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT epoch, claim_host_id FROM batch_adoptions WHERE root_id='r1'").
		Scan(&epoch, &host))
	require.Equal(t, int64(1), epoch, "the reserved row must be untouched")
	require.Equal(t, PortableOwner, host, "the reserved owner must be untouched")
}

// TestHandoffClaimStaleEpoch: the reserved row moved on to epoch 2 (a later
// handoff of the same root) while a taker still holds epoch 1. The stale
// claim loses with ErrClaimLost and writes nothing; the fresh epoch wins.
func TestHandoffClaimStaleEpoch(t *testing.T) {
	t.Parallel()
	conn, ctx, _ := claimFixture(t)
	seedHandoff(t, ctx, conn)
	_, err := conn.ExecContext(ctx, `UPDATE batch_adoptions SET epoch = 2 WHERE root_id = 'r1'`)
	require.NoError(t, err)
	before := dumpAll(t, ctx, conn)
	_, err = ClaimHandedOffRoot(ctx, conn, takerClaim("host-new", 1, 99))
	require.ErrorIs(t, err, ErrClaimLost, "stale epoch: err=%v", err)
	require.Equal(t, before, dumpAll(t, ctx, conn), "the stale claim must write nothing")
	got, err := ClaimHandedOffRoot(ctx, conn, takerClaim("host-new", 2, 99))
	require.NoError(t, err)
	require.Equal(t, int64(3), got.Epoch, "the fresh claim stores observed 2 + 1")
}

// TestHandoffClaimRebind: after a winning reclaim, every host-keyed row of
// r1 sits on the claimant identity; the old checkpoint rows are gone and
// their sequence floor is preserved on the claimant's checkpoint row.
func TestHandoffClaimRebind(t *testing.T) {
	t.Parallel()
	conn, ctx, _ := claimFixture(t)
	seedHandoff(t, ctx, conn)
	got, err := ClaimHandedOffRoot(ctx, conn, takerClaim("host-new", 1, 99))
	require.NoError(t, err)
	require.Equal(t, AdoptionClaimed, got.State)
	require.Equal(t, int64(2), got.Epoch)
	require.Equal(t, "host-new", got.ClaimHostID)
	var n int
	// batch_nodes: all three r1 rows rebound to the claimant identity.
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_nodes WHERE root_id='r1' AND host_id='host-new' "+
			"AND runner_id='runner-new'").Scan(&n))
	require.Equal(t, 3, n, "root + two children rebound with the new identity")
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_nodes WHERE root_id='r1' AND host_id='host-old'").Scan(&n))
	require.Equal(t, 0, n, "no r1 node row stays on the old host")
	// batch_control_requests rebound.
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_control_requests WHERE root_id='r1' AND host_id='host-new' "+
			"AND runner_id='runner-new'").Scan(&n))
	require.Equal(t, 1, n)
	// batch_timeout_checkins rebound.
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_timeout_checkins WHERE root_id='r1' AND host_id='host-new'").Scan(&n))
	require.Equal(t, 1, n)
	// Old checkpoint rows: both r1-only old runners (runner-old floor 7,
	// runner-old2 floor 3) are gone from the old host.
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_runner_checkpoints WHERE host_id='host-old' "+
			"AND runner_id IN ('runner-old', 'runner-old2')").Scan(&n))
	require.Equal(t, 0, n, "r1's old checkpoint rows must move away entirely")
	// The claimant's checkpoint row preserves the floor: max(7, 3) = 7,
	// and no lower seed exists on the claimant identity.
	var seq int64
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*), COALESCE(max(sequence),0) FROM batch_runner_checkpoints "+
			"WHERE host_id='host-new' AND runner_id='runner-new'").Scan(&n, &seq))
	require.Equal(t, 1, n, "exactly one collapsed checkpoint row on the claimant")
	require.Equal(t, int64(7), seq, "the floor is preserved as the max of the moved rows")
	// r2 isolation: the witness root stays on the old host untouched.
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_nodes WHERE root_id='r2' AND host_id='host-old'").Scan(&n))
	require.Equal(t, 2, n, "witness root r2 untouched")
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_runner_checkpoints WHERE host_id='host-old' "+
			"AND runner_id='runner-r2' AND sequence=9").Scan(&n))
	require.Equal(t, 1, n, "r2's own checkpoint row untouched")
	require.Equal(t, 0, countFKViolations(t, ctx, conn), "FK integrity clean after the rebind")
}

// TestPauseHandoffNotPausedWritesNothing: a stamped root without parked leaves
// is refused as not portable and the root CAS rolls back with it.
func TestPauseHandoffNotPausedWritesNothing(t *testing.T) {
	t.Parallel()
	conn, ctx, _ := claimFixture(t)
	stampHandoffRoot(t, ctx, conn, "r1")
	before := dumpAll(t, ctx, conn)
	err := CommitPauseHandoff(ctx, conn, handoffFor(11, 50))
	require.ErrorIs(t, err, ErrHandoffNotPortable)
	require.Equal(t, before, dumpAll(t, ctx, conn))
}
