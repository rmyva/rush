package resume

// adopt_claim_b_test.go -- ADOPT-B (#293) dormant single-winner claim and
// transactional host-keyed-row rebind against a REAL SQLite store (fresh
// schema through the production pool). No production caller exists; these
// tests are the only consumers of ClaimBatchRoot.

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/db/dbtest"
	"github.com/PHPCraftdream/rush/internal/store/db/storepath"
)

// claimFixture seeds a fully migrated store with two roots on the SAME old
// host: root r1 (the claim target; two child nodes on two distinct old
// runners, one control request, two checkpoint rows, one timeout checkin)
// and root r2 (the same-host isolation witness: its own child node, control
// request, runner and checkpoint row, timeout checkin). All FKs satisfied.
func claimFixture(t *testing.T) (*sql.DB, context.Context, string) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	pooled, err := db.Connect(ctx, dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(pooled)) })
	_, err = pooled.ExecContext(ctx, `
		INSERT INTO sessions (id, title, message_count, prompt_tokens, completion_tokens, cost, updated_at, created_at)
			VALUES ('owner', 'owner', 0, 0, 0, 0, 1, 1);
		INSERT INTO batch_nodes (node_id, root_id, owner_session_id, host_id, runner_id, ordinal, kind, mode,
			tool_call_id, input_hash, state, root_sequence, projection_sequence, created_at, updated_at)
			VALUES ('r1', 'r1', 'owner', 'host-old', 'runner-old', 0, 'batch', 'parallel', 'call', 'hash',
				'running', 11, 5, 1, 1);
		INSERT INTO batch_nodes (node_id, root_id, owner_session_id, host_id, runner_id, parent_id, ordinal, kind, mode,
			state, created_at, updated_at)
			VALUES ('r1.1', 'r1', 'owner', 'host-old', 'runner-old', 'r1', 0, 'batch', 'parallel', 'running', 1, 1);
		INSERT INTO batch_nodes (node_id, root_id, owner_session_id, host_id, runner_id, parent_id, ordinal, kind, mode,
			state, created_at, updated_at)
			VALUES ('r1.2', 'r1', 'owner', 'host-old', 'runner-old2', 'r1', 1, 'batch', 'parallel', 'running', 1, 1);
		INSERT INTO batch_control_requests (request_id, owner_session_id, root_id, node_id, host_id, runner_id,
			created_at) VALUES ('ctrl-1', 'owner', 'r1', 'r1.1', 'host-old', 'runner-old', 1);
		INSERT INTO batch_runner_checkpoints (host_id, runner_id, sequence, event_type, final, created_at, updated_at)
			VALUES ('host-old', 'runner-old', 7, 'step', 0, 1, 1);
		INSERT INTO batch_runner_checkpoints (host_id, runner_id, sequence, event_type, final, created_at, updated_at)
			VALUES ('host-old', 'runner-old2', 3, 'step', 0, 1, 1);
		INSERT INTO batch_timeout_checkins (root_id, node_id, host_id, token, kind, owner_session_id, created_at)
			VALUES ('r1', 'r1.1', 'host-old', 5, 'timeout', 'owner', 1);
		-- isolation witness root r2: same old host, distinct runner.
		INSERT INTO batch_nodes (node_id, root_id, owner_session_id, host_id, runner_id, ordinal, kind, mode,
			tool_call_id, input_hash, state, root_sequence, projection_sequence, created_at, updated_at)
			VALUES ('r2', 'r2', 'owner', 'host-old', 'runner-r2', 0, 'batch', 'parallel', 'call2', 'hash2',
				'running', 21, 6, 1, 1);
		INSERT INTO batch_nodes (node_id, root_id, owner_session_id, host_id, runner_id, parent_id, ordinal, kind, mode,
			state, created_at, updated_at)
			VALUES ('r2.1', 'r2', 'owner', 'host-old', 'runner-r2', 'r2', 0, 'batch', 'parallel', 'running', 1, 1);
		INSERT INTO batch_control_requests (request_id, owner_session_id, root_id, node_id, host_id, runner_id,
			created_at) VALUES ('ctrl-2', 'owner', 'r2', 'r2.1', 'host-old', 'runner-r2', 1);
		INSERT INTO batch_runner_checkpoints (host_id, runner_id, sequence, event_type, final, created_at, updated_at)
			VALUES ('host-old', 'runner-r2', 9, 'step', 0, 1, 1);
		INSERT INTO batch_timeout_checkins (root_id, node_id, host_id, token, kind, owner_session_id, created_at)
			VALUES ('r2', 'r2.1', 'host-old', 6, 'timeout', 'owner', 1);
	`)
	require.NoError(t, err)
	return pooled, ctx, dir
}

// deadClaim is a valid dead-verdict claim of r1 by host-new. expected is
// the caller-OBSERVED epoch (0 = absent); the stored epoch is expected+1.
func deadClaim(expected int64) AdoptClaim {
	return AdoptClaim{
		RootID: "r1", ClaimantHostID: "host-new", NewRunnerID: "runner-new",
		OldHostID: "host-old", Verdict: VerdictDead, ExpectedEpoch: expected, Now: 99,
	}
}

// reclaimFrom is a dead claim whose OldHostID is the host the root's rows
// currently sit on (after a prior claim rebound them), used for reclaims.
func reclaimFrom(expected int64, fromHost string) AdoptClaim {
	c := deadClaim(expected)
	c.OldHostID = fromHost
	return c
}

// distinctRefusals maps each verdict-matrix refusal case (same order) to
// the DISTINCT typed sentinel it must carry, on top of the common
// ErrClaimRefused classification.
var distinctRefusals = []error{
	ErrClaimRefusedUnknown,
	ErrClaimRefusedSelf,
	ErrClaimRefusedNoProof,
	ErrClaimRefusedIncompleteProof,
	ErrClaimRefusedProofMismatch,
}

// TestAdoptClaimVerdictMatrix maps onto the refusal list above: unknown/self
// refuse outright; alive refuses
// without a proof, with an incomplete proof and with a mismatched host;
// dead claims; a complete, matching alive proof claims. All refusals write
// nothing and are typed ErrClaimRefused.
func TestAdoptClaimVerdictMatrix(t *testing.T) {
	conn, ctx, _ := claimFixture(t)
	refusals := []AdoptClaim{
		func() AdoptClaim { c := deadClaim(1); c.Verdict = VerdictUnknown; return c }(),
		func() AdoptClaim { c := deadClaim(1); c.Verdict = VerdictSelf; return c }(),
		func() AdoptClaim {
			c := deadClaim(1)
			c.Verdict = VerdictAlive
			return c // alive without proof
		}(),
		func() AdoptClaim {
			c := deadClaim(1)
			c.Verdict = VerdictAlive
			c.Proof = &AdoptHandoffProof{OldHostID: "host-old", OldRunnerID: "runner-old"}
			return c // incomplete: booleans false
		}(),
		func() AdoptClaim {
			c := deadClaim(1)
			c.Verdict = VerdictAlive
			c.Proof = &AdoptHandoffProof{
				OldHostID: "host-OTHER", OldRunnerID: "runner-old",
				RunnerClosed: true, QuiescenceJoined: true,
			}
			return c // mismatched proof host
		}(),
	}
	for i, c := range refusals {
		_, err := ClaimBatchRoot(ctx, conn, c)
		require.ErrorIs(t, err, ErrClaimRefused, "refusal %d: err=%v", i, err)
		// Each verdict fault carries its DISTINCT typed sentinel: unknown,
		// self, alive-no-proof, incomplete and mismatch never conflate.
		require.ErrorIs(t, err, distinctRefusals[i], "refusal %d: err=%v", i, err)
		for j, other := range distinctRefusals {
			if j == i {
				continue
			}
			require.NotErrorIs(t, err, other,
				"refusal %d must not be conflated with %d: err=%v", i, j, err)
		}
		var n int
		require.NoError(t, conn.QueryRowContext(ctx,
			"SELECT count(*) FROM batch_adoptions").Scan(&n))
		require.Equal(t, 0, n, "refusal %d must write nothing", i)
	}

	// The pure validator itself refuses each fault before any DB work --
	// including alive-without-proof, so a bypassed validation can never
	// dereference a nil proof (typed refusal, never a panic).
	for i, c := range refusals {
		require.ErrorIs(t, ValidateAdoptClaim(c), distinctRefusals[i],
			"pure validator refusal %d: err=%v", i, distinctRefusals[i])
	}

	// Dead claims: observed 0 on an absent row stores epoch 1.
	got, err := ClaimBatchRoot(ctx, conn, deadClaim(0))
	require.NoError(t, err)
	require.Equal(t, AdoptionClaimed, got.State)
	require.Equal(t, int64(1), got.Epoch)

	// A complete, matching alive proof claims on a fresh witness store --
	// on single-runner root r2 (runner-r2): multirunner r1 refuses a
	// one-runner proof (see the owner-mismatch test).
	conn2, ctx2, _ := claimFixture(t)
	alive := deadClaim(0)
	alive.RootID = "r2"
	alive.Verdict = VerdictAlive
	alive.Proof = &AdoptHandoffProof{
		OldHostID: "host-old", OldRunnerID: "runner-r2",
		RunnerClosed: true, QuiescenceJoined: true,
	}
	got, err = ClaimBatchRoot(ctx2, conn2, alive)
	require.NoError(t, err, "a valid alive handoff proof must claim")
	require.Equal(t, AdoptionClaimed, got.State)
}

// TestAdoptClaimDeadRebindsRootScoped: a dead verdict claims and, in the
// same committed transaction, rebinds every host-keyed row of r1 only.
// r2 rows (same old host) stay untouched; sequence floors are preserved;
// checkpoint rows move whole with their sequence and no lower seed; FK
// integrity is clean.
func TestAdoptClaimDeadRebindsRootScoped(t *testing.T) {
	conn, ctx, _ := claimFixture(t)
	// Root r3 shares r1's OLD host+runner identity: batch_runner_checkpoints
	// is keyed (host_id, runner_id) with NO root column (runner-incarnation-
	// wide, written by rootless capacity_available/release transitions), and
	// batch_nodes admits several roots on the same host+runner. The rebind
	// must therefore copy/max the floor to the taker yet RETAIN the old row
	// byte-for-byte for r3.
	_, err := conn.ExecContext(t.Context(), `
		INSERT INTO batch_nodes (node_id, root_id, owner_session_id, host_id, runner_id, ordinal, kind, mode,
			tool_call_id, input_hash, state, root_sequence, projection_sequence, created_at, updated_at)
			VALUES ('r3', 'r3', 'owner', 'host-old', 'runner-old', 0, 'batch', 'parallel', 'call3', 'hash3',
				'running', 31, 7, 1, 1);
		INSERT INTO batch_nodes (node_id, root_id, owner_session_id, host_id, runner_id, parent_id, ordinal, kind, mode,
			state, created_at, updated_at)
			VALUES ('r3.1', 'r3', 'owner', 'host-old', 'runner-old', 'r3', 0, 'batch', 'parallel', 'running', 1, 1);
	`)
	require.NoError(t, err)
	// FULL-ROW other-root snapshot: every r2 row across all four host-keyed
	// tables (checkpoints keyed by r2's runner identities), captured BEFORE
	// the claim.
	beforeR2 := dumpOtherRoot(t, ctx, conn, "r2")
	got, err := ClaimBatchRoot(ctx, conn, deadClaim(0))
	require.NoError(t, err)
	require.Equal(t, "claimed", got.State)
	// The claim must not have changed a single byte of r2's rows anywhere.
	require.Equal(t, beforeR2, dumpOtherRoot(t, ctx, conn, "r2"),
		"the other root's full rows must be byte-identical across all four tables")

	// Adoption row committed once with the claimed identity.
	var epoch int64
	var claimHost, state string
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT epoch, claim_host_id, state FROM batch_adoptions WHERE root_id='r1'").
		Scan(&epoch, &claimHost, &state))
	require.Equal(t, int64(1), epoch)
	require.Equal(t, "host-new", claimHost)
	require.Equal(t, AdoptionClaimed, state)

	var n int
	// batch_nodes: r1 fully rebound, r2 untouched (same old host).
	require.NoError(t, conn.QueryRowContext(t.Context(),
		"SELECT count(*) FROM batch_nodes WHERE root_id='r1' AND host_id='host-old'").Scan(&n))
	require.Equal(t, 0, n, "every r1 batch_nodes row must be rebound")
	require.NoError(t, conn.QueryRowContext(t.Context(),
		"SELECT count(*) FROM batch_nodes WHERE root_id='r1' AND host_id='host-new' AND runner_id='runner-new'").Scan(&n))
	require.Equal(t, 3, n, "root + two children rebound with the new identity")
	require.NoError(t, conn.QueryRowContext(t.Context(),
		"SELECT count(*) FROM batch_nodes WHERE root_id='r2' AND host_id='host-old'").Scan(&n))
	require.Equal(t, 2, n, "witness root r2 on the same old host must stay untouched")

	// Sequence floors preserved.
	var seq int64
	require.NoError(t, conn.QueryRowContext(t.Context(),
		"SELECT root_sequence FROM batch_nodes WHERE node_id='r1'").Scan(&seq))
	require.Equal(t, int64(11), seq)
	require.NoError(t, conn.QueryRowContext(t.Context(),
		"SELECT root_sequence FROM batch_nodes WHERE node_id='r2'").Scan(&seq))
	require.Equal(t, int64(21), seq)

	// batch_control_requests: r1 rebound, r2 untouched.
	require.NoError(t, conn.QueryRowContext(t.Context(),
		"SELECT count(*) FROM batch_control_requests WHERE root_id='r1' AND host_id='host-new' AND runner_id='runner-new'").Scan(&n))
	require.Equal(t, 1, n)
	require.NoError(t, conn.QueryRowContext(t.Context(),
		"SELECT count(*) FROM batch_control_requests WHERE root_id='r2' AND host_id='host-old' AND runner_id='runner-r2'").Scan(&n))
	require.Equal(t, 1, n)

	// batch_runner_checkpoints: r1's old runners moved whole with their
	// sequences; r2's runner row untouched; old host rows for r1 gone.
	rows, err := conn.QueryContext(t.Context(),
		"SELECT host_id, runner_id, sequence FROM batch_runner_checkpoints ORDER BY runner_id")
	require.NoError(t, err)
	defer rows.Close()
	var got2 [][3]any
	for rows.Next() {
		var h, r string
		var s int64
		require.NoError(t, rows.Scan(&h, &r, &s))
		got2 = append(got2, [3]any{h, r, s})
	}
	require.NoError(t, rows.Err())
	// All r1 runners collapse onto the single new identity; the checkpoint
	// floor of that identity is the MAX of the moved rows (7 over 3). The
	// (host-old, runner-old) row is RETAINED for r3 (shared identity),
	// byte-for-byte; r2's runner row is untouched; runner-old2 (used by r1
	// only) is moved away.
	require.Equal(t, [][3]any{
		{"host-new", "runner-new", int64(7)},
		{"host-old", "runner-old", int64(7)},
		{"host-old", "runner-r2", int64(9)},
	}, got2, "checkpoint moves must copy/max the floor and retain shared old rows")
	// The retained shared row is byte-for-byte intact and r3 stayed on the
	// old host with its floor.
	var cp struct {
		sequence              int64
		eventType             string
		final, createdAt, upd int64
	}
	require.NoError(t, conn.QueryRowContext(t.Context(),
		"SELECT sequence, event_type, final, created_at, updated_at FROM batch_runner_checkpoints "+
			"WHERE host_id='host-old' AND runner_id='runner-old'").
		Scan(&cp.sequence, &cp.eventType, &cp.final, &cp.createdAt, &cp.upd))
	require.Equal(t, struct {
		sequence              int64
		eventType             string
		final, createdAt, upd int64
	}{7, "step", 0, 1, 1}, cp, "shared old checkpoint row must be byte-for-byte intact")
	var n3 int
	require.NoError(t, conn.QueryRowContext(t.Context(),
		"SELECT count(*) FROM batch_nodes WHERE root_id='r3' AND host_id='host-old' AND runner_id='runner-old'").Scan(&n3))
	require.Equal(t, 2, n3, "witness root r3 sharing the old identity must stay untouched")
	// runner-old2's checkpoint moved away (no remaining reference).
	var nOld2 int
	require.NoError(t, conn.QueryRowContext(t.Context(),
		"SELECT count(*) FROM batch_runner_checkpoints WHERE host_id='host-old' AND runner_id='runner-old2'").Scan(&nOld2))
	require.Equal(t, 0, nOld2, "an old runner with no remaining reference must move away")

	// batch_timeout_checkins: r1 rebound, r2 untouched.
	require.NoError(t, conn.QueryRowContext(t.Context(),
		"SELECT count(*) FROM batch_timeout_checkins WHERE root_id='r1' AND host_id='host-new'").Scan(&n))
	require.Equal(t, 1, n)
	require.NoError(t, conn.QueryRowContext(t.Context(),
		"SELECT count(*) FROM batch_timeout_checkins WHERE root_id='r2' AND host_id='host-old'").Scan(&n))
	require.Equal(t, 1, n)

	// FK integrity clean.
	require.Equal(t, 0, countFKViolations(t, t.Context(), conn))
}

// TestAdoptClaimCheckpointFloorNeverLowered: reclaiming over a pre-existing
// checkpoint row on the new identity keeps the GREATER sequence.
func TestAdoptClaimCheckpointFloorNeverLowered(t *testing.T) {
	conn, ctx, _ := claimFixture(t)
	_, err := conn.ExecContext(ctx,
		"INSERT INTO batch_runner_checkpoints (host_id, runner_id, sequence, created_at, updated_at) "+
			"VALUES ('host-new', 'runner-new', 50, 1, 1)")
	require.NoError(t, err)
	_, err = ClaimBatchRoot(ctx, conn, deadClaim(0))
	require.NoError(t, err)
	var seq int64
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT sequence FROM batch_runner_checkpoints WHERE host_id='host-new' AND runner_id='runner-new' "+
			"AND sequence=50").Scan(&seq))
	require.Equal(t, int64(50), seq, "the higher pre-existing floor must survive the move")
	var n int
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_runner_checkpoints WHERE host_id='host-new' AND runner_id='runner-new'").Scan(&n))
	require.Equal(t, 1, n, "moved rows collapse onto the pre-existing identity, none regressed")
}

// TestAdoptClaimRaceExactlyOneWinner: the two-independent-connection barrier
// duel REPEATED: each duel seeds a fresh real SQLite store, opens a second
// independent physical connection, and releases both goroutines from one
// deterministic start barrier (no sleeps, no polling). Per duel: exactly one
// winner commits the full claim+rebind, the loser is typed ErrClaimLost,
// the store shows no partial rebind, and the adoption row exists exactly
// once.
func TestAdoptClaimRaceExactlyOneWinner(t *testing.T) {
	const duels = 10
	for duel := 0; duel < duels; duel++ {
		duel := duel
		t.Run(fmt.Sprintf("duel-%d", duel), func(t *testing.T) {
			conn, ctx, dir := claimFixture(t)
			// Independent physical connection with production-writer pragmas.
			raced, err := sql.Open("sqlite", dbtest.DSN(storepath.StoreV1Path(dir))+
				"&_pragma=busy_timeout(10000)&_txlock=immediate&_pragma=foreign_keys(ON)")
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, raced.Close()) })
			// Root r3 shares r1's old host+runner (same as the single-claimer
			// test), so the duel also exercises the shared-checkpoint
			// retention path under the race.
			_, serr := conn.ExecContext(t.Context(), `
				INSERT INTO batch_nodes (node_id, root_id, owner_session_id, host_id, runner_id, ordinal, kind, mode,
					tool_call_id, input_hash, state, root_sequence, projection_sequence, created_at, updated_at)
					VALUES ('r3', 'r3', 'owner', 'host-old', 'runner-old', 0, 'batch', 'parallel', 'call3', 'hash3',
						'running', 31, 7, 1, 1);
				INSERT INTO batch_nodes (node_id, root_id, owner_session_id, host_id, runner_id, parent_id, ordinal, kind, mode,
					state, created_at, updated_at)
					VALUES ('r3.1', 'r3', 'owner', 'host-old', 'runner-old', 'r3', 0, 'batch', 'parallel', 'running', 1, 1);
			`)
			require.NoError(t, serr)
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
					claim := AdoptClaim{
						RootID: "r1", ClaimantHostID: host, NewRunnerID: "runner-new",
						OldHostID: "host-old", Verdict: VerdictDead, ExpectedEpoch: 0, Now: 99,
					}
					_, err := ClaimBatchRoot(ctx, c, claim)
					results <- err
				}(conns[i], hosts[i])
			}
			close(start)
			wg.Wait()
			close(results)
			var winners, losers int
			for e := range results {
				if e == nil {
					winners++
				} else {
					require.ErrorIs(t, e, ErrClaimLost, "duel %d loser error: %v", duel, e)
					losers++
				}
			}
			require.Equal(t, 1, winners, "duel %d: exactly one claim winner", duel)
			require.Equal(t, 1, losers, "duel %d: exactly one typed loss", duel)

			// Winner-identity-complete rebind: read the winning claimant from
			// the persisted adoption row (either racer may win), then assert
			// EVERY target row of r1 sits on that winner identity -- not on
			// a fixed host, so host-new and host-other wins are both valid.
			var adoptionRows int
			var winnerHost string
			require.NoError(t, conn.QueryRowContext(ctx,
				"SELECT count(*), COALESCE(max(claim_host_id),'') FROM batch_adoptions").Scan(&adoptionRows, &winnerHost))
			require.Equal(t, 1, adoptionRows, "duel %d: exactly one adoption row", duel)
			require.NotEmpty(t, winnerHost, "duel %d: the committed row names the winner", duel)
			var winnerNodes, winnerCtrls, winnerCheckins, winnerCkpt int
			require.NoError(t, conn.QueryRowContext(ctx,
				"SELECT count(*) FROM batch_nodes WHERE root_id='r1' AND host_id=?", winnerHost).Scan(&winnerNodes))
			require.Equal(t, 3, winnerNodes, "duel %d: all r1 batch_nodes rows on winner %s", duel, winnerHost)
			require.NoError(t, conn.QueryRowContext(ctx,
				"SELECT count(*) FROM batch_control_requests WHERE root_id='r1' AND host_id=?", winnerHost).Scan(&winnerCtrls))
			require.Equal(t, 1, winnerCtrls, "duel %d: r1 control request on winner %s", duel, winnerHost)
			require.NoError(t, conn.QueryRowContext(ctx,
				"SELECT count(*) FROM batch_timeout_checkins WHERE root_id='r1' AND host_id=?", winnerHost).Scan(&winnerCheckins))
			require.Equal(t, 1, winnerCheckins, "duel %d: r1 timeout checkin on winner %s", duel, winnerHost)
			require.NoError(t, conn.QueryRowContext(ctx,
				"SELECT count(*) FROM batch_runner_checkpoints WHERE host_id=? AND runner_id='runner-new'", winnerHost).Scan(&winnerCkpt))
			require.Equal(t, 1, winnerCkpt, "duel %d: collapsed checkpoint floor on winner %s", duel, winnerHost)
			// runner-old2 is referenced only by r1, so its checkpoint row
			// must have moved away; runner-old's row is retained for r3
			// (shared identity, asserted byte-for-byte below).
			var oldCkpt2 int
			require.NoError(t, conn.QueryRowContext(ctx,
				"SELECT count(*) FROM batch_runner_checkpoints WHERE host_id='host-old' AND runner_id='runner-old2'").Scan(&oldCkpt2))
			require.Equal(t, 0, oldCkpt2, "duel %d: r1-only old checkpoint row moved away entirely", duel)
			// r2/r3 isolation intact regardless of the winner: r2 rows stay
			// on the old host with their own runner/checkpoint; r3 keeps the
			// shared (host-old, runner-old) checkpoint row byte-for-byte.
			var r2Rows, r2Ckpt, r3Rows int
			require.NoError(t, conn.QueryRowContext(ctx,
				"SELECT count(*) FROM batch_nodes WHERE root_id='r2' AND host_id='host-old'").Scan(&r2Rows))
			require.Equal(t, 2, r2Rows, "duel %d: witness root r2 untouched", duel)
			require.NoError(t, conn.QueryRowContext(ctx,
				"SELECT count(*) FROM batch_runner_checkpoints WHERE host_id='host-old' AND runner_id='runner-r2'").Scan(&r2Ckpt))
			require.Equal(t, 1, r2Ckpt, "duel %d: r2's own checkpoint row untouched", duel)
			require.NoError(t, conn.QueryRowContext(ctx,
				"SELECT count(*) FROM batch_nodes WHERE root_id='r3' AND host_id='host-old' AND runner_id='runner-old'").Scan(&r3Rows))
			require.Equal(t, 2, r3Rows, "duel %d: witness root r3 untouched", duel)
			// r3 still references the shared (host-old, runner-old) identity,
			// so the DELETE's NOT EXISTS retains that row byte-for-byte even
			// though r1 moved off it.
			var sharedOldCkpt int
			require.NoError(t, conn.QueryRowContext(ctx,
				"SELECT count(*) FROM batch_runner_checkpoints WHERE host_id='host-old' AND runner_id='runner-old' "+
					"AND sequence=7 AND event_type='step' AND final=0 AND created_at=1 AND updated_at=1").Scan(&sharedOldCkpt))
			require.Equal(t, 1, sharedOldCkpt, "duel %d: r3's shared checkpoint row byte-for-byte intact", duel)
			require.Equal(t, 0, countFKViolations(t, ctx, conn), "duel %d: FK integrity clean after the race", duel)
		})
	}
}

// adoptRows counts committed adoption rows.
func adoptRows(t *testing.T, ctx context.Context, conn *sql.DB) int {
	t.Helper()
	var n int
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_adoptions").Scan(&n))
	return n
}

// orderedRows dumps FULL rows of one table filtered by where, ordered by
// EVERY column in pragma_table_info order, so ties on any prefix of
// columns cannot reorder rows between snapshots.
func orderedRows(t *testing.T, ctx context.Context, conn *sql.DB, table, where string) string {
	t.Helper()
	nameRows, err := conn.QueryContext(ctx,
		"SELECT name FROM pragma_table_info(?1) ORDER BY cid", table)
	require.NoError(t, err)
	defer nameRows.Close()
	var order []string
	for nameRows.Next() {
		var name string
		require.NoError(t, nameRows.Scan(&name))
		order = append(order, `"`+name+`"`)
	}
	require.NoError(t, nameRows.Err())
	require.NotEmpty(t, order, "table %s must exist", table)
	rows, err := conn.QueryContext(ctx,
		"SELECT * FROM "+table+" WHERE "+where+" ORDER BY "+strings.Join(order, ", "))
	require.NoError(t, err)
	defer rows.Close()
	cols, err := rows.Columns()
	require.NoError(t, err)
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	var b string
	for rows.Next() {
		require.NoError(t, rows.Scan(ptrs...))
		b += fmt.Sprintf("%s|%v\n", table, vals)
	}
	require.NoError(t, rows.Err())
	return b
}

// countFKViolations counts the rows of PRAGMA foreign_key_check.
func countFKViolations(t *testing.T, ctx context.Context, conn *sql.DB) int {
	t.Helper()
	rows, err := conn.QueryContext(ctx, "PRAGMA foreign_key_check")
	require.NoError(t, err)
	defer rows.Close()
	n := 0
	for rows.Next() {
		n++
	}
	require.NoError(t, rows.Err())
	return n
}

// dumpAll is a full row snapshot of the adoption table plus all four
// host-keyed tables, deterministically ordered on every column.
func dumpAll(t *testing.T, ctx context.Context, conn *sql.DB) string {
	t.Helper()
	var b string
	for _, tbl := range []string{
		"batch_adoptions", "batch_nodes",
		"batch_control_requests", "batch_runner_checkpoints", "batch_timeout_checkins",
	} {
		b += orderedRows(t, ctx, conn, tbl, "1=1")
	}
	return b
}

// dumpOtherRoot is a FULL-ROW snapshot of the OTHER root's rows across all
// four host-keyed tables: every batch_nodes / batch_control_requests /
// batch_timeout_checkins row of rootID, plus every checkpoint row of the
// runner identities that root's nodes use (batch_runner_checkpoints has no
// root column). Deterministically ordered on every column.
func dumpOtherRoot(t *testing.T, ctx context.Context, conn *sql.DB, rootID string) string {
	t.Helper()
	runnersWhere := "runner_id IN (SELECT runner_id FROM batch_nodes WHERE root_id = '" + rootID + "')"
	var b string
	for _, tbl := range []string{"batch_nodes", "batch_control_requests", "batch_timeout_checkins"} {
		b += orderedRows(t, ctx, conn, tbl, "root_id = '"+rootID+"'")
	}
	b += orderedRows(t, ctx, conn, "batch_runner_checkpoints", runnersWhere)
	return b
}

// TestAdoptClaimEpochLifecycle: the caller supplies only the OBSERVED epoch
// (ExpectedEpoch); the stored epoch is always ExpectedEpoch+1. First claim
// on an absent row requires ExpectedEpoch 0 and stores exactly 1; a
// claimed/imported row refuses EVERY claimant (same host included); a
// released row is reclaimed only by a CAS on the observed epoch exactly
// (storing observed+1); a stale caller can never take a released epoch
// later than the one it observed; a negative expected epoch is a validation
// error; a zero expected epoch against an existing row loses.
func TestAdoptClaimEpochLifecycle(t *testing.T) {
	conn, ctx, _ := claimFixture(t)
	// Negative expected epoch is a validation error.
	_, err := ClaimBatchRoot(ctx, conn, deadClaim(-1))
	require.ErrorIs(t, err, ErrValidation)
	// Expected 2 against an ABSENT row loses typed and stores nothing: the
	// absent path requires ExpectedEpoch exactly 0.
	_, err = ClaimBatchRoot(ctx, conn, deadClaim(2))
	require.ErrorIs(t, err, ErrClaimLost, "absent-row claim at expected 2 must lose")
	require.Equal(t, 0, adoptRows(t, ctx, conn), "the refused first claim must store nothing")
	// First claim: expected 0 wins and the stored row IS epoch 1.
	got, err := ClaimBatchRoot(ctx, conn, deadClaim(0))
	require.NoError(t, err)
	require.Equal(t, int64(1), got.Epoch, "the first stored epoch must be ExpectedEpoch+1 = 1")
	var epoch int64
	var host string
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT epoch, claim_host_id FROM batch_adoptions WHERE root_id='r1'").Scan(&epoch, &host))
	require.Equal(t, int64(1), epoch)
	require.Equal(t, "host-new", host)
	// Zero expected against the existing row loses.
	_, err = ClaimBatchRoot(ctx, conn, deadClaim(0))
	require.ErrorIs(t, err, ErrClaimLost, "expected 0 against an existing row must lose")
	// A CLAIMED row loses at the CAS (state='released' misses) for EVERY
	// claimant, same host included: there is no refresh.
	_, err = ClaimBatchRoot(ctx, conn, reclaimFrom(1, "host-new"))
	require.ErrorIs(t, err, ErrClaimLost, "same-host claim of a claimed row must lose at the CAS")
	other := reclaimFrom(4, "host-new")
	other.ClaimantHostID = "host-other"
	_, err = ClaimBatchRoot(ctx, conn, other)
	require.ErrorIs(t, err, ErrClaimLost, "a different claimant against a claimed row must lose at the CAS")
	require.Equal(t, int64(1), epoch, "refusals must not move the row")
	// Release, then reclaim with the observed epoch exactly: stores 2. The
	// reclaim binds to the host the rows NOW sit on (the first claimant's).
	_, err = conn.ExecContext(ctx, "UPDATE batch_adoptions SET state='released' WHERE root_id='r1'")
	require.NoError(t, err)
	got, err = ClaimBatchRoot(ctx, conn, reclaimFrom(1, "host-new"))
	require.NoError(t, err)
	require.Equal(t, int64(2), got.Epoch, "released reclaim stores observed+1")
	// Stale caller observed 4, the row has since moved to 9 and released:
	// the CAS on the observed epoch misses and the caller loses, writing
	// nothing (it can never take a released epoch later than observed).
	_, err = conn.ExecContext(ctx,
		"UPDATE batch_adoptions SET state='released', epoch=9 WHERE root_id='r1'")
	require.NoError(t, err)
	before := dumpAll(t, ctx, conn)
	_, err = ClaimBatchRoot(ctx, conn, reclaimFrom(4, "host-new"))
	require.ErrorIs(t, err, ErrClaimLost, "stale expected 4 against released epoch 9 must lose")
	require.Equal(t, before, dumpAll(t, ctx, conn), "the stale loss must write nothing")
	// Path X: observed 4 stores 5; after the release a stale expected-4 loses.
	_, err = conn.ExecContext(ctx,
		"UPDATE batch_adoptions SET state='released', epoch=4 WHERE root_id='r1'")
	require.NoError(t, err)
	got, err = ClaimBatchRoot(ctx, conn, reclaimFrom(4, "host-new"))
	require.NoError(t, err)
	require.Equal(t, int64(5), got.Epoch, "path X: observed 4 stores 5")
	_, err = conn.ExecContext(ctx, "UPDATE batch_adoptions SET state='released' WHERE root_id='r1'")
	require.NoError(t, err)
	_, err = ClaimBatchRoot(ctx, conn, reclaimFrom(4, "host-new"))
	require.ErrorIs(t, err, ErrClaimLost, "stale expected 4 after the row moved to 5 must lose")
	// Stale epoch AND stale host: the epoch fence classifies before ownership.
	_, err = ClaimBatchRoot(ctx, conn, reclaimFrom(4, "host-old"))
	require.ErrorIs(t, err, ErrClaimLost, "stale epoch with a stale host must lose on the epoch")
	require.NotErrorIs(t, err, ErrClaimRefusedOwnerMismatch)
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT epoch FROM batch_adoptions WHERE root_id='r1' AND epoch=5").Scan(&epoch))
	require.Equal(t, int64(5), epoch, "the stale loss must not touch the stored epoch")
}

// TestAdoptClaimOwnerMismatch: the claim transaction reads the root's
// committed batch_nodes ownership. A caller whose OldHostID does
// not match any root node, an ALIVE caller whose proof names a runner the
// root does not use, and an ALIVE caller against a MULTIRUNNER root (a
// one-runner proof) are all refused with the typed owner-mismatch error
// (chaining ErrClaimRefused, never ErrClaimLost), and NOTHING changes:
// full row dumps of the other root across all four tables are identical
// before and after.
func TestAdoptClaimOwnerMismatch(t *testing.T) {
	conn, ctx, _ := claimFixture(t)
	before := dumpAll(t, ctx, conn)
	// Wrong host, dead verdict.
	wrongHost := deadClaim(0)
	wrongHost.OldHostID = "host-wrong"
	_, err := ClaimBatchRoot(ctx, conn, wrongHost)
	require.ErrorIs(t, err, ErrClaimRefusedOwnerMismatch)
	require.ErrorIs(t, err, ErrClaimRefused)
	require.NotErrorIs(t, err, ErrClaimLost)
	// Alive with a complete proof naming a runner the root does not use.
	wrongRunner := deadClaim(0)
	wrongRunner.Verdict = VerdictAlive
	wrongRunner.Proof = &AdoptHandoffProof{
		OldHostID: "host-old", OldRunnerID: "runner-r2",
		RunnerClosed: true, QuiescenceJoined: true,
	}
	_, err = ClaimBatchRoot(ctx, conn, wrongRunner)
	require.ErrorIs(t, err, ErrClaimRefusedOwnerMismatch)
	// Multirunner root r1 (runner-old AND runner-old2) refuses a one-runner
	// alive proof even though that proof's runner IS one of them.
	multi := deadClaim(0)
	multi.Verdict = VerdictAlive
	multi.Proof = &AdoptHandoffProof{
		OldHostID: "host-old", OldRunnerID: "runner-old",
		RunnerClosed: true, QuiescenceJoined: true,
	}
	_, err = ClaimBatchRoot(ctx, conn, multi)
	require.ErrorIs(t, err, ErrClaimRefusedOwnerMismatch)
	require.ErrorIs(t, err, ErrClaimRefused)
	// Nothing was written anywhere: full snapshot identical.
	require.Equal(t, before, dumpAll(t, ctx, conn), "owner mismatches must write nothing")
	// A single-runner root with a complete, matching alive proof still claims.
	conn2, ctx2, _ := claimFixture(t)
	_, err = conn2.ExecContext(ctx2, "DELETE FROM batch_nodes WHERE node_id='r1.2'")
	require.NoError(t, err)
	_, err = conn2.ExecContext(ctx2,
		"DELETE FROM batch_runner_checkpoints WHERE host_id='host-old' AND runner_id='runner-old2'")
	require.NoError(t, err)
	_, err = ClaimBatchRoot(ctx2, conn2, multi)
	require.NoError(t, err, "a single-runner root with a matching one-runner proof must claim")
}

// TestAdoptClaimReleasedRaceExactlyOneWinner: the two-independent-connection
// barrier duel REPEATED against a RELEASED row: each duel seeds a fresh real
// SQLite store, releases the row at epoch 1, and races two claimants that
// both observed epoch 1 from one deterministic start barrier. Exactly one
// stores epoch 2; the loser is typed ErrClaimLost and the store shows no
// partial rebind.
func TestAdoptClaimReleasedRaceExactlyOneWinner(t *testing.T) {
	for duel := 0; duel < 10; duel++ {
		duel := duel
		t.Run(fmt.Sprintf("duel-%d", duel), func(t *testing.T) {
			conn, ctx, dir := claimFixture(t)
			_, err := conn.ExecContext(ctx,
				"INSERT INTO batch_adoptions (root_id, epoch, claim_host_id, state, dispatch_host_id, "+
					"dispatch_epoch, created_at, updated_at) VALUES ('r1', 1, 'host-old', 'released', '', 0, 1, 1)")
			require.NoError(t, err)
			raced, err := sql.Open("sqlite", dbtest.DSN(storepath.StoreV1Path(dir))+
				"&_pragma=busy_timeout(10000)&_txlock=immediate&_pragma=foreign_keys(ON)")
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, raced.Close()) })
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
					claim := deadClaim(1)
					claim.ClaimantHostID = host
					_, err := ClaimBatchRoot(ctx, c, claim)
					results <- err
				}(conns[i], hosts[i])
			}
			close(start)
			wg.Wait()
			close(results)
			var winners, losers int
			for e := range results {
				if e == nil {
					winners++
				} else {
					// Every loser is typed ErrClaimLost: a held row refuses
					// EVERY claimant (see claimAdoptionRow).
					require.ErrorIs(t, e, ErrClaimLost, "duel %d loser error: %v", duel, e)
					losers++
				}
			}
			require.Equal(t, 1, winners, "duel %d: exactly one released-row winner", duel)
			require.Equal(t, 1, losers, "duel %d: exactly one typed loss", duel)
			var epoch int64
			var host, state string
			require.NoError(t, conn.QueryRowContext(ctx,
				"SELECT epoch, claim_host_id, state FROM batch_adoptions WHERE root_id='r1'").
				Scan(&epoch, &host, &state))
			require.Equal(t, int64(2), epoch, "duel %d: the winner stores observed+1", duel)
			require.Equal(t, AdoptionClaimed, state)
			require.NotEmpty(t, host)
			var n int
			require.NoError(t, conn.QueryRowContext(ctx,
				"SELECT count(*) FROM batch_nodes WHERE root_id='r1' AND host_id=?", host).Scan(&n))
			require.Equal(t, 3, n, "duel %d: the winner's full rebind committed", duel)
			require.NoError(t, conn.QueryRowContext(ctx,
				"SELECT count(*) FROM batch_nodes WHERE root_id='r1' AND host_id NOT IN (?, 'host-old')",
				host).Scan(&n))
			require.Equal(t, 0, n, "duel %d: no partial rebind to a third identity", duel)
			// Controls and timeout checkins: every r1 row sits on the
			// persisted winner, none on the old host.
			require.NoError(t, conn.QueryRowContext(ctx,
				"SELECT count(*) FROM batch_control_requests WHERE root_id='r1' AND host_id=?", host).Scan(&n))
			require.Equal(t, 1, n, "duel %d: r1 control request on the persisted winner %s", duel, host)
			require.NoError(t, conn.QueryRowContext(ctx,
				"SELECT count(*) FROM batch_timeout_checkins WHERE root_id='r1' AND host_id=?", host).Scan(&n))
			require.Equal(t, 1, n, "duel %d: r1 checkin on the persisted winner %s", duel, host)
			// Checkpoint: the winner's collapsed floor (max of r1's moved
			// rows) exists exactly once on the winner identity.
			require.NoError(t, conn.QueryRowContext(ctx,
				"SELECT count(*) FROM batch_runner_checkpoints WHERE host_id=? AND runner_id='runner-new' "+
					"AND sequence=7", host).Scan(&n))
			require.Equal(t, 1, n, "duel %d: winner checkpoint floor on %s", duel, host)
			require.NoError(t, conn.QueryRowContext(ctx,
				"SELECT count(*) FROM batch_runner_checkpoints WHERE host_id=? AND runner_id='runner-new' "+
					"AND sequence<7", host).Scan(&n))
			require.Equal(t, 0, n, "duel %d: no lower seeded floor on %s", duel, host)
			// r2 isolation: its node rows, control request, checkin and
			// checkpoint row stay untouched on the old host.
			require.NoError(t, conn.QueryRowContext(ctx,
				"SELECT count(*) FROM batch_nodes WHERE root_id='r2' AND host_id='host-old'").Scan(&n))
			require.Equal(t, 2, n, "duel %d: r2 nodes untouched", duel)
			require.NoError(t, conn.QueryRowContext(ctx,
				"SELECT count(*) FROM batch_control_requests WHERE root_id='r2' AND host_id='host-old'").Scan(&n))
			require.Equal(t, 1, n, "duel %d: r2 control request untouched", duel)
			require.NoError(t, conn.QueryRowContext(ctx,
				"SELECT count(*) FROM batch_timeout_checkins WHERE root_id='r2' AND host_id='host-old'").Scan(&n))
			require.Equal(t, 1, n, "duel %d: r2 checkin untouched", duel)
			require.NoError(t, conn.QueryRowContext(ctx,
				"SELECT count(*) FROM batch_runner_checkpoints WHERE host_id='host-old' AND runner_id='runner-r2' "+
					"AND sequence=9").Scan(&n))
			require.Equal(t, 1, n, "duel %d: r2 checkpoint untouched", duel)
			require.Equal(t, 0, countFKViolations(t, ctx, conn), "duel %d: FK integrity clean after the released-row race", duel)
		})
	}
}

// TestAdoptClaimAtomicRollback: a poisoned pre-existing row causes a
// DUPLICATE batch_timeout_checkins PRIMARY KEY collision (root, node, host,
// token, kind) when the rebind's root-scoped host move lands, so the
// rebind's UPDATE statement fails MID-TRANSACTION (wrapped as "resume:
// rebind batch_timeout_checkins") -- this is a PK collision, not an FK
// violation and not a COMMIT-time deferred check. The deferred rollback
// then discards the adoption row AND every rebind/floor write together --
// nothing partial survives.
func TestAdoptClaimAtomicRollback(t *testing.T) {
	conn, ctx, dir := claimFixture(t)
	// Poison through an FK-less connection: a pre-existing checkin row at
	// the NEW identity collides with the rebind's root-scoped host move of
	// the old row (same PK root/node/host/token/kind), so the rebind
	// statement fails mid-transaction and the whole claim rolls back.
	poison, err := dbtest.Open(storepath.StoreV1Path(dir))
	require.NoError(t, err)
	_, err = poison.ExecContext(ctx,
		"INSERT INTO batch_timeout_checkins (root_id, node_id, host_id, token, kind, owner_session_id, created_at) "+
			"VALUES ('r1', 'r1.1', 'host-new', 5, 'timeout', 'owner', 1)")
	require.NoError(t, err)
	require.NoError(t, poison.Close())
	// Taker's PREEXISTING checkpoint row on the new identity must survive
	// the rollback byte-for-byte too.
	_, err = conn.ExecContext(ctx,
		"INSERT INTO batch_runner_checkpoints (host_id, runner_id, sequence, created_at, updated_at) "+
			"VALUES ('host-new', 'runner-new', 50, 1, 1)")
	require.NoError(t, err)
	before := dumpAll(t, ctx, conn)

	_, err = ClaimBatchRoot(ctx, conn, deadClaim(0))
	require.Error(t, err, "the poisoned PK collision must fail the rebind statement")
	require.ErrorContains(t, err, "rebind batch_timeout_checkins",
		"the failure point is the checkins rebind UPDATE, mid-transaction")
	t.Logf("claim failed at the expected statement: %v", err)

	// FULL SNAPSHOT rollback: the adoption table, all four host-keyed
	// tables (including BOTH timeout checkins, r1's and r2's) and the
	// taker's preexisting checkpoint row are all byte-for-byte identical.
	require.Equal(t, before, dumpAll(t, ctx, conn), "the failed claim must roll back every row")
	var n int
	require.NoError(t, conn.QueryRowContext(ctx, "SELECT count(*) FROM batch_adoptions").Scan(&n))
	require.Equal(t, 0, n, "the adoption row must roll back with the failed rebind statement")
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_timeout_checkins WHERE host_id='host-new' AND root_id='r2'").Scan(&n))
	require.Equal(t, 0, n, "r2's checkin must never have moved")
	var seq int64
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT sequence FROM batch_runner_checkpoints WHERE host_id='host-new' AND runner_id='runner-new'").Scan(&seq))
	require.Equal(t, int64(50), seq, "the taker's preexisting checkpoint floor must survive untouched")
}

// TestAdoptVerdictFromLockStatus: the legacy probe contract maps onto the
// typed verdicts without reimplementing host liveness.
func TestAdoptVerdictFromLockStatus(t *testing.T) {
	require.Equal(t, VerdictSelf, AdoptVerdictFromLockStatus(sessionhosts.HostStatusUnknown, true))
	require.Equal(t, VerdictDead, AdoptVerdictFromLockStatus(sessionhosts.HostStatusDead, false))
	require.Equal(t, VerdictAlive, AdoptVerdictFromLockStatus(sessionhosts.HostStatusAlive, false))
	require.Equal(t, VerdictUnknown, AdoptVerdictFromLockStatus(sessionhosts.HostStatusUnknown, false))
}

// TestAdoptClaimCheckpointRunnersBoundToOldHost: checkpoint source runners are bound
// to OldHostID -- an EMPTY-host-only runner's (OldHostID, runner) checkpoint stays untouched.
func TestAdoptClaimCheckpointRunnersBoundToOldHost(t *testing.T) {
	conn, ctx, dir := claimFixture(t)
	// Empty-host row violates the root-host composite FK: seed via FK-less conn.
	poison, err := dbtest.Open(storepath.StoreV1Path(dir))
	require.NoError(t, err)
	_, err = poison.ExecContext(ctx, `
		INSERT INTO batch_runner_checkpoints (host_id, runner_id, sequence, created_at, updated_at)
			VALUES ('host-old', 'runner-ghost', 42, 1, 1), ('host-old', 'runner-old4', 5, 1, 1);
		INSERT INTO batch_nodes (node_id, root_id, owner_session_id, host_id, runner_id, ordinal, kind, mode, tool_call_id, input_hash, state, root_sequence, projection_sequence, created_at, updated_at)
			VALUES ('r4', 'r4', 'owner', 'host-old', 'runner-old4', 0, 'batch', 'parallel', 'c4', 'h4', 'running', 41, 8, 1, 1);
		INSERT INTO batch_nodes (node_id, root_id, owner_session_id, host_id, runner_id, parent_id, ordinal, kind, mode, state, created_at, updated_at)
			VALUES ('r4.1', 'r4', 'owner', '', 'runner-ghost', 'r4', 0, 'batch', 'parallel', 'running', 1, 1);`)
	require.NoError(t, err)
	require.NoError(t, poison.Close())
	c := deadClaim(0)
	c.RootID = "r4"
	_, err = ClaimBatchRoot(ctx, conn, c)
	require.NoError(t, err)
	var seq int64
	require.NoError(t, conn.QueryRowContext(ctx, "SELECT sequence FROM batch_runner_checkpoints WHERE host_id='host-new' AND runner_id='runner-new'").Scan(&seq))
	require.Equal(t, int64(5), seq, "taker floor must come only from the OldHostID-bound runner, never the ghost's 42")
	require.NoError(t, conn.QueryRowContext(ctx, "SELECT sequence FROM batch_runner_checkpoints WHERE host_id='host-old' AND runner_id='runner-ghost'").Scan(&seq))
	require.Equal(t, int64(42), seq, "the empty-host-only runner's OldHost checkpoint must stay byte-for-byte untouched (not copied, moved or deleted)")
}
