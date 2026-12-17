package sessionbatch

// PD11B change (a): read-pool routing of pure batch reads. Read must run its
// read-only tx on the optional reader pool, never on the single-connection
// writer; nil/identical readers keep the pre-PD11B writer-routed behavior,
// and a WAL reader observes committed writes (read-your-committed-write).

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/db/dbtest"
	"github.com/PHPCraftdream/rush/internal/store/db/storepath"
	"github.com/stretchr/testify/require"
)

// batchReaderTestDBs opens a writer pool and a WAL read pool on the same
// fresh database and releases BOTH via t.Cleanup (db.ReleaseConn).
func batchReaderTestDBs(t *testing.T) (ctx context.Context, w, r *sql.DB) {
	t.Helper()
	ctx = t.Context()
	dataDir := t.TempDir()
	var err error
	w, err = db.Connect(ctx, dataDir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(w)) })
	r, err = db.ConnectRead(ctx, dataDir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(r)) })
	// batch_nodes.owner_session_id references sessions(id); seed the owner
	// through the writer like the other BatchStore fixtures.
	require.NoError(t, seedSession(ctx, db.New(w), "owner"))
	return ctx, w, r
}

func TestBatchStoreReadThroughReader(t *testing.T) {
	ctx, w, r := batchReaderTestDBs(t)
	if r == w {
		t.Skip("degraded mode: read pool is the writer")
	}
	storeW := NewBatchStore(w)
	storeR := NewBatchStoreWithReader(w, r)
	snap := batchStoreTestReserve(t, storeW, ctx)
	root := snap.Root.RootID

	// Hold the writer's ONLY connection with an open tx (trivial query
	// first so the connection is really checked out). If Read regressed to
	// the writer pool, its BeginTx would block behind this tx and the 10s
	// timeout below would fire.
	holdTx, err := w.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = holdTx.Rollback() }()
	var one int
	require.NoError(t, holdTx.QueryRowContext(ctx, "SELECT 1").Scan(&one))

	readCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	type readResult struct {
		snap BatchSnapshot
		err  error
	}
	ch := make(chan readResult, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		s, e := storeR.Read(readCtx, "owner", root)
		ch <- readResult{snap: s, err: e}
	}()
	// Join the reader goroutine on every exit path (the deferred cancel and
	// rollback above run first, which unblocks it on the failure branch).
	t.Cleanup(func() { <-done })
	select {
	case res := <-ch:
		require.NoError(t, res.err)
		require.Equal(t, root, res.snap.Root.RootID)
		require.Len(t, res.snap.Nodes, 3)
	case <-readCtx.Done():
		t.Fatalf("storeR.Read blocked: read tx did not run on the reader pool")
	}
}

func TestBatchStoreReaderReadYourCommittedWrite(t *testing.T) {
	ctx, w, r := batchReaderTestDBs(t)
	if r == w {
		t.Skip("degraded mode: read pool is the writer")
	}
	storeW := NewBatchStore(w)
	storeR := NewBatchStoreWithReader(w, r)
	snap := batchStoreTestReserve(t, storeW, ctx)
	root := snap.Root.RootID

	got, err := storeR.Read(ctx, "owner", root)
	require.NoError(t, err)
	require.Equal(t, root, got.Root.RootID)
	require.Len(t, got.Nodes, 3)

	// Terminal projection through the writer (fences host/runner via
	// AdvanceBatchRootSequence — same shape as batch_stop_fence_test.go).
	p := BatchProjection{Host: snap.Root.HostID, RunnerID: snap.Root.RunnerID, Sequence: 2, Roots: []BatchRootProjection{{Owner: "owner", Root: root, Updates: []db.ProjectBatchNodeParams{batchStoreTestUpdate(snap.Root.NodeID, "completed")}}}}
	require.NoError(t, storeW.Project(ctx, p))

	after, err := storeR.Read(ctx, "owner", root)
	require.NoError(t, err)
	require.Equal(t, "completed", after.Root.State)
}

func TestBatchStoreReaderParityWithWriterStore(t *testing.T) {
	ctx, w, r := batchReaderTestDBs(t)
	storeW := NewBatchStore(w)
	snap := batchStoreTestReserve(t, storeW, ctx)
	root := snap.Root.RootID

	viaReader, err := NewBatchStoreWithReader(w, r).Read(ctx, "owner", root)
	require.NoError(t, err)
	require.Equal(t, snap, viaReader)

	// Degraded variants share the writer; only functional parity here (no
	// hold tx — they legitimately need the writer connection).
	viaNil, err := NewBatchStore(w).Read(ctx, "owner", root)
	require.NoError(t, err)
	require.Equal(t, snap, viaNil)
	viaSame, err := NewBatchStoreWithReader(w, w).Read(ctx, "owner", root)
	require.NoError(t, err)
	require.Equal(t, snap, viaSame)
}

// Identical Submit replay after a later logic Add must attach: the replay is
// compared against the definitions the ORIGINAL Submit created (nodes
// recorded in the durable Add delta are excluded), not the whole expanded
// durable image. The checkpoint write is still ATTEMPTED on every replay; a
// zero-row result is a recorded no-op only for an exact-identity live attach
// whose stored checkpoint sequence is >= the attempted one (read in the same
// tx). A higher-than-stored attached replay attempts SQL and stays
// ErrBatchProjectionConflict, and divergence still detects: a changed Submit
// definition, a smuggled Add definition or a legacy-shaped payload all fail
// with ErrBatchInputMismatch.
func TestBatchStoreLogicSubmitReplayAfterAddAttaches(t *testing.T) {
	env := newCommitHookEnv(t)
	p := batchStoreTestReservation()
	p.Host, p.RunnerID = env.id.Host, env.id.Runner
	p.RootID, p.ToolCallID, p.InputHash = "r1", "call-replay", "hash-replay"
	p.Definitions = []db.BatchLogicDefinitionRow{
		batchStoreTestLogicDefinition("r1.1", "a", "[]", ""),
		batchStoreTestLogicDefinition("r1.2", "b", `["a"]`, "needs.a.result == 'completed'"),
	}
	// The Submit carries its own checkpoint (one identity, env.id, for
	// reserve and project), as batchCommit's reservation path does.
	p.Checkpoint = &db.UpdateBatchRunnerCheckpointParams{
		HostID: env.id.Host, RunnerID: env.id.Runner, Sequence: 1,
		EventType: "submit", Final: 0, UpdatedAt: 1,
	}
	_, err := env.store.ReserveIdentity(env.ctx, p)
	require.NoError(t, err)
	// A logic Add extends the root: node r1.3 with definition "c", delta
	// recorded durably (identity env.id, the projection fences require it).
	add := jobbatch.Transition{
		Sequence: 2, Event: jobbatch.Event{
			Type: jobbatch.EventAdd, Parent: "r1", Items: []jobbatch.Spec{commitHookTask()},
		}, Changed: []jobbatch.NodeView{{
			ID: "r1.3", Root: "r1", Parent: "r1", Ordinal: 3, Kind: jobbatch.KindTask,
			State: jobbatch.StateStarting, Control: jobbatch.ControlNone,
		}},
		Logic: jobbatch.LogicProjection{
			Created:     []jobbatch.LogicCreatedNode{{Root: "r1", Node: "r1.3", Parent: "r1", Ordinal: 3}},
			AddRoots:    []jobbatch.LogicCreatedNode{{Root: "r1", Node: "r1.3", Parent: "r1", Ordinal: 3}},
			Delta:       true,
			Definitions: []jobbatch.LogicDefinitionRecord{{Root: "r1", Node: "r1.3", Name: "c"}},
		},
	}
	require.NoError(t, batchCommitProject(env.ctx, env.store, env.id, false, add))
	require.Equal(t, int64(3), commitHookCount(t, env.conn, `SELECT count(*) FROM batch_logic_definitions WHERE root_id='r1'`))
	// The identical Submit replay now attaches (pre-fix it faced the whole
	// expanded image and was refused with ErrBatchInputMismatch). Checkpoint
	// nil: nothing is attempted, the replay attaches.
	attach := p
	attach.Checkpoint = nil
	replay, err := env.store.ReserveIdentity(env.ctx, attach)
	require.NoError(t, err)
	require.True(t, replay.Attached)
	require.Len(t, replay.Snapshot.Logic.Definitions, 3, "the stored image stays the expanded set")
	require.Equal(t, int64(3), commitHookCount(t, env.conn, `SELECT count(*) FROM batch_logic_definitions WHERE root_id='r1'`), "replay inserts nothing")
	// Replay contract: the checkpoint write is attempted even on attach. The
	// STALE sequence-1 replay touches 0 rows (1 < stored 2); because the
	// attach is the exact same reservation (owner/host/runner/root/tool_call/
	// input_hash) and the stored sequence >= attempted, the zero-row write is
	// a recorded no-op and the replay attaches with the stored checkpoint
	// untouched at the Add's sequence 2.
	stale := p
	replayed, err := env.store.ReserveIdentity(env.ctx, stale)
	require.NoError(t, err)
	require.True(t, replayed.Attached)
	seq, eventType, final := commitHookCheckpoint(t, env.conn, env.id.Runner)
	require.Equal(t, int64(2), seq, "stored checkpoint did not decrease under the stale replay")
	require.Equal(t, "add", eventType, "stored checkpoint stays the Add's row")
	require.Equal(t, int64(0), final)
	// HIGHER-than-stored attached replay: sequence 3 > stored 2, so the SQL
	// MUST be attempted. Force it to change zero rows with a BEFORE UPDATE
	// trigger raising IGNORE; the no-op fence refuses (stored < attempted)
	// and the replay fails with ErrBatchProjectionConflict, storing nothing.
	// Revert-check scope (per-case, round 2): this case is the FIRST failing
	// assertion for the mutation "after zero rows, accept regardless of
	// stored sequence" (drop `stored < p.Checkpoint.Sequence`): the mutatee
	// would attach here, and require.ErrorIs below fails first. It does NOT
	// catch a "skip the checkpoint SQL unless attached" mutation — this
	// replay is attached on both sides of that mutation, so the mutation
	// changes nothing observable here.
	higher := p
	higher.Checkpoint = &db.UpdateBatchRunnerCheckpointParams{
		HostID: env.id.Host, RunnerID: env.id.Runner, Sequence: 3,
		EventType: "submit", Final: 1, UpdatedAt: 2,
	}
	_, err = env.conn.ExecContext(env.ctx,
		`CREATE TRIGGER batch_replay_force_zero BEFORE UPDATE ON batch_runner_checkpoints BEGIN SELECT RAISE(IGNORE); END`)
	require.NoError(t, err)
	_, err = env.store.ReserveIdentity(env.ctx, higher)
	require.ErrorIs(t, err, session.ErrBatchProjectionConflict)
	_, err = env.conn.ExecContext(env.ctx, `DROP TRIGGER batch_replay_force_zero`)
	require.NoError(t, err)
	seq, _, _ = commitHookCheckpoint(t, env.conn, env.id.Runner)
	require.Equal(t, int64(2), seq, "failed higher-sequence replay leaves the stored checkpoint untouched")
	require.Equal(t, int64(4), commitHookCount(t, env.conn, `SELECT count(*) FROM batch_nodes WHERE root_id='r1'`), "failed replay writes nothing")
	// PLAIN-SQL-ERROR decision (round 2): a higher-sequence attached replay
	// whose checkpoint UPDATE is aborted by a trigger surfaces the plain SQL
	// error, NOT ErrBatchProjectionConflict — only the zero-row fence with
	// stored < attempted maps to the conflict sentinel. The same trigger
	// under RAISE(IGNORE) above yields zero rows and the conflict; RAISE(
	// ABORT) yields a real statement error, which must propagate as itself
	// (the no-op path can never mask a failed UPDATE).
	aborted := p
	aborted.Checkpoint = &db.UpdateBatchRunnerCheckpointParams{
		HostID: env.id.Host, RunnerID: env.id.Runner, Sequence: 3,
		EventType: "submit", Final: 1, UpdatedAt: 2,
	}
	_, err = env.conn.ExecContext(env.ctx,
		`CREATE TRIGGER batch_replay_abort_checkpoint BEFORE UPDATE ON batch_runner_checkpoints BEGIN SELECT RAISE(ABORT, 'aborted checkpoint write'); END`)
	require.NoError(t, err)
	_, err = env.store.ReserveIdentity(env.ctx, aborted)
	require.Error(t, err)
	require.False(t, errors.Is(err, session.ErrBatchProjectionConflict),
		"a trigger-aborted checkpoint write is a plain SQL error, not ErrBatchProjectionConflict")
	require.ErrorContains(t, err, "aborted checkpoint write")
	_, err = env.conn.ExecContext(env.ctx, `DROP TRIGGER batch_replay_abort_checkpoint`)
	require.NoError(t, err)
	seq, _, _ = commitHookCheckpoint(t, env.conn, env.id.Runner)
	require.Equal(t, int64(2), seq, "aborted higher-sequence replay leaves the stored checkpoint untouched")
	require.Equal(t, int64(4), commitHookCount(t, env.conn, `SELECT count(*) FROM batch_nodes WHERE root_id='r1'`), "aborted replay writes nothing")
	// The replay ROOT fence: a caller-nominated RootID that is not the live
	// root is never a replay of this reservation, even with a matching
	// checkpoint identity — refused before the no-op path can consider it.
	// The replay ROOT fence is checked BEFORE the statement too: a mismatched
	// caller-nominated RootID with a HIGHER-than-stored sequence must not be
	// let through by the rows == 1 upsert path — conflict, and the stored
	// checkpoint stays at 2. The checkpoint is COPIED before bumping its
	// sequence so p keeps its own sequence-1 checkpoint for the later cases.
	misroot := p
	misroot.RootID = "r-other"
	misrootCheckpoint := *p.Checkpoint
	misroot.Checkpoint = &misrootCheckpoint
	misroot.Checkpoint.Sequence = 3
	require.Equal(t, int64(1), p.Checkpoint.Sequence, "p keeps its own sequence-1 checkpoint")
	_, err = env.store.ReserveIdentity(env.ctx, misroot)
	require.ErrorIs(t, err, session.ErrBatchProjectionConflict)
	seq, _, _ = commitHookCheckpoint(t, env.conn, env.id.Runner)
	require.Equal(t, int64(2), seq, "root-mismatch replay with a higher sequence must not write the checkpoint")
	// The checkpoint identity is fenced BEFORE the statement: a checkpoint
	// naming a foreign host/runner must never reach the table (the upsert
	// would INSERT it and report rows == 1). Conflict, and no row inserted.
	foreignCheckpoint := p
	foreignCheckpoint.Checkpoint = &db.UpdateBatchRunnerCheckpointParams{
		HostID: "other-host", RunnerID: "runner-foreign", Sequence: 3,
		EventType: "submit", Final: 1, UpdatedAt: 2,
	}
	_, err = env.store.ReserveIdentity(env.ctx, foreignCheckpoint)
	require.ErrorIs(t, err, session.ErrBatchProjectionConflict)
	var foreignRows int64
	require.NoError(t, env.conn.QueryRowContext(env.ctx,
		`SELECT count(*) FROM batch_runner_checkpoints WHERE host_id = 'other-host' AND runner_id = 'runner-foreign'`).Scan(&foreignRows))
	require.Zero(t, foreignRows, "a foreign-identity checkpoint must never be inserted")
	// Negative coverage — identity fencing survives the no-op path: different
	// input hash (checked before host/runner/definitions), foreign host,
	// foreign runner incarnation on the owning host. Checkpoint-bearing
	// attached mismatches satisfy BOTH contracts: the typed sentinel AND
	// session.ErrBatchProjectionConflict (errors.Join).
	hash := p
	hash.InputHash = "hash-other"
	_, err = env.store.ReserveIdentity(env.ctx, hash)
	require.ErrorIs(t, err, ErrBatchInputMismatch)
	require.ErrorIs(t, err, session.ErrBatchProjectionConflict)
	foreign := p
	foreign.Host = "h2"
	_, err = env.store.ReserveIdentity(env.ctx, foreign)
	require.ErrorIs(t, err, ErrBatchForeignLiveHost)
	require.ErrorIs(t, err, session.ErrBatchProjectionConflict)
	incarnation := p
	incarnation.RunnerID = "runner-old"
	_, err = env.store.ReserveIdentity(env.ctx, incarnation)
	require.ErrorIs(t, err, ErrBatchRunnerMismatch)
	require.ErrorIs(t, err, session.ErrBatchProjectionConflict)
	// The checkpoint write fence itself is NOT weakened: a FRESH (non-attach)
	// reservation whose checkpoint sequence is below the stored one touches 0
	// rows and still surfaces ErrBatchProjectionConflict; the failed write
	// rolls the whole reservation back and the stored checkpoint stays at 2.
	fresh := batchStoreTestReservation()
	fresh.Host, fresh.RunnerID = env.id.Host, env.id.Runner
	fresh.RootID, fresh.ToolCallID, fresh.InputHash = "r2", "call-fresh", "hash-fresh"
	fresh.Checkpoint = &db.UpdateBatchRunnerCheckpointParams{
		HostID: env.id.Host, RunnerID: env.id.Runner, Sequence: 1,
		EventType: "submit", Final: 0, UpdatedAt: 3,
	}
	_, err = env.store.ReserveIdentity(env.ctx, fresh)
	require.ErrorIs(t, err, session.ErrBatchProjectionConflict)
	seq, _, _ = commitHookCheckpoint(t, env.conn, env.id.Runner)
	require.Equal(t, int64(2), seq, "failed fresh checkpoint write leaves the stored checkpoint untouched")
	require.Zero(t, commitHookCount(t, env.conn, `SELECT count(*) FROM batch_nodes WHERE root_id='r2'`), "failed checkpoint write rolls the whole reservation back")
	// Divergence detection survives: a changed original definition fails.
	// Attached checkpoint-bearing logic mismatches satisfy BOTH contracts:
	// the typed sentinel AND session.ErrBatchProjectionConflict.
	diverge := p
	diverge.Definitions = []db.BatchLogicDefinitionRow{
		batchStoreTestLogicDefinition("r1.1", "a", "[]", "failure()"),
		batchStoreTestLogicDefinition("r1.2", "b", `["a"]`, "needs.a.result == 'completed'"),
	}
	_, err = env.store.ReserveIdentity(env.ctx, diverge)
	require.ErrorIs(t, err, ErrBatchInputMismatch)
	require.ErrorIs(t, err, session.ErrBatchProjectionConflict)
	// Smuggling the Add leaf's definition into the Submit replay fails too:
	// the replay set is the Submit's own, not the whole durable image.
	smuggled := p
	smuggled.Definitions = append(smuggled.Definitions, batchStoreTestLogicDefinition("r1.3", "c", "[]", ""))
	_, err = env.store.ReserveIdentity(env.ctx, smuggled)
	require.ErrorIs(t, err, ErrBatchInputMismatch)
	require.ErrorIs(t, err, session.ErrBatchProjectionConflict)
	// Legacy-shaped replay on the live logic root is still refused.
	shadow := p
	shadow.Definitions = nil
	_, err = env.store.ReserveIdentity(env.ctx, shadow)
	require.ErrorIs(t, err, ErrBatchInputMismatch)
	require.ErrorIs(t, err, session.ErrBatchProjectionConflict)
	// Fresh-path root fence: the SAME root reserved under a DIFFERENT
	// tool call id misses the live lookup, so the insert path must fence
	// before inserting (never a raw uniqueness error).
	alteredCall := p
	alteredCall.ToolCallID = "call-other"
	_, err = env.store.ReserveIdentity(env.ctx, alteredCall)
	require.ErrorIs(t, err, session.ErrBatchProjectionConflict)
	// Node IDs are globally unique: a fresh root nominating an existing
	// DESCENDANT id ("r1.1") is fenced the same way — conflict, not a raw
	// uniqueness error from the insert.
	childCollision := p
	childCollision.ToolCallID = "call-other"
	childCollision.RootID = "r1.1"
	_, err = env.store.ReserveIdentity(env.ctx, childCollision)
	require.ErrorIs(t, err, session.ErrBatchProjectionConflict)
	// Same for a DIFFERENT owner reusing the reserved root id: fenced before
	// the insert, without requiring any session row for the new owner.
	alteredOwner := p
	alteredOwner.Owner = "owner-other"
	_, err = env.store.ReserveIdentity(env.ctx, alteredOwner)
	require.ErrorIs(t, err, session.ErrBatchProjectionConflict)
	// KNOWN GAP (#345): an identical Submit replay after a NotifyEach Submit
	// that selected a notice conflicts on the already-selected notice row
	// (SelectBatchNodeNotice matches 0 rows); not covered here.
}

func batchStoreTestStamp() *resume.RootProfile {
	return &resume.RootProfile{
		ProfileVersion: resume.ProfileVersionV1, EndpointKind: resume.ProfileEndpointInvokingProcess,
		PrincipalKind: resume.ProfilePrincipalHuman, PrincipalID: "human-1",
		ScopeKey: "scope-1", CreatedAt: 42,
	}
}

// LOCAL-Q phase-2 reservation wiring (dormant): a stamped fresh root records
// mode+profile in the SAME tx (rollback proof included); attach compares the
// stamp against the stored rows and never repairs; the no-stamp path makes
// zero new rows anywhere.
func TestBatchStoreLocalQuestionProfileWiring(t *testing.T) {
	t.Parallel()

	t.Run("fresh_root_records_mode_and_profile", func(t *testing.T) {
		t.Parallel()
		s, conn, ctx := batchStoreTestDB(t)
		p := batchStoreTestReservation()
		p.RootID, p.ToolCallID, p.InputHash = "rq1", "call-q1", "hash-q1"
		p.Checkpoint = nil // checkpoint-less attach exists; the profile write must not depend on it
		p.Stamp = batchStoreTestStamp()
		_, err := s.ReserveIdentity(ctx, p)
		require.NoError(t, err)
		var mode, spec string
		require.NoError(t, conn.QueryRowContext(ctx,
			`SELECT mode, spec_hash FROM batch_resume_roots WHERE root_id='rq1'`).Scan(&mode, &spec),
			"the mode row is committed in the SAME tx as the tree")
		require.Equal(t, "resumable", mode)
		require.Equal(t, "hash-q1", spec)
		var version, endpoint, principalKind, principalID, scopeKey string
		var createdAt int64
		require.NoError(t, conn.QueryRowContext(ctx, `
			SELECT profile_version, endpoint_kind, principal_kind, principal_id, scope_key, created_at
			FROM batch_local_question_profiles WHERE root_id='rq1'`).
			Scan(&version, &endpoint, &principalKind, &principalID, &scopeKey, &createdAt))
		require.Equal(t, "v1", version)
		require.Equal(t, "invoking_process", endpoint)
		require.Equal(t, "human", principalKind)
		require.Equal(t, "human-1", principalID)
		require.Equal(t, "scope-1", scopeKey)
		require.EqualValues(t, 42, createdAt)
	})

	t.Run("profile_failure_rolls_back_reservation", func(t *testing.T) {
		t.Parallel()
		s, conn, ctx := batchStoreTestDB(t)
		p := batchStoreTestReservation()
		p.RootID, p.ToolCallID, p.InputHash = "rq2", "call-q2", "hash-q2"
		stamp := batchStoreTestStamp()
		stamp.ProfileVersion = "v2" // outside the migration CHECK vocabulary
		p.Stamp = stamp
		_, err := s.ReserveIdentity(ctx, p)
		require.Error(t, err)
		require.ErrorIs(t, err, resume.ErrValidation)
		require.Zero(t, commitHookCount(t, conn, `SELECT count(*) FROM batch_nodes WHERE root_id='rq2'`),
			"the whole reservation rolled back with the failed profile write")
		require.Zero(t, commitHookCount(t, conn, `SELECT count(*) FROM batch_resume_roots WHERE root_id='rq2'`))
		require.Zero(t, commitHookCount(t, conn, `SELECT count(*) FROM batch_local_question_profiles WHERE root_id='rq2'`))
	})

	t.Run("attach_compare_both_directions", func(t *testing.T) {
		t.Parallel()
		s, conn, ctx := batchStoreTestDB(t)
		p := batchStoreTestReservation()
		p.RootID, p.ToolCallID, p.InputHash = "rq3", "call-q3", "hash-q3"
		p.Checkpoint = nil
		p.Stamp = batchStoreTestStamp()
		_, err := s.ReserveIdentity(ctx, p)
		require.NoError(t, err)
		// Identical stamped replay attaches.
		replay := p
		replay.Checkpoint = nil
		res, err := s.ReserveIdentity(ctx, replay)
		require.NoError(t, err)
		require.True(t, res.Attached)
		// A differently-scoped stamp on the live root refuses (host-derived
		// typed conflict, not a resubmission).
		other := p
		other.Stamp = batchStoreTestStamp()
		other.Stamp.ScopeKey = "scope-2"
		_, err = s.ReserveIdentity(ctx, other)
		require.ErrorIs(t, err, resume.ErrConflict)
		// An unstamped live root refuses a stamped attach outright: the mode
		// row is missing, nothing is read into existence.
		plain := batchStoreTestReservation()
		plain.RootID, plain.ToolCallID, plain.InputHash = "rq4", "call-q4", "hash-q4"
		plain.Checkpoint = nil
		_, err = s.ReserveIdentity(ctx, plain)
		require.NoError(t, err)
		stamped := plain
		stamped.Stamp = batchStoreTestStamp()
		_, err = s.ReserveIdentity(ctx, stamped)
		require.ErrorIs(t, err, resume.ErrConflict)
		require.Zero(t, commitHookCount(t, conn, `SELECT count(*) FROM batch_resume_roots WHERE root_id='rq4'`),
			"a refused stamped attach never creates the missing mode row")
		require.Zero(t, commitHookCount(t, conn, `SELECT count(*) FROM batch_local_question_profiles WHERE root_id='rq4'`),
			"a missing profile is never repaired on attach")
	})

	t.Run("no_stamp_zero_rows", func(t *testing.T) {
		t.Parallel()
		s, conn, ctx := batchStoreTestDB(t)
		require.Zero(t, commitHookCount(t, conn, `SELECT count(*) FROM batch_resume_roots`))
		require.Zero(t, commitHookCount(t, conn, `SELECT count(*) FROM batch_local_question_profiles`))
		p := batchStoreTestReservation()
		p.RootID, p.ToolCallID = "rq5", "call-q5"
		p.Checkpoint = nil
		_, err := s.ReserveIdentity(ctx, p)
		require.NoError(t, err)
		require.Zero(t, commitHookCount(t, conn, `SELECT count(*) FROM batch_resume_roots`),
			"the no-stamp path writes zero mode rows")
		require.Zero(t, commitHookCount(t, conn, `SELECT count(*) FROM batch_local_question_profiles`),
			"the no-stamp path writes zero profile rows")
	})
}

// TestBatchStoreLocalQuestionProfileMatrix completes the phase-3 behavioral
// matrix on the reservation adapter: concurrent first-winner reservations,
// atomic snapshot visibility across a second connection (via the
// snapshotFault seam), a driver-injected profile-write failure that must
// leave NO row anywhere, the zero-SQL no-stamp fast path (statement counted
// through the batchSQLLog driver), and the host-derived typed refusal.
func TestBatchStoreLocalQuestionProfileMatrix(t *testing.T) {
	t.Parallel()

	t.Run("simultaneous_same_stamp_one_fresh_rest_attach", func(t *testing.T) {
		t.Parallel()
		s, conn, ctx := batchStoreTestDB(t)
		p := batchStoreTestReservation()
		p.RootID, p.ToolCallID, p.InputHash = "rqc1", "call-qc1", "hash-qc1"
		p.Checkpoint = nil
		p.Stamp = batchStoreTestStamp()
		const racers = 2
		type res struct {
			r   BatchReservationResult
			err error
		}
		ch := make(chan res, racers)
		var start sync.WaitGroup
		start.Add(1)
		for i := 0; i < racers; i++ {
			go func() {
				start.Wait()
				r, err := s.ReserveIdentity(ctx, p)
				ch <- res{r: r, err: err}
			}()
		}
		start.Done()
		fresh := 0
		attached := 0
		for i := 0; i < racers; i++ {
			out := <-ch
			require.NoError(t, out.err)
			if out.r.Attached {
				attached++
			} else {
				fresh++
			}
		}
		require.Equal(t, 1, fresh, "exactly one reservation inserts the fresh tree")
		require.EqualValues(t, racers-1, attached, "every other identical reservation attaches")
		require.EqualValues(t, 3, commitHookCount(t, conn, `SELECT count(*) FROM batch_nodes WHERE root_id='rqc1'`),
			"one tree only: attaching racers insert nothing")
		require.EqualValues(t, 1, commitHookCount(t, conn, `SELECT count(*) FROM batch_local_question_profiles WHERE root_id='rqc1'`),
			"one profile row total: insert-or-ignore never duplicates")
		require.EqualValues(t, 1, commitHookCount(t, conn, `SELECT count(*) FROM batch_resume_roots WHERE root_id='rqc1'`))
	})

	t.Run("simultaneous_different_stamp_loser_conflicts", func(t *testing.T) {
		t.Parallel()
		s, conn, ctx := batchStoreTestDB(t)
		p := batchStoreTestReservation()
		p.RootID, p.ToolCallID, p.InputHash = "rqc2", "call-qc2", "hash-qc2"
		p.Checkpoint = nil
		p.Stamp = batchStoreTestStamp()
		other := p
		other.Stamp = batchStoreTestStamp()
		other.Stamp.PrincipalID = "human-2"
		ch := make(chan error, 2)
		var start sync.WaitGroup
		start.Add(1)
		for _, cand := range []BatchReservation{p, other} {
			go func(c BatchReservation) {
				start.Wait()
				_, err := s.ReserveIdentity(ctx, c)
				ch <- err
			}(cand)
		}
		start.Done()
		var conflicts int
		for i := 0; i < 2; i++ {
			if err := <-ch; err != nil {
				require.ErrorIs(t, err, resume.ErrConflict, "the losing stamp must fail typed, never attach")
				conflicts++
			}
		}
		require.Equal(t, 1, conflicts, "exactly one winner, exactly one typed loser")
		// No partial rows from the loser: one profile row, the winner's.
		require.EqualValues(t, 1, commitHookCount(t, conn, `SELECT count(*) FROM batch_local_question_profiles WHERE root_id='rqc2'`))
		var principal string
		require.NoError(t, conn.QueryRowContext(ctx,
			`SELECT principal_id FROM batch_local_question_profiles WHERE root_id='rqc2'`).Scan(&principal))
		require.Contains(t, []string{"human-1", "human-2"}, principal,
			"exactly one committed winner stands, whichever raced in first")
	})

	t.Run("snapshot_visibility_all_or_nothing", func(t *testing.T) {
		t.Parallel()
		ctx2, w, r := batchReaderTestDBs(t)
		s := NewBatchStore(w)
		// SUCCESS branch: after the reservation commits, a second connection
		// observes the WHOLE tree + mode + profile together (never a tree
		// without its mode/profile).
		p := batchStoreTestReservation()
		p.RootID, p.ToolCallID, p.InputHash = "rqc3", "call-qc3", "hash-qc3"
		p.Checkpoint = nil
		p.Stamp = batchStoreTestStamp()
		_, err := s.ReserveIdentity(ctx2, p)
		require.NoError(t, err)
		require.EqualValues(t, 3, commitHookCount(t, r, `SELECT count(*) FROM batch_nodes WHERE root_id='rqc3'`))
		require.EqualValues(t, 1, commitHookCount(t, r, `SELECT count(*) FROM batch_resume_roots WHERE root_id='rqc3'`))
		require.EqualValues(t, 1, commitHookCount(t, r, `SELECT count(*) FROM batch_local_question_profiles WHERE root_id='rqc3'`))
		// FAILURE branch (snapshotFault seam): the injected fault aborts the
		// tx after every insert, before the read — the second connection sees
		// NOTHING, not even the tree, because the mode+profile write shares
		// the reservation tx.
		faulted := NewBatchStore(w)
		faulted.snapshotFault = func() error { return errors.New("read-back fault") }
		pf := p
		pf.RootID, pf.ToolCallID, pf.InputHash = "rqc4", "call-qc4", "hash-qc4"
		_, err = faulted.ReserveIdentity(ctx2, pf)
		require.ErrorContains(t, err, "read-back fault")
		require.Zero(t, commitHookCount(t, r, `SELECT count(*) FROM batch_nodes WHERE root_id='rqc4'`),
			"the fault rolls the whole reservation back")
		require.Zero(t, commitHookCount(t, r, `SELECT count(*) FROM batch_resume_roots WHERE root_id='rqc4'`))
		require.Zero(t, commitHookCount(t, r, `SELECT count(*) FROM batch_local_question_profiles WHERE root_id='rqc4'`))
	})

	t.Run("profile_write_failure_leaves_no_rows", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		dir := t.TempDir()
		// Migrate through the production pool first; the sqllog-wrapped pool
		// then serves the reservation under a driver-level insert failure.
		conn, err := db.Connect(ctx, dir)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.ReleaseConn(conn)) })
		logConn, log := newBatchSQLLogDB(t, dbtest.DSN(storepath.StoreV1Path(dir))+
			"&_pragma=busy_timeout(10000)&_txlock=immediate&_pragma=foreign_keys(ON)")
		require.NoError(t, seedSession(ctx, db.New(conn), "owner"))
		s := NewBatchStore(logConn)
		log.FailExec = func(query string) bool {
			return strings.Contains(query, "INSERT INTO batch_local_question_profiles")
		}
		p := batchStoreTestReservation()
		p.RootID, p.ToolCallID, p.InputHash = "rqc5", "call-qc5", "hash-qc5"
		p.Stamp = batchStoreTestStamp()
		// A checkpoint IS attempted in the same tx (the failure must precede
		// and abort it too: no node, no mode, no profile, no checkpoint).
		p.Checkpoint = &db.UpdateBatchRunnerCheckpointParams{
			HostID: "host", RunnerID: "runner", Sequence: 1,
			EventType: "submit", Final: 0, UpdatedAt: 1,
		}
		_, err = s.ReserveIdentity(ctx, p)
		require.Error(t, err, "the injected profile-insert failure aborts the reservation")
		require.Zero(t, commitHookCount(t, conn, `SELECT count(*) FROM batch_nodes WHERE root_id='rqc5'`), "no node row")
		require.Zero(t, commitHookCount(t, conn, `SELECT count(*) FROM batch_resume_roots WHERE root_id='rqc5'`), "no mode row")
		require.Zero(t, commitHookCount(t, conn, `SELECT count(*) FROM batch_local_question_profiles WHERE root_id='rqc5'`), "no profile row")
		require.Zero(t, commitHookCount(t, conn, `SELECT count(*) FROM batch_runner_checkpoints`), "no checkpoint row")
		require.Zero(t, commitHookCount(t, conn, `SELECT count(*) FROM batch_nodes WHERE state NOT IN ('pending')`), "no started marker")
	})

	t.Run("profile_recorded_in_reservation_tx", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		dir := t.TempDir()
		conn, err := db.Connect(ctx, dir)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.ReleaseConn(conn)) })
		logConn, log := newBatchSQLLogDB(t, dbtest.DSN(storepath.StoreV1Path(dir))+
			"&_pragma=busy_timeout(10000)&_txlock=immediate&_pragma=foreign_keys(ON)")
		require.NoError(t, seedSession(ctx, db.New(conn), "owner"))
		s := NewBatchStore(logConn)
		p := batchStoreTestReservation()
		p.RootID, p.ToolCallID, p.InputHash = "rqc8", "call-qc8", "hash-qc8"
		p.Checkpoint = nil
		p.Stamp = batchStoreTestStamp()
		res, err := s.ReserveIdentity(ctx, p)
		require.NoError(t, err)
		require.Equal(t, "rqc8", res.Snapshot.Root.RootID)
		// The mode AND profile rows are recorded inside the SAME transaction
		// as the tree: the whole stamped fresh reservation is exactly ONE
		// writer tx. A mutant that moves the profile write onto its own
		// connection/commit needs a second BEGIN/COMMIT and fails here. (The
		// profile :exec insert is driver-logged; tree inserts run through
		// prepared statements and are not, hence the row check below.)
		require.Equal(t, []string{"begin", "commit"}, log.txEventsSnapshot(),
			"the stamped reservation is a single transaction")
		require.Equal(t, 1, batchSQLLogCountContaining(log, "INSERT INTO batch_local_question_profiles"))
		require.EqualValues(t, 1, commitHookCount(t, conn, `SELECT count(*) FROM batch_local_question_profiles WHERE root_id='rqc8'`))
		require.EqualValues(t, 1, commitHookCount(t, conn, `SELECT count(*) FROM batch_resume_roots WHERE root_id='rqc8'`))
	})

	t.Run("no_stamp_zero_sql", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		dir := t.TempDir()
		conn, err := db.Connect(ctx, dir)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.ReleaseConn(conn)) })
		logConn, log := newBatchSQLLogDB(t, dbtest.DSN(storepath.StoreV1Path(dir))+
			"&_pragma=busy_timeout(10000)&_txlock=immediate&_pragma=foreign_keys(ON)")
		require.NoError(t, seedSession(ctx, db.New(conn), "owner"))
		s := NewBatchStore(logConn)
		// Drop every migration-era statement so the count below is exact.
		log.mu.Lock()
		log.entries = nil
		log.mu.Unlock()
		p := batchStoreTestReservation()
		p.RootID, p.ToolCallID, p.InputHash = "rqc6", "call-qc6", "hash-qc6"
		p.RunnerID = "runner"
		p.Stamp = nil
		p.Checkpoint = &db.UpdateBatchRunnerCheckpointParams{
			HostID: "host", RunnerID: "runner", Sequence: 1,
			EventType: "submit", Final: 0, UpdatedAt: 1,
		}
		_, err = s.ReserveIdentity(ctx, p)
		require.NoError(t, err)
		require.Zero(t, batchSQLLogCountContaining(log, "batch_resume_roots"),
			"the nil-stamp reservation touches the mode table ZERO times")
		require.Zero(t, batchSQLLogCountContaining(log, "batch_local_question_profiles"),
			"the nil-stamp reservation touches the profile table ZERO times")
	})

	t.Run("typed_refusal_from_host", func(t *testing.T) {
		t.Parallel()
		s, conn, ctx := batchStoreTestDB(t)
		p := batchStoreTestReservation()
		p.RootID, p.ToolCallID, p.InputHash = "rqc7", "call-qc7", "hash-qc7"
		p.Checkpoint = nil
		p.Stamp = batchStoreTestStamp()
		_, err := s.ReserveIdentity(ctx, p)
		require.NoError(t, err)
		other := p
		other.Stamp.ScopeKey = "scope-foreign"
		// A PLAIN context (no values, no stamps): the refusal is derived from
		// the HOST's stored rows, never from submitting-command context.
		_, err = s.ReserveIdentity(context.Background(), other)
		require.ErrorIs(t, err, resume.ErrConflict, "the typed refusal surfaces from the host store")
		require.ErrorContains(t, err, "does not match the admission stamp",
			"the wording is the host's attach comparator, not the command's")
		require.EqualValues(t, 1, commitHookCount(t, conn, `SELECT count(*) FROM batch_local_question_profiles WHERE root_id='rqc7'`))
		// The detached stamp is never serialized: every AdmissionStamp field
		// is json:"-".
		raw, err := json.Marshal(jobbatch.AdmissionStamp{})
		require.NoError(t, err)
		require.Equal(t, "{}", string(raw), "the stamp stays out of the wire format")
	})
}
