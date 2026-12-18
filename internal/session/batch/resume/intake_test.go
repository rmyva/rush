package resume

// ResumeIntakeShapes: the MODE-4 dormant intake lane over the additive
// batch_resume_roots table. The upgrade path under test is the REAL one:
// a store migrated only through the frozen fixture set BEFORE the MODE-4
// migration (head 20261215000002) is closed and reopened through the
// production pool (db.Connect), which migrates it forward to the new head.
// Absence of a row always reads as ModePrivate; unknown stored values and
// conflicting rewrites are typed errors, never silently private.

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/db/dbtest"
	"github.com/PHPCraftdream/rush/internal/store/db/migrater"
	"github.com/PHPCraftdream/rush/internal/store/db/storepath"
	"github.com/stretchr/testify/require"
)

func intakeFixture(t *testing.T) (*sql.DB, context.Context) {
	t.Helper()
	ctx := context.Background()
	conn, err := db.Connect(ctx, t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(conn)) })
	q := db.New(conn)
	_, err = q.CreateSession(ctx, db.CreateSessionParams{ID: "owner", Title: "owner"})
	require.NoError(t, err)
	_, err = q.ReserveBatchNode(ctx, db.ReserveBatchNodeParams{
		NodeID: "root1", RootID: "root1", OwnerSessionID: "owner",
		HostID: "host-1", RunnerID: "runner-1", Ordinal: 0, Kind: "batch",
		ToolCallID: nullStr("call-root"), InputHash: nullStr("hash-root"),
		OriginCli: 1, Mode: nullStr("parallel"), Notify: nullStr("all"),
		TaskGroup: "", State: "pending", ControlState: "none", RootSequence: 1, ProjectionSequence: 1,
		Token: 1, ChildSessionID: nullStr("child"), CreatedAt: 1, UpdatedAt: 1,
	})
	require.NoError(t, err)
	return conn, ctx
}

func intakeSeedRoot(t *testing.T, ctx context.Context, conn *sql.DB) {
	t.Helper()
	_, err := conn.ExecContext(ctx, `
		INSERT INTO sessions (id, title, message_count, prompt_tokens, completion_tokens, cost, updated_at, created_at)
			VALUES ('legacy', 'legacy', 0, 0, 0, 0, 1, 1);
		INSERT INTO batch_nodes (node_id, root_id, owner_session_id, host_id, ordinal, kind, mode,
			tool_call_id, input_hash, state, created_at, updated_at)
			VALUES ('oldroot', 'oldroot', 'legacy', 'host-old', 0, 'batch', 'parallel',
			'call', 'hash', 'completed', 1, 1);
	`)
	require.NoError(t, err)
}

func intakeTableSchemas(t *testing.T, conn *sql.DB) map[string]string {
	t.Helper()
	rows, err := conn.QueryContext(context.Background(),
		`SELECT name, sql FROM sqlite_master WHERE type='table' AND name LIKE 'batch_resume%' ORDER BY name`)
	require.NoError(t, err)
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var name, ddl string
		require.NoError(t, rows.Scan(&name, &ddl))
		out[name] = ddl
	}
	require.NoError(t, rows.Err())
	return out
}

func TestResumeIntakeShapes(t *testing.T) {
	t.Parallel()

	t.Run("record", func(t *testing.T) {
		t.Parallel()
		conn, ctx := intakeFixture(t)

		// Absent root reads private.
		mode, err := ReadRootMode(ctx, conn, "root1")
		require.NoError(t, err)
		require.Equal(t, ModePrivate, mode)

		// Record resumable, read back.
		require.NoError(t, RecordRootMode(ctx, conn, "root1", ModeResumable, "spec-1"))
		mode, err = ReadRootMode(ctx, conn, "root1")
		require.NoError(t, err)
		require.Equal(t, ModeResumable, mode)

		// Identical record (mode+hash) twice is a no-op success.
		require.NoError(t, RecordRootMode(ctx, conn, "root1", ModeResumable, "spec-1"))
		mode, err = ReadRootMode(ctx, conn, "root1")
		require.NoError(t, err)
		require.Equal(t, ModeResumable, mode)

		// Different mode conflicts; first record unchanged.
		err = RecordRootMode(ctx, conn, "root1", ModePrivate, "spec-1")
		require.ErrorIs(t, err, ErrConflict)
		mode, err = ReadRootMode(ctx, conn, "root1")
		require.NoError(t, err)
		require.Equal(t, ModeResumable, mode)

		// Different spec_hash conflicts; first record unchanged.
		err = RecordRootMode(ctx, conn, "root1", ModeResumable, "spec-2")
		require.ErrorIs(t, err, ErrConflict)
		var spec string
		require.NoError(t, conn.QueryRowContext(ctx,
			"SELECT spec_hash FROM batch_resume_roots WHERE root_id='root1'").Scan(&spec))
		require.Equal(t, "spec-1", spec)

		// Validation: empty root id and out-of-vocabulary mode.
		err = RecordRootMode(ctx, conn, "", ModeResumable, "spec-1")
		require.ErrorIs(t, err, ErrValidation)
		err = RecordRootMode(ctx, conn, "root1", RootMode("bogus"), "spec-1")
		require.ErrorIs(t, err, ErrValidation)

		// Storage CHECK: a raw 'bogus' mode row is unrepresentable.
		_, err = conn.ExecContext(ctx,
			"INSERT INTO batch_resume_roots (root_id, mode, spec_hash, created_at) VALUES ('root9', 'bogus', 'h', 1)")
		require.Error(t, err, "CHECK (mode IN ('private','resumable')) must hold")
	})

	t.Run("unknown_mode_never_private", func(t *testing.T) {
		t.Parallel()
		conn, ctx := intakeFixture(t)
		require.NoError(t, RecordRootMode(ctx, conn, "root1", ModeResumable, "spec-1"))
		// The storage CHECK refuses a 'weird' UPDATE, so the corrupted-value
		// read path is exercised by bypassing CHECK enforcement for exactly
		// this statement (the CHECK itself is proven in "record").
		_, err := conn.ExecContext(ctx, "PRAGMA ignore_check_constraints=ON")
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx,
			"UPDATE batch_resume_roots SET mode='weird' WHERE root_id='root1'")
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, "PRAGMA ignore_check_constraints=OFF")
		require.NoError(t, err)
		mode, err := ReadRootMode(ctx, conn, "root1")
		require.Error(t, err, "unknown stored value must be a typed error")
		require.ErrorIs(t, err, ErrUnknownRootMode)
		require.NotEqual(t, ModePrivate, mode)
	})

	t.Run("cascade", func(t *testing.T) {
		t.Parallel()
		conn, ctx := intakeFixture(t)
		require.NoError(t, RecordRootMode(ctx, conn, "root1", ModeResumable, "spec-1"))
		_, err := conn.ExecContext(ctx, "DELETE FROM batch_nodes WHERE node_id='root1'")
		require.NoError(t, err)
		var rows int
		require.NoError(t, conn.QueryRowContext(ctx,
			"SELECT count(*) FROM batch_resume_roots WHERE root_id='root1'").Scan(&rows))
		require.Zero(t, rows, "the mode row cascades away with the root node")
		mode, err := ReadRootMode(ctx, conn, "root1")
		require.NoError(t, err)
		require.Equal(t, ModePrivate, mode, "a cascaded-away root reads private again")
	})

	t.Run("closed_conn_errors", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		closedDir := t.TempDir()
		closed, err := db.Connect(ctx, closedDir)
		require.NoError(t, err)
		require.NoError(t, closed.Close())
		t.Cleanup(func() { _ = db.ReleaseConn(closed) })
		mode, err := ReadRootMode(ctx, closed, "root1")
		require.Error(t, err, "a closed connection must error, never read private")
		require.NotEqual(t, ModePrivate, mode)
		err = RecordRootMode(ctx, closed, "root1", ModeResumable, "spec-1")
		require.Error(t, err)
	})

	t.Run("upgrade", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		dir := t.TempDir()
		storePath := storepath.StoreV1Path(dir)
		// Fixture set: every active migration EXCEPT the MODE-4 and LOCAL-Q
		// dormant ones, so the store migrates only through 20261215000002
		// (ADOPT head).
		active, err := migrater.ActiveFS()
		require.NoError(t, err)
		entries, err := fs.ReadDir(active, ".")
		require.NoError(t, err)
		const mode4 = "20261217000001_batch_resume_roots.sql"
		const localq = "20261217000002_batch_local_question_profiles.sql"
		subset := t.TempDir()
		for _, e := range entries {
			if !strings.HasSuffix(e.Name(), ".sql") || e.Name() == mode4 || e.Name() == localq {
				continue
			}
			b, err := fs.ReadFile(active, e.Name())
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(subset, e.Name()), b, 0o644))
		}
		conn := dbtest.OpenSingle(t, storePath)
		require.NoError(t, migrater.ApplyLocked(ctx, conn, storePath, os.DirFS(subset), migrater.MigrateOptions{MayMigrate: true}))
		var version int64
		require.NoError(t, conn.QueryRowContext(ctx,
			`SELECT max(version_id) FROM goose_db_version WHERE is_applied=1`).Scan(&version))
		require.EqualValues(t, 20261215000002, version)
		intakeSeedRoot(t, ctx, conn)
		before := intakeTableSchemas(t, conn)
		_, err = conn.ExecContext(ctx,
			"INSERT INTO batch_resume_roots (root_id, mode, spec_hash, created_at) VALUES ('x', 'private', 'h', 1)")
		require.Error(t, err, "the MODE-4 table must not exist at the pre-upgrade head")
		require.NoError(t, conn.Close())

		pooled, err := db.Connect(ctx, dir)
		require.NoError(t, err, "the pool open must migrate the store forward to the dormant-migration head")
		defer func() { require.NoError(t, db.ReleaseConn(pooled)) }()
		require.NoError(t, pooled.QueryRowContext(ctx,
			`SELECT max(version_id) FROM goose_db_version WHERE is_applied=1`).Scan(&version))
		require.EqualValues(t, 20261217000002, version)
		after := intakeTableSchemas(t, pooled)
		_, ok := after["batch_resume_roots"]
		require.True(t, ok, "batch_resume_roots must exist after the upgrade")
		// The mode CHECK is part of the stored schema contract: the raw
		// 'bogus'-mode refusal in "record" must come from THIS DDL, and the
		// vocabulary must match the typed lane exactly.
		require.Contains(t, after["batch_resume_roots"],
			"CHECK (mode IN ('private', 'resumable'))",
			"batch_resume_roots DDL must pin the mode CHECK")
		var profileTables int
		require.NoError(t, pooled.QueryRowContext(ctx,
			"SELECT count(*) FROM sqlite_master WHERE type='table' AND name='batch_local_question_profiles'").Scan(&profileTables))
		require.Equal(t, 1, profileTables, "batch_local_question_profiles must exist after the upgrade")
		var profileRows int
		require.NoError(t, pooled.QueryRowContext(ctx,
			"SELECT count(*) FROM batch_local_question_profiles").Scan(&profileRows))
		require.Zero(t, profileRows, "no backfill: the profile table starts empty")
		// Existing-table schemas identical before/after.
		for name, ddl := range before {
			require.Equal(t, ddl, after[name], name)
		}
		var rows int
		require.NoError(t, pooled.QueryRowContext(ctx, "SELECT count(*) FROM batch_resume_roots").Scan(&rows))
		require.Zero(t, rows, "no backfill: the table starts empty")
		// The seeded pre-upgrade root reads private.
		mode, err := ReadRootMode(ctx, pooled, "oldroot")
		require.NoError(t, err)
		require.Equal(t, ModePrivate, mode)
	})
}

func intakeProfile() RootProfile {
	return RootProfile{
		ProfileVersion: ProfileVersionV1, EndpointKind: ProfileEndpointInvokingProcess,
		PrincipalKind: ProfilePrincipalHuman, PrincipalID: "human-1", ScopeKey: "scope-1", CreatedAt: 42,
	}
}

func TestResumeIntakeProfileShapes(t *testing.T) {
	t.Parallel()

	t.Run("record_read", func(t *testing.T) {
		t.Parallel()
		conn, ctx := intakeFixture(t)
		_, found, err := ReadRootProfileTx(ctx, db.New(conn), "root1")
		require.NoError(t, err)
		require.False(t, found, "absent profile reads not-found, never fabricated")

		// The profile row FKs to batch_resume_roots: the mode row comes first
		// (the reservation adapter records mode, then profile, in one tx).
		require.NoError(t, RecordRootModeTx(ctx, db.New(conn), "root1", ModeResumable, "spec-1"))

		p := intakeProfile()
		require.NoError(t, RecordRootProfileTx(ctx, db.New(conn), "root1", "owner", p))
		got, found, err := ReadRootProfileTx(ctx, db.New(conn), "root1")
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, p, got)

		// Identical record twice is a no-op success; the first winner stands.
		require.NoError(t, RecordRootProfileTx(ctx, db.New(conn), "root1", "owner", p))
		got, _, _ = ReadRootProfileTx(ctx, db.New(conn), "root1")
		require.Equal(t, p, got)

		// Any different stored value is a hard ErrConflict, never overwritten.
		other := p
		other.ScopeKey = "scope-2"
		require.ErrorIs(t, RecordRootProfileTx(ctx, db.New(conn), "root1", "owner", other), ErrConflict)
		other = p
		other.PrincipalID = "human-2"
		require.ErrorIs(t, RecordRootProfileTx(ctx, db.New(conn), "root1", "owner", other), ErrConflict)
		other = p
		other.CreatedAt = 43
		require.ErrorIs(t, RecordRootProfileTx(ctx, db.New(conn), "root1", "owner", other), ErrConflict)
		got, _, _ = ReadRootProfileTx(ctx, db.New(conn), "root1")
		require.Equal(t, p, got, "the first committed winner is never overwritten")
	})

	t.Run("validation_and_root_fence", func(t *testing.T) {
		t.Parallel()
		conn, ctx := intakeFixture(t)
		q := db.New(conn)
		bad := intakeProfile()
		bad.ProfileVersion = "v2"
		require.ErrorIs(t, RecordRootProfileTx(ctx, q, "root1", "owner", bad), ErrValidation)
		bad = intakeProfile()
		bad.EndpointKind = "other"
		require.ErrorIs(t, RecordRootProfileTx(ctx, q, "root1", "owner", bad), ErrValidation)
		bad = intakeProfile()
		bad.PrincipalKind = "robot"
		require.ErrorIs(t, RecordRootProfileTx(ctx, q, "root1", "owner", bad), ErrValidation)
		bad = intakeProfile()
		bad.PrincipalID = ""
		require.ErrorIs(t, RecordRootProfileTx(ctx, q, "root1", "owner", bad), ErrValidation)
		bad = intakeProfile()
		bad.ScopeKey = ""
		require.ErrorIs(t, RecordRootProfileTx(ctx, q, "root1", "owner", bad), ErrValidation)
		bad = intakeProfile()
		bad.CreatedAt = 0
		require.ErrorIs(t, RecordRootProfileTx(ctx, q, "root1", "owner", bad), ErrValidation)
		// A non-root node id is not a real root row.
		require.ErrorIs(t, RecordRootProfileTx(ctx, q, "nope", "owner", intakeProfile()), ErrAddressNotInTree)
		// A known owner that does not match the root's owner is a conflict.
		require.ErrorIs(t, RecordRootProfileTx(ctx, q, "root1", "other-owner", intakeProfile()), ErrConflict)
		_, found, err := ReadRootProfileTx(ctx, q, "root1")
		require.NoError(t, err)
		require.False(t, found, "no profile row survives any refused record")
	})

	t.Run("attach_compare", func(t *testing.T) {
		t.Parallel()
		conn, ctx := intakeFixture(t)
		q := db.New(conn)
		stamp := intakeProfile()

		// A stamped attach to a root with no mode row refuses.
		require.ErrorIs(t, CheckRootProfileAttachTx(ctx, q, "root1", "spec-1", &stamp), ErrConflict)
		// A stamped attach to a mode row without a profile refuses.
		require.NoError(t, RecordRootModeTx(ctx, q, "root1", ModeResumable, "spec-1"))
		require.ErrorIs(t, CheckRootProfileAttachTx(ctx, q, "root1", "spec-1", &stamp), ErrConflict)
		// Matching record attaches.
		require.NoError(t, RecordRootProfileTx(ctx, q, "root1", "owner", stamp))
		require.NoError(t, CheckRootProfileAttachTx(ctx, q, "root1", "spec-1", &stamp))
		// Any direction mismatch refuses: scope, hash, mode.
		other := stamp
		other.ScopeKey = "scope-2"
		require.ErrorIs(t, CheckRootProfileAttachTx(ctx, q, "root1", "spec-1", &other), ErrConflict)
		require.ErrorIs(t, CheckRootProfileAttachTx(ctx, q, "root1", "spec-2", &stamp), ErrConflict)
		// The refused attach never repairs or creates anything.
		var rows int
		require.NoError(t, conn.QueryRowContext(ctx,
			"SELECT count(*) FROM batch_local_question_profiles WHERE root_id='root1'").Scan(&rows))
		require.Equal(t, 1, rows)
		require.NoError(t, conn.QueryRowContext(ctx,
			"SELECT count(*) FROM batch_resume_roots WHERE root_id='root1'").Scan(&rows))
		require.Equal(t, 1, rows)

		// The pure comparator checks BOTH directions: unstamped vs profile
		// refuses, stamped vs missing refuses, matching pairs pass.
		root, err := q.BatchResumeRootByRootID(ctx, "root1")
		require.NoError(t, err)
		prof, err := q.BatchLocalQuestionProfileByRootID(ctx, "root1")
		require.NoError(t, err)
		require.True(t, RootProfileMatches(&root, &prof, ModeResumable, "spec-1", &stamp))
		// Every compare field is load-bearing on its own: dropping ANY one of
		// them from the comparator must flip exactly its own refusal. Each case
		// corrupts a PRISTINE copy in exactly one field, so no case's outcome
		// depends on Go's random map iteration order.
		pristine := prof
		mutators := map[string]func(*db.BatchResumeRoot, *db.BatchLocalQuestionProfile, *RootMode, *string){
			"version": func(_ *db.BatchResumeRoot, pp *db.BatchLocalQuestionProfile, _ *RootMode, _ *string) {
				pp.ProfileVersion = "v2"
			},
			"scope": func(_ *db.BatchResumeRoot, pp *db.BatchLocalQuestionProfile, _ *RootMode, _ *string) {
				pp.ScopeKey = "scope-x"
			},
			"endpoint": func(_ *db.BatchResumeRoot, pp *db.BatchLocalQuestionProfile, _ *RootMode, _ *string) {
				pp.EndpointKind = "other"
			},
			"principal_id": func(_ *db.BatchResumeRoot, pp *db.BatchLocalQuestionProfile, _ *RootMode, _ *string) {
				pp.PrincipalID = "human-x"
			},
			"principal_knd": func(_ *db.BatchResumeRoot, pp *db.BatchLocalQuestionProfile, _ *RootMode, _ *string) {
				pp.PrincipalKind = "robot"
			},
			"mode": func(_ *db.BatchResumeRoot, _ *db.BatchLocalQuestionProfile, mm *RootMode, _ *string) {
				*mm = ModePrivate
			},
			"spec_hash": func(_ *db.BatchResumeRoot, _ *db.BatchLocalQuestionProfile, _ *RootMode, hh *string) { *hh = "spec-x" },
		}
		for field, mutate := range mutators {
			cr, cp, cm, chash := root, pristine, ModeResumable, "spec-1"
			mutate(&cr, &cp, &cm, &chash)
			require.False(t, RootProfileMatches(&cr, &cp, cm, chash, &stamp),
				"corrupting ONLY the %s compare field must refuse the attach", field)
		}
		require.False(t, RootProfileMatches(&root, &prof, ModeResumable, "spec-1", nil),
			"unstamped attach against a stored profile refuses")
		require.False(t, RootProfileMatches(&root, &prof, ModeResumable, "spec-2", &stamp))
		require.False(t, RootProfileMatches(&root, nil, ModeResumable, "spec-1", &stamp),
			"stamped attach against a missing profile refuses")
		require.True(t, RootProfileMatches(nil, nil, ModePrivate, "", nil),
			"unstamped vs no rows is compatible")
		require.False(t, RootProfileMatches(nil, nil, ModePrivate, "", &stamp))
	})

	t.Run("mode_tx", func(t *testing.T) {
		t.Parallel()
		conn, ctx := intakeFixture(t)
		q := db.New(conn)
		require.NoError(t, RecordRootModeTx(ctx, q, "root1", ModeResumable, "spec-1"))
		require.NoError(t, RecordRootModeTx(ctx, q, "root1", ModeResumable, "spec-1"), "identical is a no-op")
		require.ErrorIs(t, RecordRootModeTx(ctx, q, "root1", ModePrivate, "spec-1"), ErrConflict)
		require.ErrorIs(t, RecordRootModeTx(ctx, q, "root1", ModeResumable, "spec-2"), ErrConflict)
	})
}

// TestResumeIntakeProfileSchemaLifecycle completes the LOCAL-Q migration
// matrix for the profile lane: a store parked at the MODE-4 head, the
// production reopen that adds ONLY the profile table, the Down body dropping
// only that table, the profile row's FK cascade, and the shared
// StampedSpecHash rule (the unstamped path must stay byte-identical to the
// historical plain-spec rule).
func TestResumeIntakeProfileSchemaLifecycle(t *testing.T) {
	t.Parallel()

	t.Run("mode4_store_then_reopen", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		dir := t.TempDir()
		storePath := storepath.StoreV1Path(dir)
		// Fixture set: every active migration EXCEPT the LOCAL-Q profile one,
		// so the store migrates exactly through the MODE-4 head.
		active, err := migrater.ActiveFS()
		require.NoError(t, err)
		entries, err := fs.ReadDir(active, ".")
		require.NoError(t, err)
		const localq = "20261217000002_batch_local_question_profiles.sql"
		subset := t.TempDir()
		for _, e := range entries {
			if !strings.HasSuffix(e.Name(), ".sql") || e.Name() == localq {
				continue
			}
			b, err := fs.ReadFile(active, e.Name())
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(subset, e.Name()), b, 0o644))
		}
		conn := dbtest.OpenSingle(t, storePath)
		require.NoError(t, migrater.ApplyLocked(ctx, conn, storePath, os.DirFS(subset), migrater.MigrateOptions{MayMigrate: true}))
		var version int64
		require.NoError(t, conn.QueryRowContext(ctx,
			`SELECT max(version_id) FROM goose_db_version WHERE is_applied=1`).Scan(&version))
		require.EqualValues(t, 20261217000001, version)
		_, err = conn.ExecContext(ctx, "SELECT count(*) FROM batch_resume_roots")
		require.NoError(t, err, "the MODE-4 table exists at its own head")
		_, err = conn.ExecContext(ctx, "SELECT count(*) FROM batch_local_question_profiles")
		require.Error(t, err, "the profile table must not exist at the MODE-4 head")
		require.NoError(t, conn.Close())
		// Reopen through the production pool: the LOCAL-Q migration lands and
		// is idempotent in the goose sense (a second open changes nothing).
		pooled, err := db.Connect(ctx, dir)
		require.NoError(t, err)
		defer func() { require.NoError(t, db.ReleaseConn(pooled)) }()
		require.NoError(t, pooled.QueryRowContext(ctx,
			`SELECT max(version_id) FROM goose_db_version WHERE is_applied=1`).Scan(&version))
		require.EqualValues(t, 20261217000002, version)
		var rows int
		require.NoError(t, pooled.QueryRowContext(ctx, "SELECT count(*) FROM batch_local_question_profiles").Scan(&rows))
		require.Zero(t, rows, "the added table starts empty: no backfill on the MODE-4 store")
		mode, err := ReadRootMode(ctx, pooled, "nope")
		require.NoError(t, err)
		require.Equal(t, ModePrivate, mode)
	})

	t.Run("down_drops_only_profiles", func(t *testing.T) {
		t.Parallel()
		conn, ctx := intakeFixture(t)
		require.NoError(t, RecordRootMode(ctx, conn, "root1", ModeResumable, "spec-1"))
		require.NoError(t, RecordRootProfileTx(ctx, db.New(conn), "root1", "owner", intakeProfile()))
		// The Down migration body of 20261217000002, verbatim.
		_, err := conn.ExecContext(ctx, "DROP TABLE IF EXISTS batch_local_question_profiles;")
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, "SELECT count(*) FROM batch_local_question_profiles")
		require.Error(t, err, "Down drops the profile table")
		// Down touches ONLY that table: the MODE-4 table and its rows survive.
		mode, err := ReadRootMode(ctx, conn, "root1")
		require.NoError(t, err)
		require.Equal(t, ModeResumable, mode, "Down leaves batch_resume_roots and its rows intact")
	})

	t.Run("profile_cascades_with_root", func(t *testing.T) {
		t.Parallel()
		conn, ctx := intakeFixture(t)
		q := db.New(conn)
		require.NoError(t, RecordRootMode(ctx, conn, "root1", ModeResumable, "spec-1"))
		require.NoError(t, RecordRootProfileTx(ctx, q, "root1", "owner", intakeProfile()))
		// Removing the root's tree row removes the mode row AND the profile
		// row (profile FKs to batch_resume_roots, which FKs to batch_nodes).
		_, err := conn.ExecContext(ctx, "DELETE FROM batch_nodes WHERE node_id='root1'")
		require.NoError(t, err)
		var rows int
		require.NoError(t, conn.QueryRowContext(ctx,
			"SELECT count(*) FROM batch_resume_roots WHERE root_id='root1'").Scan(&rows))
		require.Zero(t, rows, "the mode row cascades away with the root")
		require.NoError(t, conn.QueryRowContext(ctx,
			"SELECT count(*) FROM batch_local_question_profiles WHERE root_id='root1'").Scan(&rows))
		require.Zero(t, rows, "the profile row cascades away with the mode row")
		mode, err := ReadRootMode(ctx, conn, "root1")
		require.NoError(t, err)
		require.Equal(t, ModePrivate, mode)
		_, found, err := ReadRootProfileTx(ctx, q, "root1")
		require.NoError(t, err)
		require.False(t, found, "the cascaded profile reads not-found")
	})

	t.Run("stamped_hash_rule", func(t *testing.T) {
		t.Parallel()
		spec := jobbatch.Spec{Batch: &jobbatch.BatchSpec{
			Mode:   jobbatch.ModeParallel,
			Notify: jobbatch.NotifyAll,
			Items:  []jobbatch.Spec{{Task: &jobbatch.TaskSpec{Kind: "shell"}}},
		}}
		// Literal expected values, derived independently of StampedSpecHash:
		// the unstamped rule is the plain sha256 of the canonical spec JSON,
		// byte-identical to the historical wire format.
		raw, err := json.Marshal(spec)
		require.NoError(t, err)
		require.Equal(t, `{"batch":{"mode":"parallel","notify":"all","items":[{"task":{"kind":"shell"}}]}}`, string(raw))
		sum := sha256.Sum256(raw)
		require.Equal(t, "38872d459b6b63c4d9fe284acc59f4638e3d7a2bdc3ec2ea23cab6500c52d843",
			hex.EncodeToString(sum[:]), "the unstamped digest is pinned against drift")
		require.Equal(t, hex.EncodeToString(sum[:]), StampedSpecHash(spec, nil),
			"the nil-stamp path must hash ONLY the plain spec (never stamp metadata)")
		// A stamp changes the hash; different stamps differ; the same stamp is
		// stable.
		stamp := intakeProfile()
		stamped := StampedSpecHash(spec, &stamp)
		require.NotEqual(t, hex.EncodeToString(sum[:]), stamped)
		other := stamp
		other.ScopeKey = "scope-2"
		require.NotEqual(t, stamped, StampedSpecHash(spec, &other))
		require.Equal(t, stamped, StampedSpecHash(spec, &stamp))
	})

	t.Run("stamped_hash_ignores_created_at", func(t *testing.T) {
		t.Parallel()
		spec := jobbatch.Spec{Batch: &jobbatch.BatchSpec{
			Mode:  jobbatch.ModeParallel,
			Items: []jobbatch.Spec{{Task: &jobbatch.TaskSpec{Kind: "shell"}}},
		}}
		stamp := intakeProfile()
		first := StampedSpecHash(spec, &stamp)
		// CreatedAt is writer-supplied: a retry stamped with a fresh commit
		// timestamp MUST hash identically and attach to the same root.
		later := stamp
		later.CreatedAt = stamp.CreatedAt + 999999
		require.Equal(t, first, StampedSpecHash(spec, &later),
			"two stamps differing only in CreatedAt hash identically")
		other := stamp
		other.PrincipalID = "principal-2"
		require.NotEqual(t, first, StampedSpecHash(spec, &other),
			"a different identity still hashes differently")
	})
}

// TestC3AResumeStampConversion pins the LOCAL-Q carrier conversion helpers:
// the event-stamp hash equals the typed-profile hash, a nil stamp is
// byte-identical to the historical rule, and the validation vocabulary is
// single-sourced in jobbatch.AdmissionStamp.Valid.
func TestC3AResumeStampConversion(t *testing.T) {
	t.Parallel()
	stamp := &jobbatch.AdmissionStamp{
		EndpointKind: jobbatch.StampEndpointInvokingProcess, PrincipalKind: jobbatch.StampPrincipalHuman,
		PrincipalID: "c3a-principal", ScopeKey: "c3a-scope",
		ProfileVersion: jobbatch.StampProfileVersionV1, CreatedAt: 1700000000,
	}
	spec := jobbatch.OneItem(jobbatch.TaskSpec{Kind: "generic", Payload: json.RawMessage(`{"p":1}`)})
	prof := RootProfileFromStamp(stamp)
	require.NotNil(t, prof)
	require.Nil(t, RootProfileFromStamp(nil), "a nil stamp converts to nil")
	require.Equal(t, StampedSpecHash(spec, prof), StampedEventSpecHash(spec, stamp))
	require.Equal(t, StampedSpecHash(spec, nil), StampedEventSpecHash(spec, nil),
		"a nil stamp keeps the historical unstamped hash rule byte-for-byte")
	require.NotEqual(t, StampedSpecHash(spec, nil), StampedEventSpecHash(spec, stamp))
	require.NoError(t, ValidateRootProfile(*prof))
	require.Error(t, ValidateRootProfile(RootProfile{ProfileVersion: "v9", EndpointKind: "invoking_process", PrincipalKind: "human", PrincipalID: "p", ScopeKey: "s", CreatedAt: 1}),
		"the vocabulary rule delegates to jobbatch.AdmissionStamp.Valid")
	otherProf := *prof
	otherProf.PrincipalID = "c3a-other"
	require.NotEqual(t, StampedSpecHash(spec, prof), StampedSpecHash(spec, &otherProf))
}

func inheritSeedResumable(t *testing.T, ctx context.Context, conn *sql.DB, withProfile bool) {
	t.Helper()
	q := db.New(conn)
	require.NoError(t, RecordRootModeTx(ctx, q, "root1", ModeResumable, "spec-1"))
	if withProfile {
		require.NoError(t, RecordRootProfileTx(ctx, q, "root1", "owner", intakeProfile()))
	}
}

// TestInheritAddRoute pins the owner-process add-route decision over the
// REAL store: private/absent reads exactly today's route=false; a matching
// resumable v1 profile inherits true; every other state is a typed refusal
// with an exact reason. Nothing is ever written.
func TestInheritAddRoute(t *testing.T) {
	t.Parallel()
	current := CurrentProfile{PrincipalKind: ProfilePrincipalHuman, PrincipalID: "human-1", ScopeKey: "scope-1"}
	currentFn := func() (CurrentProfile, *AddRouteRefusal) { return current, nil }
	t.Run("no_rows_reads_private_default", func(t *testing.T) {
		t.Parallel()
		conn, ctx := intakeFixture(t)
		route, ref := InheritAddRoute(ctx, conn, "root1", currentFn)
		require.False(t, route)
		require.Nil(t, ref)
	})
	t.Run("legacy_and_private_roots_never_resolve_identity", func(t *testing.T) {
		t.Parallel()
		conn, ctx := intakeFixture(t)
		never := func() (CurrentProfile, *AddRouteRefusal) {
			t.Error("the identity was resolved for a root with no resumable row")
			return CurrentProfile{}, &AddRouteRefusal{Reason: AddRouteIdentityUnavailable}
		}
		route, ref := InheritAddRoute(ctx, conn, "root1", never)
		require.False(t, route)
		require.Nil(t, ref, "a legacy root adds even when the OS identity is unreadable")
		require.NoError(t, RecordRootMode(ctx, conn, "root1", ModePrivate, "spec-1"))
		route, ref = InheritAddRoute(ctx, conn, "root1", never)
		require.False(t, route)
		require.Nil(t, ref)
	})
	t.Run("identity_failure_refuses_a_durable_root", func(t *testing.T) {
		t.Parallel()
		conn, ctx := intakeFixture(t)
		inheritSeedResumable(t, ctx, conn, true)
		failing := func() (CurrentProfile, *AddRouteRefusal) {
			return CurrentProfile{}, &AddRouteRefusal{Reason: AddRouteIdentityUnavailable}
		}
		route, ref := InheritAddRoute(ctx, conn, "root1", failing)
		require.False(t, route)
		require.NotNil(t, ref)
		require.Equal(t, AddRouteIdentityUnavailable, ref.Reason)
	})
	t.Run("private_mode_reads_false", func(t *testing.T) {
		t.Parallel()
		conn, ctx := intakeFixture(t)
		require.NoError(t, RecordRootMode(ctx, conn, "root1", ModePrivate, "spec-1"))
		route, ref := InheritAddRoute(ctx, conn, "root1", currentFn)
		require.False(t, route)
		require.Nil(t, ref)
	})
	t.Run("matching_profile_inherits_true", func(t *testing.T) {
		t.Parallel()
		conn, ctx := intakeFixture(t)
		inheritSeedResumable(t, ctx, conn, true)
		route, ref := InheritAddRoute(ctx, conn, "root1", currentFn)
		require.True(t, route)
		require.Nil(t, ref)
	})
	t.Run("missing_profile_refuses", func(t *testing.T) {
		t.Parallel()
		conn, ctx := intakeFixture(t)
		inheritSeedResumable(t, ctx, conn, false)
		route, ref := InheritAddRoute(ctx, conn, "root1", currentFn)
		require.False(t, route)
		require.NotNil(t, ref)
		require.Equal(t, AddRouteProfileMissing, ref.Reason)
	})
	t.Run("patched_profile_fields_refuse_unsupported", func(t *testing.T) {
		t.Parallel()
		for _, field := range []string{"profile_version", "endpoint_kind", "principal_kind"} {
			t.Run(field, func(t *testing.T) {
				t.Parallel()
				conn, ctx := intakeFixture(t)
				inheritSeedResumable(t, ctx, conn, true)
				// The columns are CHECK-pinned; bypass only for the patch.
				_, err := conn.ExecContext(ctx, `PRAGMA ignore_check_constraints=ON`)
				require.NoError(t, err)
				_, err = conn.ExecContext(ctx,
					`UPDATE batch_local_question_profiles SET `+field+`='weird' WHERE root_id='root1'`)
				require.NoError(t, err)
				_, err = conn.ExecContext(ctx, `PRAGMA ignore_check_constraints=OFF`)
				require.NoError(t, err)
				route, ref := InheritAddRoute(ctx, conn, "root1", currentFn)
				require.False(t, route)
				require.NotNil(t, ref)
				require.Equal(t, AddRouteProfileUnsupported, ref.Reason)
			})
		}
	})
	t.Run("principal_mismatch", func(t *testing.T) {
		t.Parallel()
		conn, ctx := intakeFixture(t)
		inheritSeedResumable(t, ctx, conn, true)
		_, err := conn.ExecContext(ctx,
			`UPDATE batch_local_question_profiles SET principal_id='deadbeef' WHERE root_id='root1'`)
		require.NoError(t, err)
		route, ref := InheritAddRoute(ctx, conn, "root1", currentFn)
		require.False(t, route)
		require.NotNil(t, ref)
		require.Equal(t, AddRoutePrincipalMismatch, ref.Reason)
	})
	t.Run("scope_mismatch", func(t *testing.T) {
		t.Parallel()
		conn, ctx := intakeFixture(t)
		inheritSeedResumable(t, ctx, conn, true)
		_, err := conn.ExecContext(ctx,
			`UPDATE batch_local_question_profiles SET scope_key='deadbeef' WHERE root_id='root1'`)
		require.NoError(t, err)
		route, ref := InheritAddRoute(ctx, conn, "root1", currentFn)
		require.False(t, route)
		require.NotNil(t, ref)
		require.Equal(t, AddRouteScopeMismatch, ref.Reason)
	})
	t.Run("unknown_mode_refuses_unsupported", func(t *testing.T) {
		t.Parallel()
		conn, ctx := intakeFixture(t)
		inheritSeedResumable(t, ctx, conn, true)
		_, err := conn.ExecContext(ctx, `PRAGMA ignore_check_constraints=ON`)
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, `UPDATE batch_resume_roots SET mode='weird' WHERE root_id='root1'`)
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, `PRAGMA ignore_check_constraints=OFF`)
		require.NoError(t, err)
		route, ref := InheritAddRoute(ctx, conn, "root1", currentFn)
		require.False(t, route)
		require.NotNil(t, ref)
		require.Equal(t, AddRouteProfileUnsupported, ref.Reason)
	})
	t.Run("closed_conn_refuses_store_unavailable", func(t *testing.T) {
		t.Parallel()
		conn, ctx := intakeFixture(t)
		inheritSeedResumable(t, ctx, conn, true)
		require.NoError(t, db.ReleaseConn(conn))
		route, ref := InheritAddRoute(ctx, conn, "root1", currentFn)
		require.False(t, route)
		require.NotNil(t, ref)
		require.Equal(t, AddRouteStoreUnavailable, ref.Reason)
	})
	t.Run("profile_read_error_refuses_store_unavailable", func(t *testing.T) {
		t.Parallel()
		conn, ctx := intakeFixture(t)
		inheritSeedResumable(t, ctx, conn, true)
		// The mode row reads fine; the PROFILE read itself fails, which must
		// stay a typed store_unavailable refusal and never a silent private.
		_, err := conn.ExecContext(ctx, `DROP TABLE batch_local_question_profiles`)
		require.NoError(t, err)
		route, ref := InheritAddRoute(ctx, conn, "root1", currentFn)
		require.False(t, route)
		require.NotNil(t, ref)
		require.Equal(t, AddRouteStoreUnavailable, ref.Reason)
	})
	t.Run("nil_conn_and_empty_root", func(t *testing.T) {
		t.Parallel()
		_, ref := InheritAddRoute(context.Background(), nil, "root1", currentFn)
		require.NotNil(t, ref)
		require.Equal(t, AddRouteStoreUnavailable, ref.Reason)
		_, ref = InheritAddRoute(context.Background(), nil, "", currentFn)
		require.NotNil(t, ref)
		require.Equal(t, AddRouteStoreUnavailable, ref.Reason)
	})
	t.Run("decision_writes_nothing", func(t *testing.T) {
		t.Parallel()
		conn, ctx := intakeFixture(t)
		inheritSeedResumable(t, ctx, conn, true)
		_, _ = InheritAddRoute(ctx, conn, "root1", currentFn)
		var modes, profiles int
		require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_resume_roots`).Scan(&modes))
		require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_local_question_profiles`).Scan(&profiles))
		require.Equal(t, 1, modes)
		require.Equal(t, 1, profiles)
	})
}
