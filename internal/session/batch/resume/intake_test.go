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
	"database/sql"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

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
		// Fixture set: every active migration EXCEPT the MODE-4 one, so the
		// store migrates only through 20261215000002 (ADOPT head).
		active, err := migrater.ActiveFS()
		require.NoError(t, err)
		entries, err := fs.ReadDir(active, ".")
		require.NoError(t, err)
		const mode4 = "20261217000001_batch_resume_roots.sql"
		subset := t.TempDir()
		for _, e := range entries {
			if !strings.HasSuffix(e.Name(), ".sql") || e.Name() == mode4 {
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
		require.NoError(t, err, "the pool open must migrate the store forward to the MODE-4 head")
		defer func() { require.NoError(t, db.ReleaseConn(pooled)) }()
		require.NoError(t, pooled.QueryRowContext(ctx,
			`SELECT max(version_id) FROM goose_db_version WHERE is_applied=1`).Scan(&version))
		require.EqualValues(t, 20261217000001, version)
		after := intakeTableSchemas(t, pooled)
		_, ok := after["batch_resume_roots"]
		require.True(t, ok, "batch_resume_roots must exist after the upgrade")
		// The mode CHECK is part of the stored schema contract: the raw
		// 'bogus'-mode refusal in "record" must come from THIS DDL, and the
		// vocabulary must match the typed lane exactly.
		require.Contains(t, after["batch_resume_roots"],
			"CHECK (mode IN ('private', 'resumable'))",
			"batch_resume_roots DDL must pin the mode CHECK")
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
