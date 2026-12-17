package resume

// ResumeSchemaUpgrade: the second additive migration (20261208000002) must be
// a pure side-table install. The upgrade path under test is the REAL one: the
// PLAN-TX-era store is built by the migrater itself over a fixture
// migration set, closed, and then reopened through the production db pool
// (db.Connect), which migrates it forward to RECEIPTS. Fresh opens and
// repeated opens must leave pre-existing rows — v1 base, role contracts and
// batch_logic_* — byte-identical, with foreign keys ON and no FK violations.

import (
	"context"
	"database/sql"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/db/dbtest"
	"github.com/PHPCraftdream/rush/internal/store/db/migrater"
	"github.com/PHPCraftdream/rush/internal/store/db/storepath"
	"github.com/stretchr/testify/require"
)

// resumeFixture opens the fully migrated store and seeds the minimal true
// ancestry the resume tables reference: one owner session, one child session,
// one reserved batch root node (single identity host+runner; the root CHECK
// in the v1 schema requires non-null tool_call_id and input_hash), one
// assistant message, and one child tool-result message whose serialized
// parts carry the accepted answer bytes ("8080") for call-1, exactly the
// wrapped part shape internal/store/message writes
// ([{"type":"tool_result","data":{"tool_call_id":...,"content":...}}]).
// It returns the connection and a published-question reference seeded through
// the real Publish primitive.
func resumeFixture(t *testing.T) (*sql.DB, context.Context, QuestionRef, string) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	conn, err := db.Connect(ctx, dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(conn)) })
	q := db.New(conn)
	for _, id := range []string{"owner", "child", "answerer"} {
		_, err := q.CreateSession(ctx, db.CreateSessionParams{ID: id, Title: id})
		require.NoError(t, err)
	}
	_, err = q.ReserveBatchNode(ctx, db.ReserveBatchNodeParams{
		NodeID: "root1", RootID: "root1", OwnerSessionID: "owner",
		HostID: "host-1", RunnerID: "runner-1", Ordinal: 0, Kind: "batch",
		ToolCallID: nullStr("call-root"), InputHash: nullStr("hash-root"),
		OriginCli: 1, Mode: nullStr("parallel"), Notify: nullStr("all"),
		TaskGroup: "", State: "pending", ControlState: "none", RootSequence: 1, ProjectionSequence: 1,
		Token: 1, ChildSessionID: nullStr("child"), CreatedAt: 1, UpdatedAt: 1,
	})
	require.NoError(t, err)
	seedAssistantCallMessage(t, ctx, conn, "assistant-1", "call-1", 0)
	_, err = q.CreateMessage(ctx, db.CreateMessageParams{
		ID:        "tool-result-1",
		SessionID: "child",
		Role:      "tool",
		Parts:     `[{"type":"tool_result","data":{"tool_call_id":"call-1","name":"question","content":"8080","data":"","mime_type":"","metadata":"","is_error":false}}]`,
	})
	require.NoError(t, err)
	res, err := Publish(ctx, conn, Ask{
		RootID: "root1", NodeID: "root1", OwnerSessionID: "owner", Token: 1, AttemptOrdinal: 1,
		ChildSessionID: "child", AssistantMessageID: "assistant-1", ToolCallID: "call-1",
		CallPosition: 0, QuestionText: "Which port?", RouteRevision: 1,
		// The initial route is assigned to the SAME actor the positive Accept
		// tests use (human/answerer), so A1 exercises the assigned-principal
		// fence positively; wrong-principal tests prove no acceptance/disclosure.
		RoutePrincipalKind: "human", RoutePrincipalID: "answerer", RouteReason: "initial",
		CreatedAt: 100, ExpiresAt: 0,
	})
	require.NoError(t, err)
	require.False(t, res.Replayed)
	return conn, ctx, res.Ref, dir
}

// seedChildNode reserves an additional batch node on the same root for a
// second question fixture. Child rows must satisfy the v1 root/child CHECK:
// parent_id NOT NULL, root_sequence = 0, and a per-(root, parent, ordinal)
// unique ordinal, derived here from the row count.
func seedChildNode(t *testing.T, ctx context.Context, conn *sql.DB, nodeID, parentID string) {
	t.Helper()
	var ordinal int64
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_nodes WHERE root_id='root1' AND node_id != root_id").Scan(&ordinal))
	_, err := db.New(conn).ReserveBatchNode(ctx, db.ReserveBatchNodeParams{
		NodeID: nodeID, RootID: "root1", OwnerSessionID: "owner",
		HostID: "host-1", RunnerID: "runner-1", ParentID: nullStr(parentID), Ordinal: ordinal, Kind: "batch",
		OriginCli: 1, Mode: nullStr("parallel"), Notify: nullStr("all"),
		TaskGroup: "", State: "pending", ControlState: "none", RootSequence: 0, ProjectionSequence: 0,
		Token: 1, ChildSessionID: nullStr("child"), CreatedAt: 1, UpdatedAt: 1,
	})
	require.NoError(t, err)
}

// seedNode keeps the historical single-node helper name used by the receipt
// tests: every extra node hangs directly off the root.
func seedNode(t *testing.T, ctx context.Context, conn *sql.DB, nodeID string) {
	t.Helper()
	seedChildNode(t, ctx, conn, nodeID, "root1")
}

// seedAssistantCallMessage inserts an assistant message in the child session
// whose serialized parts carry a real tool_call part for callID at the given
// zero-based ordered position, exactly the wrapped-part shape
// internal/store/message writes for message.ToolCall
// ([{"type":"tool_call","data":{"id":...,"name":...,"input":...,
// "provider_executed":...,"finished":...}}]). Earlier positions are filled
// with distinct tool_call parts so both the part-index and call-index
// readings of CallPosition agree on where the real call lives.
func seedAssistantCallMessage(t *testing.T, ctx context.Context, conn *sql.DB, id, callID string, position int) {
	t.Helper()
	parts := make([]string, 0, position+1)
	for i := 0; i < position; i++ {
		parts = append(parts, `{"type":"tool_call","data":{"id":"filler-`+
			strconv.Itoa(i)+`-`+callID+`","name":"question","input":"{}","provider_executed":false,"finished":true}}`)
	}
	parts = append(parts, `{"type":"tool_call","data":{"id":"`+callID+
		`","name":"question","input":"{}","provider_executed":false,"finished":true}}`)
	_, err := db.New(conn).CreateMessage(ctx, db.CreateMessageParams{
		ID: id, SessionID: "child", Role: "assistant", Parts: "[" + strings.Join(parts, ",") + "]",
	})
	require.NoError(t, err)
}

// publishAsk reserves the assistant ask message in the bound child's history
// and publishes a question with explicit tool call and expiry.
func publishAsk(t *testing.T, ctx context.Context, conn *sql.DB, nodeID, callID string, expiresAt int64) QuestionRef {
	t.Helper()
	seedAssistantCallMessage(t, ctx, conn, "assistant-"+callID, callID, 0)
	res, err := Publish(ctx, conn, Ask{
		RootID: "root1", NodeID: nodeID, OwnerSessionID: "owner", Token: 1, AttemptOrdinal: 1,
		ChildSessionID: "child", AssistantMessageID: "assistant-" + callID, ToolCallID: callID,
		CallPosition: 0, QuestionText: "Which port?", RouteRevision: 1,
		RoutePrincipalKind: "human", RoutePrincipalID: "answerer", RouteReason: "initial",
		CreatedAt: 100, ExpiresAt: expiresAt,
	})
	require.NoError(t, err)
	return res.Ref
}

// seedToolResultMessage inserts a child tool-result message carrying the
// given content for the given tool call, in the exact wrapped-part shape
// internal/store/message serializes.
func seedToolResultMessage(t *testing.T, ctx context.Context, conn *sql.DB, id, callID, content string) {
	t.Helper()
	parts := `[{"type":"tool_result","data":{"tool_call_id":"` + callID +
		`","name":"question","content":"` + content + `","data":"","mime_type":"","metadata":"","is_error":false}}]`
	_, err := db.New(conn).CreateMessage(ctx, db.CreateMessageParams{
		ID: id, SessionID: "child", Role: "tool", Parts: parts,
	})
	require.NoError(t, err)
}

// secondWriterConn opens a second real SQLite connection to the same store
// file, so the CAS tests race genuinely independent writers.
func secondWriterConn(t *testing.T, dir string) *sql.DB {
	t.Helper()
	// The writer DSN models a real writer: busy_timeout queues the racing
	// writer behind the first commit instead of failing fast on SQLITE_BUSY
	// (so the loser is classified by the receipt protocol, not by lock
	// timing); _txlock=immediate and foreign_keys(ON) mirror the production
	// writer's Begin-immediate/pragma settings.
	conn, err := sql.Open("sqlite", dbtest.DSN(storepath.StoreV1Path(dir))+
		"&_pragma=busy_timeout(10000)&_txlock=immediate&_pragma=foreign_keys(ON)")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	return conn
}

func nullStr(s string) sql.NullString { return sql.NullString{String: s, Valid: s != ""} }

// dumpRows renders every row of every user table in deterministic order so a
// byte comparison detects any mutation of pre-existing data.
func dumpRows(t *testing.T, conn *sql.DB, tables []string) string {
	t.Helper()
	var b strings.Builder
	for _, table := range tables {
		dumpTable(t, conn, table, &b)
	}
	return b.String()
}

func dumpTable(t *testing.T, conn *sql.DB, table string, b *strings.Builder) {
	t.Helper()
	rows, err := conn.QueryContext(t.Context(), "SELECT * FROM "+table)
	require.NoError(t, err)
	defer rows.Close()
	cols, err := rows.Columns()
	require.NoError(t, err)
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	for rows.Next() {
		require.NoError(t, rows.Scan(ptrs...))
		b.WriteString(table)
		b.WriteByte('|')
		for _, v := range vals {
			switch tv := v.(type) {
			case []byte:
				b.Write(tv)
			default:
				fmt.Fprintf(b, "%v", tv)
			}
			b.WriteByte(',')
		}
		b.WriteByte('\n')
	}
	require.NoError(t, rows.Err())
}

// foreignKeysEnabled asserts the connection runs with foreign_keys ON, the
// production writer pragma the pool enables.
func foreignKeysEnabled(t *testing.T, conn *sql.DB) {
	t.Helper()
	var fk int
	require.NoError(t, conn.QueryRowContext(t.Context(), "PRAGMA foreign_keys").Scan(&fk))
	require.Equal(t, 1, fk, "foreign_keys must be ON")
}

// noFKViolations runs PRAGMA foreign_key_check and refuses any row.
func noFKViolations(t *testing.T, conn *sql.DB) {
	t.Helper()
	rows, err := conn.QueryContext(t.Context(), "PRAGMA foreign_key_check")
	require.NoError(t, err)
	defer rows.Close()
	require.False(t, rows.Next(), "foreign_key_check must return no violations")
	require.NoError(t, rows.Err())
}

// seedPlanTxStore builds a genuine PLAN-TX-era store at dir by applying the
// frozen fixture migration set MINUS the receipts migration through the real
// migrater on a single-connection fixture handle, seeding legacy v1 rows, a
// role contract and PLAN-TX logic rows, and returning the pre-upgrade row
// dump. The handle is closed before the caller upgrades through the pool.
func seedPlanTxStore(t *testing.T, ctx context.Context, dir string) string {
	t.Helper()
	storePath := storepath.StoreV1Path(dir)
	// Fixture set: every migration EXCEPT the receipts, PARK, ROUTE and
	// ADOPT ones, copied verbatim so the migrater applies the exact frozen
	// SQL and the production open under test really installs all of them.
	// ADOPT (#293) must stay excluded too: this fixture must remain a true
	// earlier-prefix store, with the ADOPT tables still absent until the
	// production open under test migrates forward.
	active, err := migrater.ActiveFS()
	require.NoError(t, err)
	entries, err := fs.ReadDir(active, ".")
	require.NoError(t, err)
	subset := t.TempDir()
	for _, e := range entries {
		receipts := "20261208000002_batch_resume.sql"
		park := "20261209000001_batch_park_images.sql"
		route := "20261215000001_batch_question_routes.sql"
		if !strings.HasSuffix(e.Name(), ".sql") || e.Name() == receipts || e.Name() == park || e.Name() == route || e.Name() == adoptMigration {
			continue
		}
		b, err := fs.ReadFile(active, e.Name())
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(subset, e.Name()), b, 0o644))
	}
	conn := dbtest.OpenSingle(t, storePath)
	migrations := os.DirFS(subset)
	require.NoError(t, migrater.ApplyLocked(ctx, conn, storePath, migrations, migrater.MigrateOptions{MayMigrate: true}))

	// Legacy v1 rows: a valid session (created_at is NOT NULL with no
	// default), its role contract row, its message and a valid root node
	// (root CHECK: non-null tool_call_id/input_hash, parent NULL).
	_, err = conn.ExecContext(ctx, `
		INSERT INTO sessions (id, title, message_count, prompt_tokens, completion_tokens, cost, updated_at, created_at)
			VALUES ('legacy', 'legacy', 0, 0, 0, 0, 1, 1);
		INSERT INTO session_role_contracts (session_id, contract_json) VALUES ('legacy', '{"roles":[]}');
		INSERT INTO messages (id, session_id, role, parts, created_at, updated_at) VALUES ('m1', 'legacy', 'user', '[]', 1, 1);
		INSERT INTO batch_nodes (node_id, root_id, owner_session_id, host_id, ordinal, kind, mode,
			tool_call_id, input_hash, state, created_at, updated_at)
			VALUES ('oldroot', 'oldroot', 'legacy', 'host-old', 0, 'batch', 'parallel',
			'call', 'hash', 'completed', 1, 1);
	`)
	require.NoError(t, err)
	// PLAN-TX rows.
	_, err = conn.ExecContext(ctx, `
		INSERT INTO batch_logic_definitions (node_id, root_id, owner_session_id, item_name, needs_json, definition_version)
			VALUES ('oldroot', 'oldroot', 'legacy', 'leaf', '[]', 1);
		INSERT INTO batch_logic_decisions (node_id, root_id, owner_session_id, outcome_state, reason, decision_sequence)
			VALUES ('oldroot', 'oldroot', 'legacy', 'skipped', 'no_need', 2);
		INSERT INTO batch_logic_add_delta (root_id, owner_session_id, sequence, node_id, ordinal)
			VALUES ('oldroot', 'legacy', 3, 'oldroot', 0);
	`)
	require.NoError(t, err)
	before := dumpRows(t, conn, []string{
		"sessions", "messages", "batch_nodes", "session_role_contracts",
		"batch_logic_definitions", "batch_logic_decisions", "batch_logic_add_delta",
	})
	require.NoError(t, conn.Close())
	return before
}

func TestRouteMigrationUpgradeAndRepeatOpen(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	conn, err := db.Connect(ctx, dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.ReleaseConn(conn)) }()
	var version int64
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT max(version_id) FROM goose_db_version WHERE is_applied=1`).Scan(&version))
	// ADOPT-A (#293) extends the enumeration: the newest applied migration
	// is the additive adoption side-table install.
	require.EqualValues(t, 20261217000002, version)
	for _, table := range []string{"batch_questions", "batch_answers", "batch_question_routes", "batch_effect_decisions"} {
		var count int64
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT count(*) FROM "+table).Scan(&count))
		require.Zero(t, count, table)
	}
	foreignKeysEnabled(t, conn)
	noFKViolations(t, conn)
	before := dumpRows(t, conn, []string{"batch_resume_events"})
	require.NoError(t, db.ReleaseConn(conn))
	reopened, err := db.Connect(ctx, dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.ReleaseConn(reopened)) }()
	after := dumpRows(t, reopened, []string{"batch_resume_events"})
	require.Equal(t, before, after)
	foreignKeysEnabled(t, reopened)
	noFKViolations(t, reopened)
}

func TestResumeSchemaUpgradeFreshAndRepeatedOpens(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	conn, err := db.Connect(ctx, dir)
	require.NoError(t, err)
	for _, table := range []string{"batch_resume_attempts", "batch_questions", "batch_question_routes", "batch_answers", "batch_resume_events", "batch_resume_roots", "batch_local_question_profiles"} {
		_, err := conn.ExecContext(ctx, "SELECT count(*) FROM "+table)
		require.NoError(t, err, table)
	}
	foreignKeysEnabled(t, conn)
	noFKViolations(t, conn)
	require.NoError(t, db.ReleaseConn(conn))

	// Repeated open: idempotent through the pool, tables and data survive.
	again, err := db.Connect(ctx, dir)
	require.NoError(t, err)
	var roots int
	require.NoError(t, again.QueryRowContext(ctx, "SELECT count(*) FROM batch_resume_attempts").Scan(&roots))
	require.Zero(t, roots)
	foreignKeysEnabled(t, again)
	noFKViolations(t, again)
	require.NoError(t, db.ReleaseConn(again))
}

func TestResumeSchemaUpgradePreservesOldAndPlanTxRows(t *testing.T) {
	// Old store: migrated by the migrater itself through the PLAN-TX lane,
	// seeded with a legacy session + role row + message + root and PLAN-TX
	// logic rows, then CLOSED and reopened through the production pool, which
	// migrates it forward to RECEIPTS. Every pre-existing row must survive
	// byte-identically, with foreign keys ON.
	ctx := context.Background()
	dir := t.TempDir()
	before := seedPlanTxStore(t, ctx, dir)

	pooled, err := db.Connect(ctx, dir)
	require.NoError(t, err, "the pool open must migrate the PLAN-TX store forward to RECEIPTS")
	defer func() { require.NoError(t, db.ReleaseConn(pooled)) }()
	after := dumpRows(t, pooled, []string{
		"sessions", "messages", "batch_nodes", "session_role_contracts",
		"batch_logic_definitions", "batch_logic_decisions", "batch_logic_add_delta",
	})
	require.Equal(t, before, after, "old, role and PLAN-TX rows must be byte-identical across the receipts upgrade")

	// The additive tables exist and are empty; no FK violations anywhere.
	for _, table := range []string{"batch_resume_attempts", "batch_questions", "batch_question_routes", "batch_answers", "batch_resume_events", "batch_resume_roots", "batch_local_question_profiles"} {
		var rows int
		require.NoError(t, pooled.QueryRowContext(ctx, "SELECT count(*) FROM "+table).Scan(&rows))
		require.Zero(t, rows, table)
	}
	foreignKeysEnabled(t, pooled)
	noFKViolations(t, pooled)

	// FK enforcement on: a question without its attempt row is refused.
	_, err = pooled.ExecContext(ctx, `INSERT INTO batch_questions (root_id, node_id, owner_session_id, logical_token,
		question_seq, child_session_id, parent_key, assistant_message_id, tool_call_id, call_position, question_text,
		route_revision, phase, created_at)
		VALUES ('x', 'oldroot', 'legacy', 1, 1, 'c', 'oldroot', 'm', 'call', 0, 'q', 1, 'waiting_for_answer', 1)`)
	require.Error(t, err, "composite FK to batch_resume_attempts must hold")
}

func TestResumeSchemaUpgradeRepeatedOpenOnUpgradedStore(t *testing.T) {
	// A repeated open of an already-upgraded store is a plain no-op through
	// the pool (not a raw CREATE TABLE re-run): the migrater sees the recorded
	// receipts version, keeps every table and every row, and the reopened
	// handle serves the additive schema with foreign keys ON.
	ctx := context.Background()
	dir := t.TempDir()
	first, err := db.Connect(ctx, dir)
	require.NoError(t, err)
	_, err = first.ExecContext(ctx, `INSERT INTO batch_resume_events
		(root_id, owner_session_id, revision, kind, question_ref, dedupe_key, created_at)
		VALUES ('r1', 'o', 1, 'question_published', 'r1:n1:1:1', 'question_published:r1:n1:1:1', 1)`)
	require.Error(t, err, "events root FK to batch_nodes must hold even on a fresh store")
	require.NoError(t, db.ReleaseConn(first))

	again, err := db.Connect(ctx, dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.ReleaseConn(again)) }()
	for _, table := range []string{"batch_resume_attempts", "batch_questions", "batch_question_routes", "batch_answers", "batch_resume_events", "batch_resume_roots", "batch_local_question_profiles"} {
		var rows int
		require.NoError(t, again.QueryRowContext(ctx, "SELECT count(*) FROM "+table).Scan(&rows))
		require.Zero(t, rows, table)
	}
	foreignKeysEnabled(t, again)
	noFKViolations(t, again)
}

func TestResumeRetentionRootsDebtGuard(t *testing.T) {
	// The real BatchRetentionRoots query must protect BOTH unresolved W/A
	// asks (phase='waiting_for_answer') and accepted-but-unconsumed answers
	// (phase='answered'): a root carrying either is active debt and is kept
	// out of retention even when every other predicate says it is old.
	conn, ctx, ref, _ := resumeFixture(t)
	_, err := conn.ExecContext(ctx,
		"UPDATE batch_nodes SET state='completed' WHERE node_id='root1'")
	require.NoError(t, err)
	q := db.New(conn)

	eligible := func() bool {
		roots, err := q.BatchRetentionRoots(ctx, db.BatchRetentionRootsParams{Cutoff: 1000, OnlyRootID: ""})
		require.NoError(t, err)
		for _, r := range roots {
			if r.NodeID == ref.RootID {
				return true
			}
		}
		return false
	}
	// The fixture root already carries an unresolved ask
	// (phase='waiting_for_answer'): retention must skip it.
	require.False(t, eligible(), "an unresolved ask is active debt and must block retention")

	// Accepted but unconsumed answer (phase='answered'): still blocked.
	_, err = Accept(ctx, conn, acceptInput(ref, "8080", "answerer"))
	require.NoError(t, err)
	require.False(t, eligible(), "an unconsumed answer is active debt and must block retention")

	// After the consume receipt the debt is cleared and the root is eligible.
	_, err = Consume(ctx, conn, ref, "tool-result-1", 5)
	require.NoError(t, err)
	require.True(t, eligible(), "a consumed question is no longer debt")
}

func TestResumeRetentionAndPurgeTreatAbortedUnconsumedAnswerAsDebt(t *testing.T) {
	// An unconsumed answer stays active debt even when its question's phase
	// moves past 'answered' to 'aborted': BOTH PurgeRoot and the real
	// BatchRetentionRoots query must refuse/defer the root, and a valid
	// consume receipt must restore eligibility.
	conn, ctx, ref, _ := resumeFixture(t)
	_, err := conn.ExecContext(ctx,
		"UPDATE batch_nodes SET state='completed' WHERE node_id='root1'")
	require.NoError(t, err)
	q := db.New(conn)
	eligible := func() bool {
		roots, err := q.BatchRetentionRoots(ctx, db.BatchRetentionRootsParams{Cutoff: 1000, OnlyRootID: ""})
		require.NoError(t, err)
		for _, r := range roots {
			if r.NodeID == ref.RootID {
				return true
			}
		}
		return false
	}
	// The fixture root carries an unresolved ask: deferred.
	require.False(t, eligible(), "an unresolved ask is active debt")
	// Accept the answer, then move the question phase to 'aborted'.
	_, err = Accept(ctx, conn, acceptInput(ref, "8080", "answerer"))
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx,
		"UPDATE batch_questions SET phase='aborted', disposition_reason='aborted' "+
			"WHERE root_id=? AND node_id=? AND logical_token=? AND question_seq=?",
		ref.RootID, ref.NodeID, ref.Token, ref.Sequence)
	require.NoError(t, err)

	// PurgeRoot refuses: the unconsumed answer is phase-independent debt.
	err = PurgeRoot(ctx, conn, ref.RootID)
	require.ErrorIs(t, err, ErrActiveDebt)
	var attempts int
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_resume_attempts WHERE root_id=?", ref.RootID).Scan(&attempts))
	require.Equal(t, 1, attempts, "the refused purge deletes nothing")
	// BatchRetentionRoots defers the root for the same reason.
	require.False(t, eligible(), "an aborted question's unconsumed answer is still active debt")

	// A valid consume receipt clears the debt; both gates then allow it.
	_, err = Consume(ctx, conn, ref, "tool-result-1", 5)
	require.NoError(t, err)
	require.True(t, eligible(), "a consumed answer is no longer debt")
	require.NoError(t, PurgeRoot(ctx, conn, ref.RootID), "the debt-free terminal root purges cleanly")
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_resume_attempts WHERE root_id=?", ref.RootID).Scan(&attempts))
	require.Zero(t, attempts, "the purge removed the resume rows")
}

// TestParkSchemaUpgradeFreshAndUpgradedEmpty: the PARK migration
// (20261209000001) is a pure additive empty-table install. A fresh store
// gets the empty batch_park_images table; a PLAN-TX-era store upgraded
// through the real migrater keeps every pre-existing row byte-identical and
// gains exactly the same empty table, with foreign keys ON (an unknown node
// is refused; nothing is backfilled).
func TestParkSchemaUpgradeFreshAndUpgradedEmpty(t *testing.T) {
	ctx := context.Background()
	parkEmpty := func(t *testing.T, conn *sql.DB) {
		t.Helper()
		var rows int
		require.NoError(t, conn.QueryRowContext(ctx,
			"SELECT count(*) FROM sqlite_master WHERE type='table' AND name='batch_park_images'").Scan(&rows))
		require.Equal(t, 1, rows, "batch_park_images must exist")
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT count(*) FROM batch_park_images").Scan(&rows))
		require.Zero(t, rows, "no backfill: the park ledger starts empty")
		// Cursor decision: the step-cursor column is NOT in the unreleased
		// migration (adoption adds its own cursor via a future additive one).
		info, err := conn.QueryContext(ctx, "PRAGMA table_info(batch_park_images)")
		require.NoError(t, err)
		defer func() { _ = info.Close() }()
		var cols []string
		for info.Next() {
			var cid, notnull, pk int
			var col, typ string
			var def any
			require.NoError(t, info.Scan(&cid, &col, &typ, &notnull, &def, &pk))
			cols = append(cols, col)
		}
		require.NoError(t, info.Err())
		require.NotContains(t, cols, "cursor", "batch_park_images must not carry a cursor column")
	}
	fresh, err := db.Connect(ctx, t.TempDir())
	require.NoError(t, err)
	parkEmpty(t, fresh)
	foreignKeysEnabled(t, fresh)
	noFKViolations(t, fresh)
	require.NoError(t, db.ReleaseConn(fresh))

	dir := t.TempDir()
	before := seedPlanTxStore(t, ctx, dir)
	pooled, err := db.Connect(ctx, dir)
	require.NoError(t, err, "the pool open must migrate the PLAN-TX store forward including PARK")
	defer func() { require.NoError(t, db.ReleaseConn(pooled)) }()
	after := dumpRows(t, pooled, []string{
		"sessions", "messages", "batch_nodes", "session_role_contracts",
		"batch_logic_definitions", "batch_logic_decisions", "batch_logic_add_delta",
	})
	require.Equal(t, before, after, "old, role and PLAN-TX rows must be byte-identical across the PARK upgrade")
	parkEmpty(t, pooled)
	foreignKeysEnabled(t, pooled)
	noFKViolations(t, pooled)
	_, err = pooled.ExecContext(ctx, `INSERT INTO batch_park_images
		(root_id, node_id, owner_session_id, logical_token, question_seq, kind, phase,
		 question_token, charged, quiesced, projection_sequence, created_at)
		VALUES ('nope', 'nope', 'legacy', 1, 1, 'park_published', 'waiting_for_answer', 1, 1, 0, 1, 1)`)
	require.Error(t, err, "park rows FK to batch_nodes(node_id) must hold on an upgraded store")
}

// seedReceiptsStore builds a RECEIPTS-era store at dir through the REAL
// migrater in two stages — the frozen fixture set BEFORE the receipts lane,
// then the receipts migration itself — and seeds representative rows in EVERY
// receipts table (batch_resume_attempts, questions, route, answers,
// resume_events). The pre-PARK dump of every user table is returned and the
// handle is closed before the caller upgrades through the pool.
func seedReceiptsStore(t *testing.T, ctx context.Context, dir string) string {
	t.Helper()
	storePath := storepath.StoreV1Path(dir)
	subset := t.TempDir()
	active, err := migrater.ActiveFS()
	require.NoError(t, err)
	entries, err := fs.ReadDir(active, ".")
	require.NoError(t, err)
	const park, receipts, route = "20261209000001_batch_park_images.sql", "20261208000002_batch_resume.sql", "20261215000001_batch_question_routes.sql"
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".sql") || e.Name() == park || e.Name() == route {
			continue
		}
		b, err := fs.ReadFile(active, e.Name())
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(subset, e.Name()), b, 0o644))
	}
	// Stage 1: base fixture BEFORE receipts; stage 2: receipts re-added so the
	// real migrater applies the receipts lane on the migrated base.
	receiptsFile := filepath.Join(subset, receipts)
	b, err := os.ReadFile(receiptsFile)
	require.NoError(t, err)
	require.NoError(t, os.Remove(receiptsFile))
	conn := dbtest.OpenSingle(t, storePath)
	require.NoError(t, migrater.ApplyLocked(ctx, conn, storePath, os.DirFS(subset), migrater.MigrateOptions{MayMigrate: true}))
	require.NoError(t, conn.Close())
	require.NoError(t, os.WriteFile(receiptsFile, b, 0o644))
	conn = dbtest.OpenSingle(t, storePath)
	require.NoError(t, migrater.ApplyLocked(ctx, conn, storePath, os.DirFS(subset), migrater.MigrateOptions{MayMigrate: true}))
	// One owner session, a root and a child node, then one representative row
	// per receipts table (all FKs satisfied against the seeded ancestry).
	_, err = conn.ExecContext(ctx, `
		INSERT INTO sessions (id, title, message_count, prompt_tokens, completion_tokens, cost, updated_at, created_at)
			VALUES ('legacy', 'legacy', 0, 0, 0, 0, 1, 1);
		INSERT INTO batch_nodes (node_id, root_id, owner_session_id, host_id, ordinal, kind, mode,
			tool_call_id, input_hash, state, created_at, updated_at)
			VALUES ('r1', 'r1', 'legacy', 'host-old', 0, 'batch', 'parallel', 'call', 'hash', 'completed', 1, 1);
		INSERT INTO batch_nodes (node_id, root_id, owner_session_id, host_id, parent_id, ordinal, kind, mode,
			state, root_sequence, created_at, updated_at)
			VALUES ('r1.1', 'r1', 'legacy', 'host-old', 'r1', 0, 'batch', 'parallel', 'completed', 0, 1, 1);
		INSERT INTO batch_resume_attempts (root_id, node_id, owner_session_id, logical_token, attempt_ordinal, bound_child_session_id, last_question_seq, created_at)
			VALUES ('r1', 'r1.1', 'legacy', 1, 1, 'child', 1, 1);
		INSERT INTO batch_questions (root_id, node_id, owner_session_id, logical_token, question_seq, child_session_id,
			parent_key, assistant_message_id, tool_call_id, call_position, question_text, route_revision, phase, created_at)
			VALUES ('r1', 'r1.1', 'legacy', 1, 1, 'child', 'r1', 'am', 'call1', 0, 'Which port?', 1, 'answered', 1);
		INSERT INTO batch_question_routes (root_id, node_id, logical_token, question_seq, route_revision, principal_kind, principal_id, route_reason)
			VALUES ('r1', 'r1.1', 1, 1, 1, 'human', 'answerer', 'initial');
		INSERT INTO batch_answers (root_id, node_id, logical_token, question_seq, answer_text, text_sha256, actor_session_id, actor_kind, accepted_revision, accepted_at)
			VALUES ('r1', 'r1.1', 1, 1, '8080', '`+strings.Repeat("a", 64)+`', 'legacy', 'human', 1, 1);
		INSERT INTO batch_resume_events (root_id, owner_session_id, revision, kind, question_ref, dedupe_key, created_at)
			VALUES ('r1', 'legacy', 1, 'question_published', 'r1:r1.1:1:1', 'question_published:r1:r1.1:1:1', 1);
	`)
	require.NoError(t, err)
	// ROUTE adds derived fields to receipt tables, so only unchanged legacy
	// tables are compared byte-for-byte across this upgrade.
	tables := []string{
		"sessions", "messages", "batch_nodes", "session_role_contracts",
		"batch_logic_definitions", "batch_logic_decisions", "batch_logic_add_delta",
		"batch_resume_attempts", "batch_resume_events", "batch_resume_roots",
		"batch_local_question_profiles",
	}
	before := dumpRows(t, conn, tables)
	require.NoError(t, conn.Close())
	return before
}

// TestParkSchemaUpgradeReceiptsRowsPreserved: the upgraded-flow acceptance —
// the base fixture is migrated BEFORE receipts, the receipts migration is
// applied by the real migrater with receipt rows seeded, and the PARK
// migration then lands through the real production open (db.Connect): every
// preexisting row stays byte-identical, batch_park_images is created EMPTY,
// and foreign keys hold.
func TestParkSchemaUpgradeReceiptsRowsPreserved(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	before := seedReceiptsStore(t, ctx, dir)
	tables := []string{
		"sessions", "messages", "batch_nodes", "session_role_contracts",
		"batch_logic_definitions", "batch_logic_decisions", "batch_logic_add_delta",
		"batch_resume_attempts", "batch_resume_events", "batch_resume_roots",
		"batch_local_question_profiles",
	}
	pooled, err := db.Connect(ctx, dir)
	require.NoError(t, err, "the pool open must migrate the RECEIPTS store forward to PARK")
	defer func() { require.NoError(t, db.ReleaseConn(pooled)) }()
	require.Equal(t, before, dumpRows(t, pooled, tables),
		"receipt rows must be byte-identical across the PARK upgrade")
	var rows int
	require.NoError(t, pooled.QueryRowContext(ctx,
		"SELECT count(*) FROM sqlite_master WHERE type='table' AND name='batch_park_images'").Scan(&rows))
	require.Equal(t, 1, rows, "batch_park_images must exist")
	require.NoError(t, pooled.QueryRowContext(ctx, "SELECT count(*) FROM batch_park_images").Scan(&rows))
	require.Zero(t, rows, "no backfill: the park ledger starts empty on the upgraded store")
	foreignKeysEnabled(t, pooled)
	noFKViolations(t, pooled)
	_, err = pooled.ExecContext(ctx, `INSERT INTO batch_park_images
		(root_id, node_id, owner_session_id, logical_token, question_seq, kind, phase,
		 question_token, charged, quiesced, projection_sequence, created_at)
		VALUES ('nope', 'nope', 'legacy', 1, 1, 'park_published', 'waiting_for_answer', 1, 1, 0, 1, 1)`)
	require.Error(t, err, "park rows FK to batch_nodes(node_id) must hold on the upgraded store")
}

// adoptMigration enumerates the ADOPT-A migration (#293) in this file's
// migration set: seedAdoptStore builds the pre-ADOPT store by excluding it.
const adoptMigration = "20261215000002_batch_adopt.sql"

// seedPreAdoptStore builds a genuine ROUTE-era store (everything EXCEPT the
// ADOPT migration) through the real migrater and seeds a session plus a
// two-node ancestry. The handle is closed before the caller upgrades
// through the production pool.
func seedPreAdoptStore(t *testing.T, ctx context.Context, dir string) (string, map[string]string) {
	t.Helper()
	storePath := storepath.StoreV1Path(dir)
	subset := t.TempDir()
	active, err := migrater.ActiveFS()
	require.NoError(t, err)
	entries, err := fs.ReadDir(active, ".")
	require.NoError(t, err)
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".sql") || e.Name() == adoptMigration {
			continue
		}
		b, err := fs.ReadFile(active, e.Name())
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(subset, e.Name()), b, 0o644))
	}
	conn := dbtest.OpenSingle(t, storePath)
	require.NoError(t, migrater.ApplyLocked(ctx, conn, storePath, os.DirFS(subset), migrater.MigrateOptions{MayMigrate: true}))
	_, err = conn.ExecContext(ctx, `
		INSERT INTO sessions (id, title, message_count, prompt_tokens, completion_tokens, cost, updated_at, created_at)
			VALUES ('legacy', 'legacy', 0, 0, 0, 0, 1, 1);
		INSERT INTO batch_nodes (node_id, root_id, owner_session_id, host_id, ordinal, kind, mode,
			tool_call_id, input_hash, state, created_at, updated_at)
			VALUES ('r1', 'r1', 'legacy', 'host-old', 0, 'batch', 'parallel', 'call', 'hash', 'completed', 1, 1);
		INSERT INTO batch_nodes (node_id, root_id, owner_session_id, host_id, parent_id, ordinal, kind, mode,
			state, root_sequence, created_at, updated_at)
			VALUES ('r1.1', 'r1', 'legacy', 'host-old', 'r1', 0, 'batch', 'parallel', 'completed', 0, 1, 1);
	`)
	require.NoError(t, err)
	before := dumpRows(t, conn, []string{"sessions", "messages", "batch_nodes"})
	preSchema := adoptMasterObjects(t, conn)
	require.NoError(t, conn.Close())
	return before, preSchema
}

// adoptMasterObjects snapshots every schema object (excluding goose
// bookkeeping) as "type:name" -> SQL, for Down comparison.
func adoptMasterObjects(t *testing.T, conn *sql.DB) map[string]string {
	t.Helper()
	rows, err := conn.QueryContext(t.Context(), `SELECT type, name, sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' AND name != 'goose_db_version'`)
	require.NoError(t, err)
	defer rows.Close()
	objects := make(map[string]string)
	for rows.Next() {
		var typ, name string
		var ddl sql.NullString
		require.NoError(t, rows.Scan(&typ, &name, &ddl))
		objects[typ+":"+name] = ddl.String
	}
	require.NoError(t, rows.Err())
	return objects
}

// TestAdoptSchemaUpgradePreservesAndFks: the pre-ADOPT store is migrated
// forward by the real production open; every preexisting row stays
// byte-identical, both ADOPT tables start EMPTY (no backfill), foreign keys
// hold, a close/reopen is a no-op, and the Down section restores the exact
// pre-ADOPT schema (old objects unchanged, new objects gone).
func TestAdoptSchemaUpgradePreservesAndFks(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	before, preSchema := seedPreAdoptStore(t, ctx, dir)

	pooled, err := db.Connect(ctx, dir)
	require.NoError(t, err, "the pool open must migrate the ROUTE store forward to ADOPT")
	var version int64
	require.NoError(t, pooled.QueryRowContext(ctx, `SELECT max(version_id) FROM goose_db_version WHERE is_applied=1`).Scan(&version))
	require.EqualValues(t, 20261217000002, version, "the newest applied migration is the additive LOCAL-Q profile install")
	require.Equal(t, before, dumpRows(t, pooled, []string{"sessions", "messages", "batch_nodes"}),
		"preexisting rows must be byte-identical across the ADOPT upgrade")
	foreignKeysEnabled(t, pooled)
	noFKViolations(t, pooled)
	for _, table := range []string{"batch_adoptions", "batch_adopt_park_cursors"} {
		var count int64
		require.NoError(t, pooled.QueryRowContext(ctx, "SELECT count(*) FROM "+table).Scan(&count))
		require.Zero(t, count, table+" must start empty on the upgraded store")
	}
	// A real insert works; a fabricated root is refused by FK.
	_, err = pooled.ExecContext(ctx, `INSERT INTO batch_adoptions
		(root_id, epoch, claim_host_id, state, dispatch_host_id, dispatch_epoch, created_at, updated_at)
		VALUES ('r1', 2, 'host-a', 'claimed', 'host-a', 2, 1, 1)`)
	require.NoError(t, err, "an adoption for a real root must insert")
	_, err = pooled.ExecContext(ctx, `INSERT INTO batch_adoptions
		(root_id, epoch, claim_host_id, state, dispatch_host_id, dispatch_epoch, created_at, updated_at)
		VALUES ('ghost', 1, 'host-a', 'claimed', '', 0, 1, 1)`)
	require.Error(t, err, "an adoption for a root with no batch_nodes row must be refused by FK")
	_, err = pooled.ExecContext(ctx, `INSERT INTO batch_adoptions
		(root_id, epoch, claim_host_id, state, dispatch_host_id, dispatch_epoch, created_at, updated_at)
		VALUES ('r1.1', 1, 'host-a', 'claimed', '', 0, 1, 1)`)
	require.Error(t, err, "a CHILD node must be refused as an adoption root (composite root-only FK)")
	_, err = pooled.ExecContext(ctx, `INSERT INTO batch_adopt_park_cursors
		(root_id, node_id, logical_token, dispatch_id, cursor, steps, epoch, created_at, updated_at)
		VALUES ('r1', 'r1.1', 1, 'disp-x', 3, 5, 1, 1, 1)`)
	require.NoError(t, err, "a same-root park cursor row must insert on the upgraded store")
	_, err = pooled.ExecContext(ctx, `INSERT INTO batch_adopt_park_cursors
		(root_id, node_id, logical_token, dispatch_id, cursor, steps, epoch, created_at, updated_at)
		VALUES ('nope', 'nope', 1, 'disp-x', 1, 1, 1, 1, 1)`)
	require.Error(t, err, "park cursor composite FK to batch_nodes(root_id, node_id) must hold on the upgraded store")
	// Distinct second insert: the node is missing entirely (not a
	// cross-tree pair), so this asserts the NODE-side FK on its own error.
	_, err = pooled.ExecContext(ctx, `INSERT INTO batch_adopt_park_cursors
		(root_id, node_id, logical_token, dispatch_id, cursor, steps, epoch, created_at, updated_at)
		VALUES ('r1', 'ghost-node', 2, 'disp-y', 1, 1, 1, 1, 1)`)
	require.Error(t, err, "park cursor node FK must refuse a missing node on the upgraded store")

	beforeDown := adoptMasterObjects(t, pooled)
	require.NoError(t, db.ReleaseConn(pooled))

	// Close/reopen is a no-op: the same schema and the seeded row survive.
	reopened, err := db.Connect(ctx, dir)
	require.NoError(t, err)
	require.Equal(t, beforeDown, adoptMasterObjects(t, reopened), "reopen must not change the schema")
	var epoch int64
	require.NoError(t, reopened.QueryRowContext(ctx, `SELECT epoch FROM batch_adoptions WHERE root_id='r1'`).Scan(&epoch))
	require.EqualValues(t, 2, epoch)

	// Down: run the migration's own Down section, then require the exact
	// pre-ADOPT schema back with every old object unchanged.
	for _, stmt := range adoptDownSQL(t) {
		_, err := reopened.ExecContext(t.Context(), stmt)
		require.NoError(t, err, "down statement %q", stmt)
	}
	afterDown := adoptMasterObjects(t, reopened)
	// FULL-map oracle against the PRE-upgrade snapshot (captured in
	// seedPreAdoptStore before ADOPT ever applied): Down must restore the
	// exact pre-ADOPT schema — every preexisting object unchanged AND no
	// ADOPT object left behind, including any preexisting object the
	// migration might have altered before Down. No filtering.
	require.Equal(t, preSchema, afterDown,
		"Down must restore the exact pre-ADOPT schema object-for-object")
	require.NoError(t, db.ReleaseConn(reopened))
}

// adoptDownSQL extracts the statements after the "-- +goose Down" marker of
// the ADOPT migration from the active embedded set.
func adoptDownSQL(t *testing.T) []string {
	t.Helper()
	active, err := migrater.ActiveFS()
	require.NoError(t, err)
	b, err := fs.ReadFile(active, adoptMigration)
	require.NoError(t, err)
	text := string(b)
	marker := strings.Index(text, "-- +goose Down")
	require.GreaterOrEqual(t, marker, 0, "ADOPT migration must carry a Down section")
	var stmts []string
	for _, s := range strings.Split(text[marker+len("-- +goose Down"):], ";") {
		s = strings.TrimSpace(s)
		if s != "" {
			stmts = append(stmts, s)
		}
	}
	require.NotEmpty(t, stmts)
	return stmts
}

// TestAdoptSchemaFreshEmpty: a brand-new store through the production pool
// creates both ADOPT tables EMPTY — the dormant lane is never backfilled.
func TestAdoptSchemaFreshEmpty(t *testing.T) {
	ctx := context.Background()
	conn, err := db.Connect(ctx, t.TempDir())
	require.NoError(t, err)
	defer func() { require.NoError(t, db.ReleaseConn(conn)) }()
	var version int64
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT max(version_id) FROM goose_db_version WHERE is_applied=1`).Scan(&version))
	require.EqualValues(t, 20261217000002, version, "fresh stores must be at the newest (LOCAL-Q) version")
	for _, table := range []string{"batch_adoptions", "batch_adopt_park_cursors"} {
		var count int64
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT count(*) FROM "+table).Scan(&count))
		require.Zero(t, count, table)
	}
}
