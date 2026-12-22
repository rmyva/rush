package db

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/require"
)

// openBatchLogicTxTest opens a migrated store and seeds the owner session
// and a minimal valid root row, then hands the CALLER's transaction to the
// test body. The helper owns no transaction of its own: the logic helper
// under test must run on exactly this tx.
func openBatchLogicTxTest(t *testing.T) (ctx context.Context, conn *sql.DB, owner, root string) {
	t.Helper()
	ctx = context.Background()
	var err error
	conn, err = Connect(ctx, t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, ReleaseConn(conn)) })
	require.NoError(t, seedBatchLogicSession(ctx, conn, "owner"))
	root = "logic-root"
	require.NoError(t, seedBatchLogicRoot(ctx, conn, "owner", root))
	return ctx, conn, "owner", root
}

func seedBatchLogicSession(ctx context.Context, conn *sql.DB, id string) error {
	_, err := conn.ExecContext(ctx, `INSERT INTO sessions (id, title, updated_at, created_at) VALUES (?, ?, 1, 1)`, id, id)
	return err
}

func seedBatchLogicRoot(ctx context.Context, conn *sql.DB, owner, root string) error {
	_, err := conn.ExecContext(ctx, `INSERT INTO batch_nodes
		(node_id, root_id, owner_session_id, host_id, ordinal, kind, mode, tool_call_id, input_hash, state, created_at, updated_at)
		VALUES (?, ?, ?, 'host', 0, 'batch', 'parallel', 'call', 'hash', 'running', 1, 1)`, root, root, owner)
	return err
}

func seedBatchLogicLeaf(ctx context.Context, conn *sql.DB, owner, root, node string, ordinal int64) error {
	_, err := conn.ExecContext(ctx, `INSERT INTO batch_nodes
		(node_id, root_id, owner_session_id, host_id, parent_id, ordinal, kind, task_kind, state, created_at, updated_at)
		VALUES (?, ?, ?, 'host', ?, ?, 'task', 'test', 'pending', 1, 1)`, node, root, owner, root, ordinal)
	return err
}

func ifSrc(s string) *string { return &s }

// Round trip: definitions, decisions and the Add delta written on one
// caller transaction read back complete and ordered from one consistent
// read; empty inputs write nothing at all.
func TestBatchLogicApplyAndReadRoundTrip(t *testing.T) {
	ctx, conn, owner, root := openBatchLogicTxTest(t)
	require.NoError(t, seedBatchLogicLeaf(ctx, conn, owner, root, root+".1", 1))
	require.NoError(t, seedBatchLogicLeaf(ctx, conn, owner, root, root+".2", 2))
	tx, err := conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	q := New(tx)
	src := "needs.a.result == 'completed'"
	require.NoError(t, q.ApplyBatchLogicTx(ctx, owner, root, 7, []BatchLogicDefinitionRow{
		{NodeID: root + ".2", Name: "b", NeedsJSON: `["a"]`, IfSource: ifSrc(src), DefinitionVersion: 1},
		{NodeID: root + ".1", Name: "a", NeedsJSON: "[]", DefinitionVersion: 1},
	}, []BatchLogicDecisionRow{
		{NodeID: root + ".1", OutcomeState: "skipped", Reason: "needs_not_successful", DecisionSequence: 7},
	}, []BatchLogicAddDeltaRow{
		{NodeID: root + ".2", Ordinal: 2},
		{NodeID: root + ".1", Ordinal: 1},
	}))
	require.NoError(t, tx.Commit())

	image, err := New(conn).ReadBatchLogicImage(ctx, owner, root)
	require.NoError(t, err)
	require.Len(t, image.Definitions, 2)
	require.Equal(t, root+".1", image.Definitions[0].NodeID)
	require.Nil(t, image.Definitions[0].IfSource)
	needs, err := image.Definitions[0].NeedsList()
	require.NoError(t, err)
	require.Nil(t, needs)
	require.Equal(t, src, *image.Definitions[1].IfSource)
	needs, err = image.Definitions[1].NeedsList()
	require.NoError(t, err)
	require.Equal(t, []string{"a"}, needs)
	require.Len(t, image.Decisions, 1)
	require.Equal(t, "skipped", image.Decisions[0].OutcomeState)
	require.Equal(t, int64(7), image.Decisions[0].DecisionSequence)
	require.Len(t, image.Delta, 2)
	require.Equal(t, root+".1", image.Delta[0].NodeID)
	require.Equal(t, int64(7), image.Delta[0].Sequence)

	// A second, untouched root has an empty image; so does a fresh read
	// after nothing was written for it.
	other, err := New(conn).ReadBatchLogicImage(ctx, owner, "other-root")
	require.NoError(t, err)
	require.Empty(t, other.Definitions)
	require.Empty(t, other.Decisions)
	require.Empty(t, other.Delta)
}

// Atomicity on the caller's transaction: a failing decision insert (unknown
// node, FK violation) rolls the whole caller transaction back — no
// definition row, delta entry or decision escapes the failed commit.
func TestBatchLogicApplyFailureRollsBackWithCallerTx(t *testing.T) {
	ctx, conn, owner, root := openBatchLogicTxTest(t)
	require.NoError(t, seedBatchLogicLeaf(ctx, conn, owner, root, root+".1", 1))
	tx, err := conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	q := New(tx)
	err = q.ApplyBatchLogicTx(ctx, owner, root, 3, []BatchLogicDefinitionRow{
		{NodeID: root + ".1", Name: "a", NeedsJSON: "[]", DefinitionVersion: 1},
	}, []BatchLogicDecisionRow{
		{NodeID: root + ".missing", OutcomeState: "skipped", Reason: "condition_false", DecisionSequence: 3},
	}, []BatchLogicAddDeltaRow{
		{NodeID: root + ".1", Ordinal: 1},
	})
	require.Error(t, err)
	require.NoError(t, tx.Rollback())
	image, err := New(conn).ReadBatchLogicImage(ctx, owner, root)
	require.NoError(t, err)
	require.Empty(t, image.Definitions)
	require.Empty(t, image.Decisions)
	require.Empty(t, image.Delta)
}

// Legacy no-logic writes: ApplyBatchLogicTx with all-empty inputs performs
// no INSERT and leaves every logic table empty (G1/G3 legacy byte/row
// behavior is untouched).
func TestBatchLogicApplyEmptyWritesNothing(t *testing.T) {
	ctx, conn, owner, root := openBatchLogicTxTest(t)
	tx, err := conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	require.NoError(t, New(tx).ApplyBatchLogicTx(ctx, owner, root, 1, nil, nil, nil))
	require.NoError(t, tx.Commit())
	for _, table := range []string{"batch_logic_definitions", "batch_logic_decisions", "batch_logic_add_delta"} {
		var count int
		require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM `+table).Scan(&count), table)
		require.Zero(t, count, table)
	}
}

// A matrix row is stored under its own version with the family inside
// needs_json and reads back split. Fails if the family is not written, not
// split on read, or left out of the replay comparison. A reader without the
// family versions refuses 5 and 6, as the exporting family versions are
// refused here.
func TestBatchLogicFamilyRowRoundTrip(t *testing.T) {
	ctx, conn, owner, root := openBatchLogicTxTest(t)
	require.NoError(t, seedBatchLogicLeaf(ctx, conn, owner, root, root+".1", 1))
	family := `{"row":1,"rows":1,"values":{"n":1}}`
	row := BatchLogicDefinitionRow{NodeID: root + ".1", Name: "s", NeedsJSON: `["a"]`, DefinitionVersion: BatchLogicDefinitionVersion(true, false)}.InFamily(family)
	require.EqualValues(t, 6, row.DefinitionVersion)
	tx, err := conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	require.NoError(t, New(tx).ApplyBatchLogicTx(ctx, owner, root, 1, []BatchLogicDefinitionRow{row}, nil, nil))
	require.NoError(t, tx.Commit())
	var stored string
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT needs_json FROM batch_logic_definitions`).Scan(&stored))
	require.Equal(t, `{"needs":["a"],"family":`+family+`}`, stored)

	image, err := New(conn).ReadBatchLogicImage(ctx, owner, root)
	require.NoError(t, err)
	require.Equal(t, []BatchLogicDefinitionRow{row}, image.Definitions)
	require.True(t, BatchLogicDefinitionsMatch(image, []BatchLogicDefinitionRow{row}))
	other := row
	other.Family = `{"row":1,"rows":1,"values":{"n":2}}`
	require.False(t, BatchLogicDefinitionsMatch(image, []BatchLogicDefinitionRow{other}))

	for version, want := range map[int64]bool{5: true, 6: true, 7: false, 8: false, 9: true, 10: true, 11: false, 13: false, 15: false, 17: true, 21: true, 25: true, 29: false, 33: false} {
		_, _, known := BatchLogicDefinitionFlags(version)
		require.Equal(t, want, known, "version %d", version)
	}
}

// Declarations of frozen values are stored under versions older readers refuse
// and read back split; a changed declaration is not the same definition. Fails
// if the values are not written, not split on read, or left out of the replay
// comparison.
func TestBatchLogicValuesRowRoundTrip(t *testing.T) {
	ctx, conn, owner, root := openBatchLogicTxTest(t)
	require.NoError(t, seedBatchLogicLeaf(ctx, conn, owner, root, root+".1", 1))
	outputs := `{"kind":{"source":"resource_type","type":"string"}}`
	rows := []BatchLogicDefinitionRow{
		BatchLogicDefinitionRow{NodeID: root, NeedsJSON: "[]", DefinitionVersion: 1}.WithValues("", `{"empty":"","zero":0}`),
		BatchLogicDefinitionRow{NodeID: root + ".1", Name: "s", NeedsJSON: "[]", DefinitionVersion: 1}.WithValues(outputs, ""),
	}
	require.EqualValues(t, 9, rows[1].DefinitionVersion)
	tx, err := conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	require.NoError(t, New(tx).ApplyBatchLogicTx(ctx, owner, root, 1, rows, nil, nil))
	require.NoError(t, tx.Commit())

	image, err := New(conn).ReadBatchLogicImage(ctx, owner, root)
	require.NoError(t, err)
	require.ElementsMatch(t, rows, image.Definitions)
	require.True(t, BatchLogicDefinitionsMatch(image, rows))
	changed := append([]BatchLogicDefinitionRow(nil), rows...)
	changed[0].Inputs = `{"empty":"","zero":1}`
	require.False(t, BatchLogicDefinitionsMatch(image, changed))
}

// A declared environment is stored under versions above 16, which older readers
// refuse, stacked on the matrix and values steps, and reads back split; a
// changed environment is not the same definition. Fails if the env is not
// written, not split on read, or left out of the replay comparison.
func TestBatchLogicEnvRowRoundTrip(t *testing.T) {
	ctx, conn, owner, root := openBatchLogicTxTest(t)
	require.NoError(t, seedBatchLogicLeaf(ctx, conn, owner, root, root+".1", 1))
	rows := []BatchLogicDefinitionRow{
		BatchLogicDefinitionRow{NodeID: root, NeedsJSON: "[]", DefinitionVersion: 1}.WithValues("", `{"a":1}`).WithEnv(`{"target":"prod"}`),
		BatchLogicDefinitionRow{NodeID: root + ".1", Name: "s", NeedsJSON: "[]", DefinitionVersion: 1}.
			InFamily(`{"row":1,"rows":1,"values":{"n":1}}`).WithEnv(`{"target":""}`),
	}
	require.EqualValues(t, 25, rows[0].DefinitionVersion)
	require.EqualValues(t, 21, rows[1].DefinitionVersion)
	tx, err := conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	require.NoError(t, New(tx).ApplyBatchLogicTx(ctx, owner, root, 1, rows, nil, nil))
	require.NoError(t, tx.Commit())

	image, err := New(conn).ReadBatchLogicImage(ctx, owner, root)
	require.NoError(t, err)
	require.ElementsMatch(t, rows, image.Definitions)
	require.True(t, BatchLogicDefinitionsMatch(image, rows))
	changed := append([]BatchLogicDefinitionRow(nil), rows...)
	changed[1].Env = `{"target":"x"}`
	require.False(t, BatchLogicDefinitionsMatch(image, changed))
}
