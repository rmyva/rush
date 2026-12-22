package portable

// adopt_test.go -- PORT-C3 dormant import builder (black box through the
// exported API): BuildAdoptedRoot over a real SQLite store and
// jobbatch.Runner.ImportAdopted, including the end-to-end handoff round
// trip (A imports, A.Handoff commits at the imported revision with the C1
// CommitHandoff, ClaimHandedOffRoot as a new host, B imports the rebuilt
// image).

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch/park"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/db/storepath"
	"github.com/stretchr/testify/require"
)

// adoptFixtureOpts tunes one portability precondition of the fixture.
type adoptFixtureOpts struct {
	stamp       bool   // root profile stamp present
	chargedLeaf bool   // the live leaf's latest park image is charged
	transition  string // extra node in this state ("starting", "cancelling")
	pendingCtl  bool   // pending control request of the root
	dropLedger  bool   // drop batch_park_images (unreadable part)

	noLedgerRow    bool // the live leaf has no park ledger row at all
	unquiescedLeaf bool // the live leaf's latest image is uncharged but NOT quiesced
	noCursor       bool // the live leaf has no park cursor row
}

// adoptFixture seeds a stamped parked root r1 (owner session "owner") that
// is portable: a running parallel batch root, one completed task leaf and
// one parked answered task leaf (r1.2) with question, attempt, park ledger
// and park cursor rows.
func adoptFixture(t *testing.T, opts adoptFixtureOpts) (*sql.DB, context.Context) {
	t.Helper()
	return adoptFixtureAt(t, t.TempDir(), opts)
}

// adoptFixtureAt is adoptFixture over a caller-known data directory, so a
// test can open a second (wrapped) handle on the same store file.
func adoptFixtureAt(t *testing.T, dir string, opts adoptFixtureOpts) (*sql.DB, context.Context) {
	t.Helper()
	ctx := context.Background()
	conn, err := db.Connect(ctx, dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(conn)) })
	q := db.New(conn)
	_, err = q.CreateSession(ctx, db.CreateSessionParams{ID: "owner", Title: "owner"})
	require.NoError(t, err)
	_, err = q.CreateSession(ctx, db.CreateSessionParams{ID: "child", Title: "child"})
	require.NoError(t, err)

	seedNode(t, q, db.ReserveBatchNodeParams{
		NodeID: "r1", RootID: "r1", OwnerSessionID: "owner", HostID: "host-1",
		RunnerID: "runner-1", Ordinal: 0, Kind: "batch", Mode: nullStr("parallel"),
		Notify: nullStr("all"), MaxParallel: 2, TimeoutNs: 5000, ToolCallID: nullStr("call-root"),
		InputHash: nullStr("hash-r1"), OriginCli: 1, State: "running", Token: 1,
		ChildSessionID: nullStr("child"), RootSequence: 7, ProjectionSequence: 7,
		CreatedAt: 1, UpdatedAt: 1,
	})
	seedNode(t, q, db.ReserveBatchNodeParams{
		NodeID: "r1.1", RootID: "r1", OwnerSessionID: "owner", HostID: "host-1",
		RunnerID: "runner-1", ParentID: nullStr("r1"), Ordinal: 1, Kind: "task",
		State: "completed", OutcomeState: "completed", OutcomeCode: "ok",
		OutcomeSummary: "done", Attempts: 1, ProjectionSequence: 5, Token: 2,
		TaskKind: nullStr("agent"), TaskPayload: nullStr(`{"k":1}`), CreatedAt: 1, UpdatedAt: 1,
	})
	seedNode(t, q, db.ReserveBatchNodeParams{
		NodeID: "r1.2", RootID: "r1", OwnerSessionID: "owner", HostID: "host-1",
		RunnerID: "runner-1", ParentID: nullStr("r1"), Ordinal: 2, Kind: "task",
		State: "running", Token: 3, ChildSessionID: nullStr("child"),
		ProjectionSequence: 6, TaskKind: nullStr("agent"), Attempts: 1,
		CreatedAt: 1, UpdatedAt: 1,
	})
	if opts.transition != "" {
		seedNode(t, q, db.ReserveBatchNodeParams{
			NodeID: "r1.3", RootID: "r1", OwnerSessionID: "owner", HostID: "host-1",
			RunnerID: "runner-1", ParentID: nullStr("r1"), Ordinal: 3, Kind: "task",
			State: opts.transition, TaskKind: nullStr("agent"), CreatedAt: 1, UpdatedAt: 1,
		})
	}

	// The resume attempt row precedes the question (FK) and the park ledger
	// insert (classify reads batch_questions).
	require.NoError(t, q.UpsertBatchResumeAttempt(ctx, db.UpsertBatchResumeAttemptParams{
		RootID: "r1", NodeID: "r1.2", OwnerSessionID: "owner", LogicalToken: 3,
		AttemptOrdinal: 1, BoundChildSessionID: "child", LastQuestionSeq: 1, CreatedAt: 11,
	}))
	_, err = conn.ExecContext(ctx, `INSERT INTO batch_questions
(root_id, node_id, owner_session_id, logical_token, question_seq, child_session_id,
 parent_key, assistant_message_id, tool_call_id, call_position, question_text, options_json,
 route_revision, phase, created_at)
VALUES ('r1', 'r1.2', 'owner', 3, 1, 'child', 'pk-1', 'alpha', 'call-a', 1, 'go?', '[]', 1,
 'answered', 11)`)
	require.NoError(t, err)
	// Park ledger: one answered, uncharged, quiesced image for r1.2.
	if !opts.noLedgerRow {
		require.NoError(t, q.InsertBatchParkImagesTx(ctx, "owner", "r1", 20,
			[]db.BatchParkImageRow{{
				NodeID: "r1.2", Token: 3, Seq: 1, Kind: "answer_accepted", ProjectionSequence: 30,
				State: db.BatchParkImageState{
					Phase: "answered", QuestionToken: 3,
					Charged: opts.chargedLeaf, Quiesced: !opts.chargedLeaf && !opts.unquiescedLeaf,
				},
			}}))
	}
	if !opts.noCursor {
		_, err = conn.ExecContext(ctx, `INSERT INTO batch_adopt_park_cursors
(root_id, node_id, logical_token, dispatch_id, cursor, steps, epoch, created_at, updated_at)
VALUES ('r1', 'r1.2', 3, 'dispatch-1', 2, 3, 4, 5, 5)`)
		require.NoError(t, err)
	}
	// The adoption row carries the claim identity BuildAdoptedRoot exports
	// (claim host + adoption epoch) and the validator requires.
	_, err = conn.ExecContext(ctx, `INSERT INTO batch_adoptions
(root_id, epoch, claim_host_id, state, dispatch_host_id, dispatch_epoch, created_at, updated_at)
VALUES ('r1', 4, 'host-1', 'imported', 'host-1', 4, 5, 5)`)
	require.NoError(t, err)
	if opts.pendingCtl {
		_, err = q.CreateBatchControlRequest(ctx, db.CreateBatchControlRequestParams{
			RequestID: "ctl-1", OwnerSessionID: "owner", HostID: "host-1", RootID: "r1",
			NodeID: "r1.2", CreatedAt: 12,
		})
		require.NoError(t, err)
	}
	if opts.stamp {
		require.NoError(t, resume.RecordRootMode(ctx, conn, "r1", resume.ModeResumable, "hash-r1"))
		require.NoError(t, resume.RecordRootProfileTx(ctx, q, "r1", "owner", resume.RootProfile{
			ProfileVersion: resume.ProfileVersionV1, EndpointKind: resume.ProfileEndpointInvokingProcess,
			PrincipalKind: resume.ProfilePrincipalHuman, PrincipalID: "human-1",
			ScopeKey: "scope-1", CreatedAt: 42,
		}))
	}
	if opts.dropLedger {
		_, err = conn.ExecContext(ctx, `DROP TABLE batch_park_images`)
		require.NoError(t, err)
	}
	return conn, ctx
}

// adoptDumpStore renders every row of every table deterministically, so a
// byte-identical store comparison is a string comparison.
func adoptDumpStore(t *testing.T, conn *sql.DB) string {
	t.Helper()
	ctx := context.Background()
	var out strings.Builder
	tables, err := conn.QueryContext(ctx,
		`SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name`)
	require.NoError(t, err)
	defer tables.Close()
	var names []string
	for tables.Next() {
		var n string
		require.NoError(t, tables.Scan(&n))
		names = append(names, n)
	}
	require.NoError(t, tables.Err())
	for _, n := range names {
		rows, err := conn.QueryContext(ctx, `SELECT * FROM "`+n+`"`)
		require.NoError(t, err)
		rendered := func() []string {
			defer rows.Close()
			cols, err := rows.Columns()
			require.NoError(t, err)
			vals := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			var out []string
			for rows.Next() {
				require.NoError(t, rows.Scan(ptrs...))
				out = append(out, fmt.Sprint(vals))
			}
			require.NoError(t, rows.Err())
			return out
		}()
		sortStrings(rendered)
		out.WriteString("table " + n + "\n")
		for _, r := range rendered {
			out.WriteString(r + "\n")
		}
	}
	return out.String()
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

func TestBuildAdoptedRootAndImport(t *testing.T) {
	t.Parallel()
	conn, ctx := adoptFixture(t, adoptFixtureOpts{stamp: true})
	img, err := BuildAdoptedRoot(ctx, conn, "owner", "r1")
	require.NoError(t, err)
	require.Equal(t, jobbatch.ID("r1"), img.RootID)
	require.EqualValues(t, 7, img.RootSequence, "the imported revision is the stored root_sequence")
	require.EqualValues(t, 3, img.TokenFloor)
	require.EqualValues(t, 30, img.ProjectionFloor, "the park watermark is the projection floor")
	require.EqualValues(t, 1, img.ParkSeqFloor)
	require.EqualValues(t, 4, img.Epoch, "the park cursor epoch is the epoch floor")
	require.Equal(t, "dispatch-1", img.DispatchID)
	require.Len(t, img.Nodes, 3)
	byID := map[jobbatch.ID]*jobbatch.AdoptedNode{}
	for i := range img.Nodes {
		byID[img.Nodes[i].ID] = &img.Nodes[i]
	}
	root := byID["r1"]
	require.Equal(t, jobbatch.ID(""), root.Parent)
	require.NotNil(t, root.Spec.Batch)
	require.Equal(t, jobbatch.ModeParallel, root.Spec.Batch.Mode)
	done := byID["r1.1"]
	require.Equal(t, jobbatch.StateCompleted, done.State)
	require.Equal(t, "ok", done.Outcome.Code)
	require.Equal(t, `{"k":1}`, string(done.Spec.Task.Payload))
	parked := byID["r1.2"]
	require.Equal(t, jobbatch.StateRunning, parked.State)
	require.NotNil(t, parked.Park)
	require.Equal(t, park.PhaseAnswered, parked.Park.Image.Phase)
	require.False(t, parked.Park.Image.Charged)
	require.True(t, parked.Park.Image.Quiesced)
	require.EqualValues(t, 2, parked.Park.Cursor)
	require.EqualValues(t, 3, parked.Park.Steps)
	require.EqualValues(t, 4, parked.Park.Epoch)
	require.Equal(t, "dispatch-1", parked.Park.DispatchID)
	require.EqualValues(t, 30, parked.Park.ProjectionSeq)

	// Import into an empty Runner over the production store.
	e := &handoffExec{starts: make(chan handoffStart, 4)}
	hookCalls := 0
	hook := func(_ context.Context, tr jobbatch.Transition) error {
		touched := tr.Event.Root == "r1"
		for _, v := range tr.Changed {
			if v.Root == "r1" {
				touched = true
			}
		}
		if !touched {
			return nil
		}
		hookCalls++
		_, err := db.New(conn).PdbBatchRawExec(ctx, `UPDATE batch_nodes
			SET root_sequence = ?1 WHERE node_id = 'r1' AND root_id = 'r1'`, tr.Sequence)
		return err
	}
	rA, err := jobbatch.NewRunner(ctx, jobbatch.RunnerConfig{
		Limits:   jobbatch.Limits{MaxConcurrent: 4, MaxDepth: 8, MaxNodes: 32},
		Executor: e, ControlTimeout: time.Second, RecordRetention: 32,
		CommitHook: hook, CommitTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	before := adoptDumpStore(t, conn)
	bA, err := rA.ImportAdopted(ctx, img)
	require.NoError(t, err)
	require.NotNil(t, bA)
	require.Equal(t, jobbatch.ID("r1"), bA.ID())
	require.Zero(t, hookCalls, "the import calls no commit hook")
	require.Zero(t, len(e.starts), "the import dispatches nothing")
	require.Equal(t, before, adoptDumpStore(t, conn), "the import writes nothing to the store")
	// Views and park state equal the image.
	for _, id := range []jobbatch.ID{"r1", "r1.1", "r1.2"} {
		v, err := rA.View(ctx, id)
		require.NoError(t, err, id)
		require.Equal(t, byID[id].State, v.State, id)
		require.Equal(t, byID[id].Ordinal, v.Ordinal, id)
		require.Equal(t, byID[id].Token, v.Token, id)
	}
	s, err := rA.Snapshot(ctx, "r1")
	require.NoError(t, err)
	require.EqualValues(t, 30, s.Sequence, "the snapshot exposes the imported park watermark")
	require.Len(t, s.ParkQuestions, 1)
	require.Equal(t, jobbatch.ID("r1.2"), s.ParkQuestions[0].Node)
	require.Equal(t, park.PhaseAnswered, s.ParkQuestions[0].Phase)
	viewsA := map[jobbatch.ID]jobbatch.NodeView{
		"r1":   mustView(t, rA, ctx, "r1"),
		"r1.1": mustView(t, rA, ctx, "r1.1"), "r1.2": mustView(t, rA, ctx, "r1.2"),
	}

	// The handoff commits at the imported revision through the C1 row.
	var gotRev uint64
	handoffNow := int64(1000)
	err = rA.Handoff(ctx, "r1", func(rev uint64) error {
		// CommitHandoff refuses when ANY adoption row exists (claim CAS);
		// the seeded claim of the current host is replaced by the handoff's
		// own adoption insert (C1 is the authority on adoption rows).
		if _, derr := conn.ExecContext(ctx, `DELETE FROM batch_adoptions WHERE root_id = 'r1'`); derr != nil {
			return derr
		}
		gotRev = rev
		_, herr := resume.CommitHandoff(ctx, conn, resume.Handoff{
			RootID: "r1", Owner: "owner", Host: "host-1", Runner: "runner-1",
			ObservedRevision: int64(rev), Now: handoffNow,
		})
		return herr
	})
	require.NoError(t, err)
	require.EqualValues(t, 7, gotRev, "the handoff commits at the imported revision")
	handoffNow++

	// A new host claims the handed-off row, then the image is rebuilt.
	_, err = resume.ClaimHandedOffRoot(ctx, conn, resume.AdoptClaim{
		RootID: "r1", ClaimantHostID: "host-2", NewRunnerID: "runner-2",
		OldHostID: "host-1", Verdict: resume.VerdictDead, ExpectedEpoch: 1, Now: handoffNow,
	})
	require.NoError(t, err)
	img2, err := BuildAdoptedRoot(ctx, conn, "owner", "r1")
	require.NoError(t, err)
	require.EqualValues(t, 8, img2.RootSequence, "the rebuilt image carries the committed revision")

	// Runner B imports the rebuilt image and shows the same state.
	eB := &handoffExec{starts: make(chan handoffStart, 4)}
	rB, err := jobbatch.NewRunner(ctx, jobbatch.RunnerConfig{
		Limits:   jobbatch.Limits{MaxConcurrent: 4, MaxDepth: 8, MaxNodes: 32},
		Executor: eB, ControlTimeout: time.Second, RecordRetention: 32,
	})
	require.NoError(t, err)
	bB, err := rB.ImportAdopted(ctx, img2)
	require.NoError(t, err)
	require.NotNil(t, bB)
	require.Equal(t, jobbatch.ID("r1"), bB.ID())
	require.Zero(t, len(eB.starts), "B's import dispatches nothing")
	for id, want := range viewsA {
		got := mustView(t, rB, ctx, id)
		require.Equal(t, want.State, got.State, id)
		require.Equal(t, want.Token, got.Token, id)
		require.Equal(t, want.Ordinal, got.Ordinal, id)
	}
	sB, err := rB.Snapshot(ctx, "r1")
	require.NoError(t, err)
	require.Equal(t, s.Sequence, sB.Sequence, "B seeds the same floors as A")
	require.Len(t, sB.ParkQuestions, 1)
	require.Equal(t, s.ParkQuestions[0].Phase, sB.ParkQuestions[0].Phase)
	// Handle identity: different objects for different runners; B's is the
	// handle ImportAdopted returned and the one B serves.
	require.NotSame(t, bA, bB)
	// The Runner has no handle lookup API: the served identity is proven by
	// the second import refusal naming the same imported root (the pointer
	// identity of the served handle is proven white-box in the jobbatch
	// package, TestImportAdoptedReturnsTheServedBatch).
	_, err = rB.ImportAdopted(ctx, &jobbatch.AdoptedRoot{RootID: "r1"})
	require.ErrorIs(t, err, jobbatch.ErrAdoptPresent, "the served handle is the imported root")
	require.NoError(t, rA.Close(ctx))
	require.NoError(t, rB.Close(ctx))
}

// The stored tolerance of a never-started leaf survives the rebuild: the
// receiving Runner settles that leaf's ordinary failure as completed.
func TestAdoptedLeafKeepsContinueOnError(t *testing.T) {
	t.Parallel()
	conn, ctx := adoptFixture(t, adoptFixtureOpts{stamp: true, transition: "pending"})
	_, err := conn.ExecContext(ctx, `INSERT INTO batch_logic_definitions
(node_id, root_id, owner_session_id, item_name, needs_json, if_source, definition_version)
VALUES ('r1.3', 'r1', 'owner', '', '[]', NULL, ?)`, db.BatchLogicContinueOnErrorVersion)
	require.NoError(t, err)
	img, err := BuildAdoptedRoot(ctx, conn, "owner", "r1")
	require.NoError(t, err)
	e := &handoffExec{starts: make(chan handoffStart, 4)}
	r, err := jobbatch.NewRunner(ctx, jobbatch.RunnerConfig{
		Limits:   jobbatch.Limits{MaxConcurrent: 4, MaxDepth: 8, MaxNodes: 32},
		Executor: e, ControlTimeout: time.Second, RecordRetention: 32,
	})
	require.NoError(t, err)
	_, err = r.ImportAdopted(ctx, img)
	require.NoError(t, err)
	require.NoError(t, r.CapacityAvailable(ctx, ""))
	st := <-e.starts
	require.Equal(t, jobbatch.ID("r1.3"), st.launch.ID)
	st.report(jobbatch.Result{State: jobbatch.StateFailed, Code: "exit_1"})
	require.Eventually(t, func() bool {
		v, err := r.View(ctx, "r1.3")
		return err == nil && v.State.Terminal()
	}, 10*time.Second, 10*time.Millisecond)
	v := mustView(t, r, ctx, "r1.3")
	require.Equal(t, jobbatch.StateCompleted, v.State)
	require.Equal(t, jobbatch.StateFailed, v.Outcome.State)
	require.NoError(t, r.Close(ctx))
}

func mustView(t *testing.T, r *jobbatch.Runner, ctx context.Context, id jobbatch.ID) jobbatch.NodeView {
	t.Helper()
	v, err := r.View(ctx, id)
	require.NoError(t, err)
	return v
}

// TestBuildAdoptedRootOneSnapshot proves the image reads and the adoption
// row read share ONE read transaction. A write committed by another
// connection after the image reads start but before the adoption query runs
// must not be visible in the returned image. The write is injected
// deterministically by the wrapped driver at the adoption SELECT, so no
// sleeps or scheduler races are involved.
func TestBuildAdoptedRootOneSnapshot(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	writer, ctx := adoptFixtureAt(t, dir, adoptFixtureOpts{stamp: true})
	sqlDriver := ""
	for _, name := range sql.Drivers() {
		if name == "sqlite" || name == "sqlite3" {
			sqlDriver = name
			break
		}
	}
	require.NotEmpty(t, sqlDriver, "the SQLite driver is registered")
	var writeErr error
	wrote := false
	connector := &adoptSnapshotConnector{
		driverName: sqlDriver,
		dsn:        "file:" + storepath.ActivePath(dir),
		beforeAdoptionRead: func() {
			wrote = true
			_, writeErr = writer.ExecContext(ctx, `UPDATE batch_adoptions
SET epoch = 99, dispatch_epoch = 77 WHERE root_id = 'r1'`)
		},
	}
	reader := sql.OpenDB(connector)
	defer func() { _ = reader.Close() }()
	img, err := BuildAdoptedRoot(ctx, reader, "owner", "r1")
	require.NoError(t, err)
	require.True(t, wrote, "the concurrent write ran before the adoption read")
	require.NoError(t, writeErr)
	require.EqualValues(t, 4, img.Epoch, "the adoption epoch came from the image snapshot")
	require.EqualValues(t, 4, img.DispatchFloor, "the dispatch floor came from the image snapshot")
	var epoch int64
	require.NoError(t, writer.QueryRowContext(ctx, `SELECT epoch FROM batch_adoptions WHERE root_id = 'r1'`).Scan(&epoch))
	require.EqualValues(t, 99, epoch, "the concurrent write committed")
}

// adoptSnapshotConnector proxies database/sql through an inner *sql.DB on
// the real SQLite driver, so the test can run a write at the adoption read.
type adoptSnapshotConnector struct {
	driverName         string
	dsn                string
	beforeAdoptionRead func()
}

func (c *adoptSnapshotConnector) Driver() driver.Driver { return c }

func (c *adoptSnapshotConnector) Open(string) (driver.Conn, error) {
	return c.Connect(context.Background())
}

func (c *adoptSnapshotConnector) Connect(context.Context) (driver.Conn, error) {
	inner, err := sql.Open(c.driverName, c.dsn)
	if err != nil {
		return nil, err
	}
	return &adoptSnapshotConn{inner: inner, beforeAdoptionRead: c.beforeAdoptionRead}, nil
}

type adoptSnapshotConn struct {
	inner              *sql.DB
	tx                 *sql.Tx
	beforeAdoptionRead func()
	fired              bool
}

func (c *adoptSnapshotConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("adoptSnapshotConn: Prepare is not supported")
}

func (c *adoptSnapshotConn) Close() error {
	if c.tx != nil {
		_ = c.tx.Rollback()
		c.tx = nil
	}
	return c.inner.Close()
}

func (c *adoptSnapshotConn) Begin() (driver.Tx, error) {
	tx, err := c.inner.BeginTx(context.Background(), nil)
	if err != nil {
		return nil, err
	}
	c.tx = tx
	return &adoptSnapshotTx{conn: c, tx: tx}, nil
}

func (c *adoptSnapshotConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	tx, err := c.inner.BeginTx(ctx, &sql.TxOptions{ReadOnly: opts.ReadOnly, Isolation: sql.IsolationLevel(opts.Isolation)})
	if err != nil {
		return nil, err
	}
	c.tx = tx
	return &adoptSnapshotTx{conn: c, tx: tx}, nil
}

func (c *adoptSnapshotConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	values := adoptSnapshotArgs(args)
	if c.tx != nil {
		return c.tx.ExecContext(ctx, query, values...)
	}
	return c.inner.ExecContext(ctx, query, values...)
}

func (c *adoptSnapshotConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if !c.fired && c.beforeAdoptionRead != nil && strings.Contains(query, "batch_adoptions") {
		c.fired = true
		c.beforeAdoptionRead()
	}
	values := adoptSnapshotArgs(args)
	var rows *sql.Rows
	var err error
	if c.tx != nil {
		rows, err = c.tx.QueryContext(ctx, query, values...)
	} else {
		rows, err = c.inner.QueryContext(ctx, query, values...)
	}
	if err != nil {
		return nil, err
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	return &adoptSnapshotRows{rows: rows}, nil
}

// adoptSnapshotRows adapts *sql.Rows to driver.Rows.
type adoptSnapshotRows struct {
	rows *sql.Rows
}

func (r *adoptSnapshotRows) Columns() []string {
	cols, _ := r.rows.Columns()
	return cols
}

func (r *adoptSnapshotRows) Close() error { return r.rows.Close() }

func (r *adoptSnapshotRows) Next(dest []driver.Value) error {
	if !r.rows.Next() {
		if err := r.rows.Err(); err != nil {
			return err
		}
		return io.EOF
	}
	vals := make([]any, len(dest))
	ptrs := make([]any, len(dest))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if err := r.rows.Scan(ptrs...); err != nil {
		return err
	}
	for i := range dest {
		dest[i] = vals[i]
	}
	return nil
}

type adoptSnapshotTx struct {
	conn *adoptSnapshotConn
	tx   *sql.Tx
}

func (t *adoptSnapshotTx) Commit() error {
	if t.conn.tx == t.tx {
		t.conn.tx = nil
	}
	return t.tx.Commit()
}

func (t *adoptSnapshotTx) Rollback() error {
	if t.conn.tx == t.tx {
		t.conn.tx = nil
	}
	return t.tx.Rollback()
}

func adoptSnapshotArgs(args []driver.NamedValue) []any {
	values := make([]any, len(args))
	for i := range args {
		values[i] = args[i].Value
	}
	return values
}

func TestBuildAdoptedRootRefusals(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	t.Run("absent", func(t *testing.T) {
		t.Parallel()
		conn, _ := adoptFixture(t, adoptFixtureOpts{stamp: true})
		_, err := BuildAdoptedRoot(ctx, conn, "owner", "nope")
		require.ErrorIs(t, err, ErrImageAbsent)
	})
	t.Run("no_stamp", func(t *testing.T) {
		t.Parallel()
		conn, _ := adoptFixture(t, adoptFixtureOpts{})
		_, err := BuildAdoptedRoot(ctx, conn, "owner", "r1")
		var np *NotPortableError
		require.ErrorAs(t, err, &np)
		require.ErrorIs(t, err, ErrNotPortable)
		require.Equal(t, NotPortableNoStamp, np.Reason)
	})
	t.Run("live_leaf_charged", func(t *testing.T) {
		t.Parallel()
		conn, _ := adoptFixture(t, adoptFixtureOpts{stamp: true, chargedLeaf: true})
		_, err := BuildAdoptedRoot(ctx, conn, "owner", "r1")
		var np *NotPortableError
		require.ErrorAs(t, err, &np)
		require.Equal(t, NotPortableLiveLeaf, np.Reason)
		require.Equal(t, "r1.2", np.Node)
	})
	for name, opts := range map[string]adoptFixtureOpts{
		"live_leaf_no_ledger_row": {stamp: true, noLedgerRow: true},
		"live_leaf_not_quiesced":  {stamp: true, unquiescedLeaf: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			conn, _ := adoptFixture(t, opts)
			_, err := BuildAdoptedRoot(ctx, conn, "owner", "r1")
			var np *NotPortableError
			require.ErrorAs(t, err, &np)
			require.Equal(t, NotPortableLiveLeaf, np.Reason)
			require.Equal(t, "r1.2", np.Node)
		})
	}
	t.Run("live_leaf_no_cursor", func(t *testing.T) {
		t.Parallel()
		conn, _ := adoptFixture(t, adoptFixtureOpts{stamp: true, noCursor: true})
		_, err := BuildAdoptedRoot(ctx, conn, "owner", "r1")
		require.ErrorIs(t, err, ErrImageUnreadable)
	})
	for _, st := range []string{"starting", "cancelling"} {
		t.Run("transitioning_"+st, func(t *testing.T) {
			t.Parallel()
			conn, _ := adoptFixture(t, adoptFixtureOpts{stamp: true, transition: st})
			_, err := BuildAdoptedRoot(ctx, conn, "owner", "r1")
			var np *NotPortableError
			require.ErrorAs(t, err, &np)
			require.Equal(t, NotPortableTransitioning, np.Reason)
			require.Equal(t, "r1.3", np.Node)
		})
	}
	t.Run("pending_control", func(t *testing.T) {
		t.Parallel()
		conn, _ := adoptFixture(t, adoptFixtureOpts{stamp: true, pendingCtl: true})
		_, err := BuildAdoptedRoot(ctx, conn, "owner", "r1")
		var np *NotPortableError
		require.ErrorAs(t, err, &np)
		require.Equal(t, NotPortablePendingControl, np.Reason)
	})
	t.Run("unreadable", func(t *testing.T) {
		t.Parallel()
		conn, _ := adoptFixture(t, adoptFixtureOpts{stamp: true, dropLedger: true})
		_, err := BuildAdoptedRoot(ctx, conn, "owner", "r1")
		require.ErrorIs(t, err, ErrImageUnreadable)
	})
}

func TestImportAdoptedRefusals(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn, _ := adoptFixture(t, adoptFixtureOpts{stamp: true})
	img, err := BuildAdoptedRoot(ctx, conn, "owner", "r1")
	require.NoError(t, err)
	e := &handoffExec{starts: make(chan handoffStart, 4)}
	r, err := jobbatch.NewRunner(ctx, jobbatch.RunnerConfig{
		Limits:   jobbatch.Limits{MaxConcurrent: 4, MaxDepth: 8, MaxNodes: 32},
		Executor: e, ControlTimeout: time.Second, RecordRetention: 32,
	})
	require.NoError(t, err)
	_, err = r.ImportAdopted(ctx, img)
	require.NoError(t, err)
	// Root already present: typed refusal, nothing changes.
	_, err = r.ImportAdopted(ctx, img)
	require.ErrorIs(t, err, jobbatch.ErrAdoptPresent)
	// Fully closed Runner: typed ErrClosed refusal (Close finished).
	err = r.Close(ctx)
	require.NoError(t, err)
	_, err = r.ImportAdopted(ctx, img)
	require.ErrorIs(t, err, jobbatch.ErrClosed)
	// Faulted Runner: a failing commit hook faults the Runner on the submit's
	// own commit; Submit surfaces the same failure, so its error is expected.
	e2 := &handoffExec{starts: make(chan handoffStart, 4)}
	r2, err := jobbatch.NewRunner(ctx, jobbatch.RunnerConfig{
		Limits:   jobbatch.Limits{MaxConcurrent: 4, MaxDepth: 8, MaxNodes: 32},
		Executor: e2, ControlTimeout: time.Second, RecordRetention: 32,
		CommitHook:    func(context.Context, jobbatch.Transition) error { return errors.New("hook boom") },
		CommitTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	_, _ = r2.Submit(ctx, jobbatch.SubmitRequest{
		Root: "live", Spec: jobbatch.OneItem(jobbatch.TaskSpec{Kind: "x"}),
	})
	select { // ONE bounded window: wait for the commit fault to surface.
	case <-r2.Faulted():
	case <-time.After(5 * time.Second):
		t.Fatal("runner never faulted")
	}
	_, err = r2.ImportAdopted(ctx, img)
	require.Error(t, err)
	require.False(t, errors.Is(err, jobbatch.ErrAdoptPresent))
	require.NoError(t, r.Close(ctx))
	// r2 is FAULTED: Close reports the fault, it must not hang or panic.
	cerr := r2.Close(ctx)
	require.Error(t, cerr)
	require.True(t, errors.Is(cerr, jobbatch.ErrCommitFailed), cerr)
}
