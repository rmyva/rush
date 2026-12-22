package portable

// handoff_recovery_test.go -- PORTABLE DEAD-HOST HANDOFF RECOVERY lane.
// Verifies that a stamped, fully parked root whose claimant died is handed
// back to the reserved PortableOwner claim (resume.RecoverPortableRootTx)
// INSTEAD of being interrupted, through the sessionbatch recovery entry
// points, and that the legacy preconditions still interrupt. The race test
// uses REAL OS processes holding the real host locks (re-exec helper).

import (
	"bufio"
	"context"
	"database/sql"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
	sessionlock "github.com/PHPCraftdream/rush/internal/session/proc/sessionlock"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/db/storepath"
	"github.com/stretchr/testify/require"
)

// ---- fixtures -------------------------------------------------------------

// recoveryDB opens one real SQLite store in a temp dir.
func recoveryDB(t *testing.T) (*sql.DB, context.Context, string) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	conn, err := db.Connect(ctx, dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(conn)) })
	return conn, ctx, dir
}

// secondWriterConn opens one INDEPENDENT physical connection with the
// production writer pragmas, for the two-writer claim race.
func secondWriterConn(t *testing.T, dir string) *sql.DB {
	t.Helper()
	raced, err := sql.Open("sqlite", storepath.DataDirPath(dir, storepath.ActiveFilename)+
		"?_pragma=busy_timeout(10000)&_txlock=immediate&_pragma=foreign_keys(ON)")
	require.NoError(t, err)
	raced.SetMaxOpenConns(1)
	t.Cleanup(func() { require.NoError(t, raced.Close()) })
	return raced
}

func seedSessionRow(t *testing.T, ctx context.Context, q *db.Queries, id string) {
	t.Helper()
	_, err := q.CreateSession(ctx, db.CreateSessionParams{ID: id, Title: id})
	require.NoError(t, err)
}

func seedRecoveryNode(t *testing.T, ctx context.Context, q *db.Queries, v db.ReserveBatchNodeParams) {
	t.Helper()
	v.ControlState = "none"
	v.TaskGroup = ""
	if v.CreatedAt == 0 {
		v.CreatedAt, v.UpdatedAt = 1, 1
	}
	_, err := q.ReserveBatchNode(ctx, v)
	require.NoError(t, err)
}

// seedParkedRoot builds the shared fixture: owner+child sessions, root r1
// (running, host-old/runner-old, root_sequence 11) with one live task leaf
// r1.a (running, child session "child"), the portable stamp, and -- unless
// opts.noParkImage -- a latest park image in waiting_for_answer, uncharged,
// quiesced. opts controls the legacy-precondition variants.
type recoveryFixtureOpts struct {
	noParkImage   bool
	leafState     string
	pendingCtl    bool
	unfinishedMsg bool // unfinished assistant message in owner AND child
	unstamped     bool // no portable stamp at all (mode+profile rows skipped)
}

func seedParkedRoot(t *testing.T, ctx context.Context, conn *sql.DB, opts recoveryFixtureOpts) {
	t.Helper()
	q := db.New(conn)
	seedSessionRow(t, ctx, q, "owner")
	seedSessionRow(t, ctx, q, "child")
	leafState := opts.leafState
	if leafState == "" {
		leafState = "running"
	}
	seedRecoveryNode(t, ctx, q, db.ReserveBatchNodeParams{
		NodeID: "r1", RootID: "r1", OwnerSessionID: "owner", HostID: "host-old",
		RunnerID: "runner-old", Ordinal: 0, Kind: "batch", Mode: nullStr("parallel"),
		ToolCallID: nullStr("call-root"), InputHash: nullStr("hash-root"),
		State: "running", Token: 1, RootSequence: 11, ProjectionSequence: 5,
		CreatedAt: 1, UpdatedAt: 1,
	})
	seedRecoveryNode(t, ctx, q, db.ReserveBatchNodeParams{
		NodeID: "r1.a", RootID: "r1", OwnerSessionID: "owner", HostID: "host-old",
		RunnerID: "runner-old", ParentID: nullStr("r1"), Ordinal: 1, Kind: "task",
		State: leafState, Token: 2, ChildSessionID: nullStr("child"),
		ProjectionSequence: 6, TaskKind: nullStr("agent"), CreatedAt: 1, UpdatedAt: 1,
	})
	if !opts.noParkImage {
		// The latest committed park image of the leaf: answerable, uncharged,
		// quiesced -- exactly the RecoverPortableRootTx admission shape.
		require.NoError(t, q.InsertBatchParkImagesTx(ctx, "owner", "r1", 1,
			[]db.BatchParkImageRow{{
				NodeID: "r1.a", Token: 2, Seq: 1, Kind: "park_published",
				State:              db.BatchParkImageState{Phase: "waiting_for_answer", QuestionToken: 2, Quiesced: true},
				ProjectionSequence: 6,
			}}))
	}
	// Portable stamp: mode row first, profile FKs onto it. An unstamped root
	// has neither -- RecoverPortableRootTx must refuse it (legacy fallback).
	if !opts.unstamped {
		require.NoError(t, resume.RecordRootModeTx(ctx, q, "r1", resume.ModeResumable, "hash-root"))
		require.NoError(t, resume.RecordRootProfileTx(ctx, q, "r1", "owner", resume.RootProfile{
			ProfileVersion: resume.ProfileVersionV1, EndpointKind: resume.ProfileEndpointInvokingProcess,
			PrincipalKind: resume.ProfilePrincipalHuman, PrincipalID: "human-1",
			ScopeKey: "scope-1", CreatedAt: 42,
		}))
	}
	if opts.pendingCtl {
		_, err := q.CreateBatchControlRequest(ctx, db.CreateBatchControlRequestParams{
			RequestID: "ctl-1", OwnerSessionID: "owner", HostID: "host-old",
			RootID: "r1", NodeID: "r1.a", CreatedAt: 12,
		})
		require.NoError(t, err)
	}
	if opts.unfinishedMsg {
		_, err := conn.ExecContext(ctx, `
INSERT INTO messages (id, session_id, role, parts, created_at, updated_at) VALUES
('m-owner', 'owner', 'assistant', '[{"type":"text","data":{"text":"working"}}]', 1, 1),
('m-child', 'child', 'assistant', '[{"type":"text","data":{"text":"working"}}]', 1, 1)`)
		require.NoError(t, err)
	}
}

func announceRoot(t *testing.T, ctx context.Context, conn *sql.DB, root string) {
	t.Helper()
	_, err := conn.ExecContext(ctx,
		"UPDATE batch_nodes SET announced=1, announce_message_id='ack' WHERE node_id=?", root)
	require.NoError(t, err)
}

// ---- byte-identical snapshots ----------------------------------------------

// dumpNodeTables dumps EVERY column of EVERY row of the node-bearing tables,
// ordered and rendered deterministically; equal strings = byte-identical.
func dumpNodeTables(t *testing.T, ctx context.Context, conn *sql.DB) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, table := range []string{
		"batch_nodes", "batch_park_images", "batch_control_requests",
		"batch_runner_checkpoints", "batch_timeout_checkins",
	} {
		out[table] = dumpTable(t, ctx, conn, table)
	}
	return out
}

// dumpTable renders every row of one table, ordered by rowid.
func dumpTable(t *testing.T, ctx context.Context, conn *sql.DB, table string) string {
	t.Helper()
	rows, err := conn.QueryContext(ctx, "SELECT * FROM "+table+" ORDER BY rowid")
	require.NoError(t, err)
	defer rows.Close()
	var b strings.Builder
	for rows.Next() {
		cols, cerr := rows.Columns()
		require.NoError(t, cerr)
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		require.NoError(t, rows.Scan(ptrs...))
		for i, v := range vals {
			if i > 0 {
				b.WriteString("\x1f")
			}
			if bb, ok := v.([]byte); ok {
				b.Write(bb)
			} else {
				fmt.Fprintf(&b, "%v", v)
			}
		}
		b.WriteString("\x1e")
	}
	require.NoError(t, rows.Err())
	return b.String()
}

func readAdoption(t *testing.T, ctx context.Context, conn *sql.DB, root string) (claim string, epoch int64) {
	t.Helper()
	err := conn.QueryRowContext(ctx,
		"SELECT claim_host_id, epoch FROM batch_adoptions WHERE root_id=?", root).
		Scan(&claim, &epoch)
	require.NoError(t, err)
	return claim, epoch
}

// ---- A: dead-host recovery hands back to PortableOwner ---------------------

// TestPortableRecoverDeadHostHandoff: a stamped, fully parked root claimed by
// a dead host (the taker claimed the handoff, then died) is recovered by
// BatchRecoverDeadHost as a PURE claim move: BatchRecoveryOutcome{} (all
// zeros), every node table byte-identical, and the adoption row back on
// PortableOwner at a HIGHER epoch than before.
func TestPortableRecoverDeadHostHandoff(t *testing.T) {
	t.Parallel()
	conn, ctx, dir := recoveryDB(t)
	seedParkedRoot(t, ctx, conn, recoveryFixtureOpts{unfinishedMsg: true})

	// Handoff: the parked root's claim moves to the reserved owner at epoch 1.
	handed, err := resume.CommitHandoff(ctx, conn, resume.Handoff{
		RootID: "r1", Owner: "owner", Host: "host-old", Runner: "runner-old",
		ObservedRevision: 11, Now: 50,
	})
	require.NoError(t, err)
	require.Equal(t, resume.PortableOwner, handed.ClaimHostID)
	require.EqualValues(t, 1, handed.Epoch)

	// A taker reclaims it for host-dead: epoch 2, nodes rebound to host-dead.
	claimed, err := resume.ClaimHandedOffRoot(ctx, conn, resume.AdoptClaim{
		RootID: "r1", ClaimantHostID: "host-dead", NewRunnerID: "runner-new",
		OldHostID: "host-old", Verdict: resume.VerdictDead, ExpectedEpoch: 1, Now: 60,
	})
	require.NoError(t, err)
	require.Equal(t, "host-dead", claimed.ClaimHostID)
	require.EqualValues(t, 2, claimed.Epoch)

	before := dumpNodeTables(t, ctx, conn)

	// host-dead holds no host lock file at all: the shared probe reports
	// HostStatusDead, so the recovery authority is established.
	out, err := sessionbatch.NewBatchStore(conn).
		BatchRecoverDeadHost(ctx, "host-dead", sessionbatch.BatchSharedHostProbe(dir))
	require.NoError(t, err)
	require.Equal(t, sessionbatch.BatchRecoveryOutcome{}, out,
		"portable recovery must produce a zero outcome")

	after := dumpNodeTables(t, ctx, conn)
	require.Equal(t, before, after, "portable recovery must not write any node row")

	claim, epoch := readAdoption(t, ctx, conn, "r1")
	require.Equal(t, resume.PortableOwner, claim, "claim handed back to the reserved owner")
	require.Greater(t, epoch, claimed.Epoch, "epoch must strictly increase")
	require.EqualValues(t, 3, epoch)
}

// ---- B: recovery pass + owner scope + retention -----------------------------

// TestPortableRecoverPassAndPurge: a stamped crashed root with NO prior
// adoption row is recovered by BatchRecoverPass as a pure claim insert
// (epoch 1, PortableOwner); the second pass, the owner-scoped sweep and both
// retention entry points all see nothing, and the interrupted-assistant
// orphan repair excludes both sessions.
func TestPortableRecoverPassAndPurge(t *testing.T) {
	t.Parallel()
	conn, ctx, dir := recoveryDB(t)
	seedParkedRoot(t, ctx, conn, recoveryFixtureOpts{unfinishedMsg: true})
	announceRoot(t, ctx, conn, "r1")
	store := sessionbatch.NewBatchStore(conn)
	probe := sessionbatch.BatchSharedHostProbe(dir)

	// Pass 1: the portable branch inserts the reserved claim at epoch 1.
	out1, _, done, err := store.BatchRecoverPass(ctx, probe,
		sessionbatch.BatchRecoveryLimits{MaxRoots: 10, PageSize: 10},
		sessionbatch.BatchRecoveryCursorStart)
	require.NoError(t, err)
	require.True(t, done)
	require.Equal(t, sessionbatch.BatchRecoveryOutcome{}, out1,
		"portable recovery is a pure claim move: zero interrupted/notices/controls")
	claim, epoch := readAdoption(t, ctx, conn, "r1")
	require.Equal(t, resume.PortableOwner, claim)
	require.EqualValues(t, 1, epoch)

	// Owner-scoped sweep: the PortableOwner claim fences discovery entirely.
	swept, err := store.BatchRecoverOwnerScope(ctx, "owner", probe)
	require.NoError(t, err)
	require.Empty(t, swept)

	// Pass 2: still nothing to recover.
	out2, _, done2, err := store.BatchRecoverPass(ctx, probe,
		sessionbatch.BatchRecoveryLimits{MaxRoots: 10, PageSize: 10},
		sessionbatch.BatchRecoveryCursorStart)
	require.NoError(t, err)
	require.True(t, done2)
	require.Equal(t, sessionbatch.BatchRecoveryOutcome{}, out2)

	// Retention: the live, reserved root is neither purged nor counted.
	purged, err := store.BatchPurgeExpired(ctx, int64(1)<<62)
	require.NoError(t, err)
	require.Zero(t, purged)
	counted, err := store.BatchCountExpired(ctx, int64(1)<<62)
	require.NoError(t, err)
	require.Zero(t, counted)

	// Interrupted-assistant orphan repair: both sessions are excluded from
	// discovery, and the fenced stamp write touches zero rows.
	q := db.New(conn)
	cands, err := q.ListCandidateInterruptedAssistantSessions(ctx)
	require.NoError(t, err)
	require.Empty(t, cands)
	n, err := q.StampInterruptedAssistantIfStillLast(ctx, db.StampInterruptedAssistantIfStillLastParams{
		Parts: "[]", FinishedAt: sql.NullInt64{Int64: 99, Valid: true},
		ID: "m-owner", SessionID: "owner",
	})
	require.NoError(t, err)
	require.Zero(t, n)
	n, err = q.StampInterruptedAssistantIfStillLast(ctx, db.StampInterruptedAssistantIfStillLastParams{
		Parts: "[]", FinishedAt: sql.NullInt64{Int64: 99, Valid: true},
		ID: "m-child", SessionID: "child",
	})
	require.NoError(t, err)
	require.Zero(t, n)
}

// ---- C: legacy preconditions still interrupt -------------------------------

// TestPortableRecoverLegacyPreconditions: a failed portable precondition
// falls back to today's legacy result -- every live node interrupted and
// exactly one host_lost root notice.
func TestPortableRecoverLegacyPreconditions(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		opts recoveryFixtureOpts
	}{
		{"live-leaf-without-park-image", recoveryFixtureOpts{noParkImage: true}},
		{"cancelling-leaf", recoveryFixtureOpts{leafState: "cancelling"}},
		{"pending-control-request", recoveryFixtureOpts{pendingCtl: true}},
		{"unstamped-root", recoveryFixtureOpts{unstamped: true}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			conn, ctx, dir := recoveryDB(t)
			seedParkedRoot(t, ctx, conn, tc.opts)
			announceRoot(t, ctx, conn, "r1")
			before := dumpNodeTables(t, ctx, conn)

			out, err := sessionbatch.NewBatchStore(conn).
				BatchRecoverDeadHost(ctx, "host-old", sessionbatch.BatchSharedHostProbe(dir))
			require.NoError(t, err)
			// Root r1 + leaf r1.a are both live: both are interrupted.
			require.EqualValues(t, 2, out.Interrupted, "Interrupted equals the live node count")
			require.EqualValues(t, 1, out.Notices, "exactly one host_lost root notice")
			require.Zero(t, out.DeletedRoots)

			after := dumpNodeTables(t, ctx, conn)
			require.NotEqual(t, before, after, "legacy recovery must write the interrupt")

			// No portable claim was created by the legacy path.
			var adoptions int
			require.NoError(t, conn.QueryRowContext(ctx,
				"SELECT count(*) FROM batch_adoptions").Scan(&adoptions))
			require.Zero(t, adoptions)
			var hostLost int
			require.NoError(t, conn.QueryRowContext(ctx,
				"SELECT count(*) FROM batch_nodes WHERE root_id='r1' AND outcome_code='host_lost'").Scan(&hostLost))
			require.EqualValues(t, 2, hostLost, "root and leaf both carry host_lost")
			if tc.opts.unstamped {
				// M3 regression guard: the missing stamp itself must send the
				// root down the legacy path (it just did -- host_lost above)
				// without any portable claim or node-table write sneaking in.
				afterUnstamped := dumpNodeTables(t, ctx, conn)
				require.Equal(t, after, afterUnstamped,
					"unstamped root: no node table drift beyond the legacy interrupt")
			}
		})
	}
}

// TestPortableRecoverNoLiveLeafIsLegacy: a stamped root with no live task
// leaf has nothing parked to resume, so a dead host takes the legacy path
// (the live root is interrupted) and no handoff row is written.
func TestPortableRecoverNoLiveLeafIsLegacy(t *testing.T) {
	t.Parallel()
	conn, ctx, dir := recoveryDB(t)
	seedParkedRoot(t, ctx, conn, recoveryFixtureOpts{leafState: "completed"})
	announceRoot(t, ctx, conn, "r1")

	out, err := sessionbatch.NewBatchStore(conn).
		BatchRecoverDeadHost(ctx, "host-old", sessionbatch.BatchSharedHostProbe(dir))
	require.NoError(t, err)
	require.EqualValues(t, 1, out.Interrupted, "only the live root is interrupted")
	var adoptions int
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_adoptions").Scan(&adoptions))
	require.Zero(t, adoptions, "no handoff row for a root with nothing parked")
}

// A never-started sibling does not block the handoff of a dead host's parked
// root; a started, unparked one does.
func TestPortableRecoverDeadHostUnstartedLeaf(t *testing.T) {
	t.Parallel()
	for name, token := range map[string]int64{"never_started": 0, "started": 3} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			conn, ctx, dir := recoveryDB(t)
			seedParkedRoot(t, ctx, conn, recoveryFixtureOpts{})
			announceRoot(t, ctx, conn, "r1")
			seedRecoveryNode(t, ctx, db.New(conn), db.ReserveBatchNodeParams{
				NodeID: "r1.b", RootID: "r1", OwnerSessionID: "owner", HostID: "host-old",
				RunnerID: "runner-old", ParentID: nullStr("r1"), Ordinal: 2, Kind: "task",
				State: "pending", Token: token, TaskKind: nullStr("agent"), CreatedAt: 1, UpdatedAt: 1,
			})
			before := dumpNodeTables(t, ctx, conn)

			out, err := sessionbatch.NewBatchStore(conn).
				BatchRecoverDeadHost(ctx, "host-old", sessionbatch.BatchSharedHostProbe(dir))
			require.NoError(t, err)
			if token != 0 {
				require.EqualValues(t, 3, out.Interrupted)
				return
			}
			require.Equal(t, sessionbatch.BatchRecoveryOutcome{}, out)
			require.Equal(t, before, dumpNodeTables(t, ctx, conn))
			claim, _ := readAdoption(t, ctx, conn, "r1")
			require.Equal(t, resume.PortableOwner, claim)
		})
	}
}

// ---- D: real-process epoch race ---------------------------------------------

const portableHelperEnv = "RUSH_PORTABLE_HELPER_PROCESS"

// TestHelperPortableOwner is the re-exec entry point (guarded by the
// sentinel env var; a plain `go test` run does nothing): the child acquires
// the REAL host file lock for its host id, prints "LOCKED <pid>", and blocks
// on stdin until the parent kills it or closes the pipe.
func TestHelperPortableOwner(t *testing.T) {
	if os.Getenv(portableHelperEnv) != "1" {
		return
	}
	dir := os.Getenv("RUSH_PORTABLE_HELPER_DIR")
	host := os.Getenv("RUSH_PORTABLE_HELPER_HOST")
	if dir == "" || host == "" {
		fmt.Println("FAILED missing-env")
		os.Exit(2)
	}
	lk, err := sessionlock.TryAcquireFileLock(sessionhosts.HostLockPath(dir, host))
	if err != nil {
		fmt.Printf("FAILED %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("LOCKED %d\n", os.Getpid())
	buf := make([]byte, 1)
	_, _ = os.Stdin.Read(buf)
	_ = lk.Release()
	os.Exit(0)
}

// hostHolder is one spawned real OS process holding a host lock.
type hostHolder struct {
	cmd   *exec.Cmd
	stdin io.WriteCloser
	pid   int
}

// spawnHostHolder re-execs this test binary as TestHelperPortableOwner and
// blocks until the child reports LOCKED.
func spawnHostHolder(t *testing.T, dir, host string) *hostHolder {
	t.Helper()
	exe, err := os.Executable()
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	cmd := platform.Command(ctx, exe, "-test.run=^TestHelperPortableOwner$")
	cmd.Env = append(os.Environ(),
		portableHelperEnv+"=1",
		"RUSH_PORTABLE_HELPER_DIR="+dir,
		"RUSH_PORTABLE_HELPER_HOST="+host,
	)
	stdin, err := cmd.StdinPipe()
	require.NoError(t, err)
	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	cmd.Stderr = nil
	require.NoError(t, cmd.Start())

	line := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			if sc.Text() != "" {
				line <- sc.Text()
				return
			}
		}
		line <- ""
	}()
	select {
	case got := <-line:
		require.True(t, strings.HasPrefix(got, "LOCKED "), "helper failed: %q", got)
		pid := 0
		_, err := fmt.Sscanf(got, "LOCKED %d", &pid)
		require.NoError(t, err)
		return &hostHolder{cmd: cmd, stdin: stdin, pid: pid}
	case <-time.After(15 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatal("timed out waiting for host holder to lock")
		return nil
	}
}

func (h *hostHolder) killAndWait(t *testing.T) {
	t.Helper()
	_ = h.cmd.Process.Kill()
	_ = h.cmd.Wait()
}

// TestPortableDeadHostRaceRealProcesses: two REAL OS processes hold two
// distinct host locks; two concurrent taker claims of one handed-off root
// race, exactly one wins, the winner's process is killed and proven dead by
// the OS probe; its stale-epoch claim loses; RecoverPortableRootTx hands the
// claim back to PortableOwner at a bumped epoch; and the loser's claim at
// THAT epoch wins.
func TestPortableDeadHostRaceRealProcesses(t *testing.T) {
	t.Parallel()
	conn, ctx, dir := recoveryDB(t)
	second := secondWriterConn(t, dir)
	seedParkedRoot(t, ctx, conn, recoveryFixtureOpts{})
	handed, err := resume.CommitHandoff(ctx, conn, resume.Handoff{
		RootID: "r1", Owner: "owner", Host: "host-old", Runner: "runner-old",
		ObservedRevision: 11, Now: 50,
	})
	require.NoError(t, err)
	require.EqualValues(t, 1, handed.Epoch)

	// Two real holders on two distinct host ids.
	holderA := spawnHostHolder(t, dir, "host-a")
	holderB := spawnHostHolder(t, dir, "host-b")

	// Two concurrent claims at epoch 1 from independent connections: the
	// epoch-fenced CAS admits exactly one, the other is ErrClaimLost.
	claim := func(c *sql.DB, host string) func() (resume.Adoption, error) {
		return func() (resume.Adoption, error) {
			return resume.ClaimHandedOffRoot(ctx, c, resume.AdoptClaim{
				RootID: "r1", ClaimantHostID: host, NewRunnerID: "runner-" + host,
				OldHostID: "host-old", Verdict: resume.VerdictDead, ExpectedEpoch: 1, Now: 60,
			})
		}
	}
	type claimResult struct {
		host string
		got  resume.Adoption
		err  error
	}
	results := make(chan claimResult, 2)
	go func() { got, e := claim(conn, "host-a")(); results <- claimResult{"host-a", got, e} }()
	go func() { got, e := claim(second, "host-b")(); results <- claimResult{"host-b", got, e} }()
	winners, losers := 0, 0
	var winnerHost string
	var won resume.Adoption
	for range 2 {
		r := <-results
		if r.err == nil {
			winners++
			winnerHost, won = r.host, r.got
		} else {
			require.ErrorIs(t, r.err, resume.ErrClaimLost, "loser must be the typed CAS loss")
			losers++
		}
	}
	require.Equal(t, 1, winners)
	require.Equal(t, 1, losers)
	require.EqualValues(t, 2, won.Epoch)
	claimHost, epoch := readAdoption(t, ctx, conn, "r1")
	require.Equal(t, winnerHost, claimHost)
	require.EqualValues(t, 2, epoch)

	// Kill the winning holder and prove it dead with the shared probe.
	if winnerHost == "host-a" {
		holderA.killAndWait(t)
	} else {
		holderB.killAndWait(t)
	}
	status, err := sessionhosts.ProbeHostShared(dir, winnerHost)
	require.NoError(t, err)
	require.Equal(t, sessionhosts.HostStatusDead, status)

	// A claim at the OLD epoch loses.
	_, err = resume.ClaimHandedOffRoot(ctx, second, resume.AdoptClaim{
		RootID: "r1", ClaimantHostID: "host-b", NewRunnerID: "runner-b",
		OldHostID: "host-old", Verdict: resume.VerdictDead, ExpectedEpoch: 1, Now: 70,
	})
	require.ErrorIs(t, err, resume.ErrClaimLost)

	// Rule 3: the recovery helper moves the dead claimant's row back to the
	// reserved owner at a bumped epoch.
	tx, err := conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	portable, err := resume.RecoverPortableRootTx(ctx, db.New(tx), "r1", "owner", winnerHost, 80)
	require.NoError(t, err)
	require.True(t, portable)
	require.NoError(t, tx.Commit())
	claimHost, epoch = readAdoption(t, ctx, conn, "r1")
	require.Equal(t, resume.PortableOwner, claimHost)
	require.EqualValues(t, 3, epoch)

	// The loser's claim at the BUMPED epoch wins.
	reclaimed, err := resume.ClaimHandedOffRoot(ctx, second, resume.AdoptClaim{
		RootID: "r1", ClaimantHostID: "host-b", NewRunnerID: "runner-b2",
		OldHostID: winnerHost, Verdict: resume.VerdictDead, ExpectedEpoch: 3, Now: 90,
	})
	require.NoError(t, err)
	require.Equal(t, "host-b", reclaimed.ClaimHostID)
	require.EqualValues(t, 4, reclaimed.Epoch)
	claimHost, epoch = readAdoption(t, ctx, conn, "r1")
	require.Equal(t, "host-b", claimHost)
	require.EqualValues(t, 4, epoch)
}
