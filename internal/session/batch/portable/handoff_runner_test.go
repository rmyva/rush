package portable

// handoff_runner_test.go -- PORT-C2 RUNNER-SIDE HANDOFF lane (dormant).
// Verifies the LIVE Runner half of a handoff (jobbatch.Runner.Handoff) over a
// REAL SQLite store with REAL processes: the owner is killed before/after the
// commit, and a second process claims a committed row.
// Agent-layer watchers are outside this lane.

import (
	"bufio"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/db/storepath"
	"github.com/stretchr/testify/require"
)

// handoffStart carries the report callback so tests can finish a leaf.
type handoffStart struct {
	launch jobbatch.Launch
	report func(jobbatch.Result)
}

// handoffExec is the helper's executor: starts are observable, executions
// never complete on their own.
type handoffExec struct {
	starts         chan handoffStart
	disposableFor  string
	disposeRelease chan struct{}
}

func (e *handoffExec) Start(_ context.Context, l jobbatch.Launch, report func(jobbatch.Result)) (jobbatch.Execution, error) {
	e.starts <- handoffStart{launch: l, report: report}
	if string(l.ID) == e.disposableFor {
		return handoffDisposable{release: e.disposeRelease}, nil
	}
	return handoffExecution{}, nil
}

// handoffDisposable is a Disposer whose Dispose blocks on release.
type handoffDisposable struct{ release chan struct{} }

func (handoffDisposable) Stop(context.Context) error { return nil }

func (d handoffDisposable) Dispose(context.Context) error {
	<-d.release
	return nil
}

type handoffExecution struct{}

func (handoffExecution) Stop(context.Context) error { return nil }

// handoffRunnerHelper runs inside the re-exec'd test binary.
func handoffRunnerHelper(t *testing.T) {
	mode := os.Getenv("PORTC2_MODE")
	dir := os.Getenv("PORTC2_DB_DIR")
	ctx := context.Background()
	conn, err := sql.Open("sqlite", storepath.DataDirPath(dir, storepath.ActiveFilename)+
		"?_pragma=busy_timeout(10000)&_txlock=immediate&_pragma=foreign_keys(ON)")
	require.NoError(t, err)
	conn.SetMaxOpenConns(1)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	q := db.New(conn)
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
		_, err := q.PdbBatchRawExec(ctx, `UPDATE batch_nodes
			SET root_sequence = ?1 WHERE node_id = 'r1' AND root_id = 'r1'`, tr.Sequence)
		return err
	}
	e := &handoffExec{starts: make(chan handoffStart, 4)}
	r, err := jobbatch.NewRunner(ctx, jobbatch.RunnerConfig{
		Limits:   jobbatch.Limits{MaxConcurrent: 4, MaxDepth: 8, MaxNodes: 32},
		Executor: e, ControlTimeout: time.Second, RecordRetention: 32,
		CommitHook: hook, CommitTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	b, err := r.Submit(ctx, jobbatch.SubmitRequest{Root: "r1", Spec: jobbatch.OneItem(jobbatch.TaskSpec{Kind: "x"})})
	require.NoError(t, err)
	st := <-e.starts
	if mode == "before" {
		// The handoff is STARTED before READY: its join never quiets, so the
		// owner is killed frozen — no handoff row, legacy recovery interrupts
		// as before PORT-C2. READY prints only once the freeze provably
		// refused on the owner loop.
		go func() { _ = r.Handoff(ctx, "r1", func(uint64) error { return nil }) }()
		probeCtx, probeCancel := context.WithTimeout(ctx, 10*time.Second)
		defer probeCancel()
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			perr := r.Handoff(probeCtx, "zz", func(uint64) error { return nil })
			if errors.Is(perr, jobbatch.ErrHandoffBusy) {
				break
			}
			select {
			case <-ticker.C:
			case <-probeCtx.Done():
				fmt.Println("FAIL freeze never installed before READY")
				return
			}
		}
		fmt.Println("READY")
		select {}
	}
	st.report(jobbatch.Result{State: jobbatch.StateCompleted})
	_, err = b.Wait(ctx)
	require.NoError(t, err)
	err = r.Handoff(ctx, "r1", func(rev uint64) error {
		_, err := resume.CommitHandoff(ctx, conn, resume.Handoff{
			RootID: "r1", Owner: "owner", Host: "host-old", Runner: "runner-old",
			ObservedRevision: int64(rev), Now: 50,
		})
		return err
	})
	require.NoError(t, err)
	// Close after the handoff: the handed-off root's rows stay byte-identical.
	pre := dumpNodeTables(t, ctx, conn)
	closeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	require.NoError(t, r.Close(closeCtx))
	cancel()
	require.Equal(t, pre, dumpNodeTables(t, ctx, conn), "Close after the handoff left the handed-off root's rows byte-identical")
	fmt.Println("DONE")
	// Exiting here IS the kill after commit: the row stays.
	os.Exit(0)
}

// spawnHandoffHelper runs the test binary as a fresh owner process over dir
// and returns the marker line channel plus the command.
func spawnHandoffHelper(t *testing.T, mode, dir string) (<-chan string, *exec.Cmd, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	exe, err := os.Executable()
	require.NoError(t, err)
	cmd := platform.Command(ctx, exe, "-test.run=^TestHandoffRunnerStoreLifecycle$")
	cmd.Env = append(os.Environ(), "PORTC2_HANDOFF_HELPER=1", "PORTC2_MODE="+mode, "PORTC2_DB_DIR="+dir)
	pipeR, pipeW, err := os.Pipe()
	require.NoError(t, err)
	defer pipeW.Close()
	cmd.Stdout, cmd.Stderr = pipeW, pipeW
	stdout := pipeR
	lines := make(chan string, 64)
	go func() {
		s := bufio.NewScanner(stdout)
		for s.Scan() {
			lines <- s.Text()
		}
		close(lines)
	}()
	require.NoError(t, cmd.Start())
	t.Cleanup(cancel)
	return lines, cmd, cancel
}

// waitHandoffMarker reads helper stdout until marker or a FAIL line.
func waitHandoffMarker(t *testing.T, lines <-chan string, marker string) {
	t.Helper()
	for line := range lines {
		if line == marker {
			return
		}
		if strings.HasPrefix(line, "FAIL") {
			t.Fatalf("helper failed: %s", line)
		}
	}
	t.Fatalf("helper exited before %s", marker)
}

func TestHandoffRunnerStoreLifecycle(t *testing.T) {
	if os.Getenv("PORTC2_HANDOFF_HELPER") == "1" {
		handoffRunnerHelper(t)
		return
	}
	t.Parallel()

	// ---- Owner killed BEFORE the commit: no row, legacy interrupt.
	conn, ctx, dir := recoveryDB(t)
	seedParkedRoot(t, ctx, conn, recoveryFixtureOpts{noParkImage: true})
	announceRoot(t, ctx, conn, "r1")
	lines, cmd, _ := spawnHandoffHelper(t, "before", dir)
	waitHandoffMarker(t, lines, "READY")
	require.NoError(t, cmd.Process.Kill())
	err := cmd.Wait()
	require.Error(t, err, "the killed helper exits non-zero")
	scanErr := conn.QueryRowContext(ctx,
		"SELECT claim_host_id FROM batch_adoptions WHERE root_id='r1'").Scan(nil)
	require.Error(t, scanErr, "no handoff row before the kill")
	out, err := sessionbatch.NewBatchStore(conn).
		BatchRecoverDeadHost(ctx, "host-old", sessionbatch.BatchSharedHostProbe(dir))
	require.NoError(t, err)
	require.EqualValues(t, 2, out.Interrupted, "legacy recovery interrupts the live nodes")
	scanErr = conn.QueryRowContext(ctx,
		"SELECT claim_host_id FROM batch_adoptions WHERE root_id='r1'").Scan(nil)
	require.Error(t, scanErr, "legacy recovery wrote no adoption row")

	// ---- Owner killed AFTER the commit: the row survives and a second
	// process claims it.
	conn2, ctx2, dir2 := recoveryDB(t)
	seedParkedRoot(t, ctx2, conn2, recoveryFixtureOpts{pendingCtl: true})
	_, err = conn2.ExecContext(ctx2, `INSERT INTO batch_runner_checkpoints
		(host_id, runner_id, sequence, event_type, final, created_at, updated_at)
		VALUES ('host-old', 'runner-old', 42, '', 0, 1, 1)`)
	require.NoError(t, err)
	lines2, cmd2, _ := spawnHandoffHelper(t, "after", dir2)
	waitHandoffMarker(t, lines2, "DONE")
	require.NoError(t, cmd2.Wait())
	claim, epoch := readAdoption(t, ctx2, conn2, "r1")
	require.Equal(t, resume.PortableOwner, claim, "the committed handoff row survives the kill")
	require.EqualValues(t, 1, epoch)

	// Second process: the taker claims the handed-off row.
	raced := secondWriterConn(t, dir2)
	got, err := resume.ClaimHandedOffRoot(ctx2, raced, resume.AdoptClaim{
		RootID: "r1", ClaimantHostID: "host-new", NewRunnerID: "runner-new",
		OldHostID: "host-old", Verdict: resume.VerdictDead, ExpectedEpoch: 1, Now: 60,
	})
	require.NoError(t, err)
	require.Equal(t, "host-new", got.ClaimHostID)
	require.EqualValues(t, 2, got.Epoch)
	// Nodes, controls and floors: intact, rebound.
	var host, runner, state string
	var rootSeq int64
	require.NoError(t, conn2.QueryRowContext(ctx2, `SELECT host_id, runner_id, state, root_sequence
		FROM batch_nodes WHERE node_id='r1'`).Scan(&host, &runner, &state, &rootSeq))
	require.Equal(t, "host-new", host)
	require.Equal(t, "runner-new", runner)
	require.Equal(t, "running", state)
	require.EqualValues(t, 4, rootSeq, "committed handoff revision preserved (3 + 1)")
	require.NoError(t, conn2.QueryRowContext(ctx2, `SELECT host_id, state FROM batch_nodes
		WHERE node_id='r1.a'`).Scan(&host, &state))
	require.Equal(t, "host-new", host)
	require.Equal(t, "running", state)
	require.NoError(t, conn2.QueryRowContext(ctx2, `SELECT host_id FROM batch_control_requests
		WHERE request_id='ctl-1'`).Scan(&host))
	require.Equal(t, "host-new", host, "the pending control moved with the claim")
	var seq int64
	require.NoError(t, conn2.QueryRowContext(ctx2, `SELECT sequence FROM batch_runner_checkpoints
		WHERE host_id='host-new' AND runner_id='runner-new'`).Scan(&seq))
	require.GreaterOrEqual(t, seq, int64(42), "checkpoint floor preserved")
	var n int
	require.NoError(t, conn2.QueryRowContext(ctx2, `SELECT COUNT(*) FROM batch_runner_checkpoints`).Scan(&n))
	require.Equal(t, 1, n, "old runner checkpoint removed when unreferenced")
}

// TestHandoffSiblingPublicationDoesNotBlock (PORT-C2 decision 5): a queued
// publication of ANOTHER root never blocks or refuses a handoff — only the
// handed-off root's own work does. Uses only the public Runner surface.
func TestHandoffSiblingPublicationDoesNotBlock(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	conn, err := db.Connect(ctx, dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(conn)) })
	entered, release := make(chan struct{}), make(chan struct{})
	e := &handoffExec{starts: make(chan handoffStart, 4)}
	hook := func(_ context.Context, tr jobbatch.Transition) error {
		if tr.Event.Type == jobbatch.EventSubmit && tr.Event.Root == "b" {
			entered <- struct{}{}
			<-release
		}
		return nil
	}
	r, err := jobbatch.NewRunner(ctx, jobbatch.RunnerConfig{
		Limits:   jobbatch.Limits{MaxConcurrent: 4, MaxDepth: 8, MaxNodes: 32},
		Executor: e, ControlTimeout: time.Second, RecordRetention: 32,
		CommitHook: hook, CommitTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	// Root "a" settles fully: quiet.
	ba, err := r.Submit(ctx, jobbatch.SubmitRequest{Root: "a", Spec: jobbatch.OneItem(jobbatch.TaskSpec{Kind: "x"})})
	require.NoError(t, err)
	sa := <-e.starts
	sa.report(jobbatch.Result{State: jobbatch.StateCompleted})
	_, err = ba.Wait(ctx)
	require.NoError(t, err)
	// Submit "b" blocks inside the hook: its queued publication carries
	// a's not-yet-published snapshot.
	submitted := make(chan error, 1)
	bch := make(chan *jobbatch.Batch, 1)
	go func() {
		b, err := r.Submit(ctx, jobbatch.SubmitRequest{Root: "b", Spec: jobbatch.OneItem(jobbatch.TaskSpec{Kind: "x"})})
		bch <- b
		submitted <- err
	}()
	<-entered
	require.NoError(t, r.Handoff(ctx, "a", func(uint64) error { return nil }),
		"another root's queued publication must not block the handoff")
	close(release)
	require.NoError(t, <-submitted)
	bb := <-bch
	sb := <-e.starts
	sb.report(jobbatch.Result{State: jobbatch.StateCompleted})
	_, err = bb.Wait(ctx)
	require.NoError(t, err)
	require.NoError(t, r.Close(ctx))
}

// handoffSeedCASRoot seeds one minimal root row owned by the CAS fixture's
// owner/host/runner triple.
func handoffSeedCASRoot(t *testing.T, ctx context.Context, q *db.Queries, root string) {
	t.Helper()
	seedRecoveryNode(t, ctx, q, db.ReserveBatchNodeParams{
		NodeID: root, RootID: root, OwnerSessionID: "cas-owner", HostID: "cas-host",
		RunnerID: "cas-runner", Ordinal: 0, Kind: "batch", Mode: nullStr("parallel"),
		ToolCallID: nullStr("call-" + root), InputHash: nullStr("hash-" + root),
		State: "running", Token: 1, CreatedAt: 1, UpdatedAt: 1,
	})
}

// TestHandoffObservedRevisionCreditsEveryTouchedRoot (PORT-C2): ONE durable
// transition can touch MANY roots (a freed slot admits another root's leaf
// in the SAME transition), so its sequence is credited to EVERY touched
// root; a one-root attribution CASes at a stale revision.
func TestHandoffObservedRevisionCreditsEveryTouchedRoot(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn, _, _ := recoveryDB(t)
	q := db.New(conn)
	seedSessionRow(t, ctx, q, "cas-owner")
	handoffSeedCASRoot(t, ctx, q, "ra")
	handoffSeedCASRoot(t, ctx, q, "rb")
	require.NoError(t, resume.RecordRootModeTx(ctx, q, "ra", resume.ModeResumable, "hash-ra"))
	require.NoError(t, resume.RecordRootProfileTx(ctx, q, "ra", "cas-owner", resume.RootProfile{
		ProfileVersion: resume.ProfileVersionV1, EndpointKind: resume.ProfileEndpointInvokingProcess,
		PrincipalKind: resume.ProfilePrincipalHuman, PrincipalID: "human-1",
		ScopeKey: "scope-1", CreatedAt: 42,
	}))
	// The hook credits EVERY root the transition touches; lastRA tracks
	// the root_sequence(ra) it last wrote.
	var mu sync.Mutex
	lastRA := int64(0)
	hook := func(_ context.Context, tr jobbatch.Transition) error {
		roots := map[string]bool{}
		if tr.Event.Root != "" {
			roots[string(tr.Event.Root)] = true
		}
		for _, v := range tr.Changed {
			roots[string(v.Root)] = true
		}
		for _, s := range tr.SettledRoots {
			roots[string(s.Root)] = true
		}
		for _, p := range tr.Park {
			roots[string(p.Root)] = true
		}
		mu.Lock()
		defer mu.Unlock()
		if roots["ra"] {
			lastRA = int64(tr.Sequence)
		}
		for root := range roots {
			if _, err := q.PdbBatchRawExec(ctx, `UPDATE batch_nodes
				SET root_sequence = ?1 WHERE node_id = ?2 AND root_id = ?2`, tr.Sequence, root); err != nil {
				return err
			}
		}
		return nil
	}
	e := &handoffExec{starts: make(chan handoffStart, 8)}
	r, err := jobbatch.NewRunner(ctx, jobbatch.RunnerConfig{
		Limits:   jobbatch.Limits{MaxConcurrent: 1, MaxDepth: 8, MaxNodes: 32},
		Executor: e, ControlTimeout: time.Second, RecordRetention: 32,
		CommitHook: hook, CommitTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	closeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	t.Cleanup(func() { _ = r.Close(closeCtx); cancel() })
	// ra has ONE leaf: its completion settles ra and admits rb.1 in the
	// SAME transition, so a one-root credit hands a stale revision for ra.
	raSpec := jobbatch.Spec{Batch: &jobbatch.BatchSpec{
		Mode: jobbatch.ModeParallel, Notify: jobbatch.NotifyAll,
		Items: []jobbatch.Spec{jobbatch.OneItem(jobbatch.TaskSpec{Kind: "x"})},
	}}
	_, err = r.Submit(ctx, jobbatch.SubmitRequest{Root: "ra", Spec: raSpec})
	require.NoError(t, err)
	_, err = r.Submit(ctx, jobbatch.SubmitRequest{Root: "rb", Spec: jobbatch.OneItem(jobbatch.TaskSpec{Kind: "x"})})
	require.NoError(t, err)
	sa := <-e.starts
	sa.report(jobbatch.Result{State: jobbatch.StateCompleted})
	sb := <-e.starts
	require.Equal(t, "rb.1", string(sb.launch.ID), "ra's completion transition admitted rb's leaf")
	var lastCommitted struct {
		mu  sync.Mutex
		rev uint64
	}
	done := make(chan error, 1)
	go func() {
		done <- r.Handoff(ctx, "ra", func(rev uint64) error {
			lastCommitted.mu.Lock()
			lastCommitted.rev = rev
			lastCommitted.mu.Unlock()
			_, err := resume.CommitHandoff(ctx, conn, resume.Handoff{
				RootID: "ra", Owner: "cas-owner", Host: "cas-host", Runner: "cas-runner",
				ObservedRevision: int64(rev), Now: 50,
			})
			return err
		})
	}()
	require.NoError(t, <-done, "handoff must commit at the revision credited to ra")
	mu.Lock()
	observed := lastRA
	mu.Unlock()
	lastCommitted.mu.Lock()
	handed := lastCommitted.rev
	lastCommitted.mu.Unlock()
	require.EqualValues(t, observed, handed, "the Runner hands the store's credited revision")
	var seq int64
	require.NoError(t, conn.QueryRowContext(ctx,
		`SELECT root_sequence FROM batch_nodes WHERE node_id='ra'`).Scan(&seq))
	mu.Lock()
	want := lastRA + 1
	mu.Unlock()
	require.EqualValues(t, want, seq, "the CAS bumped the credited revision")
	sb.report(jobbatch.Result{State: jobbatch.StateCompleted})
}

// TestHandoffCommitInFlightSurvivesHostClosing (PORT-C2): a frozen root whose
// commit is in flight is NOT cancelled by Close/HostClosing; the handoff
// outcome resolves first, then closing applies.
func TestHandoffCommitInFlightSurvivesHostClosing(t *testing.T) {
	t.Parallel()
	handoffInFlightClosing(t, false)
}

// TestHandoffCommitInFlightSurvivesHostContext: the host context ending is
// the other HostClosing source and is deferred the same way.
func TestHandoffCommitInFlightSurvivesHostContext(t *testing.T) {
	t.Parallel()
	handoffInFlightClosing(t, true)
}

func handoffInFlightClosing(t *testing.T, byHostContext bool) {
	t.Helper()
	ctx := context.Background()
	hostCtx, hostCancel := context.WithCancel(ctx)
	t.Cleanup(hostCancel)
	e := &handoffExec{starts: make(chan handoffStart, 8)}
	closing := make(chan struct{}, 1)
	r, err := jobbatch.NewRunner(hostCtx, jobbatch.RunnerConfig{
		Limits:   jobbatch.Limits{MaxConcurrent: 4, MaxDepth: 8, MaxNodes: 32},
		Executor: e, ControlTimeout: time.Second, RecordRetention: 32,
		CommitHook: func(_ context.Context, tr jobbatch.Transition) error {
			if tr.Event.Type == jobbatch.EventHostClosing {
				closing <- struct{}{}
			}
			return nil
		}, CommitTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	closeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	t.Cleanup(func() { _ = r.Close(closeCtx); cancel() })
	b, err := r.Submit(ctx, jobbatch.SubmitRequest{Root: "hc", Spec: jobbatch.OneItem(jobbatch.TaskSpec{Kind: "x"})})
	require.NoError(t, err)
	st := <-e.starts
	st.report(jobbatch.Result{State: jobbatch.StateCompleted})
	_, err = b.Wait(ctx)
	require.NoError(t, err)
	entered, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- r.Handoff(ctx, "hc", func(uint64) error { entered <- struct{}{}; <-release; return nil })
	}()
	<-entered // the commit is in flight off the owner loop
	closeDone := make(chan error, 1)
	if byHostContext {
		hostCancel()
	} else {
		go func() { closeDone <- r.Close(ctx) }()
	}
	select {
	case <-closing:
		t.Fatal("HostClosing applied while the handoff commit was in flight")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	require.NoError(t, <-done, "the commit outcome is resolved before closing")
	_, err = r.View(ctx, "hc")
	require.ErrorIs(t, err, jobbatch.ErrUnknownNode, "the handed-off root detached")
	if byHostContext {
		go func() { closeDone <- r.Close(ctx) }()
	}
	require.NoError(t, <-closeDone, "closing completes after the commit resolved")
}

// handoffAwaitStart receives the executor's next leaf start, bounded by ctx.
func handoffAwaitStart(t *testing.T, ctx context.Context, e *handoffExec) handoffStart {
	t.Helper()
	select {
	case st := <-e.starts:
		return st
	case <-ctx.Done():
		t.Fatal("the executor never started the expected leaf")
		return handoffStart{}
	}
}

// handoffRunnerConfig builds a quiet runner around e (PORT-C2 handoff lane).
func handoffRunnerConfig(t *testing.T, ctx context.Context, e *handoffExec, limit int, hook func(context.Context, jobbatch.Transition) error) *jobbatch.Runner {
	t.Helper()
	r, err := jobbatch.NewRunner(ctx, jobbatch.RunnerConfig{
		Limits:   jobbatch.Limits{MaxConcurrent: limit, MaxDepth: 8, MaxNodes: 32},
		Executor: e, ControlTimeout: time.Second, RecordRetention: 32,
		CommitHook: hook, CommitTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	closeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	t.Cleanup(func() { _ = r.Close(closeCtx); cancel() })
	return r
}

// handoffAwaitFreeze polls (ticker-bounded, no sleeps) until a handoff of
// SOME root is installed: a probe handoff of an unknown root is refused with
// ErrHandoffBusy once any handoff holds the loop.
func handoffAwaitFreeze(t *testing.T, ctx context.Context, r *jobbatch.Runner) {
	t.Helper()
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		perr := r.Handoff(probeCtx, "zz", func(uint64) error { return nil })
		if errors.Is(perr, jobbatch.ErrHandoffBusy) {
			return
		}
		select {
		case <-ticker.C:
		case <-probeCtx.Done():
			t.Fatal("the handoff freeze never installed")
		}
	}
}

// TestHandoffRefusedWhileLeafAdmittable (PORT-C2, round 4): a root with a
// LIVE attempt and a capacity-blocked Pending leaf still HAS admittable work
// — the handoff refuses with ErrHandoffBusy naming "admittable work" and
// dispatches NO commit; the live attempt keeps the join unquiet.
func TestHandoffRefusedWhileLeafAdmittable(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	e := &handoffExec{starts: make(chan handoffStart, 8)}
	var commitEntered atomic.Bool
	release := make(chan struct{})
	r := handoffRunnerConfig(t, ctx, e, 2, func(context.Context, jobbatch.Transition) error { return nil })
	_, err := r.Submit(ctx, jobbatch.SubmitRequest{Root: "ra", Spec: jobbatch.OneItem(jobbatch.TaskSpec{Kind: "x"})})
	require.NoError(t, err)
	sa := <-e.starts // ra's leaf holds the first slot.
	twoSpec := jobbatch.Spec{Batch: &jobbatch.BatchSpec{
		Mode: jobbatch.ModeParallel, Notify: jobbatch.NotifyAll,
		Items: []jobbatch.Spec{
			jobbatch.OneItem(jobbatch.TaskSpec{Kind: "x"}),
			jobbatch.OneItem(jobbatch.TaskSpec{Kind: "x"}),
		},
	}}
	bb, err := r.Submit(ctx, jobbatch.SubmitRequest{Root: "rb", Spec: twoSpec})
	require.NoError(t, err)
	sb := <-e.starts
	require.Equal(t, "rb.1.1", string(sb.launch.ID), "rb's first leaf holds the second slot")
	// rb.1.2 is Pending only because capacity is full: admittable work.
	hctx, hcancel := context.WithTimeout(ctx, 3*time.Second)
	defer hcancel()
	hdone := make(chan error, 1)
	go func() {
		hdone <- r.Handoff(hctx, "rb", func(uint64) error {
			commitEntered.Store(true) // Recorded at entry, before blocking.
			<-release
			return nil
		})
	}()
	err = <-hdone
	require.ErrorIs(t, err, jobbatch.ErrHandoffBusy, "a capacity-blocked pending leaf refuses the handoff")
	require.Contains(t, err.Error(), "admittable work",
		"the refusal names rb's admittable work, not a dispatch-guard message")
	require.False(t, commitEntered.Load(), "the refusal dispatched no commit")
	// The refusal thawed: rb stays live and settles normally.
	// Settle everything, then release the gated commit callback.
	sa.report(jobbatch.Result{State: jobbatch.StateCompleted})
	sb.report(jobbatch.Result{State: jobbatch.StateCompleted})
	sctx, scancel := context.WithTimeout(ctx, 5*time.Second)
	defer scancel()
	sc := handoffAwaitStart(t, sctx, e)
	require.Equal(t, "rb.2.1", string(sc.launch.ID), "rb's second leaf is admitted normally after the refusal")
	sc.report(jobbatch.Result{State: jobbatch.StateCompleted})
	_, err = bb.Wait(ctx)
	require.NoError(t, err)
	close(release)
	require.False(t, commitEntered.Load(), "no commit ever ran for the refused handoff")
}

// TestHandoffLeavesSiblingsFree (PORT-C2, round 4): while a handoff freezes
// root fa, a sibling root fb is still ADMITTED and its leaf still STARTS —
// the freeze covers only the handing-off root's own nodes.
func TestHandoffLeavesSiblingsFree(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	e := &handoffExec{starts: make(chan handoffStart, 8)}
	r := handoffRunnerConfig(t, ctx, e, 4, func(context.Context, jobbatch.Transition) error { return nil })
	_, err := r.Submit(ctx, jobbatch.SubmitRequest{Root: "fa", Spec: jobbatch.OneItem(jobbatch.TaskSpec{Kind: "x"})})
	require.NoError(t, err)
	sa := <-e.starts
	entered, release := make(chan struct{}), make(chan struct{})
	hctx, hcancel := context.WithTimeout(ctx, 10*time.Second)
	defer hcancel()
	hdone := make(chan error, 1)
	go func() {
		hdone <- r.Handoff(hctx, "fa", func(uint64) error {
			entered <- struct{}{}
			<-release
			return nil
		})
	}()
	handoffAwaitFreeze(t, ctx, r)
	// The sibling leaf must START while fa is frozen.
	bb, err := r.Submit(ctx, jobbatch.SubmitRequest{Root: "fb", Spec: jobbatch.OneItem(jobbatch.TaskSpec{Kind: "x"})})
	require.NoError(t, err, "the sibling root is admitted while fa is frozen")
	sctx, scancel := context.WithTimeout(ctx, 5*time.Second)
	defer scancel()
	sb := handoffAwaitStart(t, sctx, e)
	require.Equal(t, "fb.1", string(sb.launch.ID), "the sibling leaf starts while fa is frozen")
	sb.report(jobbatch.Result{State: jobbatch.StateCompleted})
	_, err = bb.Wait(ctx)
	require.NoError(t, err)
	// The frozen handoff still resolves after the sibling ran.
	sa.report(jobbatch.Result{State: jobbatch.StateCompleted})
	ectx, ecancel := context.WithTimeout(ctx, 5*time.Second)
	defer ecancel()
	select {
	case <-entered:
	case <-ectx.Done():
		t.Fatal("the frozen root's commit was never dispatched")
	}
	close(release)
	require.NoError(t, <-hdone, "the handoff completes after the sibling ran")
	_, err = r.View(ctx, "fa")
	require.ErrorIs(t, err, jobbatch.ErrUnknownNode, "fa detached after the commit")
}

// TestHandoffCloseSkipsDetachedDispose (PORT-C2, round 4): a handed-off
// root's handle may still hold a pending dispose when Close runs; cleanup
// must SKIP detached roots, so Close returns promptly.
func TestHandoffCloseSkipsDetachedDispose(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	release := make(chan struct{})
	defer close(release)
	e := &handoffExec{starts: make(chan handoffStart, 8), disposableFor: "dz.1", disposeRelease: release}
	r := handoffRunnerConfig(t, ctx, e, 4, func(context.Context, jobbatch.Transition) error { return nil })
	b, err := r.Submit(ctx, jobbatch.SubmitRequest{Root: "dz", Spec: jobbatch.OneItem(jobbatch.TaskSpec{Kind: "x"})})
	require.NoError(t, err)
	st := <-e.starts
	st.report(jobbatch.Result{State: jobbatch.StateCompleted})
	_, err = b.Wait(ctx)
	require.NoError(t, err)
	require.NoError(t, r.Handoff(ctx, "dz", func(uint64) error { return nil }),
		"the handoff commits and detaches the root")
	_, err = r.View(ctx, "dz")
	require.ErrorIs(t, err, jobbatch.ErrUnknownNode, "the handed-off root detached")
	cctx, ccancel := context.WithTimeout(ctx, 2*time.Second)
	defer ccancel()
	require.NoError(t, r.Close(cctx), "Close does not wait for the detached root's dispose")
}

// TestHandoffAbandonRetractsCommit (PORT-C2, round 3): a handoff whose caller
// times out enqueues an abandon that thaws the frozen root WITHOUT running
// the queued commit.
func TestHandoffAbandonRetractsCommit(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	e := &handoffExec{starts: make(chan handoffStart, 8)}
	var committed atomic.Bool
	r := handoffRunnerConfig(t, ctx, e, 4, func(context.Context, jobbatch.Transition) error { return nil })
	b, err := r.Submit(ctx, jobbatch.SubmitRequest{Root: "ab", Spec: jobbatch.OneItem(jobbatch.TaskSpec{Kind: "x"})})
	require.NoError(t, err)
	st := <-e.starts
	hctx, hcancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer hcancel()
	hdone := make(chan error, 1)
	go func() { hdone <- r.Handoff(hctx, "ab", func(uint64) error { committed.Store(true); return nil }) }()
	handoffAwaitFreeze(t, ctx, r)
	err = <-hdone
	require.ErrorIs(t, err, context.DeadlineExceeded, "the caller's timeout retracts the handoff")
	st.report(jobbatch.Result{State: jobbatch.StateCompleted})
	s, err := b.Wait(ctx)
	require.NoError(t, err)
	require.Equal(t, jobbatch.StateCompleted, s.State)
	require.False(t, committed.Load(), "the abandoned handoff never ran its queued commit")
	_, err = r.Submit(ctx, jobbatch.SubmitRequest{Root: "ab", Spec: jobbatch.OneItem(jobbatch.TaskSpec{Kind: "x"})})
	require.NotErrorIs(t, err, jobbatch.ErrHandoffBusy, "the thawed root accepts work again")
}

// TestHandoffWaitsOwnPublicationRevision (PORT-C2, round 3): the handoff is
// ordered behind the ROOT'S OWN queued publication — the commit observes the
// POST-drain revision (that transition's sequence), never the pre-drain one;
// the freeze is awaited so the handoff is installed before the gate releases.
func TestHandoffWaitsOwnPublicationRevision(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	e := &handoffExec{starts: make(chan handoffStart, 8)}
	entered, release := make(chan struct{}), make(chan struct{})
	seqs := make(chan uint64, 1)
	var pqTransitions int32
	hook := func(_ context.Context, tr jobbatch.Transition) error {
		for _, s := range tr.SettledRoots {
			if s.Root != "pq" {
				continue
			}
			if atomic.AddInt32(&pqTransitions, 1) == 1 {
				seqs <- uint64(tr.Sequence)
				entered <- struct{}{}
				<-release
			}
		}
		return nil
	}
	r := handoffRunnerConfig(t, ctx, e, 4, hook)
	bb, err := r.Submit(ctx, jobbatch.SubmitRequest{Root: "pq", Spec: jobbatch.OneItem(jobbatch.TaskSpec{Kind: "x"})})
	require.NoError(t, err)
	st := <-e.starts
	st.report(jobbatch.Result{State: jobbatch.StateCompleted})
	<-entered
	revs := make(chan uint64, 1)
	done := make(chan error, 1)
	go func() {
		done <- r.Handoff(ctx, "pq", func(rev uint64) error { revs <- rev; return nil })
	}()
	handoffAwaitFreeze(t, ctx, r)
	close(release)
	_, err = bb.Wait(ctx)
	require.NoError(t, err)
	require.NoError(t, <-done)
	require.EqualValues(t, <-seqs, <-revs, "the commit observed the post-drain sequence of the queued publication")
}

// TestHandoffCommitErrorThawsThenCloses (PORT-C2, round 3): a handoff commit
// that fails with a host-closing intent pending returns the error and THAWS
// the root; the deferred closing applies only after the outcome resolves.
func TestHandoffCommitErrorThawsThenCloses(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	e := &handoffExec{starts: make(chan handoffStart, 8)}
	closing := make(chan struct{}, 1)
	r := handoffRunnerConfig(t, ctx, e, 4, func(_ context.Context, tr jobbatch.Transition) error {
		if tr.Event.Type == jobbatch.EventHostClosing {
			closing <- struct{}{}
		}
		return nil
	})
	b, err := r.Submit(ctx, jobbatch.SubmitRequest{Root: "th", Spec: jobbatch.OneItem(jobbatch.TaskSpec{Kind: "x"})})
	require.NoError(t, err)
	st := <-e.starts
	st.report(jobbatch.Result{State: jobbatch.StateCompleted})
	_, err = b.Wait(ctx)
	require.NoError(t, err)
	boom := errors.New("commit boom")
	entered, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- r.Handoff(ctx, "th", func(uint64) error { entered <- struct{}{}; <-release; return boom })
	}()
	<-entered // the commit is in flight off the owner loop.
	closeCtx, closeCancel := context.WithTimeout(ctx, 5*time.Second)
	defer closeCancel()
	closeDone := make(chan error, 1)
	go func() { closeDone <- r.Close(closeCtx) }()
	close(release)
	require.ErrorIs(t, <-done, boom, "the commit error is returned")
	v, err := r.View(ctx, "th")
	require.NoError(t, err, "the failed commit thawed the root instead of detaching it")
	require.Equal(t, jobbatch.StateCompleted, v.State)
	require.NoError(t, <-closeDone, "the deferred closing applied after the commit resolved")
	select {
	case <-closing:
	default:
		t.Fatal("HostClosing was never applied after the handoff resolved")
	}
}

// TestHandoffRefusesConsumedAnswerAwaitingCapacity (PORT-C2, round 4): a root
// whose only leaf is a PENDING consumed answer latched for resume behind a
// full capacity slot HAS admittable work: the handoff refuses with
// ErrHandoffBusy naming "admittable work" and dispatches NO commit.
func TestHandoffRefusesConsumedAnswerAwaitingCapacity(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	e := &handoffExec{starts: make(chan handoffStart, 8)}
	var commitEntered atomic.Bool
	release := make(chan struct{})
	r := handoffRunnerConfig(t, ctx, e, 1, func(context.Context, jobbatch.Transition) error { return nil })
	bpb, err := r.Submit(ctx, jobbatch.SubmitRequest{Root: "pb", Spec: jobbatch.OneItem(jobbatch.TaskSpec{Kind: "x"})})
	require.NoError(t, err)
	sp := <-e.starts
	require.Equal(t, "pb.1", string(sp.launch.ID))
	park := func(typ jobbatch.EventType) {
		pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		require.NoError(t, r.DeliverParkEvent(pctx, jobbatch.Event{
			Type: typ, Node: "pb.1", Token: sp.launch.Token, Seq: 1,
		}), "park event %s refused", typ)
	}
	// Park the leaf, accept its answer, retire the suspended driver with a
	// stale completion; Y retries as the public wait for the quiescence fence.
	park(jobbatch.EventParkPublished)
	park(jobbatch.EventAnswerAccepted)
	sp.report(jobbatch.Result{State: jobbatch.StateCompleted})
	yctx, ycancel := context.WithTimeout(ctx, 5*time.Second)
	defer ycancel()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		err = r.DeliverParkEvent(yctx, jobbatch.Event{Type: jobbatch.EventParkAcknowledged, Node: "pb.1", Token: sp.launch.Token, Seq: 1})
		if err == nil {
			break
		}
		select {
		case <-ticker.C:
		case <-yctx.Done():
			t.Fatal("the park ack never passed the quiescence fence")
		}
	}
	// pb's unit is released at Y: pa's leaf takes the slot.
	bpa, err := r.Submit(ctx, jobbatch.SubmitRequest{Root: "pa", Spec: jobbatch.OneItem(jobbatch.TaskSpec{Kind: "x"})})
	require.NoError(t, err)
	actx, acancel := context.WithTimeout(ctx, 5*time.Second)
	defer acancel()
	sa := handoffAwaitStart(t, actx, e)
	require.Equal(t, "pa.1", string(sa.launch.ID))
	// Consume pb's answer. DeliverParkEvent(C) is synchronous; with the slot
	// still held the leaf stays Running, latched for resume — the refusal
	// below proves the latch is admittable work.
	park(jobbatch.EventAnswerConsumed)
	// The handoff must refuse: a consumed answer awaiting capacity is work.
	hctx, hcancel := context.WithTimeout(ctx, 5*time.Second)
	defer hcancel()
	hdone := make(chan error, 1)
	go func() {
		hdone <- r.Handoff(hctx, "pb", func(uint64) error {
			commitEntered.Store(true) // Recorded at entry, before blocking.
			<-release
			return nil
		})
	}()
	err = <-hdone
	require.ErrorIs(t, err, jobbatch.ErrHandoffBusy, "a consumed answer awaiting capacity refuses the handoff")
	require.Contains(t, err.Error(), "admittable work", "the refusal names pb's admittable work")
	require.False(t, commitEntered.Load(), "the refusal dispatched no commit")
	// Free the slot: pa settles, then pb's continuation resumes.
	sa.report(jobbatch.Result{State: jobbatch.StateCompleted})
	wctx, wcancel := context.WithTimeout(ctx, 5*time.Second)
	defer wcancel()
	_, err = bpa.Wait(wctx)
	require.NoError(t, err, "pa settles once its leaf completes")
	for {
		v, verr := r.View(wctx, "pb.1")
		if verr == nil && (v.State == jobbatch.StateStarting || v.State == jobbatch.StateRunning) {
			break
		}
		select {
		case <-ticker.C:
		case <-wctx.Done():
			t.Fatal("pb's continuation never resumed after the slot freed")
		}
	}
	sc := handoffAwaitStart(t, wctx, e)
	require.Equal(t, "pb.1", string(sc.launch.ID), "pb's continuation restarted under a new admission")
	sc.report(jobbatch.Result{State: jobbatch.StateCompleted})
	_, err = bpb.Wait(wctx)
	require.NoError(t, err, "pb settles normally after the refusal thawed it")
}
