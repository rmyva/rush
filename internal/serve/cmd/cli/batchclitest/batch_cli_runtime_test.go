package clibatchtest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

// TestBatchCLIStopSubprocessAppliesOnlyNestedLeaf exercises the complete
// cross-process path: the child queues a durable stop and the installed owner
// runtime consumes it through Runner.Stop while sibling executions remain live.
func TestBatchCLIStopSubprocessAppliesOnlyNestedLeaf(t *testing.T) {
	if os.Getenv(batchCLIHelperEnv) == "1" {
		executeBatchCLIHelper()
		return
	}
	ctx := context.Background()
	fixture := seedLiveBatchCLIProcessFixture(t)

	conn, err := db.Connect(ctx, fixture.dir)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.ReleaseConn(conn) })
	// Keep this connection alive until the installed runner has shut down; its
	// commit hook still uses the SQLite connection during cancellation.
	queries := db.New(conn)
	_, err = queries.GetSessionByID(ctx, "batch-cli-owner")
	require.NoError(t, err)

	executor := newBatchCLIStopExecutor()
	profile, err := agent.NewBatchProfileDefault()
	require.NoError(t, err)
	install, err := agent.InstallBatchRuntime(ctx, agent.BatchInstallDeps{
		Host: fixture.host, RunnerID: "r14-test-runner", Profile: profile,
		Registries: agent.NewBatchLeafRegistryStore(), Store: session.NewBatchStore(conn),
		Messages: message.NewService(queries), Executor: executor,
		DiskBindings:  agent.NewDiskProviderRegistry(),
		Limits:        jobbatch.Limits{MaxConcurrent: 8, MaxDepth: 8, MaxNodes: 64},
		CommitTimeout: time.Second, ControlTimeout: time.Second, RecordRetention: 64,
	})
	if install != nil && install.Runner != nil {
		t.Cleanup(func() {
			executor.reportAll(jobbatch.StateCancelled)
			closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			require.NoError(t, install.Runner.Close(closeCtx))
		})
	}
	require.NoError(t, err)

	owner := "batch-cli-owner"
	task := func() jobbatch.Spec {
		payload, marshalErr := json.Marshal(map[string]any{"session_id": owner, "tool": "view", "tool_call_id": "cli-test", "input": json.RawMessage(`{}`)})
		require.NoError(t, marshalErr)
		return jobbatch.Spec{Task: &jobbatch.TaskSpec{Kind: "generic", Payload: payload}}
	}
	spec := jobbatch.Spec{Batch: &jobbatch.BatchSpec{Mode: jobbatch.ModeParallel, Items: []jobbatch.Spec{
		{Batch: &jobbatch.BatchSpec{Mode: jobbatch.ModeParallel, Items: []jobbatch.Spec{task(), task()}}}, task(),
	}}}
	batch, err := install.SubmitCLI(ctx, owner, spec)
	require.NoError(t, err)
	root := string(batch.ID())
	awaitBatchCLIStopStarts(t, install.Runner, 3)

	target := root + ".1.2"
	result := runBatchCLIProcess(t, fixture, []string{"batch", "stop", "--json", "--wait=0", target})
	require.Empty(t, result.Error, result.Output)
	var response struct {
		RequestID string `json:"request_id"`
		State     string `json:"state"`
		RootID    string `json:"root_id"`
		NodeID    string `json:"node_id"`
	}
	require.NoError(t, json.Unmarshal([]byte(result.Output), &response), result.Output)
	require.NotEmpty(t, response.RequestID)
	require.Equal(t, "queued", response.State)
	require.Equal(t, root, response.RootID)
	require.Equal(t, target, response.NodeID)

	batchStore := session.NewBatchStore(conn)
	controlTarget := session.BatchControlTarget{Owner: owner, Host: fixture.host, Root: root, Node: target}
	request, err := batchStore.BatchReadControl(ctx, controlTarget, response.RequestID)
	require.NoError(t, err)
	require.Equal(t, "pending", request.Status)
	require.NoError(t, install.PumpCLIControls(ctx, owner, batch.ID()))
	request, err = batchStore.BatchReadControl(ctx, controlTarget, response.RequestID)
	require.NoError(t, err)
	require.Equal(t, "answered", request.Status)
	require.Equal(t, "accepted", request.AnswerCode)

	snapshot, err := install.Runner.Snapshot(ctx, batch.ID())
	require.NoError(t, err)
	states := make(map[jobbatch.ID]jobbatch.State)
	states[snapshot.Node.ID] = snapshot.Node.State
	for _, node := range snapshot.Descendants {
		states[node.ID] = node.State
	}
	require.Equal(t, jobbatch.StateCancelling, states[jobbatch.ID(target)])
	require.Equal(t, jobbatch.StateRunning, states[jobbatch.ID(root+".1.1")])
	require.Equal(t, jobbatch.StateRunning, states[jobbatch.ID(root+".2")])
	executor.waitStop(t, target)
	require.Equal(t, 1, executor.stopCount(target))
	require.Zero(t, executor.stopCount(root+".1.1"))
	require.Zero(t, executor.stopCount(root+".2"))
}

type batchCLIStopExecutor struct {
	mu          sync.Mutex
	started     map[jobbatch.ID]chan struct{}
	stopped     map[jobbatch.ID]int
	stopCh      map[jobbatch.ID]chan struct{}
	reports     map[jobbatch.ID]func(jobbatch.Result)
	startNotify chan struct{}
	closing     bool
	closeState  jobbatch.State
}

type batchCLIStopExecution struct {
	owner *batchCLIStopExecutor
	id    jobbatch.ID
}

func (e *batchCLIStopExecution) Stop(context.Context) error {
	e.owner.mu.Lock()
	e.owner.stopped[e.id]++
	if ch := e.owner.stopCh[e.id]; ch != nil {
		close(ch)
		delete(e.owner.stopCh, e.id)
	}
	e.owner.mu.Unlock()
	return nil
}

func newBatchCLIStopExecutor() *batchCLIStopExecutor {
	return &batchCLIStopExecutor{started: make(map[jobbatch.ID]chan struct{}), stopped: make(map[jobbatch.ID]int), stopCh: make(map[jobbatch.ID]chan struct{}), reports: make(map[jobbatch.ID]func(jobbatch.Result)), startNotify: make(chan struct{}, 64)}
}

func (e *batchCLIStopExecutor) Start(_ context.Context, launch jobbatch.Launch, report func(jobbatch.Result)) (jobbatch.Execution, error) {
	e.mu.Lock()
	if e.started[launch.ID] != nil {
		e.mu.Unlock()
		return nil, fmt.Errorf("duplicate launch %s", launch.ID)
	}
	e.started[launch.ID] = make(chan struct{})
	close(e.started[launch.ID])
	select {
	case e.startNotify <- struct{}{}:
	default:
	}
	if e.closing {
		state := e.closeState
		e.mu.Unlock()
		report(jobbatch.Result{State: state})
		return &batchCLIStopExecution{owner: e, id: launch.ID}, nil
	}
	e.reports[launch.ID] = report
	e.mu.Unlock()
	return &batchCLIStopExecution{owner: e, id: launch.ID}, nil
}

func (e *batchCLIStopExecutor) stopCount(id string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.stopped[jobbatch.ID(id)]
}

func (e *batchCLIStopExecutor) waitStop(t *testing.T, id string) {
	t.Helper()
	e.mu.Lock()
	key := jobbatch.ID(id)
	if e.stopped[key] > 0 {
		e.mu.Unlock()
		return
	}
	ch := e.stopCh[key]
	if ch == nil {
		ch = make(chan struct{})
		e.stopCh[key] = ch
	}
	e.mu.Unlock()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for Stop(%s)", id)
	}
}

func (e *batchCLIStopExecutor) reportAll(state jobbatch.State) {
	e.mu.Lock()
	e.closing = true
	e.closeState = state
	reports := make([]func(jobbatch.Result), 0, len(e.reports))
	for id, report := range e.reports {
		reports = append(reports, report)
		delete(e.reports, id)
	}
	e.mu.Unlock()
	for _, report := range reports {
		report(jobbatch.Result{State: state})
	}
}

func awaitBatchCLIStopStarts(t *testing.T, runner *jobbatch.Runner, count int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cursor := uint64(1)
	started := make(map[jobbatch.ID]struct{}, count)
	for len(started) < count {
		page, err := runner.Events(ctx, cursor)
		require.NoError(t, err)
		for _, record := range page.Records {
			if record.Type == jobbatch.RecordStarted {
				started[record.Node] = struct{}{}
			}
		}
		cursor = page.Next
	}
}

// subprocess CLI's shared-host probe permits a durable control request.
func seedLiveBatchCLIProcessFixture(t *testing.T) batchCLIAcceptanceFixture {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	conn, err := db.Connect(ctx, dir)
	require.NoError(t, err)
	store := sessionhosts.NewHostStore(conn, dir, os.Getpid(), "batch-cli-runtime-acceptance")
	t.Cleanup(func() {
		if err := store.Close(context.Background()); err != nil {
			t.Errorf("close subprocess fixture store: %v", err)
		}
		if err := db.ReleaseConn(conn); err != nil {
			t.Errorf("release subprocess fixture database: %v", err)
		}
	})
	queries := db.New(conn)
	_, err = queries.CreateSession(ctx, db.CreateSessionParams{ID: "batch-cli-owner", Title: "batch CLI acceptance", Origin: "cli"})
	require.NoError(t, err)
	host, err := store.EnsureHost(ctx)
	require.NoError(t, err)
	return batchCLIAcceptanceFixture{dir: dir, host: host, conn: conn, store: store}
}

// ---- CLIOfflineRoundTrip/CLI/answer refusals, races and gates (real
// subprocesses on the production exit path; fixtures from batch_cli_test.go).

// TestCLIOfflineAnswerRefusalsWriteNothing: stale sequence/token/route
// revision (7), blank / invalid-UTF-8 input and a missing --stdin flag (2),
// and a foreign/unreached question (4, without existence disclosure). Every
// refusal writes NOTHING (full row fingerprint unchanged).
func TestCLIOfflineAnswerRefusalsWriteNothing(t *testing.T) {
	f := batchAnswerSeeded(t)
	base := batchAnswerArgs(f.fixture.root, f.node, 1)
	cases := []struct {
		name   string
		stdin  string
		args   []string
		code   int
		needle string
	}{
		{"stale sequence", "yes\n", withArg(base, baseIndexSeq, "2"), 7, ""},
		{"stale token", "yes\n", withArg(base, baseIndexToken, "9"), 7, ""},
		{"stale route revision", "yes\n", withArg(base, baseIndexRevision, "2"), 7, ""},
		{"blank answer", "\n\n", base, 2, "malformed_input"},
		{"invalid utf-8 answer", "\xff\xfe", base, 2, "malformed_input"},
		{"missing --stdin flag", "yes\n", base[:len(base)-1], 2, "--stdin is required"},
		{"foreign unknown question", "yes\n", batchAnswerArgs("no-such-root", "no-such-node", 1), 4, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := batchCLIRowFingerprint(t, f.fixture.conn)
			run := runBatchAnswerProcess(t, f.fixture.dir, tc.stdin, tc.args...)
			require.Equal(t, tc.code, run.code, "stdout: %s stderr: %s", run.stdout, run.stderr)
			if tc.needle != "" {
				require.Contains(t, run.stdout+run.stderr, tc.needle)
			}
			require.Equal(t, before, batchCLIRowFingerprint(t, f.fixture.conn), "the refusal must write nothing")
			if tc.code == 4 {
				require.NotContains(t, run.stdout+run.stderr, f.fixture.root, "no existence disclosure")
				require.NotContains(t, run.stdout+run.stderr, "batch-cli-owner", "no existence disclosure")
			}
		})
	}
}

// TestCLIOfflineAnswerMarkerChildMismatchIsUnavailable: a persisted marker
// whose child differs from the question row's child is no source of depth:
// exit 8 unavailable and nothing is written.
func TestCLIOfflineAnswerMarkerChildMismatchIsUnavailable(t *testing.T) {
	f := batchAnswerSeeded(t)
	res, err := f.fixture.conn.ExecContext(context.Background(),
		`UPDATE session_notices SET text = replace(text, 'child=batch-cli-owner]', 'child=another-child]') WHERE kind='child_question'`)
	require.NoError(t, err)
	changed, err := res.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(1), changed, "the seeded marker must be the one rewritten")
	before := batchCLIRowFingerprint(t, f.fixture.conn)
	run := runBatchAnswerProcess(t, f.fixture.dir, "yes\n", batchAnswerArgs(f.fixture.root, f.node, 1)...)
	require.Equal(t, 8, run.code, "stdout: %s stderr: %s", run.stdout, run.stderr)
	require.Contains(t, run.stdout+run.stderr, "unavailable")
	require.Equal(t, before, batchCLIRowFingerprint(t, f.fixture.conn), "the refusal must write nothing")
}

// batchAnswerArgs flag slots: [batch answer root node --token T --sequence S --route-revision R --stdin]
const (
	baseIndexToken    = 5
	baseIndexSeq      = 7
	baseIndexRevision = 9
)

func withArg(args []string, index int, value string) []string {
	out := append([]string(nil), args...)
	out[index] = value
	return out
}

// TestCLIOfflineAnswerDeniesForeignAndReassignedPrincipal: a question routed
// to ANOTHER human principal (exit 3) and a question reassigned away from
// the operator by a real resume.ForwardQuestion (exit 3). Both write nothing.
func TestCLIOfflineAnswerDeniesForeignAndReassignedPrincipal(t *testing.T) {
	ctx := context.Background()

	t.Run("different human principal", func(t *testing.T) {
		fx := seedBatchCLIAcceptance(t)
		node := fx.root + ".1"
		seedBatchAnswerQuestion(t, fx, node, 1, resume.RoutePrincipal{Kind: "human", ID: "someone-else"})
		before := batchCLIRowFingerprint(t, fx.conn)
		run := runBatchAnswerProcess(t, fx.dir, "yes\n", batchAnswerArgs(fx.root, node, 1)...)
		require.Equal(t, 3, run.code, "stdout: %s stderr: %s", run.stdout, run.stderr)
		require.Contains(t, run.stdout+run.stderr, "denied")
		require.Equal(t, before, batchCLIRowFingerprint(t, fx.conn))
	})

	t.Run("reassigned route", func(t *testing.T) {
		fx := seedBatchCLIAcceptance(t)
		node := fx.root + ".1"
		// The question is initially routed to the owner SESSION, then
		// forwarded to its parent: the operator is never the route
		// principal after the reassignment.
		seedBatchAnswerQuestion(t, fx, node, 1, resume.RoutePrincipal{Kind: "session", ID: "batch-cli-owner"})
		// Reassign through the real forward CAS: parent session rows first.
		_, err := fx.conn.ExecContext(ctx, `UPDATE sessions SET parent_session_id='batch-cli-owner-parent' WHERE id='batch-cli-owner'`)
		require.NoError(t, err)
		_, err = fx.conn.ExecContext(ctx, `INSERT INTO sessions (id, parent_session_id, title, workspace_root, updated_at, created_at)
			VALUES ('batch-cli-owner-parent', NULL, 'batch cli owner parent', (SELECT workspace_root FROM sessions WHERE id='batch-cli-owner'), 1, 1)`)
		require.NoError(t, err)
		err = resume.ForwardQuestion(ctx, fx.conn, resume.RouteAssignment{
			Ref: resume.QuestionRef{RootID: fx.root, NodeID: node, Token: 1, Sequence: 1}, ExpectedRevision: 1,
			Assignee:     resume.RoutePrincipal{Kind: "session", ID: "batch-cli-owner-parent"},
			EndpointKind: resume.EndpointParentBatch, Reason: "delegate", At: 150,
		}, resume.RoutePrincipal{Kind: "session", ID: "batch-cli-owner"})
		require.NoError(t, err)
		before := batchCLIRowFingerprint(t, fx.conn)
		// The reassignment bumped the route revision to 2; the operator
		// answers against the OBSERVED revision and is denied on identity.
		run := runBatchAnswerProcess(t, fx.dir, "yes\n", withArg(batchAnswerArgs(fx.root, node, 1), baseIndexRevision, "2")...)
		require.Equal(t, 3, run.code, "stdout: %s stderr: %s", run.stdout, run.stderr)
		require.Equal(t, before, batchCLIRowFingerprint(t, fx.conn))
	})
}

// TestCLIOfflineAnswerRacesAndReplay: equal-byte race (both subprocesses
// exit 0, ONE receipt row, exactly one non-replayed) vs different-byte race
// (one winner, the loser exits 7 conflict); an identical retry after the
// winning commit returns the ORIGINAL receipt with replayed=true.
func TestCLIOfflineAnswerRacesAndReplay(t *testing.T) {
	t.Run("equal bytes race", func(t *testing.T) {
		f := batchAnswerSeeded(t)
		args := batchAnswerArgs(f.fixture.root, f.node, 1)
		results := make([]batchAnswerRun, 2)
		var wg sync.WaitGroup
		for i := range results {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				results[i] = runBatchAnswerProcess(t, f.fixture.dir, "yes\n", args...)
			}(i)
		}
		wg.Wait()
		fresh := 0
		for _, run := range results {
			require.Equal(t, 0, run.code, "stdout: %s stderr: %s", run.stdout, run.stderr)
			if strings.Contains(run.stdout, "replayed=false") {
				fresh++
			}
		}
		require.Equal(t, 1, fresh, "exactly one fresh receipt; other: %s %s", results[0].stdout, results[1].stdout)
		require.Equal(t, int64(1), countQuery(t, f.fixture.conn, `SELECT count(*) FROM batch_answers WHERE root_id=?`, f.fixture.root))
	})

	t.Run("different bytes race", func(t *testing.T) {
		f := batchAnswerSeeded(t)
		args := batchAnswerArgs(f.fixture.root, f.node, 1)
		results := make([]batchAnswerRun, 2)
		var wg sync.WaitGroup
		payloads := []string{"first-bytes\n", "second-bytes\n"}
		for i, payload := range payloads {
			wg.Add(1)
			go func(i int, payload string) {
				defer wg.Done()
				results[i] = runBatchAnswerProcess(t, f.fixture.dir, payload, args...)
			}(i, payload)
		}
		wg.Wait()
		codes := []int{results[0].code, results[1].code}
		require.ElementsMatch(t, []int{0, 7}, codes, "stdout A: %s stdout B: %s", results[0].stdout, results[1].stdout)
		require.Equal(t, int64(1), countQuery(t, f.fixture.conn, `SELECT count(*) FROM batch_answers WHERE root_id=?`, f.fixture.root))
		var text string
		require.NoError(t, f.fixture.conn.QueryRowContext(context.Background(),
			`SELECT answer_text FROM batch_answers WHERE root_id=?`, f.fixture.root).Scan(&text))
		// Which process wins is the scheduler's choice: the stored bytes must
		// be exactly those of the process that exited 0.
		winner := 0
		if results[1].code == 0 {
			winner = 1
		}
		require.Equal(t, payloads[winner], text, "results A: %v B: %v", results[0], results[1])
	})

	t.Run("identical retry returns original receipt", func(t *testing.T) {
		f := batchAnswerSeeded(t)
		args := batchAnswerArgs(f.fixture.root, f.node, 1)
		first := runBatchAnswerProcess(t, f.fixture.dir, "yes\n", args...)
		require.Equal(t, 0, first.code, first.stdout+first.stderr)
		// "Kill after commit": the first process is gone; its committed
		// receipt stays. An identical retry from a NEW process replays it.
		second := runBatchAnswerProcess(t, f.fixture.dir, "yes\n", args...)
		require.Equal(t, 0, second.code, second.stdout+second.stderr)
		require.Contains(t, second.stdout, "replayed=true")
		firstAcceptedAt, secondAcceptedAt := receiptField(t, first.stdout, "accepted_at"), receiptField(t, second.stdout, "accepted_at")
		require.Equal(t, firstAcceptedAt, secondAcceptedAt, "the ORIGINAL receipt is returned")
		require.Equal(t, receiptField(t, first.stdout, "accepted_revision"), receiptField(t, second.stdout, "accepted_revision"))
		require.Equal(t, int64(1), countQuery(t, f.fixture.conn, `SELECT count(*) FROM batch_answers WHERE root_id=?`, f.fixture.root))
	})
}

func receiptField(t *testing.T, stdout, field string) string {
	t.Helper()
	for _, token := range strings.Fields(stdout) {
		if v, ok := strings.CutPrefix(token, field+"="); ok {
			return v
		}
	}
	t.Fatalf("no %s in %q", field, stdout)
	return ""
}

// TestCLIOfflineAnswerOversizeBoundedRead proves the limit+1 bounded read:
// a stdin file far larger than resume.MaxAnswerBytes is refused with exit 2
// and the child consumed AT MOST MaxAnswerBytes+1 bytes of it (the shared
// OS file offset survives the child process).
func TestCLIOfflineAnswerOversizeBoundedRead(t *testing.T) {
	f := batchAnswerSeeded(t)
	path := filepath.Join(t.TempDir(), "answer.bin")
	big := bytes.Repeat([]byte("a"), resume.MaxAnswerBytes+1024)
	require.NoError(t, os.WriteFile(path, big, 0o600))
	file, err := os.Open(path)
	require.NoError(t, err)
	defer file.Close()
	before := batchCLIRowFingerprint(t, f.fixture.conn)
	run := runBatchAnswerProcessEnv(t, f.fixture.dir, "", file, "", batchAnswerArgs(f.fixture.root, f.node, 1)...)
	require.Equal(t, 2, run.code, "stdout: %s stderr: %s", run.stdout, run.stderr)
	offset, err := file.Seek(0, io.SeekCurrent)
	require.NoError(t, err)
	require.Equal(t, int64(resume.MaxAnswerBytes+1), offset, "the child must read at most limit+1 bytes")
	require.Equal(t, before, batchCLIRowFingerprint(t, f.fixture.conn), "oversize writes nothing")
}

// TestCLIOfflineAnswerWrongPasswordRefusedByGate: on locked settings a
// wrong supplied --password is refused by the EXISTING root pre-run gate
// (untouched), nothing is written, and the lock itself is unchanged. The
// same locked settings WITHOUT a password do not block the answer.
func TestCLIOfflineAnswerWrongPasswordRefusedByGate(t *testing.T) {
	f := batchAnswerSeeded(t)
	lockPath := filepath.Join(t.TempDir(), "rush.json")
	lockBytes := []byte(`{"sync_rev":"` + config.HashPassword("known-password") + `"}`)
	require.NoError(t, os.WriteFile(lockPath, lockBytes, 0o600))
	before := batchCLIRowFingerprint(t, f.fixture.conn)

	args := append(batchAnswerArgs(f.fixture.root, f.node, 1), "--password", "wrong-password")
	run := runBatchAnswerProcessLockedAt(t, f.fixture.dir, "yes\n", lockPath, args...)
	require.NotEqual(t, 0, run.code, "stdout: %s stderr: %s", run.stdout, run.stderr)
	require.Contains(t, strings.ToLower(run.stdout+run.stderr), "wrong password")
	got, err := os.ReadFile(lockPath)
	require.NoError(t, err)
	require.Equal(t, string(lockBytes), string(got), "the gate/lock file is untouched")
	require.Equal(t, before, batchCLIRowFingerprint(t, f.fixture.conn), "the refused answer writes nothing")

	accept := runBatchAnswerProcessLockedAt(t, f.fixture.dir, "yes\n", lockPath, batchAnswerArgs(f.fixture.root, f.node, 1)...)
	require.Equal(t, 0, accept.code, "an answer WITHOUT a password is not blocked by the lock: %s %s", accept.stdout, accept.stderr)
	require.Contains(t, accept.stdout, "replayed=false")
}

// TestBatchResumeAbsentFromDefaultBatchTree pins that the default batch
// command tree carries no resume subcommand (LOCAL-Q-D stays dormant).
func TestBatchResumeAbsentFromDefaultBatchTree(t *testing.T) {
	root := cli.NewRootCmd()
	var batch *cobra.Command
	for _, c := range root.Commands() {
		if c.Name() == "batch" {
			batch = c
		}
	}
	require.NotNil(t, batch)
	if found, _, err := batch.Find([]string{"resume"}); err == nil && found != nil && found.Name() == "resume" {
		t.Fatal("resume must not be registered under the default batch command")
	}
	names := make([]string, 0)
	for _, c := range batch.Commands() {
		names = append(names, c.Name())
	}
	require.NotContains(t, names, "resume")
	require.ElementsMatch(t, []string{"run", "show", "add", "stop", "validate"}, names)
}
