package appbatch

// Durable pause tests over the real installed Runner and store: the fixture
// executor parks its leaf through the production sequence (publish, P, report,
// Y), and the waiting host hands the paused root off.

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/batchdispatch"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	childstate "github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent/state"
	"github.com/PHPCraftdream/rush/internal/session/batch/portable"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

type pauseScript uint8

const (
	pauseHold pauseScript = iota // running until the test acts
	pauseAsk                     // park on a question
	pauseDone                    // complete at once
)

// pauseExec runs one scripted leaf per node. A resumed Start consumes the
// accepted answer, then completes, or asks once more when again is set.
type pauseExec struct {
	t    *testing.T
	host *localHost
	op   resume.RoutePrincipal

	mu       sync.Mutex
	scripts  map[jobbatch.ID]pauseScript
	again    map[jobbatch.ID]bool
	launches map[jobbatch.ID]jobbatch.Launch
	reports  map[jobbatch.ID]func(jobbatch.Result)
	seqs     []uint64      // published question sequences
	askedAt  int64         // question CreatedAt; an old one is past its TTL
	timeout  time.Duration // item deadline of submitted leaves
	block    func()        // consumed by the next ReadOutput
	asks     sync.WaitGroup
}

type pauseExecution struct {
	exec   *pauseExec
	report func(jobbatch.Result)
}

func (e pauseExecution) Stop(context.Context) error {
	e.report(jobbatch.Result{State: jobbatch.StateInterrupted})
	return nil
}

func (e pauseExecution) ReadOutput(context.Context, uint64) (jobbatch.OutputChunk, error) {
	e.exec.mu.Lock()
	block := e.exec.block
	e.exec.block = nil
	e.exec.mu.Unlock()
	if block != nil {
		block()
	}
	return jobbatch.OutputChunk{Data: []byte("out"), Next: 3, EOF: true}, nil
}

func (e *pauseExec) Start(ctx context.Context, l jobbatch.Launch, report func(jobbatch.Result)) (jobbatch.Execution, error) {
	root, _, _ := strings.Cut(string(l.ID), ".")
	probe := childagent.ResumeRef{Owner: "owner", Root: root, Node: string(l.ID)}
	reg := e.host.install.ParkResumeRegistry()
	entry, verdict := reg.Resolve(probe, l.Token)
	e.mu.Lock()
	script, again := e.scripts[l.ID], e.again[l.ID]
	e.launches[l.ID], e.reports[l.ID] = l, report
	e.mu.Unlock()
	switch verdict {
	case childagent.ResumeUse:
		store := sessionbatch.NewBatchStore(e.host.conn)
		messages := message.NewService(db.New(e.host.conn))
		consume := func(ctx context.Context, owner, child string, ref resume.QuestionRef, rev int64, params message.CreateMessageParams) (message.Message, bool, error) {
			return store.BatchConsumeChildAnswer(ctx, messages, owner, child, ref, rev, params)
		}
		if err := childstate.ConsumeResumedAnswer(ctx, reg, nil, consume, entry, probe); err != nil {
			return nil, err
		}
		script = pauseDone
		if again {
			script = pauseAsk
		}
	case childagent.ResumeForeign, childagent.ResumeStale:
		return nil, fmt.Errorf("pause fixture: resume refused (%d)", verdict)
	}
	switch script {
	case pauseAsk:
		e.ask(l.ID)
	case pauseDone:
		report(jobbatch.Result{State: jobbatch.StateCompleted, Summary: "done"})
	}
	return pauseExecution{exec: e, report: report}, nil
}

// retry repeats fn until the Runner and store accept it.
func (e *pauseExec) retry(step string, fn func() error) bool {
	deadline := time.Now().Add(10 * time.Second)
	for {
		err := fn()
		if err == nil {
			return true
		}
		if time.Now().After(deadline) {
			e.t.Errorf("pause fixture: %s: %v", step, err)
			return false
		}
		time.Sleep(time.Millisecond)
	}
}

// ask parks one started leaf asynchronously: the Y barrier needs Start returned.
func (e *pauseExec) ask(node jobbatch.ID) {
	e.mu.Lock()
	l, report := e.launches[node], e.reports[node]
	e.mu.Unlock()
	e.asks.Add(1)
	go func() {
		defer e.asks.Done()
		ctx := context.Background()
		conn := e.host.conn
		root, _, _ := strings.Cut(string(node), ".")
		host, runner := e.host.install.BatchIdentity()
		store := sessionbatch.NewBatchStore(conn)
		call := fmt.Sprintf("ask-%d", l.Token)
		parts := `[{"type":"tool_call","data":{"id":"` + call + `","name":"ask_question","input":"{}","provider_executed":false,"finished":true}}]`
		if !e.retry("message", func() error {
			_, err := db.New(conn).CreateMessage(ctx, db.CreateMessageParams{ID: call, SessionID: "child", Role: "assistant", Parts: parts})
			return err
		}) || !e.retry("bind child", func() error {
			return store.BatchBindChildSession(ctx, "owner", host, runner, root, string(node), l.Token, "child")
		}) {
			return
		}
		next, err := store.BatchNextQuestionSequence(ctx, "owner", root, string(node), int64(l.Token), 1, "child")
		if err != nil {
			e.t.Errorf("pause fixture: next sequence: %v", err)
			return
		}
		published, err := resume.Publish(ctx, conn, resume.Ask{
			RootID: root, NodeID: string(node), OwnerSessionID: "owner", Token: int64(l.Token),
			AttemptOrdinal: 1, ChildSessionID: "child", AssistantMessageID: call,
			ToolCallID: call, QuestionText: "which port?", RouteRevision: 7,
			RoutePrincipalKind: e.op.Kind, RoutePrincipalID: e.op.ID, RouteReason: "local test",
			EndpointKind: "invoking_process", EndpointID: e.op.ID, CreatedAt: e.askedAt,
		})
		if err != nil {
			e.t.Errorf("pause fixture: publish: %v", err)
			return
		}
		seq := uint64(published.Ref.Sequence)
		if seq != uint64(next) {
			e.t.Errorf("pause fixture: published sequence %d, announced %d", seq, next)
		}
		park := e.host.install.ParkResumePort()
		event := func(kind jobbatch.EventType) func() error {
			return func() error {
				return park.DeliverParkEvent(ctx, jobbatch.Event{Type: kind, Node: node, Token: l.Token, Seq: seq})
			}
		}
		if !e.retry("park published", event(jobbatch.EventParkPublished)) {
			return
		}
		report(jobbatch.Result{State: jobbatch.StateCompleted})
		if !e.retry("park acknowledged", event(jobbatch.EventParkAcknowledged)) {
			return
		}
		e.mu.Lock()
		e.seqs = append(e.seqs, seq)
		e.mu.Unlock()
	}()
}

// awaitParked waits for n finished park sequences.
func (e *pauseExec) awaitParked(n int) {
	e.t.Helper()
	require.Eventually(e.t, func() bool {
		e.mu.Lock()
		defer e.mu.Unlock()
		return len(e.seqs) >= n
	}, 15*time.Second, time.Millisecond, "the leaf parks")
}

// awaitLaunched waits until the Runner dispatched node.
func (e *pauseExec) awaitLaunched(node jobbatch.ID) {
	e.t.Helper()
	require.Eventually(e.t, func() bool {
		e.mu.Lock()
		defer e.mu.Unlock()
		return e.reports[node] != nil
	}, 10*time.Second, time.Millisecond, "the leaf starts")
}

func (e *pauseExec) settle() {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, report := range e.reports {
		report(jobbatch.Result{State: jobbatch.StateInterrupted})
	}
}

func newPauseHost(t *testing.T, dir string) (*localHost, *pauseExec) {
	t.Helper()
	op, err := LocalOperatorPrincipalChecked()
	require.NoError(t, err)
	exec := &pauseExec{
		t: t, op: op, askedAt: 20,
		scripts: map[jobbatch.ID]pauseScript{}, again: map[jobbatch.ID]bool{},
		launches: map[jobbatch.ID]jobbatch.Launch{}, reports: map[jobbatch.ID]func(jobbatch.Result){},
	}
	host := newLocalHostExec(t, dir, "owner", "reg-1", exec, exec.settle)
	exec.host = host
	t.Cleanup(exec.asks.Wait)
	return host, exec
}

// seedPauseSessions writes the sessions and contracts an attach validates.
func seedPauseSessions(t *testing.T, dir string) *coresession.RoleContract {
	t.Helper()
	ctx := t.Context()
	conn := openSeedDB(t, dir)
	q := db.New(conn)
	for _, id := range []string{"owner", "child"} {
		_, err := q.CreateSession(ctx, db.CreateSessionParams{ID: id, Title: id})
		require.NoError(t, err)
	}
	_, err := conn.ExecContext(ctx, "UPDATE sessions SET parent_session_id = 'owner' WHERE id = 'child'")
	require.NoError(t, err)
	role := localRole(t, "coder")
	sessions := coresession.NewService(q, conn)
	require.NoError(t, sessions.(coresession.SessionRoleContractStore).BindSessionRoleContract(ctx, "owner", role.Clone()))
	require.NoError(t, sessions.(coresession.SessionRootRoleContractStore).BindRootRoleContract(ctx, "owner", "logical-1", role.Clone()))
	_, err = conn.ExecContext(ctx, "INSERT INTO session_agent_depth(session_id, remaining_depth) VALUES ('owner', 3)")
	require.NoError(t, err)
	return role
}

// setScript sets what node does when this host starts it.
func (e *pauseExec) setScript(node jobbatch.ID, script pauseScript) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.scripts[node] = script
}

// launched reports whether this host ever started node.
func (e *pauseExec) launched(node jobbatch.ID) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.reports[node] != nil
}

// pauseItem is one leaf; a named one carries a logic definition.
type pauseItem struct {
	script     pauseScript
	name, cond string
	needs      []string
}

// submitPauseRoot submits one stamped parallel root.
func submitPauseRoot(t *testing.T, host *localHost, exec *pauseExec, root string, role *coresession.RoleContract, scripts ...pauseScript) {
	t.Helper()
	leaves := make([]pauseItem, len(scripts))
	for i, script := range scripts {
		leaves[i] = pauseItem{script: script}
	}
	submitPauseBatch(t, host, exec, root, role, jobbatch.ModeParallel, true, leaves...)
}

// submitPauseBatch submits one root and registers it with the CLI owner, as
// the submit does; only a durable one is stamped.
func submitPauseBatch(t *testing.T, host *localHost, exec *pauseExec, root string, role *coresession.RoleContract,
	mode jobbatch.Mode, durable bool, leaves ...pauseItem,
) {
	t.Helper()
	items := make([]jobbatch.Spec, 0, len(leaves))
	exec.mu.Lock()
	for i, leaf := range leaves {
		exec.scripts[jobbatch.ID(fmt.Sprintf("%s.%d", root, i+1))] = leaf.script
		payload, err := json.Marshal(batchexec.LeafPayload{
			Tool: "view", ToolCallID: fmt.Sprintf("call-%d", i+1), SessionID: "owner",
			Input: json.RawMessage(`{"path":"x"}`), RegistryID: "reg-1",
			Policy:        &batchexec.PolicyContext{RegistryID: "reg-1", RoleContract: role.Clone(), RestrictedToolset: "reg-1"},
			QuestionRoute: true,
		})
		require.NoError(t, err)
		spec := jobbatch.Spec{Task: &jobbatch.TaskSpec{}}
		if leaf.name != "" {
			spec, err = jobbatch.LogicLeaf(leaf.name, leaf.cond, leaf.needs...)
			require.NoError(t, err)
		}
		spec.Task.Kind, spec.Task.Payload = batchdispatch.KindGeneric, payload
		spec.Task.Timeout = exec.timeout
		items = append(items, spec)
	}
	exec.mu.Unlock()
	req := jobbatch.SubmitRequest{
		Root: jobbatch.ID(root), Ref: "batch-cli:" + root,
		Spec: jobbatch.Spec{Batch: &jobbatch.BatchSpec{Mode: mode, Notify: jobbatch.NotifyAll, Items: items}},
	}
	if durable {
		scopeKey, err := durableScopeKey(host.dir)
		require.NoError(t, err)
		req.Stamp = &jobbatch.AdmissionStamp{
			EndpointKind: jobbatch.StampEndpointInvokingProcess, PrincipalKind: exec.op.Kind,
			PrincipalID: exec.op.ID, ScopeKey: scopeKey,
			ProfileVersion: jobbatch.StampProfileVersionV1, CreatedAt: 42,
		}
	}
	batch, err := host.install.Runner.Submit(t.Context(), req)
	require.NoError(t, err)
	require.NoError(t, host.install.AttachCLIRoot(t.Context(), "owner", batch))
}

type pauseOutcome struct {
	stored db.BatchNode
	paused *LocalResumeResult
	err    error
}

func startPauseWait(t *testing.T, ctx context.Context, host *localHost, root string) <-chan pauseOutcome {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	out := make(chan pauseOutcome, 1)
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		stored, paused, err := BatchWaitDurable(host.cli, ctx, "owner", root)
		out <- pauseOutcome{stored, paused, err}
	}()
	t.Cleanup(func() { cancel(); <-exited })
	return out
}

func receivePause(t *testing.T, ch <-chan pauseOutcome) pauseOutcome {
	t.Helper()
	select {
	case out := <-ch:
		return out
	case <-time.After(20 * time.Second):
		t.Fatal("the durable wait did not return")
		return pauseOutcome{}
	}
}

// requireStillWaiting spans several pause polls.
func requireStillWaiting(t *testing.T, ch <-chan pauseOutcome) {
	t.Helper()
	select {
	case out := <-ch:
		t.Fatalf("the wait returned early: %+v %v", out.paused, out.err)
	case <-time.After(3 * batchPausePollInterval):
	}
}

func requireHandedOff(t *testing.T, host *localHost, root string, epoch int64) {
	t.Helper()
	claim, got := localAdoptionRow(t, host.conn, root)
	require.Equal(t, resume.PortableOwner, claim)
	require.Equal(t, epoch, got)
	_, err := host.install.Runner.View(t.Context(), jobbatch.ID(root))
	require.ErrorIs(t, err, jobbatch.ErrUnknownNode)
}

func requireNotHandedOff(t *testing.T, host *localHost, root string) {
	t.Helper()
	_, err := resume.GetAdoption(t.Context(), host.conn, root)
	require.ErrorIs(t, err, resume.ErrUnknownAdoption)
}

func acceptPauseAnswer(t *testing.T, dir string, q LocalQuestion, op resume.RoutePrincipal) error {
	t.Helper()
	conn := openSeedDB(t, dir)
	var token, seq int64
	if err := conn.QueryRowContext(t.Context(),
		`SELECT logical_token, question_seq FROM batch_questions WHERE root_id = ? AND node_id = ? AND phase = 'waiting_for_answer'`,
		q.RootID, q.NodeID).Scan(&token, &seq); err != nil {
		return err
	}
	_, err := resume.Accept(t.Context(), conn, resume.AnswerInput{
		Ref:  resume.QuestionRef{RootID: q.RootID, NodeID: q.NodeID, Token: token, Sequence: seq},
		Text: "8080", ActorSessionID: op.ID, ActorKind: op.Kind,
		RouteRevision: 7, AcceptedRevision: 1, AcceptedAt: 100,
	})
	return err
}

func TestDurableWaitPausesAndHandsOff(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	role := seedPauseSessions(t, dir)
	host, exec := newPauseHost(t, dir)
	submitPauseRoot(t, host, exec, "p1", role, pauseAsk)
	out := receivePause(t, startPauseWait(t, t.Context(), host, "p1"))
	require.NoError(t, out.err)
	require.NotNil(t, out.paused)
	require.Equal(t, LocalResumePaused, out.paused.Outcome)
	require.Equal(t, jobbatch.StateRunning, out.paused.State)
	require.False(t, out.paused.Answered)
	require.Len(t, out.paused.Questions, 1)
	require.True(t, out.paused.Questions[0].Actionable)
	require.Equal(t, "p1.1", out.paused.Questions[0].NodeID)
	requireHandedOff(t, host, "p1", 1)
}

func TestDurableWaitCompletesWithoutQuestion(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	role := seedPauseSessions(t, dir)
	host, exec := newPauseHost(t, dir)
	submitPauseRoot(t, host, exec, "p1", role, pauseDone)
	out := receivePause(t, startPauseWait(t, t.Context(), host, "p1"))
	require.NoError(t, out.err)
	require.Nil(t, out.paused)
	require.Equal(t, string(jobbatch.StateCompleted), out.stored.State)
	requireNotHandedOff(t, host, "p1")
}

func TestDurableWaitKeepsRootWhileSiblingRuns(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	role := seedPauseSessions(t, dir)
	host, exec := newPauseHost(t, dir)
	submitPauseRoot(t, host, exec, "p1", role, pauseAsk, pauseHold)
	exec.awaitParked(1)
	require.Eventually(t, func() bool {
		_, err := host.install.Runner.Output(context.Background(), "p1.2", 0)
		return err == nil
	}, 10*time.Second, time.Millisecond, "the sibling runs")
	wait := startPauseWait(t, t.Context(), host, "p1")
	// The root is never frozen: a frozen root refuses the sibling's Output.
	require.Never(t, func() bool {
		_, err := host.install.Runner.Output(t.Context(), "p1.2", 0)
		return err != nil
	}, 3*batchPausePollInterval, 5*time.Millisecond)
	requireStillWaiting(t, wait)
	requireNotHandedOff(t, host, "p1")

	exec.mu.Lock()
	report := exec.reports["p1.2"]
	exec.mu.Unlock()
	report(jobbatch.Result{State: jobbatch.StateCompleted})
	out := receivePause(t, wait)
	require.NoError(t, out.err)
	require.NotNil(t, out.paused)
	require.Equal(t, "out", out.paused.Outputs["p1.2"], "read before the Runner dropped the root")
	requireHandedOff(t, host, "p1", 1)
}

func TestDurableWaitRetriesBusyHandoff(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	role := seedPauseSessions(t, dir)
	host, exec := newPauseHost(t, dir)
	submitPauseRoot(t, host, exec, "p1", role, pauseHold, pauseDone)
	require.Eventually(t, func() bool {
		view, err := host.install.Runner.View(context.Background(), "p1.2")
		return err == nil && view.State == jobbatch.StateCompleted
	}, 10*time.Second, time.Millisecond)

	entered, release := make(chan struct{}), make(chan struct{})
	exec.mu.Lock()
	exec.block = func() { close(entered); <-release }
	exec.mu.Unlock()
	pinned := make(chan error, 1)
	go func() {
		_, err := host.install.Runner.Output(context.Background(), "p1.2", 0)
		pinned <- err
	}()
	<-entered
	var released sync.Once
	unpin := func() { released.Do(func() { close(release) }) }
	t.Cleanup(unpin)

	var attempts atomic.Int32
	restore := setLocalAttachTestHook(dir, "p1", func(stage string) error {
		if stage == "pause_before_handoff" {
			attempts.Add(1)
		}
		return nil
	})
	t.Cleanup(restore)
	exec.awaitLaunched("p1.1")
	exec.ask("p1.1")
	exec.awaitParked(1)
	wait := startPauseWait(t, t.Context(), host, "p1")
	require.Eventually(t, func() bool { return attempts.Load() >= 2 }, 10*time.Second, 5*time.Millisecond,
		"a busy handoff is retried")
	requireNotHandedOff(t, host, "p1")
	unpin()
	require.NoError(t, <-pinned)
	out := receivePause(t, wait)
	require.NoError(t, out.err)
	require.NotNil(t, out.paused)
	requireHandedOff(t, host, "p1", 1)
}

func TestDurableWaitAnswerBeforeHandoffIsKept(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	role := seedPauseSessions(t, dir)
	host, exec := newPauseHost(t, dir)
	var once sync.Once
	restore := setLocalAttachTestHook(dir, "p1", func(stage string) error {
		var err error
		if stage == "pause_before_handoff" {
			once.Do(func() {
				err = acceptPauseAnswer(t, dir, LocalQuestion{RootID: "p1", NodeID: "p1.1"}, exec.op)
			})
		}
		return err
	})
	t.Cleanup(restore)
	submitPauseRoot(t, host, exec, "p1", role, pauseAsk)
	out := receivePause(t, startPauseWait(t, t.Context(), host, "p1"))
	require.NoError(t, out.err)
	require.NotNil(t, out.paused)
	require.True(t, out.paused.Answered)
	require.Empty(t, out.paused.Questions)
	requireHandedOff(t, host, "p1", 1)

	next, _ := newPauseHost(t, dir)
	_, err := AttachLocalRoot(t.Context(), next.cli, "owner", "p1")
	require.NoError(t, err)
	res, err := DriveLocalRoot(t.Context(), next.cli, "owner", "p1", func() int64 { return 120 })
	require.NoError(t, err)
	require.True(t, res.Completed)
	require.Equal(t, jobbatch.StateCompleted, res.RootState)
	require.Equal(t, "completed", driveNodeState(t, next.conn, "p1", "p1.1"))
}

func TestResumePausesOnSecondQuestionThenThirdHostFinishes(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	seedConn := openSeedDB(t, dir)
	second, exec := newPauseHost(t, dir)
	role := localRole(t, "coder")
	leaf := jobbatch.ID(seedLocalParkedRoot(t, dir, seedConn, "owner", "child", "r1", "host-old", "runner-old", "", role, localSeedOpts{}))
	resumeSeedOperatorRoute(t, seedConn, "r1", string(leaf))
	q := LocalQuestion{RootID: "r1", NodeID: string(leaf)}
	require.NoError(t, acceptPauseAnswer(t, dir, q, exec.op))
	exec.mu.Lock()
	exec.again[leaf] = true
	exec.mu.Unlock()

	res, err := ResumeLocalRoot(t.Context(), second.cli, "r1", &resumeTestCaps{conn: second.conn}, func() int64 { return 120 })
	require.NoError(t, err)
	require.Equal(t, LocalResumePaused, res.Outcome)
	require.False(t, res.Answered)
	require.Len(t, res.Questions, 1, "only the unanswered question is listed")
	require.Equal(t, "2", res.Questions[0].Sequence)
	// Epochs: handoff 1, claim 2, handoff again 3.
	requireHandedOff(t, second, "r1", 3)
	_, err = DriveLocalRoot(t.Context(), second.cli, "owner", "r1", func() int64 { return 120 })
	require.ErrorIs(t, err, ErrLocalDriveNotAttached)
	require.NoError(t, acceptPauseAnswer(t, dir, q, exec.op))

	// The second host is still alive: its child driver claim must be gone.
	third, _ := newPauseHost(t, dir)
	_, err = AttachLocalRoot(t.Context(), third.cli, "owner", "r1")
	require.NoError(t, err)
	drive, err := DriveLocalRoot(t.Context(), third.cli, "owner", "r1", func() int64 { return 120 })
	require.NoError(t, err)
	require.True(t, drive.Completed)
	require.Equal(t, jobbatch.StateCompleted, drive.RootState)
	require.Equal(t, 1, drive.Returns)
}

func TestDurableWaitStopsOnCancel(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	role := seedPauseSessions(t, dir)
	host, exec := newPauseHost(t, dir)
	submitPauseRoot(t, host, exec, "p1", role, pauseHold)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	wait := startPauseWait(t, ctx, host, "p1")
	requireStillWaiting(t, wait)
	cancel()
	out := receivePause(t, wait)
	require.ErrorIs(t, out.err, context.Canceled)
	require.Nil(t, out.paused)
	requireNotHandedOff(t, host, "p1")
}

// pauseSequential runs a durable [ask, done] sequential root to its handoff.
func pauseSequential(t *testing.T) (dir string, host *localHost, exec *pauseExec) {
	t.Helper()
	dir = t.TempDir()
	role := seedPauseSessions(t, dir)
	host, exec = newPauseHost(t, dir)
	submitPauseBatch(t, host, exec, "p1", role, jobbatch.ModeSequential, true,
		pauseItem{script: pauseAsk}, pauseItem{script: pauseDone})
	out := receivePause(t, startPauseWait(t, t.Context(), host, "p1"))
	require.NoError(t, out.err)
	require.NotNil(t, out.paused)
	require.Equal(t, BatchOutputNotStarted, out.paused.Statuses["p1.2"])
	requireHandedOff(t, host, "p1", 1)
	require.False(t, exec.launched("p1.2"))
	return dir, host, exec
}

func TestSequentialBatchPausesAndTheNextLeafRunsAfterResume(t *testing.T) {
	t.Parallel()
	dir, host, exec := pauseSequential(t)
	require.NoError(t, acceptPauseAnswer(t, dir, LocalQuestion{RootID: "p1", NodeID: "p1.1"}, exec.op))

	next, nextExec := newPauseHost(t, dir)
	nextExec.setScript("p1.2", pauseDone)
	_, err := AttachLocalRoot(t.Context(), next.cli, "owner", "p1")
	require.NoError(t, err)
	require.False(t, nextExec.launched("p1.2"), "attach dispatches nothing")
	res, err := DriveLocalRoot(t.Context(), next.cli, "owner", "p1", func() int64 { return 120 })
	require.NoError(t, err)
	require.True(t, res.Completed)
	require.Equal(t, jobbatch.StateCompleted, res.RootState)
	require.Equal(t, "completed", driveNodeState(t, next.conn, "p1", "p1.1"))
	require.Equal(t, "completed", driveNodeState(t, next.conn, "p1", "p1.2"))
	require.True(t, nextExec.launched("p1.2"))
	require.False(t, exec.launched("p1.2"), "the host that handed off never starts it")
	_, err = host.install.Runner.View(t.Context(), "p1.2")
	require.ErrorIs(t, err, jobbatch.ErrUnknownNode)
}

func TestNeedsAndIfAreDecidedAfterTheResumedAnswer(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	role := seedPauseSessions(t, dir)
	host, exec := newPauseHost(t, dir)
	submitPauseBatch(t, host, exec, "p1", role, jobbatch.ModeParallel, true,
		pauseItem{script: pauseAsk, name: "ask"},
		pauseItem{script: pauseDone, name: "yes", cond: "true", needs: []string{"ask"}},
		pauseItem{script: pauseDone, name: "no", cond: "false", needs: []string{"ask"}})
	out := receivePause(t, startPauseWait(t, t.Context(), host, "p1"))
	require.NoError(t, out.err)
	require.NotNil(t, out.paused)
	requireHandedOff(t, host, "p1", 1)
	decisions := func() (n int) {
		require.NoError(t, host.conn.QueryRowContext(t.Context(),
			"SELECT count(*) FROM batch_logic_decisions WHERE root_id = 'p1'").Scan(&n))
		return n
	}
	require.Zero(t, decisions(), "nothing is decided before the answer")
	require.NoError(t, acceptPauseAnswer(t, dir, LocalQuestion{RootID: "p1", NodeID: "p1.1"}, exec.op))

	next, nextExec := newPauseHost(t, dir)
	nextExec.setScript("p1.2", pauseDone)
	nextExec.setScript("p1.3", pauseDone)
	_, err := AttachLocalRoot(t.Context(), next.cli, "owner", "p1")
	require.NoError(t, err)
	res, err := DriveLocalRoot(t.Context(), next.cli, "owner", "p1", func() int64 { return 120 })
	require.NoError(t, err)
	require.True(t, res.Completed)
	require.Equal(t, jobbatch.StateCompleted, res.RootState)
	require.Equal(t, "completed", driveNodeState(t, next.conn, "p1", "p1.2"))
	require.Equal(t, "skipped", driveNodeState(t, next.conn, "p1", "p1.3"))
	require.True(t, nextExec.launched("p1.2"))
	require.False(t, nextExec.launched("p1.3"))
	require.Equal(t, 1, decisions())
}

func TestStartedLeafForbidsHandoffAndExpirySettlesUnstartedOnes(t *testing.T) {
	t.Parallel()
	_, host, _ := pauseSequential(t)
	ctx := t.Context()
	setLeaf := func(set string) {
		_, err := host.conn.ExecContext(ctx, "UPDATE batch_nodes SET "+set+" WHERE node_id = 'p1.2'")
		require.NoError(t, err)
	}
	const age = 7 * 24 * time.Hour
	now := time.Now().Add(age + 24*time.Hour).Unix()
	list, err := portable.ListExpiredHandoffs(ctx, host.conn, now-int64(age/time.Second), "", 10)
	require.NoError(t, err)
	require.Len(t, list, 1)

	for _, started := range []string{"attempts = 1", "token = 9", "child_session_id = 'child'", "state = 'running'"} {
		setLeaf(started)
		paused, err := resume.RootPaused(ctx, host.conn, "p1", "owner")
		require.NoError(t, err, started)
		require.False(t, paused, started)
		_, err = portable.ExpireHandoff(ctx, host.conn, list[0], now)
		require.ErrorIs(t, err, portable.ErrStopContainment, started)
		setLeaf("state = 'pending', attempts = 0, token = 0, child_session_id = NULL")
	}

	paused, err := resume.RootPaused(ctx, host.conn, "p1", "owner")
	require.NoError(t, err)
	require.True(t, paused)
	expired, err := portable.ExpireHandoff(ctx, host.conn, list[0], now)
	require.NoError(t, err)
	require.True(t, expired)
	for _, node := range []string{"p1", "p1.1", "p1.2"} {
		require.Equal(t, "cancelled", driveNodeState(t, host.conn, "p1", node), node)
	}
	var code string
	require.NoError(t, host.conn.QueryRowContext(ctx,
		"SELECT outcome_code FROM batch_nodes WHERE node_id = 'p1.2'").Scan(&code))
	require.Equal(t, portable.ExpiredOutcomeCode, code)
}

// A leaf only capacity held back (modelled by turning the stored root
// parallel) gets no event of its own after a resume.
func TestResumeSchedulesAnUnstartedLeafWithoutAnAnswer(t *testing.T) {
	t.Parallel()
	dir, host, _ := pauseSequential(t)
	_, err := host.conn.ExecContext(t.Context(),
		"UPDATE batch_nodes SET mode = 'parallel', on_fail = NULL WHERE node_id = 'p1'")
	require.NoError(t, err)

	next, nextExec := newPauseHost(t, dir)
	nextExec.setScript("p1.2", pauseDone)
	_, err = AttachLocalRoot(t.Context(), next.cli, "owner", "p1")
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	res, err := driveLocalRoot(ctx, next.cli, "owner", "p1", func() int64 { return 120 }, true)
	require.NoError(t, err)
	require.NotNil(t, res.Paused)
	require.True(t, nextExec.launched("p1.2"))
	require.Equal(t, "completed", driveNodeState(t, next.conn, "p1", "p1.2"))
	requireHandedOff(t, next, "p1", 3)
}

func TestOrdinaryBatchWithAnUnstartedLeafIsNotHandedOff(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	role := seedPauseSessions(t, dir)
	host, exec := newPauseHost(t, dir)
	submitPauseBatch(t, host, exec, "p1", role, jobbatch.ModeSequential, false,
		pauseItem{script: pauseAsk}, pauseItem{script: pauseDone})
	exec.awaitParked(1)
	wait := startPauseWait(t, t.Context(), host, "p1")
	requireStillWaiting(t, wait)
	requireNotHandedOff(t, host, "p1")
	require.False(t, exec.launched("p1.2"))
}

// writerFenced reports whether the store shuts older builds out.
func writerFenced(t *testing.T, conn *sql.DB) bool {
	t.Helper()
	var n int
	require.NoError(t, conn.QueryRowContext(t.Context(),
		"SELECT count(*) FROM goose_db_version WHERE version_id = 20261022000001").Scan(&n))
	return n == 0
}

func TestOnlyADurableBatchFencesOlderWriters(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	role := seedPauseSessions(t, dir)
	host, exec := newPauseHost(t, dir)
	submitPauseBatch(t, host, exec, "o1", role, jobbatch.ModeParallel, false, pauseItem{script: pauseDone})
	require.NoError(t, receivePause(t, startPauseWait(t, t.Context(), host, "o1")).err)
	require.False(t, writerFenced(t, host.conn), "an ordinary batch must leave rollback possible")
	submitPauseRoot(t, host, exec, "p1", role, pauseDone)
	require.True(t, writerFenced(t, host.conn))
	require.NoError(t, receivePause(t, startPauseWait(t, t.Context(), host, "p1")).err)
}

func TestCompatibleWritersRefusesARunningOlderBuild(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	seedPauseSessions(t, dir)
	host, _ := newPauseHost(t, dir)
	caps := attachedDurableCaps{host.cli}
	compatible := func() *CapabilityRefusal {
		_, ref := caps.CompatibleWriters(t.Context())
		return ref
	}
	// This build's own host, and a second one, share the store.
	second, _ := newPauseHost(t, dir)
	require.Nil(t, compatible())
	_, ref := attachedDurableCaps{second.cli}.CompatibleWriters(t.Context())
	require.Nil(t, ref)

	// "app" is what every build before the fence registers.
	older := sessionhosts.NewHostStore(host.conn, dir, os.Getpid(), "app")
	_, err := older.EnsureHost(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { _ = older.SimulateCrashForTest() })
	ref = compatible()
	require.NotNil(t, ref)
	require.Equal(t, CapsReasonWritersIncompatible, ref.Reason)

	// Its row survives a crash; a dead host blocks nothing.
	require.NoError(t, older.SimulateCrashForTest())
	require.Nil(t, compatible())
}
