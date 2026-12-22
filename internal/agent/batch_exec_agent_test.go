package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/batchdispatch"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent/state"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/stretchr/testify/require"
)

type batchAgentTestTurn struct {
	done     chan struct{}
	exit     chan struct{}
	resMu    sync.Mutex
	res      childagent.TurnResult
	err      error
	stopped  chan struct{}
	stopErr  error
	once     sync.Once
	exitOnce sync.Once
	trace    *batchAgentTestTrace
}

func newBatchAgentTestTurn(res childagent.TurnResult, err error) *batchAgentTestTurn {
	return &batchAgentTestTurn{
		done: make(chan struct{}), exit: make(chan struct{}),
		res: res, err: err, stopped: make(chan struct{}),
	}
}

func (t *batchAgentTestTurn) finish() {
	t.trace.addf("turn.finish()")
	t.once.Do(func() { close(t.done) })
}

// exitNow ends the driver exit barrier; it may lag finish.
func (t *batchAgentTestTurn) exitNow() {
	t.trace.addf("turn.exitNow()")
	t.once.Do(func() { close(t.done) })
	t.exitOnly()
}

// exitOnly ends the driver exit barrier without implying turn completion.
func (t *batchAgentTestTurn) exitOnly() {
	t.exitOnce.Do(func() { close(t.exit) })
}

func (t *batchAgentTestTurn) setRes(res childagent.TurnResult, err error) {
	t.resMu.Lock()
	t.res, t.err = res, err
	t.resMu.Unlock()
}

func (t *batchAgentTestTurn) Done() <-chan struct{} {
	return t.done
}

func (t *batchAgentTestTurn) Exit() <-chan struct{} {
	return t.exit
}

func (t *batchAgentTestTurn) Result() childagent.TurnResult {
	t.resMu.Lock()
	defer t.resMu.Unlock()
	return t.res
}

func (t *batchAgentTestTurn) Err() error {
	t.resMu.Lock()
	defer t.resMu.Unlock()
	return t.err
}

func (t *batchAgentTestTurn) Stop(context.Context) error {
	select {
	case <-t.stopped:
	default:
		close(t.stopped)
	}
	return t.stopErr
}

type batchAgentTestFactory struct {
	turn    *batchAgentTestTurn
	turnErr error
	host    childagent.Host
	req     batchAgentRunRequest
	ctx     context.Context // The run context the factory received.
	started chan struct{}
	panics  bool
	useTurn func(*batchAgentTestTurn, childagent.Host)
	rigOnce sync.Once
	rig     *batchAgentTestQuestionRig
}

func newBatchAgentTestFactory(turn *batchAgentTestTurn) *batchAgentTestFactory {
	return &batchAgentTestFactory{turn: turn, started: make(chan struct{}, 1)}
}

// batchAgentTestQuestionRig is the unit-fixture question seam: it records
// every published identity and delivers answers into the SAME execution
// through the executor's own Messenger seam (no loop through production
// adapter closures).
type batchAgentTestQuestionRig struct {
	mu        sync.Mutex
	published []childagent.QuestionNotice
	holder    atomic.Pointer[batchAgentExecution]
}

func (r *batchAgentTestQuestionRig) NextChildQuestionSequence(context.Context, childagent.QuestionSequenceRequest) (uint64, error) {
	return 1, nil
}

func (r *batchAgentTestQuestionRig) PublishChildQuestion(_ context.Context, n childagent.QuestionNotice) error {
	r.mu.Lock()
	r.published = append(r.published, n)
	r.mu.Unlock()
	return nil
}

func (r *batchAgentTestQuestionRig) publishedNotices() []childagent.QuestionNotice {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]childagent.QuestionNotice(nil), r.published...)
}

func (r *batchAgentTestQuestionRig) inject(depth int, sequence uint64, text string) error {
	exec := r.holder.Load()
	if exec == nil {
		return ErrBatchAgentNotHeld
	}
	payload, err := json.Marshal(batchinst.AgentInjectMessage{Depth: depth, Sequence: sequence, Text: json.RawMessage(text)})
	if err != nil {
		return err
	}
	return jobbatch.Messenger(exec).Inject(context.Background(), payload)
}

// questionRig lazily arms the fixture question seam on this factory and
// installs it into the deps batchAgentTestRun will build the family with.
func (f *batchAgentTestFactory) questionRig() *batchAgentTestQuestionRig {
	f.rigOnce.Do(func() { f.rig = &batchAgentTestQuestionRig{} })
	return f.rig
}

func (f *batchAgentTestFactory) StartAgentTurn(ctx context.Context, req batchAgentRunRequest, host childagent.Host) (childagent.Turn, error) {
	if f.panics {
		panic("factory boom")
	}
	f.host, f.req, f.ctx = host, req, ctx
	select {
	case f.started <- struct{}{}:
	default:
	}
	if f.turnErr != nil {
		return nil, f.turnErr
	}
	turn := f.turn
	if use := f.useTurn; use != nil {
		use(turn, host)
	}
	return turn, nil
}

// askAndShape mimics the ask_question tool: it asks through the host and
// only finishes the turn once the answer arrived.
func askAndShape(turn *batchAgentTestTurn, host childagent.Host, depth int, question string) {
	go func() {
		answer, err := host.Ask(context.Background(), depth, question)
		if err != nil {
			turn.setRes(childagent.TurnResult{Response: fantasy.NewTextErrorResponse(err.Error())}, nil)
		} else {
			turn.setRes(childagent.TurnResult{Response: fantasy.NewTextResponse(string(answer))}, nil)
		}
		turn.finish()
		turn.exitNow()
	}()
}

type batchAgentTestReader struct {
	mu       sync.Mutex
	live     bool
	complete bool
	reads    int
	trace    *batchAgentTestTrace
	last     string
}

func newBatchAgentTestReader(live, complete bool) *batchAgentTestReader {
	return &batchAgentTestReader{live: live, complete: complete}
}

func (r *batchAgentTestReader) set(live, complete bool) {
	r.mu.Lock()
	r.live, r.complete = live, complete
	r.mu.Unlock()
	r.trace.addf("reader.set(live=%v, complete=%v)", live, complete)
}

func (r *batchAgentTestReader) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.reads
}

func (r *batchAgentTestReader) DescendantsLive(context.Context, batchAgentRunRequest) (bool, bool) {
	r.mu.Lock()
	r.reads++
	live, complete := r.live, r.complete
	seen := fmt.Sprintf("live=%v complete=%v", live, complete)
	changed := seen != r.last
	r.last = seen
	reads := r.reads
	r.mu.Unlock()
	if changed {
		r.trace.addf("descendant read #%d -> %s", reads, seen)
	}
	return live, complete
}

func batchAgentTestRunWithPayload(t *testing.T, deps batchAgentDeps, factory *batchAgentTestFactory, payload json.RawMessage) (*batchAgentExecution, *batchAgentTestFactory, *batchAgentTestReader, chan jobbatch.Result) {
	t.Helper()
	reader := newBatchAgentTestReader(false, false)
	tr := batchAgentTraceFor(t)
	reader.trace = tr
	if factory.turn != nil {
		factory.turn.trace = tr
	}
	deps.Runs = factory
	deps.Descendants = reader
	rig := factory.questionRig()
	if deps.QuestionPublisher == nil {
		deps.QuestionPublisher = rig
	}
	if deps.Poll == 0 {
		deps.Poll = time.Millisecond
	}
	e := newBatchExecutor(batchLeafEnv{}, map[string]batchLeafFamily{batchdispatch.KindAgent: newBatchAgentFamily(deps)})
	reports := make(chan jobbatch.Result, 4)
	exec, err := e.Start(context.Background(), jobbatch.Launch{ID: "root.1", Token: 1, Task: jobbatch.TaskSpec{Kind: batchdispatch.KindAgent, Payload: payload}}, func(r jobbatch.Result) {
		tr.addf("scope report: state=%s summary=%q", r.State, r.Summary)
		reports <- r
	})
	require.NoError(t, err)
	select {
	case <-factory.started:
		tr.addf("run factory started the turn")
	case <-time.After(2 * time.Second):
		t.Fatalf("run factory never started\n%s", batchAgentFailureReport(t))
	}
	execE := exec.(*batchAgentExecution)
	rig.holder.Store(execE)
	return execE, factory, reader, reports
}

// batchAgentTestRun submits the shared route-ful fixture payload: every test
// driving the ask path goes through an incarnation whose durable payload
// carries question_route=true.
func batchAgentTestRun(t *testing.T, deps batchAgentDeps, factory *batchAgentTestFactory) (*batchAgentExecution, *batchAgentTestFactory, *batchAgentTestReader, chan jobbatch.Result) {
	t.Helper()
	payload, err := json.Marshal(batchLeafPayload{Tool: "agent", ToolCallID: "call", SessionID: t.Name(), Input: json.RawMessage(`{}`), QuestionRoute: true})
	require.NoError(t, err)
	return batchAgentTestRunWithPayload(t, deps, factory, payload)
}

func batchAgentTestNoReport(t *testing.T, reports chan jobbatch.Result, why string) {
	t.Helper()
	select {
	case r := <-reports:
		t.Fatalf("scope reported while %s: %+v\n%s", why, r, batchAgentFailureReport(t))
	case <-time.After(80 * time.Millisecond):
	}
}

func batchAgentTestReport(t *testing.T, reports chan jobbatch.Result) jobbatch.Result {
	t.Helper()
	select {
	case r := <-reports:
		return r
	case <-time.After(5 * time.Second):
		t.Fatalf("termination report missing\n%s", batchAgentFailureReport(t))
		return jobbatch.Result{}
	}
}

func batchAgentTestPayload(t *testing.T, session string) json.RawMessage {
	t.Helper()
	payload, err := json.Marshal(batchLeafPayload{Tool: "agent", ToolCallID: "call", SessionID: session, Input: json.RawMessage(`{}`), QuestionRoute: true})
	require.NoError(t, err)
	return payload
}

func TestBatchCoordinatorDescendantsUsesChildOwnerTree(t *testing.T) {
	env := newBatchInventoryEnv(t, "view")
	live := session.NewBatchLiveReader(env.q, t.TempDir())
	reader := batchCoordinatorDescendants{live: live}
	_, complete := reader.DescendantsLive(env.ctx, batchAgentRunRequest{})
	require.False(t, complete)
	gotLive, complete := reader.DescendantsLive(env.ctx, batchAgentRunRequest{ChildSessionID: env.sessionID})
	require.True(t, complete)
	require.False(t, gotLive)
}

// RC1/RC13: the scope reports only after the turn ended AND descendants are confirmed terminal, exactly once.
func TestBatchAgentScopeWaitsForTurnAndDescendants(t *testing.T) {
	turn := newBatchAgentTestTurn(childagent.TurnResult{Response: fantasy.NewTextResponse("done")}, nil)
	e, _, reader, reports := batchAgentTestRun(t, batchAgentDeps{}, newBatchAgentTestFactory(turn))

	// Turn running, descendants terminal: still no report.
	reader.set(false, true)
	batchAgentTestNoReport(t, reports, "the turn loop runs")

	// Turn ended, descendants live: the node stays live and Running. The
	// descendants go live first: the poller reports as soon as the turn is over
	// and the last read says terminal.
	reader.set(true, true)
	turn.finish()
	turn.exitNow()
	batchAgentTestNoReport(t, reports, "descendants are live")

	// An unknown-but-incomplete read is still live, never falsely finished.
	reader.set(false, false)
	batchAgentTestNoReport(t, reports, "the read is incomplete")

	// Confirmed closure: exactly one Completed report.
	reader.set(false, true)
	r := batchAgentTestReport(t, reports)
	require.Equal(t, jobbatch.StateCompleted, r.State)
	select {
	case r := <-reports:
		t.Fatalf("duplicate report: %+v", r)
	case <-time.After(50 * time.Millisecond):
	}
	require.NoError(t, jobbatch.Disposer(e).Dispose(context.Background()))
}

// RC3: an incomplete read is treated as live, never as closed.
func TestBatchAgentIncompleteReadKeepsScopeOpen(t *testing.T) {
	turn := newBatchAgentTestTurn(childagent.TurnResult{Response: fantasy.NewTextResponse("done")}, nil)
	e, _, reader, reports := batchAgentTestRun(t, batchAgentDeps{}, newBatchAgentTestFactory(turn))
	reader.set(true, false) // Incomplete read: unknown, conservative.
	turn.finish()
	turn.exitNow()
	batchAgentTestNoReport(t, reports, "the descendant read is incomplete")
	reader.set(false, false)
	batchAgentTestNoReport(t, reports, "the read is unknown")
	reader.set(false, true)
	r := batchAgentTestReport(t, reports)
	require.Equal(t, jobbatch.StateCompleted, r.State)
	require.NoError(t, jobbatch.Disposer(e).Dispose(context.Background()))
}

// RC10: a held question keeps the node live, with and without other work.
func TestBatchAgentHeldQuestionKeepsNodeLive(t *testing.T) {
	for _, otherWork := range []bool{false, true} {
		t.Run(fmt.Sprintf("other_work_%v", otherWork), func(t *testing.T) {
			turn := newBatchAgentTestTurn(childagent.TurnResult{}, nil)
			factory := newBatchAgentTestFactory(turn)
			factory.useTurn = func(t2 *batchAgentTestTurn, host childagent.Host) {
				askAndShape(t2, host, 2, "why?")
			}
			e, _, reader, reports := batchAgentTestRun(t, batchAgentDeps{}, factory)
			require.Eventually(t, func() bool {
				_, held := e.heldDepth()
				return held
			}, 2*time.Second, time.Millisecond)
			if otherWork {
				reader.set(true, true)
				batchAgentTestNoReport(t, reports, "other work is live")
			}
			// Even with descendants terminal, the held question keeps it open.
			reader.set(false, true)
			batchAgentTestNoReport(t, reports, "a question is held")
			// The stamp happens after the hold, so wait for the publish before
			// injecting (the sequence fence needs the stamped hold).
			require.Eventually(t, func() bool { return len(factory.questionRig().publishedNotices()) >= 1 },
				2*time.Second, time.Millisecond, "the question is published")
			// The answer is injected at the held depth; the question-shaped
			// response carries it and the node settles Completed.
			require.NoError(t, jobbatch.Messenger(e).Inject(context.Background(), json.RawMessage(`{"depth":2,"sequence":1,"text":"because"}`)))
			reader.set(false, true)
			r := batchAgentTestReport(t, reports)
			require.Equal(t, jobbatch.StateCompleted, r.State)
			require.Contains(t, r.Summary, "because")
		})
	}
}

// RC10 backstop: even with the turn ended, a held question keeps the scope
// open until the answer is injected.
func TestBatchAgentHeldQuestionAfterTurnEnded(t *testing.T) {
	turn := newBatchAgentTestTurn(childagent.TurnResult{}, nil)
	factory := newBatchAgentTestFactory(turn)
	e, _, reader, reports := batchAgentTestRun(t, batchAgentDeps{}, factory)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = e.askBatchQuestion(context.Background(), 4, "why?")
	}()
	require.Eventually(t, func() bool {
		depth, held := e.heldDepth()
		return held && depth == 4
	}, 2*time.Second, time.Millisecond)
	turn.finish()
	turn.exitNow()
	reader.set(false, true)
	batchAgentTestNoReport(t, reports, "a question is held after the turn ended")
	// The stamp happens after the hold, so wait for the publish before
	// injecting (the sequence fence needs the stamped hold).
	require.Eventually(t, func() bool { return len(factory.questionRig().publishedNotices()) >= 1 },
		2*time.Second, time.Millisecond, "the question is published")
	require.NoError(t, jobbatch.Messenger(e).Inject(context.Background(), json.RawMessage(`{"depth":4,"sequence":1,"text":"because"}`)))
	r := batchAgentTestReport(t, reports)
	require.Equal(t, jobbatch.StateCompleted, r.State)
	// The report can arrive before the asker goroutine is scheduled again:
	// wait for its exit instead of sampling the channel once.
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("asker goroutine did not exit after the answer")
	}
}

// RC7: an answer reaches exactly its addressed depth, never another one.
func TestBatchAgentInjectRoutesByDepth(t *testing.T) {
	turn := newBatchAgentTestTurn(childagent.TurnResult{}, nil)
	factory := newBatchAgentTestFactory(turn)
	factory.useTurn = func(t2 *batchAgentTestTurn, host childagent.Host) {
		askAndShape(t2, host, 3, "why?")
	}
	e, factory, reader, reports := batchAgentTestRun(t, batchAgentDeps{}, factory)
	require.Eventually(t, func() bool {
		depth, held := e.heldDepth()
		return held && depth == 3
	}, 2*time.Second, time.Millisecond)
	// The stamp happens after the hold, so wait for the publish before
	// injecting (the sequence fence needs the stamped hold).
	require.Eventually(t, func() bool { return len(factory.questionRig().publishedNotices()) >= 1 },
		2*time.Second, time.Millisecond, "the question is published")
	inj := jobbatch.Messenger(e)
	// Wrong-depth negatives carry sequence 1 (the published sequence), so
	// ONLY the depth mismatch can reject them.
	require.ErrorIs(t, inj.Inject(context.Background(), json.RawMessage(`{"depth":9,"sequence":1}`)), ErrBatchAgentNotHeld)
	require.ErrorIs(t, inj.Inject(context.Background(), json.RawMessage(`{"depth":1,"sequence":1}`)), ErrBatchAgentNotHeld)
	require.NoError(t, inj.Inject(context.Background(), json.RawMessage(`{"depth":3,"sequence":1,"text":"answer"}`)))
	reader.set(false, true)
	r := batchAgentTestReport(t, reports)
	require.Equal(t, jobbatch.StateCompleted, r.State)
	require.Contains(t, r.Summary, "answer")
}

// RC4: Inject and Stop race; both orders hold over 200 iterations: Stop
// succeeds, Inject either succeeds into the live generation or is rejected,
// and a message is never delivered after terminality.
func TestBatchAgentInjectVsStopRace(t *testing.T) {
	for i := 0; i < 200; i++ {
		turn := newBatchAgentTestTurn(childagent.TurnResult{Response: fantasy.NewTextResponse("done")}, context.Canceled)
		e, _, reader, reports := batchAgentTestRun(t, batchAgentDeps{}, newBatchAgentTestFactory(turn))
		var wg sync.WaitGroup
		stopErr := make(chan error, 1)
		injectErr := make(chan error, 1)
		wg.Add(1)
		go func() { defer wg.Done(); stopErr <- e.Stop(context.Background()) }()
		wg.Add(1)
		go func(delay time.Duration) {
			defer wg.Done()
			time.Sleep(delay)
			injectErr <- jobbatch.Messenger(e).Inject(context.Background(), json.RawMessage(`{"depth":1}`))
		}(time.Duration(i%3) * 25 * time.Microsecond)
		wg.Wait()
		require.NoError(t, <-stopErr)
		err := <-injectErr
		require.True(t, err == nil || errors.Is(err, ErrBatchAgentStopped) || errors.Is(err, ErrBatchAgentNotHeld),
			"iteration %d: unexpected inject error %v", i, err)
		turn.finish()
		turn.exitNow()
		reader.set(false, true)
		r := batchAgentTestReport(t, reports)
		require.Equal(t, jobbatch.StateCancelled, r.State)
		require.ErrorIs(t, jobbatch.Messenger(e).Inject(context.Background(), json.RawMessage(`{"depth":1}`)), ErrBatchAgentStaleGeneration)
	}
}

// RC4 (deterministic order): a message is never delivered after Stop.
func TestBatchAgentInjectRejectedAfterStop(t *testing.T) {
	turn := newBatchAgentTestTurn(childagent.TurnResult{Response: fantasy.NewTextResponse("x")}, context.Canceled)
	e, _, reader, reports := batchAgentTestRun(t, batchAgentDeps{}, newBatchAgentTestFactory(turn))
	require.NoError(t, e.Stop(context.Background()))
	require.ErrorIs(t, jobbatch.Messenger(e).Inject(context.Background(), json.RawMessage(`{"depth":1}`)), ErrBatchAgentStopped)
	turn.finish()
	turn.exitNow()
	reader.set(false, true)
	r := batchAgentTestReport(t, reports)
	require.Equal(t, jobbatch.StateCancelled, r.State)
}

// RC5: a terminal incarnation rejects Inject as stale; a message can never reach a new incarnation through the old handle.
func TestBatchAgentInjectStaleGeneration(t *testing.T) {
	turn := newBatchAgentTestTurn(childagent.TurnResult{Response: fantasy.NewTextResponse("done")}, nil)
	e, _, reader, reports := batchAgentTestRun(t, batchAgentDeps{}, newBatchAgentTestFactory(turn))
	turn.finish()
	turn.exitNow()
	reader.set(false, true)
	require.Equal(t, jobbatch.StateCompleted, batchAgentTestReport(t, reports).State)
	require.ErrorIs(t, jobbatch.Messenger(e).Inject(context.Background(), json.RawMessage(`{"depth":1}`)), ErrBatchAgentStaleGeneration)
}

// RC8: Stop at depth touches exactly the addressed subtree; a sibling leaf
// from the same family runs to completion.
func TestBatchAgentStopAtDepthLeavesSiblingsUntouched(t *testing.T) {
	turnA := newBatchAgentTestTurn(childagent.TurnResult{Response: fantasy.NewTextResponse("a")}, context.Canceled)
	turnB := newBatchAgentTestTurn(childagent.TurnResult{Response: fantasy.NewTextResponse("b")}, nil)
	eA, _, reader, reportsA := batchAgentTestRun(t, batchAgentDeps{}, newBatchAgentTestFactory(turnA))

	// Sibling B shares only the descendant reader.
	readerB := newBatchAgentTestReader(false, false)
	depsB := batchAgentDeps{Runs: &batchAgentStaticFactory{turn: turnB}, Descendants: readerB, Poll: time.Millisecond}
	eB := newBatchExecutor(batchLeafEnv{}, map[string]batchLeafFamily{batchdispatch.KindAgent: newBatchAgentFamily(depsB)})
	reportsB := make(chan jobbatch.Result, 2)
	_, err := eB.Start(context.Background(), jobbatch.Launch{ID: "root.2", Token: 1, Task: jobbatch.TaskSpec{Kind: batchdispatch.KindAgent, Payload: batchAgentTestPayload(t, "sibling")}}, func(r jobbatch.Result) { reportsB <- r })
	require.NoError(t, err)

	require.NoError(t, eA.Stop(context.Background()))
	turnA.finish()
	turnA.exitNow()
	turnB.finish()
	turnB.exitNow()
	reader.set(false, true)
	readerB.set(false, true)
	require.Equal(t, jobbatch.StateCancelled, batchAgentTestReport(t, reportsA).State)
	rb := batchAgentTestReport(t, reportsB)
	require.Equal(t, jobbatch.StateCompleted, rb.State)
	require.Equal(t, "b", rb.Summary)
}

// RC6: the stop acknowledgement never settles the node.
func TestBatchAgentStopAckDoesNotSettle(t *testing.T) {
	turn := newBatchAgentTestTurn(childagent.TurnResult{Response: fantasy.NewTextResponse("x")}, context.Canceled)
	e, factory, reader, reports := batchAgentTestRun(t, batchAgentDeps{}, newBatchAgentTestFactory(turn))
	// The turn already ended; the descendants are still live.
	reader.set(true, true)
	turn.finish()
	turn.exitNow()
	batchAgentTestNoReport(t, reports, "descendants are live before the stop")
	require.NoError(t, e.Stop(context.Background()))
	// The stop reached the incarnation's run context, but the acknowledgement
	// alone never settles the node.
	require.Eventually(t, func() bool { return factory.ctx.Err() != nil }, 2*time.Second, time.Millisecond)
	batchAgentTestNoReport(t, reports, "descendants are still live after the ack")
	reader.set(false, true)
	r := batchAgentTestReport(t, reports)
	require.Equal(t, jobbatch.StateCancelled, r.State)
}

// RC8b: Dispose waits for the late kill (driver exit) before releasing.
func TestBatchAgentDisposeWaitsForLateKill(t *testing.T) {
	turn := newBatchAgentTestTurn(childagent.TurnResult{Response: fantasy.NewTextResponse("x")}, context.Canceled)
	lateKill := make(chan struct{})
	factory := newBatchAgentTestFactory(turn)
	factory.useTurn = func(t2 *batchAgentTestTurn, _ childagent.Host) {
		go func() {
			<-lateKill
			close(t2.exit)
		}()
	}
	e, _, reader, reports := batchAgentTestRun(t, batchAgentDeps{}, factory)
	require.NoError(t, e.Stop(context.Background()))
	turn.finish() // The turn loop ended; the kill work lags on exit.
	reader.set(false, true)
	require.Equal(t, jobbatch.StateCancelled, batchAgentTestReport(t, reports).State)

	dctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, jobbatch.Disposer(e).Dispose(dctx), context.DeadlineExceeded)
	close(lateKill)
	require.NoError(t, jobbatch.Disposer(e).Dispose(context.Background()))
	_, err := jobbatch.OutputReader(e).ReadOutput(context.Background(), 0)
	require.ErrorIs(t, err, jobbatch.ErrReleased)
}

// RC9: Dispose releases the generation state; no goroutine leaks.
func TestBatchAgentDisposeGenerationCleanup(t *testing.T) {
	turn := newBatchAgentTestTurn(childagent.TurnResult{}, nil)
	factory := newBatchAgentTestFactory(turn)
	var askers sync.WaitGroup
	factory.useTurn = func(t2 *batchAgentTestTurn, host childagent.Host) {
		askers.Add(1)
		go func() {
			defer askers.Done()
			answer, err := host.Ask(context.Background(), 1, "why?")
			if err != nil {
				t2.setRes(childagent.TurnResult{Response: fantasy.NewTextErrorResponse(err.Error())}, nil)
			} else {
				t2.setRes(childagent.TurnResult{Response: fantasy.NewTextResponse(string(answer))}, nil)
			}
			t2.finish()
			t2.exitNow()
		}()
	}
	e, _, reader, reports := batchAgentTestRun(t, batchAgentDeps{}, factory)
	exec := e
	require.Eventually(t, func() bool {
		_, held := exec.heldDepth()
		return held
	}, 2*time.Second, time.Millisecond)
	// The stamp happens after the hold, so wait for the publish before
	// injecting (the sequence fence needs the stamped hold).
	require.Eventually(t, func() bool { return len(factory.questionRig().publishedNotices()) >= 1 },
		2*time.Second, time.Millisecond, "the question is published")
	require.NoError(t, jobbatch.Messenger(e).Inject(context.Background(), json.RawMessage(`{"depth":1,"sequence":1,"text":"because"}`)))
	reader.set(false, true)
	require.Equal(t, jobbatch.StateCompleted, batchAgentTestReport(t, reports).State)
	dctx, dcancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer dcancel()
	require.NoError(t, jobbatch.Disposer(e).Dispose(dctx))

	// Generation state is released: both internal goroutines exited.
	select {
	case <-exec.driverDone:
	default:
		t.Fatal("driver exit barrier not released on Dispose")
	}
	select {
	case <-exec.watcherDone:
	default:
		t.Fatal("watcher not released on Dispose")
	}
	done := make(chan struct{})
	go func() { askers.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("question asker goroutine leaked")
	}
	_, err := jobbatch.OutputReader(e).ReadOutput(context.Background(), 0)
	require.ErrorIs(t, err, jobbatch.ErrReleased)
	// Explicit counter: every adapter goroutine has exited after Dispose.
	released := make(chan struct{})
	go func() { exec.internal.Wait(); close(released) }()
	select {
	case <-released:
	case <-time.After(5 * time.Second):
		t.Fatal("adapter goroutine leaked past Dispose")
	}
}

// RC12: a panic in the run factory is contained at Start.
func TestBatchAgentRunFactoryPanicContained(t *testing.T) {
	reader := newBatchAgentTestReader(false, false)
	e := newBatchExecutor(batchLeafEnv{}, map[string]batchLeafFamily{batchdispatch.KindAgent: newBatchAgentFamily(batchAgentDeps{Runs: &batchAgentTestFactory{panics: true}, Descendants: reader})})
	_, startErr := e.Start(context.Background(), jobbatch.Launch{ID: "n", Task: jobbatch.TaskSpec{Kind: batchdispatch.KindAgent, Payload: batchAgentTestPayload(t, "s")}}, func(jobbatch.Result) {})
	var se *batchdispatch.StartError
	require.ErrorAs(t, startErr, &se)
	require.Equal(t, "agent_start_panic", se.Code())
}

// RC13b: denied and failed agent runs map to Failed with the evidence.
func TestBatchAgentDeniedOrErrorRunsFail(t *testing.T) {
	t.Run("run_error", func(t *testing.T) {
		turn := newBatchAgentTestTurn(childagent.TurnResult{Response: fantasy.NewTextResponse("partial")}, errors.New("provider down"))
		e, _, reader, reports := batchAgentTestRun(t, batchAgentDeps{}, newBatchAgentTestFactory(turn))
		turn.finish()
		turn.exitNow()
		reader.set(false, true)
		r := batchAgentTestReport(t, reports)
		require.Equal(t, jobbatch.StateFailed, r.State)
		require.Equal(t, "agent_run_error", r.Code)
		require.Contains(t, r.Summary, "provider down")
		require.NoError(t, jobbatch.Disposer(e).Dispose(context.Background()))
	})
	t.Run("is_error", func(t *testing.T) {
		turn := newBatchAgentTestTurn(childagent.TurnResult{Response: fantasy.NewTextErrorResponse("denied by permission")}, nil)
		e, _, reader, reports := batchAgentTestRun(t, batchAgentDeps{}, newBatchAgentTestFactory(turn))
		turn.finish()
		turn.exitNow()
		reader.set(false, true)
		r := batchAgentTestReport(t, reports)
		require.Equal(t, jobbatch.StateFailed, r.State)
		require.Equal(t, "agent_error", r.Code)
		require.Contains(t, r.Summary, "denied")
		require.NoError(t, jobbatch.Disposer(e).Dispose(context.Background()))
	})
}

// RC15: one terminal report per node even when the reader flickers and stop interleaves.
func TestBatchAgentOneTerminalReportPerNode(t *testing.T) {
	turn := newBatchAgentTestTurn(childagent.TurnResult{Response: fantasy.NewTextResponse("done")}, nil)
	e, _, reader, reports := batchAgentTestRun(t, batchAgentDeps{}, newBatchAgentTestFactory(turn))
	reader.set(true, true)
	reader.set(false, true)
	reader.set(true, true)
	turn.finish()
	turn.exitNow()
	require.NoError(t, e.Stop(context.Background()))
	reader.set(false, true)
	r := batchAgentTestReport(t, reports)
	require.Equal(t, jobbatch.StateCompleted, r.State)
	select {
	case r := <-reports:
		t.Fatalf("second report: %+v", r)
	case <-time.After(50 * time.Millisecond):
	}
	require.NoError(t, jobbatch.Disposer(e).Dispose(context.Background()))
}

// task_outcome: a declared outcome may reclassify a clean closure but is scoped to the incarnation and cannot overwrite a terminal node.
func TestBatchAgentDeclaredOutcome(t *testing.T) {
	turn := &batchAgentTestTurn{
		done: make(chan struct{}), exit: make(chan struct{}), stopped: make(chan struct{}),
		res: childagent.TurnResult{
			Response: fantasy.NewTextResponse("ok"),
			Declared: jobbatch.Outcome{State: jobbatch.StateFailed, Code: "task_outcome", Summary: "declared failure"},
		},
	}
	e, _, reader, reports := batchAgentTestRun(t, batchAgentDeps{}, newBatchAgentTestFactory(turn))
	turn.finish()
	turn.exitNow()
	reader.set(false, true)
	r := batchAgentTestReport(t, reports)
	require.Equal(t, jobbatch.StateFailed, r.State)
	require.Equal(t, "task_outcome", r.Code)
	require.ErrorIs(t, jobbatch.Messenger(e).Inject(context.Background(), json.RawMessage(`{"depth":1}`)), ErrBatchAgentStaleGeneration) // Terminal immutability: old handle rejects further messages.
	require.NoError(t, jobbatch.Disposer(e).Dispose(context.Background()))
}

// A declaration whose state is not a reportable terminal state is ignored: the
// clean closure stays Completed, it never becomes an empty state.
func TestBatchAgentScopeResultIgnoresUnreportableDeclaration(t *testing.T) {
	for _, st := range []jobbatch.State{jobbatch.StatePending, jobbatch.StateRunning, jobbatch.StateSkipped, "bogus"} {
		res := childagent.TurnResult{
			Response: fantasy.NewTextResponse("ok"),
			Declared: jobbatch.Outcome{State: st, Code: "task_outcome", Summary: "declared"},
		}
		r := state.ScopeResult(res.Response, res.Declared, nil, false)
		require.Equal(t, jobbatch.StateCompleted, r.State, string(st))
		require.Equal(t, "ok", r.Summary, string(st))
		require.Empty(t, r.Code, string(st))
	}
}

// RC4a/RC7 backstop: the scope refuses delivery into a stopped or closed incarnation and clears the hold exactly once.
func TestBatchScopeDeliverRejectsStopped(t *testing.T) {
	s := newBatchAgentScope()
	_, err := s.hold(1)
	require.NoError(t, err)
	s.beginStop()
	require.ErrorIs(t, s.state.Deliver(batchinst.AgentInjectMessage{Depth: 1}), ErrBatchAgentStopped)

	s2 := newBatchAgentScope()
	_, err = s2.hold(2)
	require.NoError(t, err)
	require.NoError(t, s2.PublishQuestion(func(sequence uint64) error {
		require.EqualValues(t, 1, sequence)
		return nil
	}))
	require.NoError(t, s2.state.Deliver(batchinst.AgentInjectMessage{Depth: 2, Sequence: 1}))
	require.ErrorIs(t, s2.state.Deliver(batchinst.AgentInjectMessage{Depth: 2, Sequence: 1}), ErrBatchAgentNotHeld)
	s2.beginStop()
	require.ErrorIs(t, s2.state.Deliver(batchinst.AgentInjectMessage{Depth: 2, Sequence: 1}), ErrBatchAgentStopped)
}

type batchAgentStaticFactory struct{ turn childagent.Turn }

func (f *batchAgentStaticFactory) StartAgentTurn(context.Context, batchAgentRunRequest, childagent.Host) (childagent.Turn, error) {
	return f.turn, nil
}

// TestBatchAgentNilTurnErrorResolvesHeldDurableParkQuestion: a durable depth-1
// hold is resolved after Done even when the failed-finish path leaves Err nil.
func TestBatchAgentNilTurnErrorResolvesHeldDurableParkQuestion(t *testing.T) {
	turn := newBatchAgentTestTurn(childagent.TurnResult{}, nil)
	factory := newBatchAgentTestFactory(turn)
	resolver := &batchAgentParkResolveTestResolver{}
	var parkEvents atomic.Int32
	proceed := make(chan struct{})
	factory.useTurn = func(t2 *batchAgentTestTurn, host childagent.Host) {
		go func() {
			<-proceed
			askCtx := agentcall.WithAskStep(context.Background(), agentcall.AskStep{Calls: 1, Alone: true, ToolCallID: "call-nil-error"})
			_, err := host.Ask(askCtx, 1, "why failed?")
			var outcome *agentcall.ParkOutcome
			if !errors.As(err, &outcome) {
				t.Errorf("durable park ask did not return ParkOutcome: %v", err)
				t2.setRes(childagent.TurnResult{Response: fantasy.NewTextErrorResponse("park ask failed")}, nil)
				t2.finish()
				t2.exitNow()
				return
			}
			// The durable P succeeded, but a subsequent assistant finish failure
			// means the finished turn exposes a nil Err here.
			t2.setRes(childagent.TurnResult{Response: fantasy.NewTextErrorResponse("assistant finish failed")}, nil)
			t2.finish()
			t2.exitNow()
		}()
	}
	deps := batchAgentDeps{
		QuestionResolver:  resolver,
		QuestionPublisher: &batchParkTestPublisher{rig: factory.questionRig()},
		Park:              childagent.ParkPortFunc(func(context.Context, jobbatch.Event) error { parkEvents.Add(1); return nil }),
	}
	e, factory, reader, reports := batchAgentTestRun(t, deps, factory)
	require.NoError(t, e.bindChildSession(context.Background(), "child-1"))
	reader.set(false, true)
	close(proceed)
	require.Eventually(t, func() bool { return len(factory.questionRig().publishedNotices()) == 1 }, 2*time.Second, time.Millisecond)
	require.Equal(t, jobbatch.StateFailed, batchAgentTestReport(t, reports).State)
	require.Equal(t, []uint64{1}, resolver.resolved())
	require.Zero(t, parkEvents.Load(), "nil Err selects ordinary resolution, not P/Y park handling")
	_, held := e.heldDepth()
	require.False(t, held)
	require.NoError(t, jobbatch.Disposer(e).Dispose(context.Background()))
}

// (B1): the ParkOutcome path reports through e.finish; Dispose succeeds only after Exit closes and the watcher's Y delivery fixes the lifecycle result.
func TestBatchAgentParkWatcherReportsThroughLifecycle(t *testing.T) {
	turn := newBatchAgentTestTurn(childagent.TurnResult{}, &agentcall.ParkOutcome{Depth: 1, Sequence: 1})
	var parkEvents atomic.Int32
	deps := batchAgentDeps{Park: childagent.ParkPortFunc(func(context.Context, jobbatch.Event) error { parkEvents.Add(1); return nil })}
	e, _, reader, reports := batchAgentTestRun(t, deps, newBatchAgentTestFactory(turn))
	reader.set(false, true)
	turn.finish() // Done -> parkOrResolveImpl -> ParkWatcher: P ack, report, then the Exit barrier
	require.Equal(t, jobbatch.StateCompleted, batchAgentTestReport(t, reports).State)
	waitDeadline := func(ch <-chan struct{}, what string) {
		select {
		case <-ch:
		case <-time.After(2 * time.Second):
			t.Log(what)
		}
	}
	turn.exitNow()                                                  // ends the watcher's Exit barrier; the watcher then delivers Y
	waitDeadline(e.finished, "Y completion did not close finished") // the watcher delivered Y
	require.NoError(t, jobbatch.Disposer(e).Dispose(context.Background()))
	require.EqualValues(t, 2, parkEvents.Load(), "both P and Y acks were delivered through the park port")
	select {
	case <-e.finished:
	default:
		t.Fatal("e.finished still open after successful Dispose")
	}
}

type batchParkTestPublisher struct{ rig *batchAgentTestQuestionRig }

func (p *batchParkTestPublisher) NextChildQuestionSequence(context.Context, childagent.QuestionSequenceRequest) (uint64, error) {
	return 1, nil
}

func (p *batchParkTestPublisher) PublishChildQuestion(ctx context.Context, notice childagent.QuestionNotice) error {
	return p.rig.PublishChildQuestion(ctx, notice)
}

type batchAgentParkResolveTestResolver struct {
	mu        sync.Mutex
	sequences []uint64
}

func (r *batchAgentParkResolveTestResolver) ResolveChildQuestions(_ context.Context, _, _, _ string, _, sequence int64) error {
	r.mu.Lock()
	r.sequences = append(r.sequences, uint64(sequence))
	r.mu.Unlock()
	return nil
}

func (r *batchAgentParkResolveTestResolver) resolved() []uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]uint64(nil), r.sequences...)
}
