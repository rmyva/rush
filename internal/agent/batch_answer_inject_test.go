package agent

// AW-a5 accepted-answer proof (R12-E round 5): a REAL agent-kind batch child
// parks in host.Ask, the production publishQuestion writes the durable
// child_question notice under the execution's OWN node/token, and the
// answer is ACCEPTED through the REAL jobbatch Runner.Inject seam
// (runner_requests.go: Inject -> handle.execution.(Messenger).Inject ->
// batchAgentExecution.Inject -> scope.deliver at the held depth).

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime/pprof"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/batchdispatch"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchlife"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch/park"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAWa5AgentChildAnswerViaRunnerInject(t *testing.T) {
	leaf := newGatedLeaf("view")
	// The parking agent turn: ask at depth 1; the turn only finishes once
	// the injected answer arrives (the askAndShape production-shaped host
	// ask from the R11G rig).
	const answer = `42 — proceed`
	turn := newBatchAgentTestTurn(childagent.TurnResult{}, nil)
	factory := newBatchAgentTestFactory(turn)
	factory.useTurn = func(t2 *batchAgentTestTurn, host childagent.Host) {
		// Production binds the child session inside the agent run
		// (batch_exec_agent.go launches the run with
		// BindChildSession: e.bindChildSession); the fixture mirrors that
		// before asking. session_notices has no FK on a child id (its only
		// reference is owner -> sessions), so no child session row is
		// needed -- the id only lands in the marker text and the publisher
		// struct's ChildSessionID (which batch_install_question requires
		// nonempty).
		host.BindChildSession(context.Background(), "sess-child-a5i")
		askAndShape(t2, host, 1, "continue?")
	}
	reader := newBatchAgentTestReader(false, false)
	env := newCutoverEnvDeps(t, jobbatch.Limits{MaxConcurrent: 8, MaxDepth: 8, MaxNodes: 64},
		nil, BatchAgentDeps{Runs: factory, Descendants: reader, Poll: time.Millisecond},
		[]fantasy.AgentTool{leaf})
	releaseAllAt(t, leaf)
	coord := newCutoverCoordinator(t, env)
	cutoverBindFacts(t, coord, env)

	// Submit a ONE-ITEM AGENT root through the REAL runner handle: the
	// default executor's agent family (wired with the parking factory)
	// starts the incarnation; askBatchQuestion publishes through the
	// PRODUCTION publisher with the execution's own node id/token.
	root := "root-a5i"
	payload, err := json.Marshal(batchLeafPayload{
		Tool: "agent", ToolCallID: "call-a5i-agent", SessionID: env.sessionID,
		Input: json.RawMessage(`{}`), RegistryID: env.registryID, QuestionRoute: true,
	})
	require.NoError(t, err)
	_, err = env.install.RunnerHandle.Submit(env.ctx, jobbatch.SubmitRequest{
		Root: jobbatch.ID(root),
		Spec: jobbatch.Spec{Task: &jobbatch.TaskSpec{Kind: batchdispatch.KindAgent, Payload: payload}},
		Ref:  "call-a5i-agent",
	})
	require.NoError(t, err, "the agent root is admitted")
	select {
	case <-factory.started:
	case <-time.After(2 * time.Second):
		t.Fatal("the agent run factory never started")
	}

	// FIRST ASSERTION (static trace in the report): the production
	// publishQuestion (batch_exec_agent.go askBatchQuestion -> publishQuestion
	// -> batchCoordinatorQuestionPublisher.PublishChildQuestion ->
	// store.BatchPublishQuestion) wrote a pending child_question notice whose
	// text carries the marker header with THIS incarnation's node id and
	// nonzero token; BatchPublishQuestion verified the row is live and the
	// token matches before inserting.
	var text string
	require.Eventually(t, func() bool {
		return env.conn.QueryRowContext(env.ctx,
			`SELECT text FROM session_notices WHERE owner = ?1 AND kind = ?2 AND delivery = 'pending'`,
			env.sessionID, session.NoticeKindChildQuestion).Scan(&text) == nil
	}, 5*time.Second, 5*time.Millisecond, "the production publisher wrote the held question")
	node, tok, ok := parseBatchQuestionMarker(text)
	require.True(t, ok, "the notice text carries the production marker: %q", text)
	require.NotEmpty(t, node)
	require.Greater(t, tok, int64(0), "the incarnation token is nonzero")
	require.Contains(t, text, "depth=1", "the marker stamps the held depth")
	require.Contains(t, text, "continue?", "the question body follows the marker")

	// The answer goes through the REAL Runner.Inject seam: ACCEPTED.
	runner := env.install.RunnerHandle.runner
	require.NoError(t, runner.Inject(env.ctx, jobbatch.ID(node),
		json.RawMessage(`{"depth":1,"sequence":1,"text":"`+answer+`"}`)),
		"the answer is accepted into the SAME incarnation")

	// The parked ask returned: the turn finished with the answer text.
	require.Eventually(t, func() bool {
		select {
		case <-turn.Done():
			return true
		default:
			return false
		}
	}, 5*time.Second, 5*time.Millisecond, "the parked ask woke on the injected answer")
	res := turn.Result()
	require.False(t, res.Response.IsError)
	require.True(t, strings.Contains(res.Response.Content, answer),
		"the answer text reached the asker, got %q", res.Response.Content)

	// The incarnation settles exactly once with the answer as its summary;
	// descendants confirmed terminal first (the rig reader).
	reader.set(false, true)
	require.Eventually(t, func() bool {
		return env.rootTerminal(root) == "completed"
	}, 5*time.Second, 5*time.Millisecond, "the answered node settles completed")
	require.False(t, cutoverStateLive(env.nodeState(root)), "the node is terminal after settling")

	// Lifecycle after acceptance (the answer was accepted WITHOUT any sink,
	// directly through Runner.Inject): the execution's resolution hook
	// closes the advertised question — delivery='void', wake=0. This is the
	// direct-inject regression: a direct Runner.Inject must leave no
	// false-actionable notice behind. Resolution is NOT a reaction: the
	// generic reacted semantics are untouched, and reacted stays 0.
	var delivery string
	var wake, reacted int64
	require.NoError(t, env.conn.QueryRowContext(env.ctx,
		`SELECT delivery, wake, reacted FROM session_notices WHERE owner = ?1 AND kind = ?2`,
		env.sessionID, session.NoticeKindChildQuestion).Scan(&delivery, &wake, &reacted))
	require.Equal(t, "void", delivery, "acceptance resolves the advertised question notice")
	require.EqualValues(t, 0, wake, "the resolved notice never wakes the owner session")
	require.EqualValues(t, 0, reacted, "resolution is not a reaction")

	// A late answer on the terminal incarnation is refused: the public
	// guard in runner_requests.go returns ErrTerminal for a terminal node
	// BEFORE the executor (and its stale-generation check) is consulted.
	require.ErrorIs(t, runner.Inject(env.ctx, jobbatch.ID(node),
		json.RawMessage(`{"depth":1,"text":"late"}`)), jobbatch.ErrTerminal,
		"a terminal incarnation rejects further answers")
	require.Zero(t, env.asyncJobsCount())
	env.logDebtRows(t)
	env.logNodeRows(t, root)
}

// parkingTurn asks one durable question once proceed closes and ends the turn
// with the park outcome, as the real agent run does.
func parkingTurn(t *testing.T, proceed <-chan struct{}) *batchAgentTestFactory {
	t.Helper()
	factory := newBatchAgentTestFactory(newBatchAgentTestTurn(childagent.TurnResult{}, nil))
	factory.useTurn = func(turn *batchAgentTestTurn, host childagent.Host) {
		go func() {
			<-proceed
			ctx := agentcall.WithAskStep(context.Background(), agentcall.AskStep{Calls: 1, Alone: true, ToolCallID: "call-ask"})
			_, err := host.Ask(ctx, 1, "which port?")
			var outcome *agentcall.ParkOutcome
			if !errors.As(err, &outcome) {
				t.Errorf("durable ask did not park: %v", err)
			}
			turn.setRes(childagent.TurnResult{}, err)
			turn.finish()
			turn.exitNow()
		}()
	}
	return factory
}

// An answer accepted before the park is acknowledged is consumed by the
// acknowledgement. Fails if parkOrResolveImpl stops wrapping the port with
// childagent.DriveOnAck.
func TestBatchParkAckDrivesAnEarlyAnswer(t *testing.T) {
	proceed := make(chan struct{})
	factory := parkingTurn(t, proceed)
	var (
		mu     sync.Mutex
		events []jobbatch.EventType
		node   string
		token  int64
		phase  = park.PhaseWaiting
	)
	deps := batchAgentDeps{
		Park: childagent.ParkPortFunc(func(_ context.Context, e jobbatch.Event) error {
			mu.Lock()
			defer mu.Unlock()
			events = append(events, e.Type)
			if e.Type == jobbatch.EventAnswerAccepted {
				phase = park.PhaseAnswered
			}
			return nil
		}),
		ParkRegistry: childagent.NewResumeRegistry(), ParkResumeAttached: true, ParkRouteRevision: 2,
		QuestionPublisher: &batchParkTestPublisher{rig: factory.questionRig()},
		ReadParkAnswer: func(context.Context, resume.QuestionRef) (db.BatchAnswer, bool, error) {
			return db.BatchAnswer{AnswerText: "8080"}, true, nil
		},
		ReadParkImages: func(context.Context, string, string) ([]db.BatchParkImageRow, error) {
			mu.Lock()
			defer mu.Unlock()
			return []db.BatchParkImageRow{{
				NodeID: node, Token: token, Seq: 1,
				State: db.BatchParkImageState{Phase: string(phase), QuestionToken: token, Quiesced: true},
			}}, nil
		},
	}
	e, _, reader, reports := batchAgentTestRun(t, deps, factory)
	require.NoError(t, e.bindChildSession(context.Background(), "child-1"))
	reader.set(false, true)
	mu.Lock()
	node, token = string(e.nodeID), int64(e.snapshotExecutionRequest().Token)
	mu.Unlock()
	close(proceed)

	require.Equal(t, jobbatch.StateCompleted, batchAgentTestReport(t, reports).State)
	want := []jobbatch.EventType{
		jobbatch.EventParkPublished, jobbatch.EventParkAcknowledged,
		jobbatch.EventAnswerAccepted, jobbatch.EventAnswerConsumed,
	}
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(events) == len(want)
	}, 5*time.Second, 5*time.Millisecond)
	mu.Lock()
	require.Equal(t, want, events)
	mu.Unlock()
	require.NoError(t, jobbatch.Disposer(e).Dispose(context.Background()))
}

// A resumed incarnation that asks again keeps the new continuation entry
// after its own settlement. Fails if the registration stops calling
// disownParkResume.
func TestBatchResumedAgentParkingAgainKeepsItsEntry(t *testing.T) {
	proceed := make(chan struct{})
	factory := parkingTurn(t, proceed)
	registry := childagent.NewResumeRegistry()
	require.NoError(t, registry.AdoptRoot("root", []childagent.AdoptedLeaf{{
		Owner: t.Name(), Root: "root", Node: "root.1", QuestionToken: 1, Seq: 1,
		ChildSessionID: "child-1", RouteRevision: 2, ToolCallID: "call-before", Depth: 1,
	}}))
	deps := batchAgentDeps{
		Park:         childagent.ParkPortFunc(func(context.Context, jobbatch.Event) error { return nil }),
		ParkRegistry: registry, ParkResumeAttached: true, ParkRouteRevision: 2,
		QuestionPublisher:       &batchParkTestPublisher{rig: factory.questionRig()},
		ValidateResumeAuthority: func(context.Context, batchAgentRunRequest, *childagent.ResumeEntry) error { return nil },
		ConsumeChildAnswer: func(context.Context, string, string, resume.QuestionRef, int64, message.CreateMessageParams) (message.Message, bool, error) {
			return message.Message{}, true, nil
		},
	}
	e, _, reader, reports := batchAgentTestRun(t, deps, factory)
	reader.set(false, true)
	close(proceed)

	require.Equal(t, jobbatch.StateCompleted, batchAgentTestReport(t, reports).State)
	require.Eventually(t, func() bool {
		select {
		case <-e.finished:
			return true
		default:
			return false
		}
	}, 5*time.Second, 5*time.Millisecond)
	require.NoError(t, jobbatch.Disposer(e).Dispose(context.Background()))
	require.Equal(t, 1, registry.Len(), "the second question stays resumable")
}

// An owner the profile does not name keeps the live hold and its answer, at
// any depth. Fails if askBatchQuestion stops consulting ParkOwner, or still
// refuses depth 2 when it is set.
func TestBatchParkOwnerGateKeepsTheLiveHold(t *testing.T) {
	for _, depth := range []int{1, 2} {
		t.Run(strconv.Itoa(depth), func(t *testing.T) {
			factory := newBatchAgentTestFactory(newBatchAgentTestTurn(childagent.TurnResult{}, nil))
			factory.useTurn = func(turn *batchAgentTestTurn, host childagent.Host) {
				askAndShape(turn, host, depth, "which port?")
			}
			deps := batchAgentDeps{
				Park: childagent.ParkPortFunc(func(_ context.Context, e jobbatch.Event) error {
					t.Errorf("an unnamed owner parked: %v", e.Type)
					return nil
				}),
				ParkResumeAttached: true, ParkRouteRevision: 2,
				ParkOwner: func(context.Context, string) bool { return false },
			}
			e, _, reader, reports := batchAgentTestRun(t, deps, factory)
			reader.set(false, true)
			rig := factory.questionRig()
			require.Eventually(t, func() bool { return len(rig.publishedNotices()) == 1 },
				5*time.Second, 5*time.Millisecond)
			notice := rig.publishedNotices()[0]
			require.Nil(t, notice.Ask, "a live hold writes no durable question")
			require.NoError(t, rig.inject(depth, notice.Sequence, `"8080"`))
			report := batchAgentTestReport(t, reports)
			require.Equal(t, jobbatch.StateCompleted, report.State)
			require.Contains(t, report.Summary, "8080")
			require.NoError(t, jobbatch.Disposer(e).Dispose(context.Background()))
		})
	}
}

// The served profile's exact sink leaves a live hold to the child-only answer.
// Fails if ExactOnly ignores DurableOnly in InjectAgent or in the delivery.
func TestServedExactSinkKeepsTheLiveHoldAnswer(t *testing.T) {
	t.Parallel()
	env, childID, node, _ := heldQuestionChild(t)
	coord := &coordinator{sessions: env.sessions, messages: env.messages}
	coord.subAgentDrivers = toolwrap.NewRegistry()
	bindBatchNodeFacts(t, coord, env.conn, t.TempDir())
	sink, err := batchlife.NewBatchHeldAnswerSinkExact(env.conn, env.install.Runner, batchlife.ExactAnswerDeps{
		Accept: func(context.Context, string, sessionbatch.BatchAcceptAnswerInput) (resume.Receipt, error) {
			return resume.Receipt{}, errors.New("accept must not run")
		},
		Park:     childagent.ParkPortFunc(func(context.Context, jobbatch.Event) error { return nil }),
		Registry: childagent.NewResumeRegistry(),
		ReplayRead: func(context.Context, string, string, resume.QuestionRef) (db.BatchAnswer, bool, error) {
			return db.BatchAnswer{}, false, nil
		},
		ReadImages: func(context.Context, string, string) ([]db.BatchParkImageRow, error) { return nil, nil },
		StopProbe:  func(context.Context, string, string, string, string) (bool, error) { return false, nil },
		Host:       "host-served", DurableOnly: true,
	})
	require.NoError(t, err)
	SetCoordinatorBatchHeldAnswerSink(coord, sink)
	t.Cleanup(func() { SetCoordinatorBatchHeldAnswerSink(coord, nil) })

	watch := watchHeldRun(t, env, node)
	out, err := coord.InjectAgent(t.Context(), env.sessionID, childID, "8080", false)
	require.NoError(t, err)
	require.Contains(t, out, "SAME batch execution")
	watch.note("answer delivered")
	if !assert.Eventually(t, watch.completed, 5*time.Second, 5*time.Millisecond, "the answered node did not complete") {
		t.Log(watch.report())
		t.FailNow()
	}
}

// heldRunWatch records what a held-question test saw while it waited. It only
// reads, and nothing is printed unless the test fails.
type heldRunWatch struct {
	env   *questionInstall
	node  string
	start time.Time

	mu       sync.Mutex
	events   []string
	attempts int
	state    string
	lastErr  error
}

func watchHeldRun(t *testing.T, env *questionInstall, node string) *heldRunWatch {
	t.Helper()
	w := &heldRunWatch{env: env, node: node, start: time.Now()}
	done := make(chan struct{})
	var joined sync.WaitGroup
	joined.Add(1)
	go func() {
		defer joined.Done()
		select {
		case <-env.install.Runner.Faulted():
			w.note("runner faulted")
		case <-done:
		}
	}()
	t.Cleanup(func() {
		close(done)
		joined.Wait()
	})
	return w
}

func (w *heldRunWatch) note(event string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.events = append(w.events, fmt.Sprintf("+%s %s", time.Since(w.start).Round(time.Millisecond), event))
}

// completed reads the node once and notes every change of what it read.
func (w *heldRunWatch) completed() bool {
	var state string
	err := w.env.conn.QueryRowContext(context.Background(),
		`SELECT state FROM batch_nodes WHERE node_id = ?1`, w.node).Scan(&state)
	w.mu.Lock()
	changed := w.attempts == 0 || state != w.state
	w.attempts, w.state, w.lastErr = w.attempts+1, state, err
	w.mu.Unlock()
	if changed {
		w.note("node state " + state)
	}
	return err == nil && state == "completed"
}

func (w *heldRunWatch) report() string {
	var stacks bytes.Buffer
	_ = pprof.Lookup("goroutine").WriteTo(&stacks, 2)
	var b strings.Builder
	w.mu.Lock()
	fmt.Fprintf(&b, "--- held run at +%s: node=%s attempts=%d last_state=%q last_query_err=%v ---\n%s\n",
		time.Since(w.start).Round(time.Millisecond), w.node, w.attempts, w.state, w.lastErr, strings.Join(w.events, "\n"))
	w.mu.Unlock()
	b.WriteString(describeRunnerFault(w.env))
	describeBatchNodes(&b, w.env)
	var keep []string
	for _, g := range strings.Split(stacks.String(), "\n\n") {
		if strings.Contains(g, "batchAgentExecution") || strings.Contains(g, "batchexec") || strings.Contains(g, "session/jobbatch") {
			keep = append(keep, g)
		}
	}
	dump := strings.Join(keep, "\n\n")
	if len(dump) > 40000 {
		dump = dump[:40000] + "\n...(truncated)"
	}
	fmt.Fprintf(&b, "--- batch goroutines: %d ---\n%s\n", len(keep), dump)
	return b.String()
}

// describeRunnerFault names the commit fault and its causes, or says there is none.
func describeRunnerFault(env *questionInstall) string {
	if env.install.Runner == nil {
		return "runner fault: no runner\n"
	}
	faulted := env.install.Runner.FaultErr()
	var fault *jobbatch.CommitFault
	if !errors.As(faulted, &fault) {
		return fmt.Sprintf("runner fault: %v\n", faulted)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "commit fault: %+v\n", fault.Details())
	for _, cause := range fault.Unwrap() {
		fmt.Fprintf(&b, "commit fault cause: %T: %v\n", cause, cause)
	}
	return b.String()
}

// describeBatchNodes reads with a deadline: a stuck commit may hold the writer.
func describeBatchNodes(b *strings.Builder, env *questionInstall) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rows, err := env.conn.QueryContext(ctx,
		`SELECT node_id, kind, state, cause, control_state, outcome_state, outcome_code FROM batch_nodes ORDER BY node_id`)
	if err != nil {
		fmt.Fprintf(b, "batch nodes read failed: %v\n", err)
		return
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var node, kind, state, cause, control, outcome, code string
		if err := rows.Scan(&node, &kind, &state, &cause, &control, &outcome, &code); err != nil {
			fmt.Fprintf(b, "batch node scan failed: %v\n", err)
			return
		}
		fmt.Fprintf(b, "node %s kind=%s state=%s cause=%q control=%s outcome=%s/%s\n", node, kind, state, cause, control, outcome, code)
	}
	if err := rows.Err(); err != nil {
		fmt.Fprintf(b, "batch nodes read failed: %v\n", err)
	}
}

// Without the exact capability an exact-addressed answer reaches the child's
// current held question, and only that one. Fails if InjectAgentExact hands the
// call to the exact sink regardless, or if the sink ignores the expected address.
func TestExactAddressWithoutCapabilityNeedsTheCurrentQuestion(t *testing.T) {
	t.Parallel()
	env, childID, node, token := heldQuestionChild(t)
	coord := &coordinator{sessions: env.sessions, messages: env.messages}
	coord.subAgentDrivers = toolwrap.NewRegistry()
	bindBatchNodeFacts(t, coord, env.conn, t.TempDir())
	sink, err := NewBatchHeldAnswerSink(env.conn, env.install.Runner)
	require.NoError(t, err)
	SetCoordinatorBatchHeldAnswerSink(coord, sink)
	t.Cleanup(func() { SetCoordinatorBatchHeldAnswerSink(coord, nil) })

	var notice string
	require.NoError(t, env.conn.QueryRowContext(t.Context(),
		`SELECT text FROM session_notices WHERE owner = ?1 AND kind = ?2`,
		env.sessionID, session.NoticeKindChildQuestion).Scan(&notice))
	current := tools.AgentExactAddress{
		RootID: "made-up-root", NodeID: node, Token: token,
		Sequence: batchlife.QuestionMarkerSequence(notice), RouteRevision: 1,
	}
	otherNode, otherToken, otherSequence := current, current, current
	otherNode.NodeID += "x"
	otherToken.Token++
	otherSequence.Sequence++
	for _, address := range []tools.AgentExactAddress{otherNode, otherToken, otherSequence} {
		_, err := coord.InjectAgentExact(t.Context(), env.sessionID, childID, address, "wrong")
		require.ErrorContains(t, err, "child_session_id and message only", "address %+v", address)
	}
	var wake int
	require.NoError(t, env.conn.QueryRowContext(t.Context(),
		`SELECT wake FROM session_notices WHERE owner = ?1 AND kind = ?2`,
		env.sessionID, session.NoticeKindChildQuestion).Scan(&wake))
	require.Equal(t, 1, wake, "a mismatch leaves the question unanswered")

	out, err := coord.InjectAgentExact(t.Context(), env.sessionID, childID, current, "8080")
	require.NoError(t, err)
	require.Contains(t, out, "SAME batch execution")
	require.Eventually(t, func() bool {
		var state string
		return env.conn.QueryRowContext(context.Background(),
			`SELECT state FROM batch_nodes WHERE node_id = ?1`, node).Scan(&state) == nil && state == "completed"
	}, 30*time.Second, 5*time.Millisecond, "the live hold was released")
	_, _, _, _, _, answer := env.leaf.snapshot()
	require.Equal(t, "8080", string(answer))

	// No question left: refused, never queued as a mailbox message.
	_, err = coord.InjectAgentExact(t.Context(), env.sessionID, childID, current, "again")
	require.ErrorIs(t, err, ErrBatchHeldAnswerNone)
}
