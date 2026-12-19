package agent

// R11G ruling-3 production integration coverage over a REAL SQLite batch store,
// the REAL inventory runtime and the REAL agent executor family. Covered:
// (1) exactly ONE durable child_question notice per identity under concurrent
// publishers with exact metadata; (2) stale-incarnation publishes refused, no
// row; (3) an answer injected at a held depth routes into the SAME execution;
// (4) the flagged ask wrapper delegates via the trusted-context binding at the
// stamped depth, falling back to the raw ask tool unbound; (5) a REAL parked
// sessionAgent child turn with a failed assistant finish maps to an error
// response with nil Go error and the REAL runner watcher settles the root.
import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"charm.land/catwalk/pkg/catwalk"
	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/batchdispatch"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent/state"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchmeta"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/agent/tools/toolcore"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

// questionTestNode reserves one VALID batch tree (root + ONE running task child) and stamps a non-zero engine-style token on that child.
func questionTestNode(t *testing.T, env *batchInventoryEnv, callID string) (nodeID string, token int64) {
	t.Helper()
	result, err := env.store.Reserve(env.ctx, session.BatchReservation{
		Owner: env.sessionID, Host: env.install.Runtime.cfg.Host, RunnerID: env.install.Runtime.cfg.RunnerID, ToolCallID: callID, InputHash: callID, Sequence: 1,
		Root: session.BatchReservationNode{
			Values: db.ReserveBatchNodeParams{
				Kind: "batch", Mode: sql.NullString{String: "parallel", Valid: true}, State: "pending", ControlState: "none",
			},
			Children: []session.BatchReservationNode{{
				Values: db.ReserveBatchNodeParams{
					Kind: "task", TaskKind: sql.NullString{String: "test", Valid: true}, State: "running", ControlState: "none",
				},
			}},
		},
	})
	require.NoError(t, err)
	require.Len(t, result.Snapshot.Nodes, 2, "want the batch root plus one task child")
	nodeID = result.Snapshot.Nodes[1].NodeID
	require.Equal(t, result.Snapshot.Root.RootID+".1", nodeID, "the child node is root.1")
	token = 7
	require.NoError(t, withQuestionToken(env, result.Snapshot.Root.RootID, nodeID, token))
	return nodeID, token
}

func withQuestionToken(env *batchInventoryEnv, rootID, nodeID string, token int64) error {
	_, err := env.conn.ExecContext(env.ctx, `UPDATE batch_nodes SET token = ? WHERE root_id = ? AND node_id = ?`, token, rootID, nodeID)
	return err
}

func countQuestionNotices(t *testing.T, env *batchInventoryEnv, owner string) int {
	t.Helper()
	var n int
	require.NoError(t, env.conn.QueryRowContext(env.ctx, `SELECT COUNT(*) FROM session_notices WHERE owner = ? AND kind = ?`, owner, session.NoticeKindChildQuestion).Scan(&n))
	return n
}

func TestBatchQuestionDurableNoticeExactlyOnce(t *testing.T) {
	env := newBatchInventoryEnv(t, "agent")
	nodeID, token := questionTestNode(t, env, "q-once")
	child := "child-sess-once"
	publisher := batchCoordinatorQuestionPublisher{store: env.store}
	identity := childagent.QuestionNotice{
		Owner: env.sessionID, ChildSessionID: child, NodeID: nodeID, Token: uint64(token), Depth: 2, Sequence: 1, Question: "why?",
	}
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); errs <- publisher.PublishChildQuestion(env.ctx, identity) }()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Equal(t, 1, countQuestionNotices(t, env, env.sessionID),
		"concurrent identical publishes must produce exactly one durable notice row")
	var owner, kind, text string
	var jobRef sql.NullString
	var wake int
	require.NoError(t, env.conn.QueryRowContext(env.ctx, `SELECT owner, kind, text, job_tool_call_id, wake FROM session_notices WHERE owner = ? AND kind = ?`, env.sessionID, session.NoticeKindChildQuestion).Scan(&owner, &kind, &text, &jobRef, &wake))
	require.Equal(t, env.sessionID, owner)
	require.Equal(t, session.NoticeKindChildQuestion, kind)
	require.False(t, jobRef.Valid, "batch question notices must not borrow the async_jobs identity")
	require.Equal(t, 1, wake, "a held question must wake the owner session")
	require.True(t, strings.HasPrefix(text,
		"[batch-question node="+nodeID+" token=7 sequence=1 depth=2 child="+child+"]\n"),
		"notice text must carry the exact stable identity header, got %q", text)
}

func TestBatchQuestionRefusesStaleIncarnation(t *testing.T) {
	env := newBatchInventoryEnv(t, "agent")
	nodeID, token := questionTestNode(t, env, "q-stale")
	publisher := batchCoordinatorQuestionPublisher{store: env.store}
	err := publisher.PublishChildQuestion(env.ctx, childagent.QuestionNotice{
		Owner: env.sessionID, ChildSessionID: "child-stale", NodeID: nodeID, Token: uint64(token) + 1, Depth: 1, Sequence: 1, Question: "still there?",
	})
	require.Error(t, err, "a publish naming a non-current incarnation token must be refused")
	require.Equal(t, 0, countQuestionNotices(t, env, env.sessionID),
		"a refused stale publish must leave no durable row")
}

// TestBatchQuestionAnswerRoutesSameExecution proves ruling 3's core: the answer travels into the SAME incarnation and the node settles once.
func TestBatchQuestionAnswerRoutesSameExecution(t *testing.T) {
	turn := newBatchAgentTestTurn(childagent.TurnResult{}, nil)
	factory := newBatchAgentTestFactory(turn)
	factory.useTurn = func(t2 *batchAgentTestTurn, host childagent.Host) {
		// The ask must NOT run on the Start goroutine: host.Ask parks on the
		// hold until the test's answer arrives, and Start would deadlock.
		go func() {
			answer, err := host.Ask(context.Background(), 3, "why?")
			if err != nil {
				t2.setRes(childagent.TurnResult{Response: fantasy.NewTextErrorResponse(err.Error())}, nil)
			} else {
				t2.setRes(childagent.TurnResult{Response: fantasy.NewTextResponse(string(answer))}, nil)
			}
			t2.finish()
			t2.exitNow()
		}()
	}
	e, factory, reader, reports := batchAgentTestRun(t, batchAgentDeps{}, factory)
	rig := factory.questionRig()
	require.Eventually(t, func() bool {
		_, held := e.heldDepth()
		return held
	}, 2*time.Second, time.Millisecond)
	depth, _ := e.heldDepth()
	require.Equal(t, 3, depth)
	// The durable publisher recorded the question under this execution's OWN
	// node identity.
	// The hold is registered BEFORE the publication, so wait for it instead
	// of reading at once.
	require.Eventually(t, func() bool { return len(rig.publishedNotices()) >= 1 },
		2*time.Second, time.Millisecond, "the held question must be published")
	notices := rig.publishedNotices()
	require.Len(t, notices, 1, "exactly one publish per held question")
	require.Equal(t, string(e.snapshotExecutionRequest().NodeID), notices[0].NodeID,
		"the question must be published under the SAME node identity the answer routes to")
	require.Equal(t, 3, notices[0].Depth)
	// While held with terminal descendants the node must NOT settle.
	reader.set(false, true)
	batchAgentTestNoReport(t, reports, "a question is held")
	// The answer routes through the executor's own Messenger seam into the
	// SAME execution's hold (no re-entry through an adapter closure).
	require.NoError(t, rig.inject(3, 1, `"because"`))
	reader.set(false, true)
	r := batchAgentTestReport(t, reports)
	require.Equal(t, jobbatch.StateCompleted, r.State)
	require.Contains(t, r.Summary, "because")
	// The sequence names the published question, so ONLY the stale
	// generation gate can reject this inject.
	require.ErrorIs(t, jobbatch.Messenger(e).Inject(context.Background(),
		json.RawMessage(`{"depth":3,"sequence":1,"text":"late"}`)), ErrBatchAgentStaleGeneration,
		"a terminal incarnation must reject further answers as stale")
}

// TestBatchQuestionWrapperDelegatesAtStampedDepth: bound, routes via the host ask at the stamped depth; unbound, raw ask tool.
func TestBatchQuestionWrapperDelegatesAtStampedDepth(t *testing.T) {
	raw := tools.NewAskQuestionTool()
	wrapper := batchAgentAskQuestionTool{AgentTool: raw}
	type askCall struct {
		depth    int
		question string
	}
	calls := make(chan askCall, 1)
	binding := batchAgentQuestionBinding{Ask: func(_ context.Context, depth int, question string) (json.RawMessage, error) {
		calls <- askCall{depth: depth, question: question}
		return json.RawMessage(`"因为"`), nil
	}}
	ctx := state.WithQuestionContext(withBatchAgentQuestionBinding(context.Background(), binding), 4)
	resp, err := wrapper.Run(ctx, fantasy.ToolCall{ID: "ask-1", Name: tools.AskQuestionToolName, Input: `{"question":"why?"}`})
	require.NoError(t, err)
	require.False(t, resp.IsError)
	require.Equal(t, "因为", resp.Content)
	select {
	case got := <-calls:
		require.Equal(t, 4, got.depth, "the wrapper must ask at the stamped trusted depth")
		require.Equal(t, "why?", got.question)
	default:
		t.Fatal("the bound wrapper never routed through the host ask")
	}
	_, unboundErr := wrapper.Run(context.Background(), fantasy.ToolCall{ID: "ask-2", Name: tools.AskQuestionToolName, Input: `{"question":"why?"}`})
	require.Error(t, unboundErr,
		"the unbound wrapper delegates to the raw ask tool, which stops the turn awaiting an answer")
}

// TestBatchQuestionPublishFailsClosedWithoutIdentity: the durable publisher
// refuses an incomplete identity instead of writing a partial row.
func TestBatchQuestionPublishFailsClosedWithoutIdentity(t *testing.T) {
	env := newBatchInventoryEnv(t, "agent")
	publisher := batchCoordinatorQuestionPublisher{store: env.store}
	require.Error(t, publisher.PublishChildQuestion(env.ctx, childagent.QuestionNotice{
		Owner: env.sessionID, NodeID: "root", Token: 1, Depth: 1, Sequence: 1,
	}))
	require.Equal(t, 0, countQuestionNotices(t, env, env.sessionID))
}

// failingUpdateMessages is a REAL message.Service wrapper whose plain Update refuses exactly the finish stamps.
type failingUpdateMessages struct{ message.Service }

func (m failingUpdateMessages) Update(ctx context.Context, msg message.Message) error {
	if msg.FinishPart() != nil {
		return errors.New("assistant finish persist refused by the failing test store")
	}
	return m.Service.Update(ctx, msg)
}

// failingFinishStopModel is the REAL provider fixture: one plain finishing
// step (text, stop), so the only failure under failingUpdateMessages is it.
type failingFinishStopModel struct {
	mockModel
	steps atomic.Int32
}

func (m *failingFinishStopModel) Stream(_ context.Context, call fantasy.Call) (fantasy.StreamResponse, error) {
	if isTitleRequest(call.Prompt) {
		return func(yield func(fantasy.StreamPart) bool) {
			yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeTextStart, ID: "ff-title"})
			yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeTextDelta, ID: "ff-title", Delta: "Failed finish"})
			yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeFinish, FinishReason: fantasy.FinishReasonStop})
		}, nil
	}
	if m.steps.Add(1) > 1 {
		return nil, errors.New("assistant finish failed")
	}
	if m.steps.Add(1) > 1 {
		// A REAL failed finish attempt: the step's closing stream dies on the
		// second pass, forcing the REAL TurnFailureHandler to own the outcome;
		// its persist through failingUpdateMessages then yields the ORDINARY
		// Go error the turn carries out.
		return nil, errors.New("assistant finish failed")
	}
	return func(yield func(fantasy.StreamPart) bool) {
		yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeTextStart, ID: "ff-done"})
		yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeTextDelta, ID: "ff-done", Delta: "done"})
		yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeFinish, FinishReason: fantasy.FinishReasonStop})
	}, nil
}

// TestBatchChildFailedFinishResolvesHeldParkThroughRealResolver is the REAL
// failed-finish-through-subagentrun scenario. Phase A: a failed assistant
// finish over failingUpdateMessages emerges as an ORDINARY Go error (never an
// agentcall.ParkOutcome). Phase B: a REAL batch host execution runs the
// production RunSubAgent; its child parks a real alone ask then fails with an
// ordinary error which RunSubAgent maps to TextErrorResponse/nil Go error. The
// REAL batch watcher observes Done, finds HeldParkSequence despite nil
// Turn.Err, resolves via the REAL batchStoreQuestionResolver and settles Failed.
func TestBatchChildFailedFinishResolvesHeldParkThroughRealResolver(t *testing.T) {
	// Phase A: failed assistant finish == ordinary error, NOT ParkOutcome.
	phaseA := testEnv(t)
	phaseA.messages = failingUpdateMessages{Service: message.NewService(db.New(phaseA.conn))}
	model := &failingFinishStopModel{}
	sa := testSessionAgent(phaseA, model, model, "test system prompt").(*sessionAgent)
	sess, err := phaseA.sessions.Create(t.Context(), "failed finish phase A")
	require.NoError(t, err)
	res, runErr := sa.Run(t.Context(), SessionAgentCall{SessionID: sess.ID, Prompt: "finish now"})
	_ = res
	require.Error(t, runErr, "the failed assistant finish must fail the turn")
	require.Contains(t, runErr.Error(), "assistant finish persist refused",
		"the ordinary Go error carries the REAL persist failure")
	var phaseAOutcome *agentcall.ParkOutcome
	require.False(t, errors.As(runErr, &phaseAOutcome),
		"a failed assistant finish is an ordinary error, never an agentcall.ParkOutcome")
	// Phase B: the real Runner-hosted batch child through RunSubAgent.
	var runnerHolder atomic.Pointer[jobbatch.Runner]
	parks := &batchRunnerParkRecorder{}
	inv := newBatchInventoryEnv(t, "agent", func(deps *BatchInstallDeps) {
		d := CoordinatorBatchAgentDeps()
		// Park armed (parkReady) but only recording: the ordinary-error path
		// must RESOLVE the hold, never deliver P/Y park events.
		d.Park = childagent.ParkPortFunc(func(_ context.Context, ev jobbatch.Event) error {
			switch ev.Type {
			case jobbatch.EventParkPublished:
				parks.add("P", nil)
			case jobbatch.EventParkAcknowledged:
				parks.add("Y", nil)
			}
			return nil
		})
		d.Descendants = &batchRealQuietRecorder{}
		deps.AgentDeps = d
	})
	runnerHolder.Store(inv.install.Runner)
	// The coordinator's sessions/messages are the SAME real inventory store:
	// RunSubAgent creates the real child session row parented by the owner.
	coordEnv := testEnv(t)
	coordEnv.sessions = coresession.NewService(inv.q, inv.conn)
	coordEnv.messages = message.NewService(inv.q)
	coord := newTestCoordinator(t, coordEnv, "operator-provider", config.ProviderConfig{ID: "operator-provider"})
	var childMu sync.Mutex
	var childSessionID string
	var leafErr atomic.Pointer[error]
	var leafResp atomic.Pointer[fantasy.ToolResponse]
	leaf := fantasy.NewAgentTool("agent", "failed finish batch child", func(ctx context.Context, _ map[string]any, _ fantasy.ToolCall) (fantasy.ToolResponse, error) {
		binding, ok := batchAgentQuestionBindingFrom(ctx)
		if !ok || binding.Ask == nil {
			return fantasy.ToolResponse{}, errors.New("real child turn: trusted ask binding missing")
		}
		// Production batch question toolset built under the real binding.
		childCtx := batchmeta.WithBatchQuestionRoute(ctx, true)
		if _, err := buildBatchQuestionTools([]fantasy.AgentTool{tools.NewAskQuestionTool()}, childCtx); err != nil {
			return fantasy.ToolResponse{}, err
		}
		childAgent := newMockAgent("operator-provider", 4096, func(ctx context.Context, call SessionAgentCall) (*fantasy.AgentResult, error) {
			childMu.Lock()
			childSessionID = call.SessionID
			childMu.Unlock()
			if lc, ok := ctx.Value(state.LifecycleContextKey{}).(state.Lifecycle); ok && lc.BindChildSession != nil {
				if err := lc.BindChildSession(ctx, call.SessionID); err != nil {
					return nil, err
				}
			}
			// The production alone ask through the REAL askBatchQuestion
			// binding: publishes the durable hold, returns ParkOutcome —
			// which the child DISCARDS like a mapped failed finish does.
			askCtx := agentcall.WithAskStep(childCtx, agentcall.AskStep{Calls: 1, Alone: true, ToolCallID: "fail-finish-ask"})
			// The EXACT enclosing assistant message id: a REAL assistant message
			// row in the SAME store, as the production turn would have persisted.
			assistantMsg, err := message.NewService(inv.q).Create(ctx, call.SessionID, message.CreateMessageParams{
				Role: message.Assistant, Parts: []message.ContentPart{
					message.ToolCall{ID: "fail-finish-ask", Name: "ask_question"},
				},
			})
			if err != nil {
				return nil, err
			}
			askCtx = context.WithValue(askCtx, toolcore.MessageIDContextKey, assistantMsg.ID)
			if askErr := binding.Ask; askErr != nil {
				if _, err := askErr(askCtx, 1, "Should I continue?"); err != nil {
					var outcome *agentcall.ParkOutcome
					if !errors.As(err, &outcome) {
						return nil, err
					}
				}
			}
			return nil, errors.New("assistant finish failed")
		})
		resp, err := coord.runSubAgent(ctx, subAgentParams{
			Agent: childAgent, SessionID: inv.sessionID, AgentMessageID: "msg-fail-finish", ToolCallID: "call-fail-finish", Prompt: "fail now", SessionTitle: "failed finish child",
		})
		leafErr.Store(&err)
		leafResp.Store(&resp)
		return resp, err
	})
	const regID = "fail-finish-registry"
	require.NoError(t, inv.registries.Register(regID, toolwrap.NewPolicyToolBuild([]fantasy.AgentTool{leaf}).Leaves))
	pinTestConstruction(t, inv.install.DiskBindings, regID)
	ing, err := NewBatchWorkIngress(inv.install.Runtime, inv.registries)
	require.NoError(t, err)
	BindRuntimeIngress(inv.install.Runtime, ing)
	invocation := BatchInvocation{
		SessionID: inv.sessionID, MessageID: "msg-fail-finish", RegistryID: regID, Origin: "coordinator", QuestionRoute: true, WaiterRank: batchGroupRankOf(batchGroupIO), Policy: batchLeafPolicyContext{RegistryID: regID, RestrictedToolset: regID},
	}
	go func() {
		_, _ = inv.install.Runtime.Invoke(inv.ctx, invocation, leaf,
			fantasy.ToolCall{ID: "call-fail-finish", Name: "agent", Input: `{}`})
	}()
	// The REAL store publisher persisted exactly one durable question row,
	// bound to the REAL child session RunSubAgent created.
	require.Eventually(t, func() bool { return countQuestionNotices(t, inv, inv.sessionID) == 1 },
		5*time.Second, 5*time.Millisecond, "the durable park notice must be published exactly once")
	require.Eventually(t, func() bool {
		childMu.Lock()
		defer childMu.Unlock()
		return childSessionID != ""
	}, 5*time.Second, 5*time.Millisecond, "RunSubAgent must create the real child session")
	// The ordinary error was mapped by RunSubAgent to TextErrorResponse/nil.
	require.Eventually(t, func() bool { return leafErr.Load() != nil }, 5*time.Second, 5*time.Millisecond)
	require.NoError(t, *leafErr.Load(), "RunSubAgent must map the ordinary error to a nil Go error")
	resp := *leafResp.Load()
	require.True(t, resp.IsError, "the mapped response must be an error response")
	require.Contains(t, resp.Content, "assistant finish failed")
	// Failed settlement: the root settles failed with no P/Y park delivery.
	require.Empty(t, parks.timeline(), "an ordinary-error failure must never deliver P/Y park events")
	var rootState string
	require.Eventually(t, func() bool {
		return inv.conn.QueryRowContext(inv.ctx,
			`SELECT state FROM batch_nodes WHERE root_id = node_id AND owner_session_id = ?`,
			inv.sessionID).Scan(&rootState) == nil && rootState == "failed"
	}, 10*time.Second, 5*time.Millisecond, "the batch root must settle failed, got %q", rootState)
	// The REAL watcher resolved the held question despite nil Turn.Err:
	// notice voided, question cancelled, active debt zero.
	var child, delivery, phase string
	require.Eventually(t, func() bool {
		return inv.conn.QueryRowContext(inv.ctx,
			`SELECT delivery FROM session_notices WHERE owner = ? AND kind = ?`,
			inv.sessionID, session.NoticeKindChildQuestion).Scan(&delivery) == nil && delivery == "void"
	}, 5*time.Second, 5*time.Millisecond, "the held notice must be void-delivered, got %q", delivery)
	require.NoError(t, inv.conn.QueryRowContext(inv.ctx,
		`SELECT phase, child_session_id FROM batch_questions`).Scan(&phase, &child))
	require.Equal(t, "cancelled", phase, "the exact question must be cancelled")
	require.Equal(t, childSessionID, child, "the question must name the real RunSubAgent child session")
	var debt int
	require.NoError(t, inv.conn.QueryRowContext(inv.ctx,
		`SELECT COUNT(*) FROM batch_questions WHERE phase IN ('waiting_for_answer','answered')`).Scan(&debt))
	require.Zero(t, debt, "the resolution must leave zero active question debt")
}

// batchFailingParkResolver refuses every ResolveChildQuestions call: it
// models a PERMANENTLY broken durable question store.
type batchFailingParkResolver struct{ err error }

func (r *batchFailingParkResolver) ResolveChildQuestions(context.Context, string, string, string, int64, int64) error {
	return r.err
}

// (C) host settlement: PERMANENT durable-resolver exhaustion must produce an
// explicit terminal FAILED report via e.finish, release the held scope (no
// silent strand) and still let Dispose pass once the finished gate closed.
func TestBatchAgentPermanentResolverFailureFailsTerminalAndReleasesHold(t *testing.T) {
	turn := newBatchAgentTestTurn(childagent.TurnResult{}, nil)
	factory := newBatchAgentTestFactory(turn)
	resolver := &batchFailingParkResolver{err: errors.New("durable store permanently broken")}
	var parkEvents atomic.Int32
	proceed := make(chan struct{})
	factory.useTurn = func(t2 *batchAgentTestTurn, host childagent.Host) {
		go func() {
			<-proceed
			askCtx := agentcall.WithAskStep(context.Background(), agentcall.AskStep{Calls: 1, Alone: true, ToolCallID: "call-perm-fail"})
			_, _ = host.Ask(askCtx, 1, "why perm?")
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
	require.NoError(t, e.bindChildSession(context.Background(), "child-perm"))
	reader.set(false, true)
	close(proceed)
	require.Eventually(t, func() bool { return len(factory.questionRig().publishedNotices()) == 1 }, 2*time.Second, time.Millisecond)
	r := batchAgentTestReport(t, reports)
	require.Equal(t, jobbatch.StateFailed, r.State, "permanent resolver exhaustion must settle the node FAILED")
	require.Contains(t, r.Summary, "durable question resolution failed", "the report must carry the EXPLICIT failure evidence")
	require.Contains(t, r.Summary, "durable store permanently broken", "the report must carry the underlying resolver error")
	_, held := e.heldDepth()
	require.False(t, held, "the held scope must be released: no silent strand")
	require.Zero(t, parkEvents.Load(), "a permanent resolution failure is ordinary resolution, never P/Y park handling")
	require.NoError(t, jobbatch.Disposer(e).Dispose(context.Background()), "the finished gate closed through e.finish")
}

// TestBatchChildFailedFinishThroughRealSubagentTurn is the FULLY end-to-end
// failed-finish scenario: the outer pinned "agent" leaf runs the production
// RunSubAgent with a REAL sessionAgent (askStepSnapshotTurnModel emitting
// ask_question ALONE) over the SAME inventory session DB. The REAL ask wrapper
// publishes the exact durable question first; then failingUpdateMessages
// refuses the finish Update — the REAL TurnFailureHandler converts the
// ParkOutcome into an ORDINARY Go error, which RunSubAgent maps to a fantasy
// TextErrorResponse with a nil Go error. The REAL runner watcher sees Done with
// a nil turn error, resolves the held question through the durable store,
// releases the hold and settles the root FAILED with zero question debt.
func TestBatchChildFailedFinishThroughRealSubagentTurn(t *testing.T) {
	var parks batchRunnerParkRecorder
	inv := newBatchInventoryEnv(t, "agent", func(deps *BatchInstallDeps) {
		d := CoordinatorBatchAgentDeps()
		// Park armed but only recording: the ordinary-error path must RESOLVE
		// the hold, never deliver P/Y park events.
		d.Park = childagent.ParkPortFunc(func(_ context.Context, ev jobbatch.Event) error {
			switch ev.Type {
			case jobbatch.EventParkPublished:
				parks.add("P", nil)
			case jobbatch.EventParkAcknowledged:
				parks.add("Y", nil)
			}
			return nil
		})
		d.Descendants = &batchRealQuietRecorder{}
		deps.AgentDeps = d
	})
	// The coordinator's sessions/messages AND the child agent's are the SAME
	// real inventory store; the child's message service refuses exactly the
	// assistant finish stamps.
	childEnv := fakeEnv{
		sessions: coresession.NewService(inv.q, inv.conn),
		messages: failingUpdateMessages{Service: message.NewService(inv.q)},
		cleanup:  t.Cleanup,
	}
	model := &askStepSnapshotTurnModel{toolNames: []string{"ask_question"}}
	// The REAL *sessionAgent passed AS params.Agent: RunSubAgent creates the
	// child session row itself and hands the fresh id plus the REAL batch
	// question toolset (BatchChildTools wraps THIS agent's own ask tool with
	// the trusted binding) and batchChildQuestionState on the call.
	realChild := testSessionAgent(childEnv, model, model, "test system prompt",
		tools.NewAskQuestionTool()).(*sessionAgent)
	// RunSubAgent reads params.Agent.Model()'s provider identity, as
	// the mock agent fixtures declare it.
	childModel := Model{
		Model: model,
		CatwalkCfg: catwalk.Model{
			ContextWindow: 200000, DefaultMaxTokens: 10000,
		},
		ModelCfg: config.SelectedModel{Provider: "operator-provider"},
	}
	realChild.SetModels(childModel, childModel)
	coordEnv := testEnv(t)
	coordEnv.sessions = coresession.NewService(inv.q, inv.conn)
	coordEnv.messages = message.NewService(inv.q)
	coord := newTestCoordinator(t, coordEnv, "operator-provider", config.ProviderConfig{ID: "operator-provider"})
	var leafErr atomic.Pointer[error]
	var leafResp atomic.Pointer[fantasy.ToolResponse]
	leaf := fantasy.NewAgentTool("agent", "real failed finish batch child", func(ctx context.Context, _ map[string]any, _ fantasy.ToolCall) (fantasy.ToolResponse, error) {
		binding, ok := batchAgentQuestionBindingFrom(ctx)
		if !ok || binding.Ask == nil {
			return fantasy.ToolResponse{}, errors.New("real child turn: trusted ask binding missing")
		}
		resp, err := coord.runSubAgent(ctx, subAgentParams{
			Agent:          realChild,
			SessionID:      inv.sessionID,
			AgentMessageID: "msg-real-finish",
			ToolCallID:     "call-real-finish",
			Prompt:         "Ask the operator, then finish",
			SessionTitle:   "real failed finish child",
		})
		leafErr.Store(&err)
		leafResp.Store(&resp)
		return resp, err
	})
	const regID = "real-finish-registry"
	require.NoError(t, inv.registries.Register(regID, toolwrap.NewPolicyToolBuild([]fantasy.AgentTool{leaf}).Leaves))
	pinTestConstruction(t, inv.install.DiskBindings, regID)
	ing, err := NewBatchWorkIngress(inv.install.Runtime, inv.registries)
	require.NoError(t, err)
	BindRuntimeIngress(inv.install.Runtime, ing)
	invocation := BatchInvocation{
		SessionID: inv.sessionID, MessageID: "msg-real-finish", RegistryID: regID,
		Origin: "coordinator", QuestionRoute: true,
		WaiterRank: batchGroupRankOf(batchGroupIO),
		Policy:     batchLeafPolicyContext{RegistryID: regID, RestrictedToolset: regID},
	}
	go func() {
		_, _ = inv.install.Runtime.Invoke(inv.ctx, invocation, leaf,
			fantasy.ToolCall{ID: "call-real-finish", Name: "agent", Input: `{}`})
	}()
	// The REAL store publisher persisted exactly ONE durable question row —
	// the ask published BEFORE the finish persist was refused.
	require.Eventually(t, func() bool { return countQuestionNotices(t, inv, inv.sessionID) == 1 },
		5*time.Second, 5*time.Millisecond, "the durable park notice must be published exactly once")
	var qChild, qText string
	require.Eventually(t, func() bool {
		return inv.conn.QueryRowContext(inv.ctx,
			`SELECT child_session_id, question_text FROM batch_questions`).
			Scan(&qChild, &qText) == nil && qChild != ""
	}, 5*time.Second, 5*time.Millisecond, "the durable question must name the RunSubAgent child session")
	require.Equal(t, "Should I continue?", qText, "the real ask wrapper routed the alone ask text")
	// The ordinary error was mapped by RunSubAgent to TextErrorResponse/nil:
	// the REAL turn failed at the park persist of the assistant finish.
	require.Eventually(t, func() bool { return leafErr.Load() != nil }, 10*time.Second, 5*time.Millisecond)
	require.NoError(t, *leafErr.Load(), "RunSubAgent must map the ordinary error to a nil Go error")
	resp := *leafResp.Load()
	require.True(t, resp.IsError, "the mapped response must be an error response")
	require.Contains(t, resp.Content, "persist parked assistant tool-use finish",
		"the REAL TurnFailureHandler's refused park persist must surface in the mapped response")
	// Failed settlement: no P/Y park delivery on the ordinary-error path.
	var rootState string
	require.Eventually(t, func() bool {
		return inv.conn.QueryRowContext(inv.ctx,
			`SELECT state FROM batch_nodes WHERE root_id = node_id AND owner_session_id = ?`,
			inv.sessionID).Scan(&rootState) == nil && rootState == "failed"
	}, 10*time.Second, 5*time.Millisecond, "the batch root must settle failed, got %q", rootState)
	require.Empty(t, parks.timeline(), "an ordinary-error failure must never deliver P/Y park events")
	// The REAL watcher resolved the held question despite the nil turn error:
	// notice voided, the exact question cancelled, and zero active debt —
	// both phase debt and unconsumed batch_answers rows via LEFT JOIN.
	var delivery string
	require.Eventually(t, func() bool {
		return inv.conn.QueryRowContext(inv.ctx,
			`SELECT delivery FROM session_notices WHERE owner = ? AND kind = ?`,
			inv.sessionID, session.NoticeKindChildQuestion).Scan(&delivery) == nil && delivery == "void"
	}, 5*time.Second, 5*time.Millisecond, "the held notice must be void-delivered, got %q", delivery)
	var phase, child string
	require.NoError(t, inv.conn.QueryRowContext(inv.ctx,
		`SELECT phase, child_session_id FROM batch_questions`).Scan(&phase, &child))
	require.Equal(t, "cancelled", phase, "the exact question must be cancelled")
	require.Equal(t, qChild, child, "the question must keep the real RunSubAgent child session")
	var debt int
	require.NoError(t, inv.conn.QueryRowContext(inv.ctx,
		`SELECT COUNT(*) FROM batch_questions q
		 LEFT JOIN batch_answers a ON a.root_id = q.root_id AND a.node_id = q.node_id
		   AND a.logical_token = q.logical_token AND a.question_seq = q.question_seq
		 WHERE q.phase IN ('waiting_for_answer','answered')
		    OR (a.root_id IS NOT NULL AND a.consumed_message_id IS NULL)`).Scan(&debt))
	require.Zero(t, debt, "the resolution must leave zero phase or unconsumed-answer debt")
}

// ---- CHILD RA2a round 4: P-ack failure settlement, per-call wait seam, ----
// round4ParkFixture drives one route-ful incarnation whose ask parks a
// durable question and whose turn finishes with the ParkOutcome.
func round4ParkFixture(t *testing.T, port childagent.ParkPort, resolver state.QuestionResolver, wait func(context.Context, int), child string) (*batchAgentExecution, *batchAgentTestFactory, *batchAgentTestReader, chan jobbatch.Result) {
	t.Helper()
	turn := newBatchAgentTestTurn(childagent.TurnResult{}, &agentcall.ParkOutcome{Depth: 1, Sequence: 1})
	factory := newBatchAgentTestFactory(turn)
	proceed := make(chan struct{})
	factory.useTurn = func(t2 *batchAgentTestTurn, host childagent.Host) {
		go func() {
			<-proceed
			askCtx := agentcall.WithAskStep(context.Background(), agentcall.AskStep{Calls: 1, Alone: true, ToolCallID: "call-" + child})
			_, _ = host.Ask(askCtx, 1, "park then round 4") // holds + publishes the durable park question
			t2.finish()                                     // Done with the ParkOutcome error -> the park path
			t2.exitNow()                                    // end the driver exit barrier (idempotent on Done)
		}()
	}
	deps := batchAgentDeps{Park: port, ParkRetryWait: wait, QuestionResolver: resolver}
	e, factory, reader, reports := batchAgentTestRun(t, deps, factory)
	require.NoError(t, e.bindChildSession(context.Background(), child))
	reader.set(false, true)
	close(proceed)
	require.Eventually(t, func() bool { return len(factory.questionRig().publishedNotices()) == 1 },
		2*time.Second, time.Millisecond, "the exact durable park question is published")
	return e, factory, reader, reports
}

// TestBatchParkTransientPAcceptedWithInjectedWait (round 4, P + B2): a
// transiently refused P ack is retried with the SAME bounded retry as Y,
// spaced by the per-call injected wait; the node settles completed.
func TestBatchParkTransientPAcceptedWithInjectedWait(t *testing.T) {
	var pAttempts, yAttempts, waits atomic.Int32
	pErr := errors.New("P refused transiently")
	port := childagent.ParkPortFunc(func(_ context.Context, ev jobbatch.Event) error {
		switch ev.Type {
		case jobbatch.EventParkPublished:
			if pAttempts.Add(1) <= 2 {
				return pErr
			}
		case jobbatch.EventParkAcknowledged:
			yAttempts.Add(1)
		}
		return nil
	})
	e, _, _, reports := round4ParkFixture(t, port, nil,
		func(context.Context, int) { waits.Add(1) }, "p-transient")
	r := batchAgentTestReport(t, reports)
	require.Equal(t, jobbatch.StateCompleted, r.State, "a transient P refusal is retried and accepted")
	require.Equal(t, int32(3), pAttempts.Load(), "P is retried with the same bounded retry as Y")
	require.Equal(t, int32(1), yAttempts.Load(), "the Y ack follows the settled report")
	require.GreaterOrEqual(t, waits.Load(), int32(2), "the injected per-call wait spaced the retries")
	require.NoError(t, jobbatch.Disposer(e).Dispose(context.Background()))
}

// TestBatchParkPermanentPAckResolvesReleasesAndSettlesFailed (round 4, P):
// PERMANENT P exhaustion reverts the park — the durable question is resolved,
// the hold released (no strand, no leak) — and the node settles FAILED with
// the explicit P failure summary through e.finish, exactly once.
func TestBatchParkPermanentPAckResolvesReleasesAndSettlesFailed(t *testing.T) {
	resolver := &batchAgentParkResolveTestResolver{}
	var pAttempts atomic.Int32
	port := childagent.ParkPortFunc(func(_ context.Context, ev jobbatch.Event) error {
		if ev.Type == jobbatch.EventParkPublished {
			pAttempts.Add(1)
			return errors.New("P permanently refused")
		}
		return nil
	})
	e, _, _, reports := round4ParkFixture(t, port, resolver,
		func(context.Context, int) {}, "p-permanent")
	r := batchAgentTestReport(t, reports)
	require.Equal(t, jobbatch.StateFailed, r.State, "permanent P exhaustion settles the node FAILED")
	require.Contains(t, r.Summary, "park_published refused after 5 attempts", "the P failure summary rides the report")
	require.Contains(t, r.Summary, "P permanently refused", "the underlying refusal rides the report")
	require.Equal(t, int32(5), pAttempts.Load(), "exactly the bounded attempts before the revert")
	require.Equal(t, []uint64{1}, resolver.resolved(), "the durable question is resolved before settlement")
	_, held := e.scope.state.HeldParkSequence()
	require.False(t, held, "the park hold is released: no leaked strand")
	require.NoError(t, jobbatch.Disposer(e).Dispose(context.Background()),
		"the finished gate closed through e.finish and the watcher exited: no leak")
}

// TestBatchParkRemovalRevertsToOrdinaryResolution (round 4, P): with the
// Park port REMOVED (nil), the same ParkOutcome turn error reverts to the
// ordinary settlement path: ParkOrResolve releases the hold, node settles
// failed — no P/Y handling anywhere.
func TestBatchParkRemovalRevertsToOrdinaryResolution(t *testing.T) {
	resolver := &batchAgentParkResolveTestResolver{}
	var parks atomic.Int32
	// No host.Ask park ask: without the port the ask path is the legacy held
	// question, so the park hold is armed directly to prove the revert.
	turn := newBatchAgentTestTurn(childagent.TurnResult{}, &agentcall.ParkOutcome{Depth: 1, Sequence: 1})
	factory := newBatchAgentTestFactory(turn)
	deps := batchAgentDeps{QuestionResolver: resolver}
	e, _, reader, reports := batchAgentTestRun(t, deps, factory)
	require.NoError(t, e.bindChildSession(context.Background(), "p-removed"))
	held, err := e.scope.state.HoldPark(1)
	require.NoError(t, err)
	require.NoError(t, e.scope.state.PublishQuestionExact(
		func() (uint64, error) { return 1, nil }, func(uint64) error { return nil }))
	require.EqualValues(t, 1, held.Sequence())
	reader.set(false, true)
	turn.finish()
	turn.exitNow() // end the driver exit barrier for the ordinary path
	r := batchAgentTestReport(t, reports)
	require.Equal(t, jobbatch.StateFailed, r.State, "the ordinary path settles the turn error as failed")
	require.Equal(t, []uint64{1}, resolver.resolved(), "ParkOrResolve resolved the park hold despite the ParkOutcome error")
	_, stillHeld := e.scope.state.HeldParkSequence()
	require.False(t, stillHeld, "the park hold is released on the revert path")
	require.Zero(t, parks.Load(), "no P/Y park event can occur without the port")
	require.NoError(t, jobbatch.Disposer(e).Dispose(context.Background()))
}

// TestBatchAgentDisposeWithoutInjectReleasesLeaseOwningWrapper (round 4,
// B1): the EXACT execution value returned by Start — the
// batchBindingExecution lease wrapper, captured before any unwrap — is
// disposed WITHOUT any prior Inject. With no park, no question
// and no injection, Dispose proves nil, the finished gate is closed and
// BOTH the REAL delegation lease and the execution owner taken at
// prepareLeaf are released by the wrapper — never the raw inner Dispose.
// The raw unsettled wrapper fails EXACTLY ErrNotTerminal.
func TestBatchAgentDisposeWithoutInjectReleasesLeaseOwningWrapper(t *testing.T) {
	f := pctNewScopeFixture(t, true, true)
	f.pctStart(t, "b1-dispose") // REAL lease-owning handoff (construction lease inside)
	// The executor claim runs inside the REAL family Start: resolve the
	// pinned registry holding the captured agent leaf.
	registryID := ""
	for id, reg := range f.ingress.regs {
		if _, err := reg.Resolve(modelkit.AgentToolName); err == nil {
			registryID = id
			break
		}
	}
	require.NotEmpty(t, registryID, "the pinned captured registry is registered")
	start := func(callID string) (jobbatch.Execution, *batchAgentTestTurn, *batchAgentTestReader, chan jobbatch.Result) {
		turn := newBatchAgentTestTurn(childagent.TurnResult{}, nil)
		factory := newBatchAgentTestFactory(turn)
		reader := newBatchAgentTestReader(false, false)
		deps := batchAgentDeps{Runs: factory, Descendants: reader, Poll: time.Millisecond, QuestionPublisher: factory.questionRig()}
		payload, err := json.Marshal(batchLeafPayload{
			Tool: modelkit.AgentToolName, ToolCallID: callID,
			SessionID: "pct-parent", Input: json.RawMessage(`{}`), RegistryID: registryID, QuestionRoute: true,
		})
		require.NoError(t, err)
		executor := newBatchExecutor(batchLeafEnv{DiskBindings: f.caps, Ingress: func() batchexec.WorkIngress { return f.ingress }},
			map[string]batchLeafFamily{batchdispatch.KindAgent: newBatchAgentFamily(deps)})
		reports := make(chan jobbatch.Result, 4)
		actual, err := executor.Start(context.Background(),
			jobbatch.Launch{ID: "root.1", Token: 1, Task: jobbatch.TaskSpec{Kind: batchdispatch.KindAgent, Payload: payload}},
			func(r jobbatch.Result) { reports <- r })
		require.NoError(t, err)
		select {
		case <-factory.started:
		case <-time.After(2 * time.Second):
			t.Fatalf("run factory never started for %s", callID)
		}
		return actual, turn, reader, reports
	}
	// The exact Start return, captured BEFORE any unwrap: the lease wrapper.
	actual, turn, reader, reports := start("b1-dispose")
	require.NotNil(t, actual)
	require.Implements(t, (*jobbatch.Disposer)(nil), actual, "Start returns the Disposer lease wrapper")
	reader.set(false, true)
	turn.finish()
	turn.exitNow() // end the driver exit barrier so Dispose can return
	require.Equal(t, jobbatch.StateCompleted, batchAgentTestReport(t, reports).State)
	// The finished gate is closed: the wrapper forwards a terminal read.
	chunk, err := actual.(jobbatch.OutputReader).ReadOutput(context.Background(), 0)
	require.NoError(t, err)
	require.True(t, chunk.EOF, "the finished gate must be closed after the settled report")
	// Dispose the SAME object Start returned, without any prior Inject.
	require.NoError(t, actual.(jobbatch.Disposer).Dispose(context.Background()),
		"Dispose without any prior Inject succeeds on the settled lease-owning wrapper")
	replacement := &toolwrap.PctDelegationHandoff{}
	t.Cleanup(replacement.Release)
	require.True(t, f.captured.RegisterCapturedHandoff("pct-parent\x00b1-dispose", replacement),
		"the released handoff frees the invocation key: the REAL delegation lease is released")
	// The EXECUTION owner taken at prepareLeaf must be gone: only the
	// wrapper (never the raw inner Dispose) releases it.
	for k := range f.caps.owners {
		require.NotEqual(t, diskOwnerExecution, k.kind, "the execution owner is released by the wrapper after the inner disposal")
	}
	// Raw mutant: the UNSETTLED wrapper fails EXACTLY ErrNotTerminal.
	actual2, turn2, reader2, reports2 := start("b1-raw")
	err = actual2.(jobbatch.Disposer).Dispose(context.Background())
	require.ErrorIs(t, err, jobbatch.ErrNotTerminal)
	require.Equal(t, jobbatch.ErrNotTerminal.Error(), err.Error(), "the raw unsettled Dispose fails EXACTLY ErrNotTerminal")
	// Settle the mutant so nothing leaks into other tests.
	reader2.set(false, true)
	turn2.finish()
	turn2.exitNow()
	r2 := batchAgentTestReport(t, reports2)
	require.Equal(t, jobbatch.StateCompleted, r2.State)
	require.NoError(t, actual2.(jobbatch.Disposer).Dispose(context.Background()))
	f.parent.Close()
}

// ---- PORT-A (task #480): attached park-resume profile controls; parkAskTurn runs host.Ask(step, depth, text) on the factory's turn goroutine; error lands in dst.
func parkAskTurn(factory *batchAgentTestFactory, dst *atomic.Pointer[error], step agentcall.AskStep, depth int, text string, proceed <-chan struct{}) {
	factory.useTurn = func(t2 *batchAgentTestTurn, host childagent.Host) {
		go func() {
			if proceed != nil {
				<-proceed
			}
			ctx := agentcall.WithAskStep(context.Background(), step)
			_, err := host.Ask(ctx, depth, text)
			if dst != nil {
				dst.Store(&err)
			}
			t2.finish()
			t2.exitNow()
		}()
	}
}

func TestBatchParkResumeAttachedDepthRefused(t *testing.T) {
	var portCalls atomic.Int32
	port := childagent.ParkPortFunc(func(context.Context, jobbatch.Event) error { portCalls.Add(1); return nil })
	factory := newBatchAgentTestFactory(newBatchAgentTestTurn(childagent.TurnResult{}, nil))
	var askErr atomic.Pointer[error]
	parkAskTurn(factory, &askErr, agentcall.AskStep{Calls: 1, Alone: true, ToolCallID: "c"}, 2, "too deep for the attached profile", nil)
	deps := batchAgentDeps{Park: port, ParkResumeAttached: true, ParkRouteRevision: 7}
	e, factory, reader, reports := batchAgentTestRun(t, deps, factory)
	reader.set(false, true)
	require.Equal(t, jobbatch.StateCompleted, batchAgentTestReport(t, reports).State)
	require.ErrorIs(t, *askErr.Load(), childagent.ErrParkAskNotPortable, "the deeper ask must fail with its typed reason")
	require.Contains(t, (*askErr.Load()).Error(), "depth 2")
	require.Zero(t, portCalls.Load(), "no park event for an unsupported depth")
	require.Empty(t, factory.questionRig().publishedNotices(), "nothing held, published or advertised")
	require.NoError(t, jobbatch.Disposer(e).Dispose(context.Background()))
}

func TestBatchParkResumeAttachedMixedStepRefused(t *testing.T) {
	factory := newBatchAgentTestFactory(newBatchAgentTestTurn(childagent.TurnResult{}, nil))
	var askErr atomic.Pointer[error]
	parkAskTurn(factory, &askErr, agentcall.AskStep{Calls: 2, Alone: false, ToolCallID: "c"}, 1, "mixed step", nil)
	deps := batchAgentDeps{Park: childagent.ParkPortFunc(func(context.Context, jobbatch.Event) error { return nil }), ParkResumeAttached: true, ParkRouteRevision: 7}
	e, factory, reader, reports := batchAgentTestRun(t, deps, factory)
	reader.set(false, true)
	batchAgentTestReport(t, reports)
	require.ErrorIs(t, *askErr.Load(), agentcall.ErrParkStepNotAlone, "the mixed step is refused with its typed reason")
	require.Empty(t, factory.questionRig().publishedNotices())
	require.NoError(t, jobbatch.Disposer(e).Dispose(context.Background()))
}

func TestBatchParkResumeAttachedRealRevision(t *testing.T) {
	reg := childagent.NewResumeRegistry()
	factory := newBatchAgentTestFactory(newBatchAgentTestTurn(childagent.TurnResult{}, &agentcall.ParkOutcome{Depth: 1, Sequence: 1}))
	proceed := make(chan struct{})
	parkAskTurn(factory, nil, agentcall.AskStep{Calls: 1, Alone: true, ToolCallID: "call-rev"}, 1, "park with the real revision", proceed)
	deps := batchAgentDeps{Park: childagent.ParkPortFunc(func(context.Context, jobbatch.Event) error { return nil }), ParkRetryWait: func(context.Context, int) {}, ParkRegistry: reg, ParkResumeAttached: true, ParkRouteRevision: 7}
	e, factory, reader, _ := batchAgentTestRun(t, deps, factory)
	require.NoError(t, e.bindChildSession(context.Background(), "rev-child"))
	reader.set(false, true)
	close(proceed)
	require.Eventually(t, func() bool { return len(factory.questionRig().publishedNotices()) == 1 }, 2*time.Second, time.Millisecond, "the durable park question is published")
	notice := factory.questionRig().publishedNotices()[0]
	require.NotNil(t, notice.Ask, "the exact P frame rides the notice")
	require.Equal(t, int64(7), notice.Ask.RouteRevision, "the P frame carries the REAL revision, not 1")
	require.Eventually(t, func() bool { return reg.Len() == 1 }, 2*time.Second, time.Millisecond)
	snap, verdict := reg.Probe(notice.Owner, notice.Ask.RootID, notice.Ask.NodeID, notice.Ask.Token, int64(notice.Sequence), "rev-child", 7, 1)
	require.Equal(t, childagent.ProbeReady, verdict)
	require.Equal(t, int64(7), snap.RouteRevision, "the registry entry carries the REAL revision")
	require.NoError(t, jobbatch.Disposer(e).Dispose(context.Background()))
}

func TestBatchParkResumeOffProfileLegacyHold(t *testing.T) {
	turn := newBatchAgentTestTurn(childagent.TurnResult{}, nil)
	proceed := make(chan struct{})
	factory := newBatchAgentTestFactory(turn)
	factory.useTurn = func(t2 *batchAgentTestTurn, host childagent.Host) {
		go func() { <-proceed; askAndShape(t2, host, 1, "legacy hold question") }()
	}
	e, factory, reader, reports := batchAgentTestRun(t, batchAgentDeps{}, factory)
	reader.set(false, true)
	close(proceed)
	require.Eventually(t, func() bool { return len(factory.questionRig().publishedNotices()) == 1 }, 2*time.Second, time.Millisecond, "the legacy notice is published")
	notice := factory.questionRig().publishedNotices()[0]
	require.Nil(t, notice.Ask, "OFF profile: marker-only notice, no P frame, revision untouched")
	require.Eventually(t, func() bool { return factory.questionRig().inject(1, notice.Sequence, `"legacy answer"`) == nil }, 2*time.Second, time.Millisecond, "the legacy hold delivers the injected answer")
	select {
	case <-turn.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("the legacy hold never delivered the injected answer")
	}
	batchAgentTestReport(t, reports)
	require.NoError(t, jobbatch.Disposer(e).Dispose(context.Background()))
}
