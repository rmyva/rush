// Held-вопрос отклоняет resume до bind; ответ через inject освобождает исходный Run.
// Bind-spy превращает удаление guard в assertion failure, а не panic stub-agent.
package agent

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent/state"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchlife"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

func TestResumeOfHeldQuestionChildRefusedBeforeBind(t *testing.T) {
	tl := newQuestionTestTimeline(t)
	ctx := context.Background()
	env := newQuestionInstall(t)
	root := env.submitAgentRoot()
	tl.addf("agent root submitted")

	// 1. Wait for the pending child_question notice; parse it; re-parent the
	// child exactly like TestBatchInjectBridge_HappyPathReleasesHeldQuestion.
	var text string
	require.Eventually(t, func() bool {
		return env.conn.QueryRowContext(ctx,
			`SELECT text FROM session_notices WHERE owner = ?1 AND kind = ?2 AND delivery = 'pending'`,
			env.sessionID, session.NoticeKindChildQuestion).Scan(&text) == nil
	}, 5*time.Second, 5*time.Millisecond, "the held question is published")
	node, token, ok := parseBatchQuestionMarker(text)
	require.True(t, ok, "the notice carries the production marker: %q", text)
	tl.addf("question published: node=%s token=%d", node, token)
	var childID string
	require.NoError(t, env.conn.QueryRowContext(ctx,
		`SELECT id FROM sessions WHERE title = 'q8 child' LIMIT 1`).Scan(&childID))
	require.Equal(t, batchQuestionMarkerChild(text), childID)
	_, err := env.conn.ExecContext(ctx,
		`UPDATE sessions SET parent_session_id = ?1 WHERE id = ?2`, env.sessionID, childID)
	require.NoError(t, err)

	// 2. Coordinator with the live held-question route reader bound.
	coord, _ := newControlCoordinator(t)
	coord.sessions = env.sessions
	coord.messages = env.messages
	bindBatchNodeFacts(t, coord, env.conn, t.TempDir())

	// 3. FULL exact id: the guard refuses BEFORE any state mutation, with an
	// actionable message naming the exact inject_agent route. The resume
	// refusal path touches NOTHING from params.Agent (the refusal returns
	// before any model/driver use), so the zero-value stub only needs to
	// satisfy the SessionAgent interface.
	bindCalls := 0
	resumeCtx := context.WithValue(ctx, state.LifecycleContextKey{}, state.Lifecycle{
		BindChildSession: func(context.Context, string) error {
			bindCalls++
			return errors.New("unexpected bind behind held-question guard")
		},
	})
	resp, err := coord.runSubAgent(resumeCtx, subAgentParams{
		SessionID: env.sessionID, Agent: &controlStubAgent{},
		ResumeSessionID: childID,
	})
	require.NoError(t, err, "a held-question refusal is a tool error, not a Go error")
	require.True(t, resp.IsError, "the resume is refused with a tool error")
	tl.addf("full-id resume refused with the inject_agent hint")
	require.Contains(t, resp.Content, "inject_agent", "the refusal names the answer tool")
	require.Contains(t, resp.Content, childID, "the refusal names the exact child id")
	require.Contains(t, strings.ToLower(resp.Content), "held")
	require.Contains(t, resp.Content, node, "the refusal names the held batch node")

	// 4. Nothing happened behind the refusal: no driver registered, no new
	// run queued, the node is still live and the question still actionable.
	_, registered := coord.subAgentDrivers.Get(childID)
	require.False(t, registered, "no driver was registered behind the refusal")
	require.Equal(t, 1, env.leaf.runCount(), "no new generation was launched")
	var state string
	require.NoError(t, env.conn.QueryRowContext(ctx,
		`SELECT state FROM batch_nodes WHERE node_id = ?1 AND owner_session_id = ?2`,
		node, env.sessionID).Scan(&state))
	require.NotEqual(t, "completed", state, "the held node is still live")
	src, srcOK := coordinatorBatchCutoverFacts(coord).(batchlife.BatchHeldQuestionSource)
	require.True(t, srcOK)
	routes, rerr := src.ActionableHeldQuestions(ctx, env.sessionID)
	require.NoError(t, rerr)
	require.NotEmpty(t, routes, "the held question is STILL actionable")
	require.Equal(t, token, routes[0].Token, "the same incarnation is still held")
	tl.addf("routes still actionable, same token")

	// The mx-app incident shape: without the guard the resume would bind a
	// NEW delegation to the SAME child id and complete it with a false
	// empty outcome while the original hold stayed parked. Pin the
	// structural absence: exactly ONE root for the owner and exactly ONE
	// batch node naming the child (the original incarnation's).
	var rootCount int
	require.NoError(t, env.conn.QueryRowContext(ctx,
		`SELECT count(*) FROM batch_nodes WHERE owner_session_id = ?1 AND kind = 'batch' AND parent_id IS NULL`,
		env.sessionID).Scan(&rootCount))
	require.Equal(t, 1, rootCount, "the refused resume created NO new delegation root")
	var boundNodes int
	require.NoError(t, env.conn.QueryRowContext(ctx,
		`SELECT count(*) FROM batch_nodes WHERE owner_session_id = ?1 AND child_session_id = ?2`,
		env.sessionID, childID).Scan(&boundNodes))
	require.Equal(t, 1, boundNodes, "no second batch node was bound to the SAME child id")
	tl.addf("one root, one child-bound node: no new delegation behind the refusal")

	// The guard does not degrade after the first refusal: the SAME full-id
	// resume is refused again, with the same actionable route.
	resp2, err2 := coord.runSubAgent(resumeCtx, subAgentParams{
		SessionID: env.sessionID, Agent: &controlStubAgent{},
		ResumeSessionID: childID,
	})
	require.NoError(t, err2, "the second refusal is still a tool error, not a Go error")
	require.True(t, resp2.IsError, "the SECOND resume with the same full id is refused again")
	require.Zero(t, bindCalls, "held-question refusal must precede child binding")
	require.Contains(t, resp2.Content, "inject_agent", "the second refusal still names the answer tool")
	tl.addf("second full-id resume refused identically (guard idempotent)")

	// 5. Foreign-child safety: a resume of an UNINVOLVED session is not
	// refused by someone else's question.
	require.Equal(t, "", coord.batchHeldQuestionResumeRefusal(ctx, env.sessionID, "sess-not-involved"),
		"an uninvolved session id is never refused by another child's question")

	// 6. Capability-absent legacy: a coordinator without bound facts never
	// refuses — legacy resumes keep working.
	legacy, _ := newControlCoordinator(t)
	require.Equal(t, "", legacy.batchHeldQuestionResumeRefusal(ctx, "any-owner", "any-child"),
		"without the held-question capability the guard is inert")

	// 7. Correct answer through the sink releases the hold; afterwards the
	// guard no longer refuses a resume of the same child (legacy resume
	// behaviour after the question is gone is preserved).
	sink, serr := NewBatchHeldAnswerSink(env.conn, env.install.Runner)
	require.NoError(t, serr)
	SetCoordinatorBatchHeldAnswerSink(coord, sink)
	t.Cleanup(func() { SetCoordinatorBatchHeldAnswerSink(coord, nil) })
	out, ierr := coord.InjectAgent(ctx, env.sessionID, childID, "yes, proceed", false)
	require.NoError(t, ierr, "the bridge delivers the answer")
	require.Contains(t, out, "SAME batch execution")
	tl.addf("sink inject accepted; hold resolved")
	var doneToken int64
	require.Eventually(t, func() bool {
		return env.conn.QueryRowContext(ctx,
			`SELECT state, token FROM batch_nodes WHERE node_id = ?1 AND owner_session_id = ?2`,
			node, env.sessionID).Scan(&state, &doneToken) == nil && state == "completed"
	}, 5*time.Second, 5*time.Millisecond, "the answered incarnation settles completed")
	require.Equal(t, token, doneToken, "the incarnation token is unchanged")
	require.Equal(t, 1, env.leaf.runCount(), "the answer ran the EXISTING incarnation, not a new one")
	require.Equal(t, "", coord.batchHeldQuestionResumeRefusal(ctx, env.sessionID, childID),
		"the answered question no longer refuses a resume")

	// Still exactly one root and one child-bound node: the answer released
	// the ORIGINAL incarnation — no replacement delegation appeared at any
	// point (the mx-app false-success shape is structurally absent).
	require.NoError(t, env.conn.QueryRowContext(ctx,
		`SELECT count(*) FROM batch_nodes WHERE owner_session_id = ?1 AND kind = 'batch' AND parent_id IS NULL`,
		env.sessionID).Scan(&rootCount))
	require.Equal(t, 1, rootCount, "still exactly ONE delegation root after the release")
	require.NoError(t, env.conn.QueryRowContext(ctx,
		`SELECT count(*) FROM batch_nodes WHERE owner_session_id = ?1 AND child_session_id = ?2`,
		env.sessionID, childID).Scan(&boundNodes))
	require.Equal(t, 1, boundNodes, "still exactly ONE batch node bound to the child")
	tl.addf("post-release: root and bound-node counts unchanged")

	// The real-answer oracle: the ORIGINAL hold received the answer text
	// (not a false completed outcome of a new delegation).
	_, _, _, _, _, rawAnswer := env.leaf.snapshot()
	require.Equal(t, "yes, proceed", string(rawAnswer),
		"the ORIGINAL hold was answered through the correct inject, not a false completed outcome of a new delegation")
	tl.addf("leaf snapshot carries the real answer text")

	// Release hygiene mirrors TestBatchInjectBridge_HappyPathReleasesHeldQuestion.
	require.NoError(t, env.install.Runner.Release(ctx, root))
	env.releaseConstruction()
	require.Eventually(t, func() bool { return env.install.DiskBindings.ownerCount() == 0 },
		5*time.Second, time.Millisecond, "no provider owner remains")
}

// TestDurableHeldQuestionGuardsModelControlSurfaces is the production-guard
// test for the model control surfaces wired in this increment: inject_agent
// (interrupt and non-interrupt), resume_session_id refusal, await refusal and
// inspect_agent. The real store carries only the durable resume ledger row
// (no notice), so the assertions fail if any surface falls back to notice-only
// or mailbox behavior at W/A/unreadable; consumed C restores the legacy path.
// Revert: remove `RefuseDurableQuestionAction` from InjectAgent -> the W inject assertion fails.
// Revert: pass `DurableQuestionScopeChild` to HeldQuestionAwaitRefusal -> the owner-scope await assertion fails.
// Revert: remove the durable guard block in InspectAgent -> the W inspect awaiting_answer assertion fails.
func TestDurableHeldQuestionGuardsModelControlSurfaces(t *testing.T) {
	ctx := context.Background()
	coord, env := newControlCoordinator(t)
	owner, child := controlChild(t, env, "durable-held")
	otherChild, err := env.sessions.CreateTaskSession(ctx, owner+"$$c-durable-other", owner, "durable other")
	require.NoError(t, err)
	require.NotEqual(t, owner, child)

	const callID = "call-durable-held"
	const token int64 = 7
	rootID, nodeID := seedDelegation(t, env.conn, owner, callID, child, token)
	messages := message.NewService(db.New(env.conn))
	askMsg, err := messages.Create(ctx, child, message.CreateMessageParams{
		Role:  message.Assistant,
		Parts: []message.ContentPart{message.ToolCall{ID: "call-q", Name: "ask_question", Input: "{}", Finished: true}},
	})
	require.NoError(t, err)
	published, err := resume.Publish(ctx, env.conn, resume.Ask{
		RootID: rootID, NodeID: nodeID, OwnerSessionID: owner, Token: token, AttemptOrdinal: 1,
		ChildSessionID: child, AssistantMessageID: askMsg.ID, ToolCallID: "call-q",
		CallPosition: 0, QuestionText: "Which port?", RouteRevision: 1,
		RoutePrincipalKind: "human", RoutePrincipalID: "answerer", RouteReason: "initial",
		CreatedAt: time.Now().Unix(),
	})
	require.NoError(t, err)
	ref := published.Ref

	assertBlocked := func(stage string) {
		t.Helper()
		_, injectErr := coord.InjectAgent(ctx, owner, child, "generic inject", false)
		require.ErrorIs(t, injectErr, batchlife.ErrDurableQuestionOutstanding, stage+": non-interrupt inject refused")
		_, interruptErr := coord.InjectAgent(ctx, owner, child, "interrupt inject", true)
		require.ErrorIs(t, interruptErr, batchlife.ErrDurableQuestionOutstanding, stage+": interrupt inject refused")
		refusal := coord.batchHeldQuestionResumeRefusal(ctx, owner, child)
		require.NotEmpty(t, refusal, stage+": resume of the durable-held child refused")
		require.Contains(t, refusal, child, stage+": refusal names the exact child")
		require.Empty(t, coord.batchHeldQuestionResumeRefusal(ctx, owner, otherChild.ID),
			stage+": exact child scoping leaves another child resumable")
		awaitErr := coord.heldQuestionAwaitRefusal(ctx, owner)
		require.ErrorIs(t, awaitErr, batchlife.ErrBatchAwaitHeldQuestion, stage+": owner await refused")
		require.ErrorIs(t, awaitErr, batchlife.ErrDurableQuestionOutstanding, stage+": await names the durable ledger")
		require.NoError(t, coord.heldQuestionAwaitRefusal(ctx, "unrelated-owner"), stage+": another owner's await is unaffected")
		insp, inspectErr := coord.InspectAgent(ctx, owner, child)
		require.NoError(t, inspectErr, stage+": inspect remains read-only")
		require.Equal(t, "awaiting_answer", insp.Status, stage+": durable hold promotes inspect status")
		otherInsp, otherErr := coord.InspectAgent(ctx, owner, otherChild.ID)
		require.NoError(t, otherErr)
		require.NotEqual(t, "awaiting_answer", otherInsp.Status, stage+": durable hold stays child-scoped")
	}

	assertBlocked("W waiting_for_answer")

	_, err = resume.Accept(ctx, env.conn, resume.AnswerInput{
		Ref: ref, Text: "8080", ActorSessionID: "answerer", ActorKind: "human",
		RouteRevision: 1, AcceptedRevision: 1, AcceptedAt: time.Now().Unix(),
	})
	require.NoError(t, err)
	assertBlocked("A answered-unconsumed")

	toolMsg, err := messages.Create(ctx, child, message.CreateMessageParams{
		Role:  message.Tool,
		Parts: []message.ContentPart{message.ToolResult{ToolCallID: "call-q", Name: "ask_question", Content: "8080"}},
	})
	require.NoError(t, err)
	_, err = resume.Consume(ctx, env.conn, ref, toolMsg.ID, 5)
	require.NoError(t, err)

	out, injectErr := coord.InjectAgent(ctx, owner, child, "after consumed", false)
	require.NoError(t, injectErr, "C consumed restores the legacy generic inject path")
	require.NotEmpty(t, out)
	require.Empty(t, coord.batchHeldQuestionResumeRefusal(ctx, owner, child), "C consumed allows resume")
	require.NoError(t, coord.heldQuestionAwaitRefusal(ctx, owner), "C consumed allows await gate")
	insp, inspectErr := coord.InspectAgent(ctx, owner, child)
	require.NoError(t, inspectErr)
	require.NotEqual(t, "awaiting_answer", insp.Status, "C consumed clears the durable hold status")

	// Unreadable ledger state fails closed (nil writer in the production node
	// facts), never treated as absence.
	BindCoordinatorBatchCutoverFacts(coord, NewBatchCutoverNodeFacts(nil, nil, nil))
	_, injectErr = coord.InjectAgent(ctx, owner, child, "unreadable", false)
	require.ErrorIs(t, injectErr, batchlife.ErrDurableQuestionStateUnavailable)
	require.NotEmpty(t, coord.batchHeldQuestionResumeRefusal(ctx, owner, child))
	awaitErr := coord.heldQuestionAwaitRefusal(ctx, owner)
	require.ErrorIs(t, awaitErr, batchlife.ErrBatchAwaitHeldQuestion)
	require.ErrorIs(t, awaitErr, batchlife.ErrDurableQuestionStateUnavailable)
	_, inspectErr = coord.InspectAgent(ctx, owner, child)
	require.ErrorIs(t, inspectErr, batchlife.ErrDurableQuestionStateUnavailable)
}

// publishDurableQuestionRow seeds a live delegation of owner over child and a
// waiting durable question for it. No legacy notice exists, so notice-only
// readers see nothing.
func publishDurableQuestionRow(t *testing.T, env fakeEnv, owner, call, child string) resume.QuestionRef {
	t.Helper()
	ctx := context.Background()
	root, node := seedDelegation(t, env.conn, owner, call, child, 7)
	msg, err := message.NewService(db.New(env.conn)).Create(ctx, child, message.CreateMessageParams{Role: message.Assistant, Parts: []message.ContentPart{message.ToolCall{ID: "q", Name: "ask_question", Input: "{}", Finished: true}}})
	require.NoError(t, err)
	published, err := resume.Publish(ctx, env.conn, resume.Ask{RootID: root, NodeID: node, OwnerSessionID: owner, Token: 7, AttemptOrdinal: 1, ChildSessionID: child, AssistantMessageID: msg.ID, ToolCallID: "q", QuestionText: "which?", RouteRevision: 1, RoutePrincipalKind: "human", RoutePrincipalID: "a", RouteReason: "initial", CreatedAt: time.Now().Unix()})
	require.NoError(t, err)
	return published.Ref
}

// Real AwaitTasks for the owner and for a delegated worker: a durable
// question without any notice refuses at the first evaluation.
// Revert: drop the DurableQuestionCheck wiring in awaitTasksForBatchWorker ->
// the worker subtest blocks until the shrunk cap instead of refusing.
func TestAwaitTasksRefusesDurableQuestionWithoutNotice(t *testing.T) {
	ctx := context.Background()
	t.Run("owner", func(t *testing.T) {
		env, c := newAwaitWorkerEnv(t)
		bindBatchNodeFacts(t, c, env.conn, env.dbDir)
		awtBindControls(t, env, c)
		owner, child := controlChild(t, env, "await-owner")
		publishDurableQuestionRow(t, env, owner, "call-dq-owner", child)
		_, err := c.AwaitTasks(ctx, owner, "any", 0)
		require.ErrorIs(t, err, batchlife.ErrBatchAwaitHeldQuestion)
		require.ErrorIs(t, err, batchlife.ErrDurableQuestionOutstanding)
	})
	t.Run("worker", func(t *testing.T) {
		env, c := newAwaitWorkerEnv(t)
		bindBatchNodeFacts(t, c, env.conn, env.dbDir)
		awtBindControls(t, env, c)
		awtShrinkBlockCap(t, 300*time.Millisecond)
		worker := childSession(t, env, "call-dq-worker", "parent-dq-worker")
		grand, err := env.sessions.CreateTaskSession(ctx, "call-dq-grand", worker, "grand")
		require.NoError(t, err)
		publishDurableQuestionRow(t, env, worker, "call-dq-grand", grand.ID)
		res, err := c.AwaitTasks(ctx, worker, "any", 0)
		require.ErrorIs(t, err, batchlife.ErrBatchAwaitHeldQuestion)
		require.ErrorIs(t, err, batchlife.ErrDurableQuestionOutstanding)
		require.False(t, res.Blocked, "refused at the initial evaluation, not after the cap")
	})
}

// The child-and-text answer entry reaches the durable guard before the legacy
// sink: typed refusal, the question row stays waiting.
// Revert: drop the guard in AnswerBatchHeldQuestion -> the legacy sink runs
// and the call returns ErrBatchHeldAnswerNone instead of the typed refusal.
func TestAnswerBatchHeldQuestionRefusesDurableQuestion(t *testing.T) {
	ctx := context.Background()
	coord, env := newControlCoordinator(t)
	owner, child := controlChild(t, env, "answer-durable")
	ref := publishDurableQuestionRow(t, env, owner, "call-answer-durable", child)
	_, err := coord.AnswerBatchHeldQuestion(ctx, owner, child, "go")
	require.ErrorIs(t, err, batchlife.ErrDurableQuestionOutstanding)
	var phase string
	require.NoError(t, env.conn.QueryRowContext(ctx, `SELECT phase FROM batch_questions WHERE node_id=? AND logical_token=? AND question_seq=?`, ref.NodeID, ref.Token, ref.Sequence).Scan(&phase))
	require.Equal(t, resume.PhaseWaiting, phase, "the refused answer leaves the question waiting")
}
