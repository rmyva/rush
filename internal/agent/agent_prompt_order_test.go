package agent

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"charm.land/catwalk/pkg/catwalk"
	"charm.land/fantasy"
	"github.com/stretchr/testify/require"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/batchdispatch"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/drainctl"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/sessionprompt"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	"github.com/PHPCraftdream/rush/internal/session"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

func orderMsg(role message.MessageRole, parts ...message.ContentPart) message.Message {
	return message.Message{Role: role, Parts: parts}
}

func orderToolCall(id string) message.ToolCall {
	return message.ToolCall{ID: id, Name: "bash", Input: `{"command":"x"}`, Finished: true}
}

func orderToolResult(id string) message.ToolResult {
	return message.ToolResult{ToolCallID: id, Name: "bash", Content: "ok"}
}

func orderRoles(history []fantasy.Message) []fantasy.MessageRole {
	roles := make([]fantasy.MessageRole, 0, len(history))
	for _, m := range history {
		roles = append(roles, m.Role)
	}
	return roles
}

// A user message persisted while a tool ran (created_at between the assistant
// tool_use message and the tool message) must not sit between them in the
// provider history.
func TestPreparePrompt_UserInjectDuringToolRunFollowsTheToolRound(t *testing.T) {
	t.Parallel()
	a := &sessionAgent{isSubAgent: true}
	msgs := []message.Message{
		orderMsg(message.User, message.TextContent{Text: "start"}),
		orderMsg(message.Assistant, message.TextContent{Text: "running"}, orderToolCall("call_a")),
		orderMsg(message.User, message.TextContent{Text: "injected while the tool ran"}),
		orderMsg(message.Tool, orderToolResult("call_a")),
		orderMsg(message.Assistant, message.TextContent{Text: "done"}),
	}

	history, _ := a.preparePrompt(msgs, nil, "")

	require.Equal(t, []fantasy.MessageRole{
		fantasy.MessageRoleUser,
		fantasy.MessageRoleAssistant,
		fantasy.MessageRoleTool, // tool_result immediately after tool_use
		fantasy.MessageRoleUser, // the injection, after the round
		fantasy.MessageRoleAssistant,
	}, orderRoles(history))
}

// Two calls whose results arrive in two tool messages with an injection in
// between: the whole round stays contiguous.
func TestPreparePrompt_InjectBetweenTwoToolMessagesStaysAfterTheRound(t *testing.T) {
	t.Parallel()
	a := &sessionAgent{isSubAgent: true}
	msgs := []message.Message{
		orderMsg(message.Assistant, orderToolCall("call_a"), orderToolCall("call_b")),
		orderMsg(message.Tool, orderToolResult("call_a")),
		orderMsg(message.User, message.TextContent{Text: "injected"}),
		orderMsg(message.Tool, orderToolResult("call_b")),
	}

	history, _ := a.preparePrompt(msgs, nil, "")

	require.Equal(t, []fantasy.MessageRole{
		fantasy.MessageRoleAssistant,
		fantasy.MessageRoleTool,
		fantasy.MessageRoleTool,
		fantasy.MessageRoleUser,
	}, orderRoles(history))
}

// A round whose results never arrive keeps today's shape: the synthetic
// result sits right after the assistant message, the user message after it.
func TestPreparePrompt_UnansweredToolRoundIsLeftAlone(t *testing.T) {
	t.Parallel()
	a := &sessionAgent{isSubAgent: true}
	msgs := []message.Message{
		orderMsg(message.Assistant, orderToolCall("call_orphan")),
		orderMsg(message.User, message.TextContent{Text: "next"}),
	}

	history, _ := a.preparePrompt(msgs, nil, "")

	require.Equal(t, []fantasy.MessageRole{
		fantasy.MessageRoleAssistant,
		fantasy.MessageRoleTool, // synthetic
		fantasy.MessageRoleUser,
	}, orderRoles(history))
}

// todoSnapshotModel is a fake provider that captures every non-title Prompt
// so tests can assert the provider-bound history shape.
type todoSnapshotModel struct {
	mu       sync.Mutex
	requests []fantasy.Prompt
}

func (m *todoSnapshotModel) Provider() string { return "todo-snapshot-test" }
func (m *todoSnapshotModel) Model() string    { return "todo-snapshot-test" }
func (m *todoSnapshotModel) Generate(context.Context, fantasy.Call) (*fantasy.Response, error) {
	panic("unexpected Generate")
}

func (m *todoSnapshotModel) GenerateObject(context.Context, fantasy.ObjectCall) (*fantasy.ObjectResponse, error) {
	panic("unexpected GenerateObject")
}

func (m *todoSnapshotModel) StreamObject(context.Context, fantasy.ObjectCall) (fantasy.ObjectStreamResponse, error) {
	panic("unexpected StreamObject")
}

func (m *todoSnapshotModel) Stream(_ context.Context, call fantasy.Call) (fantasy.StreamResponse, error) {
	if isTitleRequest(call.Prompt) {
		return func(yield func(fantasy.StreamPart) bool) {
			yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeTextStart, ID: "title"})
			yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeTextDelta, ID: "title", Delta: "Todo snapshot"})
			yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeFinish, FinishReason: fantasy.FinishReasonStop})
		}, nil
	}
	m.mu.Lock()
	m.requests = append(m.requests, call.Prompt)
	m.mu.Unlock()
	return func(yield func(fantasy.StreamPart) bool) {
		yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeTextStart, ID: "t"})
		yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeTextDelta, ID: "t", Delta: "ok"})
		yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeFinish, FinishReason: fantasy.FinishReasonStop})
	}, nil
}

func (m *todoSnapshotModel) prompts() []fantasy.Prompt {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]fantasy.Prompt(nil), m.requests...)
}

var _ fantasy.LanguageModel = (*todoSnapshotModel)(nil)

// todoStallModel stalls the FIRST turn's stream (release-seam second) until
// the stall policy cancels it, then completes on the retry — the deterministic
// stall-retry recipe of TestRunTurnStallRetryKeepsCompletedToolResult.
type todoStallModel struct {
	todoSnapshotModel
	second chan struct{}
	third  chan struct{}
}

func (m *todoStallModel) Stream(ctx context.Context, call fantasy.Call) (fantasy.StreamResponse, error) {
	if isTitleRequest(call.Prompt) {
		return m.todoSnapshotModel.Stream(ctx, call)
	}
	m.mu.Lock()
	m.requests = append(m.requests, call.Prompt)
	n := len(m.requests)
	m.mu.Unlock()
	return func(yield func(fantasy.StreamPart) bool) {
		switch n {
		case 1:
			yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeTextStart, ID: "t1"})
			close(m.second)
			<-ctx.Done()
		case 2:
			yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeTextStart, ID: "t2"})
			yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeTextDelta, ID: "t2", Delta: "recovered"})
			yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeFinish, FinishReason: fantasy.FinishReasonStop})
			close(m.third)
		default:
			panic("unexpected provider request")
		}
	}, nil
}

var _ fantasy.LanguageModel = (*todoStallModel)(nil)

// todoFixture wires a session agent + titled session with a seeded prompt so
// needsTitle stays off the provider-call assertions.
func todoFixture(t *testing.T, model fantasy.LanguageModel) (SessionAgent, fakeEnv, coresession.Session, context.Context) {
	t.Helper()
	env := testEnv(t)
	sa := testSessionAgent(env, model, model, "you are a probe").(*sessionAgent)
	sa.SetTimeoutOptions(false, time.Hour)
	sa.streamWatchdogTick = time.Hour
	ctx := context.Background()
	sess, err := env.sessions.Create(ctx, "todo snapshot probe")
	require.NoError(t, err)
	require.NoError(t, env.sessions.Rename(ctx, sess.ID, "already titled"))
	_, err = env.messages.Create(ctx, sess.ID, message.CreateMessageParams{
		Role: message.User, Parts: []message.ContentPart{message.TextContent{Text: "prior turn"}},
	})
	require.NoError(t, err)
	sess, err = env.sessions.Get(ctx, sess.ID)
	require.NoError(t, err)
	return sa, env, sess, ctx
}

// snapshotRows lists the persisted todo_snapshot rows for a session.
func snapshotRows(t *testing.T, ctx context.Context, sa SessionAgent, sessionID string) []message.Message {
	t.Helper()
	agent := sa.(*sessionAgent)
	msgs, err := agent.messages.List(ctx, sessionID)
	require.NoError(t, err)
	var rows []message.Message
	for _, m := range msgs {
		if m.Role == message.User && m.NoticeKind == sessionprompt.NoticeKindTodoSnapshot {
			rows = append(rows, m)
		}
	}
	return rows
}

// renderPrompt flattens a captured provider Prompt into role|text pairs for
// exact []fantasy.Message-table comparisons.
func renderPrompt(prompt fantasy.Prompt) []string {
	var rows []string
	for _, msg := range prompt {
		for _, part := range msg.Content {
			if text, ok := fantasy.AsMessagePart[fantasy.TextPart](part); ok {
				rows = append(rows, string(msg.Role)+"|"+text.Text)
			}
		}
	}
	return rows
}

func snapshotText(t *testing.T, todos []coresession.Todo) string {
	t.Helper()
	return sessionprompt.TodoSnapshotText(todos)
}

// reminderCount counts transient-or-persisted <system_reminder> occurrences.
func reminderCount(rows []string) int {
	n := 0
	for _, s := range rows {
		n += strings.Count(s, "<system_reminder>")
	}
	return n
}

func lastUserText(rows []string) string {
	last := ""
	for _, s := range rows {
		if strings.HasPrefix(s, "user|") {
			last = strings.TrimPrefix(s, "user|")
		}
	}
	return last
}

var todoA = []coresession.Todo{{Status: "pending", Content: "write tests"}}

// TestTodoSnapshotPersistsAtTurnStart pins #450 TODOAPPEND end-to-end: the
// turn persists a todo_snapshot row carrying the literal <system_reminder>
// prefix, the DB row order matches the provider order (snapshot BEFORE the
// prompt row, because persistence happens before CreateUserMessage), and the
// provider-bound history carries the reminder exactly once with no transient
// duplicate.
//
// Mutant "restore the transient reminder" (preparePrompt re-appends a tail
// reminder): the reminder-count assertion below fails (2 instead of 1).
// Observed via scripts/todoappend_mutants (observed/m1_*.tail).
func TestTodoSnapshotPersistsAtTurnStart(t *testing.T) {
	model := &todoSnapshotModel{}
	sa, _, sess, ctx := todoFixture(t, model)
	agent := sa.(*sessionAgent)
	require.NoError(t, agent.sessions.SetTodos(ctx, sess.ID, todoA, nil))

	_, err := sa.Run(ctx, SessionAgentCall{SessionID: sess.ID, Prompt: "go", MaxOutputTokens: 100})
	require.NoError(t, err)

	rows := snapshotRows(t, ctx, sa, sess.ID)
	require.Len(t, rows, 1, "exactly one snapshot row after the first turn")
	require.True(t, strings.HasPrefix(rows[0].Content().Text, "<system_reminder>"), "real literal prefix")
	require.Contains(t, rows[0].Content().Text, "- [pending] write tests")

	// DB row order: the snapshot must precede the prompt row.
	all, err := agent.messages.List(ctx, sess.ID)
	require.NoError(t, err)
	snapIdx, promptIdx := -1, -1
	for i, m := range all {
		if m.NoticeKind == sessionprompt.NoticeKindTodoSnapshot && snapIdx < 0 {
			snapIdx = i
		}
		if m.Role == message.User && m.Content().Text == "go" && promptIdx < 0 {
			promptIdx = i
		}
	}
	require.Greater(t, promptIdx, snapIdx, "snapshot row must be persisted BEFORE the prompt row")

	prompts := model.prompts()
	require.Len(t, prompts, 1)
	got := renderPrompt(prompts[0])
	require.Equal(t, []string{
		"system|you are a probe",
		"user|prior turn",
		"user|" + snapshotText(t, todoA),
		"user|go",
	}, got, "exact provider table: snapshot precedes the real prompt, single reminder")
}

// TestTodoSnapshotExactPrefixTables drives TWO consecutive turns per scenario
// and asserts the EXACT captured []fantasy.Message sequences.
func TestTodoSnapshotExactPrefixTables(t *testing.T) {
	todoB := []coresession.Todo{{Status: "pending", Content: "other task"}}

	t.Run("never-used empty list writes NOTHING", func(t *testing.T) {
		model := &todoSnapshotModel{}
		sa, _, sess, ctx := todoFixture(t, model)
		_, err := sa.Run(ctx, SessionAgentCall{SessionID: sess.ID, Prompt: "go1", MaxOutputTokens: 100})
		require.NoError(t, err)
		_, err = sa.Run(ctx, SessionAgentCall{SessionID: sess.ID, Prompt: "go2", MaxOutputTokens: 100})
		require.NoError(t, err)
		require.Empty(t, snapshotRows(t, ctx, sa, sess.ID), "a never-used EMPTY list persists no snapshot row")
		require.Equal(t, []string{
			"system|you are a probe",
			"user|prior turn",
			"user|go1",
		}, renderPrompt(model.prompts()[0]), "no snapshot, no transient reminder")
		require.Equal(t, 0, reminderCount(renderPrompt(model.prompts()[1])), "turn 2 also carries no reminder")
	})

	t.Run("never-used nonempty persists; unchanged turn 2 is append-only", func(t *testing.T) {
		model := &todoSnapshotModel{}
		sa, _, sess, ctx := todoFixture(t, model)
		require.NoError(t, sa.(*sessionAgent).sessions.SetTodos(ctx, sess.ID, todoA, nil))
		_, err := sa.Run(ctx, SessionAgentCall{SessionID: sess.ID, Prompt: "go1", MaxOutputTokens: 100})
		require.NoError(t, err)
		_, err = sa.Run(ctx, SessionAgentCall{SessionID: sess.ID, Prompt: "go2", MaxOutputTokens: 100})
		require.NoError(t, err)
		require.Len(t, snapshotRows(t, ctx, sa, sess.ID), 1, "unchanged: no second snapshot row")
		snap := "user|" + snapshotText(t, todoA)
		require.Equal(t, []string{
			"system|you are a probe",
			"user|prior turn",
			snap,
			"user|go1",
		}, renderPrompt(model.prompts()[0]), "turn 1 exact table")
		require.Equal(t, []string{
			"system|you are a probe",
			"user|prior turn",
			snap,
			"user|go1",
			"assistant|ok",
			"user|go2",
		}, renderPrompt(model.prompts()[1]), "turn 2 exact table: turn-1 prefix preserved, no new snapshot")
	})

	t.Run("changed list appends a new snapshot", func(t *testing.T) {
		model := &todoSnapshotModel{}
		sa, env, sess, ctx := todoFixture(t, model)
		require.NoError(t, env.sessions.SetTodos(ctx, sess.ID, todoA, nil))
		_, err := sa.Run(ctx, SessionAgentCall{SessionID: sess.ID, Prompt: "go1", MaxOutputTokens: 100})
		require.NoError(t, err)
		require.NoError(t, env.sessions.SetTodos(ctx, sess.ID, todoB, nil))
		_, err = sa.Run(ctx, SessionAgentCall{SessionID: sess.ID, Prompt: "go2", MaxOutputTokens: 100})
		require.NoError(t, err)
		rows := snapshotRows(t, ctx, sa, sess.ID)
		require.Len(t, rows, 2)
		require.Equal(t, []string{
			"system|you are a probe",
			"user|prior turn",
			"user|" + snapshotText(t, todoA),
			"user|go1",
			"assistant|ok",
			"user|" + snapshotText(t, todoB),
			"user|go2",
		}, renderPrompt(model.prompts()[1]), "turn 2 exact table: the changed snapshot is appended before the new prompt")
	})

	t.Run("emptied list appends the empty snapshot", func(t *testing.T) {
		model := &todoSnapshotModel{}
		sa, env, sess, ctx := todoFixture(t, model)
		require.NoError(t, env.sessions.SetTodos(ctx, sess.ID, todoA, nil))
		_, err := sa.Run(ctx, SessionAgentCall{SessionID: sess.ID, Prompt: "go1", MaxOutputTokens: 100})
		require.NoError(t, err)
		require.NoError(t, env.sessions.SetTodos(ctx, sess.ID, nil, nil))
		_, err = sa.Run(ctx, SessionAgentCall{SessionID: sess.ID, Prompt: "go2", MaxOutputTokens: 100})
		require.NoError(t, err)
		rows := snapshotRows(t, ctx, sa, sess.ID)
		require.Len(t, rows, 2, "nonempty -> empty is a change: persist")
		require.Contains(t, rows[1].Content().Text, "todo list is currently empty")
		require.Equal(t, []string{
			"system|you are a probe",
			"user|prior turn",
			"user|" + snapshotText(t, todoA),
			"user|go1",
			"assistant|ok",
			"user|" + snapshotText(t, nil),
			"user|go2",
		}, renderPrompt(model.prompts()[1]), "turn 2 exact table: empty snapshot appended")
	})
}

// TestTodoSnapshotCompactionRepersists pins the summarization rule: once the
// pre-summary snapshot is truncated out of the visible history, the next
// turn re-persists the snapshot even though the todo list is unchanged.
//
// Mutant "skip re-persist after summarization" (GetSessionMessages stops
// truncating at SummaryMessageID): the row-count assertion fails (1 not 2).
func TestTodoSnapshotCompactionRepersists(t *testing.T) {
	model := &todoSnapshotModel{}
	sa, env, sess, ctx := todoFixture(t, model)
	agent := sa.(*sessionAgent)
	todos := []coresession.Todo{{Status: "pending", Content: "stable task"}}
	require.NoError(t, env.sessions.SetTodos(ctx, sess.ID, todos, nil))

	_, err := sa.Run(ctx, SessionAgentCall{SessionID: sess.ID, Prompt: "before summary", MaxOutputTokens: 100})
	require.NoError(t, err)
	require.Len(t, snapshotRows(t, ctx, agent, sess.ID), 1)

	// Compact: point the summary marker at the turn-1 ASSISTANT row (which
	// sorts after the snapshot), so the visible history no longer contains
	// the snapshot row -- the post-compaction shape GetSessionMessages makes.
	all, err := agent.messages.List(ctx, sess.ID)
	require.NoError(t, err)
	var summaryID string
	for _, m := range all {
		if m.Role == message.Assistant {
			summaryID = m.ID
		}
	}
	require.NotEmpty(t, summaryID, "turn 1 must have produced an assistant row")
	_, err = env.conn.ExecContext(ctx, `UPDATE sessions SET summary_message_id = ? WHERE id = ?`, summaryID, sess.ID)
	require.NoError(t, err)

	_, err = sa.Run(ctx, SessionAgentCall{SessionID: sess.ID, Prompt: "after summary", MaxOutputTokens: 100})
	require.NoError(t, err)
	require.Len(t, snapshotRows(t, ctx, agent, sess.ID), 2, "post-compaction the unchanged list is re-persisted exactly once")
}

// TestTodoSnapshotSubAgentSkips: sub-agents never see a todo reminder and
// never persist a snapshot row; their history carries no reminder at all.
func TestTodoSnapshotSubAgentSkips(t *testing.T) {
	env := testEnv(t)
	model := &todoSnapshotModel{}
	sa := testSessionAgent(env, model, model, "probe").(*sessionAgent)
	sa.isSubAgent = true
	ctx := context.Background()
	sess, err := env.sessions.Create(ctx, "sub probe")
	require.NoError(t, err)
	require.NoError(t, env.sessions.Rename(ctx, sess.ID, "sub titled"))
	_, err = env.messages.Create(ctx, sess.ID, message.CreateMessageParams{
		Role: message.User, Parts: []message.ContentPart{message.TextContent{Text: "prior turn"}},
	})
	require.NoError(t, err)

	_, err = sa.Run(ctx, SessionAgentCall{SessionID: sess.ID, Prompt: "go", MaxOutputTokens: 100})
	require.NoError(t, err)
	msgs, err := env.messages.List(ctx, sess.ID)
	require.NoError(t, err)
	for _, m := range msgs {
		require.NotEqual(t, sessionprompt.NoticeKindTodoSnapshot, m.NoticeKind, "sub-agent must never persist a todo snapshot")
	}
	require.Equal(t, 0, reminderCount(renderPrompt(model.prompts()[0])), "sub-agent provider history has no reminder")
}

// TestTodoSnapshotDrainPullKeepsNoticesTail drives a REAL pull (batch job
// debt -> completion notice -> wake -> Drain turn): the snapshot is persisted
// BEFORE the turn-start pull, so the pulled notice stays the FINAL user
// message the provider sees.
//
// Mutant "treat snapshot as last user prompt" (drop drainctl's
// `row.NoticeKind != ""` skip in LastUserMessageOrigin): the drainctl named
// test TestLastUserMessageOriginSkipsTodoSnapshot fails.
func TestTodoSnapshotDrainPullKeepsNoticesTail(t *testing.T) {
	env := testEnv(t)
	t.Cleanup(drainctl.StallWaitDumps)
	coord := newBatchRuntimeCoordinator()
	coord.sessions, coord.messages = env.sessions, env.messages
	coord.noticeStore = session.NewSessionNoticeStore(env.conn)
	bindBatchNodeFacts(t, coord, env.conn, env.workingDir)
	model := &todoSnapshotModel{}
	smartModel := Model{Model: model, CatwalkCfg: catwalk.Model{ContextWindow: 200000, DefaultMaxTokens: 10000}}
	sa := NewSessionAgent(SessionAgentOptions{
		SmartModel: smartModel, FastModel: smartModel, SystemPrompt: "probe",
		DataDirectory: env.workingDir, Sessions: env.sessions, Messages: env.messages,
		Tools: []fantasy.AgentTool{}, DisableAutoSummarize: true, Coord: coordinatorPortFrom(coord),
	})
	if ag, ok := sa.(*sessionAgent); ok && env.cleanup != nil {
		env.cleanup(ag.runWg.Wait)
	}
	ctx := context.Background()
	sess, err := env.sessions.Create(ctx, "drain snapshot probe")
	require.NoError(t, err)
	require.NoError(t, env.sessions.Rename(ctx, sess.ID, "already titled"))
	_, err = env.messages.Create(ctx, sess.ID, message.CreateMessageParams{
		Role: message.User, Parts: []message.ContentPart{message.TextContent{Text: "prior turn"}},
	})
	require.NoError(t, err)
	agent := sa.(*sessionAgent)
	require.NoError(t, agent.sessions.SetTodos(ctx, sess.ID, todoA, nil))

	// The completion lives in the batch store; the wake drives a real Drain
	// whose turn-start pull inserts the notice AFTER the turn-start snapshot.
	coord.subAgentDrivers.Register(sess.ID, toolwrap.Driver{Agent: sa, Call: SessionAgentCall{SessionID: sess.ID}})
	seedBatchJobDebt(t, env.conn, sess.ID, "call-1", false)
	coord.notifyAsyncCompletion(batchdispatch.AsyncCompletion{SessionID: sess.ID, Wake: true})
	coord.waitRecheckWakes()
	require.Eventually(t, func() bool {
		if agent.IsSessionBusy(sess.ID) {
			return false
		}
		return len(model.prompts()) >= 1
	}, 10*time.Second, 10*time.Millisecond, "the completion must wake exactly one Drain turn")

	require.Len(t, snapshotRows(t, ctx, sa, sess.ID), 1, "the Drain turn persists the snapshot too")
	prompts := model.prompts()
	require.NotEmpty(t, prompts, "the Drain must reach the provider")
	got := renderPrompt(prompts[len(prompts)-1])
	require.True(t, strings.HasPrefix(lastUserText(got), "Async job call-1 () finished."),
		"the pulled notice stays the final user message; the snapshot sits before it (tail=%q)", lastUserText(got))
	require.Equal(t, 1, reminderCount(got), "exactly one reminder: the persisted snapshot, no transient copy")
}

// TestTodoSnapshotStallRetryUsesPersistedPrompt: the stall retry re-issues
// the REAL user prompt with the persisted snapshot replayed from history --
// never a snapshot row as the prompt.
//
// Mutant "treat snapshot as last user prompt" (agent-side: if runTurn keyed
// the turn on the snapshot row) would surface here as the retry's final user
// message being the snapshot text.
func TestTodoSnapshotStallRetryUsesPersistedPrompt(t *testing.T) {
	env := testEnv(t)
	t.Cleanup(drainctl.StallWaitDumps)
	model := &todoStallModel{todoSnapshotModel: todoSnapshotModel{}, second: make(chan struct{}), third: make(chan struct{})}
	sa := testSessionAgent(env, model, model, "you are a probe").(*sessionAgent)
	sa.SetTimeoutOptions(false, time.Hour)
	sa.streamWatchdogTick = time.Hour
	ctx := context.Background()
	sess, err := env.sessions.Create(ctx, "New Session")
	require.NoError(t, err)
	require.NoError(t, sa.sessions.SetTodos(ctx, sess.ID, todoA, nil))

	t0 := time.Now()
	setNow := drainctl.InstallFakeStallNow(t)
	setNow(t0)
	done := make(chan error, 1)
	go func() {
		_, runErr := sa.Run(ctx, SessionAgentCall{SessionID: sess.ID, Prompt: "the real prompt", MaxOutputTokens: 100, CallOptions: &CallOptions{TurnStallTimeout: time.Second}})
		done <- runErr
	}()
	<-model.second
	clock, ok := drainctl.StallClockForTest(sess.ID)
	require.True(t, ok, "runTurn must arm the lower stall clock for the session")
	setNow(t0.Add(11 * time.Minute))
	drainctl.StallSamplerCheck(sess.ID, clock)
	<-model.third
	require.NoError(t, <-done)

	prompts := model.prompts()
	require.Len(t, prompts, 2, "the stall policy re-issued the provider step exactly once")
	for i, p := range prompts {
		rows := renderPrompt(p)
		require.Equal(t, 1, reminderCount(rows), "attempt %d: the persisted snapshot is replayed exactly once", i+1)
		require.Equal(t, "the real prompt", lastUserText(rows),
			"attempt %d: the retry selects the REAL user prompt, not the snapshot row", i+1)
		// The snapshot must sit BEFORE the final real prompt in the retry's
		// history (the retry reload persists the prompt row too, so the tail
		// may repeat it; position, not adjacency, is the contract).
		snapAt, promptAt := -1, -1
		for j, r := range rows {
			if strings.Contains(r, "<system_reminder>") && snapAt < 0 {
				snapAt = j
			}
			if r == "user|the real prompt" {
				promptAt = j
			}
		}
		require.Greater(t, promptAt, snapAt, "attempt %d: snapshot precedes the real prompt", i+1)
	}
}

// TestTodoSnapshotForkKeepsVerbatim: fork copies snapshot rows verbatim
// (keep), consistently with the transcript (the operator-reviewed decision in
// the interim report).
func TestTodoSnapshotForkKeepsVerbatim(t *testing.T) {
	model := &todoSnapshotModel{}
	sa, env, sess, ctx := todoFixture(t, model)
	agent := sa.(*sessionAgent)
	require.NoError(t, env.sessions.SetTodos(ctx, sess.ID, todoA, nil))
	_, err := sa.Run(ctx, SessionAgentCall{SessionID: sess.ID, Prompt: "go", MaxOutputTokens: 100})
	require.NoError(t, err)
	rows := snapshotRows(t, ctx, sa, sess.ID)
	require.Len(t, rows, 1)

	fork, copied, err := env.sessions.ForkSessionTx(ctx, sess.ID, coresession.ForkOptions{Title: "fork probe"})
	require.NoError(t, err)
	require.Positive(t, copied)
	forkRows, err := agent.messages.List(ctx, fork.ID)
	require.NoError(t, err)
	var forkSnaps []message.Message
	for _, m := range forkRows {
		if m.Role == message.User && m.NoticeKind == sessionprompt.NoticeKindTodoSnapshot {
			forkSnaps = append(forkSnaps, m)
		}
	}
	require.Len(t, forkSnaps, 1, "fork keeps the snapshot row")
	require.Equal(t, rows[0].Content().Text, forkSnaps[0].Content().Text, "verbatim text")
	require.Equal(t, sessionprompt.NoticeKindTodoSnapshot, forkSnaps[0].NoticeKind, "verbatim NoticeKind")
}
