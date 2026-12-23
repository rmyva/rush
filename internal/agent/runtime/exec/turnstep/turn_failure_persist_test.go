package turnstep

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"charm.land/fantasy"
	"github.com/stretchr/testify/require"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/sessionprompt"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// countingMessages wraps the real message service (test-side only) to count
// plain Update calls, so the batch path (UpdateTx inside
// BatchReactionMarkReactedWithMessageUpdate) is distinguishable from the
// plain-update fallback. Everything else delegates to the real service, so
// the transactional write still runs against the real SQLite store.
type countingMessages struct {
	message.Service
	updates atomic.Int32
}

func (c *countingMessages) Update(ctx context.Context, m message.Message) error {
	c.updates.Add(1)
	return c.Service.Update(ctx, m)
}

// newPersistTestEnv builds the honest real batch store + message service on a
// fresh temp SQLite database (the same fixture convention as the agent
// package's newTestBatchStore, re-created here because _test.go helpers
// cannot be imported across packages).
func newPersistTestEnv(t *testing.T, owner string) (*session.BatchStore, *countingMessages, *db.Queries, context.Context) {
	t.Helper()
	ctx := context.Background()
	conn, err := db.Connect(ctx, t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(conn)) })
	q := db.New(conn)
	_, err = q.CreateSession(ctx, db.CreateSessionParams{ID: owner, Title: owner})
	require.NoError(t, err)
	msgs := &countingMessages{Service: message.NewService(q)}
	return session.NewBatchStore(conn), msgs, q, ctx
}

// persistFixture creates a real assistant message row holding reaction
// content (text), then returns a snap carrying the failure finish under test.
func persistFixture(t *testing.T, msgs *countingMessages, ctx context.Context, owner, title, details string) message.Message {
	t.Helper()
	created, err := msgs.Create(ctx, owner, message.CreateMessageParams{
		Role:  message.Assistant,
		Parts: []message.ContentPart{message.TextContent{Text: "a real question for the operator"}},
	})
	require.NoError(t, err)
	snap := created.Clone()
	snap.AddFinish(message.FinishReasonError, title, details)
	return snap
}

// Revert check: a reaction route swap that skips marking or a dropped mark leaves the seeded notice unreacted; a dropped finish fails finish assertions.
// A plain-update reroute fails the zero-count assertion.
func TestPersistFailureFinishAwaitingUsesBatchReactionStore(t *testing.T) {
	t.Parallel()
	owner := "persist-owner-s1"
	store, msgs, q, ctx := newPersistTestEnv(t, owner)
	handler := &TurnFailureHandler{
		Host:     TurnFailureHost{BatchReactionStore: func() *session.BatchStore { return store }},
		Messages: msgs,
		Call:     agentcall.SessionAgentCall{SessionID: owner},
	}
	snap := persistFixture(t, msgs, ctx, handler.Call.SessionID, "Awaiting your answer", "the question stays open")
	notice, err := q.InsertSessionNotice(ctx, db.InsertSessionNoticeParams{
		Owner: owner, Kind: "child_question", Text: "which?", Wake: 1, CreatedAt: 1, UpdatedAt: 1,
	})
	require.NoError(t, err)
	deliveredNotice, err := q.PullPendingSessionNotice(ctx, db.PullPendingSessionNoticeParams{ID: notice.ID, UpdatedAt: 2})
	require.NoError(t, err)
	require.Equal(t, "done", deliveredNotice.Delivery)

	require.NoError(t, handler.persistFailureFinish(ctx, snap, true))
	// Batch path taken: the one-transaction mark-reacted write used UpdateTx,
	// so no plain Update call may have happened.
	require.Zero(t, msgs.updates.Load(), "plain Messages.Update must not run on the batch path")
	gotNotice, err := q.GetSessionNotice(ctx, notice.ID)
	require.NoError(t, err)
	require.EqualValues(t, 1, gotNotice.Reacted, "qualifying delivered notice must be marked reacted")
	// Persisted message includes the failure finish.
	got, err := msgs.Get(ctx, snap.SessionID, snap.ID)
	require.NoError(t, err)
	finish := got.FinishPart()
	require.NotNil(t, finish)
	require.Equal(t, message.FinishReasonError, finish.Reason)
	require.Equal(t, "Awaiting your answer", finish.Message)
	require.Equal(t, "the question stays open", finish.Details)
}

// Revert check: rerouting/dropping the control plain update fails the exact-one-update or persisted-finish assertion.
func TestPersistFailureFinishNoReactionUsesPlainUpdate(t *testing.T) {
	t.Parallel()
	owner := "persist-owner-s2"
	store, msgs, _, ctx := newPersistTestEnv(t, owner)
	handler := &TurnFailureHandler{
		Host:     TurnFailureHost{BatchReactionStore: func() *session.BatchStore { return store }},
		Messages: msgs,
		Call:     agentcall.SessionAgentCall{SessionID: owner},
	}
	created, err := msgs.Create(ctx, handler.Call.SessionID, message.CreateMessageParams{
		Role: message.Assistant,
		// Empty parts: HasReactionContent is false, so the awaiting snap
		// still takes the control branch.
		Parts: nil,
	})
	require.NoError(t, err)
	snap := created.Clone()
	snap.AddFinish(message.FinishReasonError, "Provider Error", "boom")

	require.NoError(t, handler.persistFailureFinish(ctx, snap, true))
	require.Equal(t, int32(1), msgs.updates.Load(), "control branch must use exactly one plain Messages.Update")
	got, err := msgs.Get(ctx, snap.SessionID, snap.ID)
	require.NoError(t, err)
	finish := got.FinishPart()
	require.NotNil(t, finish)
	require.Equal(t, message.FinishReasonError, finish.Reason)
	require.Equal(t, "Provider Error", finish.Message)
}

// Revert check: rerouting/dropping the nil-store plain-update fallback fails the exact-one-update or persisted-finish assertion.
func TestPersistFailureFinishNilStoreFallsBackToPlainUpdate(t *testing.T) {
	t.Parallel()
	owner := "persist-owner-s3"
	_, msgs, _, ctx := newPersistTestEnv(t, owner)
	handler := &TurnFailureHandler{
		Host:     TurnFailureHost{BatchReactionStore: func() *session.BatchStore { return nil }},
		Messages: msgs,
		Call:     agentcall.SessionAgentCall{SessionID: owner},
	}
	snap := persistFixture(t, msgs, ctx, handler.Call.SessionID, "Awaiting your answer", "fallback")

	require.NoError(t, handler.persistFailureFinish(ctx, snap, true))
	require.Equal(t, int32(1), msgs.updates.Load(), "nil store must fall back to one plain Messages.Update")
	got, err := msgs.Get(ctx, snap.SessionID, snap.ID)
	require.NoError(t, err)
	require.NotNil(t, got.FinishPart())
}

func TestHandleStreamFailureParkOutcomePersistsToolUseWithoutFailureResult(t *testing.T) {
	t.Parallel()
	const (
		owner      = "park-outcome-turnstep"
		toolCallID = "parked-ask-call"
		toolInput  = `{"question":"which option?"}`
	)
	_, msgs, _, ctx := newPersistTestEnv(t, owner)
	parked := &agentcall.ParkOutcome{Depth: 2, Sequence: 7}
	normalized := NormalizeTurnError(parked)
	require.Same(t, parked, normalized, "normalization must not rewrite a park outcome")
	assistant, err := msgs.Create(ctx, owner, message.CreateMessageParams{
		Role: message.Assistant,
		Parts: []message.ContentPart{message.ToolCall{
			ID: toolCallID, Name: "ask_question", Input: toolInput, Finished: false,
		}},
	})
	require.NoError(t, err)
	assistantPtr := &assistant

	handler := &TurnFailureHandler{
		Call:        agentcall.SessionAgentCall{SessionID: owner},
		Ctx:         ctx,
		Messages:    msgs,
		SessionLock: &sync.Mutex{},
		Assistant:   &assistantPtr,
	}
	result, nextCall, continued, gotErr := handler.HandleStreamFailure(nil, parked, true)
	require.Same(t, parked, gotErr, "parking must preserve the original error even after a user message was created")
	require.Nil(t, result)
	require.Equal(t, agentcall.SessionAgentCall{}, nextCall)
	require.False(t, continued, "parking must not request a provider continuation")

	persisted, err := msgs.List(ctx, owner)
	require.NoError(t, err)
	require.Len(t, persisted, 1, "parking must not create a failure tool-result row")
	gotAssistant := persisted[0]
	require.Equal(t, message.Assistant, gotAssistant.Role)
	require.Equal(t, []message.ToolCall{{ID: toolCallID, Name: "ask_question", Input: toolInput, Finished: true}}, gotAssistant.ToolCalls())
	finish := gotAssistant.FinishPart()
	require.NotNil(t, finish)
	require.Equal(t, message.FinishReasonToolUse, finish.Reason)
	require.Empty(t, finish.Message)
	require.Empty(t, finish.Details)
	require.Empty(t, gotAssistant.ToolResults())

	// Once the external answer arrives, the exact prompt-conversion component
	// used by the next provider step must see assistant tool-use followed by
	// the matching tool-role answer, not a synthetic failure result.
	_, err = msgs.Create(ctx, owner, message.CreateMessageParams{
		Role:  message.Tool,
		Parts: []message.ContentPart{message.ToolResult{ToolCallID: toolCallID, Name: "ask_question", Content: `"blue"`}},
	})
	require.NoError(t, err)
	persisted, err = msgs.List(ctx, owner)
	require.NoError(t, err)
	history, _ := (sessionprompt.PromptComponent{IsSubAgent: true}).PreparePrompt(persisted, nil, "")
	require.Len(t, history, 2)
	require.Equal(t, fantasy.MessageRoleAssistant, history[0].Role)
	require.Equal(t, fantasy.MessageRoleTool, history[1].Role)
	toolCall, ok := history[0].Content[0].(fantasy.ToolCallPart)
	require.True(t, ok)
	require.Equal(t, toolCallID, toolCall.ToolCallID)
	toolResult, ok := history[1].Content[0].(fantasy.ToolResultPart)
	require.True(t, ok)
	require.Equal(t, toolCallID, toolResult.ToolCallID)
}

type failingUpdateMessages struct{ message.Service }

func (failingUpdateMessages) Update(context.Context, message.Message) error {
	return errors.New("update refused")
}

// A park whose tool-use finish cannot be persisted must not be reported as a
// park: the history would lack the finish the later tool-role answer needs.
// Revert check: logging the update error and returning the park outcome again
// makes errors.As(*ParkOutcome) succeed and fails this test.
func TestHandleStreamFailureParkOutcomeFailsClosedWhenFinishNotPersisted(t *testing.T) {
	t.Parallel()
	const owner = "park-outcome-persist-fail"
	_, msgs, _, ctx := newPersistTestEnv(t, owner)
	assistant, err := msgs.Create(ctx, owner, message.CreateMessageParams{
		Role:  message.Assistant,
		Parts: []message.ContentPart{message.ToolCall{ID: "call-1", Name: "ask_question", Input: `{"question":"q"}`}},
	})
	require.NoError(t, err)
	assistantPtr := &assistant
	handler := &TurnFailureHandler{
		Call:        agentcall.SessionAgentCall{SessionID: owner},
		Ctx:         ctx,
		Messages:    failingUpdateMessages{Service: msgs},
		SessionLock: &sync.Mutex{},
		Assistant:   &assistantPtr,
	}
	_, _, continued, gotErr := handler.HandleStreamFailure(nil, &agentcall.ParkOutcome{Depth: 1, Sequence: 1}, false)
	require.Error(t, gotErr)
	var parked *agentcall.ParkOutcome
	require.False(t, errors.As(gotErr, &parked), "an unpersisted park must not look like a park")
	require.ErrorContains(t, gotErr, "update refused")
	require.False(t, continued)
}

// A message with reaction content that is NOT awaiting an answer takes the
// plain update and leaves the owner's delivered notice unreacted.
// Revert check: dropping `awaiting &&` from the branch condition routes this
// case through the batch mark, which skips the plain update and marks the notice.
func TestPersistFailureFinishNotAwaitingWithReactionContentUsesPlainUpdate(t *testing.T) {
	t.Parallel()
	owner := "persist-owner-s4"
	store, msgs, q, ctx := newPersistTestEnv(t, owner)
	handler := &TurnFailureHandler{
		Host:     TurnFailureHost{BatchReactionStore: func() *session.BatchStore { return store }},
		Messages: msgs,
		Call:     agentcall.SessionAgentCall{SessionID: owner},
	}
	snap := persistFixture(t, msgs, ctx, handler.Call.SessionID, "Provider Error", "not a question")
	notice, err := q.InsertSessionNotice(ctx, db.InsertSessionNoticeParams{
		Owner: owner, Kind: "child_question", Text: "which?", Wake: 1, CreatedAt: 1, UpdatedAt: 1,
	})
	require.NoError(t, err)
	_, err = q.PullPendingSessionNotice(ctx, db.PullPendingSessionNoticeParams{ID: notice.ID, UpdatedAt: 2})
	require.NoError(t, err)

	require.NoError(t, handler.persistFailureFinish(ctx, snap, false))
	require.Equal(t, int32(1), msgs.updates.Load(), "a message that is not awaiting uses exactly one plain Messages.Update")
	gotNotice, err := q.GetSessionNotice(ctx, notice.ID)
	require.NoError(t, err)
	require.Zero(t, gotNotice.Reacted, "the delivered notice must stay unreacted when the turn did not ask a question")
	got, err := msgs.Get(ctx, snap.SessionID, snap.ID)
	require.NoError(t, err)
	finish := got.FinishPart()
	require.NotNil(t, finish)
	require.Equal(t, "Provider Error", finish.Message)
}
