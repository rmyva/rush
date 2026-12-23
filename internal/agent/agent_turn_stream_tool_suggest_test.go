// turnStream.onToolResult is the only production caller of
// augmentUnknownToolResult (agent_turn_stream.go's fork-patch hook). The unit
// tests in tool_suggest_test.go cover the rewrite itself; these drive the real
// entry point end to end — a real message service, the plain Create path, and
// the rewrite observed in what was actually persisted.
package agent

import (
	"context"
	"errors"
	"testing"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/drainctl"
	"github.com/PHPCraftdream/rush/internal/kit/sync/csync"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

// toolSuggestFixture builds the thinnest turnStream that reaches the hook: a
// sessionAgent with real messages and real tools but no coordinator, so every
// result is persisted by onToolResult's plain Create path.
type toolSuggestFixture struct {
	svc message.Service
	ts  *turnStream
}

func newToolSuggestFixture(t *testing.T, sessionID string) *toolSuggestFixture {
	t.Helper()
	// Same connection helper the ack-gate fixture uses: it opens a migrated
	// DB and disables foreign keys, so the session row does not have to exist
	// for the tool message to be created.
	conn := batchFixtureConnNoFK(t)
	svc := message.NewService(db.New(conn))
	sa := &sessionAgent{
		messages: svc,
		tools: csync.NewSliceFrom([]fantasy.AgentTool{
			fantasy.NewAgentTool("bash", "run a command", func(_ context.Context, _ struct{}, _ fantasy.ToolCall) (fantasy.ToolResponse, error) {
				return fantasy.NewTextResponse("out"), nil
			}),
			fantasy.NewAgentTool("grep", "search files", func(_ context.Context, _ struct{}, _ fantasy.ToolCall) (fantasy.ToolResponse, error) {
				return fantasy.NewTextResponse("out"), nil
			}),
			fantasy.NewAgentTool("view", "read a file", func(_ context.Context, _ struct{}, _ fantasy.ToolCall) (fantasy.ToolResponse, error) {
				return fantasy.NewTextResponse("out"), nil
			}),
		}),
	}
	return &toolSuggestFixture{
		svc: svc,
		ts: &turnStream{
			a: sa, ctx: t.Context(), currentAssistant: &message.Message{SessionID: sessionID},
			bumpActivity: func() {}, toolFinished: func() {},
		},
	}
}

// savedResult persists one fantasy tool result through onToolResult and
// returns the ToolResult part of the newest message.
func (f *toolSuggestFixture) savedResult(t *testing.T, result fantasy.ToolResultContent) message.ToolResult {
	t.Helper()
	require.NoError(t, f.ts.onToolResult(result))
	msgs, err := f.svc.List(context.Background(), f.ts.currentAssistant.SessionID)
	require.NoError(t, err)
	require.NotEmpty(t, msgs)
	last := msgs[len(msgs)-1]
	require.NotEmpty(t, last.Parts)
	tr, ok := last.Parts[0].(message.ToolResult)
	require.True(t, ok, "first part is the persisted ToolResult, got %T", last.Parts[0])
	return tr
}

func TestOnToolResult_AugmentsUnknownToolError(t *testing.T) {
	t.Parallel()

	t.Run("close match is rewritten with a suggestion", func(t *testing.T) {
		t.Parallel()
		f := newToolSuggestFixture(t, "sugg-1")
		saved := f.savedResult(t, fantasy.ToolResultContent{
			ToolCallID: "c1", ToolName: "gash",
			Result: fantasy.ToolResultOutputContentError{Error: errors.New("tool not found: gash")},
		})
		require.True(t, saved.IsError, "the error flag is kept")
		require.Contains(t, saved.Content, `tool not found: "gash"`)
		require.Contains(t, saved.Content, `did you mean "bash"?`)
	})

	t.Run("distant name gets the available list", func(t *testing.T) {
		t.Parallel()
		f := newToolSuggestFixture(t, "sugg-2")
		saved := f.savedResult(t, fantasy.ToolResultContent{
			ToolCallID: "c2", ToolName: "totally_bogus_tool",
			Result: fantasy.ToolResultOutputContentError{Error: errors.New("tool not found: totally_bogus_tool")},
		})
		require.True(t, saved.IsError)
		require.Contains(t, saved.Content, `tool not found: "totally_bogus_tool"`)
		require.Contains(t, saved.Content, "Available tools: bash, grep, view")
	})

	t.Run("non tool-not-found errors pass through", func(t *testing.T) {
		t.Parallel()
		f := newToolSuggestFixture(t, "sugg-3")
		saved := f.savedResult(t, fantasy.ToolResultContent{
			ToolCallID: "c3", ToolName: "bash",
			Result: fantasy.ToolResultOutputContentError{Error: errors.New("permission denied")},
		})
		require.True(t, saved.IsError)
		require.Equal(t, "permission denied", saved.Content)
	})

	t.Run("successful results pass through", func(t *testing.T) {
		t.Parallel()
		f := newToolSuggestFixture(t, "sugg-4")
		saved := f.savedResult(t, fantasy.ToolResultContent{
			ToolCallID: "c4", ToolName: "view",
			Result: fantasy.ToolResultOutputContentText{Text: "file contents"},
		})
		require.False(t, saved.IsError)
		require.Equal(t, "file contents", saved.Content)
	})
}

// toolStampFixture drives the two callbacks that own the tool event stamps
// (onToolCall, onToolResult) against a real message service, so the stamp is
// observed in what was actually persisted rather than in memory alone.
type toolStampFixture struct {
	svc message.Service
	ts  *turnStream
}

func newToolStampFixture(t *testing.T, sessionID string) *toolStampFixture {
	t.Helper()
	conn := batchFixtureConnNoFK(t)
	svc := message.NewService(db.New(conn))
	return &toolStampFixture{
		svc: svc,
		ts: &turnStream{
			a:                  &sessionAgent{messages: svc},
			ctx:                t.Context(),
			genCtx:             t.Context(),
			call:               SessionAgentCall{SessionID: sessionID},
			stall:              drainctl.NewStallClockForTest(t, sessionID, nil),
			sanitizedToolCalls: map[string]bool{},
			bumpActivity:       func() {},
			toolStarted:        func() {},
			toolFinished:       func() {},
			notifyUI:           func() error { return nil },
		},
	}
}

// beginStep installs a real assistant row as the step's current message.
func (f *toolStampFixture) beginStep(t *testing.T, sessionID string, parts ...message.ContentPart) *message.Message {
	t.Helper()
	if parts == nil {
		parts = []message.ContentPart{}
	}
	msg, err := f.svc.Create(context.Background(), sessionID, message.CreateMessageParams{
		Role:  message.Assistant,
		Parts: parts,
	})
	require.NoError(t, err)
	f.ts.currentAssistant = &msg
	return &msg
}

func (f *toolStampFixture) savedMessage(t *testing.T, id string) message.Message {
	t.Helper()
	msg, err := f.svc.Get(context.Background(), f.ts.call.SessionID, id)
	require.NoError(t, err)
	return msg
}

func TestOnToolCall_StampsIssuedAtOnTheExistingWrite(t *testing.T) {
	t.Parallel()

	const sessionID = "stamp-call"
	f := newToolStampFixture(t, sessionID)
	step := f.beginStep(t, sessionID)
	require.NoError(t, f.ts.onToolInputStart("call_a", "bash"))
	require.NoError(t, f.ts.onToolInputDelta("call_a", `{"command":"true"}`))
	require.NoError(t, f.ts.onToolInputEnd("call_a"))

	before := time.Now().Unix()
	require.NoError(t, f.ts.onToolCall(fantasy.ToolCallContent{
		ToolCallID: "call_a", ToolName: "bash", Input: `{"command":"true"}`,
	}))
	after := time.Now().Unix()

	saved := f.savedMessage(t, step.ID)
	calls := saved.ToolCalls()
	require.Len(t, calls, 1, "the placeholder part is replaced, not duplicated")
	require.GreaterOrEqual(t, calls[0].IssuedAt, before)
	require.LessOrEqual(t, calls[0].IssuedAt, after)
}

func TestOnToolCall_StampsParallelAndReusedCallIDs(t *testing.T) {
	t.Parallel()

	const sessionID = "stamp-call-ids"
	f := newToolStampFixture(t, sessionID)
	step := f.beginStep(t, sessionID)

	// Parallel calls of one step: fantasy fires every OnToolCall before
	// executing any tool, so each call gets its own part and its own stamp.
	beforeParallel := time.Now().Unix()
	require.NoError(t, f.ts.onToolCall(fantasy.ToolCallContent{ToolCallID: "call_a", ToolName: "bash", Input: `{}`}))
	require.NoError(t, f.ts.onToolCall(fantasy.ToolCallContent{ToolCallID: "call_b", ToolName: "grep", Input: `{}`}))
	afterParallel := time.Now().Unix()

	saved := f.savedMessage(t, step.ID)
	calls := saved.ToolCalls()
	require.Len(t, calls, 2)
	require.Equal(t, "call_a", calls[0].ID)
	require.Equal(t, "call_b", calls[1].ID)
	require.GreaterOrEqual(t, calls[0].IssuedAt, beforeParallel)
	require.LessOrEqual(t, calls[0].IssuedAt, afterParallel)
	require.GreaterOrEqual(t, calls[1].IssuedAt, beforeParallel)
	require.LessOrEqual(t, calls[1].IssuedAt, afterParallel)

	// A reused call ID (Call IDs repeat across steps) is a new issuance on
	// the same part: it replaces the part and moves the stamp forward.
	beforeReuse := time.Now().Unix()
	require.NoError(t, f.ts.onToolCall(fantasy.ToolCallContent{ToolCallID: "call_a", ToolName: "bash", Input: `{}`}))
	afterReuse := time.Now().Unix()

	saved = f.savedMessage(t, step.ID)
	calls = saved.ToolCalls()
	require.Len(t, calls, 2, "a reused ID never adds a third part")
	require.Equal(t, "call_a", calls[0].ID)
	require.GreaterOrEqual(t, calls[0].IssuedAt, beforeReuse)
	require.LessOrEqual(t, calls[0].IssuedAt, afterReuse)
}

func TestOnToolResult_StampsResultAtAsToolRuntime(t *testing.T) {
	t.Parallel()

	const sessionID = "stamp-result"
	f := newToolStampFixture(t, sessionID)
	issued := time.Now().Unix() - 120
	step := f.beginStep(t, sessionID,
		message.ToolCall{ID: "call_slow", Name: "bash", Input: `{}`, Finished: true, IssuedAt: issued},
	)

	before := time.Now().Unix()
	require.NoError(t, f.ts.onToolResult(fantasy.ToolResultContent{
		ToolCallID: "call_slow", ToolName: "bash",
		Result: fantasy.ToolResultOutputContentText{Text: "done"},
	}))
	after := time.Now().Unix()

	msgs, err := f.svc.List(context.Background(), sessionID)
	require.NoError(t, err)
	require.Len(t, msgs, 2, "the call row plus the result row")
	result := msgs[1].ToolResults()[0]
	require.Equal(t, "call_slow", result.ToolCallID)
	require.GreaterOrEqual(t, result.ResultAt, before)
	require.LessOrEqual(t, result.ResultAt, after)

	savedStep := f.savedMessage(t, step.ID)
	call := savedStep.ToolCalls()[0]
	require.EqualValues(t, issued, call.IssuedAt, "the call keeps its own issuance clock")
	require.GreaterOrEqual(t, result.ResultAt-call.IssuedAt, int64(120),
		"a two-minute tool runtime is measured from the stamps, not inferred from the call row's message time")
}
