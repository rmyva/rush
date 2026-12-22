package turnstep

import (
	"context"
	"testing"

	"charm.land/fantasy"
	"github.com/stretchr/testify/require"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/retrycls"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

func TestHasReactionContent(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		msg  message.Message
		want bool
	}{
		{"empty", message.Message{Role: message.Assistant}, false},
		{"text", message.Message{Role: message.Assistant, Parts: []message.ContentPart{message.TextContent{Text: "an answer"}}}, true},
		{"tool call", message.Message{Role: message.Assistant, Parts: []message.ContentPart{message.ToolCall{ID: "c1", Name: "bash"}}}, true},
		{"reasoning only", message.Message{Role: message.Assistant, Parts: []message.ContentPart{message.ReasoningContent{Thinking: "thinking"}}}, true},
	}
	for _, tc := range cases {
		require.Equal(t, tc.want, HasReactionContent(tc.msg), tc.name)
	}
}

func TestClassifyStepFinishReason(t *testing.T) {
	t.Parallel()
	step := func(reason fantasy.FinishReason, content ...fantasy.Content) fantasy.StepResult {
		return fantasy.StepResult{Response: fantasy.Response{FinishReason: reason, Content: content}}
	}
	require.Equal(t, message.FinishReasonMaxTokens, ClassifyStepFinishReason(step(fantasy.FinishReasonLength)))
	require.Equal(t, message.FinishReasonEndTurn, ClassifyStepFinishReason(step(fantasy.FinishReasonStop)))
	require.Equal(t, message.FinishReasonToolUse, ClassifyStepFinishReason(step(fantasy.FinishReasonToolCalls)))
	require.Equal(t, message.FinishReasonUnknown, ClassifyStepFinishReason(step(fantasy.FinishReasonError)))

	// A tool result that halted the turn upgrades a tool-use step to an end
	// of turn: the model will not be called again.
	halted := step(fantasy.FinishReasonToolCalls, fantasy.ToolResultContent{ToolCallID: "c1", ToolName: "bash", StopTurn: true})
	require.Equal(t, message.FinishReasonEndTurn, ClassifyStepFinishReason(halted))
	// A tool result that did not halt the turn leaves it a tool-use step.
	running := step(fantasy.FinishReasonToolCalls, fantasy.ToolResultContent{ToolCallID: "c1", ToolName: "bash"})
	require.Equal(t, message.FinishReasonToolUse, ClassifyStepFinishReason(running))
}

func TestStepToolCapabilities(t *testing.T) {
	t.Parallel()
	named := func(names ...string) []fantasy.AgentTool {
		set := make([]fantasy.AgentTool, 0, len(names))
		for _, name := range names {
			set = append(set, fantasy.NewAgentTool(name, "test tool",
				func(context.Context, struct{}, fantasy.ToolCall) (fantasy.ToolResponse, error) {
					return fantasy.ToolResponse{}, nil
				}))
		}
		return set
	}

	canEdit, canDelegate := StepToolCapabilities(nil)
	require.False(t, canEdit)
	require.False(t, canDelegate)

	for _, editTool := range []string{
		tools.EditToolName, tools.MultiEditToolName, tools.WriteToolName, tools.FSWriteToolName,
		tools.FSReplaceToolName, tools.FSWriteLinesToolName, tools.FSDeleteToolName,
	} {
		canEdit, canDelegate = StepToolCapabilities(named(tools.BashToolName, editTool))
		require.True(t, canEdit, "editing tool %q", editTool)
		require.False(t, canDelegate, "editing tool %q", editTool)
	}

	canEdit, canDelegate = StepToolCapabilities(named(tools.BashToolName, modelkit.AgentToolName))
	require.False(t, canEdit)
	require.True(t, canDelegate, "the agent tool delegates")

	canEdit, canDelegate = StepToolCapabilities(named(tools.BashToolName))
	require.False(t, canEdit)
	require.False(t, canDelegate)
}

func TestHasToolResultAfterAssistantPosition(t *testing.T) {
	t.Parallel()
	toolMsg := func(id, callID string) message.Message {
		return message.Message{ID: id, Role: message.Tool, Parts: []message.ContentPart{message.ToolResult{ToolCallID: callID}}}
	}
	assistant := message.Message{ID: "a1", Role: message.Assistant}

	// Tool-call IDs can be reused across turns: an older result with the
	// same ID, before the issuing assistant message, must not count.
	older := []message.Message{toolMsg("t0", "c1"), assistant}
	require.False(t, HasToolResultAfterAssistantPosition(older, "a1", "c1"))

	after := []message.Message{toolMsg("t0", "c1"), assistant, toolMsg("t1", "c1")}
	require.True(t, HasToolResultAfterAssistantPosition(after, "a1", "c1"))

	otherCall := []message.Message{assistant, toolMsg("t1", "c2")}
	require.False(t, HasToolResultAfterAssistantPosition(otherCall, "a1", "c1"))

	require.False(t, HasToolResultAfterAssistantPosition(after, "missing", "c1"), "an unknown assistant message holds no result")
}

// Revert-check: treat every unknown finish as a cut stream and a filtered or
// oddly finished answer is discarded and re-sent.
func TestUnknownFinish(t *testing.T) {
	t.Parallel()
	step := func(reason fantasy.FinishReason, raw string) []fantasy.StepResult {
		r := fantasy.Response{FinishReason: reason}
		if raw != "" {
			r.Warnings = []fantasy.CallWarning{{RawFinishReason: raw}}
		}
		return []fantasy.StepResult{{Response: r}}
	}
	for _, tc := range []struct {
		name  string
		steps []fantasy.StepResult
		want  message.FinishReason
		title string
	}{
		{"no reason sent", step(fantasy.FinishReasonUnknown, ""), message.FinishReasonError, retrycls.IncompleteStreamFinishTitle},
		{"provider error", step(fantasy.FinishReasonError, "insufficient_system_resource"), message.FinishReasonError, retrycls.IncompleteStreamFinishTitle},
		{"content filter", step(fantasy.FinishReasonContentFilter, "content_filter"), message.FinishReasonError, ContentFilterFinishTitle},
		{"unmapped reason", step(fantasy.FinishReasonUnknown, "eos"), message.FinishReasonUnknown, ""},
		{"other", step(fantasy.FinishReasonOther, ""), message.FinishReasonUnknown, ""},
	} {
		reason, title, _ := UnknownFinish(tc.steps, "prov", "mod")
		require.Equal(t, tc.want, reason, tc.name)
		require.Equal(t, tc.title, title, tc.name)
	}
}
