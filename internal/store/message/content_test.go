package message

import (
	"encoding/base64"
	"fmt"
	"strings"
	"testing"

	"charm.land/fantasy"
	"charm.land/fantasy/providers/anthropic"
	"charm.land/fantasy/providers/google"
	"charm.land/fantasy/providers/openai"
	"github.com/stretchr/testify/require"
)

func TestReasoningMutatorsPreserveReplayMetadata(t *testing.T) {
	responsesData := &openai.ResponsesReasoningMetadata{}
	msg := &Message{Role: Assistant}
	msg.AppendReasoningContent("thinking")
	msg.AppendThoughtSignature("thought-signature", "tool-id")
	msg.AppendReasoningSignature("signature")
	msg.SetReasoningResponsesData(responsesData)
	msg.AppendReasoningContent(" more")
	msg.AppendReasoningSignature("+signature")
	msg.FinishThinking()

	reasoning := msg.ReasoningContent()
	require.Equal(t, "thinking more", reasoning.Thinking)
	require.Equal(t, "signature+signature", reasoning.Signature)
	require.Equal(t, "thought-signature", reasoning.ThoughtSignature)
	require.Equal(t, "tool-id", reasoning.ToolID)
	require.Same(t, responsesData, reasoning.ResponsesData)

	messages := msg.ToAIMessage()
	require.Len(t, messages, 1)
	require.Len(t, messages[0].Content, 1)
	part, ok := messages[0].Content[0].(fantasy.ReasoningPart)
	require.True(t, ok)
	require.Equal(t, "thinking more", part.Text)
	require.Equal(t, "signature+signature", part.ProviderOptions[anthropic.Name].(*anthropic.ReasoningOptionMetadata).Signature)
	require.Equal(t, responsesData, part.ProviderOptions[openai.Name])
	googleData := part.ProviderOptions[google.Name].(*google.ReasoningMetadata)
	require.Equal(t, "thought-signature", googleData.Signature)
	require.Equal(t, "tool-id", googleData.ToolID)
}

func makeTestAttachments(n int, contentSize int) []Attachment {
	attachments := make([]Attachment, n)
	content := []byte(strings.Repeat("x", contentSize))
	for i := range n {
		attachments[i] = Attachment{
			FilePath: fmt.Sprintf("/path/to/file%d.txt", i),
			MimeType: "text/plain",
			Content:  content,
		}
	}
	return attachments
}

func TestToAIMessage_CorruptedMediaData(t *testing.T) {
	t.Parallel()

	msg := &Message{
		Role: Tool,
		Parts: []ContentPart{
			ToolResult{
				ToolCallID: "call_123",
				Name:       "screenshot",
				Content:    "Loaded image/png content",
				Data:       "abc\x80def",
				MIMEType:   "image/png",
			},
		},
	}

	messages := msg.ToAIMessage()
	require.Len(t, messages, 1)
	require.Len(t, messages[0].Content, 1)

	part, ok := messages[0].Content[0].(fantasy.ToolResultPart)
	require.True(t, ok)

	require.Equal(t, "call_123", part.ToolCallID)

	textContent, ok := part.Output.(fantasy.ToolResultOutputContentText)
	require.True(t, ok, "corrupted media should be downgraded to text")
	require.Equal(t, mediaLoadFailedPlaceholder, textContent.Text)
}

func TestToAIMessage_ValidMediaData(t *testing.T) {
	t.Parallel()

	validBase64 := base64.StdEncoding.EncodeToString([]byte{0x89, 0x50, 0x4E, 0x47})

	msg := &Message{
		Role: Tool,
		Parts: []ContentPart{
			ToolResult{
				ToolCallID: "call_456",
				Name:       "screenshot",
				Content:    "Loaded image/png content",
				Data:       validBase64,
				MIMEType:   "image/png",
			},
		},
	}

	messages := msg.ToAIMessage()
	require.Len(t, messages, 1)
	require.Len(t, messages[0].Content, 1)

	part, ok := messages[0].Content[0].(fantasy.ToolResultPart)
	require.True(t, ok)

	require.Equal(t, "call_456", part.ToolCallID)

	mediaContent, ok := part.Output.(fantasy.ToolResultOutputContentMedia)
	require.True(t, ok, "valid media should remain as media")
	require.Equal(t, validBase64, mediaContent.Data)
	require.Equal(t, "image/png", mediaContent.MediaType)
}

func TestToAIMessage_ASCIIButInvalidBase64(t *testing.T) {
	t.Parallel()

	msg := &Message{
		Role: Tool,
		Parts: []ContentPart{
			ToolResult{
				ToolCallID: "call_789",
				Name:       "screenshot",
				Content:    "Loaded image/png content",
				Data:       "not-valid-base64!!!",
				MIMEType:   "image/png",
			},
		},
	}

	messages := msg.ToAIMessage()
	require.Len(t, messages, 1)
	require.Len(t, messages[0].Content, 1)

	part, ok := messages[0].Content[0].(fantasy.ToolResultPart)
	require.True(t, ok)

	require.Equal(t, "call_789", part.ToolCallID)

	textContent, ok := part.Output.(fantasy.ToolResultOutputContentText)
	require.True(t, ok, "ASCII but invalid base64 should be downgraded to text")
	require.Equal(t, mediaLoadFailedPlaceholder, textContent.Text)
}

func TestToolEventStampsOmittedFromLegacyJSON(t *testing.T) {
	t.Parallel()

	legacy, err := marshalParts([]ContentPart{
		ToolCall{ID: "c1", Name: "bash", Input: "{}", Finished: true},
		ToolResult{ToolCallID: "c1", Name: "bash", Content: "ok"},
	})
	require.NoError(t, err)
	require.NotContains(t, string(legacy), "issued_at",
		"a call without a stamp must not grow a zero field in the stored row")
	require.NotContains(t, string(legacy), "result_at",
		"a result without a stamp must not grow a zero field in the stored row")

	stamped, err := marshalParts([]ContentPart{
		ToolCall{ID: "c1", Name: "bash", Input: "{}", Finished: true, IssuedAt: 1700},
		ToolResult{ToolCallID: "c1", Name: "bash", Content: "ok", ResultAt: 1705},
	})
	require.NoError(t, err)
	require.Contains(t, string(stamped), `"issued_at":1700`)
	require.Contains(t, string(stamped), `"result_at":1705`)
}

func TestLegacyToolRowWithoutStampsReadsZero(t *testing.T) {
	t.Parallel()

	sqlDB, q := newTestMessageDB(t)
	svc := NewService(q)
	ctx := t.Context()

	legacy := `[{"type":"tool_call","data":{"id":"call_old","name":"bash","input":"{}","provider_executed":false,"finished":true}},` +
		`{"type":"tool_result","data":{"tool_call_id":"call_old","name":"bash","content":"ok","data":"","mime_type":"","metadata":"","is_error":false}}]`
	_, err := sqlDB.ExecContext(ctx,
		`INSERT INTO messages (id, session_id, role, parts, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)`,
		"legacy-stamp-msg", "legacy-stamp-session", string(Assistant), legacy, 1700000000, 1700000001)
	require.NoError(t, err)

	got, err := svc.Get(ctx, "legacy-stamp-session", "legacy-stamp-msg")
	require.NoError(t, err)
	calls := got.ToolCalls()
	results := got.ToolResults()
	require.Len(t, calls, 1)
	require.Len(t, results, 1)
	require.Zero(t, calls[0].IssuedAt,
		"an unstamped row must read as unknown, never backfilled from created_at/updated_at")
	require.Zero(t, results[0].ResultAt,
		"an unstamped row must read as unknown, never backfilled from created_at/updated_at")
}

func TestToolEventStampsSurviveCheckpointAndFinish(t *testing.T) {
	t.Parallel()

	_, q := newTestMessageDB(t)
	svc := NewService(q)
	ctx := t.Context()

	created, err := svc.Create(ctx, "stamp-session", CreateMessageParams{
		Role: Assistant,
		Parts: []ContentPart{
			ToolCall{ID: "call_a", Name: "bash", Input: "{}", Finished: true, IssuedAt: 1000},
			ToolCall{ID: "call_b", Name: "bash", Input: "{}", Finished: true, IssuedAt: 1001},
		},
	})
	require.NoError(t, err)

	checkpoint := created.Clone()
	checkpoint.CheckpointGeneration = 1
	checkpoint.AddFinish(FinishReasonUnknown, "", "")
	for i := len(checkpoint.Parts) - 1; i >= 0; i-- {
		if f, ok := checkpoint.Parts[i].(Finish); ok {
			f.Partial = true
			checkpoint.Parts[i] = f
			break
		}
	}
	require.NoError(t, svc.Update(ctx, checkpoint))

	afterCheckpoint, err := svc.Get(ctx, created.SessionID, created.ID)
	require.NoError(t, err)
	require.Equal(t, []ToolCall{
		{ID: "call_a", Name: "bash", Input: "{}", Finished: true, IssuedAt: 1000},
		{ID: "call_b", Name: "bash", Input: "{}", Finished: true, IssuedAt: 1001},
	}, afterCheckpoint.ToolCalls())

	finished := afterCheckpoint.Clone()
	for i := len(finished.Parts) - 1; i >= 0; i-- {
		if _, ok := finished.Parts[i].(Finish); ok {
			finished.Parts[i] = Finish{Reason: FinishReasonToolUse, Time: 1010}
			break
		}
	}
	require.NoError(t, svc.Update(ctx, finished))

	afterFinish, err := svc.Get(ctx, created.SessionID, created.ID)
	require.NoError(t, err)
	require.True(t, afterFinish.IsFinished())
	require.Equal(t, []ToolCall{
		{ID: "call_a", Name: "bash", Input: "{}", Finished: true, IssuedAt: 1000},
		{ID: "call_b", Name: "bash", Input: "{}", Finished: true, IssuedAt: 1001},
	}, afterFinish.ToolCalls())
}

func TestAddToolCallReplacementPreservesIssuedAt(t *testing.T) {
	t.Parallel()

	msg := &Message{Role: Assistant}
	msg.AddToolCall(ToolCall{ID: "call_a", Name: "bash", IssuedAt: 111})
	msg.AddToolCall(ToolCall{ID: "call_a", Name: "bash", Input: `{"command":"true"}`, Finished: true})
	require.EqualValues(t, 111, msg.ToolCalls()[0].IssuedAt,
		"a replacement that carries no stamp must not erase the one already recorded")

	msg.AddToolCall(ToolCall{ID: "call_a", Name: "bash", Input: `{"command":"true"}`, Finished: true, IssuedAt: 222})
	require.EqualValues(t, 222, msg.ToolCalls()[0].IssuedAt,
		"a stamped replacement is a new issuance and wins")
	require.Len(t, msg.ToolCalls(), 1, "a reused call ID replaces, never duplicates")
}

func TestAppendToolCallInputAndFinishToolCallPreserveIssuedAt(t *testing.T) {
	t.Parallel()

	msg := &Message{Role: Assistant}
	msg.AddToolCall(ToolCall{ID: "call_a", Name: "bash", IssuedAt: 111})
	msg.AppendToolCallInput("call_a", `{"command":`)
	msg.AppendToolCallInput("call_a", `"true"}`)
	msg.FinishToolCall("call_a")

	calls := msg.ToolCalls()
	require.Len(t, calls, 1)
	require.Equal(t, `{"command":"true"}`, calls[0].Input)
	require.True(t, calls[0].Finished)
	require.EqualValues(t, 111, calls[0].IssuedAt,
		"argument deltas and the finish marker are not new issuances")
}

func BenchmarkPromptWithTextAttachments(b *testing.B) {
	cases := []struct {
		name        string
		numFiles    int
		contentSize int
	}{
		{"1file_100bytes", 1, 100},
		{"5files_1KB", 5, 1024},
		{"10files_10KB", 10, 10 * 1024},
		{"20files_50KB", 20, 50 * 1024},
	}

	for _, tc := range cases {
		attachments := makeTestAttachments(tc.numFiles, tc.contentSize)
		prompt := "Process these files"

		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				_ = PromptWithTextAttachments(prompt, attachments)
			}
		})
	}
}
