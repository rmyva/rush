package retrycls

import (
	"net/http"
	"strings"
	"testing"

	"charm.land/fantasy"
	"github.com/stretchr/testify/require"

	"github.com/PHPCraftdream/rush/internal/store/message"
)

func providerError(status int, msg string) *fantasy.ProviderError {
	return &fantasy.ProviderError{
		StatusCode: status,
		Title:      fantasy.ErrorTitleForStatusCode(status),
		Message:    msg,
	}
}

// A 429 that is a hard quota wall is not the overload class that gets its own
// wait budget: only the momentary overload is a rate-limit error.
func TestIsRateLimitErrorExcludesQuotaWalls(t *testing.T) {
	t.Parallel()

	require.True(t, IsRateLimitError(providerError(http.StatusTooManyRequests, "The service may be temporarily overloaded")))
	require.True(t, IsRateLimitError(providerError(http.StatusTooManyRequests, "")))
	require.False(t, IsRateLimitError(providerError(http.StatusTooManyRequests, "You exceeded your quota")),
		"a quota wall is not an overload")
	require.False(t, IsRateLimitError(providerError(http.StatusTooManyRequests,
		"Usage limit reached for 5 hour. Your limit will reset at 2025-01-01T00:00:00Z")),
		"a usage limit with a reset time is not an overload")
	require.False(t, IsRateLimitError(providerError(http.StatusInternalServerError, "boom")), "only 429 counts")
	require.False(t, IsRateLimitError(http.ErrAbortHandler), "a plain error is not a provider error")
}

// ContinuationPrompt has two shapes (with and without the partial text); each
// starts with its own English prefix. IsContinuationPrompt keys on the
// durable TextContent.ContinuationPrompt part marker — stamped by
// sessionprompt.PromptComponent from the transient SessionAgentCall origin
// marker — not the wording and not the row Origin (which keeps its true
// entry-channel value), so it recognizes a harness continuation row but not
// a genuine user turn — not even one that merely starts with the historical
// English opening, and not even one carrying the bare origin marker (#219).
func TestContinuationPromptShapesAndRecognizer(t *testing.T) {
	t.Parallel()

	noText := ContinuationPrompt("do the thing", message.Message{Role: message.Assistant, Parts: []message.ContentPart{
		message.ReasoningContent{Thinking: "thinking..."},
	}})
	require.True(t, strings.HasPrefix(noText, ContinuationPromptPrefixNoText))
	require.False(t, strings.HasPrefix(noText, ContinuationPromptPrefixPartialText),
		"with no visible text there is nothing to quote back")
	require.NotContains(t, noText, "thinking...")

	withText := ContinuationPrompt("do the thing", message.Message{Role: message.Assistant, Parts: []message.ContentPart{
		message.TextContent{Text: "the start of my answer"},
	}})
	require.True(t, strings.HasPrefix(withText, ContinuationPromptPrefixPartialText))
	require.Contains(t, withText, "the start of my answer")

	// The harness persists the follow-up row with the ContinuationPrompt
	// part marker; that marker alone makes the recognizer true, and the
	// row's Origin is its restored entry channel (web), not any marker.
	require.True(t, IsContinuationPrompt(message.Message{
		Role:   message.User,
		Origin: message.OriginWeb,
		Parts:  []message.ContentPart{message.TextContent{Text: withText, ContinuationPrompt: true}},
	}))
	require.True(t, IsContinuationPrompt(message.Message{
		Role:   message.User,
		Origin: message.OriginUnspecified,
		Parts:  []message.ContentPart{message.TextContent{Text: noText, ContinuationPrompt: true}},
	}))

	// A user message that merely STARTS with the historical English opening
	// is ordinary content, not a harness continuation (#219): recognition
	// keys on the part marker only, never on prompt text or origin.
	require.False(t, IsContinuationPrompt(message.Message{
		Role:   message.User,
		Origin: message.OriginCLI,
		Parts:  []message.ContentPart{message.TextContent{Text: ContinuationPromptPrefixPartialText + "fix the login bug please"}},
	}))
	require.False(t, IsContinuationPrompt(message.Message{
		Role:   message.User,
		Origin: message.OriginUnspecified,
		Parts:  []message.ContentPart{message.TextContent{Text: ContinuationPromptPrefixNoText + " by my ISP, please retry the deploy manually"}},
	}))
	require.False(t, IsContinuationPrompt(message.Message{
		Role:   message.User,
		Origin: message.OriginUnspecified,
		Parts:  []message.ContentPart{message.TextContent{Text: "a genuine user turn"}},
	}))
	// Origin is NOT a recognition signal anymore: even the transient bare
	// marker on an in-memory message does not make the recognizer true.
	require.False(t, IsContinuationPrompt(message.Message{
		Role:   message.User,
		Origin: message.OriginContinuation,
		Parts:  []message.ContentPart{message.TextContent{Text: withText}},
	}), "origin alone (even the transient marker) must not classify a row")

	// Transient-marker derivation round trip (SessionAgentCall only; the
	// row stores OriginContinuationBase, i.e. the original channel).
	require.Equal(t, message.Origin("continuation:web"), message.ContinuationOriginFrom(message.OriginWeb))
	require.Equal(t, message.Origin("continuation:cli"), message.ContinuationOriginFrom(message.OriginCLI))
	require.Equal(t, message.OriginContinuation, message.ContinuationOriginFrom(message.OriginUnspecified))
	require.Equal(t, message.OriginContinuation, message.ContinuationOriginFrom(message.OriginAPIService))
	// #219 multi-retry: the coordinator re-stamps an already-stamped call on
	// a SECOND interrupted continuation; the variant must survive verbatim
	// (bare stays bare), or the next persisted row would lose web
	// provenance and degrade a later Drain decision to OriginUnspecified.
	require.Equal(t, message.Origin("continuation:web"),
		message.ContinuationOriginFrom(message.ContinuationOriginFrom(message.OriginWeb)),
		"re-stamping an already-continuation variant must preserve the channel")
	require.Equal(t, message.OriginContinuation,
		message.ContinuationOriginFrom(message.OriginContinuation),
		"re-stamping the bare marker must stay bare")
	require.Equal(t, message.OriginWeb, message.OriginContinuationBase(message.ContinuationOriginFrom(message.OriginWeb)))
	require.Equal(t, message.OriginCLI, message.OriginContinuationBase(message.ContinuationOriginFrom(message.OriginCLI)))
	require.Equal(t, message.OriginUnspecified, message.OriginContinuationBase(message.OriginContinuation),
		"the bare marker carries no channel provenance")
	require.Equal(t, message.OriginWeb, message.OriginContinuationBase(message.OriginWeb),
		"non-continuation origins pass through unchanged")
}

// A failing later step's own row is immediately preceded by the earlier
// step's persisted tool-result row; a first-step row is not.
func TestPrecededByToolResult(t *testing.T) {
	t.Parallel()

	msgs := []message.Message{
		{ID: "u", Role: message.User, Parts: []message.ContentPart{message.TextContent{Text: "do it"}}},
		{ID: "a1", Role: message.Assistant, Parts: []message.ContentPart{message.ToolCall{ID: "t1", Name: "bash"}}},
		{ID: "tr", Role: message.Tool, Parts: []message.ContentPart{message.ToolResult{ToolCallID: "t1", Content: "ok"}}},
		{ID: "a2", Role: message.Assistant, Parts: []message.ContentPart{message.Finish{Reason: message.FinishReasonError}}},
	}
	require.True(t, PrecededByToolResult(msgs, "a2"))
	require.False(t, PrecededByToolResult(msgs, "a1"))
	require.False(t, PrecededByToolResult(msgs, "tr"))
	require.False(t, PrecededByToolResult(msgs, "missing"))
	require.False(t, PrecededByToolResult(msgs, ""))
}
