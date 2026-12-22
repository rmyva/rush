package agent

// Turn-retry policy tests: shouldRetryStalledMessage, provider-error
// classification (classifyProviderError/isQuotaLimit), turnMadeProgress,
// and shouldRetryTurn.

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"charm.land/catwalk/pkg/catwalk"
	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/drainctl"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/sessionprompt"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/sync/csync"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/retrycls"
	usagepolicy "github.com/PHPCraftdream/rush/internal/agent/runtime/policy/usage"
)

// Pins the contract of shouldRetryStalledMessage: a watchdog-stalled turn
// is only worth re-running when the assistant message is genuinely empty.
// ANY content reaching the assistant — text, reasoning, even a half-emitted
// tool call — proves the server received and processed the prompt; the
// retry is for cases where nothing came back at all. Prevents the
// duplicate-user-message bug observed in or-coin sessions where z.ai went
// silent at the tail of the stream after a complete reply and the retry
// loop re-sent the same prompt 2× more, copying the user message in the
// DB three times.
func TestShouldRetryStalledMessage(t *testing.T) {
	t.Parallel()

	stalledFinish := message.Finish{
		Reason:  message.FinishReasonError,
		Message: streamStalledFinishTitle,
	}

	t.Run("no finish part returns false", func(t *testing.T) {
		t.Parallel()
		m := message.Message{Role: message.Assistant}
		assert.False(t, shouldRetryStalledMessage(m))
	})

	t.Run("non-stalled finish returns false", func(t *testing.T) {
		t.Parallel()
		m := message.Message{Role: message.Assistant, Parts: []message.ContentPart{
			message.Finish{Reason: message.FinishReasonEndTurn},
		}}
		assert.False(t, shouldRetryStalledMessage(m))
	})

	t.Run("stalled with no content returns true", func(t *testing.T) {
		t.Parallel()
		m := message.Message{Role: message.Assistant, Parts: []message.ContentPart{stalledFinish}}
		assert.True(t, shouldRetryStalledMessage(m), "empty stalled turn must be retried")
	})

	t.Run("stalled with whitespace-only text returns true", func(t *testing.T) {
		t.Parallel()
		m := message.Message{Role: message.Assistant, Parts: []message.ContentPart{
			message.TextContent{Text: "   \n\t "},
			stalledFinish,
		}}
		assert.True(t, shouldRetryStalledMessage(m), "whitespace-only output is no output")
	})

	t.Run("stalled with any real text returns false", func(t *testing.T) {
		t.Parallel()
		m := message.Message{Role: message.Assistant, Parts: []message.ContentPart{
			message.TextContent{Text: "ok"},
			stalledFinish,
		}}
		assert.False(t, shouldRetryStalledMessage(m), "any answer means the server saw the prompt")
	})

	t.Run("stalled with reasoning only returns false", func(t *testing.T) {
		t.Parallel()
		m := message.Message{Role: message.Assistant, Parts: []message.ContentPart{
			message.ReasoningContent{Thinking: "considering options..."},
			stalledFinish,
		}}
		assert.False(t, shouldRetryStalledMessage(m), "reasoning proves the model started working")
	})

	t.Run("stalled with finished tool call returns false", func(t *testing.T) {
		t.Parallel()
		m := message.Message{Role: message.Assistant, Parts: []message.ContentPart{
			message.ToolCall{ID: "1", Name: "bash", Finished: true},
			stalledFinish,
		}}
		assert.False(t, shouldRetryStalledMessage(m), "a completed tool call counts as real work")
	})

	t.Run("stalled with unfinished tool call returns false", func(t *testing.T) {
		t.Parallel()
		m := message.Message{Role: message.Assistant, Parts: []message.ContentPart{
			message.ToolCall{ID: "1", Name: "bash", Finished: false},
			stalledFinish,
		}}
		assert.False(t, shouldRetryStalledMessage(m), "even a partial tool call proves the prompt was received")
	})
}

// providerErr is a tiny constructor to keep the classify table terse.
func providerErr(status int, msg string) *fantasy.ProviderError {
	return &fantasy.ProviderError{
		StatusCode: status,
		Title:      fantasy.ErrorTitleForStatusCode(status),
		Message:    msg,
	}
}

func TestClassifyProviderError(t *testing.T) {
	t.Parallel()

	quotaMsg := "Usage limit reached for 5 hour. Your limit will reset at 2025-01-01T00:00:00Z"
	overloadMsg := "The service may be temporarily overloaded"

	// status 0 wrapping io.ErrUnexpectedEOF → IsRetryable()==true.
	zeroRetryable := &fantasy.ProviderError{
		StatusCode: 0,
		Message:    io.ErrUnexpectedEOF.Error(),
		Cause:      io.ErrUnexpectedEOF,
	}
	// status 0 with a non-retryable cause → terminal.
	zeroTerminal := &fantasy.ProviderError{StatusCode: 0, Message: "weird"}

	// context-too-large: IsContextTooLarge() reads ContextMaxTokens / ContextTooLargeErr.
	contextTooLarge := &fantasy.ProviderError{StatusCode: 400, ContextMaxTokens: 200000}

	tests := []struct {
		name string
		err  error
		want retryClass
	}{
		{"context.Canceled", context.Canceled, classTerminal},
		{"context.DeadlineExceeded", context.DeadlineExceeded, classTerminal},

		{"401", providerErr(http.StatusUnauthorized, "nope"), classTerminal},
		{"402", providerErr(http.StatusPaymentRequired, "pay"), classTerminal},
		{"403", providerErr(http.StatusForbidden, "forbidden"), classTransient},

		{"429 quota wall", providerErr(http.StatusTooManyRequests, quotaMsg), classTerminal},
		// Non-quota 429 now takes the dedicated rate-limit wait budget, not
		// the transient backoff leg.
		{"429 overload", providerErr(http.StatusTooManyRequests, overloadMsg), classRateLimit},

		{"408", providerErr(http.StatusRequestTimeout, "timeout"), classTransient},
		{"409", providerErr(http.StatusConflict, "conflict"), classTransient},

		{"500", providerErr(http.StatusInternalServerError, "boom"), classTransient},
		{"503", providerErr(http.StatusServiceUnavailable, "down"), classTransient},
		// Revert-check: dropping the hard-wall check on 5xx makes the MiniMax billing wall transient again.
		{"500 minimax balance wall", &fantasy.ProviderError{URL: "https://api.minimax.io/anthropic/v1/messages", StatusCode: 500, Message: "api_error: insufficient balance (1008)"}, classTerminal},
		{"500 minimax other", &fantasy.ProviderError{URL: "https://api.minimax.io/anthropic/v1/messages", StatusCode: 500, Message: "boom"}, classTransient},
		{"500 look-alike host with the same text", &fantasy.ProviderError{URL: "https://api.minimax.io.evil.invalid/v1/messages", StatusCode: 500, Message: "api_error: insufficient balance (1008)"}, classTransient},

		{"400", providerErr(http.StatusBadRequest, "bad"), classTerminal},
		{"404", providerErr(http.StatusNotFound, "missing"), classTerminal},

		{"status 0 EOF retryable", zeroRetryable, classTransient},
		{"status 0 non-retryable", zeroTerminal, classTerminal},

		{"context-too-large", contextTooLarge, classTerminal},

		{"plain net.OpError (no ProviderError)", &net.OpError{Op: "read", Err: errors.New("connection reset")}, classTransient},
		{"plain generic error", errors.New("something else"), classTerminal},

		// RetryError wrapping must be transparent to errors.As.
		{
			"RetryError wrapping 429 overload",
			&fantasy.RetryError{Errors: []error{providerErr(http.StatusTooManyRequests, overloadMsg)}},
			classRateLimit,
		},
		{
			"RetryError wrapping 429 quota",
			&fantasy.RetryError{Errors: []error{providerErr(http.StatusTooManyRequests, quotaMsg)}},
			classTerminal,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := classifyProviderError(tc.err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestIsQuotaLimit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  *fantasy.ProviderError
		want bool
	}{
		{"5h usage limit", providerErr(http.StatusTooManyRequests, "Usage limit reached for 5 hour. Your limit will reset at 2025-01-01T00:00:00Z"), true},
		{"reset at", providerErr(http.StatusTooManyRequests, "Rate limit reset at epoch 1234"), true},
		{"quota", providerErr(http.StatusTooManyRequests, "You exceeded your quota"), true},
		{"overload", providerErr(http.StatusTooManyRequests, "The service may be temporarily overloaded"), false},
		{"empty message", providerErr(http.StatusTooManyRequests, ""), false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, usagepolicy.IsQuotaLimit(tc.err))
		})
	}
}

func TestTurnMadeProgress(t *testing.T) {
	t.Parallel()

	t.Run("empty message is no progress", func(t *testing.T) {
		t.Parallel()
		assert.False(t, retrycls.TurnMadeProgress(message.Message{Role: message.Assistant}))
	})
	t.Run("whitespace only is no progress", func(t *testing.T) {
		t.Parallel()
		m := message.Message{Role: message.Assistant, Parts: []message.ContentPart{
			message.TextContent{Text: "  \n\t "},
		}}
		assert.False(t, retrycls.TurnMadeProgress(m))
	})
	t.Run("text is progress", func(t *testing.T) {
		t.Parallel()
		m := message.Message{Role: message.Assistant, Parts: []message.ContentPart{
			message.TextContent{Text: "hello"},
		}}
		assert.True(t, retrycls.TurnMadeProgress(m))
	})
	t.Run("reasoning is progress", func(t *testing.T) {
		t.Parallel()
		m := message.Message{Role: message.Assistant, Parts: []message.ContentPart{
			message.ReasoningContent{Thinking: "thinking..."},
		}}
		assert.True(t, retrycls.TurnMadeProgress(m))
	})
	t.Run("tool call is progress", func(t *testing.T) {
		t.Parallel()
		m := message.Message{Role: message.Assistant, Parts: []message.ContentPart{
			message.ToolCall{ID: "1", Name: "bash"},
		}}
		assert.True(t, retrycls.TurnMadeProgress(m))
	})
}

// appendAssistant finishes a fresh assistant message in the session with
// the given parts, returning the coordinator bound to the test's message
// service so shouldRetryTurn can read it back, plus the created row's ID —
// the attempt's own evidence the classifiers may act on.
func appendAssistant(t *testing.T, env fakeEnv, parts []message.ContentPart) (*coordinator, string, string) {
	t.Helper()
	cfg, err := config.Init(env.workingDir, "", false)
	require.NoError(t, err)
	coord := &coordinator{cfg: cfg, sessions: env.sessions, messages: env.messages}

	sess, err := env.sessions.Create(t.Context(), "retry-test")
	require.NoError(t, err)

	msg, err := env.messages.Create(t.Context(), sess.ID, message.CreateMessageParams{
		Role:  message.Assistant,
		Parts: parts,
	})
	require.NoError(t, err)
	return coord, sess.ID, msg.ID
}

func TestShouldRetryTurn(t *testing.T) {
	emptyStreamFinish := message.Finish{Reason: message.FinishReasonError, Message: "Empty response"}
	stallFinish := message.Finish{Reason: message.FinishReasonError, Message: streamStalledFinishTitle}
	cleanFinish := message.Finish{Reason: message.FinishReasonEndTurn}

	overloadErr := providerErr(http.StatusTooManyRequests, "The service may be temporarily overloaded")
	quotaErr := providerErr(http.StatusTooManyRequests, "Your quota has been exhausted")

	// One env for the whole test: each subtest creates its own session
	// via appendAssistant (unique IDs), so nothing observes another
	// subtest's rows, and skipping redundant SQLite open+migrate cycles
	// saves seconds per run. Assertions are untouched.
	env := testEnv(t)

	t.Run("stall title with nil error retries", func(t *testing.T) {
		coord, sid, ownMsgID := appendAssistant(t, env, []message.ContentPart{stallFinish})
		assert.True(t, coord.shouldRetryTurn(t.Context(), sid, context.Canceled, ownMsgID /* the attempt's own assistant row */))
	})

	t.Run("stall title does not retry when the call carries a positive IdleTimeout", func(t *testing.T) {
		// `rush run --idle-timeout` (CallOptions.IdleTimeout > 0) must end
		// the run outright instead of silently absorbing
		// streamStallRetriesDefault extra attempts — see IdleTimeout's doc.
		coord, sid, ownMsgID := appendAssistant(t, env, []message.ContentPart{stallFinish})
		ctx := WithCallOptions(t.Context(), &CallOptions{IdleTimeout: 15 * time.Minute})
		assert.False(t, coord.shouldRetryTurn(ctx, sid, context.Canceled, ownMsgID /* the attempt's own assistant row */))
	})

	t.Run("empty-stream finish with nil error retries", func(t *testing.T) {
		coord, sid, ownMsgID := appendAssistant(t, env, []message.ContentPart{emptyStreamFinish})
		assert.True(t, coord.shouldRetryTurn(t.Context(), sid, nil, ownMsgID /* the attempt's own assistant row */))
	})

	t.Run("429 overload error retries", func(t *testing.T) {
		coord, sid, ownMsgID := appendAssistant(t, env, []message.ContentPart{emptyStreamFinish})
		assert.True(t, coord.shouldRetryTurn(t.Context(), sid, overloadErr, ownMsgID /* the attempt's own assistant row */))
	})

	t.Run("429 quota error does not retry", func(t *testing.T) {
		coord, sid, ownMsgID := appendAssistant(t, env, []message.ContentPart{emptyStreamFinish})
		assert.False(t, coord.shouldRetryTurn(t.Context(), sid, quotaErr, ownMsgID /* the attempt's own assistant row */))
	})

	t.Run("incomplete-stream finish with reasoning and tool call retries", func(t *testing.T) {
		// A stream that closed without a finish reason AFTER content arrived
		// is an INCOMPLETE step (its tool calls never ran): it must be
		// retried as a blind resend despite having made progress.
		coord, sid, ownMsgID := appendAssistant(t, env, []message.ContentPart{
			message.ReasoningContent{Thinking: "x"},
			message.ToolCall{ID: "1", Name: "bash", Finished: true},
			message.Finish{Reason: message.FinishReasonError, Message: retrycls.IncompleteStreamFinishTitle},
		})
		assert.True(t, coord.shouldRetryTurn(t.Context(), sid, nil, ownMsgID /* the attempt's own assistant row */))
	})

	t.Run("turn with content does not retry even on transient error", func(t *testing.T) {
		coord, sid, ownMsgID := appendAssistant(t, env, []message.ContentPart{
			message.TextContent{Text: "partial answer"},
			emptyStreamFinish,
		})
		assert.False(t, coord.shouldRetryTurn(t.Context(), sid, overloadErr, ownMsgID /* the attempt's own assistant row */))
	})

	t.Run("clean end_turn finish does not retry", func(t *testing.T) {
		coord, sid, ownMsgID := appendAssistant(t, env, []message.ContentPart{cleanFinish})
		assert.False(t, coord.shouldRetryTurn(t.Context(), sid, nil, ownMsgID /* the attempt's own assistant row */))
	})

	t.Run("no assistant message does not retry", func(t *testing.T) {
		env := testEnv(t)
		cfg, err := config.Init(env.workingDir, "", false)
		require.NoError(t, err)
		coord := &coordinator{cfg: cfg, sessions: env.sessions, messages: env.messages}
		sess, err := env.sessions.Create(t.Context(), "empty")
		require.NoError(t, err)
		assert.False(t, coord.shouldRetryTurn(t.Context(), sess.ID, overloadErr, "" /* the attempt wrote no assistant row */))
	})
}

func TestShouldContinueTurn(t *testing.T) {
	stallFinish := message.Finish{Reason: message.FinishReasonError, Message: streamStalledFinishTitle}
	overloadFinish := message.Finish{Reason: message.FinishReasonError, Message: "Empty response"}
	cleanFinish := message.Finish{Reason: message.FinishReasonEndTurn}

	overloadErr := providerErr(http.StatusTooManyRequests, "The service may be temporarily overloaded")
	quotaErr := providerErr(http.StatusTooManyRequests, "Your quota has been exhausted")

	t.Run("stall with partial text continues", func(t *testing.T) {
		env := testEnv(t)
		coord, sid, ownMsgID := appendAssistant(t, env, []message.ContentPart{
			message.TextContent{Text: "partial answer"},
			stallFinish,
		})
		msg, ok := coord.shouldContinueTurn(t.Context(), sid, context.Canceled, ownMsgID /* the attempt's own assistant row */)
		assert.True(t, ok)
		assert.Equal(t, "partial answer", msg.FullText())
	})

	t.Run("stall with partial text does not continue when the call carries a positive IdleTimeout", func(t *testing.T) {
		env := testEnv(t)
		coord, sid, ownMsgID := appendAssistant(t, env, []message.ContentPart{
			message.TextContent{Text: "partial answer"},
			stallFinish,
		})
		ctx := WithCallOptions(t.Context(), &CallOptions{IdleTimeout: 15 * time.Minute})
		_, ok := coord.shouldContinueTurn(ctx, sid, context.Canceled, ownMsgID /* the attempt's own assistant row */)
		assert.False(t, ok, "an --idle-timeout-armed call must end the run, not resume via a continuation prompt")
	})

	t.Run("transient error with partial text continues", func(t *testing.T) {
		env := testEnv(t)
		coord, sid, ownMsgID := appendAssistant(t, env, []message.ContentPart{
			message.TextContent{Text: "partial answer"},
			overloadFinish,
		})
		_, ok := coord.shouldContinueTurn(t.Context(), sid, overloadErr, ownMsgID /* the attempt's own assistant row */)
		assert.True(t, ok)
	})

	t.Run("transient error with partial reasoning only continues", func(t *testing.T) {
		env := testEnv(t)
		coord, sid, ownMsgID := appendAssistant(t, env, []message.ContentPart{
			message.ReasoningContent{Thinking: "considering options..."},
			overloadFinish,
		})
		_, ok := coord.shouldContinueTurn(t.Context(), sid, overloadErr, ownMsgID /* the attempt's own assistant row */)
		assert.True(t, ok)
	})

	t.Run("incomplete-stream finish never continues", func(t *testing.T) {
		// shouldRetryTurn's blind resend owns the incomplete-stream case:
		// its tool calls never ran, so a continuation prompt would be wrong.
		env := testEnv(t)
		coord, sid, ownMsgID := appendAssistant(t, env, []message.ContentPart{
			message.TextContent{Text: "partial answer"},
			message.Finish{Reason: message.FinishReasonError, Message: retrycls.IncompleteStreamFinishTitle},
		})
		_, ok := coord.shouldContinueTurn(t.Context(), sid, context.Canceled, ownMsgID /* the attempt's own assistant row */)
		assert.False(t, ok)
	})

	t.Run("terminal (quota) error with partial text does not continue", func(t *testing.T) {
		env := testEnv(t)
		coord, sid, ownMsgID := appendAssistant(t, env, []message.ContentPart{
			message.TextContent{Text: "partial answer"},
			overloadFinish,
		})
		_, ok := coord.shouldContinueTurn(t.Context(), sid, quotaErr, ownMsgID /* the attempt's own assistant row */)
		assert.False(t, ok)
	})

	t.Run("no progress does not continue (blind-retry path owns it)", func(t *testing.T) {
		env := testEnv(t)
		coord, sid, ownMsgID := appendAssistant(t, env, []message.ContentPart{overloadFinish})
		_, ok := coord.shouldContinueTurn(t.Context(), sid, overloadErr, ownMsgID /* the attempt's own assistant row */)
		assert.False(t, ok)
	})

	t.Run("nil error with progress does not continue", func(t *testing.T) {
		env := testEnv(t)
		coord, sid, ownMsgID := appendAssistant(t, env, []message.ContentPart{
			message.TextContent{Text: "partial answer"},
			overloadFinish,
		})
		_, ok := coord.shouldContinueTurn(t.Context(), sid, nil, ownMsgID /* the attempt's own assistant row */)
		assert.False(t, ok)
	})

	t.Run("clean finish does not continue", func(t *testing.T) {
		env := testEnv(t)
		coord, sid, ownMsgID := appendAssistant(t, env, []message.ContentPart{
			message.TextContent{Text: "done"},
			cleanFinish,
		})
		_, ok := coord.shouldContinueTurn(t.Context(), sid, overloadErr, ownMsgID /* the attempt's own assistant row */)
		assert.False(t, ok)
	})

	t.Run("no assistant message does not continue", func(t *testing.T) {
		env := testEnv(t)
		cfg, err := config.Init(env.workingDir, "", false)
		require.NoError(t, err)
		coord := &coordinator{cfg: cfg, sessions: env.sessions, messages: env.messages}
		sess, err := env.sessions.Create(t.Context(), "empty")
		require.NoError(t, err)
		_, ok := coord.shouldContinueTurn(t.Context(), sess.ID, overloadErr, "" /* the attempt wrote no assistant row */)
		assert.False(t, ok)
	})
}

func TestContinuationPrompt(t *testing.T) {
	t.Run("quotes partial text and asks to continue", func(t *testing.T) {
		partial := message.Message{Role: message.Assistant, Parts: []message.ContentPart{
			message.TextContent{Text: "here is the start of my answer"},
		}}
		got := retrycls.ContinuationPrompt("do the thing", partial)
		assert.Contains(t, got, "do the thing")
		assert.Contains(t, got, "here is the start of my answer")
		assert.Contains(t, got, "Continue")
	})

	t.Run("no partial text falls back to naming the interruption", func(t *testing.T) {
		partial := message.Message{Role: message.Assistant, Parts: []message.ContentPart{
			message.ReasoningContent{Thinking: "thinking..."},
		}}
		got := retrycls.ContinuationPrompt("do the thing", partial)
		assert.Contains(t, got, "do the thing")
		assert.NotContains(t, got, "thinking...")
	})
}

// TestRunInternal_ContinuationRetry_PreservesPartialContent reproduces the
// real-world incident this fix targets: a watchdog stall (or rate limit)
// fires AFTER the model has already streamed partial content. Before this
// fix, shouldRetryTurn's turnMadeProgress guard made the turn fail
// terminally the instant any content existed -- exactly the case that
// matters in practice, since a 3-minute stream-stall watchdog almost always
// fires mid-answer, not before the first token. This test asserts the turn
// now continues instead of dying, and that the partial assistant message is
// left untouched in history (not overwritten, not duplicated).
func TestRunInternal_ContinuationRetry_PreservesPartialContent(t *testing.T) {
	const providerID = "test-continuation-retry"
	const prompt = "write a long report"

	orig := modelkit.StreamStallRetryBaseBackoff
	modelkit.StreamStallRetryBaseBackoff = time.Millisecond
	t.Cleanup(func() { modelkit.StreamStallRetryBaseBackoff = orig })

	env := testEnv(t)
	cfg, err := config.Init(env.workingDir, "", false)
	require.NoError(t, err)
	providerCfg := config.ProviderConfig{
		ID:   providerID,
		Type: "openai",
		Models: []catwalk.Model{
			{ID: "test-model", Name: "Test Model", DefaultMaxTokens: 4096},
		},
	}
	cfg.Config().Providers.Set(providerID, providerCfg)
	sel := config.SelectedModel{Provider: providerID, Model: "test-model"}
	cfg.Config().Models[config.SelectedModelTypeSmart] = sel
	cfg.Config().Models[config.SelectedModelTypeFast] = sel

	coord := &coordinator{
		cfg:        cfg,
		sessions:   env.sessions,
		messages:   env.messages,
		modelCache: csync.NewMap[string, cachedModelPair](),
	}

	sess, err := env.sessions.Create(t.Context(), "continuation-retry-test")
	require.NoError(t, err)

	callCount := 0
	var secondCallPrompt string
	agent := newMockAgent(providerID, 4096, func(ctx context.Context, call SessionAgentCall) (*fantasy.AgentResult, error) {
		callCount++
		if callCount == 1 {
			require.Empty(t, call.ExistingMessageID, "first attempt must create its own user message")
			userMsg, err := env.messages.Create(t.Context(), sess.ID, message.CreateMessageParams{
				Role:  message.User,
				Parts: []message.ContentPart{message.TextContent{Text: prompt}},
			})
			require.NoError(t, err)
			require.NotNil(t, call.OnUserMessageCreated)
			call.OnUserMessageCreated(userMsg.ID)

			// The model wrote a partial answer before a transient watchdog
			// stall cut the stream -- this is the case the fix targets.
			partialRow, err := env.messages.Create(t.Context(), sess.ID, message.CreateMessageParams{
				Role: message.Assistant,
				Parts: []message.ContentPart{
					message.TextContent{Text: "Section 1: Introduction. Here is the beginning of the report..."},
					message.Finish{Reason: message.FinishReasonError, Message: streamStalledFinishTitle},
				},
			})
			require.NoError(t, err)
			// Report the row exactly like the real PrepareStep does, so the
			// retry classifiers can identify it as this attempt's own
			// evidence.
			require.NotNil(t, call.OnAssistantMessageCreated)
			call.OnAssistantMessageCreated(partialRow.ID)
			return nil, context.Canceled // watchdog stalls surface as context.Canceled
		}
		// #219 multi-retry: a SECOND interrupted continuation. The producer
		// re-stamps an already-stamped call; the transient variant (and the
		// restored web provenance) must survive verbatim.
		if callCount == 2 {
			assert.Equal(t, message.ContinuationOriginFrom(message.OriginWeb), call.Origin,
				"the second continuation must keep the transient continuation:web marker (no degradation to the bare marker)")
			assert.Contains(t, call.Prompt, "Section 1: Introduction", "second continuation quotes the first attempt's partial text")
			assert.Empty(t, call.ExistingMessageID, "the second continuation must also be a fresh follow-up turn")
			// Persist THIS (first) continuation follow-up through the same
			// real message-shaping component production uses, BEFORE
			// simulating the second provider failure — exactly like the
			// successful path below, so the user-row assertions cover BOTH
			// follow-ups.
			firstFollowUp, err := (sessionprompt.PromptComponent{Messages: env.messages}).CreateUserMessage(ctx, call)
			require.NoError(t, err)
			require.Equal(t, message.OriginWeb, firstFollowUp.Origin,
				"the first follow-up row must persist with the restored web origin")
			secondAttemptRow, err := env.messages.Create(t.Context(), sess.ID, message.CreateMessageParams{
				Role: message.Assistant,
				Parts: []message.ContentPart{
					message.TextContent{Text: "Section 1 continued: Methods..."},
					message.Finish{Reason: message.FinishReasonError, Message: streamStalledFinishTitle},
				},
			})
			require.NoError(t, err)
			require.NotNil(t, call.OnAssistantMessageCreated)
			call.OnAssistantMessageCreated(secondAttemptRow.ID)
			return nil, context.Canceled // interrupted AGAIN
		}
		// Continuation attempt: must NOT reuse the original user message
		// (this is a fresh follow-up turn, not an edit), and its prompt must
		// reference the partial content instead of blindly repeating the
		// original prompt.
		secondCallPrompt = call.Prompt
		assert.Empty(t, call.ExistingMessageID, "continuation must create a fresh user message, not overwrite the original")
		// The retry producer must stamp the follow-up call with the TRANSIENT
		// continuation origin marker (#219) that CreateUserMessage converts
		// into the durable TextContent.ContinuationPrompt part and the
		// restored row origin; persist the row through the real
		// message-shaping component so the assertions below cover the actual
		// production stamping path, not a hand-built row.
		assert.Equal(t, message.ContinuationOriginFrom(message.OriginWeb), call.Origin,
			"the retry producer must stamp the follow-up call with the transient continuation marker derived from the web entry channel")
		_, err := (sessionprompt.PromptComponent{Messages: env.messages}).CreateUserMessage(ctx, call)
		require.NoError(t, err)
		finalRow, err := env.messages.Create(t.Context(), sess.ID, message.CreateMessageParams{
			Role: message.Assistant,
			Parts: []message.ContentPart{
				message.TextContent{Text: "Section 2: Conclusion."},
				message.Finish{Reason: message.FinishReasonEndTurn},
			},
		})
		require.NoError(t, err)
		require.NotNil(t, call.OnAssistantMessageCreated)
		call.OnAssistantMessageCreated(finalRow.ID)
		return agentResultWithText("Section 2: Conclusion."), nil
	})
	coord.currentAgent = agent

	pinned, err := coord.resolveSessionModels(t.Context(), sess.ID)
	require.NoError(t, err)

	// #219: run the turn with a WEB entry-channel origin, so the follow-up
	// row's provenance (restored by OriginContinuationBase at creation) is
	// provably byte-identical to a non-retry web turn, and the Drain
	// origin reader below sees exactly what production would.
	turnCtx := sessionprompt.WithCallOrigin(t.Context(), message.OriginWeb)
	res, err := coord.runInternal(turnCtx, sess.ID, prompt, pinned)
	require.NoError(t, err)
	require.NotNil(t, res)
	assert.Equal(t, 3, callCount, "two interrupted attempts plus the successful continuation expected")

	assert.Contains(t, secondCallPrompt, prompt, "continuation prompt must reference the original request")
	assert.Contains(t, secondCallPrompt, "Section 1 continued: Methods", "the final continuation quotes the latest interrupted attempt (ContinuationPrompt quotes only the partial it resumes)")

	msgs, err := env.messages.List(t.Context(), sess.ID)
	require.NoError(t, err)
	var assistantTexts []string
	for _, m := range msgs {
		if m.Role == message.Assistant {
			assistantTexts = append(assistantTexts, m.FullText())
		}
	}
	require.Len(t, assistantTexts, 3, "both partial attempts must be preserved, not overwritten")
	assert.Contains(t, assistantTexts[0], "Section 1: Introduction", "the original partial answer must survive untouched")
	assert.Contains(t, assistantTexts[1], "Section 1 continued", "the second interrupted attempt must survive untouched")
	assert.Contains(t, assistantTexts[2], "Section 2: Conclusion")

	// #219: the persisted follow-up user row must carry the durable
	// TextContent.ContinuationPrompt part marker (what IsContinuationPrompt
	// keys on), keep its restored WEB origin byte-identical (no marker in
	// the persisted origin), and feed drainctl.LastUserMessageOrigin — the
	// seam that drives Drain's web model preference — with exactly OriginWeb,
	// while the original user row (ordinary origin, no marker) is not a
	// continuation.
	userRowCount := 0
	for _, m := range msgs {
		if m.Role != message.User {
			continue
		}
		userRowCount++
		if userRowCount > 1 {
			// BOTH follow-up rows (first and second continuation): the durable
			// TextContent.ContinuationPrompt part marker must be present AND
			// the persisted origin must be exactly OriginWeb — the restored
			// entry channel, never a continuation marker, even after the
			// second re-stamped retry.
			assert.Equal(t, message.OriginWeb, m.Origin,
				"the continuation follow-up row must keep the entry-channel origin, NOT a continuation marker")
			marked := false
			for _, part := range m.Parts {
				if tc, ok := part.(message.TextContent); ok && tc.ContinuationPrompt {
					marked = true
				}
			}
			assert.True(t, marked,
				"the continuation follow-up row must carry the durable TextContent.ContinuationPrompt marker")
			assert.True(t, IsContinuationPrompt(m),
				"the recognizer must key on the persisted part marker, not the prompt wording or origin")
		} else {
			assert.False(t, IsContinuationPrompt(m),
				"an ordinary user row must never be classified as a continuation")
		}
	}
	require.Equal(t, 3, userRowCount, "original user row plus two continuation follow-ups")

	// Drain's web model preference reads the latest user-row origin through
	// this exact seam (drainctl.LastUserMessageOrigin -> agent_control.go's
	// origin == message.OriginWeb checks); it must see OriginWeb — identical
	// to a session that never needed a continuation retry.
	drainOrigin, ok := drainctl.LastUserMessageOrigin(turnCtx, env.messages, sess.ID)
	require.True(t, ok, "a user row must exist for the drain origin reader")
	assert.Equal(t, message.OriginWeb, drainOrigin,
		"Drain's web model preference seam must see the unchanged web origin after TWO continuation retries")
}
