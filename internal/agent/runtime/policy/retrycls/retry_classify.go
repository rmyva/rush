// Pure retry-classification helpers moved out of the agent root
// (lane agentretry): rate-limit (429 non-quota) error detection and
// Retry-After parsing, the coordinator wait schedule, continuation-prompt
// production/recognition, and turn-progress detection. The schedule state
// stays unexported; tests shrink it through the guarded
// SetRateLimitScheduleForTest.
package retrycls

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"charm.land/fantasy"
	usagepolicy "github.com/PHPCraftdream/rush/internal/agent/runtime/policy/usage"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// Exponential wait schedule: 10s x 3^n, n = prior rate-limit waits in this
// run. Vars, not consts, so tests can shrink them (see
// streamStallRetryBaseBackoff). Unexported: no public mutable state.
var (
	rateLimitBaseWait = 10 * time.Second
	rateLimitMaxWait  = 5 * time.Minute
)

// rateLimitJitterFraction bounds the random spread added to a wait: ±20% on
// the exponential schedule and +0..20% on an explicit Retry-After (never
// below the provider's value).
const rateLimitJitterFraction = 0.2

// rateLimitJitterSource returns a sample in [0,1] for the wait spread; tests
// replace it through SetRateLimitJitterSourceForTest.
var rateLimitJitterSource = rand.Float64

// SetRateLimitJitterSourceForTest replaces the wait-spread source for tests.
// It panics outside a test binary; the returned func restores the default.
func SetRateLimitJitterSourceForTest(src func() float64) (restore func()) {
	if !testing.Testing() {
		panic("retrycls.SetRateLimitJitterSourceForTest called outside a test binary")
	}
	old := rateLimitJitterSource
	rateLimitJitterSource = src
	return func() { rateLimitJitterSource = old }
}

// RateLimitBaseWait reports the current first-wait schedule value.
func RateLimitBaseWait() time.Duration { return rateLimitBaseWait }

// RateLimitMaxWait reports the current per-wait cap.
func RateLimitMaxWait() time.Duration { return rateLimitMaxWait }

// SetRateLimitScheduleForTest shrinks the wait schedule (10s base, 5m cap in
// production) for tests. It panics outside a test binary
// (testing.Testing()), so production code can never change the schedule.
// The returned func restores both values; call it only after the work driven
// under the shrunken schedule has finished.
func SetRateLimitScheduleForTest(base, maxWait time.Duration) (restore func()) {
	if !testing.Testing() {
		panic("retrycls.SetRateLimitScheduleForTest called outside a test binary")
	}
	oldBase, oldMax := rateLimitBaseWait, rateLimitMaxWait
	rateLimitBaseWait, rateLimitMaxWait = base, maxWait
	return func() { rateLimitBaseWait, rateLimitMaxWait = oldBase, oldMax }
}

type rateLimitWaitObservationKey struct{}

func WithRateLimitWaitObservation(ctx context.Context, observe func()) context.Context {
	return context.WithValue(ctx, rateLimitWaitObservationKey{}, rateLimitWaitObservation(observe))
}

type rateLimitWaitObservation func()

// RateLimitWaitObservationFrom returns the per-wait observation callback
// installed by WithRateLimitWaitObservation, if any.
func RateLimitWaitObservationFrom(ctx context.Context) (func(), bool) {
	observe, ok := ctx.Value(rateLimitWaitObservationKey{}).(rateLimitWaitObservation)
	return observe, ok
}

// IsRateLimitError reports whether err is a 429 that is NOT a quota wall —
// the overload class that deserves its own wait budget. fantasy.RetryError
// unwraps to its last error, so errors.As reaches the ProviderError through
// it.
func IsRateLimitError(err error) bool {
	var pe *fantasy.ProviderError
	return errors.As(err, &pe) &&
		pe.StatusCode == http.StatusTooManyRequests &&
		!usagepolicy.IsQuotaLimit(pe)
}

// retryAfter reads the provider's Retry-After hint off the ProviderError's
// captured headers: "retry-after-ms" (integer milliseconds) first, then
// "retry-after" (float seconds, or an HTTP-date). Any positive result is
// capped at rateLimitMaxWait.
func retryAfter(err error) (time.Duration, bool) {
	var pe *fantasy.ProviderError
	if !errors.As(err, &pe) || pe.ResponseHeaders == nil {
		return 0, false
	}
	// Headers arrive canonical ("Retry-After") from net/http; match any case.
	get := func(name string) string {
		for k, v := range pe.ResponseHeaders {
			if strings.EqualFold(k, name) {
				return strings.TrimSpace(v)
			}
		}
		return ""
	}
	// Two passes so both keys present is deterministic.
	if ms := get("retry-after-ms"); ms != "" {
		if n, e := strconv.ParseInt(ms, 10, 64); e == nil {
			if n > 0 {
				capMS := int64(rateLimitMaxWait / time.Millisecond)
				if n > capMS {
					return rateLimitMaxWait, true
				}
				return capRateLimitWait(time.Duration(n) * time.Millisecond), true
			}
		} else if isPositiveDecimalInteger(ms) {
			return rateLimitMaxWait, true
		}
	}
	if ra := get("retry-after"); ra != "" {
		if f, e := strconv.ParseFloat(ra, 64); e == nil {
			if math.IsNaN(f) || math.IsInf(f, 0) || f <= 0 {
				return 0, false
			}
			maxSeconds := float64(rateLimitMaxWait) / float64(time.Second)
			if f >= maxSeconds || f > float64(math.MaxInt64)/float64(time.Second) {
				return rateLimitMaxWait, true
			}
			return time.Duration(f * float64(time.Second)), true
		}
		if t, e := http.ParseTime(ra); e == nil {
			if d := time.Until(t); d > 0 {
				return capRateLimitWait(d), true
			}
			return 0, false
		}
	}
	return 0, false
}

// RetryAfter is the exported entry point of retryAfter.
func RetryAfter(err error) (time.Duration, bool) { return retryAfter(err) }

func isPositiveDecimalInteger(s string) bool {
	s = strings.TrimPrefix(s, "+")
	if s == "" {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// capRateLimitWait clamps any wait to the per-wait cap.
func capRateLimitWait(d time.Duration) time.Duration {
	if d > rateLimitMaxWait {
		return rateLimitMaxWait
	}
	return d
}

// RateLimitWaitFor picks the wait before the next attempt: an explicit
// Retry-After is honored exactly plus a bounded spread on top, else the
// exponential schedule (10s x 3^priorWaits) gets a bounded ±20% spread. The
// result never exceeds rateLimitMaxWait and, for a fixed sample, stays
// non-decreasing in priorWaits.
func RateLimitWaitFor(err error, priorWaits int) time.Duration {
	if wait, ok := retryAfter(err); ok {
		return spreadRetryAfterWait(wait)
	}
	return spreadScheduleWait(scheduleWaitFor(priorWaits))
}

func scheduleWaitFor(priorWaits int) time.Duration {
	wait := rateLimitBaseWait
	if wait >= rateLimitMaxWait || priorWaits <= 0 {
		return capRateLimitWait(wait)
	}
	for i := 0; i < priorWaits && wait < rateLimitMaxWait; i++ {
		if wait > rateLimitMaxWait/3 {
			return rateLimitMaxWait
		}
		wait *= 3
	}
	return capRateLimitWait(wait)
}

func jitterSample() float64 {
	r := rateLimitJitterSource()
	if math.IsNaN(r) || r < 0 {
		return 0
	}
	if r > 1 {
		return 1
	}
	return r
}

func spreadScheduleWait(base time.Duration) time.Duration {
	sample := jitterSample()
	if sample == 0.5 {
		return capRateLimitWait(base)
	}
	factor := 1 + (2*sample-1)*rateLimitJitterFraction
	wait := time.Duration(float64(base) * factor)
	if wait > rateLimitMaxWait {
		return rateLimitMaxWait
	}
	if wait < 0 {
		return 0
	}
	return wait
}

func spreadRetryAfterWait(base time.Duration) time.Duration {
	wait := base + time.Duration(float64(base)*rateLimitJitterFraction*jitterSample())
	if wait > rateLimitMaxWait {
		return rateLimitMaxWait
	}
	return wait
}

// ContinuationPrompt builds the follow-up prompt sent when a turn already
// produced partial content (text/reasoning/a tool call) before a transient
// provider failure interrupted it. Unlike the blind-retry path, this never
// resends the original prompt verbatim -- that would ask the model to
// redo work it may have already done, or contradict a tool call it already
// made. Instead it names the interruption explicitly and hands back
// whatever text the model had produced, mirroring the shape of the
// shouldSummarize continuation call in agent_turn.go (same idea -- "the
// previous attempt was cut short, continue it" -- for a different cause).
func ContinuationPrompt(originalPrompt string, partial message.Message) string {
	partialText := strings.TrimSpace(partial.FullText())
	if partialText == "" {
		// Progress was reasoning/a tool call only, no visible text yet --
		// nothing to quote back, so just name the interruption.
		return fmt.Sprintf("Your previous response was interrupted by a transient provider error (e.g. a stream stall or rate limit) before any text was produced. Continue working on the original request: `%s`", originalPrompt)
	}
	return fmt.Sprintf(
		"Your previous response to the request `%s` was interrupted by a transient provider error (e.g. a stream stall or rate limit) partway through. Here is what you had written so far:\n\n%s\n\nContinue exactly where you left off. Do not repeat the text above and do not restart the task from scratch.",
		originalPrompt, partialText,
	)
}

// ContinuationPromptPrefixPartialText/NoText are the English openings the
// producer has always used. They are NOT a recognition signal (#219): any
// ordinary user message could start with the same English words, so a
// prefix match cannot distinguish harness output from user content.
const (
	ContinuationPromptPrefixPartialText = "Your previous response to the request `"
	ContinuationPromptPrefixNoText      = "Your previous response was interrupted"
)

// IsContinuationPrompt reports whether msg is a coordinator-generated
// continuation prompt (see ContinuationPrompt) — the fresh user message
// the transient-retry loop sends after an attempt was interrupted
// mid-stream. The run loop's terminal reconciliation walks the committed
// rows backward across these boundaries to reassemble a continuation
// chain's full text; a genuine user turn must end that walk.
//
// Recognition keys on the durable TextContent.ContinuationPrompt part
// marker in msg.Parts — stamped by sessionprompt.PromptComponent when the
// follow-up call's transient origin carries the reserved continuation
// marker (message.OriginIsContinuation) — not on the prompt wording and NOT
// on the row's Origin (#219): the row keeps its true entry-channel origin
// (PromptComponent stores message.OriginContinuationBase of the transient
// marker), so Drain's web model preference and the web composer's
// human-typed filter are unchanged. Only the retry harness can produce the
// marker: external ingress cannot inject ContentParts.
//
// No prefix fallback: a row produced before the marker existed carries no
// ContinuationPrompt part, indistinguishable by text from user content
// with the same opening words; honoring it would reintroduce the
// false-positive this fix removes. Such a legacy row is treated as a turn
// boundary — the chain walk stops there (a conservative miss: no text is
// combined across it), never a false continuation.
func IsContinuationPrompt(msg message.Message) bool {
	for _, part := range msg.Parts {
		if tc, ok := part.(message.TextContent); ok && tc.ContinuationPrompt {
			return true
		}
	}
	return false
}

// TurnMadeProgress reports whether the assistant message carries any real
// output — text, reasoning, or a tool call (even a partial one). A turn
// that made progress must never be re-run: it would duplicate work the
// user already has.
func TurnMadeProgress(msg message.Message) bool {
	return strings.TrimSpace(msg.FullText()) != "" ||
		strings.TrimSpace(msg.FullReasoningText()) != "" ||
		len(msg.ToolCalls()) > 0
}

// PrecededByToolResult reports whether the assistant row ownRowID is
// immediately preceded by a persisted tool-result row: the failing step is a
// later step of a turn whose earlier step already ran tools.
func PrecededByToolResult(msgs []message.Message, ownRowID string) bool {
	if ownRowID == "" {
		return false
	}
	for i := len(msgs) - 1; i > 0; i-- {
		if msgs[i].ID == ownRowID {
			return msgs[i-1].Role == message.Tool
		}
	}
	return false
}

// Incomplete-stream classification (lane RUSH-EMPTYTURN, chunk A1): a
// provider stream that closes WITHOUT a finish reason (or with an
// unrecognized one) after content arrived is an INCOMPLETE step — its tool
// calls were never executed — and is retried inside the coordinator's
// stream_stall_retries loop.
const (
	// StreamStallRetriesDefault is the default Options.StreamStallRetries
	// when the config key is absent or zero: 2 retries, 3 total attempts
	// per turn.
	StreamStallRetriesDefault = 2
	// StreamStallRetryBackoffMultiplier shapes the transient-failure
	// backoff: 10s → 30s → 90s.
	StreamStallRetryBackoffMultiplier = 3.0
)

// IncompleteStreamFinishTitle is the Finish-part Message stamped on an
// assistant row whose provider stream closed without a finish reason after
// content arrived. Retries and the app's exit_reason mapping match on it.
const IncompleteStreamFinishTitle = "Incomplete stream"

// IncompleteStreamFinishText is the Finish-part Details text for an
// incomplete step.
func IncompleteStreamFinishText(provider, model string) (string, string) {
	return IncompleteStreamFinishTitle, fmt.Sprintf("Provider %q closed the stream for model %q without a finish reason; the step is incomplete and its tool calls were not executed. This is usually a transient provider/network issue.", provider, model)
}

// IncompleteStreamError marks a run that ended on an incomplete provider
// stream after exhausting its retry budget.
type IncompleteStreamError struct {
	Provider string
	Model    string
	Retries  int
}

func (e *IncompleteStreamError) Error() string {
	return fmt.Sprintf("Provider %q closed the stream for model %q without a finish reason; the incomplete step was retried %d time(s) and is still incomplete.", e.Provider, e.Model, e.Retries)
}

func NewIncompleteStreamError(provider, model string, retries int) *IncompleteStreamError {
	return &IncompleteStreamError{Provider: provider, Model: model, Retries: retries}
}

// IsIncompleteStreamFinish reports whether msg is an assistant row whose
// Finish part marks it as an incomplete stream step.
func IsIncompleteStreamFinish(msg message.Message) bool {
	fp := msg.FinishPart()
	return fp != nil && fp.Reason == message.FinishReasonError && fp.Message == IncompleteStreamFinishTitle
}

// OwnAttemptMessage returns the message row THIS call's attempt wrote,
// identified by the ID its turn reported through
// SessionAgentCall.OnAssistantMessageCreated. The lookup is scoped to the
// session, so an ID belonging to any other session never qualifies. ok is
// false on a DB error or when no assistant row with that ID exists here.
func OwnAttemptMessage(ctx context.Context, messages message.Service, sessionID, msgID string) (message.Message, bool) {
	if messages == nil {
		return message.Message{}, false
	}
	msgs, err := messages.List(ctx, sessionID)
	if err != nil {
		return message.Message{}, false
	}
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].ID == msgID {
			return msgs[i], msgs[i].Role == message.Assistant
		}
	}
	return message.Message{}, false
}

// DiscardIncompleteAttempt truncates the streamed text/reasoning of an
// incomplete-stream attempt row (keeping its tool calls — the same thing a
// stall retry does) so the retry's blind resend cannot duplicate that
// partial work. A non-incomplete row is left untouched.
func DiscardIncompleteAttempt(ctx context.Context, messages message.Service, sessionID, msgID string) {
	msg, ok := OwnAttemptMessage(ctx, messages, sessionID, msgID)
	if !ok || !IsIncompleteStreamFinish(msg) {
		return
	}
	if msg.TruncateStreamedContent() {
		if err := messages.Update(ctx, msg); err != nil {
			slog.Warn("retrycls: failed to discard incomplete attempt content", "sessionID", sessionID, "msgID", msgID, "err", err)
		}
	}
}

// IncompleteStreamExhausted converts a final incomplete-stream attempt into
// the typed IncompleteStreamError (joined with originalErr when present). A
// final attempt whose row is not an incomplete stream is returned as-is.
func IncompleteStreamExhausted(ctx context.Context, messages message.Service, sessionID, msgID string, retries int, originalErr error, provider, model string) error {
	msg, ok := OwnAttemptMessage(ctx, messages, sessionID, msgID)
	if !ok || !IsIncompleteStreamFinish(msg) {
		return originalErr
	}
	inc := NewIncompleteStreamError(provider, model, retries)
	if originalErr != nil {
		return errors.Join(originalErr, inc)
	}
	return inc
}

// RateLimitExhaustedError marks a run that ended on a non-quota provider
// 429: the retry budget ran out or retries were disabled. It wraps the
// original provider error so errors.Is/As still classify it.
type RateLimitExhaustedError struct {
	Err        error
	Provider   string
	RetryAfter time.Duration
	RetryAt    time.Time
}

func (e *RateLimitExhaustedError) Error() string {
	if e.Err != nil {
		return e.Err.Error()
	}
	return "provider rate limit retry budget exhausted"
}

func (e *RateLimitExhaustedError) Unwrap() error { return e.Err }

// NewRateLimitExhaustedError builds the give-up error for err. A positive
// lastRetryAfter is the last Retry-After the provider sent; when absent the
// failing error's own Retry-After is used, else the next scheduled wait.
func NewRateLimitExhaustedError(err error, provider string, priorWaits int, lastRetryAfter time.Duration) *RateLimitExhaustedError {
	wait := lastRetryAfter
	if wait <= 0 {
		if d, ok := retryAfter(err); ok {
			wait = d
		}
	}
	if wait <= 0 {
		wait = RateLimitWaitFor(err, priorWaits)
	}
	e := &RateLimitExhaustedError{Err: err, Provider: provider, RetryAfter: wait}
	if wait > 0 {
		e.RetryAt = time.Now().Add(wait)
	}
	return e
}
