// Retry and quota classification helpers for the queue runner: mapping a
// failed child run to a retry/backoff or quota-wait outcome.
package queue

import (
	"strings"
	"time"
)

// RetryBackoffBase is the delay before the first retry.
const RetryBackoffBase = 5 * time.Second

// RetryBackoffMax caps the exponential retry delay.
const RetryBackoffMax = 300 * time.Second

// OutcomeClass classifies a failed child run.
type OutcomeClass int

const (
	// OutcomeFailed is a terminal failure: no retry, no quota wait.
	OutcomeFailed OutcomeClass = iota
	// OutcomeTransient is a retryable failure (e.g. HTTP 429 text without a
	// provider-reported reset time, or an incomplete_stream exit): retry
	// with BackoffDelay.
	OutcomeTransient
	// OutcomeQuotaKnown is a quota limit with a known reset time: wait until
	// that instant (StateWaitingQuota).
	OutcomeQuotaKnown
	// OutcomeQuotaUnknown is a quota limit with no parseable reset time.
	OutcomeQuotaUnknown
)

// ClassifyRunOutcome maps a failed (non-zero) child run to an outcome class
// and, for OutcomeQuotaKnown, the instant the provider quota resets. A
// rate_limited or incomplete_stream exit is transient.
func ClassifyRunOutcome(exitReason, errorText, quotaResetAt string) (OutcomeClass, time.Time) {
	if exitReason == "rate_limited" {
		return OutcomeTransient, time.Time{}
	}
	if exitReason == "incomplete_stream" {
		return OutcomeTransient, time.Time{}
	}
	if exitReason == "provider_limit" {
		if quotaResetAt != "" {
			if t, err := time.Parse(time.RFC3339, quotaResetAt); err == nil {
				return OutcomeQuotaKnown, t
			}
		}
		return OutcomeQuotaUnknown, time.Time{}
	}
	if exitReason == "error" && quotaResetAt == "" &&
		strings.Contains(strings.ToLower(errorText), "too many requests") {
		return OutcomeTransient, time.Time{}
	}
	return OutcomeFailed, time.Time{}
}

// BackoffDelay returns the delay before retryNumber (>= 1): the base doubled
// per retry, capped at RetryBackoffMax (5s, 10s, 20s, ... 300s).
func BackoffDelay(retryNumber int) time.Duration {
	if retryNumber < 1 {
		retryNumber = 1
	}
	d := RetryBackoffBase
	for i := 1; i < retryNumber && d < RetryBackoffMax; i++ {
		d *= 2
	}
	if d > RetryBackoffMax {
		d = RetryBackoffMax
	}
	return d
}
