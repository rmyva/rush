package review

import (
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/retrycls"
	"github.com/stretchr/testify/require"
)

func TestBuildRunResult_RateLimitedEnvelope(t *testing.T) {
	pe := &fantasy.ProviderError{
		StatusCode: http.StatusTooManyRequests,
		Title:      "rate_limit_exceeded",
		Message:    "Rate limit reached for requests",
	}
	retryAt := time.Date(2026, 12, 21, 15, 4, 5, 0, time.Local)
	err := &retrycls.RateLimitExhaustedError{
		Err:        pe,
		Provider:   "openaicompat",
		RetryAfter: 90 * time.Second,
		RetryAt:    retryAt,
	}
	res := BuildRunResult("sess-rl", "", "", "error", err, false, map[string]int{"bash": 1}, 0, 0, time.Second,
		"Rate limit exceeded", "Rate limit reached for requests", 0, "", "", nil, "")
	require.Equal(t, "rate_limited", res.ExitReason)
	require.Equal(t, int64(90), res.RetryAfterSeconds)
	require.Contains(t, res.Error, "Rate limit reached for requests")
	require.Contains(t, res.FinalText, "openaicompat")
	require.Contains(t, res.FinalText, "retry at")
	require.Contains(t, res.FinalText, "15:04:05")
	require.Contains(t, res.FinalText, "rush run --session sess-rl")
	raw, mErr := json.Marshal(res)
	require.NoError(t, mErr)
	var decoded map[string]any
	require.NoError(t, json.Unmarshal(raw, &decoded))
	require.Equal(t, "rate_limited", decoded["exit_reason"])
	require.EqualValues(t, 90, decoded["retry_after_seconds"])
}

func TestBuildRunResult_RateLimitedEdges(t *testing.T) {
	pe := &fantasy.ProviderError{
		StatusCode: http.StatusTooManyRequests,
		Message:    "Rate limit reached for requests",
	}
	wrapped := fmt.Errorf("agent processing failed: %w", &retrycls.RateLimitExhaustedError{
		Err: pe, Provider: "p1", RetryAfter: 2500 * time.Millisecond,
	})
	res := BuildRunResult("s", "", "", "", wrapped, false, nil, 0, 0, time.Second, "", "", 0, "", "", nil, "")
	require.Equal(t, "rate_limited", res.ExitReason)
	require.Equal(t, int64(3), res.RetryAfterSeconds, "rounds a partial second up")
	require.Contains(t, res.FinalText, "p1")

	unknown := &retrycls.RateLimitExhaustedError{Err: pe, Provider: "p2"}
	res2 := BuildRunResult("s", "", "", "", unknown, false, nil, 0, 0, time.Second, "", "", 0, "", "", nil, "")
	require.Equal(t, "rate_limited", res2.ExitReason)
	require.Zero(t, res2.RetryAfterSeconds)
	raw2, err2 := json.Marshal(res2)
	require.NoError(t, err2)
	require.NotContains(t, string(raw2), "retry_after_seconds", "unknown wait is omitted")
	require.Contains(t, res2.FinalText, "p2")
	require.Contains(t, res2.FinalText, "retry later")

	canceled := BuildRunResult("s", "", "", "canceled", wrapped, true, nil, 0, 0, time.Second, "", "", 0, "", "", nil, "")
	require.Equal(t, "canceled", canceled.ExitReason)
	require.Zero(t, canceled.RetryAfterSeconds)

	plain := BuildRunResult("s", "", "", "", pe, false, nil, 0, 0, time.Second, "", "", 0, "", "", nil, "")
	require.Equal(t, "error", plain.ExitReason)
	require.Zero(t, plain.RetryAfterSeconds)
}

func TestRunResult_OldEnvelopesKeepNoRetryField(t *testing.T) {
	clean, err := json.Marshal(RunResult{SessionID: "s", ExitReason: "end_turn", FinalText: "ok", ToolCalls: []ToolCallStat{}, Usage: UsageInfo{}})
	require.NoError(t, err)
	require.NotContains(t, string(clean), "retry_after_seconds")
	limit, err := json.Marshal(RunResult{SessionID: "s", ExitReason: "provider_limit", FinalText: "quota", ToolCalls: []ToolCallStat{}, Usage: UsageInfo{}})
	require.NoError(t, err)
	require.NotContains(t, string(limit), "retry_after_seconds")
}
