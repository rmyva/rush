package retrycls

import (
	"math"
	"net/http"
	"testing"
	"time"

	"charm.land/fantasy"
)

// fixedJitter pins the wait-spread sample for the current test and restores
// the original source when it ends.
func fixedJitter(t *testing.T, v float64) {
	t.Helper()
	t.Cleanup(SetRateLimitJitterSourceForTest(func() float64 { return v }))
}

func TestRateLimitWaitForScheduleJitterExact(t *testing.T) {
	t.Cleanup(SetRateLimitScheduleForTest(10*time.Second, 5*time.Minute))

	priors := []int{0, 1, 2, 3, 4, 9}
	cases := []struct {
		name   string
		sample float64
		want   []time.Duration
	}{
		{
			name:   "sample 0",
			sample: 0,
			want: []time.Duration{
				8 * time.Second,
				24 * time.Second,
				72 * time.Second,
				216 * time.Second,
				240 * time.Second,
				240 * time.Second,
			},
		},
		{
			name:   "sample 0.5",
			sample: 0.5,
			want: []time.Duration{
				10 * time.Second,
				30 * time.Second,
				90 * time.Second,
				270 * time.Second,
				5 * time.Minute,
				5 * time.Minute,
			},
		},
		{
			name:   "sample 1",
			sample: 1,
			want: []time.Duration{
				12 * time.Second,
				36 * time.Second,
				108 * time.Second,
				5 * time.Minute,
				5 * time.Minute,
				5 * time.Minute,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fixedJitter(t, tc.sample)
			prev := time.Duration(-1)
			for i, prior := range priors {
				got := RateLimitWaitFor(nil, prior)
				if got != tc.want[i] {
					t.Fatalf("priorWaits=%d: got %v, want %v", prior, got, tc.want[i])
				}
				if got > rateLimitMaxWait {
					t.Fatalf("priorWaits=%d: got %v, exceeds max %v", prior, got, rateLimitMaxWait)
				}
				if got < prev {
					t.Fatalf("priorWaits=%d: got %v, below previous %v (not monotone)", prior, got, prev)
				}
				prev = got
			}
		})
	}
}

func TestRateLimitWaitForRetryAfterSpreadBounds(t *testing.T) {
	t.Cleanup(SetRateLimitScheduleForTest(10*time.Second, 5*time.Minute))

	retryAfterErr := func(ra string) *fantasy.ProviderError {
		return &fantasy.ProviderError{
			StatusCode:      http.StatusTooManyRequests,
			ResponseHeaders: map[string]string{"retry-after": ra},
		}
	}

	for _, tc := range []struct {
		name   string
		sample float64
		want   time.Duration
	}{
		{name: "sample 0", sample: 0, want: 30 * time.Second},
		{name: "sample 0.5", sample: 0.5, want: 33 * time.Second},
		{name: "sample 1", sample: 1, want: 36 * time.Second},
	} {
		t.Run("retry-after 30/"+tc.name, func(t *testing.T) {
			fixedJitter(t, tc.sample)
			got := RateLimitWaitFor(retryAfterErr("30"), 3)
			if got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
			if got < 30*time.Second {
				t.Fatalf("got %v, below the provider Retry-After 30s", got)
			}
		})
	}

	for _, tc := range []struct {
		name   string
		sample float64
	}{
		{name: "sample 0", sample: 0},
		{name: "sample 0.5", sample: 0.5},
		{name: "sample 1", sample: 1},
	} {
		t.Run("retry-after 300 capped/"+tc.name, func(t *testing.T) {
			fixedJitter(t, tc.sample)
			got := RateLimitWaitFor(retryAfterErr("300"), 0)
			if got != 5*time.Minute {
				t.Fatalf("sample %v: got %v, want %v", tc.sample, got, 5*time.Minute)
			}
			if got > rateLimitMaxWait {
				t.Fatalf("sample %v: got %v, exceeds max %v", tc.sample, got, rateLimitMaxWait)
			}
			if tc.sample <= 0.5 && got < 300*time.Second {
				t.Fatalf("sample %v: got %v, below the provider Retry-After 300s", tc.sample, got)
			}
		})
	}

	t.Run("retry-after 900 parser caps at max", func(t *testing.T) {
		fixedJitter(t, 0.5)
		got := RateLimitWaitFor(retryAfterErr("900"), 0)
		if got != 5*time.Minute {
			t.Fatalf("got %v, want %v", got, 5*time.Minute)
		}
	})
}

func TestRateLimitWaitForRealSourceStaysInBounds(t *testing.T) {
	t.Cleanup(SetRateLimitScheduleForTest(10*time.Second, 5*time.Minute))

	bases := []time.Duration{
		10 * time.Second,
		30 * time.Second,
		90 * time.Second,
		270 * time.Second,
		5 * time.Minute,
	}

	for prior, base := range bases {
		seen := make(map[time.Duration]struct{})
		for i := 0; i < 200; i++ {
			got := RateLimitWaitFor(nil, prior)
			if got > rateLimitMaxWait {
				t.Fatalf("priorWaits=%d draw %d: got %v, exceeds max %v", prior, i, got, rateLimitMaxWait)
			}
			lower := float64(base)*0.8 - 2
			upper := math.Min(float64(base)*1.2, float64(rateLimitMaxWait)) + 2
			if float64(got) < lower {
				t.Fatalf("priorWaits=%d draw %d: got %v, below lower bound %v", prior, i, got, lower)
			}
			if float64(got) > upper {
				t.Fatalf("priorWaits=%d draw %d: got %v, above upper bound %v", prior, i, got, upper)
			}
			seen[got] = struct{}{}
		}
		if len(seen) <= 1 {
			t.Fatalf("priorWaits=%d: expected spread across draws, got only %d distinct value(s)", prior, len(seen))
		}
	}
}

func TestNewRateLimitExhaustedError(t *testing.T) {
	t.Cleanup(SetRateLimitScheduleForTest(10*time.Second, 5*time.Minute))
	fixedJitter(t, 0.5)

	t.Run("last retry-after wins", func(t *testing.T) {
		orig := &fantasy.ProviderError{
			StatusCode: http.StatusTooManyRequests,
			Message:    "rate limited",
		}
		before := time.Now()
		got := NewRateLimitExhaustedError(orig, "prov", 2, 45*time.Second)
		if got.Provider != "prov" {
			t.Fatalf("Provider = %q, want %q", got.Provider, "prov")
		}
		if got.RetryAfter != 45*time.Second {
			t.Fatalf("RetryAfter = %v, want %v", got.RetryAfter, 45*time.Second)
		}
		if got.RetryAt.Before(before) || got.RetryAt.After(before.Add(46*time.Second)) {
			t.Fatalf("RetryAt = %v, want within [%v, %v]", got.RetryAt, before, before.Add(46*time.Second))
		}
		if got.Unwrap() != orig {
			t.Fatalf("Unwrap() = %v, want original error", got.Unwrap())
		}
		if got.Error() != orig.Error() {
			t.Fatalf("Error() = %q, want %q", got.Error(), orig.Error())
		}
	})

	t.Run("error retry-after used when no last value", func(t *testing.T) {
		orig := &fantasy.ProviderError{
			StatusCode:      http.StatusTooManyRequests,
			ResponseHeaders: map[string]string{"retry-after": "20"},
		}
		got := NewRateLimitExhaustedError(orig, "prov", 2, 0)
		if got.RetryAfter != 20*time.Second {
			t.Fatalf("RetryAfter = %v, want %v", got.RetryAfter, 20*time.Second)
		}
	})

	t.Run("falls back to scheduled wait", func(t *testing.T) {
		orig := &fantasy.ProviderError{
			StatusCode: http.StatusTooManyRequests,
			Message:    "rate limited",
		}
		got := NewRateLimitExhaustedError(orig, "prov", 1, 0)
		if got.RetryAfter != 30*time.Second {
			t.Fatalf("RetryAfter = %v, want %v", got.RetryAfter, 30*time.Second)
		}
	})

	t.Run("nil inner error still has message", func(t *testing.T) {
		got := NewRateLimitExhaustedError(nil, "prov", 0, 0)
		if got.Error() == "" {
			t.Fatal("Error() is empty with nil inner error")
		}
	})
}
