package apprun

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestQuotaWaitPlan(t *testing.T) {
	t.Parallel()
	zone := time.FixedZone("test", 3600)
	zone8 := time.FixedZone("test8", 8*3600)
	now := time.Date(2026, 12, 20, 16, 0, 0, 0, zone)
	deadline := time.Date(2026, 12, 20, 18, 0, 0, 0, zone)
	require.False(t, QuotaWaitPlan(now, time.Time{}, deadline, true), "unknown reset never waits")
	require.False(t, QuotaWaitPlan(now, deadline, deadline, true), "reset at the deadline does not wait")
	require.False(t, QuotaWaitPlan(now, deadline.Add(time.Minute), deadline, true), "reset past the deadline does not wait")
	require.True(t, QuotaWaitPlan(now, deadline.Add(-time.Minute), deadline, true), "reset inside the deadline waits")
	require.True(t, QuotaWaitPlan(now, deadline, deadline, false), "no deadline always waits on a known reset")
	require.False(t, QuotaWaitPlan(now, now, deadline, true), "a reset that is not after now is stale: no wait, no hot loop")
	require.False(t, QuotaWaitPlan(now, now.Add(-time.Hour), deadline, false), "a reset in the past never waits")
	require.False(t, QuotaWaitPlan(now, deadline.Add(-QuotaWaitMargin/2), deadline, true), "the margin past the reset must fit before the deadline")
	// Instants, not wall readings: reset = 2026-12-20 23:30 +08:00 = 16:30 +01:00,
	// inside the 18:00 +01:00 deadline despite the larger clock reading.
	reset := time.Date(2026, 12, 20, 23, 30, 0, 0, zone8)
	require.True(t, QuotaWaitPlan(now, reset, deadline, true), "the decision comes from instant ordering, not wall readings")
}

func TestQuotaWait(t *testing.T) {
	t.Parallel()
	t.Run("WaitsTheMarginPastReset", func(t *testing.T) {
		t.Parallel()
		reset := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
		now := reset.Add(-10 * time.Second)
		err := QuotaWait(context.Background(), reset, QuotaWaitDeps{
			Now:  func() time.Time { return now },
			Tick: func(_ context.Context, d time.Duration) bool { now = now.Add(d); return true },
		})
		require.NoError(t, err)
		require.False(t, now.Before(reset.Add(QuotaWaitMargin)), "returns only after reset plus the margin")
		require.True(t, now.Before(reset.Add(QuotaWaitMargin+QuotaWaitTickInterval)), "and not a tick later than needed")
	})
	t.Run("ResetAlreadyPast", func(t *testing.T) {
		t.Parallel()
		ticks := 0
		err := QuotaWait(context.Background(), time.Now().Add(-time.Minute), QuotaWaitDeps{
			Tick: func(_ context.Context, _ time.Duration) bool { ticks++; return true },
		})
		require.NoError(t, err)
		require.Zero(t, ticks)
	})
	t.Run("StopErrorSurfaces", func(t *testing.T) {
		t.Parallel()
		stopErr := errors.New("canceled")
		calls := 0
		err := QuotaWait(context.Background(), time.Now().Add(time.Hour), QuotaWaitDeps{
			Tick: func(_ context.Context, _ time.Duration) bool { return true },
			Stop: func() error {
				calls++
				if calls >= 2 {
					return stopErr
				}
				return nil
			},
		})
		require.ErrorIs(t, err, stopErr)
	})
	t.Run("CtxCancelViaTick", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(context.Background())
		err := QuotaWait(ctx, time.Now().Add(time.Hour), QuotaWaitDeps{
			Tick: func(_ context.Context, _ time.Duration) bool { cancel(); return false },
		})
		require.ErrorIs(t, err, context.Canceled)
	})
	t.Run("HeartbeatPacedAndExactReset", func(t *testing.T) {
		t.Parallel()
		reset := time.Now().Add(3 * time.Minute)
		clock := time.Now()
		var beats []time.Time
		var steps []time.Duration
		err := QuotaWait(context.Background(), reset, QuotaWaitDeps{
			Now:               func() time.Time { return clock },
			Heartbeat:         func(r time.Time) { beats = append(beats, r) },
			HeartbeatInterval: time.Minute,
			TickInterval:      10 * time.Second,
			Tick: func(_ context.Context, d time.Duration) bool {
				steps = append(steps, d)
				clock = clock.Add(d)
				return true
			},
		})
		require.NoError(t, err)
		require.NotEmpty(t, beats)
		for _, b := range beats {
			require.Equal(t, reset, b, "the heartbeat receives exactly the reset instant")
		}
		require.Equal(t, 20, len(steps), "180s to the reset plus the 20s margin, at 10s ticks")
		for _, s := range steps {
			require.LessOrEqual(t, s, 10*time.Second)
		}
	})
}
