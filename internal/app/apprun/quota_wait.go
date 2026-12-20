package apprun

import (
	"context"
	"time"
)

// ContinueUnfinishedPrompt is the fixed continuation text used both by
// `rush run --session <existing id>` with no prompt text and by the
// --wait-quota-reset automatic resume. One constant so the two paths and
// the `rush run --help` text cannot drift.
const ContinueUnfinishedPrompt = "Continue from where you stopped. Do not redo finished work."

// QuotaWaitTickInterval paces the quota wait's loop step.
const QuotaWaitTickInterval = 5 * time.Second

// QuotaWaitHeartbeatInterval paces the quota wait's stderr heartbeat lines.
const QuotaWaitHeartbeatInterval = time.Minute

// QuotaWaitMargin is waited past the printed reset instant: a provider
// often still refuses for a few seconds around its own boundary.
const QuotaWaitMargin = 20 * time.Second

// QuotaWaitPlan decides whether a hard provider quota may be waited out.
// All comparisons are instant comparisons (time.Time ordering), never
// formatted clock readings: the provider may print the reset in another
// zone than the local one.
func QuotaWaitPlan(now, reset, deadline time.Time, hasDeadline bool) bool {
	if reset.IsZero() || !reset.After(now) {
		// Unknown, or already past (stale or still refused at the boundary):
		// never loop on it, take the exit path as without the flag.
		return false
	}
	if hasDeadline && !reset.Add(QuotaWaitMargin).Before(deadline) {
		return false
	}
	return true
}

// QuotaWaitDeps carries the quota wait's clock, pacing and reporting seams;
// nil fields fall back to production defaults.
type QuotaWaitDeps struct {
	Now               func() time.Time
	Tick              func(ctx context.Context, d time.Duration) bool
	Stop              func() error
	Heartbeat         func(reset time.Time)
	TickInterval      time.Duration
	HeartbeatInterval time.Duration
}

// QuotaWait sleeps until the reset instant without provider calls, checking
// the stop condition and the context each step and firing the heartbeat at
// the configured pace.
func QuotaWait(ctx context.Context, reset time.Time, d QuotaWaitDeps) error {
	nowFn := d.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	tick := d.Tick
	if tick == nil {
		tick = func(ctx context.Context, step time.Duration) bool {
			timer := time.NewTimer(step)
			defer timer.Stop()
			select {
			case <-timer.C:
				return true
			case <-ctx.Done():
				return false
			}
		}
	}
	tickInterval := d.TickInterval
	if tickInterval <= 0 {
		tickInterval = QuotaWaitTickInterval
	}
	heartbeatInterval := d.HeartbeatInterval
	if heartbeatInterval <= 0 {
		heartbeatInterval = QuotaWaitHeartbeatInterval
	}
	target := reset.Add(QuotaWaitMargin)
	var lastBeat time.Time
	for {
		if d.Stop != nil {
			if err := d.Stop(); err != nil {
				return err
			}
		}
		t := nowFn()
		if !t.Before(target) {
			return nil
		}
		if d.Heartbeat != nil && (lastBeat.IsZero() || t.Sub(lastBeat) >= heartbeatInterval) {
			d.Heartbeat(reset)
			lastBeat = t
		}
		step := target.Sub(t)
		if step > tickInterval {
			step = tickInterval
		}
		if !tick(ctx, step) {
			return ctx.Err()
		}
	}
}
