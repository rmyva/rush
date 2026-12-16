package machinelock

import "time"

type idleTracker struct {
	last   uint64
	since  time.Time
	window time.Duration
}

func newIdleTracker(started time.Time, progress uint64, window time.Duration) idleTracker {
	return idleTracker{last: progress, since: started, window: window}
}

func (tracker *idleTracker) expired(now time.Time, progress uint64) bool {
	if progress != tracker.last {
		tracker.last, tracker.since = progress, now
	}
	return now.Sub(tracker.since) >= tracker.window
}

// progressTracker is the idle tracker over classified progress samples: the
// deadline resets only when progressBetween sees real progress (I/O, tree
// changes or user CPU), never on kernel-only CPU growth.
type progressTracker struct {
	last   progressSample
	since  time.Time
	window time.Duration
}

func newProgressTracker(started time.Time, sample progressSample, window time.Duration) progressTracker {
	return progressTracker{last: sample, since: started, window: window}
}

func (tracker *progressTracker) expired(now time.Time, sample progressSample) bool {
	if progressBetween(tracker.last, sample) {
		tracker.last, tracker.since = sample, now
	}
	return now.Sub(tracker.since) >= tracker.window
}
