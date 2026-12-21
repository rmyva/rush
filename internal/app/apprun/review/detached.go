// The detached report context: a fresh, bounded context for the run-finish
// envelope's report-only computations (changed_files, deleted_files,
// last_text), immune to the run's cancellation and its expired deadline.

package review

import (
	"context"
	"time"
)

// reportContextTimeout bounds every report-only envelope computation at the
// finish sites. It never extends the run's own deadline: it starts a fresh
// clock on a context that has had the run's cancellation removed.
const reportContextTimeout = 10 * time.Second

// reportContextSlack is the test-side tolerance when asserting the detached
// deadline is bounded (not inherited from the parent).
const reportContextSlack = 5 * time.Second

// DetachedReportContext returns a fresh, bounded context for the run-finish
// envelope's report-only computations, plus its cancel func. It is derived
// from ctx via context.WithoutCancel, so neither the run's cancellation nor
// its (typically already expired at finish time) deadline leaks into it, and
// it never extends the run's deadline either: it carries its OWN 10s timeout.
// The caller must call cancel to release the timer.
func DetachedReportContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), reportContextTimeout)
}
