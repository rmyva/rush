// The wait loop: the done predicate over the shared readers, the state
// mapping, the injectable poll loop, the --timeout parser and the timeout
// error type with its 124 exit code.
package wait

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/sessions/sesskit"
	"github.com/PHPCraftdream/rush/internal/session/state/sessionfacts"
)

// waitObserveFunc evaluates every target once and returns the observation
// per session id. Tests inject a fake here; production closes over the open
// stores.
type waitObserveFunc func(ctx context.Context) map[string]waitObservation

// waitObservation is one session's state at one poll.
type waitObservation struct {
	Done   bool
	Detail string // short parenthesised state detail, e.g. "(batch live)"
	State  string // the shared status word, "at rest" when empty
}

// stateText maps the shared status word to the documented vocabulary: an
// empty word (Idle) renders as "at rest".
func (o waitObservation) stateText() string {
	if o.State == "" {
		return "at rest"
	}
	return o.State
}

// waitOutcome is what one wait loop run concluded.
type waitOutcome struct {
	Finished []string // done sessions, in argument order
	Pending  []string // still-not-done sessions, in argument order
	States   map[string]waitObservation
	TimedOut bool
}

// waitLoop is the injectable poll loop. observe is the evaluation closure;
// pollInterval and timeout are the cadence and the cap (0 = wait forever).
type waitLoop struct {
	pollInterval time.Duration
	timeout      time.Duration
	anyMode      bool
	observe      waitObserveFunc
}

// run evaluates immediately, then polls until the condition is met, the
// timeout elapses (re-evaluating at the deadline: done at the deadline
// wins), or the context is canceled.
func (l waitLoop) run(ctx context.Context, ids []string) (waitOutcome, error) {
	start := time.Now()
	var deadline time.Time
	if l.timeout > 0 {
		deadline = start.Add(l.timeout)
	}
	check := func() waitOutcome {
		states := l.observe(ctx)
		var finished, pending []string
		for _, id := range ids {
			st := states[id]
			if st.Done {
				finished = append(finished, id)
				continue
			}
			pending = append(pending, id)
		}
		met := len(pending) == 0 || (l.anyMode && len(finished) > 0)
		return waitOutcome{
			Finished: finished,
			Pending:  pending,
			States:   states,
			TimedOut: !met,
		}
	}
	// First evaluation happens immediately: an already-done set returns
	// with one read and no sleep.
	out := check()
	if !out.TimedOut {
		return out, nil
	}
	for {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		sleep := l.pollInterval
		if !deadline.IsZero() {
			remaining := time.Until(deadline)
			if remaining <= 0 {
				// Re-evaluate before declaring the timeout: done at the
				// deadline wins.
				out = check()
				if !out.TimedOut {
					return out, nil
				}
				return out, nil
			}
			if remaining < sleep {
				sleep = remaining
			}
		}
		timer := time.NewTimer(sleep)
		select {
		case <-ctx.Done():
			timer.Stop()
			return out, ctx.Err()
		case <-timer.C:
		}
		out = check()
		if !out.TimedOut {
			return out, nil
		}
	}
}

// waitObservationFromReads reduces one session's shared reads to the done
// verdict. A failed activity read means not done (keep waiting), never done.
func waitObservationFromReads(act app.SessionActivity, actOK bool, bf sesskit.BatchSessionFacts) waitObservation {
	o := waitObservation{}
	if !actOK {
		o.Detail = "(activity read failed)"
		return o
	}
	o.State = sesskit.SessionStatusLabel(act.Verdict, act.Facts.EndedReason)
	if act.Verdict.DriverDead {
		o.State = driverDiedState
	}
	switch {
	case bf.Unknown:
		o.Detail = "(batch unknown)"
	case bf.Live:
		o.Detail = "(batch live)"
	case sesskit.KindIsLive(act.Verdict.Kind):
		o.Detail = "(running)"
	default:
		o.Detail = "(" + o.stateText() + ")"
	}
	o.Done = waitDonePredicate(act, bf)
	return o
}

// driverDiedState is the state word of a session whose `rush run` was killed
// while work was open.
const driverDiedState = "driver died"

// waitDonePredicate is the one done rule: no live work per the shared
// classifier AND terminal, readable batch work per the shared batch reader.
// A recorded ended_reason alone is not trusted; Unknown batch facts are
// never terminal. Work only a dead driver holds stays open on paper forever,
// and an open wake schedule without a driver is a plan: both are done.
func waitDonePredicate(act app.SessionActivity, bf sesskit.BatchSessionFacts) bool {
	v := act.Verdict
	if v.DriverDead && len(v.Unreadable) == 0 {
		return true
	}
	if v.Kind == sessionfacts.ActivityBetweenTurns && v.PID == 0 &&
		len(v.WaitingOn) == 1 && v.WaitingOn[0] == sessionfacts.WaitSchedule {
		return !bf.Unknown && !bf.Live
	}
	return !sesskit.KindIsLive(act.Verdict.Kind) && !bf.Unknown && !bf.Live
}

// integerDurationRe matches a bare (possibly signed) integer: seconds.
var integerDurationRe = regexp.MustCompile(`^-?[0-9]+$`)

// parseWaitTimeout parses --timeout: empty or "0" wait forever; a bare
// integer is seconds; anything else must be a Go duration. Negative and
// invalid values are refused before any waiting starts.
func parseWaitTimeout(s string) (time.Duration, error) {
	s = strings.TrimSpace(s)
	if s == "" || s == "0" {
		return 0, nil
	}
	if integerDurationRe.MatchString(s) {
		n, err := strconv.Atoi(s)
		if err != nil {
			return 0, fmt.Errorf("invalid --timeout %q: use a Go duration like 30s or 5m, a bare integer meaning seconds, or 0 to wait forever", s)
		}
		if n < 0 {
			return 0, fmt.Errorf("invalid --timeout %q: the timeout must not be negative", s)
		}
		return time.Duration(n) * time.Second, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, fmt.Errorf("invalid --timeout %q: use a Go duration like 30s or 5m, a bare integer meaning seconds, or 0 to wait forever", s)
	}
	if d < 0 {
		return 0, fmt.Errorf("invalid --timeout %q: the timeout must not be negative", s)
	}
	return d, nil
}

// waitTimeoutError is the 124 exit: the timeout elapsed while sessions were
// still not done. It names the cap and every pending session with a short
// state detail.
type waitTimeoutError struct {
	Timeout time.Duration
	Pending []string
	States  map[string]waitObservation
}

// Error renders the timeout message with each pending session's detail.
func (e *waitTimeoutError) Error() string {
	parts := make([]string, 0, len(e.Pending))
	for _, id := range e.Pending {
		detail := "(unknown)"
		if st, ok := e.States[id]; ok && st.Detail != "" {
			detail = st.Detail
		}
		parts = append(parts, id+" "+detail)
	}
	return fmt.Sprintf("wait: --timeout %s elapsed before the wait condition was met; still not done: %s",
		e.Timeout, strings.Join(parts, ", "))
}

// ExitCode reports 124 so execute's exit-code handling maps a timeout to
// the conventional GNU timeout status.
func (e *waitTimeoutError) ExitCode() int { return 124 }
