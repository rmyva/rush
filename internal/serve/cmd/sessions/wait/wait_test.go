// Unit tests for the wait loop, the done predicate, the state vocabulary
// and the --timeout parser. All of these are pure: no store, no chdir.
package wait

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/sessions/sesskit"
	sessionfacts "github.com/PHPCraftdream/rush/internal/session/state/sessionfacts"
	"github.com/stretchr/testify/require"
)

func TestParseWaitTimeout(t *testing.T) {
	t.Parallel()
	t.Run("emptyAndZeroWaitForever", func(t *testing.T) {
		t.Parallel()
		for _, in := range []string{"", "0", "  "} {
			d, err := parseWaitTimeout(in)
			require.NoError(t, err)
			require.Equal(t, time.Duration(0), d)
		}
	})
	t.Run("bareIntegerIsSeconds", func(t *testing.T) {
		t.Parallel()
		d, err := parseWaitTimeout("30")
		require.NoError(t, err)
		require.Equal(t, 30*time.Second, d)
	})
	t.Run("goDurations", func(t *testing.T) {
		t.Parallel()
		d, err := parseWaitTimeout("5m")
		require.NoError(t, err)
		require.Equal(t, 5*time.Minute, d)
		d, err = parseWaitTimeout("1h30m")
		require.NoError(t, err)
		require.Equal(t, 90*time.Minute, d)
	})
	t.Run("invalidRefused", func(t *testing.T) {
		t.Parallel()
		_, err := parseWaitTimeout("abc")
		require.Error(t, err)
		require.Contains(t, err.Error(), "--timeout")
	})
	t.Run("negativeRefused", func(t *testing.T) {
		t.Parallel()
		for _, in := range []string{"-5", "-1s"} {
			_, err := parseWaitTimeout(in)
			require.Error(t, err)
		}
	})
}

// TestWaitDonePredicateAndStateWord pins the shared done rule and the
// documented state vocabulary on hand-built reads.
func TestWaitDonePredicateAndStateWord(t *testing.T) {
	t.Parallel()
	ended := func(kind sessionfacts.ActivityKind, reason string) app.SessionActivity {
		return app.SessionActivity{
			Verdict: sessionfacts.ActivityVerdict{Kind: kind, EndedReason: reason},
		}
	}
	terminal := sesskit.BatchSessionFacts{}
	live := sesskit.BatchSessionFacts{Live: true}
	unknown := sesskit.BatchSessionFacts{Unknown: true}

	t.Run("EndedTerminalIsDoneAndDone", func(t *testing.T) {
		t.Parallel()
		act := ended(sessionfacts.ActivityEnded, "end_turn")
		o := waitObservationFromReads(act, true, terminal)
		require.True(t, o.Done)
		require.Equal(t, "done", o.State)
		require.Equal(t, "(done)", o.Detail)
	})
	t.Run("PeakHoursIsDoneAndPaused", func(t *testing.T) {
		t.Parallel()
		act := ended(sessionfacts.ActivityEnded, "peak_hours")
		o := waitObservationFromReads(act, true, terminal)
		require.True(t, o.Done)
		require.Equal(t, "paused: provider peak hours", o.State)
	})
	t.Run("CrashedTerminalIsDone", func(t *testing.T) {
		t.Parallel()
		o := waitObservationFromReads(ended(sessionfacts.ActivityCrashed, ""), true, terminal)
		require.True(t, o.Done)
		require.Equal(t, "crashed", o.State)
	})
	t.Run("IdleTerminalIsDoneAtRest", func(t *testing.T) {
		t.Parallel()
		o := waitObservationFromReads(ended(sessionfacts.ActivityIdle, ""), true, terminal)
		require.True(t, o.Done)
		require.Equal(t, "", o.State)
		require.Equal(t, "at rest", o.stateText())
		require.Equal(t, "(at rest)", o.Detail)
	})
	t.Run("EndedButBatchLiveNotDone", func(t *testing.T) {
		t.Parallel()
		o := waitObservationFromReads(ended(sessionfacts.ActivityEnded, "end_turn"), true, live)
		require.False(t, o.Done)
		require.Equal(t, "(batch live)", o.Detail)
	})
	t.Run("EndedButBatchUnknownNotDone", func(t *testing.T) {
		t.Parallel()
		o := waitObservationFromReads(ended(sessionfacts.ActivityEnded, "end_turn"), true, unknown)
		require.False(t, o.Done)
		require.Equal(t, "(batch unknown)", o.Detail)
	})
	t.Run("InTurnNotDone", func(t *testing.T) {
		t.Parallel()
		o := waitObservationFromReads(ended(sessionfacts.ActivityInTurn, ""), true, terminal)
		require.False(t, o.Done)
		require.Equal(t, "running", o.State)
		require.Equal(t, "(running)", o.Detail)
	})
	t.Run("BetweenTurnsNotDone", func(t *testing.T) {
		t.Parallel()
		o := waitObservationFromReads(ended(sessionfacts.ActivityBetweenTurns, ""), true, terminal)
		require.False(t, o.Done)
		require.Equal(t, "running", o.State)
	})
	// Revert-check: drop the dead-driver branch and waiting for a killed lane never ends.
	t.Run("DeadDriverWithOpenWorkIsDone", func(t *testing.T) {
		t.Parallel()
		act := ended(sessionfacts.ActivityDelegating, "")
		act.Verdict.DriverDead = true
		o := waitObservationFromReads(act, true, live)
		require.True(t, o.Done)
		require.Equal(t, "driver died", o.State)
		act.Verdict.Unreadable = []string{"the session's own jobs"}
		require.False(t, waitObservationFromReads(act, true, live).Done, "unread facts prove nothing")
	})
	t.Run("BareWakeScheduleIsDone", func(t *testing.T) {
		t.Parallel()
		act := ended(sessionfacts.ActivityBetweenTurns, "")
		act.Verdict.WaitingOn = []string{sessionfacts.WaitSchedule}
		require.True(t, waitObservationFromReads(act, true, terminal).Done)
		act.Verdict.PID = 42
		require.False(t, waitObservationFromReads(act, true, terminal).Done, "a live driver will wake it")
	})
	t.Run("FailedReadNeverDone", func(t *testing.T) {
		t.Parallel()
		o := waitObservationFromReads(app.SessionActivity{}, false, terminal)
		require.False(t, o.Done)
	})
}

func TestWaitLoop_AlreadyDoneReturnsWithoutSleeping(t *testing.T) {
	t.Parallel()
	calls := 0
	loop := waitLoop{
		pollInterval: 5 * time.Millisecond,
		observe: func(context.Context) map[string]waitObservation {
			calls++
			return map[string]waitObservation{
				"a": {Done: true, State: "done"},
				"b": {Done: true, State: "done"},
			}
		},
	}
	out, err := loop.run(context.Background(), []string{"a", "b"})
	require.NoError(t, err)
	require.False(t, out.TimedOut)
	require.Equal(t, []string{"a", "b"}, out.Finished)
	require.Empty(t, out.Pending)
	require.Equal(t, 1, calls)
}

func TestWaitLoop_AnyReturnsWhenOneDone(t *testing.T) {
	t.Parallel()
	calls := 0
	loop := waitLoop{
		pollInterval: 5 * time.Millisecond,
		anyMode:      true,
		observe: func(context.Context) map[string]waitObservation {
			calls++
			return map[string]waitObservation{
				"t1": {Done: false, Detail: "(running)"},
				"t2": {Done: true, State: "done"},
				"t3": {Done: true, State: "done"},
			}
		},
	}
	out, err := loop.run(context.Background(), []string{"t1", "t2", "t3"})
	require.NoError(t, err)
	require.False(t, out.TimedOut)
	require.Equal(t, []string{"t2", "t3"}, out.Finished)
	require.Equal(t, 1, calls)
}

func TestWaitLoop_AllWaitsUntilEveryDone(t *testing.T) {
	t.Parallel()
	calls := 0
	loop := waitLoop{
		pollInterval: 5 * time.Millisecond,
		observe: func(context.Context) map[string]waitObservation {
			calls++
			if calls == 1 {
				return map[string]waitObservation{
					"t1": {Done: true, State: "done"},
					"t2": {Done: false, Detail: "(running)"},
				}
			}
			return map[string]waitObservation{
				"t1": {Done: true, State: "done"},
				"t2": {Done: true, State: "done"},
			}
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out, err := loop.run(ctx, []string{"t1", "t2"})
	require.NoError(t, err)
	require.False(t, out.TimedOut)
	require.Equal(t, []string{"t1", "t2"}, out.Finished)
	require.Equal(t, 2, calls)
}

func TestWaitLoop_TimeoutReturnsTimedOut(t *testing.T) {
	t.Parallel()
	loop := waitLoop{
		pollInterval: 5 * time.Millisecond,
		timeout:      40 * time.Millisecond,
		observe: func(context.Context) map[string]waitObservation {
			return map[string]waitObservation{
				"t1": {Done: false, Detail: "(running)"},
			}
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out, err := loop.run(ctx, []string{"t1"})
	require.NoError(t, err)
	require.True(t, out.TimedOut)
	require.Empty(t, out.Finished)
	require.Equal(t, []string{"t1"}, out.Pending)

	tErr := &waitTimeoutError{Timeout: loop.timeout, Pending: out.Pending, States: out.States}
	require.Contains(t, tErr.Error(), "t1")
	require.Contains(t, tErr.Error(), "(running)")
	require.Equal(t, 124, tErr.ExitCode())
	require.NotEqual(t, 1, tErr.ExitCode())
	require.NotEqual(t, 66, tErr.ExitCode())
	var ec interface{ ExitCode() int }
	require.True(t, errors.As(error(tErr), &ec))
}
