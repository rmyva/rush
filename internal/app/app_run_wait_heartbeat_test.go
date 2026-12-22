// The `rush run` wait heartbeat: it names the job and host it waits on
// (ASYNC-10) and its cadence is per run, not per nextStep call.
package app

import (
	"context"
	"net/http"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/kit/fs/filelock"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

func heartbeatLines(out string) int {
	return strings.Count(out, "still has open work")
}

// Revert-check: the notice state local to nextStep (the old shape) prints one
// line per call -- the first assertion sees 3 lines instead of 1.
func TestNextStep_HeartbeatCadenceSpansCalls(t *testing.T) {
	orig := cliOpenScopeWaitNoticeInterval
	cliOpenScopeWaitNoticeInterval = time.Hour
	t.Cleanup(func() { cliOpenScopeWaitNoticeInterval = orig })

	working := scopeAnswer{state: agent.CLIScopeState{WorkOpen: true}}
	closed := scopeAnswer{state: agent.CLIScopeState{}}
	var out syncBuffer
	l := nextStepLoop(&scriptedScopeSource{script: []scopeAnswer{working, working, closed}})
	l.stderr = &out
	for range 3 {
		l.source = &scriptedScopeSource{script: []scopeAnswer{working, closed}}
		step, _, err := l.nextStep()
		require.NoError(t, err)
		require.Equal(t, stepExit, step)
	}
	require.Equal(t, 1, heartbeatLines(out.String()), "one heartbeat per interval over the whole run, not per nextStep call")

	// Once the interval has passed, the next wait prints again.
	cliOpenScopeWaitNoticeInterval = 0
	l.source = &scriptedScopeSource{script: []scopeAnswer{working, closed}}
	_, _, err := l.nextStep()
	require.NoError(t, err)
	require.Equal(t, 2, heartbeatLines(out.String()))
}

// The heartbeat names what it waits on: the own-process job and a job on
// another live host (with its PID), as `sessions jobs` shows them.
//
// Revert-check: the generic "a running job/delegation, or an unreachable
// host" wording (the old line) contains neither name.
func TestRunNonInteractive_WaitHeartbeatNamesJobAndHost(t *testing.T) {
	orig := cliOpenScopeWaitNoticeInterval
	cliOpenScopeWaitNoticeInterval = time.Hour
	origErr := cliLoopStderr
	var stderr syncBuffer
	cliLoopStderr = &stderr
	t.Cleanup(func() { cliOpenScopeWaitNoticeInterval, cliLoopStderr = orig, origErr })

	h := newLoopHarness(t, func(h *loopHarness, w http.ResponseWriter, _ []byte, _ bool, _ int) {
		loopText(w, "a", "first answer", 11, 3)
	})
	ctx := context.Background()
	// A live foreign host: a lock this test holds, plus its display row.
	foreign, err := filelock.TryAcquireFileLock(sessionhosts.HostLockPath(h.dataDir, "peer-host"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = foreign.Release() })
	q := db.New(h.app.DB())
	_, err = q.RegisterAsyncHostRow(ctx, db.RegisterAsyncHostRowParams{ID: "peer-host", Pid: 4242, Label: "peer", StartedAt: 1700000000})
	require.NoError(t, err)
	// Batch facts: own live root on this process's host, plus a foreign-host
	// root whose host lock and async_hosts row (above) are shared by the
	// reader's host probe.
	pt2ReserveLiveRoot(t, h.app, h.sessionID, "peer-host", "peer-job-1", "argv")
	pt2ReserveLiveRoot(t, h.app, h.sessionID, f6HostID(t, h.app), "own-job-1", "shell")

	runCtx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
	defer cancel()
	var out syncBuffer
	_, _ = h.app.RunNonInteractiveWithResult(runCtx, &out, "do it", RunOverrides{Origin: message.OriginCLI}, true, RunModeJSON, h.sessionID, false)

	got := stderr.String()
	require.Equal(t, 1, heartbeatLines(got), "one heartbeat line in this short wait: %s", got)
	// The heartbeat shows the durable task kind of the sole task child
	// (production batchLeafKind: bash->shell, run_command->argv) -- the exact
	// legacy tool name is not retained in batch facts, the kind label and the
	// foreign PID are.
	require.Contains(t, got, `shell "own-job-1" on this process`)
	require.Contains(t, got, `argv "peer-job-1" on host peer-host (PID 4242, alive)`)
}

// The stderr line for debt no automatic turn is allowed for names the REAL
// reason the policy gave (a released delegation child here), not a fixed
// "background-shell completion" wording.
//
// Revert-check: printing a fixed reason (the old text) instead of
// state.Reason turns the first assertion red.
func TestNextStep_DeferredLineNamesTheRealReason(t *testing.T) {
	var out syncBuffer
	l := nextStepLoop(&scriptedScopeSource{script: []scopeAnswer{
		{state: agent.CLIScopeState{Drain: agent.DrainDeferred, Reason: "released delegation child"}},
	}})
	l.stderr = &out
	step, _, err := l.nextStep()
	require.NoError(t, err)
	require.Equal(t, stepExit, step)
	require.Contains(t, out.String(), "released delegation child")
	require.NotContains(t, out.String(), "background-shell")
}

// A run that waits on a background job never waits forever (#461): the job's
// limit ends it and the model gets the next turn, and a cancel that interrupts
// the wait ends the run at once.
func TestRunLoopWaitOnABackgroundJobEnds(t *testing.T) {
	rootRE := regexp.MustCompile(`batch root ([0-9a-f-]{36})`)
	run := func(t *testing.T, onWait func(*loopHarness)) (h *loopHarness, lastSeen string, res *RunResult, err error) {
		var last atomic.Value
		last.Store("")
		h = newLoopHarness(t, func(h *loopHarness, w http.ResponseWriter, body []byte, _ bool, n int) {
			_, lastUser, lastTool := lastTurnParts(body)
			switch n {
			case 1:
				admissionWriteSSE(w, []string{admissionSSEToolCall("j", "call_job", "bash", `{"command":"while true; do sleep 1; done","run_in_background":true,"description":"job"}`), admissionSSEStop("j", "tool_calls")})
			case 2:
				var root, node string
				if m := rootRE.FindStringSubmatch(lastTool); m != nil {
					root = m[1]
				}
				if err := h.app.DB().QueryRowContext(context.Background(), `SELECT node_id FROM batch_nodes WHERE root_id = ? AND kind = 'task'`, root).Scan(&node); err != nil {
					h.t.Errorf("find the job's node: %v", err)
				}
				onWait(h)
				admissionWriteSSE(w, []string{admissionSSEToolCall("o", "call_wait", "batch_output", `{"root_id":"`+root+`","node_id":"`+node+`","cursor":0}`), admissionSSEStop("o", "tool_calls")})
			default:
				last.Store(lastUser)
				loopText(w, "a", "done", 11, 3)
			}
		})
		res, _, err = h.run(loopCtx(t), RunOverrides{BackgroundJobDefaultTimeout: 4 * time.Second})
		return h, last.Load().(string), res, err
	}

	t.Run("the job limit gives the model a turn", func(t *testing.T) {
		h, lastSeen, res, err := run(t, func(*loopHarness) {})
		require.NoError(t, err)
		require.Equal(t, "end_turn", res.ExitReason)
		require.EqualValues(t, 4, h.requests.Load(), "launch, wait, first answer, the turn about the stopped job")
		require.Contains(t, lastSeen, "background job wall-clock timeout")
	})
	t.Run("a cancel during the wait ends the run", func(t *testing.T) {
		h, _, res, err := run(t, func(h *loopHarness) {
			time.AfterFunc(500*time.Millisecond, func() { h.app.AgentCoordinator.Cancel(h.sessionID) })
		})
		require.Error(t, err)
		require.Equal(t, "canceled", res.ExitReason)
		require.EqualValues(t, 2, h.requests.Load(), "no turn after the cancel")
	})
}
