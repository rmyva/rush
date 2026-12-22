package app

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/kit/fs/filelock"
	"github.com/PHPCraftdream/rush/internal/session"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	sessionwake "github.com/PHPCraftdream/rush/internal/session/state/sessionwake"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The any variant must cancel its max_wait just like the existing all test.
// Complete only after the await turn returns, so schedule creation wins without
// a wall-clock sleep or a goroutine that can outlive the test.
func TestRunLoop_AwaitTasksMaxWaitAny_TaskFinishesFirst_ScheduleCancelled(t *testing.T) {
	defer agent.SetDrainPacingForTest(100*time.Millisecond, 50*time.Millisecond, 0)()
	h := newLoopHarness(t, func(_ *loopHarness, w http.ResponseWriter, _ []byte, _ bool, n int) {
		switch n {
		case 1:
			admissionWriteSSE(w, []string{
				admissionSSEToolCall("aw", "call_aw", "await_tasks", `{"until":"any","max_wait_seconds":60}`),
				admissionSSEStop("aw", "tool_calls"),
			})
		default:
			loopText(w, "f", "final", 11, 3)
		}
	})
	ctx, cancel := context.WithTimeout(loopCtx(t), 10*time.Second)
	defer cancel()
	child, err := h.app.Sessions.Create(ctx, "child-1")
	require.NoError(t, err)
	claimDelegation(t, ctx, h.app, h.sessionID, "deleg-1", child.ID)
	h.afterFirstTurn(func() {
		rows, err := h.app.WakeScheduleStore().ListSchedules(context.Background(), h.sessionID)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Equal(t, "active", rows[0].State)
		completeDelegation(t, context.Background(), h.app, h.sessionID, "deleg-1", "done-fast", true)
	})

	start := time.Now()
	res, _, runErr := h.run(ctx, RunOverrides{})

	assert.NoError(t, runErr)
	assert.NoError(t, ctx.Err(), "the task finishing first must free the run immediately")
	assert.Less(t, time.Since(start), 8*time.Second,
		"the cancelled max_wait schedule must not hold the run open")
	require.NotNil(t, res)
	assert.Equal(t, "end_turn", res.ExitReason)
	assert.False(t, cliScopeOf(t, h.app, h.sessionID).OnceWakeOpen, "no once schedule is left open")
	rows, err := h.app.WakeScheduleStore().ListSchedules(context.Background(), h.sessionID)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.Equal(t, "cancelled", rows[0].State, "the max_wait schedule is cancelled by the clear")
	assert.NotContains(t, strings.Join(res.Warnings, "\n"), "max_wait timer(s) cancelled",
		"the Drain launch cancels the timer, not the close-time sweep")
	assert.EqualValues(t, 2, h.requests.Load(), "the await turn and the completion drain only")
}

// A durable timer from a previous process has no arbiter entry to clear.
// Preseed before the invocation to exercise the run-start maintenance sweep,
// not the current process's AwaitTasks path. The two-hour deadline never fires.
func TestRunLoop_AwaitTasksMaxWaitRestart_OrphanScheduleCancelled(t *testing.T) {
	h := newLoopHarness(t, func(_ *loopHarness, w http.ResponseWriter, _ []byte, _ bool, _ int) {
		loopText(w, "f", "final", 11, 3)
	})
	ctx, cancel := context.WithTimeout(loopCtx(t), 10*time.Second)
	defer cancel()
	now := time.Now()
	row, err := h.app.WakeScheduleStore().CreateSchedule(ctx, sessionwake.CreateWakeScheduleParams{
		Owner: h.sessionID, Kind: sessionwake.WakeKindOnce,
		Message: "await_tasks max_wait elapsed: 1 task(s) may still be running: agent/deleg-old",
		RunAt:   now.Add(2 * time.Hour),
	}, now)
	require.NoError(t, err)
	require.Equal(t, "active", row.State)
	state := cliScopeOf(t, h.app, h.sessionID)
	require.False(t, state.WorkOpen, "a max_wait timer alone is not open work")
	h.afterFirstTurn(func() {
		require.Equal(t, "cancelled", wakeScheduleState(t, h.app, row.ID), "the run-start sweep cancels the orphan")
	})
	if n, ok := h.app.AgentCoordinator.(interface{ WakeSchedulerNotify() }); ok {
		n.WakeSchedulerNotify()
	}

	start := time.Now()
	res, _, runErr := h.run(ctx, RunOverrides{})

	assert.NoError(t, runErr)
	assert.NoError(t, ctx.Err(), "a restarted run must not wait on an orphan max_wait timer")
	assert.Less(t, time.Since(start), 8*time.Second, "the provider final must exit promptly")
	require.NotNil(t, res)
	assert.Equal(t, "end_turn", res.ExitReason)
	assert.Equal(t, "final", res.FinalText)
	assert.EqualValues(t, 1, h.requests.Load(), "no timer reaction is needed")
}

// Model-owned once schedules still hold the run after startup cleanup.
func TestRunLoop_AwaitTasksMaxWaitModelOnceStillHolds(t *testing.T) {
	h := newLoopHarness(t, func(_ *loopHarness, w http.ResponseWriter, _ []byte, _ bool, _ int) {
		loopText(w, "f", "final", 11, 3)
	})
	now := time.Now()
	row, err := h.app.WakeScheduleStore().CreateSchedule(t.Context(), sessionwake.CreateWakeScheduleParams{
		Owner: h.sessionID, Kind: sessionwake.WakeKindOnce, Message: "model-owned reminder",
		RunAt: now.Add(2 * time.Hour),
	}, now)
	require.NoError(t, err)
	h.afterFirstTurn(func() {
		require.True(t, cliScopeOf(t, h.app, h.sessionID).OnceWakeOpen)
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	res, _, runErr := h.run(ctx, RunOverrides{})
	require.ErrorIs(t, runErr, context.DeadlineExceeded)
	require.NotNil(t, res)
	require.Equal(t, "canceled", res.ExitReason)
	require.Equal(t, "active", wakeScheduleState(t, h.app, row.ID))
	require.EqualValues(t, 1, h.requests.Load())
}

// Start cleanup uses the resolved owner for --last and new invocations too.
func TestRunLoop_AwaitTasksMaxWaitStartSessionResolution(t *testing.T) {
	for _, mode := range []string{"last", "new"} {
		t.Run(mode, func(t *testing.T) {
			h := newLoopHarness(t, func(_ *loopHarness, w http.ResponseWriter, _ []byte, _ bool, _ int) {
				loopText(w, "f", "final", 11, 3)
			})
			now := time.Now()
			row, err := h.app.WakeScheduleStore().CreateSchedule(t.Context(), sessionwake.CreateWakeScheduleParams{
				Owner: h.sessionID, Kind: sessionwake.WakeKindOnce, Message: sessionwake.AwaitTasksMaxWaitPrefix + " old",
				RunAt: now.Add(2 * time.Hour),
			}, now)
			require.NoError(t, err)
			want := "active"
			if mode == "last" {
				want = "cancelled"
			}
			// Read before the loop's close, which cancels leftovers too.
			h.afterFirstTurn(func() {
				require.Equal(t, want, wakeScheduleState(t, h.app, row.ID), "run-start sweep")
			})
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			var out syncBuffer
			res, err := h.app.RunNonInteractiveWithResult(ctx, &out, "do it",
				RunOverrides{Origin: message.OriginCLI}, true, RunModeJSON, "", mode == "last")
			require.NoError(t, err)
			require.NotNil(t, res)
			require.Equal(t, "end_turn", res.ExitReason)
			if mode == "last" {
				require.Equal(t, h.sessionID, res.SessionID)
				require.Equal(t, "cancelled", wakeScheduleState(t, h.app, row.ID))
			} else {
				require.NotEqual(t, h.sessionID, res.SessionID)
				require.Equal(t, "active", wakeScheduleState(t, h.app, row.ID))
			}
			if mode == "last" {
				require.EqualValues(t, 1, h.requests.Load())
			} else {
				// A fresh session also requests its generated title.
				require.EqualValues(t, 2, h.requests.Load())
			}
		})
	}
}

// #461: the child's host dies while the parent sleeps. The run's own scope
// check settles the lost root and owes the model one turn that tells it so.
// Another process's maintenance may settle it first: that leaves no live work
// and no wake debt, so no Drain ever cancels the max_wait timer. Neither may
// hold the run until max_wait. The seeded rows stand in for the delegation
// executor.
func TestRunLoop_AwaitTasksMaxWait_ChildHostLostReleasesRun(t *testing.T) {
	for _, tc := range []struct {
		name        string
		maintenance bool
		requests    int32
	}{
		{"settled by the scope check", false, 2},
		{"settled by maintenance", true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newLoopHarness(t, func(_ *loopHarness, w http.ResponseWriter, _ []byte, _ bool, n int) {
				switch n {
				case 1:
					admissionWriteSSE(w, []string{
						admissionSSEToolCall("aw", "call_aw", "await_tasks", `{"until":"all","max_wait_seconds":3600}`),
						admissionSSEStop("aw", "tool_calls"),
					})
				default:
					loopText(w, "x", "the child was lost", 11, 3)
				}
			})
			ctx, cancel := context.WithTimeout(loopCtx(t), 20*time.Second)
			defer cancel()
			const host = "t461-child-host"
			lock, err := filelock.TryAcquireFileLock(sessionhosts.HostLockPath(h.dataDir, host))
			require.NoError(t, err)
			die := sync.OnceValue(lock.Release)
			t.Cleanup(func() { _ = die() })
			root, _ := pt2ReserveLiveRoot(t, h.app, h.sessionID, host, "deleg-lost", "agent")
			_, err = session.NewBatchStore(h.app.DB()).BatchAnnounceStarted(ctx, h.app.Messages, h.sessionID, root,
				message.CreateMessageParams{
					Role: message.User, Parts: []message.ContentPart{message.TextContent{Text: "started"}},
					BackgroundJobNotice: true,
				})
			require.NoError(t, err)
			h.afterFirstTurn(func() {
				rows, err := h.app.WakeScheduleStore().ListSchedules(context.Background(), h.sessionID)
				require.NoError(t, err)
				require.Len(t, rows, 1, "await_tasks saw the live child and armed max_wait")
				require.Equal(t, "active", rows[0].State)
				require.NoError(t, die())
				if tc.maintenance {
					out, err := session.NewBatchStore(h.app.DB()).BatchRecoverDeadHost(context.Background(), host,
						session.BatchSharedHostProbe(h.dataDir))
					require.NoError(t, err)
					require.Positive(t, out.Interrupted)
				}
			})

			res, _, runErr := h.run(ctx, RunOverrides{})

			require.NoError(t, runErr, "the run must not wait out max_wait for work that is gone")
			require.NotNil(t, res)
			require.Equal(t, "end_turn", res.ExitReason)
			require.EqualValues(t, tc.requests, h.requests.Load())
			rows, err := h.app.WakeScheduleStore().ListSchedules(context.Background(), h.sessionID)
			require.NoError(t, err)
			require.Len(t, rows, 1)
			require.Equal(t, "cancelled", rows[0].State, "no timer is left for a later host to fire")
			if tc.maintenance {
				require.Contains(t, strings.Join(res.Warnings, "\n"), "max_wait timer(s) cancelled")
			} else {
				require.Equal(t, "the child was lost", res.FinalText)
			}
		})
	}
}

// The child finished but its notice can never be loaded: the launch gate
// allows three turn-less Drains, then the run exits and keeps the notice.
// Revert-check: not counting a turn-less Drain that left debt behind (the
// PaceFreeNoTurn case) relaunches until the deadline.
func TestRunLoop_AwaitTasksMaxWait_UnloadableNoticeExitsStuck(t *testing.T) {
	defer agent.SetDrainPacingForTest(100*time.Millisecond, 0, 0)()
	h := newLoopHarness(t, func(_ *loopHarness, w http.ResponseWriter, _ []byte, _ bool, n int) {
		switch n {
		case 1:
			admissionWriteSSE(w, []string{
				admissionSSEToolCall("aw", "call_aw", "await_tasks", `{"until":"all","max_wait_seconds":3600}`),
				admissionSSEStop("aw", "tool_calls"),
			})
		default:
			loopText(w, "x", "unexpected", 1, 1)
		}
	})
	ctx, cancel := context.WithTimeout(loopCtx(t), 30*time.Second)
	defer cancel()
	child, err := h.app.Sessions.Create(ctx, "child-1")
	require.NoError(t, err)
	claimDelegation(t, ctx, h.app, h.sessionID, "deleg-1", child.ID)
	_, err = h.app.DB().ExecContext(ctx, `CREATE TRIGGER fx_block_batch_pull BEFORE UPDATE OF delivery ON batch_nodes
		WHEN NEW.delivery = 'done' BEGIN SELECT RAISE(ABORT, 'fx: pull blocked'); END`)
	require.NoError(t, err)
	h.afterFirstTurn(func() {
		completeDelegation(t, context.Background(), h.app, h.sessionID, "deleg-1", "done", true)
	})

	res, _, runErr := h.run(ctx, RunOverrides{})

	require.ErrorContains(t, runErr, "a notice could not be reacted to")
	require.NoError(t, ctx.Err(), "the loop gives up on its own")
	require.NotNil(t, res)
	require.Equal(t, "error", res.ExitReason)
	require.EqualValues(t, 1, h.requests.Load(), "no provider turn without the notice")
	require.True(t, h.debtOpen(), "the notice stays for a later run")
}
