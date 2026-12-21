package app

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/app/apprun"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/sync/pubsub"
	"github.com/PHPCraftdream/rush/internal/kit/sys/machinelock"
	runq "github.com/PHPCraftdream/rush/internal/session/run/sessionrun"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

type shutdownPumpCoordinator struct {
	broker   *pubsub.Broker[any]
	entered  chan struct{}
	terminal chan struct{}
	finished chan struct{}
	release  <-chan struct{}
}

func (c *shutdownPumpCoordinator) Run(ctx context.Context, _ coresession.SessionAgentCallData) (*any, error) {
	close(c.entered)
	<-ctx.Done()
	c.broker.Publish(pubsub.CreatedEvent, "pump terminal event")
	close(c.terminal)
	if c.release != nil {
		<-c.release
	}
	close(c.finished)
	return nil, nil
}

// shutdownDiag keeps a timeline of the shutdown test and prints it only when
// the test failed, so a flake brings its own evidence and a green run is silent.
type shutdownDiag struct {
	mu      sync.Mutex
	start   time.Time
	entries []map[string]any
}

func newShutdownDiag(t *testing.T) *shutdownDiag {
	d := &shutdownDiag{start: time.Now()}
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		d.note("env", map[string]any{"gomaxprocs": runtime.GOMAXPROCS(0), "numcpu": runtime.NumCPU(), "goroutines": runtime.NumGoroutine()})
		d.mu.Lock()
		defer d.mu.Unlock()
		out, _ := json.MarshalIndent(d.entries, "", "  ")
		t.Logf("[failure diagnostics] %s", out)
	})
	return d
}

func (d *shutdownDiag) note(label string, v any) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.entries = append(d.entries, map[string]any{"at_ms": time.Since(d.start).Milliseconds(), "label": label, "value": v})
}

// TestAppShutdown_PumpStopPrecedesBrokerEOF proves both shutdown paths leave
// App brokers open for the pump's bounded Stop window. The coordinator emits
// its terminal event only after Stop cancels the worker context, so closing a
// broker first would make the event disappear.
func TestAppShutdown_PumpStopPrecedesBrokerEOF(t *testing.T) {
	for _, test := range []struct {
		name   string
		forced bool
	}{
		{name: "graceful"},
		{name: "forced", forced: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			isolateAppNewTestEnv(t)

			dataDir := t.TempDir()
			store, err := config.Init(dataDir, dataDir, false)
			require.NoError(t, err)
			conn, err := db.Connect(context.Background(), dataDir)
			require.NoError(t, err)
			application, err := New(context.Background(), conn, store, SkipAgentSetup())
			require.NoError(t, err)
			t.Cleanup(application.Shutdown)

			events := application.Events(context.Background())
			release := make(chan struct{})
			coordinator := &shutdownPumpCoordinator{
				broker:   application.events,
				entered:  make(chan struct{}),
				terminal: make(chan struct{}),
				finished: make(chan struct{}),
				release:  release,
			}
			if !test.forced {
				close(release)
			}
			pumpConfig := runq.RunQueuePumpConfig{
				Sessions:    application.Sessions,
				Coordinator: coordinator,
				TestTick:    func() time.Duration { return time.Millisecond },
			}
			diag := newShutdownDiag(t)
			var stopGrace atomic.Int64
			stopGrace.Store(int64(time.Millisecond))
			if test.forced {
				// Only the FIRST Stop of the forced variant waits out a short grace; the
				// graceful one keeps the production grace, and the join Stop below gets a
				// long one (a loaded runner needs more than 1 ms to finish the worker).
				pumpConfig.TestStopGrace = func() time.Duration {
					grace := time.Duration(stopGrace.Load())
					diag.note("stop_grace_read", grace.String())
					return grace
				}
			}
			pump := runq.NewRunQueuePump(pumpConfig)
			application.RunQueuePump = pump
			pump.Start()

			sess, err := application.Sessions.Create(context.Background(), "shutdown-order")
			require.NoError(t, err)
			callData, err := json.Marshal(map[string]any{
				"SessionID": sess.ID,
				"Prompt":    "shutdown-order",
			})
			require.NoError(t, err)
			require.NoError(t, application.Sessions.EnqueueRunQueueEntry(
				context.Background(), "shutdown-order", sess.ID, callData))

			select {
			case <-coordinator.entered:
			case <-time.After(3 * time.Second):
				t.Fatal("pump did not start the test call")
			}

			shutdownStart := time.Now()
			result := application.ShutdownWithResult()
			diag.note("shutdown", map[string]any{"ms": time.Since(shutdownStart).Milliseconds(), "forced": result.Forced})
			require.Equal(t, test.forced, result.Forced)

			select {
			case event, ok := <-events:
				require.True(t, ok, "terminal event must arrive before broker EOF")
				require.Equal(t, "pump terminal event", event.Payload)
			case <-time.After(time.Second):
				t.Fatal("pump terminal event was lost before broker EOF")
			}
			requireClosed(t, events)

			if test.forced {
				releasedAt := time.Now()
				close(release)
				select {
				case <-coordinator.finished:
					diag.note("worker_finished_after_release_ms", time.Since(releasedAt).Milliseconds())
				case <-time.After(time.Second):
					t.Fatal("forced pump worker did not finish after release")
				}
				// Join the worker before forcibly reclaiming the pooled DB handle.
				// The first Stop returned forced while this worker was intentionally
				// blocked; the second Stop is now a bounded, already-unblocked join.
				stopGrace.Store(int64(10 * time.Second))
				joinStart := time.Now()
				joinForced := pump.Stop()
				diag.note("join_stop", map[string]any{"ms": time.Since(joinStart).Milliseconds(), "forced": joinForced})
				require.False(t, joinForced)
				require.NoError(t, db.ReleaseAll(dataDir))
			}
		})
	}
}

// ---- Fork patch (verify): verifyCloseStep end-state classification ----
//
// These run the real verifyCloseStep of the CLI loop against the loop
// harness (real sessions DB, real machinelock, real shell). Every test
// isolates the machinelock directory (TMP/TEMP/TMPDIR, like the
// machinelock package's own tests) and uses a unique lock name, so no test
// ever contends for the machine's real "verify" lock.

func verifyLockEnv(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	t.Setenv("TMP", dir)
	t.Setenv("TEMP", dir)
}

func uniqueVerifyLockName(t *testing.T) string {
	t.Helper()
	name := fmt.Sprintf("verify-closestep-%s-%d-%d", t.Name(), time.Now().UnixNano(), rand.Int63())
	return strings.ReplaceAll(name, "/", "-")
}

// newVerifyLoop builds a CLI loop whose close phase is armed for verify:
// a clean end_turn envelope, verify eligibility, and the given config.
func newVerifyLoop(t *testing.T, ctx context.Context, cfg apprun.VerifyConfig) (*cliLoop, *bytes.Buffer, *loopHarness) {
	t.Helper()
	h := newLoopHarness(t, func(_ *loopHarness, w http.ResponseWriter, _ []byte, _ bool, _ int) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, `data: {"id":"c1","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"role":"assistant","content":"answer"},"finish_reason":null}]}`+"\n\n")
	})
	out := &bytes.Buffer{}
	l := &cliLoop{
		env: h.app.runEnv(), host: h.app.loopHost(), ctx: ctx, output: out, mode: RunModeJSON,
		sessionID: h.sessionID, lastBuffered: &bytes.Buffer{},
		final:          &RunResult{SessionID: h.sessionID, ExitReason: "end_turn"},
		verifyEligible: true,
	}
	l.overrides.Verify = &cfg
	return l, out, h
}

// releaseVerifyLoop tears the harness app down inside the test body (before
// the temp dirs' own cleanup runs) and releases the pooled DB handles the
// forced batch shutdown leaves pinned.
func releaseVerifyLoop(t *testing.T, h *loopHarness) {
	t.Helper()
	h.app.Shutdown()
	_ = db.ReleaseAll(h.dataDir)
}

// The lock wait was cancelled: the run must end canceled (never the old
// warning + clean end_turn exit), with the interrupted round in the envelope.
func TestVerifyCloseStepCancelDuringLockWait(t *testing.T) {
	verifyLockEnv(t)
	name := uniqueVerifyLockName(t)
	held, err := machinelock.Acquire(context.Background(), name, machinelock.Record{PID: os.Getpid()}, time.Second)
	require.NoError(t, err)
	defer held.Release()
	l, _, h := newVerifyLoop(t, context.Background(), apprun.VerifyConfig{Command: "exit 0", Lock: name})
	defer releaseVerifyLoop(t, h)
	// Arm the cancel only after the loop exists: building it can outlast the
	// delay on a loaded machine and the context would be dead on entry.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	l.ctx = ctx
	time.AfterFunc(400*time.Millisecond, cancel)
	res, stopped := l.verifyCloseStep()
	require.False(t, stopped, "a cancelled lock wait must end the run, not fall through to a clean exit")
	require.Equal(t, "canceled", l.final.ExitReason)
	require.Error(t, res.err)
	require.NotEmpty(t, l.verifyRoundsAll, "the interrupted round must be kept in the envelope")
	require.Equal(t, -1, l.verifyRoundsAll[0].RC)
}

// The verify command itself was cancelled mid-round: same contract.
func TestVerifyCloseStepCancelDuringCommand(t *testing.T) {
	verifyLockEnv(t)
	l, _, h := newVerifyLoop(t, context.Background(), apprun.VerifyConfig{Command: "sleep 30", Lock: uniqueVerifyLockName(t)})
	defer releaseVerifyLoop(t, h)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	l.ctx = ctx
	time.AfterFunc(400*time.Millisecond, cancel)
	res, stopped := l.verifyCloseStep()
	require.False(t, stopped, "a cancelled verify round must end the run, not fall through to a clean exit")
	require.Equal(t, "canceled", l.final.ExitReason)
	require.Error(t, res.err)
	require.NotEmpty(t, l.verifyRoundsAll, "the interrupted round must be kept in the envelope")
	require.NotZero(t, l.verifyRoundsAll[0].Round)
}

// The owned --timeout deadline expired during the round: the run must end
// with the SAME timeout classification a between-turns deadline produces
// (exit_reason timeout, *RunTimeoutError, the watchdog message).
func TestVerifyCloseStepTimeoutDeadlineDuringCommand(t *testing.T) {
	verifyLockEnv(t)
	l, _, h := newVerifyLoop(t, context.Background(), apprun.VerifyConfig{Command: "sleep 30", Lock: uniqueVerifyLockName(t)})
	defer releaseVerifyLoop(t, h)
	cause := &agent.RunTimeoutCause{Duration: 400 * time.Millisecond, Source: "--timeout"}
	ctx, cancel := context.WithTimeoutCause(context.Background(), 400*time.Millisecond, cause)
	defer cancel()
	l.ctx = ctx
	res, stopped := l.verifyCloseStep()
	require.False(t, stopped, "an expired run deadline must end the run, not fall through to a clean exit")
	require.Equal(t, "timeout", l.final.ExitReason)
	var timeoutErr *RunTimeoutError
	require.ErrorAs(t, res.err, &timeoutErr)
	require.ErrorContains(t, res.err, "run timeout 400ms exceeded (source: --timeout")
	require.Equal(t, res.err.Error(), l.final.Error)
	require.NotEmpty(t, l.verifyRoundsAll, "the interrupted round must be kept in the envelope")
}

// A lock that could not be acquired within the (shortened) wait is
// fail-closed: exit_reason verify_failed, non-zero exit, the reason in the
// verify entry — never the old warning-plus-exit-0.
func TestVerifyCloseStepLockFailureFailsClosed(t *testing.T) {
	verifyLockEnv(t)
	name := uniqueVerifyLockName(t)
	held, err := machinelock.Acquire(context.Background(), name, machinelock.Record{PID: os.Getpid()}, time.Second)
	require.NoError(t, err)
	defer held.Release()
	l, _, h := newVerifyLoop(t, context.Background(), apprun.VerifyConfig{
		Command: "exit 0", Lock: name, LockWait: 400 * time.Millisecond,
	})
	defer releaseVerifyLoop(t, h)
	res, stopped := l.verifyCloseStep()
	require.False(t, stopped, "an unacquirable lock must end the run, not fall through to a clean exit")
	require.Equal(t, "verify_failed", l.final.ExitReason)
	require.ErrorContains(t, res.err, "verify command failed")
	require.ErrorContains(t, res.err, name)
	require.Len(t, l.verifyRoundsAll, 1)
	require.Equal(t, -1, l.verifyRoundsAll[0].RC)
	require.Contains(t, l.verifyRoundsAll[0].Tail, "lock", "the verify entry tail must say why the lock was not acquired")
	require.Len(t, l.final.Verify, 1)
}

// An operator stop recorded between rounds is honored before the round's
// outcome is decided — including before a passing round returns success.
func TestVerifyCloseStepStopBetweenRounds(t *testing.T) {
	verifyLockEnv(t)
	h := newLoopHarness(t, func(_ *loopHarness, w http.ResponseWriter, _ []byte, _ bool, _ int) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, `data: {"id":"c1","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"role":"assistant","content":"answer"},"finish_reason":null}]}`+"\n\n")
	})
	require.NoError(t, h.app.Sessions.RequestCancel(context.Background(), h.sessionID))
	out := &bytes.Buffer{}
	l := &cliLoop{
		env: h.app.runEnv(), host: h.app.loopHost(), ctx: context.Background(), output: out, mode: RunModeJSON,
		sessionID: h.sessionID, lastBuffered: &bytes.Buffer{},
		final:          &RunResult{SessionID: h.sessionID, ExitReason: "end_turn"},
		verifyEligible: true,
	}
	l.overrides.Verify = &apprun.VerifyConfig{Command: "exit 0", Lock: uniqueVerifyLockName(t)}
	defer releaseVerifyLoop(t, h)
	res, stopped := l.verifyCloseStep()
	require.False(t, stopped, "a pending operator stop must end the run even on a passing round")
	require.Equal(t, "canceled", l.final.ExitReason)
	require.Error(t, res.err)
}
