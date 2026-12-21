package shellbg

import (
	"context"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/shell"
	"github.com/PHPCraftdream/rush/internal/kit/sys/shell/shpolicy"
	"github.com/stretchr/testify/require"
)

func TestBackgroundShellManager_Start(t *testing.T) {
	t.Skip("Skipping this until I figure out why its flaky")
	t.Parallel()

	ctx := t.Context()
	workingDir := t.TempDir()
	manager := newBackgroundShellManager()

	bgShell, err := manager.Start(ctx, workingDir, nil, "echo 'hello world'", "")
	if err != nil {
		t.Fatalf("failed to start background shell: %v", err)
	}

	if bgShell.ID == "" {
		t.Error("expected shell ID to be non-empty")
	}

	// Wait for the command to complete
	bgShell.Wait()

	stdout, stderr, done, err := bgShell.GetOutput()
	if !done {
		t.Error("expected shell to be done")
	}

	if err != nil {
		t.Errorf("expected no error, got: %v", err)
	}

	if !strings.Contains(stdout, "hello world") {
		t.Errorf("expected stdout to contain 'hello world', got: %s", stdout)
	}

	if stderr != "" {
		t.Errorf("expected empty stderr, got: %s", stderr)
	}
}

func TestBackgroundShellManager_Get(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	workingDir := t.TempDir()
	manager := newBackgroundShellManager()

	bgShell, err := manager.Start(ctx, workingDir, nil, "echo 'test'", "")
	if err != nil {
		t.Fatalf("failed to start background shell: %v", err)
	}

	// Retrieve the shell
	retrieved, ok := manager.Get(bgShell.ID)
	if !ok {
		t.Error("expected to find the background shell")
	}

	if retrieved.ID != bgShell.ID {
		t.Errorf("expected shell ID %s, got %s", bgShell.ID, retrieved.ID)
	}

	// Clean up
	_ = manager.Kill(t.Context(), bgShell.ID)
}

func TestBackgroundShellManager_Kill(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	workingDir := t.TempDir()
	manager := newBackgroundShellManager()

	// Start a long-running command
	bgShell, err := manager.Start(ctx, workingDir, nil, "sleep 10", "")
	if err != nil {
		t.Fatalf("failed to start background shell: %v", err)
	}

	// Kill it
	err = manager.Kill(t.Context(), bgShell.ID)
	if err != nil {
		t.Errorf("failed to kill background shell: %v", err)
	}

	// Verify it's no longer in the manager
	_, ok := manager.Get(bgShell.ID)
	if ok {
		t.Error("expected shell to be removed after kill")
	}

	// Verify the shell is done
	if !bgShell.IsDone() {
		t.Error("expected shell to be done after kill")
	}
}

func TestBackgroundShellManager_KillNonExistent(t *testing.T) {
	t.Parallel()

	manager := newBackgroundShellManager()

	err := manager.Kill(t.Context(), "non-existent-id")
	if err == nil {
		t.Error("expected error when killing non-existent shell")
	}
}

// TestBackgroundShellManager_Kill_ReturnsOnCtxDone proves Kill honours its
// context argument and returns promptly when the underlying process ignores
// cancellation, instead of blocking forever on <-shell.done. The OLD Kill
// signature took no context and unconditionally blocked on <-shell.done, so
// under this exact scenario it would hang forever — this test fails (times
// out) against the old code and passes against the new code.
//
// Rather than depend on OS-specific signal-trapping behaviour (which the
// sibling KillAll_Timeout test does, and which is unreliable on Windows where
// mvdan/sh kills the subprocess eagerly on context cancel), we inject a
// synthetic BackgroundShell whose done channel NEVER closes and whose cancel
// func is a no-op. This deterministically reproduces the real-world failure
// mode the fix targets: cancel() was called but the process didn't exit.
//
// We can't use synctest here for the same reason KillAll_Timeout can't: it
// trips -race.
func TestBackgroundShellManager_Kill_ReturnsOnCtxDone(t *testing.T) {
	t.Parallel()

	manager := newBackgroundShellManager()

	// Synthetic shell: cancel is a no-op and done never closes, modelling a
	// stuck child process tree that ignores context cancellation (the exact
	// scenario observed with rsbuild dev / node.exe on Windows).
	bgShell := &BackgroundShell{
		ID:        "STUCK",
		done:      make(chan struct{}), // never closed
		cancel:    func() {},           // no-op: cancellation does nothing
		ctx:       context.Background(),
		stdout:    &boundedBuffer{maxBytes: maxStreamBufferBytes},
		stderr:    &boundedBuffer{maxBytes: maxStreamBufferBytes},
		StartTime: time.Now(),
	}
	manager.shells.Set(bgShell.ID, bgShell)

	// Already-expired context so Kill must give up immediately on the
	// ctx.Done() branch of the select.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	start := time.Now()
	err := manager.Kill(ctx, bgShell.ID)
	elapsed := time.Since(start)

	// Must return the context error, not nil and not hang.
	require.ErrorIs(t, err, context.Canceled)
	// Must return promptly — the old code would still be blocked here.
	require.Less(t, elapsed, 2*time.Second)

	// Shell must have been removed from the manager regardless.
	_, ok := manager.Get(bgShell.ID)
	require.False(t, ok, "shell should be removed from manager even when Kill gives up waiting")
}

func TestBackgroundShell_IsDone(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	workingDir := t.TempDir()
	manager := newBackgroundShellManager()

	bgShell, err := manager.Start(ctx, workingDir, nil, "echo 'quick'", "")
	if err != nil {
		t.Fatalf("failed to start background shell: %v", err)
	}

	// Wait for the command to complete (Windows is slower to spin up).
	require.Eventually(t, bgShell.IsDone, 5*time.Second, 50*time.Millisecond, "expected shell to be done")

	// Clean up
	_ = manager.Kill(t.Context(), bgShell.ID)
}

func TestBackgroundShell_WithBlockFuncs(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	workingDir := t.TempDir()
	manager := newBackgroundShellManager()

	blockFuncs := []shell.BlockFunc{
		shpolicy.CommandsBlocker([]string{"curl", "wget"}),
	}

	bgShell, err := manager.Start(ctx, workingDir, blockFuncs, "curl example.com", "")
	if err != nil {
		t.Fatalf("failed to start background shell: %v", err)
	}

	// Wait for the command to complete
	bgShell.Wait()

	stdout, stderr, done, execErr := bgShell.GetOutput()
	if !done {
		t.Error("expected shell to be done")
	}

	// The command should have been blocked
	output := stdout + stderr
	if !strings.Contains(output, "not allowed") && execErr == nil {
		t.Errorf("expected command to be blocked, got stdout: %s, stderr: %s, err: %v", stdout, stderr, execErr)
	}

	// Clean up
	_ = manager.Kill(t.Context(), bgShell.ID)
}

func TestBackgroundShellManager_List(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("skipping flacky test on windows")
	}

	t.Parallel()

	ctx := t.Context()
	workingDir := t.TempDir()
	manager := newBackgroundShellManager()

	// Start two shells
	bgShell1, err := manager.Start(ctx, workingDir, nil, "sleep 1", "")
	if err != nil {
		t.Fatalf("failed to start first background shell: %v", err)
	}

	bgShell2, err := manager.Start(ctx, workingDir, nil, "sleep 1", "")
	if err != nil {
		t.Fatalf("failed to start second background shell: %v", err)
	}

	ids := manager.List()

	// Check that both shells are in the list
	found1 := false
	found2 := false
	for _, id := range ids {
		if id == bgShell1.ID {
			found1 = true
		}
		if id == bgShell2.ID {
			found2 = true
		}
	}

	if !found1 {
		t.Errorf("expected to find shell %s in list", bgShell1.ID)
	}
	if !found2 {
		t.Errorf("expected to find shell %s in list", bgShell2.ID)
	}

	// Clean up
	_ = manager.Kill(t.Context(), bgShell1.ID)
	_ = manager.Kill(t.Context(), bgShell2.ID)
}

func TestBackgroundShellManager_KillAll(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	workingDir := t.TempDir()
	manager := newBackgroundShellManager()

	// Start multiple long-running shells
	shell1, err := manager.Start(ctx, workingDir, nil, "sleep 10", "")
	if err != nil {
		t.Fatalf("failed to start shell 1: %v", err)
	}

	shell2, err := manager.Start(ctx, workingDir, nil, "sleep 10", "")
	if err != nil {
		t.Fatalf("failed to start shell 2: %v", err)
	}

	shell3, err := manager.Start(ctx, workingDir, nil, "sleep 10", "")
	if err != nil {
		t.Fatalf("failed to start shell 3: %v", err)
	}

	// Verify shells are running
	if shell1.IsDone() || shell2.IsDone() || shell3.IsDone() {
		t.Error("shells should not be done yet")
	}

	// Kill all shells
	manager.KillAll(t.Context())

	// Verify all shells are done
	if !shell1.IsDone() {
		t.Error("shell1 should be done after KillAll")
	}
	if !shell2.IsDone() {
		t.Error("shell2 should be done after KillAll")
	}
	if !shell3.IsDone() {
		t.Error("shell3 should be done after KillAll")
	}

	// Verify they're removed from the manager
	if _, ok := manager.Get(shell1.ID); ok {
		t.Error("shell1 should be removed from manager")
	}
	if _, ok := manager.Get(shell2.ID); ok {
		t.Error("shell2 should be removed from manager")
	}
	if _, ok := manager.Get(shell3.ID); ok {
		t.Error("shell3 should be removed from manager")
	}

	// Verify list is empty (or doesn't contain our shells)
	ids := manager.List()
	for _, id := range ids {
		if id == shell1.ID || id == shell2.ID || id == shell3.ID {
			t.Errorf("shell %s should not be in list after KillAll", id)
		}
	}
}

func TestBackgroundShellManager_KillAll_Timeout(t *testing.T) {
	t.Parallel()

	// XXX: can't use synctest here - causes --race to trip.

	workingDir := t.TempDir()
	manager := newBackgroundShellManager()

	// Start a shell that traps signals and ignores cancellation.
	_, err := manager.Start(t.Context(), workingDir, nil, "trap '' TERM INT; sleep 60", "")
	require.NoError(t, err)

	// Short timeout to test the timeout path.
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	t.Cleanup(cancel)

	start := time.Now()
	manager.KillAll(ctx)

	elapsed := time.Since(start)

	// Must return promptly after timeout, not hang for 60 seconds.
	require.Less(t, elapsed, 2*time.Second)
}

type manualWatchdogClock struct {
	nanos     atomic.Int64
	ticks     chan time.Time
	started   chan struct{}
	processed chan struct{}
	once      sync.Once
}

func newManualWatchdogClock() *manualWatchdogClock {
	return &manualWatchdogClock{ticks: make(chan time.Time, 1), started: make(chan struct{}), processed: make(chan struct{}, 1)}
}

func (c *manualWatchdogClock) now() time.Time { return time.Unix(0, c.nanos.Load()) }
func (c *manualWatchdogClock) advance(d time.Duration) bool {
	c.nanos.Add(int64(d))
	select {
	case c.ticks <- c.now():
	case <-time.After(3 * time.Second):
		return false
	}
	select {
	case <-c.processed:
		return true
	case <-time.After(3 * time.Second):
		return false
	}
}

func (c *manualWatchdogClock) source() (<-chan time.Time, func()) {
	c.once.Do(func() { close(c.started) })
	return c.ticks, func() {}
}

func advanceWatchdog(t *testing.T, clock *manualWatchdogClock, d time.Duration) {
	t.Helper()
	if !clock.advance(d) {
		t.Fatal("watchdog did not process manual tick")
	}
}

func configureManualWatchdog(manager *BackgroundShellManager, clock *manualWatchdogClock, cpu func(int) (uint64, []int, bool)) {
	manager.SilentStallQuietPeriod = 5 * time.Second
	manager.now = clock.now
	manager.tickSource = clock.source
	manager.tickProcessed = func() { clock.processed <- struct{}{} }
	manager.processAlive = func(int) bool { return true }
	manager.cpuSampler = cpu
	manager.progressSampler = nil
}

func TestSilentStallWatchdogSamplesMultipleRegisteredPIDs(t *testing.T) {
	manager := NewBackgroundShellManager()
	clock := newManualWatchdogClock()
	counts := map[int]int{}
	var countsMu sync.Mutex
	configureManualWatchdog(manager, clock, func(pid int) (uint64, []int, bool) {
		countsMu.Lock()
		defer countsMu.Unlock()
		counts[pid]++
		if pid == 22 {
			return uint64(counts[pid]), []int{pid}, true
		}
		return 0, []int{pid}, true
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	job := &BackgroundShell{ctx: ctx, cancel: cancel, done: done, stdout: newBoundedBuffer(maxStreamBufferBytes), stderr: newBoundedBuffer(maxStreamBufferBytes), processPIDs: &registeredProcessIDs{set: map[int]struct{}{11: {}, 22: {}}}}
	joined := startWatchdog(t, manager, clock, job, done)
	advanceWatchdog(t, clock, time.Second)
	advanceWatchdog(t, clock, 6*time.Second)
	advanceWatchdog(t, clock, 6*time.Second)
	countsMu.Lock()
	count11, count22 := counts[11], counts[22]
	countsMu.Unlock()
	if count11 != 3 || count22 != 3 {
		t.Fatalf("sampler calls: pid 11 = %d, pid 22 = %d; want both sampled on all three ticks", count11, count22)
	}
	if job.IsDone() {
		t.Fatal("job canceled despite increasing CPU activity in PID 22")
	}
	cancel()
	joinWatchdog(t, joined)
}

func TestSilentStallWatchdogResetsWholeWindowAfterInvalidSamples(t *testing.T) {
	manager := NewBackgroundShellManager()
	clock := newManualWatchdogClock()
	var mu sync.Mutex
	samples := []bool{true, false, true, false, true, true, true}
	i := 0
	configureManualWatchdog(manager, clock, func(int) (uint64, []int, bool) {
		mu.Lock()
		defer mu.Unlock()
		valid := samples[i]
		i++
		return 0, []int{11}, valid
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	job := syntheticWatchdogJob(ctx, cancel, done, 11)
	joined := startWatchdog(t, manager, clock, job, done)
	advanceWatchdog(t, clock, time.Second)
	advanceWatchdog(t, clock, time.Second)    // invalid, clears sample baseline and window
	advanceWatchdog(t, clock, time.Second)    // first valid sample starts a new window
	advanceWatchdog(t, clock, time.Second)    // invalid again
	advanceWatchdog(t, clock, 1000*time.Hour) // first valid after error must not kill
	if job.IsDone() {
		t.Fatal("was killed after one valid sample")
	}
	advanceWatchdog(t, clock, 4*time.Second)
	if job.IsDone() {
		t.Fatal("was killed before a full valid quiet interval")
	}
	advanceWatchdog(t, clock, time.Second)
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("not killed after a full valid quiet interval")
	}
	joinWatchdog(t, joined)
}

func TestSilentStallWatchdogNewRegistrationRestartsWindow(t *testing.T) {
	manager := NewBackgroundShellManager()
	clock := newManualWatchdogClock()
	configureManualWatchdog(manager, clock, func(int) (uint64, []int, bool) { return 0, []int{11}, true })
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	job := syntheticWatchdogJob(ctx, cancel, done, 11)
	joined := startWatchdog(t, manager, clock, job, done)
	advanceWatchdog(t, clock, time.Second)
	advanceWatchdog(t, clock, 4*time.Second)
	job.processPIDs.add(22)
	advanceWatchdog(t, clock, 2*time.Second)
	if job.IsDone() {
		t.Fatal("new PID did not reset the quiet window")
	}
	advanceWatchdog(t, clock, 4*time.Second)
	if job.IsDone() {
		t.Fatal("new PID was killed before a full fresh quiet interval")
	}
	advanceWatchdog(t, clock, time.Second)
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("new PID was not killed after a full fresh quiet interval")
	}
	joinWatchdog(t, joined)
}

func TestSilentStallWatchdogDescendantActivityResetsQuietWindow(t *testing.T) {
	manager := NewBackgroundShellManager()
	clock := newManualWatchdogClock()
	var mu sync.Mutex
	samples := [][]int{{11}, {11, 22}, {11}, {11}}
	i := 0
	configureManualWatchdog(manager, clock, func(int) (uint64, []int, bool) {
		mu.Lock()
		defer mu.Unlock()
		pids := samples[i]
		i++
		return 7, pids, true
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	job := syntheticWatchdogJob(ctx, cancel, done, 11)
	joined := startWatchdog(t, manager, clock, job, done)
	advanceWatchdog(t, clock, time.Second)
	advanceWatchdog(t, clock, 4*time.Second) // new sampled descendant at unchanged total CPU
	select {
	case <-ctx.Done():
		t.Fatal("descendant activity resets quiet window: terminated at prior window deadline")
	default:
	}
	advanceWatchdog(t, clock, 4*time.Second)
	select {
	case <-ctx.Done():
		t.Fatal("descendant activity resets quiet window: job terminated before a full subsequent quiet duration")
	default:
	}
	advanceWatchdog(t, clock, time.Second)
	select {
	case <-ctx.Done():
	default:
		t.Fatal("descendant activity resets quiet window: job not terminated after a full subsequent quiet duration")
	}
	joinWatchdog(t, joined)
}

func syntheticWatchdogJob(ctx context.Context, cancel context.CancelFunc, done chan struct{}, pids ...int) *BackgroundShell {
	set := make(map[int]struct{}, len(pids))
	for _, pid := range pids {
		set[pid] = struct{}{}
	}
	return &BackgroundShell{ctx: ctx, cancel: cancel, done: done, stdout: newBoundedBuffer(maxStreamBufferBytes), stderr: newBoundedBuffer(maxStreamBufferBytes), processPIDs: &registeredProcessIDs{set: set}}
}

func startWatchdog(t *testing.T, manager *BackgroundShellManager, clock *manualWatchdogClock, job *BackgroundShell, done <-chan struct{}) <-chan struct{} {
	t.Helper()
	joined := make(chan struct{})
	go func() {
		defer close(joined)
		manager.watchSilentStallClock(job, done, clock.now)
	}()
	select {
	case <-clock.started:
	case <-time.After(3 * time.Second):
		job.cancel()
		t.Fatal("watchdog did not start")
	}
	return joined
}

func joinWatchdog(t *testing.T, joined <-chan struct{}) {
	t.Helper()
	select {
	case <-joined:
	case <-time.After(3 * time.Second):
		t.Fatal("watchdog did not exit")
	}
}

func TestSilentStallWatchdogTerminatesAndNotifies(t *testing.T) {
	manager := NewBackgroundShellManager()
	clock := newManualWatchdogClock()
	registered := make(chan int, 4)
	manager.processRegistered = func(pid int) { registered <- pid }
	configureManualWatchdog(manager, clock, func(int) (uint64, []int, bool) { return 0, []int{11}, true })
	job, err := manager.Start(t.Context(), t.TempDir(), nil, silentChildCommand(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer cleanupWatchdogJob(t, manager, job)
	fired := make(chan struct{})
	var callbackCalls atomic.Int64
	job.OnDone(func() { callbackCalls.Add(1); close(fired) })
	select {
	case <-clock.started:
	case <-time.After(3 * time.Second):
		t.Fatal("watchdog did not start")
	}
	select {
	case <-registered:
	case <-time.After(3 * time.Second):
		t.Fatal("child registration callback did not fire")
	}
	if !clock.advance(time.Second) {
		t.Fatal("watchdog did not process first tick")
	}
	if !clock.advance(5 * time.Second) {
		t.Fatal("watchdog did not process quiet-period tick")
	}
	select {
	case <-job.done:
	case <-time.After(6 * time.Second):
		t.Fatal("silent child did not terminate")
	}
	stdout, stderr, done, err := job.GetOutput()
	if !done || stdout != "" || !strings.Contains(stderr, silentStallReason(5*time.Second)) {
		t.Fatalf("GetOutput = stdout %q stderr %q done %v", stdout, stderr, done)
	}
	if err == nil || !strings.Contains(err.Error(), silentStallReason(5*time.Second)) {
		t.Fatalf("result error = %v, want watchdog reason", err)
	}
	select {
	case <-fired:
	case <-time.After(2 * time.Second):
		t.Fatal("completion callback did not fire")
	}
	if got := callbackCalls.Load(); got != 1 {
		t.Fatalf("completion callback calls = %d, want 1", got)
	}
}

func TestSilentStallWatchdogAllowsActivity(t *testing.T) {
	for _, tc := range []struct {
		name, command string
		cpuSampler    func() func(int) (uint64, []int, bool)
		output        bool
	}{
		{name: "printing", command: printingChildCommand(), cpuSampler: func() func(int) (uint64, []int, bool) {
			return func(int) (uint64, []int, bool) { return 0, []int{11}, true }
		}, output: true},
		{name: "CPU consuming", command: cpuChildCommand(), cpuSampler: func() func(int) (uint64, []int, bool) {
			var value atomic.Uint64
			return func(int) (uint64, []int, bool) { return value.Add(1), []int{11}, true }
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manager := NewBackgroundShellManager()
			clock := newManualWatchdogClock()
			registered := make(chan int, 4)
			manager.processRegistered = func(pid int) { registered <- pid }
			var outputReady chan struct{}
			if tc.output {
				outputReady = make(chan struct{}, 1)
				manager.testOutputWriter = &signalWriter{written: outputReady}
			}
			configureManualWatchdog(manager, clock, tc.cpuSampler())
			job, err := manager.Start(t.Context(), t.TempDir(), nil, tc.command, "")
			if err != nil {
				t.Fatal(err)
			}
			defer cleanupWatchdogJob(t, manager, job)
			select {
			case <-registered:
			case <-time.After(3 * time.Second):
				t.Fatal("child registration callback did not fire")
			}
			if !clock.advance(time.Second) {
				t.Fatal("watchdog did not process baseline tick")
			}
			if tc.output {
				// The watchdog runs on a manual clock, so this wait is the only
				// real-time dependency: PowerShell's cold start on a loaded
				// Windows runner can exceed a second before the first write.
				// End on the evidence (the output signal), not a short deadline.
				select {
				case <-outputReady:
				case <-time.After(30 * time.Second):
					t.Fatal("printing child produced no output")
				}
			}
			if !clock.advance(6 * time.Second) {
				t.Fatal("watchdog did not process activity tick")
			}
			if job.IsDone() {
				t.Fatalf("%s child was terminated", tc.name)
			}
		})
	}
}

func silentChildCommand() string {
	if runtime.GOOS == "windows" {
		return `powershell -NoProfile -Command "Start-Sleep -Seconds 60"`
	}
	return "sleep 60"
}

func printingChildCommand() string {
	if runtime.GOOS == "windows" {
		return `powershell -NoProfile -Command "Write-Output x; Start-Sleep -Seconds 60"`
	}
	return "sh -c 'while true; do echo x; done'"
}

func cpuChildCommand() string {
	if runtime.GOOS == "windows" {
		return `powershell -NoProfile -Command "while ($true) { }"`
	}
	return "yes > /dev/null"
}

type signalWriter struct {
	written chan struct{}
	once    sync.Once
}

func (w *signalWriter) Write(p []byte) (int, error) {
	if len(p) > 0 {
		w.once.Do(func() { w.written <- struct{}{} })
	}
	return len(p), nil
}

func cleanupWatchdogJob(t *testing.T, manager *BackgroundShellManager, job *BackgroundShell) {
	t.Helper()
	if job.IsDone() {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := manager.Kill(ctx, job.ID); err != nil {
		t.Errorf("kill child: %v", err)
	}
}

func TestSilentStallWatchdogRealQuietProcess(t *testing.T) {
	if _, err := exec.LookPath("python"); err != nil {
		t.Skip("python not installed")
	}
	manager := NewBackgroundShellManager()
	manager.SilentStallQuietPeriod = 4 * time.Second
	defer manager.Close(context.Background())

	command := `python -c "import sys; sys.stdin.read()"`
	job, err := manager.Start(t.Context(), t.TempDir(), nil, command, "")
	require.NoError(t, err)
	defer func() { cleanupWatchdogJob(t, manager, job) }()

	select {
	case <-job.done:
		stdout, stderr, done, execErr := job.GetOutput()
		t.Logf("stdin-reading python exited immediately (stdout=%q stderr=%q done=%v err=%v); falling back to time.sleep(60)", stdout, stderr, done, execErr)
		command = `python -c "import time; time.sleep(60)"`
		job, err = manager.Start(t.Context(), t.TempDir(), nil, command, "")
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Logf("using stdin-reading command: %s", command)
	}

	require.Eventually(t, job.IsDone, 30*time.Second, 20*time.Millisecond,
		"silent-stall watchdog did not terminate real quiet process (%s) within 30s", command)
	stdout, stderr, done, execErr := job.GetOutput()
	t.Logf("command=%q stdout=%q stderr=%q done=%v err=%v", command, stdout, stderr, done, execErr)
	require.True(t, done)
	require.Contains(t, stderr, "no output and no CPU", "watchdog reason missing from stderr: %q (err=%v)", stderr, execErr)
}
