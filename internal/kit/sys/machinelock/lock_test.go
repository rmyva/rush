package machinelock

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/stretchr/testify/require"
)

func isolateLockEnv(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	t.Setenv("TMP", dir)
	t.Setenv("TEMP", dir)
}

func TestStaleHolderTakeover(t *testing.T) {
	isolateLockEnv(t)
	name := "dead-holder-" + uniqueSuffix(t)
	base := lockDir(name)
	require.NoError(t, os.MkdirAll(base, 0o755))
	require.NoError(t, writeJSONExclusive(filepath.Join(base, "holder.json"), Record{PID: 99999999, Token: "dead"}))
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	h, err := Acquire(ctx, name, Record{Command: "test"}, time.Second)
	require.NoError(t, err)
	require.NoError(t, h.Release())
}

// A waiter whose process died while queued (a lane killed at its hard timeout)
// must not block the FIFO: the live waiter behind it acquires.
func TestAcquireSkipsDeadWaiterAtHead(t *testing.T) {
	isolateLockEnv(t)
	name := "dead-waiter-" + uniqueSuffix(t)
	base := lockDir(name)
	waitDir := filepath.Join(base, "waiters")
	require.NoError(t, os.MkdirAll(waitDir, 0o755))
	deadPath := filepath.Join(waitDir, fmt.Sprintf("%020d-%010d-%d.json", 1, 99999999, 1))
	require.NoError(t, writeJSONExclusive(deadPath, Waiter{PID: 99999999, Since: time.Now().Add(-time.Hour), Command: "dead waiter fixture"}))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	h, err := Acquire(ctx, name, Record{Command: "live"}, 5*time.Second)
	require.NoError(t, err, "a dead waiter at the head of the queue must not block a live one")
	require.NoError(t, h.Release())
	_, statErr := os.Stat(deadPath)
	require.True(t, os.IsNotExist(statErr), "the dead waiter record must be removed")
}

// A half-written (unreadable) waiter record is treated as alive and kept.
func TestAcquireKeepsUnreadableWaiterRecord(t *testing.T) {
	isolateLockEnv(t)
	name := "partial-waiter-" + uniqueSuffix(t)
	waitDir := filepath.Join(lockDir(name), "waiters")
	require.NoError(t, os.MkdirAll(waitDir, 0o755))
	partial := filepath.Join(waitDir, fmt.Sprintf("%020d-%010d-%d.json", 1, 1, 1))
	require.NoError(t, os.WriteFile(partial, []byte("{"), 0o600))
	first, err := firstWaiter(waitDir)
	require.NoError(t, err)
	require.Equal(t, partial, first)
}

func TestListSkipsDeadWaiter(t *testing.T) {
	isolateLockEnv(t)
	name := "list-dead-waiter-" + uniqueSuffix(t)
	waitDir := filepath.Join(lockDir(name), "waiters")
	require.NoError(t, os.MkdirAll(waitDir, 0o755))
	require.NoError(t, writeJSONExclusive(filepath.Join(waitDir, fmt.Sprintf("%020d-%010d-%d.json", 1, 99999999, 1)), Waiter{PID: 99999999, Since: time.Now(), Command: "dead waiter fixture"}))
	entries, err := List()
	require.NoError(t, err)
	for _, entry := range entries {
		require.Empty(t, entry.Waiters, "dead waiters are not listed")
	}
}

func TestFIFOConcurrentAcquire(t *testing.T) {
	isolateLockEnv(t)
	name := "fifo-" + uniqueSuffix(t)
	first, err := Acquire(context.Background(), name, Record{Command: "first"}, time.Second)
	require.NoError(t, err)
	var mu sync.Mutex
	order := []string{}
	started := make(chan struct{}, 2)
	var wg sync.WaitGroup
	wg.Add(2)
	for _, label := range []string{"second", "third"} {
		label := label
		go func() {
			defer wg.Done()
			started <- struct{}{}
			h, acquireErr := Acquire(context.Background(), name, Record{Command: label}, 10*time.Second)
			if acquireErr != nil {
				t.Errorf("Acquire(%s): %v\n%s", label, acquireErr, lockDirState(name))
				return
			}
			mu.Lock()
			order = append(order, label)
			mu.Unlock()
			time.Sleep(20 * time.Millisecond)
			_ = h.Release()
		}()
		<-started
		time.Sleep(20 * time.Millisecond)
	}
	require.Eventually(t, func() bool {
		entries, _ := List()
		for _, e := range entries {
			if e.Holder != nil && e.Holder.Command == "first" && len(e.Waiters) == 2 {
				return true
			}
		}
		return false
	}, time.Second, 10*time.Millisecond)
	require.NoError(t, first.Release())
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{"second", "third"}, order)
}

func TestRunWithOptionsAfterAcquireErrorReleasesLock(t *testing.T) {
	isolateLockEnv(t)
	name := "after-acquire-error-" + uniqueSuffix(t)
	hookErr := fmt.Errorf("stop requested")
	called := false
	code, err := RunWithOptions(context.Background(), name, Record{Command: "must not run"}, Options{
		Wait: time.Second,
		AfterAcquire: func() error {
			called = true
			return hookErr
		},
	}, testSleepCommand(""), os.Stdout, os.Stderr)
	require.True(t, called)
	require.Equal(t, 1, code)
	require.ErrorIs(t, err, hookErr)

	h, err := Acquire(context.Background(), name, Record{Command: "next holder"}, time.Second)
	require.NoError(t, err, "hook error must release the acquired lock")
	require.NoError(t, h.Release())
}

func TestRunExitCode(t *testing.T) {
	isolateLockEnv(t)
	var argv []string
	if runtime.GOOS == "windows" {
		argv = []string{"cmd", "/c", "exit 3"}
	} else {
		argv = []string{"sh", "-c", "exit 3"}
	}
	code, err := Run(context.Background(), "exit-code-"+uniqueSuffix(t), Record{}, time.Second, time.Second, argv, os.Stdout, os.Stderr)
	require.NoError(t, err)
	require.Equal(t, 3, code)
}

func TestStuckReleaseQuarantinesAndLeavesProcess(t *testing.T) {
	isolateLockEnv(t)
	name := "stuck-release-" + uniqueSuffix(t)
	argv := testSleepCommand("")
	sig := "s" + strings.Map(func(r rune) rune {
		if r >= '0' && r <= '9' || r >= 'A' && r <= 'Z' || r >= 'a' && r <= 'z' {
			return r
		}
		return -1
	}, uniqueSuffix(t))
	if runtime.GOOS == "windows" {
		argv = []string{"cmd", "/c", "waitfor /T 60 " + sig + " >NUL 2>&1"}
	}
	code, err := RunWithOptions(context.Background(), name, Record{Command: "sleep fixture"}, Options{Wait: time.Second, Idle: 250 * time.Millisecond, OnStuck: StuckRelease}, argv, os.Stdout, os.Stderr)
	require.NoError(t, err)
	require.Zero(t, code)
	entries, err := List()
	require.NoError(t, err)
	var quarantined *Record
	for _, entry := range entries {
		if entry.Name != filepath.Base(lockDir(name)) {
			continue
		}
		for i := range entry.Quarantined {
			if quarantined == nil || entry.Quarantined[i].StartedAt.After(quarantined.StartedAt) {
				quarantined = &entry.Quarantined[i]
			}
		}
	}
	require.NotNil(t, quarantined)
	require.True(t, processAlive(quarantined.PID), "release must not terminate the process")
	proc, err := os.FindProcess(quarantined.PID)
	require.NoError(t, err)
	_ = proc.Kill()
}

func TestStuckDefaultLeavesTreeAndRecordsSnapshot(t *testing.T) {
	isolateLockEnv(t)
	name := "stuck-default-" + uniqueSuffix(t)
	ctx, cancel := context.WithTimeout(context.Background(), 1200*time.Millisecond)
	defer cancel()
	argv := testSleepCommand("")
	_, runErr := RunWithOptions(ctx, name, Record{Command: "sleep fixture"}, Options{Wait: time.Second, Idle: 250 * time.Millisecond}, argv, os.Stdout, os.Stderr)
	require.Error(t, runErr)
	var holder Record
	require.Eventually(t, func() bool {
		return readJSON(filepath.Join(lockDir(name), "holder.json"), &holder) == nil && holder.Stuck
	}, time.Second, 20*time.Millisecond)
	require.Contains(t, holder.Snapshot, "Tree")
	require.Contains(t, holder.Snapshot, "checkout")
	require.True(t, processAlive(holder.PID), "default stuck handling must leave the tree running")
	proc, err := os.FindProcess(holder.PID)
	require.NoError(t, err)
	_ = proc.Kill()
	_ = os.Remove(filepath.Join(lockDir(name), "holder.json"))
}

func TestStuckStopGracefulThenForce(t *testing.T) {
	isolateLockEnv(t)
	name := "stuck-stop-force-" + uniqueSuffix(t)
	stderr, err := os.CreateTemp(t.TempDir(), "stderr-*")
	require.NoError(t, err)
	defer stderr.Close()
	argv := []string{"sh", "-c", "sleep 30 & wait"}
	sig := "s" + strings.Map(func(r rune) rune {
		if r >= '0' && r <= '9' || r >= 'A' && r <= 'Z' || r >= 'a' && r <= 'z' {
			return r
		}
		return -1
	}, uniqueSuffix(t))
	if runtime.GOOS == "windows" {
		argv = []string{"cmd", "/c", "waitfor /T 60 " + sig + " >NUL 2>&1"}
	}
	code, runErr := RunWithOptions(context.Background(), name, Record{Command: "stalled process tree"}, Options{Wait: time.Second, Idle: time.Second, Grace: 200 * time.Millisecond, OnStuck: StuckStop, ForceSafe: true}, argv, os.Stdout, stderr)
	require.NoError(t, runErr)
	require.NotEqual(t, 0, code)
	var holder Record
	require.ErrorIs(t, readJSON(filepath.Join(lockDir(name), "holder.json"), &holder), os.ErrNotExist)
}

func TestStuckStopRefusesForceWithoutForceSafe(t *testing.T) {
	isolateLockEnv(t)
	name := "stuck-stop-no-force-" + uniqueSuffix(t)
	stderr, err := os.CreateTemp(t.TempDir(), "stderr-*")
	require.NoError(t, err)
	defer stderr.Close()
	// The Unix fixture ignores SIGTERM (children inherit the ignore), like a Windows console
	// program survives a graceful taskkill: only then does the stuck command outlive the stop.
	argv := []string{"sh", "-c", "trap '' TERM; sleep 30 & wait"}
	sig := "s" + strings.Map(func(r rune) rune {
		if r >= '0' && r <= '9' || r >= 'A' && r <= 'Z' || r >= 'a' && r <= 'z' {
			return r
		}
		return -1
	}, uniqueSuffix(t))
	if runtime.GOOS == "windows" {
		argv = []string{"cmd", "/c", "waitfor /T 60 " + sig + " >NUL 2>&1"}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2500*time.Millisecond)
	defer cancel()
	_, runErr := RunWithOptions(ctx, name, Record{Command: "stalled process tree"}, Options{Wait: time.Second, Idle: time.Second, Grace: 100 * time.Millisecond, OnStuck: StuckStop}, argv, os.Stdout, stderr)
	require.ErrorIs(t, runErr, context.DeadlineExceeded)
	require.NoError(t, stderr.Sync())
	_, err = stderr.Seek(0, 0)
	require.NoError(t, err)
	output, err := os.ReadFile(stderr.Name())
	require.NoError(t, err)
	require.Contains(t, string(output), "Force-kill skipped: command class is not declared --force-safe.")
	var holder Record
	require.NoError(t, readJSON(filepath.Join(lockDir(name), "holder.json"), &holder))
	forceStopPID(holder.PID)
	_ = os.Remove(filepath.Join(lockDir(name), "holder.json"))
}

// This is a real-process-tree smoke test; idle-window reset is proved by idle_test.go.
func TestProgressingTreeNotStuck(t *testing.T) {
	isolateLockEnv(t)
	name := "progressing-tree-" + uniqueSuffix(t)
	progressPath := filepath.Join(os.TempDir(), "rush-progress-"+filepath.Base(t.TempDir()))
	t.Cleanup(func() { _ = os.Remove(progressPath) })
	require.NoError(t, os.WriteFile(progressPath, nil, 0o600))
	// The progressing command is this test binary (fixture below), not an interpreter: a
	// cold Windows PowerShell on a loaded CI runner needed more than the idle window to
	// start, which is a (correct) stuck diagnosis and made this test fail twice.
	t.Setenv("RUSH_MACHINELOCK_PROGRESS_FILE", progressPath)
	argv := []string{os.Args[0], "-test.run=TestMachinelockFixtureProgress$", "-test.timeout=2m"}
	// The test ends the run itself once it has seen the evidence it needs: a fixed run
	// length made the progress count depend on how fast the child started. The safety
	// timer below only turns a run that never makes progress into a failure.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() {
		_, runErr := RunWithOptions(ctx, name, Record{Command: "progressing process tree"}, Options{Wait: time.Second, Idle: 10 * time.Second}, argv, os.Stdout, os.Stderr)
		runDone <- runErr
	}()

	var holderPID int
	t.Cleanup(func() {
		if holderPID != 0 {
			if proc, err := os.FindProcess(holderPID); err == nil {
				_ = proc.Kill()
			}
		}
		_ = os.Remove(filepath.Join(lockDir(name), "holder.json"))
	})
	progressLines := func() int {
		contents, _ := os.ReadFile(progressPath)
		return len(strings.Fields(string(contents)))
	}
	safety := time.NewTimer(90 * time.Second)
	defer safety.Stop()
	falseSamples := 0
	for {
		select {
		case runErr := <-runDone:
			t.Fatalf("the progressing run ended before the test cancelled it: %v (samples %d, progress lines %d)", runErr, falseSamples, progressLines())
		case <-safety.C:
			t.Fatalf("no evidence within 90s: samples %d, progress lines %d", falseSamples, progressLines())
		case <-time.After(250 * time.Millisecond):
			var holder Record
			err := readJSON(filepath.Join(lockDir(name), "holder.json"), &holder)
			if errors.Is(err, os.ErrNotExist) {
				// Not a sample: the record is absent before the lock is taken and again from the
				// release at the end of the run until runDone is signalled.
				continue
			}
			require.NoError(t, err)
			holderPID = holder.PID
			require.False(t, holder.Stuck, "activity should prevent stuck diagnosis")
			falseSamples++
			if falseSamples < 3 || progressLines() < 3 {
				continue
			}
			cancel()
			select {
			case runErr := <-runDone:
				require.ErrorIs(t, runErr, context.Canceled)
			case <-time.After(30 * time.Second):
				t.Fatal("the run did not return after cancellation")
			}
			return
		}
	}
}

// The Unix snapshot is built from portable ps: it lists the live tree and says plainly that
// exit codes of exited children cannot be recovered (a known gap, see the backlog).
func TestStuckSnapshotShowsProcessTreeUnix(t *testing.T) {
	isolateLockEnv(t)
	if runtime.GOOS == "windows" {
		t.Skipf("unix-specific snapshot format")
	}
	name := "stuck-child-exited-" + uniqueSuffix(t)
	ctx, cancel := context.WithTimeout(context.Background(), 1800*time.Millisecond)
	defer cancel()
	argv := []string{"sh", "-c", "(true; exit 0) & sleep 30"}
	_, runErr := RunWithOptions(ctx, name, Record{Command: "parent hangs after child exits"}, Options{Wait: time.Second, Idle: time.Second}, argv, os.Stdout, os.Stderr)
	require.ErrorIs(t, runErr, context.DeadlineExceeded)
	var holder Record
	require.NoError(t, readJSON(filepath.Join(lockDir(name), "holder.json"), &holder))
	require.True(t, holder.Stuck)
	require.Contains(t, holder.Snapshot, "Tree (exit codes are lost once anything is killed")
	require.Contains(t, holder.Snapshot, "sleep 30")
	require.True(t, processAlive(holder.PID), "default stuck handling must leave the parent running")
	proc, err := os.FindProcess(holder.PID)
	require.NoError(t, err)
	_ = proc.Kill()
	_ = os.Remove(filepath.Join(lockDir(name), "holder.json"))
}

func TestMachinelockFixtureIdle(t *testing.T) {
	if !strings.Contains(strings.Join(os.Args, " "), "TestMachinelockFixtureIdle") {
		t.Skip("fixture only")
	}
	if os.Getenv("RUSH_MACHINELock_BUSY_CHILD") == "1" {
		child := platform.Command(context.Background(), os.Args[0], "-test.run=TestMachinelockFixtureBusy$", "-test.timeout=2m")
		if err := child.Start(); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(30 * time.Second)
}

// TestMachinelockFixtureProgress appends a line to the file named by
// RUSH_MACHINELOCK_PROGRESS_FILE every 500 ms (about a minute at most) so the lock sees
// steady activity in the tree it runs.
func TestMachinelockFixtureProgress(t *testing.T) {
	if !strings.Contains(strings.Join(os.Args, " "), "TestMachinelockFixtureProgress") {
		t.Skip("fixture only")
	}
	path := os.Getenv("RUSH_MACHINELOCK_PROGRESS_FILE")
	if path == "" {
		t.Fatal("RUSH_MACHINELOCK_PROGRESS_FILE is not set")
	}
	for i := 0; i < 120; i++ {
		// O_SYNC makes every append reach the disk, so /proc io write_bytes (and
		// Windows I/O counters) move on every line: the lock's I/O-based progress
		// classification sees the writes without any CPU growth.
		f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY|os.O_CREATE|os.O_SYNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		_, werr := f.WriteString("progress\n")
		cerr := f.Close()
		if werr != nil || cerr != nil {
			t.Fatalf("write progress: %v %v", werr, cerr)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func TestMachinelockFixtureBusy(t *testing.T) {
	if !strings.Contains(strings.Join(os.Args, " "), "TestMachinelockFixtureBusy") {
		t.Skip("fixture only")
	}
	var value uint64
	for i := uint64(0); i < 20_000_000; i++ {
		value += i
	}
	_ = value
}

func TestTreeProgressDetectsBusyDescendant(t *testing.T) {
	isolateLockEnv(t)
	if runtime.GOOS != "windows" {
		t.Skip("windows-only process tree sampling")
	}
	cmd := platform.Command(context.Background(), os.Args[0], "-test.run=TestMachinelockFixtureIdle$", "-test.timeout=2m")
	cmd.Env = append(os.Environ(), "RUSH_MACHINELock_BUSY_CHILD=1")
	require.NoError(t, cmd.Start())
	rootPID := cmd.Process.Pid
	t.Cleanup(func() { forceStopPID(rootPID) })
	initial := processProgress(rootPID)
	rootInitial := rootCounterValue(rootPID)
	var treeDelta, rootDelta uint64
	require.Eventually(t, func() bool {
		current := processProgress(rootPID)
		rootCurrent := rootCounterValue(rootPID)
		if current > initial {
			treeDelta = current - initial
		}
		if rootCurrent > rootInitial {
			rootDelta = rootCurrent - rootInitial
		}
		return treeDelta > rootDelta
	}, 8*time.Second, 150*time.Millisecond, "descendant CPU must advance tree-wide progress beyond root-only CPU")
}

func TestIdleTreeNotProgress(t *testing.T) {
	isolateLockEnv(t)
	if runtime.GOOS != "windows" {
		t.Skip("windows-only process tree sampling")
	}
	cmd := platform.Command(context.Background(), os.Args[0], "-test.run=TestMachinelockFixtureIdle$", "-test.timeout=2m")
	cmd.Env = os.Environ()
	require.NoError(t, cmd.Start())
	rootPID := cmd.Process.Pid
	t.Cleanup(func() { forceStopPID(rootPID) })
	_ = processProgress(rootPID)
	time.Sleep(3 * time.Second)
	first := processProgress(rootPID)
	time.Sleep(700 * time.Millisecond)
	require.Equal(t, first, processProgress(rootPID), "idle process tree must not report progress")
}

func TestChildExitIsNotProgressOrRegression(t *testing.T) {
	isolateLockEnv(t)
	if runtime.GOOS != "windows" {
		t.Skip("windows-only process tree sampling")
	}
	cmd := platform.Command(context.Background(), os.Args[0], "-test.run=TestMachinelockFixtureIdle$", "-test.timeout=2m")
	cmd.Env = os.Environ()
	require.NoError(t, cmd.Start())
	rootPID := cmd.Process.Pid
	t.Cleanup(func() { forceStopPID(rootPID) })
	previous := processProgress(rootPID)
	stable := 0
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) && stable < 3 {
		time.Sleep(300 * time.Millisecond)
		current := processProgress(rootPID)
		require.GreaterOrEqual(t, current, previous, "child exit must not decrease the counter")
		if current == previous {
			stable++
		} else {
			stable = 0
		}
		previous = current
	}
	require.GreaterOrEqual(t, stable, 3, "tree counter should become stable after the child exits")
}

func TestListSkipsDeadHolder(t *testing.T) {
	isolateLockEnv(t)
	name := "list-dead-" + uniqueSuffix(t)
	base := lockDir(name)
	require.NoError(t, os.MkdirAll(base, 0o755))
	holderPath := filepath.Join(base, "holder.json")
	require.NoError(t, writeJSONExclusive(holderPath, Record{PID: 99999999, Token: "dead", Command: "dead fixture"}))

	entries, err := List()
	require.NoError(t, err)
	for _, entry := range entries {
		require.NotEqual(t, filepath.Base(base), entry.Name)
	}
}

func TestListShowsLiveHolder(t *testing.T) {
	isolateLockEnv(t)
	name := "list-live-" + uniqueSuffix(t)
	h, err := Acquire(context.Background(), name, Record{Command: "live"}, time.Second)
	require.NoError(t, err)
	defer h.Release()

	entries, err := List()
	require.NoError(t, err)
	found := false
	for _, entry := range entries {
		if entry.Holder != nil && entry.Holder.Command == "live" {
			found = true
		}
	}
	require.True(t, found)
}

func TestListSkipsQuarantinedDeadTree(t *testing.T) {
	isolateLockEnv(t)
	name := "list-quarantine-dead-" + uniqueSuffix(t)
	quarantineDir := filepath.Join(lockDir(name), "quarantine")
	require.NoError(t, os.MkdirAll(quarantineDir, 0o755))
	require.NoError(t, writeJSONExclusive(filepath.Join(quarantineDir, "dead.json"), Record{PID: 99999999, Token: "dead-quarantine", Command: "sleep fixture", Quarantined: true}))

	entries, err := List()
	require.NoError(t, err)
	for _, entry := range entries {
		if entry.Name == filepath.Base(lockDir(name)) {
			require.Empty(t, entry.Quarantined)
		}
	}
}

func testSleepCommand(_ string) []string {
	if runtime.GOOS == "windows" {
		return []string{os.Args[0], "-test.run=TestMachinelockFixtureIdle$", "-test.timeout=2m"}
	}
	return []string{"sh", "-c", "sleep 30"}
}

func uniqueSuffix(t *testing.T) string {
	t.Helper()
	f, err := os.CreateTemp("", "rush-lock-test-")
	require.NoError(t, err)
	name := filepath.Base(f.Name())
	require.NoError(t, f.Close())
	require.NoError(t, os.Remove(f.Name()))
	return name
}

// Release must survive a concurrent reader of the holder record: on Windows an
// open handle without delete sharing makes os.Remove fail, which used to leave
// the lock held by a live process (a waiter then timed out).
func TestReleaseSurvivesOpenHolderRecord(t *testing.T) {
	isolateLockEnv(t)
	name := "release-open-" + uniqueSuffix(t)
	h, err := Acquire(context.Background(), name, Record{Command: "holder"}, time.Second)
	require.NoError(t, err)
	reader, err := os.Open(h.path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reader.Close() })
	go func() {
		time.Sleep(150 * time.Millisecond)
		_ = reader.Close()
	}()

	require.NoError(t, h.Release(), "Release retries while the record is open for reading")
	_, statErr := os.Stat(h.path)
	require.True(t, os.IsNotExist(statErr), "the holder record is gone after Release")
}

// Acquire must remove its own waiter record even while another waiter's poll
// has it open for reading: on Windows a plain remove fails on an open handle,
// and the stale record of a live process would head the FIFO forever, so the
// next waiter timed out (the TestFIFOConcurrentAcquire flake on Windows CI).
func TestAcquireRemovesWaiterRecordDespiteOpenReader(t *testing.T) {
	isolateLockEnv(t)
	name := "waiter-open-" + uniqueSuffix(t)
	first, err := Acquire(context.Background(), name, Record{Command: "first"}, time.Second)
	require.NoError(t, err)
	waitDir := filepath.Join(lockDir(name), "waiters")

	type result struct {
		h   *Handle
		err error
	}
	done := make(chan result, 1)
	go func() {
		h, acquireErr := Acquire(context.Background(), name, Record{Command: "second"}, 10*time.Second)
		done <- result{h, acquireErr}
	}()

	var reader *os.File
	require.Eventually(t, func() bool {
		files, readErr := os.ReadDir(waitDir)
		if readErr != nil || len(files) != 1 {
			return false
		}
		f, openErr := os.Open(filepath.Join(waitDir, files[0].Name()))
		if openErr != nil {
			return false
		}
		reader = f
		return true
	}, 2*time.Second, 5*time.Millisecond)
	t.Cleanup(func() { _ = reader.Close() })
	go func() {
		time.Sleep(150 * time.Millisecond)
		_ = reader.Close()
	}()

	require.NoError(t, first.Release())
	got := <-done
	require.NoError(t, got.err)
	t.Cleanup(func() { _ = got.h.Release() })
	files, err := os.ReadDir(waitDir)
	require.NoError(t, err)
	require.Empty(t, files, "the waiter record is removed after the lock is acquired, reader or not")
}

// lockDirState renders the holder record and every waiter record of a named
// lock with the liveness of the PIDs they name, for failure messages of the
// queue tests (the state that explains a waiter that never reaches the head).
func lockDirState(name string) string {
	var b strings.Builder
	base := lockDir(name)
	fmt.Fprintf(&b, "test pid %d, lock dir %s\n", os.Getpid(), base)
	if raw, err := os.ReadFile(filepath.Join(base, "holder.json")); err == nil {
		var held Record
		_ = json.Unmarshal(raw, &held)
		fmt.Fprintf(&b, "holder.json: %s (pid alive: %v)\n", raw, processAlive(held.PID))
	} else {
		fmt.Fprintf(&b, "holder.json: %v\n", err)
	}
	files, err := os.ReadDir(filepath.Join(base, "waiters"))
	if err != nil {
		fmt.Fprintf(&b, "waiters: %v\n", err)
		return b.String()
	}
	for _, f := range files {
		raw, readErr := os.ReadFile(filepath.Join(base, "waiters", f.Name()))
		fmt.Fprintf(&b, "waiter %s: %s (read err: %v)\n", f.Name(), raw, readErr)
	}
	return b.String()
}
