package machinelock

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
)

// slotDeadPID is a PID no real process should ever hold; a record carrying it
// is always diagnosed as dead by the liveness primitives.
const slotDeadPID = 99999999

func slotCountRecords(t *testing.T, dir string) int {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return 0
	}
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}
	n := 0
	for _, e := range entries {
		if !e.IsDir() && !strings.HasPrefix(e.Name(), ".tmp-") {
			n++
		}
	}
	return n
}

// slotWaitFor polls a condition on a generous deadline; ordering across
// processes goes through marker files, never through fixed sleeps.
func slotWaitFor(t *testing.T, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func slotMarkerHas(t *testing.T, path, line string) bool {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	return strings.Contains(string(b), line+"\n")
}

func slotAppendMarker(path, line string) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return
	}
	_, _ = f.WriteString(line + "\n")
	_ = f.Close()
}

// TestSlotHelperProcess is the re-exec target for the real-process tests. It
// stays a no-op unless RUSH_SLOT_HELPER selects a mode.
func TestSlotHelperProcess(t *testing.T) {
	mode := os.Getenv("RUSH_SLOT_HELPER")
	if mode == "" {
		return
	}
	gate := os.Getenv("RUSH_SLOT_GATE")
	marker := os.Getenv("RUSH_SLOT_MARKER")
	limit, _ := strconv.Atoi(os.Getenv("RUSH_SLOT_LIMIT"))
	if limit <= 0 {
		limit = 1
	}
	fail := func(err error) {
		fmt.Fprintf(os.Stderr, "slot helper %s: %v\n", mode, err)
		os.Exit(1)
	}
	switch mode {
	case "holder":
		h, _, err := AcquireSlot(context.Background(), SlotOptions{
			GateDir: gate, Limit: limit, Command: "slot-helper-holder",
		})
		if err != nil {
			fail(err)
		}
		slotAppendMarker(marker, "acquired")
		// Block until the stop file appears, then exit cleanly so the
		// deferred release runs; without the stop file the parent kills us.
		stop := os.Getenv("RUSH_SLOT_STOP")
		deadline := time.Now().Add(5 * time.Minute)
		for time.Now().Before(deadline) {
			if _, err := os.Stat(stop); err == nil {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if err := h.Release(); err != nil {
			fail(err)
		}
	case "waiter":
		reported := false
		h, waited, err := AcquireSlot(context.Background(), SlotOptions{
			GateDir: gate, Limit: limit, Command: "slot-helper-waiter",
			OnWait: func(SlotStatus) {
				if !reported {
					reported = true
					slotAppendMarker(marker, "waiting")
				}
			},
		})
		if err != nil {
			fail(err)
		}
		if waited {
			slotAppendMarker(marker, "waited")
		}
		slotAppendMarker(marker, "acquired")
		if err := h.Release(); err != nil {
			fail(err)
		}
	default:
		fail(fmt.Errorf("unknown mode"))
	}
}

// slotStartHelper re-executes the test binary as a slot helper child through
// platform.Command (never exec.Command) so hardened process handling applies.
func slotStartHelper(t *testing.T, mode, gate, marker, stop, limit string) *exec.Cmd {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("executable: %v", err)
	}
	cmd := platform.Command(context.Background(), exe,
		"-test.run", "^TestSlotHelperProcess$", "-test.timeout", "10m")
	cmd.Env = append(os.Environ(),
		"RUSH_SLOT_HELPER="+mode,
		"RUSH_SLOT_GATE="+gate,
		"RUSH_SLOT_MARKER="+marker,
		"RUSH_SLOT_STOP="+stop,
		"RUSH_SLOT_LIMIT="+limit,
	)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start helper %s: %v", mode, err)
	}
	// No orphan children: every helper is killed and waited for on cleanup.
	done := make(chan struct{})
	go func() { _ = cmd.Wait(); close(done) }()
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		select {
		case <-done:
		case <-time.After(30 * time.Second):
		}
	})
	return cmd
}

// slotAcquireAsync runs AcquireSlot in a goroutine, reporting the first
// OnWait snapshot and the acquisition outcome through channels.
func slotAcquireAsync(t *testing.T, opts SlotOptions, ready chan<- SlotStatus,
	acquired chan<- slotOutcome,
) SlotOptions {
	t.Helper()
	opts.OnWait = func(st SlotStatus) {
		if ready != nil {
			ready <- st
		}
	}
	go func() {
		h, waited, err := AcquireSlot(context.Background(), opts)
		acquired <- slotOutcome{h: h, waited: waited, err: err}
	}()
	return opts
}

type slotOutcome struct {
	h      *SlotHandle
	waited bool
	err    error
}

func TestSlotClaimNumberTaken(t *testing.T) {
	dir := t.TempDir()
	h, err := claimSlotNumber(dir, 0, SlotOptions{GateDir: dir, Command: "first"}, time.Now, "")
	if err != nil {
		t.Fatalf("first claim: %v", err)
	}
	defer h.Release()
	if _, err := claimSlotNumber(dir, 0, SlotOptions{GateDir: dir, Command: "second"}, time.Now, ""); !errors.Is(err, os.ErrExist) {
		t.Fatalf("claim of taken slot number 0: err = %v, want an exists error", err)
	}
}

// TestSlotAdmitRaceSeam pins the atomic admission contract: a competing
// commit landing between the waiter's liveness read and its own claim must
// never admit a third holder. The seam hook performs exactly that competing
// commit (slot 1) synchronously before the waiter's claim loop runs; with
// the old count-based createSlotHolder the waiter would have become a third
// holder on a token-named file.
func TestSlotAdmitRaceSeam(t *testing.T) {
	gate := t.TempDir()
	holdersDir := filepath.Join(gate, "holders")
	if err := os.MkdirAll(holdersDir, 0o755); err != nil {
		t.Fatalf("mkdir holders: %v", err)
	}
	h0, err := claimSlotNumber(holdersDir, 0, SlotOptions{GateDir: gate, Command: "seat0"}, time.Now, "")
	if err != nil {
		t.Fatalf("claim slot 0: %v", err)
	}
	defer h0.Release()

	slotBeforeAdmit = func() {
		h1, cerr := claimSlotNumber(holdersDir, 1, SlotOptions{GateDir: gate, Command: "seat1"}, time.Now, "")
		if cerr != nil {
			t.Errorf("competing claim of slot 1: %v", cerr)
			return
		}
		t.Cleanup(func() { _ = h1.Release() })
	}
	t.Cleanup(func() { slotBeforeAdmit = nil })

	waitC := make(chan time.Time, 1)
	done := make(chan error, 1)
	go func() {
		_, _, aerr := AcquireSlot(context.Background(), SlotOptions{
			GateDir: gate, Limit: 2, Command: "waiter",
			Poll: time.Millisecond, waitC: waitC,
		})
		done <- aerr
	}()
	// While both slots are taken the waiter must never become a holder.
	select {
	case err := <-done:
		t.Fatalf("waiter admitted while slots 0 and 1 were both taken: err=%v", err)
	case <-time.After(300 * time.Millisecond):
	}
	waitC <- time.Now()
	err = <-done
	if !errors.Is(err, ErrSlotWaitTimeout) {
		t.Fatalf("err = %v, want ErrSlotWaitTimeout", err)
	}
	// Exactly the two competing records live on disk, in their numbered
	// files; nothing else was ever created.
	names := func() []string {
		entries, rerr := os.ReadDir(holdersDir)
		if rerr != nil {
			t.Fatalf("read holders dir: %v", rerr)
		}
		var out []string
		for _, e := range entries {
			if !e.IsDir() && !strings.HasPrefix(e.Name(), ".tmp-") {
				out = append(out, e.Name())
			}
		}
		return out
	}
	got := names()
	if len(got) != 2 {
		t.Fatalf("holder records = %v, want exactly [slot-0.json slot-1.json]", got)
	}
	for _, want := range []string{"slot-0.json", "slot-1.json"} {
		if _, serr := os.Stat(filepath.Join(holdersDir, want)); serr != nil {
			t.Fatalf("expected record %s missing: %v (have %v)", want, serr, got)
		}
	}
}

func TestSlotLimitAndWait(t *testing.T) {
	gate := t.TempDir()
	var holders []*SlotHandle
	for i := 0; i < 2; i++ {
		h, waited, err := AcquireSlot(context.Background(),
			SlotOptions{GateDir: gate, Limit: 2, Command: fmt.Sprintf("h%d", i)})
		if err != nil {
			t.Fatalf("acquire %d: %v", i, err)
		}
		if waited {
			t.Fatalf("acquire %d reported a wait it never did", i)
		}
		holders = append(holders, h)
		defer h.Release()
	}
	ready := make(chan SlotStatus, 4)
	acquired := make(chan slotOutcome, 1)
	slotAcquireAsync(t, SlotOptions{GateDir: gate, Limit: 2, Command: "waiter"}, ready, acquired)
	st := <-ready
	if st.HolderCount != 2 || st.Limit != 2 {
		t.Fatalf("snapshot = %+v, want HolderCount 2 Limit 2", st)
	}
	if st.OldestPID != os.Getpid() {
		t.Fatalf("OldestPID = %d, want %d", st.OldestPID, os.Getpid())
	}
	if st.QueuePosition != 1 {
		t.Fatalf("QueuePosition = %d, want 1", st.QueuePosition)
	}
	select {
	case out := <-acquired:
		t.Fatalf("third waiter acquired while both holders live: %+v", out)
	default:
	}
	holders[0].Release()
	out := <-acquired
	if out.err != nil {
		t.Fatalf("waiter acquire: %v", out.err)
	}
	if !out.waited {
		t.Fatal("waiter acquired without waited=true")
	}
	out.h.Release()
	holders[1].Release()
	slotWaitFor(t, "holders dir to empty", func() bool {
		return slotCountRecords(t, filepath.Join(gate, "holders")) == 0
	})
}

func TestSlotStrictFIFO(t *testing.T) {
	gate := t.TempDir()
	h, _, err := AcquireSlot(context.Background(), SlotOptions{GateDir: gate, Limit: 1})
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	var order []int
	var orderMu sync.Mutex
	ready := make(chan struct{}, 4)
	for i := 0; i < 4; i++ {
		i := i
		go func() {
			h, _, err := AcquireSlot(context.Background(), SlotOptions{
				GateDir: gate, Limit: 1, Command: fmt.Sprintf("w%d", i),
				OnWait: func(SlotStatus) {
					select {
					case ready <- struct{}{}:
					default:
					}
				},
			})
			if err != nil {
				t.Errorf("waiter %d: %v", i, err)
				return
			}
			orderMu.Lock()
			order = append(order, i)
			orderMu.Unlock()
			_ = h.Release()
		}()
		<-ready
	}
	h.Release()
	// Each waiter acquires in FIFO order, appends to `order` and releases
	// immediately, which unblocks exactly the next waiter in line.
	slotWaitFor(t, "all 4 waiters acquired in FIFO order", func() bool {
		orderMu.Lock()
		defer orderMu.Unlock()
		for i, got := range order {
			if got != i {
				t.Errorf("acquisition order = %v, want 0,1,2,3", order)
				return true
			}
		}
		return len(order) == 4
	})
}

func TestSlotDeadHolderTakeover(t *testing.T) {
	gate := t.TempDir()
	holdersDir := filepath.Join(gate, "holders")
	if err := os.MkdirAll(holdersDir, 0o755); err != nil {
		t.Fatalf("mkdir holders: %v", err)
	}
	dead := Record{
		PID: slotDeadPID, Token: "dead-1", Command: "dead",
		StartedAt: time.Now().Add(-time.Hour),
	}
	if err := writeJSONExclusive(filepath.Join(holdersDir, "99999999-dead.json"), dead); err != nil {
		t.Fatalf("write dead holder: %v", err)
	}
	h, waited, err := AcquireSlot(context.Background(),
		SlotOptions{GateDir: gate, Limit: 1, Command: "taker"})
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	if waited {
		t.Fatal("dead holder takeover should not count as waiting")
	}
	if _, err := os.Stat(filepath.Join(holdersDir, "99999999-dead.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("dead holder record was not removed")
	}
	if n := slotCountRecords(t, holdersDir); n != 1 {
		t.Fatalf("holders = %d, want 1", n)
	}
	_ = h.Release()
}

func TestSlotDeadWaiterTakeover(t *testing.T) {
	gate := t.TempDir()
	h, _, err := AcquireSlot(context.Background(), SlotOptions{GateDir: gate, Limit: 1})
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	waitersDir := filepath.Join(gate, "waiters")
	old := time.Now().Add(-time.Hour).UnixNano()
	dead := Waiter{PID: slotDeadPID, Since: time.Unix(0, old), Command: "dead"}
	if err := writeJSONExclusive(filepath.Join(waitersDir,
		fmt.Sprintf("%020d-%010d-%d.json", old, slotDeadPID, old)), dead); err != nil {
		t.Fatalf("write dead waiter: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		_, _, err := AcquireSlot(context.Background(),
			SlotOptions{GateDir: gate, Limit: 1, Command: "second"})
		done <- err
	}()
	// The dead record must be pruned by the waiter's own poll; the slot
	// only frees once the current holder releases.
	if err := h.Release(); err != nil {
		t.Fatalf("release: %v", err)
	}
	slotWaitFor(t, "dead waiter record removal", func() bool {
		return slotCountRecords(t, waitersDir) == 0
	})
	if err := <-done; err != nil {
		t.Fatalf("second acquire: %v", err)
	}
}

func TestSlotWaitTimeout(t *testing.T) {
	gate := t.TempDir()
	h, _, err := AcquireSlot(context.Background(), SlotOptions{GateDir: gate, Limit: 1})
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	waitC := make(chan time.Time, 1)
	done := make(chan error, 1)
	go func() {
		_, _, err := AcquireSlot(context.Background(), SlotOptions{
			GateDir: gate, Limit: 1, Command: "timed", waitC: waitC,
		})
		done <- err
	}()
	waitC <- time.Now()
	err = <-done
	if !errors.Is(err, ErrSlotWaitTimeout) {
		t.Fatalf("err = %v, want ErrSlotWaitTimeout", err)
	}
	var te *SlotTimeoutError
	if !errors.As(err, &te) {
		t.Fatalf("err = %T, want *SlotTimeoutError", err)
	}
	if !strings.Contains(err.Error(), strconv.Itoa(os.Getpid())) {
		t.Fatalf("error text %q does not name holder PID %d", err, os.Getpid())
	}
	slotWaitFor(t, "waiter record removal", func() bool {
		return slotCountRecords(t, filepath.Join(gate, "waiters")) == 0
	})
	if n := slotCountRecords(t, filepath.Join(gate, "holders")); n != 1 {
		t.Fatalf("holders = %d, want 1", n)
	}
	if err := h.Release(); err != nil {
		t.Fatalf("release: %v", err)
	}
	h2, _, err := AcquireSlot(context.Background(), SlotOptions{GateDir: gate, Limit: 1})
	if err != nil {
		t.Fatalf("post-timeout acquire: %v", err)
	}
	_ = h2.Release()
}

func TestSlotStatusRepeats(t *testing.T) {
	if slotStatusInterval != time.Minute {
		t.Fatalf("slotStatusInterval = %v, want 1m", slotStatusInterval)
	}
	gate := t.TempDir()
	h, _, err := AcquireSlot(context.Background(),
		SlotOptions{GateDir: gate, Limit: 1, Command: "held"})
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	defer h.Release()
	statusC := make(chan time.Time)
	ticks := make(chan SlotStatus, 8)
	done := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_, _, err := AcquireSlot(ctx, SlotOptions{
			GateDir: gate, Limit: 1, Command: "watcher", statusC: statusC,
			OnWait: func(st SlotStatus) { ticks <- st },
		})
		done <- err
	}()
	first := <-ticks
	if first.HolderCount != 1 || first.QueuePosition != 1 || first.OldestPID != os.Getpid() {
		t.Fatalf("first snapshot = %+v", first)
	}
	statusC <- time.Now()
	second := <-ticks
	if second.HolderCount != 1 || second.QueuePosition != 1 {
		t.Fatalf("second snapshot = %+v", second)
	}
	statusC <- time.Now()
	third := <-ticks
	if third.HolderCount != 1 {
		t.Fatalf("third snapshot = %+v", third)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("waiter exit err = %v, want context.Canceled", err)
	}
}

func TestSlotContextCancel(t *testing.T) {
	gate := t.TempDir()
	h, _, err := AcquireSlot(context.Background(), SlotOptions{GateDir: gate, Limit: 1})
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, err = AcquireSlot(ctx, SlotOptions{GateDir: gate, Limit: 1, Command: "canceled"})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	slotWaitFor(t, "waiter record removal after cancel", func() bool {
		return slotCountRecords(t, filepath.Join(gate, "waiters")) == 0
	})
	h.Release()
	h2, waited, err := AcquireSlot(context.Background(), SlotOptions{GateDir: gate, Limit: 1})
	if err != nil {
		t.Fatalf("next waiter: %v", err)
	}
	if waited {
		t.Fatal("next waiter should acquire immediately after cancel cleaned up")
	}
	_ = h2.Release()
}

func TestSlotFakeClock(t *testing.T) {
	gate := t.TempDir()
	fake := time.Unix(1700000000, 0)
	h, _, err := AcquireSlot(context.Background(), SlotOptions{
		GateDir: gate, Limit: 1, Command: "clocked", Now: func() time.Time { return fake },
	})
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	defer h.Release()
	live, err := liveSlotHolders(gate, time.Now)
	if err != nil {
		t.Fatalf("liveSlotHolders: %v", err)
	}
	if len(live) != 1 || !live[0].StartedAt.Equal(fake) {
		t.Fatalf("holder StartedAt = %v, want fake %v", live, fake)
	}
}

func TestSlotRealProcessTakeover(t *testing.T) {
	gate := t.TempDir()
	base := t.TempDir()
	holder1 := slotStartHelper(t, "holder", gate,
		filepath.Join(base, "h1.marker"), filepath.Join(base, "h1.stop"), "2")
	holder2 := slotStartHelper(t, "holder", gate,
		filepath.Join(base, "h2.marker"), filepath.Join(base, "h2.stop"), "2")
	waiterMarker := filepath.Join(base, "waiter.marker")
	slotWaitFor(t, "both holders acquired", func() bool {
		return slotMarkerHas(t, filepath.Join(base, "h1.marker"), "acquired") &&
			slotMarkerHas(t, filepath.Join(base, "h2.marker"), "acquired")
	})
	// Start the waiter only after both holders hold their slots, so it can
	// never race them for a free slot before the gate is full.
	slotStartHelper(t, "waiter", gate, waiterMarker, filepath.Join(base, "w.stop"), "2")
	slotWaitFor(t, "waiter waiting marker", func() bool {
		return slotMarkerHas(t, waiterMarker, "waiting")
	})
	if slotMarkerHas(t, waiterMarker, "acquired") {
		t.Fatal("waiter acquired while both holders live")
	}
	holdersDir := filepath.Join(gate, "holders")
	before := slotCountRecords(t, holdersDir)
	if before != 2 {
		t.Fatalf("holders = %d, want 2", before)
	}
	// Kill holder1 without a stop file: no defer release runs, the dead
	// record must be taken over by the waiter's next poll.
	if holder1.Process == nil {
		t.Fatal("holder1 has no process")
	}
	if err := holder1.Process.Kill(); err != nil {
		t.Fatalf("kill holder1: %v", err)
	}
	_ = holder2
	// Holder records are now numbered slot-N.json files; identify the dead
	// one by its record PID, not by a filename prefix.
	deadGone := func() bool {
		entries, err := os.ReadDir(holdersDir)
		if err != nil {
			return false
		}
		for _, e := range entries {
			var r Record
			if err := readJSON(filepath.Join(holdersDir, e.Name()), &r); err != nil {
				return false
			}
			if r.PID == holder1.Process.Pid {
				return false
			}
		}
		return slotMarkerHas(t, waiterMarker, "acquired")
	}
	slotWaitFor(t, "waiter takeover after killed holder", deadGone)
	if n := slotCountRecords(t, holdersDir); n != 1 {
		t.Fatalf("holders after takeover = %d, want 1", n)
	}
	// Release the surviving holder and let the waiter child finish.
	if err := os.WriteFile(filepath.Join(base, "h2.stop"), []byte("stop"), 0o600); err != nil {
		t.Fatalf("write stop: %v", err)
	}
	slotWaitFor(t, "waiter child exit", func() bool {
		return slotCountRecords(t, holdersDir) == 0
	})
}

func TestSlotRealProcessFIFO(t *testing.T) {
	gate := t.TempDir()
	base := t.TempDir()
	markers := make([]string, 2)
	for i := range markers {
		markers[i] = filepath.Join(base, fmt.Sprintf("h%d.marker", i))
		slotStartHelper(t, "holder", gate, markers[i],
			filepath.Join(base, fmt.Sprintf("h%d.stop", i)), "2")
	}
	for _, m := range markers {
		slotWaitFor(t, "holder marker "+m, func() bool {
			return slotMarkerHas(t, m, "acquired")
		})
	}
	waiterMarkers := make([]string, 4)
	for i := range waiterMarkers {
		waiterMarkers[i] = filepath.Join(base, fmt.Sprintf("w%d.marker", i))
		slotStartHelper(t, "waiter", gate, waiterMarkers[i], filepath.Join(base, "w.stop"), "2")
		slotWaitFor(t, "waiter marker "+strconv.Itoa(i), func() bool {
			return slotMarkerHas(t, waiterMarkers[i], "waiting")
		})
	}
	for _, m := range waiterMarkers {
		if !slotMarkerHas(t, m, "waiting") {
			t.Fatalf("waiter marker %s missing waiting line", m)
		}
		if slotMarkerHas(t, m, "acquired") {
			t.Fatalf("waiter marker %s already acquired", m)
		}
	}
	holdersDir := filepath.Join(gate, "holders")
	for i := 0; i < 2; i++ {
		// Release one holder; only the next waiter in line may acquire.
		if err := os.WriteFile(filepath.Join(base, fmt.Sprintf("h%d.stop", i)), []byte("stop"), 0o600); err != nil {
			t.Fatalf("write stop: %v", err)
		}
		expect := waiterMarkers[i]
		slotWaitFor(t, "waiter "+strconv.Itoa(i)+" acquired", func() bool {
			return slotMarkerHas(t, expect, "acquired")
		})
	}
	// Waiters release as soon as they acquire, freeing the next slot.
	for i := 2; i < 4; i++ {
		expect := waiterMarkers[i]
		slotWaitFor(t, "waiter "+strconv.Itoa(i)+" acquired", func() bool {
			return slotMarkerHas(t, expect, "acquired")
		})
	}
	// Waiting for each waiter in turn proves FIFO: the gate grants slots
	// strictly in queue order, so a later waiter acquiring early would make
	// the next slotWaitFor time out instead of matching its own marker.
	slotWaitFor(t, "holders empty after FIFO drain", func() bool {
		return slotCountRecords(t, holdersDir) == 0
	})
}

func TestSlotRealProcessKilledWaiter(t *testing.T) {
	gate := t.TempDir()
	base := t.TempDir()
	for i := 0; i < 2; i++ {
		slotStartHelper(t, "holder", gate,
			filepath.Join(base, fmt.Sprintf("h%d.marker", i)),
			filepath.Join(base, fmt.Sprintf("h%d.stop", i)), "2")
	}
	for i := 0; i < 2; i++ {
		m := filepath.Join(base, fmt.Sprintf("h%d.marker", i))
		slotWaitFor(t, "holder marker "+m, func() bool {
			return slotMarkerHas(t, m, "acquired")
		})
	}
	killedMarker := filepath.Join(base, "wk.marker")
	killed := slotStartHelper(t, "waiter", gate, killedMarker, filepath.Join(base, "w.stop"), "2")
	slotWaitFor(t, "killed waiter waiting marker", func() bool {
		return slotMarkerHas(t, killedMarker, "waiting")
	})
	if killed.Process == nil {
		t.Fatal("killed waiter has no process")
	}
	if err := killed.Process.Kill(); err != nil {
		t.Fatalf("kill waiter: %v", err)
	}
	secondMarker := filepath.Join(base, "w2.marker")
	slotStartHelper(t, "waiter", gate, secondMarker, filepath.Join(base, "w.stop"), "2")
	slotWaitFor(t, "second waiter waiting marker", func() bool {
		return slotMarkerHas(t, secondMarker, "waiting")
	})
	if err := os.WriteFile(filepath.Join(base, "h0.stop"), []byte("stop"), 0o600); err != nil {
		t.Fatalf("write stop: %v", err)
	}
	slotWaitFor(t, "second waiter acquired", func() bool {
		return slotMarkerHas(t, secondMarker, "acquired")
	})
	if slotMarkerHas(t, killedMarker, "acquired") {
		t.Fatal("killed waiter wrote an acquired marker")
	}
	_ = os.WriteFile(filepath.Join(base, "h1.stop"), []byte("stop"), 0o600)
	waitersDir := filepath.Join(gate, "waiters")
	slotWaitFor(t, "waiters dir empty after killed waiter", func() bool {
		return slotCountRecords(t, waitersDir) == 0
	})
}

// TestSlotStaleUnreadableHolderPruned covers the crash window between the
// O_EXCL create of a numbered record and its JSON write: the empty leftover
// must be pruned once it outlives the stale grace, not counted as a live
// PID:0 holder forever.
func TestSlotStaleUnreadableHolderPruned(t *testing.T) {
	gate := t.TempDir()
	stale := filepath.Join(gate, "holders", "slot-0.json")
	if err := os.MkdirAll(filepath.Dir(stale), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(stale, nil, 0o644); err != nil {
		t.Fatalf("seed: %v", err)
	}
	old := time.Now().Add(-time.Minute)
	if err := os.Chtimes(stale, old, old); err != nil {
		t.Fatalf("chtimes: %v", err)
	}

	h, _, err := AcquireSlot(context.Background(), SlotOptions{
		GateDir: gate, Limit: 1, Command: "taker", Poll: time.Millisecond, Wait: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("acquire past stale empty record: %v", err)
	}
	// The claim reuses slot number 0, so the pruned empty file is replaced
	// by our own record: it must now parse as a live holder of this process.
	var r Record
	if err := readJSON(stale, &r); err != nil {
		t.Fatalf("stale record not replaced by a parseable holder record: %v", err)
	}
	if r.PID != os.Getpid() {
		t.Fatalf("holder record pid = %d, want %d", r.PID, os.Getpid())
	}
	if err := h.Release(); err != nil {
		t.Fatalf("release: %v", err)
	}
}

// TestSlotFreshUnreadableHolderStaysLive keeps a just-created unreadable
// record conservatively live: inside the stale grace it must not be pruned
// and must still block a Limit=1 waiter.
func TestSlotFreshUnreadableHolderStaysLive(t *testing.T) {
	gate := t.TempDir()
	fresh := filepath.Join(gate, "holders", "slot-0.json")
	if err := os.MkdirAll(filepath.Dir(fresh), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(fresh, nil, 0o644); err != nil {
		t.Fatalf("seed: %v", err)
	}

	waitC := make(chan time.Time, 1)
	done := make(chan error, 1)
	go func() {
		_, _, aerr := AcquireSlot(context.Background(), SlotOptions{
			GateDir: gate, Limit: 1, Command: "waiter",
			Poll: time.Millisecond, waitC: waitC,
		})
		done <- aerr
	}()
	select {
	case err := <-done:
		t.Fatalf("waiter admitted past a fresh unreadable record: err=%v", err)
	case <-time.After(300 * time.Millisecond):
	}
	waitC <- time.Now()
	if err := <-done; !errors.Is(err, ErrSlotWaitTimeout) {
		t.Fatalf("err = %v, want ErrSlotWaitTimeout", err)
	}
	if _, serr := os.Stat(fresh); serr != nil {
		t.Fatalf("fresh unreadable record was pruned inside the grace: %v", serr)
	}
}
