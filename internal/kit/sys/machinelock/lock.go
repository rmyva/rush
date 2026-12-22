package machinelock

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/PHPCraftdream/rush/internal/kit/sys/procinfo"
)

// pollInterval is a variable so tests can shorten the acquisition poll.
var pollInterval = 150 * time.Millisecond

const (
	removeRetryWindow = 2 * time.Second
	removeRetryStep   = 10 * time.Millisecond
)

// StuckAction controls what a waiter does when a holder is diagnosed as stuck.
type StuckAction string

const (
	StuckWait    StuckAction = "wait"
	StuckRelease StuckAction = "release"
	StuckStop    StuckAction = "stop"
	// StuckAuto stops a stuck holder: graceful first, then force when the
	// command is a known build or test tool (or --force-safe was given).
	StuckAuto StuckAction = "auto"
)

// Record describes a process holding a named machine-wide lock.
type Record struct {
	PID         int       `json:"pid"`
	Command     string    `json:"command"`
	StartedAt   time.Time `json:"started_at"`
	Checkout    string    `json:"checkout"`
	Token       string    `json:"token"`
	StartKey    string    `json:"start_key,omitempty"`
	Stuck       bool      `json:"stuck,omitempty"`
	Snapshot    string    `json:"snapshot,omitempty"`
	Quarantined bool      `json:"quarantined,omitempty"`
}

// Waiter describes a process waiting for a named lock.
type Waiter struct {
	PID      int       `json:"pid"`
	Since    time.Time `json:"since"`
	Command  string    `json:"command"`
	StartKey string    `json:"start_key,omitempty"`
}

// Entry is a lock and its current holder and waiters.
type Entry struct {
	Name        string   `json:"name"`
	Holder      *Record  `json:"holder,omitempty"`
	Quarantined []Record `json:"quarantined,omitempty"`
	Waiters     []Waiter `json:"waiters,omitempty"`
}

// Options configures command supervision while a lock is held.
type Options struct {
	Wait         time.Duration
	Timeout      time.Duration // Explicit upper bound; invokes stuck handling, never implicit killing.
	Idle         time.Duration
	OnStuck      StuckAction
	ForceSafe    bool
	Grace        time.Duration
	AfterAcquire func() error
}

// Handle owns an acquired lock until Release is called.
type Handle struct{ path, token string }

// Acquire waits up to wait for a named machine-wide lock.
func Acquire(ctx context.Context, name string, record Record, wait time.Duration) (*Handle, error) {
	if strings.TrimSpace(name) == "" {
		return nil, errors.New("lock name must not be empty")
	}
	base := lockDir(name)
	if err := os.MkdirAll(filepath.Join(base, "waiters"), 0o755); err != nil {
		return nil, fmt.Errorf("create lock directory: %w", err)
	}
	waitDir := filepath.Join(base, "waiters")
	now := time.Now()
	startKey, _ := processStartKey(os.Getpid())
	waiter := Waiter{PID: os.Getpid(), Since: now, Command: record.Command, StartKey: startKey}
	wpath := filepath.Join(waitDir, fmt.Sprintf("%020d-%010d-%d.json", now.UnixNano(), os.Getpid(), time.Now().UnixNano()))
	if err := writeJSONExclusive(wpath, waiter); err != nil {
		return nil, err
	}
	// Retried like the holder record: another waiter's poll reading this file
	// makes a plain remove fail on Windows, and a stale record of a live process
	// would head the FIFO and starve every later waiter.
	defer func() { _ = removeRetry(wpath) }()
	deadline := time.NewTimer(wait)
	defer deadline.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		first, err := firstWaiter(waitDir)
		if err != nil {
			return nil, err
		}
		if first == wpath {
			record.PID, record.StartedAt, record.StartKey = os.Getpid(), time.Now(), startKey
			if record.Token == "" {
				record.Token = fmt.Sprintf("%d-%d", record.PID, time.Now().UnixNano())
			}
			if record.Checkout == "" {
				record.Checkout, _ = os.Getwd()
			}
			lockPath := filepath.Join(base, "holder.json")
			if err := createHolderRecord(lockPath, record); err == nil {
				return &Handle{path: lockPath, token: record.Token}, nil
			} else if !errors.Is(err, os.ErrExist) && !transientCreateError(err) {
				return nil, err
			}
			var held Record
			if readJSON(lockPath, &held) == nil && !recordAliveFrom(held) {
				_ = os.Remove(lockPath)
			}
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-deadline.C:
			return nil, fmt.Errorf("timed out waiting for lock %q", name)
		case <-time.After(pollInterval):
		}
	}
}

// createHolderRecord creates the holder record; a variable so a test can make
// the create fail the way Windows does while the previous record is torn down.
var createHolderRecord = writeJSONExclusive

// Windows errors that mean the holder record is still being torn down.
const (
	errAccessDenied     syscall.Errno = 5
	errSharingViolation syscall.Errno = 32
)

// transientCreateError reports a Windows create failure that only means the
// previous holder record is not gone yet: a file deleted while another handle
// stays open lingers in the delete-pending state, and creating over it fails
// with access denied or a sharing violation instead of "already exists". The
// waiter polls again; any other error still ends Acquire.
func transientCreateError(err error) bool {
	if runtime.GOOS != "windows" {
		return false
	}
	var errno syscall.Errno
	return errors.As(err, &errno) && (errno == errAccessDenied || errno == errSharingViolation)
}

// Release releases the lock if this handle still owns it.
func (h *Handle) Release() error {
	var r Record
	if err := readJSON(h.path, &r); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if r.Token != h.token {
		return nil
	}
	if r.Stuck && (r.Quarantined || recordAliveFrom(r)) {
		return nil
	}
	return removeRetry(h.path)
}

// removeRetry deletes path. On Windows a concurrent reader of the file (a
// waiter checking the holder record) makes the delete fail with a sharing
// violation, which would leave the lock held by a live process; retry briefly.
func removeRetry(path string) error {
	deadline := time.Now().Add(removeRetryWindow)
	for {
		err := os.Remove(path)
		if err == nil || errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if runtime.GOOS != "windows" || !time.Now().Before(deadline) {
			return err
		}
		time.Sleep(removeRetryStep)
	}
}

// List returns current machine-wide locks and their waiters.
func List() ([]Entry, error) {
	root := filepath.Join(os.TempDir(), "rush-locks")
	dirs, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var entries []Entry
	for _, d := range dirs {
		if !d.IsDir() {
			continue
		}
		var e Entry
		e.Name = d.Name()
		holderPath := filepath.Join(root, d.Name(), "holder.json")
		if readJSON(holderPath, &e.Holder) != nil || (e.Holder != nil && !recordAliveFrom(*e.Holder)) {
			e.Holder = nil
		}
		files, _ := os.ReadDir(filepath.Join(root, d.Name(), "quarantine"))
		for _, f := range files {
			var r Record
			if readJSON(filepath.Join(root, d.Name(), "quarantine", f.Name()), &r) == nil && recordAliveFrom(r) {
				e.Quarantined = append(e.Quarantined, r)
			}
		}
		files, _ = os.ReadDir(filepath.Join(root, d.Name(), "waiters"))
		for _, f := range files {
			var w Waiter
			if readJSON(filepath.Join(root, d.Name(), "waiters", f.Name()), &w) == nil && (w.PID <= 0 || recordAlive(w.PID, w.StartKey)) {
				e.Waiters = append(e.Waiters, w)
			}
		}
		sort.Slice(e.Waiters, func(i, j int) bool { return e.Waiters[i].Since.Before(e.Waiters[j].Since) })
		if e.Holder != nil || len(e.Waiters) > 0 || len(e.Quarantined) > 0 {
			entries = append(entries, e)
		}
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name < entries[j].Name })
	return entries, nil
}

// Run preserves the original API while using non-destructive stuck handling.
func Run(ctx context.Context, name string, record Record, wait, timeout time.Duration, argv []string, stdout, stderr *os.File) (int, error) {
	return RunWithOptions(ctx, name, record, Options{Wait: wait, Timeout: timeout, Idle: 10 * time.Minute}, argv, stdout, stderr)
}

// RunWithOptions runs argv under the named lock. A stuck tree is left alone under the zero value and StuckWait; StuckStop, StuckRelease and StuckAuto act on it.
func RunWithOptions(ctx context.Context, name string, record Record, options Options, argv []string, stdout, stderr *os.File) (int, error) {
	if len(argv) == 0 {
		return 1, errors.New("command is required")
	}
	if options.Idle <= 0 {
		options.Idle = 10 * time.Minute
	}
	if options.Grace <= 0 {
		options.Grace = 10 * time.Second
	}
	// Metadata keeps the historic value unconditionally; the requested
	// checkout is carried separately only to the child process cwd.
	requestedCheckout := record.Checkout
	record.Checkout, _ = os.Getwd()
	waitCtx, cancel := context.WithTimeout(ctx, options.Wait)
	h, err := Acquire(waitCtx, name, record, options.Wait)
	cancel()
	if err != nil {
		return 1, err
	}
	defer h.Release()
	if options.AfterAcquire != nil {
		if err := options.AfterAcquire(); err != nil {
			return 1, err
		}
	}
	if options.OnStuck == StuckAuto {
		options.OnStuck, options.ForceSafe = StuckStop, options.ForceSafe || forceSafeCommand(argv)
	}
	// The lock owns termination (graceful, diagnosed, opt-in force), so the command must not die with ctx.
	cmd := platform.Command(context.WithoutCancel(ctx), argv[0], argv[1:]...)
	cmd.Dir = requestedCheckout
	cmd.Stdout, cmd.Stderr, cmd.Stdin = stdout, stderr, os.Stdin
	configureProcess(cmd)
	if err := cmd.Start(); err != nil {
		return 1, err
	}
	_ = updateRecord(h, func(r *Record) { recordChildPID(r, cmd.Process.Pid) })
	started := time.Now()
	result := make(chan error, 1)
	go func() { result <- cmd.Wait() }()
	idle := newProgressTracker(started, firstProgressSample(cmd.Process.Pid), options.Idle)
	warned := time.Time{}
	diagnosed := false
	var timeoutAt time.Time
	if options.Timeout > 0 {
		timeoutAt = started.Add(options.Timeout)
	}
	for {
		select {
		case err := <-result:
			return commandExit(err)
		default:
		}
		progress := currentProgressSample(cmd.Process.Pid, &idle)
		stuck := idle.expired(time.Now(), progress) || (!timeoutAt.IsZero() && time.Now().After(timeoutAt))
		if stuck {
			if !diagnosed {
				diagnosed = true
				snapshot := diagnosticSnapshot(cmd.Process.Pid, record, started)
				_ = updateRecord(h, func(r *Record) { r.Stuck, r.Snapshot = true, snapshot })
				fmt.Fprintf(stderr, "Lock holder appears stuck; process evidence follows (exit evidence is lost once anything is killed):\n%s\nUse `rush lock list`; opt in with --on-stuck=release or --on-stuck=stop. You may terminate PID %d yourself.\n", snapshot, cmd.Process.Pid)
				if options.OnStuck == StuckStop {
					terminateProcess(cmd, options.Grace, options.ForceSafe, stderr)
					select {
					case err := <-result:
						return commandExit(err)
					case <-time.After(options.Grace + time.Second):
					}
				}
				if options.OnStuck == StuckRelease {
					_ = quarantineRecord(h)
					return 0, nil
				}
			}
			if time.Since(warned) >= time.Minute {
				fmt.Fprintf(stderr, "Lock remains held by stuck PID %d; run `rush lock list` or opt in to release/stop.\n", cmd.Process.Pid)
				warned = time.Now()
			}
			select {
			case err := <-result:
				return commandExit(err)
			case <-ctx.Done():
				return 1, ctx.Err()
			case <-time.After(pollInterval):
			}
			continue
		}
		select {
		case err := <-result:
			return commandExit(err)
		case <-ctx.Done():
			return 1, ctx.Err()
		case <-time.After(pollInterval):
		}
	}
}

func commandExit(err error) (int, error) {
	if err == nil {
		return 0, nil
	}
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return exit.ExitCode(), nil
	}
	return 1, err
}

func quarantineRecord(h *Handle) error {
	var r Record
	if err := readJSON(h.path, &r); err != nil {
		return err
	}
	if r.Token != h.token {
		return nil
	}
	dir := filepath.Join(filepath.Dir(h.path), "quarantine")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	if err := writeJSONExclusive(filepath.Join(dir, fmt.Sprintf("%d-%s.json", r.PID, r.Token)), r); err != nil {
		return err
	}
	return os.Remove(h.path)
}

func updateRecord(h *Handle, fn func(*Record)) error {
	var r Record
	if err := readJSON(h.path, &r); err != nil {
		return err
	}
	if r.Token != h.token {
		return nil
	}
	fn(&r)
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return os.WriteFile(h.path, b, 0o600)
}

func lockDir(name string) string {
	sum := sha256.Sum256([]byte(name))
	return filepath.Join(os.TempDir(), "rush-locks", hex.EncodeToString(sum[:]))
}

func firstWaiter(dir string) (string, error) {
	files, err := os.ReadDir(dir)
	if err != nil {
		return "", err
	}
	for _, f := range files {
		if f.IsDir() {
			continue
		}
		path := filepath.Join(dir, f.Name())
		// A waiter whose process died (killed lane, crash, hard timeout) never
		// acquires and never removes its record; at the head of the FIFO it
		// would block every later waiter forever. An unreadable or half-written
		// record is treated as alive.
		var w Waiter
		if readJSON(path, &w) == nil && w.PID > 0 && !recordAlive(w.PID, w.StartKey) {
			_ = os.Remove(path)
			continue
		}
		return path, nil
	}
	return "", nil
}

func writeJSONExclusive(path string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, werr := f.Write(b)
	cerr := f.Close()
	if werr != nil {
		_ = os.Remove(path)
		return werr
	}
	return cerr
}

func readJSON(path string, v any) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, v)
}

// processProgress reports CPU/I/O activity where supported; unsupported systems return a stable value.
func processProgress(pid int) uint64 { return processCounters(pid) }

// firstProgressSample returns the initial sample, or a zero sample when the
// tree cannot be sampled (the tracker then treats the tree as stable).
func firstProgressSample(pid int) progressSample {
	sample, ok := processProgressSample(pid)
	if !ok {
		return progressSample{}
	}
	return sample
}

// currentProgressSample returns the latest sample; a failed sample keeps the
// previous one so a vanished tree counts as stable, never as progress.
func currentProgressSample(pid int, tracker *progressTracker) progressSample {
	sample, ok := processProgressSample(pid)
	if !ok {
		return tracker.last
	}
	return sample
}

func diagnosticSnapshot(pid int, record Record, started time.Time) string {
	return processSnapshot(pid, record, started)
}

func terminateProcess(cmd *exec.Cmd, grace time.Duration, forceSafe bool, stderr *os.File) {
	gracefulStop(cmd)
	if cmd.Process != nil {
		timer := time.NewTimer(grace)
		defer timer.Stop()
		<-timer.C
	}
	if forceSafe {
		forceStop(cmd)
	} else {
		fmt.Fprintln(stderr, "Force-kill skipped: command class is not declared --force-safe.")
	}
}

// Seams so tests can fake an unreadable start key.
var (
	startKeyOf    = processStartKey
	childStartKey = processStartKey
)

// recordChildPID retargets a holder record at the supervised child process,
// clearing the caller's start key first so a stale key never survives on the
// child's PID if the child's start time cannot be read.
func recordChildPID(r *Record, pid int) {
	r.PID = pid
	r.StartKey = ""
	if key, ok := childStartKey(pid); ok {
		r.StartKey = key
	}
}

// legacyStartKeyTolerance is how much later than a legacy record's StartedAt a
// live PID may have been created and still count as its holder. StartedAt is
// stamped when the lock is acquired, before AfterAcquire and before the command
// starts, and a retarget to the child never refreshes it, so a genuine child
// can be created a while after the record. A reused PID is created hours or
// days later, so a generous bound loses nothing and never frees a live holder.
const legacyStartKeyTolerance = 5 * time.Minute

// processCreationOf is a seam so tests can inject a PID creation time.
var processCreationOf = procinfo.ProcessStartTime

// processAliveOf is a seam so tests can inject liveness.
var processAliveOf = processAlive

// recordAlive reports whether a record's holder process is still the one
// that wrote the record: alive, and when the record carries a start key, the
// same process start. An empty key is a legacy record; an unreadable start
// key for a live process is treated as alive.
func recordAlive(pid int, key string) bool {
	if !processAlive(pid) {
		return false
	}
	if key == "" {
		return true
	}
	got, ok := startKeyOf(pid)
	if !ok {
		return true
	}
	return got == key
}

// recordAliveFrom is recordAlive over a full record. A legacy record (empty
// start key) whose live PID was created after the record was written is
// dead: the PID was reused by a younger process. A zero StartedAt or
// unreadable creation info cannot prove reuse and stays conservatively alive.
func recordAliveFrom(r Record) bool {
	if !processAliveOf(r.PID) {
		return false
	}
	if r.StartKey != "" {
		got, ok := startKeyOf(r.PID)
		return !ok || got == r.StartKey
	}
	if r.StartedAt.IsZero() {
		return true
	}
	created, ok := processCreationOf(r.PID)
	if !ok {
		return true
	}
	return !created.After(r.StartedAt.Add(legacyStartKeyTolerance))
}

// lockDirPathForTest exposes no additional public surface.
var _ = os.ErrNotExist
