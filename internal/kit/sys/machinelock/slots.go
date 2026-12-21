package machinelock

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// ErrSlotWaitTimeout is returned (wrapped by *SlotTimeoutError) when
// --slot-wait expires before a slot is granted.
var ErrSlotWaitTimeout = errors.New("timed out waiting for a run slot")

// slotStatusInterval is the bounded default cadence for wait status reports;
// a waiter never spins reporting faster than once a minute in production.
var slotStatusInterval = time.Minute

// slotStaleGrace bounds how long an unreadable numbered holder record stays
// conservatively live: the create-to-write window is microseconds in normal
// operation, the grace protects a concurrent writer.
var slotStaleGrace = 30 * time.Second

// slotClaimCreate creates one numbered slot record atomically; a package
// seam so tests can inject transient create failures.
var slotClaimCreate = writeJSONExclusive

// slotTokenCounter disambiguates two acquisitions in the same process that
// land on the same nanosecond timestamp, so holder tokens never collide.
var slotTokenCounter atomic.Int64

// slotBeforeAdmit, when non-nil, is called by AcquireSlot on the head-waiter
// path exactly once per admission attempt, immediately before the numbered
// slot claim loop. It is nil in production; same-package tests use it to
// inject competing commits between the liveness read and the claim.
var slotBeforeAdmit func()

// SlotPollInterval returns the bounded acquisition poll cadence (the wait
// between admission attempts, default 150ms), so callers can align their own
// reporting (e.g. slot_wait_ms) with waits the gate actually observed.
func SlotPollInterval() time.Duration { return pollInterval }

// SlotStatus is a snapshot of the gate at one instant.
type SlotStatus struct {
	Limit         int
	Holders       []Record // Live holders, oldest first (StartedAt ascending).
	HolderCount   int
	OldestPID     int
	OldestAge     time.Duration
	QueuePosition int // 1-based position among live waiters; 0 if not waiting.
}

// SlotTimeoutError reports a wait that hit its bound.
type SlotTimeoutError struct {
	Wait   time.Duration
	Status SlotStatus
}

// Error names the wait duration and every live holder blocking the line.
func (e *SlotTimeoutError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "timed out waiting for a run slot after %s", e.Wait)
	if len(e.Status.Holders) == 0 {
		b.WriteString("; no live holders recorded")
		return b.String()
	}
	b.WriteString("; live holders:")
	for _, h := range e.Status.Holders {
		fmt.Fprintf(&b, " pid=%d age=%s cmd=%q;", h.PID, time.Since(h.StartedAt).Round(time.Second), h.Command)
	}
	return b.String()
}

// Unwrap returns ErrSlotWaitTimeout so callers can match it with errors.Is.
func (e *SlotTimeoutError) Unwrap() error { return ErrSlotWaitTimeout }

// SlotOptions configures AcquireSlot.
type SlotOptions struct {
	GateDir        string        // Required; e.g. <global-data-dir>/run-slots.
	Limit          int           // Required; > 0.
	Wait           time.Duration // 0 = no bound.
	Command        string
	Checkout       string
	StatusInterval time.Duration // 0 = time.Minute (bounded status cadence).
	Poll           time.Duration // 0 = pollInterval (bounded poll, default 150ms).
	OnWait         func(SlotStatus)
	Now            func() time.Time // Nil = time.Now; test/fake clock seam.

	// Test seams (same-package tests drive waits/ticks with channels).
	waitC   <-chan time.Time
	statusC <-chan time.Time
}

// SlotHandle owns one acquired slot until Release.
type SlotHandle struct{ path, token, gateDir string }

// Release removes this handle's holder record. It is nil-safe and
// idempotent: a crashed holder leaves a dead record that the next poller
// takes over, so a missing or foreign record is a no-op, never an error.
func (h *SlotHandle) Release() error {
	if h == nil || h.path == "" {
		return nil
	}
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
	return removeRetry(h.path)
}

func slotHoldersDir(gate string) string { return filepath.Join(gate, "holders") }
func slotWaitersDir(gate string) string { return filepath.Join(gate, "waiters") }

// slotPIDFromName parses the PID prefix of a holder filename; holder tokens
// always start with the owning PID so unreadable records stay attributable.
func slotPIDFromName(name string) (int, bool) {
	prefix, _, _ := strings.Cut(name, "-")
	pid, err := strconv.Atoi(prefix)
	return pid, err == nil && pid > 0
}

// liveSlotHolders lists live holder records oldest first, pruning dead ones
// on the way. A dead holder never blocks the line: pruning here means the
// head waiter acquires on its next poll. An unreadable record is judged by
// the PID in its filename and otherwise counted conservatively as live, so
// a half-written record never over-admits a second holder.
func liveSlotHolders(gate string, now func() time.Time) ([]Record, error) {
	dir := slotHoldersDir(gate)
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var live []Record
	for _, e := range entries {
		if e.IsDir() || strings.HasPrefix(e.Name(), ".tmp-") {
			continue
		}
		path := filepath.Join(dir, e.Name())
		var r Record
		if err := readJSON(path, &r); err != nil || r.PID <= 0 {
			pid, _ := slotPIDFromName(e.Name())
			if pid > 0 && !processAlive(pid) {
				_ = removeRetry(path)
				continue
			}
			// A crash between the O_EXCL create and the JSON write leaves an
			// empty or unparseable numbered record: prune it once it outlives
			// the grace instead of counting a live PID:0 holder forever.
			if st, serr := os.Stat(path); serr == nil && now().Sub(st.ModTime()) > slotStaleGrace {
				_ = removeRetry(path)
				continue
			}
			live = append(live, Record{PID: pid, StartedAt: now()})
			continue
		}
		if !recordAliveFrom(r) {
			_ = removeRetry(path)
			continue
		}
		live = append(live, r)
	}
	sort.Slice(live, func(i, j int) bool { return live[i].StartedAt.Before(live[j].StartedAt) })
	return live, nil
}

// slotWaiterEntry pairs a live waiter record with its queue file path.
type slotWaiterEntry struct {
	path   string
	waiter Waiter
}

// liveSlotWaiters lists live waiter records in FIFO order (filenames carry a
// monotonic nanosecond stamp), pruning dead waiters so a killed waiter
// blocks nobody. An unreadable record is treated as alive and kept, matching
// firstWaiter semantics.
func liveSlotWaiters(gate string) ([]slotWaiterEntry, error) {
	dir := slotWaitersDir(gate)
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if !e.IsDir() {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	var live []slotWaiterEntry
	for _, name := range names {
		path := filepath.Join(dir, name)
		var w Waiter
		if readJSON(path, &w) == nil && w.PID > 0 && !recordAlive(w.PID, w.StartKey) {
			_ = removeRetry(path)
			continue
		}
		live = append(live, slotWaiterEntry{path: path, waiter: w})
	}
	return live, nil
}

// slotSnapshot prunes and reads both sides of the gate at one instant.
func slotSnapshot(opts SlotOptions, now func() time.Time, wpath string) (SlotStatus, error) {
	holders, err := liveSlotHolders(opts.GateDir, now)
	if err != nil {
		return SlotStatus{}, err
	}
	waiters, err := liveSlotWaiters(opts.GateDir)
	if err != nil {
		return SlotStatus{}, err
	}
	st := SlotStatus{Limit: opts.Limit, Holders: holders, HolderCount: len(holders)}
	if len(holders) > 0 {
		oldest := holders[0]
		st.OldestPID = oldest.PID
		st.OldestAge = now().Sub(oldest.StartedAt)
	}
	for i, e := range waiters {
		if e.path == wpath {
			st.QueuePosition = i + 1
			break
		}
	}
	return st, nil
}

// claimSlotNumber commits one numbered slot file atomically via
// slotClaimCreate (O_EXCL): ErrExist means that slot number is already
// taken and the caller must try the next number. The exclusive create is
// the whole commit — no temp file, no rename — so two waiters racing on the
// same number can never both become holders, and with only Limit distinct
// numbered files the live holder count can never exceed the limit in any
// interleaving. The token embeds pid, timestamp and a process-local
// counter, letting Release remove only this acquisition's file.
func claimSlotNumber(dir string, i int, opts SlotOptions, now func() time.Time, startKey string) (*SlotHandle, error) {
	ts := now()
	pid := os.Getpid()
	seq := slotTokenCounter.Add(1)
	token := fmt.Sprintf("%d-%d-%d", pid, ts.UnixNano(), seq)
	// Checkout (cwd) is recorded for diagnostics only; nothing branches on it.
	rec := Record{
		PID:       pid,
		Command:   opts.Command,
		StartedAt: ts,
		Checkout:  opts.Checkout,
		Token:     token,
		StartKey:  startKey,
	}
	if rec.Checkout == "" {
		rec.Checkout, _ = os.Getwd()
	}
	final := filepath.Join(dir, fmt.Sprintf("slot-%d.json", i))
	if err := slotClaimCreate(final, rec); err != nil {
		return nil, err
	}
	return &SlotHandle{path: final, token: token, gateDir: opts.GateDir}, nil
}

// AcquireSlot blocks until this process holds one of opts.Limit slots, ctx is
// done, or opts.Wait expires. Only the FIFO head may claim a numbered slot
// file (fairness), and the claim itself is an atomic exclusive create, so
// with only Limit distinct numbered files the holder count never exceeds the
// limit in any interleaving. The poll interval is bounded at 150ms (package
// pollInterval) and status reporting at one minute, so waiting costs are
// bounded without a daemon.
func AcquireSlot(ctx context.Context, opts SlotOptions) (*SlotHandle, bool, error) {
	if opts.Limit <= 0 {
		return nil, false, errors.New("slot limit must be greater than zero")
	}
	if strings.TrimSpace(opts.GateDir) == "" {
		return nil, false, errors.New("slot gate directory must not be empty")
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	poll := opts.Poll
	if poll <= 0 {
		poll = pollInterval
	}
	statusEvery := opts.StatusInterval
	if statusEvery <= 0 {
		statusEvery = slotStatusInterval
	}
	holdersDir, waitersDir := slotHoldersDir(opts.GateDir), slotWaitersDir(opts.GateDir)
	if err := os.MkdirAll(holdersDir, 0o755); err != nil {
		return nil, false, fmt.Errorf("create slot holders directory: %w", err)
	}
	if err := os.MkdirAll(waitersDir, 0o755); err != nil {
		return nil, false, fmt.Errorf("create slot waiters directory: %w", err)
	}

	pid := os.Getpid()
	startKey, _ := processStartKey(pid)
	ts := now()
	wpath := filepath.Join(waitersDir,
		fmt.Sprintf("%020d-%010d-%d.json", ts.UnixNano(), pid, time.Now().UnixNano()))
	waiter := Waiter{PID: pid, Since: ts, Command: opts.Command, StartKey: startKey}
	if err := writeJSONExclusive(wpath, waiter); err != nil {
		return nil, false, err
	}
	// Retried like Acquire: a concurrent poller reading this file makes a
	// plain remove fail on Windows, and a stale record would head the FIFO.
	defer func() { _ = removeRetry(wpath) }()

	var timerC <-chan time.Time
	if opts.waitC != nil {
		timerC = opts.waitC
	} else if opts.Wait > 0 {
		timer := time.NewTimer(opts.Wait)
		defer timer.Stop()
		timerC = timer.C
	}
	var statusC <-chan time.Time
	if opts.statusC != nil {
		statusC = opts.statusC
	} else {
		ticker := time.NewTicker(statusEvery)
		defer ticker.Stop()
		statusC = ticker.C
	}

	first := true
	reportPending := opts.OnWait != nil
	for {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		holders, err := liveSlotHolders(opts.GateDir, now)
		if err != nil {
			return nil, false, err
		}
		if len(holders) < opts.Limit {
			head, err := firstWaiter(waitersDir)
			if err != nil {
				return nil, false, err
			}
			if head == wpath {
				if slotBeforeAdmit != nil {
					slotBeforeAdmit()
				}
				var h *SlotHandle
				for i := 0; i < opts.Limit; i++ {
					h, err = claimSlotNumber(holdersDir, i, opts, now, startKey)
					if err == nil {
						break
					}
					if errors.Is(err, os.ErrExist) || transientCreateError(err) {
						h = nil // Taken, or Windows delete-pending: try the next number.
						continue
					}
					return nil, false, err
				}
				if h != nil {
					// Leave the queue before anyone can observe us as both
					// holder and waiter. The record already sits in its
					// final numbered file; nothing to rewrite.
					_ = removeRetry(wpath)
					return h, !first, nil
				}
				// Every number below the limit was taken or transiently
				// uncreatable between the liveness read and our claim: keep
				// polling.
			}
		}
		if first {
			first = false
		}
		select {
		case <-ctx.Done():
			return nil, false, ctx.Err()
		case <-timerC:
			st, serr := slotSnapshot(opts, now, wpath)
			if serr != nil {
				return nil, false, serr
			}
			return nil, false, &SlotTimeoutError{Wait: opts.Wait, Status: st}
		case <-statusC:
			// A tick that lands after cancellation must not report.
			if err := ctx.Err(); err != nil {
				return nil, false, err
			}
			if opts.OnWait != nil {
				st, serr := slotSnapshot(opts, now, wpath)
				if serr != nil {
					return nil, false, serr
				}
				opts.OnWait(st)
			}
		case <-time.After(poll):
			// The first OnWait fires here, not on the failed attempt, so a
			// reported wait has always lasted at least one poll interval.
			if reportPending {
				reportPending = false
				st, serr := slotSnapshot(opts, now, wpath)
				if serr != nil {
					return nil, false, serr
				}
				opts.OnWait(st)
			}
		}
	}
}
