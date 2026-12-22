// VerifyConfig, the per-round verify runner (RunVerifyRound), the tail
// extractor (VerifyTail) and the fix-turn prompt (VerifyFixPrompt) behind
// `rush run --verify`.

package apprun

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/PHPCraftdream/rush/internal/app/apprun/review"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/fs/writescope"
	"github.com/PHPCraftdream/rush/internal/kit/sys/machinelock"
	"github.com/PHPCraftdream/rush/internal/kit/sys/shell"
)

// DefaultVerifyRounds is the fix-turn budget without --verify-rounds.
const DefaultVerifyRounds = 3

// DefaultVerifyTimeout is the per-round wall-clock bound without
// --verify-timeout.
const DefaultVerifyTimeout = 20 * time.Minute

// DefaultVerifyLock is the machine lock name without --verify-lock. The same
// name `rush lock run verify -- <command>` would serialize under.
const DefaultVerifyLock = "verify"

// verifyLockWait mirrors lockwrap's lockedOptions wait: a frozen holder is
// waited out (and stuck-handled by the lock itself), never failed fast.
const verifyLockWait = 2 * time.Hour

// VerifyTailMaxLines and VerifyTailMaxBytes bound the fix-turn tail and the
// envelope's verify entry: the last 200 lines or 16KB, whichever is smaller.
const (
	VerifyTailMaxLines = 200
	VerifyTailMaxBytes = 16 * 1024
)

// VerifyConfig is the parsed `rush run --verify` configuration. It travels
// from the CLI flags through RunOverrides into the loop.
type VerifyConfig struct {
	// Command is the shell source run after the agent's turn ends cleanly.
	Command string
	// Rounds is the total fix-turn budget: the verify runs at most Rounds+1
	// times (initial + one round per fix turn). 0 = verify once, no fix turn.
	Rounds int
	// Lock is the machine lock name (default DefaultVerifyLock).
	Lock string
	// Env is extra KEY=VAL entries layered over os.Environ().
	Env []string
	// PerRound is the per-round shell deadline (default DefaultVerifyTimeout).
	PerRound time.Duration
	// LockWait bounds the wait for the machine lock (default verifyLockWait,
	// 2h: a frozen holder is waited out, never failed fast). A caller may
	// shorten it; an acquire that outlives it fails the round (and, through
	// the loop, the run — fail-closed). 0 or negative = the default.
	LockWait time.Duration
	// Rows, when non-empty, runs several verification rows in one round,
	// strictly sequentially, stopping at the first failing row. A single
	// `--verify "<cmd>"` keeps Command set and Rows empty (today's shape).
	Rows []VerifyRow
	// Wrap, when non-empty, is a shell prefix prepended to every row command
	// (e.g. "capc 10"), applied inside the machine lock.
	Wrap string
}

// VerifyRow is one verification row: a named shell command with optional
// per-row cwd (relative to the run root), extra env entries and timeout.
type VerifyRow struct {
	Name    string
	Command string
	Cwd     string
	Env     []string
	Timeout time.Duration
}

// VerifyRound is the wire type for one verify round. Canonical location:
// the review package (it is a RunResult envelope field).
type VerifyRound = review.VerifyRound

// ParseVerifyEnv validates --verify-env entries: each must be KEY=VAL.
func ParseVerifyEnv(pairs []string) ([]string, error) {
	out := make([]string, 0, len(pairs))
	for _, pair := range pairs {
		key, _, ok := strings.Cut(pair, "=")
		if !ok || strings.TrimSpace(key) == "" {
			return nil, fmt.Errorf("--verify-env: %q is not KEY=VAL", pair)
		}
		out = append(out, pair)
	}
	return out, nil
}

// RunVerifyRound runs one verify round: acquire the named machine lock, then
// run cfg.Command in cwd under a per-round timeout. A failing command is NOT
// a Go error — it is a failing round (RC != 0). The error return is only for
// setup failures (the lock could not be acquired). The lock is released on
// every path.
func RunVerifyRound(ctx context.Context, cfg VerifyConfig, cwd string, round int) (VerifyRound, error) {
	entries, _, err := RunVerifyRoundRows(ctx, cfg, cwd, round)
	if len(entries) > 0 {
		return entries[0], err
	}
	return VerifyRound{Round: round, RC: -1}, err
}

// RowsMode reports whether the multi-row verify form is configured.
func (cfg VerifyConfig) RowsMode() bool { return len(cfg.Rows) > 0 }

// effectiveRows resolves the rows to run: the explicit Rows, or the single
// command as one row, or none.
func (cfg VerifyConfig) effectiveRows() []VerifyRow {
	if cfg.RowsMode() {
		return cfg.Rows
	}
	if cfg.Command != "" {
		return []VerifyRow{{Command: cfg.Command}}
	}
	return nil
}

// wrappedCommand applies the optional wrap prefix to a row command.
func (cfg VerifyConfig) wrappedCommand(cmd string) string {
	if wrap := strings.TrimSpace(cfg.Wrap); wrap != "" {
		return wrap + " " + cmd
	}
	return cmd
}

// rowTimeout resolves a row's deadline: per-row when set, per-round otherwise.
func (cfg VerifyConfig) rowTimeout(row VerifyRow) time.Duration {
	if row.Timeout > 0 {
		return row.Timeout
	}
	return cfg.perRound()
}

// ValidateVerifyRowCwd rejects a row cwd that escapes the run root: an
// absolute path, a drive/volume prefix, a leading separator, or any ".."
// segment. An empty cwd (inherit the run root) is valid.
func ValidateVerifyRowCwd(cwd string) error {
	if cwd == "" {
		return nil
	}
	// A drive prefix ("C:") is refused on every platform: a queued row may run elsewhere.
	hasDrive := len(cwd) > 1 && cwd[1] == ':'
	if filepath.IsAbs(cwd) || strings.HasPrefix(cwd, "/") || strings.HasPrefix(cwd, "\\") || hasDrive || filepath.VolumeName(cwd) != "" {
		return fmt.Errorf("cwd %q: must be a relative path inside the run root (no absolute path, no %q)", cwd, "..")
	}
	for _, seg := range strings.Split(strings.ReplaceAll(cwd, "\\", "/"), "/") {
		if seg == ".." {
			return fmt.Errorf("cwd %q: must be a relative path inside the run root (no absolute path, no %q)", cwd, "..")
		}
	}
	return nil
}

// validateVerifyRow checks one row's settings before the lock is taken.
func validateVerifyRow(index int, row VerifyRow) error {
	if strings.TrimSpace(row.Command) == "" {
		name := row.Name
		if name == "" {
			name = fmt.Sprintf("row-%d", index)
		}
		return fmt.Errorf("verify row %d (%s): empty command", index, name)
	}
	return ValidateVerifyRowCwd(row.Cwd)
}

// RunVerifyRoundRows runs one verify round: acquire the named machine lock
// ONCE for the round, then run the configured rows strictly sequentially,
// stopping at the first failing row. It returns one VerifyRound per executed
// row in order; failed reports whether the last executed row failed (RC != 0).
// A failing command is NOT a Go error; the error return is only for setup
// failures (invalid row settings, lock not acquired). The lock is released on
// every path.
func RunVerifyRoundRows(ctx context.Context, cfg VerifyConfig, cwd string, round int) (entries []VerifyRound, failed bool, err error) {
	rows := cfg.effectiveRows()
	if len(rows) == 0 {
		return nil, false, fmt.Errorf("verify: no rows configured")
	}
	for i, row := range rows {
		if e := validateVerifyRow(i+1, row); e != nil {
			return nil, false, e
		}
	}
	name := cfg.Lock
	if name == "" {
		name = DefaultVerifyLock
	}
	start := time.Now()
	wait := cfg.LockWait
	if wait <= 0 {
		wait = verifyLockWait
	}
	command := cfg.Command
	rowsMode := cfg.RowsMode()
	if rowsMode {
		command = fmt.Sprintf("%d verify rows", len(rows))
	}
	handle, err := machinelock.Acquire(ctx, name, machinelock.Record{
		PID:       os.Getpid(),
		Command:   command,
		StartedAt: time.Now().UTC(),
		Checkout:  cwd,
	}, wait)
	if err != nil {
		return []VerifyRound{{Round: round, RC: -1, DurationMS: time.Since(start).Milliseconds()}}, false, err
	}
	defer handle.Release()

	for i, row := range rows {
		rowStart := time.Now()
		rowCwd := cwd
		if row.Cwd != "" {
			rowCwd = filepath.Join(cwd, filepath.FromSlash(strings.ReplaceAll(row.Cwd, "\\", "/")))
		}
		timeout := cfg.rowTimeout(row)
		env := append(append([]string{}, cfg.Env...), row.Env...)
		rc, tail, timedOut := runVerifyRowShell(ctx, cfg.wrappedCommand(row.Command), rowCwd, env, timeout)
		rowName := row.Name
		if rowName == "" {
			rowName = fmt.Sprintf("row-%d", i+1)
		}
		if timedOut {
			rc = -1
			if rowsMode {
				tail = fmt.Sprintf("verify row %d (%s) timed out after %s", i+1, rowName, timeout)
			} else {
				tail = fmt.Sprintf("verify command timed out after %s", timeout)
			}
		}
		entry := VerifyRound{Round: round, RC: rc, Tail: tail, DurationMS: time.Since(rowStart).Milliseconds()}
		if !rowsMode {
			entry.DurationMS = time.Since(start).Milliseconds()
		} else {
			entry.Name = rowName
			entry.Row = i + 1
			entry.Cmd = row.Command
		}
		entries = append(entries, entry)
		if rc != 0 {
			failed = true
			break
		}
	}
	return entries, failed, nil
}

// runVerifyRowShell runs one row under its deadline and returns
// (exit code, combined tail, timed out).
func runVerifyRowShell(ctx context.Context, command, cwd string, env []string, timeout time.Duration) (int, string, bool) {
	roundCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var combined verifyBuffer
	shellErr := shell.Run(roundCtx, shell.RunOptions{
		Command: command,
		Cwd:     cwd,
		Env:     append(os.Environ(), env...),
		Stdout:  &combined,
		Stderr:  &combined,
	})
	if errors.Is(roundCtx.Err(), context.DeadlineExceeded) && ctx.Err() == nil {
		return -1, "", true
	}
	rc := 0
	if shellErr != nil {
		rc = shell.ExitCode(shellErr)
	}
	return rc, VerifyTail(combined.Bytes()), false
}

// perRound resolves the effective per-round deadline.
func (cfg VerifyConfig) perRound() time.Duration {
	if cfg.PerRound > 0 {
		return cfg.PerRound
	}
	return DefaultVerifyTimeout
}

// verifyBuffer collects the command's stdout and stderr into one combined
// stream for the tail.
type verifyBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (w *verifyBuffer) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.b.Write(p)
}

func (w *verifyBuffer) Bytes() []byte {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]byte(nil), w.b.Bytes()...)
}

// VerifyTail returns the last VerifyTailMaxLines lines of combined, capped at
// VerifyTailMaxBytes, UTF-8 safe: a partial trailing rune is dropped and
// invalid bytes never panic.
func VerifyTail(combined []byte) string {
	lines := strings.Split(string(combined), "\n")
	if len(lines) > VerifyTailMaxLines {
		lines = lines[len(lines)-VerifyTailMaxLines:]
	}
	tail := strings.Join(lines, "\n")
	b := []byte(tail)
	if len(b) > VerifyTailMaxBytes {
		b = b[len(b)-VerifyTailMaxBytes:]
	}
	for len(b) > 0 && !utf8.Valid(b) {
		b = b[1:]
	}
	return strings.TrimRight(string(b), "\r")
}

// VerifyFailureError is the verify_failed error after the fix-turn budget is spent.
func VerifyFailureError(cfg VerifyConfig, rounds int, failing VerifyRound) error {
	if failing.Row > 0 {
		return fmt.Errorf("verify command failed after %d round(s): row %d (%s): %s", rounds, failing.Row, failing.Name, failing.Cmd)
	}
	return fmt.Errorf("verify command failed after %d round(s): %s", rounds, cfg.Command)
}

// VerifyLockError is the verify_failed error when a round could not acquire the machine lock.
func VerifyLockError(cfg VerifyConfig, rounds int, failing VerifyRound, lockErr error) error {
	target := cfg.Command
	if failing.Row > 0 {
		target = fmt.Sprintf("row %d (%s): %s", failing.Row, failing.Name, failing.Cmd)
	}
	return fmt.Errorf("verify command failed after %d round(s): %s: lock: %v", rounds, target, lockErr)
}

// VerifyFixPrompt renders the fix turn's user prompt for a failing verify
// round: it names the command, the round, the exit code and carries the
// tail. It never includes the lock name or the verify env (the agent must
// not try to reproduce the harness's run itself).
func VerifyFixPrompt(cfg VerifyConfig, round VerifyRound) string {
	var b strings.Builder
	if round.Row > 0 {
		fmt.Fprintf(&b, "The verification command for this run failed (round %d, row %d (%s), exit code %d).\n", round.Round, round.Row, round.Name, round.RC)
		fmt.Fprintf(&b, "Command: %s\n", round.Cmd)
	} else {
		fmt.Fprintf(&b, "The verification command for this run failed (round %d, exit code %d).\n", round.Round, round.RC)
		fmt.Fprintf(&b, "Command: %s\n", cfg.Command)
	}
	b.WriteString("Fix the cause of the failure in the code. Do not weaken, skip or remove the check itself. Do not attempt to run the verification command yourself; it is run by the harness after your turn ends.\n")
	fmt.Fprintf(&b, "Output tail:\n```\n%s\n```\n", round.Tail)
	return b.String()
}

// VerifyRoleEligible reports that a run's model role may verify: a
// reviewer-only role edits nothing, so there is nothing to verify.
func VerifyRoleEligible(role config.SelectedModelType) bool {
	return role != config.SelectedModelTypeReviewer
}

// ApplyScopeViolations records the violation on the envelope and returns
// the typed error (exit code 1) that drives the non-zero process exit.
func ApplyScopeViolations(r *review.RunResult, violations []writescope.Violation, reverted []string, refused []writescope.RevertRefusal) error {
	err := &writescope.ViolationError{Violations: violations}
	if r == nil {
		return err
	}
	r.ScopeViolations = violations
	r.ScopeReverted = reverted
	r.ScopeRevertRefused = refused
	r.ExitReason = "scope_violation"
	if r.Error == "" {
		r.Error = err.Error()
	}
	return err
}
