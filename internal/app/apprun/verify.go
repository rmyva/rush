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
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/PHPCraftdream/rush/internal/app/apprun/review"
	"github.com/PHPCraftdream/rush/internal/config"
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
	name := cfg.Lock
	if name == "" {
		name = DefaultVerifyLock
	}
	start := time.Now()
	wait := cfg.LockWait
	if wait <= 0 {
		wait = verifyLockWait
	}
	handle, err := machinelock.Acquire(ctx, name, machinelock.Record{
		PID:       os.Getpid(),
		Command:   cfg.Command,
		StartedAt: time.Now().UTC(),
		Checkout:  cwd,
	}, wait)
	if err != nil {
		return VerifyRound{Round: round, RC: -1, DurationMS: time.Since(start).Milliseconds()}, err
	}
	defer handle.Release()

	rc, tail, timedOut := runVerifyShell(ctx, cfg, cwd)
	if timedOut {
		rc = -1
		tail = fmt.Sprintf("verify command timed out after %s", cfg.perRound())
	}
	return VerifyRound{
		Round:      round,
		RC:         rc,
		Tail:       tail,
		DurationMS: time.Since(start).Milliseconds(),
	}, nil
}

// runVerifyShell runs the command under the per-round deadline and returns
// (exit code, combined tail, timed out).
func runVerifyShell(ctx context.Context, cfg VerifyConfig, cwd string) (int, string, bool) {
	roundCtx, cancel := context.WithTimeout(ctx, cfg.perRound())
	defer cancel()
	var combined verifyBuffer
	shellErr := shell.Run(roundCtx, shell.RunOptions{
		Command: cfg.Command,
		Cwd:     cwd,
		Env:     append(os.Environ(), cfg.Env...),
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

// VerifyFixPrompt renders the fix turn's user prompt for a failing verify
// round: it names the command, the round, the exit code and carries the
// tail. It never includes the lock name or the verify env (the agent must
// not try to reproduce the harness's run itself).
func VerifyFixPrompt(cfg VerifyConfig, round VerifyRound) string {
	var b strings.Builder
	fmt.Fprintf(&b, "The verification command for this run failed (round %d, exit code %d).\n", round.Round, round.RC)
	fmt.Fprintf(&b, "Command: %s\n", cfg.Command)
	b.WriteString("Fix the cause of the failure in the code. Do not weaken, skip or remove the check itself. Do not attempt to run the verification command yourself; it is run by the harness after your turn ends.\n")
	fmt.Fprintf(&b, "Output tail:\n```\n%s\n```\n", round.Tail)
	return b.String()
}

// VerifyRoleEligible reports that a run's model role may verify: a
// reviewer-only role edits nothing, so there is nothing to verify.
func VerifyRoleEligible(role config.SelectedModelType) bool {
	return role != config.SelectedModelTypeReviewer
}
