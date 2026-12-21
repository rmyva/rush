package run

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/sys/machinelock"
)

const (
	slotGateDirName           = "run-slots"
	slotWaitTimeoutExitReason = "slot_wait_timeout"
	defaultSlotWait           = 4 * time.Hour
)

// SlotWaitTimeoutError is returned when --slot-wait expires before a slot
// is granted. Exit code 1, the generic run-error code, like the other
// non-success exit reasons.
type SlotWaitTimeoutError struct {
	Message string
	JSON    bool // stdout already carries the JSON envelope; the CLI error handler must not print again
}

func (e SlotWaitTimeoutError) Error() string { return e.Message }

// ExitCode returns 1. It is NOT dead code: cmdkit/out consumes it through
// its anonymous exit-coder interface (interface{ ExitCode() int } in
// internal/serve/cmd/cli/cmdkit/out/exitcode.go, reached from cli/execute.go)
// to pick the CLI exit code, and run_limits_test.go asserts it directly.
func (e SlotWaitTimeoutError) ExitCode() int { return 1 }

// parseSlotWait parses --slot-wait: "" or invalid is an error; "0" is no
// bound; a bare number is minutes (like rush lock run); otherwise a Go
// duration. Negative values are errors.
func parseSlotWait(raw string) (time.Duration, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, fmt.Errorf("--slot-wait: empty value (use e.g. 4h, 30m, 90, or 0 for no bound)")
	}
	if raw == "0" {
		return 0, nil
	}
	if n, err := strconv.Atoi(raw); err == nil {
		// A bare number is minutes (matching rush lock run's convention).
		if n < 0 {
			return 0, fmt.Errorf("--slot-wait: negative duration %q", raw)
		}
		return time.Duration(n) * time.Minute, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("--slot-wait: invalid duration %q (use e.g. 4h, 30m, 90, or 0 for no bound)", raw)
	}
	if d < 0 {
		return 0, fmt.Errorf("--slot-wait: negative duration %q", raw)
	}
	return d, nil
}

// runSlotGateDir is where the machine-wide gate lives: inside the global
// data directory shared across projects (RUSH_GLOBAL_DATA / --global-dir),
// so lanes in different checkouts see the same line.
func runSlotGateDir() string {
	return filepath.Join(filepath.Dir(config.GlobalConfigData()), slotGateDirName)
}

// slotHolderCommand describes this process in holder records and timeout
// messages. It is a pure function of the session/worktree labels and never
// returns any other argument text — in particular never the prompt — because
// the record lands in the machine-wide gate dir and other runs' timeout
// messages.
func slotHolderCommand(sessionID, worktreeSlug string) string {
	switch {
	case worktreeSlug != "":
		return "rush run worktree=" + worktreeSlug
	case sessionID != "":
		return "rush run session=" + sessionID
	default:
		return "rush run"
	}
}

// acquireRunSlot enforces the ceiling when limit > 0. With limit == 0 it
// touches NOTHING: no gate directory, no files, no delay (byte-for-byte
// today's behavior). It returns a release func (nil when no slot was
// taken; caller defers it) and slotWaitMs (0 when there was no wait; at
// least 1 when the run waited, so the additive envelope field is never
// omitted for a real wait). A SlotTimeoutError becomes a
// SlotWaitTimeoutError with the gate's message naming the holders; in
// JSON mode it first writes the envelope
// {exit_reason:"slot_wait_timeout", error:<msg>, slot_wait_ms:<ms>,
// tool_calls:[], usage:{}} to stdout (one line, like writeStoppedEnvelope
// in run_helpers.go) and sets JSON=true. ctx cancellation returns the ctx
// error wrapped as "cancelled while waiting for a run slot: %w" — the
// waiter record is already removed by the gate's defer, so a later run is
// never blocked by it. sessionID/worktreeSlug come from the already-parsed
// --session/--worktree flag values and are the ONLY run identity written
// into holder records (privacy: never the prompt or any other argument).
func acquireRunSlot(ctx context.Context, cmd *cobra.Command, limit int, slotWait time.Duration, asJSON bool,
	sessionID, worktreeSlug string,
) (release func(), slotWaitMs int64, err error) {
	if limit <= 0 {
		return nil, 0, nil
	}
	gateDir := runSlotGateDir()
	waitStart := time.Now()
	reportWait := func(st machinelock.SlotStatus) {
		oldestPID, oldestAge := 0, time.Duration(0)
		if len(st.Holders) > 0 {
			oldestPID = st.Holders[0].PID
			oldestAge = time.Since(st.Holders[0].StartedAt).Round(time.Second)
		}
		fmt.Fprintf(cmd.ErrOrStderr(),
			"rush run: waiting for a run slot: holders=%d oldest_pid=%d oldest_age=%s queue_position=%d limit=%d\n",
			st.HolderCount, oldestPID, oldestAge, st.QueuePosition, st.Limit)
	}
	handle, waited, err := machinelock.AcquireSlot(ctx, machinelock.SlotOptions{
		GateDir:  gateDir,
		Limit:    limit,
		Wait:     slotWait,
		Command:  slotHolderCommand(sessionID, worktreeSlug),
		Checkout: mustCwd(),
		OnWait:   reportWait,
	})
	if err != nil {
		var slotTimeout *machinelock.SlotTimeoutError
		if errors.As(err, &slotTimeout) {
			msg := slotTimeout.Error()
			// AcquireSlot returns waited=false on the timeout exit even though a
			// real wait happened, so compute the elapsed wait directly.
			ms := slotWaitMsFor(waitStart, true)
			if asJSON {
				if encErr := writeSlotWaitTimeoutEnvelope(cmd, msg, ms); encErr != nil {
					return nil, ms, encErr
				}
				return nil, ms, SlotWaitTimeoutError{Message: msg, JSON: true}
			}
			return nil, ms, SlotWaitTimeoutError{Message: msg}
		}
		if ctx.Err() != nil {
			return nil, 0, fmt.Errorf("cancelled while waiting for a run slot: %w", ctx.Err())
		}
		return nil, 0, err
	}
	if handle == nil {
		return nil, 0, nil
	}
	ms := slotWaitMsFor(waitStart, waited)
	return func() { _ = handle.Release() }, ms, nil
}

// slotWaitMsFor converts a real wait into the envelope's slot_wait_ms
// field: 0 unless the slot was granted after at least one full poll
// interval (machinelock.SlotPollInterval), so waits shorter than one poll
// are indistinguishable from no wait and the field stays omitted; otherwise
// at least 1, so a real wait is never omitted from the JSON envelope.
func slotWaitMsFor(start time.Time, waited bool) int64 {
	if !waited || time.Since(start) < machinelock.SlotPollInterval() {
		return 0
	}
	if ms := time.Since(start).Milliseconds(); ms > 0 {
		return ms
	}
	return 1
}

// mustCwd is the checkout recorded in holder records; an unreadable cwd
// falls back to an empty string rather than failing the gate.
func mustCwd() string {
	cwd, _ := os.Getwd()
	return cwd
}

// writeSlotWaitTimeoutEnvelope prints the slot-wait-timeout exit envelope
// to stdout in JSON mode, mirroring writeStoppedEnvelope's one-line shape.
func writeSlotWaitTimeoutEnvelope(cmd *cobra.Command, msg string, ms int64) error {
	result := app.RunResult{
		ExitReason: slotWaitTimeoutExitReason,
		Error:      msg,
		SlotWaitMs: ms,
		ToolCalls:  []app.ToolCallStat{},
		Usage:      app.UsageInfo{},
	}
	b, err := json.Marshal(result)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(cmd.OutOrStdout(), string(b))
	return err
}
