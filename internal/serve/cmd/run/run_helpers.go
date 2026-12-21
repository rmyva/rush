package run

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/app/apprun"
	"github.com/PHPCraftdream/rush/internal/config"
	stopctl "github.com/PHPCraftdream/rush/internal/kit/fs/stopcontrol"
	"github.com/spf13/cobra"
)

// CheckNewWork refuses new work before commands initialize providers or sessions.
func CheckNewWork(cmd *cobra.Command) error {
	stopped, ok, err := stopctl.Check("")
	if err != nil {
		return err
	}
	if ok {
		return refuseNewWork(cmd, stopped)
	}
	if flag := cmd.Flags().Lookup("worktree"); flag != nil && flag.Value.String() != "" {
		return nil
	}

	cwd, err := absoluteCwd(cmd)
	if err != nil {
		return err
	}
	return CheckLocalStop(cmd, cwd, dataFlag(cmd))
}

// CheckNewWorkForLock uses the configured workspace data directory and is checked before queueing.
func CheckNewWorkForLock(cmd *cobra.Command) error {
	stopped, ok, err := stopctl.Check("")
	if err != nil {
		return err
	}
	if ok {
		return refuseNewWork(cmd, stopped)
	}
	cwd, err := absoluteCwd(cmd)
	if err != nil {
		return err
	}
	dataDir, err := config.ResolveDataDirectory(cwd, dataFlag(cmd))
	if err != nil {
		// A malformed config has historically not stopped lock admission.
		return nil
	}
	return CheckStopAtDataDir(cmd, dataDir)
}

// CheckLocalStop checks the stop marker for the effective workspace data
// directory without changing process state. Call again after selecting a
// worktree-specific data directory.
func CheckLocalStop(cmd *cobra.Command, cwd, dataDirFlag string) error {
	dataDir, err := config.ResolveDataDirectory(cwd, dataDirFlag)
	if err != nil {
		return err
	}
	return CheckStopAtDataDir(cmd, dataDir)
}

// CheckWorktreeStop rechecks admission after changing into a run worktree.
// Explicit data-dir paths are resolved relative to that active worktree; an
// implicit worktree store follows the same configuration resolution as run setup.
func CheckWorktreeStop(cmd *cobra.Command, cwd, dataDirFlag string) error {
	if dataDirFlag != "" {
		dataDir := dataDirFlag
		if !filepath.IsAbs(dataDir) {
			dataDir = filepath.Join(cwd, dataDir)
		}
		return CheckStopAtDataDir(cmd, dataDir)
	}
	return CheckLocalStop(cmd, cwd, "")
}

// CheckStopAtDataDir is the final admission gate for an already-resolved
// data directory (including worktree isolated stores).
func CheckStopAtDataDir(cmd *cobra.Command, dataDir string) error {
	stopped, ok, err := stopctl.Check(dataDir)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}
	return refuseNewWork(cmd, stopped)
}

// lateStopSeam runs between the early admission check and the final one in
// RunE; tests set it to stop the workspace in that window. Production leaves it nil.
var lateStopSeam func()

// runWithFinalStopCheck keeps the final admission check immediately before
// entering the provider call. The before hook is a test seam for the late-stop
// race; remove neither this recheck nor its placement without revisiting it.
func runWithFinalStopCheck(cmd *cobra.Command, dataDir string, before func(), call func() (*app.RunResult, error)) (*app.RunResult, error) {
	if before != nil {
		before()
	}
	if err := CheckStopAtDataDir(cmd, dataDir); err != nil {
		return nil, err
	}
	return call()
}

func dataFlag(cmd *cobra.Command) string {
	if flag := cmd.Flags().Lookup("data-dir"); flag != nil {
		return flag.Value.String()
	}
	return ""
}

func absoluteCwd(cmd *cobra.Command) (string, error) {
	cwdFlag := ""
	if flag := cmd.Flags().Lookup("cwd"); flag != nil {
		cwdFlag = flag.Value.String()
	}
	if cwdFlag == "" {
		var err error
		cwdFlag, err = os.Getwd()
		if err != nil {
			return "", fmt.Errorf("resolve current directory: %w", err)
		}
	}
	cwd, err := filepath.Abs(cwdFlag)
	if err != nil {
		return "", fmt.Errorf("resolve current directory: %w", err)
	}
	return cwd, nil
}

func refuseNewWork(cmd *cobra.Command, stopped stopctl.Stop) error {
	message := stopctl.Format(stopped)
	jsonMode, _ := cmd.Flags().GetBool("json")
	if jsonMode {
		return writeStoppedEnvelope(cmd, message)
	}
	return StopError{Message: message}
}

func writeStoppedEnvelope(cmd *cobra.Command, message string) error {
	result := app.RunResult{ExitReason: "stopped", Error: message, ToolCalls: []app.ToolCallStat{}, Usage: app.UsageInfo{}}
	b, err := json.Marshal(result)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(cmd.OutOrStdout(), string(b))
	if err != nil {
		return err
	}
	return StopError{Message: message, JSON: true}
}

type StopError struct {
	Message string
	JSON    bool
}

func (e StopError) Error() string { return e.Message }
func (e StopError) ExitCode() int { return 75 }

// parseDurationFlexible parses a duration string that can be a plain integer
// (interpreted as seconds) or a Go duration string (e.g. "30s", "5m", "1h").
func parseDurationFlexible(s string) (time.Duration, error) {
	if s == "" || s == "0" {
		return 0, nil
	}
	if n, err := strconv.Atoi(s); err == nil {
		return time.Duration(n) * time.Second, nil
	}
	return time.ParseDuration(s)
}

// defaultHardKillTimeout is the default wall-clock cap of `rush run` when the
// operator does NOT pass --timeout (or passes --timeout 0): a graceful deadline
// like --timeout (installRunDeadline), whose hard-kill grace is the zombie
// backstop. 6h is long enough for ordinary work and short enough that a wedged
// process does not hold its session lock across days; a longer wait (a soak
// test) needs an explicit --timeout.
const defaultHardKillTimeout = 6 * time.Hour

// idleTimeoutDisabledSentinel stands in for "no inactivity backstop" when
// the operator passes --idle-timeout 0: the underlying stream watchdog has
// no native off-switch, only a threshold, so a duration long enough to
// never practically fire (well short of overflowing time.Time arithmetic)
// serves the same purpose. The run is still eventually bounded by
// --timeout (if set) and the default wall-clock cap.
const idleTimeoutDisabledSentinel = 100 * 365 * 24 * time.Hour

// resolveDefaultHardTimeout resolves the default hard-kill backstop duration
// from the RUSH_RUN_DEFAULT_HARD_TIMEOUT env var, falling back to
// defaultHardKillTimeout when the env var is unset, empty, or holds an
// unparseable / non-positive value. It NEVER returns an error: a malformed env
// var must not error out a run, it just silently falls back to the hardcoded
// default. Extracted as a pure function so it is directly unit-testable.
func resolveDefaultHardTimeout(envVal string) time.Duration {
	envVal = strings.TrimSpace(envVal)
	if envVal == "" {
		return defaultHardKillTimeout
	}
	d, err := parseDurationFlexible(envVal)
	if err != nil || d <= 0 {
		return defaultHardKillTimeout
	}
	return d
}

// parseTokenCount parses a token count string with optional k/M suffix.
// e.g. "500000", "100k", "1M" → int64.
func parseTokenCount(s string) (int64, error) {
	if s == "" {
		return 0, nil
	}
	s = strings.TrimSpace(s)
	multiplier := int64(1)
	switch {
	case strings.HasSuffix(s, "M") || strings.HasSuffix(s, "m"):
		multiplier = 1_000_000
		s = s[:len(s)-1]
	case strings.HasSuffix(s, "K") || strings.HasSuffix(s, "k"):
		multiplier = 1_000
		s = s[:len(s)-1]
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid token count %q", s)
	}
	return n * multiplier, nil
}

// resolveVerifyFlags validates the --verify* flags into the run's
// VerifyConfig: nil (feature off) without --verify, otherwise defaults
// applied and --verify-env / --verify-timeout / --verify-rounds checked.
func resolveVerifyFlags(cfg apprun.VerifyConfig, timeoutFlag string) (*apprun.VerifyConfig, error) {
	if cfg.Command == "" {
		return nil, nil
	}
	env, err := apprun.ParseVerifyEnv(cfg.Env)
	if err != nil {
		return nil, err
	}
	cfg.Env = env
	if cfg.Rounds < 0 {
		return nil, fmt.Errorf("--verify-rounds: must be zero or greater")
	}
	if cfg.Lock == "" {
		cfg.Lock = apprun.DefaultVerifyLock
	}
	if timeoutFlag != "" {
		d, err := parseDurationFlexible(timeoutFlag)
		if err != nil {
			return nil, fmt.Errorf("--verify-timeout: %w", err)
		}
		cfg.PerRound = d
	}
	return &cfg, nil
}
