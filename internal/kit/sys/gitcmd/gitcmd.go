// Package gitcmd runs git child processes: the helpers of the `rush worktree`
// commands, and the hook-variable stripping every repository probe shares. It
// is a leaf so any layer can import it.
package gitcmd

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
)

var hookEnvVars = map[string]bool{
	"GIT_DIR": true, "GIT_WORK_TREE": true,
	"GIT_COMMON_DIR": true, "GIT_INDEX_FILE": true,
}

// WithoutHookEnv returns env without the git variables hooks export.
func WithoutHookEnv(env []string) []string {
	filtered := make([]string, 0, len(env))
	for _, entry := range env {
		if i := strings.IndexByte(entry, '='); i > 0 && hookEnvVars[entry[:i]] {
			continue
		}
		filtered = append(filtered, entry)
	}
	return filtered
}

// StripHookEnv gives cmd the process environment without the hook
// variables: rush is often launched from a git hook, and a stale GIT_DIR
// would redirect the call to another repository.
func StripHookEnv(cmd *exec.Cmd) {
	cmd.Env = WithoutHookEnv(os.Environ())
}

// Command builds `git <args>` rooted in dir with the hook variables stripped.
func Command(ctx context.Context, dir string, args ...string) *exec.Cmd {
	cmd := platform.Command(ctx, "git", args...)
	cmd.Dir = dir
	StripHookEnv(cmd)
	return cmd
}

// Output runs a command built by Command and returns its raw stdout. The
// error includes stderr and names args, so a caller may leave out global
// flags it added.
func Output(cmd *exec.Cmd, args []string) ([]byte, error) {
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, failure(args, cmd.Dir, stderr.String(), err)
	}
	return out, nil
}

// Bytes runs one git command in dir and returns its untrimmed stdout.
func Bytes(ctx context.Context, dir string, args ...string) ([]byte, error) {
	return Output(Command(ctx, dir, args...), args)
}

// In runs one git command in dir and returns its trimmed stdout.
func In(ctx context.Context, dir string, args ...string) (string, error) {
	out, err := Bytes(ctx, dir, args...)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(out)), nil
}

// Combined runs one git command in dir and returns its trimmed
// stdout+stderr, on failure too, so conflict messages can be parsed.
func Combined(ctx context.Context, dir string, args ...string) (string, error) {
	out, err := Command(ctx, dir, args...).CombinedOutput()
	trimmed := strings.TrimSpace(string(out))
	if err != nil {
		return trimmed, failure(args, dir, trimmed, err)
	}
	return trimmed, nil
}

// ExitCode extracts the exit code of a finished command; ok=false when it
// could not start or err is not an exit-status error.
func ExitCode(err error) (int, bool) {
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		return 0, false
	}
	return exitErr.ExitCode(), true
}

func failure(args []string, dir, output string, err error) error {
	if msg := strings.TrimSpace(output); msg != "" {
		return fmt.Errorf("git %s in %s failed: %s: %w",
			strings.Join(args, " "), dir, msg, err)
	}
	return fmt.Errorf("git %s in %s failed: %w",
		strings.Join(args, " "), dir, err)
}
