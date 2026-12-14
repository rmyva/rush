package lockwrap

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/machinelock"
	"github.com/stretchr/testify/require"
)

func isolateLockEnv(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	t.Setenv("TMP", dir)
	t.Setenv("TEMP", dir)
}

// cwdArgv returns an argv that prints the process working directory.
func cwdArgv() []string {
	if runtime.GOOS == "windows" {
		return []string{"cmd", "/c", "cd"}
	}
	return []string{"sh", "-c", "pwd"}
}

// sameDir compares a directory against raw child stdout: it trims line
// terminators (`pwd`/`cd` print a trailing newline, CRLF on Windows) and
// resolves through EvalSymlinks so Windows 8.3 short names (RUNNER~1 style
// temp dirs) compare equal to their long form.
func sameDir(t *testing.T, want, output string) bool {
	t.Helper()
	got := strings.TrimSpace(output)
	rw, err := filepath.EvalSymlinks(want)
	require.NoError(t, err)
	rg, err := filepath.EvalSymlinks(got)
	require.NoError(t, err)
	return filepath.Clean(rw) == filepath.Clean(rg)
}

func TestRunLockedCommandRunsInRequestedCheckout(t *testing.T) {
	isolateLockEnv(t)
	checkout := t.TempDir()
	other := t.TempDir()
	t.Chdir(other)
	stdout, stderr, code, err := RunLockedCommand(context.Background(), "lockwrap-cwd-test", "cwd", checkout, cwdArgv())
	require.NoError(t, err)
	require.Equal(t, 0, code, "stderr: %s", stderr)
	require.True(t, sameDir(t, checkout, stdout), "locked process cwd %q must be checkout %q", stdout, checkout)
}

func TestRunLockedCommandRelativePathsResolveInCheckout(t *testing.T) {
	isolateLockEnv(t)
	checkout := t.TempDir()
	other := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(checkout, "in.txt"), []byte("payload"), 0o644))
	t.Chdir(other)
	require.NoError(t, os.WriteFile(filepath.Join(other, "in.txt"), []byte("caller payload"), 0o644))
	var argv []string
	if runtime.GOOS == "windows" {
		argv = []string{"cmd", "/c", "copy", "in.txt", "out.txt"}
	} else {
		argv = []string{"sh", "-c", "cat in.txt > out.txt"}
	}
	stdout, stderr, code, err := RunLockedCommand(context.Background(), "lockwrap-relpath-test", "relpath", checkout, argv)
	require.NoError(t, err)
	require.Equal(t, 0, code, "stdout: %s stderr: %s", stdout, stderr)
	require.NoFileExists(t, filepath.Join(other, "out.txt"), "relative write must not land in the caller directory")
	got, readErr := os.ReadFile(filepath.Join(checkout, "out.txt"))
	require.NoError(t, readErr, "relative write must land in the requested checkout")
	require.Equal(t, "payload", string(got))
}

func TestRunLockedCommandEmptyCheckoutUsesCallerDirectory(t *testing.T) {
	isolateLockEnv(t)
	// Empty checkout keeps the historic caller-cwd behavior: the process runs
	// in os.Getwd() and the lock metadata records the same directory.
	caller := t.TempDir()
	t.Chdir(caller)
	stdout, stderr, code, err := RunLockedCommand(context.Background(), "lockwrap-unwrapped-cwd-test", "cwd", "", cwdArgv())
	require.NoError(t, err)
	require.Equal(t, 0, code, "stderr: %s", stderr)
	require.True(t, sameDir(t, caller, stdout), "empty checkout must keep caller cwd, got %q", stdout)
}

func TestRunLockedCommandExitCode(t *testing.T) {
	isolateLockEnv(t)
	raw, argv := "sh -c \"exit 3\"", []string{"sh", "-c", "exit 3"}
	if runtime.GOOS == "windows" {
		raw, argv = "cmd /c exit 3", []string{"cmd", "/c", "exit", "3"}
	}
	stdout, stderr, code, err := RunLockedCommand(context.Background(), "lane117-exit-code-test", raw, t.TempDir(), argv)
	require.NoError(t, err)
	require.Equal(t, 3, code)
	require.Empty(t, stdout)
	require.Empty(t, stderr)
}

func TestLockWrapCommandEligibility(t *testing.T) {
	wrap, name := Decision([]string{"exact:cmd /c exit 0"}, "cmd /c exit 0", false, false)
	require.True(t, wrap)
	require.Equal(t, "cmd-c-exit-0", name)
	wrap, _ = Decision([]string{"cmd"}, "cmd /c exit 0", true, false)
	require.False(t, wrap)
	wrap, _ = Decision([]string{"cmd"}, "cmd /c exit 0", false, false)
	require.True(t, wrap)
}

func TestLockedOptionsStopFrozenHolder(t *testing.T) {
	t.Parallel()
	options := lockedOptions()
	require.Equal(t, machinelock.StuckAuto, options.OnStuck)
	require.Equal(t, 10*time.Minute, options.Idle)
}
