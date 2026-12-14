package machinelock

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestForceSafeCommand(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		argv []string
		want bool
	}{
		"go test":            {[]string{"go", "test", "./..."}, true},
		"go exe path":        {[]string{filepath.Join("opt", "go", "bin", "go.exe"), "build"}, true},
		"capm wrapper":       {[]string{"capm", "2g", "go", "test"}, true},
		"env and capm":       {[]string{"env", "GOMEMLIMIT=700MiB", "capm", "3g", "go", "vet"}, true},
		"golangci-lint":      {[]string{"golangci-lint", "run"}, true},
		"cargo":              {[]string{"capc", "10", "cargo", "clippy"}, true},
		"unknown program":    {[]string{"psql", "-f", "migrate.sql"}, false},
		"shell":              {[]string{"sh", "-c", "go test"}, false},
		"sleep":              {[]string{"sleep", "30"}, false},
		"wrapper only":       {[]string{"capm", "2g"}, false},
		"wrapper size short": {[]string{"capm"}, false},
		"empty":              {nil, false},
	} {
		require.Equal(t, tc.want, forceSafeCommand(tc.argv), name)
	}
}

func TestStuckAutoForcesKnownBuildTool(t *testing.T) {
	isolateLockEnv(t)
	exe, err := os.Executable()
	require.NoError(t, err)
	goName := "go"
	if runtime.GOOS == "windows" {
		goName += ".exe"
	}
	goCopy := filepath.Join(t.TempDir(), goName)
	body, err := os.ReadFile(exe)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(goCopy, body, 0o755))
	stderr, err := os.CreateTemp(t.TempDir(), "stderr-*")
	require.NoError(t, err)
	defer stderr.Close()
	name := "stuck-auto-tool-" + uniqueSuffix(t)
	argv := []string{goCopy, "-test.run=TestMachinelockFixtureIdle$", "-test.timeout=2m"}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, runErr := RunWithOptions(ctx, name, Record{Command: "go fixture"}, Options{Wait: time.Second, Idle: time.Second, Grace: 200 * time.Millisecond, OnStuck: StuckAuto}, argv, os.Stdout, stderr)
	require.NoError(t, runErr)
	output := readAll(t, stderr)
	require.NotContains(t, output, "Force-kill skipped")
	var holder Record
	require.ErrorIs(t, readJSON(filepath.Join(lockDir(name), "holder.json"), &holder), os.ErrNotExist)
}

func TestStuckAutoKeepsForceRefusedForUnknownCommand(t *testing.T) {
	isolateLockEnv(t)
	name := "stuck-auto-unknown-" + uniqueSuffix(t)
	stderr, err := os.CreateTemp(t.TempDir(), "stderr-*")
	require.NoError(t, err)
	defer stderr.Close()
	argv := []string{"sh", "-c", "trap '' TERM; sleep 30 & wait"}
	if runtime.GOOS == "windows" {
		argv = []string{"cmd", "/c", "waitfor /T 60 " + strings.ReplaceAll(uniqueSuffix(t), "-", "") + " >NUL 2>&1"}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2500*time.Millisecond)
	defer cancel()
	_, runErr := RunWithOptions(ctx, name, Record{Command: "stalled process tree"}, Options{Wait: time.Second, Idle: time.Second, Grace: 100 * time.Millisecond, OnStuck: StuckAuto}, argv, os.Stdout, stderr)
	require.ErrorIs(t, runErr, context.DeadlineExceeded)
	require.Contains(t, readAll(t, stderr), "Force-kill skipped: command class is not declared --force-safe.")
	var holder Record
	require.NoError(t, readJSON(filepath.Join(lockDir(name), "holder.json"), &holder))
	forceStopPID(holder.PID)
	_ = os.Remove(filepath.Join(lockDir(name), "holder.json"))
}

func readAll(t *testing.T, f *os.File) string {
	t.Helper()
	require.NoError(t, f.Sync())
	_, err := f.Seek(0, 0)
	require.NoError(t, err)
	b, err := io.ReadAll(f)
	require.NoError(t, err)
	return string(b)
}
