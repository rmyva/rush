// Unit tests for `rush run --verify` helpers: the tail extractor, the
// --verify-env parser, the fix prompt, and one real round through
// shell.Run under the machine lock.

package apprun

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/machinelock"
	"github.com/stretchr/testify/require"
)

func TestVerifyTail(t *testing.T) {
	t.Parallel()
	t.Run("keeps the last 200 lines", func(t *testing.T) {
		t.Parallel()
		var lines []string
		for i := 0; i < 300; i++ {
			lines = append(lines, strings.Repeat("a", 5))
		}
		tail := VerifyTail([]byte(strings.Join(lines, "\n")))
		require.Equal(t, 200, strings.Count(tail, "\n")+1)
	})
	t.Run("caps at 16KB from the end", func(t *testing.T) {
		t.Parallel()
		big := strings.Repeat("x", 40*1024)
		tail := VerifyTail([]byte(big))
		require.LessOrEqual(t, len(tail), 16*1024)
		require.True(t, strings.HasSuffix(tail, big[len(big)-100:]))
	})
	t.Run("drops a partial trailing multibyte rune", func(t *testing.T) {
		t.Parallel()
		// "héllo" with a cut in the middle of the é byte sequence.
		bad := append([]byte("hello "), 0xC3) // partial é
		require.NotPanics(t, func() { VerifyTail(bad) })
		tail := VerifyTail(append(bad, []byte(strings.Repeat("y", 20000))...))
		require.LessOrEqual(t, len(tail), 16*1024)
	})
	t.Run("is safe on invalid bytes", func(t *testing.T) {
		t.Parallel()
		require.NotPanics(t, func() { VerifyTail([]byte{0xFF, 0xFE, 0x00}) })
	})
}

func TestParseVerifyEnv(t *testing.T) {
	t.Parallel()
	good, err := ParseVerifyEnv([]string{"A=1", "B=two=parts"})
	require.NoError(t, err)
	require.Equal(t, []string{"A=1", "B=two=parts"}, good)
	_, err = ParseVerifyEnv([]string{"A=1", "noequals"})
	require.ErrorContains(t, err, "noequals")
	_, err = ParseVerifyEnv([]string{"=novalue"})
	require.ErrorContains(t, err, "=novalue")
}

func TestVerifyFixPrompt(t *testing.T) {
	t.Parallel()
	cfg := VerifyConfig{
		Command: "go test ./...",
		Rounds:  2,
		Lock:    "secret-lock-name",
		Env:     []string{"WV_SECRET_TOKEN=hunter2"},
	}
	prompt := VerifyFixPrompt(cfg, VerifyRound{Round: 2, RC: 3, Tail: "exit status 3 boom"})
	require.Contains(t, prompt, "go test ./...")
	require.Contains(t, prompt, "2")
	require.Contains(t, prompt, "3")
	require.Contains(t, prompt, "exit status 3 boom")
	require.NotContains(t, prompt, "secret-lock-name")
	require.NotContains(t, prompt, "hunter2")
}

// isolateVerifyLockEnv points the machinelock directory at a test-local
// temp dir (lockDir resolves under os.TempDir, which honours TMP/TEMP/
// TMPDIR on every platform) so the tests never touch the machine's real
// lock namespace — the same isolation the machinelock package's own tests
// use. Incompatible with t.Parallel.
func isolateVerifyLockEnv(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	t.Setenv("TMP", dir)
	t.Setenv("TEMP", dir)
}

// uniqueLockName is a per-test lock name (test name + random suffix) so two
// verify tests can never contend for the same machine lock, and no test
// ever takes the machine's real default "verify" lock.
func uniqueLockName(t *testing.T) string {
	t.Helper()
	name := "verify-test-" + t.Name() + "-" + fmt.Sprintf("%d-%d", time.Now().UnixNano(), rand.Int63())
	return strings.ReplaceAll(name, "/", "-")
}

func TestRunVerifyRound(t *testing.T) {
	cwd := t.TempDir()
	isolateVerifyLockEnv(t)
	t.Run("exit 0 passes", func(t *testing.T) {
		round, err := RunVerifyRound(context.Background(), VerifyConfig{Command: "echo ok", Lock: uniqueLockName(t)}, cwd, 1)
		require.NoError(t, err)
		require.Equal(t, 0, round.RC)
		require.Equal(t, 1, round.Round)
		require.Contains(t, round.Tail, "ok")
		// A fast command legitimately measures 0 ms; the field is a duration, not a presence flag.
		require.GreaterOrEqual(t, round.DurationMS, int64(0))
	})
	t.Run("non-zero exit is a failing round, not an error", func(t *testing.T) {
		round, err := RunVerifyRound(context.Background(), VerifyConfig{Command: "echo bad && exit 3", Lock: uniqueLockName(t)}, cwd, 2)
		require.NoError(t, err)
		require.Equal(t, 3, round.RC)
		require.Contains(t, round.Tail, "bad")
	})
	t.Run("verify env reaches the command", func(t *testing.T) {
		round, err := RunVerifyRound(context.Background(), VerifyConfig{
			Command: "echo $WV_PROBE_VALUE", Env: []string{"WV_PROBE_VALUE=wv-probe-42"}, Lock: uniqueLockName(t),
		}, cwd, 1)
		require.NoError(t, err)
		require.Equal(t, 0, round.RC)
		require.Contains(t, round.Tail, "wv-probe-42")
	})
	t.Run("timeout is a failing round with a clear tail", func(t *testing.T) {
		round, err := RunVerifyRound(context.Background(), VerifyConfig{
			Command: "sleep 30", PerRound: 300 * time.Millisecond, Lock: uniqueLockName(t),
		}, cwd, 1)
		require.NoError(t, err)
		require.Equal(t, -1, round.RC)
		require.Contains(t, round.Tail, "timed out")
		// P3: the process tree was killed — the round ended at the deadline,
		// not at the sleep (a leaked sleep would push this past 15s).
		require.Less(t, round.DurationMS, int64(15_000))
	})
	t.Run("cancelled ctx during the command is a failing round, not an error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(300*time.Millisecond, cancel)
		round, err := RunVerifyRound(ctx, VerifyConfig{
			Command: "sleep 30", Lock: uniqueLockName(t),
		}, cwd, 1)
		require.NoError(t, err, "a cancelled run is not a setup error — the loop classifies it")
		require.NotZero(t, round.Round)
		require.Less(t, round.DurationMS, int64(15_000))
	})
	t.Run("a blocked lock acquire past LockWait is a setup error", func(t *testing.T) {
		name := uniqueLockName(t)
		held, err := machinelock.Acquire(context.Background(), name, machinelock.Record{PID: os.Getpid()}, time.Second)
		require.NoError(t, err)
		defer held.Release()
		round, roundErr := RunVerifyRound(context.Background(), VerifyConfig{
			Command: "echo ok", Lock: name, LockWait: 300 * time.Millisecond,
		}, cwd, 1)
		require.Error(t, roundErr, "a genuinely blocked acquire must fail, not wait 2h")
		require.Equal(t, -1, round.RC)
		require.Equal(t, 1, round.Round)
	})
}
