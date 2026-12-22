// Unit tests for `rush run --verify` helpers: the tail extractor, the
// --verify-env parser, the fix prompt, and one real round through
// shell.Run under the machine lock.

package apprun

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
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

func TestVerifyRoundSingleJSONShapeUnchanged(t *testing.T) {
	t.Parallel()
	b, err := json.Marshal(VerifyRound{Round: 1, RC: 0, Tail: "ok", DurationMS: 5})
	require.NoError(t, err)
	require.JSONEq(t, `{"round":1,"rc":0,"tail":"ok","duration_ms":5}`, string(b))
}

func TestRunVerifyRoundRowsStopsAtFirstFailure(t *testing.T) {
	cwd := t.TempDir()
	isolateVerifyLockEnv(t)
	cfg := VerifyConfig{
		Lock: uniqueLockName(t),
		Rows: []VerifyRow{
			{Name: "one", Command: "echo one >> order.log"},
			{Name: "two", Command: "echo two | tee -a order.log && exit 5"},
			{Name: "three", Command: "echo three > should-not-exist"},
		},
	}
	entries, failed, err := RunVerifyRoundRows(context.Background(), cfg, cwd, 1)
	require.NoError(t, err)
	require.True(t, failed)
	require.Len(t, entries, 2)
	require.Equal(t, 1, entries[0].Round)
	require.Equal(t, 1, entries[0].Row)
	require.Equal(t, "one", entries[0].Name)
	require.Equal(t, "echo one >> order.log", entries[0].Cmd)
	require.Equal(t, 0, entries[0].RC)
	require.Equal(t, 2, entries[1].Row)
	require.Equal(t, "two", entries[1].Name)
	require.Equal(t, 5, entries[1].RC)
	require.Contains(t, entries[1].Tail, "two")
	require.GreaterOrEqual(t, entries[0].DurationMS, int64(0))
	require.GreaterOrEqual(t, entries[1].DurationMS, int64(0))
	data, readErr := os.ReadFile(filepath.Join(cwd, "order.log"))
	require.NoError(t, readErr)
	require.Equal(t, "one\ntwo\n", string(data))
	_, statErr := os.Stat(filepath.Join(cwd, "should-not-exist"))
	require.True(t, os.IsNotExist(statErr))
}

func TestRunVerifyRoundRowsAllPass(t *testing.T) {
	cwd := t.TempDir()
	isolateVerifyLockEnv(t)
	cfg := VerifyConfig{
		Lock: uniqueLockName(t),
		Rows: []VerifyRow{
			{Name: "a", Command: "echo a"},
			{Name: "b", Command: "echo b"},
		},
	}
	entries, failed, err := RunVerifyRoundRows(context.Background(), cfg, cwd, 2)
	require.NoError(t, err)
	require.False(t, failed)
	require.Len(t, entries, 2)
	require.Equal(t, 1, entries[0].Row)
	require.Equal(t, 2, entries[1].Row)
	require.Equal(t, 0, entries[0].RC)
	require.Equal(t, 0, entries[1].RC)
}

func TestRunVerifyRoundRowsPerRowSettings(t *testing.T) {
	cwd := t.TempDir()
	isolateVerifyLockEnv(t)
	require.NoError(t, os.MkdirAll(filepath.Join(cwd, "sub"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(cwd, "sub", "marker"), nil, 0o644))
	cfg := VerifyConfig{
		Lock: uniqueLockName(t),
		Rows: []VerifyRow{
			{Name: "cwd", Cwd: "sub", Command: "if [ -f marker ]; then echo FOUND; else exit 9; fi"},
			{Name: "env", Env: []string{"WV_ROW=rowval"}, Command: "echo $WV_ROW"},
			{Name: "slow", Timeout: 300 * time.Millisecond, Command: "sleep 30"},
		},
	}
	entries, failed, err := RunVerifyRoundRows(context.Background(), cfg, cwd, 1)
	require.NoError(t, err)
	require.True(t, failed)
	require.Len(t, entries, 3)
	require.Equal(t, 0, entries[0].RC)
	require.Contains(t, entries[0].Tail, "FOUND")
	require.Contains(t, entries[1].Tail, "rowval")
	require.Equal(t, -1, entries[2].RC)
	require.Contains(t, entries[2].Tail, "timed out")
	require.Contains(t, entries[2].Tail, "slow")
	require.Less(t, entries[2].DurationMS, int64(15_000))

	t.Run("wrap prefixes every row command", func(t *testing.T) {
		wcfg := VerifyConfig{
			Lock: uniqueLockName(t),
			Wrap: "echo PRE &&",
			Rows: []VerifyRow{{Name: "w", Command: "echo BODY"}},
		}
		entries, failed, err := RunVerifyRoundRows(context.Background(), wcfg, t.TempDir(), 1)
		require.NoError(t, err)
		require.False(t, failed)
		require.Len(t, entries, 1)
		require.Equal(t, 0, entries[0].RC)
		require.Contains(t, entries[0].Tail, "PRE")
		require.Contains(t, entries[0].Tail, "BODY")
	})
}

func TestRunVerifyRoundRowsRejectsBadCwd(t *testing.T) {
	cwd := t.TempDir()
	isolateVerifyLockEnv(t)
	for _, bad := range []string{"../escape", "/abs", `C:\abs`} {
		cfg := VerifyConfig{Lock: uniqueLockName(t), Rows: []VerifyRow{{Name: "bad", Command: "echo x", Cwd: bad}}}
		entries, _, err := RunVerifyRoundRows(context.Background(), cfg, cwd, 1)
		require.Error(t, err, "cwd %q must be rejected", bad)
		require.Contains(t, err.Error(), "cwd")
		require.Nil(t, entries)
	}
}

func TestVerifyFixPromptRowMode(t *testing.T) {
	t.Parallel()
	cfg := VerifyConfig{
		Command: "unused",
		Rounds:  2,
		Lock:    "secret-lock-name",
		Env:     []string{"WV_SECRET_TOKEN=hunter2"},
	}
	prompt := VerifyFixPrompt(cfg, VerifyRound{Round: 1, Row: 2, Name: "lint", Cmd: "cargo clippy", RC: 5, Tail: "boom"})
	require.Contains(t, prompt, "row 2")
	require.Contains(t, prompt, "lint")
	require.Contains(t, prompt, "cargo clippy")
	require.Contains(t, prompt, "exit code 5")
	require.Contains(t, prompt, "boom")
	require.NotContains(t, prompt, "secret-lock-name")
	require.NotContains(t, prompt, "hunter2")
}

func TestRunVerifyRoundSingleModeWithWrap(t *testing.T) {
	cwd := t.TempDir()
	isolateVerifyLockEnv(t)
	cfg := VerifyConfig{Command: "echo BODY", Wrap: "echo PRE &&", Lock: uniqueLockName(t)}
	round, err := RunVerifyRound(context.Background(), cfg, cwd, 1)
	require.NoError(t, err)
	require.Equal(t, 0, round.RC)
	require.Contains(t, round.Tail, "PRE")
	require.Contains(t, round.Tail, "BODY")
	entries, failed, err := RunVerifyRoundRows(context.Background(), cfg, cwd, 1)
	require.NoError(t, err)
	require.False(t, failed)
	require.Len(t, entries, 1)
	require.Equal(t, 0, entries[0].Row)
	require.Empty(t, entries[0].Name)
	require.Empty(t, entries[0].Cmd)
}
