package verifyrows

import (
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

func TestParseRowSpec(t *testing.T) {
	t.Parallel()

	t.Run("valid full spec", func(t *testing.T) {
		t.Parallel()
		row, err := ParseRowSpec(`name=lint;timeout=40m;cwd=web;env=CI=1;env=MSG=hello world;cmd=capc 20 npx tsc --noEmit && echo a=b;true`)
		require.NoError(t, err)
		require.Equal(t, "lint", row.Name)
		require.Equal(t, 40*time.Minute, row.Timeout)
		require.Equal(t, "web", row.Cwd)
		require.Equal(t, []string{"CI=1", "MSG=hello world"}, row.Env)
		require.Equal(t, `capc 20 npx tsc --noEmit && echo a=b;true`, row.Command)
	})

	t.Run("minimal cmd only", func(t *testing.T) {
		t.Parallel()
		row, err := ParseRowSpec("cmd=echo hi")
		require.NoError(t, err)
		require.Equal(t, "echo hi", row.Command)
		require.Empty(t, row.Name)
		require.Empty(t, row.Cwd)
		require.Zero(t, row.Timeout)
		require.Empty(t, row.Env)
	})

	t.Run("missing cmd", func(t *testing.T) {
		t.Parallel()
		_, err := ParseRowSpec("name=x")
		require.ErrorContains(t, err, "missing cmd=")
	})

	t.Run("empty cmd", func(t *testing.T) {
		t.Parallel()
		_, err := ParseRowSpec("cmd=   ")
		require.ErrorContains(t, err, "missing cmd=")
	})

	t.Run("unknown key", func(t *testing.T) {
		t.Parallel()
		_, err := ParseRowSpec("bogus=1;cmd=x")
		require.ErrorContains(t, err, "unknown --verify-row key")
	})

	cwdCases := []string{"../x", "/abs", `C:\abs`}
	for _, cwd := range cwdCases {
		cwd := cwd
		t.Run("bad cwd "+cwd, func(t *testing.T) {
			t.Parallel()
			_, err := ParseRowSpec("cwd=" + cwd + ";cmd=x")
			require.ErrorContains(t, err, "cwd")
		})
	}

	t.Run("bad timeout", func(t *testing.T) {
		t.Parallel()
		_, err := ParseRowSpec("timeout=abc;cmd=x")
		require.ErrorContains(t, err, "invalid --verify-row timeout")
	})

	t.Run("zero timeout", func(t *testing.T) {
		t.Parallel()
		_, err := ParseRowSpec("timeout=0;cmd=x")
		require.ErrorContains(t, err, "timeout must be positive")
	})

	for _, key := range []string{"name", "cwd", "timeout"} {
		key := key
		t.Run("duplicate "+key, func(t *testing.T) {
			t.Parallel()
			var spec string
			switch key {
			case "name":
				spec = "name=a;name=b;cmd=x"
			case "cwd":
				spec = "cwd=.;cwd=.;cmd=x"
			case "timeout":
				spec = "timeout=1m;timeout=2m;cmd=x"
			}
			_, err := ParseRowSpec(spec)
			require.ErrorContains(t, err, "duplicate")
		})
	}

	t.Run("malformed field without =", func(t *testing.T) {
		t.Parallel()
		_, err := ParseRowSpec("justtext")
		require.ErrorContains(t, err, "is not key=value")
	})

	t.Run("empty field", func(t *testing.T) {
		t.Parallel()
		_, err := ParseRowSpec("name=a;;cmd=x")
		require.ErrorContains(t, err, "empty --verify-row field")
	})

	t.Run("bad env", func(t *testing.T) {
		t.Parallel()
		_, err := ParseRowSpec("env=NOEQUALS;cmd=x")
		require.Error(t, err)
	})
}

func TestResolve(t *testing.T) {
	t.Parallel()

	t.Run("single --verify keeps single mode", func(t *testing.T) {
		t.Parallel()
		cfg, err := Resolve(Values{Commands: []string{"echo a"}, Rounds: 0, Env: []string{"K=V"}, Timeout: "300"})
		require.NoError(t, err)
		require.NotNil(t, cfg)
		require.Equal(t, "echo a", cfg.Command)
		require.Empty(t, cfg.Rows)
		require.Equal(t, "verify", cfg.Lock)
		require.Equal(t, 300*time.Second, cfg.PerRound)
		require.Equal(t, []string{"K=V"}, cfg.Env)
	})

	t.Run("two --verify become rows", func(t *testing.T) {
		t.Parallel()
		cfg, err := Resolve(Values{Commands: []string{"echo a", "echo b"}})
		require.NoError(t, err)
		require.Empty(t, cfg.Command)
		require.Len(t, cfg.Rows, 2)
		require.Equal(t, "row-1", cfg.Rows[0].Name)
		require.Equal(t, "row-2", cfg.Rows[1].Name)
	})

	t.Run("verify-row specs", func(t *testing.T) {
		t.Parallel()
		cfg, err := Resolve(Values{RowSpecs: []string{"name=x;cmd=echo x", "cmd=echo y"}})
		require.NoError(t, err)
		require.Len(t, cfg.Rows, 2)
		require.Equal(t, "x", cfg.Rows[0].Name)
		require.Equal(t, "echo x", cfg.Rows[0].Command)
		require.Equal(t, "row-2", cfg.Rows[1].Name)
		require.Equal(t, "echo y", cfg.Rows[1].Command)
	})

	t.Run("mixing verify and verify-row errors", func(t *testing.T) {
		t.Parallel()
		_, err := Resolve(Values{Commands: []string{"echo a"}, RowSpecs: []string{"cmd=echo b"}})
		require.ErrorContains(t, err, "mutually exclusive")
	})

	t.Run("wrap without rows errors", func(t *testing.T) {
		t.Parallel()
		_, err := Resolve(Values{Wrap: "capc 10"})
		require.ErrorContains(t, err, "--verify-wrap requires")
	})

	t.Run("single empty verify is off", func(t *testing.T) {
		t.Parallel()
		cfg, err := Resolve(Values{Commands: []string{"  "}})
		require.NoError(t, err)
		require.Nil(t, cfg)
	})

	t.Run("multiple with one empty errors", func(t *testing.T) {
		t.Parallel()
		_, err := Resolve(Values{Commands: []string{"echo a", " "}})
		require.ErrorContains(t, err, "must not be empty")
	})

	t.Run("negative rounds errors", func(t *testing.T) {
		t.Parallel()
		_, err := Resolve(Values{Commands: []string{"echo a"}, Rounds: -1})
		require.ErrorContains(t, err, "--verify-rounds")
	})

	t.Run("bad timeout errors", func(t *testing.T) {
		t.Parallel()
		_, err := Resolve(Values{Commands: []string{"echo a"}, Timeout: "nope"})
		require.ErrorContains(t, err, "--verify-timeout")
	})

	t.Run("custom rounds name in error", func(t *testing.T) {
		t.Parallel()
		_, err := Resolve(Values{Commands: []string{"echo a"}, Rounds: -2, RoundsName: "--rounds"})
		require.ErrorContains(t, err, "--rounds")
	})
}

func TestFromFlags(t *testing.T) {
	t.Parallel()

	t.Run("all flags round-trip", func(t *testing.T) {
		t.Parallel()
		cmd := &cobra.Command{Use: "run", RunE: func(*cobra.Command, []string) error { return nil }}
		RegisterFlags(cmd)
		require.NoError(t, cmd.Flags().Set("verify", "echo a"))
		require.NoError(t, cmd.Flags().Set("verify", "echo b"))
		require.NoError(t, cmd.Flags().Set("verify-lock", "mylock"))
		require.NoError(t, cmd.Flags().Set("verify-rounds", "2"))
		require.NoError(t, cmd.Flags().Set("verify-wrap", "capc 10"))
		cfg, err := FromFlags(cmd)
		require.NoError(t, err)
		require.NotNil(t, cfg)
		require.Len(t, cfg.Rows, 2)
		require.Equal(t, "capc 10", cfg.Wrap)
		require.Equal(t, 2, cfg.Rounds)
		require.Equal(t, "mylock", cfg.Lock)
	})

	t.Run("row flags only", func(t *testing.T) {
		t.Parallel()
		cmd := &cobra.Command{Use: "run", RunE: func(*cobra.Command, []string) error { return nil }}
		RegisterRowFlags(cmd)
		require.NoError(t, cmd.Flags().Set("verify-row", "name=x;cmd=echo x"))
		cfg, err := FromRowFlags(cmd, 0, "--rounds")
		require.NoError(t, err)
		require.NotNil(t, cfg)
		require.Len(t, cfg.Rows, 1)
		require.Equal(t, "x", cfg.Rows[0].Name)
	})
}
