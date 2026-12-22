// Package verifyrows parses the `rush run` verification flags: the
// repeatable --verify rows, the per-row --verify-row specs, and the
// surrounding --verify-wrap/--verify-lock/--verify-env/--verify-timeout/
// --verify-rounds settings, into an apprun.VerifyConfig.
package verifyrows

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/app/apprun"
	"github.com/spf13/cobra"
)

// Values is the raw flag state the resolver consumes.
type Values struct {
	Commands   []string
	RowSpecs   []string
	Wrap       string
	Rounds     int
	RoundsName string
	Lock       string
	Env        []string
	Timeout    string
}

// ParseDurationFlexible parses a duration string that can be a plain integer
// (seconds) as well as a Go duration ("5m", "300").
func ParseDurationFlexible(s string) (time.Duration, error) {
	if s == "" || s == "0" {
		return 0, nil
	}
	if n, err := strconv.Atoi(s); err == nil {
		return time.Duration(n) * time.Second, nil
	}
	return time.ParseDuration(s)
}

// ParseRowSpec parses one --verify-row spec:
//
//	name=<n>;timeout=<d>;cwd=<rel>;env=K=V;cmd=<command>
//
// Fields are separated by ';'. cmd=<command> is required and must be the
// LAST field: everything after cmd= is the command verbatim, so ';' and '='
// inside the command are safe.
func ParseRowSpec(spec string) (apprun.VerifyRow, error) {
	var row apprun.VerifyRow
	cmd := ""
	seen := map[string]bool{}
	rest := spec
	for rest != "" {
		if strings.HasPrefix(rest, ";") {
			return row, fmt.Errorf("empty --verify-row field")
		}
		key, val, ok := strings.Cut(rest, "=")
		if !ok {
			return row, fmt.Errorf("invalid --verify-row %q: field %q is not key=value", spec, rest)
		}
		if key == "cmd" {
			cmd = val
			rest = ""
			break
		}
		// The value ends at the next ';' (if any).
		if idx := strings.IndexByte(val, ';'); idx >= 0 {
			rest = val[idx+1:]
			val = val[:idx]
		} else {
			rest = ""
		}
		switch key {
		case "name":
			if seen["name"] {
				return row, fmt.Errorf("duplicate --verify-row name")
			}
			seen["name"] = true
			row.Name = strings.TrimSpace(val)
			if row.Name == "" {
				return row, fmt.Errorf("empty name")
			}
		case "timeout":
			if seen["timeout"] {
				return row, fmt.Errorf("duplicate --verify-row timeout")
			}
			seen["timeout"] = true
			d, err := ParseDurationFlexible(strings.TrimSpace(val))
			if err != nil {
				return row, fmt.Errorf("invalid --verify-row timeout %q: %w", val, err)
			}
			if d <= 0 {
				return row, fmt.Errorf("timeout must be positive")
			}
			row.Timeout = d
		case "cwd":
			if seen["cwd"] {
				return row, fmt.Errorf("duplicate --verify-row cwd")
			}
			seen["cwd"] = true
			row.Cwd = strings.TrimSpace(val)
			if err := apprun.ValidateVerifyRowCwd(row.Cwd); err != nil {
				return row, err
			}
		case "env":
			if _, err := apprun.ParseVerifyEnv([]string{val}); err != nil {
				return row, err
			}
			row.Env = append(row.Env, val)
		default:
			return row, fmt.Errorf("unknown --verify-row key %q (allowed: name, timeout, cwd, env, cmd)", key)
		}
	}
	if strings.TrimSpace(cmd) == "" {
		return row, fmt.Errorf("missing cmd=<command> (cmd= is required and must be the last field)")
	}
	row.Command = cmd
	return row, nil
}

// Resolve validates the raw flag values into an apprun.VerifyConfig. It
// returns (nil, nil) when verification is off.
func Resolve(v Values) (*apprun.VerifyConfig, error) {
	label := v.RoundsName
	if label == "" {
		label = "--verify-rounds"
	}
	if v.Rounds < 0 {
		return nil, fmt.Errorf("%s: must be zero or greater", label)
	}
	env, err := apprun.ParseVerifyEnv(v.Env)
	if err != nil {
		return nil, err
	}
	lock := v.Lock
	if lock == "" {
		lock = apprun.DefaultVerifyLock
	}
	var perRound time.Duration
	if v.Timeout != "" {
		d, err := ParseDurationFlexible(v.Timeout)
		if err != nil {
			return nil, fmt.Errorf("--verify-timeout: %w", err)
		}
		perRound = d
	}
	wrap := strings.TrimSpace(v.Wrap)

	if len(v.Commands) == 0 && len(v.RowSpecs) == 0 {
		if wrap != "" {
			return nil, fmt.Errorf("--verify-wrap requires --verify or --verify-row")
		}
		// Verification off; the other verify flags stay ignored without rows.
		return nil, nil
	}
	if len(v.Commands) > 0 && len(v.RowSpecs) > 0 {
		return nil, fmt.Errorf("--verify and --verify-row are mutually exclusive: pass repeatable --verify for plain rows or repeatable --verify-row for rows with per-row settings, not both")
	}

	cfg := &apprun.VerifyConfig{Rounds: v.Rounds, Lock: lock, Env: env, PerRound: perRound, Wrap: wrap}

	if len(v.Commands) > 0 {
		if len(v.Commands) == 1 && strings.TrimSpace(v.Commands[0]) == "" {
			// Today's `--verify ""` = verification off.
			return nil, nil
		}
		for _, cmd := range v.Commands {
			if strings.TrimSpace(cmd) == "" {
				return nil, fmt.Errorf("--verify: command must not be empty")
			}
		}
		if len(v.Commands) == 1 {
			// Single mode keeps today's envelope shape (Rows stays nil).
			cfg.Command = v.Commands[0]
		} else {
			for i, cmd := range v.Commands {
				cfg.Rows = append(cfg.Rows, apprun.VerifyRow{Name: fmt.Sprintf("row-%d", i+1), Command: cmd})
			}
		}
	}

	for i, spec := range v.RowSpecs {
		row, err := ParseRowSpec(spec)
		if err != nil {
			return nil, fmt.Errorf("--verify-row %d: %w", i+1, err)
		}
		if row.Name == "" {
			row.Name = fmt.Sprintf("row-%d", i+1)
		}
		cfg.Rows = append(cfg.Rows, row)
	}
	return cfg, nil
}

// RegisterRowFlags registers the per-row verify flags on cmd.
func RegisterRowFlags(cmd *cobra.Command) {
	cmd.Flags().StringArray("verify", nil, `Verification row: after the agent's turn ends cleanly, run this shell command in the run's working directory under the machine lock --verify-lock names (exit 0 = verified). Repeatable: each occurrence is one row, run in order, strictly sequentially; the first failing row stops the round and its output tail is fed back to the SAME session as a fix turn, then the next round starts again from row 1, up to --verify-rounds fix rounds. The last failing round sets exit_reason=verify_failed and a non-zero exit. A single --verify keeps today's behavior and envelope shape. Mutually exclusive with --verify-row. Example: rush run --role smart --verify "cargo fmt --check" --verify "cargo test" "implement X"`)
	cmd.Flags().StringArray("verify-row", nil, `Verification row with per-row settings (repeatable; mutually exclusive with --verify). Syntax: name=<n>;timeout=<d>;cwd=<rel>;env=K=V;cmd=<command> — fields separated by ';', cmd=<command> is REQUIRED and must be LAST (everything after cmd= is the command verbatim, so ';' and '=' inside it are safe); name defaults to row-<index>; timeout defaults to --verify-timeout; cwd is relative to the run root (absolute paths and '..' are refused); env=K=V may repeat. Example: --verify-row "name=clippy;timeout=40m;cwd=.;env=CI=1;cmd=capc 20 cargo clippy -p core --all-targets -j 1 --keep-going -- -D warnings"`)
	cmd.Flags().String("verify-wrap", "", `Shell prefix prepended to every row command (e.g. --verify-wrap "capc 10" runs "capc 10 <row-cmd>"). Applied per row inside the single machine lock held for the whole round (--verify-lock serializes rounds across lanes; --verify-wrap limits each row's CPU/memory), so both compose. It is a plain prefix: in a row "a && b" it covers only a, so give each command its own row. Requires --verify or --verify-row.`)
	cmd.Flags().String("verify-lock", apprun.DefaultVerifyLock, "Machine-wide lock name serializing --verify rounds (same namespace as `rush lock run <name>`). Default: verify.")
	cmd.Flags().StringArray("verify-env", nil, "Extra KEY=VAL environment entries for every --verify/--verify-row command (repeatable). Example: --verify-env GOFLAGS=-count=1")
	cmd.Flags().String("verify-timeout", apprun.DefaultVerifyTimeout.String(), "Per-row wall-clock deadline for --verify/--verify-row commands (e.g. 5m, 300 — plain number = seconds); a --verify-row timeout=<d> overrides it for that row. A timed-out row counts as failing. Default 20m.")
}

// RegisterFlags registers all verify flags (rows + rounds) on cmd.
func RegisterFlags(cmd *cobra.Command) {
	RegisterRowFlags(cmd)
	cmd.Flags().Int("verify-rounds", apprun.DefaultVerifyRounds, "Fix-turn budget for --verify: how many failing rounds get a fix turn before the run exits verify_failed. Default 3; 0 verifies once with no fix turn. Each fix turn restarts the round at row 1.")
}

// FromRowFlags reads the row verify flags from cmd and resolves them.
func FromRowFlags(cmd *cobra.Command, rounds int, roundsName string) (*apprun.VerifyConfig, error) {
	fs := cmd.Flags()
	v := Values{Rounds: rounds, RoundsName: roundsName}
	v.Commands, _ = fs.GetStringArray("verify")
	v.RowSpecs, _ = fs.GetStringArray("verify-row")
	v.Wrap, _ = fs.GetString("verify-wrap")
	v.Lock, _ = fs.GetString("verify-lock")
	v.Env, _ = fs.GetStringArray("verify-env")
	v.Timeout, _ = fs.GetString("verify-timeout")
	return Resolve(v)
}

// FromFlags reads all verify flags (including --verify-rounds) and resolves them.
func FromFlags(cmd *cobra.Command) (*apprun.VerifyConfig, error) {
	rounds := apprun.DefaultVerifyRounds
	if f := cmd.Flags().Lookup("verify-rounds"); f != nil {
		rounds, _ = cmd.Flags().GetInt("verify-rounds")
	}
	return FromRowFlags(cmd, rounds, "--verify-rounds")
}
