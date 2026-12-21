package settingsctl

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"

	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	"github.com/spf13/cobra"
)

var limitsCmd = &cobra.Command{
	Use:   "limits",
	Short: "Show or set the machine-wide limit on simultaneous rush run processes",
	Long: `Show or set the machine-wide limit on simultaneous rush run processes.

` + "`options.max_concurrent_runs`" + ` in the global config (or the
` + "`RUSH_MAX_RUNS`" + ` environment variable) caps how many ` + "`rush run`" + ` processes
run at once on this machine. Extra runs wait in FIFO order for a slot
instead of failing on provider 429s; ` + "`rush run --slot-wait`" + ` bounds
how long a run waits for a slot.`,
}

var limitsShowCmd = &cobra.Command{
	Use:   "show",
	Args:  cobra.NoArgs,
	Short: "Show the effective machine-wide run limit",
	RunE: func(cmd *cobra.Command, args []string) error {
		effective, err := config.ResolveMaxConcurrentRuns()
		if err != nil {
			return err
		}
		if strings.TrimSpace(os.Getenv("RUSH_MAX_RUNS")) != "" {
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "max_concurrent_runs: %d (RUSH_MAX_RUNS)\n", effective)
			return err
		}
		raw, _, err := config.GlobalMaxConcurrentRuns()
		if err != nil {
			return err
		}
		if raw != 0 {
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "max_concurrent_runs: %d (global config)\n", raw)
			return err
		}
		_, err = fmt.Fprintln(cmd.OutOrStdout(), "max_concurrent_runs: 0 (unlimited)")
		return err
	},
}

var limitsSetCmd = &cobra.Command{
	Use:   "set",
	Args:  cobra.NoArgs,
	Short: "Set the machine-wide run limit",
	RunE: func(cmd *cobra.Command, args []string) error {
		if !cmd.Flags().Changed("max-runs") {
			return errors.New("--max-runs is required (e.g. 3, or 0 = unlimited)")
		}
		n, _ := cmd.Flags().GetInt("max-runs")
		if n < 0 {
			return fmt.Errorf("--max-runs: must be a non-negative integer (got %d)", n)
		}
		store, err := config.Load("", "", false)
		if err != nil {
			return err
		}
		if err := store.SetConfigField(config.ScopeGlobal, "options.max_concurrent_runs", n); err != nil {
			return err
		}
		if n == 0 {
			_, err = fmt.Fprintln(cmd.OutOrStdout(), "max_concurrent_runs: 0 (unlimited)")
			return err
		}
		_, err = fmt.Fprintf(cmd.OutOrStdout(), "max_concurrent_runs: %d (global config)\n", n)
		return err
	},
}

var limitsClearCmd = &cobra.Command{
	Use:   "clear",
	Args:  cobra.NoArgs,
	Short: "Remove the machine-wide run limit",
	RunE: func(cmd *cobra.Command, args []string) error {
		store, err := config.Load("", "", false)
		if err != nil {
			return err
		}
		if err := store.RemoveConfigField(config.ScopeGlobal, "options.max_concurrent_runs"); err != nil {
			return err
		}
		_, err = fmt.Fprintln(cmd.OutOrStdout(), "max_concurrent_runs cleared (0 = unlimited)")
		return err
	},
}

var newLimitsCmdOnce sync.Once

// NewLimitsCmd returns the rush limits command tree, registering its flags
// exactly once (the sprint0 cmd split pattern).
func NewLimitsCmd() *cobra.Command {
	newLimitsCmdOnce.Do(func() {
		limitsSetCmd.Flags().Int("max-runs", 0, "Ceiling on simultaneous rush run processes on this machine (0 = unlimited)")
		limitsCmd.AddCommand(limitsShowCmd, limitsSetCmd, limitsClearCmd)
	})
	return cmdkit.DeepFreshCmd(limitsCmd)
}
