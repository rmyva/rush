package clibatchtest

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"

	"charm.land/fang/v2"
	"github.com/PHPCraftdream/rush/internal/kit/diag/version"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/admin/serverctl/queuecmd"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli"
	journal "github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit/journal"
	cliout "github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit/out"
	proc "github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit/proc"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdtest"
	"github.com/spf13/cobra"
)

func TestMain(m *testing.M) {
	// Production exit path (/exit): real cli.Execute with real process exit;
	// checked before the helper so the modes cannot shadow each other.
	if os.Getenv(batchCLIExecEnv) == "1" {
		runBatchCLIProductionExec()
		return
	}
	// Offline `batch answer` production exit path: the same cli.Execute
	// exit classifier over a tree composed from the DEFAULT root (journal,
	// password pre-run gate, API-token guard all live) plus the unregistered
	// queuecmd.NewBatchAnswerCmd() (composed into a tree ONLY by tests).
	if os.Getenv(batchCLIAnswerExecEnv) == "1" {
		runBatchCLIAnswerProductionExec()
		return
	}
	if os.Getenv(batchCLIHelperEnv) == "1" {
		executeBatchCLIHelper()
		return
	}
	cmdtest.Main(m)
}

// batchCLIAnswerExecEnv opts a subprocess into the production exit path with
// the offline answer command composed in. The exit classification is THE
// cli.Execute one (cliout.TokensExitCode honoring any error carrying
// ExitCode() int, then journal.FinalizeCommandJournalWithCode and
// journal.ExitWithAudit; internal/serve/cmd/cli/execute.go:130-147), and the
// tree is cli.NewRootCmd() so the root pre-run gates run unchanged. The only
// difference from cli.Execute is that this one extra command is composed into
// the tree — the default tree stays golden-verified untouched.
const batchCLIAnswerExecEnv = "R14_BATCH_CLI_ANSWER_EXEC"

func runBatchCLIAnswerProductionExec() {
	var args []string
	if err := json.Unmarshal([]byte(os.Getenv("R14_BATCH_CLI_ARGS")), &args); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	os.Args = append([]string{os.Args[0]}, args...)
	journal.JournalExecutionStarted()
	root := cli.NewRootCmd()
	var batchCmd *cobra.Command
	for _, c := range root.Commands() {
		if c.Name() == "batch" {
			batchCmd = c
		}
	}
	if batchCmd == nil {
		fmt.Fprintln(os.Stderr, "no batch command in the default tree")
		os.Exit(2)
	}
	batchCmd.AddCommand(queuecmd.NewBatchAnswerCmd())
	err := fang.Execute(context.Background(), root,
		fang.WithVersion(version.VersionLine()),
		fang.WithNotifySignal(proc.CommandSignals(os.Interrupt)...),
	)
	code, coded := cliout.TokensExitCode(os.Args[1:], err)
	if err != nil && !coded {
		code = 1
	}
	journal.FinalizeCommandJournalWithCode(os.Args[1:], err, code)
	if err != nil {
		journal.ExitWithAudit(code)
	}
	os.Exit(0)
}
