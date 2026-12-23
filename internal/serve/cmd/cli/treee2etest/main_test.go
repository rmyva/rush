// Package treee2etest drives `rush run` and `rush serve` with sessions whose
// data is in their tree databases. Only the model provider is replaced.
package treee2etest

import (
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/provider/cliprovider"
	"github.com/PHPCraftdream/rush/internal/kit/diag/log"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdtest"
)

const (
	helperEnv     = "RUSH_TREE_E2E_HELPER"
	helperArgsEnv = "RUSH_TREE_E2E_ARGS"
	// The program run_command starts is this test binary.
	programArg = "tree-e2e-program"
)

func TestMain(m *testing.M) {
	if len(os.Args) > 2 && os.Args[1] == programArg {
		runProgram(os.Args[2:])
		os.Exit(0)
	}
	log.Setup("", false)
	cmdtest.Main(m)
}

// runProgram prints "output-of-<name>". With a started and a release file it
// first creates the former and waits for the latter (longer for "outlast"); with
// "sleep" it sleeps.
func runProgram(args []string) {
	if len(args) == 2 && args[1] == "sleep" {
		time.Sleep(3 * time.Second)
	}
	if len(args) == 3 {
		_ = os.WriteFile(args[1], nil, 0o600)
		limit := 40 * time.Second
		if args[0] == "outlast" {
			limit = 100 * time.Second
		}
		for deadline := time.Now().Add(limit); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
			if _, err := os.Stat(args[2]); err == nil {
				break
			}
		}
	}
	fmt.Println("output-of-" + args[0])
}

func TestExecuteHelperProcess(t *testing.T) {
	if os.Getenv(helperEnv) != "1" {
		return
	}
	cmdtest.KtavGateOn(t)
	var args []string
	if err := json.Unmarshal([]byte(os.Getenv(helperArgsEnv)), &args); err != nil {
		t.Fatal(err)
	}
	cliprovider.All = nil
	cliprovider.AvailableFunc = func() []cliprovider.CLISpec { return nil }
	log.Setup("", false)
	os.Args = append([]string{"rush"}, args...)
	cli.Execute()
	os.Exit(0)
}
