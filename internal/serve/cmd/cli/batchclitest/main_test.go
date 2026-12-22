package clibatchtest

import (
	"os"
	"testing"

	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdtest"
)

func TestMain(m *testing.M) {
	// Production exit path (/exit): real cli.Execute with real process exit;
	// checked before the helper so the modes cannot shadow each other.
	if os.Getenv(batchCLIExecEnv) == "1" {
		runBatchCLIProductionExec()
		return
	}
	if os.Getenv(batchCLIHelperEnv) == "1" {
		executeBatchCLIHelper()
		return
	}
	cmdtest.Main(m)
}
