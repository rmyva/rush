// Test entry point for the wtcommit package tests: cmdtest.Main isolates
// the process from ambient rush configuration so the git fixtures run
// against clean state.
package wtcommit

import (
	"testing"

	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdtest"
)

// TestMain hands control to the shared cmdtest harness.
func TestMain(m *testing.M) {
	cmdtest.Main(m)
}
