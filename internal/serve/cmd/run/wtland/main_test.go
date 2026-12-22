// Test process entry: isolate the global config/data environment for
// the whole wtland test binary, exactly as the wtree tests do.
package wtland

import (
	"testing"

	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdtest"
)

func TestMain(m *testing.M) {
	cmdtest.Main(m)
}
