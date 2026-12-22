// Test entry point for the wtsync package: isolates global Rush state
// for the whole test binary.
package wtsync

import (
	"testing"

	"github.com/PHPCraftdream/rush/internal/kit/dev/testguard"
)

func TestMain(m *testing.M) { testguard.Main(m) }
