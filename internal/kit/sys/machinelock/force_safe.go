package machinelock

import (
	"path/filepath"
	"strings"
)

// forceSafeTools are build and test tools: a tree of them with no CPU or I/O
// progress for the idle window holds nothing worth preserving, so force
// termination is safe without an explicit --force-safe.
var forceSafeTools = map[string]bool{
	"go": true, "cargo": true, "rustc": true, "golangci-lint": true, "gofumpt": true,
	"goimports": true, "npm": true, "npx": true, "pnpm": true, "node": true,
	"tsc": true, "vitest": true, "playwright": true,
}

// limitWrappers take one size argument and then the wrapped command.
var limitWrappers = map[string]bool{"capm": true, "capc": true, "capt": true, "caps": true, "capn": true}

// forceSafeCommand reports whether argv, after resource wrappers and env
// assignments, starts a known build or test tool.
func forceSafeCommand(argv []string) bool {
	for i := 0; i < len(argv); i++ {
		name := strings.ToLower(strings.TrimSuffix(filepath.Base(argv[i]), ".exe"))
		switch {
		case limitWrappers[name]:
			i++
		case name == "env":
		case strings.Contains(argv[i], "="):
		default:
			return forceSafeTools[name]
		}
	}
	return false
}
