package shpolicy

import "strings"

// rushGlobalValueFlags are the root command's persistent value flags
// (internal/serve/cmd/cli/root.go): cwd/-c, data-dir/-D, global-dir,
// password, color-scheme. rushGlobalBoolFlags are its boolean persistent
// flags. Both are accepted before a permitted subcommand, never after.
var (
	rushGlobalValueFlags = []string{"--cwd", "-c", "--data-dir", "-D", "--global-dir", "--password", "--color-scheme"}
	rushGlobalBoolFlags  = []string{"--debug", "-d"}
)

// rushGlobals consumes leading root-level persistent flags from argv and
// returns the remainder. A flag outside this set makes the whole form
// invalid (ok=false); this is an allowlist, never a prefix match.
func rushGlobals(argv []string) ([]string, bool) {
	rest := argv
	for len(rest) > 0 {
		flag := rest[0]
		if flag == "--" {
			return nil, false
		}
		if n := rushBoolFlag(flag, rushGlobalBoolFlags); n == 1 {
			rest = rest[1:]
			continue
		}
		if n := rushFlagValue(flag, rushGlobalValueFlags); n > 0 {
			if n == 2 && (len(rest) < 2 || strings.HasPrefix(rest[1], "-")) {
				return nil, false
			}
			rest = rest[n:]
			continue
		}
		return rest, true
	}
	return nil, true
}

// rushFlagValue reports whether tok is one of names taking a separate or
// "=" value, and how many tokens it consumes (-1: not one of them).
func rushFlagValue(tok string, names []string) int {
	for _, name := range names {
		if tok == name {
			return 2
		}
		if strings.HasPrefix(tok, name+"=") && len(tok) > len(name)+1 {
			return 1
		}
	}
	return -1
}

// rushBoolFlag reports whether tok is a boolean flag with no value
// (-1: not one of them), consuming one token.
func rushBoolFlag(tok string, names []string) int {
	for _, name := range names {
		if tok == name || (strings.HasPrefix(tok, name+"=") && len(tok) > len(name)+1) {
			return 1
		}
	}
	return -1
}

// RushLockCommand recognizes only the narrowly permitted rush lock forms.
// A nil payload indicates the inspection-only `lock list` form.
func RushLockCommand(args []string, windows bool) ([]string, bool) {
	if len(args) < 2 || canonicalExecutableForPlatform(args[0], windows) != "rush" {
		return nil, false
	}
	rest, ok := rushGlobals(args[1:])
	if !ok || len(rest) < 2 || rest[0] != "lock" {
		return nil, false
	}
	switch rest[1] {
	case "list":
		return nil, rushListFlags(rest[2:])
	case "run":
		return rushRunParse(rest[2:])
	default:
		return nil, false
	}
}

var lockRunValueFlags = []string{"--cwd", "--data-dir", "-c", "-D", "--timeout", "--wait", "--idle", "--on-stuck"}

// rushListFlags validates the inspection-only `lock list` trailing flags:
// only --cwd/--data-dir (separate or "=" form) are allowed.
func rushListFlags(argv []string) bool {
	for i := 0; i < len(argv); {
		switch rushFlagValue(argv[i], []string{"--cwd", "--data-dir"}) {
		case 2:
			if i+1 >= len(argv) || strings.HasPrefix(argv[i+1], "-") {
				return false
			}
			i += 2
		case 1:
			i++
		default:
			return false
		}
	}
	return true
}

// rushRunParse validates `lock run` flags in any order around the single
// positional name, then requires the `--` payload separator. The returned
// slice is the inner command payload.
func rushRunParse(argv []string) ([]string, bool) {
	name := ""
	for i := 0; i < len(argv); {
		if argv[i] == "--" {
			if name == "" || i+1 >= len(argv) {
				return nil, false
			}
			return argv[i+1:], true
		}
		if argv[i] == "--force-safe" || strings.HasPrefix(argv[i], "--force-safe=") &&
			len(argv[i]) > len("--force-safe=") {
			i++
			continue
		}
		switch n := rushFlagValue(argv[i], lockRunValueFlags); n {
		case 2:
			if i+1 >= len(argv) || strings.HasPrefix(argv[i+1], "-") {
				return nil, false
			}
			i += 2
		case 1:
			i++
		default:
			if name != "" || argv[i] == "" || strings.HasPrefix(argv[i], "-") {
				return nil, false
			}
			name = argv[i]
			i++
		}
	}
	return nil, false
}

// RushResultCommand recognizes the read-only `rush result` forms
// (internal/serve/cmd/admin/reports/result.go): exactly one positional
// session-id-or-path plus render-only flags in any order. It writes
// nothing and spawns nothing; it never carries an executable payload.
func RushResultCommand(args []string, windows bool) bool {
	if len(args) < 2 || canonicalExecutableForPlatform(args[0], windows) != "rush" {
		return false
	}
	rest, ok := rushGlobals(args[1:])
	if !ok || len(rest) == 0 || rest[0] != "result" {
		return false
	}
	boolFlags := []string{"--json", "--review", "--history"}
	valueFlags := []string{"--field", "--check-capture"}
	positional := ""
	separatorSeen := false
	for i := 0; i < len(rest[1:]); i++ {
		tok := rest[1:][i]
		if tok == "--" && !separatorSeen {
			separatorSeen = true
			continue
		}
		for _, name := range boolFlags {
			if tok == name || (strings.HasPrefix(tok, name+"=") &&
				(strings.HasSuffix(tok, "=true") || strings.HasSuffix(tok, "=false"))) {
				goto next
			}
		}
		switch rushFlagValue(tok, valueFlags) {
		case 2:
			if i+1 >= len(rest[1:]) || strings.HasPrefix(rest[1:][i+1], "-") {
				return false
			}
			i++
		case 1:
		default:
			if positional != "" || tok == "" || strings.HasPrefix(tok, "-") {
				return false
			}
			positional = tok
		}
	next:
	}
	return positional != ""
}
