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

// rushWorktreeReadValueFlags maps each read-only worktree subcommand to
// the value flags it accepts.
var rushWorktreeReadValueFlags = map[string][]string{
	"status": {"--base"},
	"diff":   {"--base"},
	"log":    {"--range", "--base"},
}

// rushWorktreeReadBoolFlags maps each read-only worktree subcommand to
// its bare boolean flags.
var rushWorktreeReadBoolFlags = map[string][]string{
	"status": {"--json", "--all"},
	"diff":   {"--stat", "--name-only"},
	"log":    {"--json"},
}

// RushWorktreeReadCommand recognizes the read-only `rush worktree
// status|diff|log` forms for the agent guard. It returns the requested
// lane slug (empty when `--all` was given) and ok; all is true only for
// `status --all`. Any other shape, flag or extra positional is refused so
// the agent's allow-list cannot widen.
func RushWorktreeReadCommand(args []string, windows bool) (slug string, all bool, ok bool) {
	refuse := func() (string, bool, bool) {
		return "", false, false
	}
	if len(args) < 3 || canonicalExecutableForPlatform(args[0], windows) != "rush" {
		return refuse()
	}
	rest, ok := rushGlobals(args[1:])
	if !ok || len(rest) < 3 || rest[0] != "worktree" {
		return refuse()
	}
	sub := rest[1]
	boolFlags, isRead := rushWorktreeReadBoolFlags[sub]
	if !isRead {
		return refuse()
	}
	valueFlags := rushWorktreeReadValueFlags[sub]
	argv := rest[2:]
	slug = ""
	all = false
	positionals := 0
	for i := 0; i < len(argv); i++ {
		tok := argv[i]
		if sub == "diff" && tok == "--" {
			// Everything after `--` is paths; require at least one. The slug
			// must come before it: cobra would read the first path as the slug.
			if slug != "" && i+1 < len(argv) {
				return slug, all, true
			}
			return refuse()
		}
		// Boolean flags are accepted as bare tokens only, never with `=`.
		bare := false
		for _, name := range boolFlags {
			if tok == name {
				bare = true
				if sub == "status" && tok == "--all" {
					all = true
				}
				break
			}
		}
		if bare {
			continue
		}
		if sub == "log" && (tok == "-n" || tok == "--n") {
			if i+1 >= len(argv) || argv[i+1] == "" || strings.HasPrefix(argv[i+1], "-") {
				return refuse()
			}
			i++
			continue
		}
		if sub == "log" && (strings.HasPrefix(tok, "-n=") || strings.HasPrefix(tok, "--n=")) &&
			len(tok) > 3 {
			continue
		}
		switch n := rushFlagValue(tok, valueFlags); n {
		case 2:
			if i+1 >= len(argv) || argv[i+1] == "" || strings.HasPrefix(argv[i+1], "-") {
				return refuse()
			}
			i++
		case 1:
		default:
			if tok == "" || strings.HasPrefix(tok, "-") {
				return refuse()
			}
			positionals++
			if positionals > 1 {
				return refuse()
			}
			slug = tok
		}
	}
	if sub == "diff" && slug == "" {
		return refuse()
	}
	if sub == "log" && slug == "" {
		return refuse()
	}
	if sub == "status" && all == (slug != "") {
		// Either `--all` with no slug, or exactly one slug: not both,
		// not neither.
		return refuse()
	}
	return slug, all, true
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
