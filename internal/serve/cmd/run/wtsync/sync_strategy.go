// Strategy resolution and conflict resolution drivers for the `wtsync`
// worktree sync feature: rule glob matching, .rush/sync.toml parsing,
// and the per-strategy conflict resolvers.
package wtsync

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/PHPCraftdream/rush/internal/kit/sys/gitcmd"
	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/PHPCraftdream/rush/internal/kit/sys/shell"
	"github.com/bmatcuk/doublestar/v4"
)

// Strategy constants name the conflict resolution strategies a sync rule
// can select.
const (
	StrategyTheirs      = "theirs"
	StrategyOurs        = "ours"
	StrategyUnionLines  = "union-lines"
	StrategyUnionBlocks = "union-blocks"
	StrategyManual      = "manual"
	StrategyCmd         = "cmd"
)

// SyncFile is one changed path reported by `git diff --name-status`.
type SyncFile struct {
	Path   string `json:"path"`
	Status string `json:"status"`
}

// SyncConflict is one unmerged path reported by `git status --porcelain`.
type SyncConflict struct {
	Path string `json:"path"`
	Kind string `json:"kind"`
}

// SyncRule is one conflict-resolution rule, either from a --strategy flag
// or from .rush/sync.toml.
type SyncRule struct {
	Glob     string
	Strategy string
	Cmd      []string
	Post     string
	// Source names where the rule came from ("--strategy" or the toml
	// file path) for error and log messages.
	Source string
}

// validateStrategyGlob rejects empty globs and globs doublestar cannot
// compile.
func validateStrategyGlob(glob string) error {
	if glob == "" {
		return fmt.Errorf("glob must not be empty")
	}
	if _, err := doublestar.Match(glob, "probe"); err != nil {
		return fmt.Errorf("invalid glob %q: %w", glob, err)
	}
	return nil
}

// validateStrategyName accepts only the six strategy constants and names
// them all in its error, so callers see the full menu on a typo.
func validateStrategyName(s string) error {
	switch s {
	case StrategyTheirs, StrategyOurs, StrategyUnionLines,
		StrategyUnionBlocks, StrategyManual, StrategyCmd:
		return nil
	}
	return fmt.Errorf(
		"unknown strategy %q; expected theirs, ours, union-lines, union-blocks, manual, cmd",
		s)
}

// parseStrategyFlags turns repeated --strategy <glob>=<strategy> flag
// values into rules. The cmd strategy is flag-unavailable by design: a
// flag cannot carry the command array.
func parseStrategyFlags(values []string) ([]SyncRule, error) {
	rules := make([]SyncRule, 0, len(values))
	for _, raw := range values {
		idx := strings.LastIndex(raw, "=")
		if idx < 0 {
			return nil, fmt.Errorf("--strategy %q: expected <glob>=<strategy>", raw)
		}
		glob := strings.TrimSpace(raw[:idx])
		strategy := strings.TrimSpace(raw[idx+1:])
		if glob == "" || strategy == "" {
			return nil, fmt.Errorf("--strategy %q: expected <glob>=<strategy>", raw)
		}
		if err := validateStrategyGlob(glob); err != nil {
			return nil, err
		}
		if err := validateStrategyName(strategy); err != nil {
			return nil, err
		}
		if strategy == StrategyCmd {
			return nil, fmt.Errorf("--strategy %q: the cmd strategy is only available from "+
				".rush/sync.toml (a flag cannot supply a command)", raw)
		}
		rules = append(rules, SyncRule{Glob: glob, Strategy: strategy, Source: "--strategy"})
	}
	return rules, nil
}

// loadSyncRules reads .rush/sync.toml from mainRoot. A missing file
// means no rules, not an error.
func loadSyncRules(mainRoot string) ([]SyncRule, error) {
	path := filepath.Join(mainRoot, ".rush", "sync.toml")
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("could not read %s: %w", path, err)
	}
	return parseSyncTOML(path, string(data))
}

// syncTOMLRule is the in-progress rule being parsed.
type syncTOMLRule struct {
	glob     string
	strategy string
	cmd      []string
	post     string
	keys     map[string]bool
}

// parseSyncTOML parses the strict documented subset of TOML the sync
// config uses: line-based parsing with `[[rule]]` tables only and the
// string keys glob, strategy, cmd (string array), and post. Anything
// else (other tables, unknown keys, duplicate keys, exotic value syntax)
// is refused with a line-numbered error.
func parseSyncTOML(path, text string) ([]SyncRule, error) {
	fail := func(line int, format string, args ...any) error {
		return fmt.Errorf("%s:%d: %s", path, line, fmt.Sprintf(format, args...))
	}
	var rules []SyncRule
	var cur *syncTOMLRule
	ruleIndex := 0
	finish := func(line int) error {
		if cur == nil {
			return nil
		}
		ruleIndex++
		if cur.glob == "" {
			return fail(line, "rule %d: glob is required", ruleIndex)
		}
		if cur.strategy == "" {
			return fail(line, "rule %d: strategy is required", ruleIndex)
		}
		if err := validateStrategyGlob(cur.glob); err != nil {
			return fail(line, "rule %d: %v", ruleIndex, err)
		}
		if err := validateStrategyName(cur.strategy); err != nil {
			return fail(line, "rule %d: %v", ruleIndex, err)
		}
		if cur.strategy != StrategyCmd && len(cur.cmd) > 0 {
			return fail(line, "rule %d: cmd is only valid with strategy = \"cmd\"", ruleIndex)
		}
		if cur.strategy == StrategyCmd &&
			(len(cur.cmd) == 0 || strings.TrimSpace(cur.cmd[0]) == "") {
			return fail(line, "rule %d: cmd strategy requires a non-empty cmd string array",
				ruleIndex)
		}
		rules = append(rules, SyncRule{
			Glob: cur.glob, Strategy: cur.strategy,
			Cmd: cur.cmd, Post: cur.post, Source: path,
		})
		cur = nil
		return nil
	}

	for i, rawLine := range strings.Split(text, "\n") {
		line := strings.TrimRight(rawLine, "\r")
		line = stripTOMLComment(line)
		line = strings.TrimSpace(line)
		lineNo := i + 1
		if line == "" {
			continue
		}
		if line == "[[rule]]" {
			if err := finish(lineNo); err != nil {
				return nil, err
			}
			cur = &syncTOMLRule{keys: map[string]bool{}}
			continue
		}
		if strings.HasPrefix(line, "[") {
			return nil, fail(lineNo, "unsupported table %q; only [[rule]] is supported", line)
		}
		key, value, found := strings.Cut(line, "=")
		if !found {
			return nil, fail(lineNo, "expected key = value")
		}
		key = strings.TrimSpace(key)
		if cur == nil {
			return nil, fail(lineNo, "key %q appears outside a [[rule]] table", key)
		}
		switch key {
		case "glob", "strategy", "cmd", "post":
		default:
			return nil, fail(lineNo, "unknown key %q; expected glob, strategy, cmd or post", key)
		}
		if cur.keys[key] {
			return nil, fail(lineNo, "duplicate key %q in one rule", key)
		}
		cur.keys[key] = true
		value = strings.TrimSpace(value)
		switch key {
		case "cmd":
			arr, err := parseTOMLStringArray(path, lineNo, value)
			if err != nil {
				return nil, err
			}
			cur.cmd = arr
		default:
			s, err := parseTOMLStringValue(path, lineNo, value)
			if err != nil {
				return nil, err
			}
			switch key {
			case "glob":
				cur.glob = s
			case "strategy":
				cur.strategy = s
			case "post":
				cur.post = s
			}
		}
	}
	if err := finish(len(strings.Split(text, "\n")) + 1); err != nil {
		return nil, err
	}
	return rules, nil
}

// stripTOMLComment removes a trailing comment: the first `#` that sits
// outside any quoted string (double-quoted strings honor backslash
// escapes; single-quoted strings are literal).
func stripTOMLComment(line string) string {
	var inDouble, inSingle bool
	for i := 0; i < len(line); i++ {
		c := line[i]
		switch {
		case inSingle:
			if c == '\'' {
				inSingle = false
			}
		case inDouble:
			switch c {
			case '\\':
				i++
			case '"':
				inDouble = false
			}
		case c == '"':
			inDouble = true
		case c == '\'':
			inSingle = true
		case c == '#':
			return line[:i]
		}
	}
	return line
}

// parseTOMLStringValue parses one quoted string value: a double-quoted
// basic string with the escapes \\, \", \n, \t, \r, or a single-quoted
// literal string.
func parseTOMLStringValue(path string, lineNo int, value string) (string, error) {
	fail := func(format string, args ...any) error {
		return fmt.Errorf("%s:%d: %s", path, lineNo, fmt.Sprintf(format, args...))
	}
	if strings.HasPrefix(value, "\"") {
		if len(value) < 2 || !strings.HasSuffix(value, "\"") {
			return "", fail("unterminated string")
		}
		return unescapeBasicString(path, lineNo, value[1:len(value)-1])
	}
	if strings.HasPrefix(value, "'") {
		if len(value) < 2 || !strings.HasSuffix(value, "'") {
			return "", fail("unterminated string")
		}
		return value[1 : len(value)-1], nil
	}
	return "", fail("value must be a quoted string or string array")
}

// unescapeBasicString decodes the escape sequences the sync config
// allows inside double-quoted strings.
func unescapeBasicString(path string, lineNo int, s string) (string, error) {
	fail := func(format string, args ...any) error {
		return fmt.Errorf("%s:%d: %s", path, lineNo, fmt.Sprintf(format, args...))
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c != '\\' {
			b.WriteByte(c)
			continue
		}
		i++
		if i >= len(s) {
			return "", fail("unterminated string")
		}
		switch s[i] {
		case '\\':
			b.WriteByte('\\')
		case '"':
			b.WriteByte('"')
		case 'n':
			b.WriteByte('\n')
		case 't':
			b.WriteByte('\t')
		case 'r':
			b.WriteByte('\r')
		default:
			return "", fail("unknown escape \\%c", s[i])
		}
	}
	return b.String(), nil
}

// parseTOMLStringArray parses a `[ ... ]` array of quoted strings
// (either quote style) separated by commas that sit OUTSIDE any quoted
// string: a comma inside a quoted item never splits. Empty arrays and a
// single trailing comma after the last item are allowed; any other empty
// item, an unterminated quote, or a non-quoted item is refused.
func parseTOMLStringArray(path string, lineNo int, value string) ([]string, error) {
	fail := func(format string, args ...any) error {
		return fmt.Errorf("%s:%d: %s", path, lineNo, fmt.Sprintf(format, args...))
	}
	if !strings.HasPrefix(value, "[") || !strings.HasSuffix(value, "]") {
		return nil, fail("value must be a quoted string or string array")
	}
	inner := value[1 : len(value)-1]
	var items []string
	var cur strings.Builder
	inDouble, inSingle, escape := false, false, false
	trailingComma := false
	sawItem := func() bool { return strings.TrimSpace(cur.String()) != "" }
	flush := func() error {
		item := strings.TrimSpace(cur.String())
		cur.Reset()
		if item == "" {
			return fail("empty array item; only a single trailing comma is allowed")
		}
		items = append(items, item)
		return nil
	}
	for i := 0; i < len(inner); i++ {
		c := inner[i]
		switch {
		case escape:
			// The escape sequence belongs to the item verbatim;
			// unescaping happens later in parseTOMLStringValue.
			cur.WriteByte('\\')
			cur.WriteByte(c)
			escape = false
		case inSingle:
			if c == '\'' {
				inSingle = false
				cur.WriteByte(c)
			} else {
				cur.WriteByte(c)
			}
		case inDouble:
			if c == '\\' {
				escape = true
				continue
			}
			if c == '"' {
				inDouble = false
			}
			cur.WriteByte(c)
		case c == '"':
			inDouble = true
			cur.WriteByte(c)
		case c == '\'':
			inSingle = true
			cur.WriteByte(c)
		case c == ',':
			if inDouble || inSingle {
				cur.WriteByte(c)
				continue
			}
			if !sawItem() {
				// No content since the last comma: a single trailing
				// comma after the last item is allowed, any other
				// empty item is refused.
				if trailingComma {
					return nil, fail("empty array item; only a single trailing comma is allowed")
				}
				trailingComma = true
				continue
			}
			if err := flush(); err != nil {
				return nil, err
			}
			trailingComma = false
		default:
			if !sawItem() {
				trailingComma = false
			}
			cur.WriteByte(c)
		}
	}
	if inDouble || inSingle {
		return nil, fail("unterminated string in array")
	}
	if sawItem() {
		if err := flush(); err != nil {
			return nil, err
		}
	}
	out := make([]string, 0, len(items))
	for _, item := range items {
		s, err := parseTOMLStringValue(path, lineNo, item)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, nil
}

// matchRuleIndex returns the index of the FIRST rule whose glob matches
// path (slash-normalized), or -1 when no rule matches.
func matchRuleIndex(rules []SyncRule, path string) int {
	p := filepath.ToSlash(path)
	for i, rule := range rules {
		if ok, _ := doublestar.Match(rule.Glob, p); ok {
			return i
		}
	}
	return -1
}

// syncConflictsFromStatus parses `git status --porcelain` in dir and
// returns every unmerged path with its conflict kind: add-add (AA),
// delete-modify (DD, AU, UA, DU, UD), and content (UU). Paths are
// read NUL-separated: git quotes unusual names otherwise.
func syncConflictsFromStatus(ctx context.Context, dir string) ([]SyncConflict, error) {
	out, err := gitcmd.Bytes(ctx, dir, "status", "--porcelain", "-z", "--untracked-files=no", "--no-renames")
	if err != nil {
		return nil, err
	}
	conflicts := []SyncConflict{}
	for _, line := range strings.Split(string(out), "\x00") {
		if len(line) < 4 {
			continue
		}
		xy, path := line[:2], line[3:]
		kind := ""
		switch xy {
		case "AA":
			kind = "add-add"
		case "DD", "AU", "UA", "DU", "UD":
			kind = "delete-modify"
		case "UU":
			kind = "content"
		}
		if kind == "" {
			continue
		}
		conflicts = append(conflicts, SyncConflict{Path: path, Kind: kind})
	}
	return conflicts, nil
}

// resolveConflictWithRule resolves one conflicted path in dir using the
// rule's strategy, staging the result. resolved=false with a nil error
// means the strategy leaves the conflict for the operator (manual, or a
// cmd driver that declined).
func resolveConflictWithRule(
	ctx context.Context, dir string, rule SyncRule, path string, stderr io.Writer,
) (resolved bool, err error) {
	switch rule.Strategy {
	case StrategyManual:
		return false, nil
	case StrategyTheirs:
		err := takeSide(ctx, dir, path, 3)
		return err == nil, err
	case StrategyOurs:
		err := takeSide(ctx, dir, path, 2)
		return err == nil, err
	case StrategyUnionLines, StrategyUnionBlocks:
		ours, haveOurs, err := readStage(ctx, dir, path, 2)
		if err != nil {
			return false, err
		}
		theirs, haveTheirs, err := readStage(ctx, dir, path, 3)
		if err != nil {
			return false, err
		}
		if !haveOurs || !haveTheirs {
			return false, nil // one side deleted the file: a union would bring it back
		}
		merged := unionLines(ours, theirs)
		if rule.Strategy == StrategyUnionBlocks {
			merged = unionBlocks(ours, theirs)
		}
		if err := writeResolvedFile(dir, path, merged); err != nil {
			return false, err
		}
		if err := stageResolved(ctx, dir, path); err != nil {
			return false, err
		}
		return true, nil
	case StrategyCmd:
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		data, ok, err := runCmdDriver(ctx, dir, rule, path, stderr)
		if err != nil {
			return false, err
		}
		if !ok {
			return false, nil
		}
		if err := writeResolvedFile(dir, path, data); err != nil {
			return false, err
		}
		if err := stageResolved(ctx, dir, path); err != nil {
			return false, err
		}
		return true, nil
	default:
		return false, fmt.Errorf("unknown sync strategy %q", rule.Strategy)
	}
}

// writeResolvedFile writes data to the resolved path inside dir.
// The path must be relative and stay inside dir.
func writeResolvedFile(dir, path string, data []byte) error {
	if path == "" || filepath.IsAbs(path) || filepath.VolumeName(path) != "" {
		return fmt.Errorf("invalid conflict path %q", path)
	}
	abs := filepath.Clean(filepath.Join(dir, filepath.FromSlash(path)))
	rel, err := filepath.Rel(dir, abs)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("conflict path %q escapes %q", path, dir)
	}
	parent := filepath.Dir(abs)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return fmt.Errorf("could not create directory %s for resolved path: %w", parent, err)
	}
	if err := os.WriteFile(abs, data, 0o644); err != nil {
		return fmt.Errorf("could not write resolved path %s: %w", abs, err)
	}
	return nil
}

// stageResolved stages one resolved path with `git add -A -- <path>`.
func stageResolved(ctx context.Context, dir, path string) error {
	if _, err := gitcmd.In(ctx, dir, "--literal-pathspecs", "add", "-A", "--", path); err != nil {
		return fmt.Errorf("failed to stage resolved path %s in %s: %w", path, dir, err)
	}
	return nil
}

// unionLines merges both sides line by line: ours (lane) lines come
// first, theirs (base) lines second, in order, dropping any exact
// duplicate line (duplicates within one side, including blank lines, are
// also kept once). The output is newline-terminated.
func unionLines(ours, theirs []byte) []byte {
	seen := map[string]bool{}
	var lines []string
	for _, side := range [][]byte{ours, theirs} {
		if len(side) == 0 {
			continue
		}
		parts := strings.Split(string(side), "\n")
		if len(parts) > 0 && parts[len(parts)-1] == "" {
			parts = parts[:len(parts)-1]
		}
		for _, line := range parts {
			if seen[line] {
				continue
			}
			seen[line] = true
			lines = append(lines, line)
		}
	}
	if len(lines) == 0 {
		return []byte{}
	}
	return []byte(strings.Join(lines, "\n") + "\n")
}

// unionBlocks merges both sides as blocks separated by blank lines;
// lane (ours) blocks come first, base (theirs) blocks second, and
// duplicate blocks (exact text match) are kept once. The output is
// blank-line separated and newline-terminated.
func unionBlocks(ours, theirs []byte) []byte {
	splitBlocks := func(side []byte) []string {
		if len(side) == 0 {
			return nil
		}
		var blocks []string
		var cur []string
		for _, line := range strings.Split(string(side), "\n") {
			if strings.TrimSpace(line) == "" {
				if len(cur) > 0 {
					blocks = append(blocks, strings.Join(cur, "\n"))
					cur = nil
				}
				continue
			}
			cur = append(cur, line)
		}
		if len(cur) > 0 {
			blocks = append(blocks, strings.Join(cur, "\n"))
		}
		return blocks
	}
	seen := map[string]bool{}
	var blocks []string
	for _, side := range [][]byte{ours, theirs} {
		for _, block := range splitBlocks(side) {
			if seen[block] {
				continue
			}
			seen[block] = true
			blocks = append(blocks, block)
		}
	}
	if len(blocks) == 0 {
		return []byte{}
	}
	return []byte(strings.Join(blocks, "\n\n") + "\n")
}

// runCmdDriver runs a cmd-strategy merge driver: argv is rule.Cmd[1:]
// followed by base, ours, theirs, and out file paths inside a fresh
// temp directory. A zero exit with a readable out file means resolved;
// any start/run failure or missing out file means unresolved (a silent
// fallback to manual), except a cancelled context, which is an error.
func runCmdDriver(
	ctx context.Context, dir string, rule SyncRule, path string, stderr io.Writer,
) (data []byte, resolved bool, err error) {
	tmp, err := os.MkdirTemp("", "rush-sync-cmd-")
	if err != nil {
		return nil, false, fmt.Errorf("could not create temp dir for cmd driver: %w", err)
	}
	defer func() { _ = os.RemoveAll(tmp) }()

	writeStage := func(name string, stage int) (string, error) {
		p := filepath.Join(tmp, name)
		payload, _, err := readStage(ctx, dir, path, stage)
		if err != nil {
			return "", err
		}
		if err := os.WriteFile(p, payload, 0o644); err != nil {
			return "", err
		}
		return p, nil
	}
	basePath, err := writeStage("base", 1)
	if err != nil {
		return nil, false, fmt.Errorf("could not write cmd driver base file: %w", err)
	}
	oursPath, err := writeStage("ours", 2)
	if err != nil {
		return nil, false, fmt.Errorf("could not write cmd driver ours file: %w", err)
	}
	theirsPath, err := writeStage("theirs", 3)
	if err != nil {
		return nil, false, fmt.Errorf("could not write cmd driver theirs file: %w", err)
	}
	outPath := filepath.Join(tmp, "out")

	argv := append(append([]string{}, rule.Cmd[1:]...),
		basePath, oursPath, theirsPath, outPath)
	c := platform.Command(ctx, rule.Cmd[0], argv...)
	c.Dir = dir
	gitcmd.StripHookEnv(c)
	if stderr == nil {
		stderr = io.Discard
	}
	c.Stdout = stderr
	c.Stderr = stderr
	if err := c.Run(); err != nil {
		if ctx.Err() != nil {
			return nil, false, ctx.Err()
		}
		return nil, false, nil
	}
	data, readErr := os.ReadFile(outPath)
	if readErr != nil {
		return nil, false, nil
	}
	return data, true, nil
}

// runRulePost runs the rule's post command through the embedded shell in
// dir, with the hook-exported git variables stripped from the
// environment. An empty post is a no-op.
func runRulePost(ctx context.Context, dir string, rule SyncRule, stderr io.Writer) error {
	if strings.TrimSpace(rule.Post) == "" {
		return nil
	}
	w := stderr
	if w == nil {
		w = io.Discard
	}
	if err := shell.Run(ctx, shell.RunOptions{
		Command: rule.Post,
		Cwd:     dir,
		Env:     gitcmd.WithoutHookEnv(os.Environ()),
		Stdout:  w,
		Stderr:  w,
	}); err != nil {
		return fmt.Errorf("post command for rule glob %q (%s) failed in %s: %w",
			rule.Glob, rule.Source, dir, err)
	}
	return nil
}
