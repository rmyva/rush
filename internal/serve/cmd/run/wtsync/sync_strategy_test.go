// Unit tests for wtsync strategy resolution: --strategy flag parsing,
// .rush/sync.toml parsing, the union strategies, glob rule matching, and
// the options.worktree hook config validation.
package wtsync

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/stretchr/testify/require"
)

func TestParseStrategyFlags(t *testing.T) {
	t.Helper()

	// A single valid flag.
	rules, err := parseStrategyFlags([]string{"**/Cargo.lock=theirs"})
	require.NoError(t, err)
	require.Len(t, rules, 1)
	require.Equal(t, "**/Cargo.lock", rules[0].Glob)
	require.Equal(t, StrategyTheirs, rules[0].Strategy)
	require.Equal(t, "--strategy", rules[0].Source)
	require.Empty(t, rules[0].Cmd)
	require.Empty(t, rules[0].Post)

	// Multiple flags keep command-line order.
	rules, err = parseStrategyFlags([]string{
		"**/Cargo.lock=theirs", "**/*.gen.ts=ours", "docs/**=manual",
	})
	require.NoError(t, err)
	require.Len(t, rules, 3)
	require.Equal(t, "**/Cargo.lock", rules[0].Glob)
	require.Equal(t, StrategyTheirs, rules[0].Strategy)
	require.Equal(t, "**/*.gen.ts", rules[1].Glob)
	require.Equal(t, StrategyOurs, rules[1].Strategy)
	require.Equal(t, "docs/**", rules[2].Glob)
	require.Equal(t, StrategyManual, rules[2].Strategy)

	// The split is at the LAST "=" so a glob may contain "=".
	rules, err = parseStrategyFlags([]string{"dir=x/file=ours"})
	require.NoError(t, err)
	require.Len(t, rules, 1)
	require.Equal(t, "dir=x/file", rules[0].Glob)
	require.Equal(t, StrategyOurs, rules[0].Strategy)

	// Error cases.
	for _, tc := range []struct {
		name     string
		value    string
		contains []string
	}{
		{"missing equals", "Cargo.lock", []string{"expected <glob>=<strategy>"}},
		{"empty glob", "=theirs", []string{"expected <glob>=<strategy>"}},
		{"empty strategy", "Cargo.lock=", []string{"expected <glob>=<strategy>"}},
		{"unknown strategy", "Cargo.lock=nope", []string{
			`unknown strategy "nope"`, "theirs", "ours", "union-lines",
			"union-blocks", "manual", "cmd",
		}},
		{"invalid glob", "[=theirs", []string{"invalid glob"}},
		{"cmd strategy", "shared.txt=cmd", []string{
			"only available from .rush/sync.toml",
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rules, err := parseStrategyFlags([]string{tc.value})
			require.Error(t, err)
			require.Nil(t, rules)
			for _, want := range tc.contains {
				require.Contains(t, err.Error(), want)
			}
		})
	}
}

func TestParseSyncTOML(t *testing.T) {
	t.Helper()

	// A valid document exercising every supported syntax.
	valid := `# Regenerate after taking the incoming Cargo.lock.
[[rule]]
glob = "**/Cargo.lock"   # trailing comment
strategy = "theirs"
post = "cargo generate-lockfile"

[[rule]]
glob = 'literal/glob'
strategy = "cmd"
cmd = ["prog", "arg,with,commas", 'single']
post = "./tools/validate"
`
	rules, err := parseSyncTOML("sync.toml", valid)
	require.NoError(t, err)
	require.Len(t, rules, 2)

	require.Equal(t, "**/Cargo.lock", rules[0].Glob)
	require.Equal(t, StrategyTheirs, rules[0].Strategy)
	require.Equal(t, "cargo generate-lockfile", rules[0].Post)
	require.Nil(t, rules[0].Cmd)
	require.Equal(t, "sync.toml", rules[0].Source)

	// The second rule keeps strategy = "cmd" even though a post key
	// appears after the strategy key (regression: post used to
	// overwrite the strategy).
	require.Equal(t, "literal/glob", rules[1].Glob)
	require.Equal(t, StrategyCmd, rules[1].Strategy)
	require.Equal(t, []string{"prog", "arg,with,commas", "single"}, rules[1].Cmd)
	require.Equal(t, "./tools/validate", rules[1].Post)

	// Double-quoted escapes decode.
	rules, err = parseSyncTOML("sync.toml",
		"[[rule]]\nglob = \"a\\\\b\\t\\n\\r\\\"c\"\nstrategy = \"theirs\"\n")
	require.NoError(t, err)
	require.Len(t, rules, 1)
	require.Equal(t, "a\\b\t\n\r\"c", rules[0].Glob)

	// A single trailing comma in a cmd array is allowed.
	rules, err = parseSyncTOML("sync.toml",
		"[[rule]]\nglob = \"g\"\nstrategy = \"cmd\"\ncmd = [\"prog\",]\n")
	require.NoError(t, err)
	require.Equal(t, []string{"prog"}, rules[0].Cmd)

	// Invalid documents: each error names the substring and the
	// path:line prefix.
	for _, tc := range []struct {
		name     string
		text     string
		contains string
	}{
		{"key outside rule", "glob = \"g\"\n", `key "glob" appears outside a [[rule]] table`},
		{"unsupported table", "[other]\nglob = \"g\"\n", "unsupported table"},
		{"unknown key", "[[rule]]\nglob = \"g\"\nstrategy = \"theirs\"\nfoo = \"x\"\n", `unknown key "foo"`},
		{"duplicate key", "[[rule]]\nglob = \"g\"\nglob = \"h\"\nstrategy = \"theirs\"\n", `duplicate key "glob"`},
		{"missing glob", "[[rule]]\nstrategy = \"theirs\"\n", "glob is required"},
		{"missing strategy", "[[rule]]\nglob = \"g\"\n", "strategy is required"},
		{"unknown strategy", "[[rule]]\nglob = \"g\"\nstrategy = \"nope\"\n", "unknown strategy"},
		{"invalid glob", "[[rule]]\nglob = \"[\"\nstrategy = \"theirs\"\n", "invalid glob"},
		{"cmd with theirs", "[[rule]]\nglob = \"g\"\nstrategy = \"theirs\"\ncmd = [\"prog\"]\n", `cmd is only valid with strategy = "cmd"`},
		{"cmd with empty array", "[[rule]]\nglob = \"g\"\nstrategy = \"cmd\"\ncmd = []\n", "cmd strategy requires a non-empty cmd"},
		{"cmd without strategy", "[[rule]]\nglob = \"g\"\ncmd = [\"prog\"]\n", "strategy is required"},
		{"unterminated string", "[[rule]]\nglob = \"g\nstrategy = \"theirs\"\n", "unterminated string"},
		{"unknown escape", "[[rule]]\nglob = \"a\\qb\"\nstrategy = \"theirs\"\n", "unknown escape \\q"},
		{"empty array item", "[[rule]]\nglob = \"g\"\nstrategy = \"cmd\"\ncmd = [,,]\n", "empty array item"},
		{"non-quoted array item", "[[rule]]\nglob = \"g\"\nstrategy = \"cmd\"\ncmd = [1]\n", "value must be a quoted string"},
		{"unterminated string in array", "[[rule]]\nglob = \"g\"\nstrategy = \"cmd\"\ncmd = [\"a]\n", "unterminated string in array"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rules, err := parseSyncTOML("sync.toml", tc.text)
			require.Error(t, err)
			require.Nil(t, rules)
			require.Contains(t, err.Error(), tc.contains)
			require.Contains(t, err.Error(), "sync.toml:")
		})
	}

	// A single-quoted array item is a valid literal.
	rules, err = parseSyncTOML("sync.toml",
		"[[rule]]\nglob = \"g\"\nstrategy = \"cmd\"\ncmd = ['lit\"eral']\n")
	require.NoError(t, err)
	require.Equal(t, []string{`lit"eral`}, rules[0].Cmd)
}

func TestUnionLines(t *testing.T) {
	t.Helper()
	for _, tc := range []struct {
		name   string
		ours   string
		theirs string
		want   string
	}{
		{
			name:   "dedupe across and within sides",
			ours:   "a\nb\n",
			theirs: "b\nc\n",
			want:   "a\nb\nc\n",
		},
		{
			name:   "duplicate within one side kept once",
			ours:   "x\nx\n",
			theirs: "",
			want:   "x\n",
		},
		{
			name:   "blank lines are lines and deduped",
			ours:   "a\n\nb\n",
			theirs: "\n",
			want:   "a\n\nb\n",
		},
		{
			name:   "empty ours",
			ours:   "",
			theirs: "t\n",
			want:   "t\n",
		},
		{
			name:   "empty theirs",
			ours:   "o\n",
			theirs: "",
			want:   "o\n",
		},
		{
			name:   "both empty",
			ours:   "",
			theirs: "",
			want:   "",
		},
		{
			name:   "inputs without trailing newline",
			ours:   "a\nb",
			theirs: "c",
			want:   "a\nb\nc\n",
		},
		{
			name:   "CRLF stays literal line content",
			ours:   "a\r\n",
			theirs: "",
			want:   "a\r\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := unionLines([]byte(tc.ours), []byte(tc.theirs))
			require.Equal(t, tc.want, string(got))
		})
	}
}

func TestUnionBlocks(t *testing.T) {
	t.Helper()
	for _, tc := range []struct {
		name   string
		ours   string
		theirs string
		want   string
	}{
		{
			name:   "ours blocks first then theirs",
			ours:   "b1a\nb1b\n\nb2\n",
			theirs: "b3\n",
			want:   "b1a\nb1b\n\nb2\n\nb3\n",
		},
		{
			name:   "exact duplicate block deduped",
			ours:   "dup\n\nother\n",
			theirs: "dup\n",
			want:   "dup\n\nother\n",
		},
		{
			name:   "whitespace-only line splits blocks",
			ours:   "a\n   \nb\n",
			theirs: "",
			want:   "a\n\nb\n",
		},
		{
			name:   "multiple blank lines between theirs blocks",
			ours:   "",
			theirs: "x\n\n\ny\n",
			want:   "x\n\ny\n",
		},
		{
			name:   "empty ours",
			ours:   "",
			theirs: "t\n",
			want:   "t\n",
		},
		{
			name:   "both empty",
			ours:   "",
			theirs: "",
			want:   "",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := unionBlocks([]byte(tc.ours), []byte(tc.theirs))
			require.Equal(t, tc.want, string(got))
		})
	}
}

func TestMatchRuleIndex(t *testing.T) {
	t.Helper()
	rules := []SyncRule{
		{Glob: "**/Cargo.lock"},
		{Glob: "**/*.gen.ts"},
	}

	// ** matches at the root and at any depth.
	require.Equal(t, 0, matchRuleIndex(rules, "Cargo.lock"))
	require.Equal(t, 0, matchRuleIndex(rules, "sub/dir/Cargo.lock"))
	require.Equal(t, 1, matchRuleIndex(rules, "src/a.gen.ts"))

	// First matching rule wins.
	first := []SyncRule{{Glob: "**"}, {Glob: "specific"}}
	require.Equal(t, 0, matchRuleIndex(first, "specific"))

	// No match returns -1.
	require.Equal(t, -1, matchRuleIndex(rules, "src/a.ts"))

	// Paths with native separators are normalized to slashes.
	require.Equal(t, 0, matchRuleIndex(rules, filepath.FromSlash("sub/dir/Cargo.lock")))
}

func TestWorktreeHookConfigValidation(t *testing.T) {
	t.Helper()

	t.Run("valid hooks resolve exactly", func(t *testing.T) {
		dir := t.TempDir()
		valid := `{
  "options": {
    "worktree": {
      "after_sync": [
        { "cmd": ["cargo", "generate-lockfile"], "paths": ["Cargo.lock"] }
      ],
      "before_commit": [
        { "cmd": ["npm", "run", "lint"], "paths": ["package-lock.json", "src/gen"] }
      ]
    }
  }
}`
		writeSyncProjectConfig(t, dir, valid)
		wo, err := config.ResolveWorktreeOptions(dir, "")
		require.NoError(t, err)
		require.Len(t, wo.AfterSync, 1)
		require.Equal(t, []string{"cargo", "generate-lockfile"}, wo.AfterSync[0].Cmd)
		require.Equal(t, []string{"Cargo.lock"}, wo.AfterSync[0].Paths)
		require.Len(t, wo.BeforeCommit, 1)
		require.Equal(t, []string{"npm", "run", "lint"}, wo.BeforeCommit[0].Cmd)
		require.Equal(t, []string{"package-lock.json", "src/gen"}, wo.BeforeCommit[0].Paths)
	})

	for _, tc := range []struct {
		name     string
		config   string
		contains string
	}{
		{
			name: "empty after_sync cmd",
			config: `{"options":{"worktree":{"after_sync":[
				{"cmd": [], "paths": ["Cargo.lock"]}]}}}`,
			contains: "options.worktree.after_sync[0].cmd",
		},
		{
			name: "escaping after_sync path",
			config: `{"options":{"worktree":{"after_sync":[
				{"cmd": ["cargo"], "paths": ["../escape.txt"]}]}}}`,
			contains: "options.worktree.after_sync[0].paths[0]",
		},
		{
			name: "empty before_commit cmd",
			config: `{"options":{"worktree":{"before_commit":[
				{"cmd": [""]}]}}}`,
			contains: "options.worktree.before_commit[0].cmd",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			writeSyncProjectConfig(t, dir, tc.config)
			_, err := config.ResolveWorktreeOptions(dir, "")
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.contains)
		})
	}

	// An absolute hook path is refused with the paths[0] key named. The
	// absolute path depends on the temp dir, so this case is built here.
	t.Run("absolute after_sync path", func(t *testing.T) {
		dir := t.TempDir()
		absPath := filepath.Join(dir, "Cargo.lock")
		require.True(t, filepath.IsAbs(absPath))
		cfg := `{"options":{"worktree":{"after_sync":[
			{"cmd": ["cargo"], "paths": ["` +
			strings.ReplaceAll(absPath, `\`, `\\`) + `"]}]}}}`
		writeSyncProjectConfig(t, dir, cfg)
		_, err := config.ResolveWorktreeOptions(dir, "")
		require.Error(t, err)
		require.Contains(t, err.Error(), "options.worktree.after_sync[0].paths[0]")
	})
}
