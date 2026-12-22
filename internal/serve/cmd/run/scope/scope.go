// Package runscope registers and parses the rush run write-scope flag set
// (--write-scope, --write-deny, --scope-revert) used to restrict file
// writes for a single run.
package runscope

import (
	"github.com/PHPCraftdream/rush/internal/kit/fs/writescope"
	"github.com/spf13/cobra"
)

// Config is the parsed write-scope flag set.
type Config struct {
	Scope  []string
	Deny   []string
	Revert bool
}

// Register adds the --write-scope, --write-deny and --scope-revert flags to cmd.
func Register(cmd *cobra.Command) {
	cmd.Flags().StringArray("write-scope", nil, "Restrict file writes for this run to paths matching this glob (repeatable). Paths are relative to the worktree root and slash-separated; '*' matches within one path segment, '?' matches one character in a segment, and '**' as a whole segment matches any number of segments ('src/**' matches 'src' and everything below it); a trailing '/' means the directory subtree. Deny globs win over scope; with neither configured nothing changes (default = unrestricted). Applies to every file-writing tool before it writes (edit, multiedit, write, delete_files, fs_write, fs_replace, fs_write_lines, fs_delete, download), to every delegated sub-agent, and as a post-run check of changed_files/deleted_files (shell-made changes). Example: --write-scope 'crates/server/**' --write-scope 'internal/serve/cmd/run/**'")
	cmd.Flags().StringArray("write-deny", nil, "Deny file writes to paths matching this glob (repeatable; same syntax as --write-scope; deny beats scope; a bare directory name also denies everything beneath it). Example: --write-deny 'crates/other/**'")
	cmd.Flags().Bool("scope-revert", false, "With --write-scope/--write-deny: after a post-run scope violation, restore violating tracked paths from HEAD and delete violating untracked paths; a path that already had uncommitted changes before the run started is refused and left untouched. Reverted/refused paths are reported in the envelope (scope_reverted / scope_revert_refused). Without this flag the violating work stays on disk.")
}

// ParseFlags reads the flags, validates glob syntax, and returns the config.
func ParseFlags(cmd *cobra.Command) (Config, error) {
	scope, err := cmd.Flags().GetStringArray("write-scope")
	if err != nil {
		return Config{}, err
	}
	deny, err := cmd.Flags().GetStringArray("write-deny")
	if err != nil {
		return Config{}, err
	}
	revert, err := cmd.Flags().GetBool("scope-revert")
	if err != nil {
		return Config{}, err
	}
	if err := writescope.ValidateGlobs(scope, "--write-scope"); err != nil {
		return Config{}, err
	}
	if err := writescope.ValidateGlobs(deny, "--write-deny"); err != nil {
		return Config{}, err
	}
	return Config{Scope: scope, Deny: deny, Revert: revert}, nil
}
