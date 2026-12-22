package install_test

import (
	"testing"

	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli"
	"github.com/stretchr/testify/require"
)

// Pins the strictly read-only `rush worktree status|diff|log` facts and the
// `rush worktree list` session-link fix in the installed claude slash command
// body, and the commands/flags in the real cobra tree.
func TestWorktreeReadCommandsPinnedInClaudeSlashCommand(t *testing.T) {
	body, err := loadSkillBody(t, "claude_slash_command")
	require.NoError(t, err)
	require.Contains(t, body, "rush worktree status <slug>", "status must be documented")
	require.Contains(t, body, "rush worktree diff <slug>", "diff must be documented")
	require.Contains(t, body, "rush worktree log <slug>", "log must be documented")
	require.Contains(t, body, "STRICTLY READ-ONLY", "read-only wording must be pinned")
	require.Contains(t, body, "the index is NEVER written", "no index write wording must be pinned")
	require.Contains(t, body, "same base rule as status (explicit `--base`, else `options.worktree.default_base`, else `origin/main` if it exists)", "base rule must be pinned")
	require.Contains(t, body, "for the lane's own worktree slug", "guard decision must be pinned")
	require.Contains(t, body, "even with a custom `--session <other-name>` and `--isolated-store`", "list session-link fix must be pinned")
}

func TestWorktreeReadCommandsExistInRootTree(t *testing.T) {
	root := cli.NewRootCmd()
	status := findCommand(t, root, []string{"worktree", "status"})
	require.NotNil(t, status.Flags().Lookup("json"), "status --json")
	require.NotNil(t, status.Flags().Lookup("all"), "status --all")
	require.NotNil(t, status.Flags().Lookup("base"), "status --base")
	diff := findCommand(t, root, []string{"worktree", "diff"})
	require.NotNil(t, diff.Flags().Lookup("stat"), "diff --stat")
	require.NotNil(t, diff.Flags().Lookup("name-only"), "diff --name-only")
	require.NotNil(t, diff.Flags().Lookup("base"), "diff --base")
	log := findCommand(t, root, []string{"worktree", "log"})
	require.NotNil(t, log.Flags().Lookup("n"), "log --n")
	require.NotNil(t, log.Flags().ShorthandLookup("n"), "log -n shorthand")
	require.NotNil(t, log.Flags().Lookup("range"), "log --range")
	require.NotNil(t, log.Flags().Lookup("base"), "log --base")
	require.NotNil(t, log.Flags().Lookup("json"), "log --json")
	requireCommandFlags(t, root, []string{"worktree", "status"}, "json", "")
}
