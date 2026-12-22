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

// The lane-cycle facts of the installed playbook, and the same commands and
// flags in the real command tree.
func TestLaneCycleCommandsPinned(t *testing.T) {
	body, err := loadSkillBody(t, "claude_slash_command")
	require.NoError(t, err)
	for _, fact := range []string{
		"PARENT ONLY", "rush worktree commit <slug>", "rush worktree sync <slug>",
		"rush worktree push <slug>", "rush worktree pr <slug>", "rush worktree land <slug> --pr <n>",
		"OFF until the operator sets `options.worktree.publish` in the GLOBAL config",
		"rush ci wait <pr, run id or sha>", "3 `not_acquired`", "rush wait <session>...",
		"--write-scope <glob>", `exit_reason: "scope_violation"`, "--until-review-pass", "--system-prompt-include <file>",
		"rush sessions verify <session-id>", "rush worktree prune --merged-into <branch>", "options.worktree.before_commit",
	} {
		require.Contains(t, body, fact)
	}
	root := cli.NewRootCmd()
	for _, c := range []struct {
		path  []string
		flags []string
	}{
		{[]string{"worktree", "commit"}, []string{"all", "paths", "from-last-run", "exclude", "message", "message-file", "trailer"}},
		{[]string{"worktree", "sync"}, []string{"from", "fetch", "strategy", "keep-conflicts"}},
		{[]string{"worktree", "push"}, []string{"remote", "set-upstream"}},
		{[]string{"worktree", "pr"}, []string{"title", "body", "body-file", "base", "draft"}},
		{[]string{"worktree", "land"}, []string{"pr", "merge", "squash", "require-checks", "allow-fail", "match-head"}},
		{[]string{"worktree", "prune"}, []string{"merged-into", "older-than", "dry-run", "keep-branch"}},
		{[]string{"wait"}, []string{"any", "timeout", "json"}},
		{[]string{"ci", "wait"}, []string{"allow-fail", "rerun-unacquired", "timeout", "json"}},
		{[]string{"sessions", "verify"}, []string{"verify", "verify-row", "verify-wrap"}},
		{[]string{"run"}, []string{"write-scope", "write-deny", "scope-revert", "until-review-pass", "max-attempts", "prompt-file", "system-prompt-include"}},
		{[]string{"whatsnew"}, []string{"since"}},
	} {
		for _, flag := range c.flags {
			requireCommandFlags(t, root, c.path, flag, "")
		}
	}
}
