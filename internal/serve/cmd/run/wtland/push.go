// `rush worktree push <slug>`: publish a lane worktree branch to an
// allow-listed remote, never forcing and never pushing tags, with a
// JSONL audit line written before success is reported.
package wtland

import (
	"fmt"
	"os"

	"github.com/PHPCraftdream/rush/internal/kit/sys/gitcmd"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	"github.com/spf13/cobra"
)

// NewPushCmd builds the `rush worktree push` command fresh on every
// call so tests can construct independent instances.
func NewPushCmd(probe LiveProbe) *cobra.Command {
	pushCmd := &cobra.Command{
		Use:   "push <slug>",
		Short: "Push a lane worktree branch to an allowed remote (never force, never tags)",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runPush(cmd, args, probe)
		},
		Long: "Push the branch of the rush-managed worktree " +
			"<mainRoot>/worktrees/<slug> to a remote allowed by the publish " +
			"policy.\n\n" +

			"What is pushed: exactly the refspec " +
			"refs/heads/<branch>:refs/heads/<branch> of the lane worktree's " +
			"branch. The command never force-pushes: --force, -f, " +
			"--force-with-lease, --mirror, --delete, plus/colon refspecs and " +
			"tags are refused even if they appear in the assembled git " +
			"argv, which must match the allow-listed shape exactly.\n\n" +

			"Refusals (each changes nothing): a dirty lane, a live session " +
			"lock, a detached HEAD, an unknown slug, a remote or branch the " +
			"policy does not allow, a missing policy, and an unwritable " +
			"audit file. The policy lives in " + publishPolicyKey + " with " +
			"the keys remotes, branch_patterns, land_into and audit_file in " +
			"the global rush config only (a project rush.json cannot enable " +
			"publishing).\n\n" +

			"Audit: one JSONL line " +
			"{ts, command, slug, branch, remote, sha, pr, result} is " +
			"appended to <main>/.rush/audit/publish.jsonl (or the path from " +
			"options.worktree.publish.audit_file) BEFORE success is " +
			"reported; a failed push writes no audit line.\n\n" +

			"Exit codes: 0 pushed; 1 refusal or error.\n\n" +

			"Flags:\n" +
			"  --remote <name>   Allowed remote name from " + publishPolicyKey + ".remotes;\n" +
			"                    required when the policy lists several.\n" +
			"  --set-upstream    Pass --set-upstream so the lane branch tracks\n" +
			"                    the pushed remote branch.\n" +
			"  --json            Print the result as one JSON object.\n\n" +

			"Examples:\n" +
			"  rush worktree push numeric-fk-12\n" +
			"  rush worktree push numeric-fk-12 --remote origin --set-upstream\n" +
			"  rush worktree push numeric-fk-12 --json",
	}
	pushCmd.Flags().String("remote", "",
		"Allowed remote name from options.worktree.publish.remotes; "+
			"required when the policy lists several")
	pushCmd.Flags().Bool("set-upstream", false,
		"Pass --set-upstream so the lane branch tracks the pushed remote branch")
	pushCmd.Flags().Bool("json", false, "Print the result as one JSON object")
	return pushCmd
}

// runPush implements `rush worktree push <slug>`.
func runPush(cmd *cobra.Command, args []string, probe LiveProbe) error {
	ctx := cmd.Context()
	if len(args) != 1 {
		return fmt.Errorf(
			"usage: rush worktree push <slug> [--remote <name>] [--set-upstream] [--json]")
	}
	slug := args[0]
	if err := validateSlug(slug); err != nil {
		return err
	}
	explicitRemote, _ := cmd.Flags().GetString("remote")
	setUpstream, _ := cmd.Flags().GetBool("set-upstream")
	asJSON, _ := cmd.Flags().GetBool("json")

	prevWd, err := os.Getwd()
	if err != nil {
		return fmt.Errorf("failed to get current working directory: %w", err)
	}
	startDir, err := cmdkit.ResolveCwd(cmd)
	if err != nil {
		return err
	}
	defer func() { _ = os.Chdir(prevWd) }()

	policy, err := loadPublishPolicy("push")
	if err != nil {
		return err
	}
	mainRoot, err := gitcmd.MainCheckoutRoot(ctx, startDir)
	if err != nil {
		return err
	}
	entries, err := gitcmd.ListWorktrees(ctx, mainRoot)
	if err != nil {
		return err
	}
	lane, err := laneWorktree(entries, mainRoot, slug)
	if err != nil {
		return err
	}
	if lane.Detached || lane.Branch == "" {
		return fmt.Errorf(
			"rush worktree push: worktree %s is detached (HEAD %s); push needs a branch",
			slug, lane.Head)
	}
	branch := lane.Branch
	if err := validateBranchName(branch); err != nil {
		return err
	}
	if err := requireBranchAllowed(policy, branch, "push", slug); err != nil {
		return err
	}
	dirty, err := gitcmd.IsDirty(ctx, lane.Path)
	if err != nil {
		return err
	}
	if dirty {
		return fmt.Errorf(
			"rush worktree push: worktree %s has uncommitted or untracked "+
				"changes; commit or clean them before pushing", slug)
	}
	if err := refuseLive(ctx, probe, "push", slug, lane.Path, mainRoot); err != nil {
		return err
	}
	remoteName, _, err := resolveRemote(ctx, mainRoot, policy, explicitRemote, "push")
	if err != nil {
		return err
	}
	head, err := revParseCommit(ctx, lane.Path, "HEAD")
	if err != nil {
		return err
	}
	argv := buildPushArgv(remoteName, branch, setUpstream)
	if err := validatePushArgv(argv, remoteName, branch, setUpstream); err != nil {
		return err
	}
	audit, err := openAuditSink(mainRoot, policy)
	if err != nil {
		return err
	}
	defer audit.close()

	stdout, stderr, code, startErr := runProcess(ctx, mainRoot, "git", argv...)
	if startErr != nil {
		return fmt.Errorf("rush worktree push: git push failed: %v", startErr)
	}
	if code != 0 {
		return fmt.Errorf("rush worktree push: git push failed: %s%s",
			stderr, stdout)
	}

	entry := newAuditEntry()
	entry.Command = "push"
	entry.Slug = slug
	entry.Branch = branch
	entry.Remote = remoteName
	entry.SHA = head
	entry.Result = "pushed"
	if err := audit.write(entry); err != nil {
		return err
	}

	out := cmd.OutOrStdout()
	if asJSON {
		return writeJSON(out, map[string]any{
			"slug":         slug,
			"branch":       branch,
			"remote":       remoteName,
			"sha":          head,
			"set_upstream": setUpstream,
			"result":       "pushed",
		})
	}
	fmt.Fprintf(out, "pushed %s to %s (%s)\n", branch, remoteName, head)
	return nil
}
