// `rush worktree land <slug>`: merge a lane PR, verify from the API
// that it is MERGED, then remove the worktree and the local and remote
// lane branches, with an audit line written before success.
package wtland

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"

	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/sys/gitcmd"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	"github.com/spf13/cobra"
)

// landShaRE is the full 40-hex commit sha --match-head must match.
var landShaRE = regexp.MustCompile(`^[0-9a-fA-F]{40}$`)

// landDefaultBranch resolves the repository default branch from
// refs/remotes/<remote>/HEAD; ok=false on any failure.
func landDefaultBranch(ctx context.Context, mainRoot, remoteName string) (string, bool) {
	out, err := gitcmd.In(ctx, mainRoot,
		"symbolic-ref", "--short", "refs/remotes/"+remoteName+"/HEAD")
	if err != nil {
		return "", false
	}
	base, found := strings.CutPrefix(strings.TrimSpace(out), remoteName+"/")
	if !found || base == "" {
		return "", false
	}
	return base, true
}

// targetAllowed decides whether baseRefName is an allowed PR target:
// with land_into set, only listed branches are allowed; without it,
// main, master and the repository default branch are refused and every
// other branch is allowed, provided the default branch is known.
func targetAllowed(
	ctx context.Context, mainRoot, remoteName string,
	policy *config.WorktreePublishOptions, baseRefName string,
) (bool, error) {
	if len(policy.LandInto) > 0 {
		for _, target := range policy.LandInto {
			if target == baseRefName {
				return true, nil
			}
		}
		return false, nil
	}
	if baseRefName == "main" || baseRefName == "master" {
		return false, nil
	}
	// An unknown default branch might be this one: refuse.
	defaultBranch, ok := landDefaultBranch(ctx, mainRoot, remoteName)
	return ok && baseRefName != defaultBranch, nil
}

// landViewRecord is the parsed `gh pr view --json
// state,headRefName,baseRefName,headRefOid,url`.
type landViewRecord struct {
	State       string `json:"state"`
	HeadRefName string `json:"headRefName"`
	BaseRefName string `json:"baseRefName"`
	HeadRefOid  string `json:"headRefOid"`
	URL         string `json:"url"`
}

// landCheckRecord is one entry of `gh pr checks <n> --json
// name,state,bucket`.
type landCheckRecord struct {
	Name   string `json:"name"`
	State  string `json:"state"`
	Bucket string `json:"bucket"`
}

// landVerifyRecord is the parsed post-merge
// `gh pr view --json state,mergeCommit,url`.
type landVerifyRecord struct {
	State       string `json:"state"`
	MergeCommit *struct {
		OID string `json:"oid"`
	} `json:"mergeCommit"`
	URL string `json:"url"`
}

// NewLandCmd builds the `rush worktree land` command fresh on every
// call so tests can construct independent instances.
func NewLandCmd(probe LiveProbe) *cobra.Command {
	landCmd := &cobra.Command{
		Use:   "land <slug>",
		Short: "Merge a lane PR, verify it is MERGED, then remove the worktree and branches",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runLand(cmd, args, probe)
		},
		Long: "Land the rush-managed worktree <mainRoot>/worktrees/<slug>: " +
			"merge its PR with `gh pr merge <n> --merge|--squash " +
			"--match-head-commit <sha>`, then VERIFY from the API (`gh pr " +
			"view --json state,mergeCommit`) that the state is MERGED — " +
			"the merge exit code is never trusted — then remove the lane " +
			"worktree (same safety as `rush worktree remove`: refuses a " +
			"dirty lane or a live session, never forces), delete the local " +
			"branch (`git branch -D`, safe because the PR is verified " +
			"MERGED: the merge commit exists only on the remote) and the " +
			"remote branch (`git push <remote> --delete refs/heads/" +
			"<branch>` only when it still exists), and print the new tip of " +
			"the target (the PR merge commit reported by the API).\n\n" +

			"Target policy: the PR target branch must be allowed by " +
			"options.worktree.publish.land_into. By default (land_into " +
			"empty) only NON-default branches are allowed: main, master " +
			"and the branch named by refs/remotes/<remote>/HEAD are " +
			"refused, and every branch is refused while that ref is unknown; listing a branch in land_into allows it.\n\n" +

			"Refusals (each changes nothing): a dirty lane, a live " +
			"session, a detached HEAD, an unknown slug, a missing policy, " +
			"a branch the policy does not allow, PR state not OPEN (a MERGED " +
			"PR only finishes the cleanup of an interrupted land), lane " +
			"commits missing from the PR head, the PR " +
			"head branch differing from the lane branch, the PR head " +
			"commit differing from the expected sha (--match-head or the " +
			"lane HEAD), checks not green under --require-checks (allowed " +
			"failures named with --allow-fail; pending, unknown and failed " +
			"are not allowed; zero checks are refused), and passing both " +
			"--merge and --squash.\n\n" +

			"Checks: --require-checks reads checks with ONE `gh pr checks " +
			"<n> --json name,state,bucket` call and never polls; gh's " +
			"non-zero exit for failing checks is accepted as long as the " +
			"output parses as a JSON array.\n\n" +

			"Audit: one JSONL line {ts, command, slug, branch, remote, " +
			"sha, pr, result} is appended to <main>/.rush/audit/" +
			"publish.jsonl (or options.worktree.publish.audit_file) BEFORE " +
			"success is reported; audit result values are landed or " +
			"merged_cleanup_failed.\n\n" +

			"Exit codes: 0 landed; 1 refusal or error.\n\n" +

			"Flags:\n" +
			"  --pr <n>              Pull request number to merge (required).\n" +
			"  --merge               Merge with a merge commit (default).\n" +
			"  --squash              Merge with a squash commit.\n" +
			"  --require-checks      Refuse unless every check on the PR head is\n" +
			"                        green; read with one gh call, no polling.\n" +
			"  --allow-fail <check>  Check name allowed to fail under\n" +
			"                        --require-checks (repeatable).\n" +
			"  --match-head <sha>    Commit sha the PR head must match and that is\n" +
			"                        passed to gh pr merge --match-head-commit;\n" +
			"                        default: the lane worktree's actual HEAD.\n" +
			"  --json                Print the result as one JSON object.\n\n" +

			"Examples:\n" +
			"  rush worktree land numeric-fk-12 --pr 42\n" +
			"  rush worktree land numeric-fk-12 --pr 42 --squash --require-checks\n" +
			"  rush worktree land numeric-fk-12 --pr 42 --require-checks " +
			"--allow-fail lint --json",
	}
	landCmd.Flags().Int("pr", 0, "Pull request number to merge (required)")
	landCmd.Flags().Bool("merge", false, "Merge with a merge commit (default)")
	landCmd.Flags().Bool("squash", false, "Merge with a squash commit")
	landCmd.Flags().Bool("require-checks", false,
		"Refuse unless every check on the PR head is green; "+
			"read with one gh call, no polling")
	landCmd.Flags().StringArray("allow-fail", nil,
		"Check name allowed to fail under --require-checks (repeatable)")
	landCmd.Flags().String("match-head", "",
		"Commit sha the PR head must match and that is passed to "+
			"gh pr merge --match-head-commit; default: the lane worktree's actual HEAD")
	landCmd.Flags().Bool("json", false, "Print the result as one JSON object")
	return landCmd
}

// runLand implements `rush worktree land <slug>`.
func runLand(cmd *cobra.Command, args []string, probe LiveProbe) error {
	ctx := cmd.Context()
	if len(args) != 1 {
		return fmt.Errorf(
			"usage: rush worktree land <slug> --pr <n> [--merge | --squash] " +
				"[--require-checks] [--allow-fail <check>]... " +
				"[--match-head <sha>] [--json]")
	}
	slug := args[0]
	if err := validateSlug(slug); err != nil {
		return err
	}
	prNum, _ := cmd.Flags().GetInt("pr")
	mergeFlag, _ := cmd.Flags().GetBool("merge")
	squashFlag, _ := cmd.Flags().GetBool("squash")
	requireChecks, _ := cmd.Flags().GetBool("require-checks")
	allowFailFlags, _ := cmd.Flags().GetStringArray("allow-fail")
	matchHeadFlag, _ := cmd.Flags().GetString("match-head")
	asJSON, _ := cmd.Flags().GetBool("json")

	if prNum <= 0 {
		return fmt.Errorf("rush worktree land: --pr <n> is required")
	}
	if mergeFlag && squashFlag {
		return fmt.Errorf(
			"rush worktree land: pass --merge or --squash, not both")
	}
	method := "merge"
	if squashFlag {
		method = "squash"
	}
	var matchHead string
	if matchHeadFlag != "" {
		if !landShaRE.MatchString(matchHeadFlag) {
			return fmt.Errorf(
				"rush worktree land: --match-head must be a full 40-hex commit sha (got %q)",
				matchHeadFlag)
		}
		matchHead = strings.ToLower(matchHeadFlag)
	}
	var allowFail []string
	for _, name := range allowFailFlags {
		trimmed := strings.TrimSpace(name)
		if trimmed == "" {
			return fmt.Errorf(
				"rush worktree land: --allow-fail entries must not be empty")
		}
		allowFail = append(allowFail, trimmed)
	}

	prevWd, err := os.Getwd()
	if err != nil {
		return fmt.Errorf("failed to get current working directory: %w", err)
	}
	startDir, err := cmdkit.ResolveCwd(cmd)
	if err != nil {
		return err
	}
	defer func() { _ = os.Chdir(prevWd) }()

	policy, err := loadPublishPolicy("land")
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
			"rush worktree land: worktree %s is detached (HEAD %s); land needs a branch",
			slug, lane.Head)
	}
	branch := lane.Branch
	if err := validateBranchName(branch); err != nil {
		return err
	}
	if err := requireBranchAllowed(policy, branch, "land", slug); err != nil {
		return err
	}
	dirty, err := gitcmd.IsDirty(ctx, lane.Path)
	if err != nil {
		return err
	}
	if dirty {
		return fmt.Errorf(
			"rush worktree land: worktree %s has uncommitted or untracked "+
				"changes; commit or clean them before landing", slug)
	}
	if err := refuseLive(ctx, probe, "land", slug, lane.Path, mainRoot); err != nil {
		return err
	}

	laneHead, err := revParseCommit(ctx, lane.Path, "HEAD")
	if err != nil {
		return err
	}
	expected := laneHead
	if matchHead != "" {
		expected = matchHead
	}

	remoteName, remoteURL, err := resolveRemote(ctx, mainRoot, policy, "", "land")
	if err != nil {
		return err
	}
	repo := repoFlagFromRemoteURL(remoteURL)

	// First gh call: PR metadata for every pre-mutation refusal.
	viewArgv := append([]string{"pr", "view", strconv.Itoa(prNum)},
		ghRepoArgs(repo)...)
	viewArgv = append(viewArgv, "--json",
		"state,headRefName,baseRefName,headRefOid,url")
	viewStdout, viewStderr, viewCode, viewStartErr := runProcess(
		ctx, mainRoot, "gh", viewArgv...)
	if viewStartErr != nil || viewCode != 0 {
		return fmt.Errorf("rush worktree land: gh pr view %d failed: %s%s",
			prNum, viewStderr, viewStdout)
	}
	var view landViewRecord
	if jsonErr := json.Unmarshal([]byte(viewStdout), &view); jsonErr != nil {
		return fmt.Errorf("rush worktree land: gh pr view %d failed: %v",
			prNum, jsonErr)
	}

	// MERGED finishes the cleanup of an earlier land that stopped half-way.
	alreadyMerged := view.State == "MERGED"
	if view.State != "OPEN" && !alreadyMerged {
		return fmt.Errorf(
			"rush worktree land: PR #%d state is %s, not OPEN; "+
				"land merges only an open PR", prNum, view.State)
	}
	if view.HeadRefName != branch {
		return fmt.Errorf(
			"rush worktree land: PR #%d head branch %q is not the lane branch %q",
			prNum, view.HeadRefName, branch)
	}
	if view.HeadRefOid != expected {
		return fmt.Errorf(
			"rush worktree land: PR #%d head commit %s does not match expected %s; "+
				"push the lane branch or pass --match-head with the PR head commit",
			prNum, view.HeadRefOid, expected)
	}
	// The cleanup deletes the lane branch, so every lane commit must be in
	// the PR head: --match-head must not hide unpushed work.
	if laneHead != expected && !isAncestor(ctx, lane.Path, laneHead, expected) {
		return fmt.Errorf(
			"rush worktree land: worktree %s has commits that are not in PR #%d "+
				"(lane HEAD %s, PR head %s); push them first, landing would delete them",
			slug, prNum, laneHead, expected)
	}
	targetOK, err := targetAllowed(ctx, mainRoot, remoteName, policy, view.BaseRefName)
	if err != nil {
		return err
	}
	if !targetOK {
		allowed := strings.Join(policy.LandInto, ", ")
		if allowed == "" {
			allowed = "(repository non-default branches only)"
		}
		return fmt.Errorf(
			"rush worktree land: PR #%d targets branch %q, which "+
				"options.worktree.publish.land_into does not allow (allowed: %s); "+
				"by default main, master and the repository default branch are "+
				"refused — list the target branch in "+
				"options.worktree.publish.land_into to allow it",
			prNum, view.BaseRefName, allowed)
	}

	if requireChecks && !alreadyMerged {
		if err := landVerifyChecks(ctx, mainRoot, repo, prNum, allowFail); err != nil {
			return err
		}
	}

	audit, err := openAuditSink(mainRoot, policy)
	if err != nil {
		return err
	}
	defer audit.close()

	mergeArgv := append([]string{"pr", "merge", strconv.Itoa(prNum)},
		ghRepoArgs(repo)...)
	if method == "squash" {
		mergeArgv = append(mergeArgv, "--squash")
	} else {
		mergeArgv = append(mergeArgv, "--merge")
	}
	mergeArgv = append(mergeArgv, "--match-head-commit", expected)
	mergeStderr, mergeCode := "", 0
	if !alreadyMerged {
		var mergeStartErr error
		_, mergeStderr, mergeCode, mergeStartErr = runProcess(
			ctx, mainRoot, "gh", mergeArgv...)
		if mergeStartErr != nil {
			mergeCode = -1
			mergeStderr = mergeStartErr.Error()
		}
	}

	// Verify from the API; never trust the merge exit code.
	verifyArgv := append([]string{"pr", "view", strconv.Itoa(prNum)},
		ghRepoArgs(repo)...)
	verifyArgv = append(verifyArgv, "--json", "state,mergeCommit,url")
	verifyStdout, verifyStderr, verifyCode, verifyStartErr := runProcess(
		ctx, mainRoot, "gh", verifyArgv...)
	if verifyStartErr != nil || verifyCode != 0 {
		return fmt.Errorf(
			"rush worktree land: could not verify PR #%d state after merge: %s%s",
			prNum, verifyStderr, verifyStdout)
	}
	var verified landVerifyRecord
	if jsonErr := json.Unmarshal([]byte(verifyStdout), &verified); jsonErr != nil {
		return fmt.Errorf(
			"rush worktree land: could not verify PR #%d state after merge: %v",
			prNum, jsonErr)
	}
	if verified.State != "MERGED" {
		return fmt.Errorf(
			"rush worktree land: PR #%d state is %s, not MERGED after "+
				"gh pr merge (merge exit code %d): %s",
			prNum, verified.State, mergeCode, mergeStderr)
	}
	mergeCommit := ""
	if verified.MergeCommit != nil {
		mergeCommit = verified.MergeCommit.OID
	}
	if mergeCommit == "" {
		return fmt.Errorf(
			"rush worktree land: PR #%d is MERGED but the API reported no "+
				"merge commit; leaving the worktree and branches in place",
			prNum)
	}

	// Cleanup: every failure is audited as merged_cleanup_failed before
	// the error is returned.
	cleanupFail := func(step string, cleanupErr error) error {
		entry := newAuditEntry()
		entry.Command = "land"
		entry.Slug = slug
		entry.Branch = branch
		entry.Remote = remoteName
		entry.SHA = expected
		entry.PR = &prNum
		entry.Result = "merged_cleanup_failed"
		_ = audit.write(entry)
		return fmt.Errorf("rush worktree land: PR #%d is merged, but the cleanup is not finished: %s: %w; "+
			"while the worktree exists, the same command finishes it", prNum, step, cleanupErr)
	}

	// The merge took time: a run or a commit may have appeared in the lane.
	if err := refuseLive(ctx, probe, "land", slug, lane.Path, mainRoot); err != nil {
		return cleanupFail("the lane is in use", err)
	}
	if now, err := revParseCommit(ctx, lane.Path, "HEAD"); err != nil || now != laneHead {
		return cleanupFail("the lane HEAD moved during the merge", errors.Join(err, fmt.Errorf("was %s, now %s", laneHead, now)))
	}

	// A repeated land finds the lane by its worktree, so that goes after the remote.
	deletedRemote, err := deleteRemoteBranch(ctx, mainRoot, remoteName, branch, expected)
	if err != nil {
		return cleanupFail(
			fmt.Sprintf("could not delete remote branch %s/%s", remoteName, branch),
			err)
	}
	if err := removeGitWorktree(ctx, mainRoot, lane.Path); err != nil {
		return cleanupFail(fmt.Sprintf("could not remove worktree %s", lane.Path), err)
	}
	if err := deleteLocalBranch(ctx, mainRoot, branch); err != nil {
		// The lane is gone, so a repeated land would not find it.
		return cleanupFail(fmt.Sprintf("could not delete local branch %s (delete it with git branch -D)", branch), err)
	}

	entry := newAuditEntry()
	entry.Command = "land"
	entry.Slug = slug
	entry.Branch = branch
	entry.Remote = remoteName
	entry.SHA = expected
	entry.PR = &prNum
	entry.Result = "landed"
	if err := audit.write(entry); err != nil {
		return err
	}

	prURL := verified.URL
	if prURL == "" {
		prURL = view.URL
	}
	out := cmd.OutOrStdout()
	if asJSON {
		return writeJSON(out, map[string]any{
			"slug":                  slug,
			"branch":                branch,
			"remote":                remoteName,
			"pr":                    prNum,
			"url":                   prURL,
			"base":                  view.BaseRefName,
			"method":                method,
			"head_sha":              expected,
			"merge_commit":          mergeCommit,
			"target_tip":            mergeCommit,
			"worktree_removed":      true,
			"local_branch_deleted":  true,
			"remote_branch_deleted": deletedRemote,
			"result":                "landed",
		})
	}
	fmt.Fprintf(out, "merged PR #%d %s (%s)\n", prNum, prURL, method)
	fmt.Fprintf(out, "removed worktree %s\n", lane.Path)
	fmt.Fprintf(out, "deleted local branch %s\n", branch)
	if deletedRemote {
		fmt.Fprintf(out, "deleted remote branch %s/%s\n", remoteName, branch)
	} else {
		fmt.Fprintf(out, "remote branch %s/%s already absent\n", remoteName, branch)
	}
	fmt.Fprintf(out, "target %s tip %s\n", view.BaseRefName, mergeCommit)
	return nil
}

// landVerifyChecks reads the PR checks with ONE gh call (no polling)
// and refuses unless every check is green (pass or skipping), with
// --allow-fail names excepted from the fail bucket. gh exits non-zero
// when checks fail or are pending, so any exit code is accepted while
// the output parses as a JSON array.
func landVerifyChecks(
	ctx context.Context, mainRoot, repo string, prNum int, allowFail []string,
) error {
	argv := append([]string{"pr", "checks", strconv.Itoa(prNum)},
		ghRepoArgs(repo)...)
	argv = append(argv, "--json", "name,state,bucket")
	stdout, stderr, _, startErr := runProcess(ctx, mainRoot, "gh", argv...)
	if startErr != nil {
		return fmt.Errorf("rush worktree land: gh pr checks %d failed: %v",
			prNum, startErr)
	}
	var checks []landCheckRecord
	if jsonErr := json.Unmarshal([]byte(stdout), &checks); jsonErr != nil {
		return fmt.Errorf("rush worktree land: gh pr checks %d failed: %s%s",
			prNum, jsonErr, stderr)
	}
	if len(checks) == 0 {
		return fmt.Errorf(
			"rush worktree land: PR #%d reports no checks; "+
				"--require-checks needs at least one green check", prNum)
	}
	var bad []string
	for _, check := range checks {
		ok := check.Bucket == "pass" || check.Bucket == "skipping"
		if !ok && check.Bucket == "fail" {
			for _, name := range allowFail {
				if name == check.Name {
					ok = true
					break
				}
			}
		}
		if !ok {
			rendered := check.Bucket
			if rendered == "" {
				rendered = check.State
			}
			bad = append(bad, fmt.Sprintf("%s (%s)", check.Name, rendered))
		}
	}
	if len(bad) > 0 {
		return fmt.Errorf("rush worktree land: PR #%d checks are not green: %s",
			prNum, strings.Join(bad, ", "))
	}
	return nil
}
