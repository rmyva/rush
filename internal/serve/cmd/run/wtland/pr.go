// `rush worktree pr <slug>`: open a pull request with gh for a pushed
// lane worktree branch, refusing until the branch is actually pushed
// to the policy remote, with an audit line written before success.
package wtland

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"github.com/PHPCraftdream/rush/internal/kit/sys/gitcmd"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	"github.com/spf13/cobra"
)

// prPullURLRE matches the pull request URL gh pr create prints.
var prPullURLRE = regexp.MustCompile(`https?://[^\s]+/pull/([0-9]+)`)

// defaultPRBase resolves the repository default branch from
// refs/remotes/<remote>/HEAD, falling back to main.
func defaultPRBase(ctx context.Context, mainRoot, remoteName string) string {
	out, err := gitcmd.In(ctx, mainRoot,
		"symbolic-ref", "--short", "refs/remotes/"+remoteName+"/HEAD")
	if err != nil {
		return "main"
	}
	out = strings.TrimSpace(out)
	base, found := strings.CutPrefix(out, remoteName+"/")
	if !found || base == "" {
		return "main"
	}
	return base
}

// prListRecord is one entry of `gh pr list --json number,url`.
type prListRecord struct {
	Number int    `json:"number"`
	URL    string `json:"url"`
}

// prList is the parsed array form of `gh pr list --json number,url`.
type prList []prListRecord

// ghRepoArgs prefixes gh argv with --repo when the remote URL is
// GitHub-style.
func ghRepoArgs(repo string) []string {
	if repo == "" {
		return nil
	}
	return []string{"--repo", repo}
}

// NewPRCmd builds the `rush worktree pr` command fresh on every call
// so tests can construct independent instances.
func NewPRCmd() *cobra.Command {
	prCmd := &cobra.Command{
		Use:   "pr <slug>",
		Short: "Open a pull request for a pushed lane worktree branch with gh",
		Args:  cobra.MaximumNArgs(1),
		RunE:  runPR,
		Long: "Open a pull request with `gh pr create` for the branch of the " +
			"rush-managed worktree <mainRoot>/worktrees/<slug>.\n\n" +

			"Repository resolution: the command uses the policy remote " +
			"(options.worktree.publish.remotes). When the remote URL is " +
			"GitHub-style, --repo OWNER/REPO is derived from the URL and " +
			"passed to gh; for a non-GitHub remote URL gh resolves the " +
			"repository from the remote in the main checkout.\n\n" +

			"Refusals (each changes nothing): the lane branch not pushed " +
			"(refs/remotes/<remote>/<branch> missing or differing from the " +
			"lane HEAD), the policy absent or not allowing the branch, an " +
			"unknown slug, a detached worktree, a missing --title, not " +
			"exactly one of --body/--body-file, an unreadable --body-file, " +
			"and an audit file that cannot be opened.\n\n" +

			"Existing PR: when an open PR for the branch already exists, " +
			"nothing is created: the existing PR number and URL are " +
			"printed, exit code 0, result pr_exists (audited too).\n\n" +

			"Base: --base overrides; otherwise the repository default " +
			"branch from refs/remotes/<remote>/HEAD, else main.\n\n" +

			"Audit: one JSONL line {ts, command, slug, branch, remote, " +
			"sha, pr, result} is appended to <main>/.rush/audit/" +
			"publish.jsonl (or options.worktree.publish.audit_file) BEFORE " +
			"success is reported.\n\n" +

			"Exit codes: 0 created or existing PR reported; 1 refusal or " +
			"error.\n\n" +

			"Flags:\n" +
			"  --title <text>      PR title (required).\n" +
			"  --body <text>       PR body (mutually exclusive with --body-file).\n" +
			"  --body-file <file>  Read the PR body from a file.\n" +
			"  --base <branch>     Target branch (default: repository default).\n" +
			"  --draft             Open the PR as a draft.\n" +
			"  --json              Print the result as one JSON object.\n\n" +

			"Examples:\n" +
			"  rush worktree pr numeric-fk-12 --title \"Add FK\" --body \"Adds the FK\"\n" +
			"  rush worktree pr numeric-fk-12 --title \"Add FK\" --body-file notes.md --draft\n" +
			"  rush worktree pr numeric-fk-12 --title \"Add FK\" --body \"x\" --base develop --json",
	}
	prCmd.Flags().String("title", "", "Pull request title (required)")
	prCmd.Flags().String("body", "", "Pull request body text")
	prCmd.Flags().String("body-file", "", "File to read the pull request body from")
	prCmd.Flags().String("base", "", "Target branch of the pull request")
	prCmd.Flags().Bool("draft", false, "Open the pull request as a draft")
	prCmd.Flags().Bool("json", false, "Print the result as one JSON object")
	return prCmd
}

// runPR implements `rush worktree pr <slug>`.
func runPR(cmd *cobra.Command, args []string) error {
	ctx := cmd.Context()
	if len(args) != 1 {
		return fmt.Errorf(
			"usage: rush worktree pr <slug> --title <title> " +
				"(--body <text> | --body-file <file>) [--base <branch>] " +
				"[--draft] [--json]")
	}
	slug := args[0]
	if err := validateSlug(slug); err != nil {
		return err
	}
	title, _ := cmd.Flags().GetString("title")
	bodyFlag, _ := cmd.Flags().GetString("body")
	bodyFile, _ := cmd.Flags().GetString("body-file")
	baseFlag, _ := cmd.Flags().GetString("base")
	draft, _ := cmd.Flags().GetBool("draft")
	asJSON, _ := cmd.Flags().GetBool("json")
	bodyChanged := cmd.Flags().Changed("body")
	bodyFileChanged := cmd.Flags().Changed("body-file")

	prevWd, err := os.Getwd()
	if err != nil {
		return fmt.Errorf("failed to get current working directory: %w", err)
	}
	startDir, err := cmdkit.ResolveCwd(cmd)
	if err != nil {
		return err
	}
	defer func() { _ = os.Chdir(prevWd) }()

	policy, err := loadPublishPolicy("pr")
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
			"rush worktree pr: worktree %s is detached (HEAD %s); pr needs a branch",
			slug, lane.Head)
	}
	branch := lane.Branch
	if err := validateBranchName(branch); err != nil {
		return err
	}
	if err := requireBranchAllowed(policy, branch, "pr", slug); err != nil {
		return err
	}

	title = strings.TrimSpace(title)
	if title == "" {
		return fmt.Errorf("rush worktree pr: --title <text> is required")
	}
	if bodyChanged == bodyFileChanged {
		return fmt.Errorf("rush worktree pr: pass exactly one of --body <text> " +
			"or --body-file <file>")
	}
	var body string
	if bodyFileChanged {
		raw, readErr := os.ReadFile(bodyFile)
		if readErr != nil {
			return fmt.Errorf("rush worktree pr: cannot read --body-file %s: %w",
				bodyFile, readErr)
		}
		body = string(raw)
	} else {
		body = bodyFlag
	}

	remoteName, remoteURL, err := resolveRemote(ctx, mainRoot, policy, "", "pr")
	if err != nil {
		return err
	}
	repo := repoFlagFromRemoteURL(remoteURL)

	base := baseFlag
	if base != "" {
		if err := validateBranchName(base); err != nil {
			return err
		}
	} else {
		base = defaultPRBase(ctx, mainRoot, remoteName)
	}

	head, err := revParseCommit(ctx, lane.Path, "HEAD")
	if err != nil {
		return err
	}
	trackingRef := "refs/remotes/" + remoteName + "/" + branch
	remoteSha, err := revParseCommit(ctx, mainRoot, trackingRef)
	if err != nil {
		return fmt.Errorf(
			"rush worktree pr: branch %s is not pushed to remote %s (no %s); "+
				"run rush worktree push %s first",
			branch, remoteName, trackingRef, slug)
	}
	if remoteSha != head {
		return fmt.Errorf(
			"rush worktree pr: branch %s is not pushed: lane HEAD %s differs "+
				"from %s at %s; run rush worktree push %s first",
			branch, head, remoteName, remoteSha, slug)
	}

	// One gh pr list call: an already-open PR is reported, not recreated.
	listArgv := append([]string{"pr", "list"}, ghRepoArgs(repo)...)
	listArgv = append(listArgv, "--head", branch, "--state", "open",
		"--json", "number,url")
	listStdout, listStderr, listCode, listStartErr := runProcess(
		ctx, mainRoot, "gh", listArgv...)
	if listStartErr != nil || listCode != 0 {
		return fmt.Errorf("rush worktree pr: gh pr list failed: %s%s",
			listStderr, listStdout)
	}
	var existing prList
	if jsonErr := json.Unmarshal([]byte(listStdout), &existing); jsonErr != nil {
		return fmt.Errorf("rush worktree pr: gh pr list failed: %v", jsonErr)
	}
	if len(existing) > 0 {
		existingNum := existing[0].Number
		existingURL := existing[0].URL
		audit, err := openAuditSink(mainRoot, policy)
		if err != nil {
			return err
		}
		defer audit.close()
		entry := newAuditEntry()
		entry.Command = "pr"
		entry.Slug = slug
		entry.Branch = branch
		entry.Remote = remoteName
		entry.SHA = head
		entry.PR = &existingNum
		entry.Result = "pr_exists"
		if err := audit.write(entry); err != nil {
			return err
		}
		out := cmd.OutOrStdout()
		if asJSON {
			return writeJSON(out, map[string]any{
				"slug":   slug,
				"branch": branch,
				"remote": remoteName,
				"sha":    head,
				"pr":     existingNum,
				"url":    existingURL,
				"result": "pr_exists",
			})
		}
		fmt.Fprintf(out, "PR #%d already open: %s\n", existingNum, existingURL)
		return nil
	}

	audit, err := openAuditSink(mainRoot, policy)
	if err != nil {
		return err
	}
	defer audit.close()

	createArgv := append([]string{"pr", "create"}, ghRepoArgs(repo)...)
	createArgv = append(createArgv, "--head", branch, "--base", base,
		"--title", title)
	if bodyFileChanged {
		absBody, absErr := filepath.Abs(bodyFile)
		if absErr != nil {
			return fmt.Errorf("rush worktree pr: cannot resolve --body-file %s: %w",
				bodyFile, absErr)
		}
		createArgv = append(createArgv, "--body-file", absBody)
	} else {
		createArgv = append(createArgv, "--body", body)
	}
	if draft {
		createArgv = append(createArgv, "--draft")
	}
	createStdout, createStderr, createCode, createStartErr := runProcess(
		ctx, mainRoot, "gh", createArgv...)
	if createStartErr != nil || createCode != 0 {
		return fmt.Errorf("rush worktree pr: gh pr create failed: %s%s",
			createStderr, createStdout)
	}

	matches := prPullURLRE.FindAllStringSubmatch(createStdout, -1)
	if len(matches) == 0 {
		return fmt.Errorf(
			"rush worktree pr: gh pr create succeeded but printed no pull "+
				"request URL: %q", createStdout)
	}
	last := matches[len(matches)-1]
	prURL := last[0]
	prNum, atoiErr := strconv.Atoi(last[1])
	if atoiErr != nil {
		return fmt.Errorf("rush worktree pr: cannot parse pull request number %q: %w",
			last[1], atoiErr)
	}

	entry := newAuditEntry()
	entry.Command = "pr"
	entry.Slug = slug
	entry.Branch = branch
	entry.Remote = remoteName
	entry.SHA = head
	entry.PR = &prNum
	entry.Result = "pr_created"
	if err := audit.write(entry); err != nil {
		return err
	}

	out := cmd.OutOrStdout()
	if asJSON {
		return writeJSON(out, map[string]any{
			"slug":   slug,
			"branch": branch,
			"remote": remoteName,
			"sha":    head,
			"pr":     prNum,
			"url":    prURL,
			"base":   base,
			"draft":  draft,
			"result": "pr_created",
		})
	}
	fmt.Fprintf(out, "created PR #%d %s\n", prNum, prURL)
	return nil
}
