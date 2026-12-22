// `rush worktree diff <slug>` and `rush worktree log <slug>`: strictly
// read-only views of a lane. Git runs with optional locks disabled, so they
// never write the index, never page, and are bounded by a timeout.
package wtree

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/spf13/cobra"
)

var worktreeDiffCmd = &cobra.Command{
	Use:   "diff <slug> [--stat] [--name-only] [--base <ref>] [-- <paths>...]",
	Short: "Show a lane's read-only git diff",
	Args:  cobra.ArbitraryArgs,
	RunE:  runWorktreeDiff,
	Long: "Show the diff of a rush-managed worktree. The command is " +
		"STRICTLY READ-ONLY: every git invocation runs with optional locks " +
		"disabled (--no-optional-locks, GIT_OPTIONAL_LOCKS=0), so it NEVER " +
		"writes or refreshes the worktree's index, never runs a pager, and " +
		"each git call is bounded by a timeout.\n\n" +

		"Without --base the diff is the working tree against HEAD, " +
		"including staged changes. With --base the diff is the lane " +
		"against the MERGE BASE with that ref (commits made on both sides " +
		"since the fork are not double-counted) PLUS the uncommitted " +
		"changes. Untracked files are listed name-only in --stat and " +
		"--name-only mode; a plain diff shows only the tracked patch. " +
		"Path filters follow the `--` separator and are passed to git " +
		"verbatim.\n\n" +

		"An unknown slug refuses exactly like `rush worktree exec` and " +
		"`rush worktree merge` do (same message, default exit code 1).",
	Example: `  rush worktree diff task-a
  rush worktree diff task-a --stat
  rush worktree diff task-a --name-only --base origin/main
  rush worktree diff task-a --base origin/main -- pkg/a.go`,
}

// runWorktreeDiff implements `rush worktree diff`.
func runWorktreeDiff(cmd *cobra.Command, args []string) error {
	stat, _ := cmd.Flags().GetBool("stat")
	nameOnly, _ := cmd.Flags().GetBool("name-only")
	baseFlag, _ := cmd.Flags().GetString("base")
	if len(args) == 0 {
		return fmt.Errorf("usage: rush worktree diff <slug> [--stat] " +
			"[--name-only] [--base <ref>] [-- <paths>...]")
	}
	slug := args[0]
	paths := args[1:]
	if err := ValidateWorktreeSlug(slug); err != nil {
		return err
	}
	ctx, _, mainRoot, cleanup, err := worktreeReadEnv(cmd)
	if err != nil {
		return err
	}
	defer cleanup()
	wtPath, err := worktreeExecResolveSlug(ctx, mainRoot, slug)
	if err != nil {
		return err
	}

	// REVERT-CHECK: using the base ref itself as the diff target instead
	// of the merge-base sha makes the lane diff against the tip of base,
	// so commits made on base after the fork (e.g. main-only.txt) leak
	// into the lane diff (TestWorktreeDiffWithBaseComparesMergeBasePlusUncommitted
	// fails on the NotContains assertion).
	target := "HEAD"
	if baseFlag != "" {
		if err := verifyReadCommit(ctx, wtPath, baseFlag); err != nil {
			return fmt.Errorf("base ref %q does not resolve to a commit in this repository", baseFlag)
		}
		mb, err := gitReadOnly(ctx, wtPath, "merge-base", baseFlag, "HEAD")
		if err != nil {
			return fmt.Errorf("no merge base between %s and HEAD: %w", baseFlag, err)
		}
		target = strings.TrimSpace(mb)
	}

	diffArgs := []string{
		"-c", "core.quotepath=false", "diff",
		"--no-ext-diff", "--no-textconv", "--no-color",
	}
	if stat {
		diffArgs = append(diffArgs, "--stat")
	}
	if nameOnly {
		diffArgs = append(diffArgs, "--name-only")
	}
	diffArgs = append(diffArgs, target)
	if len(paths) > 0 {
		diffArgs = append(diffArgs, "--")
		diffArgs = append(diffArgs, paths...)
	}
	outText, err := gitReadOnly(ctx, wtPath, diffArgs...)
	if err != nil {
		return err
	}
	out := cmd.OutOrStdout()
	fmt.Fprint(out, outText)

	if stat || nameOnly {
		for _, untracked := range untrackedPaths(ctx, wtPath, paths) {
			fmt.Fprintln(out, untracked)
		}
	}
	return nil
}

// untrackedPaths lists the untracked paths of the worktree (optionally
// restricted to paths), sorted, via a read-only porcelain status. The
// rename/copy second-record skip follows the porcelain -z record shape.
func untrackedPaths(ctx context.Context, wtPath string, paths []string) []string {
	statusArgs := []string{
		"-c", "core.quotepath=false", "status",
		"--porcelain=v1", "-z", "--untracked-files=all",
	}
	if len(paths) > 0 {
		statusArgs = append(statusArgs, "--")
		statusArgs = append(statusArgs, paths...)
	}
	out, err := gitReadOnly(ctx, wtPath, statusArgs...)
	if err != nil {
		return nil
	}
	var untracked []string
	skipNext := false
	for _, rec := range strings.Split(out, "\x00") {
		if skipNext {
			skipNext = false
			continue
		}
		if len(rec) < 3 {
			continue
		}
		xy := rec[:2]
		if xy[0] == 'R' || xy[0] == 'C' || xy[1] == 'R' || xy[1] == 'C' {
			skipNext = true
		}
		if xy == "??" {
			untracked = append(untracked, rec[3:])
		}
	}
	sort.Strings(untracked)
	return untracked
}

var worktreeLogCmd = &cobra.Command{
	Use:   "log <slug>",
	Short: "Show a lane's read-only commit log",
	Args:  cobra.ExactArgs(1),
	RunE:  runWorktreeLog,
	Long: "Show the commits of a rush-managed worktree. The command is " +
		"STRICTLY READ-ONLY: every git invocation runs with optional locks " +
		"disabled (--no-optional-locks, GIT_OPTIONAL_LOCKS=0), so it NEVER " +
		"writes or refreshes the worktree's index, never runs a pager, and " +
		"each git call is bounded by a timeout.\n\n" +

		"By default the commits of the lane branch that are not on the " +
		"base are shown, newest first, N default 20. The base follows the " +
		"same rule as `rush worktree status`: an explicit --base, else the " +
		"configured options.worktree.default_base, else origin/main when " +
		"it exists. With a resolvable base the log range is <base>..HEAD; " +
		"with no base it logs HEAD. `--range <a>..<b>` overrides the range " +
		"entirely. `--json` prints a JSON array (empty commits print []).\n\n" +

		"An unknown slug refuses exactly like `rush worktree exec` and " +
		"`rush worktree merge` do (same message, default exit code 1).",
	Example: `  rush worktree log task-a
  rush worktree log task-a -n 5
  rush worktree log task-a --base origin/main --json
  rush worktree log task-a --range abc123..HEAD`,
}

// worktreeLogCommit is one commit of the log as the command carries it.
type worktreeLogCommit struct {
	SHA        string `json:"sha"`
	ShortSHA   string `json:"short_sha"`
	Subject    string `json:"subject"`
	Author     string `json:"author"`
	AuthorDate string `json:"author_date"`
}

// runWorktreeLog implements `rush worktree log`.
func runWorktreeLog(cmd *cobra.Command, args []string) error {
	n, _ := cmd.Flags().GetInt("n")
	rangeFlag, _ := cmd.Flags().GetString("range")
	baseFlag, _ := cmd.Flags().GetString("base")
	jsonOut, _ := cmd.Flags().GetBool("json")
	if len(args) != 1 {
		return fmt.Errorf("usage: rush worktree log <slug> [-n N] " +
			"[--range <a>..<b>] [--base <ref>] [--json]")
	}
	if n <= 0 {
		return fmt.Errorf("-n must be a positive integer")
	}
	slug := args[0]
	if err := ValidateWorktreeSlug(slug); err != nil {
		return err
	}
	ctx, startDir, mainRoot, cleanup, err := worktreeReadEnv(cmd)
	if err != nil {
		return err
	}
	defer cleanup()
	dataDirFlag := worktreeReadDataDir(cmd)
	wtPath, err := worktreeExecResolveSlug(ctx, mainRoot, slug)
	if err != nil {
		return err
	}

	spec := rangeFlag
	if spec != "" {
		if strings.HasPrefix(spec, "-") {
			return fmt.Errorf("--range must not start with \"-\"")
		}
	} else {
		// REVERT-CHECK: ignoring the resolved base (always logging HEAD)
		// makes the default log show base-only commits too, so the
		// default-limit assertions below see commits that are not the
		// lane's work.
		base, err := resolveReadBase(ctx, startDir, dataDirFlag, wtPath, baseFlag)
		if err != nil {
			return err
		}
		if base != "" {
			if err := verifyReadCommit(ctx, wtPath, base); err != nil {
				return fmt.Errorf("base ref %q does not resolve to a commit in this repository", base)
			}
			spec = base + "..HEAD"
		} else {
			spec = "HEAD"
		}
	}

	out, err := gitReadOnly(ctx, wtPath, "-c", "core.quotepath=false",
		"log", "--no-color", "--format=%H%x00%h%x00%s%x00%an%x00%aI",
		"-n", strconv.Itoa(n), spec)
	if err != nil {
		return err
	}
	commits := parseWorktreeLog(out)

	outw := cmd.OutOrStdout()
	if jsonOut {
		data, err := json.Marshal(commits)
		if err != nil {
			return err
		}
		fmt.Fprintln(outw, string(data))
		return nil
	}
	for _, c := range commits {
		fmt.Fprintf(outw, "%s %s (%s, %s)\n", c.ShortSHA, c.Subject, c.Author, c.AuthorDate)
	}
	return nil
}

// parseWorktreeLog parses the NUL-separated format lines into commits;
// empty output yields an empty (non-nil for JSON) slice.
func parseWorktreeLog(out string) []worktreeLogCommit {
	commits := []worktreeLogCommit{}
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		fields := strings.Split(line, "\x00")
		if len(fields) < 5 {
			continue
		}
		commits = append(commits, worktreeLogCommit{
			SHA: fields[0], ShortSHA: fields[1], Subject: fields[2],
			Author: fields[3], AuthorDate: fields[4],
		})
	}
	return commits
}
