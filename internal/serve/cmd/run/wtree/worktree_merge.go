// `rush worktree merge <slug> --into <branch>`: merge a rush-managed
// lane worktree's branch into a target branch, running the real
// `git merge` inside the worktree that has the target checked out.
// Exit codes: 0 success (merged, already merged, or dry-run reports),
// 66 conflict (distinct from every other rush worktree exit code:
// remove/list use 1, exec uses 126/127 and the child's own code),
// 1 every refusal. Refusals change nothing.
package wtree

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	"github.com/spf13/cobra"
)

// WorktreeMergeConflictExitCode is the process exit code when the merge
// hit conflicts (or a dry-run would conflict). 66 is not used by any
// other rush worktree command.
const WorktreeMergeConflictExitCode = 66

// WorktreeMergeConflictError is returned when a real merge conflicted.
// The merge has already been aborted (unless --keep-conflicts, which
// reports success instead), so the target worktree is restored.
type WorktreeMergeConflictError struct {
	Slug      string
	Target    string
	Conflicts []WorktreeMergeConflict
}

func (e *WorktreeMergeConflictError) Error() string {
	paths := make([]string, 0, len(e.Conflicts))
	for _, c := range e.Conflicts {
		paths = append(paths, c.Path)
	}
	return fmt.Sprintf("merge of worktree %s into %s conflicted in %s; "+
		"the merge was aborted and %s is restored",
		e.Slug, e.Target, strings.Join(paths, ", "), e.Target)
}

// ExitCode makes the CLI runner exit 66 for a conflict.
func (e *WorktreeMergeConflictError) ExitCode() int {
	return WorktreeMergeConflictExitCode
}

// WorktreeMergeFile is one changed (or conflicted) file in the report.
type WorktreeMergeFile struct {
	Path   string `json:"path"`
	Status string `json:"status"`
}

// WorktreeMergeConflict is one conflicted file with its kind.
type WorktreeMergeConflict struct {
	Path string `json:"path"`
	Kind string `json:"kind"` // content | add-add | delete-modify | rename
}

// worktreeMergeReport is the full result of one merge attempt; its JSON
// rendering is exactly the --json contract.
type worktreeMergeReport struct {
	Slug        string                  `json:"slug"`
	LaneBranch  string                  `json:"lane_branch"`
	Target      string                  `json:"target"`
	Result      string                  `json:"result"` // merged|conflict|already_merged|would_merge|would_conflict
	MergeCommit string                  `json:"merge_commit"`
	Files       []WorktreeMergeFile     `json:"files"`
	Conflicts   []WorktreeMergeConflict `json:"conflicts"`
}

var worktreeMergeCmd = &cobra.Command{
	Use:   "merge <slug> --into <branch>",
	Short: "Merge a rush-managed worktree's branch into a target branch",
	Args:  cobra.MaximumNArgs(1),
	RunE:  runWorktreeMerge,
	Long: "Merge the branch of the rush-managed worktree <slug> into " +
		"<branch>, running the real `git merge` inside the worktree that " +
		"has <branch> checked out. The lane worktree, its branch and all " +
		"git config are left untouched; nothing is pushed.\n\n" +

		"Refusals (each changes nothing): unknown slug; the lane worktree " +
		"or the target worktree has uncommitted or untracked changes; " +
		"<branch> does not exist or is not checked out in exactly one " +
		"worktree; a live session lock is held for the lane worktree " +
		"(pass --force to merge anyway). When the lane branch is already " +
		"an ancestor of <branch>, the command reports already_merged and " +
		"exits 0 — that is not an error.\n\n" +

		"Conflicts: on a conflicted merge the merge is aborted so the " +
		"target worktree is restored byte-identical, the conflicting " +
		"files are reported with their kind (content, add-add, " +
		"delete-modify, rename) and the process exits 66 — a code no " +
		"other rush worktree subcommand uses. --keep-conflicts leaves " +
		"the conflicted merge in place instead and prints the exact " +
		"`git merge --abort` undo hint; like --dry-run it exits 0 even " +
		"when it reports a conflict (66 is only for a real aborted " +
		"conflict).\n\n" +

		"--dry-run computes the same files and conflicts with " +
		"`git merge-tree --write-tree` (git >= 2.38) and touches " +
		"nothing, printing would_merge/would_conflict wording.\n\n" +

		"Exit codes: 0 success or already merged; 66 conflict; 1 refusal.",
}

// wtMergeGitCombined runs one git command in dir and returns trimmed
// combined output; on failure the error carries the exit code class via
// gitExitCode. Mirrors GitIn but keeps stdout+stderr merged so conflict
// messages can be parsed.
func wtMergeGitCombined(ctx context.Context, dir string, args ...string) (string, error) {
	cmd := platform.Command(ctx, "git", args...)
	cmd.Dir = dir
	stripHookGitEnv(cmd)
	out, err := cmd.CombinedOutput()
	trimmed := strings.TrimSpace(string(out))
	if err != nil {
		if msg := trimmed; msg != "" {
			return trimmed, fmt.Errorf("git %s in %s failed: %s: %w",
				strings.Join(args, " "), dir, msg, err)
		}
		return trimmed, fmt.Errorf("git %s in %s failed: %w",
			strings.Join(args, " "), dir, err)
	}
	return trimmed, nil
}

// runWorktreeMerge implements `rush worktree merge`.
func runWorktreeMerge(cmd *cobra.Command, args []string) error {
	ctx := cmd.Context()
	if len(args) != 1 {
		return fmt.Errorf("usage: rush worktree merge <slug> --into <branch> " +
			"[--dry-run] [--ff] [--message <text>] [--keep-conflicts] [--force] [--json]")
	}
	slug := args[0]
	if err := ValidateWorktreeSlug(slug); err != nil {
		return err
	}
	into, _ := cmd.Flags().GetString("into")
	if into == "" {
		return fmt.Errorf("--into <branch> is required")
	}
	force, _ := cmd.Flags().GetBool("force")
	keepConflicts, _ := cmd.Flags().GetBool("keep-conflicts")
	dryRun, _ := cmd.Flags().GetBool("dry-run")
	ff, _ := cmd.Flags().GetBool("ff")
	message, _ := cmd.Flags().GetString("message")
	asJSON, _ := cmd.Flags().GetBool("json")
	if keepConflicts && dryRun {
		return fmt.Errorf("--keep-conflicts cannot be combined with --dry-run: " +
			"a dry run touches nothing, so there is nothing to keep")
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

	mainRoot, err := MainCheckoutRoot(ctx, startDir)
	if err != nil {
		return err
	}
	entries, err := ListGitWorktrees(ctx, mainRoot)
	if err != nil {
		return err
	}

	// Slug resolution and every refusal below happen BEFORE any merge
	// runs, so a refusal changes nothing.
	plan, err := planWorktreeRemoval(entries, mainRoot, slug)
	if err != nil {
		return err
	}
	if plan.Branch == "" {
		return fmt.Errorf("worktree %s is detached; it has no branch to merge", slug)
	}

	laneDirty, err := worktreeIsDirty(ctx, plan.Path)
	if err != nil {
		return err
	}
	if laneDirty {
		return fmt.Errorf("worktree %s has uncommitted or untracked changes; "+
			"commit or clean them before merging", slug)
	}

	targetPath, err := wtMergeResolveTarget(ctx, entries, mainRoot, into)
	if err != nil {
		return err
	}
	targetDirty, err := worktreeIsDirty(ctx, targetPath)
	if err != nil {
		return err
	}
	if targetDirty {
		status, statusErr := GitIn(ctx, targetPath, "status", "--porcelain")
		if statusErr != nil {
			return statusErr
		}
		return fmt.Errorf("target worktree %s (branch %s) is dirty: %s; "+
			"commit or clean it before merging",
			targetPath, into, strings.Join(strings.Split(status, "\n"), "; "))
	}

	if !force {
		live, err := worktreeLiveSession(ctx, plan.Path, mainRoot)
		if err != nil {
			return fmt.Errorf("could not probe live sessions for worktree %s: %w",
				slug, err)
		}
		if live.SessionID != "" {
			return fmt.Errorf("worktree %s has a live run: session %s holds a "+
				"session lock; stop it first (`%s`) or pass --force",
				slug, live.SessionID, live.KillCommand)
		}
	}

	// Already merged: lane tip is an ancestor of the target tip.
	if ancestor, err := wtMergeIsAncestor(ctx, mainRoot, plan.Branch, into); err == nil && ancestor {
		report := worktreeMergeReport{
			Slug: slug, LaneBranch: plan.Branch, Target: into,
			Result: "already_merged",
			Files:  []WorktreeMergeFile{}, Conflicts: []WorktreeMergeConflict{},
		}
		return wtMergePrint(cmd, &report, asJSON, "")
	}

	if dryRun {
		return wtMergeDryRun(cmd, ctx, targetPath, into, slug, plan.Branch, asJSON)
	}
	return wtMergeReal(cmd, ctx, targetPath, into, slug, plan.Branch, ff, message, keepConflicts, asJSON)
}

// wtMergeResolveTarget finds the single worktree with branch checked
// out and verifies the branch exists at all.
func wtMergeResolveTarget(ctx context.Context, entries []WorktreeEntry, mainRoot, into string) (string, error) {
	exists, err := LocalBranchExists(ctx, mainRoot, into)
	if err != nil {
		return "", err
	}
	if !exists {
		return "", fmt.Errorf("target branch %s does not exist", into)
	}
	var matches []string
	for _, entry := range entries {
		if entry.Branch == into {
			matches = append(matches, entry.Path)
		}
	}
	switch len(matches) {
	case 1:
		return matches[0], nil
	case 0:
		return "", fmt.Errorf("target branch %s exists but is not checked "+
			"out in any worktree; checkout it first", into)
	default:
		return "", fmt.Errorf("target branch %s is checked out in %d worktrees (%s); refusing to merge",
			into, len(matches), strings.Join(matches, ", "))
	}
}

// wtMergeIsAncestor reports whether `git merge-base --is-ancestor a b`
// exits 0 (a is an ancestor of b, i.e. already merged).
func wtMergeIsAncestor(ctx context.Context, dir, a, b string) (bool, error) {
	_, err := GitIn(ctx, dir, "merge-base", "--is-ancestor", a, b)
	if err == nil {
		return true, nil
	}
	if code, ok := gitExitCode(err); ok && code == 1 {
		return false, nil
	}
	return false, err
}

// wtMergeCommitMessage builds the merge commit message: the standard
// first line plus the optional --message as a second paragraph. No
// trailer is added.
func wtMergeCommitMessage(laneBranch, into, extra string) string {
	msg := fmt.Sprintf("Merge branch '%s' into %s", laneBranch, into)
	if extra != "" {
		msg += "\n\n" + extra
	}
	return msg
}

// wtMergeReal runs the real merge in the target worktree.
func wtMergeReal(
	cmd *cobra.Command, ctx context.Context, targetPath, into, slug, laneBranch string,
	ff bool, message string, keepConflicts, asJSON bool,
) error {
	args := []string{"merge"}
	if ff {
		args = append(args, "--ff")
	} else {
		args = append(args, "--no-ff")
	}
	args = append(args, "-m", wtMergeCommitMessage(laneBranch, into, message), laneBranch)

	// P2b: capture the target's pre-merge HEAD BEFORE merging so the
	// files report is diff pre..head (head^1..head is wrong for a
	// fast-forward, where head has no first-parent relation to pre).
	pre, preErr := GitIn(ctx, targetPath, "rev-parse", "HEAD")
	if preErr != nil {
		return preErr
	}

	_, mergeErr := wtMergeGitCombined(ctx, targetPath, args...)
	if mergeErr == nil {
		return wtMergeReportMerged(cmd, ctx, targetPath, slug, laneBranch, into, pre, asJSON)
	}

	code, ok := gitExitCode(mergeErr)
	if !ok || code != 1 {
		// Not a conflict exit: a genuine git failure.
		return mergeErr
	}

	conflicts := wtMergeConflictsFromStatus(ctx, targetPath)
	if keepConflicts {
		if len(conflicts) == 0 {
			return mergeErr
		}
		report := worktreeMergeReport{
			Slug: slug, LaneBranch: laneBranch, Target: into,
			Result: "conflict", MergeCommit: "",
			Files:     []WorktreeMergeFile{},
			Conflicts: conflicts,
		}
		if asJSON {
			// P2a: stdout carries exactly ONE JSON document; the prose
			// undo hint goes to stderr.
			fmt.Fprintf(cmd.ErrOrStderr(),
				"conflicted merge of %s into %s left in place in %s; undo with: git merge --abort (run in %s)\n",
				laneBranch, into, targetPath, targetPath)
			enc, encErr := json.Marshal(report)
			if encErr != nil {
				return encErr
			}
			fmt.Fprintln(cmd.OutOrStdout(), string(enc))
			return nil
		}
		out := cmd.OutOrStdout()
		fmt.Fprintf(out, "conflicted merge of %s into %s left in place in %s\n",
			laneBranch, into, targetPath)
		for _, c := range conflicts {
			fmt.Fprintf(out, "  %-14s %s\n", c.Kind, c.Path)
		}
		fmt.Fprintf(out, "resolve the conflicts and commit, or undo with: git merge --abort (run in %s)\n",
			targetPath)
		return nil
	}

	// Abort so the target is restored byte-identical, then report the
	// conflicting files with kinds and exit 66.
	if _, abortErr := GitIn(ctx, targetPath, "merge", "--abort"); abortErr != nil {
		return fmt.Errorf("merge conflicted and `git merge --abort` failed: %w "+
			"(the conflict in %s is still in place)", abortErr, targetPath)
	}
	return wtMergePrint(cmd, &worktreeMergeReport{
		Slug: slug, LaneBranch: laneBranch, Target: into,
		Result: "conflict", Files: []WorktreeMergeFile{}, Conflicts: conflicts,
	}, asJSON, "")
}

// wtMergeConflictsFromStatus parses `git status --porcelain` during a
// conflicted merge into typed conflicts. ONLY unmerged codes count:
// git also stages auto-merged files (porcelain "M "/"A " lines) during
// a conflicted merge, and those are merged changes, not conflicts.
func wtMergeConflictsFromStatus(ctx context.Context, targetPath string) []WorktreeMergeConflict {
	out, err := GitIn(ctx, targetPath, "status", "--porcelain")
	if err != nil {
		return nil
	}
	unmergedKinds := map[string]string{
		"AA": "add-add",
		"DD": "delete-modify", // both deleted: reported in the delete/modify family
		"AU": "delete-modify",
		"UA": "delete-modify",
		"DU": "delete-modify",
		"UD": "delete-modify",
		"UU": "content",
	}
	var conflicts []WorktreeMergeConflict
	for _, line := range strings.Split(out, "\n") {
		if len(line) < 3 {
			continue
		}
		xy, path := line[:2], strings.TrimSpace(line[3:])
		kind, ok := unmergedKinds[xy]
		if !ok {
			continue
		}
		conflicts = append(conflicts, WorktreeMergeConflict{Path: path, Kind: kind})
	}
	return conflicts
}

// wtMergeReportMerged prints the success report after a real merge.
func wtMergeReportMerged(
	cmd *cobra.Command, ctx context.Context, targetPath, slug, laneBranch, into, pre string, asJSON bool,
) error {
	head, err := GitIn(ctx, targetPath, "rev-parse", "HEAD")
	if err != nil {
		return err
	}
	files := wtMergeNameStatus(ctx, targetPath, pre, head)
	report := worktreeMergeReport{
		Slug: slug, LaneBranch: laneBranch, Target: into,
		Result: "merged", MergeCommit: head,
		Files: files, Conflicts: []WorktreeMergeConflict{},
	}
	return wtMergePrint(cmd, &report, asJSON, "")
}

// wtMergeNameStatus returns the name-status list between two commits.
func wtMergeNameStatus(ctx context.Context, dir, from, to string) []WorktreeMergeFile {
	out, err := GitIn(ctx, dir, "diff", "--name-status", from, to)
	if err != nil {
		return nil
	}
	var files []WorktreeMergeFile
	for _, line := range strings.Split(out, "\n") {
		if line == "" {
			continue
		}
		status, path, _ := strings.Cut(line, "\t")
		files = append(files, WorktreeMergeFile{Path: path, Status: status})
	}
	return files
}

// wtMergeDryRun computes the merge outcome with git merge-tree
// --write-tree without touching anything.
func wtMergeDryRun(
	cmd *cobra.Command, ctx context.Context, targetPath, into, slug, laneBranch string, asJSON bool,
) error {
	out, err := wtMergeGitCombined(ctx, targetPath,
		"merge-tree", "--write-tree", into, laneBranch)
	report := worktreeMergeReport{
		Slug: slug, LaneBranch: laneBranch, Target: into,
		Files: []WorktreeMergeFile{}, Conflicts: []WorktreeMergeConflict{},
	}
	if err == nil {
		report.Result = "would_merge"
		// P1-2: compute the changed files from the merge-tree result, the
		// same view a real merge would produce (diff pre..head).
		lines := strings.Split(out, "\n")
		if len(lines) > 0 && strings.TrimSpace(lines[0]) != "" {
			report.Files = wtMergeNameStatus(ctx, targetPath, into, strings.TrimSpace(lines[0]))
		}
		return wtMergePrint(cmd, &report, asJSON, "")
	}
	if code, ok := gitExitCode(err); !ok || code != 1 {
		if strings.Contains(err.Error(), "unknown option") ||
			strings.Contains(err.Error(), "usage:") {
			return fmt.Errorf("the installed git does not support " +
				"`git merge-tree --write-tree` (needs git >= 2.38); " +
				"--dry-run is unavailable, run the merge without --dry-run")
		}
		return err
	}
	report.Result = "would_conflict"
	report.Conflicts = wtMergeParseMergeTreeConflicts(out)
	return wtMergePrint(cmd, &report, asJSON, "")
}

// wtMergeParseMergeTreeConflicts parses `git merge-tree --write-tree`
// conflict output: line 1 is the tree oid, then one line per conflicted
// file as `<label> <mode> <oid> <stage>\t<path>` (label is the conflict
// kind), then informational CONFLICT messages.
func wtMergeParseMergeTreeConflicts(out string) []WorktreeMergeConflict {
	lines := strings.Split(out, "\n")
	kindByPath := map[string]string{}
	var paths []string
	section := "files"
	for _, line := range lines[1:] {
		line = strings.TrimRight(line, "\r")
		switch {
		case line == "":
			section = "messages"
		case section == "files":
			line := line
			label, rest, ok := strings.Cut(line, " ")
			if !ok {
				continue
			}
			path := rest
			if _, after, tab := strings.Cut(rest, "\t"); tab {
				path = after
			}
			path = strings.TrimSpace(path)
			if path == "" {
				continue
			}
			kindByPath[path] = wtMergeKindOf(label)
			if !slices.Contains(paths, path) {
				paths = append(paths, path)
			}
		default:
			label, rest, ok := strings.Cut(line, ":")
			if !ok || !strings.HasPrefix(label, "CONFLICT (") {
				continue
			}
			inner := strings.TrimSuffix(strings.TrimPrefix(label, "CONFLICT ("), ")")
			path := strings.TrimSpace(rest)
			path = strings.TrimPrefix(path, "Merge conflict in ")
			path = strings.TrimPrefix(path, "Adding merges ")
			kindByPath[path] = wtMergeKindOf(inner)
		}
	}
	conflicts := make([]WorktreeMergeConflict, 0, len(paths))
	for _, path := range paths {
		kind := kindByPath[path]
		if kind == "" {
			kind = "content"
		}
		conflicts = append(conflicts, WorktreeMergeConflict{Path: path, Kind: kind})
	}
	return conflicts
}

// wtMergeKindOf maps a git CONFLICT (...) label to a report kind.
func wtMergeKindOf(label string) string {
	label = strings.ToLower(label)
	switch {
	case strings.Contains(label, "add/add"):
		return "add-add"
	case strings.Contains(label, "delete/modify"), strings.Contains(label, "modify/delete"),
		strings.Contains(label, "delete/delete"):
		return "delete-modify"
	case strings.Contains(label, "rename"):
		return "rename"
	default:
		return "content"
	}
}

// wtMergePrint renders the report as text or JSON and returns the
// typed conflict error (exit 66) when the result is a real conflict.
func wtMergePrint(cmd *cobra.Command, report *worktreeMergeReport, asJSON bool, prefix string) error {
	out := cmd.OutOrStdout()
	if asJSON {
		enc, err := json.Marshal(report)
		if err != nil {
			return err
		}
		if prefix != "" {
			fmt.Fprintln(out, prefix)
		}
		fmt.Fprintln(out, string(enc))
		switch report.Result {
		case "conflict":
			return &WorktreeMergeConflictError{
				Slug: report.Slug, Target: report.Target, Conflicts: report.Conflicts,
			}
		default:
			return nil
		}
	}
	switch report.Result {
	case "already_merged":
		fmt.Fprintf(out, "already merged: %s is an ancestor of %s (branch %s)\n",
			report.LaneBranch, report.Target, report.Target)
		return nil
	case "would_merge":
		fmt.Fprintf(out, "would merge %s into %s (dry run; nothing was changed)\n",
			report.LaneBranch, report.Target)
		return nil
	case "would_conflict":
		fmt.Fprintf(out, "would conflict merging %s into %s (dry run; nothing was changed)\n",
			report.LaneBranch, report.Target)
		for _, c := range report.Conflicts {
			fmt.Fprintf(out, "  %-14s %s\n", c.Kind, c.Path)
		}
		return nil
	case "merged":
		fmt.Fprintf(out, "merged %s into %s\n", report.LaneBranch, report.Target)
		fmt.Fprintf(out, "  merge commit  %s\n", report.MergeCommit)
		fmt.Fprintf(out, "  files changed %d\n", len(report.Files))
		for _, f := range report.Files {
			fmt.Fprintf(out, "  %-3s %s\n", f.Status, f.Path)
		}
		return nil
	case "conflict":
		fmt.Fprintf(out, "merge of %s into %s conflicted; the merge was aborted and %s is restored\n",
			report.LaneBranch, report.Target, report.Target)
		for _, c := range report.Conflicts {
			fmt.Fprintf(out, "  %-14s %s\n", c.Kind, c.Path)
		}
		return &WorktreeMergeConflictError{
			Slug: report.Slug, Target: report.Target, Conflicts: report.Conflicts,
		}
	}
	return nil
}
