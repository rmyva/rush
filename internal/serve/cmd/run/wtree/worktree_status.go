// `rush worktree status <slug> [--json] [--base <ref>]` and
// `rush worktree status --all [--json]`: a strictly read-only observer of
// a lane's git state. It runs git with optional locks disabled, so it
// never writes the index, never pages, and is bounded by a timeout.
package wtree

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"text/tabwriter"

	"github.com/PHPCraftdream/rush/internal/kit/sys/gitcmd"
	"github.com/spf13/cobra"
	"golang.org/x/sync/errgroup"
)

var worktreeStatusCmd = &cobra.Command{
	Use:   "status [<slug>] [--all]",
	Short: "Show a lane's read-only git status (or all lanes)",
	Args:  cobra.MaximumNArgs(1),
	RunE:  runWorktreeStatus,
	Long: "Show a rush-managed worktree's git state. The command is " +
		"STRICTLY READ-ONLY: every git invocation runs with optional locks " +
		"disabled (--no-optional-locks, GIT_OPTIONAL_LOCKS=0), so it NEVER " +
		"writes or refreshes the worktree's index, never runs a pager, and " +
		"each git call is bounded by a timeout.\n\n" +

		"Fields (single-slug form): branch, or (detached); the counts of " +
		"modified, added, deleted, and untracked paths from git status " +
		"porcelain; ahead/behind versus the branch's upstream when one is " +
		"configured; ahead/behind versus the BASE ref, resolved as an " +
		"explicit --base, else the configured " +
		"options.worktree.default_base, else origin/main when it exists, " +
		"else omitted; the last commit's short sha, subject, and author " +
		"date; and whether a merge is in progress (MERGE_HEAD exists) with " +
		"the conflicted paths.\n\n" +

		"An unknown slug refuses exactly like `rush worktree exec` and " +
		"`rush worktree merge` do (same message, default exit code 1).\n\n" +

		"With --all, one row per rush-managed worktree is printed with the " +
		"live SESSION and KILL columns of `rush worktree list`; a lane whose " +
		"git state cannot be read keeps its row with the error. With " +
		"--json, a single JSON object (single-slug form) or a JSON array " +
		"of rows (--all) is printed.",
	Example: `  rush worktree status task-a
  rush worktree status task-a --json
  rush worktree status task-a --base origin/main
  rush worktree status --all --json`,
}

// worktreeLastCommit is the last commit of a lane as the status report
// carries it.
type worktreeLastCommit struct {
	SHA        string `json:"sha"`
	ShortSHA   string `json:"short_sha"`
	Subject    string `json:"subject"`
	AuthorDate string `json:"author_date"`
}

// worktreeStatusReport is the stable JSON shape of one lane's status.
type worktreeStatusReport struct {
	Slug            string              `json:"slug"`
	Path            string              `json:"path"`
	Branch          string              `json:"branch"`
	Detached        bool                `json:"detached"`
	Modified        int                 `json:"modified"`
	Added           int                 `json:"added"`
	Deleted         int                 `json:"deleted"`
	Untracked       int                 `json:"untracked"`
	Upstream        string              `json:"upstream,omitempty"`
	Ahead           int                 `json:"ahead"`
	Behind          int                 `json:"behind"`
	Base            string              `json:"base,omitempty"`
	BaseAhead       int                 `json:"base_ahead"`
	BaseBehind      int                 `json:"base_behind"`
	LastCommit      *worktreeLastCommit `json:"last_commit,omitempty"`
	MergeInProgress bool                `json:"merge_in_progress"`
	Conflicts       []string            `json:"conflicts"`
}

// worktreeStatusAllRow embeds one lane's status plus the live session
// cells `rush worktree list` shows.
type worktreeStatusAllRow struct {
	worktreeStatusReport
	Session string `json:"session"`
	Kill    string `json:"kill"`
	// Error is set when this lane's git state could not be read; the counts
	// are then meaningless and the other lanes are still listed.
	Error string `json:"error,omitempty"`
}

// runWorktreeStatus implements `rush worktree status`.
func runWorktreeStatus(cmd *cobra.Command, args []string) error {
	jsonOut, _ := cmd.Flags().GetBool("json")
	all, _ := cmd.Flags().GetBool("all")
	baseFlag, _ := cmd.Flags().GetString("base")

	if all && len(args) > 0 {
		return fmt.Errorf("--all cannot be combined with a worktree slug")
	}
	if !all && len(args) != 1 {
		return fmt.Errorf("usage: rush worktree status <slug> [--json] " +
			"[--base <ref>] | rush worktree status --all [--json]")
	}

	ctx, startDir, mainRoot, cleanup, err := worktreeReadEnv(cmd)
	if err != nil {
		return err
	}
	defer cleanup()
	dataDirFlag := worktreeReadDataDir(cmd)

	if all {
		return runWorktreeStatusAll(cmd, ctx, startDir, mainRoot, dataDirFlag, jsonOut)
	}

	slug := args[0]
	if err := ValidateWorktreeSlug(slug); err != nil {
		return err
	}
	wtPath, err := worktreeExecResolveSlug(ctx, mainRoot, slug)
	if err != nil {
		return err
	}
	base, err := resolveReadBase(ctx, startDir, dataDirFlag, wtPath, baseFlag)
	if err != nil {
		return err
	}
	report, err := collectWorktreeStatus(ctx, slug, wtPath, base)
	if err != nil {
		return err
	}

	out := cmd.OutOrStdout()
	if jsonOut {
		data, err := json.Marshal(report)
		if err != nil {
			return err
		}
		fmt.Fprintln(out, string(data))
		return nil
	}
	return printWorktreeStatusHuman(out, report)
}

// printWorktreeStatusHuman renders one report as the documented key/value
// block.
func printWorktreeStatusHuman(out io.Writer, r worktreeStatusReport) error {
	branch := r.Branch
	if r.Detached {
		branch = "(detached)"
	}
	fmt.Fprintf(out, "slug: %s\n", r.Slug)
	fmt.Fprintf(out, "path: %s\n", r.Path)
	fmt.Fprintf(out, "branch: %s\n", branch)
	fmt.Fprintf(out, "modified: %d\n", r.Modified)
	fmt.Fprintf(out, "added: %d\n", r.Added)
	fmt.Fprintf(out, "deleted: %d\n", r.Deleted)
	fmt.Fprintf(out, "untracked: %d\n", r.Untracked)
	if r.Upstream != "" {
		fmt.Fprintf(out, "upstream: %s (ahead %d, behind %d)\n", r.Upstream, r.Ahead, r.Behind)
	} else {
		fmt.Fprintln(out, "upstream: none")
	}
	if r.Base != "" {
		fmt.Fprintf(out, "base: %s (ahead %d, behind %d)\n", r.Base, r.BaseAhead, r.BaseBehind)
	} else {
		fmt.Fprintln(out, "base: none")
	}
	if r.LastCommit != nil {
		fmt.Fprintf(out, "last commit: %s %s (%s)\n",
			r.LastCommit.ShortSHA, r.LastCommit.Subject, r.LastCommit.AuthorDate)
	} else {
		fmt.Fprintln(out, "last commit: none")
	}
	if r.MergeInProgress {
		fmt.Fprintln(out, "merge in progress: yes")
	} else {
		fmt.Fprintln(out, "merge in progress: no")
	}
	if len(r.Conflicts) > 0 {
		fmt.Fprintf(out, "conflicts: %s\n", strings.Join(r.Conflicts, ", "))
	} else {
		fmt.Fprintln(out, "conflicts: none")
	}
	return nil
}

// worktreeStatusParallel bounds the lanes `--all` reads at once: each needs
// about eight git processes.
const worktreeStatusParallel = 4

// runWorktreeStatusAll renders the --all table for every rush-managed
// worktree under mainRoot.
func runWorktreeStatusAll(cmd *cobra.Command, ctx context.Context,
	startDir, mainRoot, dataDirFlag string, jsonOut bool,
) error {
	entries, err := ListGitWorktrees(ctx, mainRoot)
	if err != nil {
		return err
	}
	rows := rushManagedEntries(entries, mainRoot)
	out := cmd.OutOrStdout()
	if len(rows) == 0 {
		if jsonOut {
			fmt.Fprintln(out, "[]")
			return nil
		}
		fmt.Fprintf(out, "no rush-managed worktrees under %s\n",
			filepath.Join(mainRoot, WorktreeDirName))
		return nil
	}
	base, err := resolveReadBase(ctx, startDir, dataDirFlag, mainRoot, baseFlagOf(cmd))
	if err != nil {
		return err
	}

	recorded := sync.OnceValues(func() ([]recordedLiveRun, error) { return recordedLiveRuns(ctx, mainRoot) })
	allRows := make([]worktreeStatusAllRow, len(rows))
	var lanes errgroup.Group
	lanes.SetLimit(worktreeStatusParallel)
	for i, entry := range rows {
		lanes.Go(func() error {
			row := &allRows[i]
			slug, _ := worktreeSlugOf(mainRoot, entry.Path)
			var err error
			if row.worktreeStatusReport, err = collectWorktreeStatus(ctx, slug, entry.Path, base); err != nil {
				row.Error = err.Error()
			}
			if live, err := worktreeLiveSessionIn(entry.Path, mainRoot, recorded); err != nil {
				row.Session = fmt.Sprintf("? (probe failed: %v)", err)
			} else if live.SessionID != "" {
				row.Session = live.SessionID
				row.Kill = live.KillCommand
			}
			return nil
		})
	}
	_ = lanes.Wait()

	if jsonOut {
		data, err := json.Marshal(allRows)
		if err != nil {
			return err
		}
		fmt.Fprintln(out, string(data))
		return nil
	}

	writer := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(writer, "SLUG\tBRANCH\tSESSION\tKILL\tMODIFIED\tADDED\tDELETED\tUNTRACKED\tAHEAD\tBEHIND\tBASE\tMERGE\tLAST COMMIT")
	for _, row := range allRows {
		session, kill := row.Session, row.Kill
		if session == "" {
			session = "-"
		}
		if kill == "" {
			kill = "-"
		}
		ahead, behind := "-", "-"
		if row.Upstream != "" {
			ahead = strconv.Itoa(row.Ahead)
			behind = strconv.Itoa(row.Behind)
		}
		baseCell := "-"
		if row.Base != "" {
			baseCell = fmt.Sprintf("%s (+%d -%d)", row.Base, row.BaseAhead, row.BaseBehind)
		}
		merge := "no"
		if row.MergeInProgress {
			merge = "yes"
		}
		lastCommit := "-"
		if row.LastCommit != nil {
			lastCommit = row.LastCommit.ShortSHA + " " + row.LastCommit.Subject
		}
		branch := row.Branch
		if row.Detached {
			branch = "(detached)"
		}
		if row.Error != "" {
			lastCommit = "unreadable: " + strings.ReplaceAll(row.Error, "\n", " ")
		}
		fmt.Fprintf(writer, "%s\t%s\t%s\t%s\t%d\t%d\t%d\t%d\t%s\t%s\t%s\t%s\t%s\n",
			row.Slug, branch, session, kill,
			row.Modified, row.Added, row.Deleted, row.Untracked,
			ahead, behind, baseCell, merge, lastCommit)
	}
	return writer.Flush()
}

// worktreePorcelainUnmerged maps the porcelain unmerged status codes to
// the conflicted-path classification (same mapping as
// wtMergeConflictsFromStatus).
var worktreePorcelainUnmerged = map[string]bool{
	"AA": true, "DD": true, "AU": true,
	"UA": true, "DU": true, "UD": true, "UU": true,
}

// collectWorktreeStatus gathers one lane's read-only git status report.
// REVERT-CHECK: the git invocations here run through gitReadOnly, whose
// --no-optional-locks flag and GIT_OPTIONAL_LOCKS=0 env keep `git status`
// from refreshing the index's stat cache; removing them rewrites the
// worktree's index file and fails
// TestWorktreeStatusDoesNotModifyIndex.
func collectWorktreeStatus(ctx context.Context, slug, wtPath, base string) (worktreeStatusReport, error) {
	report := worktreeStatusReport{
		Slug:      slug,
		Path:      wtPath,
		Conflicts: []string{},
	}

	branchOut, err := gitReadOnly(ctx, wtPath, "symbolic-ref", "--short", "-q", "HEAD")
	if err != nil {
		if code, ok := gitcmd.ExitCode(err); ok && code == 1 {
			report.Detached = true
		} else {
			return report, err
		}
	} else {
		report.Branch = strings.TrimSpace(branchOut)
	}

	// Porcelain status, NUL-separated records.
	statusOut, err := gitReadOnly(ctx, wtPath, "-c", "core.quotepath=false",
		"status", "--porcelain=v1", "-z", "--untracked-files=all")
	if err != nil {
		return report, err
	}
	skipNext := false
	for _, rec := range strings.Split(statusOut, "\x00") {
		if skipNext {
			skipNext = false
			continue
		}
		if rec == "" || len(rec) < 3 {
			continue
		}
		xy := rec[:2]
		path := rec[3:]
		if xy[0] == 'R' || xy[0] == 'C' || xy[1] == 'R' || xy[1] == 'C' {
			// Rename/copy: the next record is the second path.
			skipNext = true
		}
		if worktreePorcelainUnmerged[xy] {
			report.Conflicts = append(report.Conflicts, path)
		}
		switch {
		case xy == "??" || xy == "!!":
			if xy == "??" {
				report.Untracked++
			}
		case xy[0] == 'A':
			report.Added++
		case xy[0] == 'D' || xy[1] == 'D':
			report.Deleted++
		case xy[0] != ' ' || xy[1] != ' ':
			report.Modified++
		}
	}

	// Upstream and its ahead/behind; any failure leaves them zero.
	if upstreamOut, uerr := gitReadOnly(ctx, wtPath, "rev-parse",
		"--abbrev-ref", "--symbolic-full-name", "@{upstream}"); uerr == nil {
		if up := strings.TrimSpace(upstreamOut); up != "" {
			report.Upstream = up
			if counts, cerr := gitReadOnly(ctx, wtPath, "rev-list",
				"--left-right", "--count", "HEAD...@{upstream}"); cerr == nil {
				report.Ahead, report.Behind, _ = parseLeftRightCounts(counts)
			}
		}
	}

	if base != "" {
		counts, err := gitReadOnly(ctx, wtPath, "rev-list",
			"--left-right", "--count", "HEAD..."+base)
		if err != nil {
			return report, err
		}
		report.Base = base
		report.BaseAhead, report.BaseBehind, _ = parseLeftRightCounts(counts)
	}

	// Last commit: empty output (unborn HEAD) leaves the field nil.
	logOut, err := gitReadOnly(ctx, wtPath, "log", "-1", "--format=%H%x00%h%x00%s%x00%aI")
	if err != nil {
		return report, err
	}
	if line := strings.TrimSpace(logOut); line != "" {
		fields := strings.Split(line, "\x00")
		if len(fields) == 4 {
			report.LastCommit = &worktreeLastCommit{
				SHA: fields[0], ShortSHA: fields[1],
				Subject: fields[2], AuthorDate: fields[3],
			}
		}
	}

	// Merge in progress: MERGE_HEAD resolves; exit 1 means it does not.
	if _, err := gitReadOnly(ctx, wtPath, "rev-parse", "--verify", "--quiet", "MERGE_HEAD"); err == nil {
		report.MergeInProgress = true
	} else if code, ok := gitcmd.ExitCode(err); ok && code == 1 {
		report.MergeInProgress = false
	} else {
		return report, err
	}

	return report, nil
}

// parseLeftRightCounts parses `git rev-list --left-right --count`
// output ("left<TAB>right"); ok=false leaves both counts at zero.
func parseLeftRightCounts(out string) (left, right int, ok bool) {
	fields := strings.Fields(strings.TrimSpace(out))
	if len(fields) != 2 {
		return 0, 0, false
	}
	l, lerr := strconv.Atoi(fields[0])
	r, rerr := strconv.Atoi(fields[1])
	if lerr != nil || rerr != nil {
		return 0, 0, false
	}
	return l, r, true
}

// baseFlagOf reads the --base flag of cmd.
func baseFlagOf(cmd *cobra.Command) string {
	base, _ := cmd.Flags().GetString("base")
	return base
}
