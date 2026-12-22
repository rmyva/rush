// The `rush worktree commit` command: commits a rush-managed worktree's
// changes from the parent checkout, with explicit selection flags, a
// hook-respecting commit, and never a push, amend or empty commit.
package wtcommit

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"

	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/run/wthooks"
	"github.com/spf13/cobra"
)

var commitCmd = &cobra.Command{
	Use:   "commit <slug>",
	Short: "Commit a rush-managed worktree's changes from the parent (never pushes)",
	Args:  cobra.ExactArgs(1),
	Long: "Commit the changes of the rush-managed worktree " +
		"<mainRoot>/worktrees/<slug> without leaving the parent checkout: " +
		"the git commands run with the lane worktree as their working " +
		"directory, so the commit lands on the lane's checked-out branch. " +
		"The command NEVER pushes, amends, rebases, resets, tags, removes " +
		"a worktree, or force-adds files, and it NEVER creates an empty " +
		"commit.\n\n" +

		"Selection (exactly one is required — an implicit `add -A` is " +
		"never run):\n" +
		"  --all              Stage every tracked change and every " +
		"untracked file not ignored by .gitignore (`git add -A -- .` in " +
		"the lane; no --force, so ignored files stay ignored). With " +
		"--exclude it stages only the candidates the globs do not " +
		"remove.\n" +
		"  --paths <p>...     Repeatable. Stage exactly these paths, " +
		"relative to the lane root, matched literally (no glob magic). A " +
		"directory path expands to the status candidates under it.\n" +
		"  --from-last-run    Stage exactly the paths of the lane " +
		"session's last run envelope: changed_files (plus rename sources) " +
		"and deleted_files, resolved via <mainRoot>/.rush/stdin/<slug>.out.\n\n" +

		"--exclude <glob> is repeatable and removes matches from ANY " +
		"selection. Globs match against lane-relative slash paths: `**/` " +
		"matches any leading directories (including none), `**` matches " +
		"everything, `*` matches anything except a slash, `?` matches " +
		"exactly one non-slash character, `[...]` is a character class " +
		"(leading `!` negates it), and everything else is literal. A glob " +
		"without a slash also matches the file's base name (so `*.md` " +
		"excludes at any depth); a glob with a slash matches the full " +
		"slash path only.\n\n" +

		"Message rules: -m and --message-file are mutually exclusive and " +
		"one of them is required; an empty message is refused. " +
		"--message-file reads the file byte-exact as UTF-8 (CRLF line " +
		"endings are preserved verbatim; a relative path resolves against " +
		"the caller's cwd). --trailer <line> is repeatable, each line must " +
		"have the `Key: value` shape (key: letters, digits, hyphens, " +
		"starting alphanumeric; value non-empty), and the lines are " +
		"appended as the message's last paragraph. Repository hooks ALWAYS " +
		"run: the commit uses `git commit --cleanup=verbatim -F -` and " +
		"never passes --no-verify.\n\n" +

		"options.worktree.before_commit in the config lists commands run " +
		"after staging, in the lane directory, as argv with no shell: " +
		"[{\"cmd\": [\"prog\", \"arg\"], \"paths\": [\"file\"]}]. The paths they " +
		"name are staged and join the commit; a failing command commits " +
		"nothing and leaves the staged changes in the lane index.\n\n" +

		"Refusals (exit code 1): unknown slug; detached HEAD; a merge or " +
		"rebase in progress in the lane; a live session lock for the lane " +
		"(unless --force); staged paths in the lane index outside the " +
		"selection; an invalid, absolute or `..` path; a missing or " +
		".gitignore-ignored path; an empty selection or nothing to commit " +
		"(an empty commit is never created); a stale, missing, " +
		"synthesized or truncated last-run envelope; an invalid trailer; " +
		"an invalid UTF-8, empty or unreadable message file; a commit " +
		"hook rejection (git's output is printed verbatim to stderr and " +
		"the staged changes stay in the lane index exactly as the commit " +
		"left them).\n\n" +

		"Flags:\n" +
		"  -m, --message <text>      The commit message text.\n" +
		"      --message-file <file> Read the message byte-exact from this " +
		"UTF-8 file.\n" +
		"      --trailer <line>      Repeatable `Key: value` trailer " +
		"appended as the last paragraph.\n" +
		"      --all                 Stage every tracked change and every " +
		"untracked file not ignored by .gitignore.\n" +
		"      --paths <p>...        Repeatable; stage exactly these " +
		"lane-relative paths.\n" +
		"      --from-last-run       Stage exactly changed_files + " +
		"deleted_files from the lane session's last run envelope.\n" +
		"      --exclude <glob>      Repeatable; remove matching paths " +
		"from any selection.\n" +
		"      --force               Commit even when a session lock is " +
		"held for the lane worktree (merge/rebase states are still " +
		"refused).\n" +
		"      --allow-empty-never  An explicit assertion that an empty " +
		"commit is never allowed; the command always refuses an empty " +
		"commit and this flag changes nothing else.\n" +
		"      --json                Print one JSON object " +
		"{\"commit\",\"branch\",\"paths\":[{\"status\",\"path\"}...]} " +
		"instead of text.\n\n" +

		"Output: text prints `committed <sha>`, `branch <branch>` and " +
		"`paths <n>:` followed by one `  <STATUS> <path>` line per staged " +
		"path (STATUS is A, M or D); --json prints exactly one JSON " +
		"document. Exit codes: 0 success; 1 every refusal, including a " +
		"hook rejection.",
	Example: "  rush worktree commit my-task -m \"fix the parser\"\n" +
		"  rush worktree commit my-task --all -m \"checkpoint\" --trailer \"Signed-off-by: Dev <dev@example.com>\"\n" +
		"  rush worktree commit my-task --paths src/a.go --paths src/b.go -m \"partial\"\n" +
		"  rush worktree commit my-task --from-last-run -m \"run output\" --exclude \"**/*_test.go\"\n" +
		"  rush worktree commit my-task --message-file msg.txt --json",
}

// newCommitCmdOnce registers commitCmd's flags exactly once; the command
// object itself is a package var only this constructor mutates.
var newCommitCmdOnce sync.Once

// LiveProbe names the live run of the lane worktree at wtPath and the command
// that stops it; an empty session id means the lane is not running. The parent
// package owns the check, so commit, merge and remove agree on what is live.
type LiveProbe func(ctx context.Context, wtPath, mainRoot string) (sessionID, killCommand string, err error)

// NewCommitCmd returns the `rush worktree commit` command, registering
// its flags exactly once and returning a fresh copy.
func NewCommitCmd(live LiveProbe) *cobra.Command {
	newCommitCmdOnce.Do(func() {
		commitCmd.Flags().StringP("message", "m", "",
			"Commit message text (required unless --message-file)")
		commitCmd.Flags().String("message-file", "",
			"Path to a UTF-8 file read byte-exact as the commit message "+
				"(relative paths resolve against the caller's cwd)")
		commitCmd.Flags().StringArray("trailer", nil,
			"Repeatable `Key: value` trailer line appended as the last "+
				"paragraph of the message")
		commitCmd.Flags().Bool("all", false,
			"Stage every tracked change and every untracked file not "+
				"ignored by .gitignore")
		commitCmd.Flags().StringArray("paths", nil,
			"Repeatable paths relative to the lane root; stage exactly these")
		commitCmd.Flags().Bool("from-last-run", false,
			"Stage exactly changed_files + deleted_files from the lane "+
				"session's last run envelope")
		commitCmd.Flags().StringArray("exclude", nil,
			"Repeatable glob removing matches from any selection")
		commitCmd.Flags().Bool("force", false,
			"Commit even when a live run is found for the lane worktree")
		commitCmd.Flags().Bool("allow-empty-never", false,
			"Explicit assertion that an empty commit is never allowed; "+
				"changes nothing")
		commitCmd.Flags().Bool("json", false,
			"Print one JSON object instead of text")
	})
	cmd := cmdkit.DeepFreshCmd(commitCmd)
	cmd.RunE = func(cmd *cobra.Command, args []string) error { return runWorktreeCommit(cmd, args, live) }
	return cmd
}

// commitReportPath is one staged path in the JSON/text report.
type commitReportPath struct {
	Status string `json:"status"`
	Path   string `json:"path"`
}

// commitReport is the report the command prints (as text or JSON).
type commitReport struct {
	Commit string             `json:"commit"`
	Branch string             `json:"branch"`
	Paths  []commitReportPath `json:"paths"`
}

// runWorktreeCommit implements `rush worktree commit <slug>`.
func runWorktreeCommit(cmd *cobra.Command, args []string, liveProbe LiveProbe) error {
	ctx := cmd.Context()
	if len(args) != 1 {
		return fmt.Errorf("usage: rush worktree commit <slug> " +
			"(-m <text> | --message-file <file>) [--trailer <line>]... " +
			"(--all | --paths <p>... | --from-last-run) [--exclude <glob>]... " +
			"[--force] [--allow-empty-never] [--json]")
	}
	slug := args[0]
	if err := ValidateWorktreeSlug(slug); err != nil {
		return err
	}

	flags := cmd.Flags()
	message, _ := flags.GetString("message")
	messageFile, _ := flags.GetString("message-file")
	messageChanged := flags.Changed("message")
	fileChanged := flags.Changed("message-file")
	trailers, _ := flags.GetStringArray("trailer")
	excludeGlobsRaw, _ := flags.GetStringArray("exclude")
	allFlag, _ := flags.GetBool("all")
	rawPaths, _ := flags.GetStringArray("paths")
	fromLastRun, _ := flags.GetBool("from-last-run")
	force, _ := flags.GetBool("force")
	_, _ = flags.GetBool("allow-empty-never") // Assertion flag only: it changes nothing.

	// The message and trailers are read and validated BEFORE the cwd
	// change so a relative --message-file resolves against the caller's
	// cwd.
	message, err := readMessage(message, messageFile, messageChanged, fileChanged)
	if err != nil {
		return err
	}
	for _, t := range trailers {
		if err := validateTrailer(t); err != nil {
			return err
		}
	}
	globs, err := compileExcludeGlobs(excludeGlobsRaw)
	if err != nil {
		return err
	}

	selections := 0
	if allFlag {
		selections++
	}
	if len(rawPaths) > 0 {
		selections++
	}
	if fromLastRun {
		selections++
	}
	switch {
	case selections == 0:
		return fmt.Errorf("no selection flag: pass exactly one of --all, " +
			"--paths <p>... or --from-last-run (an implicit add -A is never run)")
	case selections > 1:
		return fmt.Errorf("--all, --paths and --from-last-run are mutually exclusive")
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

	lane, err := resolveLane(ctx, startDir, slug)
	if err != nil {
		return err
	}
	if lane.Detached {
		return fmt.Errorf("worktree %s is on a detached HEAD; refusing to "+
			"commit (check out a branch in the lane first)", slug)
	}
	if err := mergeOrRebaseInProgress(ctx, lane.Path, slug); err != nil {
		return err
	}
	if !force {
		liveID, killCommand, err := liveProbe(ctx, lane.Path, lane.MainRoot)
		if err != nil {
			return fmt.Errorf("could not probe live sessions for worktree %s: %w",
				slug, err)
		}
		if liveID != "" {
			return fmt.Errorf("worktree %s has a live run: session %s; stop it first (`%s`) or pass --force",
				slug, liveID, killCommand)
		}
	}

	// Read the hooks first: an invalid config refuses before any staging.
	options, err := config.ResolveWorktreeOptions(lane.MainRoot, "")
	if err != nil {
		return err
	}
	hooks := make([]wthooks.Hook, 0, len(options.BeforeCommit))
	for _, h := range options.BeforeCommit {
		hooks = append(hooks, wthooks.Hook{Cmd: h.Cmd, Paths: h.Paths})
	}

	// Build the selection and refuse pre-staged paths outside it BEFORE
	// any staging: this command never resets the index.
	var selected []string
	stageAll := false
	switch {
	case allFlag:
		selected, stageAll, err = allSelection(ctx, lane.Path, globs)
		if err != nil {
			return err
		}
		if !stageAll {
			if err := checkStagedWithinSelection(ctx, lane.Path, selected); err != nil {
				return err
			}
			if len(selected) == 0 {
				return fmt.Errorf("nothing to commit: selection is empty after " +
					"--exclude (an empty commit is never created)")
			}
		}
	case len(rawPaths) > 0:
		selected, err = pathsSelection(ctx, lane.Path, rawPaths, globs)
		if err != nil {
			return err
		}
		if len(selected) == 0 {
			return fmt.Errorf("nothing to commit: selection is empty after " +
				"--exclude (an empty commit is never created)")
		}
		if err := checkStagedWithinSelection(ctx, lane.Path, selected); err != nil {
			return err
		}
	default:
		selected, err = lastRunSelection(ctx, slug, lane.Path, globs)
		if err != nil {
			return err
		}
		if len(selected) == 0 {
			return fmt.Errorf("nothing to commit: the last run envelope lists no " +
				"stageable files (an empty commit is never created)")
		}
		if err := checkStagedWithinSelection(ctx, lane.Path, selected); err != nil {
			return err
		}
	}

	// Stage exactly the selection, then refuse the empty-commit case.
	if stageAll {
		if err := addAll(ctx, lane.Path); err != nil {
			return err
		}
	} else if err := addPaths(ctx, lane.Path, selected); err != nil {
		return err
	}
	hasStaged, quietOut, err := hasStagedChanges(ctx, lane.Path)
	if err != nil {
		if strings.TrimSpace(quietOut) != "" {
			return fmt.Errorf("could not inspect the staged state of worktree %s: %s: %w",
				slug, strings.TrimSpace(quietOut), err)
		}
		return fmt.Errorf("could not inspect the staged state of worktree %s: %w",
			slug, err)
	}
	if !hasStaged {
		return fmt.Errorf("nothing to commit in worktree %s: no staged changes "+
			"(an empty commit is never created)", slug)
	}

	// Both streams go to stderr so the --json stdout stays clean.
	if err := wthooks.Run(ctx, lane.Path, wthooks.ConfigKeyBeforeCommit, hooks,
		cmd.ErrOrStderr(), cmd.ErrOrStderr()); err != nil {
		return fmt.Errorf("nothing was committed in worktree %s, the staged changes are left in its index: %w", slug, err)
	}
	paths, err := stagedDiffStatus(ctx, lane.Path)
	if err != nil {
		return err
	}
	if len(paths) == 0 {
		return fmt.Errorf("nothing to commit in worktree %s: the %s hooks undid every staged change",
			slug, wthooks.ConfigKeyBeforeCommit)
	}

	finalMessage := appendTrailers(message, trailers)
	commitOut, commitErr := commitWithMessage(ctx, lane.Path, finalMessage)
	if commitErr != nil {
		if strings.TrimSpace(commitOut) != "" {
			errOut := cmd.ErrOrStderr()
			if !strings.HasSuffix(commitOut, "\n") {
				commitOut += "\n"
			}
			_, _ = fmt.Fprint(errOut, commitOut)
			return fmt.Errorf("commit in worktree %s failed (a hook may have "+
				"rejected it); the repository hook/git output is above; the "+
				"staged changes are left in the lane index exactly as the "+
				"commit left them; nothing was pushed, amended, rebased, "+
				"reset or removed", slug)
		}
		return fmt.Errorf("commit in worktree %s failed (a hook may have "+
			"rejected it); the repository hook/git output is above; the "+
			"staged changes are left in the lane index exactly as the "+
			"commit left them; nothing was pushed, amended, rebased, "+
			"reset or removed: %w", slug, commitErr)
	}

	sha, err := headSHA(ctx, lane.Path)
	if err != nil {
		return err
	}
	branch, err := currentBranch(ctx, lane.Path)
	if err != nil {
		return err
	}
	if branch == "HEAD" {
		branch = lane.Branch
	}
	report := commitReport{Commit: sha, Branch: branch}
	report.Paths = make([]commitReportPath, 0, len(paths))
	for _, p := range paths {
		report.Paths = append(report.Paths, commitReportPath(p))
	}

	if jsonOut, _ := flags.GetBool("json"); jsonOut {
		data, err := json.Marshal(report)
		if err != nil {
			return fmt.Errorf("could not marshal the commit report: %w", err)
		}
		fmt.Fprintf(cmd.OutOrStdout(), "%s\n", data)
		return nil
	}
	fmt.Fprintf(cmd.OutOrStdout(), "committed %s\nbranch %s\npaths %d:\n",
		sha, branch, len(report.Paths))
	for _, p := range report.Paths {
		fmt.Fprintf(cmd.OutOrStdout(), "  %s %s\n", p.Status, p.Path)
	}
	return nil
}
