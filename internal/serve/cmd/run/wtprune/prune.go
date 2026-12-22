// The `rush worktree prune` command: bulk removal of rush-managed lane
// worktrees whose branches are fully merged into a target branch.
package wtprune

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	"github.com/spf13/cobra"
)

// Entry is one rush-managed worktree candidate for pruning.
type Entry struct {
	Slug     string
	Path     string
	Branch   string
	Head     string
	Detached bool
}

// Deps holds the injected capabilities prune needs; wtree wires them to
// its own implementations (which avoids an import cycle: wtree imports
// wtprune to register the command, so wtprune never imports wtree).
type Deps struct {
	MainRoot    func(ctx context.Context, dir string) (string, error)
	List        func(ctx context.Context, mainRoot string) ([]Entry, error)
	LiveSession func(ctx context.Context, wtPath, mainRoot string) (string, error)
	IsDirty     func(ctx context.Context, wtPath string) (bool, error)
}

const pruneLong = "Remove every rush-managed worktree whose branch is fully " +
	"merged into --merged-into.\n\n" +
	"This is a parent/orchestrator command: it bulk-removes lane worktrees " +
	"created by `rush run --worktree <slug>`, and the agent guard refuses " +
	"to run it from inside a lane agent.\n\n" +

	"Enumeration: exactly the entries of `rush worktree list` — every " +
	"`git worktree list --porcelain` record whose path sits directly under " +
	"<mainRoot>/worktrees with a valid slug. The main checkout, worktrees " +
	"outside <mainRoot>/worktrees (unmanaged), and detached worktrees are " +
	"never touched (a detached entry appearing under worktrees/ is only " +
	"reported as skipped with reason \"detached worktree\").\n\n" +

	"A worktree is removed only when ALL of these hold; otherwise it is " +
	"skipped with a reason and nothing about it changes:\n" +
	"  - it has a checked-out branch (not detached);\n" +
	"  - its branch is not --merged-into itself (the merge target's own " +
	"worktree branch is never removed);\n" +
	"  - its branch tip is fully merged into --merged-into, checked with " +
	"`git merge-base --is-ancestor <lane-tip> <branch>` in the main " +
	"checkout (a non-ancestor lane is reported as \"branch <lane> is not " +
	"fully merged into <target>\" and left alone);\n" +
	"  - without --older-than, its branch has moved since it was created: a " +
	"new or queued lane has no commits of its own yet and is left alone;\n" +
	"  - no live run is found for it (the same check as " +
	"`rush worktree remove`);\n" +
	"  - its tree is clean (`git status --porcelain` prints nothing — " +
	"uncommitted or untracked changes make it \"dirty\");\n" +
	"  - with --older-than, the NEWEST of (a) its branch tip commit time " +
	"(`git log -1 --format=%ct`), (b) the last move of the branch, its " +
	"creation included, and (c) its session activity artifacts " +
	"is older than the duration. Session activity is the newest " +
	"modification time among existing files: " +
	"<mainRoot>/.rush/locks/session-<slug>.lock (and any other " +
	"session-<slug>.lock in that locks dir), " +
	"<mainRoot>/.rush/agent-dbs/<slug>/.rush/locks/session-<slug>.lock, " +
	"any <wt>/.rush/locks/session-*.lock, and the run mirrors " +
	"<mainRoot>/.rush/stdin/<slug>.out and <slug>.err. Durations accept " +
	"Go syntax (24h, 30m) plus d (days) and w (weeks); malformed or " +
	"non-positive values refuse the whole run.\n\n" +

	"Safety: prune never forces (removal always runs with force=false, " +
	"so a race that turns a worktree dirty or locks it between check and " +
	"removal is reported as a skip, never destroyed), never tags, never " +
	"touches remotes, and never the merge target's own worktree branch. " +
	"Each worktree is removed by calling the exact code of " +
	"`rush worktree remove`.\n\n" +

	"Output:\n" +
	"  default: one line per worktree — `removed <slug>` or " +
	"`skipped <slug> (<reason>)`;\n" +
	"  --dry-run: a table SLUG\\tBRANCH\\tDECISION\\tREASON\\tPATH where " +
	"DECISION is would_remove or would_skip and REASON explains it " +
	"(\"merged into <target>\" for removals) — nothing is removed;\n" +
	"  --json: NDJSON, one object per worktree with snake_case fields " +
	"slug, branch, path, decision (removed|skipped, or would_remove|" +
	"would_skip in dry-run) and reason (omitted when empty);\n" +
	"  zero rush-managed worktrees: text modes print \"no rush-managed " +
	"worktrees under <mainRoot>/worktrees\"; --json prints nothing.\n\n" +

	"Flags:\n" +
	"  --merged-into <branch>  (required) target branch the lane branch " +
	"must be fully merged into; must resolve to a commit in the main " +
	"checkout;\n" +
	"  --older-than <duration> only prune worktrees whose newest tip " +
	"commit or session activity is older than this (e.g. 30d, 24h, 2w);\n" +
	"  --dry-run               print decisions without removing anything;\n" +
	"  --keep-branch           keep the lane branch after removing its " +
	"worktree;\n" +
	"  --json                  print NDJSON instead of text.\n\n" +

	"Exit codes: 0 on success even when some worktrees were skipped; " +
	"1 on refusal (missing/invalid --merged-into, unknown target branch, " +
	"malformed --older-than, not a git repository, unexpected git " +
	"failure). A refusal changes nothing and says why."

// NewPruneCmd builds a fresh `worktree prune` command each call.
func NewPruneCmd(deps Deps) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "prune --merged-into <branch> [--older-than <duration>] [--dry-run] [--keep-branch] [--json]",
		Short: "Remove merged rush-managed worktrees in bulk",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runPrune(cmd, deps)
		},
		Long: pruneLong,
		Example: "  rush worktree prune --merged-into main\n" +
			"  rush worktree prune --merged-into main --older-than 30d\n" +
			"  rush worktree prune --merged-into main --dry-run\n" +
			"  rush worktree prune --merged-into main --keep-branch --json",
	}
	cmd.Flags().String("merged-into", "",
		"Target branch the lane branches must be fully merged into (required)")
	cmd.Flags().String("older-than", "",
		"Only prune worktrees whose newest tip commit or session activity "+
			"is older than this duration (e.g. 30d, 24h, 2w)")
	cmd.Flags().Bool("dry-run", false, "Show decisions without removing anything")
	cmd.Flags().Bool("keep-branch", false, "Keep the lane branch after removing its worktree")
	cmd.Flags().Bool("json", false, "Print one JSON object per worktree (NDJSON)")
	return cmd
}

// pruneDecision is the outcome decided for one worktree.
type pruneDecision struct {
	entry    Entry
	decision string // removed|skipped|would_remove|would_skip
	reason   string
}

// runPrune implements `rush worktree prune`.
func runPrune(cmd *cobra.Command, deps Deps) error {
	ctx := cmd.Context()
	mergedInto, _ := cmd.Flags().GetString("merged-into")
	olderThan, _ := cmd.Flags().GetString("older-than")
	dryRun, _ := cmd.Flags().GetBool("dry-run")
	keepBranch, _ := cmd.Flags().GetBool("keep-branch")
	asJSON, _ := cmd.Flags().GetBool("json")

	if mergedInto == "" {
		return fmt.Errorf("--merged-into is required: name the branch the " +
			"lane branches must be fully merged into (e.g. --merged-into main)")
	}
	if strings.HasPrefix(mergedInto, "-") {
		return fmt.Errorf("--merged-into %q looks like a flag, not a branch", mergedInto)
	}
	maxAge, err := parsePruneAge(olderThan)
	if err != nil {
		return err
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

	mainRoot, err := deps.MainRoot(ctx, startDir)
	if err != nil {
		return err
	}
	if err := verifyGitRef(ctx, mainRoot, mergedInto); err != nil {
		return err
	}

	entries, err := deps.List(ctx, mainRoot)
	if err != nil {
		return err
	}

	cutoff := time.Time{}
	if maxAge > 0 {
		cutoff = time.Now().Add(-maxAge)
	}
	decisions, cmdErr := decidePrune(ctx, deps, entries, mainRoot, mergedInto, cutoff, olderThan)
	if cmdErr != nil {
		return cmdErr
	}

	if len(decisions) == 0 && !asJSON {
		fmt.Fprintf(cmd.OutOrStdout(), "no rush-managed worktrees under %s\n",
			filepath.Join(mainRoot, "worktrees"))
		return nil
	}

	if dryRun {
		return printDryRun(cmd, decisions, asJSON)
	}
	return runPruneRemovals(cmd, decisions, mainRoot, keepBranch, asJSON)
}

// parsePruneAge parses --older-than: Go duration syntax plus d (days)
// and w (weeks). Empty means no age filter (0); malformed or
// non-positive values are refusals.
func parsePruneAge(raw string) (time.Duration, error) {
	if raw == "" {
		return 0, nil
	}
	text := raw
	mult := time.Duration(1)
	switch {
	case strings.HasSuffix(text, "d"):
		mult = 24 * time.Hour
		text = strings.TrimSuffix(text, "d")
	case strings.HasSuffix(text, "w"):
		mult = 7 * 24 * time.Hour
		text = strings.TrimSuffix(text, "w")
	}
	n, err := strconv.ParseFloat(text, 64)
	if err != nil {
		dur, perr := time.ParseDuration(text)
		if perr != nil {
			return 0, fmt.Errorf("invalid --older-than %q: use Go duration "+
				"syntax (24h, 30m) or d/w units (30d, 2w)", raw)
		}
		if dur <= 0 {
			return 0, fmt.Errorf("invalid --older-than %q: must be positive", raw)
		}
		return dur, nil
	}
	dur := time.Duration(n * float64(mult))
	if dur <= 0 {
		return 0, fmt.Errorf("invalid --older-than %q: must be positive", raw)
	}
	return dur, nil
}

// wouldDecision renders a decision for dry-run output: removed and
// skipped become would_remove and would_skip.
func wouldDecision(decision string) string {
	if decision == "removed" {
		return "would_remove"
	}
	return "would_skip"
}

// stripPruneGitEnv removes hook-exported git env vars from cmd, like
// wtree's stripHookGitEnv, so a stale GIT_DIR cannot redirect a call.
func stripPruneGitEnv(cmd *exec.Cmd) {
	stripped := map[string]bool{
		"GIT_DIR": true, "GIT_WORK_TREE": true,
		"GIT_COMMON_DIR": true, "GIT_INDEX_FILE": true,
	}
	env := os.Environ()
	filtered := make([]string, 0, len(env))
	for _, entry := range env {
		if i := strings.IndexByte(entry, '='); i > 0 && stripped[entry[:i]] {
			continue
		}
		filtered = append(filtered, entry)
	}
	cmd.Env = filtered
}

// pruneGitExit runs git in dir and returns trimmed stdout plus the exit
// code, so exit 1 (e.g. merge-base's "not an ancestor") is
// distinguishable from real failures.
func pruneGitExit(ctx context.Context, dir string, args ...string) (string, int, error) {
	cmd := platform.Command(ctx, "git", args...)
	cmd.Dir = dir
	stripPruneGitEnv(cmd)
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err == nil {
		return strings.TrimSpace(string(out)), 0, nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return strings.TrimSpace(string(out)), exitErr.ExitCode(), nil
	}
	return "", -1, fmt.Errorf("git %s in %s could not run: %w",
		strings.Join(args, " "), dir, err)
}

// verifyGitRef refuses the run when --merged-into does not resolve to a
// commit in the main checkout.
func verifyGitRef(ctx context.Context, mainRoot, ref string) error {
	_, code, err := pruneGitExit(ctx, mainRoot,
		"rev-parse", "--verify", "--quiet", ref+"^{commit}")
	if err != nil {
		return err
	}
	if code != 0 {
		return fmt.Errorf("--merged-into %q does not resolve to a commit in %s",
			ref, mainRoot)
	}
	return nil
}

// decidePrune walks the rush-managed entries and computes each one's
// decision; any unexpected git failure aborts the whole run (refusal).
func decidePrune(ctx context.Context, deps Deps, entries []Entry,
	mainRoot, mergedInto string, cutoff time.Time, olderThan string,
) ([]pruneDecision, error) {
	decisions := make([]pruneDecision, 0, len(entries))
	for _, entry := range entries {
		decision, err := decideOne(ctx, deps, entry, mainRoot, mergedInto, cutoff, olderThan)
		if err != nil {
			return nil, err
		}
		decisions = append(decisions, decision)
	}
	return decisions, nil
}

// decideOne applies the eligibility rules to one worktree in order.
func decideOne(ctx context.Context, deps Deps, entry Entry,
	mainRoot, mergedInto string, cutoff time.Time, olderThan string,
) (pruneDecision, error) {
	skip := func(reason string) pruneDecision {
		return pruneDecision{entry: entry, decision: "skipped", reason: reason}
	}
	if entry.Detached {
		return skip("detached worktree"), nil
	}
	laneRef := "refs/heads/" + entry.Branch
	// The target may be spelled main, heads/main or refs/heads/main.
	target, _, err := pruneGitExit(ctx, mainRoot, "rev-parse", "--symbolic-full-name", mergedInto)
	if err != nil {
		return pruneDecision{}, err
	}
	if entry.Branch == mergedInto || target == laneRef {
		return skip("it is the merge target"), nil
	}
	if _, code, err := pruneGitExit(ctx, mainRoot,
		"merge-base", "--is-ancestor", laneRef, mergedInto); err != nil {
		return pruneDecision{}, err
	} else if code != 0 {
		return skip(fmt.Sprintf("branch %s is not fully merged into %s",
			entry.Branch, mergedInto)), nil
	}
	dirty, err := deps.IsDirty(ctx, entry.Path)
	if err != nil {
		return pruneDecision{}, err
	}
	if dirty {
		return skip("dirty (uncommitted or untracked changes)"), nil
	}
	// Snapshot the age evidence BEFORE the live-session probe: probing
	// itself creates (and Release keeps) a fresh session lock file that
	// must not count as session activity for --older-than.
	newest := time.Time{}
	if cutoffNonZero(cutoff) {
		var err error
		newest, err = newestPruneActivity(ctx, entry, mainRoot)
		if err != nil {
			return pruneDecision{}, err
		}
	}
	live, err := deps.LiveSession(ctx, entry.Path, mainRoot)
	if err != nil {
		return pruneDecision{}, err
	}
	if live != "" {
		return skip(fmt.Sprintf("live session %s holds a lock", live)), nil
	}
	if cutoffNonZero(cutoff) && !newest.Before(cutoff) {
		return skip(fmt.Sprintf("newer than --older-than %s", olderThan)), nil
	}
	// A new or queued lane is an ancestor of its base and clean, yet its work has
	// not started: only an explicit age may remove it.
	if !cutoffNonZero(cutoff) {
		moves, _, err := pruneGitExit(ctx, mainRoot, "reflog", "show", "--format=%H", laneRef)
		if err != nil {
			return pruneDecision{}, err
		}
		if len(strings.Fields(moves)) < 2 {
			return skip("no commits of its own yet (a new or queued lane; --older-than removes it by age)"), nil
		}
	}
	return pruneDecision{
		entry: entry, decision: "removed",
		reason: fmt.Sprintf("merged into %s", mergedInto),
	}, nil
}

// cutoffNonZero reports whether an --older-than cutoff was configured.
func cutoffNonZero(t time.Time) bool { return !t.IsZero() }

// newestPruneActivity returns the newest of the branch tip commit time
// and every existing session activity artifact; a zero time means no
// evidence at all (nothing is known to be recent).
func newestPruneActivity(ctx context.Context, entry Entry, mainRoot string) (time.Time, error) {
	newest := time.Time{}
	out, code, err := pruneGitExit(ctx, mainRoot,
		"log", "-1", "--format=%ct", entry.Branch)
	if err != nil {
		return newest, err
	}
	if code == 0 {
		if secs, perr := strconv.ParseInt(out, 10, 64); perr == nil {
			newest = time.Unix(secs, 0)
		}
	}
	// The branch's last move, its creation included: a lane made today from an
	// old commit is not old.
	out, code, err = pruneGitExit(ctx, mainRoot,
		"log", "-g", "-1", "--date=unix", "--format=%gd", "refs/heads/"+entry.Branch)
	if err != nil {
		return newest, err
	}
	if code == 0 {
		if _, at, ok := strings.Cut(strings.TrimSuffix(out, "}"), "@{"); ok {
			if secs, perr := strconv.ParseInt(at, 10, 64); perr == nil && time.Unix(secs, 0).After(newest) {
				newest = time.Unix(secs, 0)
			}
		}
	}
	for _, p := range pruneActivityPaths(entry, mainRoot) {
		if fi, ferr := os.Stat(p); ferr == nil {
			if fi.ModTime().After(newest) {
				newest = fi.ModTime()
			}
		}
	}
	return newest, nil
}

// pruneActivityPaths lists every candidate session activity artifact
// for the slug; only existing files are measured by the caller.
func pruneActivityPaths(entry Entry, mainRoot string) []string {
	slug := entry.Slug
	locks := filepath.Join(mainRoot, ".rush", "locks")
	iso := filepath.Join(mainRoot, ".rush", "agent-dbs", slug, ".rush", "locks")
	stdin := filepath.Join(mainRoot, ".rush", "stdin")
	paths := []string{
		filepath.Join(locks, "session-"+slug+".lock"),
		filepath.Join(iso, "session-"+slug+".lock"),
		filepath.Join(stdin, slug+".out"),
		filepath.Join(stdin, slug+".err"),
	}
	matches, _ := filepath.Glob(filepath.Join(entry.Path, ".rush", "locks", "session-*.lock"))
	paths = append(paths, matches...)
	return paths
}

// printDryRun renders the dry-run output: a tabwriter table, or NDJSON
// with would_remove/would_skip decisions. Nothing is removed.
func printDryRun(cmd *cobra.Command, decisions []pruneDecision, asJSON bool) error {
	if asJSON {
		return printPruneJSON(cmd, decisions, true)
	}
	writer := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
	fmt.Fprintln(writer, "SLUG\tBRANCH\tDECISION\tREASON\tPATH")
	for _, d := range decisions {
		branch := d.entry.Branch
		if d.entry.Detached {
			branch = "(detached)"
		}
		fmt.Fprintf(writer, "%s\t%s\t%s\t%s\t%s\n",
			d.entry.Slug, branch, wouldDecision(d.decision), d.reason, d.entry.Path)
	}
	return writer.Flush()
}

// printPruneJSON writes one NDJSON object per worktree with snake_case
// fields; the decision is prefixed with would_ in dry-run.
func printPruneJSON(cmd *cobra.Command, decisions []pruneDecision, dry bool) error {
	enc := json.NewEncoder(cmd.OutOrStdout())
	enc.SetEscapeHTML(false)
	for _, d := range decisions {
		decision := d.decision
		if dry {
			decision = wouldDecision(decision)
		}
		if err := enc.Encode(struct {
			Slug     string `json:"slug"`
			Branch   string `json:"branch"`
			Path     string `json:"path"`
			Decision string `json:"decision"`
			Reason   string `json:"reason,omitempty"`
		}{d.entry.Slug, d.entry.Branch, d.entry.Path, decision, d.reason}); err != nil {
			return err
		}
	}
	return nil
}

// runPruneRemovals invokes the sibling `remove` subcommand for each
// decided worktree, folds each removal outcome into the decision, and
// prints either the text lines or one NDJSON object per worktree.
func runPruneRemovals(cmd *cobra.Command, decisions []pruneDecision,
	mainRoot string, keepBranch, asJSON bool,
) error {
	removeCmd := findSiblingRemove(cmd)
	if removeCmd == nil || removeCmd.RunE == nil {
		return fmt.Errorf("internal error: `worktree remove` subcommand not found")
	}
	for i := range decisions {
		d := &decisions[i]
		if d.decision != "removed" {
			continue
		}
		if err := invokeWorktreeRemove(removeCmd, cmd.Context(),
			mainRoot, d.entry.Slug, keepBranch); err != nil {
			// Backstop for a race (lock/dirty appearing between check
			// and removal): report honestly as a skip, never destroy.
			d.decision = "skipped"
			d.reason = err.Error()
		}
	}
	if asJSON {
		return printPruneJSON(cmd, decisions, false)
	}
	out := cmd.OutOrStdout()
	for _, d := range decisions {
		if d.decision == "removed" {
			fmt.Fprintf(out, "removed %s\n", d.entry.Slug)
			continue
		}
		fmt.Fprintf(out, "skipped %s (%s)\n", d.entry.Slug, d.reason)
	}
	return nil
}

// findSiblingRemove locates the `remove` child of the parent worktree
// command (the tree is a fresh deep copy, so mutating it is safe).
func findSiblingRemove(cmd *cobra.Command) *cobra.Command {
	parent := cmd.Parent()
	if parent == nil {
		return nil
	}
	for _, child := range parent.Commands() {
		if child.Name() == "remove" {
			return child
		}
	}
	return nil
}

// invokeWorktreeRemove prepares and calls the remove command's RunE:
// root persistent flags are merged first, force is always false, and
// and output is discarded so prune prints the only lines.
func invokeWorktreeRemove(removeCmd *cobra.Command, ctx context.Context,
	mainRoot, slug string, keepBranch bool,
) error {
	_ = removeCmd.InheritedFlags()
	flags := removeCmd.Flags()
	if flags.Lookup("cwd") != nil {
		if err := flags.Set("cwd", mainRoot); err != nil {
			return err
		}
	}
	if flags.Lookup("force") != nil {
		if err := flags.Set("force", "false"); err != nil {
			return err
		}
	}
	if flags.Lookup("keep-branch") != nil {
		if err := flags.Set("keep-branch", strconv.FormatBool(keepBranch)); err != nil {
			return err
		}
	}
	removeCmd.SetContext(ctx)
	removeCmd.SetOut(io.Discard)
	removeCmd.SetErr(io.Discard)
	return removeCmd.RunE(removeCmd, []string{slug})
}
