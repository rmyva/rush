// The `rush worktree` command family: removal and listing of the
// rush-managed git worktrees that `rush run --worktree <slug>` creates
// under the main checkout's `worktrees/` directory.
package wtree

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"text/tabwriter"

	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	wtcommit "github.com/PHPCraftdream/rush/internal/serve/cmd/run/wtcommit"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/run/wtland"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/run/wtprune"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/run/wtsync"
	sessionlock "github.com/PHPCraftdream/rush/internal/session/proc/sessionlock"
	"github.com/spf13/cobra"
)

var worktreeCmd = &cobra.Command{
	Use:   "worktree",
	Short: "Manage the git worktrees rush run --worktree creates",
	Long: "Manage the git worktrees that `rush run --worktree <slug>` creates " +
		"under the main checkout's `worktrees/` directory.\n\n" +
		"Subcommands:\n" +
		"  remove <slug>  Remove one rush-managed worktree (and by default its branch).\n" +
		"  list           List every rush-managed worktree with its live session.\n" +
		"  merge <slug> --into <branch>\n" +
		"                 Merge a rush-managed worktree's branch into a target branch.\n" +
		"  exec <slug> -- <cmd> [args...]\n" +
		"                 Run a read-only allow-listed command in the worktree (no shell).\n" +
		"  commit <slug> (--all | --paths <p>... | --from-last-run) -m <text>\n" +
		"                 Commit a lane's changes from the parent; never pushes.\n" +
		"  status <slug> [--json] [--base <ref>]\n" +
		"                 Show a lane's read-only git status; --all for every lane.\n" +
		"  diff <slug> [--stat] [--name-only] [--base <ref>] [-- <paths>...]\n" +
		"                 Show a lane's read-only diff.\n" +
		"  log <slug> [-n N] [--range <a>..<b>] [--json]\n" +
		"                 Show a lane's read-only commit log.\n" +
		"  prune --merged-into <branch> [--older-than <duration>] [--dry-run]\n" +
		"                 Remove every rush-managed worktree fully merged into a target branch.",
}

var worktreeRemoveCmd = &cobra.Command{
	Use:   "remove <slug>",
	Short: "Remove a rush-managed worktree created by rush run --worktree",
	Args:  cobra.MaximumNArgs(1),
	RunE:  runWorktreeRemove,
	Long: "Remove the rush-managed worktree <mainRoot>/worktrees/<slug> that " +
		"`rush run --worktree <slug>` created. <mainRoot> is the main " +
		"checkout of the repository, so removal works even when rush runs " +
		"from inside another linked worktree.\n\n" +

		"Live-run refusal: if a session lock for this worktree is held " +
		"right now (the slug-named session in the main checkout's shared " +
		"<mainRoot>/.rush data directory, that slug's isolated store " +
		"<mainRoot>/.rush/agent-dbs/<slug>/.rush when it exists, or any " +
		"session lock in the worktree's own legacy <wt>/.rush/locks " +
		"store), removal refuses " +
		"with the holding session's id. This refusal HOLDS EVEN WITH " +
		"--force: stop the run first — for the isolated store with " +
		"`rush sessions kill <id> --data-dir <mainRoot>/.rush/agent-dbs/" +
		"<slug>/.rush`, and for the shared main or legacy local stores " +
		"with the bare `rush sessions kill <id>` — or let it finish.\n\n" +

		"Dirty tree: a worktree with uncommitted or untracked changes is " +
		"refused; pass --force to remove it anyway (its changes are lost).\n\n" +

		"Branch policy: by default the worktree's branch is deleted with " +
		"`git branch -d`, which only succeeds for merged branches; an " +
		"unmerged branch is kept with a notice and the command still " +
		"succeeds. --force deletes with `git branch -D`, discarding the " +
		"unmerged commits. --keep-branch skips branch deletion entirely. " +
		"A detached worktree has no branch to delete.\n\n" +

		"Windows behavior: removal retries while antivirus scanners or " +
		"indexers keep the directory locked; if a process still holds it " +
		"open the command reports honestly what remains on disk instead " +
		"of claiming success.",
}

var worktreeListCmd = &cobra.Command{
	Use:   "list",
	Short: "List the rush-managed worktrees and their live sessions",
	Args:  cobra.NoArgs,
	RunE:  runWorktreeList,
	Long: "List every git worktree registered under " +
		"<mainRoot>/worktrees, where mainRoot is the main checkout of " +
		"the current repository.\n\n" +
		"Columns: SLUG is the worktree's directory name under worktrees/; " +
		"BRANCH is its checked-out branch, or \"(detached)\"; SESSION is " +
		"the id of a session whose lock is held right now, or \"-\" when " +
		"no live run was detected (a finished session is not listed); " +
		"KILL is the exact `rush sessions kill` command that stops that " +
		"session (it carries a --data-dir only for isolated stores), or " +
		"\"-\"; " +
		"PATH is the worktree's absolute path.",
}

// runWorktreeRemove implements `rush worktree remove <slug>`.
func runWorktreeRemove(cmd *cobra.Command, args []string) error {
	ctx := cmd.Context()
	if len(args) != 1 {
		return fmt.Errorf("usage: rush worktree remove <slug> [--keep-branch] [--force]")
	}
	slug := args[0]
	if err := ValidateWorktreeSlug(slug); err != nil {
		return err
	}
	keepBranch, _ := cmd.Flags().GetBool("keep-branch")
	force, _ := cmd.Flags().GetBool("force")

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
	plan, err := planWorktreeRemoval(entries, mainRoot, slug)
	if err != nil {
		return err
	}

	live, err := worktreeLiveSession(ctx, plan.Path, mainRoot)
	if err != nil {
		return fmt.Errorf("could not probe live sessions for worktree %s: %w",
			slug, err)
	}
	if live.SessionID != "" {
		return fmt.Errorf("worktree %s has a live run: session %s holds a "+
			"session lock; stop it first (`%s` or let the run finish)",
			slug, live.SessionID, live.KillCommand)
	}

	if !force {
		dirty, dirtyErr := worktreeIsDirty(ctx, plan.Path)
		if dirtyErr != nil {
			return dirtyErr
		}
		if dirty {
			return fmt.Errorf("worktree %s has uncommitted or untracked "+
				"changes; pass --force to remove it anyway", slug)
		}
	}

	if err := removeGitWorktree(ctx, mainRoot, plan.Path, force,
		func(format string, args ...any) {
			fmt.Fprintf(os.Stderr, format+"\n", args...)
		}); err != nil {
		return err
	}

	fmt.Fprintf(cmd.OutOrStdout(), "removed worktree %s (%s)\n", slug, plan.Path)

	switch {
	case plan.Branch == "":
		// Detached worktree: there is no branch to delete.
	case keepBranch:
		fmt.Fprintf(cmd.OutOrStdout(), "keeping branch %s\n", plan.Branch)
	case force:
		if err := removeGitBranch(ctx, mainRoot, plan.Branch, true); err != nil {
			return err
		}
		fmt.Fprintf(cmd.OutOrStdout(), "deleted branch %s\n", plan.Branch)
	default:
		if err := removeGitBranch(ctx, mainRoot, plan.Branch, false); err != nil {
			fmt.Fprintf(os.Stderr, "branch %s kept: git refuses to delete "+
				"an unmerged branch (pass --force to delete anyway)\n",
				plan.Branch)
		} else {
			fmt.Fprintf(cmd.OutOrStdout(), "deleted branch %s\n", plan.Branch)
		}
	}
	return nil
}

// IsolatedWorktreeStorePath returns the isolated data directory that
// `rush run --worktree <slug> --isolated-store` uses: the run package's
// applyRunWorktreeDataDir sets --data-dir to exactly this path. It is
// shared (not duplicated) so the live-session probe below and the
// run-time derivation cannot drift apart.
func IsolatedWorktreeStorePath(mainRoot, sessionID string) string {
	return filepath.Join(mainRoot, ".rush", "agent-dbs", sessionID, ".rush")
}

// wtStoreKind identifies WHICH store holds the session lock:
// the main checkout's shared store, the worktree's isolated store,
// or the worktree's legacy local store.
type wtStoreKind string

const (
	wtStoreSharedMain  wtStoreKind = "shared-main"
	wtStoreIsolated    wtStoreKind = "isolated"
	wtStoreLegacyLocal wtStoreKind = "legacy-local"
)

// worktreeLiveSessionInfo identifies a live session holding a lock for
// the worktree, which store holds that lock, and the exact command an
// operator must run to stop it.
type worktreeLiveSessionInfo struct {
	SessionID string
	// Store identifies which store holds the lock (shared main,
	// isolated, or legacy local). Shared main and legacy local use
	// the same bare kill command, so this field is the only way to
	// distinguish them.
	Store wtStoreKind
	// KillCommand is the full `rush sessions kill` command line. It
	// carries `--data-dir` only for the worktree's isolated store; the
	// shared main and legacy local stores need no --data-dir.
	KillCommand string
}

// wtQuoteDataPath renders dataDir for pasting into a shell: paths
// containing a space are double-quoted unless they already contain a
// double quote, a dollar sign, or a backtick (no escaping is invented
// for such unsafe paths — they are left plain). Space-free paths keep
// the unquoted form.
func wtQuoteDataPath(dataDir string) string {
	if !strings.Contains(dataDir, " ") {
		return dataDir
	}
	if strings.ContainsAny(dataDir, "`$\"") {
		return dataDir
	}
	return "\"" + dataDir + "\""
}

// wtSessionKillCommand builds the operator-facing stop command for a
// session locked in dataDir. Only isolated stores (isolated=true) make
// the kill command name their data dir explicitly.
func wtSessionKillCommand(sessionID, dataDir string, isolated bool) string {
	if isolated {
		return fmt.Sprintf("rush sessions kill %s --data-dir %s", sessionID, wtQuoteDataPath(dataDir))
	}
	return fmt.Sprintf("rush sessions kill %s", sessionID)
}

// worktreeLiveSession reports info on a session whose OS-level lock is
// held right now for this worktree: the slug-named session in the MAIN
// checkout's shared data directory (<mainRoot>/.rush — a run inside the
// worktree resolves its data directory there), the slug's isolated store,
// the top-level sessions the shared or any isolated store records against this
// worktree (live by their lock or their `rush run` driver), plus EVERY session lock in the worktree's own local
// <wt>/.rush/locks when that legacy-local store exists. Probing is a real OS lock attempt (TryAcquireSessionLock):
// busy means live (the session id is returned); a successful acquisition
// is released immediately (not live); any other error is propagated so
// callers fail closed.
func worktreeLiveSession(ctx context.Context, wtPath, mainRoot string) (worktreeLiveSessionInfo, error) {
	return worktreeLiveSessionIn(wtPath, mainRoot, func() ([]recordedLiveRun, error) {
		return recordedLiveRuns(ctx, mainRoot)
	})
}

// worktreeLiveSessionIn is worktreeLiveSession over a given reader of the
// recorded live runs, so a listing reads the stores once for every row.
func worktreeLiveSessionIn(wtPath, mainRoot string, recorded func() ([]recordedLiveRun, error)) (worktreeLiveSessionInfo, error) {
	// The default naming of `rush run --worktree <slug>` is a session
	// named after the slug, in the MAIN checkout's shared data dir.
	probeID := filepath.Base(filepath.Clean(wtPath))
	mainData := filepath.Join(mainRoot, ".rush")
	if err := probeSessionLock(mainData, probeID); err != nil {
		return worktreeLiveSessionInfo{}, err
	}
	lock, err := sessionlock.TryAcquireSessionLock(mainData, probeID)
	if err != nil {
		var busy *sessionlock.SessionLockBusyError
		if !errors.As(err, &busy) {
			return worktreeLiveSessionInfo{}, fmt.Errorf("could not probe session lock for %s: %w",
				probeID, err)
		}
		return worktreeLiveSessionInfo{
			SessionID:   probeID,
			Store:       wtStoreSharedMain,
			KillCommand: wtSessionKillCommand(probeID, mainData, false),
		}, nil
	}
	if err := lock.Release(); err != nil {
		return worktreeLiveSessionInfo{}, fmt.Errorf("could not release probe lock for %s: %w",
			probeID, err)
	}

	// Runs recorded against this worktree: a custom session id, or a run
	// between turns, which holds no session lock at all.
	runs, err := recorded()
	if err != nil {
		return worktreeLiveSessionInfo{}, err
	}
	for _, run := range runs {
		if !sameWorktreePath(run.root, wtPath) {
			continue
		}
		store := wtStoreSharedMain
		if run.isolated {
			store = wtStoreIsolated
		}
		return worktreeLiveSessionInfo{
			SessionID:   run.id,
			Store:       store,
			KillCommand: wtSessionKillCommand(run.id, run.dataDir, run.isolated),
		}, nil
	}

	// Isolated store (`--isolated-store` run): applyRunWorktreeDataDir
	// points such a run's data dir at IsolatedWorktreeStorePath, so its
	// slug lock lives there, not in mainData. Only probe when the store
	// already exists — never create one just to probe. REVERT-CHECK:
	// bypassing (skipping) this isolated-store probing branch makes a
	// held isolated lock invisible and fails
	// TestWorktreeRemoveLiveLockInIsolatedStore (list would not show the
	// live session nor the isolated --data-dir kill command, remove would
	// not refuse, and remove --force would succeed).
	isoData := IsolatedWorktreeStorePath(mainRoot, probeID)
	exists, err := locksDirExists(isoData)
	if err != nil {
		return worktreeLiveSessionInfo{}, err
	}
	if exists {
		if err := probeSessionLock(isoData, probeID); err != nil {
			return worktreeLiveSessionInfo{}, err
		}
		lock, err := sessionlock.TryAcquireSessionLock(isoData, probeID)
		if err != nil {
			var busy *sessionlock.SessionLockBusyError
			if !errors.As(err, &busy) {
				return worktreeLiveSessionInfo{}, fmt.Errorf("could not probe isolated session "+
					"lock for %s: %w", probeID, err)
			}
			return worktreeLiveSessionInfo{
				SessionID:   probeID,
				Store:       wtStoreIsolated,
				KillCommand: wtSessionKillCommand(probeID, isoData, true),
			}, nil
		}
		if err := lock.Release(); err != nil {
			return worktreeLiveSessionInfo{}, fmt.Errorf("could not release isolated probe lock "+
				"for %s: %w", probeID, err)
		}
	}

	// Legacy-local store: probe EVERY enumerated lock stem there.
	wtData := filepath.Join(wtPath, ".rush")
	stems, err := lockStems(wtData)
	if err != nil {
		return worktreeLiveSessionInfo{}, err
	}
	for _, stem := range stems {
		if err := probeSessionLock(wtData, stem); err != nil {
			return worktreeLiveSessionInfo{}, err
		}
		lock, err := sessionlock.TryAcquireSessionLock(wtData, stem)
		if err != nil {
			var busy *sessionlock.SessionLockBusyError
			if !errors.As(err, &busy) {
				return worktreeLiveSessionInfo{}, fmt.Errorf("could not probe session lock %s: %w",
					stem, err)
			}
			return worktreeLiveSessionInfo{
				SessionID:   stem,
				Store:       wtStoreLegacyLocal,
				KillCommand: wtSessionKillCommand(stem, wtData, false),
			}, nil
		}
		if err := lock.Release(); err != nil {
			return worktreeLiveSessionInfo{}, fmt.Errorf("could not release probe lock %s: %w",
				stem, err)
		}
	}
	return worktreeLiveSessionInfo{}, nil
}

// locksDirExists reports whether dataDir already has a locks directory.
// A missing data dir or locks dir is not an error — it just means the
// store was never created and holds no locks.
func locksDirExists(dataDir string) (bool, error) {
	_, err := os.Stat(filepath.Join(dataDir, "locks"))
	switch {
	case err == nil:
		return true, nil
	case os.IsNotExist(err):
		return false, nil
	default:
		return false, fmt.Errorf("could not inspect session locks in %s: %w",
			filepath.Join(dataDir, "locks"), err)
	}
}

// probeSessionLock verifies the locks directory of dataDir is listable
// without creating anything; a missing data dir or locks dir simply
// means "no locks" and is not an error.
func probeSessionLock(dataDir, sessionID string) error {
	locksDir := filepath.Join(dataDir, "locks")
	if _, err := os.Stat(locksDir); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("could not inspect session locks in %s: %w",
			locksDir, err)
	}
	return nil
}

// lockStems lists every lock-file stem in dataDir's locks directory. A
// missing data dir or locks dir simply means "no locks"; a data dir copy
// that exists but has no locks is fine too.
func lockStems(dataDir string) ([]string, error) {
	if err := probeSessionLock(dataDir, ""); err != nil {
		return nil, err
	}
	locksDir := filepath.Join(dataDir, "locks")
	matches, err := filepath.Glob(filepath.Join(locksDir, "session-*.lock"))
	if err != nil {
		return nil, fmt.Errorf("could not glob session locks in %s: %w",
			locksDir, err)
	}
	stems := make([]string, 0, len(matches))
	for _, path := range matches {
		base := filepath.Base(path)
		stem := strings.TrimSuffix(strings.TrimPrefix(base, "session-"), ".lock")
		stems = append(stems, stem)
	}
	return stems, nil
}

// worktreeIsDirty reports whether `git status --porcelain` in wtPath
// prints anything.
func worktreeIsDirty(ctx context.Context, wtPath string) (bool, error) {
	out, err := GitIn(ctx, wtPath, "status", "--porcelain")
	if err != nil {
		return false, err
	}
	return out != "", nil
}

// worktreeSlugOf returns the slug of a rush-managed worktree: slug when
// path sits directly in <mainRoot>/worktrees, ok=false otherwise.
func worktreeSlugOf(mainRoot, path string) (string, bool) {
	parent := filepath.Dir(filepath.Clean(path))
	if !sameWorktreePath(parent, filepath.Join(mainRoot, WorktreeDirName)) {
		return "", false
	}
	slug := filepath.Base(filepath.Clean(path))
	if err := ValidateWorktreeSlug(slug); err != nil {
		return "", false
	}
	return slug, true
}

// rushManagedEntries filters entries down to the rush-managed worktrees
// (paths directly under <mainRoot>/worktrees with a valid slug), the
// same containment filter `rush worktree list` has always applied.
func rushManagedEntries(entries []WorktreeEntry, mainRoot string) []WorktreeEntry {
	var rows []WorktreeEntry
	for _, entry := range entries {
		if slug, ok := worktreeSlugOf(mainRoot, entry.Path); ok && slug != "" {
			rows = append(rows, entry)
		}
	}
	return rows
}

// runWorktreeList implements `rush worktree list`.
func runWorktreeList(cmd *cobra.Command, args []string) error {
	ctx := cmd.Context()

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

	out := cmd.OutOrStdout()
	rows := rushManagedEntries(entries, mainRoot)
	if len(rows) == 0 {
		fmt.Fprintf(out, "no rush-managed worktrees under %s\n",
			filepath.Join(mainRoot, WorktreeDirName))
		return nil
	}

	writer := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(writer, "SLUG\tBRANCH\tSESSION\tKILL\tPATH")
	recorded := sync.OnceValues(func() ([]recordedLiveRun, error) { return recordedLiveRuns(ctx, mainRoot) })
	for _, entry := range rows {
		session := "-"
		kill := "-"
		if live, err := worktreeLiveSessionIn(entry.Path, mainRoot, recorded); err != nil {
			session = fmt.Sprintf("? (probe failed: %v)", err)
		} else if live.SessionID != "" {
			session = live.SessionID
			kill = live.KillCommand
		}
		branch := entry.Branch
		if entry.Detached {
			branch = "(detached)"
		}
		slug, _ := worktreeSlugOf(mainRoot, entry.Path)
		fmt.Fprintf(writer, "%s\t%s\t%s\t%s\t%s\n", slug, branch, session, kill, entry.Path)
	}
	return writer.Flush()
}

// commitLiveProbe gives `rush worktree commit`, push and land the same live-run check merge
// and remove use.
func commitLiveProbe(ctx context.Context, wtPath, mainRoot string) (sessionID, killCommand string, err error) {
	live, err := worktreeLiveSession(ctx, wtPath, mainRoot)
	return live.SessionID, live.KillCommand, err
}

// pruneDeps wires wtprune to wtree's real implementations, which keeps
// wtprune free of any wtree import (wtree imports wtprune to register
// the command, so the reverse import would cycle).
func pruneDeps() wtprune.Deps {
	// One read of the stores per listing; each removal checks again on its own.
	var recorded func() ([]recordedLiveRun, error)
	return wtprune.Deps{
		MainRoot: MainCheckoutRoot,
		List: func(ctx context.Context, mainRoot string) ([]wtprune.Entry, error) {
			entries, err := ListGitWorktrees(ctx, mainRoot)
			if err != nil {
				return nil, err
			}
			recorded = sync.OnceValues(func() ([]recordedLiveRun, error) { return recordedLiveRuns(ctx, mainRoot) })
			out := make([]wtprune.Entry, 0, len(entries))
			for _, e := range entries {
				slug, ok := worktreeSlugOf(mainRoot, e.Path)
				if !ok || slug == "" {
					continue
				}
				out = append(out, wtprune.Entry{
					Slug: slug, Path: e.Path, Branch: e.Branch,
					Head: e.Head, Detached: e.Detached,
				})
			}
			return out, nil
		},
		LiveSession: func(_ context.Context, wtPath, mainRoot string) (string, error) {
			live, err := worktreeLiveSessionIn(wtPath, mainRoot, recorded)
			if err != nil {
				return "", err
			}
			return live.SessionID, nil
		},
		IsDirty: worktreeIsDirty,
	}
}

// NewWorktreeCmd returns the rush worktreeCmd command tree, registering its flags and children
// exactly once (former package init body; lane K2 of the sprint0 cmd split
// removed package init registration). The command object itself is a package
// var that only this constructor mutates.
var newWorktreeCmdOnce sync.Once

func NewWorktreeCmd() *cobra.Command {
	newWorktreeCmdOnce.Do(func() {
		worktreeRemoveCmd.Flags().Bool("keep-branch", false,
			"Keep the branch after removing the worktree")
		worktreeRemoveCmd.Flags().Bool("force", false,
			"Remove a worktree with uncommitted or untracked changes and "+
				"delete the branch even when unmerged (a live session lock "+
				"still refuses removal)")
		worktreeMergeCmd.Flags().String("into", "", "Target branch to merge into (required)")
		worktreeMergeCmd.Flags().Bool("dry-run", false,
			"Compute files and conflicts with git merge-tree --write-tree "+
				"(git >= 2.38) and touch nothing")
		worktreeMergeCmd.Flags().Bool("ff", false,
			"Allow a fast-forward merge (default is --no-ff)")
		worktreeMergeCmd.Flags().String("message", "",
			"Second paragraph of the merge commit message")
		worktreeMergeCmd.Flags().Bool("keep-conflicts", false,
			"On conflict, leave the conflicted merge in place and print the "+
				"git merge --abort undo hint")
		worktreeMergeCmd.Flags().Bool("force", false,
			"Merge even when a live session lock is held for the lane worktree")
		worktreeMergeCmd.Flags().Bool("json", false, "Print the merge result as JSON")
		worktreeStatusCmd.Flags().Bool("json", false,
			"Print the status as JSON (a single object, or a JSON array with --all)")
		worktreeStatusCmd.Flags().Bool("all", false,
			"Show every rush-managed worktree with its live session column")
		worktreeStatusCmd.Flags().String("base", "",
			"Base ref to compare ahead/behind against (default: "+
				"options.worktree.default_base, else origin/main when it exists)")
		worktreeDiffCmd.Flags().Bool("stat", false, "Show a diffstat instead of the full patch")
		worktreeDiffCmd.Flags().Bool("name-only", false, "Show only the changed file names")
		worktreeDiffCmd.Flags().String("base", "",
			"Diff against the merge base with this ref (default: HEAD)")
		worktreeLogCmd.Flags().IntP("n", "n", 20,
			"Maximum number of commits to show (default 20)")
		worktreeLogCmd.Flags().String("range", "", "Commit range to log (e.g. <a>..<b>)")
		worktreeLogCmd.Flags().String("base", "",
			"Base ref the lane commits are compared against (default: "+
				"options.worktree.default_base, else origin/main when it exists)")
		worktreeLogCmd.Flags().Bool("json", false, "Print the log as a JSON array")
		worktreeCmd.AddCommand(worktreeRemoveCmd, worktreeListCmd, worktreeExecCmd,
			worktreeMergeCmd, worktreeStatusCmd, worktreeDiffCmd, worktreeLogCmd,
			wtcommit.NewCommitCmd(commitLiveProbe), wtprune.NewPruneCmd(pruneDeps()),
			wtland.NewPushCmd(commitLiveProbe), wtland.NewPRCmd(), wtland.NewLandCmd(commitLiveProbe),
			wtsync.NewSyncCmd(commitLiveProbe))
	})
	return cmdkit.DeepFreshCmd(worktreeCmd)
}
