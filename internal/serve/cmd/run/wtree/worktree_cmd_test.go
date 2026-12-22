// Command-level tests for `rush worktree remove` and `rush worktree
// list` against real temporary git repositories. Each test names the
// product regression its Revert-check catches.
package wtree

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/PHPCraftdream/rush/internal/kit/sys/gitcmd"
	sessionlock "github.com/PHPCraftdream/rush/internal/session/proc/sessionlock"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

// wtRegisterCwdFlag registers a local "cwd" flag on the command, as the
// sessions tests do, and points it at mainRoot.
func wtRegisterCwdFlag(t *testing.T, cmd *cobra.Command, mainRoot string) {
	t.Helper()
	if cmd.Flags().Lookup("cwd") == nil {
		cmd.Flags().StringP("cwd", "c", "", "")
	}
	require.NoError(t, cmd.Flags().Set("cwd", mainRoot))
}

// wtAddWorktree creates the rush-managed worktree <main>/worktrees/<slug>
// on branch <slug>, as `rush run --worktree` would.
func wtAddWorktree(t *testing.T, main, slug string) string {
	t.Helper()
	wt := filepath.Join(main, WorktreeDirName, slug)
	wtTestGitRun(t, main, "worktree", "add", "-b", slug, wt)
	return wt
}

// wtRunRemove invokes runWorktreeRemove with the given flags and returns
// its stdout and error.
func wtRunRemove(t *testing.T, mainRoot, slug string, flags map[string]string) (string, error) {
	t.Helper()
	wtRegisterCwdFlag(t, worktreeRemoveCmd, mainRoot)
	require.NoError(t, worktreeRemoveCmd.Flags().Set("keep-branch", "false"))
	require.NoError(t, worktreeRemoveCmd.Flags().Set("force", "false"))
	for name, value := range flags {
		require.NoError(t, worktreeRemoveCmd.Flags().Set(name, value))
	}
	worktreeRemoveCmd.SetContext(t.Context())
	var out bytes.Buffer
	worktreeRemoveCmd.SetOut(&out)
	worktreeRemoveCmd.SetErr(&out)
	err := runWorktreeRemove(worktreeRemoveCmd, []string{slug})
	return out.String(), err
}

// wtWorktreeRegistered reports whether `git worktree list` in main still
// names path.
func wtWorktreeRegistered(t *testing.T, main, path string) bool {
	t.Helper()
	out := wtTestGitRun(t, main, "worktree", "list", "--porcelain")
	for _, line := range strings.Split(out, "\n") {
		listed, ok := strings.CutPrefix(strings.TrimSpace(line), "worktree ")
		// git prints forward slashes on Windows; compare as the product does.
		if ok && sameWorktreePath(listed, path) {
			return true
		}
	}
	return false
}

func TestWorktreeRemoveHappyPath(t *testing.T) {
	// Revert-check: skip the worktree removal or the branch deletion and
	// a removed run would leave stale worktrees and merged branches
	// behind in the main checkout.
	main := makeWorktreeTestRepo(t)
	wt := wtAddWorktree(t, main, "task-a")
	out, err := wtRunRemove(t, main, "task-a", nil)
	require.NoError(t, err)
	require.Contains(t, out, "removed worktree task-a")
	_, statErr := os.Stat(wt)
	require.True(t, os.IsNotExist(statErr), "worktree dir must be gone")
	require.False(t, wtWorktreeRegistered(t, main, wt))
	exists, err := gitcmd.BranchExists(context.Background(), main, "task-a")
	require.NoError(t, err)
	require.False(t, exists, "merged branch must be deleted")
}

func TestWorktreeRemoveKeepBranch(t *testing.T) {
	// Revert-check: ignore --keep-branch and the branch survives flag
	// disappears — callers keeping a branch across runs lose it.
	main := makeWorktreeTestRepo(t)
	wt := wtAddWorktree(t, main, "task-a")
	out, err := wtRunRemove(t, main, "task-a",
		map[string]string{"keep-branch": "true"})
	require.NoError(t, err)
	require.Contains(t, out, "keeping branch task-a")
	_, statErr := os.Stat(wt)
	require.True(t, os.IsNotExist(statErr))
	exists, err := gitcmd.BranchExists(context.Background(), main, "task-a")
	require.NoError(t, err)
	require.True(t, exists)
}

// wtCommitInWorktree commits one file inside the worktree so its branch
// diverges (unmerged) from the default branch while the tree stays clean.
func wtCommitInWorktree(t *testing.T, wt string) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(wt, "extra.txt"), []byte("x\n"), 0o644))
	wtTestGitRun(t, wt, "add", ".")
	wtTestGitRun(t, wt, "commit", "-q", "-m", "extra")
}

func TestWorktreeRemoveUnmergedBranchKeptWithoutForce(t *testing.T) {
	// Revert-check: delete unmerged branches without --force (or fail
	// the command on git's -d refusal) and callers lose commits or get
	// spurious failures after a successful worktree removal.
	main := makeWorktreeTestRepo(t)
	wt := wtAddWorktree(t, main, "task-a")
	wtCommitInWorktree(t, wt)
	out, err := wtRunRemove(t, main, "task-a", nil)
	require.NoError(t, err)
	require.Contains(t, out, "removed worktree task-a")
	_, statErr := os.Stat(wt)
	require.True(t, os.IsNotExist(statErr))
	exists, err := gitcmd.BranchExists(context.Background(), main, "task-a")
	require.NoError(t, err)
	require.True(t, exists, "unmerged branch must be kept without --force")
}

func TestWorktreeRemoveUnmergedBranchForceDeletes(t *testing.T) {
	// Revert-check: make --force skip the branch deletion and unmerged
	// commits survive a removal the caller explicitly forced.
	main := makeWorktreeTestRepo(t)
	wt := wtAddWorktree(t, main, "task-a")
	wtCommitInWorktree(t, wt)
	_, err := wtRunRemove(t, main, "task-a", map[string]string{"force": "true"})
	require.NoError(t, err)
	exists, err := gitcmd.BranchExists(context.Background(), main, "task-a")
	require.NoError(t, err)
	require.False(t, exists, "--force must delete the unmerged branch")
}

func TestWorktreeRemoveDirtyRefusedWithoutForce(t *testing.T) {
	// Revert-check: drop the dirty-tree refusal and uncommitted changes
	// are silently destroyed by a plain removal.
	main := makeWorktreeTestRepo(t)
	wt := wtAddWorktree(t, main, "task-a")
	require.NoError(t, os.WriteFile(filepath.Join(wt, "untracked.txt"), []byte("x\n"), 0o644))
	_, err := wtRunRemove(t, main, "task-a", nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "--force")
	require.True(t, wtWorktreeRegistered(t, main, wt))
}

func TestWorktreeRemoveDirtyForceSucceeds(t *testing.T) {
	// Revert-check: make --force still honor the dirty refusal and the
	// documented escape hatch stops working.
	main := makeWorktreeTestRepo(t)
	wt := wtAddWorktree(t, main, "task-a")
	require.NoError(t, os.WriteFile(filepath.Join(wt, "untracked.txt"), []byte("x\n"), 0o644))
	_, err := wtRunRemove(t, main, "task-a", map[string]string{"force": "true"})
	require.NoError(t, err)
	_, statErr := os.Stat(wt)
	require.True(t, os.IsNotExist(statErr))
}

func TestWorktreeRemoveLiveLockInMainDataDir(t *testing.T) {
	// Revert-check: drop the live-session refusal and removal yanks the
	// worktree out from under a running session, corrupting the run.
	// The shared main store needs the BARE kill command (no --data-dir).
	main := makeWorktreeTestRepo(t)
	wtAddWorktree(t, main, "task-a")
	dataDir := filepath.Join(main, ".rush")
	lock, err := sessionlock.TryAcquireSessionLock(dataDir, "task-a")
	require.NoError(t, err)
	_, err = wtRunRemove(t, main, "task-a", nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "task-a")
	require.Contains(t, err.Error(), "rush sessions kill task-a")
	require.NotContains(t, err.Error(), "--data-dir")
	// --force must NOT bypass the live-run refusal.
	_, err = wtRunRemove(t, main, "task-a", map[string]string{"force": "true"})
	require.Error(t, err)
	require.Contains(t, err.Error(), "task-a")
	require.NoError(t, lock.Release())
	_, err = wtRunRemove(t, main, "task-a", nil)
	require.NoError(t, err)
}

func TestWorktreeRemoveLiveLockInLocalStore(t *testing.T) {
	// Revert-check: skip the worktree-local lock store probing and a
	// legacy in-worktree run is removed while it still holds its lock.
	main := makeWorktreeTestRepo(t)
	wt := wtAddWorktree(t, main, "task-a")
	dataDir := filepath.Join(wt, ".rush")
	// A real data directory ignores itself (.rush/.gitignore is "*"); without it the
	// lock files would make the worktree dirty and the final removal would refuse.
	require.NoError(t, os.MkdirAll(dataDir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, ".gitignore"), []byte("*\n"), 0o644))
	lock, err := sessionlock.TryAcquireSessionLock(dataDir, "live-one")
	require.NoError(t, err)
	_, err = wtRunRemove(t, main, "task-a", nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "live-one")
	require.NoError(t, lock.Release())
	_, err = wtRunRemove(t, main, "task-a", nil)
	require.NoError(t, err)
}

// wtListRowForSlug runs `rush worktree list` in main and returns the
// row whose SLUG is slug split into fields (a missing row fails the test).
func wtListRowForSlug(t *testing.T, main, slug string) []string {
	t.Helper()
	wtRegisterCwdFlag(t, worktreeListCmd, main)
	var out bytes.Buffer
	worktreeListCmd.SetOut(&out)
	worktreeListCmd.SetErr(&out)
	worktreeListCmd.SetContext(t.Context())
	require.NoError(t, runWorktreeList(worktreeListCmd, nil))
	for _, line := range strings.Split(out.String(), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 4 && fields[0] == slug {
			return fields
		}
	}
	t.Fatalf("worktree list output has no row for %s:\n%s", slug, out.String())
	return nil
}

// wtListSessionColumn runs `rush worktree list` in main and returns the
// SESSION field of the row whose SLUG is slug ("" is never returned: a
// missing row fails the test).
func wtListSessionColumn(t *testing.T, main, slug string) string {
	t.Helper()
	fields := wtListRowForSlug(t, main, slug)
	return fields[2]
}

// wtListKillColumnHasDataDir reports whether the KILL column of the row
// whose SLUG is slug names `rush sessions kill <slug> --data-dir
// <dataDir>` (exact absolute path).
func wtListKillColumnHasDataDir(t *testing.T, main, slug, dataDir string) bool {
	t.Helper()
	fields := wtListRowForSlug(t, main, slug)
	want := "rush sessions kill " + slug + " --data-dir " + dataDir
	// Tab cells contain spaces, so rejoin the KILL column fields.
	return strings.Contains(strings.Join(fields[3:], " "), want)
}

func TestWorktreeRemoveLiveLockInIsolatedStore(t *testing.T) {
	// Revert-check: bypass the isolated-store probing branch in
	// worktreeLiveSession (the branch guarded by locksDirExists on
	// IsolatedWorktreeStorePath) and a run using --isolated-store becomes
	// invisible: list reports "-" while the lock is held, and removal —
	// even with --force — succeeds under the live run.
	main := makeWorktreeTestRepo(t)
	slug := "task-a"
	wtAddWorktree(t, main, slug)
	isoData := IsolatedWorktreeStorePath(main, slug)
	lock, err := sessionlock.TryAcquireSessionLock(isoData, slug)
	require.NoError(t, err)
	require.Equal(t, slug, wtListSessionColumn(t, main, slug))
	require.True(t, wtListKillColumnHasDataDir(t, main, slug, isoData))
	_, err = wtRunRemove(t, main, slug, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), slug)
	// The isolated refusal must name the isolated --data-dir kill command.
	require.Contains(t, err.Error(), "rush sessions kill "+slug+" --data-dir "+isoData)
	// --force must NOT bypass the live-run refusal.
	_, err = wtRunRemove(t, main, slug, map[string]string{"force": "true"})
	require.Error(t, err)
	require.Contains(t, err.Error(), slug)
	require.NoError(t, lock.Release())
	require.Equal(t, "-", wtListSessionColumn(t, main, slug))
	_, err = wtRunRemove(t, main, slug, nil)
	require.NoError(t, err)
}

func TestWorktreeKillCommandQuotesSpacePath(t *testing.T) {
	// Revert-check: make wtQuoteDataPath return the path unquoted for
	// ALL paths (the pre-fix behavior) and the quoted assertions below
	// fail — a data path with a space is not copy/pasteable as a shell
	// command line.
	base, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	main := filepath.Join(base, "main repo")
	require.NoError(t, os.MkdirAll(main, 0o755))
	wtTestGitRun(t, main, "init", "-q")
	wtTestGitRun(t, main, "config", "user.email", "test@example.com")
	wtTestGitRun(t, main, "config", "user.name", "test")
	require.NoError(t, os.WriteFile(filepath.Join(main, "README.md"), []byte("x\n"), 0o644))
	wtTestGitRun(t, main, "add", ".")
	wtTestGitRun(t, main, "commit", "-q", "-m", "init")
	require.Contains(t, main, " ")

	slug := "task-a"
	wtAddWorktree(t, main, slug)
	isoData := IsolatedWorktreeStorePath(main, slug)
	quoted := `--data-dir "` + isoData + `"`
	lock, err := sessionlock.TryAcquireSessionLock(isoData, slug)
	require.NoError(t, err)
	defer func() { require.NoError(t, lock.Release()) }()

	// Remove refusal names the isolated kill command with the QUOTED path.
	_, err = wtRunRemove(t, main, slug, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "rush sessions kill "+slug+" "+quoted)
	// --force must NOT bypass the live-run refusal.
	_, err = wtRunRemove(t, main, slug, map[string]string{"force": "true"})
	require.Error(t, err)
	require.Contains(t, err.Error(), quoted)

	// The list KILL column carries the same quoted path.
	fields := wtListRowForSlug(t, main, slug)
	kill := strings.Join(fields[3:], " ")
	require.Contains(t, kill, "rush sessions kill "+slug+" "+quoted)
}

func TestWorktreeRemoveNoIsolatedStoreUnchanged(t *testing.T) {
	// Revert-check: isolated-store probing must not fire when no isolated
	// store exists — it must neither fail the probe nor create
	// <mainRoot>/.rush/agent-dbs as a side effect of probing.
	main := makeWorktreeTestRepo(t)
	slug := "task-a"
	wtAddWorktree(t, main, slug)
	require.Equal(t, "-", wtListSessionColumn(t, main, slug))
	_, err := wtRunRemove(t, main, slug, nil)
	require.NoError(t, err)
	_, statErr := os.Stat(filepath.Join(main, ".rush", "agent-dbs"))
	require.True(t, os.IsNotExist(statErr),
		"probing must not create the isolated store directory")
}

func TestWorktreeRemoveUnknownSlug(t *testing.T) {
	// Revert-check: remove a slug with no registered worktree (e.g. the
	// empty-plan path) and the command reports success without doing
	// anything, or fails with the wrong message.
	main := makeWorktreeTestRepo(t)
	_, err := wtRunRemove(t, main, "nope", nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "not a rush-managed worktree")
}

func TestWorktreeRemoveInvalidSlug(t *testing.T) {
	// Revert-check: skip slug validation in the remove path and a path
	// traversal slug could resolve outside the worktrees directory.
	main := makeWorktreeTestRepo(t)
	_, err := wtRunRemove(t, main, "../evil", nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "slug")
}

func TestWorktreeListOutput(t *testing.T) {
	// Revert-check: break the list containment filter and unrelated
	// linked worktrees outside worktrees/ leak into the table; break
	// the empty case and stale output hides the "no worktrees" line.
	main := makeWorktreeTestRepo(t)
	wt := wtAddWorktree(t, main, "task-a")
	defer func() {
		_, statErr := os.Stat(wt)
		require.True(t, os.IsNotExist(statErr),
			"worktree dir must be gone after removal")
	}()

	// A linked worktree OUTSIDE worktrees/ must not be listed.
	other := filepath.Join(filepath.Dir(main), "other-wt")
	wtTestGitRun(t, main, "worktree", "add", "-b", "other", other)

	wtRegisterCwdFlag(t, worktreeListCmd, main)
	var out bytes.Buffer
	worktreeListCmd.SetOut(&out)
	worktreeListCmd.SetErr(&out)
	worktreeListCmd.SetContext(t.Context())
	require.NoError(t, runWorktreeList(worktreeListCmd, nil))
	text := out.String()
	require.Contains(t, text, "task-a")
	require.Contains(t, text, "-")
	require.NotContains(t, text, filepath.Base(other))

	// After removal the list reports the empty case.
	_, err := wtRunRemove(t, main, "task-a", nil)
	require.NoError(t, err)
	var out2 bytes.Buffer
	worktreeListCmd.SetOut(&out2)
	worktreeListCmd.SetContext(t.Context())
	require.NoError(t, runWorktreeList(worktreeListCmd, nil))
	require.Contains(t, out2.String(), "no rush-managed worktrees")
}

func TestWorktreeListLiveSession(t *testing.T) {
	// Revert-check: break the SESSION column probing and an operator
	// removes a worktree believing no run is live. The shared main store
	// must show the bare kill command (no --data-dir) in the KILL column.
	main := makeWorktreeTestRepo(t)
	wtAddWorktree(t, main, "task-a")
	dataDir := filepath.Join(main, ".rush")
	lock, err := sessionlock.TryAcquireSessionLock(dataDir, "task-a")
	require.NoError(t, err)
	defer func() { require.NoError(t, lock.Release()) }()
	wtRegisterCwdFlag(t, worktreeListCmd, main)
	var out bytes.Buffer
	worktreeListCmd.SetOut(&out)
	worktreeListCmd.SetContext(t.Context())
	require.NoError(t, runWorktreeList(worktreeListCmd, nil))
	require.Contains(t, out.String(), "task-a")
	fields := wtListRowForSlug(t, main, "task-a")
	// Tab cells contain spaces, so rejoin the KILL column fields.
	kill := strings.Join(fields[3:], " ")
	require.True(t, strings.HasPrefix(kill, "rush sessions kill task-a"),
		"KILL column should name the bare kill command, got %q", kill)
	require.NotContains(t, kill, "--data-dir")
}

func TestWorktreeSlugOf(t *testing.T) {
	// Revert-check: weaken the containment check in worktreeSlugOf and
	// `rush worktree list` shows foreign worktrees as rush-managed.
	main := makeWorktreeTestRepo(t)
	wt := wtAddWorktree(t, main, "task-a")
	slug, ok := worktreeSlugOf(main, wt)
	require.True(t, ok)
	require.Equal(t, "task-a", slug)
	_, ok = worktreeSlugOf(main, filepath.Join(filepath.Dir(main), "elsewhere"))
	require.False(t, ok)
	_, ok = worktreeSlugOf(main, main)
	require.False(t, ok)
}
