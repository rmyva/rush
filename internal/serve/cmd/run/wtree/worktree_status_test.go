// Command-level tests for `rush worktree status` against real temporary
// git repositories built with the existing wtree fixtures. Each test
// names the product regression its Revert-check catches.
package wtree

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	sessionlock "github.com/PHPCraftdream/rush/internal/session/proc/sessionlock"
	"github.com/stretchr/testify/require"
)

// wtRunStatus invokes runWorktreeStatus with the given args and flags and
// returns its stdout plus the error. The package mutex serializes the
// chdir that ResolveCwd performs.
func wtRunStatus(t *testing.T, mainRoot string, args []string, flags map[string]string) (string, error) {
	t.Helper()
	wtMergeMu.Lock()
	defer wtMergeMu.Unlock()
	wtRegisterCwdFlag(t, worktreeStatusCmd, mainRoot)
	require.NoError(t, worktreeStatusCmd.Flags().Set("json", "false"))
	require.NoError(t, worktreeStatusCmd.Flags().Set("all", "false"))
	require.NoError(t, worktreeStatusCmd.Flags().Set("base", ""))
	for name, value := range flags {
		require.NoError(t, worktreeStatusCmd.Flags().Set(name, value))
	}
	worktreeStatusCmd.SetContext(t.Context())
	var out bytes.Buffer
	worktreeStatusCmd.SetOut(&out)
	worktreeStatusCmd.SetErr(&out)
	err := runWorktreeStatus(worktreeStatusCmd, args)
	return out.String(), err
}

// wtStatusRepo builds a repo with origin/main at the initial commit, an
// extra `base` branch, and the lane task-a; returns main and the lane
// path. core.autocrlf=false keeps fixtures byte-stable on Windows.
func wtStatusRepo(t *testing.T) (main, lane string) {
	t.Helper()
	main = makeWorktreeTestRepo(t)
	wtTestGitRun(t, main, "config", "core.autocrlf", "false")
	wtTestGitRun(t, main, "remote", "add", "origin", ".")
	wtTestGitRun(t, main, "update-ref", "refs/remotes/origin/main", "HEAD")
	wtTestGitRun(t, main, "branch", "base", "HEAD")
	lane = wtAddWorktree(t, main, "task-a")
	return main, lane
}

func TestWorktreeStatusCleanLane(t *testing.T) {
	t.Parallel()
	// Revert-check: break the upstream ahead/behind count (or the default
	// base rule) and the observer misreports how far a lane diverged.
	main, lane := wtStatusRepo(t)
	initial := wtTestGitRun(t, main, "rev-parse", "HEAD")
	require.NoError(t, os.WriteFile(filepath.Join(lane, "lane.txt"), []byte("lane\n"), 0o644))
	wtTestGitRun(t, lane, "add", ".")
	wtTestGitRun(t, lane, "commit", "-q", "-m", "lane work")
	wtTestGitRun(t, main, "update-ref", "refs/remotes/origin/task-a", initial)
	wtTestGitRun(t, lane, "branch", "--set-upstream-to=origin/task-a", "task-a")

	out, err := wtRunStatus(t, main, []string{"task-a"}, map[string]string{"json": "true"})
	require.NoError(t, err)
	var report worktreeStatusReport
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(out)), &report))
	require.Equal(t, "task-a", report.Slug)
	require.Equal(t, "task-a", report.Branch)
	require.False(t, report.Detached)
	require.Equal(t, filepath.Clean(lane), filepath.Clean(report.Path))
	require.Equal(t, 0, report.Modified)
	require.Equal(t, 0, report.Added)
	require.Equal(t, 0, report.Deleted)
	require.Equal(t, 0, report.Untracked)
	require.Equal(t, "origin/task-a", report.Upstream)
	require.Equal(t, 1, report.Ahead)
	require.Equal(t, 0, report.Behind)
	require.Equal(t, "origin/main", report.Base)
	require.Equal(t, 1, report.BaseAhead)
	require.Equal(t, 0, report.BaseBehind)
	require.NotNil(t, report.LastCommit)
	require.NotEmpty(t, report.LastCommit.ShortSHA)
	require.Equal(t, "lane work", report.LastCommit.Subject)
	require.False(t, report.MergeInProgress)
	require.Equal(t, []string{}, report.Conflicts)

	human, err := wtRunStatus(t, main, []string{"task-a"}, nil)
	require.NoError(t, err)
	require.Contains(t, human, "modified: 0")
	require.Contains(t, human, "merge in progress: no")
}

func TestWorktreeStatusDirtyLaneCountsEachKind(t *testing.T) {
	t.Parallel()
	// Revert-check: misclassify the porcelain XY codes and the lane
	// counts lie to the operator (e.g. a staged rename counted as both
	// sides of the pair).
	main, lane := wtStatusRepo(t)
	require.NoError(t, os.WriteFile(filepath.Join(lane, "README.md"), []byte("changed\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(lane, "gone.txt"), []byte("g\n"), 0o644))
	wtTestGitRun(t, lane, "add", "gone.txt")
	wtTestGitRun(t, lane, "commit", "-q", "-m", "add gone")
	wtTestGitRun(t, lane, "rm", "-q", "gone.txt")
	require.NoError(t, os.WriteFile(filepath.Join(lane, "added.txt"), []byte("a\n"), 0o644))
	wtTestGitRun(t, lane, "add", "added.txt")
	require.NoError(t, os.WriteFile(filepath.Join(lane, "untracked.txt"), []byte("u\n"), 0o644))

	out, err := wtRunStatus(t, main, []string{"task-a"}, map[string]string{"json": "true"})
	require.NoError(t, err)
	var report worktreeStatusReport
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(out)), &report))
	require.Equal(t, 1, report.Modified)
	require.Equal(t, 1, report.Added)
	require.Equal(t, 1, report.Deleted)
	require.Equal(t, 1, report.Untracked)
}

func TestWorktreeStatusAheadBehind(t *testing.T) {
	t.Parallel()
	// Revert-check: swap the left/right order of rev-list --count and
	// ahead/behind point the wrong way; drop the explicit --base
	// resolution and the lane cannot be compared against a chosen ref.
	main, lane := wtStatusRepo(t)
	mainBranch := wtTestGitRun(t, main, "rev-parse", "--abbrev-ref", "HEAD")
	require.NoError(t, os.WriteFile(filepath.Join(lane, "c1.txt"), []byte("1\n"), 0o644))
	wtTestGitRun(t, lane, "add", ".")
	wtTestGitRun(t, lane, "commit", "-q", "-m", "c1")
	require.NoError(t, os.WriteFile(filepath.Join(lane, "c2.txt"), []byte("2\n"), 0o644))
	wtTestGitRun(t, lane, "add", ".")
	wtTestGitRun(t, lane, "commit", "-q", "-m", "c2")
	require.NoError(t, os.WriteFile(filepath.Join(main, "m1.txt"), []byte("m\n"), 0o644))
	wtTestGitRun(t, main, "add", ".")
	wtTestGitRun(t, main, "commit", "-q", "-m", "m1")
	wtTestGitRun(t, main, "update-ref", "refs/remotes/origin/task-a", "HEAD")
	wtTestGitRun(t, lane, "branch", "--set-upstream-to=origin/task-a", "task-a")

	out, err := wtRunStatus(t, main, []string{"task-a"},
		map[string]string{"json": "true", "base": mainBranch})
	require.NoError(t, err)
	var report worktreeStatusReport
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(out)), &report))
	require.Equal(t, 2, report.Ahead)
	require.Equal(t, 1, report.Behind)
	require.Equal(t, mainBranch, report.Base)
	require.Equal(t, 2, report.BaseAhead)
	require.Equal(t, 1, report.BaseBehind)

	// No base resolvable: base omitted entirely.
	plain := makeWorktreeTestRepo(t)
	wtTestGitRun(t, plain, "config", "core.autocrlf", "false")
	plainLane := wtAddWorktree(t, plain, "task-a")
	_ = plainLane
	out2, err := wtRunStatus(t, plain, []string{"task-a"}, map[string]string{"json": "true"})
	require.NoError(t, err)
	var report2 worktreeStatusReport
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(out2)), &report2))
	require.Equal(t, "", report2.Base)
	require.Equal(t, 0, report2.BaseAhead)
	require.Equal(t, 0, report2.BaseBehind)
}

func TestWorktreeStatusMergeInProgressConflict(t *testing.T) {
	t.Parallel()
	// Revert-check: miss the MERGE_HEAD probe or the unmerged-path
	// mapping and a conflicted lane reports merge in progress: no /
	// conflicts: none while the operator is mid-merge.
	main, lane := wtStatusRepo(t)
	mainBranch := wtTestGitRun(t, main, "rev-parse", "--abbrev-ref", "HEAD")
	require.NoError(t, os.WriteFile(filepath.Join(main, "shared.txt"), []byte("main line\n"), 0o644))
	wtTestGitRun(t, main, "add", ".")
	wtTestGitRun(t, main, "commit", "-q", "-m", "main edit")
	require.NoError(t, os.WriteFile(filepath.Join(lane, "shared.txt"), []byte("lane line\n"), 0o644))
	wtTestGitRun(t, lane, "add", ".")
	wtTestGitRun(t, lane, "commit", "-q", "-m", "lane edit")

	merge := platform.Command(t.Context(), "git", "merge", mainBranch)
	merge.Dir = lane
	_, err := merge.CombinedOutput()
	require.Error(t, err, "the conflicting merge must fail")

	out, err := wtRunStatus(t, main, []string{"task-a"}, map[string]string{"json": "true"})
	require.NoError(t, err)
	var report worktreeStatusReport
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(out)), &report))
	require.True(t, report.MergeInProgress)
	require.Equal(t, []string{"shared.txt"}, report.Conflicts)

	human, err := wtRunStatus(t, main, []string{"task-a"}, nil)
	require.NoError(t, err)
	require.Contains(t, human, "merge in progress: yes")
	require.Contains(t, human, "shared.txt")
}

func TestWorktreeStatusAllTwoLanes(t *testing.T) {
	t.Parallel()
	// Revert-check: break the --all row assembly or the live-session
	// cells and the fleet view loses a lane or shows a dead session.
	main, laneA := wtStatusRepo(t)
	laneB := wtAddWorktree(t, main, "task-b")
	require.NoError(t, os.WriteFile(filepath.Join(laneB, "dirty.txt"), []byte("d\n"), 0o644))
	require.NoError(t, os.MkdirAll(filepath.Join(main, ".rush"), 0o755))
	wtSeedSession(t, filepath.Join(main, ".rush"), "sess-b", laneB)
	lock, err := sessionlock.TryAcquireSessionLock(filepath.Join(main, ".rush"), "sess-b")
	require.NoError(t, err)
	t.Cleanup(func() { _ = lock.Release() })
	_ = laneA

	out, err := wtRunStatus(t, main, nil, map[string]string{"all": "true", "json": "true"})
	require.NoError(t, err)
	var rows []worktreeStatusAllRow
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(out)), &rows))
	require.Len(t, rows, 2)
	bySlug := map[string]worktreeStatusAllRow{}
	for _, row := range rows {
		bySlug[row.Slug] = row
	}
	require.Equal(t, "", bySlug["task-a"].Session)
	require.Equal(t, "", bySlug["task-a"].Kill)
	require.Equal(t, 0, bySlug["task-a"].Untracked)
	require.Equal(t, "sess-b", bySlug["task-b"].Session)
	require.Contains(t, bySlug["task-b"].Kill, "rush sessions kill sess-b")
	require.Equal(t, 1, bySlug["task-b"].Untracked)

	human, err := wtRunStatus(t, main, nil, map[string]string{"all": "true"})
	require.NoError(t, err)
	require.Contains(t, human, "SLUG")
	require.Contains(t, human, "BRANCH")
	require.Contains(t, human, "SESSION")
	require.Contains(t, human, "KILL")
	require.Contains(t, human, "sess-b")
}

func TestWorktreeStatusAllKeepsReadableLanes(t *testing.T) {
	t.Parallel()
	// Revert-check: return the first lane's error and one deleted worktree
	// directory hides every other lane.
	main := makeWorktreeTestRepo(t)
	out, err := wtRunStatus(t, main, nil, map[string]string{"all": "true", "json": "true"})
	require.NoError(t, err)
	require.Equal(t, "[]", strings.TrimSpace(out), "no worktrees is an empty JSON array")

	gone := wtAddWorktree(t, main, "task-a")
	wtAddWorktree(t, main, "task-b")
	require.NoError(t, os.RemoveAll(gone))
	out, err = wtRunStatus(t, main, nil, map[string]string{"all": "true", "json": "true"})
	require.NoError(t, err)
	var rows []worktreeStatusAllRow
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(out)), &rows))
	require.Len(t, rows, 2)
	require.Equal(t, "task-a", rows[0].Slug)
	require.NotEmpty(t, rows[0].Error)
	require.Equal(t, "task-b", rows[1].Slug)
	require.Empty(t, rows[1].Error)
	require.NotNil(t, rows[1].LastCommit)
}

func TestWorktreeStatusDoesNotModifyIndex(t *testing.T) {
	// Revert-check: removing GIT_OPTIONAL_LOCKS=0 or --no-optional-locks
	// from gitReadOnly makes a stat-refreshing `git status` rewrite the
	// index, and this test's byte+mtime equality below fails. The
	// ambient process env carries GIT_OPTIONAL_LOCKS=0 in this
	// environment, so the test blanks it explicitly (non-parallel
	// because t.Setenv-style env mutation is not parallel-safe) and
	// relies on gitReadOnly appending it itself.
	prevLocks, hadLocks := os.LookupEnv("GIT_OPTIONAL_LOCKS")
	require.NoError(t, os.Unsetenv("GIT_OPTIONAL_LOCKS"))
	t.Cleanup(func() {
		if hadLocks {
			_ = os.Setenv("GIT_OPTIONAL_LOCKS", prevLocks)
		} else {
			_ = os.Unsetenv("GIT_OPTIONAL_LOCKS")
		}
	})
	main, lane := wtStatusRepo(t)
	wtTestGitRun(t, lane, "add", ".")
	require.NoError(t, os.WriteFile(filepath.Join(lane, "lane.txt"), []byte("lane\n"), 0o644))
	wtTestGitRun(t, lane, "add", ".")
	wtTestGitRun(t, lane, "commit", "-q", "-m", "lane work")
	past := time.Now().Add(-24 * time.Hour)
	require.NoError(t, os.Chtimes(filepath.Join(lane, "README.md"), past, past))
	indexPath := filepath.Join(main, ".git", "worktrees", "task-a", "index")
	beforeBytes, err := os.ReadFile(indexPath)
	require.NoError(t, err, "the linked worktree's index must exist")
	beforeStat, err := os.Stat(indexPath)
	require.NoError(t, err)

	_, err = wtRunStatus(t, main, []string{"task-a"}, map[string]string{"json": "true"})
	require.NoError(t, err)
	_, err = wtRunStatus(t, main, nil, map[string]string{"all": "true"})
	require.NoError(t, err)

	afterBytes, err := os.ReadFile(indexPath)
	require.NoError(t, err)
	require.Equal(t, beforeBytes, afterBytes, "index bytes changed")
	afterStat, err := os.Stat(indexPath)
	require.NoError(t, err)
	require.True(t, beforeStat.ModTime().Equal(afterStat.ModTime()),
		"git status must not touch the index (mtime changed)")
}

func TestWorktreeStatusUnknownSlug(t *testing.T) {
	t.Parallel()
	// Revert-check: a bespoke refusal (typed exit code or different
	// wording) would drift from the exec/merge refusal contract.
	main, _ := wtStatusRepo(t)
	_, err := wtRunStatus(t, main, []string{"nope"}, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), `unknown worktree slug "nope"`)
	require.Contains(t, err.Error(), "known rush-managed worktrees: task-a")
	_, typed := err.(interface{ ExitCode() int })
	require.False(t, typed, "the refusal must be a plain error (exit 1 like exec/merge)")
}
