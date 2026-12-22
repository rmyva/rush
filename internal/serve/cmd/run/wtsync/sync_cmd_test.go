// Integration tests for `rush worktree sync`: clean merges and the JSON
// contract, up_to_date runs, conflict aborts and --keep-conflicts,
// after_sync hooks, --fetch against a local bare remote, every refusal,
// and the help/flags contract.
package wtsync

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	sessionlock "github.com/PHPCraftdream/rush/internal/session/proc/sessionlock"
	"github.com/stretchr/testify/require"
)

// decodeOneSyncJSON decodes exactly one JSON document from stdout and
// requires that a second Decode hits io.EOF.
func decodeOneSyncJSON(t *testing.T, stdout string) SyncReport {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(stdout))
	var report SyncReport
	require.NoError(t, dec.Decode(&report), "stdout was:\n%s", stdout)
	var extra map[string]any
	require.ErrorIs(t, dec.Decode(&extra), io.EOF,
		"stdout carried more than one JSON document:\n%s", stdout)
	return report
}

// syncWriteFile writes content to path, creating parent directories and
// failing the test on error.
func syncWriteFile(t *testing.T, path, content string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
}

// syncMainAheadRepo returns a fresh repo and a task-a lane where main
// has advanced with a committed main.txt.
func syncMainAheadRepo(t *testing.T) (main, lane string) {
	t.Helper()
	main = makeSyncTestRepo(t)
	lane = addSyncWorktree(t, main, "task-a")
	syncWriteFile(t, filepath.Join(main, "main.txt"), "main\n")
	syncGit(t, main, "add", "main.txt")
	syncGit(t, main, "commit", "-q", "-m", "add main.txt")
	// A lane commit keeps the later merge a real two-parent merge
	// instead of a fast-forward.
	syncWriteFile(t, filepath.Join(lane, "lane.txt"), "lane\n")
	syncGit(t, lane, "add", "lane.txt")
	syncGit(t, lane, "commit", "-q", "-m", "lane work")
	return main, lane
}

// syncContentConflictRepo returns a fresh repo and task-a lane where
// both sides committed a divergent edit of shared.txt: the merge of main
// into the lane is guaranteed to conflict.
func syncContentConflictRepo(t *testing.T) (main, lane string) {
	t.Helper()
	main = makeSyncTestRepo(t)
	lane = addSyncWorktree(t, main, "task-a")
	syncWriteFile(t, filepath.Join(main, "shared.txt"), "main line\n")
	syncGit(t, main, "commit", "-qam", "main edit")
	syncWriteFile(t, filepath.Join(lane, "shared.txt"), "lane line\n")
	syncGit(t, lane, "commit", "-qam", "lane edit")
	return main, lane
}

// syncHeadParents returns the commit ids in `git rev-list --parents`
// output for HEAD in lane; a merge commit yields three entries.
func syncHeadParents(t *testing.T, lane string) []string {
	t.Helper()
	return strings.Fields(syncGit(t, lane, "rev-list", "--parents", "-n", "1", "HEAD"))
}

// syncAssertClean requires an empty `git status --porcelain` in dir.
func syncAssertClean(t *testing.T, dir string) {
	t.Helper()
	require.Empty(t, syncGit(t, dir, "status", "--porcelain"))
}

// syncDebugHook builds one after_sync hook entry whose cmd is the test
// binary's debug mode writing marker.
func syncDebugHook(marker string) map[string]any {
	return map[string]any{
		"cmd":   []string{os.Args[0], "-test.run=^TestSyncStrategyHelper$", "--", "debug", marker},
		"paths": []string{marker},
	}
}

// syncHookConfig marshals a project rush.json body carrying the given
// options.worktree hook entries, so executable paths are JSON-escaped.
func syncHookConfig(t *testing.T, hooks map[string]any) string {
	t.Helper()
	data, err := json.Marshal(map[string]any{
		"options": map[string]any{"worktree": hooks},
	})
	require.NoError(t, err)
	return string(data)
}

func TestSyncCleanMergeAndJSONContract(t *testing.T) {
	t.Run("text", func(t *testing.T) {
		main, lane := syncMainAheadRepo(t)
		mainBefore := syncGit(t, main, "rev-parse", "refs/heads/main")
		stdout, _, err := runSync(t, main, "task-a", syncCall{From: "main", FromSet: true})
		require.NoError(t, err)
		require.Contains(t, stdout, "merged main into task-a")
		require.Contains(t, stdout, "merge commit")
		require.Contains(t, stdout, "main.txt")
		syncAssertClean(t, lane)
		parents := syncHeadParents(t, lane)
		require.Len(t, parents, 3)
		head := syncGit(t, lane, "rev-parse", "HEAD")
		require.Equal(t, head, parents[0])
		require.Contains(t, syncGit(t, lane, "log", "-1", "--pretty=%s"),
			"Merge branch 'main' into task-a")
		require.Equal(t, mainBefore, syncGit(t, main, "rev-parse", "refs/heads/main"))
	})

	t.Run("json", func(t *testing.T) {
		main, lane := syncMainAheadRepo(t)
		stdout, _, err := runSync(t, main, "task-a",
			syncCall{From: "main", FromSet: true, JSON: true})
		require.NoError(t, err)
		report := decodeOneSyncJSON(t, stdout)
		require.Equal(t, "task-a", report.Slug)
		require.Equal(t, "task-a", report.LaneBranch)
		require.Equal(t, "main", report.From)
		require.Equal(t, "merged", report.Result)
		require.Equal(t, syncGit(t, lane, "rev-parse", "HEAD"), report.MergeCommit)
		require.Equal(t, []SyncFile{{Path: "main.txt", Status: "A"}}, report.Files)
		require.Equal(t, []SyncConflict{}, report.Conflicts)
		syncAssertClean(t, lane)
	})
}

func TestSyncUpToDate(t *testing.T) {
	// main must already be an ancestor of the lane: the lane branches
	// from the advanced main and then adds its own commit.
	main := makeSyncTestRepo(t)
	syncWriteFile(t, filepath.Join(main, "main.txt"), "main\n")
	syncGit(t, main, "add", "main.txt")
	syncGit(t, main, "commit", "-q", "-m", "add main.txt")
	lane := addSyncWorktree(t, main, "task-a")
	syncWriteFile(t, filepath.Join(lane, "lane.txt"), "lane\n")
	syncGit(t, lane, "add", "lane.txt")
	syncGit(t, lane, "commit", "-q", "-m", "lane work")
	writeSyncProjectConfig(t, main, syncHookConfig(t, map[string]any{
		"after_sync": []any{syncDebugHook("hook-marker.txt")},
	}))
	marker := filepath.Join(lane, "hook-marker.txt")

	before := syncFingerprint(t, lane)
	stdout, _, err := runSync(t, main, "task-a", syncCall{From: "main", FromSet: true})
	require.NoError(t, err)
	require.Contains(t, stdout, "up to date")
	require.Equal(t, before, syncFingerprint(t, lane))
	_, statErr := os.Stat(marker)
	require.True(t, os.IsNotExist(statErr), "hook ran on an up_to_date sync")

	t.Run("json", func(t *testing.T) {
		stdout, _, err := runSync(t, main, "task-a",
			syncCall{From: "main", FromSet: true, JSON: true})
		require.NoError(t, err)
		report := decodeOneSyncJSON(t, stdout)
		require.Equal(t, "up_to_date", report.Result)
		require.Equal(t, "", report.MergeCommit)
		require.Equal(t, []SyncFile{}, report.Files)
		require.Equal(t, []SyncConflict{}, report.Conflicts)
		require.Equal(t, before, syncFingerprint(t, lane))
		_, statErr = os.Stat(marker)
		require.True(t, os.IsNotExist(statErr), "hook ran on an up_to_date sync")
	})
}

func TestSyncConflictAbortsAndRestores(t *testing.T) {
	t.Run("text", func(t *testing.T) {
		main, lane := syncContentConflictRepo(t)
		before := syncFingerprint(t, lane)
		stdout, _, err := runSync(t, main, "task-a", syncCall{From: "main", FromSet: true})
		var conflictErr *SyncConflictError
		require.ErrorAs(t, err, &conflictErr)
		require.Equal(t, 66, conflictErr.ExitCode())
		require.Contains(t, stdout, "merge of main into task-a conflicted")
		require.Contains(t, stdout, "shared.txt")
		require.Contains(t, stdout, "content")
		require.Contains(t, stdout, "restored")
		require.Equal(t, before, syncFingerprint(t, lane))
		syncAssertClean(t, lane)
	})

	t.Run("json", func(t *testing.T) {
		main, lane := syncContentConflictRepo(t)
		before := syncFingerprint(t, lane)
		stdout, _, err := runSync(t, main, "task-a",
			syncCall{From: "main", FromSet: true, JSON: true})
		var conflictErr *SyncConflictError
		require.ErrorAs(t, err, &conflictErr)
		require.Equal(t, 66, conflictErr.ExitCode())
		report := decodeOneSyncJSON(t, stdout)
		require.Equal(t, "conflict", report.Result)
		require.Equal(t, "", report.MergeCommit)
		require.Equal(t, []SyncFile{}, report.Files)
		require.Equal(t, []SyncConflict{{Path: "shared.txt", Kind: "content"}},
			report.Conflicts)
		require.Equal(t, before, syncFingerprint(t, lane))
	})
}

func TestSyncConflictKindsJSON(t *testing.T) {
	main := makeSyncTestRepo(t)
	syncWriteFile(t, filepath.Join(main, "gone.txt"), "base\n")
	syncGit(t, main, "add", "gone.txt")
	syncGit(t, main, "commit", "-q", "-m", "add gone.txt")
	lane := addSyncWorktree(t, main, "task-a")
	syncWriteFile(t, filepath.Join(main, "shared.txt"), "main line\n")
	require.NoError(t, os.Remove(filepath.Join(main, "gone.txt")))
	syncWriteFile(t, filepath.Join(main, "new.txt"), "main-new\n")
	syncGit(t, main, "add", "-A")
	syncGit(t, main, "commit", "-q", "-m", "main changes")
	syncWriteFile(t, filepath.Join(lane, "shared.txt"), "lane line\n")
	syncWriteFile(t, filepath.Join(lane, "gone.txt"), "lane edit\n")
	syncWriteFile(t, filepath.Join(lane, "new.txt"), "lane-new\n")
	syncGit(t, lane, "add", "-A")
	syncGit(t, lane, "commit", "-q", "-m", "lane changes")

	before := syncFingerprint(t, lane)
	stdout, _, err := runSync(t, main, "task-a",
		syncCall{From: "main", FromSet: true, JSON: true})
	var conflictErr *SyncConflictError
	require.ErrorAs(t, err, &conflictErr)
	require.Equal(t, 66, conflictErr.ExitCode())
	report := decodeOneSyncJSON(t, stdout)
	require.ElementsMatch(t, []SyncConflict{
		{Path: "shared.txt", Kind: "content"},
		{Path: "gone.txt", Kind: "delete-modify"},
		{Path: "new.txt", Kind: "add-add"},
	}, report.Conflicts)
	require.Equal(t, before, syncFingerprint(t, lane))
}

func TestSyncKeepConflicts(t *testing.T) {
	t.Run("text", func(t *testing.T) {
		main, lane := syncContentConflictRepo(t)
		before := syncFingerprint(t, lane)
		stdout, _, err := runSync(t, main, "task-a",
			syncCall{From: "main", FromSet: true, KeepConflicts: true})
		require.NoError(t, err)
		require.Contains(t, stdout, "left in place")
		require.Contains(t, stdout, "git merge --abort")
		require.Contains(t, stdout, lane)
		require.Contains(t, stdout, "shared.txt")
		require.Contains(t, syncGit(t, lane, "status", "--porcelain"), "UU shared.txt")
		syncGit(t, lane, "rev-parse", "-q", "--verify", "MERGE_HEAD")
		_, abortErr := syncGitOut(t, lane, "merge", "--abort")
		require.NoError(t, abortErr)
		require.Equal(t, before, syncFingerprint(t, lane))
	})

	t.Run("json", func(t *testing.T) {
		main, lane := syncContentConflictRepo(t)
		before := syncFingerprint(t, lane)
		stdout, stderr, err := runSync(t, main, "task-a",
			syncCall{From: "main", FromSet: true, KeepConflicts: true, JSON: true})
		require.NoError(t, err)
		report := decodeOneSyncJSON(t, stdout)
		require.Equal(t, "conflict", report.Result)
		require.Equal(t, []SyncConflict{{Path: "shared.txt", Kind: "content"}},
			report.Conflicts)
		require.Contains(t, stderr, "git merge --abort")
		require.Contains(t, stderr, lane)
		_, abortErr := syncGitOut(t, lane, "merge", "--abort")
		require.NoError(t, abortErr)
		require.Equal(t, before, syncFingerprint(t, lane))
	})
}

func TestSyncAfterSyncHooks(t *testing.T) {
	t.Run("success amends markers into the merge commit", func(t *testing.T) {
		main, lane := syncMainAheadRepo(t)
		writeSyncProjectConfig(t, main, syncHookConfig(t, map[string]any{
			"after_sync":    []any{syncDebugHook("hook-marker.txt")},
			"before_commit": []any{syncDebugHook("before-marker.txt")},
		}))
		stdout, _, err := runSync(t, main, "task-a", syncCall{From: "main", FromSet: true})
		require.NoError(t, err)
		require.Equal(t, "ran\n", readSyncFile(t, filepath.Join(lane, "hook-marker.txt")))
		_, statErr := os.Stat(filepath.Join(lane, "before-marker.txt"))
		require.True(t, os.IsNotExist(statErr), "before_commit hook ran in sync")
		syncAssertClean(t, lane)
		require.Equal(t, "ran", syncGit(t, lane, "show", "HEAD:hook-marker.txt"))
		require.Len(t, syncHeadParents(t, lane), 3)
		head := syncGit(t, lane, "rev-parse", "HEAD")
		require.Contains(t, stdout, "merged")
		require.Contains(t, stdout, head)
	})

	t.Run("hook failure fails the sync", func(t *testing.T) {
		main, lane := syncMainAheadRepo(t)
		writeSyncProjectConfig(t, main, syncHookConfig(t, map[string]any{
			"after_sync": []any{map[string]any{
				"cmd":   []string{os.Args[0], "-test.run=^TestSyncStrategyHelper$", "--", "fail"},
				"paths": []string{},
			}},
		}))
		_, _, err := runSync(t, main, "task-a", syncCall{From: "main", FromSet: true})
		require.Error(t, err)
		require.Contains(t, err.Error(), "options.worktree.after_sync[0].cmd")
		require.Len(t, syncHeadParents(t, lane), 3)
	})

	t.Run("json stdout stays clean with hook output", func(t *testing.T) {
		main, _ := syncMainAheadRepo(t)
		writeSyncProjectConfig(t, main, syncHookConfig(t, map[string]any{
			"after_sync": []any{map[string]any{
				"cmd":   []string{"git", "rev-parse", "--is-inside-work-tree"},
				"paths": []string{},
			}},
		}))
		stdout, stderr, err := runSync(t, main, "task-a",
			syncCall{From: "main", FromSet: true, JSON: true})
		require.NoError(t, err)
		decodeOneSyncJSON(t, stdout)
		require.Contains(t, stderr, "true")
	})
}

func TestSyncFetchAgainstBareRemote(t *testing.T) {
	main := makeSyncTestRepo(t)
	base, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	bare := filepath.ToSlash(filepath.Join(base, "origin.git"))
	require.NoError(t, os.MkdirAll(filepath.FromSlash(bare), 0o755))
	syncGit(t, filepath.FromSlash(bare), "init", "--bare", "-q")
	syncGit(t, main, "remote", "add", "origin", bare)
	syncGit(t, main, "push", "-q", "origin", "main")
	syncGit(t, main, "fetch", "-q", "origin")
	lane := addSyncWorktree(t, main, "task-a")
	stale := syncGit(t, main, "rev-parse", "refs/remotes/origin/main")
	syncGit(t, main, "checkout", "-q", "-b", "tmp-adv", "origin/main")
	syncWriteFile(t, filepath.Join(main, "adv.txt"), "advanced\n")
	syncGit(t, main, "add", "adv.txt")
	syncGit(t, main, "commit", "-q", "-m", "advance remote")
	newSha := syncGit(t, main, "rev-parse", "HEAD")
	syncGit(t, main, "tag", "v1-remote")
	syncGit(t, main, "push", "-q", "origin", "tmp-adv:main")
	syncGit(t, main, "push", "-q", "origin", "refs/tags/v1-remote")
	syncGit(t, main, "update-ref", "refs/remotes/origin/main", stale)
	syncGit(t, main, "checkout", "-q", "main")
	syncGit(t, main, "branch", "-q", "-D", "tmp-adv")
	syncGit(t, main, "tag", "-d", "v1-remote")
	require.Equal(t, stale, syncGit(t, main, "rev-parse", "refs/remotes/origin/main"))
	require.NotEqual(t, stale, newSha)

	t.Run("control without fetch is up to date", func(t *testing.T) {
		stdout, _, err := runSync(t, main, "task-a",
			syncCall{From: "origin/main", FromSet: true})
		require.NoError(t, err)
		require.Contains(t, stdout, "up to date")
		_, statErr := os.Stat(filepath.Join(lane, "adv.txt"))
		require.True(t, os.IsNotExist(statErr))
	})

	t.Run("fetch merges the advanced remote main", func(t *testing.T) {
		stdout, _, err := runSync(t, main, "task-a",
			syncCall{From: "origin/main", FromSet: true, Fetch: true})
		require.NoError(t, err)
		require.Contains(t, stdout, "merged origin/main into task-a")
		_, statErr := os.Stat(filepath.Join(lane, "adv.txt"))
		require.NoError(t, statErr)
		syncAssertClean(t, lane)
		syncGit(t, lane, "merge-base", "--is-ancestor", newSha, "HEAD")
		require.Equal(t, newSha,
			syncGit(t, main, "rev-parse", "refs/remotes/origin/main"))
		require.NotContains(t, syncGit(t, main, "tag", "--list"), "v1-remote")
	})
}

func TestSyncFetchFailureRefuses(t *testing.T) {
	main := makeSyncTestRepo(t)
	lane := addSyncWorktree(t, main, "task-a")
	syncGit(t, main, "remote", "add", "broken",
		filepath.ToSlash(filepath.Join(main, "does-not-exist.git")))
	laneBefore := syncFingerprint(t, lane)
	mainBefore := syncFingerprint(t, main)
	stdout, _, err := runSync(t, main, "task-a",
		syncCall{From: "broken/main", FromSet: true, Fetch: true})
	require.Error(t, err)
	require.Contains(t, err.Error(), "could not fetch ref main from remote broken")
	require.Equal(t, laneBefore, syncFingerprint(t, lane))
	require.Equal(t, mainBefore, syncFingerprint(t, main))
	require.Empty(t, stdout)
}

func TestSyncRefusals(t *testing.T) {
	t.Run("unknown slug", func(t *testing.T) {
		main := makeSyncTestRepo(t)
		addSyncWorktree(t, main, "task-a")
		_, _, err := runSync(t, main, "nope", syncCall{From: "main", FromSet: true})
		require.Error(t, err)
		require.Contains(t, err.Error(), "nope is not a rush-managed worktree")
	})

	t.Run("invalid slug", func(t *testing.T) {
		main := makeSyncTestRepo(t)
		addSyncWorktree(t, main, "task-a")
		_, _, err := runSync(t, main, "Bad", syncCall{From: "main", FromSet: true})
		require.Error(t, err)
		require.Contains(t, err.Error(), "worktree slug")
	})

	t.Run("detached worktree", func(t *testing.T) {
		main := makeSyncTestRepo(t)
		syncGit(t, main, "worktree", "add", "--detach",
			filepath.Join(main, WorktreeDirName, "task-a"))
		_, _, err := runSync(t, main, "task-a", syncCall{From: "main", FromSet: true})
		require.Error(t, err)
		require.Contains(t, err.Error(), "detached")
	})

	t.Run("dirty lane", func(t *testing.T) {
		main, lane := syncContentConflictRepo(t)
		syncWriteFile(t, filepath.Join(lane, "shared.txt"), "dirty\n")
		_, _, err := runSync(t, main, "task-a", syncCall{From: "main", FromSet: true})
		require.Error(t, err)
		require.Contains(t, err.Error(), "uncommitted or untracked changes")
	})

	t.Run("untracked lane file", func(t *testing.T) {
		main, lane := syncContentConflictRepo(t)
		syncWriteFile(t, filepath.Join(lane, "untracked.txt"), "untracked\n")
		_, _, err := runSync(t, main, "task-a", syncCall{From: "main", FromSet: true})
		require.Error(t, err)
		require.Contains(t, err.Error(), "uncommitted or untracked changes")
	})

	t.Run("merge in progress", func(t *testing.T) {
		main, lane := syncContentConflictRepo(t)
		_, mergeErr := syncGitOut(t, lane, "merge", "main")
		require.Error(t, mergeErr)
		syncGit(t, lane, "rev-parse", "-q", "--verify", "MERGE_HEAD")
		before := syncFingerprint(t, lane)
		_, _, err := runSync(t, main, "task-a", syncCall{From: "main", FromSet: true})
		require.Error(t, err)
		require.Contains(t, err.Error(), "merge in progress")
		require.Equal(t, before, syncFingerprint(t, lane))
	})

	t.Run("live session lock", func(t *testing.T) {
		main := makeSyncTestRepo(t)
		lane := addSyncWorktree(t, main, "task-a")
		lock, lockErr := sessionlock.TryAcquireSessionLock(
			filepath.Join(main, ".rush"), "task-a")
		require.NoError(t, lockErr)
		defer func() { require.NoError(t, lock.Release()) }()
		laneBefore := syncFingerprint(t, lane)
		mainBefore := syncFingerprint(t, main)
		_, _, err := runSync(t, main, "task-a", syncCall{From: "main", FromSet: true})
		require.Error(t, err)
		require.Contains(t, err.Error(), "has a live run")
		require.Contains(t, err.Error(), "session lock")
		require.Contains(t, err.Error(), "rush sessions kill")
		require.Equal(t, laneBefore, syncFingerprint(t, lane))
		require.Equal(t, mainBefore, syncFingerprint(t, main))
	})

	t.Run("force bypasses only the live lock", func(t *testing.T) {
		main, lane := syncMainAheadRepo(t)
		lock, lockErr := sessionlock.TryAcquireSessionLock(
			filepath.Join(main, ".rush"), "task-a")
		require.NoError(t, lockErr)
		defer func() { require.NoError(t, lock.Release()) }()
		stdout, _, err := runSync(t, main, "task-a",
			syncCall{From: "main", FromSet: true, Force: true})
		require.NoError(t, err)
		require.Contains(t, stdout, "merged main into task-a")
		syncAssertClean(t, lane)
		require.Len(t, syncHeadParents(t, lane), 3)
	})

	for _, tc := range []struct {
		name     string
		flag     string
		contains string
	}{
		{"unknown strategy", "shared.txt=bogus", "unknown strategy"},
		{"cmd strategy flag", "shared.txt=cmd", "only available from .rush/sync.toml"},
		{"missing equals", "noequals", "expected <glob>=<strategy>"},
	} {
		t.Run("invalid strategy flag "+tc.name, func(t *testing.T) {
			main, lane := syncContentConflictRepo(t)
			before := syncFingerprint(t, lane)
			_, _, err := runSync(t, main, "task-a",
				syncCall{From: "main", FromSet: true, Strategies: []string{tc.flag}})
			require.Error(t, err)
			var conflictErr *SyncConflictError
			require.NotErrorAs(t, err, &conflictErr)
			require.Contains(t, err.Error(), tc.contains)
			require.Equal(t, before, syncFingerprint(t, lane))
		})
	}

	t.Run("malformed sync.toml", func(t *testing.T) {
		main, lane := syncContentConflictRepo(t)
		writeSyncTOML(t, main, "[bad]\nx = 1\n")
		before := syncFingerprint(t, lane)
		_, _, err := runSync(t, main, "task-a", syncCall{From: "main", FromSet: true})
		require.Error(t, err)
		require.Contains(t, err.Error(), "unsupported table")
		require.Equal(t, before, syncFingerprint(t, lane))
	})

	t.Run("unresolvable explicit from", func(t *testing.T) {
		main, lane := syncContentConflictRepo(t)
		before := syncFingerprint(t, lane)
		_, _, err := runSync(t, main, "task-a",
			syncCall{From: "ghost-ref", FromSet: true})
		require.Error(t, err)
		require.Contains(t, err.Error(), "does not resolve to a commit")
		require.Equal(t, before, syncFingerprint(t, lane))
	})

	t.Run("unresolvable default_base", func(t *testing.T) {
		main, lane := syncContentConflictRepo(t)
		writeSyncProjectConfig(t, main,
			`{"options":{"worktree":{"default_base":"ghost"}}}`)
		before := syncFingerprint(t, lane)
		_, _, err := runSync(t, main, "task-a", syncCall{})
		require.Error(t, err)
		require.Contains(t, err.Error(), "options.worktree.default_base")
		require.Equal(t, before, syncFingerprint(t, lane))
	})

	t.Run("no from and no origin main", func(t *testing.T) {
		main, lane := syncContentConflictRepo(t)
		before := syncFingerprint(t, lane)
		_, _, err := runSync(t, main, "task-a", syncCall{})
		require.Error(t, err)
		require.Contains(t, err.Error(), "options.worktree.default_base")
		require.Contains(t, err.Error(), "origin/main")
		require.Equal(t, before, syncFingerprint(t, lane))
	})

	t.Run("invalid hook config", func(t *testing.T) {
		main, lane := syncContentConflictRepo(t)
		writeSyncProjectConfig(t, main, syncHookConfig(t, map[string]any{
			"after_sync": []any{map[string]any{
				"cmd":   []string{},
				"paths": []string{"x.txt"},
			}},
		}))
		before := syncFingerprint(t, lane)
		_, _, err := runSync(t, main, "task-a", syncCall{From: "main", FromSet: true})
		require.Error(t, err)
		require.Contains(t, err.Error(), "options.worktree.after_sync[0].cmd")
		require.Equal(t, before, syncFingerprint(t, lane))
	})

	t.Run("wrong argument count", func(t *testing.T) {
		for _, args := range [][]string{nil, {"task-a", "extra"}} {
			cmd := NewSyncCmd(syncProbe)
			cmd.SetContext(t.Context())
			var out, errBuf bytes.Buffer
			cmd.SetOut(&out)
			cmd.SetErr(&errBuf)
			err := runWorktreeSync(cmd, args, syncProbe)
			require.Error(t, err)
			require.Contains(t, err.Error(), "usage: rush worktree sync")
		}
	})
}

func TestSyncCommandHelpAndFlags(t *testing.T) {
	cmd := NewSyncCmd(syncProbe)
	for _, tc := range []struct{ name, typ string }{
		{"from", "string"},
		{"fetch", "bool"},
		{"strategy", "stringArray"},
		{"keep-conflicts", "bool"},
		{"force", "bool"},
		{"json", "bool"},
	} {
		f := cmd.Flags().Lookup(tc.name)
		require.NotNil(t, f, "flag "+tc.name)
		require.Equal(t, tc.typ, f.Value.Type(), "flag "+tc.name)
	}
	require.NotNil(t, cmd.Args)

	var buf bytes.Buffer
	cmd.SetOut(&buf)
	require.NoError(t, cmd.Help())
	help := buf.String()
	for _, want := range []string{
		"rush worktree sync <slug>",
		"git merge --no-edit",
		"never pushes",
		"options.worktree.default_base",
		"git fetch --no-tags",
		"66",
		"keep-conflicts",
		"theirs",
		"ours",
		"union-lines",
		"union-blocks",
		"manual",
		"cmd",
		".rush/sync.toml",
		"after_sync",
		"before_commit",
		"--json",
		"Exit codes",
		"1 every refusal",
	} {
		require.Contains(t, help, want)
	}
}

// After a fast-forward HEAD is the base's own commit: a hook's files go into a
// commit of their own.
func TestSyncHookAfterFastForwardKeepsTheBaseCommit(t *testing.T) {
	main := makeSyncTestRepo(t)
	lane := addSyncWorktree(t, main, "task-a")
	syncWriteFile(t, filepath.Join(main, "main.txt"), "main\n")
	syncGit(t, main, "add", "main.txt")
	syncGit(t, main, "commit", "-q", "-m", "add main.txt")
	base := syncGit(t, main, "rev-parse", "HEAD")
	writeSyncProjectConfig(t, main, syncHookConfig(t, map[string]any{
		"after_sync": []any{syncDebugHook("hook-marker.txt")},
	}))
	_, _, err := runSync(t, main, "task-a", syncCall{From: "main", FromSet: true})
	require.NoError(t, err)
	require.Equal(t, base, syncGit(t, lane, "rev-parse", "HEAD~1"), "the base commit is not rewritten")
	require.Equal(t, "ran", syncGit(t, lane, "show", "HEAD:hook-marker.txt"))
	syncAssertClean(t, lane)
}
