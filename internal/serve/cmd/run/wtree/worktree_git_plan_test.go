// Tests for the `rush run --worktree` plumbing: slug validation, target
// containment, path comparison, plan decisions, and the git helpers
// against real temporary repositories. Each group names the mutant its
// revert-check kills.
package wtree

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/stretchr/testify/require"
)

// wtTestGitRun runs one git command in dir and fails the test on error.
// Named distinctly from config's gitRun because package wtree may grow its
// own helpers.
func wtTestGitRun(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := platform.Command(context.Background(), "git", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "git %v failed: %s", args, out)
	return strings.TrimSpace(string(out))
}

// makeWorktreeTestRepo creates a main checkout with one commit and
// returns its root (symlinks resolved, since Windows hands out 8.3 temp
// paths while git reports long ones).
func makeWorktreeTestRepo(t *testing.T) string {
	t.Helper()
	base, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	root := filepath.Join(base, "main")
	require.NoError(t, os.MkdirAll(root, 0o755))
	wtTestGitRun(t, root, "init", "-q")
	wtTestGitRun(t, root, "config", "user.email", "test@example.com")
	wtTestGitRun(t, root, "config", "user.name", "test")
	require.NoError(t, os.WriteFile(filepath.Join(root, "README.md"), []byte("x\n"), 0o644))
	wtTestGitRun(t, root, "add", ".")
	wtTestGitRun(t, root, "commit", "-q", "-m", "init")
	return root
}

func TestValidateWorktreeSlug(t *testing.T) {
	t.Parallel()
	// Revert-check: weaken ValidateWorktreeSlug and separators or
	// reserved device names would reach the filesystem as paths.
	valid := []string{"task-a", "s46xx", "a1.b_c-d"}
	for _, slug := range valid {
		t.Run("valid/"+slug, func(t *testing.T) {
			t.Parallel()
			require.NoError(t, ValidateWorktreeSlug(slug))
		})
	}
	invalid := []struct {
		slug    string
		mention string
	}{
		{"", "empty"},
		{"Task", "slug"},
		{".lead", "slug"},
		{"-lead", "slug"},
		{"_lead", "slug"},
		{"a/b", "slug"},
		{`a\b`, "slug"},
		{"a..b", ".."},
		{"a b", "slug"},
		{"con", "reserved"},
		{"AUX", "slug"},
		{"com1", "reserved"},
		{"nul.txt", "reserved"},
		{"a:b", "slug"},
		{"задача", "slug"},
	}
	for _, tc := range invalid {
		t.Run("invalid/"+tc.slug, func(t *testing.T) {
			t.Parallel()
			err := ValidateWorktreeSlug(tc.slug)
			require.Error(t, err)
			require.True(t,
				strings.Contains(err.Error(), tc.slug) ||
					strings.Contains(err.Error(), tc.mention),
				"error %q must mention the slug or the rule %q", err, tc.mention)
		})
	}
}

func TestWorktreeTargetPath(t *testing.T) {
	t.Parallel()
	// Revert-check: drop the filepath.Rel containment guard and a
	// crafted slug could place worktrees outside the main checkout.
	main := filepath.Join(string(filepath.Separator), "repo")
	got, err := worktreeTargetPath(main, "task-a")
	require.NoError(t, err)
	want := filepath.Join(main, WorktreeDirName, "task-a")
	require.Equal(t, want, got)
	require.True(t, strings.HasPrefix(got,
		filepath.Join(main, WorktreeDirName)+string(filepath.Separator)))

	_, err = worktreeTargetPath(main, "..")
	require.Error(t, err)

	_, err = worktreeTargetPath(main, "a/b")
	require.Error(t, err)
}

func TestSameWorktreePath(t *testing.T) {
	t.Parallel()
	// Revert-check: drop the Windows case fold or separator cleanup and
	// registered worktrees would be re-created instead of reused.
	require.True(t, sameWorktreePath("D:/x/y", "D:/x/y"))
	require.True(t, sameWorktreePath("D:/x/y", "D:/x/./y"))
	mixedCase := sameWorktreePath("D:/x/y", "D:/x/Y")
	if runtime.GOOS == "windows" {
		// Only Windows treats a backslash as a path separator.
		require.True(t, sameWorktreePath("D:/x/y", `D:\x\y`))
		require.True(t, mixedCase)
	} else {
		require.False(t, mixedCase)
	}
}

func TestPlanWorktree(t *testing.T) {
	t.Parallel()
	// Revert-check: swap the create/reuse/mismatch branches in
	// PlanWorktree and existing worktrees get clobbered or duplicated.
	entries := []WorktreeEntry{{Path: "/main/worktrees/wt", Branch: "old"}}
	if runtime.GOOS == "windows" {
		entries[0].Path = `D:\main\worktrees\wt`
	}
	main := entries[0].Path[:strings.LastIndex(
		filepath.FromSlash(entries[0].Path), string(filepath.Separator)+WorktreeDirName)]

	t.Run("create new branch", func(t *testing.T) {
		t.Parallel()
		plan, err := PlanWorktree(nil, main, "slug", "feat",
			func(string) bool { return false }, func(string) bool { return false })
		require.NoError(t, err)
		require.Equal(t, WorktreePlanCreate, plan.Kind)
		require.Equal(t, "feat", plan.Branch)
	})

	t.Run("create existing branch", func(t *testing.T) {
		t.Parallel()
		plan, err := PlanWorktree(nil, main, "slug", "feat",
			func(string) bool { return false }, func(string) bool { return true })
		require.NoError(t, err)
		require.Equal(t, WorktreePlanCreateExistingBranch, plan.Kind)
	})

	t.Run("reuse", func(t *testing.T) {
		t.Parallel()
		plan, err := PlanWorktree(entries, main, "wt", "old",
			func(string) bool { return true }, func(string) bool { return true })
		require.NoError(t, err)
		require.Equal(t, WorktreePlanReuse, plan.Kind)
		require.Equal(t, entries[0], plan.Entry)
	})

	t.Run("branch mismatch error", func(t *testing.T) {
		t.Parallel()
		_, err := PlanWorktree(entries, main, "wt", "want",
			func(string) bool { return true }, func(string) bool { return false })
		require.Error(t, err)
		require.Contains(t, err.Error(), "old")
		require.Contains(t, err.Error(), "want")
		require.Contains(t, err.Error(), "--branch")
	})

	t.Run("detached error", func(t *testing.T) {
		t.Parallel()
		detached := []WorktreeEntry{{Path: entries[0].Path, Detached: true}}
		_, err := PlanWorktree(detached, main, "wt", "want",
			func(string) bool { return true }, func(string) bool { return false })
		require.Error(t, err)
		require.Contains(t, err.Error(), "detached")
	})

	t.Run("path occupied error", func(t *testing.T) {
		t.Parallel()
		_, err := PlanWorktree(nil, main, "slug", "feat",
			func(string) bool { return true }, func(string) bool { return false })
		require.Error(t, err)
		require.Contains(t, err.Error(), "refusing to overwrite")
	})
}

func TestPlanWorktreeRemoval(t *testing.T) {
	t.Parallel()
	// Revert-check: drop the containment re-check in
	// planWorktreeRemoval and a poisoned registration could be deleted
	// outside <main>/worktrees.
	main := "/main"
	entries := []WorktreeEntry{
		{Path: "/main/worktrees/wt", Branch: "feat"},
		{Path: "/main/worktrees/dt", Detached: true},
	}
	if runtime.GOOS == "windows" {
		main = `D:\main`
		entries[0].Path = `D:\main\worktrees\wt`
		entries[1].Path = `D:\main\worktrees\dt`
	}

	plan, err := planWorktreeRemoval(entries, main, "wt")
	require.NoError(t, err)
	require.Equal(t, "feat", plan.Branch)

	plan, err = planWorktreeRemoval(entries, main, "dt")
	require.NoError(t, err)
	require.Empty(t, plan.Branch)

	_, err = planWorktreeRemoval(entries, main, "missing")
	require.Error(t, err)
	require.Contains(t, err.Error(), "not a rush-managed worktree")
}

// TestListGitWorktreesAndMainRoot exercises the porcelain parser and the
// main-root resolution against a real repository, including a subdir and
// a linked worktree.
func TestListGitWorktreesAndMainRoot(t *testing.T) {
	// Revert-check: break the porcelain record parsing and the worktree
	// registry loses branch attribution or the main root.
	root := makeWorktreeTestRepo(t)
	ctx := context.Background()

	mainRoot, err := MainCheckoutRoot(ctx, root)
	require.NoError(t, err)
	require.Equal(t, root, mainRoot)

	sub := filepath.Join(root, "subdir")
	require.NoError(t, os.MkdirAll(sub, 0o755))
	mainRoot, err = MainCheckoutRoot(ctx, sub)
	require.NoError(t, err)
	require.Equal(t, root, mainRoot)

	wtPath := filepath.Join(filepath.Dir(root), "wt")
	wtTestGitRun(t, root, "worktree", "add", "-q", wtPath, "-b", "feature")

	entries, err := ListGitWorktrees(ctx, root)
	require.NoError(t, err)
	require.Len(t, entries, 2)
	require.Equal(t, root, entries[0].Path)
	require.False(t, entries[0].Detached)
	require.True(t, sameWorktreePath(wtPath, entries[1].Path))
	require.Equal(t, "feature", entries[1].Branch)
}

// TestMainCheckoutRootFromLinkedWorktree verifies that the main checkout
// is found even when rush itself runs inside a linked worktree.
func TestMainCheckoutRootFromLinkedWorktree(t *testing.T) {
	// Revert-check: resolve the main root from GIT_DIR instead of the
	// first worktree record and linked-worktree runs lose the shared
	// worktrees directory.
	root := makeWorktreeTestRepo(t)
	wtPath := filepath.Join(filepath.Dir(root), "wt")
	wtTestGitRun(t, root, "worktree", "add", "-q", wtPath, "-b", "feature")

	got, err := MainCheckoutRoot(context.Background(), wtPath)
	require.NoError(t, err)
	require.Equal(t, root, got)
}

// TestIsGitIgnored covers the exit-code mapping of check-ignore plus the
// not-a-repository error path.
func TestIsGitIgnored(t *testing.T) {
	// Revert-check: treat exit 1 as an error and every unignored path
	// makes worktree planning fail; skip the strip of GIT_DIR and a
	// hook-exported environment redirects the check to another repo.
	root := makeWorktreeTestRepo(t)
	ctx := context.Background()

	ignored, err := IsGitIgnored(ctx, root, filepath.Join(root, WorktreeDirName, "x"))
	require.NoError(t, err)
	require.False(t, ignored)

	require.NoError(t, os.WriteFile(filepath.Join(root, ".gitignore"),
		[]byte(WorktreeDirName+"/\n"), 0o644))
	ignored, err = IsGitIgnored(ctx, root, filepath.Join(root, WorktreeDirName, "x"))
	require.NoError(t, err)
	require.True(t, ignored)

	_, err = IsGitIgnored(ctx, t.TempDir(), filepath.Join(root, "x"))
	require.Error(t, err)
}

// TestLocalBranchExistsAndRemoveBranch covers the show-ref exit codes
// and the -d/-D branch removal distinction.
func TestLocalBranchExistsAndRemoveBranch(t *testing.T) {
	// Revert-check: swap the -d/-D flags in removeGitBranch and
	// unmerged branches are deleted without the force consent.
	root := makeWorktreeTestRepo(t)
	ctx := context.Background()
	wtTestGitRun(t, root, "branch", "feature") // Points at main HEAD, merged.

	exists, err := LocalBranchExists(ctx, root, "feature")
	require.NoError(t, err)
	require.True(t, exists)

	exists, err = LocalBranchExists(ctx, root, "missing")
	require.NoError(t, err)
	require.False(t, exists)

	require.NoError(t, removeGitBranch(ctx, root, "feature", false))

	// An unmerged commit refuses a plain delete but yields to force.
	defBranch := wtTestGitRun(t, root, "symbolic-ref", "--short", "HEAD")
	wtTestGitRun(t, root, "branch", "feature")
	wtTestGitRun(t, root, "checkout", "-q", "feature")
	require.NoError(t, os.WriteFile(filepath.Join(root, "unmerged.txt"), []byte("x\n"), 0o644))
	wtTestGitRun(t, root, "add", ".")
	wtTestGitRun(t, root, "commit", "-q", "-m", "unmerged")
	wtTestGitRun(t, root, "checkout", "-q", defBranch)
	require.Error(t, removeGitBranch(ctx, root, "feature", false))
	require.NoError(t, removeGitBranch(ctx, root, "feature", true))
	exists, err = LocalBranchExists(ctx, root, "feature")
	require.NoError(t, err)
	require.False(t, exists)
}

// TestRemoveGitWorktree covers the happy path, the registry update and
// the honest failure when git has nothing left to remove.
func TestRemoveGitWorktree(t *testing.T) {
	// Revert-check: drop the still-exists guard in removeGitWorktree
	// and a locked directory is reported as removed while it remains.
	root := makeWorktreeTestRepo(t)
	wtPath := filepath.Join(filepath.Dir(root), "wt")
	wtTestGitRun(t, root, "worktree", "add", "-q", wtPath, "-b", "feature")
	ctx := context.Background()
	logf := func(string, ...any) {}

	require.NoError(t, removeGitWorktree(ctx, root, wtPath, false, logf))
	_, err := os.Stat(wtPath)
	require.True(t, os.IsNotExist(err))
	entries, err := ListGitWorktrees(ctx, root)
	require.NoError(t, err)
	for _, entry := range entries {
		require.False(t, sameWorktreePath(entry.Path, wtPath))
	}

	// Removing an already-removed path must fail honestly, not spin.
	err = removeGitWorktree(ctx, root, wtPath, false, logf)
	require.Error(t, err)
	require.Contains(t, strings.ToLower(err.Error()), "worktree")
}

// TestRemoveGitWorktree_RespectsForce pins the force gating: a dirty
// worktree must not be deleted without consent.
func TestRemoveGitWorktree_RespectsForce(t *testing.T) {
	// Revert-check: re-enable the RemoveAll fallback for force=false and
	// a git-refused dirty worktree is deleted without consent.
	root := makeWorktreeTestRepo(t)
	ctx := context.Background()
	logf := func(string, ...any) {}
	wtPath := filepath.Join(filepath.Dir(root), "wt-dirty")
	wtTestGitRun(t, root, "worktree", "add", "-q", wtPath, "-b", "feature")
	require.NoError(t, os.WriteFile(filepath.Join(wtPath, "untracked.txt"), []byte("x\n"), 0o644))

	// force=false: git refuses; no prune, no filesystem touch.
	err := removeGitWorktree(ctx, root, wtPath, false, logf)
	require.Error(t, err)
	require.Contains(t, err.Error(), "--force")
	_, statErr := os.Stat(wtPath)
	require.NoError(t, statErr, "dirty worktree directory must still exist")
	entries, err := ListGitWorktrees(ctx, root)
	require.NoError(t, err)
	listed := false
	for _, entry := range entries {
		if sameWorktreePath(entry.Path, wtPath) {
			listed = true
		}
	}
	require.True(t, listed, "registration must still be listed in git worktree list")

	// force=true: succeeds and the directory is gone.
	require.NoError(t, removeGitWorktree(ctx, root, wtPath, true, logf))
	_, statErr = os.Stat(wtPath)
	require.True(t, os.IsNotExist(statErr))
}

// makeWorktreeOriginTestRepo builds a main checkout with a bare "origin"
// pushed: main holds a committed README.md and a .gitignore containing
// worktrees/ so PrepareWorktree's ignore check stays silent.
func makeWorktreeOriginTestRepo(t *testing.T) (string, string) {
	t.Helper()
	base, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	origin := filepath.Join(base, "origin.git")
	main := filepath.Join(base, "main")
	require.NoError(t, os.MkdirAll(origin, 0o755))
	require.NoError(t, os.MkdirAll(main, 0o755))
	wtTestGitRun(t, origin, "init", "-q", "--bare")
	wtTestGitRun(t, main, "init", "-q")
	wtTestGitRun(t, main, "symbolic-ref", "HEAD", "refs/heads/main")
	wtTestGitRun(t, main, "config", "user.email", "test@example.com")
	wtTestGitRun(t, main, "config", "user.name", "test")
	wtCommit(t, main, "README.md", "x\n")
	require.NoError(t, os.WriteFile(filepath.Join(main, ".gitignore"),
		[]byte("worktrees/\n"), 0o644))
	wtTestGitRun(t, main, "add", ".gitignore")
	wtTestGitRun(t, main, "commit", "-q", "-m", "gitignore")
	wtTestGitRun(t, main, "remote", "add", "origin", origin)
	wtTestGitRun(t, main, "push", "-q", "-u", "origin", "main")
	return main, origin
}

// wtCommit writes a file and commits it on the current branch.
func wtCommit(t *testing.T, dir, name, content string) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644))
	wtTestGitRun(t, dir, "add", ".")
	wtTestGitRun(t, dir, "commit", "-q", "-m", "commit "+name)
}

// advanceOrigin moves origin/main forward by n commits without touching
// local main, using a temporary branch and a refspec push (no network).
func advanceOrigin(t *testing.T, main string, n int) {
	t.Helper()
	wtTestGitRun(t, main, "checkout", "-q", "-b", "tmp-advance", "origin/main")
	for i := 0; i < n; i++ {
		wtCommit(t, main, fmt.Sprintf("adv-%d.txt", i), "x\n")
	}
	wtTestGitRun(t, main, "push", "-q", "origin", "tmp-advance:main")
	wtTestGitRun(t, main, "checkout", "-q", "main")
	wtTestGitRun(t, main, "branch", "-q", "-D", "tmp-advance")
	wtTestGitRun(t, main, "fetch", "-q", "origin")
}

func TestResolveWorktreeBase(t *testing.T) {
	// Revert-check: reorder the precedence in ResolveWorktreeBase and an
	// explicit --base gets overridden by the configured option.
	baseRef, fromDefault := ResolveWorktreeBase("alt", "origin/main")
	require.Equal(t, "alt", baseRef)
	require.False(t, fromDefault)

	baseRef, fromDefault = ResolveWorktreeBase("", "origin/main")
	require.Equal(t, "origin/main", baseRef)
	require.True(t, fromDefault)

	baseRef, fromDefault = ResolveWorktreeBase("", "")
	require.Equal(t, "HEAD", baseRef)
	require.False(t, fromDefault)
}

// TestPrepareWorktreeDefaultBaseOption creates from the configured
// option ref; Revert-check: ignore default_base and the new branch is
// cut from HEAD instead of origin/main.
func TestPrepareWorktreeDefaultBaseOptionCreatesFromRef(t *testing.T) {
	main, _ := makeWorktreeOriginTestRepo(t)
	ctx := context.Background()
	c1 := wtTestGitRun(t, main, "rev-parse", "origin/main")
	wtCommit(t, main, "local.txt", "x\n") // local main now ahead of origin/main.

	var buf strings.Builder
	target, err := PrepareWorktree(ctx, main, "lane-a", "", "", "origin/main", &buf)
	require.NoError(t, err)
	got := wtTestGitRun(t, main, "rev-parse", "lane-a")
	require.Equal(t, c1, got, "branch must be cut from origin/main, not local HEAD")
	require.Equal(t, c1, wtTestGitRun(t, target.MainRoot, "rev-parse", target.Branch))
	require.Equal(t, "", buf.String(), "origin/main has no upstream; nothing to warn about")
}

func TestPrepareWorktreeExplicitBaseWinsOverOption(t *testing.T) {
	// Revert-check: let the option win over --base and the branch is cut
	// from the option ref instead of the explicit one.
	main, _ := makeWorktreeOriginTestRepo(t)
	ctx := context.Background()
	wtTestGitRun(t, main, "branch", "alt")
	wtTestGitRun(t, main, "checkout", "-q", "alt")
	wtCommit(t, main, "alt.txt", "x\n")
	alt := wtTestGitRun(t, main, "rev-parse", "alt")
	wtTestGitRun(t, main, "checkout", "-q", "main")

	var buf strings.Builder
	_, err := PrepareWorktree(ctx, main, "lane-x", "alt", "", "origin/main", &buf)
	require.NoError(t, err)
	require.Equal(t, alt, wtTestGitRun(t, main, "rev-parse", "lane-x"))
	require.Equal(t, "", buf.String())
}

func TestPrepareWorktreeExistingBranchIgnoresBoth(t *testing.T) {
	// Revert-check: verify the option ref on the existing-branch path and
	// a stale option blocks worktrees that do not need it at all.
	main, _ := makeWorktreeOriginTestRepo(t)
	ctx := context.Background()
	wtTestGitRun(t, main, "branch", "lane-b")
	c1 := wtTestGitRun(t, main, "rev-parse", "lane-b")

	var buf strings.Builder
	target, err := PrepareWorktree(ctx, main, "lane-b", "", "", "no-such-ref", &buf)
	require.NoError(t, err)
	require.Equal(t, "lane-b", target.Branch)
	require.Equal(t, c1, wtTestGitRun(t, main, "rev-parse", "lane-b"))
	require.Equal(t, "", buf.String())
	entries, err := ListGitWorktrees(ctx, main)
	require.NoError(t, err)
	listed := false
	for _, entry := range entries {
		if entry.Branch == "lane-b" {
			listed = true
		}
	}
	require.True(t, listed, "worktree must be registered on the existing branch")

	// Explicit --base on an existing branch: ignored with the note.
	wtTestGitRun(t, main, "branch", "lane-c")
	target, err = PrepareWorktree(ctx, main, "lane-c", "origin/main", "", "no-such-ref", &buf)
	require.NoError(t, err)
	require.Equal(t, "lane-c", target.Branch)
	out := buf.String()
	require.Contains(t, out, "--base origin/main")
	require.Contains(t, out, "ignored")
}

func TestPrepareWorktreeUnresolvableDefaultBaseTypedRefusal(t *testing.T) {
	// Revert-check: fall back to HEAD on a broken option ref and the
	// stale option silently changes what new branches are cut from.
	main, _ := makeWorktreeOriginTestRepo(t)
	ctx := context.Background()

	var buf strings.Builder
	_, err := PrepareWorktree(ctx, main, "lane-bad", "", "", "no-such-ref", &buf)
	require.Error(t, err)
	var typed *InvalidDefaultBaseError
	require.ErrorAs(t, err, &typed)
	require.Equal(t, WorktreeDefaultBaseOption, typed.Option)
	require.Equal(t, "no-such-ref", typed.Ref)
	require.Contains(t, err.Error(), "options.worktree.default_base")
	require.Contains(t, err.Error(), "no-such-ref")
	_, statErr := os.Stat(filepath.Join(main, WorktreeDirName, "lane-bad"))
	require.True(t, os.IsNotExist(statErr))
	exists, err := LocalBranchExists(ctx, main, "lane-bad")
	require.NoError(t, err)
	require.False(t, exists)
}

func TestPrepareWorktreeStaleBaseWarnings(t *testing.T) {
	// Revert-check: drop WarnStaleWorktreeBase and worktrees are cut from
	// a stale base with no hint pointing at origin/main.

	t.Run("default HEAD lagging", func(t *testing.T) {
		main, _ := makeWorktreeOriginTestRepo(t)
		advanceOrigin(t, main, 2)
		var buf strings.Builder
		_, err := PrepareWorktree(context.Background(), main, "lane-lag", "", "", "", &buf)
		require.NoError(t, err)
		c1 := wtTestGitRun(t, main, "rev-parse", "origin/main~2")
		require.Equal(t, c1, wtTestGitRun(t, main, "rev-parse", "lane-lag"))
		line := strings.TrimSpace(buf.String())
		require.NotEmpty(t, line)
		require.Equal(t, 0, strings.Count(line, "\n"), "exactly one warning line")
		require.Contains(t, line, "warning: worktree base HEAD lags origin/main by 2 commits")
		require.Contains(t, line, "--base origin/main")
		require.Contains(t, line, "options.worktree.default_base")
	})

	t.Run("explicit base main lagging", func(t *testing.T) {
		main, _ := makeWorktreeOriginTestRepo(t)
		advanceOrigin(t, main, 2)
		var buf strings.Builder
		_, err := PrepareWorktree(context.Background(), main, "lane-lag2", "main", "", "", &buf)
		require.NoError(t, err)
		line := strings.TrimSpace(buf.String())
		require.Contains(t, line, "worktree base main lags origin/main by 2 commits")
	})

	t.Run("not contained", func(t *testing.T) {
		main, _ := makeWorktreeOriginTestRepo(t)
		wtCommit(t, main, "local-only.txt", "x\n") // origin/main stays at c1.
		var buf strings.Builder
		_, err := PrepareWorktree(context.Background(), main, "lane-local", "", "", "", &buf)
		require.NoError(t, err)
		line := strings.TrimSpace(buf.String())
		require.Contains(t, line, "not contained in origin/main")
		require.Contains(t, line, "1 commit")
		require.Contains(t, line, "--base origin/main")
		require.Contains(t, line, "options.worktree.default_base")
		c2 := wtTestGitRun(t, main, "rev-parse", "main")
		require.Equal(t, c2, wtTestGitRun(t, main, "rev-parse", "lane-local"))
	})
}

func TestPrepareWorktreeCurrentBaseAndNoUpstreamSilent(t *testing.T) {
	// Revert-check: warn when base equals upstream and every run on an
	// up-to-date repository grows a spurious warning line.
	main, _ := makeWorktreeOriginTestRepo(t)
	ctx := context.Background()
	c1 := wtTestGitRun(t, main, "rev-parse", "main")

	var buf strings.Builder
	_, err := PrepareWorktree(ctx, main, "lane-cur", "", "", "", &buf)
	require.NoError(t, err)
	require.Equal(t, c1, wtTestGitRun(t, main, "rev-parse", "lane-cur"))
	require.Equal(t, "", buf.String())

	_, err = PrepareWorktree(ctx, main, "lane-cur2", "main", "", "", &buf)
	require.NoError(t, err)
	require.Equal(t, "", buf.String())

	wtTestGitRun(t, main, "branch", "noup")
	_, err = PrepareWorktree(ctx, main, "lane-noup", "noup", "", "", &buf)
	require.NoError(t, err)
	require.Equal(t, "", buf.String())
}
