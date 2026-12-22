// Tests for the opt-in remote fetch before `rush run --worktree`
// worktree creation: `--fetch` / options.worktree.fetch fetches exactly
// the resolved `<remote>/<ref>` base when the target branch is new, and
// never touches anything when it is not.
package wtree

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/PHPCraftdream/rush/internal/kit/sys/gitcmd"
	"github.com/stretchr/testify/require"
)

// advanceOriginNoFetch moves origin/main forward on the bare remote
// WITHOUT refreshing the local remote-tracking ref (no `git fetch`),
// simulating a remote that moved while this checkout went stale. It
// returns the new origin/main commit sha.
func advanceOriginNoFetch(t *testing.T, main string) string {
	t.Helper()
	stale := staleLocalOriginMain(t, main)
	wtTestGitRun(t, main, "checkout", "-q", "-b", "tmp-adv", "origin/main")
	wtCommit(t, main, "adv-stale.txt", "x\n")
	wtTestGitRun(t, main, "push", "-q", "origin", "tmp-adv:main")
	newSha := wtTestGitRun(t, main, "rev-parse", "tmp-adv")
	// git push also advances the local remote-tracking ref; rewind it to
	// the pre-push value so the checkout really is stale.
	wtTestGitRun(t, main, "update-ref", "refs/remotes/origin/main", stale)
	wtTestGitRun(t, main, "checkout", "-q", "main")
	wtTestGitRun(t, main, "branch", "-q", "-D", "tmp-adv")
	return newSha
}

// staleLocalOriginMain returns the sha the checkout's remote-tracking
// origin/main points at (the stale one, before any fetch).
func staleLocalOriginMain(t *testing.T, main string) string {
	t.Helper()
	return wtTestGitRun(t, main, "rev-parse", "origin/main")
}

// fetchArgRecorder returns a test-injectable fetch runner that records
// every argv it is asked to run and delegates to the real GitIn-based
// execution, so refusal tests can pin the exact fetch argv while the
// real (local, path-based) fetch still happens.
func fetchArgRecorder(calls *[][]string) fetchRunner {
	return func(ctx context.Context, dir string, args ...string) error {
		*calls = append(*calls, args)
		_, err := GitIn(ctx, dir, args...)
		return err
	}
}

// Revert-check: ignore the fetch option in PrepareWorktree and a new
// branch is cut from the stale local remote-tracking ref instead of the
// moved remote commit.
func TestPrepareWorktreeFetchPicksUpMovedRemote(t *testing.T) {
	t.Parallel()

	t.Run("fetch enabled creates from the new commit", func(t *testing.T) {
		t.Parallel()
		main, _ := makeWorktreeOriginTestRepo(t)
		newSha := advanceOriginNoFetch(t, main)

		var buf strings.Builder
		_, err := PrepareWorktree(context.Background(), main, "lane-f",
			"origin/main", "", "", &buf, WithWorktreeFetch(true))
		require.NoError(t, err)
		require.Equal(t, newSha, wtTestGitRun(t, main, "rev-parse", "lane-f"),
			"branch must be cut from the fetched origin/main, not the stale local ref")
	})

	t.Run("control: without fetch the stale local ref is used", func(t *testing.T) {
		t.Parallel()
		main, _ := makeWorktreeOriginTestRepo(t)
		newSha := advanceOriginNoFetch(t, main)
		stale := staleLocalOriginMain(t, main)
		require.NotEqual(t, stale, newSha)

		var buf strings.Builder
		_, err := PrepareWorktree(context.Background(), main, "lane-ctl",
			"origin/main", "", "", &buf)
		require.NoError(t, err)
		require.Equal(t, stale, wtTestGitRun(t, main, "rev-parse", "lane-ctl"))
	})
}

// Revert-check: dropping the --no-tags flag and a fetch-enabled run
// pulls remote tags into the local repository despite the help promise
// that tags are never fetched.
func TestPrepareWorktreeFetchNeverTags(t *testing.T) {
	t.Parallel()
	main, _ := makeWorktreeOriginTestRepo(t)
	wtTestGitRun(t, main, "tag", "v1-tag", "origin/main")
	wtTestGitRun(t, main, "push", "-q", "origin", "v1-tag")
	wtTestGitRun(t, main, "tag", "-d", "v1-tag") // only the remote has it now.

	var buf strings.Builder
	_, err := PrepareWorktree(context.Background(), main, "lane-tag",
		"origin/main", "", "", &buf, WithWorktreeFetch(true))
	require.NoError(t, err)
	tags := wtTestGitRun(t, main, "tag", "--list")
	require.NotContains(t, tags, "v1-tag", "--fetch must never create local tags")
}

// Revert-check: the default_base base is verified BEFORE the fetch and a
// remote-only-new branch is refused as unresolvable, while an explicit
// --base of the same shape works. The fetch must run first.
func TestPrepareWorktreeFetchRunsBeforeDefaultBaseVerify(t *testing.T) {
	t.Parallel()
	main, _ := makeWorktreeOriginTestRepo(t)
	wtTestGitRun(t, main, "branch", "develop")
	wtTestGitRun(t, main, "push", "-q", "origin", "develop")
	devSha := wtTestGitRun(t, main, "rev-parse", "develop")
	// Make origin/develop resolvable only after the fetch: drop the
	// local branch and its remote-tracking ref.
	wtTestGitRun(t, main, "branch", "-q", "-D", "develop")
	wtTestGitRun(t, main, "update-ref", "-d", "refs/remotes/origin/develop")

	var buf strings.Builder
	_, err := PrepareWorktree(context.Background(), main, "lane-dev",
		"", "", "origin/develop", &buf, WithWorktreeFetch(true))
	require.NoError(t, err, "fetch must run before the default_base verification")
	require.Equal(t, devSha, wtTestGitRun(t, main, "rev-parse", "lane-dev"))
}

// Revert-check: a fetch error without the remote/ref context leaves the
// operator guessing which remote fetch failed. The injected runner also
// pins the exact fetch argv so an --all or missing --no-tags mutant is
// caught by this assertion, not only by git's behavior.
func TestPrepareWorktreeFetchFailureRefuses(t *testing.T) {
	t.Parallel()
	main, _ := makeWorktreeOriginTestRepo(t)

	var buf strings.Builder
	var calls [][]string
	_, err := PrepareWorktree(context.Background(), main, "lane-bad",
		"origin/missing", "", "", &buf,
		WithWorktreeFetch(true), WithWorktreeFetchRunner(fetchArgRecorder(&calls)))
	require.Error(t, err)
	require.Contains(t, err.Error(), "origin", "error must name the remote")
	require.Contains(t, err.Error(), "missing", "error must name the ref")
	require.Contains(t, err.Error(), "could not fetch ref",
		"error must be the fetch refusal, not a later worktree failure")
	require.Len(t, calls, 1, "exactly one fetch may be attempted")
	require.Equal(t, []string{"fetch", "--no-tags", "origin", "missing"}, calls[0],
		"fetch argv must be exactly `fetch --no-tags <remote> <ref>`")
	_, statErr := os.Stat(filepath.Join(main, WorktreeDirName, "lane-bad"))
	require.True(t, os.IsNotExist(statErr), "nothing may be created on fetch failure")
	exists, err := gitcmd.BranchExists(context.Background(), main, "lane-bad")
	require.NoError(t, err)
	require.False(t, exists, "no branch may be created on fetch failure")
}

// Revert-check: fall back to the stale local origin/main when the fetch
// fails and the run silently builds on outdated history; the refusal
// must name origin and main and create nothing.
func TestPrepareWorktreeFetchStaleOriginRefuses(t *testing.T) {
	t.Parallel()
	main, origin := makeWorktreeOriginTestRepo(t)
	advanceOriginNoFetch(t, main) // remote ahead, local tracking ref stale
	// Sever the remote with a nonexistent path; origin/main still
	// resolves locally (stale).
	wtTestGitRun(t, main, "remote", "set-url", "origin",
		filepath.Join(filepath.Dir(origin), "no-such-remote.git"))

	var buf strings.Builder
	var calls [][]string
	_, err := PrepareWorktree(context.Background(), main, "lane-stale",
		"origin/main", "", "", &buf,
		WithWorktreeFetch(true), WithWorktreeFetchRunner(fetchArgRecorder(&calls)))
	require.Error(t, err)
	require.Contains(t, err.Error(), "origin", "refusal must name the remote")
	require.Contains(t, err.Error(), "main", "refusal must name the ref")
	require.Contains(t, err.Error(), "could not fetch ref")
	require.Len(t, calls, 1)
	require.Equal(t, []string{"fetch", "--no-tags", "origin", "main"}, calls[0],
		"fetch argv must be exactly `fetch --no-tags <remote> <ref>`")
	_, statErr := os.Stat(filepath.Join(main, WorktreeDirName, "lane-stale"))
	require.True(t, os.IsNotExist(statErr), "nothing may be created when the fetch refuses")
	exists, err := gitcmd.BranchExists(context.Background(), main, "lane-stale")
	require.NoError(t, err)
	require.False(t, exists)
}

// Revert-check: fetch on the existing-branch path and a broken or absent
// remote blocks worktrees that do not need the fetch at all.
func TestPrepareWorktreeFetchSkippedWhenBranchExists(t *testing.T) {
	t.Parallel()
	main, _ := makeWorktreeOriginTestRepo(t)
	wtTestGitRun(t, main, "branch", "lane-e")
	existing := wtTestGitRun(t, main, "rev-parse", "lane-e")
	// Sever the remote so ANY fetch attempt would fail loudly; the
	// existing-branch path must never attempt one.
	wtTestGitRun(t, main, "remote", "remove", "origin")

	var buf strings.Builder
	target, err := PrepareWorktree(context.Background(), main, "lane-e",
		"origin/main", "", "", &buf, WithWorktreeFetch(true))
	require.NoError(t, err)
	require.Equal(t, "lane-e", target.Branch)
	require.Equal(t, existing, wtTestGitRun(t, main, "rev-parse", "lane-e"))
}

// Revert-check: fetch when the base is the main checkout's HEAD and the
// base silently becomes a remote ref; HEAD stays the base.
func TestPrepareWorktreeFetchKeepsMainHeadBase(t *testing.T) {
	t.Parallel()
	main, _ := makeWorktreeOriginTestRepo(t)
	wtCommit(t, main, "local-ahead.txt", "x\n") // HEAD ahead of origin/main.
	head := wtTestGitRun(t, main, "rev-parse", "HEAD")

	var buf strings.Builder
	_, err := PrepareWorktree(context.Background(), main, "lane-head",
		"", "", "", &buf, WithWorktreeFetch(true))
	require.NoError(t, err)
	require.Equal(t, head, wtTestGitRun(t, main, "rev-parse", "lane-head"),
		"--fetch must not change a main-HEAD base")
}

// Revert-check: weaken splitRemoteBase's configured-remote check and a
// local branch with a slash (release/1.2) is fetched as
// `git fetch release 1.2` and a valid base is refused.
func TestPrepareWorktreeFetchLocalBranchWithSlash(t *testing.T) {
	t.Parallel()
	main, _ := makeWorktreeOriginTestRepo(t)
	wtTestGitRun(t, main, "branch", "release/1.2")
	rel := wtTestGitRun(t, main, "rev-parse", "release/1.2")

	var buf strings.Builder
	var calls [][]string
	_, err := PrepareWorktree(context.Background(), main, "lane-rel",
		"release/1.2", "", "", &buf,
		WithWorktreeFetch(true), WithWorktreeFetchRunner(fetchArgRecorder(&calls)))
	require.NoError(t, err)
	require.Empty(t, calls, "a local branch with a slash is not a remote base; nothing may be fetched")
	require.Equal(t, rel, wtTestGitRun(t, main, "rev-parse", "lane-rel"))
}

// Revert-check: treat any a/b as remote/ref and a base whose first
// component is not a configured remote triggers a fetch.
func TestPrepareWorktreeFetchSkipsUnconfiguredRemoteBase(t *testing.T) {
	t.Parallel()
	main, _ := makeWorktreeOriginTestRepo(t)

	var buf strings.Builder
	var calls [][]string
	_, err := PrepareWorktree(context.Background(), main, "lane-unres",
		"nosuchremote/main", "", "", &buf,
		WithWorktreeFetch(true), WithWorktreeFetchRunner(fetchArgRecorder(&calls)))
	require.Error(t, err, "an unresolvable base must still refuse")
	require.NotContains(t, err.Error(), "could not fetch ref",
		"the failure must be the base resolution, not a fetch")
	require.Empty(t, calls, "no fetch may be attempted for an unconfigured remote")
}

// Revert-check: drop the refs/remotes prefix handling and the
// remote-tracking base is not fetched (or is misparsed).
func TestPrepareWorktreeFetchStripsRefsRemotesPrefix(t *testing.T) {
	t.Parallel()
	main, _ := makeWorktreeOriginTestRepo(t)
	newSha := advanceOriginNoFetch(t, main)

	var buf strings.Builder
	var calls [][]string
	_, err := PrepareWorktree(context.Background(), main, "lane-rp",
		"refs/remotes/origin/main", "", "", &buf,
		WithWorktreeFetch(true), WithWorktreeFetchRunner(fetchArgRecorder(&calls)))
	require.NoError(t, err)
	require.Equal(t, newSha, wtTestGitRun(t, main, "rev-parse", "lane-rp"))
	require.Len(t, calls, 1)
	require.Equal(t, []string{"fetch", "--no-tags", "origin", "main"}, calls[0],
		"the refs/remotes/<remote>/ prefix must be stripped and fetched as <remote> <rest>")
}

// TestSplitRemoteBase pins the configured-remote rule: a base is a
// remote base only when its first path component names a configured
// git remote (or an explicit refs/remotes/<remote>/ prefix), so local
// branches with slashes, tags, and plain refs are never fetched.
func TestSplitRemoteBase(t *testing.T) {
	t.Parallel()
	main, _ := makeWorktreeOriginTestRepo(t)
	for _, tc := range []struct {
		base        string
		remote, ref string
		ok          bool
	}{
		{"origin/main", "origin", "main", true},
		{"origin/feature/x", "origin", "feature/x", true},
		{"refs/remotes/origin/main", "origin", "main", true},
		{"refs/remotes/origin/feature/x", "origin", "feature/x", true},
		{"release/1.2", "", "", false},       // local branch with a slash
		{"nosuchremote/main", "", "", false}, // not a configured remote
		{"refs/heads/main", "", "", false},
		{"HEAD", "", "", false},
		{"main", "", "", false},
		{"origin", "", "", false},
		{"", "", "", false},
	} {
		t.Run("base/"+tc.base, func(t *testing.T) {
			t.Parallel()
			remote, ref, ok := splitRemoteBase(context.Background(), main, tc.base)
			require.Equal(t, tc.ok, ok)
			require.Equal(t, tc.remote, remote)
			require.Equal(t, tc.ref, ref)
		})
	}
}

// Revert-check: a fetch error without the remote/ref context leaves the
// operator guessing which remote fetch failed.
func TestFetchRemoteRefErrorNamesRemoteAndRef(t *testing.T) {
	t.Parallel()
	main, _ := makeWorktreeOriginTestRepo(t)
	err := fetchRemoteRef(context.Background(), main, "origin", "no-such-ref", nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "origin")
	require.Contains(t, err.Error(), "no-such-ref")
}
