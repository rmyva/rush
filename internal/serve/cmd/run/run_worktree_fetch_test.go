// Tests for `rush run --worktree --fetch`: the flag, the
// options.worktree.fetch config switch, and their precedence, resolved
// through resolveRunWorktree against real local git repos with a bare
// fake remote (no network).
package run

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// rtAdvanceOriginNoFetch moves origin/main forward on the bare remote
// WITHOUT refreshing the local remote-tracking ref, simulating a remote
// that moved while this checkout went stale.
func rtAdvanceOriginNoFetch(t *testing.T, main string) string {
	t.Helper()
	rtGit(t, main, "checkout", "-q", "-b", "tmp-adv", "origin/main")
	name := "adv-stale.txt"
	require.NoError(t, os.WriteFile(filepath.Join(main, name), []byte(name), 0o644))
	rtGit(t, main, "add", name)
	rtGit(t, main, "commit", "-q", "-m", name)
	rtGit(t, main, "push", "-q", "origin", "tmp-adv:main")
	newSha := rtGit(t, main, "rev-parse", "tmp-adv")
	// git push also advances the local remote-tracking ref; rewind it so
	// the checkout really is stale.
	rtGit(t, main, "update-ref", "refs/remotes/origin/main", rtGit(t, main, "rev-parse", "origin/main~1"))
	rtGit(t, main, "checkout", "-q", "main")
	rtGit(t, main, "branch", "-q", "-D", "tmp-adv")
	return newSha
}

// writeRunWorktreeFetchOption writes a rush.json with
// options.worktree.default_base=origin/main and the given fetch switch.
func writeRunWorktreeFetchOption(t *testing.T, repo string, fetch bool) {
	t.Helper()
	body := fmt.Sprintf(`{"options":{"worktree":{"default_base":"origin/main","fetch":%t}}}`, fetch)
	require.NoError(t, os.WriteFile(filepath.Join(repo, "rush.json"), []byte(body), 0o644))
}

// Revert-check: ignore the fetch flag/config in resolveRunWorktree and
// new branches are cut from the stale local remote-tracking ref.
func TestResolveRunWorktreeFetchPrecedence(t *testing.T) {
	t.Run("config true, flag false: fetch happens", func(t *testing.T) {
		isolateRunWorktreeGlobals(t)
		repo := makeRunWorktreeOriginRepo(t)
		writeRunWorktreeFetchOption(t, repo, true)
		newSha := rtAdvanceOriginNoFetch(t, repo)

		var buf strings.Builder
		_, err := resolveRunWorktree(context.Background(), repo, "", "lane-cf", "", "", &buf, false)
		require.NoError(t, err)
		require.Equal(t, newSha, rtWorktreeBranchSha(t, repo, "lane-cf"),
			"config fetch=true must fetch even with the flag at its false default")
	})

	t.Run("config false, flag false: no fetch", func(t *testing.T) {
		isolateRunWorktreeGlobals(t)
		repo := makeRunWorktreeOriginRepo(t)
		writeRunWorktreeFetchOption(t, repo, false)
		newSha := rtAdvanceOriginNoFetch(t, repo)
		stale := rtGit(t, repo, "rev-parse", "origin/main")
		require.NotEqual(t, stale, newSha)

		var buf strings.Builder
		_, err := resolveRunWorktree(context.Background(), repo, "", "lane-ff", "", "", &buf, false)
		require.NoError(t, err)
		require.Equal(t, stale, rtWorktreeBranchSha(t, repo, "lane-ff"))
	})

	t.Run("config false, flag true: fetch happens (flag wins)", func(t *testing.T) {
		isolateRunWorktreeGlobals(t)
		repo := makeRunWorktreeOriginRepo(t)
		writeRunWorktreeFetchOption(t, repo, false)
		newSha := rtAdvanceOriginNoFetch(t, repo)

		var buf strings.Builder
		_, err := resolveRunWorktree(context.Background(), repo, "", "lane-ft", "", "", &buf, true)
		require.NoError(t, err)
		require.Equal(t, newSha, rtWorktreeBranchSha(t, repo, "lane-ft"),
			"--fetch must win over config fetch=false")
	})

	t.Run("config true, flag true: fetch happens", func(t *testing.T) {
		isolateRunWorktreeGlobals(t)
		repo := makeRunWorktreeOriginRepo(t)
		writeRunWorktreeFetchOption(t, repo, true)
		newSha := rtAdvanceOriginNoFetch(t, repo)

		var buf strings.Builder
		_, err := resolveRunWorktree(context.Background(), repo, "", "lane-tt", "", "", &buf, true)
		require.NoError(t, err)
		require.Equal(t, newSha, rtWorktreeBranchSha(t, repo, "lane-tt"))
	})
}

// Revert-check: fetch a ref that does not exist on the remote and the
// run must refuse naming remote and ref, creating nothing.
func TestResolveRunWorktreeFetchFailureRefuses(t *testing.T) {
	isolateRunWorktreeGlobals(t)
	repo := makeRunWorktreeOriginRepo(t)

	var buf strings.Builder
	_, err := resolveRunWorktree(context.Background(), repo, "", "lane-bad", "origin/missing", "", &buf, true)
	require.Error(t, err)
	require.Contains(t, err.Error(), "origin")
	require.Contains(t, err.Error(), "missing")
	require.Contains(t, err.Error(), "could not fetch ref",
		"error must be the fetch refusal, not a later worktree failure")
	_, statErr := os.Stat(filepath.Join(repo, "worktrees", "lane-bad"))
	require.True(t, os.IsNotExist(statErr))
}

// Revert-check: fetch when the branch exists and a severed remote makes
// the worktree fail even though no fetch is needed.
func TestResolveRunWorktreeFetchSkipsExistingBranch(t *testing.T) {
	isolateRunWorktreeGlobals(t)
	repo := makeRunWorktreeOriginRepo(t)
	existing := rtGit(t, repo, "rev-parse", "main")
	rtGit(t, repo, "branch", "lane-old", existing)
	rtGit(t, repo, "remote", "remove", "origin")

	var buf strings.Builder
	_, err := resolveRunWorktree(context.Background(), repo, "", "lane-old", "origin/main", "", &buf, true)
	require.NoError(t, err)
	require.Equal(t, existing, rtWorktreeBranchSha(t, repo, "lane-old"))
}

// Revert-check: --fetch with no --base and no default_base must keep the
// main checkout's HEAD as the base.
func TestResolveRunWorktreeFetchKeepsMainHeadBase(t *testing.T) {
	isolateRunWorktreeGlobals(t)
	repo := makeRunWorktreeOriginRepo(t)
	require.NoError(t, os.WriteFile(filepath.Join(repo, "ahead.txt"), []byte("x\n"), 0o644))
	rtGit(t, repo, "add", "ahead.txt")
	rtGit(t, repo, "commit", "-q", "-m", "ahead")
	head := rtGit(t, repo, "rev-parse", "HEAD")

	var buf strings.Builder
	_, err := resolveRunWorktree(context.Background(), repo, "", "lane-head", "", "", &buf, true)
	require.NoError(t, err)
	require.Equal(t, head, rtWorktreeBranchSha(t, repo, "lane-head"),
		"--fetch must not change a main-HEAD base")
}

// Revert-check: verify the default_base ref before the fetch and a
// remote-only-new branch is refused as unresolvable under configured
// default_base + fetch, while explicit --base works.
func TestResolveRunWorktreeFetchFetchesDefaultBaseFirst(t *testing.T) {
	isolateRunWorktreeGlobals(t)
	repo := makeRunWorktreeOriginRepo(t)
	require.NoError(t, os.WriteFile(filepath.Join(repo, "rush.json"),
		[]byte(`{"options":{"worktree":{"default_base":"origin/develop","fetch":true}}}`), 0o644))
	rtGit(t, repo, "branch", "develop")
	rtGit(t, repo, "push", "-q", "origin", "develop")
	devSha := rtGit(t, repo, "rev-parse", "develop")
	rtGit(t, repo, "branch", "-q", "-D", "develop")
	rtGit(t, repo, "update-ref", "-d", "refs/remotes/origin/develop")

	var buf strings.Builder
	_, err := resolveRunWorktree(context.Background(), repo, "", "lane-dev", "", "", &buf, true)
	require.NoError(t, err, "fetch must run before the default_base verification")
	require.Equal(t, devSha, rtWorktreeBranchSha(t, repo, "lane-dev"))
}

// Revert-check: drop or rename the --fetch flag on rush run and the
// documented help text disappears.
func TestRunFetchFlagHelpText(t *testing.T) {
	cmd := NewRunCmd()
	flag := cmd.Flags().Lookup("fetch")
	require.NotNil(t, flag, "--fetch must be registered on rush run")
	usage := flag.Usage
	require.Contains(t, usage, "--worktree")
	require.Contains(t, usage, "main checkout's HEAD")
	require.Contains(t, usage, "already exists")
}
