// Command-level tests for `rush worktree diff` and `rush worktree log`
// against real temporary git repositories built with the existing wtree
// fixtures. Each test names the product regression its Revert-check
// catches.
package wtree

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// wtRunDiff invokes runWorktreeDiff with the given args and flags and
// returns its stdout plus the error. The package mutex serializes the
// chdir that ResolveCwd performs.
func wtRunDiff(t *testing.T, mainRoot string, args []string, flags map[string]string) (string, error) {
	t.Helper()
	wtMergeMu.Lock()
	defer wtMergeMu.Unlock()
	wtRegisterCwdFlag(t, worktreeDiffCmd, mainRoot)
	require.NoError(t, worktreeDiffCmd.Flags().Set("stat", "false"))
	require.NoError(t, worktreeDiffCmd.Flags().Set("name-only", "false"))
	require.NoError(t, worktreeDiffCmd.Flags().Set("base", ""))
	for name, value := range flags {
		require.NoError(t, worktreeDiffCmd.Flags().Set(name, value))
	}
	worktreeDiffCmd.SetContext(t.Context())
	var out bytes.Buffer
	worktreeDiffCmd.SetOut(&out)
	worktreeDiffCmd.SetErr(&out)
	err := runWorktreeDiff(worktreeDiffCmd, args)
	return out.String(), err
}

// wtRunLog invokes runWorktreeLog with the given args and flags and
// returns its stdout plus the error.
func wtRunLog(t *testing.T, mainRoot string, args []string, flags map[string]string) (string, error) {
	t.Helper()
	wtMergeMu.Lock()
	defer wtMergeMu.Unlock()
	wtRegisterCwdFlag(t, worktreeLogCmd, mainRoot)
	require.NoError(t, worktreeLogCmd.Flags().Set("n", "20"))
	require.NoError(t, worktreeLogCmd.Flags().Set("range", ""))
	require.NoError(t, worktreeLogCmd.Flags().Set("base", ""))
	require.NoError(t, worktreeLogCmd.Flags().Set("json", "false"))
	for name, value := range flags {
		require.NoError(t, worktreeLogCmd.Flags().Set(name, value))
	}
	worktreeLogCmd.SetContext(t.Context())
	var out bytes.Buffer
	worktreeLogCmd.SetOut(&out)
	worktreeLogCmd.SetErr(&out)
	err := runWorktreeLog(worktreeLogCmd, args)
	return out.String(), err
}

// wtLaneCommit writes content to a new file in lane and commits it.
func wtLaneCommit(t *testing.T, lane, name, content, subject string) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(lane, name), []byte(content), 0o644))
	wtTestGitRun(t, lane, "add", ".")
	wtTestGitRun(t, lane, "commit", "-q", "-m", subject)
}

func TestWorktreeDiffWithoutBaseIncludesStagedAndListsUntrackedNameOnly(t *testing.T) {
	t.Parallel()
	// Revert-check: drop the untracked listing in --stat/--name-only mode
	// (or include untracked content in the patch) and the observer
	// misdescribes what the lane actually holds.
	main, lane := wtStatusRepo(t)
	_ = main
	require.NoError(t, os.WriteFile(filepath.Join(lane, "README.md"), []byte("work\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(lane, "staged.txt"), []byte("s\n"), 0o644))
	wtTestGitRun(t, lane, "add", "staged.txt")
	require.NoError(t, os.WriteFile(filepath.Join(lane, "untracked.txt"), []byte("u\n"), 0o644))

	patch, err := wtRunDiff(t, main, []string{"task-a"}, nil)
	require.NoError(t, err)
	require.Contains(t, patch, "diff --git a/README.md b/README.md")
	require.Contains(t, patch, "+work")
	require.Contains(t, patch, "diff --git a/staged.txt b/staged.txt")
	require.NotContains(t, patch, "untracked.txt")

	names, err := wtRunDiff(t, main, []string{"task-a"}, map[string]string{"name-only": "true"})
	require.NoError(t, err)
	require.Contains(t, names, "README.md")
	require.Contains(t, names, "staged.txt")
	require.Contains(t, names, "untracked.txt")

	stat, err := wtRunDiff(t, main, []string{"task-a"}, map[string]string{"stat": "true"})
	require.NoError(t, err)
	require.Contains(t, stat, "README.md")
	require.Contains(t, stat, "untracked.txt")
	require.NotContains(t, stat, "+work")
}

func TestWorktreeDiffWithBaseComparesMergeBasePlusUncommitted(t *testing.T) {
	t.Parallel()
	// Revert-check: diff against the base tip instead of the merge base
	// and commits made on the base after the fork leak into the lane
	// diff (see the mutant below).
	main, lane := wtStatusRepo(t)
	mainBranch := wtTestGitRun(t, main, "rev-parse", "--abbrev-ref", "HEAD")
	wtLaneCommit(t, lane, "lane.txt", "lane\n", "lane work")
	require.NoError(t, os.WriteFile(filepath.Join(main, "main-only.txt"), []byte("m\n"), 0o644))
	wtTestGitRun(t, main, "add", ".")
	wtTestGitRun(t, main, "commit", "-q", "-m", "main only")
	require.NoError(t, os.WriteFile(filepath.Join(lane, "README.md"), []byte("work\n"), 0o644))

	names, err := wtRunDiff(t, main, []string{"task-a"},
		map[string]string{"name-only": "true", "base": mainBranch})
	require.NoError(t, err)
	require.Contains(t, names, "lane.txt")
	require.Contains(t, names, "README.md")
	require.NotContains(t, names, "main-only.txt")

	patch, err := wtRunDiff(t, main, []string{"task-a"}, map[string]string{"base": mainBranch})
	require.NoError(t, err)
	require.Contains(t, patch, "lane.txt")
	require.Contains(t, patch, "README.md")
}

func TestWorktreeDiffPathFilter(t *testing.T) {
	t.Parallel()
	// Revert-check: drop the path filter pass-through and diffing one
	// file of a lane shows every file.
	main, lane := wtStatusRepo(t)
	require.NoError(t, os.WriteFile(filepath.Join(lane, "a.txt"), []byte("a\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(lane, "b.txt"), []byte("b\n"), 0o644))
	wtTestGitRun(t, lane, "add", ".")
	wtTestGitRun(t, lane, "commit", "-q", "-m", "edit both")
	require.NoError(t, os.WriteFile(filepath.Join(lane, "a.txt"), []byte("a2\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(lane, "b.txt"), []byte("b2\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(lane, "a2.txt"), []byte("a2u\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(lane, "b2.txt"), []byte("b2u\n"), 0o644))

	names, err := wtRunDiff(t, main, []string{"task-a", "a.txt"},
		map[string]string{"name-only": "true"})
	require.NoError(t, err)
	require.Contains(t, names, "a.txt")
	require.NotContains(t, names, "b.txt")

	namesBase, err := wtRunDiff(t, main, []string{"task-a", "a.txt"},
		map[string]string{"name-only": "true", "base": "base"})
	require.NoError(t, err)
	require.Contains(t, namesBase, "a.txt")
	require.NotContains(t, namesBase, "b.txt")

	namesUntracked, err := wtRunDiff(t, main, []string{"task-a", "a2.txt"},
		map[string]string{"name-only": "true"})
	require.NoError(t, err)
	require.Contains(t, namesUntracked, "a2.txt")
	require.NotContains(t, namesUntracked, "b2.txt")
}

func TestWorktreeLogDefaultBaseAndLimit(t *testing.T) {
	t.Parallel()
	// Revert-check: ignore the resolved base in the default log and
	// base-only commits appear in the lane log; break the -n limit or
	// the range override and the operator sees the wrong commit window.
	main, lane := wtStatusRepo(t)
	wtLaneCommit(t, lane, "c1.txt", "1\n", "c1")
	wtLaneCommit(t, lane, "c2.txt", "2\n", "c2")
	wtLaneCommit(t, lane, "c3.txt", "3\n", "c3")
	c1sha := wtTestGitRun(t, lane, "rev-parse", "HEAD~2")
	c3sha := wtTestGitRun(t, lane, "rev-parse", "HEAD")

	logCommits := func(out string) []worktreeLogCommit {
		var commits []worktreeLogCommit
		require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(out)), &commits))
		return commits
	}
	subjects := func(commits []worktreeLogCommit) []string {
		var got []string
		for _, c := range commits {
			got = append(got, c.Subject)
			require.NotEmpty(t, c.SHA)
			require.NotEmpty(t, c.ShortSHA)
			require.NotEmpty(t, c.AuthorDate)
		}
		return got
	}

	out, err := wtRunLog(t, main, []string{"task-a"}, map[string]string{"json": "true"})
	require.NoError(t, err)
	require.Equal(t, []string{"c3", "c2", "c1"}, subjects(logCommits(out)))

	out, err = wtRunLog(t, main, []string{"task-a"},
		map[string]string{"json": "true", "n": "2"})
	require.NoError(t, err)
	require.Equal(t, []string{"c3", "c2"}, subjects(logCommits(out)))

	out, err = wtRunLog(t, main, []string{"task-a"},
		map[string]string{"json": "true", "base": c1sha})
	require.NoError(t, err)
	require.Equal(t, []string{"c3", "c2"}, subjects(logCommits(out)))

	out, err = wtRunLog(t, main, []string{"task-a"},
		map[string]string{"json": "true", "range": c1sha + ".." + c3sha})
	require.NoError(t, err)
	require.Equal(t, []string{"c3", "c2"}, subjects(logCommits(out)))

	human, err := wtRunLog(t, main, []string{"task-a"}, nil)
	require.NoError(t, err)
	// Short shas are hex and may themselves contain "c1"/"c2"/"c3", so
	// anchor each subject to its line shape when ordering.
	idx := func(s string) int { return strings.Index(human, s) }
	require.Less(t, idx(" c3 ("), idx(" c2 ("))
	require.Less(t, idx(" c2 ("), idx(" c1 ("))
}

func TestWorktreeDiffLogUnknownSlug(t *testing.T) {
	t.Parallel()
	// Revert-check: diff/log must refuse an unknown slug with the same
	// wording and plain-error exit-1 contract as exec/merge/status.
	main, _ := wtStatusRepo(t)
	_, diffErr := wtRunDiff(t, main, []string{"nope"}, nil)
	require.Error(t, diffErr)
	require.Contains(t, diffErr.Error(), `unknown worktree slug "nope"`)
	require.Contains(t, diffErr.Error(), "known rush-managed worktrees: task-a")
	_, logErr := wtRunLog(t, main, []string{"nope"}, nil)
	require.Error(t, logErr)
	require.Contains(t, logErr.Error(), `unknown worktree slug "nope"`)
}
