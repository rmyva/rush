// Pure unit tests for the publish policy argv guards, remote URL
// parsing and the missing-policy refusal text, plus the land cases that
// protect unpushed and foreign work (real git, fake gh).
package wtland

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestValidatePushArgvAllowsOnlyExactShape(t *testing.T) {
	t.Parallel()
	const (
		remote = "origin"
		branch = "numeric-fk-1"
	)
	require.Equal(t,
		[]string{
			"-c", "push.followTags=false", "push", remote,
			"refs/heads/numeric-fk-1:refs/heads/numeric-fk-1",
		},
		buildPushArgv(remote, branch, false))
	for _, setUpstream := range []bool{false, true} {
		argv := buildPushArgv(remote, branch, setUpstream)
		require.NoError(t, validatePushArgv(argv, remote, branch, setUpstream))
	}

	mutate := func(base []string, f func([]string) []string) []string {
		cp := append([]string(nil), base...)
		return f(cp)
	}
	appendTo := func(arg string) func([]string) []string {
		return func(a []string) []string { return append(a, arg) }
	}
	replaceLast := func(arg string) func([]string) []string {
		return func(a []string) []string {
			a[len(a)-1] = arg
			return a
		}
	}
	refspec := "refs/heads/numeric-fk-1:refs/heads/numeric-fk-1"
	mutants := map[string]func(bool) []string{
		"append --force": func(u bool) []string {
			return mutate(buildPushArgv(remote, branch, u), appendTo("--force"))
		},
		"append -f": func(u bool) []string {
			return mutate(buildPushArgv(remote, branch, u), appendTo("-f"))
		},
		"append --force-with-lease": func(u bool) []string {
			return mutate(buildPushArgv(remote, branch, u),
				appendTo("--force-with-lease"))
		},
		"append --force-with-lease=ref": func(u bool) []string {
			return mutate(buildPushArgv(remote, branch, u),
				appendTo("--force-with-lease="+refspec))
		},
		"append --force-if-includes": func(u bool) []string {
			return mutate(buildPushArgv(remote, branch, u),
				appendTo("--force-if-includes"))
		},
		"append --mirror": func(u bool) []string {
			return mutate(buildPushArgv(remote, branch, u), appendTo("--mirror"))
		},
		"append --delete": func(u bool) []string {
			return mutate(buildPushArgv(remote, branch, u), appendTo("--delete"))
		},
		"append -d": func(u bool) []string {
			return mutate(buildPushArgv(remote, branch, u), appendTo("-d"))
		},
		"append --tags": func(u bool) []string {
			return mutate(buildPushArgv(remote, branch, u), appendTo("--tags"))
		},
		"append --follow-tags": func(u bool) []string {
			return mutate(buildPushArgv(remote, branch, u),
				appendTo("--follow-tags"))
		},
		"append --all": func(u bool) []string {
			return mutate(buildPushArgv(remote, branch, u), appendTo("--all"))
		},
		"append --branches": func(u bool) []string {
			return mutate(buildPushArgv(remote, branch, u), appendTo("--branches"))
		},
		"append --prune": func(u bool) []string {
			return mutate(buildPushArgv(remote, branch, u), appendTo("--prune"))
		},
		"plus refspec": func(u bool) []string {
			return mutate(buildPushArgv(remote, branch, u),
				replaceLast("+"+refspec))
		},
		"delete refspec": func(u bool) []string {
			return mutate(buildPushArgv(remote, branch, u),
				replaceLast(":refs/heads/numeric-fk-1"))
		},
		"other target refspec": func(u bool) []string {
			return mutate(buildPushArgv(remote, branch, u),
				replaceLast("refs/heads/numeric-fk-1:refs/heads/other"))
		},
		"second refspec": func(u bool) []string {
			return mutate(buildPushArgv(remote, branch, u),
				appendTo("refs/heads/x:refs/heads/x"))
		},
		"append --atomic": func(u bool) []string {
			return mutate(buildPushArgv(remote, branch, u), appendTo("--atomic"))
		},
		"drop remote": func(u bool) []string {
			return mutate(buildPushArgv(remote, branch, u),
				func(a []string) []string {
					out := append([]string(nil), a[:len(a)-2]...)
					return append(out, a[len(a)-1])
				})
		},
	}
	for name, mk := range mutants {
		for _, setUpstream := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/setUpstream=%v", name, setUpstream),
				func(t *testing.T) {
					t.Parallel()
					err := validatePushArgv(mk(setUpstream), remote, branch, setUpstream)
					require.Error(t, err)
					require.Contains(t, err.Error(), "refusing to push")
				})
		}
	}
}

func TestValidateDeleteArgvMutantsRefused(t *testing.T) {
	t.Parallel()
	const branch = "numeric-fk-1"
	require.NoError(t, validateDeleteRemoteArgv(
		[]string{"origin", "--delete", "refs/heads/" + branch}, "origin", branch))
	require.NoError(t, validateDeleteLocalArgv([]string{"branch", "-D", branch}, branch))

	for _, mutant := range [][]string{
		{"origin", "--delete", "+" + "refs/heads/" + branch},
		{"origin", "--force", "--delete", "refs/heads/" + branch},
		{"origin", "--delete", "refs/heads/other"},
		{"origin", "--delete", "refs/heads/" + branch, "--force"},
	} {
		argv := mutant
		t.Run("remote/"+strings.Join(argv, " "), func(t *testing.T) {
			t.Parallel()
			require.Error(t, validateDeleteRemoteArgv(argv, "origin", branch))
		})
	}
	for _, mutant := range [][]string{
		{"branch", "-D", "--force", branch},
		{"branch", "-D", "other"},
		{"branch", "-d", branch},
		{"branch", "-D", branch, "extra"},
	} {
		argv := mutant
		t.Run("local/"+strings.Join(argv, " "), func(t *testing.T) {
			t.Parallel()
			require.Error(t, validateDeleteLocalArgv(argv, branch))
		})
	}
}

func TestParseRepoFromRemoteURL(t *testing.T) {
	t.Parallel()
	ok := map[string]string{
		"https://github.com/acme/demo.git":   "acme/demo",
		"https://github.com/acme/demo":       "acme/demo",
		"git@github.com:acme/demo.git":       "acme/demo",
		"ssh://git@github.com/acme/demo.git": "acme/demo",
		"https://user@github.com/acme/demo/": "acme/demo",
		"http://github.com/acme/demo":        "acme/demo",
		"git://github.com/acme/demo.git":     "acme/demo",
		"ssh://git@github.com:22/acme/demo":  "acme/demo",
		"git@example.com:acme/demo.git":      "acme/demo",
		"github.com:acme/demo.git":           "acme/demo",
		"https://github.com/acme/demo.git/":  "acme/demo",
	}
	for rawURL, want := range ok {
		t.Run(rawURL, func(t *testing.T) {
			t.Parallel()
			repo, valid := parseRepoFromRemoteURL(rawURL)
			require.True(t, valid, "expected %q to parse", rawURL)
			require.Equal(t, want, repo)
			require.Equal(t, want, repoFlagFromRemoteURL(rawURL))
		})
	}
	notOK := []string{
		"D:/tmp/remote.git",
		"/tmp/remote.git",
		"../remote.git",
		"file:///tmp/remote.git",
		"https://github.com/acme",
		"C:\\tmp\\remote.git",
	}
	for _, rawURL := range notOK {
		t.Run(rawURL, func(t *testing.T) {
			t.Parallel()
			repo, valid := parseRepoFromRemoteURL(rawURL)
			require.False(t, valid, "expected %q to be refused", rawURL)
			require.Empty(t, repo)
			require.Empty(t, repoFlagFromRemoteURL(rawURL))
		})
	}
}

func TestPublishPolicyMissingErrorNamesExactSetting(t *testing.T) {
	t.Parallel()
	err := publishPolicyMissingError("push")
	require.Error(t, err)
	text := err.Error()
	for _, want := range []string{
		"options.worktree.publish",
		"remotes",
		"branch_patterns",
		"land_into",
		"global config",
	} {
		require.Contains(t, text, want)
	}
	require.True(t, strings.HasPrefix(text, "rush worktree push: "))
}

// --match-head names the pushed commit, but the lane has one more: landing
// would delete it together with the branch.
func TestLandRefusesUnpushedLaneCommits(t *testing.T) {
	f := wlNewLandBed(t, wlStandardDoc())
	require.NoError(t, os.WriteFile(filepath.Join(f.lane, "more.txt"), []byte("x\n"), 0o644))
	wlGit(t, f.lane, "add", ".")
	wlGit(t, f.lane, "commit", "-q", "-m", "unpushed")
	before := wlSnapshot(t, f.main, f.bare)

	_, err := wlRun(t, NewLandCmd(wlProbe), f.main, "numeric-fk-1",
		"--pr", "7", "--match-head", f.laneHead)
	require.ErrorContains(t, err, "commits that are not in PR #7")
	require.Zero(t, f.gh.callsWith(t, "pr merge"))
	require.Equal(t, before, wlSnapshot(t, f.main, f.bare))
}

// A land that stopped after the merge is finished by the same command.
func TestLandFinishesTheCleanupOfAMergedPR(t *testing.T) {
	f := wlNewLandBed(t, wlStandardDoc())
	f.gh.setView(t, "MERGED", "numeric-fk-1", "develop", f.laneHead,
		"https://github.com/acme/demo/pull/7")
	f.gh.setFile(t, "view.json", strings.TrimSuffix(strings.TrimSpace(wlReadFile(t, filepath.Join(f.gh.dir, "view.json"))), "}")+
		`,"mergeCommit":{"oid":"`+wlFakeTip+`"}}`)

	_, err := wlRun(t, NewLandCmd(wlProbe), f.main, "numeric-fk-1", "--pr", "7")
	require.NoError(t, err)
	require.Zero(t, f.gh.callsWith(t, "pr merge"))
	require.NoDirExists(t, f.lane)
}

// Someone pushed to the lane branch after the landed commit: their work stays.
func TestLandKeepsARemoteBranchThatMoved(t *testing.T) {
	f := wlNewLandBed(t, wlStandardDoc())
	wlGit(t, f.main, "push", "-q", "--force", "origin", "develop:refs/heads/numeric-fk-1")

	_, err := wlRun(t, NewLandCmd(wlProbe), f.main, "numeric-fk-1", "--pr", "7")
	require.ErrorContains(t, err, "someone pushed to it")
	require.NotEmpty(t, wlGit(t, f.bare, "for-each-ref", "refs/heads/numeric-fk-1"))
	require.DirExists(t, f.lane)
	require.Contains(t, wlAuditLines(t, f.main)[0], "merged_cleanup_failed")
}

// A run that starts while the merge is in progress keeps its worktree.
func TestLandChecksForALiveRunAgainBeforeCleanup(t *testing.T) {
	f := wlNewLandBed(t, wlStandardDoc())
	calls := 0
	probe := func(context.Context, string, string) (string, string, error) {
		calls++
		if calls > 1 {
			return "late", "rush sessions kill late", nil
		}
		return "", "", nil
	}
	_, err := wlRun(t, NewLandCmd(probe), f.main, "numeric-fk-1", "--pr", "7")
	require.ErrorContains(t, err, "has a live run: session late")
	require.DirExists(t, f.lane)
}
