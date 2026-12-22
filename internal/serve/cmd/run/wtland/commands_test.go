// Command-level integration tests for `rush worktree push|pr|land`
// against real local git repositories, a fake gh and an argv-recording
// git shim. No network is used anywhere. Tests here use t.Setenv (to
// prepend the fake binaries to PATH) and therefore must NOT be
// parallel. Style note: for `pr` the remote URL is switched to the
// GitHub form after pushing (gh makes no network call in these paths,
// so gh log lines carry --repo acme/demo); for `land` the remote stays
// the local bare URL because cleanup needs offline ls-remote/push, so
// land gh log lines carry NO --repo.
package wtland

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdtest"
	sessionlock "github.com/PHPCraftdream/rush/internal/session/proc/sessionlock"
	"github.com/stretchr/testify/require"
)

func TestPublishDefaultOffRefusesAllThree(t *testing.T) {
	main, bare := wlMakeRepo(t)
	wlAddLane(t, main, "numeric-fk-1")
	gh := wlFakeGH(t)
	cmdtest.RestoreWorkingDir(t)

	before := wlSnapshot(t, main, bare)

	_, pushErr := wlRun(t, NewPushCmd(wlProbe), main, "numeric-fk-1")
	require.Error(t, pushErr)
	_, prErr := wlRun(t, NewPRCmd(), main,
		"numeric-fk-1", "--title", "T", "--body", "B")
	require.Error(t, prErr)
	_, landErr := wlRun(t, NewLandCmd(wlProbe), main, "numeric-fk-1", "--pr", "7")
	require.Error(t, landErr)

	for _, err := range []error{pushErr, prErr, landErr} {
		text := err.Error()
		require.Contains(t, text, "options.worktree.publish")
		require.Contains(t, text, "remotes")
		require.Contains(t, text, "branch_patterns")
		require.Contains(t, text, "land_into")
	}
	require.Equal(t, before, wlSnapshot(t, main, bare))
	require.NoFileExists(t, filepath.Join(main, ".rush", "audit", "publish.jsonl"))
	require.Empty(t, gh.logLines(t))
	require.Empty(t, wlGit(t, bare, "for-each-ref", "refs/heads/numeric-fk-1"))
}

func TestPushHappyPathRecordsArgvAndAudit(t *testing.T) {
	main, bare := wlMakeRepo(t)
	_, laneHead := wlAddLane(t, main, "numeric-fk-1")
	gh := wlFakeGH(t)
	gitLog := wlInstallGitShim(t)
	wlWriteGlobalConfig(t, wlStandardDoc())
	cmdtest.RestoreWorkingDir(t)

	out, err := wlRun(t, NewPushCmd(wlProbe), main, "numeric-fk-1")
	require.NoError(t, err)
	require.Contains(t, out, "pushed numeric-fk-1 to origin")
	require.Contains(t, out, laneHead)

	remoteRef := wlGit(t, bare, "for-each-ref",
		"refs/heads/numeric-fk-1", "--format=%(objectname)")
	require.Equal(t, laneHead, remoteRef)

	lines := wlReadLog(t, gitLog)
	var pushLines []string
	for _, line := range lines {
		if strings.Contains(line, "push.followTags=false push") {
			pushLines = append(pushLines, line)
		}
	}
	require.Len(t, pushLines, 1)
	require.Equal(t,
		"-c push.followTags=false push origin "+
			"refs/heads/numeric-fk-1:refs/heads/numeric-fk-1",
		pushLines[0])
	for _, line := range lines {
		require.NotContains(t, line, "--force")
		require.NotContains(t, line, "+")
		require.NotContains(t, line, "--tags")
		require.NotContains(t, line, "--delete")
		require.NotContains(t, line, "--mirror")
	}

	auditLines := wlAuditLines(t, main)
	require.Len(t, auditLines, 1)
	var entry map[string]any
	require.NoError(t, json.Unmarshal([]byte(auditLines[0]), &entry))
	require.Equal(t, "push", entry["command"])
	require.Equal(t, "numeric-fk-1", entry["slug"])
	require.Equal(t, "numeric-fk-1", entry["branch"])
	require.Equal(t, "origin", entry["remote"])
	require.Equal(t, laneHead, entry["sha"])
	require.Nil(t, entry["pr"])
	require.Equal(t, "pushed", entry["result"])
	ts, ok := entry["ts"].(string)
	require.True(t, ok)
	_, timeErr := time.Parse(time.RFC3339Nano, ts)
	require.NoError(t, timeErr)
	require.Empty(t, gh.logLines(t))
}

func TestPushSetUpstreamJSON(t *testing.T) {
	main, _ := wlMakeRepo(t)
	wlAddLane(t, main, "numeric-fk-1")
	gitLog := wlInstallGitShim(t)
	wlWriteGlobalConfig(t, wlStandardDoc())
	cmdtest.RestoreWorkingDir(t)

	out, err := wlRun(t, NewPushCmd(wlProbe), main,
		"numeric-fk-1", "--set-upstream", "--json")
	require.NoError(t, err)
	var payload map[string]any
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(out)), &payload))
	require.Equal(t, true, payload["set_upstream"])
	require.Equal(t, "pushed", payload["result"])
	require.Equal(t, "origin", payload["remote"])

	var upstreamLines []string
	for _, line := range wlReadLog(t, gitLog) {
		if strings.Contains(line, "push.followTags=false push") {
			upstreamLines = append(upstreamLines, line)
		}
	}
	require.Len(t, upstreamLines, 1)
	require.Contains(t, upstreamLines[0], "--set-upstream")
}

// TestPushRefusalsChangeNothing proves every push refusal happens
// before any mutation: the repository snapshot is byte-identical, no
// audit file appears and no push runs.
func TestPushRefusalsChangeNothing(t *testing.T) {
	auditBlockedDoc := wlPublishDoc([]string{"origin"},
		[]string{"numeric-fk-*"}, []string{"develop"}, "blocked/publish.jsonl")
	cases := []struct {
		name     string
		laneSlug string
		argSlug  string
		args     []string
		doc      string
		fragment string
		setup    func(t *testing.T, main, bare string)
	}{
		{
			name: "dirty lane", laneSlug: "numeric-fk-1", argSlug: "numeric-fk-1",
			doc: wlStandardDoc(), fragment: "uncommitted",
			setup: func(t *testing.T, main, bare string) {
				require.NoError(t, os.WriteFile(
					filepath.Join(main, "worktrees", "numeric-fk-1",
						"untracked.txt"),
					[]byte("x\n"), 0o644))
			},
		},
		{
			name: "live session lock", laneSlug: "numeric-fk-1",
			argSlug: "numeric-fk-1", doc: wlStandardDoc(),
			fragment: "live run",
			setup: func(t *testing.T, main, bare string) {
				lock, err := sessionlock.TryAcquireSessionLock(
					filepath.Join(main, ".rush"), "numeric-fk-1")
				require.NoError(t, err)
				t.Cleanup(func() { _ = lock.Release() })
			},
		},
		{
			name: "detached head", laneSlug: "numeric-fk-1",
			argSlug: "numeric-fk-1", doc: wlStandardDoc(),
			fragment: "detached",
			setup: func(t *testing.T, main, bare string) {
				wlGit(t, filepath.Join(main, "worktrees", "numeric-fk-1"),
					"checkout", "-q", "--detach")
			},
		},
		{
			name: "remote not allowed", laneSlug: "numeric-fk-1",
			argSlug: "numeric-fk-1", args: []string{"--remote", "upstream"},
			doc: wlStandardDoc(), fragment: "not allowed by",
		},
		{
			name: "branch not allowed", laneSlug: "other-1",
			argSlug: "other-1", doc: wlStandardDoc(),
			fragment: "not allowed by",
		},
		{
			name: "unknown slug", laneSlug: "numeric-fk-1",
			argSlug: "missing", doc: wlStandardDoc(),
			fragment: "not a rush-managed worktree",
		},
		{
			name: "policy missing", laneSlug: "numeric-fk-1",
			argSlug: "numeric-fk-1", doc: "",
			fragment: "publishing is disabled",
		},
		{
			name: "audit file unwritable", laneSlug: "numeric-fk-1",
			argSlug: "numeric-fk-1", doc: auditBlockedDoc,
			fragment: "cannot write audit file",
			setup: func(t *testing.T, main, bare string) {
				require.NoError(t, os.WriteFile(
					filepath.Join(main, "blocked"), []byte("x"), 0o644))
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			main, bare := wlMakeRepo(t)
			wlAddLane(t, main, tc.laneSlug)
			if tc.setup != nil {
				tc.setup(t, main, bare)
			}
			if tc.doc != "" {
				wlWriteGlobalConfig(t, tc.doc)
			}
			wlFakeGH(t)
			cmdtest.RestoreWorkingDir(t)

			before := wlSnapshot(t, main, bare)
			_, err := wlRun(t, NewPushCmd(wlProbe), main,
				append([]string{tc.argSlug}, tc.args...)...)
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.fragment)
			require.Equal(t, before, wlSnapshot(t, main, bare))
			require.NoFileExists(t,
				filepath.Join(main, ".rush", "audit", "publish.jsonl"))
			ref := wlGit(t, bare, "for-each-ref",
				"refs/heads/"+tc.laneSlug)
			require.Empty(t, ref)
		})
	}
}

func TestPRHappyPathAndExistingPR(t *testing.T) {
	t.Run("created", func(t *testing.T) {
		main, bare := wlMakeRepo(t)
		_, laneHead := wlAddLane(t, main, "numeric-fk-1")
		wlPushLaneToBare(t, main, "numeric-fk-1")
		// Switch the remote to its GitHub form AFTER pushing: pr makes
		// no network call, it only reads the local tracking ref.
		wlGit(t, main, "remote", "set-url", "origin",
			"https://github.com/acme/demo.git")
		gh := wlFakeGH(t)
		wlWriteGlobalConfig(t, wlStandardDoc())
		cmdtest.RestoreWorkingDir(t)

		out, err := wlRun(t, NewPRCmd(), main,
			"numeric-fk-1", "--title", "Add FK", "--body", "Body text")
		require.NoError(t, err)
		require.Contains(t, out, "created PR #7")
		require.Contains(t, out, "https://github.com/acme/demo/pull/7")

		lines := gh.logLines(t)
		require.Len(t, lines, 2)
		require.Equal(t,
			"pr list --repo acme/demo --head numeric-fk-1 --state open "+
				"--json number,url", lines[0])
		// The fake gh logs multi-word arguments in quotes.
		require.Equal(t,
			`pr create --repo acme/demo --head numeric-fk-1 --base main `+
				`--title "Add FK" --body "Body text"`, lines[1])

		auditLines := wlAuditLines(t, main)
		require.Len(t, auditLines, 1)
		var entry map[string]any
		require.NoError(t, json.Unmarshal([]byte(auditLines[0]), &entry))
		require.Equal(t, "pr", entry["command"])
		require.Equal(t, float64(7), entry["pr"])
		require.Equal(t, "pr_created", entry["result"])
		require.Equal(t, laneHead, entry["sha"])
		_ = bare
	})

	t.Run("body-file draft base json", func(t *testing.T) {
		main, _ := wlMakeRepo(t)
		wlAddLane(t, main, "numeric-fk-1")
		wlPushLaneToBare(t, main, "numeric-fk-1")
		wlGit(t, main, "remote", "set-url", "origin",
			"https://github.com/acme/demo.git")
		gh := wlFakeGH(t)
		wlWriteGlobalConfig(t, wlStandardDoc())
		cmdtest.RestoreWorkingDir(t)

		bodyFile := filepath.Join(t.TempDir(), "body.md")
		require.NoError(t, os.WriteFile(bodyFile, []byte("# body\n"), 0o644))
		out, err := wlRun(t, NewPRCmd(), main, "numeric-fk-1",
			"--title", "Add FK", "--body-file", bodyFile,
			"--base", "develop", "--draft", "--json")
		require.NoError(t, err)
		var payload map[string]any
		require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(out)), &payload))
		require.Equal(t, float64(7), payload["pr"])
		require.Equal(t, "develop", payload["base"])
		require.Equal(t, true, payload["draft"])
		require.Equal(t, "pr_created", payload["result"])

		var createLines []string
		for _, line := range gh.logLines(t) {
			if strings.HasPrefix(line, "pr create") {
				createLines = append(createLines, line)
			}
		}
		require.Len(t, createLines, 1)
		require.Contains(t, createLines[0], "--body-file")
		require.Contains(t, createLines[0], "--draft")
		require.Contains(t, createLines[0], "--base develop")
	})

	t.Run("existing open PR", func(t *testing.T) {
		main, _ := wlMakeRepo(t)
		wlAddLane(t, main, "numeric-fk-1")
		wlPushLaneToBare(t, main, "numeric-fk-1")
		wlGit(t, main, "remote", "set-url", "origin",
			"https://github.com/acme/demo.git")
		gh := wlFakeGH(t)
		gh.setList(t, `[{"number":9,"url":"https://github.com/acme/demo/pull/9"}]`)
		wlWriteGlobalConfig(t, wlStandardDoc())
		cmdtest.RestoreWorkingDir(t)

		out, err := wlRun(t, NewPRCmd(), main,
			"numeric-fk-1", "--title", "Add FK", "--body", "B")
		require.NoError(t, err)
		require.Contains(t, out, "PR #9 already open")
		require.Contains(t, out, "https://github.com/acme/demo/pull/9")

		for _, line := range gh.logLines(t) {
			require.NotContains(t, line, "pr create")
		}
		require.Equal(t, 1, gh.callsWith(t, "pr list"))

		auditLines := wlAuditLines(t, main)
		require.Len(t, auditLines, 1)
		var entry map[string]any
		require.NoError(t, json.Unmarshal([]byte(auditLines[0]), &entry))
		require.Equal(t, float64(9), entry["pr"])
		require.Equal(t, "pr_exists", entry["result"])
	})
}

// TestPRRefusalsChangeNothing proves every pr refusal happens before
// gh pr create: the snapshot is byte-identical, no create call is
// logged and the audit file never appears.
func TestPRRefusalsChangeNothing(t *testing.T) {
	cases := []struct {
		name     string
		laneSlug string
		args     []string
		doc      string
		fragment string
		setup    func(t *testing.T, main, bare string)
	}{
		{
			name: "not pushed", laneSlug: "numeric-fk-1",
			args:     []string{"--title", "T", "--body", "B"},
			doc:      wlStandardDoc(),
			fragment: "not pushed",
		},
		{
			name: "branch not allowed", laneSlug: "other-1",
			args:     []string{"--title", "T", "--body", "B"},
			doc:      wlStandardDoc(),
			fragment: "not allowed by",
		},
		{
			name: "missing title", laneSlug: "numeric-fk-1",
			args: []string{"--body", "B"}, doc: wlStandardDoc(),
			fragment: "--title <text> is required",
			setup: func(t *testing.T, main, bare string) {
				wlPushLaneToBare(t, main, "numeric-fk-1")
			},
		},
		{
			name: "neither body nor body-file", laneSlug: "numeric-fk-1",
			args: []string{"--title", "T"}, doc: wlStandardDoc(),
			fragment: "exactly one of --body",
			setup: func(t *testing.T, main, bare string) {
				wlPushLaneToBare(t, main, "numeric-fk-1")
			},
		},
		{
			name: "both body and body-file", laneSlug: "numeric-fk-1",
			args:     []string{"--title", "T", "--body", "B", "--body-file", "x"},
			doc:      wlStandardDoc(),
			fragment: "exactly one of --body",
			setup: func(t *testing.T, main, bare string) {
				wlPushLaneToBare(t, main, "numeric-fk-1")
			},
		},
		{
			name: "unreadable body-file", laneSlug: "numeric-fk-1",
			args: []string{
				"--title", "T",
				"--body-file", filepath.Join("definitely", "missing.md"),
			},
			doc:      wlStandardDoc(),
			fragment: "cannot read --body-file",
			setup: func(t *testing.T, main, bare string) {
				wlPushLaneToBare(t, main, "numeric-fk-1")
			},
		},
		{
			name: "policy missing", laneSlug: "numeric-fk-1",
			args:     []string{"--title", "T", "--body", "B"},
			doc:      "",
			fragment: "publishing is disabled",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			main, bare := wlMakeRepo(t)
			wlAddLane(t, main, tc.laneSlug)
			if tc.setup != nil {
				tc.setup(t, main, bare)
			}
			if tc.doc != "" {
				wlWriteGlobalConfig(t, tc.doc)
			}
			gh := wlFakeGH(t)
			cmdtest.RestoreWorkingDir(t)

			before := wlSnapshot(t, main, bare)
			_, err := wlRun(t, NewPRCmd(), main,
				append([]string{tc.laneSlug}, tc.args...)...)
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.fragment)
			require.Equal(t, before, wlSnapshot(t, main, bare))
			for _, line := range gh.logLines(t) {
				require.NotContains(t, line, "pr create")
			}
			require.NoFileExists(t,
				filepath.Join(main, ".rush", "audit", "publish.jsonl"))
		})
	}
}

// wlNewLandBed builds the land test bed: main on main with a pushed
// develop branch, a lane numeric-fk-1 pushed to the local bare remote,
// the fake gh with default land view/checks payloads, the given policy
// document. The remote stays the local bare URL (see
// the package comment), so expected gh log lines carry no --repo.
type wlLandBed struct {
	main     string
	bare     string
	lane     string
	laneHead string
	gh       *ghFake
}

func wlNewLandBed(t *testing.T, doc string) *wlLandBed {
	t.Helper()
	main, bare := wlMakeRepo(t)
	wlGit(t, main, "branch", "develop")
	wlGit(t, main, "push", "-q", "origin", "develop")
	lane, laneHead := wlAddLane(t, main, "numeric-fk-1")
	wlPushLaneToBare(t, main, "numeric-fk-1")
	f := &wlLandBed{
		main: main, bare: bare, lane: lane, laneHead: laneHead,
		gh: wlFakeGH(t),
	}
	f.gh.setView(t, "OPEN", "numeric-fk-1", "develop", laneHead,
		"https://github.com/acme/demo/pull/7")
	f.gh.setVerify(t, "MERGED", wlFakeTip, "https://github.com/acme/demo/pull/7")
	f.gh.setFile(t, "create.out", "https://github.com/acme/demo/pull/7")
	if doc != "" {
		wlWriteGlobalConfig(t, doc)
	}
	cmdtest.RestoreWorkingDir(t)
	return f
}

// wlFakeTip is a fixed 40-hex sha the fake gh reports as merge commit.
const wlFakeTip = "1234567890abcdef1234567890abcdef12345678"

func TestLandHappyPath(t *testing.T) {
	f := wlNewLandBed(t, wlStandardDoc())

	out, err := wlRun(t, NewLandCmd(wlProbe), f.main, "numeric-fk-1",
		"--pr", "7", "--merge", "--require-checks", "--allow-fail", "slow")
	require.NoError(t, err)
	require.Contains(t, out, "target develop tip "+wlFakeTip)
	require.Contains(t, out, "removed worktree")
	require.Contains(t, out, "deleted local branch numeric-fk-1")
	require.Contains(t, out, "deleted remote branch origin/numeric-fk-1")

	_, statErr := os.Stat(f.lane)
	require.True(t, os.IsNotExist(statErr), "lane worktree dir must be gone")
	require.NotContains(t,
		wlGit(t, f.main, "worktree", "list", "--porcelain"), f.lane)
	_, branchErr := wlGitAllowFail(t, f.main,
		"show-ref", "--verify", "--quiet", "refs/heads/numeric-fk-1")
	require.Error(t, branchErr, "local lane branch must be deleted")
	require.Empty(t, wlGit(t, f.bare, "for-each-ref",
		"refs/heads/numeric-fk-1"))

	lines := f.gh.logLines(t)
	require.Len(t, lines, 4)
	require.Equal(t,
		"pr view 7 --json state,headRefName,baseRefName,headRefOid,url",
		lines[0])
	require.Equal(t,
		"pr checks 7 --json name,state,bucket", lines[1])
	require.Equal(t, 1, f.gh.callsWith(t, "pr checks"))
	require.Equal(t,
		"pr merge 7 --merge --match-head-commit "+f.laneHead, lines[2])
	require.Equal(t,
		"pr view 7 --json state,mergeCommit,url", lines[3])

	auditLines := wlAuditLines(t, f.main)
	require.Len(t, auditLines, 1)
	var entry map[string]any
	require.NoError(t, json.Unmarshal([]byte(auditLines[0]), &entry))
	require.Equal(t, "land", entry["command"])
	require.Equal(t, float64(7), entry["pr"])
	require.Equal(t, f.laneHead, entry["sha"])
	require.Equal(t, "landed", entry["result"])
}

func TestLandSquashMatchHeadAndJSON(t *testing.T) {
	t.Run("squash", func(t *testing.T) {
		f := wlNewLandBed(t, wlStandardDoc())
		_, err := wlRun(t, NewLandCmd(wlProbe), f.main, "numeric-fk-1",
			"--pr", "7", "--squash")
		require.NoError(t, err)
		var mergeLine string
		for _, line := range f.gh.logLines(t) {
			if strings.HasPrefix(line, "pr merge") {
				mergeLine = line
			}
		}
		require.Contains(t, mergeLine, "--squash")
		require.NotContains(t, mergeLine, "--merge ")
	})

	t.Run("match-head", func(t *testing.T) {
		f := wlNewLandBed(t, wlStandardDoc())
		_, err := wlRun(t, NewLandCmd(wlProbe), f.main, "numeric-fk-1",
			"--pr", "7", "--match-head", f.laneHead)
		require.NoError(t, err)
		var mergeLine string
		for _, line := range f.gh.logLines(t) {
			if strings.HasPrefix(line, "pr merge") {
				mergeLine = line
			}
		}
		require.Contains(t, mergeLine, "--match-head-commit "+f.laneHead)
	})

	t.Run("json", func(t *testing.T) {
		f := wlNewLandBed(t, wlStandardDoc())
		out, err := wlRun(t, NewLandCmd(wlProbe), f.main, "numeric-fk-1",
			"--pr", "7", "--json")
		require.NoError(t, err)
		var payload map[string]any
		require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(out)), &payload))
		require.Equal(t, "landed", payload["result"])
		require.Equal(t, wlFakeTip, payload["target_tip"])
		require.Equal(t, wlFakeTip, payload["merge_commit"])
		require.Equal(t, true, payload["remote_branch_deleted"])
		require.Equal(t, true, payload["worktree_removed"])
	})
}

// TestLandNeverTrustsExitCodeOrState: a lying exit code must not be
// mistaken for success, and a non-zero merge exit must not abort a
// verified MERGED state.
func TestLandNeverTrustsExitCodeOrState(t *testing.T) {
	t.Run("exit 0 but state not MERGED", func(t *testing.T) {
		f := wlNewLandBed(t, wlStandardDoc())
		f.gh.setVerify(t, "OPEN", wlFakeTip, "https://github.com/acme/demo/pull/7")
		f.gh.setMergeExit(t, "0")
		before := wlSnapshot(t, f.main, f.bare)

		_, err := wlRun(t, NewLandCmd(wlProbe), f.main, "numeric-fk-1", "--pr", "7")
		require.Error(t, err)
		require.Contains(t, err.Error(), "not MERGED")

		require.DirExists(t, f.lane)
		// git prints forward slashes in porcelain output on Windows.
		require.Contains(t,
			wlGit(t, f.main, "worktree", "list", "--porcelain"),
			filepath.ToSlash(f.lane))
		_, branchErr := wlGitAllowFail(t, f.main,
			"show-ref", "--verify", "--quiet", "refs/heads/numeric-fk-1")
		require.NoError(t, branchErr)
		require.NotEmpty(t, wlGit(t, f.bare, "for-each-ref",
			"refs/heads/numeric-fk-1"))

		// The audit sink is legitimately opened before the merge (and
		// stays empty), so the after-snapshot carries an empty --audit--
		// section; strip it before comparing against the pre-run
		// snapshot, and assert the emptiness explicitly.
		after := wlSnapshot(t, f.main, f.bare)
		after = strings.TrimSuffix(after, "\n--audit--\n")
		require.Equal(t, before, after)
		audit := wlAuditLines(t, f.main)
		require.Empty(t, audit)
	})

	t.Run("exit 1 with verified MERGED", func(t *testing.T) {
		f := wlNewLandBed(t, wlStandardDoc())
		f.gh.setMergeExit(t, "1")
		_, err := wlRun(t, NewLandCmd(wlProbe), f.main, "numeric-fk-1",
			"--pr", "7", "--require-checks", "--allow-fail", "slow")
		require.NoError(t, err)
		require.Contains(t,
			wlAuditLines(t, f.main)[0], `"result":"landed"`)
	})
}

// TestLandRefusalsChangeNothing proves every land refusal happens
// before gh pr merge: snapshot byte-identical, branches intact, no
// merge call and no audit line.
func TestLandRefusalsChangeNothing(t *testing.T) {
	noLandIntoDoc := wlPublishDoc([]string{"origin"}, []string{"numeric-fk-*"},
		nil, "")
	cases := []struct {
		name     string
		laneSlug string
		args     []string
		doc      string
		fragment string
		view     func(t *testing.T, f *wlLandBed)
		checks   func(t *testing.T, f *wlLandBed)
		setup    func(t *testing.T, f *wlLandBed)
	}{
		{
			name: "target main with empty land_into", laneSlug: "numeric-fk-1",
			args: []string{"--pr", "7"}, doc: noLandIntoDoc,
			fragment: "land_into",
			view: func(t *testing.T, f *wlLandBed) {
				f.gh.setView(t, "OPEN", "numeric-fk-1", "main", f.laneHead,
					"https://github.com/acme/demo/pull/7")
			},
		},
		{
			name: "target not in land_into", laneSlug: "numeric-fk-1",
			args: []string{"--pr", "7"}, doc: wlStandardDoc(),
			fragment: "land_into",
			view: func(t *testing.T, f *wlLandBed) {
				f.gh.setView(t, "OPEN", "numeric-fk-1", "release", f.laneHead,
					"https://github.com/acme/demo/pull/7")
			},
		},
		{
			name: "dirty lane", laneSlug: "numeric-fk-1",
			args: []string{"--pr", "7"}, doc: wlStandardDoc(),
			fragment: "uncommitted",
			setup: func(t *testing.T, f *wlLandBed) {
				require.NoError(t, os.WriteFile(
					filepath.Join(f.lane, "untracked.txt"), []byte("x\n"), 0o644))
			},
		},
		{
			name: "default branch unknown", laneSlug: "numeric-fk-1",
			args: []string{"--pr", "7"}, doc: noLandIntoDoc,
			fragment: "land_into",
			setup: func(t *testing.T, f *wlLandBed) {
				wlGit(t, f.main, "remote", "set-head", "origin", "--delete")
			},
		},
		{
			name: "live session", laneSlug: "numeric-fk-1",
			args: []string{"--pr", "7"}, doc: wlStandardDoc(),
			fragment: "live run",
			setup: func(t *testing.T, f *wlLandBed) {
				lock, err := sessionlock.TryAcquireSessionLock(
					filepath.Join(f.main, ".rush"), "numeric-fk-1")
				require.NoError(t, err)
				t.Cleanup(func() { _ = lock.Release() })
			},
		},
		{
			name: "branch not allowed", laneSlug: "other-1",
			args: []string{"--pr", "7"}, doc: wlStandardDoc(),
			fragment: "not allowed by",
			setup: func(t *testing.T, f *wlLandBed) {
				wlAddLane(t, f.main, "other-1")
				wlPushLaneToBare(t, f.main, "other-1")
			},
		},
		{
			name: "PR head branch mismatch", laneSlug: "numeric-fk-1",
			args: []string{"--pr", "7"}, doc: wlStandardDoc(),
			fragment: "head branch",
			view: func(t *testing.T, f *wlLandBed) {
				f.gh.setView(t, "OPEN", "other", "develop", f.laneHead,
					"https://github.com/acme/demo/pull/7")
			},
		},
		{
			name: "PR head commit mismatch", laneSlug: "numeric-fk-1",
			args: []string{"--pr", "7"}, doc: wlStandardDoc(),
			fragment: "does not match expected",
			view: func(t *testing.T, f *wlLandBed) {
				f.gh.setView(t, "OPEN", "numeric-fk-1", "develop", wlFakeTip,
					"https://github.com/acme/demo/pull/7")
			},
		},
		{
			name: "PR state CLOSED", laneSlug: "numeric-fk-1",
			args: []string{"--pr", "7"}, doc: wlStandardDoc(),
			fragment: "not OPEN",
			view: func(t *testing.T, f *wlLandBed) {
				f.gh.setView(t, "CLOSED", "numeric-fk-1", "develop", f.laneHead,
					"https://github.com/acme/demo/pull/7")
			},
		},
		{
			name: "checks pending", laneSlug: "numeric-fk-1",
			args: []string{"--pr", "7", "--require-checks"},
			doc:  wlStandardDoc(), fragment: "not green",
			checks: func(t *testing.T, f *wlLandBed) {
				f.gh.setChecks(t,
					`[{"name":"build","state":"PENDING","bucket":"pending"}]`)
			},
		},
		{
			name: "checks failed not allowed", laneSlug: "numeric-fk-1",
			args: []string{"--pr", "7", "--require-checks"},
			doc:  wlStandardDoc(), fragment: "not green",
			checks: func(t *testing.T, f *wlLandBed) {
				f.gh.setChecks(t,
					`[{"name":"build","state":"SUCCESS","bucket":"pass"},`+
						`{"name":"slow","state":"FAILURE","bucket":"fail"}]`)
			},
		},
		{
			name: "checks empty", laneSlug: "numeric-fk-1",
			args: []string{"--pr", "7", "--require-checks"},
			doc:  wlStandardDoc(), fragment: "no checks",
			checks: func(t *testing.T, f *wlLandBed) {
				f.gh.setChecks(t, `[]`)
			},
		},
		{
			name: "both merge and squash", laneSlug: "numeric-fk-1",
			args:     []string{"--pr", "7", "--merge", "--squash"},
			doc:      wlStandardDoc(),
			fragment: "not both",
		},
		{
			name: "pr missing", laneSlug: "numeric-fk-1",
			args:     []string{},
			doc:      wlStandardDoc(),
			fragment: "--pr <n> is required",
		},
		{
			name: "policy missing", laneSlug: "numeric-fk-1",
			args: []string{"--pr", "7"}, doc: "",
			fragment: "publishing is disabled",
		},
		{
			name: "invalid match-head", laneSlug: "numeric-fk-1",
			args: []string{"--pr", "7", "--match-head", "abc"},
			doc:  wlStandardDoc(), fragment: "40-hex",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := wlNewLandBed(t, tc.doc)
			if tc.view != nil {
				tc.view(t, f)
			}
			if tc.checks != nil {
				tc.checks(t, f)
			}
			if tc.setup != nil {
				tc.setup(t, f)
			}
			before := wlSnapshot(t, f.main, f.bare)

			_, err := wlRun(t, NewLandCmd(wlProbe), f.main,
				append([]string{tc.laneSlug}, tc.args...)...)
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.fragment)

			require.Equal(t, before, wlSnapshot(t, f.main, f.bare))
			require.DirExists(t, f.lane)
			_, branchErr := wlGitAllowFail(t, f.main,
				"show-ref", "--verify", "--quiet", "refs/heads/"+tc.laneSlug)
			require.NoError(t, branchErr)
			require.NotEmpty(t, wlGit(t, f.bare, "for-each-ref",
				"refs/heads/"+tc.laneSlug))
			for _, line := range f.gh.logLines(t) {
				require.NotContains(t, line, "pr merge")
			}
			require.NoFileExists(t,
				filepath.Join(f.main, ".rush", "audit", "publish.jsonl"))
		})
	}
}

// auditProbeWriter fails the test (records a violation) if success
// output is written before the audit line exists on disk.
type auditProbeWriter struct {
	t         *testing.T
	main      string
	violation string
	buf       bytes.Buffer
}

func (w *auditProbeWriter) Write(p []byte) (int, error) {
	audit := filepath.Join(w.main, ".rush", "audit", "publish.jsonl")
	data, err := os.ReadFile(audit)
	if err != nil || len(strings.TrimSpace(string(data))) == 0 {
		w.violation = "success output written before the audit line existed"
	}
	return w.buf.Write(p)
}

func TestAuditWrittenBeforeSuccessOutput(t *testing.T) {
	main, bare := wlMakeRepo(t)
	wlAddLane(t, main, "numeric-fk-1")
	wlWriteGlobalConfig(t, wlStandardDoc())
	cmdtest.RestoreWorkingDir(t)

	probe := &auditProbeWriter{t: t, main: main}
	_, err := wlRunWithOut(t, NewPushCmd(wlProbe), main, probe, "numeric-fk-1")
	require.NoError(t, err)
	require.Empty(t, probe.violation)
	require.Len(t, wlAuditLines(t, main), 1)
	require.NotEmpty(t, wlGit(t, bare, "for-each-ref",
		"refs/heads/numeric-fk-1"))
}

func TestProjectConfigCannotEnablePublish(t *testing.T) {
	main, bare := wlMakeRepo(t)
	wlAddLane(t, main, "numeric-fk-1")
	wlFakeGH(t)
	// A project rush.json with the publish block must NOT enable
	// publishing: only the global config slots are consulted.
	require.NoError(t, os.WriteFile(filepath.Join(main, "rush.json"),
		[]byte(wlStandardDoc()), 0o644))
	cmdtest.RestoreWorkingDir(t)

	before := wlSnapshot(t, main, bare)
	_, err := wlRun(t, NewPushCmd(wlProbe), main, "numeric-fk-1")
	require.Error(t, err)
	require.Contains(t, err.Error(), "publishing is disabled")
	require.Contains(t, err.Error(), "options.worktree.publish")
	require.Equal(t, before, wlSnapshot(t, main, bare))
}
