// Command-level tests for `rush worktree commit` against real temp git
// repositories. Every command execution (and the --cwd chdir it
// performs) is serialized with a package-level mutex because ResolveCwd
// chdirs the whole process; parallel tests hold that mutex only across
// the Execute call.
package wtcommit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/stretchr/testify/require"
)

// cmdMutex serializes every commit-command execution (which chdirs the
// process via --cwd) and any other cwd-sensitive work.
var cmdMutex sync.Mutex

// wtcGit runs one git command in dir and requires success, returning the
// trimmed combined output.
func wtcGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := platform.Command(t.Context(), "git", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "git %s in %s failed: %s", strings.Join(args, " "), dir, out)
	return strings.TrimSpace(string(out))
}

// wtcGitRaw runs one git command in dir, requires success, and returns
// the RAW combined output (no trimming), for byte-exact assertions.
func wtcGitRaw(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := platform.Command(t.Context(), "git", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "git %s in %s failed: %s", strings.Join(args, " "), dir, out)
	return string(out)
}

// wtcWrite writes a file, creating parent directories as needed.
func wtcWrite(t *testing.T, path, content string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
}

// wtcAddLane creates a rush-shaped worktree under <main>/worktrees/<slug>
// and returns the lane path.
func wtcAddLane(t *testing.T, main, slug string) string {
	t.Helper()
	lane := filepath.Join(main, "worktrees", slug)
	require.NoError(t, os.MkdirAll(filepath.Join(main, "worktrees"), 0o755))
	wtcGit(t, main, "worktree", "add", "-q", "-b", slug, lane)
	return lane
}

// wtcFixture builds one base repo: main checkout with an initial commit,
// a .gitignore ignoring worktrees/, .rush/ and ignored.log, and a
// task-a lane with a.txt, b.txt, del.txt, old.txt committed.
func wtcFixture(t *testing.T) (main, lane string) {
	t.Helper()
	base, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	main = filepath.Join(base, "main")
	require.NoError(t, os.MkdirAll(main, 0o755))
	wtcGit(t, base, "init", "-q", filepath.Base(main))
	// Re-init from inside main so config lands in the right repo on
	// every platform.
	wtcGit(t, main, "init", "-q")
	hooks := filepath.ToSlash(filepath.Join(main, ".git", "hooks"))
	excludes := filepath.ToSlash(filepath.Join(main, ".git", "empty-excludes"))
	wtcWrite(t, filepath.Join(main, ".git", "empty-excludes"), "")
	wtcGit(t, main, "config", "user.email", "test@example.com")
	wtcGit(t, main, "config", "user.name", "test")
	wtcGit(t, main, "config", "core.autocrlf", "false")
	wtcGit(t, main, "config", "commit.gpgsign", "false")
	wtcGit(t, main, "config", "core.hooksPath", hooks)
	wtcGit(t, main, "config", "core.excludesFile", excludes)
	wtcWrite(t, filepath.Join(main, "README.md"), "x\n")
	wtcWrite(t, filepath.Join(main, ".gitignore"), "worktrees/\n.rush/\nignored.log\n")
	wtcGit(t, main, "add", ".")
	wtcGit(t, main, "commit", "-q", "-m", "init")

	lane = wtcAddLane(t, main, "task-a")
	wtcWrite(t, filepath.Join(lane, "a.txt"), "a\n")
	wtcWrite(t, filepath.Join(lane, "b.txt"), "b\n")
	wtcWrite(t, filepath.Join(lane, "del.txt"), "del\n")
	wtcWrite(t, filepath.Join(lane, "old.txt"), "old\n")
	wtcGit(t, lane, "add", ".")
	wtcGit(t, lane, "commit", "-q", "-m", "lane init")
	return main, lane
}

// runCommit executes `rush worktree commit` against a fresh copy of the
// command, holding the package mutex across Execute. It prepends
// --cwd mainRoot, captures stdout/stderr, and asserts the process cwd is
// restored afterwards.
func runCommit(t *testing.T, mainRoot string, args ...string) (string, string, error) {
	t.Helper()
	idle := func(context.Context, string, string) (string, string, error) { return "", "", nil }
	return runCommitLive(t, idle, mainRoot, args...)
}

// runCommitLive is runCommit with the given live-run probe.
func runCommitLive(t *testing.T, live LiveProbe, mainRoot string, args ...string) (string, string, error) {
	t.Helper()
	cmdMutex.Lock()
	defer cmdMutex.Unlock()
	wd, err := os.Getwd()
	require.NoError(t, err)

	cmd := NewCommitCmd(live)
	cmd.Flags().StringP("cwd", "c", "", "")
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true
	var outBuf, errBuf bytes.Buffer
	cmd.SetOut(&outBuf)
	cmd.SetErr(&errBuf)
	cmd.SetContext(t.Context())
	cmd.SetArgs(append([]string{"--cwd", mainRoot}, args...))
	execErr := cmd.Execute()

	gotWd, wdErr := os.Getwd()
	require.NoError(t, wdErr)
	require.Equal(t, wd, gotWd, "process cwd must be restored after the command")
	return outBuf.String(), errBuf.String(), execErr
}

// wtcFingerprint captures every observable bit of repo state a refusal
// must leave untouched.
type wtcFingerprint struct {
	refs   string
	head   string
	index  string
	status string
	files  map[string]string
}

// wtcFingerprintOf collects refs in main, lane HEAD, lane index, lane
// worktree (skipping .git and .rush, whose lock files Windows
// byte-locks while a session lock is held).
func wtcFingerprintOf(t *testing.T, main, lane string) wtcFingerprint {
	t.Helper()
	fp := wtcFingerprint{
		refs:   wtcGit(t, main, "for-each-ref", "--format=%(refname) %(objectname)"),
		head:   wtcGit(t, lane, "rev-parse", "HEAD"),
		index:  wtcGitRaw(t, lane, "ls-files", "--stage"),
		status: wtcGitRaw(t, lane, "status", "--porcelain=v1", "-z", "--untracked-files=all"),
		files:  map[string]string{},
	}
	require.NoError(t, filepath.WalkDir(lane, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == ".git" || d.Name() == ".rush" {
				return filepath.SkipDir
			}
			return nil
		}
		rel, err := filepath.Rel(lane, path)
		if err != nil {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		fp.files[rel] = string(data)
		return nil
	}))
	return fp
}

// wtcRequireUnchanged asserts two fingerprints are identical.
func wtcRequireUnchanged(t *testing.T, before, after wtcFingerprint) {
	t.Helper()
	require.Equal(t, before.refs, after.refs, "refs changed")
	require.Equal(t, before.head, after.head, "lane HEAD changed")
	require.Equal(t, before.index, after.index, "lane index changed")
	require.Equal(t, before.status, after.status, "lane status changed")
	require.Equal(t, before.files, after.files, "lane worktree files changed")
}

// wtcRefusalRunner runs one expected-refusal case and checks the error
// plus fingerprint invariance.
func wtcRefusalRunner(t *testing.T, main, lane string, fingerprint func() wtcFingerprint, args []string, wantContains []string) {
	t.Helper()
	before := fingerprint()
	stdout, _, err := runCommit(t, main, args...)
	require.Error(t, err)
	for _, want := range wantContains {
		require.Contains(t, err.Error(), want)
	}
	_, hasExitCode := err.(interface{ ExitCode() int })
	require.False(t, hasExitCode, "refusals must not carry an exit code")
	require.Empty(t, stdout)
	wtcRequireUnchanged(t, before, fingerprint())
}

var wtcShaRE = regexp.MustCompile(`^[0-9a-f]{40}$`)

func TestWorktreeCommitAllSelection(t *testing.T) {
	t.Parallel()
	main, lane := wtcFixture(t)
	wtcWrite(t, filepath.Join(lane, "README.md"), "modified\n")
	wtcWrite(t, filepath.Join(lane, "new.txt"), "new\n")
	wtcWrite(t, filepath.Join(lane, "файл.txt"), "utf\n")
	wtcWrite(t, filepath.Join(lane, "ignored.log"), "ignored\n")

	stdout, _, err := runCommit(t, main, "task-a", "--all", "-m", "all changes")
	require.NoError(t, err)

	sha := wtcGit(t, lane, "rev-parse", "HEAD")
	require.Regexp(t, wtcShaRE, sha)
	require.Contains(t, stdout, "committed "+sha)
	require.Contains(t, stdout, "branch task-a")
	require.Contains(t, stdout, "  M README.md")
	require.Contains(t, stdout, "  A new.txt")
	require.Contains(t, stdout, "  A файл.txt")
	require.NotContains(t, stdout, "ignored.log")
	ls := wtcGit(t, lane, "ls-files")
	require.NotContains(t, ls, "ignored.log")
	status := wtcGit(t, lane, "status", "--porcelain", "--untracked-files=all")
	require.NotContains(t, status, "ignored.log")
	require.Equal(t, "all changes", wtcGit(t, lane, "log", "-1", "--format=%s"))
}

func TestWorktreeCommitPathsStagesExactly(t *testing.T) {
	t.Parallel()
	main, lane := wtcFixture(t)
	wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
	wtcWrite(t, filepath.Join(lane, "b.txt"), "b2\n")
	require.NoError(t, os.Remove(filepath.Join(lane, "del.txt")))

	stdout, _, err := runCommit(t, main, "task-a", "--paths", "a.txt", "--paths", "del.txt", "-m", "subset")
	require.NoError(t, err)
	require.Contains(t, stdout, "  M a.txt")
	require.Contains(t, stdout, "  D del.txt")
	require.NotContains(t, stdout, "b.txt")

	diff := wtcGit(t, lane, "show", "--name-only", "--format=", "HEAD")
	require.ElementsMatch(t, []string{"a.txt", "del.txt"},
		strings.Fields(strings.ReplaceAll(diff, "\r", "")))
	require.Equal(t, "b\n", wtcGitRaw(t, lane, "show", ":b.txt"))
	require.Equal(t, "b\n", wtcGitRaw(t, lane, "show", "HEAD:b.txt"))
	require.Contains(t, wtcGitRaw(t, lane, "status", "--porcelain"), " M b.txt")
	require.NotContains(t, wtcGit(t, lane, "status", "--porcelain"), "a.txt")
	require.NotContains(t, wtcGit(t, lane, "status", "--porcelain"), "del.txt")
}

func TestWorktreeCommitPathsRefusalsChangeNothing(t *testing.T) {
	t.Parallel()
	t.Run("absolute", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcRefusalRunner(t, main, lane,
			func() wtcFingerprint { return wtcFingerprintOf(t, main, lane) },
			[]string{"task-a", "--paths", "/abs/path", "-m", "x"},
			[]string{"relative"})
	})
	t.Run("dotdot-escape", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcRefusalRunner(t, main, lane,
			func() wtcFingerprint { return wtcFingerprintOf(t, main, lane) },
			[]string{"task-a", "--paths", "../escape.txt", "-m", "x"},
			[]string{".."})
	})
	t.Run("nested-dotdot", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcRefusalRunner(t, main, lane,
			func() wtcFingerprint { return wtcFingerprintOf(t, main, lane) },
			[]string{"task-a", "--paths", "sub/../../x", "-m", "x"},
			[]string{".."})
	})
	t.Run("missing", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcRefusalRunner(t, main, lane,
			func() wtcFingerprint { return wtcFingerprintOf(t, main, lane) },
			[]string{"task-a", "--paths", "missing.txt", "-m", "x"},
			[]string{"does not exist"})
	})
	t.Run("ignored", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcWrite(t, filepath.Join(lane, "ignored.log"), "i\n")
		wtcRefusalRunner(t, main, lane,
			func() wtcFingerprint { return wtcFingerprintOf(t, main, lane) },
			[]string{"task-a", "--paths", "ignored.log", "-m", "x"},
			[]string{"ignored by .gitignore"})
	})
}

func TestWorktreeCommitFromLastRun(t *testing.T) {
	t.Parallel()
	main, lane := wtcFixture(t)
	wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
	require.NoError(t, os.Remove(filepath.Join(lane, "del.txt")))
	wtcWrite(t, filepath.Join(lane, "new.txt"), "moved\n")
	require.NoError(t, os.Remove(filepath.Join(lane, "old.txt")))
	wtcWrite(t, filepath.Join(lane, "extra.txt"), "extra\n")
	wtcWrite(t, filepath.Join(main, ".rush", "stdin", "task-a.out"),
		`{"session_id":"task-a","changed_files":[{"path":"a.txt","status":"modified"},{"path":"del.txt","status":"deleted"},{"path":"new.txt","status":"renamed","from":"old.txt"}],"deleted_files":["del.txt"]}`)

	stdout, _, err := runCommit(t, main, "task-a", "--from-last-run", "-m", "run files")
	require.NoError(t, err)
	require.Contains(t, stdout, "  M a.txt")
	require.Contains(t, stdout, "  D del.txt")
	require.Contains(t, stdout, "  A new.txt")
	require.Contains(t, stdout, "  D old.txt")
	require.NotContains(t, stdout, "extra.txt")
	require.Contains(t, wtcGit(t, lane, "status", "--porcelain"), "extra.txt")
	require.NotContains(t, wtcGit(t, main, "status", "--porcelain"), ".rush/stdin/task-a.out")
}

func TestWorktreeCommitFromLastRunRefusalsChangeNothing(t *testing.T) {
	t.Parallel()
	writeEnvelope := func(t *testing.T, main, json string) {
		t.Helper()
		wtcWrite(t, filepath.Join(main, ".rush", "stdin", "task-a.out"), json)
	}
	cases := []struct {
		name     string
		envelope string
		want     []string
	}{
		{"stale", "", []string{"task-a", "--from-last-run", "stale"}},
		{
			"synthesized", `{"session_id":"task-a","synthesized":true,"exit_reason":"error","exit_code":1}`,
			[]string{"synthesized"},
		},
		{
			"no-lists", `{"session_id":"task-a","exit_reason":"end_turn"}`,
			[]string{"no changed_files"},
		},
		{
			"truncated", `{"session_id":"task-a","changed_files":[{"path":"a.txt","status":"modified"}],"changed_files_truncated":true,"changed_files_total":501}`,
			[]string{"truncated"},
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			main, lane := wtcFixture(t)
			wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
			if tc.name == "stale" {
				writeEnvelope(t, main, `{"session_id":"task-a","exit_reason":"end_turn","changed_files":[{"path":"a.txt","status":"modified"}]}`)
				wtcWrite(t, filepath.Join(main, ".rush", "stdin", "task-a.20990101T000000.000000000Z.out"), "{}")
			} else {
				writeEnvelope(t, main, tc.envelope)
			}
			wtcRefusalRunner(t, main, lane,
				func() wtcFingerprint { return wtcFingerprintOf(t, main, lane) },
				[]string{"task-a", "--from-last-run", "-m", "x"}, tc.want)
		})
	}
	t.Run("missing-envelope", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
		wtcRefusalRunner(t, main, lane,
			func() wtcFingerprint { return wtcFingerprintOf(t, main, lane) },
			[]string{"task-a", "--from-last-run", "-m", "x"},
			[]string{"task-a", "--from-last-run", "no envelope"})
	})
}

func TestWorktreeCommitMessageExactAndTrailers(t *testing.T) {
	t.Parallel()
	t.Run("trailers", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
		msgFile := filepath.Join(t.TempDir(), "msg.txt")
		want := "subject line\r\n\r\nbody with spaces  \r\n"
		require.NoError(t, os.WriteFile(msgFile, []byte(want), 0o644))
		_, _, err := runCommit(t, main, "task-a", "--all", "--message-file", msgFile,
			"--trailer", "Co-Authored-By: Ada <ada@example.com>",
			"--trailer", "Signed-off-by: Dev <dev@example.com>")
		require.NoError(t, err)
		raw := wtcGitRaw(t, lane, "cat-file", "commit", "HEAD")
		suffix := "\n\n" + want + "\n" +
			"Co-Authored-By: Ada <ada@example.com>\nSigned-off-by: Dev <dev@example.com>\n"
		require.True(t, strings.HasSuffix(raw, suffix),
			"commit object does not end byte-exact: %q", raw)
	})
	t.Run("no-trailers-byte-exact", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
		msgFile := filepath.Join(t.TempDir(), "msg.txt")
		want := "plain subject\n\nbody\r\n"
		require.NoError(t, os.WriteFile(msgFile, []byte(want), 0o644))
		_, _, err := runCommit(t, main, "task-a", "--all", "--message-file", msgFile)
		require.NoError(t, err)
		raw := wtcGitRaw(t, lane, "cat-file", "commit", "HEAD")
		require.True(t, strings.HasSuffix(raw, "\n\n"+want),
			"commit object does not end byte-exact: %q", raw)
	})
}

func TestWorktreeCommitMessageRefusalsChangeNothing(t *testing.T) {
	t.Parallel()
	t.Run("both-message-flags", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
		f := filepath.Join(t.TempDir(), "m.txt")
		require.NoError(t, os.WriteFile(f, []byte("file msg\n"), 0o644))
		wtcRefusalRunner(t, main, lane,
			func() wtcFingerprint { return wtcFingerprintOf(t, main, lane) },
			[]string{"task-a", "--all", "-m", "x", "--message-file", f},
			[]string{"mutually exclusive"})
	})
	t.Run("no-message", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
		wtcRefusalRunner(t, main, lane,
			func() wtcFingerprint { return wtcFingerprintOf(t, main, lane) },
			[]string{"task-a", "--all"}, []string{"required"})
	})
	t.Run("blank-m", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
		wtcRefusalRunner(t, main, lane,
			func() wtcFingerprint { return wtcFingerprintOf(t, main, lane) },
			[]string{"task-a", "--all", "-m", "   "}, []string{"empty"})
	})
	t.Run("empty-message-file", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
		f := filepath.Join(t.TempDir(), "m.txt")
		require.NoError(t, os.WriteFile(f, []byte(""), 0o644))
		wtcRefusalRunner(t, main, lane,
			func() wtcFingerprint { return wtcFingerprintOf(t, main, lane) },
			[]string{"task-a", "--all", "--message-file", f}, []string{"empty"})
	})
	t.Run("invalid-utf8-message-file", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
		f := filepath.Join(t.TempDir(), "m.txt")
		require.NoError(t, os.WriteFile(f, []byte{0xff, 0xfe}, 0o644))
		wtcRefusalRunner(t, main, lane,
			func() wtcFingerprint { return wtcFingerprintOf(t, main, lane) },
			[]string{"task-a", "--all", "--message-file", f}, []string{"UTF-8"})
	})
	t.Run("bad-trailer", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
		wtcRefusalRunner(t, main, lane,
			func() wtcFingerprint { return wtcFingerprintOf(t, main, lane) },
			[]string{"task-a", "--all", "-m", "x", "--trailer", "no colon here"},
			[]string{"Key: value"})
	})
}

func TestWorktreeCommitHooks(t *testing.T) {
	t.Parallel()
	t.Run("hook-runs", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
		hook := filepath.Join(main, ".git", "hooks", "pre-commit")
		require.NoError(t, os.WriteFile(hook,
			[]byte("#!/bin/sh\nprintf ran > \"$(dirname \"$0\")/hook-ran\"\nexit 0\n"), 0o755))
		_, _, err := runCommit(t, main, "task-a", "--all", "-m", "hooked")
		require.NoError(t, err)
		_, statErr := os.Stat(filepath.Join(main, ".git", "hooks", "hook-ran"))
		require.NoError(t, statErr)
	})
	t.Run("hook-rejects", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
		hook := filepath.Join(main, ".git", "hooks", "pre-commit")
		require.NoError(t, os.WriteFile(hook,
			[]byte("#!/bin/sh\necho \"hook says no\" >&2\nexit 1\n"), 0o755))
		headBefore := wtcGit(t, lane, "rev-parse", "HEAD")
		stdout, stderr, err := runCommit(t, main, "task-a", "--all", "-m", "rejected")
		require.Error(t, err)
		require.Contains(t, stderr, "hook says no")
		require.Contains(t, err.Error(), "staged changes are left")
		require.Equal(t, headBefore, wtcGit(t, lane, "rev-parse", "HEAD"))
		require.Contains(t, wtcGit(t, lane, "diff", "--cached", "--name-only"), "a.txt")
		require.Equal(t, "a2\n", wtcGitRaw(t, lane, "show", ":a.txt"))
		require.Equal(t, "a2\n", wtcReadLaneFile(t, lane, "a.txt"))
		require.Empty(t, stdout)
	})
}

// options.worktree.before_commit runs after staging; the paths it names join the
// commit, and a failing command commits nothing.
func TestWorktreeCommitBeforeCommitHooks(t *testing.T) {
	t.Parallel()
	setHooks := func(t *testing.T, main, hooks string) {
		wtcWrite(t, filepath.Join(main, "rush.json"), `{"options":{"worktree":{"before_commit":`+hooks+`}}}`)
	}
	t.Run("paths join the commit", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
		setHooks(t, main, `[{"cmd":["git","config","--file","generated.txt","x.y","1"],"paths":["generated.txt"]}]`)
		_, _, err := runCommit(t, main, "task-a", "--paths", "a.txt", "-m", "with hook")
		require.NoError(t, err)
		require.Equal(t, "a.txt\ngenerated.txt", wtcGit(t, lane, "show", "--name-only", "--format=", "HEAD"))
	})
	t.Run("a failing command commits nothing", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
		setHooks(t, main, `[{"cmd":["git","rev-parse","--verify","no-such-ref"]}]`)
		head := wtcGit(t, lane, "rev-parse", "HEAD")
		_, _, err := runCommit(t, main, "task-a", "--all", "-m", "x")
		require.ErrorContains(t, err, "options.worktree.before_commit[0].cmd")
		require.Equal(t, head, wtcGit(t, lane, "rev-parse", "HEAD"))
	})
	t.Run("an invalid config refuses before staging", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
		setHooks(t, main, `[{"cmd":[]}]`)
		_, _, err := runCommit(t, main, "task-a", "--all", "-m", "x")
		require.ErrorContains(t, err, "options.worktree.before_commit[0].cmd")
		require.Empty(t, wtcGit(t, lane, "diff", "--cached", "--name-only"))
	})
}

// wtcReadLaneFile reads a worktree file byte-exact.
func wtcReadLaneFile(t *testing.T, lane, rel string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(lane, rel))
	require.NoError(t, err)
	return string(data)
}

func TestWorktreeCommitRefusalsChangeNothing(t *testing.T) {
	t.Parallel()
	fp := func(main, lane string) func() wtcFingerprint {
		return func() wtcFingerprint { return wtcFingerprintOf(t, main, lane) }
	}
	t.Run("unknown-slug", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcRefusalRunner(t, main, lane, fp(main, lane),
			[]string{"nope", "--all", "-m", "x"},
			[]string{"nope is not a rush-managed worktree under"})
	})
	t.Run("detached-head", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
		wtcGit(t, lane, "checkout", "-q", "--detach")
		wtcRefusalRunner(t, main, lane, fp(main, lane),
			[]string{"task-a", "--all", "-m", "x"},
			[]string{"detached HEAD"})
	})
	t.Run("merge-in-progress", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
		gitDir := strings.TrimSpace(wtcGit(t, lane, "rev-parse", "--absolute-git-dir"))
		wtcWrite(t, filepath.Join(gitDir, "MERGE_HEAD"),
			wtcGit(t, lane, "rev-parse", "HEAD")+"\n")
		wtcRefusalRunner(t, main, lane, fp(main, lane),
			[]string{"task-a", "--all", "-m", "x"},
			[]string{"merge in progress"})
	})
	t.Run("rebase-in-progress", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
		gitDir := strings.TrimSpace(wtcGit(t, lane, "rev-parse", "--absolute-git-dir"))
		require.NoError(t, os.MkdirAll(filepath.Join(gitDir, "rebase-merge"), 0o755))
		wtcRefusalRunner(t, main, lane, fp(main, lane),
			[]string{"task-a", "--all", "-m", "x"},
			[]string{"rebase in progress"})
	})
	t.Run("no-selection", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
		wtcRefusalRunner(t, main, lane, fp(main, lane),
			[]string{"task-a", "-m", "x"}, []string{"no selection flag"})
	})
	t.Run("multiple-selections", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
		wtcRefusalRunner(t, main, lane, fp(main, lane),
			[]string{"task-a", "--all", "--from-last-run", "-m", "x"},
			[]string{"mutually exclusive"})
	})
	t.Run("nothing-to-commit-all", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcRefusalRunner(t, main, lane, fp(main, lane),
			[]string{"task-a", "--all", "-m", "x"}, []string{"nothing to commit"})
	})
	t.Run("nothing-to-commit-paths", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcRefusalRunner(t, main, lane, fp(main, lane),
			[]string{"task-a", "--paths", "README.md", "-m", "x"},
			[]string{"nothing to commit"})
	})
	t.Run("allow-empty-never-still-refuses", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcRefusalRunner(t, main, lane, fp(main, lane),
			[]string{"task-a", "--all", "--allow-empty-never", "-m", "x"},
			[]string{"nothing to commit"})
	})
	t.Run("staged-outside-selection", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
		wtcWrite(t, filepath.Join(lane, "b.txt"), "b2\n")
		wtcGit(t, lane, "add", "b.txt")
		wtcRefusalRunner(t, main, lane, fp(main, lane),
			[]string{"task-a", "--paths", "a.txt", "-m", "x"},
			[]string{"staged changes outside the selection"})
	})
}

func TestWorktreeCommitRefusesALiveRun(t *testing.T) {
	t.Parallel()
	main, lane := wtcFixture(t)
	wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
	before := wtcFingerprintOf(t, main, lane)
	live := func(_ context.Context, wtPath, mainRoot string) (string, string, error) {
		if filepath.Base(wtPath) != "task-a" || mainRoot == "" {
			return "", "", errors.New("probed the wrong worktree")
		}
		return "custom-run", "rush sessions kill custom-run", nil
	}
	_, _, err := runCommitLive(t, live, main, "task-a", "--all", "-m", "x")
	require.ErrorContains(t, err, "live run: session custom-run; stop it first (`rush sessions kill custom-run`)")
	unread := func(context.Context, string, string) (string, string, error) { return "", "", errors.New("store busy") }
	_, _, err = runCommitLive(t, unread, main, "task-a", "--all", "-m", "x")
	require.ErrorContains(t, err, "store busy", "an unreadable store refuses instead of guessing")
	wtcRequireUnchanged(t, before, wtcFingerprintOf(t, main, lane))
	_, _, err = runCommitLive(t, live, main, "task-a", "--all", "--force", "-m", "forced")
	require.NoError(t, err)
}

func TestWorktreeCommitExcludeSelection(t *testing.T) {
	t.Parallel()
	t.Run("all-with-excludes", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
		wtcWrite(t, filepath.Join(lane, "b.log"), "log\n")
		wtcWrite(t, filepath.Join(lane, "docs", "note.md"), "n\n")
		wtcWrite(t, filepath.Join(lane, "docs", "keep.txt"), "k\n")
		stdout, _, err := runCommit(t, main, "task-a", "--all",
			"--exclude", "*.log", "--exclude", "docs/**", "-m", "excluded")
		require.NoError(t, err)
		require.Contains(t, stdout, "  M a.txt")
		require.NotContains(t, stdout, "b.log")
		require.NotContains(t, stdout, "docs")
		status := wtcGit(t, lane, "status", "--porcelain", "--untracked-files=all")
		require.Contains(t, status, "b.log")
		require.Contains(t, status, "docs/note.md")
	})
	t.Run("paths-with-excludes", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
		wtcWrite(t, filepath.Join(lane, "b.log"), "log\n")
		stdout, _, err := runCommit(t, main, "task-a",
			"--paths", "a.txt", "--paths", "b.log", "--exclude", "*.log", "-m", "p")
		require.NoError(t, err)
		require.Contains(t, stdout, "  M a.txt")
		require.NotContains(t, stdout, "b.log")
		require.Contains(t, wtcGit(t, lane, "status", "--porcelain"), "b.log")
	})
	t.Run("directory-with-excludes", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcWrite(t, filepath.Join(lane, "docs", "note.md"), "n\n")
		wtcWrite(t, filepath.Join(lane, "docs", "keep.txt"), "k\n")
		stdout, _, err := runCommit(t, main, "task-a", "--paths", "docs", "--exclude", "*.md", "-m", "p")
		require.NoError(t, err)
		require.Contains(t, stdout, "docs/keep.txt")
		require.NotContains(t, stdout, "docs/note.md")
		require.Contains(t, wtcGit(t, lane, "status", "--porcelain"), "docs/note.md")

		// A deleted directory expands too: its excluded file stays uncommitted.
		wtcGit(t, lane, "add", "-A")
		wtcGit(t, lane, "commit", "-m", "both files")
		require.NoError(t, os.RemoveAll(filepath.Join(lane, "docs")))
		stdout, _, err = runCommit(t, main, "task-a", "--paths", "docs", "--exclude", "*.md", "-m", "d")
		require.NoError(t, err)
		require.Contains(t, stdout, "  D docs/keep.txt")
		require.NotContains(t, stdout, "docs/note.md")
	})
	t.Run("staged-deletion", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcGit(t, lane, "rm", "-q", "a.txt")
		stdout, _, err := runCommit(t, main, "task-a", "--paths", "a.txt", "-m", "gone")
		require.NoError(t, err)
		require.Contains(t, stdout, "  D a.txt")
	})
	t.Run("more-paths-than-a-command-line", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		for i := range 400 {
			wtcWrite(t, filepath.Join(lane, "many", fmt.Sprintf("%s-%03d.txt", strings.Repeat("n", 100), i)), "x\n")
		}
		wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
		stdout, _, err := runCommit(t, main, "task-a", "--all", "--exclude", "a.txt", "-m", "many")
		require.NoError(t, err)
		require.Contains(t, stdout, "paths 400:")
	})
	t.Run("invalid-glob", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
		wtcRefusalRunner(t, main, lane,
			func() wtcFingerprint { return wtcFingerprintOf(t, main, lane) },
			[]string{"task-a", "--all", "--exclude", "[", "-m", "x"},
			[]string{"invalid --exclude glob"})
	})
	t.Run("empty-after-excludes", func(t *testing.T) {
		t.Parallel()
		main, lane := wtcFixture(t)
		wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
		wtcRefusalRunner(t, main, lane,
			func() wtcFingerprint { return wtcFingerprintOf(t, main, lane) },
			[]string{"task-a", "--all", "--exclude", "*.txt", "--exclude", "*.md", "-m", "x"},
			[]string{"nothing to commit"})
	})
}

func TestWorktreeCommitJSON(t *testing.T) {
	t.Parallel()
	main, lane := wtcFixture(t)
	wtcWrite(t, filepath.Join(lane, "a.txt"), "a2\n")
	stdout, _, err := runCommit(t, main, "task-a", "--all", "-m", "json test", "--json")
	require.NoError(t, err)
	require.Equal(t, 1, strings.Count(stdout, "\n"))
	var report struct {
		Commit string `json:"commit"`
		Branch string `json:"branch"`
		Paths  []struct {
			Status string `json:"status"`
			Path   string `json:"path"`
		} `json:"paths"`
	}
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSuffix(stdout, "\n")), &report))
	sha := wtcGit(t, lane, "rev-parse", "HEAD")
	require.Regexp(t, wtcShaRE, sha)
	require.Equal(t, sha, report.Commit)
	require.Equal(t, "task-a", report.Branch)
	require.Equal(t, []struct {
		Status string `json:"status"`
		Path   string `json:"path"`
	}{{Status: "M", Path: "a.txt"}}, report.Paths)
}

func TestWorktreeCommitUsageWrongArgCount(t *testing.T) {
	t.Parallel()
	main, _ := wtcFixture(t)
	_, _, err := runCommit(t, main)
	require.Error(t, err)
	require.True(t, strings.Contains(err.Error(), "accepts 1 arg") ||
		strings.Contains(err.Error(), "usage"), err.Error())
	_, _, err = runCommit(t, main, "task-a", "extra")
	require.Error(t, err)
	require.True(t, strings.Contains(err.Error(), "accepts 1 arg") ||
		strings.Contains(err.Error(), "usage"), err.Error())
}
