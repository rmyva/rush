// Fixtures for the wtland publish command tests: real git repositories
// under t.TempDir() (bare remote + main checkout + lane worktrees), a
// fake gh on PATH driven by fixture files, a git shim that records
// argv while delegating to the real git, and a repository snapshot
// helper used to prove refusals change nothing.
package wtland

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdtest"
	sessionlock "github.com/PHPCraftdream/rush/internal/session/proc/sessionlock"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

// wlGit runs one real git command in dir and returns trimmed combined
// output, failing the test on error.
func wlGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := platform.Command(t.Context(), "git", args...)
	cmd.Dir = dir
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	err := cmd.Run()
	require.NoError(t, err, "git %s in %s failed: %s",
		strings.Join(args, " "), dir, buf.String())
	return strings.TrimSpace(buf.String())
}

// wlGitAllowFail runs git like wlGit but returns the error instead of
// failing; used to assert refs do NOT resolve.
func wlGitAllowFail(t *testing.T, dir string, args ...string) (string, error) {
	t.Helper()
	cmd := platform.Command(t.Context(), "git", args...)
	cmd.Dir = dir
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	err := cmd.Run()
	return strings.TrimSpace(buf.String()), err
}

// wlMakeRepo creates a main checkout with a local bare remote: the
// bare repo has HEAD refs/heads/main, the main checkout is on main,
// main is pushed to the bare remote, refs/remotes/origin/HEAD points
// at main, and worktrees/ plus .rush/ are gitignored so rush-managed
// lanes (and the live-session probe's data dir) do not dirty the main
// status. core.autocrlf=false is pinned in every repo so line endings
// are identical on every runner. It also isolates the global config
// and data directories for this test via cmdtest.SeedAuditDir, so a
// policy written by one test never leaks into another.
func wlMakeRepo(t *testing.T) (mainRoot, bareRemote string) {
	t.Helper()
	cmdtest.SeedAuditDir(t)
	base, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	bare := filepath.Join(base, "remote.git")
	wlGit(t, base, "init", "-q", "--bare", "remote.git")
	wlGit(t, bare, "symbolic-ref", "HEAD", "refs/heads/main")

	main := filepath.Join(base, "main")
	require.NoError(t, os.MkdirAll(main, 0o755))
	wlGit(t, main, "init", "-q")
	wlGit(t, main, "config", "core.autocrlf", "false")
	wlGit(t, main, "config", "user.email", "test@example.com")
	wlGit(t, main, "config", "user.name", "test")
	require.NoError(t, os.WriteFile(
		filepath.Join(main, "README.md"), []byte("x\n"), 0o644))
	require.NoError(t, os.WriteFile(
		filepath.Join(main, ".gitignore"), []byte("worktrees/\n.rush/\n"), 0o644))
	wlGit(t, main, "add", ".")
	wlGit(t, main, "commit", "-q", "-m", "init")
	wlGit(t, main, "branch", "-M", "main")
	wlGit(t, main, "remote", "add", "origin", bare)
	wlGit(t, main, "push", "-q", "origin", "main")
	wlGit(t, main, "remote", "set-head", "origin", "main")
	return main, bare
}

// wlAddLane creates the rush-managed worktree <main>/worktrees/<slug>
// on branch <slug> and commits one file in it, so the lane branch
// diverges from main and its tree stays clean.
func wlAddLane(t *testing.T, main, slug string) (wtPath, head string) {
	t.Helper()
	wt := filepath.Join(main, "worktrees", slug)
	wlGit(t, main, "worktree", "add", "-q", "-b", slug, wt)
	require.NoError(t, os.WriteFile(
		filepath.Join(wt, "lane.txt"), []byte("lane\n"), 0o644))
	wlGit(t, wt, "add", ".")
	wlGit(t, wt, "commit", "-q", "-m", "lane "+slug)
	return wt, wlGit(t, wt, "rev-parse", "HEAD")
}

// wlPushLaneToBare pushes the lane branch to the local bare remote so
// the tracking ref refs/remotes/origin/<slug> exists, without network.
func wlPushLaneToBare(t *testing.T, main, slug string) {
	t.Helper()
	wlGit(t, main, "push", "-q", "origin",
		"refs/heads/"+slug+":refs/heads/"+slug)
}

// wlWriteGlobalConfig writes doc as the global data config document
// that ResolveWorktreePublishPolicy reads.
func wlWriteGlobalConfig(t *testing.T, doc string) {
	t.Helper()
	path := config.GlobalConfigData()
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, []byte(doc), 0o600))
}

// wlPublishDoc builds a global config document with the given publish
// policy; empty slices omit the key and an empty auditFile omits it.
func wlPublishDoc(
	remotes, branchPatterns, landInto []string, auditFile string,
) string {
	publish := map[string]any{}
	if len(remotes) > 0 {
		publish["remotes"] = remotes
	}
	if len(branchPatterns) > 0 {
		publish["branch_patterns"] = branchPatterns
	}
	if len(landInto) > 0 {
		publish["land_into"] = landInto
	}
	if auditFile != "" {
		publish["audit_file"] = auditFile
	}
	doc := map[string]any{
		"options": map[string]any{
			"worktree": map[string]any{"publish": publish},
		},
	}
	data, err := json.Marshal(doc)
	if err != nil {
		panic(err)
	}
	return string(data)
}

// wlStandardDoc is the publish policy used by most tests: one remote,
// a numeric-fk-* branch pattern, develop as the only land target.
func wlStandardDoc() string {
	return wlPublishDoc([]string{"origin"}, []string{"numeric-fk-*"},
		[]string{"develop"}, "")
}

// ghFake is the fake gh CLI: a batch/shell script on PATH that logs
// its argv to FAKE_GH_LOG and dispatches on the subcommand, reading
// fixture files from FAKE_GH_DIR.
type ghFake struct {
	dir     string
	logPath string
}

// wlFakeGH installs the fake gh on PATH with default fixtures and
// returns its handle.
func wlFakeGH(t *testing.T) *ghFake {
	t.Helper()
	base, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	state := filepath.Join(base, "ghstate")
	require.NoError(t, os.MkdirAll(state, 0o755))
	bin := filepath.Join(base, "bin")
	require.NoError(t, os.MkdirAll(bin, 0o755))

	f := &ghFake{
		dir:     state,
		logPath: filepath.Join(state, "gh.log"),
	}
	t.Setenv("FAKE_GH_LOG", f.logPath)
	t.Setenv("FAKE_GH_DIR", state)

	scriptName, script := "gh", wlGhShScript()
	if runtime.GOOS == "windows" {
		scriptName, script = "gh.cmd", wlGhCmdScript()
	}
	scriptPath := filepath.Join(bin, scriptName)
	require.NoError(t, os.WriteFile(scriptPath, []byte(script), 0o644))
	if runtime.GOOS != "windows" {
		require.NoError(t, os.Chmod(scriptPath, 0o755))
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))

	f.setFile(t, "list.json", "[]")
	f.setFile(t, "create.out", "https://github.com/acme/demo/pull/7")
	f.setFile(t, "checks.json",
		`[{"name":"build","state":"SUCCESS","bucket":"pass"}]`)
	return f
}

// wlGhCmdScript is the Windows batch body of the fake gh.
func wlGhCmdScript() string {
	return strings.Join([]string{
		"@echo off",
		"(set GIT_DIR&set GIT_WORK_TREE&set GIT_INDEX_FILE) > \"%FAKE_GH_DIR%\\git-env.txt\"",
		"echo %*>>\"%FAKE_GH_LOG%\"",
		"if \"%~1 %~2\"==\"pr list\" (",
		"  type \"%FAKE_GH_DIR%\\list.json\"",
		"  exit /b 0",
		")",
		"if \"%~1 %~2\"==\"pr view\" (",
		"  if exist \"%FAKE_GH_DIR%\\merged\" (",
		"    type \"%FAKE_GH_DIR%\\verify.json\"",
		"  ) else (",
		"    type \"%FAKE_GH_DIR%\\view.json\"",
		"  )",
		"  exit /b 0",
		")",
		"if \"%~1 %~2\"==\"pr create\" (",
		"  type \"%FAKE_GH_DIR%\\create.out\"",
		"  exit /b 0",
		")",
		"if \"%~1 %~2\"==\"pr checks\" (",
		"  type \"%FAKE_GH_DIR%\\checks.json\"",
		"  if exist \"%FAKE_GH_DIR%\\checks.exit\" for /f \"usebackq delims=\" %%c in (\"%FAKE_GH_DIR%\\checks.exit\") do exit /b %%c",
		"  exit /b 0",
		")",
		"if \"%~1 %~2\"==\"pr merge\" (",
		"  type nul > \"%FAKE_GH_DIR%\\merged\"",
		"  if exist \"%FAKE_GH_DIR%\\merge.exit\" for /f \"usebackq delims=\" %%c in (\"%FAKE_GH_DIR%\\merge.exit\") do exit /b %%c",
		"  exit /b 0",
		")",
		"exit /b 0",
		"",
	}, "\r\n")
}

// wlGhShScript is the Unix shell body of the fake gh.
func wlGhShScript() string {
	return strings.Join([]string{
		"#!/bin/sh",
		"env | sed -n '/^GIT_DIR=/p;/^GIT_WORK_TREE=/p;/^GIT_INDEX_FILE=/p' > \"$FAKE_GH_DIR/git-env.txt\"",
		// Quote arguments with spaces the way the batch variant logs them.
		"line=",
		"for a in \"$@\"; do",
		"  case \"$a\" in *' '*) a=\"\\\"$a\\\"\";; esac",
		"  line=\"$line${line:+ }$a\"",
		"done",
		"printf '%s\\n' \"$line\" >> \"$FAKE_GH_LOG\"",
		"case \"$1 $2\" in",
		"\"pr list\")",
		"  cat \"$FAKE_GH_DIR/list.json\"",
		"  exit 0;;",
		"\"pr view\")",
		"  if [ -f \"$FAKE_GH_DIR/merged\" ]; then",
		"    cat \"$FAKE_GH_DIR/verify.json\"",
		"  else",
		"    cat \"$FAKE_GH_DIR/view.json\"",
		"  fi",
		"  exit 0;;",
		"\"pr create\")",
		"  cat \"$FAKE_GH_DIR/create.out\"",
		"  exit 0;;",
		"\"pr checks\")",
		"  cat \"$FAKE_GH_DIR/checks.json\"",
		"  if [ -f \"$FAKE_GH_DIR/checks.exit\" ]; then",
		"    exit \"$(cat \"$FAKE_GH_DIR/checks.exit\")\"",
		"  fi",
		"  exit 0;;",
		"\"pr merge\")",
		"  : > \"$FAKE_GH_DIR/merged\"",
		"  if [ -f \"$FAKE_GH_DIR/merge.exit\" ]; then",
		"    exit \"$(cat \"$FAKE_GH_DIR/merge.exit\")\"",
		"  fi",
		"  exit 0;;",
		"esac",
		"exit 0",
		"",
	}, "\n")
}

// setFile writes one fixture file in the fake gh state directory.
func (f *ghFake) setFile(t *testing.T, name, content string) {
	t.Helper()
	require.NoError(t, os.WriteFile(
		filepath.Join(f.dir, name), []byte(content), 0o644))
}

// setView sets the pre-merge `pr view` payload.
func (f *ghFake) setView(t *testing.T, state, headRef, baseRef, oid, url string) {
	t.Helper()
	f.setFile(t, "view.json", fmt.Sprintf(
		`{"state":%q,"headRefName":%q,"baseRefName":%q,"headRefOid":%q,"url":%q}`,
		state, headRef, baseRef, oid, url))
}

// setVerify sets the post-merge verify payload (state MERGED plus the
// merge commit the API reports).
func (f *ghFake) setVerify(t *testing.T, state, mergeOID, url string) {
	t.Helper()
	f.setFile(t, "verify.json", fmt.Sprintf(
		`{"state":%q,"mergeCommit":{"oid":%q},"url":%q}`,
		state, mergeOID, url))
}

// setList sets the `pr list` payload.
func (f *ghFake) setList(t *testing.T, payload string) {
	t.Helper()
	f.setFile(t, "list.json", payload)
}

// setChecks sets the `pr checks` payload.
func (f *ghFake) setChecks(t *testing.T, payload string) {
	t.Helper()
	f.setFile(t, "checks.json", payload)
}

// setChecksExit makes `pr checks` exit with the given code.
func (f *ghFake) setChecksExit(t *testing.T, code string) {
	t.Helper()
	f.setFile(t, "checks.exit", code)
}

// setMergeExit makes `pr merge` exit with the given code.
func (f *ghFake) setMergeExit(t *testing.T, code string) {
	t.Helper()
	f.setFile(t, "merge.exit", code)
}

// logLines returns the trimmed non-empty recorded gh argv lines.
func (f *ghFake) logLines(t *testing.T) []string {
	t.Helper()
	data, err := os.ReadFile(f.logPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		require.NoError(t, err)
	}
	var lines []string
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line != "" {
			lines = append(lines, line)
		}
	}
	return lines
}

// callsWith counts recorded gh calls whose argv starts with prefix.
func (f *ghFake) callsWith(t *testing.T, prefix string) int {
	t.Helper()
	n := 0
	for _, line := range f.logLines(t) {
		if strings.HasPrefix(line, prefix) {
			n++
		}
	}
	return n
}

// wlInstallGitShim installs a git shim on PATH that logs every argv
// line to the returned log path and then delegates to the real git
// found BEFORE the PATH change. It must be installed after all fixture
// git operations so the log only records command-driven git calls.
func wlInstallGitShim(t *testing.T) string {
	t.Helper()
	realGit, err := exec.LookPath("git")
	require.NoError(t, err)
	base, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	bin := filepath.Join(base, "bin")
	require.NoError(t, os.MkdirAll(bin, 0o755))
	logPath := filepath.Join(base, "git-shim.log")
	t.Setenv("FAKE_GIT_LOG", logPath)

	var scriptName, script string
	if runtime.GOOS == "windows" {
		scriptName = "git.cmd"
		script = strings.Join([]string{
			"@echo off",
			"echo %*>>\"%FAKE_GIT_LOG%\"",
			"\"" + realGit + "\" %*",
			"exit /b %ERRORLEVEL%",
			"",
		}, "\r\n")
	} else {
		scriptName = "git"
		script = strings.Join([]string{
			"#!/bin/sh",
			"printf '%s\\n' \"$*\" >> \"$FAKE_GIT_LOG\"",
			"exec \"" + realGit + "\" \"$@\"",
			"",
		}, "\n")
	}
	scriptPath := filepath.Join(bin, scriptName)
	require.NoError(t, os.WriteFile(scriptPath, []byte(script), 0o644))
	if runtime.GOOS != "windows" {
		require.NoError(t, os.Chmod(scriptPath, 0o755))
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	return logPath
}

// wlReadLog returns the trimmed non-empty lines of a shim/fake log.
func wlReadLog(t *testing.T, path string) []string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		require.NoError(t, err)
	}
	var lines []string
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line != "" {
			lines = append(lines, line)
		}
	}
	return lines
}

// wlRun invokes a freshly built publish command with the given args,
// pointing its cwd flag at mainRoot, and returns stdout.
func wlRun(
	t *testing.T, cmd *cobra.Command, mainRoot string, args ...string,
) (string, error) {
	t.Helper()
	return wlRunWithOut(t, cmd, mainRoot, nil, args...)
}

// wlRunWithOut is wlRun with a custom stdout writer (nil = buffer).
func wlRunWithOut(
	t *testing.T, cmd *cobra.Command, mainRoot string,
	out io.Writer, args ...string,
) (string, error) {
	t.Helper()
	if cmd.Flags().Lookup("cwd") == nil {
		cmd.Flags().StringP("cwd", "c", "", "")
	}
	require.NoError(t, cmd.Flags().Set("cwd", mainRoot))
	cmd.SetContext(t.Context())
	var buf, errBuf bytes.Buffer
	if out != nil {
		cmd.SetOut(out)
	} else {
		cmd.SetOut(&buf)
	}
	cmd.SetErr(&errBuf)
	cmd.SetArgs(args)
	err := cmd.Execute()
	return buf.String(), err
}

// wlSnapshot fingerprints every mutable piece of repository state the
// publish commands may touch: refs in main and in the bare remote,
// worktree registrations, status of main and every lane worktree, and
// the default audit file's existence and bytes. Refusals must leave it
// byte-identical.
func wlSnapshot(t *testing.T, main, bare string) string {
	t.Helper()
	var b strings.Builder
	b.WriteString(wlGit(t, main, "for-each-ref"))
	b.WriteString("\n--bare--\n")
	b.WriteString(wlGit(t, bare, "for-each-ref"))
	b.WriteString("\n--worktrees--\n")
	b.WriteString(wlGit(t, main, "worktree", "list", "--porcelain"))
	b.WriteString("\n--status-main--\n")
	b.WriteString(wlGit(t, main, "status", "--porcelain"))
	lanes, err := os.ReadDir(filepath.Join(main, "worktrees"))
	require.NoError(t, err)
	for _, lane := range lanes {
		if !lane.IsDir() {
			continue
		}
		b.WriteString("\n--lane " + lane.Name() + "--\n")
		b.WriteString(wlGit(t,
			filepath.Join(main, "worktrees", lane.Name()),
			"status", "--porcelain"))
	}
	audit := filepath.Join(main, ".rush", "audit", "publish.jsonl")
	if data, err := os.ReadFile(audit); err == nil {
		b.WriteString("\n--audit--\n" + string(data))
	}
	return b.String()
}

// wlAuditLines reads and splits the default audit file.
func wlAuditLines(t *testing.T, main string) []string {
	t.Helper()
	data, err := os.ReadFile(
		filepath.Join(main, ".rush", "audit", "publish.jsonl"))
	require.NoError(t, err)
	var lines []string
	for _, line := range strings.Split(string(data), "\n") {
		if strings.TrimSpace(line) != "" {
			lines = append(lines, line)
		}
	}
	return lines
}

// wlProbe is a minimal live check: the slug-named session lock of the main store.
func wlProbe(_ context.Context, wtPath, mainRoot string) (string, string, error) {
	id := filepath.Base(wtPath)
	lock, err := sessionlock.TryAcquireSessionLock(filepath.Join(mainRoot, ".rush"), id)
	if err != nil {
		var busy *sessionlock.SessionLockBusyError
		if errors.As(err, &busy) {
			return id, "rush sessions kill " + id, nil
		}
		return "", "", err
	}
	return "", "", lock.Release()
}

func wlReadFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	return string(data)
}
