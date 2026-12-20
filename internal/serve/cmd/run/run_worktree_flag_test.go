// Unit tests for `rush run --worktree` flag validation, session id checks,
// mirror flushing, and the run-layer wiring into wtree.PrepareWorktree.
package run

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cmdtest "github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdtest"
	wtree "github.com/PHPCraftdream/rush/internal/serve/cmd/run/wtree"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

// newWorktreeFlagTestCmd returns a bare command with the --cwd and
// --data-dir local flags validateRunWorktreeFlags reads.
func newWorktreeFlagTestCmd() *cobra.Command {
	c := &cobra.Command{Use: "run"}
	c.Flags().StringP("cwd", "c", "", "")
	c.Flags().String("data-dir", "", "")
	c.Flags().Bool("isolated-store", false, "")
	return c
}

// Revert-check: catches regressions where --worktree/--base/--branch
// validation stops enforcing conflicts and slug rules.
func TestValidateRunWorktreeFlags(t *testing.T) {
	tests := []struct {
		name      string
		slug      string
		base      string
		branch    string
		cwd       string
		dataDir   string
		wantErrBy string // Substring of the expected error; "" = no error.
	}{
		{name: "all empty ok"},
		{name: "slug base branch ok", slug: "task-a", base: "main", branch: "feat/x"},
		{name: "slug only ok", slug: "task-a"},
		{name: "data-dir allowed", slug: "task-a", dataDir: "/tmp/d"},
		{name: "cwd conflict", slug: "task-a", cwd: "/tmp/x", wantErrBy: "--cwd"},
		{name: "base without slug", base: "main", wantErrBy: "require --worktree"},
		{name: "branch without slug", branch: "feat/x", wantErrBy: "require --worktree"},
		{name: "base and branch without slug", base: "main", branch: "feat/x", wantErrBy: "require --worktree"},
		{name: "invalid slug dotdot", slug: "..", wantErrBy: "worktree slug"},
		{name: "invalid slug uppercase", slug: "A", wantErrBy: "worktree slug"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cmd := newWorktreeFlagTestCmd()
			require.NoError(t, cmd.Flags().Set("cwd", tc.cwd))
			require.NoError(t, cmd.Flags().Set("data-dir", tc.dataDir))
			err := validateRunWorktreeFlags(cmd, tc.slug, tc.base, tc.branch)
			if tc.wantErrBy == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.wantErrBy)
		})
	}
}

func TestApplyRunWorktreeDataDir(t *testing.T) {
	cmd := newWorktreeFlagTestCmd()
	require.NoError(t, cmd.Flags().Set("isolated-store", "true"))
	require.NoError(t, applyRunWorktreeDataDir(cmd, "/repo", "session-1"))
	got, err := cmd.Flags().GetString("data-dir")
	require.NoError(t, err)
	require.Equal(t, filepath.Join("/repo", ".rush", "agent-dbs", "session-1", ".rush"), got)
}

func TestApplyRunWorktreeDataDirNoFlagsPreservesDefault(t *testing.T) {
	cmd := newWorktreeFlagTestCmd()
	require.NoError(t, applyRunWorktreeDataDir(cmd, "/repo", "session-1"))
	got, err := cmd.Flags().GetString("data-dir")
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestApplyRunWorktreeDataDirExplicitWins(t *testing.T) {
	cmd := newWorktreeFlagTestCmd()
	require.NoError(t, cmd.Flags().Set("data-dir", "/explicit/store"))
	require.NoError(t, cmd.Flags().Set("isolated-store", "true"))
	require.NoError(t, applyRunWorktreeDataDir(cmd, "/repo", "session-1"))
	got, err := cmd.Flags().GetString("data-dir")
	require.NoError(t, err)
	require.Equal(t, "/explicit/store", got)
}

func TestApplyRunWorktreeDataDirExplicitSelector(t *testing.T) {
	cmd := newWorktreeFlagTestCmd()
	require.NoError(t, cmd.Flags().Set("data-dir", "/explicit/store"))
	require.NoError(t, cmd.Flags().Set("isolated-store", "false"))
	require.NoError(t, applyRunWorktreeDataDir(cmd, "/repo", "session-1"))
	got, err := cmd.Flags().GetString("data-dir")
	require.NoError(t, err)
	require.Equal(t, "/explicit/store", got)
}

// Revert-check: catches regressions where a session id containing
// separators or dot segments can escape .rush/stdin.
func TestValidateMirrorSessionID(t *testing.T) {
	for _, id := range []string{"task-a", "pr-42"} {
		require.NoError(t, validateMirrorSessionID(id), id)
	}
	for _, id := range []string{"", "a/b", `a\b`, ".", "..", "a/b/c"} {
		require.Error(t, validateMirrorSessionID(id), id)
	}
}

func mustGetwd(t *testing.T) string {
	t.Helper()
	cwd, err := os.Getwd()
	require.NoError(t, err)
	return cwd
}

func TestFinishRunWorktreeOutputLifecycle(t *testing.T) {
	mainRoot := t.TempDir()
	stdinDir := filepath.Join(mainRoot, ".rush", "stdin")
	require.NoError(t, os.MkdirAll(stdinDir, 0o755))
	prevOut, prevErr := os.Stdout, os.Stderr
	outOrig, err := os.CreateTemp(t.TempDir(), "stdout")
	require.NoError(t, err)
	defer outOrig.Close()
	errOrig, err := os.CreateTemp(t.TempDir(), "stderr")
	require.NoError(t, err)
	defer errOrig.Close()
	os.Stdout, os.Stderr = outOrig, errOrig
	t.Cleanup(func() { os.Stdout, os.Stderr = prevOut, prevErr })
	started := time.Date(2025, 3, 4, 5, 6, 7, 0, time.UTC)
	start := func(at time.Time, data []byte) *runWorktree {
		mirror, startErr := wtree.StartStreamMirror()
		require.NoError(t, startErr)
		if len(data) > 0 {
			_, writeErr := os.Stdout.Write(data)
			require.NoError(t, writeErr)
			_, writeErr = os.Stderr.Write([]byte("stderr tail"))
			require.NoError(t, writeErr)
		}
		return &runWorktree{sessionID: "task-a", mainRoot: mainRoot, mirror: mirror, prevCwd: mustGetwd(t), startedAt: at}
	}
	first := start(started, []byte(`{"exit_reason":"end_turn"}`))
	first.finish()
	latestPath := filepath.Join(stdinDir, "task-a.out")
	firstOutput, err := os.ReadFile(latestPath)
	require.NoError(t, err)
	require.Equal(t, `{"exit_reason":"end_turn"}`, string(firstOutput))
	firstErr, err := os.ReadFile(filepath.Join(stdinDir, "task-a.err"))
	require.NoError(t, err)
	require.Equal(t, "stderr tail", string(firstErr))

	second := start(started.Add(time.Minute), nil)
	second.finish()
	latest, err := os.ReadFile(latestPath)
	require.NoError(t, err)
	require.Equal(t, firstOutput, latest)
	latestErr, err := os.ReadFile(filepath.Join(stdinDir, "task-a.err"))
	require.NoError(t, err)
	require.Empty(t, latestErr)
	archives, err := filepath.Glob(filepath.Join(stdinDir, "task-a.*.out"))
	require.NoError(t, err)
	require.Empty(t, archives)
	errArchives, err := filepath.Glob(filepath.Join(stdinDir, "task-a.*.err"))
	require.NoError(t, err)
	require.Len(t, errArchives, 1)

	third := start(started.Add(2*time.Minute), []byte(`{"exit_reason":"error","error":"failed"}`))
	third.finish()
	latest, err = os.ReadFile(latestPath)
	require.NoError(t, err)
	require.Equal(t, `{"exit_reason":"error","error":"failed"}`, string(latest))
	archives, err = filepath.Glob(filepath.Join(stdinDir, "task-a.*.out"))
	require.NoError(t, err)
	require.Len(t, archives, 1)
	archived, err := os.ReadFile(archives[0])
	require.NoError(t, err)
	require.Equal(t, firstOutput, archived)
	errArchives, err = filepath.Glob(filepath.Join(stdinDir, "task-a.*.err"))
	require.NoError(t, err)
	require.Len(t, errArchives, 2)
	archivedErr, err := os.ReadFile(errArchives[0])
	require.NoError(t, err)
	require.Equal(t, "stderr tail", string(archivedErr))
	emptyErrArchive, err := os.ReadFile(errArchives[1])
	require.NoError(t, err)
	require.Empty(t, emptyErrArchive)
	latestErr, err = os.ReadFile(filepath.Join(stdinDir, "task-a.err"))
	require.NoError(t, err)
	require.Equal(t, "stderr tail", string(latestErr))
}

// isolateRunWorktreeGlobals isolates the global config/data environment so
// tests never touch the operator's real global state.
func isolateRunWorktreeGlobals(t *testing.T) {
	t.Helper()
	cmdtest.KtavIsolateGlobalEnv(t)
}

// rtGit runs one git command in dir and fails the test on error.
func rtGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	out, err := wtree.GitIn(context.Background(), dir, args...)
	require.NoError(t, err, "git %v failed: %s", args, out)
	return strings.TrimSpace(out)
}

// makeRunWorktreeOriginRepo creates a bare origin.git plus a main checkout
// pushed to it, and returns the main checkout path (symlinks resolved).
func makeRunWorktreeOriginRepo(t *testing.T) string {
	t.Helper()
	base, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	bare := filepath.Join(base, "origin.git")
	rtGit(t, base, "init", "--bare", "-q", bare)
	main := filepath.Join(base, "main")
	require.NoError(t, os.MkdirAll(main, 0o755))
	rtGit(t, main, "init", "-q")
	rtGit(t, main, "symbolic-ref", "HEAD", "refs/heads/main")
	rtGit(t, main, "config", "user.email", "test@example.com")
	rtGit(t, main, "config", "user.name", "test")
	require.NoError(t, os.WriteFile(filepath.Join(main, "README.md"), []byte("x\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(main, ".gitignore"), []byte("worktrees/\n"), 0o644))
	rtGit(t, main, "add", ".")
	rtGit(t, main, "commit", "-q", "-m", "init")
	rtGit(t, main, "remote", "add", "origin", bare)
	rtGit(t, main, "push", "-q", "-u", "origin", "main")
	main, err = filepath.EvalSymlinks(main)
	require.NoError(t, err)
	return main
}

// writeRunWorktreeOption writes a rush.json setting
// options.worktree.default_base to ref in the repo root.
func writeRunWorktreeOption(t *testing.T, repo, ref string) {
	t.Helper()
	body := fmt.Sprintf(`{"options":{"worktree":{"default_base":%q}}}`, ref)
	require.NoError(t, os.WriteFile(filepath.Join(repo, "rush.json"), []byte(body), 0o644))
}

// rtAdvanceOrigin moves origin/main n commits ahead, leaving local main
// untouched, using a temporary branch.
func rtAdvanceOrigin(t *testing.T, main string, n int) {
	t.Helper()
	rtGit(t, main, "checkout", "-q", "-b", "tmp-adv", "origin/main")
	for i := 0; i < n; i++ {
		name := fmt.Sprintf("adv-%d.txt", i)
		require.NoError(t, os.WriteFile(filepath.Join(main, name), []byte(name), 0o644))
		rtGit(t, main, "add", name)
		rtGit(t, main, "commit", "-q", "-m", name)
	}
	rtGit(t, main, "push", "-q", "origin", "tmp-adv:main")
	rtGit(t, main, "checkout", "-q", "main")
	rtGit(t, main, "branch", "-q", "-D", "tmp-adv")
	rtGit(t, main, "fetch", "-q", "origin")
}

func rtWorktreeBranchSha(t *testing.T, repo, branch string) string {
	t.Helper()
	return rtGit(t, repo, "rev-parse", branch)
}

func TestResolveRunWorktreeConfiguredDefaultBase(t *testing.T) {
	isolateRunWorktreeGlobals(t)
	repo := makeRunWorktreeOriginRepo(t)
	writeRunWorktreeOption(t, repo, "origin/main")
	c1 := rtGit(t, repo, "rev-parse", "origin/main")
	// Local main ahead of origin/main must NOT be picked up.
	require.NoError(t, os.WriteFile(filepath.Join(repo, "local.txt"), []byte("local\n"), 0o644))
	rtGit(t, repo, "add", "local.txt")
	rtGit(t, repo, "commit", "-q", "-m", "local ahead")

	var buf strings.Builder
	target, err := resolveRunWorktree(context.Background(), repo, "", "lane-cfg", "", "", &buf)
	require.NoError(t, err)
	require.Equal(t, rtWorktreeBranchSha(t, repo, "lane-cfg"), c1)
	require.Equal(t, repo, target.MainRoot)
	require.Empty(t, buf.String())
}

func TestResolveRunWorktreeExplicitBaseBeatsOption(t *testing.T) {
	isolateRunWorktreeGlobals(t)
	repo := makeRunWorktreeOriginRepo(t)
	writeRunWorktreeOption(t, repo, "origin/main")
	rtGit(t, repo, "checkout", "-q", "-b", "alt")
	require.NoError(t, os.WriteFile(filepath.Join(repo, "alt.txt"), []byte("alt\n"), 0o644))
	rtGit(t, repo, "add", "alt.txt")
	rtGit(t, repo, "commit", "-q", "-m", "alt")
	altSha := rtGit(t, repo, "rev-parse", "alt")
	rtGit(t, repo, "checkout", "-q", "main")

	var buf strings.Builder
	_, err := resolveRunWorktree(context.Background(), repo, "", "lane-x", "alt", "", &buf)
	require.NoError(t, err)
	require.Equal(t, altSha, rtWorktreeBranchSha(t, repo, "lane-x"))
}

func TestResolveRunWorktreeExistingBranchIgnoresBrokenOption(t *testing.T) {
	isolateRunWorktreeGlobals(t)
	repo := makeRunWorktreeOriginRepo(t)
	writeRunWorktreeOption(t, repo, "no-such-ref")
	c1 := rtGit(t, repo, "rev-parse", "main")
	rtGit(t, repo, "branch", "lane-old", c1)

	var buf strings.Builder
	_, err := resolveRunWorktree(context.Background(), repo, "", "lane-old", "", "", &buf)
	require.NoError(t, err)
	require.Equal(t, c1, rtWorktreeBranchSha(t, repo, "lane-old"))
	require.Empty(t, buf.String())
}

func TestResolveRunWorktreeUnresolvableConfiguredBaseRefused(t *testing.T) {
	isolateRunWorktreeGlobals(t)
	repo := makeRunWorktreeOriginRepo(t)
	writeRunWorktreeOption(t, repo, "no-such-ref")

	var buf strings.Builder
	_, err := resolveRunWorktree(context.Background(), repo, "", "lane-bad", "", "", &buf)
	require.Error(t, err)
	var typed *wtree.InvalidDefaultBaseError
	require.ErrorAs(t, err, &typed)
	require.Equal(t, wtree.WorktreeDefaultBaseOption, typed.Option)
	require.Equal(t, "no-such-ref", typed.Ref)
	require.Contains(t, err.Error(), "options.worktree.default_base")
	require.Contains(t, err.Error(), "no-such-ref")
	_, statErr := os.Stat(filepath.Join(repo, "worktrees", "lane-bad"))
	require.True(t, os.IsNotExist(statErr))
}

func TestResolveRunWorktreeLaggingBaseWarns(t *testing.T) {
	isolateRunWorktreeGlobals(t)
	repo := makeRunWorktreeOriginRepo(t)
	rtAdvanceOrigin(t, repo, 2)

	var buf strings.Builder
	_, err := resolveRunWorktree(context.Background(), repo, "", "lane-lag", "", "", &buf)
	require.NoError(t, err)
	trimmed := strings.TrimSpace(buf.String())
	require.NotEmpty(t, trimmed)
	lines := strings.Split(trimmed, "\n")
	require.Len(t, lines, 1)
	require.Contains(t, trimmed,
		"warning: worktree base HEAD lags origin/main by 2 commits")
	require.Contains(t, trimmed, "--base origin/main")
	require.Contains(t, trimmed, "options.worktree.default_base")
}

func TestResolveRunWorktreeCurrentBaseSilent(t *testing.T) {
	isolateRunWorktreeGlobals(t)
	repo := makeRunWorktreeOriginRepo(t)
	mainSha := rtGit(t, repo, "rev-parse", "main")

	var buf strings.Builder
	_, err := resolveRunWorktree(context.Background(), repo, "", "lane-cur", "", "", &buf)
	require.NoError(t, err)
	require.Equal(t, mainSha, rtWorktreeBranchSha(t, repo, "lane-cur"))
	require.Empty(t, buf.String())
}

// Revert-check: the --base flag help must document the config option, the
// refusal behavior, and the stale-base warning.
func TestRunBaseFlagHelpDocumentsOptionAndWarning(t *testing.T) {
	cmd := NewRunCmd()
	flag := cmd.Flags().Lookup("base")
	require.NotNil(t, flag)
	usage := flag.Usage
	require.Contains(t, usage, "options.worktree.default_base")
	require.Contains(t, usage, "main checkout's HEAD")
	require.Contains(t, usage, "warning")
	require.Contains(t, usage, "--worktree")
}
