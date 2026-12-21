// Unit tests for `rush run --worktree` flag validation, session id checks,
// mirror flushing, and the run-layer wiring into wtree.PrepareWorktree.
package run

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/app"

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
	c.Flags().Bool("fetch", false, "")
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
		fetch     bool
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
		{name: "fetch without slug", fetch: true, wantErrBy: "--fetch require --worktree"},
		{name: "fetch with slug ok", slug: "task-a", fetch: true},
		{name: "invalid slug dotdot", slug: "..", wantErrBy: "worktree slug"},
		{name: "invalid slug uppercase", slug: "A", wantErrBy: "worktree slug"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cmd := newWorktreeFlagTestCmd()
			require.NoError(t, cmd.Flags().Set("cwd", tc.cwd))
			require.NoError(t, cmd.Flags().Set("data-dir", tc.dataDir))
			if tc.fetch {
				require.NoError(t, cmd.Flags().Set("fetch", "true"))
			}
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
	// B2: an empty-stdout attempt now synthesizes its own envelope instead
	// of leaving the previous attempt's envelope in place.
	latest, err := os.ReadFile(latestPath)
	require.NoError(t, err)
	var secondEnvelope map[string]any
	require.NoError(t, json.Unmarshal(latest, &secondEnvelope))
	require.Equal(t, "no_output", secondEnvelope["exit_reason"])
	require.InDelta(t, 0.0, secondEnvelope["exit_code"], 0)
	require.Empty(t, secondEnvelope["stderr_tail"])
	require.Equal(t, "task-a", secondEnvelope["session_id"])
	require.Equal(t, true, secondEnvelope["synthesized"])
	secondOutput := latest
	latestErr, err := os.ReadFile(filepath.Join(stdinDir, "task-a.err"))
	require.NoError(t, err)
	require.Empty(t, latestErr)
	archives, err := filepath.Glob(filepath.Join(stdinDir, "task-a.*.out"))
	require.NoError(t, err)
	require.Len(t, archives, 1)
	archivedSecond, err := os.ReadFile(archives[0])
	require.NoError(t, err)
	require.Equal(t, firstOutput, archivedSecond)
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
	require.Len(t, archives, 2)
	archived, err := os.ReadFile(archives[0])
	require.NoError(t, err)
	require.Equal(t, firstOutput, archived)
	archived, err = os.ReadFile(archives[1])
	require.NoError(t, err)
	require.Equal(t, secondOutput, archived)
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
	target, err := resolveRunWorktree(context.Background(), repo, "", "lane-cfg", "", "", &buf, false)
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
	_, err := resolveRunWorktree(context.Background(), repo, "", "lane-x", "alt", "", &buf, false)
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
	_, err := resolveRunWorktree(context.Background(), repo, "", "lane-old", "", "", &buf, false)
	require.NoError(t, err)
	require.Equal(t, c1, rtWorktreeBranchSha(t, repo, "lane-old"))
	require.Empty(t, buf.String())
}

func TestResolveRunWorktreeUnresolvableConfiguredBaseRefused(t *testing.T) {
	isolateRunWorktreeGlobals(t)
	repo := makeRunWorktreeOriginRepo(t)
	writeRunWorktreeOption(t, repo, "no-such-ref")

	var buf strings.Builder
	_, err := resolveRunWorktree(context.Background(), repo, "", "lane-bad", "", "", &buf, false)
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
	_, err := resolveRunWorktree(context.Background(), repo, "", "lane-lag", "", "", &buf, false)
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
	_, err := resolveRunWorktree(context.Background(), repo, "", "lane-cur", "", "", &buf, false)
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

// runWorktreeMirrorMu serializes the tests that swap the package-global
// os.Stdout/os.Stderr via StartStreamMirror so t.Parallel() tests stay
// deterministic without sleeps.
var runWorktreeMirrorMu sync.Mutex

// runWorktreeMirrorAttempt starts a stream mirror, emits out/errText (if
// non-empty), and finishes the attempt with the given exit info.
// runWorktreeAttemptClock hands each attempt a distinct timestamp so the
// timestamped archive names never collide across attempts in one test.
var runWorktreeAttemptClock atomic.Int64

func runWorktreeMirrorAttempt(t *testing.T, mainRoot string, out, errText []byte, exit runWorktreeExit) {
	t.Helper()
	runWorktreeMirrorMu.Lock()
	defer runWorktreeMirrorMu.Unlock()
	mirror, mirrorErr := wtree.StartStreamMirror()
	require.NoError(t, mirrorErr)
	if len(out) > 0 {
		_, writeErr := os.Stdout.Write(out)
		require.NoError(t, writeErr)
	}
	if len(errText) > 0 {
		_, writeErr := os.Stderr.Write(errText)
		require.NoError(t, writeErr)
	}
	w := &runWorktree{
		sessionID: "task-a",
		mainRoot:  mainRoot,
		mirror:    mirror,
		prevCwd:   mustGetwd(t),
		startedAt: time.Date(2025, 3, 4, 5, 6, 7, int(time.Duration(runWorktreeAttemptClock.Add(1))*time.Microsecond), time.UTC),
	}
	w.finishWithExit(exit)
}

func runWorktreeReadLatest(t *testing.T, mainRoot, name string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(mainRoot, ".rush", "stdin", name))
	require.NoError(t, err)
	return string(data)
}

// TestRunWorktreeResultEnvelope pins the B2 contract: every --worktree
// attempt leaves a result record for its own attempt, even with empty
// stdout, and a real envelope is never replaced by a synthesized one.
func TestRunWorktreeResultEnvelope(t *testing.T) {
	t.Parallel()
	t.Run("empty stdout synthesizes envelope and archives previous", func(t *testing.T) {
		t.Parallel()
		mainRoot := t.TempDir()
		stdinDir := filepath.Join(mainRoot, ".rush", "stdin")
		require.NoError(t, os.MkdirAll(stdinDir, 0o755))
		prev := `{"exit_reason":"end_turn","session_id":"task-a"}`
		require.NoError(t, os.WriteFile(filepath.Join(stdinDir, "task-a.out"), []byte(prev), 0o644))
		require.NoError(t, os.WriteFile(filepath.Join(stdinDir, "task-a.err"), []byte("old stderr"), 0o644))

		runWorktreeMirrorAttempt(t, mainRoot, nil, []byte("boom line"),
			runWorktreeExit{reason: "end_turn", code: 7, codeKnown: true})

		var envelope map[string]any
		require.NoError(t, json.Unmarshal([]byte(runWorktreeReadLatest(t, mainRoot, "task-a.out")), &envelope),
			"synthesized envelope must be valid JSON: %s", runWorktreeReadLatest(t, mainRoot, "task-a.out"))
		require.Equal(t, "end_turn", envelope["exit_reason"])
		require.InDelta(t, 7.0, envelope["exit_code"], 0)
		require.Equal(t, "boom line", envelope["stderr_tail"])
		require.Equal(t, "task-a", envelope["session_id"])
		require.Equal(t, true, envelope["synthesized"])
		archives, err := filepath.Glob(filepath.Join(stdinDir, "task-a.*.out"))
		require.NoError(t, err)
		require.Len(t, archives, 1)
		archived, err := os.ReadFile(archives[0])
		require.NoError(t, err)
		require.Equal(t, prev, string(archived), "previous envelope must be archived")
		// .err semantics unchanged: latest replaced, previous archived.
		require.Equal(t, "boom line", runWorktreeReadLatest(t, mainRoot, "task-a.err"))
		errArchives, err := filepath.Glob(filepath.Join(stdinDir, "task-a.*.err"))
		require.NoError(t, err)
		require.Len(t, errArchives, 1)
		archivedErr, err := os.ReadFile(errArchives[0])
		require.NoError(t, err)
		require.Equal(t, "old stderr", string(archivedErr))
	})

	t.Run("real envelope never replaced by synthesized", func(t *testing.T) {
		t.Parallel()
		mainRoot := t.TempDir()
		// Attempt 1 prints nothing → its synthesized envelope lands in .out.
		runWorktreeMirrorAttempt(t, mainRoot, nil, []byte("quiet stderr"), runWorktreeExit{})
		synth := runWorktreeReadLatest(t, mainRoot, "task-a.out")
		// Attempt 2 prints a real envelope → it must replace latest, and
		// the synthesized one must be archived, never vice versa.
		real := `{"exit_reason":"end_turn","result":"real output"}`
		runWorktreeMirrorAttempt(t, mainRoot, []byte(real), []byte("first stderr"),
			runWorktreeExit{reason: "end_turn", code: 0, codeKnown: true})

		latest := runWorktreeReadLatest(t, mainRoot, "task-a.out")
		require.Equal(t, real, latest, "a real envelope must never be overwritten by a synthesized one")
		archives, err := filepath.Glob(filepath.Join(mainRoot, ".rush", "stdin", "task-a.*.out"))
		require.NoError(t, err)
		require.Len(t, archives, 1)
		archived, err := os.ReadFile(archives[0])
		require.NoError(t, err)
		require.Equal(t, synth, string(archived), "the archived record is the synthesized one")
	})

	t.Run("exit info known vs unknown", func(t *testing.T) {
		t.Parallel()
		// Unknown outcome at the finish site: no_output / 0.
		mainRoot := t.TempDir()
		runWorktreeMirrorAttempt(t, mainRoot, nil, nil, runWorktreeExit{})
		var envelope struct {
			ExitReason string `json:"exit_reason"`
			ExitCode   int    `json:"exit_code"`
		}
		require.NoError(t, json.Unmarshal([]byte(runWorktreeReadLatest(t, mainRoot, "task-a.out")), &envelope))
		require.Equal(t, "no_output", envelope.ExitReason)
		require.Equal(t, 0, envelope.ExitCode)

		// Mapping at the RunE return site.
		require.Equal(t, runWorktreeExit{reason: "error", code: 75, codeKnown: true},
			runWorktreeExitFromResult(nil, StopError{Message: "stopped"}))
		require.Equal(t, runWorktreeExit{reason: "error", code: 1, codeKnown: true},
			runWorktreeExitFromResult(nil, fmt.Errorf("boom")))
		require.Equal(t, runWorktreeExit{reason: "end_turn", code: 0, codeKnown: true},
			runWorktreeExitFromResult(&app.RunResult{ExitReason: "end_turn"}, nil))
		require.Equal(t, runWorktreeExit{}, runWorktreeExitFromResult(nil, nil))
	})
}
