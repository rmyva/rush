package sessverify

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdtest"
	"github.com/PHPCraftdream/rush/internal/session/state/sessionfacts"
	"github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

// runVerify drives runSessionsVerify through a fresh command with the given
// flag argv and the given app setup + fix-turn runner, capturing stdout.
func runVerify(t *testing.T, setup func(*cobra.Command) (*app.App, error), runner fixTurnRunner, args ...string) (string, error) {
	t.Helper()
	var buf bytes.Buffer
	cmd := NewSessionsVerifyCmd(setup)
	cmd.SetOut(&buf)
	cmd.SetErr(&buf)
	cmd.SetContext(context.Background())
	require.NoError(t, cmd.Flags().Parse(args))
	err := runSessionsVerify(cmd, nil, setup, runner)
	return buf.String(), err
}

// runVerifySession is runVerify with the session id supplied.
func runVerifySession(t *testing.T, setup func(*cobra.Command) (*app.App, error), runner fixTurnRunner, sessionID string, args ...string) (string, error) {
	t.Helper()
	var buf bytes.Buffer
	cmd := NewSessionsVerifyCmd(setup)
	cmd.SetOut(&buf)
	cmd.SetErr(&buf)
	cmd.SetContext(context.Background())
	require.NoError(t, cmd.Flags().Parse(args))
	err := runSessionsVerify(cmd, []string{sessionID}, setup, runner)
	return buf.String(), err
}

// gitRun runs one git command in dir and requires it to succeed.
func gitRun(t *testing.T, dir string, args ...string) {
	t.Helper()
	c := platform.Command(context.Background(), "git", args...)
	c.Dir = dir
	var out bytes.Buffer
	c.Stdout = &out
	c.Stderr = &out
	require.NoErrorf(t, c.Run(), "git %s failed: %s", strings.Join(args, " "), out.String())
}

// newGitRepoWithWorktree creates a real git repo at main with a committed
// file and a linked worktree at main/worktrees/lane-a (branch lane-a).
func newGitRepoWithWorktree(t *testing.T) (main, worktree string) {
	t.Helper()
	main = t.TempDir()
	gitRun(t, main, "init")
	gitRun(t, main, "config", "user.email", "test@example.com")
	gitRun(t, main, "config", "user.name", "Test")
	gitRun(t, main, "config", "core.autocrlf", "false")
	require.NoError(t, os.WriteFile(filepath.Join(main, "seed.txt"), []byte("seed\n"), 0o644))
	gitRun(t, main, "add", ".")
	gitRun(t, main, "commit", "-m", "init")
	worktree = filepath.Join(main, "worktrees", "lane-a")
	gitRun(t, main, "worktree", "add", worktree, "-b", "lane-a")
	return main, worktree
}

// fingerprint walks dir (skipping .git) and returns the sorted
// relpath\x00content strings — a cheap "did anything change" snapshot.
func fingerprint(t *testing.T, dir string) []string {
	t.Helper()
	var lines []string
	err := filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			if info.Name() == ".git" {
				return filepath.SkipDir
			}
			return nil
		}
		rel, relErr := filepath.Rel(dir, path)
		if relErr != nil {
			return relErr
		}
		content, readErr := os.ReadFile(path)
		if readErr != nil {
			return readErr
		}
		lines = append(lines, rel+"\x00"+string(content))
		return nil
	})
	require.NoError(t, err)
	sort.Strings(lines)
	return lines
}

func TestSessionsVerifyRowsPassInWorktree(t *testing.T) {
	// Lock isolation: keep the machine lock out of shared tmp and give it a
	// unique name. No t.Parallel here.
	t.Setenv("TMPDIR", t.TempDir())
	t.Setenv("TMP", os.Getenv("TMPDIR"))
	t.Setenv("TEMP", os.Getenv("TMPDIR"))

	main, worktree := newGitRepoWithWorktree(t)
	a, _, _ := cmdtest.NewActivityCmdApp(t)
	ctx := context.Background()
	sess, err := a.Sessions.Create(ctx, "lane-a")
	require.NoError(t, err)
	_, err = a.DB().ExecContext(ctx, "UPDATE sessions SET workspace_root = ? WHERE id = ?", worktree, sess.ID)
	require.NoError(t, err)

	var runnerCalls int
	runner := func(context.Context, string, string, string, string) error {
		runnerCalls++
		return nil
	}
	setup := func(*cobra.Command) (*app.App, error) { return a, nil }

	out, err := runVerifySession(t, setup, runner, sess.ID,
		"--verify", "echo one >> out.log",
		"--verify", "echo two >> out.log",
		"--rounds", "0",
		"--verify-lock", "sessverify-pass-worktree-"+sess.ID,
	)
	require.NoError(t, err)

	wtLog, readErr := os.ReadFile(filepath.Join(worktree, "out.log"))
	require.NoError(t, readErr, "out.log must exist in the linked worktree")
	require.Equal(t, "one\ntwo\n", string(wtLog))

	_, mainStatErr := os.Stat(filepath.Join(main, "out.log"))
	require.True(t, os.IsNotExist(mainStatErr), "out.log must NOT exist in the main checkout")

	for _, want := range []string{"ROUND", "ROW", "NAME", "row-1", "row-2", "echo one >> out.log"} {
		require.Contains(t, out, want)
	}
	require.Equal(t, 0, runnerCalls, "no model turn with --rounds 0")
}

func TestSessionsVerifyJSONShape(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	t.Setenv("TMP", os.Getenv("TMPDIR"))
	t.Setenv("TEMP", os.Getenv("TMPDIR"))

	a, _, _ := cmdtest.NewActivityCmdApp(t)
	ctx := context.Background()
	wt := t.TempDir()
	sess, err := a.Sessions.Create(ctx, "json-shape")
	require.NoError(t, err)
	_, err = a.DB().ExecContext(ctx, "UPDATE sessions SET workspace_root = ? WHERE id = ?", wt, sess.ID)
	require.NoError(t, err)

	setup := func(*cobra.Command) (*app.App, error) { return a, nil }
	out, err := runVerifySession(t, setup, func(context.Context, string, string, string, string) error { return nil }, sess.ID,
		"--verify-row", "name=lint;cmd=echo LINT",
		"--verify-row", "name=fmt;cmd=echo FMT",
		"--json",
		"--verify-lock", "sessverify-json-shape-"+sess.ID,
	)
	require.NoError(t, err)

	var report verifyReport
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(out)), &report), "stdout must be one JSON document: %s", out)
	require.Equal(t, sess.ID, report.SessionID)
	require.Equal(t, wt, report.Worktree)
	require.True(t, report.OK)
	require.Len(t, report.Rounds, 1)
	require.False(t, report.Rounds[0].Failed)
	require.Equal(t, 1, report.Rounds[0].Round)
	require.Len(t, report.Rounds[0].Rows, 2)

	r1, r2 := report.Rounds[0].Rows[0], report.Rounds[0].Rows[1]
	require.Equal(t, 1, r1.Round)
	require.Equal(t, 1, r1.Row)
	require.Equal(t, "lint", r1.Name)
	require.Contains(t, r1.Cmd, "LINT")
	require.Equal(t, 0, r1.RC)
	require.Contains(t, r1.Tail, "LINT")
	require.GreaterOrEqual(t, r1.DurationMS, int64(0))

	require.Equal(t, 2, r2.Row)
	require.Equal(t, "fmt", r2.Name)
	require.Equal(t, 0, r2.RC)
	require.Contains(t, r2.Tail, "FMT")
	require.GreaterOrEqual(t, r2.DurationMS, int64(0))
}

func TestSessionsVerifyFailureExitsNonZeroWithoutRoundsAndChangesNothing(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	t.Setenv("TMP", os.Getenv("TMPDIR"))
	t.Setenv("TEMP", os.Getenv("TMPDIR"))

	a, _, _ := cmdtest.NewActivityCmdApp(t)
	ctx := context.Background()
	wt := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(wt, "fixture.txt"), []byte("keep me\n"), 0o644))
	sess, err := a.Sessions.Create(ctx, "failing")
	require.NoError(t, err)
	_, err = a.DB().ExecContext(ctx, "UPDATE sessions SET workspace_root = ? WHERE id = ?", wt, sess.ID)
	require.NoError(t, err)

	before := fingerprint(t, wt)
	var runnerCalls int
	runner := func(context.Context, string, string, string, string) error {
		runnerCalls++
		return nil
	}
	setup := func(*cobra.Command) (*app.App, error) { return a, nil }

	out, err := runVerifySession(t, setup, runner, sess.ID,
		"--verify-row", "cmd=exit 5",
		"--verify-lock", "sessverify-fail-"+sess.ID,
	)
	require.Error(t, err, "a failed row must make the CLI exit 1")
	require.Equal(t, 0, runnerCalls, "default rounds never starts a fix turn")
	require.Contains(t, out, "5")
	require.Contains(t, out, "--- round 1 row 1 (row-1) rc 5 ---")
	require.Equal(t, before, fingerprint(t, wt), "a failing verify changes nothing")
}

func TestSessionsVerifyRefusesLiveDriverAndChangesNothing(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	t.Setenv("TMP", os.Getenv("TMPDIR"))
	t.Setenv("TEMP", os.Getenv("TMPDIR"))

	a, _, store := cmdtest.NewActivityCmdApp(t)
	ctx := context.Background()
	wt := t.TempDir()
	sess, err := a.Sessions.Create(ctx, "live")
	require.NoError(t, err)
	_, err = a.DB().ExecContext(ctx, "UPDATE sessions SET workspace_root = ? WHERE id = ?", wt, sess.ID)
	require.NoError(t, err)
	require.NoError(t, store.ClaimSessionDriver(ctx, sess.ID))
	t.Cleanup(func() { _ = store.ReleaseSessionDriver(context.Background(), sess.ID) })

	before := fingerprint(t, wt)
	var runnerCalls int
	runner := func(context.Context, string, string, string, string) error {
		runnerCalls++
		return nil
	}
	setup := func(*cobra.Command) (*app.App, error) { return a, nil }

	_, err = runVerifySession(t, setup, runner, sess.ID,
		"--verify", "echo SHOULD_NOT_RUN > marker",
		"--verify-lock", "sessverify-live-"+sess.ID,
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "live driver")
	_, markerStatErr := os.Stat(filepath.Join(wt, "marker"))
	require.True(t, os.IsNotExist(markerStatErr), "the rows must not run")
	require.Equal(t, before, fingerprint(t, wt), "a refusal changes nothing")
	require.Equal(t, 0, runnerCalls)
}

func TestSessionsVerifyRefusesUnknownSession(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	t.Setenv("TMP", os.Getenv("TMPDIR"))
	t.Setenv("TEMP", os.Getenv("TMPDIR"))

	a, _, _ := cmdtest.NewActivityCmdApp(t)
	setup := func(*cobra.Command) (*app.App, error) { return a, nil }
	var runnerCalls int
	runner := func(context.Context, string, string, string, string) error {
		runnerCalls++
		return nil
	}
	_, err := runVerifySession(t, setup, runner, "does-not-exist",
		"--verify", "echo x",
		"--verify-lock", "sessverify-unknown",
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "session not found")
	require.Equal(t, 0, runnerCalls)
}

func TestSessionsVerifyRefusesMissingWorktreeAndBadFlags(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	t.Setenv("TMP", os.Getenv("TMPDIR"))
	t.Setenv("TEMP", os.Getenv("TMPDIR"))

	a, _, _ := cmdtest.NewActivityCmdApp(t)
	ctx := context.Background()
	setup := func(*cobra.Command) (*app.App, error) { return a, nil }
	newSession := func(t *testing.T, root string) string {
		t.Helper()
		sess, err := a.Sessions.Create(ctx, "refusal")
		require.NoError(t, err)
		if root != "" {
			_, err = a.DB().ExecContext(ctx, "UPDATE sessions SET workspace_root = ? WHERE id = ?", root, sess.ID)
			require.NoError(t, err)
		}
		return sess.ID
	}
	var runnerCalls int
	runner := func(context.Context, string, string, string, string) error {
		runnerCalls++
		return nil
	}

	t.Run("missingWorktree", func(t *testing.T) {
		id := newSession(t, filepath.Join(t.TempDir(), "missing"))
		_, err := runVerifySession(t, setup, runner, id, "--verify", "echo a", "--verify-lock", "sessverify-missing-wt")
		require.Error(t, err)
		require.Contains(t, err.Error(), "not a directory")
		require.Contains(t, err.Error(), "nothing was run")
		require.Equal(t, 0, runnerCalls)
	})

	t.Run("nothingToRun", func(t *testing.T) {
		id := newSession(t, t.TempDir())
		_, err := runVerifySession(t, setup, runner, id, "--verify-lock", "sessverify-empty")
		require.Error(t, err)
		require.Contains(t, err.Error(), "nothing to run")
		require.Equal(t, 0, runnerCalls)
	})

	t.Run("bothRowKinds", func(t *testing.T) {
		id := newSession(t, t.TempDir())
		_, err := runVerifySession(t, setup, runner, id,
			"--verify", "echo a", "--verify-row", "name=x;cmd=echo b", "--verify-lock", "sessverify-both")
		require.Error(t, err)
		require.Contains(t, err.Error(), "mutually exclusive")
		require.Equal(t, 0, runnerCalls)
	})

	t.Run("negativeRounds", func(t *testing.T) {
		id := newSession(t, t.TempDir())
		_, err := runVerifySession(t, setup, runner, id, "--verify", "echo a", "--rounds", "-1", "--verify-lock", "sessverify-neg")
		require.Error(t, err)
		require.Contains(t, err.Error(), "--rounds")
		require.Equal(t, 0, runnerCalls)
	})

	t.Run("bothRoundsAliases", func(t *testing.T) {
		id := newSession(t, t.TempDir())
		_, err := runVerifySession(t, setup, runner, id,
			"--verify", "echo a", "--rounds", "1", "--verify-rounds", "1", "--verify-lock", "sessverify-alias")
		require.Error(t, err)
		require.Contains(t, err.Error(), "same setting")
		require.Equal(t, 0, runnerCalls)
	})
}

func TestSessionsVerifyFixTurnLoopRestartsAtRowOne(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	t.Setenv("TMP", os.Getenv("TMPDIR"))
	t.Setenv("TEMP", os.Getenv("TMPDIR"))

	a, _, _ := cmdtest.NewActivityCmdApp(t)
	ctx := context.Background()
	wt := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(wt, "fail-marker"), []byte("x"), 0o644))
	sess, err := a.Sessions.Create(ctx, "fixloop")
	require.NoError(t, err)
	_, err = a.DB().ExecContext(ctx, "UPDATE sessions SET workspace_root = ? WHERE id = ?", wt, sess.ID)
	require.NoError(t, err)

	var runnerCalls int
	var lastPrompt string
	runner := func(_ context.Context, _ string, _, _ string, prompt string) error {
		runnerCalls++
		lastPrompt = prompt
		require.Contains(t, prompt, "row 2")
		require.Contains(t, prompt, "exit code 7")
		require.Contains(t, prompt, "echo r2 >> log; if [ -f fail-marker ]; then exit 7; fi")
		require.NoError(t, os.Remove(filepath.Join(wt, "fail-marker")))
		return nil
	}
	setup := func(*cobra.Command) (*app.App, error) { return a, nil }

	out, err := runVerifySession(t, setup, runner, sess.ID,
		"--verify", "echo r1 >> log",
		"--verify", "echo r2 >> log; if [ -f fail-marker ]; then exit 7; fi",
		"--verify", "echo r3 >> log",
		"--rounds", "1",
		"--verify-lock", "sessverify-fixloop-"+sess.ID,
	)
	require.NoError(t, err)
	require.Equal(t, 1, runnerCalls, "exactly one fix turn")
	require.Contains(t, lastPrompt, "row 2")

	logContent, readErr := os.ReadFile(filepath.Join(wt, "log"))
	require.NoError(t, readErr)
	require.Equal(t, "r1\nr2\nr1\nr2\nr3\n", string(logContent), "round 2 restarts at row 1; row 3 did not run in round 1")
	require.Contains(t, out, "--- round 1 row 2 (row-2) rc 7 ---")
	require.Regexp(t, `(?m)^2\s+1\s+row-1`, out, "round 2 must restart at row 1")
}

func TestSessionsVerifyFixTurnBudgetExhausted(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	t.Setenv("TMP", os.Getenv("TMPDIR"))
	t.Setenv("TEMP", os.Getenv("TMPDIR"))

	a, _, _ := cmdtest.NewActivityCmdApp(t)
	ctx := context.Background()
	wt := t.TempDir()
	sess, err := a.Sessions.Create(ctx, "budget")
	require.NoError(t, err)
	_, err = a.DB().ExecContext(ctx, "UPDATE sessions SET workspace_root = ? WHERE id = ?", wt, sess.ID)
	require.NoError(t, err)

	var runnerCalls int
	runner := func(context.Context, string, string, string, string) error {
		runnerCalls++
		return nil
	}
	setup := func(*cobra.Command) (*app.App, error) { return a, nil }

	out, err := runVerifySession(t, setup, runner, sess.ID,
		"--verify", "exit 3",
		"--rounds", "1",
		"--verify-lock", "sessverify-budget-"+sess.ID,
	)
	require.Error(t, err)
	require.Equal(t, 1, runnerCalls, "2 rounds total: initial + 1 fix round")
	require.Contains(t, out, "round 1")
	require.Contains(t, out, "round 2")
}

func TestBuildFixTurnArgs(t *testing.T) {
	require.Equal(t, []string{"run", "--role", "smart", "--session", "sid", "--cwd", "/wt", "--data-dir", "/dd", "--json", "fix it"},
		buildFixTurnArgs("sid", "/wt", "/dd", "fix it"))
}

func TestSessionsVerifyHelpDocumentsFlagsAndExitCodes(t *testing.T) {
	cmd := NewSessionsVerifyCmd(func(*cobra.Command) (*app.App, error) { return nil, nil })
	require.Equal(t, "verify <session-id>", cmd.Use)
	for _, name := range []string{"verify", "verify-row", "verify-wrap", "verify-lock", "verify-env", "verify-timeout", "rounds", "verify-rounds", "json"} {
		f := cmd.Flags().Lookup(name)
		require.NotNilf(t, f, "flag --%s missing", name)
		require.NotEmptyf(t, f.Usage, "flag --%s has empty usage", name)
		require.Containsf(t, cmd.Long, "--"+name, "help must document --%s", name)
	}
	for _, want := range []string{"Exit codes", "live driver", "never", "worktree", "parent"} {
		require.Containsf(t, cmd.Long, want, "help must mention %q", want)
	}
}

// Revert-check: drop the unread-facts branch and a slow store lets the check
// run over a live lane.
func TestRefuseLiveLane(t *testing.T) {
	t.Parallel()
	require.NoError(t, refuseLiveLane("s", sessionfacts.ActivityFacts{}))
	require.ErrorContains(t, refuseLiveLane("s", sessionfacts.ActivityFacts{Driver: &sessionhosts.SessionDriver{PID: 42}}), "PID 42")
	require.ErrorContains(t, refuseLiveLane("s", sessionfacts.ActivityFacts{Unreadable: []string{"the session's driver markers"}}), "driver markers")
}

// The documented JSON names the row for a single --verify too.
func TestSessionsVerifySingleCommandNamesItsRow(t *testing.T) {
	_, worktree := newGitRepoWithWorktree(t)
	a, _, _ := cmdtest.NewActivityCmdApp(t)
	sess, err := a.Sessions.Create(t.Context(), "lane-a")
	require.NoError(t, err)
	_, err = a.DB().ExecContext(t.Context(), "UPDATE sessions SET workspace_root = ? WHERE id = ?", worktree, sess.ID)
	require.NoError(t, err)
	out, err := runVerifySession(t, func(*cobra.Command) (*app.App, error) { return a, nil }, nil, sess.ID,
		"--json", "--verify", "exit 3", "--verify-lock", "sessverify-single-"+sess.ID)
	require.ErrorContains(t, err, "row 1 (row-1): exit 3 (rc 3)")
	var report verifyReport
	require.NoError(t, json.Unmarshal([]byte(out), &report))
	require.Len(t, report.Rounds, 1)
	require.Len(t, report.Rounds[0].Rows, 1)
	row := report.Rounds[0].Rows[0]
	require.Equal(t, 1, row.Row)
	require.Equal(t, "row-1", row.Name)
	require.Equal(t, "exit 3", row.Cmd)
}
