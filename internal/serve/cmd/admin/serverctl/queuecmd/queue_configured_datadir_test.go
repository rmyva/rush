package queuecmd

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdtest"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"github.com/stretchr/testify/require"
)

// TestQueueRunCmdRun_HonorsConfiguredDataDir is the regression test for task
// #233 finding 5: queueRunCmd's RunE re-read the raw --data-dir flag value
// directly (falling back to filepath.Join(cwd, ".rush") only when the flag
// was EMPTY) instead of using the already-resolved a.Config().Options.
// DataDirectory that setupApp(cmd) had just computed — the same
// "prefer the raw flag over the resolved value" anti-pattern task #224 fixed
// in sessions_kill.go (finding 1).
//
// The cleanest repro is a configured data_directory in a project rush.json
// with NO --data-dir flag passed at all: the pre-fix code's empty-flag
// fallback branch computed filepath.Join(cwd, ".rush") unconditionally,
// completely ignoring the project's configured data_directory — even though
// setupApp's config.Init had already resolved the correct
// (config-driven) value onto `a`. (A relative --data-dir flag value alone
// doesn't reliably distinguish the two code paths here, because
// queueRunCmd's own setupApp(cmd) call — which runs before the buggy
// line — already performs the --cwd chdir as a side effect via
// config.Init -> ResolveCwd, so a bare relative flag string used directly
// happens to resolve against that same already-chdir'd process cwd. The
// configured-data_directory-in-rush.json case has no such coincidental
// overlap: the pre-fix fallback never looks at the config file at all.)
//
// This seeds a rush.json at the project dir with a non-default
// data_directory, runs the real queueRunCmd.RunE with --data-dir left empty,
// and asserts the queue lock file it creates (<dataDir>/queue.lock, left on
// disk by acquireSpawnLock/release) appears at the CONFIGURED location
// (<projectDir>/<configured-data-dir>/queue.lock) rather than the pre-fix
// <projectDir>/.rush/queue.lock guess.
func TestQueueRunCmdRun_HonorsConfiguredDataDir(t *testing.T) {
	root := NewQueueCmd()
	queueRunCmd := queueChild(t, root, "run")
	tmp := isolateConfigEnvForTests(t)

	// Capture the real starting cwd BEFORE ResolveCwd (invoked inside RunE
	// via --cwd, both directly and through setupApp) os.Chdir()s the whole
	// process into projectDir — and restore it once the test is done. On
	// Windows a directory that is still the process's cwd cannot be
	// removed, which would otherwise make t.TempDir()'s cleanup fail to
	// delete projectDir.
	origCwd, err := os.Getwd()
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.Chdir(origCwd) })

	projectDir := filepath.Join(tmp, "project")
	require.NoError(t, os.MkdirAll(projectDir, 0o755))

	// A configured data_directory that is NOT ".rush" — the pre-fix
	// fallback's hardcoded guess — so the two are trivially distinguishable.
	const configuredDataDirName = "configured-via-rush-json"
	wantDataDir := filepath.Clean(filepath.Join(projectDir, configuredDataDirName))

	configJSON := `{"options": {"data_directory": "` + configuredDataDirName + `"}}`
	require.NoError(t, os.WriteFile(filepath.Join(projectDir, "rush.json"), []byte(configJSON), 0o644))

	// Deliberately EMPTY --data-dir: the pre-fix bug only manifests on this
	// branch (its non-empty-flag branch used the flag value verbatim, which
	// is a different, already-covered case — see the doc comment above).
	ensureRootFlagStandIns(queueRunCmd, "")
	if f := queueRunCmd.Flags().Lookup("cwd"); f == nil {
		queueRunCmd.Flags().StringP("cwd", "c", "", "")
	}
	require.NoError(t, queueRunCmd.Flags().Set("cwd", projectDir))
	t.Cleanup(func() { _ = queueRunCmd.Flags().Set("cwd", "") })
	if f := queueRunCmd.Flags().Lookup("concurrent"); f == nil {
		queueRunCmd.Flags().Int("concurrent", 1, "")
	}
	require.NoError(t, queueRunCmd.Flags().Set("concurrent", "1"))
	require.NoError(t, queueRunCmd.Flags().Set("stop-on-fail", "false"))
	require.NoError(t, queueRunCmd.Flags().Set("max-tasks", "0"))
	queueRunCmd.SetContext(context.Background())

	stderr := cmdtest.CaptureStderr(t, func() {
		runErr := queueRunCmd.RunE(queueRunCmd, nil)
		require.NoError(t, runErr)
	})
	t.Logf("queue run stderr:\n%s", stderr)
	require.Contains(t, stderr, "processed 0 task(s)")

	// Assert BEFORE any cleanup/handle-release helper touches wantDataDir —
	// waitForSQLiteHandleRelease works by actually calling os.RemoveAll on
	// its target as its "is it released yet" probe, so it must run only
	// once every assertion against the directory's contents is done.
	wantLockPath := filepath.Join(wantDataDir, "queue.lock")
	require.FileExists(t, wantLockPath,
		"queue lock must be created at the rush.json-configured data dir, not the pre-fix <cwd>/.rush guess")

	// Sanity: the WRONG (pre-fix) path — <projectDir>/.rush — must not have
	// a queue lock, so a false pass can't hide behind some coincidental
	// overlap.
	wrongLockPath := filepath.Join(projectDir, ".rush", "queue.lock")
	_, wrongStatErr := os.Stat(wrongLockPath)
	require.True(t, os.IsNotExist(wrongStatErr),
		"pre-fix wrong path (<cwd>/.rush) must not have a queue lock either, to keep the assertion meaningful")

	// queueRunCmd.RunE's own setupApp/a.Shutdown() already ran (deferred
	// inside RunE, which has returned by now), but on Windows the SQLite
	// file handle can take a moment to actually release — wait for it so
	// t.TempDir()'s cleanup (RemoveAll on tmp, which contains wantDataDir)
	// doesn't race a still-open handle. Must run LAST: it actually deletes
	// wantDataDir as its release-probe mechanism.
	waitForSQLiteHandleRelease(t, wantDataDir)
}

// runoptsTestConfigJSON is a minimal rush.json valid for SetupAppLite and
// config.ReviewerModelConfigured (withReviewer selects the models.reviewer
// entry that arms --until-review-pass).
func runoptsTestConfigJSON(withReviewer bool) string {
	reviewer := ""
	if withReviewer {
		reviewer = `,"reviewer":{"provider":"local","model":"r"}`
	}
	return `{"options":{"disable_default_providers":true},"providers":{"local":{"id":"local","name":"Local","type":"openai-compat","base_url":"http://127.0.0.1:1","api_key":"test-only","discover_models":false,"models":[{"id":"m","name":"M","context_window":200000,"default_max_tokens":128},{"id":"r","name":"R","context_window":200000,"default_max_tokens":128}]}},"models":{"smart":{"provider":"local","model":"m"},"fast":{"provider":"local","model":"m"}` + reviewer + `}}`
}

// resetRunOptsFlags registers a t.Cleanup that resets the run-input flags on
// the given `queue add` command object. NewQueueCmd() returns package-level
// command objects, so flags set by one test would otherwise leak into later
// tests in this package.
func resetRunOptsFlags(t *testing.T, add *cobra.Command) {
	t.Cleanup(func() {
		resetStringFlag := func(name, val string) {
			if f := add.Flags().Lookup(name); f != nil {
				f.Value.Set(val)
				f.Changed = false
			}
		}
		resetSliceFlag := func(name string) {
			if f := add.Flags().Lookup(name); f != nil {
				if sv, ok := f.Value.(pflag.SliceValue); ok {
					_ = sv.Replace(nil)
				}
				f.Changed = false
			}
		}
		resetStringFlag("until-review-pass", "false")
		resetStringFlag("max-attempts", "3")
		resetSliceFlag("prompt-file")
		resetSliceFlag("system-prompt-include")
		resetStringFlag("role", "")
	})
}

// TestQueueAddStoresAndRunForwardsRunOptsFlags covers the fork patch
// (runopts) end to end: `queue add` reads the shared run-input flags via
// runopts.Read (repeatable --prompt-file becomes the prompt, stdin is NOT
// consumed), stores them on the row and `queue run` forwards them verbatim
// to the spawned rush run argv (--until-review-pass, --max-attempts 5, the
// --system-prompt-include path) after the stored flags.
func TestQueueAddStoresAndRunForwardsRunOptsFlags(t *testing.T) {
	tmp := isolateConfigEnvForTests(t)

	origCwd, err := os.Getwd()
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.Chdir(origCwd) })

	projectDir := filepath.Join(tmp, "project")
	dataDir := filepath.Join(projectDir, ".rush")
	require.NoError(t, os.MkdirAll(dataDir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, "rush.json"), []byte(runoptsTestConfigJSON(true)), 0o644))

	prompt1 := filepath.Join(tmp, "prompt1.md")
	prompt2 := filepath.Join(tmp, "prompt2.md")
	rules := filepath.Join(tmp, "rules.md")
	require.NoError(t, os.WriteFile(prompt1, []byte("PART-ONE\n"), 0o644))
	require.NoError(t, os.WriteFile(prompt2, []byte("PART-TWO\n"), 0o644))
	require.NoError(t, os.WriteFile(rules, []byte("RULE-MARKER\n"), 0o644))

	root := NewQueueCmd()
	add := queueChild(t, root, "add")
	run := queueChild(t, root, "run")

	for _, cmd := range []*cobra.Command{add, run} {
		ensureRootFlagStandIns(cmd, dataDir)
		if f := cmd.Flags().Lookup("cwd"); f == nil {
			cmd.Flags().StringP("cwd", "c", "", "")
		}
		require.NoError(t, cmd.Flags().Set("cwd", projectDir))
	}
	t.Cleanup(func() { _ = add.Flags().Set("cwd", "") })
	t.Cleanup(func() { _ = run.Flags().Set("cwd", "") })

	require.NoError(t, add.Flags().Set("role", "smart"))
	require.NoError(t, add.Flags().Set("until-review-pass", "true"))
	require.NoError(t, add.Flags().Set("max-attempts", "5"))
	require.NoError(t, add.Flags().Set("prompt-file", prompt1))
	require.NoError(t, add.Flags().Set("prompt-file", prompt2))
	require.NoError(t, add.Flags().Set("system-prompt-include", rules))
	resetRunOptsFlags(t, add)

	// Stdin carries content that must NOT become the prompt: a passed
	// --prompt-file wins and stdin is never read.
	oldStdin := os.Stdin
	r, w, err := os.Pipe()
	require.NoError(t, err)
	_, err = w.WriteString("SHOULD-NOT-READ")
	require.NoError(t, err)
	os.Stdin = r
	t.Cleanup(func() {
		os.Stdin = oldStdin
		_ = r.Close()
		_ = w.Close()
	})
	add.SetContext(context.Background())
	addErr := add.RunE(add, nil)
	require.NoError(t, addErr)

	require.NoError(t, run.Flags().Set("concurrent", "1"))
	require.NoError(t, run.Flags().Set("stop-on-fail", "false"))
	require.NoError(t, run.Flags().Set("max-tasks", "0"))
	run.SetContext(context.Background())

	var mu sync.Mutex
	var capturedArgs []string
	var capturedPrompt string
	queueTaskExecOverride = func(args []string, cwd, prompt string) ([]byte, error) {
		mu.Lock()
		capturedArgs = append([]string(nil), args...)
		capturedPrompt = prompt
		mu.Unlock()
		out, _ := json.Marshal(map[string]any{
			"cost_usd":    0,
			"tokens":      0,
			"exit_reason": "done",
		})
		return out, nil
	}
	t.Cleanup(func() { queueTaskExecOverride = nil })

	stderr := cmdtest.CaptureStderr(t, func() {
		runErr := run.RunE(run, nil)
		require.NoError(t, runErr)
	})
	require.Contains(t, stderr, "processed 1 task(s)")

	mu.Lock()
	defer mu.Unlock()
	untilIdx := indexOf(capturedArgs, "--until-review-pass")
	maxIdx := indexOf(capturedArgs, "--max-attempts")
	attemptsIdx := maxIdx + 1
	includeIdx := indexOf(capturedArgs, "--system-prompt-include")
	require.GreaterOrEqual(t, untilIdx, 0, "argv must forward --until-review-pass: %v", capturedArgs)
	require.Greater(t, maxIdx, untilIdx, "--max-attempts must follow --until-review-pass: %v", capturedArgs)
	require.Equal(t, "5", capturedArgs[attemptsIdx], "--max-attempts value must be forwarded verbatim")
	require.Greater(t, includeIdx, attemptsIdx, "--system-prompt-include must follow the retry flags: %v", capturedArgs)
	require.Equal(t, rules, capturedArgs[includeIdx+1])
	require.Equal(t, "PART-ONE\n\nPART-TWO", capturedPrompt,
		"prompt must be the --prompt-file files in order (one blank line apart); stdin must NOT be included")

	waitForSQLiteHandleRelease(t, dataDir)
}

// indexOf returns the first index of needle in haystack, or -1.
func indexOf(haystack []string, needle string) int {
	for i, s := range haystack {
		if s == needle {
			return i
		}
	}
	return -1
}

// TestQueueAddUntilReviewPassRefusalsChangeNothing proves every
// --until-review-pass refusal happens inside runopts.Read BEFORE any state
// changes: no queue database is created, no session or queue row is written
// and the data directory is left exactly as it was.
func TestQueueAddUntilReviewPassRefusalsChangeNothing(t *testing.T) {
	tmp := isolateConfigEnvForTests(t)

	origCwd, err := os.Getwd()
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.Chdir(origCwd) })

	// Subtest 1: --role reviewer is refused and no file appears next to the
	// existing config.
	t.Run("reviewer role refused", func(t *testing.T) {
		projectDir := filepath.Join(tmp, "project-reviewer")
		dataDir := filepath.Join(projectDir, ".rush")
		require.NoError(t, os.MkdirAll(dataDir, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(dataDir, "rush.json"), []byte(runoptsTestConfigJSON(true)), 0o644))

		root := NewQueueCmd()
		add := queueChild(t, root, "add")
		ensureRootFlagStandIns(add, dataDir)
		if f := add.Flags().Lookup("cwd"); f == nil {
			add.Flags().StringP("cwd", "c", "", "")
		}
		require.NoError(t, add.Flags().Set("cwd", projectDir))
		t.Cleanup(func() { _ = add.Flags().Set("cwd", "") })
		require.NoError(t, add.Flags().Set("role", "reviewer"))
		require.NoError(t, add.Flags().Set("until-review-pass", "true"))
		resetRunOptsFlags(t, add)

		err := add.RunE(add, nil)
		require.ErrorContains(t, err, "--role reviewer")

		entries, err := os.ReadDir(dataDir)
		require.NoError(t, err)
		require.Len(t, entries, 1)
		require.Equal(t, "rush.json", entries[0].Name())
	})

	// Subtest 2: a missing reviewer model is refused and the not-yet-existing
	// data dir path is never created.
	t.Run("missing reviewer refused", func(t *testing.T) {
		projectDir2 := filepath.Join(tmp, "project-noreviewer")
		require.NoError(t, os.MkdirAll(projectDir2, 0o755))
		dataDir2 := filepath.Join(projectDir2, ".rush")
		require.NoError(t, os.MkdirAll(dataDir2, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(dataDir2, "rush.json"), []byte(runoptsTestConfigJSON(false)), 0o644))
		untouchedData := filepath.Join(tmp, "untouched-data")

		root := NewQueueCmd()
		add := queueChild(t, root, "add")
		ensureRootFlagStandIns(add, untouchedData)
		if f := add.Flags().Lookup("cwd"); f == nil {
			add.Flags().StringP("cwd", "c", "", "")
		}
		require.NoError(t, add.Flags().Set("cwd", projectDir2))
		t.Cleanup(func() { _ = add.Flags().Set("cwd", "") })
		require.NoError(t, add.Flags().Set("role", "smart"))
		require.NoError(t, add.Flags().Set("until-review-pass", "true"))

		err := add.RunE(add, nil)
		require.ErrorContains(t, err, "no reviewer model is configured")
		require.ErrorContains(t, err, "models.reviewer")

		_, err = os.Stat(untouchedData)
		require.True(t, os.IsNotExist(err), "the untouched data dir must never be created")
		entries, err := os.ReadDir(projectDir2)
		require.NoError(t, err)
		require.Len(t, entries, 1, "the project dir must gain no database or session state")
		require.Equal(t, ".rush", entries[0].Name())
	})

	// Subtest 3: an out-of-range --max-attempts is refused in the
	// reviewer-configured project and no file appears beyond the config.
	t.Run("max attempts out of range refused", func(t *testing.T) {
		projectDir3 := filepath.Join(tmp, "project-maxattempts")
		dataDir3 := filepath.Join(projectDir3, ".rush")
		require.NoError(t, os.MkdirAll(dataDir3, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(dataDir3, "rush.json"), []byte(runoptsTestConfigJSON(true)), 0o644))

		root := NewQueueCmd()
		add := queueChild(t, root, "add")
		ensureRootFlagStandIns(add, dataDir3)
		if f := add.Flags().Lookup("cwd"); f == nil {
			add.Flags().StringP("cwd", "c", "", "")
		}
		require.NoError(t, add.Flags().Set("cwd", projectDir3))
		t.Cleanup(func() { _ = add.Flags().Set("cwd", "") })
		require.NoError(t, add.Flags().Set("role", "smart"))
		require.NoError(t, add.Flags().Set("until-review-pass", "true"))
		require.NoError(t, add.Flags().Set("max-attempts", "11"))
		resetRunOptsFlags(t, add)

		err := add.RunE(add, nil)
		require.ErrorContains(t, err, "between 1 and 10")
		require.ErrorContains(t, err, "11")

		entries, err := os.ReadDir(dataDir3)
		require.NoError(t, err)
		require.Len(t, entries, 1)
		require.Equal(t, "rush.json", entries[0].Name())
	})
}

// An empty --prompt-file is refused; it must not fall back to reading stdin.
func TestQueueAddEmptyPromptFileDoesNotReadStdin(t *testing.T) {
	tmp := isolateConfigEnvForTests(t)
	t.Chdir(tmp)
	dataDir := filepath.Join(tmp, ".rush")
	require.NoError(t, os.MkdirAll(dataDir, 0o755))
	empty := filepath.Join(tmp, "empty.md")
	require.NoError(t, os.WriteFile(empty, []byte("\n"), 0o644))

	add := queueChild(t, NewQueueCmd(), "add")
	ensureRootFlagStandIns(add, dataDir)
	resetRunOptsFlags(t, add)
	require.NoError(t, add.Flags().Set("role", "smart"))
	require.NoError(t, add.Flags().Set("prompt-file", empty))

	oldStdin := os.Stdin
	r, w, err := os.Pipe()
	require.NoError(t, err)
	_, err = w.WriteString("FROM-STDIN")
	require.NoError(t, err)
	require.NoError(t, w.Close())
	os.Stdin = r
	t.Cleanup(func() { os.Stdin = oldStdin; _ = r.Close() })
	add.SetContext(context.Background())
	require.ErrorContains(t, add.RunE(add, nil), "no prompt provided")
}
