package queuecmd

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdtest"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/queue"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestQueueRunCmdRun_ForwardsDataDirToSpawnedChild is the regression test for
// task #247: queueRunCmd's RunE resolves dataDir from the already-resolved
// a.Config().Options.DataDirectory (honoring an explicit --data-dir on the
// PARENT `queue run` invocation, or a configured data_directory — see
// queue_configured_datadir_test.go for that half), but runQueueTask — which
// spawns each task as its own `rush run --session ...` subprocess — never
// forwarded that resolved value on to the child. Each spawned child then
// re-resolved its OWN data dir from scratch starting at --cwd, which for an
// explicit parent --data-dir diverges from what the parent queue actually
// used: the child could read/write session state in a different DB than the
// one the queue claimed the task from.
//
// This seeds a parent `queue run` with an explicit --data-dir that differs
// from the cwd-based default (<cwd>/.rush), queues one task, runs the real
// queueRunCmd.RunE, and uses the queueTaskExecOverride test seam (queue.go)
// to intercept the argv that would have been passed to the spawned child
// rush run process — without actually spawning one — asserting
// "--data-dir <resolved-parent-dir>" is present verbatim.
func TestQueueRunCmdRun_ForwardsDataDirToSpawnedChild(t *testing.T) {
	root := NewQueueCmd()
	queueAddCmd := queueChild(t, root, "add")
	queueRunCmd := queueChild(t, root, "run")
	tmp := isolateConfigEnvForTests(t)

	origCwd, err := os.Getwd()
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.Chdir(origCwd) })

	projectDir := filepath.Join(tmp, "project")
	require.NoError(t, os.MkdirAll(projectDir, 0o755))

	// Explicit --data-dir on the PARENT, deliberately NOT <cwd>/.rush (the
	// default a child would independently re-derive if it ignored the
	// parent's resolved value entirely), so the two are trivially
	// distinguishable.
	explicitDataDir := filepath.Clean(filepath.Join(tmp, "explicit-parent-datadir"))

	ensureRootFlagStandIns(queueRunCmd, explicitDataDir)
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

	// Seed one pending task directly via `queue add`'s own command so the
	// task exists for `queue run` to claim, exercising the same app/db seam
	// queueRunCmd.RunE itself will reopen.
	ensureRootFlagStandIns(queueAddCmd, explicitDataDir)
	if f := queueAddCmd.Flags().Lookup("cwd"); f == nil {
		queueAddCmd.Flags().StringP("cwd", "c", "", "")
	}
	require.NoError(t, queueAddCmd.Flags().Set("cwd", projectDir))
	t.Cleanup(func() { _ = queueAddCmd.Flags().Set("cwd", "") })
	queueAddCmd.SetContext(context.Background())

	oldStdin := os.Stdin
	r, w, err := os.Pipe()
	require.NoError(t, err)
	_, err = w.WriteString("hello from task #247 regression test")
	require.NoError(t, err)
	require.NoError(t, w.Close())
	os.Stdin = r
	addErr := queueAddCmd.RunE(queueAddCmd, nil)
	os.Stdin = oldStdin
	require.NoError(t, addErr)

	// Install the test-only exec seam (queue.go) to intercept the argv that
	// runQueueTask would otherwise hand to platform.Command/execCmd.Output,
	// capturing it instead of spawning a real `rush run` child process.
	var mu sync.Mutex
	var capturedArgs []string
	queueTaskExecOverride = func(args []string, cwd, prompt string) ([]byte, error) {
		mu.Lock()
		capturedArgs = append([]string(nil), args...)
		mu.Unlock()
		out, _ := json.Marshal(map[string]any{
			"cost_usd":    0.0,
			"tokens":      int64(0),
			"exit_reason": "done",
		})
		return out, nil
	}
	t.Cleanup(func() { queueTaskExecOverride = nil })

	stderr := cmdtest.CaptureStderr(t, func() {
		runErr := queueRunCmd.RunE(queueRunCmd, nil)
		require.NoError(t, runErr)
	})
	t.Logf("queue run stderr:\n%s", stderr)
	require.Contains(t, stderr, "processed 1 task(s)")

	mu.Lock()
	defer mu.Unlock()
	require.NotEmpty(t, capturedArgs, "queueTaskExecOverride must have been invoked for the queued task")

	found := false
	for i, a := range capturedArgs {
		if a == "--data-dir" && i+1 < len(capturedArgs) {
			require.Equal(t, explicitDataDir, capturedArgs[i+1],
				"spawned child's --data-dir must match the parent's own resolved data dir, not be omitted or re-derived")
			found = true
			break
		}
	}
	require.True(t, found, "spawned child argv must include --data-dir: %v", capturedArgs)

	waitForSQLiteHandleRelease(t, explicitDataDir)
}

// Tests for `rush queue add --fetch` persistence and forwarding: the
// fetch switch is stored on the task row and forwarded verbatim as
// `--fetch` to the spawned `rush run` by queue run.

// Revert-check: drop the worktree_fetch column/field and the flag value
// is lost between `queue add` and `queue run`.
func TestQueueAddFetchPersisted(t *testing.T) {
	env := newQueueTestEnv(t)
	addPrompt(t, env, "fetch lane", map[string]string{
		"worktree": "lane-f", "base": "main", "fetch": "true",
	})
	task := singleTask(t, env)
	assert.Equal(t, "lane-f", task.Worktree)
	assert.True(t, task.WorktreeFetch, "--fetch must be persisted on the task row")

	env2 := newQueueTestEnv(t)
	addPrompt(t, env2, "plain lane", map[string]string{"worktree": "lane-g"})
	assert.False(t, singleTask(t, env2).WorktreeFetch)
}

// Revert-check: accept --fetch without --worktree and the queued run has
// no worktree to fetch into.
func TestQueueAddFetchWithoutWorktreeRefused(t *testing.T) {
	env := newQueueTestEnv(t)
	err := addPromptErr(t, env, "p", map[string]string{"fetch": "true"})
	require.ErrorContains(t, err, "requires --worktree")
	assert.Empty(t, listJSON(t, env))
}

// Revert-check: drop the forwarding line in runQueueTaskOutcome and a
// queued --fetch task spawns rush run WITHOUT --fetch.
func TestQueueRunForwardsFetchToRushRun(t *testing.T) {
	env := newQueueTestEnv(t)
	var mu sync.Mutex
	var calls []capturedCall
	queueTaskExecOverride = func(args []string, cwd, prompt string) ([]byte, error) {
		mu.Lock()
		calls = append(calls, capturedCall{args: append([]string(nil), args...), prompt: prompt})
		mu.Unlock()
		return []byte(`{"session_id":"lane-h","exit_reason":"stop"}`), nil
	}

	addPrompt(t, env, "fetch lane", map[string]string{
		"worktree": "lane-h", "base": "main", "fetch": "true",
	})
	require.NoError(t, runQueue(t, env))

	mu.Lock()
	got := append([]capturedCall(nil), calls...)
	mu.Unlock()
	require.Len(t, got, 1)
	assert.Contains(t, got[0].args, "--fetch",
		"queue run must forward --fetch verbatim to rush run")
	consecutiveArgPairs(t, got[0].args, [][2]string{
		{"--worktree", "lane-h"}, {"--base", "main"},
	})
}

// Revert-check: forward --fetch unconditionally and non-fetch tasks
// change behavior.
func TestQueueRunNoFetchFlagWithoutFetch(t *testing.T) {
	env := newQueueTestEnv(t)
	var mu sync.Mutex
	var calls []capturedCall
	queueTaskExecOverride = func(args []string, cwd, prompt string) ([]byte, error) {
		mu.Lock()
		calls = append(calls, capturedCall{args: append([]string(nil), args...), prompt: prompt})
		mu.Unlock()
		return []byte(`{"session_id":"lane-i","exit_reason":"stop"}`), nil
	}

	addPrompt(t, env, "plain lane", map[string]string{"worktree": "lane-i"})
	require.NoError(t, runQueue(t, env))

	mu.Lock()
	got := append([]capturedCall(nil), calls...)
	mu.Unlock()
	require.Len(t, got, 1)
	assert.NotContains(t, got[0].args, "--fetch")
	task := singleTask(t, env)
	assert.False(t, task.WorktreeFetch)
}

// TestQueueRunCmdRun_ForwardsVerifyFlagsToSpawnedChild covers the fork patch
// (verify): the --verify* flags accepted by `queue add` are stored on the
// queue_tasks row and are appended verbatim to the spawned rush run argv in
// the same order they were given (--verify, --verify-rounds 0, --verify-lock,
// the two --verify-env pairs, --verify-timeout). An explicit --verify-rounds
// 0 must survive (it is a meaningful "verify once, no fix turn").
func TestQueueRunCmdRun_ForwardsVerifyFlagsToSpawnedChild(t *testing.T) {
	root := NewQueueCmd()
	queueAddCmd := queueChild(t, root, "add")
	queueRunCmd := queueChild(t, root, "run")
	tmp := isolateConfigEnvForTests(t)

	origCwd, err := os.Getwd()
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.Chdir(origCwd) })
	projectDir := filepath.Join(tmp, "project")
	require.NoError(t, os.MkdirAll(projectDir, 0o755))
	dataDir := filepath.Join(tmp, "parent-datadir")

	ensureRootFlagStandIns(queueRunCmd, dataDir)
	if f := queueRunCmd.Flags().Lookup("cwd"); f == nil {
		queueRunCmd.Flags().StringP("cwd", "c", "", "")
	}
	require.NoError(t, queueRunCmd.Flags().Set("cwd", projectDir))
	t.Cleanup(func() { _ = queueRunCmd.Flags().Set("cwd", "") })
	require.NoError(t, queueRunCmd.Flags().Set("concurrent", "1"))
	require.NoError(t, queueRunCmd.Flags().Set("stop-on-fail", "false"))
	require.NoError(t, queueRunCmd.Flags().Set("max-tasks", "0"))
	queueRunCmd.SetContext(context.Background())

	ensureRootFlagStandIns(queueAddCmd, dataDir)
	if f := queueAddCmd.Flags().Lookup("cwd"); f == nil {
		queueAddCmd.Flags().StringP("cwd", "c", "", "")
	}
	require.NoError(t, queueAddCmd.Flags().Set("cwd", projectDir))
	t.Cleanup(func() { _ = queueAddCmd.Flags().Set("cwd", "") })
	require.NoError(t, queueAddCmd.Flags().Set("verify", "go test ./..."))
	require.NoError(t, queueAddCmd.Flags().Set("verify-rounds", "0"))
	require.NoError(t, queueAddCmd.Flags().Set("verify-lock", "w406-verify"))
	require.NoError(t, queueAddCmd.Flags().Set("verify-env", "GOFLAGS=-count=1"))
	require.NoError(t, queueAddCmd.Flags().Set("verify-env", "WV_PROBE=1"))
	require.NoError(t, queueAddCmd.Flags().Set("verify-timeout", "5m"))
	queueAddCmd.SetContext(context.Background())

	// Queue the task via `queue add`'s own RunE (stdin prompt).
	oldStdin := os.Stdin
	r, w, err := os.Pipe()
	require.NoError(t, err)
	_, err = w.WriteString("verify forwarding task")
	require.NoError(t, err)
	require.NoError(t, w.Close())
	os.Stdin = r
	addErr := queueAddCmd.RunE(queueAddCmd, nil)
	os.Stdin = oldStdin
	require.NoError(t, r.Close())
	require.NoError(t, addErr)

	var mu sync.Mutex
	var capturedArgs []string
	queueTaskExecOverride = func(args []string, cwd, prompt string) ([]byte, error) {
		mu.Lock()
		capturedArgs = append([]string(nil), args...)
		mu.Unlock()
		out, _ := json.Marshal(map[string]any{"exit_reason": "done"})
		return out, nil
	}
	t.Cleanup(func() { queueTaskExecOverride = nil })

	stderr := cmdtest.CaptureStderr(t, func() {
		runErr := queueRunCmd.RunE(queueRunCmd, nil)
		require.NoError(t, runErr)
	})
	require.Contains(t, stderr, "processed 1 task(s)")

	mu.Lock()
	defer mu.Unlock()
	// The verbatim, ordered tail of the spawned argv.
	want := []string{
		"--verify", "go test ./...",
		"--verify-rounds", "0",
		"--verify-lock", "w406-verify",
		"--verify-env", "GOFLAGS=-count=1",
		"--verify-env", "WV_PROBE=1",
		"--verify-timeout", "5m0s",
	}
	// Order: the verify block appears contiguously at the argv tail.
	require.Equal(t, want, capturedArgs[len(capturedArgs)-len(want):],
		"verify flags must be forwarded verbatim, in order, at the argv tail: %v", capturedArgs)

	waitForSQLiteHandleRelease(t, dataDir)
}

// TestQueueTaskVerifyPersistenceRoundTrip checks the typed verify fields on
// the row (fork patch (verify)): AddTask stores them, Get returns them, the
// explicit --verify-rounds 0 survives as a non-NULL 0, and VerifyEnvPairs
// splits the stored newline-joined pairs back apart.
func TestQueueTaskVerifyPersistenceRoundTrip(t *testing.T) {
	db := setupTestDB(t)
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()
	q := queue.NewService(db)
	id, err := q.AddTask(ctx, queue.Task{
		Prompt:        "verify task",
		VerifyCommand: "go test ./...",
		VerifyRounds:  sql.NullInt64{Int64: 0, Valid: true},
		VerifyLock:    "w406-verify",
		VerifyEnv:     "GOFLAGS=-count=1\nWV_PROBE=1",
		VerifyTimeout: "5m0s",
	})
	require.NoError(t, err)
	stored, err := q.Get(ctx, id)
	require.NoError(t, err)
	require.Equal(t, "go test ./...", stored.VerifyCommand)
	require.True(t, stored.VerifyRounds.Valid)
	require.Equal(t, int64(0), stored.VerifyRounds.Int64, "an explicit --verify-rounds 0 must survive")
	require.Equal(t, "w406-verify", stored.VerifyLock)
	require.Equal(t, "GOFLAGS=-count=1\nWV_PROBE=1", stored.VerifyEnv)
	require.Equal(t, []string{"GOFLAGS=-count=1", "WV_PROBE=1"}, stored.VerifyEnvPairs())
	require.Equal(t, "5m0s", stored.VerifyTimeout)

	// A task without --verify keeps every verify field zero-valued and
	// forwards nothing.
	plain, err := q.AddTask(ctx, queue.Task{Prompt: "plain task"})
	require.NoError(t, err)
	storedPlain, err := q.Get(ctx, plain)
	require.NoError(t, err)
	require.Empty(t, storedPlain.VerifyCommand)
	require.False(t, storedPlain.VerifyRounds.Valid)
	require.Equal(t, []string{"run"}, appendVerifyTaskArgs([]string{"run"}, storedPlain),
		"a task without --verify forwards no verify flags")
}

// TestQueueAddWriteScope checks the write-scope lane (fork patch (write
// scope)): `queue add` validates the globs, stores them on the row, and
// appendScopeTaskArgs forwards them verbatim to the spawned rush run.
func TestQueueAddWriteScope(t *testing.T) {
	env := newQueueTestEnv(t)
	addPrompt(t, env, "hi", map[string]string{
		"write-scope":  "src/**",
		"write-deny":   "src/gen/**",
		"scope-revert": "true",
	})
	stored := singleTask(t, env)
	assert.Equal(t, "src/**", stored.WriteScope)
	assert.Equal(t, "src/gen/**", stored.WriteDeny)
	assert.True(t, stored.ScopeRevert, "--scope-revert must be persisted")
	assert.Equal(t,
		[]string{"run", "--write-scope", "src/**", "--write-deny", "src/gen/**", "--scope-revert"},
		appendScopeTaskArgs([]string{"run"}, stored),
		"the stored scope flags must be forwarded verbatim to the spawned rush run")

	env2 := newQueueTestEnv(t)
	addPrompt(t, env2, "plain lane", nil)
	assert.Equal(t, []string{"run"}, appendScopeTaskArgs([]string{"run"}, singleTask(t, env2)),
		"a plain task forwards no scope flags")

	env3 := newQueueTestEnv(t)
	err := addPromptErr(t, env3, "p", map[string]string{"write-scope": "../x"})
	require.ErrorContains(t, err, "--write-scope",
		"an invalid write-scope glob must be rejected at add time, before stdin is read")
	assert.Empty(t, listJSON(t, env3))
}

// TestAppendVerifyTaskArgsRowsAndWrap covers the chunk-2b extension of
// appendVerifyTaskArgs: stored --verify-row specs and --verify-wrap are
// forwarded verbatim (--verify-rounds, --verify-lock, [--verify-env...],
// --verify-timeout, --verify-row xN, --verify-wrap), as are additional
// stored --verify commands; a legacy single --verify task keeps the exact
// pre-2b argv.
func TestAppendVerifyTaskArgsRowsAndWrap(t *testing.T) {
	got := appendVerifyTaskArgs([]string{"run"}, queue.Task{
		VerifyRows:   `["name=lint;cmd=echo a","name=fmt;cmd=echo b"]`,
		VerifyWrap:   "capc 10",
		VerifyRounds: sql.NullInt64{Int64: 2, Valid: true},
		VerifyLock:   "lk",
		VerifyEnv:    "A=1",
	})
	assert.Equal(t, []string{
		"run",
		"--verify-rounds", "2",
		"--verify-lock", "lk",
		"--verify-env", "A=1",
		"--verify-row", "name=lint;cmd=echo a",
		"--verify-row", "name=fmt;cmd=echo b",
		"--verify-wrap", "capc 10",
	}, got)

	got = appendVerifyTaskArgs([]string{"run"}, queue.Task{
		VerifyCommand:  "echo a",
		VerifyCommands: `["echo b"]`,
	})
	assert.Equal(t, []string{"run", "--verify", "echo a", "--verify", "echo b"}, got)

	assert.Equal(t, []string{"run"}, appendVerifyTaskArgs([]string{"run"}, queue.Task{}))
}

// TestQueueTaskVerifyRowsPersistenceRoundTrip checks that the JSON-array
// verify_commands/verify_rows columns and verify_wrap round-trip through
// AddTask/Get.
func TestQueueTaskVerifyRowsPersistenceRoundTrip(t *testing.T) {
	db := setupTestDB(t)
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()
	q := queue.NewService(db)

	id, err := q.AddTask(ctx, queue.Task{
		Prompt:         "rows task",
		VerifyCommand:  "echo a",
		VerifyCommands: queue.EncodeVerifyList([]string{"echo b"}),
		VerifyRows:     queue.EncodeVerifyList([]string{"name=lint;cmd=echo a", "name=fmt;cmd=echo b"}),
		VerifyWrap:     "capc 10",
	})
	require.NoError(t, err)
	stored, err := q.Get(ctx, id)
	require.NoError(t, err)
	require.Equal(t, []string{"echo b"}, stored.VerifyCommandList())
	require.Equal(t, []string{"name=lint;cmd=echo a", "name=fmt;cmd=echo b"}, stored.VerifyRowSpecs())
	require.Equal(t, "capc 10", stored.VerifyWrap)

	rowsOnly, err := q.AddTask(ctx, queue.Task{
		Prompt:     "rows only",
		VerifyRows: queue.EncodeVerifyList([]string{"name=x;cmd=echo hi"}),
	})
	require.NoError(t, err)
	storedRows, err := q.Get(ctx, rowsOnly)
	require.NoError(t, err)
	require.Empty(t, storedRows.VerifyCommand)
	require.Equal(t, []string{"name=x;cmd=echo hi"}, storedRows.VerifyRowSpecs())
	require.Nil(t, storedRows.VerifyCommandList())
}

// TestQueueAddVerifyRowsValidationFailsFast: readQueueAddVerifyFlags must
// reject malformed flag shapes BEFORE any stdin read (no stdin is installed
// here; a blocking read would hang the test).
func TestQueueAddVerifyRowsValidationFailsFast(t *testing.T) {
	tmp := isolateConfigEnvForTests(t)
	_ = tmp

	buildAdd := func() *cobra.Command {
		root := NewQueueCmd()
		addCmd := queueChild(t, root, "add")
		ensureRootFlagStandIns(addCmd, filepath.Join(tmp, "datadir"))
		addCmd.SetContext(context.Background())
		return addCmd
	}

	addCmd := buildAdd()
	require.NoError(t, addCmd.Flags().Set("verify", "echo a"))
	require.NoError(t, addCmd.Flags().Set("verify-row", "name=x;cmd=echo b"))
	err := addCmd.RunE(addCmd, nil)
	require.ErrorContains(t, err, "mutually exclusive")

	addCmd = buildAdd()
	require.NoError(t, addCmd.Flags().Set("verify-row", "cwd=../x;cmd=echo hi"))
	err = addCmd.RunE(addCmd, nil)
	require.ErrorContains(t, err, "cwd")

	addCmd = buildAdd()
	require.NoError(t, addCmd.Flags().Set("verify-wrap", "capc 10"))
	err = addCmd.RunE(addCmd, nil)
	require.ErrorContains(t, err, "--verify-wrap requires")
}

// TestQueueAddVerifyRowsForwardedToSpawnedRun: `queue add` with repeatable
// --verify-row / --verify-wrap / repeatable --verify stores them on the row
// and `queue run` forwards them verbatim, in order, at the spawned argv tail.
func TestQueueAddVerifyRowsForwardedToSpawnedRun(t *testing.T) {
	tmp := isolateConfigEnvForTests(t)

	origCwd, err := os.Getwd()
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.Chdir(origCwd) })
	projectDir := filepath.Join(tmp, "project")
	require.NoError(t, os.MkdirAll(projectDir, 0o755))
	dataDir := filepath.Join(tmp, "rows-datadir")

	// buildCmds constructs a FRESH queue command tree per subcase: cobra
	// StringArray flags append on every Set and cannot be reset.
	buildCmds := func(setFlags func(addCmd *cobra.Command)) (*cobra.Command, *cobra.Command) {
		root := NewQueueCmd()
		addCmd := queueChild(t, root, "add")
		runCmd := queueChild(t, root, "run")

		ensureRootFlagStandIns(runCmd, dataDir)
		if f := runCmd.Flags().Lookup("cwd"); f == nil {
			runCmd.Flags().StringP("cwd", "c", "", "")
		}
		require.NoError(t, runCmd.Flags().Set("cwd", projectDir))
		require.NoError(t, runCmd.Flags().Set("concurrent", "1"))
		require.NoError(t, runCmd.Flags().Set("stop-on-fail", "false"))
		require.NoError(t, runCmd.Flags().Set("max-tasks", "0"))
		runCmd.SetContext(context.Background())

		ensureRootFlagStandIns(addCmd, dataDir)
		if f := addCmd.Flags().Lookup("cwd"); f == nil {
			addCmd.Flags().StringP("cwd", "c", "", "")
		}
		require.NoError(t, addCmd.Flags().Set("cwd", projectDir))
		setFlags(addCmd)
		addCmd.SetContext(context.Background())
		return addCmd, runCmd
	}

	addTask := func(addCmd *cobra.Command) {
		oldStdin := os.Stdin
		r, w, perr := os.Pipe()
		require.NoError(t, perr)
		_, werr := w.WriteString("rows forwarding task")
		require.NoError(t, werr)
		require.NoError(t, w.Close())
		os.Stdin = r
		addErr := addCmd.RunE(addCmd, nil)
		os.Stdin = oldStdin
		require.NoError(t, r.Close())
		require.NoError(t, addErr)
	}

	runAndCapture := func(runCmd *cobra.Command) {
		stderr := cmdtest.CaptureStderr(t, func() {
			runErr := runCmd.RunE(runCmd, nil)
			require.NoError(t, runErr)
		})
		require.Contains(t, stderr, "processed 1 task(s)")
	}

	var mu sync.Mutex
	var capturedArgs []string
	queueTaskExecOverride = func(args []string, cwd, prompt string) ([]byte, error) {
		mu.Lock()
		capturedArgs = append([]string(nil), args...)
		mu.Unlock()
		out, _ := json.Marshal(map[string]any{"exit_reason": "done"})
		return out, nil
	}
	t.Cleanup(func() { queueTaskExecOverride = nil })

	// Subcase 1: two --verify-row specs plus --verify-wrap/--verify-lock/--verify-rounds.
	addCmd, runCmd := buildCmds(func(addCmd *cobra.Command) {
		require.NoError(t, addCmd.Flags().Set("verify-row", "name=lint;cmd=echo a"))
		require.NoError(t, addCmd.Flags().Set("verify-row", "name=fmt;cmd=echo b"))
		require.NoError(t, addCmd.Flags().Set("verify-wrap", "capc 10"))
		require.NoError(t, addCmd.Flags().Set("verify-lock", "w542"))
		require.NoError(t, addCmd.Flags().Set("verify-rounds", "2"))
	})
	addTask(addCmd)
	runAndCapture(runCmd)

	mu.Lock()
	want := []string{
		"--verify-rounds", "2",
		"--verify-lock", "w542",
		"--verify-row", "name=lint;cmd=echo a",
		"--verify-row", "name=fmt;cmd=echo b",
		"--verify-wrap", "capc 10",
	}
	require.Equal(t, want, capturedArgs[len(capturedArgs)-len(want):],
		"--verify-row/--verify-wrap must be forwarded verbatim, in order, at the argv tail: %v", capturedArgs)
	mu.Unlock()

	// Subcase 2: repeatable --verify keeps the first command in the legacy
	// verify_command column and the rest as --verify, in order.
	capturedArgs = nil
	addCmd, runCmd = buildCmds(func(addCmd *cobra.Command) {
		require.NoError(t, addCmd.Flags().Set("verify", "echo a"))
		require.NoError(t, addCmd.Flags().Set("verify", "echo b"))
	})
	addTask(addCmd)
	runAndCapture(runCmd)

	mu.Lock()
	want2 := []string{
		"--verify", "echo a",
		"--verify", "echo b",
	}
	require.Equal(t, want2, capturedArgs[len(capturedArgs)-len(want2):],
		"repeatable --verify must be forwarded in order: %v", capturedArgs)
	mu.Unlock()

	waitForSQLiteHandleRelease(t, dataDir)
}
