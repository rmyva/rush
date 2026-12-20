package queuecmd

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdtest"
	"github.com/PHPCraftdream/rush/internal/store/db/storepath"

	"github.com/PHPCraftdream/rush/internal/serve/cmd/queue"
	_ "github.com/ncruces/go-sqlite3/driver"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setupTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite3", ":memory:")
	require.NoError(t, err)
	_, err = db.ExecContext(context.Background(), `CREATE TABLE queue_tasks (
		id TEXT PRIMARY KEY, session_id TEXT, prompt TEXT NOT NULL, role TEXT,
		max_cost REAL, max_tokens INTEGER, timeout_sec INTEGER,
		status TEXT NOT NULL, cost REAL DEFAULT 0, tokens INTEGER DEFAULT 0,
		exit_reason TEXT, created_at INTEGER NOT NULL, started_at INTEGER,
		finished_at INTEGER, workspace_root TEXT NOT NULL DEFAULT ''
	)`)
	require.NoError(t, err)
	return db
}

func TestRunQueueTaskPersistsEnvelopeUsage(t *testing.T) {
	const envelope = `{"session_id":"actual-session-id","exit_reason":"stop","usage":{"delta_tokens":4,"delta_cost_usd":0.25,"session":{"total_tokens":1234,"cost_usd":0.05}}}`
	queueTaskExecOverride = func(args []string, cwd, prompt string) ([]byte, error) { return []byte(envelope), nil }
	t.Cleanup(func() { queueTaskExecOverride = nil })
	task := queue.Task{ID: "queue-task", Prompt: "hello"}
	sessionID, cost, tokens, exitReason, err := runQueueTask(context.Background(), t.TempDir(), t.TempDir(), task)
	require.NoError(t, err)
	db := setupTestDB(t)
	t.Cleanup(func() { _ = db.Close() })
	q := queue.NewService(db)
	ctx := context.Background()
	id, err := q.Add(ctx, "", task.Prompt, "", 0, 0, 0)
	require.NoError(t, err)
	_, err = q.ClaimPending(ctx, 1)
	require.NoError(t, err)
	require.NoError(t, q.UpdateStatusWithSession(ctx, id, sessionID, queue.StatusDone, cost, tokens, exitReason))
	stored, err := q.Get(ctx, id)
	require.NoError(t, err)
	require.Equal(t, queue.StatusDone, stored.Status)
	require.Equal(t, "actual-session-id", stored.SessionID)
	require.Equal(t, 0.05, stored.Cost)
	require.EqualValues(t, 1234, stored.Tokens)
	require.Equal(t, "stop", stored.ExitReason)
}

func TestQueueRunCmdRun_FailedEnvelopeStillPersistsSessionAndUsage(t *testing.T) {
	root := NewQueueCmd()
	queueAddCmd := queueChild(t, root, "add")
	queueRunCmd := queueChild(t, root, "run")
	queueListCmd := queueChild(t, root, "list")
	tmp := isolateConfigEnvForTests(t)
	origOverride, origStdin := queueTaskExecOverride, os.Stdin
	t.Cleanup(func() { queueTaskExecOverride = origOverride; os.Stdin = origStdin })
	origCwd, err := os.Getwd()
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.Chdir(origCwd) })
	projectDir, dataDir := filepath.Join(tmp, "project"), filepath.Join(tmp, "data")
	require.NoError(t, os.MkdirAll(projectDir, 0o755))
	commands := []*cobra.Command{queueAddCmd, queueRunCmd, queueListCmd}
	for _, command := range commands {
		command.SetContext(context.Background())
		for _, name := range []string{"cwd", "data-dir", "json", "status", "concurrent", "stop-on-fail", "max-tasks"} {
			if flag := command.Flags().Lookup(name); flag != nil {
				cmdForCleanup, flagName, old := command, name, flag.Value.String()
				t.Cleanup(func() { _ = cmdForCleanup.Flags().Set(flagName, old) })
			}
		}
	}
	ensureRootFlagStandIns(queueAddCmd, dataDir)
	if queueAddCmd.Flags().Lookup("cwd") == nil {
		queueAddCmd.Flags().StringP("cwd", "c", "", "")
	}
	require.NoError(t, queueAddCmd.Flags().Set("cwd", projectDir))
	r, w, err := os.Pipe()
	require.NoError(t, err)
	_, err = w.WriteString("queued task")
	require.NoError(t, err)
	require.NoError(t, w.Close())
	os.Stdin = r
	addErr := queueAddCmd.RunE(queueAddCmd, nil)
	os.Stdin = origStdin
	require.NoError(t, r.Close())
	require.NoError(t, addErr)

	const failedEnvelope = `{"session_id":"failed-loop-session","exit_reason":"error","usage":{"delta_tokens":3,"delta_cost_usd":0.02,"session":{"total_tokens":99,"cost_usd":0.01}}}`
	queueTaskExecOverride = func(args []string, cwd, prompt string) ([]byte, error) {
		return []byte(failedEnvelope), fmt.Errorf("exit status 1")
	}
	ensureRootFlagStandIns(queueRunCmd, dataDir)
	if queueRunCmd.Flags().Lookup("cwd") == nil {
		queueRunCmd.Flags().StringP("cwd", "c", "", "")
	}
	for name, value := range map[string]string{"cwd": projectDir, "concurrent": "1", "stop-on-fail": "false", "max-tasks": "0"} {
		require.NoError(t, queueRunCmd.Flags().Set(name, value))
	}
	stderr := cmdtest.CaptureStderr(t, func() { require.NoError(t, queueRunCmd.RunE(queueRunCmd, nil)) })
	require.Contains(t, stderr, "processed 1 task(s)")
	ensureRootFlagStandIns(queueListCmd, dataDir)
	if queueListCmd.Flags().Lookup("cwd") == nil {
		queueListCmd.Flags().StringP("cwd", "c", "", "")
	}
	if queueListCmd.Flags().Lookup("json") == nil {
		queueListCmd.Flags().Bool("json", false, "")
	}
	require.NoError(t, queueListCmd.Flags().Set("cwd", projectDir))
	require.NoError(t, queueListCmd.Flags().Set("json", "true"))
	stdout := captureStdout(t, func() { require.NoError(t, queueListCmd.RunE(queueListCmd, nil)) })
	var got queue.Task
	require.NoError(t, json.Unmarshal([]byte(stdout), &got), "queue list --json output:\n%s", stdout)
	assert.Equal(t, queue.StatusFailed, got.Status)
	assert.Equal(t, "failed-loop-session", got.SessionID)
	assert.Equal(t, 0.01, got.Cost)
	assert.EqualValues(t, 99, got.Tokens)
	assert.Equal(t, "error", got.ExitReason)
	waitForSQLiteHandleRelease(t, dataDir)
}

func TestRunQueueTaskFallsBackToUsageDeltaWithoutSessionSnapshot(t *testing.T) {
	const envelope = `{"session_id":"delta-session","exit_reason":"stop","usage":{"delta_tokens":12,"delta_cost_usd":0.03}}`
	queueTaskExecOverride = func(args []string, cwd, prompt string) ([]byte, error) { return []byte(envelope), nil }
	t.Cleanup(func() { queueTaskExecOverride = nil })
	sessionID, cost, tokens, exitReason, err := runQueueTask(context.Background(), t.TempDir(), t.TempDir(), queue.Task{ID: "delta-task"})
	require.NoError(t, err)
	require.Equal(t, "delta-session", sessionID)
	require.Equal(t, 0.03, cost)
	require.EqualValues(t, 12, tokens)
	require.Equal(t, "stop", exitReason)
}

// End-to-end lane/retry/quota tests (rush queue add/list/show/run): real
// SQLite store, rush run replaced by queueTaskExecOverride, wall clock by
// queueNow/queueSleep. NOT parallel (global seams).
type queueTestEnv struct {
	t                          *testing.T
	root, add, list, show, run *cobra.Command
	projectDir, dataDir        string
}

func newQueueTestEnv(t *testing.T) *queueTestEnv {
	t.Helper()
	root := NewQueueCmd()
	env := &queueTestEnv{
		t:          t,
		root:       root,
		add:        queueChild(t, root, "add"),
		list:       queueChild(t, root, "list"),
		show:       queueChild(t, root, "show"),
		run:        queueChild(t, root, "run"),
		projectDir: "",
		dataDir:    "",
	}
	tmp := isolateConfigEnvForTests(t)
	origCwd, err := os.Getwd()
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.Chdir(origCwd) })
	env.projectDir = filepath.Join(tmp, "project")
	env.dataDir = filepath.Join(tmp, "datadir")
	require.NoError(t, os.MkdirAll(env.projectDir, 0o755))

	origOverride := queueTaskExecOverride
	origNow, origSleep := queueNow, queueSleep
	origStdin := os.Stdin
	t.Cleanup(func() {
		queueTaskExecOverride = origOverride
		queueNow, queueSleep = origNow, origSleep
		os.Stdin = origStdin
		waitForSQLiteHandleRelease(t, env.dataDir)
	})

	for _, command := range []*cobra.Command{env.add, env.list, env.show, env.run} {
		ensureRootFlagStandIns(command, env.dataDir)
		if command.Flags().Lookup("cwd") == nil {
			command.Flags().StringP("cwd", "c", "", "")
		}
		require.NoError(t, command.Flags().Set("cwd", env.projectDir))
		command.SetContext(context.Background())
	}
	for name, value := range map[string]string{"concurrent": "1", "stop-on-fail": "false", "max-tasks": "0", "retries": "2"} {
		require.NoError(t, env.run.Flags().Set(name, value))
	}
	return env
}

// addPrompt pipes prompt to stdin and runs `queue add`, returning the task id.
func addPrompt(t *testing.T, env *queueTestEnv, prompt string, flags map[string]string) string {
	t.Helper()
	for name, value := range flags {
		require.NoError(t, env.add.Flags().Set(name, value))
	}
	r, w, err := os.Pipe()
	require.NoError(t, err)
	_, err = w.WriteString(prompt)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	origStdin := os.Stdin
	os.Stdin = r
	stdout := captureStdout(t, func() { require.NoError(t, env.add.RunE(env.add, nil), "add failed (flags: %v)", flags) })
	os.Stdin = origStdin
	_ = r.Close()
	return strings.TrimSpace(stdout)
}

// addPromptErr returns the add RunE error instead of failing (refused adds).
func addPromptErr(t *testing.T, env *queueTestEnv, prompt string, flags map[string]string) error {
	t.Helper()
	for name, value := range flags {
		require.NoError(t, env.add.Flags().Set(name, value))
	}
	r, w, err := os.Pipe()
	require.NoError(t, err)
	_, err = w.WriteString(prompt)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	origStdin := os.Stdin
	os.Stdin = r
	var runErr error
	captureStdout(t, func() { runErr = env.add.RunE(env.add, nil) })
	os.Stdin = origStdin
	_ = r.Close()
	return runErr
}

// listJSON runs `queue list --json` and returns the decoded tasks.
func listJSON(t *testing.T, env *queueTestEnv) []queue.Task {
	t.Helper()
	require.NoError(t, env.list.Flags().Set("json", "true"))
	stdout := captureStdout(t, func() { require.NoError(t, env.list.RunE(env.list, nil)) })
	require.NoError(t, env.list.Flags().Set("json", "false"))
	var tasks []queue.Task
	for _, line := range strings.Split(strings.TrimSpace(stdout), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var got queue.Task
		require.NoError(t, json.Unmarshal([]byte(line), &got), "queue list --json line:\n%s", line)
		tasks = append(tasks, got)
	}
	return tasks
}

func listText(t *testing.T, env *queueTestEnv) string {
	t.Helper()
	require.NoError(t, env.list.Flags().Set("json", "false"))
	stdout := captureStdout(t, func() { require.NoError(t, env.list.RunE(env.list, nil)) })
	return stdout
}

func showOutput(t *testing.T, env *queueTestEnv, id string) string {
	t.Helper()
	return captureStdout(t, func() { require.NoError(t, env.show.RunE(env.show, []string{id})) })
}

func runQueue(t *testing.T, env *queueTestEnv) error {
	t.Helper()
	return env.run.RunE(env.run, nil)
}

func singleTask(t *testing.T, env *queueTestEnv) queue.Task {
	tasks := listJSON(t, env)
	require.Len(t, tasks, 1)
	return tasks[0]
}

func tasksBySession(t *testing.T, env *queueTestEnv) map[string]queue.Task {
	t.Helper()
	m := map[string]queue.Task{}
	for _, task := range listJSON(t, env) {
		m[task.SessionID] = task
	}
	return m
}

func getTask(t *testing.T, env *queueTestEnv, id string) queue.Task {
	t.Helper()
	db, q := openStore(t, env)
	defer db.Close()
	task, err := q.Get(context.Background(), id)
	require.NoError(t, err)
	return task
}

type capturedCall struct {
	args   []string
	prompt string
	at     time.Time
}

func sessionArg(args []string) string {
	for i, a := range args {
		if a == "--session" && i+1 < len(args) {
			return args[i+1]
		}
	}
	return ""
}

func argValue(args []string, flag string) string {
	for i, a := range args {
		if a == flag && i+1 < len(args) {
			return args[i+1]
		}
	}
	return ""
}

func consecutiveArgPairs(t *testing.T, args []string, pairs [][2]string) {
	t.Helper()
	for _, pair := range pairs {
		found := false
		for i := 0; i+1 < len(args); i++ {
			if args[i] == pair[0] && args[i+1] == pair[1] {
				found = true
				break
			}
		}
		require.True(t, found, "expected consecutive %q %q in args %v", pair[0], pair[1], args)
	}
}

type fakeClock struct {
	mu     sync.Mutex
	now    time.Time
	sleeps []time.Duration
}

func newFakeClock(start time.Time) *fakeClock { return &fakeClock{now: start} }

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Sleep(ctx context.Context, d time.Duration) error {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.sleeps = append(c.sleeps, d)
	c.mu.Unlock()
	return nil
}

func (c *fakeClock) Sleeps() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]time.Duration(nil), c.sleeps...)
}

func installClock(t *testing.T, clock *fakeClock) {
	t.Helper()
	queueNow = clock.Now
	queueSleep = clock.Sleep
}

func openStore(t *testing.T, env *queueTestEnv) (*sql.DB, *queue.Service) {
	t.Helper()
	db, err := sql.Open("sqlite3", storepath.StoreV1Path(env.dataDir))
	require.NoError(t, err)
	q := queue.NewServiceWithWorkspace(db, config.WorkspaceRoot(env.projectDir), config.WorkspaceHome())
	return db, q
}

func TestQueueAdd_WorktreeBaseBranchForwarded(t *testing.T) {
	env := newQueueTestEnv(t)
	var mu sync.Mutex
	var calls []capturedCall
	queueTaskExecOverride = func(args []string, cwd, prompt string) ([]byte, error) {
		mu.Lock()
		calls = append(calls, capturedCall{args: append([]string(nil), args...), prompt: prompt})
		mu.Unlock()
		return []byte(`{"session_id":"lane-a","exit_reason":"stop"}`), nil
	}

	id := addPrompt(t, env, "do it", map[string]string{
		"worktree": "lane-a", "base": "main", "branch": "feat/x",
	})
	require.NotEmpty(t, id)
	require.NoError(t, runQueue(t, env))

	mu.Lock()
	got := append([]capturedCall(nil), calls...)
	mu.Unlock()
	require.Len(t, got, 1)
	consecutiveArgPairs(t, got[0].args, [][2]string{
		{"--worktree", "lane-a"}, {"--base", "main"}, {"--branch", "feat/x"},
	})
	assert.Equal(t, "lane-a", argValue(got[0].args, "--session"), "worktree slug defaults the session")
	assert.Equal(t, "do it", got[0].prompt)

	task := singleTask(t, env)
	assert.Equal(t, "lane-a", task.Worktree)
	assert.Equal(t, "main", task.WorktreeBase)
	assert.Equal(t, "feat/x", task.WorktreeBranch)
	assert.EqualValues(t, 1, task.Attempts)
	assert.Equal(t, queue.StatusDone, task.Status)
}

func TestQueueAdd_BaseOrBranchWithoutWorktreeRefused(t *testing.T) {
	env := newQueueTestEnv(t)
	t.Run("base only", func(t *testing.T) {
		err := addPromptErr(t, env, "p", map[string]string{"base": "main", "branch": ""})
		require.ErrorContains(t, err, "require --worktree")
	})
	t.Run("branch only", func(t *testing.T) {
		err := addPromptErr(t, env, "p", map[string]string{"base": "", "branch": "feat/x"})
		require.ErrorContains(t, err, "require --worktree")
	})
	assert.Empty(t, listJSON(t, env))
}

func TestQueueAdd_DuplicateWorktreeSlugRefused(t *testing.T) {
	env := newQueueTestEnv(t)
	first := addPrompt(t, env, "one", map[string]string{"worktree": "lane-dup"})
	require.NotEmpty(t, first)
	secondErr := addPromptErr(t, env, "two", map[string]string{"worktree": "lane-dup"})
	require.ErrorContains(t, secondErr, "lane-dup")
	assert.Len(t, listJSON(t, env), 1)
}

func TestQueueRun_TransientFailureRetriedSameSessionThenSucceeds(t *testing.T) {
	env := newQueueTestEnv(t)
	t0 := time.Date(2026, 12, 20, 1, 0, 0, 0, time.UTC)
	clock := newFakeClock(t0)
	installClock(t, clock)

	var mu sync.Mutex
	var calls []capturedCall
	callCount := 0
	queueTaskExecOverride = func(args []string, cwd, prompt string) ([]byte, error) {
		mu.Lock()
		defer mu.Unlock()
		callCount++
		calls = append(calls, capturedCall{args: append([]string(nil), args...), prompt: prompt, at: clock.Now()})
		if callCount == 1 {
			return []byte(`{"session_id":"sess-1","exit_reason":"error","error":"retry error: too many requests: Rate limit reached"}`), fmt.Errorf("exit status 1")
		}
		return []byte(`{"session_id":"sess-1","exit_reason":"stop"}`), nil
	}

	id := addPrompt(t, env, "work", map[string]string{"session": "sess-1"})
	require.NoError(t, runQueue(t, env))

	mu.Lock()
	got := append([]capturedCall(nil), calls...)
	n := callCount
	mu.Unlock()
	require.Len(t, got, 2)
	assert.Equal(t, 2, n)
	for _, c := range got {
		assert.Equal(t, "sess-1", argValue(c.args, "--session"))
	}
	assert.Equal(t, "work", got[0].prompt, "first attempt sends the prompt")
	assert.Equal(t, "", got[1].prompt, "retried attempt continues prompt-less")

	task := getTask(t, env, id)
	assert.Equal(t, queue.StatusDone, task.Status)
	assert.EqualValues(t, 2, task.Attempts)

	sleeps := clock.Sleeps()
	require.NotEmpty(t, sleeps)
	assert.Equal(t, 5*time.Second, sleeps[0])
}

func TestQueueRun_TransientFailureExhaustsRetriesThenFailed(t *testing.T) {
	t.Run("retries exhausted", func(t *testing.T) {
		env := newQueueTestEnv(t)
		clock := newFakeClock(time.Date(2026, 12, 20, 1, 0, 0, 0, time.UTC))
		installClock(t, clock)

		var mu sync.Mutex
		var calls []capturedCall
		callCount := 0
		queueTaskExecOverride = func(args []string, cwd, prompt string) ([]byte, error) {
			mu.Lock()
			defer mu.Unlock()
			callCount++
			calls = append(calls, capturedCall{args: append([]string(nil), args...), prompt: prompt})
			// Safety valve: a broken retry loop asserts below, never hangs.
			if callCount > 10 {
				return []byte(`{"session_id":"sess-x","exit_reason":"stop"}`), nil
			}
			return []byte(`{"session_id":"sess-x","exit_reason":"error","error":"too many requests"}`), fmt.Errorf("exit status 1")
		}

		id := addPrompt(t, env, "work", map[string]string{"session": "sess-x"})
		require.NoError(t, runQueue(t, env))

		mu.Lock()
		got := append([]capturedCall(nil), calls...)
		n := callCount
		prompts := make([]string, 0, len(calls))
		for _, c := range calls {
			prompts = append(prompts, c.prompt)
		}
		mu.Unlock()
		assert.Equal(t, 3, n, "1 attempt + 2 retries")
		for _, c := range got {
			assert.Equal(t, "sess-x", argValue(c.args, "--session"))
		}
		require.Len(t, prompts, 3)
		assert.Equal(t, "work", prompts[0])
		assert.Equal(t, "", prompts[1])
		assert.Equal(t, "", prompts[2])

		sleeps := clock.Sleeps()
		require.Len(t, sleeps, 2)
		assert.Equal(t, 2*sleeps[0], sleeps[1], "backoff doubles (5s, 10s)")

		task := getTask(t, env, id)
		assert.Equal(t, queue.StatusFailed, task.Status)
		assert.Equal(t, "error", task.ExitReason)
		assert.EqualValues(t, 3, task.Attempts)
	})

	t.Run("retries disabled", func(t *testing.T) {
		env := newQueueTestEnv(t)
		installClock(t, newFakeClock(time.Date(2026, 12, 20, 1, 0, 0, 0, time.UTC)))
		require.NoError(t, env.run.Flags().Set("retries", "0"))

		var mu sync.Mutex
		callCount := 0
		queueTaskExecOverride = func(args []string, cwd, prompt string) ([]byte, error) {
			mu.Lock()
			defer mu.Unlock()
			callCount++
			if callCount > 10 {
				return []byte(`{"session_id":"sess-0","exit_reason":"stop"}`), nil
			}
			return []byte(`{"session_id":"sess-0","exit_reason":"error","error":"too many requests"}`), fmt.Errorf("exit status 1")
		}

		id := addPrompt(t, env, "work", map[string]string{"session": "sess-0"})
		require.NoError(t, runQueue(t, env))

		mu.Lock()
		n := callCount
		mu.Unlock()
		assert.Equal(t, 1, n)
		task := getTask(t, env, id)
		assert.Equal(t, queue.StatusFailed, task.Status)
	})
}

func TestQueueRun_HardQuotaKnownResetPausesDispatch(t *testing.T) {
	t.Run("serial dispatch pauses until reset", func(t *testing.T) {
		env := newQueueTestEnv(t)
		t0 := time.Date(2026, 12, 20, 1, 0, 0, 0, time.UTC)
		clock := newFakeClock(t0)
		installClock(t, clock)
		reset := time.Date(2026, 12, 20, 10, 0, 0, 0, time.FixedZone("CST", 8*3600))
		require.Equal(t, time.Date(2026, 12, 20, 2, 0, 0, 0, time.UTC), reset.UTC())

		var mu sync.Mutex
		callsBySession := map[string][]capturedCall{}
		s1Calls := 0
		queueTaskExecOverride = func(args []string, cwd, prompt string) ([]byte, error) {
			session := sessionArg(args)
			mu.Lock()
			defer mu.Unlock()
			callsBySession[session] = append(callsBySession[session], capturedCall{args: append([]string(nil), args...), at: clock.Now()})
			if session == "s1" {
				s1Calls++
				if s1Calls == 1 {
					return []byte(`{"session_id":"s1","exit_reason":"provider_limit","quota_reset_at":"2026-12-20T10:00:00+08:00","resume_command":"rush run --role smart --session s1","error":"Hard provider quota exhausted"}`), fmt.Errorf("exit status 1")
				}
			}
			return []byte(fmt.Sprintf(`{"session_id":%q,"exit_reason":"stop"}`, session)), nil
		}

		addPrompt(t, env, "p1", map[string]string{"session": "s1"})
		addPrompt(t, env, "p2", map[string]string{"session": "s2"})
		require.NoError(t, runQueue(t, env))

		mu.Lock()
		s1 := append([]capturedCall(nil), callsBySession["s1"]...)
		s2 := append([]capturedCall(nil), callsBySession["s2"]...)
		mu.Unlock()
		require.Len(t, s1, 2)
		require.Len(t, s2, 1)
		// Every call was either at T0 (the quota call) or at/after reset.
		resetUTC := time.Date(2026, 12, 20, 2, 0, 0, 0, time.UTC)
		for _, c := range append(append([]capturedCall{}, s1...), s2...) {
			assert.True(t, c.at.Equal(t0) || !c.at.Before(resetUTC),
				"call at %s is neither the quota call (%s) nor at/after reset (%s)", c.at, t0, resetUTC)
		}
		assert.True(t, s2[0].at.Equal(resetUTC), "s2 dispatched exactly at reset, got %s", s2[0].at)

		sleeps := clock.Sleeps()
		require.NotEmpty(t, sleeps)
		assert.Equal(t, time.Hour, sleeps[0])
		var total time.Duration
		for _, d := range sleeps {
			total += d
		}
		assert.Equal(t, time.Hour, total)

		bySession := tasksBySession(t, env)
		require.Len(t, bySession, 2)
		assert.Equal(t, queue.StatusDone, bySession["s1"].Status)
		assert.EqualValues(t, 2, bySession["s1"].Attempts)
		assert.Equal(t, queue.StatusDone, bySession["s2"].Status)
		assert.EqualValues(t, 1, bySession["s2"].Attempts)
	})

	t.Run("running tasks are not cancelled by a quota pause", func(t *testing.T) {
		env := newQueueTestEnv(t)
		t0 := time.Date(2026, 12, 20, 1, 0, 0, 0, time.UTC)
		clock := newFakeClock(t0)
		installClock(t, clock)
		require.NoError(t, env.run.Flags().Set("concurrent", "2"))

		var mu sync.Mutex
		callsBySession := map[string][]capturedCall{}
		aDone := make(chan struct{})
		var aClosedOnce sync.Once
		aCalls := 0
		queueTaskExecOverride = func(args []string, cwd, prompt string) ([]byte, error) {
			session := sessionArg(args)
			switch session {
			case "a":
				mu.Lock()
				aCalls++
				first := aCalls == 1
				callsBySession[session] = append(callsBySession[session], capturedCall{at: clock.Now()})
				mu.Unlock()
				aClosedOnce.Do(func() { close(aDone) })
				if first {
					return []byte(`{"session_id":"a","exit_reason":"provider_limit","quota_reset_at":"2026-12-20T10:00:00+08:00","error":"Hard provider quota exhausted"}`), fmt.Errorf("exit status 1")
				}
			case "b":
				<-aDone
			}
			mu.Lock()
			callsBySession[session] = append(callsBySession[session], capturedCall{at: clock.Now()})
			mu.Unlock()
			return []byte(fmt.Sprintf(`{"session_id":%q,"exit_reason":"stop"}`, session)), nil
		}

		addPrompt(t, env, "pa", map[string]string{"session": "a"})
		addPrompt(t, env, "pb", map[string]string{"session": "b"})
		addPrompt(t, env, "pc", map[string]string{"session": "c"})
		require.NoError(t, runQueue(t, env))

		mu.Lock()
		b := append([]capturedCall(nil), callsBySession["b"]...)
		c := append([]capturedCall(nil), callsBySession["c"]...)
		mu.Unlock()
		require.NotEmpty(t, b, "b's call completed")
		require.NotEmpty(t, c)
		resetUTC := time.Date(2026, 12, 20, 2, 0, 0, 0, time.UTC)
		assert.True(t, !c[0].at.Before(resetUTC), "c first called at %s, expected >= %s (not at %s)", c[0].at, resetUTC, t0)

		bySession := tasksBySession(t, env)
		require.Len(t, bySession, 3)
		assert.Equal(t, queue.StatusDone, bySession["b"].Status)
		assert.Equal(t, queue.StatusDone, bySession["a"].Status)
		assert.EqualValues(t, 2, bySession["a"].Attempts)
	})
}

func TestQueueRun_HardQuotaUnknownResetStopsAndNamesResume(t *testing.T) {
	env := newQueueTestEnv(t)
	installClock(t, newFakeClock(time.Date(2026, 12, 20, 1, 0, 0, 0, time.UTC)))

	var mu sync.Mutex
	callCount := 0
	queueTaskExecOverride = func(args []string, cwd, prompt string) ([]byte, error) {
		mu.Lock()
		defer mu.Unlock()
		callCount++
		return []byte(`{"session_id":"u1","exit_reason":"provider_limit","resume_command":"rush run --role smart --session u1","error":"Hard provider quota exhausted"}`), fmt.Errorf("exit status 1")
	}

	u1 := addPrompt(t, env, "p1", map[string]string{"session": "u1"})
	addPrompt(t, env, "p2", map[string]string{"session": "u2"})
	err := runQueue(t, env)
	require.Error(t, err)
	assert.Contains(t, err.Error(), u1)
	assert.Contains(t, err.Error(), "rush run --role smart --session u1")

	mu.Lock()
	n := callCount
	mu.Unlock()
	assert.Equal(t, 1, n, "only u1 ran; u2 stays pending")

	bySession := tasksBySession(t, env)
	assert.Equal(t, queue.StatusFailed, bySession["u1"].Status)
	assert.Equal(t, "provider_limit", bySession["u1"].ExitReason)
	assert.Equal(t, queue.StatusPending, bySession["u2"].Status)
}

func TestQueueRun_OrdinaryFailureNeverRetried(t *testing.T) {
	env := newQueueTestEnv(t)
	clock := newFakeClock(time.Date(2026, 12, 20, 1, 0, 0, 0, time.UTC))
	installClock(t, clock)

	var mu sync.Mutex
	callCount := 0
	queueTaskExecOverride = func(args []string, cwd, prompt string) ([]byte, error) {
		mu.Lock()
		defer mu.Unlock()
		callCount++
		if callCount > 10 {
			return []byte(`{"session_id":"f1","exit_reason":"stop"}`), nil
		}
		return []byte(`{"session_id":"f1","exit_reason":"error","error":"boom: invalid configuration"}`), fmt.Errorf("exit status 1")
	}

	id := addPrompt(t, env, "p", map[string]string{"session": "f1"})
	require.NoError(t, runQueue(t, env))

	mu.Lock()
	n := callCount
	mu.Unlock()
	assert.Equal(t, 1, n, "ordinary failures are never retried")
	assert.Empty(t, clock.Sleeps(), "no backoff sleep for an ordinary failure")

	task := getTask(t, env, id)
	assert.Equal(t, queue.StatusFailed, task.Status)
}

func TestQueueRun_ConcurrentLimitHoldsAcrossRetriesAndWaits(t *testing.T) {
	env := newQueueTestEnv(t)
	clock := newFakeClock(time.Date(2026, 12, 20, 1, 0, 0, 0, time.UTC))
	installClock(t, clock)
	require.NoError(t, env.run.Flags().Set("concurrent", "2"))

	var mu sync.Mutex
	active, peak := 0, 0
	callCount := 0
	callsBySession := map[string]int{}
	var gate chan struct{}
	gateClosed := false
	queueTaskExecOverride = func(args []string, cwd, prompt string) ([]byte, error) {
		mu.Lock()
		session := sessionArg(args)
		callCount++
		callsBySession[session]++
		first := callsBySession[session] == 1
		if gate == nil {
			gate = make(chan struct{})
			gateClosed = false
		}
		active++
		if active > peak {
			peak = active
		}
		if active >= 2 && !gateClosed {
			close(gate)
			gateClosed = true
		}
		g := gate
		mu.Unlock()
		select {
		case <-g:
		case <-time.After(2 * time.Second):
		}
		for i := 0; i < 1000; i++ {
			runtime.Gosched()
		}
		mu.Lock()
		active--
		if active == 0 {
			gate = nil
		}
		mu.Unlock()
		if first && (session == "s1" || session == "s2") {
			return []byte(fmt.Sprintf(`{"session_id":%q,"exit_reason":"error","error":"too many requests"}`, session)), fmt.Errorf("exit status 1")
		}
		if callCount > 10 {
			return []byte(fmt.Sprintf(`{"session_id":%q,"exit_reason":"stop"}`, session)), nil
		}
		return []byte(fmt.Sprintf(`{"session_id":%q,"exit_reason":"stop"}`, session)), nil
	}

	ids := map[string]string{}
	for _, s := range []string{"s1", "s2", "s3", "s4"} {
		ids[s] = addPrompt(t, env, "p "+s, map[string]string{"session": s})
	}
	require.NoError(t, runQueue(t, env))

	mu.Lock()
	p, total := peak, callCount
	mu.Unlock()
	assert.Equal(t, 2, p, "peak concurrency")
	require.LessOrEqual(t, p, 2, "peak concurrency must never exceed --concurrent")
	assert.Equal(t, 6, total, "4 tasks + 2 retries")

	for _, s := range []string{"s1", "s2", "s3", "s4"} {
		assert.Equal(t, queue.StatusDone, getTask(t, env, ids[s]).Status, "task %s", s)
	}
}

func TestQueueListAndShowDisplayLaneAndWaitFields(t *testing.T) {
	env := newQueueTestEnv(t)
	clock := newFakeClock(time.Date(2026, 12, 20, 1, 0, 0, 0, time.UTC))
	installClock(t, clock)

	id := addPrompt(t, env, "x", map[string]string{
		"worktree": "lane-w", "base": "main", "branch": "feat/w", "session": "sess-w",
	})
	require.NotEmpty(t, id)

	due := clock.Now().Add(10 * time.Minute)
	dueUnix := due.Unix()

	db, q := openStore(t, env)
	ctx := context.Background()
	claimed, err := q.ClaimPendingAt(ctx, 1, clock.Now().Unix())
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	require.NoError(t, q.MarkWaiting(ctx, id, "sess-w", "retry", dueUnix, 1, 0.1, 50, "error"))
	require.NoError(t, db.Close())

	text := listText(t, env)
	assert.Contains(t, text, "STATE")
	assert.Contains(t, text, "WORKTREE")
	assert.Contains(t, text, "ATTEMPTS")
	assert.Contains(t, text, "lane-w")
	assert.Contains(t, text, queue.StateWaitingRetry)
	dueRFC := time.Unix(dueUnix, 0).Format(time.RFC3339)
	assert.Contains(t, text, dueRFC)

	tasks := listJSON(t, env)
	require.Len(t, tasks, 1)
	got := tasks[0]
	assert.Equal(t, queue.StateWaitingRetry, got.State)
	assert.Equal(t, "lane-w", got.Worktree)
	assert.Equal(t, "main", got.WorktreeBase)
	assert.Equal(t, "feat/w", got.WorktreeBranch)
	assert.EqualValues(t, 1, got.Attempts)
	assert.Equal(t, dueUnix, got.DueAt)

	shown := showOutput(t, env, id)
	assert.Contains(t, shown, "lane-w")
	assert.Contains(t, shown, "Base:        main")
	assert.Contains(t, shown, "Branch:      feat/w")
	assert.Contains(t, shown, queue.StateWaitingRetry)
	assert.Contains(t, shown, "Attempts:    1")
	assert.Contains(t, shown, dueRFC)

	db, q = openStore(t, env)
	quotaDue := clock.Now().Add(time.Hour).Unix()
	require.NoError(t, q.MarkWaiting(ctx, id, "sess-w", "quota", quotaDue, 1, 0.1, 50, "error"))
	require.NoError(t, db.Close())

	quotaTasks := listJSON(t, env)
	require.Len(t, quotaTasks, 1)
	assert.Equal(t, queue.StateWaitingQuota, quotaTasks[0].State)
	quotaText := listText(t, env)
	assert.Contains(t, quotaText, queue.StateWaitingQuota)
	quotaShown := showOutput(t, env, id)
	assert.Contains(t, quotaShown, queue.StateWaitingQuota)
}
