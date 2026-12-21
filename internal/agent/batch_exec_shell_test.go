package agent

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os/exec"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchcore/modelcontrol"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchmeta"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/bground"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/sys/shell/shellbg"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

func batchShellEnv(t *testing.T) batchLeafEnv {
	env := testEnv(t)
	tool := tools.NewBashTool(env.permissions, env.workingDir, &config.Attribution{TrailerStyle: config.TrailerStyleNone}, "test", nil, shellbg.NewBackgroundShellManager())
	registry := toolwrap.NewPolicyToolBuild([]fantasy.AgentTool{tool}).Leaves
	return batchLeafEnv{Leaves: func(string) (*toolwrap.PolicyLeafRegistry, error) { return registry, nil }, Ports: leafHostPorts()}
}

func batchShellStart(t *testing.T, ctx context.Context, env batchLeafEnv, command string) (*batchexec.ShellExecution, <-chan jobbatch.Result) {
	t.Helper()
	input, err := json.Marshal(tools.BashParams{Command: command})
	require.NoError(t, err)
	results := make(chan jobbatch.Result, 2)
	e, err := (batchShellFamily{}).Start(ctx, env, jobbatch.Launch{}, batchLeafPayload{Tool: "bash", SessionID: "shell-test", ToolCallID: "c", Input: input}, func(r jobbatch.Result) { results <- r })
	require.NoError(t, err)
	return e.(*batchexec.ShellExecution), results
}

func batchShellResult(t *testing.T, ch <-chan jobbatch.Result) jobbatch.Result {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(20 * time.Second):
		t.Fatal("no shell report")
		return jobbatch.Result{}
	}
}

func TestBatchShellRealSuccessExitAndDetails(t *testing.T) {
	for _, tc := range []struct{ cmd, code string }{{"echo success", ""}, {"printf failure; exit 7", "exit_7"}} {
		e, ch := batchShellStart(t, t.Context(), batchShellEnv(t), tc.cmd)
		r := batchShellResult(t, ch)
		require.Equal(t, tc.code, r.Code)
		if tc.code == "" {
			require.Equal(t, jobbatch.StateCompleted, r.State)
		} else {
			require.Equal(t, jobbatch.StateFailed, r.State)
		}
		var resp fantasy.ToolResponse
		require.NoError(t, json.Unmarshal(r.Details, &resp))
		require.NotEmpty(t, resp.Content)
		c, err := e.ReadOutput(t.Context(), 0)
		require.NoError(t, err)
		require.NotEmpty(t, c.Data)
		require.True(t, c.EOF)
		require.NoError(t, e.Dispose(t.Context()))
		_, err = e.ReadOutput(t.Context(), 0)
		require.ErrorIs(t, err, jobbatch.ErrReleased)
	}
}

func TestBatchShellRejectedAndDenied(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := (batchShellFamily{}).Start(ctx, batchLeafEnv{}, jobbatch.Launch{}, batchLeafPayload{Tool: "bash"}, nil)
	require.ErrorIs(t, err, context.Canceled)
	_, err = (batchShellFamily{}).Start(t.Context(), batchLeafEnv{}, jobbatch.Launch{}, batchLeafPayload{Tool: "view"}, nil)
	require.Error(t, err)
	e, ch := batchShellStart(t, t.Context(), batchShellEnv(t), "sudo echo denied")
	r := batchShellResult(t, ch)
	require.Equal(t, jobbatch.StateFailed, r.State)
	_, err = e.ReadOutput(t.Context(), 0)
	require.ErrorIs(t, err, jobbatch.ErrNotStarted)
	require.NoError(t, e.Dispose(t.Context()))
}

func TestBatchShellStartContextIndependentAndStopDetails(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	e, ch := batchShellStart(t, ctx, batchShellEnv(t), "printf ready; sleep 30")
	cancel()
	readCtx, readCancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer readCancel()
	retry := time.NewTicker(10 * time.Millisecond)
	defer retry.Stop()
	var output []byte
	var cursor uint64
	for {
		c, err := e.ReadOutput(readCtx, cursor)
		if !errors.Is(err, jobbatch.ErrNotStarted) {
			require.NoError(t, err)
			output = append(output, c.Data...)
			cursor = c.Next
			require.False(t, c.EOF, "shell exited before Stop")
			if len(output) >= len("ready") {
				require.Equal(t, "ready", string(output))
				break
			}
		}
		select {
		case <-readCtx.Done():
			t.Fatalf("waiting for shell output: %v (got %q)", readCtx.Err(), output)
		case <-retry.C:
		}
	}
	require.NoError(t, e.Stop(readCtx))
	require.NoError(t, e.Stop(readCtx))
	r := batchShellResult(t, ch)
	require.Equal(t, jobbatch.StateCancelled, r.State)
	var resp fantasy.ToolResponse
	require.NoError(t, json.Unmarshal(r.Details, &resp))
	require.Contains(t, resp.Content, "ready")
	require.NoError(t, e.Dispose(readCtx))
}

func TestBatchShellEarlyStopPolicyGateStartsNoProcess(t *testing.T) {
	env := testEnv(t)
	manager := shellbg.NewBackgroundShellManager()
	t.Cleanup(func() { manager.Close(context.Background()) })
	underlying := tools.NewBashTool(env.permissions, env.workingDir, &config.Attribution{TrailerStyle: config.TrailerStyleNone}, "test", nil, manager)
	entered, release := make(chan struct{}), make(chan struct{})
	leaf := fantasy.NewAgentTool("bash", "", func(ctx context.Context, p tools.BashParams, call fantasy.ToolCall) (fantasy.ToolResponse, error) {
		close(entered)
		<-release
		return underlying.Run(ctx, call)
	})
	registry := toolwrap.NewPolicyToolBuild([]fantasy.AgentTool{leaf}).Leaves
	e, reports := batchShellStart(t, t.Context(), batchLeafEnv{Leaves: func(string) (*toolwrap.PolicyLeafRegistry, error) { return registry, nil }, Ports: leafHostPorts()}, "echo must-not-spawn")
	<-entered
	require.NoError(t, e.Stop(t.Context()))
	close(release)
	require.Equal(t, jobbatch.StateCancelled, batchShellResult(t, reports).State)
	_, err := e.ReadOutput(t.Context(), 0)
	require.ErrorIs(t, err, jobbatch.ErrNotStarted, "cancelled setup must not publish a process")
	require.Empty(t, manager.List())
	require.NoError(t, e.Dispose(t.Context()))
}

func batchShellSilentCommand(t *testing.T) (command, needle string) {
	t.Helper()
	if _, err := exec.LookPath("python"); err == nil {
		return `python -c "import time; time.sleep(30)"`, "time.sleep(30)"
	}
	if runtime.GOOS == "windows" {
		if _, err := exec.LookPath("powershell"); err == nil {
			return `powershell -NoProfile -Command "Start-Sleep -Seconds 30"`, "Start-Sleep -Seconds 30"
		}
	}
	t.Skip("no python or powershell available for silent job test")
	return "", ""
}

func TestBatchShellJobLimitsTerminateAndReportReason(t *testing.T) {
	command, needle := batchShellSilentCommand(t)
	for _, tc := range []struct {
		name       string
		wall, idle int
		want       string
	}{
		{name: "wall", wall: 1, want: "wall-clock timeout"},
		{name: "idle", idle: 1, want: "no output and no CPU"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input, err := json.Marshal(tools.BashParams{Command: command})
			require.NoError(t, err)
			wall, idle := tc.wall, tc.idle
			payload := batchLeafPayload{
				Tool: "bash", SessionID: "shell-test", ToolCallID: "c", Input: input,
				BackgroundJobWallTimeoutSeconds: &wall,
				BackgroundJobIdleQuietSeconds:   &idle,
			}
			results := make(chan jobbatch.Result, 2)
			e, err := (batchShellFamily{}).Start(t.Context(), batchShellEnv(t), jobbatch.Launch{}, payload, func(r jobbatch.Result) { results <- r })
			require.NoError(t, err)
			r := batchShellResult(t, results)
			require.NotEqual(t, jobbatch.StateCompleted, r.State)
			var resp fantasy.ToolResponse
			require.NoError(t, json.Unmarshal(r.Details, &resp))
			combined := r.Summary + "\n" + resp.Content
			require.Contains(t, combined, tc.want)
			require.Contains(t, combined, "ran")
			require.Contains(t, combined, needle)
			require.NoError(t, e.(*batchexec.ShellExecution).Dispose(t.Context()))
		})
	}
}

type batchSourceShellRunner struct {
	execs map[string]*batchexec.ShellExecution
}

func (r batchSourceShellRunner) Snapshot(context.Context, jobbatch.ID) (jobbatch.BatchView, error) {
	return jobbatch.BatchView{}, nil
}

func (r batchSourceShellRunner) Output(ctx context.Context, id jobbatch.ID, cursor uint64) (jobbatch.OutputChunk, error) {
	if ex, ok := r.execs[string(id)]; ok {
		return ex.ReadOutput(ctx, cursor)
	}
	<-ctx.Done()
	return jobbatch.OutputChunk{}, ctx.Err()
}

func (r batchSourceShellRunner) Stop(context.Context, jobbatch.ID) error { return nil }

type batchSourceAwaitControl struct{ res tools.AwaitTasksResult }

func (c batchSourceAwaitControl) AwaitTasks(context.Context, string, string, int) (tools.AwaitTasksResult, error) {
	return c.res, nil
}

func batchShellTickCommand(t *testing.T) string {
	t.Helper()
	if _, err := exec.LookPath("python"); err == nil {
		return `python -u -c "import time; [(print('tick', flush=True) or time.sleep(0.2)) for _ in iter(int, 1)]"`
	}
	if runtime.GOOS == "windows" {
		if _, err := exec.LookPath("powershell"); err == nil {
			return `powershell -NoProfile -Command "while ($true) { Write-Output 'tick'; Start-Sleep -Milliseconds 200 }"`
		}
	}
	t.Skip("no python or powershell available for real-output test")
	return ""
}

func batchShellStartNode(t *testing.T, ctx context.Context, env batchLeafEnv, nodeID, command string) *batchexec.ShellExecution {
	t.Helper()
	input, err := json.Marshal(tools.BashParams{Command: command})
	require.NoError(t, err)
	reported := make(chan struct{})
	e, err := (batchShellFamily{}).Start(ctx, env, jobbatch.Launch{ID: jobbatch.ID(nodeID)},
		batchLeafPayload{Tool: "bash", SessionID: "shell-test", ToolCallID: "c", Input: input},
		func(r jobbatch.Result) { close(reported) })
	require.NoError(t, err)
	ex := e.(*batchexec.ShellExecution)
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 15*time.Second)
		_ = ex.Stop(stopCtx)
		stopCancel()
		select {
		case <-reported:
		case <-time.After(20 * time.Second):
			t.Error("shell execution did not drain")
		}
		disposeCtx, disposeCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer disposeCancel()
		_ = ex.Dispose(disposeCtx)
	})
	return ex
}

func TestBatchShellRealOutputStampsIdleForAwaitAndSiblingBatchOutput(t *testing.T) {
	tickCmd := batchShellTickCommand(t)
	silentCmd, _ := batchShellSilentCommand(t)
	ctx := t.Context()
	env := testEnv(t)
	sess, err := env.sessions.Create(ctx, "job-timeout-p1")
	require.NoError(t, err)
	owner := sess.ID
	shellEnv := batchShellEnv(t)

	store := session.NewBatchStore(env.conn)
	res, err := store.Reserve(ctx, session.BatchReservation{
		Owner: owner, Host: "job-host", RunnerID: "runner", ToolCallID: "job-call", InputHash: "job-hash", Sequence: 1,
		Root: session.BatchReservationNode{
			Values: db.ReserveBatchNodeParams{
				Kind: "batch", Mode: sql.NullString{String: "parallel", Valid: true}, State: "running", ControlState: "none",
			},
			Children: []session.BatchReservationNode{
				{Values: db.ReserveBatchNodeParams{Kind: "task", TaskKind: sql.NullString{String: "bash", Valid: true}, State: "running", ControlState: "none"}},
				{Values: db.ReserveBatchNodeParams{Kind: "task", TaskKind: sql.NullString{String: "bash", Valid: true}, State: "running", ControlState: "none"}},
				{Values: db.ReserveBatchNodeParams{Kind: "task", TaskKind: sql.NullString{String: "generic", Valid: true}, State: "running", ControlState: "none"}},
			},
		},
	})
	require.NoError(t, err)
	rootID := res.Snapshot.Root.RootID
	nodeA := res.Snapshot.Nodes[1].NodeID
	nodeB := res.Snapshot.Nodes[2].NodeID
	nodeC := res.Snapshot.Nodes[3].NodeID
	start, err := store.BatchAnnounceStarted(ctx, message.NewService(db.New(env.conn)), owner, rootID,
		message.CreateMessageParams{Role: message.User, Parts: []message.ContentPart{message.TextContent{Text: "fixture"}}})
	require.NoError(t, err)
	require.NotEmpty(t, start.ID)
	t.Cleanup(func() {
		batchmeta.ForgetJobProgress(nodeA)
		batchmeta.ForgetJobProgress(nodeB)
		batchmeta.ForgetJobProgress(nodeC)
	})

	exA := batchShellStartNode(t, ctx, shellEnv, nodeA, tickCmd)
	exB := batchShellStartNode(t, ctx, shellEnv, nodeB, silentCmd)

	var stamped batchmeta.JobProgressTimes
	require.Eventually(t, func() bool {
		progress, ok := batchmeta.JobProgressFor(nodeA)
		if !ok || progress.Started.IsZero() || progress.LastOutput.IsZero() {
			return false
		}
		stamped = progress
		return true
	}, 10*time.Second, 25*time.Millisecond, "printing shell leaf never stamped LastOutput from its output writer")
	require.False(t, stamped.LastOutput.IsZero())

	live := session.NewBatchLiveReader(db.New(env.conn), "")
	live.IsOwnHost = func(string) bool { return true }
	runner := batchSourceShellRunner{execs: map[string]*batchexec.ShellExecution{nodeA: exA, nodeB: exB}}
	access := modelcontrol.NewAccess(store, live, env.sessions, runner, nil, "job-host", "runner")

	got, err := access.Output(ctx, owner, rootID, nodeB, 0)
	require.NoError(t, err)
	out, ok := got.(map[string]any)
	require.True(t, ok)
	require.Equal(t, "running", out["output_status"])
	require.Contains(t, out, "idle_seconds")
	require.GreaterOrEqual(t, out["idle_seconds"].(int64), int64(1))
	jobs, ok := out["running_jobs"].([]map[string]any)
	require.True(t, ok)
	require.Len(t, jobs, 3)
	byID := map[string]map[string]any{}
	for _, job := range jobs {
		id, _ := job["node_id"].(string)
		byID[id] = job
	}
	jobA, jobB, jobC := byID[nodeA], byID[nodeB], byID[nodeC]
	require.NotNil(t, jobA)
	require.NotNil(t, jobB)
	require.NotNil(t, jobC)
	require.Contains(t, jobA, "idle_seconds")
	require.LessOrEqual(t, jobA["idle_seconds"].(int64), int64(3), "ticking leaf must stay near-zero idle")
	require.Contains(t, jobB, "idle_seconds")
	require.GreaterOrEqual(t, jobB["idle_seconds"].(int64), int64(1))
	if _, hasIdle := jobC["idle_seconds"]; hasIdle {
		t.Fatal("unobserved generic leaf must omit idle_seconds from running_jobs")
	}
	cancel, ok := out["cancel"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, "batch_stop", cancel["tool"])
	require.Equal(t, nodeB, cancel["node_id"])
	require.Contains(t, out["message"], "idle")

	refs, err := bground.BatchAwaitWaitingRefs(ctx, live, owner)
	require.NoError(t, err)
	findRef := func(refs []tools.AwaitTaskRef, id string) (tools.AwaitTaskRef, bool) {
		for _, ref := range refs {
			if ref.BatchNodeID == id {
				return ref, true
			}
		}
		return tools.AwaitTaskRef{}, false
	}
	refA, ok := findRef(refs, nodeA)
	require.True(t, ok)
	require.NotNil(t, refA.IdleSeconds)
	require.LessOrEqual(t, *refA.IdleSeconds, int64(3))
	refB, ok := findRef(refs, nodeB)
	require.True(t, ok)
	require.NotNil(t, refB.IdleSeconds)
	require.GreaterOrEqual(t, *refB.IdleSeconds, int64(1))
	refC, ok := findRef(refs, nodeC)
	require.True(t, ok)
	require.Nil(t, refC.IdleSeconds, "unobserved leaf must not report an idle figure")

	awaitInput, err := json.Marshal(tools.AwaitTasksParams{Until: "all"})
	require.NoError(t, err)
	awaitTool := tools.NewBatchAwaitTasksTool(batchSourceAwaitControl{res: tools.AwaitTasksResult{
		Mode: "all", Blocked: true, FinishedCount: 0, WaitingFor: refs,
	}})
	resp, err := awaitTool.Run(context.WithValue(ctx, tools.SessionIDContextKey, owner),
		fantasy.ToolCall{ID: "await-call", Name: tools.AwaitTasksToolName, Input: string(awaitInput)})
	require.NoError(t, err)
	for _, want := range []string{"Woke: 0 task(s) finished.", "No task finished;", "running for ", "idle for ", "batch_stop"} {
		require.Contains(t, resp.Content, want)
	}
	var lineA, lineC string
	for _, line := range strings.Split(resp.Content, "\n") {
		if strings.Contains(line, nodeA) {
			lineA = line
		}
		if strings.Contains(line, nodeC) {
			lineC = line
		}
	}
	require.NotEmpty(t, lineA)
	require.Contains(t, lineA, "idle for ")
	require.NotEmpty(t, lineC)
	require.NotContains(t, lineC, "idle for")

	capturedB := *refB.IdleSeconds
	var laterRefs []tools.AwaitTaskRef
	require.Eventually(t, func() bool {
		r, err := bground.BatchAwaitWaitingRefs(ctx, live, owner)
		if err != nil {
			return false
		}
		laterRefs = r
		ref, ok := findRef(r, nodeB)
		return ok && ref.IdleSeconds != nil && *ref.IdleSeconds >= capturedB+1
	}, 6*time.Second, 200*time.Millisecond, "silent sibling idle did not grow with wall clock")
	laterA, ok := findRef(laterRefs, nodeA)
	require.True(t, ok)
	require.NotNil(t, laterA.IdleSeconds)
	require.LessOrEqual(t, *laterA.IdleSeconds, int64(3), "printing leaf must still report near-zero idle")
}

// Compatibility fixture for batch_terminal_handoff_test.go.
type batchShellExecution struct {
	*batchexec.ShellExecution
	cache          *batchOutputCache
	nodeID, rootID jobbatch.ID
	handle         batchexec.ShellHandle
	cancel         context.CancelFunc
	finished       chan struct{}
}

func (e *batchShellExecution) run(ctx context.Context, tool fantasy.AgentTool, call fantasy.ToolCall, report func(jobbatch.Result)) {
	e.ShellExecution = batchexec.NewRetainedShell(e.cancel, e.cache, e.nodeID, e.rootID)
	if e.handle != nil {
		e.Publish(e.handle)
	}
	e.Run(ctx, tool, call, report)
}

// TestWallTimeoutBackgroundJobWakesModelWithReason: a real background shell
// killed by its explicit short wall deadline persists a bg_shell_done notice
// carrying the wall-clock reason and wakes the owning model turn.
func TestWallTimeoutBackgroundJobWakesModelWithReason(t *testing.T) {
	command, marker := batchShellSilentCommand(t)
	f, runs := newBGShellCapFixture(t, "job-timeout-wake", attemptFixtureOpts{})
	mgr := shellbg.NewBackgroundShellManager()
	t.Cleanup(func() {
		killCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		mgr.KillAll(killCtx)
		mgr.Close(killCtx)
	})
	ctx := shellbg.WithJobWallTimeout(t.Context(), 1100*time.Millisecond)
	ctx = shellbg.WithJobIdleQuietPeriod(ctx, 0)
	sh, err := mgr.StartOwned(ctx, f.sessID, f.env.workingDir, nil, command, "timeout wake")
	require.NoError(t, err)
	require.Eventually(t, sh.IsDone, 10*time.Second, 20*time.Millisecond,
		"explicit wall deadline did not terminate the silent shell")
	_, stderr, _, _ := sh.GetOutput()
	require.Contains(t, stderr, "wall-clock timeout")
	require.Contains(t, stderr, "ran")

	f.coord.notifyBackgroundJobDone(f.sessID, sh)
	f.coord.waitRecheckWakes()
	require.Eventually(t, func() bool { return f.requests.Load() >= 1 }, 10*time.Second, 20*time.Millisecond,
		"wall-timeout completion must wake the model")

	rows, err := session.NewSessionNoticeStore(f.env.conn).ListSessionNotices(t.Context(), f.sessID)
	require.NoError(t, err)
	var found bool
	for _, row := range rows {
		if row.Kind != session.NoticeKindBGShellDone {
			continue
		}
		if !strings.Contains(row.Text, string(sh.ID)) && !strings.Contains(row.Text, command) {
			continue
		}
		found = true
		require.Contains(t, row.Text, marker, "notice must carry the command marker")
		require.Contains(t, row.Text, "wall-clock timeout")
		require.Contains(t, row.Text, "ran ")
		require.Regexp(t, `ran [0-9]`, row.Text)
	}
	require.True(t, found, "no bg_shell_done notice naming shell %s", sh.ID)
	require.GreaterOrEqual(t, runs.runs.Load(), int32(1))
}
