package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchmeta"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/PHPCraftdream/rush/internal/kit/sys/procinfo"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/stretchr/testify/require"
)

// Argv-selected helper, without environment overrides or TestMain changes.
func TestBatchArgvHelper(t *testing.T) {
	idx := -1
	for i, arg := range os.Args {
		if arg == "--batch-argv-helper" {
			idx = i
			break
		}
	}
	if idx < 0 {
		return
	}
	mode := os.Args[idx+1]
	switch mode {
	case "output":
		fmt.Print("hello argv\n")
	case "exit":
		fmt.Print("failed argv\n")
		os.Exit(7)
	case "bulk":
		fmt.Print(strings.Repeat("x", (1<<20)+123))
	case "tick":
		fmt.Println("tick")
		ticker := time.NewTicker(200 * time.Millisecond)
		for {
			<-ticker.C
			fmt.Println("tick")
		}
	case "tree", "hold":
		if mode == "tree" {
			self, err := os.Executable()
			if err != nil {
				os.Exit(2)
			}
			cmd := platform.Command(context.Background(), self, "-test.run=^TestBatchArgvHelper$", "--", "--batch-argv-helper", "hold")
			cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
			if cmd.Start() != nil {
				os.Exit(2)
			}
			fmt.Printf("parent=%d\n", os.Getpid())
		} else {
			fmt.Printf("child=%d\n", os.Getpid())
		}
		ch := make(chan os.Signal, 1)
		signal.Notify(ch, os.Interrupt)
		<-ch
	default:
		os.Exit(2)
	}
	os.Exit(0)
}

type batchArgvPerms struct {
	permission.Service
	request func(context.Context, permission.CreatePermissionRequest) (bool, error)
}

func (p batchArgvPerms) Request(ctx context.Context, r permission.CreatePermissionRequest) (bool, error) {
	return p.request(ctx, r)
}

func batchArgvTool(t *testing.T, allow bool) fantasy.AgentTool {
	t.Helper()
	return tools.NewRunCommandTool(batchArgvPerms{request: func(context.Context, permission.CreatePermissionRequest) (bool, error) { return allow, nil }}, t.TempDir())
}

func batchArgvPayload(t *testing.T, mode string) batchLeafPayload {
	t.Helper()
	self, err := os.Executable()
	require.NoError(t, err)
	raw, err := json.Marshal(tools.RunCommandParams{Program: self, Args: []string{"-test.run=^TestBatchArgvHelper$", "--", "--batch-argv-helper", mode}, TimeoutSeconds: 30})
	require.NoError(t, err)
	return batchLeafPayload{Tool: tools.RunCommandToolName, SessionID: "argv-session", ToolCallID: "argv-call", Input: raw}
}

func batchArgvEnv(tool fantasy.AgentTool) batchLeafEnv {
	return batchLeafEnv{Leaves: func(string) (*toolwrap.PolicyLeafRegistry, error) {
		return toolwrap.NewPolicyToolBuild([]fantasy.AgentTool{tool}).Leaves, nil
	}, Ports: leafHostPorts()}
}

func batchArgvContext(t *testing.T) context.Context {
	t.Helper()
	return context.WithValue(t.Context(), tools.SessionIDContextKey, "argv-session")
}

func batchArgvStart(t *testing.T, ctx context.Context, tool fantasy.AgentTool, p batchLeafPayload) (*batchexec.ArgvExecution, <-chan jobbatch.Result) {
	t.Helper()
	reports := make(chan jobbatch.Result, 2)
	reported := make(chan struct{})
	var once sync.Once
	ex, err := (batchArgvFamily{}).Start(ctx, batchArgvEnv(tool), jobbatch.Launch{}, p, func(r jobbatch.Result) {
		reports <- r
		once.Do(func() { close(reported) })
	})
	require.NoError(t, err)
	e := ex.(*batchexec.ArgvExecution)
	t.Cleanup(func() {
		_ = e.Stop(context.Background())
		select {
		case <-reported:
		case <-time.After(20 * time.Second):
			t.Error("execution did not drain")
		}
	})
	_, messenger := ex.(jobbatch.Messenger)
	require.False(t, messenger)
	return e, reports
}

func batchArgvReport(t *testing.T, reports <-chan jobbatch.Result) jobbatch.Result {
	t.Helper()
	select {
	case r := <-reports:
		return r
	case <-time.After(20 * time.Second):
		t.Fatal("missing report")
	}
	return jobbatch.Result{}
}

func batchArgvNoReport(t *testing.T, reports <-chan jobbatch.Result) {
	t.Helper()
	select {
	case r := <-reports:
		t.Fatalf("premature/duplicate report: %+v", r)
	default:
	}
}

func TestBatchArgvResponseAndOutput(t *testing.T) {
	for _, mode := range []string{"output", "exit", "bulk"} {
		t.Run(mode, func(t *testing.T) {
			tool := batchArgvTool(t, true)
			p := batchArgvPayload(t, mode)
			normal, err := tool.Run(batchArgvContext(t), fantasy.ToolCall{ID: p.ToolCallID, Name: p.Tool, Input: string(p.Input)})
			require.NoError(t, err)
			e, reports := batchArgvStart(t, batchArgvContext(t), tool, p)
			r := batchArgvReport(t, reports)
			batchArgvNoReport(t, reports)
			var back fantasy.ToolResponse
			require.NoError(t, json.Unmarshal(r.Details, &back))
			require.Equal(t, normal.Content, back.Content)
			require.Equal(t, normal.IsError, back.IsError)
			var a, b tools.RunCommandResponseMetadata
			require.NoError(t, json.Unmarshal([]byte(normal.Metadata), &a))
			require.NoError(t, json.Unmarshal([]byte(back.Metadata), &b))
			a.StartTime, a.EndTime, b.StartTime, b.EndTime = 0, 0, 0, 0
			require.Equal(t, a, b)
			if mode == "exit" {
				require.Equal(t, jobbatch.StateFailed, r.State)
				require.Equal(t, "exit_7", r.Code)
				require.True(t, jobbatch.ValidCode(r.Code))
				require.False(t, jobbatch.ReservedCode(r.Code))
			} else {
				require.Equal(t, jobbatch.StateCompleted, r.State)
			}
			for _, cursor := range []uint64{0, math.MaxUint64} {
				c, err := e.ReadOutput(t.Context(), cursor)
				require.NoError(t, err)
				require.True(t, c.EOF)
				if mode == "bulk" {
					require.True(t, c.Truncated)
					require.EqualValues(t, 123, c.Oldest)
					require.EqualValues(t, (1<<20)+123, c.Next)
					require.Len(t, c.Data, 1<<20)
				} else {
					require.Contains(t, string(c.Data), "argv")
				}
				end, err := e.ReadOutput(t.Context(), c.Next)
				require.NoError(t, err)
				require.Empty(t, end.Data)
				require.True(t, end.EOF)
			}
			require.NoError(t, e.Stop(t.Context()))
			require.NoError(t, e.Dispose(t.Context()))
			require.ErrorIs(t, e.Dispose(t.Context()), tools.ErrArgvDisposed)
			_, err = e.ReadOutput(t.Context(), 0)
			require.ErrorIs(t, err, tools.ErrArgvDisposed)
		})
	}
}

func TestBatchArgvCancelledStartAndValidation(t *testing.T) {
	var resolutions atomic.Int32
	env := batchLeafEnv{Leaves: func(string) (*toolwrap.PolicyLeafRegistry, error) {
		resolutions.Add(1)
		return nil, errors.New("missing")
	}}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	ex, err := (batchArgvFamily{}).Start(ctx, env, jobbatch.Launch{}, batchArgvPayload(t, "output"), func(jobbatch.Result) { t.Error("report on rejected Start") })
	require.Nil(t, ex)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, resolutions.Load())
	p := batchArgvPayload(t, "output")
	p.Tool = "bash"
	_, err = (batchArgvFamily{}).Start(t.Context(), env, jobbatch.Launch{}, p, nil)
	require.Error(t, err)
	require.Zero(t, resolutions.Load())
	p.Tool = tools.RunCommandToolName
	_, err = (batchArgvFamily{}).Start(t.Context(), env, jobbatch.Launch{}, p, nil)
	require.Error(t, err)
	wrong := fantasy.NewAgentTool("wrong", "", func(context.Context, struct{}, fantasy.ToolCall) (fantasy.ToolResponse, error) {
		t.Error("wrong leaf ran")
		return fantasy.ToolResponse{}, nil
	})
	env.Leaves = func(string) (*toolwrap.PolicyLeafRegistry, error) {
		// The pinned name stays RunCommandToolName while the leaf is a
		// different tool: the mismatch must fail closed (identity preserved).
		return newTestPolicyLeafRegistry(map[string]testPolicyLeaf{tools.RunCommandToolName: {Tool: wrong}}), nil
	}
	_, err = (batchArgvFamily{}).Start(t.Context(), env, jobbatch.Launch{}, p, nil)
	require.Error(t, err)
}

func TestBatchArgvDeniedGuardAndSetupStop(t *testing.T) {
	for _, mode := range []string{"denied", "guard", "setup-stop"} {
		t.Run(mode, func(t *testing.T) {
			p := batchArgvPayload(t, "output")
			tool := batchArgvTool(t, false)
			entered, release := make(chan struct{}), make(chan struct{})
			if mode == "guard" {
				p.Input = json.RawMessage(`{"program":"curl"}`)
			}
			if mode == "setup-stop" {
				tool = tools.NewRunCommandTool(batchArgvPerms{request: func(ctx context.Context, _ permission.CreatePermissionRequest) (bool, error) {
					close(entered)
					<-release
					return false, ctx.Err()
				}}, t.TempDir())
			}
			e, reports := batchArgvStart(t, batchArgvContext(t), tool, p)
			if mode == "setup-stop" {
				<-entered
				require.ErrorIs(t, e.Dispose(t.Context()), tools.ErrArgvNotDone)
				require.NoError(t, e.Stop(t.Context()))
				batchArgvNoReport(t, reports)
				close(release)
			}
			r := batchArgvReport(t, reports)
			if mode == "setup-stop" {
				require.Equal(t, jobbatch.StateCancelled, r.State)
			} else {
				require.Equal(t, jobbatch.StateFailed, r.State)
			}
			c, err := e.ReadOutput(t.Context(), math.MaxUint64)
			require.NoError(t, err)
			require.True(t, c.EOF)
			require.Empty(t, c.Data)
			require.Zero(t, c.Next)
			require.NoError(t, e.Dispose(t.Context()))
			require.ErrorIs(t, e.Dispose(t.Context()), tools.ErrArgvDisposed)
		})
	}
}

func TestBatchArgvStartContextIndependentAndTreeGone(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	key := struct{ label string }{"retained"}
	tool := tools.NewRunCommandTool(batchArgvPerms{request: func(ctx context.Context, r permission.CreatePermissionRequest) (bool, error) {
		if ctx.Value(key) != "value" || r.ToolCallID != "argv-call" {
			return false, errors.New("lost context or identity")
		}
		close(entered)
		<-release
		return true, ctx.Err()
	}}, t.TempDir())
	ctx, cancel := context.WithCancel(context.WithValue(batchArgvContext(t), key, "value"))
	defer cancel()
	e, reports := batchArgvStart(t, ctx, tool, batchArgvPayload(t, "tree"))
	<-entered
	cancel()
	close(release)
	readCtx, end := context.WithTimeout(t.Context(), 20*time.Second)
	defer end()
	text := ""
	cursor := uint64(0)
	for !strings.Contains(text, "parent=") || !strings.Contains(text, "child=") || !strings.HasSuffix(text, "\n") {
		c, err := e.ReadOutput(readCtx, cursor)
		require.NoError(t, err)
		require.False(t, c.EOF)
		text += string(c.Data)
		cursor = c.Next
	}
	pids := []int{}
	for _, line := range strings.Split(strings.TrimSpace(text), "\n") {
		parts := strings.Split(line, "=")
		require.Len(t, parts, 2)
		pid, err := strconv.Atoi(parts[1])
		require.NoError(t, err)
		pids = append(pids, pid)
		require.True(t, procinfo.Alive(pid))
	}
	require.Len(t, pids, 2)
	batchArgvNoReport(t, reports)
	require.ErrorIs(t, e.Dispose(t.Context()), tools.ErrArgvNotDone)
	require.NoError(t, e.Stop(readCtx))
	require.NoError(t, e.Stop(readCtx))
	r := batchArgvReport(t, reports)
	require.Equal(t, jobbatch.StateCancelled, r.State)
	// Windows can prove concrete process death. Unix orphan zombies remain
	// visible to kill(0), so do not mislabel a zombie as a running descendant.
	if runtime.GOOS == "windows" {
		for _, pid := range pids {
			alive, _, known := procinfo.Probe(pid)
			require.True(t, known)
			require.False(t, alive, "process %d alive at report", pid)
		}
	}
	c, err := e.ReadOutput(readCtx, 0)
	require.NoError(t, err)
	require.True(t, c.EOF)
	require.Contains(t, string(c.Data), "child=")
	batchArgvNoReport(t, reports)
}

func TestBatchArgvJobLimitsTerminateAndReportReason(t *testing.T) {
	for _, tc := range []struct {
		name       string
		wall, idle int
		want       string
	}{
		{name: "wall", wall: 1, want: "wall-clock timeout"},
		{name: "idle", idle: 1, want: "no output and no CPU"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := batchArgvPayload(t, "tree")
			wall, idle := tc.wall, tc.idle
			p.BackgroundJobWallTimeoutSeconds = &wall
			p.BackgroundJobIdleQuietSeconds = &idle
			e, reports := batchArgvStart(t, batchArgvContext(t), batchArgvTool(t, true), p)
			r := batchArgvReport(t, reports)
			require.NotEqual(t, jobbatch.StateCompleted, r.State)
			var resp fantasy.ToolResponse
			require.NoError(t, json.Unmarshal(r.Details, &resp))
			combined := r.Summary + "\n" + resp.Content
			require.Contains(t, combined, tc.want)
			require.Contains(t, combined, "ran")
			require.Contains(t, combined, "--batch-argv-helper")
			require.NoError(t, e.Dispose(t.Context()))
		})
	}
}

func TestBatchArgvSourceStampsOutputProgress(t *testing.T) {
	const nodeID = jobbatch.ID("argv-source-tick")
	t.Cleanup(func() { batchmeta.ForgetJobProgress(string(nodeID)) })
	reports := make(chan jobbatch.Result, 1)
	reported := make(chan struct{})
	ex, err := (batchArgvFamily{}).Start(batchArgvContext(t), batchArgvEnv(batchArgvTool(t, true)),
		jobbatch.Launch{ID: nodeID}, batchArgvPayload(t, "tick"), func(r jobbatch.Result) {
			reports <- r
			close(reported)
		})
	require.NoError(t, err)
	e := ex.(*batchexec.ArgvExecution)
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 15*time.Second)
		_ = e.Stop(stopCtx)
		stopCancel()
		select {
		case <-reported:
		case <-time.After(20 * time.Second):
			t.Error("argv execution did not drain")
		}
		disposeCtx, disposeCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer disposeCancel()
		_ = e.Dispose(disposeCtx)
	})

	var first batchmeta.JobProgressTimes
	require.Eventually(t, func() bool {
		progress, ok := batchmeta.JobProgressFor(string(nodeID))
		if !ok || progress.Started.IsZero() || progress.LastOutput.IsZero() {
			return false
		}
		first = progress
		return true
	}, 10*time.Second, 25*time.Millisecond, "argv leaf output never stamped LastOutput")
	require.False(t, first.Started.IsZero())

	var later batchmeta.JobProgressTimes
	require.Eventually(t, func() bool {
		progress, ok := batchmeta.JobProgressFor(string(nodeID))
		if ok && progress.LastOutput.After(first.LastOutput) {
			later = progress
			return true
		}
		return false
	}, 10*time.Second, 25*time.Millisecond, "argv leaf LastOutput did not advance while ticking")
	require.Less(t, later.LastOutput.Sub(first.LastOutput), 2*time.Second,
		"running ticker must advance LastOutput promptly")
}

// Compatibility fixture for batch_terminal_handoff_test.go. Remove when its
// cases use the accepted-execution constructors directly.
type batchArgvExecution struct {
	*batchexec.ArgvExecution
	cache             *batchOutputCache
	nodeID, rootID    jobbatch.ID
	process           batchexec.ArgvHandle
	changed, finished chan struct{}
	cancel            context.CancelFunc
}

func (e *batchArgvExecution) run(ctx context.Context, tool fantasy.AgentTool, call fantasy.ToolCall, report func(jobbatch.Result)) {
	e.ArgvExecution = batchexec.NewRetainedArgv(e.cancel, e.cache, e.nodeID, e.rootID)
	if e.process != nil {
		e.Publish(e.process)
	}
	e.Run(ctx, tool, call, report)
}

// TestBatchArgvJobWritingOutputSurvivesIdleQuiet: a retained argv job that
// writes output every 200ms must not be killed by a 1s idle watchdog.
func TestBatchArgvJobWritingOutputSurvivesIdleQuiet(t *testing.T) {
	payload := batchArgvPayload(t, "tick")
	idle, zero := 1, 0
	payload.BackgroundJobIdleQuietSeconds = &idle
	payload.BackgroundJobWallTimeoutSeconds = &zero
	e, reports := batchArgvStart(t, batchArgvContext(t), batchArgvTool(t, true), payload)
	select {
	case r := <-reports:
		t.Fatalf("idle watchdog terminated a printing argv job: %+v", r)
	case <-time.After(3 * time.Second):
	}
	require.NoError(t, e.Stop(t.Context()))
	r := batchArgvReport(t, reports)
	require.NotEqual(t, jobbatch.StateCompleted, r.State)
}
