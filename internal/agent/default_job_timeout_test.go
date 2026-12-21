// Opt-in default background-job timeout (item 5): default termination of
// bash/run_command jobs that pass no explicit timeout, its precedence and
// its blast radius.
//
// Revert-check — the one surviving test catches exactly one production
// line; revert it and the test must fail:
//   - TestDefaultJobTimeout_CallOptionsWinOverConfig:
//     default_job_timeout.go's CallOptions-first precedence over config
//     Options (the arming half of the old map was deleted with the wrapper
//     and the ledger deadline machinery).
package agent

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchcore/modelcontrol"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/sys/shell/shellbg"
	"github.com/stretchr/testify/require"
)

// The deleted helpers defaultTimeoutLedger/barrier/terminalOf belonged to the
// deleted ledger timeout tests (see below): the workLedger fixture, the
// durable async_jobs store and the jobOf/terminal-state readbacks are gone.
// The batch world arms per-job timeouts in the jobbatch launch spec (the tool
// layer); only the resolution precedence below survives here.

// TestDefaultJobTimeout_BashNoExplicitTimeoutEndsTimedOut,
// TestDefaultJobTimeout_ExplicitTimeoutBeatsDefault,
// TestDefaultJobTimeout_NoDefaultArmsNoDeadline and
// TestDefaultJobTimeout_DelegationUntouchedByDefault were DELETEd as
// obsolete contracts: their premise was the deleted asyncTool wrapper arming
// per-job terminate_and_wake deadlines on the workLedger (job.deadline /
// job.timeoutKind / phaseTimedOut + the timeout service's kill path). In the
// batch world the per-job timeout is carried in the jobbatch launch spec by
// the tool layer (agent/tools), and only the RESOLUTION precedence survives
// here (the test below).

// TestDefaultJobTimeout_CallOptionsWinOverConfig: the run's CallOptions
// (`--job-timeout`) wins over config's
// background_job_default_timeout_seconds, which wins over "off".
func TestDefaultJobTimeout_CallOptionsWinOverConfig(t *testing.T) {
	// Not parallel: isolateAllGlobalConfigPaths uses t.Setenv.
	isolateAllGlobalConfigPaths(t)
	cfg, err := config.Init(t.TempDir(), "", false)
	require.NoError(t, err)
	thirty := 30
	cfg.Config().Options.BackgroundJobDefaultTimeoutSeconds = &thirty
	coord := &coordinator{cfg: cfg}

	plain := context.Background()
	require.Equal(t, 30*time.Second, coord.resolveBackgroundJobDefaultTimeout(plain),
		"config alone must supply the default")

	perCall := WithCallOptions(plain, &CallOptions{BackgroundJobDefaultTimeout: 2 * time.Second})
	require.Equal(t, 2*time.Second, coord.resolveBackgroundJobDefaultTimeout(perCall),
		"CallOptions must win over config Options")
}

// shrinkJobTimeoutDefaults temporarily shrinks the package default vars so
// tests can observe which default was applied without waiting 30m.
func shrinkJobTimeoutDefaults(t *testing.T, wall, idle time.Duration) {
	t.Helper()
	oldWall, oldIdle := defaultBackgroundJobTimeout, defaultBackgroundJobIdleTimeout
	defaultBackgroundJobTimeout, defaultBackgroundJobIdleTimeout = wall, idle
	t.Cleanup(func() {
		defaultBackgroundJobTimeout, defaultBackgroundJobIdleTimeout = oldWall, oldIdle
	})
}

func decodeJobTimeoutPayload(t *testing.T, payload json.RawMessage) batchLeafPayload {
	t.Helper()
	var p batchLeafPayload
	require.NoError(t, json.Unmarshal(payload, &p))
	return p
}

// TestDefaultJobTimeout_DefaultsAndPrecedence pins the safe defaults (30m wall
// + 10m idle), the CallOptions > config > safe-default precedence, and the
// rule that explicit wall settings keep the idle guard unless the idle config
// or an explicit wall-off turns it off.
func TestDefaultJobTimeout_DefaultsAndPrecedence(t *testing.T) {
	// Not parallel: isolateAllGlobalConfigPaths uses t.Setenv.
	isolateAllGlobalConfigPaths(t)
	cfg, err := config.Init(t.TempDir(), "", false)
	require.NoError(t, err)
	coord := &coordinator{cfg: cfg}
	opts := cfg.Config().Options

	// Nothing configured -> safe 30m wall / 10m idle defaults.
	wall, idle := coord.resolveBackgroundJobTimeouts(context.Background())
	require.Equal(t, 30*time.Minute, wall)
	require.Equal(t, 10*time.Minute, idle, "safe idle default must be 10m")

	// Config positive wall beats the safe wall default; idle default survives.
	thirty := 30
	opts.BackgroundJobDefaultTimeoutSeconds = &thirty
	wall, idle = coord.resolveBackgroundJobTimeouts(context.Background())
	require.Equal(t, 30*time.Second, wall)
	require.Equal(t, 10*time.Minute, idle, "config wall override keeps the default idle guard")

	// Explicit positive CallOptions wins over config wall; idle default survives.
	perCall := WithCallOptions(context.Background(), &CallOptions{BackgroundJobDefaultTimeout: 2 * time.Second})
	wall, idle = coord.resolveBackgroundJobTimeouts(perCall)
	require.Equal(t, 2*time.Second, wall)
	require.Equal(t, 10*time.Minute, idle)

	// Negative CallOptions sentinel (-1) means explicit off, even over config idle.
	idle300 := 300
	opts.BackgroundJobIdleTimeoutSeconds = &idle300
	offCall := WithCallOptions(context.Background(), &CallOptions{BackgroundJobDefaultTimeout: -1})
	wall, idle = coord.resolveBackgroundJobTimeouts(offCall)
	require.Zero(t, wall)
	require.Zero(t, idle, "explicit off disables the idle default too")
	opts.BackgroundJobIdleTimeoutSeconds = nil

	// Config *int(0) means explicit off of BOTH limits.
	zero := 0
	opts.BackgroundJobDefaultTimeoutSeconds = &zero
	wall, idle = coord.resolveBackgroundJobTimeouts(context.Background())
	require.Zero(t, wall)
	require.Zero(t, idle)

	// Positive CallOptions beats config wall 0: wall override, idle default
	// (nil idle config) survives.
	wall, idle = coord.resolveBackgroundJobTimeouts(perCall)
	require.Equal(t, 2*time.Second, wall)
	require.Equal(t, 10*time.Minute, idle)

	// Config idle seconds with config wall seconds.
	sevenTwo := 7200
	opts.BackgroundJobDefaultTimeoutSeconds = &sevenTwo
	opts.BackgroundJobIdleTimeoutSeconds = &idle300
	wall, idle = coord.resolveBackgroundJobTimeouts(context.Background())
	require.Equal(t, 2*time.Hour, wall)
	require.Equal(t, 300*time.Second, idle)

	// Config idle 0 and negative both turn the idle guard off while the wall
	// default remains.
	opts.BackgroundJobDefaultTimeoutSeconds = nil
	idleZero := 0
	opts.BackgroundJobIdleTimeoutSeconds = &idleZero
	wall, idle = coord.resolveBackgroundJobTimeouts(context.Background())
	require.Equal(t, 30*time.Minute, wall)
	require.Zero(t, idle)
	idleNeg := -5
	opts.BackgroundJobIdleTimeoutSeconds = &idleNeg
	wall, idle = coord.resolveBackgroundJobTimeouts(context.Background())
	require.Equal(t, 30*time.Minute, wall)
	require.Zero(t, idle)

	// CallOptions 2h (simulates --job-timeout 2h) with nil idle config: wall
	// override, idle default survives.
	opts.BackgroundJobIdleTimeoutSeconds = nil
	longCall := WithCallOptions(context.Background(), &CallOptions{BackgroundJobDefaultTimeout: 2 * time.Hour})
	wall, idle = coord.resolveBackgroundJobTimeouts(longCall)
	require.Equal(t, 2*time.Hour, wall)
	require.Equal(t, 10*time.Minute, idle)

	// Config key pinning: JSON unmarshal reads background_job_idle_timeout_seconds.
	var decoded config.Options
	require.NoError(t, json.Unmarshal([]byte(`{"background_job_idle_timeout_seconds":300}`), &decoded))
	require.NotNil(t, decoded.BackgroundJobIdleTimeoutSeconds)
	require.Equal(t, 300, *decoded.BackgroundJobIdleTimeoutSeconds)
}

// TestDefaultJobTimeout_BatchOneItemSpecDefaultAndOverrides covers direct
// batchOneItemSpec timeout defaulting for bash/run_command and explicit wins:
// explicit timeouts zero the leaf wall watchdog while the idle default
// survives; explicit off stamps both pointers 0.
func TestDefaultJobTimeout_BatchOneItemSpecDefaultAndOverrides(t *testing.T) {
	// Not parallel: mutates package default vars.
	shrinkJobTimeoutDefaults(t, 5*time.Second, 2*time.Second)
	inv := BatchInvocation{SessionID: "sess-1", RegistryID: "reg-1"}

	bash := func(id, input string) fantasy.ToolCall {
		return fantasy.ToolCall{ID: id, Name: "bash", Input: input}
	}
	runCmd := func(id, input string) fantasy.ToolCall {
		return fantasy.ToolCall{ID: id, Name: "run_command", Input: input}
	}

	// No timeout -> default limits ride the payload, not the engine deadline.
	spec, err := batchOneItemSpec(inv, bash("c-default", `{"command":"x"}`), json.RawMessage(`{"command":"x"}`))
	require.NoError(t, err)
	require.Zero(t, spec.Task.Timeout)
	p := decodeJobTimeoutPayload(t, spec.Task.Payload)
	require.NotNil(t, p.BackgroundJobWallTimeoutSeconds, "bash leaf must always carry the wall pointer")
	require.Equal(t, 5, *p.BackgroundJobWallTimeoutSeconds)
	require.NotNil(t, p.BackgroundJobIdleQuietSeconds, "bash leaf must always carry the idle quiet pointer")
	require.Equal(t, 2, *p.BackgroundJobIdleQuietSeconds)

	// run_command gets the same safe default wall + idle quiet.
	spec, err = batchOneItemSpec(inv, runCmd("c-run-default", `{"command":"x"}`), json.RawMessage(`{"command":"x"}`))
	require.NoError(t, err)
	require.Zero(t, spec.Task.Timeout)
	p = decodeJobTimeoutPayload(t, spec.Task.Payload)
	require.NotNil(t, p.BackgroundJobWallTimeoutSeconds)
	require.Equal(t, 5, *p.BackgroundJobWallTimeoutSeconds)
	require.NotNil(t, p.BackgroundJobIdleQuietSeconds)
	require.Equal(t, 2, *p.BackgroundJobIdleQuietSeconds)

	// Explicit bash timeout object wins the wall; the idle default survives.
	termInput := `{"command":"x","timeout":{"seconds":7,"kind":"terminate_and_wake"}}`
	spec, err = batchOneItemSpec(inv, bash("c-term", termInput), json.RawMessage(termInput))
	require.NoError(t, err)
	require.Equal(t, 7*time.Second, spec.Task.Timeout)
	p = decodeJobTimeoutPayload(t, spec.Task.Payload)
	require.NotNil(t, p.BackgroundJobWallTimeoutSeconds)
	require.Zero(t, *p.BackgroundJobWallTimeoutSeconds, "explicit timeout suppresses the leaf wall watchdog")
	require.NotNil(t, p.BackgroundJobIdleQuietSeconds)
	require.Equal(t, 2, *p.BackgroundJobIdleQuietSeconds, "idle default survives an explicit wall")

	// Explicit run_command legacy timeout_seconds wins the wall; idle survives.
	legacyInput := `{"command":"x","timeout_seconds":7}`
	spec, err = batchOneItemSpec(inv, runCmd("c-legacy", legacyInput), json.RawMessage(legacyInput))
	require.NoError(t, err)
	require.Equal(t, 7*time.Second, spec.Task.Timeout)
	p = decodeJobTimeoutPayload(t, spec.Task.Payload)
	require.NotNil(t, p.BackgroundJobWallTimeoutSeconds)
	require.Zero(t, *p.BackgroundJobWallTimeoutSeconds)
	require.NotNil(t, p.BackgroundJobIdleQuietSeconds)
	require.Equal(t, 2, *p.BackgroundJobIdleQuietSeconds)

	// Explicit wake_only intent: no wall deadline, wake only carried, idle survives.
	wakeInput := `{"command":"x","timeout":30}`
	spec, err = batchOneItemSpec(inv, bash("c-wake", wakeInput), json.RawMessage(wakeInput))
	require.NoError(t, err)
	require.Zero(t, spec.Task.Timeout)
	p = decodeJobTimeoutPayload(t, spec.Task.Payload)
	require.NotNil(t, p.Timeout)
	require.Equal(t, batchinst.TimeoutWakeOnly, p.Timeout.Kind)
	require.Equal(t, 30, p.Timeout.Seconds)
	require.NotNil(t, p.BackgroundJobWallTimeoutSeconds)
	require.Zero(t, *p.BackgroundJobWallTimeoutSeconds)
	require.NotNil(t, p.BackgroundJobIdleQuietSeconds)
	require.Equal(t, 2, *p.BackgroundJobIdleQuietSeconds)

	// Explicit off (CallOptions sentinel) => timeout 0 and both pointers 0.
	ctx := WithCallOptions(context.Background(), &CallOptions{BackgroundJobDefaultTimeout: -1})
	wall, idle := (&coordinator{}).resolveBackgroundJobTimeouts(ctx)
	require.Zero(t, wall)
	require.Zero(t, idle)
	offInv := inv
	offInv.BackgroundJobDefaultTimeout, offInv.BackgroundJobDefaultIdleTimeout, offInv.BackgroundJobDefaultsSet = wall, idle, true
	spec, err = batchOneItemSpec(offInv, bash("c-off", `{"command":"x"}`), json.RawMessage(`{"command":"x"}`))
	require.NoError(t, err)
	require.Zero(t, spec.Task.Timeout)
	p = decodeJobTimeoutPayload(t, spec.Task.Payload)
	require.NotNil(t, p.BackgroundJobWallTimeoutSeconds)
	require.Zero(t, *p.BackgroundJobWallTimeoutSeconds)
	require.NotNil(t, p.BackgroundJobIdleQuietSeconds)
	require.Zero(t, *p.BackgroundJobIdleQuietSeconds)

	// Non-bash tool is untouched: no timeout, no wall/idle pointers.
	viewInput := `{"path":"x"}`
	spec, err = batchOneItemSpec(inv, fantasy.ToolCall{ID: "c-view", Name: "view", Input: viewInput}, json.RawMessage(viewInput))
	require.NoError(t, err)
	require.Zero(t, spec.Task.Timeout)
	p = decodeJobTimeoutPayload(t, spec.Task.Payload)
	require.Nil(t, p.BackgroundJobWallTimeoutSeconds, "only bash/run_command carry the wall field")
	require.Nil(t, p.BackgroundJobIdleQuietSeconds, "only bash/run_command carry the idle quiet field")
}

// TestDefaultJobTimeout_ModelBatchLeaf covers the model batch leaf path's
// defaulting: explicit item timeouts zero the leaf wall watchdog while the
// idle default survives.
func TestDefaultJobTimeout_ModelBatchLeaf(t *testing.T) {
	// Not parallel: mutates package default vars.
	shrinkJobTimeoutDefaults(t, 5*time.Second, 2*time.Second)
	inv := BatchInvocation{
		SessionID: "owner", RegistryID: "reg",
		Policy: batchLeafPolicyContext{RegistryID: "reg", RestrictedToolset: "bash"},
	}

	spec, err := modelBatchSpec(modelcontrol.Spec{Mode: "parallel", Items: []modelcontrol.Item{{
		Tool: "bash", Input: json.RawMessage(`{"command":"x"}`),
	}}}, inv, modelRegistry("bash"))
	require.NoError(t, err)
	require.Zero(t, spec.Batch.Items[0].Task.Timeout)
	p := decodeJobTimeoutPayload(t, spec.Batch.Items[0].Task.Payload)
	require.NotNil(t, p.BackgroundJobWallTimeoutSeconds)
	require.Equal(t, 5, *p.BackgroundJobWallTimeoutSeconds)
	require.NotNil(t, p.BackgroundJobIdleQuietSeconds)
	require.Equal(t, 2, *p.BackgroundJobIdleQuietSeconds)

	spec, err = modelBatchSpec(modelcontrol.Spec{Mode: "parallel", Items: []modelcontrol.Item{{
		Tool: "bash", Input: json.RawMessage(`{"command":"x"}`), Timeout: "10s",
	}}}, inv, modelRegistry("bash"))
	require.NoError(t, err)
	require.Equal(t, 10*time.Second, spec.Batch.Items[0].Task.Timeout)
	p = decodeJobTimeoutPayload(t, spec.Batch.Items[0].Task.Payload)
	require.NotNil(t, p.BackgroundJobWallTimeoutSeconds)
	require.Zero(t, *p.BackgroundJobWallTimeoutSeconds)
	require.NotNil(t, p.BackgroundJobIdleQuietSeconds)
	require.Equal(t, 2, *p.BackgroundJobIdleQuietSeconds, "idle default survives an explicit item timeout")

	spec, err = modelBatchSpec(modelcontrol.Spec{Mode: "parallel", Items: []modelcontrol.Item{{
		Tool: "bash", Input: json.RawMessage(`{"command":"x","timeout":30}`),
	}}}, inv, modelRegistry("bash"))
	require.NoError(t, err)
	require.Zero(t, spec.Batch.Items[0].Task.Timeout)
	p = decodeJobTimeoutPayload(t, spec.Batch.Items[0].Task.Payload)
	require.NotNil(t, p.Timeout)
	require.Equal(t, batchinst.TimeoutWakeOnly, p.Timeout.Kind)
	require.Equal(t, 30, p.Timeout.Seconds)
	require.NotNil(t, p.BackgroundJobWallTimeoutSeconds)
	require.Zero(t, *p.BackgroundJobWallTimeoutSeconds)
	require.NotNil(t, p.BackgroundJobIdleQuietSeconds)
	require.Equal(t, 2, *p.BackgroundJobIdleQuietSeconds)

	viewInv := inv
	viewInv.Policy.RestrictedToolset = "view"
	spec, err = modelBatchSpec(modelcontrol.Spec{Mode: "parallel", Items: []modelcontrol.Item{{
		Tool: "view", Input: json.RawMessage(`{"path":"x"}`),
	}}}, viewInv, modelRegistry("view"))
	require.NoError(t, err)
	p = decodeJobTimeoutPayload(t, spec.Batch.Items[0].Task.Payload)
	require.Nil(t, p.BackgroundJobWallTimeoutSeconds)
	require.Nil(t, p.BackgroundJobIdleQuietSeconds)
}

// jobTimeoutBashBackground starts a real background bash job through the REAL
// tool with the given resolved wall/idle limits and returns its shell handle.
func jobTimeoutBashBackground(t *testing.T, env fakeEnv, sessionID, command string, wall, idle time.Duration) (*shellbg.BackgroundShell, *shellbg.BackgroundShellManager) {
	t.Helper()
	manager := shellbg.NewBackgroundShellManager()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		manager.KillAll(ctx)
		manager.Close(ctx)
	})
	tool := tools.NewBashTool(env.permissions, env.workingDir, &config.Attribution{TrailerStyle: config.TrailerStyleNone}, "test-model", nil, manager)
	ctx := context.WithValue(context.Background(), tools.SessionIDContextKey, sessionID)
	ctx = tools.WithBackgroundJobLimits(ctx, wall, idle)
	input, err := json.Marshal(tools.BashParams{Command: command, Description: "job timeout test", RunInBackground: true})
	require.NoError(t, err)
	resp, err := tool.Run(ctx, fantasy.ToolCall{ID: "job-timeout-call", Name: tools.BashToolName, Input: string(input)})
	require.NoError(t, err)
	require.False(t, resp.IsError, "background response error: %s", resp.Content)
	require.Contains(t, resp.Content, "Background shell started")
	var meta tools.BashResponseMetadata
	require.NoError(t, json.Unmarshal([]byte(resp.Metadata), &meta))
	sh, ok := manager.Get(meta.ShellID)
	require.True(t, ok, "background shell %q not found in manager", meta.ShellID)
	return sh, manager
}

// TestDefaultJobTimeout_ExplicitWallKeepsIdleSilentJobEnds: an explicit wall
// override (2h) must not disable the idle guard: a silent real background job
// is idle-terminated (no output and no CPU) long before the 2h wall.
func TestDefaultJobTimeout_ExplicitWallKeepsIdleSilentJobEnds(t *testing.T) {
	// Not parallel: mutates package default vars.
	shrinkJobTimeoutDefaults(t, 30*time.Minute, time.Second)
	command, _ := batchShellSilentCommand(t)
	ctx := context.Background()
	env := testEnv(t)
	sess, err := env.sessions.Create(ctx, "job-timeout-idle-silent")
	require.NoError(t, err)
	wall, idle := (&coordinator{}).resolveBackgroundJobTimeouts(WithCallOptions(ctx, &CallOptions{BackgroundJobDefaultTimeout: 2 * time.Hour}))
	require.Equal(t, 2*time.Hour, wall)
	require.Equal(t, time.Second, idle)

	sh, _ := jobTimeoutBashBackground(t, env, sess.ID, command, wall, idle)
	require.Eventually(t, sh.IsDone, 10*time.Second, 20*time.Millisecond,
		"explicit wall must keep the idle guard; silent job should be idle-terminated")
	_, stderr, done, execErr := sh.GetOutput()
	require.True(t, done)
	require.Error(t, execErr)
	require.Contains(t, stderr, "no output and no CPU")
	require.Contains(t, stderr, "ran")
}

// TestDefaultJobTimeout_ExplicitWallPrintingJobSurvivesIdleUntilWall: a job
// that keeps printing survives the idle quiet period and is ended by the
// explicit wall deadline instead, reporting the wall reason.
func TestDefaultJobTimeout_ExplicitWallPrintingJobSurvivesIdleUntilWall(t *testing.T) {
	// Not parallel: mutates package default vars.
	shrinkJobTimeoutDefaults(t, 30*time.Minute, time.Second)
	command := batchShellTickCommand(t)
	ctx := context.Background()
	env := testEnv(t)
	sess, err := env.sessions.Create(ctx, "job-timeout-idle-print")
	require.NoError(t, err)
	wall, idle := (&coordinator{}).resolveBackgroundJobTimeouts(WithCallOptions(ctx, &CallOptions{BackgroundJobDefaultTimeout: 4 * time.Second}))
	require.Equal(t, 4*time.Second, wall)
	require.Equal(t, time.Second, idle)

	sh, _ := jobTimeoutBashBackground(t, env, sess.ID, command, wall, idle)
	// The start response waits up to 1s; another 2.2s puts total elapsed past
	// the idle fire window (~2s) while still inside the 4s wall.
	<-time.After(2200 * time.Millisecond)
	require.False(t, sh.IsDone(), "printing job must not be idle-killed")
	require.Eventually(t, sh.IsDone, 10*time.Second, 20*time.Millisecond,
		"explicit wall deadline did not terminate the printing job")
	_, stderr, done, execErr := sh.GetOutput()
	require.True(t, done)
	require.Error(t, execErr)
	require.Contains(t, stderr, "wall-clock timeout")
	require.NotContains(t, stderr, "no output and no CPU")
}

// TestDefaultJobTimeout_OffEndsNeitherLimit: --job-timeout off/0/0s resolves
// to (0, 0) and a silent real background job is neither wall- nor
// idle-terminated.
func TestDefaultJobTimeout_OffEndsNeitherLimit(t *testing.T) {
	// Not parallel: mutates package default vars.
	shrinkJobTimeoutDefaults(t, time.Second, time.Second)
	command, _ := batchShellSilentCommand(t)
	ctx := context.Background()
	env := testEnv(t)
	sess, err := env.sessions.Create(ctx, "job-timeout-off")
	require.NoError(t, err)
	wall, idle := (&coordinator{}).resolveBackgroundJobTimeouts(WithCallOptions(ctx, &CallOptions{BackgroundJobDefaultTimeout: -1}))
	require.Zero(t, wall)
	require.Zero(t, idle)

	sh, _ := jobTimeoutBashBackground(t, env, sess.ID, command, wall, idle)
	<-time.After(2500 * time.Millisecond)
	require.False(t, sh.IsDone(), "explicit off must disable both wall and idle limits")
}
