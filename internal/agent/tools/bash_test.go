package tools

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/safety/lockwrap"
	"github.com/PHPCraftdream/rush/internal/kit/sys/machinelock"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/config"
	stopctl "github.com/PHPCraftdream/rush/internal/kit/fs/stopcontrol"
	"github.com/PHPCraftdream/rush/internal/kit/sync/pubsub"
	"github.com/PHPCraftdream/rush/internal/kit/sys/shell/shellbg"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

type mockBashPermissionService struct {
	*pubsub.Broker[permission.PermissionRequest]
}

var testBackgroundManager = shellbg.NewBackgroundShellManager()

func (m *mockBashPermissionService) Request(ctx context.Context, req permission.CreatePermissionRequest) (bool, error) {
	return true, nil
}

func (m *mockBashPermissionService) Grant(req permission.PermissionRequest) {}

func (m *mockBashPermissionService) Deny(req permission.PermissionRequest) {}

func (m *mockBashPermissionService) GrantPersistent(req permission.PermissionRequest) {}

func (m *mockBashPermissionService) AutoApproveSession(sessionID string) {}

func (m *mockBashPermissionService) InheritSessionAutoApprove(parentID, childID string) {}

func (m *mockBashPermissionService) SetSkipRequests(skip bool) {}

func (m *mockBashPermissionService) SetRunAllowlist(allowlist permission.RunAllowlist) {}

func (m *mockBashPermissionService) SkipRequests() bool {
	return false
}

func (m *mockBashPermissionService) SubscribeNotifications(ctx context.Context) <-chan pubsub.Event[permission.PermissionNotification] {
	return make(<-chan pubsub.Event[permission.PermissionNotification])
}

func (m *mockBashPermissionService) ListSessionPermissions(context.Context, string) ([]db.SessionPermission, error) {
	return nil, nil
}

func (m *mockBashPermissionService) UpdatePermissionEnabled(context.Context, string, bool) error {
	return nil
}

func (m *mockBashPermissionService) DeletePermission(context.Context, string) error {
	return nil
}

func TestBashTool_StopRefusesBackgroundAdmissionUntilLifted(t *testing.T) {
	global := t.TempDir()
	t.Setenv("RUSH_GLOBAL_DIR", global)
	t.Setenv("RUSH_GLOBAL_DATA", "")
	t.Setenv("XDG_DATA_HOME", "")
	workingDir := t.TempDir()
	permissions := &recordingPermissionService{Broker: pubsub.NewBroker[permission.PermissionRequest](), allow: true}
	manager := shellbg.NewBackgroundShellManager()
	tool := NewBashTool(permissions, workingDir, &config.Attribution{TrailerStyle: config.TrailerStyleNone}, "test-model", nil, manager)
	ctx := context.WithValue(context.Background(), SessionIDContextKey, "stop-session")
	ctx = stopctl.WithChecker(ctx, &stopctl.Checker{DataDirectory: workingDir})
	// "ls && echo > sentinel" reaches the permission service consult (plain
	// echo is a read-only exempt builtin and would never trigger a permission
	// request), so a broken gate ordering would show up as requestCount > 0
	// here. The redirection sentinel also proves whether any process actually
	// ran: a stopped invocation must never create it.
	command := "ls && echo stop-admission-sentinel > sentinel"
	sentinel := filepath.Join(workingDir, "sentinel")
	writeStop := func() {
		t.Helper()
		require.NoError(t, stopctl.Write(workingDir, stopctl.Stop{
			End: time.Now().Add(time.Hour).UTC(), CreatedAt: time.Now().UTC(), Reason: "maintenance", Scope: "local",
		}))
	}
	writeStop()
	blockedInput, err := json.Marshal(BashParams{Command: command, RunInBackground: true})
	require.NoError(t, err)
	_, err = tool.Run(ctx, fantasy.ToolCall{Name: BashToolName, ID: "blocked", Input: string(blockedInput)})
	var stopped *stopctl.ErrStopped
	require.ErrorAs(t, err, &stopped)
	require.Zero(t, permissions.requestCount, "active stop gate must answer before the permission service is consulted")
	require.Empty(t, manager.List(), "stopped execution must never start a process: no background shell may be admitted or spawned")
	require.NoFileExists(t, sentinel, "stopped execution must never start a process that could produce the command's side effect")

	require.NoError(t, stopctl.Remove(workingDir))
	allowedInput, err := json.Marshal(BashParams{Command: command, RunInBackground: true})
	require.NoError(t, err)
	response, err := tool.Run(ctx, fantasy.ToolCall{Name: BashToolName, ID: "allowed", Input: string(allowedInput)})
	require.NoError(t, err)
	require.False(t, response.IsError)
	require.Eventually(t, func() bool { return len(manager.List()) == 0 }, 3*time.Second, 10*time.Millisecond,
		"lifted stop should permit the background command to complete")
	require.FileExists(t, sentinel, "after the stop is lifted the same command must actually run and produce its side effect")
}

func TestBashTool_DefaultAutoBackgroundThreshold(t *testing.T) {
	workingDir := t.TempDir()
	tool := newBashToolForTest(workingDir)
	ctx := context.WithValue(context.Background(), SessionIDContextKey, "test-session")

	resp := runBashTool(t, tool, ctx, BashParams{
		Description: "default threshold",
		Command:     "echo done",
	})

	require.False(t, resp.IsError)
	var meta BashResponseMetadata
	require.NoError(t, json.Unmarshal([]byte(resp.Metadata), &meta))
	require.False(t, meta.Background)
	require.Empty(t, meta.ShellID)
	require.Contains(t, meta.Output, "done")
}

func TestBashToolCanonicalDenyPreventsForegroundAndBackgroundExecution(t *testing.T) {
	workingDir := t.TempDir()
	sentinel := filepath.Join(workingDir, "sentinel")
	perms := &recordingPermissionService{
		Broker: pubsub.NewBroker[permission.PermissionRequest](),
		allow:  true,
	}
	manager := shellbg.NewBackgroundShellManager()
	attribution := &config.Attribution{TrailerStyle: config.TrailerStyleNone}
	tool := NewBashTool(perms, workingDir, attribution, "test-model", nil, manager)
	ctx := context.WithValue(context.Background(), SessionIDContextKey, "policy-session")

	for i, background := range []bool{false, true} {
		command := "/usr/bin/curl > " + sentinel
		if i == 1 {
			command = "bash -lc 'curl > " + sentinel + "'"
		}
		resp := runBashTool(t, tool, ctx, BashParams{
			Command:         command,
			RunInBackground: background,
		})
		require.True(t, resp.IsError, "banned command must be rejected")
		require.NotContains(t, resp.Content, "permission")
		require.NoFileExists(t, sentinel, "blocked command must not create its redirection")
	}
	require.Zero(t, perms.requestCount, "hard bans must run before permission approval")
	require.Empty(t, manager.List(), "hard bans must not start a background job")
}

func TestBashToolAgentGuardRuntimeBoundary(t *testing.T) {
	workingDir := t.TempDir()
	missingClaude := filepath.ToSlash(filepath.Join(workingDir, "claude"))
	perms := &recordingPermissionService{
		Broker: pubsub.NewBroker[permission.PermissionRequest](),
		allow:  true,
	}
	manager := shellbg.NewBackgroundShellManager()
	attribution := &config.Attribution{TrailerStyle: config.TrailerStyleNone}
	tool := NewBashTool(perms, workingDir, attribution, "test-model", nil, manager)
	ctx := context.WithValue(context.Background(), SessionIDContextKey, "agent-guard-session")

	for _, command := range []string{
		"bash -lc '" + missingClaude + "'",
		"blocked='" + missingClaude + "'; $blocked",
		"powershell -EncodedCommand " + encodePowerShellPayload(t, "& '"+missingClaude+"'"),
	} {
		resp := runBashTool(t, tool, ctx, BashParams{Command: command})
		require.True(t, resp.IsError, command)
		require.True(t,
			strings.Contains(resp.Content, "agentguard") || strings.Contains(resp.Content, "not allowed for security reasons"),
			"missing agent must be denied before execution: %s", resp.Content)
		require.NotContains(t, resp.Content, "permission", command)
	}
}

func TestBashRuntimeBlockFuncsIncludeAgentGuard(t *testing.T) {
	found := false
	for _, blocker := range blockFuncs() {
		if blocker([]string{"claude"}) {
			found = true
			break
		}
	}
	require.True(t, found, "foreground and background Bash must share the agent runtime blocker")
}

func TestBashTool_CustomAutoBackgroundThreshold(t *testing.T) {
	workingDir := t.TempDir()
	tool := newBashToolForTest(workingDir)
	ctx := context.WithValue(context.Background(), SessionIDContextKey, "test-session")

	resp := runBashTool(t, tool, ctx, BashParams{
		Description:         "custom threshold",
		Command:             "sleep 1.5 && echo done",
		AutoBackgroundAfter: 1,
	})

	require.False(t, resp.IsError)
	var meta BashResponseMetadata
	require.NoError(t, json.Unmarshal([]byte(resp.Metadata), &meta))
	require.True(t, meta.Background)
	require.NotEmpty(t, meta.ShellID)
	require.Contains(t, resp.Content, "moved to background")

	bgManager := testBackgroundManager
	require.NoError(t, bgManager.Kill(context.Background(), meta.ShellID))
}

// TestBashTool_CtxCancelWaitsForConfirmedProcessKill is the regression test
// for a real bug found via live testing: bash.go's ctx-cancellation branch
// used to call bgManager.Kill(ctx, id) with the ALREADY-cancelled tool-call
// context as Kill's own wait-for-confirmation deadline. Since that ctx was
// already done (that's why the branch fired), Kill's internal
// `select { case <-shell.done: ...; case <-ctx.Done(): return ctx.Err() }`
// would take the already-ready ctx.Done() case almost immediately, so Kill
// returned right after firing shell.cancel() WITHOUT waiting for the
// underlying process tree to actually be confirmed torn down — racing
// ahead of the asynchronous OS-level kill (context.AfterFunc's callback in
// exec_windows.go/exec_unix.go runs in its own goroutine). Observed live
// consequence: the bash.exe/subprocess tree could still be running minutes
// after this tool call had already returned control to the agent, an
// escalating leak across repeated cancelled tool calls.
//
// Fixed by using a fresh, bounded context (killConfirmationTimeout) instead
// of the dead ctx as Kill's wait deadline. This proves: once the tool call
// returns after a ctx cancellation, the underlying BackgroundShell must
// already report IsDone() == true -- not just "asked to stop".
func TestBashTool_CtxCancelWaitsForConfirmedProcessKill(t *testing.T) {
	workingDir := t.TempDir()
	tool := newBashToolForTest(workingDir)
	bgManager := testBackgroundManager

	before := make(map[string]bool, len(bgManager.List()))
	for _, id := range bgManager.List() {
		before[id] = true
	}

	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), SessionIDContextKey, "cancel-confirm-session"))

	input, err := json.Marshal(BashParams{
		Description: "slow command for cancel-confirmation test",
		Command:     "sleep 5 && echo should-not-print",
		// Generous relative to how quickly we cancel below, so the test
		// reliably hits the ctx.Done() branch in bash.go, not the
		// auto-background-move branch.
		AutoBackgroundAfter: 30,
	})
	require.NoError(t, err)
	call := fantasy.ToolCall{ID: "test-call", Name: BashToolName, Input: string(input)}

	callDone := make(chan struct{})
	var runErr error
	go func() {
		defer close(callDone)
		_, runErr = tool.Run(ctx, call)
	}()

	// Wait for the new background shell to actually appear (bgManager.Start
	// has registered it) and grab a stable reference to it -- Kill() removes
	// the manager's own map entry (m.shells.Take), so we must hold this
	// pointer ourselves to still be able to check IsDone() afterward.
	var bgShell *shellbg.BackgroundShell
	require.Eventually(t, func() bool {
		for _, id := range bgManager.List() {
			if before[id] {
				continue
			}
			if sh, ok := bgManager.Get(id); ok {
				bgShell = sh
				return true
			}
		}
		return false
		// 10s, not 2s: same reasoning as the select below -- this waits for a
		// real process to start and register under whole-tree parallel load.
	}, 10*time.Second, 20*time.Millisecond, "expected a new background shell to appear for the slow command")

	cancel()

	// The slack over killConfirmationTimeout is deliberately large. This
	// guard exists to tell "bounded" apart from "hangs forever", and for
	// that distinction 8s and 25s are equivalent -- but they are NOT
	// equivalent to a loaded machine.
	//
	// It was 3s, and it flaked once (2026-08-18) during a whole-tree
	// `go test ./internal/... -count=1`: the test failed at 8.86s, which is
	// exactly killConfirmationTimeout (5s) + 3s slack plus setup, so this
	// select is the guard that fired. It then passed 5/5 in isolation and
	// 3/3 for the whole package, i.e. it only misses when Go is running many
	// packages in parallel and this one is already spawning real processes.
	// On Windows the confirmation path additionally shells out to
	// taskkill /F /T, so "wait for the tree to be confirmed down" involves
	// starting yet another process on a machine that is out of headroom.
	//
	// Widening it costs nothing the test was actually asserting. The
	// properties under test are the two require()s below -- the call ends in
	// context.Canceled, and the shell is CONFIRMED done by the time it
	// returns -- and neither is weakened by allowing more wall-clock. The
	// original bug (Kill waiting on the already-dead ctx) made the call
	// return FAST and unconfirmed, so it is caught by IsDone(), not by this
	// timer.
	select {
	case <-callDone:
	case <-time.After(killConfirmationTimeout + 20*time.Second):
		t.Fatal("bash tool call did not return within killConfirmationTimeout + slack after ctx cancellation -- the fix should bound this wait, not remove it")
	}

	require.ErrorIs(t, runErr, context.Canceled)
	require.True(t, bgShell.IsDone(),
		"the underlying shell must be CONFIRMED done (process tree torn down) by the moment the cancelled tool call returns -- not just signalled to stop and then abandoned")
}

type recordingPermissionService struct {
	*pubsub.Broker[permission.PermissionRequest]
	requestCount int
	allow        bool
	capturedPath string
}

func (m *recordingPermissionService) Request(ctx context.Context, req permission.CreatePermissionRequest) (bool, error) {
	m.requestCount++
	m.capturedPath = req.Path
	return m.allow, nil
}

func (m *recordingPermissionService) Grant(req permission.PermissionRequest) {}

func (m *recordingPermissionService) Deny(req permission.PermissionRequest) {}

func (m *recordingPermissionService) GrantPersistent(req permission.PermissionRequest) {}

func (m *recordingPermissionService) AutoApproveSession(sessionID string) {}

func (m *recordingPermissionService) InheritSessionAutoApprove(parentID, childID string) {}

func (m *recordingPermissionService) SetSkipRequests(skip bool) {}

func (m *recordingPermissionService) SetRunAllowlist(allowlist permission.RunAllowlist) {}

func (m *recordingPermissionService) SkipRequests() bool {
	return false
}

func (m *recordingPermissionService) SubscribeNotifications(ctx context.Context) <-chan pubsub.Event[permission.PermissionNotification] {
	return make(<-chan pubsub.Event[permission.PermissionNotification])
}

// Fork patch: our permission.Service has three extra DB-backed methods
// (ListSessionPermissions / UpdatePermissionEnabled / DeletePermission)
// for the WebUI's permissions modal. Stub them so the upstream
// recordingPermissionService satisfies our extended interface.
func (m *recordingPermissionService) ListSessionPermissions(ctx context.Context, sessionID string) ([]db.SessionPermission, error) {
	return nil, nil
}

func (m *recordingPermissionService) UpdatePermissionEnabled(ctx context.Context, ruleID string, enabled bool) error {
	return nil
}

func (m *recordingPermissionService) DeletePermission(ctx context.Context, ruleID string) error {
	return nil
}

func newBashToolForTest(workingDir string) fantasy.AgentTool {
	permissions := &mockBashPermissionService{Broker: pubsub.NewBroker[permission.PermissionRequest]()}
	attribution := &config.Attribution{TrailerStyle: config.TrailerStyleNone}
	return NewBashTool(permissions, workingDir, attribution, "test-model", nil, testBackgroundManager)
}

func newBashToolWithRecordingPerms(workingDir string, allow bool) (fantasy.AgentTool, *recordingPermissionService) {
	perms := &recordingPermissionService{
		Broker: pubsub.NewBroker[permission.PermissionRequest](),
		allow:  allow,
	}
	attribution := &config.Attribution{TrailerStyle: config.TrailerStyleNone}
	return NewBashTool(perms, workingDir, attribution, "test-model", nil, testBackgroundManager), perms
}

func TestBashPermissionsParams_RunAllowlistCommandContract(t *testing.T) {
	dbDir := t.TempDir()
	conn, err := db.Connect(t.Context(), dbDir)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Release(dbDir) })

	svc := permission.NewPermissionService(t.Context(), "/tmp", false, nil, db.New(conn))
	svc.AutoApproveSession("run-session")
	allowlist, err := permission.BuildRunAllowlist(permission.RunAllowlistSpec{
		Restrict:  true,
		AllowBash: []string{"git diff"},
	})
	require.NoError(t, err)
	svc.SetRunAllowlist(allowlist)

	allowed, err := svc.Request(t.Context(), permission.CreatePermissionRequest{
		SessionID: "run-session",
		ToolName:  BashToolName,
		Action:    "execute",
		Path:      "/tmp",
		Params:    BashPermissionsParams{Command: "git diff HEAD~1"},
	})
	require.NoError(t, err)
	require.True(t, allowed)

	denied, err := svc.Request(t.Context(), permission.CreatePermissionRequest{
		SessionID: "run-session",
		ToolName:  BashToolName,
		Action:    "execute",
		Path:      "/tmp",
		Params:    BashPermissionsParams{Command: "rm -rf /"},
	})
	require.NoError(t, err)
	require.False(t, denied)
}

func TestBashTool_ChainedCommandsRequirePermission(t *testing.T) {
	workingDir := t.TempDir()
	tool, perms := newBashToolWithRecordingPerms(workingDir, true)
	ctx := context.WithValue(context.Background(), SessionIDContextKey, "test-session")

	// ls && echo should trigger permission check.
	resp := runBashTool(t, tool, ctx, BashParams{
		Description: "chained ls",
		Command:     "ls && echo done",
	})

	require.False(t, resp.IsError)
	require.Equal(t, 1, perms.requestCount, "chained command should trigger permission request")

	// Plain ls should NOT trigger permission check.
	perms.requestCount = 0
	resp = runBashTool(t, tool, ctx, BashParams{
		Description: "plain ls",
		Command:     "ls -la",
	})

	require.False(t, resp.IsError)
	require.Equal(t, 0, perms.requestCount, "plain ls should not trigger permission request")
}

func TestBashTool_ChainedCommandsDenied(t *testing.T) {
	workingDir := t.TempDir()
	tool, perms := newBashToolWithRecordingPerms(workingDir, false)
	ctx := context.WithValue(context.Background(), SessionIDContextKey, "test-session")

	resp := runBashTool(t, tool, ctx, BashParams{
		Description: "chained ls denied",
		Command:     "ls && rm -rf /",
	})

	require.Equal(t, 1, perms.requestCount)
	require.Contains(t, resp.Content, "User denied permission")
}

func runBashTool(t *testing.T, tool fantasy.AgentTool, ctx context.Context, params BashParams) fantasy.ToolResponse {
	t.Helper()

	input, err := json.Marshal(params)
	require.NoError(t, err)

	call := fantasy.ToolCall{
		ID:    "test-call",
		Name:  BashToolName,
		Input: string(input),
	}

	resp, err := tool.Run(ctx, call)
	require.NoError(t, err)
	return resp
}

// TestBashTool_OnBackgroundCompleteFires proves the onBackgroundComplete
// callback (wired through BackgroundShell.OnDone in NewBashTool) is invoked
// once a command that auto-backgrounds reaches a terminal state. We shrink
// AutoBackgroundAfter so the command backgrounds quickly, then assert the
// stub fires within a few seconds.
func TestBashTool_OnBackgroundCompleteFires(t *testing.T) {
	workingDir := t.TempDir()

	type completion struct {
		sessionID string
		sh        *shellbg.BackgroundShell
	}
	done := make(chan completion, 1)
	permissions := &mockBashPermissionService{Broker: pubsub.NewBroker[permission.PermissionRequest]()}
	attribution := &config.Attribution{TrailerStyle: config.TrailerStyleNone}
	onComplete := func(sessionID string, sh *shellbg.BackgroundShell) {
		select {
		case done <- completion{sessionID: sessionID, sh: sh}:
		default:
		}
	}
	tool := NewBashTool(permissions, workingDir, attribution, "test-model", onComplete, testBackgroundManager)
	ctx := context.WithValue(context.Background(), SessionIDContextKey, "bg-complete-session")

	resp := runBashTool(t, tool, ctx, BashParams{
		Description:         "auto-bg with callback",
		Command:             "sleep 1.5 && echo finished",
		AutoBackgroundAfter: 1,
	})

	require.False(t, resp.IsError)
	var meta BashResponseMetadata
	require.NoError(t, json.Unmarshal([]byte(resp.Metadata), &meta))
	require.True(t, meta.Background, "command should have been auto-backgrounded")
	require.NotEmpty(t, meta.ShellID)

	select {
	case got := <-done:
		require.Equal(t, "bg-complete-session", got.sessionID)
		require.NotNil(t, got.sh)
		require.Equal(t, meta.ShellID, got.sh.ID)
	case <-time.After(10 * time.Second):
		t.Fatal("onBackgroundComplete was not invoked within 10s")
	}

	// Clean up the background shell if it is still tracked.
	_ = testBackgroundManager.Kill(context.Background(), meta.ShellID)
}

func TestBashToolRoutesLockWrapExitCode(t *testing.T) {
	// Isolate the machine-wide lock directory for this test via the temp-dir
	// environment variables that os.TempDir consults.
	lockTmp := t.TempDir()
	t.Setenv("TMPDIR", lockTmp)
	t.Setenv("TMP", lockTmp)
	t.Setenv("TEMP", lockTmp)
	checkout := t.TempDir()
	callerDir := t.TempDir()

	// Cross-platform holder command: a temporary script in the requested
	// working directory that polls for a sentinel file and exits 3 once it
	// appears. The command stays a simple literal with no % payload on Windows.
	var command string
	if runtime.GOOS == "windows" {
		script := filepath.Join(checkout, "lockwait.cmd")
		require.NoError(t, os.WriteFile(script, []byte("@echo off\r\n:waitloop\r\nif exist sentinel exit 3\r\nping -n 1 127.0.0.1 >nul\r\ngoto waitloop\r\n"), 0o644))
		command = `cmd /c .\lockwait.cmd`
	} else {
		script := filepath.Join(checkout, "lockwait.sh")
		require.NoError(t, os.WriteFile(script, []byte("#!/bin/sh\nwhile [ ! -f sentinel ]; do\n  sleep 0.2\ndone\nexit 3\n"), 0o755))
		command = "sh lockwait.sh"
	}
	sentinel := filepath.Join(checkout, "sentinel")

	pattern := "exact:" + command
	wrap, lockName := lockwrap.Decision([]string{pattern}, command, false, false)
	require.True(t, wrap, "pattern must match the command")
	nameSum := sha256.Sum256([]byte(lockName))
	expectedName := hex.EncodeToString(nameSum[:])

	lockwrap.SetLockWrapPatterns([]string{pattern})
	t.Cleanup(func() { lockwrap.SetLockWrapPatterns(nil) })
	tool := newBashToolForTest(callerDir)
	ctx := context.WithValue(context.Background(), SessionIDContextKey, "lock-wrap-routing-test")

	input, err := json.Marshal(BashParams{Command: command, WorkingDir: checkout})
	require.NoError(t, err)
	type runResult struct {
		resp fantasy.ToolResponse
		err  error
	}
	done := make(chan runResult, 1)
	finished := make(chan struct{})
	// The worker never touches t: assertions run on the test goroutine.
	go func() {
		defer close(finished)
		resp, err := tool.Run(ctx, fantasy.ToolCall{ID: "test-call", Name: BashToolName, Input: string(input)})
		done <- runResult{resp, err}
	}()
	// Always release the script and wait for the worker before the temp
	// directories go away, so a failed assertion cannot strand the child.
	t.Cleanup(func() {
		_ = os.WriteFile(sentinel, []byte("release"), 0o644)
		select {
		case <-finished:
		case <-time.After(30 * time.Second):
		}
	})

	// Ownership assertion first: the lock is first published with the
	// acquirer's PID and then rewritten with the child's, so wait for a
	// holder whose PID is not this process.
	deadline := time.Now().Add(30 * time.Second)
	var holder *machinelock.Record
	for time.Now().Before(deadline) {
		entries, err := machinelock.List()
		require.NoError(t, err)
		for _, e := range entries {
			if e.Name == expectedName && e.Holder != nil && e.Holder.PID != os.Getpid() {
				holder = e.Holder
			}
		}
		if holder != nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	require.NotNil(t, holder, "no live child holder for lock %q: command was not routed through the machine lock", lockName)
	require.Equal(t, command, holder.Command, "holder record must carry the actual locked command")

	// Release the script and await command completion.
	require.NoError(t, os.WriteFile(sentinel, []byte("release"), 0o644))
	var got runResult
	select {
	case got = <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("locked command did not complete within 30s of the sentinel")
	}
	require.NoError(t, got.err)
	require.False(t, got.resp.IsError)
	require.Contains(t, got.resp.Content, "Exit code 3")

	// Release is proved by the record file itself: List hides a dead holder
	// whether or not the file was removed.
	holderFile := filepath.Join(os.TempDir(), "rush-locks", expectedName, "holder.json")
	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(holderFile); os.IsNotExist(err) {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("holder record still present for lock %q after command completion", lockName)
}

func TestBashToolLockWrapWritesInRequestedCheckout(t *testing.T) {
	lockTmp := t.TempDir()
	t.Setenv("TMPDIR", lockTmp)
	t.Setenv("TMP", lockTmp)
	t.Setenv("TEMP", lockTmp)
	checkout := t.TempDir()
	callerDir := t.TempDir()
	t.Chdir(callerDir)
	command, pattern := "mkdir marker", "exact:mkdir marker"
	if runtime.GOOS == "windows" {
		command, pattern = "cmd /c mkdir marker", "exact:cmd /c mkdir marker"
	}
	perms := &recordingPermissionService{Broker: pubsub.NewBroker[permission.PermissionRequest](), allow: true}
	manager := shellbg.NewBackgroundShellManager()
	tool := NewBashTool(perms, callerDir, &config.Attribution{TrailerStyle: config.TrailerStyleNone}, "test-model", nil, manager)
	ctx := context.WithValue(context.Background(), SessionIDContextKey, "lockwrap-checkout-session")
	lockwrap.SetLockWrapPatterns([]string{pattern})
	t.Cleanup(func() { lockwrap.SetLockWrapPatterns(nil) })

	runBashTool(t, tool, ctx, BashParams{Command: command, WorkingDir: checkout})
	require.Equal(t, checkout, perms.capturedPath, "permission request must carry the requested checkout")
	// mkdir creates a directory, so directory assertions (NoFileExists would
	// pass on an existing directory and FileExists would fail on one).
	require.NoDirExists(t, filepath.Join(callerDir, "marker"), "locked command must not write in the caller directory")
	require.DirExists(t, filepath.Join(checkout, "marker"), "locked command must write in the requested checkout")

	lockwrap.SetLockWrapPatterns(nil)
	require.NoError(t, os.Remove(filepath.Join(checkout, "marker")))
	runBashTool(t, tool, ctx, BashParams{Command: command, WorkingDir: checkout})
	require.NoDirExists(t, filepath.Join(callerDir, "marker"), "unwrapped command must not write in the caller directory")
	require.DirExists(t, filepath.Join(checkout, "marker"), "unwrapped command must write in the requested checkout")
}

func TestBashToolHeredocStdinDeliveredForegroundAndBackground(t *testing.T) {
	if _, err := exec.LookPath("python"); err != nil {
		t.Skip("python not installed")
	}
	workingDir := t.TempDir()
	tool := newBashToolForTest(workingDir)
	command := "python - <<'EOF'\nprint(\"HEREDOC:script-ran\")\nEOF\n"
	const marker = "HEREDOC:script-ran"

	fgCtx, fgCancel := context.WithTimeout(context.WithValue(context.Background(), SessionIDContextKey, "heredoc-session"), 20*time.Second)
	defer fgCancel()
	resp := runBashTool(t, tool, fgCtx, BashParams{
		Description:         "heredoc foreground",
		Command:             command,
		RunInBackground:     false,
		AutoBackgroundAfter: 30,
	})
	require.NoError(t, fgCtx.Err(), "foreground heredoc command did not return before 20s timeout")
	require.False(t, resp.IsError, "foreground response error: %s", resp.Content)
	require.Contains(t, resp.Content, marker, "foreground heredoc script did not run")

	bgCtx, bgCancel := context.WithTimeout(context.WithValue(context.Background(), SessionIDContextKey, "heredoc-session"), 20*time.Second)
	defer bgCancel()
	bgResp := runBashTool(t, tool, bgCtx, BashParams{
		Description:     "heredoc background",
		Command:         command,
		RunInBackground: true,
	})
	require.False(t, bgResp.IsError, "background response error: %s", bgResp.Content)

	var meta BashResponseMetadata
	require.NoError(t, json.Unmarshal([]byte(bgResp.Metadata), &meta))
	shellID := meta.ShellID
	if firstLine, _, _ := strings.Cut(bgResp.Content, "\n"); strings.HasPrefix(firstLine, "Background shell started with ID: ") {
		shellID = strings.TrimSpace(strings.TrimPrefix(firstLine, "Background shell started with ID: "))
	}
	if shellID == "" {
		// The background path waits up to 1s for fast failures; a fast
		// successful command returns its output directly.
		require.Contains(t, bgResp.Content, marker, "background heredoc script did not run")
		return
	}

	bgShell, ok := testBackgroundManager.Get(shellID)
	require.True(t, ok, "background shell %q not found in manager", shellID)
	t.Cleanup(func() {
		killCtx, killCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer killCancel()
		_ = testBackgroundManager.Kill(killCtx, shellID)
	})
	require.Eventually(t, func() bool {
		stdout, _, done, _ := bgShell.GetOutput()
		return done && strings.Contains(stdout, marker)
	}, 20*time.Second, 20*time.Millisecond,
		"background heredoc command did not finish with marker within 20s")
}

func bashSilentJobCommand(t *testing.T) (command, needle string) {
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

func TestBashToolBackgroundJobLimitsTerminateSilentJob(t *testing.T) {
	command, needle := bashSilentJobCommand(t)
	for _, tc := range []struct {
		name       string
		wall, idle time.Duration
		want       string
	}{
		// The explicit background branch waits up to 1s for fast failures,
		// so the wall limit must exceed that window to return as background.
		{name: "wall", wall: 1500 * time.Millisecond, want: "wall-clock timeout"},
		{name: "idle", idle: time.Second, want: "no output and no CPU"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manager := shellbg.NewBackgroundShellManager()
			t.Cleanup(func() { manager.Close(context.Background()) })
			tool := NewBashTool(&mockBashPermissionService{}, t.TempDir(), &config.Attribution{TrailerStyle: config.TrailerStyleNone}, "test-model", nil, manager)
			ctx := context.WithValue(context.Background(), SessionIDContextKey, "job-limits-session")
			ctx = WithBackgroundJobLimits(ctx, tc.wall, tc.idle)
			resp := runBashTool(t, tool, ctx, BashParams{Description: "silent job", RunInBackground: true, Command: command})
			require.False(t, resp.IsError, "background response error: %s", resp.Content)
			require.Contains(t, resp.Content, "Background shell started")
			var meta BashResponseMetadata
			require.NoError(t, json.Unmarshal([]byte(resp.Metadata), &meta))
			bgShell, ok := manager.Get(meta.ShellID)
			require.True(t, ok, "background shell %q not found in manager", meta.ShellID)
			require.Eventually(t, bgShell.IsDone, 10*time.Second, 20*time.Millisecond,
				"watchdog did not terminate the silent job")
			_, stderr, done, execErr := bgShell.GetOutput()
			require.True(t, done)
			require.Error(t, execErr)
			require.Contains(t, stderr, tc.want)
			require.Contains(t, stderr, "ran")
			require.Contains(t, stderr, needle)
		})
	}
}
