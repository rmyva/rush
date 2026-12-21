package tools

import (
	"bytes"
	"cmp"
	"context"
	_ "embed"
	"errors"
	"fmt"
	"html/template"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/safety/agentguard"
	"github.com/PHPCraftdream/rush/internal/agent/safety/lockwrap"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/agent/tools/toolcore"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/fs/fsext"
	stopctl "github.com/PHPCraftdream/rush/internal/kit/fs/stopcontrol"
	"github.com/PHPCraftdream/rush/internal/kit/sys/shell"
	"github.com/PHPCraftdream/rush/internal/kit/sys/shell/shellbg"
	"github.com/PHPCraftdream/rush/internal/kit/text/stringext"
	"mvdan.cc/sh/v3/interp"
)

type BashParams struct {
	Description         string `json:"description" description:"A brief description of what the command does, try to keep it under 30 characters or so"`
	Command             string `json:"command" description:"The command to execute"`
	WorkingDir          string `json:"working_dir,omitempty" description:"The working directory to execute the command in (defaults to current directory)"`
	RunInBackground     bool   `json:"run_in_background,omitempty" description:"Set to true (boolean) to run this command in the background. The completion notice includes the output; use batch_output to read more later."`
	AutoBackgroundAfter int    `json:"auto_background_after,omitempty" description:"Seconds to wait before automatically moving the command to a background job (default: 60)"`
	// Timeout is an optional explicit deadline for this call (#1037). See
	// TimeoutParams's doc for the shape; parsed generically by
	// internal/agent's parseTimeoutParam, not read from this struct at
	// runtime.
	Timeout *TimeoutParams `json:"timeout,omitempty" description:"Optional explicit deadline: {\"seconds\": N, \"kind\": \"wake_only\"|\"terminate_and_wake\"}. \"wake_only\" lets the work keep running and just notifies you it's taking a while; \"terminate_and_wake\" stops it and reports partial output. No default -- set it only when you actually want a deadline. A bare number of seconds is also accepted and means {\"seconds\": N, \"kind\": \"wake_only\"}."`
}

type BashPermissionsParams struct {
	Description         string         `json:"description"`
	Command             string         `json:"command"`
	WorkingDir          string         `json:"working_dir"`
	RunInBackground     bool           `json:"run_in_background"`
	AutoBackgroundAfter int            `json:"auto_background_after"`
	Timeout             *TimeoutParams `json:"timeout"`
}

func (p BashPermissionsParams) RunAllowlistCommand() string {
	return p.Command
}

type BashResponseMetadata struct {
	StartTime        int64  `json:"start_time"`
	EndTime          int64  `json:"end_time"`
	Output           string `json:"output"`
	Description      string `json:"description"`
	WorkingDirectory string `json:"working_directory"`
	Background       bool   `json:"background,omitempty"`
	ShellID          string `json:"shell_id,omitempty"`
}

const (
	BashToolName = "bash"

	DefaultAutoBackgroundAfter = 60 // Commands taking longer automatically become background jobs
	MaxOutputLength            = 30000
	BashNoOutput               = "no output"

	// killConfirmationTimeout bounds how long the ctx-cancellation branch
	// below waits for BackgroundShellManager.Kill to confirm the shell
	// actually stopped (its underlying process tree torn down) before this
	// call gives up and returns anyway. Deliberately generous relative to
	// how long a taskkill /F /T (Windows) or process-group SIGKILL (Unix)
	// normally takes (well under a second in practice) — this exists to
	// bound the wait, not to be tight.
	killConfirmationTimeout = 5 * time.Second
)

//go:embed bash.md.tpl
var bashDescriptionTmpl []byte

var bashDescriptionTpl = template.Must(
	template.New("bashDescription").
		Parse(string(bashDescriptionTmpl)),
)

type bashDescriptionData struct {
	BannedCommands  string
	MaxOutputLength int
	Attribution     config.Attribution
	ModelID         string
	RgAvailable     bool
}

func bashDescription(attribution *config.Attribution, modelID string) string {
	bannedCommandsStr := strings.Join(shell.BannedCommands(), ", ")
	var out bytes.Buffer
	if err := bashDescriptionTpl.Execute(&out, bashDescriptionData{
		BannedCommands:  bannedCommandsStr,
		MaxOutputLength: MaxOutputLength,
		Attribution:     *attribution,
		ModelID:         modelID,
		RgAvailable:     toolcore.GetRg() != "",
	}); err != nil {
		// this should never happen.
		panic("failed to execute bash description template: " + err.Error())
	}
	return out.String()
}

func blockFuncs() []shell.BlockFunc {
	return append(shell.CanonicalBlockFuncs(), agentguard.CommandBlockFunc())
}

func NewBashTool(permissions permission.Service, workingDir string, attribution *config.Attribution, modelID string, onBackgroundComplete func(sessionID string, sh *shellbg.BackgroundShell), managers ...*shellbg.BackgroundShellManager) fantasy.AgentTool {
	var bgManager *shellbg.BackgroundShellManager
	if len(managers) > 0 && managers[0] != nil {
		bgManager = managers[0]
	} else {
		bgManager = shellbg.NewBackgroundShellManager()
	}
	return fantasy.NewAgentTool(
		BashToolName,
		string(bashDescription(attribution, modelID)),
		func(ctx context.Context, params BashParams, call fantasy.ToolCall) (fantasy.ToolResponse, error) {
			if params.Command == "" {
				return fantasy.NewTextErrorResponse("missing command"), nil
			}
			if checker := stopctl.CheckerFrom(ctx); checker != nil {
				if stopped, ok := checker.Check(); ok {
					return fantasy.ToolResponse{}, &stopctl.ErrStopped{Stop: stopped}
				}
			}
			if guardErr := agentguard.CheckCommandPolicy(params.Command); guardErr != nil {
				return fantasy.NewTextErrorResponse(guardErr.Error()), nil
			}

			// Fork patch: batch 16 — refuse invocations of other AI agent
			// CLIs (claude, codex, gemini, opencode, aider, rush itself, …).
			// Architectural rule: an agent inside rush should EXECUTE work,
			// not re-delegate to yet another agent. Recursive nesting was
			// silently burning wall time and tokens for no useful output.
			// See internal/agent/agentguard for the denylist + tokenisation.
			//
			// Window safety (start / Start-Process / Start-Job on Windows)
			// used to be wired ONLY into the cliprovider MCP Bash tool, not
			// here — the same model request popped a visible window or not
			// depending on which surface routed it. CheckAll runs both
			// guards for every surface, before the permission request and
			// before any shell starts, so a refusal costs neither a prompt
			// nor a process.
			if guardErr := agentguard.CheckAll(params.Command); guardErr != nil {
				return fantasy.NewTextErrorResponse(guardErr.Error()), nil
			}
			if shell.CommandBlocked(params.Command) {
				return fantasy.NewTextErrorResponse("command is not allowed for security reasons"), nil
			}

			// Determine working directory
			execWorkingDir := cmp.Or(params.WorkingDir, workingDir)

			// Fork patch (A17): in a run rooted in a linked git worktree the
			// orchestrator owns commits — the agent must not mutate shared
			// git state (the incident: an agent's revert-check ran
			// `git checkout -- <file>` on shared state). Main-checkout runs
			// keep today's behavior; read-only git passes everywhere.
			if agentguard.IsLinkedWorktree(execWorkingDir) {
				if gitErr := agentguard.CheckGitWrites(params.Command); gitErr != nil {
					return fantasy.NewTextErrorResponse(gitErr.Error()), nil
				}
			}

			isSafeReadOnly := toolcore.IsSafeReadOnlyCommand(params.Command)

			sessionID := toolcore.GetSessionFromContext(ctx)
			if sessionID == "" {
				return fantasy.ToolResponse{}, fmt.Errorf("session ID is required for executing shell command")
			}
			permissionRequest := permission.CreatePermissionRequest{
				SessionID:   sessionID,
				Path:        execWorkingDir,
				ToolCallID:  call.ID,
				ToolName:    BashToolName,
				Action:      "execute",
				Description: fmt.Sprintf("Execute command: %s", params.Command),
				Params:      BashPermissionsParams(params),
			}
			if authorizer, ok := permissions.(permission.RestrictedRunContextAuthorizer); ok {
				restricted, allowed := authorizer.AuthorizeRestrictedRunContext(ctx, permissionRequest)
				if restricted && !allowed {
					return toolcore.NewPermissionDeniedResponse(), nil
				}
			} else if authorizer, ok := permissions.(permission.RestrictedRunAuthorizer); ok {
				restricted, allowed := authorizer.AuthorizeRestrictedRun(permissionRequest)
				if restricted && !allowed {
					return toolcore.NewPermissionDeniedResponse(), nil
				}
			}
			if !isSafeReadOnly {
				if checker := stopctl.CheckerFrom(ctx); checker != nil {
					if stopped, ok := checker.Check(); ok {
						return fantasy.ToolResponse{}, &stopctl.ErrStopped{Stop: stopped}
					}
				}
				p, err := permissions.Request(ctx, permissionRequest)
				if err != nil {
					return fantasy.ToolResponse{}, err
				}
				if !p {
					return toolcore.NewPermissionDeniedResponse(), nil
				}
			}

			// Machine-lock matching foreground commands before the detached-shell
			// path; retained and explicitly background jobs remain unwrapped.
			if !params.RunInBackground {
				if _, retained := ctx.Value(shellLeafKey{}).(ShellLeaf); !retained {
					if wrap, lockName := lockwrap.Decision(lockwrap.CurrentLockWrapPatterns(), params.Command, false, false); wrap {
						argv, ok := shell.ParseSimpleCommand(params.Command)
						if !ok {
							return fantasy.NewTextErrorResponse("machine lock requires a simple literal command"), nil
						}
						fmt.Fprintf(os.Stderr, "wrapped by machine lock %s\n", lockName)
						startTime := time.Now()
						stdout, stderr, exitCode, execErr := lockwrap.RunLockedCommand(ctx, lockName, params.Command, execWorkingDir, argv)
						if execErr != nil {
							return fantasy.ToolResponse{}, fmt.Errorf("machine lock %s failed: %w", lockName, execErr)
						}
						if exitCode != 0 {
							execErr = interp.ExitStatus(exitCode)
						}
						return bashForegroundResponse(startTime, "locked", execWorkingDir, params, stdout, stderr, execErr)
					}
				}
			}

			if spawn := commandSpawnFromContext(ctx); spawn != nil {
				return spawn(ctx, BashToolName, []string{params.Command})
			}
			if testCommandSpawn != nil {
				return testCommandSpawn(ctx, BashToolName, []string{params.Command})
			}
			if leaf, ok := ctx.Value(shellLeafKey{}).(ShellLeaf); ok {
				params.RunInBackground = false
				return runBashLeaf(ctx, leaf, bgManager, sessionID, execWorkingDir, params)
			}

			// If explicitly requested as background, start immediately with detached context
			if params.RunInBackground {
				if checker := stopctl.CheckerFrom(ctx); checker != nil {
					if stopped, ok := checker.Check(); ok {
						return fantasy.ToolResponse{}, &stopctl.ErrStopped{Stop: stopped}
					}
				}
				startTime := time.Now()
				bgManager.Cleanup()
				// Use background context so it continues after tool returns
				bgShell, err := startBashShell(ctx, bgManager, sessionID, execWorkingDir, params)
				if err != nil {
					// Start's only failure mode today is the MaxBackgroundJobs
					// cap (internal/shell/background.go). That cap is session
					// state the model can act on — slots free themselves as
					// jobs finish, and batch_stop frees them on demand — so the
					// refusal is not invariant to a retry and must reach the
					// model as a tool result rather than end the run.
					return fantasy.NewTextErrorResponse(fmt.Sprintf("error starting background shell: %s", err)), nil
				}

				// Wait up to a second for fast failures (blocked commands,
				// syntax errors, fast commands generally) instead of a fixed
				// sleep: a command that finishes in 50ms must not cost a
				// full second (A14).
				waitCtx, cancelWait := context.WithTimeout(ctx, time.Second)
				bgShell.WaitContext(waitCtx)
				cancelWait()
				stdout, stderr, done, execErr := bgShell.GetOutput()

				if done {
					// Command failed or completed very quickly
					bgManager.RemoveOwned(sessionID, bgShell.ID)

					interrupted := shell.IsInterrupt(execErr)
					exitCode := shell.ExitCode(execErr)
					if exitCode == 0 && !interrupted && execErr != nil {
						return fantasy.ToolResponse{}, fmt.Errorf("[Job %s] error executing command: %w", bgShell.ID, execErr)
					}

					stdout = formatOutput(stdout, stderr, execErr)
					if isSecurityBlockError(execErr) {
						return fantasy.NewTextErrorResponse(stdout), nil
					}

					metadata := BashResponseMetadata{
						StartTime:        startTime.UnixMilli(),
						EndTime:          time.Now().UnixMilli(),
						Output:           stdout,
						Description:      params.Description,
						Background:       params.RunInBackground,
						WorkingDirectory: bgShell.WorkingDir,
					}
					if stdout == "" {
						return fantasy.WithResponseMetadata(fantasy.NewTextResponse(BashNoOutput), metadata), nil
					}
					stdout += fmt.Sprintf("\n\n<cwd>%s</cwd>", normalizeWorkingDir(bgShell.WorkingDir))
					return fantasy.WithResponseMetadata(fantasy.NewTextResponse(stdout), metadata), nil
				}

				// Still running after fast-failure check - return as background job
				if onBackgroundComplete != nil && !suppressBackgroundCallback(ctx) {
					sh := bgShell
					sid := sessionID
					sh.OnDone(func() { onBackgroundComplete(sid, sh) })
				}
				metadata := BashResponseMetadata{
					StartTime:        startTime.UnixMilli(),
					EndTime:          time.Now().UnixMilli(),
					Description:      params.Description,
					WorkingDirectory: bgShell.WorkingDir,
					Background:       true,
					ShellID:          bgShell.ID,
				}
				response := fmt.Sprintf("Background shell started with ID: %s\n\nUse batch_output (root_id/node_id from await_tasks) to view output or batch_stop to terminate.", bgShell.ID)
				return fantasy.WithResponseMetadata(fantasy.NewTextResponse(response), metadata), nil
			}

			// Start synchronous execution with auto-background support
			startTime := time.Now()

			// Start with detached context so it can survive if moved to background
			if checker := stopctl.CheckerFrom(ctx); checker != nil {
				if stopped, ok := checker.Check(); ok {
					return fantasy.ToolResponse{}, &stopctl.ErrStopped{Stop: stopped}
				}
			}
			bgManager.Cleanup()
			bgShell, err := startBashShell(ctx, bgManager, sessionID, execWorkingDir, params)
			if err != nil {
				// Same MaxBackgroundJobs cap as the explicit-background
				// branch above, here hit by a plain foreground command: the
				// model can free slots with batch_stop or wait for jobs to
				// finish, so this must be a model-visible tool result, not
				// a fatal error that kills the run over an ordinary `ls`.
				return fantasy.NewTextErrorResponse(fmt.Sprintf("error starting shell: %s", err)), nil
			}

			// Wait for either completion, auto-background threshold, or context cancellation
			ticker := time.NewTicker(100 * time.Millisecond)
			defer ticker.Stop()

			autoBackgroundAfter := cmp.Or(params.AutoBackgroundAfter, DefaultAutoBackgroundAfter)
			autoBackgroundThreshold := time.Duration(autoBackgroundAfter) * time.Second
			timeout := time.After(autoBackgroundThreshold)

			var stdout, stderr string
			var done bool
			var execErr error

		waitLoop:
			for {
				select {
				case <-ticker.C:
					stdout, stderr, done, execErr = bgShell.GetOutput()
					if done {
						break waitLoop
					}
				case <-timeout:
					stdout, stderr, done, execErr = bgShell.GetOutput()
					break waitLoop
				case <-ctx.Done():
					// Incoming context was cancelled before we moved to
					// background — kill the shell and return error.
					//
					// BackgroundShellManager.Kill(waitCtx, id) cancels the
					// shell's own context (triggering the process-group
					// tree-kill in processGroupExecHandler, see
					// exec_windows.go/exec_unix.go) and then blocks on
					// <-shell.done OR <-waitCtx.Done(), whichever fires
					// first, to give the caller a chance to actually
					// CONFIRM the underlying process tree is gone before
					// returning. Passing the ALREADY-cancelled `ctx` here
					// (the tool call's own context, which is why we're in
					// this branch at all) would make that select's second
					// case fire instantly — Kill returns immediately after
					// only firing shell.cancel(), racing ahead of the
					// asynchronous OS-level kill (context.AfterFunc's
					// callback, which runs in its own goroutine) instead of
					// waiting for it. Live-tested consequence: the
					// underlying bash.exe/subprocess tree could be
					// observed still running MINUTES after this tool call
					// had already returned control to the agent — an
					// escalating leak across repeated tool-call
					// cancellations (e.g. every retry of a delegated
					// sub-agent whose tool call gets watchdog-cancelled)
					// that degrades the whole machine over time. Using a
					// fresh, bounded context here instead lets Kill
					// actually wait (up to killConfirmationTimeout) for
					// shell.done to close.
					killCtx, killCancel := context.WithTimeout(context.Background(), killConfirmationTimeout)
					_ = bgManager.KillOwned(killCtx, sessionID, bgShell.ID)
					killCancel()
					return fantasy.ToolResponse{}, ctx.Err()
				}
			}

			if done {
				// Command completed within threshold - return synchronously
				// Remove from background manager since we're returning directly
				// Don't call Kill() as it cancels the context and corrupts the exit code
				bgManager.RemoveOwned(sessionID, bgShell.ID)

				return bashForegroundResponse(startTime, bgShell.ID, bgShell.WorkingDir, params, stdout, stderr, execErr)
			}

			// Still running - keep as background job
			if onBackgroundComplete != nil && !suppressBackgroundCallback(ctx) {
				sh := bgShell
				sid := sessionID
				sh.OnDone(func() { onBackgroundComplete(sid, sh) })
			}
			metadata := BashResponseMetadata{
				StartTime:        startTime.UnixMilli(),
				EndTime:          time.Now().UnixMilli(),
				Description:      params.Description,
				WorkingDirectory: bgShell.WorkingDir,
				Background:       true,
				ShellID:          bgShell.ID,
			}
			response := fmt.Sprintf("Command is taking longer than expected and has been moved to background.\n\nBackground shell ID: %s\n\nUse batch_output (root_id/node_id from await_tasks) to view output or batch_stop to terminate.", bgShell.ID)
			return fantasy.WithResponseMetadata(fantasy.NewTextResponse(response), metadata), nil
		},
	)
}

// startBashShell is the legacy detached launch, after guards and permission.
func startBashShell(ctx context.Context, manager *shellbg.BackgroundShellManager, sessionID, workingDir string, params BashParams) (*shellbg.BackgroundShell, error) {
	return manager.StartOwned(applyBackgroundJobLimits(context.WithoutCancel(ctx)), sessionID, workingDir, blockFuncs(), params.Command, params.Description)
}

// startRetainedBashShell is an inert lifetime seam for a future policy-approved
// caller. It does not perform policy checks or activate batch ingress. The
// caller must use the same guards and permission boundary as NewBashTool.
func startRetainedBashShell(ctx context.Context, manager *shellbg.BackgroundShellManager, sessionID, workingDir string, params BashParams) (*shellbg.BackgroundExecution, error) {
	return manager.StartRetainedOwned(applyBackgroundJobLimits(ctx), sessionID, workingDir, blockFuncs(), params.Command, params.Description)
}

func isSecurityBlockError(err error) bool {
	return err != nil && (strings.Contains(err.Error(), "command is not allowed for security reasons") || strings.Contains(err.Error(), "the command is denied by the CI-only policy (RUSH_DENY_EXEC)"))
}

// formatOutput formats the output of a completed command with error handling
func formatOutput(stdout, stderr string, execErr error) string {
	interrupted := shell.IsInterrupt(execErr)
	exitCode := shell.ExitCode(execErr)

	stdout = truncateOutput(stdout)
	stderr = truncateOutput(stderr)

	errorMessage := stderr
	if errorMessage == "" && execErr != nil {
		errorMessage = execErr.Error()
	}

	if interrupted {
		if errorMessage != "" {
			errorMessage += "\n"
		}
		errorMessage += "Command was aborted before completion"
	} else if exitCode != 0 {
		if errorMessage != "" {
			errorMessage += "\n"
		}
		errorMessage += fmt.Sprintf("Exit code %d", exitCode)
	}

	hasBothOutputs := stdout != "" && stderr != ""

	if hasBothOutputs {
		stdout += "\n"
	}

	if errorMessage != "" {
		stdout += "\n" + errorMessage
	}

	return stdout
}

func TruncateOutput(content string) string {
	if len(content) <= MaxOutputLength {
		return content
	}

	halfLength := MaxOutputLength / 2
	start, startPos := stringext.TruncateAt(content, halfLength)
	end, endStartPos := stringext.TruncateEndAt(content, halfLength)

	truncatedLinesCount := countLines(content[startPos:endStartPos])
	return formatTruncatedOutput(start, end, truncatedLinesCount)
}

func truncateOutput(content string) string {
	return TruncateOutput(content)
}

func countLines(s string) int {
	if s == "" {
		return 0
	}
	return len(strings.Split(s, "\n"))
}

func normalizeWorkingDir(path string) string {
	if runtime.GOOS == "windows" {
		path = strings.ReplaceAll(path, fsext.WindowsWorkingDirDrive(), "")
	}
	return filepath.ToSlash(path)
}

type suppressBackgroundCallbackKey struct{}

// WithoutBackgroundCallback delegates completion delivery to the caller.
func WithoutBackgroundCallback(ctx context.Context) context.Context {
	return context.WithValue(ctx, suppressBackgroundCallbackKey{}, true)
}

func suppressBackgroundCallback(ctx context.Context) bool {
	return ctx.Value(suppressBackgroundCallbackKey{}) == true
}

type shellLeafKey struct{}

// ShellLeaf selects retained synchronous execution through the ordinary Bash
// policy boundary. OnStart transfers the handle to its caller before waiting;
// the caller owns disposal after Run and real Done. It must not block or panic.
type ShellLeaf struct {
	OnStart func(*shellbg.BackgroundExecution)
}

// WithShellLeaf marks a policy-leaf Run, not a raw launch or policy bypass.
func WithShellLeaf(ctx context.Context, leaf ShellLeaf) context.Context {
	return context.WithValue(ctx, shellLeafKey{}, leaf)
}

// BackgroundJobLimits are the resolved per-call wall/idle defaults for a
// background bash/run_command job (0 = explicitly off).
type BackgroundJobLimits struct {
	WallTimeout time.Duration
	IdleQuiet   time.Duration
}

type backgroundJobLimitsKey struct{}

// WithBackgroundJobLimits attaches per-call background job wall/idle limits.
func WithBackgroundJobLimits(ctx context.Context, wall, idle time.Duration) context.Context {
	return context.WithValue(ctx, backgroundJobLimitsKey{}, BackgroundJobLimits{WallTimeout: wall, IdleQuiet: idle})
}

// BackgroundJobLimitsFrom returns the limits attached to ctx, if any.
func BackgroundJobLimitsFrom(ctx context.Context) (BackgroundJobLimits, bool) {
	l, ok := ctx.Value(backgroundJobLimitsKey{}).(BackgroundJobLimits)
	return l, ok
}

type backgroundJobOutputKey struct{}

// WithBackgroundJobOutput installs a callback invoked on captured non-empty
// output bytes for a retained leaf (used by run_command's argv capture).
func WithBackgroundJobOutput(ctx context.Context, fn func(time.Time)) context.Context {
	return context.WithValue(ctx, backgroundJobOutputKey{}, fn)
}

// BackgroundJobOutputFrom returns the output callback attached to ctx, if any.
func BackgroundJobOutputFrom(ctx context.Context) func(time.Time) {
	fn, _ := ctx.Value(backgroundJobOutputKey{}).(func(time.Time))
	return fn
}

func applyBackgroundJobLimits(ctx context.Context) context.Context {
	if l, ok := BackgroundJobLimitsFrom(ctx); ok {
		ctx = shellbg.WithJobWallTimeout(ctx, l.WallTimeout)
		ctx = shellbg.WithJobIdleQuietPeriod(ctx, l.IdleQuiet)
	}
	return ctx
}

func runBashLeaf(ctx context.Context, leaf ShellLeaf, manager *shellbg.BackgroundShellManager, sessionID, workingDir string, params BashParams) (fantasy.ToolResponse, error) {
	if err := ctx.Err(); err != nil {
		return fantasy.ToolResponse{}, err
	}
	start := time.Now()
	processCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	execution, err := startRetainedBashShell(processCtx, manager, sessionID, workingDir, params)
	if err != nil {
		return fantasy.NewTextErrorResponse(fmt.Sprintf("error starting shell: %s", err)), nil
	}
	if leaf.OnStart != nil {
		leaf.OnStart(execution)
	} else {
		defer execution.Dispose(context.Background())
	}
	var stopErr error
	select {
	case <-execution.Done():
	case <-ctx.Done():
		controlCtx, controlCancel := context.WithTimeout(context.Background(), killConfirmationTimeout)
		stopErr = execution.Stop(controlCtx)
		controlCancel()
		// A control timeout/error never proves termination or permits early return.
		<-execution.Done()
	}
	stdout, stderr, _, execErr := execution.GetOutput()
	_ = manager.RemoveOwned(sessionID, execution.ID())
	response, renderErr := bashForegroundResponse(start, execution.ID(), workingDir, params, stdout, stderr, execErr)
	if ctx.Err() != nil {
		return response, errors.Join(ctx.Err(), stopErr, renderErr)
	}
	return response, renderErr
}

func bashForegroundResponse(start time.Time, id, workingDir string, params BashParams, stdout, stderr string, execErr error) (fantasy.ToolResponse, error) {
	interrupted := shell.IsInterrupt(execErr)
	exitCode := shell.ExitCode(execErr)
	if exitCode == 0 && !interrupted && execErr != nil {
		return fantasy.ToolResponse{}, fmt.Errorf("[Job %s] error executing command: %w", id, execErr)
	}
	stdout = formatOutput(stdout, stderr, execErr)
	if isSecurityBlockError(execErr) {
		return fantasy.NewTextErrorResponse(stdout), nil
	}
	metadata := BashResponseMetadata{
		StartTime: start.UnixMilli(), EndTime: time.Now().UnixMilli(), Output: stdout,
		Description: params.Description, Background: params.RunInBackground, WorkingDirectory: workingDir,
	}
	if stdout == "" {
		return fantasy.WithResponseMetadata(fantasy.NewTextResponse(BashNoOutput), metadata), nil
	}
	stdout += fmt.Sprintf("\n\n<cwd>%s</cwd>", normalizeWorkingDir(workingDir))
	return fantasy.WithResponseMetadata(fantasy.NewTextResponse(stdout), metadata), nil
}

type commandSpawnProbeKey struct{}

// WithCommandSpawnProbe installs a test-only spawn substitute in a context.
// Production callers should not use this; absent the value, execution is unchanged.
func WithCommandSpawnProbe(ctx context.Context, spawn func(context.Context, string, []string) (fantasy.ToolResponse, error)) context.Context {
	return context.WithValue(ctx, commandSpawnProbeKey{}, spawn)
}

func commandSpawnFromContext(ctx context.Context) func(context.Context, string, []string) (fantasy.ToolResponse, error) {
	spawn, _ := ctx.Value(commandSpawnProbeKey{}).(func(context.Context, string, []string) (fantasy.ToolResponse, error))
	return spawn
}

// testCommandSpawn is a test-only seam at the post-guard, post-permission
// execution boundary. Production leaves it nil and follows normal spawning.
var testCommandSpawn func(context.Context, string, []string) (fantasy.ToolResponse, error)
