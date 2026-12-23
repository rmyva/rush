package toolwrap

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"
	"unicode/utf8"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/agent/tools/hooks"
	stopctl "github.com/PHPCraftdream/rush/internal/kit/fs/stopcontrol"
	"github.com/PHPCraftdream/rush/internal/session/service/routed"
	"github.com/tidwall/sjson"
)

// ErrStopped and checker APIs are aliases to the lower-level stopcontrol package.
type (
	ErrStopped  = stopctl.ErrStopped
	StopChecker = stopctl.Checker
)

func FormatStop(s stopctl.Stop) string { return stopctl.Format(s) }
func WithStopChecker(ctx context.Context, checker *StopChecker) context.Context {
	return stopctl.WithChecker(ctx, checker)
}
func StopCheckerFrom(ctx context.Context) *StopChecker { return stopctl.CheckerFrom(ctx) }

func WithStopGate(list []fantasy.AgentTool, checker *StopChecker, grace time.Duration) []fantasy.AgentTool {
	out := make([]fantasy.AgentTool, len(list))
	for i, inner := range list {
		out[i] = stopGatedTool{inner: inner, checker: checker, grace: grace}
	}
	return out
}

type stopGatedTool struct {
	inner   fantasy.AgentTool
	checker *StopChecker
	grace   time.Duration
}

func (t stopGatedTool) Info() fantasy.ToolInfo                   { return t.inner.Info() }
func (t stopGatedTool) ProviderOptions() fantasy.ProviderOptions { return t.inner.ProviderOptions() }

func (t stopGatedTool) SetProviderOptions(p fantasy.ProviderOptions) { t.inner.SetProviderOptions(p) }

func (t stopGatedTool) RestrictedRunAction() string {
	p, ok := t.inner.(interface{ RestrictedRunAction() string })
	if ok {
		return p.RestrictedRunAction()
	}
	return ""
}

func (t stopGatedTool) Run(ctx context.Context, call fantasy.ToolCall) (fantasy.ToolResponse, error) {
	if s, active := t.checker.Check(); active {
		return fantasy.ToolResponse{}, &ErrStopped{Stop: s}
	}
	child, cancel := context.WithCancel(ctx)
	defer cancel()
	done, stopped := make(chan struct{}), make(chan error, 1)
	go func() {
		defer close(done)
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-child.Done():
				return
			case <-ticker.C:
				if s, active := t.checker.Check(); active {
					select {
					case stopped <- &ErrStopped{Stop: s}:
					default:
					}
					timer := time.NewTimer(t.grace)
					defer timer.Stop()
					select {
					case <-child.Done():
						return
					case <-timer.C:
						cancel()
						return
					}
				}
			}
		}
	}()
	response, err := t.inner.Run(child, call)
	cancel()
	<-done
	select {
	case stopErr := <-stopped:
		return fantasy.ToolResponse{}, stopErr
	default:
	}
	return response, err
}

// Every tool failure reaches the log, whichever way it fails.
//
// Before this wrapper existed, none of them did. A run died 42 seconds into
// a 75k-character prompt because a todos item carried an unusable status,
// and the whole failure window in rush.log contained no ERROR record at
// all — the only carriers were the process's stderr and the JSON envelope,
// and both are overwritten when the same session id is run again. Diagnosing
// it meant reading the source.
//
// The wrapper is deliberately unconditional, unlike wrapToolsWithHooks,
// which returns the slice untouched when no hook runner is configured or
// when the caller is a sub-agent. Those are exactly the cases the incident
// above fell into, so hooking the logging onto that wrapper would have left
// the original blind spot in place.
//
// It is applied inside NewSessionAgent and SetTools — the only two doors
// tools have into a sessionAgent — rather than at each place a tool slice
// is assembled. That distinction is not cosmetic: it was first applied at
// the buildTools call site, which left agentic_fetch's own six tools
// (assembled in agentic_fetch_tool.go, never passed through buildTools)
// silently uncovered, so a fatal error inside a nested fetch logged as
// tool=agentic_fetch and named neither the failing tool nor its message.
// Wrapping at the door means a slice assembled somewhere new cannot miss
// it by omission.
//
// It sits OUTSIDE the hook wrapper, so a tool call a hook refuses is logged
// too: from an operator's point of view "the hook blocked it" and "the tool
// rejected it" are the same question — why did this call not do anything.
type loggedTool struct {
	inner fantasy.AgentTool
}

func newLoggedTool(inner fantasy.AgentTool) *loggedTool {
	return &loggedTool{inner: inner}
}

// wrapToolsWithErrorLogging wraps every tool so its failures are logged.
// Nothing gates it — no runner, no sub-agent, no configuration.
//
// Wrapping an already-wrapped tool is a no-op rather than a second layer:
// the function is called from both doors into a sessionAgent, and a caller
// that hands the same slice to both (or wraps defensively before calling)
// would otherwise write every failure to the log twice.
func wrapToolsWithErrorLogging(list []fantasy.AgentTool) []fantasy.AgentTool {
	out := make([]fantasy.AgentTool, len(list))
	for i, tool := range list {
		if _, already := tool.(*loggedTool); already {
			out[i] = tool
			continue
		}
		out[i] = newLoggedTool(tool)
	}
	return out
}

// maxLoggedContentRunes bounds the tool-error body written to the log.
//
// Only the recoverable side is truncated, and the asymmetry is the point.
// An error RESPONSE is something the model is expected to produce
// repeatedly — it can retry a malformed call in a loop — and the bodies are
// not bounded anywhere: sourcegraph's JSON error quotes the offending byte
// range of the remote reply, fetch and download embed server responses,
// bash embeds the command line. Left whole, a retry loop appends multi-KB
// records carrying remote payload fragments to rush.log. A returned ERROR
// ends the run, so it is written at most once per run and stays whole:
// that one record is the only account of why the run stopped.
//
// The limit is generous enough to keep the head of a message greppable,
// which is what a log record is for; the full text still reaches the model,
// which is who has to act on it.
const maxLoggedContentRunes = 512

// truncateForLog shortens s to at most maxRunes runes, counting in runes so
// a multi-byte character is never split, and says how much it dropped —
// a silently clipped message reads as a complete one.
func truncateForLog(s string, maxRunes int) string {
	if maxRunes <= 0 || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	kept := 0
	for i := range s {
		if kept == maxRunes {
			return s[:i] + fmt.Sprintf("… (truncated, %d of %d runes shown)",
				maxRunes, utf8.RuneCountInString(s))
		}
		kept++
	}
	return s
}

func (l *loggedTool) Info() fantasy.ToolInfo { return l.inner.Info() }

func (l *loggedTool) ProviderOptions() fantasy.ProviderOptions {
	return l.inner.ProviderOptions()
}

func (l *loggedTool) SetProviderOptions(opts fantasy.ProviderOptions) {
	l.inner.SetProviderOptions(opts)
}

func (l *loggedTool) Run(ctx context.Context, call fantasy.ToolCall) (fantasy.ToolResponse, error) {
	resp, err := l.inner.Run(ctx, call)

	// Levels are split on purpose. A returned error is level 3 in the tool
	// error contract (internal/agent/tools/tools.go): it unwinds the agent
	// loop and ends the run, so it is always ERROR. An error RESPONSE is
	// level 1 — the model is expected to misuse a tool occasionally and
	// correct itself, and logging every mistyped path at ERROR would drain
	// the level of meaning for the failures that actually end a session.
	// WARN keeps them greppable without that cost.
	//
	// The attribute is level_kind, not level: slog owns "level" in its own
	// output, and a second one would emit a duplicate JSON key.
	switch {
	case err != nil && errors.Is(err, agentcall.ErrAwaitingAnswer):
		// ask_question unwinds the loop on purpose (the turn stops cleanly and
		// hands the question to the orchestrator/operator): a protocol step,
		// not a failure, so not ERROR.
		slog.Info("tool paused the run: awaiting an answer",
			"tool", call.Name,
			"session_id", tools.GetSessionFromContext(ctx),
			"tool_call_id", call.ID,
			"level_kind", "pause",
			"err", err,
		)
	case err != nil:
		slog.Error("tool call failed, ending the run",
			"tool", call.Name,
			"session_id", tools.GetSessionFromContext(ctx),
			"tool_call_id", call.ID,
			"level_kind", "fatal",
			"err", err,
		)
	case resp.IsError:
		slog.Warn("tool call returned an error to the model",
			"tool", call.Name,
			"session_id", tools.GetSessionFromContext(ctx),
			"tool_call_id", call.ID,
			"level_kind", "recoverable",
			"stop_turn", resp.StopTurn,
			"content", truncateForLog(resp.Content, maxLoggedContentRunes),
		)
	}

	return resp, err
}

// Narrow export for the staying package agent root (DM4 chunk 2 bridge,
// internal/agent/toolwrap_bridge.go). Removed together with the bridge.
func WrapToolsWithErrorLogging(list []fantasy.AgentTool) []fantasy.AgentTool {
	return wrapToolsWithErrorLogging(list)
}

// hookedTool wraps a fantasy.AgentTool to run PreToolUse hooks before
// delegating to the inner tool.
type hookedTool struct {
	inner  fantasy.AgentTool
	runner *hooks.Runner
}

func newHookedTool(inner fantasy.AgentTool, runner *hooks.Runner) *hookedTool {
	return &hookedTool{inner: inner, runner: runner}
}

// wrapToolsWithHooks returns a tool slice with each entry wrapped in a
// hookedTool. Returns the original slice unchanged when runner is nil or
// when isSubAgent is true — sub-agents never fire hooks, the top-level
// invocation of the sub-agent tool itself is wrapped on the caller's side.
func wrapToolsWithHooks(tools []fantasy.AgentTool, runner *hooks.Runner, isSubAgent bool) []fantasy.AgentTool {
	if runner == nil || isSubAgent {
		return tools
	}
	out := make([]fantasy.AgentTool, len(tools))
	for i, tool := range tools {
		out[i] = newHookedTool(tool, runner)
	}
	return out
}

func (h *hookedTool) Info() fantasy.ToolInfo {
	return h.inner.Info()
}

func (h *hookedTool) ProviderOptions() fantasy.ProviderOptions {
	return h.inner.ProviderOptions()
}

func (h *hookedTool) SetProviderOptions(opts fantasy.ProviderOptions) {
	h.inner.SetProviderOptions(opts)
}

func (h *hookedTool) RestrictedRunAction() string {
	provider, ok := h.inner.(interface{ RestrictedRunAction() string })
	if !ok {
		return ""
	}
	return provider.RestrictedRunAction()
}

func (h *hookedTool) Run(ctx context.Context, call fantasy.ToolCall) (fantasy.ToolResponse, error) {
	sessionID := tools.GetSessionFromContext(ctx)
	result, err := h.runner.Run(ctx, hooks.EventPreToolUse, sessionID, call.Name, call.Input)
	if err != nil {
		slog.Warn("Hook execution error, proceeding with tool call",
			"tool", call.Name, "error", err)
	}

	if result.Decision == hooks.DecisionDeny || result.Halt {
		reason := fmt.Sprintf("Tool call blocked by hook. Reason: %s", result.Reason)
		if result.Halt {
			reason = fmt.Sprintf("Turn halted by hook. Reason: %s", result.Reason)
		}
		resp := fantasy.NewTextErrorResponse(reason)
		// Halt ends the whole turn; a plain deny only blocks this tool
		// call so the model can see the error and try something else.
		resp.StopTurn = result.Halt
		resp.Metadata = hookMetadataJSON(result)
		return resp, nil
	}

	if result.UpdatedInput != "" {
		call.Input = result.UpdatedInput
	}

	// An explicit allow from a hook pre-approves the permission prompt for
	// this tool call. Deny is already handled above; silence falls through
	// to the normal permission flow.
	if result.Decision == hooks.DecisionAllow {
		ctx = permission.WithHookApproval(ctx, call.ID)
	}

	resp, err := h.inner.Run(ctx, call)
	if err != nil {
		return resp, err
	}

	if result.Context != "" {
		if resp.Content != "" {
			resp.Content += "\n"
		}
		resp.Content += result.Context
	}

	resp.Metadata = mergeHookMetadata(resp.Metadata, result)
	return resp, nil
}

// buildHookMetadata creates a HookMetadata from an AggregateResult.
func buildHookMetadata(result hooks.AggregateResult) hooks.HookMetadata {
	return hooks.HookMetadata{
		HookCount:    result.HookCount,
		Decision:     result.Decision.String(),
		Halt:         result.Halt,
		Reason:       result.Reason,
		InputRewrite: result.UpdatedInput != "",
		Hooks:        result.Hooks,
	}
}

// hookMetadataJSON builds a JSON string containing only the hook metadata.
func hookMetadataJSON(result hooks.AggregateResult) string {
	meta := buildHookMetadata(result)
	data, err := json.Marshal(meta)
	if err != nil {
		return ""
	}
	return `{"hook":` + string(data) + `}`
}

// mergeHookMetadata injects hook metadata into existing tool metadata.
func mergeHookMetadata(existing string, result hooks.AggregateResult) string {
	if result.HookCount == 0 {
		return existing
	}
	meta := buildHookMetadata(result)
	data, err := json.Marshal(meta)
	if err != nil {
		return existing
	}
	if existing == "" {
		existing = "{}"
	}
	merged, err := sjson.SetRaw(existing, "hook", string(data))
	if err != nil {
		return existing
	}
	return merged
}

// treeTools keep their data in the tree database of a tree session. They are
// also the tools its batches may run.
var treeTools = map[string]bool{
	tools.RunCommandToolName: true,
	tools.WriteToolName:      true,
	tools.EditToolName:       true,
	tools.ViewToolName:       true,
	tools.LSToolName:         true,
	tools.GlobToolName:       true,
	tools.GrepToolName:       true,
	tools.TodosToolName:      true,
	// Delegation: the child lives in the same tree.
	"agent": true,
	// Questions of a child and their answers.
	tools.AskQuestionToolName: true,
	"inspect_agent":           true,
	"inject_agent":            true,
}

// treeControls control those batches and wake schedules; no batch runs them.
var treeControls = map[string]bool{
	"batch_status": true, "batch_output": true, "batch_stop": true,
	tools.WakeinToolName: true, tools.WakeonToolName: true, tools.WakeLoopToolName: true,
	tools.WakeListToolName: true, tools.WakeCancelToolName: true,
}

// RefuseTreeTools makes every tool of a tree session outside treeTools and the
// controls answer with a refusal before anything runs: the others are not
// routed yet. batch_run, batch_add and await_tasks refuse
// only the unrouted part of a call. ok is false, and list unused, for any other
// session.
func RefuseTreeTools(ctx context.Context, sessions any, sessionID string, list []fantasy.AgentTool) (out []fantasy.AgentTool, ok bool) {
	err := routed.RequireShared(ctx, sessions, sessionID)
	if err == nil {
		return nil, false
	}
	out = make([]fantasy.AgentTool, len(list))
	for i, inner := range list {
		switch name := inner.Info().Name; {
		case treeTools[name], treeControls[name]:
			out[i] = inner
		case name == "batch_run", name == "batch_add":
			out[i] = treeGatedTool{AgentTool: inner, check: checkTreeBatch}
		case name == tools.AwaitTasksToolName:
			out[i] = treeGatedTool{AgentTool: inner, check: checkTreeAwait}
		default:
			out[i] = refusedTool{AgentTool: inner, cause: err}
		}
	}
	return out, true
}

// CheckTreeTool refuses, for a tree session, a batch leaf outside treeTools.
func CheckTreeTool(ctx context.Context, sessions any, sessionID, tool string) error {
	if treeTools[tool] || routed.RequireShared(ctx, sessions, sessionID) == nil {
		return nil
	}
	return fmt.Errorf("batch item %q refused: it is unavailable in a session stored in its tree", tool)
}

type treeGatedTool struct {
	fantasy.AgentTool
	check func(input string) error
}

func (t treeGatedTool) Run(ctx context.Context, call fantasy.ToolCall) (fantasy.ToolResponse, error) {
	if err := t.check(call.Input); err != nil {
		return fantasy.NewTextErrorResponse(err.Error()), nil
	}
	return t.AgentTool.Run(ctx, call)
}

func (t treeGatedTool) RestrictedRunAction() string {
	if p, ok := t.AgentTool.(interface{ RestrictedRunAction() string }); ok {
		return p.RestrictedRunAction()
	}
	return ""
}

type treeItem struct {
	Tool  string     `json:"tool"`
	Batch *treeBatch `json:"batch"`
}

type treeBatch struct {
	Items []treeItem `json:"items"`
}

// checkTreeBatch refuses a batch_run or batch_add call with a leaf outside
// treeTools: a batch resolves leaves from its own registry, past the refusal.
func checkTreeBatch(input string) error {
	var call struct {
		Spec  treeBatch  `json:"spec"`
		Items []treeItem `json:"items"`
	}
	if err := json.Unmarshal([]byte(input), &call); err != nil {
		return fmt.Errorf("batch input: %w", err)
	}
	return checkTreeItems(append(call.Spec.Items, call.Items...))
}

func checkTreeItems(items []treeItem) error {
	for _, item := range items {
		if item.Tool != "" && !treeTools[item.Tool] {
			return fmt.Errorf("batch item %q refused: it is unavailable in a session stored in its tree", item.Tool)
		}
		if item.Batch != nil {
			if err := checkTreeItems(item.Batch.Items); err != nil {
				return err
			}
		}
	}
	return nil
}

// checkTreeAwait refuses a deadline: its wake schedule is not routed.
func checkTreeAwait(input string) error {
	var call struct {
		MaxWaitSeconds int `json:"max_wait_seconds"`
	}
	if err := json.Unmarshal([]byte(input), &call); err == nil && call.MaxWaitSeconds != 0 {
		return errors.New("max_wait_seconds is unavailable in a session stored in its tree; omit it")
	}
	return nil
}

type refusedTool struct {
	fantasy.AgentTool
	cause error
}

func (t refusedTool) Run(context.Context, fantasy.ToolCall) (fantasy.ToolResponse, error) {
	return fantasy.NewTextErrorResponse(fmt.Sprintf("tool %q refused, tools and delegation are unavailable: %v", t.Info().Name, t.cause)), nil
}
