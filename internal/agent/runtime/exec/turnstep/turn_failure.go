package turnstep

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"charm.land/fantasy"

	"github.com/PHPCraftdream/rush/internal/agent/provider/hyper"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/drainctl"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/watchdog"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/retrycls"
	toolwrap "github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	usagepolicy "github.com/PHPCraftdream/rush/internal/agent/runtime/policy/usage"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/kit/text/stringext"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// TurnFailureHost bundles the five host seams HandleStreamFailure needs
// (task #114): everything the moved body reads that is owned by the agent
// package (mailbox drain, Codex context recovery, agent-only error text
// helpers, the batch-reaction store) arrives as a host method value so the
// leaf stays import-cycle free. All other turnStream state is snapshot into
// TurnFailureHandler's plain fields by the root-side wrapper.
type TurnFailureHost struct {
	// DrainAfterCancel drains the session's mailbox after a cancel, exactly
	// as a.getMailbox(call.SessionID).DrainAfterCancel() did.
	DrainAfterCancel func() (agentcall.SessionAgentCall, bool)
	// RecoverCodexContext schedules automatic Codex context recovery
	// (a.recoverCodexContext with the turn's *codexRecoveryState captured).
	RecoverCodexContext func(ctx context.Context, call agentcall.SessionAgentCall, model agentcall.Model, prefix string) (agentcall.SessionAgentCall, bool, error)
	// CodexContextRejected is agent-package codexContextRejectedBeforeOutput.
	CodexContextRejected func(err error) bool
	// AwaitingAnswerFinishText is agent-package awaitingAnswerStoppedFinishText.
	AwaitingAnswerFinishText func(err error, role string) (msg, details string)
	// BatchReactionStore is the batch cutover reaction store (may be nil).
	BatchReactionStore func() *session.BatchStore
}

// TurnFailureHandler carries the turnStream state HandleStreamFailure reads
// (see the root-side wrapper for the snapshot): the error path is a pure
// function of the settled callback state plus the two locals runTurn still
// owns at the call site (result, userMessageCreated) — no defer, no
// goroutine, nothing outlives the call.
type TurnFailureHandler struct {
	Host             TurnFailureHost
	SmartModel       agentcall.Model
	Wd               watchdog.StreamWatchdog
	WatchdogCauseVal *atomic.Int32
	// Att is the Drain leg being accounted (nil for any other call).
	Att             *drainctl.DrainAttempt
	GenCtx          context.Context
	Ctx             context.Context
	Call            agentcall.SessionAgentCall
	Cancel          context.CancelFunc
	Messages        message.Service
	SessionLock     *sync.Mutex
	Assistant       **message.Message
	ToolMaxDuration time.Duration
	TimeoutHardCap  time.Duration
	IdleTimeout     time.Duration
	// PromptPrefix and RecoveryArmed mirror turnStream's promptPrefix and
	// (recovery != nil); recovery state itself stays host-side.
	PromptPrefix  string
	RecoveryArmed bool
}

// HandleStreamFailure is runTurn's error path once agent.Stream returns a
// non-nil err (already passed through NormalizeTurnError by the caller).
// Moved out mechanically (task #933/#938) — this was the largest cluster
// runTurn's callback set had that an earlier pass over this function missed
// entirely, since it isn't a fantasy callback at all, just the block of
// runTurn's own body that runs right after the Stream call returns.
func (f *TurnFailureHandler) HandleStreamFailure(
	result *fantasy.AgentResult,
	err error,
	userMessageCreated bool,
) (*fantasy.AgentResult, agentcall.SessionAgentCall, bool, error) {
	var parked *agentcall.ParkOutcome
	if errors.As(err, &parked) {
		// A parked ask is a normal tool-use boundary, not a failed stream.
		// Persist the assistant turn with its call intact, but do not synthesize
		// a tool result or add an error finish; the external answer will follow.
		f.SessionLock.Lock()
		assistant := *f.Assistant
		if assistant == nil {
			f.SessionLock.Unlock()
			return result, agentcall.SessionAgentCall{}, false, err
		}
		assistant.FinishThinking()
		for _, tc := range assistant.ToolCalls() {
			if !tc.Finished {
				tc.Finished = true
				assistant.AddToolCall(tc)
			}
		}
		assistant.AddFinish(message.FinishReasonToolUse, "", "")
		snap := assistant.Clone()
		f.SessionLock.Unlock()

		// runTurn has already stopped the checkpoint ticker before dispatching
		// stream errors. Flush on a detached context so a canceled request cannot
		// leave the parked assistant unfinished. Run owns mailbox/busy cleanup.
		flushCtx, flushCancel := context.WithTimeout(context.WithoutCancel(f.Ctx), 15*time.Second)
		defer flushCancel()
		if updateErr := f.Messages.Update(flushCtx, snap); updateErr != nil {
			// Fail closed: a park without a persisted tool-use finish would leave
			// the history unusable for the later tool-role answer.
			slog.Error("agent: failed to persist parked assistant tool-use finish",
				"session_id", f.Call.SessionID, "err", updateErr)
			return nil, agentcall.SessionAgentCall{}, false, fmt.Errorf("persist parked assistant tool-use finish: %w", updateErr)
		}
		// In particular, do not apply userMessageCreated's retry wrapper: the
		// original ParkOutcome is the control signal returned to the caller.
		return nil, agentcall.SessionAgentCall{}, false, err
	}

	isHyper := f.SmartModel.ModelCfg.Provider == hyper.Name
	var stoppedErr *toolwrap.ErrStopped
	isStopped := errors.As(err, &stoppedErr)
	isCancelErr := !isStopped && errors.Is(err, context.Canceled)
	isWatchdogStall := isCancelErr && f.Wd.Stalled.Load()
	// Turn-stall abort (watchdog.CauseStall): join ErrTurnStalled BEFORE the
	// ErrCallAlreadyAttempted wrap so the CLI's exit mapping can classify
	// the run as "stalled" through the Unwrap chain.
	if isWatchdogStall && f.WatchdogCauseVal != nil && watchdog.Cause(f.WatchdogCauseVal.Load()) == watchdog.CauseStall {
		err = errors.Join(err, agentcall.ErrTurnStalled)
	}
	// The TURN's own context decides what a deadline error means: a net/http
	// timeout satisfies errors.Is(err, context.DeadlineExceeded) with a live
	// turn context and is a provider failure, not an operator stop.
	turnCtxDone := f.GenCtx.Err() != nil
	if f.Att != nil {
		// A watchdog stall surfaces as context.Canceled but is a real,
		// paid attempt (accountDrainAttempt does not exempt it).
		f.Att.Stalled.Store(isWatchdogStall)
		f.Att.TurnCtxDone.Store(turnCtxDone)
		f.Att.StreamErr = err
	}
	// `rush run --timeout` bounds the whole invocation via
	// context.WithTimeout on the root ctx (run.go); when it fires
	// mid-turn, ctx.Err() is context.DeadlineExceeded, NOT
	// context.Canceled, so isCancelErr above never catches it. Without
	// this branch it fell into the generic `else` below as "Provider
	// Error" with a bare "context deadline exceeded" — indistinguishable
	// from a real provider failure and useless to `sessions why`. Only a
	// deadline of the turn's own context counts: a transport timeout
	// (net/http Client.Timeout) is a provider failure and takes the generic
	// branch, not this "--timeout" text.
	isRunTimeout := errors.Is(err, context.DeadlineExceeded) && turnCtxDone
	// If userMessageCreated is true (either we just created it or
	// call.ExistingMessageID was set), the call has already left a
	// persistent trace. Wrap the error to prevent duplicate execution
	// on retry (task #339). This handles ALL errors after user message
	// creation, not just those after currentAssistant is set.
	//
	// The wrapping must happen BEFORE we check nilAssistant because
	// errors in PrepareStep (before currentAssistant is set) also need
	// to be wrapped. See call_attempted_error.go for the design rationale.
	if userMessageCreated {
		err = &agentcall.ErrCallAlreadyAttempted{Err: err}
	}
	// currentAssistant is only ever reassigned (never set back to nil)
	// by PrepareStep, under mu. agent.Stream has already
	// returned by this point so no streaming callback can race this
	// read, but the peak-hours watcher goroutine may still be alive
	// (it only stops when genCtx is cancelled by the deferred cancel()
	// at the end of Run) and touches currentAssistant under the same
	// lock, so guard the read too.
	f.SessionLock.Lock()
	nilAssistant := *f.Assistant == nil
	f.SessionLock.Unlock()
	if nilAssistant {
		// A cancellation during PrepareStep can fail before fantasy has created
		// currentAssistant. Recover the mailbox replacement before returning:
		// otherwise Run's abandonment path treats its live waiter as an orphan
		// and splitCallsWithoutWaiters resolves it as never run.
		if isCancelErr {
			if next, ok := f.Host.DrainAfterCancel(); ok {
				f.Cancel()
				return result, next, true, nil
			}
		}
		return result, agentcall.SessionAgentCall{}, false, err
	}
	// All DB writes in the error path use a detached context. The outer
	// ctx may itself be cancelled — in `rush run` it's the
	// signal.NotifyContext from fang, so Ctrl-C cancels it too; in the
	// web UI a request abort cancels it; the stream watchdog above
	// cancels genCtx (whose parent is ctx, so it doesn't cancel ctx,
	// but defensively we still detach). Without a detached ctx the
	// finish part Update fails with context.Canceled and the assistant
	// ends up half-saved in the DB — the "silent dying" pattern
	// observed in 162-promise-all. Codec must surface control: the
	// finish part MUST land on disk before we return.
	flushCtx, flushCancel := context.WithTimeout(context.WithoutCancel(f.Ctx), 15*time.Second)
	defer flushCancel()
	// Turn-stall abort threshold for finish/tool-result wording (nil-safe).
	var stallTimeout time.Duration
	if f.Call.CallOptions != nil {
		stallTimeout = f.Call.CallOptions.TurnStallTimeout
	}
	// Ensure we finish thinking on error to close the reasoning state.
	// From here to the final flush below, currentAssistant's Parts are
	// mutated in place; every touch (including the plain reads used to
	// build msgs/toolCalls) takes mu to stay consistent with
	// the peak-hours watcher goroutine that may still be running.
	f.SessionLock.Lock()
	(*f.Assistant).FinishThinking()
	toolCalls := (*f.Assistant).ToolCalls()
	assistantID := (*f.Assistant).ID
	sessionID := (*f.Assistant).SessionID
	f.SessionLock.Unlock()
	msgs, createErr := f.Messages.List(flushCtx, sessionID)
	if createErr != nil {
		return nil, agentcall.SessionAgentCall{}, false, &agentcall.ErrCallAlreadyAttempted{Err: createErr}
	}
	for _, tc := range toolCalls {
		if !tc.Finished {
			tc.Finished = true
			tc.Input = "{}"
			f.SessionLock.Lock()
			(*f.Assistant).AddToolCall(tc)
			snap := (*f.Assistant).Clone()
			f.SessionLock.Unlock()
			updateErr := f.Messages.Update(flushCtx, snap)
			if updateErr != nil {
				return nil, agentcall.SessionAgentCall{}, false, &agentcall.ErrCallAlreadyAttempted{Err: updateErr}
			}
		}

		if HasToolResultAfterAssistantPosition(msgs, assistantID, tc.ID) {
			continue
		}
		content := "There was an error while executing the tool"
		if isWatchdogStall {
			content = watchdog.ToolResultMessage(
				watchdog.Cause(f.WatchdogCauseVal.Load()),
				f.ToolMaxDuration,
				f.TimeoutHardCap,
				f.IdleTimeout,
				stallTimeout,
				f.SmartModel.ModelCfg.Provider,
			)
		} else if isStopped {
			content = stoppedErr.Error()
		} else if isCancelErr {
			content = "Error: user cancelled assistant tool calling"
		}
		toolResult := message.ToolResult{
			ToolCallID: tc.ID,
			Name:       tc.Name,
			Content:    content,
			IsError:    true,
		}
		_, createErr = f.Messages.Create(flushCtx, sessionID, message.CreateMessageParams{
			Role: message.Tool,
			Parts: []message.ContentPart{
				toolResult,
			},
		})
		if createErr != nil {
			return nil, agentcall.SessionAgentCall{}, false, &agentcall.ErrCallAlreadyAttempted{Err: createErr}
		}
	}
	var fantasyErr *fantasy.Error
	var runawayErr *retrycls.RunawayToolInputError
	var providerErr *fantasy.ProviderError
	var peakErr *usagepolicy.PeakHoursError
	var awaitingErr *agentcall.AwaitingAnswerError
	const defaultTitle = "Provider Error"
	// None of the branches below perform I/O — they only decide which
	// AddFinish to record based on err/isWatchdogStall/etc. — so the
	// whole chain can run under a single lock/unlock pair guarding the
	// currentAssistant mutation, matching the pattern used everywhere
	// else in Run().
	f.SessionLock.Lock()
	if isWatchdogStall {
		// Close the observability loop: the watchdog goroutine already
		// emitted its slog.Warn at fire-time, but a log reader
		// chasing the trail needs to see that the stall actually
		// made it into the user-visible finish part on this session.
		slog.Info(
			"agent: watchdog stall surfaced as FinishReasonError",
			"session_id", f.Call.SessionID,
			"provider", f.SmartModel.ModelCfg.Provider,
		)
		cause := watchdog.Cause(f.WatchdogCauseVal.Load())
		title, _ := watchdog.FinishMessage(
			cause,
			f.ToolMaxDuration,
			f.TimeoutHardCap,
			f.IdleTimeout,
			stallTimeout,
			f.SmartModel.ModelCfg.Provider,
		)
		body := watchdog.ComposeFinishBody(f.Call.SessionID, cause, f.ToolMaxDuration, f.TimeoutHardCap, f.IdleTimeout, stallTimeout, f.SmartModel.ModelCfg.Provider)
		(*f.Assistant).AddFinish(message.FinishReasonError, title, body)
	} else if isCancelErr {
		(*f.Assistant).AddFinish(message.FinishReasonCanceled, "User canceled request", "")
	} else if isRunTimeout {
		title, details := watchdog.RunTimeoutFinishText(context.Cause(f.GenCtx), f.Call.SessionID)
		(*f.Assistant).AddFinish(message.FinishReasonError, title, details)
	} else if isStopped {
		(*f.Assistant).AddFinish(message.FinishReasonError, "Rush stopped", stoppedErr.Error())
	} else if isHyper && errors.As(err, &providerErr) && providerErr.StatusCode == http.StatusUnauthorized {
		(*f.Assistant).AddFinish(message.FinishReasonError, "Unauthorized", `Please re-authenticate with Hyper. You can also run "rush auth" to re-authenticate.`)
	} else if isHyper && errors.As(err, &providerErr) && providerErr.StatusCode == http.StatusPaymentRequired {
		url := hyper.BaseURL()
		(*f.Assistant).AddFinish(message.FinishReasonError, "No credits", "You're out of credits. Add more at "+url)
	} else if errors.As(err, &providerErr) {
		if providerErr.Message == "The requested model is not supported." {
			url := "https://github.com/settings/copilot/features"
			(*f.Assistant).AddFinish(
				message.FinishReasonError,
				"Copilot model not enabled",
				fmt.Sprintf("%q is not enabled in Copilot. Go to the following page to enable it. Then, wait 5 minutes before trying again. %s", f.SmartModel.CatwalkCfg.Name, url),
			)
		} else {
			// R979: a quota-classified 429 (isQuotaLimit) embeds the
			// provider's OWN reset timestamp, in whatever timezone the
			// remote server used -- rush ping already solved converting
			// that to local time (QuotaLimitGuidance, extracted from its
			// former pingRateLimitReset); reuse it here so `rush run`
			// stops showing the reset time in remote time. The raw
			// provider message is kept as-is and the local-time line is
			// appended, matching PeakHoursGuidance's own "add a precise
			// line, don't hide the underlying text" pattern. ok=false
			// (not a quota wall, or no parseable reset hint) leaves the
			// message exactly as before -- graceful degradation, no panic.
			// An inline stamp is rewritten in place (one reset, one time);
			// the extra line is only for resets that came from headers.
			details := usagepolicy.LocalizeResetHint(providerErr.Message, time.Now())
			if details == providerErr.Message {
				if guidance, ok := usagepolicy.QuotaLimitGuidance(err); ok {
					details = fmt.Sprintf("%s\n\n%s", providerErr.Message, guidance)
				}
			}
			(*f.Assistant).AddFinish(message.FinishReasonError, cmp.Or(stringext.Capitalize(providerErr.Title), defaultTitle), details)
		}
	} else if errors.As(err, &runawayErr) {
		(*f.Assistant).AddFinish(message.FinishReasonError, retrycls.RunawayToolInputFinishTitle, runawayErr.Error())
	} else if errors.As(err, &fantasyErr) {
		(*f.Assistant).AddFinish(message.FinishReasonError, cmp.Or(stringext.Capitalize(fantasyErr.Title), defaultTitle), fantasyErr.Message)
	} else if errors.As(err, &peakErr) {
		// Re-derive the same (msg, details) OnStepFinish's peak-hours
		// check already wrote (with the RESUME AT guidance) — this
		// path (err forced to peakHoursAbortErr) ALSO reaches here,
		// and AddFinish always replaces the prior finish part, so
		// without this branch the generic `else` below would
		// overwrite the useful message with a bare "Provider Error:
		// <terse text>" that drops the resume-time guidance entirely.
		peakMsg, peakDetails := usagepolicy.PeakHoursStoppedFinishText(err)
		(*f.Assistant).AddFinish(message.FinishReasonError, peakMsg, peakDetails)
	} else if errors.As(err, &awaitingErr) {
		// Same rationale as the peakErr branch above: without this,
		// the generic `else` below would overwrite the question/options/
		// resume-command guidance with a bare "Provider Error: <text>".
		role := ""
		if f.Call.CallOptions != nil {
			role = string(f.Call.CallOptions.ModelRole)
		}
		awaitingMsg, awaitingDetails := f.Host.AwaitingAnswerFinishText(err, role)
		(*f.Assistant).AddFinish(message.FinishReasonError, awaitingMsg, awaitingDetails)
	} else {
		// R2-5: this generic finish is the diagnostic path that persists
		// raw error text into the transcript's finish details; redact
		// URL secrets (userinfo/query) before it lands on disk.
		(*f.Assistant).AddFinish(message.FinishReasonError, defaultTitle, modelkit.RedactNetworkURLs(usagepolicy.LocalizeResetHint(err.Error(), time.Now())))
	}
	snap := (*f.Assistant).Clone()
	f.SessionLock.Unlock()
	// Detached flush (flushCtx is context.WithoutCancel + 15s timeout,
	// created at the top of this error block). This is the call that
	// MUST land on disk — without it the assistant message has tool
	// calls but no finish part, and the WUI/recovery sees it as still
	// in-flight forever.
	updateErr := f.persistFailureFinish(flushCtx, snap, awaitingErr != nil)
	if updateErr != nil {
		slog.Error(
			"agent: failed to persist final finish part",
			"session_id", f.Call.SessionID,
			"err", updateErr,
		)
		return nil, agentcall.SessionAgentCall{}, false, &agentcall.ErrCallAlreadyAttempted{Err: updateErr}
	}
	if !isCancelErr && !turnCtxDone && !f.Call.RecoveryContinuation && f.RecoveryArmed &&
		f.SmartModel.Model.Provider() == "openai-codex" && f.Host.CodexContextRejected(err) &&
		len(toolCalls) == 0 && snap.FullText() == "" && snap.FullReasoningText() == "" {
		next, ok, recoveryErr := f.Host.RecoverCodexContext(f.GenCtx, f.Call, f.SmartModel, f.PromptPrefix)
		if recoveryErr == nil && ok {
			next.DrainTurnCommitted = next.IsDrain
			f.Cancel()
			return nil, next, true, nil
		}
		if recoveryErr != nil {
			slog.Warn("automatic Codex context recovery stopped", "session_id", f.Call.SessionID, "err", recoveryErr)
			recoveryFailure := errors.Join(err, fmt.Errorf("automatic context recovery failed: %w", recoveryErr))
			var attempted *agentcall.ErrCallAlreadyAttempted
			if errors.As(err, &attempted) {
				attempted.Err = errors.Join(attempted.Err, fmt.Errorf("automatic context recovery failed: %w", recoveryErr))
				err = attempted
			} else {
				err = &agentcall.ErrCallAlreadyAttempted{Err: recoveryFailure}
			}
		} else if ok {
			err = &agentcall.ErrCallAlreadyAttempted{Err: errors.Join(err, errors.New("automatic recovery did not schedule a continuation"))}
		}
	}

	// Drain on cancel via the mailbox's generation-aware drain (design
	// §4): an interrupt-and-replace payload (mb.replacement) takes
	// precedence over a plain queued follow-up (mb.submitted). The
	// busy reservation itself stays claimed (Run's loop is about to
	// run another turn for the same sessionID) and is only released
	// by Run() once the loop has no more queued work.
	if isCancelErr {
		if next, ok := f.Host.DrainAfterCancel(); ok {
			f.Cancel()
			return nil, next, true, nil
		}
	}
	// err was already wrapped in ErrCallAlreadyAttempted above (if
	// userMessageCreated), so return it directly rather than wrapping
	// it a second time.
	return nil, agentcall.SessionAgentCall{}, false, err
}

// HasToolResultAfterAssistantPosition only accepts a matching result from the
// issuing assistant message onward. Tool-call IDs can be reused across turns,
// so an older result with the same ID must not suppress recovery for this call.
func HasToolResultAfterAssistantPosition(msgs []message.Message, assistantID, toolCallID string) bool {
	start := -1
	for i := range msgs {
		if msgs[i].ID == assistantID {
			start = i
			break
		}
	}
	if start < 0 {
		return false
	}
	for _, msg := range msgs[start:] {
		if msg.Role != message.Tool {
			continue
		}
		for _, result := range msg.ToolResults() {
			if result.ToolCallID == toolCallID {
				return true
			}
		}
	}
	return false
}

// persistFailureFinish writes the error-path final finish. A question the
// agent asked is a reaction (it answered the notices visible in its prompt
// with real content), so its finish goes through the same one-transaction
// write as a normal step and marks the owner's delivered debt reacted; a
// failed mark falls back to the plain update so the finish still lands.
func (f *TurnFailureHandler) persistFailureFinish(ctx context.Context, snap message.Message, awaiting bool) error {
	if awaiting && HasReactionContent(snap) {
		var err error
		// The batch twin marks the batch debt (and clears its reacted_failed);
		// a failed mark still falls back to the plain update.
		if store := f.Host.BatchReactionStore(); store != nil {
			err = store.BatchReactionMarkReactedWithMessageUpdate(ctx, f.Messages, f.Call.SessionID, snap)
		} else {
			err = f.Messages.Update(ctx, snap)
		}
		if err == nil {
			return nil
		}
		slog.Warn("agent: recording the question as a reaction failed; writing the finish alone",
			"session_id", f.Call.SessionID, "err", err)
	}
	return f.Messages.Update(ctx, snap)
}

// StepToolCapabilities reports what this step's tool set allows: editing files
// and delegating to a sub-agent. Read from the set's own names, since a stale
// session prompt cannot make a tool appear (§4 of the in-turn plan).
func StepToolCapabilities(set []fantasy.AgentTool) (canEdit, canDelegate bool) {
	for _, tool := range set {
		switch tool.Info().Name {
		case tools.EditToolName, tools.MultiEditToolName, tools.WriteToolName,
			tools.FSWriteToolName, tools.FSReplaceToolName, tools.FSWriteLinesToolName,
			tools.FSDeleteToolName:
			canEdit = true
		case modelkit.AgentToolName:
			canDelegate = true
		}
	}
	return canEdit, canDelegate
}

// LogProviderWarnings emits each fantasy CallWarning from a step at WARN
// level. Without this, warnings such as malformed-tool-call input
// sanitization are silently dropped and never reach the logs. Optional
// fields (setting, tool, details) are attached only when present so the
// line stays terse for the common type+message case.
func LogProviderWarnings(warnings []fantasy.CallWarning) {
	for _, w := range warnings {
		attrs := []any{"type", w.Type}
		if w.Message != "" {
			attrs = append(attrs, "message", w.Message)
		}
		if w.Setting != "" {
			attrs = append(attrs, "setting", w.Setting)
		}
		if w.Tool != nil && w.Tool.GetName() != "" {
			attrs = append(attrs, "tool", w.Tool.GetName())
		}
		if w.Details != "" {
			attrs = append(attrs, "details", w.Details)
		}
		slog.Warn("Provider warning", attrs...)
	}
}

// NormalizeTurnError folds the out-of-band way a turn can end (the
// ask-question tool error) into the single error every downstream consumer
// reads, so nothing past this point has to know either shape.
//
// Extracted from runTurn — one of only two blocks in that function that
// cross no boundary worth worrying about: no defer, no early return, no
// closure created, no lock held, two inputs and one output. See the
// "runTurn is not being decomposed" commit for why the rest of runTurn
// stays where it is.
func NormalizeTurnError(err error) error {
	// The ask_question tool reports "agent asked a question" as the Go
	// error its Run() returns; fantasy's executeSingleTool treats a
	// non-nil tool error as critical and propagates it as the whole
	// Stream() call's error, so it surfaces here exactly like any other
	// stream error. tools.AskQuestionError
	// (package tools) exists only because package tools cannot import
	// the agent package back (the agent package already imports tools —
	// see the comment on AskQuestionError in the agent package's
	// ask_question.go for the full import cycle rationale); normalize it
	// into AwaitingAnswerError here so every downstream consumer — the
	// errors.As(err, &awaitingErr) branch in the failure handler,
	// RunNonInteractive's exit_reason mapping, sessions why/diff, … —
	// only ever has to know about the one agent-level type.
	var askErr *tools.AskQuestionError
	if errors.As(err, &askErr) {
		err = &agentcall.AwaitingAnswerError{
			Question:  askErr.Question,
			Options:   askErr.Options,
			SessionID: askErr.SessionID,
		}
	}
	return err
}

func AsyncLaunchCommand(call fantasy.ToolCallContent) (string, bool) {
	var command string
	switch call.ToolName {
	case tools.BashToolName:
		var params tools.BashParams
		if json.Unmarshal([]byte(call.Input), &params) != nil {
			return "", false
		}
		command = params.Command
	case tools.RunCommandToolName:
		var params tools.RunCommandParams
		if json.Unmarshal([]byte(call.Input), &params) != nil {
			return "", false
		}
		command = (tools.RunCommandPermissionsParams{Program: params.Program, Args: params.Args}).RunAllowlistCommand()
	default:
		return "", false
	}
	return strings.TrimSpace(command), true
}

// HasReactionContent reports whether m carries real content (text, a tool
// call or reasoning), whatever its finish.
func HasReactionContent(m message.Message) bool {
	return m.FullText() != "" || len(m.ToolCalls()) > 0 || m.FullReasoningText() != ""
}

// ClassifyStepFinishReason maps fantasy's step finish reason to this
// package's, then upgrades FinishReasonToolUse to FinishReasonEndTurn when a
// tool result halted the turn (e.g. a hook halt or a permission denial): the
// step ends on FinishReasonToolCalls but the model will not be called
// again, so the UI must still render the assistant footer.
func ClassifyStepFinishReason(stepResult fantasy.StepResult) message.FinishReason {
	finishReason := message.FinishReasonUnknown
	switch stepResult.FinishReason {
	case fantasy.FinishReasonLength:
		finishReason = message.FinishReasonMaxTokens
	case fantasy.FinishReasonStop:
		finishReason = message.FinishReasonEndTurn
	case fantasy.FinishReasonToolCalls:
		finishReason = message.FinishReasonToolUse
	}
	if finishReason == message.FinishReasonToolUse {
		for _, tr := range stepResult.Content.ToolResults() {
			if tr.StopTurn {
				finishReason = message.FinishReasonEndTurn
				break
			}
		}
	}
	return finishReason
}

// ContentFilterFinishTitle marks a step the provider's content filter ended.
const ContentFilterFinishTitle = "Stopped by content filter"

// UnknownFinish explains a step with content whose finish reason maps to
// unknown. Only a stream closed without any reason (or on a provider error) is
// incomplete and worth a retry; a content filter is a terminal error; a reason
// the provider did send but nobody maps keeps the plain unknown finish.
func UnknownFinish(steps []fantasy.StepResult, provider, model string) (reason message.FinishReason, title, details string) {
	if len(steps) > 0 {
		last := steps[len(steps)-1]
		switch last.FinishReason {
		case fantasy.FinishReasonContentFilter:
			return message.FinishReasonError, ContentFilterFinishTitle, fmt.Sprintf("Provider %q stopped model %q with its content filter; the answer may be incomplete and the step's tool calls were not executed.", provider, model)
		case fantasy.FinishReasonOther:
			return message.FinishReasonUnknown, "", ""
		case fantasy.FinishReasonUnknown:
			for _, w := range last.Warnings {
				if w.RawFinishReason != "" {
					return message.FinishReasonUnknown, "", ""
				}
			}
		}
	}
	title, details = retrycls.IncompleteStreamFinishText(provider, model)
	return message.FinishReasonError, title, details
}
