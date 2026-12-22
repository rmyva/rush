// C7 (design §5): the *RunLoop methods parked in the root setup and
// reviewer-outcome files are excised here so the whole method set lives in
// the struct's package (Go requirement — design §4.1). Bodies verbatim
// from app_run_setup.go / app_run_reviewer_outcome.go.

package apprun

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/retrycls"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/usage"
	"github.com/PHPCraftdream/rush/internal/app/apprun/review"
	"github.com/PHPCraftdream/rush/internal/kit/sync/pubsub"
	runq "github.com/PHPCraftdream/rush/internal/session/run/sessionrun"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// ResetForReviewerPass re-arms the per-phase tracking state for the
// review turn: the tracking maps and final-envelope strings go back to
// zero values, and baselineIDs is re-snapshotted from a FRESH
// Messages.List so ReconcileTerminalMessage treats the review turn's own
// assistant message as the run's new terminal one (the primary turn's
// messages are all in the baseline now).
//
// ctx IS the review turn's context (buildReviewerPassTurn's reviewCtx,
// carrying ModelRole=reviewer / DisableSubAgents=true and cleared model
// persistence plus reserved ownership), and it must also become s.ctx:
// RunTurnPhase launches its turn with `go review.RunAgentTurnRecovered(s.ctx,
// ...)`, so without this assignment the review turn would execute under
// the PRIMARY phase's context — keeping the orchestrator's smart-role
// CallOptions (worker-delegation toolset) and the stale reserved-
// ownership token instead of the reviewer's isolation.
//
// The reassignment is race-free: RunTurnPhase is synchronous and has
// already returned when this runs (the caller reaches the reviewer gate
// only after the primary RunTurnPhase returned), and the turn goroutine
// reads s.ctx exactly once, at `go` statement evaluation time — every
// later read of s.ctx happens on this same goroutine, strictly after.
// The primary phase's message subscription (created under the old ctx)
// stays valid: it is canceled only by ExecuteRun's own defer, and the
// run ctx is an ancestor of reviewCtx.
//
// runStart/tokensBefore/costBefore are deliberately NOT reset: the final
// envelope's cost/token/duration numbers must cover the WHOLE invocation
// (primary turn + review turn combined), not just the review phase.
func (s *RunLoop) ResetForReviewerPass(ctx context.Context) {
	s.ctx = ctx
	s.callResultRec = nil
	s.eventOwner = nil
	// R2-4: the cached terminal reconciliation belongs to the phase
	// that built it. Its probe context derives from that phase's own
	// ctx, and finish()'s defer has already fired its cancel, so a
	// triple carried across the phase boundary would make the next
	// finish() mistake the previous phase's terminal message for this
	// one's and read usage off a dead context. Release and drop all
	// three as one unit.
	if s.cachedTerminalCancel != nil {
		s.cachedTerminalCancel()
	}
	s.cachedTerminal = nil
	s.cachedTerminalCtx = nil
	s.cachedTerminalCancel = nil
	s.finalText = ""
	s.finalReason = ""
	s.finalErrTitle = ""
	s.finalErrDetails = ""
	s.toolCallCounts = make(map[string]int)
	s.seenToolCalls = make(map[string]bool)
	// invocationToolCalls/invocationToolCallIDs deliberately survive the
	// reset: the final envelope's tool_calls and the sub-agent reduction
	// warning must span both phases (F8, 2026-09-22 audit).
	s.messageReadBytes = make(map[string]int)
	s.reconciliationDiagnostic = ""
	s.baselineIDs = make(map[string]struct{})
	s.baselineKnown = true
	if existing, listErr := s.env.Messages().List(ctx, s.sess.ID); listErr != nil {
		s.baselineKnown = false
		slog.Warn("reviewer pass: failed to snapshot pre-review messages; terminal reconciliation will use live events", "session", s.sess.ID, "err", listErr)
	} else {
		for _, msg := range existing {
			s.baselineIDs[msg.ID] = struct{}{}
		}
	}
}

// adoptDrainIdentity adopts the durable drain's call-result identity when
// the completed drain's confirmed assistant rows all belong to this run's
// own recorder; otherwise the previous owner stays in charge.
func (s *RunLoop) adoptDrainIdentity(completion DrainCompletion) bool {
	if completion.Result != runq.DrainComplete || completion.Recorder == nil {
		s.eventOwner = completion.OriginalOwner
		return false
	}
	identity := completion.Recorder.Resolve()
	if identity == "" || len(completion.AssistantIDs) == 0 {
		s.eventOwner = completion.OriginalOwner
		return false
	}
	if _, confirmedTerminal := completion.AssistantIDs[completion.TerminalAssistantID]; !confirmedTerminal {
		s.eventOwner = completion.OriginalOwner
		return false
	}
	if identity != completion.TerminalAssistantID || !completion.Recorder.Owns(identity) {
		s.eventOwner = completion.OriginalOwner
		return false
	}
	recordedIDs := completion.Recorder.IDs()
	if len(recordedIDs) != len(completion.AssistantIDs) {
		s.eventOwner = completion.OriginalOwner
		return false
	}
	for id := range completion.AssistantIDs {
		if id == "" || !completion.Recorder.Owns(id) {
			s.eventOwner = completion.OriginalOwner
			return false
		}
	}
	for id := range recordedIDs {
		if _, confirmed := completion.AssistantIDs[id]; !confirmed {
			s.eventOwner = completion.OriginalOwner
			return false
		}
	}
	s.callResultRec = completion.Recorder
	s.eventOwner = completion.Recorder
	return true
}

// finish builds the final envelope/error from runErr plus whatever
// finalText/finalReason/toolCallCounts have accumulated via messageEvents
// so far, and is the sole return point for a completed run. Extracted
// (task #421/P0-1) from the body of `case result := <-done:` so BOTH that
// case AND drainDone's case (a durable continuation's outcome, possibly
// arriving well after the original done fired) can reach it — see the
// select loop's own doc for why this split exists.
func (s *RunLoop) finish(runErr error) (*review.RunResult, error) {
	s.stopSpinner()
	s.callResultRec.Seal()
	if errors.Is(runErr, review.ErrRunQueued) {
		// The shared session stream may have delivered the active owner's
		// messages before the mailbox reported this call as queued. Do not
		// attribute that output or its tool calls to the queued prompt.
		s.finalText = ""
		s.finalReason = ""
		s.finalErrTitle = ""
		s.finalErrDetails = ""
		s.toolCallCounts = make(map[string]int)
	}
	isCanceled := runErr != nil && (errors.Is(runErr, context.Canceled) || (s.ctx.Err() != nil && errors.Is(runErr, context.DeadlineExceeded)) || errors.Is(runErr, agent.ErrRequestCancelled))
	finalCtx := s.cachedTerminalCtx
	finalCancel := s.cachedTerminalCancel
	if finalCtx == nil {
		finalCtx, finalCancel = context.WithTimeout(context.WithoutCancel(s.ctx), loopCleanupTimeout)
	}
	defer finalCancel()
	if !errors.Is(runErr, review.ErrRunQueued) {
		var reconciled TerminalReconciliation
		var reconcileErr error
		authoritativeTerminal := false
		if s.cachedTerminal != nil {
			reconciled = *s.cachedTerminal
		} else {
			reconciled, reconcileErr = s.host.ReconcileTerminalMessage(finalCtx, s.sess.ID, s.baselineIDs, s.baselineKnown, s.runStart, s.callResultRec.Resolve(), s.callResultRec.IDs())
		}
		if reconcileErr != nil {
			if review.IsPeakHoursStop(runErr) {
				// A peak-hours refusal stops the run before the provider
				// answered this turn: no committed terminal assistant
				// message was expected, so a failed lookup is the normal
				// shape here, not a diagnostic. Keep the live run events
				// (same fallback as below) without the misleading warning.
				slog.Info("Run: no terminal message after a peak-hours refusal; using live run events", "session", s.sess.ID)
			} else {
				s.reconciliationDiagnostic = "authoritative terminal message reconciliation failed: " + reconcileErr.Error() + "; using live run events"
				slog.Warn("run: failed to reconcile authoritative terminal message", "session", s.sess.ID, "err", reconcileErr)
			}
			s.foldLiveToolCallCounts()
		} else {
			// Replay the committed row through the normal output handler.
			// It emits only unread content, so a dropped terminal event cannot
			// lose output or duplicate it.
			if outputErr := s.handleMessageEvent(pubsub.Event[message.Message]{Payload: reconciled.Message}); outputErr != nil {
				return nil, outputErr
			}
			s.mergeReconciledToolCalls(reconciled)
			// F3 (2026-09-21 weekly audit): a successful continuation chain
			// leaves each attempt's partial text in its own history row and
			// the reconciled terminal message alone carries only the tail.
			// combinedText is the full chain text; it is empty unless the
			// terminal message resumed such a chain, so ordinary runs keep
			// the terminal row's own text.
			if reconciled.CombinedText != "" {
				s.finalText = reconciled.CombinedText
			}
			// R12-1 (round-12 audit): reconcileErr==nil only proves SOME
			// committed row matching callResultRec's own ID was found -- it
			// does not prove the row is the CURRENT live owner's confirmed
			// result. A durable drain (isCanceled branches above) hands
			// s.eventOwner to a fresh recorder without touching
			// s.callResultRec; if that drain has not yet confirmed via
			// drainDone/adoptDrainIdentity, the row found here still names
			// the SUPERSEDED original call, and handleMessageEvent's own
			// Owns() filter just rejected replaying it into s.finalText/
			// s.finalReason -- those fields, if set, are leftover from an
			// earlier, still-unconfirmed live event the drain published.
			// Gate authoritativeTerminal on the SAME ownership check
			// handleMessageEvent used, so a superseded row can never
			// borrow the not-yet-durable owner's leftover live state into
			// a fabricated success below.
			authoritativeTerminal = s.eventOwner.Owns(reconciled.Message.ID)
		}
		if authoritativeTerminal && isCanceled && !review.RunFailed(s.finalReason, nil, false) {
			if s.finalReason == string(message.FinishReasonEndTurn) {
				// R2-4: the parent canceled after this turn had already
				// committed a successful terminal message. The committed
				// success is still this phase's outcome, but it must not
				// look clean to the reviewer gate: record the cancel so
				// no new phase starts for a canceled run.
				s.canceledAfterCommit = true
				runErr = nil
				isCanceled = false
			} else {
				// R8-2 (2026-09-22 audit): the reconciled row is a
				// non-terminal Finish (tool_use in the proven scenario) --
				// it proves only that ONE intermediate step committed, not
				// that the logical call itself completed. A tool_use step
				// is always followed by a further step, and that step's own
				// outcome (success, error, or the cancellation itself) is
				// exactly what got missed. Do not let an intermediate
				// step's Finish silence a real cancellation; clear the
				// stale mid-step label so the envelope reports the actual
				// outcome (buildRunResult falls back to "canceled" for an
				// empty reason) instead of a misleading "tool_use" success.
				s.finalReason = ""
			}
		}
	}

	if s.mode == RunModeJSON || s.captureResult {
		// Re-fetch the session row so the usage delta reflects
		// the writes the agent made during the run.
		freshSess, usageErr := s.env.Sessions().Get(finalCtx, s.sess.ID)
		deltaTokens := int64(0)
		deltaCost := float64(0)
		if usageErr != nil {
			slog.Warn("run: failed to read session usage for the JSON envelope; reporting zero deltas", "session", s.sess.ID, "err", usageErr)
		} else {
			deltaTokens = freshSess.PromptTokens + freshSess.CompletionTokens - s.tokensBefore
			// #1130: the cost delta is the SUBTREE spend window (own +
			// delegation children), matching costBefore's SubtreeSpent read.
			// A failed before- or after-read reports ZERO instead of the
			// whole history.
			spentNow, spentErr := s.env.Sessions().SubtreeSpent(finalCtx, s.sess.ID)
			if spentErr != nil {
				slog.Warn("run: failed to read session budget for the JSON envelope; reporting zero delta", "session", s.sess.ID, "err", spentErr)
			} else if s.costBeforeKnown {
				deltaCost = spentNow - s.costBefore
			}
			if deltaTokens < 0 {
				slog.Warn("run: session token usage moved backwards; reporting zero delta", "session", s.sess.ID, "before", s.tokensBefore, "after", freshSess.PromptTokens+freshSess.CompletionTokens)
				deltaTokens = 0
			}
			if deltaCost < 0 {
				slog.Warn("run: session cost moved backwards; reporting zero delta", "session", s.sess.ID, "before", s.costBefore, "after", spentNow)
				deltaCost = 0
			}
		}
		// Fork patch (orchestrator UX): when the caller asked
		// for JSON, defang the persistent "model wrapped its
		// final JSON in a ```json fence and added prose" case
		// here so wrappers can pipe final_text straight into
		// jq. The original is preserved in assistant_notes.
		//
		// Fork patch (orchestrator UX): stripAndExtractJSON handles
		// the common fast-model failure mode: prose preamble + JSON,
		// or even multiple JSON values separated by prose (observed
		// with GLM-5-turbo). Returns a wrapped JSON array when N≥2
		// valid values are found, a single value for N=1, and
		// ErrInvalidStripJSON for N=0 (original text preserved in
		// final_text so the orchestrator can inspect what the model
		// actually said).
		finalTextOut := s.finalText
		assistantNotes := ""
		strippedBytes := 0
		stripErr := ""
		stripErrReason := ""
		if !isCanceled && s.overrides.StripJSONFences && s.finalReason != "error" && s.finalReason != "canceled" {
			cleaned, notes, vErr := review.StripAndExtractJSON(s.finalText)
			finalTextOut = cleaned
			assistantNotes = notes
			strippedBytes = len(s.finalText) - len(cleaned)
			if strippedBytes < 0 {
				strippedBytes = 0
			}
			if vErr != nil {
				stripErr = vErr.Error()
				stripErrReason = "invalid_json"
			}
		}
		// Fork patch (orchestrator UX): sub-agent aggregation.
		// session-#3 (2026-05-17) feedback measured a 7×
		// reduction where parent collapsed sub-agent outputs
		// into a one-paragraph wrap-up. Two responses:
		//
		// 1. ALWAYS-ON warning when reduction ratio is bad
		//    (≥3 sub-agents emitted output AND final_text is
		//    <40% of their combined chars). Operator sees it
		//    in envelope.warnings without flipping a flag.
		// 2. OPT-IN --aggregation=attach: collect each
		//    sub-agent's last assistant text into
		//    envelope.SubAgentOutputs so the orchestrator
		//    recovers the lost detail.
		var subOutputs []review.SubAgentOutput
		var reductionWarning string
		subAgentCalls := s.toolCallCounts["agent"] + s.toolCallCounts["agentic_fetch"]
		if subAgentCalls > 0 {
			count, totalChars := s.host.SubAgentSummaryStats(finalCtx, s.sess.ID)
			if count >= 2 && totalChars > 0 {
				parentChars := len(finalTextOut)
				ratio := float64(parentChars) / float64(totalChars)
				if ratio < 0.4 {
					reductionWarning = fmt.Sprintf(
						"reduction-loss: final_text is %d chars (%.0f%% of %d combined sub-agent chars across %d sub-session(s)). The parent likely summarised away detail. Re-run with --aggregation=attach or --aggregation=concat to recover; or query the sub-sessions directly.",
						parentChars, ratio*100, totalChars, count,
					)
				}
			}
		}
		if s.overrides.AggregationMode == "attach" {
			subOutputs = s.host.CollectSubAgentOutputs(finalCtx, s.sess.ID)
		}
		summary := review.BuildRunResult(
			s.sess.ID, finalTextOut, assistantNotes, s.finalReason, runErr, isCanceled,
			s.toolCallCounts,
			deltaTokens,
			deltaCost,
			time.Since(s.runStart),
			s.finalErrTitle, s.finalErrDetails,
			strippedBytes, stripErr, stripErrReason,
			subOutputs, reductionWarning,
		)
		if s.reconciliationDiagnostic != "" {
			summary.Warnings = append(summary.Warnings, s.reconciliationDiagnostic)
		}
		// Per-message token/cache accounting for the session (task
		// #480). Best-effort: an orchestrator losing statistics must
		// never turn a successful run into a failed one.
		if report, uErr := s.usageBySession(); uErr != nil {
			slog.Warn("run: failed to read per-message usage for the JSON envelope", "session", s.sess.ID, "err", uErr)
		} else {
			summary.Usage.Session = review.BuildSessionUsageInfo(report)
		}
		// Fork patch: batch 8 — surface orphan partial text.
		if partial := s.host.FindOrphanPartial(finalCtx, s.sess.ID); partial != nil {
			summary.RecoveredPartial = partial
			summary.Warnings = append(summary.Warnings, fmt.Sprintf(
				"recovered %d chars of partial assistant text from session %s — model run was interrupted",
				partial.Chars, s.sess.ID,
			))
		}
		*s.hookExitReason = summary.ExitReason
		if review.RunFailed(s.finalReason, runErr, isCanceled) {
			return &summary, &review.RunIncompleteError{Reason: summary.ExitReason, Detail: summary.Error, Cause: runErr}
		}
		return &summary, nil
	}

	if runErr != nil {
		if guidance := review.SessionBusyGuidance(s.sess.ID, runErr); guidance != "" {
			slog.Warn("Non-interactive run rejected because session is already locked",
				"session_id", s.sess.ID,
				"guidance", guidance,
				"err", runErr)
			fmt.Fprintf(s.stderr, "\n%s\n\n", guidance)
		}
		// Peak-hours refusal carries multiline orchestrator
		// guidance (RESUME AT + don't-retry instructions) that
		// fang's ERROR box truncates at the first newline. Print
		// the guidance to stderr separately BEFORE the ERROR box
		// so the operator / orchestrator actually sees it.
		// Reuses agent.PeakHoursGuidance so the stderr text stays
		// identical to the DB finish-message details recorded by peakHoursStoppedFinishText (sessions why / diff, etc.).
		var peakErr *usage.PeakHoursError
		if errors.As(runErr, &peakErr) {
			fmt.Fprintf(s.stderr, "\n%s\n\n", usage.PeakHoursGuidance(peakErr))
		}
		if isCanceled {
			slog.Debug("Non-interactive: agent processing cancelled", "session_id", s.sess.ID)
			*s.hookExitReason = "cancelled"
			return nil, review.CancelledRunError(runErr, s.finalReason, s.finalErrTitle, s.finalErrDetails)
		}
		*s.hookExitReason = "error"
		var incompleteErr *retrycls.IncompleteStreamError
		if errors.As(runErr, &incompleteErr) {
			*s.hookExitReason = "incomplete_stream"
		}
		return nil, fmt.Errorf("agent processing failed: %w", runErr)
	}
	// runErr == nil, but the turn may still have ended in-band on an
	// error / canceled / max_tokens finish — not a clean completion,
	// so exit non-zero (the final text is already on stdout).
	if review.RunFailed(s.finalReason, runErr, isCanceled) {
		reason := s.finalReason
		if reason == "" {
			reason = "error"
		}
		if reason == "error" && s.finalErrTitle == retrycls.IncompleteStreamFinishTitle {
			reason = "incomplete_stream"
		}
		*s.hookExitReason = reason
		detail := s.finalErrTitle
		if s.finalErrDetails != "" {
			if detail != "" {
				detail += ": "
			}
			detail += s.finalErrDetails
		}
		return nil, &review.RunIncompleteError{Reason: reason, Detail: detail}
	}
	*s.hookExitReason = "stop"
	return nil, nil
}
