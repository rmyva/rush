package app

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/clibridge"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/usage"
	"github.com/PHPCraftdream/rush/internal/app/appbatch"
	"github.com/PHPCraftdream/rush/internal/app/apprun"
	batchsession "github.com/PHPCraftdream/rush/internal/session"
	sessionservice "github.com/PHPCraftdream/rush/internal/session/service"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	sessionnotice "github.com/PHPCraftdream/rush/internal/session/state/sessionnotice"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// sleepOrCtxDone sleeps for d, or returns false early if ctx is done first.
func sleepOrCtxDone(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// retryTransientRead paces a transient store-read failure of the CLI loop: nil
// after a pause means retry; the error ends the run once the failures outlast
// cliDBErrorRetryOverallLimit (or the run's context is done).
func (l *cliLoop) retryTransientRead(start *time.Time, what string, err error) error {
	if start.IsZero() {
		*start = time.Now()
	}
	if time.Since(*start) > cliDBErrorRetryOverallLimit {
		fmt.Fprintf(l.errOut(), "rush run: session %q's %s been unreadable for %s (%s); giving up\n",
			l.sessionID, what, cliDBErrorRetryOverallLimit, err)
		return err
	}
	if !sleepOrCtxDone(l.ctx, cliDBRetryPause) {
		return l.ctx.Err()
	}
	return nil
}

// cliOpenWorkNamed bounds how many running rows one heartbeat line names.
const cliOpenWorkNamed = 3

// reviewerDue reports that the run ended clean and the automatic reviewer pass
// is configured and has not run yet: it runs at most once per invocation, as an
// ordinary turn, when the scope closed (never inside a Drain, R3C-1). Same
// conditions as the in-ExecuteRun pass of non-loop callers; the loop has no
// credentials.
func (l *cliLoop) reviewerDue() bool {
	return !l.reviewerDone && l.runErr == nil && l.final != nil && l.ctx.Err() == nil &&
		apprun.ShouldRunReviewerPass(l.overrides.ModelRole, l.env.Config.Config())
}

func hasNoReplay(err error) bool {
	var marker interface{ NoReplay() bool }
	return errors.As(err, &marker) && marker.NoReplay()
}

// describeOpenWork names what the wait heartbeat is waiting on (ASYNC-10: any
// "why is it waiting" answer names the concrete task): the session's own
// running rows -- tool, tool_call_id, the delegated child and the host that
// runs it (this process, or another one with its pid and liveness). A read
// failure or an empty answer (the row finished a moment ago) falls back to
// the generic wording; it is display only.
func (l *cliLoop) describeOpenWork() string {
	const generic = "a running job/delegation, a host that is not provably dead, or an open wake schedule"
	// Stage 5a: the once schedule the run is held open for (empty without).
	var schedule []string
	if clause := l.describeOnceWake(); clause != "" {
		schedule = append(schedule, clause)
	}
	if l.host == nil {
		if len(schedule) > 0 {
			return strings.Join(schedule, "; ")
		}
		return generic
	}
	return l.describeOpenWorkBatch(schedule, generic)
}

// describeOpenWorkBatch renders the wait heartbeat's open-work answer: live
// work is read from batch_nodes only (BatchLiveForOwner) and host liveness
// from the shared, non-acquiring lock probe. Display only, with the same
// generic-wording fallback.
func (l *cliLoop) describeOpenWorkBatch(schedule []string, generic string) string {
	writer := l.host.batchCutoverWriter()
	if writer == nil {
		return joinOpenWork(schedule, generic)
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(l.ctx), 2*time.Second)
	defer cancel()
	readQ := db.New(l.host.batchCutoverReader(writer))
	reader := batchsession.RouteBatchLiveReader(batchsession.NewBatchLiveReader(readQ, l.env.DataDir()), l.env.Sessions())
	// TxStarter: every live read runs in ONE read-only tx on the writer.
	reader.TxStarter = writer
	res := reader.BatchLiveForOwner(ctx, l.sessionID)
	if res.Err != nil || len(res.Own) == 0 {
		return joinOpenWork(schedule, generic)
	}
	parts := append(schedule, make([]string, 0, cliOpenWorkNamed)...)
	for i, n := range res.Own {
		if i == cliOpenWorkNamed {
			parts = append(parts, fmt.Sprintf("%d more", len(res.Own)-cliOpenWorkNamed))
			break
		}
		what := pt2SoleTaskLabel(ctx, readQ, n)
		if what == "" {
			what = n.TaskKind
		}
		if what == "" {
			what = n.Kind
		}
		part := fmt.Sprintf("%s %q", what, n.ToolCallID)
		if n.ChildSessionID != "" {
			part += fmt.Sprintf(" (child session %s)", n.ChildSessionID)
		}
		part += " on " + describeBatchHost(ctx, readQ, l.env.DataDir(), n.HostID, n.HostStatus)
		parts = append(parts, part)
	}
	return strings.Join(parts, "; ")
}

// describeBatchHost renders a batch node's host: this process, or "host
// <id> (PID n, <status>)" for another one -- the PID is the retained
// display-only async_hosts row (written by every host registration,
// flag-independent), "host <id> (<status>)" when no row is readable. The
// reader's probe verdict is re-probed only if it could not decide. Display
// only; a host-read failure never changes the verdict.
func describeBatchHost(ctx context.Context, q *db.Queries, dataDir, hostID string, st sessionhosts.HostLockStatus) string {
	if sessionhosts.IsOwnHostID(hostID) {
		return "this process"
	}
	if st == batchsession.HostStatusUnknown && dataDir != "" {
		if s, err := sessionhosts.ProbeHostShared(dataDir, hostID); err == nil {
			st = s
		}
	}
	desc := "host " + hostID
	pid := int64(0)
	if h, err := q.GetAsyncHostRow(ctx, hostID); err == nil {
		pid = h.Pid
	}
	if pid > 0 {
		return fmt.Sprintf("%s (PID %d, %s)", desc, pid, st)
	}
	return fmt.Sprintf("%s (%s)", desc, st)
}

// joinOpenWork is the shared schedule-plus-fallback join.
func joinOpenWork(schedule []string, generic string) string {
	if len(schedule) > 0 {
		return strings.Join(schedule, "; ")
	}
	return generic
}

// pt2SoleTaskLabel resolves the meaningful label of one live batch root:
// the sole direct task child's task kind when the root wraps exactly one
// task (the one-task delegation wrapper), the empty string otherwise.
// Multi-task and nested-batch roots keep the structural label; a read
// failure falls back to it too. Read only, display only.
func pt2SoleTaskLabel(ctx context.Context, q *db.Queries, n batchsession.BatchLiveNode) string {
	children, err := q.ListBatchChildren(ctx, db.ListBatchChildrenParams{
		RootID:         n.Ref.RootID,
		ParentID:       sql.NullString{String: n.Ref.RootID, Valid: true},
		OwnerSessionID: n.SessionID,
	})
	if err != nil {
		return ""
	}
	label := ""
	for _, c := range children {
		if c.Kind != "task" || label != "" {
			return ""
		}
		label = c.TaskKind.String
	}
	return label
}

// stopError is the run's end by its own limits or by the operator (nil when
// neither applies): --max-cost compares the SUBTREE BUDGET (#1130: own +
// delegation children, minus the reset base — the same query the agent's
// enforceRunawayCaps runs), --max-tokens compares the root row's token
// snapshots (per-node counters, not tree-summed). Both are read before every
// paid turn and at every wake of a wait on running work or on the launch
// gate (at least every 5s), so a crossed cap or a cancel takes effect within
// one step, not when the awaited work ends (R7C-1, R8B-3): a delegated child
// charges its own cost_self the moment it spends, and the next budget read
// sees it. The exit goes through exitPrecheck: envelope, ended_reason,
// --on-finish, and the caller's Shutdown cancels the run's jobs as Ctrl-C does.
func (l *cliLoop) stopError() error {
	if l.overrides.MaxCost > 0 || l.overrides.MaxTokens > 0 {
		if sess, err := l.env.Sessions().Get(l.ctx, l.sessionID); err == nil {
			if capErr := l.capExceeded(sess); capErr != nil {
				return capErr
			}
			if sess.CancelRequested {
				return l.cancelRequestedError()
			}
			return nil
		}
	}
	return l.cancelError()
}

// cancelError is the run's end by `sessions cancel` (nil when none is pending).
func (l *cliLoop) cancelError() error {
	if canceled, err := l.env.Sessions().IsCancelRequested(l.ctx, l.sessionID); err == nil && canceled {
		return l.cancelRequestedError()
	}
	return nil
}

func (l *cliLoop) cancelRequestedError() error {
	return &runIncompleteError{Reason: "canceled", Detail: fmt.Sprintf("session %s cancelled by user", l.sessionID)}
}

// capError reports the run's --max-cost/--max-tokens as exceeded, comparing
// the same quantities as the agent's enforceRunawayCaps (subtree budget for
// cost, root-row snapshots for tokens). A single-step turn that crosses a
// cap is not cut short (fantasy ignores the step callback's error), so the
// loop checks after every Drain too.
func (l *cliLoop) capError() error {
	if l.overrides.MaxCost <= 0 && l.overrides.MaxTokens <= 0 {
		return nil
	}
	sess, err := l.env.Sessions().Get(l.ctx, l.sessionID)
	if err != nil {
		return nil
	}
	return l.capExceeded(sess)
}

func (l *cliLoop) capExceeded(sess sessionservice.Session) error {
	if l.overrides.MaxCost > 0 {
		if budget, err := l.env.Sessions().SubtreeBudget(l.ctx, l.sessionID); err == nil && budget > l.overrides.MaxCost {
			return &runIncompleteError{Reason: "error", Detail: fmt.Sprintf(
				"session %s aborted: cost $%.4f exceeds max $%.4f", l.sessionID, budget, l.overrides.MaxCost)}
		}
		// A failed budget read is not an abort: like stopError's snapshot
		// read, a transient DB error is no evidence the cap is crossed.
	}
	if total := sess.PromptTokens + sess.CompletionTokens; l.overrides.MaxTokens > 0 && total > l.overrides.MaxTokens {
		return &runIncompleteError{Reason: "error", Detail: fmt.Sprintf(
			"session %s aborted: %d tokens exceeds max %d", l.sessionID, total, l.overrides.MaxTokens)}
	}
	return nil
}

// exitedCanceled reports that the run is ending "canceled": the envelope says
// so, or the error is an operator cancel, Ctrl-C or a deadline.
func exitedCanceled(final *RunResult, err error) bool {
	if final != nil && (final.ExitReason == "canceled" || final.ExitReason == "cancelled") {
		return true
	}
	var inc *runIncompleteError
	if errors.As(err, &inc) && (inc.Reason == "canceled" || inc.Reason == "cancelled") {
		return true
	}
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// clearHonouredCancel makes the operator's cancel request one-shot on the way
// out (R8A-2): when the run ends "canceled" the request has been honoured, and
// a flag left behind would abort the next web turn or takeover Drain on the
// session after its first step. It runs before the exit flush, on a context
// detached from the run's, best effort. A run that ends for any other reason
// (a refused first turn included) honoured nothing and leaves the flag to
// whoever owns it; Drain turns never clear it (TestRunNonInteractive_
// DrainKeepsCancelRequest), so the loop still sees a request that lands mid-Drain.
func (l *cliLoop) clearHonouredCancel(final *RunResult, err error) {
	if l.sessionID == "" || !exitedCanceled(final, err) {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(l.ctx), cleanupTimeout)
	defer cancel()
	if pending, readErr := l.env.Sessions().IsCancelRequested(ctx, l.sessionID); readErr != nil || !pending {
		return
	}
	if clearErr := l.env.Sessions().ClearCancelRequest(ctx, l.sessionID); clearErr != nil {
		slog.Warn("Failed to clear the honoured cancel request at loop exit", "session_id", l.sessionID, "err", clearErr)
	}
}

// cliTodoNudgeLimit bounds how many unfinished-todos reminders the loop may
// fire in a row without the todos changing (#A18), by analogy with the
// reaction chain guard's fuse (#1113): a model that answers every reminder
// with another announcement must not be prompted forever. The budget resets
// whenever the todos' (content,status) fingerprint changes.
const cliTodoNudgeLimit = 2

// todoNudgePrompt is the fixed user prompt of the unfinished-todos reminder
// turn (#A18). Like the reviewer pass's prompt it must steer to a concrete
// outcome, never to more announcements.
const todoNudgePrompt = `Your todo list still has unfinished items (pending or in_progress). Continue working on them now, or mark each finished item completed and remove each dropped item from the list, then end your turn with a summary of what is done and what remains. Do not end the turn while actionable work remains.`

// openTodos reads the session's todos and returns how many are pending or
// in_progress plus a fingerprint of their (content,status) pairs; a read
// failure is (0, "", err) and never fires a nudge.
func (l *cliLoop) openTodos() (count int, fingerprint string, err error) {
	sess, err := l.env.Sessions().Get(l.ctx, l.sessionID)
	if err != nil {
		return 0, "", err
	}
	var sb strings.Builder
	for _, td := range sess.Todos {
		if td.Status == sessionservice.TodoStatusCompleted {
			continue
		}
		count++
		sb.WriteString(td.Content)
		sb.WriteByte(0)
		sb.WriteString(string(td.Status))
		sb.WriteByte(0)
	}
	return count, sb.String(), nil
}

// todoNudgeDue decides whether the close path must first fire one
// unfinished-todos reminder turn (#A18). The budget resets when the todos
// changed since the previous nudge; once the budget is spent without
// progress the run is allowed to end, with a warning recorded at the exit.
func (l *cliLoop) todoNudgeDue() bool {
	if l.reportRecoveryTried || l.shouldRecoverEmptyReport(l.final, l.runErr) {
		return false
	}
	// A reminder turn already failed and was dropped (C9-4): no further
	// reminders fire.
	if l.nudgeFailed {
		return false
	}
	// The last turn ended on a question for the caller: the run exits with
	// awaiting_answer, and a reminder turn would bury the question under a
	// prompt the caller never sent.
	var asked *agent.AwaitingAnswerError
	if errors.As(l.runErr, &asked) {
		return false
	}
	// A peak-hours pause must not fire a reminder turn: the same refusal
	// would kill it and surface as a "todo reminder turn failed" error.
	// The reminder is skipped with a stderr note; the todos stay for the
	// resumed run.
	var peak *usage.PeakHoursError
	if errors.As(l.runErr, &peak) {
		fmt.Fprintf(l.errOut(), "rush run: session %q: todo reminder skipped — the provider is in its peak-hours window (%v); the todos stay for the resumed run\n", l.sessionID, peak)
		return false
	}
	n, fp, err := l.openTodos()
	if err != nil || n == 0 {
		return false
	}
	if fp != l.todoFingerprint {
		l.todoFingerprint = fp
		l.todoNudges = 0
	}
	if l.todoNudges >= cliTodoNudgeLimit {
		if !l.todosGaveUp {
			l.todosGaveUp = true
			fmt.Fprintf(l.errOut(), "rush run: session %q still has %d unfinished todo(s) after %d reminder(s); ending the run (see the envelope warning)\n", l.sessionID, n, l.todoNudges)
		}
		return false
	}
	l.todoNudges++
	return true
}

// nudgePhase runs one unfinished-todos reminder turn (#A18): a plain
// prompted turn on the executor's model, then back to decide -- the closed
// scope is re-read there, and the nudge fires again only if todos are still
// open and the budget allows. A reminder failure is dropped when a prior
// answer exists; an empty run may instead use the configured report recovery
// after a non-replayable provider failure. Cancellation, stop, queued
// reminders, and questions keep their own paths.
func (l *cliLoop) nudgePhase() cliStepResult {
	if err := l.stopError(); err != nil {
		final, exitErr := l.exitPrecheck(err)
		return cliStepResult{ev: evNudgeEnded, final: final, err: exitErr}
	}
	usageBefore := l.sessionUsage()
	l.flushQueuedUsage(usageBefore)
	result, buffered, err := l.runTodoNudgeTurn()
	if l.ctx.Err() != nil {
		final, exitErr := l.turnCanceled(result, buffered, err, usageBefore)
		return cliStepResult{ev: evNudgeEnded, final: final, err: exitErr}
	}
	// C9-4: an optional reminder that failed for its own reason is dropped
	// -- the executor's answer stands and no further reminders fire.
	var awaiting *agent.AwaitingAnswerError
	if err != nil && !errors.Is(err, ErrRunQueued) && !errors.As(err, &awaiting) {
		l.tot.add(result)
		if result == nil {
			l.tot.addSince(usageBefore, l.sessionUsage())
		}
		// A pending operator cancel or a crossed cap beats the drop: the run ends
		// through the normal stop exit, never as a success.
		if stopErr := l.stopError(); stopErr != nil {
			final, exitErr := l.exitPrecheck(stopErr)
			return cliStepResult{ev: evNudgeEnded, final: final, err: exitErr}
		}
		l.nudgeFailed = true
		if l.final != nil {
			l.final.Warnings = append(l.final.Warnings, fmt.Sprintf("todo reminder turn failed: %v", err))
		}
		// Preserve the historical drop behavior for ordinary reminder failures.
		// Only an eligible empty-answer NoReplay failure may reach report recovery.
		if l.shouldRecoverEmptyReport(result, err) {
			l.runErr, l.lastFailed = err, result
		}
		fmt.Fprintf(l.errOut(), "rush run: todo reminder turn failed: %v; the run keeps its last answer\n", err)
		l.streak = drainStreak{}
		return cliStepResult{ev: evNudgeAgain}
	}
	if done, exitErr := l.afterDrain(result, err, buffered, usageBefore); done {
		final, exitFinal := l.exit(exitErr, incompleteExitReason(exitErr))
		return cliStepResult{ev: evNudgeEnded, final: final, err: exitFinal}
	}
	return cliStepResult{ev: evNudgeAgain}
}

// runTodoNudgeTurn runs the reminder as an ordinary prompted turn (not a
// Drain: the reminder is a real user message, on the executor's model
// unless the reviewer pass already ran).
func (l *cliLoop) runTodoNudgeTurn() (*RunResult, *bytes.Buffer, error) {
	buffered, turnOutput := l.turnSink()
	// The loop-private controls travel through the exported control API
	// (design §3.3).
	req := RunRequest{
		Prompt: todoNudgePrompt, Overrides: l.turnOverrides, Mode: l.mode,
		ContinueSessionID: l.sessionID,
		Origin:            l.overrides.Origin, Stdout: turnOutput, Stderr: l.errOut(),
		HideSpinner: l.hideSpinner,
	}
	req.SetLoopControls(RunLoopControls{
		CaptureResult:     true,
		LoopTurn:          true,
		NudgeTurn:         true,
		DeferReviewer:     true,
		ReviewerConfig:    l.reviewerDone,
		OnSessionResolved: l.claim,
	})
	result, err := l.host.executeRun(l.ctx, req)
	if cliLoopTurnDoneSeam != nil {
		cliLoopTurnDoneSeam()
	}
	return result, buffered, err
}

// Stage 5a: the wake-schedule side of the CLI lifetime (operator decisions,
// docs/plans/2026-09-24-agent-wakes-and-async-job-control.md sec.5): an
// ACTIVE once schedule (await_tasks' max_wait timer only beside live work)
// holds the run open (CLIScopeState.OnceWakeOpen ->
// WorkOpen), an ACTIVE loop schedule never does -- when the loop's scope
// closes with nothing else open, the session's loop schedules are cancelled
// so the process cannot be kept alive by, or leave behind, an endless timer.
// A Ctrl-C/--timeout/`sessions cancel` exit is NOT a scope close: the
// schedules stay in the DB and fire when any host of that DB runs.

// cancelLoopSchedulesAtClose cancels the session's ACTIVE loop schedules at
// the ordinary scope-closed exit: one stderr line, one envelope warning
// (loopTotals.extraWarnings, so the flush carries it). Best effort on a
// detached context: a cancel failure is logged and never turns a clean end
// into an error. Once schedules are never touched (they hold the process,
// so a scope close cannot be happening while one is open) and other
// sessions' schedules are out of reach (the store API is owner-checked).
//
// It runs at EVERY scope close, not once per run: a reminder or reviewer turn
// that follows a close can create a loop schedule of its own (C9-3), and the
// next close must cancel that one too. A close with nothing to cancel is
// silent.
func (l *cliLoop) cancelLoopSchedulesAtClose() {
	canceler, ok := l.source.(agent.LoopWakeCanceler)
	if !ok || l.sessionID == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(l.ctx), cleanupTimeout)
	defer cancel()
	n, err := canceler.CancelLoopWakeSchedules(ctx, l.sessionID)
	if err != nil {
		fmt.Fprintf(l.errOut(), "rush run: session %q: cancelling the loop schedules at run end failed: %v\n", l.sessionID, err)
		return
	}
	if n == 0 {
		return
	}
	text := fmt.Sprintf("%d loop schedule(s) cancelled at run end", n)
	fmt.Fprintf(l.errOut(), "rush run: session %q: %s\n", l.sessionID, text)
	l.tot.extraWarnings = append(l.tot.extraWarnings, text)
}

// describeOnceWake renders the schedule clause of the wait heartbeat:
// what fires, when, in how long -- the same concrete-naming rule as the
// running-work clause (ASYNC-10).
func (l *cliLoop) describeOnceWake() string {
	s := l.lastScope
	if !s.OnceWakeOpen {
		return ""
	}
	in := "now"
	if d := time.Until(s.OnceWakeAt); d > 0 {
		in = "in " + d.Round(time.Second).String()
	}
	return fmt.Sprintf("wake schedule %s at %s (%s)", s.OnceWakeID,
		s.OnceWakeAt.Local().Format("15:04:05"), in)
}

// Тестовый барьер после scope read, перед ожиданием hint; production оставляет nil.
var cliLoopInterruptWaitSeam func()

// Queue остаётся единственным владельцем исполнения; CLI забирает его результат.
func (l *cliLoop) runWaitingInterrupt(messageID string) error {
	if l.env.Pump() == nil {
		return fmt.Errorf("rush run: interrupt requires the durable run queue")
	}
	before := l.sessionUsage()
	if err := l.host.drainPendingBeforeRun(l.ctx, l.sessionID, l.errOut()); err != nil {
		return err
	}
	if err := l.host.waitLocalOwnerReleased(l.ctx, l.sessionID, l.errOut()); err != nil {
		return err
	}
	msgs, err := l.env.Messages().List(l.ctx, l.sessionID)
	if err != nil {
		return fmt.Errorf("rush run: read interrupt outcome: %w", err)
	}
	anchor := -1
	for i := range msgs {
		if msgs[i].ID == messageID {
			anchor = i
			break
		}
	}
	if anchor < 0 {
		return fmt.Errorf("rush run: accepted interrupt message is unavailable")
	}
	var final *message.Message
	counts := make(map[string]int)
	for i := anchor + 1; i < len(msgs); i++ {
		if msgs[i].Role != message.Assistant {
			continue
		}
		for _, call := range msgs[i].ToolCalls() {
			counts[call.Name]++
		}
		if msgs[i].IsFinished() {
			final = &msgs[i]
		}
	}
	if final == nil {
		return fmt.Errorf("rush run: interrupt finished without a completed assistant message")
	}
	text, notes := final.FullText(), ""
	stripped, stripError, stripReason := 0, "", ""
	if l.overrides.StripJSONFences {
		var stripErr error
		text, notes, stripErr = stripAndExtractJSON(text)
		stripped = max(len(final.FullText())-len(text), 0)
		if stripErr != nil {
			stripError, stripReason = stripErr.Error(), "invalid_json"
		}
	}
	after := l.sessionUsage()
	tokens, cost := int64(0), float64(0)
	if before.ok && after.ok {
		tokens = max(after.tokens-before.tokens, 0)
		cost = max(after.cost-before.cost, 0)
	}
	var subOutputs []SubAgentOutput
	if l.overrides.AggregationMode == "attach" {
		subOutputs = l.host.collectSubAgentOutputs(l.ctx, l.sessionID)
	}
	result := buildRunResult(l.sessionID, text, notes, string(final.FinishReason()), nil, false, counts, tokens, cost, time.Since(l.started), "", "", stripped, stripError, stripReason, subOutputs, "")
	if usage, err := l.env.Messages().UsageBySession(l.ctx, l.sessionID); err == nil {
		result.Usage.Session = buildSessionUsageInfo(usage)
	}
	l.flushQueuedUsage(before)
	l.tot.add(&result)
	l.final, l.lastBuffered = &result, bytes.NewBufferString(text)
	if l.mode == RunModeStream {
		if _, err := fmt.Fprint(l.output, text); err != nil {
			return err
		}
	}
	l.runErr, l.lastFailed = nil, nil
	l.streak = drainStreak{}
	l.reviewerDone = false
	l.reviewBasis = l.host.captureReviewBasis(l.ctx, l.overrides.ModelRole, msgs[anchor].FullText(), l.started)
	return nil
}

type cliQuotaStop struct {
	cause              error
	reset              time.Time
	terminal           map[string]bool
	snapshotIncomplete bool
}

func (l *cliLoop) latchQuota(err error) {
	if l.quota != nil || !clibridge.IsHardQuotaLimit(err) {
		return
	}
	reset, _ := usage.QuotaLimitResetTime(err, l.now())
	l.quota = &cliQuotaStop{cause: err, reset: reset, terminal: map[string]bool{}}
	l.snapshotQuotaTerminal()
	fmt.Fprintf(l.errOut(), "rush run: session %q: hard provider quota exhausted; no further own turns; waiting only for active work\n", l.sessionID)
}

func (l *cliLoop) quotaPhase() cliStepResult {
	src, ok := l.source.(clibridge.CLIActiveWorkSource)
	if !ok {
		final, err := l.exit(fmt.Errorf("provider quota exhausted: active work reader unavailable: %w", l.quota.cause), "provider_limit")
		return cliStepResult{ev: evScopeStop, final: final, err: err}
	}
	var dbErrorRetryStart time.Time
	for {
		if err := l.stopError(); err != nil {
			final, exitErr := l.exitPrecheck(err)
			return cliStepResult{ev: evScopeStop, final: final, err: exitErr}
		}
		var active bool
		var err error
		if l.quota.snapshotIncomplete {
			l.snapshotQuotaTerminal()
			if l.quota.snapshotIncomplete {
				err = fmt.Errorf("quota terminal snapshot read incomplete")
			}
		}
		if err == nil {
			active, err = src.CLIActiveWork(l.ctx, l.sessionID)
			if cliQuotaActiveWorkSeam != nil {
				active, err = cliQuotaActiveWorkSeam(active, err)
			}
		}
		if err != nil {
			slog.Warn("rush run: active work check failed; retrying", "session_id", l.sessionID, "err", err)
			if dbErrorRetryStart.IsZero() {
				dbErrorRetryStart = time.Now()
			}
			if time.Since(dbErrorRetryStart) > cliDBErrorRetryOverallLimit {
				fmt.Fprintf(l.errOut(), "rush run: session %q's active work database has been unreadable for %s (%s); giving up\n", l.sessionID, cliDBErrorRetryOverallLimit, err)
				final, exitErr := l.exitWait(err)
				return cliStepResult{ev: evScopeWaitErr, final: final, err: exitErr}
			}
			if !sleepOrCtxDone(l.ctx, cliDBRetryPause) {
				final, exitErr := l.exitWait(l.ctx.Err())
				return cliStepResult{ev: evScopeWaitErr, final: final, err: exitErr}
			}
			continue
		}
		dbErrorRetryStart = time.Time{}
		if !active {
			break
		}
		if now := time.Now(); l.lastOpenScopeNotice.IsZero() || now.Sub(l.lastOpenScopeNotice) >= cliOpenScopeWaitNoticeInterval {
			l.lastOpenScopeNotice = now
			fmt.Fprintf(l.errOut(), "rush run: session %q still has active work after provider quota exhaustion; waiting on %s\n", l.sessionID, l.describeOpenWork())
		}
		l.source.WaitForHint(l.ctx, l.sessionID, time.Now().Add(time.Second))
	}
	if step, handled := l.quotaWaitPhase(); handled {
		return step
	}
	l.cancelLoopSchedulesAtClose()
	if l.final == nil {
		l.final = &RunResult{SessionID: l.sessionID, ToolCalls: []ToolCallStat{}}
	}
	l.final.ResumeCommand = fmt.Sprintf("rush run --role %s --session %s", l.resumeRole(), l.sessionID)
	if !l.quota.reset.IsZero() {
		l.final.QuotaResetAt = l.quota.reset.Format(time.RFC3339)
	}
	rows, incomplete, err := l.quotaJobsInTree(l.ctx)
	if err != nil {
		final, exitErr := l.exitWait(err)
		return cliStepResult{ev: evScopeWaitErr, final: final, err: exitErr}
	}
	if incomplete {
		final, err := l.exitWait(fmt.Errorf("quota exit: finished work read incomplete"))
		return cliStepResult{ev: evScopeWaitErr, final: final, err: err}
	}
	children := map[string]bool{}
	for _, row := range rows {
		// A job that finished during the quota wait exports even when its
		// root's announcement has not landed yet: the exit would otherwise
		// drop the result. The latch snapshot excludes jobs terminal at the
		// latch (see quotaRowExports).
		if quotaRowExports(row, l.quota.terminal) {
			l.final.FinishedWork = append(l.final.FinishedWork, FinishedWork{SessionID: row.OwnerSessionID, JobID: row.ToolCallID, State: row.State, Result: row.Result})
		}
		if row.ChildSessionID != "" {
			children[row.ChildSessionID] = true
		}
	}
	childIDs := make([]string, 0, len(children))
	for child := range children {
		childIDs = append(childIDs, child)
	}
	slices.Sort(childIDs)
	questions := make(map[string]sessionnotice.ChildQuestion)
	writer := l.host.batchCutoverWriter()
	facts := agent.NewBatchCutoverNodeFacts(batchsession.NewBatchStoreWithReader(writer, l.host.batchCutoverReader(writer)).Routed(l.env.Sessions()), nil, writer)
	owners := make(map[string]bool)
	for _, row := range rows {
		if row.OwnerSessionID != "" {
			owners[row.OwnerSessionID] = true
		}
	}
	for owner := range owners {
		held, heldErr := facts.LiveHeldQuestions(l.ctx, owner)
		if heldErr != nil {
			final, exitErr := l.exitWait(heldErr)
			return cliStepResult{ev: evScopeWaitErr, final: final, err: exitErr}
		}
		for _, heldRow := range held {
			var noticeText string
			err := l.host.batchCutoverWriter().QueryRowContext(l.ctx, `SELECT text FROM session_notices WHERE id = ?1 AND owner = ?2 AND kind = ?3 AND delivery IN ('pending','done') AND wake = 1 AND reacted = 0`, heldRow.ID, owner, sessionnotice.NoticeKindChildQuestion).Scan(&noticeText)
			if err != nil {
				if errors.Is(err, sql.ErrNoRows) {
					continue
				}
				final, exitErr := l.exitWait(err)
				return cliStepResult{ev: evScopeWaitErr, final: final, err: exitErr}
			}
			question, ok := sessionnotice.ParseBatchChildQuestionNotice(noticeText)
			if ok && question.NodeID == heldRow.NodeID && question.ChildSessionID == heldRow.ChildSessionID {
				question.Question = quotaQuestionText(noticeText)
				questions[question.ChildSessionID] = question
			}
		}
	}
	for _, child := range childIDs {
		if question, ok := questions[child]; ok {
			l.final.PendingChildQuestions = append(l.final.PendingChildQuestions, PendingChildQuestion{SessionID: child, Title: question.Question, Details: question.Question})
		}
	}
	l.tot.subAgentOutputs = l.host.collectSubAgentOutputs(l.ctx, l.sessionID)
	text := "Hard provider quota exhausted: " + l.quota.cause.Error()
	if l.final.QuotaResetAt != "" {
		// The envelope keeps the provider's offset; a reader of the text needs local time.
		text += "\nLimit resets: " + l.quota.reset.In(usage.DisplayZone()).Format("2006-01-02 15:04:05 -07:00") + " (local time)"
	}
	text += "\nResume: " + l.final.ResumeCommand
	text += "\nOwn once schedules were ignored for this run and remain persisted; they may fire on a later host."
	fmt.Fprintln(l.errOut(), text)
	for _, work := range l.final.FinishedWork {
		fmt.Fprintf(l.errOut(), "Finished %s/%s (%s): %s\n", work.SessionID, work.JobID, work.State, work.Result)
	}
	for _, q := range l.final.PendingChildQuestions {
		fmt.Fprintf(l.errOut(), "Pending child question %s: %s\n%s\n", q.SessionID, q.Title, q.Details)
	}
	l.tot.extraWarnings = append(l.tot.extraWarnings, "Own once schedules ignored for this run; persisted schedules may fire on a later host.")
	final, err := l.exit(&runIncompleteError{Reason: "provider_limit", Detail: text, Cause: l.quota.cause}, "provider_limit")
	return cliStepResult{ev: evScopeStop, final: final, err: err}
}

func quotaQuestionText(notice string) string {
	const prefix = "SUB-AGENT QUESTION: "
	i := strings.Index(notice, prefix)
	if i < 0 {
		return ""
	}
	text := notice[i+len(prefix):]
	if j := strings.LastIndex(text, "\nAnswer with inject_agent"); j >= 0 {
		text = text[:j]
	}
	return text
}

// cliQuotaActiveWorkSeam injects read failures in real-loop tests only.
var cliQuotaActiveWorkSeam func(bool, error) (bool, error)

func (l *cliLoop) snapshotQuotaTerminal() {
	rows, incomplete, err := l.quotaJobsInTree(l.ctx)
	l.quota.snapshotIncomplete = incomplete || err != nil
	if l.quota.snapshotIncomplete {
		return
	}
	for _, row := range rows {
		if l.quotaTerminalState(row.State) {
			l.quota.terminal[row.Key] = true
		}
	}
}

// quotaJobsInTree reads the finished-work rows of the session's tree: the
// batch root/node walk (batchFinishedWork in app_batch_cutover_facts.go).
func (l *cliLoop) quotaJobsInTree(ctx context.Context) ([]appbatch.QuotaWorkRow, bool, error) {
	return l.host.batchFinishedWork(ctx, l.sessionID)
}

// quotaRowTerminal is the terminal predicate: the terminal node state set
// (a pending/starting/cancelling node is not finished).
func quotaRowTerminal(state string) bool {
	switch state {
	case "completed", "failed", "cancelled", "timed_out", "interrupted", "skipped":
		return true
	}
	return false
}

// quotaRowExports is the finished-work export predicate of the quota exit:
// the row is terminal now and was not already terminal at the quota latch
// (terminalAtLatch dedupes on the root/node key). The root's announced flag
// is deliberately NOT required: a root created from a model tool call has
// its announcement set by an asynchronous step, which is not guaranteed to
// have landed when the pending-question exit fires (CI dump: the bash root
// was completed with announced=false, and the envelope was written about
// 0.3 s before that dump).
func quotaRowExports(row appbatch.QuotaWorkRow, terminalAtLatch map[string]bool) bool {
	return quotaRowTerminal(row.State) && !terminalAtLatch[row.Key]
}

// quotaTerminalState is the loop's view of quotaRowTerminal.
func (l *cliLoop) quotaTerminalState(state string) bool {
	return quotaRowTerminal(state)
}

// resumeRole returns the active role used to reproduce this run.
func (l *cliLoop) resumeRole() string {
	return runResumeRole(runRoleName(l.overrides))
}

// noticePaced prints one stderr line per failed attempt, naming the error and
// when the retry comes (R3C-8): the wait can last up to two minutes. A refusal
// has its own line (afterDrain) and clears failedAttempt.
func (l *cliLoop) noticePaced(state agent.CLIScopeState) {
	if l.streak.failed == nil || state.RetryAt.IsZero() || state.RetryAt.Equal(l.streak.pacedNoticeAt) {
		return
	}
	l.streak.pacedNoticeAt = state.RetryAt
	fmt.Fprintf(l.errOut(), "rush run: session %q: the reaction turn failed (%v); retrying at %s\n",
		l.sessionID, l.streak.failed, state.RetryAt.Format(time.RFC3339))
}

func (l *cliLoop) shouldRecoverEmptyReport(result *RunResult, err error) bool {
	if result == nil || err == nil || strings.TrimSpace(result.FinalText) != "" || l.reportRetryRemaining <= 0 || !hasNoReplay(err) {
		return false
	}
	if l.final != nil && strings.TrimSpace(l.final.FinalText) != "" {
		return false
	}
	if resultToolCallCount(result) > 0 {
		return true
	}
	for _, count := range l.tot.counts {
		if count > 0 {
			return true
		}
	}
	return false
}

func resultToolCallCount(result *RunResult) int {
	if result == nil {
		return 0
	}
	count := 0
	for _, call := range result.ToolCalls {
		count += call.Count
	}
	return count
}
