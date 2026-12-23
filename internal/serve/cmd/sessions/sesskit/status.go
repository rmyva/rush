package sesskit

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/session"
	sessionfacts "github.com/PHPCraftdream/rush/internal/session/state/sessionfacts"
	sessionnotice "github.com/PHPCraftdream/rush/internal/session/state/sessionnotice"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
)

// endedReasonPeakHours is the ended_reason a provider peak-hours pause
// records when a run stops because the provider is inside its peak-hours
// window. It is a pause, not a completion, so every surface renders it as
// paused rather than done.
const EndedReasonPeakHours = "peak_hours"

// sessionStatusLabel renders the classifier's verdict into the STATUS word
// the sessions surfaces print ("running" / "delegating" / "crashed" / "done"
// / "paused: provider peak hours" / an unknown ended_reason verbatim; "" =
// at rest). recordedEnd is the session row's ended_reason read alongside the
// verdict: while live work keeps the session open the classifier
// deliberately ignores a recorded end (classifier decision 4), and without
// this parameter that recorded fact would be invisible in the status -- the
// exact "sessions list said running while sessions status reported a
// recorded exit" mismatch this file exists to close. Passing "" (the old
// verdict-only shape) keeps the plain word.
func SessionStatusLabel(v sessionfacts.ActivityVerdict, recordedEnd string) string {
	switch v.Kind {
	case session.ActivityInTurn, session.ActivityBetweenTurns:
		return AnnotateRecordedEnd(annotateDriverDead("running", v), recordedEnd)
	case session.ActivityDelegating:
		return AnnotateRecordedEnd(annotateDriverDead("delegating", v), recordedEnd)
	case session.ActivityCrashed:
		return "crashed"
	case session.ActivityEnded:
		reason := v.EndedReason
		if reason == "" {
			reason = recordedEnd
		}
		return EndedStatusLabel(reason)
	}
	return ""
}

// annotateDriverDead marks live work whose `rush run` driver is provably gone.
func annotateDriverDead(status string, v sessionfacts.ActivityVerdict) string {
	if v.DriverDead {
		return status + " (driver dead)"
	}
	return status
}

// annotateRecordedEnd appends the recorded exit to a live-work status word:
// a session that is live despite a recorded ended_reason is exactly the
// anomaly an operator must see ("running (exit timeout)"), and it is the
// same fact `sessions status` reports as exit_reason.
func AnnotateRecordedEnd(status, recordedEnd string) string {
	if recordedEnd == "" {
		return status
	}
	return status + " (exit " + recordedEnd + ")"
}

// endedStatusLabel renders one recorded ended_reason. The known vocabulary
// maps to "done" (the historical whole-column behavior); the peak-hours
// pause maps to its paused label; anything else -- a reason a newer rush
// wrote that this binary does not know -- renders verbatim, never as
// "done".
func EndedStatusLabel(reason string) string {
	switch reason {
	case "":
		return ""
	case EndedReasonPeakHours:
		return "paused: provider peak hours"
	}
	if KnownEndedReason(reason) {
		return "done"
	}
	return reason
}

// knownEndedReason reports whether reason is in the exit_reason vocabulary
// this codebase writes (message.FinishReason* plus the synthetic reasons the
// run result, the loop exits and the batch fault path record).
func KnownEndedReason(reason string) bool {
	switch reason {
	case "awaiting_answer", "batch_fault", "canceled", "done", "end_turn",
		"error", "incomplete_stream", "max_cost", "max_tokens", "queued",
		"runaway_tool_input", "stalled", "stop", "timeout", "tool_use", "unknown":
		return true
	}
	return false
}

type PendingChildQuestionReader interface {
	PendingChildQuestions(context.Context, string) ([]sessionnotice.ChildQuestion, error)
}

func SessionQuestionReaderForApp(a *app.App) PendingChildQuestionReader {
	if a == nil {
		return nil
	}
	if a.DB == nil {
		return nil
	}
	conn := a.DB()
	if conn == nil {
		return nil
	}
	trees := SessionTrees(a)
	if !trees.Reserving() {
		return session.NewSessionNoticeStore(conn)
	}
	return treeQuestionReader{trees: trees, shared: conn}
}

// treeQuestionReader reads an owner's questions from the database holding it.
type treeQuestionReader struct {
	trees  *treestore.Store
	shared *sql.DB
}

func (r treeQuestionReader) PendingChildQuestions(ctx context.Context, owner string) ([]sessionnotice.ChildQuestion, error) {
	conns, release, err := r.trees.RouteRead(ctx, owner, treestore.Conns{Write: r.shared, Read: r.shared})
	if err != nil {
		return nil, err
	}
	defer release()
	return session.NewSessionNoticeStore(conns.Read).PendingChildQuestions(ctx, owner)
}

// DelegationWait maps the classifier's wait list and a held question onto the
// reducer's known-wait input. It only names a wait: the reducer never
// diagnoses a stall from one.
func DelegationWait(waits []string, hasQuestion bool) (kind, detail string) {
	if hasQuestion {
		return "answer", ""
	}
	for _, w := range waits {
		switch w {
		case sessionfacts.WaitAnswer:
			return "answer", ""
		case sessionfacts.WaitTasks:
			// The live delegation's own batch work is what the activity
			// summary describes, not a separate wait.
		case sessionfacts.WaitSchedule:
			return "schedule", ""
		case sessionfacts.WaitRetry:
			return "retry", ""
		}
	}
	return "", ""
}

// DelegationWaitForBatch prefers a cancelling root's wait, then the
// classifier wait list and a held question.
func DelegationWaitForBatch(waits []string, hasQuestion bool, roots []BatchRootFact) (kind, detail string) {
	for _, root := range roots {
		if root.State == "cancelling" {
			return "cancellation", ""
		}
	}
	return DelegationWait(waits, hasQuestion)
}

// DelegationReason carries the facts of one operator-facing reason line.
type DelegationReason struct {
	State   DelegationActivityState
	Wait    string
	Missing []string
	Span    string
	Reads   int
	Step    string
	Gap     string
	Tool    string
}

// DelegationActivityLabel is the line prefix for an activity word: stalled?
// and unknown name themselves; waiting/active/reading/slow describe what the
// delegating parent is waiting for.
func DelegationActivityLabel(state DelegationActivityState) string {
	switch state {
	case DelegationStalled:
		return "stalled?"
	case DelegationUnknown:
		return "unknown"
	}
	return "waiting"
}

// workerMessagesKnown reports whether every live worker's message evidence is
// complete (a capped read is never treated as zero rows).
func workerMessagesKnown(analyses []delegationWorkerAnalysis) bool {
	for i := range analyses {
		if !analyses[i].knownMessages {
			return false
		}
	}
	return true
}

// delegationPulseFresh reports a fresh process pulse on a confirmed-alive
// worker; it defeats a stale-message stall without inventing message evidence.
func delegationPulseFresh(in DelegationActivityInput, analyses []delegationWorkerAnalysis) bool {
	for i := range analyses {
		id := analyses[i].worker.SessionID
		if v, ok := in.Alive[id]; !ok || !v {
			continue
		}
		if p := in.Pulse[id]; p > 0 && in.Now-p < int64(DelegationActivityWindow/time.Second) {
			return true
		}
	}
	return false
}

// quietestSinceAssignment returns the shortest quiet span across live workers,
// measured from max(assignment, recorded activity). ok is false when any
// assignment baseline is missing.
func quietestSinceAssignment(analyses []delegationWorkerAnalysis, now int64) (int64, bool) {
	if len(analyses) == 0 {
		return 0, false
	}
	quietest := int64(-1)
	for i := range analyses {
		assigned := analyses[i].worker.AssignedAt
		if assigned <= 0 {
			return 0, false
		}
		start := assigned
		if analyses[i].hasActivity && analyses[i].activity > start {
			start = analyses[i].activity
		}
		q := max(now-start, 0)
		if quietest < 0 || q < quietest {
			quietest = q
		}
	}
	return quietest, true
}

// FormatDelegationReason is the one reason formatter for the activity words.
func FormatDelegationReason(r DelegationReason) string {
	switch r.State {
	case DelegationWaiting:
		return r.Wait
	case DelegationUnknown:
		if len(r.Missing) > 0 {
			return "evidence incomplete: " + strings.Join(r.Missing, ", ")
		}
		if r.Wait != "" {
			return r.Wait
		}
		return "quiet " + r.Span + "; process unknown"
	case DelegationStalled:
		return "no recorded worker activity for " + r.Span + "; process alive"
	case DelegationReading:
		return fmt.Sprintf("worker reading only (%d read calls, 0 write calls in last 60m)", r.Reads)
	case DelegationSlow:
		if r.Gap != "" {
			return "last result→call gap " + r.Gap
		}
		return "model step " + r.Step
	case DelegationActive:
		switch {
		case r.Step != "":
			return "worker active (model step " + r.Step + ")"
		case r.Tool != "":
			return "worker active (" + r.Tool + ")"
		default:
			return "worker active (" + r.Span + " ago)"
		}
	}
	return ""
}

// ListStatusesWithAwaiting maps the classifier's verdicts to the STATUS
// column, adding the awaiting-answer substate (#1158): each listed root's
// pending child_question notices re-classify its verdict (read-only; a
// failed notice read leaves the plain verdict) and become the
// "(awaiting answer)" annotation plus the JSON wire fields.
func ListStatusesWithAwaiting(ctx context.Context, store PendingChildQuestionReader, activities app.SessionActivityBatchResult, ids []string) (map[string]string, map[string]sessionnotice.ChildQuestion) {
	questionsByRoot := map[string][]sessionnotice.ChildQuestion{}
	if store != nil {
		for _, id := range ids {
			if qs, err := store.PendingChildQuestions(ctx, id); err == nil && len(qs) > 0 {
				questionsByRoot[id] = qs
			}
		}
	}
	statusByID := make(map[string]string, len(ids))
	awaitingByID := make(map[string]sessionnotice.ChildQuestion, len(questionsByRoot))
	for id, act := range activities.ByID {
		v := act.Verdict
		if qs := questionsByRoot[id]; len(qs) > 0 {
			f := act.Facts
			f.ChildQuestions = qs
			v = sessionfacts.ClassifySessionActivity(f)
			awaitingByID[id] = qs[0]
		}
		st := SessionStatusLabel(v, act.Facts.EndedReason)
		if _, ok := questionsByRoot[id]; ok && st != "" {
			st += " (awaiting answer)"
		}
		statusByID[id] = st
	}
	return statusByID, awaitingByID
}

// knownWait is the first matching known wait: the caller's wait fact, else a
// leaf being cancelled (a stop of one leaf keeps its binding and is not a stall).
func knownWait(in DelegationActivityInput, analyses []delegationWorkerAnalysis) (reason, kind string) {
	if reason = knownInputWait(in); reason != "" {
		if kind = in.WaitKind; kind == "" {
			kind = "wait"
		}
		return reason, kind
	}
	for i := range analyses {
		if analyses[i].worker.NodeState == "cancelling" {
			return "waiting for cancellation", "cancellation"
		}
	}
	return "", ""
}

func knownInputWait(in DelegationActivityInput) string {
	if in.WaitDetail != "" {
		return in.WaitDetail
	}
	switch in.WaitKind {
	case "":
		return ""
	case "answer":
		return "waiting for answer"
	case "tasks", "job", "job_join":
		return "waiting for async task"
	case "schedule", "wake":
		return "waiting for scheduled wake"
	case "retry":
		return "reaction owed by the live driver"
	case "dependency":
		return "waiting for dependency"
	case "cancellation", "cancelling":
		return "waiting for cancellation"
	default:
		return "waiting for " + in.WaitKind
	}
}

func outstandingToolWaitAny(analyses []delegationWorkerAnalysis) string {
	for i := range analyses {
		if reason := outstandingToolWait(&analyses[i]); reason != "" {
			return reason
		}
	}
	return ""
}
