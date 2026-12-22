package sessstate

// Tests for the one STATUS vocabulary shared by `sessions list`, `sessions
// why` and `sessions status` (FIX-STATUS (a)/(c)): a recorded ended_reason
// must render the same way on every surface -- peak_hours as a pause,
// unknown reasons verbatim, and a live status must not hide a recorded end.

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/app"
	cliout "github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit/out"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdtest"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/sessions/sesskit"
	"github.com/PHPCraftdream/rush/internal/session"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	sessionfacts "github.com/PHPCraftdream/rush/internal/session/state/sessionfacts"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

// TestEndedStatusLabel_PeakHoursRendersPaused: the peak-hours pause is a
// pause, never a completion.
//
// Revert-check: mapping peak_hours to "done" (or leaving it unlabeled)
// fails the equality.
func TestEndedStatusLabel_PeakHoursRendersPaused(t *testing.T) {
	t.Parallel()
	require.Equal(t, "paused: provider peak hours", endedStatusLabel("peak_hours"))
}

// TestEndedStatusLabel_UnknownReasonVerbatim: a reason this binary does not
// know renders word-for-word, never as "done".
//
// Revert-check: an unknown reason collapsing to "done" fails.
func TestEndedStatusLabel_UnknownReasonVerbatim(t *testing.T) {
	t.Parallel()
	require.Equal(t, "provider_maintenance", endedStatusLabel("provider_maintenance"))
	require.Equal(t, "someone_else_reason", endedStatusLabel("someone_else_reason"))
}

// TestEndedStatusLabel_KnownReasonsDone: the known exit_reason vocabulary
// keeps the historical whole-column "done" rendering -- no list regression.
//
// Revert-check: dropping a known reason from the set (it starts rendering
// verbatim) or rendering known reasons with a label fails.
func TestEndedStatusLabel_KnownReasonsDone(t *testing.T) {
	t.Parallel()
	for _, reason := range []string{
		"awaiting_answer", "batch_fault", "canceled", "done", "end_turn",
		"error", "incomplete_stream", "max_cost", "max_tokens", "queued",
		"stalled", "stop", "timeout", "tool_use", "unknown",
	} {
		require.Equal(t, "done", endedStatusLabel(reason), reason)
	}
}

// TestSessionStatusLabel_LiveWorkAnnotatesRecordedEnd: a live session whose
// row still records an ended_reason shows that exit in its status -- the
// exact "list said running while status reported exit_reason timeout"
// mismatch this lane fixes.
//
// Revert-check: dropping the "(exit ...)" annotation (hiding the recorded
// end again) fails the first assertion; annotating without a recorded end
// fails the second.
func TestSessionStatusLabel_LiveWorkAnnotatesRecordedEnd(t *testing.T) {
	t.Parallel()
	v := sessionfacts.ActivityVerdict{Kind: session.ActivityBetweenTurns}
	require.Equal(t, "running (exit timeout)", sessionStatusLabel(v, "timeout"))
	require.Equal(t, "running", sessionStatusLabel(v, ""))
	require.Equal(t, "delegating (exit peak_hours)", sessionStatusLabel(sessionfacts.ActivityVerdict{Kind: session.ActivityDelegating}, "peak_hours"))
}

// TestSessionStatusLabel_EndedRendersThroughTheSharedLabel: the Ended
// verdict goes through the same ended-reason label as every other surface.
//
// Revert-check: a private Ended-to-"done" shortcut in a caller fails here
// or in the peak-hours assertion.
func TestSessionStatusLabel_EndedRendersThroughTheSharedLabel(t *testing.T) {
	t.Parallel()
	require.Equal(t, "done", sessionStatusLabel(sessionfacts.ActivityVerdict{Kind: session.ActivityEnded, EndedReason: "end_turn"}, ""))
	require.Equal(t, "paused: provider peak hours", sessionStatusLabel(sessionfacts.ActivityVerdict{Kind: session.ActivityEnded, EndedReason: "peak_hours"}, "peak_hours"))
	require.Equal(t, "", sessionStatusLabel(sessionfacts.ActivityVerdict{Kind: session.ActivityIdle}, ""))
}

// TestSessionsStatusPhase_PeakHoursIsPaused: only the peak-hours pause
// changes the phase; every other recorded reason stays "finished" and is
// reported verbatim through exit_reason.
//
// Revert-check: rendering the peak_hours phase as "finished" fails the
// first assertion; moving unknown reasons off "finished" fails the third.
func TestSessionsStatusPhase_PeakHoursIsPaused(t *testing.T) {
	t.Parallel()
	require.Equal(t, "paused", sessionsStatusPhase(sessionfacts.ActivityVerdict{Kind: session.ActivityEnded, EndedReason: "peak_hours"}))
	require.Equal(t, "finished", sessionsStatusPhase(sessionfacts.ActivityVerdict{Kind: session.ActivityEnded, EndedReason: "end_turn"}))
	require.Equal(t, "finished", sessionsStatusPhase(sessionfacts.ActivityVerdict{Kind: session.ActivityEnded, EndedReason: "provider_maintenance"}))
	require.Equal(t, "idle", sessionsStatusPhase(sessionfacts.ActivityVerdict{Kind: session.ActivityIdle}))
	require.Equal(t, "between_turns", sessionsStatusPhase(sessionfacts.ActivityVerdict{Kind: session.ActivityBetweenTurns}))
}

// TestSessionsStatus_SnapshotRendersPeakHoursPaused: the snapshot reports
// the pause as the phase and labels the exit reason in the text render.
//
// Revert-check: a snapshot rendering phase "finished" for peak_hours, or a
// renderer losing the paused label, fails.
func TestSessionsStatus_SnapshotRendersPeakHoursPaused(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()
	a, s := sessionsStatusTestApp(t, dataDir)
	sess, err := s.Create(ctx, "status peak pause")
	require.NoError(t, err)
	require.NoError(t, s.SetEndedReason(ctx, sess.ID, "peak_hours"))

	rep, err := sessionsStatusSnapshot(ctx, a, dataDir, sess.ID, time.Now())
	require.NoError(t, err)
	require.Equal(t, "paused", rep.Phase)
	require.Equal(t, "peak_hours", rep.ExitReason)

	var buf bytes.Buffer
	renderSessionsStatusReport(&buf, rep)
	out := buf.String()
	require.Contains(t, out, "phase: paused")
	require.Contains(t, out, "exit reason: peak_hours (paused: provider peak hours)")
}

// TestSessionsStatus_UnknownEndedReasonVerbatim: an unknown recorded reason
// keeps the finished phase and renders verbatim -- never as done.
//
// Revert-check: an unknown reason rendered "(done)" or relabeled fails.
func TestSessionsStatus_UnknownEndedReasonVerbatim(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()
	a, s := sessionsStatusTestApp(t, dataDir)
	sess, err := s.Create(ctx, "status odd reason")
	require.NoError(t, err)
	require.NoError(t, s.SetEndedReason(ctx, sess.ID, "provider_maintenance"))

	rep, err := sessionsStatusSnapshot(ctx, a, dataDir, sess.ID, time.Now())
	require.NoError(t, err)
	require.Equal(t, "finished", rep.Phase)
	require.Equal(t, "provider_maintenance", rep.ExitReason)

	var buf bytes.Buffer
	renderSessionsStatusReport(&buf, rep)
	out := buf.String()
	require.Contains(t, out, "exit reason: provider_maintenance")
	require.NotContains(t, out, "(done)")
}

// TestExplainWhy_EndedPeakHoursRendersPaused: `sessions why` prints the
// paused label as its status line for a recorded peak_hours pause.
//
// Revert-check: why printing "status: done" (the pre-lane rendering) fails.
func TestExplainWhy_EndedPeakHoursRendersPaused(t *testing.T) {
	t.Parallel()
	conn, q := cmdtest.NewSessionFactsTestDB(t)
	s := coresession.NewService(q, conn)
	m := message.NewService(q)
	sess, err := s.Create(context.Background(), "peak pause")
	require.NoError(t, err)
	require.NoError(t, s.SetEndedReason(context.Background(), sess.ID, "peak_hours"))

	a := &app.App{Messages: m, Sessions: s, DB: func() *sql.DB { return conn }}
	var buf bytes.Buffer
	require.NoError(t, explainWhy(a, t.TempDir(), sess.ID, &buf))
	out := buf.String()
	require.True(t, strings.HasPrefix(out, "status: paused: provider peak hours\n"),
		"why output must lead with the paused label, got %q", out)
}

// TestExplainWhy_AtRestWithFinishedTurnExplainsMissingEnd: "at rest" with a
// finished (end_turn) last assistant turn must say WHY no end is recorded
// (dropped exit write or a killed loop) instead of a bare no-end sentence.
//
// Revert-check: reverting to the bare "idle: no live work and no recorded
// end" without the explanation fails the second assertion.
func TestExplainWhy_AtRestWithFinishedTurnExplainsMissingEnd(t *testing.T) {
	t.Parallel()
	conn, q := cmdtest.NewSessionFactsTestDB(t)
	s := coresession.NewService(q, conn)
	m := message.NewService(q)
	sess, err := s.Create(context.Background(), "idle but finished")
	require.NoError(t, err)
	assistant, err := m.Create(context.Background(), sess.ID, message.CreateMessageParams{
		Role:  message.Assistant,
		Parts: []message.ContentPart{message.TextContent{Text: "done"}},
	})
	require.NoError(t, err)
	assistant.AddFinish(message.FinishReasonEndTurn, "", "")
	require.NoError(t, m.Update(context.Background(), assistant))

	a := &app.App{Messages: m, Sessions: s, DB: func() *sql.DB { return conn }}
	var buf bytes.Buffer
	require.NoError(t, explainWhy(a, t.TempDir(), sess.ID, &buf))
	out := buf.String()
	require.Contains(t, out, "status: at rest")
	require.Contains(t, out, "no ended_reason is recorded",
		"the at-rest reason must explain the contradictory end_turn finish")
}

// TestSessionsListJSONStatusRendersEndedReasons: end to end through the real
// list command, a recorded peak_hours pause renders "paused: provider peak
// hours" and an unknown reason renders verbatim in the STATUS field.
//
// Revert-check: list rendering "done" for peak_hours or for an unknown
// reason fails.
func TestSessionsListJSONStatusRendersEndedReasons(t *testing.T) {
	a, listCmd, dataDir := isolatedListEnvWithConfiguredDataDir(t)
	ctx := context.Background()
	peak, err := a.Sessions.CreateWithID(ctx, "list-peak", "peak pause session")
	require.NoError(t, err)
	require.NoError(t, a.Sessions.SetEndedReason(ctx, peak.ID, "peak_hours"))
	odd, err := a.Sessions.CreateWithID(ctx, "list-odd-reason", "unknown reason session")
	require.NoError(t, err)
	require.NoError(t, a.Sessions.SetEndedReason(ctx, odd.ID, "provider_maintenance"))
	a.Shutdown()

	out := runSessionsCmd(t, listCmd, dataDir, map[string]bool{"json": true})
	type row struct {
		ID          string `json:"id"`
		Status      string `json:"status"`
		EndedReason string `json:"ended_reason"`
	}
	byID := map[string]row{}
	dec := json.NewDecoder(strings.NewReader(out))
	for dec.More() {
		var r row
		require.NoError(t, dec.Decode(&r))
		byID[r.ID] = r
	}
	require.Equal(t, "paused: provider peak hours", byID[peak.ID].Status)
	require.Equal(t, "peak_hours", byID[peak.ID].EndedReason)
	require.Equal(t, "provider_maintenance", byID[odd.ID].Status,
		"an unknown ended_reason renders verbatim, never as done")
}

// TestSessionsListJSONStatusAnnotatesRecordedEndUnderLiveWork: a live
// session (its lock names this live process) whose row records ended_reason
// "timeout" is listed as "running (exit timeout)" -- list must surface the
// same exit fact `sessions status` reports instead of a bare "running".
//
// Revert-check: dropping the annotation (the pre-lane bare "running") fails.
func TestSessionsListJSONStatusAnnotatesRecordedEndUnderLiveWork(t *testing.T) {
	a, listCmd, dataDir := isolatedListEnvWithConfiguredDataDir(t)
	ctx := context.Background()
	sess, err := a.Sessions.CreateWithID(ctx, "list-live-end", "live with recorded end")
	require.NoError(t, err)
	require.NoError(t, a.Sessions.SetEndedReason(ctx, sess.ID, "timeout"))
	cmdtest.WriteLockFileAt(t, dataDir, sess.ID, os.Getpid())
	a.Shutdown()

	out := runSessionsCmd(t, listCmd, dataDir, map[string]bool{"json": true})
	type row struct {
		ID     string `json:"id"`
		Status string `json:"status"`
	}
	found := false
	dec := json.NewDecoder(strings.NewReader(out))
	for dec.More() {
		var r row
		require.NoError(t, dec.Decode(&r))
		if r.ID == sess.ID {
			found = true
			require.Equal(t, "running (exit timeout)", r.Status)
		}
	}
	require.True(t, found, "the seeded session must be listed")
}

// TestRenderDelegationActivity_UnknownCounts pins that incomplete membership
// renders unknown live/message/call/gap fields and JSON nulls, never zero or
// "none".
func TestRenderDelegationActivity_UnknownCounts(t *testing.T) {
	t.Parallel()
	ev := sesskit.DelegationEvidence{
		Owner:    "owner",
		Complete: false,
		Unknown:  []string{sesskit.EvidenceUnknownHierarchyRows},
	}
	act := sesskit.ReduceDelegationActivity(sesskit.DelegationActivityInput{
		Evidence: ev,
		Now:      2_000_000_000,
	})
	require.False(t, act.Complete, "incomplete evidence is never complete")
	for _, field := range []string{"hierarchy_rows", "messages", "calls_60m", "gap_30m"} {
		require.Contains(t, act.UnknownFields, field)
	}
	var buf bytes.Buffer
	renderDelegationActivity(&buf, &act)
	want := "unknown: evidence incomplete: hierarchy_rows\n" +
		"worker: (none)\n" +
		"descendants: unknown live / (unknown) total; messages 10m/60m: unknown/unknown; calls 60m: unknown; gap 30m last/max: unknown/unknown\n"
	require.Equal(t, want, buf.String())
	raw, err := json.Marshal(&act)
	require.NoError(t, err)
	for _, field := range []string{`"live":null`, `"messages_10m":null`, `"messages_60m":null`, `"calls_60m":null`, `"last_gap_30m_s":null`, `"max_gap_30m_s":null`} {
		require.Contains(t, string(raw), field)
	}
}

// End-to-end renderer test for legacy delegation evidence: a tool result
// stored without result_at must reach the real status renderer as an unknown
// 30m gap, never as "none", and must keep the summary incomplete.
// TestSessionsStatusReport_LegacyUnstampedGapRendersUnknown builds the legacy
// evidence by hand, reduces it, and renders the real sessionStatusReport.
func TestSessionsStatusReport_LegacyUnstampedGapRendersUnknown(t *testing.T) {
	t.Parallel()
	const now = int64(2_000_000_000)
	worker := sesskit.EvidenceWorker{
		SessionID: "w1", NodeState: "running", AssignedAt: 1, Complete: true,
		Messages: []sesskit.EvidenceMessage{
			{
				ID: "a1", Role: "assistant", CreatedAt: now - 320, UpdatedAt: now - 320,
				FinishedAt: now - 320, HasFinishedAt: true,
				Parts: []sesskit.EvidencePart{{Kind: "tool_call", ToolName: "view", CallID: "c1", Finished: true, IssuedAt: now - 320}},
			},
			{
				ID: "t1", Role: "tool", CreatedAt: now - 300, UpdatedAt: now - 300,
				// Legacy row: result_at was never stamped (zero).
				Parts: []sesskit.EvidencePart{{Kind: "tool_result", CallID: "c1", ResultAt: 0}},
			},
			{
				ID: "a2", Role: "assistant", CreatedAt: now - 50, UpdatedAt: now - 50,
				FinishedAt: now - 50, HasFinishedAt: true,
				Parts: []sesskit.EvidencePart{{Kind: "tool_call", ToolName: "edit", CallID: "c2", Finished: true, IssuedAt: now - 50}},
			},
			{
				ID: "t2", Role: "tool", CreatedAt: now - 50, UpdatedAt: now - 50,
				Parts: []sesskit.EvidencePart{{Kind: "tool_result", CallID: "c2", ResultAt: now - 50}},
			},
		},
	}
	ev := sesskit.DelegationEvidence{
		Owner: "owner",
		Roots: []sesskit.DelegationRootEvidence{{
			RootID: "root", State: "running", Workers: []sesskit.EvidenceWorker{worker}, Complete: true,
		}},
		Complete: true,
	}
	act := sesskit.ReduceDelegationActivity(sesskit.DelegationActivityInput{
		Evidence: ev,
		Now:      now,
		Alive:    map[string]bool{"w1": true},
	})
	require.Contains(t, act.UnknownFields, "gap_30m",
		"an unstamped legacy result must mark the gap unknown")
	require.False(t, act.Complete, "unknown gap fields keep the summary incomplete")
	require.Nil(t, act.LastGap30mS)
	require.Nil(t, act.MaxGap30mS)

	var buf bytes.Buffer
	renderSessionsStatusReport(&buf, sessionStatusReport{
		SessionID:          "session-legacy",
		DelegationActivity: &act,
	})
	require.Contains(t, buf.String(), "gap 30m last/max: unknown/unknown",
		"the real renderer must print unknown, never none, for an unstamped gap")
}

// TestSessionsStatusJSON_DelegationActivitySchema pins the additive JSON
// object, including its unknown shape, and that every existing key survives.
func TestSessionsStatusJSON_DelegationActivitySchema(t *testing.T) {
	t.Parallel()

	rep := sessionStatusReport{
		SessionID: "unknown-shape",
		Phase:     "waiting",
		Process:   sessionStatusProcess{Alive: "unknown", Evidence: "no probe"},
		Children:  sessionStatusChildren{Live: 1},
		Batch:     sessionStatusBatch{Terminal: false},
		Sources:   []string{"session_db", "delegation_evidence"},
		DelegationActivity: &sesskit.DelegationActivity{
			State:         sesskit.DelegationUnknown,
			Reason:        "evidence incomplete: message_rows",
			Complete:      false,
			Live:          statusIntPtr(1),
			UnknownFields: []string{"message_rows"},
			Worker: &sesskit.DelegationActivityWorker{
				ID: "child", Hash: "12345678", Phase: "unknown", Alive: "unknown",
				ModelStep: &sesskit.DelegationModelStep{State: "unknown", Seconds: 3},
			},
		},
	}
	data, err := json.Marshal(rep)
	require.NoError(t, err)
	var got map[string]any
	require.NoError(t, json.Unmarshal(data, &got))
	for _, key := range []string{
		"session_id", "phase", "process", "last_tool", "model_step",
		"seconds_since_activity", "children", "batch", "delegation_activity", "sources",
	} {
		require.Contains(t, got, key, "existing JSON key must survive")
	}
	activity, ok := got["delegation_activity"].(map[string]any)
	require.True(t, ok)
	for _, key := range []string{
		"state", "reason", "complete", "live", "total", "worker",
		"messages_10m", "messages_60m", "calls_60m", "last_gap_30m_s", "max_gap_30m_s", "unknown_fields",
	} {
		require.Contains(t, activity, key)
	}
	require.Equal(t, "unknown", activity["state"])
	require.Equal(t, false, activity["complete"])
	require.Nil(t, activity["total"], "unknown totals are null, never zero")
	require.Nil(t, activity["messages_10m"])
	require.Nil(t, activity["messages_60m"])
	require.Nil(t, activity["calls_60m"])
	require.Nil(t, activity["last_gap_30m_s"])
	require.Nil(t, activity["max_gap_30m_s"])
	require.Contains(t, activity["unknown_fields"], "message_rows")
	worker := activity["worker"].(map[string]any)
	require.Equal(t, "unknown", worker["alive"])
	require.Nil(t, worker["activity_age_s"])
	require.Nil(t, worker["last_tool"])
	require.Equal(t, "unknown", worker["model_step"].(map[string]any)["state"])

	plain, err := json.Marshal(sessionStatusReport{SessionID: "plain"})
	require.NoError(t, err)
	require.NotContains(t, string(plain), "delegation_activity",
		"confirmed nondelegation omits the object")
}

// TestSessionStatusLabel_DriverDeadAnnotatesLiveWork: held work whose driver is
// provably gone must never render as plain "delegating"/"running".
//
// Revert-check: dropping annotateDriverDead from SessionStatusLabel fails.
func TestSessionStatusLabel_DriverDeadAnnotatesLiveWork(t *testing.T) {
	t.Parallel()
	delegating := sessionfacts.ActivityVerdict{Kind: sessionfacts.ActivityDelegating, DriverDead: true}
	require.Equal(t, "delegating (driver dead)", sesskit.SessionStatusLabel(delegating, ""))
	require.Equal(t, "delegating (driver dead) (exit timeout)", sesskit.SessionStatusLabel(delegating, "timeout"))
	between := sessionfacts.ActivityVerdict{Kind: sessionfacts.ActivityBetweenTurns, DriverDead: true}
	require.Equal(t, "running (driver dead)", sesskit.SessionStatusLabel(between, ""))
	live := sessionfacts.ActivityVerdict{Kind: sessionfacts.ActivityDelegating}
	require.Equal(t, "delegating", sesskit.SessionStatusLabel(live, ""))
}

// TestSessionStatusBatchRootJobTextAndJSON: a batch root names its tool call,
// age and earliest outstanding job in text and additive JSON fields.
func TestSessionStatusBatchRootJobTextAndJSON(t *testing.T) {
	t.Parallel()
	rep := sessionStatusReport{
		SessionID: "s",
		Batch: sessionStatusBatch{Terminal: false, Roots: []sessionStatusBatchRoot{{
			RootID: "root-12345678", State: "running", Held: true,
			ToolCallID: "call-bash-9", AgeSeconds: 7200,
			OutstandingJob: &sessionStatusOutstandingJob{NodeID: "node-abc12345", Kind: "bash", AgeSeconds: 7100},
		}}},
		Sources: []string{"batch_nodes"},
	}
	var buf bytes.Buffer
	renderSessionsStatusReport(&buf, rep)
	out := buf.String()
	require.Contains(t, out, "root "+cliout.Short("root-12345678")+" running (held)")
	require.Contains(t, out, "job "+cliout.Short("call-bash-9"))
	require.Contains(t, out, "age "+sesskit.FormatDurationShort(2*time.Hour))
	require.Contains(t, out, "outstanding "+cliout.Short("node-abc12345")+" (bash) age "+sesskit.FormatDurationShort(7100*time.Second))

	data, err := json.Marshal(rep)
	require.NoError(t, err)
	var got map[string]any
	require.NoError(t, json.Unmarshal(data, &got))
	roots := got["batch"].(map[string]any)["roots"].([]any)
	require.Len(t, roots, 1)
	root := roots[0].(map[string]any)
	require.Equal(t, "call-bash-9", root["tool_call_id"])
	require.Equal(t, float64(7200), root["age_seconds"])
	job, ok := root["outstanding_job"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, "node-abc12345", job["node_id"])
	require.Equal(t, "bash", job["kind"])
	require.Equal(t, float64(7100), job["age_seconds"])

	plain, err := json.Marshal(sessionStatusBatchRoot{RootID: "r", State: "done"})
	require.NoError(t, err)
	require.NotContains(t, string(plain), "outstanding_job")
	require.NotContains(t, string(plain), "tool_call_id")
}

// TestSessionsStatus_OutstandingJobNamedWithAge: a live batch root names its
// tool call and earliest nonterminal task node, each with age.
func TestSessionsStatus_OutstandingJobNamedWithAge(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	a, _, _, _, dataDir := cmdtest.NewWhyDescendantTestApp(t)
	parent, err := a.Sessions.Create(ctx, "status-job-parent")
	require.NoError(t, err)
	child, err := a.Sessions.CreateTaskSession(ctx, "status-job-child", parent.ID, "worker")
	require.NoError(t, err)
	rootID, childNodeID := cmdtest.SeedCmdBatchDelegation(t, a.DB(), parent.ID, "status-job-host", "status-job-1", child.ID)
	conn := a.DB()
	_, err = conn.ExecContext(ctx, "UPDATE batch_nodes SET created_at = created_at - 3600 WHERE owner_session_id = ? AND root_id = ?", parent.ID, rootID)
	require.NoError(t, err)

	rep, err := sessionsStatusSnapshot(ctx, a, dataDir, parent.ID, time.Now())
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(rep.Batch.Roots), 1)
	var found *sessionStatusBatchRoot
	for i := range rep.Batch.Roots {
		if rep.Batch.Roots[i].RootID == rootID {
			found = &rep.Batch.Roots[i]
			break
		}
	}
	require.NotNil(t, found)
	require.Equal(t, "status-job-1", found.ToolCallID)
	require.GreaterOrEqual(t, found.AgeSeconds, int64(3500))
	require.NotNil(t, found.OutstandingJob)
	require.Equal(t, childNodeID, found.OutstandingJob.NodeID)
	require.Equal(t, "agent", found.OutstandingJob.Kind)
	require.GreaterOrEqual(t, found.OutstandingJob.AgeSeconds, int64(3500))

	var buf bytes.Buffer
	renderSessionsStatusReport(&buf, rep)
	out := buf.String()
	require.Contains(t, out, "job "+cliout.Short("status-job-1"))
	require.Contains(t, out, "outstanding "+cliout.Short(childNodeID)+" (agent) age ")
	data, err := json.Marshal(rep)
	require.NoError(t, err)
	require.Contains(t, string(data), `"outstanding_job"`)
}

// TestSessionsStatus_WorkerOwnedOutstandingJobNamedWithAge: a live batch root
// owned by a worker (task) session is named under the worker's own snapshot,
// never under its parent's.
func TestSessionsStatus_WorkerOwnedOutstandingJobNamedWithAge(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	a, _, _, _, dataDir := cmdtest.NewWhyDescendantTestApp(t)
	parent, err := a.Sessions.Create(ctx, "status-worker-job-parent")
	require.NoError(t, err)
	worker, err := a.Sessions.CreateTaskSession(ctx, "status-worker-job", parent.ID, "worker")
	require.NoError(t, err)
	rootID, nodeID := cmdtest.SeedCmdBatchDelegation(t, a.DB(), worker.ID, "worker-job-host", "worker-job-1", "")
	conn := a.DB()
	_, err = conn.ExecContext(ctx, "UPDATE batch_nodes SET created_at = created_at - 3600 WHERE owner_session_id = ? AND root_id = ?", worker.ID, rootID)
	require.NoError(t, err)

	rep, err := sessionsStatusSnapshot(ctx, a, dataDir, worker.ID, time.Now())
	require.NoError(t, err)
	var found *sessionStatusBatchRoot
	for i := range rep.Batch.Roots {
		if rep.Batch.Roots[i].RootID == rootID {
			found = &rep.Batch.Roots[i]
			break
		}
	}
	require.NotNil(t, found)
	require.Equal(t, "worker-job-1", found.ToolCallID)
	require.GreaterOrEqual(t, found.AgeSeconds, int64(3500))
	require.NotNil(t, found.OutstandingJob)
	require.Equal(t, nodeID, found.OutstandingJob.NodeID)
	require.Equal(t, "agent", found.OutstandingJob.Kind)
	require.GreaterOrEqual(t, found.OutstandingJob.AgeSeconds, int64(3500))

	var buf bytes.Buffer
	renderSessionsStatusReport(&buf, rep)
	out := buf.String()
	require.Contains(t, out, "job "+cliout.Short("worker-job-1"))
	require.Contains(t, out, "outstanding "+cliout.Short(nodeID)+" (agent) age ")
	data, err := json.Marshal(rep)
	require.NoError(t, err)
	require.Contains(t, string(data), `"outstanding_job"`)

	parentRep, err := sessionsStatusSnapshot(ctx, a, dataDir, parent.ID, time.Now())
	require.NoError(t, err)
	for i := range parentRep.Batch.Roots {
		require.NotEqual(t, rootID, parentRep.Batch.Roots[i].RootID,
			"worker-owned batch root must not appear under the parent session")
	}
}
