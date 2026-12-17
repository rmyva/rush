package sesskit

// Table tests for the pure delegation-activity reducer. Every classification
// rule in design order is pinned with its named threshold, and the exact tool
// buckets and unknown-evidence rules are asserted separately.

import (
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func evidenceMessage(id, role string, created, updated int64, parts ...EvidencePart) EvidenceMessage {
	return EvidenceMessage{ID: id, Role: role, CreatedAt: created, UpdatedAt: updated, Parts: parts}
}

func finishedAssistant(id string, created, updated int64, parts ...EvidencePart) EvidenceMessage {
	m := evidenceMessage(id, "assistant", created, updated, parts...)
	m.FinishedAt = updated
	m.HasFinishedAt = true
	return m
}

func issuedCall(name, callID string, issued int64) EvidencePart {
	return EvidencePart{Kind: "tool_call", ToolName: name, CallID: callID, Finished: true, IssuedAt: issued}
}

func legacyCall(name, callID string) EvidencePart {
	return EvidencePart{Kind: "tool_call", ToolName: name, CallID: callID, Finished: true}
}

func toolResult(callID string, at int64) EvidencePart {
	return EvidencePart{Kind: "tool_result", CallID: callID, ResultAt: at}
}

func runningWorker(id string, msgs ...EvidenceMessage) EvidenceWorker {
	return runningWorkerAt(id, 1, msgs...)
}

func runningWorkerAt(id string, assignedAt int64, msgs ...EvidenceMessage) EvidenceWorker {
	return EvidenceWorker{SessionID: id, NodeState: "running", AssignedAt: assignedAt, Messages: msgs, Complete: true}
}

func completeEvidence(workers ...EvidenceWorker) DelegationEvidence {
	return DelegationEvidence{
		Owner:    "owner",
		Roots:    []DelegationRootEvidence{{RootID: "root", State: "running", Workers: workers, Complete: true}},
		Complete: true,
	}
}

func activityInput(now int64, ev DelegationEvidence, alive map[string]bool) DelegationActivityInput {
	return DelegationActivityInput{Evidence: ev, Now: now, Alive: alive}
}

func int64ptr(v int64) *int64 { return &v }

func TestReduceDelegationActivity_RuleOrderAndThresholds(t *testing.T) {
	t.Parallel()
	const now = int64(2_000_000_000)

	tests := []struct {
		name   string
		in     DelegationActivityInput
		state  DelegationActivityState
		reason string
		check  func(t *testing.T, a DelegationActivity)
	}{
		{
			name: "waiting named question",
			in: func() DelegationActivityInput {
				in := activityInput(now, completeEvidence(runningWorker("w1", finishedAssistant("a1", now-10, now-10))), map[string]bool{"w1": true})
				in.WaitKind = "answer"
				return in
			}(),
			state:  DelegationWaiting,
			reason: "waiting for answer",
		},
		{
			name: "waiting for dependency",
			in: func() DelegationActivityInput {
				in := activityInput(now, completeEvidence(runningWorker("w1", finishedAssistant("a1", now-10, now-10))), map[string]bool{"w1": true})
				in.WaitKind = "dependency"
				return in
			}(),
			state:  DelegationWaiting,
			reason: "waiting for dependency",
		},
		{
			name: "waiting wins over incomplete membership",
			in: func() DelegationActivityInput {
				ev := completeEvidence()
				ev.Complete = false
				ev.Unknown = []string{EvidenceUnknownBatchRows}
				in := activityInput(now, ev, nil)
				in.WaitKind = "answer"
				return in
			}(),
			state:  DelegationWaiting,
			reason: "waiting for answer",
		},
		{
			name:   "waiting outstanding command",
			in:     activityInput(now, completeEvidence(runningWorker("w1", evidenceMessage("a1", "assistant", now-5, now-5, issuedCall("bash", "c1", now-5)))), map[string]bool{"w1": true}),
			state:  DelegationWaiting,
			reason: "command awaiting result",
		},
		{
			name: "unknown incomplete membership names the fact",
			in: func() DelegationActivityInput {
				ev := completeEvidence(runningWorker("w1", finishedAssistant("a1", now-10, now-10)))
				ev.Complete = false
				ev.Unknown = []string{EvidenceUnknownHierarchyRows}
				return activityInput(now, ev, map[string]bool{"w1": true})
			}(),
			state:  DelegationUnknown,
			reason: "evidence incomplete: hierarchy_rows",
		},
		{
			name:   "stalled at exactly the 15m window with alive process",
			in:     activityInput(now, completeEvidence(runningWorker("w1", finishedAssistant("a1", now-900, now-900))), map[string]bool{"w1": true}),
			state:  DelegationStalled,
			reason: "no recorded worker activity for 15m; process alive",
			check: func(t *testing.T, a DelegationActivity) {
				require.NotNil(t, a.Worker)
				require.Equal(t, true, a.Worker.Alive)
			},
		},
		{
			name:   "quiet 20m without liveness proof is unknown, never stalled",
			in:     activityInput(now, completeEvidence(runningWorker("w1", finishedAssistant("a1", now-1200, now-1200))), nil),
			state:  DelegationUnknown,
			reason: "quiet 20m; process unknown",
		},
		{
			name:   "one active sibling defeats a parent-wide stall",
			in:     activityInput(now, completeEvidence(runningWorker("w1", finishedAssistant("a1", now-1200, now-1200)), runningWorker("w2", finishedAssistant("a2", now-5, now-5))), map[string]bool{"w1": true, "w2": true}),
			state:  DelegationActive,
			reason: "worker active (5s ago)",
		},
		{
			name:   "14m59s is still active",
			in:     activityInput(now, completeEvidence(runningWorker("w1", finishedAssistant("a1", now-899, now-899))), map[string]bool{"w1": true}),
			state:  DelegationActive,
			reason: "worker active (14m59s ago)",
		},
		{
			name: "reading only with exact counts",
			in: func() DelegationActivityInput {
				parts := make([]EvidencePart, 0, 73)
				results := make([]EvidencePart, 0, 73)
				for i := 0; i < 73; i++ {
					id := "c" + strconv.Itoa(i)
					parts = append(parts, issuedCall("grep", id, now-20))
					results = append(results, toolResult(id, now-20))
				}
				return activityInput(now, completeEvidence(runningWorker("w1",
					finishedAssistant("a1", now-20, now-20, parts...),
					evidenceMessage("t1", "tool", now-20, now-20, results...),
				)), map[string]bool{"w1": true})
			}(),
			state:  DelegationReading,
			reason: "worker reading only (73 read calls, 0 write calls in last 60m)",
			check: func(t *testing.T, a DelegationActivity) {
				require.NotNil(t, a.Calls60m)
				require.Equal(t, 73, a.Calls60m.Read)
				require.Equal(t, 0, a.Calls60m.Write)
			},
		},
		{
			name: "reads plus one command is not reading",
			in: activityInput(now, completeEvidence(runningWorker("w1",
				finishedAssistant("a1", now-20, now-20, issuedCall("grep", "c1", now-20), issuedCall("bash", "c2", now-20)),
				evidenceMessage("t1", "tool", now-20, now-20, toolResult("c1", now-20), toolResult("c2", now-20)),
			)), map[string]bool{"w1": true}),
			state:  DelegationActive,
			reason: "worker active (bash 20s ago)",
			check: func(t *testing.T, a DelegationActivity) {
				require.NotEqual(t, DelegationReading, a.State)
			},
		},
		{
			name: "slow by named result to call gap",
			in: func() DelegationActivityInput {
				return activityInput(now, completeEvidence(runningWorker("w1",
					evidenceMessage("a1", "assistant", now-320, now-320, issuedCall("view", "c1", now-320)),
					evidenceMessage("t1", "tool", now-300, now-300, toolResult("c1", now-300)),
					finishedAssistant("a2", now-50, now-50, issuedCall("edit", "c2", now-50)),
					evidenceMessage("t2", "tool", now-50, now-50, toolResult("c2", now-50)),
				)), map[string]bool{"w1": true})
			}(),
			state:  DelegationSlow,
			reason: "last result→call gap 4m10s",
			check: func(t *testing.T, a DelegationActivity) {
				require.Equal(t, int64ptr(250), a.LastGap30mS)
				require.Equal(t, int64ptr(250), a.MaxGap30mS)
			},
		},
		{
			name: "slow by a gap of exactly the 30s tick",
			in: activityInput(now, completeEvidence(runningWorker("w1",
				finishedAssistant("a1", now-100, now-100, issuedCall("view", "c1", now-100)),
				evidenceMessage("t1", "tool", now-80, now-80, toolResult("c1", now-80)),
				finishedAssistant("a2", now-50, now-50, issuedCall("edit", "c2", now-50)),
				evidenceMessage("t2", "tool", now-50, now-50, toolResult("c2", now-50)),
			)), map[string]bool{"w1": true}),
			state:  DelegationSlow,
			reason: "last result→call gap 30s",
		},
		{
			name: "an old maximum gap does not label a now-fast worker slow",
			in: activityInput(now, completeEvidence(runningWorker("w1",
				finishedAssistant("a1", now-400, now-400, issuedCall("view", "c1", now-400)),
				evidenceMessage("t1", "tool", now-350, now-350, toolResult("c1", now-350)),
				finishedAssistant("a2", now-300, now-300, issuedCall("view", "c2", now-300)),
				evidenceMessage("t2", "tool", now-70, now-70, toolResult("c2", now-70)),
				finishedAssistant("a3", now-50, now-50, issuedCall("edit", "c3", now-50)),
				evidenceMessage("t3", "tool", now-50, now-50, toolResult("c3", now-50)),
			)), map[string]bool{"w1": true}),
			state:  DelegationActive,
			reason: "worker active (edit 50s ago)",
			check: func(t *testing.T, a DelegationActivity) {
				require.Equal(t, int64ptr(20), a.LastGap30mS, "the latest completed gap decides the word")
				require.Equal(t, int64ptr(50), a.MaxGap30mS, "the maximum stays visible in detail")
			},
		},
		{
			name: "slow by confirmed model step at the 30s tick",
			in: activityInput(now, completeEvidence(runningWorker("w1",
				evidenceMessage("a1", "assistant", now-30, now-30, EvidencePart{Kind: "text"}), // no finish: step in flight
			)), map[string]bool{"w1": true}),
			state:  DelegationSlow,
			reason: "model step writing 30s",
		},
		{
			name: "29s step is active",
			in: activityInput(now, completeEvidence(runningWorker("w1",
				evidenceMessage("a1", "assistant", now-29, now-29, EvidencePart{Kind: "text"}),
			)), map[string]bool{"w1": true}),
			state:  DelegationActive,
			reason: "worker active (model step writing 29s)",
		},
		{
			name: "active by last tool",
			in: activityInput(now, completeEvidence(runningWorker("w1",
				finishedAssistant("a1", now-27, now-27, issuedCall("edit", "c1", now-27)),
				evidenceMessage("t1", "tool", now-27, now-27, toolResult("c1", now-27)),
			)), map[string]bool{"w1": true}),
			state:  DelegationActive,
			reason: "worker active (edit 27s ago)",
			check: func(t *testing.T, a DelegationActivity) {
				require.NotNil(t, a.Worker)
				require.NotNil(t, a.Worker.LastTool)
				require.Equal(t, "issued", a.Worker.LastTool.Basis)
			},
		},
		{
			name: "active by newer recorded step",
			in: activityInput(now, completeEvidence(runningWorker("w1",
				finishedAssistant("a1", now-27, now-27, issuedCall("edit", "c1", now-27)),
				evidenceMessage("a2", "assistant", now-20, now-20, EvidencePart{Kind: "reasoning", ReasoningStartedAt: now - 8}),
			)), map[string]bool{"w1": true}),
			state:  DelegationActive,
			reason: "worker active (model step reasoning 8s)",
		},
		{
			name: "incomplete message stats keep recent activity but never report zero",
			in: func() DelegationActivityInput {
				ev := completeEvidence(runningWorker("w1", finishedAssistant("a1", now-6, now-6)))
				ev.Roots[0].Workers[0].Unknown = []string{EvidenceUnknownMessageRows}
				ev.Roots[0].Workers[0].Complete = false
				ev.Roots[0].Complete = false
				ev.Complete = false
				ev.Unknown = []string{EvidenceUnknownMessageRows}
				return activityInput(now, ev, map[string]bool{"w1": true})
			}(),
			state:  DelegationActive,
			reason: "worker active (6s ago)",
			check: func(t *testing.T, a DelegationActivity) {
				require.Nil(t, a.Messages10m)
				require.Nil(t, a.Messages60m)
				require.Nil(t, a.Calls60m)
				require.False(t, a.Complete)
				require.Contains(t, a.UnknownFields, EvidenceUnknownMessageRows)
				require.NotContains(t, strings.ToLower(a.Reason), "hung")
			},
		},
		{
			name: "no baseline with capped rows is unknown, never hung",
			in: func() DelegationActivityInput {
				w := runningWorker("w1")
				w.Unknown = []string{EvidenceUnknownMessageRows}
				w.Complete = false
				ev := completeEvidence(w)
				ev.Roots[0].Complete = false
				ev.Complete = false
				ev.Unknown = []string{EvidenceUnknownMessageRows}
				return activityInput(now, ev, nil)
			}(),
			state:  DelegationUnknown,
			reason: "no recorded activity baseline",
			check: func(t *testing.T, a DelegationActivity) {
				require.NotContains(t, strings.ToLower(a.Reason), "hung")
				require.NotContains(t, strings.ToLower(a.Reason), "stalled")
			},
		},
		{
			name:   "alive is unknown without a separate liveness fact",
			in:     activityInput(now, completeEvidence(runningWorker("w1", finishedAssistant("a1", now-5, now-5))), nil),
			state:  DelegationActive,
			reason: "worker active (5s ago)",
			check: func(t *testing.T, a DelegationActivity) {
				require.NotNil(t, a.Worker)
				require.Equal(t, "unknown", a.Worker.Alive)
				require.Equal(t, "unknown", a.Worker.Phase)
			},
		},
		{
			name:   "dead liveness only from the supplied fact",
			in:     activityInput(now, completeEvidence(runningWorker("w1", finishedAssistant("a1", now-5, now-5))), map[string]bool{"w1": false}),
			state:  DelegationActive,
			reason: "worker active (5s ago)",
			check: func(t *testing.T, a DelegationActivity) {
				require.Equal(t, false, a.Worker.Alive)
				require.Equal(t, "finished", a.Worker.Phase)
			},
		},
		{
			name: "gap without stamps is unknown, not zero",
			in: activityInput(now, completeEvidence(runningWorker("w1",
				evidenceMessage("a1", "assistant", now-320, now-320, legacyCall("view", "c1")),
				evidenceMessage("t1", "tool", now-300, now-300, toolResult("c1", now-300)),
				finishedAssistant("a2", now-50, now-50, legacyCall("edit", "c2")),
				evidenceMessage("t2", "tool", now-50, now-50, toolResult("c2", now-50)),
			)), map[string]bool{"w1": true}),
			state:  DelegationActive,
			reason: "worker active (edit 50s ago)",
			check: func(t *testing.T, a DelegationActivity) {
				require.Nil(t, a.LastGap30mS)
				require.Nil(t, a.MaxGap30mS)
				require.Contains(t, a.UnknownFields, "gap_30m")
				require.NotNil(t, a.Worker.LastTool)
				require.Equal(t, "recorded", a.Worker.LastTool.Basis)
			},
		},
		{
			name: "complete window with no pair has no gap and no unknown",
			in: activityInput(now, completeEvidence(runningWorker("w1",
				finishedAssistant("a1", now-20, now-20, issuedCall("edit", "c1", now-20)),
				evidenceMessage("t1", "tool", now-20, now-20, toolResult("c1", now-20)),
			)), map[string]bool{"w1": true}),
			state:  DelegationActive,
			reason: "worker active (edit 20s ago)",
			check: func(t *testing.T, a DelegationActivity) {
				require.Nil(t, a.LastGap30mS)
				require.Nil(t, a.MaxGap30mS)
				require.NotContains(t, a.UnknownFields, "gap_30m")
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := ReduceDelegationActivity(tc.in)
			require.Equal(t, tc.state, got.State)
			require.Equal(t, tc.reason, got.Reason)
			if tc.check != nil {
				tc.check(t, got)
			}
		})
	}
}

func TestReduceDelegationActivity_ToolBuckets(t *testing.T) {
	t.Parallel()
	buckets := map[string]string{
		"view": "read", "grep": "read", "glob": "read", "ls": "read",
		"git_read": "read", "fs_read": "read", "fs_grep": "read", "fs_find": "read",
		"fs_list": "read", "fetch": "read", "sourcegraph": "read", "web_search": "read",
		"rush_info": "read", "rush_logs": "read", "list_mcp_resources": "read",
		"read_mcp_resource": "read",
		"edit":              "write", "multiedit": "write", "write": "write", "fs_replace": "write",
		"fs_write": "write", "fs_write_lines": "write", "fs_delete": "write", "download": "write",
		"bash": "command", "run_command": "command",
		"agent": "delegation", "agentic_fetch": "delegation", "batch_run": "delegation",
		"batch_add": "delegation", "batch_status": "delegation", "batch_output": "delegation",
		"batch_stop": "delegation", "await_tasks": "delegation", "ask_question": "delegation",
		"inspect_agent": "delegation", "inject_agent": "delegation", "stop_agent": "delegation",
		"read_delegation_transcript": "delegation",
		"todos":                      "other", "wakein": "other", "wakeon": "other", "wake_list": "other",
		"wake_cancel": "other", "loop": "other", "web_fetch": "other",
		"mcp_dynamic_tool": "other", "View": "other", "fs_unlisted": "other",
	}
	for name, want := range buckets {
		require.Equal(t, want, delegationToolBucket(name), "tool %q", name)
	}
}

func TestReduceDelegationActivity_ExactCallMix(t *testing.T) {
	t.Parallel()
	const now = int64(2_000_000_000)
	worker := runningWorker("w1", finishedAssistant("a1", now-5, now-5,
		issuedCall("view", "c1", now-5),
		issuedCall("edit", "c2", now-5),
		issuedCall("bash", "c3", now-5),
		issuedCall("agent", "c4", now-5),
		issuedCall("todos", "c5", now-5),
		issuedCall("mcp_dynamic_tool", "c6", now-5),
		// Repeating a call id in the same message must count once.
		issuedCall("view", "c1", now-5),
		// An unissued partial input is not a call.
		EvidencePart{Kind: "tool_call", ToolName: "write", CallID: "c7", Finished: false},
	))
	got := ReduceDelegationActivity(activityInput(now, completeEvidence(worker), map[string]bool{"w1": true}))
	require.NotNil(t, got.Calls60m)
	require.Equal(t, DelegationCallMix{Read: 1, Write: 1, Command: 1, Delegation: 1, Other: 2}, *got.Calls60m)
}

func TestReduceDelegationActivity_LiveMembershipAndTotal(t *testing.T) {
	t.Parallel()
	const now = int64(2_000_000_000)
	ev := DelegationEvidence{
		Owner: "owner",
		Roots: []DelegationRootEvidence{
			{RootID: "root", State: "running", Complete: true, Workers: []EvidenceWorker{
				runningWorker("live", finishedAssistant("a1", now-5, now-5)),
				{SessionID: "settled", NodeState: "completed", Messages: []EvidenceMessage{finishedAssistant("a2", now-5, now-5)}, Complete: true},
			}},
			{RootID: "finished-root", State: "completed", Complete: true, Workers: []EvidenceWorker{
				runningWorker("not-live", finishedAssistant("a3", now-5, now-5)),
			}},
		},
		Nested: []DelegationEvidence{{
			Owner:    "nested",
			Complete: true,
			Roots: []DelegationRootEvidence{{RootID: "nested-root", State: "running", Complete: true, Workers: []EvidenceWorker{
				runningWorker("nested-live", finishedAssistant("a4", now-5, now-5)),
				// The same session linked twice is one worker.
				runningWorker("live", finishedAssistant("a5", now-5, now-5)),
			}}},
		}},
	}
	total := 4
	in := activityInput(now, ev, map[string]bool{"live": true, "nested-live": true})
	in.Total = &total
	got := ReduceDelegationActivity(in)
	require.NotNil(t, got.Live)
	require.Equal(t, 2, *got.Live, "only nonterminal task children in nonterminal roots are live")
	require.Equal(t, &total, got.Total)
	require.Equal(t, []string{"live", "nested-live"}, DelegationLiveWorkerIDs(ev))
}

func TestReduceDelegationActivity_TieBreaksByFullChildID(t *testing.T) {
	t.Parallel()
	const now = int64(2_000_000_000)
	ev := completeEvidence(
		runningWorker("bbb", finishedAssistant("a1", now-5, now-5, issuedCall("view", "c1", now-5))),
		runningWorker("aaa", finishedAssistant("a2", now-5, now-5, issuedCall("edit", "c2", now-5))),
	)
	got := ReduceDelegationActivity(activityInput(now, ev, map[string]bool{"aaa": true, "bbb": true}))
	require.NotNil(t, got.Worker)
	require.Equal(t, "aaa", got.Worker.ID)
}

func TestReduceDelegationActivity_FormatSpan(t *testing.T) {
	t.Parallel()
	require.Equal(t, "30s", FormatDelegationSpan(30_000_000_000))
	require.Equal(t, "20m", FormatDelegationSpan(20*60_000_000_000))
	require.Equal(t, "4m10s", FormatDelegationSpan((4*60+10)*1_000_000_000))
	require.Equal(t, "2h5m", FormatDelegationSpan((2*60+5)*60*1_000_000_000))
}

// TestReduceDelegationActivity_GapScopesResultsPerStep pins that a reused call
// id cannot lend a later step's result to an earlier pair.
func TestReduceDelegationActivity_GapScopesResultsPerStep(t *testing.T) {
	t.Parallel()
	const now = int64(2_000_000_000)
	worker := runningWorker("w1",
		finishedAssistant("a1", now-320, now-320, issuedCall("view", "c1", now-320)),
		evidenceMessage("t1", "tool", now-300, now-300, toolResult("c1", now-300)),
		finishedAssistant("a2", now-100, now-100, issuedCall("edit", "c1", now-100)),
		evidenceMessage("t2", "tool", now-80, now-80, toolResult("c1", now-80)),
		finishedAssistant("a3", now-60, now-60, issuedCall("edit", "c2", now-60)),
		evidenceMessage("t3", "tool", now-60, now-60, toolResult("c2", now-60)),
	)
	got := ReduceDelegationActivity(activityInput(now, completeEvidence(worker), map[string]bool{"w1": true}))
	require.Equal(t, DelegationActive, got.State)
	require.Equal(t, int64ptr(20), got.LastGap30mS, "the latest pair uses only its own step's result")
	require.Equal(t, int64ptr(200), got.MaxGap30mS, "the earlier pair must not borrow the reused id's later result")
}

// TestReduceDelegationActivity_GapExcludesCanceledStep pins that a canceled
// step's calls never form a gap or a read bucket.
func TestReduceDelegationActivity_GapExcludesCanceledStep(t *testing.T) {
	t.Parallel()
	const now = int64(2_000_000_000)
	canceled := finishedAssistant("a1", now-300, now-300, issuedCall("view", "c1", now-300))
	canceled.Parts = append(canceled.Parts, EvidencePart{Kind: "finish", FinishReason: "canceled"})
	worker := runningWorker("w1",
		canceled,
		evidenceMessage("t1", "tool", now-280, now-280, toolResult("c1", now-280)),
		finishedAssistant("a2", now-100, now-100, issuedCall("edit", "c2", now-100)),
		evidenceMessage("t2", "tool", now-100, now-100, toolResult("c2", now-100)),
	)
	got := ReduceDelegationActivity(activityInput(now, completeEvidence(worker), map[string]bool{"w1": true}))
	require.Equal(t, DelegationActive, got.State)
	require.Nil(t, got.LastGap30mS, "a canceled step never completed a gap")
	require.Nil(t, got.MaxGap30mS)
	require.NotContains(t, got.UnknownFields, "gap_30m")
	require.NotNil(t, got.Calls60m)
	require.Equal(t, 0, got.Calls60m.Read, "the canceled read call is not an attempted call")
	require.Equal(t, 1, got.Calls60m.Write)
}

func TestDelegationActivityLabel(t *testing.T) {
	t.Parallel()
	require.Equal(t, "waiting", DelegationActivityLabel(DelegationWaiting))
	require.Equal(t, "waiting", DelegationActivityLabel(DelegationActive))
	require.Equal(t, "waiting", DelegationActivityLabel(DelegationReading))
	require.Equal(t, "waiting", DelegationActivityLabel(DelegationSlow))
	require.Equal(t, "stalled?", DelegationActivityLabel(DelegationStalled))
	require.Equal(t, "unknown", DelegationActivityLabel(DelegationUnknown))
}

// TestReduceDelegationActivity_OutstandingToolAfterFinishedStep models the
// persisted sequence: the assistant step finishes, then the tool runs and its
// result row is written afterwards. A missing result must still be a wait.
func TestReduceDelegationActivity_OutstandingToolAfterFinishedStep(t *testing.T) {
	t.Parallel()
	const now = int64(2_000_000_000)
	step := finishedAssistant("a1", now-5, now-5, issuedCall("bash", "c1", now-5))
	step.Parts = append(step.Parts, EvidencePart{Kind: "finish", FinishReason: "tool_use"})
	worker := runningWorker("w1", step)
	got := ReduceDelegationActivity(activityInput(now, completeEvidence(worker), map[string]bool{"w1": true}))
	require.Equal(t, DelegationWaiting, got.State)
	require.Equal(t, "command awaiting result", got.Reason)
}

// TestReduceDelegationActivity_CanceledCallIsNotOutstanding pins that a
// canceled finish record never becomes a tool wait.
func TestReduceDelegationActivity_CanceledCallIsNotOutstanding(t *testing.T) {
	t.Parallel()
	const now = int64(2_000_000_000)
	canceled := finishedAssistant("a1", now-5, now-5, issuedCall("bash", "c1", now-5))
	canceled.Parts = append(canceled.Parts, EvidencePart{Kind: "finish", FinishReason: "canceled"})
	got := ReduceDelegationActivity(activityInput(now, completeEvidence(runningWorker("w1", canceled)), map[string]bool{"w1": true}))
	require.NotEqual(t, DelegationWaiting, got.State)
	require.Equal(t, DelegationActive, got.State)
}

// TestReduceDelegationActivity_AssignmentBaseline pins that the 15m silence is
// measured from assignment, not from an old pre-assignment message row.
func TestReduceDelegationActivity_AssignmentBaseline(t *testing.T) {
	t.Parallel()
	const now = int64(2_000_000_000)

	t.Run("recent assignment with old row is not stalled", func(t *testing.T) {
		t.Parallel()
		worker := runningWorkerAt("w1", now-60, finishedAssistant("a1", now-3600, now-3600))
		got := ReduceDelegationActivity(activityInput(now, completeEvidence(worker), map[string]bool{"w1": true}))
		require.Equal(t, DelegationUnknown, got.State)
		require.Equal(t, "no recorded activity since assignment", got.Reason)
	})
	t.Run("assignment exactly 15m ago is stalled", func(t *testing.T) {
		t.Parallel()
		worker := runningWorkerAt("w1", now-900, finishedAssistant("a1", now-3600, now-3600))
		got := ReduceDelegationActivity(activityInput(now, completeEvidence(worker), map[string]bool{"w1": true}))
		require.Equal(t, DelegationStalled, got.State)
		require.Equal(t, "no recorded worker activity for 15m; process alive", got.Reason)
	})
	t.Run("assignment over 15m ago is stalled", func(t *testing.T) {
		t.Parallel()
		worker := runningWorkerAt("w1", now-1000, finishedAssistant("a1", now-3600, now-3600))
		got := ReduceDelegationActivity(activityInput(now, completeEvidence(worker), map[string]bool{"w1": true}))
		require.Equal(t, DelegationStalled, got.State)
		require.Equal(t, "no recorded worker activity for 16m40s; process alive", got.Reason)
	})
	t.Run("missing assignment with old row is unknown", func(t *testing.T) {
		t.Parallel()
		worker := runningWorkerAt("w1", 0, finishedAssistant("a1", now-3600, now-3600))
		got := ReduceDelegationActivity(activityInput(now, completeEvidence(worker), map[string]bool{"w1": true}))
		require.Equal(t, DelegationUnknown, got.State)
		require.Equal(t, "no assignment baseline", got.Reason)
	})
}

// TestReduceDelegationActivity_ZeroRowsAssignedStall pins that complete
// evidence, a known assignment at or beyond 15m, and a confirmed-alive child
// support stalled? without any message rows; capped or missing baselines stay
// unknown.
func TestReduceDelegationActivity_ZeroRowsAssignedStall(t *testing.T) {
	t.Parallel()
	const now = int64(2_000_000_000)

	t.Run("assigned exactly 15m ago with no messages is stalled", func(t *testing.T) {
		t.Parallel()
		worker := runningWorkerAt("w1", now-900)
		got := ReduceDelegationActivity(activityInput(now, completeEvidence(worker), map[string]bool{"w1": true}))
		require.Equal(t, DelegationStalled, got.State)
		require.Equal(t, "no recorded worker activity for 15m; process alive", got.Reason)
	})
	t.Run("capped message evidence stays unknown", func(t *testing.T) {
		t.Parallel()
		worker := runningWorkerAt("w1", now-900)
		worker.Unknown = []string{EvidenceUnknownMessageRows}
		worker.Complete = false
		ev := completeEvidence(worker)
		ev.Roots[0].Complete = false
		ev.Complete = false
		ev.Unknown = []string{EvidenceUnknownMessageRows}
		got := ReduceDelegationActivity(activityInput(now, ev, map[string]bool{"w1": true}))
		require.Equal(t, DelegationUnknown, got.State)
		require.Equal(t, "no recorded activity baseline", got.Reason)
	})
	t.Run("missing assignment stays unknown", func(t *testing.T) {
		t.Parallel()
		worker := runningWorkerAt("w1", 0)
		got := ReduceDelegationActivity(activityInput(now, completeEvidence(worker), map[string]bool{"w1": true}))
		require.Equal(t, DelegationUnknown, got.State)
		require.Equal(t, "no assignment baseline", got.Reason)
	})
}

// TestReduceDelegationActivity_FreshPulseDefeatsStall pins the separately
// sourced nonblocking process pulse input.
func TestReduceDelegationActivity_FreshPulseDefeatsStall(t *testing.T) {
	t.Parallel()
	const now = int64(2_000_000_000)
	worker := runningWorkerAt("w1", now-1200, finishedAssistant("a1", now-3600, now-3600))
	in := activityInput(now, completeEvidence(worker), map[string]bool{"w1": true})
	in.Pulse = map[string]int64{"w1": now - 5}
	got := ReduceDelegationActivity(in)
	require.Equal(t, DelegationUnknown, got.State)
	require.Equal(t, "no recorded activity since assignment", got.Reason)
}

// TestReduceDelegationActivity_IncompleteMembershipZeroWorkers pins that a
// read error or hierarchy cap with zero discovered workers never serializes
// exact zero counts or "none" gaps.
func TestReduceDelegationActivity_IncompleteMembershipZeroWorkers(t *testing.T) {
	t.Parallel()
	const now = int64(2_000_000_000)
	ev := DelegationEvidence{Owner: "owner", Complete: false, Unknown: []string{EvidenceUnknownHierarchyRows}}
	got := ReduceDelegationActivity(activityInput(now, ev, nil))
	require.Equal(t, DelegationUnknown, got.State)
	require.Equal(t, "evidence incomplete: hierarchy_rows", got.Reason)
	require.Nil(t, got.Live)
	require.Nil(t, got.Messages10m)
	require.Nil(t, got.Messages60m)
	require.Nil(t, got.Calls60m)
	require.Nil(t, got.LastGap30mS)
	require.Nil(t, got.MaxGap30mS)
	for _, name := range []string{"hierarchy_rows", "messages", "calls_60m", "gap_30m"} {
		require.Contains(t, got.UnknownFields, name)
	}
	raw, err := json.Marshal(got)
	require.NoError(t, err)
	var obj map[string]any
	require.NoError(t, json.Unmarshal(raw, &obj))
	require.Nil(t, obj["live"])
	require.Nil(t, obj["messages_10m"])
	require.Nil(t, obj["messages_60m"])
	require.Nil(t, obj["calls_60m"])
	require.Nil(t, obj["last_gap_30m_s"])
	require.Nil(t, obj["max_gap_30m_s"])
}

// TestReduceDelegationActivity_CappedMessagesKeepExactLive pins that complete
// membership keeps the known live count exact while capped message stats stay
// null.
func TestReduceDelegationActivity_CappedMessagesKeepExactLive(t *testing.T) {
	t.Parallel()
	const now = int64(2_000_000_000)
	w := runningWorker("w1", finishedAssistant("a1", now-6, now-6))
	w.Unknown = []string{EvidenceUnknownMessageRows}
	w.Complete = false
	ev := completeEvidence(w)
	ev.Roots[0].Complete = false
	ev.Complete = false
	ev.Unknown = []string{EvidenceUnknownMessageRows}
	got := ReduceDelegationActivity(activityInput(now, ev, map[string]bool{"w1": true}))
	require.Equal(t, DelegationActive, got.State)
	require.NotNil(t, got.Live)
	require.Equal(t, 1, *got.Live)
	require.Nil(t, got.Messages10m)
	require.Nil(t, got.Messages60m)
	require.Nil(t, got.Calls60m)
	require.Contains(t, got.UnknownFields, EvidenceUnknownMessageRows)
	raw, err := json.Marshal(got)
	require.NoError(t, err)
	require.Contains(t, string(raw), `"live":1`)
}

// TestReduceDelegationActivity_CompleteMembershipNoWorkers pins that a
// complete read with no assigned workers keeps state unknown and reports an
// exact zero live count rather than inventing a worker or an unknown count.
func TestReduceDelegationActivity_CompleteMembershipNoWorkers(t *testing.T) {
	t.Parallel()
	const now = int64(2_000_000_000)
	ev := DelegationEvidence{Owner: "owner", Complete: true}
	got := ReduceDelegationActivity(activityInput(now, ev, nil))
	require.Equal(t, DelegationUnknown, got.State)
	require.Equal(t, "no assigned worker", got.Reason)
	require.NotNil(t, got.Live)
	require.Equal(t, 0, *got.Live)
}

// TestReduceDelegationActivity_SameSecondRowIDOrder pins DB message order
// (created_at, rowid) over UUID order when a result ID sorts before its call.
func TestReduceDelegationActivity_SameSecondRowIDOrder(t *testing.T) {
	t.Parallel()
	const now = int64(2_000_000_000)
	withRow := func(m EvidenceMessage, rowID int64) EvidenceMessage {
		m.RowID = rowID
		return m
	}
	t.Run("no false outstanding tool wait", func(t *testing.T) {
		t.Parallel()
		call := withRow(finishedAssistant("m-call", now-5, now-5, issuedCall("bash", "c1", now-5)), 1)
		result := withRow(evidenceMessage("a-result", "tool", now-5, now-5, toolResult("c1", now-5)), 2)
		got := ReduceDelegationActivity(activityInput(now, completeEvidence(runningWorker("w1", call, result)), map[string]bool{"w1": true}))
		require.Equal(t, DelegationActive, got.State)
		require.Equal(t, "worker active (bash 5s ago)", got.Reason)
	})
	t.Run("latest step selection", func(t *testing.T) {
		t.Parallel()
		call := withRow(finishedAssistant("m-call", now-5, now-5, issuedCall("bash", "c1", now-5)), 1)
		result := withRow(evidenceMessage("a-result", "tool", now-5, now-5, toolResult("c1", now-5)), 2)
		step := withRow(evidenceMessage("a-step", "assistant", now-5, now-5, EvidencePart{Kind: "text"}), 3)
		got := ReduceDelegationActivity(activityInput(now, completeEvidence(runningWorker("w1", call, result, step)), map[string]bool{"w1": true}))
		require.Equal(t, DelegationActive, got.State)
		require.Equal(t, "worker active (model step writing 5s)", got.Reason)
		require.NotNil(t, got.Worker)
		require.NotNil(t, got.Worker.ModelStep)
		require.Equal(t, "writing", got.Worker.ModelStep.State)
	})
	t.Run("gap pairing", func(t *testing.T) {
		t.Parallel()
		firstCall := withRow(finishedAssistant("m-call-1", now-320, now-320, issuedCall("view", "c1", now-320)), 1)
		firstResult := withRow(evidenceMessage("a-res-1", "tool", now-320, now-320, toolResult("c1", now-320)), 2)
		secondCall := withRow(finishedAssistant("m-call-2", now-100, now-100, issuedCall("edit", "c2", now-100)), 3)
		secondResult := withRow(evidenceMessage("a-res-2", "tool", now-100, now-100, toolResult("c2", now-100)), 4)
		got := ReduceDelegationActivity(activityInput(now, completeEvidence(runningWorker("w1", firstCall, firstResult, secondCall, secondResult)), map[string]bool{"w1": true}))
		require.Equal(t, DelegationSlow, got.State)
		require.Equal(t, "last result→call gap 3m40s", got.Reason)
		require.Equal(t, int64ptr(220), got.LastGap30mS)
		require.Equal(t, int64ptr(220), got.MaxGap30mS)
	})
}

// TestReduceDelegationActivity_PartsCapBlocksStall drives the real bounded
// reader with a part byte cap smaller than one serialized assistant parts
// blob carrying an issued outstanding command. The reader nulls parts and marks
// the parts fact unknown; with a 20m-old assignment and an alive process the
// reducer must report unknown/incomplete naming parts, never stalled.
func TestReduceDelegationActivity_PartsCapBlocksStall(t *testing.T) {
	t.Parallel()
	const now = int64(2_000_000_000)
	conn := evidenceDB(t)
	insertRootRow(t, conn, "owner", "root", "call-root", "running")
	insertNode(t, conn, "owner", "root", "task", "root", "task", "running", "worker-a", 1)
	_, err := conn.ExecContext(t.Context(), `UPDATE batch_nodes SET created_at = ? WHERE node_id = ?`, now-1200, "task")
	require.NoError(t, err)
	parts := `[{"type":"tool_call","data":{"id":"call-1","name":"bash","finished":true,"issued_at":` +
		strconv.FormatInt(now-1200, 10) + `}}]`
	insertMessage(t, conn, "a1", "worker-a", "assistant", now-1200, now-1200, parts)
	partBytes := len(parts) - 1
	require.Less(t, partBytes, len(parts), "the cap must truly hide the serialized parts")

	walk := evidenceWalkWithLimits(t, conn, EvidenceRollupRowCap, partBytes)
	ev := walk.walkOwner(t.Context(), "owner", 0)
	worker := workerBySession(t, ev.Roots[0].Workers, "worker-a")
	require.EqualValues(t, now-1200, worker.AssignedAt)
	require.Len(t, worker.Messages, 1)
	require.Empty(t, worker.Messages[0].Parts, "the byte cap must null the issued command parts")
	require.Contains(t, worker.Unknown, EvidenceUnknownParts)
	require.False(t, worker.Complete)

	got := ReduceDelegationActivity(activityInput(now, ev, map[string]bool{"worker-a": true}))
	require.Equal(t, DelegationUnknown, got.State)
	require.Equal(t, "evidence incomplete: parts", got.Reason)
	require.Contains(t, got.UnknownFields, EvidenceUnknownParts)
	require.NotEqual(t, DelegationStalled, got.State)
	require.False(t, got.Complete)
}

// TestReduceDelegationActivity_AnyWorkerOutstandingDefeatsStall pins that an
// outstanding call from an older sibling defeats a stall even when the named
// freshest child has no calls.
func TestReduceDelegationActivity_AnyWorkerOutstandingDefeatsStall(t *testing.T) {
	t.Parallel()
	const now = int64(2_000_000_000)
	old := runningWorkerAt("w-old", now-3600, finishedAssistant("a1", now-1200, now-1200, issuedCall("bash", "c1", now-1200)))
	fresh := runningWorkerAt("w-fresh", now-60, finishedAssistant("a2", now-5, now-5))
	got := ReduceDelegationActivity(activityInput(now, completeEvidence(old, fresh), map[string]bool{"w-old": true, "w-fresh": true}))
	require.Equal(t, DelegationWaiting, got.State)
	require.Equal(t, "command awaiting result", got.Reason)
}

// TestReduceDelegationActivity_LegacyUnstampedResultMakesGapUnknown pins that
// a missing result_at makes gap stats unknown, never a complete no-pair.
func TestReduceDelegationActivity_LegacyUnstampedResultMakesGapUnknown(t *testing.T) {
	t.Parallel()
	const now = int64(2_000_000_000)
	worker := runningWorker("w1",
		finishedAssistant("a1", now-320, now-320, issuedCall("view", "c1", now-320)),
		evidenceMessage("t1", "tool", now-300, now-300, EvidencePart{Kind: "tool_result", CallID: "c1"}),
		finishedAssistant("a2", now-50, now-50, issuedCall("edit", "c2", now-50)),
		evidenceMessage("t2", "tool", now-50, now-50, toolResult("c2", now-50)),
	)
	got := ReduceDelegationActivity(activityInput(now, completeEvidence(worker), map[string]bool{"w1": true}))
	require.Equal(t, DelegationActive, got.State)
	require.Equal(t, "worker active (edit 50s ago)", got.Reason)
	require.Nil(t, got.LastGap30mS)
	require.Nil(t, got.MaxGap30mS)
	require.Contains(t, got.UnknownFields, "gap_30m")
	require.False(t, got.Complete)
}

// TestReduceDelegationActivity_OldUnstampedStepSkipped pins that a provably old unstamped step is skipped.
func TestReduceDelegationActivity_OldUnstampedStepSkipped(t *testing.T) {
	const now = int64(2_000_000_000)
	legacy := func(off int64) []EvidenceMessage {
		cid := "c" + strconv.Itoa(int(off))
		return []EvidenceMessage{finishedAssistant("a"+cid[1:], now-off, now-off, legacyCall("bash", cid)), evidenceMessage("t"+cid[1:], "tool", now-off, now-off, EvidencePart{Kind: "tool_result", CallID: cid})}
	}
	issued := func(off int64) []EvidenceMessage {
		cid := "c" + strconv.Itoa(int(off))
		return []EvidenceMessage{finishedAssistant("a"+cid[1:], now-off, now-off, issuedCall("edit", cid, now-off)), evidenceMessage("t"+cid[1:], "tool", now-off, now-off, toolResult(cid, now-off))}
	}
	run := func(msgs ...[]EvidenceMessage) DelegationActivity {
		return ReduceDelegationActivity(activityInput(now, completeEvidence(runningWorker("w1", slices.Concat(msgs...)...)), map[string]bool{"w1": true}))
	}
	slow := func(t *testing.T, got DelegationActivity) {
		require.Equal(t, DelegationSlow, got.State)
		require.Equal(t, "last result→call gap 4m30s", got.Reason)
		require.Equal(t, int64ptr(270), got.LastGap30mS)
		require.Equal(t, int64ptr(270), got.MaxGap30mS)
	}
	unknown := func(t *testing.T, got DelegationActivity, wantUnknown bool) {
		require.Equal(t, DelegationActive, got.State)
		require.Nil(t, got.LastGap30mS)
		require.Nil(t, got.MaxGap30mS)
		if wantUnknown {
			require.Contains(t, got.UnknownFields, "gap_30m")
			return
		}
		require.NotContains(t, got.UnknownFields, "gap_30m")
	}
	t.Run("unstamped result on old step is skipped", func(t *testing.T) { slow(t, run(legacy(3600), issued(320), issued(50))) })
	t.Run("unstamped issue on old step is skipped", func(t *testing.T) { slow(t, run(issued(3500), legacy(3400), issued(320), issued(50))) })
	t.Run("unstamped step inside window stays unknown", func(t *testing.T) { unknown(t, run(legacy(100), issued(320), issued(50)), true) })
	t.Run("old unstamped steps then text step", func(t *testing.T) {
		unknown(t, run(legacy(3500), legacy(3400), []EvidenceMessage{finishedAssistant("a9", now-20, now-20, EvidencePart{Kind: "text"})}), false)
	})
	t.Run("newest exactly at window start stays unknown", func(t *testing.T) {
		unknown(t, run(legacy(1800), legacy(1800), []EvidenceMessage{finishedAssistant("a9", now-20, now-20, EvidencePart{Kind: "text"})}), true)
	})
	t.Run("the gap ends at the EARLIEST call of the next step", func(t *testing.T) {
		two := []EvidenceMessage{
			finishedAssistant("a8", now-50, now-50, issuedCall("edit", "cx1", now-50), issuedCall("edit", "cx2", now-10)),
			evidenceMessage("t8", "tool", now-10, now-10, toolResult("cx1", now-50), toolResult("cx2", now-10)),
		}
		slow(t, run(issued(320), two))
	})
}

// TestReduceDelegationActivity_CancellingLeafIsNotStalled pins that a leaf
// being stopped under a running root reads as a cancellation wait, never as a
// stall, although its worker is alive and silent for 20 minutes.
func TestReduceDelegationActivity_CancellingLeafIsNotStalled(t *testing.T) {
	t.Parallel()
	const now = int64(2_000_000_000)
	worker := runningWorkerAt("w1", now-1200, finishedAssistant("a1", now-3600, now-3600))
	alive := map[string]bool{"w1": true}
	require.Equal(t, DelegationStalled, ReduceDelegationActivity(activityInput(now, completeEvidence(worker), alive)).State)
	worker.NodeState = "cancelling"
	got := ReduceDelegationActivity(activityInput(now, completeEvidence(worker), alive))
	require.Equal(t, DelegationWaiting, got.State)
	require.Equal(t, "cancellation", got.WaitKind)
	require.Equal(t, "waiting for cancellation", got.Reason)
}
