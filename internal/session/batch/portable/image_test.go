package portable

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"testing"

	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

// fixture builds a real nested tree through the store APIs: root1 is a live
// batch root with a completed append child (root1.z, ordinal 1) and a parked
// waiting child (root1.a, ordinal 2) carrying the effect ledger, the resume
// attempt, the open question and the park cursor; three assistant
// generations reuse one provider call id (call-child) with one receipt
// delivered to generation zeta; root2 is an independent sibling root.
func fixture(t *testing.T) (*sql.DB, context.Context) {
	t.Helper()
	ctx := context.Background()
	conn, err := db.Connect(ctx, t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(conn)) })
	q := db.New(conn)
	_, err = q.CreateSession(ctx, db.CreateSessionParams{ID: "owner", Title: "owner"})
	require.NoError(t, err)
	_, err = q.CreateSession(ctx, db.CreateSessionParams{ID: "child", Title: "child"})
	require.NoError(t, err)

	seedNode(t, q, db.ReserveBatchNodeParams{
		NodeID: "root1", RootID: "root1", OwnerSessionID: "owner", HostID: "host-1",
		RunnerID: "runner-1", Ordinal: 0, Kind: "batch", Mode: nullStr("parallel"),
		Notify: nullStr("all"), MaxParallel: 2, TimeoutNs: 5000, ToolCallID: nullStr("call-root"),
		InputHash: nullStr("hash-root"), OriginCli: 1, State: "running", Token: 1,
		ChildSessionID: nullStr("child"), RootSequence: 7, ProjectionSequence: 7,
		CreatedAt: 1, UpdatedAt: 1,
	})
	seedNode(t, q, db.ReserveBatchNodeParams{
		NodeID: "root1.z", RootID: "root1", OwnerSessionID: "owner", HostID: "host-1",
		RunnerID: "runner-1", ParentID: nullStr("root1"), Ordinal: 1, Kind: "task",
		State: "completed", OutcomeState: "completed", OutcomeCode: "ok",
		OutcomeSummary: "done", Attempts: 1, ProjectionSequence: 5, TaskKind: nullStr("agent"),
		CreatedAt: 1, UpdatedAt: 1,
	})
	_, err = conn.ExecContext(ctx, `UPDATE batch_nodes SET notice_selected = 1,
notice_kind = 'task', notice_state = 'completed', notice_cause = '',
notice_sequence = 5, notice_ordinal = 2, delivery = 'pending' WHERE node_id = 'root1.z'`)
	require.NoError(t, err)
	seedNode(t, q, db.ReserveBatchNodeParams{
		NodeID: "root1.a", RootID: "root1", OwnerSessionID: "owner", HostID: "host-1",
		RunnerID: "runner-1", ParentID: nullStr("root1"), Ordinal: 2, Kind: "task",
		State: "running", Token: 2, ChildSessionID: nullStr("child"),
		ControlPending: 1, ProjectionSequence: 6, TaskKind: nullStr("agent"), CreatedAt: 1, UpdatedAt: 1,
	})
	seedNode(t, q, db.ReserveBatchNodeParams{
		NodeID: "childroot", RootID: "childroot", OwnerSessionID: "child", HostID: "host-1",
		RunnerID: "runner-1", Ordinal: 0, Kind: "batch", Mode: nullStr("sequential"),
		ToolCallID: nullStr("call-childroot"), InputHash: nullStr("hash-childroot"),
		State: "running", Token: 1, RootSequence: 1, ProjectionSequence: 1,
		CreatedAt: 1, UpdatedAt: 1,
	})
	seedNode(t, q, db.ReserveBatchNodeParams{
		NodeID: "root2", RootID: "root2", OwnerSessionID: "owner", HostID: "host-9",
		RunnerID: "runner-9", Ordinal: 0, Kind: "batch", Mode: nullStr("sequential"), ToolCallID: nullStr("call-two"),
		InputHash: nullStr("hash-two"), State: "completed", Token: 1,
		RootSequence: 1, ProjectionSequence: 1, CreatedAt: 1, UpdatedAt: 1,
	})

	seedMessages(t, conn)

	// Participating requirements of the root's nodes (stored logic rows).
	_, err = conn.ExecContext(ctx, `INSERT INTO batch_logic_definitions
(node_id, root_id, owner_session_id, item_name, needs_json, if_source, definition_version)
VALUES ('root1.z', 'root1', 'owner', 'gather', '[]', NULL, 1),
       ('root1.a', 'root1', 'owner', 'delegate', '[{"tool":"bash"}]', 'on_fail==stop', 1)`)
	require.NoError(t, err)

	// Declared grants of the owning session.
	require.NoError(t, q.CreateSessionPermission(ctx, db.CreateSessionPermissionParams{
		ID: "perm-1", SessionID: "owner", ToolName: "bash", Action: "run", Path: "/w",
	}))
	require.NoError(t, q.CreateSessionPermission(ctx, db.CreateSessionPermissionParams{
		ID: "perm-2", SessionID: "owner", ToolName: "edit", Action: "write", Path: "/w/src",
	}))

	// LOCAL-Q profile of the root (mode row first: the profile FKs onto it).
	require.NoError(t, resume.RecordRootMode(ctx, conn, "root1", resume.ModeResumable, "hash-root"))
	require.NoError(t, resume.RecordRootProfileTx(ctx, q, "root1", "owner", resume.RootProfile{
		ProfileVersion: resume.ProfileVersionV1, EndpointKind: resume.ProfileEndpointInvokingProcess,
		PrincipalKind: resume.ProfilePrincipalHuman, PrincipalID: "human-1",
		ScopeKey: "scope-1", CreatedAt: 42,
	}))

	// Saved cursors and deadlines.
	require.NoError(t, q.UpsertBatchResumeAttempt(ctx, db.UpsertBatchResumeAttemptParams{
		RootID: "root1", NodeID: "root1.a", OwnerSessionID: "owner", LogicalToken: 2,
		AttemptOrdinal: 1, BoundChildSessionID: "child", HardDeadlineUnix: nullInt(999),
		LastQuestionSeq: 1, CreatedAt: 11,
	}))
	_, err = conn.ExecContext(ctx, `INSERT INTO batch_questions
(root_id, node_id, owner_session_id, logical_token, question_seq, child_session_id,
 parent_key, assistant_message_id, tool_call_id, call_position, question_text, options_json,
 route_revision, phase, created_at, hard_deadline, resume_by, time_floor)
VALUES ('root1', 'root1.a', 'owner', 2, 1, 'child', 'pk-1', 'alpha-assistant', 'call-child', 1,
 'continue?', '[]', 1, 'waiting_for_answer', 11, 999, 888, 7)`)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `INSERT INTO batch_adopt_park_cursors
(root_id, node_id, logical_token, dispatch_id, cursor, steps, epoch, created_at, updated_at)
VALUES ('root1', 'root1.a', 2, 'dispatch-1', 2, 3, 4, 5, 5)`)
	require.NoError(t, err)

	// One pending control of the root.
	_, err = q.CreateBatchControlRequest(ctx, db.CreateBatchControlRequestParams{
		RequestID: "ctl-1", OwnerSessionID: "owner", HostID: "host-1", RootID: "root1",
		NodeID: "root1.a", CreatedAt: 12,
	})
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `UPDATE batch_control_requests SET operation = 'stop' WHERE request_id = 'ctl-1'`)
	require.NoError(t, err)

	seedEffectLedger(t, ctx, conn)
	return conn, ctx
}

func seedNode(t *testing.T, q *db.Queries, v db.ReserveBatchNodeParams) {
	t.Helper()
	v.ControlState = "none"
	v.TaskGroup = ""
	if v.CreatedAt == 0 {
		v.CreatedAt, v.UpdatedAt = 1, 1
	}
	_, err := q.ReserveBatchNode(context.Background(), v)
	require.NoError(t, err)
}

func seedMessages(t *testing.T, conn *sql.DB) {
	t.Helper()
	// Three assistant generations reuse ONE provider call id (call-child);
	// alpha and zulu carry it at part position 1, zeta at position 0.
	_, err := conn.ExecContext(context.Background(), `
INSERT INTO messages (id, session_id, role, parts, created_at, updated_at) VALUES
('zeta-assistant', 'owner', 'assistant', '[{"type":"tool_call","data":{"id":"call-child","name":"agent","input":"{}","provider_executed":false,"finished":true}}]', 1, 1),
('alpha-assistant', 'owner', 'assistant', '[{"type":"tool_call","data":{"id":"call-other","name":"agent","input":"{}","provider_executed":false,"finished":true}},{"type":"tool_call","data":{"id":"call-child","name":"agent","input":"{}","provider_executed":false,"finished":true}}]', 2, 2),
('zulu-assistant', 'owner', 'assistant', '[{"type":"tool_call","data":{"id":"call-other","name":"agent","input":"{}","provider_executed":false,"finished":true}},{"type":"tool_call","data":{"id":"call-child","name":"agent","input":"{}","provider_executed":false,"finished":true}}]', 3, 3),
('receipt-1', 'owner', 'tool', '[{"type":"tool_result","data":{"tool_call_id":"call-child","name":"agent","content":"done"}}]', 4, 4)`)
	require.NoError(t, err)
}

// seedEffectLedger exercises the real resume store APIs: one recorded
// operation (reused on restore), one unknown operation with its durable
// decision, one still-prepared intent, one dispatched-without-result intent
// (the transaction-boundary kill state), and the joins with one delivered
// receipt. IDs are chosen so saved order (zulu at 20, alpha at 30) differs
// from identifier sort (alpha, zulu).
func seedEffectLedger(t *testing.T, ctx context.Context, conn *sql.DB) {
	t.Helper()
	store := resume.EffectRecorder{Conn: conn}
	digest := func(b byte) string { return strings.Repeat(string(rune(b)), 64) }
	joins := []resume.Join{
		{
			JoinKey: resume.JoinKey{
				OwnerSessionID: "owner", AssistantMessageID: "zeta-assistant",
				ToolCallID: "call-child", CallPosition: 0,
			},
			RootID: "root1", NodeID: "root1.a", Token: 2, ChildSessionID: "child",
			ChildRootID: "childroot", HistoryCursor: 2, At: 10,
		},
		{
			JoinKey: resume.JoinKey{
				OwnerSessionID: "owner", AssistantMessageID: "zulu-assistant",
				ToolCallID: "call-child", CallPosition: 1,
			},
			RootID: "root1", NodeID: "root1.a", Token: 2, ChildSessionID: "child",
			ChildRootID: "childroot", HistoryCursor: 4, At: 20,
		},
		{
			JoinKey: resume.JoinKey{
				OwnerSessionID: "owner", AssistantMessageID: "alpha-assistant",
				ToolCallID: "call-child", CallPosition: 1,
			},
			RootID: "root1", NodeID: "root1.a", Token: 2, ChildSessionID: "child",
			ChildRootID: "childroot", HistoryCursor: 3, At: 30,
		},
	}
	_, err := store.RecordStepPlanWithJoins(ctx, resume.StepPlanRecord{
		RootID: "root1", NodeID: "root1.a", OwnerSessionID: "owner", Token: 2,
		StepOrdinal: 1, PlanDigest: digest('a'), Budget: 5, At: 10,
	}, joins)
	require.NoError(t, err)

	ops := []resume.Operation{
		{
			RootID: "root1", NodeID: "root1.a", OwnerSessionID: "owner", Token: 2, StepOrdinal: 1,
			OperationOrdinal: 1, PlanDigest: digest('a'), InputDigest: digest('b'),
			AdapterName: "bash", AdapterVersion: "v1", IdempotencyKey: "idem-1", At: 10,
		},
		{
			RootID: "root1", NodeID: "root1.a", OwnerSessionID: "owner", Token: 2, StepOrdinal: 1,
			OperationOrdinal: 2, PlanDigest: digest('a'), InputDigest: digest('c'),
			AdapterName: "bash", AdapterVersion: "v1", IdempotencyKey: "idem-2", At: 10,
		},
		{
			RootID: "root1", NodeID: "root1.a", OwnerSessionID: "owner", Token: 2, StepOrdinal: 1,
			OperationOrdinal: 3, PlanDigest: digest('a'), InputDigest: digest('d'),
			AdapterName: "bash", AdapterVersion: "v1", At: 10,
		},
		{
			RootID: "root1", NodeID: "root1.a", OwnerSessionID: "owner", Token: 2, StepOrdinal: 1,
			OperationOrdinal: 4, PlanDigest: digest('a'), InputDigest: digest('e'),
			AdapterName: "bash", AdapterVersion: "v1", IdempotencyKey: "idem-4", At: 10,
		},
	}
	_, err = store.PrepareEffect(ctx, ops[0])
	require.NoError(t, err)
	require.NoError(t, store.DispatchEffect(ctx, ops[0]))
	require.NoError(t, store.RecordEffect(ctx, ops[0], jobbatch.Result{State: jobbatch.StateCompleted, Code: "ok"}))
	_, err = store.PrepareEffect(ctx, ops[1])
	require.NoError(t, err)
	require.NoError(t, store.DispatchEffect(ctx, ops[1]))
	rec, err := store.RecordEffectUnknown(ctx, ops[1])
	require.NoError(t, err)
	require.Equal(t, "effect_unknown:root1:root1.a:2:1:2", rec.DecisionID)
	_, err = store.PrepareEffect(ctx, ops[2])
	require.NoError(t, err)
	_, err = store.PrepareEffect(ctx, ops[3])
	require.NoError(t, err)
	require.NoError(t, store.DispatchEffect(ctx, ops[3]))

	delivered, err := store.DeliverJoin(ctx, joins[0].JoinKey, "receipt-1", 1, joins[0].JoinKey)
	require.NoError(t, err)
	require.False(t, delivered)
}

func nullStr(v string) sql.NullString { return sql.NullString{String: v, Valid: true} }
func nullInt(v int64) sql.NullInt64   { return sql.NullInt64{Int64: v, Valid: true} }

func TestBuildImageTreeFacts(t *testing.T) {
	t.Parallel()
	conn, ctx := fixture(t)
	img, err := BuildImage(ctx, conn, "owner", "root1")
	require.NoError(t, err)

	t.Run("identity and floors", func(t *testing.T) {
		t.Parallel()
		require.Equal(t, ImageVersion, img.Version)
		require.Equal(t, "owner", img.Owner)
		require.Equal(t, "root1", img.Root)
		require.Equal(t, "parallel", img.Mode)
		require.Equal(t, int64(7), img.RootSequenceFloor)
		require.True(t, img.ProfileFound)
		require.Equal(t, "v1", img.Profile.ProfileVersion)
		require.Equal(t, "scope-1", img.Profile.ScopeKey)
		require.Equal(t, "human-1", img.Profile.PrincipalID)
	})
	t.Run("saved parent ordinal node order", func(t *testing.T) {
		t.Parallel()
		ids := make([]string, 0, len(img.Nodes))
		for _, n := range img.Nodes {
			ids = append(ids, n.NodeID)
		}
		require.Equal(t, []string{"root1", "root1.z", "root1.a"}, ids)
		require.Equal(t, int64(7), img.Nodes[0].ProjectionSequenceFloor)
		require.Equal(t, int64(6), img.Nodes[2].ProjectionSequenceFloor)
	})
	t.Run("node facts as stored", func(t *testing.T) {
		t.Parallel()
		z := img.Nodes[1]
		require.Equal(t, "completed", z.State)
		require.Equal(t, "completed", z.OutcomeState)
		require.Equal(t, "ok", z.OutcomeCode)
		require.Equal(t, int64(1), z.NoticeSelected)
		require.Equal(t, "task", z.NoticeKind.String)
		a := img.Nodes[2]
		require.Equal(t, "running", a.State)
		require.Equal(t, int64(2), img.Nodes[0].MaxParallel)
		require.Equal(t, int64(5000), img.Nodes[0].TimeoutNs)
		require.Equal(t, int64(1), a.ControlPending)
		require.Equal(t, "child", a.ChildSessionID.String)
	})
	t.Run("requirements", func(t *testing.T) {
		t.Parallel()
		require.Equal(t, []Requirement{
			{
				NodeID: "root1.a", Name: "delegate", NeedsJSON: `[{"tool":"bash"}]`,
				IfSource: strPtr("on_fail==stop"), DefinitionVersion: 1,
			},
			{NodeID: "root1.z", Name: "gather", NeedsJSON: "[]", DefinitionVersion: 1},
		}, img.Requirements)
	})
	t.Run("grants", func(t *testing.T) {
		t.Parallel()
		require.Equal(t, "perm-1", img.Grants[0].ID)
		require.Equal(t, "bash", img.Grants[0].ToolName)
		require.Equal(t, "run", img.Grants[0].Action)
		require.Equal(t, int64(1), img.Grants[0].Enabled)
		require.Equal(t, "perm-2", img.Grants[1].ID)
		require.Equal(t, "edit", img.Grants[1].ToolName)
	})
	t.Run("operations and step", func(t *testing.T) {
		t.Parallel()
		a := img.Nodes[2]
		require.Len(t, a.Steps, 1)
		require.Equal(t, int64(5), a.Steps[0].Budget)
		require.Len(t, a.Operations, 4)
		require.Equal(t, "recorded", a.Operations[0].State)
		require.NotEmpty(t, a.Operations[0].ResultJSON)
		require.Empty(t, a.Operations[0].DecisionID)
		require.Equal(t, "unknown", a.Operations[1].State)
		require.Equal(t, "effect_unknown:root1:root1.a:2:1:2", a.Operations[1].DecisionID)
		require.Equal(t, "prepared", a.Operations[2].State)
		require.Equal(t, "dispatched", a.Operations[3].State)
		require.Empty(t, a.Operations[3].ResultJSON)
	})
	t.Run("joins with receipt", func(t *testing.T) {
		t.Parallel()
		require.Len(t, img.Joins, 3)
		// Saved commit order, never identifier order.
		require.Equal(t, []string{"zeta-assistant", "zulu-assistant", "alpha-assistant"},
			[]string{img.Joins[0].AssistantMessageID, img.Joins[1].AssistantMessageID, img.Joins[2].AssistantMessageID})
		require.Equal(t, "receipt-1", img.Joins[0].ReceiptMessageID)
		require.Equal(t, "zeta-assistant", img.Joins[0].ReceiptAssistantMessageID)
		require.Empty(t, img.Joins[1].ReceiptMessageID)
		require.Empty(t, img.Joins[2].ReceiptMessageID)
		require.Equal(t, int64(2), img.Joins[0].HistoryCursor)
		require.Equal(t, "childroot", img.Joins[0].ChildRootID)
	})
	t.Run("controls questions attempts cursors", func(t *testing.T) {
		t.Parallel()
		require.Len(t, img.Controls, 1)
		require.Equal(t, "ctl-1", img.Controls[0].RequestID)
		require.Equal(t, "pending", img.Controls[0].Status)
		require.Len(t, img.Questions, 1)
		require.Equal(t, "waiting_for_answer", img.Questions[0].Phase)
		require.Equal(t, int64(999), img.Questions[0].HardDeadline.Int64)
		require.Len(t, img.Attempts, 1)
		require.Equal(t, "child", img.Attempts[0].BoundChildSessionID)
		require.Len(t, img.ParkCursors, 1)
		require.Equal(t, ParkCursorImage{
			NodeID: "root1.a", Token: 2, DispatchID: "dispatch-1",
			Cursor: 2, Steps: 3, Epoch: 4,
		}, img.ParkCursors[0])
	})
}

func TestBuildImageAbsent(t *testing.T) {
	t.Parallel()
	conn, ctx := fixture(t)
	_, err := BuildImage(ctx, conn, "owner", "no-such-root")
	require.ErrorIs(t, err, ErrImageAbsent)
	var absent *AbsentError
	require.ErrorAs(t, err, &absent)
	require.Equal(t, "no-such-root", absent.Root)
}

func TestBuildImageUnreadable(t *testing.T) {
	t.Parallel()
	conn, ctx := fixture(t)
	_, err := conn.ExecContext(ctx, "DROP TABLE batch_delegation_joins")
	require.NoError(t, err)
	img, err := BuildImage(ctx, conn, "owner", "root1")
	require.ErrorIs(t, err, ErrImageUnreadable, "a read error is never an empty image")
	require.Equal(t, Image{}, img, "an unreadable read must not yield a usable image")
	var unreadable *UnreadableError
	require.ErrorAs(t, err, &unreadable)
	require.Equal(t, "joins", unreadable.Part)
}

func TestImageRoundTrip(t *testing.T) {
	t.Parallel()
	conn, ctx := fixture(t)
	img, err := BuildImage(ctx, conn, "owner", "root1")
	require.NoError(t, err)
	data, err := EncodeImage(img)
	require.NoError(t, err)
	got, err := DecodeImage(data)
	require.NoError(t, err)
	require.Equal(t, img, got)
}

func TestImageCorruptionZeroStarts(t *testing.T) {
	t.Parallel()
	conn, ctx := fixture(t)
	img, err := BuildImage(ctx, conn, "owner", "root1")
	require.NoError(t, err)
	plan, err := PlanRestore(img)
	require.NoError(t, err)
	require.NotEmpty(t, plan.Starts)
	data, err := EncodeImage(img)
	require.NoError(t, err)

	cases := map[string]func(*Image){
		"version": func(i *Image) { i.Version = ImageVersion + 1 },
		"floor":   func(i *Image) { i.RootSequenceFloor = 0 },
		"join": func(i *Image) {
			i.Joins[1].Token = 0
		},
		"cursor": func(i *Image) {
			i.ParkCursors[0].Cursor = 9
		},
		"node#root":  func(i *Image) { i.Nodes[len(i.Nodes)-1].RootID = "other-root" },
		"node#owner": func(i *Image) { i.Nodes[len(i.Nodes)-1].OwnerSessionID = "intruder" },
	}
	for name, mut := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var copy Image
			require.NoError(t, json.Unmarshal(data, &copy))
			mut(&copy)
			mutated, err := EncodeImage(copy)
			require.NoError(t, err)
			_, err = DecodeImage(mutated)
			require.ErrorIs(t, err, ErrImageCorrupt)
			var corrupt *CorruptError
			require.ErrorAs(t, err, &corrupt)
			require.Equal(t, strings.SplitN(name, "#", 2)[0], corrupt.Part)
			plan, err := PlanRestore(copy)
			require.ErrorIs(t, err, ErrImageCorrupt)
			require.Empty(t, plan.Starts)
			require.Empty(t, plan.Deliveries)
			require.Empty(t, plan.Decisions)
		})
	}
}

func TestUnrelatedRootImageUnchanged(t *testing.T) {
	t.Parallel()
	conn, ctx := fixture(t)
	before, err := BuildImage(ctx, conn, "owner", "root2")
	require.NoError(t, err)
	beforeBytes, err := EncodeImage(before)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx,
		`UPDATE batch_nodes SET state='failed', outcome_state='failed' WHERE node_id='root1'`)
	require.NoError(t, err)
	after, err := BuildImage(ctx, conn, "owner", "root2")
	require.NoError(t, err)
	afterBytes, err := EncodeImage(after)
	require.NoError(t, err)
	require.Equal(t, beforeBytes, afterBytes)
}

func strPtr(s string) *string { return &s }
