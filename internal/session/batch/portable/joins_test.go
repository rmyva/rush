package portable

import (
	"strings"
	"testing"

	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

func TestPlanRestoreOrderAndDeliveries(t *testing.T) {
	t.Parallel()
	conn, ctx := fixture(t)
	img, err := BuildImage(ctx, conn, "owner", "root1")
	require.NoError(t, err)
	plan, err := PlanRestore(img)
	require.NoError(t, err)

	// Starts follow the saved parent/ordinal order, never the node id sort.
	got := make([]string, 0, len(plan.Starts))
	for _, s := range plan.Starts {
		got = append(got, s.NodeID)
	}
	require.Equal(t, []string{"root1", "root1.a"}, got)
	require.Equal(t, int64(1), plan.Starts[0].Token)
	require.Equal(t, int64(2), plan.Starts[1].Token)

	// Exactly one delivery per outstanding join, at its saved position, in
	// saved order (zulu committed at 20 before alpha at 30) — even though
	// alpha sorts before zulu by identifier. The receipted zeta generation
	// is never delivered again.
	require.Len(t, plan.Deliveries, 2)
	require.Equal(t, "zulu-assistant", plan.Deliveries[0].Key.AssistantMessageID)
	require.Equal(t, int64(1), plan.Deliveries[0].Key.CallPosition)
	require.Equal(t, "call-child", plan.Deliveries[0].Key.ToolCallID)
	require.Equal(t, "root1.a", plan.Deliveries[0].NodeID)
	require.Equal(t, int64(4), plan.Deliveries[0].HistoryCursor)
	require.Equal(t, "alpha-assistant", plan.Deliveries[1].Key.AssistantMessageID)
	require.Equal(t, int64(1), plan.Deliveries[1].Key.CallPosition)
	require.Equal(t, int64(3), plan.Deliveries[1].HistoryCursor)
	for _, d := range plan.Deliveries {
		require.NotEqual(t, "zeta-assistant", d.Key.AssistantMessageID)
		require.Equal(t, "child", d.ChildSessionID)
		require.Equal(t, "childroot", d.ChildRootID)
	}
}

func TestPlanRestoreOperationSemantics(t *testing.T) {
	t.Parallel()
	conn, ctx := fixture(t)
	img, err := BuildImage(ctx, conn, "owner", "root1")
	require.NoError(t, err)
	plan, err := PlanRestore(img)
	require.NoError(t, err)

	// The recorded effect is reused, never re-executed.
	require.Equal(t, []string{"root1.a:2:1:1"}, plan.Reused)
	// Dispatched-without-result (the killed boundary state) and the durable
	// unknown each yield exactly ONE scoped decision, on the stored decision
	// identity; the prepared intent yields none. No command is repeated.
	require.Len(t, plan.Decisions, 2)
	require.Equal(t, Decision{
		DecisionID: "effect_unknown:root1:root1.a:2:1:2", NodeID: "root1.a",
		Reason: "effect dispatched without a recorded result",
	}, plan.Decisions[0])
	require.Equal(t, "effect_unknown:root1:root1.a:2:1:4", plan.Decisions[1].DecisionID)
	require.Equal(t, "root1.a", plan.Decisions[1].NodeID)
}

func TestPlanRestoreCorruptImageZeroStarts(t *testing.T) {
	t.Parallel()
	cases := map[string]Image{
		"version": {Version: ImageVersion + 1, Owner: "owner", Root: "root1", RootSequenceFloor: 1},
		"floor":   {Version: ImageVersion, Owner: "owner", Root: "root1", RootSequenceFloor: 0},
		"join": {
			Version: ImageVersion, Owner: "owner", Root: "root1", RootSequenceFloor: 1,
			Nodes: validRootNode(),
			Joins: []resume.JoinRecord{{Join: resume.Join{JoinKey: resume.JoinKey{
				OwnerSessionID: "owner", AssistantMessageID: "a", ToolCallID: "c",
			}, RootID: "root1", NodeID: "root1.a", Token: 0}}},
		},
		"cursor": {
			Version: ImageVersion, Owner: "owner", Root: "root1", RootSequenceFloor: 1,
			Nodes: validRootNode(),
			ParkCursors: []ParkCursorImage{{
				NodeID: "root1.a", Token: 1, DispatchID: "d",
				Cursor: 5, Steps: 2, Epoch: 1,
			}},
		},
	}
	for name, img := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			plan, err := PlanRestore(img)
			require.ErrorIs(t, err, ErrImageCorrupt)
			var corrupt *CorruptError
			require.ErrorAs(t, err, &corrupt)
			require.Equal(t, name, corrupt.Part)
			require.Empty(t, plan.Starts, "zero starts")
			require.Empty(t, plan.Deliveries)
			require.Empty(t, plan.Decisions)
		})
	}
}

func TestPlanRestoreTwoGenerationsShareCallID(t *testing.T) {
	t.Parallel()
	conn, ctx := fixture(t)
	img, err := BuildImage(ctx, conn, "owner", "root1")
	require.NoError(t, err)
	// Two outstanding generations reuse call-child; both are distinct joins
	// keyed by (assistant message, position); neither absorbs the other and
	// neither inherits the receipted zeta generation's receipt.
	plan, err := PlanRestore(img)
	require.NoError(t, err)
	keys := make([]string, 0, len(plan.Deliveries))
	for _, d := range plan.Deliveries {
		keys = append(keys, d.Key.AssistantMessageID+"@"+string(rune('0'+d.Key.CallPosition)))
	}
	require.ElementsMatch(t, []string{"zulu-assistant@1", "alpha-assistant@1"}, keys)
}

func validRootNode() []NodeImage {
	return []NodeImage{{BatchNode: db.BatchNode{
		NodeID: "root1", RootID: "root1", OwnerSessionID: "owner", ProjectionSequence: 3,
	}, ProjectionSequenceFloor: 3}}
}

// TestKillAcrossIntentAndResult kills the worker at the transaction
// boundary between the dispatched intent and the result record: the record
// transaction is aborted, leaving dispatched-without-result. The image
// reports unknown semantics and the plan routes exactly ONE decision; no
// operation row is appended and no command is repeated.
func TestKillAcrossIntentAndResult(t *testing.T) {
	t.Parallel()
	conn, ctx := fixture(t)
	countOps := func() int64 {
		var n int64
		require.NoError(t, conn.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM batch_effect_operations WHERE root_id='root1'`).Scan(&n))
		return n
	}
	tx, err := conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	digest := strings.Repeat("b", 64)
	_, err = db.New(tx).RecordBatchEffectOperation(ctx, db.RecordBatchEffectOperationParams{
		ResultJson: nullStr(`{"state":7,"code":"ok"}`), UpdatedAt: 11,
		RootID: "root1", NodeID: "root1.a", LogicalToken: 2, StepOrdinal: 1,
		OperationOrdinal: 4, AdapterName: "bash", AdapterVersion: "v1",
		InputDigest: digest, IdempotencyKey: "idem-4", OwnerSessionID: "owner",
		PlanDigest: strings.Repeat("a", 64),
	})
	require.NoError(t, err)
	require.NoError(t, tx.Rollback(), "the boundary kill aborts the record tx")
	require.Equal(t, int64(4), countOps(), "the kill appends no operation row")

	img, err := BuildImage(ctx, conn, "owner", "root1")
	require.NoError(t, err)
	var op4 *OperationImage
	for i := range img.Nodes[2].Operations {
		if img.Nodes[2].Operations[i].OperationOrdinal == 4 {
			op4 = &img.Nodes[2].Operations[i]
		}
	}
	require.NotNil(t, op4)
	require.Equal(t, "dispatched", op4.State)
	require.Empty(t, op4.ResultJSON, "no result survived the boundary kill")

	plan, err := PlanRestore(img)
	require.NoError(t, err)
	decisions := 0
	for _, d := range plan.Decisions {
		if d.DecisionID == "effect_unknown:root1:root1.a:2:1:4" {
			decisions++
		}
	}
	require.Equal(t, 1, decisions, "exactly ONE scoped decision for the operator")
	require.NotContains(t, plan.Reused, "root1.a:2:1:4", "a dispatched-without-result intent is never treated as recorded")
	require.Equal(t, int64(4), countOps(), "planning starts no provider and appends nothing")
}
