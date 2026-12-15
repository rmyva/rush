package resume

// resume_effect_test.go proves the EFFECT lane durable half (joint plan #263
// row 16): the prepared -> dispatched -> recorded | unknown transition table,
// the ONE bounded durable safe-adapter retry (including from the durable
// unknown state), the single effect_unknown decision identity per operation,
// the parent-call join bound to the real reserved tree and parent history with
// one result-delivery receipt, and the additive migration on a fresh store, an
// upgrade from the previous version and a reopen.

import (
	"context"
	"database/sql"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/db/dbtest"
	"github.com/PHPCraftdream/rush/internal/store/db/migrater"
	"github.com/PHPCraftdream/rush/internal/store/db/storepath"
	"github.com/stretchr/testify/require"
)

// effectFixture opens a fresh, fully migrated store with one owner session,
// one child session, one reserved root node (token 1), a child sub-batch root
// owned by that child, and the parent assistant/tool call history a join binds
// to.
func effectFixture(t *testing.T) (*sql.DB, context.Context) {
	t.Helper()
	ctx := context.Background()
	conn, err := db.Connect(ctx, t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(conn)) })
	q := db.New(conn)
	for _, id := range []string{"owner", "child"} {
		_, err := q.CreateSession(ctx, db.CreateSessionParams{ID: id, Title: id})
		require.NoError(t, err)
	}
	seedEffectNode(t, q, "root1", "owner")
	seedEffectNode(t, q, "subroot", "child")
	_, err = q.CreateMessage(ctx, db.CreateMessageParams{
		ID: "parent-assistant", SessionID: "owner", Role: "assistant",
		Parts: `[{"type":"tool_call","data":{"id":"call-child","name":"agent","input":"{}","provider_executed":false,"finished":true}}]`,
	})
	require.NoError(t, err)
	_, err = q.CreateMessage(ctx, db.CreateMessageParams{
		ID: "receipt-1", SessionID: "owner", Role: "tool",
		Parts: `[{"type":"tool_result","data":{"tool_call_id":"call-child","name":"agent","content":"done"}}]`,
	})
	require.NoError(t, err)
	_, err = q.CreateMessage(ctx, db.CreateMessageParams{
		ID: "receipt-other-call", SessionID: "owner", Role: "tool",
		Parts: `[{"type":"tool_result","data":{"tool_call_id":"call-other","name":"agent","content":"done"}}]`,
	})
	require.NoError(t, err)
	_, err = q.CreateMessage(ctx, db.CreateMessageParams{
		ID: "child-tool", SessionID: "child", Role: "tool",
		Parts: `[{"type":"tool_result","data":{"tool_call_id":"call-child","name":"agent","content":"done"}}]`,
	})
	require.NoError(t, err)
	return conn, ctx
}

func seedEffectNode(t *testing.T, q *db.Queries, nodeID, owner string) {
	t.Helper()
	_, err := q.ReserveBatchNode(context.Background(), db.ReserveBatchNodeParams{
		NodeID: nodeID, RootID: nodeID, OwnerSessionID: owner,
		HostID: "host-1", RunnerID: "runner-1", Ordinal: 0, Kind: "batch",
		ToolCallID: nullStr("call-" + nodeID), InputHash: nullStr("hash-" + nodeID),
		OriginCli: 1, Mode: nullStr("parallel"), Notify: nullStr("all"),
		TaskGroup: "", State: "pending", ControlState: "none", RootSequence: 1, ProjectionSequence: 1,
		Token: 1, ChildSessionID: nullStr("child"), CreatedAt: 1, UpdatedAt: 1,
	})
	require.NoError(t, err)
}

func effectOperation() Operation {
	return Operation{
		RootID: "root1", NodeID: "root1", OwnerSessionID: "owner",
		Token: 1, StepOrdinal: 1, OperationOrdinal: 1,
		PlanDigest: strings.Repeat("a", 64), InputDigest: strings.Repeat("b", 64),
		AdapterName: "shell", AdapterVersion: "1",
		IdempotencyKey: "launch:root1:call-1:shell", At: 100,
	}
}

func countRows(t *testing.T, conn *sql.DB, table string) int {
	t.Helper()
	var rows int
	require.NoError(t, conn.QueryRowContext(context.Background(),
		"SELECT count(*) FROM "+table).Scan(&rows))
	return rows
}

func TestEffectStorePreparedDispatchRecorded(t *testing.T) {
	conn, ctx := effectFixture(t)
	store := EffectRecorder{Conn: conn}
	op := effectOperation()

	// Token 0 resolves the LOGICAL attempt token from the reserved node; the
	// physical runner token is never the durable key.
	resolved := op
	resolved.Token = 0
	prepared, err := store.PrepareEffect(ctx, resolved)
	require.NoError(t, err)
	require.Equal(t, EffectPrepared, prepared.State)
	require.Equal(t, int64(1), prepared.Operation.Token)
	require.Nil(t, prepared.Result)
	require.Zero(t, prepared.RetryCount)

	// A repeated prepare is the same intent, not a second operation.
	replayed, err := store.PrepareEffect(ctx, op)
	require.NoError(t, err)
	require.Equal(t, EffectPrepared, replayed.State)

	require.NoError(t, store.DispatchEffect(ctx, op))
	require.ErrorIs(t, store.DispatchEffect(ctx, op), ErrEffectDispatched,
		"a dispatched intent is never dispatched twice")

	result := jobbatch.Result{State: jobbatch.StateCompleted, Code: "ok"}
	require.NoError(t, store.RecordEffect(ctx, op, result))
	require.NoError(t, store.RecordEffect(ctx, op, result), "the same result replays idempotently")
	require.ErrorIs(t, store.RecordEffect(ctx, op,
		jobbatch.Result{State: jobbatch.StateFailed, Code: "other"}), ErrEffectResultConflict)

	recorded, err := store.PrepareEffect(ctx, op)
	require.NoError(t, err)
	require.Equal(t, EffectRecorded, recorded.State)
	require.NotNil(t, recorded.Result)
	require.Equal(t, result, *recorded.Result)
	require.ErrorIs(t, store.DispatchEffect(ctx, op), ErrEffectDispatched)

	// A changed intent under the same operation identity is a hard mismatch:
	// plan, input, adapter version or idempotency key never inherit a row.
	for name, mutate := range map[string]func(*Operation){
		"plan":        func(o *Operation) { o.PlanDigest = strings.Repeat("c", 64) },
		"input":       func(o *Operation) { o.InputDigest = strings.Repeat("d", 64) },
		"adapter":     func(o *Operation) { o.AdapterVersion = "2" },
		"adapter-nm":  func(o *Operation) { o.AdapterName = "argv" },
		"idempotency": func(o *Operation) { o.IdempotencyKey = "other-key" },
	} {
		t.Run("mismatch/"+name, func(t *testing.T) {
			changed := op
			mutate(&changed)
			_, err := store.PrepareEffect(ctx, changed)
			require.ErrorIs(t, err, ErrEffectMismatch)
		})
	}

	// The operation is bound to the REAL reserved node: a wrong owner, a
	// wrong root or a stale token never creates or reads a row.
	for name, mutate := range map[string]func(*Operation){
		"owner": func(o *Operation) { o.OwnerSessionID = "child" },
		"root":  func(o *Operation) { o.RootID = "subroot" },
		"token": func(o *Operation) { o.Token = 2 },
	} {
		t.Run("binding/"+name, func(t *testing.T) {
			changed := effectOperation()
			mutate(&changed)
			_, err := store.PrepareEffect(ctx, changed)
			require.ErrorIs(t, err, ErrEffectBindingMismatch)
		})
	}
	require.Equal(t, 1, countRows(t, conn, "batch_effect_operations"))
}

func TestEffectStoreUnknownRetryRecords(t *testing.T) {
	conn, ctx := effectFixture(t)
	store := EffectRecorder{Conn: conn}
	op := effectOperation()
	_, err := store.PrepareEffect(ctx, op)
	require.NoError(t, err)
	require.NoError(t, store.DispatchEffect(ctx, op))
	decision, err := store.RecordEffectUnknown(ctx, op)
	require.NoError(t, err)
	require.NotEmpty(t, decision.DecisionID)

	// Without a durable retry/reconciliation intent the unknown result stays
	// unknown: no later claim may overwrite it.
	require.ErrorIs(t, store.RecordEffect(ctx, op,
		jobbatch.Result{State: jobbatch.StateCompleted}), ErrEffectUnknownOutcome)

	// A changed identity is refused even for the retry intent.
	changed := op
	changed.InputDigest = strings.Repeat("f", 64)
	require.ErrorIs(t, store.RetryEffect(ctx, changed), ErrEffectMismatch)

	// The ONE durable safe retry from the unknown state, then its matching
	// result: the decision stays as history and the operation becomes recorded.
	require.NoError(t, store.RetryEffect(ctx, op))
	require.NoError(t, store.RecordEffect(ctx, op,
		jobbatch.Result{State: jobbatch.StateCompleted, Code: "retried"}))
	recorded, err := store.PrepareEffect(ctx, op)
	require.NoError(t, err)
	require.Equal(t, EffectRecorded, recorded.State)
	require.Equal(t, decision.DecisionID, recorded.DecisionID)
	require.Equal(t, int64(1), recorded.RetryCount)
	require.NotNil(t, recorded.Result)
	require.Equal(t, "retried", recorded.Result.Code)
	require.Equal(t, 1, countRows(t, conn, "batch_effect_decisions"))

	// A recorded operation is never retried; the result is final.
	require.ErrorIs(t, store.RetryEffect(ctx, op), ErrEffectResultConflict)

	// The retry budget is one: a second retry intent for an operation that is
	// still unrecorded is refused.
	budget := effectOperation()
	budget.OperationOrdinal = 2
	_, err = store.PrepareEffect(ctx, budget)
	require.NoError(t, err)
	require.NoError(t, store.DispatchEffect(ctx, budget))
	require.NoError(t, store.RetryEffect(ctx, budget))
	require.ErrorIs(t, store.RetryEffect(ctx, budget), ErrEffectRetryExhausted)
}

func TestEffectStoreReconcileAfterExhaustedRetry(t *testing.T) {
	conn, ctx := effectFixture(t)
	store := EffectRecorder{Conn: conn}
	op := effectOperation()
	_, err := store.PrepareEffect(ctx, op)
	require.NoError(t, err)
	require.NoError(t, store.DispatchEffect(ctx, op))
	decision, err := store.RecordEffectUnknown(ctx, op)
	require.NoError(t, err)
	require.NoError(t, store.RetryEffect(ctx, op))
	_, err = store.RecordEffectUnknown(ctx, op)
	require.NoError(t, err)
	require.ErrorIs(t, store.RetryEffect(ctx, op), ErrEffectRetryExhausted,
		"the replay retry budget is exhausted")
	require.Equal(t, 1, countRows(t, conn, "batch_effect_decisions"))

	// The registered receiver lookup found the durable result: it is recorded
	// directly against the matching unknown operation in one transaction,
	// without consuming the (exhausted) retry budget and without touching the
	// decision row.
	found := jobbatch.Result{State: jobbatch.StateCompleted, Code: "receiver_saved"}
	require.NoError(t, store.ReconcileEffect(ctx, op, found))
	recorded, err := store.PrepareEffect(ctx, op)
	require.NoError(t, err)
	require.Equal(t, EffectRecorded, recorded.State)
	require.Equal(t, int64(1), recorded.RetryCount, "reconciliation never consumes the retry budget")
	require.Equal(t, decision.DecisionID, recorded.DecisionID, "the decision identity remains")
	require.NotNil(t, recorded.Result)
	require.Equal(t, found.Code, recorded.Result.Code)
	require.Equal(t, 1, countRows(t, conn, "batch_effect_decisions"))
	require.NoError(t, store.ReconcileEffect(ctx, op, found), "the same reconciliation replays")

	// A changed adapter identity or input never reconciles.
	for name, mutate := range map[string]func(*Operation){
		"adapter":     func(o *Operation) { o.AdapterVersion = "2" },
		"input":       func(o *Operation) { o.InputDigest = strings.Repeat("f", 64) },
		"idempotency": func(o *Operation) { o.IdempotencyKey = "other" },
	} {
		t.Run("mismatch/"+name, func(t *testing.T) {
			changed := op
			mutate(&changed)
			require.ErrorIs(t, store.ReconcileEffect(ctx, changed, found), ErrEffectMismatch)
		})
	}

	// A merely prepared operation has no dispatch intent: the lookup result
	// is never bound to it.
	unprepared := effectOperation()
	unprepared.OperationOrdinal = 2
	_, err = store.PrepareEffect(ctx, unprepared)
	require.NoError(t, err)
	require.ErrorIs(t, store.ReconcileEffect(ctx, unprepared, found), ErrEffectNotPrepared)
}

func TestEffectStoreUnknownDecisionDeduped(t *testing.T) {
	conn, ctx := effectFixture(t)
	store := EffectRecorder{Conn: conn}
	op := effectOperation()
	_, err := store.PrepareEffect(ctx, op)
	require.NoError(t, err)

	// A merely prepared operation was never dispatched: no decision is ever
	// recorded for it, it dispatches once instead.
	_, err = store.RecordEffectUnknown(ctx, op)
	require.ErrorIs(t, err, ErrEffectNotPrepared)
	require.Zero(t, countRows(t, conn, "batch_effect_decisions"))

	require.NoError(t, store.DispatchEffect(ctx, op))
	first, err := store.RecordEffectUnknown(ctx, op)
	require.NoError(t, err)
	require.Equal(t, EffectUnknown, first.State)
	require.Nil(t, first.Result)
	require.NotEmpty(t, first.DecisionID)

	// Exactly ONE durable decision identity exists for the operation; a
	// repeated delivery returns the same identity and writes nothing.
	second, err := store.RecordEffectUnknown(ctx, op)
	require.NoError(t, err)
	require.Equal(t, first.DecisionID, second.DecisionID)
	require.Equal(t, 1, countRows(t, conn, "batch_effect_decisions"))

	// The unknown outcome is terminal for a non-retried operation: no later
	// result may overwrite it and no second dispatch is ever admitted.
	require.ErrorIs(t, store.RecordEffect(ctx, op,
		jobbatch.Result{State: jobbatch.StateCompleted}), ErrEffectUnknownOutcome)
	require.ErrorIs(t, store.DispatchEffect(ctx, op), ErrEffectDispatched)
	after, err := store.PrepareEffect(ctx, op)
	require.NoError(t, err)
	require.Equal(t, EffectUnknown, after.State)
	require.Equal(t, first.DecisionID, after.DecisionID)
	require.Nil(t, after.Result)
}

func readEffectRow(t *testing.T, conn *sql.DB, op Operation) db.BatchEffectOperation {
	t.Helper()
	row, err := db.New(conn).GetBatchEffectOperation(context.Background(), db.GetBatchEffectOperationParams{
		RootID: op.RootID, NodeID: op.NodeID, LogicalToken: op.Token,
		StepOrdinal: op.StepOrdinal, OperationOrdinal: op.OperationOrdinal,
	})
	require.NoError(t, err)
	return row
}

// TestEffectTransitionsRejectChangedOwnerAndPlan proves every durable
// transition CAS binds the exact owner session and canonical plan digest in
// addition to the adapter/input/key identity: a changed owner or plan digest
// is refused and the stored row is left byte-identical.
func TestEffectTransitionsRejectChangedOwnerAndPlan(t *testing.T) {
	dispatched := func(t *testing.T, ctx context.Context, store EffectRecorder, op Operation) {
		t.Helper()
		_, err := store.PrepareEffect(ctx, op)
		require.NoError(t, err)
		require.NoError(t, store.DispatchEffect(ctx, op))
	}
	cases := []struct {
		name      string
		setup     func(*testing.T, context.Context, EffectRecorder, Operation)
		attempt   func(context.Context, EffectRecorder, Operation) error
		wantState string
	}{
		{
			name: "dispatch",
			setup: func(t *testing.T, ctx context.Context, store EffectRecorder, op Operation) {
				t.Helper()
				_, err := store.PrepareEffect(ctx, op)
				require.NoError(t, err)
			},
			attempt: func(ctx context.Context, store EffectRecorder, op Operation) error {
				return store.DispatchEffect(ctx, op)
			},
			wantState: EffectPrepared,
		},
		{
			name:  "record",
			setup: dispatched,
			attempt: func(ctx context.Context, store EffectRecorder, op Operation) error {
				return store.RecordEffect(ctx, op, jobbatch.Result{State: jobbatch.StateCompleted})
			},
			wantState: EffectDispatched,
		},
		{
			name:  "reconcile",
			setup: dispatched,
			attempt: func(ctx context.Context, store EffectRecorder, op Operation) error {
				return store.ReconcileEffect(ctx, op, jobbatch.Result{State: jobbatch.StateCompleted})
			},
			wantState: EffectDispatched,
		},
		{
			name:  "retry",
			setup: dispatched,
			attempt: func(ctx context.Context, store EffectRecorder, op Operation) error {
				return store.RetryEffect(ctx, op)
			},
			wantState: EffectDispatched,
		},
		{
			name:  "mark-unknown",
			setup: dispatched,
			attempt: func(ctx context.Context, store EffectRecorder, op Operation) error {
				_, err := store.RecordEffectUnknown(ctx, op)
				return err
			},
			wantState: EffectDispatched,
		},
	}
	changes := []struct {
		name   string
		mutate func(*Operation)
	}{
		{"owner", func(o *Operation) { o.OwnerSessionID = "child" }},
		{"plan", func(o *Operation) { o.PlanDigest = strings.Repeat("c", 64) }},
	}
	for _, tc := range cases {
		for _, change := range changes {
			t.Run(tc.name+"/"+change.name, func(t *testing.T) {
				conn, ctx := effectFixture(t)
				store := EffectRecorder{Conn: conn}
				op := effectOperation()
				tc.setup(t, ctx, store, op)
				before := readEffectRow(t, conn, op)
				changed := op
				change.mutate(&changed)
				require.ErrorIs(t, tc.attempt(ctx, store, changed), ErrEffectMismatch)
				after := readEffectRow(t, conn, op)
				require.Equal(t, before, after, "refused transition must not modify the stored row")
				require.Equal(t, tc.wantState, after.State)
				require.Zero(t, countRows(t, conn, "batch_effect_decisions"))
			})
		}
	}
}

func TestEffectStepPlanIdentityPersists(t *testing.T) {
	conn, ctx := effectFixture(t)
	store := EffectRecorder{Conn: conn}
	rec := StepPlanRecord{
		RootID: "root1", NodeID: "root1", OwnerSessionID: "owner",
		Token: 1, StepOrdinal: 1, PlanDigest: strings.Repeat("a", 64), Budget: 2, At: 100,
	}
	stored, err := store.RecordStepPlan(ctx, rec)
	require.NoError(t, err)
	require.Equal(t, rec.PlanDigest, stored.PlanDigest)

	replayed, err := store.RecordStepPlan(ctx, rec)
	require.NoError(t, err)
	require.Equal(t, rec.Budget, replayed.Budget)

	changed := rec
	changed.Budget = 5
	_, err = store.RecordStepPlan(ctx, changed)
	require.ErrorIs(t, err, ErrEffectStepMismatch, "a rebound budget is rejected")

	redigested := rec
	redigested.PlanDigest = strings.Repeat("c", 64)
	_, err = store.RecordStepPlan(ctx, redigested)
	require.ErrorIs(t, err, ErrEffectStepMismatch, "a changed whole-plan digest is rejected")
	require.Equal(t, 1, countRows(t, conn, "batch_effect_steps"), "no second plan row is written")
}

func joinFixture() Join {
	return Join{
		JoinKey: JoinKey{
			OwnerSessionID: "owner", AssistantMessageID: "parent-assistant",
			ToolCallID: "call-child", CallPosition: 0,
		},
		RootID: "root1", NodeID: "root1", Token: 1,
		ChildSessionID: "child", ChildRootID: "subroot", HistoryCursor: 2, At: 100,
	}
}

func TestDelegationJoinDeliveredOnce(t *testing.T) {
	conn, ctx := effectFixture(t)
	store := EffectRecorder{Conn: conn}
	join := joinFixture()

	stored, err := store.RecordJoin(ctx, join)
	require.NoError(t, err)
	require.Equal(t, "subroot", stored.ChildRootID)
	require.Equal(t, int64(2), stored.HistoryCursor)
	require.Empty(t, stored.ReceiptMessageID)

	// Both ends are persisted: the parent assistant message, tool call id and
	// position, the child session/sub-batch root and the parent cursor.
	var assistantMessage, childSession, childRoot string
	var position, cursor int64
	require.NoError(t, conn.QueryRowContext(ctx,
		`SELECT assistant_message_id, call_position, child_session_id, child_root_id, history_cursor
		 FROM batch_delegation_joins WHERE owner_session_id='owner' AND assistant_message_id='parent-assistant'
		 AND tool_call_id='call-child' AND call_position=0`).
		Scan(&assistantMessage, &position, &childSession, &childRoot, &cursor))
	require.Equal(t, "parent-assistant", assistantMessage)
	require.Equal(t, int64(0), position)
	require.Equal(t, "child", childSession)
	require.Equal(t, "subroot", childRoot)
	require.Equal(t, int64(2), cursor)

	// A repeated generation reusing the call id never acquires a second child
	// or a second row; any changed link is a conflict.
	replayed, err := store.RecordJoin(ctx, join)
	require.NoError(t, err)
	require.Equal(t, stored.JoinKey, replayed.JoinKey)
	// A distinct assistant message reusing the call id is a separate join and
	// must bind to its own real parent message; a missing one is refused.
	regenerated := join
	regenerated.AssistantMessageID = "parent-assistant-2"
	_, err = store.RecordJoin(ctx, regenerated)
	require.ErrorIs(t, err, ErrJoinBindingMismatch, "a distinct assistant message must bind as a separate join")
	for name, mutate := range map[string]func(*Join){
		"child":    func(j *Join) { j.ChildSessionID = "owner" },
		"sub-root": func(j *Join) { j.ChildRootID = "" },
		"position": func(j *Join) { j.CallPosition = 1 },
		"cursor":   func(j *Join) { j.HistoryCursor = 3 },
		"token":    func(j *Join) { j.Token = 2 },
		"node":     func(j *Join) { j.NodeID = "subroot" },
	} {
		t.Run("conflict/"+name, func(t *testing.T) {
			changed := join
			mutate(&changed)
			_, err := store.RecordJoin(ctx, changed)
			require.Error(t, err)
		})
	}
	require.Equal(t, 1, countRows(t, conn, "batch_delegation_joins"))

	// The receipt must be the parent's real tool result addressed to this
	// call; nothing is written before that validation.
	_, err = store.DeliverJoin(ctx, join.JoinKey, "child-tool", 1, join.JoinKey)
	require.ErrorIs(t, err, ErrJoinBindingMismatch, "a child-session message is not the parent receipt")
	_, err = store.DeliverJoin(ctx, join.JoinKey, "receipt-other-call", 1, join.JoinKey)
	require.ErrorIs(t, err, ErrJoinBindingMismatch, "a receipt for another call is not this join's receipt")

	// A distinct assistant message is a different join key: it cannot deliver
	// or replay this join's receipt, and the stored receipt stays untouched.
	wrongGeneration := join.JoinKey
	wrongGeneration.AssistantMessageID = "parent-assistant-2"
	_, err = store.DeliverJoin(ctx, wrongGeneration, "receipt-1", 1, wrongGeneration)
	require.ErrorIs(t, err, ErrValidation, "a distinct assistant message has no join")
	var receipt sql.NullString
	var receiptRevision sql.NullInt64
	require.NoError(t, conn.QueryRowContext(ctx,
		`SELECT delivery_receipt_message_id, delivery_revision
		 FROM batch_delegation_joins WHERE owner_session_id='owner' AND assistant_message_id='parent-assistant'
		 AND tool_call_id='call-child' AND call_position=0`).
		Scan(&receipt, &receiptRevision))
	require.False(t, receipt.Valid, "a refused delivery writes no receipt")
	require.False(t, receiptRevision.Valid, "a refused delivery writes no revision")

	delivered, err := store.DeliverJoin(ctx, join.JoinKey, "receipt-1", 1, join.JoinKey)
	require.NoError(t, err)
	require.False(t, delivered)
	delivered, err = store.DeliverJoin(ctx, join.JoinKey, "receipt-1", 1, join.JoinKey)
	require.NoError(t, err)
	require.True(t, delivered, "the same receipt replays")
	_, err = store.DeliverJoin(ctx, wrongGeneration, "receipt-1", 1, wrongGeneration)
	require.ErrorIs(t, err, ErrValidation, "a distinct assistant message cannot replay")
	require.NoError(t, conn.QueryRowContext(ctx,
		`SELECT delivery_receipt_message_id, delivery_revision
		 FROM batch_delegation_joins WHERE owner_session_id='owner' AND assistant_message_id='parent-assistant'
		 AND tool_call_id='call-child' AND call_position=0`).
		Scan(&receipt, &receiptRevision))
	require.Equal(t, "receipt-1", receipt.String, "the stored receipt is unaffected")
	require.Equal(t, int64(1), receiptRevision.Int64)
	require.Equal(t, 1, countRows(t, conn, "batch_delegation_joins"))

	// A real second assistant message with the same provider call id is its
	// own join and can carry its own receipt.
	_, err = conn.ExecContext(ctx,
		`INSERT INTO messages (id, session_id, role, parts, created_at, updated_at)
		 VALUES ('parent-assistant-2', 'owner', 'assistant',
		 '[{"type":"tool_call","data":{"id":"call-child","name":"agent","input":"{}","provider_executed":false,"finished":true}}]', 1, 1);
		 INSERT INTO messages (id, session_id, role, parts, created_at, updated_at)
		 VALUES ('receipt-second', 'owner', 'tool',
		 '[{"type":"tool_result","data":{"tool_call_id":"call-child","name":"agent","content":"done"}}]', 1, 1)`)
	require.NoError(t, err)
	second, err := store.RecordJoin(ctx, regenerated)
	require.NoError(t, err)
	require.Equal(t, "parent-assistant-2", second.AssistantMessageID)
	delivered, err = store.DeliverJoin(ctx, second.JoinKey, "receipt-second", 1, second.JoinKey)
	require.NoError(t, err)
	require.False(t, delivered)
	require.Equal(t, 2, countRows(t, conn, "batch_delegation_joins"))

	// A second call position under the same message/call id binds only when
	// that message really carries a second tool_call at that position.
	_, err = conn.ExecContext(ctx,
		`INSERT INTO messages (id, session_id, role, parts, created_at, updated_at)
		 VALUES ('parent-two-calls', 'owner', 'assistant',
		 '[{"type":"tool_call","data":{"id":"call-first","name":"agent","input":"{}","provider_executed":false,"finished":true}},{"type":"tool_call","data":{"id":"call-second","name":"agent","input":"{}","provider_executed":false,"finished":true}}]', 1, 1)`)
	require.NoError(t, err)
	atPositionOne := join
	atPositionOne.AssistantMessageID = "parent-two-calls"
	atPositionOne.CallPosition = 1
	atPositionOne.ToolCallID = "call-second"
	third, err := store.RecordJoin(ctx, atPositionOne)
	require.NoError(t, err)
	require.Equal(t, int64(1), third.CallPosition)
	require.Equal(t, 3, countRows(t, conn, "batch_delegation_joins"))
}

func TestDelegationReceiptBoundToGeneration(t *testing.T) {
	for _, order := range []string{"forward", "reverse"} {
		t.Run(order, func(t *testing.T) {
			conn, ctx := effectFixture(t)
			store := EffectRecorder{Conn: conn}
			first := joinFixture()
			_, err := store.RecordJoin(ctx, first)
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx,
				`INSERT INTO messages (id, session_id, role, parts, created_at, updated_at)
				 VALUES ('parent-assistant-2', 'owner', 'assistant',
				 '[{"type":"tool_call","data":{"id":"call-child","name":"agent","input":"{}","provider_executed":false,"finished":true}}]', 2, 2);
				 INSERT INTO messages (id, session_id, role, parts, created_at, updated_at)
				 VALUES ('receipt-second', 'owner', 'tool',
				 '[{"type":"tool_result","data":{"tool_call_id":"call-child","name":"agent","content":"done"}}]', 2, 2)`)
			require.NoError(t, err)
			second := first
			second.AssistantMessageID = "parent-assistant-2"
			_, err = store.RecordJoin(ctx, second)
			require.NoError(t, err)

			_, err = store.DeliverJoin(ctx, first.JoinKey, "receipt-second", 1, second.JoinKey)
			require.ErrorIs(t, err, ErrJoinConflict, "generation 1 cannot claim generation 2's result")
			_, err = store.DeliverJoin(ctx, second.JoinKey, "receipt-1", 1, first.JoinKey)
			require.ErrorIs(t, err, ErrJoinConflict, "generation 2 cannot claim generation 1's result")
			var claimed int
			require.NoError(t, conn.QueryRowContext(ctx,
				`SELECT count(*) FROM batch_delegation_joins WHERE delivery_receipt_message_id IS NOT NULL`).Scan(&claimed))
			require.Zero(t, claimed, "a rejected cross-claim writes no receipt")

			claims := []struct {
				key        JoinKey
				receipt    string
				generation JoinKey
			}{
				{first.JoinKey, "receipt-1", first.JoinKey},
				{second.JoinKey, "receipt-second", second.JoinKey},
			}
			if order == "reverse" {
				claims[0], claims[1] = claims[1], claims[0]
			}
			for _, c := range claims {
				delivered, err := store.DeliverJoin(ctx, c.key, c.receipt, 1, c.generation)
				require.NoError(t, err)
				require.False(t, delivered)
			}
			for _, c := range claims {
				var receipt, genMsg, genCall string
				var rev sql.NullInt64
				var genPos int64
				require.NoError(t, conn.QueryRowContext(ctx,
					`SELECT delivery_receipt_message_id, delivery_revision, receipt_assistant_message_id, receipt_tool_call_id, receipt_call_position
					 FROM batch_delegation_joins WHERE owner_session_id='owner' AND assistant_message_id=? AND tool_call_id=? AND call_position=?`,
					c.key.AssistantMessageID, c.key.ToolCallID, c.key.CallPosition).
					Scan(&receipt, &rev, &genMsg, &genCall, &genPos))
				require.Equal(t, c.receipt, receipt)
				require.Equal(t, int64(1), rev.Int64)
				require.Equal(t, c.generation.AssistantMessageID, genMsg)
				require.Equal(t, c.generation.ToolCallID, genCall)
				require.Equal(t, c.generation.CallPosition, genPos)
			}
		})
	}
}

func TestDelegationJoinRejectsFabricatedCall(t *testing.T) {
	conn, ctx := effectFixture(t)
	store := EffectRecorder{Conn: conn}
	base := joinFixture()

	for name, mutate := range map[string]func(*Join){
		"wrong-owner":       func(j *Join) { j.OwnerSessionID = "child" },
		"wrong-node":        func(j *Join) { j.NodeID = "subroot" },
		"wrong-token":       func(j *Join) { j.Token = 2 },
		"wrong-position":    func(j *Join) { j.CallPosition = 1 },
		"missing-message":   func(j *Join) { j.AssistantMessageID = "missing" },
		"missing-child":     func(j *Join) { j.ChildSessionID = "missing" },
		"child-root-owner":  func(j *Join) { j.ChildRootID = "root1" },
		"cursor-over-count": func(j *Join) { j.HistoryCursor = 9 },
	} {
		t.Run(name, func(t *testing.T) {
			changed := base
			mutate(&changed)
			_, err := store.RecordJoin(ctx, changed)
			require.ErrorIs(t, err, ErrJoinBindingMismatch)
		})
	}
	require.Zero(t, countRows(t, conn, "batch_delegation_joins"))

	// A message in the child session is never a valid parent assistant end.
	_, err := conn.ExecContext(ctx,
		`INSERT INTO messages (id, session_id, role, parts, created_at, updated_at)
		 VALUES ('child-assistant', 'child', 'assistant',
		 '[{"type":"tool_call","data":{"id":"call-child","name":"agent","input":"{}","provider_executed":false,"finished":true}}]', 1, 1)`)
	require.NoError(t, err)
	childEnd := base
	childEnd.AssistantMessageID = "child-assistant"
	_, err = store.RecordJoin(ctx, childEnd)
	require.ErrorIs(t, err, ErrJoinBindingMismatch)
}

// effectsTablesExist asserts the three additive tables exist and are empty.
func effectsTablesExist(t *testing.T, conn *sql.DB) {
	t.Helper()
	for _, table := range []string{
		"batch_effect_operations", "batch_effect_decisions", "batch_delegation_joins",
	} {
		var rows int
		require.NoError(t, conn.QueryRowContext(context.Background(),
			"SELECT count(*) FROM sqlite_master WHERE type='table' AND name=?", table).Scan(&rows))
		require.Equal(t, 1, rows, "%s must exist", table)
		require.Zero(t, countRows(t, conn, table), "no backfill: %s starts empty", table)
	}
}

// seedPreviousVersionStore builds a store at dir from every migration EXCEPT
// the EFFECT one through the real migrater, seeds representative legacy rows
// in every preexisting side table and returns the byte dump of them.
func seedPreviousVersionStore(t *testing.T, ctx context.Context, dir string) string {
	t.Helper()
	storePath := storepath.StoreV1Path(dir)
	active, err := migrater.ActiveFS()
	require.NoError(t, err)
	entries, err := fs.ReadDir(active, ".")
	require.NoError(t, err)
	subset := t.TempDir()
	const effects, route = "20261214000002_batch_effects.sql", "20261215000001_batch_question_routes.sql"
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".sql") || entry.Name() == effects || entry.Name() == route {
			continue
		}
		data, err := fs.ReadFile(active, entry.Name())
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(subset, entry.Name()), data, 0o644))
	}
	conn := dbtest.OpenSingle(t, storePath)
	require.NoError(t, migrater.ApplyLocked(ctx, conn, storePath, os.DirFS(subset),
		migrater.MigrateOptions{MayMigrate: true}))
	_, err = conn.ExecContext(ctx, `
		INSERT INTO sessions (id, title, message_count, prompt_tokens, completion_tokens, cost, updated_at, created_at)
			VALUES ('legacy', 'legacy', 0, 0, 0, 0, 1, 1);
		INSERT INTO messages (id, session_id, role, parts, created_at, updated_at)
			VALUES ('m1', 'legacy', 'user', '[]', 1, 1);
		INSERT INTO batch_nodes (node_id, root_id, owner_session_id, host_id, ordinal, kind, mode,
			tool_call_id, input_hash, state, token, created_at, updated_at)
			VALUES ('oldroot', 'oldroot', 'legacy', 'host-old', 0, 'batch', 'parallel',
			'call', 'hash', 'completed', 1, 1, 1);
		INSERT INTO batch_resume_attempts (root_id, node_id, owner_session_id, logical_token,
			attempt_ordinal, bound_child_session_id, last_question_seq, created_at)
			VALUES ('oldroot', 'oldroot', 'legacy', 1, 1, 'child', 0, 1);
		INSERT INTO batch_park_images (root_id, node_id, owner_session_id, logical_token,
			question_seq, kind, phase, question_token, charged, quiesced, projection_sequence, created_at)
			VALUES ('oldroot', 'oldroot', 'legacy', 1, 1, 'park_published', 'waiting_for_answer', 1, 1, 0, 1, 1);
	`)
	require.NoError(t, err)
	tables := []string{
		"sessions", "messages", "batch_nodes", "batch_resume_attempts", "batch_park_images",
	}
	before := dumpRows(t, conn, tables)
	require.NoError(t, conn.Close())
	return before
}

func TestEffectsSchemaFreshUpgradeAndReopen(t *testing.T) {
	ctx := context.Background()

	// Fresh install.
	fresh, err := db.Connect(ctx, t.TempDir())
	require.NoError(t, err)
	effectsTablesExist(t, fresh)
	foreignKeysEnabled(t, fresh)
	noFKViolations(t, fresh)
	require.NoError(t, db.ReleaseConn(fresh))

	// Upgrade from the previous version lands exactly the empty tables and
	// leaves every preexisting row byte-identical.
	dir := t.TempDir()
	before := seedPreviousVersionStore(t, ctx, dir)
	tables := []string{
		"sessions", "messages", "batch_nodes", "batch_resume_attempts", "batch_park_images",
	}
	pooled, err := db.Connect(ctx, dir)
	require.NoError(t, err, "the pool open must migrate the previous store forward to EFFECT")
	require.Equal(t, before, dumpRows(t, pooled, tables),
		"pre-EFFECT rows must be byte-identical across the effects upgrade")
	effectsTablesExist(t, pooled)
	foreignKeysEnabled(t, pooled)
	noFKViolations(t, pooled)
	_, err = pooled.ExecContext(ctx, `INSERT INTO batch_effect_operations
		(root_id, node_id, owner_session_id, logical_token, step_ordinal, operation_ordinal,
		 plan_digest, input_digest, adapter_name, adapter_version, idempotency_key, state,
		 created_at, updated_at)
		VALUES ('oldroot', 'missing-node', 'legacy', 1, 1, 1,
			'`+strings.Repeat("a", 64)+`', '`+strings.Repeat("b", 64)+`', 'shell', '1', '', 'prepared', 1, 1)`)
	require.Error(t, err, "effect rows FK to batch_nodes(node_id) on an upgraded store")

	// Reopen: a committed operation and its decision survive, and the second
	// open changes nothing.
	store := EffectRecorder{Conn: pooled}
	op := effectOperation()
	op.RootID, op.NodeID, op.OwnerSessionID = "oldroot", "oldroot", "legacy"
	op.InputDigest = strings.Repeat("e", 64)
	_, err = store.PrepareEffect(ctx, op)
	require.NoError(t, err)
	require.NoError(t, store.DispatchEffect(ctx, op))
	decision, err := store.RecordEffectUnknown(ctx, op)
	require.NoError(t, err)
	require.NoError(t, db.ReleaseConn(pooled))

	reopened, err := db.Connect(ctx, dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.ReleaseConn(reopened)) }()
	require.Equal(t, 1, countRows(t, reopened, "batch_effect_operations"))
	require.Equal(t, 1, countRows(t, reopened, "batch_effect_decisions"))
	reopenedStore := EffectRecorder{Conn: reopened}
	rec, err := reopenedStore.PrepareEffect(ctx, op)
	require.NoError(t, err)
	require.Equal(t, EffectUnknown, rec.State)
	require.Equal(t, decision.DecisionID, rec.DecisionID)
	_, err = reopenedStore.RecordEffectUnknown(ctx, op)
	require.NoError(t, err)
	require.Equal(t, 1, countRows(t, reopened, "batch_effect_decisions"),
		"reopening never duplicates the durable decision")
	foreignKeysEnabled(t, reopened)
	noFKViolations(t, reopened)
}

func TestEffectsUpgradeFromEveryMigrationPrefix(t *testing.T) {
	ctx := context.Background()
	active, err := migrater.ActiveFS()
	require.NoError(t, err)
	entries, err := fs.ReadDir(active, ".")
	require.NoError(t, err)
	const effects = "20261214000002_batch_effects.sql"
	var predecessors []string
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".sql") && entry.Name() < effects {
			predecessors = append(predecessors, entry.Name())
		}
	}
	require.NotEmpty(t, predecessors)
	for i := range predecessors {
		t.Run(predecessors[i], func(t *testing.T) {
			dir := t.TempDir()
			subset := t.TempDir()
			for _, name := range predecessors[:i+1] {
				data, err := fs.ReadFile(active, name)
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(filepath.Join(subset, name), data, 0o644))
			}
			storePath := storepath.StoreV1Path(dir)
			conn := dbtest.OpenSingle(t, storePath)
			require.NoError(t, migrater.ApplyLocked(ctx, conn, storePath, os.DirFS(subset),
				migrater.MigrateOptions{MayMigrate: true}))
			_, err = conn.ExecContext(ctx, `INSERT INTO sessions (id, title, message_count, prompt_tokens, completion_tokens, cost, updated_at, created_at) VALUES ('legacy', 'legacy-title', 0, 0, 0, 0, 1, 1)`)
			require.NoError(t, err)
			require.NoError(t, conn.Close())
			migrated, err := db.Connect(ctx, dir)
			require.NoError(t, err)
			effectsTablesExist(t, migrated)
			var title string
			require.NoError(t, migrated.QueryRowContext(ctx, `SELECT title FROM sessions WHERE id='legacy'`).Scan(&title))
			require.Equal(t, "legacy-title", title, "pre-EFFECT row survives every prefix upgrade")
			foreignKeysEnabled(t, migrated)
			noFKViolations(t, migrated)
			require.NoError(t, db.ReleaseConn(migrated))
		})
	}
}

func TestDelegationStepPlanAtomicJoinValidation(t *testing.T) {
	conn, ctx := effectFixture(t)
	store := EffectRecorder{Conn: conn}
	_, err := conn.ExecContext(ctx, `INSERT INTO messages (id, session_id, role, parts, created_at, updated_at) VALUES ('parent-two-calls', 'owner', 'assistant', '[{"type":"tool_call","data":{"id":"call-a","name":"agent","input":"{}"}},{"type":"tool_call","data":{"id":"call-b","name":"agent","input":"{}"}}]', 1, 1)`)
	require.NoError(t, err)
	rec := StepPlanRecord{RootID: "root1", NodeID: "root1", OwnerSessionID: "owner", Token: 1, StepOrdinal: 1, PlanDigest: strings.Repeat("a", 64), Budget: 2, At: 100}
	mk := func(call string, pos int64) Join {
		return Join{JoinKey: JoinKey{"owner", "parent-two-calls", call, pos}, RootID: "root1", NodeID: "root1", Token: 1, ChildSessionID: "child", ChildRootID: "subroot", HistoryCursor: 2, At: 100}
	}
	valid := []Join{mk("call-a", 0), mk("call-b", 1)}
	_, err = store.RecordStepPlanWithJoins(ctx, rec, []Join{mk("missing", 0)})
	require.ErrorIs(t, err, ErrJoinBindingMismatch)
	require.Zero(t, countRows(t, conn, "batch_effect_steps"))
	require.Zero(t, countRows(t, conn, "batch_delegation_joins"))
	require.Zero(t, countRows(t, conn, "batch_effect_operations"))
	records, err := store.RecordStepPlanWithJoins(ctx, rec, valid)
	require.NoError(t, err)
	require.Len(t, records, 2)
	require.Equal(t, 1, countRows(t, conn, "batch_effect_steps"))
	require.Equal(t, 2, countRows(t, conn, "batch_delegation_joins"))
	for i := range valid {
		op := effectOperation()
		op.OperationOrdinal = int64(i + 1)
		_, err := store.PrepareEffect(ctx, op)
		require.NoError(t, err)
	}
	require.Equal(t, 2, countRows(t, conn, "batch_effect_operations"))
}
