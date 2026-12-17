package server

import (
	"context"
	"database/sql"
	"encoding/json"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

// controlClient builds a client on a live hub so batch controls take the REAL
// dispatch path: handleIncoming enqueues to the work queue and a worker runs
// the handler (Go embedding is not virtual, so a wrapper overriding dispatch
// would never intercept it).
func controlClient(hub *Hub) *Client {
	c := newClient(hub, nil)
	c.ResizeSendChan(64)
	hub.Register(c)
	return c
}

func controlFixture(t *testing.T) (*app.App, coresession.Session, string, string) {
	t.Helper()
	a := newAttachmentsTestApp(t, t.TempDir(), t.TempDir())
	owner, err := a.Sessions.Create(t.Context(), "control owner")
	require.NoError(t, err)
	res, err := session.NewBatchStore(a.DB()).Reserve(t.Context(), session.BatchReservation{
		Owner: owner.ID, Host: a.BatchHostStore().HostID(), RunnerID: "control-test",
		ToolCallID: "call", InputHash: "hash", Sequence: 1,
		Root: session.BatchReservationNode{
			Values:   db.ReserveBatchNodeParams{Kind: "batch", Mode: sql.NullString{String: "parallel", Valid: true}, State: "running", ControlState: "none"},
			Children: []session.BatchReservationNode{{Values: db.ReserveBatchNodeParams{Kind: "task", TaskKind: sql.NullString{String: "test", Valid: true}, State: "running", ControlState: "none"}}},
		},
	})
	require.NoError(t, err)
	return a, owner, res.Snapshot.Root.RootID, res.Snapshot.Nodes[1].NodeID
}

// controlRequest sends a batch control message through handleIncoming on a
// real hub client, then drains client.SendChan() within a bounded deadline and
// returns the FIRST frame whose type matches expectedType (the queue may
// interleave unrelated frames).
func controlRequest(t *testing.T, a *app.App, c *Client, typ string, expectedType string, payload any) WSMessage {
	t.Helper()
	body, err := json.Marshal(payload)
	require.NoError(t, err)
	raw, err := json.Marshal(WSMessage{ID: "test", Type: typ, Payload: body})
	require.NoError(t, err)
	handleIncoming(context.Background(), &Server{app: a}, c, raw)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case response := <-c.SendChan():
			var got WSMessage
			require.NoError(t, json.Unmarshal(response, &got))
			if got.Type == expectedType {
				return got
			}
		case <-time.After(50 * time.Millisecond):
		}
	}
	t.Fatalf("no %s reply arrived", expectedType)
	return WSMessage{}
}

func TestBatchControlDispatchUsesWorkerQueue(t *testing.T) {
	a, owner, _, _ := controlFixture(t)
	hub := newHub()
	go hub.Run(t.Context())
	got := controlRequest(t, a, controlClient(hub), CmdBatchStatus, EventSessionBatchWork, batchControlPayload{SessionID: owner.ID})
	require.Equal(t, EventSessionBatchWork, got.Type)
}

func TestBatchStopPersistsQueuedDurableRequest(t *testing.T) {
	a, owner, root, node := controlFixture(t)
	hub := newHub()
	go hub.Run(t.Context())
	got := controlRequest(t, a, controlClient(hub), CmdBatchStop, EventBatchControlResult, batchControlPayload{SessionID: owner.ID, RootID: root, NodeID: node})
	var result struct {
		SessionID string `json:"sessionID"`
		RootID    string `json:"rootID"`
		NodeID    string `json:"nodeID"`
		Result    string `json:"result"`
		OK        bool   `json:"ok"`
		RequestID string `json:"requestID"`
	}
	require.NoError(t, json.Unmarshal(got.Payload, &result))
	require.True(t, result.OK)
	require.Equal(t, "queued", result.Result)
	require.NotEmpty(t, result.RequestID)
	require.Equal(t, root, result.RootID)
	require.Equal(t, node, result.NodeID)
	fac, err := a.BatchCLIStore()
	require.NoError(t, err)
	identity, _, err := fac.Store.BatchCLIFind(t.Context(), node)
	require.NoError(t, err)
	target := session.BatchControlTarget{Owner: owner.ID, Host: identity.Host, Root: root, Node: node}
	row, err := fac.Store.BatchReadControl(t.Context(), target, result.RequestID)
	require.NoError(t, err)
	require.Equal(t, "pending", row.Status, "queued intent must not claim physical termination")
}

func TestBatchAddValidatesScopeAndAcceptsTypedLogicBeforeOwnerCheck(t *testing.T) {
	a, owner, root, node := controlFixture(t)
	other, err := a.Sessions.Create(t.Context(), "other")
	require.NoError(t, err)
	hub := newHub()
	go hub.Run(t.Context())
	client := controlClient(hub)
	items := []json.RawMessage{json.RawMessage(`{"task":{"kind":"controlled","payload":{"tool":"view","input":{"file_path":"README.md"}},"id":"appended","needs":["missing"],"if":"always()"}}`)}
	payload := batchControlPayload{SessionID: owner.ID, RootID: root, NodeID: node, Items: items}
	got := controlRequest(t, a, client, CmdBatchAdd, EventBatchControlResult, payload)
	var result BatchControlResult
	require.NoError(t, json.Unmarshal(got.Payload, &result))
	require.False(t, result.OK)
	require.NotContains(t, result.Result, "invalid_placement")
	require.NotContains(t, result.Result, "invalid_type")
	payload.SessionID = other.ID
	got = controlRequest(t, a, client, CmdBatchAdd, EventBatchControlResult, payload)
	require.NoError(t, json.Unmarshal(got.Payload, &result))
	require.False(t, result.OK)
	require.Contains(t, result.Result, "root not found in requested session")
	payload.SessionID, payload.NodeID = owner.ID, "missing-node"
	got = controlRequest(t, a, client, CmdBatchAdd, EventBatchControlResult, payload)
	require.NoError(t, json.Unmarshal(got.Payload, &result))
	require.False(t, result.OK)
	require.Contains(t, result.Result, "node not found in requested root")
}

func TestBatchControlStopRejectsForeignSession(t *testing.T) {
	a, _, root, node := controlFixture(t)
	other, err := a.Sessions.Create(t.Context(), "foreign stop")
	require.NoError(t, err)
	hub := newHub()
	go hub.Run(t.Context())
	got := controlRequest(t, a, controlClient(hub), CmdBatchStop, EventBatchControlResult, batchControlPayload{SessionID: other.ID, RootID: root, NodeID: node})
	var result BatchControlResult
	require.NoError(t, json.Unmarshal(got.Payload, &result))
	require.False(t, result.OK)
	require.Contains(t, result.Result, "not found in requested session/root")
}

func TestBatchOutputReturnsRetainedEnvelopeAndChecksOwner(t *testing.T) {
	a, owner, root, _ := controlFixture(t)
	store := session.NewBatchStore(a.DB())
	node, err := store.BatchCLIGetNode(t.Context(), owner.ID, root, root)
	require.NoError(t, err)
	err = store.Project(t.Context(), session.BatchProjection{Host: node.HostID, RunnerID: node.RunnerID, Sequence: node.ProjectionSequence + 1, Roots: []session.BatchRootProjection{{Owner: owner.ID, Root: root, Updates: []db.ProjectBatchNodeParams{{NodeID: root, State: "completed", ControlState: "none", OutcomeCode: "ok", OutcomeSummary: "finished", ResponseEnvelopeRef: sql.NullString{String: root + "#2", Valid: true}, ResponseEnvelope: sql.NullString{String: `{"state":"completed","summary":"finished","details":{"answer":7}}`, Valid: true}}}}}})
	require.NoError(t, err)
	hub := newHub()
	go hub.Run(t.Context())
	client := controlClient(hub)
	got := controlRequest(t, a, client, CmdBatchOutput, EventBatchControlResult, batchControlPayload{SessionID: owner.ID, RootID: root, NodeID: root})
	var result map[string]any
	require.NoError(t, json.Unmarshal(got.Payload, &result))
	require.Equal(t, true, result["ok"])
	require.Equal(t, "retained outcome (not a live stream)", result["result"])
	require.Contains(t, result["responseEnvelope"].(string), "answer")
	other, err := a.Sessions.Create(t.Context(), "foreign")
	require.NoError(t, err)
	got = controlRequest(t, a, client, CmdBatchOutput, EventBatchControlResult, batchControlPayload{SessionID: other.ID, RootID: root, NodeID: root})
	require.NoError(t, json.Unmarshal(got.Payload, &result))
	require.Equal(t, false, result["ok"])
}

func TestBatchControlRefusesInvalidWaitAndDrainWithoutPublicBoundary(t *testing.T) {
	a, owner, root, node := controlFixture(t)
	hub := newHub()
	go hub.Run(t.Context())
	client := controlClient(hub)
	got := controlRequest(t, a, client, CmdBatchStop, EventBatchControlResult, batchControlPayload{SessionID: owner.ID, RootID: root, NodeID: node, WaitMS: 30001})
	var result BatchControlResult
	require.NoError(t, json.Unmarshal(got.Payload, &result))
	require.False(t, result.OK)
	require.Contains(t, result.Result, "waitMS")
	got = controlRequest(t, a, client, CmdBatchDrain, EventBatchControlResult, batchControlPayload{SessionID: owner.ID})
	require.NoError(t, json.Unmarshal(got.Payload, &result))
	require.False(t, result.OK)
	require.Contains(t, result.Result, "no public")
}

// A typed WS item wrapped in a nested batch used to take the struct-decode
// path, silently dropping P1 id/needs/if on nested task leaves. The recursive
// raw validation compiles nested logic and preserves task timeouts.
func TestBatchAddCompilesNestedTypedP1Logic(t *testing.T) {
	a, owner, root, node := controlFixture(t)
	hub := newHub()
	go hub.Run(t.Context())
	client := controlClient(hub)
	var captured []jobbatch.Spec
	old := batchAddForWeb
	batchAddForWeb = func(_ context.Context, _ *app.App, gotRoot, gotNode string, items []jobbatch.Spec) error {
		require.Equal(t, root, gotRoot)
		require.Equal(t, node, gotNode)
		captured = items
		return nil
	}
	t.Cleanup(func() { batchAddForWeb = old })
	items := []json.RawMessage{json.RawMessage(`{"batch":{"mode":"parallel","items":` +
		`[{"task":{"kind":"controlled","payload":{"x":1},"id":"check","if":"always()"}},` +
		`{"task":{"kind":"controlled","payload":{"x":2},"id":"report","needs":["check"],"if":"success()","timeout":1000000000}}]}}`)}
	got := controlRequest(t, a, client, CmdBatchAdd, EventBatchControlResult, batchControlPayload{SessionID: owner.ID, RootID: root, NodeID: node, Items: items})
	var result BatchControlResult
	require.NoError(t, json.Unmarshal(got.Payload, &result))
	require.True(t, result.OK, result.Result)
	require.Len(t, captured, 1)
	nested := captured[0].Batch.Items
	require.Len(t, nested, 2, "nested typed items decode recursively")
	name, _, source, ok := jobbatch.LogicMetadata(nested[0])
	require.True(t, ok, "a nested if-only leaf compiles logic")
	require.Equal(t, "check", name)
	require.NotNil(t, source)
	name, needs, source, ok := jobbatch.LogicMetadata(nested[1])
	require.True(t, ok, "nested typed P1 fields survive the typed decode")
	require.Equal(t, "report", name)
	require.Equal(t, []string{"check"}, needs)
	require.NotNil(t, source)
	require.Equal(t, time.Second, nested[1].Task.Timeout, "typed task timeout is preserved")
	// A no-op leaf (no id/needs/if) stays a plain task with no logic.
	got = controlRequest(t, a, client, CmdBatchAdd, EventBatchControlResult, batchControlPayload{
		SessionID: owner.ID, RootID: root, NodeID: node,
		Items: []json.RawMessage{json.RawMessage(`{"task":{"kind":"controlled","payload":{"x":3}}}`)},
	})
	require.NoError(t, json.Unmarshal(got.Payload, &result))
	require.True(t, result.OK, result.Result)
	require.Len(t, captured, 1)
	_, _, _, ok = jobbatch.LogicMetadata(captured[0])
	require.False(t, ok, "a plain nested-free task carries no logic")
}

// These cases cover the served batch_add decode boundary (wswork
// parseBatchControlItems) through the real dispatch path: every raw item is
// a typed wrapper (exactly one of task or batch), unknown, wrong-case and
// duplicate members are rejected before struct decode at every depth, and
// nested leaves keep their compiled P1 logic.
func TestBatchAddTypedWrapperRejectionsBeforeDecode(t *testing.T) {
	a, owner, root, node := controlFixture(t)
	hub := newHub()
	go hub.Run(t.Context())
	client := controlClient(hub)
	send := func(raw string) BatchControlResult {
		got := controlRequest(t, a, client, CmdBatchAdd, EventBatchControlResult,
			batchControlPayload{
				SessionID: owner.ID, RootID: root, NodeID: node,
				Items: []json.RawMessage{json.RawMessage(raw)},
			})
		var result BatchControlResult
		require.NoError(t, json.Unmarshal(got.Payload, &result))
		return result
	}
	for _, tc := range []struct{ raw, code string }{
		// Neither task nor batch: typed missing_field before decode.
		{`{}`, "missing_field"},
		// Both: previously the task was silently discarded.
		{`{"task":{"kind":"c"},"batch":{"mode":"parallel","items":[]}}`, "duplicate_field"},
		// Unknown wrapper sibling of batch: previously dropped.
		{`{"batch":{"mode":"parallel","items":[]},"group":"x"}`, "unknown_field"},
		// Duplicate / wrong-case structural keys at any depth.
		{`{"batch":{"mode":"parallel","items":[],"items":[]}}`, "duplicate_field"},
		{`{"batch":{"Mode":"parallel","items":[]}}`, "wrong_case_field"},
		{`{"Task":{"kind":"c"}}`, "wrong_case_field"},
		// A nested batch container refuses a later-lane `timeout` (task
		// leaves only) with its typed reservation.
		{`{"batch":{"mode":"parallel","items":[{"batch":{"mode":"parallel","items":[],"timeout":"45s"}}]}}`, "not_yet_available"},
		// P1 on a nested batch container is invalid_placement.
		{`{"batch":{"mode":"parallel","items":[{"batch":{"mode":"parallel","needs":["a"],"items":[]}}]}}`, "invalid_placement"},
	} {
		result := send(tc.raw)
		require.False(t, result.OK, "input %s", tc.raw)
		require.Contains(t, result.Result, tc.code, "input %s", tc.raw)
	}
	// Size and depth limits hold on the real dispatch path too.
	many := make([]string, 65)
	for i := range many {
		many[i] = `{"task":{"kind":"controlled"}}`
	}
	overLimit := controlRequest(t, a, client, CmdBatchAdd, EventBatchControlResult,
		batchControlPayload{
			SessionID: owner.ID, RootID: root, NodeID: node,
			Items: func() []json.RawMessage {
				out := make([]json.RawMessage, len(many))
				for i, s := range many {
					out[i] = json.RawMessage(s)
				}
				return out
			}(),
		})
	var result BatchControlResult
	require.NoError(t, json.Unmarshal(overLimit.Payload, &result))
	require.False(t, result.OK)
	require.Contains(t, result.Result, "64-node API limit")
	deep := `{"batch":{"mode":"parallel","items":[{"batch":{"mode":"parallel","items":[{"batch":{"mode":"parallel","items":[{"batch":{"mode":"parallel","items":[]}}]}}]}}]}}`
	result = send(deep)
	require.False(t, result.OK)
	require.Contains(t, result.Result, "depth limit")
}

// A task leaf with a timeout and P1 logic keeps both through the real
// dispatch path, and nested batch leaves keep their compiled logic.
func TestBatchAddTypedLeafKeepsTimeoutAndNestedLogic(t *testing.T) {
	a, owner, root, node := controlFixture(t)
	hub := newHub()
	go hub.Run(t.Context())
	var captured []jobbatch.Spec
	old := batchAddForWeb
	batchAddForWeb = func(_ context.Context, _ *app.App, _, _ string, items []jobbatch.Spec) error {
		captured = items
		return nil
	}
	t.Cleanup(func() { batchAddForWeb = old })
	got := controlRequest(t, a, controlClient(hub), CmdBatchAdd, EventBatchControlResult,
		batchControlPayload{
			SessionID: owner.ID, RootID: root, NodeID: node,
			Items: []json.RawMessage{json.RawMessage(
				`{"task":{"kind":"controlled","payload":{"tool":"view"},"timeout":45000000000,"id":"a","needs":["root"],"if":"always()"}}`)},
		})
	var result BatchControlResult
	require.NoError(t, json.Unmarshal(got.Payload, &result))
	require.True(t, result.OK, result.Result)
	require.Len(t, captured, 1)
	require.NotNil(t, captured[0].Task)
	require.Equal(t, 45*time.Second, captured[0].Task.Timeout)
	name, needs, ifSrc, ok := jobbatch.LogicMetadata(captured[0])
	require.True(t, ok)
	require.Equal(t, "a", name)
	require.Equal(t, []string{"root"}, needs)
	require.NotNil(t, ifSrc)
	captured = nil
	got = controlRequest(t, a, controlClient(hub), CmdBatchAdd, EventBatchControlResult,
		batchControlPayload{
			SessionID: owner.ID, RootID: root, NodeID: node,
			Items: []json.RawMessage{json.RawMessage(
				`{"batch":{"mode":"sequential","items":[{"batch":{"mode":"parallel","items":[` +
					`{"task":{"kind":"controlled","payload":{"tool":"view"},"id":"inner","needs":["outer"],"if":"failure()"}}]}}]}}`)},
		})
	require.NoError(t, json.Unmarshal(got.Payload, &result))
	require.True(t, result.OK, result.Result)
	inner := captured[0].Batch.Items[0].Batch.Items[0]
	name, needs, _, ok = jobbatch.LogicMetadata(inner)
	require.True(t, ok, "nested leaf must keep its compiled logic")
	require.Equal(t, "inner", name)
	require.Equal(t, []string{"outer"}, needs)
}

// Typed-WS pins for the dormant resumable declaration (contract lane 7): the
// served batch_add path accepts the declaration nowhere — a nested batch
// container and a task leaf are typed rejections before decode, and the
// public answers spelling keeps its typed reservation.
func TestBatchAddTypedWrapperRejectsNestedResumable(t *testing.T) {
	a, owner, root, node := controlFixture(t)
	hub := newHub()
	go hub.Run(t.Context())
	client := controlClient(hub)
	got := controlRequest(t, a, client, CmdBatchAdd, EventBatchControlResult, batchControlPayload{
		SessionID: owner.ID, RootID: root, NodeID: node,
		Items: []json.RawMessage{json.RawMessage(`{"batch":{"mode":"parallel","resumable":true,"items":[]}}`)},
	})
	var result BatchControlResult
	require.NoError(t, json.Unmarshal(got.Payload, &result))
	require.False(t, result.OK)
	require.Contains(t, result.Result, "unknown_field")
}

func TestBatchAddTypedWrapperRejectsNestedAnswers(t *testing.T) {
	a, owner, root, node := controlFixture(t)
	hub := newHub()
	go hub.Run(t.Context())
	client := controlClient(hub)
	got := controlRequest(t, a, client, CmdBatchAdd, EventBatchControlResult, batchControlPayload{
		SessionID: owner.ID, RootID: root, NodeID: node,
		Items: []json.RawMessage{json.RawMessage(`{"batch":{"mode":"parallel","answers":[],"items":[]}}`)},
	})
	var result BatchControlResult
	require.NoError(t, json.Unmarshal(got.Payload, &result))
	require.False(t, result.OK)
	require.Contains(t, result.Result, "not_yet_available")
}

func TestBatchAddTypedWrapperRejectsResumableOnTaskLeaf(t *testing.T) {
	a, owner, root, node := controlFixture(t)
	hub := newHub()
	go hub.Run(t.Context())
	client := controlClient(hub)
	got := controlRequest(t, a, client, CmdBatchAdd, EventBatchControlResult, batchControlPayload{
		SessionID: owner.ID, RootID: root, NodeID: node,
		Items: []json.RawMessage{json.RawMessage(`{"task":{"kind":"controlled","resumable":true}}`)},
	})
	var result BatchControlResult
	require.NoError(t, json.Unmarshal(got.Payload, &result))
	require.False(t, result.OK)
	require.Contains(t, result.Result, "invalid_placement")
}
