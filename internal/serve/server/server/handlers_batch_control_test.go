package server

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/provider/cliprovider"
	"github.com/PHPCraftdream/rush/internal/app"
	appbatch "github.com/PHPCraftdream/rush/internal/app/appbatch"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/serve/client/apiclient"
	wire "github.com/PHPCraftdream/rush/internal/serve/server/wire"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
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
		// `timeout` is a leaf member: a nested batch container cannot carry it.
		{`{"batch":{"mode":"parallel","items":[{"batch":{"mode":"parallel","items":[],"timeout":"45s"}}]}}`, "invalid_placement"},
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
				`{"task":{"kind":"controlled","payload":{"tool":"view"},"timeout":"45s","id":"a","needs":["root"],"if":"always()"}}`)},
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

// ── WEB-Q-1: dormant exact batch questions over the WS work channel ────────

// controlExactFixture is controlFixture with an App built from extra options
// (WEB-Q-1 uses app.WithBatchExactQuestions) and a task leaf that already
// carries its delegation child session, so the exact question seed has a
// child to name. Returns the app, owner session, root, leaf node id and
// child session id.
func controlExactFixture(t *testing.T, opts ...app.Option) (*app.App, coresession.Session, string, string, string) {
	t.Helper()
	isolateAllGlobalConfigPaths(t)
	store, err := config.Init(t.TempDir(), t.TempDir(), false, config.WithCLIModels(cliprovider.AvailableCLIModels))
	require.NoError(t, err)
	resolvedDataDir := store.Config().Options.DataDirectory
	require.NoError(t, os.MkdirAll(resolvedDataDir, 0o700))
	conn, err := db.Connect(t.Context(), resolvedDataDir)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.ReleaseAll(resolvedDataDir) })
	t.Cleanup(func() { sessionhosts.ReleaseRetainedHostLocksForTest() })
	a, err := app.New(t.Context(), conn, store, append([]app.Option{app.WithBatchExactQuestions()}, opts...)...)
	require.NoError(t, err)
	t.Cleanup(a.Shutdown)
	owner, err := a.Sessions.Create(t.Context(), "exact questions owner")
	require.NoError(t, err)
	child, err := a.Sessions.Create(t.Context(), "exact questions child")
	require.NoError(t, err)
	res, err := session.NewBatchStore(a.DB()).Reserve(t.Context(), session.BatchReservation{
		Owner: owner.ID, Host: a.BatchHostStore().HostID(), RunnerID: "control-test",
		ToolCallID: "call", InputHash: "hash", Sequence: 1,
		Root: session.BatchReservationNode{
			Values: db.ReserveBatchNodeParams{Kind: "batch", Mode: sql.NullString{String: "parallel", Valid: true}, State: "running", ControlState: "none"},
			Children: []session.BatchReservationNode{{Values: db.ReserveBatchNodeParams{
				Kind: "task", TaskKind: sql.NullString{String: "test", Valid: true}, State: "running", ControlState: "none", Token: 1,
				ChildSessionID: sql.NullString{String: child.ID, Valid: true},
			}}},
		},
	})
	require.NoError(t, err)
	return a, owner, res.Snapshot.Root.RootID, res.Snapshot.Nodes[1].NodeID, child.ID
}

// seedExactQuestionWS mirrors api_batch_question_test.go's
// seedExactQuestionRouted for the WS fixture: ONE durable question for the
// task leaf through the real BatchStore.BatchPublishQuestion with a
// resume.Ask routed to the owner-session principal, then the publish's
// child_question wake notice is disarmed and dropped (the seeded question
// has no engine park record, and a live wake would start an unowned turn).
func seedExactQuestionWS(t *testing.T, a *app.App, owner, root string, keepMarker bool) db.BatchNode {
	t.Helper()
	ctx := t.Context()
	fac, err := a.BatchCLIStore()
	require.NoError(t, err)
	snapshot, err := fac.Store.Read(ctx, owner, root)
	require.NoError(t, err)
	var leaf db.BatchNode
	for _, node := range snapshot.Nodes {
		if node.Kind == "task" && node.ChildSessionID.Valid {
			leaf = node
		}
	}
	require.NotEmpty(t, leaf.NodeID, "the reserved task leaf must carry its child session")
	child := leaf.ChildSessionID.String
	// Message and tool-call ids are globally unique, so the ask names one
	// derived from this root.
	callID := "call-wsq-" + root
	parts := `[{"type":"tool_call","data":{"id":"` + callID +
		`","name":"ask_question","input":"{}","provider_executed":false,"finished":true}}]`
	_, err = db.New(a.DB()).CreateMessage(ctx, db.CreateMessageParams{
		ID: "assistant-" + callID, SessionID: child, Role: "assistant", Parts: parts,
	})
	require.NoError(t, err)
	// The matching tool result keeps the child session free of orphaned
	// tool calls.
	resultParts := `[{"type":"tool_result","data":{"tool_call_id":"` + callID +
		`","name":"ask_question","content":"","data":"","mime_type":"","metadata":"","is_error":false}}]`
	_, err = db.New(a.DB()).CreateMessage(ctx, db.CreateMessageParams{
		ID: "tool-result-" + callID, SessionID: child, Role: "tool", Parts: resultParts,
	})
	require.NoError(t, err)
	ask := resume.Ask{
		RootID: root, NodeID: leaf.NodeID, OwnerSessionID: owner, Token: leaf.Token, AttemptOrdinal: 1,
		ChildSessionID: child, AssistantMessageID: "assistant-" + callID, ToolCallID: callID,
		CallPosition: 0, QuestionText: "Which port?", Options: []string{"8080", "9090"},
		RouteRevision: 1, RoutePrincipalKind: "session", RoutePrincipalID: owner,
		// A current CreatedAt keeps the default 24h question TTL live.
		RouteReason: "ws exact questions", CreatedAt: time.Now().Unix(),
	}
	marker := fmt.Sprintf("[batch-question node=%s token=%d sequence=1 depth=1 child=%s]\n", leaf.NodeID, leaf.Token, child)
	require.NoError(t, fac.Store.BatchPublishQuestion(ctx, owner, leaf.NodeID, leaf.Token, marker,
		marker+"SUB-AGENT QUESTION: Which port?\nAnswer with inject_agent for this existing batch node.", ask))
	// The exact ANSWER derives its depth from the persisted armed marker in
	// session_notices (see batchOwnerMarkerDepth), so keepMarker leaves the
	// notice ARMED like the REST fixture's keepMarker variant; otherwise the
	// notice is disarmed and dropped (a live wake would start an unowned
	// turn for the parked child's owner).
	// The engine's park lane writes the park_published image at publish;
	// the seeded question has no engine park record, so write the image the
	// served answer's live fence reads (mirrors the REST fixture).
	if keepMarker {
		_, err = a.DB().ExecContext(ctx,
			`INSERT INTO batch_park_images (root_id, node_id, owner_session_id, logical_token, question_seq, kind, phase, question_token, charged, quiesced, projection_sequence, created_at)
VALUES (?, ?, ?, ?, 1, 'park_published', 'waiting_for_answer', ?, 1, 0, 1, 1)`,
			root, leaf.NodeID, owner, leaf.Token, leaf.Token)
		require.NoError(t, err)
	}
	if !keepMarker {
		_, err = a.DB().ExecContext(ctx, `UPDATE session_notices SET wake=0 WHERE owner=? AND kind='child_question'`, owner)
		require.NoError(t, err)
		_, err = a.DB().ExecContext(ctx, `DELETE FROM session_notices WHERE owner=? AND kind='child_question'`, owner)
		require.NoError(t, err)
	}
	return leaf
}

// snapshotQuestionWire mirrors the served question projection of one node.
type snapshotQuestionWire struct {
	RootID        string   `json:"rootID"`
	NodeID        string   `json:"nodeID"`
	Token         string   `json:"token"`
	Sequence      string   `json:"sequence"`
	RouteRevision string   `json:"routeRevision"`
	Phase         string   `json:"phase"`
	Question      string   `json:"question"`
	Options       []string `json:"options"`
	Deadline      int64    `json:"deadline"`
	Actionable    bool     `json:"actionable"`
}

type snapshotNodeWire struct {
	NodeID   string                `json:"nodeID"`
	Question *snapshotQuestionWire `json:"question,omitempty"`
}

type snapshotRootWire struct {
	RootID string             `json:"rootID"`
	Nodes  []snapshotNodeWire `json:"nodes"`
}

type snapshotWire struct {
	Roots []snapshotRootWire `json:"roots"`
}

// batchAnswerRequest sends one batch_answer through the real hub dispatch
// path and decodes the batch_control_result envelope.
func batchAnswerRequest(t *testing.T, a *app.App, c *Client, sessionID, rootID, nodeID string, token, sequence, routeRevision int64, text string) map[string]any {
	t.Helper()
	got := controlRequest(t, a, c, wire.CmdBatchAnswer, EventBatchControlResult, map[string]any{
		"sessionID": sessionID, "rootID": rootID, "nodeID": nodeID,
		"token": token, "sequence": sequence, "routeRevision": routeRevision, "text": text,
	})
	var result map[string]any
	require.NoError(t, json.Unmarshal(got.Payload, &result))
	if got.Error != "" {
		result["envelopeError"] = got.Error
	}
	return result
}

func TestBatchWorkSnapshotCarriesExactQuestion(t *testing.T) {
	a, owner, root, node, _ := controlExactFixture(t)
	seedExactQuestionWS(t, a, owner.ID, root, false)
	hub := newHub()
	go hub.Run(t.Context())
	got := controlRequest(t, a, controlClient(hub), CmdGetSessionBatchWork, EventSessionBatchWork, map[string]any{"sessionID": owner.ID})
	var snap snapshotWire
	require.NoError(t, json.Unmarshal(got.Payload, &snap))
	var found *snapshotNodeWire
	for _, r := range snap.Roots {
		if r.RootID != root {
			continue
		}
		for i := range r.Nodes {
			if r.Nodes[i].NodeID == node {
				found = &r.Nodes[i]
			}
		}
	}
	require.NotNil(t, found, "the task leaf is carried")
	require.NotNil(t, found.Question, "the enabled snapshot annotates the held question")
	q := found.Question
	require.Equal(t, root, q.RootID)
	require.Equal(t, node, q.NodeID)
	require.Equal(t, "1", q.Token)
	require.Equal(t, "1", q.Sequence)
	require.Equal(t, "1", q.RouteRevision)
	require.Equal(t, "waiting_for_answer", q.Phase)
	require.Equal(t, "Which port?", q.Question)
	require.Equal(t, []string{"8080", "9090"}, q.Options)
	require.True(t, q.Actionable)
}

func TestBatchAnswerExactSavesAndAnswersQuestion(t *testing.T) {
	a, owner, root, node, _ := controlExactFixture(t)
	leaf := seedExactQuestionWS(t, a, owner.ID, root, true)
	hub := newHub()
	go hub.Run(t.Context())
	client := controlClient(hub)
	result := batchAnswerRequest(t, a, client, owner.ID, root, node, leaf.Token, 1, 1, "8080")
	require.Equal(t, "saved", result["result"], result)
	require.Equal(t, true, result["ok"])
	var phase string
	require.NoError(t, a.DB().QueryRowContext(t.Context(),
		`SELECT phase FROM batch_questions WHERE root_id=? AND node_id=?`, root, node).Scan(&phase))
	require.Equal(t, "answered", phase, "the accepted answer flips the durable phase")
}

func TestBatchAnswerRefusesForeignSession(t *testing.T) {
	a, owner, root, node, _ := controlExactFixture(t)
	leaf := seedExactQuestionWS(t, a, owner.ID, root, true)
	other, err := a.Sessions.Create(t.Context(), "exact questions foreign")
	require.NoError(t, err)
	hub := newHub()
	go hub.Run(t.Context())
	result := batchAnswerRequest(t, a, controlClient(hub), other.ID, root, node, leaf.Token, 1, 1, "8080")
	require.Equal(t, "denied", result["result"], result)
	require.Equal(t, false, result["ok"])
	var phase string
	require.NoError(t, a.DB().QueryRowContext(t.Context(),
		`SELECT phase FROM batch_questions WHERE root_id=? AND node_id=?`, root, node).Scan(&phase))
	require.Equal(t, "waiting_for_answer", phase, "a refused answer never mutates the question")
}

func TestBatchAnswerStaleRevision(t *testing.T) {
	a, owner, root, node, _ := controlExactFixture(t)
	leaf := seedExactQuestionWS(t, a, owner.ID, root, true)
	hub := newHub()
	go hub.Run(t.Context())
	client := controlClient(hub)
	result := batchAnswerRequest(t, a, client, owner.ID, root, node, leaf.Token, 1, 0, "8080")
	require.Equal(t, "stale", result["result"], result)
	require.Equal(t, false, result["ok"])
	result = batchAnswerRequest(t, a, client, owner.ID, root, node, leaf.Token, 1, 7, "8080")
	require.Equal(t, "stale", result["result"], result)
}

func TestBatchAnswerReplaysSameBytes(t *testing.T) {
	a, owner, root, node, _ := controlExactFixture(t)
	leaf := seedExactQuestionWS(t, a, owner.ID, root, true)
	hub := newHub()
	go hub.Run(t.Context())
	client := controlClient(hub)
	first := batchAnswerRequest(t, a, client, owner.ID, root, node, leaf.Token, 1, 1, "8080")
	require.Equal(t, "saved", first["result"], first)
	require.Equal(t, true, first["ok"])
	second := batchAnswerRequest(t, a, client, owner.ID, root, node, leaf.Token, 1, 1, "8080")
	require.Equal(t, "replayed", second["result"], second)
	require.Equal(t, true, second["ok"])
}

func TestBatchAnswerDifferentBytesAreConflict(t *testing.T) {
	a, owner, root, node, _ := controlExactFixture(t)
	leaf := seedExactQuestionWS(t, a, owner.ID, root, true)
	hub := newHub()
	go hub.Run(t.Context())
	client := controlClient(hub)
	first := batchAnswerRequest(t, a, client, owner.ID, root, node, leaf.Token, 1, 1, "8080")
	require.Equal(t, "saved", first["result"], first)
	second := batchAnswerRequest(t, a, client, owner.ID, root, node, leaf.Token, 1, 1, "9090")
	require.Equal(t, "conflict", second["result"], second)
	require.Equal(t, false, second["ok"])
}

func TestBatchQuestionsDormantWithoutOption(t *testing.T) {
	a, owner, root, node := controlFixture(t)
	hub := newHub()
	go hub.Run(t.Context())
	client := controlClient(hub)
	got := controlRequest(t, a, client, CmdGetSessionBatchWork, EventSessionBatchWork, map[string]any{"sessionID": owner.ID})
	var snap snapshotWire
	require.NoError(t, json.Unmarshal(got.Payload, &snap))
	for _, r := range snap.Roots {
		for _, n := range r.Nodes {
			require.Nil(t, n.Question, "the dormant snapshot never carries a question")
		}
	}
	result := batchAnswerRequest(t, a, client, owner.ID, root, node, 1, 1, 1, "8080")
	require.Equal(t, "not_enabled", result["result"], result)
	require.Equal(t, false, result["ok"])
}

type snapshotAnswerWire struct {
	State     string `json:"state"`
	Delivered bool   `json:"delivered"`
	Detail    string `json:"detail"`
}

type snapshotAnsweredWire struct {
	RootID string              `json:"rootID"`
	NodeID string              `json:"nodeID"`
	Answer *snapshotAnswerWire `json:"answer"`
}

// answeredSnapshotWire is the part of the snapshot that reports answers: on a
// live root's nodes and, for ended roots, in the top-level list.
type answeredSnapshotWire struct {
	Roots []struct {
		RootID string `json:"rootID"`
		Nodes  []struct {
			Question *snapshotAnsweredWire `json:"question"`
		} `json:"nodes"`
	} `json:"roots"`
	Answers []snapshotAnsweredWire `json:"answers"`
}

func (s answeredSnapshotWire) nodeAnswer(t *testing.T) snapshotAnswerWire {
	t.Helper()
	for _, root := range s.Roots {
		for _, node := range root.Nodes {
			if node.Question != nil {
				require.NotNil(t, node.Question.Answer, "the accepted answer is reported")
				return *node.Question.Answer
			}
		}
	}
	require.FailNow(t, "no node carries the question")
	return snapshotAnswerWire{}
}

func readAnsweredSnapshot(t *testing.T, a *app.App, c *Client, sessionID string) answeredSnapshotWire {
	t.Helper()
	got := controlRequest(t, a, c, CmdGetSessionBatchWork, EventSessionBatchWork, map[string]any{"sessionID": sessionID})
	var snap answeredSnapshotWire
	require.NoError(t, json.Unmarshal(got.Payload, &snap))
	return snap
}

// Delivery is claimed only from the consumption receipt, and stays readable
// after the root ended. The consume is the production store writer; the engine
// that calls it, and the root's settlement, are substituted.
func TestBatchWorkSnapshotReportsAnswerDelivery(t *testing.T) {
	a, owner, root, node, child := controlExactFixture(t)
	leaf := seedExactQuestionWS(t, a, owner.ID, root, true)
	hub := newHub()
	go hub.Run(t.Context())
	client := controlClient(hub)
	result := batchAnswerRequest(t, a, client, owner.ID, root, node, leaf.Token, 1, 1, "8080")
	require.Equal(t, "saved", result["result"], result)

	saved := readAnsweredSnapshot(t, a, client, owner.ID).nodeAnswer(t)
	require.Equal(t, snapshotAnswerWire{State: "accepted"}, saved, "saved is not delivered")

	fac, err := a.BatchCLIStore()
	require.NoError(t, err)
	_, consumed, err := fac.Store.BatchConsumeChildAnswer(t.Context(), a.Messages, owner.ID, child,
		resume.QuestionRef{RootID: root, NodeID: node, Token: leaf.Token, Sequence: 1}, 1,
		message.CreateMessageParams{Role: message.Tool})
	require.NoError(t, err)
	require.True(t, consumed)
	delivered := snapshotAnswerWire{State: "delivered", Delivered: true}
	require.Equal(t, delivered, readAnsweredSnapshot(t, a, client, owner.ID).nodeAnswer(t))

	_, err = a.DB().ExecContext(t.Context(), `UPDATE batch_nodes SET state='completed' WHERE root_id=?`, root)
	require.NoError(t, err)
	ended := readAnsweredSnapshot(t, a, client, owner.ID)
	require.Empty(t, ended.Roots, "the ended root left the live tree")
	require.Len(t, ended.Answers, 1)
	require.Equal(t, root, ended.Answers[0].RootID)
	require.Equal(t, node, ended.Answers[0].NodeID)
	require.Equal(t, &delivered, ended.Answers[0].Answer)
}

// Under a serving profile a question is offered only once its step is parked:
// the seeded row has no parked step.
func TestBatchWorkSnapshotOffersOnlyParkedQuestion(t *testing.T) {
	a, owner, root, _, _ := controlExactFixture(t, app.WithBatchParkResume(appbatch.WebParkResume()))
	seedExactQuestionWS(t, a, owner.ID, root, false)
	hub := newHub()
	go hub.Run(t.Context())
	got := controlRequest(t, a, controlClient(hub), CmdGetSessionBatchWork, EventSessionBatchWork, map[string]any{"sessionID": owner.ID})
	var snap snapshotWire
	require.NoError(t, json.Unmarshal(got.Payload, &snap))
	var questions []*snapshotQuestionWire
	for _, r := range snap.Roots {
		for _, n := range r.Nodes {
			if n.Question != nil {
				questions = append(questions, n.Question)
			}
		}
	}
	require.Len(t, questions, 1)
	require.Equal(t, "waiting_for_answer", questions[0].Phase)
	require.False(t, questions[0].Actionable, "an early answer would be refused")
}

// An answer whose step failed before consuming it says so. The state is written
// directly, not produced by a refused continuation.
func TestBatchWorkSnapshotReportsUnusedAnswer(t *testing.T) {
	a, owner, root, node, _ := controlExactFixture(t)
	leaf := seedExactQuestionWS(t, a, owner.ID, root, true)
	hub := newHub()
	go hub.Run(t.Context())
	client := controlClient(hub)
	result := batchAnswerRequest(t, a, client, owner.ID, root, node, leaf.Token, 1, 1, "8080")
	require.Equal(t, "saved", result["result"], result)
	_, err := a.DB().ExecContext(t.Context(), `UPDATE batch_nodes SET state='failed' WHERE root_id=?`, root)
	require.NoError(t, err)

	ended := readAnsweredSnapshot(t, a, client, owner.ID)
	require.Len(t, ended.Answers, 1)
	require.NotNil(t, ended.Answers[0].Answer)
	require.False(t, ended.Answers[0].Answer.Delivered)
	require.Contains(t, ended.Answers[0].Answer.Detail, "the step ended before it could use the answer")
}

// An answer whose step was interrupted before consuming it can never be
// delivered. The interruption is written directly, not produced by a dead host.
func TestBatchWorkSnapshotReportsLostAnswer(t *testing.T) {
	a, owner, root, node, _ := controlExactFixture(t)
	leaf := seedExactQuestionWS(t, a, owner.ID, root, true)
	hub := newHub()
	go hub.Run(t.Context())
	client := controlClient(hub)
	result := batchAnswerRequest(t, a, client, owner.ID, root, node, leaf.Token, 1, 1, "8080")
	require.Equal(t, "saved", result["result"], result)
	_, err := a.DB().ExecContext(t.Context(), `UPDATE batch_nodes SET state='interrupted' WHERE root_id=?`, root)
	require.NoError(t, err)

	ended := readAnsweredSnapshot(t, a, client, owner.ID)
	require.Len(t, ended.Answers, 1)
	require.NotNil(t, ended.Answers[0].Answer)
	require.False(t, ended.Answers[0].Answer.Delivered)
	require.Equal(t, apiclient.BatchAnswerLostDetail, ended.Answers[0].Answer.Detail)
}

// A typed batch_add leaf may declare env beside its if; without a predicate, or
// on a wrapper or batch container, it is refused before the owner is reached.
// Fails if ParseTypedLogicTask drops env or the wrapper walker admits it.
func TestBatchAddTypedLeafEnv(t *testing.T) {
	a, owner, root, node := controlFixture(t)
	hub := newHub()
	go hub.Run(t.Context())
	client := controlClient(hub)
	var captured []jobbatch.Spec
	old := batchAddForWeb
	batchAddForWeb = func(_ context.Context, _ *app.App, _, _ string, items []jobbatch.Spec) error {
		captured = items
		return nil
	}
	t.Cleanup(func() { batchAddForWeb = old })
	send := func(raw string) BatchControlResult {
		got := controlRequest(t, a, client, CmdBatchAdd, EventBatchControlResult, batchControlPayload{
			SessionID: owner.ID, RootID: root, NodeID: node, Items: []json.RawMessage{json.RawMessage(raw)},
		})
		var result BatchControlResult
		require.NoError(t, json.Unmarshal(got.Payload, &result))
		return result
	}
	result := send(`{"task":{"kind":"controlled","if":"env.a == 'b'","env":{"a":"b"}}}`)
	require.True(t, result.OK, result.Result)
	require.Len(t, captured, 1)
	require.Equal(t, `{"a":"b"}`, captured[0].Task.Env)
	captured = nil
	for raw, code := range map[string]string{
		`{"task":{"kind":"controlled","env":{"a":"b"}}}`:                 "env_without_if",
		`{"task":{"kind":"controlled","if":"always()","env":{"a":1}}}`:   "invalid_type",
		`{"batch":{"mode":"parallel","env":{"a":"b"},"items":[]}}`:       "invalid_placement",
		`{"env":{"a":"b"},"task":{"kind":"controlled","if":"always()"}}`: "invalid_placement",
	} {
		result = send(raw)
		require.False(t, result.OK, raw)
		require.Contains(t, result.Result, code, raw)
	}
	require.Empty(t, captured)
}
