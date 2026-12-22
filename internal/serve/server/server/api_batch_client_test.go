package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/serve/client/apiclient"
	"github.com/PHPCraftdream/rush/internal/serve/server/rest/apibatch"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

// batchAPIClient is the production client (internal/apiclient) pointed at the
// production serve listener of the batch fixture, so the client's wire types are
// checked against what the server really sends.
func (f *batchFixture) apiClient(t *testing.T, token string) *apiclient.Client {
	t.Helper()
	client, _, err := apiclient.New(apiclient.Options{BaseURL: f.base, Token: token, AllowCleartext: true, MaxResponseBytes: 1 << 20})
	require.NoError(t, err)
	previous := apiclient.BatchPollInterval
	apiclient.BatchPollInterval = 20 * time.Millisecond
	t.Cleanup(func() { apiclient.BatchPollInterval = previous })
	return client
}

func clientContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestAPIClientTaskLifecycleAgainstTheProductionListener(t *testing.T) {
	f := newBatchFixture(t, batchTextProvider("the task output"))
	token := f.token(t, "client", []string{"read", "run"}, "ask", config.APITokenBinding{})
	client := f.apiClient(t, token)
	ctx := clientContext(t)

	accepted, err := client.CreateTask(ctx, apiclient.TaskRequest{Prompt: "say something"}, "key-1")
	require.NoError(t, err)
	require.NotEmpty(t, accepted.RootID)
	require.False(t, accepted.Replayed)

	replay, err := client.CreateTask(ctx, apiclient.TaskRequest{Prompt: "say something"}, "key-1")
	require.NoError(t, err)
	require.Equal(t, accepted.RootID, replay.RootID)
	require.True(t, replay.Replayed, "the same key and body replays the original root")

	batch, err := client.WaitBatch(ctx, accepted.RootID)
	require.NoError(t, err)
	require.True(t, batch.Done)
	require.Equal(t, "completed", batch.State)
	tasks := 0
	var leaf apiclient.BatchNode
	for _, node := range batch.Nodes {
		if node.Kind == "task" {
			tasks++
			leaf = node
		}
	}
	require.Equal(t, 1, tasks)
	require.Equal(t, "agent", leaf.Tool)
	require.NotEmpty(t, leaf.ChildSessionID)
	require.Equal(t, "available", leaf.OutputStatus, "a finished leaf's output decodes as available")
	require.NotNil(t, leaf.Output, "a finished leaf carries output")
	require.Contains(t, *leaf.Output, "the task output")

	node, err := client.GetBatchNode(ctx, accepted.RootID, leaf.ID)
	require.NoError(t, err)
	require.Equal(t, leaf.ID, node.ID)

	resumed, err := client.CreateTask(ctx, apiclient.TaskRequest{Prompt: "and more", ResumeSessionID: leaf.ChildSessionID}, "")
	require.NoError(t, err)
	again, err := client.WaitBatch(ctx, resumed.RootID)
	require.NoError(t, err)
	for _, n := range again.Nodes {
		if n.Kind == "task" {
			require.Equal(t, leaf.ChildSessionID, n.ChildSessionID, "the resume continued the same child")
		}
	}
}

func TestAPIClientAddAppendsLogicFragmentOnProductionListener(t *testing.T) {
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseProvider := func() { releaseOnce.Do(func() { close(release) }) }
	entered := make(chan struct{}, 1)
	provider := func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, batchSSEText("ok"))
	}
	f := newBatchFixture(t, provider)
	t.Cleanup(releaseProvider)
	// The batch binding grants the seed's `view` tool explicitly: the default
	// intake allowlist is exactly `agent`, so an unbound token's create would
	// be refused at the first item and never reach the provider.
	token := f.token(t, "append", []string{"read", "run"}, "ask", config.APITokenBinding{Kind: "batch", Batch: &config.APITokenBatchBinding{Tools: []string{"view"}}})
	other := f.token(t, "other", []string{"read", "run"}, "ask", config.APITokenBinding{})
	client := f.apiClient(t, token)
	ctx := clientContext(t)
	created, err := client.CreateBatch(ctx, []byte(`{"mode":"parallel","items":[{"id":"seed","tool":"view","input":{"file_path":"README.md"}},{"tool":"agent","input":{"prompt":"hold for Add"}}]}`), "")
	require.NoError(t, err)
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("provider was not entered before Add")
	}
	// A fragment whose `needs` names a sibling absent from both the root and
	// the submitted fragment is rejected by the engine's Add binder before any
	// commit; the served 400 problem carries the typed diagnostic code.
	orphan := []byte(`[{"id":"orphan","needs":["ghost"],"tool":"agent","input":{"prompt":"orphan"}}]`)
	addErr := client.AddBatchItems(ctx, created.RootID, created.RootID, orphan)
	require.Error(t, addErr, "a needs reference to an absent sibling is rejected")
	var apiErr *apiclient.APIError
	require.True(t, errors.As(addErr, &apiErr) && apiErr.Status == http.StatusBadRequest, "Add rejection is a 400 problem: %v", addErr)
	require.Contains(t, apiErr.Detail, "unknown_need", "the 400 detail exposes the typed diagnostic")
	// The engine numbers the logic-bearing siblings of the target: the seed is
	// items[0], the orphan items[1].
	require.Contains(t, apiErr.Detail, "items[1].needs", "the 400 detail exposes the typed diagnostic path")

	fragment := []byte(`[{"id":"appended","needs":["seed"],"if":"always()","tool":"agent","input":{"prompt":"appended"}},{"id":"follow","needs":["appended"],"if":"always()","tool":"agent","input":{"prompt":"follows"}}]`)
	require.NoError(t, client.AddBatchItems(ctx, created.RootID, created.RootID, fragment))
	otherClient := f.apiClient(t, other)
	require.Error(t, otherClient.AddBatchItems(ctx, created.RootID, created.RootID, fragment), "another token cannot append to this root")
	releaseProvider()
	done, err := client.WaitBatch(ctx, created.RootID)
	require.NoError(t, err)
	addedCount := 0
	for _, node := range done.Nodes {
		if node.ParentID == created.RootID && node.Ordinal > 2 {
			addedCount++
		}
	}
	require.Equal(t, 2, addedCount, "both fragment siblings were appended, and the rejected fragment left no node behind")
	for _, node := range done.Nodes {
		require.NotEqual(t, "orphan", node.ID, "the rejected fragment must not appear in the tree")
	}
	// The served nodes carry the persisted author-logic controls: the
	// physical `id` stays the engine node id, `item_id` is the author name.
	byItem := map[string]apiclient.BatchNode{}
	for _, node := range done.Nodes {
		byItem[node.ItemID] = node
		if node.ItemID == "" {
			require.Nil(t, node.Needs, "a no-logic node carries no needs")
			require.Nil(t, node.If, "a no-logic node carries no if")
		}
	}
	seed, ok := byItem["seed"]
	require.True(t, ok, "the seed leaf reports its author id: %v", done.Nodes)
	require.Nil(t, seed.Needs)
	require.Nil(t, seed.If)
	appended, ok := byItem["appended"]
	require.True(t, ok)
	require.Equal(t, []string{"seed"}, appended.Needs)
	require.NotNil(t, appended.If)
	require.Equal(t, "always()", *appended.If)
	follow, ok := byItem["follow"]
	require.True(t, ok)
	require.Equal(t, []string{"appended"}, follow.Needs)
	require.NotNil(t, follow.If)
	require.Equal(t, "always()", *follow.If)

	appendedNode, err := client.GetBatchNode(ctx, created.RootID, appended.ID)
	require.NoError(t, err)
	require.Equal(t, appended.ID, appendedNode.ID, "the node endpoint addresses the physical id")
	require.Equal(t, "appended", appendedNode.ItemID, "the node endpoint serves the same author id")
	require.Equal(t, []string{"seed"}, appendedNode.Needs)
}

func TestAPIClientBatchErrorsAgainstTheProductionListener(t *testing.T) {
	f := newBatchFixture(t, batchTextProvider("ok"))
	token := f.token(t, "client", []string{"read", "run"}, "ask", config.APITokenBinding{})
	client := f.apiClient(t, token)
	ctx := clientContext(t)

	_, err := client.GetBatch(ctx, "no-such-root")
	require.True(t, apiclient.IsNotFound(err), "an unknown root is a 404: %v", err)
	require.Equal(t, apiclient.ExitCodeNotFound, apiclient.ExitCodeFor(err))

	_, err = client.CreateBatch(ctx, []byte("{not json"), "")
	var usage *apiclient.UsageError
	require.ErrorAs(t, err, &usage, "a spec that is not JSON never reaches the server")

	_, err = client.CreateBatch(ctx, []byte(`{"tool":"agent","input":{"prompt":"x"}}`), "")
	require.Error(t, err, "a bare task is not a batch")

	_, err = client.CreateTask(ctx, apiclient.TaskRequest{Prompt: "p", ResumeSessionID: "no-such-session"}, "")
	require.Error(t, err)
	require.Equal(t, apiclient.ExitCodeFailure, apiclient.ExitCodeFor(err))
}

func TestAPIClientWaitStopsOnAHeldQuestionAndAnswerResumes(t *testing.T) {
	f := newBatchFixture(t, questionProvider())
	f.grantChildQuestionTools(t)
	token := f.token(t, "ask", []string{"read", "run"}, "ask", config.APITokenBinding{})
	client := f.apiClient(t, token)
	ctx := clientContext(t)

	accepted, err := client.CreateTask(ctx, apiclient.TaskRequest{Prompt: "ask me something"}, "")
	require.NoError(t, err)

	batch, err := client.WaitBatch(ctx, accepted.RootID)
	var paused *apiclient.BatchPausedError
	require.ErrorAs(t, err, &paused, "wait stops on the held question")
	require.Equal(t, apiclient.ExitCodeRunPaused, apiclient.ExitCodeFor(err))
	held := batch.HeldQuestions()
	require.Len(t, held, 1)
	require.Equal(t, "Which port?", held[0].Question)

	answer, err := client.AnswerBatchQuestion(ctx, accepted.RootID, held[0].ID, "8080")
	require.NoError(t, err)
	require.True(t, answer.Delivered)
	done, err := client.WaitBatch(ctx, accepted.RootID)
	require.NoError(t, err)
	require.Equal(t, "completed", done.State)
	// Only the task node carries output (the batch root has none).
	task := done.Nodes[len(done.Nodes)-1]
	require.NotNil(t, task.Output)
	require.Contains(t, *task.Output, "child finished: 8080")

	// The question is answered: a second answer is the API's 409, a plain failure here.
	_, err = client.AnswerBatchQuestion(ctx, accepted.RootID, held[0].ID, "again")
	require.Error(t, err)
	var failed *apiclient.BatchFailedError
	require.False(t, errors.As(err, &failed))
}

// ── authenticated WebSocket batch_add parity (real wire, real intake) ──

// dialWS opens a REAL authenticated WebSocket against the batch fixture's
// production listener and consumes the hello frame.
func (f *batchFixture) dialWS(t *testing.T, token string) *websocket.Conn {
	t.Helper()
	conn, response, err := dialServeWS(t, "ws"+strings.TrimPrefix(f.base, "http"), token) //nolint:bodyclose // gorilla upgrade responses carry no body
	require.NoError(t, err, "%v", response)
	t.Cleanup(func() { _ = conn.Close() })
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
	_, raw, err := conn.ReadMessage()
	require.NoError(t, err)
	var hello WSMessage
	require.NoError(t, json.Unmarshal(raw, &hello))
	require.Equal(t, EventHello, hello.Type, "first frame must be hello: %s", raw)
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(20*time.Second)))
	return conn
}

// wsRequest sends one command frame and returns the first correlated reply.
func wsRequest(t *testing.T, conn *websocket.Conn, id, typ string, payload any) WSMessage {
	t.Helper()
	body, err := json.Marshal(payload)
	require.NoError(t, err)
	raw, err := json.Marshal(WSMessage{ID: id, Type: typ, Payload: body})
	require.NoError(t, err)
	require.NoError(t, conn.SetWriteDeadline(time.Now().Add(5*time.Second)))
	require.NoError(t, conn.WriteMessage(websocket.TextMessage, raw))
	deadline := time.Now().Add(20 * time.Second)
	for {
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(25*time.Second)))
		_, raw, err = conn.ReadMessage()
		require.NoError(t, err)
		var got WSMessage
		require.NoError(t, json.Unmarshal(raw, &got))
		if got.ID == id {
			return got
		}
		require.False(t, time.Now().After(deadline), "no reply for %s", id)
	}
}

func wsControlResult(t *testing.T, got WSMessage) BatchControlResult {
	t.Helper()
	require.Equal(t, EventBatchControlResult, got.Type, "payload %s", got.Payload)
	var result BatchControlResult
	require.NoError(t, json.Unmarshal(got.Payload, &result))
	return result
}

// A batch-only credential is ALLOWED on the REST Add route but its WebSocket
// batch_add command is CLOSED: the real authenticated socket receives the
// typed denial before any dispatch.
func TestBatchOnlyWebSocketBatchAddIsDenied(t *testing.T) {
	f := newBatchFixture(t, batchTextProvider("ok"))
	token := f.token(t, "wsonly", []string{"read", "run"}, "ask", batchBoundBinding())
	conn := f.dialWS(t, token)
	got := wsRequest(t, conn, "deny1", CmdBatchAdd, map[string]any{
		"sessionID": "s", "rootID": "r", "nodeID": "n",
		"items": []any{map[string]any{"task": map[string]any{"kind": "controlled"}}},
	})
	require.Equal(t, EventError, got.Type, "payload %s", got.Payload)
	require.Contains(t, got.Error, "forbidden: batch-only", "the denial reason travels in the envelope error")
}

// A session token's WebSocket batch_add reaches the REAL intake: an unknown
// need is the engine's typed unknown_need diagnostic, not a decode stub.
func TestSessionWebSocketAddUnknownNeedThroughRealIntake(t *testing.T) {
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseProvider := func() { releaseOnce.Do(func() { close(release) }) }
	entered := make(chan struct{}, 1)
	provider := func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, batchSSEText("ok"))
	}
	f := newBatchFixture(t, provider)
	t.Cleanup(releaseProvider)
	token := f.token(t, "wsneed", []string{"read", "run"}, "ask", config.APITokenBinding{})
	ctx := clientContext(t)
	client := f.apiClient(t, token)
	created, err := client.CreateBatch(ctx, []byte(`{"mode":"parallel","items":[{"tool":"agent","input":{"prompt":"hold for Add"}}]}`), "")
	require.NoError(t, err)
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("provider was not entered before Add")
	}
	conn := f.dialWS(t, token)
	got := wsRequest(t, conn, "need1", CmdBatchAdd, map[string]any{
		"sessionID": serviceSessionID(token2ID(t, f, token)),
		"rootID":    created.RootID, "nodeID": created.RootID,
		"items": []any{map[string]any{"task": map[string]any{
			"kind":    "controlled",
			"payload": map[string]any{"tool": "agent", "input": map[string]any{"prompt": "needs a ghost"}},
			"id":      "appended", "needs": []string{"ghost"}, "if": "always()",
		}}},
	})
	result := wsControlResult(t, got)
	require.False(t, result.OK, result.Result)
	require.Contains(t, result.Result, "unknown_need", "the typed diagnostic code survives the real dispatch: %s", result.Result)
	require.Contains(t, result.Result, "items[0].needs", "the typed diagnostic path survives the real dispatch: %s", result.Result)
	fac, batchErr := f.app.BatchCLIStore()
	require.NoError(t, batchErr)
	snapshot, snapErr := fac.Store.Read(t.Context(), serviceSessionID(token2ID(t, f, token)), created.RootID)
	require.NoError(t, snapErr)
	require.Len(t, snapshot.Nodes, 2, "the rejected fragment left no node behind")
}

// The author id in task metadata is NEVER a batch-control address: appending
// an item whose id mimics another root's node id cannot target that root, and
// the mimicked id as a physical nodeID is refused for the requesting root.
func TestWebSocketBatchAddAuthorIDIsNeverAnAddress(t *testing.T) {
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseProvider := func() { releaseOnce.Do(func() { close(release) }) }
	entered := make(chan struct{}, 2)
	provider := func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		entered <- struct{}{}
		<-release
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, batchSSEText("ok"))
	}
	f := newBatchFixture(t, provider)
	t.Cleanup(releaseProvider)
	token := f.token(t, "wsaddr", []string{"read", "run"}, "ask", config.APITokenBinding{})
	ctx := clientContext(t)
	client := f.apiClient(t, token)
	first, err := client.CreateBatch(ctx, []byte(`{"mode":"parallel","items":[{"tool":"agent","input":{"prompt":"hold"}}]}`), "")
	require.NoError(t, err)
	second, err := client.CreateBatch(ctx, []byte(`{"mode":"parallel","items":[{"tool":"agent","input":{"prompt":"other root"}}]}`), "")
	require.NoError(t, err)
	<-entered
	<-entered
	other := f.do(t, token, http.MethodGet, "/batches/"+second.RootID, nil).batch(t)
	var otherTask string
	for _, node := range other.Nodes {
		if node.Kind == "task" {
			otherTask = node.ID
		}
	}
	require.NotEqual(t, "", otherTask)
	conn := f.dialWS(t, token)
	payload := func(nodeID string) map[string]any {
		return map[string]any{
			"sessionID": serviceSessionID(token2ID(t, f, token)),
			"rootID":    first.RootID, "nodeID": nodeID,
			"items": []any{map[string]any{"task": map[string]any{
				"kind":    "controlled",
				"payload": map[string]any{"tool": "agent", "input": map[string]any{"prompt": "mimic"}},
				"id":      otherTask,
			}}},
		}
	}
	// A physical node id of another root is not a valid author id (letters
	// and digits only), so the mimicking item is refused as a typed
	// invalid_name — and it can never route work to the mimicked root.
	got := wsRequest(t, conn, "addr1", CmdBatchAdd, payload(first.RootID))
	result := wsControlResult(t, got)
	require.False(t, result.OK, result.Result)
	require.Contains(t, result.Result, "invalid_name", "the mimicked physical id is refused as an author id: %s", result.Result)
	got = wsRequest(t, conn, "addr2", CmdBatchAdd, payload(otherTask))
	result = wsControlResult(t, got)
	require.False(t, result.OK, result.Result)
	require.Contains(t, result.Result, "node not found in requested root")
	after := f.do(t, token, http.MethodGet, "/batches/"+second.RootID, nil).batch(t)
	require.Len(t, after.Nodes, len(other.Nodes), "the mimicked root was never touched")
}

// A graph-level refusal on the CREATE route is the engine's typed diagnostic
// served as a 400 problem: exact code and path, never a generic 5xx.
func TestBatchCreateUnknownNeedIsATyped400Diagnostic(t *testing.T) {
	f := newBatchFixture(t, batchTextProvider("ok"))
	token := f.token(t, "creatediag", []string{"read", "run"}, "ask", config.APITokenBinding{})
	resp := f.do(t, token, http.MethodPost, "/batches",
		`{"mode":"parallel","items":[{"tool":"agent","input":{"prompt":"first"}},{"id":"second","needs":["ghost"],"if":"always()","tool":"agent","input":{"prompt":"second"}}]}`)
	require.Equal(t, http.StatusBadRequest, resp.Status, string(resp.Body))
	require.Contains(t, string(resp.Body), "unknown_need", "the typed diagnostic code is served: %s", resp.Body)
	require.Contains(t, string(resp.Body), "items[0].needs", "the typed diagnostic path (numbered among the logic-bearing items) is served: %s", resp.Body)
	require.NotContains(t, string(resp.Body), "500", "a graph refusal is never a server fault: %s", resp.Body)
}

// The served Add faces the SAME node and depth limits as a create, counting
// the existing live tree plus the fragment against one target snapshot read.
func TestBatchAddCountsTheLiveTreeAgainstTheServedLimits(t *testing.T) {
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseProvider := func() { releaseOnce.Do(func() { close(release) }) }
	entered := make(chan struct{}, 1)
	provider := func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, batchSSEText("ok"))
	}
	f := newBatchFixture(t, provider)
	t.Cleanup(releaseProvider)
	token := f.token(t, "limits", []string{"read", "run"}, "ask", config.APITokenBinding{})
	ctx := clientContext(t)
	client := f.apiClient(t, token)
	// Root is exactly at the served depth limit: outer(1) > nested(2) > leaf(3).
	created, err := client.CreateBatch(ctx, []byte(
		`{"mode":"parallel","items":[{"mode":"parallel","items":[{"tool":"agent","input":{"prompt":"leaf"}}]},{"tool":"agent","input":{"prompt":"hold for Add"}}]}`), "")
	require.NoError(t, err)
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("provider was not entered before Add")
	}
	target := ""
	for _, node := range f.do(t, token, http.MethodGet, "/batches/"+created.RootID, nil).batch(t).Nodes {
		if node.Kind == "batch" && node.ParentID == created.RootID {
			target = node.ID
		}
	}
	require.NotEqual(t, "", target, "the nested batch node is the Add target")
	// A fragment whose own depth pushes the root past the served depth limit
	// is refused with the same create wording, from the one target snapshot.
	deep := f.do(t, token, http.MethodPost, "/batches/"+created.RootID+"/nodes/"+target+"/add",
		`[{"mode":"parallel","items":[{"tool":"agent","input":{"prompt":"deep"}}]}]`)
	require.Equal(t, http.StatusBadRequest, deep.Status, string(deep.Body))
	require.Contains(t, string(deep.Body), "levels deep")
	// A fragment that lands exactly AT the limit is accepted.
	atLimit := f.do(t, token, http.MethodPost, "/batches/"+created.RootID+"/nodes/"+target+"/add",
		`[{"tool":"agent","input":{"prompt":"shallow"}}]`)
	require.Equal(t, http.StatusAccepted, atLimit.Status, string(atLimit.Body))
	releaseProvider()
	done := f.waitBatchDone(t, token, created.RootID)
	// The Add target's next child ordinal after its one existing child is 2
	// (engine.go: ordinal = len(children) + i + 1), so the accepted fragment
	// lands as exactly one new task child at ordinal 2; the original child
	// keeps ordinal 1 and the held sibling lives under the root, not here.
	originalChild, appended := false, 0
	for _, node := range done.Nodes {
		if node.ParentID != target {
			continue
		}
		if node.Ordinal == 1 {
			require.Equal(t, "task", node.Kind, "the original target child remains")
			require.Equal(t, "agent", node.Tool, "the original target child keeps its tool")
			originalChild = true
			continue
		}
		if node.Ordinal == 2 {
			require.Equal(t, "task", node.Kind, "only the at-limit fragment's task landed")
			require.Equal(t, "agent", node.Tool, "the appended leaf carries the fragment's tool")
			appended++
		}
	}
	require.True(t, originalChild, "the original target child at ordinal 1 remains")
	require.Equal(t, 1, appended, "only the at-limit fragment landed; the over-limit one left nothing behind")
}

// TestBatchAddOntoAFullTreeIsDenied builds a REAL production tree at exactly
// the served node limit — the `Batch` root row plus 63 leaves (one held `agent`
// so the root stays live, and 62 allowed `view` leaves that run to
// completion) — through the production listener, then denies one more task.
// The one concurrent provider request is the held agent; the view leaves never
// reach the provider. The engine's own per-root node cap (agent batch profile)
// is far above 64, so the refusal below is the served intake limit, not the
// engine's: `would reach 65 nodes, limit is 64` from the one Add snapshot.
func TestBatchAddOntoAFullTreeIsDenied(t *testing.T) {
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseProvider := func() { releaseOnce.Do(func() { close(release) }) }
	entered := make(chan struct{}, 1)
	provider := func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, batchSSEText("ok"))
	}
	f := newBatchFixture(t, provider)
	t.Cleanup(releaseProvider)
	// The batch binding grants the seed `view` leaves; the agent tool stays on
	// the default allowlist and the binding carries no node-limit override,
	// so the served limit is the default 64.
	token := f.token(t, "fulltree", []string{"read", "run"}, "ask", config.APITokenBinding{Kind: "batch", Batch: &config.APITokenBatchBinding{Tools: []string{"view"}, MaxRoots: 2, MaxParallel: 2}})
	ctx := clientContext(t)
	client := f.apiClient(t, token)
	items := make([]string, 0, 63)
	items = append(items, `{"tool":"agent","input":{"prompt":"hold for Add"}}`)
	for i := 0; i < 62; i++ {
		items = append(items, `{"tool":"view","input":{"file_path":"README.md"}}`)
	}
	created, err := client.CreateBatch(ctx, []byte(`{"mode":"parallel","items":[`+strings.Join(items, ",")+`]}`), "")
	require.NoError(t, err)
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("the provider was never entered by the held agent")
	}
	view := f.do(t, token, http.MethodGet, "/batches/"+created.RootID, nil)
	require.Equal(t, http.StatusOK, view.Status, string(view.Body))
	require.Len(t, view.batch(t).Nodes, 64, "root plus 63 leaves is exactly the served limit")

	oneMore := f.do(t, token, http.MethodPost, "/batches/"+created.RootID+"/nodes/"+created.RootID+"/add",
		`[{"tool":"agent","input":{"prompt":"one more"}}]`)
	require.Equal(t, http.StatusBadRequest, oneMore.Status, string(oneMore.Body))
	require.Contains(t, string(oneMore.Body), "would reach 65 nodes, limit is 64", string(oneMore.Body))

	full := f.do(t, token, http.MethodGet, "/batches/"+created.RootID, nil)
	require.Len(t, full.batch(t).Nodes, 64, "the denied fragment left no node behind")
	releaseProvider()
	done := f.waitBatchDone(t, token, created.RootID)
	require.Equal(t, "completed", done.State)
	require.Len(t, done.Nodes, 64)
}

// Retrying an Add whose author ids collide with the live tree is the engine's
// typed duplicate diagnostic, and the retry leaves no second node behind.
func TestBatchAddDuplicateAuthorIDRetryYieldsTypedDuplicateDiagnostic(t *testing.T) {
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseProvider := func() { releaseOnce.Do(func() { close(release) }) }
	entered := make(chan struct{}, 1)
	provider := func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, batchSSEText("ok"))
	}
	f := newBatchFixture(t, provider)
	t.Cleanup(releaseProvider)
	token := f.token(t, "dupadd", []string{"read", "run"}, "ask", config.APITokenBinding{})
	ctx := clientContext(t)
	client := f.apiClient(t, token)
	created, err := client.CreateBatch(ctx, []byte(`{"mode":"parallel","items":[{"tool":"agent","input":{"prompt":"hold"}}]}`), "")
	require.NoError(t, err)
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("provider was not entered before Add")
	}
	fragment := []byte(`[{"id":"dup","tool":"agent","input":{"prompt":"appended"}}]`)
	require.NoError(t, client.AddBatchItems(ctx, created.RootID, created.RootID, fragment))
	retry := f.do(t, token, http.MethodPost, "/batches/"+created.RootID+"/nodes/"+created.RootID+"/add", string(fragment))
	require.Equal(t, http.StatusBadRequest, retry.Status, string(retry.Body))
	require.Contains(t, string(retry.Body), "duplicate_name", "the engine's typed duplicate diagnostic is served: %s", retry.Body)
	require.Contains(t, string(retry.Body), "items[1].id", "the retried item is the second logic-bearing sibling")
	releaseProvider()
	done := f.waitBatchDone(t, token, created.RootID)
	appended := 0
	for _, node := range done.Nodes {
		if node.ParentID == created.RootID && node.Ordinal > 1 {
			appended++
		}
	}
	require.Equal(t, 1, appended, "the rejected retry left no second node behind")
}

// KNOWN LIMITATION: an Add without author ids is not idempotent — retrying
// the same anonymous fragment appends its items a second time.
func TestBatchAddAnonymousRetryAppendsTwiceKnownLimitation(t *testing.T) {
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseProvider := func() { releaseOnce.Do(func() { close(release) }) }
	entered := make(chan struct{}, 1)
	provider := func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, batchSSEText("ok"))
	}
	f := newBatchFixture(t, provider)
	t.Cleanup(releaseProvider)
	token := f.token(t, "anonadd", []string{"read", "run"}, "ask", config.APITokenBinding{})
	ctx := clientContext(t)
	client := f.apiClient(t, token)
	created, err := client.CreateBatch(ctx, []byte(`{"mode":"parallel","items":[{"tool":"agent","input":{"prompt":"hold"}}]}`), "")
	require.NoError(t, err)
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("provider was not entered before Add")
	}
	fragment := []byte(`[{"tool":"agent","input":{"prompt":"anonymous"}}]`)
	require.NoError(t, client.AddBatchItems(ctx, created.RootID, created.RootID, fragment))
	require.NoError(t, client.AddBatchItems(ctx, created.RootID, created.RootID, fragment),
		"KNOWN LIMITATION: the anonymous retry is accepted, not deduplicated")
	releaseProvider()
	done := f.waitBatchDone(t, token, created.RootID)
	appended := 0
	for _, node := range done.Nodes {
		if node.ParentID == created.RootID && node.Ordinal > 1 {
			appended++
		}
	}
	require.Equal(t, 2, appended, "both anonymous retries appended")
}

// TestBatchSequentialCreateAndAddParentModeParity is the real REST create and
// Add surface for sequential-mode intake parity. The provider parks the first
// request so the live root stays open behind it. The valid sequential create
// (named seed + ANONYMOUS order-only leaf + a later sibling with a back need)
// is accepted; a forward-need cycle create is refused at admission with the
// typed dependency_cycle diagnostic and writes no row; a valid Add appends
// against the root's ACTUAL sequential parent mode, and a forward-need cycle
// Add is refused with no appended node.
func TestBatchSequentialCreateAndAddParentModeParity(t *testing.T) {
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseProvider := func() { releaseOnce.Do(func() { close(release) }) }
	entered := make(chan struct{}, 1)
	provider := func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, batchSSEText("ok"))
	}
	f := newBatchFixture(t, provider)
	t.Cleanup(releaseProvider)
	token := f.token(t, "seqrest", []string{"read", "run"}, "ask", config.APITokenBinding{})
	client := f.apiClient(t, token)
	ctx := clientContext(t)

	// Valid sequential create: accepted; the seed parks at the provider so
	// the root stays live for Add.
	created, err := client.CreateBatch(ctx, []byte(`{"mode":"sequential","items":[{"id":"seed","tool":"agent","input":{"prompt":"seed"}},{"tool":"agent","input":{"prompt":"order only"}},{"id":"after","needs":["seed"],"if":"always()","tool":"agent","input":{"prompt":"after"}}]}`), "")
	require.NoError(t, err)
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("provider was not entered before Add")
	}

	// Forward-need cycle create: refused at admission with the typed
	// diagnostic and NO row for the refused root.
	fac, ferr := f.app.BatchCLIStore()
	require.NoError(t, ferr)
	sess := serviceSessionID(token2ID(t, f, token))
	before, rerr := fac.Store.BatchAPIRoots(ctx, sess)
	require.NoError(t, rerr)
	cycle := f.do(t, token, http.MethodPost, "/batches",
		`{"mode":"sequential","items":[{"id":"a","needs":["x"],"tool":"agent","input":{"prompt":"a"}},{"id":"x","tool":"agent","input":{"prompt":"x"}}]}`)
	require.Equal(t, http.StatusBadRequest, cycle.Status, string(cycle.Body))
	require.Contains(t, string(cycle.Body), "dependency_cycle", "the typed cycle diagnostic is served: %s", string(cycle.Body))
	require.NotContains(t, string(cycle.Body), "500", "a graph refusal is never a server fault")
	after, rerr := fac.Store.BatchAPIRoots(ctx, sess)
	require.NoError(t, rerr)
	require.Len(t, after, len(before), "a refused sequential create wrote no row")

	// Valid sequential Add: compiles old + append under the root's actual
	// sequential parent mode (the anonymous order-only leaf and the back
	// need make the order edges observable).
	addOK := f.do(t, token, http.MethodPost, "/batches/"+created.RootID+"/nodes/"+created.RootID+"/add",
		`[{"id":"next","needs":["seed"],"if":"always()","tool":"agent","input":{"prompt":"next"}}]`)
	require.Equal(t, http.StatusAccepted, addOK.Status, string(addOK.Body))

	// Forward-need cycle Add: the appended fragment's first sibling needs a
	// later one, and the sequential order edge back closes the loop — the
	// engine binder refuses with the typed diagnostic, nothing lands.
	cycleAdd := f.do(t, token, http.MethodPost, "/batches/"+created.RootID+"/nodes/"+created.RootID+"/add",
		`[{"id":"fwd","needs":["back"],"tool":"agent","input":{"prompt":"fwd"}},{"id":"back","tool":"agent","input":{"prompt":"back"}}]`)
	require.Equal(t, http.StatusBadRequest, cycleAdd.Status, string(cycleAdd.Body))
	require.Contains(t, string(cycleAdd.Body), "dependency_cycle", "the typed cycle diagnostic is served on Add: %s", string(cycleAdd.Body))

	// Settle: only the valid fragment landed; the refused fragments left no
	// node behind.
	releaseProvider()
	done := f.waitBatchDone(t, token, created.RootID)
	require.Equal(t, "completed", done.State)
	require.Len(t, done.Nodes, 5, "root plus seed, anonymous order leaf, after, and the one appended fragment sibling")
	byItem := map[string]apibatch.APIBatchNode{}
	for _, node := range done.Nodes {
		byItem[node.ItemID] = node
	}
	require.Contains(t, byItem, "next", "the valid appended fragment landed")
	require.Equal(t, []string{"seed"}, byItem["next"].Needs)
	_, ok := byItem["after"]
	require.True(t, ok, "the created back-need sibling landed")
	for _, ghost := range []string{"fwd", "back"} {
		_, ok := byItem[ghost]
		require.False(t, ok, "refused fragment item %q must not appear in the tree", ghost)
	}
}

// TestSessionWebSocketSequentialAddValidAndCycleThroughRealIntake is the
// authenticated real-WebSocket Add surface for sequential-mode intake parity:
// a live sequential root (created via the REST intake, its seed parked at the
// provider) receives a valid Add over the real socket — an ANONYMOUS
// order-only leaf plus a logic sibling with a back need — which is accepted;
// a forward-need cycle fragment over the same socket is refused with the
// typed dependency_cycle diagnostic and appends nothing.
func TestSessionWebSocketSequentialAddValidAndCycleThroughRealIntake(t *testing.T) {
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseProvider := func() { releaseOnce.Do(func() { close(release) }) }
	entered := make(chan struct{}, 1)
	provider := func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, batchSSEText("ok"))
	}
	f := newBatchFixture(t, provider)
	t.Cleanup(releaseProvider)
	token := f.token(t, "wsseq", []string{"read", "run"}, "ask", config.APITokenBinding{})
	ctx := clientContext(t)
	client := f.apiClient(t, token)
	created, err := client.CreateBatch(ctx, []byte(`{"mode":"sequential","items":[{"id":"seed","tool":"agent","input":{"prompt":"hold for Add"}}]}`), "")
	require.NoError(t, err)
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("provider was not entered before Add")
	}
	sess := serviceSessionID(token2ID(t, f, token))
	conn := f.dialWS(t, token)

	// Valid sequential Add: anonymous order-only leaf, then a logic sibling
	// with a back need — accepted on the real wire.
	valid := wsRequest(t, conn, "seqok", CmdBatchAdd, map[string]any{
		"sessionID": sess, "rootID": created.RootID, "nodeID": created.RootID,
		"items": []any{
			map[string]any{"task": map[string]any{
				"kind":    "controlled",
				"payload": map[string]any{"tool": "agent", "input": map[string]any{"prompt": "order only"}},
			}},
			map[string]any{"task": map[string]any{
				"kind":    "controlled",
				"payload": map[string]any{"tool": "agent", "input": map[string]any{"prompt": "appended"}},
				"id":      "appended", "needs": []string{"seed"}, "if": "always()",
			}},
		},
	})
	result := wsControlResult(t, valid)
	require.True(t, result.OK, result.Result)

	// Forward-need cycle Add over the same socket: refused with the typed
	// diagnostic; nothing is appended.
	cycle := wsRequest(t, conn, "seqcycle", CmdBatchAdd, map[string]any{
		"sessionID": sess, "rootID": created.RootID, "nodeID": created.RootID,
		"items": []any{
			map[string]any{"task": map[string]any{
				"kind":    "controlled",
				"payload": map[string]any{"tool": "agent", "input": map[string]any{"prompt": "fwd"}},
				"id":      "fwd", "needs": []string{"back"},
			}},
			map[string]any{"task": map[string]any{
				"kind":    "controlled",
				"payload": map[string]any{"tool": "agent", "input": map[string]any{"prompt": "back"}},
				"id":      "back",
			}},
		},
	})
	result = wsControlResult(t, cycle)
	require.False(t, result.OK, result.Result)
	require.Contains(t, result.Result, "dependency_cycle", "the typed cycle diagnostic survives the real dispatch: %s", result.Result)

	// Persisted truth: only the valid fragment landed (root, seed, anonymous
	// order leaf, appended — the cycle fragment left nothing).
	fac, ferr := f.app.BatchCLIStore()
	require.NoError(t, ferr)
	snapshot, rerr := fac.Store.Read(ctx, sess, created.RootID)
	require.NoError(t, rerr)
	require.Len(t, snapshot.Nodes, 4, "the cycle fragment appended no node")

	releaseProvider()
	done := f.waitBatchDone(t, token, created.RootID)
	require.Equal(t, "completed", done.State)
	require.Len(t, done.Nodes, 4)
	byItem := map[string]apibatch.APIBatchNode{}
	for _, node := range done.Nodes {
		byItem[node.ItemID] = node
		require.NotEqual(t, "fwd", node.ItemID, "the cycle fragment must not appear in the tree")
	}
	appended, ok := byItem["appended"]
	require.True(t, ok, "the valid appended sibling settled")
	require.Equal(t, []string{"seed"}, appended.Needs)
}
