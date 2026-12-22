package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent"
	appPkg "github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/app/appbatch"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/serve/client/apiclient"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

func batchSSEToolCall(callID, name, args string) string {
	return fmt.Sprintf("data: %s\n\ndata: %s\n\ndata: [DONE]\n\n",
		fmt.Sprintf(`{"id":"q","object":"chat.completion.chunk","created":1,"model":"probe","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":%q,"type":"function","function":{"name":%q,"arguments":%q}}]},"finish_reason":null}]}`, callID, name, args),
		`{"id":"q","object":"chat.completion.chunk","created":1,"model":"probe","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":11,"completion_tokens":3,"total_tokens":14}}`)
}

// questionProvider makes every delegated child ask one question, then finish
// with the answer it received.
func questionProvider() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		var request struct {
			Messages []struct {
				Role    string `json:"role"`
				Content any    `json:"content"`
			} `json:"messages"`
		}
		_ = json.Unmarshal(body, &request)
		system, _ := "", ""
		if len(request.Messages) > 0 {
			system, _ = request.Messages[0].Content.(string)
		}
		if !strings.Contains(system, "an agent for Rush") {
			_, _ = io.WriteString(w, batchSSEText("ok"))
			return
		}
		answer := ""
		for _, message := range request.Messages {
			if message.Role == "tool" {
				answer, _ = message.Content.(string)
			}
		}
		if answer == "" {
			_, _ = io.WriteString(w, batchSSEToolCall("call-ask", "ask_question", `{"question":"Which port?","options":["8080"]}`))
			return
		}
		_, _ = io.WriteString(w, batchSSEText("child finished: "+answer))
	}
}

func (f *batchFixture) grantChildQuestionTools(t *testing.T) {
	t.Helper()
	task, ok := f.cfg.Config().Agents[config.AgentTask]
	require.True(t, ok)
	tools := slices.Clone(task.AllowedTools)
	for _, name := range []string{"wakein", "ask_question"} {
		if !slices.Contains(tools, name) {
			tools = append(tools, name)
		}
	}
	f.cfg.UpdateAgentAllowedTools(config.AgentTask, tools)
}

func (f *batchFixture) waitAwaiting(t *testing.T, token, root string) (apiBatch, apiBatchNode) {
	t.Helper()
	deadline := time.NewTimer(40 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		current := f.do(t, token, http.MethodGet, "/batches/"+root, nil).batch(t)
		for _, node := range current.Nodes {
			if node.AwaitingAnswer {
				return current, node
			}
		}
		select {
		case <-ticker.C:
		case <-deadline.C:
			require.FailNow(t, "no node ever awaited an answer", "state=%s", current.State)
		}
	}
}

func TestAPIBatchQuestion_AnswerContinuesExistingIncarnation(t *testing.T) {
	f := newBatchFixture(t, questionProvider())
	f.grantChildQuestionTools(t)
	token := f.token(t, "ask", []string{"read", "run"}, "ask", config.APITokenBinding{})
	stranger := f.token(t, "stranger", []string{"read", "run"}, "ask", config.APITokenBinding{})
	accepted := f.do(t, token, http.MethodPost, "/tasks", map[string]any{"prompt": "ask me something"}).accepted(t)

	_, held := f.waitAwaiting(t, token, accepted.RootID)
	require.Equal(t, "Which port?", held.Question)
	require.NotEmpty(t, held.ChildSessionID, "the held question names its child session")
	answerPath := "/batches/" + accepted.RootID + "/nodes/" + held.ID + "/answer"

	require.Equal(t, http.StatusNotFound, f.do(t, stranger, http.MethodPost, answerPath, map[string]any{"text": "9999"}).Status, "another token cannot answer")
	require.Equal(t, http.StatusBadRequest, f.do(t, token, http.MethodPost, answerPath, map[string]any{"text": " "}).Status)

	delivered := f.do(t, token, http.MethodPost, answerPath, map[string]any{"text": "8080"})
	require.Equal(t, http.StatusAccepted, delivered.Status, string(delivered.Body))
	// Without the exact-questions option the response is the original one.
	require.Equal(t, `{"node_id":"`+held.ID+`","delivered":true}`+"\n", string(delivered.Body))
	require.Empty(t, delivered.Header.Get("Deprecation"))
	require.Empty(t, delivered.Header.Get("Link"))

	done := f.waitBatchDone(t, token, accepted.RootID)
	require.Equal(t, "completed", done.State, "the same execution continued after the answer")
	leaf := apiBatchNode{}
	for _, node := range done.Nodes {
		if node.Kind == "task" {
			leaf = node
		}
	}
	require.Equal(t, held.ChildSessionID, leaf.ChildSessionID, "no second child: the answer continued the existing one")
	require.False(t, leaf.AwaitingAnswer)

	// The question is stale now: a second answer is a 409, never a new generation.
	stale := f.do(t, token, http.MethodPost, answerPath, map[string]any{"text": "again"})
	require.Equal(t, http.StatusConflict, stale.Status, string(stale.Body))
}

func TestAPIBatchAnswerWithoutAQuestionIsAConflict(t *testing.T) {
	f := newBatchFixture(t, batchTextProvider("ok"))
	token := f.token(t, "noq", []string{"read", "run"}, "ask", config.APITokenBinding{})
	accepted := f.do(t, token, http.MethodPost, "/tasks", map[string]any{"prompt": "p"}).accepted(t)
	done := f.waitBatchDone(t, token, accepted.RootID)
	var leaf apiBatchNode
	for _, node := range done.Nodes {
		if node.Kind == "task" {
			leaf = node
		}
	}
	resp := f.do(t, token, http.MethodPost, "/batches/"+accepted.RootID+"/nodes/"+leaf.ID+"/answer", map[string]any{"text": "x"})
	require.Equal(t, http.StatusConflict, resp.Status, string(resp.Body))
	require.Equal(t, http.StatusNotFound, f.do(t, token, http.MethodPost, "/batches/"+accepted.RootID+"/nodes/missing/answer", map[string]any{"text": "x"}).Status)
}

// gatedIdleProvider holds every delegated child inside the provider until the
// gate opens, then finishes it, so the node stays live while the durable
// question is seeded and read.
func gatedIdleProvider(release <-chan struct{}) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		select {
		case <-release:
		case <-time.After(60 * time.Second):
		}
		_, _ = io.WriteString(w, batchSSEText("child finished"))
	}
}

// seedExactQuestion publishes ONE durable question for the root's task leaf
// through the real BatchStore.BatchPublishQuestion, routed to the owner
// session principal with route revision 1; the ask names an assistant message
// in the child session carrying the ask tool call. It returns the leaf row.
func (f *batchFixture) seedExactQuestion(t *testing.T, owner, root string) db.BatchNode {
	t.Helper()
	return f.seedExactQuestionRouted(t, owner, root, "session", owner, false)
}

// seedExactQuestionRouted is seedExactQuestion with an explicit initial
// route principal and a keepMarker switch. The HTTP-Q-B read-only-hop case
// seeds a question routed to a principal that is NOT the owner session, so
// the owner is never the current assignee. keepMarker retains the disarmed
// (wake=0) question marker so the served exact answer can derive its depth
// from the persisted marker like the offline command, and writes the
// park_published image the answer's live fence reads.
func (f *batchFixture) seedExactQuestionRouted(t *testing.T, owner, root, principalKind, principalID string, keepMarker bool) db.BatchNode {
	t.Helper()
	ctx := t.Context()
	fac, err := f.app.BatchCLIStore()
	require.NoError(t, err)
	var leaf db.BatchNode
	deadline := time.NewTimer(40 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for leaf.NodeID == "" {
		snapshot, readErr := fac.Store.Read(ctx, owner, root)
		require.NoError(t, readErr)
		for _, node := range snapshot.Nodes {
			if node.Kind == "task" && node.ChildSessionID.Valid {
				leaf = node
			}
		}
		if leaf.NodeID != "" {
			break
		}
		select {
		case <-ticker.C:
		case <-deadline.C:
			require.FailNow(t, "the task leaf never reported a child session")
		}
	}
	child := leaf.ChildSessionID.String
	conn, err := db.Connect(ctx, f.workspace)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(conn)) })
	// Message and tool-call ids are globally unique, so the ask names one
	// derived from this root.
	callID := "call-httpqa-" + root
	parts := `[{"type":"tool_call","data":{"id":"` + callID +
		`","name":"ask_question","input":"{}","provider_executed":false,"finished":true}}]`
	_, err = db.New(conn).CreateMessage(ctx, db.CreateMessageParams{
		ID: "assistant-" + callID, SessionID: child, Role: "assistant", Parts: parts,
	})
	require.NoError(t, err)
	// The matching tool result keeps the child session free of orphaned tool
	// calls: an orphan would make the live child's next turn inject a
	// synthetic result and derail the parked execution.
	resultParts := `[{"type":"tool_result","data":{"tool_call_id":"` + callID +
		`","name":"ask_question","content":"","data":"","mime_type":"","metadata":"","is_error":false}}]`
	_, err = db.New(conn).CreateMessage(ctx, db.CreateMessageParams{
		ID: "tool-result-" + callID, SessionID: child, Role: "tool", Parts: resultParts,
	})
	require.NoError(t, err)
	ask := resume.Ask{
		RootID: root, NodeID: leaf.NodeID, OwnerSessionID: owner, Token: leaf.Token, AttemptOrdinal: 1,
		ChildSessionID: child, AssistantMessageID: "assistant-" + callID, ToolCallID: callID,
		CallPosition: 0, QuestionText: "Which port?", Options: []string{"8080", "9090"},
		RouteRevision: 1, RoutePrincipalKind: principalKind, RoutePrincipalID: principalID,
		// A current CreatedAt keeps the default 24h question TTL live; a
		// stale timestamp would expire the seeded question before any
		// answer is accepted.
		RouteReason: "httpqa exact questions", CreatedAt: time.Now().Unix(),
	}
	marker := fmt.Sprintf("[batch-question node=%s token=%d sequence=1 depth=1 child=%s]\n", leaf.NodeID, leaf.Token, child)
	require.NoError(t, fac.Store.BatchPublishQuestion(ctx, owner, leaf.NodeID, leaf.Token, marker,
		marker+"SUB-AGENT QUESTION: Which port?\nAnswer with inject_agent for this existing batch node.", ask))
	// The publish also inserts a wake-1 child_question notice for the owner
	// session. The exact-questions route reads only the durable rows, and a
	// live wake would start an unowned agent turn for the parked child's
	// owner; disarm and drop it, the engine-managed question flow never
	// existed here.
	if keepMarker {
		// The marker stays ARMED (wake=1): the exact answer's fresh accept
		// disarms exactly one armed header match. The engine's park lane
		// writes the park_published delta at publish; the seeded question
		// has no engine park record, so write the image the served answer's
		// live fence reads.
		_, err = conn.ExecContext(ctx,
			`INSERT INTO batch_park_images (root_id, node_id, owner_session_id, logical_token, question_seq, kind, phase, question_token, charged, quiesced, projection_sequence, created_at)
VALUES (?, ?, ?, ?, 1, 'park_published', 'waiting_for_answer', ?, 1, 0, 1, 1)`,
			root, leaf.NodeID, owner, leaf.Token, leaf.Token)
		require.NoError(t, err)
		return leaf
	}
	_, err = conn.ExecContext(ctx,
		`UPDATE session_notices SET wake=0 WHERE owner=? AND kind='child_question'`, owner)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx,
		`DELETE FROM session_notices WHERE owner=? AND kind='child_question'`, owner)
	require.NoError(t, err)
	return leaf
}

// openAPIDocument fetches and decodes the listener's OpenAPI document.
func (f *batchFixture) openAPIDocument(t *testing.T, name string) map[string]any {
	t.Helper()
	token := f.token(t, name, []string{"read"}, "ask", config.APITokenBinding{})
	var document map[string]any
	require.NoError(t, json.Unmarshal(f.do(t, token, http.MethodGet, "/openapi.json", nil).Body, &document))
	return document
}

// TestAPIBatchExactQuestionsDormantByDefault: without the opt-in the routes do
// not exist. The OpenAPI document is static and lists them either way.
func TestAPIBatchExactQuestionsDormantByDefault(t *testing.T) {
	// The fixture isolates global config via t.Setenv, which refuses an
	// already-parallel test, so this listener test is not parallel.
	f := newBatchFixture(t, batchTextProvider("ok"))
	token := f.token(t, "q-off", []string{"read", "run"}, "ask", config.APITokenBinding{})
	accepted := f.do(t, token, http.MethodPost, "/tasks", map[string]any{"prompt": "p"}).accepted(t)
	require.Equal(t, http.StatusNotFound, f.do(t, token, http.MethodGet, "/batches/"+accepted.RootID+"/questions", nil).Status)
	// The exact answer route is dormant too: with the option off it does not
	// exist even for the owning token.
	require.Equal(t, http.StatusNotFound, f.do(t, token, http.MethodPost,
		"/batches/"+accepted.RootID+"/nodes/any/answer-exact",
		map[string]any{"token": "1", "sequence": "1", "route_revision": "1", "text": "x"}).Status)
	// The delivery-status read and the wait query are dormant with the route.
	require.Equal(t, http.StatusNotFound, f.do(t, token, http.MethodGet,
		"/batches/"+accepted.RootID+"/nodes/any/answer-exact/deadbeef", nil).Status)
	require.Equal(t, http.StatusNotFound, f.do(t, token, http.MethodPost,
		"/batches/"+accepted.RootID+"/nodes/any/answer-exact?wait=5",
		map[string]any{"token": "1", "sequence": "1", "route_revision": "1", "text": "x"}).Status)

	paths, ok := f.openAPIDocument(t, "q-openapi")["paths"].(map[string]any)
	require.True(t, ok, "the OpenAPI document has a paths object")
	require.Contains(t, paths, "/batches/{root}/questions")
	require.Contains(t, paths, "/batches/{root}/nodes/{node}/answer-exact")
	require.Contains(t, paths, "/batches/{root}/nodes/{node}/answer-exact/{ref}")
}

// The wired table with exact questions is longer than the placeholder one; the
// listener must not lose read routes to that.
func TestAPIExactQuestionsKeepReadRoutes(t *testing.T) {
	f := newBatchFixtureWith(t, batchTextProvider("ok"), nil, appPkg.WithBatchExactQuestions())
	token := f.token(t, "q-reads", []string{"read", "run"}, "ask", config.APITokenBinding{})
	require.Equal(t, http.StatusOK, f.do(t, token, http.MethodGet, "/models", nil).Status)
	created := f.do(t, token, http.MethodPost, "/sessions", map[string]any{"title": "reads"})
	require.Equal(t, http.StatusCreated, created.Status, string(created.Body))
	var session struct {
		ID string `json:"id"`
	}
	require.NoError(t, json.Unmarshal(created.Body, &session))
	for _, path := range []string{"/sessions/" + session.ID, "/sessions/" + session.ID + "/messages"} {
		resp := f.do(t, token, http.MethodGet, path, nil)
		require.Equal(t, http.StatusOK, resp.Status, path+": "+string(resp.Body))
	}
}

// TestAPIBatchExactQuestionsRoute drives the opt-in exact-questions route on
// the production listener with a real served task and a real seeded question.
func TestAPIBatchExactQuestionsRoute(t *testing.T) {
	// Not parallel for the same t.Setenv reason as the dormant-by-default test.
	release := make(chan struct{})
	f := newBatchFixtureWith(t, gatedIdleProvider(release), nil, appPkg.WithBatchExactQuestions())
	owner := f.token(t, "q-owner", []string{"read", "run"}, "ask", config.APITokenBinding{})
	stranger := f.token(t, "q-stranger", []string{"read", "run"}, "ask", config.APITokenBinding{})
	batchOnly := f.token(t, "q-batchonly", []string{"read", "run"}, "ask",
		config.APITokenBinding{Kind: "batch", Batch: &config.APITokenBatchBinding{}})
	accepted := f.do(t, owner, http.MethodPost, "/tasks", map[string]any{"prompt": "work behind the gate"}).accepted(t)
	ownerSession := serviceSessionID(token2ID(t, f, owner))
	// The seeded question must attach to a LIVE node incarnation, so it is
	// published while the child is parked inside the provider behind the
	// release gate.
	leaf := f.seedExactQuestion(t, ownerSession, accepted.RootID)
	path := "/batches/" + accepted.RootID + "/questions"

	resp := f.do(t, owner, http.MethodGet, path, nil)
	require.Equal(t, http.StatusOK, resp.Status, string(resp.Body))
	var document struct {
		RootID    string           `json:"root_id"`
		Questions []map[string]any `json:"questions"`
		Truncated bool             `json:"truncated"`
	}
	require.NoError(t, json.Unmarshal(resp.Body, &document))
	require.Equal(t, accepted.RootID, document.RootID)
	require.False(t, document.Truncated)
	require.Len(t, document.Questions, 1)
	item := document.Questions[0]
	require.Equal(t, accepted.RootID, item["root_id"])
	require.Equal(t, leaf.NodeID, item["node_id"])
	require.Equal(t, "1", item["token"])
	require.Equal(t, "1", item["sequence"])
	require.Equal(t, "1", item["route_revision"])
	require.Equal(t, "question", item["kind"])
	require.Equal(t, "Which port?", item["question_text"])
	require.Equal(t, []any{"8080", "9090"}, item["options"])
	require.Equal(t, "waiting_for_answer", item["phase"])
	require.Equal(t, true, item["actionable"])
	require.Equal(t, false, item["read_only"])

	require.Equal(t, http.StatusNotFound, f.do(t, stranger, http.MethodGet, path, nil).Status, "another token cannot see the root")
	// A batch-only token may use the route; a foreign root is still a 404.
	require.Equal(t, http.StatusNotFound, f.do(t, batchOnly, http.MethodGet, path, nil).Status)

	// An owner token whose ONLY scope is read still reads its own root. The
	// token cannot submit over HTTP (that needs the run scope), so its root
	// goes through the production intake with the same explicit principal.
	readOnly := f.token(t, "q-readonly", []string{"read"}, "ask", config.APITokenBinding{})
	roSession := serviceSessionID(token2ID(t, f, readOnly))
	const roSpec = `{"mode":"parallel","items":[{"tool":"agent","input":{"prompt":"ro gate"}}]}`
	roNormalized, err := agent.ParseBatchExternalSpecJSONWithAgentDepthAndLogic([]byte(roSpec), 2)
	require.NoError(t, err)
	roRoot, err := f.service.SubmitWithPrincipalForTest(t.Context(),
		Principal{TokenID: token2ID(t, f, readOnly), Scopes: []string{"read"}, Permission: "ask"},
		roNormalized, "k-ro-httpqa", roSpec)
	require.NoError(t, err)
	require.NotEmpty(t, roRoot)
	f.seedExactQuestion(t, roSession, roRoot)
	roResp := f.do(t, readOnly, http.MethodGet, "/batches/"+roRoot+"/questions", nil)
	require.Equal(t, http.StatusOK, roResp.Status, string(roResp.Body))

	// The production client decodes the same values, and a foreign root is an
	// ordinary not-found APIError (exit code 4).
	client := f.apiClient(t, owner)
	questions, err := client.ListBatchQuestions(clientContext(t), accepted.RootID)
	require.NoError(t, err)
	require.Equal(t, accepted.RootID, questions.RootID)
	require.False(t, questions.Truncated)
	require.Len(t, questions.Questions, 1)
	decoded := questions.Questions[0]
	require.Equal(t, leaf.NodeID, decoded.NodeID)
	require.Equal(t, "1", decoded.Token)
	require.Equal(t, "1", decoded.Sequence)
	require.Equal(t, "1", decoded.RouteRevision)
	require.Equal(t, "Which port?", decoded.QuestionText)
	require.Equal(t, []string{"8080", "9090"}, decoded.Options)
	require.True(t, decoded.Actionable)
	require.False(t, decoded.ReadOnly)
	strangerClient := f.apiClient(t, stranger)
	_, err = strangerClient.ListBatchQuestions(clientContext(t), accepted.RootID)
	require.True(t, apiclient.IsNotFound(err), "a foreign root is an ordinary APIError: %v", err)
	require.Equal(t, apiclient.ExitCodeNotFound, apiclient.ExitCodeFor(err))

	// A corrupted seeded row is a 503, never an empty list.
	ctx := t.Context()
	conn, err := db.Connect(ctx, f.workspace)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(conn)) })
	_, err = conn.ExecContext(ctx,
		`UPDATE batch_questions SET options_json='{broken' WHERE root_id=? AND node_id=?`,
		accepted.RootID, leaf.NodeID)
	require.NoError(t, err)
	require.Equal(t, http.StatusServiceUnavailable, f.do(t, owner, http.MethodGet, path, nil).Status, "a store read fault is a 503, never an empty list")

	// Remove the seeded questions again while both children are still parked:
	// the seeded durable rows have no engine park record, so the runner's
	// completion commit must never observe them. This restores the store the
	// engine submitted, and the shutdown drain stays clean.
	_, err = conn.ExecContext(ctx,
		`DELETE FROM batch_questions WHERE root_id IN (?, ?)`, accepted.RootID, roRoot)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx,
		`DELETE FROM batch_question_routes WHERE root_id IN (?, ?)`, accepted.RootID, roRoot)
	require.NoError(t, err)

	// Open the release gate and let both children finish while the App is
	// still fully alive, so the shutdown drain has nothing left to force.
	close(release)
	f.waitBatchDone(t, owner, accepted.RootID)
	f.waitBatchDone(t, readOnly, roRoot)
}

// exactAnswerReceipt is the wire receipt of the answer-exact route.
type exactAnswerReceipt struct {
	Accepted         bool   `json:"accepted"`
	Delivered        bool   `json:"delivered"`
	Replayed         bool   `json:"replayed"`
	AcceptedAt       int64  `json:"accepted_at"`
	AcceptedRevision int64  `json:"accepted_revision"`
	ConsumedRevision int64  `json:"consumed_revision"`
	Ref              string `json:"ref"`
}

func decodeExactReceipt(t *testing.T, resp batchResponse, status int) exactAnswerReceipt {
	t.Helper()
	require.Equal(t, status, resp.Status, string(resp.Body))
	var receipt exactAnswerReceipt
	require.NoError(t, json.Unmarshal(resp.Body, &receipt))
	return receipt
}

// TestAPIBatchAnswerExactRoute drives the opt-in answer-exact route on the
// production listener with a real served task parked behind the provider
// gate and a real seeded question, plus the App-level typed refusals against
// the same real store.
func TestAPIBatchAnswerExactRoute(t *testing.T) {
	// Not parallel for the same t.Setenv reason as the dormant-by-default test.
	release := make(chan struct{})
	f := newBatchFixtureWith(t, gatedIdleProvider(release), nil, appPkg.WithBatchExactQuestions())
	owner := f.token(t, "a-owner", []string{"read", "run"}, "ask", config.APITokenBinding{})
	stranger := f.token(t, "a-stranger", []string{"read", "run"}, "ask", config.APITokenBinding{})
	batchOnly := f.token(t, "a-batchonly", []string{"read", "run"}, "ask",
		config.APITokenBinding{Kind: "batch", Batch: &config.APITokenBatchBinding{}})
	accepted := f.do(t, owner, http.MethodPost, "/tasks", map[string]any{"prompt": "work behind the gate"}).accepted(t)
	acceptedB := f.do(t, owner, http.MethodPost, "/tasks", map[string]any{"prompt": "second gate"}).accepted(t)
	ownerSession := serviceSessionID(token2ID(t, f, owner))
	leaf := f.seedExactQuestionRouted(t, ownerSession, accepted.RootID, "session", ownerSession, true)
	// Root B's question is routed to a token principal, so the owner session
	// is never the current assignee: the read-only-hop refusal.
	leafB := f.seedExactQuestionRouted(t, ownerSession, acceptedB.RootID, "token", "tok-httpqb", true)
	path := "/batches/" + accepted.RootID + "/nodes/" + leaf.NodeID + "/answer-exact"
	identity := func(token int64, revision string, text string) map[string]any {
		return map[string]any{"token": strconv.FormatInt(token, 10), "sequence": "1", "route_revision": revision, "text": text}
	}

	// The static OpenAPI document declares the exact route and its 428.
	paths := f.openAPIDocument(t, "a-openapi")["paths"].(map[string]any)
	declared := paths["/batches/{root}/nodes/{node}/answer-exact"].(map[string]any)["post"].(map[string]any)
	require.Contains(t, declared["responses"], "428")
	require.Equal(t, true, paths["/batches/{root}/nodes/{node}/answer"].(map[string]any)["post"].(map[string]any)["deprecated"])

	// Text without the exact identity is 428; a batch-only token is confined
	// to its own roots; foreign/unknown is 404; a stale revision is 409; a body
	// carrying a request-chosen owner field is a 400, never an answer.
	require.Equal(t, http.StatusPreconditionRequired, f.do(t, owner, http.MethodPost, path, map[string]any{"text": "8080"}).Status)
	require.Equal(t, http.StatusNotFound, f.do(t, batchOnly, http.MethodPost, path, identity(leaf.Token, "1", "8080")).Status)
	require.Equal(t, http.StatusNotFound, f.do(t, owner, http.MethodPost, "/batches/"+accepted.RootID+"/nodes/missing/answer-exact", identity(leaf.Token, "1", "8080")).Status)
	require.Equal(t, http.StatusNotFound, f.do(t, stranger, http.MethodPost, path, identity(leaf.Token, "1", "8080")).Status)
	require.Equal(t, http.StatusConflict, f.do(t, owner, http.MethodPost, path, identity(leaf.Token, "999", "8080")).Status, string(f.do(t, owner, http.MethodPost, path, identity(leaf.Token, "999", "8080")).Body))
	require.Equal(t, http.StatusBadRequest, f.do(t, owner, http.MethodPost, path, map[string]any{
		"token": "1", "sequence": "1", "route_revision": "1", "text": "8080", "owner": ownerSession,
	}).Status)
	// A body over the existing cap is 413, never parsed.
	require.Equal(t, http.StatusRequestEntityTooLarge,
		f.do(t, owner, http.MethodPost, path, `{"token":"1","sequence":"1","route_revision":"1","text":"`+strings.Repeat("x", 604200)+`"}`).Status)

	// First accept: 202, delivered is NEVER claimed, phase becomes answered.
	first := decodeExactReceipt(t, f.do(t, owner, http.MethodPost, path, identity(leaf.Token, "1", "8080")), http.StatusAccepted)
	require.True(t, first.Accepted)
	require.False(t, first.Delivered, "the route never claims delivery")
	require.False(t, first.Replayed)
	require.Greater(t, first.AcceptedAt, int64(0))
	require.Greater(t, first.AcceptedRevision, int64(0))
	questions, err := f.apiClient(t, owner).ListBatchQuestions(clientContext(t), accepted.RootID)
	require.NoError(t, err)
	require.Len(t, questions.Questions, 1)
	require.Equal(t, "answered", questions.Questions[0].Phase, "the phase became answered")

	// The App-level receipt replays identically.
	receipt, err := f.app.BatchOwnerAnswerExact(t.Context(), ownerSession, accepted.RootID, leaf.NodeID, leaf.Token, 1, 1, "8080")
	require.NoError(t, err)
	require.True(t, receipt.Replayed)
	require.Equal(t, first.AcceptedAt, receipt.AcceptedAt)
	require.Equal(t, first.AcceptedRevision, receipt.AcceptedRevision)
	// Different bytes for the same reference are a typed conflict.
	_, err = f.app.BatchOwnerAnswerExact(t.Context(), ownerSession, accepted.RootID, leaf.NodeID, leaf.Token, 1, 1, "9090")
	require.ErrorIs(t, err, resume.ErrConflict, "different bytes must be a typed conflict")
	// ... and over HTTP the same refusal is a 409, not a store fault.
	require.Equal(t, http.StatusConflict, f.do(t, owner, http.MethodPost, path, identity(leaf.Token, "1", "9090")).Status,
		"different bytes for the same reference over HTTP are a 409")

	// Identical retry over HTTP: 200 replayed.
	replay := decodeExactReceipt(t, f.do(t, owner, http.MethodPost, path, identity(leaf.Token, "1", "8080")), http.StatusOK)
	require.True(t, replay.Replayed)
	require.False(t, replay.Delivered)
	// The production client simulating a dropped first response replays too.
	clientReceipt, err := f.apiClient(t, owner).AnswerBatchQuestionExact(clientContext(t),
		accepted.RootID, leaf.NodeID, apiclient.BatchAnswerExactRef{Token: "1", Sequence: "1", RouteRevision: "1"}, "8080")
	require.NoError(t, err)
	require.True(t, clientReceipt.Replayed)
	require.False(t, clientReceipt.Delivered)
	require.Equal(t, first.AcceptedRevision, clientReceipt.AcceptedRevision)

	// The read-only hop: root B's question is routed away from the owner
	// session, so the served answer is 403 and the App refuses typed.
	pathB := "/batches/" + acceptedB.RootID + "/nodes/" + leafB.NodeID + "/answer-exact"
	require.Equal(t, http.StatusForbidden, f.do(t, owner, http.MethodPost, pathB, identity(leafB.Token, "1", "8080")).Status)
	_, err = f.app.BatchOwnerAnswerExact(t.Context(), ownerSession, acceptedB.RootID, leafB.NodeID, leafB.Token, 1, 1, "8080")
	require.ErrorIs(t, err, resume.ErrNotOriginalActor, "a reached non-assignee principal is refused typed")

	// A second sequence of the same node is a typed stale question.
	_, err = f.app.BatchOwnerAnswerExact(t.Context(), ownerSession, accepted.RootID, leaf.NodeID, leaf.Token, 2, 1, "8080")
	require.ErrorIs(t, err, sessionbatch.ErrBatchChildAnswerStaleQuestion)
	// Malformed identity is a typed validation refusal.
	_, err = f.app.BatchOwnerAnswerExact(t.Context(), ownerSession, accepted.RootID, leaf.NodeID, 0, 1, 1, "8080")
	require.ErrorIs(t, err, resume.ErrValidation)
	// Unknown and foreign roots are the same typed unknown, never a receipt.
	_, err = f.app.BatchOwnerAnswerExact(t.Context(), ownerSession, "no-such-root", "no-such-root", 1, 1, 1, "8080")
	require.ErrorIs(t, err, resume.ErrUnknownQuestion)
	strangerSession := serviceSessionID(token2ID(t, f, stranger))
	_, err = f.app.BatchOwnerAnswerExact(t.Context(), strangerSession, accepted.RootID, leaf.NodeID, leaf.Token, 1, 1, "8080")
	require.ErrorIs(t, err, resume.ErrUnknownQuestion, "a foreign owner learns nothing")

	// Not live: drop the accepted answer row on a second connection so the
	// question is answered but no answer exists; a fresh accept is 409 and
	// the App refusal is typed ErrNotWaiting.
	ctx := t.Context()
	conn, err := db.Connect(ctx, f.workspace)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(conn)) })
	_, err = conn.ExecContext(ctx,
		`DELETE FROM batch_answers WHERE root_id=? AND node_id=? AND logical_token=? AND question_seq=?`,
		accepted.RootID, leaf.NodeID, leaf.Token, 1)
	require.NoError(t, err)
	require.Equal(t, http.StatusConflict, f.do(t, owner, http.MethodPost, path, identity(leaf.Token, "1", "8080")).Status)
	_, err = f.app.BatchOwnerAnswerExact(t.Context(), ownerSession, accepted.RootID, leaf.NodeID, leaf.Token, 1, 1, "8080")
	require.ErrorIs(t, err, resume.ErrNotWaiting, "an answered question is not live")

	// Corrupt the persisted marker on the same second connection: the answer
	// is a 503, never a 200 or 202.
	_, err = conn.ExecContext(ctx,
		`UPDATE session_notices SET text='{broken' WHERE owner=? AND kind='child_question' AND root_ref IS NULL`,
		ownerSession)
	if err != nil {
		_, err = conn.ExecContext(ctx,
			`UPDATE session_notices SET text='{broken' WHERE owner=? AND kind='child_question'`, ownerSession)
	}
	require.NoError(t, err)
	resp := f.do(t, owner, http.MethodPost, path, identity(leaf.Token, "1", "8080"))
	require.Equal(t, http.StatusServiceUnavailable, resp.Status, "a store fault is a 503, never a receipt: %s", string(resp.Body))
	_, err = f.app.BatchOwnerAnswerExact(t.Context(), ownerSession, accepted.RootID, leaf.NodeID, leaf.Token, 1, 1, "8080")
	require.Error(t, err)
	require.NotErrorIs(t, err, resume.ErrConflict)

	// Remove the seeded questions again while both children are still parked;
	// the seeded rows have no engine park record, so the runner's completion
	// commit must never observe them.
	_, err = conn.ExecContext(ctx,
		`DELETE FROM batch_questions WHERE root_id IN (?, ?)`, accepted.RootID, acceptedB.RootID)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx,
		`DELETE FROM batch_question_routes WHERE root_id IN (?, ?)`, accepted.RootID, acceptedB.RootID)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx,
		`DELETE FROM session_notices WHERE owner=? AND kind='child_question'`, ownerSession)
	require.NoError(t, err)

	// Open the release gate and let both children finish while the App is
	// still fully alive.
	close(release)
	f.waitBatchDone(t, owner, accepted.RootID)
	f.waitBatchDone(t, owner, acceptedB.RootID)
}

// TestAPIBatchAnswerExactRefAndDeliveryStatus drives the accept ref and the
// status read: accepted before the consumption receipt exists, delivered only
// after it; a consumed replay is delivered with replayed; foreign, unknown and
// missing-root refs are the same 404; the node view carries the exact trio.
func TestAPIBatchAnswerExactRefAndDeliveryStatus(t *testing.T) {
	release := make(chan struct{})
	f := newBatchFixtureWith(t, gatedIdleProvider(release), nil, appPkg.WithBatchExactQuestions())
	owner := f.token(t, "s-owner", []string{"read", "run"}, "ask", config.APITokenBinding{})
	stranger := f.token(t, "s-stranger", []string{"read", "run"}, "ask", config.APITokenBinding{})
	accepted := f.do(t, owner, http.MethodPost, "/tasks", map[string]any{"prompt": "gate"}).accepted(t)
	ownerSession := serviceSessionID(token2ID(t, f, owner))
	leaf := f.seedExactQuestionRouted(t, ownerSession, accepted.RootID, "session", ownerSession, true)
	defer func() {
		f.dropSeededQuestion(t, context.Background(), ownerSession, accepted.RootID)
		close(release)
		f.waitBatchDone(t, owner, accepted.RootID)
	}()
	path := "/batches/" + accepted.RootID + "/nodes/" + leaf.NodeID + "/answer-exact"
	body := exactAnswerBody(leaf.Token, 1, 1, "8080")

	// The REST node view carries the exact identity trio and actionable.
	nodeResp := f.do(t, owner, http.MethodGet, "/batches/"+accepted.RootID+"/nodes/"+leaf.NodeID, nil)
	require.Equal(t, http.StatusOK, nodeResp.Status, string(nodeResp.Body))
	var node struct {
		AwaitingAnswer bool   `json:"awaiting_answer"`
		Token          string `json:"token"`
		Sequence       string `json:"sequence"`
		RouteRevision  string `json:"route_revision"`
		Actionable     bool   `json:"actionable"`
	}
	require.NoError(t, json.Unmarshal(nodeResp.Body, &node))
	require.True(t, node.AwaitingAnswer)
	require.Equal(t, "1", node.Token)
	require.Equal(t, "1", node.Sequence)
	require.Equal(t, "1", node.RouteRevision)
	require.True(t, node.Actionable)

	first := decodeExactReceipt(t, f.do(t, owner, http.MethodPost, path, body), http.StatusAccepted)
	require.Len(t, first.Ref, 32, "the accept response carries the deterministic ref")
	require.False(t, first.Delivered)
	statusPath := path + "/" + first.Ref
	var status struct {
		State            string `json:"state"`
		Delivered        bool   `json:"delivered"`
		ConsumedRevision int64  `json:"consumed_revision"`
	}
	decodeStatus := func(resp batchResponse) {
		t.Helper()
		require.Equal(t, http.StatusOK, resp.Status, string(resp.Body))
		require.NoError(t, json.Unmarshal(resp.Body, &status))
	}
	decodeStatus(f.do(t, owner, http.MethodGet, statusPath, nil))
	require.Equal(t, "accepted", status.State)
	require.False(t, status.Delivered)

	replay := decodeExactReceipt(t, f.do(t, owner, http.MethodPost, path, body), http.StatusOK)
	require.True(t, replay.Replayed)
	require.False(t, replay.Delivered, "a replay without a consumption receipt is not delivered")
	require.Equal(t, first.Ref, replay.Ref)

	f.consumeExactAnswer(t, ownerSession, accepted.RootID, leaf.NodeID, leaf.ChildSessionID.String, leaf.Token)
	decodeStatus(f.do(t, owner, http.MethodGet, statusPath, nil))
	require.Equal(t, "delivered", status.State)
	require.True(t, status.Delivered)
	require.Greater(t, status.ConsumedRevision, int64(0))
	consumedReplay := decodeExactReceipt(t, f.do(t, owner, http.MethodPost, path, body), http.StatusOK)
	require.True(t, consumedReplay.Replayed)
	require.True(t, consumedReplay.Delivered)
	require.Equal(t, first.Ref, consumedReplay.Ref)

	// The production client round trips the accept ref and the status read.
	client := f.apiClient(t, owner)
	gotStatus, err := client.GetBatchAnswerExact(clientContext(t), accepted.RootID, leaf.NodeID, first.Ref)
	require.NoError(t, err)
	require.Equal(t, "delivered", gotStatus.State)
	require.True(t, gotStatus.Delivered)
	gotReceipt, err := client.AnswerBatchQuestionExact(clientContext(t), accepted.RootID, leaf.NodeID,
		apiclient.BatchAnswerExactRef{Token: "1", Sequence: "1", RouteRevision: "1"}, "8080")
	require.NoError(t, err)
	require.True(t, gotReceipt.Replayed)
	require.True(t, gotReceipt.Delivered)
	require.Equal(t, first.Ref, gotReceipt.Ref)

	// A foreign token, an unknown ref and a missing root are the same 404.
	foreign := f.do(t, stranger, http.MethodGet, statusPath, nil)
	unknown := f.do(t, owner, http.MethodGet, path+"/00000000000000000000000000000000", nil)
	missing := f.do(t, owner, http.MethodGet, "/batches/no-such-root/nodes/no-such-node/answer-exact/"+first.Ref, nil)
	require.Equal(t, http.StatusNotFound, foreign.Status)
	require.Equal(t, missing.Status, foreign.Status)
	require.Equal(t, missing.Body, foreign.Body)
	require.Equal(t, missing.Body, unknown.Body)
	_, err = f.apiClient(t, stranger).GetBatchAnswerExact(clientContext(t), accepted.RootID, leaf.NodeID, first.Ref)
	require.True(t, apiclient.IsNotFound(err), "%v", err)
}

// TestAPIBatchParkedQuestion_AnswerResumesAndReportsDelivered runs the served
// park path end to end: the question is stored, the exact answer continues the
// same child in this process and delivery is reported.
func TestAPIBatchParkedQuestion_AnswerResumesAndReportsDelivered(t *testing.T) {
	// Not parallel: the fixture uses t.Setenv.
	var (
		mu       sync.Mutex
		children [][]byte
	)
	inner := questionProvider()
	provider := func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if bytes.Contains(body, []byte("an agent for Rush")) {
			mu.Lock()
			children = append(children, body)
			mu.Unlock()
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		inner(w, r)
	}
	f := newBatchFixtureWith(t, provider, nil,
		appPkg.WithBatchExactQuestions(), appPkg.WithBatchParkResume(appbatch.ServedParkResume()))
	f.grantChildQuestionTools(t)
	token := f.token(t, "park", []string{"read", "run"}, "ask", config.APITokenBinding{})
	accepted := f.do(t, token, http.MethodPost, "/tasks", map[string]any{"prompt": "ask me something"}).accepted(t)
	root := accepted.RootID
	f.stopOnCleanup(t, token, root)

	client := f.apiClient(t, token)
	question := f.waitListed(t, client, root)
	require.True(t, question.Actionable)
	require.Equal(t, "waiting_for_answer", question.Phase)
	var childSession string
	for _, node := range f.do(t, token, http.MethodGet, "/batches/"+root, nil).batch(t).Nodes {
		if node.ID == question.NodeID {
			childSession = node.ChildSessionID
		}
	}
	require.NotEmpty(t, childSession)

	path := "/batches/" + root + "/nodes/" + question.NodeID + "/answer-exact"
	answer := func(text string) map[string]any {
		return map[string]any{"token": question.Token, "sequence": question.Sequence, "route_revision": question.RouteRevision, "text": text}
	}
	// A listed question is answerable: one attempt, no retry on 409.
	response := f.do(t, token, http.MethodPost, path+"?wait=15", answer("8080"))
	receipt := decodeExactReceipt(t, response, http.StatusOK)
	require.True(t, receipt.Delivered)
	require.Greater(t, receipt.ConsumedRevision, int64(0))

	done := f.waitBatchDone(t, token, root)
	require.Equal(t, "completed", done.State)
	var leaf apiBatchNode
	for _, node := range done.Nodes {
		if node.ID == question.NodeID {
			leaf = node
		}
	}
	require.Equal(t, childSession, leaf.ChildSessionID, "the same child continued")
	require.NotNil(t, leaf.Output)
	require.Contains(t, *leaf.Output, "child finished: 8080")

	status, err := client.GetBatchAnswerExact(clientContext(t), root, question.NodeID, receipt.Ref)
	require.NoError(t, err)
	require.Equal(t, "delivered", status.State)
	listed, err := client.ListBatchQuestions(clientContext(t), root)
	require.NoError(t, err)
	require.Len(t, listed.Questions, 1)
	require.Equal(t, "consumed", listed.Questions[0].Phase)

	mu.Lock()
	requests := slices.Clone(children)
	mu.Unlock()
	require.Len(t, requests, 2, "one ask and one continuation")
	var resumed struct {
		Messages []struct {
			Role       string `json:"role"`
			Content    any    `json:"content"`
			ToolCallID string `json:"tool_call_id"`
		} `json:"messages"`
	}
	require.NoError(t, json.Unmarshal(requests[1], &resumed))
	var results []string
	for _, message := range resumed.Messages {
		if message.Role == "tool" {
			content, _ := message.Content.(string)
			results = append(results, message.ToolCallID+"="+content)
		}
	}
	require.Equal(t, []string{"call-ask=8080"}, results)

	replay := decodeExactReceipt(t, f.do(t, token, http.MethodPost, path, answer("8080")), http.StatusOK)
	require.True(t, replay.Replayed)
	require.Equal(t, http.StatusConflict, f.do(t, token, http.MethodPost, path, answer("9090")).Status)
}

// A question outlives the step limit the server filled in and the step still
// completes; an author's timeout_seconds keeps running while parked.
func TestAPIBatchParkedQuestionOutlivesTheServerStepLimit(t *testing.T) {
	// Not parallel: the fixture uses t.Setenv.
	const limit = 15 * time.Second // Both steps must ask within it on a slow runner.
	f := newBatchFixtureWith(t, questionProvider(), nil,
		appPkg.WithBatchExactQuestions(), appPkg.WithBatchParkResume(appbatch.ServedParkResume()))
	f.service.ItemTimeout = limit
	f.grantChildQuestionTools(t)
	token := f.token(t, "limit", []string{"read", "run"}, "ask", config.APITokenBinding{})
	client := f.apiClient(t, token)
	served := f.do(t, token, http.MethodPost, "/tasks", map[string]any{"prompt": "ask me something"}).accepted(t).RootID
	f.stopOnCleanup(t, token, served)
	declared := f.do(t, token, http.MethodPost, "/tasks",
		map[string]any{"prompt": "ask me too", "timeout_seconds": int(limit / time.Second)}).accepted(t).RootID
	f.stopOnCleanup(t, token, declared)

	question := f.waitListed(t, client, served)
	require.Greater(t, question.Deadline, time.Now().Add(23*time.Hour).Unix(), "the question has its own deadline")
	require.LessOrEqual(t, f.waitListed(t, client, declared).Deadline, time.Now().Add(limit+time.Second).Unix())

	// Both steps started before their questions were listed, so this outlives both limits.
	<-time.After(limit + time.Second)

	response := f.do(t, token, http.MethodPost, "/batches/"+served+"/nodes/"+question.NodeID+"/answer-exact?wait=15",
		map[string]any{"token": question.Token, "sequence": question.Sequence, "route_revision": question.RouteRevision, "text": "8080"})
	require.True(t, decodeExactReceipt(t, response, http.StatusOK).Delivered)
	leafOf := func(root string) apiBatchNode {
		for _, node := range f.waitBatchDone(t, token, root).Nodes {
			if node.Kind == "task" {
				return node
			}
		}
		require.FailNow(t, "no task node", root)
		return apiBatchNode{}
	}
	completed := leafOf(served)
	require.Equal(t, "completed", completed.State, completed.Cause)
	require.NotNil(t, completed.Output)
	require.Contains(t, *completed.Output, "child finished: 8080")
	require.Equal(t, "timed_out", leafOf(declared).State)
}
