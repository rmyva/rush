package server

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent"
	appPkg "github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/serve/client/apiclient"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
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
		RouteRevision: 1, RoutePrincipalKind: "session", RoutePrincipalID: owner,
		RouteReason: "httpqa exact questions", CreatedAt: 1,
	}
	marker := fmt.Sprintf("[batch-question node=%s token=%d sequence=1 depth=1 child=%s]\n", leaf.NodeID, leaf.Token, child)
	require.NoError(t, fac.Store.BatchPublishQuestion(ctx, owner, leaf.NodeID, leaf.Token, marker,
		marker+"SUB-AGENT QUESTION: Which port?\nAnswer with inject_agent for this existing batch node.", ask))
	// The publish also inserts a wake-1 child_question notice for the owner
	// session. The exact-questions route reads only the durable rows, and a
	// live wake would start an unowned agent turn for the parked child's
	// owner; disarm and drop it, the engine-managed question flow never
	// existed here.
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

// stripVersion removes the volatile version member of the document.
func stripVersion(document map[string]any) {
	if info, ok := document["info"].(map[string]any); ok {
		delete(info, "version")
	}
	delete(document, "version")
}

// TestAPIBatchExactQuestionsDormantByDefault: without the opt-in the route
// does not exist and the OpenAPI document is the default fixture's, apart
// from the version.
func TestAPIBatchExactQuestionsDormantByDefault(t *testing.T) {
	// The fixture isolates global config via t.Setenv, which refuses an
	// already-parallel test, so this listener test is not parallel.
	f := newBatchFixture(t, batchTextProvider("ok"))
	token := f.token(t, "q-off", []string{"read", "run"}, "ask", config.APITokenBinding{})
	accepted := f.do(t, token, http.MethodPost, "/tasks", map[string]any{"prompt": "p"}).accepted(t)
	require.Equal(t, http.StatusNotFound, f.do(t, token, http.MethodGet, "/batches/"+accepted.RootID+"/questions", nil).Status)

	defaultDoc := f.openAPIDocument(t, "q-openapi-a")
	// The MCP application owner is process-wide: release this App before the
	// second fixture's App tries to acquire it.
	f.app.Shutdown()
	other := newBatchFixture(t, batchTextProvider("ok"))
	otherDoc := other.openAPIDocument(t, "q-openapi-b")
	stripVersion(defaultDoc)
	stripVersion(otherDoc)
	require.Equal(t, defaultDoc, otherDoc, "the document is the default fixture's apart from the version")
	paths, ok := defaultDoc["paths"].(map[string]any)
	require.True(t, ok, "the OpenAPI document has a paths object")
	require.NotEmpty(t, paths)
	require.NotContains(t, paths, "/batches/{root}/questions")
	encoded, err := json.Marshal(defaultDoc)
	require.NoError(t, err)
	require.NotContains(t, string(encoded), "listBatchQuestions")
}

// TestAPIBatchExactQuestionsRoute drives the opt-in exact-questions route on
// the production listener with a real served task and a real seeded question.
func TestAPIBatchExactQuestionsRoute(t *testing.T) {
	// Not parallel for the same t.Setenv reason as the dormant-by-default test.
	release := make(chan struct{})
	f := newBatchFixtureWith(t, gatedIdleProvider(release), nil, appPkg.WithBatchExactQuestions())
	owner := f.token(t, "q-owner", []string{"read", "run"}, "ask", config.APITokenBinding{})
	stranger := f.token(t, "q-stranger", []string{"read", "run"}, "ask", config.APITokenBinding{})
	// A token with no scope at all cannot exist (the store requires at least
	// one scope, and every scope implies read), so the forbidden case is a
	// batch-only credential: the new route is not in the batch-only
	// allowlist, so the middleware refuses it 403.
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
	require.Equal(t, http.StatusForbidden, f.do(t, batchOnly, http.MethodGet, path, nil).Status)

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
