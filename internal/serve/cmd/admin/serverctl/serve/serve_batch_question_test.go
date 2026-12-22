package serve_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/serve/client/apiclient"
	"github.com/stretchr/testify/require"
)

// parkedModel answers the delegated agents of one batch: ASK-* tasks ask a
// question and finish with its answer; HOLD-SLOT keeps its slot until released.
type parkedModel struct {
	held    chan struct{} // one signal when HOLD-SLOT reaches the model
	release chan struct{}
}

func (m *parkedModel) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	var request struct {
		Messages []struct {
			Role    string `json:"role"`
			Content any    `json:"content"`
		} `json:"messages"`
		Tools []json.RawMessage `json:"tools"`
	}
	_ = json.Unmarshal(body, &request)
	var prompts, answer string
	for _, message := range request.Messages {
		switch message.Role {
		case "user":
			raw, _ := json.Marshal(message.Content)
			prompts += string(raw)
		case "tool":
			answer, _ = message.Content.(string)
		}
	}
	w.Header().Set("Content-Type", "text/event-stream")
	switch {
	case len(request.Tools) == 0: // title and other side calls
		writeModelText(w, "ok")
	case strings.Contains(prompts, "HOLD-SLOT"):
		select {
		case m.held <- struct{}{}:
		default:
		}
		select {
		case <-m.release:
		case <-r.Context().Done():
			return
		}
		writeModelText(w, "held done")
	case answer != "":
		writeModelText(w, "child finished: "+answer)
	case strings.Contains(prompts, "ASK-PORT"):
		writeModelAsk(w, "call-port", "Which port?")
	case strings.Contains(prompts, "ASK-HOST"):
		writeModelAsk(w, "call-host", "Which host?")
	default:
		writeModelText(w, "ok")
	}
}

func writeModelChunk(w io.Writer, delta map[string]any, finish any) {
	raw, _ := json.Marshal(map[string]any{
		"id": "q", "object": "chat.completion.chunk", "created": 1, "model": "probe",
		"choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": finish}},
		"usage":   map[string]any{"prompt_tokens": 11, "completion_tokens": 3, "total_tokens": 14},
	})
	_, _ = fmt.Fprintf(w, "data: %s\n\n", raw)
}

func writeModelText(w io.Writer, text string) {
	writeModelChunk(w, map[string]any{"role": "assistant", "content": text}, nil)
	writeModelChunk(w, map[string]any{}, "stop")
	_, _ = io.WriteString(w, "data: [DONE]\n\n")
}

func writeModelAsk(w io.Writer, id, question string) {
	args, _ := json.Marshal(map[string]any{"question": question})
	writeModelChunk(w, map[string]any{"role": "assistant", "tool_calls": []any{map[string]any{
		"index": 0, "id": id, "type": "function",
		"function": map[string]any{"name": "ask_question", "arguments": string(args)},
	}}}, nil)
	writeModelChunk(w, map[string]any{}, "tool_calls")
	_, _ = io.WriteString(w, "data: [DONE]\n\n")
}

// newParkedServe configures a workspace for a real `rush serve` process and
// mints a batch-bound token. The worker model is what gives a served batch's
// agent ask_question.
func newParkedServe(t *testing.T) (*apiProcessFixture, *parkedModel, string) {
	t.Helper()
	f := newAPIProcessFixture(t)
	model := &parkedModel{held: make(chan struct{}, 1), release: make(chan struct{})}
	provider := httptest.NewServer(model)
	t.Cleanup(provider.Close)
	cfg := fmt.Sprintf(`{"options":{"disable_default_providers":true},"providers":{"local":{"id":"local","name":"Local","type":"openai-compat","base_url":%q,"api_key":"test-only","discover_models":false,"models":[{"id":"probe","name":"Probe","context_window":200000,"default_max_tokens":1000}]}},"models":{"smart":%[2]s,"fast":%[2]s,"worker":%[2]s}}`,
		provider.URL, `{"provider":"local","model":"probe"}`)
	require.NoError(t, os.WriteFile(filepath.Join(f.workspace, "rush.json"), []byte(cfg), 0o600))
	token, _, err := config.GlobalAPITokenStore().CreateAPITokenWithBinding("parked", []string{"read", "run"}, "ask", nil,
		config.APITokenBinding{Kind: "batch", Batch: &config.APITokenBatchBinding{}})
	require.NoError(t, err)
	return f, model, token
}

func parkedClient(t *testing.T, base, token string) *apiclient.Client {
	t.Helper()
	client, _, err := apiclient.New(apiclient.Options{BaseURL: base, Token: token, AllowCleartext: true, MaxResponseBytes: 1 << 20})
	require.NoError(t, err)
	return client
}

// submitOneSlot starts one task per prompt, in order, with a single slot.
func submitOneSlot(t *testing.T, ctx context.Context, client *apiclient.Client, prompts ...string) string {
	t.Helper()
	items := make([]any, 0, len(prompts))
	for _, prompt := range prompts {
		items = append(items, map[string]any{"tool": "agent", "input": map[string]any{"prompt": prompt}})
	}
	spec, err := json.Marshal(map[string]any{"mode": "parallel", "max_parallel": 1, "items": items})
	require.NoError(t, err)
	accepted, err := client.CreateBatch(ctx, spec, "")
	require.NoError(t, err)
	return accepted.RootID
}

// waitQuestion waits until the question with this text is listed in phase.
func waitQuestion(t *testing.T, ctx context.Context, client *apiclient.Client, root, text, phase string) apiclient.BatchQuestion {
	t.Helper()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	deadline := time.NewTimer(60 * time.Second)
	defer deadline.Stop()
	for {
		listed, err := client.ListBatchQuestions(ctx, root)
		require.NoError(t, err)
		for _, q := range listed.Questions {
			if q.QuestionText == text && q.Phase == phase {
				return q
			}
		}
		select {
		case <-ticker.C:
		case <-deadline.C:
			require.FailNow(t, "question never reached its phase", "%q %s; listed: %+v", text, phase, listed.Questions)
		}
	}
}

func waitTerminal(t *testing.T, ctx context.Context, client *apiclient.Client, root string) *apiclient.Batch {
	t.Helper()
	var batch *apiclient.Batch
	require.Eventually(t, func() bool {
		current, err := client.GetBatch(ctx, root)
		if err != nil || !current.Done {
			return false
		}
		batch = current
		return true
	}, 60*time.Second, 100*time.Millisecond, "batch %s never finished", root)
	return batch
}

func exactRef(q apiclient.BatchQuestion) apiclient.BatchAnswerExactRef {
	return apiclient.BatchAnswerExactRef{Token: q.Token, Sequence: q.Sequence, RouteRevision: q.RouteRevision}
}

func waitHeld(t *testing.T, model *parkedModel) {
	t.Helper()
	select {
	case <-model.held:
	case <-time.After(60 * time.Second):
		t.Fatal("the second task never ran: the asking step kept the only slot")
	}
}

// The real `rush serve` process, with the options it really uses: a REST batch
// asks, parks, frees its slot, is answered and completes. Only the model is fake.
func TestServeBatchParkedQuestion(t *testing.T) {
	f, model, token := newParkedServe(t)
	base := f.startServe(t)
	client := parkedClient(t, base, token)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()

	root := submitOneSlot(t, ctx, client, "ASK-PORT", "HOLD-SLOT")
	question := waitQuestion(t, ctx, client, root, "Which port?", "waiting_for_answer")
	require.True(t, question.Actionable)
	// The server's own step limit does not bound the question.
	require.Greater(t, question.Deadline, time.Now().Add(23*time.Hour).Unix())
	waitHeld(t, model)

	receipt, err := client.AnswerBatchQuestionExact(ctx, root, question.NodeID, exactRef(question), "8080")
	require.NoError(t, err)
	require.True(t, receipt.Accepted)
	require.False(t, receipt.Delivered, "the only slot is taken")
	require.Empty(t, receipt.Detail)
	close(model.release)

	batch := waitTerminal(t, ctx, client, root)
	require.Equal(t, "completed", batch.State)
	var output string
	for _, node := range batch.Nodes {
		if node.ID == question.NodeID && node.Output != nil {
			output = *node.Output
		}
	}
	require.Contains(t, output, "child finished: 8080")
	status, err := client.GetBatchAnswerExact(ctx, root, question.NodeID, receipt.Ref)
	require.NoError(t, err)
	require.Equal(t, "delivered", status.State)
	require.Empty(t, status.Detail)
}

// One served batch holds the logic REST accepts beside a parked question: env,
// a matrix family, a tolerated failure, a declared timeout and needs/if. Text
// alone is refused. Fails if the text route answers a stored question (the
// first answer is then accepted), or a declaration is lost across the park.
func TestServeBatchParkedQuestionWithLogic(t *testing.T) {
	f, _, _ := newParkedServe(t)
	require.NoError(t, os.WriteFile(filepath.Join(f.workspace, "notes.txt"), []byte("alpha-line\nbravo-line\n"), 0o600))
	token, _, err := config.GlobalAPITokenStore().CreateAPITokenWithBinding("logic", []string{"read", "run"}, "ask", nil,
		config.APITokenBinding{Kind: "batch", Batch: &config.APITokenBatchBinding{Tools: []string{"view"}}})
	require.NoError(t, err)
	client := parkedClient(t, f.startServe(t), token)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()

	accepted, err := client.CreateBatch(ctx, json.RawMessage(`{"mode":"parallel","env":{"target":"staging"},"items":[
		{"id":"scan","matrix":{"lines":[1,2]},"matrix_bind":{"limit":"matrix.lines"},"tool":"view","input":{"file_path":"notes.txt"}},
		{"id":"missing","continue_on_error":true,"tool":"view","input":{"file_path":"absent.txt"}},
		{"id":"ask","timeout":"20m","tool":"agent","input":{"prompt":"ASK-PORT"}},
		{"id":"after","needs":["scan","missing","ask"],"if":"env.target == 'staging' && needs.missing.result == 'completed'","tool":"view","input":{"file_path":"notes.txt"}},
		{"id":"skip","needs":["ask"],"if":"env.target == 'prod'","tool":"view","input":{"file_path":"notes.txt"}}
	]}`), "")
	require.NoError(t, err)
	root := accepted.RootID
	question := waitQuestion(t, ctx, client, root, "Which port?", "waiting_for_answer")

	_, err = client.AnswerBatchQuestion(ctx, root, question.NodeID, "8080")
	var apiErr *apiclient.APIError
	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, http.StatusPreconditionRequired, apiErr.Status, "%v", err)
	_, err = client.AnswerBatchQuestionExact(ctx, root, question.NodeID, exactRef(question), "8080")
	require.NoError(t, err)

	batch := waitTerminal(t, ctx, client, root)
	require.Equal(t, "completed", batch.State)
	nodes := map[string][]apiclient.BatchNode{}
	for _, node := range batch.Nodes {
		nodes[node.ItemID] = append(nodes[node.ItemID], node)
	}
	require.Len(t, nodes["scan"], 2)
	require.True(t, nodes["missing"][0].Tolerated)
	require.Equal(t, "skipped", nodes["skip"][0].State)
	require.Equal(t, "condition_false", nodes["skip"][0].OutcomeCode)
	require.Equal(t, "completed", nodes["after"][0].State)
	require.NotNil(t, nodes["ask"][0].Output)
	require.Contains(t, *nodes["ask"][0].Output, "child finished: 8080")
}

// A restart is not survived: the batch ends as interrupted, its questions close
// and an accepted, unused answer says so.
func TestServeBatchParkedQuestionAcrossRestart(t *testing.T) {
	const lost = apiclient.BatchAnswerLostDetail
	for _, crash := range []bool{false, true} {
		t.Run(map[bool]string{false: "stopped", true: "killed"}[crash], func(t *testing.T) {
			f, model, token := newParkedServe(t)
			base, stop := f.launchServe(t)
			client := parkedClient(t, base, token)
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
			defer cancel()

			root := submitOneSlot(t, ctx, client, "ASK-PORT", "ASK-HOST", "HOLD-SLOT")
			port := waitQuestion(t, ctx, client, root, "Which port?", "waiting_for_answer")
			host := waitQuestion(t, ctx, client, root, "Which host?", "waiting_for_answer")
			waitHeld(t, model)
			// Only a crash surely leaves the answer unused: a graceful stop may
			// free the slot and deliver it first.
			var ref string
			if crash {
				receipt, err := client.AnswerBatchQuestionExact(ctx, root, port.NodeID, exactRef(port), "8080")
				require.NoError(t, err)
				require.False(t, receipt.Delivered)
				ref = receipt.Ref
			}
			stop(crash)

			client = parkedClient(t, f.startServe(t), token)
			batch := waitTerminal(t, ctx, client, root)
			require.Equal(t, "interrupted", batch.State)
			waitQuestion(t, ctx, client, root, "Which host?", "cancelled")
			_, err := client.AnswerBatchQuestionExact(ctx, root, host.NodeID, exactRef(host), "db.local")
			requireConflict(t, err)
			if !crash {
				return
			}

			status, err := client.GetBatchAnswerExact(ctx, root, port.NodeID, ref)
			require.NoError(t, err)
			require.False(t, status.Delivered)
			require.Equal(t, lost, status.Detail)
			replay, err := client.AnswerBatchQuestionExact(ctx, root, port.NodeID, exactRef(port), "8080")
			require.NoError(t, err)
			require.True(t, replay.Replayed)
			require.False(t, replay.Delivered)
			require.Equal(t, lost, replay.Detail)
			_, err = client.AnswerBatchQuestion(ctx, root, port.NodeID, "8080")
			require.Equal(t, lost, requireConflict(t, err).Detail)
		})
	}
}

func requireConflict(t *testing.T, err error) *apiclient.APIError {
	t.Helper()
	var apiErr *apiclient.APIError
	require.True(t, errors.As(err, &apiErr), "%v", err)
	require.Equal(t, http.StatusConflict, apiErr.Status, "%v", err)
	return apiErr
}
