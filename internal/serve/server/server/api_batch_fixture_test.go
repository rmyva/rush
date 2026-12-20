package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"charm.land/catwalk/pkg/catwalk"
	"charm.land/fantasy/providers/openaicompat"
	"github.com/PHPCraftdream/rush/internal/agent/provider/cliprovider"
	appPkg "github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

// batchFixture is the production serve listener (NewServeAPI + Configure +
// NewWithPolicy + a real token store) over a real App whose model is an
// in-process SSE provider driven by handler.
type batchFixture struct {
	base    string
	app     *appPkg.App
	store   *config.APITokenStore
	service *apiBatchService
	// workspace is the workspace the listener serves.
	workspace string
	cfg       *config.ConfigStore

	// trace and tokens feed diagnostics(): printed when the test fails.
	trace    *batchTrace
	tokensMu sync.Mutex
	tokens   map[string]string
}

func batchSSEText(text string) string {
	return fmt.Sprintf("data: %s\n\ndata: %s\n\ndata: [DONE]\n\n",
		fmt.Sprintf(`{"id":"b","object":"chat.completion.chunk","created":1,"model":"probe","choices":[{"index":0,"delta":{"role":"assistant","content":%q},"finish_reason":null}]}`, text),
		`{"id":"b","object":"chat.completion.chunk","created":1,"model":"probe","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":11,"completion_tokens":3,"total_tokens":14}}`)
}

func batchTextProvider(text string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, batchSSEText(text))
	}
}

func newBatchFixture(t *testing.T, provider http.HandlerFunc) *batchFixture {
	t.Helper()
	return newBatchFixtureWith(t, provider, nil)
}

// newBatchFixtureWith lets a test adjust the listener policy (for example its
// route) before the production constructors run, and pass App options (for
// example the dormant exact-questions opt-in).
func newBatchFixtureWith(t *testing.T, provider http.HandlerFunc, adjust func(*ListenerPolicy), appOpts ...appPkg.Option) *batchFixture {
	t.Helper()
	isolationTmp := t.TempDir()
	t.Setenv("XDG_DATA_HOME", isolationTmp)
	t.Setenv("RUSH_GLOBAL_DATA", isolationTmp)
	configDir := filepath.Join(isolationTmp, "config")
	require.NoError(t, os.MkdirAll(configDir, 0o755))
	t.Setenv("XDG_CONFIG_HOME", configDir)
	t.Setenv("RUSH_GLOBAL_CONFIG", configDir)
	globalDir := t.TempDir()
	logTempTreeBeforeRemoval(t, globalDir)
	t.Setenv("RUSH_GLOBAL_DIR", globalDir)
	t.Setenv("RUSH_PROVIDER_CACHE_ONLY", "1")

	// An ambient claude/gemini/codex/qwen on PATH would otherwise be
	// synthesized into a "local-cli" provider and every batch child would run
	// the real CLI instead of the in-process provider below.
	origAvailable := cliprovider.AvailableFunc
	cliprovider.AvailableFunc = func() []cliprovider.CLISpec { return nil }
	t.Cleanup(func() { cliprovider.AvailableFunc = origAvailable })

	dataDir := t.TempDir()
	trace := newBatchTrace()
	provSrv := httptest.NewServer(trace.traceProvider(provider))
	t.Cleanup(provSrv.Close)
	// The provider lives in a workspace file: a config reload (token writes
	// trigger one) rebuilds the store from disk, and a runtime-only provider
	// would vanish with it.
	workspaceCfg, err := json.Marshal(map[string]any{
		"models": map[string]any{
			"smart": map[string]any{"provider": "openaicompat", "model": "probe"},
			"fast":  map[string]any{"provider": "openaicompat", "model": "probe"},
		},
		"providers": map[string]any{"openaicompat": map[string]any{
			"type": openaicompat.Name, "base_url": provSrv.URL, "api_key": "probe",
			"models": []catwalk.Model{{ID: "probe", Name: "probe", ContextWindow: 200000, DefaultMaxTokens: 1000}},
		}},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, "rush.json"), workspaceCfg, 0o600))
	// Batch items in these tests read workspace files by relative name; the
	// served workspace is dataDir, so seed README.md there.
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, "README.md"), []byte("batch fixture workspace\n"), 0o600))
	cfg, err := config.Init(dataDir, dataDir, false)
	require.NoError(t, err)
	require.Contains(t, cfg.Config().Providers.Copy(), "openaicompat")
	cfg.SetupAgents()
	conn, err := db.Connect(context.Background(), dataDir)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.ReleaseConn(conn) })
	t.Cleanup(func() { _ = db.ReleaseAll(dataDir) })
	t.Cleanup(func() { sessionhosts.ReleaseRetainedHostLocksForTest() })
	application, err := appPkg.New(context.Background(), conn, cfg, appOpts...)
	require.NoError(t, err)
	// A fault-fenced forced drain retains the host identity without pinning
	// the OS lock, so the live HostStore handle would keep hosts/<id>.lock
	// open and break TempDir cleanup on Windows. Release it after Shutdown.
	t.Cleanup(func() {
		application.Shutdown()
		if hs := application.BatchHostStore(); hs != nil {
			_ = hs.SimulateCrashForTest()
		}
	})

	store := config.GlobalAPITokenStore()
	policy := ListenerPolicy{
		Address: "127.0.0.1:0", Workspace: dataDir,
		Surfaces: []ListenerSurface{SurfaceREST, SurfaceWS},
		Limits:   ListenerLimits{MaxConnsPerToken: 20, RPS: 100000, Burst: 100000},
	}
	if adjust != nil {
		adjust(&policy)
	}
	api, err := NewServeAPI(policy, application, store, nil)
	require.NoError(t, err)
	api.Configure(&policy)
	base := startPolicyServer(t, NewWithPolicy(application, policy, nil))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, api.Stop(ctx))
	})
	apiBatchServices.Lock()
	service := apiBatchServices.ByApp[application]
	apiBatchServices.Unlock()
	require.NotNil(t, service)
	f := &batchFixture{base: base, app: application, store: store, service: service, workspace: dataDir, cfg: cfg, trace: trace, tokens: make(map[string]string)}
	// Registered last, so it runs first on cleanup: the App is still up and the
	// state is still what the failing assertion saw.
	t.Cleanup(func() {
		if t.Failed() {
			t.Log(f.diagnostics())
		}
	})
	return f
}

func (f *batchFixture) token(t *testing.T, name string, scopes []string, permission string, binding config.APITokenBinding) string {
	t.Helper()
	token, _, err := f.store.CreateAPITokenWithBinding(name, scopes, permission, nil, binding)
	require.NoError(t, err)
	f.tokensMu.Lock()
	f.tokens[name] = token
	f.tokensMu.Unlock()
	return token
}

type batchResponse struct {
	Status int
	Header http.Header
	Body   []byte
}

func (f *batchFixture) do(t *testing.T, token, method, path string, body any, headers ...string) batchResponse {
	t.Helper()
	var reader io.Reader
	switch value := body.(type) {
	case nil:
	case string:
		reader = strings.NewReader(value)
	default:
		raw, err := json.Marshal(value)
		require.NoError(t, err)
		reader = bytes.NewReader(raw)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, f.base+"/api/v1"+path, reader)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+token)
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		f.trace.addf("HTTP %s %s FAILED: %v", method, path, err)
	}
	require.NoError(t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	f.trace.addf("HTTP %s %s -> %d %s", method, path, resp.StatusCode, truncateForTrace(raw, 300))
	return batchResponse{Status: resp.StatusCode, Header: resp.Header, Body: raw}
}

func (r batchResponse) accepted(t *testing.T) apiBatchAccepted {
	t.Helper()
	require.Equal(t, http.StatusAccepted, r.Status, string(r.Body))
	var out apiBatchAccepted
	require.NoError(t, json.Unmarshal(r.Body, &out))
	require.NotEmpty(t, out.RootID)
	return out
}

func (r batchResponse) batch(t *testing.T) apiBatch {
	t.Helper()
	require.Equal(t, http.StatusOK, r.Status, string(r.Body))
	var out apiBatch
	require.NoError(t, json.Unmarshal(r.Body, &out))
	return out
}

// waitBatchDone polls the batch read route until the root is terminal.
func (f *batchFixture) waitBatchDone(t *testing.T, token, root string) apiBatch {
	t.Helper()
	deadline := time.NewTimer(40 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		current := f.do(t, token, http.MethodGet, "/batches/"+root, nil).batch(t)
		if current.Done {
			return current
		}
		select {
		case <-ticker.C:
		case <-deadline.C:
			nodes, _ := json.Marshal(current.Nodes)
			require.FailNow(t, "batch did not finish", "state=%s nodes=%s\n%s", current.State, nodes, f.diagnostics())
		}
	}
}

// openAPISuccessStatusDriver answers every delegated child with one held
// question; once the question is answered the child blocks until release, so
// both answered and unanswered batches stay live for the stop routes.
func openAPISuccessStatusDriver(release <-chan struct{}) http.HandlerFunc {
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
		kind := "plan"
		if strings.Contains(system, "an agent for Rush") {
			kind = "ask"
		}
		for _, message := range request.Messages {
			if message.Role != "tool" {
				continue
			}
			if answer, _ := message.Content.(string); answer != "" {
				kind = "resume"
			}
		}
		switch kind {
		case "plan":
			_, _ = io.WriteString(w, batchSSEText("ok"))
		case "ask":
			_, _ = io.WriteString(w, batchSSEToolCall("call-ask", "ask_question", `{"question":"Which port?","options":["8080"]}`))
		default:
			<-release
			_, _ = io.WriteString(w, batchSSEText("child finished"))
		}
	}
}

// TestAPIBatchOpenAPIAcceptedStatuses sends real production-listener requests
// for every batch operation whose declared success status is 202 and asserts
// each actual handler status equals the status declared by the live listener's
// OpenAPI document. The idempotent createBatch replay is also a 202.
func TestAPIBatchOpenAPIAcceptedStatuses(t *testing.T) {
	release := make(chan struct{})
	f := newBatchFixture(t, openAPISuccessStatusDriver(release))
	t.Cleanup(func() { close(release) })
	f.grantChildQuestionTools(t)
	token := f.token(t, "status", []string{"read", "run"}, "ask", config.APITokenBinding{})

	document := struct {
		Paths map[string]any `json:"paths"`
	}{Paths: map[string]any{}}
	require.NoError(t, json.Unmarshal(f.do(t, token, http.MethodGet, "/openapi.json", nil).Body, &document))
	paths := document.Paths
	require.NotEmpty(t, paths)
	declared := func(path, method, operationID string) string {
		item, ok := paths[path].(map[string]any)
		require.True(t, ok, "missing path %s", path)
		operation, ok := item[method].(map[string]any)
		require.True(t, ok, "missing %s operation on %s", method, path)
		require.Equal(t, operationID, operation["operationId"])
		responses, ok := operation["responses"].(map[string]any)
		require.True(t, ok, "missing responses on %s", operationID)
		var statuses []string
		for _, code := range []string{"200", "201", "202", "204"} {
			if _, ok := responses[code]; ok {
				statuses = append(statuses, code)
			}
		}
		require.Len(t, statuses, 1, "operation %s must declare exactly one success status", operationID)
		return statuses[0]
	}

	// createBatch: accepted, and an idempotent replay (same Idempotency-Key,
	// identical body) is accepted again and reports Replayed.
	spec := `{"mode":"parallel","items":[{"tool":"agent","input":{"prompt":"ask me something"}}]}`
	created := f.do(t, token, http.MethodPost, "/batches", spec, "Idempotency-Key", "k-status")
	require.Equal(t, declared("/batches", "post", "createBatch"), strconv.Itoa(created.Status), string(created.Body))
	root := created.accepted(t).RootID
	replayed := f.do(t, token, http.MethodPost, "/batches", spec, "Idempotency-Key", "k-status")
	require.Equal(t, declared("/batches", "post", "createBatch"), strconv.Itoa(replayed.Status), string(replayed.Body))
	require.True(t, replayed.accepted(t).Replayed, "same key and body must replay, not create: %s", string(replayed.Body))
	require.Equal(t, root, replayed.accepted(t).RootID)

	// createTask: accepted as a one-item batch; its child holds a question.
	task := f.do(t, token, http.MethodPost, "/tasks", `{"prompt":"ask me something"}`)
	require.Equal(t, declared("/tasks", "post", "createTask"), strconv.Itoa(task.Status), string(task.Body))
	taskRoot := task.accepted(t).RootID

	// stopBatch: the batch root is still live (its child holds a question).
	stopped := f.do(t, token, http.MethodPost, "/batches/"+root+"/stop", nil)
	require.Equal(t, declared("/batches/{root}/stop", "post", "stopBatch"), strconv.Itoa(stopped.Status), string(stopped.Body))

	// answerBatchQuestion: deliver an answer to the held question.
	_, held := f.waitAwaiting(t, token, taskRoot)
	answer := f.do(t, token, http.MethodPost, "/batches/"+taskRoot+"/nodes/"+held.ID+"/answer", `{"text":"8080"}`)
	require.Equal(t, declared("/batches/{root}/nodes/{node}/answer", "post", "answerBatchQuestion"), strconv.Itoa(answer.Status), string(answer.Body))

	// stopBatchNode: after the answer the child blocks in the driver, so the
	// node is still live when its stop request is queued.
	nodeStopped := f.do(t, token, http.MethodPost, "/batches/"+taskRoot+"/nodes/"+held.ID+"/stop", nil)
	require.Equal(t, declared("/batches/{root}/nodes/{node}/stop", "post", "stopBatchNode"), strconv.Itoa(nodeStopped.Status), string(nodeStopped.Body))
}

// rawResponse is one asynchronous API response for tests that drive a wait.
type rawResponse struct {
	resp batchResponse
	err  error
}

// doRaw sends one API request without failing the test from a goroutine.
func (f *batchFixture) doRaw(ctx context.Context, token, method, path, body string) (batchResponse, error) {
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, f.base+"/api/v1"+path, reader)
	if err != nil {
		return batchResponse{}, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return batchResponse{}, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return batchResponse{}, err
	}
	return batchResponse{Status: resp.StatusCode, Header: resp.Header, Body: raw}, nil
}

// goRaw starts one request and delivers its response on the returned channel.
func (f *batchFixture) goRaw(ctx context.Context, token, method, path, body string) <-chan rawResponse {
	out := make(chan rawResponse, 1)
	go func() {
		resp, err := f.doRaw(ctx, token, method, path, body)
		out <- rawResponse{resp: resp, err: err}
	}()
	return out
}

// exactAnswerBody builds one exact-answer request body.
func exactAnswerBody(token, sequence, revision int64, text string) string {
	return fmt.Sprintf(`{"token":"%d","sequence":"%d","route_revision":"%d","text":%q}`, token, sequence, revision, text)
}

// answerWaitSeams drives the answer-status wait without wall-clock time.
type answerWaitSeams struct {
	mu     sync.Mutex
	now    time.Time
	ticks  chan time.Time
	parked chan struct{}
}

func controlAnswerWait(t *testing.T, service *apiBatchService) *answerWaitSeams {
	t.Helper()
	seams := &answerWaitSeams{now: time.Unix(1000, 0), ticks: make(chan time.Time, 8), parked: make(chan struct{}, 8)}
	service.AnswerWaitNow = func() time.Time {
		seams.mu.Lock()
		defer seams.mu.Unlock()
		return seams.now
	}
	service.AnswerWaitTick = func() <-chan time.Time {
		select {
		case seams.parked <- struct{}{}:
		default:
		}
		return seams.ticks
	}
	t.Cleanup(func() {
		service.AnswerWaitNow = nil
		service.AnswerWaitTick = nil
	})
	return seams
}

func (s *answerWaitSeams) setNow(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.now = now
}

// consumeExactAnswer records the real C consumption receipt for one answered
// question through the exact-frame store writer.
func (f *batchFixture) consumeExactAnswer(t *testing.T, owner, root, node, child string, token int64) {
	t.Helper()
	fac, err := f.app.BatchCLIStore()
	require.NoError(t, err)
	_, consumed, err := fac.Store.BatchConsumeChildAnswer(t.Context(), f.app.Messages, owner, child,
		resume.QuestionRef{RootID: root, NodeID: node, Token: token, Sequence: 1}, 1,
		message.CreateMessageParams{Role: message.Tool})
	require.NoError(t, err)
	require.True(t, consumed)
}

// dropSeededQuestion removes the durable question rows and notice seeded by
// seedExactQuestionRouted so the engine's shutdown drain stays clean.
func (f *batchFixture) dropSeededQuestion(t *testing.T, ctx context.Context, owner string, roots ...string) {
	t.Helper()
	conn := f.app.DB()
	for _, root := range roots {
		_, err := conn.ExecContext(ctx, `DELETE FROM batch_questions WHERE root_id = ?`, root)
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, `DELETE FROM batch_question_routes WHERE root_id = ?`, root)
		require.NoError(t, err)
	}
	_, err := conn.ExecContext(ctx, `DELETE FROM session_notices WHERE owner = ? AND kind = 'child_question'`, owner)
	require.NoError(t, err)
}
