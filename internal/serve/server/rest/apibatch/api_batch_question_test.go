package apibatch

// HTTP-Q-A increment 1: the dormant exact-questions route. Flag off, the
// wired table is byte-identical to api.BatchRouteDeclarations; flag on,
// exactly one read route (listBatchQuestions) is appended, and its wire
// items are the appbatch.LocalQuestion projection itself.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	appPkg "github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/app/appbatch"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/dev/testguard"
	"github.com/PHPCraftdream/rush/internal/serve/server/rest/api"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

// Tests here reach config.Init/app.New; without testguard they would read,
// migrate and rewrite the operator's real global config.
func TestMain(m *testing.M) {
	cleanup, err := testguard.Isolate()
	if err != nil {
		fmt.Fprintf(os.Stderr, "testguard: isolate global state: %v\n", err)
		os.Exit(1)
	}
	code := m.Run()
	cleanup()
	os.Exit(code)
}

// wiredQuestionApp builds a minimal config-only App (SkipAgentSetup + SkipMCP:
// no batch runtime install, no process-wide MCP owner) with the
// exact-questions opt-in set to on.
func wiredQuestionApp(t *testing.T, on bool) *appPkg.App {
	t.Helper()
	dir := t.TempDir()
	store, err := config.Init(dir, dir, false)
	require.NoError(t, err)
	dataDir := store.Config().Options.DataDirectory
	require.NotEmpty(t, dataDir)
	require.NoError(t, os.MkdirAll(dataDir, 0o700))
	conn, err := db.Connect(context.Background(), dataDir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseAll(dataDir)) })
	opts := []appPkg.Option{appPkg.SkipAgentSetup(), appPkg.SkipMCP()}
	if on {
		opts = append(opts, appPkg.WithBatchExactQuestions())
	}
	a, err := appPkg.New(context.Background(), conn, store, opts...)
	require.NoError(t, err)
	t.Cleanup(a.Shutdown)
	t.Cleanup(func() { _ = ReleaseAPIBatchService(a, context.Background()) })
	return a
}

func assertDefaultBatchRoutes(t *testing.T, routes []APIRoute, want []api.APIRoute) {
	t.Helper()
	require.Len(t, routes, len(want))
	for i := range want {
		require.Equal(t, want[i].OperationID, routes[i].OperationID)
		require.Equal(t, want[i].Method, routes[i].Method)
		require.Equal(t, want[i].Pattern, routes[i].Pattern)
		require.Equal(t, want[i].Scope, routes[i].Scope)
	}
}

func TestWiredRoutesExactQuestionsFlag(t *testing.T) {
	t.Parallel()
	t.Run("off matches the default declarations", func(t *testing.T) {
		t.Parallel()
		routes := WiredRoutes(wiredQuestionApp(t, false))
		assertDefaultBatchRoutes(t, routes, api.BatchRouteDeclarations())
	})
	t.Run("on appends listBatchQuestions, answerBatchQuestionExact and getBatchAnswerExact", func(t *testing.T) {
		t.Parallel()
		a := wiredQuestionApp(t, true)
		routes := WiredRoutes(a)
		// One release stops the service: a second reference would leave its
		// watchers running through the app shutdown.
		require.NoError(t, ReleaseAPIBatchService(a, context.Background()))
		APIBatchServices.Lock()
		_, held := APIBatchServices.ByApp[a]
		APIBatchServices.Unlock()
		require.False(t, held)
		want := api.BatchRouteDeclarations()
		require.Len(t, routes, len(want)+3)
		assertDefaultBatchRoutes(t, routes[:len(want)], want)
		extra := routes[len(want)]
		require.Equal(t, "listBatchQuestions", extra.OperationID)
		require.Equal(t, "read", extra.Scope)
		require.Equal(t, http.MethodGet, extra.Method)
		require.Equal(t, "/batches/{root}/questions", extra.Pattern)
		require.NotNil(t, extra.Handler)
		answer := routes[len(want)+1]
		require.Equal(t, "answerBatchQuestionExact", answer.OperationID)
		require.Equal(t, "run", answer.Scope)
		require.Equal(t, http.MethodPost, answer.Method)
		require.Equal(t, "/batches/{root}/nodes/{node}/answer-exact", answer.Pattern)
		require.NotNil(t, answer.Handler)
		status := routes[len(want)+2]
		require.Equal(t, "getBatchAnswerExact", status.OperationID)
		require.Equal(t, "read", status.Scope)
		require.Equal(t, http.MethodGet, status.Method)
		require.Equal(t, "/batches/{root}/nodes/{node}/answer-exact/{ref}", status.Pattern)
		require.NotNil(t, status.Handler)
	})
}

// TestBatchQuestionWireJSONMatchesLocalQuestion pins the wire item to the
// reader's own projection: key-for-key identical JSON, with token, sequence
// and route_revision as decimal strings.
func TestBatchQuestionWireJSONMatchesLocalQuestion(t *testing.T) {
	t.Parallel()
	question := appbatch.LocalQuestion{
		RootID: "root-1", NodeID: "node-1", Token: "7", Sequence: "1",
		RouteRevision: "3", Kind: "question", QuestionText: "Which port?",
		Options: []string{"8080", "9090"}, Deadline: 42,
		Phase: "waiting_for_answer", Actionable: true,
	}
	response := questionsResponse{RootID: "root-1", Questions: []appbatch.LocalQuestion{question}}
	wire, err := json.Marshal(response.Questions[0])
	require.NoError(t, err)
	local, err := json.Marshal(question)
	require.NoError(t, err)
	require.JSONEq(t, string(local), string(wire))
	var decoded map[string]any
	require.NoError(t, json.Unmarshal(wire, &decoded))
	require.Len(t, decoded, len(localQuestionJSONKeys))
	for _, key := range []string{"token", "sequence", "route_revision"} {
		require.IsType(t, "", decoded[key], key+" must be a decimal string")
	}
	require.IsType(t, float64(0), decoded["deadline"])
	document, err := json.Marshal(response)
	require.NoError(t, err)
	var documentDecoded map[string]any
	require.NoError(t, json.Unmarshal(document, &documentDecoded))
	require.Len(t, documentDecoded, 3, "the document carries exactly root_id, questions and truncated")
}

// localQuestionJSONKeys is the exact wire key set of one question item.
var localQuestionJSONKeys = []string{
	"root_id", "node_id", "token", "sequence", "route_revision", "kind",
	"question_text", "options", "deadline", "phase", "actionable", "read_only",
}

func TestParseAnswerWait(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		query string
		want  time.Duration
		ok    bool
	}{
		{"", 0, true},
		{"?wait=0", 0, true},
		{"?wait=5", 5 * time.Second, true},
		{"?wait=999", 30 * time.Second, true},
		{"?wait=-1", 0, false},
		{"?wait=abc", 0, false},
		{"?wait=1.5", 0, false},
		{"?wait=", 0, false},
		{"?wait=1&wait=2", 0, false},
	} {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/v1/batches/r/nodes/n/answer-exact"+tc.query, nil)
		got, err := parseAnswerWait(req)
		require.Equal(t, tc.ok, err == nil, tc.query)
		if tc.ok {
			require.Equal(t, tc.want, got, tc.query)
		}
	}
}
