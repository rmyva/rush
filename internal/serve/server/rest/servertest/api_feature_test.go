package servertest

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/serve/server/apiauth"
	"github.com/PHPCraftdream/rush/internal/serve/server/rest/api"
)

func TestAPIScopeGuardMatrix(t *testing.T) {
	scopes := []string{"read", "run", "config", "admin", "none"}
	principals := [][]string{{"read"}, {"run"}, {"config"}, {"admin"}, {}, {"bogus"}}
	want := [][]bool{{true, false, false, false, true}, {true, true, false, false, true}, {true, true, true, false, true}, {true, true, true, true, true}, {false, false, false, false, true}, {false, false, false, false, true}}
	for i, have := range principals {
		for j, need := range scopes {
			called := 0
			h := api.NewAPIHandler([]api.APIRoute{{Method: "GET", Pattern: "/scope", Scope: need, Handler: func(w http.ResponseWriter, _ *http.Request) { called++; w.WriteHeader(204) }}})
			r := httptest.NewRequestWithContext(context.Background(), "GET", "/api/v1/scope", nil).WithContext(apiauth.WithPrincipal(httptest.NewRequestWithContext(context.Background(), "GET", "/", nil).Context(), apiauth.Principal{Scopes: have}))
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if want[i][j] {
				if w.Code != 204 || called != 1 {
					t.Fatalf("have=%v need=%s status=%d called=%d", have, need, w.Code, called)
				}
			} else if w.Code != 403 || called != 0 || w.Body.String() != "{\"type\":\"about:blank\",\"title\":\"Forbidden\",\"status\":403,\"detail\":\"insufficient scope\"}\n" || w.Header().Get("Content-Type") != "application/problem+json" {
				t.Fatalf("have=%v need=%s status=%d body=%q called=%d", have, need, w.Code, w.Body.String(), called)
			}
		}
	}
	called := 0
	h := api.NewAPIHandler([]api.APIRoute{{Method: "GET", Pattern: "/scope", Scope: "read", Handler: func(http.ResponseWriter, *http.Request) { called++ }}})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequestWithContext(context.Background(), "GET", "/api/v1/scope", nil))
	if w.Code != 500 || called != 0 || w.Body.String() != "{\"type\":\"about:blank\",\"title\":\"Internal Server Error\",\"status\":500}\n" {
		t.Fatalf("missing principal: %d %q", w.Code, w.Body.String())
	}
}

func TestAPIMuxAllowHeaderSorted(t *testing.T) {
	routes := []api.APIRoute{}
	for _, method := range []string{"GET", "POST", "DELETE"} {
		routes = append(routes, api.APIRoute{Method: method, Pattern: "/x", Scope: "none", Handler: func(http.ResponseWriter, *http.Request) {}})
	}
	h := api.NewAPIHandler(routes)
	var w *httptest.ResponseRecorder
	// Map iteration order is random per request: repeat so an unsorted
	// implementation cannot pass by luck.
	for range 100 {
		w = httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequestWithContext(context.Background(), "PUT", "/api/v1/x", nil))
		if w.Code != 405 || w.Header().Get("Allow") != "DELETE, GET, POST" {
			t.Fatalf("status=%d Allow=%q", w.Code, w.Header().Get("Allow"))
		}
	}
	for _, path := range []string{"/api/v1/unknown", "/other"} {
		w = httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequestWithContext(context.Background(), "GET", path, nil))
		if w.Code != 404 {
			t.Fatalf("%s: %d", path, w.Code)
		}
	}
}

func TestAPIHandlerNotFoundPassesThrough(t *testing.T) {
	body := "{\"own\":\"not found\"}\n"
	routes := []api.APIRoute{{Method: "GET", Pattern: "/x", Scope: "read", Handler: func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(404)
		_, _ = w.Write([]byte(body))
	}}, {Method: "POST", Pattern: "/x", Scope: "read", Handler: func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Allow", "CUSTOM")
		w.WriteHeader(405)
		_, _ = w.Write([]byte("custom method"))
	}}}
	h := api.NewAPIHandler(routes)
	for _, tc := range []struct {
		method, body, allow string
		status              int
	}{{"GET", body, "", 404}, {"POST", "custom method", "CUSTOM", 405}} {
		r := httptest.NewRequestWithContext(context.Background(), tc.method, "/api/v1/x", nil)
		r = r.WithContext(apiauth.WithPrincipal(r.Context(), apiauth.Principal{Scopes: []string{"read"}}))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.status || w.Body.String() != tc.body || w.Header().Get("Allow") != tc.allow {
			t.Fatalf("%s: status=%d allow=%q body=%q", tc.method, w.Code, w.Header().Get("Allow"), w.Body.String())
		}
	}
}

func TestAPIPanicIsGenericAndRedacted(t *testing.T) {
	secret := "rush_12345678." + strings.Repeat("A", 43)
	capture := &captureHandler{notify: make(chan struct{}, 1)}
	previous := slog.Default()
	slog.SetDefault(slog.New(capture))
	defer slog.SetDefault(previous)
	h := api.NewAPIHandler([]api.APIRoute{{Method: "GET", Pattern: "/panic", Scope: "none", Handler: func(http.ResponseWriter, *http.Request) { panic("panic-marker " + secret) }}})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequestWithContext(context.Background(), "GET", "/api/v1/panic", nil))
	if w.Code != 500 || w.Body.String() != "{\"type\":\"about:blank\",\"title\":\"Internal Server Error\",\"status\":500}\n" {
		t.Fatalf("status=%d body=%q", w.Code, w.Body.String())
	}
	if got := w.Header().Values("Content-Type"); len(got) != 1 || got[0] != "application/problem+json" {
		t.Fatalf("Content-Type=%v", got)
	}
	if got := w.Header().Values("Cache-Control"); len(got) != 1 || got[0] != "no-store" {
		t.Fatalf("Cache-Control=%v", got)
	}
	records := waitForRecords(t, capture, 1)
	panicValue, ok := records[0].attrs["panic"].(string)
	if !ok || !strings.Contains(panicValue, "panic-marker") || strings.Contains(panicValue, secret) {
		t.Fatalf("panic log=%#v", records[0])
	}
}

func TestAPIRequestIDOnEveryStatus(t *testing.T) {
	h := api.NewAPIHandler([]api.APIRoute{{Method: "GET", Pattern: "/panic", Scope: "none", Handler: func(http.ResponseWriter, *http.Request) { panic("test") }}, {Method: "GET", Pattern: "/deny", Scope: "read", Handler: func(http.ResponseWriter, *http.Request) {}}, {Method: "GET", Pattern: "/ok", Scope: "none", Handler: func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) }}})
	for _, tc := range []struct {
		method, path string
		scopes       []string
		status       int
	}{{"GET", "/ok", nil, 200}, {"GET", "/deny", nil, 403}, {"GET", "/missing", nil, 404}, {"PUT", "/ok", nil, 405}, {"GET", "/panic", nil, 500}} {
		for _, incoming := range []string{"valid-id", "bad id!", strings.Repeat("x", 65), ""} {
			r := httptest.NewRequestWithContext(context.Background(), tc.method, "/api/v1"+tc.path, nil)
			if incoming != "" {
				r.Header.Set("X-Request-Id", incoming)
			}
			r = r.WithContext(apiauth.WithPrincipal(r.Context(), apiauth.Principal{Scopes: tc.scopes}))
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			ids := w.Header().Values("X-Request-Id")
			if w.Code != tc.status || len(ids) != 1 {
				t.Fatalf("%s: status=%d ids=%v", tc.path, w.Code, ids)
			}
			wantContentType := "application/json"
			if tc.status != http.StatusOK {
				wantContentType = "application/problem+json"
			}
			if got := w.Header().Values("Content-Type"); len(got) != 1 || got[0] != wantContentType {
				t.Fatalf("%s: Content-Type=%v, want one %q", tc.path, got, wantContentType)
			}
			if got := w.Header().Values("Cache-Control"); len(got) != 1 || got[0] != "no-store" {
				t.Fatalf("%s: Cache-Control=%v", tc.path, got)
			}
			if incoming == "valid-id" {
				if ids[0] != incoming {
					t.Fatalf("id=%q", ids[0])
				}
			} else if len(ids[0]) != 32 || strings.Trim(ids[0], "0123456789abcdef") != "" {
				t.Fatalf("id=%q", ids[0])
			}
		}
	}
}

type apiCountingWriter struct {
	http.ResponseWriter
	writeHeaders int
}

func (w *apiCountingWriter) WriteHeader(status int) {
	w.writeHeaders++
	w.ResponseWriter.WriteHeader(status)
}

func TestAPIPanicAfterWriteKeepsResponse(t *testing.T) {
	secret := "rush_12345678." + strings.Repeat("A", 43)
	capture := &captureHandler{notify: make(chan struct{}, 1)}
	previous := slog.Default()
	slog.SetDefault(slog.New(capture))
	defer slog.SetDefault(previous)
	h := api.NewAPIHandler([]api.APIRoute{{Method: "GET", Pattern: "/panic-after-write", Scope: "none", Handler: func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte("partial response"))
		panic("panic-after-write-marker " + secret)
	}}})
	response := httptest.NewRecorder()
	w := &apiCountingWriter{ResponseWriter: response}
	h.ServeHTTP(w, httptest.NewRequestWithContext(context.Background(), "GET", "/api/v1/panic-after-write", nil))
	if response.Code != http.StatusAccepted || response.Body.String() != "partial response" || w.writeHeaders != 1 {
		t.Fatalf("status=%d body=%q WriteHeader calls=%d", response.Code, response.Body.String(), w.writeHeaders)
	}
	records := waitForRecords(t, capture, 1)
	panicValue, ok := records[0].attrs["panic"].(string)
	if !ok || !strings.Contains(panicValue, "panic-after-write-marker") || strings.Contains(panicValue, secret) {
		t.Fatalf("panic log=%#v", records[0])
	}
}

func TestAPIRoutesPinned(t *testing.T) {
	got := api.APIRoutes()
	want := []api.APIRoute{
		{Method: "GET", Pattern: "/health", Scope: "none", OperationID: "getHealth"},
		{Method: "GET", Pattern: "/version", Scope: "read", OperationID: "getVersion"},
		{Method: "GET", Pattern: "/openapi.json", Scope: "read", OperationID: "getOpenAPI"},
		{Method: "GET", Pattern: "/sessions", Scope: "read", OperationID: "listSessions"},
		{Method: "GET", Pattern: "/sessions/{id}", Scope: "read", OperationID: "getSession"},
		{Method: "GET", Pattern: "/sessions/{id}/messages", Scope: "read", OperationID: "listMessages"},
		{Method: "GET", Pattern: "/models", Scope: "read", OperationID: "listModels"},
		{Method: "POST", Pattern: "/sessions", Scope: "run", OperationID: "createSession"},
		{Method: "POST", Pattern: "/sessions/{id}/fork", Scope: "run", OperationID: "forkSession"},
		{Method: "DELETE", Pattern: "/sessions/{id}", Scope: "run", OperationID: "deleteSession"},
		{Method: "POST", Pattern: "/sessions/{id}/runs", Scope: "run", OperationID: "createRun"},
		{Method: "GET", Pattern: "/runs/{id}", Scope: "read", OperationID: "getRun"},
		{Method: "POST", Pattern: "/runs/{id}/cancel", Scope: "run", OperationID: "cancelRun"},
		{Method: "GET", Pattern: "/sessions/{id}/events", Scope: "read", OperationID: "streamSessionEvents"},
		{Method: "POST", Pattern: "/sessions/{id}/inject", Scope: "run", OperationID: "injectMessage"},
		{Method: "GET", Pattern: "/permissions", Scope: "run", OperationID: "listPermissions"},
		{Method: "POST", Pattern: "/permissions/{id}", Scope: "run", OperationID: "answerPermission"},
		{Method: "POST", Pattern: "/batches", Scope: "run", OperationID: "createBatch"},
		{Method: "POST", Pattern: "/tasks", Scope: "run", OperationID: "createTask"},
		{Method: "GET", Pattern: "/batches/{root}", Scope: "read", OperationID: "getBatch"},
		{Method: "GET", Pattern: "/batches/{root}/nodes/{node}", Scope: "read", OperationID: "getBatchNode"},
		{Method: "POST", Pattern: "/batches/{root}/stop", Scope: "run", OperationID: "stopBatch"},
		{Method: "POST", Pattern: "/batches/{root}/nodes/{node}/stop", Scope: "run", OperationID: "stopBatchNode"},
		{Method: "POST", Pattern: "/batches/{root}/nodes/{node}/answer", Scope: "run", OperationID: "answerBatchQuestion"},
		{Method: "POST", Pattern: "/batches/{root}/nodes/{node}/add", Scope: "run", OperationID: "addBatchItems"},
		{Method: "GET", Pattern: "/batches/{root}/questions", Scope: "read", OperationID: "listBatchQuestions"},
		{Method: "POST", Pattern: "/batches/{root}/nodes/{node}/answer-exact", Scope: "run", OperationID: "answerBatchQuestionExact"},
		{Method: "GET", Pattern: "/batches/{root}/nodes/{node}/answer-exact/{ref}", Scope: "read", OperationID: "getBatchAnswerExact"},
	}
	// Compared as sorted tuples, not by position, so that parallel branches that
	// add routes merge as a one-line union.
	tuple := func(r api.APIRoute) string { return r.Method + " " + r.Pattern + " " + r.Scope + " " + r.OperationID }
	gotTuples, wantTuples := make([]string, 0, len(got)), make([]string, 0, len(want))
	for _, r := range got {
		gotTuples = append(gotTuples, tuple(r))
	}
	for _, r := range want {
		wantTuples = append(wantTuples, tuple(r))
	}
	sort.Strings(gotTuples)
	sort.Strings(wantTuples)
	if !slices.Equal(gotTuples, wantTuples) {
		t.Fatalf("routes differ:\n got %q\nwant %q", gotTuples, wantTuples)
	}
}

// captureHandler helper local copy (S2, lane L2): definition moved to apiauth
// (apiauth_capture_test.go at HEAD); api_feature_test.go and
// api_read_errors_test.go stay in package server. Verbatim copy; servertest
// (lanes L6/L7) will absorb it.
type capturedRecord struct {
	message string
	attrs   map[string]any
}

type captureHandler struct {
	mu      sync.Mutex
	records []capturedRecord
	notify  chan struct{}
}

func (c *captureHandler) Enabled(context.Context, slog.Level) bool { return true }

func (c *captureHandler) Handle(_ context.Context, r slog.Record) error {
	rec := capturedRecord{message: r.Message, attrs: make(map[string]any)}
	r.Attrs(func(attr slog.Attr) bool {
		captureAttr(rec.attrs, "", attr)
		return true
	})
	c.mu.Lock()
	c.records = append(c.records, rec)
	c.mu.Unlock()
	if c.notify != nil {
		select {
		case c.notify <- struct{}{}:
		default:
		}
	}
	return nil
}

func captureAttr(dst map[string]any, prefix string, attr slog.Attr) {
	key := attr.Key
	if prefix != "" {
		key = prefix + "." + key
	}
	value := attr.Value.Resolve()
	switch value.Kind() {
	case slog.KindGroup:
		for _, child := range value.Group() {
			captureAttr(dst, key, child)
		}
	case slog.KindInt64:
		dst[key] = int(value.Int64())
	case slog.KindUint64:
		dst[key] = int(value.Uint64())
	case slog.KindDuration:
		dst[key] = value.Duration()
	case slog.KindString:
		dst[key] = value.String()
	case slog.KindBool:
		dst[key] = value.Bool()
	case slog.KindTime:
		dst[key] = value.Time()
	case slog.KindAny:
		dst[key] = value.Any()
	default:
		dst[key] = value.Any()
	}
}

func (c *captureHandler) snapshot() []capturedRecord {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]capturedRecord(nil), c.records...)
}

func waitForRecords(t *testing.T, c *captureHandler, n int) []capturedRecord {
	t.Helper()
	if c.notify == nil {
		t.Fatal("capture handler notifier must be initialized")
	}
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	for {
		records := c.snapshot()
		if len(records) >= n {
			return records
		}
		select {
		case <-c.notify:
		case <-deadline.C:
			t.Fatalf("timed out waiting for %d records; saw %d", n, len(c.snapshot()))
		}
	}
}

func (c *captureHandler) WithAttrs([]slog.Attr) slog.Handler { return c }
func (c *captureHandler) WithGroup(string) slog.Handler      { return c }
