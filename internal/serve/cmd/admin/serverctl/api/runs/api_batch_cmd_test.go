package apiruns_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/serve/client/apiclient"
)

// fakeBatchServer speaks the real wire shapes of the batch routes
// (internal/server/api_batch_handlers.go); the client side of those shapes is
// checked against the production listener in internal/server.
type fakeBatchServer struct {
	*httptest.Server
	mu      sync.Mutex
	calls   []fakeBatchCall
	batches []string // consumed per GET /batches/r1; the last one repeats
}

type fakeBatchCall struct{ Method, Path, Body, Key string }

func newFakeBatchServer(t *testing.T, batches ...string) *fakeBatchServer {
	t.Helper()
	previous := apiclient.BatchPollInterval
	apiclient.BatchPollInterval = 10 * time.Millisecond
	t.Cleanup(func() { apiclient.BatchPollInterval = previous })
	f := &fakeBatchServer{batches: batches}
	f.Server = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.Close)
	return f
}

func (f *fakeBatchServer) seen(method, pathSuffix string) []fakeBatchCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []fakeBatchCall
	for _, call := range f.calls {
		if call.Method == method && strings.HasSuffix(call.Path, pathSuffix) {
			out = append(out, call)
		}
	}
	return out
}

func (f *fakeBatchServer) nextBatch() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.batches) == 0 {
		return batchJSON("running", false)
	}
	body := f.batches[0]
	if len(f.batches) > 1 {
		f.batches = f.batches[1:]
	}
	return body
}

func (f *fakeBatchServer) serve(w http.ResponseWriter, r *http.Request) {
	raw, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	f.calls = append(f.calls, fakeBatchCall{r.Method, r.URL.Path, string(raw), r.Header.Get("Idempotency-Key")})
	f.mu.Unlock()
	path := strings.TrimPrefix(r.URL.Path, "/api/v1")
	switch {
	case r.Method == http.MethodPost && (path == "/tasks" || path == "/batches"):
		writeFakeJSON(w, http.StatusAccepted, `{"root_id":"r1","state":"pending"}`)
	case r.Method == http.MethodGet && path == "/batches/r1":
		writeFakeJSON(w, http.StatusOK, f.nextBatch())
	case r.Method == http.MethodPost && strings.HasSuffix(path, "/stop"):
		writeFakeJSON(w, http.StatusAccepted, `{"request_id":"q1","state":"queued"}`)
	case r.Method == http.MethodPost && strings.HasSuffix(path, "/answer"):
		writeFakeJSON(w, http.StatusAccepted, `{"node_id":"r1.1","delivered":true}`)
	default:
		w.Header().Set("Content-Type", "application/problem+json")
		writeFakeJSON(w, http.StatusNotFound, `{"type":"about:blank","title":"Not Found","status":404,"detail":"batch not found"}`)
	}
}

func runBatchInProcess(t *testing.T, f *fakeBatchServer, args ...string) (int, string, string) {
	t.Helper()
	return runInProcess(t, f.URL, args...)
}

func batchJSON(state string, done bool, nodes ...string) string {
	if len(nodes) == 0 {
		nodes = []string{taskNodeJSON("r1.1", 1, state, "")}
	}
	return fmt.Sprintf(`{"root_id":"r1","state":%q,"done":%t,"created_at":1,"updated_at":2,"nodes":[{"id":"r1","kind":"batch","ordinal":0,"state":%q},%s]}`, state, done, state, strings.Join(nodes, ","))
}

func taskNodeJSON(id string, ordinal int, state, extra string) string {
	if extra != "" {
		extra = "," + extra
	}
	return fmt.Sprintf(`{"id":%q,"parent_id":"r1","kind":"task","ordinal":%d,"state":%q,"tool":"agent","child_session_id":"child-%s"%s}`, id, ordinal, state, id, extra)
}

func TestAPICLITaskWaitsAndPrintsTheOutput(t *testing.T) {
	f := newFakeBatchServer(t, batchJSON("running", false), batchJSON("completed", true, taskNodeJSON("r1.1", 1, "completed", `"output":"the answer\n"`)))
	code, stdout, stderr := runBatchInProcess(t, f, "task", "--resume", "child-0", "--task-timeout", "90s", "say hi")
	if code != 0 || stdout != "the answer\n" || stderr != "" {
		t.Fatalf("code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
	posts := f.seen(http.MethodPost, "/tasks")
	if len(posts) != 1 {
		t.Fatalf("task submissions = %d", len(posts))
	}
	var sent apiclient.TaskRequest
	if err := json.Unmarshal([]byte(posts[0].Body), &sent); err != nil {
		t.Fatalf("task body %q: %v", posts[0].Body, err)
	}
	if sent != (apiclient.TaskRequest{Prompt: "say hi", ResumeSessionID: "child-0", TimeoutSeconds: 90}) {
		t.Fatalf("task request = %#v", sent)
	}
	if !strings.HasPrefix(posts[0].Key, "rushapi-") {
		t.Fatalf("a task submission carries a generated idempotency key, got %q", posts[0].Key)
	}
}

func TestAPICLITaskNoWaitPrintsOnlyTheRoot(t *testing.T) {
	f := newFakeBatchServer(t)
	code, stdout, stderr := runBatchInProcess(t, f, "task", "--no-wait", "go")
	if code != 0 || stdout != "r1\n" || stderr != "" {
		t.Fatalf("code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
	if got := f.seen(http.MethodGet, "/batches/r1"); len(got) != 0 {
		t.Fatalf("--no-wait read the batch %d times", len(got))
	}
}

func TestAPICLITaskAndBatchNoWaitJSONPrintTheAcceptedObject(t *testing.T) {
	f := newFakeBatchServer(t, `{"root_id":"r1","state":"pending"}`)
	code, stdout, stderr := runBatchInProcess(t, f, "task", "--no-wait", "--json", "go")
	if code != 0 || stderr != "" {
		t.Fatalf("task code=%d stderr=%q", code, stderr)
	}
	var accepted apiclient.BatchAccepted
	if err := json.Unmarshal([]byte(stdout), &accepted); err != nil {
		t.Fatalf("task --json --no-wait %q does not decode: %v", stdout, err)
	}
	if accepted != (apiclient.BatchAccepted{RootID: "r1", State: "pending"}) {
		t.Fatalf("task accepted object = %#v", accepted)
	}

	path := filepath.Join(t.TempDir(), "spec.json")
	spec := `{"mode":"parallel","items":[{"tool":"agent","input":{"prompt":"a"}}]}`
	if err := os.WriteFile(path, []byte(spec), 0o600); err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr = runBatchInProcess(t, f, "batch", "run", path, "--no-wait", "--json")
	if code != 0 || stderr != "" {
		t.Fatalf("batch code=%d stderr=%q", code, stderr)
	}
	accepted = apiclient.BatchAccepted{}
	if err := json.Unmarshal([]byte(stdout), &accepted); err != nil {
		t.Fatalf("batch --json --no-wait %q does not decode: %v", stdout, err)
	}
	if accepted != (apiclient.BatchAccepted{RootID: "r1", State: "pending"}) {
		t.Fatalf("batch accepted object = %#v", accepted)
	}
	if got := f.seen(http.MethodGet, "/batches/r1"); len(got) != 0 {
		t.Fatalf("--json --no-wait read the batch %d times", len(got))
	}
}

func TestAPICLIBatchRunSubmitsTheSpecVerbatimAndLabelsMultipleNodes(t *testing.T) {
	spec := `{"batch":{"mode":"parallel","items":[{"task":{"tool":"agent","input":{"prompt":"a"}}}]}}`
	path := filepath.Join(t.TempDir(), "spec.json")
	if err := os.WriteFile(path, []byte(spec), 0o600); err != nil {
		t.Fatal(err)
	}
	two := batchJSON("completed", true, taskNodeJSON("r1.2", 2, "completed", `"output":"second"`), taskNodeJSON("r1.1", 1, "completed", `"output":"first\n\n\n"`))
	f := newFakeBatchServer(t, two)
	code, stdout, stderr := runBatchInProcess(t, f, "batch", "run", path)
	if code != 0 || stderr != "" {
		t.Fatalf("code=%d stderr=%q", code, stderr)
	}
	if want := "== r1.1 ==\nfirst\n== r1.2 ==\nsecond\n"; stdout != want {
		t.Fatalf("stdout = %q, want task nodes in execution order with headers %q", stdout, want)
	}
	posts := f.seen(http.MethodPost, "/batches")
	if len(posts) != 1 || posts[0].Body != spec {
		t.Fatalf("posts = %#v, want the spec sent as is", posts)
	}
}

func TestAPICLIBatchRunSpecErrors(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "absent.json")
	empty := filepath.Join(t.TempDir(), "empty.json")
	if err := os.WriteFile(empty, []byte("  \n"), 0o600); err != nil {
		t.Fatal(err)
	}
	notJSON := filepath.Join(t.TempDir(), "bad.json")
	if err := os.WriteFile(notJSON, []byte("{nope"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct{ path, want string }{
		"missing file": {missing, "open batch spec"},
		"empty file":   {empty, "batch spec is empty"},
		"not json":     {notJSON, "not valid JSON"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFakeBatchServer(t)
			code, _, stderr := runBatchInProcess(t, f, "batch", "run", tc.path)
			if code != 2 || !strings.Contains(stderr, tc.want) {
				t.Fatalf("code=%d stderr=%q, want exit 2 with %q", code, stderr, tc.want)
			}
			if len(f.seen(http.MethodPost, "/batches")) != 0 {
				t.Fatal("a refused spec must not be submitted")
			}
		})
	}
}

func TestAPICLIHeldQuestionExitsSixWithTheAnswerCommand(t *testing.T) {
	held := batchJSON("running", false, taskNodeJSON("r1.1", 1, "running", `"awaiting_answer":true,"question":"Which port?","token":"1","sequence":"2","route_revision":"3"`))
	f := newFakeBatchServer(t, held)
	code, _, stderr := runBatchInProcess(t, f, "task", "ask me")
	if code != 6 {
		t.Fatalf("code=%d stderr=%q", code, stderr)
	}
	for _, want := range []string{"question pending on node r1.1: Which port?", `rush api batch answer r1 r1.1 "<text>" --token 1 --sequence 2 --route-revision 3`} {
		if !strings.Contains(stderr, want) {
			t.Fatalf("stderr %q lacks %q", stderr, want)
		}
	}
}

func TestAPICLIFailedBatchExitsOneAndNamesTheNode(t *testing.T) {
	failed := batchJSON("failed", true, taskNodeJSON("r1.1", 1, "failed", `"outcome_code":"provider_error","outcome_summary":"model refused"`))
	f := newFakeBatchServer(t, failed)
	code, _, stderr := runBatchInProcess(t, f, "batch", "wait", "r1")
	if code != 1 {
		t.Fatalf("code=%d stderr=%q", code, stderr)
	}
	for _, want := range []string{"batch r1 failed", "node r1.1 failed provider_error model refused"} {
		if !strings.Contains(stderr, want) {
			t.Fatalf("stderr %q lacks %q", stderr, want)
		}
	}
}

func TestAPICLIInterruptStopsTheRemoteBatchAndExits130(t *testing.T) {
	f := newFakeBatchServer(t, batchJSON("running", false))
	interrupt := interruptHarness(t)
	go func() {
		waitForBatchCall(t, f, http.MethodGet, "/batches/r1")
		interrupt()
	}()
	code, _, stderr := runBatchInProcess(t, f, "task", "long job")
	if code != 130 {
		t.Fatalf("exit %d, want 130; stderr=%q", code, stderr)
	}
	if got := f.seen(http.MethodPost, "/batches/r1/stop"); len(got) != 1 {
		t.Fatalf("remote stop calls = %d, want 1", len(got))
	}
}

func waitForBatchCall(t *testing.T, f *fakeBatchServer, method, suffix string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if len(f.seen(method, suffix)) > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Errorf("fake never saw %s %s", method, suffix)
}

func TestAPICLIBatchWaitInterruptLeavesTheBatchRunning(t *testing.T) {
	f := newFakeBatchServer(t, batchJSON("running", false))
	interrupt := interruptHarness(t)
	go func() {
		waitForBatchCall(t, f, http.MethodGet, "/batches/r1")
		interrupt()
	}()
	code, _, stderr := runBatchInProcess(t, f, "batch", "wait", "r1")
	if code != 130 {
		t.Fatalf("exit %d, want 130; stderr=%q", code, stderr)
	}
	if got := f.seen(http.MethodPost, "/stop"); len(got) != 0 {
		t.Fatalf("wait must not stop a batch it did not submit, saw %d stop calls", len(got))
	}
}

func TestAPICLIBatchShowOutputStopAnswer(t *testing.T) {
	done := batchJSON("completed", true, taskNodeJSON("r1.1", 1, "completed", `"output":"out one","output_status":"available"`), taskNodeJSON("r1.2", 2, "completed", `"output_status":"expired","output_expired":true,"outcome_code":"ok","outcome_summary":"done"`))
	f := newFakeBatchServer(t, done)

	code, stdout, stderr := runBatchInProcess(t, f, "batch", "show", "r1")
	if code != 0 || stderr != "" || !strings.Contains(stdout, "batch r1 completed") || !strings.Contains(stdout, "child-r1.1") {
		t.Fatalf("show code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
	code, stdout, _ = runBatchInProcess(t, f, "batch", "show", "r1", "--json")
	if code != 0 || !strings.Contains(stdout, `"root_id":"r1"`) {
		t.Fatalf("show --json code=%d stdout=%q", code, stdout)
	}

	code, stdout, stderr = runBatchInProcess(t, f, "batch", "output", "r1")
	if code != 0 || !strings.Contains(stdout, "== r1.1 ==\nout one\n") || !strings.Contains(stderr, "output of node r1.2 is expired") {
		t.Fatalf("output code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
	code, stdout, _ = runBatchInProcess(t, f, "batch", "output", "r1", "r1.1")
	if code != 0 || stdout != "out one\n" {
		t.Fatalf("single node output code=%d stdout=%q", code, stdout)
	}
	code, _, stderr = runBatchInProcess(t, f, "batch", "output", "r1", "r1.9")
	if code != 4 || !strings.Contains(stderr, "node r1.9 not found") {
		t.Fatalf("unknown node code=%d stderr=%q", code, stderr)
	}

	code, stdout, _ = runBatchInProcess(t, f, "batch", "stop", "r1")
	if code != 0 || stdout != "stop queued\n" || len(f.seen(http.MethodPost, "/batches/r1/stop")) != 1 {
		t.Fatalf("stop code=%d stdout=%q", code, stdout)
	}
	code, _, _ = runBatchInProcess(t, f, "batch", "stop", "r1", "r1.1")
	if code != 0 || len(f.seen(http.MethodPost, "/batches/r1/nodes/r1.1/stop")) != 1 {
		t.Fatalf("node stop code=%d", code)
	}
	code, stdout, _ = runBatchInProcess(t, f, "batch", "answer", "r1", "r1.1", "8080")
	answers := f.seen(http.MethodPost, "/batches/r1/nodes/r1.1/answer")
	if code != 0 || stdout != "answered r1.1\n" || len(answers) != 1 || answers[0].Body != `{"text":"8080"}` {
		t.Fatalf("answer code=%d stdout=%q answers=%#v", code, stdout, answers)
	}
}

// Matrix rows share item_id, so the table names row and values; --json keeps
// the wire fields. Fails if apiBatchNodeRows stops renaming the row, or the
// client type drops matrix_values.
func TestAPICLIBatchShowTellsMatrixRowsApart(t *testing.T) {
	f := newFakeBatchServer(t, batchJSON("completed", true,
		taskNodeJSON("r1.1", 1, "completed", `"item_id":"scan","matrix_row":1,"matrix_values":{"lines":1}`),
		taskNodeJSON("r1.2", 2, "completed", `"item_id":"scan","matrix_row":2,"matrix_values":{"lines":3}`)))
	code, stdout, stderr := runBatchInProcess(t, f, "batch", "show", "r1")
	if code != 0 || !strings.Contains(stdout, "ITEM_ID") || !strings.Contains(stdout, `scan#1 {"lines":1}`) || !strings.Contains(stdout, `scan#2 {"lines":3}`) {
		t.Fatalf("show code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
	code, stdout, _ = runBatchInProcess(t, f, "batch", "show", "r1", "--json")
	if code != 0 || !strings.Contains(stdout, `"item_id":"scan"`) || !strings.Contains(stdout, `"matrix_row":2,"matrix_values":{"lines":3}`) {
		t.Fatalf("show --json code=%d stdout=%q", code, stdout)
	}
}

func TestAPICLIBatchUnknownRootExitsFour(t *testing.T) {
	f := newFakeBatchServer(t)
	code, _, _ := runBatchInProcess(t, f, "batch", "show", "ghost")
	if code != 4 {
		t.Fatalf("exit %d, want 4 for an unknown root", code)
	}
}

func TestAPICLITaskRejectsANegativeTaskTimeout(t *testing.T) {
	f := newFakeBatchServer(t)
	code, _, stderr := runBatchInProcess(t, f, "task", "--task-timeout", "-1s", "x")
	if code != 2 || !strings.Contains(stderr, "must not be negative") {
		t.Fatalf("code=%d stderr=%q", code, stderr)
	}
	if len(f.seen(http.MethodPost, "/tasks")) != 0 {
		t.Fatal("a refused task must not be submitted")
	}
}

func TestAPICLIBatchOutputDistinguishesEveryStatus(t *testing.T) {
	done := batchJSON("running", false,
		taskNodeJSON("r1.1", 1, "completed", `"output":"line one\nline two","output_status":"available"`),
		taskNodeJSON("r1.2", 2, "completed", `"output":"","output_status":"available"`),
		taskNodeJSON("r1.3", 3, "completed", `"output_status":"expired","outcome_code":"ok","outcome_summary":"gone"`),
		taskNodeJSON("r1.4", 4, "running", `"output_status":"running"`),
		taskNodeJSON("r1.5", 5, "pending", `"output_status":"not_started"`),
		taskNodeJSON("r1.6", 6, "completed", `"output_status":"unavailable"`),
	)
	f := newFakeBatchServer(t, done)

	code, stdout, stderr := runBatchInProcess(t, f, "batch", "output", "r1")
	if code != 0 {
		t.Fatalf("code=%d stderr=%q", code, stderr)
	}
	// The known-empty available node r1.2 keeps its header and prints no bytes.
	if stdout != "== r1.1 ==\nline one\nline two\n== r1.2 ==\n" {
		t.Fatalf("available output keeps its legacy newline shape, got %q", stdout)
	}
	for _, want := range []string{
		"output of node r1.3 is expired (outcome: ok gone)",
		"output of node r1.4 is running",
		"output of node r1.5 is not started",
		"output of node r1.6 is unavailable",
	} {
		if !strings.Contains(stderr, want) {
			t.Fatalf("stderr %q misses %q", stderr, want)
		}
	}
	if strings.Contains(stderr, "has expired") || strings.Contains(stderr, "r1.6 is expired") {
		t.Fatalf("unavailable must not be mislabeled expired: %q", stderr)
	}

	// An empty available output prints exactly nothing, not a newline.
	code, stdout, stderr = runBatchInProcess(t, f, "batch", "output", "r1", "r1.2")
	if code != 0 || stdout != "" || stderr != "" {
		t.Fatalf("empty available output code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}

	// --json projects field presence faithfully: an available empty output
	// carries the literal "output":"", an expired node has no output at all.
	code, stdout, _ = runBatchInProcess(t, f, "batch", "output", "r1", "--json")
	if code != 0 {
		t.Fatalf("--json code=%d", code)
	}
	var nodes []apiclient.BatchNode
	if err := json.Unmarshal([]byte(stdout), &nodes); err != nil {
		t.Fatalf("--json output %q does not decode: %v", stdout, err)
	}
	if !strings.Contains(stdout, `"output":""`) {
		t.Fatalf("--json must carry the literal empty output: %q", stdout)
	}
	for _, node := range nodes {
		if node.ID == "r1.2" {
			if node.Output == nil {
				t.Fatalf("r1.2: an available empty output must stay explicitly present")
			}
			if *node.Output != "" {
				t.Fatalf("r1.2 output %q, want empty", *node.Output)
			}
		}
		if node.ID == "r1.3" {
			if node.Output != nil {
				t.Fatalf("r1.3: an expired node must have no output member, got %q", *node.Output)
			}
			if node.OutputStatus != "expired" {
				t.Fatalf("r1.3 status %q, want expired", node.OutputStatus)
			}
		}
	}
	// The expired node's raw JSON object contains no output key at all.
	var raws []json.RawMessage
	if err := json.Unmarshal([]byte(stdout), &raws); err != nil {
		t.Fatalf("--json output %q is not a JSON array: %v", stdout, err)
	}
	var obj map[string]json.RawMessage
	for _, raw := range raws {
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(raw, &fields); err != nil {
			t.Fatalf("node object %q does not decode: %v", raw, err)
		}
		var id string
		if err := json.Unmarshal(fields["id"], &id); err != nil {
			t.Fatalf("node object %q has no usable id: %v", raw, err)
		}
		if id == "r1.3" {
			obj = fields
		}
	}
	if obj == nil {
		t.Fatalf("--json output %q lacks the r1.3 object", stdout)
	}
	if _, ok := obj["output"]; ok {
		t.Fatalf("expired node must omit output, got member %q", obj["output"])
	}
	code, stdout, _ = runBatchInProcess(t, f, "batch", "output", "r1", "r1.4")
	if code != 0 || strings.Contains(stdout, "running") {
		t.Fatalf("a running node prints no output: code=%d stdout=%q", code, stdout)
	}
}

// The answer command keeps the codes of the local batch answer.
func TestAPICLIBatchAnswerExitCodes(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		detail string
		want   int
	}{
		{"stale or conflicting", http.StatusConflict, "the question identity is stale", 7},
		{"no current question", http.StatusConflict, apiclient.BatchNoQuestionDetail, 1},
		{"answer lost with its process", http.StatusConflict, apiclient.BatchAnswerLostDetail, 8},
		{"cannot be taken", http.StatusServiceUnavailable, "", 8},
		{"unknown", http.StatusNotFound, "batch not found", 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/problem+json")
				w.WriteHeader(tc.status)
				_, _ = fmt.Fprintf(w, `{"type":"about:blank","status":%d,"detail":%q}`, tc.status, tc.detail)
			}))
			t.Cleanup(server.Close)
			code, _, stderr := runInProcess(t, server.URL, "batch", "answer", "r1", "r1.1", "8080")
			if code != tc.want {
				t.Fatalf("exit %d, want %d (stderr %q)", code, tc.want, stderr)
			}
		})
	}
}

// The identity flags send the answer to the exact route, and delivered is the
// server's own value on both routes.
func TestAPICLIBatchAnswerReportsTheServerDelivery(t *testing.T) {
	const lost = apiclient.BatchAnswerLostDetail
	identity := []string{"--token", "1", "--sequence", "2", "--route-revision", "3"}
	exactBody := `{"token":"1","sequence":"2","route_revision":"3","text":"8080"}`
	for _, tc := range []struct {
		name, reply, path, query, body, stdout string
		flags                                  []string
		delivered                              bool
	}{
		{"exact delivered", `{"accepted":true,"delivered":true}`, "/answer-exact", "wait=20", exactBody, "answered r1.1\n", identity, true},
		{"exact pending", `{"accepted":true,"delivered":false}`, "/answer-exact", "wait=20", exactBody, "answer to r1.1 saved, not delivered yet\n", identity, false},
		{"exact lost", `{"accepted":true,"delivered":false,"detail":"` + lost + `"}`, "/answer-exact", "wait=20", exactBody, "", identity, false},
		{"text pending", `{"node_id":"r1.1","delivered":false}`, "/answer", "", `{"text":"8080"}`, "answer to r1.1 saved, not delivered yet\n", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var calls []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				raw, _ := io.ReadAll(r.Body)
				mu.Lock()
				calls = append(calls, r.URL.Path+"?"+r.URL.RawQuery+" "+string(raw))
				mu.Unlock()
				writeFakeJSON(w, http.StatusAccepted, tc.reply)
			}))
			t.Cleanup(server.Close)
			args := append([]string{"batch", "answer", "r1", "r1.1", "8080"}, tc.flags...)
			wantCode, wantErr := 0, ""
			if tc.name == "exact lost" {
				wantCode, wantErr = 8, "r1.1: "+lost
			}
			code, stdout, stderr := runInProcess(t, server.URL, args...)
			if code != 0 { // The bare api tree, unlike rush itself, prints its usage on an error.
				stdout, _, _ = strings.Cut(stdout, "Usage:")
			}
			if code != wantCode || stdout != tc.stdout || !strings.Contains(stderr, wantErr) {
				t.Fatalf("code=%d stdout=%q stderr=%q", code, stdout, stderr)
			}
			code, stdout, stderr = runInProcess(t, server.URL, append(args, "--json")...)
			var printed struct {
				Delivered bool `json:"delivered"`
			}
			if err := json.NewDecoder(strings.NewReader(stdout)).Decode(&printed); code != wantCode || err != nil || printed.Delivered != tc.delivered {
				t.Fatalf("code=%d stdout=%q stderr=%q err=%v", code, stdout, stderr, err)
			}
			want := "/api/v1/batches/r1/nodes/r1.1" + tc.path + "?" + tc.query + " " + tc.body
			mu.Lock()
			defer mu.Unlock()
			if len(calls) != 2 || calls[0] != want {
				t.Fatalf("calls=%q, want %q twice", calls, want)
			}
		})
	}
}

// Fails if the 428 of a stored question loses its usage exit code and the
// hint that names the flags.
func TestAPICLIBatchAnswerWithoutIdentityOnAStoredQuestion(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/problem+json")
		writeFakeJSON(w, http.StatusPreconditionRequired, `{"type":"about:blank","title":"Precondition Required","status":428,"detail":"the answer text carries no exact question identity"}`)
	}))
	t.Cleanup(server.Close)
	code, _, stderr := runInProcess(t, server.URL, "batch", "answer", "r1", "r1.1", "8080")
	if code != 2 || !strings.Contains(stderr, "--route-revision") || !strings.Contains(stderr, "rush api batch show r1 --json") {
		t.Fatalf("code=%d stderr=%q", code, stderr)
	}
}

func TestAPICLIBatchAnswerRefusesAPartialIdentity(t *testing.T) {
	f := newFakeBatchServer(t)
	code, _, stderr := runBatchInProcess(t, f, "batch", "answer", "r1", "r1.1", "8080", "--token", "1", "--sequence", "1")
	if code != 2 || !strings.Contains(stderr, "give all three or none") {
		t.Fatalf("code=%d stderr=%q", code, stderr)
	}
	if len(f.seen(http.MethodPost, "")) != 0 {
		t.Fatal("a partial identity must not be sent")
	}
}
