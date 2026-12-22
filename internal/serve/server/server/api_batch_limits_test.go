package server

import (
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/stretchr/testify/require"
)

// gatedBatchProvider blocks every model request until release is called (or the
// request is cancelled), so a submitted root stays live for the test.
func gatedBatchProvider() (http.HandlerFunc, func()) {
	gate := make(chan struct{})
	var once sync.Once
	handler := func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case <-gate:
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, batchSSEText("released"))
	}
	return handler, func() { once.Do(func() { close(gate) }) }
}

func batchBinding(roots, parallel int) config.APITokenBinding {
	return config.APITokenBinding{Kind: "batch", Batch: &config.APITokenBatchBinding{MaxRoots: roots, MaxParallel: parallel}}
}

func TestBatchIntakeMaxRootsIsEnforcedWith429AndRetryAfter(t *testing.T) {
	provider, release := gatedBatchProvider()
	f := newBatchFixture(t, provider)
	t.Cleanup(release)
	token := f.token(t, "roots", []string{"read", "run"}, "ask", batchBinding(1, 1))
	first := f.do(t, token, http.MethodPost, "/tasks", map[string]any{"prompt": "one"}).accepted(t)

	over := f.do(t, token, http.MethodPost, "/tasks", map[string]any{"prompt": "two"})
	require.Equal(t, http.StatusTooManyRequests, over.Status, string(over.Body))
	require.Equal(t, "5", over.Header.Get("Retry-After"))

	// An idempotent replay of the live root is not a new root and is not limited.
	keyed := f.do(t, token, http.MethodGet, "/batches/"+first.RootID, nil).batch(t)
	require.False(t, keyed.Done)

	release()
	f.waitBatchDone(t, token, first.RootID)
	f.do(t, token, http.MethodPost, "/tasks", map[string]any{"prompt": "three"}).accepted(t)
}

func TestBatchIntakeLeafBudgetIsSharedAcrossTokens(t *testing.T) {
	provider, release := gatedBatchProvider()
	f := newBatchFixture(t, provider)
	t.Cleanup(release)
	a := f.token(t, "a", []string{"run"}, "ask", batchBinding(2, 4))
	b := f.token(t, "b", []string{"run"}, "ask", batchBinding(2, 4))
	c := f.token(t, "c", []string{"run"}, "ask", batchBinding(2, 4))
	f.do(t, a, http.MethodPost, "/tasks", map[string]any{"prompt": "a"}).accepted(t)
	f.do(t, b, http.MethodPost, "/tasks", map[string]any{"prompt": "b"}).accepted(t)
	over := f.do(t, c, http.MethodPost, "/tasks", map[string]any{"prompt": "c"})
	require.Equal(t, http.StatusTooManyRequests, over.Status, "API leaves together stay under half of the engine slots: %s", over.Body)
	require.NotEmpty(t, over.Header.Get("Retry-After"))
}

func TestBatchIntakeStopCancelsTheRoot(t *testing.T) {
	provider, release := gatedBatchProvider()
	f := newBatchFixture(t, provider)
	t.Cleanup(release)
	token := f.token(t, "stop", []string{"read", "run"}, "ask", config.APITokenBinding{})
	accepted := f.do(t, token, http.MethodPost, "/tasks", map[string]any{"prompt": "long"}).accepted(t)
	stop := f.do(t, token, http.MethodPost, "/batches/"+accepted.RootID+"/stop", nil)
	require.Equal(t, http.StatusAccepted, stop.Status, string(stop.Body))
	done := f.waitBatchDone(t, token, accepted.RootID)
	require.Equal(t, "cancelled", done.State, "the watcher pumped the stop request without any client action")
	release()
}

func TestBatchIntakeWatcherReleasesATerminalRootWithoutAClient(t *testing.T) {
	f := newBatchFixture(t, batchTextProvider("ok"))
	f.service.OutputTTL = 50 * time.Millisecond
	token := f.token(t, "release", []string{"read", "run"}, "ask", config.APITokenBinding{})
	accepted := f.do(t, token, http.MethodPost, "/tasks", map[string]any{"prompt": "p"}).accepted(t)
	owner := serviceSessionID(token2ID(t, f, token))
	deadline := time.NewTimer(30 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		// The watcher removes its entry only after it settled the debt and released the root.
		f.service.Mu.Lock()
		_, watched := f.service.Watching[accepted.RootID]
		f.service.Mu.Unlock()
		if !watched {
			break
		}
		select {
		case <-ticker.C:
		case <-deadline.C:
			require.FailNow(t, "the watcher never finished the root")
		}
	}
	fac, err := f.app.BatchCLIStore()
	require.NoError(t, err)
	debt, err := fac.Store.BatchReactionDebtExists(t.Context(), owner)
	require.NoError(t, err)
	require.False(t, debt, "the server settles the notice debt of an API root")
	done := f.do(t, token, http.MethodGet, "/batches/"+accepted.RootID, nil).batch(t)
	require.True(t, done.Done, "the durable read still answers after the release")
	require.Equal(t, "completed", done.State)
}

const (
	matrixScanItem = `{"id":"scan","matrix":{"lines":[1,3]},"matrix_bind":{"limit":"matrix.lines"},"tool":"view","input":{"file_path":"notes.txt"}}`
	matrixJoinItem = `{"id":"joined","needs":["scan"],"tool":"view","input":{"file_path":"notes.txt"}}`
)

func matrixToken(t *testing.T, f *batchFixture) string {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(f.workspace, "notes.txt"),
		[]byte("alpha-line\nbravo-line\ncharlie-line\ndelta-line\n"), 0o600))
	return f.token(t, "matrix", []string{"read", "run"}, "ask", config.APITokenBinding{Kind: "batch", Batch: &config.APITokenBatchBinding{Tools: []string{"view"}, MaxRoots: 2, MaxParallel: 2}})
}

// matrixWide is one template of a times b rows.
func matrixWide(a, b int) string {
	axis := func(n int) string {
		values := make([]string, n)
		for i := range values {
			values[i] = strconv.Itoa(i + 1)
		}
		return "[" + strings.Join(values, ",") + "]"
	}
	return `{"id":"wide","matrix":{"a":` + axis(a) + `,"b":` + axis(b) + `},"tool":"view","input":{"file_path":"notes.txt"}}`
}

// matrixNodes indexes task nodes by item_id, and by item_id#row for a family.
func matrixNodes(batch apiBatch) map[string]apiBatchNode {
	nodes := map[string]apiBatchNode{}
	for _, node := range batch.Nodes {
		if node.Kind != "task" {
			continue
		}
		key := node.ItemID
		if node.MatrixRow > 0 {
			key += "#" + strconv.Itoa(node.MatrixRow)
		}
		nodes[key] = node
	}
	return nodes
}

// A family whose rows all complete joins; one with a skipped row does not.
// Fails if apiBatchNodeDTO stops setting MatrixRow/MatrixValues, or if the
// submit body hash in APIBatchService.submit drops `body+`.
func TestBatchIntakeMatrixJoinedAndMixedFamilies(t *testing.T) {
	f := newBatchFixture(t, batchTextProvider("ok"))
	token := matrixToken(t, f)
	body := `{"mode":"parallel","items":[` + matrixScanItem + `,` + matrixJoinItem + `,
		{"id":"pick","matrix":{"flag":[true,false]},"if":"matrix.flag","tool":"view","input":{"file_path":"notes.txt"}},
		{"id":"after","needs":["pick"],"tool":"view","input":{"file_path":"notes.txt"}},
		{"id":"report","needs":["pick"],"if":"always() && needs.pick.result == 'skipped'","tool":"view","input":{"file_path":"notes.txt"}}]}`
	accepted := f.do(t, token, http.MethodPost, "/batches", body, "Idempotency-Key", "matrix-key").accepted(t)

	replay := f.do(t, token, http.MethodPost, "/batches", body, "Idempotency-Key", "matrix-key").accepted(t)
	require.True(t, replay.Replayed)
	require.Equal(t, accepted.RootID, replay.RootID)
	other := f.do(t, token, http.MethodPost, "/batches", strings.Replace(body, `[1,3]`, `[1,2]`, 1), "Idempotency-Key", "matrix-key")
	require.Equal(t, http.StatusUnprocessableEntity, other.Status, "another matrix is another body: %s", other.Body)

	done := f.waitBatchDone(t, token, accepted.RootID)
	require.Len(t, done.Nodes, 8, "root, two rows of scan, two of pick, three consumers")
	nodes := matrixNodes(done)
	for key, state := range map[string]string{
		"scan#1": "completed", "scan#2": "completed", "joined": "completed",
		"pick#1": "completed", "pick#2": "skipped", "after": "skipped", "report": "completed",
	} {
		require.Equal(t, state, nodes[key].State, "%s: %+v", key, done.Nodes)
	}
	require.JSONEq(t, `{"lines":1}`, string(nodes["scan#1"].MatrixValues))
	require.JSONEq(t, `{"lines":3}`, string(nodes["scan#2"].MatrixValues))
	require.JSONEq(t, `{"flag":false}`, string(nodes["pick#2"].MatrixValues))
	require.Zero(t, nodes["joined"].MatrixRow)
	for key, lines := range map[string][2]string{"scan#1": {"alpha-line", "bravo-line"}, "scan#2": {"charlie-line", "delta-line"}} {
		require.NotNil(t, nodes[key].Output, key)
		require.Contains(t, *nodes[key].Output, lines[0], key)
		require.NotContains(t, *nodes[key].Output, lines[1], key)
	}

	// Every row got the server's limit, and the typed client sees the rows.
	var unlimited int
	require.NoError(t, f.app.DB().QueryRowContext(t.Context(),
		`SELECT count(*) FROM batch_nodes WHERE kind = 'task' AND timeout_ns != ?`, int64(30*time.Minute)).Scan(&unlimited))
	require.Zero(t, unlimited)
	typed, err := f.apiClient(t, token).GetBatch(t.Context(), accepted.RootID)
	require.NoError(t, err)
	rows := 0
	for _, node := range typed.Nodes {
		if node.MatrixRow > 0 {
			rows++
			require.NotEmpty(t, node.MatrixValues)
		}
	}
	require.Equal(t, 4, rows)
}

// 64 rows and the root are one node over the served limit. Fails if
// BatchIntakeMaxNodes is raised.
func TestBatchIntakeMatrixOverTheNodeLimitStoresNothing(t *testing.T) {
	f := newBatchFixture(t, batchTextProvider("ok"))
	token := matrixToken(t, f)
	over := f.do(t, token, http.MethodPost, "/batches", `{"mode":"parallel","items":[`+matrixWide(8, 8)+`]}`)
	require.Equal(t, http.StatusBadRequest, over.Status, string(over.Body))
	require.Contains(t, string(over.Body), "more than 64 nodes")
	var stored int
	require.NoError(t, f.app.DB().QueryRowContext(t.Context(), `SELECT count(*) FROM batch_nodes`).Scan(&stored))
	require.Zero(t, stored)
}

// Add appends a whole new family, counts its rows against the live tree, never
// grows a sealed one and refuses a sequential target. Fails if add stops adding
// fragmentNodes to the live node count, or bindSiblings stops marking the items
// of a sequential parent.
func TestBatchIntakeMatrixAdd(t *testing.T) {
	provider, release := gatedBatchProvider()
	f := newBatchFixture(t, provider)
	t.Cleanup(release)
	token := matrixToken(t, f)
	hold := `{"tool":"agent","input":{"prompt":"hold for Add"}}`
	root := f.do(t, token, http.MethodPost, "/batches", `{"mode":"parallel","items":[`+hold+`]}`).accepted(t).RootID
	sequential := f.do(t, token, http.MethodPost, "/batches", `{"mode":"sequential","items":[`+hold+`]}`).accepted(t).RootID
	add := func(target, fragment string) batchResponse {
		return f.do(t, token, http.MethodPost, "/batches/"+target+"/nodes/"+target+"/add", "["+fragment+"]")
	}

	first := add(root, matrixScanItem+","+matrixJoinItem)
	require.Equal(t, http.StatusAccepted, first.Status, string(first.Body))
	for name, tc := range map[string]struct{ target, fragment, want string }{
		"sealed family":     {root, matrixScanItem, "duplicate_name"},
		"over the limit":    {root, matrixWide(6, 10), "would reach 65 nodes, limit is 64"},
		"sequential parent": {sequential, matrixScanItem, "invalid_placement"},
	} {
		refused := add(tc.target, tc.fragment)
		require.Equal(t, http.StatusBadRequest, refused.Status, "%s: %s", name, refused.Body)
		require.Contains(t, string(refused.Body), tc.want, name)
	}
	require.Len(t, f.do(t, token, http.MethodGet, "/batches/"+sequential, nil).batch(t).Nodes, 2)

	release()
	f.waitBatchDone(t, token, sequential)
	done := f.waitBatchDone(t, token, root)
	require.Len(t, done.Nodes, 5, "root, the held step, two rows and the consumer")
	nodes := matrixNodes(done)
	for _, key := range []string{"scan#1", "scan#2", "joined"} {
		require.Equal(t, "completed", nodes[key].State, "%s: %+v", key, done.Nodes)
	}
}

// The served parser stops at the node ceiling's worth of rows, on create and on
// Add, instead of expanding the whole document, and stores nothing. Fails if
// SpecWithAgentDepth passes logic.MaxItems again (the refusal then comes from
// the node policy, after every row was built).
func TestBatchIntakeMatrixStopsExpandingAtTheNodeCeiling(t *testing.T) {
	f := newBatchFixture(t, batchTextProvider("ok"))
	token := matrixToken(t, f)
	two := matrixWide(8, 8) + "," + strings.Replace(matrixWide(8, 8), `"wide"`, `"wider"`, 1)
	for route, body := range map[string]string{
		"/batches":               `{"mode":"parallel","items":[` + two + `]}`,
		"/batches/r/nodes/n/add": "[" + two + "]",
	} {
		over := f.do(t, token, http.MethodPost, route, body)
		require.Equal(t, http.StatusBadRequest, over.Status, "%s: %s", route, over.Body)
		require.Contains(t, string(over.Body), "limit_items", route)
		require.Contains(t, string(over.Body), "items[1].matrix", route)
	}
	var stored int
	require.NoError(t, f.app.DB().QueryRowContext(t.Context(), `SELECT count(*) FROM batch_nodes`).Scan(&stored))
	require.Zero(t, stored)
}

// The served intake takes env on the batch and on a leaf, an appended item
// reads the root's, and an unknown key is the request's fault. Fails if the
// intake policy or the Add route drops an env.
func TestBatchIntakeEnv(t *testing.T) {
	provider, release := gatedBatchProvider()
	f := newBatchFixture(t, provider)
	t.Cleanup(release)
	token := matrixToken(t, f)
	view := func(id, condition, extra string) string {
		return `{"id":"` + id + `","if":"` + condition + `",` + extra + `"tool":"view","input":{"file_path":"notes.txt"}}`
	}
	root := f.do(t, token, http.MethodPost, "/batches", `{"mode":"parallel","env":{"target":"staging"},"items":[`+
		`{"tool":"agent","input":{"prompt":"hold for Add"}},`+
		view("root_default", "env.target == 'staging'", "")+`,`+
		view("shadowed", "env.target == 'prod'", `"env":{"target":"prod"},`)+`]}`).accepted(t).RootID
	add := func(items string) batchResponse {
		return f.do(t, token, http.MethodPost, "/batches/"+root+"/nodes/"+root+"/add", "["+items+"]")
	}
	added := add(view("added", "env.target == 'staging'", "") + "," +
		view("added_shadow", "env.target == 'staging'", `"env":{"target":"dev"},`))
	require.Equal(t, http.StatusAccepted, added.Status, string(added.Body))
	unknown := add(view("lost", "env.absent == ''", ""))
	require.Equal(t, http.StatusBadRequest, unknown.Status, string(unknown.Body))
	require.Contains(t, string(unknown.Body), "unknown_env")

	release()
	done := f.waitBatchDone(t, token, root)
	nodes := matrixNodes(done)
	for key, state := range map[string]string{
		"root_default": "completed", "shadowed": "completed", "added": "completed", "added_shadow": "skipped",
	} {
		require.Equal(t, state, nodes[key].State, "%s: %+v", key, done.Nodes)
	}
}
