package treee2etest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

// batchJSON is the --json result of `batch run` and `batch resume`.
type batchJSON struct {
	Root      string `json:"root_id"`
	Owner     string `json:"owner_session_id"`
	State     string `json:"state"`
	Questions []struct {
		Node     string `json:"node_id"`
		Token    string `json:"token"`
		Sequence string `json:"sequence"`
		Revision string `json:"route_revision"`
		Text     string `json:"question_text"`
	} `json:"questions"`
}

// exit runs rush and returns its exit code and both outputs.
func (f *fixture) exit(t *testing.T, stdin string, args ...string) (int, string, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	cmd, stdout, stderr := f.command(t, ctx, args...)
	cmd.Stdin = strings.NewReader(stdin)
	err := cmd.Run()
	require.NoError(t, ctx.Err(), "rush %v hung\nstdout: %s\nstderr: %s", args, stdout, stderr)
	var failed *exec.ExitError
	if errors.As(err, &failed) {
		return failed.ExitCode(), stdout.String(), stderr.String()
	}
	require.NoError(t, err)
	return 0, stdout.String(), stderr.String()
}

func (f *fixture) spec(t *testing.T, spec map[string]any) string {
	t.Helper()
	raw, err := json.Marshal(spec)
	require.NoError(t, err)
	path := filepath.Join(f.cwd, "spec.json")
	require.NoError(t, os.WriteFile(path, raw, 0o600))
	return path
}

// pausedBatch runs a durable batch whose sub-agent asks, up to the pause.
func (f *fixture) pausedBatch(t *testing.T) batchJSON {
	t.Helper()
	f.model.scripts["child"] = []step{func([]string) toolCall {
		return toolCall{"ask_question", map[string]any{"question": "Which port?"}}
	}}
	path := f.spec(t, map[string]any{"mode": "parallel", "resumable": true, "items": []any{
		map[string]any{"tool": "agent", "input": map[string]any{"prompt": "CALL-child"}},
	}})
	code, stdout, stderr := f.exit(t, "", "batch", "run", "--json", "-f", path)
	require.Equal(t, 6, code, "stdout: %s\nstderr: %s", stdout, stderr)
	var out batchJSON
	require.NoError(t, json.NewDecoder(strings.NewReader(stdout)).Decode(&out), stdout)
	require.Len(t, out.Questions, 1, stdout)
	require.Equal(t, "Which port?", out.Questions[0].Text)
	return out
}

// requireFenced fails unless older builds are shut out of the shared store.
func (f *fixture) requireFenced(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	conn, err := db.Connect(ctx, f.data)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.ReleaseConn(conn)) }()
	require.Equal(t, 2, counter(t, conn)(`SELECT COUNT(*) FROM goose_db_version WHERE version_id IN (99999999999998, 99999999999999)`))
}

// Three processes: run up to a question, answer, resume. The batch and its
// owner are only in the tree. Fails if BatchCLISession keeps the owner shared;
// without the fence in byTree (older builds stay allowed); without
// routed.BatchCLIFind (show and resume find no batch); without RootWriter in
// batchAnswer (unknown root); without ownerDB in AttachLocalRoot (resume
// refused); without the table check in readGrants (resume unavailable).
func TestDurableBatchPausesAnswersAndResumesInTree(t *testing.T) {
	f := newFixture(t)
	paused := f.pausedBatch(t)
	f.requireFenced(t)
	f.requireNothingShared(t)

	shown := f.rush(t, "batch", "show", paused.Root[:8])
	require.Contains(t, shown, "handed off, not taken: since=")
	require.Contains(t, shown, "Which port?")

	q := paused.Questions[0]
	code, stdout, stderr := f.exit(t, "8080", "batch", "answer", paused.Root, q.Node,
		"--token", q.Token, "--sequence", q.Sequence, "--route-revision", q.Revision, "--stdin")
	require.Equal(t, 0, code, "stdout: %s\nstderr: %s", stdout, stderr)

	code, stdout, stderr = f.exit(t, "", "batch", "resume", paused.Root[:8], "--json")
	require.Equal(t, 0, code, "stdout: %s\nstderr: %s", stdout, stderr)
	var done batchJSON
	require.NoError(t, json.Unmarshal([]byte(stdout), &done), stdout)
	require.Equal(t, "completed", done.State)
	require.Contains(t, stdout, "answered: 8080")

	f.requireNothingShared(t)
	f.inTree(t, paused.Owner, func(count func(string) int) {
		require.GreaterOrEqual(t, count(`SELECT COUNT(*) FROM sessions`), 2, "the owner and the sub-agent")
		require.Equal(t, 2, count(`SELECT COUNT(*) FROM batch_nodes WHERE state = 'completed'`))
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM batch_answers WHERE consumed_message_id IS NOT NULL`))
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM batch_adoptions WHERE state = 'released'`))
	})
}

// Fails if batchStop keeps the shared handles (the parked root is not settled),
// or BatchRemoveFinishedRoot stays on the shared store.
func TestPausedBatchStopsAndIsRemovedInTree(t *testing.T) {
	f := newFixture(t)
	paused := f.pausedBatch(t)

	require.Contains(t, f.rush(t, "batch", "stop", paused.Root), "was safely stopped")
	require.Contains(t, f.rush(t, "batch", "stop", paused.Root, "--remove"), "removed batch "+paused.Root)

	f.requireNothingShared(t)
	f.inTree(t, paused.Owner, func(count func(string) int) {
		require.Zero(t, count(`SELECT COUNT(*) FROM batch_nodes`))
	})
}

// `batch run` of a tree owner runs a bash leaf. Fails if
// BatchCLIBuilder.translate again refuses bash for a tree session.
func TestBatchRunExecutesBashLeafInTreeSession(t *testing.T) {
	f := newFixture(t)
	path := f.spec(t, map[string]any{"items": []any{
		map[string]any{"tool": "bash", "input": map[string]any{"command": "echo output-of-leaf", "description": "leaf"}},
	}})

	code, stdout, stderr := f.exit(t, "", "batch", "run", "--json", "-f", path)

	require.Equal(t, 0, code, "stdout: %s\nstderr: %s", stdout, stderr)
	var done batchJSON
	require.NoError(t, json.NewDecoder(strings.NewReader(stdout)).Decode(&done), stdout)
	require.Equal(t, "completed", done.State)
	f.requireNothingShared(t)
	f.inTree(t, done.Owner, func(count func(string) int) {
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM batch_nodes WHERE node_id != root_id AND state = 'completed'`))
	})
}

// An API batch: its service session, replay, sub-agent and notice debt are in
// one tree. Fails if ensureServiceSession keeps the session shared; without
// routed.BatchAPIRoots (the retry is not a replay); without
// routed.BatchSettleCLIWakeDebt (the notice stays pending).
func TestAPIBatchServiceSessionLivesInTree(t *testing.T) {
	f := newFixture(t)
	api := f.serve(t, strings.TrimSpace(f.rush(t, "tokens", "create", "--name", "e2e", "--scope", "run")))
	submit := func() (out struct {
		Root     string `json:"root_id"`
		Replayed bool   `json:"replayed"`
	},
	) {
		request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, api.base+"/api/v1/batches",
			strings.NewReader(`{"items":[{"tool":"agent","input":{"prompt":"CALL-api"}}]}`))
		require.NoError(t, err)
		request.Header.Set("Authorization", "Bearer "+api.token)
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Idempotency-Key", "once")
		response, err := (&http.Client{Timeout: 20 * time.Second}).Do(request)
		require.NoError(t, err)
		defer response.Body.Close()
		require.Equal(t, http.StatusAccepted, response.StatusCode)
		require.NoError(t, json.NewDecoder(response.Body).Decode(&out))
		return out
	}

	first := submit()
	var view struct {
		State string `json:"state"`
		Nodes []struct {
			Child string `json:"child_session_id"`
		} `json:"nodes"`
	}
	require.Eventually(t, func() bool {
		return api.try(http.MethodGet, "/batches/"+first.Root, "", &view) == nil && view.State == "completed"
	}, 45*time.Second, 100*time.Millisecond, "the batch did not complete")
	again := submit()
	require.True(t, again.Replayed)
	require.Equal(t, first.Root, again.Root)

	child := ""
	for _, node := range view.Nodes {
		child += node.Child
	}
	require.NotEmpty(t, child)
	f.requireNothingShared(t)
	require.Eventually(t, func() bool {
		pending := -1
		f.inTree(t, child, func(count func(string) int) {
			pending = count(`SELECT COUNT(*) FROM batch_nodes WHERE notice_selected = 1 AND delivery = 'pending'`)
		})
		return pending == 0
	}, 30*time.Second, 200*time.Millisecond, "the notice debt was not settled")
}
