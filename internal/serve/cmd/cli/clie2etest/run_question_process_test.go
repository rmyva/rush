package clie2etest

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/stretchr/testify/require"
)

var runQuestionMarker = regexp.MustCompile(`\[batch-question node=(\S+) token=(\d+) sequence=(\d+) depth=\d+ child=([^\]]+)\]\s+SUB-AGENT QUESTION: Which port\?`)

// runModel answers as a model that fills every exact_* field, although
// `rush run` reports no root id and no route revision for a live question.
type runModel struct {
	webModel // the sub-agent half

	runMu  sync.Mutex
	result []string // what inject_agent returned
}

func (m *runModel) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	var request struct {
		Model    string            `json:"model"`
		Messages []webMessage      `json:"messages"`
		Tools    []json.RawMessage `json:"tools"`
	}
	_ = json.Unmarshal(body, &request)
	w.Header().Set("Content-Type", "text/event-stream")
	switch {
	case len(request.Tools) == 0:
		webText(w, "ok")
	case request.Model == "chat":
		m.owner(w, request.Messages)
	default:
		m.subAgent(w, request.Messages)
	}
}

func (m *runModel) owner(w http.ResponseWriter, messages []webMessage) {
	delegated := false
	var question []string
	for _, message := range messages {
		switch {
		case message.Role == "user":
			if found := runQuestionMarker.FindStringSubmatch(message.text()); found != nil {
				question = found
			}
		case message.Role == "tool" && message.ToolCallID == "call-delegate":
			delegated = true
		case message.Role == "tool" && message.ToolCallID == "call-inject":
			m.runMu.Lock()
			m.result = append(m.result, message.text())
			m.runMu.Unlock()
			webText(w, "owner done")
			return
		}
	}
	switch {
	case question != nil:
		token, _ := strconv.ParseInt(question[2], 10, 64)
		sequence, _ := strconv.ParseInt(question[3], 10, 64)
		webToolCall(w, "call-inject", "inject_agent", map[string]any{
			"child_session_id": question[4], "message": "8080",
			"exact_root_id": question[1], "exact_node_id": question[1], "exact_token": token,
			"exact_sequence": sequence, "exact_route_revision": 1,
		})
	case !delegated:
		webToolCall(w, "call-delegate", "agent", map[string]any{"prompt": "ASK-PORT"})
	default:
		webText(w, "waiting")
	}
}

func (m *runModel) results() []string {
	m.runMu.Lock()
	defer m.runMu.Unlock()
	return slices.Clone(m.result)
}

// The real `rush run` process: the worker asks, the owner answers with the
// exact_* fields, and the same worker finishes with that answer.
func TestRunBatchQuestionAnsweredWithExactFields(t *testing.T) {
	model := &runModel{}
	runQuestion(t, newQuestionFixture(t, model), model)
}

// The same in a session whose data is in its tree database. Fails if
// agent_turn.go again refuses ask_question or inject_agent for a tree session,
// BatchPublishQuestion is
// not routed, or InstallRuntime drops RouteHeldAnswerSink.
func TestRunBatchQuestionAnsweredInTreeSession(t *testing.T) {
	model := &runModel{}
	f := newQuestionFixture(t, model)
	f.storeInTrees(t)
	runQuestion(t, f, model, "--session", "t")

	count := f.onlyInTree(t, "t")
	require.Positive(t, count(`SELECT COUNT(*) FROM session_notices WHERE owner = 't' AND text LIKE '[batch-question %Which port?%'`))
	require.Zero(t, count(`SELECT COUNT(*) FROM session_notices WHERE text LIKE '[batch-question %' AND wake = 1`))
	require.Positive(t, count(`SELECT COUNT(*) FROM messages WHERE session_id != 't' AND role = 'tool' AND parts LIKE '%8080%'`))
}

func runQuestion(t *testing.T, f *webQuestionFixture, model *runModel, flags ...string) {
	t.Helper()
	line := append([]string{"--cwd", f.workspace, "run", "--role", "smart", "--timeout", "90s"}, flags...)
	args, err := json.Marshal(append(line, "DELEGATE the port question"))
	require.NoError(t, err)
	executable, err := os.Executable()
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	cmd := platform.Command(ctx, executable, "-test.run=^TestExecuteHelperProcess$")
	cmd.Dir = f.workspace
	cmd.Env = append(cleanExecuteHelperEnv(os.Environ()), f.env...)
	cmd.Env = append(cmd.Env, executeHelperEnv+"=1", executeHelperEnv+"_ARGS="+string(args))
	stdout, stderr := &webLog{}, &webLog{}
	cmd.Stdout, cmd.Stderr = stdout, stderr
	runErr := cmd.Run()

	answers, _, _ := model.state()
	diagnostics := func() string {
		return "inject_agent: " + strings.Join(model.results(), " | ") + "\nstdout:\n" + stdout.String() + "\nstderr:\n" + stderr.String()
	}
	require.NoError(t, runErr, diagnostics())
	require.NotEmpty(t, model.results(), diagnostics())
	require.Contains(t, model.results()[0], "Answer delivered", diagnostics())
	require.NotEmpty(t, answers, diagnostics())
	require.Equal(t, []string{"8080"}, answers[len(answers)-1], diagnostics())
	require.Contains(t, stdout.String(), "owner done", diagnostics())
}

// storeInTrees turns the per-tree store on for the fixture's processes.
func (f *webQuestionFixture) storeInTrees(t *testing.T) {
	t.Helper()
	path := filepath.Join(f.workspace, "rush.json")
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	const options = `"disable_default_providers":true`
	require.Contains(t, string(raw), options)
	raw = []byte(strings.Replace(string(raw), options, options+`,"store":{"layout":"per_tree"}`, 1))
	require.NoError(t, os.WriteFile(path, raw, 0o600))
	f.env = append(f.env, treestore.SwitchEnv+"=1")
}

// onlyInTree fails on any session, message, notice or batch row in the shared
// store and returns a counter over the tree database of session.
func (f *webQuestionFixture) onlyInTree(t *testing.T, session string) func(string) int {
	t.Helper()
	ctx := context.Background()
	data := filepath.Join(f.workspace, ".rush")
	counter := func(conn *sql.DB) func(string) int {
		return func(query string) (n int) {
			t.Helper()
			require.NoError(t, conn.QueryRowContext(ctx, query).Scan(&n), query)
			return n
		}
	}
	shared, err := db.Connect(ctx, data)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(shared)) })
	rows, err := shared.QueryContext(ctx, `SELECT name FROM sqlite_master WHERE type = 'table' AND (name IN ('sessions', 'messages', 'session_notices') OR name LIKE 'batch\_%' ESCAPE '\') AND name != 'batch_runner_checkpoints'`)
	require.NoError(t, err)
	// Next returning false already frees the connection for the counts below.
	defer func() { require.NoError(t, rows.Close()) }()
	var tables []string
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		tables = append(tables, name)
	}
	require.NoError(t, rows.Err())
	require.Greater(t, len(tables), 3)
	for _, table := range tables {
		require.Zero(t, counter(shared)(fmt.Sprintf(`SELECT COUNT(*) FROM %q`, table)), table)
	}

	store, err := treestore.New(ctx, data, 1)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	treeID, err := store.Resolve(ctx, session)
	require.NoError(t, err)
	conns, err := store.Open(ctx, treeID)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Release(treeID)) })
	return counter(conns.Write)
}
