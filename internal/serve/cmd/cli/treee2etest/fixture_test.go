package treee2etest

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/stretchr/testify/require"
)

// model answers a prompt "CALL-<name>" with the call registered under name (in
// calls a run_command one) and, once its result arrives, with
// "answered: <result>". A script makes one call per step instead. Once job
// notices are in the history, the answer is "noticed: <their outputs>".
type model struct {
	mu      sync.Mutex
	calls   map[string][]string // name -> program arguments after programArg
	tools   map[string]toolCall
	scripts map[string][]step
	results map[string][]string // name -> tool results of its script, latest
	exe     string
	// hold, when set, gets the user texts of a turn request; true means it
	// blocked the request and no answer is due.
	hold func(users string) bool
}

// step makes the next call of a script from the results so far.
type step func(results []string) toolCall

var noticedOutput = regexp.MustCompile(`output-of-[0-9a-z]+`)

type toolCall struct {
	tool  string
	input map[string]any
}

type chatMessage struct {
	Role       string `json:"role"`
	Content    any    `json:"content"`
	ToolCallID string `json:"tool_call_id"`
}

func (m chatMessage) text() string {
	if s, ok := m.Content.(string); ok {
		return s
	}
	var out strings.Builder
	parts, _ := m.Content.([]any)
	for _, part := range parts {
		if fields, ok := part.(map[string]any); ok {
			text, _ := fields["text"].(string)
			out.WriteString(text)
		}
	}
	return out.String()
}

func (m *model) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	var request struct {
		Messages []chatMessage     `json:"messages"`
		Tools    []json.RawMessage `json:"tools"`
	}
	_ = json.Unmarshal(body, &request)
	w.Header().Set("Content-Type", "text/event-stream")
	name := ""
	for _, message := range request.Messages {
		if _, rest, ok := strings.Cut(message.text(), "CALL-"); ok && message.Role == "user" {
			if fields := strings.Fields(rest); len(fields) > 0 {
				name = strings.Trim(fields[0], `"`)
			}
		}
	}
	m.mu.Lock()
	args, known := m.calls[name]
	call, custom := m.tools[name]
	script, scripted := m.scripts[name]
	m.mu.Unlock()
	if len(request.Tools) > 0 && m.hold != nil {
		var users strings.Builder
		for _, message := range request.Messages {
			if message.Role == "user" {
				users.WriteString(message.text())
			}
		}
		if m.hold(users.String()) {
			return
		}
	}
	if len(request.Tools) == 0 || !known && !custom && !scripted {
		text(w, "ok")
		return
	}
	var noticed, results []string
	for _, message := range request.Messages {
		if message.Role == "user" && strings.Contains(message.text(), "Async job ") {
			noticed = append(noticed, noticedOutput.FindAllString(message.text(), -1)...)
		}
		if strings.HasPrefix(message.ToolCallID, "call-"+name+"-") {
			results = append(results, message.text())
		}
	}
	// A turn woken by notices keeps the results of the turn that launched.
	if scripted && len(noticed) == 0 {
		m.mu.Lock()
		m.results[name] = results
		m.mu.Unlock()
	}
	if len(noticed) > 0 {
		text(w, "noticed: "+strings.Join(noticed, " "))
		return
	}
	id := "call-" + name
	if scripted {
		if len(results) >= len(script) {
			text(w, "answered: "+results[len(results)-1])
			return
		}
		id = fmt.Sprintf("call-%s-%d", name, len(results))
		call = script[len(results)](results)
		respondCall(w, id, call)
		return
	}
	for _, message := range request.Messages {
		if message.ToolCallID == "call-"+name {
			text(w, "answered: "+message.text())
			return
		}
	}
	if !custom {
		call = toolCall{"run_command", map[string]any{"program": m.exe, "args": append([]string{programArg}, args...)}}
	}
	respondCall(w, id, call)
}

func respondCall(w io.Writer, id string, call toolCall) {
	input, _ := json.Marshal(call.input)
	chunk(w, map[string]any{"role": "assistant", "tool_calls": []any{map[string]any{
		"index": 0, "id": id, "type": "function",
		"function": map[string]any{"name": call.tool, "arguments": string(input)},
	}}}, nil)
	chunk(w, map[string]any{}, "tool_calls")
	_, _ = io.WriteString(w, "data: [DONE]\n\n")
}

func chunk(w io.Writer, delta map[string]any, finish any) {
	raw, _ := json.Marshal(map[string]any{
		"id": "q", "object": "chat.completion.chunk", "created": 1, "model": "chat",
		"choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": finish}},
		"usage":   map[string]any{"prompt_tokens": 11, "completion_tokens": 3, "total_tokens": 14},
	})
	_, _ = fmt.Fprintf(w, "data: %s\n\n", raw)
}

func text(w io.Writer, value string) {
	chunk(w, map[string]any{"role": "assistant", "content": value}, nil)
	chunk(w, map[string]any{}, "stop")
	_, _ = io.WriteString(w, "data: [DONE]\n\n")
}

type fixture struct {
	cwd, data string
	env       []string
	model     *model
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	base := t.TempDir()
	exe, err := os.Executable()
	require.NoError(t, err)
	f := &fixture{cwd: filepath.Join(base, "workspace"), model: &model{
		exe: exe, calls: map[string][]string{}, tools: map[string]toolCall{},
		scripts: map[string][]step{}, results: map[string][]string{},
	}}
	f.data = filepath.Join(f.cwd, ".rush")
	require.NoError(t, os.MkdirAll(f.cwd, 0o700))
	server := httptest.NewServer(f.model)
	t.Cleanup(server.Close)
	config := fmt.Sprintf(`{"options":{"disable_default_providers":true,"store":{"layout":"per_tree"}},"permissions":{"allowed_tools":["run_command"]},`+
		`"providers":{"local":{"id":"local","name":"Local","type":"openai-compat","base_url":%q,"api_key":"test-only","discover_models":false,`+
		`"models":[{"id":"chat","name":"chat","context_window":200000,"default_max_tokens":1000},{"id":"probe","name":"probe","context_window":200000,"default_max_tokens":1000}]}},`+
		`"models":{"smart":{"provider":"local","model":"chat"},"fast":{"provider":"local","model":"probe"},"worker":{"provider":"local","model":"probe"}}}`, server.URL)
	require.NoError(t, os.WriteFile(filepath.Join(f.cwd, "rush.json"), []byte(config), 0o600))
	global := filepath.Join(base, "global-config")
	f.env = []string{
		treestore.SwitchEnv + "=1",
		"RUSH_GLOBAL_DIR=", "RUSH_GLOBAL_DATA=" + filepath.Join(base, "global-data"), "RUSH_GLOBAL_CONFIG=" + global,
		"XDG_DATA_HOME=" + filepath.Join(base, "global-data"), "XDG_CONFIG_HOME=" + global,
		"HOME=" + filepath.Join(base, "home"), "USERPROFILE=" + filepath.Join(base, "home"),
		"RUSH_PROVIDER_CACHE_ONLY=1",
	}
	return f
}

func (f *fixture) command(t *testing.T, ctx context.Context, args ...string) (*exec.Cmd, *bytes.Buffer, *bytes.Buffer) {
	t.Helper()
	encoded, err := json.Marshal(args)
	require.NoError(t, err)
	cmd := platform.Command(ctx, f.model.exe, "-test.run=^TestExecuteHelperProcess$")
	cmd.Dir = f.cwd
	// The last value of a repeated variable wins.
	cmd.Env = append(append(os.Environ(), f.env...), helperEnv+"=1", helperArgsEnv+"="+string(encoded))
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	cmd.WaitDelay = 5 * time.Second
	return cmd, &stdout, &stderr
}

func (f *fixture) rush(t *testing.T, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cmd, stdout, stderr := f.command(t, ctx, args...)
	require.NoError(t, cmd.Run(), "stdout: %s\nstderr: %s", stdout, stderr)
	return stdout.String()
}

func (f *fixture) run(t *testing.T, session, prompt string) string {
	t.Helper()
	return f.rush(t, "run", "--role", "smart", "--json", "--session", session, "--timeout", "45s", prompt)
}

// inTree runs check on the tree database of the session.
func (f *fixture) inTree(t *testing.T, session string, check func(count func(query string) int)) {
	t.Helper()
	f.treeDB(t, session, func(conn *sql.DB) { check(counter(t, conn)) })
}

func (f *fixture) treeDB(t *testing.T, session string, check func(*sql.DB)) {
	t.Helper()
	ctx := context.Background()
	store, err := treestore.New(ctx, f.data, 1)
	require.NoError(t, err)
	defer func() { require.NoError(t, store.Close()) }()
	treeID, err := store.Resolve(ctx, session)
	require.NoError(t, err)
	conns, err := store.Open(ctx, treeID)
	require.NoError(t, err)
	defer func() { require.NoError(t, store.Release(treeID)) }()
	check(conns.Write)
}

func counter(t *testing.T, conn *sql.DB) func(string) int {
	return func(query string) (n int) {
		t.Helper()
		require.NoError(t, conn.QueryRowContext(context.Background(), query).Scan(&n), query)
		return n
	}
}

// requireNothingShared fails on any batch, message or file row in the shared store:
// the fixtures hold tree sessions only.
func (f *fixture) requireNothingShared(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	conn, err := db.Connect(ctx, f.data)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.ReleaseConn(conn)) }()
	count := counter(t, conn)
	require.Zero(t, count(`SELECT COUNT(*) FROM sessions`))
	require.Zero(t, count(`SELECT COUNT(*) FROM messages`))
	require.Zero(t, count(`SELECT COUNT(*) FROM session_notices`))
	require.Zero(t, count(`SELECT COUNT(*) FROM files`))
	require.Zero(t, count(`SELECT COUNT(*) FROM read_files`))
	rows, err := conn.QueryContext(ctx, `SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'batch\_%' ESCAPE '\' AND name != 'batch_runner_checkpoints'`)
	require.NoError(t, err)
	defer rows.Close()
	var tables []string
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		tables = append(tables, name)
	}
	require.NoError(t, rows.Err())
	require.NotEmpty(t, tables)
	for _, table := range tables {
		require.Zero(t, count(fmt.Sprintf(`SELECT COUNT(*) FROM %q`, table)), table)
	}
}
