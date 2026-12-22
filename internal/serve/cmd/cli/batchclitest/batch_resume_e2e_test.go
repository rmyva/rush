package clibatchtest

// Durable local batches end to end: every command is its own process on the
// production exit path, with the real App, the real agent leaf executor and a
// fake HTTP model provider. Nothing of the runtime is substituted.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

// durableTurn is one scripted model turn of a delegated agent: a tool call, or
// (tool empty) the final text followed by the answers the agent received.
type durableTurn struct{ tool, args, text string }

func askTurn(question string) durableTurn {
	raw, _ := json.Marshal(map[string]any{"question": question})
	return durableTurn{tool: "ask_question", args: string(raw)}
}

func writeTurn(path string) durableTurn {
	raw, _ := json.Marshal(map[string]any{"file_path": path, "content": "written after the resume\n"})
	return durableTurn{tool: "write", args: string(raw)}
}

func sayTurn(text string) durableTurn { return durableTurn{text: text} }

type durableMessage struct {
	Role       string `json:"role"`
	Content    any    `json:"content"`
	ToolCallID string `json:"tool_call_id"`
}

// durableProvider answers a delegated agent by the script named in its prompt;
// the turn is the number of tool results already in its history.
type durableProvider struct {
	scripts map[string][]durableTurn
	// before, when set, runs on a delegated request before it is answered.
	before func(step string, results int)

	mu       sync.Mutex
	requests map[string][][]durableMessage
	offered  map[string][][]string // Tool names of each request.
}

func (p *durableProvider) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	var request struct {
		Messages []durableMessage `json:"messages"`
		Tools    []struct {
			Function struct {
				Name string `json:"name"`
			} `json:"function"`
		} `json:"tools"`
	}
	_ = json.Unmarshal(body, &request)
	var names []string
	for _, tool := range request.Tools {
		names = append(names, tool.Function.Name)
	}
	prompts := ""
	var results []durableMessage
	for _, m := range request.Messages {
		switch m.Role {
		case "user":
			raw, _ := json.Marshal(m.Content)
			prompts += string(raw)
		case "tool":
			results = append(results, m)
		}
	}
	step := ""
	for name := range p.scripts {
		if strings.Contains(prompts, name) {
			step = name
		}
	}
	w.Header().Set("Content-Type", "text/event-stream")
	// Title requests and other side calls carry no tools.
	if len(names) == 0 || step == "" {
		writeDurableText(w, "ok")
		return
	}
	p.mu.Lock()
	p.requests[step] = append(p.requests[step], request.Messages)
	p.offered[step] = append(p.offered[step], names)
	p.mu.Unlock()
	if p.before != nil {
		p.before(step, len(results))
	}
	script := p.scripts[step]
	if len(results) >= len(script) {
		writeDurableText(w, "script exhausted")
		return
	}
	turn := script[len(results)]
	if turn.tool != "" {
		writeDurableCall(w, fmt.Sprintf("call-%s-%d", step, len(results)), turn.tool, turn.args)
		return
	}
	text := turn.text
	for i, result := range results {
		if script[i].tool == "ask_question" {
			answer, _ := result.Content.(string)
			text += " " + answer
		}
	}
	writeDurableText(w, text)
}

func (p *durableProvider) seen(step string) [][]durableMessage {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.requests[step])
}

func (p *durableProvider) tools(step string) [][]string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.offered[step])
}

const durableChunk = `{"id":"q","object":"chat.completion.chunk","created":1,"model":"probe","choices":[{"index":0,"delta":%s,"finish_reason":%s}],"usage":%s}`

const durableUsage = `{"prompt_tokens":11,"completion_tokens":3,"total_tokens":14}`

func writeDurableText(w io.Writer, text string) {
	delta, _ := json.Marshal(map[string]any{"role": "assistant", "content": text})
	fmt.Fprintf(w, "data: "+durableChunk+"\n\n", delta, "null", "null")
	fmt.Fprintf(w, "data: "+durableChunk+"\n\ndata: [DONE]\n\n", "{}", `"stop"`, durableUsage)
}

func writeDurableCall(w io.Writer, id, name, args string) {
	delta, _ := json.Marshal(map[string]any{"role": "assistant", "tool_calls": []any{map[string]any{
		"index": 0, "id": id, "type": "function", "function": map[string]any{"name": name, "arguments": args},
	}}})
	fmt.Fprintf(w, "data: "+durableChunk+"\n\n", delta, "null", "null")
	fmt.Fprintf(w, "data: "+durableChunk+"\n\ndata: [DONE]\n\n", "{}", `"tool_calls"`, durableUsage)
}

type durableCLI struct {
	project, data, config, global string
	provider                      *durableProvider
}

// newDurableCLI configures a worker slot: its delegated agent can write.
func newDurableCLI(t *testing.T, scripts map[string][]durableTurn) *durableCLI {
	t.Helper()
	return newDurableCLIModels(t, scripts, true)
}

func newDurableCLIModels(t *testing.T, scripts map[string][]durableTurn, worker bool) *durableCLI {
	t.Helper()
	root := t.TempDir()
	c := &durableCLI{
		project: filepath.Join(root, "project"), data: filepath.Join(root, "data"),
		config: filepath.Join(root, "config"), global: filepath.Join(root, "global"),
		provider: &durableProvider{
			scripts: scripts, requests: map[string][][]durableMessage{}, offered: map[string][][]string{},
		},
	}
	for _, dir := range []string{c.project, c.data, c.config, c.global} {
		require.NoError(t, os.MkdirAll(dir, 0o700))
	}
	srv := httptest.NewServer(c.provider)
	t.Cleanup(srv.Close)
	model := `{"provider":"local","model":"probe"}`
	models := fmt.Sprintf(`"smart":%s,"fast":%s`, model, model)
	if worker {
		models += `,"worker":` + model
	}
	cfg := fmt.Sprintf(`{"options":{"disable_default_providers":true},"providers":{"local":{"id":"local","name":"Local","type":"openai-compat","base_url":%q,"api_key":"test-only","discover_models":false,"models":[{"id":"probe","name":"Probe","context_window":200000,"default_max_tokens":1000}]}},"models":{%s}}`,
		srv.URL, models)
	require.NoError(t, os.WriteFile(filepath.Join(c.project, "rush.json"), []byte(cfg), 0o600))
	return c
}

// command builds one `rush ...` command as its own process.
func (c *durableCLI) command(ctx context.Context, t *testing.T, args ...string) *exec.Cmd {
	t.Helper()
	encoded, err := json.Marshal(append([]string{"--data-dir", c.data, "--cwd", c.project}, args...))
	require.NoError(t, err)
	exe, err := os.Executable()
	require.NoError(t, err)
	cmd := platform.Command(ctx, exe, "-test.run=^$") // TestMain exits before any test.
	cmd.Dir = c.project
	cmd.Env = append(os.Environ(), batchCLIExecEnv+"=1", "R14_BATCH_CLI_ARGS="+string(encoded),
		"RUSH_GLOBAL_DATA="+c.global, "XDG_DATA_HOME="+c.global,
		"RUSH_GLOBAL_CONFIG="+c.config, "XDG_CONFIG_HOME="+c.config,
		"RUSH_PROVIDER_CACHE_ONLY=1")
	return cmd
}

// run executes one `rush ...` command as its own process.
func (c *durableCLI) run(t *testing.T, stdin string, args ...string) (int, string, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	cmd := c.command(ctx, t, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdin, cmd.Stdout, cmd.Stderr = strings.NewReader(stdin), &stdout, &stderr
	runErr := cmd.Run()
	require.NoError(t, ctx.Err(), "rush %v hung\nstdout: %s\nstderr: %s", args, stdout.String(), stderr.String())
	code := 0
	if runErr != nil {
		var exitErr *exec.ExitError
		require.True(t, errors.As(runErr, &exitErr), "rush %v did not start: %v", args, runErr)
		code = exitErr.ExitCode()
	}
	return code, stdout.String(), stderr.String()
}

type durableHint struct{ root, node, token, sequence, revision string }

var durableHintPattern = regexp.MustCompile(`answer with: rush batch answer (\S+) (\S+) --token (\d+) --sequence (\d+) --route-revision (\d+) --stdin`)

func durableHints(out string) []durableHint {
	var hints []durableHint
	for _, m := range durableHintPattern.FindAllStringSubmatch(out, -1) {
		hints = append(hints, durableHint{root: m[1], node: m[2], token: m[3], sequence: m[4], revision: m[5]})
	}
	return hints
}

// paused runs a command that must exit 6 with the questions and both hints.
func (c *durableCLI) paused(t *testing.T, questions []string, args ...string) []durableHint {
	t.Helper()
	code, stdout, stderr := c.run(t, "", args...)
	require.Equal(t, 6, code, "rush %v\nstdout: %s\nstderr: %s", args, stdout, stderr)
	for _, question := range questions {
		require.Contains(t, stdout, question)
	}
	hints := durableHints(stdout)
	require.Len(t, hints, len(questions), stdout)
	require.Contains(t, stdout, "resume with: rush batch resume "+hints[0].root)
	return hints
}

func (c *durableCLI) answer(t *testing.T, h durableHint, text string) {
	t.Helper()
	code, stdout, stderr := c.run(t, text, "batch", "answer", h.root, h.node,
		"--token", h.token, "--sequence", h.sequence, "--route-revision", h.revision, "--stdin")
	require.Equal(t, 0, code, "stdout: %s\nstderr: %s", stdout, stderr)
	require.Contains(t, stdout, "accepted node="+h.node)
}

func (c *durableCLI) finished(t *testing.T, root string) string {
	t.Helper()
	code, stdout, stderr := c.run(t, "", "batch", "resume", root)
	require.Equal(t, 0, code, "stdout: %s\nstderr: %s", stdout, stderr)
	require.Contains(t, stdout, "batch "+root+" completed")
	return stdout
}

func (c *durableCLI) submit(t *testing.T, mode string, steps ...string) []string {
	t.Helper()
	items := make([]any, 0, len(steps))
	for _, step := range steps {
		items = append(items, map[string]any{"tool": "agent", "input": map[string]any{"prompt": step + ": do your part"}})
	}
	raw, err := json.Marshal(map[string]any{"mode": mode, "resumable": true, "items": items})
	require.NoError(t, err)
	spec := filepath.Join(c.project, "spec.json")
	require.NoError(t, os.WriteFile(spec, raw, 0o600))
	return []string{"batch", "run", "-f", spec}
}

func (c *durableCLI) query(t *testing.T, query string, args ...any) string {
	t.Helper()
	conn, err := db.Connect(context.Background(), c.data)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.ReleaseConn(conn)) }()
	var value string
	require.NoError(t, conn.QueryRowContext(context.Background(), query, args...).Scan(&value), query)
	return value
}

func (c *durableCLI) childSession(t *testing.T, node string) string {
	t.Helper()
	return c.query(t, `SELECT child_session_id FROM batch_nodes WHERE node_id = ?`, node)
}

// requireOneResult: the child history holds exactly one result of one call.
func (c *durableCLI) requireOneResult(t *testing.T, child, call string) {
	t.Helper()
	require.Equal(t, "1", c.query(t,
		`SELECT count(*) FROM messages WHERE session_id = ? AND role = 'tool' AND instr(parts, ?) > 0`,
		child, `"tool_call_id":"`+call+`"`), "results of %s", call)
}

// requireContinued: the request after an answer is the same conversation ending
// on that one tool result, with no new user turn.
func requireContinued(t *testing.T, request []durableMessage, call, answer string) {
	t.Helper()
	require.NotEmpty(t, request)
	last := request[len(request)-1]
	require.Equal(t, "tool", last.Role)
	require.Equal(t, call, last.ToolCallID)
	require.Equal(t, answer, last.Content)
	matches := 0
	for _, m := range request {
		if m.ToolCallID == call && m.Role == "tool" {
			matches++
		}
	}
	require.Equal(t, 1, matches)
}

// Fails if `batch run` stops attaching the park-resume profile, or if resume
// stops approving the owner session (the write after the answer then hangs).
func TestBatchDurableRunAnswerResume(t *testing.T) {
	c := newDurableCLI(t, map[string][]durableTurn{
		"STEP-ONE": {askTurn("Which port?"), writeTurn("after-resume.txt"), sayTurn("step one done")},
	})
	hint := c.paused(t, []string{"Which port?"}, c.submit(t, "parallel", "STEP-ONE")...)[0]
	child := c.childSession(t, hint.node)
	require.Len(t, c.provider.seen("STEP-ONE"), 1)

	c.answer(t, hint, "8080")
	require.Len(t, c.provider.seen("STEP-ONE"), 1, "an answer runs nothing")

	out := c.finished(t, hint.root)
	require.Contains(t, out, "step one done 8080")
	require.Equal(t, child, c.childSession(t, hint.node), "the original child session continues")
	c.requireOneResult(t, child, "call-STEP-ONE-0")
	require.FileExists(t, filepath.Join(c.project, "after-resume.txt"))
	requests := c.provider.seen("STEP-ONE")
	require.Len(t, requests, 3)
	requireContinued(t, requests[1], "call-STEP-ONE-0", "8080")
}

// A second question of the same agent after a resume, then a later sequential
// step that starts and asks in a resuming process. Fails if the builder of the
// adopted image uses one question-sequence floor for every node.
func TestBatchDurableSequentialStepsAndSecondQuestion(t *testing.T) {
	c := newDurableCLI(t, map[string][]durableTurn{
		"STEP-ONE": {askTurn("Which port?"), askTurn("Which host?"), sayTurn("step one done")},
		"STEP-TWO": {askTurn("Which region?"), sayTurn("step two done")},
	})
	first := c.paused(t, []string{"Which port?"}, c.submit(t, "sequential", "STEP-ONE", "STEP-TWO")...)[0]
	child := c.childSession(t, first.node)
	require.Empty(t, c.provider.seen("STEP-TWO"))

	c.answer(t, first, "8080")
	second := c.paused(t, []string{"Which host?"}, "batch", "resume", first.root)[0]
	require.Equal(t, first.node, second.node)
	require.NotEqual(t, first.sequence, second.sequence)
	require.Equal(t, child, c.childSession(t, second.node))

	c.answer(t, second, "db.local")
	third := c.paused(t, []string{"Which region?"}, "batch", "resume", first.root)[0]
	require.NotEqual(t, first.node, third.node)

	c.answer(t, third, "eu")
	out := c.finished(t, first.root)
	require.Contains(t, out, "step two done eu")
	require.NotContains(t, out, "output_status=not_started", "both steps ran")
	require.Equal(t, child, c.childSession(t, first.node))
	c.requireOneResult(t, child, "call-STEP-ONE-0")
	c.requireOneResult(t, child, "call-STEP-ONE-1")
	c.requireOneResult(t, c.childSession(t, third.node), "call-STEP-TWO-0")
	one := c.provider.seen("STEP-ONE")
	require.Len(t, one, 3)
	requireContinued(t, one[1], "call-STEP-ONE-0", "8080")
	requireContinued(t, one[2], "call-STEP-ONE-1", "db.local")
}

// Two agents asking side by side, answered one at a time. Fails if a parked
// receipt must clear the root-wide projection floor of its finished sibling.
func TestBatchDurableParallelQuestionsAnsweredOneByOne(t *testing.T) {
	c := newDurableCLI(t, map[string][]durableTurn{
		"STEP-ONE": {askTurn("Which port?"), sayTurn("step one done")},
		"STEP-TWO": {askTurn("Which region?"), sayTurn("step two done")},
	})
	hints := c.paused(t, []string{"Which port?", "Which region?"}, c.submit(t, "parallel", "STEP-ONE", "STEP-TWO")...)
	byNode := map[string]durableHint{}
	for _, h := range hints {
		byNode[h.node] = h
	}
	one, ok := byNode[hints[0].root+".1"]
	require.True(t, ok, "hints: %v", hints)
	two, ok := byNode[hints[0].root+".2"]
	require.True(t, ok, "hints: %v", hints)

	c.answer(t, one, "8080")
	left := c.paused(t, []string{"Which region?"}, "batch", "resume", one.root)[0]
	require.Equal(t, two.node, left.node)

	c.answer(t, left, "eu")
	c.finished(t, one.root)
	c.requireOneResult(t, c.childSession(t, one.node), "call-STEP-ONE-0")
	c.requireOneResult(t, c.childSession(t, two.node), "call-STEP-TWO-0")
	require.Len(t, c.provider.seen("STEP-ONE"), 2)
	require.Len(t, c.provider.seen("STEP-TWO"), 2)
}

// Without a worker slot the delegated agent of a durable batch gets
// ask_question and nothing else, in the first process and after a resume.
// Fails if BatchSubmitDurable stops marking the tool build (the first run exits
// 0), or if RestoreRegistry drops the stored mark (the second question is lost).
func TestBatchDurableWithoutWorkerAsksAndStaysReadOnly(t *testing.T) {
	c := newDurableCLIModels(t, map[string][]durableTurn{
		"STEP-PLAIN": {sayTurn("plain done")},
		"STEP-ONE":   {askTurn("Which port?"), askTurn("Which host?"), sayTurn("step one done")},
	}, false)

	// The baseline: the tools of the same agent in a batch that is not durable.
	spec := filepath.Join(c.project, "plain.json")
	require.NoError(t, os.WriteFile(spec, []byte(
		`{"mode":"parallel","items":[{"tool":"agent","input":{"prompt":"STEP-PLAIN: do your part"}}]}`), 0o600))
	code, stdout, stderr := c.run(t, "", "batch", "run", "-f", spec)
	require.Equal(t, 0, code, "stdout: %s\nstderr: %s", stdout, stderr)
	require.NotEmpty(t, c.provider.tools("STEP-PLAIN"))
	plain := c.provider.tools("STEP-PLAIN")[0]
	require.Contains(t, plain, "view")
	require.NotContains(t, plain, "ask_question")
	for _, name := range []string{
		"agent", "bash", "run_command", "edit", "multiedit", "write", "delete_files", "download",
		"fs_write", "fs_replace", "fs_write_lines", "fs_delete",
	} {
		require.NotContains(t, plain, name)
	}

	first := c.paused(t, []string{"Which port?"}, c.submit(t, "parallel", "STEP-ONE")...)[0]
	c.answer(t, first, "8080")
	second := c.paused(t, []string{"Which host?"}, "batch", "resume", first.root)[0]
	c.answer(t, second, "db.local")
	out := c.finished(t, first.root)
	require.Contains(t, out, "step one done 8080 db.local")

	offered := c.provider.tools("STEP-ONE")
	require.Len(t, offered, 3)
	for _, names := range offered {
		require.ElementsMatch(t, append(slices.Clone(plain), "ask_question"), names)
	}
}
