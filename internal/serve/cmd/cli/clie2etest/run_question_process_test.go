package clie2etest

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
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
	f := newQuestionFixture(t, model)

	args, err := json.Marshal([]string{"--cwd", f.workspace, "run", "--role", "smart", "--timeout", "90s", "DELEGATE the port question"})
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
