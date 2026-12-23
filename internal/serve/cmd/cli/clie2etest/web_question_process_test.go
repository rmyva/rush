package clie2etest

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	wire "github.com/PHPCraftdream/rush/internal/serve/server/wire"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

// These tests run the real `rush web` process, with the App options it really
// uses, and talk to it over its WebSocket as the page does. Only the model is
// fake. What the browser renders is not covered here.

func TestWebBatchQuestionAnsweredByPerson(t *testing.T) {
	webAnsweredByPerson(t, newWebQuestionFixture(t))
}

// The same in a session whose data is in its tree database. Fails if the panel
// reads rows from the shared store (defaultBatchSourceFor), handleBatchAnswer
// looks the node up there, BatchAcceptChildAnswerExact is not routed, or
// parkReaders reads the shared writer.
func TestWebBatchQuestionAnsweredByPersonInTreeSession(t *testing.T) {
	f := newWebQuestionFixture(t)
	f.storeInTrees(t)
	session := webAnsweredByPerson(t, f)

	count := f.onlyInTree(t, session)
	require.Equal(t, 1, count(`SELECT COUNT(*) FROM batch_questions WHERE question_text = 'Which port?'`))
	require.Equal(t, 1, count(`SELECT COUNT(*) FROM batch_answers WHERE answer_text = '8080' AND consumed_message_id IS NOT NULL`))
}

func webAnsweredByPerson(t *testing.T, f *webQuestionFixture) string {
	t.Helper()
	page := f.start(t).connect(t)
	session := page.createSession(t)
	page.send(t, session, "DELEGATE the port question")

	question := page.waitQuestion(t, session, "Which port?")
	require.Equal(t, "waiting_for_answer", question.Phase)
	// A question offered with a form is answerable at once.
	require.Equal(t, "saved", page.answer(t, session, question, "8080"))

	page.waitSnapshot(t, session, "the answer is delivered", func(s webSnapshot) bool {
		delivered, ok := s.delivered(question)
		return ok && delivered.Phase == "consumed"
	})
	page.waitRoot(t, session, question.RootID, "completed")

	answers, _, _ := f.model.state()
	require.Equal(t, [][]string{nil, {"8080"}}, answers, "one ask and one continuation of the same child")
	return session
}

// The chat model keeps its own way to answer, and a second question of the same
// child is not hidden by the first one.
func TestWebBatchQuestionPersonThenModel(t *testing.T) {
	webPersonThenModel(t, newWebQuestionFixture(t))
}

// The same in a tree session. Fails if agent_turn.go again refuses inspect_agent
// or inject_agent for a tree session, or the exact sink's ReplayRead reads the shared writer.
func TestWebBatchQuestionPersonThenModelInTreeSession(t *testing.T) {
	f := newWebQuestionFixture(t)
	f.storeInTrees(t)
	session := webPersonThenModel(t, f)

	count := f.onlyInTree(t, session)
	require.Equal(t, 2, count(`SELECT COUNT(*) FROM batch_questions`))
	require.Equal(t, 2, count(`SELECT COUNT(*) FROM batch_answers WHERE consumed_message_id IS NOT NULL`))
}

func webPersonThenModel(t *testing.T, f *webQuestionFixture) string {
	t.Helper()
	page := f.start(t).connect(t)
	session := page.createSession(t)
	page.send(t, session, "DELEGATE with ASK-BOTH; the host is db.local")

	port := page.waitQuestion(t, session, "Which port?")
	require.Equal(t, "saved", page.answer(t, session, port, "8080"))
	page.waitRoot(t, session, port.RootID, "completed")

	answers, inspected, refused := f.model.state()
	require.NotEmpty(t, answers)
	require.Equal(t, []string{"8080", "db.local"}, answers[len(answers)-1], "refused: %q", refused)
	require.NotEmpty(t, inspected)
	held := inspected[len(inspected)-1]
	require.Equal(t, "Which host?", held.Question)
	require.Equal(t, port.NodeID, held.NodeID)
	require.NotEqual(t, port.Token+"/"+port.Sequence, fmt.Sprintf("%d/%d", held.Token, held.Sequence),
		"the newer question, not the answered one")
	return session
}

func TestWebBatchQuestionRestartInterrupts(t *testing.T) {
	f := newWebQuestionFixture(t)
	first := f.start(t)
	page := first.connect(t)
	session := page.createSession(t)
	page.send(t, session, "DELEGATE the port question")
	question := page.waitQuestion(t, session, "Which port?")
	first.kill()

	page = f.start(t).connect(t)
	after := page.waitRoot(t, session, question.RootID, "interrupted")
	offered, ok := after.question("Which port?")
	require.False(t, ok && offered.Actionable, "a restarted server offers no form: %+v", offered)
}

type webQuestionFixture struct {
	workspace string
	env       []string
	model     *webModel
}

func newWebQuestionFixture(t *testing.T) *webQuestionFixture {
	t.Helper()
	model := &webModel{}
	f := newQuestionFixture(t, model)
	f.model = model
	return f
}

// newQuestionFixture is an isolated workspace whose only provider is handler:
// model "chat" delegates, model "probe" is the sub-agent.
func newQuestionFixture(t *testing.T, handler http.Handler) *webQuestionFixture {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	f := &webQuestionFixture{workspace: filepath.Join(root, "workspace")}
	require.NoError(t, os.MkdirAll(f.workspace, 0o700))
	for key, value := range map[string]string{
		"RUSH_GLOBAL_DATA": filepath.Join(root, "data"), "RUSH_GLOBAL_CONFIG": filepath.Join(root, "config"),
		"XDG_CONFIG_HOME": filepath.Join(root, "xdg-config"), "XDG_DATA_HOME": filepath.Join(root, "xdg-data"),
		"HOME": filepath.Join(root, "home"), "USERPROFILE": filepath.Join(root, "home"),
		"RUSH_PROVIDER_CACHE_ONLY": "1",
	} {
		f.env = append(f.env, key+"="+value)
	}
	provider := httptest.NewServer(handler)
	t.Cleanup(provider.Close)
	model := func(id string) string {
		return fmt.Sprintf(`{"id":%q,"name":%q,"context_window":200000,"default_max_tokens":1000}`, id, id)
	}
	// A worker model is what gives a delegated sub-agent ask_question.
	cfg := fmt.Sprintf(`{"options":{"disable_default_providers":true},"providers":{"local":{"id":"local","name":"Local","type":"openai-compat","base_url":%q,"api_key":"test-only","discover_models":false,"models":[%s,%s]}},"models":{"smart":{"provider":"local","model":"chat"},"fast":{"provider":"local","model":"probe"},"worker":{"provider":"local","model":"probe"}}}`,
		provider.URL, model("chat"), model("probe"))
	require.NoError(t, os.WriteFile(filepath.Join(f.workspace, "rush.json"), []byte(cfg), 0o600))
	return f
}

type webProcess struct {
	host, token string
	model       *webModel
	stop        func(kill bool)
}

// kill ends the process as a crash does.
func (p *webProcess) kill() { p.stop(true) }

func (f *webQuestionFixture) start(t *testing.T) *webProcess {
	t.Helper()
	args, err := json.Marshal([]string{"web", "--cwd", f.workspace, "--host", "127.0.0.1", "--port", "0", "--no-open"})
	require.NoError(t, err)
	executable, err := os.Executable()
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	cmd := platform.Command(ctx, executable, "-test.run=^TestExecuteHelperProcess$")
	cmd.Dir = f.workspace
	cmd.Env = append(cleanExecuteHelperEnv(os.Environ()), f.env...)
	cmd.Env = append(cmd.Env, executeHelperEnv+"=1", executeHelperEnv+"_ARGS="+string(args))
	stderr := &webLog{}
	cmd.Stderr = stderr
	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())

	banner := make(chan [2]string, 1)
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		var url string
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			fields := strings.Fields(scanner.Text())
			switch {
			case len(fields) >= 5 && fields[0] == "rush" && fields[1] == "web":
				url = fields[4]
			case len(fields) >= 4 && fields[0] == "Access":
				select {
				case banner <- [2]string{strings.TrimPrefix(url, "http://"), fields[3]}:
				default:
				}
			}
		}
		_, _ = io.Copy(io.Discard, stdout)
	}()
	exited := make(chan struct{})
	go func() {
		<-drained
		_ = cmd.Wait()
		close(exited)
	}()
	var once sync.Once
	p := &webProcess{model: f.model, stop: func(kill bool) {
		once.Do(func() {
			if !kill {
				select {
				case <-exited:
				case <-time.After(20 * time.Second):
				}
			}
			select {
			case <-exited:
			default:
				_ = cmd.Process.Kill()
				<-exited
			}
			cancel()
		})
	}}
	t.Cleanup(func() {
		p.stop(true)
		if t.Failed() {
			t.Logf("rush web stderr:\n%s", stderr)
		}
	})
	select {
	case ready := <-banner:
		p.host, p.token = ready[0], ready[1]
	case <-exited:
		t.Fatalf("rush web exited before it was ready: %s", stderr)
	case <-time.After(2 * time.Minute):
		t.Fatalf("rush web not ready: %s", stderr)
	}
	return p
}

type webLog struct {
	mu   sync.Mutex
	text strings.Builder
}

func (l *webLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.Write(p)
}

func (l *webLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.String()
}

// webPage is the WebSocket client of one page; requests are sequential.
type webPage struct {
	process *webProcess
	conn    *websocket.Conn
	next    int
}

func (p *webProcess) connect(t *testing.T) *webPage {
	t.Helper()
	header := http.Header{"Authorization": []string{"Bearer " + p.token}}
	conn, response, err := websocket.DefaultDialer.Dial("ws://"+p.host+"/ws", header)
	if response != nil && response.Body != nil {
		_ = response.Body.Close()
	}
	require.NoError(t, err)
	page := &webPage{process: p, conn: conn}
	t.Cleanup(func() {
		// A graceful stop, as the page's own "Shut down server".
		_ = conn.WriteJSON(wire.WSMessage{ID: "stop", Type: wire.CmdShutdownServer})
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		_, _, _ = conn.ReadMessage()
		p.stop(false)
		_ = conn.Close()
	})
	return page
}

func (w *webPage) write(t *testing.T, typ string, payload any) string {
	t.Helper()
	raw, err := json.Marshal(payload)
	require.NoError(t, err)
	w.next++
	id := "t" + strconv.Itoa(w.next)
	require.NoError(t, w.conn.WriteJSON(wire.WSMessage{ID: id, Type: typ, Payload: raw}))
	return id
}

// read returns the first frame match accepts, skipping broadcasts.
func (w *webPage) read(t *testing.T, match func(wire.WSMessage) bool) wire.WSMessage {
	t.Helper()
	require.NoError(t, w.conn.SetReadDeadline(time.Now().Add(60*time.Second)))
	for {
		var message wire.WSMessage
		require.NoError(t, w.conn.ReadJSON(&message))
		if match(message) {
			return message
		}
	}
}

func (w *webPage) createSession(t *testing.T) string {
	t.Helper()
	w.write(t, wire.CmdCreateSession, map[string]any{"title": "question"})
	created := w.read(t, func(m wire.WSMessage) bool { return m.Type == wire.EventSessionCreated })
	var session struct{ ID string }
	require.NoError(t, json.Unmarshal(created.Payload, &session))
	require.NotEmpty(t, session.ID)
	return session.ID
}

func (w *webPage) send(t *testing.T, session, content string) {
	t.Helper()
	w.write(t, wire.CmdSendMessage, map[string]any{"sessionID": session, "content": content})
}

type webQuestion struct {
	RootID        string `json:"rootID"`
	NodeID        string `json:"nodeID"`
	Token         string `json:"token"`
	Sequence      string `json:"sequence"`
	RouteRevision string `json:"routeRevision"`
	Phase         string `json:"phase"`
	Question      string `json:"question"`
	Actionable    bool   `json:"actionable"`
	Answer        *struct {
		State     string `json:"state"`
		Delivered bool   `json:"delivered"`
		Detail    string `json:"detail"`
	} `json:"answer"`
}

type webSnapshot struct {
	Roots []struct {
		RootID string `json:"rootID"`
		Nodes  []struct {
			NodeID   string       `json:"nodeID"`
			State    string       `json:"state"`
			Question *webQuestion `json:"question"`
		} `json:"nodes"`
	} `json:"roots"`
	Completions []webCompletion `json:"completions"`
	Answers     []webQuestion   `json:"answers"`
}

type webCompletion struct {
	RootID string `json:"rootID"`
	NodeID string `json:"nodeID"`
	State  string `json:"state"`
}

func (s webSnapshot) questions() []webQuestion {
	out := slices.Clone(s.Answers)
	for _, root := range s.Roots {
		for _, node := range root.Nodes {
			if node.Question != nil {
				out = append(out, *node.Question)
			}
		}
	}
	return out
}

func (s webSnapshot) question(text string) (webQuestion, bool) {
	for _, q := range s.questions() {
		if q.Question == text {
			return q, true
		}
	}
	return webQuestion{}, false
}

// delivered is the same question once its answer has a consumption receipt.
func (s webSnapshot) delivered(of webQuestion) (webQuestion, bool) {
	for _, q := range s.questions() {
		if q.NodeID == of.NodeID && q.Sequence == of.Sequence && q.Answer != nil && q.Answer.Delivered {
			return q, true
		}
	}
	return webQuestion{}, false
}

func (w *webPage) snapshot(t *testing.T, session string) webSnapshot {
	t.Helper()
	id := w.write(t, wire.CmdGetSessionBatchWork, map[string]any{"sessionID": session})
	reply := w.read(t, func(m wire.WSMessage) bool { return m.ID == id })
	require.Equal(t, wire.EventSessionBatchWork, reply.Type, "%s %s", reply.Error, reply.Payload)
	var snapshot webSnapshot
	require.NoError(t, json.Unmarshal(reply.Payload, &snapshot))
	return snapshot
}

func (w *webPage) waitSnapshot(t *testing.T, session, what string, ok func(webSnapshot) bool) webSnapshot {
	t.Helper()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	// Longer than the 60 s recheck of a paced wake of the chat model.
	deadline := time.NewTimer(2 * time.Minute)
	defer deadline.Stop()
	for {
		snapshot := w.snapshot(t, session)
		if ok(snapshot) {
			return snapshot
		}
		select {
		case <-ticker.C:
		case <-deadline.C:
			answers, _, refused := w.process.model.state()
			require.FailNow(t, "never happened: "+what, "snapshot: %+v\nchild: %q\nrefused: %q", snapshot, answers, refused)
		}
	}
}

// waitQuestion waits until the page would offer a form for text.
func (w *webPage) waitQuestion(t *testing.T, session, text string) webQuestion {
	t.Helper()
	snapshot := w.waitSnapshot(t, session, "a form for "+text, func(s webSnapshot) bool {
		q, ok := s.question(text)
		return ok && q.Actionable
	})
	q, _ := snapshot.question(text)
	return q
}

func (w *webPage) waitRoot(t *testing.T, session, root, state string) webSnapshot {
	t.Helper()
	return w.waitSnapshot(t, session, "root "+state, func(s webSnapshot) bool {
		return slices.Contains(s.Completions, webCompletion{RootID: root, NodeID: root, State: state})
	})
}

func (w *webPage) answer(t *testing.T, session string, q webQuestion, text string) string {
	t.Helper()
	number := func(value string) int64 {
		n, err := strconv.ParseInt(value, 10, 64)
		require.NoError(t, err)
		return n
	}
	id := w.write(t, wire.CmdBatchAnswer, map[string]any{
		"sessionID": session, "rootID": q.RootID, "nodeID": q.NodeID, "token": number(q.Token),
		"sequence": number(q.Sequence), "routeRevision": number(q.RouteRevision), "text": text,
	})
	reply := w.read(t, func(m wire.WSMessage) bool { return m.ID == id })
	var result struct {
		Result string `json:"result"`
	}
	require.NoError(t, json.Unmarshal(reply.Payload, &result), "%s", reply.Error)
	return result.Result
}
