package clie2etest

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
)

// webModel is the only substituted part of the web question tests. Model
// "chat" is the chat model: it delegates once, leaves the port to the person
// and answers the host, which the conversation settles. Model "probe" is the
// sub-agent: it asks, then finishes with the answers it was given.
type webModel struct {
	mu        sync.Mutex
	answers   [][]string // ask_question results of each sub-agent request
	inspected []webHeld
	refused   []string // answers of the chat model that were not accepted
	calls     int
}

type webHeld struct {
	RootID        string `json:"root_id"`
	NodeID        string `json:"node_id"`
	Token         int64  `json:"token"`
	Sequence      int64  `json:"sequence"`
	RouteRevision int64  `json:"route_revision"`
	Question      string `json:"question"`
}

type webMessage struct {
	Role       string `json:"role"`
	Content    any    `json:"content"`
	ToolCallID string `json:"tool_call_id"`
}

func (m webMessage) text() string {
	switch content := m.Content.(type) {
	case string:
		return content
	case []any:
		var out strings.Builder
		for _, part := range content {
			if fields, ok := part.(map[string]any); ok {
				text, _ := fields["text"].(string)
				out.WriteString(text)
			}
		}
		return out.String()
	}
	return ""
}

func (m *webModel) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	var request struct {
		Model    string            `json:"model"`
		Messages []webMessage      `json:"messages"`
		Tools    []json.RawMessage `json:"tools"`
	}
	_ = json.Unmarshal(body, &request)
	w.Header().Set("Content-Type", "text/event-stream")
	switch {
	case len(request.Tools) == 0: // title and other side calls
		webText(w, "ok")
	case request.Model == "chat":
		m.chat(w, request.Messages)
	default:
		m.subAgent(w, request.Messages)
	}
}

func (m *webModel) subAgent(w http.ResponseWriter, messages []webMessage) {
	var prompts string
	var answers []string
	for _, message := range messages {
		switch {
		case message.Role == "user":
			prompts += message.text()
		case message.Role == "tool" && strings.HasPrefix(message.ToolCallID, "call-ask"):
			answers = append(answers, message.text())
		}
	}
	m.mu.Lock()
	m.answers = append(m.answers, answers)
	m.mu.Unlock()
	switch {
	case len(answers) == 0:
		webToolCall(w, "call-ask-port", "ask_question", map[string]any{"question": "Which port?"})
	case len(answers) == 1 && strings.Contains(prompts, "ASK-BOTH"):
		webToolCall(w, "call-ask-host", "ask_question", map[string]any{"question": "Which host?"})
	default:
		webText(w, "child finished: "+strings.Join(answers, " "))
	}
}

func (m *webModel) chat(w http.ResponseWriter, messages []webMessage) {
	var prompt, child string
	delegated, answered := false, false
	var last webMessage // the newest inspect or inject result since the host question
	for _, message := range messages {
		text := message.text()
		switch message.Role {
		case "user":
			if strings.Contains(text, "DELEGATE") {
				prompt = text
			}
			// The child session is named in the notice header above the question.
			at := strings.LastIndex(text, "SUB-AGENT QUESTION: Which host?")
			if at < 0 {
				continue
			}
			if start := strings.LastIndex(text[:at], " child="); start >= 0 {
				child, _, _ = strings.Cut(text[start+len(" child="):at], "]")
				last = webMessage{}
			}
		case "tool":
			switch {
			case message.ToolCallID == "call-delegate":
				delegated = true
			case strings.HasPrefix(message.ToolCallID, "call-inject"):
				last = message
				answered = answered || strings.Contains(text, "Answer accepted")
			case strings.HasPrefix(message.ToolCallID, "call-inspect"):
				last = message
			}
		}
	}
	m.mu.Lock()
	m.calls++
	id := fmt.Sprint(m.calls)
	m.mu.Unlock()
	switch {
	case !delegated && prompt != "":
		task := "ASK-PORT"
		if strings.Contains(prompt, "ASK-BOTH") {
			task = "ASK-BOTH"
		}
		webToolCall(w, "call-delegate", "agent", map[string]any{"prompt": task})
	case child == "" || answered:
		webText(w, "waiting for the person")
	case strings.HasPrefix(last.ToolCallID, "call-inspect"):
		m.inject(w, id, child, last.text())
	default:
		if last.ToolCallID != "" && !m.noteRefusal(last.text()) {
			webText(w, "giving up")
			return
		}
		time.Sleep(300 * time.Millisecond) // a real model takes longer than the park
		webToolCall(w, "call-inspect-"+id, "inspect_agent", map[string]any{"child_session_id": child})
	}
}

func (m *webModel) noteRefusal(text string) (retry bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.refused = append(m.refused, text)
	return len(m.refused) < 5
}

// inject answers through the exact address inspect_agent reported, as a real
// model has to: nothing else tells it the root and the route revision.
func (m *webModel) inject(w http.ResponseWriter, id, child, inspection string) {
	var reply struct {
		Held *webHeld `json:"held_question"`
	}
	if at := strings.Index(inspection, "{"); at >= 0 {
		_ = json.NewDecoder(strings.NewReader(inspection[at:])).Decode(&reply)
	}
	if reply.Held == nil || reply.Held.RootID == "" || reply.Held.RouteRevision == 0 {
		m.noteRefusal("no exact address: " + inspection)
		webText(w, "cannot answer")
		return
	}
	m.mu.Lock()
	m.inspected = append(m.inspected, *reply.Held)
	m.mu.Unlock()
	webToolCall(w, "call-inject-"+id, "inject_agent", map[string]any{
		"child_session_id": child, "message": "db.local",
		"exact_root_id": reply.Held.RootID, "exact_node_id": reply.Held.NodeID, "exact_token": reply.Held.Token,
		"exact_sequence": reply.Held.Sequence, "exact_route_revision": reply.Held.RouteRevision,
	})
}

func (m *webModel) state() (answers [][]string, inspected []webHeld, refused []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.answers), slices.Clone(m.inspected), slices.Clone(m.refused)
}

func webChunk(w io.Writer, delta map[string]any, finish any) {
	raw, _ := json.Marshal(map[string]any{
		"id": "q", "object": "chat.completion.chunk", "created": 1, "model": "probe",
		"choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": finish}},
		"usage":   map[string]any{"prompt_tokens": 11, "completion_tokens": 3, "total_tokens": 14},
	})
	_, _ = fmt.Fprintf(w, "data: %s\n\n", raw)
}

func webText(w io.Writer, text string) {
	webChunk(w, map[string]any{"role": "assistant", "content": text}, nil)
	webChunk(w, map[string]any{}, "stop")
	_, _ = io.WriteString(w, "data: [DONE]\n\n")
}

func webToolCall(w io.Writer, id, name string, input map[string]any) {
	args, _ := json.Marshal(input)
	webChunk(w, map[string]any{"role": "assistant", "tool_calls": []any{map[string]any{
		"index": 0, "id": id, "type": "function",
		"function": map[string]any{"name": name, "arguments": string(args)},
	}}}, nil)
	webChunk(w, map[string]any{}, "tool_calls")
	_, _ = io.WriteString(w, "data: [DONE]\n\n")
}
