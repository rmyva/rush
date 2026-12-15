package responsesws

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"charm.land/fantasy"
	"charm.land/fantasy/providers/openai"
	"github.com/PHPCraftdream/rush/internal/agent/provider/cliprovider"
	"github.com/PHPCraftdream/rush/internal/agent/provider/codexprovider"
	"github.com/PHPCraftdream/rush/internal/agent/provider/nettransport"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/transportnote"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/dev/testguard"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/gorilla/websocket"
	_ "github.com/joho/godotenv/autoload"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) {
	slog.SetLogLoggerLevel(slog.LevelError)
	testguard.Main(m)
}

type publicResponsesTestTransport func(*http.Request) (*http.Response, error)

func (f publicResponsesTestTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func publicResponsesLocalClient(server *httptest.Server) *http.Client {
	target, _ := url.Parse(server.URL)
	return &http.Client{Transport: publicResponsesTestTransport(func(r *http.Request) (*http.Response, error) {
		copy := r.Clone(r.Context())
		copy.URL.Scheme, copy.URL.Host = target.Scheme, target.Host
		copy.Host = target.Host
		return server.Client().Transport.RoundTrip(copy)
	})}
}

func publicResponsesCapture[T any](t *testing.T, ctx context.Context, capture <-chan T, label string) T {
	t.Helper()
	select {
	case value := <-capture:
		return value
	case <-ctx.Done():
		t.Fatalf("waiting for %s: %v", label, ctx.Err())
	}
	var zero T
	return zero
}

func publicResponsesConnectProxy(t *testing.T, target string) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	attempts := &atomic.Int32{}
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect || r.Host != target {
			t.Error("unexpected proxy route")
			http.Error(w, "unexpected route", http.StatusBadGateway)
			return
		}
		attempts.Add(1)
		upstream, err := (&net.Dialer{Timeout: 2 * time.Second}).DialContext(r.Context(), "tcp", target)
		if err != nil {
			t.Error(err)
			http.Error(w, "target unavailable", http.StatusBadGateway)
			return
		}
		defer upstream.Close()
		downstream, buffered, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer downstream.Close()
		if _, err = buffered.WriteString("HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
			t.Error(err)
			return
		}
		if err = buffered.Flush(); err != nil {
			t.Error(err)
			return
		}
		done := make(chan struct{})
		go func() { defer close(done); _, _ = io.Copy(upstream, buffered); _ = upstream.Close() }()
		_, _ = io.Copy(downstream, upstream)
		_ = downstream.Close()
		_ = upstream.Close()
		<-done
	}))
	t.Cleanup(proxy.Close)
	return proxy, attempts
}

func publicResponsesTestModel(t *testing.T, server *httptest.Server, current func(context.Context) (PublicResponsesPolicy, error)) fantasy.LanguageModel {
	t.Helper()
	manager := nettransport.NewResponsesWSManager(t.Context(), 4)
	t.Cleanup(func() { _ = manager.Close() })
	p, err := NewPublicResponsesProvider("https://api.openai.com/v1", "public-test-key", nil, manager, strings.Replace(server.URL, "http://", "ws://", 1), current, nil)
	require.NoError(t, err)
	model, err := p.LanguageModel(t.Context(), "gpt-5.4")
	require.NoError(t, err)
	return model
}

func publicResponsesTestContext(t *testing.T) context.Context {
	return context.WithValue(t.Context(), cliprovider.SessionIDContextKey, "public-session")
}

func collectPublicResponsesStream(ctx context.Context, model fantasy.LanguageModel, call fantasy.Call) ([]fantasy.StreamPart, error) {
	stream, err := model.Stream(ctx, call)
	if err != nil {
		return nil, err
	}
	var parts []fantasy.StreamPart
	for part := range stream {
		if part.Type == fantasy.StreamPartTypeError {
			return parts, part.Error
		}
		// ReceivedAt is a wall-clock stamp; zero it so streams compare by content.
		part.ReceivedAt = time.Time{}
		parts = append(parts, part)
	}
	return parts, nil
}

var publicResponsesTestEvents = []string{
	`{"type":"response.created","response":{"id":"resp-public","status":"in_progress"}}`,
	`{"type":"response.output_item.added","output_index":0,"item":{"type":"message","id":"msg-public","role":"assistant","content":[]}}`,
	`{"type":"response.output_text.delta","item_id":"msg-public","output_index":0,"content_index":0,"delta":"answer"}`,
	`{"type":"response.output_item.done","output_index":0,"item":{"type":"message","id":"msg-public","role":"assistant","content":[{"type":"output_text","text":"answer"}]}}`,
	`{"type":"response.output_item.added","output_index":1,"item":{"type":"reasoning","id":"rs-public","summary":[],"encrypted_content":"opaque"}}`,
	`{"type":"response.reasoning_summary_part.added","item_id":"rs-public","output_index":1,"summary_index":0,"part":{"type":"summary_text","text":""}}`,
	`{"type":"response.reasoning_summary_text.delta","item_id":"rs-public","output_index":1,"summary_index":0,"delta":"reason"}`,
	`{"type":"response.output_item.done","output_index":1,"item":{"type":"reasoning","id":"rs-public","summary":[{"type":"summary_text","text":"reason"}],"encrypted_content":"opaque"}}`,
	`{"type":"response.output_item.added","output_index":2,"item":{"type":"function_call","id":"fc-public","call_id":"call-public","name":"lookup","arguments":""}}`,
	`{"type":"response.function_call_arguments.delta","output_index":2,"item_id":"fc-public","delta":"{ \"n\": 9007199254740993 }"}`,
	`{"type":"response.output_item.done","output_index":2,"item":{"type":"function_call","id":"fc-public","call_id":"call-public","name":"lookup","arguments":"{ \"n\": 9007199254740993 }"}}`,
	`{"type":"response.completed","response":{"id":"resp-public","status":"completed","output":[],"usage":{"input_tokens":12,"output_tokens":3,"total_tokens":15,"input_tokens_details":{"cached_tokens":2},"output_tokens_details":{"reasoning_tokens":1}}}}`,
}

func TestPublicResponsesWebSocketPinnedSDKParityAndReuse(t *testing.T) {
	var upgrades, requests, httpRequests atomic.Int32
	frames, httpFrames, headers := make(chan []byte, 8), make(chan []byte, 4), make(chan http.Header, 8)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !websocket.IsWebSocketUpgrade(r) {
			httpRequests.Add(1)
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
				return
			}
			httpFrames <- body
			w.Header().Set("Content-Type", "text/event-stream")
			for _, event := range publicResponsesTestEvents {
				_, _ = fmt.Fprintf(w, "data: %s\n\n", event)
			}
			return
		}
		upgrades.Add(1)
		headers <- r.Header.Clone()
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		for {
			_, raw, err := conn.ReadMessage()
			if err != nil {
				return
			}
			requests.Add(1)
			frames <- raw
			for _, event := range publicResponsesTestEvents {
				if err = conn.WriteMessage(websocket.TextMessage, []byte(event)); err != nil {
					return
				}
			}
		}
	}))
	defer server.Close()
	client := publicResponsesLocalClient(server)
	resolvedNetwork := nettransport.ResolveNetworkConfig(nil, &config.NetworkConfig{Proxy: config.ProxyNone})
	policy := PublicResponsesPolicy{APIKey: "public-test-key", Headers: map[string]string{"OpenAI-Project": "project-test"}, Client: client, Network: resolvedNetwork}
	model := publicResponsesTestModel(t, server, func(context.Context) (PublicResponsesPolicy, error) { return policy, nil })
	p, err := openai.New(openai.WithAPIKey("public-test-key"), openai.WithUseResponsesAPI(), openai.WithHTTPClient(client))
	require.NoError(t, err)
	referenceModel, err := p.LanguageModel(t.Context(), "gpt-5.4")
	require.NoError(t, err)
	cacheKey, instructions := "cache-test", "precise"
	call := fantasy.Call{
		Prompt:          fantasy.Prompt{{Role: fantasy.MessageRoleUser, Content: []fantasy.MessagePart{fantasy.TextPart{Text: "question"}}}},
		Headers:         map[string]string{"OpenAI-Project": "call-project"},
		ProviderOptions: fantasy.ProviderOptions{openai.Name: &openai.ResponsesProviderOptions{PromptCacheKey: &cacheKey, Instructions: &instructions}},
		Tools:           []fantasy.Tool{fantasy.FunctionTool{Name: "lookup", InputSchema: map[string]any{"type": "object", "properties": map[string]any{"n": map[string]any{"type": "integer"}}}}},
	}
	ctx, cancel := context.WithTimeout(publicResponsesTestContext(t), 5*time.Second)
	defer cancel()
	reference, err := collectPublicResponsesStream(ctx, referenceModel, call)
	require.NoError(t, err)
	seenTool, seenReason := false, false
	for _, part := range reference {
		if part.Type == fantasy.StreamPartTypeToolCall {
			seenTool = true
			require.Equal(t, `{ "n": 9007199254740993 }`, part.ToolCallInput)
		}
		if part.Type == fantasy.StreamPartTypeReasoningDelta && part.Delta == "reason" {
			seenReason = true
		}
	}
	require.True(t, seenTool)
	require.True(t, seenReason)
	require.EqualValues(t, 2, reference[len(reference)-1].Usage.CacheReadTokens)
	expected, err := nettransport.ResponsesWSFullFrame(publicResponsesCapture(t, ctx, httpFrames, "reference HTTP request"))
	require.NoError(t, err)
	for step := range 2 {
		parts, err := collectPublicResponsesStream(ctx, model, call)
		require.NoError(t, err)
		require.Equal(t, reference, parts)
		require.EqualValues(t, 1, httpRequests.Load(), "unexpected HTTP fallback: upgrades=%d websocket_requests=%d", upgrades.Load(), requests.Load())
		require.EqualValues(t, 1, upgrades.Load(), "expected one reusable WebSocket")
		require.EqualValues(t, step+1, requests.Load(), "expected a WebSocket request for every parity exchange")
		raw := publicResponsesCapture(t, ctx, frames, "WebSocket request frame")
		require.JSONEq(t, string(expected), string(raw))
		var body map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(raw, &body))
		require.NotContains(t, body, "stream")
		require.NotContains(t, body, "background")
		require.NotContains(t, body, "previous_response_id")
		require.JSONEq(t, `"response.create"`, string(body["type"]))
	}
	header := publicResponsesCapture(t, ctx, headers, "WebSocket handshake headers")
	require.Equal(t, "Bearer public-test-key", header.Get("Authorization"))
	require.Equal(t, "call-project", header.Get("OpenAI-Project"))
	require.Empty(t, header.Get("chatgpt-account-id"))
	require.Empty(t, header.Get("OpenAI-Beta"))
	// Full body parity includes pinned SDK options/tools rather than a rewrite.
	var expectedBody map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(expected, &expectedBody))
	require.JSONEq(t, `false`, string(expectedBody["store"]))
	require.EqualValues(t, 1, upgrades.Load())
	require.EqualValues(t, 2, requests.Load())
	require.EqualValues(t, 1, httpRequests.Load())
}

func TestPublicResponsesWebSocketUnsupportedFallbackBeforeSendOnly(t *testing.T) {
	var upgrades, httpRequests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if websocket.IsWebSocketUpgrade(r) {
			upgrades.Add(1)
			w.WriteHeader(http.StatusUpgradeRequired)
			return
		}
		httpRequests.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		for _, event := range publicResponsesTestEvents {
			_, _ = fmt.Fprintf(w, "data: %s\n\n", event)
		}
	}))
	defer server.Close()
	model := publicResponsesTestModel(t, server, func(context.Context) (PublicResponsesPolicy, error) {
		return PublicResponsesPolicy{APIKey: "public-test-key", Client: publicResponsesLocalClient(server)}, nil
	})
	for range 2 {
		_, err := collectPublicResponsesStream(publicResponsesTestContext(t), model, fantasy.Call{})
		require.NoError(t, err)
	}
	require.EqualValues(t, 1, upgrades.Load())
	require.EqualValues(t, 2, httpRequests.Load())
}

func TestPublicResponsesWebSocketCurrentCredentialsNetworkAndLogout(t *testing.T) {
	var requests, httpRequests atomic.Int32
	headers, closed := make(chan http.Header, 8), make(chan struct{}, 8)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !websocket.IsWebSocketUpgrade(r) {
			httpRequests.Add(1)
			w.WriteHeader(500)
			return
		}
		headers <- r.Header.Clone()
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer func() { _ = conn.Close(); closed <- struct{}{} }()
		for {
			if _, _, err = conn.ReadMessage(); err != nil {
				return
			}
			requests.Add(1)
			for _, event := range publicResponsesTestEvents {
				if err = conn.WriteMessage(websocket.TextMessage, []byte(event)); err != nil {
					return
				}
			}
		}
	}))
	defer server.Close()
	endpoint, err := url.Parse(server.URL)
	require.NoError(t, err)
	proxy, proxyAttempts := publicResponsesConnectProxy(t, endpoint.Host)
	ctx, cancel := context.WithTimeout(publicResponsesTestContext(t), 5*time.Second)
	defer cancel()
	token := "first-key"
	network := config.NetworkConfig{}
	model := publicResponsesTestModel(t, server, func(context.Context) (PublicResponsesPolicy, error) {
		if token == "" {
			return PublicResponsesPolicy{}, errors.New("logged out")
		}
		return PublicResponsesPolicy{APIKey: token, Network: network, Client: publicResponsesLocalClient(server)}, nil
	})
	for step := 0; step < 3; step++ {
		if step == 1 {
			token = "second-key"
		}
		if step == 2 {
			network = nettransport.ResolveNetworkConfig(nil, &config.NetworkConfig{Proxy: proxy.URL})
		}
		_, err := collectPublicResponsesStream(ctx, model, fantasy.Call{})
		require.NoError(t, err)
		require.Zero(t, httpRequests.Load(), "credential/network checks must not use HTTP fallback")
		header := publicResponsesCapture(t, ctx, headers, "current-credential WebSocket handshake")
		require.Equal(t, "Bearer "+token, header.Get("Authorization"))
	}
	token = ""
	_, err = collectPublicResponsesStream(ctx, model, fantasy.Call{})
	require.Error(t, err)
	for range 3 {
		select {
		case <-closed:
		case <-time.After(2 * time.Second):
			t.Fatal("revoked connection remained open")
		}
	}
	require.EqualValues(t, 3, requests.Load())
	require.EqualValues(t, 1, proxyAttempts.Load(), "the network revision must traverse the real CONNECT proxy")
	require.Zero(t, httpRequests.Load())
}

func TestPublicResponsesWebSocketConsumerStopClosesConnection(t *testing.T) {
	entered, closed := make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		if _, _, err = conn.ReadMessage(); err != nil {
			return
		}
		close(entered)
		_ = conn.WriteMessage(websocket.TextMessage, []byte(publicResponsesTestEvents[1]))
		_, _, _ = conn.ReadMessage()
		close(closed)
	}))
	defer server.Close()
	model := publicResponsesTestModel(t, server, func(context.Context) (PublicResponsesPolicy, error) {
		return PublicResponsesPolicy{APIKey: "public-test-key", Client: publicResponsesLocalClient(server)}, nil
	})
	stream, err := model.Stream(publicResponsesTestContext(t), fantasy.Call{})
	require.NoError(t, err)
	for range stream {
		break
	}
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("request did not reach peer")
	}
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("consumer stop did not close peer")
	}
}

// Hand trace: a websocket side note left by the turn's own exchange
// (exchange_seq 3) for a session must survive an ineligible/title fallback
// write for the SAME session, because title generation shares the session id
// and may take an earlier fallback such as policy_http before the ineligible
// check — so the gate is the streaming attempt plus the title-generation
// context, never the fallback reason. Mutation revert check: allowing the
// ineligible/title fallback write to replace the note (dropping the attempt
// and context gate in logPublicResponsesFallback) makes the FIRST fallback
// call below overwrite the seeded note with an http_fallback note whose
// exchange_seq is 0, so `require.EqualValues(t, 3, note.ExchangeSeq)` is the
// first failing assertion — the preceding `require.True(t, ok)` still passes
// because TakeTransport finds a (wrong) note.
func TestPublicResponsesFallback_TitleAndIneligibleWritesDoNotReplaceTurnNote(t *testing.T) {
	transportnote.ResetTransportNotesForTest()
	t.Cleanup(transportnote.ResetTransportNotesForTest)
	seed := func() {
		transportnote.NoteTransport(session.HashID("conv-note"), transportnote.TransportObs{
			Transport: transportnote.TransportWebSocket, ExchangeSeq: 3, ConnAgeMs: 12_000, At: time.Unix(1, 0),
		})
	}
	// Ineligible fallback with NO attempt (non-streaming caller): no write.
	seed()
	logPublicResponsesFallback(context.Background(), "conv-note", "ineligible_request", nil)
	note, ok := transportnote.TakeTransport(session.HashID("conv-note"))
	require.True(t, ok)
	require.EqualValues(t, 3, note.ExchangeSeq)
	require.Equal(t, transportnote.TransportWebSocket, note.Transport, "the turn's websocket note must survive")
	require.Empty(t, note.FallbackReason)
	// Title generation: a streaming attempt exists but the context marks the
	// call as cosmetic — still no write.
	seed()
	logPublicResponsesFallback(context.WithValue(context.Background(), cliprovider.TitleGenerationContextKey, true),
		"conv-note", "ineligible_request", newPublicResponsesAttempt(nil, "", true))
	note, ok = transportnote.TakeTransport(session.HashID("conv-note"))
	require.True(t, ok)
	require.EqualValues(t, 3, note.ExchangeSeq)
	require.Equal(t, transportnote.TransportWebSocket, note.Transport)
	// Positive control: the turn's OWN streaming fallback does write.
	seed()
	logPublicResponsesFallback(context.Background(), "conv-note", "policy_http", newPublicResponsesAttempt(nil, "", true))
	note, ok = transportnote.TakeTransport(session.HashID("conv-note"))
	require.True(t, ok)
	require.Equal(t, transportnote.TransportHTTPFallback, note.Transport)
	require.Equal(t, "policy_http", note.FallbackReason)
}

// Hand trace: the Codex credential validity callback must reach the manager
// through the coordinator adapter, so a busy exchange survives a credential
// rotation while its lease retires at Release and is never reused.
func TestCodexTransportForwardsCredentialValidityToManager(t *testing.T) {
	handshakes, requests := &atomic.Int32{}, &atomic.Int32{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !websocket.IsWebSocketUpgrade(r) {
			w.WriteHeader(http.StatusUpgradeRequired)
			return
		}
		// Counted before the 101 goes out: a client that has dialed has
		// already been counted, so the final assertion cannot race the server
		// goroutine of a connection that never exchanged a message.
		handshakes.Add(1)
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
			requests.Add(1)
			if err := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.completed"}`)); err != nil {
				return
			}
		}
	}))
	defer server.Close()
	manager := nettransport.NewResponsesWSManager(t.Context(), 2)
	t.Cleanup(func() { _ = manager.Close() })
	var credential, policy atomic.Bool
	credential.Store(true)
	policy.Store(true)
	policyValue := codexprovider.WebSocketPolicy{Transport: codexprovider.WebSocketTransportAuto, NetworkIdentity: "net-1"}
	transport := NewCodexTransport(manager, func() (codexprovider.WebSocketPolicy, config.NetworkConfig, error) {
		return policyValue, config.NetworkConfig{}, nil
	})
	lease, err := transport.Acquire(t.Context(), codexprovider.WebSocketRequest{
		Endpoint: strings.Replace(server.URL, "http://", "ws://", 1),
		Policy:   policyValue, StillCurrent: policy.Load, CredentialCurrent: credential.Load,
		AuthToken: "tok", AccountID: "acct", AuthRevision: "rev-1", ConversationID: "conv",
	})
	require.NoError(t, err)
	require.NoError(t, lease.Conn().BeginExchange())
	require.NoError(t, lease.Conn().SendRaw(t.Context(), []byte(`{"type":"response.create"}`)))
	_, err = lease.Conn().ReceiveRaw(t.Context())
	require.NoError(t, err)
	credential.Store(false)
	// Acquire runs a sweep: the busy exchange must survive the rotation.
	sweep, err := manager.Acquire(t.Context(), nettransport.ResponsesWSOptions{
		Protocol: "codex-responses", Endpoint: strings.Replace(server.URL, "http://", "ws://", 1),
		ReadPolicy: nettransport.ResponsesWSReadRequestContext, AuthToken: "sweep", Network: config.NetworkConfig{}, StillCurrent: policy.Load,
		Owner: nettransport.ResponsesWSOwner{AccountID: "acct", AuthRevision: "rev-1", ConversationID: "conv-sweep"},
	}, 0)
	require.NoError(t, err)
	conn, ok := lease.Conn().(interface{ Reusable() bool })
	require.True(t, ok)
	require.NoError(t, lease.Conn().MarkCompleted())
	require.True(t, conn.Reusable(), "credential rotation must not sweep the active exchange")
	lease.Release()
	require.False(t, conn.Reusable(), "Release retires a credential-revoked connection")
	sweep.Release()
	credential.Store(true)
	fresh, err := transport.Acquire(t.Context(), codexprovider.WebSocketRequest{
		Endpoint: strings.Replace(server.URL, "http://", "ws://", 1),
		Policy:   policyValue, StillCurrent: policy.Load, CredentialCurrent: credential.Load,
		AuthToken: "tok", AccountID: "acct", AuthRevision: "rev-1", ConversationID: "conv",
	})
	require.NoError(t, err)
	require.NotSame(t, lease.Conn(), fresh.Conn(), "the retired connection is never reused")
	require.NoError(t, fresh.Conn().BeginExchange())
	require.NoError(t, fresh.Conn().SendRaw(t.Context(), []byte(`{"type":"response.create"}`)))
	_, err = fresh.Conn().ReceiveRaw(t.Context())
	require.NoError(t, err)
	require.NoError(t, fresh.Conn().MarkCompleted())
	fresh.Release()
	require.EqualValues(t, 3, handshakes.Load(), "retired leases open fresh handshakes")
	require.EqualValues(t, 2, requests.Load())
}
