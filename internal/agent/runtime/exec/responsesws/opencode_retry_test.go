package responsesws

// Task #442 (API-B): the OpenCode chat-completions 400 retry on Responses,
// through the real provider build and SDK against an httptest gateway, plus
// unit tests of the stream wrapper on fake models.

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"charm.land/fantasy"
	"charm.land/fantasy/providers/openaicompat"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit/apimode"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/stretchr/testify/require"
)

const (
	openCodeSignatureBody = `{"error":{"message":"input/2/output: must be string; must be array ORIGINAL","type":"validation_error"}}`
	otherBadRequestBody   = `{"error":{"message":"bad ORIGINAL","type":"invalid_request_error"}}`
	alternateErrorBody    = `{"error":{"message":"ALTERNATE","type":"server_error"}}`
	healthyChatBody       = `{"id":"c1","object":"chat.completion","created":1,"model":"m1","choices":[{"index":0,"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`
	responsesJSONBody     = `{"id":"r1","object":"response","status":"completed","output":[{"type":"message","id":"m1","role":"assistant","status":"completed","content":[{"type":"output_text","text":"ok"}]}],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}`
	chatFirstChunk        = "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"par\"},\"finish_reason\":null}]}\n\n"
	responsesSSEBody      = "event: response.created\n" +
		"data: {\"type\":\"response.created\",\"response\":{\"id\":\"r1\"}}\n\n" +
		"event: response.output_text.delta\n" +
		"data: {\"type\":\"response.output_text.delta\",\"delta\":\"ok\"}\n\n" +
		"event: response.completed\n" +
		"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"r1\",\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n"
)

// gateway answers chat-completions with the validation 400 ONLY when the
// request carries a tool message (healthy otherwise) and records every path.
type gateway struct {
	mu    sync.Mutex
	paths []string

	chatToolStatus  int    // status for a chat request with a tool message (default 400)
	chatToolBody    string // body for it (default the validation signature)
	chatToolHeader  string // value of an X-Debug header on that response
	chatToolCut     bool   // instead: 200, one SSE chunk, then abort the connection
	responsesStatus int    // default 200
}

func (g *gateway) requests() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.paths...)
}

func (g *gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	g.mu.Lock()
	g.paths = append(g.paths, r.URL.Path)
	g.mu.Unlock()
	stream := bytes.Contains(body, []byte(`"stream":true`))
	switch {
	case strings.HasSuffix(r.URL.Path, "/chat/completions"):
		if !bytes.Contains(body, []byte(`"role":"tool"`)) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(healthyChatBody))
			return
		}
		if g.chatToolCut {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte(chatFirstChunk))
			w.(http.Flusher).Flush()
			panic(http.ErrAbortHandler)
		}
		status, text := g.chatToolStatus, g.chatToolBody
		if status == 0 {
			status = http.StatusBadRequest
		}
		if text == "" {
			text = openCodeSignatureBody
		}
		if g.chatToolHeader != "" {
			w.Header().Set("X-Debug", g.chatToolHeader)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(text))
	case strings.HasSuffix(r.URL.Path, "/responses"):
		if g.responsesStatus >= 400 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(g.responsesStatus)
			_, _ = w.Write([]byte(alternateErrorBody))
			return
		}
		if stream {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte(responsesSSEBody))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(responsesJSONBody))
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func toolResultPrompt() fantasy.Prompt {
	return fantasy.Prompt{
		fantasy.NewUserMessage("hi"),
		{Role: fantasy.MessageRoleTool, Content: []fantasy.MessagePart{
			fantasy.ToolResultPart{ToolCallID: "t1", Output: fantasy.ToolResultOutputContentText{Text: "result"}},
		}},
	}
}

func startGateway(t *testing.T, g *gateway) string {
	t.Helper()
	srv := httptest.NewServer(g)
	t.Cleanup(srv.Close)
	return srv.URL + "/v1"
}

func buildOpenCodeModel(t *testing.T, providerID, baseURL string, store *apimode.Store) fantasy.LanguageModel {
	t.Helper()
	provider, err := NewProviderBuildComponent(&recordingDeps{apiStore: store}).BuildProviderWithValuesInner(buildCfg(),
		config.ProviderConfig{ID: providerID, Type: openaicompat.Name, BaseURL: baseURL, APIKey: "k"},
		config.SelectedModel{Provider: providerID, Model: "m1"}, false, "k", baseURL, false)
	require.NoError(t, err)
	lm, err := provider.LanguageModel(t.Context(), "m1")
	require.NoError(t, err)
	return lm
}

func drain(sr fantasy.StreamResponse) (deltas []string, errs []error) {
	sr(func(p fantasy.StreamPart) bool {
		switch p.Type {
		case fantasy.StreamPartTypeTextDelta:
			deltas = append(deltas, p.Delta)
		case fantasy.StreamPartTypeError:
			errs = append(errs, p.Error)
		}
		return true
	})
	return deltas, errs
}

func suffixes(paths []string) []string {
	out := make([]string, len(paths))
	for i, p := range paths {
		out[i] = p[strings.LastIndex(p, "/v1")+3:]
	}
	return out
}

// The gateway rejects the tool result on chat: one retry on Responses, the
// record is learned, the same model and the next build go straight to
// Responses (zero further rejections).
// Revert: drop `armRetry = ...` in provider_build.go.
func TestOpenCodeRetryGenerateLearnsResponses(t *testing.T) {
	g := &gateway{}
	baseURL := startGateway(t, g)
	store := apimode.NewStore(t.TempDir())
	lm := buildOpenCodeModel(t, "opencode-go", baseURL, store)
	resp, err := lm.Generate(t.Context(), fantasy.Call{Prompt: toolResultPrompt()})
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, []string{"/chat/completions", "/responses"}, suffixes(g.requests()))
	learned, ok := store.Get("opencode-go", baseURL, "m1")
	require.True(t, ok)
	require.Equal(t, apimode.Responses, learned)

	_, err = lm.Generate(t.Context(), fantasy.Call{Prompt: toolResultPrompt()})
	require.NoError(t, err)
	require.Equal(t, []string{"/chat/completions", "/responses", "/responses"}, suffixes(g.requests()), "the same model keeps the learned API")

	next := buildOpenCodeModel(t, "opencode-go", baseURL, store)
	_, err = next.Generate(t.Context(), fantasy.Call{Prompt: toolResultPrompt()})
	require.NoError(t, err)
	require.Equal(t, []string{"/chat/completions", "/responses", "/responses", "/responses"}, suffixes(g.requests()), "the next build resolves the learned record: no rejected request")
}

// Revert: replace `iter.Pull`-based peek in Stream with a plain pass-through.
func TestOpenCodeRetryStreamLearnsResponses(t *testing.T) {
	g := &gateway{}
	baseURL := startGateway(t, g)
	store := apimode.NewStore(t.TempDir())
	lm := buildOpenCodeModel(t, "opencode-go", baseURL, store)
	sr, err := lm.Stream(t.Context(), fantasy.Call{Prompt: toolResultPrompt()})
	require.NoError(t, err)
	deltas, errs := drain(sr)
	require.Empty(t, errs, "the retry replaces the original error part")
	require.Equal(t, []string{"ok"}, deltas)
	require.Equal(t, []string{"/chat/completions", "/responses"}, suffixes(g.requests()))
	learned, ok := store.Get("opencode-go", baseURL, "m1")
	require.True(t, ok)
	require.Equal(t, apimode.Responses, learned)

	sr, err = lm.Stream(t.Context(), fantasy.Call{Prompt: toolResultPrompt()})
	require.NoError(t, err)
	drain(sr)
	require.Equal(t, []string{"/chat/completions", "/responses", "/responses"}, suffixes(g.requests()))
}

// A healthy call (no tool result) never retries and learns nothing.
func TestOpenCodeHealthyCallNeverRetries(t *testing.T) {
	g := &gateway{}
	baseURL := startGateway(t, g)
	store := apimode.NewStore(t.TempDir())
	lm := buildOpenCodeModel(t, "opencode-go", baseURL, store)
	_, err := lm.Generate(t.Context(), fantasy.Call{Prompt: fantasy.Prompt{fantasy.NewUserMessage("hi")}})
	require.NoError(t, err)
	require.Equal(t, []string{"/chat/completions"}, suffixes(g.requests()))
	_, ok := store.Get("opencode-go", baseURL, "m1")
	require.False(t, ok)
}

// Anything but the exact trigger returns the error untouched, retries nothing
// and learns nothing.
func TestOpenCodeNoRetryCases(t *testing.T) {
	cases := []struct {
		name     string
		provider string
		g        *gateway
	}{
		{"another 400", "opencode-go", &gateway{chatToolBody: otherBadRequestBody}},
		{"signature only in a header", "opencode-go", &gateway{chatToolBody: otherBadRequestBody, chatToolHeader: "validation_error input/1/output"}},
		{"a provider that is not OpenCode", "other-gateway", &gateway{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			baseURL := startGateway(t, tc.g)
			store := apimode.NewStore(t.TempDir())
			lm := buildOpenCodeModel(t, tc.provider, baseURL, store)
			_, err := lm.Generate(t.Context(), fantasy.Call{Prompt: toolResultPrompt()})
			require.Error(t, err)
			paths := suffixes(tc.g.requests())
			require.Equal(t, "/chat/completions", paths[0])
			require.NotContains(t, paths, "/responses", "no retry on the Responses API")
			_, ok := store.Get(tc.provider, baseURL, "m1")
			require.False(t, ok)
		})
	}
}

// The trigger predicate itself: only a 400 with the signature in the body and
// a real tool result qualifies.
// Revert: make promptHasToolResult return true, or shouldRetryOpenCode ignore the status.
func TestShouldRetryOpenCodePredicate(t *testing.T) {
	signature := &fantasy.ProviderError{StatusCode: http.StatusBadRequest, ResponseBody: []byte(openCodeSignatureBody)}
	require.True(t, shouldRetryOpenCode(signature, toolResultPrompt()))
	emptyTool := fantasy.Prompt{fantasy.NewUserMessage("hi"), {Role: fantasy.MessageRoleTool}}
	require.False(t, shouldRetryOpenCode(signature, emptyTool), "an empty tool message sends nothing on the wire")
	dump := &fantasy.ProviderError{
		StatusCode:   http.StatusBadRequest,
		ResponseBody: []byte("HTTP/1.1 400 Bad Request\r\nX-Debug: validation_error input/1/output\r\n\r\n" + otherBadRequestBody),
	}
	require.False(t, shouldRetryOpenCode(dump, toolResultPrompt()), "headers of a raw dump are not the body")
	require.False(t, shouldRetryOpenCode(errors.New("boom"), toolResultPrompt()))
	serverError := &fantasy.ProviderError{StatusCode: http.StatusInternalServerError, ResponseBody: []byte(openCodeSignatureBody)}
	require.False(t, shouldRetryOpenCode(serverError, toolResultPrompt()), "only a 400 qualifies")
}

// A failed retry surfaces the ORIGINAL error (the alternate's body differs),
// persists nothing and makes exactly one retry request.
// Revert: in Generate, return the retried error instead of `resp, err`.
func TestOpenCodeFailedRetryReturnsOriginalError(t *testing.T) {
	g := &gateway{responsesStatus: http.StatusBadRequest}
	baseURL := startGateway(t, g)
	store := apimode.NewStore(t.TempDir())
	lm := buildOpenCodeModel(t, "opencode-go", baseURL, store)

	_, err := lm.Generate(t.Context(), fantasy.Call{Prompt: toolResultPrompt()})
	require.Error(t, err)
	require.Contains(t, err.Error()+string(providerBody(err)), "ORIGINAL")
	require.NotContains(t, err.Error()+string(providerBody(err)), "ALTERNATE")

	sr, serr := lm.Stream(t.Context(), fantasy.Call{Prompt: toolResultPrompt()})
	require.NoError(t, serr)
	_, errs := drain(sr)
	require.Len(t, errs, 1)
	require.Contains(t, string(providerBody(errs[0])), "ORIGINAL")
	require.NotContains(t, string(providerBody(errs[0])), "ALTERNATE")

	require.Equal(t, []string{"/chat/completions", "/responses", "/chat/completions", "/responses"}, suffixes(g.requests()))
	_, ok := store.Get("opencode-go", baseURL, "m1")
	require.False(t, ok)
}

func providerBody(err error) []byte {
	var pe *fantasy.ProviderError
	if errors.As(err, &pe) {
		return pe.ResponseBody
	}
	return nil
}

// A failure AFTER a delivered part is never retried: the caller gets the part
// and then the error; one request, nothing learned.
func TestOpenCodeMidStreamFailureIsNotRetried(t *testing.T) {
	g := &gateway{chatToolCut: true}
	baseURL := startGateway(t, g)
	store := apimode.NewStore(t.TempDir())
	lm := buildOpenCodeModel(t, "opencode-go", baseURL, store)
	sr, err := lm.Stream(t.Context(), fantasy.Call{Prompt: toolResultPrompt()})
	require.NoError(t, err)
	deltas, errs := drain(sr)
	require.Equal(t, []string{"par"}, deltas, "the delivered part reaches the caller")
	require.NotEmpty(t, errs, "the failure surfaces as the caller's error")
	require.Equal(t, []string{"/chat/completions"}, suffixes(g.requests()))
	_, ok := store.Get("opencode-go", baseURL, "m1")
	require.False(t, ok)
}

type fakeModel struct{ stream fantasy.StreamResponse }

func (f fakeModel) Generate(context.Context, fantasy.Call) (*fantasy.Response, error) {
	return nil, errors.New("not used")
}

func (f fakeModel) Stream(context.Context, fantasy.Call) (fantasy.StreamResponse, error) {
	return f.stream, nil
}

func (f fakeModel) GenerateObject(context.Context, fantasy.ObjectCall) (*fantasy.ObjectResponse, error) {
	return nil, errors.New("not used")
}

func (f fakeModel) StreamObject(context.Context, fantasy.ObjectCall) (fantasy.ObjectStreamResponse, error) {
	return nil, errors.New("not used")
}
func (f fakeModel) Provider() string { return "fake" }
func (f fakeModel) Model() string    { return "m1" }

type fakeProvider struct{ lm fantasy.LanguageModel }

func (f fakeProvider) Name() string { return "fake" }
func (f fakeProvider) LanguageModel(context.Context, string) (fantasy.LanguageModel, error) {
	return f.lm, nil
}

func textPart(s string) fantasy.StreamPart {
	return fantasy.StreamPart{Type: fantasy.StreamPartTypeTextDelta, Delta: s}
}

func newRetryModel(inner, alternate fantasy.LanguageModel, store *apimode.Store) *openCodeRetryModel {
	return &openCodeRetryModel{inner: inner, retry: &openCodeRetry{
		providerID: "opencode-go", baseURL: "http://gw/v1", modelID: "m1", store: store,
		alternate: func() (fantasy.Provider, error) { return fakeProvider{lm: alternate}, nil },
	}}
}

// A healthy stream is relayed part by part: the first part reaches the caller
// while the upstream is still blocked, nothing is buffered.
// Revert: before `iter.Pull` in peek, drain `sr` (`sr(func(fantasy.StreamPart) bool { return true })`).
func TestOpenCodeStreamIsRelayedLazily(t *testing.T) {
	gate := make(chan struct{})
	inner := fakeModel{stream: func(yield func(fantasy.StreamPart) bool) {
		if !yield(textPart("one")) {
			return
		}
		<-gate
		yield(textPart("two"))
	}}
	m := newRetryModel(inner, nil, apimode.NewStore(t.TempDir()))
	sr, err := m.Stream(t.Context(), fantasy.Call{Prompt: toolResultPrompt()})
	require.NoError(t, err)
	got := make(chan string)
	go sr(func(p fantasy.StreamPart) bool { got <- p.Delta; return true })
	// The time bound only guards a failing run; the success path waits on the channel.
	guard := time.After(10 * time.Second)
	select {
	case first := <-got:
		require.Equal(t, "one", first)
	case <-guard:
		t.Fatal("the first part did not reach the caller while the upstream was blocked")
	}
	close(gate)
	select {
	case second := <-got:
		require.Equal(t, "two", second)
	case <-guard:
		t.Fatal("the second part never arrived")
	}
}

// The Responses model is learned only after its FIRST part is not an error: an
// alternate that fails at once leaves the original error and no record.
// Revert: call `m.learn(alt)` before the first-part check in tryAlternate.
func TestOpenCodeLearnsOnlyAfterAGoodFirstPart(t *testing.T) {
	originalErr := &fantasy.ProviderError{StatusCode: http.StatusBadRequest, ResponseBody: []byte(openCodeSignatureBody)}
	failing := fakeModel{stream: func(yield func(fantasy.StreamPart) bool) {
		yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeError, Error: originalErr})
	}}
	alternateFails := fakeModel{stream: func(yield func(fantasy.StreamPart) bool) {
		yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeError, Error: errors.New("ALTERNATE")})
	}}
	alternateWorks := fakeModel{stream: func(yield func(fantasy.StreamPart) bool) { yield(textPart("ok")) }}

	store := apimode.NewStore(t.TempDir())
	sr, err := newRetryModel(failing, alternateFails, store).Stream(t.Context(), fantasy.Call{Prompt: toolResultPrompt()})
	require.NoError(t, err)
	_, errs := drain(sr)
	require.Len(t, errs, 1)
	require.Contains(t, string(providerBody(errs[0])), "ORIGINAL")
	_, ok := store.Get("opencode-go", "http://gw/v1", "m1")
	require.False(t, ok, "an alternate whose first part is an error learns nothing")

	sr, err = newRetryModel(failing, alternateWorks, store).Stream(t.Context(), fantasy.Call{Prompt: toolResultPrompt()})
	require.NoError(t, err)
	deltas, errs := drain(sr)
	require.Empty(t, errs)
	require.Equal(t, []string{"ok"}, deltas)
	learned, ok := store.Get("opencode-go", "http://gw/v1", "m1")
	require.True(t, ok)
	require.Equal(t, apimode.Responses, learned)
}
