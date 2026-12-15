package responsesws

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"charm.land/catwalk/pkg/catwalk"
	"charm.land/fantasy"
	"charm.land/fantasy/providers/anthropic"
	"charm.land/fantasy/providers/openai"
	"charm.land/fantasy/providers/openaicompat"
	"github.com/PHPCraftdream/rush/internal/agent/provider/cliprovider"
	"github.com/PHPCraftdream/rush/internal/agent/provider/codexprovider"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit/apimode"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/config/domains/oauth"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
)

var errPublicResponses = errors.New("public responses provider reached")

// recordingDeps is the ProviderDeps fake: it records which root-side adapters
// the build reached and with what.
type recordingDeps struct {
	apiStore    *apimode.Store
	bearerCalls int
	publicCalls int
	publicBase  string
	publicKey   string
	publicHdrs  map[string]string
}

func (*recordingDeps) ConfigStore() *config.ConfigStore { return nil }
func (d *recordingDeps) APIStore() *apimode.Store       { return d.apiStore }
func (*recordingDeps) Permissions() permission.Service  { return nil }
func (*recordingDeps) Sessions() coresession.Service    { return nil }
func (*recordingDeps) NewMCPProxy() cliprovider.ExternalMCPProxy {
	return nil
}

func (d *recordingDeps) WithOAuthBearerClient(pc config.ProviderConfig, client *http.Client) *http.Client {
	d.bearerCalls++
	return client
}

func (*recordingDeps) CodexWebSocketOptions() []codexprovider.WebSocketOptions {
	return nil
}

func (d *recordingDeps) BuildPublicResponsesProvider(pc config.ProviderConfig, baseURL, apiKey string, headers map[string]string, client *http.Client) (fantasy.Provider, error) {
	d.publicCalls++
	d.publicBase = baseURL
	d.publicKey = apiKey
	d.publicHdrs = headers
	return nil, errPublicResponses
}

var _ ProviderDeps = &recordingDeps{}

func buildCfg() *config.Config { return &config.Config{Options: &config.Options{}} }

func TestIsExactoSupportedMatchesExactly(t *testing.T) {
	supported := []string{
		"moonshotai/kimi-k2-0905",
		"deepseek/deepseek-v3.1-terminus",
		"z-ai/glm-4.6",
		"openai/gpt-oss-120b",
		"qwen/qwen3-coder",
	}
	for _, id := range supported {
		if !IsExactoSupported(id) {
			t.Fatalf("IsExactoSupported(%q) = false, want true", id)
		}
	}
	for _, id := range []string{"", "openai/gpt-4o", "moonshotai/kimi-k2-0905:exacto"} {
		if IsExactoSupported(id) {
			t.Fatalf("IsExactoSupported(%q) = true, want false", id)
		}
	}
}

func TestHasRefreshableCredential(t *testing.T) {
	cases := []struct {
		name string
		pc   config.ProviderConfig
		want bool
	}{
		{"empty", config.ProviderConfig{}, false},
		{"oauth token", config.ProviderConfig{OAuthToken: &oauth.Token{AccessToken: "t"}}, true},
		{"template key", config.ProviderConfig{APIKeyTemplate: "$SECRET"}, true},
		{"static key", config.ProviderConfig{APIKeyTemplate: "sk-static"}, false},
	}
	for _, c := range cases {
		if got := HasRefreshableCredential(c.pc); got != c.want {
			t.Errorf("%s: HasRefreshableCredential = %v, want %v", c.name, got, c.want)
		}
	}
}

func TestBuildOpenAIAmbientRoutesThroughThePublicResponsesAdapter(t *testing.T) {
	deps := &recordingDeps{}
	pc := config.ProviderConfig{ID: "openai", Type: openai.Name, ExtraHeaders: map[string]string{"x-one": "1"}}
	_, err := NewProviderBuildComponent(deps).BuildProviderWithValuesInner(buildCfg(), pc, config.SelectedModel{}, false, "sk-key", "https://example.invalid/v1", true)
	if !errors.Is(err, errPublicResponses) {
		t.Fatalf("got %v, want the public responses adapter's result", err)
	}
	if deps.publicCalls != 1 || deps.publicBase != "https://example.invalid/v1" || deps.publicKey != "sk-key" {
		t.Fatalf("adapter calls=%d base=%q key=%q, want 1 call with the build's base URL and key", deps.publicCalls, deps.publicBase, deps.publicKey)
	}
	if deps.bearerCalls != 1 {
		t.Fatalf("OAuth bearer wrap ran %d times, want 1 before the type switch", deps.bearerCalls)
	}
	// The headers handed over are a copy: the provider config must not be
	// mutated through them.
	deps.publicHdrs["x-two"] = "2"
	if _, leaked := pc.ExtraHeaders["x-two"]; leaked {
		t.Fatal("the build shared the provider config's header map instead of cloning it")
	}
	if deps.publicHdrs["x-one"] != "1" {
		t.Fatalf("headers = %v, want the config's extra headers carried over", deps.publicHdrs)
	}
}

func TestBuildOpenAIWithoutAmbientAuthBuildsTheDirectProvider(t *testing.T) {
	deps := &recordingDeps{}
	pc := config.ProviderConfig{ID: "openai", Type: openai.Name}
	p, err := NewProviderBuildComponent(deps).BuildProviderWithValuesInner(buildCfg(), pc, config.SelectedModel{}, false, "sk-key", "https://example.invalid/v1", false)
	if err != nil || p == nil {
		t.Fatalf("got %v, %v, want a direct openai provider", p, err)
	}
	if deps.publicCalls != 0 {
		t.Fatalf("the public responses adapter ran %d times without ambient auth, want 0", deps.publicCalls)
	}
}

func TestBuildUnsupportedProviderTypeIsRefused(t *testing.T) {
	deps := &recordingDeps{}
	pc := config.ProviderConfig{ID: "weird", Type: "no-such-provider-type"}
	p, err := NewProviderBuildComponent(deps).BuildProviderWithValuesInner(buildCfg(), pc, config.SelectedModel{}, false, "k", "https://example.invalid", false)
	if p != nil || err == nil || !strings.Contains(err.Error(), "provider type not supported") {
		t.Fatalf("got %v, %v, want a 'provider type not supported' error", p, err)
	}
}

func TestBuildCodexWithoutAStoreUsesTheStaticTokenAndSkipsTheBearerWrap(t *testing.T) {
	t.Run("a token builds the codex provider", func(t *testing.T) {
		deps := &recordingDeps{}
		pc := config.ProviderConfig{ID: "openai-codex", OAuthToken: &oauth.Token{AccessToken: "tok"}}
		p, err := NewProviderBuildComponent(deps).BuildProviderWithValuesInner(buildCfg(), pc, config.SelectedModel{}, false, "", "", false)
		if err != nil || p == nil || p.Name() != codexprovider.Name {
			t.Fatalf("got %v, %v, want the codex provider", p, err)
		}
		if deps.bearerCalls != 0 {
			t.Fatalf("OAuth bearer wrap ran %d times for codex, want 0 (codex returns before it)", deps.bearerCalls)
		}
	})
	t.Run("no token is refused", func(t *testing.T) {
		pc := config.ProviderConfig{ID: "openai-codex"}
		if _, err := NewProviderBuildComponent(&recordingDeps{}).BuildProviderWithValuesInner(buildCfg(), pc, config.SelectedModel{}, false, "", "", false); err == nil {
			t.Fatal("want an error without an OAuth access token")
		}
	})
}

func TestBuildOpenCodeMessagesModelUsesTheAnthropicProvider(t *testing.T) {
	deps := &recordingDeps{}
	pc := config.ProviderConfig{ID: "opencode-go", Type: openai.Name}
	p, err := NewProviderBuildComponent(deps).BuildProviderWithValuesInner(buildCfg(), pc, config.SelectedModel{Model: "qwen3.7-max"}, false, "k", "https://example.invalid/v1", false)
	if err != nil || p == nil || p.Name() != anthropic.Name {
		t.Fatalf("got %v, %v, want an anthropic-protocol provider for an opencode messages model", p, err)
	}
	if deps.bearerCalls != 0 || deps.publicCalls != 0 {
		t.Fatalf("bearer=%d public=%d, want 0/0 (the opencode branch returns first)", deps.bearerCalls, deps.publicCalls)
	}
}

func TestBuildOpenCodeUsesCarriedResponsesDecisionWithoutStoreLookup(t *testing.T) {
	deps := &recordingDeps{apiStore: nil}
	pc := config.ProviderConfig{ID: "opencode-go", Type: openaicompat.Name}
	p, err := NewProviderBuildComponent(deps).BuildProviderWithValuesInner(
		buildCfg(), pc, config.SelectedModel{Model: "unlisted", API: string(apimode.Responses)}, false,
		"k", "https://example.invalid/v1", false,
	)
	if err != nil || p == nil || p.Name() != openai.Name {
		t.Fatalf("got %v, %v, want carried Responses API routing without a store", p, err)
	}
}

func TestBuildOpenCodeLearnedResponsesModelUsesEffectiveBaseURL(t *testing.T) {
	store := apimode.NewStore(t.TempDir())
	if err := store.Put("opencode-go", "https://effective.example/v1", "learned-model", apimode.Responses); err != nil {
		t.Fatal(err)
	}
	deps := &recordingDeps{apiStore: store}
	pc := config.ProviderConfig{ID: "opencode-go", Type: openaicompat.Name, BaseURL: "https://configured.example/v1"}
	p, err := NewProviderBuildComponent(deps).BuildProviderWithValuesInner(buildCfg(), pc, config.SelectedModel{Model: "learned-model"}, false, "k", "https://effective.example/v1", false)
	if err != nil || p == nil || p.Name() != openai.Name {
		t.Fatalf("got %v, %v, want learned OpenCode model routed to Responses", p, err)
	}
}

func TestBuildOpenCodeLearnedResponsesModelPostsToolCallToResponses(t *testing.T) {
	var path string
	var body map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"r1","object":"response","status":"completed","output":[{"type":"function_call","id":"fc1","call_id":"call1","name":"lookup","arguments":"{}","status":"completed"}],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}`))
	}))
	defer srv.Close()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)
	store := apimode.NewStoreWithClock(t.TempDir(), func() time.Time { return now })
	if err := store.Put("opencode-go", srv.URL+"/v1", "learned-model", apimode.Responses); err != nil {
		t.Fatal(err)
	}
	deps := &recordingDeps{apiStore: store}
	pc := config.ProviderConfig{ID: "opencode-go", Type: openaicompat.Name, BaseURL: srv.URL + "/v1"}
	model := agentcall.Model{CatwalkCfg: catwalk.Model{ID: "learned-model", CanReason: true, ReasoningLevels: []string{"low", "high"}}, ModelCfg: config.SelectedModel{Provider: "opencode-go", Model: "learned-model", ReasoningEffort: "high"}}
	model.API, model.APISource = func() (string, string) {
		api, source := modelkit.ResolveModelAPI(store, pc.ID, pc.BaseURL, model.CatwalkCfg.ID)
		return string(api), source
	}()
	now = now.Add(14*24*time.Hour + time.Nanosecond)
	selected := model.ModelCfg
	selected.API, selected.APISource = model.API, model.APISource
	options := modelkit.GetProviderOptions("session", model, pc, store)
	rawOptions, ok := options[openai.Name]
	if !ok {
		t.Fatalf("provider options keys=%v, want typed Responses options under openai", options)
	}
	responsesOptions, ok := rawOptions.(*openai.ResponsesProviderOptions)
	if !ok || responsesOptions.ReasoningEffort == nil || *responsesOptions.ReasoningEffort != openai.ReasoningEffort("high") {
		t.Fatalf("openai options=%#v, want typed Responses options with high effort", rawOptions)
	}
	p, err := NewProviderBuildComponent(deps).BuildProviderWithValuesInner(buildCfg(), pc, selected, false, "k", pc.BaseURL, false)
	if err != nil {
		t.Fatal(err)
	}
	lm, err := p.LanguageModel(t.Context(), "learned-model")
	if err != nil {
		t.Fatal(err)
	}
	choice := fantasy.ToolChoiceRequired
	response, err := lm.Generate(t.Context(), fantasy.Call{Prompt: fantasy.Prompt{fantasy.NewUserMessage("use lookup")}, Tools: []fantasy.Tool{fantasy.FunctionTool{Name: "lookup", Description: "test tool", InputSchema: map[string]any{"type": "object", "properties": map[string]any{}}}}, ToolChoice: &choice, ProviderOptions: options})
	if err != nil {
		t.Fatal(err)
	}
	if path != "/v1/responses" {
		t.Fatalf("path = %q, want /v1/responses", path)
	}
	if body["tool_choice"] != "required" || response.Content.ToolCalls() == nil {
		t.Fatalf("tool-use generation body=%v response=%v; want required tool call", body, response)
	}
}

func TestBuildOpenCodeUnlearnedModelPostsToChatCompletions(t *testing.T) {
	var path string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
		var request map[string]any
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if request["tool_choice"] == "required" {
			_, _ = w.Write([]byte(`{"id":"c2","object":"chat.completion","created":1,"model":"unlisted","choices":[{"index":0,"message":{"role":"assistant","tool_calls":[{"id":"call1","type":"function","function":{"name":"lookup","arguments":"{}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`))
			return
		}
		_, _ = w.Write([]byte(`{"id":"c1","object":"chat.completion","created":1,"model":"unlisted","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`))
	}))
	defer srv.Close()
	deps := &recordingDeps{apiStore: apimode.Open(t.TempDir())}
	pc := config.ProviderConfig{ID: "opencode-go", Type: openaicompat.Name, BaseURL: srv.URL + "/v1"}
	p, err := NewProviderBuildComponent(deps).BuildProviderWithValuesInner(buildCfg(), pc, config.SelectedModel{Model: "unlisted"}, false, "k", pc.BaseURL, false)
	if err != nil {
		t.Fatal(err)
	}
	lm, err := p.LanguageModel(t.Context(), "unlisted")
	if err != nil {
		t.Fatal(err)
	}
	_, err = lm.Generate(t.Context(), fantasy.Call{Prompt: fantasy.Prompt{fantasy.NewUserMessage("hi")}})
	if err != nil {
		t.Fatal(err)
	}
	choice := fantasy.ToolChoiceRequired
	_, err = lm.Generate(t.Context(), fantasy.Call{Prompt: fantasy.Prompt{fantasy.NewUserMessage("use lookup")}, Tools: []fantasy.Tool{fantasy.FunctionTool{Name: "lookup", Description: "test tool", InputSchema: map[string]any{"type": "object", "properties": map[string]any{}}}}, ToolChoice: &choice})
	if err != nil {
		t.Fatal(err)
	}
	if path != "/v1/chat/completions" {
		t.Fatalf("path = %q, want /v1/chat/completions", path)
	}
}

func TestBuildOpenCodeResponsesModelUsesTheResponsesProvider(t *testing.T) {
	deps := &recordingDeps{}
	pc := config.ProviderConfig{ID: "opencode-go", Type: openaicompat.Name}
	p, err := NewProviderBuildComponent(deps).BuildProviderWithValuesInner(buildCfg(), pc, config.SelectedModel{Model: "subq-savant-1.4-free"}, false, "k", "https://example.invalid/v1", false)
	if err != nil || p == nil || p.Name() != openai.Name {
		t.Fatalf("got %v, %v, want an openai (Responses API) provider for an opencode responses model", p, err)
	}
	other, err := NewProviderBuildComponent(deps).BuildProviderWithValuesInner(buildCfg(), pc, config.SelectedModel{Model: "hy4-flash"}, false, "k", "https://example.invalid/v1", false)
	if err != nil || other == nil || other.Name() != openaicompat.Name {
		t.Fatalf("got %v, %v, want the chat-completions provider for every other opencode model", other, err)
	}
}
