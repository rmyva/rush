package responsesws

import (
	"errors"
	"net/http"
	"strings"
	"testing"

	"charm.land/fantasy"
	"charm.land/fantasy/providers/anthropic"
	"charm.land/fantasy/providers/openai"
	"charm.land/fantasy/providers/openaicompat"
	"github.com/PHPCraftdream/rush/internal/agent/provider/cliprovider"
	"github.com/PHPCraftdream/rush/internal/agent/provider/codexprovider"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/config/domains/oauth"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
)

var errPublicResponses = errors.New("public responses provider reached")

// recordingDeps is the ProviderDeps fake: it records which root-side adapters
// the build reached and with what.
type recordingDeps struct {
	bearerCalls int
	publicCalls int
	publicBase  string
	publicKey   string
	publicHdrs  map[string]string
}

func (*recordingDeps) ConfigStore() *config.ConfigStore { return nil }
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
