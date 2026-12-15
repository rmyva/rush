// Provider construction moved verbatim from internal/agent/coordinator_providers.go
// (task #226 lane providers). Package agent keeps thin delegates to these so
// existing callers and tests are untouched. Bodies are unchanged apart from
// the documented port accessors in the ledger
// (docs/plans/2026-12-02-providers-ledger.tsv).
package responsesws

import (
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"

	"charm.land/catwalk/pkg/catwalk"
	"charm.land/fantasy"
	"charm.land/fantasy/providers/anthropic"
	"charm.land/fantasy/providers/azure"
	"charm.land/fantasy/providers/bedrock"
	"charm.land/fantasy/providers/google"
	"charm.land/fantasy/providers/openai"
	"charm.land/fantasy/providers/openaicompat"
	"charm.land/fantasy/providers/openrouter"
	"charm.land/fantasy/providers/vercel"
	"github.com/PHPCraftdream/rush/internal/agent/provider/cliprovider"
	"github.com/PHPCraftdream/rush/internal/agent/provider/codexprovider"
	"github.com/PHPCraftdream/rush/internal/agent/provider/hyper"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit/apimode"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/provauth"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/config/providers/discover"
	"github.com/PHPCraftdream/rush/internal/kit/sync/event"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
)

// IsExactoSupported reports whether modelID is one of the openrouter Exacto
// supported models (moved verbatim from agent.isExactoSupported).
func IsExactoSupported(modelID string) bool {
	supportedModels := []string{
		"moonshotai/kimi-k2-0905",
		"deepseek/deepseek-v3.1-terminus",
		"z-ai/glm-4.6",
		"openai/gpt-oss-120b",
		"qwen/qwen3-coder",
	}
	return slices.Contains(supportedModels, modelID)
}

// HasRefreshableCredential reports whether providerCfg's credentials can
// change under a running process: an OAuth token, or an API key resolved from a
// `$` template (retryAfterUnauthorized refreshes exactly these two).
func HasRefreshableCredential(providerCfg config.ProviderConfig) bool {
	return providerCfg.OAuthToken != nil || strings.Contains(providerCfg.APIKeyTemplate, "$")
}

// RegisterCodexVersionPersister stores a raised Codex client version in the global config
// (providers.openai-codex.extra_headers.version). The write is guarded like any settings write:
// under a settings lock it is refused and the raise lasts for this process only.
func RegisterCodexVersionPersister(store *config.ConfigStore) {
	discover.SetCodexClientVersionPersister(func(from, to string) {
		if err := store.SetConfigField(config.ScopeGlobal, "providers.openai-codex.extra_headers.version", to); err != nil {
			slog.Info("Codex client version raised for this process only", "from", from, "to", to, "error", err)
			return
		}
		slog.Info("Codex client version raised and saved to the config", "from", from, "to", to)
	})
}

// ProviderDeps is the child-owned port the provider build component needs
// from the agent coordinator. Exported only because the component has to be
// wired from package agent.
type ProviderDeps interface {
	// ConfigStore is the coordinator's live config store.
	ConfigStore() *config.ConfigStore
	// APIStore provides learned API modes for provider/model routing.
	APIStore() *apimode.Store
	// Permissions is the permission service handed to the CLI provider.
	Permissions() permission.Service
	// Sessions is the session service handed to the CLI provider.
	Sessions() coresession.Service
	// NewMCPProxy builds the external MCP proxy adapter the CLI provider
	// routes tool calls through (root-side adapter).
	NewMCPProxy() cliprovider.ExternalMCPProxy
	// WithOAuthBearerClient wraps the HTTP client with the OAuth bearer
	// transport when a live OAuth store is available (root-side adapter).
	WithOAuthBearerClient(pc config.ProviderConfig, client *http.Client) *http.Client
	// CodexWebSocketOptions are the published-generation-fenced WebSocket
	// options (root-side adapter over the responsesws policy manager).
	CodexWebSocketOptions() []codexprovider.WebSocketOptions
	// BuildPublicResponsesProvider builds the public responses provider
	// (root-side adapter over the responsesws policy manager).
	BuildPublicResponsesProvider(pc config.ProviderConfig, baseURL, apiKey string, headers map[string]string, client *http.Client) (fantasy.Provider, error)
}

// ProviderBuildComponent owns provider client construction for agent
// sessions. The heartbeat wrap and peak-hours gate stay in package agent
// (callbeat and usage import this package, so they cannot be pulled in here).
type ProviderBuildComponent struct {
	deps ProviderDeps
}

// NewProviderBuildComponent wires the build component to its port.
func NewProviderBuildComponent(deps ProviderDeps) *ProviderBuildComponent {
	return &ProviderBuildComponent{deps: deps}
}

// BuildProviderWithValuesInner is the ONLY exported construction surface: the
// raw inner half. Every agent-session entry point (buildProvider,
// buildProviderWithValues, buildProviderWithLiteralCredentials,
// buildProviderWithValuesAndAuth) stays in package agent, where the result is
// wrapped exactly once in the heartbeat provider and the peak-hours gate
// (callbeat and usage import this package's sibling provauth, so the wrap
// cannot live here).
func (b *ProviderBuildComponent) BuildProviderWithValuesInner(cfg *config.Config, providerCfg config.ProviderConfig, model config.SelectedModel, isSubAgent bool, apiKey, baseURL string, allowAmbientAuth bool) (provider fantasy.Provider, err error) {
	// An OpenCode model on chat-completions gets the one-shot Responses retry
	// (opencode_retry.go) around whatever the build below returns.
	var armRetry func(fantasy.Provider) fantasy.Provider
	defer func() {
		if armRetry != nil && err == nil && provider != nil {
			provider = armRetry(provider)
		}
	}()
	headers := maps.Clone(providerCfg.ExtraHeaders)
	if headers == nil {
		headers = make(map[string]string)
	}

	// handle special headers for anthropic
	if providerCfg.Type == anthropic.Name && modelkit.IsAnthropicThinking(model) {
		if v, ok := headers["anthropic-beta"]; ok {
			headers["anthropic-beta"] = v + ",interleaved-thinking-2025-05-14"
		} else {
			headers["anthropic-beta"] = "interleaved-thinking-2025-05-14"
		}
	}

	httpClient, err := modelkit.ResolveProviderHTTPClient(cfg, providerCfg)
	if err != nil {
		return nil, err
	}
	httpClient = modelkit.WrapOpenCodeHTTPClient(providerCfg.ID, httpClient)

	switch providerCfg.ID {
	case string(catwalk.InferenceProviderOpenCodeGo), string(catwalk.InferenceProviderOpenCodeZen):
		api := apimode.API(model.API)
		if api == "" {
			api, _ = modelkit.ResolveModelAPI(b.deps.APIStore(), providerCfg.ID, baseURL, model.Model)
		}
		if api == apimode.Messages {
			baseURL = strings.TrimSuffix(baseURL, "/v1")
			return modelkit.BuildAnthropicProvider(baseURL, apiKey, headers, providerCfg.ID, httpClient)
		}
		if api == apimode.Responses {
			return modelkit.BuildOpenCodeResponsesProvider(baseURL, apiKey, headers, httpClient)
		}
		armRetry = b.openCodeResponsesRetry(providerCfg.ID, baseURL, model.Model, apiKey, headers, httpClient)
	}
	if providerCfg.ID == "openai-codex" {
		if b.deps.ConfigStore() != nil {
			RegisterCodexVersionPersister(b.deps.ConfigStore())
			return provauth.NewCodexTokenProvider(httpClient, provauth.NewCodexTokenSource(b.deps.ConfigStore(), modelkit.ResolveProviderHTTPClient), b.deps.CodexWebSocketOptions()...)
		}
		return codexprovider.New(httpClient, providerCfg.OAuthToken)
	}
	httpClient = b.deps.WithOAuthBearerClient(providerCfg, httpClient)

	switch providerCfg.Type {
	case openai.Name:
		if allowAmbientAuth {
			return b.deps.BuildPublicResponsesProvider(providerCfg, baseURL, apiKey, headers, httpClient)
		}
		return modelkit.BuildOpenaiProvider(baseURL, apiKey, headers, httpClient)
	case anthropic.Name:
		return modelkit.BuildAnthropicProvider(baseURL, apiKey, headers, providerCfg.ID, httpClient)
	case openrouter.Name:
		return modelkit.BuildOpenrouterProvider(baseURL, apiKey, headers, httpClient)
	case vercel.Name:
		return modelkit.BuildVercelProvider(baseURL, apiKey, headers, httpClient)
	case azure.Name:
		return modelkit.BuildAzureProvider(baseURL, apiKey, headers, providerCfg.ExtraParams, httpClient)
	case bedrock.Name:
		return modelkit.BuildBedrockProvider(apiKey, headers, httpClient, allowAmbientAuth)
	case google.Name:
		return modelkit.BuildGoogleProvider(baseURL, apiKey, headers, httpClient)
	case "google-vertex":
		return modelkit.BuildGoogleVertexProvider(headers, providerCfg.ExtraParams, httpClient)
	case openaicompat.Name, hyper.Name:
		switch providerCfg.ID {
		case hyper.Name:
			baseURL = hyper.BaseURL() + "/v1"
			headers["x-rush-id"] = event.GetID()
		case string(catwalk.InferenceProviderZAI):
			extraBody := maps.Clone(providerCfg.ExtraBody)
			if extraBody == nil {
				extraBody = make(map[string]any)
			}
			extraBody["tool_stream"] = true
			return modelkit.BuildOpenaiCompatProvider(cfg, baseURL, apiKey, headers, extraBody, providerCfg.ID, isSubAgent, httpClient)
		}
		return modelkit.BuildOpenaiCompatProvider(cfg, baseURL, apiKey, headers, providerCfg.ExtraBody, providerCfg.ID, isSubAgent, httpClient)
	case cliprovider.ProviderType:
		store := b.deps.ConfigStore()
		return cliprovider.New(store.WorkingDir(), store.Config().Options.DataDirectory, b.deps.Permissions().SkipRequests, b.deps.Permissions(), b.deps.Sessions(), b.deps.NewMCPProxy()), nil
	default:
		// Known custom providers (litellm, ollama, omlx, lmstudio) are
		// openai-compat under the hood.
		if discover.IsKnownCustomProvider(string(providerCfg.Type)) {
			return modelkit.BuildOpenaiCompatProvider(cfg, baseURL, apiKey, headers, providerCfg.ExtraBody, providerCfg.ID, isSubAgent, httpClient)
		}
		return nil, fmt.Errorf("provider type not supported: %q", providerCfg.Type)
	}
}
