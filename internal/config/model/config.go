package cfgmodel

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"charm.land/catwalk/pkg/catwalk"
	"github.com/PHPCraftdream/rush/internal/config/domains/oauth"
	"github.com/PHPCraftdream/rush/internal/config/domains/oauth/copilot"
	"github.com/PHPCraftdream/rush/internal/config/domains/peak"
	"github.com/PHPCraftdream/rush/internal/config/model/envresolve"
	"github.com/PHPCraftdream/rush/internal/kit/sync/csync"
)

// Fork patch: differs from upstream in two ways.
//
//  1. The `Hooks` block in the config schema is exposed via this package and
//     documented in `docs/hooks/README.md` so users can wire shell hooks (Pre/
//     PostToolUse) from `rush.json`. Matching schema entries live in
//     `schema.json`. See CHANGELOG.fork.md section 4.F.
//
//  2. ExtraHeaders / ExtraBody / FlatRate documentation was simplified
//     (shell-expansion details and PLAN.md cross-refs removed). Upstream
//     keeps the verbose comments. This is cosmetic — behaviour is unchanged
//     — but it will produce noisy textual conflicts on every upstream merge.
//
// Before merging upstream changes: read CHANGELOG.fork.md section 2
// ("internal/config/config.go").

const (
	AppName              = "rush"
	DefaultDataDirectory = ".rush"
	defaultInitializeAs  = "AGENTS.md"
)

var defaultContextPaths = []string{
	".github/copilot-instructions.md",
	".cursorrules",
	".cursor/rules/",
	"CLAUDE.md",
	"CLAUDE.local.md",
	"GEMINI.md",
	"gemini.md",
	"rush.md",
	"rush.local.md",
	"Rush.md",
	"Rush.local.md",
	"RUSH.md",
	"RUSH.local.md",
	"AGENTS.md",
	"agents.md",
	"Agents.md",
}

type SelectedModelType string

// String returns the string representation of the [SelectedModelType].
func (s SelectedModelType) String() string {
	return string(s)
}

const (
	SelectedModelTypeSmart SelectedModelType = "smart"
	SelectedModelTypeFast  SelectedModelType = "fast"
	// SelectedModelTypeWorker is a cheap model slot used for manual
	// sub-task delegation (e.g. by an orchestrator dispatching work to a
	// worker agent). Never selected automatically.
	SelectedModelTypeWorker SelectedModelType = "worker"
	// SelectedModelTypeReviewer is the strongest available model slot.
	// It is invoked only when explicitly requested by an operator or a
	// senior agent — never selected automatically.
	SelectedModelTypeReviewer SelectedModelType = "reviewer"
)

const (
	AgentCoder string = "coder"
	AgentTask  string = "task"
)

// ModelPreset is a saved (large, small) pair that can be activated with
// `rush models preset use <name>`. Empty Large / Small means "leave the
// current selection in that slot alone".
type ModelPreset struct {
	Smart *SelectedModel `json:"smart,omitempty" jsonschema:"description=Smart (strong) slot for this preset"`
	Fast  *SelectedModel `json:"fast,omitempty" jsonschema:"description=Fast (cheap) slot for this preset"`
}

type SelectedModel struct {
	// The model id as used by the provider API.
	// Required.
	Model string `json:"model" jsonschema:"required,description=The model ID as used by the provider API,example=gpt-4o"`
	// API routing decision pinned when the client model is resolved.
	API       string `json:"-"`
	APISource string `json:"-"`
	// The model provider, same as the key/id used in the providers config.
	// Required.
	Provider string `json:"provider" jsonschema:"required,description=The model provider ID that matches a key in the providers config,example=openai"`

	// Only used by models that use the openai provider and need this set.
	ReasoningEffort string `json:"reasoning_effort,omitempty" jsonschema:"description=Reasoning effort level for OpenAI models that support it,enum=low,enum=medium,enum=high"`

	// ServiceTier selects a provider speed tier; only "fast" (Codex priority processing) exists.
	ServiceTier string `json:"service_tier,omitempty" jsonschema:"description=Provider speed tier for models that offer one (openai-codex: fast = priority processing),enum=fast"`

	// Used by anthropic models that can reason to indicate if the model should think.
	Think bool `json:"think,omitempty" jsonschema:"description=Enable thinking mode for Anthropic models that support reasoning"`

	// Overrides the default model configuration.
	MaxTokens        int64    `json:"max_tokens,omitempty" jsonschema:"description=Maximum number of tokens for model responses,maximum=200000,example=4096"`
	Temperature      *float64 `json:"temperature,omitempty" jsonschema:"description=Sampling temperature,minimum=0,maximum=1,example=0.7"`
	TopP             *float64 `json:"top_p,omitempty" jsonschema:"description=Top-p (nucleus) sampling parameter,minimum=0,maximum=1,example=0.9"`
	TopK             *int64   `json:"top_k,omitempty" jsonschema:"description=Top-k sampling parameter"`
	FrequencyPenalty *float64 `json:"frequency_penalty,omitempty" jsonschema:"description=Frequency penalty to reduce repetition"`
	PresencePenalty  *float64 `json:"presence_penalty,omitempty" jsonschema:"description=Presence penalty to increase topic diversity"`

	// Override provider specific options.
	ProviderOptions map[string]any `json:"provider_options,omitempty" jsonschema:"description=Additional provider-specific options for the model"`
}

type ProviderConfig struct {
	// The provider's id.
	ID string `json:"id,omitempty" jsonschema:"description=Unique identifier for the provider,example=openai"`
	// The provider's name, used for display purposes.
	Name string `json:"name,omitempty" jsonschema:"description=Human-readable name for the provider,example=OpenAI"`
	// The provider's API endpoint.
	BaseURL string `json:"base_url,omitempty" jsonschema:"description=Base URL for the provider's API,format=uri,example=https://api.openai.com/v1"`
	// The provider type, e.g. "openai", "anthropic", etc. if empty it defaults to openai.
	Type catwalk.Type `json:"type,omitempty" jsonschema:"description=Provider type that determines the API format,default=openai"`
	// The provider's API key.
	APIKey string `json:"api_key,omitempty" jsonschema:"description=API key for authentication with the provider,example=$OPENAI_API_KEY"`
	// The original API key template before resolution (for re-resolution on auth errors).
	APIKeyTemplate string `json:"-"`
	// OAuthToken for providers that use OAuth2 authentication.
	OAuthToken         *oauth.Token       `json:"oauth,omitempty" jsonschema:"description=OAuth2 token for authentication with the provider"`
	ResponsesTransport ResponsesTransport `json:"responses_transport,omitempty" jsonschema:"description=Transport for direct Codex and public OpenAI Responses,enum=auto,enum=http,default=auto"`
	// Marks the provider as disabled.
	Disable bool `json:"disable,omitempty" jsonschema:"description=Whether this provider is disabled,default=false"`

	// Custom system prompt prefix.
	SystemPromptPrefix string `json:"system_prompt_prefix,omitempty" jsonschema:"description=Custom prefix to add to system prompts for this provider"`

	// Extra headers to send with each request to the provider. Values
	// run through shell expansion at config-load time, so $VAR and
	// $(cmd) work the same way they do in MCP headers. A header whose
	// value resolves to the empty string (unset bare $VAR under
	// lenient nounset, $(echo), or literal "") is omitted from the
	// outgoing request rather than sent as "Header:".
	ExtraHeaders map[string]string `json:"extra_headers,omitempty" jsonschema:"description=Additional HTTP headers to send with requests"`
	// ExtraBody is merged verbatim into OpenAI-compatible request
	// bodies. String values are NOT shell-expanded: this is a plain
	// JSON passthrough so that arbitrary provider-extension fields
	// (numbers, nested objects, booleans) round-trip without a
	// recursive walker guessing at intent. If you need an env-var-
	// driven value at request time, put it in extra_headers, or in
	// the provider's top-level api_key / base_url, all of which do
	// expand.
	ExtraBody map[string]any `json:"extra_body,omitempty" jsonschema:"description=Additional fields to include in request bodies\\, only works with openai-compatible providers"`

	ProviderOptions map[string]any `json:"provider_options,omitempty" jsonschema:"description=Additional provider-specific options for this provider"`

	// Used to pass extra parameters to the provider.
	ExtraParams map[string]string `json:"-"`

	// Skip cost accumulation for this provider when using subscription or flat rate billing.
	FlatRate bool `json:"flat_rate,omitempty" jsonschema:"description=Flat-rate mode for this provider"`

	// AutoDiscoverModels controls model discovery via the /v1/models
	// endpoint. When Models is empty and this is nil or true, Rush
	// auto-discovers models. When true and Models is non-empty, discovered
	// models are merged in (user-specified models take precedence). When
	// false, only explicitly listed models are used.
	AutoDiscoverModels *bool `json:"discover_models,omitempty" jsonschema:"description=Auto-discover models from /v1/models endpoint. When true with existing models they are merged (yours win),default=true"`

	// The provider models
	Models []catwalk.Model `json:"models,omitempty" jsonschema:"description=List of models available from this provider"`
	// LiveEfforts contains only levels reported by this account's model endpoint.
	// It is runtime-only; static catalog guesses must not appear as live data.
	LiveEfforts map[string]ModelEffortInfo `json:"-"`

	// PeakHours, when non-nil, refuses all requests to this provider
	// during peak windows. It accepts either form under the same
	// peak_hours key: the legacy single local-time window (start/end
	// HH:MM in the machine local clock, overnight start > end wraps
	// past midnight) or the weekly policy form (timezone, windows,
	// paused_until). Absent / null = feature off.
	PeakHours *peak.ProviderPeakHours `json:"peak_hours,omitempty" jsonschema:"description=Optional peak-hours refusal settings. Legacy form: {start,end,message} with HH:MM in machine local time (overnight start > end wraps past midnight). Weekly form: {timezone,windows,message,paused_until} where each window has days (mon..sun, range or comma list), start HH:MM inclusive and end HH:MM exclusive. Absent = feature off.,example={\"start\":\"09:00\",\"end\":\"18:00\"}"`
	// Network, when non-nil, overrides outbound network behavior (proxy,
	// custom DNS/DoH) for this provider. Overrides are PER FIELD: an
	// empty field inherits the global options.network value. A provider
	// proxy replaces the global one; proxy "none" disables it.
	Network *NetworkConfig `json:"network,omitempty" jsonschema:"description=Outbound network settings (proxy\\, custom DNS/DoH) for this provider; overrides options.network per field. A provider proxy replaces the global one; proxy: none disables it for this provider"`
}

type ModelEffortInfo struct {
	Levels  []string
	Default string
}

// ToProvider converts the [ProviderConfig] to a [catwalk.Provider].
func (c *ProviderConfig) ToProvider() catwalk.Provider {
	// Convert config provider to provider.Provider format
	provider := catwalk.Provider{
		Name:   c.Name,
		ID:     catwalk.InferenceProvider(c.ID),
		Models: make([]catwalk.Model, len(c.Models)),
	}

	// Convert models
	for i, model := range c.Models {
		provider.Models[i] = catwalk.Model{
			ID:                     model.ID,
			Name:                   model.Name,
			CostPer1MIn:            model.CostPer1MIn,
			CostPer1MOut:           model.CostPer1MOut,
			CostPer1MInCached:      model.CostPer1MInCached,
			CostPer1MOutCached:     model.CostPer1MOutCached,
			ContextWindow:          model.ContextWindow,
			DefaultMaxTokens:       model.DefaultMaxTokens,
			CanReason:              model.CanReason,
			ReasoningLevels:        model.ReasoningLevels,
			DefaultReasoningEffort: model.DefaultReasoningEffort,
			SupportsImages:         model.SupportsImages,
		}
	}

	return provider
}

func (c *ProviderConfig) SetupGitHubCopilot() {
	if c.ExtraHeaders == nil {
		c.ExtraHeaders = make(map[string]string)
	} else {
		headers := make(map[string]string, len(c.ExtraHeaders))
		for key, value := range c.ExtraHeaders {
			headers[key] = value
		}
		c.ExtraHeaders = headers
	}
	maps.Copy(c.ExtraHeaders, copilot.Headers())
}

type Agent struct {
	ID          string `json:"id,omitempty"`
	Name        string `json:"name,omitempty"`
	Description string `json:"description,omitempty"`
	// This is the id of the system prompt used by the agent
	Disabled bool `json:"disabled,omitempty"`

	Model SelectedModelType `json:"model" jsonschema:"required,description=The model type to use for this agent,enum=smart,enum=fast,enum=worker,enum=reviewer,default=smart"`

	// The available tools for the agent
	//  if this is nil, all tools are available
	AllowedTools []string `json:"allowed_tools,omitempty"`

	// this tells us which MCPs are available for this agent
	//  if this is empty all mcps are available
	//  the string array is the list of tools from the AllowedMCP the agent has available
	//  if the string array is nil, all tools from the AllowedMCP are available
	AllowedMCP map[string][]string `json:"allowed_mcp,omitempty"`

	// Overrides the context paths for this agent
	ContextPaths []string `json:"context_paths,omitempty"`
}

type Tools struct {
	Ls   ToolLs   `json:"ls,omitzero"`
	Grep ToolGrep `json:"grep,omitzero"`
}

type ToolLs struct {
	MaxDepth *int `json:"max_depth,omitempty" jsonschema:"description=Maximum depth for the ls tool,default=0,example=10"`
	MaxItems *int `json:"max_items,omitempty" jsonschema:"description=Maximum number of items to return for the ls tool,default=1000,example=100"`
}

// Limits returns the user-defined max-depth and max-items, or their defaults.
func (t ToolLs) Limits() (depth, items int) {
	return ptrValOr(t.MaxDepth, 0), ptrValOr(t.MaxItems, 0)
}

type ToolGrep struct {
	Timeout *time.Duration `json:"timeout,omitempty" jsonschema:"description=Timeout for the grep tool call,default=5s,example=10s"`
}

// GetTimeout returns the user-defined timeout or the default.
func (t ToolGrep) GetTimeout() time.Duration {
	return ptrValOr(t.Timeout, 5*time.Second)
}

// HookConfig defines a user-configured shell command that fires on a hook
// event (e.g. PreToolUse). This is a pure-data struct: matcher compilation
// is owned by hooks.Runner so a JSON round-trip, merge, or reload can't
// silently drop compiled state.
type HookConfig struct {
	// Friendly display name shown in the TUI. Falls back to Command when empty.
	Name string `json:"name,omitempty" jsonschema:"description=Friendly display name shown in the TUI for this hook"`
	// Regex pattern tested against the tool name. Empty means match all.
	Matcher string `json:"matcher,omitempty" jsonschema:"description=Regex pattern tested against the tool name. Empty means match all tools."`
	// Shell command to execute.
	Command string `json:"command" jsonschema:"required,description=Shell command to execute when the hook fires"`
	// Timeout in seconds. Default 30.
	Timeout int `json:"timeout,omitempty" jsonschema:"description=Timeout in seconds for the hook command,default=30"`
}

// DisplayName returns the hook name for display purposes. It returns Name
// when set, otherwise falls back to Command.
func (h *HookConfig) DisplayName() string {
	if h.Name != "" {
		return h.Name
	}
	return h.Command
}

// TimeoutDuration returns the hook timeout as a time.Duration, defaulting
// to 30s.
func (h *HookConfig) TimeoutDuration() time.Duration {
	if h.Timeout <= 0 {
		return 30 * time.Second
	}
	return time.Duration(h.Timeout) * time.Second
}

// Config holds the configuration for rush.
type Config struct {
	Schema string `json:"$schema,omitempty"`

	// Supported keys: smart (the default), fast, worker, reviewer.
	// See SelectedModelType.
	Models map[SelectedModelType]SelectedModel `json:"models,omitempty" jsonschema:"description=Model configurations for different model types (smart\\, fast\\, worker\\, reviewer),example={\"smart\":{\"model\":\"gpt-4o\",\"provider\":\"openai\"}}"`

	// Custom role definitions replace whole entries across configuration scopes.
	Roles map[string]CustomRole `json:"roles,omitempty" jsonschema:"description=Named model profiles with optional tool-name glob restrictions"`

	// Recently used models stored in the data directory config.
	RecentModels map[SelectedModelType][]SelectedModel `json:"recent_models,omitempty" jsonschema:"-"`

	// Named pairs of (smart, fast) models that can be swapped in atomically
	// via `rush models preset use <name>`. Lives in the same config files
	// as everything else and is written through SetConfigFields under the
	// path "model_presets.<name>".
	ModelPresets map[string]ModelPreset `json:"model_presets,omitempty" jsonschema:"description=Named (smart\\, fast) model pairs swappable with 'rush models preset use'"`

	// ContextWindows maps "provider/model" to a context-window override in
	// tokens. Project entries override global entries per key.
	ContextWindows map[string]int64 `json:"context_windows,omitempty" jsonschema:"description=Per-model context window overrides in tokens keyed by provider/model"`

	// The providers that are configured
	Providers *csync.Map[string, ProviderConfig] `json:"providers,omitempty" jsonschema:"description=AI provider configurations"`

	MCP MCPs `json:"mcp,omitempty" jsonschema:"description=Model Context Protocol server configurations"`

	Options *Options `json:"options,omitempty" jsonschema:"description=General application options"`

	Permissions *Permissions `json:"permissions,omitempty" jsonschema:"description=Permission settings for tool usage"`

	Tools Tools `json:"tools,omitzero" jsonschema:"description=Tool configurations"`

	Hooks map[string][]HookConfig `json:"hooks,omitempty" jsonschema:"description=User-defined shell commands that fire on hook events (e.g. PreToolUse)"`

	Agents map[string]Agent `json:"-"`

	// endpointDroppedProviders records the custom-provider ids that the most
	// recent configureProviders run dropped because their base_url was
	// missing or resolved to empty (see NoteEndpointDroppedProvider below).
	// ReloadFromDisk reads it to reject a
	// candidate that would silently drop a live provider; the initial Load
	// keeps its historical warn-and-skip behaviour and ignores it.
	endpointDroppedProviders map[string]struct{}
}

// NoteEndpointDroppedProvider records that provider configuration dropped
// the custom provider id because its base_url was missing or resolved to
// empty. The record lives on the candidate Config and is read by the
// reload path to reject snapshots that would silently drop a live custom
// provider.
func (c *Config) NoteEndpointDroppedProvider(id string) {
	if c.endpointDroppedProviders == nil {
		c.endpointDroppedProviders = make(map[string]struct{})
	}
	c.endpointDroppedProviders[id] = struct{}{}
}

// EndpointDroppedProviders returns the custom provider ids this Config's
// provider configuration dropped for endpoint reasons. It hands back the
// record's live map, not a copy: readers only take its length or iterate
// it, and the only writer is NoteEndpointDroppedProvider on the same
// not-yet-published candidate Config.
func (c *Config) EndpointDroppedProviders() map[string]struct{} {
	return c.endpointDroppedProviders
}

// ResetEndpointDroppedProviders clears the endpoint-drop record so one
// configureProviders run's drops are never confused with an earlier run's.
func (c *Config) ResetEndpointDroppedProviders() {
	c.endpointDroppedProviders = nil
}

func (c *Config) EnabledProviders() []ProviderConfig {
	var enabled []ProviderConfig
	for p := range c.Providers.Seq() {
		if !p.Disable {
			enabled = append(enabled, p)
		}
	}
	return enabled
}

// IsConfigured  return true if at least one provider is configured
func (c *Config) IsConfigured() bool {
	return len(c.EnabledProviders()) > 0
}

func (c *Config) GetModel(provider, model string) *catwalk.Model {
	if providerConfig, ok := c.Providers.Get(provider); ok {
		for _, m := range providerConfig.Models {
			if m.ID == model {
				return &m
			}
		}
	}
	return nil
}

func (c *Config) GetProviderForModel(modelType SelectedModelType) *ProviderConfig {
	model, ok := c.Models[modelType]
	if !ok {
		return nil
	}
	if providerConfig, ok := c.Providers.Get(model.Provider); ok {
		return &providerConfig
	}
	return nil
}

func (c *Config) GetModelByType(modelType SelectedModelType) *catwalk.Model {
	model, ok := c.Models[modelType]
	if !ok {
		return nil
	}
	return c.GetModel(model.Provider, model.Model)
}

func (c *Config) SmartModel() *catwalk.Model {
	model, ok := c.Models[SelectedModelTypeSmart]
	if !ok {
		return nil
	}
	return c.GetModel(model.Provider, model.Model)
}

func (c *Config) FastModel() *catwalk.Model {
	model, ok := c.Models[SelectedModelTypeFast]
	if !ok {
		return nil
	}
	return c.GetModel(model.Provider, model.Model)
}

const maxRecentModelsPerType = 5

func allToolNames() []string {
	names := []string{
		"agent",
		"read_delegation_transcript",
		"ask_question",
		"bash",
		"git_read",
		"run_command",
		"rush_info",
		"rush_logs",
		"inspect_agent",
		"inject_agent",
		"stop_agent",
		"await_tasks",
		"wakein",
		"wakeon",
		"loop",
		"wake_list",
		"wake_cancel",
		"download",
		"edit",
		"multiedit",
		"fetch",
		"agentic_fetch",
		"glob",
		"grep",
		"ls",
		"sourcegraph",
		"todos",
		"view",
		"write",
		"delete_files",
		"list_mcp_resources",
		"read_mcp_resource",
		"fs_list",
		"fs_find",
		"fs_grep",
		"fs_read",
		"fs_write",
		"fs_replace",
		"fs_write_lines",
		"fs_delete",
	}
	// R12-H4: the batch runtime is unconditional, so the native batch
	// controls are always part of the inventory; the deleted job_kill and
	// job_output tools are gone from the list.
	names = append(names, "batch_run", "batch_add", "batch_status", "batch_output", "batch_stop")
	return names
}

func resolveAllowedTools(allTools []string, disabledTools []string) []string {
	if disabledTools == nil {
		return allTools
	}
	// filter out disabled tools (exclude mode)
	return filterSlice(allTools, disabledTools, false)
}

func resolveReadOnlyTools(tools []string) []string {
	// Deliberately excludes "ask_question", which keeps the plain
	// search-and-context sub-agent (the interactive path, where no worker is
	// involved) unable to pause a turn on a question nobody is waiting to
	// answer. A sub-agent acting as a *worker* does get it, layered on top of
	// this list by buildToolsAgentConfig in internal/agent/coordinator.go,
	// together with the question round-trip that makes it useful; so does the
	// delegated agent of a durable batch, where a person answers. See
	// docs/plans/2026-07-26-orchestrator-worker-e2e.md (BUG-2, phase 3).
	readOnlyTools := []string{"git_read", "glob", "grep", "ls", "sourcegraph", "view", "fs_list", "fs_find", "fs_grep", "fs_read"}
	// filter to only include tools that are in allowedtools (include mode)
	return filterSlice(tools, readOnlyTools, true)
}

func filterSlice(data []string, mask []string, include bool) []string {
	var filtered []string
	for _, s := range data {
		// if include is true, we include items that ARE in the mask
		// if include is false, we include items that are NOT in the mask
		if include == slices.Contains(mask, s) {
			filtered = append(filtered, s)
		}
	}
	return filtered
}

func (c *Config) SetupAgents() {
	allowedTools := resolveAllowedTools(allToolNames(), c.Options.DisabledTools)

	agents := map[string]Agent{
		AgentCoder: {
			ID:           AgentCoder,
			Name:         "Coder",
			Description:  "An agent that helps with executing coding tasks.",
			Model:        SelectedModelTypeSmart,
			ContextPaths: c.Options.ContextPaths,
			AllowedTools: allowedTools,
		},

		AgentTask: {
			ID:           AgentTask,
			Name:         "Task",
			Description:  "An agent that helps with searching for context and finding implementation details.",
			Model:        SelectedModelTypeSmart,
			ContextPaths: c.Options.ContextPaths,
			AllowedTools: resolveReadOnlyTools(allowedTools),
			// NO MCPs or LSPs by default
			AllowedMCP: map[string][]string{},
		},
	}
	c.Agents = agents
}

func (c *ProviderConfig) TestConnection(resolver envresolve.VariableResolver) error {
	var (
		providerID = catwalk.InferenceProvider(c.ID)
		testURL    = ""
		headers    = make(map[string]string)
		apiKey, _  = resolver.ResolveValue(c.APIKey)
	)

	switch providerID {
	case catwalk.InferenceProviderMiniMax, catwalk.InferenceProviderMiniMaxChina:
		// NOTE: MiniMax has no good endpoint we can use to validate the API key.
		return nil
	case catwalk.InferenceProviderAlibabaSingapore:
		// NOTE: Alibaba has no good endpoint we can use to validate the API key.
		// Let's at least check the pattern.
		if !strings.HasPrefix(apiKey, "sk-") {
			return fmt.Errorf("invalid API key format for provider %s", c.ID)
		}
		return nil
	}

	switch c.Type {
	case catwalk.TypeOpenAI, catwalk.TypeOpenAICompat, catwalk.TypeOpenRouter:
		baseURL, _ := resolver.ResolveValue(c.BaseURL)
		baseURL = cmp.Or(baseURL, "https://api.openai.com/v1")

		switch providerID {
		case catwalk.InferenceProviderOpenRouter:
			testURL = baseURL + "/credits"
		case catwalk.InferenceProviderOpenCodeGo:
			testURL = strings.Replace(baseURL, "/go", "", 1) + "/models"
		default:
			testURL = baseURL + "/models"
		}

		headers["Authorization"] = "Bearer " + apiKey
	case catwalk.TypeAnthropic:
		baseURL, _ := resolver.ResolveValue(c.BaseURL)
		baseURL = cmp.Or(baseURL, "https://api.anthropic.com/v1")

		switch providerID {
		case catwalk.InferenceKimiCoding:
			testURL = baseURL + "/v1/models"
		default:
			testURL = baseURL + "/models"
		}

		headers["x-api-key"] = apiKey
		headers["anthropic-version"] = "2023-06-01"
	case catwalk.TypeGoogle:
		baseURL, _ := resolver.ResolveValue(c.BaseURL)
		baseURL = cmp.Or(baseURL, "https://generativelanguage.googleapis.com")
		testURL = baseURL + "/v1beta/models?key=" + url.QueryEscape(apiKey)
	case catwalk.TypeBedrock:
		// NOTE: Bedrock has a `/foundation-models` endpoint that we could in
		// theory use, but apparently the authorization is region-specific,
		// so it's not so trivial.
		if strings.HasPrefix(apiKey, "ABSK") { // Bedrock API keys
			return nil
		}
		return errors.New("not a valid bedrock api key")
	case catwalk.TypeVercel:
		// NOTE: Vercel does not validate API keys on the `/models` endpoint.
		if strings.HasPrefix(apiKey, "vck_") { // Vercel API keys
			return nil
		}
		return errors.New("not a valid vercel api key")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client := &http.Client{}
	req, err := http.NewRequestWithContext(ctx, "GET", testURL, nil)
	if err != nil {
		return fmt.Errorf("failed to create request for provider %s: %w", c.ID, err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	for k, v := range c.ExtraHeaders {
		req.Header.Set(k, v)
	}

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("failed to create request for provider %s: %w", c.ID, err)
	}
	defer resp.Body.Close()

	switch providerID {
	case catwalk.InferenceProviderZAI:
		if resp.StatusCode == http.StatusUnauthorized {
			return fmt.Errorf("failed to connect to provider %s: %s", c.ID, resp.Status)
		}
	default:
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("failed to connect to provider %s: %s", c.ID, resp.Status)
		}
	}
	return nil
}

// resolveEnvs expands every value in envs through the given resolver
// and returns a fresh "KEY=value" slice sorted by key. The input map is
// not mutated. On the first resolution failure it returns nil and an
// error identifying the offending variable; the inner resolver error is
// already sanitized by ResolveValue and is wrapped with %w.
func resolveEnvs(envs map[string]string, r envresolve.VariableResolver) ([]string, error) {
	if len(envs) == 0 {
		return nil, nil
	}
	keys := make([]string, 0, len(envs))
	for k := range envs {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	res := make([]string, 0, len(envs))
	for _, k := range keys {
		v, err := r.ResolveValue(envs[k])
		if err != nil {
			return nil, fmt.Errorf("env %s: %w", k, err)
		}
		res = append(res, fmt.Sprintf("%s=%s", k, v))
	}
	return res, nil
}

func resolveEnvsContext(ctx context.Context, envs map[string]string, r envresolve.VariableResolver) ([]string, error) {
	if len(envs) == 0 {
		return nil, nil
	}
	keys := make([]string, 0, len(envs))
	for k := range envs {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	res := make([]string, 0, len(envs))
	for _, k := range keys {
		v, err := envresolve.ResolveValueContext(ctx, r, envs[k])
		if err != nil {
			return nil, fmt.Errorf("env %s: %w", k, err)
		}
		res = append(res, fmt.Sprintf("%s=%s", k, v))
	}
	return res, nil
}

func ptrValOr[T any](t *T, el T) T {
	if t == nil {
		return el
	}
	return *t
}

// Scope determines which config file is targeted for read/write operations.
type Scope int

const (
	// ScopeGlobal targets the global data config (~/.local/share/rush/rush.json).
	ScopeGlobal Scope = iota
	// ScopeWorkspace targets the workspace config (.rush/rush.json).
	ScopeWorkspace
)

// String returns a human-readable label for the scope.
func (s Scope) String() string {
	switch s {
	case ScopeGlobal:
		return "global"
	case ScopeWorkspace:
		return "workspace"
	default:
		return fmt.Sprintf("Scope(%d)", int(s))
	}
}

// ErrNoWorkspaceConfig is returned when a workspace-scoped write is
// attempted on a ConfigStore that has no workspace config path.
var ErrNoWorkspaceConfig = fmt.Errorf("no workspace config path configured")
