package modelkit

// GetProviderOptions reasoning-effort mapping tests: anthropic/bedrock
// effort plumbing, the upstream first-level fallback, and the fork's ZAI
// and DeepSeek thinking-mode defaults.

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"charm.land/catwalk/pkg/catwalk"
	"charm.land/fantasy"
	"charm.land/fantasy/providers/anthropic"
	"charm.land/fantasy/providers/azure"
	"charm.land/fantasy/providers/bedrock"
	"charm.land/fantasy/providers/openai"
	"charm.land/fantasy/providers/openaicompat"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit/apimode"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/sys/env"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGetProviderOptionsReasoningEffort(t *testing.T) {
	// Bedrock is Fantasy's Anthropic under a different provider name; options
	// must land under anthropic.Name so the Anthropic language model picks them up.
	tests := []struct {
		name         string
		providerType catwalk.Type
	}{
		{"anthropic honors reasoning_effort", catwalk.Type(anthropic.Name)},
		{"bedrock honors reasoning_effort", catwalk.Type(bedrock.Name)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			model := providerModel{
				CatwalkCfg: catwalk.Model{
					ID:              "claude-opus-4-7",
					CanReason:       true,
					ReasoningLevels: []string{"max"},
				},
				ModelCfg: config.SelectedModel{
					Provider:        "test",
					ReasoningEffort: "max",
				},
			}
			providerCfg := config.ProviderConfig{ID: "test", Type: tc.providerType}

			opts := GetProviderOptions("test-session", model, providerCfg)

			raw, ok := opts[anthropic.Name]
			require.True(t, ok, "options should be keyed under anthropic.Name for type %q", tc.providerType)
			parsed, ok := raw.(*anthropic.ProviderOptions)
			require.True(t, ok)
			require.NotNil(t, parsed.Effort)
			assert.Equal(t, anthropic.Effort("max"), *parsed.Effort)
		})
	}
}

// Ported from upstream f75435a2: when a reasoning-capable model has no
// default_reasoning_effort configured and the user hasn't selected one,
// GetProviderOptions must fall back to the first configured reasoning
// level instead of silently disabling reasoning. Uses the openai branch,
// the same path f75435a2 itself exercises upstream — the fork's own
// ZAI/GLM openaicompat mapping (a fork-owned block, not part of this
// upstream commit) has its own analogous default-on behavior, covered
// separately below.
func TestGetProviderOptionsReasoningEffortFallback(t *testing.T) {
	model := providerModel{
		CatwalkCfg: catwalk.Model{
			ID:              "chat-completions-test",
			CanReason:       true,
			ReasoningLevels: []string{"high", "max"},
		},
		ModelCfg: config.SelectedModel{
			Provider: "openai",
		},
	}
	providerCfg := config.ProviderConfig{ID: "openai", Type: openai.Name}

	opts := GetProviderOptions("test-session", model, providerCfg)

	raw, ok := opts[openai.Name]
	require.True(t, ok)
	parsed, ok := raw.(*openai.ProviderOptions)
	require.True(t, ok)
	require.NotNil(t, parsed.ReasoningEffort)
	assert.Equal(t, "high", string(*parsed.ReasoningEffort))
}

func TestGetProviderOptionsResponsesReasoningEffortFallback(t *testing.T) {
	model := providerModel{
		CatwalkCfg: catwalk.Model{
			ID:              "gpt-5-test",
			CanReason:       true,
			ReasoningLevels: []string{"high", "max"},
		},
		ModelCfg: config.SelectedModel{Provider: "openai"},
	}
	providerCfg := config.ProviderConfig{ID: "openai", Type: openai.Name}

	opts := GetProviderOptions("test-session", model, providerCfg)

	raw, ok := opts[openai.Name]
	require.True(t, ok)
	parsed, ok := raw.(*openai.ResponsesProviderOptions)
	require.True(t, ok)
	require.NotNil(t, parsed.ReasoningEffort)
	assert.Equal(t, openai.ReasoningEffort("high"), *parsed.ReasoningEffort)
	require.NotNil(t, parsed.ReasoningSummary)
	assert.Equal(t, "auto", *parsed.ReasoningSummary)
	require.Contains(t, parsed.Include, openai.IncludeReasoningEncryptedContent)
}

// The fork's ZAI/GLM mapping (GetProviderOptions, InferenceProviderZAI case)
// has no "unset" state on z.ai's own API — thinking is either on at some
// level or off. An unset ReasoningEffort now defaults thinking ON at "high"
// (z.ai recommends max/high for coding tasks) instead of silently disabling
// reasoning; "off" is the explicit opt-out.
func TestGetProviderOptionsZAIReasoningDefault(t *testing.T) {
	newModel := func(effort string) providerModel {
		return providerModel{
			CatwalkCfg: catwalk.Model{
				ID:              "glm-5.2",
				CanReason:       true,
				ReasoningLevels: []string{"high", "max"},
			},
			ModelCfg: config.SelectedModel{
				Provider:        "zai",
				ReasoningEffort: effort,
			},
		}
	}
	providerCfg := config.ProviderConfig{ID: string(catwalk.InferenceProviderZAI), Type: openaicompat.Name}

	extraBody := func(t *testing.T, effort string) map[string]any {
		t.Helper()
		opts := GetProviderOptions("test-session", newModel(effort), providerCfg)
		raw, ok := opts[openaicompat.Name]
		require.True(t, ok)
		parsed, ok := raw.(*openaicompat.ProviderOptions)
		require.True(t, ok)
		return parsed.ExtraBody
	}

	t.Run("unset defaults to thinking enabled at high", func(t *testing.T) {
		eb := extraBody(t, "")
		thinking, ok := eb["thinking"].(map[string]any)
		require.True(t, ok)
		assert.Equal(t, "enabled", thinking["type"])
		assert.Equal(t, "high", eb["reasoning_effort"])
	})

	t.Run("xhigh maps to max", func(t *testing.T) {
		eb := extraBody(t, "xhigh")
		thinking, ok := eb["thinking"].(map[string]any)
		require.True(t, ok)
		assert.Equal(t, "enabled", thinking["type"])
		assert.Equal(t, "max", eb["reasoning_effort"])
	})

	t.Run("off explicitly disables thinking", func(t *testing.T) {
		eb := extraBody(t, "off")
		thinking, ok := eb["thinking"].(map[string]any)
		require.True(t, ok)
		assert.Equal(t, "disabled", thinking["type"])
		_, hasEffort := eb["reasoning_effort"]
		assert.False(t, hasEffort, "reasoning_effort should not be set when thinking is off")
	})
}

// TestGetProviderOptionsZAI53ReasoningLevels pins the GLM-5.3/5.3-Flash
// branch of the ZAI mapping — see zai53ReasoningLevels' comment in
// internal/cmd/models_atoms.go for the verification this must stay in sync
// with. Full input-mapping matrix runs against glm-5.3; glm-5.3-flash gets
// two spot checks (below) confirming it shares the same branch, not a
// duplicate full matrix.
func TestGetProviderOptionsZAI53ReasoningLevels(t *testing.T) {
	newModel := func(modelID, effort string) providerModel {
		return providerModel{
			CatwalkCfg: catwalk.Model{
				ID:              modelID,
				CanReason:       true,
				ReasoningLevels: []string{"low", "high", "max"},
			},
			ModelCfg: config.SelectedModel{
				Provider:        "zai",
				Model:           modelID,
				ReasoningEffort: effort,
			},
		}
	}
	providerCfg := config.ProviderConfig{ID: string(catwalk.InferenceProviderZAI), Type: openaicompat.Name}

	extraBodyFor := func(t *testing.T, modelID, effort string) map[string]any {
		t.Helper()
		opts := GetProviderOptions("test-session", newModel(modelID, effort), providerCfg)
		raw, ok := opts[openaicompat.Name]
		require.True(t, ok)
		parsed, ok := raw.(*openaicompat.ProviderOptions)
		require.True(t, ok)
		return parsed.ExtraBody
	}
	assertMapping := func(t *testing.T, modelID, effort, wantEffort string) {
		t.Helper()
		eb := extraBodyFor(t, modelID, effort)
		thinking, ok := eb["thinking"].(map[string]any)
		require.True(t, ok)
		assert.Equal(t, "enabled", thinking["type"], "thinking must always be enabled for %s — disabling is rejected by the API", modelID)
		assert.Equal(t, wantEffort, eb["reasoning_effort"])
	}

	t.Run("glm-5.3", func(t *testing.T) {
		cases := []struct {
			effort     string
			wantEffort string
			desc       string
		}{
			{"", "high", "unset defaults to high (fork convention, not z.ai's own max default)"},
			{"low", "low", "low maps to low"},
			{"high", "high", "high maps to high"},
			{"xhigh", "max", "xhigh maps to max"},
			{"max", "max", "max maps to max"},
			{"ultracode", "max", "ultracode maps to max"},
			{"off", "low", "off degrades to low — can't truly disable, closest available"},
		}
		for _, tc := range cases {
			t.Run(tc.desc, func(t *testing.T) {
				assertMapping(t, "glm-5.3", tc.effort, tc.wantEffort)
			})
		}
	})

	t.Run("glm-5.3-flash shares the same branch", func(t *testing.T) {
		assertMapping(t, "glm-5.3-flash", "low", "low")
		assertMapping(t, "glm-5.3-flash", "off", "low")
	})
}

func TestGetProviderOptionsUsesDiscoveredZAILevels(t *testing.T) {
	const id = "glm-provider-new"
	provider := config.ProviderConfig{
		ID: string(catwalk.InferenceProviderZAI), Type: openaicompat.Name,
		LiveEfforts: map[string]config.ModelEffortInfo{
			id: {Levels: []string{"none", "low", "high", "max"}},
		},
	}
	for _, tc := range []struct {
		effort       string
		wantThinking string
		wantEffort   string
	}{
		{"", "enabled", ""},
		{"low", "enabled", "low"},
		{"none", "disabled", ""},
	} {
		t.Run("effort="+tc.effort, func(t *testing.T) {
			model := providerModel{
				CatwalkCfg: catwalk.Model{ID: id, CanReason: true, ReasoningLevels: provider.LiveEfforts[id].Levels},
				ModelCfg:   config.SelectedModel{Provider: "zai", Model: id, ReasoningEffort: tc.effort},
			}
			raw := GetProviderOptions("test-session", model, provider)[openaicompat.Name]
			parsed, ok := raw.(*openaicompat.ProviderOptions)
			require.True(t, ok)
			thinking, ok := parsed.ExtraBody["thinking"].(map[string]any)
			require.True(t, ok)
			require.Equal(t, tc.wantThinking, thinking["type"])
			if tc.wantEffort == "" {
				require.NotContains(t, parsed.ExtraBody, "reasoning_effort")
			} else {
				require.Equal(t, tc.wantEffort, parsed.ExtraBody["reasoning_effort"])
			}
		})
	}
}

// DeepSeek must keep the fork's ORIGINAL default: an unset ReasoningEffort
// leaves thinking OFF. The ZAI-only "unset → thinking on at high" default
// (added in 28ec4145) deliberately does not apply to DeepSeek — this test
// pins that separation so the two providers can't drift back together.
func TestGetProviderOptionsDeepSeekReasoningDefault(t *testing.T) {
	newModel := func(effort string, think bool) providerModel {
		return providerModel{
			CatwalkCfg: catwalk.Model{
				ID:        "deepseek-reasoner",
				CanReason: true,
			},
			ModelCfg: config.SelectedModel{
				Provider:        "deepseek",
				ReasoningEffort: effort,
				Think:           think,
			},
		}
	}
	providerCfg := config.ProviderConfig{ID: string(catwalk.InferenceProviderDeepSeek), Type: openaicompat.Name}

	extraBody := func(t *testing.T, effort string, think bool) map[string]any {
		t.Helper()
		opts := GetProviderOptions("test-session", newModel(effort, think), providerCfg)
		raw, ok := opts[openaicompat.Name]
		require.True(t, ok)
		parsed, ok := raw.(*openaicompat.ProviderOptions)
		require.True(t, ok)
		return parsed.ExtraBody
	}

	t.Run("unset leaves thinking disabled (old behavior)", func(t *testing.T) {
		eb := extraBody(t, "", false)
		thinking, ok := eb["thinking"].(map[string]any)
		require.True(t, ok)
		assert.Equal(t, "disabled", thinking["type"])
		_, hasEffort := eb["reasoning_effort"]
		assert.False(t, hasEffort, "reasoning_effort must not be set when effort is unset")
	})

	t.Run("Think enables thinking without explicit effort", func(t *testing.T) {
		eb := extraBody(t, "", true)
		thinking, ok := eb["thinking"].(map[string]any)
		require.True(t, ok)
		assert.Equal(t, "enabled", thinking["type"])
		_, hasEffort := eb["reasoning_effort"]
		assert.False(t, hasEffort, "reasoning_effort stays unset when only Think is set")
	})

	t.Run("explicit effort enables thinking and maps high", func(t *testing.T) {
		eb := extraBody(t, "high", false)
		thinking, ok := eb["thinking"].(map[string]any)
		require.True(t, ok)
		assert.Equal(t, "enabled", thinking["type"])
		assert.Equal(t, "high", eb["reasoning_effort"])
	})

	t.Run("xhigh maps to max", func(t *testing.T) {
		eb := extraBody(t, "xhigh", false)
		thinking, ok := eb["thinking"].(map[string]any)
		require.True(t, ok)
		assert.Equal(t, "enabled", thinking["type"])
		assert.Equal(t, "max", eb["reasoning_effort"])
	})
}

// GetProviderOptions must set PromptCacheKey to the same stable, opaque hash
// sessionHeaders uses, so OpenAI-direct sessions get session-stable cache
// routing via the prompt_cache_key request parameter (not just headers).
// Covers both the Chat Completions parse path (ParseOptions) and the
// Responses API parse path (ParseResponsesOptions), and azure.Name, which
// shares the openai.Name options key/struct since azure.go wraps openai.New.
func TestGetProviderOptionsPromptCacheKey(t *testing.T) {
	const sessionID = "session-abc-123"
	wantHash := session.HashID(sessionID)

	t.Run("chat completions path sets stable prompt_cache_key", func(t *testing.T) {
		model := providerModel{
			// Fictional ID outside fantasy's Responses API generation classifier to
			// force the Chat Completions parse path.
			CatwalkCfg: catwalk.Model{ID: "chat-completions-test"},
			ModelCfg:   config.SelectedModel{Provider: "openai"},
		}
		providerCfg := config.ProviderConfig{ID: "openai", Type: openai.Name}
		require.False(t, openai.IsResponsesModel(model.CatwalkCfg.ID))

		opts := GetProviderOptions(sessionID, model, providerCfg)

		raw, ok := opts[openai.Name]
		require.True(t, ok)
		parsed, ok := raw.(*openai.ProviderOptions)
		require.True(t, ok)
		require.NotNil(t, parsed.PromptCacheKey)
		assert.Equal(t, wantHash, *parsed.PromptCacheKey)
	})

	t.Run("responses API path sets stable prompt_cache_key", func(t *testing.T) {
		model := providerModel{
			CatwalkCfg: catwalk.Model{ID: "gpt-4.1"}, // Responses API model.
			ModelCfg:   config.SelectedModel{Provider: "openai"},
		}
		providerCfg := config.ProviderConfig{ID: "openai", Type: openai.Name}
		require.True(t, openai.IsResponsesModel(model.CatwalkCfg.ID))

		opts := GetProviderOptions(sessionID, model, providerCfg)

		raw, ok := opts[openai.Name]
		require.True(t, ok)
		parsed, ok := raw.(*openai.ResponsesProviderOptions)
		require.True(t, ok)
		require.NotNil(t, parsed.PromptCacheKey)
		assert.Equal(t, wantHash, *parsed.PromptCacheKey)
	})

	t.Run("azure shares the openai prompt_cache_key behavior", func(t *testing.T) {
		model := providerModel{
			CatwalkCfg: catwalk.Model{ID: "chat-completions-test"},
			ModelCfg:   config.SelectedModel{Provider: "azure"},
		}
		providerCfg := config.ProviderConfig{ID: "azure", Type: azure.Name}

		opts := GetProviderOptions(sessionID, model, providerCfg)

		raw, ok := opts[openai.Name]
		require.True(t, ok)
		parsed, ok := raw.(*openai.ProviderOptions)
		require.True(t, ok)
		require.NotNil(t, parsed.PromptCacheKey)
		assert.Equal(t, wantHash, *parsed.PromptCacheKey)
	})

	t.Run("user-supplied prompt_cache_key is not overwritten", func(t *testing.T) {
		model := providerModel{
			CatwalkCfg: catwalk.Model{ID: "chat-completions-test"},
			ModelCfg: config.SelectedModel{
				Provider: "openai",
				ProviderOptions: map[string]any{
					"prompt_cache_key": "user-chosen-key",
				},
			},
		}
		providerCfg := config.ProviderConfig{ID: "openai", Type: openai.Name}

		opts := GetProviderOptions(sessionID, model, providerCfg)

		raw, ok := opts[openai.Name]
		require.True(t, ok)
		parsed, ok := raw.(*openai.ProviderOptions)
		require.True(t, ok)
		require.NotNil(t, parsed.PromptCacheKey)
		assert.Equal(t, "user-chosen-key", *parsed.PromptCacheKey)
	})
}

func TestResolveBuiltModelAPIUsesExpandedEnvironmentEndpoint(t *testing.T) {
	resolver := config.NewShellVariableResolver(env.NewFromMap(map[string]string{"API_HOST": "expanded.example.invalid"}))
	cfgStore := config.NewTestStoreWithResolver(&config.Config{}, resolver)
	apiStore := apimode.NewStore(t.TempDir())
	if err := apiStore.Put("opencode-go", "https://expanded.example.invalid/v1", "unlisted", apimode.Responses); err != nil {
		t.Fatal(err)
	}
	provider := config.ProviderConfig{ID: "opencode-go", BaseURL: "https://$API_HOST/v1"}
	effective, err := cfgStore.Resolve(provider.BaseURL)
	if err != nil {
		t.Fatal(err)
	}
	api, source := ResolveModelAPIFromAPI(apiStore, provider.ID, effective, "unlisted")
	if api != apimode.Responses || source != "learned" {
		t.Fatalf("ResolveModelAPIFromAPI = %q, %q; want expanded endpoint learned Responses", api, source)
	}
}

func TestResolveModelAPISeedsDefaultsAndCopilotModels(t *testing.T) {
	store := apimode.NewStore(t.TempDir())
	cases := []struct {
		provider, model string
		api             apimode.API
		source          string
	}{
		{"opencode-go", "subq-savant-1.4-free", apimode.Responses, "seed"},
		{"opencode-zen", "qwen3.7-max", apimode.Messages, "seed"},
		{"opencode-go", "unlisted", apimode.Chat, "default"},
		{string(catwalk.InferenceProviderCopilot), "gpt-5.2", apimode.Responses, "seed"},
	}
	for _, tc := range cases {
		api, source := ResolveModelAPI(store, tc.provider, "https://api.example.invalid/v1", tc.model)
		if api != tc.api || source != tc.source {
			t.Errorf("ResolveModelAPI(%q, %q) = %q, %q; want %q, %q", tc.provider, tc.model, api, source, tc.api, tc.source)
		}
	}
	wantCopilot := []string{"gpt-5.2", "gpt-5.2-codex", "gpt-5.3-codex", "gpt-5.4", "gpt-5.4-mini", "gpt-5.5", "gpt-5-mini"}
	for _, id := range wantCopilot {
		if api, source := ResolveModelAPI(store, string(catwalk.InferenceProviderCopilot), "", id); api != apimode.Responses || source != "seed" {
			t.Errorf("Copilot %q = %q, %q; want responses, seed", id, api, source)
		}
	}
}

func TestResolveModelAPILearnedOpenCodePrecedenceAndChatIgnored(t *testing.T) {
	store := apimode.NewStore(t.TempDir())
	const base = "https://api.example.invalid/v1"
	if err := store.Put("opencode-go", base, "unlisted", apimode.Responses); err != nil {
		t.Fatal(err)
	}
	if api, source := ResolveModelAPI(store, "opencode-go", base, "unlisted"); api != apimode.Responses || source != "learned" {
		t.Fatalf("learned = %q, %q; want responses, learned", api, source)
	}
	if err := store.Put("opencode-go", base, "subq-savant-1.4-free", apimode.Messages); err != nil {
		t.Fatal(err)
	}
	if api, source := ResolveModelAPI(store, "opencode-go", base, "subq-savant-1.4-free"); api != apimode.Messages || source != "learned" {
		t.Fatalf("stored Messages = %q, %q; want messages, learned (overrides seed Responses)", api, source)
	}
}

func TestResolveModelAPIRejectsForgedChatRecordForSeedModel(t *testing.T) {
	dir := t.TempDir()
	data := []byte(`{"records":[{"key":{"provider_id":"opencode-go","host":"api.example.invalid","model_id":"subq-savant-1.4-free"},"record":{"api":"chat","learned_at":"2026-12-15T12:00:00Z"}}]}`)
	if err := os.WriteFile(filepath.Join(dir, "provider_api_modes.json"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	if api, source := ResolveModelAPI(apimode.Open(dir), "opencode-go", "https://api.example.invalid/v1", "subq-savant-1.4-free"); api != apimode.Responses || source != "seed" {
		t.Fatalf("forged chat record changed seed = %q, %q; want responses, seed", api, source)
	}
}

func TestGetProviderOptionsKeepsCarriedAPIWhenLearnedRecordExpires(t *testing.T) {
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)
	store := apimode.NewStoreWithClock(t.TempDir(), func() time.Time { return now })
	const baseURL = "https://api.example.invalid/v1"
	if err := store.Put("opencode-go", baseURL, "unlisted", apimode.Responses); err != nil {
		t.Fatal(err)
	}
	api, source := ResolveModelAPI(store, "opencode-go", baseURL, "unlisted")
	if api != apimode.Responses || source != "learned" {
		t.Fatalf("initial API decision = %q, %q; want learned Responses", api, source)
	}
	selected := config.SelectedModel{Provider: "opencode-go", Model: "unlisted", ReasoningEffort: "high"}
	key := NewModelPairCacheKey(1, selected, selected)
	cache := NewBoundedModelPairCache(2)
	cachedModel := providerModel{
		CatwalkCfg: catwalk.Model{ID: "unlisted", CanReason: true, ReasoningLevels: []string{"high"}},
		ModelCfg:   selected,
		API:        string(api), APISource: source,
	}
	cache.Set(key, CachedModelPair{Smart: cachedModel, Fast: cachedModel})
	retrieved, ok := cache.Get(key)
	if !ok {
		t.Fatal("model pair was not stored in cache")
	}
	carried := retrieved.Smart
	now = now.Add(14*24*time.Hour + time.Nanosecond)
	if _, ok := store.Get("opencode-go", baseURL, "unlisted"); ok {
		t.Fatal("learned record still available after expiry")
	}
	options := GetProviderOptions("session", carried, config.ProviderConfig{ID: "opencode-go", Type: openaicompat.Name, BaseURL: baseURL}, store)
	raw, ok := options[openai.Name]
	if !ok {
		t.Fatalf("options keys=%v after record expiry; cached carried Responses decision should remain effective", options)
	}
	parsed, ok := raw.(*openai.ResponsesProviderOptions)
	if !ok || parsed.ReasoningEffort == nil || *parsed.ReasoningEffort != openai.ReasoningEffort("high") {
		t.Fatalf("openai options=%#v; want typed Responses options with high effort", raw)
	}

	cache.Clear()
	if cache.Len() != 0 {
		t.Fatalf("cache length after invalidation = %d, want 0", cache.Len())
	}
	newAPI, newSource := ResolveModelAPI(store, "opencode-go", baseURL, "unlisted")
	if newAPI != apimode.Chat || newSource != "default" {
		t.Fatalf("API after cache invalidation and re-resolution = %q, %q; want chat, default", newAPI, newSource)
	}
	fresh := providerModel{CatwalkCfg: cachedModel.CatwalkCfg, ModelCfg: selected, API: string(newAPI), APISource: newSource}
	freshOptions := GetProviderOptions("session", fresh, config.ProviderConfig{ID: "opencode-go", Type: openaicompat.Name, BaseURL: baseURL}, store)
	if _, ok := freshOptions[openaicompat.Name]; !ok {
		t.Fatalf("fresh options keys=%v, want chat-completions options after invalidation", freshOptions)
	}
	if _, ok := freshOptions[openai.Name]; ok {
		t.Fatalf("fresh options keys=%v, unexpected stale Responses options after invalidation", freshOptions)
	}
}

func TestGetProviderOptionsUsesCarriedMessagesDecision(t *testing.T) {
	store := apimode.NewStore(t.TempDir())
	if err := store.Put("opencode-go", "https://api.example.invalid/v1", "unlisted", apimode.Responses); err != nil {
		t.Fatal(err)
	}
	model := providerModel{
		CatwalkCfg: catwalk.Model{ID: "unlisted", CanReason: true, ReasoningLevels: []string{"high"}},
		ModelCfg:   config.SelectedModel{Model: "unlisted", ReasoningEffort: "high"},
		API:        string(apimode.Messages),
		APISource:  "learned",
	}
	cfg := config.ProviderConfig{ID: "opencode-go", Type: openaicompat.Name, BaseURL: "https://api.example.invalid/v1"}
	options := GetProviderOptions("session", model, cfg, store)
	if _, ok := options[anthropic.Name]; !ok {
		t.Fatalf("options keys=%v, want carried Messages options under %q", options, anthropic.Name)
	}
	if _, ok := options[openai.Name]; ok {
		t.Fatalf("options keys=%v, carried Messages decision must not produce OpenAI options", options)
	}
}

func TestGetProviderOptionsLearnedOpenCodeResponsesUsesOpenAIOptions(t *testing.T) {
	store := apimode.NewStore(t.TempDir())
	if err := store.Put("opencode-go", "https://api.example.invalid/v1", "unlisted", apimode.Responses); err != nil {
		t.Fatal(err)
	}
	model := providerModel{CatwalkCfg: catwalk.Model{ID: "unlisted", CanReason: true, ReasoningLevels: []string{"low", "high"}}, ModelCfg: config.SelectedModel{Model: "unlisted", ReasoningEffort: "high"}}
	cfg := config.ProviderConfig{ID: "opencode-go", Type: openaicompat.Name, BaseURL: "https://api.example.invalid/v1"}
	options := GetProviderOptions("session", model, cfg, store)
	if raw, ok := options[openai.Name]; !ok {
		t.Fatalf("options keys=%v, want learned Responses options under %q", options, openai.Name)
	} else if parsed, ok := raw.(*openai.ResponsesProviderOptions); !ok || parsed.ReasoningEffort == nil || *parsed.ReasoningEffort != openai.ReasoningEffort("high") {
		t.Fatalf("openai options=%#v, want Responses reasoning effort high", raw)
	}
	if _, ok := options[openaicompat.Name]; ok {
		t.Fatalf("options keys=%v, must not contain chat options", options)
	}
}

// An OpenCode Responses-API model gets Responses options under the openai key
// (the provider reads that key), not chat-completions options.
func TestGetProviderOptionsOpenCodeResponsesModel(t *testing.T) {
	model := providerModel{
		CatwalkCfg: catwalk.Model{
			ID:              "subq-savant-1.4-free",
			CanReason:       true,
			ReasoningLevels: []string{"low", "high", "max"},
		},
		ModelCfg: config.SelectedModel{Provider: "opencode-go", Model: "subq-savant-1.4-free", ReasoningEffort: "max"},
	}
	opts := GetProviderOptions("test-session", model, config.ProviderConfig{ID: "opencode-go", Type: openaicompat.Name})

	raw, ok := opts[openai.Name]
	require.True(t, ok)
	parsed, ok := raw.(*openai.ResponsesProviderOptions)
	require.True(t, ok)
	require.NotNil(t, parsed.ReasoningEffort)
	assert.Equal(t, openai.ReasoningEffort("max"), *parsed.ReasoningEffort)
	assert.Nil(t, parsed.ReasoningSummary)
	assert.NotContains(t, opts, openaicompat.Name)

	model.CatwalkCfg.ID = "hy4-flash"
	model.ModelCfg.Model = "hy4-flash"
	other := GetProviderOptions("test-session", model, config.ProviderConfig{ID: "opencode-go", Type: openaicompat.Name})
	assert.Contains(t, other, openaicompat.Name)
	assert.NotContains(t, other, openai.Name)
}

func TestBuildOpenCodeResponsesProviderPostsToResponses(t *testing.T) {
	var path string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"r1","object":"response","status":"completed","output":[{"type":"message","id":"m1","role":"assistant","status":"completed","content":[{"type":"output_text","text":"ok"}]}],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}`))
	}))
	defer srv.Close()

	p, err := BuildOpenCodeResponsesProvider(srv.URL+"/v1", "k", nil, srv.Client())
	require.NoError(t, err)
	lm, err := p.LanguageModel(t.Context(), "subq-savant-1.4-free")
	require.NoError(t, err)
	_, err = lm.Generate(t.Context(), fantasy.Call{Prompt: fantasy.Prompt{fantasy.NewUserMessage("hi")}})
	require.NoError(t, err)
	assert.Equal(t, "/v1/responses", path)
}
