// configureProviders core tests: known/custom provider merging and
// overrides (including preserved fields such as peak_hours and the
// provider-level network block), Bedrock/VertexAI credential gating,
// provider IDs, enabled/configured state, agent tool allow-lists, and
// the shared testStore helper.

package config

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"charm.land/catwalk/pkg/catwalk"
	cfgmodel "github.com/PHPCraftdream/rush/internal/config/model"
	"github.com/PHPCraftdream/rush/internal/config/providers/catalog"
	"github.com/PHPCraftdream/rush/internal/kit/sync/csync"
	"github.com/PHPCraftdream/rush/internal/kit/sys/env"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testStore wraps a Config in a minimal ConfigStore for testing.
func testStore(cfg *Config) *ConfigStore {
	return NewTestStore(cfg)
}

func TestConfig_configureProvidersWithOverrideDoesNotMutateCatalogModels(t *testing.T) {
	knownProviders := []catwalk.Provider{{ID: "openai", APIKey: "$TEST_API_KEY", APIEndpoint: "https://api.openai.com/v1", Models: []catwalk.Model{{ID: "test-model", ContextWindow: 128_000}}}}
	load := func(override int64) *Config {
		cfg := &Config{Providers: csync.NewMap[string, ProviderConfig](), ContextWindows: map[string]int64{}}
		if override > 0 {
			cfg.ContextWindows[ModelContextWindowKey("openai", "test-model")] = override
		}
		setDefaults(cfg, t.TempDir(), "")
		e := env.NewFromMap(map[string]string{"TEST_API_KEY": "test-key"})
		require.NoError(t, configureProviders(context.Background(), cfg, e, IdentityResolver(), knownProviders, testStore(cfg).RemoveConfigFieldBestEffort, nil))
		return cfg
	}

	first := load(256_000)
	pc, ok := first.Providers.Get("openai")
	require.True(t, ok)
	require.Equal(t, int64(256_000), pc.Models[0].ContextWindow)
	second := load(0)
	pc, ok = second.Providers.Get("openai")
	require.True(t, ok)
	require.Equal(t, int64(128_000), pc.Models[0].ContextWindow)
	require.Equal(t, int64(128_000), knownProviders[0].Models[0].ContextWindow)
}

func TestConfig_LoadWorkspaceContextWindowOverrideDoesNotLeakBetweenWorkspaces(t *testing.T) {
	isolateAllGlobalConfigPaths(t)
	root := t.TempDir()
	workspaceA := filepath.Join(root, "workspace-a")
	workspaceB := filepath.Join(root, "workspace-b")
	dataDirA := filepath.Join(workspaceA, ".rush")
	dataDirB := filepath.Join(workspaceB, ".rush")
	require.NoError(t, os.MkdirAll(dataDirA, 0o755))
	require.NoError(t, os.MkdirAll(workspaceB, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dataDirA, "rush.json"), []byte(`{"context_windows":{"openai/gpt-4o":256000}}`), 0o600))
	t.Setenv("OPENAI_API_KEY", "test-key")

	first, err := Load(workspaceA, dataDirA, false, WithDiscoveryProviders())
	require.NoError(t, err)
	firstProvider, ok := first.Config().Providers.Get("openai")
	require.True(t, ok)
	firstWindow := modelWindow(t, firstProvider.Models, "gpt-4o")
	require.Equal(t, int64(256000), firstWindow)

	knownProviders := first.KnownProviders()
	knownOpenAI := knownProvider(t, knownProviders, "openai")
	require.Equal(t, int64(128000), modelWindow(t, knownOpenAI.Models, "gpt-4o"), "workspace override must not mutate shared catalog models")

	// Exercise the provider resolver's clone independently: the final facts
	// overlay mutates models in place, so an un-cloned input catalog must fail
	// this invariant even though ApplyContextWindowLayers clones later.
	catalogModels := []catwalk.Model{{ID: "glm-5.3", ContextWindow: 1}}
	resolverConfig := &Config{Providers: csync.NewMapFrom(map[string]ProviderConfig{
		"zai": {Disable: true},
	})}
	setDefaults(resolverConfig, t.TempDir(), "")
	resolverEnv := env.NewFromMap(map[string]string{"ZAI_API_KEY": "test-key"})
	require.NoError(t, configureProviders(context.Background(), resolverConfig, resolverEnv, IdentityResolver(), []catwalk.Provider{{
		ID: "zai", APIKey: "$ZAI_API_KEY", Models: catalogModels,
	}}, testStore(resolverConfig).RemoveConfigFieldBestEffort, nil))
	require.Equal(t, int64(1), catalogModels[0].ContextWindow, "provider resolver must not mutate shared catalog models")

	// The context-window layer has its own clone boundary: directly apply an
	// override to the catalog slice and assert that this input also stays intact.
	layered := cfgmodel.ApplyContextWindowLayers("openai", "", knownOpenAI.Models, nil, map[string]int64{"openai/gpt-4o": 512000})
	require.Equal(t, int64(512000), modelWindow(t, layered, "gpt-4o"))
	require.Equal(t, int64(128000), modelWindow(t, knownOpenAI.Models, "gpt-4o"), "context-window layer must not mutate its input slice")

	second, err := Load(workspaceB, dataDirB, false, WithDiscoveryProviders())
	require.NoError(t, err)
	secondProvider, ok := second.Config().Providers.Get("openai")
	require.True(t, ok)
	secondWindow := modelWindow(t, secondProvider.Models, "gpt-4o")
	require.Equal(t, int64(128000), secondWindow, "workspace A's override must not mutate shared catalog models")
}

func knownProvider(t *testing.T, providers []catwalk.Provider, id string) catwalk.Provider {
	t.Helper()
	for _, provider := range providers {
		if string(provider.ID) == id {
			return provider
		}
	}
	t.Fatalf("provider %q not found", id)
	return catwalk.Provider{}
}

func modelWindow(t *testing.T, models []catwalk.Model, id string) int64 {
	t.Helper()
	for _, model := range models {
		if model.ID == id {
			return model.ContextWindow
		}
	}
	t.Fatalf("model %q not found", id)
	return 0
}

func TestConfig_configureProviders(t *testing.T) {
	knownProviders := []catwalk.Provider{
		{
			ID:          "openai",
			APIKey:      "$OPENAI_API_KEY",
			APIEndpoint: "https://api.openai.com/v1",
			Models: []catwalk.Model{{
				ID: "test-model",
			}},
		},
	}

	cfg := &Config{}
	setDefaults(cfg, "/tmp", "")
	env := env.NewFromMap(map[string]string{
		"OPENAI_API_KEY": "test-key",
	})
	resolver := NewShellVariableResolver(env)
	err := configureProviders(context.Background(), cfg, env, resolver, knownProviders, testStore(cfg).RemoveConfigFieldBestEffort, nil)
	require.NoError(t, err)
	require.Equal(t, 1, cfg.Providers.Len())

	// We want to make sure that we keep the configured API key as a placeholder
	pc, _ := cfg.Providers.Get("openai")
	require.Equal(t, "$OPENAI_API_KEY", pc.APIKey)
}

func TestConfig_configureProvidersWithOverride(t *testing.T) {
	knownProviders := []catwalk.Provider{
		{
			ID:          "openai",
			APIKey:      "$OPENAI_API_KEY",
			APIEndpoint: "https://api.openai.com/v1",
			Models: []catwalk.Model{{
				ID: "test-model",
			}},
		},
	}

	cfg := &Config{
		Providers: csync.NewMap[string, ProviderConfig](),
	}
	cfg.Providers.Set("openai", ProviderConfig{
		APIKey:  "xyz",
		BaseURL: "https://api.openai.com/v2",
		Models: []catwalk.Model{
			{
				ID:   "test-model",
				Name: "Updated",
			},
			{
				ID: "another-model",
			},
		},
	})
	setDefaults(cfg, "/tmp", "")

	env := env.NewFromMap(map[string]string{
		"OPENAI_API_KEY": "test-key",
	})
	resolver := NewShellVariableResolver(env)
	err := configureProviders(context.Background(), cfg, env, resolver, knownProviders, testStore(cfg).RemoveConfigFieldBestEffort, nil)
	require.NoError(t, err)
	require.Equal(t, 1, cfg.Providers.Len())

	// We want to make sure that we keep the configured API key as a placeholder
	pc, _ := cfg.Providers.Get("openai")
	require.Equal(t, "xyz", pc.APIKey)
	require.Equal(t, "https://api.openai.com/v2", pc.BaseURL)
	require.Len(t, pc.Models, 2)
	require.Equal(t, "Updated", pc.Models[0].Name)
}

// TestConfig_configureProviders_PreservesLocalCLICustomFields is a regression
// test for a bug where the built-in "local-cli" provider entry was rebuilt
// from a bare literal on every configureProviders call (called on both
// initial Load() and every ReloadFromDisk()), silently discarding any
// user-set field — peak_hours, disable, a custom display name — because only
// ID/Type/Models are meant to be auto-derived from the detected CLI specs.
// Found via a live test of the peak-hours mid-turn cross-process reload
// feature: a peak_hours window set on local-cli never took effect because it
// was wiped back to nil on the very next config load.
func TestConfig_configureProviders_PreservesLocalCLICustomFields(t *testing.T) {
	cfg := &Config{
		Providers: csync.NewMap[string, ProviderConfig](),
	}
	peakHours := &ProviderPeakHours{Legacy: &PeakHoursWindow{Start: "09:00", End: "18:00"}}
	cfg.Providers.Set(catalog.LocalCLIProviderID, ProviderConfig{
		Name:      "My Local CLI",
		PeakHours: peakHours,
		Disable:   true,
	})
	setDefaults(cfg, "/tmp", "")

	e := env.NewFromMap(map[string]string{})
	resolver := NewShellVariableResolver(e)
	store := testStore(cfg)
	*store.CliModelsForTest() = func() []catalog.LocalCLIModel {
		return []catalog.LocalCLIModel{{ID: "cli-claude-sonnet", Name: "Claude Sonnet"}}
	}
	err := configureProviders(context.Background(), cfg, e, resolver, []catwalk.Provider{}, store.RemoveConfigFieldBestEffort, *store.CliModelsForTest())
	require.NoError(t, err)

	pc, ok := cfg.Providers.Get(catalog.LocalCLIProviderID)
	require.True(t, ok)
	require.Equal(t, "My Local CLI", pc.Name, "custom display name must survive re-synthesis")
	require.True(t, pc.Disable, "disable flag must survive re-synthesis")
	require.NotNil(t, pc.PeakHours, "peak_hours must survive re-synthesis")
	require.Equal(t, "09:00", pc.PeakHours.Legacy.Start)
	require.Equal(t, "18:00", pc.PeakHours.Legacy.End)
	// The auto-derived fields still refresh to the newly detected specs.
	require.Equal(t, catalog.LocalCLIProviderID, pc.ID)
	require.EqualValues(t, catalog.LocalCLIProviderType, pc.Type)
	require.Len(t, pc.Models, 1)
	require.Equal(t, "cli-claude-sonnet", pc.Models[0].ID)
}

func TestConfig_configureProvidersWithNewProvider(t *testing.T) {
	knownProviders := []catwalk.Provider{
		{
			ID:          "openai",
			APIKey:      "$OPENAI_API_KEY",
			APIEndpoint: "https://api.openai.com/v1",
			Models: []catwalk.Model{{
				ID: "test-model",
			}},
		},
	}

	cfg := &Config{
		Providers: csync.NewMapFrom(map[string]ProviderConfig{
			"custom": {
				APIKey:  "xyz",
				BaseURL: "https://api.someendpoint.com/v2",
				Models: []catwalk.Model{
					{
						ID: "test-model",
					},
				},
			},
		}),
	}
	setDefaults(cfg, "/tmp", "")
	env := env.NewFromMap(map[string]string{
		"OPENAI_API_KEY": "test-key",
	})
	resolver := NewShellVariableResolver(env)
	err := configureProviders(context.Background(), cfg, env, resolver, knownProviders, testStore(cfg).RemoveConfigFieldBestEffort, nil)
	require.NoError(t, err)
	// Should be to because of the env variable
	require.Equal(t, cfg.Providers.Len(), 2)

	// We want to make sure that we keep the configured API key as a placeholder
	pc, _ := cfg.Providers.Get("custom")
	require.Equal(t, "xyz", pc.APIKey)
	// Make sure we set the ID correctly
	require.Equal(t, "custom", pc.ID)
	require.Equal(t, "https://api.someendpoint.com/v2", pc.BaseURL)
	require.Len(t, pc.Models, 1)

	_, ok := cfg.Providers.Get("openai")
	require.True(t, ok, "OpenAI provider should still be present")
}

func TestConfig_configureProvidersBedrockWithCredentials(t *testing.T) {
	knownProviders := []catwalk.Provider{
		{
			ID:          catwalk.InferenceProviderBedrock,
			APIKey:      "",
			APIEndpoint: "",
			Models: []catwalk.Model{{
				ID: "anthropic.claude-sonnet-4-20250514-v1:0",
			}},
		},
	}

	cfg := &Config{}
	setDefaults(cfg, "/tmp", "")
	env := env.NewFromMap(map[string]string{
		"AWS_ACCESS_KEY_ID":     "test-key-id",
		"AWS_SECRET_ACCESS_KEY": "test-secret-key",
	})
	resolver := NewShellVariableResolver(env)
	err := configureProviders(context.Background(), cfg, env, resolver, knownProviders, testStore(cfg).RemoveConfigFieldBestEffort, nil)
	require.NoError(t, err)
	require.Equal(t, cfg.Providers.Len(), 1)

	bedrockProvider, ok := cfg.Providers.Get("bedrock")
	require.True(t, ok, "Bedrock provider should be present")
	require.Len(t, bedrockProvider.Models, 1)
	require.Equal(t, "anthropic.claude-sonnet-4-20250514-v1:0", bedrockProvider.Models[0].ID)
}

func TestConfig_configureProvidersBedrockWithoutCredentials(t *testing.T) {
	knownProviders := []catwalk.Provider{
		{
			ID:          catwalk.InferenceProviderBedrock,
			APIKey:      "",
			APIEndpoint: "",
			Models: []catwalk.Model{{
				ID: "anthropic.claude-sonnet-4-20250514-v1:0",
			}},
		},
	}

	cfg := &Config{}
	setDefaults(cfg, "/tmp", "")
	env := env.NewFromMap(map[string]string{})
	resolver := NewShellVariableResolver(env)
	err := configureProviders(context.Background(), cfg, env, resolver, knownProviders, testStore(cfg).RemoveConfigFieldBestEffort, nil)
	require.NoError(t, err)
	// Provider should not be configured without credentials
	require.Equal(t, cfg.Providers.Len(), 0)
}

func TestConfig_configureProvidersVertexAIWithCredentials(t *testing.T) {
	knownProviders := []catwalk.Provider{
		{
			ID:          catwalk.InferenceProviderVertexAI,
			APIKey:      "",
			APIEndpoint: "",
			Models: []catwalk.Model{{
				ID: "gemini-pro",
			}},
		},
	}

	cfg := &Config{}
	setDefaults(cfg, "/tmp", "")
	env := env.NewFromMap(map[string]string{
		"VERTEXAI_PROJECT":  "test-project",
		"VERTEXAI_LOCATION": "us-central1",
	})
	resolver := NewShellVariableResolver(env)
	err := configureProviders(context.Background(), cfg, env, resolver, knownProviders, testStore(cfg).RemoveConfigFieldBestEffort, nil)
	require.NoError(t, err)
	require.Equal(t, cfg.Providers.Len(), 1)

	vertexProvider, ok := cfg.Providers.Get("vertexai")
	require.True(t, ok, "VertexAI provider should be present")
	require.Len(t, vertexProvider.Models, 1)
	require.Equal(t, "gemini-pro", vertexProvider.Models[0].ID)
	require.Equal(t, "test-project", vertexProvider.ExtraParams["project"])
	require.Equal(t, "us-central1", vertexProvider.ExtraParams["location"])
}

func TestConfig_configureProvidersVertexAIWithoutCredentials(t *testing.T) {
	knownProviders := []catwalk.Provider{
		{
			ID:          catwalk.InferenceProviderVertexAI,
			APIKey:      "",
			APIEndpoint: "",
			Models: []catwalk.Model{{
				ID: "gemini-pro",
			}},
		},
	}

	cfg := &Config{}
	setDefaults(cfg, "/tmp", "")
	env := env.NewFromMap(map[string]string{
		"GOOGLE_GENAI_USE_VERTEXAI": "false",
		"GOOGLE_CLOUD_PROJECT":      "test-project",
		"GOOGLE_CLOUD_LOCATION":     "us-central1",
	})
	resolver := NewShellVariableResolver(env)
	err := configureProviders(context.Background(), cfg, env, resolver, knownProviders, testStore(cfg).RemoveConfigFieldBestEffort, nil)
	require.NoError(t, err)
	// Provider should not be configured without proper credentials
	require.Equal(t, cfg.Providers.Len(), 0)
}

func TestConfig_configureProvidersVertexAIMissingProject(t *testing.T) {
	knownProviders := []catwalk.Provider{
		{
			ID:          catwalk.InferenceProviderVertexAI,
			APIKey:      "",
			APIEndpoint: "",
			Models: []catwalk.Model{{
				ID: "gemini-pro",
			}},
		},
	}

	cfg := &Config{}
	setDefaults(cfg, "/tmp", "")
	env := env.NewFromMap(map[string]string{
		"GOOGLE_GENAI_USE_VERTEXAI": "true",
		"GOOGLE_CLOUD_LOCATION":     "us-central1",
	})
	resolver := NewShellVariableResolver(env)
	err := configureProviders(context.Background(), cfg, env, resolver, knownProviders, testStore(cfg).RemoveConfigFieldBestEffort, nil)
	require.NoError(t, err)
	// Provider should not be configured without project
	require.Equal(t, cfg.Providers.Len(), 0)
}

func TestConfig_configureProvidersSetProviderID(t *testing.T) {
	knownProviders := []catwalk.Provider{
		{
			ID:          "openai",
			APIKey:      "$OPENAI_API_KEY",
			APIEndpoint: "https://api.openai.com/v1",
			Models: []catwalk.Model{{
				ID: "test-model",
			}},
		},
	}

	cfg := &Config{}
	setDefaults(cfg, "/tmp", "")
	env := env.NewFromMap(map[string]string{
		"OPENAI_API_KEY": "test-key",
	})
	resolver := NewShellVariableResolver(env)
	err := configureProviders(context.Background(), cfg, env, resolver, knownProviders, testStore(cfg).RemoveConfigFieldBestEffort, nil)
	require.NoError(t, err)
	require.Equal(t, cfg.Providers.Len(), 1)

	// Provider ID should be set
	pc, _ := cfg.Providers.Get("openai")
	require.Equal(t, "openai", pc.ID)
}

func TestConfig_EnabledProviders(t *testing.T) {
	t.Run("all providers enabled", func(t *testing.T) {
		cfg := &Config{
			Providers: csync.NewMapFrom(map[string]ProviderConfig{
				"openai": {
					ID:      "openai",
					APIKey:  "key1",
					Disable: false,
				},
				"anthropic": {
					ID:      "anthropic",
					APIKey:  "key2",
					Disable: false,
				},
			}),
		}

		enabled := cfg.EnabledProviders()
		require.Len(t, enabled, 2)
	})

	t.Run("some providers disabled", func(t *testing.T) {
		cfg := &Config{
			Providers: csync.NewMapFrom(map[string]ProviderConfig{
				"openai": {
					ID:      "openai",
					APIKey:  "key1",
					Disable: false,
				},
				"anthropic": {
					ID:      "anthropic",
					APIKey:  "key2",
					Disable: true,
				},
			}),
		}

		enabled := cfg.EnabledProviders()
		require.Len(t, enabled, 1)
		require.Equal(t, "openai", enabled[0].ID)
	})

	t.Run("empty providers map", func(t *testing.T) {
		cfg := &Config{
			Providers: csync.NewMap[string, ProviderConfig](),
		}

		enabled := cfg.EnabledProviders()
		require.Len(t, enabled, 0)
	})
}

func TestConfig_IsConfigured(t *testing.T) {
	t.Run("returns true when at least one provider is enabled", func(t *testing.T) {
		cfg := &Config{
			Providers: csync.NewMapFrom(map[string]ProviderConfig{
				"openai": {
					ID:      "openai",
					APIKey:  "key1",
					Disable: false,
				},
			}),
		}

		require.True(t, cfg.IsConfigured())
	})

	t.Run("returns false when no providers are configured", func(t *testing.T) {
		cfg := &Config{
			Providers: csync.NewMap[string, ProviderConfig](),
		}

		require.False(t, cfg.IsConfigured())
	})

	t.Run("returns false when all providers are disabled", func(t *testing.T) {
		cfg := &Config{
			Providers: csync.NewMapFrom(map[string]ProviderConfig{
				"openai": {
					ID:      "openai",
					APIKey:  "key1",
					Disable: true,
				},
				"anthropic": {
					ID:      "anthropic",
					APIKey:  "key2",
					Disable: true,
				},
			}),
		}

		require.False(t, cfg.IsConfigured())
	})
}

func TestConfig_setupAgentsWithNoDisabledTools(t *testing.T) {
	cfg := &Config{
		Options: &Options{
			DisabledTools: []string{},
		},
	}

	cfg.SetupAgents()
	coderAgent, ok := cfg.Agents[AgentCoder]
	require.True(t, ok)
	assert.Equal(t, allToolNames(), coderAgent.AllowedTools)

	taskAgent, ok := cfg.Agents[AgentTask]
	require.True(t, ok)
	assert.Equal(t, []string{"git_read", "glob", "grep", "ls", "sourcegraph", "view", "fs_list", "fs_find", "fs_grep", "fs_read"}, taskAgent.AllowedTools)
}

func TestConfig_setupAgentsWithDisabledTools(t *testing.T) {
	cfg := &Config{
		Options: &Options{
			DisabledTools: []string{
				"edit",
				"download",
				"grep",
			},
		},
	}

	cfg.SetupAgents()
	coderAgent, ok := cfg.Agents[AgentCoder]
	require.True(t, ok)
	assert.NotContains(t, coderAgent.AllowedTools, "edit")
	assert.NotContains(t, coderAgent.AllowedTools, "download")
	assert.NotContains(t, coderAgent.AllowedTools, "grep")

	taskAgent, ok := cfg.Agents[AgentTask]
	require.True(t, ok)
	assert.Equal(t, []string{"git_read", "glob", "ls", "sourcegraph", "view", "fs_list", "fs_find", "fs_grep", "fs_read"}, taskAgent.AllowedTools)
}

func TestConfig_setupAgentsWithEveryReadOnlyToolDisabled(t *testing.T) {
	cfg := &Config{
		Options: &Options{
			DisabledTools: []string{
				"git_read",
				"glob",
				"grep",
				"ls",
				"sourcegraph",
				"view",
				"fs_list",
				"fs_find",
				"fs_grep",
				"fs_read",
			},
		},
	}

	cfg.SetupAgents()
	coderAgent, ok := cfg.Agents[AgentCoder]
	require.True(t, ok)
	assert.NotContains(t, coderAgent.AllowedTools, "glob")
	assert.NotContains(t, coderAgent.AllowedTools, "view")

	taskAgent, ok := cfg.Agents[AgentTask]
	require.True(t, ok)
	assert.Len(t, taskAgent.AllowedTools, 0)
}

func TestConfig_configureProvidersWithDisabledProvider(t *testing.T) {
	knownProviders := []catwalk.Provider{
		{
			ID:          "openai",
			APIKey:      "$OPENAI_API_KEY",
			APIEndpoint: "https://api.openai.com/v1",
			Models: []catwalk.Model{{
				ID: "test-model",
			}},
		},
	}

	cfg := &Config{
		Providers: csync.NewMapFrom(map[string]ProviderConfig{
			"openai": {
				Disable: true,
			},
		}),
	}
	setDefaults(cfg, "/tmp", "")

	env := env.NewFromMap(map[string]string{
		"OPENAI_API_KEY": "test-key",
	})
	resolver := NewShellVariableResolver(env)
	err := configureProviders(context.Background(), cfg, env, resolver, knownProviders, testStore(cfg).RemoveConfigFieldBestEffort, nil)
	require.NoError(t, err)

	require.Equal(t, cfg.Providers.Len(), 1)
	prov, exists := cfg.Providers.Get("openai")
	require.True(t, exists)
	require.True(t, prov.Disable)
}

// TestConfig_configureProviders_PreservesProviderNetwork is a regression test
// for a bug where the `prepared := ProviderConfig{...}` literal for known
// (catalog) providers did not copy the user's provider-level network block
// (proxy, custom DNS/DoH). configureProviders runs on both initial Load()
// and every ReloadFromDisk() and replaces the user's map entry via
// c.Providers.Set(string(p.ID), prepared), so any network override set under
// providers.<id> was silently dropped on every config load — while sibling
// user-owned fields like peak_hours, disable, and system_prompt_prefix were
// carried over.
func TestConfig_configureProviders_PreservesProviderNetwork(t *testing.T) {
	knownProviders := []catwalk.Provider{
		{
			ID:          "openai",
			APIKey:      "$OPENAI_API_KEY",
			APIEndpoint: "https://api.openai.com/v1",
			Models: []catwalk.Model{{
				ID: "test-model",
			}},
		},
	}

	t.Run("provider network survives known-provider rebuild", func(t *testing.T) {
		cfg := &Config{
			Providers: csync.NewMap[string, ProviderConfig](),
		}
		providerNetwork := &NetworkConfig{Proxy: "socks5://127.0.0.1:1080"}
		cfg.Providers.Set("openai", ProviderConfig{
			APIKey:  "xyz",
			BaseURL: "https://api.openai.com/v2",
			Network: providerNetwork,
		})
		setDefaults(cfg, "/tmp", "")
		// No global options.network in this subtest: the provider-level
		// block alone must round-trip the rebuild.

		env := env.NewFromMap(map[string]string{
			"OPENAI_API_KEY": "test-key",
		})
		resolver := NewShellVariableResolver(env)
		err := configureProviders(context.Background(), cfg, env, resolver, knownProviders, testStore(cfg).RemoveConfigFieldBestEffort, nil)
		require.NoError(t, err)

		pc, ok := cfg.Providers.Get("openai")
		require.True(t, ok)
		require.NotNil(t, pc.Network, "provider-level network must survive the prepared rebuild (configureProviders runs on every Load/ReloadFromDisk)")
		require.Equal(t, "socks5://127.0.0.1:1080", pc.Network.Proxy)
	})

	t.Run("provider network wins over global network", func(t *testing.T) {
		cfg := &Config{
			Providers: csync.NewMap[string, ProviderConfig](),
		}
		providerNetwork := &NetworkConfig{DNSServer: "1.1.1.1"}
		cfg.Providers.Set("openai", ProviderConfig{
			APIKey:  "xyz",
			Network: providerNetwork,
		})
		setDefaults(cfg, "/tmp", "")
		// setDefaults guarantees cfg.Options != nil (load_defaults.go checks
		// c.Options == nil first); now set the global network to prove the
		// provider-level block is not dropped in its favor.
		cfg.Options.Network = &NetworkConfig{Proxy: "http://global-proxy.example:8080"}

		env := env.NewFromMap(map[string]string{
			"OPENAI_API_KEY": "test-key",
		})
		resolver := NewShellVariableResolver(env)
		err := configureProviders(context.Background(), cfg, env, resolver, knownProviders, testStore(cfg).RemoveConfigFieldBestEffort, nil)
		require.NoError(t, err)

		pc, ok := cfg.Providers.Get("openai")
		require.True(t, ok)
		require.NotNil(t, pc.Network, "provider-level network override must not be dropped in favor of the global one")
		require.Equal(t, providerNetwork, pc.Network, "effective network must be the provider-level config, not the global one")
	})
}

// TestConfigureProviders_CLIModelsMetadataAndOrdering pins what the seam
// produces: one catwalk.Model per seam descriptor in the same order, the
// hardcoded 32768 default max tokens, the local-cli provider ID/type, and
// user-owned metadata on an existing local-cli entry (display name)
// surviving the fresh synthesis, whose Models list fully replaces any
// user-authored model list.
func TestConfigureProviders_CLIModelsMetadataAndOrdering(t *testing.T) {
	cfg := &Config{
		Providers: csync.NewMap[string, ProviderConfig](),
	}
	cfg.Providers.Set(catalog.LocalCLIProviderID, ProviderConfig{
		Name:   "My Local CLI",
		Models: []catwalk.Model{{ID: "cli-user-model", Name: "User Model", ContextWindow: 999}},
	})
	setDefaults(cfg, "/tmp", "")

	store := testStore(cfg)
	*store.CliModelsForTest() = func() []catalog.LocalCLIModel {
		return []catalog.LocalCLIModel{
			{ID: "cli-a", Name: "A", ContextWindow: 1000},
			{ID: "cli-b", Name: "B", ContextWindow: 2000},
		}
	}

	e := env.NewFromMap(map[string]string{})
	resolver := NewShellVariableResolver(e)
	err := configureProviders(context.Background(), cfg, e, resolver, []catwalk.Provider{}, store.RemoveConfigFieldBestEffort, *store.CliModelsForTest())
	require.NoError(t, err)

	pc, ok := cfg.Providers.Get(catalog.LocalCLIProviderID)
	require.True(t, ok)
	require.Equal(t, "My Local CLI", pc.Name)
	require.EqualValues(t, catalog.LocalCLIProviderType, pc.Type)
	require.Len(t, pc.Models, 2)
	require.Equal(t, "cli-a", pc.Models[0].ID)
	require.Equal(t, "A", pc.Models[0].Name)
	require.EqualValues(t, 1000, pc.Models[0].ContextWindow)
	require.EqualValues(t, 32768, pc.Models[0].DefaultMaxTokens)
	require.Equal(t, "cli-b", pc.Models[1].ID)
	require.EqualValues(t, 2000, pc.Models[1].ContextWindow)
}
