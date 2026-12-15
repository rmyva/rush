package cfgmodel

import (
	"fmt"
	"slices"
	"strings"

	"charm.land/catwalk/pkg/catwalk"
	"github.com/PHPCraftdream/rush/internal/config/providers/catalog"
)

// MaxContextWindow is the largest context-window override accepted.
const MaxContextWindow int64 = 10_000_000

const (
	ContextWindowSourceCatalog    = "catalog"
	ContextWindowSourceDiscovered = "discovered"
	ContextWindowSourceGlobal     = "global"
	ContextWindowSourceLocal      = "local"
	ContextWindowSourceCLI        = "cli"
)

// ModelContextWindowKey is the context_windows map key for one model.
func ModelContextWindowKey(provider, model string) string {
	return provider + "/" + model
}

// ContextWindowFieldPath is the sjson path of one context_windows entry.
func ContextWindowFieldPath(provider, model string) string {
	return "context_windows." + escapeSJSONPathComponent(ModelContextWindowKey(provider, model))
}

func escapeSJSONPathComponent(s string) string {
	return strings.NewReplacer(`\`, `\\`, ".", `\.`, "*", `\*`, "?", `\?`, "#", `\#`, "|", `\|`, "@", `\@`).Replace(s)
}

// IsLocalCLIProvider reports whether a provider's window is decided by a CLI.
func IsLocalCLIProvider(providerID, providerType string) bool {
	return providerID == catalog.LocalCLIProviderID || providerType == catalog.LocalCLIProviderType
}

// ResolveContextWindow is the one resolution rule for a model's context window:
// local CLI models always use the window the CLI reports; otherwise a project
// override wins over a global override, which wins over the catalog value.
func ResolveContextWindow(providerID, providerType, modelID string, catalogWindow, globalOverride, localOverride int64) (int64, string) {
	return ResolveContextWindowLayers(providerID, providerType, modelID, catalogWindow, 0, globalOverride, localOverride)
}

// ResolveContextWindowLayers resolves the full precedence chain: local CLI,
// project override, global override, provider-discovered window, catalog.
func ResolveContextWindowLayers(providerID, providerType, modelID string, catalogWindow, discoveredWindow, globalOverride, localOverride int64) (int64, string) {
	if IsLocalCLIProvider(providerID, providerType) {
		return catalogWindow, ContextWindowSourceCLI
	}
	if localOverride > 0 {
		return localOverride, ContextWindowSourceLocal
	}
	if globalOverride > 0 {
		return globalOverride, ContextWindowSourceGlobal
	}
	if discoveredWindow > 0 {
		return discoveredWindow, ContextWindowSourceDiscovered
	}
	return catalogWindow, ContextWindowSourceCatalog
}

// ContextWindowSourceDetail is the human label shared by context show, ping
// and models state for a resolution source.
func ContextWindowSourceDetail(source, modelID string) string {
	switch source {
	case ContextWindowSourceDiscovered:
		return "discovered from provider"
	case ContextWindowSourceCLI:
		cli := localCLIName(modelID)
		if cli == "" {
			cli = "local"
		}
		return fmt.Sprintf("decided by the %s CLI (the override has no effect)", cli)
	case ContextWindowSourceGlobal:
		return "user override in global config"
	case ContextWindowSourceLocal:
		return "project override"
	default:
		return "catalog default"
	}
}

func localCLIName(modelID string) string {
	for _, entry := range []struct{ prefix, name string }{
		{"cli-claude", "claude"},
		{"cli-codex", "codex"},
		{"cli-gemini", "gemini"},
		{"cli-qwen", "qwen"},
	} {
		if strings.HasPrefix(modelID, entry.prefix) {
			return entry.name
		}
	}
	return ""
}

// ValidateContextWindowOverride rejects out-of-range sizes.
func ValidateContextWindowOverride(window, defaultMaxTokens int64) error {
	if window <= 0 {
		return fmt.Errorf("context window must be positive (got %d)", window)
	}
	if window > MaxContextWindow {
		return fmt.Errorf("context window %d exceeds the maximum %d (10M tokens)", window, MaxContextWindow)
	}
	if defaultMaxTokens > 0 && window < defaultMaxTokens {
		return fmt.Errorf("context window %d is smaller than the model's default_max_tokens %d; raise the size or lower default_max_tokens in the provider's model entry first", window, defaultMaxTokens)
	}
	return nil
}

// ApplyContextWindowOverrides resolves every model's effective window from
// the merged per-scope overrides map.
func ApplyContextWindowOverrides(providerID, providerType string, models []catwalk.Model, overrides map[string]int64) []catwalk.Model {
	return ApplyContextWindowLayers(providerID, providerType, models, nil, overrides)
}

// ApplyContextWindowLayers applies provider-discovered windows and merged
// user overrides onto models after the catalog facts pass.
func ApplyContextWindowLayers(providerID, providerType string, models []catwalk.Model, discovered, overrides map[string]int64) []catwalk.Model {
	models = slices.Clone(models)
	for i := range models {
		key := ModelContextWindowKey(providerID, models[i].ID)
		override, _ := overrides[key]
		models[i].ContextWindow, _ = ResolveContextWindowLayers(providerID, providerType, models[i].ID, models[i].ContextWindow, discovered[models[i].ID], 0, override)
	}
	return models
}
