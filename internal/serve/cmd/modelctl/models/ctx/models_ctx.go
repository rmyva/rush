// Package modelctx implements `rush models context set|show|unset`.
package modelctx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"charm.land/catwalk/pkg/catwalk"
	"github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	modelatoms "github.com/PHPCraftdream/rush/internal/serve/cmd/modelctl/models/atoms"
	"github.com/spf13/cobra"
)

var contextRoles = []config.SelectedModelType{
	config.SelectedModelTypeSmart,
	config.SelectedModelTypeFast,
	config.SelectedModelTypeWorker,
	config.SelectedModelTypeReviewer,
}

// NewContextCmd returns a fresh `rush models context` command tree.
func NewContextCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "context",
		Short: "Inspect or override a model's context window",
		Long: `Set, show, or clear a per-model context-window override.

The override is stored in the chosen config scope:
  --global (default)  the user config
  --local             the project config (./.rush/rush.json)

The effective window is resolved in one place for the agent, the web UI,
and these commands: a project override wins over a global override, which
wins over a provider-discovered window, which wins over the catalog value.
Local CLI models (claude, codex, gemini, qwen) always use the window decided
by that CLI; overrides have no effect there.

  rush models context set <model> <size>   persist an override
  rush models context show [<model>]       show effective windows and sources
  rush models context unset <model>        remove an override
  rush models context refresh <model>      fetch and cache the provider window
  rush models context refresh --all-slots  refresh all four configured roles`,
		Example: `# Override a model's context window globally
rush models context set glm5_turbo 200k

# Inspect one model or all four role slots
rush models context show glm5_turbo
rush models context show

# Fetch the provider's reported window (requires network and a configured key)
rush models context refresh glm5_turbo
rush models context refresh --all-slots

# Remove the override (back to the catalog or discovered value)
rush models context unset glm5_turbo`,
	}
	cmd.AddCommand(NewContextSetCmd(), NewContextShowCmd(), NewContextUnsetCmd(), NewContextRefreshCmd())
	return cmd
}

var contextSetCmd = &cobra.Command{
	Use:   "set <model> <size>",
	Short: "Persist a context-window override for one model",
	Long: `Persist a context-window override for one model.

<model> accepts the same forms as ` + "`rush models use`" + `: an atom name
(e.g. "glm5_turbo"), a model id, or "provider/model".
<size> accepts a plain token count or a k/M suffix: 200000, 200k, 1M.
The size must be positive, at most 10M tokens (10000000), and no smaller
than the model's default_max_tokens.

Scope: --global (default) or --local for the project config.

Models served through a local CLI provider (claude, codex, gemini, qwen)
take their window from that CLI; an override is stored but has no effect.`,
	Example: `# Global override: 200k tokens
rush models context set glm5_turbo 200000

# Suffix forms; the same size parser as ` + "`rush run --max-tokens`" + `
rush models context set glm5_turbo 200k
rush models context set glm5_turbo 1M

# Raw provider/model form
rush models context set zai/glm-5-turbo 200k

# Project-only override (./.rush/rush.json)
rush models context set --local glm5_turbo 300k`,
	Args: cobra.ExactArgs(2),
	RunE: func(cmd *cobra.Command, args []string) error {
		size, err := parseContextWindowSize(args[1])
		if err != nil {
			return err
		}
		if err := config.ValidateContextWindowOverride(size, 0); err != nil {
			return err
		}
		scope, err := cmdkit.ScopeFromFlags(cmd, config.ScopeGlobal)
		if err != nil {
			return err
		}
		store, _, _, err := cmdkit.InitCommandConfig(cmd)
		if err != nil {
			return err
		}
		cfg := store.Config()
		sel, _, err := resolveModelArg(cfg, args[0])
		if err != nil {
			return err
		}
		pc, providerExists := cfg.Providers.Get(sel.Provider)
		if !providerExists || !slices.ContainsFunc(pc.Models, func(model catwalk.Model) bool { return model.ID == sel.Model }) {
			return fmt.Errorf("model %q is not in provider model list; add it under providers.%s.models", sel.Model, sel.Provider)
		}
		defaultMaxTokens := int64(0)
		providerType := string(pc.Type)
		if model := cfg.GetModel(sel.Provider, sel.Model); model != nil {
			defaultMaxTokens = model.DefaultMaxTokens
		}
		if err := config.ValidateContextWindowOverride(size, defaultMaxTokens); err != nil {
			return err
		}
		field := config.ContextWindowFieldPath(sel.Provider, sel.Model)
		if err := store.SetConfigFields(scope, map[string]any{field: size}); err != nil {
			if errors.Is(err, config.ErrSettingsLocked) || errors.Is(err, config.ErrWrongPassword) {
				return err
			}
			return fmt.Errorf("write context window: %w", err)
		}
		if config.IsLocalCLIProvider(sel.Provider, providerType) {
			fmt.Fprintf(os.Stderr, "note: %s is served through a local CLI; its context window is decided by the CLI and this override has no effect\n", sel.Model)
		}
		fmt.Fprintf(os.Stderr, "set context window for %s/%s = %d (%s) in %s scope\n",
			sel.Provider, sel.Model, size, modelatoms.HumanCtx(size), scope)
		return nil
	},
}

// NewContextSetCmd returns a fresh `rush models context set` command.
func NewContextSetCmd() *cobra.Command {
	cmd := cmdkit.DeepFreshCmd(contextSetCmd)
	cmd.Flags().Bool("global", false, "Target the global config (default when neither --global nor --local is given)")
	cmd.Flags().Bool("local", false, "Target the workspace config (./.rush/rush.json)")
	cmd.MarkFlagsMutuallyExclusive("global", "local")
	return cmd
}

var contextShowCmd = &cobra.Command{
	Use:   "show [<model>]",
	Short: "Show effective context windows and where they come from",
	Long: `Show the effective context window for one model, or for the four role
slots (smart, fast, worker, reviewer) when no model is given.

<model> accepts the same forms as ` + "`rush models use`" + `: an atom name,
a model id, or "provider/model".

Each row reports the effective window and its source:
  catalog default                    no override or provider discovery
  discovered from provider           cached provider-reported window
  user override in global config     context_windows entry in global config
  project override                   context_windows entry in local config

For a model served through a local CLI provider (claude, codex, gemini,
qwen CLI) the window is decided by that CLI and any override has no effect;
the output says so explicitly.

--json emits a structured object.`,
	Example: `# Effective window for one model (atom, model id, or provider/model)
rush models context show glm5_turbo
rush models context show zai/glm-5-turbo

# All four role slots
rush models context show

# Machine-readable
rush models context show --json
rush models context show glm5_turbo --json`,
	Args: cobra.MaximumNArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		asJSON, _ := cmd.Flags().GetBool("json")
		store, _, _, err := cmdkit.InitCommandConfig(cmd)
		if err != nil {
			return err
		}
		cfg := store.Config()
		if len(args) == 1 {
			sel, _, err := resolveModelArg(cfg, args[0])
			if err != nil {
				return err
			}
			entry, err := buildContextWindowEntry(store, sel.Provider, sel.Model, "")
			if err != nil {
				return err
			}
			if asJSON {
				return json.NewEncoder(os.Stdout).Encode(map[string]any{"model": entry})
			}
			renderContextWindowTable([]contextWindowRow{{label: "model", entry: &entry}})
			return nil
		}
		rows := make([]contextWindowRow, 0, len(contextRoles))
		slotPayload := make(map[string]any, len(contextRoles))
		for _, slot := range contextRoles {
			sel, ok := cfg.Models[slot]
			if !ok {
				rows = append(rows, contextWindowRow{label: string(slot), unset: true})
				slotPayload[string(slot)] = nil
				continue
			}
			entry, err := buildContextWindowEntry(store, sel.Provider, sel.Model, string(slot))
			if err != nil {
				return err
			}
			rows = append(rows, contextWindowRow{label: string(slot), entry: &entry})
			slotPayload[string(slot)] = entry
		}
		if asJSON {
			return json.NewEncoder(os.Stdout).Encode(map[string]any{"slots": slotPayload})
		}
		renderContextWindowTable(rows)
		return nil
	},
}

// NewContextShowCmd returns a fresh `rush models context show` command.
func NewContextShowCmd() *cobra.Command {
	cmd := cmdkit.DeepFreshCmd(contextShowCmd)
	cmd.Flags().Bool("json", false, "Emit a structured JSON object")
	return cmd
}

var contextUnsetCmd = &cobra.Command{
	Use:   "unset <model>",
	Short: "Remove a context-window override and restore the catalog value",
	Long: `Remove the context-window override for one model from the chosen scope.
If the other scope has an override for the same model, that value becomes
effective again; otherwise the catalog value returns.

<model> accepts the same forms as ` + "`rush models use`" + `: an atom name,
a model id, or "provider/model".

Scope: --global (default) or --local for the project config.
Missing entries are a no-op (exit 0).`,
	Example: `# Remove the global override
rush models context unset glm5_turbo

# Remove the project-only override
rush models context unset --local glm5_turbo

# Raw provider/model form
rush models context unset zai/glm-5-turbo

# Confirm the effective value
rush models context show glm5_turbo`,
	Args: cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		scope, err := cmdkit.ScopeFromFlags(cmd, config.ScopeGlobal)
		if err != nil {
			return err
		}
		store, _, _, err := cmdkit.InitCommandConfig(cmd)
		if err != nil {
			return err
		}
		cfg := store.Config()
		sel, _, err := resolveModelArg(cfg, args[0])
		if err != nil {
			return err
		}
		key := config.ModelContextWindowKey(sel.Provider, sel.Model)
		prior, err := store.ReadContextWindowsAtScope(scope)
		if err != nil {
			return fmt.Errorf("read %s scope: %w", scope, err)
		}
		value, ok := prior[key]
		if !ok {
			fmt.Fprintf(os.Stderr, "context window for %s/%s was not set in %s scope (no-op)\n", sel.Provider, sel.Model, scope)
			return nil
		}
		if err := store.RemoveConfigField(scope, config.ContextWindowFieldPath(sel.Provider, sel.Model)); err != nil {
			if errors.Is(err, config.ErrSettingsLocked) || errors.Is(err, config.ErrWrongPassword) {
				return err
			}
			return fmt.Errorf("failed to unset context window in %s scope: %w", scope, err)
		}
		if remaining, rerr := store.ReadContextWindowsAtScope(scope); rerr == nil && len(remaining) == 0 {
			_ = store.RemoveConfigField(scope, "context_windows")
		}
		fmt.Fprintf(os.Stderr, "unset context window for %s/%s in %s scope (was %d)\n", sel.Provider, sel.Model, scope, value)
		return nil
	},
}

// NewContextUnsetCmd returns a fresh `rush models context unset` command.
func NewContextUnsetCmd() *cobra.Command {
	cmd := cmdkit.DeepFreshCmd(contextUnsetCmd)
	cmd.Flags().Bool("global", false, "Target the global config (default when neither --global nor --local is given)")
	cmd.Flags().Bool("local", false, "Target the workspace config (./.rush/rush.json)")
	cmd.MarkFlagsMutuallyExclusive("global", "local")
	return cmd
}

var contextRefreshCmd = &cobra.Command{
	Use:   "refresh [<model>]",
	Short: "Fetch a provider-reported context window and cache it",
	Long: `Ask the configured provider for its model roster, take a positive
context window reported there, and cache it as the discovered value. The
discovered value is stored separately from the context_windows override:
effective precedence is user override > discovered > catalog default.

Refresh requires network access and a configured provider key; cache-only
providers are refused without a request. When the provider does not report
a positive context window, nothing is invented and the command tells you to
set one explicitly with ` + "`rush models context set <model> <size>`" + `.

<model> accepts the same forms as ` + "`rush models use`" + `: an atom name,
a model id, or "provider/model".

--all-slots refreshes the current models configured for the four role slots
(smart, fast, worker, reviewer); unset slots are skipped.`,
	Example: `# Ask the provider for a model's actual context window
rush models context refresh glm5_turbo
rush models context refresh zai/glm-5-turbo

# Refresh every configured role model
rush models context refresh --all-slots

# Show the effective value and where it came from
rush models context show glm5_turbo`,
	Args: cobra.MaximumNArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		allSlots, _ := cmd.Flags().GetBool("all-slots")
		asJSON, _ := cmd.Flags().GetBool("json")
		if allSlots && len(args) > 0 {
			return fmt.Errorf("--all-slots cannot be combined with a model argument")
		}
		if !allSlots && len(args) == 0 {
			return fmt.Errorf("specify a model or use --all-slots")
		}
		store, _, _, err := cmdkit.InitCommandConfig(cmd)
		if err != nil {
			return err
		}
		cfg := store.Config()
		type refreshTarget struct {
			slot, provider, model string
		}
		var targets []refreshTarget
		if allSlots {
			for _, slot := range contextRoles {
				sel, ok := cfg.Models[slot]
				if !ok {
					continue
				}
				targets = append(targets, refreshTarget{slot: string(slot), provider: sel.Provider, model: sel.Model})
			}
			if len(targets) == 0 {
				return fmt.Errorf("no role models are configured; set one with `rush models use`")
			}
		} else {
			sel, _, err := resolveModelArg(cfg, args[0])
			if err != nil {
				return err
			}
			targets = []refreshTarget{{provider: sel.Provider, model: sel.Model}}
		}
		ctx := cmd.Context()
		if ctx == nil {
			ctx = context.Background()
		}
		type refreshGroup struct {
			pc     config.ProviderConfig
			models []catwalk.Model
			err    error
		}
		groups := map[string]*refreshGroup{}
		order := []string{}
		for _, target := range targets {
			if _, ok := groups[target.provider]; ok {
				continue
			}
			group := &refreshGroup{}
			pc, ok := cfg.Providers.Get(target.provider)
			if !ok {
				group.err = fmt.Errorf("provider %q is not configured", target.provider)
			} else {
				group.pc = pc
			}
			groups[target.provider] = group
			order = append(order, target.provider)
		}
		for _, providerID := range order {
			group := groups[providerID]
			if group.err != nil {
				continue
			}
			group.models, group.err = refreshProviderModelsForContext(ctx, cfg, store, providerID, group.pc)
		}
		var rows []contextWindowRow
		slotPayload := map[string]any{}
		var failures []string
		for _, target := range targets {
			group := groups[target.provider]
			if group.err != nil {
				failures = append(failures, fmt.Sprintf("%s/%s: %v", target.provider, target.model, group.err))
				continue
			}
			window := int64(0)
			found := false
			for _, model := range group.models {
				if model.ID == target.model {
					found = true
					window = model.ContextWindow
					break
				}
			}
			if !found || window <= 0 {
				failures = append(failures, fmt.Sprintf(
					"provider did not report a context window for %s/%s; set one with `rush models context set %s/%s <size>`",
					target.provider, target.model, target.provider, target.model))
				continue
			}
			entry, err := buildContextWindowEntry(store, target.provider, target.model, target.slot)
			if err != nil {
				return err
			}
			label := target.slot
			if label == "" {
				label = "model"
			}
			rows = append(rows, contextWindowRow{label: label, entry: &entry})
			if asJSON {
				slotPayload[label] = entry
			}
		}
		if asJSON && len(rows) > 0 {
			if allSlots {
				_ = json.NewEncoder(os.Stdout).Encode(map[string]any{"slots": slotPayload})
			} else {
				_ = json.NewEncoder(os.Stdout).Encode(map[string]any{"model": slotPayload["model"]})
			}
		} else if len(rows) > 0 {
			renderContextWindowTable(rows)
		}
		if len(failures) > 0 {
			message := strings.Join(failures, "; ")
			for _, failure := range failures {
				fmt.Fprintln(os.Stderr, "warning: "+failure)
			}
			return errors.New(message)
		}
		return nil
	},
}

// NewContextRefreshCmd returns a fresh `rush models context refresh` command.
func NewContextRefreshCmd() *cobra.Command {
	cmd := cmdkit.DeepFreshCmd(contextRefreshCmd)
	cmd.Flags().Bool("all-slots", false, "Refresh the models configured for the four role slots")
	cmd.Flags().Bool("json", false, "Emit a structured JSON object")
	return cmd
}

func refreshProviderModelsForContext(ctx context.Context, cfg *config.Config, store *config.ConfigStore, providerID string, pc config.ProviderConfig) ([]catwalk.Model, error) {
	resolver := store.Resolver()
	models, reason, err := config.FetchProviderModels(ctx, cfg, pc, providerID, resolver)
	if err != nil {
		return nil, err
	}
	if reason != "" {
		return nil, errors.New(reason)
	}
	key, keyErr := resolver.ResolveValue(pc.APIKey)
	endpoint, endpointErr := resolver.ResolveValue(pc.BaseURL)
	if keyErr != nil || endpointErr != nil || key == "" || strings.TrimSpace(endpoint) == "" {
		return nil, errors.New("provider credentials could not be resolved for cache write")
	}
	if err := config.PersistConfirmedModels(providerID, strings.TrimSpace(endpoint), key, models); err != nil {
		return nil, fmt.Errorf("persist discovered context window: %w", err)
	}
	return models, nil
}

func resolveModelArg(cfg *config.Config, arg string) (config.SelectedModel, bool, error) {
	resolve := func(modelPart string) (string, string, bool, error) {
		return app.ResolveConfiguredModel(cfg, modelPart)
	}
	return modelatoms.ParseAtomOrRaw(arg, resolve)
}

// parseContextWindowSize mirrors `rush run --max-tokens`: plain tokens or k/M.
func parseContextWindowSize(s string) (int64, error) {
	orig := strings.TrimSpace(s)
	if orig == "" {
		return 0, fmt.Errorf("invalid context window size %q", s)
	}
	s = orig
	multiplier := int64(1)
	switch {
	case strings.HasSuffix(s, "M") || strings.HasSuffix(s, "m"):
		multiplier = 1_000_000
		s = s[:len(s)-1]
	case strings.HasSuffix(s, "K") || strings.HasSuffix(s, "k"):
		multiplier = 1_000
		s = s[:len(s)-1]
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid context window size %q", orig)
	}
	const maxInt64 = int64(^uint64(0) >> 1)
	if n > maxInt64/multiplier || n < -maxInt64/multiplier {
		return 0, fmt.Errorf("context window size %q is too large", orig)
	}
	return n * multiplier, nil
}

type contextWindowEntry struct {
	Slot             string `json:"slot,omitempty"`
	Provider         string `json:"provider"`
	Model            string `json:"model"`
	ContextWindow    int64  `json:"context_window"`
	DefaultMaxTokens int64  `json:"default_max_tokens,omitempty"`
	Source           string `json:"source"`
	SourceDetail     string `json:"source_detail"`
	FetchedAt        string `json:"fetched_at,omitempty"`
	LocalCLI         bool   `json:"local_cli,omitempty"`
}

type contextWindowRow struct {
	label string
	entry *contextWindowEntry
	unset bool
}

func buildContextWindowEntry(store *config.ConfigStore, provider, modelID, slot string) (contextWindowEntry, error) {
	cfg := store.Config()
	defaultMaxTokens := int64(0)
	if model := cfg.GetModel(provider, modelID); model != nil {
		defaultMaxTokens = model.DefaultMaxTokens
	}
	resolved, source, fetchedAt, err := store.ResolveModelContextWindow(provider, modelID)
	if err != nil {
		return contextWindowEntry{}, err
	}
	fetched := ""
	if !fetchedAt.IsZero() {
		fetched = fetchedAt.UTC().Format(time.RFC3339)
	}
	return contextWindowEntry{
		Slot:             slot,
		Provider:         provider,
		Model:            modelID,
		ContextWindow:    resolved,
		DefaultMaxTokens: defaultMaxTokens,
		Source:           source,
		SourceDetail:     config.ContextWindowSourceDetail(source, modelID),
		FetchedAt:        fetched,
		LocalCLI:         source == config.ContextWindowSourceCLI,
	}, nil
}

func contextEntrySummary(entry *contextWindowEntry) string {
	if entry.ContextWindow <= 0 {
		return "unknown"
	}
	summary := fmt.Sprintf("%d tokens (%s)", entry.ContextWindow, entry.SourceDetail)
	if entry.FetchedAt != "" {
		summary += " fetched_at " + entry.FetchedAt
	}
	return summary
}

func renderContextWindowTable(rows []contextWindowRow) {
	single := len(rows) == 1 && rows[0].label == "model"
	for _, row := range rows {
		if row.entry == nil {
			continue
		}
		if single {
			fmt.Printf("%s/%s: %s\n", row.entry.Provider, row.entry.Model, contextEntrySummary(row.entry))
		} else {
			fmt.Printf("%s: %s/%s: %s\n", row.label, row.entry.Provider, row.entry.Model, contextEntrySummary(row.entry))
		}
	}
	var b strings.Builder
	tw := tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
	if single {
		fmt.Fprintln(tw, "PROVIDER\tMODEL\tCONTEXT WINDOW\tSOURCE")
	} else {
		fmt.Fprintln(tw, "ROLE\tPROVIDER\tMODEL\tCONTEXT WINDOW\tSOURCE")
	}
	for _, row := range rows {
		if row.unset || row.entry == nil {
			if single {
				fmt.Fprintln(tw, "\t\t\t(not set)")
			} else {
				fmt.Fprintf(tw, "%s\t(not set)\t\t\t\n", row.label)
			}
			continue
		}
		entry := row.entry
		window := "unknown"
		if entry.ContextWindow > 0 {
			window = fmt.Sprintf("%d (%s)", entry.ContextWindow, modelatoms.HumanCtx(entry.ContextWindow))
		}
		if single {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", entry.Provider, entry.Model, window, entry.SourceDetail)
		} else {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", row.label, entry.Provider, entry.Model, window, entry.SourceDetail)
		}
	}
	_ = tw.Flush()
	fmt.Print(b.String())
}
