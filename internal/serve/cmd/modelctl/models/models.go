package models

import (
	"fmt"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"

	"charm.land/catwalk/pkg/catwalk"
	"charm.land/lipgloss/v2/tree"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/config/providers/discover"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	modelctx "github.com/PHPCraftdream/rush/internal/serve/cmd/modelctl/models/ctx"
	modelopts "github.com/PHPCraftdream/rush/internal/serve/cmd/modelctl/models/opts"
	modeluse "github.com/PHPCraftdream/rush/internal/serve/cmd/modelctl/models/use"
	"github.com/mattn/go-isatty"
	"github.com/spf13/cobra"
)

var modelsCmd = &cobra.Command{
	Use:   "models",
	Short: "List models, and select or inspect the smart/fast/worker/reviewer slots",
	Long: `List all available models from known providers. Shows provider name and model IDs. Unconfigured providers are marked with (not configured).

Rush resolves models through four named slots (` + "`config.SelectedModelType`" + `):

  smart     the strong default slot; the top-level agent runs on it.
  fast      the cheap slot for trivial work.
  worker    optional. A cheap slot for delegated hands-on sub-task work. Never
            auto-selected as a top-level model. When configured and the run
            uses --role smart, sub-agents spawned by the agent tool run on it.
  reviewer  optional. The strongest slot, for explicit review invocations.
            Never auto-selected anywhere — reachable only via --role reviewer.

worker and reviewer are both optional: with neither configured, everything
behaves exactly as if only smart/fast existed. See ` + "`rush models use --help`" + `
to set any slot — including worker/reviewer via the ` + "`--worker`" + `/` + "`--reviewer`" + `
flags, with effort settable in that same call — and ` + "`rush models state --help`" + `
to see what's effective. ` + "`rush models unset --help`" + ` clears slots, worker/reviewer
included.

Any slot can pin a reasoning-effort level (low/medium/high/xhigh/max, though
what a level actually does — and whether it does anything at all — is
provider-specific). See ` + "`rush models efforts --help`" + ` for the two syntaxes
that set it, the per-provider semantics (e.g. Z.AI collapses low/medium/high
into one wire value), and per-model command examples.

A model's context window can be overridden independently of its catalog
metadata: ` + "`rush models context set <model> <size>`" + ` persists an
override (global by default, ` + "`--local`" + ` for the project),
` + "`rush models context show [<model>]`" + ` reports the effective window and its
source for one model or the four role slots, and
` + "`rush models context unset <model>`" + ` removes it. ` + "`rush models context refresh <model>`" + `
or ` + "`--all-slots`" + ` asks the configured provider for its reported window and
caches it separately from overrides (effective precedence: user override >
discovered > catalog default). ` + "`rush models state`" + ` reports each role's
effective context window and source. Local CLI models (claude, codex,
gemini, qwen) always use the window decided by that CLI.

Superseded model families are hidden from this list and the WebUI picker:
openai-codex shows gpt-6 and newer (gpt-5.x, o3 and codex-mini are hidden),
and glm models below 5.3 are hidden for every provider (glm-5.3 and newer
are shown). Unknown or unparseable model ids are never hidden, and a model
explicitly configured in rush.json keeps working even while hidden.

Authenticated model catalogs are cached globally for seven days. Run
` + "`rush models cache clear [openai-codex|stepfun|zai|all]`" + ` to clear them
and restart the WebUI to refresh a running server's in-memory list.`,
	Example: `# List all available models
rush models

# Search models
rush models gpt5

# Override a model's context window globally (or --local for this project)
rush models context set glm5_turbo 200k
rush models context show glm5_turbo
rush models context unset glm5_turbo
rush models context refresh glm5_turbo`,
	Args: cobra.ArbitraryArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		cfg, _, _, err := cmdkit.InitCommandConfig(cmd)
		if err != nil {
			return err
		}

		term := strings.ToLower(strings.Join(args, " "))
		entries := collectListModelEntries(cfg.Config(), cfg.KnownProviders(), term)

		var providerIDs []string
		for id := range entries {
			providerIDs = append(providerIDs, id)
		}
		sort.Strings(providerIDs)

		if len(providerIDs) == 0 && len(args) == 0 {
			return fmt.Errorf("no providers found")
		}
		if len(providerIDs) == 0 {
			return fmt.Errorf("no providers found matching %q", term)
		}

		if !isatty.IsTerminal(os.Stdout.Fd()) {
			for _, providerID := range providerIDs {
				entry := entries[providerID]
				for _, modelID := range entry.models {
					fmt.Println(providerID + "/" + modelID)
				}
			}
			return nil
		}

		t := tree.New()
		for _, providerID := range providerIDs {
			entry := entries[providerID]
			label := providerID
			if !entry.configured {
				label += " (not configured)"
			}
			providerNode := tree.Root(label)
			for _, modelID := range entry.models {
				providerNode.Child(modelID)
			}
			t.Child(providerNode)
		}

		cmd.Println(t)
		return nil
	},
}

// NewModelsCmd returns a fresh command tree and flag sets on every call.
func NewModelsCmd() *cobra.Command {
	modelsTemplateMu.Lock()
	defer modelsTemplateMu.Unlock()
	modelsTemplateInit()

	cmd := modelsFreshCopy(modelsCmd)
	for _, child := range modelsCmd.Commands() {
		cmd.AddCommand(cmdkit.DeepFreshCmd(child))
	}
	return cmd
}

var modelsTemplateReady bool

// modelsTemplateInit primes the package template once with modelsTemplateMu held.
func modelsTemplateInit() {
	if modelsTemplateReady {
		return
	}

	modelsCmd.AddCommand(modeluse.NewBumpCmd())
	modelsCmd.AddCommand(modeluse.NewCacheCmd())
	modelsCmd.AddCommand(modelctx.NewContextCmd())
	modelsCmd.AddCommand(modelopts.NewEffortsCmd())
	modelsCmd.AddCommand(modelopts.NewListCmd())
	modelsCmd.AddCommand(modelopts.NewPresetCmd())
	modelsCmd.AddCommand(modelopts.NewSetCmd())
	modelsCmd.AddCommand(modeluse.NewStateCmd())
	modelsCmd.AddCommand(modelopts.NewUnsetCmd())
	modelsCmd.AddCommand(modeluse.NewUseCmd())
	modelsTemplateReady = true
}

var modelsTemplateMu sync.Mutex

func modelsFreshCopy(t *cobra.Command) *cobra.Command {
	return &cobra.Command{
		Use:                t.Use,
		Short:              t.Short,
		Long:               t.Long,
		Example:            t.Example,
		Args:               t.Args,
		RunE:               t.RunE,
		Run:                t.Run,
		ValidArgs:          append([]string(nil), t.ValidArgs...),
		Aliases:            append([]string(nil), t.Aliases...),
		Hidden:             t.Hidden,
		DisableFlagParsing: t.DisableFlagParsing,
	}
}

// modelsProviderEntry is one provider's row in the `rush models` output.
type modelsProviderEntry struct {
	name       string
	models     []string
	configured bool
}

// collectListModelEntries builds the provider-to-model-ids listing for
// `rush models`: configured providers first, then catwalk-known ones, with
// the superseded model families (discover.ModelVisible) hidden from both.
func collectListModelEntries(cfg *config.Config, knownProviders []catwalk.Provider, term string) map[string]*modelsProviderEntry {
	entries := make(map[string]*modelsProviderEntry)

	// Add configured providers first.
	for providerID, provider := range cfg.Providers.Seq2() {
		if provider.Disable {
			continue
		}
		entry := &modelsProviderEntry{
			name:       provider.Name,
			configured: true,
		}
		for _, model := range provider.Models {
			if !discover.ModelVisible(providerID, model.ID) {
				continue
			}
			if term != "" {
				matched := false
				for _, s := range []string{provider.ID, provider.Name, model.ID, model.Name} {
					if strings.Contains(strings.ToLower(s), term) {
						matched = true
						break
					}
				}
				if !matched {
					continue
				}
			}
			entry.models = append(entry.models, model.ID)
		}
		if len(entry.models) > 0 {
			slices.Sort(entry.models)
			entries[providerID] = entry
		}
	}

	// Add known but unconfigured providers from catwalk.
	for _, kp := range knownProviders {
		providerID := string(kp.ID)
		if _, exists := entries[providerID]; exists {
			continue
		}
		entry := &modelsProviderEntry{
			name:       kp.Name,
			configured: false,
		}
		for _, model := range kp.Models {
			if !discover.ModelVisible(providerID, model.ID) {
				continue
			}
			if term != "" {
				matched := false
				for _, s := range []string{providerID, kp.Name, model.ID, model.Name} {
					if strings.Contains(strings.ToLower(s), term) {
						matched = true
						break
					}
				}
				if !matched {
					continue
				}
			}
			entry.models = append(entry.models, model.ID)
		}
		if len(entry.models) > 0 {
			slices.Sort(entry.models)
			entries[providerID] = entry
		}
	}

	return entries
}
