// Fork patch: batch 11 — `rush models state` shows the effective smart/fast
// pair, the scope each came from, and a per-scope breakdown of what is written
// to disk. Replaces the implicit story (`models show` alone doesn't say WHERE
// each slot came from).
package modeluse

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"charm.land/lipgloss/v2"
	"charm.land/lipgloss/v2/table"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit/apimode"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/admin/reports"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	modelatoms "github.com/PHPCraftdream/rush/internal/serve/cmd/modelctl/models/atoms"
	"github.com/spf13/cobra"
)

var modelsStateCmd = &cobra.Command{
	Use:     "state",
	Args:    cobra.NoArgs,
	Aliases: []string{"show"}, // backwards-compat: `rush models show` used to exist.
	Short:   "Show what's currently effective and from which scope",
	Long: `Print three things:
  1. EFFECTIVE — a table of the (smart, fast, worker, reviewer) values that
     ` + "`rush run --role smart/fast/worker/reviewer`" + ` will actually use, and
     which scope each came from. worker and reviewer are optional; when unset
     in both scopes they print "(not set in any scope)".
  2. SCOPES — a table of what each scope (global, local) says about each
     slot, with an "effective" / "overridden by local" / "not set" STATUS.
     Custom roles set with ` + "`rush roles set`" + ` appear here too, per scope.
  3. The atom name (ATOM column) when the effective model matches a known atom.
  4. For a slot with no explicit effort, the known unset-default (e.g.
     "unset -> thinking on, high" for Z.AI) — silent when undocumented.
  5. RESTORE — copy-pasteable ` + "`rush models use --<role> <spec>`" + ` commands
     that re-create this state: one per slot explicitly set in a scope
     (global before local), nothing for unset slots, followed by one
     ` + "`rush roles set <name> <spec>`" + ` per custom role, restrictions
     preserved via --tools.

Set worker/reviewer with ` + "`rush models use <smart> <fast> --worker <m> --reviewer <m>`" + `
and clear them with ` + "`rush models unset worker`" + ` / ` + "`rush models unset reviewer`" + `.
Custom roles are managed with ` + "`rush roles set/list/show/remove`" + ` and selected with
` + "`rush run --role <exact name>`" + `; every configured custom role is shown here.

` + "`--json`" + ` emits a structured object for orchestrators.`,
	Example: `
# Plain text: effective pair + scope breakdown.
rush models state

# Machine-readable for orchestrators (jq-friendly):
rush models state --json | jq '.effective'

# After changing the workspace override, see what's now effective:
rush models use --local opus-high glm5_turbo && rush models state

# Backwards-compat alias of the same command:
rush models show
  `,
	RunE: func(cmd *cobra.Command, args []string) error {
		asJSON, _ := cmd.Flags().GetBool("json")
		a, err := cmdkit.SetupAppLite(cmd)
		if err != nil {
			return err
		}
		defer a.Shutdown()

		cfg := a.Config()
		store := a.Store()
		apiStore := apimode.NewStore(filepath.Dir(config.GlobalConfigData()))

		integrityErr := store.ModelsIntegrity()
		if integrityErr != nil {
			modelatoms.WarnModelsEditedDirectly()
		}

		globalAll, gerr := store.ReadAllModelsAtScope(config.ScopeGlobal)
		if gerr != nil {
			return fmt.Errorf("read global scope: %w", gerr)
		}
		localAll, lerr := store.ReadAllModelsAtScope(config.ScopeWorkspace)
		if lerr != nil {
			return fmt.Errorf("read local scope: %w", lerr)
		}
		restore := restoreCommands(globalAll, localAll)
		globalRoles, localRoles, rolesErr := reports.ScopedCustomRoles(store)
		if rolesErr != nil {
			return fmt.Errorf("read custom roles: %w", rolesErr)
		}
		restore = append(restore, customRoleRestoreCommands(globalRoles, localRoles)...)
		effectiveRoleViews, viewsErr := reports.EffectiveCustomRoleViews(store)
		if viewsErr != nil {
			return fmt.Errorf("read custom roles: %w", viewsErr)
		}

		globalSmart, globalFast := globalAll[config.SelectedModelTypeSmart], globalAll[config.SelectedModelTypeFast]
		localSmart, localFast := localAll[config.SelectedModelTypeSmart], localAll[config.SelectedModelTypeFast]
		globalWorker, globalReviewer := globalAll[config.SelectedModelTypeWorker], globalAll[config.SelectedModelTypeReviewer]
		localWorker, localReviewer := localAll[config.SelectedModelTypeWorker], localAll[config.SelectedModelTypeReviewer]

		effSmart, hasSmart := cfg.Models[config.SelectedModelTypeSmart]
		effFast, hasFast := cfg.Models[config.SelectedModelTypeFast]
		effWorker, hasWorker := cfg.Models[config.SelectedModelTypeWorker]
		effReviewer, hasReviewer := cfg.Models[config.SelectedModelTypeReviewer]

		smartScope := whichScope(localSmart, globalSmart)
		fastScope := whichScope(localFast, globalFast)
		workerScope := whichScope(localWorker, globalWorker)
		reviewerScope := whichScope(localReviewer, globalReviewer)

		if asJSON {
			effective := map[string]any{}
			for _, item := range []struct {
				name string
				has  bool
				m    config.SelectedModel
			}{
				{"smart", hasSmart, effSmart},
				{"fast", hasFast, effFast},
				{"worker", hasWorker, effWorker},
				{"reviewer", hasReviewer, effReviewer},
			} {
				modelJSON, jsonErr := stateEffectiveModelPayload(store, item.has, item.m)
				if jsonErr != nil {
					return jsonErr
				}
				if item.has {
					api, source := effectiveModelAPI(apiStore, store, cfg, item.m)
					if source == "seed" || source == "learned" {
						modelJSON = stateEffectiveModelWithAPI{Model: modelJSON, API: api, APISource: source}
					}
				}
				effective[item.name] = modelJSON
			}
			effective["smart_scope"] = smartScope
			effective["fast_scope"] = fastScope
			effective["worker_scope"] = workerScope
			effective["reviewer_scope"] = reviewerScope
			effective["smart_effort_default"] = nilOrEffortDefault(hasSmart, effSmart)
			effective["fast_effort_default"] = nilOrEffortDefault(hasFast, effFast)
			effective["worker_effort_default"] = nilOrEffortDefault(hasWorker, effWorker)
			effective["reviewer_effort_default"] = nilOrEffortDefault(hasReviewer, effReviewer)
			effective["smart_effort_stale"] = nilOrStaleEffort(hasSmart, effSmart)
			effective["fast_effort_stale"] = nilOrStaleEffort(hasFast, effFast)
			effective["worker_effort_stale"] = nilOrStaleEffort(hasWorker, effWorker)
			effective["reviewer_effort_stale"] = nilOrStaleEffort(hasReviewer, effReviewer)
			payload := map[string]any{
				"effective": effective,
				"global": map[string]any{
					"smart":    globalSmart,
					"fast":     globalFast,
					"worker":   globalWorker,
					"reviewer": globalReviewer,
				},
				"local": map[string]any{
					"smart":    localSmart,
					"fast":     localFast,
					"worker":   localWorker,
					"reviewer": localReviewer,
				},
				"restore_commands": restore,
			}
			rolesPayload, rolesJSONErr := rolesJSONPayload(store)
			if rolesJSONErr != nil {
				return fmt.Errorf("read custom roles: %w", rolesJSONErr)
			}
			payload["roles"] = rolesPayload
			if integrityErr != nil {
				payload["edited_directly"] = true
			}
			return json.NewEncoder(os.Stdout).Encode(payload)
		}

		fmt.Println("EFFECTIVE")
		tw := newStateTable("ROLE", "PROVIDER", "MODEL", "EFFORT", "TIER", "SCOPE", "ATOM", "NOTE")
		printEffectiveRow(tw, "smart", hasSmart, effSmart, textScope(smartScope, hasSmart))
		printEffectiveRow(tw, "fast", hasFast, effFast, textScope(fastScope, hasFast))
		printEffectiveRow(tw, "worker", hasWorker, effWorker, textScope(workerScope, hasWorker))
		printEffectiveRow(tw, "reviewer", hasReviewer, effReviewer, textScope(reviewerScope, hasReviewer))
		appendEffectiveCustomRoleRows(tw, effectiveRoleViews)
		tw.flush()
		printEffectiveContextLine(store, "smart", hasSmart, effSmart)
		printEffectiveContextLine(store, "fast", hasFast, effFast)
		printEffectiveContextLine(store, "worker", hasWorker, effWorker)
		printEffectiveContextLine(store, "reviewer", hasReviewer, effReviewer)
		printEffectiveAPI(apiStore, store, cfg, "smart", hasSmart, effSmart)
		printEffectiveAPI(apiStore, store, cfg, "fast", hasFast, effFast)
		printEffectiveAPI(apiStore, store, cfg, "worker", hasWorker, effWorker)
		printEffectiveAPI(apiStore, store, cfg, "reviewer", hasReviewer, effReviewer)
		for _, view := range effectiveRoleViews {
			printEffectiveContextLine(store, view.Name, true, view.Role.SelectedModel)
		}
		fmt.Println()
		fmt.Println("SCOPES")
		tw = newStateTable("SCOPE", "ROLE", "PROVIDER", "MODEL", "EFFORT", "TIER", "STATUS", "NOTE")
		printScopeRow(tw, "global", "smart", globalSmart, localSmart)
		printScopeRow(tw, "global", "fast", globalFast, localFast)
		printScopeRow(tw, "global", "worker", globalWorker, localWorker)
		printScopeRow(tw, "global", "reviewer", globalReviewer, localReviewer)
		appendScopeCustomRoleRows(tw, "global", globalRoles, localRoles)
		printScopeRow(tw, "local", "smart", localSmart, globalSmart)
		printScopeRow(tw, "local", "fast", localFast, globalFast)
		printScopeRow(tw, "local", "worker", localWorker, globalWorker)
		printScopeRow(tw, "local", "reviewer", localReviewer, globalReviewer)
		appendScopeCustomRoleRows(tw, "local", localRoles, globalRoles)
		tw.flush()
		fmt.Println()
		fmt.Println("RESTORE (run these to re-create this state)")
		if len(restore) == 0 {
			fmt.Println("  (nothing is set explicitly)")
			return nil
		}
		for _, c := range restore {
			fmt.Println("  " + c)
		}
		return nil
	},
}

// NewStateCmd returns a fresh command.
func NewStateCmd() *cobra.Command {
	cmd := cmdkit.DeepFreshCmd(modelsStateCmd)
	cmd.Flags().Bool("json", false, "Emit a structured JSON object")

	return cmd
}

func whichScope(local, global *config.SelectedModel) string {
	if local != nil {
		return "local"
	}
	if global != nil {
		return "global"
	}
	return ""
}

// textScope labels a role no scope sets but that still resolves (built-in
// default) as "default" in the text table; --json keeps the empty scope.
func textScope(scope string, has bool) string {
	if scope == "" && has {
		return "default"
	}
	return scope
}

type stateEffectiveModelJSON struct {
	config.SelectedModel
	ContextWindow int64  `json:"context_window"`
	ContextSource string `json:"context_source"`
}

type stateEffectiveModelWithAPI struct {
	Model     any         `json:"-"`
	API       apimode.API `json:"api"`
	APISource string      `json:"api_source"`
}

func (m stateEffectiveModelWithAPI) MarshalJSON() ([]byte, error) {
	base, err := json.Marshal(m.Model)
	if err != nil {
		return nil, err
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(base, &object); err != nil {
		return nil, err
	}
	api, err := json.Marshal(m.API)
	if err != nil {
		return nil, err
	}
	apiSource, err := json.Marshal(m.APISource)
	if err != nil {
		return nil, err
	}
	object["api"] = api
	object["api_source"] = apiSource
	return json.Marshal(object)
}

func effectiveModelAPI(apiStore *apimode.Store, configStore *config.ConfigStore, cfg *config.Config, m config.SelectedModel) (apimode.API, string) {
	provider, _ := cfg.Providers.Get(m.Provider)
	baseURL := provider.BaseURL
	if configStore != nil {
		if expanded, err := configStore.Resolve(provider.BaseURL); err == nil {
			baseURL = expanded
		}
	}
	return modelkit.ResolveModelAPI(apiStore, m.Provider, baseURL, m.Model)
}

func printEffectiveAPI(apiStore *apimode.Store, configStore *config.ConfigStore, cfg *config.Config, role string, has bool, m config.SelectedModel) {
	if !has {
		return
	}
	api, source := effectiveModelAPI(apiStore, configStore, cfg, m)
	if source == "seed" || source == "learned" {
		fmt.Printf("%s: api: %s (%s)\n", role, api, source)
	}
}

func stateEffectiveModelPayload(store *config.ConfigStore, has bool, m config.SelectedModel) (any, error) {
	if !has {
		return nil, nil
	}
	window, source, _, err := store.ResolveModelContextWindow(m.Provider, m.Model)
	if err != nil {
		return nil, err
	}
	return stateEffectiveModelJSON{SelectedModel: m, ContextWindow: window, ContextSource: source}, nil
}

func printEffectiveContextLine(store *config.ConfigStore, role string, has bool, m config.SelectedModel) {
	line := "context: unknown"
	if has {
		window, source, _, err := store.ResolveModelContextWindow(m.Provider, m.Model)
		if err == nil && window > 0 {
			line = fmt.Sprintf("context: %d tokens (%s)", window, config.ContextWindowSourceDetail(source, m.Model))
		}
	}
	fmt.Printf("%s: %s\n", role, line)
}

// nilOrEffortDefault is the JSON counterpart of effortEffectiveNote: null
// when the slot is unset, when the slot's effort is explicitly set (nothing
// to report — the model's own reasoning_effort field already says so), or
// when the provider's unset-default behavior isn't documented. Otherwise the
// same short fact effortEffectiveNote renders in text (without the
// parens/leading space, since JSON consumers don't need the human framing).
func nilOrEffortDefault(has bool, m config.SelectedModel) any {
	if !has || m.ReasoningEffort != "" {
		return nil
	}
	if note := modelatoms.UnsetEffortNote(m.Provider); note != "" {
		return note
	}
	return nil
}

// nilOrStaleEffort is the JSON counterpart of staleEffortNote: null when the
// slot is unset or its effort is still valid, otherwise the levels that ARE
// valid, so an orchestrator can detect and repair a stale config without
// re-deriving the atom's vocabulary itself.
func nilOrStaleEffort(has bool, m config.SelectedModel) any {
	if !has || staleEffortNote(m) == "" {
		return nil
	}
	a, _ := modelatoms.LookupAtom(modelatoms.LookupAtomForModel(m))
	return a.Levels()
}

// tableDash marks an empty table cell.
const tableDash = "—"

// stateTable collects rows and renders them as a bordered table, in the
// same rounded style as `rush projects`.
type stateTable struct {
	headers []string
	rows    [][]string
}

func newStateTable(headers ...string) *stateTable {
	return &stateTable{headers: headers}
}

func (t *stateTable) row(cells ...string) { t.rows = append(t.rows, cells) }

func (t *stateTable) flush() {
	tbl := table.New().
		Border(lipgloss.RoundedBorder()).
		Headers(t.headers...).
		Rows(t.rows...).
		StyleFunc(func(row, col int) lipgloss.Style {
			return lipgloss.NewStyle().Padding(0, 1)
		})
	fmt.Println(tbl.String())
}

func cellOr(v string) string {
	if v == "" {
		return tableDash
	}
	return v
}

// atomCell is the ATOM column value for a slot: the "<atom>-<effort>" form
// only when that exact string would still be accepted by `rush models use`
// (see printEffectiveRow), else the bare atom key, else "".
func atomCell(m config.SelectedModel) string {
	k := modelatoms.LookupAtomForModel(m)
	if k == "" {
		return ""
	}
	if m.ReasoningEffort != "" && m.ServiceTier == "" && staleEffortNote(m) == "" {
		return k + "-" + m.ReasoningEffort
	}
	return k
}

// printEffectiveRow writes one EFFECTIVE table row: role, provider, model,
// effort, source scope, matching atom and the effort note.
func printEffectiveRow(tw *stateTable, role string, has bool, m config.SelectedModel, scope string) {
	if !has {
		tw.row(role, tableDash, tableDash, tableDash, tableDash, tableDash, tableDash, "not set in any scope")
		return
	}
	atom := atomCell(m)
	if scope == "" {
		scope = "unknown"
	}
	tw.row(role, m.Provider, m.Model, cellOr(m.ReasoningEffort), cellOr(m.ServiceTier), scope, cellOr(atom), effortNoteText(m))
}

// effortNoteText is effortEffectiveNote without its inline framing, for the
// NOTE table column.
func effortNoteText(m config.SelectedModel) string {
	note := strings.TrimSpace(effortEffectiveNote(m))
	return strings.TrimSuffix(strings.TrimPrefix(note, "("), ")")
}

// effortEffectiveNote returns a terse parenthetical (with a leading space,
// or "" when there's nothing to add) for a slot's effort state: the STALE
// note (see staleEffortNote) when an explicit effort no longer matches its
// atom's declared levels, nothing when an explicit effort is still valid
// (effortSuffix above already shows that value), and the documented
// unset-default fact — reusing unsetEffortNote from models_efforts.go so
// this can never drift from `rush models efforts`'s prose or
// coordinator_providers.go's actual switch — when the effort is unset and
// that provider's default is known. Silent ("") for unset effort on a
// provider whose default isn't documented; never guesses.
func effortEffectiveNote(m config.SelectedModel) string {
	if m.ReasoningEffort != "" {
		return staleEffortNote(m)
	}
	if note := modelatoms.UnsetEffortNote(m.Provider); note != "" {
		return "  (" + note + ")"
	}
	return ""
}

// staleEffortNote flags a stored effort that is no longer one of its atom's
// declared levels — a config written before that atom's level vocabulary
// changed (e.g. GLM-5.3/5.3-Flash dropped off/on for low/high/max once Z.AI
// stopped allowing reasoning to be disabled; see zai53ReasoningLevels in
// models_atoms.go). Such a value still reaches the provider — the wire
// mapping in coordinator_providers.go folds an unrecognized effort onto a
// sane default rather than failing — but `rush models use <atom>-<effort>`
// would now reject it, so printing it as a live atom suffix would be a lie.
// Returns "" when the effort is valid, unset, or the model isn't a known
// atom (efforts on non-atom models stay deliberately unvalidated).
//
// Deliberately checks the atom's static ReasoningLevels directly rather than
// calling validateEffortForModel: that helper also serves Claude/local-cli
// atoms, whose Levels() shells out to `claude --help` (internal/cmd/
// models_effort.go). `rush models state` is a read-only status command that
// must stay fast and work with no `claude` binary installed — it must never
// spawn a subprocess as a side effect of rendering a line, and a CLI-detected
// vocabulary is machine-state-dependent anyway (not the kind of durable
// "declaration changed" fact this note exists to report).
func staleEffortNote(m config.SelectedModel) string {
	if m.ReasoningEffort == "" {
		return ""
	}
	key := modelatoms.LookupAtomForModel(m)
	if key == "" {
		return ""
	}
	a, _ := modelatoms.LookupAtom(key)
	if a.HasCLIEffortSource() {
		return ""
	}
	levels := a.ReasoningLevels
	if levels == nil {
		return ""
	}
	for _, l := range levels {
		if l == m.ReasoningEffort {
			return ""
		}
	}
	return fmt.Sprintf("  (STALE: %q is no longer valid here — valid: %s; re-set with `rush models use`)",
		m.ReasoningEffort, strings.Join(levels, "|"))
}

// printScopeRow writes one SCOPES table row. other is the same role in the
// other scope: a global value with a local one beside it is overridden.
func printScopeRow(tw *stateTable, scopeName, role string, value, other *config.SelectedModel) {
	if value == nil {
		tw.row(scopeName, role, tableDash, tableDash, tableDash, tableDash, "not set", "")
		return
	}
	status := "effective"
	if scopeName == "global" && other != nil {
		status = "overridden by local"
	}
	tw.row(scopeName, role, value.Provider, value.Model, cellOr(value.ReasoningEffort), cellOr(value.ServiceTier), status, effortNoteText(*value))
}
