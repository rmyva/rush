package reports

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"

	"github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	modelatoms "github.com/PHPCraftdream/rush/internal/serve/cmd/modelctl/models/atoms"
	"github.com/spf13/cobra"
)

// CustomRoleView is one row of `rush roles list`: the role name, the scope
// its effective definition comes from, and the definition itself. Exported
// so `rush models state` can reuse the exact same reader and precedence
// resolution instead of reimplementing scope merging.
type CustomRoleView struct {
	Name   string            `json:"name"`
	Source string            `json:"source"`
	Role   config.CustomRole `json:"role"`
}

// customRoleView is the original unexported name, kept as an alias for
// existing callers/references in this package's tests.
type customRoleView = CustomRoleView

// EffectiveCustomRoleViews resolves the effective merged custom-role set
// (workspace over global) plus, for every role, whether its effective
// definition comes from local, global, or was inherited — the same reader
// and precedence `rush roles list`/`rush roles show` use, so `rush models
// state` never grows a second, drifting copy of scope precedence. Views are
// sorted by role name.
func EffectiveCustomRoleViews(store *config.ConfigStore) ([]CustomRoleView, error) {
	global, local, err := ScopedCustomRoles(store)
	if err != nil {
		return nil, err
	}
	roles := store.Config().Roles
	views := make([]CustomRoleView, 0, len(roles))
	for name, role := range roles {
		source := "inherited"
		switch {
		case local[name].Model != "" && reflect.DeepEqual(local[name], role):
			source = "local"
		case global[name].Model != "" && reflect.DeepEqual(global[name], role):
			source = "global"
		}
		views = append(views, CustomRoleView{Name: name, Source: source, Role: role})
	}
	slices.SortFunc(views, func(a, b CustomRoleView) int {
		if a.Name < b.Name {
			return -1
		}
		if a.Name > b.Name {
			return 1
		}
		return 0
	})
	return views, nil
}

// customRoleViewsAtScope builds views for one explicit scope's definitions;
// the source is always that scope.
func customRoleViewsAtScope(store *config.ConfigStore, scope config.Scope) ([]CustomRoleView, error) {
	roles, err := store.CustomRolesForScope(scope)
	if err != nil {
		return nil, err
	}
	views := make([]CustomRoleView, 0, len(roles))
	for name, role := range roles {
		views = append(views, CustomRoleView{Name: name, Source: scope.String(), Role: role})
	}
	sortCustomRoleViews(views)
	return views, nil
}

// filterCustomRoleViews keeps only the named role.
func filterCustomRoleViews(views []CustomRoleView, name string) []CustomRoleView {
	filtered := make([]CustomRoleView, 0, 1)
	for _, view := range views {
		if view.Name == name {
			filtered = append(filtered, view)
		}
	}
	return filtered
}

func sortCustomRoleViews(views []CustomRoleView) {
	slices.SortFunc(views, func(a, b CustomRoleView) int {
		if a.Name < b.Name {
			return -1
		}
		if a.Name > b.Name {
			return 1
		}
		return 0
	})
}

// ScopedCustomRoles returns the custom roles defined at each scope; the
// local map is empty when no workspace config exists (same guard `rush
// roles list` applies).
func ScopedCustomRoles(store *config.ConfigStore) (global, local map[string]config.CustomRole, err error) {
	local = map[string]config.CustomRole{}
	global, err = store.CustomRolesForScope(config.ScopeGlobal)
	if err != nil {
		return nil, nil, err
	}
	if store.HasWorkspaceConfig() {
		local, err = store.CustomRolesForScope(config.ScopeWorkspace)
		if err != nil {
			return nil, nil, err
		}
	}
	return global, local, nil
}

func newRolesCmd() *cobra.Command {
	command := &cobra.Command{
		Use: "roles", Short: "Manage custom model roles and optional tool restrictions", Args: cobra.NoArgs,
		Long: "Create, inspect, and remove named custom roles. A custom role maps a name to a model\n" +
			"(atom or provider/model[@effort], set with `rush roles set`) and an optional tool-pattern\n" +
			"restriction. Select a custom role for a run with `--role <exact name>` (see `rush run --help`).\n\n" +
			"Commands: set, list, show, remove. Scope is global by default; --scope global|local, --global\n" +
			"or --local choose which configuration a subcommand reads or writes.",
	}
	command.PersistentFlags().String("scope", "", "Configuration scope: global or local")
	command.PersistentFlags().Bool("global", false, "Use the global configuration")
	command.PersistentFlags().Bool("local", false, "Use the local configuration")
	command.PersistentFlags().Bool("json", false, "Print machine-readable JSON")
	command.AddCommand(
		&cobra.Command{
			Use: "list", Short: "List custom roles and their effective source", Args: cobra.NoArgs, RunE: runCustomRolesRead,
			Long: "Print the configured custom roles with their model, tools restriction, and where each is\ndefined (local, global, or inherited). By default the effective merged set is printed;\nwith --scope, --global or --local only that scope's definitions are shown.",
		},
		&cobra.Command{
			Use: "show <name>", Short: "Show a custom role", Args: cobra.ExactArgs(1), RunE: runCustomRolesRead,
			// Only `show` may fail on a missing name; silencing here keeps the
			// error path of every other roles command untouched while the failed
			// show still returns its error and prints no flag usage dump.
			SilenceUsage: true, SilenceErrors: true,
			Long: "Print one custom role by exact name — its model, tools restriction and effective scope.\nFails when the role is not configured.",
		},
		&cobra.Command{
			Use: "remove <name>", Short: "Remove a scoped role definition; lower scopes may become effective", Args: cobra.ExactArgs(1), RunE: runCustomRoleRemove,
			Long: "Delete the custom role definition at the chosen scope. If the same name is also defined at a\nlower scope, that lower definition becomes effective again.",
		},
	)
	set := &cobra.Command{
		Use: "set <name> <provider/model[@effort]>", Short: "Create or update a custom role", Args: cobra.ExactArgs(2), RunE: runCustomRoleSet,
		Long: "Create or update a role using the model atom or provider/model@effort syntax.\n" +
			"Omitting --tools preserves an existing scoped tools list; a new definition has no extra restriction.\n" +
			"Use --tools '[]' for no tools or --inherit-tools to remove the restriction explicitly.\n" +
			"Only * and ? are wildcard characters; permissions and ancestor restrictions still apply.",
	}
	set.Flags().String("tools", "", "Allowed tool-name patterns as a JSON array; [] denies all tools")
	set.Flags().Bool("inherit-tools", false, "Remove this role's tools field")
	set.MarkFlagsMutuallyExclusive("tools", "inherit-tools")
	command.AddCommand(set)
	return command
}

func customRoleCommandScope(cmd *cobra.Command) (config.Scope, error) {
	explicit, _ := cmd.Flags().GetString("scope")
	if cmd.Flags().Changed("scope") {
		if cmd.Flags().Changed("global") || cmd.Flags().Changed("local") {
			return config.ScopeGlobal, fmt.Errorf("--scope cannot be combined with --global or --local")
		}
		switch explicit {
		case "global":
			return config.ScopeGlobal, nil
		case "local", "workspace":
			return config.ScopeWorkspace, nil
		default:
			return config.ScopeGlobal, fmt.Errorf("invalid role scope %q: use global or local", explicit)
		}
	}
	return cmdkit.ScopeFromFlags(cmd, config.ScopeGlobal)
}

func customRoleToolsInput(cmd *cobra.Command) (*[]string, error) {
	if !cmd.Flags().Changed("tools") {
		return nil, nil
	}
	raw, _ := cmd.Flags().GetString("tools")
	var patterns []string
	if err := json.Unmarshal([]byte(raw), &patterns); err != nil {
		return nil, fmt.Errorf("--tools requires a JSON array: %w", err)
	}
	if patterns == nil {
		return nil, fmt.Errorf("--tools requires an array, not null")
	}
	return &patterns, nil
}

func runCustomRoleSet(cmd *cobra.Command, args []string) error {
	scope, err := customRoleCommandScope(cmd)
	if err != nil {
		return err
	}
	if err := config.ValidateCustomRoleName(args[0]); err != nil {
		return err
	}
	patterns, err := customRoleToolsInput(cmd)
	if err != nil {
		return err
	}
	store, _, _, err := cmdkit.InitCommandConfig(cmd)
	if err != nil {
		return err
	}
	cfg, _ := store.Snapshot()
	selected, _, err := modelatoms.ParseAtomOrRaw(args[1], func(value string) (string, string, bool, error) {
		return app.ResolveConfiguredModel(cfg, value)
	})
	if err != nil {
		return err
	}
	if err := config.ValidateCustomRoleSelection(cfg, config.CustomRole{SelectedModel: selected, Tools: patterns}); err != nil {
		return err
	}
	inherit, _ := cmd.Flags().GetBool("inherit-tools")
	if err := store.SetCustomRole(scope, args[0], config.CustomRoleUpdate{Model: selected, Tools: patterns, InheritTools: inherit}); err != nil {
		return err
	}
	return printCustomRoleAtScope(cmd, store, scope, args[0])
}

func runCustomRoleRemove(cmd *cobra.Command, args []string) error {
	scope, err := customRoleCommandScope(cmd)
	if err != nil {
		return err
	}
	if err := config.ValidateCustomRoleName(args[0]); err != nil {
		return err
	}
	store, _, _, err := cmdkit.InitCommandConfig(cmd)
	if err != nil {
		return err
	}
	if err := store.RemoveCustomRole(scope, args[0]); err != nil {
		return err
	}
	jsonOutput, _ := cmd.Flags().GetBool("json")
	if jsonOutput {
		return json.NewEncoder(cmd.OutOrStdout()).Encode(map[string]any{"removed": args[0], "scope": scope.String(), "lower_scope_may_apply": true})
	}
	_, err = fmt.Fprintf(cmd.OutOrStdout(), "Removed %q from %s; lower-scope definitions may now apply.\n", args[0], scope)
	return err
}

func printCustomRoleAtScope(cmd *cobra.Command, store *config.ConfigStore, scope config.Scope, name string) error {
	roles, err := store.CustomRolesForScope(scope)
	if err != nil {
		return err
	}
	role, exists := roles[name]
	if !exists {
		return fmt.Errorf("custom role %q is not defined at %s scope", name, scope)
	}
	return printCustomRoleViews(cmd, []CustomRoleView{{Name: name, Source: scope.String(), Role: role}}, true)
}

func runCustomRolesRead(cmd *cobra.Command, args []string) error {
	if len(args) != 0 {
		if err := config.ValidateCustomRoleName(args[0]); err != nil {
			return err
		}
	}
	scope, err := customRoleCommandScope(cmd)
	if err != nil {
		return err
	}
	store, _, _, err := cmdkit.InitCommandConfig(cmd)
	if err != nil {
		return err
	}
	explicit := cmd.Flags().Changed("scope") || cmd.Flags().Changed("global") || cmd.Flags().Changed("local")
	var views []CustomRoleView
	if explicit {
		views, err = customRoleViewsAtScope(store, scope)
		if err == nil && len(args) != 0 {
			views = filterCustomRoleViews(views, args[0])
		}
	} else {
		// Same resolver/reader as `rush models state`: per-role source of
		// local/global/inherited from the merged definitions.
		views, err = EffectiveCustomRoleViews(store)
		if err == nil && len(args) != 0 {
			views = filterCustomRoleViews(views, args[0])
		}
	}
	if err != nil {
		return err
	}
	if len(args) != 0 && len(views) == 0 {
		return fmt.Errorf("custom role %q is not configured", args[0])
	}
	return printCustomRoleViews(cmd, views, len(args) != 0)
}

// CustomRoleRestrictionSummary is the single source of the restriction
// wording shared by `rush roles list` and `rush models state`: the one word
// "unrestricted" (no extra filter on top of the normal permissions) when the
// role has no tools field, otherwise the JSON pattern list (an empty list
// means no tools at all). One word keeps the last table column narrow.
// json.Marshal of a []string cannot fail.
func CustomRoleRestrictionSummary(role config.CustomRole) string {
	if role.Tools == nil {
		return "unrestricted"
	}
	encoded, _ := json.Marshal(*role.Tools)
	return string(encoded)
}

func printCustomRoleViews(cmd *cobra.Command, views []CustomRoleView, single bool) error {
	jsonOutput, _ := cmd.Flags().GetBool("json")
	if jsonOutput {
		if single {
			return json.NewEncoder(cmd.OutOrStdout()).Encode(views[0])
		}
		return json.NewEncoder(cmd.OutOrStdout()).Encode(views)
	}
	for _, view := range views {
		tools := CustomRoleRestrictionSummary(view.Role)
		model := view.Role.Provider + "/" + view.Role.Model
		if view.Role.ReasoningEffort != "" || view.Role.ServiceTier != "" {
			model += "@" + modelatoms.EffortWithTier(view.Role.ReasoningEffort, view.Role.ServiceTier)
		}
		if _, err := fmt.Fprintf(cmd.OutOrStdout(), "%s\t%s\t%s\t%s\n", view.Name, view.Source, model, tools); err != nil {
			return err
		}
	}
	return nil
}

// NewRolesCmd builds the rush roles command fresh on every call (former init
// body; lane K2 of the sprint0 cmd split removed package init registration).
func NewRolesCmd() *cobra.Command {
	return newRolesCmd()
}
