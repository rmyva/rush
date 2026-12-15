// Fork patch: Task #393 — `rush models state` must show custom roles
// (`rush roles set`) exactly like the built-in slots: EFFECTIVE rows, SCOPES
// rows and RESTORE commands, plus a `roles` object in --json. Scope
// precedence is NOT reimplemented here: the reader/precedence resolver
// shared with `rush roles list` (reports.EffectiveCustomRoleViews) is the
// single source of truth.
package modeluse

import (
	"encoding/json"
	"slices"
	"sort"

	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/admin/reports"
)

// customRoleNote combines the restriction summary (the shared
// reports.CustomRoleRestrictionSummary wording used by `rush roles list`)
// with the same effort note the built-in slots carry, when one applies.
func customRoleNote(role config.CustomRole) string {
	note := reports.CustomRoleRestrictionSummary(role)
	if effort := effortNoteText(role.SelectedModel); effort != "" {
		note += "; " + effort
	}
	return note
}

// appendEffectiveCustomRoleRows adds one EFFECTIVE row per effective custom
// role, sorted by name, after the four built-in rows. SCOPE is the scope of
// the role's effective definition (local/global/inherited), ATOM resolves
// like the built-in slots, NOTE is the restriction plus any effort note.
func appendEffectiveCustomRoleRows(tw *stateTable, views []reports.CustomRoleView) {
	for _, view := range views {
		tw.row(
			view.Name,
			view.Role.Provider,
			view.Role.Model,
			cellOr(view.Role.ReasoningEffort),
			cellOr(view.Role.ServiceTier),
			cellOr(view.Source),
			cellOr(atomCell(view.Role.SelectedModel)),
			customRoleNote(view.Role),
		)
	}
}

// appendScopeCustomRoleRows adds one SCOPES row per custom role defined at
// EITHER scope, sorted by name, after that scope's built-in rows: a role
// defined in the other scope only gets a "not set" row (like the built-in
// slots), so every name has both a global and a local row. A global
// definition with the same name at local is "overridden by local"; a local
// definition is "effective".
func appendScopeCustomRoleRows(tw *stateTable, scopeName string, defined, other map[string]config.CustomRole) {
	names := make([]string, 0, len(defined)+len(other))
	for name := range defined {
		names = append(names, name)
	}
	for name := range other {
		if _, seen := defined[name]; !seen {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	for _, name := range names {
		role, has := defined[name]
		if !has {
			tw.row(scopeName, name, tableDash, tableDash, tableDash, tableDash, "not set", "")
			continue
		}
		status := "effective"
		if scopeName == "global" {
			if _, overridden := other[name]; overridden {
				status = "overridden by local"
			}
		}
		tw.row(
			scopeName,
			name,
			role.Provider,
			role.Model,
			cellOr(role.ReasoningEffort),
			cellOr(role.ServiceTier),
			status,
			customRoleNote(role),
		)
	}
}

// customRoleRestoreCommands builds one `rush roles set <name> <spec>` per
// explicitly defined custom role (global before local), preserving the
// restriction with --tools and pinning scope with --local. The spec is the
// same atom / provider/model[@effort] form restoreSpec produces for the
// built-in slots, quoted like every other restore command.
func customRoleRestoreCommands(global, local map[string]config.CustomRole) []string {
	cmds := []string{}
	for _, sc := range []struct {
		name   string
		at     map[string]config.CustomRole
		isLoca bool
	}{{"global", global, false}, {"local", local, true}} {
		names := make([]string, 0, len(sc.at))
		for name := range sc.at {
			names = append(names, name)
		}
		slices.Sort(names)
		for _, name := range names {
			role := sc.at[name]
			c := "rush roles set " + shellQuoteSpec(name) + " " + shellQuoteSpec(restoreSpec(role.SelectedModel))
			if sc.isLoca {
				c += " --local"
			}
			if role.Tools != nil {
				encoded, err := json.Marshal(*role.Tools)
				if err == nil {
					c += " --tools " + shellQuoteSpec(string(encoded))
				}
			}
			cmds = append(cmds, c)
		}
	}
	return cmds
}

// rolesJSONPayload is the --json counterpart: all old keys keep their exact
// shapes; this adds top-level "roles" with effective/global/local objects
// keyed by role name. Every object is present (empty when no roles), and
// restriction is null for unrestricted roles or the pattern list.
func rolesJSONPayload(store *config.ConfigStore) (any, error) {
	effective := map[string]any{}
	global := map[string]any{}
	local := map[string]any{}

	views, err := reports.EffectiveCustomRoleViews(store)
	if err != nil {
		return nil, err
	}
	globalRoles, localRoles, err := reports.ScopedCustomRoles(store)
	if err != nil {
		return nil, err
	}
	for _, view := range views {
		entry := roleJSONEntry(view.Role)
		entry["scope"] = view.Source
		window, source, _, err := store.ResolveModelContextWindow(view.Role.Provider, view.Role.Model)
		if err != nil {
			return nil, err
		}
		entry["context_window"] = window
		entry["context_source"] = source
		effective[view.Name] = entry
	}
	for name, role := range globalRoles {
		global[name] = roleJSONEntry(role)
	}
	for name, role := range localRoles {
		local[name] = roleJSONEntry(role)
	}
	return map[string]any{"effective": effective, "global": global, "local": local}, nil
}

func roleJSONEntry(role config.CustomRole) map[string]any {
	entry := map[string]any{
		"provider":         role.Provider,
		"model":            role.Model,
		"reasoning_effort": role.ReasoningEffort,
		"service_tier":     role.ServiceTier,
		"restriction":      any(nil),
	}
	if role.Tools != nil {
		entry["restriction"] = *role.Tools
	}
	return entry
}
