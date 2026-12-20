package modeluse

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/PHPCraftdream/rush/internal/config"
)

// Task #393 regression coverage: `rush models state` must surface custom
// roles (`rush roles set`) in EFFECTIVE, SCOPES, RESTORE and --json, without
// changing a single byte when no custom role is configured (the no-roles
// byte-identity is pinned by the clie2etest golden test, which runs the real
// CLI; these in-package tests cover the per-feature behavior on isolated
// configs only — every test here runs against the harness's throwaway
// RUSH_GLOBAL_DATA/RUSH_GLOBAL_CONFIG, never the host config).

const customRolesSeed = `{"providers":{"zai":{"api_key":"test-zai-key"}},"roles":`

func writeCustomRoleFixture(t *testing.T, path, rolesJSON string) {
	t.Helper()
	doc := []byte(customRolesSeed + rolesJSON + "}")
	require.NoError(t, os.WriteFile(path, doc, 0o644))
}

func stateTextAndJSON(t *testing.T) (string, map[string]json.RawMessage) {
	t.Helper()
	resetOwnerStateFlags(t, ownerStateCmd)
	text, runErr := runModelsCmd(t, ownerStateCmd)
	require.NoError(t, runErr)
	resetOwnerStateFlags(t, ownerStateCmd)
	out, runErr := runModelsCmd(t, ownerStateCmd, "--json")
	require.NoError(t, runErr)
	var doc map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(out), &doc))
	return text, doc
}

func rolesBlock(t *testing.T, doc map[string]json.RawMessage) map[string]map[string]any {
	t.Helper()
	var roles map[string]map[string]any
	require.NoError(t, json.Unmarshal(doc["roles"], &roles))
	return roles
}

func TestModelsState_CustomRoles_None(t *testing.T) {
	ktavGateOn(t)
	setupOwnerCommands(t)

	text, doc := stateTextAndJSON(t)
	assert.NotContains(t, text, "unrestricted",
		"no custom roles configured, so no custom NOTE may appear")
	assert.Contains(t, text, "(nothing is set explicitly)")
	roles := rolesBlock(t, doc)
	for _, key := range []string{"effective", "global", "local"} {
		require.Contains(t, roles, key, "roles.%s must always be present", key)
		assert.Empty(t, roles[key], "roles.%s must be an empty object when no role is set", key)
	}
}

func TestModelsState_CustomRoles_GlobalOnly(t *testing.T) {
	ktavGateOn(t)
	globalPath := setupOwnerCommands(t)
	writeCustomRoleFixture(t, globalPath,
		`{"cr_g":{"provider":"zai","model":"glm-4.6","reasoning_effort":"on"}}`)

	text, doc := stateTextAndJSON(t)

	row, ok := effectiveRow(text, "cr_g")
	require.True(t, ok, "expected a cr_g EFFECTIVE row:\n%s", text)
	cells := tableCells(row)
	require.Len(t, cells, 8)
	assert.Equal(t, "zai", cells[1])
	assert.Equal(t, "glm-4.6", cells[2])
	assert.Equal(t, "on", cells[3])
	assert.Equal(t, "global", cells[5], "SCOPE is the effective definition's scope")
	assert.Equal(t, "glm4_6-on", cells[6], "ATOM resolves like the built-in slots")
	assert.Equal(t, "unrestricted", cells[7])

	assert.Contains(t, text, "rush roles set cr_g glm4_6-on", "RESTORE must include the custom role")
	commands := []string{}
	require.NoError(t, json.Unmarshal(doc["restore_commands"], &commands))
	assert.Contains(t, commands, "rush roles set cr_g glm4_6-on")

	roles := rolesBlock(t, doc)
	eff := roles["effective"]["cr_g"].(map[string]any)
	require.Contains(t, eff, "scope")
	assert.Equal(t, "global", eff["scope"])
	assert.Nil(t, eff["restriction"], "unrestricted role must marshal restriction as null")
	assert.Equal(t, "zai", roles["global"]["cr_g"].(map[string]any)["provider"])
	assert.Empty(t, roles["local"], "no local definitions in this fixture")
}

// TestCustomRoleRestoreCommands_Unit is the disk-free counterpart (same
// style as the restoreCommands unit tests): global before local, --local
// pinned, restrictions preserved via --tools with shell quoting, and no
// --tools flag for an unrestricted definition.
func TestCustomRoleRestoreCommands_Unit(t *testing.T) {
	global := map[string]config.CustomRole{
		"cr_r": {SelectedModel: config.SelectedModel{Provider: "zai", Model: "glm-4.6"}, Tools: ptrTools([]string{"web*", "shell?"})},
		"cr_a": {SelectedModel: config.SelectedModel{Provider: "zai", Model: "glm-4.6", ReasoningEffort: "on"}},
	}
	local := map[string]config.CustomRole{
		"cr_r": {SelectedModel: config.SelectedModel{Provider: "zai", Model: "glm-4.7-flash"}},
	}
	got := customRoleRestoreCommands(global, local)
	assert.Equal(t, []string{
		"rush roles set cr_a glm4_6-on",
		"rush roles set cr_r glm4_6 --tools '[\"web*\",\"shell?\"]'",
		"rush roles set cr_r glm4_7_flash --local",
	}, got, "global before local, name-sorted, restrictions preserved")

	assert.Empty(t, customRoleRestoreCommands(nil, nil))
}

func ptrTools(patterns []string) *[]string { return &patterns }

// TestAppendScopeCustomRoleRows_Statuses covers the SCOPES status logic for
// custom rows without disk: every name defined at either scope gets BOTH a
// global and a local row; a global definition shadowed by the same name at
// local is "overridden by local", a local-only one is "effective", and the
// scope without the definition gets a "not set" row (built-in slot style).
func TestAppendScopeCustomRoleRows_Statuses(t *testing.T) {
	global := map[string]config.CustomRole{
		"cr_r": {SelectedModel: config.SelectedModel{Provider: "zai", Model: "glm-4.6"}},
	}
	local := map[string]config.CustomRole{
		"cr_r": {SelectedModel: config.SelectedModel{Provider: "zai", Model: "glm-4.7-flash"}},
		"cr_l": {SelectedModel: config.SelectedModel{Provider: "zai", Model: "glm-5-turbo"}},
	}
	tw := newStateTable("SCOPE", "ROLE", "PROVIDER", "MODEL", "EFFORT", "TIER", "STATUS", "NOTE")
	appendScopeCustomRoleRows(tw, "global", global, local)
	appendScopeCustomRoleRows(tw, "local", local, global)
	rows := tw.rows
	require.Len(t, rows, 4)
	assert.Equal(t, []string{"global", "cr_l", "—", "—", "—", "—", "not set", ""}, rows[0])
	assert.Equal(t, []string{"global", "cr_r", "zai", "glm-4.6", "—", "—", "overridden by local", "unrestricted; unset -> thinking on, high"}, rows[1])
	assert.Equal(t, []string{"local", "cr_l", "zai", "glm-5-turbo", "—", "—", "effective", "unrestricted; unset -> thinking on, high"}, rows[2])
	assert.Equal(t, []string{"local", "cr_r", "zai", "glm-4.7-flash", "—", "—", "effective", "unrestricted; unset -> thinking on, high"}, rows[3])
}

// TestAppendScopeCustomRoleRows_OneSided pins the global-only and local-only
// cases: the defining scope shows "effective", the other shows "not set".
func TestAppendScopeCustomRoleRows_OneSided(t *testing.T) {
	globalOnly := map[string]config.CustomRole{
		"cr_g": {SelectedModel: config.SelectedModel{Provider: "zai", Model: "glm-4.6"}},
	}
	localOnly := map[string]config.CustomRole{
		"cr_l": {SelectedModel: config.SelectedModel{Provider: "zai", Model: "glm-5-turbo"}},
	}
	tw := newStateTable("SCOPE", "ROLE", "PROVIDER", "MODEL", "EFFORT", "TIER", "STATUS", "NOTE")
	appendScopeCustomRoleRows(tw, "global", globalOnly, nil)
	appendScopeCustomRoleRows(tw, "local", nil, globalOnly)
	appendScopeCustomRoleRows(tw, "global", nil, localOnly)
	appendScopeCustomRoleRows(tw, "local", localOnly, nil)
	rows := tw.rows
	require.Len(t, rows, 4)
	assert.Equal(t, []string{"global", "cr_g", "zai", "glm-4.6", "—", "—", "effective", "unrestricted; unset -> thinking on, high"}, rows[0])
	assert.Equal(t, []string{"local", "cr_g", "—", "—", "—", "—", "not set", ""}, rows[1])
	assert.Equal(t, []string{"global", "cr_l", "—", "—", "—", "—", "not set", ""}, rows[2])
	assert.Equal(t, []string{"local", "cr_l", "zai", "glm-5-turbo", "—", "—", "effective", "unrestricted; unset -> thinking on, high"}, rows[3])
}
