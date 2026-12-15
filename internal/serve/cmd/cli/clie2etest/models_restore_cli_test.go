package clie2etest

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const restoreGoldenFull = `EFFECTIVE
╭──────────┬──────────┬───────────────┬────────┬──────┬────────┬─────────────────┬────────────────────────────╮
│ ROLE     │ PROVIDER │ MODEL         │ EFFORT │ TIER │ SCOPE  │ ATOM            │ NOTE                       │
├──────────┼──────────┼───────────────┼────────┼──────┼────────┼─────────────────┼────────────────────────────┤
│ smart    │ zai      │ glm-4.6       │ —      │ —    │ global │ glm4_6          │ unset -> thinking on, high │
│ fast     │ zai      │ glm-4.7-flash │ —      │ —    │ local  │ glm4_7_flash    │ unset -> thinking on, high │
│ worker   │ zai      │ glm-4.7-flash │ on     │ —    │ global │ glm4_7_flash-on │                            │
│ reviewer │ zai      │ glm-5-turbo   │ —      │ —    │ global │ glm5_turbo      │ unset -> thinking on, high │
╰──────────┴──────────┴───────────────┴────────┴──────┴────────┴─────────────────┴────────────────────────────╯
smart: context: 204800 tokens (catalog default)
fast: context: 200000 tokens (catalog default)
worker: context: 200000 tokens (catalog default)
reviewer: context: 200000 tokens (catalog default)

SCOPES
╭────────┬──────────┬──────────┬───────────────┬────────┬──────┬─────────────────────┬────────────────────────────╮
│ SCOPE  │ ROLE     │ PROVIDER │ MODEL         │ EFFORT │ TIER │ STATUS              │ NOTE                       │
├────────┼──────────┼──────────┼───────────────┼────────┼──────┼─────────────────────┼────────────────────────────┤
│ global │ smart    │ zai      │ glm-4.6       │ —      │ —    │ effective           │ unset -> thinking on, high │
│ global │ fast     │ zai      │ glm-5-turbo   │ —      │ —    │ overridden by local │ unset -> thinking on, high │
│ global │ worker   │ zai      │ glm-4.7-flash │ on     │ —    │ effective           │                            │
│ global │ reviewer │ zai      │ glm-5-turbo   │ —      │ —    │ effective           │ unset -> thinking on, high │
│ local  │ smart    │ —        │ —             │ —      │ —    │ not set             │                            │
│ local  │ fast     │ zai      │ glm-4.7-flash │ —      │ —    │ effective           │ unset -> thinking on, high │
│ local  │ worker   │ —        │ —             │ —      │ —    │ not set             │                            │
│ local  │ reviewer │ —        │ —             │ —      │ —    │ not set             │                            │
╰────────┴──────────┴──────────┴───────────────┴────────┴──────┴─────────────────────┴────────────────────────────╯

RESTORE (run these to re-create this state)
  rush models use --smart glm4_6
  rush models use --fast glm5_turbo
  rush models use --fast glm4_7_flash --local
  rush models use --worker glm4_7_flash-on
  rush models use --reviewer glm5_turbo
`

func TestRestoreCommands_RoundTrip(t *testing.T) {
	fixture := newModelsCLIFixture(t)
	use := runModelsCLI(t, fixture, true, "models", "use", "--smart", "glm4_6", "--fast", "glm5_turbo", "--worker", "glm4_7_flash-on", "--reviewer", "glm5_turbo")
	require.Equal(t, 0, use.ExitCode, use.Stderr)
	use = runModelsCLI(t, fixture, true, "models", "use", "--local", "--fast", "glm4_7_flash")
	require.Equal(t, 0, use.ExitCode, use.Stderr)
	state := runModelsCLI(t, fixture, true, "models", "state", "--json")
	require.Equal(t, 0, state.ExitCode, state.Stderr)
	var orig map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(state.Stdout), &orig))
	var commands []string
	require.NoError(t, json.Unmarshal(orig["restore_commands"], &commands))
	require.NotEmpty(t, commands)

	// Replay the emitted commands in a fresh fixture through cli.Execute.
	restoredFixture := newModelsCLIFixture(t)
	for _, command := range commands {
		require.True(t, strings.HasPrefix(command, "rush "), "unexpected command %q", command)
		require.NotContains(t, command, "'", "quoted specs are outside this fixture: %q", command)
		args := strings.Fields(strings.TrimPrefix(command, "rush "))
		restored := runModelsCLI(t, restoredFixture, true, args...)
		require.Equal(t, 0, restored.ExitCode, restored.Stderr, "restore command %q must run cleanly", command)
	}

	restored := runModelsCLI(t, restoredFixture, true, "models", "state", "--json")
	require.Equal(t, 0, restored.ExitCode, restored.Stderr)
	var got map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(restored.Stdout), &got))
	for _, key := range []string{"effective", "global", "local"} {
		require.Equal(t, string(orig[key]), string(got[key]), "%s block must be identical after replaying restore_commands", key)
	}

	t.Run("local restore uses workspace config", checkModelsStateLocalRestoreUsesWorkspaceConfig)
}

// TestRestoreCommands_RawLocalCLIFormExecutes proves the raw local-cli form
// emitted for a model with no stored effort is accepted and persisted.
func TestRestoreCommands_RawLocalCLIFormExecutes(t *testing.T) {
	fixture := newModelsCLIFixture(t)
	result := runModelsCLIRequest(t, fixture, modelsCLIRequest{
		Args: []string{"--cwd", fixture.cwd, "--data-dir", fixture.dataDir, "models", "use", "--reviewer", "local-cli/cli-claude-fable-5"},
		// Gate off keeps rush.json the active slot file the test reads below.
		KtavGateOn:        false,
		LocalCLIAvailable: true,
	})
	require.Equal(t, 0, result.ExitCode, result.Stderr)

	data, err := os.ReadFile(fixture.globalData + string(os.PathSeparator) + "rush.json")
	require.NoError(t, err)
	require.Contains(t, string(data), `"cli-claude-fable-5"`,
		"the raw local-cli form must be accepted and written without a level")
}

func TestRestoreCommands_TextPrefixByteIdentical(t *testing.T) {
	fixture := newModelsCLIFixture(t)
	use := runModelsCLI(t, fixture, true, "models", "use", "--smart", "glm4_6", "--fast", "glm5_turbo", "--worker", "glm4_7_flash-on", "--reviewer", "glm5_turbo")
	require.Equal(t, 0, use.ExitCode, use.Stderr)
	use = runModelsCLI(t, fixture, true, "models", "use", "--local", "--fast", "glm4_7_flash")
	require.Equal(t, 0, use.ExitCode, use.Stderr)
	state := runModelsCLI(t, fixture, true, "models", "state")
	require.Equal(t, 0, state.ExitCode, state.Stderr)
	require.Equal(t, restoreGoldenFull, state.Stdout)
}

func TestRestoreCommands_JSONShape(t *testing.T) {
	fixture := newModelsCLIFixture(t)
	use := runModelsCLI(t, fixture, true, "models", "use", "--smart", "glm4_6")
	require.Equal(t, 0, use.ExitCode, use.Stderr)
	state := runModelsCLI(t, fixture, true, "models", "state", "--json")
	require.Equal(t, 0, state.ExitCode, state.Stderr)

	var top map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(state.Stdout), &top))
	for _, key := range []string{"effective", "global", "local", "restore_commands"} {
		require.Contains(t, top, key)
	}
	var commands []string
	require.NoError(t, json.Unmarshal(top["restore_commands"], &commands))
	require.Equal(t, []string{"rush models use --smart glm4_6"}, commands)
}

// splitRestoreCommand splits a restore command into argv, treating
// single-quoted segments (shellQuoteSpec output) as one literal token.
func splitRestoreCommand(command string) []string {
	var args []string
	var cur strings.Builder
	inQuote := false
	for i := 0; i < len(command); i++ {
		c := command[i]
		switch {
		case c == '\'':
			inQuote = !inQuote
		case c == ' ' && !inQuote:
			if cur.Len() > 0 {
				args = append(args, cur.String())
				cur.Reset()
			}
		default:
			cur.WriteByte(c)
		}
	}
	if cur.Len() > 0 {
		args = append(args, cur.String())
	}
	return args
}

// TestModelsState_CustomRoles covers Task #393 end to end through the real
// CLI on isolated configs: custom roles defined at global and local scope,
// a same-name override, a global-only role, and a tool restriction — asserted
// in EFFECTIVE, SCOPES, RESTORE and --json. The text output is sliced into
// its EFFECTIVE, SCOPES and RESTORE sections by heading; scope/status cells
// are asserted only inside their section, and the round-trip replays the
// TEXT RESTORE lines (not the JSON restore_commands) in order into a fresh
// fixture, then compares `rush roles list --json` and the
// `models state --json` roles object with the source. Never touches the
// host config: every fixture writes only its own throwaway global/local files.
func TestModelsState_CustomRoles(t *testing.T) {
	fixture := newModelsCLIFixture(t)
	globalRoles := `{"providers":{"zai":{"api_key":"test-zai-key"}},` +
		`"models":{"smart":{"provider":"zai","model":"glm-4.6"}},` +
		`"roles":{"cr_g":{"provider":"zai","model":"glm-4.6","tools":["web*"]},` +
		`"cr_go":{"provider":"zai","model":"glm-4.6"}}}`
	require.NoError(t, os.WriteFile(filepath.Join(fixture.globalData, "rush.json"), []byte(globalRoles), 0o600))
	localRoles := `{"providers":{"zai":{"api_key":"test-zai-key"}},` +
		`"roles":{` +
		`"cr_g":{"provider":"zai","model":"glm-4.7-flash","tools":[]},` +
		`"cr_l":{"provider":"zai","model":"glm-5-turbo"}}}`
	require.NoError(t, os.WriteFile(fixture.localConfig, []byte(localRoles), 0o600))

	state := runModelsCLI(t, fixture, true, "models", "state")
	require.Equal(t, 0, state.ExitCode, state.Stderr)
	sections := splitStateSections(state.Stdout)
	require.Len(t, sections, 3, "expected EFFECTIVE, SCOPES and RESTORE sections:\n%s", state.Stdout)

	// EFFECTIVE: each custom role row carries the scope its effective
	// definition comes from — cr_g local override, cr_l local-only, cr_go
	// global-only.
	require.True(t, hasExactTableRowCells(sections["EFFECTIVE"], "cr_g", 0, "local", 5, "", 0),
		"EFFECTIVE must show cr_g resolved from local\n%s", state.Stdout)
	require.True(t, hasExactTableRowCells(sections["EFFECTIVE"], "cr_l", 0, "local", 5, "", 0),
		"EFFECTIVE must show cr_l resolved from local\n%s", state.Stdout)
	require.True(t, hasExactTableRowCells(sections["EFFECTIVE"], "cr_go", 0, "global", 5, "", 0),
		"EFFECTIVE must show cr_go resolved from global\n%s", state.Stdout)

	// SCOPES: every name defined at either scope gets both a global and a
	// local row with the correct status cell, only inside the SCOPES section.
	require.True(t, hasExactTableRowCells(sections["SCOPES"], "cr_g", 1, "overridden by local", 6, "global", 0),
		"SCOPES must show the global cr_g definition overridden by local\n%s", state.Stdout)
	require.True(t, hasExactTableRowCells(sections["SCOPES"], "cr_g", 1, "effective", 6, "local", 0),
		"SCOPES must show the local cr_g definition effective\n%s", state.Stdout)
	require.True(t, hasExactTableRowCells(sections["SCOPES"], "cr_l", 1, "not set", 6, "global", 0),
		"SCOPES must show cr_l not set at global scope\n%s", state.Stdout)
	require.True(t, hasExactTableRowCells(sections["SCOPES"], "cr_l", 1, "effective", 6, "local", 0),
		"SCOPES must show cr_l effective at local scope\n%s", state.Stdout)
	require.True(t, hasExactTableRowCells(sections["SCOPES"], "cr_go", 1, "effective", 6, "global", 0),
		"SCOPES must show cr_go effective at global scope\n%s", state.Stdout)
	require.True(t, hasExactTableRowCells(sections["SCOPES"], "cr_go", 1, "not set", 6, "local", 0),
		"SCOPES must show cr_go not set at local scope\n%s", state.Stdout)

	// RESTORE: slice the text commands out of the RESTORE section — one per
	// definition, each carrying its explicit scope and preserved --tools
	// restriction. These TEXT lines are the round-trip source; the JSON
	// restore_commands below are asserted separately but never replayed.
	var textCommands []string
	for _, line := range sections["RESTORE"] {
		trimmed := strings.TrimPrefix(line, "  ")
		if strings.HasPrefix(trimmed, "rush ") {
			textCommands = append(textCommands, trimmed)
		}
	}
	require.NotEmpty(t, textCommands, "RESTORE section must contain commands\n%s", state.Stdout)
	require.Contains(t, textCommands, "rush roles set cr_g glm4_7_flash --local --tools '[]'",
		"RESTORE must re-create the local cr_g override with its tools restriction\n%v", textCommands)
	require.Contains(t, textCommands, "rush roles set cr_l glm5_turbo --local",
		"RESTORE must re-create the local-only cr_l with an explicit --local\n%v", textCommands)
	require.Contains(t, textCommands, "rush roles set cr_go glm4_6",
		"RESTORE must re-create the global cr_go without a scope flag (global is default) and without --tools\n%v", textCommands)
	require.NotContains(t, state.Stdout, "(nothing is set explicitly)")

	stateJSON := runModelsCLI(t, fixture, true, "models", "state", "--json")
	require.Equal(t, 0, stateJSON.ExitCode, stateJSON.Stderr)
	var orig map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(stateJSON.Stdout), &orig))
	require.Contains(t, orig, "roles", "--json must gain the roles object")
	var roles struct {
		Effective map[string]struct {
			Scope       string `json:"scope"`
			Provider    string `json:"provider"`
			Model       string `json:"model"`
			Restriction any    `json:"restriction"`
		} `json:"effective"`
		Global map[string]json.RawMessage `json:"global"`
		Local  map[string]json.RawMessage `json:"local"`
	}
	require.NoError(t, json.Unmarshal(orig["roles"], &roles))
	crG, ok := roles.Effective["cr_g"]
	require.True(t, ok, "roles.effective must contain cr_g")
	crGO, ok := roles.Effective["cr_go"]
	require.True(t, ok, "roles.effective must contain cr_go")
	assert.Equal(t, "global", crGO.Scope)
	assert.Equal(t, "glm-4.6", crGO.Model)
	assert.Nil(t, crGO.Restriction, "global-only cr_go has no tools: restriction must be null")
	assert.Equal(t, "local", crG.Scope)
	assert.Equal(t, "glm-4.7-flash", crG.Model)
	assert.NotNil(t, crG.Restriction, "cr_g local denies all tools: restriction must not be null")
	require.Len(t, roles.Global, 2)
	require.Len(t, roles.Local, 2)
	var commands []string
	require.NoError(t, json.Unmarshal(orig["restore_commands"], &commands))
	require.Contains(t, commands, "rush roles set cr_g glm4_7_flash --local --tools '[]'")
	require.Contains(t, commands, "rush roles set cr_go glm4_6")

	// Replay the TEXT RESTORE lines in order (models use + roles set) into a
	// fresh fixture, then the two states must match structurally.
	restoredFixture := newModelsCLIFixture(t)
	for _, command := range textCommands {
		require.True(t, strings.HasPrefix(command, "rush "), "unexpected command %q", command)
		args := splitRestoreCommand(strings.TrimPrefix(command, "rush "))
		restored := runModelsCLI(t, restoredFixture, true, args...)
		require.Equal(t, 0, restored.ExitCode, restored.Stderr, "restore command %q must run cleanly", command)
	}
	restored := runModelsCLI(t, restoredFixture, true, "models", "state", "--json")
	require.Equal(t, 0, restored.ExitCode, restored.Stderr)
	var got map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(restored.Stdout), &got))
	for _, key := range []string{"effective", "global", "local", "roles"} {
		require.JSONEq(t, string(orig[key]), string(got[key]),
			"%s block must be identical after replaying the TEXT RESTORE lines", key)
	}
	require.JSONEq(t, string(orig["restore_commands"]), string(got["restore_commands"]),
		"restore_commands must be stable across the round-trip")

	// `rush roles list --json` shares the same reader/precedence as `models
	// state`, so it too must be identical on both fixtures.
	rolesList := runModelsCLI(t, fixture, true, "roles", "list", "--json")
	require.Equal(t, 0, rolesList.ExitCode, rolesList.Stderr)
	// The effective custom roles must report the scope their effective
	// definition comes from: cr_g local override, cr_l local-only, cr_go
	// global-only.
	var listed []struct {
		Name   string `json:"name"`
		Source string `json:"source"`
	}
	require.NoError(t, json.Unmarshal([]byte(rolesList.Stdout), &listed))
	wantSources := map[string]string{"cr_g": "local", "cr_l": "local", "cr_go": "global"}
	require.Len(t, listed, len(wantSources), "unexpected roles list length")
	for _, view := range listed {
		want, ok := wantSources[view.Name]
		require.True(t, ok, "unexpected role %q in roles list", view.Name)
		require.Equal(t, want, view.Source, "role %q has wrong source", view.Name)
	}
	rolesListRestored := runModelsCLI(t, restoredFixture, true, "roles", "list", "--json")
	require.Equal(t, 0, rolesListRestored.ExitCode, rolesListRestored.Stderr)
	require.JSONEq(t, rolesList.Stdout, rolesListRestored.Stdout,
		"roles list --json must be identical after replaying the TEXT RESTORE lines")
}

// splitStateSections slices the models state text output into its
// EFFECTIVE, SCOPES and RESTORE sections, keyed by heading prefix; each
// slice includes its heading line and everything up to the next heading.
func splitStateSections(text string) map[string][]string {
	sections := map[string][]string{}
	var current string
	for _, line := range strings.Split(text, "\n") {
		switch {
		case strings.HasPrefix(line, "EFFECTIVE"):
			current = "EFFECTIVE"
		case strings.HasPrefix(line, "SCOPES"):
			current = "SCOPES"
		case strings.HasPrefix(line, "RESTORE"):
			current = "RESTORE"
		}
		if current != "" {
			sections[current] = append(sections[current], line)
		}
	}
	return sections
}

// tableRowCells splits a bordered table line at the │ cell separators and
// trims each cell, returning the exact cell texts (the border stubs outside
// the first and last │ are dropped). Separator and heading lines contain no
// │ and yield nil.
func tableRowCells(line string) []string {
	parts := strings.Split(line, "│")
	if len(parts) < 3 {
		return nil
	}
	cells := make([]string, 0, len(parts)-2)
	for _, part := range parts[1 : len(parts)-1] {
		cells = append(cells, strings.TrimSpace(part))
	}
	return cells
}

// hasExactTableRowCells reports whether some table row in the section has the
// exact trimmed cell `name` at column `nameIndex`, the exact trimmed cell
// `value` at column `valueIndex`, and — when `scope` is non-empty — the exact
// trimmed cell `scope` at column `scopeIndex`. Positional comparison means a
// status like "ineffective" can never satisfy a search for "effective", and a
// long value containing a shorter target can never satisfy a substring match.
func hasExactTableRowCells(lines []string, name string, nameIndex int, value string, valueIndex int, scope string, scopeIndex int) bool {
	for _, line := range lines {
		row := tableRowCells(line)
		if len(row) == 0 {
			continue
		}
		if nameIndex >= len(row) || valueIndex >= len(row) ||
			row[nameIndex] != name || row[valueIndex] != value {
			continue
		}
		if scope != "" && (scopeIndex >= len(row) || row[scopeIndex] != scope) {
			continue
		}
		return true
	}
	return false
}
