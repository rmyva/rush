package cfgmodel

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/invopop/jsonschema"
	"github.com/stretchr/testify/require"
)

// TestRunWriteScopeUnmarshal checks that the new permissions.run write
// scope slices decode from JSON config.
func TestRunWriteScopeUnmarshal(t *testing.T) {
	t.Parallel()
	var cfg Permissions
	err := json.Unmarshal([]byte(`{"run":{"write_paths":["src/**"],"write_deny_paths":[".rush/**"]}}`), &cfg)
	require.NoError(t, err)
	require.NotNil(t, cfg.Run)
	require.Equal(t, []string{"src/**"}, cfg.Run.WritePaths)
	require.Equal(t, []string{".rush/**"}, cfg.Run.WriteDenyPaths)
}

// TestValidateRunWriteScope covers the nil, empty, valid, and invalid
// glob cases for both keys.
func TestValidateRunWriteScope(t *testing.T) {
	t.Parallel()

	require.NoError(t, ValidateRunWriteScope(nil))

	require.NoError(t, ValidateRunWriteScope(&Permissions{}))

	require.NoError(t, ValidateRunWriteScope(&Permissions{Run: &RunPermissions{
		WritePaths:     []string{"src/**"},
		WriteDenyPaths: []string{".rush/**"},
	}}))

	err := ValidateRunWriteScope(&Permissions{Run: &RunPermissions{
		WritePaths: []string{"../x"},
	}})
	require.Error(t, err)
	require.Contains(t, err.Error(), "permissions.run.write_paths")

	err = ValidateRunWriteScope(&Permissions{Run: &RunPermissions{
		WriteDenyPaths: []string{"a**b"},
	}})
	require.Error(t, err)
	require.Contains(t, err.Error(), "permissions.run.write_deny_paths")
}

// TestRunWriteScopeSchema checks that the reflected JSON schema for
// Permissions exposes the new properties on RunPermissions.
func TestRunWriteScopeSchema(t *testing.T) {
	t.Parallel()
	s := jsonschema.Reflect(&Permissions{})
	def, ok := s.Definitions["RunPermissions"]
	require.True(t, ok)
	_, ok = def.Properties.Get("write_paths")
	require.True(t, ok)
	_, ok = def.Properties.Get("write_deny_paths")
	require.True(t, ok)
}

// TestSchemaJSONFile checks that the committed schema.json contains both
// new properties and is valid JSON.
func TestSchemaJSONFile(t *testing.T) {
	t.Parallel()
	data, err := os.ReadFile("../../../schema.json")
	require.NoError(t, err)
	var schema map[string]any
	require.NoError(t, json.Unmarshal(data, &schema))
	defs, ok := schema["$defs"].(map[string]any)
	require.True(t, ok)
	rp, ok := defs["RunPermissions"].(map[string]any)
	require.True(t, ok)
	props, ok := rp["properties"].(map[string]any)
	require.True(t, ok)
	_, ok = props["write_paths"]
	require.True(t, ok)
	_, ok = props["write_deny_paths"]
	require.True(t, ok)
}
