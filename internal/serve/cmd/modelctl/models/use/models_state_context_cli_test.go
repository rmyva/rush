package modeluse

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestModelsState_ProjectContextOverrideTextAndJSON(t *testing.T) {
	ktavGateOn(t)
	t.Setenv("RUSH_DISABLE_PROVIDER_AUTO_UPDATE", "1")
	globalPath := setupOwnerCommands(t)
	workDir, err := os.Getwd()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.Chdir(workDir)) })
	projectRoot := t.TempDir()
	require.NoError(t, os.Chdir(projectRoot))
	projectDataDir := filepath.Join(projectRoot, ".rush")
	require.NoError(t, os.MkdirAll(projectDataDir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(projectDataDir, "rush.json"), []byte(`{
		"providers": {"zai": {"api_key": "test-zai-key", "base_url": "http://127.0.0.1:1"}}
	}`), 0o644))
	_ = os.Getenv("RUSH_GLOBAL_DATA") // isolated by setupOwnerCommands
	require.NoError(t, os.WriteFile(globalPath, []byte(`{
		"providers": {"zai": {"api_key": "test-zai-key", "base_url": "http://127.0.0.1:1"}},
		"models": {"smart": {"provider": "zai", "model": "glm-4.6"}}
	}`), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(projectRoot, "rush.json"), []byte(`{
		"context_windows": {"zai/glm-4.6": 300000}
	}`), 0o644))
	_ = ownerStateCmd.Flags().Set("data-dir", projectDataDir)

	resetOwnerStateFlags(t, ownerStateCmd)
	textOut, runErr := runModelsCmd(t, ownerStateCmd)
	require.NoError(t, runErr)
	assert.Contains(t, textOut, "smart: context: 300000 tokens (project override)")

	resetOwnerStateFlags(t, ownerStateCmd)
	jsonOut, runErr := runModelsCmd(t, ownerStateCmd, "--json")
	require.NoError(t, runErr)
	var doc map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(jsonOut), &doc))
	var effective map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(doc["effective"], &effective))
	var smart map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(effective["smart"], &smart))
	var contextWindow int64
	var contextSource string
	require.NoError(t, json.Unmarshal(smart["context_window"], &contextWindow))
	require.NoError(t, json.Unmarshal(smart["context_source"], &contextSource))
	assert.Equal(t, int64(300000), contextWindow)
	assert.Equal(t, "local", contextSource)
}
