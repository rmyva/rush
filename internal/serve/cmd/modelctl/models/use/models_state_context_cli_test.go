package modeluse

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/PHPCraftdream/rush/internal/config/domains/datadir"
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

func TestModelsState_NestedProjectContextWindowNearestWins(t *testing.T) {
	ktavGateOn(t)
	t.Setenv("RUSH_DISABLE_PROVIDER_AUTO_UPDATE", "1")
	globalPath := setupOwnerCommands(t)
	workDir, err := os.Getwd()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.Chdir(workDir)) })
	// projectBoundary keys its cache on the canonical (symlink and 8.3
	// resolved) directory, so the seam key must be canonical too.
	projectRoot, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	childDir := filepath.Join(projectRoot, "child")
	require.NoError(t, os.MkdirAll(childDir, 0o755))
	// projectBoundary has no dotGitRoot fallback (it uses the cached git
	// rev-parse probe only), so pin the child directory's boundary to the
	// nested root through the production test seam instead.
	datadir.WorktreeRootCacheStore(childDir, projectRoot)
	t.Cleanup(func() { datadir.WorktreeRootCacheDelete(childDir) })
	require.NoError(t, os.WriteFile(filepath.Join(projectRoot, "rush.json"), []byte(`{
		"context_windows": {"zai/glm-4.6": 300000}
	}`), 0o644))
	writeChildConfig := func(body string) {
		// Ktav-active environments may migrate a written rush.json to
		// rush.ktav; clear both before writing the next scenario.
		_ = os.Remove(filepath.Join(childDir, "rush.json"))
		_ = os.Remove(filepath.Join(childDir, "rush.ktav"))
		require.NoError(t, os.WriteFile(filepath.Join(childDir, "rush.json"), []byte(body), 0o644))
	}
	require.NoError(t, os.WriteFile(filepath.Join(childDir, "rush.json"), []byte(`{
		"context_windows": {"zai/glm-4.6": 400000}
	}`), 0o644))
	require.NoError(t, os.Chdir(childDir))
	projectDataDir := filepath.Join(childDir, ".rush")
	require.NoError(t, os.MkdirAll(projectDataDir, 0o755))
	_ = os.Getenv("RUSH_GLOBAL_DATA") // isolated by setupOwnerCommands
	require.NoError(t, os.WriteFile(globalPath, []byte(`{
		"providers": {"zai": {"api_key": "test-zai-key", "base_url": "http://127.0.0.1:1"}},
		"models": {"smart": {"provider": "zai", "model": "glm-4.6"}}
	}`), 0o644))
	_ = ownerStateCmd.Flags().Set("data-dir", projectDataDir)

	parseSmartContext := func(t *testing.T, jsonOut string) (int64, string) {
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
		return contextWindow, contextSource
	}
	runFromChild := func(t *testing.T, want int64) {
		resetOwnerStateFlags(t, ownerStateCmd)
		textOut, runErr := runModelsCmd(t, ownerStateCmd)
		require.NoError(t, runErr)
		assert.Contains(t, textOut, fmt.Sprintf("smart: context: %d tokens (project override)", want))
		resetOwnerStateFlags(t, ownerStateCmd)
		jsonOut, runErr := runModelsCmd(t, ownerStateCmd, "--json")
		require.NoError(t, runErr)
		contextWindow, contextSource := parseSmartContext(t, jsonOut)
		assert.Equal(t, want, contextWindow)
		assert.Equal(t, "local", contextSource)
	}

	// Nearest project file (child) wins over the boundary-root file.
	runFromChild(t, 400000)

	// From the boundary root, the root file's value applies.
	require.NoError(t, os.Chdir(projectRoot))
	resetOwnerStateFlags(t, ownerStateCmd)
	textOut, runErr := runModelsCmd(t, ownerStateCmd)
	require.NoError(t, runErr)
	assert.Contains(t, textOut, "smart: context: 300000 tokens (project override)")
	resetOwnerStateFlags(t, ownerStateCmd)
	jsonOut, runErr := runModelsCmd(t, ownerStateCmd, "--json")
	require.NoError(t, runErr)
	contextWindow, contextSource := parseSmartContext(t, jsonOut)
	assert.Equal(t, int64(300000), contextWindow)
	assert.Equal(t, "local", contextSource)
	require.NoError(t, os.Chdir(childDir))

	// (a) Child file without the model key falls back to the root value.
	writeChildConfig(`{"context_windows": {"zai/other": 900000}}`)
	runFromChild(t, 300000)

	// (b) A non-positive child value is ignored.
	writeChildConfig(`{"context_windows": {"zai/glm-4.6": 0}}`)
	runFromChild(t, 300000)

	// (c) The workspace scope file beats both project files.
	require.NoError(t, os.WriteFile(filepath.Join(projectDataDir, "rush.json"), []byte(`{
		"context_windows": {"zai/glm-4.6": 500000}
	}`), 0o644))
	runFromChild(t, 500000)

	// (d) A global-slot file (here the home data slot) is never a project
	// override, even though the loader reads it and the project files set
	// no value for the model.
	for _, stale := range []string{
		filepath.Join(projectDataDir, "rush.json"), filepath.Join(projectDataDir, "rush.ktav"),
		filepath.Join(projectRoot, "rush.json"), filepath.Join(projectRoot, "rush.ktav"),
	} {
		_ = os.Remove(stale)
	}
	writeChildConfig(`{"context_windows": {"zai/other": 900000}}`)
	require.NoError(t, os.WriteFile(filepath.Join(projectRoot, "rush.json"), []byte(`{"context_windows": {"zai/other": 1}}`), 0o644))
	dataCfg := datadir.GlobalConfigData()
	require.NoError(t, os.MkdirAll(filepath.Dir(dataCfg), 0o755))
	require.NoError(t, os.WriteFile(dataCfg, []byte(`{"context_windows": {"zai/glm-4.6": 777777}}`), 0o644))
	resetOwnerStateFlags(t, ownerStateCmd)
	globalOut, globalErr := runModelsCmd(t, ownerStateCmd)
	require.NoError(t, globalErr)
	assert.NotContains(t, globalOut, "(project override)", "a global-slot value must not be labeled as a project override")
}
