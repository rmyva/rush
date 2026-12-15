package modelctx

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"charm.land/catwalk/pkg/catwalk"
	"github.com/PHPCraftdream/rush/internal/agent/provider/cliprovider"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/sync/csync"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdtest"
	modelatoms "github.com/PHPCraftdream/rush/internal/serve/cmd/modelctl/models/atoms"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) {
	cmdkit.UseCommandLoadOptions(modelatoms.CommandLoadOptions)
	cmdtest.Main(m)
}

type ctxFixture struct {
	root, globalData, globalConfig, cwd, dataDir, localConfig string
}

const ctxFixtureSeed = `{"providers":{"ctxp":{"name":"Ctx Provider","type":"openai-compat","base_url":"http://127.0.0.1:1/v1","api_key":"test-key","models":[{"id":"ctx-model-1.5","name":"Ctx Model","context_window":128000,"default_max_tokens":8192}]}}}`

func newCtxFixture(t *testing.T) ctxFixture {
	t.Helper()
	config.ResetProviderCacheForTests()
	root, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	fx := ctxFixture{
		root:         root,
		globalData:   filepath.Join(root, "global-data"),
		globalConfig: filepath.Join(root, "global-config"),
		cwd:          filepath.Join(root, "workspace"),
		dataDir:      filepath.Join(root, "workspace", ".rush"),
		localConfig:  filepath.Join(root, "workspace", ".rush", "rush.json"),
	}
	for _, dir := range []string{
		fx.globalData, fx.globalConfig, fx.cwd, fx.dataDir,
		filepath.Join(root, "xdg-data"), filepath.Join(root, "xdg-config"),
		filepath.Join(root, "home"), filepath.Join(root, "userprofile"),
		filepath.Join(root, "localappdata"),
	} {
		require.NoError(t, os.MkdirAll(dir, 0o700))
	}
	t.Setenv("RUSH_GLOBAL_DATA", fx.globalData)
	t.Setenv("RUSH_GLOBAL_CONFIG", fx.globalConfig)
	t.Setenv("RUSH_GLOBAL_DIR", "")
	t.Setenv("RUSH_PROVIDER_CACHE_ONLY", "1")
	t.Setenv("XDG_DATA_HOME", filepath.Join(root, "xdg-data"))
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(root, "xdg-config"))
	t.Setenv("HOME", filepath.Join(root, "home"))
	t.Setenv("USERPROFILE", filepath.Join(root, "userprofile"))
	t.Setenv("LOCALAPPDATA", filepath.Join(root, "localappdata"))
	require.NoError(t, os.WriteFile(filepath.Join(fx.globalData, "rush.json"), []byte(ctxFixtureSeed), 0o600))
	t.Chdir(fx.cwd)
	return fx
}

func runCtxCmd(t *testing.T, fx ctxFixture, cmd *cobra.Command, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	if cmd.Flags().Lookup("debug") == nil {
		cmd.Flags().Bool("debug", false, "")
	}
	if cmd.Flags().Lookup("data-dir") == nil {
		cmd.Flags().String("data-dir", "", "")
	}
	require.NoError(t, cmd.Flags().Set("data-dir", fx.dataDir))
	require.NoError(t, cmd.ParseFlags(args))
	var runErr error
	stdout, stderr = cmdtest.CaptureStdoutAndStderr(t, func() {
		runErr = cmd.RunE(cmd, cmd.Flags().Args())
	})
	return stdout, stderr, runErr
}

func loadCtxStore(t *testing.T, fx ctxFixture) *config.ConfigStore {
	t.Helper()
	store, err := config.Init(fx.cwd, fx.dataDir, false, config.WithCLIModels(cliprovider.AvailableCLIModels))
	require.NoError(t, err)
	return store
}

func writeCtxGlobal(t *testing.T, fx ctxFixture, body string) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(fx.globalData, "rush.json"), []byte(body), 0o600))
}

func TestParseContextWindowSize(t *testing.T) {
	valid := map[string]int64{
		"200000": 200_000,
		"200k":   200_000,
		"200K":   200_000,
		"1M":     1_000_000,
		"2m":     2_000_000,
	}
	for in, want := range valid {
		got, err := parseContextWindowSize(in)
		require.NoError(t, err, in)
		require.Equal(t, want, got, in)
	}
	for _, in := range []string{"", "abc", "1.5k", "12x"} {
		_, err := parseContextWindowSize(in)
		require.Error(t, err, in)
		assert.Contains(t, err.Error(), "invalid context window size")
	}
}

func TestValidateContextWindowOverride(t *testing.T) {
	require.NoError(t, config.ValidateContextWindowOverride(200_000, 8_192))
	require.ErrorContains(t, config.ValidateContextWindowOverride(0, 8_192), "must be positive")
	require.ErrorContains(t, config.ValidateContextWindowOverride(-10, 8_192), "must be positive")
	require.ErrorContains(t, config.ValidateContextWindowOverride(10_000_001, 8_192), "exceeds the maximum")
	require.ErrorContains(t, config.ValidateContextWindowOverride(4_000, 8_192), "default_max_tokens")
}

func TestContextShow_ProjectRootRushJSONSource(t *testing.T) {
	cmdtest.KtavGateOn(t)
	fx := newCtxFixture(t)
	projectConfig := filepath.Join(fx.cwd, "rush.json")
	require.NoError(t, os.WriteFile(projectConfig, []byte(`{"context_windows":{"ctxp/ctx-model-1.5":300000}}`), 0o600))

	store := loadCtxStore(t, fx)
	require.FileExists(t, filepath.Join(fx.cwd, "rush.ktav"), "Ktav migration should make the project-root config active")
	window, source, _, err := store.ResolveModelContextWindow("ctxp", "ctx-model-1.5")
	require.NoError(t, err)
	assert.Equal(t, int64(300_000), window)
	assert.Equal(t, config.ContextWindowSourceLocal, source)

	stdout, _, err := runCtxCmd(t, fx, NewContextShowCmd(), "ctxp/ctx-model-1.5")
	require.NoError(t, err)
	assert.Contains(t, stdout, "300000 tokens (project override)")
	stdout, _, err = runCtxCmd(t, fx, NewContextShowCmd(), "--json", "ctxp/ctx-model-1.5")
	require.NoError(t, err)
	var doc struct {
		Model contextWindowEntry `json:"model"`
	}
	require.NoError(t, json.Unmarshal([]byte(stdout), &doc))
	assert.Equal(t, config.ContextWindowSourceLocal, doc.Model.Source)
	assert.Contains(t, doc.Model.SourceDetail, "project override")
}

func TestResolveContextWindowPrecedence(t *testing.T) {
	tests := []struct {
		name                   string
		provider, providerType string
		catalog, discovered    int64
		global, local          int64
		want                   int64
		wantSource             string
	}{
		{"catalog default", "ctxp", "openai-compat", 128_000, 0, 0, 0, 128_000, config.ContextWindowSourceCatalog},
		{"discovered", "ctxp", "openai-compat", 128_000, 192_000, 0, 0, 192_000, config.ContextWindowSourceDiscovered},
		{"global override", "ctxp", "openai-compat", 128_000, 192_000, 200_000, 0, 200_000, config.ContextWindowSourceGlobal},
		{"project root override", "ctxp", "openai-compat", 128_000, 192_000, 0, 300_000, 300_000, config.ContextWindowSourceLocal},
		{"workspace data override", "ctxp", "openai-compat", 128_000, 192_000, 200_000, 300_000, 300_000, config.ContextWindowSourceLocal},
		{"local cli provider", "local-cli", "cli", 1_000_000, 2_000_000, 200_000, 300_000, 1_000_000, config.ContextWindowSourceCLI},
	}
	for _, tc := range tests {
		got, source := config.ResolveContextWindowLayers(tc.provider, tc.providerType, "m", tc.catalog, tc.discovered, tc.global, tc.local)
		require.Equal(t, tc.want, got, tc.name)
		require.Equal(t, tc.wantSource, source, tc.name)
	}
}

func TestResolveModelArg_AcceptsAtomModelAndProviderModel(t *testing.T) {
	cfg := &config.Config{Providers: csync.NewMap[string, config.ProviderConfig]()}
	cfg.Providers.Set("ctxp", config.ProviderConfig{ID: "ctxp", Models: []catwalk.Model{{ID: "ctx-model-1.5"}}})

	// The atom form resolves from the registry; raw and bare forms resolve
	// through the configured provider map.
	atom, known, err := resolveModelArg(cfg, "glm4_6")
	require.NoError(t, err)
	require.True(t, known)
	require.Equal(t, "zai", atom.Provider)
	require.Equal(t, "glm-4.6", atom.Model)

	byModel, known, err := resolveModelArg(cfg, "ctx-model-1.5")
	require.NoError(t, err)
	require.True(t, known)
	require.Equal(t, "ctxp", byModel.Provider)
	require.Equal(t, "ctx-model-1.5", byModel.Model)

	bySlash, known, err := resolveModelArg(cfg, "ctxp/ctx-model-1.5")
	require.NoError(t, err)
	require.True(t, known)
	require.Equal(t, "ctxp", bySlash.Provider)
	require.Equal(t, "ctx-model-1.5", bySlash.Model)
}

func TestContextSet_RejectsUnknownModelWithoutWriting(t *testing.T) {
	fx := newCtxFixture(t)
	globalPath := filepath.Join(fx.globalData, "rush.json")
	before, err := os.ReadFile(globalPath)
	require.NoError(t, err)

	_, _, err = runCtxCmd(t, fx, NewContextSetCmd(), "ctxp/not-in-list", "200k")
	require.Error(t, err)
	assert.Contains(t, err.Error(), `model "not-in-list" is not in provider model list`)
	assert.Contains(t, err.Error(), "providers.ctxp.models")

	after, err := os.ReadFile(globalPath)
	require.NoError(t, err)
	assert.Equal(t, string(before), string(after), "unknown model must not write config")
}

func TestContextSetAndUnset_ResolvedWindow(t *testing.T) {
	fx := newCtxFixture(t)
	globalPath := filepath.Join(fx.globalData, "rush.json")

	stdout, _, err := runCtxCmd(t, fx, NewContextShowCmd(), "ctxp/ctx-model-1.5")
	require.NoError(t, err)
	assert.Contains(t, stdout, "128000")
	assert.Contains(t, stdout, "catalog default")

	_, stderr, err := runCtxCmd(t, fx, NewContextSetCmd(), "ctxp/ctx-model-1.5", "200k")
	require.NoError(t, err)
	assert.Contains(t, stderr, "200000")
	data, err := os.ReadFile(globalPath)
	require.NoError(t, err)
	assert.Contains(t, string(data), `"ctxp/ctx-model-1.5"`)

	store := loadCtxStore(t, fx)
	model := store.Config().GetModel("ctxp", "ctx-model-1.5")
	require.NotNil(t, model)
	require.Equal(t, int64(200_000), model.ContextWindow)
	pc, ok := store.Config().Providers.Get("ctxp")
	require.True(t, ok)
	require.Equal(t, int64(200_000), pc.Models[0].ContextWindow)

	stdout, _, err = runCtxCmd(t, fx, NewContextShowCmd(), "ctxp/ctx-model-1.5")
	require.NoError(t, err)
	assert.Contains(t, stdout, "200000")
	assert.Contains(t, stdout, "200k")
	assert.Contains(t, stdout, "user override in global config")

	_, _, err = runCtxCmd(t, fx, NewContextUnsetCmd(), "ctxp/ctx-model-1.5")
	require.NoError(t, err)
	store = loadCtxStore(t, fx)
	model = store.Config().GetModel("ctxp", "ctx-model-1.5")
	require.NotNil(t, model)
	require.Equal(t, int64(128_000), model.ContextWindow, "unset must restore the catalog window")
	pc, ok = store.Config().Providers.Get("ctxp")
	require.True(t, ok)
	require.Equal(t, int64(128_000), pc.Models[0].ContextWindow)

	stdout, _, err = runCtxCmd(t, fx, NewContextShowCmd(), "ctxp/ctx-model-1.5")
	require.NoError(t, err)
	assert.Contains(t, stdout, "128000")
	assert.Contains(t, stdout, "catalog default")
	data, err = os.ReadFile(globalPath)
	require.NoError(t, err)
	assert.NotContains(t, string(data), `"context_windows"`)
}

func TestContextSet_LocalScopeOverridesGlobal(t *testing.T) {
	fx := newCtxFixture(t)
	require.NoError(t, os.WriteFile(fx.localConfig, []byte(`{"models":{"smart":{"provider":"ctxp","model":"ctx-model-1.5"}}}`), 0o600))

	_, _, err := runCtxCmd(t, fx, NewContextSetCmd(), "ctxp/ctx-model-1.5", "200k")
	require.NoError(t, err)
	_, _, err = runCtxCmd(t, fx, NewContextSetCmd(), "--local", "ctxp/ctx-model-1.5", "300k")
	require.NoError(t, err)

	store := loadCtxStore(t, fx)
	require.Equal(t, int64(300_000), store.Config().GetModel("ctxp", "ctx-model-1.5").ContextWindow)
	stdout, _, err := runCtxCmd(t, fx, NewContextShowCmd(), "--json", "ctxp/ctx-model-1.5")
	require.NoError(t, err)
	var doc struct {
		Model contextWindowEntry `json:"model"`
	}
	require.NoError(t, json.Unmarshal([]byte(stdout), &doc))
	assert.Equal(t, int64(300_000), doc.Model.ContextWindow)
	assert.Equal(t, config.ContextWindowSourceLocal, doc.Model.Source)
	assert.Contains(t, doc.Model.SourceDetail, "project override")

	_, _, err = runCtxCmd(t, fx, NewContextUnsetCmd(), "--local", "ctxp/ctx-model-1.5")
	require.NoError(t, err)
	store = loadCtxStore(t, fx)
	require.Equal(t, int64(200_000), store.Config().GetModel("ctxp", "ctx-model-1.5").ContextWindow,
		"removing the project override falls back to the global override")
	stdout, _, err = runCtxCmd(t, fx, NewContextShowCmd(), "ctxp/ctx-model-1.5")
	require.NoError(t, err)
	assert.Contains(t, stdout, "user override in global config")
}

func TestContextSet_RejectsInvalidSizes(t *testing.T) {
	fx := newCtxFixture(t)
	globalPath := filepath.Join(fx.globalData, "rush.json")
	before, err := os.ReadFile(globalPath)
	require.NoError(t, err)

	tests := []struct {
		name    string
		args    []string
		wantErr string
	}{
		{"zero", []string{"ctxp/ctx-model-1.5", "0"}, "must be positive"},
		{"negative", []string{"--", "ctxp/ctx-model-1.5", "-100"}, "must be positive"},
		{"non-numeric", []string{"ctxp/ctx-model-1.5", "abc"}, "invalid context window size"},
		{"decimal", []string{"ctxp/ctx-model-1.5", "1.5k"}, "invalid context window size"},
		{"above max", []string{"ctxp/ctx-model-1.5", "11M"}, "exceeds the maximum"},
		{"below default max tokens", []string{"ctxp/ctx-model-1.5", "4k"}, "default_max_tokens"},
	}
	for _, tc := range tests {
		_, _, err := runCtxCmd(t, fx, NewContextSetCmd(), tc.args...)
		require.Error(t, err, tc.name)
		assert.Contains(t, err.Error(), tc.wantErr, tc.name)
	}
	after, err := os.ReadFile(globalPath)
	require.NoError(t, err)
	assert.Equal(t, string(before), string(after), "rejected sizes must not write config")
}

func TestContextShow_RoleSlots(t *testing.T) {
	fx := newCtxFixture(t)
	_, _, err := runCtxCmd(t, fx, NewContextSetCmd(), "ctxp/ctx-model-1.5", "200k")
	require.NoError(t, err)

	stdout, _, err := runCtxCmd(t, fx, NewContextShowCmd())
	require.NoError(t, err)
	for _, want := range []string{"smart", "fast", "worker", "reviewer", "(not set)", "user override in global config"} {
		assert.Contains(t, stdout, want)
	}

	stdout, _, err = runCtxCmd(t, fx, NewContextShowCmd(), "--json")
	require.NoError(t, err)
	var doc struct {
		Slots map[string]json.RawMessage `json:"slots"`
	}
	require.NoError(t, json.Unmarshal([]byte(stdout), &doc))
	for _, slot := range []string{"smart", "fast", "worker", "reviewer"} {
		assert.Contains(t, doc.Slots, slot)
	}
	assert.Equal(t, "null", string(doc.Slots["worker"]))
	assert.Contains(t, string(doc.Slots["smart"]), `"context_window":200000`)
}

func TestContextShow_LocalCLIOverrideHasNoEffect(t *testing.T) {
	prev := cliprovider.AvailableFunc
	cliprovider.AvailableFunc = func() []cliprovider.CLISpec {
		return []cliprovider.CLISpec{{ModelID: "cli-claude-fable-5", ModelName: "Claude Fable 5", ContextWindow: 1_000_000}}
	}
	t.Cleanup(func() { cliprovider.AvailableFunc = prev })

	fx := newCtxFixture(t)
	_, stderr, err := runCtxCmd(t, fx, NewContextSetCmd(), "local-cli/cli-claude-fable-5", "200k")
	require.NoError(t, err)
	assert.Contains(t, stderr, "no effect")

	store := loadCtxStore(t, fx)
	model := store.Config().GetModel("local-cli", "cli-claude-fable-5")
	require.NotNil(t, model)
	require.Equal(t, int64(1_000_000), model.ContextWindow, "local CLI window must ignore the override")

	stdout, _, err := runCtxCmd(t, fx, NewContextShowCmd(), "local-cli/cli-claude-fable-5")
	require.NoError(t, err)
	assert.Contains(t, stdout, "1000000")
	assert.Contains(t, stdout, "decided by the claude CLI")
	assert.Contains(t, stdout, "the override has no effect")

	stdout, _, err = runCtxCmd(t, fx, NewContextShowCmd(), "--json", "local-cli/cli-claude-fable-5")
	require.NoError(t, err)
	var doc struct {
		Model contextWindowEntry `json:"model"`
	}
	require.NoError(t, json.Unmarshal([]byte(stdout), &doc))
	assert.Equal(t, int64(1_000_000), doc.Model.ContextWindow)
	assert.Equal(t, config.ContextWindowSourceCLI, doc.Model.Source)
	assert.True(t, doc.Model.LocalCLI)
}

func TestContextRefresh_DiscoversCachesAndResolves(t *testing.T) {
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		require.Equal(t, "Bearer test-key", r.Header.Get("Authorization"))
		_ = json.NewEncoder(w).Encode(map[string]any{"data": []map[string]any{{
			"id":           "subq-savant-1.4-free",
			"display_name": "Subq Savant",
			"limit":        map[string]any{"context": 4194304, "output": 8192},
		}}})
	}))
	defer server.Close()
	fx := newCtxFixture(t)
	writeCtxGlobal(t, fx, fmt.Sprintf(`{"providers":{"opencode-go":{"name":"OpenCode Go","type":"openai-compat","base_url":%q,"api_key":"test-key","models":[{"id":"subq-savant-1.4-free","name":"Subq Savant","context_window":128000,"default_max_tokens":8192}]}},"models":{"smart":{"provider":"opencode-go","model":"subq-savant-1.4-free"},"fast":{"provider":"opencode-go","model":"subq-savant-1.4-free"},"worker":{"provider":"opencode-go","model":"subq-savant-1.4-free"},"reviewer":{"provider":"opencode-go","model":"subq-savant-1.4-free"}}}`, server.URL))
	t.Cleanup(config.SetModelVerifyOnlineForTests(true))

	stdout, _, err := runCtxCmd(t, fx, NewContextShowCmd(), "opencode-go/subq-savant-1.4-free")
	require.NoError(t, err)
	assert.Contains(t, stdout, "128000 tokens (catalog default)")

	stdout, _, err = runCtxCmd(t, fx, NewContextRefreshCmd(), "opencode-go/subq-savant-1.4-free")
	require.NoError(t, err)
	assert.Contains(t, stdout, "4194304 tokens (discovered from provider)")
	assert.Contains(t, stdout, "fetched_at ")
	require.Equal(t, 1, requests)

	stdout, _, err = runCtxCmd(t, fx, NewContextShowCmd(), "opencode-go/subq-savant-1.4-free")
	require.NoError(t, err)
	assert.Contains(t, stdout, "4194304 tokens (discovered from provider)")
	assert.Contains(t, stdout, "fetched_at ")

	stdout, _, err = runCtxCmd(t, fx, NewContextShowCmd(), "--json", "opencode-go/subq-savant-1.4-free")
	require.NoError(t, err)
	var doc struct {
		Model contextWindowEntry `json:"model"`
	}
	require.NoError(t, json.Unmarshal([]byte(stdout), &doc))
	assert.Equal(t, int64(4194304), doc.Model.ContextWindow)
	assert.Equal(t, config.ContextWindowSourceDiscovered, doc.Model.Source)
	assert.Equal(t, "discovered from provider", doc.Model.SourceDetail)
	assert.NotEmpty(t, doc.Model.FetchedAt)

	store := loadCtxStore(t, fx)
	model := store.Config().GetModel("opencode-go", "subq-savant-1.4-free")
	require.NotNil(t, model)
	require.Equal(t, int64(4194304), model.ContextWindow)

	_, _, err = runCtxCmd(t, fx, NewContextSetCmd(), "opencode-go/subq-savant-1.4-free", "200k")
	require.NoError(t, err)
	stdout, _, err = runCtxCmd(t, fx, NewContextShowCmd(), "opencode-go/subq-savant-1.4-free")
	require.NoError(t, err)
	assert.Contains(t, stdout, "200000 tokens (user override in global config)")
	store = loadCtxStore(t, fx)
	require.Equal(t, int64(200000), store.Config().GetModel("opencode-go", "subq-savant-1.4-free").ContextWindow)

	_, _, err = runCtxCmd(t, fx, NewContextUnsetCmd(), "opencode-go/subq-savant-1.4-free")
	require.NoError(t, err)
	stdout, _, err = runCtxCmd(t, fx, NewContextShowCmd(), "opencode-go/subq-savant-1.4-free")
	require.NoError(t, err)
	assert.Contains(t, stdout, "4194304 tokens (discovered from provider)")
	store = loadCtxStore(t, fx)
	require.Equal(t, int64(4194304), store.Config().GetModel("opencode-go", "subq-savant-1.4-free").ContextWindow)
}

func TestContextRefresh_NoReportedWindowDoesNotInvent(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"data":[{"id":"ctx-model-1.5","name":"Ctx Model"}]}`))
	}))
	defer server.Close()
	fx := newCtxFixture(t)
	writeCtxGlobal(t, fx, fmt.Sprintf(`{"providers":{"ctxp":{"name":"Ctx Provider","type":"openai-compat","base_url":%q,"api_key":"test-key","models":[{"id":"ctx-model-1.5","name":"Ctx Model","context_window":128000,"default_max_tokens":8192}]}}}`, server.URL))
	t.Cleanup(config.SetModelVerifyOnlineForTests(true))

	_, _, err := runCtxCmd(t, fx, NewContextRefreshCmd(), "ctxp/ctx-model-1.5")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "did not report a context window")
	assert.Contains(t, err.Error(), "rush models context set")

	stdout, _, err := runCtxCmd(t, fx, NewContextShowCmd(), "ctxp/ctx-model-1.5")
	require.NoError(t, err)
	assert.Contains(t, stdout, "128000 tokens (catalog default)")
	assert.NotContains(t, stdout, "discovered from provider")
}

func TestContextRefresh_CacheOnlyDoesNotRequest(t *testing.T) {
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests++ }))
	defer server.Close()
	fx := newCtxFixture(t)
	writeCtxGlobal(t, fx, fmt.Sprintf(`{"providers":{"ctxp":{"name":"Ctx Provider","type":"openai-compat","base_url":%q,"api_key":"test-key","models":[{"id":"ctx-model-1.5","name":"Ctx Model","context_window":128000,"default_max_tokens":8192}]}}}`, server.URL))

	_, _, err := runCtxCmd(t, fx, NewContextRefreshCmd(), "ctxp/ctx-model-1.5")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cache-only")
	require.Zero(t, requests)
}

func TestContextRefresh_AllSlots(t *testing.T) {
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests++
		_, _ = w.Write([]byte(`{"data":[{"id":"model-a","context_window":200000},{"id":"model-b","context_window":400000}]}`))
	}))
	defer server.Close()
	fx := newCtxFixture(t)
	writeCtxGlobal(t, fx, fmt.Sprintf(`{"providers":{"ctxp":{"name":"Ctx Provider","type":"openai-compat","base_url":%q,"api_key":"test-key","models":[{"id":"model-a","context_window":100000,"default_max_tokens":4096},{"id":"model-b","context_window":100000,"default_max_tokens":4096}]}},"models":{"smart":{"provider":"ctxp","model":"model-a"},"fast":{"provider":"ctxp","model":"model-b"},"worker":{"provider":"ctxp","model":"model-a"}}}`, server.URL))
	t.Cleanup(config.SetModelVerifyOnlineForTests(true))

	stdout, _, err := runCtxCmd(t, fx, NewContextRefreshCmd(), "--all-slots")
	require.NoError(t, err)
	assert.Contains(t, stdout, "smart: ctxp/model-a: 200000 tokens (discovered from provider)")
	assert.Contains(t, stdout, "fast: ctxp/model-b: 400000 tokens (discovered from provider)")
	assert.Contains(t, stdout, "worker: ctxp/model-a: 200000 tokens (discovered from provider)")
	assert.NotContains(t, stdout, "reviewer:")
	require.Equal(t, 1, requests, "one fetch must cover all roles of the same provider")

	_, _, err = runCtxCmd(t, fx, NewContextRefreshCmd())
	require.Error(t, err)
	_, _, err = runCtxCmd(t, fx, NewContextRefreshCmd(), "--all-slots", "ctxp/model-a")
	require.Error(t, err)
}
