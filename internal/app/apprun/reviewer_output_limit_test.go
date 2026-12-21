// RUSH-GUARD-REVIEW defect 2: the reviewer pass on zai/glm-5.4 failed on
// every lane run with "bad request: The max_tokens parameter is illegal.
// 限制数值范围[1,131072]". The output limit was chosen in
// internal/agent/coordinator_run.go from the operator's
// config.SelectedModel.MaxTokens (jsonschema maximum 200000) with no clamp
// against the model's real maximum output, and the catalog entry for
// glm-5.4 carried default_max_tokens 0 (no cap known). These tests pin the
// fixed behavior: the limit the reviewer request sends is always within
// [1, model max output].
package apprun_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"charm.land/catwalk/pkg/catwalk"
	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/app/apprun"
	"github.com/PHPCraftdream/rush/internal/app/apprun/review"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/config/providers/discover"
	"github.com/PHPCraftdream/rush/internal/kit/dev/testguard"
	"github.com/stretchr/testify/require"
)

// TestMain isolates global Rush state (testguard) so the real config.Load
// path below never resolves machine-global paths — datadir's
// assertTestGlobalStateIsolated panics in a test process without it.
func TestMain(m *testing.M) {
	testguard.Main(m)
}

// zaiMaxOutput is the real maximum output of the zai GLM API, from the
// provider's own rejection message: 限制数值范围[1,131072].
const zaiMaxOutput = 131072

// TestReviewerRequestLimitWithinZaiBounds builds the reviewer request's
// output limit for the real catalog/config entry of zai/glm-5.4: the
// discovered catalog model (default_max_tokens 0) overlaid with the
// documented facts, with an operator max_tokens set to the jsonschema
// maximum (internal/config/model/config.go:117 allows 200000).
func TestReviewerRequestLimitWithinZaiBounds(t *testing.T) {
	models := discover.ApplyModelFacts("zai", []catwalk.Model{{ID: "glm-5.4"}}, nil)
	var entry catwalk.Model
	for _, m := range models {
		if m.ID == "glm-5.4" {
			entry = m
		}
	}
	require.Equal(t, "glm-5.4", entry.ID)
	require.Equal(t, int64(zaiMaxOutput), entry.DefaultMaxTokens,
		"model_facts.go must give glm-5.4 its real maximum output")

	limit := agent.MaxOutputTokensFor(entry, 200000)
	require.GreaterOrEqual(t, limit, int64(1), "reviewer request limit must be >= 1")
	require.LessOrEqual(t, limit, int64(zaiMaxOutput),
		"reviewer request limit must be within zai's [1,131072] range (model_facts.go must give glm-5.4 its real cap)")
	require.Equal(t, int64(zaiMaxOutput), limit)
}

// TestReviewerRequestLimitNeverAboveModelCap is catalog-wide: for EVERY
// catalog model, the reviewer path never sends a limit above the model's
// own maximum output. Models without a known cap (0) pass the operator
// value through unchanged — still never 0 (0 means "omit the parameter").
//
// Before the fix this failed for glm-5.4 (cap unknown ⇒ 200000 sent) and
// for any model whose operator value exceeded the catalog cap, e.g. the
// gpt-6 family (cap 128000) and the small-cap CLI catalog entries.
func TestReviewerRequestLimitNeverAboveModelCap(t *testing.T) {
	catalog := []catwalk.Model{
		{ID: "glm-5.4"}, // zai, cap only via the facts row (131072)
		{ID: "gpt-6-luna", DefaultMaxTokens: 128000},
		{ID: "claude-small", DefaultMaxTokens: 1638}, // small-cap catalog entry
		{ID: "unknown-future-model"},                 // no cap known
	}
	type spec struct {
		id         string
		configured int64
		want       int64
	}
	cases := []spec{
		{"glm-5.4", 200000, zaiMaxOutput},
		{"gpt-6-luna", 200000, 128000},
		{"claude-small", 4096, 1638},
		{"unknown-future-model", 4096, 4096}, // no cap: pass through
	}
	for _, c := range cases {
		var entry catwalk.Model
		for _, m := range catalog {
			if m.ID == c.id {
				entry = m
			}
		}
		require.NotEmpty(t, entry.ID, "catalog entry %s missing", c.id)
		models := discover.ApplyModelFacts("zai", []catwalk.Model{entry}, nil)
		if entry.ID != "glm-5.4" {
			models = []catwalk.Model{entry}
		}
		limit := agent.MaxOutputTokensFor(models[0], c.configured)
		require.Positive(t, limit, "%s: a sent limit is never 0", c.id)
		if cap := models[0].DefaultMaxTokens; cap > 0 {
			require.LessOrEqual(t, limit, cap,
				"%s: reviewer limit %d above the model's own maximum output %d", c.id, limit, cap)
		}
		require.Equal(t, c.want, limit, "%s: clamped value", c.id)
	}
}

// TestReviewErrorEnvelopeWireShape pins the additive review_error field:
// omit-when-empty, and an envelope carrying only a verdict marshals
// byte-identically to the pre-field shape.
func TestReviewErrorEnvelopeWireShape(t *testing.T) {
	// Golden bytes: the pre-field shape of a verdict-only envelope. Adding
	// review_error with omitempty must not change a single byte here.
	want := `{"session_id":"","exit_reason":"","final_text":"","review_verdict":"pass","tool_calls":null,"usage":{"delta_tokens":0,"delta_cost_usd":0},"duration_ms":0}`

	env := review.RunResult{ReviewVerdict: "pass"}
	got, err := json.Marshal(env)
	require.NoError(t, err)
	require.Equal(t, want, string(got),
		"verdict-only envelope must marshal byte-identically to the pre-field shape")
	require.NotContains(t, string(got), "review_error")

	empty := review.RunResult{}
	out, err := json.Marshal(empty)
	require.NoError(t, err)
	require.NotContains(t, string(out), "review_error")
	require.NotContains(t, string(out), "review_verdict")

	failed := review.RunResult{ReviewVerdict: "error", ReviewError: "reviewer pass failed: boom"}
	out, err = json.Marshal(failed)
	require.NoError(t, err)
	require.Contains(t, string(out), `"review_error":"reviewer pass failed: boom"`)
}

// TestReviewerOutputLimitWarningAtRunStart pins the run-start warning
// (internal/app/apprun/gates.go ReviewerOutputLimitWarning). State is built
// through the REAL config loader (config.Load over an isolated
// RUSH_GLOBAL_DATA rush.json with network discovery disabled via
// config.WithDiscoveryProviders()) — the same path `rush run` uses — never
// a hand-built *config.Config: the loader is what applies the documented
// facts (DefaultMaxTokens 131072 on zai/glm-5.4), so this proves the
// warning fires against post-load state. The operator max_tokens 200000
// (the jsonschema maximum, internal/config/model/config.go:117) stays
// unclamped in cfg.Models — that raw configured value versus the clamp's
// reduced value is exactly what the warning reports.
func TestReviewerOutputLimitWarningAtRunStart(t *testing.T) {
	tmp := t.TempDir()
	workingDir := t.TempDir()
	t.Setenv("RUSH_GLOBAL_DATA", tmp)
	t.Setenv("RUSH_GLOBAL_CONFIG", tmp)
	t.Setenv("XDG_CONFIG_HOME", tmp)
	t.Setenv("XDG_DATA_HOME", tmp)
	t.Setenv("RUSH_PROVIDER_CACHE_ONLY", "1")
	config.ResetProviderCacheForTests()
	rushJSON := `{"providers":{"zai":{"type":"openai","api_key":"test-key","base_url":"https://reviewer-limit.test/v1","models":[{"id":"glm-5.4","name":"GLM-5.4"}]}},"models":{"reviewer":{"provider":"zai","model":"glm-5.4","max_tokens":200000}}}`
	require.NoError(t, os.WriteFile(filepath.Join(tmp, "rush.json"), []byte(rushJSON), 0o600))

	store, err := config.Load(workingDir, tmp, false, config.WithDiscoveryProviders())
	require.NoError(t, err)
	cfg := store.Config()

	// The loaded config really is the real-loader shape: the reviewer slot
	// carries the raw operator max_tokens and the zai catalog entry carries
	// the facts-applied cap.
	reviewer, ok := cfg.Models[config.SelectedModelTypeReviewer]
	require.True(t, ok, "loader must expose the configured reviewer slot")
	require.Equal(t, int64(200000), reviewer.MaxTokens)

	warning := apprun.ReviewerOutputLimitWarning(cfg)
	require.NotEmpty(t, warning, "configured 200000 above the 131072 cap must warn")
	require.Contains(t, warning, "glm-5.4")
	require.Contains(t, warning, "131072")
	require.Contains(t, warning, "reduced")

	// The warning derives its numbers from the SAME clamp the requests use.
	entry := reviewerEntry(t, cfg, "zai", "glm-5.4")
	require.Equal(t, int64(zaiMaxOutput), agent.MaxOutputTokensFor(entry, reviewer.MaxTokens))
	require.Equal(t, int64(zaiMaxOutput), agent.MaxOutputTokensFor(entry, 131072))

	// Within the cap: no warning. A fresh data dir (the loader persists a
	// Ktav generation beside rush.json, so rewriting the same file is not
	// the shape a fresh load sees).
	tmpWithin := t.TempDir()
	t.Setenv("RUSH_GLOBAL_DATA", tmpWithin)
	within := `{"providers":{"zai":{"type":"openai","api_key":"test-key","base_url":"https://reviewer-limit.test/v1","models":[{"id":"glm-5.4","name":"GLM-5.4"}]}},"models":{"reviewer":{"provider":"zai","model":"glm-5.4","max_tokens":131072}}}`
	require.NoError(t, os.WriteFile(filepath.Join(tmpWithin, "rush.json"), []byte(within), 0o600))
	store2, err := config.Load(workingDir, tmpWithin, false, config.WithDiscoveryProviders())
	require.NoError(t, err)
	require.Empty(t, apprun.ReviewerOutputLimitWarning(store2.Config()))
}

// reviewerEntry returns the loaded catalog entry for provider/model.
func reviewerEntry(t *testing.T, cfg *config.Config, provider, model string) catwalk.Model {
	t.Helper()
	providerCfg, ok := cfg.Providers.Get(provider)
	require.True(t, ok, "provider %s must be loaded", provider)
	for _, m := range providerCfg.Models {
		if m.ID == model {
			return m
		}
	}
	t.Fatalf("model %s/%s missing from the loaded catalog", provider, model)
	return catwalk.Model{}
}
