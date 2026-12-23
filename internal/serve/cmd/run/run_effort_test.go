package run

import (
	"encoding/json"
	"io"
	"net/http"
	"os"
	"sync"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

func TestParseRunModelEffort(t *testing.T) {
	tests := []struct {
		name, model, fastModel, effort                string
		wantModel, wantFastModel, wantEffort, wantErr string
	}{
		{name: "model only", model: "gpt-5", wantModel: "gpt-5"},
		{name: "provider qualified", model: "openai/gpt-5", wantModel: "openai/gpt-5"},
		{name: "provider-qualified suffix", model: "openai/gpt-5@high", wantModel: "openai/gpt-5", wantEffort: "high"},
		{name: "fast model suffix", fastModel: "openai/gpt-5@medium", wantFastModel: "openai/gpt-5", wantEffort: "medium"},
		{name: "model effort only suffix", model: "x@high", wantModel: "x", wantEffort: "high"},
		{name: "model service tier rejected", model: "openai-codex/gpt-6.2-sol@high/fast", wantErr: `--model value "openai-codex/gpt-6.2-sol@high/fast": rush run does not support a service tier suffix yet`},
		{name: "model tier only rejected", model: "x@/fast", wantErr: `--model value "x@/fast": rush run does not support a service tier suffix yet`},
		{name: "fast effort only suffix", fastModel: "x@high", wantFastModel: "x", wantEffort: "high"},
		{name: "fast model service tier rejected", fastModel: "openai-codex/gpt-6.2-sol@high/fast", wantErr: `--fast-model value "openai-codex/gpt-6.2-sol@high/fast": rush run does not support a service tier suffix yet`},
		{name: "fast model tier only rejected", fastModel: "x@/fast", wantErr: `--fast-model value "x@/fast": rush run does not support a service tier suffix yet`},
		{name: "conflict", model: "gpt-5@high", effort: "low", wantErr: `--model effort "high" conflicts with --effort "low"`},
		{name: "invalid model suffix before valid fast suffix", model: "gpt-5@bogus", fastModel: "gpt-4@low", wantErr: `--effort: invalid value "bogus" (allowed: low|medium|high)`},
		{name: "invalid fast suffix before valid model suffix", model: "gpt-5@low", fastModel: "gpt-4@bogus", wantErr: `--effort: invalid value "bogus" (allowed: low|medium|high)`},
		{name: "invalid explicit effort before conflict", model: "gpt-5@high", effort: "bogus", wantErr: `--effort: invalid value "bogus" (allowed: low|medium|high)`},
		{name: "equal flags", model: "gpt-5@high", effort: "high", wantModel: "gpt-5", wantEffort: "high"},
		{name: "unknown effort", model: "gpt-5@on", wantErr: `--effort: invalid value "on" (allowed: low|medium|high)`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			model, fastModel, effort, err := parseRunModelEffort(tc.model, tc.fastModel, tc.effort)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantModel, model)
			require.Equal(t, tc.wantFastModel, fastModel)
			require.Equal(t, tc.wantEffort, effort)
		})
	}
}

func TestRunFlagsModelEffortPopulateOverrides(t *testing.T) {
	cmd := NewRunCmd()
	require.NoError(t, cmd.ParseFlags([]string{"--model", "openai/gpt-5@high", "--fast-model", "zai/flash@high", "--effort", "high"}))
	overrides, err := runModelOverrides(cmd)
	require.NoError(t, err)
	require.Equal(t, "openai/gpt-5", overrides.SmartModel)
	require.Equal(t, "zai/flash", overrides.FastModel)
	require.Equal(t, "high", overrides.ReasoningEffort)
	require.Equal(t, "high", overrides.FastReasoningEffort)
}

func TestRunFlagsModelSuffixBuildsExactOverrides(t *testing.T) {
	cmd := NewRunCmd()
	require.NoError(t, cmd.ParseFlags([]string{"--model", "p/x@high"}))
	overrides, err := runModelOverrides(cmd)
	require.NoError(t, err)
	require.Equal(t, "p/x", overrides.SmartModel)
	require.Equal(t, "high", overrides.ReasoningEffort)
}

func TestRunEUsesModelEffortOverrides(t *testing.T) {
	cmd := NewRunCmd()
	require.NoError(t, cmd.Flags().Set("role", "smart"))
	require.NoError(t, cmd.Flags().Set("model", "openai/gpt-5@high"))
	require.NoError(t, cmd.Flags().Set("effort", "low"))

	err := cmd.RunE(cmd, nil)
	require.EqualError(t, err, `--model effort "high" conflicts with --effort "low"`)
}

func TestRunHelpModelEffortSyntax(t *testing.T) {
	cmd := NewRunCmd()
	modelFlag := cmd.Flags().Lookup("model")
	require.Contains(t, modelFlag.Usage, "@low|medium|high")
	fastFlag := cmd.Flags().Lookup("fast-model")
	require.Contains(t, fastFlag.Usage, "@low|medium|high")
	require.Contains(t, cmd.Long, "openai/gpt-5@high")
	docs, err := os.ReadFile("../../../../docs/run-model-effort.md")
	require.NoError(t, err)
	require.Contains(t, string(docs), "openai/gpt-5@high")
}

// ---- Lane RUN-EFFORT #467: model/effort overrides must reach the provider wire ----

func TestRunEModelEffortSuffixReachesProviderWire(t *testing.T) {
	// Production revert checks (one line each): drop the RunE hand-off
	// `smartModel, fastModel, effort = applyRunModelTargets(modelOverrides)`
	// (run.go) so the parsed --model/--fast-model/--effort overrides never
	// reach app.RunOverrides and the smart slot falls back to the configured
	// model without effort; or swap smart/fast in applyRunModelTargets; or
	// ignore the `effort = source.value` lift in parseRunModelEffort
	// (run_effort.go). Any of these leaves the first model request without
	// model "m" or without reasoning_effort "high" on the wire, failing the
	// handler's t.Errorf below.
	var once sync.Once
	provider := func(requestNo int32, _ string, w http.ResponseWriter, r *http.Request, body []byte) {
		once.Do(func() {
			var payload map[string]any
			if err := json.Unmarshal(body, &payload); err != nil {
				t.Errorf("decode provider request: %v", err)
				return
			}
			model, _ := payload["model"].(string)
			effort, _ := payload["reasoning_effort"].(string)
			if model != "m" {
				t.Errorf("first model request wire: model=%q, want \"m\"", model)
			}
			if effort != "high" {
				t.Errorf("first model request wire: reasoning_effort=%q, want \"high\" (the --model suffix effort must reach the provider)", effort)
			}
		})
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseChatChunk("c1", "answer")+sseFinishChunk("c1", "stop"))
	}
	runStopFixtureWithFlags(t, "", func(cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("role", "smart"))
		require.NoError(t, cmd.Flags().Set("model", "local/m@high"))
		require.NoError(t, cmd.Flags().Set("fast-model", "local/f@high"))
	}, provider)
}

func TestRunENoModelOverrideDefaultsWire(t *testing.T) {
	// Control for the wire test above: with NO model/effort flags the smart
	// slot resolves to the fixture's configured model "m" and no reasoning
	// effort is sent, so the assertions below are satisfiable by default.
	var once sync.Once
	provider := func(requestNo int32, _ string, w http.ResponseWriter, r *http.Request, body []byte) {
		once.Do(func() {
			var payload map[string]any
			if err := json.Unmarshal(body, &payload); err != nil {
				t.Errorf("decode provider request: %v", err)
				return
			}
			model, _ := payload["model"].(string)
			effort, _ := payload["reasoning_effort"].(string)
			if model != "m" {
				t.Errorf("first model request wire: model=%q, want \"m\"", model)
			}
			// The fixture model is reasoning-capable, so with NO effort flag
			// the run may fall back to the model's levels[0] ("low") — but it
			// must never send an explicit high without a flag (no override
			// leak: the whole point of this control).
			if effort == "high" {
				t.Errorf("first model request wire: reasoning_effort=%q, want no explicit high without a --model/--effort flag", effort)
			}
		})
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseChatChunk("c1", "answer")+sseFinishChunk("c1", "stop"))
	}
	runStopFixtureWithFlags(t, "", func(cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("role", "smart"))
	}, provider)
}

func TestRunERejectsInvalidEffort(t *testing.T) {
	// The --effort validation happens in runModelOverrides BEFORE any app
	// setup (cheap): an invalid value must refuse through RunE with the
	// exact flag-parse refusal text.
	cmd := NewRunCmd()
	require.NoError(t, cmd.Flags().Set("role", "smart"))
	require.NoError(t, cmd.Flags().Set("effort", "bogus"))
	err := cmd.RunE(cmd, nil)
	require.EqualError(t, err, `--effort: invalid value "bogus" (allowed: low|medium|high)`)
}
