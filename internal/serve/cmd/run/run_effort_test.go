package run

import (
	"os"
	"testing"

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
