package run

import (
	"fmt"

	"github.com/PHPCraftdream/rush/internal/app"
	modelatoms "github.com/PHPCraftdream/rush/internal/serve/cmd/modelctl/models/atoms"
	"github.com/spf13/cobra"
)

// applyRunModelTargets lifts the parsed --model/--fast-model/--effort
// overrides out of app.RunOverrides into the RunE locals (seam for the
// model-effort lane).
func applyRunModelTargets(o app.RunOverrides) (string, string, string) {
	return o.SmartModel, o.FastModel, o.ReasoningEffort
}

func runModelOverrides(cmd *cobra.Command) (app.RunOverrides, error) {
	model, err := cmd.Flags().GetString("model")
	if err != nil {
		return app.RunOverrides{}, err
	}
	fastModel, err := cmd.Flags().GetString("fast-model")
	if err != nil {
		return app.RunOverrides{}, err
	}
	effort, err := cmd.Flags().GetString("effort")
	if err != nil {
		return app.RunOverrides{}, err
	}
	_, fastSuffix := modelatoms.SplitModelEffort(fastModel)
	fastEffort, _ := modelatoms.SplitEffortTier(fastSuffix)
	model, fastModel, effort, err = parseRunModelEffort(model, fastModel, effort)
	if err != nil {
		return app.RunOverrides{}, err
	}
	return app.RunOverrides{SmartModel: model, FastModel: fastModel, ReasoningEffort: effort, FastReasoningEffort: fastEffort}, nil
}

func parseRunModelEffort(model, fastModel, effort string) (string, string, string, error) {
	modelValue, fastModelValue := model, fastModel
	model, modelSuffix := modelatoms.SplitModelEffort(model)
	modelEffort, modelTier := modelatoms.SplitEffortTier(modelSuffix)
	fastModel, fastSuffix := modelatoms.SplitModelEffort(fastModel)
	fastEffort, fastTier := modelatoms.SplitEffortTier(fastSuffix)

	if modelTier != "" {
		return "", "", "", fmt.Errorf("--model value %q: rush run does not support a service tier suffix yet", modelValue)
	}
	if fastTier != "" {
		return "", "", "", fmt.Errorf("--fast-model value %q: rush run does not support a service tier suffix yet", fastModelValue)
	}

	if effort != "" {
		switch effort {
		case "low", "medium", "high":
		default:
			return "", "", "", fmt.Errorf("--effort: invalid value %q (allowed: low|medium|high)", effort)
		}
	}
	for _, source := range []struct{ flag, value string }{{"--model", modelEffort}, {"--fast-model", fastEffort}} {
		if source.value == "" {
			continue
		}
		switch source.value {
		case "low", "medium", "high":
		default:
			return "", "", "", fmt.Errorf("--effort: invalid value %q (allowed: low|medium|high)", source.value)
		}
	}
	if modelEffort != "" && fastEffort != "" && modelEffort != fastEffort {
		return "", "", "", fmt.Errorf("--model effort %q conflicts with --fast-model effort %q", modelEffort, fastEffort)
	}
	for _, source := range []struct{ flag, value string }{{"--model", modelEffort}, {"--fast-model", fastEffort}} {
		if source.value == "" {
			continue
		}
		if effort != "" && effort != source.value {
			return "", "", "", fmt.Errorf("%s effort %q conflicts with --effort %q", source.flag, source.value, effort)
		}
		effort = source.value
	}
	return model, fastModel, effort, nil
}
