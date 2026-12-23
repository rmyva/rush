package run

import (
	"fmt"

	"github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/config"
	modelatoms "github.com/PHPCraftdream/rush/internal/serve/cmd/modelctl/models/atoms"
	runfinish "github.com/PHPCraftdream/rush/internal/serve/cmd/run/finish"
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
	role, err := cmd.Flags().GetString("role")
	if err != nil {
		return app.RunOverrides{}, err
	}
	// RunE rejects a bad role itself.
	modelType, _ := runfinish.ValidateRunRole(role)
	_, fastSuffix := modelatoms.SplitModelEffort(fastModel)
	fastEffort, _ := modelatoms.SplitEffortTier(fastSuffix)
	model, fastModel, effort, err = parseRunModelEffort(model, fastModel, effort, modelType == config.SelectedModelTypeFast)
	if err != nil {
		return app.RunOverrides{}, err
	}
	return app.RunOverrides{SmartModel: model, FastModel: fastModel, ReasoningEffort: effort, FastReasoningEffort: fastEffort}, nil
}

// parseRunModelEffort returns the run's own effort; the --fast-model suffix
// counts towards it only on a fast run (fastRun).
func parseRunModelEffort(model, fastModel, effort string, fastRun bool) (string, string, string, error) {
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
	if !fastRun && fastModel == "" && fastEffort != "" {
		return "", "", "", fmt.Errorf("--fast-model value %q names no model for its effort; use --effort for this run", fastModelValue)
	}
	if fastRun && modelEffort != "" && fastEffort != "" && modelEffort != fastEffort {
		return "", "", "", fmt.Errorf("--model effort %q conflicts with --fast-model effort %q", modelEffort, fastEffort)
	}
	runSources := []struct{ flag, value string }{{"--model", modelEffort}}
	if fastRun {
		runSources = append(runSources, struct{ flag, value string }{"--fast-model", fastEffort})
	}
	for _, source := range runSources {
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
