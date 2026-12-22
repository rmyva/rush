package queuecmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch/logic"
	"github.com/spf13/cobra"
)

// batch_validate.go is the offline `rush batch validate` command (P1d1):
// it runs the same strict JSON/Ktav structural compiler the run/Add intakes
// use — parsing plus the P1 sibling binder the engine applies at admission —
// against a complete external spec, without creating an App, opening the
// batch database, binding a provider or touching the network. It checks
// structure only and never attests authority: a valid result says nothing
// about runtime admission, permissions, credentials or a served route.

var batchValidateCmd = &cobra.Command{
	Use:          "validate [FILE|-]",
	Short:        "Check a batch spec structure offline without running it",
	Args:         cobra.MaximumNArgs(1),
	RunE:         batchValidate,
	SilenceUsage: true,
	Long: `Validate a complete batch spec (JSON or Ktav, from a file or standard
input) offline: encoding, schema shape, task-leaf presence, P1 logic
members (id, needs, if), matrix expansion and the sibling dependency graph
— the same
structural admission the engine applies to a Submit event (its sibling
binder, mode/notify/on_fail validation and node limits), with the same
typed diagnostics (stable code, field path) and the same paths.

This command performs NO authority or admission checks: it never creates
an App, batch database, provider binding, permission prompt or
reservation, and it never attests that a validated spec may actually run.
A valid result means "structure valid; runtime admission not checked";
run and add still perform their full authenticated registry and policy
checks.`,
	Example: `rush batch validate -f spec.json
rush batch validate spec.json
rush batch validate jobs.ktav --json
rush batch validate - < spec.json`,
}

// NewBatchValidateCmdWithQuestions composes the fixture `validate` command
// used ONLY by tests: a fresh command reusing the production batchValidate
// with the fixture-only --questions flag registered. The default tree stays
// unchanged; validate opens no DB/App/store on any path.
func NewBatchValidateCmdWithQuestions(result *batchQuestionsFixtureResult) *cobra.Command {
	cmd := &cobra.Command{
		Use: "validate [FILE|-]", Short: "Check a batch spec structure offline without running it (fixture)",
		Args: cobra.MaximumNArgs(1), SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			if result != nil {
				cmd.SetContext(context.WithValue(cmd.Context(), batchQuestionsFixtureKey{}, result))
			}
			return batchValidate(cmd, args)
		},
	}
	cmd.Flags().StringP("spec", "f", "-", "BatchSpec JSON or Ktav file (default stdin)")
	cmd.Flags().Bool("json", false, "Emit structured JSON")
	cmd.Flags().String("questions", "", "Questions profile; only the value durable is accepted")
	return cmd
}

// batchValidateDiagnostic is the typed offline validation report.
type batchValidateDiagnostic struct {
	Valid   bool   `json:"valid"`
	Code    string `json:"code,omitempty"`
	Path    string `json:"path,omitempty"`
	Feature string `json:"feature,omitempty"`
	Offset  int    `json:"offset,omitempty"`
}

func batchValidate(cmd *cobra.Command, args []string) error {
	// Documented syntax `rush batch validate <file|->`: the positional
	// argument is the spec source; -f keeps working alongside it.
	if len(args) > 0 {
		if err := cmd.Flags().Set("spec", args[0]); err != nil {
			return err
		}
	}
	raw, err := decodeBatchSpecRaw(cmd)
	if err != nil {
		return renderBatchValidateDiagnostic(cmd, err)
	}
	spec, err := agent.ParseBatchExternalSpecJSONWithLogic(raw)
	if err != nil {
		return renderBatchValidateDiagnostic(cmd, err)
	}
	// Fixture-only questions-profile resolution (same contract as batchRun):
	// the declaration is read only after the strict parser accepted the
	// document; refusals are the typed exit-2 error, and a durable request
	// is recorded ONLY in the fixture's result struct. Success rendering is
	// unchanged and no DB/App/store is ever opened.
	decl, err := batchSpecResumableFromRaw(raw)
	if err != nil {
		return renderBatchValidateDiagnostic(cmd, err)
	}
	durable, err := resolveBatchQuestionsProfile(cmd, decl)
	if err != nil {
		return err
	}
	if durable {
		if fixture, ok := cmd.Context().Value(batchQuestionsFixtureKey{}).(*batchQuestionsFixtureResult); ok && fixture != nil {
			fixture.DurableRequested = true
		}
	}
	return renderBatchValidateDiagnostic(cmd, validateBatchSpecLogic(spec, durable))
}

func renderBatchValidateDiagnostic(cmd *cobra.Command, err error) error {
	j, _ := cmd.Flags().GetBool("json")
	if err == nil {
		if j {
			return json.NewEncoder(cmd.OutOrStdout()).Encode(batchValidateDiagnostic{Valid: true})
		}
		if _, err := fmt.Fprintln(cmd.OutOrStdout(), "valid"); err != nil {
			return err
		}
		_, err = fmt.Fprintln(cmd.OutOrStdout(), "structure valid; runtime admission not checked")
		return err
	}
	d := batchValidateDiagnostic{Valid: false, Code: "invalid_spec"}
	var diag *logic.Diagnostic
	if errors.As(err, &diag) {
		d.Code, d.Path, d.Feature, d.Offset = diag.Code, diag.Path, diag.Feature, diag.Offset
	}
	if j {
		// The diagnostic was rendered, but an invalid spec must still exit
		// nonzero: JSON output never downgrades a rejection to success. The
		// original error is wrapped so callers keep the typed
		// *logic.Diagnostic (errors.As) alongside the command-scoped message.
		if encErr := json.NewEncoder(cmd.OutOrStdout()).Encode(d); encErr != nil {
			return encErr
		}
		return fmt.Errorf("batch validate: %w", err)
	}
	if _, err := fmt.Fprintf(cmd.OutOrStdout(), "invalid code=%s path=%s offset=%d feature=%s\n", d.Code, d.Path, d.Offset, d.Feature); err != nil {
		return err
	}
	// Wrapped with %w so the typed *logic.Diagnostic survives for callers
	// using errors.As, in both text and JSON rendering paths.
	return fmt.Errorf("batch validate: %w", err)
}

// validateBatchSpecLogic runs the engine's whole-batch structural
// admission over the translated spec tree: an in-memory jobbatch.Engine is
// built with safe offline limits and the spec is applied as a Submit event.
// That is the exact code path runtime admission uses — the same build walk
// (children before parents), the same sibling binder, the same typed
// diagnostics and paths, and the same batch mode/notify/
// on_fail/limits validation — with no App, provider, database, network or
// executor involved: Apply of a Submit event only validates and installs
// nodes in memory.
func validateBatchSpecLogic(spec jobbatch.Spec, durable bool) error {
	if spec.Batch == nil {
		return errors.New("batch validate: spec must contain a batch root")
	}
	if !batchSpecHasLeaf(spec) {
		return &logic.Diagnostic{Code: "empty_tree", Path: "items"}
	}
	stampOfflineLeafKinds(spec)
	eng, err := jobbatch.NewEngine(jobbatch.Limits{MaxConcurrent: 1, MaxDepth: 33, MaxNodes: 65536})
	if err != nil {
		return err
	}
	submit := jobbatch.Event{Type: jobbatch.EventSubmit, Root: "R", Spec: spec}
	if durable {
		submit.Stamp = &jobbatch.AdmissionStamp{} // Marks the answer route only.
	}
	_, err = eng.Apply(submit)
	return err
}

// stampOfflineLeafKinds fills the executor-facing Kind the App pipeline
// stamps at translate time (the parser leaves it empty). The engine only
// requires a nonempty kind; offline validation uses a fixed safe value so
// nothing here depends on tool classification, permissions or the registry.
func stampOfflineLeafKinds(spec jobbatch.Spec) {
	if spec.Task != nil {
		if spec.Task.Kind == "" {
			spec.Task.Kind = "controlled"
		}
		return
	}
	if spec.Batch == nil {
		return
	}
	for i := range spec.Batch.Items {
		stampOfflineLeafKinds(spec.Batch.Items[i])
	}
}

func batchSpecHasLeaf(spec jobbatch.Spec) bool {
	if spec.Task != nil {
		return true
	}
	if spec.Batch == nil {
		return false
	}
	for _, child := range spec.Batch.Items {
		if batchSpecHasLeaf(child) {
			return true
		}
	}
	return false
}
