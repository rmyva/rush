package queuecmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch/logic"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

func TestBatchSpecPreservesStandaloneRootDepth(t *testing.T) {
	t.Parallel()
	for _, format := range []string{"json", "ktav"} {
		for _, depth := range []int{0, 1, agent.DefaultAgentDepth, agent.MaxAgentDepthForResume} {
			t.Run(fmt.Sprintf("%s-%d", format, depth), func(t *testing.T) {
				t.Parallel()
				raw := fmt.Sprintf(`{"max_agent_depth":%d,"items":[{"tool":"agent","input":{"prompt":"p"}}]}`, depth)
				if format == "ktav" {
					raw = fmt.Sprintf("max_agent_depth: %d\nitems: [{ tool: agent, input: { prompt: p } }]\n", depth)
				}
				cmd := &cobra.Command{}
				cmd.Flags().String("spec", "-", "")
				cmd.SetIn(strings.NewReader(raw))
				spec, got, err := parseBatchSpecWithDepth(cmd)
				require.NoError(t, err)
				require.Equal(t, depth, got, "the standalone owner must use the explicit root budget")
				require.NotNil(t, spec.Batch)
				require.Len(t, spec.Batch.Items, 1)
				var payload agent.BatchCLITask
				require.NoError(t, json.Unmarshal(spec.Batch.Items[0].Task.Payload, &payload))
				require.NotNil(t, payload.AgentDepth)
				require.Equal(t, depth, *payload.AgentDepth, "the leaf carries the parent budget until child creation")
			})
		}
	}
}

func TestBatchSpecStandaloneDepthDefaultAndValidation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		raw     string
		invalid bool
	}{
		{name: "default", raw: `{"items":[]}`},
		{name: "negative", raw: `{"max_agent_depth":-1,"items":[]}`, invalid: true},
		{name: "over maximum", raw: `{"max_agent_depth":33,"items":[]}`, invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cmd := &cobra.Command{}
			cmd.Flags().String("spec", "-", "")
			cmd.SetIn(strings.NewReader(tc.raw))
			_, depth, err := parseBatchSpecWithDepth(cmd)
			if tc.invalid {
				require.ErrorContains(t, err, "between 0 and 32")
				return
			}
			require.NoError(t, err)
			require.Equal(t, agent.DefaultAgentDepth, depth)
		})
	}
}

// --- LOCAL-Q-C1 Goal 1: durable-questions intake (tri-state root resumable) ---

// intakeSpec renders a minimal valid spec carrying the given root resumable
// declaration ("", "true" or "false") in JSON or Ktav.
func intakeSpec(decl, format string) string {
	if format == "ktav" {
		line := ""
		if decl != "" {
			line = "resumable: " + decl + "\n"
		}
		return "mode: parallel\n" + line + "items: [\n { tool: view, input: { file_path: README.md } }\n]\n"
	}
	field := ""
	if decl != "" {
		field = `"resumable":` + decl + `,`
	}
	return `{"mode":"parallel",` + field + `"items":[{"tool":"view","input":{}}]}`
}

// runFixtureValidate executes the fixture-only validate command (production
// batchValidate plus the fixture-only --questions flag) against body.
func runFixtureValidate(t *testing.T, specName, body, questions string, flagOn bool) (string, *batchQuestionsFixtureResult, error) {
	t.Helper()
	result := &batchQuestionsFixtureResult{}
	cmd := NewBatchValidateCmdWithQuestions(result)
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	name := "-"
	if specName != "-" {
		name = filepath.Join(t.TempDir(), specName)
		require.NoError(t, os.WriteFile(name, []byte(body), 0o600))
	} else {
		cmd.SetIn(strings.NewReader(body))
	}
	require.NoError(t, cmd.Flags().Set("spec", name))
	if flagOn {
		// Setting an EMPTY value must still mark the flag changed: that is
		// the empty-value refusal cell.
		require.NoError(t, cmd.Flags().Set("questions", questions))
	}
	err := cmd.Execute()
	return out.String(), result, err
}

func requireQuestionsRefusal(t *testing.T, err error, wantReason string) {
	t.Helper()
	require.Error(t, err)
	var qe *batchQuestionsError
	require.True(t, errors.As(err, &qe), "expected typed batchQuestionsError, got %v", err)
	require.Equal(t, wantReason, qe.Error())
	require.Equal(t, 2, qe.ExitCode(), "refusals exit 2")
}

// TestResumeIntakeShapes is the parent for the durable-questions intake
// rules: the resolver truth table, the raw-parser placement rules, the
// no-flag control and the pure-offline guarantee.
func TestResumeIntakeShapes(t *testing.T) {
	t.Parallel()

	t.Run("flag", func(t *testing.T) {
		t.Parallel()
		cells := []struct {
			name      string
			flagValue string
			flagOn    bool
			decl      batchSpecResumable
			durable   bool
			refusal   string // literal reason, empty when accepted
		}{
			{"omitted-absent", "", false, resumableAbsent, false, ""},
			{"omitted-false", "", false, resumableDeclaredFalse, false, ""},
			{"omitted-true", "", false, resumableDeclaredTrue, true, ""},
			{"durable-absent", "durable", true, resumableAbsent, true, ""},
			{"durable-true", "durable", true, resumableDeclaredTrue, true, ""},
			{"durable-false-conflict", "durable", true, resumableDeclaredFalse, false, "invalid_spec: resumable conflicts with --questions=durable"},
			{"empty-value", "", true, resumableAbsent, false, `invalid_spec: invalid --questions value ""`},
			{"unknown-value", "soon", true, resumableAbsent, false, `invalid_spec: invalid --questions value "soon"`},
		}
		for _, cell := range cells {
			for _, format := range []string{"json", "ktav"} {
				for _, specFlag := range []string{"spec.json", "-"} {
					if format == "ktav" {
						specFlag = "spec.ktav"
					}
					name := fmt.Sprintf("%s/%s/%s", cell.name, format, map[string]string{"spec.json": "file", "-": "stdin"}[specFlag])
					t.Run(name, func(t *testing.T) {
						t.Parallel()
						// Pure resolver truth table, independent of encoding.
						profile, err := resolveQuestionsProfile(cell.flagValue, cell.flagOn, cell.decl)
						if cell.refusal != "" {
							requireQuestionsRefusal(t, err, cell.refusal)
							require.Equal(t, questionsProfileUnattended, profile)
						} else {
							require.NoError(t, err)
							want := questionsProfileUnattended
							if cell.durable {
								want = questionsProfileDurable
							}
							require.Equal(t, want, profile)
						}
						// End-to-end through the real fixture validate command
						// (production batchValidate + --questions flag), with
						// the declaration carried in the spec document itself.
						declText := ""
						switch cell.decl {
						case resumableDeclaredTrue:
							declText = "true"
						case resumableDeclaredFalse:
							declText = "false"
						}
						body := intakeSpec(declText, format)
						questions := ""
						if cell.flagOn {
							questions = cell.flagValue
						}
						out, result, err := runFixtureValidate(t, specFlag, body, questions, cell.flagOn)
						if cell.refusal != "" {
							requireQuestionsRefusal(t, err, cell.refusal)
							require.False(t, result.DurableRequested, "refused cells never request durable")
							return
						}
						require.NoError(t, err, out)
						require.Contains(t, out, "structure valid; runtime admission not checked")
						require.Equal(t, cell.durable, result.DurableRequested,
							"durable request is surfaced ONLY as the typed fixture field")
					})
				}
			}
		}
	})

	t.Run("parser", func(t *testing.T) {
		t.Parallel()
		leaf := `{"mode":"parallel","items":[{"tool":"view","resumable":true,"input":{}}]}`
		nested := `{"mode":"parallel","items":[{"mode":"parallel","resumable":true,"items":[{"tool":"view","input":{}}]}]}`
		for _, tc := range []struct {
			name, raw string
			code      string // expected typed diagnostic code; "trailing" pins the
			// decode-level refusal (a doubled root key reads as a second JSON
			// value and is refused before the walker's duplicate_field check).
		}{
			{"null", `{"mode":"parallel","resumable":null,"items":[{"tool":"view","input":{}}]}`, "invalid_null"},
			{"string", `{"mode":"parallel","resumable":"yes","items":[{"tool":"view","input":{}}]}`, "invalid_type"},
			{"duplicate", `{"mode":"parallel","resumable":true,"resumable":false,"items":[{"tool":"view","input":{}}]}`, "trailing"},
			{"wrong-case", `{"mode":"parallel","Resumable":true,"items":[{"tool":"view","input":{}}]}`, "wrong_case_field"},
			{"nested", nested, "invalid_placement"},
			{"leaf", leaf, "invalid_placement"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				cmd := &cobra.Command{}
				cmd.Flags().StringP("spec", "f", "-", "")
				cmd.SetIn(strings.NewReader(tc.raw))
				_, _, _, err := parseBatchSpecWithDepthAndResumable(cmd)
				require.Error(t, err)
				if tc.code == "trailing" {
					require.ErrorContains(t, err, "trailing JSON value")
					return
				}
				var d *logic.Diagnostic
				require.True(t, errors.As(err, &d), "expected typed diagnostic, got %v", err)
				require.Equal(t, tc.code, d.Code)
			})
		}
		for _, value := range []string{"true", "false"} {
			t.Run("add-wrapper-"+value, func(t *testing.T) {
				t.Parallel()
				raw := fmt.Sprintf(`{"items":[{"tool":"view","input":{}}],"resumable":%s}`, value)
				cmd := &cobra.Command{}
				cmd.Flags().StringP("spec", "f", "-", "")
				cmd.SetIn(strings.NewReader(raw))
				cmd.SetContext(context.Background())
				// The walker cannot distinguish a wrapper root from a run
				// root, so the document parses and the tri-state is present.
				_, _, decl, err := parseBatchSpecWithDepthAndResumable(cmd)
				require.NoError(t, err)
				if value == "true" {
					require.Equal(t, resumableDeclaredTrue, decl)
				} else {
					require.Equal(t, resumableDeclaredFalse, decl)
				}
				// batchAdd refuses ANY wrapper declaration (true OR false)
				// before the parser drops the wrapper. Fresh command/stdin:
				// the first parse above consumed the shared reader.
				addCmd := &cobra.Command{}
				addCmd.Flags().StringP("spec", "f", "-", "")
				addCmd.SetIn(strings.NewReader(raw))
				addCmd.SetContext(context.Background())
				addErr := batchAdd(addCmd, nil)
				requireQuestionsRefusal(t, addErr, "invalid_spec: invalid resumable placement")
			})
		}
		t.Run("opaque input resumable", func(t *testing.T) {
			t.Parallel()
			raw := `{"mode":"parallel","items":[{"tool":"view","input":{"resumable":true}}]}`
			cmd := &cobra.Command{}
			cmd.Flags().StringP("spec", "f", "-", "")
			cmd.SetIn(strings.NewReader(raw))
			_, _, decl, err := parseBatchSpecWithDepthAndResumable(cmd)
			require.NoError(t, err)
			require.Equal(t, resumableAbsent, decl, "opaque input payloads never count")
			fcmd := &cobra.Command{}
			fcmd.Flags().String("questions", "", "")
			require.NoError(t, fcmd.Flags().Set("questions", "durable"))
			durable, err := resolveBatchQuestionsProfile(fcmd, decl)
			require.NoError(t, err)
			require.True(t, durable)
		})
		t.Run("trailing data", func(t *testing.T) {
			t.Parallel()
			cmd := &cobra.Command{}
			cmd.Flags().StringP("spec", "f", "-", "")
			cmd.SetIn(strings.NewReader(`{"mode":"parallel","items":[{"tool":"view","input":{}}]} trailing`))
			_, _, _, err := parseBatchSpecWithDepthAndResumable(cmd)
			require.ErrorContains(t, err, "trailing")
		})
	})

	// Control: with the flag registered but omitted and no declaration, the
	// fixture command output is byte-identical to the plain command output —
	// on both a plain spec and a resumable:true spec (unattended either way).
	t.Run("control", func(t *testing.T) {
		t.Parallel()
		for _, decl := range []string{"", "true"} {
			name := "plain-spec"
			if decl != "" {
				name = "resumable-true-spec"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				body := intakeSpec(decl, "json")
				fixtureOut, plainResult, plainErr := runFixtureValidate(t, "-", body, "", false)
				require.NoError(t, plainErr, fixtureOut)
				require.Equal(t, decl == "true", plainResult.DurableRequested,
					"flag omitted + decl true still requests durable; otherwise unattended")
				plainOut, plainErr := runBatchValidate(t, "-", body, false)
				require.NoError(t, plainErr)
				require.Equal(t, plainOut, fixtureOut, "fixture output must equal plain command output")
			})
		}
	})

	// The DEFAULT NewBatchCmd tree registers no --questions flag anywhere.
	t.Run("default tree has no questions flag", func(t *testing.T) {
		t.Parallel()
		root := NewBatchCmd()
		for _, name := range []string{"run", "validate", "add"} {
			child := queueChild(t, root, name)
			require.Nil(t, child.Flags().Lookup("questions"),
				"the default %s command must not register --questions", name)
		}
	})
}

// TestResumeIntakeNoDatabaseSideEffects: validate never opens a store. It runs
// through the fixture command (which also resolves the questions profile) in an
// isolated environment and asserts neither the working directory nor the
// isolated data directory gains a database artifact. Not parallel: it isolates
// global config env and cwd (t.Setenv, t.Chdir).
func TestResumeIntakeNoDatabaseSideEffects(t *testing.T) {
	tmp := isolateConfigEnvForTests(t)
	t.Chdir(tmp)
	body := intakeSpec("true", "json")
	out, result, err := runFixtureValidate(t, "spec.json", body, "durable", true)
	require.NoError(t, err, out)
	require.True(t, result.DurableRequested)
	entries, readErr := os.ReadDir(tmp)
	require.NoError(t, readErr)
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	// Only the pre-existing fixture scaffolding (config, global-data) and
	// the spec file may exist: no .rush directory, no database artifact.
	require.ElementsMatch(t, []string{"config", "global-data"}, names,
		"validate must create no .rush dir or database artifact in its temp dir")
	for _, db := range []string{"rush.db", "rush_store_v1.db"} {
		require.NoFileExists(t, filepath.Join(tmp, "global-data", db), "validate must open no batch database")
		require.NoFileExists(t, filepath.Join(tmp, db))
	}
	// JSON mode keeps the machine-readable success shape {"valid":true}.
	jsonOut, jsonErr := runBatchValidate(t, "-", body, true)
	require.NoError(t, jsonErr, jsonOut)
	require.Contains(t, jsonOut, `"valid":true`)
}
