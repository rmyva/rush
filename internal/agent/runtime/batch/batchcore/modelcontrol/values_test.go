package modelcontrol

import (
	"encoding/json"
	"testing"

	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch/logic"
	"github.com/stretchr/testify/require"
)

// Fails if the model build drops inputs or outputs, or if the rows an attach
// compares stop matching what the submit stores (the retry is then refused, or
// a changed value attaches to the old root).
func TestModelValuesBuildAndAttachRows(t *testing.T) {
	p, c, gate := "p", "c", "needs.p.outputs.kind == inputs.wanted"
	outputs := `{"kind":{"type":"string","source":"resource_type"}}`
	raw := Spec{Mode: "parallel", Inputs: json.RawMessage(`{"wanted":"skill"}`), Items: []Item{
		{Tool: "view", ID: &p, Outputs: json.RawMessage(outputs), Input: json.RawMessage(`{}`)},
		{Tool: "view", ID: &c, Needs: []string{"p"}, If: &gate, Input: json.RawMessage(`{}`)},
	}}
	spec, err := BuildSpec(raw, 1, SpecDeps{
		HasRegistry: true, MaxDepth: 8, MaxNodes: 256,
		Measure: func(s []jobbatch.Spec) (int, int, error) { return 1, len(s), nil },
		BuildLeaf: func(it Item, _ string, _ int) (*jobbatch.TaskSpec, error) {
			return &jobbatch.TaskSpec{Kind: "generic", Payload: it.Input}, nil
		},
	})
	require.NoError(t, err)
	canonical := `{"kind":{"source":"resource_type","type":"string"}}`
	require.Equal(t, `{"wanted":"skill"}`, spec.Batch.Inputs)
	require.Equal(t, canonical, spec.Batch.Items[0].Task.Outputs)

	// The engine accepts the built tree and records the same declarations.
	engine, err := jobbatch.NewEngine(jobbatch.Limits{MaxConcurrent: 1, MaxDepth: 8, MaxNodes: 16})
	require.NoError(t, err)
	tr, err := engine.Apply(jobbatch.Event{Type: jobbatch.EventSubmit, Root: "r", Spec: spec})
	require.NoError(t, err)
	require.Len(t, tr.Logic.Definitions, 3)

	rows := requestedSubmitLogicDefs("r", raw)
	require.Len(t, rows, 3)
	stored := map[string][2]string{}
	for _, row := range rows {
		stored[row.NodeID] = [2]string{row.Outputs, row.Inputs}
	}
	for _, record := range tr.Logic.Definitions {
		require.Equal(t, [2]string{record.Outputs, record.Inputs}, stored[string(record.Node)], record.Node)
	}
}

// Fails if the raw gate keeps refusing inputs or outputs, or stops checking
// their placement and null.
func TestModelValuesRawGate(t *testing.T) {
	call := func(spec string) error { return CheckModelCallLogic("batch_run", `{"spec":`+spec+`}`) }
	require.NoError(t, call(`{"mode":"parallel","inputs":{"a":1},"items":[{"id":"p","tool":"view","input":{},"outputs":{}}]}`))
	for spec, code := range map[string]string{
		`{"mode":"parallel","inputs":null,"items":[]}`:                            "invalid_null",
		`{"mode":"parallel","items":[{"tool":"view","inputs":{"a":1}}]}`:          "invalid_placement",
		`{"mode":"parallel","items":[{"batch":{"mode":"parallel","inputs":{}}}]}`: "invalid_placement",
		`{"mode":"parallel","outputs":{},"items":[]}`:                             "invalid_placement",
		`{"mode":"parallel","items":[{"tool":"view","outputs":[]}]}`:              "invalid_type",
		`{"mode":"parallel","items":[{"tool":"view","Outputs":{}}]}`:              "wrong_case_field",
	} {
		var d *logic.Diagnostic
		require.ErrorAs(t, call(spec), &d, spec)
		require.Equal(t, code, d.Code, spec)
	}
}

// Fails if the model build drops env from the root or an item, if the rows an
// attach compares stop matching what the submit stores, or if an item env
// without an if is accepted.
func TestModelEnvBuildAndAttachRows(t *testing.T) {
	gate := "env.a == 'leaf' && env.b == 'root'"
	raw := Spec{Mode: "parallel", Env: json.RawMessage(`{"b":"root","a":"root"}`), Items: []Item{
		{Tool: "view", If: &gate, Env: json.RawMessage(`{"a":"leaf"}`), Input: json.RawMessage(`{}`)},
	}}
	deps := SpecDeps{
		HasRegistry: true, MaxDepth: 8, MaxNodes: 256,
		Measure: func(s []jobbatch.Spec) (int, int, error) { return 1, len(s), nil },
		BuildLeaf: func(it Item, _ string, _ int) (*jobbatch.TaskSpec, error) {
			return &jobbatch.TaskSpec{Kind: "generic", Payload: it.Input}, nil
		},
	}
	spec, err := BuildSpec(raw, 1, deps)
	require.NoError(t, err)
	require.Equal(t, `{"a":"root","b":"root"}`, spec.Batch.Env)
	require.Equal(t, `{"a":"leaf"}`, spec.Batch.Items[0].Task.Env)

	engine, err := jobbatch.NewEngine(jobbatch.Limits{MaxConcurrent: 1, MaxDepth: 8, MaxNodes: 16})
	require.NoError(t, err)
	tr, err := engine.Apply(jobbatch.Event{Type: jobbatch.EventSubmit, Root: "r", Spec: spec})
	require.NoError(t, err)
	require.Len(t, tr.Logic.Definitions, 2)
	rows := requestedSubmitLogicDefs("r", raw)
	require.Len(t, rows, 2)
	stored := map[string]string{}
	for _, row := range rows {
		stored[row.NodeID] = row.Env
		require.EqualValues(t, 17, row.DefinitionVersion, row.NodeID)
	}
	for _, record := range tr.Logic.Definitions {
		require.Equal(t, record.Env, stored[string(record.Node)], record.Node)
	}

	raw.Items[0].If = nil
	_, err = BuildSpec(raw, 1, deps)
	var d *logic.Diagnostic
	require.ErrorAs(t, err, &d)
	require.Equal(t, "env_without_if", d.Code)
}

// Fails if the raw gate keeps refusing env, or admits it on a nested batch.
func TestModelEnvRawGate(t *testing.T) {
	call := func(spec string) error { return CheckModelCallLogic("batch_run", `{"spec":`+spec+`}`) }
	require.NoError(t, call(`{"mode":"parallel","env":{},"items":[{"tool":"view","input":{},"if":"always()","env":{}}]}`))
	require.NoError(t, CheckModelCallLogic("batch_add", `{"items":[{"tool":"view","input":{},"env":{}}]}`))
	for spec, code := range map[string]string{
		`{"mode":"parallel","env":null,"items":[]}`:                            "invalid_null",
		`{"mode":"parallel","env":[],"items":[]}`:                              "invalid_type",
		`{"mode":"parallel","items":[{"batch":{"mode":"parallel","env":{}}}]}`: "invalid_placement",
		`{"mode":"parallel","items":[{"batch":{"mode":"parallel"},"env":{}}]}`: "invalid_placement",
		`{"mode":"parallel","env":{},"env":{},"items":[]}`:                     "duplicate_field",
		`{"mode":"parallel","Env":{},"items":[]}`:                              "wrong_case_field",
	} {
		var d *logic.Diagnostic
		require.ErrorAs(t, call(spec), &d, spec)
		require.Equal(t, code, d.Code, spec)
	}
}
