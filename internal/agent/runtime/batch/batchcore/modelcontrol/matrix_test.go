package modelcontrol

import (
	"encoding/json"
	"testing"

	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch/logic"
	"github.com/stretchr/testify/require"
)

func matrixItem() Item {
	id := "scan"
	return Item{
		Tool: "view", ID: &id, Input: json.RawMessage(`{"file_path":"a"}`),
		Matrix:     json.RawMessage(`{"lines":[1,3]}`),
		MatrixBind: json.RawMessage(`{"limit":"matrix.lines"}`),
	}
}

// Fails if the durable rows of an attach stop being expanded like the submit
// (the ordinals then shift), or lose the family (changed values would attach to
// the old graph).
func TestModelMatrixAttachRowsFollowExpansion(t *testing.T) {
	join := "join"
	raw := Spec{Mode: "parallel", Items: []Item{matrixItem(), {Tool: "view", ID: &join, Needs: []string{"scan"}}}}
	expanded, err := expandSpec(raw)
	require.NoError(t, err)
	require.Len(t, expanded.Items, 3)
	require.JSONEq(t, `{"file_path":"a","limit":3}`, string(expanded.Items[1].Input))
	defs := requestedSubmitLogicDefs("r", expanded)
	require.Len(t, defs, 3)
	require.Equal(t, "r.3", defs[2].NodeID)
	require.Equal(t, `{"row":2,"rows":2,"values":{"lines":3}}`, defs[1].Family)
	require.EqualValues(t, 5, defs[1].DefinitionVersion)
	require.EqualValues(t, 1, defs[2].DefinitionVersion)
	again, err := expandSpec(expanded)
	require.NoError(t, err)
	require.Equal(t, expanded, again)
}

// Fails if batch_add stops expanding before it wraps each item (the one-item
// wrapper then holds two leaves and is refused).
func TestModelMatrixAddNodes(t *testing.T) {
	build := func(raw Spec, depth int) (jobbatch.Spec, error) {
		return BuildSpec(raw, depth, SpecDeps{
			HasRegistry: true, MaxDepth: 8, MaxNodes: 256,
			Measure: func(s []jobbatch.Spec) (int, int, error) { return 1, len(s), nil },
			BuildLeaf: func(it Item, _ string, _ int) (*jobbatch.TaskSpec, error) {
				return &jobbatch.TaskSpec{Kind: "generic", Payload: it.Input}, nil
			},
		})
	}
	var calls []string
	specs, err := BuildAddNodes([]Item{matrixItem()}, 1, "c", build, func(_ *jobbatch.TaskSpec, id string, _ *int) error {
		calls = append(calls, id)
		return nil
	})
	require.NoError(t, err)
	require.Len(t, specs, 2)
	require.Equal(t, []string{"c-add-0", "c-add-1"}, calls)
	for _, spec := range specs {
		name, _, _, ok := jobbatch.LogicMetadata(spec)
		require.True(t, ok)
		require.Equal(t, "scan", name)
	}
}

// Fails if the raw gate keeps refusing matrix as a later feature, or stops
// checking its placement, type or duplicate spelling.
func TestModelMatrixRawGate(t *testing.T) {
	call := func(item string) error {
		return CheckModelCallLogic("batch_run", `{"spec":{"mode":"parallel","items":[`+item+`]}}`)
	}
	require.NoError(t, call(`{"id":"s","tool":"view","input":{},"matrix":{"n":[1]},"matrix_bind":{"limit":"matrix.n"}}`))
	for item, code := range map[string]string{
		`{"id":"s","tool":"view","matrix":null}`:                      "invalid_null",
		`{"id":"s","tool":"view","matrix":[1]}`:                       "invalid_type",
		`{"batch":{"mode":"parallel","items":[]},"matrix":{"n":[1]}}`: "invalid_placement",
		`{"id":"s","tool":"view","matrix":{},"matrix":{"n":[1]}}`:     "duplicate_field",
		`{"id":"s","tool":"view","Matrix":{"n":[1]}}`:                 "wrong_case_field",
	} {
		var d *logic.Diagnostic
		require.ErrorAs(t, call(item), &d, item)
		require.Equal(t, code, d.Code, item)
	}
}
