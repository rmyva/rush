package batchinst

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/stretchr/testify/require"
)

const matrixScanSpec = `{"mode":"parallel","items":[
 {"tool":"view","input":{"file_path":"a"}},
 {"id":"scan","matrix":{"lines":[1,3]},"matrix_bind":{"limit":"matrix.lines"},"timeout":"45s","continue_on_error":true,"tool":"view","input":{"file_path":"a"}},
 {"id":"join","needs":["scan"],"tool":"view","input":{"file_path":"a"}}
]}`

// Fails if specAt stops splicing the rows in place of the template, or a row
// loses the template's timeout, tolerance or name.
func TestExternalMatrixExpandsInPlace(t *testing.T) {
	spec, err := ParseBatchExternalSpecJSONWithLogic([]byte(matrixScanSpec))
	require.NoError(t, err)
	require.Len(t, spec.Batch.Items, 4)
	for i, limit := range []int{1, 3} {
		task := spec.Batch.Items[i+1].Task
		var payload struct {
			Input struct {
				Limit int `json:"limit"`
			} `json:"input"`
		}
		require.NoError(t, json.Unmarshal(task.Payload, &payload))
		require.Equal(t, limit, payload.Input.Limit)
		require.True(t, task.ContinueOnError)
		require.EqualValues(t, 45e9, task.Timeout)
		name, _, _, ok := jobbatch.LogicMetadata(spec.Batch.Items[i+1])
		require.True(t, ok)
		require.Equal(t, "scan", name)
	}
}

// The served entry expands a matrix and still has no answer route. Fails if the
// walker's matrix case goes back to `local`, drops its `!typedTask`, or the
// exports_answer case opens on the served entry.
func TestExternalMatrixServedEntry(t *testing.T) {
	spec, err := ParseBatchExternalSpecJSONWithAgentDepthAndLogic([]byte(matrixScanSpec), 2)
	require.NoError(t, err)
	require.Len(t, spec.Batch.Items, 4)

	raw := []byte(`{"mode":"parallel","items":[{"id":"s","exports_answer":true,"tool":"agent","input":{"prompt":"p"}}]}`)
	_, err = ParseBatchExternalSpecJSONWithAgentDepthAndLogic(raw, 2)
	d := logicDiagnostic(t, err)
	require.Equal(t, "not_yet_available", d.Code)
	require.Equal(t, "exports_answer", d.Feature)

	d = logicDiagnostic(t, ValidateTypedLogicRaw([]byte(`{"kind":"controlled","matrix_bind":{}}`)))
	require.Equal(t, "not_yet_available", d.Code)
	require.Equal(t, "matrix_bind", d.Feature)
	_, err = ParseBatchExternalSpecJSONWithAgentDepth([]byte(matrixScanSpec), 2)
	require.Equal(t, "not_yet_available", logicDiagnostic(t, err).Code)
}

// Each case fails when its own check is removed from the walker or from the
// expansion; the last one when the row budget stops being shared.
func TestExternalMatrixRefusals(t *testing.T) {
	wrap := func(mode, items string) string { return `{"mode":"` + mode + `","items":[` + items + `]}` }
	matrix := `"matrix":{"n":[1,2]},"tool":"view","input":{}`
	wide := func(i int) string {
		values := "[1,2,3,4,5,6,7,8]"
		return fmt.Sprintf(`{"id":"m%d","matrix":{"a":%s,"b":%s},"tool":"view","input":{}}`, i, values, values)
	}
	cases := []struct{ name, raw, code, path string }{
		{"sequential_parent", wrap("sequential", `{"id":"s",`+matrix+`}`), "invalid_placement", "items[0].matrix"},
		{"unnamed", wrap("parallel", `{`+matrix+`}`), "missing_id", "items[0].id"},
		{"nested_batch", wrap("parallel", `{"matrix":{"n":[1]},"mode":"parallel","items":[]}`), "invalid_placement", "items[0].matrix"},
		{"root", `{"matrix":{"n":[1]},"mode":"parallel","items":[]}`, "invalid_placement", "matrix"},
		{"exports_answer", wrap("parallel", `{"id":"s","exports_answer":true,"matrix":{"n":[1]},"tool":"agent","input":{"prompt":"p"}}`), "invalid_placement", "items[0].exports_answer"},
		{"null", wrap("parallel", `{"id":"s","matrix":null,"tool":"view","input":{}}`), "invalid_null", "items[0].matrix"},
		{"array", wrap("parallel", `{"id":"s","matrix":[1],"tool":"view","input":{}}`), "invalid_type", "items[0].matrix"},
		{"repeated_member", wrap("parallel", `{"id":"s","matrix":{"n":[1]},`+matrix+`}`), "duplicate_field", "items[0].matrix"},
		{"nested_path", wrap("sequential", `{"mode":"parallel","items":[{"id":"s","matrix":{"n":[1,1]},"tool":"view","input":{}}]}`), "duplicate_matrix_value", "items[0].items[0].matrix.n"},
		{"document_budget", wrap("parallel", strings.Join([]string{wide(0), wide(1), wide(2), wide(3), wide(4)}, ",")), "limit_items", "items[4].matrix"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseBatchExternalSpecJSONWithLogic([]byte(tc.raw))
			d := logicDiagnostic(t, err)
			require.Equal(t, tc.code, d.Code)
			require.Equal(t, tc.path, d.Path)
		})
	}
}
