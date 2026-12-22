package batchinst

import (
	"testing"

	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/stretchr/testify/require"
)

// Only the CLI entries take inputs and outputs. Fails if the served or the
// typed entry starts accepting a value declaration.
func TestExternalValuesLocalEntriesOnly(t *testing.T) {
	const outputs = `"outputs":{"kind":{"source":"resource_type","type":"string"}}`
	for _, raw := range []string{
		`{"mode":"parallel","inputs":{"a":1},"items":[{"tool":"view","input":{}}]}`,
		`{"mode":"parallel","items":[{"id":"p","tool":"view","input":{},` + outputs + `}]}`,
	} {
		_, err := ParseBatchExternalSpecJSONWithAgentDepthAndLogic([]byte(raw), 2)
		require.Equal(t, "not_yet_available", logicDiagnostic(t, err).Code, raw)
		_, err = ParseBatchExternalSpecJSONWithLogic([]byte(raw))
		require.NoError(t, err, raw)
	}
	d := logicDiagnostic(t, ValidateTypedLogicRaw([]byte(`{"kind":"controlled",`+outputs+`}`)))
	require.Equal(t, "not_yet_available", d.Code)

	// The second guard of the served entry does not depend on the walker.
	_, err := (BatchExternalSpec{Items: []BatchExternalSpec{{Tool: "view", Outputs: []byte(`{}`)}}}).SpecWithAgentDepth(2)
	require.Equal(t, "not_yet_available", logicDiagnostic(t, err).Code)
}

// The CLI, served and typed entries take env; the legacy entry does not.
// Fails if env goes back to the later-lane fields on any entry, or the legacy
// entry starts accepting it.
func TestExternalEnvEntries(t *testing.T) {
	raw := []byte(`{"mode":"parallel","env":{"a":"root"},"items":[{"tool":"view","input":{},"if":"env.a == 'b'","env":{"a":"b"}}]}`)
	for _, parse := range []func() (jobbatch.Spec, error){
		func() (jobbatch.Spec, error) { return ParseBatchExternalSpecJSONWithLogic(raw) },
		func() (jobbatch.Spec, error) { return ParseBatchExternalSpecJSONWithAgentDepthAndLogic(raw, 2) },
	} {
		spec, err := parse()
		require.NoError(t, err)
		require.Equal(t, `{"a":"root"}`, spec.Batch.Env)
		require.Equal(t, `{"a":"b"}`, spec.Batch.Items[0].Task.Env)
	}
	typed, err := ParseTypedLogicTask([]byte(`{"kind":"controlled","if":"always()","env":{"a":"b"}}`))
	require.NoError(t, err)
	require.Equal(t, `{"a":"b"}`, typed.Task.Env)
	_, err = ParseBatchExternalSpecJSON(raw)
	require.Equal(t, "not_yet_available", logicDiagnostic(t, err).Code)
}

// The served entry stops expanding at the node ceiling; the CLI keeps its own
// row budget. Fails if SpecWithAgentDepth passes logic.MaxItems again.
func TestExternalMatrixServedRowBudget(t *testing.T) {
	template := func(id string) string {
		return `{"id":"` + id + `","matrix":{"a":[1,2,3,4,5,6,7,8],"b":[1,2,3,4,5,6,7,8]},"tool":"view","input":{}}`
	}
	one := []byte(`{"mode":"parallel","items":[` + template("x") + `]}`)
	two := []byte(`{"mode":"parallel","items":[` + template("x") + `,` + template("y") + `]}`)
	_, err := ParseBatchExternalSpecJSONWithAgentDepthAndLogic(one, 2)
	require.NoError(t, err)
	_, err = ParseBatchExternalSpecJSONWithAgentDepthAndLogic(two, 2)
	d := logicDiagnostic(t, err)
	require.Equal(t, [2]string{"limit_items", "items[1].matrix"}, [2]string{d.Code, d.Path})
	spec, err := ParseBatchExternalSpecJSONWithLogic(two)
	require.NoError(t, err)
	require.Len(t, spec.Batch.Items, 128)
}
