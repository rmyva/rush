package batchinst

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/PHPCraftdream/rush/internal/kit/text/ktavcodec"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/stretchr/testify/require"
)

func TestExternalBatchDepthPreservesParentBudget(t *testing.T) {
	t.Parallel()
	for _, tool := range []string{agentToolName, "agentic_fetch"} {
		for _, depth := range []int{0, 1, DefaultAgentDepth, 32} {
			t.Run(fmt.Sprintf("%s-%d", tool, depth), func(t *testing.T) {
				t.Parallel()
				leaf := BatchExternalSpec{Tool: tool, Input: json.RawMessage(`{"prompt":"p"}`)}
				spec, err := (BatchExternalSpec{Items: []BatchExternalSpec{
					{Items: []BatchExternalSpec{leaf, leaf}},
				}}).SpecWithAgentDepth(depth)
				require.NoError(t, err)
				for _, item := range spec.Batch.Items[0].Batch.Items {
					var payload ExternalDepthPayload
					require.NoError(t, json.Unmarshal(item.Task.Payload, &payload))
					require.Equal(t, tool, payload.Tool)
					require.Equal(t, depth, payload.AgentDepth, "wrappers and siblings must not consume an edge before dispatch")
				}
			})
		}
	}
}

func TestParseBatchExternalSpecJSON(t *testing.T) {
	spec, err := ParseBatchExternalSpecJSON([]byte(`{"mode":"sequential","items":[{"tool":"agent","input":{"prompt":"p"}}]}`))
	require.NoError(t, err)
	require.NotNil(t, spec.Batch)
	require.Equal(t, jobbatch.ModeSequential, spec.Batch.Mode)
	require.Equal(t, jobbatch.OnFailStop, spec.Batch.OnFail, "a sequential batch defaults to on_fail stop")
	require.Equal(t, jobbatch.NotifyAll, spec.Batch.Notify)
	require.Len(t, spec.Batch.Items, 1)
	require.NotNil(t, spec.Batch.Items[0].Task)

	spec, err = ParseBatchExternalSpecJSON([]byte(`{"items":[]}`))
	require.NoError(t, err)
	require.Equal(t, jobbatch.ModeParallel, spec.Batch.Mode, "mode defaults to parallel")

	depthSpec, err := ParseBatchExternalSpecJSON([]byte(`{"max_agent_depth":2,"items":[{"tool":"agent","input":{"prompt":"p"}}]}`))
	require.NoError(t, err)
	var depthPayload ExternalDepthPayload
	require.NoError(t, json.Unmarshal(depthSpec.Batch.Items[0].Task.Payload, &depthPayload))
	require.Equal(t, 2, depthPayload.AgentDepth)
	narrowed, err := ParseBatchExternalSpecJSON([]byte(`{"max_agent_depth":2,"items":[{"items":[{"tool":"agent","input":{"prompt":"p"}}]}]}`))
	require.NoError(t, err)
	var nestedPayload ExternalDepthPayload
	require.NoError(t, json.Unmarshal(narrowed.Batch.Items[0].Batch.Items[0].Task.Payload, &nestedPayload))
	require.Equal(t, 2, nestedPayload.AgentDepth, "batch wrappers do not consume delegation edges")
	leafSpec, err := ParseBatchExternalSpecJSON([]byte(`{"max_agent_depth":1,"tool":"agent","input":{"prompt":"p"}}`))
	require.NoError(t, err)
	var singlePayload ExternalDepthPayload
	require.NoError(t, json.Unmarshal(leafSpec.Task.Payload, &singlePayload))
	require.Equal(t, 1, singlePayload.AgentDepth, "a leaf carries its parent's remaining budget")
	_, err = ParseBatchExternalSpecJSON([]byte(`{"max_agent_depth":0,"items":[{"tool":"agent","input":{"prompt":"p"}}]}`))
	require.NoError(t, err)
	_, err = ParseBatchExternalSpecJSON([]byte(`{"max_agent_depth":33,"items":[]}`))
	require.Error(t, err)
	_, err = ParseBatchExternalSpecJSONWithAgentDepth([]byte(`{"max_agent_depth":3,"items":[]}`), 2)
	require.ErrorContains(t, err, "trusted caller cap")
	_, err = ParseBatchExternalSpecJSON([]byte(`{"max_agent_depth":1,"items":[{"max_agent_depth":2,"items":[]}]}`))
	require.Error(t, err)
	for name, raw := range map[string]string{
		"unknown field":         `{"mode":"parallel","bogus":1}`,
		"trailing value":        `{"mode":"parallel"} {"mode":"parallel"}`,
		"task mixed with batch": `{"tool":"agent","mode":"parallel"}`,
		"task with items":       `{"tool":"agent","items":[{"tool":"agent"}]}`,
		"parallel on_fail":      `{"mode":"parallel","on_fail":"stop"}`,
		"nested bad leaf":       `{"items":[{"tool":"agent","mode":"parallel"}]}`,
		"not json":              `mode: parallel`,
	} {
		_, err = ParseBatchExternalSpecJSON([]byte(raw))
		require.Error(t, err, name)
	}
}

// An explicit notify and on_fail ride through the parser verbatim; the engine,
// not the parser, owns the value and sequential max_parallel checks.
func TestParseBatchExternalSpecJSONPreservesNotifyAndOnFail(t *testing.T) {
	t.Parallel()
	spec, err := ParseBatchExternalSpecJSON([]byte(`{"mode":"parallel","notify":"each","max_parallel":3,"items":[{"tool":"agent","input":{"prompt":"p"}}]}`))
	require.NoError(t, err)
	require.Equal(t, jobbatch.NotifyEach, spec.Batch.Notify, "an explicit notify each is preserved, not defaulted to all")
	require.Equal(t, 3, spec.Batch.MaxParallel, "a positive parallel cap is preserved locally")

	spec, err = ParseBatchExternalSpecJSON([]byte(`{"mode":"sequential","on_fail":"continue","items":[{"tool":"agent","input":{"prompt":"p"}}]}`))
	require.NoError(t, err)
	require.Equal(t, jobbatch.OnFailContinue, spec.Batch.OnFail, "an explicit sequential on_fail continue is preserved")

	// The parser leaves the sequential max_parallel check to the engine: 0 and
	// 1 pass through, and the engine rejects anything above 1 at submit time.
	spec, err = ParseBatchExternalSpecJSON([]byte(`{"mode":"sequential","max_parallel":0,"items":[{"tool":"agent","input":{"prompt":"p"}}]}`))
	require.NoError(t, err)
	require.Equal(t, 0, spec.Batch.MaxParallel)
	spec, err = ParseBatchExternalSpecJSON([]byte(`{"mode":"sequential","max_parallel":1,"items":[{"tool":"agent","input":{"prompt":"p"}}]}`))
	require.NoError(t, err)
	require.Equal(t, 1, spec.Batch.MaxParallel)
}

func TestResumeIntakeShapesJSON(t *testing.T) {
	t.Parallel()
	// Root true: accepted at the top-level batch root only.
	spec, err := ParseBatchExternalSpecJSONWithLogic([]byte(`{"mode":"parallel","resumable":true,"items":[{"tool":"view","input":{}}]}`))
	require.NoError(t, err)
	require.NotNil(t, spec.Batch)
	require.True(t, spec.Batch.Resumable)
	require.False(t, spec.Batch.Items[0].Batch != nil && spec.Batch.Items[0].Batch.Resumable)
	// Root false normalizes to omission (byte-identical legacy marshal).
	spec, err = ParseBatchExternalSpecJSONWithLogic([]byte(`{"mode":"parallel","resumable":false,"items":[{"tool":"view","input":{}}]}`))
	require.NoError(t, err)
	require.False(t, spec.Batch.Resumable)
	baseline, err := ParseBatchExternalSpecJSONWithLogic([]byte(`{"mode":"parallel","items":[{"tool":"view","input":{}}]}`))
	require.NoError(t, err)
	absent, _ := json.Marshal(baseline.Batch)
	explicitFalse, _ := json.Marshal(spec.Batch)
	require.Equal(t, string(absent), string(explicitFalse))
	// Null, non-boolean, wrong-case and duplicate spellings are typed refusals.
	for _, tc := range []struct{ raw, code string }{
		{`{"mode":"parallel","resumable":null,"items":[{"tool":"view","input":{}}]}`, "invalid_null"},
		{`{"mode":"parallel","resumable":1,"items":[{"tool":"view","input":{}}]}`, "invalid_type"},
		{`{"mode":"parallel","resumable":"yes","items":[{"tool":"view","input":{}}]}`, "invalid_type"},
		{`{"mode":"parallel","Resumable":true,"items":[{"tool":"view","input":{}}]}`, "wrong_case_field"},
		{`{"mode":"parallel","resumable":true,"resumable":false,"items":[{"tool":"view","input":{}}]}`, "duplicate_field"},
		{`{"mode":"parallel","items":[{"tool":"view","input":{},"resumable":true}]}`, "invalid_placement"},
		{`{"mode":"parallel","items":[{"mode":"parallel","resumable":true,"items":[{"tool":"view","input":{}}]}]}`, "invalid_placement"},
		{`{"mode":"parallel","items":[{"tool":"view","input":{}}],"answers":[1]}`, "not_yet_available"},
		{`{"mode":"parallel","items":[{"tool":"view","input":{}}],"exports_answer":true}`, "not_yet_available"},
		{`{"mode":"parallel","items":[{"tool":"view","input":{}}],"answer_id":"a"}`, "not_yet_available"},
	} {
		_, err := ParseBatchExternalSpecJSONWithLogic([]byte(tc.raw))
		require.Error(t, err, "input %s", tc.raw)
		require.Contains(t, err.Error(), tc.code, "input %s", tc.raw)
	}
	// A top-level task leaf is not a batch root.
	_, err = ParseBatchExternalSpecJSONWithLogic([]byte(`{"tool":"view","input":{},"resumable":true}`))
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid_placement")
	// Plain served parser accepts the root declaration too.
	spec, err = ParseBatchExternalSpecJSON([]byte(`{"mode":"parallel","resumable":true,"items":[{"tool":"view","input":{}}]}`))
	require.NoError(t, err)
	require.True(t, spec.Batch.Resumable)
}

func TestResumeIntakeShapesKtav(t *testing.T) {
	t.Parallel()
	ktav := "mode: parallel\nresumable: true\nitems: [\n    {\n        tool: view\n        input: {\n            path: x\n        }\n    }\n]\n"
	tree, err := ktavcodec.DecodeKtav([]byte(ktav))
	require.NoError(t, err)
	raw, err := ktavcodec.ToJSON(tree)
	require.NoError(t, err)
	spec, err := ParseBatchExternalSpecJSONWithLogic(raw)
	require.NoError(t, err)
	require.NotNil(t, spec.Batch)
	require.True(t, spec.Batch.Resumable)
	// false through Ktav normalizes to omission exactly like JSON.
	falseKtav := "mode: parallel\nresumable: false\nitems: [\n    {\n        tool: view\n        input: {\n            path: x\n        }\n    }\n]\n"
	falseTree, err := ktavcodec.DecodeKtav([]byte(falseKtav))
	require.NoError(t, err)
	falseRaw, err := ktavcodec.ToJSON(falseTree)
	require.NoError(t, err)
	falseSpec, err := ParseBatchExternalSpecJSONWithLogic(falseRaw)
	require.NoError(t, err)
	require.False(t, falseSpec.Batch.Resumable)
	falseBytes, err := json.Marshal(falseSpec.Batch)
	require.NoError(t, err)
	require.NotContains(t, string(falseBytes), "resumable")
}

// ResumeIntakeRootOnlyPlacement pins the root rule: the top-level batch root
// is the only accepted placement; a nested batch, a task leaf and an Add
// fragment item are all typed invalid_placement refusals.
func TestResumeIntakeRootOnlyPlacement(t *testing.T) {
	t.Parallel()
	root, err := ParseBatchExternalSpecJSONWithLogic([]byte(`{"mode":"parallel","resumable":true,"items":[{"tool":"view","input":{}}]}`))
	require.NoError(t, err)
	require.True(t, root.Batch.Resumable)
	for _, tc := range []struct{ raw, path string }{
		{`{"mode":"parallel","resumable":true,"items":[{"mode":"parallel","resumable":true,"items":[{"tool":"view","input":{}}]}]}`, "items[0].resumable"},
		{`{"mode":"parallel","resumable":true,"items":[{"tool":"view","input":{},"resumable":true}]}`, "items[0].resumable"},
	} {
		_, err := ParseBatchExternalSpecJSONWithLogic([]byte(tc.raw))
		require.Error(t, err, "input %s", tc.raw)
		d := logicDiagnostic(t, err)
		require.Equal(t, "invalid_placement", d.Code, "input %s", tc.raw)
		require.Equal(t, tc.path, d.Path, "input %s", tc.raw)
	}
	// A task leaf document is never a batch root.
	_, err = ParseBatchExternalSpecJSONWithLogic([]byte(`{"tool":"view","input":{},"resumable":true}`))
	d := logicDiagnostic(t, err)
	require.Equal(t, "invalid_placement", d.Code)
	// An Add fragment item walks under its fragment path (the served and
	// model Add intakes wrap fragments, so fragment items never sit at the
	// document root the declaration reserves).
	_, err = walkExternalLogicNode([]byte(`{"mode":"parallel","resumable":true,"items":[]}`), "items[0]", true)
	d = logicDiagnostic(t, err)
	require.Equal(t, "invalid_placement", d.Code)
	require.Equal(t, "items[0].resumable", d.Path)
}
