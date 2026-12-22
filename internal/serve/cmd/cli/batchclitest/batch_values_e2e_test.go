package clibatchtest

// Typed values through `rush batch run`, each command in its own process with
// the real App and the real view tool; only the model is a fake HTTP provider.

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const builtinSkillFile = "rush://skills/rush-config/SKILL.md"

var kindOutputs = map[string]any{"kind": map[string]any{"source": "resource_type", "type": "string"}}

func viewProducer(id, file string, extra map[string]any) map[string]any {
	item := map[string]any{"id": id, "tool": "view", "input": map[string]any{"file_path": file}, "outputs": kindOutputs}
	for key, value := range extra {
		item[key] = value
	}
	return item
}

// A real view publishes "skill" or "", a tolerated failure publishes nothing,
// and later steps read them beside the root inputs. Fails if the view
// classification is not projected (every producer then fails output_contract),
// if an unpublished output reads as "" (gone_empty would run), or if a
// tolerated failure publishes.
func TestBatchValuesRunPublishesAndReads(t *testing.T) {
	c := newDurableCLI(t, nil)
	require.NoError(t, os.WriteFile(filepath.Join(c.project, "notes.txt"), []byte("plain\n"), 0o600))
	echo := func(id string, needs []string, condition string) any {
		extra := map[string]any{"id": id}
		if needs != nil {
			extra["needs"] = needs
		}
		if condition != "" {
			extra["if"] = condition
		}
		return matrixCommand(extra, "echo", "ran")
	}
	kind := func(id string) string { return "needs." + id + ".outputs.kind" }
	raw, err := json.Marshal(map[string]any{
		"mode": "parallel",
		"inputs": map[string]any{
			"publish": true, "off": false, "zero": 0, "empty": "",
			"allowed": `["skill"]`, "broken": "{",
		},
		"items": []any{
			viewProducer("skill", builtinSkillFile, nil),
			viewProducer("plain", "notes.txt", nil),
			viewProducer("gone", "absent.txt", map[string]any{"continue_on_error": true}),
			echo("skill_read", []string{"skill"}, kind("skill")+" == 'skill'"),
			echo("plain_empty", []string{"plain"}, kind("plain")+" == ''"),
			echo("plain_null", []string{"plain"}, kind("plain")+" == null"),
			echo("gone_null", []string{"gone"}, kind("gone")+" == null"),
			echo("gone_empty", []string{"gone"}, kind("gone")+" == ''"),
			echo("gone_prefix", []string{"gone"}, "startsWith("+kind("gone")+", '')"),
			echo("by_inputs", nil, "inputs.publish && inputs.off == false && inputs.zero == 0 && inputs.empty == ''"),
			echo("by_functions", []string{"skill"}, "contains(fromJSON(inputs.allowed), "+kind("skill")+") && contains("+kind("skill")+", 'kil')"),
			echo("broken_data", nil, "fromJSON(inputs.broken) == true"),
			echo("after_broken", []string{"broken_data"}, "failure()"),
		},
	})
	require.NoError(t, err)

	code, stdout, stderr := c.run(t, "", "batch", "run", "-f", c.writeSpec(t, "spec.json", string(raw)), "--json")
	require.NotEqual(t, 0, code, "one step reads malformed data\nstdout: %s\nstderr: %s", stdout, stderr)
	var result struct {
		RootID string       `json:"root_id"`
		State  string       `json:"state"`
		Leaves []matrixLeaf `json:"leaves"`
	}
	require.NoError(t, json.Unmarshal([]byte(strings.SplitN(stdout, "\n", 2)[0]), &result), "%s\n%s", stdout, stderr)
	require.Equal(t, "failed", result.State)
	require.Len(t, result.Leaves, 13)
	leaves := map[string]matrixLeaf{}
	for _, leaf := range result.Leaves {
		leaves[strings.TrimPrefix(leaf.NodeID, result.RootID+".")] = leaf
	}
	for _, producer := range []string{"1", "2"} {
		require.Equal(t, "completed", leaves[producer].State, "%+v", leaves[producer])
	}
	require.True(t, leaves["3"].Tolerated)
	for node, want := range map[string]string{
		"4": "completed", "5": "completed", "6": "condition_false", "7": "completed", "8": "condition_false",
		"9": "condition_false", "10": "completed", "11": "completed", "12": "condition_error", "13": "completed",
	} {
		if want == "completed" {
			require.Equal(t, want, leaves[node].State, "node %s: %+v", node, leaves[node])
			continue
		}
		require.Equal(t, want, leaves[node].Code, "node %s: %+v", node, leaves[node])
	}
	require.Equal(t, "failed", leaves["12"].State, "malformed data fails only its own step")

	// The committed values are apart from the response; absent is not empty.
	published := func(node string) string {
		return c.query(t, `SELECT COALESCE(json_extract(response_envelope, '$.outputs'), 'absent') FROM batch_nodes WHERE node_id = ?`,
			result.RootID+"."+node)
	}
	require.JSONEq(t, `{"kind":"skill"}`, published("1"))
	require.JSONEq(t, `{"kind":""}`, published("2"))
	require.Equal(t, "absent", published("3"))
	version := func(node string) string {
		return c.query(t, `SELECT definition_version FROM batch_logic_definitions WHERE node_id = ?`, node)
	}
	require.Equal(t, "9", version(result.RootID))
	require.Equal(t, "9", version(result.RootID+".1"))
	require.Equal(t, "10", version(result.RootID+".3"))
}

// The value is produced in one process and read in the next: the output cache
// of the producer is gone by then. Fails if the adopted root does not reload
// the committed outputs (the resume is refused), or loses the root inputs (the
// gate can no longer be typed).
func TestBatchValuesSurviveHandoff(t *testing.T) {
	c := newDurableCLI(t, map[string][]durableTurn{
		"STEP-REVIEW":  {askTurn("Ship it?"), sayTurn("review done")},
		"STEP-PUBLISH": {sayTurn("publish done")},
		"STEP-PLAIN":   {sayTurn("plain done")},
	})
	raw, err := json.Marshal(map[string]any{
		"mode": "parallel", "resumable": true, "inputs": map[string]any{"target": "prod"},
		"items": []any{
			viewProducer("check", builtinSkillFile, nil),
			agentStep("review", "STEP-REVIEW", nil),
			agentStep("publish", "STEP-PUBLISH",
				gatedOn("needs.check.outputs.kind == 'skill' && inputs.target == 'prod'", "check", "review")),
			agentStep("plain", "STEP-PLAIN", gatedOn("needs.check.outputs.kind == ''", "check", "review")),
		},
	})
	require.NoError(t, err)
	hint := c.paused(t, []string{"Ship it?"}, "batch", "run", "-f", c.writeSpec(t, "spec.json", string(raw)))[0]
	node := func(n string) string { return hint.root + "." + n }
	require.Equal(t, "completed", c.state(t, node("1")))
	require.Equal(t, "pending", c.state(t, node("3")))
	require.Empty(t, c.provider.seen("STEP-PUBLISH"))

	c.answer(t, hint, "yes")
	out := c.finished(t, hint.root)
	require.Len(t, c.provider.seen("STEP-PUBLISH"), 1)
	require.Empty(t, c.provider.seen("STEP-PLAIN"))
	require.Contains(t, out, node("4")+" skipped code=condition_false")
}

// The offline check types the whole document and names the refused member.
// Fails if the static rule of a case is removed.
func TestBatchValuesValidate(t *testing.T) {
	c := newDurableCLI(t, nil)
	ktav := `mode: parallel
inputs: { wanted: skill }
items: [
    { id: check, tool: view, input: { file_path: notes.txt }, outputs: { kind: { source: resource_type, type: string } } }
    { id: next, needs: [check], if:: needs.check.outputs.kind == inputs.wanted, tool: view, input: { file_path: notes.txt } }
]
`
	code, stdout, stderr := c.run(t, "", "batch", "validate", c.writeSpec(t, "spec.ktav", ktav))
	require.Equal(t, 0, code, "stdout: %s\nstderr: %s", stdout, stderr)
	require.Contains(t, stdout, "valid")

	const decl = `"outputs":{"kind":{"source":"resource_type","type":"string"}}`
	producer := `{"id":"p","tool":"view","input":{},` + decl + `}`
	gate := func(condition string) string {
		return producer + `,{"needs":["p"],"if":"` + condition + `","tool":"view","input":{}}`
	}
	leaf := func(member string) string { return `{"id":"p","tool":"view","input":{},` + member + `}` }
	for name, tc := range map[string]struct{ root, items, want string }{
		"not a view":        {"", `{"id":"p","tool":"bash","input":{},` + decl + `}`, "code=invalid_placement path=items[0].outputs"},
		"anonymous":         {"", `{"tool":"view","input":{},` + decl + `}`, "code=missing_id"},
		"empty":             {"", leaf(`"outputs":{}`), "code=empty_outputs"},
		"unknown source":    {"", leaf(`"outputs":{"k":{"source":"content","type":"string"}}`), "code=unknown_output_source"},
		"wrong type":        {"", leaf(`"outputs":{"k":{"source":"resource_type","type":"bool"}}`), "code=output_type_mismatch"},
		"matrix family":     {"", leaf(`"matrix":{"n":[1]},` + decl), "code=invalid_placement"},
		"undeclared output": {"", gate("needs.p.outputs.other == 'x'"), "code=output_not_declared"},
		"not a need":        {"", producer + `,{"if":"needs.p.outputs.kind == 'x'","tool":"view","input":{}}`, "code=unknown_need"},
		"unknown input":     {"", gate("inputs.missing == 1"), "code=unknown_input"},
		"output as int":     {"", gate("needs.p.outputs.kind == 1"), "code=type_equality"},
		"constant json":     {"", gate("fromJSON('{') == null"), "code=invalid_json"},
		"input on a leaf":   {"", leaf(`"inputs":{"a":1}`), "code=invalid_placement path=items[0].inputs"},
		"input array":       {`"inputs":{"a":[1]},`, producer, "code=invalid_type path=inputs.a"},
		"input null":        {`"inputs":{"a":null},`, producer, "code=invalid_null path=inputs.a"},
		"input fraction":    {`"inputs":{"a":1.5},`, producer, "code=invalid_number"},
		"input twice":       {`"inputs":{"a":1,"a":2},`, producer, "code=duplicate_field"},
	} {
		t.Run(name, func(t *testing.T) {
			raw := `{"mode":"parallel",` + tc.root + `"items":[` + tc.items + `]}`
			code, stdout, stderr := c.run(t, "", "batch", "validate", c.writeSpec(t, "bad.json", raw))
			require.NotEqual(t, 0, code, "stdout: %s\nstderr: %s", stdout, stderr)
			require.Contains(t, stdout, tc.want)
		})
	}

	// An append reads the root's inputs and cannot declare its own.
	spec := c.writeSpec(t, "add.json", `{"inputs":{"a":1},"items":[{"tool":"view","input":{}}]}`)
	code, stdout, stderr = c.run(t, "", "batch", "add", "root", "-f", spec)
	require.NotEqual(t, 0, code, "stdout: %s\nstderr: %s", stdout, stderr)
	require.Contains(t, stdout+stderr, "invalid_placement")
}
