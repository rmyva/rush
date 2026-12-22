package clibatchtest

// The predicate environment through `rush batch run`, each command in its own
// process with the real App and the real tools; only the model is a fake HTTP
// provider.

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// printEnvironment lists the child's environment without a shell expansion,
// which the command policy refuses.
var printEnvironment = map[bool]string{true: "set", false: "printenv"}[runtime.GOOS == "windows"]

// Root defaults, leaf shadowing and every neighbor of them decide as declared.
// The process has its own SENTINEL_306: it never decides a branch, a child
// still sees the process's value and never a declared one, and no tool payload
// holds a declared value. Fails if a leaf's env stops shadowing the root's (or
// leaks to a neighbor), if `env` is read from the process environment, or if
// the declared env is put into a child's environment or a tool input.
func TestBatchEnvRunDecidesAndStaysInPredicates(t *testing.T) {
	t.Setenv("SENTINEL_306", "from-host")
	c := newDurableCLI(t, nil)
	echo := func(extra map[string]any, condition string) any {
		extra["if"] = condition
		return matrixCommand(extra, "echo", "ran")
	}
	leafEnv := func(members map[string]any) map[string]any { return map[string]any{"env": members} }
	matrix := matrixOf("m", map[string]any{"t": []string{"staging", "prod"}})
	raw, err := json.Marshal(map[string]any{
		"mode":   "parallel",
		"inputs": map[string]any{"wanted": "skill"},
		"env": map[string]any{
			"SENTINEL_306": "from-spec", "target": "staging", "kind": "skill", "listed": `["staging"]`,
		},
		"items": []any{
			echo(map[string]any{}, "env.target == 'staging'"),
			echo(leafEnv(map[string]any{"target": "prod"}), "env.target == 'prod' && env.kind == 'skill'"),
			echo(map[string]any{}, "env.target == 'prod'"),
			echo(map[string]any{}, "env.SENTINEL_306 == 'from-spec'"),
			echo(map[string]any{}, "env.SENTINEL_306 == 'from-host'"),
			map[string]any{"mode": "parallel", "items": []any{echo(map[string]any{}, "env.target == 'staging'")}},
			echo(matrix, "matrix.t == env.target"),
			echo(leafEnv(map[string]any{"blank": "", "text": "${{ env.target }}"}),
				"env.blank == '' && env.text == '${{ env.target }}'"),
			viewProducer("p", builtinSkillFile, nil),
			echo(map[string]any{"needs": []string{"p"}}, "needs.p.outputs.kind == env.kind && env.kind == inputs.wanted"),
			echo(map[string]any{}, "contains(env.target, 'tag') && startsWith(env.target, 'st') && contains(fromJSON(env.listed), env.target)"),
			matrixCommand(map[string]any{
				"if": "env.target == 'staging'", "continue_on_error": true, "timeout": "90s",
				"env": map[string]any{"DECLARED_306": "from-spec"},
			}, printEnvironment),
		},
	})
	require.NoError(t, err)

	code, stdout, stderr := c.run(t, "", "batch", "run", "-f", c.writeSpec(t, "spec.json", string(raw)), "--json")
	require.Equal(t, 0, code, "stdout: %s\nstderr: %s", stdout, stderr)
	var result struct {
		RootID string       `json:"root_id"`
		State  string       `json:"state"`
		Leaves []matrixLeaf `json:"leaves"`
	}
	require.NoError(t, json.Unmarshal([]byte(strings.SplitN(stdout, "\n", 2)[0]), &result), "%s\n%s", stdout, stderr)
	require.Equal(t, "completed", result.State)
	require.Len(t, result.Leaves, 13)
	leaves := map[string]matrixLeaf{}
	for _, leaf := range result.Leaves {
		leaves[strings.TrimPrefix(leaf.NodeID, result.RootID+".")] = leaf
	}
	for node, want := range map[string]string{
		"1": "completed", "2": "completed", "3": "skipped", "4": "completed", "5": "skipped", "6.1": "completed",
		"7": "completed", "8": "skipped", "9": "completed", "10": "completed", "11": "completed", "12": "completed", "13": "completed",
	} {
		require.Equal(t, want, leaves[node].State, "node %s: %+v", node, leaves[node])
	}
	require.Contains(t, leaves["13"].Output, "SENTINEL_306=from-host")
	require.NotContains(t, leaves["13"].Output, "from-spec")
	require.Equal(t, "0", c.query(t,
		`SELECT count(*) FROM batch_nodes WHERE instr(COALESCE(task_payload, ''), 'from-spec') > 0`))
}

// The env is frozen at admission: the next process decides from the stored
// declarations although its own environment now says otherwise, and the agent
// never receives a declared value. Fails if a resume drops the root env or a
// leaf's (the gate can no longer be typed, or `shadowed` skips), if it reads
// the process environment (`host` runs), or if the rows lose their version.
func TestBatchEnvSurvivesHandoff(t *testing.T) {
	c := newDurableCLI(t, map[string][]durableTurn{
		"STEP-REVIEW": {askTurn("Ship it?"), sayTurn("review done")},
		"STEP-SHADOW": {sayTurn("shadow done")},
		"STEP-HOST":   {sayTurn("host done")},
	})
	shadowed := gatedOn("env.target == 'prod' && env.tier == 'declared-tier'", "review")
	shadowed["env"] = map[string]any{"target": "prod"}
	raw, err := json.Marshal(map[string]any{
		"mode": "parallel", "resumable": true,
		"env": map[string]any{"target": "staging", "tier": "declared-tier"},
		"items": []any{
			agentStep("review", "STEP-REVIEW", nil),
			agentStep("shadowed", "STEP-SHADOW", shadowed),
			agentStep("host", "STEP-HOST", gatedOn("env.target == 'prod'", "review")),
		},
	})
	require.NoError(t, err)
	hint := c.paused(t, []string{"Ship it?"}, "batch", "run", "-f", c.writeSpec(t, "spec.json", string(raw)))[0]
	node := func(n string) string { return hint.root + "." + n }
	version := func(node string) string {
		return c.query(t, `SELECT definition_version FROM batch_logic_definitions WHERE node_id = ?`, node)
	}
	require.Equal(t, "17", version(hint.root))
	require.Equal(t, "17", version(node("2")))
	require.Equal(t, "1", version(node("3")))

	t.Setenv("target", "prod")
	t.Setenv("tier", "from-host")
	c.answer(t, hint, "yes")
	out := c.finished(t, hint.root)
	require.Len(t, c.provider.seen("STEP-SHADOW"), 1)
	require.Empty(t, c.provider.seen("STEP-HOST"))
	require.Contains(t, out, node("3")+" skipped code=condition_false")
	for _, step := range []string{"STEP-REVIEW", "STEP-SHADOW"} {
		for _, request := range c.provider.seen(step) {
			sent, err := json.Marshal(request)
			require.NoError(t, err)
			require.NotContains(t, string(sent), "declared-tier", step)
		}
	}
}

// Every bad declaration and reference is refused offline with its code and
// member; a run that names an undeclared variable of the process is refused
// and stores nothing. Fails if the static rule of a case is removed, or if an
// unknown env key falls back to the process environment.
func TestBatchEnvRefusals(t *testing.T) {
	t.Setenv("SENTINEL_306", "from-host")
	c := newDurableCLI(t, nil)
	require.NoError(t, os.WriteFile(filepath.Join(c.project, "notes.txt"), []byte("plain\n"), 0o600))
	ktav := `mode: parallel
env: { target: staging }
items: [
    { env: { target: prod }, if:: env.target == 'prod', tool: view, input: { file_path: notes.txt } }
]
`
	code, stdout, stderr := c.run(t, "", "batch", "validate", c.writeSpec(t, "spec.ktav", ktav))
	require.Equal(t, 0, code, "stdout: %s\nstderr: %s", stdout, stderr)

	long := strings.Repeat("v", 4097)
	many := make([]string, 33)
	for i := range many {
		many[i] = fmt.Sprintf(`"k%d":"v"`, i)
	}
	leaf := func(members string) string { return `{` + members + `,"tool":"view","input":{}}` }
	gate := func(condition string) string { return leaf(`"if":"` + condition + `"`) }
	for name, tc := range map[string]struct{ root, items, want string }{
		"number":           {`"env":{"a":1},`, gate("true"), "code=invalid_type path=env.a"},
		"null value":       {`"env":{"a":null},`, gate("true"), "code=invalid_null path=env.a"},
		"null env":         {`"env":null,`, gate("true"), "code=invalid_null path=env "},
		"array":            {`"env":[],`, gate("true"), "code=invalid_type path=env "},
		"empty":            {`"env":{},`, gate("true"), "code=empty_env"},
		"name":             {`"env":{"a-b":"c"},`, gate("true"), "code=invalid_env_name"},
		"key twice":        {`"env":{"a":"b","a":"c"},`, gate("true"), "code=duplicate_field"},
		"member twice":     {`"env":{"a":"b"},"env":{"a":"b"},`, gate("true"), "code=duplicate_field path=env "},
		"entries":          {`"env":{` + strings.Join(many, ",") + `},`, gate("true"), "code=limit_env"},
		"bytes":            {`"env":{"a":"` + long + `"},`, gate("true"), "code=limit_value_bytes path=env.a"},
		"leaf value":       {"", leaf(`"if":"true","env":{"a":1}`), "code=invalid_type path=items[0].env.a"},
		"leaf without if":  {"", leaf(`"env":{"a":"b"}`), "code=env_without_if path=items[0].env"},
		"matrix no if":     {"", leaf(`"id":"m","matrix":{"n":[1]},"env":{"a":"b"}`), "code=env_without_if"},
		"nested batch":     {"", `{"mode":"parallel","env":{"a":"b"},"items":[` + gate("true") + `]}`, "code=invalid_placement path=items[0].env"},
		"unknown key":      {`"env":{"a":"b"},`, gate("env.b == ''"), "code=unknown_env"},
		"host variable":    {"", gate("env.SENTINEL_306 == 'from-host'"), "code=unknown_env"},
		"neighbor's key":   {"", leaf(`"if":"true","env":{"a":"b"}`) + `,` + gate("env.a == 'b'"), "code=unknown_env"},
		"string as int":    {`"env":{"a":"1"},`, gate("env.a == 1"), "code=type_equality"},
		"string as bool":   {`"env":{"a":"true"},`, gate("env.a"), "code=type_boolean_required"},
		"nested reference": {`"env":{"a":"b"},`, gate("env.a.b == ''"), "code=syntax"},
	} {
		t.Run(name, func(t *testing.T) {
			raw := `{"mode":"parallel",` + tc.root + `"items":[` + tc.items + `]}`
			code, stdout, stderr := c.run(t, "", "batch", "validate", c.writeSpec(t, "bad.json", raw))
			require.NotEqual(t, 0, code, "stdout: %s\nstderr: %s", stdout, stderr)
			require.Contains(t, stdout, tc.want)
		})
	}

	// An append reads the root's env and cannot declare its own.
	spec := c.writeSpec(t, "add.json", `{"env":{"a":"b"},"items":[{"tool":"view","input":{}}]}`)
	code, stdout, stderr = c.run(t, "", "batch", "add", "root", "-f", spec)
	require.NotEqual(t, 0, code, "stdout: %s\nstderr: %s", stdout, stderr)
	require.Contains(t, stdout+stderr, "invalid_placement")

	refused := c.writeSpec(t, "host.json", `{"mode":"parallel","items":[`+gate("env.SENTINEL_306 == 'from-host'")+`]}`)
	code, stdout, stderr = c.run(t, "", "batch", "run", "-f", refused)
	require.NotEqual(t, 0, code, "stdout: %s\nstderr: %s", stdout, stderr)
	require.Contains(t, stdout+stderr, "unknown_env")
	require.Equal(t, "0", c.query(t, `SELECT count(*) FROM batch_nodes`))
}
