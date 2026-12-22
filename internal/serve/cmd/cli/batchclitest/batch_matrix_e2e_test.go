package clibatchtest

// A static matrix through `rush batch run`, each command in its own process
// with the real App; only the model is a fake HTTP provider.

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

func matrixCommand(extra map[string]any, args ...string) map[string]any {
	program, argv := "sh", []string{"-c", strings.Join(args, " ")}
	if runtime.GOOS == "windows" {
		program, argv = "cmd", append([]string{"/c"}, args...)
	}
	item := map[string]any{"tool": "run_command", "input": map[string]any{"program": program, "args": argv}}
	for key, value := range extra {
		item[key] = value
	}
	return item
}

func matrixOf(id string, axes map[string]any) map[string]any {
	return map[string]any{"id": id, "matrix": axes}
}

func (c *durableCLI) writeSpec(t *testing.T, name, raw string) string {
	t.Helper()
	path := filepath.Join(c.project, name)
	require.NoError(t, os.WriteFile(path, []byte(raw), 0o600))
	return path
}

type matrixLeaf struct {
	NodeID    string `json:"node_id"`
	State     string `json:"state"`
	Code      string `json:"code"`
	Output    string `json:"output"`
	Tolerated bool   `json:"tolerated"`
}

// The product is one leaf per row with its own view.limit; a gate on a family
// joins only when every row completed. Fails if view.limit is not written into
// each row's input, or if needs.<family> reads one row instead of the reduced
// family (after_once and after_pick would then run).
func TestBatchMatrixRunExpandsAndJoinsFamilies(t *testing.T) {
	c := newDurableCLI(t, nil)
	require.NoError(t, os.WriteFile(filepath.Join(c.project, "notes.txt"),
		[]byte("alpha-line\nbravo-line\ncharlie-line\ndelta-line\n"), 0o600))
	scan := map[string]any{
		"id": "scan", "tool": "view", "input": map[string]any{"file_path": "notes.txt"}, "timeout": "90s",
		"matrix": map[string]any{"lines": []int{1, 3}}, "matrix_bind": map[string]any{"limit": "matrix.lines"},
	}
	tolerated := matrixOf("tol", map[string]any{"n": []int{1, 2}})
	tolerated["continue_on_error"] = true
	picked := matrixOf("pick", map[string]any{"flag": []bool{true, false}})
	picked["if"] = "matrix.flag"
	items := []any{
		scan,
		matrixCommand(map[string]any{"id": "joined", "needs": []string{"scan"}}, "echo", "JOINED"),
		// Exactly one of the two rows fails: the directory exists for the second.
		matrixCommand(matrixOf("once", map[string]any{"n": []int{1, 2}}), "mkdir", "once-dir"),
		matrixCommand(map[string]any{"id": "after_once", "needs": []string{"once"}}, "echo", "AFTER"),
		matrixCommand(map[string]any{"needs": []string{"once"}, "if": "failure() && needs.once.result == 'failed'"}, "echo", "REPORT"),
		matrixCommand(picked, "echo", "PICKED"),
		matrixCommand(map[string]any{"needs": []string{"pick"}}, "echo", "AFTER"),
		matrixCommand(map[string]any{"needs": []string{"pick"}, "if": "always() && needs.pick.result == 'skipped'"}, "echo", "SKIPPED"),
		matrixCommand(tolerated, "mkdir", "tol-dir"),
		matrixCommand(map[string]any{"needs": []string{"tol"}}, "echo", "TOLERATED"),
	}
	// One row at a time: two concurrent `mkdir` of one directory can both succeed.
	raw, err := json.Marshal(map[string]any{"mode": "parallel", "max_parallel": 1, "items": items})
	require.NoError(t, err)

	code, stdout, stderr := c.run(t, "", "batch", "run", "-f", c.writeSpec(t, "spec.json", string(raw)), "--json")
	require.NotEqual(t, 0, code, "one row of `once` failed\nstdout: %s\nstderr: %s", stdout, stderr)
	var result struct {
		RootID string       `json:"root_id"`
		State  string       `json:"state"`
		Leaves []matrixLeaf `json:"leaves"`
	}
	require.NoError(t, json.Unmarshal([]byte(strings.SplitN(stdout, "\n", 2)[0]), &result), "%s\n%s", stdout, stderr)
	require.Equal(t, "failed", result.State)
	require.Len(t, result.Leaves, 14)
	leaves := map[string]matrixLeaf{}
	for _, leaf := range result.Leaves {
		leaves[strings.TrimPrefix(leaf.NodeID, result.RootID+".")] = leaf
	}

	for node, lines := range map[string][2]string{"1": {"alpha-line", "bravo-line"}, "2": {"charlie-line", "delta-line"}} {
		require.Equal(t, "completed", leaves[node].State)
		require.Contains(t, leaves[node].Output, lines[0], "row %s", node)
		require.NotContains(t, leaves[node].Output, lines[1], "row %s", node)
		require.Equal(t, "90000000000", c.query(t, `SELECT timeout_ns FROM batch_nodes WHERE node_id = ?`, result.RootID+"."+node))
	}
	require.Equal(t, "completed", leaves["3"].State)
	require.ElementsMatch(t, []string{"completed", "failed"}, []string{leaves["4"].State, leaves["5"].State})
	require.Equal(t, "skipped", leaves["6"].State, "a mixed family is not a successful join")
	require.Equal(t, "needs_not_successful", leaves["6"].Code)
	require.Equal(t, "completed", leaves["7"].State)
	require.Equal(t, "completed", leaves["8"].State)
	require.Equal(t, "condition_false", leaves["9"].Code)
	require.Equal(t, "needs_not_successful", leaves["10"].Code, "a skipped row is not a successful join")
	require.Equal(t, "completed", leaves["11"].State)
	require.True(t, leaves["12"].Tolerated != leaves["13"].Tolerated, "one row failed and was tolerated")
	require.Equal(t, "completed", leaves["14"].State)
}

// A refused matrix creates no batch. Fails if the product check, the engine's
// node budget (256 rows plus the root) or the distinct-value check goes away.
func TestBatchMatrixRunRefusesLimitsBeforeAnyWork(t *testing.T) {
	sixteen := []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	marker := func(id string, axes map[string]any) any {
		return matrixCommand(matrixOf(id, axes), "mkdir", "matrix-ran")
	}
	var overNodes []any
	for i := range 4 {
		overNodes = append(overNodes, marker(fmt.Sprintf("m%d", i), map[string]any{"a": sixteen, "b": sixteen[:4]}))
	}
	for _, tc := range []struct {
		name, want string
		items      []any
	}{
		{"product", "limit_matrix_rows", []any{marker("m", map[string]any{"a": sixteen, "b": sixteen[:5]})}},
		{"nodes", "node count exceeds the budget", overNodes},
		{"duplicate_combination", "duplicate_matrix_value", []any{marker("m", map[string]any{"a": []int{1, 1}})}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newDurableCLI(t, nil)
			raw, err := json.Marshal(map[string]any{"mode": "parallel", "items": tc.items})
			require.NoError(t, err)
			code, stdout, stderr := c.run(t, "", "batch", "run", "-f", c.writeSpec(t, "spec.json", string(raw)))
			require.NotEqual(t, 0, code, "stdout: %s\nstderr: %s", stdout, stderr)
			require.Contains(t, stdout+stderr, tc.want)
			require.NoDirExists(t, filepath.Join(c.project, "matrix-ran"))
			require.Equal(t, "0", c.query(t, `SELECT count(*) FROM batch_nodes`))
		})
	}
}

// The offline check compiles the same matrix from Ktav and names the refused
// member. Fails if `batch validate` stops expanding, or the static rule of a
// case is removed.
func TestBatchMatrixValidate(t *testing.T) {
	c := newDurableCLI(t, nil)
	ktav := `mode: parallel
items: [
    { id: scan, tool: view, matrix: { lines: [1, 3] }, matrix_bind: { limit: matrix.lines }, input: { file_path: notes.txt } }
    { id: join, needs: [scan], tool: view, input: { file_path: notes.txt } }
]
`
	code, stdout, stderr := c.run(t, "", "batch", "validate", c.writeSpec(t, "spec.ktav", ktav))
	require.Equal(t, 0, code, "stdout: %s\nstderr: %s", stdout, stderr)
	require.Contains(t, stdout, "valid")

	row := `"tool":"view","input":{},"matrix":{"n":[1,2]}`
	for name, tc := range map[string]struct{ mode, items, want string }{
		"sequential parent": {"sequential", `{"id":"s",` + row + `}`, "code=invalid_placement path=items[0].matrix"},
		"one row as need":   {"parallel", `{"id":"s",` + row + `},{"needs":["s_1"],"tool":"view","input":{}}`, "code=unknown_need"},
		"family answer":     {"parallel", `{"id":"s",` + row + `},{"needs":["s"],"if":"answers.s == 'y'","tool":"view","input":{}}`, "code=answer_not_exported"},
		"exports answer":    {"parallel", `{"id":"s","exports_answer":true,"tool":"agent","input":{"prompt":"p"},"matrix":{"n":[1]}}`, "code=invalid_placement path=items[0].exports_answer"},
		"family name taken": {"parallel", `{"id":"s",` + row + `},{"id":"s","tool":"view","input":{}}`, "code=duplicate_name"},
		"unknown axis":      {"parallel", `{"id":"s","if":"matrix.m == 1",` + row + `}`, "code=unknown_matrix_axis"},
	} {
		t.Run(name, func(t *testing.T) {
			raw := `{"mode":"` + tc.mode + `","items":[` + tc.items + `]}`
			code, stdout, stderr := c.run(t, "", "batch", "validate", c.writeSpec(t, "bad.json", raw))
			require.NotEqual(t, 0, code, "stdout: %s\nstderr: %s", stdout, stderr)
			require.Contains(t, stdout, tc.want)
		})
	}
}

// A family that finished before the handoff and one that has not started are
// both restored in the resuming process. Fails if the stored row loses the
// family (adoption refuses the duplicate name) or the values (the predicate of
// a row can no longer be decided), or if a family of rows with a skip reads as
// completed.
func TestBatchMatrixFamilySurvivesHandoff(t *testing.T) {
	c := newDurableCLI(t, map[string][]durableTurn{
		"STEP-EARLY":  {sayTurn("early done")},
		"STEP-REVIEW": {askTurn("Ship it?"), sayTurn("review done")},
		"STEP-LEG":    {sayTurn("leg done")},
		"STEP-BOTH":   {sayTurn("both done")},
		"STEP-JOINED": {sayTurn("joined done")},
		"STEP-REPORT": {sayTurn("report done")},
	})
	with := func(item map[string]any, extra map[string]any) map[string]any {
		for key, value := range extra {
			item[key] = value
		}
		return item
	}
	hint := c.paused(t, []string{"Ship it?"}, c.submitItems(t, true,
		agentStep("early", "STEP-EARLY", map[string]any{"matrix": map[string]any{"n": []int{1, 2}}}),
		agentStep("review", "STEP-REVIEW", nil),
		agentStep("gated", "STEP-LEG", with(gatedOn("matrix.n != 2", "review"), map[string]any{"matrix": map[string]any{"n": []int{1, 2, 3}}})),
		agentStep("both", "STEP-BOTH", map[string]any{"needs": []string{"early", "review"}}),
		agentStep("joined", "STEP-JOINED", map[string]any{"needs": []string{"gated"}}),
		agentStep("report", "STEP-REPORT", gatedOn("always() && needs.gated.result == 'skipped'", "gated")))...)[0]
	node := func(n int) string { return fmt.Sprintf("%s.%d", hint.root, n) }
	for _, n := range []int{1, 2} {
		require.Equal(t, "completed", c.state(t, node(n)))
	}
	for _, n := range []int{4, 5, 6} {
		require.Equal(t, "pending", c.state(t, node(n)))
		require.Equal(t, "5", c.query(t, `SELECT definition_version FROM batch_logic_definitions WHERE node_id = ?`, node(n)))
	}
	require.Empty(t, c.provider.seen("STEP-LEG"))

	c.answer(t, hint, "yes")
	out := c.finished(t, hint.root)
	require.Len(t, c.provider.seen("STEP-LEG"), 2)
	require.Contains(t, out, node(5)+" skipped code=condition_false")
	require.Len(t, c.provider.seen("STEP-BOTH"), 1)
	require.Empty(t, c.provider.seen("STEP-JOINED"))
	require.Contains(t, out, node(8)+" skipped code=needs_not_successful")
	require.Len(t, c.provider.seen("STEP-REPORT"), 1)
}
