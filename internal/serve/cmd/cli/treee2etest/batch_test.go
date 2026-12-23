package treee2etest

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// program is one run_command batch item.
func (f *fixture) program(args ...string) map[string]any {
	return map[string]any{"tool": "run_command", "input": map[string]any{
		"program": f.model.exe, "args": append([]string{programArg}, args...),
	}}
}

// batchRun starts a detached batch that reports each item.
func batchRun(items ...map[string]any) toolCall {
	return toolCall{"batch_run", map[string]any{"spec": map[string]any{"mode": "parallel", "notify": "each", "items": items}}}
}

// rootOf reads the root id a batch_run result carries.
func rootOf(result string) string { return strings.Trim(result, `"`) }

// Detached jobs reach the model only through notices, after await_tasks ended
// the turn. Fails if BatchPullNotices stays on the shared store.
func TestDetachedJobsReachModelInTreeSession(t *testing.T) {
	f := newFixture(t)
	f.model.scripts["wait"] = []step{
		func([]string) toolCall {
			return batchRun(f.program("one", "sleep"), f.program("two", "sleep"))
		},
		func([]string) toolCall { return toolCall{"await_tasks", map[string]any{"until": "all"}} },
	}

	f.run(t, "t", "CALL-wait")

	require.Len(t, f.model.results["wait"], 1, "await_tasks ends the turn")
	f.requireNothingShared(t)
	f.inTree(t, "t", func(count func(string) int) {
		require.Equal(t, 3, count(`SELECT COUNT(*) FROM batch_nodes WHERE state = 'completed'`))
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM messages WHERE role = 'tool' AND parts LIKE '%Sleeping (all)%'`))
		require.Positive(t, count(`SELECT COUNT(*) FROM messages WHERE role = 'user' AND parts LIKE '%Async job %output-of-one%'`))
		require.Positive(t, count(`SELECT COUNT(*) FROM messages WHERE role = 'user' AND parts LIKE '%Async job %output-of-two%'`))
		require.Positive(t, count(`SELECT COUNT(*) FROM messages WHERE role = 'assistant' AND parts LIKE '%noticed: %output-of-%'`))
		require.Zero(t, count(`SELECT COUNT(*) FROM batch_nodes WHERE notice_selected = 1 AND wake = 1 AND reacted = 0`))
	})
}

// status, output and stop of a live batch. Fails if
// BatchLevel is not split by tree (status answers "unknown"), or CreateControl
// stays on the shared store (stop fails).
func TestBatchControlsInTreeSession(t *testing.T) {
	f := newFixture(t)
	dir := t.TempDir()
	never := dir + "/release"
	f.model.scripts["ctl"] = []step{
		func([]string) toolCall { return batchRun(f.program("held", dir+"/started", never)) },
		func(r []string) toolCall {
			return toolCall{"batch_status", map[string]any{"root_id": rootOf(r[0])}}
		},
		func(r []string) toolCall {
			return toolCall{"batch_output", map[string]any{"root_id": rootOf(r[0]), "node_id": rootOf(r[0]) + ".1", "cursor": 0}}
		},
		func(r []string) toolCall { return toolCall{"batch_stop", map[string]any{"root_id": rootOf(r[0])}} },
	}

	f.run(t, "t", "CALL-ctl")

	results := f.model.results["ctl"]
	require.Len(t, results, 4)
	require.Contains(t, results[1], rootOf(results[0]))
	require.NotContains(t, results[1], `"unknown"`)
	require.Contains(t, results[2], "output_status")
	var stopped struct {
		Accepted bool `json:"accepted"`
	}
	require.NoError(t, json.Unmarshal([]byte(results[3]), &stopped), results[3])
	require.True(t, stopped.Accepted)

	f.requireNothingShared(t)
	f.inTree(t, "t", func(count func(string) int) {
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM batch_control_requests WHERE status = 'answered'`))
		require.Equal(t, 2, count(`SELECT COUNT(*) FROM batch_nodes WHERE state = 'cancelled'`))
	})
}

// A batch of a tree session runs a bash leaf. Fails if agent_turn.go again
// replaces the tools of a tree session outside a fixed list with refusals.
func TestBatchRunsBashLeafInTreeSession(t *testing.T) {
	f := newFixture(t)
	f.model.scripts["bash"] = []step{
		func([]string) toolCall {
			return batchRun(map[string]any{"tool": "bash", "input": map[string]any{"command": "echo output-of-leaf", "description": "leaf"}})
		},
		func([]string) toolCall { return toolCall{"await_tasks", map[string]any{"until": "all"}} },
	}

	f.run(t, "t", "CALL-bash")

	f.requireNothingShared(t)
	f.inTree(t, "t", func(count func(string) int) {
		require.Equal(t, 2, count(`SELECT COUNT(*) FROM batch_nodes WHERE state = 'completed'`))
		require.Positive(t, count(`SELECT COUNT(*) FROM messages WHERE role = 'user' AND parts LIKE '%Async job %output-of-leaf%'`))
	})
}
