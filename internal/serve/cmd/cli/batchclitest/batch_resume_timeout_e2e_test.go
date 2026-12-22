package clibatchtest

// Leaf declarations across a pause: one process submits a durable batch, two
// more resume it. The production path of batch_resume_e2e_test.go throughout.

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Fails if admission drops `timeout` or continue_on_error, if adoption gives
// the parked step a fresh budget (its second question then carries a later
// deadline), or if a declared timeout keeps the shell's own limits.
func TestBatchDurableTimeoutAndToleranceSurviveResume(t *testing.T) {
	c := newDurableCLI(t, map[string][]durableTurn{
		"STEP-ASK":  {askTurn("Which port?"), askTurn("Which host?"), sayTurn("asker done")},
		"STEP-SLOW": {sayTurn("slow done")},
	})
	// The slow step's model answers only when the test ends.
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	c.provider.before = func(step string, _ int) {
		if step == "STEP-SLOW" {
			select {
			case <-release:
			case <-time.After(90 * time.Second):
			}
		}
	}
	asker, slow := durableItem("STEP-ASK"), durableItem("STEP-SLOW")
	asker["id"], asker["timeout"] = "ask", "1h"
	slow["needs"], slow["timeout"] = []string{"ask"}, "3s"
	missing := map[string]any{
		"tool": "view", "input": map[string]any{"file_path": "no-such-file.txt"},
		"needs": []string{"ask"}, "continue_on_error": true,
	}
	shell := map[string]any{
		"tool": "run_command", "input": map[string]any{"program": "git", "args": []string{"--version"}},
		"needs": []string{"ask"}, "timeout": "5m",
	}

	first := c.paused(t, []string{"Which port?"}, c.submitSpec(t, map[string]any{
		"mode": "parallel", "items": []any{asker, missing, slow, shell},
	})...)[0]
	root := first.root
	const deadlineSQL = `SELECT COALESCE(hard_deadline, 0) FROM batch_questions WHERE node_id = ? ORDER BY question_seq DESC LIMIT 1`
	deadline := c.query(t, deadlineSQL, root+".1")
	require.NotEqual(t, "0", deadline, "the question stores the step's deadline")
	require.Equal(t, "3000000000", c.query(t, `SELECT timeout_ns FROM batch_nodes WHERE node_id = ?`, root+".3"))
	payload := c.query(t, `SELECT task_payload FROM batch_nodes WHERE node_id = ?`, root+".4")
	require.Contains(t, payload, `"background_job_wall_timeout_seconds":0`)
	require.Contains(t, payload, `"background_job_idle_quiet_seconds":0`)

	c.answer(t, first, "8080")
	// A renewed budget would now end at least two seconds later.
	time.Sleep(2 * time.Second)
	second := c.paused(t, []string{"Which host?"}, "batch", "resume", root)[0]
	require.Equal(t, deadline, c.query(t, deadlineSQL, root+".1"), "waiting after a park does not renew the budget")

	c.answer(t, second, "db.local")
	c.endedFailed(t, root)
	state := `SELECT state || '/' || outcome_state FROM batch_nodes WHERE node_id = ?`
	require.Equal(t, "completed/completed", c.query(t, state, root+".1"))
	require.Equal(t, "completed/failed", c.query(t, state, root+".2"), "tolerated")
	require.Equal(t, "timed_out", c.query(t, `SELECT state FROM batch_nodes WHERE node_id = ?`, root+".3"))
	require.Equal(t, "completed/completed", c.query(t, state, root+".4"))
}
