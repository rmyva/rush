package clibatchtest

// Resume of a durable batch whose questions passed their deadline. The tests
// move the deadline in the store instead of waiting for it; everything else is
// the production path of batch_resume_e2e_test.go.

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

const (
	expireQuestionSQL = `UPDATE batch_questions SET expires_at = ? WHERE node_id = ?`
	closeWindowSQL    = `UPDATE batch_questions SET resume_by = ? WHERE node_id = ?`
)

func durableItem(step string) map[string]any {
	return map[string]any{"tool": "agent", "input": map[string]any{"prompt": step + ": do your part"}}
}

func (c *durableCLI) submitSpec(t *testing.T, spec map[string]any) []string {
	t.Helper()
	spec["resumable"] = true
	raw, err := json.Marshal(spec)
	require.NoError(t, err)
	path := filepath.Join(c.project, "spec.json")
	require.NoError(t, os.WriteFile(path, raw, 0o600))
	return []string{"batch", "run", "-f", path}
}

// pastDeadline is a deadline that has just passed.
func pastDeadline() int64 { return time.Now().Unix() - 5 }

// move rewrites one stored deadline of a step's question into the past.
func (c *durableCLI) move(t *testing.T, statement, node string) {
	t.Helper()
	conn, err := db.Connect(context.Background(), c.data)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.ReleaseConn(conn)) }()
	result, err := conn.ExecContext(context.Background(), statement, pastDeadline(), node)
	require.NoError(t, err)
	changed, err := result.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(1), changed, statement)
}

func (c *durableCLI) nodeOutcome(t *testing.T, node string) string {
	t.Helper()
	return c.query(t, `SELECT state || '/' || outcome_code FROM batch_nodes WHERE node_id = ?`, node)
}

// endedFailed runs a resume that must finish the root as failed.
func (c *durableCLI) endedFailed(t *testing.T, root string) string {
	t.Helper()
	code, stdout, stderr := c.run(t, "", "batch", "resume", root)
	require.Equal(t, 1, code, "stdout: %s\nstderr: %s", stdout, stderr)
	require.Contains(t, stdout, "batch "+root+" failed")
	return stdout
}

func hintsByNode(hints []durableHint) map[string]durableHint {
	byNode := map[string]durableHint{}
	for _, h := range hints {
		byNode[h.node] = h
	}
	return byNode
}

func twoAskers() map[string][]durableTurn {
	return map[string][]durableTurn{
		"STEP-ONE": {askTurn("Which port?"), sayTurn("step one done")},
		"STEP-TWO": {askTurn("Which region?"), sayTurn("step two done")},
	}
}

// Fails if driveLocalRoot returns early on GateAllExpired, or if the timeout
// goes through the path continue_on_error covers. The answered question has
// passed its TTL too: an accepted answer lives until resume-by.
func TestBatchDurableExpiredAndAnsweredQuestions(t *testing.T) {
	c := newDurableCLI(t, twoAskers())
	tolerant := durableItem("STEP-ONE")
	tolerant["continue_on_error"] = true
	hints := c.paused(t, []string{"Which port?", "Which region?"}, c.submitSpec(t, map[string]any{
		"mode": "parallel", "items": []any{tolerant, durableItem("STEP-TWO")},
	})...)
	root := hints[0].root
	c.answer(t, hintsByNode(hints)[root+".2"], "eu")
	c.move(t, expireQuestionSQL, root+".1")
	c.move(t, expireQuestionSQL, root+".2")

	out := c.endedFailed(t, root)
	require.Contains(t, out, "step two done eu")
	require.NotContains(t, out, "unused answer")
	require.Equal(t, "timed_out/question_expired", c.nodeOutcome(t, root+".1"))
	require.Equal(t, "completed", c.query(t, `SELECT state FROM batch_nodes WHERE node_id = ?`, root+".2"))
	require.Len(t, c.provider.seen("STEP-ONE"), 1, "an expired step runs no more")
	c.requireOneResult(t, c.childSession(t, root+".2"), "call-STEP-TWO-0")
}

// Fails if the drive does not apply the expiry, or drives the expired leaf.
func TestBatchDurableExpiredQuestionBesideWaitingOne(t *testing.T) {
	c := newDurableCLI(t, twoAskers())
	root := c.paused(t, []string{"Which port?", "Which region?"}, c.submitSpec(t, map[string]any{
		"mode": "parallel", "items": []any{durableItem("STEP-ONE"), durableItem("STEP-TWO")},
	})...)[0].root
	c.move(t, expireQuestionSQL, root+".1")

	left := c.paused(t, []string{"Which region?"}, "batch", "resume", root)[0]
	require.Equal(t, root+".2", left.node)
	require.Equal(t, "timed_out/question_expired", c.nodeOutcome(t, root+".1"))

	c.answer(t, left, "eu")
	require.Contains(t, c.endedFailed(t, root), "step two done eu")
	require.Len(t, c.provider.seen("STEP-ONE"), 1)
}

// Fails if driveLocalRoot returns early on GateAllExpired: the second step then
// never starts, and on_fail never applies.
func TestBatchDurableExpiredQuestionThenSequentialStep(t *testing.T) {
	for _, onFail := range []string{"continue", "stop"} {
		t.Run(onFail, func(t *testing.T) {
			c := newDurableCLI(t, map[string][]durableTurn{
				"STEP-ONE": {askTurn("Which port?"), sayTurn("step one done")},
				"STEP-TWO": {sayTurn("step two done")},
			})
			root := c.paused(t, []string{"Which port?"}, c.submitSpec(t, map[string]any{
				"mode": "sequential", "on_fail": onFail,
				"items": []any{durableItem("STEP-ONE"), durableItem("STEP-TWO")},
			})...)[0].root
			c.move(t, expireQuestionSQL, root+".1")

			out := c.endedFailed(t, root)
			require.Equal(t, "timed_out/question_expired", c.nodeOutcome(t, root+".1"))
			state := c.query(t, `SELECT state FROM batch_nodes WHERE node_id = ?`, root+".2")
			if onFail == "continue" {
				require.Equal(t, "completed", state)
				require.Contains(t, out, "step two done")
				return
			}
			require.Equal(t, "skipped", state)
			require.Empty(t, c.provider.seen("STEP-TWO"))
		})
	}
}

// Fails if the expiry is written around the engine: needs/if are then never
// decided.
func TestBatchDurableExpiredQuestionDecidesPredicates(t *testing.T) {
	c := newDurableCLI(t, map[string][]durableTurn{
		"STEP-ONE": {askTurn("Which port?"), sayTurn("step one done")},
		"STEP-TWO": {sayTurn("step two done")},
		"STEP-SIX": {sayTurn("step six done")},
	})
	asker, onFailure, onSuccess := durableItem("STEP-ONE"), durableItem("STEP-TWO"), durableItem("STEP-SIX")
	asker["id"] = "ask"
	onFailure["id"], onFailure["needs"], onFailure["if"] = "rescue", []string{"ask"}, "failure()"
	onSuccess["id"], onSuccess["needs"] = "follow", []string{"ask"}
	root := c.paused(t, []string{"Which port?"}, c.submitSpec(t, map[string]any{
		"mode": "parallel", "items": []any{asker, onFailure, onSuccess},
	})...)[0].root
	c.move(t, expireQuestionSQL, root+".1")

	require.Contains(t, c.endedFailed(t, root), "step two done")
	require.Equal(t, "skipped", c.query(t, `SELECT state FROM batch_nodes WHERE node_id = ?`, root+".3"))
	require.Empty(t, c.provider.seen("STEP-SIX"))
}

// Fails if ResumeLocalRoot drops the unused-answer report, or if
// closeDueQuestion leaves an answer past resume-by waiting.
func TestBatchDurableAnswerPastResumeWindowIsReported(t *testing.T) {
	c := newDurableCLI(t, map[string][]durableTurn{
		"STEP-ONE": {askTurn("Which port?"), sayTurn("step one done")},
	})
	hint := c.paused(t, []string{"Which port?"}, c.submit(t, "parallel", "STEP-ONE")...)[0]
	c.answer(t, hint, "8080")
	c.move(t, closeWindowSQL, hint.node)

	require.Contains(t, c.endedFailed(t, hint.root), "unused answer: node="+hint.node)
	require.Equal(t, "timed_out/question_expired", c.nodeOutcome(t, hint.node))
	require.Equal(t, "8080", c.query(t,
		`SELECT answer_text FROM batch_answers WHERE node_id = ? AND consumed_message_id IS NULL`, hint.node))
	require.Len(t, c.provider.seen("STEP-ONE"), 1)
}

// The deadline passes while the resuming process runs another step. Fails if
// waitRootOrPause stops applying expiries in a resuming process.
func TestBatchDurableQuestionExpiresDuringResume(t *testing.T) {
	c := newDurableCLI(t, twoAskers())
	hints := c.paused(t, []string{"Which port?", "Which region?"}, c.submitSpec(t, map[string]any{
		"mode": "parallel", "items": []any{durableItem("STEP-ONE"), durableItem("STEP-TWO")},
	})...)
	root := hints[0].root
	c.answer(t, hintsByNode(hints)[root+".2"], "eu")

	// STEP-TWO's answered request stays open until STEP-ONE has ended.
	var state string
	var hookErr error
	c.provider.before = func(step string, results int) {
		if step != "STEP-TWO" || results != 1 {
			return
		}
		conn, err := db.Connect(context.Background(), c.data)
		if err != nil {
			hookErr = err
			return
		}
		defer func() { _ = db.ReleaseConn(conn) }()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, hookErr = conn.ExecContext(ctx, expireQuestionSQL, pastDeadline(), root+".1")
		for hookErr == nil && state != "timed_out" {
			time.Sleep(50 * time.Millisecond)
			hookErr = conn.QueryRowContext(ctx, `SELECT state FROM batch_nodes WHERE node_id = ?`, root+".1").Scan(&state)
		}
	}

	require.Contains(t, c.endedFailed(t, root), "step two done eu")
	require.NoError(t, hookErr, "STEP-ONE did not end while STEP-TWO ran")
	require.Equal(t, "timed_out", state)
}
