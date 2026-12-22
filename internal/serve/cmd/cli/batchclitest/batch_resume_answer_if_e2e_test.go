package clibatchtest

// A person's answer decides a later step's `if`, each command in its own
// process. Nothing of the runtime is substituted; the model is a fake HTTP
// provider.

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func askExportTurn(question, answerID string) durableTurn {
	raw, _ := json.Marshal(map[string]any{"question": question, "answer_id": answerID})
	return durableTurn{tool: "ask_question", args: string(raw)}
}

func agentStep(id, step string, extra map[string]any) map[string]any {
	item := map[string]any{"id": id, "tool": "agent", "input": map[string]any{"prompt": step + ": do your part"}}
	for key, value := range extra {
		item[key] = value
	}
	return item
}

var exportsAnswer = map[string]any{"exports_answer": true}

func gatedOn(condition string, needs ...string) map[string]any {
	return map[string]any{"needs": needs, "if": condition}
}

func (c *durableCLI) submitItems(t *testing.T, resumable bool, items ...any) []string {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"mode": "parallel", "resumable": resumable, "items": items})
	require.NoError(t, err)
	spec := filepath.Join(c.project, "spec.json")
	require.NoError(t, os.WriteFile(spec, raw, 0o600))
	return []string{"batch", "run", "-f", spec}
}

func (c *durableCLI) state(t *testing.T, node string) string {
	t.Helper()
	return c.query(t, `SELECT state FROM batch_nodes WHERE node_id = ?`, node)
}

func (c *durableCLI) decisions(t *testing.T, node string) string {
	t.Helper()
	return c.query(t, `SELECT count(*) FROM batch_logic_decisions WHERE node_id = ?`, node)
}

// Fails if the engine stops reading the consumed answer of an exporting step
// (both answers then skip), or stops dropping the trailing line break (the yes
// case then skips).
func TestBatchDurableAnswerDecidesLaterStep(t *testing.T) {
	for _, tc := range []struct {
		name, answer string
		runs         bool
	}{{"yes", "yes\n", true}, {"no", "no", false}} {
		t.Run(tc.name, func(t *testing.T) {
			c := newDurableCLI(t, map[string][]durableTurn{
				"STEP-REVIEW":  {askExportTurn("Ship it?", "review"), sayTurn("review done")},
				"STEP-PUBLISH": {sayTurn("publish done")},
			})
			hint := c.paused(t, []string{"Ship it?"}, c.submitItems(t, true,
				agentStep("review", "STEP-REVIEW", exportsAnswer),
				agentStep("publish", "STEP-PUBLISH", gatedOn("answers.review == 'yes'", "review")))...)[0]
			publish := hint.root + ".2"

			c.answer(t, hint, tc.answer)
			require.Empty(t, c.provider.seen("STEP-PUBLISH"), "an accepted answer starts nothing")
			require.Equal(t, "pending", c.state(t, publish))

			out := c.finished(t, hint.root)
			if tc.runs {
				require.Len(t, c.provider.seen("STEP-PUBLISH"), 1)
				require.Contains(t, out, "publish done")
				require.Equal(t, "0", c.decisions(t, publish))
				return
			}
			require.Empty(t, c.provider.seen("STEP-PUBLISH"))
			require.Contains(t, out, publish+" skipped code=condition_false")
			require.Equal(t, "1", c.decisions(t, publish))
		})
	}
}

// The exporting step finishes in one process and the decision is taken in the
// next. Also: a step that declares nothing may not use answer_id, and the
// binding happens once. Fails if an adopted root does not reload the value
// (publish is skipped answer_missing), if a second question may rebind it, or
// if any step may export.
func TestBatchDurableAnswerSurvivesHandoffAfterConsumption(t *testing.T) {
	c := newDurableCLI(t, map[string][]durableTurn{
		"STEP-REVIEW": {
			askExportTurn("Ship it?", "review"),
			askExportTurn("Ship it again?", "review"),
			sayTurn("review done"),
		},
		"STEP-GATE":    {askExportTurn("Open the gate?", "gate"), askTurn("Open the gate?"), sayTurn("gate done")},
		"STEP-PUBLISH": {sayTurn("publish done")},
	})
	hints := c.paused(t, []string{"Ship it?", "Open the gate?"}, c.submitItems(t, true,
		agentStep("review", "STEP-REVIEW", exportsAnswer),
		agentStep("gate", "STEP-GATE", nil),
		agentStep("publish", "STEP-PUBLISH", gatedOn("answers.review == 'yes'", "review", "gate")))...)
	byNode := map[string]durableHint{}
	for _, h := range hints {
		byNode[h.node] = h
	}
	root := hints[0].root
	review, gate, publish := root+".1", root+".2", root+".3"
	require.Contains(t, byNode, review)
	require.Contains(t, byNode, gate)

	c.answer(t, byNode[review], "yes")
	left := c.paused(t, []string{"Open the gate?"}, "batch", "resume", root)[0]
	require.Equal(t, gate, left.node)
	require.Equal(t, "completed", c.state(t, review))
	require.Equal(t, "pending", c.state(t, publish))
	require.Equal(t, "0", c.decisions(t, publish))
	require.Empty(t, c.provider.seen("STEP-PUBLISH"))
	require.Equal(t, "1", c.query(t,
		`SELECT count(*) FROM batch_questions WHERE root_id = ? AND export_id IS NOT NULL`, root), "one export, bound once")
	require.Len(t, c.provider.seen("STEP-REVIEW"), 3, "the refused second export lets the turn continue")

	c.answer(t, left, "go")
	out := c.finished(t, root)
	require.Contains(t, out, "publish done")
	require.Len(t, c.provider.seen("STEP-PUBLISH"), 1)
}

// The resuming process dies after the step consumed the answer and before the
// decision. The interrupted step is not run again and nothing is dispatched.
// Fails if a dependant is started on an accepted or consumed answer alone.
func TestBatchDurableProcessDeathBeforeDecisionDispatchesNothing(t *testing.T) {
	c := newDurableCLI(t, map[string][]durableTurn{
		"STEP-REVIEW":  {askExportTurn("Ship it?", "review"), sayTurn("review done")},
		"STEP-PUBLISH": {sayTurn("publish done")},
	})
	consumed, dead := make(chan struct{}, 1), make(chan struct{})
	c.provider.before = func(step string, results int) {
		if step == "STEP-REVIEW" && results == 1 {
			select {
			case consumed <- struct{}{}:
				<-dead
			default:
			}
		}
	}
	hint := c.paused(t, []string{"Ship it?"}, c.submitItems(t, true,
		agentStep("review", "STEP-REVIEW", exportsAnswer),
		agentStep("publish", "STEP-PUBLISH", gatedOn("answers.review == 'yes'", "review")))...)[0]
	publish := hint.root + ".2"
	c.answer(t, hint, "yes")

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	cmd := c.command(ctx, t, "batch", "resume", hint.root)
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	require.NoError(t, cmd.Start())
	select {
	case <-consumed:
	case <-ctx.Done():
		close(dead)
		t.Fatalf("the resumed step never called the model: %v", cmd.Wait())
	}
	require.NoError(t, cmd.Process.Kill())
	_ = cmd.Wait()
	close(dead)
	require.Equal(t, "1", c.query(t,
		`SELECT count(*) FROM batch_answers WHERE root_id = ? AND consumed_message_id IS NOT NULL`, hint.root))

	code, stdout, stderr := c.run(t, "", "batch", "resume", hint.root)
	require.NotEqual(t, 0, code, "stdout: %s\nstderr: %s", stdout, stderr)
	require.Empty(t, c.provider.seen("STEP-PUBLISH"))
	require.Len(t, c.provider.seen("STEP-REVIEW"), 2, "no second execution of the interrupted step")
	require.NotEqual(t, "completed", c.state(t, publish))
}

// A step that finished without asking gives no answer: even != does not run
// its dependant. Fails if a missing answer is compared as an empty string.
func TestBatchDurableUnaskedAnswerSkipsDependant(t *testing.T) {
	c := newDurableCLI(t, map[string][]durableTurn{
		"STEP-REVIEW":  {sayTurn("review done")},
		"STEP-PUBLISH": {sayTurn("publish done")},
	})
	code, stdout, stderr := c.run(t, "", c.submitItems(t, true,
		agentStep("review", "STEP-REVIEW", exportsAnswer),
		agentStep("publish", "STEP-PUBLISH", gatedOn("answers.review != 'no'", "review")))...)
	require.Equal(t, 0, code, "stdout: %s\nstderr: %s", stdout, stderr)
	require.Contains(t, stdout, "skipped code=answer_missing")
	require.Empty(t, c.provider.seen("STEP-PUBLISH"))
}

// Fails if an unattended run accepts a declaration no answer can ever satisfy.
func TestBatchUnattendedRunRefusesExportedAnswer(t *testing.T) {
	c := newDurableCLI(t, map[string][]durableTurn{"STEP-REVIEW": {sayTurn("review done")}})
	code, stdout, stderr := c.run(t, "", c.submitItems(t, false, agentStep("review", "STEP-REVIEW", exportsAnswer))...)
	require.NotEqual(t, 0, code, "stdout: %s\nstderr: %s", stdout, stderr)
	require.Contains(t, stdout+stderr, "no_answer_route")
	require.Empty(t, c.provider.seen("STEP-REVIEW"))
}
