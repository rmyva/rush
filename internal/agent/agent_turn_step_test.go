package agent

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/retrycls"
	"github.com/PHPCraftdream/rush/internal/config"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

var errStopAfterStepFinish = errors.New("stop after step finish")

type sentinelSessionService struct {
	session.Service
}

func (sentinelSessionService) Get(context.Context, string) (session.Session, error) {
	return session.Session{}, errStopAfterStepFinish
}

// TestOnStepFinishRecordsLoopDetectionOnTheTrippingStep pins task #940's
// ordering invariant directly against onStepFinish's own phase methods
// (recordStepHistory then recordStepFinish), not just against the
// underlying hasRepeatedToolCalls algorithm TestLoopDetection_OnStepFinishOrdering
// already covers: if recordStepFinish ran BEFORE recordStepHistory for a
// given step, loopDetected would still hold the PREVIOUS step's (false)
// value when this step is the one that trips the detector -- the finish
// text would come out empty instead of carrying the loop message, and no
// later OnStepFinish call would ever go back and fix it.
func TestOnStepFinishRecordsLoopDetectionOnTheTrippingStep(t *testing.T) {
	// loopDetectionWindowSize/loopDetectionMaxRepeats (loop_detection.go)
	// are the real production constants (10, 5) -- this fixture is built
	// against those exact values, matching TestLoopDetection_OnStepFinishOrdering's
	// own sequence shape.
	mkRepeat := func() fantasyStepFinishFixture {
		return fantasyStepFinishFixture{name: "batch_output", input: `{"id":"j1"}`, output: "running"}
	}

	var sequence []fantasyStepFinishFixture
	for i := 0; i < 4; i++ {
		sequence = append(sequence, fantasyStepFinishFixture{name: "other", input: "{}", output: "r"})
	}
	for i := 0; i < 6; i++ {
		sequence = append(sequence, mkRepeat())
	}

	assistant := &message.Message{ID: "asst-1", SessionID: "sess-1"}
	ts := &turnStream{
		a:              &sessionAgent{sessions: sentinelSessionService{}},
		call:           SessionAgentCall{SessionID: "sess-1"},
		bumpActivity:   func() {},
		stopCheckpoint: func() {},
		drainPendingUI: func() {},
	}
	ts.currentAssistant = assistant

	firedOnStep := -1
	for i, f := range sequence {
		step := makeToolStep(f.name, f.input, f.output)
		// recordStepFinish's empty-stream guard only looks at
		// currentAssistant's accumulated content, which in production is
		// populated by the separate OnToolCall callback, not OnStepFinish.
		// Simulate that here so the guard doesn't short-circuit before
		// loop detection ever gets a chance to run.
		assistant.AddToolCall(message.ToolCall{ID: f.name, Name: f.name, Finished: true})
		// The sentinel Get returns after recordStepFinish, so this drives the
		// real callback through the phases under test without a full session.
		require.ErrorIs(t, ts.onStepFinish(step), errStopAfterStepFinish)

		if fin, ok := lastFinishPart(assistant); ok && strings.Contains(fin.Message, "batch_output") {
			firedOnStep = i
			break
		}
	}

	require.Equal(t, 9, firedOnStep, "loop detection must surface in the finish text on the tripping step itself (index 9: the 6th identical repeat), not a step later")

	fin, ok := lastFinishPart(assistant)
	require.True(t, ok)
	require.Contains(t, fin.Message, "batch_output", "the loop-detected finish text must name the repeated tool")
}

type fantasyStepFinishFixture struct {
	name, input, output string
}

func lastFinishPart(m *message.Message) (message.Finish, bool) {
	for _, part := range m.Parts {
		if f, ok := part.(message.Finish); ok {
			return f, true
		}
	}
	return message.Finish{}, false
}

// TestRecordStepFinishIncompleteStream pins the incomplete-stream branch of
// recordStepFinish (lane RUSH-EMPTYTURN): a step whose provider stream
// closed with FinishReasonUnknown AFTER content arrived (reasoning or a
// tool call) is an INCOMPLETE step — recorded as a FinishReasonError
// titled "Incomplete stream" so the coordinator's stream_stall_retries
// loop retries it. The empty-stream guard ("Empty response") and clean
// finishes are unchanged.
func TestRecordStepFinishIncompleteStream(t *testing.T) {
	conn := batchFixtureConnNoFK(t)
	svc := message.NewService(db.New(conn))
	mkTS := func() *turnStream {
		ts := &turnStream{
			a:              &sessionAgent{messages: svc},
			call:           SessionAgentCall{SessionID: "incomplete-step"},
			smartModel:     Model{ModelCfg: config.SelectedModel{Provider: "prov", Model: "mod"}},
			drainPendingUI: func() {},
		}
		ts.currentAssistant = &message.Message{ID: "asst-1", SessionID: "incomplete-step"}
		return ts
	}

	t.Run("unknown finish with reasoning records incomplete stream", func(t *testing.T) {
		ts := mkTS()
		ts.currentAssistant.Parts = append(ts.currentAssistant.Parts, message.ReasoningContent{Thinking: "considering..."})
		require.NoError(t, ts.recordStepFinish(message.FinishReasonUnknown))
		fin, ok := lastFinishPart(ts.currentAssistant)
		require.True(t, ok)
		require.Equal(t, message.FinishReasonError, fin.Reason)
		require.Equal(t, retrycls.IncompleteStreamFinishTitle, fin.Message)
		require.Contains(t, fin.Details, "prov")
		require.Contains(t, fin.Details, "mod")
	})

	t.Run("unknown finish with a tool call records incomplete stream", func(t *testing.T) {
		ts := mkTS()
		ts.currentAssistant.AddToolCall(message.ToolCall{ID: "call-1", Name: "probe_tool", Input: "{}", Finished: true})
		require.NoError(t, ts.recordStepFinish(message.FinishReasonUnknown))
		fin, ok := lastFinishPart(ts.currentAssistant)
		require.True(t, ok)
		require.Equal(t, retrycls.IncompleteStreamFinishTitle, fin.Message)
	})

	t.Run("unknown finish with no content is still Empty response", func(t *testing.T) {
		ts := mkTS()
		require.NoError(t, ts.recordStepFinish(message.FinishReasonUnknown))
		fin, ok := lastFinishPart(ts.currentAssistant)
		require.True(t, ok)
		require.Equal(t, "Empty response", fin.Message)
	})

	t.Run("clean end_turn finish is untouched", func(t *testing.T) {
		ts := mkTS()
		ts.currentAssistant.Parts = append(ts.currentAssistant.Parts, message.TextContent{Text: "answer"})
		require.NoError(t, ts.recordStepFinish(message.FinishReasonEndTurn))
		fin, ok := lastFinishPart(ts.currentAssistant)
		require.True(t, ok)
		require.Equal(t, message.FinishReasonEndTurn, fin.Reason)
		require.Empty(t, fin.Message)
	})
}
