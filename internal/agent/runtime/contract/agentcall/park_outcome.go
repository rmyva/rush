package agentcall

import (
	"context"
	"errors"
	"sync"
)

type (
	ParkOutcome struct {
		Depth    int
		Sequence uint64
		// CHILD RA2a: the exact ask identity carried from AskQuestionTool.Run
		// through the step context, so the durable P frame addresses the
		// originating tool call.
		ToolCallID string
		Options    []string
	}
	AskStep struct {
		Calls int
		Alone bool
		// CHILD RA2a: tool call id, suggested options and the EXACT
		// currentAssistant.Parts index of this ask_question call, tracked
		// by the turn stream and keyed by the exact tool call id.
		ToolCallID   string
		Options      []string
		CallPosition int
		// AnswerID names the question whose answer the step exports.
		AnswerID string
	}
	askStepContextKey int
	AskStepRegistry   struct {
		mu              sync.Mutex
		calls           int
		onlyAskQuestion bool
		positions       map[string]int // exact tool call id -> currentAssistant.Parts index
	}
)

func (ParkOutcome) Error() string { return "agent call parked" }

var ErrParkStepNotAlone = errors.New("park step is not alone")

// ErrParkNotQuiet rejects a durable park ask while batch descendants are
// live, incomplete or unknown (CHILD RA2a; fail closed when no read exists).
var ErrParkNotQuiet = errors.New("park step: batch descendants are not quiet")

const stepKey, registryKey askStepContextKey = iota, iota + 1

func put(c context.Context, k, v any) context.Context { return context.WithValue(c, k, v) }
func get(c context.Context, k any) any                { return c.Value(k) }

func WithAskStep(c context.Context, s AskStep) context.Context { return put(c, stepKey, s) }

func AskStepFrom(c context.Context) (AskStep, bool) { v, ok := get(c, stepKey).(AskStep); return v, ok }

func WithAskStepRegistry(c context.Context, r *AskStepRegistry) context.Context {
	return put(c, registryKey, r)
}

func AskStepRegistryFrom(c context.Context) (*AskStepRegistry, bool) {
	v, ok := get(c, registryKey).(*AskStepRegistry)
	return v, ok
}

func (r *AskStepRegistry) lock() func() { r.mu.Lock(); return r.mu.Unlock }
func (r *AskStepRegistry) Reset() {
	defer r.lock()()
	r.calls, r.onlyAskQuestion = 0, false
	r.positions = nil
}

func (r *AskStepRegistry) RecordTool(n string) {
	defer r.lock()()
	r.onlyAskQuestion, r.calls = r.calls == 0 && n == "ask_question", r.calls+1
}

// RecordToolCall records one streamed tool call, remembering the EXACT
// currentAssistant.Parts index of that tool call id (CHILD RA2a).
func (r *AskStepRegistry) RecordToolCall(n, toolCallID string, position int) {
	defer r.lock()()
	r.onlyAskQuestion, r.calls = r.calls == 0 && n == "ask_question", r.calls+1
	if toolCallID != "" && position >= 0 {
		if r.positions == nil {
			r.positions = make(map[string]int)
		}
		r.positions[toolCallID] = position
	}
}

func (r *AskStepRegistry) Snapshot() AskStep {
	defer r.lock()()
	return AskStep{Calls: r.calls, Alone: r.calls == 1 && r.onlyAskQuestion}
}

// SnapshotFor snapshots the step keyed by the EXACT tool call id, carrying
// that call's recorded currentAssistant.Parts index.
func (r *AskStepRegistry) SnapshotFor(toolCallID string) AskStep {
	defer r.lock()()
	return AskStep{Calls: r.calls, Alone: r.calls == 1 && r.onlyAskQuestion, CallPosition: r.positions[toolCallID]}
}
