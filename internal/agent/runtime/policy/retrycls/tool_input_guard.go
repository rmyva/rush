package retrycls

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"charm.land/fantasy"
)

// RunawayToolInputFinishTitle is the Finish-part Message of a step that was cut
// because its tool-call arguments degenerated; the exit_reason mapping matches
// on it.
const RunawayToolInputFinishTitle = "Runaway tool input"

// Exit reasons of a run that ended on a cut provider stream.
const (
	ExitIncompleteStream = "incomplete_stream"
	ExitRunawayToolInput = "runaway_tool_input"
)

// StreamExitReason maps a run's error, or its finish title, to the exit reason
// of a cut provider stream; "" when it is neither.
func StreamExitReason(err error, finishTitle string) string {
	var incomplete *IncompleteStreamError
	var runaway *RunawayToolInputError
	switch {
	case errors.As(err, &runaway) || finishTitle == RunawayToolInputFinishTitle:
		return ExitRunawayToolInput
	case errors.As(err, &incomplete) || finishTitle == IncompleteStreamFinishTitle:
		return ExitIncompleteStream
	}
	return ""
}

// RunawayToolInputError reports a step whose tool calls were cancelled before
// any of them ran.
type RunawayToolInputError struct {
	Tool   string
	Reason string
}

func (e *RunawayToolInputError) Error() string {
	return fmt.Sprintf("tool call %q was cancelled before it ran: %s; nothing from this step was executed", e.Tool, e.Reason)
}

// Hint is what the model is told before the step is retried.
func (e *RunawayToolInputError) Hint() string {
	return fmt.Sprintf("Your previous step was cancelled before any of its tool calls ran: %s (last call: `%s`). This usually means the output degenerated into repetition. Nothing was executed. Do not repeat the same call: split large writes or edits into several calls under about 50 KB each, and make only a few calls per step.", e.Reason, e.Tool)
}

type toolInput struct {
	name  string
	first time.Time
	ended bool
}

// ToolInputGuard bounds the tool-call arguments one model step may stream. Every
// delta counts as activity, so no idle guard ever stops a degenerate stream. It
// has no timer: a silent stream is the idle watchdog's business. A zero limit is
// off. Not safe for concurrent use: the stream callbacks are sequential.
type ToolInputGuard struct {
	maxBytes int64
	maxTime  time.Duration
	now      func() time.Time

	bytes int64
	calls map[string]*toolInput
	last  string // the call started last, for the messages
	hint  string // set by the turn's one retry
}

// NewToolInputGuard builds one turn's guard.
func NewToolInputGuard(maxBytes int64, maxTime time.Duration, now func() time.Time) *ToolInputGuard {
	g := &ToolInputGuard{maxBytes: maxBytes, maxTime: maxTime, now: now}
	g.BeginStep()
	return g
}

// BeginStep resets the per-step state: at a new step and at every retry.
func (g *ToolInputGuard) BeginStep() {
	if g != nil {
		g.bytes, g.calls, g.last = 0, map[string]*toolInput{}, ""
	}
}

// Start records a tool call whose arguments begin to stream.
func (g *ToolInputGuard) Start(id, name string) {
	if g != nil {
		g.calls[id], g.last = &toolInput{name: name}, name
	}
}

// End records that a call's arguments are complete.
func (g *ToolInputGuard) End(id string) {
	if g != nil && g.calls[id] != nil {
		g.calls[id].ended = true
	}
}

// Delta counts one argument chunk and returns the error that must end the step
// when it crosses a limit. The time runs from the call's own first chunk:
// reasoning before it can legitimately be long.
func (g *ToolInputGuard) Delta(id string, size int) error {
	if g == nil {
		return nil
	}
	call := g.calls[id]
	if call == nil {
		g.Start(id, "")
		call = g.calls[id]
	}
	if call.first.IsZero() {
		call.first = g.now()
	}
	g.bytes += int64(size)
	if g.maxBytes > 0 && g.bytes > g.maxBytes {
		return &RunawayToolInputError{Tool: call.name, Reason: fmt.Sprintf("the tool-call arguments of one step passed %d KB", g.maxBytes>>10)}
	}
	if g.maxTime > 0 && g.now().Sub(call.first) > g.maxTime {
		return &RunawayToolInputError{Tool: call.name, Reason: fmt.Sprintf("its arguments kept streaming for over %s", g.maxTime)}
	}
	return nil
}

// RetryHint is the text for the retried step, "" before any retry.
func (g *ToolInputGuard) RetryHint() string {
	if g == nil {
		return ""
	}
	return g.hint
}

// cutByLimit reports a step the provider ended on its output limit in the middle
// of a tool call.
func (g *ToolInputGuard) cutByLimit(result *fantasy.AgentResult) *RunawayToolInputError {
	if result == nil || len(result.Steps) == 0 {
		return nil
	}
	step := result.Steps[len(result.Steps)-1]
	if step.FinishReason != fantasy.FinishReasonLength {
		return nil
	}
	cut := false
	for _, call := range g.calls {
		cut = cut || !call.ended
	}
	for _, call := range step.Content.ToolCalls() {
		cut = cut || !json.Valid([]byte(call.Input))
	}
	if !cut {
		return nil
	}
	return &RunawayToolInputError{Tool: g.last, Reason: "the output token limit was reached in the middle of a tool call"}
}

// Run runs one attempt of the turn's stream. A step cut by the guard, or by the
// output limit in the middle of a tool call, is retried once per turn with a
// hint: discard drops the cut calls, reissue prepares the next attempt. A second
// guard hit ends the turn with its error; a second limit cut ends it as usual.
func (g *ToolInputGuard) Run(attempt func() (*fantasy.AgentResult, error), discard func(*RunawayToolInputError), reissue func()) error {
	for {
		result, err := attempt()
		if g == nil {
			return err
		}
		var hit *RunawayToolInputError
		if err == nil {
			hit = g.cutByLimit(result)
		} else if !errors.As(err, &hit) {
			return err
		}
		retry := hit != nil && g.hint == ""
		if hit == nil || (!retry && err == nil) {
			return err
		}
		discard(hit)
		if !retry {
			return err
		}
		g.hint = hit.Hint()
		reissue()
	}
}
