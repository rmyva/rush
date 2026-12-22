package batchexec

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/batchdispatch"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/kit/sys/shell/shellbg"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/stretchr/testify/require"
)

func batchShellResult(t *testing.T, ch <-chan jobbatch.Result) jobbatch.Result {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(20 * time.Second):
		t.Fatal("no shell report")
		return jobbatch.Result{}
	}
}

type batchShellHeld struct {
	done      chan struct{}
	observed  chan struct{}
	output    shellbg.ExecutionOutput
	disposals int
	stopErr   error
	entered   chan struct{}
	release   chan struct{}
}

func (h *batchShellHeld) Done() <-chan struct{} {
	if h.observed != nil {
		close(h.observed)
	}
	return h.done
}

func (h *batchShellHeld) Stop(context.Context) error {
	if h.entered != nil {
		close(h.entered)
		<-h.release
	}
	return h.stopErr
}
func (h *batchShellHeld) GetOutput() (string, string, bool, error) { return "", "", false, nil }
func (h *batchShellHeld) ReadOutput(_ context.Context, cursor uint64) (shellbg.ExecutionOutput, error) {
	c := h.output
	if cursor > c.Next {
		cursor = c.Next
	}
	start := cursor
	if start < c.Oldest {
		start = c.Oldest
	}
	offset := start - c.Oldest
	if offset > uint64(len(c.Data)) {
		offset = uint64(len(c.Data))
	}
	c.Data = append([]byte(nil), c.Data[offset:]...)
	c.Truncated = c.Truncated || cursor < c.Oldest
	return shellbg.ExecutionOutput{Data: c.Data, Oldest: c.Oldest, Next: c.Next, EOF: c.EOF, Truncated: c.Truncated}, nil
}
func (h *batchShellHeld) Dispose(context.Context) error { h.disposals++; return nil }

func TestBatchShellStopFeedbackDoesNotSettle(t *testing.T) {
	for _, stopErr := range []error{nil, errors.New("physical refused"), context.DeadlineExceeded} {
		h := &batchShellHeld{done: make(chan struct{}), stopErr: stopErr}
		ctx, cancel := context.WithCancel(t.Context())
		e := NewShell(cancel, Output{Result: batchdispatch.ResultFromResponse}, nil)
		e.Publish(h)
		require.ErrorIs(t, e.Stop(t.Context()), stopErr)
		require.ErrorIs(t, e.Dispose(t.Context()), shellbg.ErrExecutionNotDone)
		select {
		case <-e.finished:
			t.Fatal("Stop settled")
		default:
		}
		leaf := fantasy.NewAgentTool("bash", "", func(context.Context, tools.BashParams, fantasy.ToolCall) (fantasy.ToolResponse, error) {
			return fantasy.NewTextResponse("held"), nil
		})
		reports := make(chan jobbatch.Result, 2)
		go e.Run(ctx, leaf, fantasy.ToolCall{Input: "{}"}, func(r jobbatch.Result) { reports <- r })
		close(h.done)
		require.Equal(t, jobbatch.StateCancelled, batchShellResult(t, reports).State)
		require.NoError(t, e.Dispose(t.Context()))
		select {
		case <-reports:
			t.Fatal("duplicate report")
		default:
		}
	}
}

func TestBatchShellReportRequiresRunAndDone(t *testing.T) {
	for _, holdRun := range []bool{false, true} {
		t.Run(fmt.Sprint(holdRun), func(t *testing.T) {
			runEntered, runRelease := make(chan struct{}), make(chan struct{})
			h := &batchShellHeld{done: make(chan struct{}), observed: make(chan struct{})}
			if holdRun {
				close(h.done)
			} else {
				close(runRelease)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			e := NewShell(cancel, Output{Result: batchdispatch.ResultFromResponse}, nil)
			e.Publish(h)
			leaf := fantasy.NewAgentTool("bash", "", func(context.Context, tools.BashParams, fantasy.ToolCall) (fantasy.ToolResponse, error) {
				close(runEntered)
				<-runRelease
				return fantasy.NewTextResponse("gate"), nil
			})
			reports := make(chan jobbatch.Result, 1)
			go e.Run(ctx, leaf, fantasy.ToolCall{Input: "{}"}, func(r jobbatch.Result) { reports <- r })
			<-runEntered
			if !holdRun {
				select {
				case <-h.observed:
				case <-time.After(time.Second):
					t.Error("Run did not reach completion source")
				}
			}
			select {
			case <-reports:
				t.Error("REPORT_BEFORE_BOTH_GATES")
			case <-time.After(50 * time.Millisecond):
			}
			if holdRun {
				close(runRelease)
			} else {
				close(h.done)
			}
			batchShellResult(t, reports)
			require.NoError(t, e.Dispose(t.Context()))
			require.NoError(t, e.Dispose(t.Context()))
			require.Equal(t, 1, h.disposals)
		})
	}
}

func TestBatchShellEarlyStopAndStreamFields(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	e := NewShell(cancel, Output{Result: batchdispatch.ResultFromResponse}, nil)
	require.NoError(t, e.Stop(t.Context()))
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	require.ErrorIs(t, e.Dispose(t.Context()), shellbg.ErrExecutionNotDone)
	require.NotNil(t, e.published)
	select {
	case <-e.published:
		t.Fatal("publication signaled before Publish")
	default:
	}
	_, err := e.ReadOutput(t.Context(), 0)
	require.ErrorIs(t, err, jobbatch.ErrNotStarted)

	h := &batchShellHeld{output: shellbg.ExecutionOutput{Data: []byte("tail"), Oldest: 12, Next: 16, Truncated: true, EOF: false}}
	e.Publish(h)
	select {
	case _, ok := <-e.published:
		require.False(t, ok, "publication channel must be closed")
	default:
		t.Fatal("publication not signaled after Publish")
	}
	require.Same(t, h, e.handle)

	c, err := e.ReadOutput(t.Context(), 0)
	require.NoError(t, err)
	require.EqualValues(t, 12, c.Oldest)
	require.EqualValues(t, 16, c.Next)
	require.True(t, c.Truncated)
	require.False(t, c.EOF)
	require.Equal(t, "tail", string(c.Data))
}

// A disposed execution refuses a late Stop instead of touching a released handle.
// Revert-check: dropping the `e.disposed` refusal at the top of Stop makes it
// return nil after the handle was released.
func TestBatchShellStopAfterDisposeIsRefused(t *testing.T) {
	h := &batchShellHeld{done: make(chan struct{})}
	ctx, cancel := context.WithCancel(t.Context())
	e := NewShell(cancel, Output{Result: batchdispatch.ResultFromResponse}, nil)
	e.Publish(h)
	leaf := fantasy.NewAgentTool("bash", "", func(context.Context, tools.BashParams, fantasy.ToolCall) (fantasy.ToolResponse, error) {
		return fantasy.NewTextResponse("done"), nil
	})
	reports := make(chan jobbatch.Result, 1)
	go e.Run(ctx, leaf, fantasy.ToolCall{Input: "{}"}, func(r jobbatch.Result) { reports <- r })
	close(h.done)
	batchShellResult(t, reports)
	require.NoError(t, e.Dispose(t.Context()))

	require.ErrorIs(t, e.Stop(t.Context()), jobbatch.ErrReleased)
}

// A shell that finished without ever publishing a retained handle caches the
// response text as one EOF chunk before it reports.
// Revert-check: dropping the `else if e.output.Store != nil` branch of Run
// leaves the cache empty.
func TestBatchShellWithoutHandleCachesResponseText(t *testing.T) {
	var stored []jobbatch.OutputChunk
	_, cancel := context.WithCancel(t.Context())
	e := NewShell(cancel, Output{
		Result: batchdispatch.ResultFromResponse,
		Store:  func(c jobbatch.OutputChunk) { stored = append(stored, c) },
	}, nil)
	leaf := fantasy.NewAgentTool("bash", "", func(context.Context, tools.BashParams, fantasy.ToolCall) (fantasy.ToolResponse, error) {
		return fantasy.NewTextResponse("hello"), nil
	})
	var reported []jobbatch.Result
	e.Run(t.Context(), leaf, fantasy.ToolCall{Input: "{}"}, func(r jobbatch.Result) {
		require.Len(t, stored, 1, "the cache handoff must happen before the report")
		reported = append(reported, r)
	})

	require.Len(t, reported, 1)
	require.Len(t, stored, 1)
	require.Equal(t, "hello", string(stored[0].Data))
	require.EqualValues(t, 5, stored[0].Next)
	require.True(t, stored[0].EOF)
}

// A panic inside the leaf is contained and reported as a failed run, never as
// a completed one.
// Revert-check: not assigning the contained panic to err in Run makes the
// report complete.
func TestBatchShellLeafPanicIsReportedAsFailure(t *testing.T) {
	_, cancel := context.WithCancel(t.Context())
	e := NewShell(cancel, Output{Result: batchdispatch.ResultFromResponse}, nil)
	leaf := fantasy.NewAgentTool("bash", "", func(context.Context, tools.BashParams, fantasy.ToolCall) (fantasy.ToolResponse, error) {
		panic("leaf exploded")
	})
	var reported []jobbatch.Result
	e.Run(t.Context(), leaf, fantasy.ToolCall{Input: "{}"}, func(r jobbatch.Result) { reported = append(reported, r) })

	require.Len(t, reported, 1)
	require.Equal(t, jobbatch.StateFailed, reported[0].State)
	require.Equal(t, "tool_run_error", reported[0].Code)
}

// A job ended by its own limit is the host's end: continue_on_error must not
// cover it.
func TestBatchShellOwnLimitIsAHostFault(t *testing.T) {
	manager := shellbg.NewBackgroundShellManager()
	ctx := shellbg.WithJobWallTimeout(t.Context(), 300*time.Millisecond)
	for command, limited := range map[string]bool{"while :; do :; done": true, "exit 3": false} {
		h, err := manager.StartRetainedOwned(ctx, "owner", t.TempDir(), nil, command, "")
		require.NoError(t, err)
		e := NewShell(func() {}, Output{Result: batchdispatch.ResultFromResponse}, nil)
		e.Publish(h)
		leaf := fantasy.NewAgentTool(tools.BashToolName, "", func(context.Context, struct{}, fantasy.ToolCall) (fantasy.ToolResponse, error) {
			return fantasy.NewTextResponse("returned"), nil
		})
		reports := make(chan jobbatch.Result, 1)
		go e.Run(t.Context(), leaf, fantasy.ToolCall{Input: `{}`}, func(r jobbatch.Result) { reports <- r })
		r := batchShellResult(t, reports)
		require.Equal(t, jobbatch.StateFailed, r.State, command)
		require.Equal(t, limited, r.Fault, command)
		require.NoError(t, e.Dispose(t.Context()))
	}
}
