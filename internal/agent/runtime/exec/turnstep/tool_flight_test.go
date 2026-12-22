package turnstep

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	stopctl "github.com/PHPCraftdream/rush/internal/kit/fs/stopcontrol"
	"github.com/stretchr/testify/require"
)

func TestParallelToolsKeepSiblingGraceAfterOneFinishes(t *testing.T) {
	t.Setenv("RUSH_GLOBAL_DIR", t.TempDir())
	t.Setenv("RUSH_GLOBAL_DATA", "")
	t.Setenv("XDG_DATA_HOME", "")
	dir := t.TempDir()
	// Virtual clock: on a loaded machine the sibling's own grace used to run out
	// during the real sleeps, which looked like a cancellation by the first tool.
	synctest.Test(t, func(t *testing.T) { siblingGraceBody(t, dir) })
}

func siblingGraceBody(t *testing.T, dir string) {
	checker := &toolwrap.StopChecker{DataDirectory: dir}
	const grace = 500 * time.Millisecond
	parent, cancelParent := context.WithCancel(context.Background())
	defer cancelParent()
	var flights ToolFlightCount

	type blocking struct {
		name    string
		started chan context.Context
		release chan struct{}
	}
	funcTool := func(b *blocking) fantasy.AgentTool {
		return &flightTestTool{name: b.name, started: b.started, release: b.release}
	}
	tools := []*blocking{
		{name: "one", started: make(chan context.Context, 1), release: make(chan struct{})},
		{name: "two", started: make(chan context.Context, 1), release: make(chan struct{})},
	}
	results := make([]chan error, 2)
	for i, b := range tools {
		gate := toolwrap.WithStopGate([]fantasy.AgentTool{funcTool(b)}, checker, grace)[0]
		results[i] = make(chan error, 1)
		flights.Started()
		go func(i int, gate fantasy.AgentTool) {
			_, err := gate.Run(parent, fantasy.ToolCall{Name: tools[i].name})
			flights.Finished(cancelParent)
			results[i] <- err
		}(i, gate)
	}
	ctx1, ctx2 := <-tools[0].started, <-tools[1].started
	stop := stopctl.Stop{End: time.Now().Add(time.Hour).UTC(), CreatedAt: time.Now().UTC(), Reason: "maintenance", Scope: "local"}
	require.NoError(t, stopctl.Write(dir, stop))
	flights.LatchStop()
	require.Equal(t, 2, flights.Count())
	// Allow both independently-owned gates to observe stop before releasing
	// the first tool (their polling interval is 100ms).
	time.Sleep(150 * time.Millisecond)
	close(tools[0].release)
	err := <-results[0]
	var stopped *toolwrap.ErrStopped
	require.True(t, errors.As(err, &stopped))
	select {
	case <-ctx2.Done():
		t.Fatal("finishing the first parallel tool canceled its sibling")
	case <-time.After(150 * time.Millisecond):
	}
	// Tool two still has its own grace; it cancels itself at its deadline,
	// and only then may the turn generation be canceled.
	err = <-results[1]
	require.True(t, errors.As(err, &stopped))
	require.ErrorIs(t, ctx2.Err(), context.Canceled)
	select {
	case <-parent.Done():
	default:
		t.Fatal("parent generation not canceled after final tool completion")
	}
	select {
	case <-ctx1.Done():
	default:
		t.Fatal("first tool context was not canceled on completion")
	}
}

type flightTestTool struct {
	name    string
	started chan<- context.Context
	release <-chan struct{}
}

func (t *flightTestTool) Info() fantasy.ToolInfo                     { return fantasy.ToolInfo{Name: t.name} }
func (t *flightTestTool) ProviderOptions() fantasy.ProviderOptions   { return nil }
func (t *flightTestTool) SetProviderOptions(fantasy.ProviderOptions) {}
func (t *flightTestTool) Run(ctx context.Context, _ fantasy.ToolCall) (fantasy.ToolResponse, error) {
	t.started <- ctx
	select {
	case <-ctx.Done():
		return fantasy.ToolResponse{}, ctx.Err()
	case <-t.release:
		return fantasy.NewTextResponse("released"), nil
	}
}
