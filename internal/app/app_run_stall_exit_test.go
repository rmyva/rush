package app

// The exit-mapping test for the turn-stall abort: a turn that died through
// the stall policy's causeStall fire path carries agent.ErrTurnStalled in
// its error chain, and exit() must classify that as exit_reason "stalled"
// (non-zero exit, since err stays non-nil).

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/retrycls"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/stretchr/testify/require"
)

// errSessions fails every read, keeping the loop's exit path off the DB.
type errSessions struct {
	session.Service
}

func (errSessions) Get(ctx context.Context, sessionID string) (session.Session, error) {
	return session.Session{}, errors.New("off")
}

// TestExitMapsStallAbort guards exit()'s ErrTurnStalled classification:
// the run envelope must say exit_reason "stalled" and carry a non-nil
// error (non-zero exit) instead of the generic "error".
func TestExitMapsStallAbort(t *testing.T) {
	probe := &App{Sessions: errSessions{}}
	l := &cliLoop{
		env:          probe.runEnv(),
		host:         probe.loopHost(),
		ctx:          t.Context(),
		output:       io.Discard,
		final:        &RunResult{SessionID: "s", ToolCalls: []ToolCallStat{}},
		lastBuffered: &bytes.Buffer{},
	}
	res, err := l.exit(errors.Join(context.Canceled, agent.ErrTurnStalled), "")
	require.Error(t, err)
	require.Equal(t, "stalled", res.ExitReason)
}

// TestExitMapsIncompleteStream guards exit()'s incomplete-stream
// classification: a run that gave up on a *retrycls.IncompleteStreamError
// (or reports it through endedReasonFor) must surface exit_reason
// "incomplete_stream", never the generic "error".
func TestExitMapsIncompleteStream(t *testing.T) {
	probe := &App{Sessions: errSessions{}}
	l := &cliLoop{
		env:          probe.runEnv(),
		host:         probe.loopHost(),
		ctx:          t.Context(),
		output:       io.Discard,
		final:        &RunResult{SessionID: "s", ToolCalls: []ToolCallStat{}},
		lastBuffered: &bytes.Buffer{},
	}
	res, err := l.exit(&retrycls.IncompleteStreamError{Provider: "p", Model: "m", Retries: 1}, "")
	require.Error(t, err)
	require.Equal(t, "incomplete_stream", res.ExitReason)

	l2 := &cliLoop{firstSubmitted: true, ctx: t.Context()}
	require.Equal(t, "incomplete_stream", l2.endedReasonFor(nil, &retrycls.IncompleteStreamError{Provider: "p", Model: "m", Retries: 0}))
}
