package retrycls

import (
	"errors"
	"testing"
	"time"

	"charm.land/fantasy"
	"github.com/stretchr/testify/require"
)

func newTestGuard() (*ToolInputGuard, func(time.Duration)) {
	now := time.Unix(1_800_000_000, 0)
	g := NewToolInputGuard(256<<10, 10*time.Minute, func() time.Time { return now })
	return g, func(d time.Duration) { now = now.Add(d) }
}

func TestToolInputGuardLimits(t *testing.T) {
	t.Parallel()
	t.Run("one huge call", func(t *testing.T) {
		t.Parallel()
		g, _ := newTestGuard()
		g.Start("a", "multiedit")
		require.NoError(t, g.Delta("a", 256<<10))
		var hit *RunawayToolInputError
		require.ErrorAs(t, g.Delta("a", 1), &hit)
		require.Equal(t, "multiedit", hit.Tool)
		require.Contains(t, hit.Reason, "256 KB")
	})
	t.Run("many small calls add up within one step", func(t *testing.T) {
		t.Parallel()
		g, _ := newTestGuard()
		var err error
		calls := 0
		for ; err == nil && calls < 2000; calls++ {
			id := string(rune(calls))
			g.Start(id, "run_command")
			err = g.Delta(id, 210)
			g.End(id)
		}
		require.Error(t, err)
		g.BeginStep()
		g.Start("next", "run_command")
		require.NoError(t, g.Delta("next", 210), "a new step starts from zero")
	})
	t.Run("time runs from the call's own first chunk", func(t *testing.T) {
		t.Parallel()
		g, advance := newTestGuard()
		advance(30 * time.Minute) // long reasoning
		g.Start("a", "write")
		advance(5 * time.Minute)
		require.NoError(t, g.Delta("a", 96<<10))
		g.Start("b", "write")
		advance(6 * time.Minute)
		require.NoError(t, g.Delta("b", 1), "b only began now")
		advance(4*time.Minute + time.Second)
		require.NoError(t, g.Delta("b", 1))
		require.ErrorContains(t, g.Delta("a", 1), "over 10m")
	})
	t.Run("zero is off", func(t *testing.T) {
		t.Parallel()
		now := time.Now()
		g := NewToolInputGuard(0, 0, func() time.Time { return now })
		g.Start("a", "write")
		require.NoError(t, g.Delta("a", 1<<30))
		now = now.Add(24 * time.Hour)
		require.NoError(t, g.Delta("a", 1<<30))
	})
}

func lengthStep(input string) *fantasy.AgentResult {
	step := fantasy.StepResult{Response: fantasy.Response{FinishReason: fantasy.FinishReasonLength}}
	if input != "" {
		step.Content = fantasy.ResponseContent{fantasy.ToolCallContent{ToolCallID: "a", ToolName: "write", Input: input}}
	}
	return &fantasy.AgentResult{Steps: []fantasy.StepResult{step}}
}

func TestToolInputGuardRunRetriesOnce(t *testing.T) {
	t.Parallel()
	runaway := &RunawayToolInputError{Tool: "write", Reason: "too much"}
	other := errors.New("provider down")
	cases := []struct {
		name                         string
		results                      []*fantasy.AgentResult
		errs                         []error
		attempts, discards, reissues int
		want                         error
	}{
		{"clean", []*fantasy.AgentResult{nil}, []error{nil}, 1, 0, 0, nil},
		{"another error is not ours", []*fantasy.AgentResult{nil}, []error{other}, 1, 0, 0, other},
		{"recovered", []*fantasy.AgentResult{nil, nil}, []error{runaway, nil}, 2, 1, 1, nil},
		{"second hit ends the turn", []*fantasy.AgentResult{nil, nil}, []error{runaway, runaway}, 2, 2, 1, runaway},
		{"output limit inside a call", []*fantasy.AgentResult{lengthStep(`{"content":"abc`), nil}, []error{nil, nil}, 2, 1, 1, nil},
		{"output limit twice ends as usual", []*fantasy.AgentResult{lengthStep(`{"a`), lengthStep(`{"a`)}, []error{nil, nil}, 2, 1, 1, nil},
		{"output limit in plain text", []*fantasy.AgentResult{lengthStep("")}, []error{nil}, 1, 0, 0, nil},
		{"output limit after a complete call", []*fantasy.AgentResult{lengthStep(`{"a":1}`)}, []error{nil}, 1, 0, 0, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			g, _ := newTestGuard()
			attempts, discards, reissues := 0, 0, 0
			err := g.Run(func() (*fantasy.AgentResult, error) {
				attempts++
				return tc.results[attempts-1], tc.errs[attempts-1]
			}, func(*RunawayToolInputError) { discards++ }, func() { reissues++ })
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, []int{tc.attempts, tc.discards, tc.reissues}, []int{attempts, discards, reissues})
			require.Equal(t, tc.reissues > 0, g.RetryHint() != "")
		})
	}
}

func TestToolInputGuardUnfinishedCallAtTheOutputLimit(t *testing.T) {
	t.Parallel()
	g, _ := newTestGuard()
	g.Start("a", "write")
	require.NotNil(t, g.cutByLimit(lengthStep("")), "the provider never completed the call")
	g.End("a")
	require.Nil(t, g.cutByLimit(lengthStep("")))
}

func TestStreamExitReason(t *testing.T) {
	t.Parallel()
	require.Equal(t, ExitRunawayToolInput, StreamExitReason(errors.Join(errors.New("x"), &RunawayToolInputError{}), ""))
	require.Equal(t, ExitRunawayToolInput, StreamExitReason(nil, RunawayToolInputFinishTitle))
	require.Equal(t, ExitIncompleteStream, StreamExitReason(&IncompleteStreamError{}, ""))
	require.Empty(t, StreamExitReason(errors.New("x"), "Provider Error"))
}
