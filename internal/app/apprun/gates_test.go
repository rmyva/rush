package apprun

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/config"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/stretchr/testify/require"
)

func modelsWith(role config.SelectedModelType, model string) *config.Config {
	return &config.Config{Models: map[config.SelectedModelType]config.SelectedModel{
		role: {Provider: "openai", Model: model},
	}}
}

// The gate bodies moved verbatim from the app root; these table tests pin them
// in the child, where the exported functions now live.
//
// Revert-check: dropping the role clause (bypass or review for every role), or
// accepting an empty model id, fails a case.
func TestShouldBypassSubAgentBan(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		role config.SelectedModelType
		cfg  *config.Config
		want bool
	}{
		{"smart with a worker", config.SelectedModelTypeSmart, modelsWith(config.SelectedModelTypeWorker, "w1"), true},
		{"smart with a worker without a model id", config.SelectedModelTypeSmart, modelsWith(config.SelectedModelTypeWorker, ""), false},
		{"smart without a worker", config.SelectedModelTypeSmart, &config.Config{}, false},
		{"fast with a worker", config.SelectedModelTypeFast, modelsWith(config.SelectedModelTypeWorker, "w1"), false},
		{"smart with a nil config", config.SelectedModelTypeSmart, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.want, ShouldBypassSubAgentBan(tc.role, tc.cfg))
		})
	}
}

func TestShouldRunReviewerPass(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		role config.SelectedModelType
		cfg  *config.Config
		want bool
	}{
		{"smart with a reviewer", config.SelectedModelTypeSmart, modelsWith(config.SelectedModelTypeReviewer, "r1"), true},
		{"smart with a reviewer without a model id", config.SelectedModelTypeSmart, modelsWith(config.SelectedModelTypeReviewer, ""), false},
		{"smart without a reviewer", config.SelectedModelTypeSmart, &config.Config{}, false},
		{"fast with a reviewer", config.SelectedModelTypeFast, modelsWith(config.SelectedModelTypeReviewer, "r1"), false},
		{"smart with a nil config", config.SelectedModelTypeSmart, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.want, ShouldRunReviewerPass(tc.role, tc.cfg))
		})
	}
}

// Revert-check: handing the config slice to the spec instead of a copy lets the
// in-place write below reach the spec.
func TestRunAllowlistSpecFromConfigCopiesTheListsInPlace(t *testing.T) {
	t.Parallel()

	src := &config.Permissions{Run: &config.RunPermissions{
		Restrict:   true,
		AllowTools: []string{"view"},
		AllowBash:  []string{"git diff"},
	}}
	spec := RunAllowlistSpecFromConfig(src)

	src.Run.AllowTools[0] = "edit"
	src.Run.AllowBash[0] = "rm"

	require.Equal(t, []string{"view"}, spec.AllowTools)
	require.Equal(t, []string{"git diff"}, spec.AllowBash)
	require.True(t, spec.Restrict)
}

type childSessions struct{ coresession.Service }

// Get returns a child session. Any other method nil-panics, so a pass proves
// the drain path read the session back without the operator-start refusal.
func (childSessions) Get(_ context.Context, id string) (coresession.Session, error) {
	return coresession.Session{ID: id, ParentSessionID: "parent"}, nil
}

// A drain turn continues the session its first turn already resolved and
// claimed: it is read back as is, without the "cannot continue a child
// session" refusal that guards only what an operator may start.
//
// Revert-check: sending the drain turn through ResolveSession (condition
// disabled) turns the read-back into the child-session refusal (and a nil
// panic on the fake).
func TestResolveRunSessionReadsADrainTurnBackAsIs(t *testing.T) {
	t.Parallel()

	p := GateParams{Env: RunEnv{Sessions: func() coresession.Service { return childSessions{} }}}

	sess, err := ResolveRunSession(p, context.Background(), true, "child-1", false)

	require.NoError(t, err)
	require.Equal(t, "child-1", sess.ID)
}

// Revert-check: a constant gap (no doubling) or no cap changes the count of a
// step; dropping the printed guard in End adds a line to the short wait.
func TestWaitNoticePacesItsLines(t *testing.T) {
	t.Parallel()

	var out strings.Builder
	start := time.Unix(1_000_000, 0)
	now := start
	n := WaitNotice{Out: &out, SessionID: "s1", What: "x", First: 30 * time.Second, Now: func() time.Time { return now }}
	tickAt := func(seconds int) int {
		now = start.Add(time.Duration(seconds) * time.Second)
		n.Tick()
		return strings.Count(out.String(), "still waiting")
	}

	n.Tick()
	n.End(nil)
	require.Empty(t, out.String(), "a wait that printed nothing ends silently")

	require.Equal(t, 0, tickAt(0))
	require.Equal(t, 0, tickAt(29))
	// Due at 30, then gaps of 60, 120, 240, 480 and the 600 cap.
	for i, due := range []int{30, 90, 210, 450, 930, 1530, 2130} {
		require.Equal(t, i, tickAt(due-1), "before %ds", due)
		require.Equal(t, i+1, tickAt(due), "at %ds", due)
	}
	require.Contains(t, out.String(), `rush run: session "s1": still waiting after 30s for x`)

	n.End(nil)
	require.Contains(t, out.String(), `rush run: session "s1": done waiting after 35m30s for x`)
	before := out.String()
	n.End(nil)
	require.Equal(t, before, out.String())
	require.Equal(t, 7, tickAt(5000), "the next wait starts its own clock")
}

type ownerCoord struct {
	agent.Coordinator
	busy atomic.Bool
}

func (c *ownerCoord) IsSessionBusy(string) bool { return c.busy.Load() }

// onLine calls fn after the first write that contains want.
type onLine struct {
	strings.Builder
	want string
	fn   func()
}

func (w *onLine) Write(p []byte) (int, error) {
	n, err := w.Builder.Write(p)
	if strings.Contains(string(p), w.want) {
		w.fn()
	}
	return n, err
}

// Revert-check: without notice.Tick the wait is never released or cancelled
// and ends by the deadline; without either End its closing line is missing.
func TestWaitLocalOwnerReleasedSaysWhatItWaitsFor(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		cancel bool
		last   string
	}{
		{"the owner releases", false, "done waiting after"},
		{"the run is cancelled", true, "stopped waiting after"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			coord := &ownerCoord{}
			coord.busy.Store(true)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			out := &onLine{want: "still waiting"}
			out.fn = func() {
				if tc.cancel {
					cancel()
					return
				}
				coord.busy.Store(false)
			}
			p := GateParams{
				Env:    RunEnv{Coord: func() agent.Coordinator { return coord }},
				Stderr: out, WaitNoticeFirst: time.Millisecond,
			}

			err := WaitLocalOwnerReleased(p, ctx, "s1")

			if tc.cancel {
				require.ErrorIs(t, err, context.Canceled)
			} else {
				require.NoError(t, err)
			}
			require.Contains(t, out.String(), `rush run: session "s1": still waiting after`)
			require.Contains(t, out.String(), "for another turn of this process to release the session")
			require.Contains(t, out.String(), tc.last)
		})
	}
}
