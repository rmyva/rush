package portable

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/stretchr/testify/require"
)

// handoffAwaitRunning waits until the runner records a started leaf as
// running. The executor sees a start before the owner loop applies it, and a
// handoff of a root with a starting node is refused for that reason alone.
func handoffAwaitRunning(t *testing.T, r *jobbatch.Runner, id jobbatch.ID) {
	t.Helper()
	require.Eventually(t, func() bool {
		v, err := r.View(context.Background(), id)
		return err == nil && v.State == jobbatch.StateRunning
	}, 10*time.Second, time.Millisecond, "leaf %s never reported running", id)
}

// handoffAwaitStart receives the executor's next leaf start, bounded by ctx.
func handoffAwaitStart(t *testing.T, ctx context.Context, e *handoffExec) handoffStart {
	t.Helper()
	select {
	case st := <-e.starts:
		return st
	case <-ctx.Done():
		t.Fatal("the executor never started the expected leaf")
		return handoffStart{}
	}
}

// handoffAwaitFreeze polls (ticker-bounded, no sleeps) until a handoff of
// SOME root is installed: a probe handoff of an unknown root is refused with
// ErrHandoffBusy once any handoff holds the loop.
func handoffAwaitFreeze(t *testing.T, ctx context.Context, r *jobbatch.Runner) {
	t.Helper()
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		perr := r.Handoff(probeCtx, "zz", func(uint64) error { return nil })
		if errors.Is(perr, jobbatch.ErrHandoffBusy) {
			return
		}
		select {
		case <-ticker.C:
		case <-probeCtx.Done():
			t.Fatal("the handoff freeze never installed")
		}
	}
}
