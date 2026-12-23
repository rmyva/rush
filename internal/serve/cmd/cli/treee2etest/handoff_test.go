package treee2etest

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A paused batch nobody takes for a week is stopped by the next rush that runs
// maintenance. Fails without the EachTreeWriterAfter walk in
// BatchMaintenancePass (the handoff stays), or if that walk expires with age 0
// (the fresh handoff is stopped too).
func TestUnclaimedHandoffExpiresInTree(t *testing.T) {
	f := newFixture(t)
	paused := f.pausedBatch(t)

	f.run(t, "early", "EARLY-TEXT")
	require.Contains(t, f.rush(t, "batch", "show", paused.Root), "handed off, not taken: since=")

	f.ageTree(t, paused.Owner, `UPDATE batch_adoptions SET updated_at = updated_at - 691200`)
	f.run(t, "later", "LATER-TEXT")

	shown := f.rush(t, "batch", "show", paused.Root)
	require.NotContains(t, shown, "handed off, not taken")
	f.requireNothingShared(t)
	f.inTree(t, paused.Owner, func(count func(string) int) {
		require.Equal(t, 2, count(`SELECT COUNT(*) FROM batch_nodes WHERE state = 'cancelled' AND outcome_code = 'handoff_expired'`))
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM batch_adoptions WHERE state = 'released'`))
	})
}
