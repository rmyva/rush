package treee2etest

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// A wake_only deadline of a tree session's batch item becomes a notice in the
// tree and a turn answers it while the item still runs. Fails without the
// SetTreeWalk call in BatchRuntimeFactory.Build (no notice). The program ends
// only when the model has seen the notice.
func TestTimeoutCheckInReachesTreeSession(t *testing.T) {
	const reached = "Timeout reached for batch task"
	f := newFixture(t)
	dir := t.TempDir()
	release := filepath.Join(dir, "release")
	free := func() { _ = os.WriteFile(release, nil, 0o600) }
	t.Cleanup(free)
	f.model.scripts["slow"] = []step{func([]string) toolCall {
		item := f.program("held", filepath.Join(dir, "started"), release)
		// 5 seconds is the smallest deadline the tool accepts.
		item["input"].(map[string]any)["timeout"] = map[string]any{"seconds": 5, "kind": "wake_only"}
		return batchRun(item)
	}}
	f.model.hold = func(users string) bool {
		if strings.Contains(users, reached) {
			free()
		}
		return false
	}

	f.run(t, "t", "CALL-slow")

	f.requireNothingShared(t)
	f.inTree(t, "t", func(count func(string) int) {
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM batch_timeout_checkins`))
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM session_notices WHERE kind = 'timeout_wake_only' AND delivery = 'done' AND reacted = 1`))
		require.Positive(t, count(`SELECT COUNT(*) FROM messages WHERE role = 'user' AND parts LIKE '%`+reached+`%'`))
	})
}
