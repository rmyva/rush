package treee2etest

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// A tree session with finalization on delegates, seals and answers. Fails if
// BindAgentFinalization is refused for a tree session, the commit hook drops the
// finalization binding of a tree, or the candidate is written through the routed
// message service.
func TestFinalizationInTreeSession(t *testing.T) {
	f := newFixture(t)
	path := filepath.Join(f.cwd, "rush.json")
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	enabled := strings.Replace(string(raw), `"options":{`, `"options":{"finalization":{"enabled":true},`, 1)
	require.NotEqual(t, string(raw), enabled)
	require.NoError(t, os.WriteFile(path, []byte(enabled), 0o600))
	f.model.scripts["final"] = []step{func([]string) toolCall {
		return toolCall{"agent", map[string]any{"prompt": "CALL-finalchild"}}
	}}
	f.model.scripts["finalchild"] = []step{func([]string) toolCall {
		return toolCall{"write", map[string]any{"file_path": "final.txt", "content": "output-of-final"}}
	}}

	require.Contains(t, f.run(t, "t", "CALL-final"), "answered: ")

	f.requireNothingShared(t)
	require.Zero(t, f.sharedCount(t, `SELECT (SELECT COUNT(*) FROM session_agent_finalizations)
		+ (SELECT COUNT(*) FROM session_agent_finalization_tickets)`))
	f.inTree(t, "t", func(count func(string) int) {
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM session_agent_finalizations WHERE session_id = 't' AND phase = 'accepted'`))
		require.Positive(t, count(`SELECT COUNT(*) FROM session_agent_finalization_tickets WHERE session_id = 't'`))
		require.Zero(t, count(`SELECT COUNT(*) FROM session_agent_finalization_tickets WHERE released = 0`))
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM messages m JOIN session_agent_finalizations f
			ON f.candidate_message_id = m.id WHERE m.session_id = 't' AND m.finished_at IS NOT NULL`))
	})
}
