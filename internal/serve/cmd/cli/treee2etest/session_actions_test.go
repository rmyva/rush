package treee2etest

import (
	"database/sql"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// reset wipes a tree session in its tree and keeps the session. Fails if
// BatchResetSessionHistory wipes through a.DB().
func TestResetOfTreeSession(t *testing.T) {
	f := newFixture(t)
	f.run(t, "moved", "FIRST-TEXT")

	f.rush(t, "sessions", "reset", "moved")

	f.inTree(t, "moved", func(count func(string) int) {
		require.Zero(t, count(`SELECT COUNT(*) FROM messages WHERE session_id = 'moved'`))
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM sessions WHERE id = 'moved' AND message_count = 0`))
	})
	f.requireNothingShared(t)
	f.run(t, "moved", "SECOND-TEXT")
	shown := f.rush(t, "sessions", "show", "moved", "--with-messages")
	require.Contains(t, shown, "SECOND-TEXT")
	require.NotContains(t, shown, "FIRST-TEXT")
}

// gc --jobs-older-than counts and purges finished batch work of trees. Fails if
// GcBatchRetention drops EachTreeWriter.
func TestGcPurgesBatchWorkOfTreeSession(t *testing.T) {
	f := newFixture(t)
	f.model.scripts["wait"] = []step{
		func([]string) toolCall { return batchRun(f.program("one", "sleep")) },
		func([]string) toolCall { return toolCall{"await_tasks", map[string]any{"until": "all"}} },
	}
	f.run(t, "t", "CALL-wait")
	f.ageTree(t, "t", `UPDATE batch_nodes SET updated_at = updated_at - 7200`)

	preview := f.rush(t, "sessions", "gc", "--jobs-older-than", "1h", "--dry-run", "--json")
	require.Contains(t, preview, `"batch_nodes":1`)
	f.rush(t, "sessions", "gc", "--jobs-older-than", "1h")

	f.inTree(t, "t", func(count func(string) int) {
		require.Zero(t, count(`SELECT COUNT(*) FROM batch_nodes`))
		require.Positive(t, count(`SELECT COUNT(*) FROM messages`))
	})
}

// kill reports the held batch root of a tree session. Fails if
// BatchKillLiveNote reads the shared store only.
func TestKillReportsBatchWorkOfTreeSession(t *testing.T) {
	f := newFixture(t)
	paused := f.pausedBatch(t)

	code, stdout, stderr := f.exit(t, "", "sessions", "kill", paused.Owner)

	require.NotZero(t, code, "stdout: %s\nstderr: %s", stdout, stderr)
	require.Contains(t, strings.Join(strings.Fields(stderr), " "), "is not stopped by killing the lock holder")
}

// inject into a sub-agent with an open durable question is refused: the question
// is in the tree. Fails if cliInjectDurableQuestionGuard drops Routed(sessions).
func TestInjectIntoAskingChildOfTreeSessionIsRefused(t *testing.T) {
	f := newFixture(t)
	paused := f.pausedBatch(t)
	var child string
	var before int
	f.treeDB(t, paused.Owner, func(conn *sql.DB) {
		require.NoError(t, conn.QueryRowContext(t.Context(),
			`SELECT child_session_id FROM batch_nodes WHERE child_session_id IS NOT NULL AND child_session_id != ''`).Scan(&child))
		require.NoError(t, conn.QueryRowContext(t.Context(),
			`SELECT COUNT(*) FROM messages WHERE session_id = ?`, child).Scan(&before))
	})

	code, stdout, stderr := f.exit(t, "", "sessions", "inject", child, "-m", "INJECTED-TEXT")

	require.NotZero(t, code, "stdout: %s\nstderr: %s", stdout, stderr)
	require.Contains(t, strings.Join(strings.Fields(stderr), " "), "cannot be injected")
	f.requireNothingShared(t)
	f.treeDB(t, paused.Owner, func(conn *sql.DB) {
		var after, pending int
		require.NoError(t, conn.QueryRowContext(t.Context(),
			`SELECT COUNT(*) FROM messages WHERE session_id = ?`, child).Scan(&after))
		require.NoError(t, conn.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM pending_injects`).Scan(&pending))
		require.Equal(t, before, after)
		require.Zero(t, pending)
	})
}
