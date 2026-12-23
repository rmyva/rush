package treee2etest

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/stretchr/testify/require"
)

// An unconsumed inject is unfinished work kept in the tree database: purge and
// gc keep such a session and delete the idle one. Fails if
// TreeSessionProtection stops counting the tree's rows.
func TestPurgeAndGcOfTreeSessions(t *testing.T) {
	f := newFixture(t)
	f.run(t, "ping-busy", "BUSY-TEXT")
	f.run(t, "ping-idle", "IDLE-TEXT")
	f.run(t, "old-idle", "OLD-TEXT")
	f.rush(t, "sessions", "inject", "ping-busy", "-m", "PENDING-TEXT")
	for _, id := range []string{"ping-busy", "ping-idle"} {
		f.ageTree(t, id, `UPDATE sessions SET created_at = created_at - 7200`)
	}

	// Fails if gc lists a session it did not check.
	preview := f.rush(t, "sessions", "gc", "--dry-run", "--json")
	require.Contains(t, preview, "ping-idle")
	require.NotContains(t, preview, "ping-busy")

	// Fails if gc leaves tree sessions.
	f.rush(t, "sessions", "gc")
	f.requireFailure(t, "sessions", "show", "ping-idle")
	f.requireUnregistered(t, "ping-idle")
	require.Contains(t, f.rush(t, "sessions", "show", "ping-busy", "--with-messages"), "BUSY-TEXT")

	// Fails if purge leaves tree sessions, or deletes one with unfinished work.
	f.ageTree(t, "old-idle", `UPDATE sessions SET created_at = created_at - 7200`)
	f.rush(t, "sessions", "purge", "1h", "--yes")
	f.requireFailure(t, "sessions", "show", "old-idle")
	require.Contains(t, f.rush(t, "sessions", "show", "ping-busy", "--with-messages"), "BUSY-TEXT")
	require.Len(t, f.treeDatabases(t), 1)
}

// A queued task lives in the shared store and still protects its tree session.
// Fails if TreeSessionProtection stops counting shared rows.
func TestPurgeKeepsTreeSessionWithQueuedTask(t *testing.T) {
	f := newFixture(t)
	f.run(t, "queued", "QUEUED-SESSION")
	prompt := filepath.Join(t.TempDir(), "prompt.txt")
	require.NoError(t, os.WriteFile(prompt, []byte("LATER"), 0o600))
	f.rush(t, "queue", "add", "--session", "queued", "--prompt-file", prompt)
	f.ageTree(t, "queued", `UPDATE sessions SET created_at = created_at - 7200`)

	f.rush(t, "sessions", "purge", "1h", "--yes")

	require.Contains(t, f.rush(t, "sessions", "show", "queued", "--with-messages"), "QUEUED-SESSION")
	require.Equal(t, 1, f.sharedCount(t, `SELECT COUNT(*) FROM queue_tasks`))
}

// expire deletes an old idle tree and keeps a fresh one and one with work.
// Fails if expireApp or evaluateExpireDryRun drops the tree candidates, or
// discoverExpireCandidates' work check is skipped for trees.
func TestExpireOfTreeSessions(t *testing.T) {
	f := newFixture(t)
	f.run(t, "stale", "STALE-TEXT")
	f.run(t, "busy", "BUSY-TEXT")
	f.run(t, "fresh", "FRESH-TEXT")
	f.rush(t, "sessions", "inject", "busy", "-m", "PENDING-TEXT")
	f.backdate(t, "stale")
	f.backdate(t, "busy")

	f.rush(t, "sessions", "expire", "--dry-run", "--age", "1d")
	require.Len(t, f.treeDatabases(t), 3, "a dry run deletes nothing")
	f.rush(t, "sessions", "expire", "--age", "1d", "--yes")

	f.requireFailure(t, "sessions", "show", "stale")
	f.requireUnregistered(t, "stale")
	require.Contains(t, f.rush(t, "sessions", "show", "busy", "--with-messages"), "BUSY-TEXT")
	require.Contains(t, f.rush(t, "sessions", "show", "fresh", "--with-messages"), "FRESH-TEXT")
	require.Len(t, f.treeDatabases(t), 2)
}

// Database compaction says what it leaves; conversation compaction works on a
// tree session. Fails if the note is dropped, or SetSummaryAndUsage is not
// routed to the tree.
func TestCompactWithTreeSessions(t *testing.T) {
	f := newFixture(t)
	f.run(t, "moved", "FIRST-TEXT")

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cmd, stdout, stderr := f.command(t, ctx, "sessions", "compact", "--dry-run")
	require.NoError(t, cmd.Run(), "stdout: %s\nstderr: %s", stdout, stderr)
	require.Contains(t, stderr.String(), "tree session databases are not compacted")

	f.rush(t, "sessions", "compact", "moved")
	f.inTree(t, "moved", func(count func(string) int) {
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM sessions WHERE id = 'moved' AND summary_message_id != ''`))
	})
	f.requireNothingShared(t)
}

// backdate makes the session, its messages and its lock three days old. The
// update triggers would reset updated_at, so they are lifted for the edit.
func (f *fixture) backdate(t *testing.T, session string) {
	t.Helper()
	ctx := context.Background()
	store, err := treestore.New(ctx, f.data, 1)
	require.NoError(t, err)
	defer func() { require.NoError(t, store.Close()) }()
	treeID, err := store.Resolve(ctx, session)
	require.NoError(t, err)
	conns, release, err := store.Lease(ctx, treeID)
	require.NoError(t, err)
	defer release()
	tx, err := conns.Write.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback() //nolint:errcheck
	for _, table := range []string{"sessions", "messages"} {
		trigger := "update_" + table + "_updated_at"
		var definition string
		require.NoError(t, tx.QueryRowContext(ctx, `SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?`, trigger).Scan(&definition))
		for _, query := range []string{
			"DROP TRIGGER " + trigger,
			"UPDATE " + table + " SET created_at = created_at - 259200, updated_at = updated_at - 259200",
			definition,
		} {
			_, err := tx.ExecContext(ctx, query)
			require.NoError(t, err, query)
		}
	}
	require.NoError(t, tx.Commit())
	old := time.Now().Add(-72 * time.Hour)
	err = os.Chtimes(filepath.Join(f.data, "locks", "session-"+session+".lock"), old, old)
	if !os.IsNotExist(err) {
		require.NoError(t, err)
	}
}
