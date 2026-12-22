package queue

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	_ "github.com/ncruces/go-sqlite3/driver"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setupLegacyTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite3", ":memory:")
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })

	// The OLD pre-change DDL: no worktree/retry columns.
	_, err = db.ExecContext(context.Background(), `CREATE TABLE IF NOT EXISTS queue_tasks (
		id TEXT PRIMARY KEY,
		session_id TEXT,
		prompt TEXT NOT NULL,
		role TEXT,
		max_cost REAL,
		max_tokens INTEGER,
		timeout_sec INTEGER,
		status TEXT NOT NULL CHECK(status IN ('pending','running','done','failed','cancelled')),
		cost REAL DEFAULT 0,
		tokens INTEGER DEFAULT 0,
		exit_reason TEXT,
		created_at INTEGER NOT NULL,
		started_at INTEGER,
		finished_at INTEGER,
		workspace_root TEXT NOT NULL DEFAULT ''
	)`)
	require.NoError(t, err)
	return db
}

func TestAddTaskStoresLaneAndListShowState(t *testing.T) {
	db := setupTestDB(t)
	q := NewService(db)
	ctx := context.Background()

	id, err := q.AddTask(ctx, Task{
		SessionID: "", Prompt: "lane work", Role: "code",
		Worktree: "lane-a", WorktreeBase: "main", WorktreeBranch: "feat/a",
	})
	require.NoError(t, err)
	assert.NotEmpty(t, id)

	got, err := q.Get(ctx, id)
	require.NoError(t, err)
	assert.Equal(t, "lane-a", got.Worktree)
	assert.Equal(t, "main", got.WorktreeBase)
	assert.Equal(t, "feat/a", got.WorktreeBranch)
	assert.EqualValues(t, 0, got.Attempts)
	assert.Equal(t, "pending", got.State)

	tasks, err := q.List(ctx, "")
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	assert.Equal(t, "lane-a", tasks[0].Worktree)
	assert.Equal(t, "feat/a", tasks[0].WorktreeBranch)
	assert.Equal(t, "pending", tasks[0].State)
}

func TestAddTaskRefusesDuplicateActiveWorktree(t *testing.T) {
	db := setupTestDB(t)
	q := NewService(db)
	ctx := context.Background()

	_, err := q.AddTask(ctx, Task{Prompt: "first", Worktree: "lane-a"})
	require.NoError(t, err)

	_, err = q.AddTask(ctx, Task{Prompt: "second", Worktree: "lane-a"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "lane-a")

	// Once the first task is done, the lane is free again.
	id, err := q.List(ctx, "")
	require.NoError(t, err)
	require.Len(t, id, 1)
	require.NoError(t, q.UpdateStatus(ctx, id[0].ID, StatusDone, 0, 0, "stop"))

	id2, err := q.AddTask(ctx, Task{Prompt: "third", Worktree: "lane-a"})
	require.NoError(t, err)
	assert.NotEmpty(t, id2)

	// A different workspace (non-home service) owns its own lane namespace.
	db2, err := sql.Open("sqlite3", ":memory:")
	require.NoError(t, err)
	defer db2.Close()
	_, err = db2.ExecContext(ctx, `CREATE TABLE queue_tasks (
		id TEXT PRIMARY KEY, session_id TEXT, prompt TEXT NOT NULL, role TEXT,
		max_cost REAL, max_tokens INTEGER, timeout_sec INTEGER,
		status TEXT NOT NULL CHECK(status IN ('pending','running','done','failed','cancelled')),
		cost REAL DEFAULT 0, tokens INTEGER DEFAULT 0, exit_reason TEXT,
		created_at INTEGER NOT NULL, started_at INTEGER, finished_at INTEGER,
		workspace_root TEXT NOT NULL DEFAULT ''
	)`)
	require.NoError(t, err)
	q2 := NewServiceWithWorkspace(db2, "/other/workspace", false)
	id3, err := q2.AddTask(ctx, Task{Prompt: "other ws", Worktree: "lane-a"})
	require.NoError(t, err)
	assert.NotEmpty(t, id3)
}

func TestClaimPendingAtHonoursDueAndCountsAttempts(t *testing.T) {
	db := setupTestDB(t)
	q := NewService(db)
	ctx := context.Background()

	id, err := q.AddTask(ctx, Task{Prompt: "retry me", SessionID: "sess-1"})
	require.NoError(t, err)

	now := time.Now().Unix()
	due := now + 100
	require.NoError(t, q.MarkWaiting(ctx, id, "sess-1", "retry", due, 1, 0.1, 10, "error"))

	got, err := q.Get(ctx, id)
	require.NoError(t, err)
	assert.Equal(t, StateWaitingRetry, got.State)

	waiting, err := q.List(ctx, TaskStatus(StateWaitingRetry))
	require.NoError(t, err)
	require.Len(t, waiting, 1)
	assert.Equal(t, StateWaitingRetry, waiting[0].State)

	claimed, err := q.ClaimPendingAt(ctx, 5, now)
	require.NoError(t, err)
	assert.Len(t, claimed, 0, "due_at in the future must not be claimable")

	claimed, err = q.ClaimPendingAt(ctx, 5, due)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	assert.Equal(t, id, claimed[0].ID)
	assert.Equal(t, "retry", claimed[0].WaitReason, "pre-claim wait reason must survive for session continuation")
	assert.EqualValues(t, 1, claimed[0].Attempts)
	assert.Equal(t, StatusRunning, claimed[0].Status)
	assert.Equal(t, string(StatusRunning), claimed[0].State)

	// Requeue again and claim later: attempts increment to 2.
	require.NoError(t, q.MarkWaiting(ctx, id, "sess-1", "retry", due+50, 2, 0.2, 20, "error"))
	claimed, err = q.ClaimPendingAt(ctx, 5, due+50)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	assert.EqualValues(t, 2, claimed[0].Attempts)
}

func TestMarkWaitingQuotaStateAndQueries(t *testing.T) {
	db := setupTestDB(t)
	q := NewService(db)
	ctx := context.Background()

	now := time.Now().Unix()
	id1, err := q.Add(ctx, "sess-1", "a", "", 0, 0, 0)
	require.NoError(t, err)
	id2, err := q.Add(ctx, "sess-2", "b", "", 0, 0, 0)
	require.NoError(t, err)

	require.NoError(t, q.MarkWaiting(ctx, id1, "sess-1", "quota", now+300, 1, 0.5, 100, "provider_limit"))
	require.NoError(t, q.MarkWaiting(ctx, id2, "sess-2", "quota", now+600, 1, 0.5, 100, "provider_limit"))

	got, err := q.Get(ctx, id1)
	require.NoError(t, err)
	assert.Equal(t, StateWaitingQuota, got.State)

	until, ok, err := q.WaitingQuotaUntil(ctx, now)
	require.NoError(t, err)
	assert.True(t, ok)
	assert.EqualValues(t, now+600, until)

	next, ok, err := q.NextPendingAt(ctx, now)
	require.NoError(t, err)
	assert.True(t, ok)
	assert.EqualValues(t, now+300, next)

	waiting, err := q.List(ctx, TaskStatus(StateWaitingQuota))
	require.NoError(t, err)
	require.Len(t, waiting, 2)

	// Terminal status clears the wait state.
	require.NoError(t, q.UpdateStatus(ctx, id1, StatusFailed, 0.5, 100, "provider_limit"))
	got, err = q.Get(ctx, id1)
	require.NoError(t, err)
	assert.Equal(t, StatusFailed, got.Status)
	assert.Equal(t, "failed", got.State)
	assert.EqualValues(t, 0, got.DueAt)

	waiting, err = q.List(ctx, TaskStatus(StateWaitingQuota))
	require.NoError(t, err)
	assert.Len(t, waiting, 1)
}

func TestEnsureQueueColumnsUpgradesLegacyTable(t *testing.T) {
	db := setupLegacyTestDB(t)
	q := NewService(db)
	ctx := context.Background()

	id, err := q.AddTask(ctx, Task{Prompt: "legacy", Worktree: "lane-x", WorktreeBase: "main", WorktreeBranch: "feat/x"})
	require.NoError(t, err)

	got, err := q.Get(ctx, id)
	require.NoError(t, err)
	assert.Equal(t, "lane-x", got.Worktree)
	assert.Equal(t, "main", got.WorktreeBase)
	assert.Equal(t, "feat/x", got.WorktreeBranch)

	// Raw query over the new columns succeeds (they were added at runtime).
	var wt string
	require.NoError(t, db.QueryRowContext(ctx, "SELECT worktree FROM queue_tasks WHERE id = ?", id).Scan(&wt))
	assert.Equal(t, "lane-x", wt)

	require.NoError(t, q.MarkWaiting(ctx, id, "", "retry", time.Now().Unix()+1, 1, 0, 0, "error"))
	claimed, err := q.ClaimPendingAt(ctx, 1, time.Now().Unix()+2)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
}

func TestClassifyRunOutcome(t *testing.T) {
	reset := time.Date(2026, 12, 20, 2, 0, 0, 0, time.UTC)

	tests := []struct {
		name         string
		exitReason   string
		errorText    string
		quotaResetAt string
		wantClass    OutcomeClass
		wantReset    time.Time
	}{
		{
			name:         "provider_limit with parseable reset",
			exitReason:   "provider_limit",
			quotaResetAt: "2026-12-20T10:00:00+08:00",
			wantClass:    OutcomeQuotaKnown,
			wantReset:    reset,
		},
		{
			name:       "provider_limit without reset",
			exitReason: "provider_limit",
			wantClass:  OutcomeQuotaUnknown,
		},
		{
			name:         "provider_limit with unparseable reset",
			exitReason:   "provider_limit",
			quotaResetAt: "not-a-time",
			wantClass:    OutcomeQuotaUnknown,
		},
		{
			name:       "error with too many requests text",
			exitReason: "error",
			errorText:  "retry error: too many requests: Rate limit reached",
			wantClass:  OutcomeTransient,
		},
		{
			name:         "error with too many requests but known reset is quota",
			exitReason:   "error",
			errorText:    "too many requests",
			quotaResetAt: "2026-12-20T10:00:00Z",
			wantClass:    OutcomeFailed,
		},
		{
			name:       "incomplete_stream is transient",
			exitReason: "incomplete_stream",
			wantClass:  OutcomeTransient,
		},
		{
			name:       "rate_limited is transient",
			exitReason: "rate_limited",
			errorText:  "Rate limit reached for requests",
			wantClass:  OutcomeTransient,
		},
		{
			name:       "plain error",
			exitReason: "error",
			errorText:  "boom",
			wantClass:  OutcomeFailed,
		},
		{
			name:      "empty exit reason",
			errorText: "exit status 1",
			wantClass: OutcomeFailed,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotClass, gotReset := ClassifyRunOutcome(tt.exitReason, tt.errorText, tt.quotaResetAt)
			assert.Equal(t, tt.wantClass, gotClass)
			assert.True(t, gotReset.Equal(tt.wantReset), "reset: got %v want %v", gotReset, tt.wantReset)
		})
	}
}

func TestBackoffDelay(t *testing.T) {
	assert.Equal(t, 5*time.Second, BackoffDelay(1))
	assert.Equal(t, 10*time.Second, BackoffDelay(2))
	assert.Equal(t, 20*time.Second, BackoffDelay(3))
	assert.Equal(t, 300*time.Second, BackoffDelay(10))
	assert.Equal(t, RetryBackoffMax, BackoffDelay(1000))
}

// TestEnsureQueueColumnsConcurrentProcesses pins that two processes upgrading a
// legacy queue table at the same moment both succeed: the loser of a column
// race gets "duplicate column name" and must treat it as done. Revert-check:
// returning that error fails one of the concurrent callers.
func TestEnsureQueueColumnsConcurrentProcesses(t *testing.T) {
	for round := 0; round < 15; round++ {
		path := filepath.Join(t.TempDir(), "q.db")
		dsn := "file:" + filepath.ToSlash(path) + "?_pragma=busy_timeout(10000)"
		first, err := sql.Open("sqlite3", dsn)
		require.NoError(t, err)
		_, err = first.ExecContext(context.Background(), `CREATE TABLE queue_tasks (
			id TEXT PRIMARY KEY, prompt TEXT NOT NULL,
			status TEXT NOT NULL, created_at INTEGER NOT NULL,
			workspace_root TEXT NOT NULL DEFAULT '')`)
		require.NoError(t, err)
		require.NoError(t, first.Close())

		const callers = 6
		errs := make(chan error, callers)
		start := make(chan struct{})
		for i := 0; i < callers; i++ {
			go func() {
				db, openErr := sql.Open("sqlite3", dsn)
				if openErr != nil {
					errs <- openErr
					return
				}
				defer db.Close()
				<-start
				errs <- ensureQueueColumns(context.Background(), db)
			}()
		}
		close(start)
		for i := 0; i < callers; i++ {
			require.NoError(t, <-errs, "round %d", round)
		}
	}
}

// TestAddTaskStoresWriteScope checks the typed write-scope fields on the
// row (fork patch (write scope)): AddTask stores them, Get returns them,
// the *Patterns() helpers split the stored newline-joined globs, and a
// plain task keeps them zero-valued.
func TestAddTaskStoresWriteScope(t *testing.T) {
	db := setupTestDB(t)
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()
	q := NewService(db)
	id, err := q.AddTask(ctx, Task{
		Prompt:      "scoped task",
		WriteScope:  "a/**\nb/**",
		WriteDeny:   "a/gen/**",
		ScopeRevert: true,
	})
	require.NoError(t, err)
	stored, err := q.Get(ctx, id)
	require.NoError(t, err)
	require.Equal(t, "a/**\nb/**", stored.WriteScope)
	require.Equal(t, "a/gen/**", stored.WriteDeny)
	require.True(t, stored.ScopeRevert, "--scope-revert must survive the round trip")
	require.Equal(t, []string{"a/**", "b/**"}, stored.WriteScopePatterns())
	require.Equal(t, []string{"a/gen/**"}, stored.WriteDenyPatterns())

	plainID, err := q.AddTask(ctx, Task{Prompt: "plain task"})
	require.NoError(t, err)
	plain, err := q.Get(ctx, plainID)
	require.NoError(t, err)
	require.Empty(t, plain.WriteScope)
	require.Empty(t, plain.WriteDeny)
	require.Nil(t, plain.WriteScopePatterns(), "a task without --write-scope forwards no scope globs")
	require.Nil(t, plain.WriteDenyPatterns())
	require.False(t, plain.ScopeRevert)
}
