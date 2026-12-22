package queue

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestAddTaskStoresRunOptsFlags covers the fork patch (runopts): AddTask
// stores the shared run-input flags on the row and Get/List read them back
// through the same taskColumns scan, proving the legacy-schema upgrade path
// (setupTestDB starts from the old schema; ensure() ALTERs the columns in).
func TestAddTaskStoresRunOptsFlags(t *testing.T) {
	db := setupTestDB(t)
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()
	q := NewService(db)

	id, err := q.AddTask(ctx, Task{
		Prompt:               "p",
		Role:                 "smart",
		UntilReviewPass:      true,
		MaxAttempts:          sql.NullInt64{Int64: 5, Valid: true},
		SystemPromptIncludes: EncodeSystemPromptIncludes([]string{"a.md", "b c.md"}),
	})
	require.NoError(t, err)

	stored, err := q.Get(ctx, id)
	require.NoError(t, err)
	require.True(t, stored.UntilReviewPass)
	require.True(t, stored.MaxAttempts.Valid)
	require.Equal(t, int64(5), stored.MaxAttempts.Int64)
	require.Equal(t, []string{"a.md", "b c.md"}, stored.SystemPromptIncludePaths())

	listed, err := q.List(ctx, "")
	require.NoError(t, err)
	require.Len(t, listed, 1)
	require.True(t, listed[0].UntilReviewPass)
	require.True(t, listed[0].MaxAttempts.Valid)
	require.Equal(t, int64(5), listed[0].MaxAttempts.Int64)
	require.Equal(t, []string{"a.md", "b c.md"}, listed[0].SystemPromptIncludePaths())

	// A task without the flags reads back zero-valued: false, NULL, empty.
	plainID, err := q.AddTask(ctx, Task{Prompt: "plain"})
	require.NoError(t, err)
	plain, err := q.Get(ctx, plainID)
	require.NoError(t, err)
	require.False(t, plain.UntilReviewPass)
	require.False(t, plain.MaxAttempts.Valid)
	require.Empty(t, plain.SystemPromptIncludes)
	require.Nil(t, plain.SystemPromptIncludePaths())
}

// TestSystemPromptIncludesEncodeDecode covers the encoder/decoder pair: no
// paths and an empty slice both encode to the empty string, and a malformed
// stored value decodes to nil instead of erroring.
func TestSystemPromptIncludesEncodeDecode(t *testing.T) {
	require.Equal(t, "", EncodeSystemPromptIncludes(nil))
	require.Equal(t, "", EncodeSystemPromptIncludes([]string{}))

	malformed := Task{SystemPromptIncludes: "not json"}
	require.Nil(t, malformed.SystemPromptIncludePaths())
}

// TestAddTaskRunOptsDefaultZero proves a task stored via the old Add helper
// (written before the runopts columns existed) reads back with every shared
// run-input field zero-valued, not garbage from the ALTER defaults.
func TestAddTaskRunOptsDefaultZero(t *testing.T) {
	db := setupTestDB(t)
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()
	q := NewService(db)

	id, err := q.Add(ctx, "sess", "legacy prompt", "smart", 0, 0, 0)
	require.NoError(t, err)
	stored, err := q.Get(ctx, id)
	require.NoError(t, err)
	require.False(t, stored.UntilReviewPass)
	require.False(t, stored.MaxAttempts.Valid)
	require.Equal(t, "", stored.SystemPromptIncludes)
}
