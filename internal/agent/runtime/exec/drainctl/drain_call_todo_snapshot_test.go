package drainctl

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// newSnapshotDrainMessageService builds a real message.Service over a
// throwaway DB so the todo-skip test exercises the actual ListUserMessages
// row shape, not a hand-rolled fake.
func newSnapshotDrainMessageService(t *testing.T) message.Service {
	t.Helper()
	dbDir := t.TempDir()
	conn, err := db.Connect(t.Context(), dbDir)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Release(dbDir) })
	q := db.New(conn)
	_, err = q.CreateSession(t.Context(), db.CreateSessionParams{ID: "s1", Title: "s1"})
	require.NoError(t, err)
	return message.NewService(q)
}

// TestLastUserMessageOriginSkipsTodoSnapshot pins the #450 TODOAPPEND
// contract on the Drain driver-resolution path: a turn-start todo snapshot
// row (user role, NoticeKind todo_snapshot) is a notice, never a
// human-authored prompt, so LastUserMessageOrigin must look past it to the
// real operator message.
func TestLastUserMessageOriginSkipsTodoSnapshot(t *testing.T) {
	svc := newSnapshotDrainMessageService(t)
	ctx := t.Context()
	_, err := svc.Create(ctx, "s1", message.CreateMessageParams{
		Role: message.User, NoticeKind: "todo_snapshot",
		Parts: []message.ContentPart{message.TextContent{Text: "<system_reminder>snapshot</system_reminder>"}},
	})
	require.NoError(t, err)
	_, err = svc.Create(ctx, "s1", message.CreateMessageParams{
		Role:   message.User,
		Origin: message.OriginCLI,
		Parts:  []message.ContentPart{message.TextContent{Text: "the real prompt"}},
	})
	require.NoError(t, err)

	origin, ok := LastUserMessageOrigin(ctx, svc, "s1")
	require.True(t, ok)
	require.Equal(t, message.OriginCLI, origin, "snapshot must not be treated as the last user prompt")

	// A session whose ONLY user row is a snapshot has no human driver:
	// fail closed, exactly like an empty session.
	svc2 := newSnapshotDrainMessageService(t)
	_, err = svc2.Create(ctx, "s1", message.CreateMessageParams{
		Role: message.User, NoticeKind: "todo_snapshot",
		Parts: []message.ContentPart{message.TextContent{Text: "<system_reminder>snapshot</system_reminder>"}},
	})
	require.NoError(t, err)
	_, ok = LastUserMessageOrigin(ctx, svc2, "s1")
	require.False(t, ok)
}
