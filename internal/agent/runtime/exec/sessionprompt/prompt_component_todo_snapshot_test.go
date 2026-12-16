package sessionprompt

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

func snapRow(text string) message.Message {
	return message.Message{
		ID:         "snap-" + text[:8],
		Role:       message.User,
		NoticeKind: NoticeKindTodoSnapshot,
		Parts:      []message.ContentPart{message.TextContent{Text: text}},
	}
}

func userRow(text string) message.Message {
	return message.Message{ID: "u-" + text, Role: message.User, Parts: []message.ContentPart{message.TextContent{Text: text}}}
}

// TestTodoSnapshotTextLiteralPrefix pins the #450 contract: the persisted
// snapshot is the transient reminder byte-for-byte, including the literal
// "<system_reminder>"/"</system_reminder>" wrapper, for both the empty and
// the non-empty todo list.
func TestTodoSnapshotTextLiteralPrefix(t *testing.T) {
	nonEmpty := []coresession.Todo{{Status: "pending", Content: "write tests"}}
	for _, tc := range []struct {
		name  string
		todos []coresession.Todo
	}{
		{"empty", nil},
		{"nonempty", nonEmpty},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snap := TodoSnapshotText(tc.todos)
			require.True(t, strings.HasPrefix(snap, "<system_reminder>"), "snapshot must keep the literal prefix")
			require.True(t, strings.HasSuffix(snap, "</system_reminder>"), "snapshot must keep the literal suffix")
			// Byte-parity with what the transient reminder would send: build
			// the reminder the old way via a PreparePrompt against a sub-agent
			// suppressing... simplest parity check: snapshot minus wrapper ==
			// TodoReminderText, and wrapper == the exact literals.
			require.Equal(t, "<system_reminder>"+TodoReminderText(tc.todos)+"</system_reminder>", snap)
		})
	}
}

// TestHasCurrentTodoSnapshot covers the persist/skip decision table:
// never-used (no snapshot at all) -> false; present+unchanged -> true;
// present but list changed (nonempty->empty and empty->nonempty) -> false;
// only the LAST snapshot counts (an older stale snapshot never suppresses).
func TestHasCurrentTodoSnapshot(t *testing.T) {
	nonEmpty := []coresession.Todo{{Status: "pending", Content: "write tests"}}
	changed := []coresession.Todo{{Status: "pending", Content: "other task"}}

	neverUsed := []message.Message{userRow("hello")}
	require.False(t, HasCurrentTodoSnapshot(neverUsed, nil), "never-used: must persist (empty snapshot included)")
	require.False(t, HasCurrentTodoSnapshot(neverUsed, nonEmpty))

	current := append(neverUsed, snapRow(TodoSnapshotText(nonEmpty)))
	require.True(t, HasCurrentTodoSnapshot(current, nonEmpty), "unchanged: skip")
	require.False(t, HasCurrentTodoSnapshot(current, nil), "nonempty->empty: changed, persist")
	require.False(t, HasCurrentTodoSnapshot(current, changed), "changed content: persist")

	emptied := append(neverUsed, snapRow(TodoSnapshotText(nonEmpty)), snapRow(TodoSnapshotText(nil)))
	require.True(t, HasCurrentTodoSnapshot(emptied, nil), "latest snapshot wins")
	require.False(t, HasCurrentTodoSnapshot(emptied, nonEmpty), "stale earlier snapshot must not suppress")

	// Non-snapshot notice rows (BackgroundJobNotice etc.) are not snapshots.
	notice := message.Message{
		ID: "n", Role: message.User, BackgroundJobNotice: true,
		Parts: []message.ContentPart{message.TextContent{Text: TodoSnapshotText(nonEmpty)}},
	}
	withLookalike := append(neverUsed, notice)
	require.False(t, HasCurrentTodoSnapshot(withLookalike, nonEmpty), "NoticeKind is the discriminator, not the text")
}

// TestLatestTodoSnapshotAfterSummaryTruncation pins the compaction rule:
// GetSessionMessages drops everything before SummaryMessageID, so a snapshot
// from before a compaction is invisible and LatestTodoSnapshot must return
// not-found -- that is exactly what makes the next turn re-persist even when
// the todo list is unchanged.
func TestLatestTodoSnapshotAfterSummaryTruncation(t *testing.T) {
	nonEmpty := []coresession.Todo{{Status: "pending", Content: "write tests"}}
	snap := snapRow(TodoSnapshotText(nonEmpty))
	summary := message.Message{
		ID: "summary-1", Role: message.User, IsSummaryMessage: true,
		Parts: []message.ContentPart{message.TextContent{Text: "summary"}},
	}
	full := []message.Message{userRow("hello"), snap, summary}

	// Pre-truncation (what List returns): the snapshot is visible.
	found, ok := LatestTodoSnapshot(full)
	require.True(t, ok)
	require.Equal(t, snap.ID, found.ID)

	// Post-truncation (what GetSessionMessages hands preparePrompt): gone.
	require.False(t, HasCurrentTodoSnapshot(full[2:], nonEmpty),
		"after summarization the snapshot must be re-persisted even when unchanged")
}
