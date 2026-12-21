// Tests for the last_text envelope field and the detached report context:
// last_text is emitted ONLY when final_text is empty, is the newest
// non-empty assistant text of the TOP-LEVEL session only, and is capped.
// No sleeps; t.Parallel everywhere.
package review

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

// lastTextMsg builds one message with the given role and a single text part.
func lastTextMsg(role message.MessageRole, text string) message.Message {
	return message.Message{
		Role:  role,
		Parts: []message.ContentPart{message.TextContent{Text: text}},
	}
}

// recordingMessages is a message.Service that records which session IDs were
// queried, so a test can pin that only the top-level session was read.
type recordingMessages struct {
	message.Service
	rows    map[string][]message.Message
	queried []string
	listErr error
}

func (f *recordingMessages) List(ctx context.Context, sessionID string) ([]message.Message, error) {
	f.queried = append(f.queried, sessionID)
	if f.listErr != nil {
		return nil, f.listErr
	}
	return f.rows[sessionID], nil
}

func TestAttachLastText_PicksNewestAssistantText(t *testing.T) {
	t.Parallel()
	msgs := &recordingMessages{rows: map[string][]message.Message{
		"root": {
			lastTextMsg(message.User, "do the thing"),
			lastTextMsg(message.Assistant, "older answer"),
			lastTextMsg(message.Assistant, "   \n  "), // whitespace-only: skipped
			lastTextMsg(message.Assistant, "newest answer"),
			lastTextMsg(message.User, "a later user line must not count"),
		},
	}}
	r := &RunResult{}
	AttachLastText(context.Background(), r, msgs, "root", time.Time{})
	require.Equal(t, "newest answer", r.LastText)
	require.Empty(t, r.Warnings)
}

// Wire shape: omitempty — absent when unset; present when set.
func TestAttachLastText_WireOmitEmpty(t *testing.T) {
	t.Parallel()
	r := &RunResult{}
	out, err := json.Marshal(r)
	require.NoError(t, err)
	require.NotContains(t, string(out), `"last_text"`)

	r.LastText = "hello"
	out, err = json.Marshal(r)
	require.NoError(t, err)
	require.Contains(t, string(out), `"last_text":"hello"`)
}

// final_text non-empty => last_text must be absent, and the store is not even
// read (explicit skip).
func TestAttachLastText_SkippedWhenFinalTextNonEmpty(t *testing.T) {
	t.Parallel()
	msgs := &recordingMessages{rows: map[string][]message.Message{
		"root": {lastTextMsg(message.Assistant, "stored answer")},
	}}
	r := &RunResult{FinalText: "composed answer"}
	AttachLastText(context.Background(), r, msgs, "root", time.Time{})
	require.Empty(t, r.LastText)
	require.Empty(t, msgs.queried)
}

// last_text never follows a child session's text: only the top-level session
// ID is queried, even when child rows carry newer assistant text.
func TestAttachLastText_NeverFollowsChildSession(t *testing.T) {
	t.Parallel()
	msgs := &recordingMessages{rows: map[string][]message.Message{
		"root":    {lastTextMsg(message.Assistant, "parent text")},
		"child-1": {lastTextMsg(message.Assistant, "child text — must not leak")},
	}}
	r := &RunResult{}
	AttachLastText(context.Background(), r, msgs, "root", time.Time{})
	require.Equal(t, "parent text", r.LastText)
	require.Equal(t, []string{"root"}, msgs.queried)
}

// A list failure on the detached context omits last_text silently (no
// warning noise; the envelope already warns elsewhere for deleted_files).
func TestAttachLastText_ListErrorSilent(t *testing.T) {
	t.Parallel()
	msgs := &recordingMessages{listErr: context.DeadlineExceeded}
	r := &RunResult{}
	AttachLastText(context.Background(), r, msgs, "root", time.Time{})
	require.Empty(t, r.LastText)
	require.Empty(t, r.Warnings)
}

// Nil-safety.
func TestAttachLastText_NilSafe(t *testing.T) {
	t.Parallel()
	AttachLastText(context.Background(), nil, &recordingMessages{}, "root", time.Time{})
	AttachLastText(context.Background(), &RunResult{}, nil, "root", time.Time{})
	AttachLastText(context.Background(), &RunResult{}, &recordingMessages{}, "  ", time.Time{})
}

// The cap: a long last assistant text is truncated with a clear marker
// suffix, keeping the HEAD of the text.
func TestAttachLastText_TruncatesLongText(t *testing.T) {
	t.Parallel()
	long := strings.Repeat("a", lastTextLimit+500)
	msgs := &recordingMessages{rows: map[string][]message.Message{
		"root": {lastTextMsg(message.Assistant, long)},
	}}
	r := &RunResult{}
	AttachLastText(context.Background(), r, msgs, "root", time.Time{})
	require.NotEqual(t, long, r.LastText)
	require.True(t, strings.HasPrefix(r.LastText, strings.Repeat("a", lastTextLimit)))
	require.True(t, strings.HasSuffix(r.LastText, lastTextTruncationSuffix))
	require.Len(t, []rune(r.LastText), lastTextLimit+len([]rune(lastTextTruncationSuffix)))
}

// The reason this whole lane exists: an EXPIRED/CANCELED run context must not
// cost the envelope its report-only fields. The detached report context
// derived from a canceled parent must still run List and AttachDeletedFiles,
// and it must carry its OWN bounded timeout — never the parent's deadline,
// and never inherit the parent's cancellation.
func TestDetachedReportContext_SurvivesExpiredRunContext(t *testing.T) {
	t.Parallel()
	expired, cancel := context.WithTimeout(context.Background(), 1)
	defer cancel()
	<-expired.Done()

	msgs := &recordingMessages{rows: map[string][]message.Message{
		"root": {lastTextMsg(message.Assistant, "survivor")},
	}}
	r := &RunResult{}

	reportCtx, reportCancel := DetachedReportContext(expired)
	defer reportCancel()
	require.NoError(t, reportCtx.Err(), "detached report context must not be expired by the run context")

	AttachDeletedFiles(reportCtx, r, nil,
		&fakeMessages{rows: []message.Message{
			deletedFilesMsg(`{"deleted_files":["gone.txt"]}`, false, 0),
		}}, "root", expiredAt())
	require.Equal(t, []string{"gone.txt"}, r.DeletedFiles, "deleted_files must survive an expired run context via the detached report context")
	require.Empty(t, r.Warnings)

	AttachLastText(reportCtx, r, msgs, "root", time.Time{})
	require.Equal(t, "survivor", r.LastText, "last_text must survive an expired run context via the detached report context")

	deadline, ok := reportCtx.Deadline()
	require.True(t, ok, "detached report context is bounded: it must carry a timeout")
	require.True(t, deadline.Before(time.Now().Add(reportContextTimeout+reportContextSlack)), "detached timeout must be its own ~10s clock, not an inherited/later deadline")
}

// expiredAt is a fixed instant in the near future for the bounded-deadline
// assertion above (deterministic; no sleeps).
func expiredAt() time.Time {
	return time.Now().Add(-time.Minute)
}

// A continued session: the previous invocation's answer must not come back
// as this run's last words; this invocation's own text does.
func TestAttachLastText_SinceDropsEarlierInvocation(t *testing.T) {
	t.Parallel()
	start := time.Unix(1_000_000, 0)
	old := lastTextMsg(message.Assistant, "answer of the previous invocation")
	old.CreatedAt = start.Unix() - 60
	cur := lastTextMsg(message.Assistant, "this invocation's words")
	cur.CreatedAt = start.Unix() + 5

	msgs := &recordingMessages{rows: map[string][]message.Message{"root": {old}}}
	r := &RunResult{}
	AttachLastText(context.Background(), r, msgs, "root", start)
	require.Empty(t, r.LastText, "no text from this invocation: nothing to report")

	msgs = &recordingMessages{rows: map[string][]message.Message{"root": {old, cur}}}
	r = &RunResult{}
	AttachLastText(context.Background(), r, msgs, "root", start)
	require.Equal(t, "this invocation's words", r.LastText)
}
