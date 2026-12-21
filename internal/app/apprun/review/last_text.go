// The additive `last_text` envelope field: the newest assistant text of the
// top-level session, emitted only when final_text is empty, so a run that
// ended on a tool_call / timed out before composing a reply still hands the
// orchestrator the model's last written words.

package review

import (
	"context"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/store/message"
)

// lastTextLimit caps last_text at 4000 runes; beyond it the text is cut and
// lastTextTruncationSuffix marks the cut.
const lastTextLimit = 4000

// lastTextTruncationSuffix marks a cut last_text.
const lastTextTruncationSuffix = "…[truncated]"

// AttachLastText fills r.LastText with the newest assistant message WITH
// non-empty text of the TOP-LEVEL session only (sessionID; never a child or
// sub-session — unlike deleted_files, this walk does not descend). It is a
// no-op for a nil r, a nil message service or an empty session ID. When
// r.FinalText is non-empty it skips explicitly: last_text is emitted ONLY
// when final_text is empty. A list failure omits the field silently (the
// envelope already surfaces deleted_files failures; one empty field with no
// matching content is quieter than a warning cascade). A non-zero since keeps
// only messages created at or after it (the run start). Nil-safe.
func AttachLastText(ctx context.Context, r *RunResult, msgs message.Service, sessionID string, since time.Time) {
	if r == nil || msgs == nil || strings.TrimSpace(sessionID) == "" {
		return
	}
	if strings.TrimSpace(r.FinalText) != "" {
		return
	}
	rows, err := msgs.List(ctx, sessionID)
	if err != nil {
		return
	}
	for i := len(rows) - 1; i >= 0; i-- {
		if rows[i].Role != message.Assistant {
			continue
		}
		// Only text this invocation produced: a continued session must not hand
		// back the previous invocation's answer as if it were this run's last words.
		if !since.IsZero() && rows[i].CreatedAt > 0 && rows[i].CreatedAt < since.Unix() {
			continue
		}
		text := strings.TrimSpace(rows[i].FullText())
		if text == "" {
			continue
		}
		r.LastText = truncateLastText(text)
		return
	}
}

// truncateLastText caps text at lastTextLimit runes, appending a clear
// marker suffix when it cut.
func truncateLastText(text string) string {
	runes := []rune(text)
	if len(runes) <= lastTextLimit {
		return text
	}
	return string(runes[:lastTextLimit]) + lastTextTruncationSuffix
}
