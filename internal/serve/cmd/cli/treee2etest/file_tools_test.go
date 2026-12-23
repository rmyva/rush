package treee2etest

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// The file tools and todos of a tree session keep their rows in its tree; edit
// in a later run needs the read recorded by write. Fails if app.New does not
// wrap the history or file tracker service in Routed.
func TestFileToolsInTreeSession(t *testing.T) {
	f := newFixture(t)
	f.model.tools["write"] = toolCall{"write", map[string]any{"file_path": "note.txt", "content": "alpha marker\n"}}
	f.model.tools["edit"] = toolCall{"edit", map[string]any{"file_path": "note.txt", "old_string": "alpha", "new_string": "omega"}}
	f.model.tools["view"] = toolCall{"view", map[string]any{"file_path": "note.txt"}}
	f.model.tools["ls"] = toolCall{"ls", map[string]any{}}
	f.model.tools["glob"] = toolCall{"glob", map[string]any{"pattern": "*.txt"}}
	f.model.tools["grep"] = toolCall{"grep", map[string]any{"pattern": "omega"}}
	f.model.tools["todos"] = toolCall{"todos", map[string]any{"todos": []any{
		map[string]any{"content": "ship it", "status": "completed", "active_form": "Shipping it"},
	}}}

	// A smart run with a worker configured is not offered write and edit.
	run := func(prompt string, session ...string) string {
		t.Helper()
		return f.rush(t, append([]string{"run", "--role", "worker", "--json", "--timeout", "45s", prompt}, session...)...)
	}
	require.Contains(t, run("CALL-write", "--session", "t"), "File successfully written")
	require.Contains(t, run("CALL-edit", "--continue"), "Content replaced in file")
	content, err := os.ReadFile(filepath.Join(f.cwd, "note.txt"))
	require.NoError(t, err)
	require.Equal(t, "omega marker\n", string(content))
	require.Contains(t, run("CALL-view", "--session", "t"), "omega marker")
	require.Contains(t, run("CALL-ls", "--session", "t"), "note.txt")
	require.Contains(t, run("CALL-glob", "--session", "t"), "note.txt")
	require.Contains(t, run("CALL-grep", "--session", "t"), "omega marker")
	require.Contains(t, run("CALL-todos", "--session", "t"), "Todo list updated successfully")

	f.requireNothingShared(t)
	f.inTree(t, "t", func(count func(string) int) {
		require.Equal(t, 7, count(`SELECT COUNT(*) FROM messages WHERE role = 'tool'`))
		require.Zero(t, count(`SELECT COUNT(*) FROM messages WHERE role = 'tool' AND parts LIKE '%are unavailable%'`))
		// write: the empty original and the content; edit: one more.
		require.Equal(t, 3, count(`SELECT COUNT(*) FROM files WHERE session_id = 't'`))
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM files WHERE content LIKE 'omega marker%'`))
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM read_files WHERE session_id = 't' AND path LIKE '%note.txt'`))
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM sessions WHERE id = 't' AND todos LIKE '%ship it%'`))
	})
}

// multiedit keeps versions in the tree and delete_files runs. Fails if
// agent_turn.go again refuses either tool for a tree session.
func TestMultiEditAndDeleteInTreeSession(t *testing.T) {
	f := newFixture(t)
	f.model.tools["write"] = toolCall{"write", map[string]any{"file_path": "note.txt", "content": "alpha marker\n"}}
	f.model.tools["multi"] = toolCall{"multiedit", map[string]any{"file_path": "note.txt", "edits": []any{
		map[string]any{"old_string": "alpha", "new_string": "omega"},
	}}}
	f.model.tools["remove"] = toolCall{"delete_files", map[string]any{"paths": []any{"note.txt"}}}
	run := func(prompt string) string {
		t.Helper()
		return f.rush(t, "run", "--role", "worker", "--json", "--session", "t", "--timeout", "45s", prompt)
	}

	run("CALL-write")
	run("CALL-multi")
	content, err := os.ReadFile(filepath.Join(f.cwd, "note.txt"))
	require.NoError(t, err)
	require.Equal(t, "omega marker\n", string(content))
	run("CALL-remove")
	require.NoFileExists(t, filepath.Join(f.cwd, "note.txt"))

	f.requireNothingShared(t)
	f.inTree(t, "t", func(count func(string) int) {
		require.Equal(t, 3, count(`SELECT COUNT(*) FROM messages WHERE role = 'tool'`))
		require.Equal(t, 3, count(`SELECT COUNT(*) FROM files WHERE session_id = 't'`))
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM files WHERE content LIKE 'omega marker%'`))
	})
}
