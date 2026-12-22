package sessscan

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/PHPCraftdream/rush/internal/kit/sys/gitcmd"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdtest"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

func TestExtractFilePathsPreservesEscapedQuotesAndWindowsSeparators(t *testing.T) {
	input := `{"file_path":"C:\\work\\a\"b.go"}`
	require.Equal(t, []string{`C:\work\a"b.go`}, ExtractFilePaths("edit", input))
}

// Run from a git hook of another repository, `sessions diff` must still report
// the status of the files in its own checkout.
func TestSessionsDiffIgnoresGitHookEnv(t *testing.T) {
	a, workDir, dataDir := isolatedListEnvWithConfiguredDataDir(t)
	ctx := context.Background()
	commitFile := func(dir, name string) {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("original\n"), 0o644))
		for _, args := range [][]string{
			{"init", "-q"},
			{"config", "core.autocrlf", "false"},
			{"config", "user.email", "test@example.com"},
			{"config", "user.name", "test"},
			{"add", name},
			{"commit", "-q", "-m", "init"},
		} {
			_, err := gitcmd.In(ctx, dir, args...)
			require.NoError(t, err)
		}
	}
	other := t.TempDir()
	commitFile(other, "theirs.txt")
	commitFile(workDir, "mine.txt")
	require.NoError(t, os.WriteFile(filepath.Join(workDir, "mine.txt"), []byte("changed\n"), 0o644))

	sess, err := a.Sessions.CreateWithID(ctx, "diff-hook-env", "diff hook env")
	require.NoError(t, err)
	_, err = a.Messages.Create(ctx, sess.ID, message.CreateMessageParams{
		Role: message.Assistant,
		Parts: []message.ContentPart{message.ToolCall{
			ID: "c1", Name: "write", Input: `{"file_path":"mine.txt"}`,
		}},
	})
	require.NoError(t, err)
	// The command builds its own App; release the seed App first.
	a.Shutdown()

	diff := NewSessionsDiffCmd(cmdkit.SetupApp)
	for _, name := range []string{"data-dir", "cwd"} {
		if diff.Flags().Lookup(name) == nil {
			diff.Flags().String(name, "", "")
		}
	}
	if diff.Flags().Lookup("debug") == nil {
		diff.Flags().Bool("debug", false, "")
	}
	require.NoError(t, diff.Flags().Set("data-dir", dataDir))
	require.NoError(t, diff.Flags().Set("json", "true"))
	diff.SetContext(ctx)

	t.Setenv("GIT_DIR", filepath.Join(other, ".git"))
	t.Setenv("GIT_WORK_TREE", other)
	t.Setenv("GIT_INDEX_FILE", filepath.Join(other, ".git", "index"))

	out := cmdtest.CaptureStdout(t, func() {
		require.NoError(t, diff.RunE(diff, []string{sess.ID}))
	})

	var got diffOutput
	require.NoError(t, json.Unmarshal([]byte(out), &got), out)
	require.Equal(t, []diffFile{{Path: "mine.txt", Status: "M"}}, got.Files)
}
