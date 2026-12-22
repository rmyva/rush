package writescope

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/stretchr/testify/require"
)

// initRepo creates a real git repo in dir with one committed tracked
// file.
func initRepo(t *testing.T, dir string) string {
	t.Helper()

	runGit := func(args ...string) string {
		t.Helper()

		cmd := platform.Command(t.Context(), "git", args...)
		cmd.Dir = dir

		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "git %v: %s", args, out)

		return string(out)
	}

	runGit("init", "--initial-branch=main")
	runGit("config", "user.email", "test@example.com")
	runGit("config", "user.name", "Test")
	runGit("config", "core.autocrlf", "false")

	require.NoError(t, os.WriteFile(
		filepath.Join(dir, "tracked.txt"),
		[]byte("original\n"),
		0o600,
	))

	runGit("add", "tracked.txt")
	runGit("commit", "-m", "init")

	return dir
}

func TestRevertTrackedRestoredToHEAD(t *testing.T) {
	t.Parallel()

	ctx := t.Context()

	root := initRepo(t, t.TempDir())

	tracked := filepath.Join(root, "tracked.txt")
	require.NoError(t, os.WriteFile(tracked, []byte("changed\n"), 0o600))

	reverted, refused := Revert(ctx, root, "HEAD", []Violation{
		{Path: "tracked.txt", Status: "modified"},
	}, nil)

	require.Empty(t, refused)
	require.Equal(t, []string{"tracked.txt"}, reverted)

	got, err := os.ReadFile(tracked)
	require.NoError(t, err)
	require.Equal(t, "original\n", string(got))
}

func TestRevertUntrackedRemoved(t *testing.T) {
	t.Parallel()

	ctx := t.Context()

	root := initRepo(t, t.TempDir())

	added := filepath.Join(root, "added.txt")
	require.NoError(t, os.WriteFile(added, []byte("new\n"), 0o600))

	reverted, refused := Revert(ctx, root, "HEAD", []Violation{
		{Path: "added.txt", Status: "added"},
	}, nil)

	require.Empty(t, refused)
	require.Equal(t, []string{"added.txt"}, reverted)

	_, err := os.Stat(added)
	require.True(t, os.IsNotExist(err))
}

func TestRevertUntrackedDeletionNotReverted(t *testing.T) {
	t.Parallel()

	ctx := t.Context()

	root := initRepo(t, t.TempDir())

	reverted, refused := Revert(ctx, root, "HEAD", []Violation{
		{Path: "gone.txt", Status: "deleted"},
	}, nil)

	require.Empty(t, refused)
	require.Empty(t, reverted)
}

func TestRevertPreDirtyRefused(t *testing.T) {
	t.Parallel()

	ctx := t.Context()

	root := initRepo(t, t.TempDir())

	tracked := filepath.Join(root, "tracked.txt")
	require.NoError(t, os.WriteFile(tracked, []byte("dirty\n"), 0o600))

	reverted, refused := Revert(ctx, root, "HEAD", []Violation{
		{Path: "tracked.txt", Status: "modified"},
	}, map[string]bool{"tracked.txt": true})

	require.Empty(t, reverted)

	require.Len(t, refused, 1)
	require.Equal(t, "tracked.txt", refused[0].Path)
	require.Equal(t,
		"path had uncommitted changes before the run started",
		refused[0].Reason,
	)

	got, err := os.ReadFile(tracked)
	require.NoError(t, err)
	require.Equal(t, "dirty\n", string(got))
}

func TestRevertEscapeRefused(t *testing.T) {
	t.Parallel()

	ctx := t.Context()

	root := initRepo(t, t.TempDir())

	reverted, refused := Revert(ctx, root, "HEAD", []Violation{
		{Path: "../escaped.txt", Status: "modified"},
	}, nil)

	require.Empty(t, reverted)
	require.Len(t, refused, 1)
	require.Equal(t, "path is outside the worktree", refused[0].Reason)
}

func TestRevertDeduplicatesPaths(t *testing.T) {
	t.Parallel()

	ctx := t.Context()

	root := initRepo(t, t.TempDir())

	added := filepath.Join(root, "added.txt")
	require.NoError(t, os.WriteFile(added, []byte("new\n"), 0o600))

	reverted, refused := Revert(ctx, root, "HEAD", []Violation{
		{Path: "added.txt", Status: "added"},
		{Path: "./added.txt", Status: "added"},
	}, nil)

	require.Empty(t, refused)
	require.Len(t, reverted, 1)
}

func TestRevertUsesPlatformCommand(t *testing.T) {
	t.Parallel()

	// Sanity: the revert path must go through platform.Command, which is
	// enforced repo-wide; here we just confirm git is reachable through
	// it in the same way Revert uses it.
	root := initRepo(t, t.TempDir())

	cmd := platform.Command(t.Context(), "git", "status", "--porcelain")
	cmd.Dir = root

	out, err := cmd.Output()
	require.NoError(t, err)
	require.Empty(t, string(out))
}
