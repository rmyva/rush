package gitcmd

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/PHPCraftdream/rush/internal/kit/dev/testguard"
	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) { testguard.Main(m) }

// testGit runs one git command in dir and fails the test on error.
func testGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	out, err := Combined(context.Background(), dir, args...)
	require.NoError(t, err)
	return out
}

// testRepo creates a one-commit checkout named name, with symlinks
// resolved: Windows hands out 8.3 temp paths while git reports long ones.
func testRepo(t *testing.T, name string) string {
	t.Helper()
	base, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	root := filepath.Join(base, name)
	require.NoError(t, os.MkdirAll(root, 0o755))
	testGit(t, root, "init", "-q")
	testGit(t, root, "config", "user.email", "test@example.com")
	testGit(t, root, "config", "user.name", "test")
	require.NoError(t, os.WriteFile(filepath.Join(root, "README.md"), []byte("x\n"), 0o644))
	testGit(t, root, "add", ".")
	testGit(t, root, "commit", "-q", "-m", "init")
	return root
}

func samePath(a, b string) bool {
	if runtime.GOOS == "windows" {
		return strings.EqualFold(filepath.Clean(a), filepath.Clean(b))
	}
	return filepath.Clean(a) == filepath.Clean(b)
}

func TestWithoutHookEnv(t *testing.T) {
	t.Parallel()
	cases := []struct {
		entry string
		kept  bool
	}{
		{"GIT_DIR=x", false},
		{"GIT_WORK_TREE=x", false},
		{"GIT_COMMON_DIR=x", false},
		{"GIT_INDEX_FILE=x", false},
		{"GIT_DIR=", false},
		{"GIT_DIRECTORY=x", true},
		{"GIT_AUTHOR_NAME=x", true},
		{"PATH=a=b", true},
		{"GIT_DIR", true},
		{"=C:=x", true},
	}
	for _, tc := range cases {
		t.Run(tc.entry, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.kept, len(WithoutHookEnv([]string{tc.entry})) == 1)
		})
	}
}

func TestCommandIgnoresHookVariables(t *testing.T) {
	root := testRepo(t, "main")
	other := testRepo(t, "other")
	t.Setenv("GIT_DIR", filepath.Join(other, ".git"))
	t.Setenv("GIT_WORK_TREE", other)

	got, err := In(context.Background(), root, "rev-parse", "--show-toplevel")
	require.NoError(t, err)
	require.True(t, samePath(root, got), "%s != %s", got, root)
}

func TestExitCode(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := testRepo(t, "main")
	gitErr := func(args ...string) error {
		_, err := In(ctx, root, args...)
		return err
	}
	cases := []struct {
		name string
		err  error
		code int
		ok   bool
	}{
		{"nil", nil, 0, false},
		{"not an exit error", errors.New("boom"), 0, false},
		{"start failure", platform.Command(ctx, filepath.Join(root, "no-such-program")).Run(), 0, false},
		{"exit 1", gitErr("rev-parse", "--verify", "--quiet", "no-such-ref"), 1, true},
		{"exit 128", gitErr("rev-parse", "--verify", "no-such-ref"), 128, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			code, ok := ExitCode(tc.err)
			require.Equal(t, tc.ok, ok)
			require.Equal(t, tc.code, code)
		})
	}
}

func TestFailureKeepsStderr(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := testRepo(t, "main")
	args := []string{"rev-parse", "--verify", "no-such-ref"}
	prefix := "git rev-parse --verify no-such-ref in " + root + " failed: fatal:"

	out, err := In(ctx, root, args...)
	require.ErrorContains(t, err, prefix)
	require.Empty(t, out)

	raw, err := Bytes(ctx, root, args...)
	require.ErrorContains(t, err, prefix)
	require.Nil(t, raw)

	out, err = Combined(ctx, root, args...)
	require.ErrorContains(t, err, prefix)
	require.Contains(t, out, "fatal:")
}

func TestNonASCIIPathWithSpaces(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := testRepo(t, "главный репо")
	lane := filepath.Join(filepath.Dir(root), "ветка é 1")
	testGit(t, root, "worktree", "add", "-q", lane, "-b", "feature")

	mainRoot, err := MainCheckoutRoot(ctx, lane)
	require.NoError(t, err)
	require.True(t, samePath(root, mainRoot), "%s != %s", mainRoot, root)

	entries, err := ListWorktrees(ctx, root)
	require.NoError(t, err)
	require.Len(t, entries, 2)
	require.True(t, samePath(lane, entries[1].Path), "%s != %s", entries[1].Path, lane)

	require.NoError(t, os.WriteFile(filepath.Join(root, ".gitignore"), []byte("*.tmp\n"), 0o644))
	ignored, err := IsIgnored(ctx, root, filepath.Join(root, "файл с пробелом.tmp"))
	require.NoError(t, err)
	require.True(t, ignored)
}

// TestListGitWorktreesAndMainRoot exercises the porcelain parser and the
// main-root resolution against a real repository, including a subdir and
// a linked worktree.
func TestListGitWorktreesAndMainRoot(t *testing.T) {
	// Revert-check: break the porcelain record parsing and the worktree
	// registry loses branch attribution or the main root.
	root := testRepo(t, "main")
	ctx := context.Background()

	mainRoot, err := MainCheckoutRoot(ctx, root)
	require.NoError(t, err)
	require.Equal(t, root, mainRoot)

	sub := filepath.Join(root, "subdir")
	require.NoError(t, os.MkdirAll(sub, 0o755))
	mainRoot, err = MainCheckoutRoot(ctx, sub)
	require.NoError(t, err)
	require.Equal(t, root, mainRoot)

	wtPath := filepath.Join(filepath.Dir(root), "wt")
	testGit(t, root, "worktree", "add", "-q", wtPath, "-b", "feature")

	entries, err := ListWorktrees(ctx, root)
	require.NoError(t, err)
	require.Len(t, entries, 2)
	require.Equal(t, root, entries[0].Path)
	require.False(t, entries[0].Detached)
	require.True(t, samePath(wtPath, entries[1].Path))
	require.Equal(t, "feature", entries[1].Branch)
}

// TestMainCheckoutRootFromLinkedWorktree verifies that the main checkout
// is found even when rush itself runs inside a linked worktree.
func TestMainCheckoutRootFromLinkedWorktree(t *testing.T) {
	// Revert-check: resolve the main root from GIT_DIR instead of the
	// first worktree record and linked-worktree runs lose the shared
	// worktrees directory.
	root := testRepo(t, "main")
	wtPath := filepath.Join(filepath.Dir(root), "wt")
	testGit(t, root, "worktree", "add", "-q", wtPath, "-b", "feature")

	got, err := MainCheckoutRoot(context.Background(), wtPath)
	require.NoError(t, err)
	require.Equal(t, root, got)
}

// TestIsGitIgnored covers the exit-code mapping of check-ignore plus the
// not-a-repository error path.
func TestIsGitIgnored(t *testing.T) {
	// Revert-check: treat exit 1 as an error and every unignored path
	// makes worktree planning fail.
	root := testRepo(t, "main")
	ctx := context.Background()

	ignored, err := IsIgnored(ctx, root, filepath.Join(root, "worktrees", "x"))
	require.NoError(t, err)
	require.False(t, ignored)

	require.NoError(t, os.WriteFile(filepath.Join(root, ".gitignore"),
		[]byte("worktrees/\n"), 0o644))
	ignored, err = IsIgnored(ctx, root, filepath.Join(root, "worktrees", "x"))
	require.NoError(t, err)
	require.True(t, ignored)

	_, err = IsIgnored(ctx, t.TempDir(), filepath.Join(root, "x"))
	require.Error(t, err)
}
