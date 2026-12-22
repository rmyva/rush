package writescope

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/stretchr/testify/require"
)

func put(t *testing.T, root, rel, content string) {
	t.Helper()
	full := filepath.Join(root, filepath.FromSlash(rel))
	require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
	require.NoError(t, os.WriteFile(full, []byte(content), 0o600))
}

func git(t *testing.T, root string, args ...string) {
	t.Helper()
	cmd := platform.Command(t.Context(), "git", args...)
	cmd.Dir = root
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "git %v: %s", args, out)
}

func newGuard(t *testing.T, root, skip string, allow, deny []string) *Guard {
	t.Helper()
	scope, err := Compile(root, allow, deny)
	require.NoError(t, err)
	return NewGuard(t.Context(), scope, skip)
}

func check(t *testing.T, g *Guard) []Violation {
	t.Helper()
	violations, err := g.Check(t.Context())
	require.NoError(t, err)
	return violations
}

// Files that were dirty or untracked before the run and are still the same are
// not the run's changes; touching one of them is.
func TestGuardIgnoresUntouchedDirtyFiles(t *testing.T) {
	t.Parallel()
	root := initRepo(t, t.TempDir())
	put(t, root, "tracked.txt", "dirty\n")
	put(t, root, "notes/old.txt", "old\n")
	g := newGuard(t, root, "", []string{"src/**"}, nil)
	put(t, root, "src/a.go", "a")
	require.Empty(t, check(t, g))

	put(t, root, "notes/old.txt", "new\n")
	require.NoError(t, os.Remove(filepath.Join(root, "tracked.txt")))
	require.Equal(t, []Violation{
		{Path: "notes/old.txt", Status: "modified"},
		{Path: "tracked.txt", Status: "deleted"},
	}, check(t, g))
}

// Git folds a new directory into one line; the globs need its files.
func TestGuardExpandsNewDirectories(t *testing.T) {
	t.Parallel()
	root := initRepo(t, t.TempDir())
	g := newGuard(t, root, "", []string{"docs/new/*.md"}, nil)
	put(t, root, "docs/new/a.md", "a")
	require.Empty(t, check(t, g))

	deny := newGuard(t, root, "", nil, []string{"pkg/gen/**"})
	put(t, root, "pkg/a.go", "a")
	put(t, root, "pkg/gen/b.go", "b")
	require.Equal(t, []Violation{{Path: "pkg/gen/b.go", Status: "added"}}, check(t, deny))
}

func TestGuardSeesCommittedChangesAndRevertsToTheBase(t *testing.T) {
	t.Parallel()
	root := initRepo(t, t.TempDir())
	g := newGuard(t, root, "", []string{"src/**"}, nil)
	put(t, root, "tracked.txt", "changed\n")
	put(t, root, "extra.txt", "x")
	git(t, root, "add", "-A")
	git(t, root, "commit", "-m", "run")

	violations := check(t, g)
	require.Equal(t, []Violation{
		{Path: "extra.txt", Status: "added"},
		{Path: "tracked.txt", Status: "modified"},
	}, violations)

	reverted, refused := g.Revert(t.Context(), violations)
	require.Empty(t, refused)
	require.ElementsMatch(t, []string{"extra.txt", "tracked.txt"}, reverted)
	content, err := os.ReadFile(filepath.Join(root, "tracked.txt"))
	require.NoError(t, err)
	require.Equal(t, "original\n", string(content))
	require.NoFileExists(t, filepath.Join(root, "extra.txt"))
}

// From a subdirectory a tracked file must be restored, never deleted.
func TestGuardWorksFromASubdirectory(t *testing.T) {
	t.Parallel()
	root := initRepo(t, t.TempDir())
	put(t, root, "sub/[a].txt", "one\n")
	put(t, root, "sub/a.txt", "one\n")
	git(t, root, "add", "-A")
	git(t, root, "commit", "-m", "sub")

	sub := filepath.Join(root, "sub")
	g := newGuard(t, sub, "", []string{"ok/**"}, nil)
	put(t, sub, "[a].txt", "two\n")
	put(t, sub, "ok/new.txt", "x")
	violations := check(t, g)
	require.Equal(t, []Violation{{Path: "[a].txt", Status: "modified"}}, violations)

	put(t, sub, "a.txt", "mine\n")
	reverted, refused := g.Revert(t.Context(), violations)
	require.Empty(t, refused)
	require.Equal(t, []string{"[a].txt"}, reverted)
	content, err := os.ReadFile(filepath.Join(sub, "[a].txt"))
	require.NoError(t, err)
	require.Equal(t, "one\n", string(content))
	content, err = os.ReadFile(filepath.Join(sub, "a.txt"))
	require.NoError(t, err)
	require.Equal(t, "mine\n", string(content), "a file name is not a glob")

	put(t, root, "top.txt", "x")
	require.Contains(t, check(t, g), Violation{Path: "../top.txt", Status: "added"})
}

func TestGuardVerifyExclusionEndsWithTheNextChange(t *testing.T) {
	t.Parallel()
	root := initRepo(t, t.TempDir())
	g := newGuard(t, root, "", []string{"src/**"}, []string{"denied.txt"})
	g.AroundVerify(t.Context(), func() {
		put(t, root, "Cargo.lock", "verify")
		put(t, root, "denied.txt", "verify")
	})
	require.Equal(t, []Violation{{Path: "denied.txt", Status: "added"}}, check(t, g))
	put(t, root, "Cargo.lock", "agent")
	require.Contains(t, check(t, g), Violation{Path: "Cargo.lock", Status: "added"})
}

func TestGuardSkipsTheSessionStore(t *testing.T) {
	t.Parallel()
	root := initRepo(t, t.TempDir())
	g := newGuard(t, root, filepath.Join(root, ".rush"), []string{"src/**"}, nil)
	put(t, root, ".rush/rush.db", "x")
	put(t, root, ".rushrc", "x")
	require.Equal(t, []Violation{{Path: ".rushrc", Status: "added"}}, check(t, g))
}

func TestGuardOutsideGitIsAnErrorNotAPass(t *testing.T) {
	root := t.TempDir()
	t.Setenv("GIT_CEILING_DIRECTORIES", filepath.Dir(root))
	_, err := newGuard(t, root, "", []string{"src/**"}, nil).Check(t.Context())
	require.Error(t, err)

	var none *Guard
	violations, err := none.Check(t.Context())
	require.NoError(t, err)
	require.Empty(t, violations)
}

func TestRevertGitFailureNeverDeletes(t *testing.T) {
	t.Parallel()
	root := initRepo(t, t.TempDir())
	reverted, refused := Revert(t.Context(), root, "no-such-commit", []Violation{{Path: "tracked.txt", Status: "modified"}}, nil)
	require.Empty(t, reverted)
	require.Len(t, refused, 1)
	require.FileExists(t, filepath.Join(root, "tracked.txt"))
}
