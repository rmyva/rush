package writescope

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEscapeRefusals(t *testing.T) {
	t.Parallel()

	newScope := func(t *testing.T) *Scope {
		t.Helper()

		s, err := Compile(t.TempDir(), []string{"**"}, nil)
		require.NoError(t, err)

		return s
	}

	t.Run("dot dot escape refused", func(t *testing.T) {
		t.Parallel()

		s := newScope(t)

		err := s.CheckPath("../outside.txt")
		require.Error(t, err)

		var denied *DeniedError
		require.True(t, errors.As(err, &denied))
		require.Equal(t, "path is outside the worktree", denied.Reason)
	})

	t.Run("absolute path outside root refused", func(t *testing.T) {
		t.Parallel()

		s := newScope(t)

		outside := filepath.Join(t.TempDir(), "elsewhere.txt")
		err := s.CheckPath(outside)
		require.Error(t, err)

		var denied *DeniedError
		require.True(t, errors.As(err, &denied))
		require.Equal(t, "path is outside the worktree", denied.Reason)
	})

	t.Run("absolute path inside root allowed", func(t *testing.T) {
		t.Parallel()

		s := newScope(t)

		require.NoError(t, s.CheckPath(
			filepath.Join(s.root, "inside.txt"),
		))
	})

	t.Run("symlink escape refused", func(t *testing.T) {
		t.Parallel()

		s := newScope(t)

		outside := t.TempDir()
		require.NoError(t, os.WriteFile(
			filepath.Join(outside, "target.txt"),
			[]byte("x"),
			0o600,
		))

		link := filepath.Join(s.root, "evil")
		if err := os.Symlink(outside, link); err != nil {
			t.Skip("os.Symlink unavailable:", err)
		}

		err := s.CheckPath("evil/target.txt")
		require.Error(t, err)

		var denied *DeniedError
		require.True(t, errors.As(err, &denied))
		require.Equal(
			t,
			"path resolves outside the worktree",
			denied.Reason,
		)
	})

	t.Run("symlink inside root allowed", func(t *testing.T) {
		t.Parallel()

		s := newScope(t)

		require.NoError(t, os.MkdirAll(
			filepath.Join(s.root, "real"),
			0o755,
		))

		link := filepath.Join(s.root, "alias")
		if err := os.Symlink(
			filepath.Join(s.root, "real"),
			link,
		); err != nil {
			t.Skip("os.Symlink unavailable:", err)
		}

		require.NoError(t, s.CheckPath("alias/file.txt"))
	})
}

func TestCaseSensitivity(t *testing.T) {
	t.Parallel()

	s, err := Compile(t.TempDir(), []string{"docs/**"}, nil)
	require.NoError(t, err)

	insensitive := runtime.GOOS == "windows" || runtime.GOOS == "darwin"

	t.Run("same case always allowed", func(t *testing.T) {
		t.Parallel()

		require.NoError(t, s.CheckPath("docs/a.md"))
	})

	t.Run("other case per platform", func(t *testing.T) {
		t.Parallel()

		err := s.CheckPath("DOCS/a.md")

		if insensitive {
			require.NoError(t, err)
		} else {
			require.Error(t, err)
		}
	})
}

func TestDeniedErrorMessage(t *testing.T) {
	t.Parallel()

	t.Run("allow globs rendered", func(t *testing.T) {
		t.Parallel()

		s, err := Compile(
			t.TempDir(),
			[]string{"src/**", "docs/**"},
			nil,
		)
		require.NoError(t, err)

		err = s.CheckPath("other/x.go")
		require.Error(t, err)

		require.Contains(t, err.Error(),
			"path outside the allowed write scope: other/x.go")
		require.Contains(t, err.Error(),
			"; allowed: src/**, docs/**")
	})

	t.Run("empty allow list renders double star", func(t *testing.T) {
		t.Parallel()

		s, err := Compile(t.TempDir(), nil, []string{"secret"})
		require.NoError(t, err)

		err = s.CheckPath("secret")
		require.Error(t, err)
		require.Contains(t, err.Error(), "; allowed: **")
	})

	t.Run("deny match appends denied by", func(t *testing.T) {
		t.Parallel()

		s, err := Compile(
			t.TempDir(),
			[]string{"**"},
			[]string{"**/*.pem"},
		)
		require.NoError(t, err)

		err = s.CheckPath("certs/a.pem")
		require.Error(t, err)
		require.Contains(t, err.Error(), "; denied by: **/*.pem")

		var denied *DeniedError
		require.True(t, errors.As(err, &denied))
		require.Equal(t, "certs/a.pem", denied.Path)
	})
}

func TestValidateGlobsReportsKey(t *testing.T) {
	t.Parallel()

	t.Run("invalid globs rejected", func(t *testing.T) {
		t.Parallel()

		for _, pattern := range []string{
			"",
			"/abs",
			"C:/abs",
			`C:\abs`,
			"a/../b",
			"..",
			"a**b",
		} {
			require.Error(t, ValidateGlobs([]string{pattern}, "k"), pattern)
		}
	})

	t.Run("valid globs accepted", func(t *testing.T) {
		t.Parallel()

		require.NoError(t, ValidateGlobs(
			[]string{"src/**", "a/*/c", "x?.go", "./a"},
			"k",
		))
	})

	t.Run("error contains key", func(t *testing.T) {
		t.Parallel()

		err := ValidateGlobs(
			[]string{"../x"},
			"permissions.run.write_paths",
		)
		require.Error(t, err)
		require.Contains(t, err.Error(), "permissions.run.write_paths")
	})

	t.Run("double star segment message", func(t *testing.T) {
		t.Parallel()

		err := ValidateGlobs([]string{"a**b"}, "k")
		require.Error(t, err)
		require.Contains(t, err.Error(), "** must be a whole path segment")
	})
}

func TestCheckChanges(t *testing.T) {
	t.Parallel()

	newScope := func(t *testing.T, allow, deny []string) *Scope {
		t.Helper()

		s, err := Compile(t.TempDir(), allow, deny)
		require.NoError(t, err)

		return s
	}

	t.Run("only out of scope paths violate", func(t *testing.T) {
		t.Parallel()

		s := newScope(t, []string{"keep/**"}, nil)

		violations := s.CheckChanges([]Change{
			{Path: "keep/a.go", Status: "modified"},
			{Path: "drop/b.go", Status: "added"},
		}, nil)

		require.Len(t, violations, 1)
		require.Equal(t, "drop/b.go", violations[0].Path)
		require.Equal(t, "added", violations[0].Status)
	})

	t.Run("dedupe keeps first", func(t *testing.T) {
		t.Parallel()

		s := newScope(t, []string{"keep/**"}, nil)

		violations := s.CheckChanges([]Change{
			{Path: "drop/b.go", Status: "modified"},
			{Path: "./drop/b.go", Status: "deleted"},
		}, nil)

		require.Len(t, violations, 1)
		require.Equal(t, "modified", violations[0].Status)
	})

	t.Run("verify excluded skipped", func(t *testing.T) {
		t.Parallel()

		s := newScope(t, []string{"keep/**"}, nil)

		violations := s.CheckChanges([]Change{
			{Path: "gen/gen.go", Status: "modified"},
		}, map[string]bool{"gen/gen.go": true})

		require.Empty(t, violations)
	})

	t.Run("deny beats verify exclusion", func(t *testing.T) {
		t.Parallel()

		s := newScope(t, []string{"**"}, []string{"generated/**"})

		violations := s.CheckChanges([]Change{
			{Path: "generated/out.go", Status: "modified"},
		}, map[string]bool{"generated/out.go": true})

		require.Len(t, violations, 1)
	})
}

func TestViolationError(t *testing.T) {
	t.Parallel()

	err := &ViolationError{Violations: []Violation{
		{Path: "a.go", Status: "modified"},
		{Path: "b.go", Status: "deleted"},
	}}

	require.Equal(t, 1, err.ExitCode())
	require.Equal(t,
		"write scope violated: 2 path(s) outside the allowed write scope: "+
			"a.go (modified), b.go (deleted)",
		err.Error())
}

func TestCheckRel(t *testing.T) {
	t.Parallel()

	s, err := Compile(t.TempDir(), []string{"in/**"}, nil)
	require.NoError(t, err)

	require.NoError(t, s.CheckRel("in/a.go"))
	require.NoError(t, s.CheckRel(`in\a.go`))
	require.Error(t, s.CheckRel("../out/a.go"))
	require.Error(t, s.CheckRel("out/a.go"))
}

func TestConcurrentUse(t *testing.T) {
	t.Parallel()

	s, err := Compile(t.TempDir(), []string{"**"}, []string{"bad"})
	require.NoError(t, err)

	var wg sync.WaitGroup

	for range 4 {
		wg.Add(1)

		go func() {
			defer wg.Done()

			_ = s.CheckPath("ok.txt")
			_ = s.MatchesDeny("bad")
		}()
	}

	wg.Wait()
}

func TestDisplayPathOutsideRoot(t *testing.T) {
	t.Parallel()

	s, err := Compile(t.TempDir(), []string{"**"}, nil)
	require.NoError(t, err)

	outside := filepath.Join(t.TempDir(), "elsewhere.txt")

	err = s.CheckPath(outside)
	require.Error(t, err)

	var denied *DeniedError
	require.True(t, errors.As(err, &denied))
	require.True(t, strings.HasSuffix(denied.Path, "elsewhere.txt"))
}

func TestSymlinkInsideRootGlobMatching(t *testing.T) {
	t.Parallel()

	mustSymlink := func(t *testing.T, oldname, newname string) {
		t.Helper()

		if err := os.Symlink(oldname, newname); err != nil {
			t.Skip("os.Symlink unavailable:", err)
		}
	}

	t.Run("symlink into denied dir refused by real path", func(t *testing.T) {
		t.Parallel()

		root := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(root, "denied"), 0o755))
		require.NoError(t, os.MkdirAll(filepath.Join(root, "allowed"), 0o755))
		mustSymlink(t, filepath.Join(root, "denied"), filepath.Join(root, "allowed", "link"))

		s, err := Compile(root, []string{"allowed/**"}, []string{"denied/**"})
		require.NoError(t, err)

		err = s.CheckPath("allowed/link/x.txt")
		require.Error(t, err)

		var denied *DeniedError
		require.True(t, errors.As(err, &denied))
		require.Equal(t, "allowed/link/x.txt", denied.Path)
		require.Contains(t, err.Error(), "denied by: denied/**")
	})

	t.Run("symlink into non-allowed dir refused by real path", func(t *testing.T) {
		t.Parallel()

		root := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(root, "allowed"), 0o755))
		require.NoError(t, os.MkdirAll(filepath.Join(root, "other"), 0o755))
		mustSymlink(t, filepath.Join(root, "other"), filepath.Join(root, "allowed", "escape"))

		s, err := Compile(root, []string{"allowed/**"}, nil)
		require.NoError(t, err)

		err = s.CheckPath("allowed/escape/x.txt")
		require.Error(t, err)
		require.Contains(t, err.Error(),
			"path outside the allowed write scope: allowed/escape/x.txt; allowed: allowed/**")
	})

	t.Run("real allowed paths still allowed", func(t *testing.T) {
		t.Parallel()

		root := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(root, "allowed", "sub"), 0o755))
		mustSymlink(t, filepath.Join(root, "allowed", "sub"), filepath.Join(root, "allowed", "linkok"))

		s, err := Compile(root, []string{"allowed/**"}, []string{"denied/**"})
		require.NoError(t, err)

		require.NoError(t, s.CheckPath("allowed/sub/x.txt"))
		require.NoError(t, s.CheckPath("allowed/linkok/x.txt"))
	})
}

// A link anywhere above a file that does not exist yet must be resolved: it
// may lead out of the worktree, or the worktree itself may lie under one
// (a Windows short name such as RUNNER~1 behaves the same way).
func TestNewFileBelowALinkIsResolved(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	real := filepath.Join(base, "real")
	outside := filepath.Join(base, "outside")
	require.NoError(t, os.MkdirAll(filepath.Join(real, "tree", "src"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(outside, "sub"), 0o755))
	for link, target := range map[string]string{
		filepath.Join(base, "alias"):                      real,
		filepath.Join(real, "tree", "src", "evil"):        outside,
		filepath.Join(real, "tree", "src", "danglingdir"): filepath.Join(base, "missing"),
	} {
		if err := os.Symlink(target, link); err != nil {
			t.Skip("os.Symlink unavailable:", err)
		}
	}

	for _, root := range []string{filepath.Join(real, "tree"), filepath.Join(base, "alias", "tree")} {
		s, err := Compile(root, []string{"src/**"}, nil)
		require.NoError(t, err)
		require.NoError(t, s.CheckPath("src/new/a.go"), root)
		require.Error(t, s.CheckPath("src/evil/sub/new.go"), root)
		require.Error(t, s.CheckPath("src/evil/sub/deeper/new.go"), root)
		require.Error(t, s.CheckPath("src/danglingdir/new.go"), root)
	}
}
