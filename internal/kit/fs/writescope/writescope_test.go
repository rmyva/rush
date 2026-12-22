package writescope

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCompileInvalidRoot(t *testing.T) {
	t.Parallel()

	_, err := Compile("   ", nil, nil)

	require.Error(t, err)
}

func TestNormalizePatternTrailingSlash(t *testing.T) {
	t.Parallel()

	t.Run("slash marks directory", func(t *testing.T) {
		t.Parallel()

		segs, err := normalizePattern("src/")
		require.NoError(t, err)
		require.Equal(t, []string{"src", "**"}, segs)
	})

	t.Run("backslash marks directory", func(t *testing.T) {
		t.Parallel()

		segs, err := normalizePattern(`src\`)
		require.NoError(t, err)
		require.Equal(t, []string{"src", "**"}, segs)
	})

	t.Run("dot segments collapse", func(t *testing.T) {
		t.Parallel()

		segs, err := normalizePattern("./a/./b/")
		require.NoError(t, err)
		require.Equal(t, []string{"a", "b", "**"}, segs)
	})

	t.Run("repeated slashes collapse", func(t *testing.T) {
		t.Parallel()

		segs, err := normalizePattern("a//b")
		require.NoError(t, err)
		require.Equal(t, []string{"a", "b"}, segs)
	})

	t.Run("empty pattern rejected", func(t *testing.T) {
		t.Parallel()

		_, err := normalizePattern("   ")
		require.Error(t, err)
	})
}

func TestGlobMatching(t *testing.T) {
	t.Parallel()

	newScope := func(t *testing.T, allow ...string) *Scope {
		t.Helper()

		s, err := Compile(t.TempDir(), allow, nil)
		require.NoError(t, err)

		return s
	}

	t.Run("double star matches everything", func(t *testing.T) {
		t.Parallel()

		s := newScope(t, "**")

		require.NoError(t, s.CheckPath("a.go"))
		require.NoError(t, s.CheckPath("a/b/c.go"))
	})

	t.Run("double star is zero or more segments", func(t *testing.T) {
		t.Parallel()

		s := newScope(t, "src/**")

		require.NoError(t, s.CheckPath("src"))
		require.NoError(t, s.CheckPath("src/a.go"))
		require.NoError(t, s.CheckPath("src/a/b.go"))
		require.Error(t, s.CheckPath("other/a.go"))
	})

	t.Run("double star prefix", func(t *testing.T) {
		t.Parallel()

		s := newScope(t, "**/gen.go")

		require.NoError(t, s.CheckPath("gen.go"))
		require.NoError(t, s.CheckPath("a/b/gen.go"))
	})

	t.Run("star does not cross slashes", func(t *testing.T) {
		t.Parallel()

		s := newScope(t, "a/*")

		require.NoError(t, s.CheckPath("a/b.go"))
		require.Error(t, s.CheckPath("a/b/c.go"))
	})

	t.Run("star between segments", func(t *testing.T) {
		t.Parallel()

		s := newScope(t, "a/*/c")

		require.NoError(t, s.CheckPath("a/b/c"))
		require.Error(t, s.CheckPath("a/b/d"))
	})

	t.Run("question mark matches one char", func(t *testing.T) {
		t.Parallel()

		s := newScope(t, "a?c.go")

		require.NoError(t, s.CheckPath("abc.go"))
		require.Error(t, s.CheckPath("ac.go"))
		require.Error(t, s.CheckPath("abbc.go"))
	})

	t.Run("brackets are literal", func(t *testing.T) {
		t.Parallel()

		s := newScope(t, "a[.go")

		require.NoError(t, s.CheckPath("a[.go"))
		require.Error(t, s.CheckPath("ab.go"))
	})

	t.Run("backslashes in patterns", func(t *testing.T) {
		t.Parallel()

		s, err := Compile(t.TempDir(), []string{`src\**`}, nil)
		require.NoError(t, err)

		require.NoError(t, s.CheckPath("src/a.go"))
	})
}

func TestDenyBeatsScope(t *testing.T) {
	t.Parallel()

	root := t.TempDir()

	s, err := Compile(root, []string{"**"}, []string{"secret/*"})
	require.NoError(t, err)

	require.Error(t, s.CheckPath("secret/key.pem"))
	require.NoError(t, s.CheckPath("public/key.pem"))

	t.Run("deny only allows everything else", func(t *testing.T) {
		t.Parallel()

		s2, err := Compile(t.TempDir(), nil, []string{"vendor"})
		require.NoError(t, err)

		require.True(t, s2.Restricted())
		require.NoError(t, s2.CheckPath("main.go"))
		require.Error(t, s2.CheckPath("vendor/lib.go"))
	})

	t.Run("no globs configured allows everything", func(t *testing.T) {
		t.Parallel()

		s3, err := Compile(t.TempDir(), nil, nil)
		require.NoError(t, err)

		require.False(t, s3.Restricted())
		require.NoError(t, s3.CheckPath("anything/at/all.go"))
	})

	t.Run("nil scope is not restricted", func(t *testing.T) {
		t.Parallel()

		var s4 *Scope

		require.False(t, s4.Restricted())
	})
}

func TestMatchesDeny(t *testing.T) {
	t.Parallel()

	s, err := Compile(t.TempDir(), nil, []string{"**/secret"})
	require.NoError(t, err)

	require.True(t, s.MatchesDeny("secret"))
	require.True(t, s.MatchesDeny("a/b/secret"))
	require.False(t, s.MatchesDeny("secrets"))
}
