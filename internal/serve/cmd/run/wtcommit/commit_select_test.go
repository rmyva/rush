// Pure unit tests for the wtcommit selection, message and envelope
// helpers: no git, no chdir, fully parallel.
package wtcommit

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestValidateLaneRelPath(t *testing.T) {
	t.Parallel()

	t.Run("valid", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct{ in, want string }{
			{"a.txt", "a.txt"},
			{"dir/sub.txt", "dir/sub.txt"},
			{"dir\\sub.txt", "dir/sub.txt"},
			{"./a", "a"},
		} {
			got, err := validateLaneRelPath(tc.in)
			require.NoError(t, err, tc.in)
			require.Equal(t, tc.want, got)
		}
	})

	t.Run("refused", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			in       string
			contains []string
		}{
			{"", []string{"empty"}},
			{"/abs", []string{"relative"}},
			{"C:/x", []string{"relative"}},
			{"C:\\x", []string{"relative"}},
			{"a/../b", []string{".."}},
			{"..", []string{".."}},
			{"../x", []string{".."}},
			{"a/..", []string{".."}},
			{".", []string{"root"}},
			{"./", []string{"root"}},
			{".git/config", []string{".git"}},
			{".GIT/x", []string{".git"}},
			{"a\x00b", []string{"NUL"}},
		} {
			_, err := validateLaneRelPath(tc.in)
			require.Error(t, err, tc.in)
			matched := false
			for _, want := range tc.contains {
				if strings.Contains(err.Error(), want) {
					matched = true
				}
			}
			require.True(t, matched, "path %q: error %q should mention %v", tc.in, err.Error(), tc.contains)
		}
	})
}

func TestValidateTrailer(t *testing.T) {
	t.Parallel()

	for _, ok := range []string{
		"Co-Authored-By: Ada <ada@example.com>",
		"Signed-off-by: Dev",
		"Key: v",
	} {
		require.NoError(t, validateTrailer(ok), ok)
	}
	for _, bad := range []string{
		"",
		"Key:value",
		"Key:",
		"Key: ",
		": val",
		"Bad Key: v",
		"-Key: v",
		"Key: a\nb",
		"Key: a\rb",
	} {
		err := validateTrailer(bad)
		require.Error(t, err, bad)
		require.Contains(t, err.Error(), "Key: value")
	}
}

func TestAppendTrailers(t *testing.T) {
	t.Parallel()

	require.Equal(t, "msg\r\nbody\r\n", appendTrailers("msg\r\nbody\r\n", nil))
	require.Equal(t, "subject\n\nK: 1\nK: 2\n", appendTrailers("subject", []string{"K: 1", "K: 2"}))
	require.Equal(t, "subject\n\nK: 1\n", appendTrailers("subject\n", []string{"K: 1"}))
	require.Equal(t, "subject\n\nK: 1\n", appendTrailers("subject\n\n", []string{"K: 1"}))
	require.Equal(t, "body\r\n\nK: 1\n", appendTrailers("body\r\n", []string{"K: 1"}))
}

func TestCompileExcludeGlobs(t *testing.T) {
	t.Parallel()

	t.Run("star-md", func(t *testing.T) {
		t.Parallel()
		globs, err := compileExcludeGlobs([]string{"*.md"})
		require.NoError(t, err)
		require.True(t, excluded(globs, "a.md"))
		require.True(t, excluded(globs, "docs/a.md"))
		require.False(t, excluded(globs, "a.txt"))
	})
	t.Run("docs-double-star", func(t *testing.T) {
		t.Parallel()
		globs, err := compileExcludeGlobs([]string{"docs/**"})
		require.NoError(t, err)
		require.True(t, excluded(globs, "docs/a/b.txt"))
		require.True(t, excluded(globs, "docs/x"))
	})
	t.Run("double-star-go", func(t *testing.T) {
		t.Parallel()
		globs, err := compileExcludeGlobs([]string{"**/*.go"})
		require.NoError(t, err)
		require.True(t, excluded(globs, "a.go"))
		require.True(t, excluded(globs, "x/y/a.go"))
		require.False(t, excluded(globs, "a.go.txt"))
	})
	t.Run("test-go", func(t *testing.T) {
		t.Parallel()
		globs, err := compileExcludeGlobs([]string{"*_test.go"})
		require.NoError(t, err)
		require.True(t, excluded(globs, "pkg/a_test.go"))
	})
	t.Run("src-star-go", func(t *testing.T) {
		t.Parallel()
		globs, err := compileExcludeGlobs([]string{"src/*.go"})
		require.NoError(t, err)
		require.True(t, excluded(globs, "src/a.go"))
		require.False(t, excluded(globs, "src/x/a.go"))
	})
	t.Run("question", func(t *testing.T) {
		t.Parallel()
		globs, err := compileExcludeGlobs([]string{"a?c.txt"})
		require.NoError(t, err)
		require.True(t, excluded(globs, "abc.txt"))
		require.False(t, excluded(globs, "a/c.txt"))
	})
	t.Run("class", func(t *testing.T) {
		t.Parallel()
		globs, err := compileExcludeGlobs([]string{"[a-c].txt"})
		require.NoError(t, err)
		require.True(t, excluded(globs, "b.txt"))
		require.False(t, excluded(globs, "d.txt"))
	})
	t.Run("negated-class", func(t *testing.T) {
		t.Parallel()
		globs, err := compileExcludeGlobs([]string{"[!a].txt"})
		require.NoError(t, err)
		require.True(t, excluded(globs, "b.txt"))
		require.False(t, excluded(globs, "a.txt"))
	})
	t.Run("invalid", func(t *testing.T) {
		t.Parallel()
		_, err := compileExcludeGlobs([]string{"["})
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid --exclude glob")
	})
}

func TestReadMessage(t *testing.T) {
	t.Parallel()

	t.Run("both-changed", func(t *testing.T) {
		t.Parallel()
		_, err := readMessage("m", "f", true, true)
		require.Error(t, err)
		require.Contains(t, err.Error(), "mutually exclusive")
	})
	t.Run("neither", func(t *testing.T) {
		t.Parallel()
		_, err := readMessage("", "", false, false)
		require.Error(t, err)
		require.Contains(t, err.Error(), "required")
	})
	t.Run("blank-m", func(t *testing.T) {
		t.Parallel()
		_, err := readMessage("   ", "", true, false)
		require.Error(t, err)
		require.Contains(t, err.Error(), "empty")
	})
	t.Run("m-preserved", func(t *testing.T) {
		t.Parallel()
		msg, err := readMessage(" ok ", "", true, false)
		require.NoError(t, err)
		require.Equal(t, " ok ", msg)
	})
	t.Run("missing-file", func(t *testing.T) {
		t.Parallel()
		p := filepath.Join(t.TempDir(), "nope.txt")
		_, err := readMessage("", p, false, true)
		require.Error(t, err)
		require.Contains(t, err.Error(), p)
	})
	t.Run("empty-file", func(t *testing.T) {
		t.Parallel()
		p := filepath.Join(t.TempDir(), "empty.txt")
		require.NoError(t, os.WriteFile(p, []byte(""), 0o644))
		_, err := readMessage("", p, false, true)
		require.Error(t, err)
		require.Contains(t, err.Error(), "empty")
	})
	t.Run("invalid-utf8", func(t *testing.T) {
		t.Parallel()
		p := filepath.Join(t.TempDir(), "bad.txt")
		require.NoError(t, os.WriteFile(p, []byte{0xff, 0xfe}, 0o644))
		_, err := readMessage("", p, false, true)
		require.Error(t, err)
		require.Contains(t, err.Error(), "UTF-8")
	})
	t.Run("crlf-exact", func(t *testing.T) {
		t.Parallel()
		want := "s\r\nb\r\n"
		p := filepath.Join(t.TempDir(), "crlf.txt")
		require.NoError(t, os.WriteFile(p, []byte(want), 0o644))
		msg, err := readMessage("", p, false, true)
		require.NoError(t, err)
		require.Equal(t, want, msg)
	})
}

func TestEnvelopeStaleness(t *testing.T) {
	t.Parallel()

	t.Run("fresh-no-archives", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		p := filepath.Join(dir, "task-a.out")
		require.NoError(t, os.WriteFile(p, []byte("{}"), 0o644))
		stale, _ := envelopeStaleness(p)
		require.False(t, stale)
	})
	t.Run("stamped-filename", func(t *testing.T) {
		t.Parallel()
		p := filepath.Join(t.TempDir(), "task-a.20990101T000000.000000000Z.out")
		require.NoError(t, os.WriteFile(p, []byte("{}"), 0o644))
		stale, _ := envelopeStaleness(p)
		require.True(t, stale)
	})
	t.Run("older-than-archive", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		p := filepath.Join(dir, "task-a.out")
		require.NoError(t, os.WriteFile(p, []byte("{}"), 0o644))
		require.NoError(t, os.WriteFile(filepath.Join(dir,
			"task-a.20210101T000000.000000000Z.out"), []byte("{}"), 0o644))
		old := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
		require.NoError(t, os.Chtimes(p, old, old))
		stale, _ := envelopeStaleness(p)
		require.True(t, stale)
	})
	t.Run("newer-than-archive", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		p := filepath.Join(dir, "task-a.out")
		require.NoError(t, os.WriteFile(p, []byte("{}"), 0o644))
		require.NoError(t, os.WriteFile(filepath.Join(dir,
			"task-a.20210101T000000.000000000Z.out"), []byte("{}"), 0o644))
		newer := time.Date(2022, 1, 1, 0, 0, 0, 0, time.UTC)
		require.NoError(t, os.Chtimes(p, newer, newer))
		stale, _ := envelopeStaleness(p)
		require.False(t, stale)
	})
}
