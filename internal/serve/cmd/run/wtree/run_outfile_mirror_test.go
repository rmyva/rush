// Tests for the --out/--err file mirror (run_outfile_mirror.go): pure
// path resolution, live streaming into the named files, the synthesized
// empty-stdout envelope, and archive-before-truncate semantics.
package wtree

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

// outFilesTestCmd builds a bare command carrying only the --out/--err
// string flags the resolver reads.
func outFilesTestCmd(t *testing.T, out, errFlag string) *cobra.Command {
	t.Helper()
	c := &cobra.Command{}
	c.Flags().String("out", "", "")
	c.Flags().String("err", "", "")
	require.NoError(t, c.Flags().Set("out", out))
	require.NoError(t, c.Flags().Set("err", errFlag))
	return c
}

// streamMirrorTestMu serializes tests that swap the process-global
// os.Stdout/os.Stderr.
var streamMirrorTestMu sync.Mutex

func TestResolveOutFiles(t *testing.T) {
	t.Parallel()
	t.Run("both empty returns nil", func(t *testing.T) {
		t.Parallel()
		o, err := ResolveOutFiles(outFilesTestCmd(t, "", ""))
		require.NoError(t, err)
		require.Nil(t, o)
	})
	t.Run("missing parent dir refused", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		target := filepath.Join(dir, "missing", "out.txt")
		o, err := ResolveOutFiles(outFilesTestCmd(t, target, ""))
		require.Error(t, err)
		require.Nil(t, o)
		require.Contains(t, err.Error(), "--out")
		require.Contains(t, err.Error(), "does not exist")
		_, statErr := os.Stat(target)
		require.True(t, os.IsNotExist(statErr))
	})
	t.Run("directory target refused", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		_, err := ResolveOutFiles(outFilesTestCmd(t, dir, ""))
		require.Error(t, err)
		require.Contains(t, err.Error(), "directory")
	})
	t.Run("same file refused", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		p := filepath.Join(dir, "both.txt")
		_, err := ResolveOutFiles(outFilesTestCmd(t, p, p))
		require.Error(t, err)
		require.Contains(t, err.Error(), "same file")
	})
}

// TestResolveOutFiles_Chdir splits the two chdir-dependent cases out of
// the parallel resolver test: changing the process cwd cannot run in
// parallel with other tests.
func TestResolveOutFiles_Chdir(t *testing.T) {
	t.Run("same file refused relative vs absolute spelling", func(t *testing.T) {
		dir := t.TempDir()
		oldWd, err := os.Getwd()
		require.NoError(t, err)
		require.NoError(t, os.Chdir(dir))
		t.Cleanup(func() { _ = os.Chdir(oldWd) })
		_, err = ResolveOutFiles(outFilesTestCmd(t, "same.txt", filepath.Join(dir, "same.txt")))
		require.Error(t, err)
		require.Contains(t, err.Error(), "same file")
	})
	t.Run("relative path resolves against cwd", func(t *testing.T) {
		dir := t.TempDir()
		sub := filepath.Join(dir, "sub")
		require.NoError(t, os.Mkdir(sub, 0o755))
		oldWd, err := os.Getwd()
		require.NoError(t, err)
		require.NoError(t, os.Chdir(dir))
		t.Cleanup(func() { _ = os.Chdir(oldWd) })
		o, err := ResolveOutFiles(outFilesTestCmd(t, "sub/out.txt", ""))
		require.NoError(t, err)
		require.NotNil(t, o)
		require.Equal(t, filepath.Join(sub, "out.txt"), o.outPath)
		_, statErr := os.Stat(filepath.Join(sub, "out.txt"))
		require.True(t, os.IsNotExist(statErr))
	})
}

func TestResolveOutFiles_ParallelCases(t *testing.T) {
	t.Parallel()
	t.Run("two distinct paths resolve without creating files", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		out := filepath.Join(dir, "a.out")
		errF := filepath.Join(dir, "b.err")
		o, err := ResolveOutFiles(outFilesTestCmd(t, out, errF))
		require.NoError(t, err)
		require.Equal(t, out, o.outPath)
		require.Equal(t, errF, o.errPath)
		_, statErr := os.Stat(out)
		require.True(t, os.IsNotExist(statErr))
		_, statErr = os.Stat(errF)
		require.True(t, os.IsNotExist(statErr))
	})
}

func TestOutFiles_StreamsLiveAndSynthesizesEnvelope(t *testing.T) {
	streamMirrorTestMu.Lock()
	defer streamMirrorTestMu.Unlock()

	t.Run("streams both files live", func(t *testing.T) {
		dir := t.TempDir()
		out := filepath.Join(dir, "out.txt")
		errF := filepath.Join(dir, "err.txt")
		o, err := ResolveOutFiles(outFilesTestCmd(t, out, errF))
		require.NoError(t, err)
		origOut, origErr := os.Stdout, os.Stderr
		require.NoError(t, o.Start())
		defer o.Finish("lane-a", "end_turn", 0, true)
		_, err = os.Stdout.WriteString("hello\n")
		require.NoError(t, err)
		_, err = os.Stderr.WriteString("oops\n")
		require.NoError(t, err)
		// Live streaming: the file already holds the bytes BEFORE Finish.
		require.Eventually(t, func() bool {
			bts, err := os.ReadFile(out)
			return err == nil && string(bts) == "hello\n"
		}, 2*time.Second, 10*time.Millisecond)
		require.Eventually(t, func() bool {
			bts, err := os.ReadFile(errF)
			return err == nil && string(bts) == "oops\n"
		}, 2*time.Second, 10*time.Millisecond)
		o.Finish("lane-a", "end_turn", 0, true)
		bts, err := os.ReadFile(out)
		require.NoError(t, err)
		require.Equal(t, "hello\n", string(bts))
		bts, err = os.ReadFile(errF)
		require.NoError(t, err)
		require.Equal(t, "oops\n", string(bts))
		require.Same(t, origOut, os.Stdout)
		require.Same(t, origErr, os.Stderr)
		matches, err := filepath.Glob(filepath.Join(dir, "out.*.txt"))
		require.NoError(t, err)
		require.Empty(t, matches)
	})
	t.Run("empty stdout synthesizes envelope and archives previous out", func(t *testing.T) {
		dir := t.TempDir()
		out := filepath.Join(dir, "out.txt")
		errF := filepath.Join(dir, "err.txt")
		require.NoError(t, os.WriteFile(out, []byte("prev envelope"), 0o644))
		require.NoError(t, os.WriteFile(errF, []byte("old stderr"), 0o644))
		o, err := ResolveOutFiles(outFilesTestCmd(t, out, errF))
		require.NoError(t, err)
		origOut, origErr := os.Stdout, os.Stderr
		require.NoError(t, o.Start())
		_, err = os.Stderr.WriteString("boom line")
		require.NoError(t, err)
		defer o.Finish("lane-a", "end_turn", 7, true)
		o.Finish("lane-a", "end_turn", 7, true)
		require.NoError(t, err)
		bts, err := os.ReadFile(out)
		require.NoError(t, err)
		var env map[string]any
		require.NoError(t, json.Unmarshal(bts, &env))
		require.Equal(t, "end_turn", env["exit_reason"])
		require.Equal(t, float64(7), env["exit_code"])
		require.Contains(t, env["stderr_tail"], "boom line")
		require.Equal(t, "lane-a", env["session_id"])
		require.Equal(t, true, env["synthesized"])
		require.Same(t, origOut, os.Stdout)
		require.Same(t, origErr, os.Stderr)
		matches, err := filepath.Glob(filepath.Join(dir, "out.*.txt"))
		require.NoError(t, err)
		require.Len(t, matches, 1)
		arch, err := os.ReadFile(matches[0])
		require.NoError(t, err)
		require.Equal(t, "prev envelope", string(arch))
		bts, err = os.ReadFile(errF)
		require.NoError(t, err)
		require.Equal(t, "boom line", string(bts))
	})
	t.Run("non-empty stdout is never replaced by synthesized", func(t *testing.T) {
		dir := t.TempDir()
		out := filepath.Join(dir, "out.txt")
		o, err := ResolveOutFiles(outFilesTestCmd(t, out, ""))
		require.NoError(t, err)
		origOut, origErr := os.Stdout, os.Stderr
		require.NoError(t, o.Start())
		defer o.Finish("lane-a", "error", 1, true)
		payload := `{"exit_reason":"end_turn","final_text":"real"}`
		_, err = os.Stdout.WriteString(payload)
		require.NoError(t, err)
		o.Finish("lane-a", "error", 1, true)
		require.Same(t, origOut, os.Stdout)
		require.Same(t, origErr, os.Stderr)
		bts, err := os.ReadFile(out)
		require.NoError(t, err)
		require.Equal(t, payload, string(bts))
		require.NotContains(t, string(bts), "synthesized")
	})
	t.Run("only --out still captures stderr tail", func(t *testing.T) {
		dir := t.TempDir()
		out := filepath.Join(dir, "out.txt")
		o, err := ResolveOutFiles(outFilesTestCmd(t, out, ""))
		require.NoError(t, err)
		origOut, origErr := os.Stdout, os.Stderr
		require.NoError(t, o.Start())
		defer o.Finish("lane-b", "", 0, false)
		_, err = os.Stderr.WriteString("tail note")
		require.NoError(t, err)
		o.Finish("lane-b", "", 0, false)
		require.Same(t, origOut, os.Stdout)
		require.Same(t, origErr, os.Stderr)
		bts, err := os.ReadFile(out)
		require.NoError(t, err)
		var env map[string]any
		require.NoError(t, json.Unmarshal(bts, &env))
		require.Equal(t, "no_output", env["exit_reason"])
		require.Equal(t, float64(0), env["exit_code"])
		require.Equal(t, "tail note", env["stderr_tail"])
		require.Equal(t, "lane-b", env["session_id"])
		require.Equal(t, true, env["synthesized"])
	})
}

func TestOutFiles_OnlyErrMirrorsStderr(t *testing.T) {
	streamMirrorTestMu.Lock()
	defer streamMirrorTestMu.Unlock()
	dir := t.TempDir()
	errF := filepath.Join(dir, "err.txt")
	o, err := ResolveOutFiles(outFilesTestCmd(t, "", errF))
	require.NoError(t, err)
	require.Empty(t, o.outPath)
	origOut, origErr := os.Stdout, os.Stderr
	require.NoError(t, o.Start())
	defer o.Finish("x", "end_turn", 0, true)
	_, err = os.Stderr.WriteString("e1\n")
	require.NoError(t, err)
	o.Finish("x", "end_turn", 0, true)
	bts, err := os.ReadFile(errF)
	require.NoError(t, err)
	require.Equal(t, "e1\n", string(bts))
	matches, err := filepath.Glob(filepath.Join(dir, "*"))
	require.NoError(t, err)
	require.Len(t, matches, 1)
	require.True(t, strings.HasSuffix(matches[0], "err.txt"))
	require.Same(t, origOut, os.Stdout)
	require.Same(t, origErr, os.Stderr)
}

func TestOutFiles_NilReceiverIsNoop(t *testing.T) {
	t.Parallel()
	var o *OutFiles
	require.NoError(t, o.Start())
	o.Finish("x", "end_turn", 0, true)
}

// Revert-check: lose the error slot of the stderr pump and a full disk panics
// the whole run instead of printing a warning.
func TestOutFilesPumpSurvivesAFailedWrite(t *testing.T) {
	t.Parallel()
	closed, err := os.CreateTemp(t.TempDir(), "err-*")
	require.NoError(t, err)
	require.NoError(t, closed.Close())
	r, w, err := os.Pipe()
	require.NoError(t, err)
	o := &OutFiles{}
	done := make(chan struct{})
	go o.pump(r, nil, closed, nil, done, nil, &o.errWriteErr)
	_, err = w.WriteString("line\n")
	require.NoError(t, err)
	require.NoError(t, w.Close())
	<-done
	require.Error(t, o.errWriteErr)
}
