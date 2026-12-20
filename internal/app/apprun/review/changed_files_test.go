// Tests for the changed_files envelope computation: real git repositories
// under t.TempDir(), no sleeps, no process-env mutation.
package review

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// gitRun runs one git command in dir and fails the test on a non-zero exit.
func gitRun(t *testing.T, dir string, args ...string) string {
	t.Helper()
	out, err := EvidenceGit(context.Background(), dir, args...)
	require.NoError(t, err, "git %v", args)
	return out
}

// initGitRepo creates a repo with main as the initial branch and local
// user identity, and returns its path.
func initGitRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	gitRun(t, dir, "init", "--initial-branch=main")
	gitRun(t, dir, "config", "user.email", "test@example.com")
	gitRun(t, dir, "config", "user.name", "Test")
	return dir
}

// requireChangedFiles asserts the exact expected set of changed files.
func requireChangedFiles(t *testing.T, got []ChangedFile, want []ChangedFile) {
	t.Helper()
	require.Equal(t, want, got)
}

func TestChangedFilesBetween_Statuses(t *testing.T) {
	dir := initGitRepo(t)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "edit.txt"), []byte("one\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "delete.txt"), []byte("bye\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "rename_old.txt"), []byte("moving\n"), 0o644))
	gitRun(t, dir, "add", ".")
	gitRun(t, dir, "commit", "-m", "initial")

	before := ReadGitSnapshot(context.Background(), dir)
	require.True(t, before.OK)

	require.NoError(t, os.WriteFile(filepath.Join(dir, "edit.txt"), []byte("two\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "new.txt"), []byte("fresh\n"), 0o644))
	require.NoError(t, os.Remove(filepath.Join(dir, "delete.txt")))
	gitRun(t, dir, "mv", "rename_old.txt", "rename_new.txt")

	after := ReadGitSnapshot(context.Background(), dir)
	require.True(t, after.OK)

	files := ChangedFilesBetween(context.Background(), before, after, dir)
	requireChangedFiles(t, files, []ChangedFile{
		{Path: "delete.txt", Status: "deleted"},
		{Path: "edit.txt", Status: "modified"},
		{Path: "new.txt", Status: "added"},
		{Path: "rename_new.txt", Status: "renamed", From: "rename_old.txt"},
	})
	// No absolute prefix, no " => " pseudo-path anywhere.
	for _, f := range files {
		require.False(t, filepath.IsAbs(f.Path), f.Path)
		require.NotContains(t, f.Path, " => ")
	}
}

func TestChangedFiles_EmptyAndAttach(t *testing.T) {
	dir := initGitRepo(t)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "a.txt"), []byte("a\n"), 0o644))
	gitRun(t, dir, "add", ".")
	gitRun(t, dir, "commit", "-m", "initial")

	before := ReadGitSnapshot(context.Background(), dir)
	after := ReadGitSnapshot(context.Background(), dir)
	files := ChangedFilesBetween(context.Background(), before, after, dir)
	require.NotNil(t, files)
	require.Empty(t, files)

	basis := &ReviewBasis{WorkingDir: dir, Before: before}
	bl := CaptureChangedFilesBaseline(context.Background(), dir, basis)
	r := &RunResult{}
	bl.AttachTo(context.Background(), r)
	require.NotNil(t, r.ChangedFiles)
	require.Len(t, *r.ChangedFiles, 0)
	require.False(t, r.ChangedFilesTruncated)
	require.Zero(t, r.ChangedFilesTotal)

	raw, err := json.Marshal(r)
	require.NoError(t, err)
	require.Contains(t, string(raw), `"changed_files":[]`)
	require.NotContains(t, string(raw), "changed_files_total")
}

func TestChangedFiles_Unavailable(t *testing.T) {
	dir := t.TempDir() // not a git repo
	bl := ChangedFilesBaseline{Dir: dir, Before: ReadGitSnapshot(context.Background(), dir)}
	r := &RunResult{}
	bl.AttachTo(context.Background(), r)
	require.Nil(t, r.ChangedFiles)
	require.Len(t, r.Warnings, 1)
	require.Contains(t, r.Warnings[0], "changed_files")

	raw, err := json.Marshal(r)
	require.NoError(t, err)
	require.NotContains(t, string(raw), `"changed_files"`)
}

// A canceled or timed-out run still reports what it changed: the run-end
// snapshot must not inherit the run's cancelled context.
func TestChangedFiles_CanceledRunStillReports(t *testing.T) {
	dir := initGitRepo(t)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "a.txt"), []byte("one\n"), 0o644))
	gitRun(t, dir, "add", ".")
	gitRun(t, dir, "commit", "-m", "initial")
	bl := ChangedFilesBaseline{Dir: dir, Before: ReadGitSnapshot(context.Background(), dir)}
	require.NoError(t, os.WriteFile(filepath.Join(dir, "a.txt"), []byte("two\n"), 0o644))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r := &RunResult{}
	bl.AttachTo(ctx, r)
	require.NotNil(t, r.ChangedFiles, "a cancelled run still reports its changes")
	require.Equal(t, []ChangedFile{{Path: "a.txt", Status: "modified"}}, *r.ChangedFiles)
	require.Empty(t, r.Warnings)
}

func TestChangedFiles_LimitTruncation(t *testing.T) {
	dir := initGitRepo(t)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "tracked.txt"), []byte("x\n"), 0o644))
	gitRun(t, dir, "add", ".")
	gitRun(t, dir, "commit", "-m", "initial")

	before := ReadGitSnapshot(context.Background(), dir)
	for i := 1; i <= 501; i++ {
		name := fmt.Sprintf("f-%04d.txt", i)
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("x\n"), 0o644))
	}
	after := ReadGitSnapshot(context.Background(), dir)
	require.True(t, after.OK)

	files := ChangedFilesBetween(context.Background(), before, after, dir)
	require.Len(t, files, 501)

	bl := ChangedFilesBaseline{Dir: dir, Before: before}
	r := &RunResult{}
	bl.AttachTo(context.Background(), r)
	require.NotNil(t, r.ChangedFiles)
	require.Len(t, *r.ChangedFiles, ChangedFilesLimit)
	require.True(t, r.ChangedFilesTruncated)
	require.Equal(t, 501, r.ChangedFilesTotal)

	raw, err := json.Marshal(r)
	require.NoError(t, err)
	require.Contains(t, string(raw), `"changed_files_truncated":true`)
	require.Contains(t, string(raw), `"changed_files_total":501`)
}

func TestChangedFilesBetween_SubdirectoryWorkingDir(t *testing.T) {
	dir := initGitRepo(t)
	sub := filepath.Join(dir, "pkg", "inner")
	require.NoError(t, os.MkdirAll(sub, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(sub, "old.txt"), []byte("one\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "root.txt"), []byte("root\n"), 0o644))
	gitRun(t, dir, "add", ".")
	gitRun(t, dir, "commit", "-m", "initial")

	// Snapshots are read from the SUBDIRECTORY, like a run whose working
	// directory sits inside the repo.
	before := ReadGitSnapshot(context.Background(), sub)
	require.True(t, before.OK)
	require.NoError(t, os.WriteFile(filepath.Join(sub, "old.txt"), []byte("two\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(sub, "inner_new.txt"), []byte("n\n"), 0o644))
	after := ReadGitSnapshot(context.Background(), sub)
	require.True(t, after.OK)

	files := ChangedFilesBetween(context.Background(), before, after, sub)
	require.NotEmpty(t, files)
	for _, f := range files {
		require.False(t, strings.Contains(f.Path, "pkg"+string(filepath.Separator)) || filepath.IsAbs(f.Path),
			"path must be relative to the subdirectory, got %q", f.Path)
	}
	got := map[string]ChangedFile{}
	for _, f := range files {
		got[f.Path] = f
	}
	require.Contains(t, got, "old.txt")
	require.Equal(t, "modified", got["old.txt"].Status)
	require.Contains(t, got, "inner_new.txt")
	require.Equal(t, "added", got["inner_new.txt"].Status)
}

func TestCaptureChangedFilesBaseline(t *testing.T) {
	dir := initGitRepo(t)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "a.txt"), []byte("a\n"), 0o644))
	gitRun(t, dir, "add", ".")
	gitRun(t, dir, "commit", "-m", "initial")

	before := ReadGitSnapshot(context.Background(), dir)
	require.True(t, before.OK)

	// Non-nil basis for the same dir: reuse, no re-read.
	bl := CaptureChangedFilesBaseline(context.Background(), dir, &ReviewBasis{WorkingDir: dir, Before: before})
	require.Equal(t, before, bl.Before)
	require.Equal(t, dir, bl.Dir)

	// Nil basis: fresh read is OK.
	bl = CaptureChangedFilesBaseline(context.Background(), dir, nil)
	require.True(t, bl.Before.OK)

	// Empty dir: unavailable snapshot.
	bl = CaptureChangedFilesBaseline(context.Background(), "", nil)
	require.False(t, bl.Before.OK)
}

func TestReadGitSnapshot_Renames(t *testing.T) {
	dir := initGitRepo(t)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "old.txt"), []byte("x\n"), 0o644))
	gitRun(t, dir, "add", ".")
	gitRun(t, dir, "commit", "-m", "initial")

	gitRun(t, dir, "mv", "old.txt", "new.txt")
	snap := ReadGitSnapshot(context.Background(), dir)
	require.True(t, snap.OK)
	require.Equal(t, "old.txt", snap.Renames["new.txt"])
	require.Contains(t, snap.Status["new.txt"], "R")
}
