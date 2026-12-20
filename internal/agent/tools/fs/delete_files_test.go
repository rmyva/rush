package fs

// Each test names what it must catch if reverted: containment against
// symlinked parents and 8.3 short-name spellings, .git (dir or worktree
// pointer file), the data dir, RUSH_FORBID_WRITES (raw and resolved),
// all-or-nothing validation, the single whole-call permission gate, and
// the symlink-final-element rule (remove the link, never the target).

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/agent/tools/toolcore"
	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/stretchr/testify/require"
)

// deleteFilesDenyService refuses every permission request so the whole-call
// gate in NewDeleteFilesTool takes its denial branch.
type deleteFilesDenyService struct {
	permission.Service
}

func (m *deleteFilesDenyService) Request(ctx context.Context, req permission.CreatePermissionRequest) (bool, error) {
	return false, nil
}

type deleteFilesAllowService struct {
	permission.Service
}

func (m *deleteFilesAllowService) Request(ctx context.Context, req permission.CreatePermissionRequest) (bool, error) {
	return true, nil
}

func deleteFilesCtx() context.Context {
	return context.WithValue(context.Background(), toolcore.SessionIDContextKey, "sess-delete-files")
}

func deleteFilesRun(t *testing.T, tool fantasy.AgentTool, params DeleteFilesParams) (fantasy.ToolResponse, error) {
	t.Helper()
	raw, err := json.Marshal(params)
	require.NoError(t, err)
	return tool.Run(deleteFilesCtx(), fantasy.ToolCall{ID: "t1", Name: DeleteFilesToolName, Input: string(raw)})
}

func deleteFilesMeta(t *testing.T, resp fantasy.ToolResponse) DeleteFilesResponseMetadata {
	t.Helper()
	var meta DeleteFilesResponseMetadata
	if resp.Metadata != "" {
		require.NoError(t, json.Unmarshal([]byte(resp.Metadata), &meta))
	}
	return meta
}

func TestDeleteFilesRemovesInTreeFile(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "gone.txt"), []byte("gone"), 0o644))

	tool := NewDeleteFilesTool(&deleteFilesAllowService{}, dir, "")
	resp, err := deleteFilesRun(t, tool, DeleteFilesParams{Paths: []string{"gone.txt"}})
	require.NoError(t, err)
	require.False(t, resp.IsError)

	_, statErr := os.Stat(filepath.Join(dir, "gone.txt"))
	require.True(t, os.IsNotExist(statErr))
	meta := deleteFilesMeta(t, resp)
	require.Equal(t, []string{"gone.txt"}, meta.DeletedFiles)
	require.Contains(t, resp.Content, "deleted gone.txt")
}

func TestDeleteFilesAbsentPathIsNotAnError(t *testing.T) {
	dir := t.TempDir()
	tool := NewDeleteFilesTool(&deleteFilesAllowService{}, dir, "")
	resp, err := deleteFilesRun(t, tool, DeleteFilesParams{Paths: []string{"nope.txt"}})
	require.NoError(t, err)
	require.False(t, resp.IsError)
	require.Contains(t, resp.Content, "absent nope.txt")
	require.Empty(t, deleteFilesMeta(t, resp).DeletedFiles)
}

func TestDeleteFilesRemovesEmptyDirectory(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(dir, "empty"), 0o755))
	tool := NewDeleteFilesTool(&deleteFilesAllowService{}, dir, "")
	resp, err := deleteFilesRun(t, tool, DeleteFilesParams{Paths: []string{"empty"}})
	require.NoError(t, err)
	require.False(t, resp.IsError)
	_, statErr := os.Stat(filepath.Join(dir, "empty"))
	require.True(t, os.IsNotExist(statErr))
	require.Equal(t, []string{"empty"}, deleteFilesMeta(t, resp).DeletedFiles)
}

func TestDeleteFilesNonEmptyDirRefusedWithoutRecursive(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(dir, "tree"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "tree", "inner.txt"), []byte("x"), 0o644))
	tool := NewDeleteFilesTool(&deleteFilesAllowService{}, dir, "")

	resp, err := deleteFilesRun(t, tool, DeleteFilesParams{Paths: []string{"tree"}})
	require.NoError(t, err)
	require.True(t, resp.IsError)
	require.FileExists(t, filepath.Join(dir, "tree", "inner.txt"))
	require.Contains(t, resp.Content, "not_empty")

	resp, err = deleteFilesRun(t, tool, DeleteFilesParams{Paths: []string{"tree"}, Recursive: true})
	require.NoError(t, err)
	require.False(t, resp.IsError)
	_, statErr := os.Stat(filepath.Join(dir, "tree", "inner.txt"))
	require.True(t, os.IsNotExist(statErr))
	require.Equal(t, []string{"tree"}, deleteFilesMeta(t, resp).DeletedFiles)
}

func TestDeleteFilesOutOfTreeAbsolutePathRefused(t *testing.T) {
	dir := t.TempDir()
	outside := t.TempDir()
	outsideFile := filepath.Join(outside, "outside.txt")
	require.NoError(t, os.WriteFile(outsideFile, []byte("keep"), 0o644))

	tool := NewDeleteFilesTool(&deleteFilesAllowService{}, dir, "")
	resp, err := deleteFilesRun(t, tool, DeleteFilesParams{Paths: []string{outsideFile}})
	require.NoError(t, err)
	require.True(t, resp.IsError)
	require.Contains(t, resp.Content, "outside_worktree")
	require.FileExists(t, outsideFile)
	require.Empty(t, deleteFilesMeta(t, resp).DeletedFiles)
}

func TestDeleteFilesDotDotEscapeRefused(t *testing.T) {
	parent := t.TempDir()
	dir := filepath.Join(parent, "work")
	require.NoError(t, os.Mkdir(dir, 0o755))
	outside := filepath.Join(parent, "outside.txt")
	require.NoError(t, os.WriteFile(outside, []byte("keep"), 0o644))

	tool := NewDeleteFilesTool(&deleteFilesAllowService{}, dir, "")
	resp, err := deleteFilesRun(t, tool, DeleteFilesParams{Paths: []string{"../outside.txt"}})
	require.NoError(t, err)
	require.True(t, resp.IsError)
	require.Contains(t, resp.Content, "outside_worktree")
	require.FileExists(t, outside)
}

func TestDeleteFilesSymlinkedParentEscapingTreeRefused(t *testing.T) {
	dir := t.TempDir()
	outside := t.TempDir()
	outsideFile := filepath.Join(outside, "file.txt")
	require.NoError(t, os.WriteFile(outsideFile, []byte("outside"), 0o644))
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "w"), 0o755))
	if err := os.Symlink(outside, filepath.Join(dir, "w", "link")); err != nil {
		t.Skipf("skipping: symlink creation unavailable: %v", err)
	}

	tool := NewDeleteFilesTool(&deleteFilesAllowService{}, dir, "")
	resp, err := deleteFilesRun(t, tool, DeleteFilesParams{Paths: []string{filepath.Join("w", "link", "file.txt")}})
	require.NoError(t, err)
	require.True(t, resp.IsError)
	require.Contains(t, resp.Content, "outside_worktree")
	require.FileExists(t, outsideFile)
}

func TestDeleteFilesSymlinkInsideRemovedAsLinkNotTarget(t *testing.T) {
	dir := t.TempDir()
	outside := t.TempDir()
	target := filepath.Join(outside, "target.txt")
	require.NoError(t, os.WriteFile(target, []byte("precious"), 0o644))
	link := filepath.Join(dir, "link.txt")
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("skipping: symlink creation unavailable: %v", err)
	}

	tool := NewDeleteFilesTool(&deleteFilesAllowService{}, dir, "")
	resp, err := deleteFilesRun(t, tool, DeleteFilesParams{Paths: []string{"link.txt"}})
	require.NoError(t, err)
	require.False(t, resp.IsError)

	_, linkErr := os.Lstat(link)
	require.True(t, os.IsNotExist(linkErr), "the link itself must be removed")
	got, readErr := os.ReadFile(target)
	require.NoError(t, readErr)
	require.Equal(t, "precious", string(got))
}

func TestDeleteFilesGitPathsRefused(t *testing.T) {
	dir := t.TempDir()
	cmd := platform.Command(t.Context(), "git", "init")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GIT_OPTIONAL_LOCKS=0")
	require.NoError(t, cmd.Run())
	require.NoError(t, os.WriteFile(filepath.Join(dir, ".git", "config"), []byte("x"), 0o644))

	tool := NewDeleteFilesTool(&deleteFilesAllowService{}, dir, "")
	resp, err := deleteFilesRun(t, tool, DeleteFilesParams{Paths: []string{filepath.Join(".git", "config")}})
	require.NoError(t, err)
	require.True(t, resp.IsError)
	require.Contains(t, resp.Content, "git")
	require.FileExists(t, filepath.Join(dir, ".git", "config"))
}

func TestDeleteFilesWorktreeGitPointerFileRefused(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(dir, "wt"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "wt", ".git"), []byte("gitdir: elsewhere"), 0o644))

	tool := NewDeleteFilesTool(&deleteFilesAllowService{}, dir, "")
	resp, err := deleteFilesRun(t, tool, DeleteFilesParams{Paths: []string{"wt/.git"}})
	require.NoError(t, err)
	require.True(t, resp.IsError)
	require.Contains(t, resp.Content, "git")
	require.FileExists(t, filepath.Join(dir, "wt", ".git"))
}

func TestDeleteFilesProtectedPathRefused(t *testing.T) {
	dir := t.TempDir()
	prot := filepath.Join(dir, "prot.txt")
	require.NoError(t, os.WriteFile(prot, []byte("keep"), 0o644))
	t.Setenv(toolcore.ForbiddenWritesEnv, prot)

	tool := NewDeleteFilesTool(&deleteFilesAllowService{}, dir, "")
	resp, err := deleteFilesRun(t, tool, DeleteFilesParams{Paths: []string{"prot.txt"}})
	require.NoError(t, err)
	require.True(t, resp.IsError)
	require.Contains(t, resp.Content, "protected")
	require.FileExists(t, prot)
}

func TestDeleteFilesProtectedResolvedThroughSubSymlinkRefused(t *testing.T) {
	dir := t.TempDir()
	realDir := filepath.Join(dir, "real")
	require.NoError(t, os.Mkdir(realDir, 0o755))
	prot := filepath.Join(realDir, "prot.txt")
	require.NoError(t, os.WriteFile(prot, []byte("keep"), 0o644))
	require.NoError(t, os.Mkdir(filepath.Join(dir, "sub"), 0o755))
	if err := os.Symlink(realDir, filepath.Join(dir, "sub", "link")); err != nil {
		t.Skipf("skipping: symlink creation unavailable: %v", err)
	}
	long, err := filepath.EvalSymlinks(prot)
	require.NoError(t, err)
	t.Setenv(toolcore.ForbiddenWritesEnv, long)

	tool := NewDeleteFilesTool(&deleteFilesAllowService{}, dir, "")
	resp, err := deleteFilesRun(t, tool, DeleteFilesParams{Paths: []string{filepath.Join("sub", "link", "prot.txt")}})
	require.NoError(t, err)
	require.True(t, resp.IsError)
	require.Contains(t, resp.Content, "protected")
	require.FileExists(t, prot)
}

func TestDeleteFilesDataDirRefused(t *testing.T) {
	dir := t.TempDir()
	dataDir := filepath.Join(dir, ".rush")
	require.NoError(t, os.Mkdir(dataDir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, "x.txt"), []byte("x"), 0o644))

	tool := NewDeleteFilesTool(&deleteFilesAllowService{}, dir, dataDir)
	resp, err := deleteFilesRun(t, tool, DeleteFilesParams{Paths: []string{".rush/x.txt"}})
	require.NoError(t, err)
	require.True(t, resp.IsError)
	require.Contains(t, resp.Content, "data_dir")
	require.FileExists(t, filepath.Join(dataDir, "x.txt"))
}

func TestDeleteFilesWorktreeRootRefused(t *testing.T) {
	dir := t.TempDir()
	tool := NewDeleteFilesTool(&deleteFilesAllowService{}, dir, "")
	resp, err := deleteFilesRun(t, tool, DeleteFilesParams{Paths: []string{"."}})
	require.NoError(t, err)
	require.True(t, resp.IsError)
	require.Contains(t, resp.Content, "worktree_root")
}

func TestDeleteFilesEmptyPathRefused(t *testing.T) {
	dir := t.TempDir()
	tool := NewDeleteFilesTool(&deleteFilesAllowService{}, dir, "")
	resp, err := deleteFilesRun(t, tool, DeleteFilesParams{Paths: []string{""}})
	require.NoError(t, err)
	require.True(t, resp.IsError)
	require.Contains(t, resp.Content, "empty")
}

func TestDeleteFilesAllOrNothingNothingDeleted(t *testing.T) {
	parent := t.TempDir()
	dir := filepath.Join(parent, "work")
	require.NoError(t, os.Mkdir(dir, 0o755))
	good := filepath.Join(dir, "good.txt")
	require.NoError(t, os.WriteFile(good, []byte("good"), 0o644))
	outside := filepath.Join(parent, "outside.txt")
	require.NoError(t, os.WriteFile(outside, []byte("keep"), 0o644))

	tool := NewDeleteFilesTool(&deleteFilesAllowService{}, dir, "")
	resp, err := deleteFilesRun(t, tool, DeleteFilesParams{Paths: []string{"good.txt", "../outside.txt"}})
	require.NoError(t, err)
	require.True(t, resp.IsError)
	require.Contains(t, resp.Content, "../outside.txt")
	require.FileExists(t, good)
	require.FileExists(t, outside)
	require.Empty(t, deleteFilesMeta(t, resp).DeletedFiles)
}

func TestDeleteFilesPermissionDeniedDeletesNothing(t *testing.T) {
	dir := t.TempDir()
	files := []string{"a.txt", "b.txt"}
	for _, f := range files {
		require.NoError(t, os.WriteFile(filepath.Join(dir, f), []byte(f), 0o644))
	}

	tool := NewDeleteFilesTool(&deleteFilesDenyService{}, dir, "")
	resp, err := deleteFilesRun(t, tool, DeleteFilesParams{Paths: files})
	require.NoError(t, err)
	require.True(t, resp.IsError)
	require.True(t, resp.StopTurn)
	require.Contains(t, resp.Content, "User denied permission")
	for _, f := range files {
		require.FileExists(t, filepath.Join(dir, f))
	}
	require.Empty(t, deleteFilesMeta(t, resp).DeletedFiles)
}

func TestDeleteFilesCapOfOneHundredPaths(t *testing.T) {
	dir := t.TempDir()
	paths := make([]string, DeleteFilesMaxPaths+1)
	for i := range paths {
		paths[i] = "f.txt"
	}
	require.NoError(t, os.WriteFile(filepath.Join(dir, "f.txt"), []byte("x"), 0o644))

	tool := NewDeleteFilesTool(&deleteFilesAllowService{}, dir, "")
	resp, err := deleteFilesRun(t, tool, DeleteFilesParams{Paths: paths})
	require.NoError(t, err)
	require.True(t, resp.IsError)
	require.Contains(t, resp.Content, "maximum")
	require.FileExists(t, filepath.Join(dir, "f.txt"))
}

func TestDeleteFilesRefusalReasonsMapping(t *testing.T) {
	dir := t.TempDir()
	targets, refusals, err := resolveDeleteTargets(deleteFilesCtx(), dir, "", []string{"", "."}, false)
	require.NoError(t, err)
	require.Empty(t, targets)
	require.Len(t, refusals, 2)
	require.Equal(t, "empty", refusals[0].Reason)
	require.Equal(t, 0, refusals[0].Index)
	require.Equal(t, "worktree_root", refusals[1].Reason)
	require.Equal(t, 1, refusals[1].Index)
}

// TestDeleteFilesNestedGitInteriorRefused pins that ANY .git component is off
// limits: the interior of a nested repository (or a submodule gitdir) is not
// just guarded by the final element's name. Revert-check: checking only the
// tree's own .git and the final element lets sub/.git/config be deleted.
func TestDeleteFilesNestedGitInteriorRefused(t *testing.T) {
	dir := t.TempDir()
	nested := filepath.Join(dir, "sub", ".git")
	require.NoError(t, os.MkdirAll(nested, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(nested, "config"), []byte("x"), 0o644))

	tool := NewDeleteFilesTool(&deleteFilesAllowService{}, dir, "")
	for _, p := range []string{"sub/.git/config", "sub/.git"} {
		resp, err := deleteFilesRun(t, tool, DeleteFilesParams{Paths: []string{p}, Recursive: true})
		require.NoError(t, err)
		require.True(t, resp.IsError, p)
		require.Contains(t, resp.Content, "git", p)
		require.FileExists(t, filepath.Join(nested, "config"), p)
		require.Empty(t, deleteFilesMeta(t, resp).DeletedFiles, p)
	}
}

// TestDeleteFilesDataDirInsideTargetRefused pins that a recursive delete of a
// directory that CONTAINS the data directory is refused, not only a path
// inside it. Revert-check: dropping the containment test lets "tmp" go.
func TestDeleteFilesDataDirInsideTargetRefused(t *testing.T) {
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "tmp", "data")
	require.NoError(t, os.MkdirAll(dataDir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, "keep.db"), []byte("x"), 0o644))

	tool := NewDeleteFilesTool(&deleteFilesAllowService{}, dir, dataDir)
	resp, err := deleteFilesRun(t, tool, DeleteFilesParams{Paths: []string{"tmp"}, Recursive: true})
	require.NoError(t, err)
	require.True(t, resp.IsError)
	require.Contains(t, resp.Content, "data_dir")
	require.FileExists(t, filepath.Join(dataDir, "keep.db"))
}
