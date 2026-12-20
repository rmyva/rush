package fs

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"
)

// The 8.3 short-name spelling of an in-tree path must still delete in-tree
// (Windows only: the file name carries the constraint).
func TestDeleteFilesWindowsShortNameSpelling(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(dir, "sub"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "sub", "file.txt"), []byte("x"), 0o644))

	kernel32 := syscall.NewLazyDLL("kernel32.dll")
	getShort := kernel32.NewProc("GetShortPathNameW")
	long, err := syscall.UTF16PtrFromString(dir)
	require.NoError(t, err)
	buf := make([]uint16, 512)
	n, _, _ := getShort.Call(uintptr(unsafe.Pointer(long)), uintptr(unsafe.Pointer(&buf[0])), uintptr(len(buf)))
	short := syscall.UTF16ToString(buf[:n])
	if n == 0 || strings.EqualFold(short, dir) {
		t.Skipf("skipping: 8.3 short names disabled on this volume (GetShortPathName returned %q)", short)
	}

	shortAbs := filepath.Join(short, "sub", "file.txt")
	tool := NewDeleteFilesTool(&deleteFilesAllowService{}, dir, "")
	resp, err := deleteFilesRun(t, tool, DeleteFilesParams{Paths: []string{shortAbs}})
	require.NoError(t, err)
	require.False(t, resp.IsError, "short-name spelling must still delete in-tree: %s", resp.Content)

	_, statErr := os.Stat(filepath.Join(dir, "sub", "file.txt"))
	require.True(t, os.IsNotExist(statErr))
	require.Equal(t, []string{"sub/file.txt"}, deleteFilesMeta(t, resp).DeletedFiles)
}
