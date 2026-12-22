package apprun

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRunOnFinishDoesNotInheritGitHookEnvironment(t *testing.T) {
	for _, name := range []string{"GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE"} {
		t.Setenv(name, filepath.Join(t.TempDir(), "foreign", name))
	}
	out := filepath.Join(t.TempDir(), "finish-env.txt")
	command := "printf '%s\\n%s\\n%s\\n' \"${GIT_DIR-unset}\" \"${GIT_WORK_TREE-unset}\" \"${GIT_INDEX_FILE-unset}\" > " + out
	if runtime.GOOS == "windows" {
		command = "(if defined GIT_DIR (echo set) else (echo unset)&if defined GIT_WORK_TREE (echo set) else (echo unset)&if defined GIT_INDEX_FILE (echo set) else (echo unset)) > " + out
	}
	RunOnFinishHook(command, "session", "success", 0, 0, time.Second)
	data, err := os.ReadFile(out)
	require.NoError(t, err)
	require.Equal(t, "unset\nunset\nunset\n", strings.ReplaceAll(string(data), "\r\n", "\n"))
}
