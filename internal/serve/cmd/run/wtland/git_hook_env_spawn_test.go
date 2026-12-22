package wtland

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWorktreeLandGhDoesNotInheritGitHookEnvironment(t *testing.T) {
	f := wlNewLandBed(t, wlStandardDoc())
	for _, name := range []string{"GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE"} {
		t.Setenv(name, filepath.Join(t.TempDir(), "foreign", name))
	}
	_, err := wlRun(t, NewLandCmd(wlProbe), f.main, "numeric-fk-1", "--pr", "7", "--merge", "--require-checks", "--allow-fail", "slow")
	require.NoError(t, err)
	data, err := os.ReadFile(filepath.Join(f.gh.dir, "git-env.txt"))
	require.NoError(t, err)
	require.Empty(t, data, "worktree-land gh child received Git hook variables")
}
