package ci

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCIWaitGhDoesNotInheritGitHookEnvironment(t *testing.T) {
	for _, name := range []string{"GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE"} {
		t.Setenv(name, filepath.Join(t.TempDir(), "foreign", name))
	}
	fake := installFakeGh(t, authOK)
	_, err := runGh(t.Context(), "auth", "status")
	require.NoError(t, err)
	data, err := os.ReadFile(filepath.Join(fake.dir, "git-env.txt"))
	require.NoError(t, err)
	require.Empty(t, data, "rush ci wait gh child received Git hook variables")
}
