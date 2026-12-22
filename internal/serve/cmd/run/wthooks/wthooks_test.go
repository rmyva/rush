package wthooks

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/PHPCraftdream/rush/internal/kit/dev/testguard"
	"github.com/PHPCraftdream/rush/internal/kit/sys/gitcmd"
	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) { testguard.Main(m) }

// TestWthooksHelper is spawned as a hook child process by the other
// tests: it either exits non-zero ("fail") or writes "hook-generated\n"
// to the path given after "--".
func TestWthooksHelper(t *testing.T) {
	if os.Getenv("RUSH_WTHOOKS_HELPER") != "1" {
		return
	}
	var args []string
	for i, arg := range os.Args {
		if arg == "--" {
			args = os.Args[i+1:]
			break
		}
	}
	if len(args) == 0 {
		os.Exit(2)
	}
	if args[0] == "fail" {
		os.Exit(3)
	}
	if err := os.WriteFile(args[0], []byte("hook-generated\n"), 0o644); err != nil {
		os.Exit(2)
	}
	os.Exit(0)
}

// gitRun runs git in dir through platform.Command and fails the test on
// a non-zero exit.
func gitRun(t *testing.T, dir string, args ...string) string {
	t.Helper()
	var out bytes.Buffer
	c := platform.Command(context.Background(), "git", args...)
	c.Dir = dir
	c.Stdout = &out
	c.Stderr = &out
	gitcmd.StripHookEnv(c)
	require.NoError(t, c.Run(), "git %v in %s", args, dir)
	return out.String()
}

// newRepo creates a temp git repo with a README.md, a .gitignore
// ignoring ignored.txt, and an existing ignored.txt file.
func newRepo(t *testing.T) string {
	t.Helper()
	repo := t.TempDir()
	c := platform.Command(context.Background(), "git", "init", repo)
	c.Dir = repo
	gitcmd.StripHookEnv(c)
	require.NoError(t, c.Run())
	gitRun(t, repo, "config", "user.email", "test@example.com")
	gitRun(t, repo, "config", "user.name", "Test")
	gitRun(t, repo, "config", "core.autocrlf", "false")
	require.NoError(t, os.WriteFile(filepath.Join(repo, "README.md"), []byte("readme\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(repo, ".gitignore"), []byte("ignored.txt\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(repo, "ignored.txt"), []byte("ignored\n"), 0o644))
	gitRun(t, repo, "add", "--", "README.md", ".gitignore")
	gitRun(t, repo, "commit", "-m", "init")
	return repo
}

func stagedNames(t *testing.T, repo string) string {
	t.Helper()
	return strings.TrimSpace(gitRun(t, repo, "diff", "--cached", "--name-only"))
}

func TestRunExecutesInDirStagesPathsAndSkipsIgnoredOrMissing(t *testing.T) {
	repo := newRepo(t)
	t.Setenv("RUSH_WTHOOKS_HELPER", "1")
	hooks := []Hook{
		{
			Cmd:   []string{os.Args[0], "-test.run=^TestWthooksHelper$", "--", "generated.txt"},
			Paths: []string{"generated.txt", "ignored.txt", "missing.txt"},
		},
		{
			Cmd: []string{"git", "rev-parse", "--is-inside-work-tree"},
		},
	}
	var out, errBuf bytes.Buffer
	require.NoError(t, Run(t.Context(), repo, ConfigKeyAfterSync, hooks, &out, &errBuf))
	generated, err := os.ReadFile(filepath.Join(repo, "generated.txt"))
	require.NoError(t, err)
	require.Equal(t, "hook-generated\n", string(generated))
	require.Equal(t, "generated.txt", stagedNames(t, repo))
	var lsErr bytes.Buffer
	c := platform.Command(context.Background(), "git", "ls-files", "--error-unmatch", "ignored.txt")
	c.Dir = repo
	c.Stderr = &lsErr
	gitcmd.StripHookEnv(c)
	require.Error(t, c.Run())
	require.FileExists(t, filepath.Join(repo, "ignored.txt"))
	require.Contains(t, out.String(), "true")
}

func TestRunCommandFailureNamesKeyAndSkipsStaging(t *testing.T) {
	repo := newRepo(t)
	t.Setenv("RUSH_WTHOOKS_HELPER", "1")
	hooks := []Hook{
		{
			Cmd:   []string{os.Args[0], "-test.run=^TestWthooksHelper$", "--", "first.txt"},
			Paths: []string{"first.txt"},
		},
		{
			Cmd:   []string{os.Args[0], "-test.run=^TestWthooksHelper$", "--", "fail"},
			Paths: []string{"should-not-stage.txt"},
		},
	}
	err := Run(t.Context(), repo, ConfigKeyBeforeCommit, hooks, nil, nil)
	require.ErrorContains(t, err, "options.worktree.before_commit[1].cmd")
	staged := stagedNames(t, repo)
	require.Contains(t, staged, "first.txt")
	require.NotContains(t, staged, "should-not-stage.txt")

	emptyErr := Run(t.Context(), repo, ConfigKeyAfterSync, []Hook{{}}, nil, nil)
	require.ErrorContains(t, emptyErr, "options.worktree.after_sync[0].cmd")
}

func TestRunArgumentsAreNotShellInterpreted(t *testing.T) {
	repo := newRepo(t)
	t.Setenv("RUSH_WTHOOKS_HELPER", "1")
	hooks := []Hook{{
		Cmd: []string{os.Args[0], "-test.run=^TestWthooksHelper$", "--", "literal;touch pwned.txt"},
	}}
	require.NoError(t, Run(t.Context(), repo, ConfigKeyAfterSync, hooks, nil, nil))
	require.FileExists(t, filepath.Join(repo, "literal;touch pwned.txt"))
	require.NoFileExists(t, filepath.Join(repo, "pwned.txt"))
}

func TestRunPathEscapeRefused(t *testing.T) {
	repo := newRepo(t)
	hooks := []Hook{{
		Cmd:   []string{"git", "--version"},
		Paths: []string{"../outside.txt"},
	}}
	err := Run(t.Context(), repo, ConfigKeyAfterSync, hooks, nil, nil)
	require.ErrorContains(t, err, "options.worktree.after_sync[0].paths[0]")
}
