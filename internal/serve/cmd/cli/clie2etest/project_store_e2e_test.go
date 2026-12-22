package clie2etest

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/stretchr/testify/require"
)

func TestProjectStoreCLIEntry(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		env  map[string]string
		want func(*testing.T, string, string)
	}{
		{
			name: "default unchanged",
			args: []string{"sessions", "locks"},
			want: func(t *testing.T, cwd, root string) {
				// Removing the opt-in guard would divert default data from <cwd>/.rush.
				require.FileExists(t, filepath.Join(cwd, ".rush", "rush_store_v1.db"))
				entries, err := os.ReadDir(root)
				require.NoError(t, err)
				require.Empty(t, entries)
			},
		},
		{
			name: "opt in",
			args: []string{"sessions", "locks"},
			env:  map[string]string{"RUSH_PROJECT_STORE": "1"},
			want: func(t *testing.T, cwd, root string) {
				// Removing userProjectDataDir routing would leave the opt-in store uncreated.
				entries, err := os.ReadDir(root)
				require.NoError(t, err)
				require.NotEmpty(t, entries)
				pointer, ok := readPointer(filepath.Join(cwd, ".rush", "project-store.json"))
				require.True(t, ok)
				require.FileExists(t, filepath.Join(pointer, "rush_store_v1.db"))
			},
		},
		{
			name: "relink",
			args: nil,
			env:  map[string]string{"RUSH_PROJECT_STORE": "1"},
			want: func(t *testing.T, old, new string) {
				// Removing projects relink would leave the moved project without a store pointer.
				store, ok := readPointer(filepath.Join(new, ".rush", "project-store.json"))
				require.True(t, ok)
				require.FileExists(t, filepath.Join(store, "rush_store_v1.db"))
				require.DirExists(t, filepath.Join(old, ".rush"))
			},
		},
		{
			name: "fallback",
			args: []string{"sessions", "locks"},
			env:  map[string]string{"RUSH_PROJECT_STORE": "1", "RUSH_PROJECT_DATA_DIR": "__BLOCKED_PATH__"},
			want: func(t *testing.T, cwd, _ string) {
				// Returning the local fallback when the configured store cannot be created preserves startup.
				require.FileExists(t, filepath.Join(cwd, ".rush", "rush_store_v1.db"))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			cwd := filepath.Join(base, "repo")
			root := filepath.Join(base, "project-data")
			old, moved := filepath.Join(base, "old"), filepath.Join(base, "moved")
			for _, dir := range []string{cwd, old, moved, root} {
				require.NoError(t, os.MkdirAll(dir, 0o700))
			}
			require.NoError(t, os.WriteFile(filepath.Join(base, "blocked"), []byte("not a directory"), 0o600))
			extra := map[string]string{
				"RUSH_GLOBAL_DATA":      filepath.Join(base, "global-data"),
				"RUSH_GLOBAL_CONFIG":    filepath.Join(base, "global-config"),
				"RUSH_PROJECT_DATA_DIR": root,
			}
			for key, value := range tc.env {
				if value == "__BLOCKED_PATH__" {
					extra[key] = filepath.Join(base, "blocked", "file")
				} else {
					extra[key] = value
				}
			}
			args := tc.args
			if tc.name == "relink" {
				args = []string{"projects", "relink", old, moved}
			}
			if tc.name == "relink" {
				_, stderr, err := runCLIProcess(t, old, cliE2EDispatch, []string{"sessions", "locks"}, extra)
				require.NoError(t, err, stderr)
			}
			_, stderr, err := runCLIProcess(t, cwd, cliE2EDispatch, args, extra)
			require.NoError(t, err, stderr)
			if tc.name == "default unchanged" {
				_, _, err = runCLIProcess(t, cwd, cliE2EDispatch, []string{"projects"}, extra)
				require.NoError(t, err)
			}
			if tc.name == "opt in" {
				_, _, err = runCLIProcess(t, cwd, cliE2EDispatch, []string{"projects"}, extra)
				require.NoError(t, err)
			}
			wantRoot := root
			if tc.name == "relink" {
				wantRoot = moved
			}
			tc.want(t, func() string {
				if tc.name == "relink" {
					return old
				}
				return cwd
			}(), wantRoot)
			if tc.name == "relink" {
				_, stderr, err = runCLIProcess(t, moved, cliE2EDispatch, []string{"sessions", "locks"}, extra)
				require.NoError(t, err, stderr)
				require.NoFileExists(t, filepath.Join(moved, ".rush", "rush_store_v1.db"))
			}
		})
	}
}

// Fails if userProjectDataDir stops looking for a local store before it
// creates a new one: the project's existing sessions would disappear from view.
func TestProjectStoreOptInKeepsExistingSessions(t *testing.T) {
	base := t.TempDir()
	cwd, root := filepath.Join(base, "repo"), filepath.Join(base, "project-data")
	for _, dir := range []string{cwd, root} {
		require.NoError(t, os.MkdirAll(dir, 0o700))
	}
	env := map[string]string{
		"RUSH_GLOBAL_DATA":      filepath.Join(base, "global-data"),
		"RUSH_GLOBAL_CONFIG":    filepath.Join(base, "global-config"),
		"RUSH_PROJECT_DATA_DIR": root,
	}
	_, stderr, err := runCLIProcess(t, cwd, cliE2EDispatch, []string{"sessions", "locks"}, env)
	require.NoError(t, err, stderr)
	env["RUSH_PROJECT_STORE"] = "1"
	_, stderr, err = runCLIProcess(t, cwd, cliE2EDispatch, []string{"sessions", "locks"}, env)
	require.NoError(t, err, stderr)
	require.NoFileExists(t, filepath.Join(cwd, ".rush", "project-store.json"))
	entries, err := os.ReadDir(root)
	require.NoError(t, err)
	require.Empty(t, entries)
}

func readPointer(path string) (string, bool) {
	data, err := os.ReadFile(path)
	return strings.TrimSpace(string(data)), err == nil
}

func TestLinkedWorktreeUsesMainProjectStoreCLI(t *testing.T) {
	base := t.TempDir()
	main := filepath.Join(base, "main")
	worktree := filepath.Join(base, "linked")
	dataRoot := filepath.Join(base, "project-data")
	for _, dir := range []string{main, dataRoot} {
		require.NoError(t, os.MkdirAll(dir, 0o700))
	}
	runGit := func(args ...string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		cmd := platform.Command(ctx, "git", args...)
		cmd.Dir = main
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, string(out))
	}
	runGit("init")
	runGit("config", "core.autocrlf", "false")
	runGit("-c", "user.name=E2E", "-c", "user.email=e2e@example.invalid", "commit", "--allow-empty", "-m", "root")
	runGit("worktree", "add", "-b", "linked", worktree)
	env := map[string]string{
		"RUSH_GLOBAL_DATA":      filepath.Join(base, "global-data"),
		"RUSH_GLOBAL_CONFIG":    filepath.Join(base, "global-config"),
		"RUSH_PROJECT_STORE":    "1",
		"RUSH_PROJECT_DATA_DIR": dataRoot,
		cliE2EDeployedEnv:       "1",
	}
	_, stderr, err := runCLIProcess(t, main, cliE2EDispatch, []string{"sessions", "locks"}, env)
	require.NoError(t, err, stderr)
	store, ok := readPointer(filepath.Join(main, ".rush", "project-store.json"))
	require.True(t, ok)
	require.NoError(t, os.Remove(filepath.Join(store, "rush_store_v1.db")))
	for _, side := range []string{"rush_store_v1.db-wal", "rush_store_v1.db-shm"} {
		if err := os.Remove(filepath.Join(store, side)); !os.IsNotExist(err) {
			require.NoError(t, err)
		}
	}
	// Without the main checkout's pointer the store is created in <main>/.rush.
	_, stderr, err = runCLIProcess(t, worktree, cliE2EDispatch, []string{"sessions", "locks"}, env)
	require.NoError(t, err, stderr)
	require.FileExists(t, filepath.Join(store, "rush_store_v1.db"))
	require.NoFileExists(t, filepath.Join(worktree, ".rush", "rush_store_v1.db"))
}
