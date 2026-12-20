// setDefaults tests: data-directory defaulting and resolution, and
// the RUSH_DISABLE_DEFAULT_PROVIDERS environment-variable default.

package config

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/stretchr/testify/require"
)

func TestConfig_setDefaults(t *testing.T) {
	t.Run("sets default data directory", func(t *testing.T) {
		cfg := &Config{}
		workingDir := t.TempDir()

		setDefaults(cfg, workingDir, "")

		require.NotNil(t, cfg.Options)
		require.NotNil(t, cfg.Options.TUI)
		require.NotNil(t, cfg.Options.ContextPaths)
		require.NotNil(t, cfg.Providers)
		require.NotNil(t, cfg.Models)
		require.NotNil(t, cfg.MCP)
		require.Equal(t, filepath.Join(workingDir, ".rush"), cfg.Options.DataDirectory)
		require.Equal(t, "AGENTS.md", cfg.Options.InitializeAs)
		for _, path := range defaultContextPaths {
			require.Contains(t, cfg.Options.ContextPaths, path)
		}
	})

	t.Run("resolves relative configured data directory from working directory", func(t *testing.T) {
		cfg := &Config{Options: &Options{DataDirectory: "."}}
		workingDir := filepath.Join(t.TempDir(), "worktree")

		setDefaults(cfg, workingDir, "")

		require.Equal(t, workingDir, cfg.Options.DataDirectory)
	})

	t.Run("resolves relative flag data directory from working directory", func(t *testing.T) {
		cfg := &Config{}
		workingDir := filepath.Join(t.TempDir(), "worktree")

		setDefaults(cfg, workingDir, "./state")

		require.Equal(t, filepath.Join(workingDir, "state"), cfg.Options.DataDirectory)
	})

	t.Run("preserves absolute configured data directory", func(t *testing.T) {
		// Use a platform-appropriate absolute path so the test runs
		// the same way on POSIX and Windows.
		absDir := filepath.Join(t.TempDir(), "data")
		cfg := &Config{Options: &Options{DataDirectory: absDir}}

		setDefaults(cfg, filepath.Join(t.TempDir(), "worktree"), "")

		require.Equal(t, absDir, cfg.Options.DataDirectory)
	})

	t.Run("workspace merge re-entry keeps an absolute data directory", func(t *testing.T) {
		// Simulate the load and reload paths: defaults are applied
		// twice with the data directory potentially carried through
		// from an earlier merge as a relative string.
		workingDir := filepath.Join(t.TempDir(), "worktree")
		cfg := &Config{}
		setDefaults(cfg, workingDir, "")

		// Workspace JSON sets data_directory to a relative value; the
		// merge replaces the struct, then setDefaults runs again.
		cfg.Options.DataDirectory = "./state"
		setDefaults(cfg, workingDir, "")

		require.True(t, filepath.IsAbs(cfg.Options.DataDirectory),
			"data directory must remain absolute after re-merge, got %q",
			cfg.Options.DataDirectory)
		require.Equal(t, filepath.Join(workingDir, "state"), cfg.Options.DataDirectory)
	})

	t.Run("does not adopt .rush from a parent project", func(t *testing.T) {
		parent := t.TempDir()

		// .rush in the parent: it should not be reused by the child
		// because there is no git context joining them.
		require.NoError(t, os.Mkdir(filepath.Join(parent, defaultDataDirectory), 0o755))

		child := filepath.Join(parent, "child")
		require.NoError(t, os.Mkdir(child, 0o755))

		cfg := &Config{}
		setDefaults(cfg, child, "")

		require.Equal(
			t,
			filepath.Clean(filepath.Join(child, defaultDataDirectory)),
			filepath.Clean(cfg.Options.DataDirectory),
		)
	})

	t.Run("does not climb out of git worktree to find .rush", func(t *testing.T) {
		if _, err := exec.LookPath("git"); err != nil {
			t.Skip("git not available")
		}

		parent := t.TempDir()

		// Stray .rush above the worktree root.
		require.NoError(t, os.Mkdir(filepath.Join(parent, defaultDataDirectory), 0o755))

		worktree := filepath.Join(parent, "worktree")
		require.NoError(t, os.Mkdir(worktree, 0o755))

		sub := filepath.Join(worktree, "pkg")
		require.NoError(t, os.Mkdir(sub, 0o755))

		// Make worktree a real git repo so the boundary detection
		// resolves to it, mirroring what happens with linked worktrees
		// in real usage.
		gitInit := platform.Command(t.Context(), "git", "init", "-q")
		gitInit.Dir = worktree
		require.NoError(t, gitInit.Run())

		cfg := &Config{}
		setDefaults(cfg, sub, "")

		// Resolve symlinks because TempDir on macOS sits under /var
		// which is a symlink to /private/var. The data directory has
		// not been created yet, so resolve its parent and join.
		gotDir, gotName := filepath.Split(cfg.Options.DataDirectory)
		gotEvalDir, err := filepath.EvalSymlinks(filepath.Clean(gotDir))
		require.NoError(t, err)
		gotEval := filepath.Join(gotEvalDir, gotName)

		strayEval, err := filepath.EvalSymlinks(filepath.Join(parent, defaultDataDirectory))
		require.NoError(t, err)
		require.NotEqual(t, strayEval, gotEval, "must not adopt parent .rush")

		subEval, err := filepath.EvalSymlinks(sub)
		require.NoError(t, err)
		require.Equal(t, filepath.Join(subEval, defaultDataDirectory), gotEval)
	})
}

func TestResolveWorktreeDefaultBaseLayers(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not available")
	}

	configDir, _ := isolateAllGlobalConfigPaths(t)

	repo := t.TempDir()
	gitInit := platform.Command(t.Context(), "git", "init", "-q")
	gitInit.Dir = repo
	require.NoError(t, gitInit.Run())

	writeJSON := func(path, json string) {
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, []byte(json), 0o644))
	}

	t.Run("unset returns empty", func(t *testing.T) {
		got, err := ResolveWorktreeDefaultBase(repo, "")
		require.NoError(t, err)
		require.Empty(t, got)
	})

	t.Run("global layer", func(t *testing.T) {
		writeJSON(filepath.Join(configDir, "rush.json"),
			`{"options":{"worktree":{"default_base":"origin/main"}}}`)
		got, err := ResolveWorktreeDefaultBase(repo, "")
		require.NoError(t, err)
		require.Equal(t, "origin/main", got)
	})

	t.Run("project overrides global", func(t *testing.T) {
		writeJSON(filepath.Join(repo, "rush.json"),
			`{"options":{"worktree":{"default_base":"project-main"}}}`)
		got, err := ResolveWorktreeDefaultBase(repo, "")
		require.NoError(t, err)
		require.Equal(t, "project-main", got)
	})

	t.Run("project .rush.json alone is picked up", func(t *testing.T) {
		// Remove the visible rush.json so only the hidden candidate
		// exists; discovery still reads it.
		require.NoError(t, os.Remove(filepath.Join(repo, "rush.json")))
		writeJSON(filepath.Join(repo, ".rush.json"),
			`{"options":{"worktree":{"default_base":"hidden-main"}}}`)
		got, err := ResolveWorktreeDefaultBase(repo, "")
		require.NoError(t, err)
		require.Equal(t, "hidden-main", got)
	})

	t.Run("visible rush.json beats same-dir .rush.json", func(t *testing.T) {
		// Documents the existing discovery policy (candidates.go): the
		// visible rush.json keeps historical priority over the hidden
		// pair within the same directory.
		writeJSON(filepath.Join(repo, "rush.json"),
			`{"options":{"worktree":{"default_base":"project-main"}}}`)
		got, err := ResolveWorktreeDefaultBase(repo, "")
		require.NoError(t, err)
		require.Equal(t, "project-main", got)
	})

	t.Run("workspace overrides all", func(t *testing.T) {
		writeJSON(filepath.Join(repo, ".rush", "rush.json"),
			`{"options":{"worktree":{"default_base":"workspace-main"}}}`)
		got, err := ResolveWorktreeDefaultBase(repo, "")
		require.NoError(t, err)
		require.Equal(t, "workspace-main", got)
	})
}

func TestConfig_setDefaultsDisableDefaultProvidersEnvVar(t *testing.T) {
	t.Run("sets option from environment variable", func(t *testing.T) {
		t.Setenv("RUSH_DISABLE_DEFAULT_PROVIDERS", "true")

		cfg := &Config{}
		setDefaults(cfg, "/tmp", "")

		require.True(t, cfg.Options.DisableDefaultProviders)
	})

	t.Run("does not override when env var is not set", func(t *testing.T) {
		cfg := &Config{
			Options: &Options{
				DisableDefaultProviders: true,
			},
		}
		setDefaults(cfg, "/tmp", "")

		require.True(t, cfg.Options.DisableDefaultProviders)
	})
}
