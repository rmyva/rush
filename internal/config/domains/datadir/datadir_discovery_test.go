package datadir

// Tests for DiscoverStoreCandidates (cross-store session enumeration):
// discovery is read-only (no file created anywhere), deduplicates by
// canonical path, skips missing directories, and labels candidates
// relative to the main checkout root.

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/PHPCraftdream/rush/internal/kit/sys/gitcmd"
	"github.com/stretchr/testify/require"
)

func TestDiscoverStoreCandidates(t *testing.T) {
	t.Parallel()

	t.Run("agent_dbs_and_extra_are_discovered_missing_are_skipped", func(t *testing.T) {
		t.Parallel()
		main := t.TempDir()
		iso := filepath.Join(main, ".rush", "agent-dbs", "wt-a", ".rush")
		require.NoError(t, os.MkdirAll(iso, 0o755))
		// A slug whose .rush directory is absent must be skipped.
		require.NoError(t, os.MkdirAll(filepath.Join(main, ".rush", "agent-dbs", "wt-b"), 0o755))

		// cwd outside main: its selected data dir is <cwd>/.rush and does
		// not exist, so the selected candidate is skipped too.
		cwd := t.TempDir()
		extra := filepath.Join(main, "elsewhere-store")
		require.NoError(t, os.MkdirAll(extra, 0o755))

		got, err := DiscoverStoreCandidates(main, filepath.Join(cwd, ".rush"), nil, []string{extra, "  ", "does-not-exist"})
		require.NoError(t, err)

		paths := make([]string, 0, len(got))
		for _, c := range got {
			paths = append(paths, c.Path)
		}
		require.ElementsMatch(t, []string{iso, extra}, paths,
			"only existing candidates surface; blank/missing extras are dropped")
	})

	t.Run("labels_are_relative_to_main_root", func(t *testing.T) {
		t.Parallel()
		main := t.TempDir()
		iso := filepath.Join(main, ".rush", "agent-dbs", "wt-a", ".rush")
		require.NoError(t, os.MkdirAll(iso, 0o755))
		extra := t.TempDir() // outside main: label stays as given

		got, err := DiscoverStoreCandidates(main, filepath.Join(main, ".rush"), nil, []string{extra})
		require.NoError(t, err)
		byLabel := map[string]StoreCandidate{}
		for _, c := range got {
			byLabel[c.Label] = c
		}
		require.Contains(t, byLabel, ".rush/agent-dbs/wt-a/.rush",
			"labels under mainRoot are slash-separated relative paths")
		require.Contains(t, byLabel, extra,
			"labels outside mainRoot stay as given")
	})

	t.Run("worktree_refs_add_data_dirs_and_map_slug_branch", func(t *testing.T) {
		t.Parallel()
		main := t.TempDir()
		wt := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(wt, ".rush"), 0o755))
		require.NoError(t, os.MkdirAll(filepath.Join(wt, ".rush", "dev"), 0o755))

		refs := []WorktreeRef{{Path: wt, Slug: "wt-a", Branch: "feat/x"}}
		got, err := DiscoverStoreCandidates(main, filepath.Join(main, ".rush"), refs, nil)
		require.NoError(t, err)
		foundBase, foundDev := false, false
		for _, c := range got {
			switch c.Path {
			case filepath.Join(wt, ".rush"):
				foundBase = true
			case filepath.Join(wt, ".rush", "dev"):
				foundDev = true
			default:
				continue
			}
			require.Equal(t, "wt-a", c.Worktree)
			require.Equal(t, "feat/x", c.Branch)
		}
		require.True(t, foundBase, "the worktree .rush candidate must be discovered")
		require.True(t, foundDev, "the worktree .rush/dev candidate must be discovered")
	})

	t.Run("agent_dbs_slug_adopts_worktree_branch", func(t *testing.T) {
		t.Parallel()
		main := t.TempDir()
		iso := filepath.Join(main, ".rush", "agent-dbs", "wt-a", ".rush")
		require.NoError(t, os.MkdirAll(iso, 0o755))
		refs := []WorktreeRef{{Path: t.TempDir(), Slug: "wt-a", Branch: "feat/x"}}

		got, err := DiscoverStoreCandidates(main, filepath.Join(main, ".rush"), refs, nil)
		require.NoError(t, err)
		for _, c := range got {
			if c.Path == iso {
				require.Equal(t, "wt-a", c.Worktree)
				require.Equal(t, "feat/x", c.Branch)
				return
			}
		}
		t.Fatalf("agent-dbs candidate %s not discovered", iso)
	})

	t.Run("selected_parameter_is_candidate_a", func(t *testing.T) {
		t.Parallel()
		main := t.TempDir()
		selected := filepath.Join(main, "configured-store")
		require.NoError(t, os.MkdirAll(selected, 0o755))

		got, err := DiscoverStoreCandidates(main, selected, nil, nil)
		require.NoError(t, err)
		require.Len(t, got, 1, "the caller's resolved selected directory is candidate (a)")
		require.Equal(t, selected, got[0].Path)
		require.Equal(t, "configured-store", got[0].Label)
	})

	t.Run("agent_dbs_matches_worktree_session_id_before_slug", func(t *testing.T) {
		t.Parallel()
		main := t.TempDir()
		// An --isolated-store run whose session id differs from the
		// worktree slug: the agent-dbs directory is named by the session id.
		iso := filepath.Join(main, ".rush", "agent-dbs", "custom-session-id", ".rush")
		require.NoError(t, os.MkdirAll(iso, 0o755))
		refs := []WorktreeRef{
			{Path: t.TempDir(), Slug: "real-slug", Branch: "feat/real", Session: "custom-session-id"},
			// A later slug match must not win over the session match.
			{Path: t.TempDir(), Slug: "custom-session-id", Branch: "wrong/branch"},
		}

		got, err := DiscoverStoreCandidates(main, filepath.Join(main, ".rush"), refs, nil)
		require.NoError(t, err)
		for _, c := range got {
			if c.Path != iso {
				continue
			}
			require.Equal(t, "real-slug", c.Worktree, "session match must win over the slug match")
			require.Equal(t, "feat/real", c.Branch)
			return
		}
		t.Fatalf("agent-dbs session store %s not discovered", iso)
	})

	t.Run("duplicates_collapse_and_nothing_is_created", func(t *testing.T) {
		t.Parallel()
		main := t.TempDir()
		iso := filepath.Join(main, ".rush", "agent-dbs", "wt-a", ".rush")
		require.NoError(t, os.MkdirAll(iso, 0o755))

		before := map[string]string{}
		require.NoError(t, filepath.WalkDir(main, func(p string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !d.IsDir() {
				b, rerr := os.ReadFile(p)
				require.NoError(t, rerr)
				before[p] = string(b)
			}
			return nil
		}))

		// The same store reached as an agent-dbs slug, a worktree path
		// match, and an explicit extra must appear exactly once.
		refs := []WorktreeRef{{Path: main, Slug: "", Branch: ""}}
		got, err := DiscoverStoreCandidates(main, filepath.Join(main, ".rush"), refs, []string{iso, iso})
		require.NoError(t, err)
		counts := map[string]int{}
		for _, c := range got {
			counts[c.Path]++
		}
		require.Equal(t, 1, counts[iso], "duplicates collapse by canonical path")

		after := map[string]string{}
		require.NoError(t, filepath.WalkDir(main, func(p string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !d.IsDir() {
				b, rerr := os.ReadFile(p)
				require.NoError(t, rerr)
				after[p] = string(b)
			}
			return nil
		}))
		require.Equal(t, before, after, "discovery must not create or modify anything")
	})
}

// Fails if worktreeRoot stops stripping a calling hook's git variables.
func TestWorkspaceRootIgnoresGitHookEnv(t *testing.T) {
	dir, other := t.TempDir(), t.TempDir()
	for _, repo := range []string{dir, other} {
		_, err := gitcmd.In(context.Background(), repo, "init", "-q")
		require.NoError(t, err)
	}
	t.Setenv("GIT_DIR", filepath.Join(other, ".git"))
	t.Setenv("GIT_WORK_TREE", other)

	got, err := os.Stat(WorkspaceRoot(dir))
	require.NoError(t, err)
	want, err := os.Stat(dir)
	require.NoError(t, err)
	require.True(t, os.SameFile(got, want), "resolved the hook's checkout")
}
