// Integration tests for the wtsync conflict strategies (theirs, ours,
// union-lines, union-blocks, manual, cmd) driven through REAL conflicting
// merges, plus post commands and the .rush/sync.toml glob examples.
package wtsync

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// syncConflictTOML writes a .rush/sync.toml with one rule for shared.txt.
func syncConflictTOML(t *testing.T, main, strategy string) {
	t.Helper()
	writeSyncTOML(t, main, "[[rule]]\nglob = \"shared.txt\"\nstrategy = \""+
		strategy+"\"\n")
}

// syncCmdDriverTOML writes a .rush/sync.toml cmd rule for glob invoking
// the test binary's TestSyncStrategyHelper with the given mode.
func syncCmdDriverTOML(t *testing.T, main, glob, mode string) {
	t.Helper()
	writeSyncTOML(t, main, "[[rule]]\nglob = "+glob+"\nstrategy = \"cmd\"\n"+
		"cmd = ["+syncTOMLQuote(os.Args[0])+", \"-test.run=^TestSyncStrategyHelper$\", "+
		"\"--\", \""+mode+"\"]\n")
}

// syncAssertBlob requires the committed blob content of path at HEAD in
// dir (trimmed, as git prints it).
func syncAssertBlob(t *testing.T, dir, path, want string) {
	t.Helper()
	require.Equal(t, want, syncGit(t, dir, "show", "HEAD:"+path))
}

func TestSyncStrategyTheirsOursManual(t *testing.T) {
	t.Run("theirs", func(t *testing.T) {
		main, lane := syncContentConflictRepo(t)
		_, _, err := runSync(t, main, "task-a", syncCall{
			From: "main", FromSet: true, Strategies: []string{"shared.txt=theirs"},
		})
		require.NoError(t, err)
		require.Equal(t, "main line\n", readSyncFile(t, filepath.Join(lane, "shared.txt")))
		syncAssertBlob(t, lane, "shared.txt", "main line")
		syncAssertClean(t, lane)
	})

	t.Run("ours", func(t *testing.T) {
		main, lane := syncContentConflictRepo(t)
		_, _, err := runSync(t, main, "task-a", syncCall{
			From: "main", FromSet: true, Strategies: []string{"shared.txt=ours"},
		})
		require.NoError(t, err)
		require.Equal(t, "lane line\n", readSyncFile(t, filepath.Join(lane, "shared.txt")))
		syncAssertBlob(t, lane, "shared.txt", "lane line")
		syncAssertClean(t, lane)
	})

	t.Run("manual", func(t *testing.T) {
		main, lane := syncContentConflictRepo(t)
		before := syncFingerprint(t, lane)
		_, _, err := runSync(t, main, "task-a", syncCall{
			From: "main", FromSet: true, Strategies: []string{"shared.txt=manual"},
		})
		var conflictErr *SyncConflictError
		require.ErrorAs(t, err, &conflictErr)
		require.Equal(t, 66, conflictErr.ExitCode())
		require.Equal(t, before, syncFingerprint(t, lane))
	})
}

func TestSyncStrategyUnions(t *testing.T) {
	t.Run("union-lines", func(t *testing.T) {
		main := makeSyncTestRepo(t)
		lane := addSyncWorktree(t, main, "task-a")
		syncWriteFile(t, filepath.Join(lane, "shared.txt"), "lane line\ncommon\n")
		syncGit(t, lane, "commit", "-qam", "lane edit")
		syncWriteFile(t, filepath.Join(main, "shared.txt"), "main line\ncommon\n")
		syncGit(t, main, "commit", "-qam", "main edit")
		_, _, err := runSync(t, main, "task-a", syncCall{
			From: "main", FromSet: true, Strategies: []string{"shared.txt=union-lines"},
		})
		require.NoError(t, err)
		require.Equal(t, "lane line\ncommon\nmain line\n",
			readSyncFile(t, filepath.Join(lane, "shared.txt")))
		syncAssertBlob(t, lane, "shared.txt", "lane line\ncommon\nmain line")
		syncAssertClean(t, lane)
	})

	t.Run("union-blocks", func(t *testing.T) {
		main := makeSyncTestRepo(t)
		lane := addSyncWorktree(t, main, "task-a")
		syncWriteFile(t, filepath.Join(lane, "shared.txt"),
			"lane block 1\nline a\n\nshared block\n")
		syncGit(t, lane, "commit", "-qam", "lane edit")
		syncWriteFile(t, filepath.Join(main, "shared.txt"), "main block 1\n\nshared block\n")
		syncGit(t, main, "commit", "-qam", "main edit")
		_, _, err := runSync(t, main, "task-a", syncCall{
			From: "main", FromSet: true, Strategies: []string{"shared.txt=union-blocks"},
		})
		require.NoError(t, err)
		require.Equal(t, "lane block 1\nline a\n\nshared block\n\nmain block 1\n",
			readSyncFile(t, filepath.Join(lane, "shared.txt")))
		syncAssertBlob(t, lane, "shared.txt",
			"lane block 1\nline a\n\nshared block\n\nmain block 1")
		syncAssertClean(t, lane)
	})
}

func TestSyncCmdStrategy(t *testing.T) {
	t.Run("combine driver resolves with exact argv contract", func(t *testing.T) {
		main, lane := syncContentConflictRepo(t)
		syncCmdDriverTOML(t, main, "\"shared.txt\"", "combine")
		_, _, err := runSync(t, main, "task-a", syncCall{From: "main", FromSet: true})
		require.NoError(t, err)
		require.Equal(t, "B:base\nO:lane line\nT:main line\n",
			readSyncFile(t, filepath.Join(lane, "shared.txt")))
		syncAssertBlob(t, lane, "shared.txt", "B:base\nO:lane line\nT:main line")
		syncAssertClean(t, lane)
	})

	t.Run("failing driver refuses", func(t *testing.T) {
		main, lane := syncContentConflictRepo(t)
		syncCmdDriverTOML(t, main, "\"shared.txt\"", "fail")
		before := syncFingerprint(t, lane)
		_, _, err := runSync(t, main, "task-a", syncCall{From: "main", FromSet: true})
		var conflictErr *SyncConflictError
		require.ErrorAs(t, err, &conflictErr)
		require.Equal(t, 66, conflictErr.ExitCode())
		require.Equal(t, before, syncFingerprint(t, lane))
	})

	t.Run("driver without out file refuses", func(t *testing.T) {
		main, lane := syncContentConflictRepo(t)
		syncCmdDriverTOML(t, main, "\"shared.txt\"", "noout")
		before := syncFingerprint(t, lane)
		_, _, err := runSync(t, main, "task-a", syncCall{From: "main", FromSet: true})
		var conflictErr *SyncConflictError
		require.ErrorAs(t, err, &conflictErr)
		require.Equal(t, 66, conflictErr.ExitCode())
		require.Equal(t, before, syncFingerprint(t, lane))
	})

	t.Run("cmd flag refused before the merge", func(t *testing.T) {
		main, lane := syncContentConflictRepo(t)
		before := syncFingerprint(t, lane)
		_, _, err := runSync(t, main, "task-a", syncCall{
			From: "main", FromSet: true, Strategies: []string{"shared.txt=cmd"},
		})
		require.Error(t, err)
		var conflictErr *SyncConflictError
		require.NotErrorAs(t, err, &conflictErr)
		require.Contains(t, err.Error(), "only available from .rush/sync.toml")
		require.Equal(t, before, syncFingerprint(t, lane))
	})
}

func TestSyncTOMLRulesAndFlagPrecedence(t *testing.T) {
	t.Run("toml rule alone resolves", func(t *testing.T) {
		main, lane := syncContentConflictRepo(t)
		syncConflictTOML(t, main, "theirs")
		_, _, err := runSync(t, main, "task-a", syncCall{From: "main", FromSet: true})
		require.NoError(t, err)
		require.Equal(t, "main line\n", readSyncFile(t, filepath.Join(lane, "shared.txt")))
		syncAssertClean(t, lane)
	})

	t.Run("flag wins over toml manual rule", func(t *testing.T) {
		main, lane := syncContentConflictRepo(t)
		syncConflictTOML(t, main, "manual")
		_, _, err := runSync(t, main, "task-a", syncCall{
			From: "main", FromSet: true, Strategies: []string{"shared.txt=theirs"},
		})
		require.NoError(t, err)
		require.Equal(t, "main line\n", readSyncFile(t, filepath.Join(lane, "shared.txt")))
		syncAssertClean(t, lane)
	})
}

func TestSyncRegistryCmdDriver(t *testing.T) {
	// syncRegistryFixture builds a repo whose registry.txt has a base
	// version committed before the lane is created.
	syncRegistryFixture := func(t *testing.T) (main, lane string) {
		t.Helper()
		main = makeSyncTestRepo(t)
		syncWriteFile(t, filepath.Join(main, "registry.txt"), "k0=base\n")
		syncGit(t, main, "add", "registry.txt")
		syncGit(t, main, "commit", "-q", "-m", "registry base")
		lane = addSyncWorktree(t, main, "task-a")
		return main, lane
	}

	t.Run("shared key with different names refuses", func(t *testing.T) {
		main, lane := syncRegistryFixture(t)
		syncWriteFile(t, filepath.Join(lane, "registry.txt"), "k1=lane\n")
		syncGit(t, lane, "commit", "-qam", "lane registry")
		syncWriteFile(t, filepath.Join(main, "registry.txt"), "k1=main\n")
		syncGit(t, main, "commit", "-qam", "main registry")
		syncCmdDriverTOML(t, main, "\"registry.txt\"", "registry")
		before := syncFingerprint(t, lane)
		_, _, err := runSync(t, main, "task-a", syncCall{From: "main", FromSet: true})
		var conflictErr *SyncConflictError
		require.ErrorAs(t, err, &conflictErr)
		require.Equal(t, 66, conflictErr.ExitCode())
		require.Equal(t, before, syncFingerprint(t, lane))
	})

	t.Run("disjoint keys merge and commit exactly", func(t *testing.T) {
		main, lane := syncRegistryFixture(t)
		syncWriteFile(t, filepath.Join(lane, "registry.txt"), "k1=lane\n")
		syncGit(t, lane, "commit", "-qam", "lane registry")
		syncWriteFile(t, filepath.Join(main, "registry.txt"), "k2=main\n")
		syncGit(t, main, "commit", "-qam", "main registry")
		syncCmdDriverTOML(t, main, "\"registry.txt\"", "registry")
		_, _, err := runSync(t, main, "task-a", syncCall{From: "main", FromSet: true})
		require.NoError(t, err)
		require.Equal(t, "k1=lane\nk2=main\n",
			readSyncFile(t, filepath.Join(lane, "registry.txt")))
		syncAssertBlob(t, lane, "registry.txt", "k1=lane\nk2=main")
		syncAssertClean(t, lane)
	})
}

func TestSyncPostCommand(t *testing.T) {
	main, lane := syncContentConflictRepo(t)
	writeSyncTOML(t, main, "[[rule]]\nglob = \"shared.txt\"\nstrategy = \"theirs\"\n"+
		"post = "+syncTOMLQuote("echo regenerated >> shared.txt")+"\n")
	stdout, _, err := runSync(t, main, "task-a", syncCall{From: "main", FromSet: true})
	require.NoError(t, err)
	require.Contains(t, stdout, "merged main into task-a")
	require.Equal(t, "main line\nregenerated\n",
		readSyncFile(t, filepath.Join(lane, "shared.txt")))
	syncAssertClean(t, lane)
	syncAssertBlob(t, lane, "shared.txt", "main line\nregenerated")
}

func TestSyncPostFailure(t *testing.T) {
	main, lane := syncContentConflictRepo(t)
	writeSyncTOML(t, main, "[[rule]]\nglob = \"shared.txt\"\nstrategy = \"theirs\"\n"+
		"post = "+syncTOMLQuote("exit 3")+"\n")
	_, _, err := runSync(t, main, "task-a", syncCall{From: "main", FromSet: true})
	require.Error(t, err)
	require.Contains(t, err.Error(), "post command")
	require.Len(t, syncHeadParents(t, lane), 3)
}

func TestSyncGlobRulesAllOrNothingAndFlagPrecedence(t *testing.T) {
	files := []string{"sub/Cargo.lock", "src/a.gen.ts", "config/policy.json"}

	main := makeSyncTestRepo(t)
	for _, f := range files {
		syncWriteFile(t, filepath.Join(main, filepath.FromSlash(f)), "base line\n")
	}
	syncGit(t, main, "add", ".")
	syncGit(t, main, "commit", "-q", "-m", "generated files")
	lane := addSyncWorktree(t, main, "task-a")
	for _, f := range files {
		syncWriteFile(t, filepath.Join(lane, filepath.FromSlash(f)), "lane side\n")
	}
	syncGit(t, lane, "commit", "-qam", "lane edits")
	for _, f := range files {
		syncWriteFile(t, filepath.Join(main, filepath.FromSlash(f)), "main side\n")
	}
	syncGit(t, main, "commit", "-qam", "main edits")

	writeSyncTOML(t, main, "[[rule]]\nglob = \"**/Cargo.lock\"\nstrategy = \"theirs\"\n"+
		"post = "+syncTOMLQuote("echo lock-regenerated >> sub/Cargo.lock")+"\n"+
		"\n[[rule]]\nglob = \"**/*.gen.ts\"\nstrategy = \"theirs\"\n"+
		"\n[[rule]]\nglob = \"**/*.json\"\nstrategy = \"manual\"\n")

	before := syncFingerprint(t, lane)

	t.Run("no flags refuses on the manual json rule", func(t *testing.T) {
		_, _, err := runSync(t, main, "task-a",
			syncCall{From: "main", FromSet: true, JSON: true})
		var conflictErr *SyncConflictError
		require.ErrorAs(t, err, &conflictErr)
		require.Equal(t, 66, conflictErr.ExitCode())
		require.Equal(t, before, syncFingerprint(t, lane))
		require.NotContains(t,
			readSyncFile(t, filepath.Join(lane, "sub", "Cargo.lock")),
			"lock-regenerated")
	})

	t.Run("flag wins over the toml manual rule", func(t *testing.T) {
		stdout, _, err := runSync(t, main, "task-a", syncCall{
			From: "main", FromSet: true, JSON: true,
			Strategies: []string{"config/policy.json=ours"},
		})
		require.NoError(t, err)
		report := decodeOneSyncJSON(t, stdout)
		require.Equal(t, "merged", report.Result)
		require.Equal(t, "main side\nlock-regenerated\n",
			readSyncFile(t, filepath.Join(lane, "sub", "Cargo.lock")))
		syncAssertBlob(t, lane, "sub/Cargo.lock", "main side\nlock-regenerated")
		syncAssertBlob(t, lane, "src/a.gen.ts", "main side")
		syncAssertBlob(t, lane, "config/policy.json", "lane side")
		syncAssertClean(t, lane)
	})
}

// syncNamedConflictRepo makes both sides change one file called name.
func syncNamedConflictRepo(t *testing.T, name string) (main, lane string) {
	t.Helper()
	main = makeSyncTestRepo(t)
	syncWriteFile(t, filepath.Join(main, name), "base\n")
	syncGit(t, main, "add", "-A")
	syncGit(t, main, "commit", "-q", "-m", "base file")
	lane = addSyncWorktree(t, main, "task-a")
	syncWriteFile(t, filepath.Join(main, name), "main line\n")
	syncGit(t, main, "commit", "-qam", "main edit")
	syncWriteFile(t, filepath.Join(lane, name), "lane line\n")
	syncGit(t, lane, "commit", "-qam", "lane edit")
	return main, lane
}

// Git quotes unusual names in its default output; brackets are glob characters.
func TestSyncStrategiesHandleUnusualNames(t *testing.T) {
	for _, name := range []string{"файл с пробелом.txt", "[a].txt"} {
		for _, strategy := range []string{"theirs", "union-lines"} {
			t.Run(name+" "+strategy, func(t *testing.T) {
				main, lane := syncNamedConflictRepo(t, name)
				stdout, _, err := runSync(t, main, "task-a", syncCall{
					From: "main", FromSet: true, JSON: true, Strategies: []string{"*.txt=" + strategy},
				})
				require.NoError(t, err)
				want := "main line\n"
				if strategy == "union-lines" {
					want = "lane line\nmain line\n"
				}
				require.Equal(t, want, readSyncFile(t, filepath.Join(lane, name)))
				require.Contains(t, decodeOneSyncJSON(t, stdout).Files, SyncFile{Path: name, Status: "M"})
				syncAssertClean(t, lane)
			})
		}
	}
}

func TestSyncStrategiesOnADeletedSide(t *testing.T) {
	repo := func(t *testing.T) (main, lane string) {
		main = makeSyncTestRepo(t)
		lane = addSyncWorktree(t, main, "task-a")
		syncGit(t, main, "rm", "-q", "shared.txt")
		syncGit(t, main, "commit", "-q", "-m", "delete")
		syncWriteFile(t, filepath.Join(lane, "shared.txt"), "lane line\n")
		syncGit(t, lane, "commit", "-qam", "lane edit")
		return main, lane
	}
	run := func(t *testing.T, main, strategy string) error {
		_, _, err := runSync(t, main, "task-a", syncCall{From: "main", FromSet: true, Strategies: []string{"*=" + strategy}})
		return err
	}
	t.Run("theirs deletes", func(t *testing.T) {
		main, lane := repo(t)
		require.NoError(t, run(t, main, "theirs"))
		require.NoFileExists(t, filepath.Join(lane, "shared.txt"))
		syncAssertClean(t, lane)
	})
	t.Run("ours keeps", func(t *testing.T) {
		main, lane := repo(t)
		require.NoError(t, run(t, main, "ours"))
		require.Equal(t, "lane line\n", readSyncFile(t, filepath.Join(lane, "shared.txt")))
		syncAssertClean(t, lane)
	})
	t.Run("a union never brings a deleted file back", func(t *testing.T) {
		main, lane := repo(t)
		before := syncFingerprint(t, lane)
		var conflict *SyncConflictError
		require.ErrorAs(t, run(t, main, "union-lines"), &conflict)
		require.Equal(t, before, syncFingerprint(t, lane))
	})
}

// The executable bit comes from the side that was taken.
func TestSyncTheirsKeepsTheFileMode(t *testing.T) {
	main, lane := syncContentConflictRepo(t)
	syncGit(t, main, "update-index", "--chmod=+x", "shared.txt")
	syncGit(t, main, "commit", "-q", "-m", "executable")
	_, _, err := runSync(t, main, "task-a", syncCall{From: "main", FromSet: true, Strategies: []string{"shared.txt=theirs"}})
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(syncGit(t, lane, "ls-tree", "HEAD", "shared.txt"), "100755"))
}

// A failure after some conflicts were resolved restores the lane.
func TestSyncFailureInTheMiddleRestoresTheLane(t *testing.T) {
	main, lane := syncContentConflictRepo(t)
	hooks := filepath.Join(syncGit(t, main, "rev-parse", "--absolute-git-dir"), "hooks")
	require.NoError(t, os.MkdirAll(hooks, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(hooks, "pre-commit"), []byte("#!/bin/sh\nexit 1\n"), 0o755))
	before := syncFingerprint(t, lane)
	_, _, err := runSync(t, main, "task-a", syncCall{From: "main", FromSet: true, Strategies: []string{"shared.txt=theirs"}})
	require.ErrorContains(t, err, "the worktree is restored")
	require.Equal(t, before, syncFingerprint(t, lane))
	merging, err := mergeInProgress(t.Context(), lane)
	require.NoError(t, err)
	require.False(t, merging)
}
