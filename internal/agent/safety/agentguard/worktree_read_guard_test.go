package agentguard

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// makeOwnLaneFixture builds a main repo directory plus a linked lane
// worktree at `<tmp>/worktrees/task-a` whose `.git` FILE points into the
// main repo's worktrees registry, matching what git itself writes.
func makeOwnLaneFixture(t *testing.T) (main, worktree, subdir string) {
	t.Helper()
	main = t.TempDir()
	worktree = filepath.Join(t.TempDir(), "worktrees", "task-a")
	require.NoError(t, os.MkdirAll(worktree, 0o755))
	gitdir := filepath.Join(main, ".git", "worktrees", "task-a")
	require.NoError(t, os.WriteFile(
		filepath.Join(worktree, ".git"),
		[]byte("gitdir: "+gitdir+"\n"),
		0o644,
	))
	subdir = filepath.Join(worktree, "internal", "pkg")
	require.NoError(t, os.MkdirAll(subdir, 0o755))
	return main, worktree, subdir
}

// DECISION under test: a lane's own agent may run the read-only
// `rush worktree status|diff|log` forms ONLY for its own worktree — the
// slug must equal the basename of the linked worktree containing the cwd.
// `--all`, another lane's slug, non-linked checkouts and every other rush
// form remain refused.
func TestGuardAllowsOwnWorktreeReadCommands(t *testing.T) {
	_, worktree, subdir := makeOwnLaneFixture(t)

	t.Chdir(worktree)
	allowedStrings := []string{
		"rush worktree status task-a",
		"rush worktree status task-a --json --base origin/main",
		"rush worktree diff task-a --stat --base main -- internal/x.go",
		"rush worktree diff task-a",
		"rush worktree log task-a -n 5 --json",
		"rush worktree log task-a --range c1..c3",
		"env rush worktree status task-a",
	}
	for _, cmd := range allowedStrings {
		t.Run("string/"+cmd, func(t *testing.T) {
			require.NoError(t, Check(cmd), cmd)
		})
	}
	allowedArgv := [][]string{
		{"rush", "worktree", "status", "task-a"},
		{"rush", "worktree", "status", "task-a", "--json", "--base", "origin/main"},
		{"rush", "worktree", "diff", "task-a", "--stat", "--base", "main", "--", "internal/x.go"},
		{"rush", "worktree", "log", "task-a", "-n", "5", "--json"},
	}
	for _, argv := range allowedArgv {
		t.Run("argv/"+filepath.Join(argv...), func(t *testing.T) {
			require.NoError(t, CheckArgs(argv), "%v", argv)
		})
	}

	// A subdirectory of the lane worktree is still the agent's own root.
	t.Chdir(subdir)
	require.NoError(t, Check("rush worktree status task-a"))
}

func TestGuardRefusesWorktreeReadOutsideOwnLane(t *testing.T) {
	main, worktree, _ := makeOwnLaneFixture(t)

	t.Chdir(worktree)
	refused := []string{
		"rush worktree status other-lane",
		"rush worktree status --all",
		"rush worktree status --all --json",
		"rush worktree log other-lane",
		"rush worktree diff other-lane",
		"rush worktree merge task-a --into main",
		"rush worktree remove task-a",
		"rush worktree exec task-a -- git status",
		"rush worktree list",
		"rush worktree status task-a --bogus",
		"rush worktree diff task-a extra1 extra2",
		"rush run --worktree task-a",
	}
	for _, cmd := range refused {
		t.Run("string/"+cmd, func(t *testing.T) {
			err := Check(cmd)
			require.Error(t, err, cmd)
			var denied *DeniedError
			require.True(t, errors.As(err, &denied), "expected *DeniedError, got %T for: %s", err, cmd)
			require.Equal(t, "rush", denied.Tool)
		})
	}
	refusedArgv := [][]string{
		{"rush", "worktree", "status", "other-lane"},
		{"rush", "worktree", "status", "--all"},
		{"rush", "worktree", "exec", "task-a", "--", "git", "status"},
		{"rush", "run", "--worktree", "task-a"},
	}
	for _, argv := range refusedArgv {
		t.Run("argv/"+filepath.Join(argv...), func(t *testing.T) {
			err := CheckArgs(argv)
			require.Error(t, err, "%v", argv)
			var denied *DeniedError
			require.True(t, errors.As(err, &denied), "expected *DeniedError, got %T for: %v", err, argv)
			require.Equal(t, "rush", denied.Tool)
		})
	}

	// The main checkout is not a linked worktree: nothing is allowed.
	t.Chdir(main)
	err := Check("rush worktree status task-a")
	require.Error(t, err)
	var denied *DeniedError
	require.ErrorAs(t, err, &denied)
	require.ErrorAs(t, Check("rush worktree diff -- other-lane"), &denied)
	require.ErrorAs(t, CheckArgs([]string{"rush", "worktree", "diff", "--base", "main", "--", "other-lane"}), &denied)

	// A plain non-repo directory: also refused.
	t.Chdir(t.TempDir())
	err = Check("rush worktree status task-a")
	require.Error(t, err)
	require.ErrorAs(t, err, &denied)
}

// The commands that commit, publish or wait belong to the parent: a lane's agent
// gets none of them, even for its own worktree.
func TestGuardRefusesParentOnlyCommands(t *testing.T) {
	_, worktree, _ := makeOwnLaneFixture(t)
	t.Chdir(worktree)
	for _, argv := range [][]string{
		{"rush", "worktree", "commit", "task-a", "--all", "-m", "x"},
		{"rush", "worktree", "sync", "task-a"},
		{"rush", "worktree", "push", "task-a"},
		{"rush", "worktree", "pr", "task-a", "--title", "x", "--body", "x"},
		{"rush", "worktree", "land", "task-a", "--pr", "1"},
		{"rush", "worktree", "prune", "--merged-into", "main"},
		{"rush", "wait", "other-session"},
		{"rush", "ci", "wait", "1"},
		{"rush", "sessions", "verify", "task-a", "--verify", "echo"},
		{"rush", "whatsnew"},
		// The answer is the person's, and a resume drives paid turns.
		{"rush", "batch", "answer", "r1", "r1.1", "--stdin"},
		{"rush", "batch", "resume", "r1"},
	} {
		line := strings.Join(argv, " ")
		t.Run(line, func(t *testing.T) {
			var denied *DeniedError
			require.ErrorAs(t, Check(line), &denied)
			require.ErrorAs(t, CheckArgs(argv), &denied)
			require.ErrorAs(t, Check("rush lock run x -- "+line), &denied, "nor through the lock wrapper")
		})
	}
}
