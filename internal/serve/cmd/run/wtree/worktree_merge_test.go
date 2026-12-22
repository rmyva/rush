// Command-level tests for `rush worktree merge <slug> --into <branch>`
// against real temporary git repositories built with the existing wtree
// fixtures. Each test names the product regression its Revert-check
// catches.
package wtree

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/PHPCraftdream/rush/internal/kit/sys/gitcmd"
	sessionlock "github.com/PHPCraftdream/rush/internal/session/proc/sessionlock"
	"github.com/stretchr/testify/require"
)

// wtMergeMu serializes flag use on the shared worktreeMergeCmd cobra
// object across parallel tests.
var wtMergeMu sync.Mutex

// wtRunMerge invokes runWorktreeMerge with the given flags and returns
// its stdout plus the error (which may carry a typed ExitCode).
func wtRunMerge(t *testing.T, mainRoot, slug, into string, flags map[string]string) (string, error) {
	t.Helper()
	wtMergeMu.Lock()
	defer wtMergeMu.Unlock()
	wtRegisterCwdFlag(t, worktreeMergeCmd, mainRoot)
	require.NoError(t, worktreeMergeCmd.Flags().Set("into", into))
	for name, value := range flags {
		require.NoError(t, worktreeMergeCmd.Flags().Set(name, value))
	}
	worktreeMergeCmd.SetContext(t.Context())
	var out, errBuf bytes.Buffer
	worktreeMergeCmd.SetOut(&out)
	worktreeMergeCmd.SetErr(&errBuf)
	err := runWorktreeMerge(worktreeMergeCmd, []string{slug})
	// Reset flags so the next invocation starts clean.
	require.NoError(t, worktreeMergeCmd.Flags().Set("dry-run", "false"))
	require.NoError(t, worktreeMergeCmd.Flags().Set("ff", "false"))
	require.NoError(t, worktreeMergeCmd.Flags().Set("into", ""))
	require.NoError(t, worktreeMergeCmd.Flags().Set("keep-conflicts", "false"))
	require.NoError(t, worktreeMergeCmd.Flags().Set("json", "false"))
	require.NoError(t, worktreeMergeCmd.Flags().Set("force", "false"))
	require.NoError(t, worktreeMergeCmd.Flags().Set("message", ""))
	return out.String(), err
}

// wtMergeSetup builds a repo whose default branch is `target` and is
// checked out in the linked worktree <main>/worktrees/targetwt; the
// main checkout itself sits on a different branch so `target` is free
// for exactly one worktree. Returns the main root and the target
// worktree path.
func wtMergeSetup(t *testing.T) (main, target string) {
	t.Helper()
	main = makeWorktreeTestRepo(t)
	// No CRLF conversion: `git merge --abort` re-checks files out, and a
	// Windows autocrlf default would turn LF fixtures into CRLF, breaking the
	// byte-identical fingerprints below without any product fault.
	wtTestGitRun(t, main, "config", "core.autocrlf", "false")
	require.NoError(t, os.WriteFile(filepath.Join(main, ".gitignore"), []byte("worktrees/\n"), 0o644))
	wtTestGitRun(t, main, "add", ".")
	wtTestGitRun(t, main, "commit", "-q", "-m", "ignore worktrees")
	wtTestGitRun(t, main, "branch", "-m", "target")
	wtTestGitRun(t, main, "checkout", "-q", "-b", "held")
	target = filepath.Join(main, WorktreeDirName, "targetwt")
	wtTestGitRun(t, main, "worktree", "add", target, "target")
	return main, target
}

// wtMergeFingerprint captures everything a merge could touch: every ref
// of the repo containing dir plus dir's working-tree file bytes.
func wtMergeFingerprint(t *testing.T, dir string) string {
	t.Helper()
	parts := []string{dir + "\n" + wtTestGitRun(t, dir, "for-each-ref",
		"--format=%(refname) %(objectname)")}
	require.NoError(t, filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		base := filepath.Base(path)
		if d.IsDir() && (base == ".git" || base == ".rush" || base == WorktreeDirName) {
			return filepath.SkipDir
		}
		if d.IsDir() {
			return nil
		}
		data, readErr := os.ReadFile(path)
		require.NoError(t, readErr)
		parts = append(parts, path+"\x00"+string(data))
		return nil
	}))
	return strings.Join(parts, "\n====\n")
}

// wtMakeConflictScenario builds a repo where lane worktree task-a edits
// shared.txt in a way that conflicts with the target branch's edit;
// both trees stay clean.
func wtMakeConflictScenario(t *testing.T) (main, lane, target string) {
	t.Helper()
	main, target = wtMergeSetup(t)
	lane = wtAddWorktree(t, main, "task-a")
	require.NoError(t, os.WriteFile(filepath.Join(target, "shared.txt"), []byte("main line\n"), 0o644))
	wtTestGitRun(t, target, "add", ".")
	wtTestGitRun(t, target, "commit", "-q", "-m", "target edit")
	require.NoError(t, os.WriteFile(filepath.Join(lane, "shared.txt"), []byte("lane line\n"), 0o644))
	wtTestGitRun(t, lane, "add", ".")
	wtTestGitRun(t, lane, "commit", "-q", "-m", "lane edit")
	return main, lane, target
}

// wtMakeLaneCommit adds one clean commit (new file lane.txt) to the
// lane worktree task-a.
func wtMakeLaneCommit(t *testing.T, lane string) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(lane, "lane.txt"), []byte("lane\n"), 0o644))
	wtTestGitRun(t, lane, "add", ".")
	wtTestGitRun(t, lane, "commit", "-q", "-m", "lane work")
}

func TestWorktreeMergeCleanMerge(t *testing.T) {
	t.Parallel()
	// Revert-check: skip the merge commit or report the wrong file list
	// and an orchestrator cannot tell what a lane contributed.
	main, target := wtMergeSetup(t)
	lane := wtAddWorktree(t, main, "task-a")
	wtMakeLaneCommit(t, lane)

	out, err := wtRunMerge(t, main, "task-a", "target", nil)
	require.NoError(t, err)
	require.Contains(t, out, "merged task-a into target")
	require.Contains(t, out, "lane.txt")
	head := wtTestGitRun(t, target, "rev-parse", "HEAD")
	require.Contains(t, out, head)
	subject := wtTestGitRun(t, target, "log", "-1", "--format=%s", "HEAD")
	require.Contains(t, subject, "Merge branch 'task-a' into target")
	parents := wtTestGitRun(t, target, "log", "-1", "--format=%p", "HEAD")
	require.True(t, strings.Contains(parents, " "), "merge commit must have two parents: %q", parents)

	// Both worktrees clean after the merge.
	laneDirty, err := gitcmd.IsDirty(t.Context(), lane)
	require.NoError(t, err)
	require.False(t, laneDirty)
	targetDirty, err := gitcmd.IsDirty(t.Context(), target)
	require.NoError(t, err)
	require.False(t, targetDirty)
	require.Equal(t, wtTestGitRun(t, main, "rev-parse", "task-a"),
		wtTestGitRun(t, lane, "rev-parse", "HEAD"),
		"lane branch must be untouched by the merge")
}

func TestWorktreeMergeConflictAbortsAndExits66(t *testing.T) {
	t.Parallel()
	// Revert-check: skip the abort (or exit with a non-distinct code) and
	// a conflicted merge would leave the target half-merged while the
	// caller believes the command failed cleanly.
	main, lane, target := wtMakeConflictScenario(t)
	fingerprint := wtMergeFingerprint(t, target)
	laneFingerprint := wtMergeFingerprint(t, lane)

	out, err := wtRunMerge(t, main, "task-a", "target", nil)
	require.Error(t, err)
	var conflictErr *WorktreeMergeConflictError
	require.ErrorAs(t, err, &conflictErr)
	require.Equal(t, 66, conflictErr.ExitCode(), "exit 66 is the distinct conflict code")
	require.Contains(t, out, "shared.txt")
	require.Contains(t, out, "add-add")
	require.Equal(t, fingerprint, wtMergeFingerprint(t, target),
		"target refs and working tree must be byte-identical after the abort")
	require.Equal(t, laneFingerprint, wtMergeFingerprint(t, lane),
		"the lane worktree must be untouched")
}

func TestWorktreeMergeKeepConflictsLeavesState(t *testing.T) {
	t.Parallel()
	// Revert-check: abort despite --keep-conflicts and the operator loses
	// the conflicted state they explicitly asked to inspect.
	main, _, target := wtMakeConflictScenario(t)
	out, err := wtRunMerge(t, main, "task-a", "target",
		map[string]string{"keep-conflicts": "true"})
	require.NoError(t, err, "--keep-conflicts reports success")
	require.Contains(t, out, "left in place")
	require.Contains(t, out, "git merge --abort")
	require.Contains(t, out, "shared.txt")

	// The conflicted state is really there, and the printed hint works.
	status := wtTestGitRun(t, target, "status", "--porcelain")
	require.Contains(t, status, "AA shared.txt")
	require.Contains(t, out, filepath.Clean(target),
		"the hint must name the directory to run the abort in")
	wtTestGitRun(t, target, "merge", "--abort")
	require.Equal(t, "", wtTestGitRun(t, target, "status", "--porcelain"),
		"after the abort the target is restored")
}

func TestWorktreeMergeDryRunTouchesNothing(t *testing.T) {
	t.Parallel()
	// Revert-check: let --dry-run run a real merge and a read-only
	// orchestrator probe would rewrite the target branch.
	main, _, target := wtMakeConflictScenario(t)
	fingerprint := wtMergeFingerprint(t, target)

	out, err := wtRunMerge(t, main, "task-a", "target",
		map[string]string{"dry-run": "true"})
	require.NoError(t, err)
	require.Contains(t, out, "would conflict")
	require.Contains(t, out, "shared.txt")
	require.Contains(t, out, "add-add")
	require.Equal(t, fingerprint, wtMergeFingerprint(t, target),
		"a dry run must not change refs or working trees")
}

func TestWorktreeMergeDryRunWouldMerge(t *testing.T) {
	t.Parallel()
	// Revert-check: a dry run that reports would_merge must agree with a
	// real run on the changed file list.
	main, _ := wtMergeSetup(t)
	lane := wtAddWorktree(t, main, "task-a")
	wtMakeLaneCommit(t, lane)

	out, err := wtRunMerge(t, main, "task-a", "target",
		map[string]string{"dry-run": "true"})
	require.NoError(t, err)
	require.Contains(t, out, "would merge")

	// The real run succeeds and touches the same file.
	realOut, err := wtRunMerge(t, main, "task-a", "target", nil)
	require.NoError(t, err)
	require.Contains(t, realOut, "lane.txt")
}

func TestWorktreeMergeAlreadyMergedExitsZero(t *testing.T) {
	t.Parallel()
	// Revert-check: treat already-merged as an error and a repeated
	// orchestration step would fail spuriously.
	main, _ := wtMergeSetup(t)
	lane := wtAddWorktree(t, main, "task-a")
	wtMakeLaneCommit(t, lane)
	_, err := wtRunMerge(t, main, "task-a", "target", nil)
	require.NoError(t, err)

	out, err := wtRunMerge(t, main, "task-a", "target", nil)
	require.NoError(t, err, "already merged must exit 0")
	require.Contains(t, out, "already merged")
}

func TestWorktreeMergeJSONOutput(t *testing.T) {
	t.Parallel()
	// Revert-check: change the JSON contract and orchestrators parsing
	// rush worktree merge --json break.
	main, target := wtMergeSetup(t)
	lane := wtAddWorktree(t, main, "task-a")
	wtMakeLaneCommit(t, lane)

	out, err := wtRunMerge(t, main, "task-a", "target", map[string]string{"json": "true"})
	require.NoError(t, err)
	line := strings.TrimSpace(out)
	var report worktreeMergeReport
	require.NoError(t, json.Unmarshal([]byte(line), &report))
	require.Equal(t, "task-a", report.Slug)
	require.Equal(t, "task-a", report.LaneBranch)
	require.Equal(t, "target", report.Target)
	require.Equal(t, "merged", report.Result)
	require.Len(t, report.Files, 1)
	require.Equal(t, "lane.txt", report.Files[0].Path)
	require.Equal(t, "A", report.Files[0].Status)
	require.Equal(t, wtTestGitRun(t, target, "rev-parse", "HEAD"), report.MergeCommit)
	require.Empty(t, report.Conflicts)
}

func TestWorktreeMergeRefusals(t *testing.T) {
	t.Parallel()
	// Revert-check: any refusal that proceeds to merge changes state the
	// operator never agreed to change.
	t.Run("slug not found", func(t *testing.T) {
		t.Parallel()
		main, _ := wtMergeSetup(t)
		fps := wtMergeFps(t, main)
		out, err := wtRunMerge(t, main, "nope", "target", nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "nope is not a rush-managed worktree")
		require.Equal(t, "", strings.TrimSpace(out))
		wtMergeRequireSameFps(t, fps, main)
	})

	t.Run("target branch does not exist", func(t *testing.T) {
		t.Parallel()
		main, target := wtMergeSetup(t)
		lane := wtAddWorktree(t, main, "task-a")
		fps := wtMergeFps(t, main, target, lane)
		_, err := wtRunMerge(t, main, "task-a", "ghost", nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "target branch ghost does not exist")
		wtMergeRequireSameFps(t, fps, main, target, lane)
	})

	t.Run("target branch not checked out", func(t *testing.T) {
		t.Parallel()
		main := makeWorktreeTestRepo(t)
		require.NoError(t, os.WriteFile(filepath.Join(main, ".gitignore"), []byte("worktrees/\n"), 0o644))
		wtTestGitRun(t, main, "add", ".")
		wtTestGitRun(t, main, "commit", "-q", "-m", "ignore worktrees")
		wtTestGitRun(t, main, "branch", "-m", "target")
		wtTestGitRun(t, main, "checkout", "-q", "-b", "held")
		wt := wtAddWorktree(t, main, "task-a")
		fps := wtMergeFps(t, main, wt)
		_, err := wtRunMerge(t, main, "task-a", "target", nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "not checked out in any worktree")
		wtMergeRequireSameFps(t, fps, main, wt)
	})

	t.Run("target checked out twice", func(t *testing.T) {
		t.Parallel()
		main, _ := wtMergeSetup(t)
		wtAddWorktree(t, main, "task-a")
		// git refuses a duplicate checkout without --force; the guard
		// below is defense against worktrees registered out-of-band.
		wtTestGitRun(t, main, "worktree", "add", "--force",
			filepath.Join(main, WorktreeDirName, "twice"), "target")
		fps := wtMergeFps(t, main, filepath.Join(main, WorktreeDirName, "targetwt"))
		_, err := wtRunMerge(t, main, "task-a", "target", nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "checked out in 2 worktrees")
		wtMergeRequireSameFps(t, fps, main, filepath.Join(main, WorktreeDirName, "targetwt"))
	})

	t.Run("lane dirty", func(t *testing.T) {
		t.Parallel()
		main, _ := wtMergeSetup(t)
		wt := wtAddWorktree(t, main, "task-a")
		require.NoError(t, os.WriteFile(filepath.Join(wt, "dirty.txt"), []byte("x\n"), 0o644))
		_, err := wtRunMerge(t, main, "task-a", "target", nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "worktree task-a has uncommitted or untracked changes")
	})

	t.Run("target dirty names the file", func(t *testing.T) {
		t.Parallel()
		main, target := wtMergeSetup(t)
		wtAddWorktree(t, main, "task-a")
		require.NoError(t, os.WriteFile(filepath.Join(target, "dirty.txt"), []byte("x\n"), 0o644))
		lane := filepath.Join(main, WorktreeDirName, "task-a")
		fps := wtMergeFps(t, main, target, lane)
		_, err := wtRunMerge(t, main, "task-a", "target", nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "is dirty")
		require.Contains(t, err.Error(), "dirty.txt", "refusal must name WHICH file is dirty")
		wtMergeRequireSameFps(t, fps, main, target, lane)
	})

	t.Run("lane worktree detached", func(t *testing.T) {
		t.Parallel()
		main, _ := wtMergeSetup(t)
		wtTestGitRun(t, main, "worktree", "add", "--detach",
			filepath.Join(main, WorktreeDirName, "task-a"))
		fps := wtMergeFps(t, main, filepath.Join(main, WorktreeDirName, "targetwt"),
			filepath.Join(main, WorktreeDirName, "task-a"))
		_, err := wtRunMerge(t, main, "task-a", "target", nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "detached")
		wtMergeRequireSameFps(t, fps, main, filepath.Join(main, WorktreeDirName, "targetwt"),
			filepath.Join(main, WorktreeDirName, "task-a"))
	})

	t.Run("lane live lock refuses", func(t *testing.T) {
		t.Parallel()
		main, target := wtMergeSetup(t)
		lane := wtAddWorktree(t, main, "task-a")
		fps := wtMergeFps(t, main, target, lane)
		lock, err := sessionlock.TryAcquireSessionLock(filepath.Join(main, ".rush"), "task-a")
		require.NoError(t, err)
		defer lock.Release()
		_, err = wtRunMerge(t, main, "task-a", "target", nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "live run")
		require.Contains(t, err.Error(), "session lock")
		wtMergeRequireSameFps(t, fps, main, target, lane)
	})

	t.Run("missing --into", func(t *testing.T) {
		t.Parallel()
		main, _ := wtMergeSetup(t)
		wtAddWorktree(t, main, "task-a")
		fps := wtMergeFps(t, main)
		_, err := wtRunMerge(t, main, "task-a", "", nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "--into <branch> is required")
		wtMergeRequireSameFps(t, fps, main)
	})

	t.Run("keep-conflicts with dry-run refused", func(t *testing.T) {
		t.Parallel()
		main, _ := wtMergeSetup(t)
		wtAddWorktree(t, main, "task-a")
		fps := wtMergeFps(t, main, filepath.Join(main, WorktreeDirName, "targetwt"))
		_, err := wtRunMerge(t, main, "task-a", "target",
			map[string]string{"dry-run": "true", "keep-conflicts": "true"})
		require.Error(t, err)
		require.Contains(t, err.Error(), "cannot be combined")
		wtMergeRequireSameFps(t, fps, main, filepath.Join(main, WorktreeDirName, "targetwt"))
	})
}

func TestWorktreeMergeMessageFlag(t *testing.T) {
	t.Parallel()
	// Revert-check: drop --message (or add a trailer) and the operator's
	// merge explanation is lost from history.
	main, target := wtMergeSetup(t)
	lane := wtAddWorktree(t, main, "task-a")
	wtMakeLaneCommit(t, lane)

	_, err := wtRunMerge(t, main, "task-a", "target",
		map[string]string{"message": "Reviewed lane output."})
	require.NoError(t, err)
	body := wtTestGitRun(t, target, "log", "-1", "--format=%B", "HEAD")
	require.Contains(t, body, "Merge branch 'task-a' into target\n\nReviewed lane output.")
}

// wtMergeFps fingerprints several directories at once.
func wtMergeFps(t *testing.T, dirs ...string) []string {
	t.Helper()
	fps := make([]string, 0, len(dirs))
	for _, dir := range dirs {
		fps = append(fps, wtMergeFingerprint(t, dir))
	}
	return fps
}

// wtMergeRequireSameFps asserts nothing under dirs changed.
func wtMergeRequireSameFps(t *testing.T, before []string, dirs ...string) {
	t.Helper()
	for i, dir := range dirs {
		require.Equal(t, before[i], wtMergeFingerprint(t, dir),
			"refusal must change nothing (dir %s)", dir)
	}
}

// wtRunMergeJSON runs a merge with --json and parses the stdout into a
// report; stdout must be exactly ONE JSON document.
func wtRunMergeJSON(t *testing.T, mainRoot, slug, into string, flags map[string]string) (worktreeMergeReport, error) {
	t.Helper()
	merged := map[string]string{"json": "true"}
	for k, v := range flags {
		merged[k] = v
	}
	out, err := wtRunMerge(t, mainRoot, slug, into, merged)
	line := strings.TrimSpace(out)
	var report worktreeMergeReport
	dec := json.NewDecoder(strings.NewReader(line))
	require.NoError(t, dec.Decode(&report), "stdout must be a single JSON document: %q", line)
	var extra json.RawMessage
	dupErr := dec.Decode(&extra)
	require.True(t, errors.Is(dupErr, io.EOF),
		"stdout must contain exactly one JSON document, got %q", line)
	return report, err
}

// wtMakeContentConflictScenario: both sides edit the SAME line of the
// existing shared.txt (a real UU content conflict) and the lane also
// adds lane.txt, which merges cleanly — the report must name ONLY
// shared.txt as a conflict.
func wtMakeContentConflictScenario(t *testing.T) (main, lane, target string) {
	t.Helper()
	main, target = wtMergeSetup(t)
	require.NoError(t, os.WriteFile(filepath.Join(target, "shared.txt"), []byte("base\n"), 0o644))
	wtTestGitRun(t, target, "add", ".")
	wtTestGitRun(t, target, "commit", "-q", "-m", "base shared")
	lane = filepath.Join(main, WorktreeDirName, "task-a")
	wtTestGitRun(t, main, "worktree", "add", "-b", "task-a", lane, "target")
	require.NoError(t, os.WriteFile(filepath.Join(target, "shared.txt"), []byte("target line\n"), 0o644))
	wtTestGitRun(t, target, "commit", "-am", "target line")
	require.NoError(t, os.WriteFile(filepath.Join(lane, "shared.txt"), []byte("lane line\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(lane, "lane.txt"), []byte("clean merge\n"), 0o644))
	wtTestGitRun(t, lane, "add", ".")
	wtTestGitRun(t, lane, "commit", "-qm", "lane line + lane.txt")
	return main, lane, target
}

// wtMakeDeleteModifyScenario: the target deletes shared.txt while the
// lane modifies it and adds lane.txt cleanly.
func wtMakeDeleteModifyScenario(t *testing.T) (main, lane, target string) {
	t.Helper()
	main, target = wtMergeSetup(t)
	require.NoError(t, os.WriteFile(filepath.Join(target, "shared.txt"), []byte("base\n"), 0o644))
	wtTestGitRun(t, target, "add", ".")
	wtTestGitRun(t, target, "commit", "-q", "-m", "base shared")
	lane = filepath.Join(main, WorktreeDirName, "task-a")
	wtTestGitRun(t, main, "worktree", "add", "-b", "task-a", lane, "target")
	wtTestGitRun(t, target, "rm", "-q", "shared.txt")
	wtTestGitRun(t, target, "commit", "-qm", "delete shared")
	require.NoError(t, os.WriteFile(filepath.Join(lane, "shared.txt"), []byte("lane edit\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(lane, "lane.txt"), []byte("clean merge\n"), 0o644))
	wtTestGitRun(t, lane, "add", ".")
	wtTestGitRun(t, lane, "commit", "-qm", "modify shared + lane.txt")
	return main, lane, target
}

func TestWorktreeMergeConflictReportOnlyUnmerged(t *testing.T) {
	t.Parallel()
	// P1-1: auto-merged files staged during a conflicted merge (porcelain
	// "A "/"M " lines) must NOT be reported as conflicts; only unmerged
	// codes (AA DD AU UA DU UD UU) count.
	t.Run("content UU", func(t *testing.T) {
		t.Parallel()
		main, _, _ := wtMakeContentConflictScenario(t)
		report, err := wtRunMergeJSON(t, main, "task-a", "target", nil)
		var conflictErr *WorktreeMergeConflictError
		require.ErrorAs(t, err, &conflictErr)
		require.Equal(t, 66, conflictErr.ExitCode())
		require.Equal(t, []WorktreeMergeConflict{{Path: "shared.txt", Kind: "content"}},
			report.Conflicts, "conflicts must be exactly the UU file")
	})

	t.Run("delete modify", func(t *testing.T) {
		t.Parallel()
		main, _, _ := wtMakeDeleteModifyScenario(t)
		report, err := wtRunMergeJSON(t, main, "task-a", "target", nil)
		var conflictErr *WorktreeMergeConflictError
		require.ErrorAs(t, err, &conflictErr)
		require.Equal(t, []WorktreeMergeConflict{{Path: "shared.txt", Kind: "delete-modify"}},
			report.Conflicts, "conflicts must be exactly the delete/modify file")
	})
}

func TestWorktreeMergeDryRunReportsFiles(t *testing.T) {
	t.Parallel()
	// P1-2: --dry-run must report the same files (and conflicts) a real
	// run would, asserted on parsed JSON, not substrings.
	t.Run("would merge files", func(t *testing.T) {
		t.Parallel()
		main, _ := wtMergeSetup(t)
		lane := wtAddWorktree(t, main, "task-a")
		wtMakeLaneCommit(t, lane)
		dry, err := wtRunMergeJSON(t, main, "task-a", "target", map[string]string{"dry-run": "true"})
		require.NoError(t, err)
		require.Equal(t, "would_merge", dry.Result)
		require.Equal(t, []WorktreeMergeFile{{Path: "lane.txt", Status: "A"}}, dry.Files,
			"dry run must compute the changed files from the merge-tree result")

		real, err := wtRunMergeJSON(t, main, "task-a", "target", nil)
		require.NoError(t, err)
		require.Equal(t, "merged", real.Result)
		require.Equal(t, dry.Files, real.Files, "dry run and real run must agree on files")
	})

	t.Run("add-add conflicts deduped to one entry", func(t *testing.T) {
		t.Parallel()
		main, _, _ := wtMakeConflictScenario(t)
		report, err := wtRunMergeJSON(t, main, "task-a", "target", map[string]string{"dry-run": "true"})
		require.NoError(t, err)
		require.Equal(t, "would_conflict", report.Result)
		require.Len(t, report.Conflicts, 1, "merge-tree prints one entry per stage; dedup by path")
		require.Equal(t, "shared.txt", report.Conflicts[0].Path)
		require.Equal(t, "add-add", report.Conflicts[0].Kind)

		real, err := wtRunMergeJSON(t, main, "task-a", "target", nil)
		var conflictErr *WorktreeMergeConflictError
		require.ErrorAs(t, err, &conflictErr)
		require.Equal(t, report.Conflicts, real.Conflicts,
			"dry run and real run must agree on conflicts")
	})

	t.Run("content conflict agrees with real run", func(t *testing.T) {
		t.Parallel()
		main, _, _ := wtMakeContentConflictScenario(t)
		dry, err := wtRunMergeJSON(t, main, "task-a", "target", map[string]string{"dry-run": "true"})
		require.NoError(t, err)
		require.Equal(t, "would_conflict", dry.Result)
		real, err := wtRunMergeJSON(t, main, "task-a", "target", nil)
		var conflictErr *WorktreeMergeConflictError
		require.ErrorAs(t, err, &conflictErr)
		require.Equal(t, dry.Conflicts, real.Conflicts)
	})
}

func TestWorktreeMergeFastForwardFilesFromPreHead(t *testing.T) {
	t.Parallel()
	// P2b: the files report must come from pre..head, not head^1..head
	// (head^1 is wrong for a multi-commit fast-forward).
	main, _ := wtMergeSetup(t)
	lane := wtAddWorktree(t, main, "task-a")
	require.NoError(t, os.WriteFile(filepath.Join(lane, "lane1.txt"), []byte("1\n"), 0o644))
	wtTestGitRun(t, lane, "add", ".")
	wtTestGitRun(t, lane, "commit", "-qm", "lane one")
	require.NoError(t, os.WriteFile(filepath.Join(lane, "lane2.txt"), []byte("2\n"), 0o644))
	wtTestGitRun(t, lane, "add", ".")
	wtTestGitRun(t, lane, "commit", "-qm", "lane two")

	report, err := wtRunMergeJSON(t, main, "task-a", "target", map[string]string{"ff": "true"})
	require.NoError(t, err)
	require.Equal(t, "merged", report.Result)
	pre := wtTestGitRun(t, main, "rev-parse", "target")
	_ = pre
	require.ElementsMatch(t,
		[]string{"lane1.txt", "lane2.txt"},
		[]string{report.Files[0].Path, report.Files[1].Path},
		"an --ff merge must report BOTH lane commits' files (pre..head)")
}

func TestWorktreeMergeIntoMainCheckout(t *testing.T) {
	t.Parallel()
	// P2c: the primary real-world case — <branch> is checked out in the
	// MAIN checkout, not a linked worktree.
	main := makeWorktreeTestRepo(t)
	require.NoError(t, os.WriteFile(filepath.Join(main, ".gitignore"), []byte("worktrees/\n"), 0o644))
	wtTestGitRun(t, main, "add", ".")
	wtTestGitRun(t, main, "commit", "-q", "-m", "ignore worktrees")
	wtTestGitRun(t, main, "branch", "-m", "target")
	lane := wtAddWorktree(t, main, "task-a")
	wtMakeLaneCommit(t, lane)

	report, err := wtRunMergeJSON(t, main, "task-a", "target", nil)
	require.NoError(t, err)
	require.Equal(t, "merged", report.Result)
	require.Contains(t, wtTestGitRun(t, main, "rev-parse", "HEAD"), report.MergeCommit)
	require.Contains(t, wtTestGitRun(t, main, "log", "-1", "--format=%s"),
		"Merge branch 'task-a' into target")
	require.Len(t, report.Files, 1)
	require.Equal(t, "lane.txt", report.Files[0].Path)
}

func TestWorktreeMergeKeepConflictsJSONSingleDoc(t *testing.T) {
	t.Parallel()
	// P2a: --keep-conflicts --json prints exactly ONE JSON document on
	// stdout (the prose undo hint goes to stderr).
	main, _, _ := wtMakeConflictScenario(t)
	report, err := wtRunMergeJSON(t, main, "task-a", "target",
		map[string]string{"keep-conflicts": "true"})
	require.NoError(t, err)
	require.Equal(t, "conflict", report.Result)
	require.Equal(t, []WorktreeMergeConflict{{Path: "shared.txt", Kind: "add-add"}}, report.Conflicts)
	require.Equal(t, []WorktreeMergeFile{}, report.Files)
}

func TestWorktreeMergeSoftResultsExitZero(t *testing.T) {
	t.Parallel()
	// P2e: --dry-run and --keep-conflicts exit 0 even when they report a
	// conflict; 66 is only for a real aborted conflict. The help says so.
	require.Contains(t, worktreeMergeCmd.Long, "exits 0 even",
		"help must document that --keep-conflicts/--dry-run exit 0")
	main, _, _ := wtMakeConflictScenario(t)
	dryOut, dryErr := wtRunMerge(t, main, "task-a", "target",
		map[string]string{"dry-run": "true", "json": "true"})
	require.NoError(t, dryErr, "dry-run conflict must exit 0")
	require.Contains(t, dryOut, "would_conflict")
	keepOut, keepErr := wtRunMerge(t, main, "task-a", "target",
		map[string]string{"keep-conflicts": "true"})
	require.NoError(t, keepErr, "keep-conflicts must exit 0")
	require.Contains(t, keepOut, "left in place")
}
