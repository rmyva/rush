package wtprune_test

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdtest"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/run/wtree"
	sessionlock "github.com/PHPCraftdream/rush/internal/session/proc/sessionlock"
	"github.com/spf13/cobra"
)

// fixture is one throwaway git repository with a main checkout.
type fixture struct {
	t    *testing.T
	root string
	main string
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	cmdtest.RestoreWorkingDir(t)
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks: %v", err)
	}
	f := &fixture{t: t, root: root, main: filepath.Join(root, "main")}
	if err := os.MkdirAll(f.main, 0o755); err != nil {
		t.Fatalf("mkdir main: %v", err)
	}
	f.git("init", "-q")
	f.git("symbolic-ref", "HEAD", "refs/heads/main")
	f.git("config", "user.email", "t@example.com")
	f.git("config", "user.name", "t")
	f.git("config", "core.autocrlf", "false")
	f.write(f.main, ".gitignore", ".rush/\nworktrees/\n")
	f.write(f.main, "README.md", "main\n")
	f.git("add", ".")
	f.git("commit", "-q", "-m", "init")
	return f
}

// git runs one git command in dir and requires success.
func (f *fixture) git(args ...string) string {
	return f.gitIn(f.main, args...)
}

func (f *fixture) gitIn(dir string, args ...string) string {
	f.t.Helper()
	out, err := f.gitTry(dir, args...)
	if err != nil {
		f.t.Fatalf("git %s in %s: %v", strings.Join(args, " "), dir, err)
	}
	return out
}

func (f *fixture) gitTry(dir string, args ...string) (string, error) {
	f.t.Helper()
	return f.gitEnv(dir, nil, args...)
}

// gitEnv runs git with extra environment entries (e.g. commit dates).
func (f *fixture) gitEnv(dir string, extra []string, args ...string) (string, error) {
	f.t.Helper()
	cmd := platform.Command(context.Background(), "git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), extra...)
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return string(out), err
	}
	return strings.TrimSpace(string(out)), nil
}

func (f *fixture) write(dir, name, content string) {
	f.t.Helper()
	path := filepath.Join(dir, name)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		f.t.Fatalf("mkdir for %s: %v", path, err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		f.t.Fatalf("write %s: %v", path, err)
	}
}

// addLane creates a rush-managed worktree with branch <slug> at main's tip.
func (f *fixture) addLane(slug string) string {
	f.t.Helper()
	f.git("worktree", "add", "-b", slug, filepath.Join("worktrees", slug))
	return filepath.Join(f.main, "worktrees", slug)
}

// addMergedLane creates a lane that did work and is merged into main.
func (f *fixture) addMergedLane(slug string) string {
	f.t.Helper()
	wt := f.addLane(slug)
	f.commitIn(wt, slug+".txt", "")
	f.git("merge", "-q", "--no-ff", "-m", "merge "+slug, slug)
	return wt
}

// commitIn commits a new file in dir; dates override the commit time.
func (f *fixture) commitIn(dir, file, date string) {
	f.t.Helper()
	f.write(dir, file, file+"\n")
	var extra []string
	if date != "" {
		extra = []string{"GIT_COMMITTER_DATE=" + date, "GIT_AUTHOR_DATE=" + date}
	}
	if _, err := f.gitEnv(dir, extra, "add", "."); err != nil {
		f.t.Fatalf("git add in %s: %v", dir, err)
	}
	if _, err := f.gitEnv(dir, extra, "commit", "-q", "-m", file); err != nil {
		f.t.Fatalf("git commit in %s: %v", dir, err)
	}
}

// pruneOut holds one prune invocation's captured output.
type pruneOut struct {
	Stdout string
	Stderr string
}

func (f *fixture) runPrune(flags map[string]string) (pruneOut, error) {
	f.t.Helper()
	pruneCmd, _ := findPruneAndRemove()
	for k, v := range flags {
		if err := pruneCmd.Flags().Set(k, v); err != nil {
			f.t.Fatalf("set --%s: %v", k, err)
		}
	}
	var stdout, stderr bytes.Buffer
	pruneCmd.SetOut(&stdout)
	pruneCmd.SetErr(&stderr)
	pruneCmd.SetContext(context.Background())
	err := pruneCmd.RunE(pruneCmd, nil)
	return pruneOut{Stdout: stdout.String(), Stderr: stderr.String()}, err
}

// findPruneAndRemove digs the fresh prune and remove commands out of the
// real worktree command tree and registers a local cwd flag, mirroring
// how the root command provides --cwd persistently.
func findPruneAndRemove() (*cobra.Command, *cobra.Command) {
	worktreeCmd := wtree.NewWorktreeCmd()
	var pruneCmd, removeCmd *cobra.Command
	for _, c := range worktreeCmd.Commands() {
		switch c.Name() {
		case "prune":
			pruneCmd = c
		case "remove":
			removeCmd = c
		}
	}
	if pruneCmd.Flags().Lookup("cwd") == nil {
		pruneCmd.Flags().String("cwd", "", "fixture cwd flag")
	}
	if removeCmd.Flags().Lookup("cwd") == nil {
		removeCmd.Flags().String("cwd", "", "fixture cwd flag")
	}
	return pruneCmd, removeCmd
}

func requireNoError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func requireErrorContains(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error containing %q, got nil", want)
	}
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("error %q does not contain %q", err.Error(), want)
	}
}

func (f *fixture) mainTreeState() string {
	refs, _ := f.gitTry(f.main, "for-each-ref")
	wts, _ := f.gitTry(f.main, "worktree", "list", "--porcelain")
	st, _ := f.gitTry(f.main, "status", "--porcelain")
	return refs + "\x00" + wts + "\x00" + st
}

func (f *fixture) laneStatus(wt string) string {
	out, _ := f.gitTry(wt, "status", "--porcelain")
	return out
}

func TestMain(m *testing.M) {
	wtree.NewWorktreeCmd()
	cmdtest.Main(m)
}

// Revert-check: kills a mutant that drops the removal invocation or
// mis-wires the remove sibling (dir, registration, branch must go).
func TestPruneRemovesMergedWorktree(t *testing.T) {
	f := newFixture(t)
	f.addMergedLane("lane1")
	out, err := f.runPrune(map[string]string{"merged-into": "main", "cwd": f.main})
	requireNoError(t, err)
	if !strings.Contains(out.Stdout, "removed lane1\n") {
		t.Fatalf("stdout %q lacks `removed lane1`", out.Stdout)
	}
	if _, err := os.Stat(filepath.Join(f.main, "worktrees", "lane1")); !os.IsNotExist(err) {
		t.Fatalf("worktree dir still exists: err=%v", err)
	}
	if wts, _ := f.gitTry(f.main, "worktree", "list", "--porcelain"); strings.Contains(wts, "lane1") {
		t.Fatalf("worktree still registered:\n%s", wts)
	}
	if _, err := f.gitTry(f.main, "rev-parse", "--verify", "refs/heads/lane1"); err == nil {
		t.Fatalf("branch lane1 still exists")
	}
	if wts, _ := f.gitTry(f.main, "worktree", "list", "--porcelain"); !strings.Contains(wts, filepath.ToSlash(f.main)) {
		t.Fatalf("main checkout missing from worktree list:\n%s", wts)
	}
}

// Revert-check: kills a mutant that inverts/drops the merge-base
// ancestry check (an unmerged lane would be removed instead of kept).
func TestPruneSkipsUnmergedWorktree(t *testing.T) {
	f := newFixture(t)
	wt := f.addLane("lane2")
	f.commitIn(wt, "feature.txt", "")
	before := f.mainTreeState()
	statusBefore := f.laneStatus(wt)
	out, err := f.runPrune(map[string]string{"merged-into": "main", "cwd": f.main})
	requireNoError(t, err)
	if !strings.Contains(out.Stdout,
		"skipped lane2 (branch lane2 is not fully merged into main)") {
		t.Fatalf("stdout %q lacks unmerged skip reason", out.Stdout)
	}
	if _, err := os.Stat(wt); err != nil {
		t.Fatalf("worktree dir gone: %v", err)
	}
	if after := f.mainTreeState(); after != before {
		t.Fatalf("state changed:\nbefore %q\nafter  %q", before, after)
	}
	if status := f.laneStatus(wt); status != statusBefore {
		t.Fatalf("worktree status changed: %q -> %q", statusBefore, status)
	}
}

// Revert-check: kills a mutant that drops the IsDirty pre-decision
// check (a dirty lane would be reported/removed as clean).
func TestPruneSkipsDirtyWorktree(t *testing.T) {
	f := newFixture(t)
	wt := f.addLane("lane3")
	f.write(wt, "untracked.txt", "junk\n")
	out, err := f.runPrune(map[string]string{"merged-into": "main", "cwd": f.main})
	requireNoError(t, err)
	if !strings.Contains(out.Stdout,
		"skipped lane3 (dirty (uncommitted or untracked changes))") {
		t.Fatalf("stdout %q lacks dirty skip reason", out.Stdout)
	}
	if _, err := os.Stat(filepath.Join(wt, "untracked.txt")); err != nil {
		t.Fatalf("untracked file gone: %v", err)
	}
	if _, err := f.gitTry(f.main, "rev-parse", "--verify", "refs/heads/lane3"); err != nil {
		t.Fatalf("branch lane3 deleted: %v", err)
	}
}

// Revert-check: kills a mutant that drops the live-session probe or
// mis-wires LiveSession (a locked lane would be removed while held).
func TestPruneSkipsLiveSessionThenRemoves(t *testing.T) {
	f := newFixture(t)
	f.addMergedLane("lane4")
	lock, err := sessionlock.TryAcquireSessionLock(filepath.Join(f.main, ".rush"), "lane4")
	requireNoError(t, err)
	out, err := f.runPrune(map[string]string{"merged-into": "main", "cwd": f.main})
	requireNoError(t, err)
	if !strings.Contains(out.Stdout, "live session lane4 holds a lock") {
		t.Fatalf("stdout %q lacks live session reason", out.Stdout)
	}
	dry, err := f.runPrune(map[string]string{
		"merged-into": "main", "dry-run": "true", "cwd": f.main,
	})
	requireNoError(t, err)
	if !strings.Contains(dry.Stdout, "would_skip") ||
		!strings.Contains(dry.Stdout, "live session lane4 holds a lock") {
		t.Fatalf("dry-run output %q lacks live-session would_skip", dry.Stdout)
	}
	requireNoError(t, lock.Release())
	out, err = f.runPrune(map[string]string{"merged-into": "main", "cwd": f.main})
	requireNoError(t, err)
	if !strings.Contains(out.Stdout, "removed lane4\n") {
		t.Fatalf("stdout %q lacks removal after release", out.Stdout)
	}
}

// commitOnMain makes a commit on main (with optional dated commit),
// then adds the lane at main's tip so the lane is fully merged.
func (f *fixture) commitOnMainThenLane(slug, file, date string) string {
	f.t.Helper()
	f.commitIn(f.main, file, date)
	var created []string
	if date != "" {
		created = []string{"GIT_COMMITTER_DATE=" + date}
	}
	if _, err := f.gitEnv(f.main, created, "worktree", "add", "-b", slug, filepath.Join("worktrees", slug)); err != nil {
		f.t.Fatalf("git worktree add %s: %v", slug, err)
	}
	return filepath.Join(f.main, "worktrees", slug)
}

// Revert-check: kills a mutant that drops the --older-than filter or
// the session-activity artifact scan (fresh lanes/files would be pruned).
func TestPruneOlderThan(t *testing.T) {
	f := newFixture(t)
	f.commitOnMainThenLane("old", "aged.txt", "2020-01-01T00:00:00Z")
	out, err := f.runPrune(map[string]string{
		"merged-into": "main", "older-than": "30d", "cwd": f.main,
	})
	requireNoError(t, err)
	if !strings.Contains(out.Stdout, "removed old\n") {
		t.Fatalf("stdout %q lacks removal of old lane", out.Stdout)
	}

	f.commitOnMainThenLane("fresh", "new.txt", "")
	out, err = f.runPrune(map[string]string{
		"merged-into": "main", "older-than": "30d", "cwd": f.main,
	})
	requireNoError(t, err)
	if !strings.Contains(out.Stdout, "skipped fresh (newer than --older-than 30d)") {
		t.Fatalf("stdout %q lacks newer-than skip reason", out.Stdout)
	}

	// Created today from an old commit: not an old lane.
	f.commitIn(f.main, "aged3.txt", "2020-01-01T00:00:00Z")
	f.addLane("young")
	out, err = f.runPrune(map[string]string{
		"merged-into": "main", "older-than": "30d", "cwd": f.main,
	})
	requireNoError(t, err)
	if !strings.Contains(out.Stdout, "skipped young (newer than --older-than 30d)") {
		t.Fatalf("stdout %q removed a lane created today", out.Stdout)
	}

	f.commitOnMainThenLane("mirror", "aged2.txt", "2020-01-01T00:00:00Z")
	stdinDir := filepath.Join(f.main, ".rush", "stdin")
	if err := os.MkdirAll(stdinDir, 0o755); err != nil {
		t.Fatalf("mkdir stdin: %v", err)
	}
	f.write(stdinDir, "mirror.out", "recent activity\n")
	out, err = f.runPrune(map[string]string{
		"merged-into": "main", "older-than": "30d", "cwd": f.main,
	})
	requireNoError(t, err)
	if !strings.Contains(out.Stdout, "skipped mirror (newer than --older-than 30d)") {
		t.Fatalf("stdout %q lacks mirror skip reason", out.Stdout)
	}
}

// Revert-check: kills a mutant that removes during dry-run or breaks
// the would_* decision mapping (state would change or labels invert).
func TestPruneDryRun(t *testing.T) {
	f := newFixture(t)
	mergedWt := f.addMergedLane("m")
	unmergedWt := f.addLane("u")
	f.commitIn(unmergedWt, "wip.txt", "")
	before := f.mainTreeState()
	out, err := f.runPrune(map[string]string{
		"merged-into": "main", "dry-run": "true", "cwd": f.main,
	})
	requireNoError(t, err)
	if !strings.Contains(out.Stdout, "would_remove") ||
		!strings.Contains(out.Stdout, "merged into main") {
		t.Fatalf("dry-run table lacks merged row:\n%s", out.Stdout)
	}
	if !strings.Contains(out.Stdout, "would_skip") {
		t.Fatalf("dry-run table lacks skipped row:\n%s", out.Stdout)
	}
	if after := f.mainTreeState(); after != before {
		t.Fatalf("dry-run changed state:\nbefore %q\nafter  %q", before, after)
	}
	if _, err := os.Stat(mergedWt); err != nil {
		t.Fatalf("dry-run removed merged worktree: %v", err)
	}

	dryJSON, err := f.runPrune(map[string]string{
		"merged-into": "main", "dry-run": "true", "json": "true", "cwd": f.main,
	})
	requireNoError(t, err)
	decisions := map[string]string{}
	for _, line := range strings.Split(strings.TrimSpace(dryJSON.Stdout), "\n") {
		var row struct {
			Slug     string `json:"slug"`
			Decision string `json:"decision"`
			Reason   string `json:"reason"`
		}
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatalf("bad NDJSON line %q: %v", line, err)
		}
		decisions[row.Slug] = row.Decision + "|" + row.Reason
	}
	if decisions["m"] != "would_remove|merged into main" {
		t.Fatalf("json row m = %q", decisions["m"])
	}
	if !strings.HasPrefix(decisions["u"], "would_skip|") {
		t.Fatalf("json row u = %q", decisions["u"])
	}
}

// Revert-check: kills a mutant that force-deletes branches or ignores
// --keep-branch (the branch would vanish despite the flag).
func TestPruneKeepBranch(t *testing.T) {
	f := newFixture(t)
	f.addMergedLane("lane7")
	out, err := f.runPrune(map[string]string{
		"merged-into": "main", "keep-branch": "true", "cwd": f.main,
	})
	requireNoError(t, err)
	if !strings.Contains(out.Stdout, "removed lane7\n") {
		t.Fatalf("stdout %q lacks removal", out.Stdout)
	}
	if _, err := f.gitTry(f.main, "rev-parse", "--verify", "refs/heads/lane7"); err != nil {
		t.Fatalf("branch lane7 not kept: %v", err)
	}

	f.addMergedLane("lane7b")
	out, err = f.runPrune(map[string]string{"merged-into": "main", "cwd": f.main})
	requireNoError(t, err)
	if _, err := f.gitTry(f.main, "rev-parse", "--verify", "refs/heads/lane7b"); err == nil {
		t.Fatalf("branch lane7b should be deleted by default")
	}
}

// Revert-check: kills mutants that mutate before validating (a bad
// --merged-into / --older-than must refuse and change nothing).
func TestPruneRefusals(t *testing.T) {
	f := newFixture(t)
	f.addLane("lane8")
	before := f.mainTreeState()
	_, err := f.runPrune(map[string]string{"merged-into": "no-such-branch", "cwd": f.main})
	requireErrorContains(t, err, "no-such-branch")
	if after := f.mainTreeState(); after != before {
		t.Fatalf("refusal changed state:\nbefore %q\nafter  %q", before, after)
	}
	_, err = f.runPrune(map[string]string{"cwd": f.main})
	requireErrorContains(t, err, "--merged-into")
	if after := f.mainTreeState(); after != before {
		t.Fatalf("missing-flag refusal changed state")
	}
	_, err = f.runPrune(map[string]string{
		"merged-into": "main", "older-than": "abc", "cwd": f.main,
	})
	requireErrorContains(t, err, "--older-than")
	if after := f.mainTreeState(); after != before {
		t.Fatalf("bad-duration refusal changed state")
	}
}

// Revert-check: kills mutants that drop the detached guard, enumerate
// unmanaged worktrees, or include the main checkout in the sweep.
func TestPruneSkipsDetachedUnmanagedMain(t *testing.T) {
	f := newFixture(t)
	detWt := filepath.Join(f.main, "worktrees", "det")
	f.git("worktree", "add", "--detach", "worktrees/det", "HEAD")
	outsideWt := filepath.Join(f.root, "elsewhere")
	f.git("worktree", "add", "-b", "outside", outsideWt, "main")
	out, err := f.runPrune(map[string]string{"merged-into": "main", "cwd": f.main})
	requireNoError(t, err)
	if !strings.Contains(out.Stdout, "skipped det (detached worktree)") {
		t.Fatalf("stdout %q lacks detached skip", out.Stdout)
	}
	if strings.Contains(out.Stdout, "outside") {
		t.Fatalf("unmanaged worktree appears in output:\n%s", out.Stdout)
	}
	if strings.Contains(out.Stdout, f.main+"\n") || strings.Contains(out.Stdout, "removed "+f.main) {
		t.Fatalf("main checkout appears as a removal target:\n%s", out.Stdout)
	}
	if _, err := os.Stat(filepath.Join(detWt, ".git")); err != nil {
		t.Fatalf("detached worktree touched: %v", err)
	}
	if _, err := os.Stat(outsideWt); err != nil {
		t.Fatalf("unmanaged worktree touched: %v", err)
	}
}

// Revert-check: kills a mutant that rewrites the default output line
// format (exact line forms are part of the contract).
func TestPruneDefaultOutputLineForms(t *testing.T) {
	f := newFixture(t)
	f.addMergedLane("m9")
	wt := f.addLane("s9")
	f.commitIn(wt, "wip.txt", "")
	out, err := f.runPrune(map[string]string{"merged-into": "main", "cwd": f.main})
	requireNoError(t, err)
	if out.Stdout != "removed m9\nskipped s9 (branch s9 is not fully merged into main)\n" {
		t.Fatalf("exact output mismatch:\n%q", out.Stdout)
	}
}

// Revert-check: kills a mutant that breaks the zero-worktree message
// or makes empty runs an error.
func TestPruneNoWorktrees(t *testing.T) {
	f := newFixture(t)
	out, err := f.runPrune(map[string]string{"merged-into": "main", "cwd": f.main})
	requireNoError(t, err)
	want := "no rush-managed worktrees under " + filepath.Join(f.main, "worktrees") + "\n"
	if out.Stdout != want {
		t.Fatalf("empty-run output = %q, want %q", out.Stdout, want)
	}
	jout, err := f.runPrune(map[string]string{
		"merged-into": "main", "json": "true", "cwd": f.main,
	})
	requireNoError(t, err)
	if jout.Stdout != "" {
		t.Fatalf("empty json run printed %q", jout.Stdout)
	}
}

// Revert-check: kills a mutant that mixes text lines into --json output
// or reports a failed removal as removed in the JSON stream.
func TestPruneJSONOutputOnlyJSONLines(t *testing.T) {
	f := newFixture(t)
	f.addMergedLane("j1")
	f.addLane("j2")
	f.write(filepath.Join(f.main, "worktrees", "j2"), "junk.txt", "junk\n")
	out, err := f.runPrune(map[string]string{
		"merged-into": "main", "json": "true", "cwd": f.main,
	})
	requireNoError(t, err)
	seen := map[string]string{}
	for _, line := range strings.Split(strings.TrimSpace(out.Stdout), "\n") {
		if line == "" {
			continue
		}
		var row struct {
			Slug     string `json:"slug"`
			Decision string `json:"decision"`
			Reason   string `json:"reason"`
		}
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatalf("non-JSON line %q: %v", line, err)
		}
		seen[row.Slug] = row.Decision + "|" + row.Reason
	}
	if seen["j1"] != "removed|merged into main" {
		t.Fatalf("json row j1 = %q", seen["j1"])
	}
	if !strings.HasPrefix(seen["j2"], "skipped|") {
		t.Fatalf("json row j2 = %q", seen["j2"])
	}
}

// Revert-check: drop the own-commits rule and prune removes a lane that is
// still waiting for its first turn.
func TestPruneLeavesANewLaneAlone(t *testing.T) {
	f := newFixture(t)
	lane := f.addLane("queued-lane")
	out, err := f.runPrune(map[string]string{"cwd": f.main, "merged-into": "main"})
	requireNoError(t, err)
	if !strings.Contains(out.Stdout, "skipped queued-lane (no commits of its own yet") {
		t.Fatalf("a new lane must be skipped, got %q", out.Stdout)
	}
	if _, err := os.Stat(lane); err != nil {
		t.Fatalf("the new lane is gone: %v", err)
	}
}

// Revert-check: compare the target by its spelling only and the worktree of the
// merge target itself is removed.
func TestPruneKnowsTheTargetByItsFullRef(t *testing.T) {
	f := newFixture(t)
	lane := f.addLane("release")
	f.commitIn(lane, "r.txt", "")
	out, err := f.runPrune(map[string]string{"cwd": f.main, "merged-into": "refs/heads/release", "json": "true"})
	requireNoError(t, err)
	var row map[string]string
	if err := json.Unmarshal([]byte(strings.TrimSpace(out.Stdout)), &row); err != nil {
		t.Fatalf("not one JSON object: %v in %q", err, out.Stdout)
	}
	if row["decision"] != "skipped" || row["reason"] != "it is the merge target" {
		t.Fatalf("got %v", row)
	}
	if _, err := os.Stat(lane); err != nil {
		t.Fatalf("the merge target's worktree is gone: %v", err)
	}
}
