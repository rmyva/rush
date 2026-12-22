// Self-contained git, worktree and live-session helpers for the
// worktree publish commands (push, pr, land). This package must not
// import wtree: wtree imports wtland for command registration, so the
// needed helpers are duplicated here by design.
package wtland

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
)

// wtRemoveAttempts is how many times removeGitWorktree retries a
// removal that git refuses (Windows keeps directories locked by
// antivirus scanners and search indexers for a short while).
const wtRemoveAttempts = 5

// wtRemoveRetryDelay spaces out the removal retries.
const wtRemoveRetryDelay = 300 * time.Millisecond

// wtSlugRE restricts slugs to single path segments safe on every
// platform: lowercase letters, digits, dots, underscores and hyphens,
// none of them leading.
var wtSlugRE = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]*$`)

// wtWindowsReservedNames are device names Windows reserves
// case-insensitively, with or without an extension.
var wtWindowsReservedNames = map[string]bool{
	"con": true, "prn": true, "aux": true, "nul": true,
	"com1": true, "com2": true, "com3": true, "com4": true, "com5": true,
	"com6": true, "com7": true, "com8": true, "com9": true,
	"lpt1": true, "lpt2": true, "lpt3": true, "lpt4": true, "lpt5": true,
	"lpt6": true, "lpt7": true, "lpt8": true, "lpt9": true,
}

// stripHookGitEnv removes the hook-exported git environment variables
// (GIT_DIR, GIT_WORK_TREE, GIT_COMMON_DIR, GIT_INDEX_FILE) from the
// child command's environment: a stale GIT_DIR from a git hook would
// redirect every git invocation to the wrong repository.
func stripHookGitEnv(cmd *exec.Cmd) {
	stripped := map[string]bool{
		"GIT_DIR": true, "GIT_WORK_TREE": true,
		"GIT_COMMON_DIR": true, "GIT_INDEX_FILE": true,
	}
	env := os.Environ()
	filtered := make([]string, 0, len(env))
	for _, entry := range env {
		if i := strings.IndexByte(entry, '='); i > 0 && stripped[entry[:i]] {
			continue
		}
		filtered = append(filtered, entry)
	}
	cmd.Env = filtered
}

// gitIn runs one git command in dir, strips the hook-exported git
// variables from its environment, and returns the trimmed stdout. On
// failure the error names the git arguments and includes stderr.
func gitIn(ctx context.Context, dir string, args ...string) (string, error) {
	cmd := platform.Command(ctx, "git", args...)
	cmd.Dir = dir
	stripHookGitEnv(cmd)
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return "", fmt.Errorf("git %s in %s failed: %s: %w",
				strings.Join(args, " "), dir, msg, err)
		}
		return "", fmt.Errorf("git %s in %s failed: %w",
			strings.Join(args, " "), dir, err)
	}
	return strings.TrimSpace(string(out)), nil
}

// gitExitCode extracts the exit code of a finished git command. It
// returns ok=false when the process could not be started or the error
// is not an exit-status error.
func gitExitCode(err error) (int, bool) {
	var exitErr *exec.ExitError
	if ok := errors.As(err, &exitErr); !ok {
		return 0, false
	}
	return exitErr.ExitCode(), true
}

// worktreeEntry is one record of `git worktree list --porcelain`.
type worktreeEntry struct {
	Path     string
	Head     string
	Branch   string
	Bare     bool
	Detached bool
}

// cleanGitPath converts a slash path reported by git into a cleaned
// absolute native path relative to dir.
func cleanGitPath(dir, p string) string {
	if !filepath.IsAbs(p) {
		p = filepath.Join(dir, filepath.FromSlash(p))
	}
	if !filepath.IsAbs(p) {
		p = filepath.Clean(p)
	}
	return filepath.Clean(filepath.FromSlash(p))
}

// listGitWorktrees parses `git worktree list --porcelain` output.
// Records are separated by blank lines; git prints forward slashes on
// Windows, so each path is converted with filepath.FromSlash, made
// absolute relative to dir, and cleaned.
func listGitWorktrees(ctx context.Context, dir string) ([]worktreeEntry, error) {
	out, err := gitIn(ctx, dir, "worktree", "list", "--porcelain")
	if err != nil {
		return nil, err
	}
	var entries []worktreeEntry
	var cur *worktreeEntry
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimRight(line, "\r")
		if line == "" {
			cur = nil
			continue
		}
		attr, value, _ := strings.Cut(line, " ")
		switch attr {
		case "worktree":
			entries = append(entries, worktreeEntry{})
			cur = &entries[len(entries)-1]
			cur.Path = cleanGitPath(dir, value)
		case "HEAD":
			if cur != nil {
				cur.Head = value
			}
		case "branch":
			if cur != nil {
				cur.Branch = strings.TrimPrefix(value, "refs/heads/")
			}
		case "detached":
			if cur != nil {
				cur.Detached = true
			}
		case "bare":
			if cur != nil {
				cur.Bare = true
			}
		}
	}
	if len(entries) == 0 {
		return nil, fmt.Errorf("git worktree list returned no records in %s", dir)
	}
	return entries, nil
}

// mainCheckoutRoot returns the path of the main (first) worktree of
// the repository containing startDir; a bare main repository is
// rejected because rush needs a checkout to host the worktrees
// directory.
func mainCheckoutRoot(ctx context.Context, startDir string) (string, error) {
	entries, err := listGitWorktrees(ctx, startDir)
	if err != nil {
		return "", fmt.Errorf("not a git repository (git worktree list failed in %s): %w",
			startDir, err)
	}
	main := entries[0]
	if main.Bare {
		return "", fmt.Errorf("main repository at %s is bare; rush needs a non-bare checkout",
			main.Path)
	}
	return main.Path, nil
}

// validateSlug rejects slugs that cannot name a directory under
// <main>/worktrees: empty values, anything outside the slug regex,
// any value containing "..", and Windows reserved device names.
func validateSlug(slug string) error {
	if slug == "" {
		return fmt.Errorf("worktree slug must not be empty")
	}
	if strings.Contains(slug, "..") {
		return fmt.Errorf("worktree slug %q must not contain %q", slug, "..")
	}
	if !wtSlugRE.MatchString(slug) {
		return fmt.Errorf("worktree slug %q must match %s (lowercase letters, "+
			"digits, dots, underscores, hyphens; no leading punctuation, "+
			"separators, spaces or uppercase)", slug, wtSlugRE.String())
	}
	base, _, _ := strings.Cut(slug, ".")
	if wtWindowsReservedNames[strings.ToLower(base)] {
		return fmt.Errorf("worktree slug %q uses a Windows reserved device name",
			slug)
	}
	return nil
}

// sameWorktreePath compares two paths after cleaning, folding case
// only on Windows where the filesystem comparison is case-insensitive.
func sameWorktreePath(a, b string) bool {
	a = filepath.Clean(a)
	b = filepath.Clean(b)
	if runtime.GOOS == "windows" {
		return strings.EqualFold(a, b)
	}
	return a == b
}

// laneWorktree resolves the registered worktree for a slug at
// <mainRoot>/worktrees/<slug>, refusing slugs that are not
// rush-managed worktrees.
func laneWorktree(
	entries []worktreeEntry, mainRoot, slug string,
) (worktreeEntry, error) {
	if err := validateSlug(slug); err != nil {
		return worktreeEntry{}, err
	}
	target := filepath.Join(mainRoot, "worktrees", slug)
	for _, entry := range entries {
		if sameWorktreePath(entry.Path, target) {
			return entry, nil
		}
	}
	return worktreeEntry{}, fmt.Errorf("%s is not a rush-managed worktree under %s",
		slug, filepath.Join(mainRoot, "worktrees"))
}

// worktreeIsDirty reports whether `git status --porcelain` in wtPath
// prints anything.
func worktreeIsDirty(ctx context.Context, wtPath string) (bool, error) {
	out, err := gitIn(ctx, wtPath, "status", "--porcelain")
	if err != nil {
		return false, err
	}
	return out != "", nil
}

// LiveProbe reports a session that is running in the worktree right now (empty
// sessionID when none) and the command that stops it. wtree supplies the check
// that worktree remove and merge use.
type LiveProbe func(ctx context.Context, wtPath, mainRoot string) (sessionID, killCommand string, err error)

// refuseLive is the shared refusal of a worktree with a live run.
func refuseLive(ctx context.Context, probe LiveProbe, command, slug, wtPath, mainRoot string) error {
	sessionID, killCommand, err := probe(ctx, wtPath, mainRoot)
	if err != nil {
		return fmt.Errorf("could not probe live sessions for worktree %s: %w", slug, err)
	}
	if sessionID != "" {
		return fmt.Errorf(
			"rush worktree %s: worktree %s has a live run: session %s holds "+
				"a session lock; stop it first (%s or let the run finish)",
			command, slug, sessionID, killCommand)
	}
	return nil
}

// removeGitWorktree removes a linked worktree at path with
// `git worktree remove` (never --force, never os.RemoveAll), retrying
// up to wtRemoveAttempts times. After a successful removal the
// registration is pruned and the function refuses to claim success if
// the directory is still on disk.
func removeGitWorktree(ctx context.Context, mainRoot, path string) error {
	removeArgs := []string{"worktree", "remove", path}

	var gitErr error
	for attempt := 1; attempt <= wtRemoveAttempts; attempt++ {
		_, err := gitIn(ctx, mainRoot, removeArgs...)
		if err == nil {
			gitErr = nil
			break
		}
		gitErr = err
		if attempt < wtRemoveAttempts {
			time.Sleep(wtRemoveRetryDelay)
		}
	}
	if gitErr != nil {
		// No prune and no filesystem touch: the registration is still
		// valid and the caller must see git's own refusal.
		return gitErr
	}

	if _, err := gitIn(ctx, mainRoot, "worktree", "prune"); err != nil {
		return fmt.Errorf("worktree removed but git worktree prune failed: %w", err)
	}
	if _, err := os.Stat(path); err == nil {
		return fmt.Errorf(
			"worktree directory %s still exists after removal; "+
				"a process is holding it open — close the locking process "+
				"and delete it manually",
			path)
	}
	return nil
}

// localBranchExists reports whether refs/heads/<branch> resolves in
// dir; exit 1 from git means the branch does not exist.
func localBranchExists(ctx context.Context, dir, branch string) (bool, error) {
	cmd := platform.Command(ctx, "git", "show-ref", "--verify", "--quiet",
		"refs/heads/"+branch)
	cmd.Dir = dir
	stripHookGitEnv(cmd)
	_, err := cmd.Output()
	if err == nil {
		return true, nil
	}
	if code, ok := gitExitCode(err); ok {
		if code == 1 {
			return false, nil
		}
		return false, fmt.Errorf("git show-ref exited %d for refs/heads/%s",
			code, branch)
	}
	return false, fmt.Errorf("git show-ref could not start: %w", err)
}

// revParseCommit resolves ref to a commit sha in dir. The `^{commit}`
// suffix is deliberately omitted: every ref the product resolves here
// (HEAD, refs/remotes/<remote>/<branch>) is a commit ref already, and
// the caret would be mangled by a batch wrapper on PATH (cmd.exe eats
// `^` as an escape), turning the suffix into a broken revision.
func revParseCommit(ctx context.Context, dir, ref string) (string, error) {
	return gitIn(ctx, dir, "rev-parse", "--verify", ref)
}

// remoteBranchTip returns the commit of refs/heads/<branch> on remote, "" when
// the branch does not exist there.
func remoteBranchTip(
	ctx context.Context, mainRoot, remote, branch string,
) (string, error) {
	out, err := gitIn(ctx, mainRoot, "ls-remote", "--heads", remote,
		"refs/heads/"+branch)
	if err != nil {
		return "", err
	}
	tip, _, _ := strings.Cut(strings.TrimSpace(out), "\t")
	return tip, nil
}

// deleteRemoteBranch deletes refs/heads/<branch> on remote with an
// argv-guarded `git push <remote> --delete refs/heads/<branch>`; it
// reports deleted=false when the branch is already absent and refuses when
// the branch moved past the landed commit.
func deleteRemoteBranch(
	ctx context.Context, mainRoot, remote, branch, landed string,
) (bool, error) {
	tip, err := remoteBranchTip(ctx, mainRoot, remote, branch)
	if err != nil {
		return false, err
	}
	if tip == "" {
		return false, nil
	}
	if tip != landed {
		return false, fmt.Errorf("it is at %s, not at the landed commit %s; someone pushed to it", tip, landed)
	}
	argv := []string{remote, "--delete", "refs/heads/" + branch}
	if err := validateDeleteRemoteArgv(argv, remote, branch); err != nil {
		return false, err
	}
	if _, err := gitIn(ctx, mainRoot,
		append([]string{"push"}, argv...)...); err != nil {
		return false, err
	}
	return true, nil
}

// isAncestor reports whether commit is contained in tip; an unknown tip is
// not an ancestor relation git can confirm.
func isAncestor(ctx context.Context, dir, commit, tip string) bool {
	_, err := gitIn(ctx, dir, "merge-base", "--is-ancestor", commit, tip)
	return err == nil
}

// deleteLocalBranch deletes a local branch with an argv-guarded
// `git branch -D` in mainRoot.
func deleteLocalBranch(ctx context.Context, mainRoot, branch string) error {
	if err := validateBranchName(branch); err != nil {
		return err
	}
	argv := []string{"branch", "-D", branch}
	if err := validateDeleteLocalArgv(argv, branch); err != nil {
		return err
	}
	_, err := gitIn(ctx, mainRoot, argv...)
	return err
}
