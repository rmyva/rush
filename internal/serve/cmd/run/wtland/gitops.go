// Git, worktree and live-session helpers for the worktree publish commands
// (push, pr, land). This package must not import wtree (wtree imports it for
// command registration), so shared git helpers live in gitcmd.
package wtland

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/gitcmd"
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
	entries []gitcmd.Worktree, mainRoot, slug string,
) (gitcmd.Worktree, error) {
	if err := validateSlug(slug); err != nil {
		return gitcmd.Worktree{}, err
	}
	target := filepath.Join(mainRoot, "worktrees", slug)
	for _, entry := range entries {
		if sameWorktreePath(entry.Path, target) {
			return entry, nil
		}
	}
	return gitcmd.Worktree{}, fmt.Errorf("%s is not a rush-managed worktree under %s",
		slug, filepath.Join(mainRoot, "worktrees"))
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
		_, err := gitcmd.In(ctx, mainRoot, removeArgs...)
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

	if _, err := gitcmd.In(ctx, mainRoot, "worktree", "prune"); err != nil {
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

// revParseCommit resolves ref to a commit sha in dir. The `^{commit}`
// suffix is deliberately omitted: every ref the product resolves here
// (HEAD, refs/remotes/<remote>/<branch>) is a commit ref already, and
// the caret would be mangled by a batch wrapper on PATH (cmd.exe eats
// `^` as an escape), turning the suffix into a broken revision.
func revParseCommit(ctx context.Context, dir, ref string) (string, error) {
	return gitcmd.In(ctx, dir, "rev-parse", "--verify", ref)
}

// remoteBranchTip returns the commit of refs/heads/<branch> on remote, "" when
// the branch does not exist there.
func remoteBranchTip(
	ctx context.Context, mainRoot, remote, branch string,
) (string, error) {
	out, err := gitcmd.In(ctx, mainRoot, "ls-remote", "--heads", remote,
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
	if _, err := gitcmd.In(ctx, mainRoot,
		append([]string{"push"}, argv...)...); err != nil {
		return false, err
	}
	return true, nil
}

// isAncestor reports whether commit is contained in tip; an unknown tip is
// not an ancestor relation git can confirm.
func isAncestor(ctx context.Context, dir, commit, tip string) bool {
	_, err := gitcmd.In(ctx, dir, "merge-base", "--is-ancestor", commit, tip)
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
	_, err := gitcmd.In(ctx, mainRoot, argv...)
	return err
}
