// Git plumbing for the `rush run --worktree` feature: listing worktrees,
// resolving the main checkout root, and removing worktrees and branches
// with the Windows-safe retry policy.
package wtree

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
)

// worktreeRemoveAttempts is how many times removeGitWorktree retries a
// removal that git or the filesystem refuses.
const worktreeRemoveAttempts = 5

// worktreeRemoveRetryDelay spaces out the removal retries: Windows keeps
// directories locked by antivirus scanners and search indexers for a
// short while after the owning process exits.
const worktreeRemoveRetryDelay = 300 * time.Millisecond

// WorktreeEntry is one record of `git worktree list --porcelain`.
type WorktreeEntry struct {
	Path     string // Absolute native-separator cleaned path.
	Head     string // Commit sha, when present.
	Branch   string // Short branch name (no refs/heads/ prefix); "" when detached/bare.
	Bare     bool
	Detached bool
}

// stripHookGitEnv removes the hook-exported git environment variables
// (GIT_DIR, GIT_WORK_TREE, GIT_COMMON_DIR, GIT_INDEX_FILE) from the
// child command's environment. Rush is often launched from inside a git
// hook, and a stale GIT_DIR would redirect every git invocation in this
// file to the wrong repository. This mirrors config.stripGitWorktreeEnv;
// cmd must not import config, so the filter is reimplemented locally.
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

// GitIn runs one git command in dir, strips the hook-exported git
// variables from its environment, and returns the trimmed stdout. On
// failure the error names the git arguments and includes stderr.
func GitIn(ctx context.Context, dir string, args ...string) (string, error) {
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
// returns ok=false when the process could not be started or the error is
// not an exit-status error.
func gitExitCode(err error) (int, bool) {
	var exitErr *exec.ExitError
	if ok := errors.As(err, &exitErr); !ok {
		return 0, false
	}
	return exitErr.ExitCode(), true
}

// ListGitWorktrees parses `git worktree list --porcelain` output.
// Records are separated by blank lines; attribute lines are "worktree
// <path>", "HEAD <sha>", "branch refs/heads/<name>", "detached", "bare",
// and "locked ..." (locked lines are ignored). Git prints forward
// slashes on Windows, so each path is converted with filepath.FromSlash,
// made absolute relative to dir, and cleaned.
func ListGitWorktrees(ctx context.Context, dir string) ([]WorktreeEntry, error) {
	out, err := GitIn(ctx, dir, "worktree", "list", "--porcelain")
	if err != nil {
		return nil, err
	}
	var entries []WorktreeEntry
	var cur *WorktreeEntry
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimRight(line, "\r")
		if line == "" {
			cur = nil
			continue
		}
		attr, value, _ := strings.Cut(line, " ")
		switch attr {
		case "worktree":
			entries = append(entries, WorktreeEntry{})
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

// MainCheckoutRoot returns the path of the main (first) worktree of the
// repository containing startDir. `git worktree list` always reports the
// main checkout first, so this works when rush itself runs inside a
// linked worktree too. A bare main repository is rejected: rush needs a
// checkout to host the worktrees directory.
func MainCheckoutRoot(ctx context.Context, startDir string) (string, error) {
	entries, err := ListGitWorktrees(ctx, startDir)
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

// IsGitIgnored reports whether absPath is matched by the repository's
// ignore rules, by running `git check-ignore -q -- <absPath>` with the
// command rooted in dir. Exit 0 means ignored, exit 1 means not
// ignored, and anything else is an error.
func IsGitIgnored(ctx context.Context, dir, absPath string) (bool, error) {
	cmd := platform.Command(ctx, "git", "check-ignore", "-q", "--", absPath)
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
		return false, fmt.Errorf("git check-ignore exited %d for %s", code, absPath)
	}
	return false, fmt.Errorf("git check-ignore could not start: %w", err)
}

// LocalBranchExists reports whether refs/heads/<branch> resolves in the
// repository at dir. Exit 0 means the branch exists, exit 1 means it
// does not, and anything else is an error.
func LocalBranchExists(ctx context.Context, dir, branch string) (bool, error) {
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
		return false, fmt.Errorf("git show-ref exited %d for refs/heads/%s", code, branch)
	}
	return false, fmt.Errorf("git show-ref could not start: %w", err)
}

// removeGitBranch deletes a local branch with `git branch -d` (or `-D`
// when force). The error includes git's own message, so callers see the
// "not fully merged" refusal; they distinguish that case via the force
// flag only, so no typed error is needed.
func removeGitBranch(ctx context.Context, dir, branch string, force bool) error {
	flag := "-d"
	if force {
		flag = "-D"
	}
	_, err := GitIn(ctx, dir, "branch", flag, branch)
	return err
}

// removeGitWorktree removes a linked worktree at path (registered in the
// repository rooted at mainRoot). It retries `git worktree remove` up to
// worktreeRemoveAttempts times because Windows keeps directories locked
// by antivirus scanners and indexers. The os.RemoveAll fallback (with
// the same retry policy) runs ONLY when force is true: with force=false
// git refuses dirty worktrees and that refusal is honored, returning an
// error that hints at --force. After a successful removal the
// registration is pruned, and the function finally refuses to claim
// success if the directory is still on disk.
func removeGitWorktree(
	ctx context.Context, mainRoot, path string, force bool,
	logf func(format string, args ...any),
) error {
	removeArgs := []string{"worktree", "remove"}
	if force {
		removeArgs = append(removeArgs, "--force")
	}
	removeArgs = append(removeArgs, path)

	var gitErr error
	for attempt := 1; attempt <= worktreeRemoveAttempts; attempt++ {
		_, err := GitIn(ctx, mainRoot, removeArgs...)
		if err == nil {
			gitErr = nil
			break
		}
		gitErr = err
		if attempt < worktreeRemoveAttempts {
			logf("retrying worktree removal (%d/%d): %v",
				attempt, worktreeRemoveAttempts, err)
			time.Sleep(worktreeRemoveRetryDelay)
		}
	}

	fallback := false
	if gitErr != nil && !force {
		// Without force, git refuses dirty worktrees; do not prune (the
		// registration is still valid) and never touch the filesystem.
		return fmt.Errorf("git refused to remove worktree %s (use --force to remove it anyway): %w",
			path, gitErr)
	}
	if gitErr != nil {
		fallback = true
		for attempt := 1; attempt <= worktreeRemoveAttempts; attempt++ {
			err := os.RemoveAll(path)
			if err == nil {
				break
			}
			if attempt < worktreeRemoveAttempts {
				logf("retrying worktree removal (%d/%d): %v",
					attempt, worktreeRemoveAttempts, err)
				time.Sleep(worktreeRemoveRetryDelay)
			}
		}
	}

	pruneErr := gitPrune(ctx, mainRoot)
	if fallback {
		// The fallback already had to force things; a prune failure is
		// cosmetic next to that, so it is ignored here.
		_ = pruneErr
	} else if pruneErr != nil {
		return fmt.Errorf("worktree removed but git worktree prune failed: %w", pruneErr)
	}

	if _, err := os.Stat(path); err == nil {
		return fmt.Errorf(
			"worktree directory %s still exists after removal; "+
				"a process is holding it open — close the locking process and delete it manually",
			path)
	}
	if gitErr != nil {
		return fmt.Errorf("worktree %s removed with fallback after git refused: %w",
			path, gitErr)
	}
	return nil
}

// gitPrune drops stale worktree registrations with `git worktree prune`.
func gitPrune(ctx context.Context, mainRoot string) error {
	_, err := GitIn(ctx, mainRoot, "worktree", "prune")
	return err
}

// WorktreeDefaultBaseOption is the config option holding the ref new
// worktree branches are created from when --base is not passed.
const WorktreeDefaultBaseOption = "options.worktree.default_base"

// InvalidDefaultBaseError is the typed refusal returned when the
// configured default_base option names a ref that does not resolve to a
// commit. It deliberately does not fall back to HEAD: a stale option
// must be fixed or removed, not silently ignored.
type InvalidDefaultBaseError struct {
	Option string
	Ref    string
}

func (e *InvalidDefaultBaseError) Error() string {
	return fmt.Sprintf("%s: ref %q does not resolve to a commit in this repository; "+
		"pass --base with a valid ref or update/remove the option", e.Option, e.Ref)
}

// ResolveWorktreeBase returns the ref a new worktree branch is created
// from (explicit --base wins; else defaultBase; else "HEAD") and
// whether it came from the configured default_base option.
func ResolveWorktreeBase(explicitBase, defaultBase string) (string, bool) {
	switch {
	case explicitBase != "":
		return explicitBase, false
	case defaultBase != "":
		return defaultBase, true
	default:
		return "HEAD", false
	}
}

// VerifyWorktreeDefaultBase checks that ref resolves to a commit in the
// repository at dir; on failure it returns a *InvalidDefaultBaseError
// naming WorktreeDefaultBaseOption and ref.
func VerifyWorktreeDefaultBase(ctx context.Context, dir, ref string) error {
	if _, err := GitIn(ctx, dir, "rev-parse", "--verify", "--quiet", ref+"^{commit}"); err != nil {
		return &InvalidDefaultBaseError{Option: WorktreeDefaultBaseOption, Ref: ref}
	}
	return nil
}

// WarnStaleWorktreeBase writes ONE warning line to w when baseRef has a
// locally known upstream ref and either has commits not contained in
// that upstream or lags it. No network is used: only the local
// remote-tracking ref is consulted. Everything is silent when there is
// no upstream, when base equals upstream, or when git fails to answer.
func WarnStaleWorktreeBase(
	ctx context.Context, dir, baseRef string, w io.Writer,
) {
	upstream, err := GitIn(ctx, dir,
		"rev-parse", "--abbrev-ref", "--symbolic-full-name", baseRef+"@{upstream}")
	if err != nil || upstream == "" || upstream == baseRef+"@{upstream}" {
		return
	}
	counts, err := GitIn(ctx, dir,
		"rev-list", "--left-right", "--count", baseRef+"..."+upstream)
	if err != nil {
		return
	}
	leftStr, rightStr, ok := strings.Cut(counts, "\t")
	if !ok {
		return
	}
	left, lerr := strconv.Atoi(strings.TrimSpace(leftStr))
	right, rerr := strconv.Atoi(strings.TrimSpace(rightStr))
	if lerr != nil || rerr != nil || (left == 0 && right == 0) {
		return
	}
	plural := func(n int) string {
		if n == 1 {
			return "commit"
		}
		return "commits"
	}
	var facts []string
	if left > 0 {
		facts = append(facts, fmt.Sprintf(
			"is not contained in %s (%d %s not in %s)",
			upstream, left, plural(left), upstream))
	}
	if right > 0 {
		facts = append(facts, fmt.Sprintf("lags %s by %d %s", upstream, right, plural(right)))
	}
	fmt.Fprintf(w,
		"warning: worktree base %s %s; pass --base %s or set %s=%s\n",
		baseRef, strings.Join(facts, " and "), upstream,
		WorktreeDefaultBaseOption, upstream)
}

// WorktreeTarget describes the worktree PrepareWorktree resolved or
// created.
type WorktreeTarget struct {
	MainRoot string
	Path     string
	Branch   string
}

// worktreeFetchTimeout bounds the `git fetch <remote> <ref>` performed
// for --fetch before a worktree branch is created.
const worktreeFetchTimeout = 30 * time.Second

// splitRemoteBase reports whether base is a remote-tracking base that
// --fetch may fetch: the first path component must name a CONFIGURED
// remote (git remote in dir) or base must start with an explicit
// refs/remotes/<remote>/ prefix, which is stripped so the fetch is
// `git fetch <remote> <rest>`. Anything else (a local branch with a
// slash such as release/1.2, a tag, refs/heads/..., HEAD, a bare remote
// name) is not a remote base and ok=false — there is nothing to fetch.
func splitRemoteBase(ctx context.Context, dir, base string) (remote, ref string, ok bool) {
	if rest, hasPrefix := strings.CutPrefix(base, "refs/remotes/"); hasPrefix {
		remote, ref, found := strings.Cut(rest, "/")
		if !found || remote == "" || ref == "" {
			return "", "", false
		}
		if !remoteConfigured(ctx, dir, remote) {
			return "", "", false
		}
		return remote, ref, true
	}
	head, rest, found := strings.Cut(base, "/")
	if !found || head == "" || rest == "" {
		return "", "", false
	}
	if !remoteConfigured(ctx, dir, head) {
		return "", "", false
	}
	return head, rest, true
}

// remoteConfigured reports whether name appears in `git remote` output
// for the repository at dir. On any git failure the remote is reported
// unconfigured so no fetch is attempted.
func remoteConfigured(ctx context.Context, dir, name string) bool {
	out, err := GitIn(ctx, dir, "remote")
	if err != nil {
		return false
	}
	for _, remote := range strings.Split(out, "\n") {
		if remote == name {
			return true
		}
	}
	return false
}

// fetchRunner runs the assembled fetch argv in dir. Tests inject it to
// capture the exact git argv without weakening the real execution.
type fetchRunner func(ctx context.Context, dir string, args ...string) error

// fetchRemoteRef runs exactly `git fetch --no-tags <remote> <ref>` in
// dir (never --all, no --prune, never tags (--no-tags), no bare
// `git fetch <remote>`), bounded by worktreeFetchTimeout. The error
// names the remote and the ref so a failure can never be mistaken for a
// stale local ref success.
func fetchRemoteRef(
	ctx context.Context, dir, remote, ref string, run fetchRunner,
) error {
	fetchCtx, cancel := context.WithTimeout(ctx, worktreeFetchTimeout)
	defer cancel()
	args := []string{"fetch", "--no-tags", remote, ref}
	var err error
	if run == nil {
		_, err = GitIn(fetchCtx, dir, args...)
	} else {
		err = run(fetchCtx, dir, args...)
	}
	if err != nil {
		return fmt.Errorf("could not fetch ref %s from remote %s before creating the worktree branch: %w",
			ref, remote, err)
	}
	return nil
}

// WorktreeOption customizes PrepareWorktree without breaking the
// positional call sites.
type WorktreeOption func(*worktreePrepareOptions)

// worktreePrepareOptions is the option bag PrepareWorktree reads.
type worktreePrepareOptions struct {
	fetch       bool
	fetchRunner fetchRunner
}

// WithWorktreeFetch opts PrepareWorktree into fetching the resolved
// <remote>/<ref> base before creating a new branch.
func WithWorktreeFetch(fetch bool) WorktreeOption {
	return func(o *worktreePrepareOptions) { o.fetch = fetch }
}

// WithWorktreeFetchRunner overrides the fetch execution for tests; the
// production default is GitIn with the exact argv fetchRemoteRef builds.
func WithWorktreeFetchRunner(run fetchRunner) WorktreeOption {
	return func(o *worktreePrepareOptions) { o.fetchRunner = run }
}

// PrepareWorktree resolves or creates <main>/worktrees/<slug>. cwd
// locates the repository, base is explicit --base, defaultBase is the
// configured options.worktree.default_base ("" when unset) and branch
// is explicit --branch. The configured option is honored only when a
// NEW branch is created; an existing branch ignores both --base and the
// option.
func PrepareWorktree(
	ctx context.Context, cwd, slug, base, branch, defaultBase string,
	stderr io.Writer, opts ...WorktreeOption,
) (WorktreeTarget, error) {
	var opt worktreePrepareOptions
	for _, apply := range opts {
		apply(&opt)
	}
	if stderr == nil {
		stderr = io.Discard
	}
	mainRoot, err := MainCheckoutRoot(ctx, cwd)
	if err != nil {
		return WorktreeTarget{}, err
	}
	entries, err := ListGitWorktrees(ctx, mainRoot)
	if err != nil {
		return WorktreeTarget{}, err
	}
	wantBranch := branch
	if wantBranch == "" {
		wantBranch = slug
	}
	plan, err := PlanWorktree(entries, mainRoot, slug, wantBranch,
		func(p string) bool {
			_, err := os.Stat(p)
			return err == nil
		},
		func(b string) bool {
			ok, err := LocalBranchExists(ctx, mainRoot, b)
			return err == nil && ok
		})
	if err != nil {
		return WorktreeTarget{}, err
	}

	switch plan.Kind {
	case WorktreePlanReuse:
		fmt.Fprintf(stderr, "reusing worktree %s (branch %s)\n",
			plan.Path, plan.Branch)
	case WorktreePlanCreate:
		baseRef, fromDefault := ResolveWorktreeBase(base, defaultBase)
		// Opt-in fetch: only for a NEW branch (this case) whose resolved
		// base names a configured remote (<remote>/<ref>, or an explicit
		// refs/remotes/<remote>/ prefix). It runs BEFORE the default_base
		// verification so a remote-only-new branch (the tracking ref does
		// not resolve yet) is fetched instead of refused. A fetch failure
		// refuses the run instead of falling back to the stale local ref.
		if opt.fetch {
			if remote, ref, ok := splitRemoteBase(ctx, mainRoot, baseRef); ok {
				if err := fetchRemoteRef(ctx, mainRoot, remote, ref, opt.fetchRunner); err != nil {
					return WorktreeTarget{}, err
				}
			}
		}
		if fromDefault {
			if err := VerifyWorktreeDefaultBase(ctx, mainRoot, baseRef); err != nil {
				return WorktreeTarget{}, err
			}
		}
		if _, err := GitIn(ctx, mainRoot, "worktree", "add", "-q",
			"-b", plan.Branch, plan.Path, baseRef); err != nil {
			return WorktreeTarget{}, err
		}
		WarnStaleWorktreeBase(ctx, mainRoot, baseRef, stderr)
	case WorktreePlanCreateExistingBranch:
		if _, err := GitIn(ctx, mainRoot, "worktree", "add", "-q",
			plan.Path, plan.Branch); err != nil {
			return WorktreeTarget{}, err
		}
		if base != "" {
			fmt.Fprintf(stderr,
				"note: --base %s is ignored: branch %s already exists\n",
				base, plan.Branch)
		}
	}

	if ignored, err := IsGitIgnored(ctx, mainRoot, plan.Path); err == nil && !ignored {
		fmt.Fprintf(stderr, "warning: %s is not ignored by git — add %q to .gitignore to keep worktrees out of git status\n",
			filepath.Join(mainRoot, WorktreeDirName)+string(os.PathSeparator), WorktreeDirName+"/")
	}

	return WorktreeTarget{
		MainRoot: mainRoot,
		Path:     plan.Path,
		Branch:   plan.Branch,
	}, nil
}
