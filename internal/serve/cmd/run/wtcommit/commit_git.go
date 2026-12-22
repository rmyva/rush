// Git plumbing for `rush worktree commit`: spawning git in the lane
// worktree with the hook-exported environment stripped, parsing worktree
// listings, and the staging/commit primitives the command flow drives.
package wtcommit

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
)

// laneWorktreeDirName is the subdirectory of the main checkout holding all
// rush-managed linked worktrees.
const laneWorktreeDirName = "worktrees"

// laneSlugRE restricts slugs to single path segments safe on every
// platform: lowercase letters, digits, dots, underscores and hyphens,
// none of them leading.
var laneSlugRE = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]*$`)

// laneWindowsReservedNames are device names Windows reserves case-
// insensitively, with or without an extension; a slug matching one of
// them would create an unusable (or dangerous) directory.
var laneWindowsReservedNames = map[string]bool{
	"con": true, "prn": true, "aux": true, "nul": true,
	"com1": true, "com2": true, "com3": true, "com4": true, "com5": true,
	"com6": true, "com7": true, "com8": true, "com9": true,
	"lpt1": true, "lpt2": true, "lpt3": true, "lpt4": true, "lpt5": true,
	"lpt6": true, "lpt7": true, "lpt8": true, "lpt9": true,
}

// ValidateWorktreeSlug rejects slugs that cannot name a directory under
// <main>/worktrees: empty values, anything outside the slug regex
// (uppercase, leading punctuation, separators, spaces), any value
// containing "..", and Windows reserved device names with or without an
// extension.
func ValidateWorktreeSlug(slug string) error {
	if slug == "" {
		return fmt.Errorf("worktree slug must not be empty")
	}
	if strings.Contains(slug, "..") {
		return fmt.Errorf("worktree slug %q must not contain %q", slug, "..")
	}
	if !laneSlugRE.MatchString(slug) {
		return fmt.Errorf("worktree slug %q must match %s (lowercase letters, "+
			"digits, dots, underscores, hyphens; no leading punctuation, "+
			"separators, spaces or uppercase)", slug, laneSlugRE.String())
	}
	base, _, _ := strings.Cut(slug, ".")
	if laneWindowsReservedNames[strings.ToLower(base)] {
		return fmt.Errorf("worktree slug %q uses a Windows reserved device name",
			slug)
	}
	return nil
}

// sameWorktreePath compares two paths after cleaning, folding case only
// on Windows where the filesystem comparison is case-insensitive.
func sameWorktreePath(a, b string) bool {
	a = filepath.Clean(a)
	b = filepath.Clean(b)
	if isWindowsHost() {
		return strings.EqualFold(a, b)
	}
	return a == b
}

// isWindowsHost reports whether rush is running on Windows.
func isWindowsHost() bool {
	return runtime.GOOS == "windows"
}

// stripHookGitEnv removes the hook-exported git environment variables
// (GIT_DIR, GIT_WORK_TREE, GIT_COMMON_DIR, GIT_INDEX_FILE) from the
// child command's environment. Rush is often launched from inside a git
// hook, and a stale GIT_DIR would redirect every git invocation in this
// package to the wrong repository. It is applied to EVERY git spawn.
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
// returns ok=false when the process could not be started or the error is
// not an exit-status error.
func gitExitCode(err error) (int, bool) {
	var exitErr *exec.ExitError
	if ok := errors.As(err, &exitErr); !ok {
		return 0, false
	}
	return exitErr.ExitCode(), true
}

// gitCombined runs one git command in dir with the hook-exported git
// variables stripped, feeds it stdin when given, and returns the raw
// combined output. Callers distinguish start failures from exit-status
// errors themselves via gitExitCode.
func gitCombined(ctx context.Context, dir string, stdin io.Reader, args ...string) (string, error) {
	cmd := platform.Command(ctx, "git", args...)
	cmd.Dir = dir
	stripHookGitEnv(cmd)
	if stdin != nil {
		cmd.Stdin = stdin
	}
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// laneWorktreeEntry is one record of `git worktree list --porcelain`.
type laneWorktreeEntry struct {
	Path     string
	Head     string
	Branch   string
	Bare     bool
	Detached bool
}

// listGitWorktrees parses `git worktree list --porcelain` output.
// Records are separated by blank lines; attribute lines are "worktree
// <path>", "HEAD <sha>", "branch refs/heads/<name>", "detached", "bare",
// and "locked ..." (locked lines are ignored). Git prints forward
// slashes on Windows, so each path is converted with filepath.FromSlash,
// made absolute relative to dir, and cleaned.
func listGitWorktrees(ctx context.Context, dir string) ([]laneWorktreeEntry, error) {
	out, err := gitIn(ctx, dir, "worktree", "list", "--porcelain")
	if err != nil {
		return nil, err
	}
	var entries []laneWorktreeEntry
	var cur *laneWorktreeEntry
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimRight(line, "\r")
		if line == "" {
			cur = nil
			continue
		}
		attr, value, _ := strings.Cut(line, " ")
		switch attr {
		case "worktree":
			entries = append(entries, laneWorktreeEntry{})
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

// mainCheckoutRoot returns the path of the main (first) worktree of the
// repository containing startDir. `git worktree list` always reports the
// main checkout first, so this works when rush itself runs inside a
// linked worktree too. A bare main repository is rejected: rush needs a
// checkout to host the worktrees directory.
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

// laneTarget describes the resolved rush-managed worktree a commit will
// run in.
type laneTarget struct {
	MainRoot string
	Path     string
	Branch   string
	Detached bool
}

// resolveLane resolves <mainRoot>/worktrees/<slug> to a registered git
// worktree. The slug is validated first; the containment check with
// filepath.Rel is defense in depth against an escaping target path. The
// worktree must appear in `git worktree list` with exactly the target
// path; an unregistered directory is refused with the merge wording.
func resolveLane(ctx context.Context, startDir, slug string) (laneTarget, error) {
	if err := ValidateWorktreeSlug(slug); err != nil {
		return laneTarget{}, err
	}
	mainRoot, err := mainCheckoutRoot(ctx, startDir)
	if err != nil {
		return laneTarget{}, err
	}
	entries, err := listGitWorktrees(ctx, mainRoot)
	if err != nil {
		return laneTarget{}, err
	}
	target := filepath.Join(mainRoot, laneWorktreeDirName, slug)
	rel, relErr := filepath.Rel(filepath.Join(mainRoot, laneWorktreeDirName), target)
	if relErr != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return laneTarget{}, fmt.Errorf("worktree target %q escapes %q",
			target, filepath.Join(mainRoot, laneWorktreeDirName))
	}
	for _, entry := range entries {
		if sameWorktreePath(entry.Path, target) {
			return laneTarget{
				MainRoot: mainRoot,
				Path:     entry.Path,
				Branch:   entry.Branch,
				Detached: entry.Detached,
			}, nil
		}
	}
	return laneTarget{}, fmt.Errorf("%s is not a rush-managed worktree under %s",
		slug, filepath.Join(mainRoot, laneWorktreeDirName))
}

// mergeOrRebaseInProgress refuses when the lane worktree's git dir holds
// an unfinished merge or rebase state (MERGE_HEAD, the rebase-merge or
// rebase-apply directory, or REBASE_HEAD). Any other inspection error
// propagates so callers fail closed.
func mergeOrRebaseInProgress(ctx context.Context, wt, slug string) error {
	gitDir, err := gitIn(ctx, wt, "rev-parse", "--absolute-git-dir")
	if err != nil {
		return err
	}
	if _, statErr := os.Stat(filepath.Join(gitDir, "MERGE_HEAD")); statErr == nil {
		return fmt.Errorf("worktree %s has a merge in progress (MERGE_HEAD is present); "+
			"finish or abort the merge first", slug)
	}
	for _, marker := range []string{"rebase-merge", "rebase-apply", "REBASE_HEAD"} {
		if _, statErr := os.Stat(filepath.Join(gitDir, marker)); statErr == nil {
			return fmt.Errorf("worktree %s has a rebase in progress; finish or abort the rebase first",
				slug)
		}
	}
	return nil
}

// isGitIgnored reports whether absPath is matched by the repository's
// ignore rules, by running `git check-ignore -q -- <absPath>` with the
// command rooted in dir. check-ignore refuses the global
// --literal-pathspecs option ("pathspec magic not supported by this
// command"), and a single `--` path argument is literal by nature, so
// none is passed. Exit 0 means ignored, exit 1 means not ignored, and
// anything else is an error.
func isGitIgnored(ctx context.Context, dir, absPath string) (bool, error) {
	cmd := platform.Command(ctx, "git",
		"check-ignore", "-q", "--", absPath)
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

// isTracked reports whether relSlash is tracked in the lane worktree's
// index, via `git --literal-pathspecs ls-files --error-unmatch`. Exit 0
// means tracked, exit 1 means not tracked, anything else is an error.
func isTracked(ctx context.Context, wt, relSlash string) (bool, error) {
	cmd := platform.Command(ctx, "git", "--literal-pathspecs",
		"ls-files", "--error-unmatch", "-z", "--", relSlash)
	cmd.Dir = wt
	stripHookGitEnv(cmd)
	_, err := cmd.Output()
	if err == nil {
		return true, nil
	}
	if code, ok := gitExitCode(err); ok {
		if code == 1 {
			return false, nil
		}
		return false, fmt.Errorf("git ls-files exited %d for %s", code, relSlash)
	}
	return false, fmt.Errorf("git ls-files could not start: %w", err)
}

// gitRaw runs one git command in dir with the hook-exported git
// variables stripped and returns the RAW stdout, with no whitespace
// trimming: NUL-separated consumers (porcelain -z) depend on every
// byte, including the leading space of a status token.
func gitRaw(ctx context.Context, dir string, args ...string) (string, error) {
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
	return string(out), nil
}

// statusCandidates runs `git status --porcelain=v1 -z
// --untracked-files=all` in wt and returns the candidate paths it
// prints, as forward-slash paths. Rename entries carry two NUL-separated
// tokens (the new and the old path); both sides are collected. The
// result is deduplicated preserving order.
func statusCandidates(ctx context.Context, wt string) ([]string, error) {
	out, err := gitRaw(ctx, wt, "status", "--porcelain=v1", "-z", "--untracked-files=all")
	if err != nil {
		return nil, err
	}
	var paths []string
	tokens := strings.Split(out, "\x00")
	for i := 0; i < len(tokens); i++ {
		token := tokens[i]
		if len(token) < 4 || token[2] != ' ' {
			continue
		}
		p := token[3:]
		if p == "" {
			continue
		}
		paths = append(paths, p)
		if token[0] == 'R' || token[0] == 'C' || token[1] == 'R' || token[1] == 'C' {
			// Rename/copy entries carry the source path as the next
			// NUL-separated token; collect it too.
			if i+1 < len(tokens) && tokens[i+1] != "" {
				paths = append(paths, tokens[i+1])
				i++
			}
		}
	}
	seen := make(map[string]bool, len(paths))
	dedup := make([]string, 0, len(paths))
	for _, p := range paths {
		if seen[p] {
			continue
		}
		seen[p] = true
		dedup = append(dedup, p)
	}
	return dedup, nil
}

// addAll stages every tracked change and every untracked file not
// ignored by .gitignore with `git add -A -- .`. It never passes -f, so
// ignored files are never staged.
func addAll(ctx context.Context, wt string) error {
	_, err := gitIn(ctx, wt, "add", "-A", "--", ".")
	return err
}

// addPaths stages exactly the given lane-relative slash paths with
// `git --literal-pathspecs add -A -- <rels...>`: literal paths only, no
// glob magic, no force. The list goes through stdin: hundreds of paths do not
// fit the Windows command line. A deletion that is already staged is skipped,
// because git refuses a pathspec that matches neither the disk nor the index.
func addPaths(ctx context.Context, wt string, rels []string) error {
	var list strings.Builder
	for _, rel := range rels {
		if _, err := os.Lstat(filepath.Join(wt, filepath.FromSlash(rel))); os.IsNotExist(err) {
			tracked, err := isTracked(ctx, wt, rel)
			if err != nil {
				return err
			}
			if !tracked {
				continue
			}
		}
		list.WriteString(rel)
		list.WriteByte(0)
	}
	// An empty list would make `git add -A` stage everything.
	if list.Len() == 0 {
		return nil
	}
	out, err := gitCombined(ctx, wt, strings.NewReader(list.String()),
		"--literal-pathspecs", "add", "-A", "--pathspec-from-file=-", "--pathspec-file-nul")
	if err != nil {
		return fmt.Errorf("git add in %s failed: %s: %w", wt, strings.TrimSpace(out), err)
	}
	return nil
}

// stagedPaths returns the paths currently staged in the lane index, as
// `git diff --cached --name-only -z` prints them (forward slashes).
func stagedPaths(ctx context.Context, wt string) ([]string, error) {
	out, err := gitRaw(ctx, wt, "diff", "--cached", "--name-only", "-z")
	if err != nil {
		return nil, err
	}
	var paths []string
	for _, p := range strings.Split(out, "\x00") {
		if p != "" {
			paths = append(paths, p)
		}
	}
	return paths, nil
}

// commitPath is one staged path with its diff status letter collapsed to
// A (added), D (deleted) or M (modified).
type commitPath struct {
	Status string
	Path   string
}

// stagedDiffStatus maps the staged diff to commitPath records via
// `git diff --cached --name-status --no-renames -z`. The NUL-separated
// tokens come in PAIRS (status\0path\0), which keeps git from quoting or
// octal-escaping non-ASCII paths (core.quotePath). The first character of
// each status letter is kept: A stays A, D stays D, everything else
// (M/T/...) collapses to M. Paths are reported in git's order, as git
// prints them (forward slashes).
func stagedDiffStatus(ctx context.Context, wt string) ([]commitPath, error) {
	out, err := gitIn(ctx, wt, "diff", "--cached", "--name-status", "--no-renames", "-z")
	if err != nil {
		return nil, err
	}
	tokens := strings.Split(out, "\x00")
	var paths []commitPath
	for i := 0; i+1 < len(tokens); i += 2 {
		status, path := tokens[i], tokens[i+1]
		if path == "" {
			continue
		}
		var mapped string
		switch {
		case strings.HasPrefix(status, "A"):
			mapped = "A"
		case strings.HasPrefix(status, "D"):
			mapped = "D"
		default:
			mapped = "M"
		}
		paths = append(paths, commitPath{Status: mapped, Path: path})
	}
	return paths, nil
}

// hasStagedChanges reports whether the lane index holds any staged
// change, via `git diff --cached --quiet`: exit 0 means no staged
// changes, exit 1 means staged changes exist, anything else (including a
// start failure) is an error carrying git's combined output.
func hasStagedChanges(ctx context.Context, wt string) (bool, string, error) {
	out, err := gitCombined(ctx, wt, nil, "diff", "--cached", "--quiet")
	if err == nil {
		return false, out, nil
	}
	if code, ok := gitExitCode(err); ok {
		if code == 1 {
			return true, out, nil
		}
		return false, out, fmt.Errorf("git diff --cached --quiet exited %d in %s: %s",
			code, wt, strings.TrimSpace(out))
	}
	return false, out, fmt.Errorf("git diff --cached --quiet could not start in %s: %w",
		wt, err)
}

// commitWithMessage runs `git commit --cleanup=verbatim -F -` in wt with
// the message on stdin. It never passes --no-verify, --amend or
// --allow-empty, so repository hooks run naturally and an empty commit
// is refused by git itself. The raw combined output is returned so the
// caller can surface it verbatim; the caller distinguishes start
// failures from exit-status errors.
func commitWithMessage(ctx context.Context, wt, message string) (string, error) {
	return gitCombined(ctx, wt, strings.NewReader(message),
		"commit", "--cleanup=verbatim", "-F", "-")
}

// headSHA returns the commit HEAD resolves to in wt.
func headSHA(ctx context.Context, wt string) (string, error) {
	return gitIn(ctx, wt, "rev-parse", "HEAD")
}

// currentBranch returns the checked-out branch name of wt (the literal
// "HEAD" when detached).
func currentBranch(ctx context.Context, wt string) (string, error) {
	return gitIn(ctx, wt, "rev-parse", "--abbrev-ref", "HEAD")
}
