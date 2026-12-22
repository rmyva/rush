// Git plumbing for the `wtsync` worktree sync feature: live session probing
// and the low-level index/staging helpers the conflict strategies use.
package wtsync

import (
	"context"
	"fmt"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/gitcmd"
)

// WorktreeDirName is the subdirectory of the main checkout holding all
// rush-managed linked worktrees.
const WorktreeDirName = "worktrees"

// SyncConflictExitCode is the exit code the sync command uses when the
// sync cannot proceed because conflicts were left unresolved.
const SyncConflictExitCode = 66

// worktreeSlugRE restricts slugs to single path segments safe on every
// platform: lowercase letters, digits, dots, underscores and hyphens,
// none of them leading.
var worktreeSlugRE = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]*$`)

// windowsReservedNames are device names Windows reserves case-
// insensitively, with or without an extension; a slug matching one of
// them would create an unusable (or dangerous) directory.
var windowsReservedNames = map[string]bool{
	"con": true, "prn": true, "aux": true, "nul": true,
	"com1": true, "com2": true, "com3": true, "com4": true, "com5": true,
	"com6": true, "com7": true, "com8": true, "com9": true,
	"lpt1": true, "lpt2": true, "lpt3": true, "lpt4": true, "lpt5": true,
	"lpt6": true, "lpt7": true, "lpt8": true, "lpt9": true,
}

// isWindowsHost reports whether rush is running on Windows.
func isWindowsHost() bool {
	return runtime.GOOS == "windows"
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
	if !worktreeSlugRE.MatchString(slug) {
		return fmt.Errorf("worktree slug %q must match %s (lowercase letters, "+
			"digits, dots, underscores, hyphens; no leading punctuation, "+
			"separators, spaces or uppercase)", slug, worktreeSlugRE.String())
	}
	base, _, _ := strings.Cut(slug, ".")
	if windowsReservedNames[strings.ToLower(base)] {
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

// worktreeTargetPath resolves <mainRoot>/worktrees/<slug> for a valid
// slug. The containment check with filepath.Rel is defense in depth: if
// the relative path escapes the worktrees directory the slug filter was
// somehow bypassed and the request is refused.
func worktreeTargetPath(mainRoot, slug string) (string, error) {
	if err := ValidateWorktreeSlug(slug); err != nil {
		return "", err
	}
	target := filepath.Join(mainRoot, WorktreeDirName, slug)
	rel, err := filepath.Rel(filepath.Join(mainRoot, WorktreeDirName), target)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("worktree target %q escapes %q",
			target, filepath.Join(mainRoot, WorktreeDirName))
	}
	return target, nil
}

// syncPlan is the resolved registered worktree to sync.
type syncPlan struct {
	Path   string
	Branch string // "" when detached.
}

// planSyncWorktree resolves the registered worktree to sync for a slug,
// guarding that the target really sits under <mainRoot>/worktrees.
func planSyncWorktree(entries []gitcmd.Worktree, mainRoot, slug string) (syncPlan, error) {
	target, err := worktreeTargetPath(mainRoot, slug)
	if err != nil {
		return syncPlan{}, err
	}
	for _, entry := range entries {
		if !sameWorktreePath(entry.Path, target) {
			continue
		}
		// Belt and braces over the slug check: the registered path must
		// also be contained in the worktrees directory.
		rel, relErr := filepath.Rel(filepath.Join(mainRoot, WorktreeDirName), entry.Path)
		if relErr != nil || rel == ".." ||
			strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return syncPlan{}, fmt.Errorf(
				"registered worktree %q escapes %q",
				entry.Path, filepath.Join(mainRoot, WorktreeDirName))
		}
		branch := entry.Branch
		if entry.Detached {
			branch = ""
		}
		return syncPlan{Path: entry.Path, Branch: branch}, nil
	}
	return syncPlan{}, fmt.Errorf("%s is not a rush-managed worktree under %s",
		slug, filepath.Join(mainRoot, WorktreeDirName))
}

// mergeInProgress reports whether a merge is in progress in wtPath, by
// running `git rev-parse --verify --quiet MERGE_HEAD`. Exit 0 means a
// merge is in progress, exit 1 means none, and anything else (including
// a command that could not start) is an error.
func mergeInProgress(ctx context.Context, wtPath string) (bool, error) {
	_, err := gitcmd.Combined(ctx, wtPath, "rev-parse", "--verify", "--quiet", "MERGE_HEAD")
	if err == nil {
		return true, nil
	}
	if code, ok := gitcmd.ExitCode(err); ok {
		if code == 1 {
			return false, nil
		}
		return false, fmt.Errorf("merge-in-progress probe exited %d in %s: %w",
			code, wtPath, err)
	}
	return false, fmt.Errorf("merge-in-progress probe could not start in %s: %w",
		wtPath, err)
}

// stageEntry finds one index stage of a conflicted path. An empty object means
// the index has no such stage: that side deleted the file.
func stageEntry(ctx context.Context, dir, path string, stage int) (mode, object string, err error) {
	entries, err := gitcmd.Bytes(ctx, dir, "--literal-pathspecs", "ls-files", "--unmerged", "-z", "--", path)
	if err != nil {
		return "", "", err
	}
	for _, entry := range strings.Split(string(entries), "\x00") {
		// "<mode> <object> <stage>\t<path>"
		meta, name, _ := strings.Cut(entry, "\t")
		fields := strings.Fields(meta)
		if name == path && len(fields) == 3 && fields[2] == strconv.Itoa(stage) {
			return fields[0], fields[1], nil
		}
	}
	return "", "", nil
}

// readStage reads one index stage of a conflicted path; exists=false means that
// side deleted the file. A git failure is an error, never "deleted".
func readStage(ctx context.Context, dir, path string, stage int) (data []byte, exists bool, err error) {
	_, object, err := stageEntry(ctx, dir, path, stage)
	if err != nil || object == "" {
		return nil, false, err
	}
	data, err = gitcmd.Bytes(ctx, dir, "cat-file", "blob", object)
	return data, err == nil, err
}

// takeSide resolves a conflicted path to one side of the merge. The entry goes
// into the index as that side has it, so the file mode and symlinks survive
// also where the file system cannot hold them.
func takeSide(ctx context.Context, dir, path string, stage int) error {
	mode, object, err := stageEntry(ctx, dir, path, stage)
	if err != nil {
		return err
	}
	if object == "" {
		_, err = gitcmd.In(ctx, dir, "--literal-pathspecs", "rm", "-q", "-f", "--", path)
		return err
	}
	if _, err := gitcmd.In(ctx, dir, "update-index", "--add", "--cacheinfo", mode+","+object+","+path); err != nil {
		return err
	}
	_, err = gitcmd.In(ctx, dir, "checkout-index", "-q", "-f", "-u", "--", path)
	return err
}

// isMergeCommit reports whether HEAD in dir has a second parent.
func isMergeCommit(ctx context.Context, dir string) (bool, error) {
	parents, err := gitcmd.In(ctx, dir, "rev-list", "--parents", "-n", "1", "HEAD")
	return len(strings.Fields(parents)) > 2, err
}

// syncNameStatus runs `git diff --name-status <from> <to>` in dir and
// parses each record into a SyncFile. Rename/copy records keep both
// paths as "old -> new". The result is never nil.
func syncNameStatus(ctx context.Context, dir, from, to string) []SyncFile {
	out, err := gitcmd.Bytes(ctx, dir, "diff", "--name-status", "-z", from, to)
	if err != nil {
		return []SyncFile{}
	}
	files := make([]SyncFile, 0, 8)
	fields := strings.Split(strings.TrimSuffix(string(out), "\x00"), "\x00")
	for i := 0; i+1 < len(fields); i += 2 {
		status, path := fields[i], fields[i+1]
		if (strings.HasPrefix(status, "R") || strings.HasPrefix(status, "C")) && i+2 < len(fields) {
			path += " -> " + fields[i+2]
			i++
		}
		files = append(files, SyncFile{Path: path, Status: status})
	}
	return files
}

// hasStagedChanges reports whether `git diff --cached --quiet` finds
// staged differences in dir: exit 0 means nothing staged, exit 1 means
// something is staged, and anything else is an error.
func hasStagedChanges(ctx context.Context, dir string) (bool, error) {
	cmd := gitcmd.Command(ctx, dir, "diff", "--cached", "--quiet")
	_, err := cmd.Output()
	if err == nil {
		return false, nil
	}
	if code, ok := gitcmd.ExitCode(err); ok {
		if code == 1 {
			return true, nil
		}
		return false, fmt.Errorf("git diff --cached --quiet exited %d in %s", code, dir)
	}
	return false, fmt.Errorf("git diff --cached --quiet could not start in %s: %w", dir, err)
}

// stageGitPaths stages each path in dir with `git add -A -- <path>`.
func stageGitPaths(ctx context.Context, dir string, paths []string) error {
	for _, path := range paths {
		if _, err := gitcmd.In(ctx, dir, "--literal-pathspecs", "add", "-A", "--", path); err != nil {
			return fmt.Errorf("failed to stage %s in %s: %w", path, dir, err)
		}
	}
	return nil
}

// splitRemoteRef reports whether base is a remote-tracking ref that a
// sync may fetch: it must either start with an explicit
// refs/remotes/<remote>/ prefix (both parts non-empty) or be
// <remote>/<rest> with rest non-empty, and in both cases <remote> must
// name a CONFIGURED remote (git remote in dir). Anything else (a local
// branch with a slash, a tag, refs/heads/..., HEAD, a bare remote name)
// is not a remote ref and ok=false — there is nothing to fetch.
func splitRemoteRef(ctx context.Context, dir, base string) (remote, ref string, ok bool) {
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
	out, err := gitcmd.In(ctx, dir, "remote")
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

// syncFetchTimeout bounds the `git fetch <remote> <ref>` performed
// before a worktree is synced.
const syncFetchTimeout = 30 * time.Second

// fetchRemoteRef runs exactly `git fetch --no-tags <remote> <ref>` in
// dir (never --all, no --prune, never tags, no bare `git fetch`),
// bounded by syncFetchTimeout. The error names the remote and the ref so
// a failure can never be mistaken for a stale local ref success.
func fetchRemoteRef(ctx context.Context, dir, remote, ref string) error {
	fetchCtx, cancel := context.WithTimeout(ctx, syncFetchTimeout)
	defer cancel()
	if _, err := gitcmd.In(fetchCtx, dir, "fetch", "--no-tags", remote, ref); err != nil {
		return fmt.Errorf("could not fetch ref %s from remote %s before syncing the worktree: %w",
			ref, remote, err)
	}
	return nil
}

// verifyRef checks that ref resolves to a commit in the repository at
// dir; the git error is returned when it does not.
func verifyRef(ctx context.Context, dir, ref string) error {
	_, err := gitcmd.In(ctx, dir, "rev-parse", "--verify", "--quiet", ref+"^{commit}")
	return err
}
