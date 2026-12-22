package gitcmd

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
)

// Worktree is one record of `git worktree list --porcelain`.
type Worktree struct {
	Path     string // Absolute native-separator cleaned path.
	Head     string // Commit sha, when present.
	Branch   string // Short branch name (no refs/heads/ prefix); "" when detached/bare.
	Bare     bool
	Detached bool
}

// ListWorktrees parses `git worktree list --porcelain` output. Records are
// separated by blank lines; "locked ..." lines are ignored.
func ListWorktrees(ctx context.Context, dir string) ([]Worktree, error) {
	out, err := In(ctx, dir, "worktree", "list", "--porcelain")
	if err != nil {
		return nil, err
	}
	var entries []Worktree
	var cur *Worktree
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimRight(line, "\r")
		if line == "" {
			cur = nil
			continue
		}
		attr, value, _ := strings.Cut(line, " ")
		switch attr {
		case "worktree":
			entries = append(entries, Worktree{})
			cur = &entries[len(entries)-1]
			cur.Path = cleanPath(dir, value)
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

// cleanPath converts a slash path reported by git into a cleaned absolute
// native path relative to dir.
func cleanPath(dir, p string) string {
	if !filepath.IsAbs(p) {
		p = filepath.Join(dir, filepath.FromSlash(p))
	}
	return filepath.Clean(filepath.FromSlash(p))
}

// MainCheckoutRoot returns the main (first listed) worktree of the
// repository containing startDir, so it works from a linked worktree too.
// A bare main repository is rejected: it cannot host worktrees/.
func MainCheckoutRoot(ctx context.Context, startDir string) (string, error) {
	entries, err := ListWorktrees(ctx, startDir)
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

// IsIgnored reports whether absPath is matched by the ignore rules of the
// repository at dir. check-ignore rejects --literal-pathspecs, and a path
// after `--` is literal already.
func IsIgnored(ctx context.Context, dir, absPath string) (bool, error) {
	_, err := Command(ctx, dir, "check-ignore", "-q", "--", absPath).Output()
	if err == nil {
		return true, nil
	}
	if code, ok := ExitCode(err); ok {
		if code == 1 {
			return false, nil
		}
		return false, fmt.Errorf("git check-ignore exited %d for %s", code, absPath)
	}
	return false, fmt.Errorf("git check-ignore could not start: %w", err)
}

// BranchExists reports whether refs/heads/<branch> resolves in dir.
func BranchExists(ctx context.Context, dir, branch string) (bool, error) {
	_, err := Command(ctx, dir, "show-ref", "--verify", "--quiet",
		"refs/heads/"+branch).Output()
	if err == nil {
		return true, nil
	}
	if code, ok := ExitCode(err); ok {
		if code == 1 {
			return false, nil
		}
		return false, fmt.Errorf("git show-ref exited %d for refs/heads/%s", code, branch)
	}
	return false, fmt.Errorf("git show-ref could not start: %w", err)
}

// IsAncestor reports whether commit a is an ancestor of commit b in dir.
func IsAncestor(ctx context.Context, dir, a, b string) (bool, error) {
	_, err := In(ctx, dir, "merge-base", "--is-ancestor", a, b)
	if err == nil {
		return true, nil
	}
	if code, ok := ExitCode(err); ok && code == 1 {
		return false, nil
	}
	return false, err
}

// IsDirty reports whether `git status --porcelain` in wtPath prints anything.
func IsDirty(ctx context.Context, wtPath string) (bool, error) {
	out, err := In(ctx, wtPath, "status", "--porcelain")
	if err != nil {
		return false, err
	}
	return out != "", nil
}
