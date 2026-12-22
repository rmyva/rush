package verify

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/PHPCraftdream/rush/internal/kit/sys/gitcmd"
	static "github.com/PHPCraftdream/rush/internal/serve/ops/verify/static"
)

func worktreeRoot(ctx context.Context, directory string) (string, error) {
	b, err := gitcmd.Command(ctx, directory, "rev-parse", "--show-toplevel").Output()
	if err != nil {
		return "", fmt.Errorf("directory is not inside a git worktree: %w", err)
	}
	root, err := filepath.Abs(strings.TrimSpace(string(b)))
	if err != nil {
		return "", fmt.Errorf("invalid repository root: %w", err)
	}
	return root, nil
}

func RunTree(ctx context.Context, target string) (static.Tree, error) {
	candidate := target
	var root string
	var err error
	if !filepath.IsAbs(candidate) {
		cwd, e := os.Getwd()
		if e != nil {
			return static.Tree{}, fmt.Errorf("cannot determine current directory: %w", e)
		}
		root, err = worktreeRoot(ctx, cwd)
		if err != nil {
			return static.Tree{}, err
		}
		candidate = filepath.Join(root, filepath.FromSlash(candidate))
	} else {
		candidate = filepath.Clean(candidate)
	}
	candidate, err = filepath.Abs(candidate)
	if err != nil {
		return static.Tree{}, err
	}
	if filepath.IsAbs(target) {
		root, err = worktreeRoot(ctx, candidate)
		if err != nil {
			return static.Tree{}, err
		}
	}
	// Windows reports temp paths in 8.3 short form on one side and long form on
	// the other; compare canonical forms so an inside path is never "outside".
	root = canonicalPath(root)
	candidate = canonicalPath(candidate)
	targetRel, err := filepath.Rel(root, candidate)
	if err != nil {
		return static.Tree{}, err
	}
	if targetRel == ".." || strings.HasPrefix(targetRel, ".."+string(filepath.Separator)) {
		return static.Tree{}, fmt.Errorf("target outside repository")
	}
	info, err := os.Stat(candidate)
	if err != nil || !info.IsDir() {
		return static.Tree{}, fmt.Errorf("target is missing or not a directory")
	}
	cmd := gitcmd.Command(ctx, root, "ls-files", "-z")
	if index := hookIndex(ctx, root); index != "" {
		cmd.Env = append(cmd.Env, "GIT_INDEX_FILE="+index)
	}
	raw, err := cmd.Output()
	if err != nil {
		return static.Tree{}, fmt.Errorf("git ls-files failed: %w", err)
	}
	paths := []string{}
	trimmed := strings.TrimSuffix(string(raw), "\x00")
	if trimmed != "" {
		paths = strings.Split(trimmed, "\x00")
	}
	return static.InspectTree(root, filepath.ToSlash(targetRel), paths)
}

// hookIndex returns the calling hook's GIT_INDEX_FILE when it is an index of
// the repository at root, else "". A partial commit and `commit -a` hand their
// pre-commit hook a temporary index in the git directory: it, not the regular
// index, lists what is being committed. Another repository's index is dropped.
func hookIndex(ctx context.Context, root string) string {
	index := os.Getenv("GIT_INDEX_FILE")
	if index == "" {
		return ""
	}
	if !filepath.IsAbs(index) {
		index = filepath.Join(root, index)
	}
	// A leftover value may name a removed file, which git reads as empty.
	if _, err := os.Stat(index); err != nil {
		return ""
	}
	gitDir, err := gitcmd.In(ctx, root, "rev-parse", "--absolute-git-dir")
	if err != nil {
		return ""
	}
	// SameFile, not string equality: Windows short names and letter case.
	own, ownErr := os.Stat(gitDir)
	parent, parentErr := os.Stat(filepath.Dir(index))
	if ownErr != nil || parentErr != nil || !os.SameFile(own, parent) {
		return ""
	}
	return index
}

// canonicalPath resolves symlinks and, on Windows, short 8.3 names; a path
// that cannot be resolved is returned unchanged.
func canonicalPath(p string) string {
	if resolved, err := filepath.EvalSymlinks(p); err == nil {
		return resolved
	}
	return p
}
