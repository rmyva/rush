// Package wthooks runs the configured lane-worktree lifecycle hooks
// (options.worktree.after_sync and options.worktree.before_commit).
package wthooks

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/PHPCraftdream/rush/internal/kit/sys/gitcmd"
	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
)

// Config keys for the lane-worktree hook phases.
const (
	ConfigKeyAfterSync    = "options.worktree.after_sync"
	ConfigKeyBeforeCommit = "options.worktree.before_commit"
)

// Hook is one configured lifecycle hook: Cmd is an argv vector run
// directly in the lane directory with no shell; Paths are lane-relative
// paths staged with `git add` after Cmd exits 0.
type Hook struct {
	Cmd   []string
	Paths []string
}

// Run executes hooks in order in dir. Each command runs through
// platform.Command (argv form, never a shell) with Dir=dir; a start
// failure or non-zero exit returns an error naming key[i].cmd. After a
// successful command each lane-relative path that exists and is not
// matched by .gitignore is staged with `git add -- <path>` (never -f);
// missing or ignored paths are skipped. Command stdout/stderr are written
// to the supplied writers (nil means discard).
func Run(ctx context.Context, dir, key string, hooks []Hook, stdout, stderr io.Writer) error {
	out := stdout
	if out == nil {
		out = io.Discard
	}
	errOut := stderr
	if errOut == nil {
		errOut = io.Discard
	}
	for i, h := range hooks {
		if len(h.Cmd) == 0 || strings.TrimSpace(h.Cmd[0]) == "" {
			return fmt.Errorf("%s[%d].cmd: command is required", key, i)
		}
		c := platform.Command(ctx, h.Cmd[0], h.Cmd[1:]...)
		c.Dir = dir
		c.Stdout = out
		c.Stderr = errOut
		gitcmd.StripHookEnv(c)
		if err := c.Run(); err != nil {
			return fmt.Errorf("%s[%d].cmd (%s) failed in %s: %w", key, i, h.Cmd[0], dir, err)
		}
		for j, p := range h.Paths {
			if err := stagePath(ctx, dir, p); err != nil {
				return fmt.Errorf("%s[%d].paths[%d]: %w", key, i, j, err)
			}
		}
	}
	return nil
}

// stagePath stages one lane-relative path with `git add --` unless the
// path is invalid, missing, or matched by .gitignore.
func stagePath(ctx context.Context, dir, rel string) error {
	abs, err := validateRelPath(dir, rel)
	if err != nil {
		return err
	}
	if _, err := os.Stat(abs); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("stat %s: %w", rel, err)
	}
	ignored, err := isIgnored(ctx, dir, rel)
	if err != nil {
		return err
	}
	if ignored {
		return nil
	}
	c := gitcmd.Command(ctx, dir, "add", "--", rel)
	out, err := c.CombinedOutput()
	if err != nil {
		return fmt.Errorf("git add -- %s in %s failed: %s: %w", rel, dir, strings.TrimSpace(string(out)), err)
	}
	return nil
}

// validateRelPath resolves a lane-relative path and refuses anything
// that is empty, absolute, or escapes dir.
func validateRelPath(dir, rel string) (string, error) {
	if rel == "" || strings.ContainsRune(rel, '\x00') {
		return "", fmt.Errorf("invalid path %q", rel)
	}
	if filepath.IsAbs(rel) || filepath.VolumeName(rel) != "" {
		return "", fmt.Errorf("path %q must be relative to the lane directory", rel)
	}
	abs := filepath.Clean(filepath.Join(dir, rel))
	if !filepath.IsAbs(abs) {
		return "", fmt.Errorf("path %q resolved to a non-absolute path", rel)
	}
	back, err := filepath.Rel(dir, abs)
	if err != nil || strings.HasPrefix(back, "..") {
		return "", fmt.Errorf("path %q escapes the lane directory %s", rel, dir)
	}
	return abs, nil
}

// isIgnored reports whether git check-ignore matches the path. Exit 1
// means the path is not ignored.
func isIgnored(ctx context.Context, dir, rel string) (bool, error) {
	c := gitcmd.Command(ctx, dir, "check-ignore", "-q", "--", rel)
	err := c.Run()
	if err == nil {
		return true, nil
	}
	if code, ok := gitcmd.ExitCode(err); ok && code == 1 {
		return false, nil
	}
	return false, fmt.Errorf("git check-ignore -- %s in %s failed: %w", rel, dir, err)
}
