package writescope

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
)

// RevertRefusal says why a violating path was not reverted.
type RevertRefusal struct {
	Path   string `json:"path"`
	Reason string `json:"reason"`
}

// Revert restores violating paths to the commit head: a path that commit
// has is checked out from it, any other path is removed with os.Remove. A path present in preDirty (it had uncommitted changes
// before the run started) is not touched and is reported in refused.
// It returns the paths actually restored or removed.
func Revert(
	ctx context.Context,
	root, head string,
	violations []Violation,
	preDirty map[string]bool,
) (reverted []string, refused []RevertRefusal) {
	reverted = make([]string, 0)
	refused = make([]RevertRefusal, 0)

	seen := make(map[string]bool)

	for _, violation := range violations {
		rel := toSlashRel(violation.Path)

		if seen[rel] {
			continue
		}

		seen[rel] = true

		if filepath.IsAbs(rel) || rel == ".." ||
			strings.HasPrefix(rel, "../") {
			refused = append(refused, RevertRefusal{
				Path:   rel,
				Reason: "path is outside the worktree",
			})

			continue
		}

		if preDirty[rel] {
			refused = append(refused, RevertRefusal{
				Path: rel,
				Reason: "path had uncommitted changes " +
					"before the run started",
			})

			continue
		}

		if tracked, err := isTracked(ctx, root, head, rel); err != nil {
			refused = append(refused, RevertRefusal{
				Path:   rel,
				Reason: err.Error(),
			})

			continue
		} else if tracked {
			if err := checkoutFrom(ctx, root, head, rel); err != nil {
				refused = append(refused, RevertRefusal{
					Path:   rel,
					Reason: err.Error(),
				})

				continue
			}

			reverted = append(reverted, rel)

			continue
		}

		full := filepath.Join(root, filepath.FromSlash(rel))

		if err := os.Remove(full); err != nil {
			if os.IsNotExist(err) {
				// The violation was a deletion of an untracked path;
				// nothing to remove.
				continue
			}

			refused = append(refused, RevertRefusal{
				Path:   rel,
				Reason: err.Error(),
			})

			continue
		}

		reverted = append(reverted, rel)
	}

	if len(reverted) == 0 {
		reverted = nil
	}

	if len(refused) == 0 {
		refused = nil
	}

	return reverted, refused
}

// gitRaw runs a git command in root and returns its stdout unchanged.
func gitRaw(ctx context.Context, root string, args ...string) (string, error) {
	// Paths are passed literally: a file name may contain glob characters.
	cmd := platform.Command(ctx, "git", append([]string{"--literal-pathspecs"}, args...)...)
	cmd.Dir = root
	cmd.Env = append(os.Environ(), "GIT_OPTIONAL_LOCKS=0")

	var stdout, stderr bytes.Buffer

	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		reason := strings.TrimSpace(stderr.String())

		if reason == "" {
			reason = err.Error()
		}

		return "", fmt.Errorf("git %s: %s", strings.Join(args, " "), reason)
	}

	return stdout.String(), nil
}

// isTracked reports whether the commit head has rel. A git failure is an
// error, never "untracked": the caller deletes untracked paths.
func isTracked(ctx context.Context, root, head, rel string) (bool, error) {
	if head == "" {
		return false, nil
	}

	out, err := gitRaw(ctx, root, "ls-tree", "-z", "--name-only", head, "--", rel)

	return out != "", err
}

// checkoutFrom restores rel from the commit head.
func checkoutFrom(ctx context.Context, root, head, rel string) error {
	_, err := gitRaw(ctx, root, "checkout", head, "--", rel)

	return err
}
