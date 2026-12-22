// Package writescope enforces a restricted write scope for an agent run:
// a set of allow and deny globs, relative to the worktree root, that
// decide which paths the run may change, plus a revert helper that
// restores violating paths to their pre-run state.
package writescope

import (
	"fmt"
	"path"
	"strings"
)

// Violation is one changed/deleted path outside the configured write
// scope.
type Violation struct {
	Path   string `json:"path"`
	Status string `json:"status"`
}

// Change is one path the run changed or deleted (relative,
// slash-separated).
type Change struct {
	Path   string
	Status string
}

// DeniedError is the typed refusal returned by Scope checks.
type DeniedError struct {
	// Path is the display path, slash-separated, relative to root when
	// inside it.
	Path string
	// Allowed holds the allow globs; an empty slice displays as "**".
	Allowed []string
	// Denied holds the deny globs that matched, if any.
	Denied []string
	// Reason is the human readable refusal reason.
	Reason string
}

// Error renders the refusal message for this denied path.
func (e *DeniedError) Error() string {
	allowed := e.Allowed
	if len(allowed) == 0 {
		allowed = []string{"**"}
	}

	msg := fmt.Sprintf(
		"path outside the allowed write scope: %s; allowed: %s",
		e.Path,
		strings.Join(allowed, ", "),
	)

	if len(e.Denied) > 0 {
		msg += "; denied by: " + strings.Join(e.Denied, ", ")
	}

	return msg
}

// normalizePattern normalizes one glob pattern per the documented rules
// and returns the resulting segments, or an error describing the
// violation.
func normalizePattern(pattern string) ([]string, error) {
	p := strings.TrimSpace(pattern)
	p = strings.ReplaceAll(p, "\\", "/")

	for strings.HasPrefix(p, "./") {
		p = strings.TrimPrefix(p, "./")
	}

	p = collapseSlashes(p)

	// A trailing slash marks a directory: treat dir/ exactly like
	// dir/**.
	if p != "/" && strings.HasSuffix(p, "/") {
		p = strings.TrimSuffix(p, "/") + "/**"
	}

	if p == "" {
		return nil, fmt.Errorf("empty pattern")
	}

	// Reject absolute patterns: rooted POSIX paths and Windows drive
	// paths.
	if strings.HasPrefix(p, "/") || isDrivePath(p) {
		return nil, fmt.Errorf("absolute pattern %q is not allowed", pattern)
	}

	segs := strings.Split(p, "/")

	out := make([]string, 0, len(segs))

	for _, seg := range segs {
		switch {
		case seg == "" || seg == ".":
			// Skip empty and dot segments.
		case seg == "..":
			return nil, fmt.Errorf(
				"pattern %q must not contain a %q segment",
				pattern,
				"..",
			)
		case seg == "**":
			out = append(out, seg)
		case strings.Contains(seg, "**"):
			return nil, fmt.Errorf(
				"pattern %q is invalid: ** must be a whole path segment",
				pattern,
			)
		default:
			out = append(out, seg)
		}
	}

	if len(out) == 0 {
		return nil, fmt.Errorf("empty pattern")
	}

	return out, nil
}

// collapseSlashes replaces runs of slashes with a single slash.
func collapseSlashes(p string) string {
	for strings.Contains(p, "//") {
		p = strings.ReplaceAll(p, "//", "/")
	}

	return p
}

// isDrivePath reports whether p starts with a Windows drive prefix such
// as "C:".
func isDrivePath(p string) bool {
	if len(p) < 2 || p[1] != ':' {
		return false
	}

	c := p[0]

	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

// ValidateGlobs validates glob syntax only, with no filesystem access.
// key names the config key or flag reported in the returned error.
func ValidateGlobs(patterns []string, key string) error {
	for _, pattern := range patterns {
		if _, err := normalizePattern(pattern); err != nil {
			return fmt.Errorf("%s: %w", key, err)
		}
	}

	return nil
}

// matchSeg matches one path segment against one glob segment.
// "*" matches zero or more characters, "?" matches exactly one
// character, everything else (including brackets) is literal.
func matchSeg(pattern, seg string) bool {
	return matchSegAt(pattern, seg, 0, 0)
}

// matchSegAt is the recursive backtracker for matchSeg.
func matchSegAt(pattern, seg string, pi, si int) bool {
	for pi < len(pattern) {
		switch pattern[pi] {
		case '*':
			// Collapse consecutive stars and try every suffix length.
			for pi < len(pattern) && pattern[pi] == '*' {
				pi++
			}

			for si <= len(seg) {
				if matchSegAt(pattern, seg, pi, si) {
					return true
				}

				si++
			}

			return false
		case '?':
			if si >= len(seg) {
				return false
			}

			pi++
			si++
		default:
			if si >= len(seg) || seg[si] != pattern[pi] {
				return false
			}

			pi++
			si++
		}
	}

	return si == len(seg)
}

// matchSegments reports whether the path segments match the pattern
// segments, with "**" matching zero or more segments.
func matchSegments(pattern, pathSegs []string) bool {
	return matchSegsAt(pattern, pathSegs, 0, 0)
}

// matchSegsAt is the recursive backtracker for matchSegments.
func matchSegsAt(pattern, segs []string, pi, si int) bool {
	for pi < len(pattern) {
		if pattern[pi] == "**" {
			// Zero or more segments.
			for si <= len(segs) {
				if matchSegsAt(pattern, segs, pi+1, si) {
					return true
				}

				si++
			}

			return false
		}

		if si >= len(segs) || !matchSeg(pattern[pi], segs[si]) {
			return false
		}

		pi++
		si++
	}

	return si == len(segs)
}

// splitRel splits a slash-separated relative path into segments.
func splitRel(rel string) []string {
	return strings.Split(path.Clean(strings.ReplaceAll(rel, "\\", "/")), "/")
}
