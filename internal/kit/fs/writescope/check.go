package writescope

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

// Scope is a compiled write scope. It is immutable after Compile and
// safe for concurrent use. A nil or zero-value scope allows nothing to
// be decided on its own; use Compile to build one.
type Scope struct {
	// root is the cleaned absolute worktree root.
	root string

	// evalRoot is the symlink-resolved root used for containment checks.
	evalRoot string

	// rootUnresolved marks a volume EvalSymlinks cannot handle; paths on it
	// are compared lexically.
	rootUnresolved bool

	// allow holds compiled allow pattern segment lists.
	allow [][]string

	// deny holds compiled deny pattern segment lists.
	deny [][]string

	// allowRaw and denyRaw keep the normalized raw patterns for display.
	allowRaw []string
	denyRaw  []string
}

// Compile validates and compiles the scope. root is the worktree root
// (absolute or relative; must be non-empty).
func Compile(root string, allow, deny []string) (*Scope, error) {
	if err := ValidateGlobs(allow, "allow"); err != nil {
		return nil, err
	}

	if err := ValidateGlobs(deny, "deny"); err != nil {
		return nil, err
	}

	if strings.TrimSpace(root) == "" {
		return nil, fmt.Errorf("root must be non-empty")
	}

	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, fmt.Errorf("resolve root: %w", err)
	}

	abs = filepath.Clean(abs)

	evalRoot := abs
	resolved, evalErr := filepath.EvalSymlinks(abs)
	if evalErr == nil {
		evalRoot = filepath.Clean(resolved)
	}

	scope := &Scope{
		root:           abs,
		evalRoot:       evalRoot,
		rootUnresolved: evalErr != nil,
		allowRaw:       make([]string, 0, len(allow)),
		denyRaw:        make([]string, 0, len(deny)),
	}

	for _, pattern := range allow {
		segs, err := normalizePattern(pattern)
		if err != nil {
			return nil, fmt.Errorf("allow: %w", err)
		}

		scope.allow = append(scope.allow, segs)
		scope.allowRaw = append(scope.allowRaw, normalizeForDisplay(pattern))
	}

	for _, pattern := range deny {
		segs, err := normalizePattern(pattern)
		if err != nil {
			return nil, fmt.Errorf("deny: %w", err)
		}

		scope.deny = append(scope.deny, segs)
		scope.denyRaw = append(scope.denyRaw, normalizeForDisplay(pattern))
	}

	return scope, nil
}

// normalizeForDisplay normalizes a pattern for error display without
// failing.
func normalizeForDisplay(pattern string) string {
	p := strings.TrimSpace(pattern)
	p = strings.ReplaceAll(p, "\\", "/")

	for strings.HasPrefix(p, "./") {
		p = strings.TrimPrefix(p, "./")
	}

	p = collapseSlashes(p)

	if p != "" && p != "/" && strings.HasSuffix(p, "/") {
		p = strings.TrimSuffix(p, "/") + "/**"
	}

	return p
}

// Restricted reports whether any allow or deny glob is configured.
func (s *Scope) Restricted() bool {
	if s == nil {
		return false
	}

	return len(s.allow) > 0 || len(s.deny) > 0
}

// CheckPath checks one path, relative to root or absolute. A nil error
// means the path is allowed.
func (s *Scope) CheckPath(path string) error {
	if s == nil {
		return nil
	}

	display, refused, reason := s.resolve(path)
	if refused {
		return &DeniedError{
			Path:    display,
			Allowed: s.allowRaw,
			Denied:  nil,
			Reason:  reason,
		}
	}

	// Resolve the real root-relative path so globs are checked against
	// the actual location after symlink resolution, not just the lexical
	// path.
	realRel := display

	if joined := filepath.Join(s.root, filepath.FromSlash(display)); joined != "" {
		if real, escapeReason := s.realPath(joined); escapeReason == "" && real != "" {
			if rel, err := filepath.Rel(s.evalRoot, real); err == nil {
				realRel = toSlashRel(rel)
			}
		}
	}

	denied := s.matchDeny(display)

	if realMatched := s.matchDeny(realRel); realMatched != nil {
		denied = dedupeStrings(append(denied, realMatched...))
	}

	if denied != nil {
		return &DeniedError{
			Path:    display,
			Allowed: s.allowRaw,
			Denied:  denied,
			Reason:  "path matches a deny glob",
		}
	}

	if !s.matchAllow(display) || !s.matchAllow(realRel) {
		return &DeniedError{
			Path:    display,
			Allowed: s.allowRaw,
			Denied:  nil,
			Reason:  "path does not match any allow glob",
		}
	}

	return nil
}

// dedupeStrings returns xs with duplicates removed, preserving order.
func dedupeStrings(xs []string) []string {
	seen := make(map[string]bool, len(xs))
	out := make([]string, 0, len(xs))

	for _, x := range xs {
		if !seen[x] {
			seen[x] = true
			out = append(out, x)
		}
	}

	return out
}

// CheckRel checks a root-relative path, as reported by git. Absolute
// paths and ".." escapes are denied the same way as in CheckPath.
func (s *Scope) CheckRel(rel string) error {
	return s.CheckPath(rel)
}

// MatchesDeny reports whether rel matches a deny glob, lexically, with
// no symlink resolution.
func (s *Scope) MatchesDeny(rel string) bool {
	if s == nil {
		return false
	}

	return s.matchDeny(toSlashRel(rel)) != nil
}

// matchDeny returns the deny globs that match display, or nil. A deny
// glob also matches when it matches an ancestor prefix of the path, so
// a bare directory name denies everything under it.
func (s *Scope) matchDeny(display string) []string {
	if len(s.deny) == 0 {
		return nil
	}

	segs := foldPath(splitRel(display))

	matched := make([]string, 0, len(s.deny))

	for i, pattern := range s.deny {
		p := foldPattern(pattern)

		if matchSegments(p, segs) {
			matched = append(matched, s.denyRaw[i])
			continue
		}

		for k := 1; k < len(segs); k++ {
			if matchSegments(p, segs[:k]) {
				matched = append(matched, s.denyRaw[i])
				break
			}
		}
	}

	if len(matched) == 0 {
		return nil
	}

	return matched
}

// matchAllow reports whether display matches any allow glob. An empty
// allow list allows everything not denied.
func (s *Scope) matchAllow(display string) bool {
	if len(s.allow) == 0 {
		return true
	}

	segs := foldPath(splitRel(display))

	for _, pattern := range s.allow {
		if matchSegments(foldPattern(pattern), segs) {
			return true
		}
	}

	return false
}

// resolve maps an input path to a display path inside-or-outside root.
// It returns the display path, whether the path is refused (outside or
// escaping), and the refusal reason.
func (s *Scope) resolve(input string) (display string, refused bool, reason string) {
	cleaned := filepath.Clean(input)

	// Display path: relative to root when inside, else the cleaned path
	// as given, slash-separated.
	toSlash := func(p string) string {
		return strings.ReplaceAll(filepath.ToSlash(p), "\\", "/")
	}

	var displayPath string

	inside := false

	if filepath.IsAbs(cleaned) {
		if rel, err := filepath.Rel(s.root, cleaned); err == nil &&
			rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			inside = true
			displayPath = toSlash(rel)
		} else {
			displayPath = toSlash(cleaned)
		}
	} else {
		inside = true
		displayPath = toSlash(cleaned)
	}

	if inside {
		joined := filepath.Join(s.root, filepath.FromSlash(displayPath))

		// Lexical escape first: a syntactic ".." escape is refused even
		// before symlink resolution.
		lexRel, lexErr := filepath.Rel(s.root, joined)
		if lexErr != nil || lexRel == ".." ||
			strings.HasPrefix(lexRel, ".."+string(filepath.Separator)) {
			return toSlash(cleaned), true, "path is outside the worktree"
		}

		if _, escapeReason := s.realPath(joined); escapeReason != "" {
			return toSlash(lexRel), true, escapeReason
		}

		return toSlash(lexRel), false, ""
	}

	// Absolute path outside root: refused as given.
	return displayPath, true, "path is outside the worktree"
}

// realPath resolves symlinks of target by finding the longest existing
// ancestor, calling filepath.EvalSymlinks on it, and appending the
// remaining non-existent segments. It returns a non-empty reason when
// the resolved location escapes the worktree.
func (s *Scope) realPath(target string) (string, string) {
	if resolved, err := filepath.EvalSymlinks(target); err == nil {
		return s.contain(resolved)
	}

	// Walk up starting from target itself so the final component of a
	// non-existent target is preserved.
	ancestor := target
	tail := make([]string, 0, 4)

	for {
		if info, err := os.Lstat(ancestor); err == nil {
			// Always resolved: a link (or a Windows short name) may sit
			// anywhere above the ancestor.
			ev, evErr := filepath.EvalSymlinks(ancestor)
			switch {
			case evErr == nil:
				ancestor = ev
			case !s.rootUnresolved || info.Mode()&os.ModeSymlink != 0:
				return "", "path resolves outside the worktree"
			}
			break
		}

		parent := filepath.Dir(ancestor)
		if parent == ancestor {
			break
		}

		tail = append([]string{filepath.Base(ancestor)}, tail...)
		ancestor = parent
	}

	resolved := ancestor

	for _, seg := range tail {
		resolved = filepath.Join(resolved, seg)
	}

	return s.contain(resolved)
}

// contain checks containment of resolved against the
// EvalSymlinks-resolved root, falling back to the cleaned root.
func (s *Scope) contain(resolved string) (string, string) {
	resolved = filepath.Clean(resolved)

	root := s.evalRoot

	rel, err := filepath.Rel(root, resolved)
	if err != nil || rel == ".." ||
		strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", "path resolves outside the worktree"
	}

	return resolved, ""
}

// foldPath lowercases segments on case-insensitive platforms so glob
// matching follows the platform filesystem.
func foldPath(segs []string) []string {
	if !caseInsensitive() {
		return segs
	}

	out := make([]string, len(segs))

	for i, seg := range segs {
		out[i] = strings.ToLower(seg)
	}

	return out
}

// foldPattern lowercases a pattern segment on case-insensitive
// platforms.
func foldPattern(segs []string) []string {
	return foldPath(segs)
}

// caseInsensitive reports whether the platform filesystem compares
// paths case-insensitively.
func caseInsensitive() bool {
	return runtime.GOOS == "windows" || runtime.GOOS == "darwin"
}

// toSlashRel normalizes a path to a slash-separated relative form.
func toSlashRel(p string) string {
	return strings.ReplaceAll(filepath.ToSlash(filepath.Clean(p)), "\\", "/")
}

// ViolationError is returned to the CLI when a run violated its scope.
type ViolationError struct {
	Violations []Violation
}

// Error renders the violation summary.
func (e *ViolationError) Error() string {
	parts := make([]string, 0, len(e.Violations))

	for _, v := range e.Violations {
		parts = append(parts, v.Path+" ("+v.Status+")")
	}

	return fmt.Sprintf(
		"write scope violated: %d path(s) outside the allowed write scope: %s",
		len(e.Violations),
		strings.Join(parts, ", "),
	)
}

// ExitCode is the exit code used for a scope violation; it matches the
// --verify failure path.
func (e *ViolationError) ExitCode() int {
	return 1
}

// CheckChanges returns the violations among changes. Each path is
// checked with CheckRel and results are deduplicated by normalized
// path, first entry winning. A path present in verifyExcluded is
// skipped unless it matches a deny glob.
func (s *Scope) CheckChanges(changes []Change, verifyExcluded map[string]bool) []Violation {
	violations := make([]Violation, 0)

	seen := make(map[string]bool, len(changes))

	for _, change := range changes {
		rel := toSlashRel(change.Path)

		if seen[rel] {
			continue
		}

		seen[rel] = true

		if !verifyExcluded[rel] || s.MatchesDeny(rel) {
			if err := s.CheckRel(rel); err != nil {
				violations = append(violations, Violation{
					Path:   rel,
					Status: change.Status,
				})
			}
		}
	}

	if len(violations) == 0 {
		return nil
	}

	return violations
}
