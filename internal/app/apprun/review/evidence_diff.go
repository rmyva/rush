// Git-snapshot evidence: reading the working tree and parsing the
// porcelain status / diff --numstat lines that feed the before/after diff.

package review

import (
	"context"
	"io"
	"os"
	"strings"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
)

// ReadGitSnapshot reads the working tree at dir. A missing git binary, a
// directory that is not inside a work tree, or any failure of the status
// command yields GitSnapshot{OK: false} — the evidence then says plainly that
// there is no repository instead of guessing.
func ReadGitSnapshot(ctx context.Context, dir string) GitSnapshot {
	if strings.TrimSpace(dir) == "" {
		return GitSnapshot{}
	}
	out, err := EvidenceGit(ctx, dir, "-c", "core.quotepath=off", "status", "--porcelain=v1", "--branch")
	if err != nil {
		return GitSnapshot{}
	}
	snap := GitSnapshot{
		OK:      true,
		Status:  make(map[string]string),
		Numstat: make(map[string]string),
		Renames: make(map[string]string),
	}
	for i, line := range strings.Split(out, "\n") {
		line = strings.TrimRight(line, "\r")
		if i == 0 {
			snap.Branch = evidenceStatusBranch(line)
			continue
		}
		if path, xy, ok := evidenceStatusEntry(line); ok {
			snap.Status[path] = xy
			if from, ok := evidenceStatusRename(line); ok {
				snap.Renames[path] = from
			}
		}
	}
	// An empty repository has no HEAD, and `git diff HEAD` fails there; the
	// plain working-tree diff is the best available answer for it.
	numstat, numErr := EvidenceGit(ctx, dir, "-c", "core.quotepath=off", "diff", "--numstat", "HEAD")
	if numErr != nil {
		if numstat, numErr = EvidenceGit(ctx, dir, "-c", "core.quotepath=off", "diff", "--numstat"); numErr != nil {
			numstat = ""
		}
	}
	for _, line := range strings.Split(numstat, "\n") {
		if path, entry, ok := evidenceNumstatEntry(line); ok {
			snap.Numstat[path] = entry
		}
	}
	if head, headErr := EvidenceGit(ctx, dir, "rev-parse", "--short", "HEAD"); headErr == nil {
		snap.Head = strings.TrimSpace(head)
	}
	return snap
}

// EvidenceGit runs one bounded, non-locking git command in dir.
func EvidenceGit(ctx context.Context, dir string, args ...string) (string, error) {
	runCtx, cancel := context.WithTimeout(ctx, reviewEvidenceGitTimeout)
	defer cancel()
	cmd := platform.Command(runCtx, "git", args...)
	cmd.Dir = dir
	cmd.Env = evidenceGitEnv()
	var out strings.Builder
	cmd.Stdout = &out
	// Stderr must not reach the porcelain parser; on failure it stays unsurfaced.
	cmd.Stderr = io.Discard
	if err := cmd.Run(); err != nil {
		return "", err
	}
	return out.String(), nil
}

// evidenceGitEnv inherits the process environment and forces
// GIT_OPTIONAL_LOCKS=0 unless the operator already set it: a read-only status
// must not be able to refresh .git/index (and leave an index.lock behind) in
// a tree several agents share. Same reasoning as shell.go's A8 fix.
func evidenceGitEnv() []string {
	env := os.Environ()
	const marker = "GIT_OPTIONAL_LOCKS"
	for _, entry := range env {
		if entry == marker || strings.HasPrefix(entry, marker+"=") {
			return env
		}
	}
	return append(env, marker+"=0")
}

// evidenceStatusBranch parses the `## branch...upstream [ahead N]` header of
// `git status --porcelain=v1 --branch`. An empty repository prints
// "## No commits yet on <branch>" instead.
func evidenceStatusBranch(line string) string {
	rest := strings.TrimPrefix(strings.TrimRight(line, "\r"), "## ")
	if after, ok := strings.CutPrefix(rest, "No commits yet on "); ok {
		return after
	}
	if i := strings.Index(rest, "..."); i > 0 {
		return rest[:i]
	}
	if i := strings.IndexAny(rest, " \t"); i > 0 {
		return rest[:i]
	}
	return rest
}

// evidenceStatusEntry splits one porcelain status line into its two XY
// columns and its path. Rename/copy entries read "XY old -> new", where the
// new path is the one that matters for the diff.
func evidenceStatusEntry(line string) (path, xy string, ok bool) {
	if len(line) < 4 {
		return "", "", false
	}
	xy = line[:2]
	rest := strings.TrimRight(strings.TrimPrefix(line[2:], " "), "\r")
	if rest == "" {
		return "", "", false
	}
	if i := strings.LastIndex(rest, " -> "); i >= 0 {
		rest = rest[i+len(" -> "):]
	}
	if rest == "" {
		return "", "", false
	}
	return rest, xy, true
}

// evidenceStatusRename reports whether one porcelain status line is a
// rename/copy entry ("XY old -> new") and, if so, returns the old path.
// It reuses the same line[2:] remainder logic as evidenceStatusEntry.
func evidenceStatusRename(line string) (from string, ok bool) {
	if len(line) < 4 {
		return "", false
	}
	rest := strings.TrimRight(strings.TrimPrefix(line[2:], " "), "\r")
	i := strings.LastIndex(rest, " -> ")
	if i <= 0 {
		return "", false
	}
	from = rest[:i]
	if from == "" {
		return "", false
	}
	return from, true
}

// evidenceNumstatEntry splits one `git diff --numstat` line
// ("<added>\t<deleted>\t<path>") into path and the raw add/delete columns.
// Binary files report "-" for both columns, which is kept verbatim.
func evidenceNumstatEntry(line string) (path, entry string, ok bool) {
	parts := strings.Split(strings.TrimRight(line, "\r"), "\t")
	if len(parts) < 3 {
		return "", "", false
	}
	path = strings.Join(parts[2:], "\t")
	if path == "" {
		return "", "", false
	}
	return path, parts[0] + "\t" + parts[1], true
}
