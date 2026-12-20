// The additive `changed_files` envelope fields: what THIS run changed,
// computed from the same before/after GitSnapshot pair the reviewer evidence
// uses, so no extra git invocations beyond one "rev-parse --show-toplevel"
// path-normalisation probe.

package review

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// ChangedFile is one entry of RunResult.ChangedFiles.
type ChangedFile struct {
	Path   string `json:"path"`
	Status string `json:"status"`         // "added" | "modified" | "deleted" | "renamed"
	From   string `json:"from,omitempty"` // rename source when Status == "renamed"
}

// ChangedFilesLimit caps how many entries changed_files carries; beyond it the
// list is cut and changed_files_total records the real count.
const ChangedFilesLimit = 500

// ChangedFilesBaseline is the pre-run working tree snapshot used for
// changed_files.
type ChangedFilesBaseline struct {
	Dir    string
	Before GitSnapshot
}

// CaptureChangedFilesBaseline captures the pre-run snapshot. It reuses
// basis.Before when basis was captured for the same working directory, else
// reads the snapshot, so a run that already captured a ReviewBasis pays
// nothing extra.
func CaptureChangedFilesBaseline(ctx context.Context, dir string, basis *ReviewBasis) ChangedFilesBaseline {
	if basis != nil && basis.WorkingDir == dir {
		return ChangedFilesBaseline{Dir: dir, Before: basis.Before}
	}
	return ChangedFilesBaseline{Dir: dir, Before: ReadGitSnapshot(ctx, dir)}
}

// AttachTo fills r's changed_files fields from b.Before and a fresh after
// snapshot. It is a no-op for a nil r. When the working directory is empty or
// either snapshot is unavailable it leaves the fields unset and appends
// exactly one warning explaining why. It uses context.WithoutCancel(ctx) for
// the after snapshot so a canceled/timed-out run still reports its changes.
func (b ChangedFilesBaseline) AttachTo(ctx context.Context, r *RunResult) {
	if r == nil {
		return
	}
	if strings.TrimSpace(b.Dir) == "" {
		r.Warnings = append(r.Warnings, "changed_files omitted: working directory unavailable")
		return
	}
	after := ReadGitSnapshot(context.WithoutCancel(ctx), b.Dir)
	if !b.Before.OK || !after.OK {
		r.Warnings = append(r.Warnings, "changed_files omitted: working directory is not inside a git work tree (run-start or run-end snapshot unavailable)")
		return
	}
	files := ChangedFilesBetween(context.WithoutCancel(ctx), b.Before, after, b.Dir)
	if len(files) > ChangedFilesLimit {
		r.ChangedFilesTruncated = true
		r.ChangedFilesTotal = len(files)
		files = files[:ChangedFilesLimit]
	}
	r.ChangedFiles = &files
}

// ChangedFilesBetween returns the files whose state changed between the two
// snapshots, sorted by Path, non-nil even when empty. Paths are relative to
// workingDir, slash-separated.
func ChangedFilesBetween(ctx context.Context, before, after GitSnapshot, workingDir string) []ChangedFile {
	out := make([]ChangedFile, 0)
	// Resolve workingDir's offset below the repo top ONCE: hoisting this out of
	// the loop keeps a 500-file run at one git process instead of 500. A
	// repo-relative prefix (not the absolute toplevel) is immune to 8.3 short
	// names, case and symlink spellings of the same directory. Empty at the
	// top and on failure.
	var prefix string
	if strings.TrimSpace(workingDir) != "" {
		if out0, err := EvidenceGit(ctx, workingDir, "rev-parse", "--show-prefix"); err == nil {
			prefix = strings.TrimRight(out0, "\r\n")
		}
	}
	// Sources of renames the after snapshot already reports: the numstat
	// diff can also list the OLD path as a plain line, which would double-
	// count the rename as a second entry.
	renameSources := make(map[string]struct{}, len(after.Renames))
	for _, old := range after.Renames {
		renameSources[old] = struct{}{}
	}
	for _, path := range ChangedDuringRun(before, after) {
		// Skip `git diff --numstat` rename-summary pseudo-paths
		// ("old => new {a => b}"): not real paths in either status map.
		if strings.Contains(path, " => ") {
			_, inAfter := after.Status[path]
			_, inBefore := before.Status[path]
			if !inAfter && !inBefore {
				continue
			}
		}
		// A rename's old path that carries no status line of its own is the
		// numstat echo of a rename reported under its new path.
		if _, isSource := renameSources[path]; isSource {
			if _, inAfterStatus := after.Status[path]; !inAfterStatus {
				continue
			}
		}
		xy, inAfter := after.Status[path]
		var entry ChangedFile
		switch {
		case inAfter && xy == "??":
			entry = ChangedFile{Path: path, Status: "added"}
		case inAfter && strings.ContainsRune(xy, 'R') && after.Renames[path] != "":
			entry = ChangedFile{Path: path, Status: "renamed", From: after.Renames[path]}
		case inAfter && strings.ContainsRune(xy, 'D'):
			entry = ChangedFile{Path: path, Status: "deleted"}
		case inAfter && strings.ContainsRune(xy, 'A'):
			entry = ChangedFile{Path: path, Status: "added"}
		case inAfter:
			entry = ChangedFile{Path: path, Status: "modified"}
		default:
			if _, ok := after.Numstat[path]; ok {
				entry = ChangedFile{Path: path, Status: "modified"}
				break
			}
			// Present only in before: cleaned/reverted/deleted.
			if workingDir == "" {
				entry = ChangedFile{Path: path, Status: "modified"}
				break
			}
			if _, err := os.Stat(filepath.Join(workingDir, filepath.FromSlash(path))); err == nil {
				entry = ChangedFile{Path: path, Status: "modified"}
			} else {
				entry = ChangedFile{Path: path, Status: "deleted"}
			}
		}
		entry.Path = relativeToWorkingDir(prefix, entry.Path)
		if entry.From != "" {
			entry.From = relativeToWorkingDir(prefix, entry.From)
		}
		out = append(out, entry)
	}
	slices.SortFunc(out, func(a, b ChangedFile) int { return strings.Compare(a.Path, b.Path) })
	return out
}

// relativeToWorkingDir converts a git-reported repo-root-relative path to one
// relative to the working directory and slash-separated, tolerating every
// failure by keeping the raw path. prefix is the working directory's
// repo-relative offset ("sub/dir/", "" at the top or when unknown), resolved
// once by the caller: this makes NO git calls and touches no absolute path.
func relativeToWorkingDir(prefix, p string) string {
	p = filepath.ToSlash(p)
	prefix = strings.TrimSuffix(filepath.ToSlash(prefix), "/")
	if prefix == "" {
		return p
	}
	rel, err := filepath.Rel(filepath.FromSlash(prefix), filepath.FromSlash(p))
	if err != nil {
		return p
	}
	return filepath.ToSlash(rel)
}

// DeletedFilesLimit caps how many entries deleted_files carries; beyond it the
// list is cut and deleted_files_total records the real count.
const DeletedFilesLimit = 500

// DeletedFilesFromMessages returns the paths deleted through the delete_files
// tool, in encounter order over msgs in the slice's given order. Only
// successful (IsError false) delete_files tool results count; each carries
// metadata {"deleted_files":[...]} with working-dir-relative slash paths.
// A result stamped with ResultAt < since is from before this run and is
// skipped; ResultAt == since and legacy unstamped rows (ResultAt == 0) are
// kept, because such rows cannot predate the run. The result is nil when
// nothing matched; the envelope field is omitempty, so nil and empty are the
// same on the wire.
func DeletedFilesFromMessages(msgs []message.Message, since int64) []string {
	var out []string
	for _, msg := range msgs {
		for _, part := range msg.Parts {
			tr, ok := part.(message.ToolResult)
			if !ok || tr.Name != "delete_files" || tr.IsError {
				continue
			}
			if tr.ResultAt > 0 && tr.ResultAt < since {
				continue
			}
			var meta struct {
				DeletedFiles []string `json:"deleted_files"`
			}
			if err := json.Unmarshal([]byte(tr.Metadata), &meta); err != nil {
				continue
			}
			out = append(out, meta.DeletedFiles...)
		}
	}
	return out
}

// SubSessionLister is the part of the session service AttachDeletedFiles
// walks to reach the worker sessions of a run: the usual lane is a parent
// that delegates, so the delete_files calls live in child sessions.
type SubSessionLister interface {
	ListSubSessions(ctx context.Context, parentSessionID string) ([]session.Session, error)
}

// deletedFilesMaxSessions bounds the session walk of AttachDeletedFiles.
const deletedFilesMaxSessions = 256

// AttachDeletedFiles fills r's deleted_files fields from the persisted
// messages of sessionID and, breadth-first, of every session below it (parent
// first, then its sub-sessions in listing order; within one session in message
// order). It is a no-op for a nil r; a nil message service or an empty session
// ID sets nothing (the field is optional, so no warning). A nil sessions
// lister reads only sessionID. A failure to list the root session's messages,
// or to list/read a child, appends exactly one warning and keeps what was
// read. When more than DeletedFilesLimit paths were deleted, the list is cut
// and the truncation pair set, matching changed_files.
func AttachDeletedFiles(ctx context.Context, r *RunResult, sessions SubSessionLister, msgs message.Service, sessionID string, since time.Time) {
	if r == nil {
		return
	}
	if msgs == nil || strings.TrimSpace(sessionID) == "" {
		return
	}
	var files []string
	var problem error
	queue := []string{sessionID}
	seen := map[string]bool{sessionID: true}
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		rows, err := msgs.List(ctx, id)
		if err != nil {
			if id == sessionID {
				r.Warnings = append(r.Warnings, fmt.Sprintf("deleted_files omitted: %v", err))
				return
			}
			if problem == nil {
				problem = err
			}
			continue
		}
		files = append(files, DeletedFilesFromMessages(rows, since.Unix())...)
		if sessions == nil {
			continue
		}
		subs, err := sessions.ListSubSessions(ctx, id)
		if err != nil {
			if problem == nil {
				problem = err
			}
			continue
		}
		for _, sub := range subs {
			if seen[sub.ID] {
				continue
			}
			if len(seen) >= deletedFilesMaxSessions {
				if problem == nil {
					problem = fmt.Errorf("more than %d sessions below the run", deletedFilesMaxSessions)
				}
				break
			}
			seen[sub.ID] = true
			queue = append(queue, sub.ID)
		}
	}
	if problem != nil {
		r.Warnings = append(r.Warnings, fmt.Sprintf("deleted_files may be incomplete: %v", problem))
	}
	if len(files) > DeletedFilesLimit {
		r.DeletedFilesTruncated = true
		r.DeletedFilesTotal = len(files)
		files = files[:DeletedFilesLimit]
	}
	r.DeletedFiles = files
}
