package fs

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/agent/tools/toolcore"
	"github.com/PHPCraftdream/rush/internal/kit/fs/filepathext"
)

// delete_files is the guarded, all-or-nothing sibling of fs_delete: many
// paths in one call, one permission request for the whole call, every
// target validated (containment, .git, data dir, protected paths) BEFORE
// anything is removed. A symlink final element is removed as a link; its
// target is never followed.

//go:embed templates/delete_files.md
var deleteFilesDescription string

const (
	DeleteFilesToolName = "delete_files"
	DeleteFilesMaxPaths = 100
)

type DeleteFilesParams struct {
	Paths     []string `json:"paths" description:"Paths to delete (1-100), relative to the working directory or absolute inside it"`
	Recursive bool     `json:"recursive,omitempty" description:"Allow removing a non-empty directory tree"`
}

type DeleteFilesPermissionsParams struct {
	Paths     []string `json:"paths"`
	Recursive bool     `json:"recursive,omitempty"`
}

type DeleteFilesResponseMetadata struct {
	DeletedFiles []string `json:"deleted_files"`
}

// deleteFilesRefusal is one refused path of an all-or-nothing call.
type deleteFilesRefusal struct {
	Index  int
	Raw    string
	Reason string
	Detail string
}

// deleteFilesTarget is one accepted path; Kind is one of file, symlink,
// dir_empty, dir_recursive, absent.
type deleteFilesTarget struct {
	Raw string
	Abs string
	Rel string
	// Kind classifies the lstat result found during validation.
	Kind string
}

func NewDeleteFilesTool(permissions permission.Service, workingDir, dataDir string) fantasy.AgentTool {
	return fantasy.NewAgentTool(
		DeleteFilesToolName,
		deleteFilesDescription,
		func(ctx context.Context, params DeleteFilesParams, call fantasy.ToolCall) (fantasy.ToolResponse, error) {
			if workingDir == "" {
				return fantasy.ToolResponse{}, fmt.Errorf("no working directory")
			}
			sessionID := toolcore.GetSessionFromContext(ctx)
			if sessionID == "" {
				return fantasy.ToolResponse{}, fmt.Errorf("session_id is required")
			}
			if len(params.Paths) == 0 {
				return fantasy.NewTextErrorResponse("at least one path is required"), nil
			}
			if len(params.Paths) > DeleteFilesMaxPaths {
				return fantasy.NewTextErrorResponse(fmt.Sprintf(
					"too many paths: %d (maximum %d per call)", len(params.Paths), DeleteFilesMaxPaths)), nil
			}

			targets, refusals, err := resolveDeleteTargets(ctx, workingDir, dataDir, params.Paths, params.Recursive)
			if err != nil {
				return fantasy.ToolResponse{}, err
			}

			// All-or-nothing: any refusal deletes nothing.
			if len(refusals) > 0 {
				lines := make([]string, 0, len(refusals))
				for _, r := range refusals {
					line := fmt.Sprintf("paths[%d] %s: %s", r.Index, r.Raw, r.Reason)
					if r.Detail != "" {
						line += ": " + r.Detail
					}
					lines = append(lines, line)
				}
				return fantasy.NewTextErrorResponse(
					fmt.Sprintf("nothing deleted; %d path(s) refused:\n%s",
						len(refusals), strings.Join(lines, "\n"))), nil
			}

			// One permission request for the whole call.
			p, err := permissions.Request(ctx, permission.CreatePermissionRequest{
				SessionID:   sessionID,
				Path:        workingDir,
				ToolCallID:  call.ID,
				ToolName:    DeleteFilesToolName,
				Action:      "delete",
				Description: fmt.Sprintf("delete %d path(s)", len(params.Paths)),
				Params:      DeleteFilesPermissionsParams(params),
			})
			if err != nil {
				return fantasy.ToolResponse{}, err
			}
			if !p {
				return toolcore.NewPermissionDeniedResponse(), nil
			}

			return applyDeleteTargets(ctx, workingDir, targets)
		},
	)
}

// applyDeleteTargets removes each target in order. A failed removal is
// reported per path and does not abort the remaining paths.
func applyDeleteTargets(ctx context.Context, workingDir string, targets []deleteFilesTarget) (fantasy.ToolResponse, error) {
	var lines []string
	var applied []string
	failed := 0

	for _, t := range targets {
		rel := t.Rel
		switch t.Kind {
		case "absent":
			lines = append(lines, "absent "+rel)
		case "dir_recursive":
			if err := os.RemoveAll(t.Abs); err != nil {
				failed++
				lines = append(lines, fmt.Sprintf("failed %s: %v", rel, err))
			} else {
				applied = append(applied, rel)
				lines = append(lines, "deleted "+rel)
			}
		default: // file, symlink, dir_empty
			if err := os.Remove(t.Abs); err != nil {
				failed++
				lines = append(lines, fmt.Sprintf("failed %s: %v", rel, err))
			} else {
				applied = append(applied, rel)
				lines = append(lines, "deleted "+rel)
			}
		}
	}

	resp := fantasy.NewTextResponse(strings.Join(lines, "\n"))
	if failed > 0 && len(applied) == 0 {
		resp = fantasy.NewTextErrorResponse(strings.Join(lines, "\n"))
	}
	return fantasy.WithResponseMetadata(resp, DeleteFilesResponseMetadata{DeletedFiles: applied}), nil
}

// resolveDeleteTargets validates every path BEFORE anything is removed.
// The returned error is only for a broken environment (e.g. the working
// dir root cannot be resolved); per-path problems become refusals.
func resolveDeleteTargets(ctx context.Context, workingDir, dataDir string, paths []string, recursive bool) ([]deleteFilesTarget, []deleteFilesRefusal, error) {
	// Resolving the root once anchors every containment comparison;
	// a failure here is an environment problem, not a per-path one.
	rootResolved, err := filepath.EvalSymlinks(workingDir)
	if err != nil {
		return nil, nil, fmt.Errorf("delete_files: resolve working directory %s: %w", workingDir, err)
	}
	rootResolved = filepath.Clean(rootResolved)

	var targets []deleteFilesTarget
	var refusals []deleteFilesRefusal

	for i, raw := range paths {
		t, refusal, err := resolveOneDeleteTarget(ctx, workingDir, dataDir, rootResolved, i, raw, recursive)
		if err != nil {
			return nil, nil, err
		}
		if refusal != nil {
			refusals = append(refusals, *refusal)
			continue
		}
		targets = append(targets, *t)
	}
	return targets, refusals, nil
}

// resolveOneDeleteTarget classifies one raw path, returning either a
// target, a refusal, or an environment error.
func resolveOneDeleteTarget(ctx context.Context, workingDir, dataDir, rootResolved string, index int, raw string, recursive bool) (*deleteFilesTarget, *deleteFilesRefusal, error) {
	refuse := func(reason, detail string) *deleteFilesRefusal {
		return &deleteFilesRefusal{Index: index, Raw: raw, Reason: reason, Detail: detail}
	}

	if strings.TrimSpace(raw) == "" {
		return nil, refuse("empty", ""), nil
	}

	// Resolve the parent chain; the final element stays unresolved so a
	// symlink final element is removed as a link.
	joined := filepath.Clean(filepathext.SmartJoin(workingDir, raw))
	parentResolved, err := ResolveScopedPath(ctx, OSDisk(), workingDir, filepath.Dir(joined))
	if err != nil {
		return nil, refuse("outside_worktree", err.Error()), nil
	}
	abs := filepath.Join(parentResolved, filepath.Base(joined))

	if deletePathSame(abs, rootResolved) {
		return nil, refuse("worktree_root", ""), nil
	}
	if !deletePathUnder(abs, rootResolved) {
		return nil, refuse("outside_worktree", ""), nil
	}
	rel, err := filepath.Rel(rootResolved, abs)
	if err != nil {
		return nil, refuse("outside_worktree", err.Error()), nil
	}
	// Any .git component is off limits: the tree's own .git, a nested
	// repository or submodule gitdir, a linked-worktree pointer file, and
	// everything under them.
	for _, part := range strings.Split(filepath.ToSlash(rel), "/") {
		if deletePathSame(part, ".git") {
			return nil, refuse("git", ""), nil
		}
	}

	// Protect the rush data dir even when it does not exist yet.
	if dataDir != "" {
		ddResolved, err := filepath.EvalSymlinks(dataDir)
		if err != nil {
			ddResolved = filepath.Clean(dataDir)
		}
		if deletePathUnderOrEqual(abs, ddResolved) || deletePathUnder(ddResolved, abs) {
			return nil, refuse("data_dir", ""), nil
		}
	}

	if err := toolcore.CheckForbiddenWrite(joined); err != nil {
		return nil, refuse("protected", err.Error()), nil
	}
	if err := toolcore.CheckForbiddenWriteResolved(abs); err != nil {
		return nil, refuse("protected", err.Error()), nil
	}

	info, err := os.Lstat(abs)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return &deleteFilesTarget{Raw: raw, Abs: abs, Rel: filepath.ToSlash(rel), Kind: "absent"}, nil, nil
		}
		return nil, refuse("inaccessible", err.Error()), nil
	}
	mode := info.Mode()

	switch {
	case mode&fs.ModeSymlink != 0:
		return &deleteFilesTarget{Raw: raw, Abs: abs, Rel: filepath.ToSlash(rel), Kind: "symlink"}, nil, nil
	case info.IsDir():
		entries, readErr := os.ReadDir(abs)
		if readErr != nil {
			return nil, refuse("inaccessible", readErr.Error()), nil
		}
		if len(entries) == 0 {
			return &deleteFilesTarget{Raw: raw, Abs: abs, Rel: filepath.ToSlash(rel), Kind: "dir_empty"}, nil, nil
		}
		if !recursive {
			return nil, refuse("not_empty", "directory not empty; pass recursive=true to remove it"), nil
		}
		return &deleteFilesTarget{Raw: raw, Abs: abs, Rel: filepath.ToSlash(rel), Kind: "dir_recursive"}, nil, nil
	case mode.IsRegular():
		return &deleteFilesTarget{Raw: raw, Abs: abs, Rel: filepath.ToSlash(rel), Kind: "file"}, nil, nil
	default:
		return nil, refuse("unsupported", ""), nil
	}
}

// deletePathSame compares two cleaned absolute paths, case-insensitively
// on Windows.
func deletePathSame(a, b string) bool {
	if runtime.GOOS == "windows" {
		return strings.EqualFold(a, b)
	}
	return a == b
}

// deletePathUnder requires a real prefix boundary; case-insensitive on
// Windows. Both paths must already be filepath.Join-normalized.
func deletePathUnder(path, root string) bool {
	root = filepath.Clean(root)
	if deletePathSame(path, root) {
		return false
	}
	return strings.HasPrefix(unfold(path), unfold(root)+unfold(string(os.PathSeparator)))
}

// deletePathUnderOrEqual is deletePathUnder plus the equal case (used for
// .git and the data dir, where the entry itself is refused too).
func deletePathUnderOrEqual(path, root string) bool {
	return deletePathSame(path, root) || deletePathUnder(path, root)
}

// unfold lowercases on Windows only, keeping separators intact.
func unfold(s string) string {
	if runtime.GOOS == "windows" {
		return strings.ToLower(s)
	}
	return s
}
