// Flag validation and preparation for `rush run --worktree`: resolve or
// create the git worktree, chdir the run into it, default the session id
// to the slug, install the stream mirror, and copy stdout output
// into the main checkout's .rush/stdin at the end.
package run

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/config"
	wtree "github.com/PHPCraftdream/rush/internal/serve/cmd/run/wtree"
	"github.com/spf13/cobra"
)

// validateRunWorktreeFlags validates the --worktree/--base/--branch flag
// combination, including conflicts with --cwd. It must be callable when
// --worktree is empty to catch --base/--branch without --worktree.
func validateRunWorktreeFlags(cmd *cobra.Command, slug, base, branch string) error {
	cwdFlag, _ := cmd.Flags().GetString("cwd")
	switch {
	case slug == "" && base == "" && branch == "":
		return nil
	case slug == "":
		return fmt.Errorf("--base/--branch require --worktree")
	}
	if cwdFlag != "" {
		return fmt.Errorf("--worktree is incompatible with --cwd: " +
			"the worktree defines the working directory")
	}
	return wtree.ValidateWorktreeSlug(slug)
}

func applyRunWorktreeDataDir(cmd *cobra.Command, mainRoot, sessionID string) error {
	isolated, _ := cmd.Flags().GetBool("isolated-store")
	if !isolated || explicitRunDataDir(cmd) {
		return nil
	}
	flag := cmd.InheritedFlags().Lookup("data-dir")
	if flag == nil {
		flag = cmd.Flags().Lookup("data-dir")
	}
	if flag == nil {
		return fmt.Errorf("--data-dir flag is unavailable for isolated worktree store")
	}
	// Shared with worktreeLiveSession's probe via this one derivation so
	// the isolated store path cannot drift between run time and probing.
	return flag.Value.Set(wtree.IsolatedWorktreeStorePath(mainRoot, sessionID))
}

func explicitRunDataDir(cmd *cobra.Command) bool {
	flag := cmd.InheritedFlags().Lookup("data-dir")
	if flag == nil {
		flag = cmd.Flags().Lookup("data-dir")
	}
	return flag != nil && flag.Changed
}

// validateMirrorSessionID rejects session ids that could escape the
// .rush/stdin directory: empty, containing / or \, or "." / "..".
func validateMirrorSessionID(sessionID string) error {
	if sessionID == "" {
		return fmt.Errorf("mirror session id must not be empty")
	}
	if strings.ContainsAny(sessionID, `/\`) {
		return fmt.Errorf("mirror session id %q must not contain / or \\",
			sessionID)
	}
	if sessionID == "." || sessionID == ".." {
		return fmt.Errorf("mirror session id %q must not be %q", sessionID,
			sessionID)
	}
	return nil
}

// runWorktree is the per-run state of the --worktree feature: where the
// run executes, which mirror is installed, and what to restore in
// finish().
type runWorktree struct {
	sessionID    string
	mainRoot     string
	worktreePath string
	mirror       *wtree.StreamMirror
	prevCwd      string
	startedAt    time.Time
}

// resolveRunWorktree reads options.worktree.default_base through the
// config layers of cwd and resolves or creates the worktree.
func resolveRunWorktree(
	ctx context.Context, cwd, dataDirFlag, slug, base, branch string, stderr io.Writer,
) (wtree.WorktreeTarget, error) {
	defaultBase, err := config.ResolveWorktreeDefaultBase(cwd, dataDirFlag)
	if err != nil {
		return wtree.WorktreeTarget{}, err
	}
	return wtree.PrepareWorktree(ctx, cwd, slug, base, branch, defaultBase, stderr)
}

// prepareRunWorktree resolves or creates the worktree, chdirs into it,
// defaults the session id, and installs the stream mirror. Called only
// when slug != "".
func prepareRunWorktree(
	ctx context.Context, cmd *cobra.Command, slug, base, branch, sessionID string,
) (*runWorktree, error) {
	cwd, err := os.Getwd()
	if err != nil {
		return nil, fmt.Errorf("resolve current directory: %w", err)
	}
	target, err := resolveRunWorktree(ctx, cwd, dataFlag(cmd), slug, base, branch, os.Stderr)
	if err != nil {
		return nil, err
	}
	mainRoot := target.MainRoot
	planPath := target.Path

	prevCwd := cwd
	if err := os.Chdir(planPath); err != nil {
		return nil, fmt.Errorf("chdir into worktree %s: %w", planPath, err)
	}
	if sessionID == "" {
		sessionID = slug
	}
	if err := validateMirrorSessionID(sessionID); err != nil {
		_ = os.Chdir(prevCwd)
		return nil, err
	}
	startedAt := time.Now().UTC()
	mirror, err := wtree.StartStreamMirror()
	if err != nil {
		_ = os.Chdir(prevCwd)
		return nil, fmt.Errorf("start stdout/stderr mirroring: %w", err)
	}
	return &runWorktree{
		sessionID:    sessionID,
		mainRoot:     mainRoot,
		worktreePath: planPath,
		mirror:       mirror,
		prevCwd:      prevCwd,
		startedAt:    startedAt,
	}, nil
}

// finish stops the mirror, archives prior output when new stdout exists,
// replaces latest stdout and stderr with this run's captured tails, and restores
// the previous working directory.
func (w *runWorktree) finish() {
	outTail, errTail, mirrorErr := w.mirror.Stop()
	if mirrorErr != nil {
		fmt.Fprintf(os.Stderr, "warning: stream mirror: %v\n", mirrorErr)
	}
	dir := filepath.Join(w.mainRoot, ".rush", "stdin")
	if len(outTail) > 0 {
		if err := writeRunWorktreeOutput(dir, w.sessionID, outTail, errTail, w.startedAt); err != nil {
			fmt.Fprintf(os.Stderr, "warning: flushing mirrored run output: %v\n", err)
		}
	} else if err := preserveRunWorktreeStderr(dir, w.sessionID, errTail, w.startedAt); err != nil {
		fmt.Fprintf(os.Stderr, "warning: flushing mirrored run stderr: %v\n", err)
	}
	_ = os.Chdir(w.prevCwd)
}

func preserveRunWorktreeStderr(dir, sessionID string, errTail []byte, startedAt time.Time) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create %s: %w", dir, err)
	}
	latest := filepath.Join(dir, sessionID+".err")
	old, err := os.ReadFile(latest)
	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("read previous mirrored stderr: %w", err)
	}
	if err == nil {
		archive := filepath.Join(dir, sessionID+"."+startedAt.UTC().Format("20060102T150405.000000000Z")+".err")
		if err := writeRunWorktreeCopy(archive, old); err != nil {
			return fmt.Errorf("archive previous mirrored stderr: %w", err)
		}
	}
	return replaceRunWorktreeFile(latest, errTail)
}

func writeRunWorktreeOutput(dir, sessionID string, outTail, errTail []byte, startedAt time.Time) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create %s: %w", dir, err)
	}
	stamp := startedAt.UTC().Format("20060102T150405.000000000Z")
	for _, ext := range []string{"out", "err"} {
		latest := filepath.Join(dir, sessionID+"."+ext)
		old, err := os.ReadFile(latest)
		if err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("read previous mirrored %s: %w", ext, err)
		}
		if err == nil {
			archivePath := filepath.Join(dir, sessionID+"."+stamp+"."+ext)
			if err := writeRunWorktreeCopy(archivePath, old); err != nil {
				return fmt.Errorf("archive previous mirrored %s: %w", ext, err)
			}
		}
	}
	if err := replaceRunWorktreeFile(filepath.Join(dir, sessionID+".out"), outTail); err != nil {
		return fmt.Errorf("write mirrored stdout: %w", err)
	}
	if err := replaceRunWorktreeFile(filepath.Join(dir, sessionID+".err"), errTail); err != nil {
		return fmt.Errorf("write mirrored stderr: %w", err)
	}
	return nil
}

func replaceRunWorktreeFile(path string, data []byte) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err = file.Write(data); err != nil {
		_ = file.Close()
		return err
	}
	return file.Close()
}

func writeRunWorktreeCopy(path string, data []byte) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err = file.Write(data); err != nil {
		_ = file.Close()
		_ = os.Remove(path)
		return err
	}
	return file.Close()
}
