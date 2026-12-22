// Shared fixtures and helpers for the wtsync tests: real temporary git
// repositories, fingerprinting, command invocation, and the self-exec
// helper process used as a cmd-strategy merge driver.
package wtsync

import (
	"bytes"
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	sessionlock "github.com/PHPCraftdream/rush/internal/session/proc/sessionlock"
	"github.com/stretchr/testify/require"
)

// syncTestMu serializes process cwd changes and git worktree creation
// across tests so machine state stays deterministic.
var syncTestMu sync.Mutex

// syncGit runs one git command in dir and fails the test on any error,
// naming the arguments and the combined output. Returns trimmed output.
func syncGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	out, err := syncGitOut(t, dir, args...)
	require.NoError(t, err, "git %s in %s failed with output:\n%s",
		strings.Join(args, " "), dir, out)
	return out
}

// syncGitOut runs one git command in dir and returns the trimmed
// combined output and error without requiring success.
func syncGitOut(t *testing.T, dir string, args ...string) (string, error) {
	t.Helper()
	cmd := platform.Command(context.Background(), "git", args...)
	cmd.Dir = dir
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	err := cmd.Run()
	return strings.TrimSpace(buf.String()), err
}

// makeSyncTestRepo creates a real temporary git repository whose branch
// is `main` regardless of git defaults, with the fixture files committed.
// Returns the repository root.
func makeSyncTestRepo(t *testing.T) string {
	t.Helper()
	base, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	root := filepath.Join(base, "main")
	require.NoError(t, os.MkdirAll(root, 0o755))
	syncGit(t, root, "init", "-q")
	syncGit(t, root, "symbolic-ref", "HEAD", "refs/heads/main")
	syncGit(t, root, "config", "user.email", "test@example.com")
	syncGit(t, root, "config", "user.name", "Test")
	// No CRLF conversion: byte-exact file fixtures are asserted below.
	syncGit(t, root, "config", "core.autocrlf", "false")
	require.NoError(t, os.WriteFile(filepath.Join(root, "README.md"), []byte("readme\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(root, "shared.txt"), []byte("base\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(root, ".gitignore"), []byte("worktrees/\n.rush/\n"), 0o644))
	syncGit(t, root, "add", ".")
	syncGit(t, root, "commit", "-q", "-m", "init")
	return root
}

// addSyncWorktree adds a linked worktree with a branch named slug under
// <main>/worktrees/<slug> and returns the worktree path.
func addSyncWorktree(t *testing.T, main, slug string) string {
	t.Helper()
	wt := filepath.Join(main, WorktreeDirName, slug)
	syncGit(t, main, "worktree", "add", "-q", "-b", slug, wt)
	return wt
}

// syncFingerprint captures everything a sync or merge could change in
// dir: every ref, HEAD, the index, git status, and the raw bytes of every
// regular file. Directories named .git or .rush are skipped, and the
// top-level worktrees directory of the main checkout is skipped too.
func syncFingerprint(t *testing.T, dir string) string {
	t.Helper()
	parts := []string{
		dir,
		syncGit(t, dir, "for-each-ref", "--format=%(refname) %(objectname)"),
		"HEAD " + syncGit(t, dir, "rev-parse", "HEAD"),
		"index:\n" + syncGit(t, dir, "ls-files", "-s"),
		"status:\n" + syncGit(t, dir, "status", "--porcelain"),
	}
	require.NoError(t, filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			rel, relErr := filepath.Rel(dir, path)
			if relErr != nil {
				return relErr
			}
			base := d.Name()
			if base == ".git" || base == ".rush" || rel == WorktreeDirName {
				return filepath.SkipDir
			}
			return nil
		}
		data, readErr := os.ReadFile(path)
		if readErr != nil {
			return readErr
		}
		parts = append(parts, path+"\x00"+string(data))
		return nil
	}))
	return strings.Join(parts, "\n====\n")
}

// syncCall describes one `rush worktree sync` invocation for runSync.
type syncCall struct {
	From          string
	FromSet       bool
	Fetch         bool
	Strategies    []string
	KeepConflicts bool
	Force         bool
	JSON          bool
}

// runSync invokes runWorktreeSync for slug in the repo at mainRoot with
// the flags described by c, and returns stdout, stderr, and the error
// (which may carry a typed ExitCode).
func runSync(t *testing.T, mainRoot, slug string, c syncCall) (stdout, stderr string, err error) {
	t.Helper()
	// Process cwd changes must be serialized across tests.
	syncTestMu.Lock()
	defer syncTestMu.Unlock()
	wd, wdErr := os.Getwd()
	require.NoError(t, wdErr)
	defer func() { _ = os.Chdir(wd) }()

	cmd := NewSyncCmd(syncProbe)
	if cmd.Flags().Lookup("cwd") == nil {
		cmd.Flags().StringP("cwd", "c", "", "")
	}
	require.NoError(t, cmd.Flags().Set("cwd", mainRoot))
	if c.FromSet {
		require.NoError(t, cmd.Flags().Set("from", c.From))
	}
	if c.Fetch {
		require.NoError(t, cmd.Flags().Set("fetch", "true"))
	}
	if c.KeepConflicts {
		require.NoError(t, cmd.Flags().Set("keep-conflicts", "true"))
	}
	if c.Force {
		require.NoError(t, cmd.Flags().Set("force", "true"))
	}
	if c.JSON {
		require.NoError(t, cmd.Flags().Set("json", "true"))
	}
	for _, s := range c.Strategies {
		require.NoError(t, cmd.Flags().Set("strategy", s))
	}
	cmd.SetContext(t.Context())
	var out, errBuf bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errBuf)
	err = runWorktreeSync(cmd, []string{slug}, syncProbe)
	return out.String(), errBuf.String(), err
}

// writeSyncProjectConfig writes rush.json at the main checkout root.
func writeSyncProjectConfig(t *testing.T, mainRoot, jsonText string) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(mainRoot, "rush.json"), []byte(jsonText), 0o644))
}

// writeSyncTOML writes .rush/sync.toml at the main checkout root.
func writeSyncTOML(t *testing.T, mainRoot, tomlText string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Join(mainRoot, ".rush"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(mainRoot, ".rush", "sync.toml"),
		[]byte(tomlText), 0o644))
}

// readSyncFile reads one file and fails the test on any error.
func readSyncFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	return string(data)
}

// syncTOMLQuote renders s as a TOML single-quoted literal string for
// embedding executable paths and commands in .rush/sync.toml. Test values
// must not contain single quotes.
func syncTOMLQuote(s string) string {
	return "'" + s + "'"
}

// TestSyncStrategyHelper is a self-exec helper process standing in for a
// cmd-strategy merge driver. The parent test binary re-invokes itself as
// `TestSyncStrategyHelper -- <mode> <args...>`; a normal test-suite run
// finds no "--" separator and passes without doing anything.
func TestSyncStrategyHelper(t *testing.T) {
	idx := -1
	for i, arg := range os.Args {
		if arg == "--" {
			idx = i
			break
		}
	}
	if idx < 0 {
		return
	}
	args := os.Args[idx+1:]
	if len(args) == 0 {
		return
	}
	switch args[0] {
	case "debug":
		require.GreaterOrEqual(t, len(args), 2)
		if err := os.WriteFile(args[1], []byte("ran\n"), 0o644); err != nil {
			os.Exit(2)
		}
		os.Exit(0)
	case "combine":
		require.Equal(t, 5, len(args))
		read := func(p string) string {
			data, err := os.ReadFile(p)
			if err != nil {
				os.Exit(2)
			}
			return string(data)
		}
		base := read(args[1])
		ours := read(args[2])
		theirs := read(args[3])
		if err := os.WriteFile(args[4], []byte("B:"+base+"O:"+ours+"T:"+theirs), 0o644); err != nil {
			os.Exit(2)
		}
		os.Exit(0)
	case "fail":
		os.Exit(7)
	case "noout":
		os.Exit(0)
	case "registry":
		require.Equal(t, 5, len(args))
		read := func(p string) string {
			data, err := os.ReadFile(p)
			if err != nil {
				os.Exit(2)
			}
			return string(data)
		}
		parse := func(text string) ([]string, map[string]string) {
			var order []string
			names := map[string]string{}
			for _, line := range strings.Split(text, "\n") {
				line = strings.TrimRight(line, "\r")
				if strings.TrimSpace(line) == "" {
					continue
				}
				i := strings.LastIndex(line, "=")
				if i < 0 {
					continue
				}
				key, name := line[:i], line[i+1:]
				if _, seen := names[key]; !seen {
					order = append(order, key)
				}
				names[key] = name
			}
			return order, names
		}
		oursOrder, oursNames := parse(read(args[2]))
		theirsOrder, theirsNames := parse(read(args[3]))
		for _, key := range oursOrder {
			if name, inTheirs := theirsNames[key]; inTheirs && name != oursNames[key] {
				fmt.Fprintf(os.Stderr, "conflict for key %s\n", key)
				os.Exit(9)
			}
		}
		var b strings.Builder
		for _, key := range oursOrder {
			b.WriteString(key + "=" + oursNames[key] + "\n")
		}
		for _, key := range theirsOrder {
			if _, seen := oursNames[key]; seen {
				continue
			}
			b.WriteString(key + "=" + theirsNames[key] + "\n")
		}
		if err := os.WriteFile(args[4], []byte(b.String()), 0o644); err != nil {
			os.Exit(2)
		}
		os.Exit(0)
	default:
		os.Exit(6)
	}
}

// syncProbe is a minimal live check: every lock of the main store and of the
// slug's isolated store.
func syncProbe(_ context.Context, wtPath, mainRoot string) (string, string, error) {
	id := filepath.Base(wtPath)
	for _, dataDir := range []string{
		filepath.Join(mainRoot, ".rush"),
		filepath.Join(mainRoot, ".rush", "agent-dbs", id, ".rush"),
	} {
		if _, err := os.Stat(filepath.Join(dataDir, "locks")); err != nil {
			continue
		}
		lock, err := sessionlock.TryAcquireSessionLock(dataDir, id)
		if err != nil {
			return id, "rush sessions kill " + id, nil
		}
		if err := lock.Release(); err != nil {
			return "", "", err
		}
	}
	return "", "", nil
}
