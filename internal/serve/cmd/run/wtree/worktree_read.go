// Shared read-only plumbing for the `rush worktree status|diff|log`
// observers: a strictly read-only git runner (optional locks disabled,
// pager disabled, bounded timeout) and the helpers those commands share.
// Nothing here mutates a worktree, the index, or a store.
package wtree

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/sys/gitcmd"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	sessionlock "github.com/PHPCraftdream/rush/internal/session/proc/sessionlock"
	"github.com/PHPCraftdream/rush/internal/session/state/sessionfacts"
	"github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	"github.com/PHPCraftdream/rush/internal/store/db/migrater"
	"github.com/PHPCraftdream/rush/internal/store/db/storepath"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// worktreeReadTimeout bounds every read-only git invocation: a hung git
// (e.g. a locked repository on a network drive) must not wedge the
// observer forever.
const worktreeReadTimeout = 20 * time.Second

// worktreeSessionReadTimeout bounds each read-only store lookup done
// while probing live sessions.
const worktreeSessionReadTimeout = 10 * time.Second

// gitReadOnly runs one strictly read-only git command in dir and returns
// its RAW stdout (callers trim). `--no-optional-locks` and the
// GIT_OPTIONAL_LOCKS=0 env stop git from taking the index.lock and other
// optional locks, so commands like `git status` NEVER refresh or rewrite
// the index file; the pager env keeps output flowing without a TTY; and
// GIT_TERMINAL_PROMPT=0 makes any credential prompt fail fast instead of
// hanging. REVERT-CHECK: removing either the --no-optional-locks flag or
// the GIT_OPTIONAL_LOCKS=0 env makes a stat-refreshing `git status`
// rewrite the worktree's index (TestWorktreeStatusDoesNotModifyIndex
// fails on the unchanged-index assertion).
func gitReadOnly(ctx context.Context, dir string, args ...string) (string, error) {
	callCtx, cancel := context.WithTimeout(ctx, worktreeReadTimeout)
	defer cancel()
	full := append([]string{"--no-pager", "--no-optional-locks"}, args...)
	cmd := gitcmd.Command(callCtx, dir, full...)
	cmd.Env = append(cmd.Env,
		"GIT_OPTIONAL_LOCKS=0",
		"GIT_PAGER=cat",
		"PAGER=cat",
		"GIT_TERMINAL_PROMPT=0",
	)
	out, err := gitcmd.Output(cmd, args)
	if err != nil {
		return "", err
	}
	return string(out), nil
}

// verifyReadCommit reports whether ref resolves to a commit in the
// repository at dir (nil error) or not.
func verifyReadCommit(ctx context.Context, dir, ref string) error {
	if _, err := gitReadOnly(ctx, dir, "rev-parse", "--verify", "--quiet", ref+"^{commit}"); err != nil {
		return err
	}
	return nil
}

// resolveReadBase resolves the base ref the read-only observers compare
// against: an explicit --base wins (and must resolve); else the
// configured options.worktree.default_base (a stale ref refuses with the
// typed InvalidDefaultBaseError); else origin/main when it exists; else
// the empty string, meaning "no base" (the field is omitted).
func resolveReadBase(ctx context.Context, cwd, dataDirFlag, dir, explicit string) (string, error) {
	if explicit != "" {
		if err := verifyReadCommit(ctx, dir, explicit); err != nil {
			return "", fmt.Errorf("base ref %q does not resolve to a commit in this repository", explicit)
		}
		return explicit, nil
	}
	wo, err := config.ResolveWorktreeOptions(cwd, dataDirFlag)
	if err != nil {
		return "", err
	}
	if ref := strings.TrimSpace(wo.DefaultBase); ref != "" {
		if err := VerifyWorktreeDefaultBase(ctx, dir, ref); err != nil {
			return "", err
		}
		return ref, nil
	}
	if verifyReadCommit(ctx, dir, "origin/main") == nil {
		return "origin/main", nil
	}
	return "", nil
}

// worktreeReadDataDir returns the resolved --data-dir flag value when the
// command carries one (local or inherited), else the empty string.
func worktreeReadDataDir(cmd *cobra.Command) string {
	for _, flags := range []*pflag.FlagSet{cmd.Flags(), cmd.InheritedFlags()} {
		if f := flags.Lookup("data-dir"); f != nil {
			return f.Value.String()
		}
	}
	return ""
}

// worktreeReadEnv saves the current working directory, resolves the
// command's --cwd (which chdirs the process), and returns a cleanup that
// restores the saved directory. Every read-only command defers it so the
// process never stays inside the resolved directory.
func worktreeReadEnv(cmd *cobra.Command) (ctx context.Context, startDir, mainRoot string, cleanup func(), err error) {
	ctx = cmd.Context()
	prevWd, err := os.Getwd()
	if err != nil {
		return nil, "", "", nil, fmt.Errorf("failed to get current working directory: %w", err)
	}
	startDir, err = cmdkit.ResolveCwd(cmd)
	if err != nil {
		return nil, "", "", nil, err
	}
	cleanup = func() { _ = os.Chdir(prevWd) }
	mainRoot, err = MainCheckoutRoot(ctx, startDir)
	if err != nil {
		cleanup()
		return nil, "", "", nil, err
	}
	return ctx, startDir, mainRoot, cleanup, nil
}

// recordedLiveRun is one live top-level session a store records against the
// worktree at root.
type recordedLiveRun struct {
	id, root, dataDir string
	isolated          bool
}

// recordedLiveRuns lists the live top-level sessions of the shared main store
// and of every isolated agent-dbs store.
func recordedLiveRuns(ctx context.Context, mainRoot string) ([]recordedLiveRun, error) {
	runs, err := storeLiveRuns(ctx, filepath.Join(mainRoot, ".rush"), false)
	if err != nil {
		return nil, err
	}
	for _, dataDir := range agentStoreDirs(mainRoot) {
		// Finished lanes leave their stores behind: do not open them all.
		active, err := storeMayBeActive(dataDir)
		if err != nil {
			return nil, err
		}
		if !active {
			continue
		}
		more, err := storeLiveRuns(ctx, dataDir, true)
		if err != nil {
			return nil, err
		}
		runs = append(runs, more...)
	}
	return runs, nil
}

// storeMayBeActive reports whether any process may hold a session lock or a
// host lock in dataDir, without opening its database.
func storeMayBeActive(dataDir string) (bool, error) {
	stems, err := lockStems(dataDir)
	if err != nil {
		return false, err
	}
	if slices.ContainsFunc(stems, func(stem string) bool { return lockMayBeHeld(dataDir, stem) }) {
		return true, nil
	}
	hosts, err := filepath.Glob(filepath.Join(sessionhosts.HostsDir(dataDir), "*.lock"))
	if err != nil {
		return false, err
	}
	return slices.ContainsFunc(hosts, func(path string) bool {
		return hostMayBeAlive(dataDir, strings.TrimSuffix(filepath.Base(path), ".lock"))
	}), nil
}

// hostMayBeAlive is false only for a provably dead `rush run` host.
func hostMayBeAlive(dataDir, hostID string) bool {
	status, _ := sessionhosts.ProbeHostShared(dataDir, hostID)
	return status != sessionhosts.HostStatusDead
}

// lockMayBeHeld reads the lock record without touching the lock: false only
// for an absent or released lock and for one whose holder process is gone.
func lockMayBeHeld(dataDir, sessionID string) bool {
	kind := sessionfacts.InspectSessionLockFact(dataDir, sessionID).Kind
	return kind == sessionfacts.LockHeld || kind == sessionfacts.LockUnknown
}

// sessionLockHeld confirms a possibly held lock with a real lock attempt.
// Finished sessions are never attempted: that would create lock files and
// erase the record a crashed session left.
func sessionLockHeld(dataDir, sessionID string) (bool, error) {
	if !lockMayBeHeld(dataDir, sessionID) {
		return false, nil
	}
	lock, err := sessionlock.TryAcquireSessionLock(dataDir, sessionID)
	if err != nil {
		var busy *sessionlock.SessionLockBusyError
		if errors.As(err, &busy) {
			return true, nil
		}
		return false, fmt.Errorf("could not probe session lock for %s: %w", sessionID, err)
	}
	if err := lock.Release(); err != nil {
		return false, fmt.Errorf("could not release probe lock for %s: %w", sessionID, err)
	}
	return false, nil
}

// storeLiveRuns lists dataDir's live top-level sessions that record a
// worktree: driven by a live `rush run` (it holds no session lock between
// turns) or holding their session lock. Sub-agent sessions record the same
// worktree and are left out: the operator stops the run, not its child.
func storeLiveRuns(ctx context.Context, dataDir string, isolated bool) ([]recordedLiveRun, error) {
	sessions, err := recordedSessions(ctx, dataDir)
	if err != nil {
		return nil, err
	}
	hosts := map[string]bool{}
	var runs []recordedLiveRun
	for _, s := range sessions {
		live := false
		if s.hostID != "" {
			alive, known := hosts[s.hostID]
			if !known {
				alive = hostMayBeAlive(dataDir, s.hostID)
				hosts[s.hostID] = alive
			}
			live = alive
		}
		if !live {
			if live, err = sessionLockHeld(dataDir, s.id); err != nil {
				return nil, err
			}
		}
		if live {
			runs = append(runs, recordedLiveRun{id: s.id, root: s.root, dataDir: dataDir, isolated: isolated})
		}
	}
	return runs, nil
}

// recordedSession is one top-level session row that records a worktree;
// hostID names the host of its `rush run` driver marker, if any.
type recordedSession struct{ id, root, hostID string }

const recordedSessionsQuery = `SELECT s.id, s.workspace_root, COALESCE(d.host_id, '')
	FROM sessions s LEFT JOIN session_drivers d ON d.session_id = s.id
	WHERE s.workspace_root <> '' AND COALESCE(s.parent_session_id, '') = '' ORDER BY s.id`

// recordedSessions reads those rows of the shared store and of every tree.
func recordedSessions(ctx context.Context, dataDir string) ([]recordedSession, error) {
	found, err := sharedRecordedSessions(ctx, dataDir)
	if err != nil {
		return nil, err
	}
	inTrees, err := treeRecordedSessions(ctx, dataDir)
	return append(found, inTrees...), err
}

// treeRecordedSessions fails on any tree it cannot read: that one may be live.
func treeRecordedSessions(ctx context.Context, dataDir string) ([]recordedSession, error) {
	qctx, cancel := context.WithTimeout(ctx, worktreeSessionReadTimeout)
	defer cancel()
	tree := treestore.OpenReadOnly(qctx, dataDir)
	defer tree.Close()
	var found []recordedSession
	err := tree.ReadTrees(qctx, func(conns treestore.Conns) error {
		rows, err := conns.Read.QueryContext(qctx, recordedSessionsQuery)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var s recordedSession
			if err := rows.Scan(&s.id, &s.root, &s.hostID); err != nil {
				return err
			}
			found = append(found, s)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, fmt.Errorf("could not read the sessions of %s: %w", dataDir, err)
	}
	return found, nil
}

// sharedRecordedSessions reads strictly read-only. A missing store, or one
// this build cannot query (an old schema), records nothing. A read that ran
// out of time is an error: it must not pass for "no session".
func sharedRecordedSessions(ctx context.Context, dataDir string) ([]recordedSession, error) {
	dbPath := storepath.ActivePath(dataDir)
	if _, err := os.Stat(dbPath); err != nil {
		return nil, nil
	}
	qctx, cancel := context.WithTimeout(ctx, worktreeSessionReadTimeout)
	defer cancel()
	timedOut := func(found []recordedSession) ([]recordedSession, error) {
		if err := qctx.Err(); err != nil {
			return nil, fmt.Errorf("could not read the sessions of %s in time: %w", dataDir, err)
		}
		return found, nil
	}
	conn, err := migrater.OpenReadDB(dbPath)
	if err != nil {
		return timedOut(nil)
	}
	defer conn.Close()
	rows, err := conn.QueryContext(qctx, recordedSessionsQuery)
	if err != nil {
		return timedOut(nil)
	}
	defer rows.Close()
	var found []recordedSession
	for rows.Next() {
		var s recordedSession
		if err := rows.Scan(&s.id, &s.root, &s.hostID); err != nil {
			return timedOut(found)
		}
		found = append(found, s)
	}
	if rows.Err() != nil {
		return timedOut(found)
	}
	return found, nil
}

// agentStoreDirs lists the per-session isolated store data directories
// under <mainRoot>/.rush/agent-dbs (the .rush directory of each entry).
// A missing agent-dbs root is not an error; non-directories are skipped.
func agentStoreDirs(mainRoot string) []string {
	agentRoot := filepath.Join(mainRoot, ".rush", "agent-dbs")
	entries, err := os.ReadDir(agentRoot)
	if err != nil {
		return nil
	}
	var dirs []string
	for _, entry := range entries {
		if entry.IsDir() {
			dirs = append(dirs, filepath.Join(agentRoot, entry.Name(), ".rush"))
		}
	}
	return dirs
}
