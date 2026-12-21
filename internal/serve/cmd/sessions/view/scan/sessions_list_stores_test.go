package sessscan

// Cross-store enumeration tests for `sessions list --all-stores / --store`.
//
// Fixtures are real SQLite stores in temp dirs built through the store
// package's own connect (the same shape the state fixture harness uses);
// the command under test is the real production RunE opened through the
// strictly read-only observer only. A fingerprint of every store file
// before/after each run proves no store is ever written or locked.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"text/tabwriter"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdtest"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/sessions/sesskit"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/heartbeat"
	sessionlock "github.com/PHPCraftdream/rush/internal/session/proc/sessionlock"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/session/state/sessionfacts"
	"github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

// crossStoreEnv builds a fake main checkout (cwd) with three real stores:
// the selected main data dir (<main>/.rush), an isolated agent-dbs store
// (<main>/.rush/agent-dbs/<slug>/.rush), and one extra store passed via
// --store. It returns the main checkout root and the store paths.
func crossStoreEnv(t *testing.T) (mainRoot, mainData, isoData, extraData string) {
	t.Helper()
	cmdtest.IsolateConfigEnvForTests(t)
	// Manually managed so the best-effort cleanup below (sidecar handles
	// can outlive the closed read-only pool briefly on Windows) cannot
	// fail the test through TempDir's strict cleanup.
	dir, err := os.MkdirTemp("", "rush-cross-store-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	mainRoot = dir
	mainData = filepath.Join(mainRoot, ".rush")
	isoData = filepath.Join(mainRoot, ".rush", "agent-dbs", "wt-a", ".rush")
	extraData = filepath.Join(mainRoot, "store-extra")
	for _, dir := range []string{mainData, isoData, extraData} {
		require.NoError(t, os.MkdirAll(dir, 0o755))
	}
	// The read-only observer leaves -wal/-shm sidecar handles that Windows
	// releases shortly after close; retry the removal like the other
	// session-test lanes do, so TempDir cleanup does not race them.
	t.Cleanup(func() { waitForSQLiteHandleRelease(t, mainRoot) })
	// The command moves the process into --cwd; restore it before the temp
	// tree goes away, or a Linux run leaves a dangling cwd for the next test.
	orig, err := os.Getwd()
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.Chdir(orig) })
	return mainRoot, mainData, isoData, extraData
}

// seedStoreSession inserts one top-level session row with a fixed
// updated_at (last activity) and optional ended_reason into a real store
// created via the store package's writer-init connect (closed before the
// command runs, so only the read-only observer ever touches it).
func seedStoreSession(t *testing.T, dataDir, id, title string, updatedAt int64, endedReason string) {
	t.Helper()
	seedStoreSessionWithWorkspace(t, dataDir, id, title, updatedAt, endedReason, "")
}

func seedStoreSessionWithWorkspace(t *testing.T, dataDir, id, title string, updatedAt int64, endedReason, workspaceRoot string) {
	t.Helper()
	conn, err := db.Connect(context.Background(), dataDir)
	require.NoError(t, err)
	_, err = conn.ExecContext(context.Background(),
		`INSERT INTO sessions (id, title, created_at, updated_at, ended_reason, workspace_root) VALUES (?, ?, ?, ?, ?, ?)`,
		id, title, updatedAt-10, updatedAt, endedReason, workspaceRoot)
	require.NoError(t, err)
	require.NoError(t, db.ReleaseConn(conn))
	_ = db.Release(dataDir)
	t.Cleanup(func() {
		waitForSQLiteHandleRelease(t, dataDir)
	})
}

// runListCapture runs the real production list command with cwd set to
// mainRoot and the given extra flag setter, capturing stdout.
func runListCapture(t *testing.T, cwd string, setFlags func(cmd *cobra.Command)) string {
	t.Helper()
	listCmd := NewSessionsListCmd()
	for _, f := range []struct{ name, typ string }{
		{"data-dir", "string"}, {"cwd", "string"}, {"debug", "bool"},
	} {
		if listCmd.Flags().Lookup(f.name) == nil {
			listCmd.Flags().String(f.name, "", "")
		}
	}
	require.NoError(t, listCmd.Flags().Set("cwd", cwd))
	if setFlags != nil {
		setFlags(listCmd)
	}
	listCmd.SetContext(context.Background())
	return cmdtest.CaptureStdout(t, func() {
		require.NoError(t, listCmd.RunE(listCmd, nil))
	})
}

// tableRowFor returns the table line containing the given substring.
func tableRowFor(out, needle string) string {
	for _, line := range strings.Split(out, "\n") {
		if strings.Contains(line, needle) {
			return line
		}
	}
	return ""
}

// storeFingerprint hashes every file (recursively) in a store dir; the
// map is the "before/after" evidence that the listing never writes.
func storeFingerprint(t *testing.T, dir string) map[string]string {
	t.Helper()
	out := map[string]string{}
	require.NoError(t, filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		b, rerr := os.ReadFile(p)
		require.NoError(t, rerr)
		sum := sha256.Sum256(b)
		out[p] = hex.EncodeToString(sum[:])
		return nil
	}))
	return out
}

// crossStoreFixture builds the standard three-store fixture. Times are
// now-relative so both --since and ordering are exercisable:
//
//	sess-main-b (main, 60s ago, finished)      <- newest
//	sess-iso-1 (agent-dbs wt-a, 120s ago, running via a live lock)
//	sess-main-a (main, 1h ago, finished (exit done))
//	sess-extra-1 (extra --store, 2h ago)       <- oldest
func crossStoreFixture(t *testing.T) (mainRoot string, nowTs int64) {
	t.Helper()
	mainRoot, mainData, isoData, extraData := crossStoreEnv(t)
	nowTs = time.Now().Unix()
	seedStoreSession(t, mainData, "sess-main-a", "older exit", nowTs-3600, "done")
	seedStoreSession(t, mainData, "sess-main-b", "fresh", nowTs-60, "")
	seedStoreSession(t, isoData, "sess-iso-1", "isolated run", nowTs-120, "")
	seedStoreSession(t, extraData, "sess-extra-1", "extra old", nowTs-7200, "")
	cmdtest.WriteLockFileAt(t, isoData, "sess-iso-1", os.Getpid())
	return mainRoot, nowTs
}

func TestSessionsListAllStores_CrossStoreTable(t *testing.T) {
	mainRoot, _ := crossStoreFixture(t)

	out := runListCapture(t, mainRoot, func(cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("all-stores", "true"))
		require.NoError(t, cmd.Flags().Set("store", filepath.Join(mainRoot, "store-extra")))
	})

	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	require.Contains(t, lines[0], "SESSION")
	require.Contains(t, lines[0], "WORKTREE")
	require.Contains(t, lines[0], "BRANCH")
	require.Contains(t, lines[0], "STATE")
	require.Contains(t, lines[0], "LAST ACTIVITY")
	require.Contains(t, lines[0], "ELAPSED")
	require.Contains(t, lines[0], "STORE")

	// Exactly the four seeded sessions, ordered by last activity
	// descending; no absolute machine path anywhere in the output.
	require.Len(t, lines, 5, "header + 4 session rows, got:\n%s", out)
	require.Contains(t, lines[1], "sess-main-b")
	require.Contains(t, lines[2], "sess-iso-1")
	require.Contains(t, lines[3], "sess-main-a")
	require.Contains(t, lines[4], "sess-extra-1")

	isoRow := lines[2]
	require.Contains(t, isoRow, "running", "a live lock holder must classify running")
	require.Contains(t, isoRow, "wt-a", "the agent-dbs slug is the WORKTREE column")
	require.Contains(t, isoRow, ".rush/agent-dbs/wt-a/.rush", "STORE is relative to the main checkout")
	require.NotContains(t, out, mainRoot, "no absolute store path may leak into the table")
	require.Contains(t, lines[3], "finished (exit done)", "a recorded ended_reason becomes the state suffix")
	require.Contains(t, tableRowFor(out, "sess-extra-1"), "store-extra")
}

func TestSessionsListAllStores_UnreadableStoreIsARow(t *testing.T) {
	mainRoot, _, _, _ := crossStoreEnv(t)
	// The selected main store and the isolated store must be readable so
	// the only unreadable row is the corrupt one.
	seedStoreSession(t, filepath.Join(mainRoot, ".rush"), "sess-main-1", "m", time.Now().Unix()-60, "")
	seedStoreSession(t, filepath.Join(mainRoot, ".rush", "agent-dbs", "wt-a", ".rush"), "sess-iso-1", "i", time.Now().Unix()-120, "")
	corrupt := filepath.Join(mainRoot, "store-corrupt")
	require.NoError(t, os.MkdirAll(corrupt, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(corrupt, "rush_store_v1.db"), []byte("this is not a sqlite database"), 0o644))

	out := runListCapture(t, mainRoot, func(cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("all-stores", "true"))
		require.NoError(t, cmd.Flags().Set("store", corrupt))
	})
	row := tableRowFor(out, "store-corrupt")
	require.NotEmpty(t, row, "the unreadable store must be listed as a row, not abort:\n%s", out)
	require.Contains(t, row, "unreadable:")
	require.NotContains(t, out, mainRoot)
}

func TestSessionsListAllStores_SinceAndStateFilters(t *testing.T) {
	mainRoot, _ := crossStoreFixture(t)

	t.Run("since_omits_older_rows", func(t *testing.T) {
		out := runListCapture(t, mainRoot, func(cmd *cobra.Command) {
			require.NoError(t, cmd.Flags().Set("all-stores", "true"))
			require.NoError(t, cmd.Flags().Set("since", "10m"))
		})
		require.Contains(t, out, "sess-main-b")
		require.Contains(t, out, "sess-iso-1")
		require.NotContains(t, out, "sess-main-a", "rows older than --since are omitted")
		require.NotContains(t, out, "sess-extra-1", "rows older than --since are omitted")
	})

	t.Run("state_running_keeps_only_the_live_row", func(t *testing.T) {
		out := runListCapture(t, mainRoot, func(cmd *cobra.Command) {
			require.NoError(t, cmd.Flags().Set("all-stores", "true"))
			require.NoError(t, cmd.Flags().Set("state", "running"))
		})
		require.Contains(t, out, "sess-iso-1")
		require.NotContains(t, out, "sess-main-b")
		require.NotContains(t, out, "sess-main-a")
		require.NotContains(t, out, "sess-extra-1")
	})

	t.Run("state_finished_prefix_matches_exit_suffix", func(t *testing.T) {
		out := runListCapture(t, mainRoot, func(cmd *cobra.Command) {
			require.NoError(t, cmd.Flags().Set("all-stores", "true"))
			require.NoError(t, cmd.Flags().Set("state", "finished"))
		})
		require.Contains(t, out, "sess-main-a")
		require.Contains(t, out, "sess-main-b")
		require.NotContains(t, out, "sess-iso-1")
	})
}

// TestSessionsListAllStores_WaitingBeatsRunning pins the precedence rule:
// a live session whose heartbeat carries a future provider rate-limit
// deadline renders as waiting, not running.
func TestSessionsListAllStores_WaitingBeatsRunning(t *testing.T) {
	mainRoot, mainData, _, _ := crossStoreEnv(t)
	nowTs := time.Now().Unix()
	seedStoreSession(t, mainData, "sess-wait-1", "rate limited", nowTs-60, "")
	cmdtest.WriteLockFileAt(t, mainData, "sess-wait-1", os.Getpid())

	t.Setenv("RUSH_HEARTBEAT_DIR", t.TempDir())
	snap := map[string]any{
		"v":                  1,
		"pid":                os.Getpid(),
		"session":            "sess-wait-1",
		"last_beat":          time.Now().UTC().Format(time.RFC3339),
		"rate_limited_until": time.Now().UTC().Add(time.Hour).Format(time.RFC3339),
	}
	b, err := json.Marshal(snap)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RUSH_HEARTBEAT_DIR"), "sess-wait-1.json"), b, 0o644))

	out := runListCapture(t, mainRoot, func(cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("all-stores", "true"))
	})
	row := tableRowFor(out, "sess-wait-1")
	require.NotEmpty(t, row, "the rate-limit-waiting session must be listed:\n%s", out)
	require.Contains(t, row, "waiting",
		"a future rate_limited_until must classify waiting even with a live lock")
	require.NotContains(t, row, "running")
}

// TestSessionsListAllStores_JSONGolden pins the cross-store NDJSON shape:
// one object per row with the stable snake_case fields session, worktree,
// branch, state, last_activity, elapsed_seconds, store. The two fields
// derived from the wall clock (last_activity / elapsed_seconds, fixture
// times are now-relative) are normalized to placeholders; every other
// byte is pinned.
func TestSessionsListAllStores_JSONGolden(t *testing.T) {
	mainRoot, _ := crossStoreFixture(t)

	out := runListCapture(t, mainRoot, func(cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("all-stores", "true"))
		require.NoError(t, cmd.Flags().Set("store", filepath.Join(mainRoot, "store-extra")))
		require.NoError(t, cmd.Flags().Set("json", "true"))
	})

	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	require.Len(t, lines, 4, "one NDJSON object per row, got:\n%s", out)

	normalize := regexp.MustCompile(`"(last_activity|elapsed_seconds)":\d+`)
	got := make([]string, 0, len(lines))
	for _, line := range lines {
		got = append(got, normalize.ReplaceAllString(line, `"${1}":<N>`))
		// Every line must be valid JSON with exactly the pinned field set.
		var obj map[string]json.RawMessage
		require.NoError(t, json.Unmarshal([]byte(line), &obj))
		keys := make([]string, 0, len(obj))
		for k := range obj {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		require.Equal(t, []string{"branch", "elapsed_seconds", "last_activity", "session", "state", "store", "worktree"}, keys)
	}

	expected := []string{
		`{"session":"sess-main-b","worktree":"","branch":"","state":"finished","last_activity":<N>,"elapsed_seconds":<N>,"store":".rush"}`,
		`{"session":"sess-iso-1","worktree":"wt-a","branch":"","state":"running","last_activity":<N>,"elapsed_seconds":<N>,"store":".rush/agent-dbs/wt-a/.rush"}`,
		`{"session":"sess-main-a","worktree":"","branch":"","state":"finished (exit done)","last_activity":<N>,"elapsed_seconds":<N>,"store":".rush"}`,
		`{"session":"sess-extra-1","worktree":"","branch":"","state":"finished","last_activity":<N>,"elapsed_seconds":<N>,"store":"store-extra"}`,
	}
	require.Equal(t, expected, got)
}

// TestSessionsListAllStores_StoreFingerprintUnchanged proves the listing
// is strictly read-only: every file (including -wal/-shm when present) of
// every touched store hashes identically before and after the run.
func TestSessionsListAllStores_StoreFingerprintUnchanged(t *testing.T) {
	mainRoot, mainData, isoData, extraData := crossStoreEnv(t)
	nowTs := time.Now().Unix()
	seedStoreSession(t, mainData, "sess-main-b", "fresh", nowTs-60, "")
	seedStoreSession(t, isoData, "sess-iso-1", "isolated run", nowTs-120, "")
	seedStoreSession(t, extraData, "sess-extra-1", "extra old", nowTs-7200, "")
	cmdtest.WriteLockFileAt(t, isoData, "sess-iso-1", os.Getpid())
	stores := []string{mainData, isoData, extraData}

	before := map[string]map[string]string{}
	for _, s := range stores {
		before[s] = storeFingerprint(t, s)
	}

	out := runListCapture(t, mainRoot, func(cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("all-stores", "true"))
		require.NoError(t, cmd.Flags().Set("store", extraData))
	})
	require.Contains(t, out, "sess-main-b")

	for _, s := range stores {
		after := storeFingerprint(t, s)
		// Every file that existed before must be byte-identical; the only
		// files the strictly read-only observer may leave behind are
		// SQLite's -wal/-shm sidecars, and the WAL must still be empty
		// (zero frames = nothing was written through the read path).
		for p, sum := range before[s] {
			require.Equal(t, sum, after[p], "store file %s must be byte-identical after a read-only listing", p)
		}
		emptySum := sha256.Sum256(nil)
		for p, sum := range after {
			if _, existed := before[s][p]; existed {
				continue
			}
			require.True(t, strings.HasSuffix(p, "-wal") || strings.HasSuffix(p, "-shm"),
				"the read-only open may only create -wal/-shm sidecars, never %s", p)
			if strings.HasSuffix(p, "-wal") {
				require.Equal(t, hex.EncodeToString(emptySum[:]), sum,
					"the -wal sidecar must stay empty: no page may be written through the read-only open")
			}
		}
	}
}

// TestSessionsListDefaultInvocationUnchanged is the regression guard for
// the additive change: without --all-stores/--store the output is the
// historical single-store table, byte for byte.
func TestSessionsListDefaultInvocationUnchanged(t *testing.T) {
	a, _, dataDir := isolatedListEnvWithConfiguredDataDir(t)

	ctx := context.Background()
	sess, err := a.Sessions.CreateWithID(ctx, "list-default-unchanged", "default table guard")
	require.NoError(t, err)

	// The expected output is built from the same fixture: the one shared
	// header plus the one shared row formatter, with the at-rest STATUS
	// rendered as the dash the classifier prints for an idle session.
	cost := sesskit.SessionBudget(ctx, a.Sessions, sess)
	// The production table renders through tabwriter (0/2 padding), so the
	// pinned expectation is rendered through the identical writer.
	var buf bytes.Buffer
	tw := tabwriter.NewWriter(&buf, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "HASH\tID\tTITLE\tMSGS\tSTATUS\tUPDATED\tTOKENS\tCOST")
	fmt.Fprint(tw, formatSessionRow(sess, "-", cost))
	require.NoError(t, tw.Flush())
	expected := buf.String()

	// Release the seed App before the command opens its own observer.
	a.Shutdown()

	out := runListCapture(t, "", func(cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("data-dir", dataDir))
	})
	require.Equal(t, expected, out,
		"the default invocation must stay byte-identical (no new flags in play)")
}

// TestSessionsListAllStores_ReleasedEmptyLockIsFinished pins item 1(a):
// a finished session's normally released session lock is a 0-byte file
// back-dated past LockStaleDuration; classifying it must not panic on an
// empty lock record and must print finished.
func TestSessionsListAllStores_ReleasedEmptyLockIsFinished(t *testing.T) {
	mainRoot, mainData, _, _ := crossStoreEnv(t)
	nowTs := time.Now().Unix()
	seedStoreSession(t, mainData, "sess-released-empty", "released lock", nowTs-60, "")
	cmdtest.ReleasedLock(t, mainData, "sess-released-empty")

	out := runListCapture(t, mainRoot, func(cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("all-stores", "true"))
	})
	row := tableRowFor(out, "sess-released-empty")
	require.NotEmpty(t, row, "the finished session must be listed without panicking:\n%s", out)
	require.Contains(t, row, "finished", "an empty released lock file must classify finished")
	require.NotContains(t, row, "running")
}

// TestSessionsListAllStores_LiveHolderOlderThanStaleWindowStaysRunning
// pins item 1(b): a live holder recorded by PID (in the lock file or the
// .pid sidecar) stays running even when its mtime is older than the
// stale window.
func TestSessionsListAllStores_LiveHolderOlderThanStaleWindowStaysRunning(t *testing.T) {
	mainRoot, mainData, _, _ := crossStoreEnv(t)
	nowTs := time.Now().Unix()
	seedStoreSession(t, mainData, "sess-live-pid", "lock pid", nowTs-60, "")
	seedStoreSession(t, mainData, "sess-live-sidecar", "sidecar pid", nowTs-120, "")

	lockPath := cmdtest.WriteLockFileAt(t, mainData, "sess-live-pid", os.Getpid())
	cmdtest.BackDateLock(t, lockPath)

	sidecarLock := cmdtest.WriteLockFileAt(t, mainData, "sess-live-sidecar", 0)
	require.NoError(t, os.WriteFile(sidecarLock, nil, 0o644))
	sidecar := sessionlock.PIDSidecarPath(sidecarLock)
	require.NoError(t, os.WriteFile(sidecar, []byte(fmt.Sprintf("%d\n", os.Getpid())), 0o644))
	cmdtest.BackDateLock(t, sidecarLock)
	cmdtest.BackDateLock(t, sidecar)

	out := runListCapture(t, mainRoot, func(cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("all-stores", "true"))
	})
	for _, id := range []string{"sess-live-pid", "sess-live-sidecar"} {
		row := tableRowFor(out, id)
		require.NotEmpty(t, row, "%s must be listed:\n%s", id, out)
		require.Contains(t, row, "running",
			"a live holder older than the stale window must stay running (%s)", id)
		require.NotContains(t, row, "finished")
	}
}

// TestSessionsListAllStores_ConfiguredDataDirectoryDiscovered pins item 2:
// a project config's options.data_directory pointing at a non-default
// store holding a session is discovered by --all-stores.
func TestSessionsListAllStores_ConfiguredDataDirectoryDiscovered(t *testing.T) {
	mainRoot, mainData, _, _ := crossStoreEnv(t)
	nowTs := time.Now().Unix()
	seedStoreSession(t, mainData, "sess-default-store", "default store row", nowTs-120, "")
	configured := filepath.Join(mainRoot, "configured-store")
	require.NoError(t, os.MkdirAll(configured, 0o755))
	seedStoreSession(t, configured, "sess-configured-store", "configured row", nowTs-60, "")

	doc := `{"options":{"data_directory":` + strconv.Quote(configured) + `}}`
	require.NoError(t, os.WriteFile(filepath.Join(mainRoot, "rush.json"), []byte(doc), 0o600))
	require.NoError(t, os.MkdirAll(filepath.Join(mainRoot, ".rush"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(mainRoot, ".rush", "rush.json"), []byte(doc), 0o600))

	out := runListCapture(t, mainRoot, func(cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("all-stores", "true"))
	})
	row := tableRowFor(out, "sess-configured-store")
	require.NotEmpty(t, row, "the configured data_directory store must be listed:\n%s", out)
	require.Contains(t, row, "configured-store",
		"the STORE column names the store relative to the main checkout")
	require.NotContains(t, out, mainRoot, "no absolute store path may leak")
}

// TestSessionsListAllStores_IsolatedStoreMapsWorktreeBySessionID pins
// item 3: an --isolated-store lane's agent-dbs directory is named by the
// session id (not the slug); the table must show the real worktree slug
// and branch matched through the worktree's session id.
func TestSessionsListAllStores_IsolatedStoreMapsWorktreeBySessionID(t *testing.T) {
	cmdtest.IsolateConfigEnvForTests(t)
	mainRoot, err := os.MkdirTemp("", "rush-cross-store-wt-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(mainRoot) })
	t.Cleanup(func() { waitForSQLiteHandleRelease(t, mainRoot) })
	// The command moves the process into --cwd; restore it before removal.
	orig, err := os.Getwd()
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.Chdir(orig) })

	ctx := context.Background()
	git := func(args ...string) string {
		cmd := platform.Command(ctx, "git", args...)
		cmd.Dir = mainRoot
		out, gerr := cmd.CombinedOutput()
		require.NoError(t, gerr, "git %v failed: %s", args, out)
		return string(out)
	}
	git("init")
	git("config", "user.email", "test@example.com")
	git("config", "user.name", "test")
	require.NoError(t, os.WriteFile(filepath.Join(mainRoot, "seed.txt"), []byte("seed"), 0o644))
	git("add", "seed.txt")
	git("commit", "-m", "seed")

	wtPath := filepath.Join(mainRoot, "worktrees", "real-slug")
	require.NoError(t, os.MkdirAll(filepath.Join(mainRoot, "worktrees"), 0o755))
	git("worktree", "add", wtPath, "-b", "feat/real")

	isoData := filepath.Join(mainRoot, ".rush", "agent-dbs", "custom-session-id", ".rush")
	require.NoError(t, os.MkdirAll(filepath.Join(mainRoot, ".rush"), 0o755))
	require.NoError(t, os.MkdirAll(isoData, 0o755))
	seedStoreSessionWithWorkspace(t, isoData, "custom-session-id", "isolated custom session",
		time.Now().Unix()-60, "", wtPath)

	out := runListCapture(t, mainRoot, func(cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("all-stores", "true"))
	})
	row := tableRowFor(out, "custom-session-id")
	require.NotEmpty(t, row, "the isolated session must be listed:\n%s", out)
	require.Contains(t, row, "real-slug", "the real worktree slug must map by session id")
	require.Contains(t, row, "feat/real", "the worktree branch must be shown")
	require.Contains(t, row, ".rush/agent-dbs/custom-session-id/.rush")
}

// TestSessionsListAllStores_InvalidStateErrors pins item 5: --state only
// accepts the documented tokens; an unknown token errors naming them.
func TestSessionsListAllStores_InvalidStateErrors(t *testing.T) {
	mainRoot, _, _, _ := crossStoreEnv(t)
	listCmd := NewSessionsListCmd()
	for _, f := range []struct{ name, typ string }{
		{"data-dir", "string"}, {"cwd", "string"}, {"debug", "bool"},
	} {
		if listCmd.Flags().Lookup(f.name) == nil {
			listCmd.Flags().String(f.name, "", "")
		}
	}
	require.NoError(t, listCmd.Flags().Set("cwd", mainRoot))
	require.NoError(t, listCmd.Flags().Set("all-stores", "true"))
	require.NoError(t, listCmd.Flags().Set("state", "bogus"))
	listCmd.SetContext(context.Background())
	var runErr error
	cmdtest.CaptureStdout(t, func() {
		runErr = listCmd.RunE(listCmd, nil)
	})
	require.Error(t, runErr)
	msg := runErr.Error()
	require.Contains(t, msg, "bogus")
	require.Contains(t, msg, "running")
	require.Contains(t, msg, "waiting")
	require.Contains(t, msg, "finished")
}

// seedStoreChildSession inserts a sub-session row (parent_session_id set)
// the way a delegated worker's session is stored.
func seedStoreChildSession(t *testing.T, dataDir, id, parentID string, updatedAt int64) {
	t.Helper()
	conn, err := db.Connect(context.Background(), dataDir)
	require.NoError(t, err)
	_, err = conn.ExecContext(context.Background(),
		`INSERT INTO sessions (id, title, parent_session_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?)`,
		id, "child", parentID, updatedAt-10, updatedAt)
	require.NoError(t, err)
	require.NoError(t, db.ReleaseConn(conn))
	_ = db.Release(dataDir)
	t.Cleanup(func() {
		waitForSQLiteHandleRelease(t, dataDir)
	})
}

// TestSessionsListAllStores_ChildSessionsExcluded pins that the cross-store
// table lists top-level sessions only, like the single-store listing: a
// delegated worker's sub-session never becomes a row of its own.
func TestSessionsListAllStores_ChildSessionsExcluded(t *testing.T) {
	mainRoot, mainData, _, _ := crossStoreEnv(t)
	now := time.Now().Unix()
	seedStoreSession(t, mainData, "sess-parent", "parent", now-60, "")
	seedStoreChildSession(t, mainData, "sess-child-worker", "sess-parent", now-30)

	out := runListCapture(t, mainRoot, func(cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("all-stores", "true"))
	})
	require.Contains(t, out, "sess-parent")
	require.NotContains(t, out, "sess-child-worker", "a sub-session must not be listed:\n%s", out)
}

// TestSessionsListAllStores_LiveDriverBetweenTurnsIsRunning pins the
// between-turns liveness rule: a lane waiting on its own outstanding batch
// job or delegation has no session lock and no heartbeat, only a live
// `rush run` driver marker plus that held batch work. The list must
// classify it running from the same activity reader `sessions status` uses.
func TestSessionsListAllStores_LiveDriverBetweenTurnsIsRunning(t *testing.T) {
	mainRoot, _, isoData, _ := crossStoreEnv(t)
	nowTs := time.Now().Unix()
	const jobID = "sess-driven-between-turns"
	const delegationID = "sess-driven-delegation"
	seedStoreSession(t, isoData, jobID, "driven between turns on a job", nowTs-60, "")
	seedStoreSession(t, isoData, delegationID, "driven between turns on a delegation", nowTs-120, "")
	cmdtest.ReleasedLock(t, isoData, jobID)
	cmdtest.ReleasedLock(t, isoData, delegationID)
	t.Setenv("RUSH_HEARTBEAT_DIR", t.TempDir())
	t.Setenv("RUSH_GLOBAL_DIR", t.TempDir())

	ctx := context.Background()
	conn, err := db.Connect(ctx, isoData)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Release(isoData) })
	host := sessionhosts.NewHostStore(conn, isoData, os.Getpid(), "allstores-driver-fixture")
	t.Cleanup(func() { _ = host.Close(context.Background()) })
	hostID, err := host.EnsureHost(ctx)
	require.NoError(t, err)
	require.NoError(t, host.ClaimSessionDriver(ctx, jobID))
	require.NoError(t, host.ClaimSessionDriver(ctx, delegationID))

	bs := session.NewBatchStore(conn)
	// The lane waits between turns on its own outstanding shell job.
	_, err = bs.Reserve(ctx, session.BatchReservation{
		Owner: jobID, Host: hostID, RunnerID: "allstores-driver-fixture",
		ToolCallID: "call-job", InputHash: "hash-job", Sequence: 1,
		Root: session.BatchReservationNode{Values: db.ReserveBatchNodeParams{
			Kind: "batch", Mode: sql.NullString{String: "parallel", Valid: true},
			State: "running", ControlState: "none",
		}, Children: []session.BatchReservationNode{
			{Values: db.ReserveBatchNodeParams{
				Kind: "task", TaskKind: sql.NullString{String: "command", Valid: true},
				State: "running", ControlState: "none",
			}},
		}},
	})
	require.NoError(t, err)
	// The lane waits between turns on a live sub-agent delegation.
	_, err = bs.Reserve(ctx, session.BatchReservation{
		Owner: delegationID, Host: hostID, RunnerID: "allstores-driver-fixture",
		ToolCallID: "call-delegation", InputHash: "hash-delegation", Sequence: 1,
		Root: session.BatchReservationNode{Values: db.ReserveBatchNodeParams{
			Kind: "batch", Mode: sql.NullString{String: "parallel", Valid: true},
			State: "running", ControlState: "none",
		}, Children: []session.BatchReservationNode{
			{Values: db.ReserveBatchNodeParams{
				Kind: "task", TaskKind: sql.NullString{String: "command", Valid: true},
				State: "running", ControlState: "none",
				ChildSessionID: sql.NullString{String: "child-session-1", Valid: true},
			}},
		}},
	})
	require.NoError(t, err)

	out := runListCapture(t, mainRoot, func(cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("all-stores", "true"))
	})
	for _, id := range []string{jobID, delegationID} {
		row := tableRowFor(out, id)
		require.NotEmpty(t, row, "%s must be listed:\n%s", id, out)
		require.Contains(t, row, "running",
			"a live driver marker with outstanding batch work must classify running, got row: %s", row)
		require.NotContains(t, row, "finished")
	}
}

// Work held open only by a killed driver is not a running lane: a store kept
// for a month listed every crashed session as running.
func TestSessionsListAllStores_DeadDriverIsNotRunning(t *testing.T) {
	t.Parallel()
	for _, kind := range []sessionfacts.ActivityKind{sessionfacts.ActivityBetweenTurns, sessionfacts.ActivityDelegating} {
		v := sessionfacts.ActivityVerdict{Kind: kind}
		require.Equal(t, "running", crossStoreState(v, coresession.Session{ID: "s"}, nil, time.Now()))
		v.DriverDead = true
		require.Equal(t, "finished (driver died)", crossStoreState(v, coresession.Session{ID: "s"}, nil, time.Now()))
	}
	scheduled := sessionfacts.ActivityVerdict{Kind: sessionfacts.ActivityBetweenTurns, WaitingOn: []string{sessionfacts.WaitSchedule}}
	ended := coresession.Session{ID: "s", EndedReason: "timeout"}
	require.Equal(t, "finished (exit timeout)", crossStoreState(scheduled, ended, nil, time.Now()),
		"an open schedule without a driver runs nothing")
	scheduled.PID = 42
	require.Equal(t, "running", crossStoreState(scheduled, ended, nil, time.Now()))
}

// An expired liveness read proves nothing: 210 of 391 sessions once read as
// running because their facts were not read in time.
func TestSessionsListAllStores_UnreadLivenessIsNotRunning(t *testing.T) {
	t.Parallel()
	s := coresession.Session{ID: "s", EndedReason: "done"}
	v := sessionfacts.ClassifySessionActivity(sessionfacts.ActivityFacts{
		EndedReason: "done", Unreadable: []string{"the session's own jobs", "the session's wake schedules"},
	})
	require.Equal(t, "unreadable: the session's own jobs, the session's wake schedules", crossStoreState(v, s, nil, time.Now()))
	beats := map[string]heartbeat.Entry{"s": {Session: "s", Alive: true}}
	require.Equal(t, "running", crossStoreState(v, s, beats, time.Now()), "a live heartbeat is evidence of its own")

	proven := sessionfacts.ClassifySessionActivity(sessionfacts.ActivityFacts{
		OwnRunningJobs: 1, Unreadable: []string{"the session's wake schedules"},
	})
	require.Equal(t, "running", crossStoreState(proven, s, nil, time.Now()), "a running job was read")
}

// TestSessionsListAllStores_DiscoveredWorktreeWithoutStoreOmitted pins the
// noise-row fix: a discovered worktree whose .rush directory exists but
// holds no session store is omitted from the table and the NDJSON stream,
// while a store that exists but cannot be read is still reported unreadable.
func TestSessionsListAllStores_DiscoveredWorktreeWithoutStoreOmitted(t *testing.T) {
	cmdtest.IsolateConfigEnvForTests(t)
	mainRoot, err := os.MkdirTemp("", "rush-cross-store-absent-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(mainRoot) })
	t.Cleanup(func() { waitForSQLiteHandleRelease(t, mainRoot) })
	orig, err := os.Getwd()
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.Chdir(orig) })
	t.Setenv("RUSH_GLOBAL_DIR", t.TempDir())

	ctx := context.Background()
	git := func(args ...string) string {
		cmd := platform.Command(ctx, "git", args...)
		cmd.Dir = mainRoot
		out, gerr := cmd.CombinedOutput()
		require.NoError(t, gerr, "git %v failed: %s", args, out)
		return string(out)
	}
	git("init")
	git("config", "user.email", "test@example.com")
	git("config", "user.name", "test")
	require.NoError(t, os.WriteFile(filepath.Join(mainRoot, "seed.txt"), []byte("seed"), 0o644))
	git("add", "seed.txt")
	git("commit", "-m", "seed")

	require.NoError(t, os.MkdirAll(filepath.Join(mainRoot, "worktrees"), 0o755))
	noStoreWT := filepath.Join(mainRoot, "worktrees", "nostore")
	git("worktree", "add", noStoreWT, "-b", "feat/nostore")
	require.NoError(t, os.MkdirAll(filepath.Join(noStoreWT, ".rush"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(noStoreWT, ".rush", "rush.json"), []byte("{}"), 0o600))

	brokenWT := filepath.Join(mainRoot, "worktrees", "broken")
	git("worktree", "add", brokenWT, "-b", "feat/broken")
	brokenDir := filepath.Join(brokenWT, ".rush")
	require.NoError(t, os.MkdirAll(brokenDir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(brokenDir, "rush_store_v1.db"), []byte("not a sqlite database"), 0o644))

	mainData := filepath.Join(mainRoot, ".rush")
	require.NoError(t, os.MkdirAll(mainData, 0o755))
	seedStoreSession(t, mainData, "sess-main-only", "main row", time.Now().Unix()-60, "")

	out := runListCapture(t, mainRoot, func(cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("all-stores", "true"))
	})
	require.Contains(t, out, "sess-main-only")
	require.NotContains(t, out, "nostore",
		"a discovered worktree with no store must not produce a row:\n%s", out)
	require.NotContains(t, out, "no session store found",
		"an absent store is not an error row:\n%s", out)
	brokenRow := tableRowFor(out, "worktrees/broken/.rush")
	require.NotEmpty(t, brokenRow, "a store that exists but cannot be read must still be a row:\n%s", out)
	require.Contains(t, brokenRow, "unreadable:")

	jsonOut := runListCapture(t, mainRoot, func(cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("all-stores", "true"))
		require.NoError(t, cmd.Flags().Set("json", "true"))
	})
	require.NotContains(t, jsonOut, "nostore",
		"the absent store must also be omitted from --json:\n%s", jsonOut)
	require.NotContains(t, jsonOut, "no session store found")
	require.Contains(t, jsonOut, `"state":"unreadable:`)
}

// seedStoreSessionInWorktree inserts one top-level session row bound to
// the recorded worktree root and branch.
func seedStoreSessionInWorktree(t *testing.T, dataDir, id, title string, updatedAt int64, workspaceRoot, gitBranch string) {
	t.Helper()
	conn, err := db.Connect(context.Background(), dataDir)
	require.NoError(t, err)
	_, err = conn.ExecContext(context.Background(),
		`INSERT INTO sessions (id, title, created_at, updated_at, workspace_root, git_branch) VALUES (?, ?, ?, ?, ?, ?)`,
		id, title, updatedAt-10, updatedAt, workspaceRoot, gitBranch)
	require.NoError(t, err)
	require.NoError(t, db.ReleaseConn(conn))
	_ = db.Release(dataDir)
	t.Cleanup(func() {
		waitForSQLiteHandleRelease(t, dataDir)
	})
}

// TestSessionsListAllStores_SecondSessionOnWorktreeMapsRecordedWorktree
// pins the isolated-store row mapping: an isolated store is named by the
// session id, so a second session on an existing worktree must show the
// worktree/branch the run recorded, not the store directory name.
func TestSessionsListAllStores_SecondSessionOnWorktreeMapsRecordedWorktree(t *testing.T) {
	cmdtest.IsolateConfigEnvForTests(t)
	mainRoot, err := os.MkdirTemp("", "rush-cross-store-wt2-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(mainRoot) })
	t.Cleanup(func() { waitForSQLiteHandleRelease(t, mainRoot) })
	orig, err := os.Getwd()
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.Chdir(orig) })
	t.Setenv("RUSH_GLOBAL_DIR", t.TempDir())

	ctx := context.Background()
	git := func(args ...string) string {
		cmd := platform.Command(ctx, "git", args...)
		cmd.Dir = mainRoot
		out, gerr := cmd.CombinedOutput()
		require.NoError(t, gerr, "git %v failed: %s", args, out)
		return string(out)
	}
	git("init")
	git("config", "user.email", "test@example.com")
	git("config", "user.name", "test")
	require.NoError(t, os.WriteFile(filepath.Join(mainRoot, "seed.txt"), []byte("seed"), 0o644))
	git("add", "seed.txt")
	git("commit", "-m", "seed")

	require.NoError(t, os.MkdirAll(filepath.Join(mainRoot, "worktrees"), 0o755))
	wtPath := filepath.Join(mainRoot, "worktrees", "lane")
	git("worktree", "add", wtPath, "-b", "feat/lane")

	nowTs := time.Now().Unix()
	require.NoError(t, os.MkdirAll(filepath.Join(mainRoot, ".rush"), 0o755))
	// Two sessions on the same worktree, each in its own session-named
	// isolated store: the second must resolve from the recorded worktree.
	for i, id := range []string{"lane-1", "lane-2"} {
		dataDir := filepath.Join(mainRoot, ".rush", "agent-dbs", id, ".rush")
		require.NoError(t, os.MkdirAll(dataDir, 0o755))
		seedStoreSessionInWorktree(t, dataDir, id, "session "+id, nowTs-int64(120-60*i), wtPath, "feat/lane")
	}

	out := runListCapture(t, mainRoot, func(cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("all-stores", "true"))
	})
	for _, id := range []string{"lane-1", "lane-2"} {
		row := tableRowFor(out, id)
		require.NotEmpty(t, row, "%s must be listed:\n%s", id, out)
		fields := strings.Fields(row)
		require.GreaterOrEqual(t, len(fields), 3, "row must have SESSION WORKTREE BRANCH columns: %s", row)
		require.Equal(t, "lane", fields[1], "%s: WORKTREE must come from the recorded worktree, got row: %s", id, row)
		require.Equal(t, "feat/lane", fields[2], "%s: BRANCH must come from the recorded worktree, got row: %s", id, row)
	}

	jsonOut := runListCapture(t, mainRoot, func(cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("all-stores", "true"))
		require.NoError(t, cmd.Flags().Set("json", "true"))
	})
	bySession := map[string]crossStoreListItem{}
	for _, line := range strings.Split(strings.TrimSpace(jsonOut), "\n") {
		var item crossStoreListItem
		require.NoError(t, json.Unmarshal([]byte(line), &item))
		bySession[item.Session] = item
	}
	for _, id := range []string{"lane-1", "lane-2"} {
		item, ok := bySession[id]
		require.True(t, ok, "%s missing from --json:\n%s", id, jsonOut)
		require.Equal(t, "lane", item.Worktree)
		require.Equal(t, "feat/lane", item.Branch)
	}
}
