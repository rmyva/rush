package sessstate

// Task #402 lane 1 regressions for `sessions status` on the strictly
// read-only store observer: a held writer-init lock cannot delay it, a
// relative --cwd selects the same store as the absolute spelling, and
// repairable interrupted work (dead-host driver marker, unfinished
// assistant, live batch node) is observed without any recovery or row
// changes.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/config"
	cfgmodel "github.com/PHPCraftdream/rush/internal/config/model"
	"github.com/PHPCraftdream/rush/internal/config/store/settings"
	"github.com/PHPCraftdream/rush/internal/kit/fs/filelock"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdtest"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/sessions/sessobs"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

// runBounded runs fn on its own goroutine so a reverted observer (a path
// that blocks forever in setupApp's writer-init AcquireFileLock) fails the
// test at the bound instead of hanging the whole suite. On timeout the
// worker goroutine cannot be force-killed (it is blocked in a kernel lock
// wait) — the test fails red and reports the bound, which is the point.
func runBounded(t *testing.T, bound time.Duration, name string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(bound):
		t.Fatalf("%s did not return within %s: the observer path is blocking (reverted to setupApp?)", name, bound)
	}
}

func TestSessionsStatus_RunE_UnderHeldWriterInitLock(t *testing.T) {
	tmp := cmdtest.IsolateConfigEnvForTests(t)
	workDir := t.TempDir()
	orig, err := os.Getwd()
	require.NoError(t, err)
	require.NoError(t, os.Chdir(workDir))
	t.Cleanup(func() { _ = os.Chdir(orig) })

	dataDir := filepath.Join(tmp, "status-observer-data")
	ctx := context.Background()
	conn, err := db.Connect(ctx, dataDir)
	require.NoError(t, err)
	svc := coresession.NewService(db.New(conn), conn)
	sess, err := svc.CreateWithID(ctx, "status-observer-locked", "status under a held writer-init lock")
	require.NoError(t, err)
	require.NoError(t, db.Release(dataDir))

	statusCmd := NewSessionsStatusCmd()
	ensureRootFlagStandIns(statusCmd, dataDir)
	if f := statusCmd.Flags().Lookup("cwd"); f == nil {
		statusCmd.Flags().StringP("cwd", "c", "", "")
	}
	require.NoError(t, statusCmd.Flags().Set("cwd", ""))

	// Hold the exact lock setupApp blocks on: <dataDir>/writer-init.lock.
	lk, err := filelock.TryAcquireFileLock(filepath.Join(dataDir, "writer-init.lock"))
	require.NoError(t, err, "test must hold the writer-init lock itself")
	defer func() { _ = lk.Release() }()

	runCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	statusCmd.SetContext(runCtx)

	started := time.Now()
	var stdout, _ string
	runBounded(t, 20*time.Second, "sessions status under a held writer-init lock", func() {
		stdout, _ = cmdtest.CaptureStdoutAndStderr(t, func() {
			require.NoError(t, statusCmd.RunE(statusCmd, []string{sess.ID}))
		})
	})
	require.Less(t, time.Since(started), 20*time.Second,
		"the observer path must not wait on the writer-init lock")
	require.True(t, strings.Contains(stdout, sess.ID),
		"status under a held writer-init lock must still snapshot the seeded session; got:\n%s", stdout)
}

func TestSessionsStatus_RunE_RelativeCwdSelectsSameStore(t *testing.T) {
	tmp := cmdtest.IsolateConfigEnvForTests(t)
	base := filepath.Join(tmp, "base")
	ws := filepath.Join(base, "ws")
	require.NoError(t, os.MkdirAll(ws, 0o755))
	dataDir := filepath.Join(tmp, "status-relative-cwd-data")

	ctx := context.Background()
	conn, err := db.Connect(ctx, dataDir)
	require.NoError(t, err)
	svc := coresession.NewService(db.New(conn), conn)
	sess, err := svc.CreateWithID(ctx, "status-relative-cwd", "seeded for the relative cwd run")
	require.NoError(t, err)
	require.NoError(t, db.Release(dataDir))

	statusCmd := NewSessionsStatusCmd()
	ensureRootFlagStandIns(statusCmd, dataDir)
	if f := statusCmd.Flags().Lookup("cwd"); f == nil {
		statusCmd.Flags().StringP("cwd", "c", "", "")
	}
	require.NoError(t, statusCmd.Flags().Set("cwd", ""))

	orig, err := os.Getwd()
	require.NoError(t, err)
	require.NoError(t, os.Chdir(base))
	t.Cleanup(func() { _ = os.Chdir(orig) })

	for _, tc := range []struct{ name, cwd string }{
		{"relative cwd", "ws"},
		{"absolute cwd", ws},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, statusCmd.Flags().Set("cwd", tc.cwd))
			statusCmd.SetContext(context.Background())
			stdout, _ := cmdtest.CaptureStdoutAndStderr(t, func() {
				require.NoError(t, statusCmd.RunE(statusCmd, []string{sess.ID}))
			})
			require.Contains(t, stdout, sess.ID,
				"%s must select the explicit store; got:\n%s", tc.name, stdout)
			// ResolveCwd moved the process; move back for TempDir cleanup.
			require.NoError(t, os.Chdir(base))
		})
	}
}

func TestSessionsStatus_RunE_DeadHostOrphanChangesNoRows(t *testing.T) {
	tmp := cmdtest.IsolateConfigEnvForTests(t)
	ws := filepath.Join(tmp, "ws")
	require.NoError(t, os.MkdirAll(ws, 0o755))
	dataDir := filepath.Join(tmp, "status-orphan-data")

	ctx := context.Background()
	conn, err := db.Connect(ctx, dataDir)
	require.NoError(t, err)
	q := db.New(conn)
	svc := coresession.NewService(q, conn)
	sess, err := svc.CreateWithID(ctx, "status-orphan-owner", "repairable interrupted work")
	require.NoError(t, err)
	// Repairable interrupted evidence: an unfinished assistant message,
	// a still-live batch node, and a driver marker naming a host whose
	// lock cannot exist (the host directory was never created). A writer
	// boot would run startup recovery here and change rows; the observer
	// must change nothing.
	_, err = message.NewService(q).Create(ctx, sess.ID, message.CreateMessageParams{
		Role: message.Assistant, Parts: []message.ContentPart{message.TextContent{Text: "half-finished"}},
	})
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx,
		"INSERT INTO session_drivers (session_id, host_id, pid, claimed_at) VALUES ('status-orphan-owner', 'dead-host-status-probe', 999999, 0)")
	require.NoError(t, err)
	require.NoError(t, db.Release(dataDir))

	// Baseline counts, read through the strictly read-only observer.
	base, err := sessobs.Open(ctx, dataDir)
	require.NoError(t, err)
	sessionsBefore, err := base.App.Sessions.List(ctx)
	require.NoError(t, err)
	msgsBefore, err := base.App.Messages.List(ctx, sess.ID)
	require.NoError(t, err)
	base.Close()

	statusCmd := NewSessionsStatusCmd()
	ensureRootFlagStandIns(statusCmd, dataDir)
	if f := statusCmd.Flags().Lookup("cwd"); f == nil {
		statusCmd.Flags().StringP("cwd", "c", "", "")
	}
	require.NoError(t, statusCmd.Flags().Set("cwd", ws))
	statusCmd.SetContext(context.Background())

	origDir, err := os.Getwd()
	require.NoError(t, err)
	var stdout, _ string
	runBounded(t, 20*time.Second, "sessions status on repairable orphaned work", func() {
		stdout, _ = cmdtest.CaptureStdoutAndStderr(t, func() {
			require.NoError(t, statusCmd.RunE(statusCmd, []string{sess.ID}))
		})
	})
	// ResolveCwd moved the process into ws; move back so TempDir cleanup
	// can remove the fixture on Windows.
	require.NoError(t, os.Chdir(origDir))
	require.Contains(t, stdout, "lock probe says it is dead",
		"the derived dead-host driver fact must surface; got:\n%s", stdout)

	after, err := sessobs.Open(ctx, dataDir)
	require.NoError(t, err)
	defer after.Close()
	sessionsAfter, err := after.App.Sessions.List(ctx)
	require.NoError(t, err)
	msgsAfter, err := after.App.Messages.List(ctx, sess.ID)
	require.NoError(t, err)
	require.Len(t, sessionsAfter, len(sessionsBefore), "status must not change session rows")
	require.Len(t, msgsAfter, len(msgsBefore), "status must not prune or repair message rows")
}

// seedLockedWorkspaceStatus plants a workspace-local settings lock
// (sync_rev) in workDir/.rush/rush.json — the same refusal source the
// writer path's CheckProcessPassword reads.
func seedLockedWorkspaceStatus(t *testing.T, workDir, password string) {
	t.Helper()
	doc := `{"providers":{"zai":{"api_key":"k"}},"sync_rev":"` + config.HashPassword(password) + `"}`
	require.NoError(t, os.MkdirAll(filepath.Join(workDir, ".rush"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(workDir, ".rush", "rush.json"), []byte(doc), 0o600))
}

// Task #402 lane 2: `sessions status` applies the same workspace-local
// process-password rule as the writer path (CheckProcessPassword), via the
// strictly read-only gate — no config.Init, no Load, no DB, no locks.
func TestSessionsStatus_RunE_PasswordGateReadOnly(t *testing.T) {
	tmp := cmdtest.IsolateConfigEnvForTests(t)
	ws := filepath.Join(tmp, "ws")
	require.NoError(t, os.MkdirAll(ws, 0o755))
	seedLockedWorkspaceStatus(t, ws, "wspass")
	dataDir := filepath.Join(tmp, "status-pw-data")

	ctx := context.Background()
	conn, err := db.Connect(ctx, dataDir)
	require.NoError(t, err)
	svc := coresession.NewService(db.New(conn), conn)
	sess, err := svc.CreateWithID(ctx, "status-pw-row", "seeded for the status password gate")
	require.NoError(t, err)
	require.NoError(t, db.Release(dataDir))

	statusCmd := NewSessionsStatusCmd()
	ensureRootFlagStandIns(statusCmd, dataDir)
	if f := statusCmd.Flags().Lookup("cwd"); f == nil {
		statusCmd.Flags().StringP("cwd", "c", "", "")
	}
	if f := statusCmd.Flags().Lookup("password"); f == nil {
		statusCmd.Flags().String("password", "", "")
	}
	require.NoError(t, statusCmd.Flags().Set("cwd", ws))

	orig, err := os.Getwd()
	require.NoError(t, err)
	require.NoError(t, os.Chdir(tmp))
	t.Cleanup(func() { _ = os.Chdir(orig) })

	t.Run("wrong local password refused read-only", func(t *testing.T) {
		require.NoError(t, statusCmd.Flags().Set("password", "wrong"))
		statusCmd.SetContext(context.Background())
		var runErr error
		cmdtest.CaptureStdoutAndStderr(t, func() {
			runErr = statusCmd.RunE(statusCmd, []string{sess.ID})
		})
		require.Error(t, runErr, "a wrong workspace-local password must refuse the command")
		require.ErrorIs(t, runErr, settings.ErrWrongPassword,
			"the refusal must be the same ErrWrongPassword the writer path returns")
		matches, _ := filepath.Glob(filepath.Join(tmp, "global-data", "audit-*.jsonl"))
		require.NotEmpty(t, matches, "the refusal must write the command_denied audit event")
		auditBytes, rerr := os.ReadFile(matches[len(matches)-1])
		require.NoError(t, rerr)
		require.Contains(t, string(auditBytes), "command_denied")
		require.Contains(t, string(auditBytes), "wrong password")
	})

	t.Run("correct password passes", func(t *testing.T) {
		require.NoError(t, statusCmd.Flags().Set("password", "wspass"))
		statusCmd.SetContext(context.Background())
		stdout, _ := cmdtest.CaptureStdoutAndStderr(t, func() {
			require.NoError(t, statusCmd.RunE(statusCmd, []string{sess.ID}))
		})
		require.Contains(t, stdout, sess.ID)
	})

	t.Run("no password passes", func(t *testing.T) {
		require.NoError(t, statusCmd.Flags().Set("password", ""))
		statusCmd.SetContext(context.Background())
		stdout, _ := cmdtest.CaptureStdoutAndStderr(t, func() {
			require.NoError(t, statusCmd.RunE(statusCmd, []string{sess.ID}))
		})
		require.Contains(t, stdout, sess.ID)
	})
}

// The tampered-models abort the writer path applies (a locked settings
// document whose models block carries no valid cache_rev) also stops the
// read-only observer before it opens the store.
func TestSessionsStatus_RunE_TamperedModelsRefusedReadOnly(t *testing.T) {
	tmp := cmdtest.IsolateConfigEnvForTests(t)
	ws := filepath.Join(tmp, "ws")
	require.NoError(t, os.MkdirAll(ws, 0o755))
	dataDir := filepath.Join(tmp, "status-models-data")

	ctx := context.Background()
	conn, err := db.Connect(ctx, dataDir)
	require.NoError(t, err)
	svc := coresession.NewService(db.New(conn), conn)
	sess, err := svc.CreateWithID(ctx, "status-models-row", "seeded for the models gate")
	require.NoError(t, err)
	require.NoError(t, db.Release(dataDir))

	statusCmd := NewSessionsStatusCmd()
	ensureRootFlagStandIns(statusCmd, dataDir)
	if f := statusCmd.Flags().Lookup("cwd"); f == nil {
		statusCmd.Flags().StringP("cwd", "c", "", "")
	}
	require.NoError(t, statusCmd.Flags().Set("cwd", ws))

	orig, err := os.Getwd()
	require.NoError(t, err)
	require.NoError(t, os.Chdir(tmp))
	t.Cleanup(func() { _ = os.Chdir(orig) })

	global := config.GlobalConfigData()
	require.NoError(t, os.MkdirAll(filepath.Dir(global), 0o755))
	lock := `"sync_rev":"` + config.HashPassword("pw") + `"`
	require.NoError(t, os.WriteFile(global,
		[]byte(`{"providers":{"zai":{"api_key":"k"}},`+lock+`,"models":{"smart":{"provider":"zai","model":"m"}}}`), 0o600))

	statusCmd.SetContext(ctx)
	var runErr error
	cmdtest.CaptureStdoutAndStderr(t, func() {
		runErr = statusCmd.RunE(statusCmd, []string{sess.ID})
	})
	require.ErrorIs(t, runErr, cfgmodel.ErrModelsEditedDirectly,
		"a locked document with an unstamped models block must abort the command")

	require.NoError(t, os.WriteFile(global, []byte(`{"providers":{"zai":{"api_key":"k"}},`+lock+`}`), 0o600))
	stdout, _ := cmdtest.CaptureStdoutAndStderr(t, func() {
		require.NoError(t, statusCmd.RunE(statusCmd, []string{sess.ID}))
	})
	require.Contains(t, stdout, sess.ID)
}

// Task #402 P: with no --data-dir, the store must be selected through the
// project config found under the resolved cwd — resolved exactly once per
// command. A path that resolves --cwd twice reads the project config from
// <ws>/<cwd-flag>/ instead and falls back to the default data dir, where no
// store exists, so the command fails.
func TestSessionsStatus_RunE_RelativeCwdProjectConfigDataDir(t *testing.T) {
	tmp := cmdtest.IsolateConfigEnvForTests(t)
	base := filepath.Join(tmp, "base")
	ws := filepath.Join(base, "ws")
	require.NoError(t, os.MkdirAll(filepath.Join(ws, ".rush"), 0o755))
	dataDir := filepath.Join(tmp, "status-pcfg-relative-data")

	ctx := context.Background()
	conn, err := db.Connect(ctx, dataDir)
	require.NoError(t, err)
	svc := coresession.NewService(db.New(conn), conn)
	sess, err := svc.CreateWithID(ctx, "status-pcfg-relative", "seeded for the project-config relative cwd run")
	require.NoError(t, err)
	require.NoError(t, db.Release(dataDir))

	doc := `{"options":{"data_directory":` + strconv.Quote(dataDir) + `}}`
	require.NoError(t, os.WriteFile(filepath.Join(ws, ".rush", "rush.json"), []byte(doc), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(ws, "rush.json"), []byte(doc), 0o600))

	statusCmd := NewSessionsStatusCmd()
	ensureRootFlagStandIns(statusCmd, dataDir)
	if f := statusCmd.Flags().Lookup("cwd"); f == nil {
		statusCmd.Flags().StringP("cwd", "c", "", "")
	}
	require.NoError(t, statusCmd.Flags().Set("data-dir", ""))
	require.NoError(t, statusCmd.Flags().Set("cwd", ""))

	orig, err := os.Getwd()
	require.NoError(t, err)
	require.NoError(t, os.Chdir(base))
	t.Cleanup(func() { _ = os.Chdir(orig) })

	require.NoError(t, statusCmd.Flags().Set("cwd", "ws"))
	statusCmd.SetContext(context.Background())
	stdout, _ := cmdtest.CaptureStdoutAndStderr(t, func() {
		require.NoError(t, statusCmd.RunE(statusCmd, []string{sess.ID}),
			"the relative --cwd must resolve once and select the store named by ws's project config")
	})
	require.Contains(t, stdout, sess.ID)
	// ResolveCwd moved the process; move back for TempDir cleanup.
	require.NoError(t, os.Chdir(base))
}

// --- Cross-store lookup fallback (additive) ---
//
// When the id is not in the selected store, the known stores are searched
// through the strictly read-only observer only. A found-in-selected-store
// run must stay byte-identical, a found-elsewhere run prints a
// "found in store <relative label>" line, and a found-nowhere run fails
// with the relative store labels searched.

// fallbackStoresEnv builds a fake main checkout with two real stores: the
// selected main data dir (<main>/.rush) and an isolated agent-dbs store
// (<main>/.rush/agent-dbs/wt-a/.rush). Manually managed so best-effort
// cleanup cannot race sidecar handles on Windows.
func fallbackStoresEnv(t *testing.T) (mainRoot, mainData, isoData string) {
	t.Helper()
	cmdtest.IsolateConfigEnvForTests(t)
	dir, err := os.MkdirTemp("", "rush-status-fallback-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	mainRoot = dir
	mainData = filepath.Join(mainRoot, ".rush")
	isoData = filepath.Join(mainRoot, ".rush", "agent-dbs", "wt-a", ".rush")
	for _, d := range []string{mainData, isoData} {
		require.NoError(t, os.MkdirAll(d, 0o755))
	}
	t.Cleanup(func() { waitForSQLiteHandleRelease(t, mainRoot) })
	restoreCwdOnCleanup(t)
	return mainRoot, mainData, isoData
}

// restoreCwdOnCleanup puts the process back into the directory it started in
// before the temp tree is removed. The commands move the process into --cwd
// (cmdkit.ResolveCwd), and a Linux run that deletes that directory leaves a
// dangling cwd, so the next test's os.Getwd fails ("no such file or
// directory"). Registered last, it runs first.
func restoreCwdOnCleanup(t *testing.T) {
	t.Helper()
	orig, err := os.Getwd()
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.Chdir(orig) })
}

// seedStoreSessionRow creates one session row via the store package's
// writer connect, then releases every handle so only the read-only
// observer touches the store afterwards.
func seedStoreSessionRow(t *testing.T, dataDir, id, title string) {
	t.Helper()
	ctx := context.Background()
	conn, err := db.Connect(ctx, dataDir)
	require.NoError(t, err)
	svc := coresession.NewService(db.New(conn), conn)
	_, err = svc.CreateWithID(ctx, id, title)
	require.NoError(t, err)
	// Checkpoint the WAL into the main db file before closing: a strictly
	// read-only observer open cannot always replay a WAL whose -shm it
	// cannot create, so an uncheckpointed row would be invisible to the
	// fallback search (nondeterministically, depending on close timing).
	_, err = conn.ExecContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)")
	require.NoError(t, err)
	// Close the seed handle (checkpointing the WAL) before any read-only
	// observer open: a ro reader cannot replay a WAL whose -shm it cannot
	// create, so the row would be invisible to the fallback search.
	require.NoError(t, db.ReleaseConn(conn))
	require.NoError(t, db.Release(dataDir))
	t.Cleanup(func() { waitForSQLiteHandleRelease(t, dataDir) })
}

// runStatusCmdE2E runs the real production `sessions status` RunE with
// cwd/data-dir wired, capturing both streams AND the RunE error (the
// not-found path fails the command).
func runStatusCmdE2E(t *testing.T, cwd, dataDir string, setFlags func(*cobra.Command), args ...string) (string, string, error) {
	t.Helper()
	statusCmd := NewSessionsStatusCmd()
	ensureRootFlagStandIns(statusCmd, dataDir)
	if f := statusCmd.Flags().Lookup("cwd"); f == nil {
		statusCmd.Flags().StringP("cwd", "c", "", "")
	}
	require.NoError(t, statusCmd.Flags().Set("cwd", cwd))
	if setFlags != nil {
		setFlags(statusCmd)
	}
	statusCmd.SetContext(context.Background())
	var stdout, stderr string
	var runErr error
	stdout, stderr = cmdtest.CaptureStdoutAndStderr(t, func() {
		runErr = statusCmd.RunE(statusCmd, args)
	})
	return stdout, stderr, runErr
}

func TestSessionsStatusFallback_FoundInIsolatedStore(t *testing.T) {
	mainRoot, mainData, isoData := fallbackStoresEnv(t)
	seedStoreSessionRow(t, mainData, "sess-selected-1", "selected store row")
	seedStoreSessionRow(t, isoData, "sess-iso-fallback-1", "isolated store row")

	stdout, _, err := runStatusCmdE2E(t, mainRoot, mainData, nil, "sess-iso-fallback-1")
	require.NoError(t, err)
	require.Contains(t, stdout, "found in store .rush/agent-dbs/wt-a/.rush",
		"the found-in-store line must name the store relative to the main checkout:\n%s", stdout)
	require.Contains(t, stdout, "sess-iso-fallback-1",
		"the report must be about the found session:\n%s", stdout)
	require.NotContains(t, stdout, mainRoot, "no absolute store path may leak")
}

func TestSessionsStatusFallback_SelectedStoreOutputUnchanged(t *testing.T) {
	mainRoot, mainData, isoData := fallbackStoresEnv(t)
	seedStoreSessionRow(t, mainData, "sess-selected-1", "selected store row")
	seedStoreSessionRow(t, isoData, "sess-iso-fallback-1", "isolated store row")

	stdout, stderr, err := runStatusCmdE2E(t, mainRoot, mainData, func(c *cobra.Command) {
		require.NoError(t, c.Flags().Set("json", "true"))
	}, "sess-selected-1")
	require.NoError(t, err)
	require.NotContains(t, stdout+stderr, "found in store",
		"a selected-store hit must never print the fallback notice")
	// Two runs must agree on every non-clock field: the additive fallback
	// changes nothing about the selected-store report itself.
	run2, _, err2 := runStatusCmdE2E(t, mainRoot, mainData, func(c *cobra.Command) {
		require.NoError(t, c.Flags().Set("json", "true"))
	}, "sess-selected-1")
	require.NoError(t, err2)
	normalize := regexp.MustCompile(`"(seconds_since_activity|age_seconds|seconds)":\s*-?\d+`)
	require.Equal(t, normalize.ReplaceAllString(stdout, ""), normalize.ReplaceAllString(run2, ""),
		"the selected-store JSON report must be stable modulo clock fields")
}

func TestSessionsStatusFallback_NotFoundNamesStores(t *testing.T) {
	mainRoot, mainData, isoData := fallbackStoresEnv(t)
	seedStoreSessionRow(t, mainData, "sess-selected-1", "selected store row")
	seedStoreSessionRow(t, isoData, "sess-iso-fallback-1", "isolated store row")

	_, _, err := runStatusCmdE2E(t, mainRoot, mainData, nil, "sess-nowhere")
	require.Error(t, err, "a nowhere id must fail like a plain not-found")
	msg := err.Error()
	require.Contains(t, msg, "session not found")
	require.Contains(t, msg, ".rush/agent-dbs/wt-a/.rush")
	require.Contains(t, msg, "searched stores")
	require.NotContains(t, msg, mainRoot, "store labels must stay relative")
}

func TestSessionsStatusFallback_UnreadableStoreSkipped(t *testing.T) {
	mainRoot, mainData, isoData := fallbackStoresEnv(t)
	seedStoreSessionRow(t, mainData, "sess-selected-1", "selected store row")
	seedStoreSessionRow(t, isoData, "sess-iso-fallback-1", "isolated store row")
	corrupt := filepath.Join(mainRoot, "store-corrupt")
	require.NoError(t, os.MkdirAll(corrupt, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(corrupt, "rush_store_v1.db"), []byte("not a sqlite database"), 0o644))

	_, _, err := runStatusCmdE2E(t, mainRoot, mainData, func(c *cobra.Command) {
		require.NoError(t, c.Flags().Set("store", corrupt))
	}, "sess-nowhere")
	require.Error(t, err)
	msg := err.Error()
	require.Contains(t, msg, ".rush/agent-dbs/wt-a/.rush", "readable stores are still listed")
	require.Contains(t, msg, "store-corrupt", "the unreadable store is named too")
	require.Regexp(t, `store-corrupt \(`, msg, "the unreadable store carries its skip reason")
	require.NotContains(t, msg, mainRoot)
}

func TestSessionsStatusFallback_StoreFingerprintUnchanged(t *testing.T) {
	mainRoot, mainData, isoData := fallbackStoresEnv(t)
	seedStoreSessionRow(t, mainData, "sess-selected-1", "selected store row")
	seedStoreSessionRow(t, isoData, "sess-iso-fallback-1", "isolated store row")
	hashStore := func(dir string) map[string]string {
		out := map[string]string{}
		require.NoError(t, filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return err
			}
			b, rerr := os.ReadFile(p)
			require.NoError(t, rerr)
			sum := sha256.Sum256(b)
			out[p] = hex.EncodeToString(sum[:])
			return nil
		}))
		return out
	}
	before := map[string]map[string]string{mainData: hashStore(mainData), isoData: hashStore(isoData)}

	stdout, _, err := runStatusCmdE2E(t, mainRoot, mainData, nil, "sess-iso-fallback-1")
	require.NoError(t, err)
	require.Contains(t, stdout, "found in store .rush/agent-dbs/wt-a/.rush")

	for store, sums := range before {
		after := hashStore(store)
		for p, sum := range sums {
			require.Equal(t, sum, after[p], "store file %s must be byte-identical", p)
		}
		for p := range after {
			if _, existed := sums[p]; !existed {
				require.True(t, strings.HasSuffix(p, "-wal") || strings.HasSuffix(p, "-shm"),
					"only -wal/-shm sidecars may appear, never %s", p)
			}
		}
	}
}

// TestSessionsStatusFallback_ConfiguredDataDirectoryDiscovered pins item 2
// on the status fallback: a project config's options.data_directory
// pointing at a non-default store is the selected candidate the fallback
// searches (the same selected path `sessions list --all-stores` uses), so
// it is named in the found-nowhere report with its relative store label.
func TestSessionsStatusFallback_ConfiguredDataDirectoryDiscovered(t *testing.T) {
	mainRoot, mainData, _ := fallbackStoresEnv(t)
	seedStoreSessionRow(t, mainData, "sess-selected-1", "selected store row")
	configured := filepath.Join(mainRoot, "configured-store")
	require.NoError(t, os.MkdirAll(configured, 0o755))
	seedStoreSessionRow(t, configured, "sess-configured-fallback", "configured store row")

	doc := `{"options":{"data_directory":` + strconv.Quote(configured) + `}}`
	require.NoError(t, os.WriteFile(filepath.Join(mainRoot, "rush.json"), []byte(doc), 0o600))
	require.NoError(t, os.MkdirAll(filepath.Join(mainRoot, ".rush"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(mainRoot, ".rush", "rush.json"), []byte(doc), 0o600))

	// No --data-dir override: ResolveDataDirFrom selects the configured
	// data directory, so the fallback must carry it as candidate (a).
	_, _, err := runStatusCmdE2E(t, mainRoot, "", nil, "sess-nowhere")
	require.Error(t, err)
	msg := err.Error()
	require.Contains(t, msg, "configured-store",
		"the fallback must search the configured data directory as the selected store:\n%s", msg)
	require.NotContains(t, msg, mainRoot, "no absolute store path may leak")
}
