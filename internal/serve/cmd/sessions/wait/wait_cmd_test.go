// Command-level tests for `rush wait`: real temp git repo + real migrated
// store, envelopes written by hand, locks written via cmdtest. These tests
// chdir (ResolveCwd) and are therefore NOT parallel; the cwd restore is
// registered after TempDir creation so it runs before temp removal.
package wait

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdtest"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

// newGitRepo creates a real temp git repository with one commit.
func newGitRepo(t *testing.T) string {
	t.Helper()
	repo := t.TempDir()
	run := func(args ...string) {
		cmd := platform.Command(context.Background(), "git", args...)
		cmd.Dir = repo
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "git %v failed: %s", args, out)
	}
	run("init")
	run("config", "core.autocrlf", "false")
	run("config", "user.email", "test@example.com")
	run("config", "user.name", "test")
	require.NoError(t, os.WriteFile(filepath.Join(repo, "README.md"), []byte("test repo\n"), 0o644))
	run("add", "-A")
	run("commit", "-m", "init")
	return repo
}

// newStoreWithSession creates a migrated store in dataDir (or a fresh temp
// dir when empty) holding one session, optionally with a recorded
// ended_reason, and releases the writer connection before returning.
func newStoreWithSession(t *testing.T, id, endedReason string) string {
	t.Helper()
	return newStoreWithSessions(t, map[string]string{id: endedReason})
}

// newStoreWithSessions creates a migrated store in a fresh temp dir holding
// one session per spec (id -> ended_reason, "" for none), and releases the
// writer connection before returning.
func newStoreWithSessions(t *testing.T, specs map[string]string) string {
	t.Helper()
	ctx := context.Background()
	dataDir := t.TempDir()
	conn, err := db.Connect(ctx, dataDir)
	require.NoError(t, err)
	svc := coresession.NewService(db.New(conn), conn)
	for id, endedReason := range specs {
		_, err = svc.CreateWithID(ctx, id, "title")
		require.NoError(t, err)
		if endedReason != "" {
			require.NoError(t, svc.SetEndedReason(ctx, id, endedReason))
		}
	}
	require.NoError(t, db.Release(dataDir))
	return dataDir
}

// newWaitTestCmd builds a fresh wait command with the stand-in persistent
// flags the real root command would provide, plus captured buffers.
func newWaitTestCmd(t *testing.T, repo, dataDir string) *waitTestCmd {
	t.Helper()
	cmd := NewWaitCmd()
	if cmd.Flags().Lookup("cwd") == nil {
		cmd.Flags().StringP("cwd", "c", "", "")
	}
	if cmd.Flags().Lookup("data-dir") == nil {
		cmd.Flags().String("data-dir", "", "")
	}
	if cmd.Flags().Lookup("password") == nil {
		cmd.Flags().String("password", "", "")
	}
	require.NoError(t, cmd.Flags().Set("cwd", repo))
	require.NoError(t, cmd.Flags().Set("data-dir", dataDir))
	out := &strings.Builder{}
	errOut := &strings.Builder{}
	cmd.SetContext(context.Background())
	cmd.SetOut(out)
	cmd.SetErr(errOut)
	return &waitTestCmd{Cmd: cmd, Out: out, Err: errOut}
}

type waitTestCmd struct {
	Cmd *cobra.Command
	Out *strings.Builder
	Err *strings.Builder
}

// registerCwdRestore restores the process working directory when the test
// ends. Call it AFTER the TempDir fixtures so it runs before temp removal.
func registerCwdRestore(t *testing.T) {
	t.Helper()
	orig, err := os.Getwd()
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = os.Chdir(orig)
	})
}

// writeEnvelopeFile writes a stored run envelope under <repo>/.rush/stdin.
func writeEnvelopeFile(t *testing.T, repo, id, body string) {
	t.Helper()
	dir := filepath.Join(repo, ".rush", "stdin")
	require.NoError(t, os.MkdirAll(dir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, id+".out"), []byte(body), 0o644))
}

// snapshotTree hashes every file under each root by path+content.
func snapshotTree(t *testing.T, roots ...string) map[string]string {
	t.Helper()
	snap := map[string]string{}
	for _, root := range roots {
		require.NoError(t, filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			// SQLite WAL sidecars created by the shared read-only observer open
			// (not by `rush wait`, which writes nothing); the store file and every
			// git file are still hashed.
			if strings.HasSuffix(path, "-shm") || strings.HasSuffix(path, "-wal") {
				return nil
			}
			if d.IsDir() {
				return nil
			}
			body, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(body)
			snap[path] = hex.EncodeToString(sum[:])
			return nil
		}))
	}
	return snap
}

func TestWaitCmd_FinishedSessionTextAndJSON(t *testing.T) {
	repo := newGitRepo(t)
	dataDir := newStoreWithSession(t, "lane-a", "end_turn")
	registerCwdRestore(t)
	writeEnvelopeFile(t, repo, "lane-a",
		`{"session_id":"lane-a","exit_reason":"end_turn","final_text":"lane a done","usage":{"delta_tokens":10,"delta_cost_usd":0.01},"duration_ms":1200}`)

	// Text mode.
	tc := newWaitTestCmd(t, repo, dataDir)
	require.NoError(t, tc.Cmd.RunE(tc.Cmd, []string{"lane-a"}))
	require.Contains(t, tc.Out.String(), "session: lane-a")
	require.Contains(t, tc.Out.String(), "lane a done")
	require.Contains(t, tc.Out.String(), "exit reason: end_turn")

	// JSON mode.
	jc := newWaitTestCmd(t, repo, dataDir)
	require.NoError(t, jc.Cmd.Flags().Set("json", "true"))
	require.NoError(t, jc.Cmd.RunE(jc.Cmd, []string{"lane-a"}))
	var parsed []struct {
		SessionID  string         `json:"session_id"`
		State      string         `json:"state"`
		ExitReason string         `json:"exit_reason"`
		Envelope   map[string]any `json:"envelope"`
	}
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(jc.Out.String())), &parsed))
	require.Len(t, parsed, 1)
	require.Equal(t, "lane-a", parsed[0].SessionID)
	require.Equal(t, "done", parsed[0].State)
	require.Equal(t, "end_turn", parsed[0].ExitReason)
	require.Equal(t, "lane a done", parsed[0].Envelope["final_text"])
}

func TestWaitCmd_AnyReturnsAsSoonAsOneDone(t *testing.T) {
	repo := newGitRepo(t)
	dataDir := newStoreWithSessions(t, map[string]string{
		"lane-done": "end_turn",
		"lane-live": "",
	})
	registerCwdRestore(t)
	writeEnvelopeFile(t, repo, "lane-done",
		`{"session_id":"lane-done","exit_reason":"end_turn","final_text":"done text"}`)
	// The live session's lock is held by THIS process: provably live.
	require.NotNil(t, cmdtest.WriteLockFileAt(t, dataDir, "lane-live", os.Getpid()))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tc := newWaitTestCmd(t, repo, dataDir)
	tc.Cmd.SetContext(ctx)
	require.NoError(t, tc.Cmd.Flags().Set("any", "true"))
	require.NoError(t, tc.Cmd.Flags().Set("json", "true"))
	require.NoError(t, tc.Cmd.RunE(tc.Cmd, []string{"lane-live", "lane-done"}))

	var parsed []struct {
		SessionID string `json:"session_id"`
		State     string `json:"state"`
	}
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(tc.Out.String())), &parsed))
	require.Len(t, parsed, 1)
	require.Equal(t, "lane-done", parsed[0].SessionID)
	require.Equal(t, "done", parsed[0].State)
}

func TestWaitCmd_TimeoutExitCode124(t *testing.T) {
	repo := newGitRepo(t)
	dataDir := newStoreWithSession(t, "lane-live", "")
	registerCwdRestore(t)
	// A lock held by THIS process: provably live, so the wait must time out.
	require.NotNil(t, cmdtest.WriteLockFileAt(t, dataDir, "lane-live", os.Getpid()))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tc := newWaitTestCmd(t, repo, dataDir)
	tc.Cmd.SetContext(ctx)
	require.NoError(t, tc.Cmd.Flags().Set("json", "true"))
	require.NoError(t, tc.Cmd.Flags().Set("timeout", "60ms"))
	err := tc.Cmd.RunE(tc.Cmd, []string{"lane-live"})
	require.Error(t, err)
	var ec interface{ ExitCode() int }
	require.True(t, errors.As(err, &ec), "timeout error must implement ExitCode()")
	require.Equal(t, 124, ec.ExitCode())
	require.Contains(t, err.Error(), "lane-live")
	require.Equal(t, "[]", strings.TrimSpace(tc.Out.String()))
}

func TestWaitCmd_ReconstructFallback(t *testing.T) {
	repo := newGitRepo(t)
	dataDir := newStoreWithSession(t, "lane-rec", "end_turn")
	registerCwdRestore(t)

	// Text mode: no envelope, so the reconstruct fallback renders it.
	tc := newWaitTestCmd(t, repo, dataDir)
	require.NoError(t, tc.Cmd.RunE(tc.Cmd, []string{"lane-rec"}))
	require.Contains(t, tc.Out.String(), "reconstructed: true")
	require.Contains(t, tc.Out.String(), "exit reason: unknown (driver gone)")

	// JSON mode: the reconstructed envelope is a JSON object.
	jc := newWaitTestCmd(t, repo, dataDir)
	require.NoError(t, jc.Cmd.Flags().Set("json", "true"))
	require.NoError(t, jc.Cmd.RunE(jc.Cmd, []string{"lane-rec"}))
	var parsed []struct {
		SessionID  string         `json:"session_id"`
		State      string         `json:"state"`
		ExitReason string         `json:"exit_reason"`
		Envelope   map[string]any `json:"envelope"`
	}
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(jc.Out.String())), &parsed))
	require.Len(t, parsed, 1)
	require.Equal(t, true, parsed[0].Envelope["reconstructed"])
	require.Equal(t, "unknown", parsed[0].ExitReason)
}

func TestWaitCmd_UnknownSessionRefusalChangesNothing(t *testing.T) {
	repo := newGitRepo(t)
	dataDir := newStoreWithSession(t, "lane-a", "end_turn")
	registerCwdRestore(t)

	head := func(args ...string) string {
		cmd := platform.Command(context.Background(), "git", args...)
		cmd.Dir = repo
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "git %v failed: %s", args, out)
		return strings.TrimSpace(string(out))
	}
	before := snapshotTree(t, repo, dataDir)
	headBefore, branchBefore := head("rev-parse", "HEAD"), head("rev-parse", "--symbolic-full-name", "HEAD")

	tc := newWaitTestCmd(t, repo, dataDir)
	err := tc.Cmd.RunE(tc.Cmd, []string{"missing-id"})
	require.Error(t, err)
	require.Contains(t, err.Error(), "session not found: missing-id")
	require.Contains(t, err.Error(), "searched stores:")
	var ec interface{ ExitCode() int }
	require.False(t, errors.As(err, &ec), "refusal must be a plain error (exit 1)")

	after := snapshotTree(t, repo, dataDir)
	require.Equal(t, before, after)
	require.Equal(t, headBefore, head("rev-parse", "HEAD"))
	require.Equal(t, branchBefore, head("rev-parse", "--symbolic-full-name", "HEAD"))
	statusCmd := platform.Command(context.Background(), "git", "status", "--porcelain=v1")
	statusCmd.Dir = repo
	statusOut, err := statusCmd.CombinedOutput()
	require.NoError(t, err)
	require.Empty(t, strings.TrimSpace(string(statusOut)))
}

func TestWaitCmd_CrossStoreHit(t *testing.T) {
	repo := newGitRepo(t)
	registerCwdRestore(t)
	writeEnvelopeFile(t, repo, "lane-b",
		`{"session_id":"lane-b","exit_reason":"end_turn","final_text":"cross store done"}`)

	store1 := newStoreWithSessions(t, map[string]string{"other-lane": "end_turn"})
	store2 := newStoreWithSessions(t, map[string]string{"lane-b": "end_turn"})

	tc := newWaitTestCmd(t, repo, store1)
	require.NoError(t, tc.Cmd.Flags().Set("store", store2))
	require.NoError(t, tc.Cmd.RunE(tc.Cmd, []string{"lane-b"}))
	require.Contains(t, tc.Out.String(), "session: lane-b")
	require.Contains(t, tc.Out.String(), "cross store done")
	require.Contains(t, tc.Err.String(), "found in store")
}

func TestWaitCmd_FlagRefusalsChangeNothing(t *testing.T) {
	repo := newGitRepo(t)
	dataDir := newStoreWithSession(t, "lane-a", "end_turn")
	registerCwdRestore(t)

	before := snapshotTree(t, repo, dataDir)

	// (a) --any together with --all is refused by RunE itself.
	both := newWaitTestCmd(t, repo, dataDir)
	require.NoError(t, both.Cmd.Flags().Set("any", "true"))
	require.NoError(t, both.Cmd.Flags().Set("all", "true"))
	require.Error(t, both.Cmd.RunE(both.Cmd, []string{"lane-a"}))

	// (b) a negative --timeout is refused before any waiting starts.
	neg := newWaitTestCmd(t, repo, dataDir)
	require.NoError(t, neg.Cmd.Flags().Set("timeout", "-5"))
	err := neg.Cmd.RunE(neg.Cmd, []string{"lane-a"})
	require.Error(t, err)
	require.Contains(t, err.Error(), "--timeout")

	// (c) no args is a refusal.
	empty := newWaitTestCmd(t, repo, dataDir)
	require.Error(t, empty.Cmd.RunE(empty.Cmd, nil))

	after := snapshotTree(t, repo, dataDir)
	require.Equal(t, before, after)
}

func TestWaitCmd_FlagsAndHelp(t *testing.T) {
	t.Parallel()
	cmd := NewWaitCmd()
	require.NotNil(t, cmd.Args)

	f := cmd.Flags()
	anyFlag := f.Lookup("any")
	require.NotNil(t, anyFlag)
	require.Equal(t, "bool", anyFlag.Value.Type())
	require.Equal(t, "false", anyFlag.DefValue)
	allFlag := f.Lookup("all")
	require.NotNil(t, allFlag)
	require.Equal(t, "bool", allFlag.Value.Type())
	require.Equal(t, "false", allFlag.DefValue)
	timeoutFlag := f.Lookup("timeout")
	require.NotNil(t, timeoutFlag)
	require.Equal(t, "string", timeoutFlag.Value.Type())
	require.Equal(t, "0", timeoutFlag.DefValue)
	jsonFlag := f.Lookup("json")
	require.NotNil(t, jsonFlag)
	require.Equal(t, "bool", jsonFlag.Value.Type())
	require.Equal(t, "false", jsonFlag.DefValue)
	storeFlag := f.Lookup("store")
	require.NotNil(t, storeFlag)
	require.Equal(t, "stringSlice", storeFlag.Value.Type())

	long := cmd.Long
	for _, want := range []string{
		"--any", "--all", "--timeout", "--json", "--store",
		"124", "0", "1", "array", "NDJSON",
		"read-only", "rush result", "--reconstruct",
	} {
		require.Contains(t, long, want, "Long help must document %s", want)
	}
	require.GreaterOrEqual(t, strings.Count(cmd.Example, "rush wait"), 3, "at least three examples")
}
