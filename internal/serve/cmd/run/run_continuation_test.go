package run

import (
	"bytes"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/PHPCraftdream/rush/internal/app/apprun"
	"github.com/PHPCraftdream/rush/internal/config"
	rushlog "github.com/PHPCraftdream/rush/internal/kit/diag/log"
	cmdkit "github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

// captureProvider sets up the same isolated workspace/provider fixture as
// runWithFakeProviderHandlerRole, but returns a run closure that takes
// explicit args so the continuation tests can send an empty prompt.
func captureProvider(t *testing.T, role string) (run func(args []string, sessionID string) (string, error), bodies func() []string, count func() int32, workspace, dataDir string) {
	t.Helper()
	var mu sync.Mutex
	var captured []string
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		captured = append(captured, string(body))
		mu.Unlock()
		http.Error(w, `{"error":{"message":"fake provider"}}`, http.StatusBadRequest)
	}))
	t.Cleanup(server.Close)
	workspace, global, globalConfig := t.TempDir(), t.TempDir(), t.TempDir()
	t.Setenv("RUSH_GLOBAL_DATA", global)
	t.Setenv("RUSH_GLOBAL_CONFIG", globalConfig)
	t.Setenv("RUSH_GLOBAL_DIR", "")
	dataDir = filepath.Join(workspace, ".rush")
	require.NoError(t, os.MkdirAll(dataDir, 0o700))
	fixture := fmt.Sprintf(`{"options":{"disable_default_providers":true},"providers":{"local":{"id":"local","name":"Local","type":"openai-compat","base_url":%q,"api_key":"test-only","discover_models":false,"models":[{"id":"m","name":"M","context_window":200000,"default_max_tokens":128}]}},"models":{"smart":{"provider":"local","model":"m"},"fast":{"provider":"local","model":"m"}}}`, server.URL)
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, "rush.json"), []byte(fixture), 0o600))
	old, err := os.Getwd()
	require.NoError(t, err)
	require.NoError(t, os.Chdir(workspace))
	t.Cleanup(func() { _ = os.Chdir(old) })
	rushlog.Setup("", false)
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	if !cmdkit.LoadOptionsInstalled() {
		cmdkit.UseCommandLoadOptions(func(*cobra.Command) []config.LoadOption { return nil })
		t.Cleanup(func() { cmdkit.UseCommandLoadOptions(nil) })
	}
	run = func(args []string, sessionID string) (string, error) {
		cmd := NewRunCmd()
		cmd.Flags().String("cwd", workspace, "")
		cmd.Flags().String("data-dir", dataDir, "")
		if role == "smart" {
			require.NoError(t, cmd.Flags().Set("stream", "true"))
		} else {
			require.NoError(t, cmd.Flags().Set("json", "true"))
		}
		if sessionID != "" {
			require.NoError(t, cmd.Flags().Set("session", sessionID))
		}
		require.NoError(t, cmd.Flags().Set("role", role))
		require.NoError(t, cmd.Flags().Set("agents", "agent-allow"))
		var stdout bytes.Buffer
		cmd.SetOut(&stdout)
		cmd.SetErr(&bytes.Buffer{})
		cmd.SetContext(t.Context())
		runErr := cmd.RunE(cmd, args)
		return stdout.String(), runErr
	}
	bodies = func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), captured...)
	}
	count = func() int32 { return requests.Load() }
	return run, bodies, count, workspace, dataDir
}

func TestRunContinuationExistingSessionWithoutPrompt(t *testing.T) {
	run, bodies, count, _, _ := captureProvider(t, "fast")

	// Control run: seed the session with a real prompt.
	_, firstErr := run([]string{"seed the session"}, "seed-516")
	require.GreaterOrEqual(t, count(), int32(1), "control run must reach the provider")
	firstBodies := bodies()
	require.NotEmpty(t, firstBodies)
	require.NotContains(t, strings.Join(firstBodies, "\n"), apprun.ContinueUnfinishedPrompt,
		"the seeded prompt must not carry the continuation text")
	_ = firstErr

	before := count()
	// Continuation run: same session, no args, no stdin.
	_, contErr := run(nil, "seed-516")
	_ = contErr // provider 400 is fine; the point is the request payload.
	require.Greater(t, count(), before, "continuation run must reach the provider")
	last := bodies()[len(bodies())-1]
	require.Contains(t, last, apprun.ContinueUnfinishedPrompt,
		"the no-prompt run must send the built-in continuation text verbatim")
}

func TestRunContinuationUnknownSessionWithoutPromptStillErrors(t *testing.T) {
	run, _, count, _, _ := captureProvider(t, "fast")
	_, err := run(nil, "no-such-session-516")
	require.Error(t, err)
	require.Contains(t, err.Error(), "no prompt provided")
	require.Equal(t, int32(0), count(), "an unknown session id with no prompt must not reach the provider")
}

func TestRunContinuationHelpDocumentsConstant(t *testing.T) {
	long := NewRunCmd().Long
	require.Contains(t, long, apprun.ContinueUnfinishedPrompt,
		"--help must document the continuation constant verbatim")
	flag := NewRunCmd().Flags().Lookup("wait-quota-reset")
	require.NotNil(t, flag, "--wait-quota-reset must be registered")
	require.Equal(t, "false", flag.DefValue)
}
