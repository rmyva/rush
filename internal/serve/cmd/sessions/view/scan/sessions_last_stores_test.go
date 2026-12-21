package sessscan

// Cross-store lookup fallback tests for `sessions last <id>`: when the id
// is not in the selected store, the known stores are searched strictly
// read-only and the messages are read from the store that holds it, after
// a "found in store <relative label>" line. Reuses the three-store fixture
// helpers from sessions_list_stores_test.go.

import (
	"context"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdtest"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

// runLastCmdE2E runs the real production `sessions last` RunE with
// cwd/data-dir wired, capturing both streams AND the RunE error.
func runLastCmdE2E(t *testing.T, cwd, dataDir string, setFlags func(*cobra.Command), args ...string) (string, string, error) {
	t.Helper()
	lastCmd := NewSessionsLastCmd()
	for _, f := range []struct{ name, typ string }{
		{"data-dir", "string"}, {"cwd", "string"}, {"debug", "bool"},
	} {
		if lastCmd.Flags().Lookup(f.name) == nil {
			lastCmd.Flags().String(f.name, "", "")
		}
	}
	require.NoError(t, lastCmd.Flags().Set("cwd", cwd))
	require.NoError(t, lastCmd.Flags().Set("data-dir", dataDir))
	if setFlags != nil {
		setFlags(lastCmd)
	}
	lastCmd.SetContext(context.Background())
	var runErr error
	stdout, stderr := cmdtest.CaptureStdoutAndStderr(t, func() {
		runErr = lastCmd.RunE(lastCmd, args)
	})
	return stdout, stderr, runErr
}

func TestSessionsLastFallback_FoundInIsolatedStore(t *testing.T) {
	mainRoot, mainData, isoData, _ := crossStoreEnv(t)
	nowTs := time.Now().Unix()
	seedStoreSession(t, mainData, "sess-selected-1", "selected store row", nowTs-60, "")
	seedStoreSession(t, isoData, "sess-iso-last-1", "isolated store row", nowTs-120, "")

	stdout, stderr, err := runLastCmdE2E(t, mainRoot, mainData, nil, "sess-iso-last-1")
	require.NoError(t, err)
	require.Contains(t, stdout, "found in store .rush/agent-dbs/wt-a/.rush",
		"the found-in-store line must name the store relative to the main checkout:\n%s%s", stdout, stderr)
	require.NotContains(t, stdout+stderr, mainRoot, "no absolute store path may leak")
}

func TestSessionsLastFallback_NotFoundNamesStores(t *testing.T) {
	mainRoot, mainData, isoData, _ := crossStoreEnv(t)
	nowTs := time.Now().Unix()
	seedStoreSession(t, mainData, "sess-selected-1", "selected store row", nowTs-60, "")
	seedStoreSession(t, isoData, "sess-iso-last-1", "isolated store row", nowTs-120, "")

	_, _, err := runLastCmdE2E(t, mainRoot, mainData, nil, "sess-nowhere")
	require.Error(t, err, "a nowhere id must fail like a plain not-found")
	msg := err.Error()
	require.Contains(t, msg, "session not found")
	require.Contains(t, msg, ".rush/agent-dbs/wt-a/.rush")
	require.Contains(t, msg, "searched stores")
	require.NotContains(t, msg, mainRoot, "store labels must stay relative")
}
