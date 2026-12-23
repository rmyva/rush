// An explicit per-call --effort must travel on the model override of the slot
// it targets: the session row is written before the model slot is persisted,
// so coordinator.RunWithOverrides cannot rely on the row to carry it (#1230).

package app

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

// runFlagDelegation drives the `rush run` loop, which waits for delegated work,
// with a model that delegates once with role. It returns the models the child's
// request and the root's requests (follow-up turns included) named.
func runFlagDelegation(t *testing.T, role string, ov RunOverrides) (string, []string) {
	t.Helper()
	var rootTurns atomic.Int32
	var childModel atomic.Value
	var mu sync.Mutex
	var rootModels []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req struct {
			Model string `json:"model"`
		}
		_ = json.Unmarshal(body, &req)
		system, lastUser, _ := lastTurnParts(body)
		switch {
		case strings.Contains(lastUser, "Generate a concise title"):
			admissionWriteSSE(w, []string{admissionSSEText("title", "flags"), admissionSSEStop("title", "stop")})
		case strings.Contains(system, "an agent for Rush"):
			childModel.Store(req.Model)
			admissionWriteSSE(w, []string{admissionSSEText("child", "child done"), admissionSSEStop("child", "stop")})
		default:
			mu.Lock()
			rootModels = append(rootModels, req.Model)
			mu.Unlock()
			if rootTurns.Add(1) > 1 {
				admissionWriteSSE(w, []string{admissionSSEText("root", "root done"), admissionSSEStop("root", "stop")})
				return
			}
			admissionWriteSSE(w, []string{
				admissionSSEToolCall("delegate", "call-agent", "agent", fmt.Sprintf(`{"prompt":"check","role":%q}`, role)),
				admissionSSEStop("delegate", "tool_calls"),
			})
		}
	}))
	t.Cleanup(srv.Close)
	application := newModelEffortAppAt(t, srv.URL)

	ov.ModelRole, ov.RoleSmart, ov.Origin = config.SelectedModelTypeSmart, true, message.OriginCLI
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	result, err := application.RunNonInteractiveWithResult(ctx, io.Discard, "delegate", ov, true, RunModeJSON, "", false)
	require.NoError(t, err)
	require.NotNil(t, result)

	sess, err := application.Sessions.Get(t.Context(), result.SessionID)
	require.NoError(t, err)
	saved := []string{sess.SmartModelID, sess.FastModelID}
	require.NotContains(t, saved, "smart-b", "a one-off flag must not be saved on the session")
	require.NotContains(t, saved, "fast-b", "a one-off flag must not be saved on the session")

	model, _ := childModel.Load().(string)
	require.NotEmpty(t, model, "the delegation never reached the provider")
	mu.Lock()
	defer mu.Unlock()
	return model, slices.Clone(rootModels)
}

// requireEveryModel checks that each root turn of the run used want.
func requireEveryModel(t *testing.T, want string, models []string) {
	t.Helper()
	require.GreaterOrEqual(t, len(models), 2)
	for _, got := range models {
		require.Equal(t, want, got, "root requests: %v", models)
	}
}

// REVERT CHECK: dropping the WithRunDelegationModels line in
// batchAgentFamily.Start sends the child to fast-default.
func TestExecuteRun_FastModelFlagReachesFastDelegation(t *testing.T) {
	child, root := runFlagDelegation(t, "fast", RunOverrides{FastModel: "openaicompat/fast-b"})
	require.Equal(t, "fast-b", child)
	requireEveryModel(t, "smart-default", root)
}

// REVERT CHECK: dropping the RunModels stamp in invokeBatchWithCallContext
// sends the child to smart-default.
func TestExecuteRun_ModelFlagReachesSmartDelegation(t *testing.T) {
	child, root := runFlagDelegation(t, "smart", RunOverrides{SmartModel: "openaicompat/smart-b"})
	require.Equal(t, "smart-b", child)
	requireEveryModel(t, "smart-b", root)
}

// newModelEffortApp builds a real App over a throwaway data dir with one
// provider offering a default and an alternative model per slot.
func newModelEffortApp(t *testing.T) *App {
	t.Helper()
	return newModelEffortAppAt(t, "http://127.0.0.1:1")
}

// newModelEffortAppAt is newModelEffortApp with a live provider address.
func newModelEffortAppAt(t *testing.T, baseURL string) *App {
	t.Helper()
	isolationTmp := t.TempDir()
	t.Setenv("XDG_DATA_HOME", isolationTmp)
	t.Setenv("RUSH_GLOBAL_DATA", isolationTmp)
	configDir := filepath.Join(isolationTmp, "config")
	require.NoError(t, os.MkdirAll(configDir, 0o755))
	t.Setenv("XDG_CONFIG_HOME", configDir)
	t.Setenv("RUSH_GLOBAL_CONFIG", configDir)
	t.Setenv("RUSH_PROVIDER_CACHE_ONLY", "1")

	dataDir := t.TempDir()
	rushJSON := fmt.Sprintf(`{
  "disable_default_providers": true,
  "providers": {
    "openaicompat": {
      "id": "openaicompat", "type": "openai-compat", "base_url": %q,
      "api_key": "probe", "discover_models": false,
      "models": [
        {"id":"smart-default","context_window":200000,"default_max_tokens":1000,"default_reasoning_effort":"medium"},
        {"id":"fast-default","context_window":200000,"default_max_tokens":1000},
        {"id":"smart-b","context_window":200000,"default_max_tokens":1000,"default_reasoning_effort":"low"},
        {"id":"fast-b","context_window":200000,"default_max_tokens":1000}
      ]
    }
  },
  "models": {
    "smart": {"provider":"openaicompat","model":"smart-default"},
    "fast": {"provider":"openaicompat","model":"fast-default"}
  }
}`, baseURL)
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, "rush.json"), []byte(rushJSON), 0o644))
	store, err := config.Init(dataDir, dataDir, false)
	require.NoError(t, err)
	store.SetSelectedModelRuntime(config.SelectedModelTypeSmart, config.SelectedModel{Provider: "openaicompat", Model: "smart-default"})
	store.SetSelectedModelRuntime(config.SelectedModelTypeFast, config.SelectedModel{Provider: "openaicompat", Model: "fast-default"})
	store.SetupAgents()

	conn, err := db.Connect(t.Context(), dataDir)
	require.NoError(t, err)
	application, err := New(t.Context(), conn, store)
	if err != nil {
		db.ReleaseConn(conn)
	}
	require.NoError(t, err)
	t.Cleanup(application.Shutdown)
	return application
}

// preparedOverrides runs the request-to-config setup of ExecuteRun and
// returns the model overrides the turn will be built from.
func preparedOverrides(t *testing.T, app *App, ov RunOverrides) (smart, fast *agent.ModelOverride) {
	t.Helper()
	_, cancel, setup, err := app.prepareExecuteRun(t.Context(), RunRequest{Prompt: "p", Overrides: ov, HideSpinner: true})
	require.NoError(t, err)
	t.Cleanup(cancel)
	return setup.smartOverride, setup.fastOverride
}

// REVERT CHECK: dropping the effort assignment in prepareExecuteRun leaves the
// override's effort empty -- the turn then runs without the requested effort.
func TestPrepareExecuteRun_ExplicitEffortRidesTheSmartOverride(t *testing.T) {
	app := newModelEffortApp(t)

	smart, fast := preparedOverrides(t, app, RunOverrides{SmartModel: "smart-b", ReasoningEffort: "high", RoleSmart: true})

	require.NotNil(t, smart)
	require.Equal(t, "smart-b", smart.Model)
	require.Equal(t, "high", smart.ReasoningEffort)
	require.Nil(t, fast)
}

func TestPrepareExecuteRun_ExplicitEffortRidesTheFastOverride(t *testing.T) {
	app := newModelEffortApp(t)

	smart, fast := preparedOverrides(t, app, RunOverrides{FastModel: "fast-b", ReasoningEffort: "low", RoleSmart: false})

	require.NotNil(t, fast)
	require.Equal(t, "fast-b", fast.Model)
	require.Equal(t, "low", fast.ReasoningEffort)
	require.Nil(t, smart)
}

// The effort belongs to the targeted slot only, and without --effort nothing is
// invented: #1221's rule (no effort across a model switch unless explicit).
func TestPrepareExecuteRun_EffortIsExplicitAndSlotScoped(t *testing.T) {
	app := newModelEffortApp(t)

	smart, _ := preparedOverrides(t, app, RunOverrides{SmartModel: "smart-b", RoleSmart: true})
	require.NotNil(t, smart)
	require.Empty(t, smart.ReasoningEffort, "no --effort: the override carries none")

	smart, fast := preparedOverrides(t, app, RunOverrides{SmartModel: "smart-b", FastModel: "fast-b", ReasoningEffort: "high", RoleSmart: true})
	require.Equal(t, "high", smart.ReasoningEffort)
	require.Empty(t, fast.ReasoningEffort, "the effort targets the smart slot, not the fast one")
}

// The fast model's own suffix rides the root fast slot, not the smart one.
func TestPrepareExecuteRun_FastSuffixEffortRidesTheFastOverride(t *testing.T) {
	app := newModelEffortApp(t)

	smart, fast := preparedOverrides(t, app, RunOverrides{SmartModel: "smart-b", FastModel: "fast-b", FastReasoningEffort: "high", RoleSmart: true})

	require.Empty(t, smart.ReasoningEffort)
	require.Equal(t, "high", fast.ReasoningEffort)
}
