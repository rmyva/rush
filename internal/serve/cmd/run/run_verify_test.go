package run

// Fork patch (verify): end-to-end tests for `rush run --verify` through the
// real RunE against the same local fake openai-compat provider the stop
// tests use (runStopFixtureWithFlags). Each scenario drives real processes
// through the real verify path (verifyCloseStep -> RunVerifyRound -> the
// mvdan shell layer) and asserts the `--json` envelope (which the app binds
// to the process's real stdout, captured into fixture.output).

import (
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

// verifyEnvelopeRound mirrors review.VerifyRound on the wire.
type verifyEnvelopeRound struct {
	Round      int    `json:"round"`
	RC         int    `json:"rc"`
	Tail       string `json:"tail"`
	DurationMS int64  `json:"duration_ms"`
}

// verifyEnvelope is the subset of the run envelope these tests assert on.
type verifyEnvelope struct {
	SessionID  string                `json:"session_id"`
	ExitReason string                `json:"exit_reason"`
	FinalText  string                `json:"final_text"`
	Error      string                `json:"error"`
	Verify     []verifyEnvelopeRound `json:"verify"`
}

// parseVerifyEnvelope decodes the process-stdout envelope line.
func parseVerifyEnvelope(t *testing.T, output string) verifyEnvelope {
	t.Helper()
	var env verifyEnvelope
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(output)), &env), "stdout: %q", output)
	return env
}

// recordingServeModel wraps a per-model-request handler, recording every
// model request body (the raw JSON the agent sent) for later assertions.
func recordingServeModel(t *testing.T, serve func(requestNo int32, dataDir string, w http.ResponseWriter, r *http.Request, body []byte)) (func(requestNo int32, dataDir string, w http.ResponseWriter, r *http.Request, body []byte), func() []string) {
	t.Helper()
	var mu sync.Mutex
	var bodies []string
	wrapped := func(requestNo int32, dataDir string, w http.ResponseWriter, r *http.Request, body []byte) {
		mu.Lock()
		bodies = append(bodies, string(body))
		mu.Unlock()
		serve(requestNo, dataDir, w, r, body)
	}
	return wrapped, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), bodies...)
	}
}

// answerHandler is the plain completing fake agent: one streamed text turn.
func answerHandler(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/event-stream")
	_, _ = io.WriteString(w, sseChatChunk("c1", "answer")+sseFinishChunk("c1", "stop"))
}

// isolateVerifyE2E points the machinelock directory at a test-local temp
// dir (the same isolation the machinelock package's own tests use) and hands
// back a UNIQUE lock name for --verify-lock, so no e2e run ever contends for
// the machine's real default "verify" lock or another test's lock. Must not
// be used with t.Parallel (t.Setenv).
func isolateVerifyE2E(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	t.Setenv("TMP", dir)
	t.Setenv("TEMP", dir)
	name := fmt.Sprintf("run-verify-e2e-%s-%d-%d", t.Name(), time.Now().UnixNano(), rand.Int63())
	return strings.ReplaceAll(name, "/", "-")
}

func TestRunVerifyPassesFirstRound(t *testing.T) {
	serve, bodies := recordingServeModel(t, func(_ int32, _ string, w http.ResponseWriter, _ *http.Request, _ []byte) {
		answerHandler(w)
	})
	lock := isolateVerifyE2E(t)
	fx := runStopFixtureWithFlags(t, "", func(cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("verify", "exit 0"))
		require.NoError(t, cmd.Flags().Set("verify-lock", lock))
	}, serve)
	require.NoError(t, fx.err, "a passing verify round must not fail the run: %v", fx.err)
	env := parseVerifyEnvelope(t, fx.output)
	require.Equal(t, "end_turn", env.ExitReason)
	require.Len(t, env.Verify, 1)
	require.Equal(t, 1, env.Verify[0].Round)
	require.Equal(t, 0, env.Verify[0].RC)
	require.GreaterOrEqual(t, env.Verify[0].DurationMS, int64(0))
	require.Empty(t, env.Error)
	// Exactly one agent turn: the fix prompt was never needed.
	require.Len(t, bodies(), 1)
}

func TestRunVerifyFixTurnRecoversAfterOneFailure(t *testing.T) {
	// The verify command fails (exit 7) while the marker exists; the fake
	// agent's fix turn arrives (request 2, prompted with the fix text), the
	// handler "fixes" the workspace by removing the marker, and the second
	// verify round passes.
	serve, bodies := recordingServeModel(t, func(_ int32, dataDir string, w http.ResponseWriter, _ *http.Request, body []byte) {
		workspace := filepath.Dir(dataDir)
		marker := filepath.Join(workspace, "fail-marker")
		// Gate on the fix prompt itself, not the request number: the fake
		// provider also receives supervision/title traffic with tools, so
		// the ordinal of the agent's fix turn is not stable.
		if !strings.Contains(string(body), "verification command for this run failed") {
			// The agent's own turn: plant the failure (idempotent — a provider
			// retry may replay this turn after the fix already landed... the
			// plant only happens on non-fix turns, and only the first one
			// precedes the fix; recreating on a retry is harmless because a
			// retry means the fix never ran).
			if err := os.WriteFile(marker, []byte("fail\n"), 0o644); err != nil {
				t.Errorf("plant fail-marker: %v", err)
			}
			answerHandler(w)
			return
		}
		// The fix turn's prompt must name the command, the round, the exit
		// code and carry the failing tail.
		fixPrompt := string(body)
		require.Contains(t, fixPrompt, "fail-marker", "fix prompt must contain the command")
		require.Contains(t, fixPrompt, "round 1", "fix prompt must contain the round")
		require.Contains(t, fixPrompt, "exit code 7", "fix prompt must contain the exit code")
		// Simulated fix: remove the marker (idempotent — a provider retry may
		// replay this turn after the fix already landed).
		if err := os.Remove(marker); err != nil && !os.IsNotExist(err) {
			t.Errorf("simulated fix: remove the marker: %v", err)
		}
		answerHandler(w)
	})
	lock := isolateVerifyE2E(t)
	fx := runStopFixtureWithFlags(t, "", func(cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("verify", "if [ -f fail-marker ]; then exit 7; fi"))
		require.NoError(t, cmd.Flags().Set("verify-lock", lock))
	}, serve)
	require.NoError(t, fx.err, "the recovered run must exit cleanly: %v", fx.err)
	env := parseVerifyEnvelope(t, fx.output)
	require.Equal(t, "end_turn", env.ExitReason)
	require.Len(t, env.Verify, 2)
	require.Equal(t, 7, env.Verify[0].RC)
	require.Equal(t, 0, env.Verify[1].RC)
	// Exactly two agent turns: the original + one fix turn.
	require.Len(t, bodies(), 2)
}

func TestRunVerifyExhaustsFixRounds(t *testing.T) {
	serve, bodies := recordingServeModel(t, func(_ int32, _ string, w http.ResponseWriter, _ *http.Request, _ []byte) {
		answerHandler(w)
	})
	lock := isolateVerifyE2E(t)
	fx := runStopFixtureWithFlags(t, "", func(cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("verify", "exit 3"))
		require.NoError(t, cmd.Flags().Set("verify-lock", lock))
	}, serve)
	require.Error(t, fx.err, "an exhausted verify budget must fail the run")
	env := parseVerifyEnvelope(t, fx.output)
	require.Equal(t, "verify_failed", env.ExitReason)
	require.Contains(t, env.Error, "verify command failed")
	// Default budget 3: initial round + 3 fix rounds = 4 entries.
	require.Len(t, env.Verify, 4)
	for i, round := range env.Verify {
		require.Equal(t, i+1, round.Round)
		require.Equal(t, 3, round.RC)
	}
	require.Len(t, bodies(), 4, "each failing round except the last gets a fix turn")
}

func TestRunVerifyZeroRoundsVerifiesOnce(t *testing.T) {
	serve, bodies := recordingServeModel(t, func(_ int32, _ string, w http.ResponseWriter, _ *http.Request, _ []byte) {
		answerHandler(w)
	})
	fx := runStopFixtureWithFlags(t, "", func(cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("verify", "exit 3"))
		require.NoError(t, cmd.Flags().Set("verify-rounds", "0"))
		require.NoError(t, cmd.Flags().Set("verify-lock", isolateVerifyE2E(t)))
	}, serve)
	require.Error(t, fx.err)
	env := parseVerifyEnvelope(t, fx.output)
	require.Equal(t, "verify_failed", env.ExitReason)
	require.Len(t, env.Verify, 1)
	require.Equal(t, 1, env.Verify[0].Round)
	require.Equal(t, 3, env.Verify[0].RC)
	// No fix turn: the fake agent sees exactly one turn.
	require.Len(t, bodies(), 1)
}

func TestRunVerifyEnvReachesCommandNotAgent(t *testing.T) {
	serve, bodies := recordingServeModel(t, func(_ int32, _ string, w http.ResponseWriter, _ *http.Request, _ []byte) {
		answerHandler(w)
	})
	fx := runStopFixtureWithFlags(t, "", func(cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("verify", `echo "$WV_PROBE"`))
		require.NoError(t, cmd.Flags().Set("verify-rounds", "0"))
		require.NoError(t, cmd.Flags().Set("verify-env", "WV_PROBE=probe-value-xyz"))
		require.NoError(t, cmd.Flags().Set("verify-lock", isolateVerifyE2E(t)))
	}, serve)
	require.NoError(t, fx.err)
	env := parseVerifyEnvelope(t, fx.output)
	require.Len(t, env.Verify, 1)
	require.Equal(t, 0, env.Verify[0].RC)
	require.Contains(t, env.Verify[0].Tail, "probe-value-xyz", "--verify-env must reach the verify command")
	// The agent never sees the verify env or its value.
	for i, body := range bodies() {
		require.NotContains(t, body, "WV_PROBE", "agent request %d must not contain the verify env name", i+1)
		require.NotContains(t, body, "probe-value-xyz", "agent request %d must not contain the verify env value", i+1)
	}
}

func TestRunVerifyAbsentWithoutFlag(t *testing.T) {
	serve, _ := recordingServeModel(t, func(_ int32, _ string, w http.ResponseWriter, _ *http.Request, _ []byte) {
		answerHandler(w)
	})
	fx := runStopFixtureWithFlags(t, "", nil, serve)
	require.NoError(t, fx.err)
	env := parseVerifyEnvelope(t, fx.output)
	require.Equal(t, "end_turn", env.ExitReason)
	require.Empty(t, env.Verify)
	// Pre-feature envelope shape: no verify key anywhere, and today's fixed
	// fields are still present in their canonical form.
	require.NotContains(t, fx.output, `"verify"`, "the envelope must be byte-identical to a pre-feature run")
	require.Contains(t, fx.output, `"exit_reason":"end_turn"`)
	require.Contains(t, fx.output, `"final_text":"answer"`)
	require.Contains(t, fx.output, `"usage"`)
}

func TestRunVerifyTimeoutKillsCommand(t *testing.T) {
	serve, _ := recordingServeModel(t, func(_ int32, _ string, w http.ResponseWriter, _ *http.Request, _ []byte) {
		answerHandler(w)
	})
	lock := isolateVerifyE2E(t)
	fx := runStopFixtureWithFlags(t, "", func(cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("verify", "sleep 60"))
		require.NoError(t, cmd.Flags().Set("verify-rounds", "0"))
		require.NoError(t, cmd.Flags().Set("verify-timeout", "300ms"))
		require.NoError(t, cmd.Flags().Set("verify-lock", lock))
	}, serve)
	require.Error(t, fx.err)
	env := parseVerifyEnvelope(t, fx.output)
	require.Equal(t, "verify_failed", env.ExitReason)
	require.Len(t, env.Verify, 1)
	require.Equal(t, -1, env.Verify[0].RC)
	require.Contains(t, env.Verify[0].Tail, "timed out")
	// The process tree was killed: the round ended at the deadline instead
	// of running the full 60s sleep. A leaked (unkilled) sleep would push
	// DurationMS to ~60000; the kill lands within 15s of the 300ms deadline.
	require.Less(t, env.Verify[0].DurationMS, int64(15_000))
}

func TestRunVerifySkippedOnErroredTurn(t *testing.T) {
	serve, bodies := recordingServeModel(t, func(_ int32, _ string, w http.ResponseWriter, _ *http.Request, _ []byte) {
		http.Error(w, `{"error":{"message":"fake provider"}}`, http.StatusBadRequest)
	})
	lock := isolateVerifyE2E(t)
	fx := runStopFixtureWithFlags(t, "", func(cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("verify", "exit 0"))
		require.NoError(t, cmd.Flags().Set("verify-lock", lock))
	}, serve)
	require.Error(t, fx.err, "the errored turn must fail the run")
	env := parseVerifyEnvelope(t, fx.output)
	require.Equal(t, "error", env.ExitReason)
	require.Contains(t, env.Error, "fake provider")
	// Clean-end gating: an errored turn never verifies.
	require.Empty(t, env.Verify)
	require.NotContains(t, fx.output, `"verify"`)
	require.Len(t, bodies(), 1, "no fix turn may follow an errored turn")
}
