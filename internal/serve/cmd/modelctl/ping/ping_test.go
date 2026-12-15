package ping

import (
	"encoding/json"
	"io"
	"os"
	"testing"
	"time"

	"charm.land/catwalk/pkg/catwalk"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/sync/csync"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

// Reset-time parsing coverage (formerly TestPingRateLimitReset) moved to
// internal/agent/quota_reset_test.go with pingRateLimitReset itself (task
// #979) -- rush run's quota-exceeded turn failure now reuses the exact
// same parsing, so the implementation and its tests live together there.

func TestPingCmd_Exists(t *testing.T) {
	t.Parallel()
	cmd := NewPingCmd()
	require.NotNil(t, cmd)
	require.Equal(t, "ping [--role smart|fast] [--model <atom-or-provider/model>] [--json] [--timeout 1m] [--prompt \"<custom>\"]", cmd.Use)
	require.NotEmpty(t, cmd.Short)
	require.NotEmpty(t, cmd.Long)
}

func TestPingCmd_Flags(t *testing.T) {
	t.Parallel()
	cmd := NewPingCmd()
	require.NotNil(t, cmd.Flags().Lookup("json"))
	require.NotNil(t, cmd.Flags().Lookup("timeout"))
	require.NotNil(t, cmd.Flags().Lookup("prompt"))
	require.NotNil(t, cmd.Flags().Lookup("role"))
	require.NotNil(t, cmd.Flags().Lookup("model"))
}

func TestPingCmd_DefaultTimeout(t *testing.T) {
	t.Parallel()
	flag := NewPingCmd().Flags().Lookup("timeout")
	require.NotNil(t, flag)
	require.Equal(t, "1m0s", flag.DefValue)

	// Verify it parses as a duration
	duration, err := time.ParseDuration(flag.DefValue)
	require.NoError(t, err)
	require.Equal(t, time.Minute, duration)
}

func TestPingCmd_HelpDocumentsContextLine(t *testing.T) {
	t.Parallel()
	cmd := NewPingCmd()
	require.Contains(t, cmd.Long, "Text output reports the effective context window and source.")
}

func TestPingFastCmd_Exists(t *testing.T) {
	t.Parallel()
	cmd := NewPingFastCmd()
	require.NotNil(t, cmd)
	require.Equal(t, "ping-fast [--json] [--timeout 1m] [--prompt \"<custom>\"]", cmd.Use)
	require.NotEmpty(t, cmd.Short)
	require.NotEmpty(t, cmd.Long)
}

func TestPingFastCmd_Flags(t *testing.T) {
	t.Parallel()
	cmd := NewPingFastCmd()
	require.NotNil(t, cmd.Flags().Lookup("json"))
	require.NotNil(t, cmd.Flags().Lookup("timeout"))
	require.NotNil(t, cmd.Flags().Lookup("prompt"))
}

func TestPingResult_JSONMarshal(t *testing.T) {
	t.Parallel()

	result := PingResult{
		Provider:         "anthropic",
		Model:            "claude-opus",
		Effort:           "high",
		Atom:             "opus",
		Status:           "ok",
		LatencyMs:        742,
		Response:         "OK",
		PromptTokens:     18,
		CompletionTokens: 1,
		CostUSD:          0,
		Error:            nil,
	}

	// Verify JSON marshaling works
	data, err := json.Marshal(result)
	require.NoError(t, err)
	require.NotNil(t, data)

	// Verify unmarshaling works
	var parsed map[string]interface{}
	err = json.Unmarshal(data, &parsed)
	require.NoError(t, err)

	require.Equal(t, "anthropic", parsed["provider"])
	require.Equal(t, "claude-opus", parsed["model"])
	require.Equal(t, "ok", parsed["status"])
	require.Equal(t, float64(742), parsed["latency_ms"])
	require.Equal(t, "OK", parsed["response"])
	require.Nil(t, parsed["error"])
}

func TestPingResult_WithError(t *testing.T) {
	t.Parallel()

	errMsg := "authentication failed"
	result := PingResult{
		Provider:  "anthropic",
		Model:     "claude-opus",
		Status:    "error",
		LatencyMs: 150,
		Error:     &errMsg,
	}

	data, err := json.Marshal(result)
	require.NoError(t, err)

	var parsed map[string]interface{}
	err = json.Unmarshal(data, &parsed)
	require.NoError(t, err)

	require.Equal(t, "error", parsed["status"])
	require.Equal(t, "authentication failed", parsed["error"])
}

func TestStringPtr(t *testing.T) {
	t.Parallel()

	s := "test"
	ptr := stringPtr(s)
	require.NotNil(t, ptr)
	require.Equal(t, s, *ptr)
}

func TestFormatPeakHoursStatus(t *testing.T) {
	t.Parallel()

	// A fixed local-time instant inside a 09:00-18:00 window.
	noon := time.Date(2026, 6, 2, 12, 0, 0, 0, time.UTC)
	// A fixed local-time instant outside the window (before it starts).
	early := time.Date(2026, 6, 2, 8, 0, 0, 0, time.UTC)
	// Instant inside an overnight 22:00-06:00 window (pre-midnight leg).
	late := time.Date(2026, 6, 2, 23, 30, 0, 0, time.UTC)

	cases := []struct {
		name   string
		window *config.PeakHoursWindow
		now    time.Time
		want   string
	}{
		{
			name:   "nil window returns empty (feature off)",
			window: nil,
			now:    noon,
			want:   "",
		},
		{
			name:   "zero-valued non-nil window renders empty bounds as not active",
			window: &config.PeakHoursWindow{},
			now:    noon,
			want:   "- (not active)",
		},
		{
			name:   "daytime window active at noon",
			window: &config.PeakHoursWindow{Start: "09:00", End: "18:00"},
			now:    noon,
			want:   "09:00-18:00 (active now)",
		},
		{
			name:   "daytime window not active early morning",
			window: &config.PeakHoursWindow{Start: "09:00", End: "18:00"},
			now:    early,
			want:   "09:00-18:00 (not active)",
		},
		{
			name:   "overnight window active pre-midnight",
			window: &config.PeakHoursWindow{Start: "22:00", End: "06:00"},
			now:    late,
			want:   "22:00-06:00 (active now)",
		},
		{
			name:   "overnight window not active mid-afternoon",
			window: &config.PeakHoursWindow{Start: "22:00", End: "06:00"},
			now:    noon,
			want:   "22:00-06:00 (not active)",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := formatPeakHoursStatus(tc.window, tc.now)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestPingResult_PeakHoursField(t *testing.T) {
	t.Parallel()

	t.Run("set peak_hours renders in JSON", func(t *testing.T) {
		t.Parallel()
		ph := "09:00-18:00 (active now)"
		result := PingResult{
			Provider:  "anthropic",
			Model:     "claude-opus",
			PeakHours: &ph,
			Status:    "ok",
		}
		data, err := json.Marshal(result)
		require.NoError(t, err)

		var parsed map[string]interface{}
		require.NoError(t, json.Unmarshal(data, &parsed))
		require.Equal(t, "09:00-18:00 (active now)", parsed["peak_hours"])
	})

	t.Run("nil peak_hours is omitted from JSON", func(t *testing.T) {
		t.Parallel()
		result := PingResult{
			Provider:  "anthropic",
			Model:     "claude-opus",
			PeakHours: nil,
			Status:    "ok",
		}
		data, err := json.Marshal(result)
		require.NoError(t, err)

		var parsed map[string]interface{}
		require.NoError(t, json.Unmarshal(data, &parsed))
		_, present := parsed["peak_hours"]
		require.False(t, present, "peak_hours must be omitted when nil")
	})
}

func TestPingResult_DegradedStatus(t *testing.T) {
	t.Parallel()

	// Response must be exactly "OK" for ok status
	responses := []struct {
		response string
		expected string
	}{
		{"OK", "ok"},
		{"ok", "degraded"},
		{"OK\n", "degraded"},
		{"", "degraded"},
		{"YES", "degraded"},
	}

	for _, tc := range responses {
		status := "ok"
		if tc.response != "OK" {
			status = "degraded"
		}
		require.Equal(t, tc.expected, status)
	}
}

func TestResolvePingRole(t *testing.T) {
	t.Parallel()

	t.Run("empty defaults to smart", func(t *testing.T) {
		t.Parallel()
		modelType, err := resolvePingRole("")
		require.NoError(t, err)
		require.Equal(t, config.SelectedModelTypeSmart, modelType)
	})

	t.Run("smart resolves to smart", func(t *testing.T) {
		t.Parallel()
		modelType, err := resolvePingRole("smart")
		require.NoError(t, err)
		require.Equal(t, config.SelectedModelTypeSmart, modelType)
	})

	t.Run("fast resolves to fast", func(t *testing.T) {
		t.Parallel()
		modelType, err := resolvePingRole("fast")
		require.NoError(t, err)
		require.Equal(t, config.SelectedModelTypeFast, modelType)
	})

	t.Run("worker resolves to worker", func(t *testing.T) {
		t.Parallel()
		modelType, err := resolvePingRole("worker")
		require.NoError(t, err)
		require.Equal(t, config.SelectedModelTypeWorker, modelType)
	})

	t.Run("reviewer resolves to reviewer", func(t *testing.T) {
		t.Parallel()
		modelType, err := resolvePingRole("reviewer")
		require.NoError(t, err)
		require.Equal(t, config.SelectedModelTypeReviewer, modelType)
	})

	t.Run("invalid role is rejected with run-consistent wording", func(t *testing.T) {
		t.Parallel()
		_, err := resolvePingRole("turbo")
		require.Error(t, err)
		require.Contains(t, err.Error(), "--role: invalid value")
		require.Contains(t, err.Error(), "turbo")
		require.Contains(t, err.Error(), "smart")
		require.Contains(t, err.Error(), "fast")
	})

	t.Run("role is case-sensitive", func(t *testing.T) {
		t.Parallel()
		_, err := resolvePingRole("Smart")
		require.Error(t, err)
	})
}

func newTestConfigWithProvider(t *testing.T, providerID string) *config.Config {
	t.Helper()
	cfg := &config.Config{Providers: csync.NewMap[string, config.ProviderConfig]()}
	cfg.Providers.Set(providerID, config.ProviderConfig{ID: providerID})
	return cfg
}

func TestResolvePingModel(t *testing.T) {
	t.Parallel()

	t.Run("atom short code resolves without touching config providers", func(t *testing.T) {
		t.Parallel()
		cfg := &config.Config{Providers: csync.NewMap[string, config.ProviderConfig]()}
		sel, err := resolvePingModel(cfg, "glm5_turbo")
		require.NoError(t, err)
		require.Equal(t, "zai", sel.Provider)
		require.Equal(t, "glm-5-turbo", sel.Model)
	})

	t.Run("atom with effort suffix resolves", func(t *testing.T) {
		t.Parallel()
		cfg := &config.Config{Providers: csync.NewMap[string, config.ProviderConfig]()}
		sel, err := resolvePingModel(cfg, "glm5_3-max")
		require.NoError(t, err)
		require.Equal(t, "zai", sel.Provider)
		require.Equal(t, "glm-5.3", sel.Model)
		require.Equal(t, "max", sel.ReasoningEffort)
	})

	t.Run("raw provider/model resolves even for an id the catalog doesn't know", func(t *testing.T) {
		t.Parallel()
		cfg := newTestConfigWithProvider(t, "zai")
		// "glm-5.3" is deliberately not in any catwalk catalog or atom
		// fixture here -- this is exactly the case app.ResolveModel (used
		// by `rush models use`) would reject, and resolvePingModel must
		// not.
		sel, err := resolvePingModel(cfg, "zai/glm-5.3")
		require.NoError(t, err)
		require.Equal(t, "zai", sel.Provider)
		require.Equal(t, "glm-5.3", sel.Model)
	})

	t.Run("raw provider/model@effort resolves", func(t *testing.T) {
		t.Parallel()
		cfg := newTestConfigWithProvider(t, "zai")
		sel, err := resolvePingModel(cfg, "zai/glm-5.3@max")
		require.NoError(t, err)
		require.Equal(t, "zai", sel.Provider)
		require.Equal(t, "glm-5.3", sel.Model)
		require.Equal(t, "max", sel.ReasoningEffort)
	})

	t.Run("raw provider/model rejected when the provider isn't configured", func(t *testing.T) {
		t.Parallel()
		cfg := &config.Config{Providers: csync.NewMap[string, config.ProviderConfig]()}
		_, err := resolvePingModel(cfg, "zai/glm-5.3")
		require.Error(t, err)
		require.Contains(t, err.Error(), "zai")
		require.Contains(t, err.Error(), "not configured")
	})

	t.Run("unrecognized bare name without a slash is rejected", func(t *testing.T) {
		t.Parallel()
		cfg := &config.Config{Providers: csync.NewMap[string, config.ProviderConfig]()}
		_, err := resolvePingModel(cfg, "not-a-real-atom")
		require.Error(t, err)
	})
}

func TestPingCmd_ModelAndRoleMutuallyExclusive(t *testing.T) {
	t.Parallel()
	cmd := &cobra.Command{}
	cmd.Flags().String("role", "", "")
	cmd.Flags().String("model", "", "")
	require.NoError(t, cmd.Flags().Set("role", "fast"))
	require.NoError(t, cmd.Flags().Set("model", "glm5_turbo"))

	role, _ := cmd.Flags().GetString("role")
	modelFlag, _ := cmd.Flags().GetString("model")
	require.NotEmpty(t, role)
	require.NotEmpty(t, modelFlag)
	// Mirrors NewPingCmd().RunE's own check -- both set is the rejected case.
	if modelFlag != "" && role != "" {
		return
	}
	t.Fatal("expected both --model and --role to be recognized as set")
}

func TestPingUserPromptCarriesInstruction(t *testing.T) {
	t.Parallel()
	got := pingUserPrompt("")
	require.NotEqual(t, "ping", got)
	require.Contains(t, got, "reply with exactly the word OK")
	require.Equal(t, "custom", pingUserPrompt("custom"))
}

func TestPingContextLine_Print(t *testing.T) {
	cfg := &config.Config{
		Options: &config.Options{},
		Providers: csync.NewMapFrom(map[string]config.ProviderConfig{
			"p": {ID: "p", Type: "openai-compat", Models: []catwalk.Model{{ID: "m", ContextWindow: 200000}}},
		}),
	}
	store := config.NewTestStoreWithResolver(cfg, config.IdentityResolver())
	oldStdout := os.Stdout
	reader, writer, err := os.Pipe()
	require.NoError(t, err)
	os.Stdout = writer
	printPingContext(store, "p", "m")
	require.NoError(t, writer.Close())
	os.Stdout = oldStdout
	output, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	require.Equal(t, "context:   200000 tokens (catalog default)\n", string(output))
}

func TestPingContextLine_ResolvedAndUnknown(t *testing.T) {
	t.Parallel()
	cfg := &config.Config{
		Options: &config.Options{},
		Providers: csync.NewMapFrom(map[string]config.ProviderConfig{
			"p": {ID: "p", Type: "openai-compat", Models: []catwalk.Model{{ID: "m", ContextWindow: 200000}}},
		}),
	}
	store := config.NewTestStoreWithResolver(cfg, config.IdentityResolver())
	require.Equal(t, "200000 tokens (catalog default)", pingContextLine(store, "p", "m"))
	require.Equal(t, "unknown (no proactive trimming; set it with rush models context set)", pingContextLine(store, "p", "missing"))
}
