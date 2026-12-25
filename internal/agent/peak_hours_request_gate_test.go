package agent

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"charm.land/fantasy"
	usagepolicy "github.com/PHPCraftdream/rush/internal/agent/runtime/policy/usage"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/stretchr/testify/require"
)

func TestPeakRequestGateRejectsEveryNewModelCallBeforeUpstream(t *testing.T) {
	hbIsolate(t)
	coord, _ := newControlCoordinator(t)
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer server.Close()

	providerCfg := config.ProviderConfig{
		ID: "control-probe", Type: "openai", APIKey: "fixture", BaseURL: server.URL,
	}
	storedCfg := providerCfg
	storedCfg.PeakHours = &config.ProviderPeakHours{Policy: &config.PeakHoursPolicy{
		Timezone: "UTC", Windows: []config.PeakHoursWindowSpec{{Start: "00:00", End: "24:00"}},
	}}
	coord.cfg.Config().Providers.Set(storedCfg.ID, storedCfg)
	provider, err := coord.buildProvider(coord.cfg.Config(), providerCfg, config.SelectedModel{Model: "fixture"}, false)
	require.NoError(t, err)
	model, err := provider.LanguageModel(t.Context(), "fixture")
	require.NoError(t, err)

	for _, tc := range []struct {
		name string
		run  func(fantasy.LanguageModel) error
	}{
		{"generate", func(m fantasy.LanguageModel) error { _, err := m.Generate(t.Context(), fantasy.Call{}); return err }},
		{"stream", func(m fantasy.LanguageModel) error { _, err := m.Stream(t.Context(), fantasy.Call{}); return err }},
		{"generate object", func(m fantasy.LanguageModel) error {
			_, err := m.GenerateObject(t.Context(), fantasy.ObjectCall{})
			return err
		}},
		{"stream object", func(m fantasy.LanguageModel) error {
			_, err := m.StreamObject(t.Context(), fantasy.ObjectCall{})
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.ErrorIs(t, tc.run(model), errProviderPeakHours)
		})
	}
	require.Zero(t, requests.Load(), "the production provider factory must deny every method before network admission")
}

func TestPeakRequestGateDoesNotCancelAnAlreadyStartedStream(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var blocked atomic.Bool
	inner := &hbFakeModel{provider: "peak-probe", model: "fixture", parts: []fantasy.StreamPart{
		{Type: fantasy.StreamPartTypeTextDelta, Delta: "before"},
		{Type: fantasy.StreamPartTypeTextDelta, Delta: "after"},
	}}
	model := usagepolicy.NewPeakHoursRequestModel(inner, func(context.Context) error {
		if blocked.Load() {
			return errProviderPeakHours
		}
		return nil
	})
	stream, err := model.Stream(ctx, fantasy.Call{})
	require.NoError(t, err)
	var text string
	stream(func(part fantasy.StreamPart) bool {
		text += part.Delta
		blocked.Store(true)
		return true
	})
	require.Equal(t, "beforeafter", text)
	require.NoError(t, ctx.Err(), "entering peak hours must not cancel the admitted stream")
	_, err = model.Stream(ctx, fantasy.Call{})
	require.ErrorIs(t, err, errProviderPeakHours)
	require.EqualValues(t, 1, inner.streamCalls.Load(), "the next request must not reach upstream")
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("peak admission: blocked=%v upstream_streams=%d text=%q", blocked.Load(), inner.streamCalls.Load(), text)
		}
	})
}

func TestPeakRequestGateHonorsPerCallBypass(t *testing.T) {
	coord := &coordinator{}
	inner := &hbFakeModel{provider: "peak-probe", model: "fixture"}
	provider := coord.withPeakHoursRequestGate(&hbFakeProvider{m: inner}, config.ProviderConfig{
		PeakHours: &config.ProviderPeakHours{Policy: &config.PeakHoursPolicy{
			Timezone: "UTC", Windows: []config.PeakHoursWindowSpec{{Start: "00:00", End: "24:00"}},
		}},
	})
	model, err := provider.LanguageModel(t.Context(), "fixture")
	require.NoError(t, err)
	_, err = model.Generate(t.Context(), fantasy.Call{})
	require.ErrorIs(t, err, errProviderPeakHours)
	allowed := WithCallOptions(t.Context(), &CallOptions{AllowPeakHours: true})
	_, err = model.Generate(allowed, fantasy.Call{})
	require.NoError(t, err)
	denied := WithCallOptions(t.Context(), &CallOptions{AllowPeakHours: false})
	_, err = model.Generate(denied, fantasy.Call{})
	require.ErrorIs(t, err, errProviderPeakHours)
	require.EqualValues(t, 1, inner.genCalls.Load())
}

func TestBuiltProviderGateUsesLiveStoredPolicy(t *testing.T) {
	hbIsolate(t)
	coord, _ := newControlCoordinator(t)
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer server.Close()

	providerCfg := config.ProviderConfig{
		ID: "live-lookup-probe", Type: "openai", APIKey: "fixture", BaseURL: server.URL,
	}
	closed := &config.ProviderPeakHours{Policy: &config.PeakHoursPolicy{
		Timezone: "UTC", Windows: []config.PeakHoursWindowSpec{{Start: "00:00", End: "24:00"}},
	}}
	openCfg := providerCfg
	closedCfg := providerCfg
	closedCfg.PeakHours = closed
	coord.cfg.Config().Providers.Set(providerCfg.ID, openCfg)
	provider, err := coord.buildProvider(coord.cfg.Config(), providerCfg, config.SelectedModel{Model: "fixture"}, false)
	require.NoError(t, err)
	model, err := provider.LanguageModel(t.Context(), "fixture")
	require.NoError(t, err)

	// Stored policy open: the call passes the gate and reaches upstream.
	_, _ = model.Generate(t.Context(), fantasy.Call{})
	require.EqualValues(t, 1, requests.Load(), "open stored policy must admit the request to upstream")

	// Stored policy closed: the next call is rejected before upstream.
	coord.cfg.Config().Providers.Set(providerCfg.ID, closedCfg)
	_, err = model.Generate(t.Context(), fantasy.Call{})
	require.ErrorIs(t, err, errProviderPeakHours)
	require.EqualValues(t, 1, requests.Load(), "closed stored policy must reject before network admission")

	// Reopened (no peak-hours restriction): the next call reaches upstream again.
	coord.cfg.Config().Providers.Set(providerCfg.ID, openCfg)
	_, _ = model.Generate(t.Context(), fantasy.Call{})
	require.EqualValues(t, 2, requests.Load(), "reopened stored policy must admit the next request to upstream")
}

func TestBuiltProviderInstallsRequestGateBeforeHTTP(t *testing.T) {
	hbIsolate(t)
	coord, _ := newControlCoordinator(t)
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer server.Close()
	providerCfg := config.ProviderConfig{
		ID: "control-probe", Type: "openai", APIKey: "fixture", BaseURL: server.URL,
	}
	storedCfg := providerCfg
	storedCfg.PeakHours = &config.ProviderPeakHours{Policy: &config.PeakHoursPolicy{
		Timezone: "UTC", Windows: []config.PeakHoursWindowSpec{{Start: "00:00", End: "24:00"}},
	}}
	coord.cfg.Config().Providers.Set(providerCfg.ID, storedCfg)
	provider, err := coord.buildProvider(coord.cfg.Config(), providerCfg, config.SelectedModel{Model: "fixture"}, false)
	require.NoError(t, err)
	model, err := provider.LanguageModel(t.Context(), "fixture")
	require.NoError(t, err)
	_, err = model.Stream(t.Context(), fantasy.Call{})
	require.ErrorIs(t, err, errProviderPeakHours)
	require.Zero(t, requests.Load(), "the production provider factory must install the gate before network admission")
}
