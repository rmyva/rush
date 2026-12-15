// Moved from internal/agent/models_component.go — model build, refresh,
// cache-clear, and per-call toolset half. Pure code move at declaration
// boundaries; bodies are byte-for-byte the originals except mechanical
// receiver/package/type qualification.
package modelkit

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"time"

	"charm.land/catwalk/pkg/catwalk"
	"charm.land/fantasy"
	"charm.land/fantasy/providers/openrouter"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit/apimode"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	"github.com/PHPCraftdream/rush/internal/config"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
)

func (p *modelsComponent) BuildAgentModels(ctx context.Context, isSubAgent bool) (Model, Model, error) {
	// Single atomic snapshot for every config read below (task #341/P1-3;
	// gap found by independent review — this function used to read
	// smart/fast/worker each via a separate p.host.cfg().Config() call, then take
	// a fourth, separate Snapshot() just for buildModelsFromCfg's provider
	// lookups. A reload landing between any of those reads could produce a
	// cross-generation mix, exactly what Snapshot() exists to prevent.
	cfg, _ := p.host.cfg().Snapshot()
	return p.BuildAgentModelsFromCfg(ctx, cfg, isSubAgent)
}

// buildAgentModelsFromCfg is buildAgentModels' body, taking the config
// snapshot as a parameter instead of capturing its own (task #576/P1-3).
// buildAgent (coordinator_tools.go) pins ONE *config.Config for its entire
// build -- models, prompt, and tools -- and passes it here so the models it
// builds always agree with the prompt/toolset built from the same call. A
// caller with nothing to pin (buildAgentModels above) takes its own fresh
// Snapshot() and delegates here, so behavior for those callers is unchanged.
func (p *modelsComponent) BuildAgentModelsFromCfg(ctx context.Context, cfg *config.Config, isSubAgent bool) (Model, Model, error) {
	if opts := callOptionsFrom(ctx); opts != nil && opts.RoleContract != nil && opts.RoleContract.Name != "" {
		return p.BuildRoleContractModels(ctx, cfg, opts.RoleContract)
	}
	if creds := p.host.callCredentialsFrom(ctx); creds != nil {
		choice := creds.Models[RoleSmart]
		if isSubAgent {
			// A worker choice is the only tenant worker slot. When it is
			// omitted, dispatch deliberately falls back to tenant smart.
			if workerChoice, ok := creds.Models[RoleWorker]; ok {
				choice = workerChoice
			}
		}
		smart, _, err := p.host.buildCredentialModel(ctx, cfg, creds, choice)
		if err != nil {
			return Model{}, Model{}, err
		}
		fast := smart
		if fastChoice, ok := creds.Models[RoleFast]; ok {
			fast, _, err = p.host.buildCredentialModel(ctx, cfg, creds, fastChoice)
			if err != nil {
				return Model{}, Model{}, err
			}
		}
		return smart, fast, nil
	}
	smartModelCfg, ok := cfg.Models[config.SelectedModelTypeSmart]
	if !ok {
		return Model{}, Model{}, p.host.errSmartModelNotSelected()
	}
	fastModelCfg, ok := cfg.Models[config.SelectedModelTypeFast]
	if !ok {
		return Model{}, Model{}, p.host.errFastModelNotSelected()
	}

	// Fork patch (reviewer/worker roles): when spawning a sub-agent acting as
	// a worker (see workerSubAgentActive), prefer the cheaper Worker slot for
	// the sub-agent's smart-model slot. This never touches the fast-model
	// slot, and falls through to today's behavior (Smart for everything)
	// otherwise.
	if isSubAgent && p.WorkerSubAgentActiveForCall(ctx, cfg) {
		smartModelCfg = cfg.Models[config.SelectedModelTypeWorker]
	}

	return p.BuildModelsFromCfg(ctx, cfg, smartModelCfg, fastModelCfg, isSubAgent)
}

func (p *modelsComponent) BuildRoleContractModels(ctx context.Context, cfg *config.Config, contract *coresession.RoleContract) (Model, Model, error) {
	selected, _, err := CurrentOrSnapshotRoleModel(cfg, contract)
	if err != nil {
		return Model{}, Model{}, err
	}
	return p.BuildModelsFromCfg(ctx, cfg, selected, selected, true)
}

// resolveBuiltModelAPI expands the provider base URL ONCE; the caller hands the
// expanded value to the provider build so the looked-up host and the request
// host are the same even for a non-deterministic template.
func resolveBuiltModelAPI(store *config.ConfigStore, provider config.ProviderConfig, modelID string) (apimode.API, string, string) {
	baseURL := provider.BaseURL
	if store != nil {
		if expanded, err := store.Resolve(provider.BaseURL); err == nil {
			baseURL = expanded
		}
	}
	api, source := ResolveModelAPI(apimode.Open(filepath.Dir(config.GlobalConfigData())), provider.ID, baseURL, modelID)
	return api, source, baseURL
}

// buildModelsFromCfg builds Model objects from explicit SelectedModel configs.
// The cfg parameter must be from a single atomic Snapshot() call to ensure
// consistency across all provider reads (task #341, P1-3).
func (p *modelsComponent) BuildModelsFromCfg(ctx context.Context, cfg *config.Config, smartModelCfg, fastModelCfg config.SelectedModel, isSubAgent bool) (Model, Model, error) {
	smartProviderCfg, ok := cfg.Providers.Get(smartModelCfg.Provider)
	if !ok {
		return Model{}, Model{}, p.host.errSmartModelProviderNotConfigured()
	}

	smartAPI, smartSource, smartBaseURL := resolveBuiltModelAPI(p.host.cfg(), smartProviderCfg, smartModelCfg.Model)
	smartModelCfg.API, smartModelCfg.APISource = string(smartAPI), smartSource
	smartProviderCfg.BaseURL = smartBaseURL
	smartProvider, err := p.host.buildProvider(cfg, smartProviderCfg, smartModelCfg, isSubAgent)
	if err != nil {
		return Model{}, Model{}, err
	}

	fastProviderCfg, ok := cfg.Providers.Get(fastModelCfg.Provider)
	if !ok {
		return Model{}, Model{}, p.host.errFastModelProviderNotConfigured()
	}

	fastAPI, fastSource, fastBaseURL := resolveBuiltModelAPI(p.host.cfg(), fastProviderCfg, fastModelCfg.Model)
	fastModelCfg.API, fastModelCfg.APISource = string(fastAPI), fastSource
	fastProviderCfg.BaseURL = fastBaseURL
	fastProvider, err := p.host.buildProvider(cfg, fastProviderCfg, fastModelCfg, true)
	if err != nil {
		return Model{}, Model{}, err
	}

	var smartCatwalkModel *catwalk.Model
	var fastCatwalkModel *catwalk.Model

	for _, m := range smartProviderCfg.Models {
		if m.ID == smartModelCfg.Model {
			smartCatwalkModel = &m
		}
	}
	for _, m := range fastProviderCfg.Models {
		if m.ID == fastModelCfg.Model {
			fastCatwalkModel = &m
		}
	}

	// Unverified model: the operator's config names a model id this
	// provider's cached catalog doesn't know about (see findModels' doc
	// comment in internal/app/provider.go — `rush models use`/`rush run
	// --model` accept this explicitly, with a warning, for a just-announced
	// model the catalog hasn't synced yet). Synthesize a minimal catwalk.Model
	// (zero-value cost/context-window/reasoning fields) rather than refusing
	// to build the agent at all — every CatwalkCfg reader downstream already
	// treats a zero ContextWindow/CostPer1M*/CanReason as "unknown, don't
	// assume" (see agent_turn.go's `if cw > 0` gate before any context-window
	// budget logic runs), so this degrades to "no proactive trimming, cost
	// shows as free/unknown, no reasoning params sent" instead of crashing or
	// refusing to start.
	if smartCatwalkModel == nil {
		slog.Warn("smart model not found in provider's known catalog; using unverified minimal metadata (cost/context-window unknown)",
			"provider", smartModelCfg.Provider, "model", smartModelCfg.Model)
		smartCatwalkModel = &catwalk.Model{ID: smartModelCfg.Model, Name: smartModelCfg.Model}
	}

	if fastCatwalkModel == nil {
		slog.Warn("fast model not found in provider's known catalog; using unverified minimal metadata (cost/context-window unknown)",
			"provider", fastModelCfg.Provider, "model", fastModelCfg.Model)
		fastCatwalkModel = &catwalk.Model{ID: fastModelCfg.Model, Name: fastModelCfg.Model}
	}

	smartModelID := smartModelCfg.Model
	fastModelID := fastModelCfg.Model

	if smartModelCfg.Provider == openrouter.Name && isExactoSupported(smartModelID) {
		smartModelID += ":exacto"
	}

	if fastModelCfg.Provider == openrouter.Name && isExactoSupported(fastModelID) {
		fastModelID += ":exacto"
	}

	smartModel, err := smartProvider.LanguageModel(ctx, smartModelID)
	if err != nil {
		return Model{}, Model{}, err
	}
	fastModel, err := fastProvider.LanguageModel(ctx, fastModelID)
	if err != nil {
		return Model{}, Model{}, err
	}

	smart := Model{
		Model:      smartModel,
		CatwalkCfg: *smartCatwalkModel,
		ModelCfg:   smartModelCfg,
		FlatRate:   smartProviderCfg.FlatRate,
		API:        string(smartAPI),
		APISource:  smartSource,
	}
	fast := Model{
		Model:      fastModel,
		CatwalkCfg: *fastCatwalkModel,
		ModelCfg:   fastModelCfg,
		FlatRate:   fastProviderCfg.FlatRate,
		API:        string(fastAPI),
		APISource:  fastSource,
	}
	return smart, fast, nil
}

// Model returns the globally configured smart model from config.
// This is used for display/status queries and does NOT reflect any per-session
// model overrides. After the per-session model isolation fix, callers that need
// the actual model for a specific session should use resolveSessionModels instead.
func (p *modelsComponent) Model() Model {
	// Build the default smart model from config without caching (this is
	// called infrequently, mostly for status display).
	cfg, _ := p.host.cfg().Snapshot()
	smartCfg := cfg.Models[config.SelectedModelTypeSmart]
	fastCfg := cfg.Models[config.SelectedModelTypeFast]

	// Create a temporary context for model building.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	smartModel, _, err := p.BuildModelsFromCfg(ctx, cfg, smartCfg, fastCfg, false)
	if err != nil {
		// Return a zero-value model rather than panicking on status queries.
		slog.Error("coordinator.Model: failed to build default smart model", "err", err)
		return Model{}
	}
	return smartModel
}

// UpdateModels refreshes the coordinator-wide default agent (models, prompt
// prefix, toolset) from the LATEST config: config reloads (SetupAgents) and
// credential refreshes use it to republish clients and tools — including
// live MCP tool-list changes — for LEGACY callers whose turns still read the
// shared state. It is NOT a per-run hook (R3-1): any CallOptions carried by
// ctx are stripped first, so a single run's DisableSubAgents/ModelRole can
// never decide what every other in-flight turn sees. Per-call toolsets are
// built and pinned by resolveSessionModels/applyModelOverrides instead.
func (p *modelsComponent) UpdateModels(ctx context.Context) error {
	ctx = p.withoutCallOptions(ctx)
	p.ClearModelCache()

	// build the models again so we make sure we get the latest config
	cfg, _ := p.host.cfg().Snapshot()
	smart, fast, err := p.BuildAgentModelsFromCfg(ctx, cfg, false)
	if err != nil {
		return err
	}
	agentCfg, ok := cfg.Agents[config.AgentCoder]
	if !ok {
		return p.host.errCoderAgentNotConfigured()
	}
	// The live agent is only replaced after this rebuild has completed cleanly.
	buildGate := &readyGate{}
	ctx = withReadyGate(ctx, buildGate)
	tools, err := p.host.buildTools(ctx, cfg, agentCfg, false)
	if err != nil {
		_ = buildGate.Wait()
		return err
	}
	if seam := p.host.updateModelsReadyGateSeam(); seam != nil {
		seam(ctx, buildGate)
	}
	if err := buildGate.Wait(); err != nil {
		return err
	}
	p.host.currentAgent().SetModels(smart, fast)
	if smartProviderCfg, ok := cfg.Providers.Get(smart.ModelCfg.Provider); ok {
		p.host.currentAgent().SetSystemPromptPrefix(smartProviderCfg.SystemPromptPrefix)
	}
	p.host.currentAgent().SetTools(tools)
	return nil
}

// clearModelCache empties the model cache, forcing the next resolveSessionModels
// call to rebuild models from the current config. This is called after credential
// updates (OAuth token refresh, API key re-resolution) to ensure cached models
// with stale clients are not reused (task #341, P1-3).
func (p *modelsComponent) ClearModelCache() {
	p.host.modelCacheMu().Lock()
	defer p.host.modelCacheMu().Unlock()

	p.host.bumpModelCacheEpoch()
	if p.host.modelCache() == nil {
		return
	}
	if cache, ok := p.host.modelCache().(*BoundedModelPairCache); ok {
		cache.Clear()
		return
	}
	if cache, ok := p.host.modelCache().(interface {
		Reset(map[string]CachedModelPair)
	}); ok {
		cache.Reset(make(map[string]CachedModelPair))
	}
}

// pinCallTools builds the per-call coder toolset (R3-1) from the caller's
// already-pinned cfg snapshot and THIS call's context, then drains any
// agent-build tasks registered on the ready gate. buildTools reads the
// per-call CallOptions (DisableSubAgents, ModelRole) from ctx, so the
// returned slice is scoped to exactly one call; the caller pins it onto the
// SessionAgentCall via resolvedOverrides.pin instead of publishing it to the
// shared agent.
//
// Return contract (R6-3, P1): a (nil, nil) result means "no per-call
// toolset was required — fall back to the shared toolset", the ONLY
// legitimate reason being ctx carries no CallOptions that
// scopedCallOptionsRequireDistinctTools would flag. Every other failure —
// the coder agent unconfigured, buildTools itself erroring, or a
// registered agent build failing on the ready gate — returns a non-nil
// error INSTEAD of a bare nil slice whenever ctx's CallOptions requires a
// distinct toolset (FolderScope, DiskProvider, DisableSubAgents, or a
// tool-shaping ModelRole): a nil slice was ambiguous between "no override
// requested" and "override failed", and R5-1's original version of this
// function pushed that disambiguation onto every caller individually
// (three call sites had to remember to call scopedCallToolsRequired(ctx)
// themselves) — R6-3 found that RunSessionAgentCall's durable-replay call
// site had NOT been widened to do so for DisableSubAgents/ModelRole. Moving
// the check in here means every caller gets the same answer from one place:
// err != nil always means "refuse the call", nil error always means "safe
// to use whatever slice (possibly nil) came back".
//
// For a genuinely legacy call (ctx carries no CallOptions, or one with none
// of those fields set), the same build/ready-gate failures still return
// (nil, nil) — log-only — preserving the pre-R6-3 "fall back to the shared
// toolset" behavior for callers that never asked for a distinct one.
func (p *modelsComponent) PinCallTools(ctx context.Context, cfg *config.Config) ([]fantasy.AgentTool, error) {
	required := p.scopedCallToolsRequired(ctx)
	fail := func(err error) ([]fantasy.AgentTool, error) {
		// R12-H2a round 2: a failure AFTER buildTools has already pinned
		// construction owners into the call's build scope (the empty-
		// toolset refusal, the ready-gate drain error) must not leak
		// them. Only the CALL's own scope is closed: callBuildScopeFrom
		// returns nil for bare contexts, so the coordinator's shared
		// scope is never touched here.
		if scope := callBuildScopeFrom(ctx); scope != nil {
			scope.Close()
		}
		slog.Warn("Coordinator: failed to build per-call tools", "err", err, "distinct_toolset_required", required)
		if required {
			// Wrap both: callers match the cause (e.g. ErrDiskProviderNotDurable).
			return nil, fmt.Errorf("%w: %w", ErrScopedCallToolsUnavailable, err)
		}
		return nil, nil
	}

	agentCfg, ok := cfg.Agents[config.AgentCoder]
	if !ok {
		return fail(p.host.errCoderAgentNotConfigured())
	}
	buildGate := &readyGate{}
	ctx = withReadyGate(ctx, buildGate)
	tools, err := p.host.buildTools(ctx, cfg, agentCfg, false)
	if err != nil {
		_ = buildGate.Wait()
		return fail(err)
	}
	if seam := p.host.pinCallToolsReadyGateSeam(); seam != nil {
		seam(buildGate)
	}
	if required && len(tools) == 0 && !toolwrap.RoleToolsConstrained(ctx) {
		_ = buildGate.Wait()
		return fail(errors.New("per-call toolset is empty"))
	}
	// The toolset embeds a freshly built sub-agent (buildTools -> agentTool
	// -> buildAgent), whose prompt/tool builds run asynchronously. Drain the
	// local build group before the turn uses this per-call toolset.
	if waitErr := buildGate.Wait(); waitErr != nil {
		return fail(waitErr)
	}
	return tools, nil
}

func (p *modelsComponent) RefreshDrainModel(ctx context.Context, role config.SelectedModelType) (Model, config.ProviderConfig, bool) {
	cfg, _ := p.host.cfg().Snapshot()
	slot, ok := cfg.Models[role]
	if !ok || slot.Model == "" {
		return Model{}, config.ProviderConfig{}, false
	}
	providerCfg, ok := cfg.Providers.Get(slot.Provider)
	if !ok {
		return Model{}, config.ProviderConfig{}, false
	}
	rebuilt, _, err := p.BuildModelsFromCfg(ctx, cfg, slot, slot, true)
	if err != nil {
		slog.Warn("Drain: keeping the model built at the delegation's start; the live slot rebuild failed", "err", err)
		return Model{}, config.ProviderConfig{}, false
	}
	return rebuilt, providerCfg, true
}

func (p *modelsComponent) RefreshSubAgentSlotModel(ctx context.Context, cfg *config.Config, role config.SelectedModelType, model Model) (Model, bool) {
	slot, ok := cfg.Models[role]
	if !ok || slot.Model == "" {
		return model, false
	}
	rebuilt, _, err := p.BuildModelsFromCfg(ctx, cfg, slot, slot, true)
	if err != nil {
		slog.Warn("runSubAgent: keeping the model built at the parent turn's start; the live slot rebuild failed", "err", err)
		return model, false
	}
	return rebuilt, true
}
