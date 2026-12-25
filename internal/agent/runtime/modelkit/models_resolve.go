// Moved from internal/agent/models_component.go — per-session model
// resolution half. Pure code move at declaration boundaries; bodies are
// byte-for-byte the originals except mechanical receiver/package/type
// qualification (agentcall-backed aliases, modelkit-local identifiers, and
// the exported ResolvedOverrides field names).
package modelkit

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/callbeat"
	"github.com/PHPCraftdream/rush/internal/config"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
)

// resolveSessionModels builds the full per-call snapshot for a turn —
// models, prompt, AND the per-call coder toolset (R3-1).
func (p *modelsComponent) ResolveSessionModels(ctx context.Context, sessionID string) (*ResolvedOverrides, error) {
	return p.ResolveSessionModelsInternal(ctx, sessionID, true)
}

// resolveSessionModels builds an immutable snapshot of model configuration for a session.
// It reads from the session DB if overrides are present, otherwise falls back to
// the global config defaults. This method NEVER writes to shared state (c.currentAgent),
// ensuring that per-session model choices don't affect other concurrent sessions.
//
// The returned snapshot includes both smart and fast models, the provider's system
// prompt prefix, and the built system prompt (if a prompt template is available).
//
// Results are cached per unique structured key containing the config generation
// and each smart/fast provider, model, and reasoning-effort field.
// The config generation is included so that any config change (reload, credential update,
// etc.) invalidates the cache, preventing stale clients from being reused (task #341, P1-3).
//
// All config reads use a single atomic Snapshot() call to prevent reading config fields
// from different generations (task #341, P1-3).
func (p *modelsComponent) ResolveSessionModelsInternal(ctx context.Context, sessionID string, wantTools bool) (*ResolvedOverrides, error) {
	var sess coresession.Session
	var err error
	if WebModelPolicy(ctx) && callModelRole(ctx) != config.SelectedModelTypeReviewer {
		sess, err = p.host.sessions().Get(ctx, sessionID)
		if err != nil {
			return nil, fmt.Errorf("failed to load session %q: %w", sessionID, err)
		}
	}
	cfg, gen := p.host.cfg().Snapshot()
	smartCfg := cfg.Models[config.SelectedModelTypeSmart]
	fastCfg := cfg.Models[config.SelectedModelTypeFast]
	var smartOverride, fastOverride *ModelOverride
	if sess.SmartModelID != "" {
		smartOverride = &ModelOverride{Provider: sess.SmartModelProvider, Model: sess.SmartModelID, ReasoningEffort: sess.SmartModelReasoningEffort}
	}
	if sess.FastModelID != "" {
		fastOverride = &ModelOverride{Provider: sess.FastModelProvider, Model: sess.FastModelID, ReasoningEffort: sess.FastModelReasoningEffort}
	}
	roleSource := ""
	customContract := (*coresession.RoleContract)(nil)
	customRequested := false
	if opts := callOptionsFrom(ctx); opts != nil && opts.RoleContract != nil && opts.RoleContract.Name != "" {
		customContract = opts.RoleContract
		customRequested = true
		if err := customContract.Validate(); err != nil {
			return nil, fmt.Errorf("invalid custom role contract: %w", err)
		}
		selected, source, roleErr := RoleContractPromptSource(cfg, customContract)
		if roleErr != nil {
			return nil, roleErr
		}
		smartCfg = selected
		smartOverride = nil
		roleSource = source
	} else if smartOverride == nil {
		role := callModelRole(ctx)
		if role == config.SelectedModelTypeSmart || role == "" {
			if effort := roleReasoningEffortFrom(ctx); effort != "" {
				smartCfg.ReasoningEffort = effort
			}
		}
		if role != config.SelectedModelTypeSmart && role != "" {
			if ovr, src, ok := roleSlotOverride(cfg, sess, role, roleReasoningEffortFrom(ctx)); ok {
				smartOverride = ovr
				smartCfg.ServiceTier = ""
				roleSource = src
			}
		}
	}

	// Where each slot's model came from is recorded for heartbeat
	// attribution (design pt. 3); the labels ride the returned snapshot.

	// Merge overrides into the config copies.
	if opts := callOptionsFrom(ctx); opts != nil && opts.RoleContract != nil && opts.RoleContract.Name != "" && !customRequested {
		return nil, fmt.Errorf("custom role selection is missing its contract snapshot")
	}
	if customRequested {
		model := CloneSelectedModel(smartCfg)
		selectedModel, _, buildErr := p.BuildModelsFromCfg(ctx, cfg, model, model, false)
		if buildErr != nil {
			return nil, fmt.Errorf("failed to build custom role model: %w", buildErr)
		}
		return p.FinishCustomRoleResolve(ctx, cfg, selectedModel, smartCfg, roleSource, wantTools)
	}
	if smartOverride != nil {
		if smartCfg.Provider != smartOverride.Provider || smartCfg.Model != smartOverride.Model {
			smartCfg.Think = false
			smartCfg.ReasoningEffort = ""
			smartCfg.ServiceTier = ""
		}
		smartCfg.Provider = smartOverride.Provider
		smartCfg.Model = smartOverride.Model
		if smartOverride.ReasoningEffort != "" {
			smartCfg.ReasoningEffort = smartOverride.ReasoningEffort
		}
		smartCfg.ServiceTier = cmp.Or(smartOverride.ServiceTier, smartCfg.ServiceTier)
	}
	if fastOverride != nil {
		if fastCfg.Provider != fastOverride.Provider || fastCfg.Model != fastOverride.Model {
			fastCfg.Think = false
			fastCfg.ReasoningEffort = ""
			fastCfg.ServiceTier = ""
		}
		fastCfg.Provider = fastOverride.Provider
		fastCfg.Model = fastOverride.Model
		if fastOverride.ReasoningEffort != "" {
			fastCfg.ReasoningEffort = fastOverride.ReasoningEffort
		}
		fastCfg.ServiceTier = cmp.Or(fastOverride.ServiceTier, fastCfg.ServiceTier)
	}

	// Build (or reuse from cache) both models TOGETHER in a single
	// buildModelsFromCfg call, keyed by the combined smart+fast
	// provider+model+reasoning_effort tuple PLUS the config generation.
	// The generation is included so that any config change (reload, credential
	// update, etc.) invalidates the cache, preventing stale clients from being
	// reused (task #341, P1-3).
	//
	// An earlier version of this cache called buildModelsFromCfg once per
	// slot, swapping (largeCfg, smallCfg) argument order to "select" which
	// half of the pair to keep for the fast slot. That swap silently
	// mismatched roles: buildModelsFromCfg(ctx, smallCfg, largeCfg, false)
	// returns (ModelBuiltFromSmallCfg, ModelBuiltFromLargeCfg) — i.e. its
	// SECOND return value (labeled "fast" only by the caller's own local
	// variable name) is actually built from largeCfg. The old code then
	// picked that second value as the fast-model result, so
	// resolved.fast ended up holding a Model built from the SMART
	// config's provider/model whenever the smart and fast configs differed — pinned
	// onto every call's FastModel (title generation and any other
	// fast-model-driven path) via resolvedOverrides.pin. Caching the pair
	// from one call, in the caller-supplied role order, removes the
	// swap entirely.
	//
	// Use the atomic generation from Snapshot(), not a separate Generation()
	// call, to ensure consistency (task #341, P1-3).
	pairCacheKey := NewModelPairCacheKey(gen, smartCfg, fastCfg)

	// p.host.modelCache() is nil for any *coordinator built as a struct literal
	// instead of via NewCoordinator (several existing test fixtures in this
	// package do exactly that — see e.g. newWorkerToolTestCoordinator).
	// Treat a nil cache as "caching disabled" rather than requiring every
	// coordinator constructor to remember to initialize it.
	var smartModel, fastModel Model
	cached, cacheHit, cacheEpoch := p.host.getCachedModelPair(pairCacheKey)
	if cacheHit {
		smartModel, fastModel = cached.Smart, cached.Fast
	}
	if !cacheHit {
		smartModel, fastModel, err = p.host.buildCachedModelPair(ctx, cfg, smartCfg, fastCfg)
		if err != nil {
			return nil, fmt.Errorf("failed to build models: %w", err)
		}
		p.host.setCachedModelPairIfCurrent(pairCacheKey, CachedModelPair{Smart: smartModel, Fast: fastModel}, cacheEpoch)
	}

	resolved := &ResolvedOverrides{
		Smart: smartModel,
		Fast:  fastModel,
	}
	if customContract != nil {
		resolved.SmartSource = callbeat.HbSourceSessionOverride
		resolved.FastSource = callbeat.HbSourceSlotLive
	} else {
		resolved.SmartSource = callbeat.HbOverrideSource(smartOverride != nil)
		resolved.FastSource = callbeat.HbOverrideSource(fastOverride != nil)
		if roleSource != "" {
			resolved.SmartSource = roleSource
		}
	}
	resolved.PersistSmartModel, resolved.PersistFastModel = sessionModelPersistenceFrom(ctx)

	// Resolve prompt prefix from provider config using the same atomic snapshot.
	smartProviderCfg, ok := cfg.Providers.Get(smartModel.ModelCfg.Provider)
	if !ok {
		return nil, fmt.Errorf("smart model provider %s not configured", smartModel.ModelCfg.Provider)
	}
	if smartProviderCfg.SystemPromptPrefix != "" {
		resolved.PromptPrefix = smartProviderCfg.SystemPromptPrefix
	}
	// Carry the provider config resolved from THIS SAME snapshot (cfg/gen
	// above) so callers that need provider options/credentials later in the
	// same logical operation (runInternal's 401 rebuildCall, in particular)
	// don't have to take a second, independently-timed Snapshot() call that
	// could observe a different generation than the model was built from
	// (task #341, P1-1).
	resolved.ProviderCfg = smartProviderCfg
	if err := p.host.rejectScopedCallOnCLIProvider(ctx, "smart", smartProviderCfg); err != nil {
		return nil, err
	}
	// The worker role runs on the same rule: a scoped call's sub-agent
	// spawns resolve through the Worker slot, so a CLI-typed worker
	// provider is equally unusable there.
	if workerModelCfg, ok := cfg.Models[config.SelectedModelTypeWorker]; ok && workerModelCfg.Model != "" {
		if workerProviderCfg, ok := cfg.Providers.Get(workerModelCfg.Provider); ok {
			if err := p.host.rejectScopedCallOnCLIProvider(ctx, "worker", workerProviderCfg); err != nil {
				return nil, err
			}
		}
	}

	// Build system prompt if a template is available. workerSubAgentActive
	// takes the SAME pinned cfg used for smartModel/smartProviderCfg above
	// (task #341, P1-1) — it used to read p.host.cfg().Config() live here, which
	// meant a reload landing between the Snapshot() at the top of this
	// function and this Build call could make the system prompt's
	// WorkerAvailable flag disagree with the model/prefix this call already
	// resolved from an earlier generation.
	if p.host.prompt() != nil {
		newSystemPrompt, err := p.host.prompt().Build(ctx, smartModel.ModelCfg.Provider, smartModel.ModelCfg.Model, p.host.cfg(), cfg, p.WorkerSubAgentActiveForCall(ctx, cfg))
		if err != nil {
			// Leave resolved.systemPrompt empty rather than guessing: the
			// caller treats "" as "nothing to pin", so the turn falls back to
			// the agent's shared prompt exactly as it did before this returned
			// anything at all.
			slog.Error("resolveSessionModels: failed to rebuild system prompt", "err", err)
		} else {
			resolved.SystemPrompt = newSystemPrompt
			resolved.Orchestrator = p.WorkerSubAgentActiveForCall(ctx, cfg)
		}
	}

	// R3-1: when the caller runs a turn (not a prompt-only resolve), build
	// THIS call's coder toolset from the SAME pinned cfg and with THIS
	// call's context, so the per-call filters (CallOptions.DisableSubAgents,
	// ModelRole) decide the slice and the result is pinned to the call
	// instead of published onto the shared currentAgent. The old publisher
	// was ExecuteRun's per-run UpdateModels, whose SetTools overwrote the
	// ONE shared toolset every in-flight turn re-read at every step.
	if wantTools {
		if opts := callOptionsFrom(ctx); opts != nil {
			EnsureCallBuildScope(opts)
		}
		tools, err := p.PinCallTools(ctx, cfg)
		if err != nil {
			return nil, err
		}
		resolved.Tools = tools
	}

	return resolved, nil
}

func (p *modelsComponent) FinishCustomRoleResolve(ctx context.Context, cfg *config.Config, smartModel Model, selected config.SelectedModel, source string, wantTools bool) (*ResolvedOverrides, error) {
	return p.FinishCustomRoleResolveSnapshot(ctx, cfg, smartModel, selected, source, wantTools)
}

func (p *modelsComponent) ResolveSubAgentModelOverride(ctx context.Context, sessionID string) (*Model, error) {
	sess, err := p.host.sessions().Get(ctx, sessionID)
	if err != nil {
		return nil, fmt.Errorf("failed to load session %q: %w", sessionID, err)
	}
	if sess.WorkerModelID == "" {
		return nil, nil
	}
	cfg, _ := p.host.cfg().Snapshot()
	workerCfg := cfg.Models[config.SelectedModelTypeWorker]
	if workerCfg.Provider != sess.WorkerModelProvider || workerCfg.Model != sess.WorkerModelID {
		workerCfg.Think = false
		workerCfg.ReasoningEffort = ""
	}
	workerCfg.Provider = sess.WorkerModelProvider
	workerCfg.Model = sess.WorkerModelID
	if sess.WorkerModelReasoningEffort != "" {
		workerCfg.ReasoningEffort = sess.WorkerModelReasoningEffort
	}
	model, _, err := p.BuildModelsFromCfg(ctx, cfg, workerCfg, workerCfg, true)
	if err != nil {
		return nil, fmt.Errorf("failed to build session worker model override: %w", err)
	}
	return &model, nil
}

// resolveSessionSystemPrompt loads the per-session system prompt from the DB,
// building and persisting one on the fly when missing. Shared by runInternal
// and buildCall.
func (p *modelsComponent) ResolveSessionSystemPrompt(ctx context.Context, sessionID string) string {
	sess, err := p.host.sessions().Get(ctx, sessionID)
	if err != nil {
		return ""
	}
	if sess.SystemPrompt != "" {
		return sess.SystemPrompt
	}
	if p.host.prompt() == nil {
		return ""
	}

	// Resolve the session's model to use for prompt building.
	// Use the smart model since that's what the turn runs on.
	// wantTools=false: this path only needs the prompt, and the turn that
	// consumes it builds (and pins) its own toolset — building one here
	// would double the per-turn tool build for no effect.
	resolved, resolveErr := p.ResolveSessionModelsInternal(ctx, sessionID, false)
	if resolveErr != nil {
		slog.Warn("coordinator: failed to resolve models for system prompt", "sessionID", sessionID, "err", resolveErr)
		return ""
	}

	// Reuse the system prompt resolveSessionModels already built from its
	// OWN single pinned config snapshot (task #341, P1-1), instead of
	// rebuilding it here from a second, separately-timed live cfg read
	// (c.workerSubAgentActive() with no argument, and c.cfg.Config()
	// implicitly via prompt.Build's store). A reload landing between the
	// two builds could otherwise make this second build's WorkerAvailable
	// flag disagree with resolved.smart/resolved.promptPrefix, which were
	// pinned from an earlier generation.
	built := resolved.SystemPrompt
	if built == "" {
		return ""
	}
	if saveErr := p.host.sessions().UpdateSystemPrompt(ctx, sessionID, built); saveErr != nil {
		slog.Warn("coordinator: failed to save system prompt to session", "sessionID", sessionID, "err", saveErr)
	}
	return built
}

// applyModelOverrides merges explicit per-call model overrides onto the
// pinned config snapshot and rebuilds the full per-call snapshot (same
// shape as resolveSessionModels, cacheless — see the build note below).
func (p *modelsComponent) ApplyModelOverrides(ctx context.Context, sessionID string, smart, fast *ModelOverride) (*ResolvedOverrides, error) {
	// Atomically capture config and generation up front (task #341, P1-1) so
	// largeCfg/smallCfg below, the buildModelsFromCfg call further down, and
	// the provider/prompt reads at the end of this function all agree on one
	// generation. This function used to read Models[Smart]/Models[Fast] via
	// a live p.host.cfg().Config() call here and take a SEPARATE Snapshot() call
	// later just for buildModelsFromCfg's provider lookups — a reload
	// landing between the two could hand back a smart/fast model selection
	// from one generation built against provider config from another.
	cfg, _ := p.host.cfg().Snapshot()
	// The role-slot cascade needs the session's worker/reviewer/fast pins;
	// a failed load resolves no pins (the caller decides whether that is
	// fatal — the explicit overrides below still apply).
	sess := coresession.Session{}
	if sessionID != "" && WebModelPolicy(ctx) {
		if loaded, getErr := p.host.sessions().Get(ctx, sessionID); getErr == nil {
			sess = loaded
		}
	}
	smartCfg := cfg.Models[config.SelectedModelTypeSmart]
	fastCfg := cfg.Models[config.SelectedModelTypeFast]
	// Where each slot came from is recorded for heartbeat attribution;
	// the labels ride the returned snapshot.

	if smart != nil {
		if smartCfg.Provider != smart.Provider || smartCfg.Model != smart.Model {
			smartCfg.Think = false
			smartCfg.ReasoningEffort = ""
		}
		smartCfg.Provider = smart.Provider
		smartCfg.Model = smart.Model
		if smart.ReasoningEffort != "" {
			smartCfg.ReasoningEffort = smart.ReasoningEffort
		}
	}

	// D2 (plan §2.2) via the SHARED roleSlotOverride resolver: an omitted
	// smart override on a non-smart role run takes the role's session pin,
	// else the role's config slot, from the same pinned snapshot — the pin
	// tier applies here too, so a fast override riding along never buries
	// a worker pin (plan P1-2). roleReasoningEffortFrom carries the explicit
	// --effort of a non-smart role run onto the resolved slot (plan R6).
	roleSource := ""
	if smart == nil {
		role := callModelRole(ctx)
		if role == config.SelectedModelTypeSmart || role == "" {
			if effort := roleReasoningEffortFrom(ctx); effort != "" {
				smartCfg.ReasoningEffort = effort
			}
		}
		if role != config.SelectedModelTypeSmart && role != "" {
			if ovr, src, ok := roleSlotOverride(cfg, sess, role, roleReasoningEffortFrom(ctx)); ok {
				if smartCfg.Provider != ovr.Provider || smartCfg.Model != ovr.Model {
					smartCfg.Think = false
					smartCfg.ReasoningEffort = ""
				}
				smartCfg.Provider = ovr.Provider
				smartCfg.Model = ovr.Model
				smartCfg.ServiceTier = ovr.ServiceTier
				if ovr.ReasoningEffort != "" {
					smartCfg.ReasoningEffort = ovr.ReasoningEffort
				}
				roleSource = src
			}
		}
	}
	if fast != nil {
		if fastCfg.Provider != fast.Provider || fastCfg.Model != fast.Model {
			fastCfg.Think = false
			fastCfg.ReasoningEffort = ""
			fastCfg.ServiceTier = ""
		}
		fastCfg.Provider = fast.Provider
		fastCfg.Model = fast.Model
		if fast.ReasoningEffort != "" {
			fastCfg.ReasoningEffort = fast.ReasoningEffort
		}
		fastCfg.ServiceTier = cmp.Or(fast.ServiceTier, fastCfg.ServiceTier)
	}

	// Build models directly without using the cache — model overrides are
	// transient, per-run values that don't benefit from caching (each override
	// is unique to the caller's request), and the cache key pattern requires
	// the config generation which we'd need to recompute here. The cost of
	// building the fantasy.LanguageModel client is paid once per override use,
	// which is acceptable since overrides are explicitly opt-in per-call.
	// Reuse the cfg captured at the top of this function (task #341, P1-1)
	// instead of taking a second, separately-timed Snapshot() here.
	smartModel, fastModel, err := p.BuildModelsFromCfg(ctx, cfg, smartCfg, fastCfg, false)
	if err != nil {
		return nil, fmt.Errorf("failed to build override models: %w", err)
	}

	resolved := &ResolvedOverrides{Smart: smartModel, Fast: fastModel}
	resolved.SmartSource = callbeat.HbCallSource(smart != nil)
	resolved.FastSource = callbeat.HbCallSource(fast != nil)
	if roleSource != "" {
		resolved.SmartSource = roleSource
	}
	resolved.PersistSmartModel, resolved.PersistFastModel = sessionModelPersistenceFrom(ctx)

	if smartProviderCfg, ok := cfg.Providers.Get(smartModel.ModelCfg.Provider); ok {
		resolved.PromptPrefix = smartProviderCfg.SystemPromptPrefix
		resolved.ProviderCfg = smartProviderCfg
		if err := p.host.rejectScopedCallOnCLIProvider(ctx, "smart", smartProviderCfg); err != nil {
			return nil, err
		}
	}
	// Same worker-role rule as resolveSessionModelsInternal: a scoped
	// call's sub-agent spawns resolve through the Worker slot.
	if workerModelCfg, ok := cfg.Models[config.SelectedModelTypeWorker]; ok && workerModelCfg.Model != "" {
		if workerProviderCfg, ok := cfg.Providers.Get(workerModelCfg.Provider); ok {
			if err := p.host.rejectScopedCallOnCLIProvider(ctx, "worker", workerProviderCfg); err != nil {
				return nil, err
			}
		}
	}
	// workerSubAgentActive takes the SAME pinned cfg used for smartModel
	// above (task #341, P1-1) rather than re-reading p.host.cfg().Config() live.
	if p.host.prompt() != nil {
		newSystemPrompt, err := p.host.prompt().Build(ctx, smartModel.ModelCfg.Provider, smartModel.ModelCfg.Model, p.host.cfg(), cfg, p.WorkerSubAgentActiveForCall(ctx, cfg))
		if err != nil {
			slog.Error("applyModelOverrides: failed to rebuild system prompt", "err", err)
		} else {
			resolved.SystemPrompt = newSystemPrompt
			resolved.Orchestrator = p.WorkerSubAgentActiveForCall(ctx, cfg)
		}
	}
	// R3-1: pin the per-call coder toolset exactly like
	// resolveSessionModels does — built from the same pinned cfg and this
	// call's context, so RunWithOverrides' per-call policy decides the
	// slice instead of the shared agent state.
	tools, err := p.PinCallTools(ctx, cfg)
	if err != nil {
		return nil, err
	}
	resolved.Tools = tools
	return resolved, nil
}

func (p *modelsComponent) FinishCustomRoleResolveSnapshot(ctx context.Context, cfg *config.Config, smartModel Model, selected config.SelectedModel, source string, wantTools bool) (*ResolvedOverrides, error) {
	fastCfg := cfg.Models[config.SelectedModelTypeFast]
	if fastCfg.Provider == "" || fastCfg.Model == "" {
		fastCfg = selected
	}
	fastModel, _, err := p.BuildModelsFromCfg(ctx, cfg, fastCfg, fastCfg, true)
	if err != nil {
		return nil, fmt.Errorf("failed to build companion fast model: %w", err)
	}
	providerCfg, ok := cfg.Providers.Get(selected.Provider)
	if !ok {
		return nil, fmt.Errorf("custom role provider %s not configured", selected.Provider)
	}
	if err := p.host.rejectScopedCallOnCLIProvider(ctx, "smart", providerCfg); err != nil {
		return nil, err
	}
	resolved := &ResolvedOverrides{
		Smart:        smartModel,
		Fast:         fastModel,
		SmartSource:  source,
		FastSource:   callbeat.HbSourceSlotLive,
		ProviderCfg:  providerCfg,
		PromptPrefix: providerCfg.SystemPromptPrefix,
	}
	resolved.PersistSmartModel, resolved.PersistFastModel = sessionModelPersistenceFrom(ctx)
	if p.host.prompt() != nil {
		prompt, promptErr := p.host.prompt().Build(ctx, smartModel.ModelCfg.Provider, smartModel.ModelCfg.Model, p.host.cfg(), cfg, false)
		if promptErr != nil {
			slog.Error("resolveSessionModels: failed to build custom-role system prompt", "err", promptErr)
		} else {
			resolved.SystemPrompt = prompt
		}
	}
	resolved.Orchestrator = false
	if wantTools {
		if opts := callOptionsFrom(ctx); opts != nil {
			EnsureCallBuildScope(opts)
		}
		resolved.Tools, err = p.PinCallTools(ctx, cfg)
		if err != nil {
			return nil, err
		}
	}
	return resolved, nil
}

// workerSubAgentActiveForCall combines the per-call role, credentials and depth gates.
func (p *modelsComponent) WorkerSubAgentActiveForCall(ctx context.Context, cfg *config.Config) bool {
	if opts := callOptionsFrom(ctx); opts != nil && opts.RoleContract != nil && opts.RoleContract.Name != "" && !RequestedModelRole(opts.RoleContract.Name).Builtin() {
		return false
	}
	if remaining, err := p.host.maxAgentDepthFrom(ctx); err != nil || remaining == 0 {
		return false
	}
	if creds := p.host.callCredentialsFrom(ctx); creds != nil {
		if opts := callOptionsFrom(ctx); opts != nil && opts.ModelRole != "" && opts.ModelRole != config.SelectedModelTypeSmart {
			return false
		}
		if _, covered := creds.Models[RoleWorker]; covered {
			return true
		}
		workerModelCfg, ok := cfg.Models[config.SelectedModelTypeWorker]
		return ok && workerModelCfg.Model != ""
	}
	if opts := callOptionsFrom(ctx); opts != nil && opts.ModelRole != "" {
		if opts.ModelRole != config.SelectedModelTypeSmart {
			return false
		}
		workerModelCfg, ok := cfg.Models[config.SelectedModelTypeWorker]
		return ok && workerModelCfg.Model != ""
	}
	return p.WorkerSubAgentActive(cfg)
}

// workerSubAgentActive reports whether a Worker model is configured, for a
// call that names no model role (equivalent to smart). Callers reach it
// through WorkerSubAgentActiveForCall, which applies the role gate. That one
// predicate picks both the sub-agent's model and its tool set: a sub-agent
// that gets the Worker model but stays read-only, or vice versa, would defeat
// the point of the feature. isSubAgent must be checked by the caller first.
//
// cfg MUST be the same *config.Config the caller already pinned via
// Snapshot() for the rest of its build/resolve operation (task #341, P1-1).
// This method used to take no cfg argument and read c.cfg.Config() live
// instead — a torn read: buildAgentModels captured one generation via
// Snapshot() for the smart/fast/worker model lookups, then this method
// re-read Models[Worker] from whatever generation happened to be published
// at the moment it ran. A reload landing in between could hand back a
// worker slot from a DIFFERENT generation than the one buildAgentModels
// otherwise built from, up to and including a zero-value model or a
// provider lookup that no longer resolves. Threading the same *config.Config
// through closes that gap: every reader of "is worker active" within one
// resolve/build operation now agrees on exactly one generation.
func (p *modelsComponent) WorkerSubAgentActive(cfg *config.Config) bool {
	workerModelCfg, ok := cfg.Models[config.SelectedModelTypeWorker]
	return ok && workerModelCfg.Model != ""
}
