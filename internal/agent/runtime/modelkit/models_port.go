// Child-owned cohesive port for the models component moved out of
// internal/agent (package agent) into modelkit. Import direction: modelkit
// never imports package agent; the root coordinator implements Host through
// internal/agent/coordinator_models.go. Bodies of the moved component are
// byte-for-byte the originals except mechanical receiver/package/type
// qualification; the host adapter below mirrors the historical unexported
// host accessor names so moved bodies keep calling p.host.<name>() unchanged.
package modelkit

import (
	"context"
	"errors"
	"slices"
	"sync"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/prompt"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchflow"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/callbeat"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/config"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
)

// Host is the child-owned cohesive port (12 methods). The six coordinator
// build/cache operations and the cfg/sessions/prompt/currentAgent accessors
// ride Cfg/Sessions/Prompt/CurrentAgent/ModelState/CacheOps; the role-slot
// override, global context masking, distinct-toolset predicate, Exacto check
// and depth lookup are served by child-local pure adapters plus the
// CallCredentials/MaxAgentDepth port methods.
type Host interface {
	Cfg() *config.ConfigStore
	Sessions() coresession.Service
	Prompt() *prompt.Prompt
	CurrentAgent() SessionAgent
	ModelState() ModelState
	CacheOps() CacheOps
	BuildCredentialModel(ctx context.Context, cfg *config.Config, creds *CredentialSet, choice ModelChoice) (Model, config.ProviderConfig, error)
	BuildProvider(cfg *config.Config, providerCfg config.ProviderConfig, model config.SelectedModel, isSubAgent bool) (fantasy.Provider, error)
	BuildTools(ctx context.Context, cfg *config.Config, agent config.Agent, isSubAgent bool) ([]fantasy.AgentTool, error)
	RejectScopedCallOnCLIProvider(ctx context.Context, role string, providerCfg config.ProviderConfig) error
	CallCredentials(ctx context.Context) *CredentialSet
	MaxAgentDepth(ctx context.Context) (int, error)
}

// ModelState carries typed references to the coordinator-owned mutable state
// (locks, cache epoch, cache) plus the root test seams and the
// agent-owned depth-mask predicate, read live at each call so root-side
// package-var seam assignment keeps working unchanged.
type ModelState struct {
	CacheMu *sync.Mutex
	Epoch   *uint64
	Cache   *ModelPairCache
	// Root sentinel identities (coordinator.go originals), so moved bodies
	// return the very same error values as root coordinator paths.
	ErrCoderAgentNotConfigured         error
	ErrSmartModelNotSelected           error
	ErrFastModelNotSelected            error
	ErrSmartModelProviderNotConfigured error
	ErrFastModelProviderNotConfigured  error
	IsPersistedAgentDepthKey           func(any) bool
	UpdateModelsReadyGateSeam          func(context.Context, *agentcall.ReadyGate)
	PinCallToolsReadyGateSeam          func(*agentcall.ReadyGate)
}

// CacheOps bundles the three coordinator model-pair cache/build operations
// (legacy-key handling and locking stay in the root implementation).
type CacheOps interface {
	GetCachedModelPair(key ModelPairCacheKey) (CachedModelPair, bool, uint64)
	SetCachedModelPairIfCurrent(key ModelPairCacheKey, pair CachedModelPair, epoch uint64)
	BuildCachedModelPair(ctx context.Context, cfg *config.Config, smartCfg, fastCfg config.SelectedModel) (Model, Model, error)
}

// Child-side aliases/adapters to agentcall: every moved body keeps using the
// historical agent-local names, which the root already re-exports from
// agentcall (internal/agent/contract_bridge.go), so these aliases point at
// the same agentcall declarations.
type (
	Model                 = agentcall.Model
	ModelOverride         = agentcall.ModelOverride
	CallOptions           = agentcall.CallOptions
	SessionAgent          = agentcall.SessionAgent
	CredentialSet         = agentcall.CredentialSet
	ModelChoice           = agentcall.ModelChoice
	RequestedModelRole    = agentcall.RequestedModelRole
	readyGate             = agentcall.ReadyGate
	buildResourceScope    = agentcall.BuildResourceScope
	callOptionsContextKey = agentcall.CallOptionsContextKey
)

const (
	RoleSmart  = agentcall.RoleSmart
	RoleFast   = agentcall.RoleFast
	RoleWorker = agentcall.RoleWorker
)

func callOptionsFrom(ctx context.Context) *CallOptions { return agentcall.CallOptionsFrom(ctx) }

func WebModelPolicy(ctx context.Context) bool { return agentcall.WebModelPolicy(ctx) }

func withReadyGate(ctx context.Context, gate *readyGate) context.Context {
	return agentcall.WithReadyGate(ctx, gate)
}

func EnsureCallBuildScope(opts *CallOptions) *buildResourceScope {
	return agentcall.EnsureCallBuildScope(opts)
}

// callBuildScopeFrom returns the trusted call state's build-resource scope
// carried by ctx (nil for legacy contexts without per-call options). Tool
// construction registers its Construction releases in this scope.
func callBuildScopeFrom(ctx context.Context) *buildResourceScope {
	if opts := callOptionsFrom(ctx); opts != nil {
		return EnsureCallBuildScope(opts)
	}
	return nil
}

func roleReasoningEffortFrom(ctx context.Context) string {
	return agentcall.RoleReasoningEffortFrom(ctx)
}

func sessionModelPersistenceFrom(ctx context.Context) (smart, fast *coresession.ModelSlotUpdate) {
	return agentcall.SessionModelPersistenceFrom(ctx)
}

// callModelRole returns the model role this call was started with (--role),
// from the context's CallOptions. "" means no role override.
func callModelRole(ctx context.Context) config.SelectedModelType {
	opts := callOptionsFrom(ctx)
	if opts == nil {
		return ""
	}
	return opts.ModelRole
}

// CallModelRole is the package-level form of callModelRole, kept for the
// remaining root call sites (credentials.go, subagents_component.go) whose
// root wrapper is a one-line delegation into modelkit.
func CallModelRole(ctx context.Context) config.SelectedModelType { return callModelRole(ctx) }

// ErrScopedCallToolsUnavailable is the single source of the agent-exported
// sentinel (internal/agent/coordinator_models.go aliases it so the exported
// agent identity and errors.Is matching are preserved unchanged).
var ErrScopedCallToolsUnavailable = errors.New(
	"agent: failed to build this call's tool-shaping toolset (folder-scope/disk-provider/disable-sub-agents/model-role); refusing to fall back to the shared toolset")

// Root-sentinel field names on ModelState, one per unexported package-agent
// sentinel the moved bodies previously referenced. The ROOT error values are
// passed through so error identity matches the coordinator.go originals
// exactly; modelkit never declares duplicates of these sentinels.

// resolvedOverrides is what applyModelOverrides computed, captured so the
// caller can pin it onto the SessionAgentCall (task #265, P0-1).
//
// Without this, the sequence was: applyModelOverrides writes the resolved
// values into the SHARED agent, then runInternal reads them back out of that
// same shared agent a few dozen lines later, then the turn reads them AGAIN
// when it actually starts. Every one of those gaps is a window where another
// session's applyModelOverrides can land, and this fork's whole premise is N
// concurrent sessions. Returning the values means the caller never has to
// read them back.
type ResolvedOverrides struct {
	Smart Model
	Fast  Model
	// smartSource/fastSource are the heartbeat source labels decided where
	// the slots were resolved; runInternal attaches them to the turn ctx.
	SmartSource  string
	FastSource   string
	PromptPrefix string
	SystemPrompt string
	// orchestrator is the worker/orchestrator mode this snapshot's systemPrompt
	// AND tools were built in — the very bool workerSubAgentActiveForCall
	// returned for this same cfg. sessionPromptForCall
	// (coordinator_session_prompt.go) compares it against the rule 7 marker in
	// the session's stored prompt, so a session inherited from before a worker
	// was configured gets its prompt rebuilt instead of running a prompt that
	// contradicts its tool set (A24).
	Orchestrator bool
	// providerCfg is the smart model's provider config, resolved from the
	// SAME Snapshot()/Config() call that built `smart` above. Callers that
	// need provider options/credentials for this same model later in one
	// logical resolve/build operation (runInternal's 401 rebuildCall) MUST
	// read this field instead of taking their own, separately-timed
	// snapshot — otherwise a reload landing between "model resolved" and
	// "provider options computed" can mix a model from one config
	// generation with credentials/options from another (task #341, P1-1).
	// Zero-value (config.ProviderConfig{}) when the resolving path never
	// populated it (e.g. applyModelOverrides callers that don't need it);
	// always populated by resolveSessionModels.
	ProviderCfg config.ProviderConfig
	// tools is the coder toolset built from the SAME pinned config snapshot
	// and THIS call's context (R3-1): buildTools reads the per-call
	// CallOptions (DisableSubAgents, ModelRole) from the context, so the
	// slice is scoped to exactly one call. pin copies it onto the
	// SessionAgentCall so the turn consumes its own toolset at start and at
	// every PrepareStep instead of re-reading the shared currentAgent
	// tools, which a concurrent call's UpdateModels/buildTools used to
	// overwrite mid-turn. nil (coder agent unconfigured, build failed) =
	// pin nothing; the call falls back to the shared toolset exactly like a
	// legacy caller.
	Tools []fantasy.AgentTool
	// Explicit ExecuteRun model-slot writes, applied only after the session
	// agent owns the inter-process lock.
	PersistSmartModel *coresession.ModelSlotUpdate
	PersistFastModel  *coresession.ModelSlotUpdate
}

// modelsHost mirrors the historical unexported host accessor names so every
// moved body keeps its p.host.<name>() call sites byte-for-byte.
type modelsHost struct{ port Host }

func (h modelsHost) cfg() *config.ConfigStore      { return h.port.Cfg() }
func (h modelsHost) sessions() coresession.Service { return h.port.Sessions() }
func (h modelsHost) prompt() *prompt.Prompt        { return h.port.Prompt() }
func (h modelsHost) currentAgent() SessionAgent    { return h.port.CurrentAgent() }

func (h modelsHost) modelCacheMu() *sync.Mutex { return h.port.ModelState().CacheMu }

func (h modelsHost) bumpModelCacheEpoch() { *h.port.ModelState().Epoch++ }

func (h modelsHost) modelCache() ModelPairCache {
	if c := h.port.ModelState().Cache; c != nil {
		return *c
	}
	return nil
}

// Child-local sentinel accessors: each returns the ROOT error value passed
// through ModelState, preserving the coordinator.go error identities.
func (h modelsHost) errCoderAgentNotConfigured() error {
	return h.port.ModelState().ErrCoderAgentNotConfigured
}

func (h modelsHost) errSmartModelNotSelected() error {
	return h.port.ModelState().ErrSmartModelNotSelected
}

func (h modelsHost) errFastModelNotSelected() error {
	return h.port.ModelState().ErrFastModelNotSelected
}

func (h modelsHost) errSmartModelProviderNotConfigured() error {
	return h.port.ModelState().ErrSmartModelProviderNotConfigured
}

func (h modelsHost) errFastModelProviderNotConfigured() error {
	return h.port.ModelState().ErrFastModelProviderNotConfigured
}

func (h modelsHost) getCachedModelPair(key ModelPairCacheKey) (CachedModelPair, bool, uint64) {
	return h.port.CacheOps().GetCachedModelPair(key)
}

func (h modelsHost) buildCachedModelPair(ctx context.Context, cfg *config.Config, smartCfg, fastCfg config.SelectedModel) (Model, Model, error) {
	return h.port.CacheOps().BuildCachedModelPair(ctx, cfg, smartCfg, fastCfg)
}

func (h modelsHost) setCachedModelPairIfCurrent(key ModelPairCacheKey, pair CachedModelPair, epoch uint64) {
	h.port.CacheOps().SetCachedModelPairIfCurrent(key, pair, epoch)
}

func (h modelsHost) buildCredentialModel(ctx context.Context, cfg *config.Config, creds *CredentialSet, choice ModelChoice) (Model, config.ProviderConfig, error) {
	return h.port.BuildCredentialModel(ctx, cfg, creds, choice)
}

func (h modelsHost) buildProvider(cfg *config.Config, providerCfg config.ProviderConfig, model config.SelectedModel, isSubAgent bool) (fantasy.Provider, error) {
	return h.port.BuildProvider(cfg, providerCfg, model, isSubAgent)
}

func (h modelsHost) buildTools(ctx context.Context, cfg *config.Config, agent config.Agent, isSubAgent bool) ([]fantasy.AgentTool, error) {
	return h.port.BuildTools(ctx, cfg, agent, isSubAgent)
}

func (h modelsHost) rejectScopedCallOnCLIProvider(ctx context.Context, role string, providerCfg config.ProviderConfig) error {
	return h.port.RejectScopedCallOnCLIProvider(ctx, role, providerCfg)
}

func (h modelsHost) callCredentialsFrom(ctx context.Context) *CredentialSet {
	return h.port.CallCredentials(ctx)
}

func (h modelsHost) maxAgentDepthFrom(ctx context.Context) (int, error) {
	return h.port.MaxAgentDepth(ctx)
}

func (h modelsHost) isPersistedAgentDepthKey(key any) bool {
	if f := h.port.ModelState().IsPersistedAgentDepthKey; f != nil {
		return f(key)
	}
	return false
}

func (h modelsHost) updateModelsReadyGateSeam() func(context.Context, *agentcall.ReadyGate) {
	return h.port.ModelState().UpdateModelsReadyGateSeam
}

func (h modelsHost) pinCallToolsReadyGateSeam() func(*agentcall.ReadyGate) {
	return h.port.ModelState().PinCallToolsReadyGateSeam
}

// ModelsComponent is the moved models component; modelsComponent keeps the
// historical receiver name used by the moved bodies.
type ModelsComponent = modelsComponent

type modelsComponent struct{ host modelsHost }

func NewModelsComponent(port Host) *modelsComponent {
	return &modelsComponent{host: modelsHost{port: port}}
}

// roleSlotConfigModel returns the role's config slot (fast/worker/reviewer)
// from cfg. "" and smart never resolve through a role slot, and a missing
// slot key or an empty Model is "not configured" — the caller decides
// whether that is an error or a fall-through.
func roleSlotConfigModel(cfg *config.Config, role config.SelectedModelType) (config.SelectedModel, bool) {
	if role == "" || role == config.SelectedModelTypeSmart {
		return config.SelectedModel{}, false
	}
	sel, ok := cfg.Models[role]
	if !ok || sel.Model == "" {
		return config.SelectedModel{}, false
	}
	return sel, true
}

// roleSlotOverride is THE role-derived smart override resolver, shared by
// resolveSessionModelsInternal and applyModelOverrides (plan D2): the
// role's session pin wins, else the role's live config slot. roleEffort
// (the explicit --effort of a non-smart role run, plan R6) is applied to
// the resolved slot for THIS call and is never persisted — the role model
// itself is not persisted either. ""/smart roles, and a role with neither
// tier configured, return ok=false. The string result is the heartbeat
// source label for the resolved slot.
func roleSlotOverride(cfg *config.Config, sess coresession.Session, role config.SelectedModelType, roleEffort string) (*ModelOverride, string, bool) {
	if role == config.SelectedModelTypeSmart || role == "" {
		return nil, "", false
	}
	var sel config.SelectedModel
	source := callbeat.HbSourceSlotStart
	switch {
	case role == config.SelectedModelTypeFast && sess.FastModelID != "":
		sel = config.SelectedModel{Provider: sess.FastModelProvider, Model: sess.FastModelID, ReasoningEffort: sess.FastModelReasoningEffort}
		source = callbeat.HbSourceSessionOverride
	case role == config.SelectedModelTypeWorker && sess.WorkerModelID != "":
		sel = config.SelectedModel{Provider: sess.WorkerModelProvider, Model: sess.WorkerModelID, ReasoningEffort: sess.WorkerModelReasoningEffort}
		source = callbeat.HbSourceSessionOverride
	case role == config.SelectedModelTypeReviewer && sess.ReviewerModelID != "":
		sel = config.SelectedModel{Provider: sess.ReviewerModelProvider, Model: sess.ReviewerModelID, ReasoningEffort: sess.ReviewerModelReasoningEffort}
		source = callbeat.HbSourceSessionOverride
	default:
		slot, ok := roleSlotConfigModel(cfg, role)
		if !ok {
			return nil, "", false
		}
		sel = slot
	}
	if roleEffort != "" {
		sel.ReasoningEffort = roleEffort
	}
	return &ModelOverride{Provider: sel.Provider, Model: sel.Model, ReasoningEffort: sel.ReasoningEffort, ServiceTier: sel.ServiceTier}, source, true
}

// isExactoSupported mirrors the package-agent predicate
// (internal/agent/coordinator_providers.go): a pure model-id allow-list for
// OpenRouter's Exacto routing, kept byte-identical so both copies can never
// disagree on which ids are supported.
func isExactoSupported(modelID string) bool {
	supportedModels := []string{
		"moonshotai/kimi-k2-0905",
		"deepseek/deepseek-v3.1-terminus",
		"z-ai/glm-4.6",
		"openai/gpt-oss-120b",
		"qwen/qwen3-coder",
	}
	return slices.Contains(supportedModels, modelID)
}

// scopedCallOptionsRequireDistinctTools is scopedCallToolsRequired's
// struct-based form, usable before a CallOptions has been attached to a
// context (RunSessionAgentCall inspects the durable call's CallOptions
// directly, ahead of calling WithCallOptions).
func scopedCallOptionsRequireDistinctTools(opts *CallOptions) bool {
	return opts != nil && (opts.FolderScope != nil || tools.HasDiskProvider(opts.DiskProvider) ||
		opts.DisableSubAgents || opts.ModelRole != "" || (opts.AgentDepthSet && opts.MaxAgentDepth == 0) ||
		opts.RoleContract != nil)
}

// ScopedCallOptionsRequireDistinctTools is the package-level form of the
// predicate above, kept for the remaining root call site
// (coordinator_run_queue_call.go) whose root wrapper is a one-line
// delegation into modelkit.
func ScopedCallOptionsRequireDistinctTools(opts *CallOptions) bool {
	return scopedCallOptionsRequireDistinctTools(opts)
}

// scopedCallToolsRequired reports whether ctx carries per-call options that
// make a failed pinCallTools build unsafe to silently fall back from (R5-1;
// widened R6-3). The depth gate reaches the agent-owned depth context
// through the port (MaxAgentDepth); the rest is the shared predicate above.
func (p *modelsComponent) scopedCallToolsRequired(ctx context.Context) bool {
	remaining, err := p.host.maxAgentDepthFrom(ctx)
	return err != nil || remaining == 0 || scopedCallOptionsRequireDistinctTools(callOptionsFrom(ctx))
}

// withoutCallOptions returns ctx with any per-call CallOptions removed, so
// downstream builds cannot consume a caller's per-call policy (R3-1).
// UpdateModels is a GLOBAL refresh (config reloads, credential refreshes)
// and must publish only global state even when the caller's context — e.g.
// runWithUnauthorizedRetry's 401-rebuild ctx — carries CallOptions.
func (p *modelsComponent) withoutCallOptions(ctx context.Context) context.Context {
	return WithoutCallOptions(ctx, p.host.isPersistedAgentDepthKey)
}

// WithoutCallOptions is the package-level form of
// modelsComponent.withoutCallOptions for callers without a Host: the root
// package's tests and the prompt-rendering tests exercise the same masking
// semantics through it (the root wrapper supplies
// delegation.IsPersistedAgentDepthKey, since delegation imports modelkit
// and cannot be imported here).
func WithoutCallOptions(ctx context.Context, isPersistedAgentDepthKey func(any) bool) context.Context {
	// The mirrored prompt-side scope flag must go with the CallOptions:
	// a stale true here would render the global refresh's sub-builds
	// (an embedded agent tool's prompt, for instance) from a caller's
	// per-call scope, exactly what this function exists to prevent.
	return prompt.WithFolderScoped(
		context.WithValue(batchflow.GlobalQuestionContext{
			Context: ctx,
			// persistedAgentDepthContextKey is agent-owned; the batchflow
			// mask covers only the runtime/batch question keys.
			Foreign: func(key any) bool {
				return isPersistedAgentDepthKey(key)
			},
		}, callOptionsContextKey{}, (*CallOptions)(nil)),
		false)
}
