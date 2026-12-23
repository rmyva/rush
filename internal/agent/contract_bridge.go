// Opt-in default deadline for background bash/run_command jobs that pass no
// explicit timeout: resolved from config + per-call CallOptions, mirroring
// supervision.go's resolveSupervisionConfig precedence.
// Contract seam for the SA1 lane of the agent split (design
// docs/plans/2026-11-15-sprint0-split-agent.md §2.3/§3.1): the call
// contract lives in agentcall (a leaf that imports nothing from package
// agent); this file re-exports it under the historical agent names until
// the DM8 lane requalifies the importers.
package agent

import (
	"context"
	"io"

	"charm.land/fantasy"

	"github.com/PHPCraftdream/rush/internal/agent/prompt"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchadapter/delegation"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/turnstep"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/wakectl"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/config"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// create выполняет SQL вне mutex; результат принимается только той же era.
func (c *coordinator) armAwait(ctx context.Context, sid string, all bool, create func() (string, error)) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	era, old := c.arb.BeginAwait(sid, all)
	if era == nil {
		return "", errAwaitSuperseded
	}
	c.cancelAwaitTimer(sid, old)
	id := ""
	if create != nil {
		var err error
		id, err = create()
		if err != nil {
			c.arb.AbortAwait(sid, era)
			c.cancelAwaitTimer(sid, id)
			return "", err
		}
	}
	if err := ctx.Err(); err != nil {
		c.arb.AbortAwait(sid, era)
		c.cancelAwaitTimer(sid, id)
		return "", err
	}
	if !c.arb.InstallAwait(sid, era, id) {
		c.cancelAwaitTimer(sid, id)
		return "", errAwaitSuperseded
	}
	return id, nil
}

// Type aliases: the contract declarations now live in agentcall; every
// agent-qualified name keeps working unchanged (design §2.7; importers are
// requalified in DM8, not here).
type (
	Coordinator             = agentcall.Coordinator
	SessionAgent            = agentcall.SessionAgent
	SessionAgentCall        = agentcall.SessionAgentCall
	Model                   = agentcall.Model
	ModelOverride           = agentcall.ModelOverride
	AwaitingAnswerError     = agentcall.AwaitingAnswerError
	CallOptions             = agentcall.CallOptions
	RequestedModelRole      = agentcall.RequestedModelRole
	ProviderType            = agentcall.ProviderType
	Role                    = agentcall.Role
	Credential              = agentcall.Credential
	CredentialModel         = agentcall.CredentialModel
	CredentialSet           = agentcall.CredentialSet
	ModelChoice             = agentcall.ModelChoice
	SummarizeSnapshot       = agentcall.SummarizeSnapshot
	ErrCallAlreadyAttempted = agentcall.ErrCallAlreadyAttempted
	// aliases under the historical unexported names for the staying
	// package-agent code
	readyGate                 = agentcall.ReadyGate
	buildResourceScope        = agentcall.BuildResourceScope
	codexRecoveryState        = agentcall.CodexRecoveryState
	batchChildQuestionState   = agentcall.BatchChildQuestionState
	batchAgentQuestionBinding = agentcall.BatchAgentQuestionBinding
)

const (
	DefaultSessionName    = agentcall.DefaultSessionName
	DefaultCancelAllGrace = agentcall.DefaultCancelAllGrace

	awaitingAnswerStoppedTitle = agentcall.AwaitingAnswerStoppedTitle

	RoleSmart    = agentcall.RoleSmart
	RoleFast     = agentcall.RoleFast
	RoleWorker   = agentcall.RoleWorker
	RoleReviewer = agentcall.RoleReviewer

	ProviderTypeOpenAI       = agentcall.ProviderTypeOpenAI
	ProviderTypeOpenAICompat = agentcall.ProviderTypeOpenAICompat
	ProviderTypeOpenRouter   = agentcall.ProviderTypeOpenRouter
	ProviderTypeAnthropic    = agentcall.ProviderTypeAnthropic
	ProviderTypeGoogle       = agentcall.ProviderTypeGoogle
	ProviderTypeGoogleVertex = agentcall.ProviderTypeGoogleVertex
	ProviderTypeAzure        = agentcall.ProviderTypeAzure
	ProviderTypeBedrock      = agentcall.ProviderTypeBedrock
	ProviderTypeVercel       = agentcall.ProviderTypeVercel
)

var (
	ErrRequestCancelled      = agentcall.ErrRequestCancelled
	ErrSessionBusy           = agentcall.ErrSessionBusy
	ErrEmptyPrompt           = agentcall.ErrEmptyPrompt
	ErrSessionMissing        = agentcall.ErrSessionMissing
	ErrAgentShuttingDown     = agentcall.ErrAgentShuttingDown
	ErrTurnStalled           = agentcall.ErrTurnStalled
	ErrAgentRoleInvalid      = agentcall.ErrAgentRoleInvalid
	ErrAgentRoleUnconfigured = agentcall.ErrAgentRoleUnconfigured
	ErrAgentRoleMismatch     = agentcall.ErrAgentRoleMismatch
	// unexported names the staying code compares against; same error values
	// as the agentcall sentinels, so errors.Is behavior is unchanged
	errAwaitingAnswer = agentcall.ErrAwaitingAnswer
	userAgent         = agentcall.UserAgent

	ErrCallOptionsSpecVersionUnsupported = agentcall.ErrCallOptionsSpecVersionUnsupported
)

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func WebModelPolicy(ctx context.Context) bool { return agentcall.WebModelPolicy(ctx) }

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func WithCallOptions(ctx context.Context, o *CallOptions) context.Context {
	return agentcall.WithCallOptions(ctx, o)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func callOptionsFrom(ctx context.Context) *CallOptions { return agentcall.CallOptionsFrom(ctx) }

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func EnsureCallBuildScope(opts *CallOptions) *buildResourceScope {
	return agentcall.EnsureCallBuildScope(opts)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func newBuildResourceScope() *buildResourceScope { return agentcall.NewBuildResourceScope() }

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func WithRateLimitNotifySink(ctx context.Context, w io.Writer) context.Context {
	return agentcall.WithRateLimitNotifySink(ctx, w)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func RateLimitNotifySinkFrom(ctx context.Context) io.Writer {
	return agentcall.RateLimitNotifySinkFrom(ctx)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func WithSessionModelPersistence(ctx context.Context, smart, fast *session.ModelSlotUpdate) context.Context {
	return agentcall.WithSessionModelPersistence(ctx, smart, fast)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func WithRoleReasoningEffort(ctx context.Context, effort string) context.Context {
	return agentcall.WithRoleReasoningEffort(ctx, effort)
}

// WithRunModelOverrides also sends the run's model flags to delegations.
func WithRunModelOverrides(ctx context.Context, runRole config.SelectedModelType, fastEffort string, smart, fast *ModelOverride) context.Context {
	return agentcall.WithRunModelOverrides(ctx, runRole, fastEffort, smart, fast)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func WithModelOverrides(ctx context.Context, smart, fast *ModelOverride) context.Context {
	return agentcall.WithModelOverrides(ctx, smart, fast)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func WithFolderScopeSpec(ctx context.Context, spec *permission.FolderScopeSpec) context.Context {
	return agentcall.WithFolderScopeSpec(ctx, spec)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func WithRunAllowlist(ctx context.Context, a *permission.RunAllowlist) context.Context {
	return agentcall.WithRunAllowlist(ctx, a)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func WithRunAllowlistSpec(ctx context.Context, spec *permission.RunAllowlistSpec) context.Context {
	return agentcall.WithRunAllowlistSpec(ctx, spec)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func withReadyGate(ctx context.Context, gate *readyGate) context.Context {
	return agentcall.WithReadyGate(ctx, gate)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func readyGateFor(ctx context.Context, fallback *readyGate) *readyGate {
	return agentcall.ReadyGateFor(ctx, fallback)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func AwaitingAnswerGuidance(question string, options []string, sessionID string, role string) string {
	return agentcall.AwaitingAnswerGuidance(question, options, sessionID, role)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func awaitingAnswerGuidance(question string, options []string, sessionID string, role string, windowsShell bool) string {
	return agentcall.AwaitingAnswerGuidanceShell(question, options, sessionID, role, windowsShell)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func quoteResumeSessionID(sessionID string, windowsShell bool) (string, bool) {
	return agentcall.QuoteResumeSessionID(sessionID, windowsShell)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func ToSessionAgentCallData(call SessionAgentCall) session.SessionAgentCallData {
	return agentcall.ToSessionAgentCallData(call)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func FromSessionAgentCallData(callData session.SessionAgentCallData) (SessionAgentCall, error) {
	return agentcall.FromSessionAgentCallData(callData)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func BuildSessionExecutionRequirement(bindingID, owner string, epoch int64, folderScopeSpec *permission.FolderScopeSpec, runAllowlistSpec permission.RunAllowlistSpec, opts *CallOptions) *session.SessionExecutionRequirement {
	return agentcall.BuildSessionExecutionRequirement(bindingID, owner, epoch, folderScopeSpec, runAllowlistSpec, opts)
}

// ownDeferredCallScope copies trusted per-call options for a deferred call
// and gives that copy a fresh build-resource scope. The binding handle stays
// borrowed and immutable; the caller's options are never modified.
func ownDeferredCallScope(ctx context.Context) (context.Context, *buildResourceScope) {
	opts := callOptionsFrom(ctx)
	if opts == nil {
		return ctx, nil
	}
	owned := *opts
	owned.BuildScope = newBuildResourceScope()
	return WithCallOptions(ctx, &owned), owned.BuildScope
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

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func folderScopeSpecFrom(ctx context.Context) *permission.FolderScopeSpec {
	return agentcall.FolderScopeSpecFrom(ctx)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func runAllowlistFrom(ctx context.Context) *permission.RunAllowlist {
	return agentcall.RunAllowlistFrom(ctx)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func runAllowlistSpecFrom(ctx context.Context) *permission.RunAllowlistSpec {
	return agentcall.RunAllowlistSpecFrom(ctx)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func modelOverridesFrom(ctx context.Context) (smart, fast *ModelOverride) {
	return agentcall.ModelOverridesFrom(ctx)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func sessionModelPersistenceFrom(ctx context.Context) (smart, fast *session.ModelSlotUpdate) {
	return agentcall.SessionModelPersistenceFrom(ctx)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func roleReasoningEffortFrom(ctx context.Context) string {
	return agentcall.RoleReasoningEffortFrom(ctx)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func inheritWebPolicyCallOptions(ctx context.Context) *CallOptions {
	return agentcall.InheritWebPolicyCallOptions(ctx)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func awaitingAnswerStoppedFinishText(err error, role string) (msg, details string) {
	return agentcall.AwaitingAnswerStoppedFinishText(err, role)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func fromSessionFolderScopeSpec(spec *session.FolderScopeSpec) *permission.FolderScopeSpec {
	return agentcall.FromSessionFolderScopeSpec(spec)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func toSessionFolderScopeSpec(spec *permission.FolderScopeSpec) *session.FolderScopeSpec {
	return agentcall.ToSessionFolderScopeSpec(spec)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func fromSessionRunAllowlistSpec(spec *session.RunAllowlistSpec) *permission.RunAllowlistSpec {
	return agentcall.FromSessionRunAllowlistSpec(spec)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func toSessionRunAllowlistSpec(spec *permission.RunAllowlistSpec) *session.RunAllowlistSpec {
	return agentcall.ToSessionRunAllowlistSpec(spec)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func toSessionModelCfg(cfg config.SelectedModel) session.ModelCfg {
	return agentcall.ToSessionModelCfg(cfg)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func fromSessionModelCfg(cfg session.ModelCfg) config.SelectedModel {
	return agentcall.FromSessionModelCfg(cfg)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func toSessionModelSlotUpdate(update *session.ModelSlotUpdate) *session.ModelSlotUpdate {
	return agentcall.ToSessionModelSlotUpdate(update)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func toSessionCallOptionsSpec(o *CallOptions) *session.CallOptionsSpec {
	return agentcall.ToSessionCallOptionsSpec(o)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func fromSessionCallOptionsSpec(spec *session.CallOptionsSpec) (*CallOptions, error) {
	return agentcall.FromSessionCallOptionsSpec(spec)
}

// aliases under the historical unexported names for the staying package-agent code
type callOptionsContextKey = agentcall.CallOptionsContextKey

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func subAgentQuestionText(childSessionID string, ae *AwaitingAnswerError) string {
	return agentcall.SubAgentQuestionText(childSessionID, ae)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func subAgentQuestionWithPreamble(preamble, frame string) string {
	return agentcall.SubAgentQuestionWithPreamble(preamble, frame)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func subAgentQuestionFromFinish(childSessionID string, fp *message.Finish) (string, bool) {
	return agentcall.SubAgentQuestionFromFinish(childSessionID, fp)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func subAgentQuestionBlockFromFinish(fp *message.Finish) (string, bool) {
	return agentcall.SubAgentQuestionBlockFromFinish(fp)
}

// thin delegate to agentcall (name kept for staying/external callers; requalified in DM8).
func diskRequirementForCall(call SessionAgentCall) *session.SessionExecutionRequirement {
	return agentcall.DiskRequirementForCall(call)
}

func WithAdmissionSetup(ctx context.Context, fn func(context.Context) error) context.Context {
	return turnstep.WithAdmissionSetup(ctx, fn)
}

func admissionSetupFrom(ctx context.Context) func(context.Context) error {
	return turnstep.AdmissionSetupFrom(ctx)
}

// ResolveRoleContract validates and snapshots an exact configured role at admission.
func ResolveRoleContract(cfg *config.Config, name string, inherited *session.RoleContract) (*session.RoleContract, error) {
	return modelkit.ResolveRoleContract(cfg, name, inherited)
}

// Compatibility ports for batch callers that remain in the root package.
func inheritedRoleCeilings(parent *session.RoleContract) ([][]string, error) {
	return modelkit.InheritedRoleCeilings(parent)
}

func cloneRoleContractForCall(contract *session.RoleContract) *session.RoleContract {
	return agentcall.CloneRoleContractForCall(contract)
}

func roleContractAllowsTool(contract *session.RoleContract, name string) bool {
	return modelkit.RoleContractAllowsTool(contract, name)
}

// WithSelectedRoleContract transports a batch-admitted immutable role choice.
func WithSelectedRoleContract(ctx context.Context, contract *session.RoleContract) context.Context {
	return modelkit.WithSelectedRoleContract(ctx, contract)
}

// WithCallRoleContract transports a detached immutable role snapshot through a call context.
func WithCallRoleContract(ctx context.Context, contract *session.RoleContract) context.Context {
	return modelkit.WithCallRoleContract(ctx, contract)
}

// WithRoleContractCopy returns options with a detached contract and the original execution policy.
func WithRoleContractCopy(opts *CallOptions, contract *session.RoleContract) *CallOptions {
	return modelkit.WithRoleContractCopy(opts, contract)
}

type SessionWakeDispatcher interface {
	WakeSession(context.Context, string, bool) error
}

func DispatchSessionWake(ctx context.Context, c Coordinator, owner string) error {
	return wakectl.DispatchSessionWake(ctx, c, owner)
}

func (c *coordinator) WakeSession(ctx context.Context, owner string, fact bool) error {
	return c.wakeSession(ctx, owner, fact)
}

// ---- models component: root coordinator-facing surface ----
// internal/agent/coordinator_models.go was removed; the model algorithms
// live in internal/agent/runtime/modelkit (models_port.go / models_resolve.go
// / models_build.go). What stays in the root is exactly the
// coordinator-facing surface: the root adapter preserving the historical
// unexported method names used across package agent, the Host
// implementation (root-supplied deps, since delegation imports modelkit),
// the root resolvedOverrides + pin (root APIs including credentials.go
// consume them), and the per-session model-pair cache ops (lock/epoch/
// legacy-key behavior stays in the root). Pure code move from
// coordinator_models.go — bodies unchanged; the long per-declaration doc
// comments now live with the moved child implementations.

// Per-session model resolution: override snapshots, pinning, and the
// model-pair cache. Extracted from coordinator.go — pure code move,
// bodies unchanged.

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
type resolvedOverrides struct {
	smart Model
	fast  Model
	// smartSource/fastSource are the heartbeat source labels decided where
	// the slots were resolved; runInternal attaches them to the turn ctx.
	smartSource  string
	fastSource   string
	promptPrefix string
	systemPrompt string
	// orchestrator is the worker/orchestrator mode this snapshot's systemPrompt
	// AND tools were built in — the very bool workerSubAgentActiveForCall
	// returned for this same cfg. sessionPromptForCall
	// (coordinator_session_prompt.go) compares it against the rule 7 marker in
	// the session's stored prompt, so a session inherited from before a worker
	// was configured gets its prompt rebuilt instead of running a prompt that
	// contradicts its tool set (A24).
	orchestrator bool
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
	providerCfg config.ProviderConfig
	// credentials is non-nil when this snapshot was resolved from a
	// per-call CredentialSet (RunWithCredentials) instead of session
	// DB/config state. runInternal's 401 rebuild re-resolves through the
	// SAME credentials so a rejected tenant key can never retry the turn
	// on the operator's configured provider.
	credentials *CredentialSet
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
	tools []fantasy.AgentTool
	// Explicit ExecuteRun model-slot writes, applied only after the session
	// agent owns the inter-process lock.
	persistSmartModel *session.ModelSlotUpdate
	persistFastModel  *session.ModelSlotUpdate
}

// pin copies the resolved values onto a call so the turn runs on them
// regardless of what another session does to the shared agent meanwhile.
// nil receiver = no overrides were applied, so nothing to pin — the call
// keeps whatever runInternal/buildCall already put there.
func (r *resolvedOverrides) pin(call *SessionAgentCall) {
	if r == nil {
		return
	}
	smart, fast := r.smart, r.fast
	call.SmartModel = &smart
	call.FastModel = &fast
	if r.promptPrefix != "" {
		prefix := r.promptPrefix
		call.SystemPromptPrefix = &prefix
	}
	if r.systemPrompt != "" {
		prompt := r.systemPrompt
		call.SystemPrompt = &prompt
	}
	if r.tools != nil {
		call.Tools = r.tools
	}
	call.PersistSmartModel = r.persistSmartModel
	call.PersistFastModel = r.persistFastModel
}

// The coordinator wrappers below preserve the historical unexported method
// names used across package agent; each is a one-line delegation into the
// modelkit component, whose moved implementations (and their full doc
// comments) live in models_resolve.go / models_build.go.

func (c *coordinator) resolveSessionModels(ctx context.Context, sessionID string) (*resolvedOverrides, error) {
	return newModelsComponent(c).resolveSessionModels(ctx, sessionID)
}

func (c *coordinator) resolveSessionModelsInternal(ctx context.Context, sessionID string, wantTools bool) (*resolvedOverrides, error) {
	return newModelsComponent(c).resolveSessionModelsInternal(ctx, sessionID, wantTools)
}

func (c *coordinator) finishCustomRoleResolve(ctx context.Context, cfg *config.Config, smartModel Model, selected config.SelectedModel, source string, wantTools bool) (*resolvedOverrides, error) {
	return newModelsComponent(c).finishCustomRoleResolve(ctx, cfg, smartModel, selected, source, wantTools)
}

func (c *coordinator) resolveSubAgentModelOverride(ctx context.Context, sessionID string) (*Model, error) {
	return newModelsComponent(c).resolveSubAgentModelOverride(ctx, sessionID)
}

func (c *coordinator) applyModelOverrides(ctx context.Context, sessionID string, smart, fast *ModelOverride) (*resolvedOverrides, error) {
	return newModelsComponent(c).applyModelOverrides(ctx, sessionID, smart, fast)
}

// resolveSessionSystemPrompt loads the per-session system prompt from the
// DB, building and persisting one on the fly when missing. Shared by
// runInternal and buildCall (sessionStateHost callers via coordinator_wake.go).
func (c *coordinator) resolveSessionSystemPrompt(ctx context.Context, sessionID string) string {
	return newModelsComponent(c).resolveSessionSystemPrompt(ctx, sessionID)
}

// TODO: when we support multiple agents we need to change this so that we pass in the agent specific model config
func (c *coordinator) buildAgentModels(ctx context.Context, isSubAgent bool) (Model, Model, error) {
	return newModelsComponent(c).buildAgentModels(ctx, isSubAgent)
}

func (c *coordinator) buildAgentModelsFromCfg(ctx context.Context, cfg *config.Config, isSubAgent bool) (Model, Model, error) {
	return newModelsComponent(c).buildAgentModelsFromCfg(ctx, cfg, isSubAgent)
}

func (c *coordinator) buildRoleContractModels(ctx context.Context, cfg *config.Config, contract *session.RoleContract) (Model, Model, error) {
	return newModelsComponent(c).buildRoleContractModels(ctx, cfg, contract)
}

func (c *coordinator) BuildModelsFromCfg(ctx context.Context, cfg *config.Config, smart, fast config.SelectedModel, subAgent bool) (Model, Model, error) {
	return c.buildModelsFromCfg(ctx, cfg, smart, fast, subAgent)
}

func (c *coordinator) buildModelsFromCfg(ctx context.Context, cfg *config.Config, smartModelCfg, fastModelCfg config.SelectedModel, isSubAgent bool) (Model, Model, error) {
	return newModelsComponent(c).buildModelsFromCfg(ctx, cfg, smartModelCfg, fastModelCfg, isSubAgent)
}

func (c *coordinator) Model() Model { return newModelsComponent(c).Model() }

func (c *coordinator) UpdateModels(ctx context.Context) error {
	return newModelsComponent(c).UpdateModels(ctx)
}

func (c *coordinator) clearModelCache() { newModelsComponent(c).clearModelCache() }

func (c *coordinator) pinCallTools(ctx context.Context, cfg *config.Config) ([]fantasy.AgentTool, error) {
	return newModelsComponent(c).pinCallTools(ctx, cfg)
}

func (c *coordinator) workerSubAgentActiveForCall(ctx context.Context, cfg *config.Config) bool {
	return newModelsComponent(c).workerSubAgentActiveForCall(ctx, cfg)
}

func (c *coordinator) workerSubAgentActive(cfg *config.Config) bool {
	return newModelsComponent(c).workerSubAgentActive(cfg)
}

func (c *coordinator) refreshDrainModel(ctx context.Context, role config.SelectedModelType) (Model, config.ProviderConfig, bool) {
	return newModelsComponent(c).refreshDrainModel(ctx, role)
}

// refreshSubAgentSlotModel re-resolves the slot-built sub-agent model from
// the live config snapshot at dispatch time. It always rebuilds effective
// settings even when provider and model identifiers are unchanged.
func (c *coordinator) refreshSubAgentSlotModel(ctx context.Context, cfg *config.Config, role config.SelectedModelType, model Model) (Model, bool) {
	return newModelsComponent(c).refreshSubAgentSlotModel(ctx, cfg, role, model)
}

// ErrScopedCallToolsUnavailable is returned by resolveSessionModelsInternal/
// applyModelOverrides/resolveCredentialsModels/RunSessionAgentCall when
// pinCallTools fails to build a distinct toolset for a call whose
// CallOptions carries FolderScope, DiskProvider, DisableSubAgents, or a
// tool-shaping ModelRole (R5-1, P0; widened R6-3, P1). Every one of those
// options exists specifically to change the shared toolset's composition —
// FolderScope/DiskProvider strip the legacy view/write/edit/glob/grep/ls
// tools, MCP tools, and (usually) sub-agent tools down to a
// restricted/redirected set; DisableSubAgents strips the delegation tools
// (agent, agentic_fetch); a non-empty ModelRole decides worker-tool
// layering/orchestrator-tool stripping via workerSubAgentActiveForCall. A
// build failure for any of them means the CALLER-REQUESTED composition
// could not be built, and the shared toolset is never guaranteed to match
// it (it is built from the coordinator-wide activeModelRole/UpdateModels
// state, not this call's policy). Since an SDK run auto-approves every tool
// call, nothing downstream would catch the mismatched toolset before the
// model could use it — so the call must fail here instead of silently
// falling back, mirroring RunSessionAgentCall's existing "refuse the row"
// pattern (coordinator_interrupt.go, T12) for the durable-restart path.
var ErrScopedCallToolsUnavailable = modelkit.ErrScopedCallToolsUnavailable

// ---- root implementation of the modelkit Host port ----
// The host accessors below are the root implementation of the child-owned
// modelkit.Host port, moved verbatim from the old coordinator_models.go
// (package-alias qualification only); the root modelsComponent wrapper keeps
// the historical unexported method names used by the delegates above and by
// package-agent tests.

type coordinatorModelsHost struct{ coordinator *coordinator }

func newModelsComponent(c *coordinator) *modelsComponent {
	return &modelsComponent{inner: modelkit.NewModelsComponent(coordinatorModelsHost{coordinator: c})}
}

type modelsComponent struct{ inner *modelkit.ModelsComponent }

func toResolvedOverrides(s *modelkit.ResolvedOverrides) *resolvedOverrides {
	if s == nil {
		return nil
	}
	return &resolvedOverrides{
		smart:             s.Smart,
		fast:              s.Fast,
		smartSource:       s.SmartSource,
		fastSource:        s.FastSource,
		promptPrefix:      s.PromptPrefix,
		systemPrompt:      s.SystemPrompt,
		orchestrator:      s.Orchestrator,
		providerCfg:       s.ProviderCfg,
		tools:             s.Tools,
		persistSmartModel: s.PersistSmartModel,
		persistFastModel:  s.PersistFastModel,
	}
}

func (m *modelsComponent) resolveSessionModels(ctx context.Context, sessionID string) (*resolvedOverrides, error) {
	r, err := m.inner.ResolveSessionModels(ctx, sessionID)
	return toResolvedOverrides(r), err
}

func (m *modelsComponent) resolveSessionModelsInternal(ctx context.Context, sessionID string, wantTools bool) (*resolvedOverrides, error) {
	r, err := m.inner.ResolveSessionModelsInternal(ctx, sessionID, wantTools)
	return toResolvedOverrides(r), err
}

func (m *modelsComponent) finishCustomRoleResolve(ctx context.Context, cfg *config.Config, smartModel Model, selected config.SelectedModel, source string, wantTools bool) (*resolvedOverrides, error) {
	r, err := m.inner.FinishCustomRoleResolve(ctx, cfg, smartModel, selected, source, wantTools)
	return toResolvedOverrides(r), err
}

func (m *modelsComponent) finishCustomRoleResolveSnapshot(ctx context.Context, cfg *config.Config, smartModel Model, selected config.SelectedModel, source string, wantTools bool) (*resolvedOverrides, error) {
	r, err := m.inner.FinishCustomRoleResolveSnapshot(ctx, cfg, smartModel, selected, source, wantTools)
	return toResolvedOverrides(r), err
}

func (m *modelsComponent) resolveSubAgentModelOverride(ctx context.Context, sessionID string) (*Model, error) {
	return m.inner.ResolveSubAgentModelOverride(ctx, sessionID)
}

func (m *modelsComponent) applyModelOverrides(ctx context.Context, sessionID string, smart, fast *ModelOverride) (*resolvedOverrides, error) {
	r, err := m.inner.ApplyModelOverrides(ctx, sessionID, smart, fast)
	return toResolvedOverrides(r), err
}

func (m *modelsComponent) resolveSessionSystemPrompt(ctx context.Context, sessionID string) string {
	return m.inner.ResolveSessionSystemPrompt(ctx, sessionID)
}

func (m *modelsComponent) buildAgentModels(ctx context.Context, isSubAgent bool) (Model, Model, error) {
	return m.inner.BuildAgentModels(ctx, isSubAgent)
}

func (m *modelsComponent) buildAgentModelsFromCfg(ctx context.Context, cfg *config.Config, isSubAgent bool) (Model, Model, error) {
	return m.inner.BuildAgentModelsFromCfg(ctx, cfg, isSubAgent)
}

func (m *modelsComponent) buildRoleContractModels(ctx context.Context, cfg *config.Config, contract *session.RoleContract) (Model, Model, error) {
	return m.inner.BuildRoleContractModels(ctx, cfg, contract)
}

func (m *modelsComponent) buildModelsFromCfg(ctx context.Context, cfg *config.Config, smartModelCfg, fastModelCfg config.SelectedModel, isSubAgent bool) (Model, Model, error) {
	return m.inner.BuildModelsFromCfg(ctx, cfg, smartModelCfg, fastModelCfg, isSubAgent)
}

func (m *modelsComponent) Model() Model { return m.inner.Model() }

func (m *modelsComponent) UpdateModels(ctx context.Context) error { return m.inner.UpdateModels(ctx) }

func (m *modelsComponent) clearModelCache() { m.inner.ClearModelCache() }

func (m *modelsComponent) pinCallTools(ctx context.Context, cfg *config.Config) ([]fantasy.AgentTool, error) {
	return m.inner.PinCallTools(ctx, cfg)
}

func (m *modelsComponent) workerSubAgentActiveForCall(ctx context.Context, cfg *config.Config) bool {
	return m.inner.WorkerSubAgentActiveForCall(ctx, cfg)
}

func (m *modelsComponent) workerSubAgentActive(cfg *config.Config) bool {
	return m.inner.WorkerSubAgentActive(cfg)
}

func (m *modelsComponent) refreshDrainModel(ctx context.Context, role config.SelectedModelType) (Model, config.ProviderConfig, bool) {
	return m.inner.RefreshDrainModel(ctx, role)
}

func (m *modelsComponent) refreshSubAgentSlotModel(ctx context.Context, cfg *config.Config, role config.SelectedModelType, model Model) (Model, bool) {
	return m.inner.RefreshSubAgentSlotModel(ctx, cfg, role, model)
}

// coordinatorCacheOps adapts the coordinator's model-pair cache/build
// state (legacy-key handling, lock/epoch check, and the modelPairBuilder
// test hook stay in the root) to the modelkit.CacheOps port slice. The
// bodies are the former coordinator buildCachedModelPair/getCachedModelPair/
// setCachedModelPairIfCurrent methods, unchanged apart from the receiver.
type coordinatorCacheOps struct{ c *coordinator }

func (o coordinatorCacheOps) BuildCachedModelPair(ctx context.Context, cfg *config.Config, smartCfg, fastCfg config.SelectedModel) (Model, Model, error) {
	if o.c.modelPairBuilder != nil {
		return o.c.modelPairBuilder(ctx, cfg, smartCfg, fastCfg)
	}
	return o.c.buildModelsFromCfg(ctx, cfg, smartCfg, fastCfg, false)
}

func (o coordinatorCacheOps) GetCachedModelPair(key modelkit.ModelPairCacheKey) (modelkit.CachedModelPair, bool, uint64) {
	o.c.modelCacheMu.Lock()
	defer o.c.modelCacheMu.Unlock()

	epoch := o.c.modelCacheEpoch
	if o.c.modelCache == nil {
		return modelkit.CachedModelPair{}, false, epoch
	}
	if cache, ok := o.c.modelCache.(*modelkit.BoundedModelPairCache); ok {
		pair, found := cache.Get(key)
		return pair, found, epoch
	}
	if cache, ok := o.c.modelCache.(interface {
		Get(string) (modelkit.CachedModelPair, bool)
	}); ok {
		pair, found := cache.Get(modelkit.LegacyModelPairCacheKey(key))
		return pair, found, epoch
	}
	return modelkit.CachedModelPair{}, false, epoch
}

func (o coordinatorCacheOps) SetCachedModelPairIfCurrent(key modelkit.ModelPairCacheKey, pair modelkit.CachedModelPair, epoch uint64) {
	o.c.modelCacheMu.Lock()
	defer o.c.modelCacheMu.Unlock()

	if o.c.modelCache == nil || o.c.modelCacheEpoch != epoch {
		return
	}
	if cache, ok := o.c.modelCache.(*modelkit.BoundedModelPairCache); ok {
		cache.Set(key, pair)
		return
	}
	if cache, ok := o.c.modelCache.(interface {
		Set(string, modelkit.CachedModelPair)
	}); ok {
		cache.Set(modelkit.LegacyModelPairCacheKey(key), pair)
	}
}

// getCachedModelPair/setCachedModelPairIfCurrent remain on the coordinator
// only as one-line forwarders onto the coordinatorCacheOps implementation
// above: coordinator_model_cache_test.go still drives the historical
// coordinator receiver names (test files are out of this slice's scope).
// The buildCachedModelPair coordinator method had no remaining caller
// outside the adapter and was removed outright.
func (c *coordinator) getCachedModelPair(key modelkit.ModelPairCacheKey) (modelkit.CachedModelPair, bool, uint64) {
	return coordinatorCacheOps{c: c}.GetCachedModelPair(key)
}

func (c *coordinator) setCachedModelPairIfCurrent(key modelkit.ModelPairCacheKey, pair modelkit.CachedModelPair, epoch uint64) {
	coordinatorCacheOps{c: c}.SetCachedModelPairIfCurrent(key, pair, epoch)
}

func (h coordinatorModelsHost) Cfg() *config.ConfigStore   { return h.coordinator.cfg }
func (h coordinatorModelsHost) Sessions() session.Service  { return h.coordinator.sessions }
func (h coordinatorModelsHost) Prompt() *prompt.Prompt     { return h.coordinator.prompt }
func (h coordinatorModelsHost) CurrentAgent() SessionAgent { return h.coordinator.currentAgent }
func (h coordinatorModelsHost) CacheOps() modelkit.CacheOps {
	return coordinatorCacheOps{c: h.coordinator}
}

// ModelState surfaces typed references to the coordinator-owned mutable
// state plus the root test seams, read live so package-var seam assignment
// in tests keeps driving the moved component.
func (h coordinatorModelsHost) ModelState() modelkit.ModelState {
	return modelkit.ModelState{
		ActiveRoleMu: &h.coordinator.activeModelRoleMu,
		ActiveRole:   &h.coordinator.activeModelRole,
		CacheMu:      &h.coordinator.modelCacheMu,
		Epoch:        &h.coordinator.modelCacheEpoch,
		Cache:        &h.coordinator.modelCache,
		// Root sentinel identities: the moved bodies return these exact
		// values so cross-path errors.Is comparisons keep matching.
		ErrCoderAgentNotConfigured:         errCoderAgentNotConfigured,
		ErrSmartModelNotSelected:           errSmartModelNotSelected,
		ErrFastModelNotSelected:            errFastModelNotSelected,
		ErrSmartModelProviderNotConfigured: errSmartModelProviderNotConfigured,
		ErrFastModelProviderNotConfigured:  errFastModelProviderNotConfigured,
		IsPersistedAgentDepthKey:           delegation.IsPersistedAgentDepthKey,
		UpdateModelsReadyGateSeam:          updateModelsReadyGateSeam,
		PinCallToolsReadyGateSeam:          pinCallToolsReadyGateSeam,
	}
}

func (h coordinatorModelsHost) BuildCredentialModel(ctx context.Context, cfg *config.Config, creds *CredentialSet, choice ModelChoice) (Model, config.ProviderConfig, error) {
	return h.coordinator.buildCredentialModel(ctx, cfg, creds, choice)
}

func (h coordinatorModelsHost) BuildProvider(cfg *config.Config, providerCfg config.ProviderConfig, model config.SelectedModel, isSubAgent bool) (fantasy.Provider, error) {
	return h.coordinator.buildProvider(cfg, providerCfg, model, isSubAgent)
}

func (h coordinatorModelsHost) BuildTools(ctx context.Context, cfg *config.Config, agent config.Agent, isSubAgent bool) ([]fantasy.AgentTool, error) {
	return h.coordinator.buildTools(ctx, cfg, agent, isSubAgent)
}

func (h coordinatorModelsHost) RejectScopedCallOnCLIProvider(ctx context.Context, role string, providerCfg config.ProviderConfig) error {
	return h.coordinator.rejectScopedCallOnCLIProvider(ctx, role, providerCfg)
}

func (h coordinatorModelsHost) CallCredentials(ctx context.Context) *CredentialSet {
	return callCredentialsFrom(ctx)
}

func (h coordinatorModelsHost) MaxAgentDepth(ctx context.Context) (int, error) {
	return MaxAgentDepthFrom(ctx)
}
