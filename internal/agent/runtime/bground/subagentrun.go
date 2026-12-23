// Sub-agent delegation dispatch: RunSubAgent and its sibling component
// methods, moved out of internal/agent/subagents_component.go. The former
// root-only types (SessionAgent, SessionAgentCall, Model, RequestedModelRole,
// CallOptions, CredentialSet, ModelChoice, BatchChildQuestionState,
// AwaitingAnswerError, Role) are aliases of runtime/contract/agentcall, so
// this child imports agentcall directly; genuinely root-only identifiers
// (readyGate wait, coordinator model/dispatch calls, root context helpers'
// error sentinels) are adapted through the three cohesive child-owned ports
// below (<=13 members each). Import direction stays child <- root only.
package bground

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"charm.land/fantasy"

	"github.com/PHPCraftdream/rush/internal/agent/provider/hyper"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchadapter/delegation"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchcore/finalize"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent/state"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchmeta"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/drainctl"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit/apimode"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/callbeat"
	toolwrap "github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	"github.com/PHPCraftdream/rush/internal/agent/safety/notify"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/sync/pubsub"
	core "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// DispatchPort is the cohesive coordinator surface for dispatching a child
// turn: admission-coordinated run, unauthorized retry, re-auth notify,
// question preamble, and the driver registry that arms child resumes.
type SubDispatchPort interface {
	ReadyWait() error
	CurrentAgent() agentcall.SessionAgent
	RunAwaitingAdmission(ctx context.Context, agent agentcall.SessionAgent, call agentcall.SessionAgentCall) (result *fantasy.AgentResult, err error, queued bool)
	RunWithUnauthorizedRetry(ctx context.Context, providerCfg config.ProviderConfig, fn func() error, rebuildCall func() error) error
	IsUnauthorized(err error) bool
	NotifyPublisher() pubsub.Publisher[notify.Notification]
	ChildQuestionPreamble(childSessionID string) string
	SubAgentDrivers() *toolwrap.Registry
	Permissions() permission.Service
	ResetConsecutiveResume(sessionID string)
}

// ModelPort is the cohesive coordinator surface for resolving the child's
// model: config store, delegation-role model resolution, credential models,
// slot refreshes, and provider rebuilds.
type SubModelPort interface {
	ProviderAPIStore() *apimode.Store
	Cfg() *config.ConfigStore
	ResolveRequestedDelegationModel(ctx context.Context, cfg *config.Config, parentID string, role agentcall.RequestedModelRole) (delegation.DelegationRoleModel, error)
	BuildModelsFromCfg(ctx context.Context, cfg *config.Config, smartModelCfg, fastModelCfg config.SelectedModel, isSubAgent bool) (agentcall.Model, agentcall.Model, error)
	BuildCredentialModel(ctx context.Context, cfg *config.Config, creds *agentcall.CredentialSet, choice agentcall.ModelChoice) (agentcall.Model, config.ProviderConfig, error)
	ResolveSubAgentModelOverride(ctx context.Context, sessionID string) (*agentcall.Model, error)
	WorkerSubAgentActiveForCall(ctx context.Context, cfg *config.Config) bool
	RefreshSubAgentSlotModel(ctx context.Context, cfg *config.Config, role config.SelectedModelType, model agentcall.Model) (agentcall.Model, bool)
	RebuildInputs(providerID string) (*config.Config, config.ProviderConfig, error)
	RebuildPinnedModel(ctx context.Context, cfg *config.Config, model agentcall.Model, providerCfg config.ProviderConfig, isSubAgent bool) (agentcall.Model, error)
	RefreshOAuth2Token(ctx context.Context, providerCfg config.ProviderConfig) error
	CallCredentialsFrom(ctx context.Context) *agentcall.CredentialSet
}

// PolicyPort is the cohesive coordinator surface of root-only helpers the
// moved body consults: session service, held-question resume hints, peak
// hours, the root error sentinels, and the session-agent-typed batch
// question tool shaping.
type SubPolicyPort interface {
	Sessions() core.Service
	RebuiltChildQuestionState(ctx context.Context, sessionID string) (*agentcall.BatchChildQuestionState, error)
	BatchHeldQuestionResumeHint(ctx context.Context, owner string) string
	BatchHeldQuestionResumeRefusal(ctx context.Context, owner, child string) string
	CheckPeakHours(providerCfg config.ProviderConfig) error
	CallModelRole(ctx context.Context) config.SelectedModelType
	ErrUnauthorizedRefreshUnavailable() error
	ErrModelProviderNotConfigured() error
	ErrAgentDepthExceeded() error
	ErrAgentRoleUnconfigured() error
	ErrAgentRoleMismatch() error
	BatchChildTools(agent agentcall.SessionAgent, ctx context.Context, providerID string) ([]fantasy.AgentTool, string, func(), error)
	// ChildMessages lists the stored history of a child session through the
	// ACTUAL message service — used by RunSubAgent's batch tool-tail
	// continuation admission gate to validate the stored tail before the
	// child runs.
	ChildMessages(ctx context.Context, sessionID string) ([]message.Message, error)
}

// SubagentsComponent is the moved sub-agent dispatch component (the
// drainComponent/wakeComponent host pattern: it never holds the raw
// *coordinator, only the three ports above).
type SubagentsComponent struct {
	Dispatch SubDispatchPort
	Models   SubModelPort
	Policy   SubPolicyPort
}

// SubAgentParams holds the parameters for running a sub-agent.
type SubAgentParams struct {
	Agent              agentcall.SessionAgent
	SessionID          string
	AgentMessageID     string
	ToolCallID         string
	Prompt             string
	SessionTitle       string
	RequestedModelRole agentcall.RequestedModelRole
	// SessionSetup is an optional callback invoked after session creation
	// but before agent execution, for custom session configuration.
	SessionSetup func(sessionID string)
	// ResumeSessionID, when non-empty, continues an existing sub-agent
	// session instead of creating a new one — see AgentParams.ResumeSessionID
	// for the model-facing contract. Must name a session whose
	// ParentSessionID equals SessionID; RunSubAgent verifies this before
	// touching it (see the ownership check in RunSubAgent).
	ResumeSessionID string
	// slotModel reports that params.Agent's model was built from a config
	// role slot (the agent tool's buildAgent cascade). Only such dispatches
	// may be refreshed at dispatch time; agentic_fetch's fast-built child
	// and any other caller are exempt.

	// SlotModel reports that params.Agent's model was built from a config
	// role slot (the agent tool's buildAgent cascade). Only such dispatches
	// may be refreshed at dispatch time; agentic_fetch's fast-built child
	// and any other caller are exempt. Exported so root constructors via the
	// subAgentParams alias can set it.
	SlotModel bool
	// PctHandoff carries pct: admission-held child construction refs.
	PctHandoff *toolwrap.PctDelegationHandoff
	// BatchToolTailContinuation is the internal batch-executor launch flag:
	// the child turn continues from its stored tool-result tail with an
	// EMPTY prompt instead of typed text. It is set ONLY by the batch Start
	// caller, admitted only after RunSubAgent validates the stored child
	// history (validateBatchToolTailHistory), and carried onto the
	// SessionAgentCall so admission lifts ErrEmptyPrompt and runTurn skips
	// the user-row write for exactly this field. json:"-": in-process only,
	// never durable-queue-persisted.
	BatchToolTailContinuation bool `json:"-"`
}

// LoadChildRoleContract loads and validates a child's role contract. The
// root package delegates here, supplying its ErrAgentRoleUnconfigured
// sentinel so the sentinel stays root-owned (delegation_role.go keeps the
// root-facing name).
func LoadChildRoleContract(ctx context.Context, sessions core.Service, childID string, errRoleUnconfigured error) (*core.RoleContract, error) {
	store, ok := sessions.(core.SessionRoleContractStore)
	if !ok {
		return nil, fmt.Errorf("%w: child role contract store unavailable", errRoleUnconfigured)
	}
	contract, found, err := store.GetSessionRoleContract(ctx, childID)
	if err != nil || !found {
		return contract, err
	}
	if err := contract.Validate(); err != nil {
		return nil, fmt.Errorf("%w: invalid child role contract: %v", errRoleUnconfigured, err)
	}
	return contract.Clone(), nil
}

// ErrBatchToolTailRefused is the typed refusal RunSubAgent returns when a
// BatchToolTailContinuation launch fails stored-history validation: the
// child's history must END on a tool message whose single ToolResult call id
// is the exact matching ID of the last assistant tool call, with no later
// assistant or user message. Callers branch on errors.Is.
var ErrBatchToolTailRefused = errors.New("batch tool tail continuation refused")

// validateBatchToolTailHistory checks a child session's stored history
// against the tail contract above, using the ACTUAL message-service rows.
func validateBatchToolTailHistory(msgs []message.Message) error {
	if len(msgs) == 0 {
		return errors.New("child history is empty")
	}
	last := msgs[len(msgs)-1]
	if last.Role != message.Tool {
		return fmt.Errorf("last history message role is %q, not tool", last.Role)
	}
	results := last.ToolResults()
	if len(results) != 1 {
		return fmt.Errorf("tail tool message carries %d tool results, want exactly 1", len(results))
	}
	for i := len(msgs) - 2; i >= 0; i-- {
		switch m := msgs[i]; m.Role {
		case message.Assistant:
			for _, tc := range m.ToolCalls() {
				if tc.ID == results[0].ToolCallID {
					return nil
				}
			}
			return fmt.Errorf("tool result call id %q does not match the last assistant tool call", results[0].ToolCallID)
		case message.User:
			return errors.New("a user message follows the tool result tail")
		}
	}
	return errors.New("no assistant tool call precedes the tool result tail")
}

func (c *SubagentsComponent) AgentFor(sessionID string) agentcall.SessionAgent {
	if driver, ok := c.Dispatch.SubAgentDrivers().Get(sessionID); ok {
		return driver.Agent
	}
	return c.Dispatch.CurrentAgent()
}

// It creates a sub-session (or resumes an existing one, see ResumeSessionID),
// runs the agent with the given prompt, and propagates the cost to the parent
// session.
func (c *SubagentsComponent) RunSubAgent(ctx context.Context, params SubAgentParams) (fantasy.ToolResponse, error) {
	var childSelected bool
	var pctReleases []func()
	var pctDriverTransferred bool
	defer func() {
		if !pctDriverTransferred {
			toolwrap.ReleaseScopeRefs(pctReleases)
		}
	}()
	lifecycle, lifecycleBound := ctx.Value(state.LifecycleContextKey{}).(state.Lifecycle)
	defer func() {
		if !childSelected && lifecycleBound && lifecycle.NoChildSelected != nil {
			lifecycle.NoChildSelected()
		}
	}()
	// A batch node starts its child without an enclosing turn, so nothing has
	// drained the asynchronous prompt/tool build of params.Agent yet; a child
	// run before that would go out with an empty system prompt and toolset.
	var remaining int
	var err error
	if err := c.Dispatch.ReadyWait(); err != nil {
		return fantasy.ToolResponse{}, err
	}
	if params.ResumeSessionID == "" {
		remaining, err = delegation.EffectiveParentAgentDepth(ctx, c.Policy.Sessions(), params.SessionID)
		if err != nil {
			return fantasy.ToolResponse{}, err
		}
		if remaining == 0 {
			return fantasy.NewTextErrorResponse(c.Policy.ErrAgentDepthExceeded().Error()), nil
		}
	}
	if params.ResumeSessionID != "" {
		parentRemaining, depthErr := delegation.EffectiveParentAgentDepth(ctx, c.Policy.Sessions(), params.SessionID)
		if depthErr != nil {
			return fantasy.ToolResponse{}, depthErr
		}
		remaining, err = delegation.MaxAgentDepthFrom(ctx)
		if err != nil {
			return fantasy.ToolResponse{}, err
		}
		if remaining > parentRemaining {
			remaining = parentRemaining
		}
	}
	childRemaining := remaining
	if params.ResumeSessionID == "" {
		childRemaining--
	}
	depthStore, depthStoreOK := c.Policy.Sessions().(core.AgentDepthStore)
	if !depthStoreOK {
		return fantasy.ToolResponse{}, errors.New("agent depth persistence unavailable")
	}
	cfg, _ := c.Models.Cfg().Snapshot()
	requestedRole := params.RequestedModelRole
	var explicitRoleModel *delegation.DelegationRoleModel
	var childRoleContract *core.RoleContract
	var session core.Session
	resolveRole := func(childID string) error {
		var err error
		requestedRole, err = delegation.ResolveDelegationRequestedRole(ctx, c.Policy.Sessions(), childID, requestedRole)
		if err != nil {
			return err
		}
		if requestedRole == "" {
			if params.ResumeSessionID != "" {
				childRoleContract, err = LoadChildRoleContract(ctx, c.Policy.Sessions(), childID, c.Policy.ErrAgentRoleUnconfigured())
				return err
			}
			if parent := toolwrap.RoleContractFromContext(ctx); parent != nil && (parent.Tools != nil || len(parent.Inherited) > 0) {
				childRoleContract, err = modelkit.CopyInheritedRoleContract(parent)
				if err != nil {
					return err
				}
			}
			return nil
		}
		if admitted := modelkit.SelectedRoleContractFrom(ctx); admitted != nil {
			if admitted.Name != string(requestedRole) {
				return c.Policy.ErrAgentRoleMismatch()
			}
			childRoleContract = admitted.Clone()
		} else if childID != "" {
			childRoleContract, err = LoadChildRoleContract(ctx, c.Policy.Sessions(), childID, c.Policy.ErrAgentRoleUnconfigured())
			if err != nil {
				return err
			}
			if childRoleContract != nil && childRoleContract.Name != string(requestedRole) {
				return c.Policy.ErrAgentRoleMismatch()
			}
		}
		if !requestedRole.Builtin() && childRoleContract == nil {
			childRoleContract, err = modelkit.ResolveRoleContract(cfg, string(requestedRole), toolwrap.RoleContractFromContext(ctx))
			if err != nil {
				return err
			}
		}
		if childRoleContract != nil {
			ctx = modelkit.WithSelectedRoleContract(ctx, childRoleContract)
		}
		selected, err := c.Models.ResolveRequestedDelegationModel(ctx, cfg, params.SessionID, requestedRole)
		if err != nil {
			return err
		}
		if requestedRole.Builtin() && childRoleContract == nil {
			if parent := toolwrap.RoleContractFromContext(ctx); parent != nil && (parent.Tools != nil || len(parent.Inherited) > 0) {
				childRoleContract = modelkit.RoleContractWithName(selected.Model.ModelCfg, string(requestedRole), parent)
				if childRoleContract == nil {
					return fmt.Errorf("%w: cannot snapshot inherited role cap", c.Policy.ErrAgentRoleUnconfigured())
				}
			}
		}
		if childRoleContract != nil && childID != "" {
			if err := delegation.BindDelegationRoleContract(ctx, c.Policy.Sessions(), childID, childRoleContract); err != nil {
				return err
			}
		}
		explicitRoleModel = &selected
		return nil
	}
	if params.ResumeSessionID != "" {
		existing, getErr := c.Policy.Sessions().Get(ctx, params.ResumeSessionID)
		if getErr != nil {
			return fantasy.NewTextErrorResponse(fmt.Sprintf("resume_session_id %q not found: %s%s%s", params.ResumeSessionID, getErr, c.Policy.BatchHeldQuestionResumeHint(ctx, params.SessionID), KnownChildSessionsHint(ctx, c.Policy.Sessions(), params.SessionID))), nil
		}
		if existing.ParentSessionID != params.SessionID {
			return fantasy.NewTextErrorResponse(fmt.Sprintf("resume_session_id %q is not a child of the current session; refusing to resume a session that does not belong to this agent call%s", params.ResumeSessionID, c.Policy.BatchHeldQuestionResumeHint(ctx, params.SessionID))), nil
		}
		if refusal := c.Policy.BatchHeldQuestionResumeRefusal(ctx, params.SessionID, existing.ID); refusal != "" {
			return fantasy.NewTextErrorResponse(refusal), nil
		}
		if err := resolveRole(existing.ID); err != nil {
			return fantasy.ToolResponse{}, err
		}
		session = existing
		if childRoleContract != nil {
			if err := delegation.BindDelegationRoleContract(ctx, c.Policy.Sessions(), session.ID, childRoleContract); err != nil {
				return fantasy.ToolResponse{}, err
			}
		}
		childRemaining, err = depthStore.ResolveAgentDepth(ctx, existing.ID, remaining)
		if err != nil {
			return fantasy.ToolResponse{}, fmt.Errorf("resolve resumed agent depth: %w", err)
		}
		if err := depthStore.LowerAgentDepth(ctx, existing.ID, childRemaining); err != nil {
			return fantasy.ToolResponse{}, fmt.Errorf("lower resumed agent depth: %w", err)
		}
	} else {
		if err := resolveRole(""); err != nil {
			return fantasy.ToolResponse{}, err
		}
		agentToolSessionID := c.Policy.Sessions().CreateAgentToolSessionID(params.AgentMessageID, params.ToolCallID)
		created, createErr := depthStore.CreateTaskSessionWithAgentDepth(ctx, agentToolSessionID, params.SessionID, params.SessionTitle, childRemaining)
		if createErr != nil {
			return fantasy.ToolResponse{}, fmt.Errorf("create agent child session: %w", createErr)
		}
		session = created
		if childRoleContract != nil {
			if err := delegation.BindDelegationRoleContract(ctx, c.Policy.Sessions(), session.ID, childRoleContract); err != nil {
				return fantasy.ToolResponse{}, fmt.Errorf("bind child role contract: %w", err)
			}
		}
	}
	// Batch tool-tail admission gate: a tail-continuation launch must present
	// a stored child history that ends on the validated tool-result tail
	// BEFORE any driver registration or child turn — a fresh (empty) session,
	// an assistant/user tail, a mismatched call id or a later assistant all
	// refuse with the typed error instead of running an undefined turn.
	if params.BatchToolTailContinuation {
		storedMsgs, listErr := c.Policy.ChildMessages(ctx, session.ID)
		if listErr != nil {
			return fantasy.ToolResponse{}, fmt.Errorf("%w: list child history %q: %v", ErrBatchToolTailRefused, session.ID, listErr)
		}
		if tailErr := validateBatchToolTailHistory(storedMsgs); tailErr != nil {
			return fantasy.ToolResponse{}, fmt.Errorf("%w: session %q: %v", ErrBatchToolTailRefused, session.ID, tailErr)
		}
	}
	if err := delegation.BindDelegationRequestedRole(ctx, c.Policy.Sessions(), session.ID, requestedRole); err != nil {
		return fantasy.ToolResponse{}, fmt.Errorf("bind child model role: %w", err)
	}

	// Session selection has been validated; bind this exact ID, including
	// resume. The bind persists the batch delegation child link BEFORE the
	// child runs: a bind failure is fatal to this launch (the child must
	// not start), so the error propagates and NoChildSelected marks the
	// node through the defer above.
	if lifecycleBound && lifecycle.BindChildSession != nil {
		if err := lifecycle.BindChildSession(ctx, session.ID); err != nil {
			return fantasy.ToolResponse{}, fmt.Errorf("bind batch child session: %w", err)
		}
	}
	childSelected = true

	// A delegation starting on this child lifts any suspension of its
	// automatic turns (a Stop, or a question it asked earlier and the parent
	// now answers by resuming it): from here it is driven by this delegation.
	c.Dispatch.ResetConsecutiveResume(session.ID)

	// A resumed child starts with a stale `sessions cancel` request spent: the
	// delegation is a fresh, deliberate turn (R8A-2). A new child has no flag.
	if params.ResumeSessionID != "" {
		drainctl.ClearCancelRequest(ctx, c.Policy.Sessions(), session.ID)
	}

	// Propagate the PARENT session's auto-approve status to this child.
	//
	// A sub-agent runs under its own child session id
	// (parentMessageID$$toolCallID), which is a completely different key
	// from the parent's. A non-interactive `rush run` auto-approves ONLY
	// the root session id it was handed (app.go's
	// Permissions.AutoApproveSession(sess.ID)), so before this call every
	// delegated sub-agent was unapproved: its first non-safe tool call
	// (anything outside tools.safeCommands — e.g. a bare `wc -l`) reached
	// permission.Request's final select, which blocks on a UI response
	// that does not exist in that mode, and hung until the 45-minute tool
	// watchdog cap. Observed in the wild as "the agent spawns a sub-agent
	// and then nothing happens at all" — the parent sat in `delegating`
	// with a healthy heartbeat while the child was stuck on a trivial
	// command.
	//
	// Inheritance (not a blanket auto-approve) is deliberate: an
	// INTERACTIVE parent's sub-agent must still go through the normal
	// prompt path, and the restricted-run allowlist gate still applies on
	// top, since it is consulted inside the auto-approve branch itself.
	// Applied BEFORE SessionSetup so an explicit setup callback can still
	// override (agentic_fetch_tool.go auto-approves unconditionally).
	if c.Dispatch.Permissions() != nil {
		c.Dispatch.Permissions().InheritSessionAutoApprove(params.SessionID, session.ID)
		// R1-1's restricted-run gate inheritance moved below (§6.2), right
		// after the driver registers: it needs the driver's generation to
		// bind the allowlist entry to, so releaseDriverIfScopeClosed can
		// clear it without the §6.3 resume_session_id race.
	}

	// Call session setup function if provided
	if params.SessionSetup != nil {
		params.SessionSetup(session.ID)
	}

	// Get model configuration. Defaults to the dispatch agent's own shared
	// model (built once from the merged system/folder config); a session
	// override on the PARENT session — params.SessionID, not the freshly
	// created sub-agent session.ID above — replaces it for THIS call only,
	// via the same immutable per-call pin SessionAgentCall.SmartModel
	// already uses for top-level turns (task #341/P0-1). Never mutates
	// params.Agent's own shared fields, so a session-scoped worker override
	// cannot leak into a concurrent sub-agent dispatch from a different
	// session sharing the same underlying agent object (task #466).
	model := params.Agent.Model()
	if explicitRoleModel == nil && childRoleContract != nil && childRoleContract.Name != "" {
		selected, _, resolveErr := modelkit.CurrentOrSnapshotRoleModel(cfg, childRoleContract)
		if resolveErr != nil {
			return fantasy.ToolResponse{}, resolveErr
		}
		model, _, resolveErr = c.Models.BuildModelsFromCfg(ctx, cfg, selected, selected, true)
		if resolveErr != nil {
			return fantasy.ToolResponse{}, resolveErr
		}
	}

	// Per-call CredentialSet (RunWithCredentials): the parent call's
	// tenant credentials win for the slots they cover — worker first (the
	// slot sub-agent spawns exist for), then smart — and the session-DB
	// worker override below is skipped entirely for a covered call.
	// Building the child's model from the SAME CredentialSet keeps a
	// tenant's fan-out on the tenant's provider; the shared config would
	// silently route the child to the operator's provider, the exact leak
	// per-call credentials exist to prevent. A build failure is a hard
	// error for the same reason: falling through to `model` would run
	// tenant work on the shared config.
	hbSource := callbeat.HbSourceSlotStart
	var credProviderCfg *config.ProviderConfig
	var callCreds *agentcall.CredentialSet
	if explicitRoleModel != nil {
		model = explicitRoleModel.Model
		credProviderCfg = &explicitRoleModel.Provider
		callCreds = explicitRoleModel.Credentials
		hbSource = explicitRoleModel.Source
	}
	if creds := c.Models.CallCredentialsFrom(ctx); explicitRoleModel == nil && creds != nil {
		callCreds = creds
		choice, covered := creds.Models[agentcall.RoleWorker]
		if !covered {
			choice, covered = creds.Models[agentcall.RoleSmart]
		}
		if childRoleContract != nil && childRoleContract.Name != "" {
			choice, covered = creds.Models[agentcall.Role(childRoleContract.Name)]
		}
		if covered {
			credModel, provCfg, err := c.Models.BuildCredentialModel(ctx, cfg, creds, choice)
			if err != nil {
				return fantasy.ToolResponse{}, fmt.Errorf("failed to build sub-agent model from per-call credentials: %w", err)
			}
			model = credModel
			credProviderCfg = &provCfg
			hbSource = callbeat.HbSourcePerCall
		}
	}

	if explicitRoleModel == nil && childRoleContract != nil && childRoleContract.Name != "" && callCreds == nil {
		selected, source, resolveErr := modelkit.CurrentOrSnapshotRoleModel(cfg, childRoleContract)
		if resolveErr != nil {
			return fantasy.ToolResponse{}, resolveErr
		}
		model, _, resolveErr = c.Models.BuildModelsFromCfg(ctx, cfg, selected, selected, true)
		if resolveErr != nil {
			return fantasy.ToolResponse{}, resolveErr
		}
		hbSource = source
	}

	if explicitRoleModel == nil && childRoleContract == nil && credProviderCfg == nil && agentcall.WebModelPolicy(ctx) {
		if override, err := c.Models.ResolveSubAgentModelOverride(ctx, params.SessionID); err != nil {
			slog.Error("runSubAgent: failed to resolve session worker override, falling back to default", "sessionID", params.SessionID, "err", err)
		} else if override != nil {
			model = *override
			hbSource = callbeat.HbSourceSessionOverride
		}
	}
	// The refresh is best-effort; preserve the selected role for future turns.
	var dispatchSlotRole config.SelectedModelType
	if requestedRole != "" && !requestedRole.Builtin() {
		dispatchSlotRole = ""
	} else if requestedRole == "" && params.SlotModel && callCreds == nil && hbSource != callbeat.HbSourceSessionOverride {
		dispatchSlotRole = config.SelectedModelTypeSmart
		if role := c.Policy.CallModelRole(ctx); role == "" || role == config.SelectedModelTypeSmart {
			if c.Models.WorkerSubAgentActiveForCall(ctx, cfg) {
				dispatchSlotRole = config.SelectedModelTypeWorker
			}
		}
		if refreshed, ok := c.Models.RefreshSubAgentSlotModel(ctx, cfg, dispatchSlotRole, model); ok {
			model = refreshed
			hbSource = callbeat.HbSourceSlotLive
		}
	}
	maxTokens := model.CatwalkCfg.DefaultMaxTokens
	if model.ModelCfg.MaxTokens != 0 {
		maxTokens = model.ModelCfg.MaxTokens
	}

	var providerCfg config.ProviderConfig
	if credProviderCfg != nil {
		providerCfg = *credProviderCfg
	} else {
		var ok bool
		providerCfg, ok = cfg.Providers.Get(model.ModelCfg.Provider)
		if !ok {
			return fantasy.ToolResponse{}, c.Policy.ErrModelProviderNotConfigured()
		}
	}
	if err := c.Policy.CheckPeakHours(providerCfg); err != nil {
		return fantasy.ToolResponse{}, err
	}

	// Run the agent. Keep the selected model pinned while refreshing the
	// provider identity; a refresh must not switch this call to new defaults.
	initialModel := model
	pinnedModel := &initialModel
	rebuildCall := func() error {
		if callCreds != nil {
			return c.Policy.ErrUnauthorizedRefreshUnavailable()
		}
		cfg, freshProviderCfg, err := c.Models.RebuildInputs(model.ModelCfg.Provider)
		if err != nil {
			return err
		}
		freshModel, err := c.Models.RebuildPinnedModel(ctx, cfg, model, freshProviderCfg, true)
		if err != nil {
			return fmt.Errorf("failed to rebuild sub-agent model: %w", err)
		}
		pinnedModel = &freshModel
		model = freshModel
		providerCfg = freshProviderCfg
		maxTokens = model.CatwalkCfg.DefaultMaxTokens
		if model.ModelCfg.MaxTokens != 0 {
			maxTokens = model.ModelCfg.MaxTokens
		}
		return nil
	}

	if callCreds == nil && explicitRoleModel == nil && childRoleContract == nil && hbSource != callbeat.HbSourceSessionOverride {
		if err := c.Models.RefreshOAuth2Token(ctx, providerCfg); err != nil {
			slog.Error("Failed to refresh OAuth2 token before sub-agent run. Proceeding with existing token.", "error", err)
		} else if err := rebuildCall(); err != nil {
			return fantasy.ToolResponse{}, err
		}
	}

	// Snapshot the call shape BEFORE starting the child's turn and register it
	// as this child session's driver: a later wake for the child's own
	// async/background work (notifyAsyncCompletion) must resume it on this
	// SAME SessionAgent instead of racing a second one for the child's OS
	// session lock (task #1049; design doc
	// docs/plans/2026-09-27-async-structured-concurrency.md §3, "one driver
	// per session"). Copies pinnedModel's CURRENT value rather than sharing
	// its pointer: rebuildCall reassigns that local on a 401 retry, and the
	// driver must keep the model the delegation actually started with, not
	// whatever a later retry rebuilds it to.
	driverModel := *pinnedModel
	// Driver slot provenance is maintained independently of refresh outcome.
	driverSlotRole := dispatchSlotRole
	requestedSource := ""
	if requestedRole != "" {
		requestedSource = hbSource
	}
	childCallOptions := agentcall.InheritWebPolicyCallOptions(ctx)
	if childCallOptions == nil {
		childCallOptions = &agentcall.CallOptions{}
	}
	if childRoleContract != nil {
		childCallOptions = modelkit.WithRoleContractCopy(childCallOptions, childRoleContract)
	}
	if childRoleContract != nil && childRoleContract.Name != "" && explicitRoleModel == nil && callCreds == nil {
		selected, source, resolveErr := modelkit.CurrentOrSnapshotRoleModel(cfg, childRoleContract)
		if resolveErr != nil {
			return fantasy.ToolResponse{}, resolveErr
		}
		model, _, resolveErr = c.Models.BuildModelsFromCfg(ctx, cfg, selected, selected, true)
		if resolveErr != nil {
			return fantasy.ToolResponse{}, resolveErr
		}
		providerCfg, _ = cfg.Providers.Get(selected.Provider)
		hbSource = source
	}
	childCallOptions.MaxAgentDepth = childRemaining
	childCallOptions.AgentDepthSet = true
	ctx = agentcall.WithCallOptions(ctx, childCallOptions)
	// ONE shaping point for the batch child's per-call toolset: both
	// the delegation turn and every later wake-driven turn must see
	// the same ask surface (wrapped for a route-ful incarnation,
	// stripped for a no-route one). Nil for non-batch delegations —
	// their turns keep the agent's own base toolset, byte-identical.
	var batchChildTools []fantasy.AgentTool
	var batchChildRegistryID string
	var batchQuestionState *agentcall.BatchChildQuestionState
	if lifecycleBound {
		var toolErr error
		var releaseRegistry func()
		batchChildTools, batchChildRegistryID, releaseRegistry, toolErr = c.Policy.BatchChildTools(params.Agent, ctx, model.ModelCfg.Provider)
		if toolErr != nil {
			return fantasy.ToolResponse{}, toolErr
		}
		defer releaseRegistry() // After every attempt; wake turns never resolve it.
		// Freeze the same capability for the wake path: the driver template
		// (callTemplate) is what a later Drain turn re-runs, and that turn's
		// context — a background callback context — carries neither the
		// route marker nor the held-answer binding. A lifecycle-bound child
		// needs both; missing context cannot grant an answer route.
		binding, bindingOK := state.QuestionBindingFrom(ctx)
		route, routeOK := batchmeta.BatchQuestionRouteFrom(ctx)
		batchQuestionState = &agentcall.BatchChildQuestionState{
			Depth:     state.QuestionDepth(ctx),
			Route:     routeOK && route && bindingOK && binding.Ask != nil,
			Binding:   binding,
			BindingOK: bindingOK,
		}
	}
	callTemplate := agentcall.SessionAgentCall{
		SessionID:            session.ID,
		MaxOutputTokens:      maxTokens,
		ProviderOptions:      modelkit.GetProviderOptions(session.ID, model, providerCfg, c.Models.ProviderAPIStore()),
		Temperature:          model.ModelCfg.Temperature,
		TopP:                 model.ModelCfg.TopP,
		TopK:                 model.ModelCfg.TopK,
		FrequencyPenalty:     model.ModelCfg.FrequencyPenalty,
		PresencePenalty:      model.ModelCfg.PresencePenalty,
		NonInteractive:       true,
		RequestedModelRole:   requestedRole,
		RequestedModelSource: requestedSource,
		SmartModel:           &driverModel,
		Credentials:          callCreds,
		CallOptions:          childCallOptions,
		RoleContract:         agentcall.CloneRoleContractForCall(childRoleContract),
	}
	if lifecycleBound {
		callTemplate.Tools = batchChildTools
		callTemplate.BatchQuestion = batchQuestionState
	}
	delegatedFinalization := core.CaptureAgentFinalizationContext(ctx)
	callTemplate.LogicalCallID, err = finalize.FinalizationLogicalIdentity(delegatedFinalization, session.ID, callTemplate.LogicalCallID)
	if err != nil {
		return fantasy.ToolResponse{}, err
	}
	if params.PctHandoff != nil {
		pctReleases = params.PctHandoff.ClaimDriver()
	}
	generation := c.Dispatch.SubAgentDrivers().Register(session.ID, toolwrap.Driver{
		Agent: params.Agent, Call: callTemplate, ParentSessionID: params.SessionID,
		SlotRole: driverSlotRole, PctReleases: pctReleases,
		FinalizationAuthorities: delegatedFinalization,
	})
	pctDriverTransferred = generation != 0
	if !pctDriverTransferred {
		toolwrap.ReleaseScopeRefs(pctReleases)
	}
	// R1-1: inherit the parent run's per-session restricted-run gate too, so
	// a delegated sub-agent's tool calls are judged by its own run's policy
	// rather than by whatever a concurrent run last armed on the
	// process-wide gate. Bound to THIS registration's generation (§6.2) so
	// releaseDriverIfScopeClosed can later clear exactly this entry, never a
	// newer resume_session_id's. Optional-interface assertion on purpose
	// (mirrors credentialRunner): test fakes of permission.Service must keep
	// compiling unchanged; the real service always implements it.
	if c.Dispatch.Permissions() != nil {
		if mgr, ok := c.Dispatch.Permissions().(permission.SessionRunAllowlistManager); ok {
			mgr.InheritSessionRunAllowlistForGeneration(params.SessionID, session.ID, generation)
			// No `defer Clear...` here (phase 2 §6.2, unchanged by phase 3):
			// the child may still own async jobs/background shells after
			// THIS turn returns (structural concurrency, #1049) and a woken
			// turn re-inherits from toolwrap.Driver.ParentSessionID on every
			// wake instead. The entry is now cleared by
			// releaseDriverIfScopeClosed once the child's scope actually
			// closes (§6.2), not left to grow unbounded (§6.3's diagnosis,
			// closed this phase).
		}
	}

	// runAwaitingAdmission (#1036): if the child's mailbox is busy when this
	// call is attempted (e.g. notifyAsyncCompletion just woke it for the
	// child's OWN async-job completion a moment earlier), a bare
	// params.Agent.Run would return (nil, nil) here -- not because the
	// child produced no output, but because its turn had not started yet.
	// subAgentOutput(nil) then reads as "" and the caller below reports
	// "Sub-agent completed but produced no text output" about a turn that
	// never ran. Blocking for the queued turn's real result instead closes
	// that gap; every remaining line of this function is unchanged.
	// Heartbeat attribution: delegation boundary re-parents onto the child
	// session; root inherited from the dispatching turn (design pt. 2).
	ctx = callbeat.InheritHeartbeat(ctx, session.ID, "worker", hbSource)
	run := func() (*fantasy.AgentResult, error) {
		runOptions := *childCallOptions
		runOptions.MaxAgentDepth = childRemaining
		runOptions.AgentDepthSet = true
		runCtx := agentcall.WithCallOptions(ctx, &runOptions)
		// RA2b round 3 (task #378, P): a BatchToolTailContinuation launch
		// continues from the child's stored tool-result tail. The durable
		// payload prompt (and any attachments) must NEVER reach the provider
		// as a user message after that tail: the prompt text was already the
		// turn that PRODUCED the tail. Assemble the call with an empty prompt
		// and no attachments — the empty-prompt admission lift and the
		// skipped user-row write are keyed on the same flag, so this is the
		// one internal seam where both stay consistent. The public agent
		// tool's empty-prompt refusal is untouched (it sits above this seam).
		callPrompt := params.Prompt
		if params.BatchToolTailContinuation {
			callPrompt = ""
		}
		call := agentcall.SessionAgentCall{
			SessionID:                 session.ID,
			LogicalCallID:             callTemplate.LogicalCallID,
			DriverGeneration:          generation,
			Prompt:                    callPrompt,
			Attachments:               nil,
			MaxOutputTokens:           maxTokens,
			ProviderOptions:           modelkit.GetProviderOptions(session.ID, model, providerCfg, c.Models.ProviderAPIStore()),
			Temperature:               model.ModelCfg.Temperature,
			TopP:                      model.ModelCfg.TopP,
			TopK:                      model.ModelCfg.TopK,
			FrequencyPenalty:          model.ModelCfg.FrequencyPenalty,
			PresencePenalty:           model.ModelCfg.PresencePenalty,
			NonInteractive:            true,
			RequestedModelRole:        requestedRole,
			RequestedModelSource:      requestedSource,
			SmartModel:                pinnedModel,
			Credentials:               callCreds,
			RoleContract:              agentcall.CloneRoleContractForCall(runOptions.RoleContract),
			CallOptions:               &runOptions,
			BatchToolTailContinuation: params.BatchToolTailContinuation,
		}
		if lifecycleBound {
			call.Tools = batchChildTools
			call.BatchQuestion = batchQuestionState
			if batchChildRegistryID != "" {
				invocation, ok := state.BridgeInvocationFrom(runCtx)
				if !ok {
					return nil, errors.New("batch child CLI bridge invocation unavailable")
				}
				invocation.RegistryID = batchChildRegistryID
				runCtx = state.WithBridgeInvocation(runCtx, invocation)
			}
		}
		result, runErr, _ := c.Dispatch.RunAwaitingAdmission(runCtx, params.Agent, call)
		return result, runErr
	}
	var result *fantasy.AgentResult
	err = c.Dispatch.RunWithUnauthorizedRetry(ctx, providerCfg, func() error {
		var runErr error
		result, runErr = run()
		return runErr
	}, rebuildCall)
	var parkOutcome *agentcall.ParkOutcome
	if errors.As(err, &parkOutcome) {
		return fantasy.ToolResponse{}, err
	}
	// Notify only if still unauthorized after retry.
	if err != nil && c.Dispatch.IsUnauthorized(err) && c.Dispatch.NotifyPublisher() != nil && model.ModelCfg.Provider == hyper.Name {
		c.Dispatch.NotifyPublisher().Publish(pubsub.CreatedEvent, notify.Notification{
			Type:       notify.TypeReAuthenticate,
			ProviderID: model.ModelCfg.Provider,
		})
	}
	// #1130: no parent charge here. The child pays into its own cost_self
	// (agent_turn_step's IncrementCost); "including children" is a subtree
	// query at read time, so there is nothing to transfer on any outcome.

	// A sub-agent that called ask_question stops its turn via
	// agentcall.AwaitingAnswerError (see question_stop.go), not a genuine failure —
	// letting it fall into the generic branch below would tell the parent
	// model "the sub-agent FAILED", and it would likely redo the work itself
	// instead of answering. Recognize this case and return a normal
	// SUCCESSFUL tool response shaped as a question. Cost was already charged
	// above regardless of outcome.
	var awaitingAnswer *agentcall.AwaitingAnswerError
	if errors.As(err, &awaitingAnswer) {
		return fantasy.NewTextResponse(agentcall.SubAgentQuestionWithPreamble(
			c.Dispatch.ChildQuestionPreamble(session.ID), agentcall.SubAgentQuestionText(session.ID, awaitingAnswer))), nil
	}
	if err != nil {
		var stoppedErr *toolwrap.ErrStopped
		if errors.As(err, &stoppedErr) {
			return fantasy.ToolResponse{}, stoppedErr
		}
		return fantasy.NewTextErrorResponse(fmt.Sprintf("Failed to generate response: %s", err)), nil
	}

	output := SubAgentOutput(result)
	if output == "" {
		return fantasy.NewTextErrorResponse("Sub-agent completed but produced no text output."), nil
	}
	return fantasy.NewTextResponse(output), nil
}

func (c *SubagentsComponent) InheritBatchQuestionState(ctx context.Context, childSessionID string, call *agentcall.SessionAgentCall) error {
	if call == nil || call.BatchQuestion != nil {
		return nil
	}
	driver, ok := c.Dispatch.SubAgentDrivers().Get(childSessionID)
	if !ok {
		state, err := c.Policy.RebuiltChildQuestionState(ctx, childSessionID)
		if err != nil {
			return err
		}
		call.BatchQuestion = state
		if state != nil && call.Tools != nil {
			call.Tools = batchmeta.StripAskQuestionTools(call.Tools)
		}
		return nil
	}
	if driver.Call.BatchQuestion == nil {
		return nil
	}
	call.BatchQuestion = driver.Call.BatchQuestion
	if driver.Call.Tools != nil {
		call.Tools = driver.Call.Tools
	}
	return nil
}

// subAgentOutput delegates to the moved body
// (runtime/bground.SubAgentOutput).
