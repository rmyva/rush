package agent

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/prompt"
	"github.com/PHPCraftdream/rush/internal/agent/provider/cliprovider"
	"github.com/PHPCraftdream/rush/internal/agent/provider/codexprovider"
	"github.com/PHPCraftdream/rush/internal/agent/provider/nettransport"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchadapter/delegation"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent/state"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst/diskport"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/drainctl"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/responsesws"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/callbeat"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/retrycls"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/usage"
	"github.com/PHPCraftdream/rush/internal/agent/tools/mcp"
	"github.com/PHPCraftdream/rush/internal/config"
	sessionlock "github.com/PHPCraftdream/rush/internal/session/proc/sessionlock"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/google/uuid"
)

// Historical package-agent surface retained while implementations live in the
// runtime delegation adapter.
const (
	DefaultAgentDepth      = delegation.DefaultAgentDepth
	MaxAgentDepthForResume = delegation.MaxAgentDepthForResume
)

var ErrAgentDepthExceeded = delegation.ErrAgentDepthExceeded

func MaxAgentDepthFrom(ctx context.Context) (int, error) { return delegation.MaxAgentDepthFrom(ctx) }

func WithAgentDepth(ctx context.Context, remaining int) (context.Context, error) {
	return delegation.WithAgentDepth(ctx, remaining)
}

func effectiveParentAgentDepth(ctx context.Context, sessions session.Service, parentID string) (int, error) {
	return delegation.EffectiveParentAgentDepth(ctx, sessions, parentID)
}

func WithPersistedSessionAgentDepth(ctx context.Context, sessions session.Service, sessionID string) (context.Context, error) {
	return delegation.WithPersistedSessionAgentDepth(ctx, sessions, sessionID)
}

func withPersistedCallAgentDepth(ctx context.Context, sessions session.Service, call *SessionAgentCall) (context.Context, int, error) {
	return delegation.WithPersistedCallAgentDepth(ctx, sessions, call)
}

func PersistSessionAgentDepth(ctx context.Context, sessions session.Service, sessionID string, requested int) (int, error) {
	return delegation.PersistSessionAgentDepth(ctx, sessions, sessionID, requested)
}

// The "delegation waits for an answer" state (#1157, A30), batch edition: a
// delegated child that called ask_question while its delegation is still held
// is visible to the parent through the batch held-question facts
// (BatchCutoverFacts.LiveHeldQuestions, the fenced current-incarnation rows)
// and answers through the batch held-answer bridge
// (deliverBatchHeldAnswer, coordinator_agent_inject_batch.go). This file keeps
// the supervision/inspect surface: the per-delegation AWAITING-YOUR-ANSWER
// summary line, derived from history plus batch facts.
// childAwaitingQuestionSummary is supervision's per-delegation line for a
// delegation whose child is paused on a question. ok=false when the child is
// not question-paused (busy, never asked, or its last finished turn did not
// end on a question stop). The delegation's identity is the batch delegation
// node that names childID (its tool call id, read from the parent's live
// delegation facts); the running-own-work count is the child's own live batch
// roots.
func (c *coordinator) childAwaitingQuestionSummary(childID string, elapsed time.Duration) (line string, ok bool) {
	if c == nil || childID == "" {
		return "", false
	}
	if ag := c.agentFor(childID); ag != nil && ag.IsSessionBusy(childID) {
		return "", false
	}
	msg, awaiting := c.childLastActivity(context.Background(), childID)
	if !awaiting {
		return "", false
	}
	question := ""
	if msg != nil {
		if block, is := subAgentQuestionBlockFromFinish(msg.FinishPart()); is {
			question = block
		}
	}
	if question == "" {
		return "", false
	}
	question = delegation.TrimChildQuestion(question)
	delegation := childID
	ownJobs := 0
	facts := coordinatorBatchCutoverFacts(c)
	if parent := c.childParentSession(childID); parent != "" {
		if nodes, err := facts.LiveDelegationNodes(context.Background(), parent); err == nil {
			for _, node := range nodes {
				if node.ChildSessionID == childID {
					if node.ToolCallID != "" {
						delegation = node.ToolCallID
					}
					break
				}
			}
		}
	}
	if own, _, err := facts.LiveWorkSummary(context.Background(), childID); err == nil {
		ownJobs = own
	}
	return fmt.Sprintf(
		"- %s (sub-agent, child session %s): AWAITING YOUR ANSWER for %s -- it asked: %s. Its own %d task(s) still run. Answer: agent(resume_session_id=%q, prompt=\"...\"); give up: stop_agent(child_session_id=%q).",
		delegation, childID, elapsed.Round(time.Second), question, ownJobs, childID, childID,
	), true
}

// childParentSession resolves childID's parent session id ("" when the
// session is unreadable or has no parent).
func (c *coordinator) childParentSession(childID string) string {
	if c == nil || c.sessions == nil {
		return ""
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sess, err := c.sessions.Get(ctx, childID)
	if err != nil {
		return ""
	}
	return sess.ParentSessionID
}

// validateAgentRoleInput checks model-only control fields before batch admission.
func validateAgentRoleInput(input json.RawMessage) error {
	var fields struct {
		Role RequestedModelRole `json:"role"`
	}
	if err := json.Unmarshal(input, &fields); err != nil {
		return fmt.Errorf("invalid agent role input: %w", err)
	}
	return nil
}

func (c *coordinator) refreshRequestedDelegationCall(ctx context.Context, parentID string, call SessionAgentCall) (SessionAgentCall, error) {
	ctx = withCallCredentials(ctx, call.Credentials)
	if call.CallOptions != nil {
		ctx = WithCallOptions(ctx, call.CallOptions)
	}
	if call.RoleContract != nil {
		if call.CallOptions == nil {
			call.CallOptions = &CallOptions{}
		}
		call.CallOptions.RoleContract = agentcall.CloneRoleContractForCall(call.RoleContract)
		ctx = WithCallOptions(ctx, call.CallOptions)
	}
	if call.CallOptions == nil || call.CallOptions.RoleContract == nil {
		if contract, contractErr := loadChildRoleContract(ctx, c.sessions, call.SessionID); contractErr != nil {
			return SessionAgentCall{}, contractErr
		} else if contract != nil {
			ctx = WithCallRoleContract(ctx, contract)
			call.CallOptions = callOptionsFrom(ctx)
		}
	}
	// A model pinned by a run flag survives a wake that lost the run's context.
	if call.RequestedModelRole.Builtin() && call.RequestedModelSource == callbeat.HbSourcePerCall && call.Credentials == nil && call.SmartModel != nil {
		return call, nil
	}
	cfg, _ := c.cfg.Snapshot()
	selected, err := c.resolveRequestedDelegationModel(ctx, cfg, parentID, call.RequestedModelRole)
	if err != nil {
		return SessionAgentCall{}, err
	}
	if call.CallOptions == nil {
		call.CallOptions = callOptionsFrom(ctx)
	} else if call.CallOptions.RoleContract == nil {
		call.CallOptions = callOptionsFrom(ctx)
	}
	call = drainctl.ApplyDrainModelOptions(call, selected.Model)
	call.ProviderOptions = modelkit.GetProviderOptions(call.SessionID, selected.Model, selected.Provider, newProviderAPIStore())
	call.RequestedModelSource = selected.Source
	return call, nil
}

// restoreRequestedDelegationCall validates the role without changing call authority.
func (c *coordinator) restoreRequestedDelegationCall(ctx context.Context, call SessionAgentCall) (SessionAgentCall, error) {
	if call.RoleContract != nil {
		call.CallOptions = WithRoleContractCopy(call.CallOptions, call.RoleContract)
		ctx = WithCallOptions(ctx, call.CallOptions)
	} else if call.CallOptions == nil || call.CallOptions.RoleContract == nil {
		contract, err := loadChildRoleContract(ctx, c.sessions, call.SessionID)
		if err != nil {
			return SessionAgentCall{}, err
		}
		if contract != nil {
			call.CallOptions = WithRoleContractCopy(call.CallOptions, contract)
			call.RoleContract = contract.Clone()
			ctx = WithCallOptions(ctx, call.CallOptions)
		}
	}
	if call.RequestedModelRole != "" && !call.RequestedModelRole.Valid() {
		return SessionAgentCall{}, ErrAgentRoleInvalid
	}
	if call.RequestedModelRole != "" && !call.RequestedModelRole.Builtin() {
		if call.CallOptions == nil || call.CallOptions.RoleContract == nil || call.CallOptions.RoleContract.Name != string(call.RequestedModelRole) {
			return SessionAgentCall{}, ErrAgentRoleUnconfigured
		}
		stored, err := loadChildRoleContract(ctx, c.sessions, call.SessionID)
		if err != nil {
			return SessionAgentCall{}, err
		}
		if stored == nil || !stored.Equal(call.CallOptions.RoleContract) {
			return SessionAgentCall{}, ErrAgentRoleMismatch
		}
		child, err := c.sessions.Get(ctx, call.SessionID)
		if err != nil {
			return SessionAgentCall{}, err
		}
		if child.ParentSessionID == "" {
			return SessionAgentCall{}, fmt.Errorf("%w: delegated role has no parent", ErrAgentRoleMismatch)
		}
		if call.Credentials == nil && c.drainCredentialBoundary(ctx, child.ID) {
			return SessionAgentCall{}, diskport.ErrCredentialBindingUnavailable
		}
		if call.SmartModel == nil {
			return c.refreshRequestedDelegationCall(ctx, child.ParentSessionID, call)
		}
		return call, nil
	}
	store, supported := c.sessions.(session.AgentModelRoleStore)
	if !supported {
		if call.RequestedModelRole != "" {
			return SessionAgentCall{}, fmt.Errorf("%w: model-role persistence unavailable", ErrAgentRoleUnconfigured)
		}
		return call, nil
	}
	saved, _, err := store.GetAgentModelRole(ctx, call.SessionID)
	if err != nil {
		return SessionAgentCall{}, err
	}
	if call.RequestedModelRole != "" && string(call.RequestedModelRole) != saved {
		return SessionAgentCall{}, ErrAgentRoleMismatch
	}
	if saved == "" {
		return call, nil
	}
	call.RequestedModelRole = RequestedModelRole(saved)
	if !call.RequestedModelRole.Valid() {
		return SessionAgentCall{}, ErrAgentRoleInvalid
	}
	child, err := c.sessions.Get(ctx, call.SessionID)
	if err != nil {
		return SessionAgentCall{}, err
	}
	if child.ParentSessionID == "" {
		return SessionAgentCall{}, fmt.Errorf("%w: delegated role has no parent", ErrAgentRoleMismatch)
	}
	if call.Credentials == nil && c.drainCredentialBoundary(ctx, child.ID) {
		return SessionAgentCall{}, diskport.ErrCredentialBindingUnavailable
	}
	return c.refreshRequestedDelegationCall(ctx, child.ParentSessionID, call)
}

func (c *coordinator) refuseLostRequestedRoleDriver(ctx context.Context, id string) error {
	store, supported := c.sessions.(session.AgentModelRoleStore)
	if !supported {
		return nil
	}
	role, _, err := store.GetAgentModelRole(ctx, id)
	if err != nil {
		return err
	}
	if role != "" {
		return fmt.Errorf("%w: delegated model-role driver unavailable", ErrAgentRoleUnconfigured)
	}
	return nil
}

type delegationRoleModel = delegation.DelegationRoleModel

// requestedRoleSlot remains the EX-0L built-in-slot helper.
func requestedRoleSlot(cfg *config.Config, parent session.Session, role RequestedModelRole) (config.SelectedModel, string, error) {
	if !role.Valid() || !role.Builtin() {
		return config.SelectedModel{}, "", ErrAgentRoleInvalid
	}
	selected := cfg.Models[config.SelectedModelType(role)]
	var provider, model, effort string
	switch config.SelectedModelType(role) {
	case config.SelectedModelTypeSmart:
		provider, model, effort = parent.SmartModelProvider, parent.SmartModelID, parent.SmartModelReasoningEffort
	case config.SelectedModelTypeFast:
		provider, model, effort = parent.FastModelProvider, parent.FastModelID, parent.FastModelReasoningEffort
	case config.SelectedModelTypeWorker:
		provider, model, effort = parent.WorkerModelProvider, parent.WorkerModelID, parent.WorkerModelReasoningEffort
	case config.SelectedModelTypeReviewer:
		provider, model, effort = parent.ReviewerModelProvider, parent.ReviewerModelID, parent.ReviewerModelReasoningEffort
	}
	source := callbeat.HbSourceSlotLive
	if provider != "" || model != "" {
		if provider == "" || model == "" {
			return config.SelectedModel{}, "", fmt.Errorf("%w: incomplete session slot for %s", ErrAgentRoleUnconfigured, role)
		}
		selected.Provider, selected.Model, selected.ReasoningEffort = provider, model, effort
		source = callbeat.HbSourceSessionOverride
	}
	if selected.Provider == "" || selected.Model == "" {
		return config.SelectedModel{}, "", fmt.Errorf("%w: %s", ErrAgentRoleUnconfigured, role)
	}
	return selected, source, nil
}

func (c *coordinator) resolveRequestedDelegationModel(ctx context.Context, cfg *config.Config, parentID string, role RequestedModelRole) (delegationRoleModel, error) {
	if contract := modelkit.SelectedRoleContractFrom(ctx); contract != nil {
		if contract.Name == "" || contract.Name != string(role) {
			return delegationRoleModel{}, ErrAgentRoleMismatch
		}
		if !role.Builtin() {
			return c.resolveRoleContractModel(ctx, cfg, parentID, contract)
		}
	}
	if !role.Valid() {
		return delegationRoleModel{}, ErrAgentRoleInvalid
	}
	if !role.Builtin() {
		contract, err := ResolveRoleContract(cfg, string(role), parentRoleContractFrom(ctx))
		if err != nil {
			return delegationRoleModel{}, err
		}
		return c.resolveRoleContractModel(ctx, cfg, parentID, contract)
	}
	creds := callCredentialsFrom(ctx)
	if creds != nil {
		if choice, covered := creds.Models[Role(role)]; covered {
			if choice.Provider == "" || choice.Model == "" {
				return delegationRoleModel{}, fmt.Errorf("%w: incomplete tenant %s slot", ErrAgentRoleUnconfigured, role)
			}
			model, provider, err := c.buildCredentialModel(ctx, cfg, creds, choice)
			if err != nil {
				return delegationRoleModel{}, fmt.Errorf("%w: tenant %s slot: %w", ErrAgentRoleUnconfigured, role, err)
			}
			return delegationRoleModel{Model: model, Provider: provider, Source: callbeat.HbSourcePerCall, Credentials: creds}, nil
		}
		if !creds.AllowConfiguredRoleFallback {
			return delegationRoleModel{}, fmt.Errorf("%w: tenant does not cover %s", ErrAgentRoleUnconfigured, role)
		}
	}
	if creds == nil && c.drainCredentialBoundary(ctx, parentID) {
		return delegationRoleModel{}, diskport.ErrCredentialBindingUnavailable
	}
	parent, err := c.sessions.Get(ctx, parentID)
	if err != nil {
		return delegationRoleModel{}, fmt.Errorf("resolve requested role parent: %w", err)
	}
	selected, source, err := requestedRoleSlot(cfg, parent, role)
	if flagged, ok := agentcall.ApplyRunDelegationModel(ctx, config.SelectedModelType(role), selected); ok {
		selected, source, err = flagged, callbeat.HbSourcePerCall, nil
	}
	if err != nil {
		return delegationRoleModel{}, err
	}
	provider, ok := cfg.Providers.Get(selected.Provider)
	if !ok {
		return delegationRoleModel{}, fmt.Errorf("%w: provider for %s", ErrAgentRoleUnconfigured, role)
	}
	model, _, err := c.buildModelsFromCfg(ctx, cfg, selected, selected, true)
	if err != nil {
		return delegationRoleModel{}, fmt.Errorf("%w: %s model: %w", ErrAgentRoleUnconfigured, role, err)
	}
	return delegationRoleModel{Model: model, Provider: provider, Source: source, Credentials: creds}, nil
}

func (c *coordinator) resolveRoleContractModel(ctx context.Context, cfg *config.Config, parentID string, contract *session.RoleContract) (delegationRoleModel, error) {
	if contract == nil || contract.Validate() != nil {
		return delegationRoleModel{}, fmt.Errorf("%w: invalid custom role contract", ErrAgentRoleUnconfigured)
	}
	creds := callCredentialsFrom(ctx)
	if creds != nil {
		if choice, covered := creds.Models[Role(contract.Name)]; covered {
			if choice.Provider == "" || choice.Model == "" {
				return delegationRoleModel{}, fmt.Errorf("%w: incomplete tenant %s slot", ErrAgentRoleUnconfigured, contract.Name)
			}
			model, provider, buildErr := c.buildCredentialModel(ctx, cfg, creds, choice)
			if buildErr != nil {
				return delegationRoleModel{}, fmt.Errorf("%w: tenant %s slot: %w", ErrAgentRoleUnconfigured, contract.Name, buildErr)
			}
			return delegationRoleModel{Model: model, Provider: provider, Source: callbeat.HbSourcePerCall, Credentials: creds}, nil
		}
		if !creds.AllowConfiguredRoleFallback {
			return delegationRoleModel{}, fmt.Errorf("%w: tenant does not cover %s", ErrAgentRoleUnconfigured, contract.Name)
		}
	}
	selected, source, err := modelkit.CurrentOrSnapshotRoleModel(cfg, contract)
	if err != nil {
		return delegationRoleModel{}, err
	}
	if creds == nil && parentID != "" && c.drainCredentialBoundary(ctx, parentID) {
		return delegationRoleModel{}, diskport.ErrCredentialBindingUnavailable
	}
	provider, ok := cfg.Providers.Get(selected.Provider)
	if !ok {
		return delegationRoleModel{}, fmt.Errorf("%w: provider for %s", ErrAgentRoleUnconfigured, contract.Name)
	}
	model, _, err := c.buildModelsFromCfg(ctx, cfg, selected, selected, true)
	if err != nil {
		return delegationRoleModel{}, fmt.Errorf("%w: %s model: %w", ErrAgentRoleUnconfigured, contract.Name, err)
	}
	return delegationRoleModel{Model: model, Provider: provider, Source: source, Credentials: creds}, nil
}

func parentRoleConfigFrom(ctx context.Context) (*config.Config, bool) {
	return delegation.ParentRoleConfigFrom(ctx)
}

func WithParentRoleConfigSnapshot(ctx context.Context, cfg *config.Config) context.Context {
	return delegation.WithParentRoleConfigSnapshot(ctx, cfg)
}

// parentRoleContractFrom deliberately remains a documented graph exception:
// its authority must come from the root toolwrap accessor (role_policy.go:70).
func parentRoleContractFrom(ctx context.Context) *session.RoleContract {
	return toolwrap.RoleContractFromContext(ctx)
}

func resolveDelegationRequestedRole(ctx context.Context, sessions session.Service, childID string, requested RequestedModelRole) (RequestedModelRole, error) {
	return delegation.ResolveDelegationRequestedRole(ctx, sessions, childID, requested)
}

func bindDelegationRoleContract(ctx context.Context, sessions session.Service, childID string, contract *session.RoleContract) error {
	return delegation.BindDelegationRoleContract(ctx, sessions, childID, contract)
}

func bindDelegationRequestedRole(ctx context.Context, sessions session.Service, childID string, requested RequestedModelRole) error {
	return delegation.BindDelegationRequestedRole(ctx, sessions, childID, requested)
}

// Published generations fence logout/relogin ABA at the next exchange.
// Unrelated reloads rotate reuse, without revoking an active response.
func (c *coordinator) codexWebSocketOptions() []codexprovider.WebSocketOptions {
	return responsesws.NewCodexWebSocketPolicyManager(coordinatorCodexWebSocketPolicyHost{coordinator: c}).CodexWebSocketOptions()
}

func (c *coordinator) currentCodexWebSocketPolicy() (codexprovider.WebSocketPolicy, config.NetworkConfig, error) {
	return responsesws.NewCodexWebSocketPolicyManager(coordinatorCodexWebSocketPolicyHost{coordinator: c}).CurrentCodexWebSocketPolicy()
}

// coordinatorCodexWebSocketPolicyHost is the root-side port adapter: the
// coordinator surface the codex WebSocket policy manager needs, exported
// only because the destination package has to see it.
type coordinatorCodexWebSocketPolicyHost struct {
	coordinator *coordinator
}

func (h coordinatorCodexWebSocketPolicyHost) ResponsesWSManager() *nettransport.ResponsesWSManager {
	return h.coordinator.responsesWSManager()
}

func (h coordinatorCodexWebSocketPolicyHost) ResponsesWSSnapshot() (*config.Config, uint64) {
	return h.coordinator.responsesWSSnapshot()
}

func (h coordinatorCodexWebSocketPolicyHost) ResponsesWSResolveHTTPClient(cfg *config.Config, providerCfg config.ProviderConfig) (*http.Client, error) {
	return h.coordinator.responsesWSResolveHTTPClient(cfg, providerCfg)
}

func (h coordinatorCodexWebSocketPolicyHost) ResponsesWSFallbackOpenaiProvider(baseURL, apiKey string, headers map[string]string, client *http.Client) (fantasy.Provider, error) {
	return h.coordinator.responsesWSFallbackOpenaiProvider(baseURL, apiKey, headers, client)
}

func (c *coordinator) responsesWSManager() *nettransport.ResponsesWSManager {
	return c.responsesWS
}

func (c *coordinator) responsesWSSnapshot() (*config.Config, uint64) {
	return c.cfg.Snapshot()
}

func (c *coordinator) responsesWSResolveHTTPClient(cfg *config.Config, providerCfg config.ProviderConfig) (*http.Client, error) {
	return modelkit.ResolveProviderHTTPClient(cfg, providerCfg)
}

func (c *coordinator) responsesWSFallbackOpenaiProvider(baseURL, apiKey string, headers map[string]string, client *http.Client) (fantasy.Provider, error) {
	return modelkit.BuildOpenaiProvider(baseURL, apiKey, headers, client)
}

func (c *coordinator) buildPublicResponsesProvider(pc config.ProviderConfig, baseURL, apiKey string, headers map[string]string, client *http.Client) (fantasy.Provider, error) {
	return responsesws.NewCodexWebSocketPolicyManager(coordinatorCodexWebSocketPolicyHost{coordinator: c}).BuildPublicResponsesProvider(pc, baseURL, apiKey, headers, client)
}

// ---- Provider error classification (from coordinator_retry_classify.go,
// lane agentretry): the retryClass partition and its drainctl seam.
// retryClass partitions a turn-terminating failure into "surface it" vs
// "transparently re-run it". See shouldRetryTurn for the policy.
type retryClass = drainctl.RetryClass

const (
	// classTerminal is an operator-actionable failure (quota wall, auth,
	// context overflow, bad request, user cancel) that must surface.
	classTerminal = drainctl.ClassTerminal
	// classTransient is a provider/network hiccup worth a re-run.
	classTransient = drainctl.ClassTransient
	// classRateLimit is a 429 non-quota overload: retryable with its own
	// dedicated wait budget.
	classRateLimit = drainctl.ClassRateLimit
)

// classifyProviderError delegates to the drainctl classifier. The seams
// carry the agent-package predicates: the WS-replay refusal and the hard
// provider-limit check, whose body is the original usage call shape
// (time.Now() and usage.DisplayZoneProvider read at the original point).
func classifyProviderError(err error) retryClass {
	return drainctl.ClassifyProviderError(err, errProviderPeakHours, drainctl.Seams{
		ReplayForbidden: modelkit.ResponsesWSReplayForbidden,
		HardProviderLimit: func(err error) bool {
			return usage.ClassifyHardProviderLimit(err, "", time.Now(), usage.DisplayZoneProvider) == usage.ProviderLimitHard
		},
	})
}

func isProviderClassifiable(err error) bool {
	return drainctl.IsProviderClassifiable(err, errProviderPeakHours)
}

// turnAttemptRefused reports whether err is an admission-shaped refusal:
// the call never started a provider turn, so there is no attempt outcome
// for the retry classifiers to act on. ErrSessionBusy (mailbox busy,
// agent_run.go) and ErrAgentShuttingDown (shutdown admission gate) are
// returned before any provider request begins; the OS session-lock busy
// error (runOwned) refuses after mailbox admission but before the first
// turn. R3-1: a refusal must never be reclassified as a transient turn
// failure — the stale/foreign message rows a concurrent caller left in
// the session are not this call's evidence.
func turnAttemptRefused(err error) bool {
	if errors.Is(err, ErrSessionBusy) || errors.Is(err, ErrAgentShuttingDown) {
		return true
	}
	var lockBusy *sessionlock.SessionLockBusyError
	return errors.As(err, &lockBusy)
}

// SetTurnRetryBackoffForTest shrinks the coordinator's first backoff before it
// retries a transient turn failure (10s in production), for tests in other
// packages that drive a real turn through a failing provider stub
// (`internal/app` cannot reach this package's _test.go files). The returned
// func restores the previous value; call it only after the App built under the
// shrunken value has shut down.
//
// It panics outside a test binary (testing.Testing()), so production code can
// never change the backoff.
func SetTurnRetryBackoffForTest(base time.Duration) (restore func()) {
	if !testing.Testing() {
		panic("agent.SetTurnRetryBackoffForTest called outside a test binary")
	}
	old := modelkit.StreamStallRetryBaseBackoff
	modelkit.StreamStallRetryBaseBackoff = base
	return func() { modelkit.StreamStallRetryBaseBackoff = old }
}

// The per-session system prompt, reconciled with the mode of the call that is
// about to run it (A24, docs/plans/2026-10-01-in-turn-progress-guard.md §4).
//
// A session's system prompt is persisted once and then reused by every later
// turn, while a call's tool set is rebuilt from the live config every turn. In
// the wguard turn (774 steps) the prompt had been saved before the operator
// configured a worker, so it had no rule 7 "Orchestrator mode" — and the turn
// that inherited it had no edit tool to obey, only a saved instruction to use
// one. The two generations disagreed for a whole turn and the model crawled
// files instead of delegating.
//
// A stored prompt records its own mode by carrying (or not carrying) the rule
// 7 marker, and a call states its own mode through resolvedOverrides
// .orchestrator — the same bool that went into prompt.Build for the tool set
// it pinned. One mismatch costs one rebuild-and-re-save per mode change, and
// after that the per-session prompt is a working cache again. The priority
// order of resolveTurnConfig is untouched: this decides what BECOMES the
// per-session prompt, not what wins over a pinned one.

func (c *coordinator) sessionPromptForCall(ctx context.Context, sessionID string, pinned *resolvedOverrides) string {
	return newSessionStateComponent(c).sessionPromptForCall(ctx, sessionID, pinned)
}

// sessionPromptForCall returns the system prompt this call's turn must run on:
// the session's stored prompt when it was built in the same mode as the call's
// tool set, and the call's own pinned.systemPrompt persisted over it when the
// two disagree (one cache miss per mode change). A session that has no stored
// prompt yet, or a pinned snapshot that could not build one, falls back to
// resolveSessionSystemPrompt — the resolve-and-persist path, unchanged.
func (s *sessionStateComponent) sessionPromptForCall(ctx context.Context, sessionID string, pinned *resolvedOverrides) string {
	if pinned != nil {
		sess, err := s.sessions().Get(ctx, sessionID)
		if err != nil {
			return ""
		}
		if sess.SystemPrompt != "" {
			storedMode := strings.Contains(sess.SystemPrompt, prompt.OrchestratorRuleMarker)
			if storedMode == pinned.orchestrator {
				return sess.SystemPrompt
			}
			if pinned.systemPrompt != "" {
				if err := s.sessions().UpdateSystemPrompt(ctx, sessionID, pinned.systemPrompt); err != nil {
					// The turn still runs on the prompt that matches its tool
					// set; a failed save only costs a rebuild next turn.
					slog.Warn("coordinator: failed to re-save system prompt for a mode change", "sessionID", sessionID, "err", err)
				}
				return pinned.systemPrompt
			}
		}
	}
	return s.host.resolveSessionSystemPrompt(ctx, sessionID)
}

// Freeing per-session in-memory state (R3B-8). A long-lived web process meets
// many sessions; the rehomed per-session runtime state (the hint counter and
// external-driver mirror, batch_rehome_coord_runtime.go) and the
// coordinator's auto-turn maps used to live as long as the process. The 60s
// pass (RecheckPass) sweeps what nothing refers to any more. State that means something until a human message (Stop's
// suspension, the bg-shell cap counters) of a session that still exists is NOT
// freed: dropping it would re-arm automatic turns.

type sessionStateHost interface {
	sweepIdleSessions() int
	sweepDeletedSessionState(ctx context.Context)
	sweepArbiterEntries()
	sweepArbiterEntriesAt(now time.Time)
	resolveSessionSystemPrompt(ctx context.Context, sessionID string) string
}

type sessionStateComponent struct {
	host        sessionStateHost
	sessions    func() session.Service
	driverHints func() *batchDriverHints
	arb         func() *arbiter
}

func newSessionStateComponent(c *coordinator) *sessionStateComponent {
	return &sessionStateComponent{
		host:        c,
		sessions:    func() session.Service { return c.sessions },
		driverHints: func() *batchDriverHints { return c.driverHints },
		arb:         func() *arbiter { return &c.arb },
	}
}

func (c *coordinator) sweepIdleSessions() int {
	return newSessionStateComponent(c).sweepIdleSessions()
}

func (c *coordinator) sweepArbiterEntries() {
	newSessionStateComponent(c).sweepArbiterEntries()
}

func (c *coordinator) sweepArbiterEntriesAt(now time.Time) {
	newSessionStateComponent(c).sweepArbiterEntriesAt(now)
}

func (c *coordinator) sweepDeletedSessionState(ctx context.Context) {
	newSessionStateComponent(c).sweepDeletedSessionState(ctx)
}

func (c *coordinator) sweepSessionState(ctx context.Context) {
	newSessionStateComponent(c).sweepSessionState(ctx)
}

// sweepIdleSessions drops the rehomed per-session runtime state that holds
// nothing: no external-driver mirror entry (batch_rehome_coord_runtime.go).
// (The launch gate moved to the arbiter state in R-ARB-2; its idle half is
// swept by sweepArbiterEntries below.) A dropped entry's hint counter starts
// again at zero -- harmless only while the gate is open: while a dormant gate
// records HintSeen, dropping the counter makes gateShut read the reset
// counter as "a newer fact" and reopens the gate with no fact at all. Entries
// whose gate still holds hint state are kept until it does not. The check is
// best effort: a pace that records its hint between the gate check and the
// delete can still lose the counter once (the cost is one extra gate
// evaluation; the next pace re-records the hint).
func (s *sessionStateComponent) sweepIdleSessions() int {
	candidates := s.driverHints().IdleCandidates()
	dropped := 0
	for _, id := range candidates {
		if s.arb().GateHoldsHint(id) {
			continue
		}
		// Re-check under the lock: a driver may have arrived while the
		// arbiter was asked.
		if s.driverHints().DropIfIdle(id) {
			dropped++
		}
	}
	return dropped
}

// sweepArbiterEntries frees arbiter entries whose every field is idle (no
// hold, no suspension, no cap counter, no chain, an expired-or-zero gate):
// such an entry is an open gate, exactly like a zero one. State that means
// something until a human message (a suspension, a spent cap) is kept.
func (s *sessionStateComponent) sweepArbiterEntries() {
	s.host.sweepArbiterEntriesAt(time.Now())
}

func (s *sessionStateComponent) sweepArbiterEntriesAt(now time.Time) {
	for _, id := range s.arb().SessionsWithState() {
		s.arb().DropIfIdle(id, now)
	}
}

// sweepDeletedSessionState drops the arbiter state of sessions that no longer
// exist (deleted): the only moment that state stops meaning anything without
// a human message.
func (s *sessionStateComponent) sweepDeletedSessionState(ctx context.Context) {
	if s.sessions() == nil {
		return
	}
	ids := s.arb().SessionsWithState()
	if len(ids) == 0 {
		return
	}
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for _, id := range ids {
		if _, err := s.sessions().Get(readCtx, id); !errors.Is(err, sql.ErrNoRows) {
			continue // alive, or unreadable right now: keep it
		}
		s.arb().DropSession(id)
	}
}

// sweepSessionState is the RecheckPass hook: all halves, best effort.
func (s *sessionStateComponent) sweepSessionState(ctx context.Context) {
	s.host.sweepIdleSessions()
	s.host.sweepArbiterEntries()
	s.host.sweepDeletedSessionState(ctx)
}

// continuationPrompt is a dispatch adapter: implementation lives in
// runtime/policy/retrycls (lane agentretry).
func continuationPrompt(prompt string, partial message.Message) string {
	return retrycls.ContinuationPrompt(prompt, partial)
}

// stampContinuationFollowup arms a retry-loop call as a continuation
// follow-up: it sets the fresh prompt (retrycls.ContinuationPrompt) and
// stamps the durable origin the persisted row will carry
// (CreateUserMessage): the structural marker
// retrycls.IsContinuationPrompt keys on (task #219). Prompt
// wording is forgeable by user content; this field is not.
// The stamp is a TRANSIENT SessionAgentCall-only marker: a
// "continuation:<channel>" variant (message.ContinuationOriginFrom) derived
// from the call's entry-channel origin, so the marker never erases
// provenance in flight. sessionprompt.PromptComponent converts it at
// creation time into the durable TextContent.ContinuationPrompt part
// (what retrycls.IsContinuationPrompt keys on) and persists
// message.OriginContinuationBase(call.Origin) — the original
// web/cli/sdk origin, byte-identical — so Drain's web model preference and
// the web composer's human-typed filter are unchanged. No external ingress
// can set the marker (sdk/client.go and internal/app/app_run_setup.go
// normalize any "continuation..." origin away; request types carry
// strings/origin, never ContentPart).
// Helper lives here (moved verbatim from coordinator_run.go's continuation
// branch for the file-ratchet) next to the continuationPrompt adapter it
// wraps; unexported, only coordinator_run.go calls it.
func stampContinuationFollowup(call *SessionAgentCall, prompt string, partial message.Message) {
	call.Prompt = continuationPrompt(prompt, partial)
	// Stamp the durable origin the persisted row carries
	// (CreateUserMessage): the structural marker
	// retrycls.IsContinuationPrompt keys on (task #219). Prompt
	// wording is forgeable by user content; this field is not.
	// Derived from the call's entry-channel origin so provenance
	// survives (see the helper's doc).
	call.Origin = message.ContinuationOriginFrom(call.Origin)
}

// isRateLimitError is a dispatch adapter: implementation lives in
// runtime/policy/retrycls (lane agentretry).
func isRateLimitError(err error) bool { return retrycls.IsRateLimitError(err) }

// rateLimitWaitFor is a dispatch adapter: implementation lives in
// runtime/policy/retrycls (lane agentretry).
func rateLimitWaitFor(err error, prior int) time.Duration {
	return retrycls.RateLimitWaitFor(err, prior)
}

// IsContinuationPrompt is the exported continuation-prompt recognizer
// (implementation: runtime/policy/retrycls.IsContinuationPrompt, lane
// agentretry); kept as the package's public API for internal/app. Takes the
// whole message: recognition keys on the durable Origin stamp
// (message.OriginContinuation), not the prompt wording (task #219).
func IsContinuationPrompt(msg message.Message) bool { return retrycls.IsContinuationPrompt(msg) }

// externalMCPProxy implements cliprovider.ExternalMCPProxy by delegating to
// the internal mcp package for tool listing and execution.
type externalMCPProxy struct {
	cfg   *config.ConfigStore
	owner *mcp.Owner
}

func (p *externalMCPProxy) ListTools() []cliprovider.ExternalMCPTool {
	var result []cliprovider.ExternalMCPTool
	// Read path stays on the package wrappers: the registry maps are shared
	// name-keyed state; the IsConfigured cfg filter IS the isolation mechanism.
	for serverName, tools := range mcp.Tools() {
		if !mcp.IsConfigured(p.cfg, serverName) {
			continue
		}
		for _, t := range tools {
			result = append(result, cliprovider.ExternalMCPTool{
				ServerName:  serverName,
				Name:        t.Name,
				Description: t.Description,
				InputSchema: t.InputSchema,
			})
		}
	}
	return result
}

func (p *externalMCPProxy) CallTool(ctx context.Context, serverName, toolName, inputJSON string) (string, error) {
	result, err := p.owner.RunTool(ctx, p.cfg, serverName, toolName, inputJSON)
	if err != nil {
		return "", err
	}
	return result.Content, nil
}

// BatchChildTools shapes a batch child's question toolset. A CLI child also
// gets its own pinned registry, which the CLI bridge resolves through the
// trusted invocation; the registry id is empty for other children.
// providerID is that of the model this call runs on, which may override the
// agent's own. The caller runs release, set on success, after the child's run.
func (h coordinatorSubAgentHost) BatchChildTools(agent SessionAgent, ctx context.Context, providerID string) ([]fantasy.AgentTool, string, func(), error) {
	sa, ok := agent.(*sessionAgent)
	if !ok {
		return nil, "", func() {}, nil
	}
	tools, err := buildBatchQuestionTools(sa.tools.Copy(), ctx)
	if err != nil {
		return nil, "", nil, err
	}
	if providerID != cliprovider.ProviderID {
		return tools, "", func() {}, nil
	}
	if _, ok := state.BridgeInvocationFrom(ctx); !ok {
		return nil, "", nil, errors.New("batch child CLI bridge invocation unavailable")
	}
	binding := coordinatorBatchBindingFor(h.coordinator)
	if binding == nil || binding.ingress == nil || binding.diskBindings == nil {
		return nil, "", nil, errors.New("batch child CLI bridge ingress unavailable")
	}
	registryID, err := binding.ingress.PinLeafRegistry(toolwrap.NewPolicyToolBuildForContext(ctx, tools).Leaves)
	if err != nil {
		return nil, "", nil, err
	}
	instance := uuid.NewString()
	if err := binding.diskBindings.acquireConstruction("", registryID, instance); err != nil {
		return nil, "", nil, err
	}
	release := func() {
		binding.diskBindings.release(diskOwnerKey{kind: diskOwnerConstruction, instance: instance, registryID: registryID})
	}
	return tools, registryID, release, nil
}
