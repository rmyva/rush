package agent

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/provider/cliprovider"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchadapter/subagents"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchcore"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchflow"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst/diskport"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchlife"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/drainctl"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/callbeat"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/provauth"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/retrycls"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/supervision"
	toolwrap "github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/wakectl"
	"github.com/PHPCraftdream/rush/internal/config"
	sessionstate "github.com/PHPCraftdream/rush/internal/session"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	sessionwake "github.com/PHPCraftdream/rush/internal/session/state/sessionwake"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

const codexRecoveryNudge = "Continue the original request using the conversation above. Do not repeat completed work."

// Codex-context-rejection helpers moved to provauth (recovery.go, lane
// agentretry); these thin delegates keep the existing agent-package call
// sites.

func codexContextRejectedBeforeOutput(err error) bool {
	return provauth.CodexContextRejectedBeforeOutput(err)
}

func cloneRecoveryAttachments(attachments []message.Attachment) []message.Attachment {
	return provauth.CloneRecoveryAttachments(attachments)
}

func retainHistoryBoundary(msgs []message.Message, userID string) (int, bool) {
	return provauth.RetainHistoryBoundary(msgs, userID)
}

func (a *sessionAgent) snapshotCodexRecovery(call SessionAgentCall, sess session.Session) *codexRecoveryState {
	if a.coord == nil || a.coord.Cfg() == nil {
		return nil
	}
	cfg, _ := a.coord.Cfg().Snapshot()
	creds := call.Credentials
	if creds != nil {
		copy := creds.Clone()
		creds = &copy
	}
	return &codexRecoveryState{
		Cfg: cfg, Session: sess, Creds: creds, UserID: call.ExistingMessageID,
		MaxTokens: call.MaxTokens, MaxCost: call.MaxCost, TargetMaxOutput: call.MaxOutputTokens,
	}
}

func (a *sessionAgent) recoveryWorker(ctx context.Context, state *codexRecoveryState) (*SummarizeSnapshot, error) {
	if state == nil || state.Cfg == nil || a.coord == nil || a.coord.Cfg() == nil {
		return nil, errors.New("automatic context recovery has no pinned worker configuration")
	}
	var model Model
	var providerCfg config.ProviderConfig
	if state.Creds != nil {
		choice, covered := state.Creds.Models[RoleWorker]
		if covered {
			var err error
			model, providerCfg, err = a.coord.BuildCredentialModel(ctx, state.Cfg, state.Creds, choice)
			if err != nil {
				return nil, fmt.Errorf("pinned credential worker is unavailable: %w", err)
			}
		} else if !state.Creds.AllowConfiguredRoleFallback {
			return nil, errors.New("pinned credential set does not cover the worker role")
		} else {
			selected, _, err := requestedRoleSlot(state.Cfg, state.Session, RequestedModelRole(config.SelectedModelTypeWorker))
			if err != nil {
				return nil, fmt.Errorf("pinned worker role is unavailable: %w", err)
			}
			var ok bool
			providerCfg, ok = state.Cfg.Providers.Get(selected.Provider)
			if !ok {
				return nil, fmt.Errorf("pinned worker provider %q is unavailable", selected.Provider)
			}
			if providerCfg.Type == cliprovider.ProviderType {
				return nil, fmt.Errorf("automatic context recovery cannot use CLI worker provider %q", selected.Provider)
			}
			model, _, err = a.coord.BuildModelsFromCfg(ctx, state.Cfg, selected, selected, false)
			if err != nil {
				return nil, fmt.Errorf("pinned worker model is unavailable: %w", err)
			}
		}
	} else {
		if a.coord.DrainCredentialBoundary(ctx, state.Session.ID) {
			return nil, diskport.ErrCredentialBindingUnavailable
		}
		selected, _, err := requestedRoleSlot(state.Cfg, state.Session, RequestedModelRole(config.SelectedModelTypeWorker))
		if err != nil {
			return nil, fmt.Errorf("pinned worker role is unavailable: %w", err)
		}
		var ok bool
		providerCfg, ok = state.Cfg.Providers.Get(selected.Provider)
		if !ok {
			return nil, fmt.Errorf("pinned worker provider %q is unavailable", selected.Provider)
		}
		if providerCfg.Type == cliprovider.ProviderType {
			return nil, fmt.Errorf("automatic context recovery cannot use CLI worker provider %q", selected.Provider)
		}
		model, _, err = a.coord.BuildModelsFromCfg(ctx, state.Cfg, selected, selected, false)
		if err != nil {
			return nil, fmt.Errorf("pinned worker model is unavailable: %w", err)
		}
	}
	if err := checkPeakHours(providerCfg); err != nil {
		return nil, err
	}
	return &SummarizeSnapshot{
		Model: model, ProviderOptions: modelkit.GetProviderOptions(state.Session.ID, model, providerCfg, newProviderAPIStore()),
		PromptPrefix: providerCfg.SystemPromptPrefix, ProviderCfg: providerCfg,
	}, nil
}

func (a *sessionAgent) recoverCodexContext(ctx context.Context, call SessionAgentCall, model Model, prefix string, state *codexRecoveryState) (SessionAgentCall, bool, error) {
	if state == nil || state.Attempted.Swap(true) {
		return SessionAgentCall{}, false, errors.New("automatic context recovery budget exhausted")
	}
	if err := ctx.Err(); err != nil {
		return SessionAgentCall{}, false, err
	}
	if state.UserID == "" {
		return SessionAgentCall{}, false, errors.New("automatic context recovery cannot identify the original user message")
	}
	if state.TargetModel.Model == nil {
		state.TargetModel = model
	}
	if state.TargetPrefix == "" {
		state.TargetPrefix = prefix
	}
	if state.TargetModel.Model == nil || state.TargetModel.ModelCfg.Model == "" {
		return SessionAgentCall{}, false, errors.New("automatic context recovery has no captured target model")
	}
	worker, err := a.recoveryWorker(ctx, state)
	if err != nil {
		return SessionAgentCall{}, false, err
	}
	if worker.Model.CatwalkCfg.ContextWindow <= 0 {
		return SessionAgentCall{}, false, errors.New("automatic context recovery requires known worker context metadata")
	}
	workerMaxOutput := provauth.EffectiveMaxOutputTokens(worker.Model, 0)
	if workerMaxOutput <= 0 || workerMaxOutput >= int64(worker.Model.CatwalkCfg.ContextWindow) {
		return SessionAgentCall{}, false, errors.New("automatic context recovery requires known worker output reserve")
	}
	if state.MaxCost > 0 {
		budget, budgetErr := a.sessions.SubtreeBudget(ctx, call.SessionID)
		if budgetErr != nil {
			return SessionAgentCall{}, false, fmt.Errorf("automatic context recovery cannot read cost budget: %w", budgetErr)
		}
		if budget >= state.MaxCost {
			return SessionAgentCall{}, false, errors.New("automatic context recovery exhausted the call cost cap")
		}
	}
	if state.MaxTokens > 0 && state.MaxTokens-state.Spent.Load() <= 0 {
		return SessionAgentCall{}, false, errors.New("automatic context recovery exhausted the call token cap")
	}
	if err := ctx.Err(); err != nil {
		return SessionAgentCall{}, false, err
	}
	if err := a.runSummarizeSilentForRecovery(ctx, call.SessionID, worker.ProviderOptions, worker.Model, worker.PromptPrefix, state.UserID, workerMaxOutput, state); err != nil {
		return SessionAgentCall{}, false, fmt.Errorf("automatic context recovery summary failed: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return SessionAgentCall{}, false, err
	}
	updated, err := a.sessions.Get(ctx, call.SessionID)
	if err != nil {
		return SessionAgentCall{}, false, fmt.Errorf("reload session after automatic summary: %w", err)
	}
	persisted, err := a.getSessionMessages(ctx, updated)
	if err != nil {
		return SessionAgentCall{}, false, fmt.Errorf("reload history after automatic summary: %w", err)
	}
	if updated.SummaryMessageID == "" || len(persisted) == 0 {
		return SessionAgentCall{}, false, errors.New("automatic context recovery did not persist a usable summary")
	}
	continuation := call
	continuation.Prompt = codexRecoveryNudge
	continuation.Attachments = cloneRecoveryAttachments(state.TargetAttachments)
	continuation.Tools = append([]fantasy.AgentTool(nil), state.TargetTools...)
	continuation.SmartModel = &state.TargetModel
	pinnedPrefix := state.TargetPrefix
	continuation.SystemPromptPrefix = &pinnedPrefix
	continuation.ExistingMessageID = state.UserID
	continuation.MaxOutputTokens = state.TargetMaxOutput
	continuation.RecoveryContinuation = true
	continuation.CompactionContinuation = true
	continuation.Recovery = state
	continuation.RecoverySpentTokens = state.Spent.Load()
	return continuation, true, nil
}

func addRecoveryUsage(state *codexRecoveryState, usage fantasy.Usage) {
	if state != nil {
		state.Spent.Add(provauth.AddStepUsageTokens(0, usage))
	}
}

// cleanupUncommittedSummary, recoveryInputCapacity and
// recoverySummarySystemMessages moved to provauth (recovery.go /
// summary_budget.go) as CleanupUncommittedSummary, RecoveryInputCapacity and
// RecoverySummarySystemMessages (DM3 chunk E).

func (a *sessionAgent) checkRecoverySummaryInput(ctx context.Context, sessionID string, summary message.Message, tail, pinned []message.Message, todos []session.Todo, state *codexRecoveryState) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, err := a.sessions.Get(ctx, sessionID); err != nil {
		return errors.New("automatic context recovery cannot reload target session")
	}
	candidate := make([]message.Message, 0, 1+len(tail)+len(pinned))
	candidate = append(candidate, pinned...)
	visibleSummary := summary.Clone()
	visibleSummary.Role = message.User
	candidate = append(candidate, visibleSummary)
	candidate = append(candidate, tail...)
	prepared, files := a.preparePrompt(candidate, todos, state.TargetModel.Model.Provider(), state.TargetAttachments...)
	prepared = a.workaroundProviderMediaLimitations(prepared, state.TargetModel)
	prepared = append(prepared, fantasy.NewUserMessage(codexRecoveryNudge))
	prepared = append([]fantasy.Message{fantasy.NewSystemMessage(state.TargetSystem)}, prepared...)
	return provauth.RecoveryInputCapacity(state.TargetModel, state.TargetMaxOutput, state.TargetPrefix, prepared, files, state.TargetTools)
}

func (a *sessionAgent) accountRecoverySummary(ctx context.Context, sessionID, messageID string, model Model, usage fantasy.Usage, cost float64, snapshot session.Session) error {
	var errs []error
	if cost != 0 {
		if _, err := a.sessions.IncrementCost(ctx, sessionID, cost); err != nil {
			errs = append(errs, err)
		}
	}
	if snapshot.ID != "" {
		if err := a.sessions.SetUsage(ctx, sessionID, snapshot.PromptTokens, snapshot.CompletionTokens); err != nil {
			errs = append(errs, err)
		}
	}
	callbeat.AddHeartbeatUsage(ctx, model.Model.Provider(), model.Model.Model(), usage, cost)
	a.recordMessageUsage(ctx, sessionID, messageID, model, usage, cost, false)
	return errors.Join(errs...)
}

func (a *sessionAgent) checkRecoverySummaryCost(ctx context.Context, sessionID string, maxCost, delta float64) error {
	if maxCost <= 0 {
		return nil
	}
	spent, err := a.sessions.SubtreeBudget(ctx, sessionID)
	if err != nil {
		return errors.New("automatic context recovery cannot verify the call cost cap")
	}
	if spent+delta > maxCost {
		return errors.New("automatic context recovery summary would exceed the call cost cap")
	}
	return nil
}

// ---- supervision (moved from supervision.go) and wake-scheduler adapters
// (moved from supervision.go's tail): thin root coordinator adapters over
// the supervision component (internal/agent/runtime/policy/supervision) and
// wakectl. No new root file; folded here.

// recheckDebtCheckBudget bounds ONLY the launch-decision reads in wakeSession
// (B1 fix): a var, not a const, so a test can shrink it to reproduce "the
// debt check's own budget must never bound the Drain turn it triggers" at
// test timescale instead of a real 30s wait.
var recheckDebtCheckBudget = 30 * time.Second

func (c *coordinator) supervisionForCall() *supervision.Registry {
	if c == nil {
		return nil
	}
	return c.supervision
}

func (c *coordinator) resolveSupervisionConfig(ctx context.Context) supervision.Config {
	return c.supervisionForCall().ResolveConfig(ctx, c.supervisionPorts())
}

func (c *coordinator) noteWorkStarted(ctx context.Context, sessionID string) {
	c.supervisionForCall().NoteWorkStarted(ctx, sessionID, c.supervisionPorts())
}

func (c *coordinator) recordProgress(sessionID string) {
	c.supervisionForCall().RecordProgress(sessionID, c.supervisionPorts())
}

func (c *coordinator) pushDeadlineOnTurnEnd(sessionID string) {
	c.supervisionForCall().PushDeadlineOnTurnEnd(sessionID, c.supervisionPorts())
}

func (c *coordinator) clearSupervisionIfPresent(sessionID string) {
	c.supervisionForCall().ClearIfPresent(sessionID)
}

func (c *coordinator) supervisionWorkOpen(sessionID string) bool {
	return c.supervisionForCall().WorkOpen(sessionID, c.supervisionPorts())
}

func (c *coordinator) handleSupervisionDeadline(rootSessionID string, generation uint64) {
	c.supervisionForCall().HandleDeadline(rootSessionID, generation, c.supervisionPorts(), c.wakeSession)
}

func (c *coordinator) buildSupervisionSummaryAt(now time.Time, rootSessionID string, tickNum int, interval time.Duration, paused bool) string {
	return c.supervisionForCall().BuildSummaryAt(now, rootSessionID, tickNum, interval, paused, c.supervisionPorts())
}

func (c *coordinator) onSessionIdleHook(sessionID string) {
	c.supervisionForCall().OnSessionIdleHook(sessionID, c.supervisionReleasePorts(), &c.releaseWG)
}

func (c *coordinator) admitCallback(wg *sync.WaitGroup) (context.Context, bool) {
	return c.supervisionForCall().AdmitCallback(wg, c.supervisionCallbackState())
}

func (c *coordinator) callbackContextLocked() context.Context {
	return c.supervisionCallbackState().EnsureContext()
}

func (c *coordinator) afterRelease(sessionID string) {
	c.supervisionForCall().AfterRelease(sessionID, c.supervisionPorts(), c.supervisionReleasePorts(), &c.releaseWG)
}

func (c *coordinator) afterReleaseContext(ctx context.Context, sessionID string) {
	c.supervisionForCall().AfterReleaseContext(ctx, sessionID, c.supervisionPorts(), c.supervisionReleasePorts(), c.wakeSession)
}

func (c *coordinator) releaseChildDriverIfScopeClosed(ctx context.Context, sessionID string) {
	c.supervisionForCall().ReleaseChildDriverIfScopeClosed(ctx, sessionID, c.supervisionPorts())
}

func (c *coordinator) supervisionCallbackState() supervision.CallbackState {
	return supervision.CallbackState{Mu: &c.callbackMu, Closing: &c.callbackClosing, Ctx: &c.callbackCtx, Cancel: &c.callbackCancel}
}

// supervisionPorts is the core supervision.Ports over this coordinator.
func (c *coordinator) supervisionPorts() supervision.Ports {
	return coordinatorSupervisionHost{c}
}

// supervisionReleasePorts is the release supervision.ReleasePorts over this
// coordinator.
func (c *coordinator) supervisionReleasePorts() supervision.ReleasePorts {
	return coordinatorSupervisionHost{c}
}

// coordinatorSupervisionHost implements both supervision.Ports and
// supervision.ReleasePorts over the coordinator; unexported because only
// this package constructs it.
type coordinatorSupervisionHost struct{ coordinator *coordinator }

func (h coordinatorSupervisionHost) ConfigStore() *config.ConfigStore {
	return h.coordinator.cfg
}

func (h coordinatorSupervisionHost) LookupDriver(sessionID string) (toolwrap.Driver, bool) {
	return h.coordinator.subAgentDrivers.Get(sessionID)
}

func (h coordinatorSupervisionHost) ArmSupervisionDeadline(deadline time.Time, fire func()) {
	h.coordinator.timeouts.ArmFunc(deadline, fire)
}

func (h coordinatorSupervisionHost) HandleSupervisionDeadline(sessionID string, generation uint64) {
	h.coordinator.handleSupervisionDeadline(sessionID, generation)
}

func (h coordinatorSupervisionHost) BatchCutoverFacts() agentcall.BatchCutoverFacts {
	return coordinatorBatchCutoverFacts(h.coordinator)
}

func (h coordinatorSupervisionHost) AgentFor(sessionID string) SessionAgent {
	return h.coordinator.agentFor(sessionID)
}

func (h coordinatorSupervisionHost) SessionNoticeStore() *sessionstate.SessionNoticeStore {
	return h.coordinator.sessionNoticeStore()
}

func (h coordinatorSupervisionHost) AdmitCallback(wg *sync.WaitGroup) (context.Context, bool) {
	return h.coordinator.admitCallback(wg)
}

func (h coordinatorSupervisionHost) AfterReleaseContext(ctx context.Context, sessionID string) {
	h.coordinator.afterReleaseContext(ctx, sessionID)
}

func (h coordinatorSupervisionHost) RunReleaseCallbackHook(ctx context.Context) {
	c := h.coordinator
	if c.releaseCallbackHook != nil {
		c.releaseCallbackHook(ctx)
	}
}

func (h coordinatorSupervisionHost) NoteSubAgentChildRunEnded(sessionID string) {
	h.coordinator.noteSubAgentChildRunEnded(sessionID)
}

func (h coordinatorSupervisionHost) SessionService() session.Service {
	if h.coordinator == nil {
		return nil
	}
	return h.coordinator.sessions
}

func (h coordinatorSupervisionHost) AutoResumeSuspended(sessionID string) bool {
	return h.coordinator.autoResumeSuspended(sessionID)
}

func (h coordinatorSupervisionHost) ReleaseDriverGeneration(sessionID string, generation uint64) {
	h.coordinator.releaseDriverGeneration(sessionID, generation)
}

type wakeScheduleWorker = wakectl.Scheduler

func (c *coordinator) wakeWorker() *wakeScheduleWorker {
	if c == nil {
		return nil
	}
	return c.wakeScheduler
}

func (c *coordinator) wakeBuildErrorPorts() wakectl.BuildErrorPorts {
	return wakectl.BuildErrorPorts{
		IsProcessDependencyUnavailable: func(err error) bool {
			return errors.Is(err, ErrDiskProviderUnavailable) || errors.Is(err, diskport.ErrCredentialBindingUnavailable)
		},
		ClearFromRecheckSet: c.clearFromRecheckSet,
		NoteDrainRefused:    c.noteDrainRefused,
	}
}

func (c *coordinator) wakeLaunchPorts() wakectl.LaunchPorts {
	return wakectl.LaunchPorts{
		BuildErrorPorts:  c.wakeBuildErrorPorts(),
		BumpHint:         func(id string) { c.driverHints.BumpHint(id) },
		IsExternalDriver: func(id string) bool { return c.driverHints.IsExternalDriver(id) },
		DecisionBudget:   func() time.Duration { return recheckDebtCheckBudget },
		Decide: func(ctx context.Context, id string, fact bool) (bool, drainctl.DrainVerdict, error) {
			debt, verdict, err := c.drainDecision(ctx, id, fact)
			return debt, drainctl.DrainVerdict{Kind: verdict.Kind, Recheck: verdict.Recheck}, err
		},
		AddToRecheckSet: c.addToRecheckSet,
		PrepareDrain: func(ctx context.Context, id string) (func(context.Context) error, func(), error) {
			call, prep, err := c.drainCallFor(ctx, id)
			if err != nil {
				return nil, nil, err
			}
			var release func()
			if prep != nil {
				release = func() { prep.release() }
			}
			return func(ctx context.Context) error {
				_, err := c.agentFor(id).Run(ctx, call)
				return err
			}, release, nil
		},
	}
}

// wakeScheduler is the cancellation-only view the await-timer cleanup holds;
// the type itself lives in wakectl.
type wakeScheduler = wakectl.CancellationView

func (c *coordinator) wakeSchedulerFor() (*wakeScheduler, error) {
	s, err := c.wakeWorker().RequireScheduler()
	if err != nil {
		return nil, err
	}
	return wakectl.NewCancellationView(s), nil
}

// WakeScheduleController is the optional interface the App asserts the
// Coordinator to when wiring the stage-4b wake-schedule worker
// (internal/app). Deliberately NOT part of the Coordinator interface
// itself: every test fake implementing Coordinator would have to grow the
// two methods for nothing (same reasoning as
// coordinator_work_scope.go's own not-on-the-interface note).
type WakeScheduleController = wakectl.WakeScheduleController

func (c *coordinator) SetWakeScheduleStore(store *sessionwake.WakeScheduleStore) {
	if c != nil {
		wakectl.SetWakeScheduleStore(&c.wakeScheduler, store, c)
	}
}

func (c *coordinator) StopWakeScheduler() { c.wakeWorker().Stop() }

func (c *coordinator) WakeSchedulerNotify() { c.wakeWorker().Notify() }

// Coordinator rate-limit wait budget (429 non-quota); the wait schedule
// lives in runtime/policy/retrycls.
var (
	errRateLimitBudgetExhausted = errors.New("coordinator: rate limit retry budget exhausted")
	rateLimitBudget             = 30 * time.Minute
	rateLimitWaitTick           = 500 * time.Millisecond
)

// SetRateLimitBudgetForTest overrides the rate-limit wait budget for tests.
func SetRateLimitBudgetForTest(d time.Duration) (restore func()) {
	if !testing.Testing() {
		panic("SetRateLimitBudgetForTest called outside a test binary")
	}
	old := rateLimitBudget
	rateLimitBudget = d
	return func() { rateLimitBudget = old }
}

// waitRateLimit sleeps out wait in steps, consuming rateLimitBudget.
func (c *coordinator) waitRateLimit(ctx context.Context, sessionID string, wait time.Duration, spent *time.Duration) error {
	remaining := wait
	for remaining > 0 {
		live := c.hasLiveTreeWork(sessionID)
		if !live && *spent >= rateLimitBudget {
			return errRateLimitBudgetExhausted
		}
		step := rateLimitWaitTick
		if step > remaining {
			step = remaining
		}
		if !live && rateLimitBudget-*spent < step {
			step = rateLimitBudget - *spent
		}
		timer := time.NewTimer(step)
		if observe, ok := retrycls.RateLimitWaitObservationFrom(ctx); ok {
			observe()
		}
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		if !live {
			*spent += step
		}
		remaining -= step
	}
	return nil
}

// RateLimitNotifier is the optional coordinator extension the app installs
// to surface each provider rate-limit wait to the operator.
type RateLimitNotifier interface {
	SetRateLimitNotify(f func(sessionID string, until time.Time, attempt int))
}

// SetRateLimitNotify installs the per-wait callback.
func (c *coordinator) SetRateLimitNotify(f func(sessionID string, until time.Time, attempt int)) {
	if f == nil {
		return
	}
	c.rateLimitNotify.Store(&f)
}

// notifyRateLimitWait invokes the installed callback, if any.
func (c *coordinator) notifyRateLimitWait(sessionID string, until time.Time, attempt int) {
	if f := c.rateLimitNotify.Load(); f != nil {
		(*f)(sessionID, until, attempt)
	}
}

// notifyRateLimitWaitContext reports one provider rate-limit wait to the
// run's own sink when it has one, falling back to the legacy app-installed
// callback otherwise. Same line format the removed app-wide callback wrote.
func (c *coordinator) notifyRateLimitWaitContext(ctx context.Context, sessionID string, until time.Time, attempt int) {
	if w := RateLimitNotifySinkFrom(ctx); w != nil {
		fmt.Fprintf(w, "rush run: session %q waiting for provider rate limit until %s (attempt %d)\n",
			sessionID, until.Format("15:04"), attempt)
		return
	}
	c.notifyRateLimitWait(sessionID, until, attempt)
}

// coordinatorBatchGlueHost adapts *coordinator onto the batchflow
// BatchCutoverGlueHost and BatchCutoverGlueRuntimeHost ports (the moved
// batchCutoverGlueHost split into two cohesive ports; method names exported
// for cross-package interface satisfaction).
type coordinatorBatchGlueHost struct{ coordinator *coordinator }

// batchCutoverGlueComponent is the thin root handle over the moved
// batchflow component; it preserves the historical unexported
// driverMarkerStore() call site in drain_component.go.
type batchCutoverGlueComponent struct {
	*batchflow.BatchCutoverGlueComponent
}

func (c batchCutoverGlueComponent) driverMarkerStore() batchflow.BatchDriverClaimer {
	return c.DriverMarkerStore()
}

func newBatchCutoverGlueComponent(c *coordinator) batchCutoverGlueComponent {
	h := coordinatorBatchGlueHost{coordinator: c}
	return batchCutoverGlueComponent{batchflow.NewBatchCutoverGlueComponent(h, h, func() {
		if seam := readTurnFactsGateSeam.Load(); seam != nil {
			(*seam)()
		}
	})}
}

func (h coordinatorBatchGlueHost) Nil() bool { return h.coordinator == nil }

func (h coordinatorBatchGlueHost) DriverClaimer() batchflow.BatchDriverClaimer {
	return h.coordinator.batchDriverClaimer
}

func (h coordinatorBatchGlueHost) BGArrival() *subagents.ContextMutex {
	return &h.coordinator.bgArrival
}

func (h coordinatorBatchGlueHost) ForeignLiveDriver(ctx context.Context, sessionID string) (bool, error) {
	return h.coordinator.foreignLiveDriver(ctx, sessionID)
}

func (h coordinatorBatchGlueHost) Sessions() session.Service {
	return h.coordinator.sessions
}

func (h coordinatorBatchGlueHost) DurableChild(ctx context.Context, sessionID string) (bool, error) {
	return h.coordinator.isDurableDelegationChild(ctx, sessionID)
}

func (h coordinatorBatchGlueHost) AutonomyConfigured() bool { return h.coordinator.cfg != nil }

func (h coordinatorBatchGlueHost) AutonomyEnabled() bool {
	return h.coordinator.autonomyEnabled()
}

func (h coordinatorBatchGlueHost) ArbSnapshot(sessionID string) drainctl.ArbiterSnapshot {
	return h.coordinator.arb.Snapshot(sessionID)
}

func (h coordinatorBatchGlueHost) DriverHints() *batchlife.DriverHints {
	return h.coordinator.driverHints
}

func (h coordinatorBatchGlueHost) StopTree(sessionID string) {
	h.coordinator.stopTree(sessionID)
}

func (h coordinatorBatchGlueHost) CutoverFacts() agentcall.BatchCutoverFacts {
	return coordinatorBatchCutoverFacts(h.coordinator)
}

func (h coordinatorBatchGlueHost) RerunRuntime() (batchcore.RunnerHandle, string, *sessionstate.BatchStore) {
	return batchRerunRuntime(h.coordinator)
}

// heldQuestionAwaitRefusal is the root AwaitTasks gate: a non-empty route
// set (or an unreadable read) refuses the await before any sleep/timer is
// armed. A coordinator whose facts lack the capability never gates.
func (c *coordinator) heldQuestionAwaitRefusal(ctx context.Context, owner string) error {
	return newBatchCutoverGlueComponent(c).HeldQuestionAwaitRefusal(ctx, owner)
}

// batchHeldQuestionResumeRefusal запрещает новый Run при held-вопросе.
// Ошибка чтения не доказывает отсутствие hold; legacy без capability не меняем.
func (c *coordinator) batchHeldQuestionResumeRefusal(ctx context.Context, owner, child string) string {
	return newBatchCutoverGlueComponent(c).BatchHeldQuestionResumeRefusal(ctx, owner, child)
}

// batchHeldQuestionResumeHint is the resume-error suffix for
// runSubAgent's refusal branches: "" when the capability is absent, the
// read fails, or no route exists.
func (c *coordinator) batchHeldQuestionResumeHint(ctx context.Context, owner string) string {
	return newBatchCutoverGlueComponent(c).BatchHeldQuestionResumeHint(ctx, owner)
}

// batchActionableHeldQuestionRoutes routes onto the moved batchflow
// ActionableHeldQuestionRoutes (component logic moved, task #227).
func batchActionableHeldQuestionRoutes(ctx context.Context, writer *sql.DB, owner string) ([]batchlife.BatchHeldQuestionRoute, error) {
	return batchflow.ActionableHeldQuestionRoutes(ctx, writer, owner)
}

// ---- batch_cutover_facts_node.go (moved to batchlife 2026-11-30): retained
// coordinator-binding glue and root aliases ----

// BatchCutoverFacts is the R12-E single fact-source seam for the job-batches
// cutover: the terminal/debt/scope/reaction/wake questions the pre-cutover
// consumers direct at the async_jobs ledger. The node-backed implementation
// is the only source: it reads batch_nodes/batch outbox/session_notices only
// and never touches async_jobs (the legacy adapter is gone). Wake schedules
// and session driver markers are retained host infrastructure and stay on
// their existing readers.
// BatchCutoverFacts is retained as a root-package alias for its anchored
// coordinator, supervision, drain, adapter, and test callers.
type BatchCutoverFacts = agentcall.BatchCutoverFacts

// ErrBatchFactsSourceUnavailable marks a permanently unavailable batch
// facts node source (missing binding or missing node-source dependency).
// It is a terminal condition: callers must surface it as an error, never
// retry it.
var ErrBatchFactsSourceUnavailable = batchlife.ErrBatchFactsUnavailable

// Root-private aliases for the node-backed facts implementation now owned
// by batchlife (batch_cutover_facts_node.go moved 2026-11-30, lane
// agentbatch): the root names above stay identical for their anchored
// callers and tests.
type unknownBatchCutoverFacts = batchlife.UnknownBatchCutoverFacts

type nodeBatchCutoverFacts = batchlife.NodeBatchCutoverFacts

var errBatchFactsUnavailable = batchlife.ErrBatchFactsUnavailable

// NewBatchCutoverNodeFacts builds the flag-ON fact source over one batch
// store, its live reader and the store's writer conn (the same *sql.DB
// session.NewBatchStore wraps; R12-H wiring passes it as the third
// argument). A nil live reader degrades liveness answers to conservative
// "live" (never idle); a nil store fails every debt answer; a nil writer
// only degrades DebtToolCallIDs (the settle marker falls back to the
// provider-error wording).
func NewBatchCutoverNodeFacts(store *sessionstate.BatchStore, live *sessionstate.BatchLiveReader, writer *sql.DB) BatchCutoverFacts {
	return batchlife.NewBatchCutoverNodeFacts(store, live, writer)
}

// coordinatorBatchCutoverFactsBindings maps a *coordinator onto its
// explicitly bound fact source (R12-H wiring at install time).
var coordinatorBatchCutoverFactsBindings sync.Map

// BindCoordinatorBatchCutoverFacts binds one coordinator to the node-backed
// fact source. R12-H calls this beside BindCoordinatorBatchRuntime, e.g.
// BindCoordinatorBatchCutoverFacts(c, NewBatchCutoverNodeFacts(store, live,
// writer)). nil facts is ignored.
func BindCoordinatorBatchCutoverFacts(c Coordinator, facts BatchCutoverFacts) {
	if c == nil || facts == nil {
		return
	}
	coordinatorBatchCutoverFactsBindings.Store(c, facts)
}

// coordinatorBatchCutoverFacts returns the fact source for c: the bound node
// source, else the conservative unknown source (unwired coordinator: never
// idle, never "no debt"). There is no flag selector and no ledger adapter:
// batch node facts are the ONLY fact source.
func (c *coordinator) BatchFactsBindingKey() any { return c }

func coordinatorBatchCutoverFacts(c agentcall.CoordinatorBatchFacts) BatchCutoverFacts {
	if c != nil {
		if v, ok := coordinatorBatchCutoverFactsBindings.Load(c.BatchFactsBindingKey()); ok {
			return v.(BatchCutoverFacts)
		}
	}
	return unknownBatchCutoverFacts{}
}

// readTurnFactsBatch is readTurnFacts' only implementation: the same
// TurnFacts shape, with the DB half sourced from batch node reads and the
// in-process half (arbiter state, hint counter, external driver, gate) on
// the rehomed coordinator runtime state. Order is law: the debt rows
// first, then the memory half.
func (c *coordinator) readTurnFactsBatch(ctx context.Context, facts BatchCutoverFacts, sessionID string, f TurnFacts) (TurnFacts, error) {
	return newBatchCutoverGlueComponent(c).ReadTurnFactsBatch(ctx, facts, sessionID, f)
}

func batchNodeStateLive(state string) bool { return batchlife.BatchNodeStateLive(state) }

func parseBatchQuestionMarker(text string) (string, int64, bool) {
	return batchlife.ParseBatchQuestionMarker(text)
}

func batchQuestionMarkerChild(text string) string { return batchlife.BatchQuestionMarkerChild(text) }

// Exact-incarnation rerun stop routing (R12-F, cutover acceptance 3): the
// batch-only post-commit executor stop (the retained rerun contract).
// The durable reconciliation is sessionstate.BatchStore.BatchRerunReconcile's
// single transaction (R10c); retirement is DURABLE and written THERE, in the
// truncation transaction (R12-F round 4: the live-root void runs in-tx, so
// it survives restarts and needs no in-memory registry). This goroutine runs
// only AFTER that transaction committed, from the Voided set it returned,
// and only stops executors: it never writes delivery state. Every entry
// carries its exact root_id, so stops are keyed by (owner, root_id) — never
// widened to a tool_call_id: a provider-reused call id can never cancel a
// NEW incarnation, and a late completion of a stopped old incarnation can
// only commit against its own (void-delivery or retired) root rows, never
// into the new one (I5).
// Rerun stop routing is batch-only: the post-commit executor stop is
// Coordinator.BatchRerunStopVoided (batch_cutover_rerun.go), the retained
// implementation of the optional BatchRerunStopper surface. The legacy
// StopRerunJobs / []session.VoidedAsyncJob contract is gone — the durable
// reconciliation (sessionstate.BatchStore.BatchRerunReconcile) returns the
// exact-incarnation Voided node set the batch stop consumes.
// BatchRerunStopper is the rerun stop surface (the only one; the legacy
// StopRerunJobs / session.VoidedAsyncJob contract is gone). It is an
// OPTIONAL interface so coordinator fakes can stay narrow: the rerun
// handler type-asserts it.
type BatchRerunStopper interface {
	BatchRerunStopVoided(ctx context.Context, sessionID string, voided []sessionstate.BatchRerunVoidedNode)
}

// batchRerunRuntime unwraps the coordinator's bound batch runtime into the
// engine handle, owning host and batch store the stop needs. The binding is
// per-coordinator (BindCoordinatorBatchRuntime, batch_install_ingress.go);
// nil means not bound — the caller and its log treat that as "retire by
// delivery fencing only".
func batchRerunRuntime(c *coordinator) (runner batchcore.RunnerHandle, host string, store *sessionstate.BatchStore) {
	bind := coordinatorBatchBindingFor(c)
	if bind == nil {
		return nil, "", nil
	}
	wi, ok := bind.ingress.(*batchWorkIngress)
	if !ok || wi == nil || wi.rt == nil {
		return nil, "", nil
	}
	if attach, ok := wi.rt.cfg.Attach.(batchAttachAdapter); ok {
		store = attach.store
	}
	return wi.rt.cfg.Runner, wi.rt.cfg.Host, store
}

// batchRerunStopWorthy reports whether a voided incarnation's executor can
// still be stopped: the live states. (Thin alias onto the moved batchflow
// BatchRerunStopWorthy; retained for the root cutover tests.)
func batchRerunStopWorthy(state string) bool {
	return batchflow.BatchRerunStopWorthy(state)
}

// BatchRerunStopVoided implements the post-commit stop: stop exactly
// the local live engine roots the committed reconciliation voided, and stop
// every voided delegation's child tree (the retained transitive-stop shape). The durable void marks were already written by
// BatchRerunReconcile in its truncation transaction; nothing here touches
// delivery state.
// Best effort and idempotent: the rows are already void-delivery, and the
// re-read below is the repeated-stop suppression — after the first pass the
// stopped root settles terminal, so a second pass over the same Voided set
// is a no-op. A stop that misses (foreign host, engine gone, already
// retired) only means the executor's completion commits void instead of
// being stopped early.
func (c *coordinator) BatchRerunStopVoided(ctx context.Context, sessionID string, voided []sessionstate.BatchRerunVoidedNode) {
	newBatchCutoverGlueComponent(c).BatchRerunStopVoided(ctx, sessionID, voided)
}

// ---- Live tree work read (from coordinator_retry_classify.go, lane
// agentretry): the rate-limit wait budget's liveness probe.
// hasLiveTreeWork reports whether sessionID (or any session in its running
// delegation tree) still has undelivered work — signal that the operator is
// watching live output and the wait budget should pause. Liveness is a batch
// live read (own roots plus live delegation descendants, the R10b/R11G
// semantics). A FAILED read answers not-live HERE, against the seam's
// conservative rule, deliberately: this answer only decides whether the
// rate-limit wait budget may consume, and "pause forever on an unreadable
// source" made the 429 retry loop unbounded (F3 — the loop's only other exit
// is ctx cancellation). Worst case the budget exhausts and the run surfaces
// the ORIGINAL provider error; the durable batch work itself is untouched.
// Durable consumers (drain policy, CLI scope, supervision) keep their own
// conservative reads.
func (c *coordinator) hasLiveTreeWork(sessionID string) bool {
	own, descendants, err := coordinatorBatchCutoverFacts(c).LiveWorkSummary(context.Background(), sessionID)
	if err != nil {
		return false
	}
	return own > 0 || descendants > 0
}

// recordRetryAfter remembers any explicit provider Retry-After.
func recordRetryAfter(err error, last *time.Duration) {
	if d, ok := retrycls.RetryAfter(err); ok {
		*last = d
	}
}

// rateLimitExhausted wraps a terminal non-quota 429 for the envelope.
func rateLimitExhausted(err error, provider string, priorWaits int, lastRetryAfter time.Duration) error {
	return retrycls.NewRateLimitExhaustedError(err, provider, priorWaits, lastRetryAfter)
}
