package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/prompt"
	"github.com/PHPCraftdream/rush/internal/agent/prompt/skills"
	"github.com/PHPCraftdream/rush/internal/agent/provider/nettransport"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchadapter/delegation"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/batchdispatch"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchflow"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/drainctl"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/watchdog"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/supervision"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/usage"
	"github.com/PHPCraftdream/rush/internal/agent/safety/notify"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/agent/tools/mcp"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/sync/pubsub"
	"github.com/PHPCraftdream/rush/internal/kit/sys/shell/shellbg"
	"github.com/PHPCraftdream/rush/internal/session"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/filetracker"
	"github.com/PHPCraftdream/rush/internal/store/history"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// Fork patch: this Coordinator drives N concurrent web sessions, not a single
// TUI run. The fork-specific additions visible in the diff against upstream
// include:
//
//   - ModelOverride struct + RunWithOverrides path used by `handleSendMessage`
//     in `internal/server/handlers.go` so the WUI can pick a model per turn.
//   - TakeSummarizeQueue + queued background summarisation that does not
//     block the user's next message (paired with agent.go's sliding window).
//   - Wiring to `internal/agent/cliprovider` for npx-claude-code / Gemini /
//     Codex CLI providers, including MCP bridge initialisation.
//
// Upstream's `copilotResponsesModels` table and per-model Responses-API
// special-casing were removed when the dispatch was refactored. Keep an eye
// on that during merges: if upstream adds a new Responses-only model, the
// adapter selection in this file is where it needs to land.
//
// See CHANGELOG.fork.md sections 4.D (agent extensions) and 4.E (CLI
// providers) before resolving a merge conflict.

// Coordinator errors.
var (
	errCoderAgentNotConfigured         = errors.New("coder agent not configured")
	errModelProviderNotConfigured      = errors.New("model provider not configured")
	errSmartModelNotSelected           = errors.New("smart model not selected")
	errFastModelNotSelected            = errors.New("fast model not selected")
	errSmartModelProviderNotConfigured = errors.New("smart model provider not configured")
	errFastModelProviderNotConfigured  = errors.New("fast model provider not configured")
	errProviderPeakHours               = usage.PeakHoursSentinel()
)

// maxConsecutiveAutoResumes bounds Phase 4 autonomous idle-resumes per session
// without human involvement (reset by any human message). Anti-runaway: an
// agent that keeps backgrounding self-completing jobs cannot loop forever.
const maxConsecutiveAutoResumes = drainctl.AutoResumeCap

type coordinator struct {
	cfg         *config.ConfigStore
	sessions    coresession.Service
	messages    message.Service
	permissions permission.Service
	history     history.Service
	filetracker filetracker.Service
	prompt      *prompt.Prompt
	notify      pubsub.Publisher[notify.Notification]
	background  *shellbg.BackgroundShellManager
	responsesWS *nettransport.ResponsesWSManager
	// inlineWindowDisabled is the SetInlineWindowForTest seam: when set, the
	// bash delivery window is off (the pre-A14 "started" flow).
	inlineWindowDisabled atomic.Bool
	// notifyWG joins the async-completion wake goroutines, so a caller (a
	// test, a shutdown) can wait for their last store access.
	notifyWG sync.WaitGroup
	// callbackMu fences release/notification registration against shutdown Wait.
	// The context is lazy so bare coordinator fixtures retain the same lifecycle.
	callbackMu      sync.Mutex
	callbackClosing bool
	callbackCtx     context.Context
	callbackCancel  context.CancelFunc
	releaseWG       sync.WaitGroup
	// Signal-only lifecycle seams; nil in production, installed before use.
	releaseCallbackHook   func(context.Context)
	notifyCallbackHook    func(context.Context)
	callbackAfterWaitHook func()
	callbackJoinTimeout   func() <-chan time.Time
	// driverHints is the rehomed in-process coordination memory the deleted
	// workLedger carried (batch_rehome_coord_runtime.go): the per-session
	// fact-hint counter and this process's external-driver mirror.
	driverHints *batchDriverHints
	// supervision is the per-root supervision countdown registry; timeouts
	// is the single per-process deadline timer supervision arms through.
	// See runtime/policy/supervision (the moved supervision.go) /
	// runtime/exec/watchdog/timeout_service.go.
	supervision *supervision.Registry
	timeouts    *watchdog.TimeoutService
	// noticeStore is the retained session_notices writer the completion
	// notice paths use (supervision tick, reaction-chain marker, bg-shell
	// done, held child question); bound via SetCoordinatorSessionNoticeStore.
	noticeStore *session.SessionNoticeStore
	// subAgentDrivers maps a delegated child session id to the SessionAgent
	// driving it, so a wake for that child's own async work never races a
	// second SessionAgent for its OS session lock. See
	// coordinator_subagent_drivers.go.
	subAgentDrivers *toolwrap.Registry

	// batchDriverClaimer is the durable session-driver-marker store
	// (sessionhosts.HostStore): claim/release AND the foreign-driver read go
	// through it. See batch_cutover_driver.go / batch_rehome_coord_runtime.go.
	batchDriverClaimer batchflow.BatchDriverClaimer

	// diskCaps is the App-owned capability manager bound at batch install
	// (disk_provider_capability.go); nil on flag-off Apps and bare
	// fixtures. PrepareContinuation resolves continuation bindings ONLY
	// through it.
	diskCaps *DiskProviderRegistry
	// execReqs is the durable session-execution-fence store (R12-H2b);
	// nil means no fence can exist (bare fixtures), which reads as "no
	// requirement" in PrepareContinuation.
	execReqs coresession.SessionExecutionRequirementStore
	// credentialReqs durably records the secret-free credential boundary;
	// nil retains the in-process marker only.
	credentialReqs coresession.SessionCredentialRequirementStore

	// wakeScheduler is the stage-4b durable wake-schedule worker (one timer
	// goroutine over WakeScheduleStore.NextDue), wired via
	// SetWakeScheduleStore from internal/app; nil until then.
	wakeScheduler *wakeScheduleWorker

	// sharedBuildScopeMu/sharedBuildScope guard the coordinator-level build
	// scope for tool assemblies WITHOUT trusted call state (the shared
	// session toolset). Per-call builds always use the call's own scope;
	// this one is never used for a custom-provider construction.
	sharedBuildScopeMu sync.Mutex
	sharedBuildScope   *buildResourceScope

	// mcpOwner is this config's MCP lifecycle owner (task #923). Nil keeps
	// the legacy process-current-owner resolution via the package functions.
	mcpOwner *mcp.Owner

	// credentialedRoots is sticky process-local knowledge: fail closed for any root
	// that has ever carried tenant credentials; a later Drain must not resolve
	// against process configuration.
	credentialedRootsMu sync.Mutex
	credentialedRoots   map[string]struct{}

	// finalization is the flag-gated finalization wiring (W1a). Nil keeps the
	// legacy behavior byte-identical: every consumer nil-checks it first.
	finalization *finalizationWiring

	currentAgent SessionAgent
	agents       map[string]SessionAgent

	// Skills discovery results (session-start snapshot).
	allSkills    []*skills.Skill // Pre-filter: all discovered after dedup.
	activeSkills []*skills.Skill // Post-filter: active skills only.
	skillTracker *skills.Tracker

	// readyWg gates every run entry point on the asynchronous half of agent
	// construction (buildAgent's prompt/tool builds). Deliberately NOT an
	// errgroup.Group: buildAgent re-registers on this same gate from every
	// UpdateModels, while other concurrent runs are already parked in Wait —
	// which errgroup and the sync.WaitGroup under it explicitly forbid ("The
	// first call to Go must happen before a Wait") and which -race reports as
	// a real data race. See readyGate's doc comment in ready_gate.go.
	readyWg readyGate

	// Per-run limits. Set via SetRunLimits before Run(). Reset after use.
	// Fork patch: batch 30. Mutex added in review-fix (data race: SetRunLimits
	// called from HTTP handler, read in runInternal on agent goroutine).
	runLimitsMu sync.Mutex
	maxCost     float64
	maxTokens   int64

	// allowPeakHours is a one-shot bypass for the peak-hours refusal,
	// armed by SetAllowPeakHours from `rush run --allow-peak-hours`.
	// Reset to false after the next Run. Fork patch (peak-hours bypass).
	allowPeakHours bool

	// activeModelRole records which named model slot is driving the current
	// top-level run, set via SetActiveModelRole. Static per-process (unlike
	// maxCost/maxTokens above, there is no reset-after-use — `rush run` is
	// single-shot). Mutex guards the same race shape as runLimitsMu:
	// SetActiveModelRole is called from RunNonInteractive before the agent
	// goroutine starts, and buildAgentModels reads it from the agent
	// goroutine. Fork patch (reviewer/worker roles).
	activeModelRoleMu sync.Mutex
	activeModelRole   config.SelectedModelType

	// rateLimitNotify is the optional app-installed callback that surfaces
	// each provider rate-limit wait; see coordinator_rate_limit.go.
	rateLimitNotify atomic.Pointer[func(sessionID string, until time.Time, attempt int)]

	// Phase 4 autonomous idle-resume guardrails.
	// persistentMode: true only for the long-lived web server; false for
	// rush run. Currently written exactly once at process start (no real
	// race today), but every sibling field here (allowPeakHours,
	// activeModelRole, maxCost) is already lock/atomic-guarded, so a plain
	// bool would be a silent trap for the next caller who adds a second
	// SetPersistentMode call path — atomic.Bool costs nothing and keeps
	// this field consistent with its neighbors under `go test -race`.
	persistentMode atomic.Bool
	// arb is the turn arbiter's ONE mutable state (R-ARB-2, design sec.2.3):
	// holds, suspension, the bg-shell cap and its over-cap set, the reaction
	// chain, and the per-session launch gate -- one struct per session under
	// one mutex. See turn_arbiter_state.go.
	arb arbiter
	// bgArrival makes a completion's "insert the notice row + claim/refuse a
	// slot" one step relative to the cap check that reads both.
	bgArrival ctxMutex

	// recheckMu/recheckSet back doc sec.3.4 rule (b)/sec.3.5's 60s pass (the
	// web process, and `rush run` through ClaimExternalDriver's ticker): a
	// session whose launch must be retried -- refused by an admission gate (the
	// session-lock held by another process, shutdown), paced by the launch
	// gate, held by a rerun, or whose launch decision could not be read -- is
	// never forgotten: it goes here, and RecheckPass (coordinator_recheck.go)
	// retries it on the next tick rather than losing the wake.
	recheckMu   sync.Mutex
	recheckSet  map[string]struct{}
	recheckOnce sync.Once
	recheckStop context.CancelFunc
	// recheckDone is closed when the ticker goroutine actually returns
	// (mirrors startInterruptTicker's identical done-channel pattern,
	// coordinator_interrupt.go) -- lets a test (or a future graceful-
	// shutdown path) observe the goroutine's real exit instead of the
	// runtime's noisy, non-deterministic NumGoroutine() count.
	recheckDone chan struct{}
	// recheckWakeInFlight (guarded by recheckMu) is the set of sessions with
	// a detached recheck-pass wake running right now: one per session, and
	// its size is the concurrency bound. recheckWakes lets a caller wait for
	// them, and for the detached wakes of bg-shell completions, to finish
	// (waitRecheckWakes).
	recheckWakeInFlight map[string]struct{}
	recheckWakes        sync.WaitGroup

	// modelCache caches resolved (smart, fast) Model pairs keyed by their
	// combined provider+model+reasoning_effort tuple. Used by
	// resolveSessionModels to avoid rebuilding the same pair repeatedly.
	// Cached as a pair (not two independent per-slot entries) so a single
	// buildModelsFromCfg call always fills both roles together — see
	// resolveSessionModels's own comment for why a per-slot cache
	// previously mismatched smart/fast roles.
	modelCache       modelkit.ModelPairCache
	modelCacheMu     sync.Mutex
	modelCacheEpoch  uint64
	modelPairBuilder func(context.Context, *config.Config, config.SelectedModel, config.SelectedModel) (Model, Model, error)

	// refreshOAuth2TokenFn is nil in production. Tests use it to install a
	// deterministic refreshed provider credential without network traffic.
	refreshOAuth2TokenFn func(context.Context, config.ProviderConfig) error
}

// modelCacheMaxEntries bounds the number of resolved model pairs retained by a
// production coordinator. Entries are LRU-evicted, so historical config
// generations and arbitrary per-session overrides cannot grow without bound.
const modelCacheMaxEntries = 16

// BatchRuntimeCapabilities is the SA2 construction bundle (design
// 2026-11-15-sprint0-split-agent.md §3.2 S-A2): every App-owned batch
// capability is passed once at construction instead of being set after
// it. Zero value means "capability not installed", the exact semantics
// of the setters it replaces.
type BatchRuntimeCapabilities struct {
	Ingress        BatchWorkIngress
	ModelControl   BatchModelControl
	DiskBindings   *DiskProviderRegistry
	LiveReader     *session.BatchLiveReader
	DriverClaimer  batchflow.BatchDriverClaimer
	CutoverFacts   BatchCutoverFacts
	HeldAnswerSink BatchHeldAnswerSink
	NoticeStore    *session.SessionNoticeStore
}

// SessionExecutionCapabilities carries the optional durable execution/credential requirement stores (same bundle rules).
type SessionExecutionCapabilities struct {
	ExecReqs coresession.SessionExecutionRequirementStore
	CredReqs coresession.SessionCredentialRequirementStore
}

func newTimeoutService() *watchdog.TimeoutService { return watchdog.NewTimeoutService() }

// NewCoordinator wires the agent coordinator. Async work is batch-only: the
// jobbatch engine (batch_nodes + the batch outbox) decides every outcome; the
// coordinator's own runtime state (hint counter, supervision registry,
// timeout service) is in-process coordination memory rehomed from the deleted
// workLedger (batch_rehome_coord_runtime.go).
// The batchCaps/execCaps bundles replace the post-construction setters for
// the app composition root; the setters remain for other callers.
func NewCoordinator(
	ctx context.Context,
	cfg *config.ConfigStore,
	sessions coresession.Service,
	messages message.Service,
	permissions permission.Service,
	history history.Service,
	filetracker filetracker.Service,
	notify pubsub.Publisher[notify.Notification],
	mcpOwner *mcp.Owner,
	batchCaps BatchRuntimeCapabilities,
	execCaps SessionExecutionCapabilities,
	backgroundManagers ...*shellbg.BackgroundShellManager,
) (Coordinator, error) {
	p, err := prompt.CoderPrompt(prompt.WithWorkingDir(cfg.WorkingDir()))
	if err != nil {
		return nil, err
	}

	// Discover skills once at session start.
	allSkills, activeSkills := skills.DiscoverForConfig(cfg)
	skillTracker := skills.NewTracker(activeSkills)

	background := shellbg.NewBackgroundShellManager()
	if len(backgroundManagers) > 0 && backgroundManagers[0] != nil {
		background = backgroundManagers[0]
	}

	c := &coordinator{
		cfg:          cfg,
		sessions:     sessions,
		messages:     messages,
		permissions:  permissions,
		history:      history,
		filetracker:  filetracker,
		prompt:       p,
		notify:       notify,
		background:   background,
		mcpOwner:     mcpOwner,
		agents:       make(map[string]SessionAgent),
		allSkills:    allSkills,
		activeSkills: activeSkills,
		skillTracker: skillTracker,
		modelCache:   modelkit.NewBoundedModelPairCache(modelCacheMaxEntries),
	}
	// The hint counter, supervision registry and the shared timeout service
	// are in-process coordination memory rehomed from the deleted workLedger
	// (batch_rehome_coord_runtime.go / the supervision registry, now
	// runtime/policy/supervision).
	c.driverHints = newBatchDriverHints()
	c.supervision = supervision.NewRegistry()
	c.timeouts = newTimeoutService()
	c.subAgentDrivers = toolwrap.NewRegistry()

	agentCfg, ok := cfg.Config().Agents[config.AgentCoder]
	if !ok || agentCfg.ID == "" {
		// Self-heal: config.Load/reload always call SetupAgents once
		// IsConfigured() becomes true, but a caller that mutates
		// Providers/SelectedModel directly on an already-published config
		// (bypassing Load/reload entirely — a test-only pattern; found via
		// a CI-only failure this exact class of gap caused,
		// errCoderAgentNotConfigured, that never reproduced on a dev
		// machine because cliprovider.Available() synthesizes a local-cli
		// provider whenever claude/gemini/codex/qwen is on PATH, making
		// IsConfigured() true at initial Init regardless of any
		// RUSH_GLOBAL_*/XDG_* isolation — confirmed by the sixth @oh
		// review pass) never triggers that population. Also guards against
		// Agents[AgentCoder] being present but zero-value (ok==true,
		// ID=="") — the bare `!ok` check alone would skip self-heal for
		// that case and build a coder agent with an empty ID/AllowedTools.
		// SetupAgents is idempotent (derives Agents purely from Options/
		// DisabledTools, no I/O), so re-deriving it here on a genuine miss
		// is safe. See
		// p350_coder_agent_selfheal_test.go for a deterministic
		// regression test that does not depend on any environment leak.
		cfg.SetupAgents()
		agentCfg, ok = cfg.Config().Agents[config.AgentCoder]
	}
	if !ok {
		return nil, errCoderAgentNotConfigured
	}

	c.responsesWS = nettransport.NewResponsesWSManager(ctx, 16)
	agent, err := c.buildAgent(ctx, p, agentCfg, false)
	if err != nil {
		_ = c.responsesWS.Close()
		return nil, err
	}
	c.currentAgent = agent
	c.agents[config.AgentCoder] = agent
	if batchCaps.NoticeStore != nil {
		if err := SetCoordinatorSessionNoticeStore(c, batchCaps.NoticeStore); err != nil {
			_ = c.responsesWS.Close()
			return nil, err
		}
	}
	if execCaps.ExecReqs != nil {
		if err := SetCoordinatorExecutionRequirementStore(c, execCaps.ExecReqs); err != nil {
			_ = c.responsesWS.Close()
			return nil, err
		}
	}
	if execCaps.CredReqs != nil {
		if err := SetCoordinatorSessionCredentialRequirementStore(c, execCaps.CredReqs); err != nil {
			_ = c.responsesWS.Close()
			return nil, err
		}
	}
	if batchCaps.DiskBindings != nil {
		if err := SetCoordinatorDiskCapabilityManager(c, batchCaps.DiskBindings); err != nil {
			_ = c.responsesWS.Close()
			return nil, err
		}
	}
	if batchCaps.Ingress != nil {
		if err := BindCoordinatorBatchControls(c, batchCaps.Ingress, batchCaps.ModelControl, batchCaps.LiveReader); err != nil {
			_ = c.responsesWS.Close()
			return nil, err
		}
	}
	// Exact opt-in (ExactModelAnswer): an exact-capable sink value
	// carries BOTH capabilities; the coordinator type-asserts the exact
	// answerer on this same entry (coordinatorExactAnswerSinkFor).
	if batchCaps.HeldAnswerSink != nil {
		SetCoordinatorBatchHeldAnswerSink(c, batchCaps.HeldAnswerSink)
	}
	if batchCaps.DriverClaimer != nil {
		if err := SetBatchDriverClaimer(c, batchCaps.DriverClaimer); err != nil {
			_ = c.responsesWS.Close()
			return nil, err
		}
	}
	if batchCaps.CutoverFacts != nil {
		BindCoordinatorBatchCutoverFacts(c, batchCaps.CutoverFacts)
	}
	return c, nil
}

// Run implements Coordinator.
func (c *coordinator) Run(ctx context.Context, sessionID string, prompt string, attachments ...message.Attachment) (*fantasy.AgentResult, error) {
	// R12-H2a round 2: resolution builds this call's toolset into the
	// trusted call state's build-resource scope before runInternal runs, so
	// every return from here — resolution failure included — must release
	// it. Close is idempotent; runInternal's own defer double-closes
	// harmlessly.
	if callOpts := callOptionsFrom(ctx); callOpts != nil {
		defer callOpts.BuildScope.Close()
	}
	if err := c.readyWg.Wait(); err != nil {
		return nil, c.drainRefused(ctx, sessionID, err)
	}
	ctx, err := WithPersistedSessionAgentDepth(ctx, c.sessions, sessionID)
	if err != nil {
		return nil, fmt.Errorf("resolve session agent depth: %w", err)
	}

	// Resolve the session's model configuration from the DB or config defaults.
	// This always returns a valid snapshot (never nil), ensuring that every turn
	// runs with a complete, self-contained model configuration.
	pinned, err := c.resolveSessionModels(ctx, sessionID)
	if err != nil {
		return nil, c.drainRefused(ctx, sessionID, fmt.Errorf("failed to resolve session models: %w", err))
	}

	return c.runInternal(ctx, sessionID, prompt, pinned, attachments...)
}

// SetRunLimits stores cost and token caps for the next Run call.
// Fork patch: batch 30.
func (c *coordinator) SetRunLimits(maxCost float64, maxTokens int64) {
	c.runLimitsMu.Lock()
	c.maxCost = maxCost
	c.maxTokens = maxTokens
	c.runLimitsMu.Unlock()
}

// SetActiveModelRole records which named model slot is driving the current
// top-level run. Fork patch (reviewer/worker roles).
func (c *coordinator) SetActiveModelRole(role config.SelectedModelType) {
	c.activeModelRoleMu.Lock()
	c.activeModelRole = role
	c.activeModelRoleMu.Unlock()
}

// SetAllowPeakHours arms a one-shot bypass of the peak-hours refusal
// for the next Run call. Fork patch (peak-hours bypass).
func (c *coordinator) SetAllowPeakHours(allow bool) {
	c.runLimitsMu.Lock()
	c.allowPeakHours = allow
	c.runLimitsMu.Unlock()
}

// SetPersistentMode marks this coordinator as the long-lived web/interactive
// server (Phase 4 autonomous idle-resume eligibility). rush run leaves it
// false.
func (c *coordinator) SetPersistentMode(persistent bool) {
	c.persistentMode.Store(persistent)
	if persistent {
		// Doc sec.3.5: hints live only inside this process, so the web
		// process runs the 60s host-level pass (RecheckPass). `rush run` does
		// not call this: ClaimExternalDriver starts the same ticker for it,
		// and it also runs RunMaintenanceSweep once at loop start and
		// re-reads the DB itself while it waits.
		c.StartRecheckTicker()
	}
}

// autonomyEnabled reports whether Phase 4 auto-resume is opted in via config.
func (c *coordinator) autonomyEnabled() bool {
	opts := c.cfg.Config().Options
	return opts != nil && opts.AutoResumeOnJobDone != nil && *opts.AutoResumeOnJobDone
}

// consecutiveResume returns the number of SDK background-shell auto-resumes
// for sessionID since the last human message (the cap counter only; Stop's
// suspension is autoResumeSuspended).
func (c *coordinator) consecutiveResume(sessionID string) int {
	return c.arb.AutoResumesOf(sessionID)
}

// resetConsecutiveResume clears, in the arbiter's one state, everything a
// human message re-arms: the bg-shell cap counter and its over-cap set, Stop's
// suspension, the reaction chain, await_tasks' sleep (its max_wait schedule
// is cancelled too), and the launch gate.
func (c *coordinator) resetConsecutiveResume(sessionID string) {
	c.cancelAwaitTimer(sessionID, c.arb.ResetForHumanMessage(sessionID))
}

// ResetAutoResumeCounter is the exported wrapper around resetConsecutiveResume
// for the server package's human send path.
func (c *coordinator) ResetAutoResumeCounter(sessionID string) {
	c.resetConsecutiveResume(sessionID)
}

// suspendAutoResume implements doc sec.3.4's "after Stop, automatic turns
// are suspended until the next human message": marks sessionID suspended so
// both autoResumeEligible and the arbiter (rule 4) refuse EVERY kind of
// automatic turn until a human message (ResetAutoResumeCounter) clears it.
// Kept apart from the bg-shell cap counter: that counter bounds only the SDK
// background-shell auto-resume and must not pause other wakes when full.
func (c *coordinator) suspendAutoResume(sessionID string) {
	c.arb.Suspend(sessionID)
}

func (c *coordinator) SuspendAutoResume(sessionID string) { c.suspendAutoResume(sessionID) }

// autoResumeSuspended reports whether Stop suspended automatic turns for
// sessionID and no human message has lifted it yet.
func (c *coordinator) autoResumeSuspended(sessionID string) bool {
	return c.arb.Suspended(sessionID)
}

// autoResumeEligible reports whether a finished background job should
// autonomously resume the (idle-or-busy; Run handles that) owning session.
// Pure autonomy policy: opt-in config, persistent (web) coordinator only, not
// Stop-suspended, and under the consecutive-resume runaway bound. Per-turn cost/token caps are
// still enforced by the normal Run path; a Cancel aborts the auto-turn like any
// other. NEVER eligible for rush run (persistentMode stays false there).
func (c *coordinator) autoResumeEligible(sessionID string) bool {
	return c.autonomyEnabled() &&
		c.persistentMode.Load() &&
		!c.autoResumeSuspended(sessionID) &&
		c.consecutiveResume(sessionID) < maxConsecutiveAutoResumes
}

// claimAutoResumeSlot spends one of maxConsecutiveAutoResumes bg-shell
// auto-resume slots for sessionID: the arbiter's ONE writer of the cap
// (R2B-16). A completion refused for a spent cap is recorded by its notice
// row id (rowID 0: the insert failed, nothing exists to defer); a
// Stop-suspended session spends nothing. Called under bgArrival
// (persistBGShellCompletion); eligible is the coordinator's own policy answer
// (persistent web coordinator with AutoResumeOnJobDone on).
func (c *coordinator) claimAutoResumeSlot(sessionID string, rowID int64, eligible bool) bool {
	return c.arb.ClaimAutoResumeSlot(sessionID, rowID, eligible)
}

// SetAgentTimeoutOptions delegates to the current agent's SetTimeoutOptions.
// Fork patch: batch 8.
func (c *coordinator) SetAgentTimeoutOptions(extendsOnProgress bool, hardCap time.Duration) {
	c.currentAgent.SetTimeoutOptions(extendsOnProgress, hardCap)
}

func (c *coordinator) ClearSleepAll(sessionID string) { c.clearSleepAll(sessionID) }

// Compile-time wiring guards for the OPTIONAL interfaces *coordinator exposes.
// Their consumers type-assert on the Coordinator value (internal/app, cmd and
// server: `AgentCoordinator.(agent.ReactionDebtSource)`, `.(agent.AutoTurnHolder)`,
// `.(agent.ParkedSubAgentWorkReporter)`) so a signature drift still compiles
// and silently turns the feature off -- two earlier merges did exactly that.
// The assertions live in the package that owns the concrete type, where a
// drift fails the build.
var (
	_ AutoTurnHolder             = (*coordinator)(nil)
	_ ReactionDebtSource         = (*coordinator)(nil)
	_ ParkedSubAgentWorkReporter = (*coordinator)(nil)
)

// Coordinator-side helpers for the work ledger: the delegation completion
// refresh, the child-run-ended re-check trigger, and the parked-delegation
// status reporter. Moved out of subagent_outcome.go (deleted by phase 1,
// docs/plans/2026-09-27-async-phase1-spec.md) unchanged in behavior -- these
// stay coordinator methods (refreshSubAgentCompletion needs c.messages)
// rather than moving onto workLedger itself.
//
// Phase 3 (docs/plans/2026-09-28-async-phase3-spec.md §3) deleted
// DescendantWorkPending/anyPendingWorkInMemory/sessionOwnsPendingWork. Phase 4
// replaced their successor workLedger.next() with the DB scope predicate
// (coordinator.CLIScope) -- see app_run_async.go's
// runNonInteractiveWithAsyncResults and docs/async-invariants.md's ASYNC-02
// row.

// refreshSubAgentCompletion re-reads childSessionID's newest finished
// assistant message and folds its state into the completion about to be
// handed to the parent. Content and IsError are both taken from that message
// when one exists, so:
//
//   - a child whose last turn ended cleanly delivers "finished";
//   - a child whose last turn ended on a question it asked (ask_question)
//     delivers that question, with any text it wrote first, as a paused
//     sub-agent -- checked before every other reading of the message;
//   - a child whose last turn errored (FinishReasonError -- e.g. its own
//     background job's failure surfacing through the auto-resume turn)
//     delivers "failed";
//   - a child that never produced a finished assistant message keeps the
//     completion captured at arm time (an error return from the child's run,
//     or a panic in the tool).
//
// A DB failure keeps the captured completion rather than dropping the
// notice: losing the notice is the worse outcome, and the captured value is
// still the child's own last turn.
//
// Doc sec.3.4: a child session whose reaction debt was closed by failure
// (settle-by-failure, coordinator_drain_policy.go) gets no further turn, so
// its last finished assistant message would be stale or nonexistent. Such a
// child finishes its delegation as FAILED, with the text of its
// settle-closed (reacted_failed=1) notices instead of that stale message --
// checked FIRST, before the normal last-message read.
func (c *coordinator) refreshSubAgentCompletion(childSessionID string, completion batchdispatch.AsyncCompletion) batchdispatch.AsyncCompletion {
	// Reaction-failure markers come from batch node reads.
	{
		facts := coordinatorBatchCutoverFacts(c)
		failCtx, failCancel := context.WithTimeout(context.Background(), 5*time.Second)
		failedTexts, err := facts.ReactedFailedTexts(failCtx, childSessionID)
		failCancel()
		if err != nil {
			slog.Debug("sub-agent outcome refresh: reacted-failed check failed, continuing with normal read",
				"child_session", childSessionID, "err", err)
		} else if len(failedTexts) > 0 {
			lines := make([]string, 0, len(failedTexts))
			for _, ft := range failedTexts {
				lines = append(lines, ft.Text)
			}
			completion.Content = tools.TruncateOutput(strings.Join(lines, "\n\n"))
			completion.IsError = true
			return completion
		}
	}
	if c.messages == nil || childSessionID == "" {
		return completion
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	msgs, err := c.messages.List(ctx, childSessionID)
	if err != nil {
		slog.Debug("sub-agent outcome refresh failed, using captured completion",
			"child_session", childSessionID, "err", err)
		return completion
	}
	for i := len(msgs) - 1; i >= 0; i-- {
		msg := msgs[i]
		if msg.Role != message.Assistant || !msg.IsFinished() {
			continue
		}
		text := strings.TrimSpace(msg.FullText())
		if question, ok := subAgentQuestionFromFinish(childSessionID, msg.FinishPart()); ok {
			// The child asked a question (in its first turn or a Drain turn):
			// the parent gets the question as a paused sub-agent it can
			// resume, never as a failure -- whether or not the turn also
			// wrote text first (that text is kept as the question's
			// preamble). Checked BEFORE the text branch: the stop is
			// recorded as an error finish, and letting the text win would
			// deliver "failed" without the question.
			completion.Content = subAgentQuestionWithPreamble(text, question)
			completion.IsError = false
			return completion
		}
		if text != "" {
			completion.Content = tools.TruncateOutput(text)
		} else {
			// Doc sec.3.8 ("Итог делегации"): the child's last finished
			// message has no text at all (only reasoning and/or tool
			// calls) -- the parent must NOT see the stale text captured
			// when the delegation was parked (arm time); it gets this
			// fixed notice instead.
			completion.Content = subAgentNoFinalTextText
		}
		completion.IsError = msg.FinishReason() == message.FinishReasonError
		return completion
	}
	return completion
}

// childQuestionPreamble is the text the child wrote in the turn that ended on
// its question (runSubAgent's first-turn path; the delegation's refresh reads
// the same message itself). Empty when that turn wrote none, when the child's
// last turn did not end on a question, or on a read failure: the question
// itself never depends on it.
func (c *coordinator) childQuestionPreamble(childSessionID string) string {
	if c.messages == nil || childSessionID == "" {
		return ""
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	msgs, err := c.messages.List(ctx, childSessionID)
	if err != nil {
		return ""
	}
	for i := len(msgs) - 1; i >= 0; i-- {
		msg := msgs[i]
		if msg.Role != message.Assistant || !msg.IsFinished() {
			continue
		}
		if _, ok := subAgentQuestionFromFinish(childSessionID, msg.FinishPart()); !ok {
			return ""
		}
		return strings.TrimSpace(msg.FullText())
	}
	return ""
}

// subAgentNoFinalTextText is doc sec.3.8's fixed wording for a delegation
// whose child's last finished turn produced no text content (only
// reasoning/tool calls) -- see refreshSubAgentCompletion's doc.
const subAgentNoFinalTextText = "завершено без итогового ответа"

// noteSubAgentChildRunEnded is re-check trigger (iv): a run on sessionID has
// just returned. The parked-delegation release it used to drive directly is
// batch delivery now (the executor delivers the delegation outcome); the
// retained halves are the release-shaped retry (the session joins the
// recheck set, so the next 60s pass re-derives its wake/scope from the DB)
// and the driver-record release (afterReleaseContext's
// releaseChildDriverIfScopeClosed tail: a delivered delegation is
// unregistered by design, see parkedParentSessions below).
func (c *coordinator) noteSubAgentChildRunEnded(sessionID string) {
	if c == nil || sessionID == "" {
		return
	}
	c.addToRecheckSet(sessionID)
}

// parkedParentSessions returns the distinct parent session ids that still
// have at least one delegation armed in THIS process (a delegated child's
// live driver registration; a delivered delegation is unregistered by
// design). See ParkedSubAgentWorkReporter.
func (c *coordinator) parkedParentSessions() []string {
	if c == nil || c.subAgentDrivers == nil {
		return nil
	}
	parents := make([]string, 0, 4)
	seen := make(map[string]struct{})
	for _, child := range c.subAgentDrivers.ChildSessions() {
		parent := ""
		if c.sessions != nil {
			if sess, err := c.sessions.Get(context.Background(), child); err == nil {
				parent = sess.ParentSessionID
			}
		}
		if parent == "" {
			continue
		}
		if _, dup := seen[parent]; dup {
			continue
		}
		seen[parent] = struct{}{}
		parents = append(parents, parent)
	}
	return parents
}

// ParkedSubAgentWorkReporter is the OPTIONAL interface *coordinator exposes
// so a status classifier can tell "session at rest, nothing outstanding"
// apart from "session at rest, but a delegated sub-agent outcome is still
// parked".
//
// It is deliberately NOT on the Coordinator interface: every mock
// implementing that interface in internal/server and elsewhere would have to
// grow a method. Callers type-assert instead, and a value that does not
// implement it simply means "no parked-delegation signal available".
type ParkedSubAgentWorkReporter interface {
	// ParkedSubAgentParents returns the parent session ids that currently
	// have at least one delegated sub-agent outcome parked. Empty (or a
	// value not implementing this interface) means nothing is parked.
	ParkedSubAgentParents() []string
}

// ParkedSubAgentParents implements ParkedSubAgentWorkReporter.
func (c *coordinator) ParkedSubAgentParents() []string {
	return c.parkedParentSessions()
}

// ---- model-call pure helpers (moved out of the deleted
// coordinator_models.go; the algorithm bodies live in modelkit
// models_port.go, these are one-line root wrappers for the remaining
// package-agent call sites) ----

// updateModelsReadyGateSeam is a test hook after registration and before the
// local drain, used to force cancellation/failure without affecting admission.
var updateModelsReadyGateSeam func(context.Context, *readyGate)

// pinCallToolsReadyGateSeam is a test-only hook: fires immediately after
// buildTools inside pinCallTools, before the local gate's Wait drain,
// allowing a test to inject a failing task on this call's gate
// deterministically without a race.
var pinCallToolsReadyGateSeam func(*readyGate)

// scopedCallToolsRequired reports whether ctx carries per-call options that
// make a failed pinCallTools build unsafe to silently fall back from (R5-1;
// widened R6-3): FolderScope and DiskProvider mean the caller specifically
// asked for a restricted/redirected toolset; DisableSubAgents and a
// non-empty ModelRole ALSO decide this call's tool composition (see
// applyCallDisableSubAgents and workerSubAgentActiveForCall/
// buildToolsAgentConfigForCall) — a build failure for either must fail the
// call closed instead of widening/narrowing it to whatever the shared
// toolset happens to be. A legacy call (no CallOptions, or one with none of
// these fields set) keeps today's fallback behavior. Mirrors the trigger
// predicate RunSessionAgentCall uses for the durable-replay rebind
// (coordinator_interrupt.go) — kept as a single shared definition via
// scopedCallOptionsRequireDistinctTools so the two can never drift apart
// again.
func scopedCallToolsRequired(ctx context.Context) bool {
	remaining, err := MaxAgentDepthFrom(ctx)
	return err != nil || remaining == 0 || modelkit.ScopedCallOptionsRequireDistinctTools(callOptionsFrom(ctx))
}

// scopedCallOptionsRequireDistinctTools is scopedCallToolsRequired's
// struct-based form, usable before a CallOptions has been attached to a
// context (RunSessionAgentCall inspects the durable call's CallOptions
// directly, ahead of calling WithCallOptions).
func scopedCallOptionsRequireDistinctTools(opts *CallOptions) bool {
	return modelkit.ScopedCallOptionsRequireDistinctTools(opts)
}

// withoutCallOptions returns ctx with any per-call CallOptions removed, so
// downstream builds cannot consume a caller's per-call policy (R3-1).
// UpdateModels is a GLOBAL refresh (config reloads, credential refreshes)
// and must publish only global state even when the caller's context — e.g.
// runWithUnauthorizedRetry's 401-rebuild ctx — carries CallOptions.
func withoutCallOptions(ctx context.Context) context.Context {
	return modelkit.WithoutCallOptions(ctx, delegation.IsPersistedAgentDepthKey)
}

// callModelRole returns the model role this call was started with (--role),
// from the context's CallOptions. "" means no role override.
func callModelRole(ctx context.Context) config.SelectedModelType {
	return modelkit.CallModelRole(ctx)
}
