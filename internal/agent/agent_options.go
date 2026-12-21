package agent

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"charm.land/catwalk/pkg/catwalk"
	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchadapter/subagents"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/batchdispatch"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst/installwire"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchmeta"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/bground"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/titlegen"
	"github.com/PHPCraftdream/rush/internal/agent/safety/notify"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/sync/pubsub"
	sessionlock "github.com/PHPCraftdream/rush/internal/session/proc/sessionlock"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/google/uuid"
)

type SessionAgentOptions struct {
	StopToolGrace        time.Duration
	SmartModel           Model
	FastModel            Model
	SystemPromptPrefix   string
	SystemPrompt         string
	IsSubAgent           bool
	DisableAutoSummarize bool
	IsYolo               bool
	Sessions             coresession.Service
	Messages             message.Service
	Tools                []fantasy.AgentTool
	// Coord is the owning coordinator (batch facts, reaction store, notice
	// pull route through it). Nil on bare fixtures.
	Coord agentcall.CoordinatorPort
	// OnSessionIdle -- see sessionAgent.onSessionIdle's doc. Nil in every
	// test that builds a bare sessionAgent directly (no coordinator to
	// notify).
	OnSessionIdle func(sessionID string)
	// Config is the MCP ownership scope for this agent. MCP runtime state is
	// process-wide, so every turn filters registry-derived instructions by
	// this consuming ConfigStore.
	Config *config.ConfigStore
	Notify pubsub.Publisher[notify.Notification]
	// StreamIdleTimeout overrides streamIdleTimeoutDefault when > 0.
	// Plumbed from Options.StreamIdleTimeoutSeconds in the coordinator.
	StreamIdleTimeout time.Duration
	// TitleJoinGrace overrides titlegen.JoinGrace (formerly the agent root
	// package's titleJoinGrace const)
	// (10s) when > 0. Test-only seam (task #454) — production callers leave
	// this unset.
	TitleJoinGrace time.Duration
	// CancelAllGrace overrides CancelAll's own 5s runWg.Wait grace period
	// when > 0. Test-only seam (task #454) — production callers leave this
	// unset.
	CancelAllGrace time.Duration
	// DataDirectory is the absolute path to .rush/. Used by Run() to
	// acquire an inter-process file lock per session (prevents two
	// rush processes from accidentally working on the same session
	// id — see internal/session/lock.go).
	DataDirectory string
	// CheckpointInterval controls how often in-progress streaming
	// text is flushed to the DB mid-step. When > 0, a coalescing
	// ticker writes the in-memory Parts to the message row (with
	// finished_at still NULL) at most once per interval — but only
	// when Parts have actually changed since the last flush. This
	// bounds the text lost to a SIGTERM during final composition.
	// 0 (default) disables mid-stream checkpointing entirely.
	// Fork patch: batch 8 — see CHANGELOG.fork.md section 6.
	CheckpointInterval time.Duration
	// TimeoutExtendsOnProgress, when true, makes the stream watchdog
	// reset its deadline every time streaming progress occurs. This
	// prevents killing healthy long compositions. Default: false.
	// Fork patch: batch 8.
	TimeoutExtendsOnProgress bool
	// TimeoutHardCap is the maximum wall-clock time the watchdog will
	// allow even with continuous progress. Default: 0 (no cap, but
	// callers typically set 4x the idle timeout when extending).
	// Fork patch: batch 8.
	TimeoutHardCap time.Duration
	// ToolMaxDuration bounds the watchdog's tool-pause (never-freeze
	// backstop). Past it the watchdog fires with a "tool timeout" reason
	// so the turn ends instead of hanging on a stuck tool. 0 = use the
	// built-in toolExecutionMaxDefault (45m), applied uniformly to every
	// tool including sub-agent delegations. Explicitly set (> 0), this
	// ALWAYS wins over the built-in default — plumbed from
	// Options.StreamToolTimeoutSeconds in the coordinator.
	ToolMaxDuration time.Duration
	// ToolCleanupGrace overrides the resolved grace when > 0 — the buffer
	// added on top of the resolved tool-max-duration before the watchdog
	// force-cancels a tool-in-flight, giving a nested (child) watchdog
	// inside an `agent`-tool delegation a chance to fire on its own cap and
	// unwind cleanly first. See toolCleanupGraceDefault's and
	// effectiveToolCleanupGrace's docs for the full rationale. 0 = no
	// explicit override: the built-in default (toolCleanupGraceDefault)
	// applies only to a top-level (non-sub-agent) session; a sub-agent
	// session gets 0 (no grace) by default, since it can never itself be
	// waiting on a nested delegation (task #205). Primarily exposed for
	// tests that want a short, non-zero grace instead of waiting out the
	// real default.
	ToolCleanupGrace time.Duration
	// SessionPreambleMaxDuration overrides sessionPreambleMaxDurationDefault
	// when > 0 — the bound on Run()'s DB preamble before the stream watchdog
	// starts. See sessionPreambleMaxDurationDefault's doc for the full
	// rationale. 0 = use the built-in default; primarily exposed for tests
	// that want a short bound instead of waiting out the real one.
	SessionPreambleMaxDuration time.Duration
	// diskCaps is the coordinator's App-owned capability manager
	// (R12-H2b §2.4), wired unexported at construction: the durable enqueue
	// producer on this agent (restartOrphanedWithRetry) holds row-keyed
	// Continuation owners through it. Nil on bare fixtures — those never
	// enqueue provider-carrying calls.
	diskCaps *DiskProviderRegistry
	// TitleGenerationMaxDuration overrides titlegen.MaxDurationDefault
	// when > 0 — the bound on the background title-generation goroutine. See
	// titlegen.MaxDurationDefault's doc for the full rationale. 0 = use
	// the built-in default; primarily exposed for tests that want a short
	// bound instead of waiting out the real one.
	TitleGenerationMaxDuration time.Duration
	// StreamWatchdogTick overrides streamWatchdogTick when > 0 — the interval
	// at which the stream watchdog checks for stalls. 0 = use the built-in
	// default (30s); primarily exposed for tests that need fast watchdog
	// behavior (e.g., P2_3 regression tests).
	StreamWatchdogTick time.Duration
	// LockOptions allows tests to inject options into SessionLock acquisition
	// (e.g., WithClearHolderMetadataFn for hung cleanup tests). Passed to
	// session.TryAcquireSessionLockWithOptions when the agent acquires
	// inter-process locks. Primarily exposed for regression tests like
	// TestP0_338_FinalizerReachableDespiteHungCleanup.
	LockOptions []sessionlock.LockOption
	// RunAllowlists, when non-nil, lets the turn loop activate each call's
	// carried restricted-run policy (SessionAgentCall.RunAllowlist) at
	// turn start and clear it at loop end (R3-4). Nil (tests, bare
	// fixtures) disables the mechanism entirely — no session entry is
	// ever armed.
	RunAllowlists permission.SessionRunAllowlistManager
	// RestrictedRuns is the final dispatch gate for per-call tool allowlists.
	RestrictedRuns permission.RestrictedRunAuthorizer
}

const stopToolGraceDefault = 5 * time.Second

func (a *sessionAgent) effectiveStopToolGrace() time.Duration {
	if a.stopToolGrace > 0 {
		return a.stopToolGrace
	}
	return stopToolGraceDefault
}

// Effective timeout and duration resolution: these helpers fold the agent's
// configured overrides (SessionAgentOptions fields, SetTimeoutOptions) onto
// the package-level defaults, one resolved value per Run()/runTurn() call.
// SetTimeoutOptions configures the stream watchdog deadline extension.
// Fork patch: batch 8.
func (a *sessionAgent) SetTimeoutOptions(extendsOnProgress bool, hardCap time.Duration) {
	a.timeoutExtendsOnProgress = extendsOnProgress
	a.timeoutHardCap = hardCap
}

// effectiveToolMaxDuration resolves the stream watchdog's never-freeze
// backstop (the max wall-clock a single tool may run while the watchdog is
// paused between OnToolCall/OnToolResult) for THIS Run() call. One value
// applies to every tool, including a sub-agent delegation via the "agent"
// tool — see toolExecutionMaxDefault's doc for why a plain/orchestrator
// split was removed in favor of a single generous cap. Precedence:
//
//  1. toolExecutionMaxDefault (45m) — the baseline.
//  2. a.toolMaxDuration (> 0) — the EXPLICIT OPERATOR OVERRIDE, from
//     Options.StreamToolTimeoutSeconds. Applied last, unconditionally, so
//     it always wins over (1) in either direction.
func (a *sessionAgent) effectiveToolMaxDuration() time.Duration {
	toolMaxDuration := toolExecutionMaxDefault
	if a.toolMaxDuration > 0 {
		toolMaxDuration = a.toolMaxDuration
	}
	return toolMaxDuration
}

// effectiveToolCleanupGrace resolves the buffer added on top of
// effectiveToolMaxDuration before the stream watchdog force-cancels a
// tool-in-flight. See toolCleanupGraceDefault's doc for why this exists.
// Precedence:
//
//  1. a.toolCleanupGrace (> 0) — an EXPLICIT OPERATOR OVERRIDE (or test
//     override via SessionAgentOptions.ToolCleanupGrace). Checked FIRST and
//     applied unconditionally, so it wins even for a sub-agent that
//     explicitly opts back in.
//  2. Otherwise: toolCleanupGraceDefault (90s) for a top-level (non-sub-agent)
//     session, or 0 (no grace) for a sub-agent session.
//
// Fork patch, task #205 (reopens #200): the grace exists ONLY to let a
// nested (child) sub-agent watchdog fire on its OWN cap and unwind cleanly
// before the PARENT's watchdog (whose clock started earlier — at OnToolCall
// for the `agent`-tool delegation, before the child's own turn has even
// begun executing) force-cancels genCtx out from under it. Giving the
// SAME grace to the sub-agent's own watchdog (task #200's original,
// symmetric fix) defeated that purpose: with identical
// toolMaxDuration+grace on both sides, the 90s cancels out of the
// "child must fire before parent" inequality algebraically, so the
// parent's unconditional head start remained the only deciding factor and
// it still always won the race. A sub-agent can never itself be waiting on
// a nested `agent`-tool delegation — the `agent` tool is excluded from
// workerToolNames for sub-agents (see coordinator.go's
// buildToolsAgentConfig/workerToolNames), so a sub-agent is always the
// deepest watchdog in the chain and never needs runway for a nested one to
// go first. Only a top-level (!isSubAgent) session's watchdog is ever the
// one waiting on a delegation, so only it gets the default grace.
func (a *sessionAgent) effectiveToolCleanupGrace() time.Duration {
	if a.toolCleanupGrace > 0 {
		return a.toolCleanupGrace
	}
	if a.isSubAgent {
		return 0
	}
	return toolCleanupGraceDefault
}

// effectiveSessionPreambleMaxDuration resolves the bound on Run()'s DB
// preamble (sessions.Get, getSessionMessages, createUserMessage) for THIS
// agent. See sessionPreambleMaxDurationDefault's doc for why this exists.
// 0 falls back to the default.
func (a *sessionAgent) effectiveSessionPreambleMaxDuration() time.Duration {
	sessionPreambleMaxDuration := sessionPreambleMaxDurationDefault
	if a.sessionPreambleMaxDuration > 0 {
		sessionPreambleMaxDuration = a.sessionPreambleMaxDuration
	}
	return sessionPreambleMaxDuration
}

// effectiveTitleGenerationMaxDuration resolves the bound on the background
// title-generation goroutine for THIS agent. See
// titlegen.MaxDurationDefault's doc for why this exists. 0 falls back
// to the default.
func (a *sessionAgent) effectiveTitleGenerationMaxDuration() time.Duration {
	titleGenerationMaxDuration := titlegen.MaxDurationDefault
	if a.titleGenerationMaxDuration > 0 {
		titleGenerationMaxDuration = a.titleGenerationMaxDuration
	}
	return titleGenerationMaxDuration
}

// effectiveStreamWatchdogTick resolves the interval at which the stream
// watchdog checks for stalls for THIS agent. 0 falls back to the default
// (streamWatchdogTick, 30s). Primarily exposed for tests that need fast
// watchdog behavior (e.g., P2_3 regression tests).
func (a *sessionAgent) effectiveStreamWatchdogTick() time.Duration {
	tick := streamWatchdogTick
	if a.streamWatchdogTick > 0 {
		tick = a.streamWatchdogTick
	}
	return tick
}

// watchdogTimeoutPolicyForCall resolves the stream watchdog's
// (extendsOnProgress, hardCap) policy for one call: the call's own values
// when it carries a TimeoutOptionsSet CallOptions (even all-zero — a
// deliberate policy, R3-6), otherwise the sessionAgent's shared
// SetTimeoutOptions fields for legacy callers.
func (a *sessionAgent) watchdogTimeoutPolicyForCall(call *CallOptions) (extendsOnProgress bool, hardCap time.Duration) {
	if call != nil && call.TimeoutOptionsSet {
		return call.TimeoutExtendsOnProgress, call.TimeoutHardCap
	}
	return a.timeoutExtendsOnProgress, a.timeoutHardCap
}

// effectiveIdleTimeoutForCall resolves the per-turn stream watchdog's
// idle-stall threshold: the call's own override when positive, otherwise
// the sessionAgent's shared streamIdleTimeout, otherwise
// streamIdleTimeoutDefault. Mirrors watchdogTimeoutPolicyForCall's
// call-wins-over-shared-state precedence.
func (a *sessionAgent) effectiveIdleTimeoutForCall(call *CallOptions) time.Duration {
	if call != nil && call.IdleTimeout > 0 {
		return call.IdleTimeout
	}
	if a.streamIdleTimeout > 0 {
		return a.streamIdleTimeout
	}
	return streamIdleTimeoutDefault
}

// FormatAsyncCompletion makes a completed job visible to the model and UI.
// It preserves the agent API; batchmeta owns the formatting rules.
func FormatAsyncCompletion(completion batchdispatch.AsyncCompletion) string {
	return batchmeta.FormatAsyncCompletion(completion)
}

// Package agent inline-window constant and test seam: the A14 inline-window
// constant, kept here because the batch runtime and the app test harness
// consume it. The seam is REAL: a coordinator carries a disable flag the
// batch tool arming (batch_install_tools.go) resolves through its binding.
// SetInlineWindowForTest zeroes (on=false) or restores (on=true) the
// coordinator's inline window -- the A14 test seam: 0 = the pre-A14
// "started" flow, byte for byte. package app's e2e harnesses disable it
// for scenarios whose scripts match the literal "Async ... started" text or
// count pulled notices; the window-on e2e re-enables it explicitly.
// Returns false for a coordinator with no window to set (test fakes).
func SetInlineWindowForTest(c Coordinator, on bool) bool {
	var set func(bool)
	if s, ok := c.(inlineWindowSetter); ok {
		set = s.setInlineWindowForTest
	}
	return installwire.SetInlineWindowForTest(set, on)
}

type inlineWindowSetter interface {
	setInlineWindowForTest(on bool)
}

// setInlineWindowForTest zeroes (on=false) or restores (on=true) THIS
// coordinator's inline window: the flag is consulted by the batch bash
// arming (inlineWindowDisabledFor), which arms bash detached -- the pre-A14
// "started" flow -- instead of with an escape window.
func (c *coordinator) setInlineWindowForTest(on bool) {
	c.inlineWindowDisabled.Store(!on)
}

// inlineWindowDisabledFor reports whether the coordinator bound to bind has
// its inline window disabled (the SetInlineWindowForTest seam). A build with
// no coordinator in scope (bind nil or unbound fixture) keeps the window.
func inlineWindowDisabledFor(bind *batchCoordinatorBinding) bool {
	return bind != nil && bind.coord != nil && bind.coord.inlineWindowDisabled.Load()
}

// bgArrivalInsertedSeam is a test-only hook called between the notice insert and
// the slot decision of persistBGShellCompletion, still under bgArrival.
var bgArrivalInsertedSeam atomic.Pointer[func()]

// bgArrivalEnteredSeam is a test-only hook called with the session id as
// persistBGShellCompletion is entered, before it takes bgArrival.
var bgArrivalEnteredSeam atomic.Pointer[func(sessionID string)]

// readTurnFactsGateSeam is a test-only hook called in readTurnFacts right
// before it takes bgArrival: the seam between the DB half and the arrival
// gate (what an over-cap completion can slip through).
var readTurnFactsGateSeam atomic.Pointer[func()]

type ctxMutex = subagents.ContextMutex

// Queued-call build-ownership retention (Package L, round 2).
//
// An ordinary ExecuteRun call that loses the mailbox race is ACKNOWLEDGED as
// queued, but its pinned toolset keeps only BORROWED construction ownership:
// the tools were built into the sender's build scope (resolveSessionModels →
// pinCallTools → newBatchWorkToolBuild), and the sender's deferred
// callOpts.BuildScope.Close() (coordinator_run.go) releases that construction
// as soon as the sender returns — long before the owner dispatcher promotes
// the queued call and executes call.Tools directly (runTurn, agent_turn.go).
// The promotion does not rebuild tools, so the queued turn's first batch
// invocation acquires its root against a pruned construction record and
// fails closed with the ErrDiskProviderUnavailable sentinel family.
//
// Round 2 closes that lifetime gap WITHOUT the round-1 hook: armQueuedBuildRetention
// is invoked ONLY from mailbox.submit's enqueue branch — the moment the
// mailbox accepts the call into submitted — never before the reservation
// decision. A call that wins the reservation, is refused the inter-process
// lock, or fails admission setup never acquires anything, so the round-1
// leak (retained owners taken before the reservation, never released on
// early refusal) is structurally impossible. The armed scope carries NO
// OnQueueResolved hook (round-1 flaw B: the hook is a live-waiter marker and
// must never be set on queued calls) — every queue-exit path instead calls
// releaseQueuedBuildOwnership, which closes the marked scope exactly once.
// The arm guard (armQueuedBuildRetention, queued_call_scope.go:86) READS
// call.OnQueueResolved solely to SKIP calls whose scope is hook-managed
// (the InterruptAndSend / runAwaitingAdmission family); the hook is never
// written or invoked anywhere in this file.
//
// Round 4 states the lifetime invariant explicitly:
//
//	I1: a marked call that ENTERS Run is released on EVERY return of that
//	    Run invocation (success, error, panic, refusal, shutdown) — the
//	    entry defer deferReleaseRetainedRunScope, armed at the top of Run.
//	I2: a marked call that leaves the queue WITHOUT running is released by
//	    the queue-exit paths (clearAll, supersede safety net, orphan handoff
//	    in restartOrphanedWithRetry, hardStop→drainOrReleaseFinal→orphan).
//
// pinnedBatchRegistryIDs delegates to the moved body
// (runtime/bground.PinnedBatchRegistryIDs).
func pinnedBatchRegistryIDs(list []fantasy.AgentTool) []string {
	return bground.PinnedBatchRegistryIDs(list)
}

// armQueuedBuildRetention gives one call that is being ACCEPTED INTO THE
// MAILBOX'S SUBMITTED QUEUE its own independently owned build scope: ONE
// additional Construction owner per pinned batch registry in call.Tools,
// released when the scope closes. It is invoked ONLY from mailbox.submit's
// enqueue branch, so a call that wins the reservation, is refused the
// inter-process lock, or fails admission setup NEVER acquires anything --
// the round-1 leak (retained owners taken before the reservation decision,
// never released on early refusal) is structurally impossible here.
//
// No-ops (each deliberate):
//   - Drains: the queue merge rule may drop an incoming Drain without any
//     exit hook; arming one would leak.
//   - FromDurableQueue calls: submit never enqueues them (their durable row
//     is the retry path), so there is nothing to retain for.
//   - FailIfSessionBusy calls: submit refuses them before the enqueue
//     branch; the release helper would never run.
//   - Calls already carrying OnQueueResolved (the InterruptAndSend /
//     runAwaitingAdmission family): they already own a scope through
//     ownDeferredCallScope with a hook-managed lifetime; NOT reusing
//     OnQueueResolved for cleanup is the round-2 rule (flaw B), and these
//     calls do not need a second retained scope.
//   - No bound capability manager, or no pinned batchIngressTool registry
//     in call.Tools: nothing to retain (OFF mode is byte-identical).
//   - An already-marked copy (buildScopeRetained): re-queueing an armed
//     copy must not double-acquire.
//
// Acquisition failure keeps today's fail-closed behavior: the call runs
// and its first batch tool hits the same ErrDiskProviderUnavailable
// sentinel -- never a silent fallback to shared tools or the OS disk.
func (a *sessionAgent) armQueuedBuildRetention(call *SessionAgentCall) {
	newQueuedCallScopeComponent(a).armQueuedBuildRetention(call)
}

type queuedBuildRetentionHost interface {
	diskCapsRef() *DiskProviderRegistry
}

type queuedCallScopeComponent struct {
	host queuedBuildRetentionHost
}

func newQueuedCallScopeComponent(a *sessionAgent) *queuedCallScopeComponent {
	return &queuedCallScopeComponent{host: a}
}

func (q *queuedCallScopeComponent) armQueuedBuildRetention(call *SessionAgentCall) {
	if call == nil || call.IsDrain || call.FromDurableQueue || call.FailIfSessionBusy || call.OnQueueResolved != nil || call.CallOptions == nil {
		return
	}
	if call.CallOptions.BuildScopeRetained {
		return
	}
	caps := q.host.diskCapsRef()
	if caps == nil {
		return
	}
	ids := pinnedBatchRegistryIDs(call.Tools)
	if len(ids) == 0 {
		return
	}
	scope := newBuildResourceScope()
	for _, id := range ids {
		key := diskOwnerKey{kind: diskOwnerConstruction, instance: uuid.NewString(), registryID: id}
		if err := caps.acquire(key); err != nil {
			scope.Close()
			return
		}
		scope.Register(func() { caps.release(key) })
	}
	owned := *call.CallOptions
	owned.BuildScope = scope
	owned.BuildScopeRetained = true
	call.CallOptions = &owned
}

// RebuildSessionAgentCall reconstructs a full SessionAgentCall from SessionAgentCallData
// for run queue pump execution (task #340, ROUND 3 migration).
//
// It reconstructs the live Model objects (with fantasy.LanguageModel and CatwalkCfg)
// from the serialized ModelCfg using the coordinator's provider configs and catwalk registry.
// ProviderOptions/Temperature/TopP/TopK/FrequencyPenalty/PresencePenalty are NOT
// reconstructed here — they are pure functions of (Model, ProviderConfig) computed
// via mergeCallOptions during normal execution path.
//
// R12-H2b §2.2 fence transfer: rowID is the leased run-queue entry's durable
// id ("" for callers without one — the row-keyed Continuation holder release
// then becomes a no-op). A row carrying a DiskRequirement resolves/acquires
// its fence BEFORE scope canonicalization or any other step; a legacy row
// marked HostDiskProvider with NO envelope fails closed terminal. A row
// with neither envelope nor HostDiskProvider mark still consults the fence
// with a nil source: a newly originated session-level continuation gets its
// baseline from the persisted session metadata (§2.2), so a fenced session
// cannot be restarted on the OS disk by an unmarked row. On success
// the Continuation owner transfers to a fresh Call owner registered on the
// rebuilt call's build scope; on ANY failure after acquisition both the prep
// token and the row-keyed holder are released, so a refused row never leaks
// the binding pin.
func (c *coordinator) RebuildSessionAgentCall(ctx context.Context, rowID string, data coresession.SessionAgentCallData) (SessionAgentCall, error) {
	authorities, authorityErr := c.restoreFinalizationQueuedCall(ctx, rowID, data)
	if authorityErr != nil {
		if data.DiskRequirement != nil {
			releaseDurableContinuationOwner(c.diskCaps, data.DiskRequirement.BindingID, rowID)
		}
		return SessionAgentCall{}, &ErrCallAlreadyAttempted{Err: authorityErr}
	}
	// R12-H2b §2.2: a legacy row says a provider rode the call, but the
	// envelope that names it does not exist — rebuilding could only mean
	// OS disk. Terminal, so the pump never retries a row that can never
	// succeed differently.
	if data.DiskRequirement == nil && data.HostDiskProvider {
		slog.Error("agent: refusing to rebuild a durable row marked host-disk-provider but carrying no resolvable execution requirement; rebuilding it would silently restart the turn on the real disk",
			"session_id", data.SessionID, "logical_call_id", data.LogicalCallID)
		return SessionAgentCall{}, &ErrCallAlreadyAttempted{
			Err: fmt.Errorf("%w: durable row is marked host-disk-provider but carries no resolvable execution requirement (session=%s)", ErrDiskProviderUnavailable, data.SessionID),
		}
	}

	// R12-H2b §2.2: resolve and acquire the fence FIRST, before scope
	// canonicalization or model/tool work, so the binding cannot be pruned
	// under the rebuild. The row-keyed Continuation holder (held by the
	// durable producer since enqueue) is released here in BOTH outcomes —
	// transfer-to-call below, or any refusal after this point.
	var prep *preparedContinuation
	if data.DiskRequirement != nil {
		resolved, prepErr := c.PrepareContinuation(ctx, data.SessionID, data.DiskRequirement)
		if prepErr != nil {
			releaseDurableContinuationOwner(c.diskCaps, data.DiskRequirement.BindingID, rowID)
			return SessionAgentCall{}, &ErrCallAlreadyAttempted{
				Err: fmt.Errorf("%w: durable row's disk provider is unavailable (session=%s): %s", ErrDiskProviderUnavailable, data.SessionID, prepErr),
			}
		}
		prep = resolved
	} else if !data.HostDiskProvider {
		// R12-H2b §2.2 / acceptance 14: a provider-less unmarked continuation
		// is fenced by the persisted session metadata. An unfenced session
		// resolves (nil, nil) and leaves prep nil, so the rebuild is unchanged
		// beyond one PK SELECT.
		resolved, prepErr := c.PrepareContinuation(ctx, data.SessionID, nil)
		if prepErr != nil {
			return SessionAgentCall{}, &ErrCallAlreadyAttempted{
				Err: fmt.Errorf("%w: unmarked continuation of a fenced session cannot resolve its provider (session=%s): %s", ErrDiskProviderUnavailable, data.SessionID, prepErr),
			}
		}
		prep = resolved
	}
	releasePrep := func() {
		if prep == nil {
			return
		}
		bindingID := prep.requirement.BindingID
		prep.release()
		releaseDurableContinuationOwner(c.diskCaps, bindingID, rowID)
	}

	var rebuiltCallOptions *CallOptions
	defer func() {
		if value := recover(); value != nil {
			releasePrep()
			if rebuiltCallOptions != nil {
				rebuiltCallOptions.BuildScope.Close()
			}
			panic(value)
		}
	}()

	if role := RequestedModelRole(data.RequestedModelRole); role != "" && !role.Valid() {
		releasePrep()
		return SessionAgentCall{}, &ErrCallAlreadyAttempted{Err: ErrAgentRoleInvalid}
	}

	var smartModel, fastModel Model
	var err error

	// Determine which models to rebuild using a single atomic snapshot.
	cfg, _ := c.cfg.Snapshot()
	var smartCfg, fastCfg config.SelectedModel
	if data.SmartModel != nil {
		smartCfg = fromSessionModelCfg(*data.SmartModel)
	} else {
		// Use default config for smart model
		smartCfg = cfg.Models[config.SelectedModelTypeSmart]
	}

	if data.FastModel != nil {
		fastCfg = fromSessionModelCfg(*data.FastModel)
	} else {
		// Use default config for fast model
		fastCfg = cfg.Models[config.SelectedModelTypeFast]
	}

	// Build both models (buildModelsFromCfg requires both)
	smartModel, fastModel, err = c.buildModelsFromCfg(ctx, cfg, smartCfg, fastCfg, false)
	if err != nil {
		releasePrep()
		return SessionAgentCall{}, fmt.Errorf("failed to rebuild models from config: %w", err)
	}

	// cfg here is the SAME atomic snapshot captured above (line ~437) for the
	// smart/fast model rebuild -- NOT a fresh c.cfg.Config() read. A reload
	// landing between the model rebuild above and this provider-options lookup
	// used to be able to hand back provider options from a DIFFERENT config
	// generation than the model itself was built from (task #577/P1-2) -- the
	// entire point of durable recovery is that replaying a call reproduces
	// exactly what was queued, which requires reading provider options from
	// the same generation the model came from.
	//
	// sessionAgent.Run reads ProviderOptions/Temperature/TopP/TopK/FrequencyPenalty/
	// PresencePenalty directly off the call (agent.go's fantasy.AgentStreamCall
	// construction) -- it does NOT recompute them from SmartModel itself. Every
	// other call-site populates these via mergeCallOptions before the call ever
	// reaches Run, so we must do the same here or every durably-recovered call
	// silently loses its provider options and sampling knobs.
	smartProviderCfg, _ := cfg.Providers.Get(smartModel.ModelCfg.Provider)
	providerOptions, temp, topP, topK, freqPenalty, presPenalty := mergeCallOptions(data.SessionID, smartModel, smartProviderCfg)

	// R4-1/R4-2/R4-3: recompile and rebind the call's OWN restricted-run
	// policy from the spec serialized on the durable row. This is what
	// makes the R3-4 per-call arming in runOwned (SetSessionRunAllowlistForCall,
	// keyed by this call's LogicalCallID) apply to durable restarts: each
	// rebuilt call is judged by the policy ITS caller declared, never by a
	// session-wide last-writer-wins baseline, and its sub-agents inherit
	// both auto-approval and the restriction (runSubAgent →
	// InheritSessionRunAllowlist). A nil spec — rows persisted before the
	// spec field existed, or rows queued by non-ExecuteRun callers — arms
	// nothing: such a turn keeps the historical fallback chain (session
	// baseline if one is armed in this process, else the process-wide
	// gate). That is deliberately NOT a synthetic deny-all: web-origin
	// durable calls belong to interactive sessions whose permission
	// requests must still reach the UI, and the gate is only consulted on
	// the auto-approve path anyway. BuildRunAllowlist drops unparseable
	// patterns and reports them; the compiled allowlist stays restricted
	// even then, so a corrupted spec fails closed per pattern.
	var rebuiltRunAllowlist *permission.RunAllowlist
	if data.RunAllowlistSpec != nil {
		compiledRebuilt, compileErr := permission.BuildRunAllowlist(permission.RunAllowlistSpec{
			Restrict:   data.RunAllowlistSpec.Restrict,
			AllowTools: data.RunAllowlistSpec.AllowTools,
			AllowBash:  data.RunAllowlistSpec.AllowBash,
		})
		if compileErr != nil {
			slog.Warn("RebuildSessionAgentCall: dropped invalid restricted-run patterns from the durable row's policy spec",
				"session_id", data.SessionID, "err", compileErr)
		}
		rebuiltRunAllowlist = &compiledRebuilt
	}

	// T12: recompile and rebind the call's OWN folder scope from the spec
	// serialized on the durable row. CallOptions is json:"-" and never
	// survives the queue handoff, so without this a rebuilt scoped call
	// would carry no FolderScope at all and fall back to the shared
	// unscoped toolset — the silent restart promotion T12 exists to
	// prevent. A nil spec arms nothing: unscoped calls, web-origin rows
	// (never folder-scoped today), and pre-migration rows keep the
	// historical fallback unchanged. A spec that FAILS to canonicalize or
	// recompile keeps the zero FolderScope — which denies every operation
	// on every path — so a corrupted or unresolvable row fails CLOSED (a
	// file-blind turn that can still talk) rather than open (an unscoped
	// one with the full legacy file surface). That is the same direction
	// as the run-allowlist handling above, where dropped patterns leave
	// the compiled matcher restricted.
	//
	// R5-2 (P0 security review): the persisted spec is raw (never
	// canonicalized before persisting, see ExecuteRun), so it is
	// canonicalized here with the SAME resolveScopedPath algorithm every
	// REQUESTED item path goes through, exactly like the initial in-process
	// compile does.
	//
	// R12-H2b §2.2: a rebuilt call that carries a fence canonicalizes its
	// scope WITH the resolved provider, not against the real disk — the
	// nil disk argument was only correct while no provider could survive
	// the queue. prep was acquired at the top, so the provider is live
	// here; the OS-disk (nil) argument stays for every unfenced row.
	//
	// R5-3 (P0 security review): this used to be the ONLY thing
	// rebuiltCallOptions ever carried — a rebuilt call's DisableSubAgents,
	// ModelRole and timeout-watchdog policy were silently dropped even
	// though CallOptionsSpec now persists them, because this block never
	// looked at that field at all. Reconstruct the primitive fields FIRST
	// (fromSessionCallOptionsSpec needs no compilation, unlike FolderScope
	// below) and layer the compiled scope on top when the row also
	// declares one, so every replay-relevant field lands on the SAME
	// CallOptions value together. A row carrying neither spec still
	// leaves rebuiltCallOptions nil, exactly as before this fix.
	//
	// R6-4 (P2 security review round 6): fromSessionCallOptionsSpec now
	// refuses a non-nil spec whose Version does not match the current
	// coresession.CallOptionsSpecVersion instead of partially decoding it —
	// propagate that refusal here rather than swallowing it, so a row
	// written by a newer/older binary's incompatible schema fails the
	// whole restart closed instead of silently running with whatever
	// subset of fields happened to decode.
	if data.CallOptionsSpec != nil || data.FolderScopeSpec != nil {
		var err error
		rebuiltCallOptions, err = fromSessionCallOptionsSpec(data.CallOptionsSpec)
		if err != nil {
			releasePrep()
			return SessionAgentCall{}, fmt.Errorf(
				"RebuildSessionAgentCall: refusing durable row with an incompatible CallOptionsSpec: %w", err)
		}
		if rebuiltCallOptions == nil {
			rebuiltCallOptions = &CallOptions{}
		}
		if rebuiltCallOptions.BuildScope == nil {
			EnsureCallBuildScope(rebuiltCallOptions)
		}
	}
	if data.FolderScopeSpec != nil {
		var compiledScope permission.FolderScope
		var canonDisk tools.DiskProvider
		if prep != nil {
			canonDisk = prep.provider
		}
		canonSpec, canonErr := tools.CanonicalizeFolderScopeSpec(
			ctx, canonDisk, *fromSessionFolderScopeSpec(data.FolderScopeSpec))
		if canonErr != nil {
			slog.Error("RebuildSessionAgentCall: the durable row's folder-scope spec failed to canonicalize; scoping the rebuilt turn to deny-everything",
				"session_id", data.SessionID, "err", canonErr)
		} else {
			var scopeErr error
			compiledScope, scopeErr = permission.BuildFolderScope(canonSpec)
			if scopeErr != nil {
				slog.Error("RebuildSessionAgentCall: the durable row's folder-scope spec failed to recompile; scoping the rebuilt turn to deny-everything",
					"session_id", data.SessionID, "err", scopeErr)
			}
		}
		rebuiltCallOptions.FolderScope = &compiledScope
	}
	if rebuiltCallOptions != nil && rebuiltCallOptions.FolderScope != nil {
		replayCtx := WithCallOptions(ctx, rebuiltCallOptions)
		if err := c.rejectScopedCallOnCLIProvider(replayCtx, "smart", smartProviderCfg); err != nil {
			releasePrep()
			return SessionAgentCall{}, err
		}
		if workerModelCfg, ok := cfg.Models[config.SelectedModelTypeWorker]; ok && workerModelCfg.Model != "" {
			if workerProviderCfg, ok := cfg.Providers.Get(workerModelCfg.Provider); ok {
				if err := c.rejectScopedCallOnCLIProvider(replayCtx, "worker", workerProviderCfg); err != nil {
					releasePrep()
					return SessionAgentCall{}, err
				}
			}
		}
	}

	questionState, err := c.rebuiltChildQuestionState(ctx, data.SessionID)
	if err != nil {
		releasePrep()
		return SessionAgentCall{}, err
	}

	// R12-H2b §2.2 fence transfer: every fallible rebuild step has passed.
	// Bind a fresh Call owner to the fence's live binding, register its
	// release on the rebuilt call's build scope (closed by
	// RunSessionAgentCall when the call's execution ends or fails), stamp
	// the requirement, and release both the prep token and the row-keyed
	// holder — the transfer is complete.
	if prep != nil {
		if rebuiltCallOptions == nil {
			rebuiltCallOptions = &CallOptions{}
		}
		EnsureCallBuildScope(rebuiltCallOptions)
		requirement := prep.requirement
		opts, callRelease, bindErr := bindExistingCallDiskBinding(c.diskCaps, requirement.BindingID, uuid.NewString(), rebuiltCallOptions)
		if bindErr != nil {
			releasePrep()
			return SessionAgentCall{}, &ErrCallAlreadyAttempted{
				Err: fmt.Errorf("%w: durable row's disk provider could not be re-bound (session=%s): %s", ErrDiskProviderUnavailable, data.SessionID, bindErr),
			}
		}
		opts.Requirement = &requirement
		opts.BuildScope.Register(callRelease)
		rebuiltCallOptions = opts
		prep.release()
		releaseDurableContinuationOwner(c.diskCaps, requirement.BindingID, rowID)
	}

	contract := agentcall.CloneRoleContractForCall(data.RoleContract)
	if contract != nil {
		if err := contract.Validate(); err != nil {
			releasePrep()
			return SessionAgentCall{}, fmt.Errorf("RebuildSessionAgentCall: invalid durable role contract: %w", err)
		}
		if rebuiltCallOptions != nil && rebuiltCallOptions.RoleContract != nil && !rebuiltCallOptions.RoleContract.Equal(contract) {
			releasePrep()
			return SessionAgentCall{}, ErrAgentRoleMismatch
		}
	}
	if contract == nil && rebuiltCallOptions != nil {
		contract = agentcall.CloneRoleContractForCall(rebuiltCallOptions.RoleContract)
	}
	if contract != nil && data.RequestedModelRole != "" && contract.Name != data.RequestedModelRole {
		releasePrep()
		return SessionAgentCall{}, ErrAgentRoleMismatch
	}
	if contract == nil && data.RequestedModelRole != "" && !RequestedModelRole(data.RequestedModelRole).Builtin() {
		releasePrep()
		return SessionAgentCall{}, ErrAgentRoleUnconfigured
	}
	if contract != nil && (rebuiltCallOptions == nil || rebuiltCallOptions.RoleContract == nil) {
		rebuiltCallOptions = WithRoleContractCopy(rebuiltCallOptions, contract)
	}
	call := SessionAgentCall{
		FinalizationAuthorities: authorities,
		SessionID:               data.SessionID,
		LogicalCallID:           data.LogicalCallID, // P2-1 fix: restore stable ID
		Prompt:                  data.Prompt,
		Attachments:             data.Attachments,
		ProviderOptions:         providerOptions,
		MaxOutputTokens:         data.MaxOutputTokens,
		Temperature:             temp,
		TopP:                    topP,
		TopK:                    topK,
		FrequencyPenalty:        freqPenalty,
		PresencePenalty:         presPenalty,
		NonInteractive:          data.NonInteractive,
		RequestedModelRole:      RequestedModelRole(data.RequestedModelRole),
		RequestedModelSource:    data.RequestedModelSource,
		// recompiled from the durable row's spec (R4-1).
		RunAllowlist: rebuiltRunAllowlist,
		// Keep the spec on the rebuilt call so a re-queued copy re-serializes it.
		RunAllowlistSpec: fromSessionRunAllowlistSpec(data.RunAllowlistSpec),
		FolderScopeSpec:  fromSessionFolderScopeSpec(data.FolderScopeSpec),
		// The recompiled scope rides in CallOptions (json:"-",
		// process-local); RunSessionAgentCall rebinds the toolset from it.
		CallOptions:          rebuiltCallOptions,
		RoleContract:         contract,
		SystemPromptOverride: data.SystemPromptOverride,
		MaxCost:              data.MaxCost,
		MaxTokens:            data.MaxTokens,
		ExistingMessageID:    data.ExistingMessageID,
		InjectID:             data.InjectID,
		SmartModel:           &smartModel,
		FastModel:            &fastModel,
		PersistSmartModel:    data.PersistSmartModel,
		PersistFastModel:     data.PersistFastModel,
		SystemPromptPrefix:   data.SystemPromptPrefix,
		SystemPrompt:         data.SystemPrompt,
		// R5-7 (P2 security review): restore the persisted entry-channel
		// origin. Both ToSessionAgentCallData/FromSessionAgentCallData
		// already round-trip Origin, but this rebuild path constructs its
		// own SessionAgentCall literal from `data` directly rather than
		// calling FromSessionAgentCallData, so it must copy the field
		// itself or a replayed call silently reverts to
		// message.OriginUnspecified despite the durable row carrying the
		// real value — disagreeing with the audit/transport metadata of
		// the request that actually entered the queue.
		Origin:              data.Origin,
		AutoResumed:         data.AutoResumed,
		BackgroundJobNotice: data.BackgroundJobNotice,
		// Mark as originating from the durable queue so mailbox.submit can
		// skip mb.submitted for this call (P0-1: avoid double-execution).
		// See agent.SessionAgentCall.FromDurableQueue documentation.
		FromDurableQueue: true,
		BatchQuestion:    questionState,
	}
	if call.RoleContract != nil {
		if call.CallOptions == nil {
			call.CallOptions = &CallOptions{}
		}
		call.CallOptions.RoleContract = agentcall.CloneRoleContractForCall(call.RoleContract)
	}
	return call, nil
}

// MaxOutputTokensFor resolves the output-token limit a call sends for a
// model: the operator's per-model max_tokens when set, else the catalog's
// default — clamped to the catalog's maximum output when the catalog knows
// one (zai rejects max_tokens outside [1,131072]; the schema-legal 200000
// used to go out unclamped and fail every reviewer pass, RUSH-GUARD-REVIEW
// defect 2). A catalog cap of 0 means unknown: the value passes through,
// and 0 still means "don't send the parameter" (agent_turn.go).
func MaxOutputTokensFor(cfg catwalk.Model, configured int64) int64 {
	limit := cfg.DefaultMaxTokens
	if configured != 0 {
		limit = configured
	}
	if cap := cfg.DefaultMaxTokens; cap > 0 && limit > cap {
		limit = cap
		// One line, only when an operator-configured value is actually
		// reduced; the clamp itself stays unconditional.
		slog.Warn("output token limit reduced to model catalog maximum",
			"model", cfg.ID, "configured", configured, "cap", cap)
	}
	return limit
}
