// Package agent is the core orchestration layer for Rush AI agents.
//
// It provides session-based AI agent functionality for managing
// conversations, tool execution, and message handling. It coordinates
// interactions between language models, messages, sessions, and tools while
// handling features like automatic summarization, queuing, and token
// management.
package agent

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent/state"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchmeta"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/drainctl"
	mailboxpkg "github.com/PHPCraftdream/rush/internal/agent/runtime/exec/mailbox"
	sessionowner "github.com/PHPCraftdream/rush/internal/agent/runtime/exec/sessionowner"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/sessionprompt"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/titlegen"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/turnstep"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/callbeat"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/provauth"
	toolwrap "github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	"github.com/PHPCraftdream/rush/internal/agent/safety/notify"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/sync/csync"
	"github.com/PHPCraftdream/rush/internal/kit/sync/pubsub"
	sessionlock "github.com/PHPCraftdream/rush/internal/session/proc/sessionlock"
	runq "github.com/PHPCraftdream/rush/internal/session/run/sessionrun"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

const (
	// contextSlideRatio is the fraction of context window retained when the
	// sliding window kicks in (e.g. 0.70 = keep the newest 70% of tokens).
	contextSlideRatio = 0.70

	// contextSlideThreshold is the fraction of remaining context that triggers
	// the sliding window. When less than (1-contextSlideRatio) of the window is
	// left we trim the oldest messages so the next call fits within the budget.
	contextSlideThreshold = 1.0 - contextSlideRatio

	// streamIdleTimeoutDefault is the default tolerance for "no streaming
	// event for this long" before the watchdog cancels the LLM request.
	// Configurable per-app via Options.StreamIdleTimeoutSeconds, plumbed
	// through SessionAgentOptions.StreamIdleTimeout. Read at Run()-time
	// via effectiveStreamIdleTimeout below.
	//
	// Raised to 10 min on 2026-06-17. Extended-thinking models (GLM-5.2
	// on max effort, Opus 4.7+ with large thinking budgets, Sonnet 4.5
	// with thinking_budget ~32k) routinely go silent at the wire while
	// reasoning server-side — no reasoning_content deltas are streamed
	// until the final answer arrives. The previous 3-minute default
	// killed those runs prematurely. 10 minutes covers every observed
	// case so far without letting truly hung streams sit forever.
	// Operators who want the old behaviour can set the value back via
	// Options.StreamIdleTimeoutSeconds.
	// Aliased to the Phase-3 drainctl canonical constant; the value and
	// rationale history stay here for reference.
	streamIdleTimeoutDefault = drainctl.StreamIdleTimeoutDefault
	// streamWatchdogTick is how often the watchdog re-checks the
	// last-activity timestamp. Keep small enough that a stall is detected
	// promptly (well under streamIdleTimeout) but large enough not to
	// dominate logs.
	streamWatchdogTick = 30 * time.Second
)

const (
	// toolExecutionMaxDefault is the never-freeze backstop: the maximum
	// wall-clock a single tool may run while the stream watchdog is paused
	// (between OnToolCall and OnToolResult) before the watchdog force-
	// cancels the turn. Bash auto-backgrounds at 60s and batch output
	// polling is bounded, so this only catches truly stuck tools (hung MCP
	// tools, a blocked polling wait on a deadlocked process, or a sub-agent
	// delegation via the "agent" tool that never returns).
	// Configurable via Options.StreamToolTimeoutSeconds.
	//
	// One value applies uniformly to every tool, including a sub-agent
	// delegation — there used to be a separate, larger cap
	// (orchestratorToolExecutionMaxDefault, 45m) reserved for delegations
	// while plain tools kept a shorter one (15m). That split caused its own
	// false cutoffs: a sub-agent's OWN plain tool call (a slow build/test
	// inside ITS turn, not a delegation) still only got the short cap, so
	// legitimate long-running work inside a sub-agent kept getting killed
	// just as often as a parent waiting on a delegation used to be killed
	// by the old single 15m cap. Unifying to one generous value avoids
	// both directions of false cutoff at the cost of a genuinely wedged
	// tool taking longer to get caught — worth it since the point is to
	// bound the wait, not to bound it tightly.
	toolExecutionMaxDefault = 45 * time.Minute

	// toolCleanupGraceDefault is a fixed buffer added ON TOP of
	// toolMaxDuration before the stream watchdog is allowed to force-cancel
	// a tool-in-flight. It exists for the parent/child cancellation race
	// created by toolExecutionMaxDefault's unification above: a tool call
	// that is itself an `agent`-tool delegation runs a nested Run()/runTurn()
	// with its own stream watchdog, started strictly LATER than the
	// parent's (the parent starts timing from OnToolCall — the moment it
	// decided to delegate; the child starts timing only once its own turn
	// actually begins executing, after init and the DB preamble). Both
	// watchdogs share the same toolMaxDuration, so the parent's clock — with
	// its head start — would always reach the cap first and cancel genCtx,
	// which cascades into the child's ctx, before the child's own watchdog
	// ever gets a chance to fire on ITS cap and unwind cleanly (finish part,
	// cost transfer per task #197, goroutine dump). This grace is applied
	// uniformly to every tool-in-flight regardless of kind — it is not a
	// tool-name-keyed special case (that pattern was deliberately rejected
	// above); it just gives whichever tool is running a little extra runway
	// past its nominal cap, which is harmless for a plain tool and decisive
	// for a delegation. Configurable via Options.ToolCleanupGrace for tests;
	// 0 falls back to this default rather than disabling the grace, since an
	// accidental zero would silently reopen the race this constant exists
	// to close.
	//
	// HONEST SCOPE (found overstated by an @oh review of task #205's own
	// fix — corrected here rather than in a follow-up commit that could go
	// unread): 90s only guarantees the child wins the race against the
	// PARENT'S watchdog start skew — the gap between the parent's OnToolCall
	// and the child's own watchdog starting (init + DB preamble), which
	// really is sub-second to low seconds. It does NOT bound how long the
	// child may productively work before the tool call that actually wedges
	// starts. Concretely: parent fires at delegationStart + M + 90s; child
	// fires at (delegationStart + skew + workDuration) + M, where
	// workDuration is the child's own prior productive work before hitting
	// its stuck tool — unbounded, since the child's watchdog resets on every
	// tool-call boundary (see toolFinished's doc below). The child wins only
	// when skew + workDuration < 90s, i.e. only when the child wedges
	// EARLY (near-immediately after being delegated to) — the common "child
	// worked productively for minutes, THEN wedged deep into its turn" case
	// is NOT covered: the parent still force-cancels it first. What this
	// grace DOES guarantee unconditionally: the parent never fires before
	// its own toolMaxDuration+90s has elapsed since delegating, giving any
	// child that happens to wedge quickly (the case this was originally
	// observed in) real runway to clean up. A structural fix for the general
	// case would need the child to push progress signals the parent's own
	// watchdog resets on — not implemented; tracked as a follow-up, not a
	// release blocker, since the practical loss on the uncovered path is
	// diagnostic quality (finish part / goroutine dump), not correctness —
	// the parent still terminates, and task #197 already made the
	// cost-transfer step itself cancel-immune.
	//
	// Fork patch, task #205: this default is applied ONLY to a NON-sub-agent
	// (top-level) session — see effectiveToolCleanupGrace's doc. Applying it
	// to a sub-agent's own watchdog as well (task #200's original fix) made
	// the race worse, not better: with identical toolMaxDuration+grace on
	// both sides, the 90s cancels out of the "child must fire before parent"
	// inequality algebraically, leaving the parent's head start (from
	// OnToolCall, before the child's own watchdog even starts) as the only
	// deciding factor — so the parent always still won regardless of how
	// early the child wedged. A sub-agent can never itself be waiting on a
	// nested `agent`-tool delegation (the `agent` tool is excluded from
	// workerToolNames for sub-agents — see buildToolsAgentConfig), so it is
	// always the deepest watchdog in the chain and never needs runway to let
	// a nested watchdog go first.
	toolCleanupGraceDefault = 90 * time.Second

	// defaultCheckpointInterval is the default coalescing interval for
	// mid-stream DB flushes of in-progress assistant text. When > 0,
	// the auto-checkpoint ticker writes the Parts to DB at most once
	// per interval, bounding the text lost to a SIGTERM during final
	// composition. 0 disables checkpointing. Overridden by
	// SessionAgentOptions.CheckpointInterval.
	// Fork patch: batch 8.
	defaultCheckpointInterval = 2 * time.Second
)

// sessionPreambleMaxDurationDefault bounds the DB preamble at the top of
// Run() — sessions.Get, getSessionMessages, createUserMessage — all of which
// route through the single-writer sql.DB connection (SetMaxOpenConns(1) in
// internal/db/connect.go). The stream watchdog is not started until AFTER
// this preamble, so before this fix a stuck writer connection (a concurrent
// sub-agent's own preamble wedged on it, etc.) hung the whole turn invisibly
// and unboundedly: no watchdog running yet means no cancellation, no timeout
// log line, nothing — just a process that sits there with a "SessionAgent.Run:
// starting" log line and never another. Observed live: PID 28908 logged that
// line for a sub-agent session and then went silent for 10+ minutes while the
// lock heartbeat kept ticking (heartbeat is independent of actual progress —
// see task #192). This cap is generous — normal SQLite reads/writes take low
// milliseconds — so tripping it means something is genuinely wedged, not
// slow. Overridden per-agent via SessionAgentOptions.SessionPreambleMaxDuration,
// resolved at Run()-time via effectiveSessionPreambleMaxDuration below.
const sessionPreambleMaxDurationDefault = 60 * time.Second

// turnConfig is the immutable per-call snapshot of everything model- and
// prompt-shaped a turn needs (task #265, P0-1). Resolved ONCE — from the
// call where it pins values, otherwise from the agent's shared fields —
// then passed by value, so nothing downstream can observe a mid-run change
// made by a concurrent session.
type turnConfig struct {
	smartModel   Model
	fastModel    Model
	systemPrompt string
	promptPrefix string
}

// resolveTurnConfig builds the snapshot for one call. Reads each shared
// field exactly once; a value pinned on the call wins over the shared one.
func (a *sessionAgent) resolveTurnConfig(call SessionAgentCall) turnConfig {
	cfg := turnConfig{
		smartModel:   a.smartModel.Get(),
		fastModel:    a.fastModel.Get(),
		systemPrompt: a.systemPrompt.Get(),
		promptPrefix: a.systemPromptPrefix.Get(),
	}
	if call.SmartModel != nil {
		cfg.smartModel = *call.SmartModel
	}
	if call.FastModel != nil {
		cfg.fastModel = *call.FastModel
	}
	if call.SystemPromptPrefix != nil {
		cfg.promptPrefix = *call.SystemPromptPrefix
	}
	if call.SystemPrompt != nil {
		cfg.systemPrompt = *call.SystemPrompt
	}
	// Per-session system prompt beats the global one — same precedence this
	// had when it lived inline in runTurn.
	if call.SystemPromptOverride != "" {
		cfg.systemPrompt = call.SystemPromptOverride
	}
	return cfg
}

type sessionAgent struct {
	smartModel         *csync.Value[Model]
	fastModel          *csync.Value[Model]
	systemPromptPrefix *csync.Value[string]
	systemPrompt       *csync.Value[string]
	tools              *csync.Slice[fantasy.AgentTool]
	// coord is the owning coordinator (nil on bare fixtures): the batch
	// facts, reaction store and notice pull all route through it. The
	// deleted workLedger's remaining retained state (hint counter, external
	// driver mirror, supervision) lives on the coordinator too.
	coord  agentcall.CoordinatorPort
	config *config.ConfigStore

	// wsHomeOverride is the WS-1 test seam (#1142 step C): when non-nil it
	// replaces config.WorkspaceHome() in processWorkspace, so a test can
	// model a shared-from-linked process (non-empty workspace, home=false)
	// without a config store that would produce one. Production wiring never
	// sets it; home in production comes from the single source
	// config.WorkspaceHome() (false only for a linked worktree on the shared data directory, SD-D #1143).
	wsHomeOverride *bool

	// onSessionIdle, when non-nil, fires with a session id every time THIS
	// agent's mailbox genuinely releases that session -- called from
	// abandonOwnershipWithHandoff (agent_ownership.go), the one function
	// every Run()/RunWithReservedOwnership/ReleaseExclusive exit funnels
	// through. Phase 3's by-construction "session became idle" trigger
	// (docs/plans/2026-09-28-async-phase3-spec.md, orchestrator decision
	// item 1): unlike the scattered per-caller re-check calls it fires for
	// EVERY exit on EVERY SessionAgent this coordinator builds, including a
	// delegated child's driver (whose turns never pass through
	// coordinator.runInternal at all) -- a future Run() caller that forgets
	// its own manual trigger cannot silently strand a delegation. A stale
	// firing (a new owner already re-claimed the mailbox) is a harmless
	// no-op: the callback re-reads current mailbox state, not a snapshot.
	onSessionIdle func(sessionID string)

	// runWg tracks all active Run() calls across this agent. CancelAll waits
	// on this WaitGroup to ensure all dispatcher goroutines have fully
	// unwound before proceeding with shutdown. This provides a true join
	// primitive instead of the old IsBusy() polling approach, which could
	// report "not busy" before the actual Run() goroutine had finished
	// its cleanup and unwound. Every entry point that starts a dispatcher
	// (Run, RunSessionAgentCall) calls Add(), and every exit path calls
	// Done() in a defer.
	runWg sync.WaitGroup

	// shuttingDown latches on the first CancelAll and is checked by Run
	// before it claims any session. Round 14 closing review, blocker 1:
	// the per-mailbox `stopped` latch only stops an EXISTING turn loop from
	// picking up more work — it cannot stop a NEW owner from appearing.
	// After CancelAll's sweep, a mailbox that ends at mbIdle happily grants
	// ownership to the next Run(), which then runs a full provider turn
	// that the (already-finished) sweep will never cancel. Worse, mailboxes
	// are created lazily, so a Run for a session id the sweep never saw
	// gets a fresh mailbox with stopped == false — no race required.
	//
	// Entry points that can still call Run after the sweep are real and
	// several: coordinator.startDetachedRun (its own detached goroutine on
	// a WithoutCancel context), runSummarize's tail, Summarize, and the web
	// handlers — none of which observe per-mailbox state.
	//
	// Agent-level and one-way, for the same reason `stopped` is: the agent
	// belongs to a process that is exiting.
	shuttingDown atomic.Bool

	// admitMu/stopping form the admission gate that closes a real "Add
	// concurrently with Wait" race between Run()/Summarize's runWg.Add(1)
	// and CancelAll's runWg.Wait(). P1-1: Run/Summarize used to call
	// runWg.Add(1) and then check shuttingDown as two separate,
	// unsynchronized steps. Between the Add and the check, a concurrent
	// CancelAll could set shuttingDown and spin up its runWg.Wait() goroutine
	// while the counter was still 0 — Wait() could then return (nothing to
	// wait for) a moment before the Add(1) landed, which either panics
	// ("Add called concurrently with Wait", per the sync.WaitGroup contract:
	// "calls with a positive delta that start when the counter is zero
	// must happen before a Wait") or lets a new Run/Summarize start after
	// CancelAll has already told its caller shutdown was safe.
	//
	// The fix: shuttingDown is only ever flipped false->true, and every
	// read (Run/Summarize via tryAdmitRunWg) and the one write (CancelAll)
	// happen under admitMu. So either the Run/Summarize critical section
	// runs entirely before CancelAll's (shuttingDown was still false:
	// runWg.Add(1) is guaranteed to complete, and complete-before, CancelAll's
	// subsequent cancel+Wait-spawn), or it runs entirely after (shuttingDown
	// is already true: tryAdmitRunWg bails out and never calls Add at all).
	// There is no interleaving left where Add and Wait can race.
	// Pattern mirrors P0-3's RunQueuePump.admitMu/stopping gate.
	admitMu sync.Mutex

	isSubAgent           bool
	sessions             coresession.Service
	messages             message.Service
	disableAutoSummarize bool
	isYolo               bool
	notify               pubsub.Publisher[notify.Notification]
	// streamIdleTimeout, when > 0, overrides streamIdleTimeoutDefault for
	// every Run() on this agent. Set from Options.StreamIdleTimeoutSeconds
	// via SessionAgentOptions at construction. 0 = use the default.
	streamIdleTimeout time.Duration
	// streamWatchdogTick, when > 0, overrides streamWatchdogTick for every
	// Run()/Summarize() on this agent. Set from SessionAgentOptions at
	// construction. 0 = use the default (30s).
	streamWatchdogTick time.Duration
	// titleJoinGrace, when > 0, overrides titlegen.JoinGrace
	// (formerly the agent root package's titleJoinGrace const) for every
	// Run() on this agent. Set from
	// SessionAgentOptions.TitleJoinGrace at construction. 0 = use the
	// default (10s). Test-only seam (task #454, following up on task
	// #450/#453's test-speed investigation): several tests assert on the
	// grace period actually firing (a slow title provider must be
	// abandoned by the turn, not joined forever) and had no way to observe
	// that faster than the real bound.
	titleJoinGrace time.Duration
	// cancelAllGrace, when > 0, overrides CancelAll's own 5s runWg.Wait
	// grace period (a separate constant from titleJoinGrace, even though
	// both happen to default to 5s). Set from
	// SessionAgentOptions.CancelAllGrace at construction. 0 = use the
	// default (5s). Test-only seam (task #454), same rationale as
	// titleJoinGrace.
	cancelAllGrace time.Duration
	// titleGens holds the cancel funcs of the in-flight title-generation
	// goroutines so CancelAll can stop them. Their contexts are deliberately
	// detached from every turn's own cancel (titlegen.Gen.Start), which
	// makes this registry the only hook that reaches them — see
	// titlegen.Registry. Nil on a bare &sessionAgent{} (unit-test fixtures
	// that never launch a title goroutine); every production agent gets one
	// from NewSessionAgent.
	titleGens *titlegen.Registry
	// titleGen owns session title generation (moved from agent_title.go):
	// Gen.Start launches the detached goroutine from runTurn and
	// Gen.Generate runs it. Shares titleGens so CancelAll reaches it. Its
	// dependencies are reached through the child-owned titlegen.Host port
	// (titleGenHost below); no Gen dependency field is exported.
	titleGen *titlegen.Gen
	// dataDir is the absolute path to .rush/, used for the per-session
	// inter-process file lock. Empty means locking is disabled (legacy
	// callers / tests). Plumbed from SessionAgentOptions.DataDirectory.
	dataDir       string
	stopToolGrace time.Duration
	// lockOptions holds session.LockOption values passed from
	// SessionAgentOptions. Used when the agent acquires inter-process locks
	// via session.TryAcquireSessionLockWithOptions. Primarily for tests.
	lockOptions []sessionlock.LockOption
	// testReserveRebindSeam, when non-nil, is invoked by
	// RunWithReservedOwnership strictly after tryAdmitRunWg succeeds and
	// strictly before mailbox.rebindDispatcher runs — the narrow window in
	// which a concurrent CancelAll can latch mb.Stopped between admission
	// and the rebind. Test-only (task #641 F-4); nil (a no-op) in every
	// production path, mirroring mailbox.TestLoopRearmSeam's idiom.
	testReserveRebindSeam func()
	// checkpointInterval is plumbed from SessionAgentOptions.
	// When > 0 the Run method starts a coalescing ticker that flushes
	// in-memory streaming Parts to DB mid-step, bounding text loss on
	// SIGTERM. Fork patch: batch 8.
	checkpointInterval time.Duration
	// timeoutExtendsOnProgress, when true, makes the stream watchdog
	// extend its deadline every time streaming progress occurs.
	// Fork patch: batch 8.
	timeoutExtendsOnProgress bool
	// timeoutHardCap is the maximum wall-clock time the watchdog will
	// allow, even with continuous progress. 0 = no cap.
	// Fork patch: batch 8.
	timeoutHardCap time.Duration
	// toolMaxDuration bounds the watchdog's tool-pause (never-freeze
	// backstop). Past it the watchdog fires with a distinct "tool timeout"
	// reason so the agent turn ends instead of hanging on a stuck tool.
	// 0 = use toolExecutionMaxDefault. This is the EXPLICIT OPERATOR
	// OVERRIDE (Options.StreamToolTimeoutSeconds) and, when set, always
	// wins over the built-in default, in either direction.
	toolMaxDuration time.Duration
	// toolCleanupGrace is the buffer added on top of the resolved
	// toolMaxDuration before the watchdog force-cancels a tool-in-flight —
	// see toolCleanupGraceDefault's doc for why this exists (parent/child
	// delegation cancellation race) and effectiveToolCleanupGrace's doc for
	// full precedence. 0 = no explicit override: falls back to
	// toolCleanupGraceDefault for a top-level session, or to 0 (no grace)
	// for a sub-agent session (task #205). Tests may set a small explicit
	// value via SessionAgentOptions.ToolCleanupGrace, which always wins.
	toolCleanupGrace time.Duration
	// sessionPreambleMaxDuration bounds Run()'s DB preamble (sessions.Get,
	// getSessionMessages, createUserMessage) for THIS agent — see
	// sessionPreambleMaxDurationDefault's doc for the full rationale. 0 = use
	// sessionPreambleMaxDurationDefault; tests may override to a small value
	// via SessionAgentOptions.SessionPreambleMaxDuration instead of mutating
	// shared state.
	sessionPreambleMaxDuration time.Duration
	// titleGenerationMaxDuration bounds the background title-generation
	// goroutine for THIS agent — see titlegen.MaxDurationDefault's doc
	// for the full rationale. 0 = use titlegen.MaxDurationDefault;
	// tests may override to a small value via
	// SessionAgentOptions.TitleGenerationMaxDuration instead of mutating
	// shared state.
	titleGenerationMaxDuration time.Duration

	// activeRequests is retained for the per-turn cancel that
	// OnStepFinish's max-cost / max-tokens / peak-hours abort paths still
	// look up directly (Cancel/CancelAll now route through the mailbox
	// instead). The sessionID+"-summarize" synthetic key that used to live
	// here has been removed (#268/P0-4: compaction now owns the mailbox via
	// beginCompact, so its cancel lives in mailbox.Current.cancel). Plain
	// sessionID entries are inert (already-fired cancelFuncs) and are no
	// longer consulted for busy state (IsSessionBusy reads the mailbox).
	activeRequests *csync.Map[string, context.CancelFunc]
	turnBudget     turnstep.TurnBudget
	// mailboxes holds the per-session owner/mailbox state machine described
	// in docs/plans/2026-08-04-session-owner-mailbox-design.md. Stages
	// 2.1-2.4 migrated tryReserveSession/releaseSessionReservation,
	// InterruptAndReplace, the two-tier context split, and the inject path
	// onto the mailbox; injectQueue and sessionStartMu have been deleted as
	// fully dead. activeRequests is retained for OnStepFinish abort-path cancel
	// lookups; the sessionID+"-summarize" synthetic key has been removed
	// (#268). Both are removed in later stages. One mailbox per
	// session id, created lazily on first touch via GetOrSet and never
	// explicitly deleted — same "one map, lazily populated, entries live
	// forever" lifetime as activeRequests today.
	mailboxes *csync.Map[string, *mailboxpkg.Mailbox]
	*callbeat.CacheKeepAliveComponent

	// runAllowlists, when non-nil, lets the turn loop activate each call's
	// carried restricted-run policy (SessionAgentCall.RunAllowlist) at
	// turn start and clear it at loop end (R3-4). Nil (tests, bare
	// fixtures) disables the mechanism entirely — no session entry is
	// ever armed.
	runAllowlists  permission.SessionRunAllowlistManager
	restrictedRuns permission.RestrictedRunAuthorizer

	// diskCaps is the coordinator's App-owned capability manager, wired at
	// construction via SessionAgentOptions.diskCaps (R12-H2b §2.4): the
	// durable enqueue producer (restartOrphanedWithRetry) holds row-keyed
	// Continuation owners through it so a queued provider-backed call's
	// binding cannot be pruned before the pump rebuilds. Nil on bare
	// fixtures.
	diskCaps *DiskProviderRegistry

	// capsMu guards diskCaps, which is bound once at batch install,
	// possibly after construction.
	capsMu sync.Mutex
}

// bindDiskCaps binds the App-owned capability manager onto an
// already-constructed session agent (batch install path).
func (a *sessionAgent) bindDiskCaps(caps *DiskProviderRegistry) {
	a.capsMu.Lock()
	defer a.capsMu.Unlock()
	a.diskCaps = caps
}

// diskCapsRef returns the bound capability manager (nil until bound).
func (a *sessionAgent) diskCapsRef() *DiskProviderRegistry {
	a.capsMu.Lock()
	defer a.capsMu.Unlock()
	return a.diskCaps
}

func (a *sessionAgent) sessionOwnershipComponent() *sessionowner.Component {
	return &sessionowner.Component{
		Host:                    a,
		Mailboxes:               func() *csync.Map[string, *mailboxpkg.Mailbox] { return a.mailboxes },
		Sessions:                func() coresession.Service { return a.sessions },
		HasSummarizeQueue:       func() bool { return a.turnBudget.SummarizeQueue() != nil },
		ArmQueuedBuildRetention: func() func(*agentcall.SessionAgentCall) { return a.armQueuedBuildRetention },
	}
}

func (a *sessionAgent) OnOwnershipSessionIdle(sessionID string) {
	if a.onSessionIdle != nil {
		a.onSessionIdle(sessionID)
	}
}

// SessionAgentOptions is defined in agent_options.go (pure move, phase-4
// step 3 file-size ratchet: this file was already at the 1000-line cap).

func NewSessionAgent(
	opts SessionAgentOptions,
) SessionAgent {
	a := &sessionAgent{
		smartModel:                 csync.NewValue(opts.SmartModel),
		fastModel:                  csync.NewValue(opts.FastModel),
		systemPromptPrefix:         csync.NewValue(opts.SystemPromptPrefix),
		systemPrompt:               csync.NewValue(opts.SystemPrompt),
		config:                     opts.Config,
		isSubAgent:                 opts.IsSubAgent,
		sessions:                   opts.Sessions,
		messages:                   opts.Messages,
		disableAutoSummarize:       opts.DisableAutoSummarize,
		tools:                      csync.NewSliceFrom(toolwrap.DecorateSessionTools(opts.Tools, opts.RestrictedRuns)),
		coord:                      opts.Coord,
		onSessionIdle:              opts.OnSessionIdle,
		isYolo:                     opts.IsYolo,
		notify:                     opts.Notify,
		activeRequests:             csync.NewMap[string, context.CancelFunc](),
		turnBudget:                 turnstep.NewTurnBudget(),
		mailboxes:                  csync.NewMap[string, *mailboxpkg.Mailbox](),
		CacheKeepAliveComponent:    callbeat.NewComponent(),
		streamIdleTimeout:          opts.StreamIdleTimeout,
		streamWatchdogTick:         opts.StreamWatchdogTick,
		titleJoinGrace:             opts.TitleJoinGrace,
		cancelAllGrace:             opts.CancelAllGrace,
		dataDir:                    opts.DataDirectory,
		stopToolGrace:              opts.StopToolGrace,
		lockOptions:                opts.LockOptions,
		checkpointInterval:         opts.CheckpointInterval,
		timeoutExtendsOnProgress:   opts.TimeoutExtendsOnProgress,
		timeoutHardCap:             opts.TimeoutHardCap,
		toolMaxDuration:            opts.ToolMaxDuration,
		toolCleanupGrace:           opts.ToolCleanupGrace,
		runAllowlists:              opts.RunAllowlists,
		restrictedRuns:             opts.RestrictedRuns,
		sessionPreambleMaxDuration: opts.SessionPreambleMaxDuration,
		titleGenerationMaxDuration: opts.TitleGenerationMaxDuration,
		titleGens:                  titlegen.NewRegistry(),
		diskCaps:                   opts.diskCaps,
	}
	a.titleGen = titlegen.NewGen(titleGenHost{a: a})
	return a
}

// titleGenHost adapts a *sessionAgent to the child-owned titlegen.Host
// port (4 methods: session service, max duration, run wait group, cancel
// registry). Replaces the former exported Gen dependency fields (Sessions,
// MaxDuration, RunWg, Registry); state stays owned by the agent.
type titleGenHost struct{ a *sessionAgent }

func (h titleGenHost) Sessions() coresession.Service { return h.a.sessions }
func (h titleGenHost) MaxDuration() time.Duration    { return h.a.effectiveTitleGenerationMaxDuration() }
func (h titleGenHost) RunWg() *sync.WaitGroup        { return &h.a.runWg }
func (h titleGenHost) Registry() *titlegen.Registry  { return h.a.titleGens }

func (a *sessionAgent) SetModels(smart Model, fast Model) {
	a.smartModel.Set(smart)
	a.fastModel.Set(fast)
}

// SetTools replaces the agent's tools. Like the constructor, it wraps them
// for error logging: these two are the only doors tools have into a
// sessionAgent, so covering both means no assembly site can forget to.
func (a *sessionAgent) SetTools(tools []fantasy.AgentTool) {
	a.tools.SetSlice(toolwrap.DecorateSessionTools(tools, a.restrictedRuns))
}

func (a *sessionAgent) SetSystemPrompt(systemPrompt string) {
	a.systemPrompt.Set(systemPrompt)
}

func (a *sessionAgent) SetSystemPromptPrefix(prefix string) {
	a.systemPromptPrefix.Set(prefix)
}

func (a *sessionAgent) SystemPrompt() string {
	return a.systemPrompt.Get()
}

func (a *sessionAgent) Model() Model {
	return a.smartModel.Get()
}

// Message shaping around the provider stream: history/prompt assembly
// (preparePrompt and its orphaned-tool-call filters), user-message creation,
// cache-control options and session headers, tool-result conversion and
// provider media workarounds, context-window trimming, and input sanitisation.
func (a *sessionAgent) getCacheControlOptions() fantasy.ProviderOptions {
	return (sessionprompt.PromptComponent{}).GetCacheControlOptions()
}

func (a *sessionAgent) createUserMessage(ctx context.Context, call SessionAgentCall) (message.Message, error) {
	return (sessionprompt.PromptComponent{Messages: a.messages}).CreateUserMessage(ctx, call)
}

func (a *sessionAgent) preparePrompt(msgs []message.Message, todos []coresession.Todo, targetFamily string, attachments ...message.Attachment) ([]fantasy.Message, []fantasy.FilePart) {
	return (sessionprompt.PromptComponent{IsSubAgent: a.isSubAgent}).PreparePrompt(msgs, todos, targetFamily, attachments...)
}

func (a *sessionAgent) getSessionMessages(ctx context.Context, session coresession.Session) ([]message.Message, error) {
	return (sessionprompt.PromptComponent{Messages: a.messages}).GetSessionMessages(ctx, session)
}

func (a *sessionAgent) persistTodoSnapshot(ctx context.Context, session coresession.Session) {
	(sessionprompt.PromptComponent{Messages: a.messages, IsSubAgent: a.isSubAgent}).PersistTodoSnapshot(ctx, session)
}

func (a *sessionAgent) convertToToolResult(result fantasy.ToolResultContent) message.ToolResult {
	return (sessionprompt.PromptComponent{}).ConvertToToolResult(result)
}

func (a *sessionAgent) workaroundProviderMediaLimitations(messages []fantasy.Message, smartModel Model) []fantasy.Message {
	return (sessionprompt.PromptComponent{}).WorkaroundProviderMediaLimitations(messages, smartModel)
}

// sessionHeaders returns the HTTP headers we use for cache affinity on
// every LLM request for a given session.
//
// Thin delegate: implementation lives in
// internal/agent/runtime/policy/provauth.SessionHeaders.
func sessionHeaders(sessionID string) map[string]string {
	return provauth.SessionHeaders(sessionID)
}

// runAwaitingAdmission runs call on agent and, if THIS invocation queues the
// call instead of executing it (mailbox busy, non-fail-fast), blocks
// (bounded by ctx) until the queued call's own eventual turn -- run by
// whichever goroutine drains the mailbox -- resolves, and returns THAT
// turn's outcome instead of (nil, nil). Blocking (not a returned future) is
// deliberate: every existing caller that needs this (runSubAgent) already
// calls Run synchronously and immediately consumes *fantasy.AgentResult, so
// a blocking helper needs no restructuring of that code, and per the design
// doc's own structured-concurrency principle, waiting on live work is
// correct behavior here, not a hang -- the queued turn WILL end.
//
// queued reports whether this call's own turn was admitted immediately
// (false) or had to wait behind another owner (true) -- callers that only
// need OBSERVABILITY (wakeSession's failure-visibility bookkeeping) read
// this without blocking by NOT calling this helper at all: they call
// agent.Run directly with a turnAdmission armed on ctx and check
// wasQueued() themselves -- queued is an EXPECTED, non-failure outcome for a
// wake (the notice is already durable), so there is nothing to await there.
func (c *coordinator) runAwaitingAdmission(ctx context.Context, agent SessionAgent, call SessionAgentCall) (result *fantasy.AgentResult, err error, queued bool) {
	type outcome struct {
		result *fantasy.AgentResult
		err    error
	}
	done := make(chan outcome, 1)
	// resolveOnce guards the hook itself, independent of the channel's own
	// buffering: this call's outcome must be delivered exactly once even if
	// something upstream (a future call site, not any today) ever invokes
	// OnQueueResolved more than once for the same call.
	var resolveOnce sync.Once
	call.OnQueueResolved = func(r *fantasy.AgentResult, e error) {
		resolveOnce.Do(func() {
			select {
			case done <- outcome{r, e}:
			default:
			}
		})
	}
	admission := agentcall.NewTurnAdmission()
	result, err = agent.Run(agentcall.WithTurnAdmission(ctx, admission), call)
	if !(result == nil && err == nil && admission.WasQueued()) {
		return result, err, false
	}
	select {
	case o := <-done:
		return o.result, o.err, true
	case <-ctx.Done():
		return nil, ctx.Err(), true
	}
}

// inheritSessionEffort fills an override slot's empty reasoning effort from
// the session's durable effort, but only when the slot names the session's
// own model: the effort was recorded for that model, and applyModelOverrides
// deliberately clears the effort whenever the model differs.
func inheritSessionEffort(smart, fast *ModelOverride, sess coresession.Session) {
	if smart != nil && smart.ReasoningEffort == "" && sess.SmartModelReasoningEffort != "" &&
		smart.Model == sess.SmartModelID && smart.Provider == sess.SmartModelProvider {
		smart.ReasoningEffort = sess.SmartModelReasoningEffort
	}
	if fast != nil && fast.ReasoningEffort == "" && sess.FastModelReasoningEffort != "" &&
		fast.Model == sess.FastModelID && fast.Provider == sess.FastModelProvider {
		fast.ReasoningEffort = sess.FastModelReasoningEffort
	}
}

// The concrete host adapter the subagentsComponent runs over (the
// subagentsComponent host pattern; the thin coordinator delegates live in
// subagents_component.go).

// RunSessionAgentCall executes a SessionAgentCall directly for run queue pump execution
// (task #340, ROUND 3 migration). This bypasses the normal buildCall path since the
// call is already fully reconstructed with all necessary data.
func (c *coordinator) RunSessionAgentCall(ctx context.Context, call SessionAgentCall) (*fantasy.AgentResult, error) {
	sessionID := call.SessionID
	// gh#10d: claim scope ownership at ENTRY, BEFORE the ready gate — the
	// gate's sticky failure is one of this method's return paths, and on the
	// old code the scope-close defer sat after it, so a rebuilt Call owner
	// transferred by RebuildSessionAgentCall leaked whenever the gate
	// failed. queued-call-owned scopes are still NOT closed here: they are
	// closed by the call resolution hook when rejected, superseded, or
	// completed. close is nil-receiver safe, and idempotent.
	ownsScope := call.CallOptions != nil && call.OnQueueResolved == nil
	if ownsScope {
		defer call.CallOptions.BuildScope.Close()
	}
	if err := c.readyWg.Wait(); err != nil {
		return nil, err
	}
	runAgent, driverErr := c.finalizationQueueDriverForRun(ctx, call)
	if driverErr != nil {
		return nil, &ErrCallAlreadyAttempted{Err: driverErr}
	}
	if call.BatchQuestion == nil {
		state, err := c.rebuiltChildQuestionState(ctx, sessionID)
		if err != nil {
			return nil, err
		}
		call.BatchQuestion = state
	}
	ctx = batchmeta.ArmBatchQuestionTurnContext(ctx, call, state.WithQuestionContext, withBatchAgentQuestionBinding)
	// Durable calls bypass runInternal, so wire both result identities here.
	// The session callback is also required when a background pump execution is
	// later observed by DrainSessionNow.
	originalOnAssistantMessageCreated := call.OnAssistantMessageCreated
	if recorder := callResultRecorderFrom(ctx); recorder != nil {
		recorder.BeginCall()
		record := recorder.Capture()
		call.OnAssistantMessageCreated = func(id string) {
			record(id)
			runq.RecordExecutionAssistantIdentity(ctx, id)
			if originalOnAssistantMessageCreated != nil {
				originalOnAssistantMessageCreated(id)
			}
		}
	} else {
		call.OnAssistantMessageCreated = func(id string) {
			runq.RecordExecutionAssistantIdentity(ctx, id)
			if originalOnAssistantMessageCreated != nil {
				originalOnAssistantMessageCreated(id)
			}
		}
	}

	ctx = sessionprompt.WithCallOrigin(ctx, call.Origin)
	var roleErr error
	call, roleErr = c.restoreRequestedDelegationCall(ctx, call)
	if roleErr != nil {
		return nil, roleErr
	}
	ctx, remainingDepth, err := withPersistedCallAgentDepth(ctx, c.sessions, &call)
	if err != nil {
		return nil, fmt.Errorf("resolve queued session agent depth: %w", err)
	}

	// R4-3: after a REAL process restart the permission service's
	// autoApproveSessions map is empty (it is in-memory only, like
	// everything else the pump used to lose), so the first
	// permission-requiring tool call of a rebuilt non-interactive turn
	// would enter the interactive path and hang on a UI responder a
	// detached pump run does not have. A rebuilt call that carries a
	// policy spec is by construction an ExecuteRun-lineage call — only
	// ExecuteRun attaches WithRunAllowlistSpec, and it always
	// auto-approves its session — so its presence is the durable marker
	// that THIS session was being driven non-interactively. Re-arm it.
	// Idempotent for the in-process pump case (ExecuteRun already armed
	// it). Calls with no spec (web-origin durable calls, pre-migration
	// rows) are left exactly as before: interactive sessions must keep
	// reaching the UI, and a legacy row restarts with the pre-R4-3 status
	// quo. SessionAgentCall.NonInteractive would be the more direct
	// signal, but it is only set for sub-agent calls today and stamping it
	// on top-level runs would also change desktop-notify behavior
	// (agent_turn's `!call.NonInteractive` notification gate), which this
	// fix deliberately does not touch.
	if call.RunAllowlistSpec != nil && c.permissions != nil {
		c.permissions.AutoApproveSession(sessionID)
	}

	// T12: rebind the rebuilt call's scoped filesystem toolset. The turn
	// consumes call.Tools (runTurn), which is json:"-" and nil for every
	// pump-rebuilt call — and that nil falls back to the SHARED agent
	// toolset, which is unscoped. With the recompiled CallOptions from
	// RebuildSessionAgentCall, rebuild the per-call toolset exactly like
	// resolveSessionModels does for an in-process scoped call: attach the
	// options to THIS turn's context (buildTools and every sub-agent
	// build it spawns read CallOptions from ctx) and pin the freshly
	// built slice onto the call. A nil slice from pinCallTools must fail
	// the turn, NOT fall back to the shared toolset: for a call we KNOW
	// was scoped, the shared toolset IS the unrestricted restart T12
	// exists to prevent, so a build failure refuses the row (the pump
	// retries it) — the fail-closed direction.
	//
	// R5-3 (P0 security review): the trigger used to be FolderScope alone.
	// DisableSubAgents and ModelRole ALSO decide the pinned toolset
	// (applyCallDisableSubAgents, coordinator_tools.go reads both off the
	// ctx-carried CallOptions), so a rebuilt --agents single call with no
	// folder scope used to skip this block entirely, leave call.Tools nil,
	// and silently fall back to the shared toolset — regaining the
	// delegation tools (agent/agentic_fetch) it was declared not to have.
	// Widen the trigger to any of the three.
	//
	// R6-3 (P1 security review, round 6): the fail-closed refusal below
	// USED to be scoped to only scopedCallToolsRequired(ctx) — which, at
	// the time, only covered FolderScope/DiskProvider — so a
	// DisableSubAgents/ModelRole-only build failure fell all the way
	// through this if/else to the untouched, still-nil call.Tools, which
	// resolves to the shared unscoped toolset at turn start
	// (agent_turn.go). That is precisely the fail-open widening this
	// block exists to prevent, just for a different pair of fields than
	// the ones it originally guarded. scopedCallOptionsRequireDistinctTools
	// (coordinator_models.go) now agrees with this block's own trigger
	// condition — FolderScope, DiskProvider, DisableSubAgents, or a
	// non-empty ModelRole — so pinCallTools itself returns a non-nil error
	// in every case this outer `if` is entered and the build fails; there
	// is no longer a live "fall back to shared toolset" branch inside this
	// block at all.
	if scopedCallOptionsRequireDistinctTools(call.CallOptions) || remainingDepth == 0 {
		ctx = WithCallOptions(ctx, call.CallOptions)
		cfg, _ := c.cfg.Snapshot()
		scopedTools, err := c.pinCallTools(ctx, cfg)
		if err == nil && scopedTools == nil && remainingDepth == 0 {
			err = errors.New("exhausted agent depth requires a pinned toolset")
		}
		if err != nil {
			// Assembly error: the build scope closes here, releasing this
			// call's construction owners (R12-H2 §1.2).
			if call.CallOptions != nil {
				call.CallOptions.BuildScope.Close()
			}
			return nil, fmt.Errorf(
				"failed to build the rebuilt call's tool-shaping toolset; refusing to restart the turn on the shared unscoped toolset: %w", err)
		}
		call.Tools = scopedTools
	}

	// Interrupt-inject ticker: watches pending_injects for interrupt=true rows
	// written by `rush sessions inject --interrupt` in another process, and
	// (on the first hit) cancels the running turn and requeues the referenced
	// message so it picks up immediately. Bound to this turn's lifetime via
	// tickerCtx — stopped by the defer as soon as run() returns, so no
	// idle-process polling. The defer ensures the ticker goroutine has joined
	// before RunSessionAgentCall returns.
	tickerCtx, stopTicker := context.WithCancel(ctx)
	tickerDone := c.startInterruptTicker(tickerCtx, sessionID)
	// defers run LIFO: stopTicker (cancel tickerCtx) must fire before we
	// wait on tickerDone, or the join blocks forever waiting for a
	// goroutine that's still parked on <-ctx.Done().
	defer func() {
		stopTicker()
		<-tickerDone
	}()

	// gh#10d: the queued-call-owned-scope distinction and the durable scope
	// close now live in the ENTRY defer at the top of this method.

	return runAgent.Run(ctx, call)
}
