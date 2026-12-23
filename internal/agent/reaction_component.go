// The reaction chain guard (#1113, docs/plans/2026-10-01-reaction-chain-guard.
// md): a session that waits on async commands by re-launching pure wait
// commands (`sleep 90`, `echo tick`, ...) chains Drain turns that look healthy
// -- each completion pays its own reaction debt -- while achieving nothing.
// Re-launching the byte-identical previous async command (any command, A36)
// is the same polling and counts as idle; a real action clears that memory.
// The guard's COUNT and CLAIMS live in the arbiter state (R-ARB-2, one state
// under one mutex, turn_arbiter_state.go): a successful reaction closes the
// debt and must not reset the counter, which is exactly the event that masks
// the chain. State dies with a human message (resetConsecutiveResume), real
// progress, or the session; an app restart simply costs up to N more links.
package agent

import (
	"context"
	"errors"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/batchdispatch"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent/state"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/drainctl"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/turnstep"
	"github.com/PHPCraftdream/rush/internal/session"
	runq "github.com/PHPCraftdream/rush/internal/session/run/sessionrun"
	"github.com/PHPCraftdream/rush/internal/session/service/routed"
	"github.com/PHPCraftdream/rush/internal/store/db"
)

// The loop-guard detection cluster (loopDetail, hasRepeatedToolCalls,
// loopDetectedFinishText, canonicalizeBackgroundLaunchAck,
// getToolInteractionSignature, toolResultOutputString and the window/repeat
// constants) moved to runtime/exec/drainctl/loop_guard.go (drainwave #114):
// its logic is fully argument-driven and it touches no coordinator state
// (HasRepeatedToolCalls keeps its one pre-existing slog.Warn side effect),
// which is why it can live in the leaf drainctl package. These
// one-line spellings keep the agent package's call sites and tests unchanged.
type loopDetail = drainctl.LoopDetail

const (
	loopDetectionWindowSize = drainctl.LoopDetectionWindowSize
	loopDetectionMaxRepeats = drainctl.LoopDetectionMaxRepeats
)

func hasRepeatedToolCalls(steps []fantasy.StepResult, windowSize, maxRepeats int) (bool, loopDetail) {
	return drainctl.HasRepeatedToolCalls(steps, windowSize, maxRepeats)
}

func loopDetectedFinishText(detail loopDetail) (msg, details string) {
	return drainctl.LoopDetectedFinishText(detail)
}

func canonicalizeBackgroundLaunchAck(output string) string {
	return drainctl.CanonicalizeBackgroundLaunchAck(output)
}

func getToolInteractionSignature(content fantasy.ResponseContent) string {
	return drainctl.ToolInteractionSignature(content)
}

// ReactionChainLimit is N: the number of consecutive no-progress links after
// which the guard defers the session's automatic turns. Exported for the CLI
// loop's stderr/warning wording (internal/app), so the text cannot drift.
const ReactionChainLimit = drainctl.ReactionChainLimit

// reactionChainReason is the Deferred reason the guard reports.
const reactionChainReason = drainctl.ReactionChainReason

// the old link accounting moved to arb.chainLink (R-ARB-2: one state,
// one mutex). accountDrainAttempt calls the arbiter directly.

// ---- moved to runtime/exec/drainctl (child reaction_component.go, #114): DrainState + its five
// constants, CLIScopeState, ReactionDebtSource, reactionChainMarkerText,
// reactionDebtSourceHintFallback and the reaction-chain/external-driver
// component methods. These spellings keep the agent package's call sites
// (and internal/app's agent.* references) unchanged; the type ALIAS keeps
// the interface identity through the alias.

type (
	DrainState         = drainctl.DrainState
	CLIScopeState      = drainctl.CLIScopeState
	ReactionDebtSource = drainctl.ReactionDebtSource
)

const (
	DrainNone     = drainctl.DebtNone
	DrainOwed     = drainctl.DebtOwed
	DrainPaced    = drainctl.DebtPaced
	DrainDeferred = drainctl.DebtDeferred
	DrainStuck    = drainctl.DebtStuck
)

// coordinatorReactionCtlPort adapts the coordinator onto the child
// ReactionPort (the coordinatorDrainHost pattern: the child never holds the
// raw *coordinator), reusing the coordinatorDrainHost accessors. Its
// CLIScopeVerdict member is the one root-owned half: the policy verdict
// (arbiterVerdict = readTurnFacts + decide) at the CLI site.
type coordinatorReactionCtlPort struct{ coordinator *coordinator }

var _ drainctl.ReactionPort = coordinatorReactionCtlPort{}

func (p coordinatorReactionCtlPort) host() coordinatorDrainHost {
	return coordinatorDrainHost(p)
}

func (p coordinatorReactionCtlPort) Arbiter() *arbiter { return p.host().arbiter() }

func (p coordinatorReactionCtlPort) Hints() drainctl.ReactionHints { return p.host().driverHints() }

func (p coordinatorReactionCtlPort) StartRecheckTicker() { p.host().startRecheckTicker() }

func (p coordinatorReactionCtlPort) Notices() drainctl.ReactionNoticeStore {
	// A true nil interface when no store is bound: a nil *SessionNoticeStore
	// wrapped in the interface would pass the child's nil guard and then
	// dereference the missing store.
	store := p.host().sessionNoticeStore()
	if store == nil {
		return nil
	}
	return store
}

func (p coordinatorReactionCtlPort) DriverMarkers() drainctl.ReactionMarkerStore {
	return p.host().driverMarkerStore()
}

func (p coordinatorReactionCtlPort) PersistentMode() bool { return p.host().persistentMode() }

func (p coordinatorReactionCtlPort) BackgroundPendingCompletions(sessionID string) bool {
	return p.host().backgroundPendingCompletions(sessionID)
}

func (p coordinatorReactionCtlPort) OpenOnceWakeSchedules(ctx context.Context, sessionID string) ([]db.WakeSchedule, error) {
	return p.host().openOnceWakeSchedules(ctx, sessionID)
}

func (p coordinatorReactionCtlPort) SelectedDebtExists(ctx context.Context, sessionID string) (bool, error) {
	return p.host().batchCutoverFacts().SelectedDebtExists(ctx, sessionID)
}

func (p coordinatorReactionCtlPort) LiveScopeForOwners(ctx context.Context, owners []string) ([]agentcall.BatchLiveScopeEntry, error) {
	return p.host().batchCutoverFacts().LiveScopeForOwners(ctx, owners)
}

func (p coordinatorReactionCtlPort) RecoverBatchScopeDeadCandidates(ctx context.Context, sessionID string) {
	p.host().recoverBatchScopeDeadCandidates(ctx, sessionID)
}

func (p coordinatorReactionCtlPort) CLIScopeVerdict(ctx context.Context, sessionID string) (Verdict, error) {
	v, _, err := newDrainComponent(p.coordinator).arbiterVerdict(ctx, sessionID, siteCLI)
	return v, err
}

// newReactionComponent wires the reaction component over the coordinator
// adapter (the newDrainComponent pattern).
func newReactionComponent(c *coordinator) *drainctl.ReactionComponent {
	return &drainctl.ReactionComponent{Port: coordinatorReactionCtlPort{coordinator: c}}
}

// batchCutoverReactionStore returns the node-backed BatchStore behind c's
// bound fact source, for the two WRITE paths the reaction sides own:
// the step/failure reaction marker (BatchReactionMarkReactedWithMessageUpdate,
// persistStepFinish/persistFailureFinish) and Stop's wake-zero pass
// (BatchReactionSetWakeZeroForOwners, stopTree). nil means "not bound to
// this coordinator, or the bound source is not the node-backed one (the
// conservative unknown source has no store)": the callers fall back to the
// plain message write so the finish still lands. Fact READS keep flowing
// through the BatchCutoverFacts seam.
func (c *coordinator) BatchReactionStoreBindingKey() any { return c }

func batchCutoverReactionStore(c agentcall.CoordinatorBatchReactionStore) *session.BatchStore {
	if c == nil {
		return nil
	}
	v, ok := coordinatorBatchCutoverFactsBindings.Load(c.BatchReactionStoreBindingKey())
	if !ok {
		return nil
	}
	nbf, ok := v.(nodeBatchCutoverFacts)
	if !ok || nbf.Store() == nil {
		return nil
	}
	return nbf.Store()
}

// The in-turn progress guard (§2 of docs/plans/2026-10-01-in-turn-progress-guard.md).
// The POLICY — thresholds, streak folding, refusal verdicts, refusal/finish
// texts and the read-window math — lives in the leaf package
// (runtime/exec/turnstep). This file keeps the guard's original private root
// state (turnProgress, stepGuard) and the test seams the root tests and
// turnStream require; every shim below delegates to the leaf.
const (
	// inTurnRefuseAfter (S): from this many consecutive no-progress steps a
	// wait launch or an already-covered re-read is refused instead of run.
	inTurnRefuseAfter = turnstep.InTurnRefuseAfter
	// inTurnStopAfter (H): the turn is finished by the guard once the streak
	// reaches this length.
	inTurnStopAfter = turnstep.InTurnStopAfter
)

// InTurnGuardStopTitle opens the assistant finish message of a turn the guard
// stopped. UI/CLI recognize it through IsInTurnGuardStop, exactly as the run
// loop recognizes a coordinator continuation prompt.
const InTurnGuardStopTitle = turnstep.InTurnGuardStopTitle

// IsInTurnGuardStop reports whether title was written by the in-turn progress
// guard (see InTurnGuardStopTitle).
func IsInTurnGuardStop(title string) bool {
	return turnstep.IsInTurnGuardStop(title)
}

// refuseWait delegates the wait-leg verdict to the leaf policy
// (turnstep.RefuseWait).
func refuseWait(streak int, ownWork, async bool) bool {
	return turnstep.RefuseWait(streak, ownWork, async)
}

// refuseReread delegates the re-read leg verdict to the leaf policy
// (turnstep.RefuseReread).
func refuseReread(streak int) bool {
	return turnstep.RefuseReread(streak)
}

// nextStreak delegates the streak fold to the leaf policy (turnstep.NextStreak).
func nextStreak(streak int, class stepCallClass) int {
	return turnstep.NextStreak(streak, class)
}

// stopAfter delegates the hard-stop threshold to the leaf policy
// (turnstep.StopAfter).
func stopAfter(streak int) bool {
	return turnstep.StopAfter(streak)
}

// classOfStep delegates the per-step ranking to the leaf policy
// (turnstep.ClassOfStep).
func classOfStep(classes []stepCallClass) stepCallClass {
	return turnstep.ClassOfStep(classes)
}

func hasClass(classes []stepCallClass, want stepCallClass) bool {
	return turnstep.HasClass(classes, want)
}

// turnProgress is the guard's per-turn state (§1.3). One turn only; a new turn
// starts from zero. Written by prepareStep (coverage resets, guard snapshot)
// and by recordStepHistory (classes, streak, stopped), read by StopWhen — all
// sequential callbacks of one agent.Stream loop, so no lock.
type turnProgress struct {
	streak   int
	seen     readCoverage // line windows already returned in this turn; lazily built
	waits    int          // wait calls, for the finish text
	rereads  int          // re-read calls, for the finish text
	noWrites int          // native edit/multiedit calls proven not to write
	stopped  bool
	guard    stepGuard
}

// leafGuard lifts the root snapshot into the leaf's value type for the leaf
// text builders (they read only the streak/mode fields).
func leafGuard(g stepGuard) turnstep.StepGuard {
	return turnstep.StepGuard{
		Streak:      g.streak,
		OwnWork:     g.ownWork,
		Async:       g.async,
		CanEdit:     g.canEdit,
		CanDelegate: g.canDelegate,
	}
}

// leafTurnProgress lifts the root turn state into the leaf's value type for
// the finish text (which reads no coverage).
func leafTurnProgress(p turnProgress) turnstep.TurnProgress {
	return turnstep.TurnProgress{
		Streak:   p.streak,
		Waits:    p.waits,
		Rereads:  p.rereads,
		NoWrites: p.noWrites,
		Stopped:  p.stopped,
		Guard:    leafGuard(p.guard),
	}
}

// stepGuard is the immutable snapshot of one step's worth of guard state,
// built in prepareStep BEFORE the assistant message and handed to the tool
// wrappers of that step. Parallel calls of one step read one value — no lock,
// no shared mutable state (§1.3).
type stepGuard struct {
	streak               int
	ownWork, async       bool
	canEdit, canDelegate bool
	seen                 readCoverage // copy, only when a re-read could be refused
}

// stepGuardFor snapshots the turn state for one step. The coverage is copied
// at every step, not only from the refusal threshold on: recordStepHistory
// classifies each call against this very snapshot, and the streak must count a
// re-read as "no progress" from the FIRST one (§1.4 row 4) even when it is too
// early to refuse it. Files are small, so the copy is a plain map rebuild.
func stepGuardFor(p *turnProgress, ownWork, async bool) stepGuard {
	return stepGuard{
		streak:  p.streak,
		ownWork: ownWork,
		async:   async,
		seen:    p.seen.snapshot(),
	}
}

// refuseWaitCall reports whether this step refuses an async wait-only launch
// (leaf verdict turnstep.RefuseWait).
func (g stepGuard) refuseWaitCall() bool {
	return turnstep.RefuseWait(g.streak, g.ownWork, g.async)
}

// refuseRereadCall reports whether this step refuses a windowed read whose
// every window is already covered (leaf verdict turnstep.RefuseReread plus the
// per-path coverage check).
func (g stepGuard) refuseRereadCall(spans []namedSpan) bool {
	return refuseReread(g.streak) && coveredAll(g.seen, spans)
}

// coveredAll reports whether every window lies inside cov, short-circuiting on
// the first uncovered span. A nil map (no snapshot taken) never covers
// anything, so no call is ever accused of re-reading.
func coveredAll(cov readCoverage, spans []namedSpan) bool {
	if cov == nil || len(spans) == 0 {
		return false
	}
	for _, named := range spans {
		if !cov.covered(named.path, named.span) {
			return false
		}
	}
	return true
}

// applyStep folds one finished step's per-call classes into the turn state and
// returns how many of the step's calls the guard had refused. classes and
// spans are parallel: every read/re-read contributes the windows it asked for,
// added AFTER the classification — which must run against the coverage as of
// the step's START, not against this step's own reads (§1.2).
func (p *turnProgress) applyStep(classes []stepCallClass, spans [][]namedSpan) (refused int) {
	for i, class := range classes {
		switch class {
		case stepCallRead, stepCallReread:
			for _, named := range spans[i] {
				if p.seen == nil {
					p.seen = make(readCoverage)
				}
				p.seen.add(named.path, named.span)
			}
			if class == stepCallReread {
				p.rereads++
			}
		case stepCallWait:
			p.waits++
		case stepCallNoWrite:
			p.noWrites++
		case stepCallRefused:
			refused++
		}
	}
	// An act, a message insert or a trim all mean "the file may have
	// changed": coverage is dropped whatever the step also read (§1.2).
	if hasClass(classes, stepCallAct) {
		p.seen.clear()
	}
	p.streak = nextStreak(p.streak, classOfStep(classes))
	p.stopped = stopAfter(p.streak)
	return refused
}

// progressGuardMetadataJSON marshals the ClientMetadata tag stamped on a
// refusal; the classifier reads it to mark the call as refused (the tool never
// ran, so it neither progressed nor launched anything). The encode itself
// lives in the leaf package (runtime/exec/turnstep.ProgressGuardMetadataJSON).
func progressGuardMetadataJSON(refused string) string {
	return turnstep.ProgressGuardMetadataJSON(refused)
}

// progressGuardTool wraps one fantasy.AgentTool of one step and refuses, on
// that step's snapshot, the calls the plan §2.2 forbids: an async wait-only
// launch while the session has its own work (or past the threshold), and a
// windowed read whose windows were all already returned in this turn. Nothing
// runs on a refusal — no batch launch, no hook, no permission prompt — the
// model sees an ordinary error result carrying the guard's tag. The refusal
// VERDICTS and TEXTS come from the leaf policy; the wrapper itself stays in
// the root so policy_leaf.go's leaf-execution assertion can unwrap it and the
// test seams keep their concrete type.
type progressGuardTool struct {
	inner fantasy.AgentTool
	guard stepGuard
}

// wrapProgressGuard returns a tool slice with each entry wrapped in a
// progressGuardTool carrying the same step snapshot.
func wrapProgressGuard(tools []fantasy.AgentTool, guard stepGuard) []fantasy.AgentTool {
	out := make([]fantasy.AgentTool, len(tools))
	for i, tool := range tools {
		out[i] = &progressGuardTool{inner: tool, guard: guard}
	}
	return out
}

func (t *progressGuardTool) PolicyLeafTool() fantasy.AgentTool { return t.inner }

func (t *progressGuardTool) Info() fantasy.ToolInfo {
	return t.inner.Info()
}

func (t *progressGuardTool) ProviderOptions() fantasy.ProviderOptions {
	return t.inner.ProviderOptions()
}

func (t *progressGuardTool) SetProviderOptions(opts fantasy.ProviderOptions) {
	t.inner.SetProviderOptions(opts)
}

// RestrictedRunAction delegates through the inner tool, exactly as hookedTool
// does, so a tool that exposes it keeps exposing it.
func (t *progressGuardTool) RestrictedRunAction() string {
	provider, ok := t.inner.(interface{ RestrictedRunAction() string })
	if !ok {
		return ""
	}
	return provider.RestrictedRunAction()
}

func (t *progressGuardTool) Run(ctx context.Context, call fantasy.ToolCall) (fantasy.ToolResponse, error) {
	input := fantasy.ToolCallContent{ToolName: call.Name, Input: call.Input}
	if isWaitOnlyCall(input) && t.guard.refuseWaitCall() {
		return t.refuse("wait", refuseWaitText(t.guard, call))
	}
	if spans := readSpans(input); t.guard.refuseRereadCall(spans) {
		return t.refuse("reread", refuseRereadText(t.guard, spans[0]))
	}
	return t.inner.Run(ctx, call)
}

// refuse builds the error result of a blocked call. fantasy copies
// ToolResponse.Metadata straight into ToolResultContent.ClientMetadata
// (agent.go's executeSingleTool, error and success path alike), which is where
// classifyStepCall looks for the tag.
func (t *progressGuardTool) refuse(refused, text string) (fantasy.ToolResponse, error) {
	resp := fantasy.NewTextErrorResponse(text)
	resp.Metadata = progressGuardMetadataJSON(refused)
	return resp, nil
}

// refuseWaitText delegates the wait refusal text to the leaf
// (turnstep.RefuseWaitText).
func refuseWaitText(g stepGuard, call fantasy.ToolCall) string {
	return turnstep.RefuseWaitText(leafGuard(g), call)
}

// refuseRereadText delegates the re-read refusal text to the leaf
// (turnstep.RefuseRereadText).
func refuseRereadText(g stepGuard, first namedSpan) string {
	return turnstep.RefuseRereadText(leafGuard(g), turnstep.NamedSpan{Path: first.path, Span: toLeafSpan(first.span)})
}

// guardStopDetails delegates the finish details to the leaf
// (turnstep.GuardStopDetails).
func guardStopDetails(p turnProgress) string {
	return turnstep.GuardStopDetails(leafTurnProgress(p))
}

// The turn arbiter (R-ARB-1, docs/plans/2026-10-01-turn-arbiter.md): TurnFacts,
// Verdict and the pure decide function. This step does NOT move callers:
// drainPermitted/decideDrainTurn/CLIScope stay the running code (R-ARB-2
// translates them); readTurnFacts is the shadow's fact collector.
// (Moved here from arbiter_component.go by the drainwave #114 step; the
// arbiter's implementation lives in runtime/exec/drainctl.)

type (
	LaunchSite   = drainctl.LaunchSite
	SessionFacts = drainctl.SessionFacts
	DebtFacts    = drainctl.DebtFacts
	GateFacts    = drainctl.GateFacts
	AttemptFacts = drainctl.AttemptFacts
	TurnFacts    = drainctl.TurnFacts
	VerdictKind  = drainctl.VerdictKind
	Verdict      = drainctl.Verdict

	arbiterSnapshot = drainctl.ArbiterSnapshot
)

const (
	siteFact    = drainctl.SiteFact
	siteRelease = drainctl.SiteRelease
	siteTick    = drainctl.SiteTick
	siteCommit  = drainctl.SiteCommit
	siteCLI     = drainctl.SiteCLI
	siteChild   = drainctl.SiteChild
	siteAccount = drainctl.SiteAccount

	VRun   = drainctl.VRun
	VDefer = drainctl.VDefer
	VClose = drainctl.VClose
	VNone  = drainctl.VNone
)

// The arbiter's named constants: K closes a debt row by its own counted
// attempts, N bounds the idle reaction chain, D is either dormancy streak of
// the launch gate, CAP bounds bg-shell auto-resumes per human message and R
// paces the next launch after an unreacted attempt. Re-exported from their
// owning files so the values never diverge.
const (
	turnFailureSettleThreshold = drainctl.FailureSettleThreshold // K
	turnReactionChainLimit     = ReactionChainLimit              // N
	turnDormantStreak          = drainctl.DormantStreak          // D
	turnAutoResumeCap          = drainctl.AutoResumeCap          // CAP
)

const foreignWorkspaceReason = drainctl.ForeignWorkspaceReason

// turnRetryAfterFailure is R: the launch-gate pause after an unreacted
// attempt.
func turnRetryAfterFailure() time.Duration { return drainctl.RetryAfter() }

func decide(f TurnFacts) Verdict {
	return drainctl.Decide(f, drainctl.RetryAfter, drainctl.RefusalPause)
}

func decideAccount(f TurnFacts) Verdict {
	return drainctl.DecideAccount(f, drainctl.RetryAfter, drainctl.RefusalPause)
}

// The arbiter's mutable state (docs/plans/2026-10-01-turn-arbiter.md
// sec.2.3, R-ARB-2): the implementation lives entirely in
// runtime/exec/drainctl (turn_arbiter_state.go); the agent package's root
// arbiter type is now a direct alias of the child's owner, and call sites
// use the child's exported method names.
type arbiter = drainctl.Arbiter

var errAwaitSuperseded = errors.New("await_tasks was stopped or superseded; recheck current work before waiting again")

// readTurnFacts collects the ONE snapshot the arbiter decides on (design
// sec.2.1). Order is law (ASYNC-02/09 anchor): the DB half FIRST, then the
// in-process half -- a fact committed between the reads is already durable
// when the memory half is captured, so it is seen; the inverted order could
// lose it. No DB I/O happens under the arbiter's or the ledger's mutex: each
// is captured once and copied to a value. The bgArrival mutex is taken
// BEFORE the debt-rows read and spans the in-process half -- exactly the
// completion arrival's own span (insert + slot decision under the same
// gate) -- so the debt rows and the over-cap set are ONE consistent pair:
// a completing background shell is either fully visible to both or to
// neither. The read never writes the set; pruning happens only at a
// completion's arrival (pruneBGShellOverCap, under bgArrival). The rows are
// the ONE PendingInclusiveDebtRows read: the debt's existence, summary,
// kinds, over-cap matching and the chain guard's claims all come from it.
// An unreadable input is an error: the caller fails closed.
//
// runErrs is optional and carries the caller's knowledge of this session's
// run/turn leg, which the DB half below cannot see: when a leg was refused
// because the session belongs to another workspace (WS-1, #1142 step C), the
// ForeignWorkspace fact is stamped into the snapshot. Callers with no leg
// error in hand (every launch site, every existing test) pass none and get
// exactly the pre-#1142 snapshot.
// ForeignWorkspace fact is stamped into the snapshot. Callers with no leg
// error in hand (every launch site, every existing test) pass none and get
// exactly the pre-#1142 snapshot.
//
// The DB half is the batch node read (readTurnFactsBatch over the bound
// BatchCutoverFacts); the in-process half reads the rehomed coordinator
// runtime state (hint counter, external-driver mirror). The bgArrival mutex
// is taken BEFORE the debt-rows read and spans the in-process half -- the
// completion arrival's own span -- so the debt rows and the over-cap set are
// ONE consistent pair. The read never writes the set; pruning happens only
// at a completion's arrival (pruneBGShellOverCap, under bgArrival). An
// unreadable input is an error: the caller fails closed.
func (c *coordinator) readTurnFacts(ctx context.Context, sessionID string, site LaunchSite, runErrs ...error) (TurnFacts, error) {
	return newDrainComponent(c).readTurnFacts(ctx, sessionID, site, runErrs...)
}

func (w *drainComponent) readTurnFacts(ctx context.Context, sessionID string, site LaunchSite, runErrs ...error) (TurnFacts, error) {
	f := TurnFacts{Now: w.host.arbiter().Now(), Site: site, Snapshot: session.BatchDebtSnapshot{}}
	for _, err := range runErrs {
		if errors.Is(err, runq.ErrForeignWorkspace) {
			f.Session.ForeignWorkspace = true
		}
	}
	return w.host.readTurnFactsBatch(ctx, w.host.batchCutoverFacts(), sessionID, f)
}

// ---- moved from root drain_component.go (file removed; bodies and comments verbatim) ----
// The reaction chain guard (#1113): the implementation moved to
// reaction_component.go (the drainComponent host pattern); this file keeps
// the thin coordinator delegates.

func (c *coordinator) reactionChainCount(sessionID string) int {
	return newReactionComponent(c).ReactionChainCount(sessionID)
}

func (c *coordinator) chainGuardMarker(ctx context.Context, sessionID string) {
	newReactionComponent(c).ChainGuardMarker(ctx, sessionID)
}

func (c *coordinator) reactionChainHasClaim(sessionID, claim string) bool {
	return newReactionComponent(c).ReactionChainHasClaim(sessionID, claim)
}

// ReactionDebtSource implementations moved to reaction_component.go (the
// drainComponent host pattern); this file keeps the thin coordinator
// delegates.

func (c *coordinator) ClaimExternalDriver(ctx context.Context, sessionID string) error {
	return newReactionComponent(c).ClaimExternalDriver(ctx, sessionID)
}

func (c *coordinator) ReleaseExternalDriver(ctx context.Context, sessionID string) {
	newReactionComponent(c).ReleaseExternalDriver(ctx, sessionID)
}

func (c *coordinator) ReactionDebtExists(ctx context.Context, sessionID string) (bool, error) {
	return newReactionComponent(c).ReactionDebtExists(ctx, sessionID)
}

func (c *coordinator) WaitForHint(ctx context.Context, sessionID string, until time.Time) {
	newReactionComponent(c).WaitForHint(ctx, sessionID, until)
}

func (c *coordinator) RunMaintenanceSweep(ctx context.Context) {
	// The maintenance half gets its own small dependency: the same node-backed
	// store the adapter used to expose through ReactionPort, passed only at
	// this construction site (nil: not bound -- the sweep is then a no-op).
	rc := newReactionComponent(c)
	rc.Maintenance = routed.Retention(batchCutoverReactionStore(c), c.sessions)
	rc.RunMaintenanceSweep(ctx)
}

func (c *coordinator) CLIScope(ctx context.Context, sessionID string) (CLIScopeState, error) {
	return newReactionComponent(c).CLIScope(ctx, sessionID)
}

func (c *coordinator) runningWorkOpen(ctx context.Context, sessionID string) (bool, error) {
	return newReactionComponent(c).RunningWorkOpen(ctx, sessionID)
}

// ---- moved from root drain_component.go (file removed; bodies and comments verbatim; drainctl import added) ----
// The Drain session policy (doc sec.3.4's "session policy" table): may
// sessionID's category get a Drain TURN at all. Consulted by wakeSession
// BEFORE a Drain is submitted and again by the Drain's own turn-start commit
// (agent_drain_decision.go). Accounting of an attempt lives in
// drain_attempt.go.
// drainVerdictKind is the outcome of a launch decision -- the agent package
// alias of the drainctl-owned leaf enum; the values live in
// runtime/exec/drainctl/turn_arbiter.go.
type drainVerdictKind = drainctl.DrainVerdictKind

// The launch-verdict kinds (drainctl owns the constants).
const (
	drainAllow    = drainctl.DrainAllow
	drainDeferred = drainctl.DrainDeferred
	drainPaced    = drainctl.DrainPaced
	drainStuck    = drainctl.DrainStuck
)

// drainVerdict is the package-local name for the moved launch-decision record.
type drainVerdict = drainctl.DrainVerdict

// The launch decision (R-ARB-2): readTurnFacts + decide is THE decision;
// drainPolicy/drainPermitted are now thin adapters translating the arbiter's
// verdict into the drainVerdict the internal callers and tests read. The old
// policy/gate split is gone -- the gate rows (8-10 of the arbiter table) are
// part of the same verdict. The reaction-chain guard's CONDITION is rule 5
// (computed in readTurnFacts); this file executes its marker.

// arbiterVerdict reads the facts for one launch site and decides. The site
// encodes `spent`: only siteFact (a committed fact's own launch) spends a
// bg-shell auto-resume slot.
func (w *drainComponent) arbiterVerdict(ctx context.Context, sessionID string, site LaunchSite) (Verdict, TurnFacts, error) {
	facts, err := w.readTurnFacts(ctx, sessionID, site)
	if err != nil {
		return Verdict{}, facts, err
	}
	return decide(facts), facts, nil
}

// drainVerdictOf maps an arbiter verdict onto the drainctl-owned kinds
// callers still speak; the mapping itself is drainctl-owned.
func drainVerdictOf(v Verdict) drainVerdict {
	return drainctl.DrainVerdictOf(v)
}

// drainVerdictFromPort rebuilds the arbiter verdict from the port's decision
// fields and maps it with drainVerdictOf, exactly as the direct call did.
func drainVerdictFromPort(v agentcall.CoordinatorVerdict) drainVerdict {
	return drainVerdictOf(Verdict{Kind: drainctl.VerdictKind(v.Kind()), Reason: v.Reason(), RecheckAt: v.RecheckAt()})
}

// unreadable wraps a read error as a fail-closed deferred verdict (worth a
// tick), as the old policy's per-input handler did; drainctl-owned
// (drainctl.UnreadablePolicyInput), same log line and outcome.
func unreadablePolicyInput(what string, sessionID string, err error) drainVerdict {
	return drainctl.UnreadablePolicyInput(what, sessionID, err)
}

// siteForSpent maps the legacy `spent` flag onto the launch site: a fact's
// own launch spent its slot at admission; everything else is a re-check.
func siteForSpent(spent bool) LaunchSite {
	if spent {
		return siteFact
	}
	return siteRelease
}

// drainPolicy is the launch verdict (the arbiter's), with the
// reaction-chain guard's marker executed on a web-driven session's first
// deferred read. spent: see siteForSpent.
func (w *drainComponent) drainPolicy(ctx context.Context, sessionID string, spent bool) drainVerdict {
	v, facts, err := w.arbiterVerdict(ctx, sessionID, siteForSpent(spent))
	if err != nil {
		return unreadablePolicyInput("launch decision input", sessionID, err)
	}
	if v.Kind == VNone && v.Reason == "no debt" {
		// The old policy refused a session regardless of debt (a foreign
		// driver, a suspension, a released child refused even a debt-free
		// one); the LAUNCHERS keep their own debt checks (drainDecision,
		// CLIScope, decideDrainTurn), so rule 1 never launched anything for
		// a debt-free session. Re-ask the arbiter without rule 1's
		// short-circuit to keep that contract; a VRun answer on a debt-free
		// session is still "nothing to launch" (allow).
		facts.Debt.PendingIncl = true
		v = decide(facts)
		if v.Kind == VRun {
			return drainVerdict{Kind: drainAllow}
		}
	}
	dv := drainVerdictOf(v)
	if dv.Kind == drainAllow {
		// Every allowed launch breaks await_tasks' sleep (rule 4b defers
		// while it holds, so an allow means the sleep is over or was broken
		// by a non-completion row); the max_wait schedule is cancelled with
		// it. This is the one funnel every Drain launch passes through.
		w.host.clearSleepAll(sessionID)
	}
	if dv.Kind == drainDeferred && dv.Reason == reactionChainReason &&
		!facts.Session.ChainNoticed && !facts.Session.ExternallyDrivenSelf {
		w.host.chainGuardMarker(ctx, sessionID) // moved to the child reaction component (#114)
	}
	return dv
}

// drainPermitted is THE launch predicate: the one arbiter verdict, mapped.
// spent: see siteForSpent.
func (w *drainComponent) drainPermitted(ctx context.Context, sessionID string, spent bool) drainVerdict {
	return w.drainPolicy(ctx, sessionID, spent)
}

// drainDecision reads the pending-inclusive debt and, when there is some,
// the launch verdict. No debt means nothing to launch for. spent: see
// drainPolicy.
func (w *drainComponent) drainDecision(ctx context.Context, sessionID string, spent bool) (debt bool, v drainVerdict, err error) {
	// The debt fact comes from batch node reads.
	debt, err = w.host.batchCutoverFacts().SelectedDebtExists(ctx, sessionID)
	if err != nil || !debt {
		return false, drainVerdict{}, err
	}
	return true, w.drainPolicy(ctx, sessionID, spent), nil
}

// isDurableDelegationChild reports whether sessionID was EVER created as a
// delegation target (session.CreateTaskSession sets ParentSessionID at
// creation, durably, unlike the in-memory toolwrap.Registry which
// releaseDriverIfScopeClosed tears down the instant scope closes).
//
// B3/C6 follow-up fix (docs/reviews/2026-09-29-async-phase4-round1.md, item
// 8): ParentSessionID alone is ambiguous -- `sessions fork --child` (the
// review's "sessions fork --parent" is the same knob under its CLI-flag
// name) sets the identical field on a session that was never a delegation
// target at all, for a wholly unrelated purpose (core.ForkOptions.
// ParentID). A forked child was, before this fix, refused Drain turns by
// the SAME branch a real released delegation child hits.
//
// The real signal doesn't need a schema change: every delegation claims an
// async_jobs row with Owner=ParentSessionID and ChildSessionID=the exact
// child session's id, independent of whether the job is still running -- the
// row outlives the delegation ending, until retention purges it. The Kind is
// deliberately NOT matched: runSubAgent claims JobKindAgent, agentic_fetch
// claims JobKindFetch, and any future kind that names a child session is a
// delegation target just the same. A plain fork never claims any async job
// at all, so no row naming it as ChildSessionID ever exists. This reuses
// the pre-existing ListAsyncJobsForOwner (the same query `sessions jobs`/
// `sessions why` already use -- no new SQL) instead of the coarser
// ParentSessionID-only check.
//
// Retention keeps the row while the child still has a running row or
// unreacted debt (R2A-10), so the signal outlives the child's work; a
// finished delegation's child past that window is an ordinary session again.
// An unreadable answer is not "not a child": drainPolicy fails closed.
func (w *drainComponent) isDurableDelegationChild(ctx context.Context, sessionID string) (bool, error) {
	return newDrainCtlComponentFromHost(w.host).IsDurableDelegationChild(ctx, sessionID)
}

// sessionDebtIsBGShellOnly reports whether sessionID's ENTIRE current
// reaction debt (doc sec.3.4's predicate: wake=1/reacted=0/delivery<>'void',
// PENDING-INCLUSIVE -- same scope as ReactionDebtExists, deliberately NOT
// captureDebtSnapshot's delivery='done'-only scope, see below) consists of
// bg-shell-done notices (session.NoticeKindBGShellDone) and nothing else --
// no outstanding async-job debt, no other notice kind. Used by
// drainPolicy's B-dev6 fix (item 7) to re-apply the "Background
// shell: only with AutoResumeOnJobDone" policy-table row at release-recheck/
// 60s-pass time, which (unlike the direct hint-time call) has no ctx-carried
// signal of the debt's origin. false when there is no debt at all (nothing
// to gate) or on any job-id debt or mixed/non-bg-shell notice kind.
//
// W-DRAIN task A regression (found via the full internal/agent suite after
// narrowing captureDebtSnapshot to delivery='done' for C18/B-dev1): this
// used to read captureDebtSnapshot directly, which is CORRECT for settle-
// by-failure (only ever act on rows the failed/stuck turn actually saw) but
// WRONG here -- a release-recheck's own bg-shell notice is typically still
// delivery='pending' (not yet pulled by any turn) at the moment this policy
// check runs, so the done-only snapshot reported it as no debt at all,
// silently skipping the refusal gate and letting AutoResumeOnJobDone=off
// sessions get a Drain turn anyway. Reads the two tables directly instead,
// at the SAME pending-inclusive scope ReactionDebtExists uses.
func (w *drainComponent) sessionDebtIsBGShellOnly(ctx context.Context, sessionID string) (bgOnly bool, err error) {
	return newDrainCtlComponentFromHost(w.host).SessionDebtIsBGShellOnly(ctx, sessionID)
}

// ---- moved from root drain_component.go (file removed; bodies and comments verbatim) ----
// ---- Drain session policy delegates (from coordinator_retry_classify.go,
// lane agentretry): thin coordinator delegates over drainComponent; the
// implementations live in this file's component methods.
// The Drain session policy: the implementation moved to
// drain_policy_component.go (the drainComponent host pattern); this file
// keeps the thin coordinator delegates.

func (c *coordinator) arbiterVerdict(ctx context.Context, sessionID string, site LaunchSite) (Verdict, TurnFacts, error) {
	return newDrainComponent(c).arbiterVerdict(ctx, sessionID, site)
}

func (c *coordinator) drainPolicy(ctx context.Context, sessionID string, spent bool) drainVerdict {
	return newDrainComponent(c).drainPolicy(ctx, sessionID, spent)
}

func (c *coordinator) drainPermitted(ctx context.Context, sessionID string, spent bool) drainVerdict {
	return newDrainComponent(c).drainPermitted(ctx, sessionID, spent)
}

func (c *coordinator) drainDecision(ctx context.Context, sessionID string, spent bool) (debt bool, v drainVerdict, err error) {
	return newDrainComponent(c).drainDecision(ctx, sessionID, spent)
}

func (c *coordinator) isDurableDelegationChild(ctx context.Context, sessionID string) (bool, error) {
	return newDrainComponent(c).isDurableDelegationChild(ctx, sessionID)
}

func (c *coordinator) sessionDebtIsBGShellOnly(ctx context.Context, sessionID string) (bgOnly bool, err error) {
	return newDrainComponent(c).sessionDebtIsBGShellOnly(ctx, sessionID)
}

type pscChildReactionFacts struct {
	scope   func(context.Context, string) (CLIScopeState, error)
	outcome func(context.Context, string, batchdispatch.AsyncCompletion) (batchdispatch.AsyncCompletion, bool)
}

func projectChildScope(st CLIScopeState) state.ChildScope {
	return state.ChildScope{WorkOpen: st.WorkOpen, DrainOwed: st.Drain == DrainOwed, DrainPaced: st.Drain == DrainPaced}
}
func pscChildScopeOpen(st CLIScopeState) bool { return projectChildScope(st).Open() }
func (f pscChildReactionFacts) ChildReactionScopeOpen(ctx context.Context, childSessionID string) (bool, bool) {
	var facts state.ReactionFacts
	if scope := f.scope; scope != nil {
		facts.Scope = func(ctx context.Context, id string) (state.ChildScope, error) {
			st, err := scope(ctx, id)
			return projectChildScope(st), err
		}
	}
	return facts.ChildReactionScopeOpen(ctx, childSessionID)
}

func (f pscChildReactionFacts) ChildFinalOutcome(ctx context.Context, childSessionID string, initial batchdispatch.AsyncCompletion) (batchdispatch.AsyncCompletion, bool) {
	return (state.ReactionFacts{Outcome: f.outcome}).ChildFinalOutcome(ctx, childSessionID, initial)
}
