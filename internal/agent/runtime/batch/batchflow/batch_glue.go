package batchflow

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchadapter/subagents"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchcore"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchlife"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchmeta"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/drainctl"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
)

// batch_glue.go (batchflow port of internal/agent/batch_glue.go, task #227
// batchglue) holds the coordinator-binding glue component logic moved from
// the root package: the batchCutoverGlueHost port and the
// batchCutoverGlueComponent bodies. The *coordinator adapter implementing
// the port and the thin coordinator/entry-point wrappers stay in the root
// file internal/agent/batch_glue.go (lane SA2 of the 2026-11-15 agent
// split, design §3.2 step 3).

// BatchCutoverGlueHost is the coordinator state/delegation port the cutover
// glue component needs (half one of the moved batchCutoverGlueHost
// interface, split into two cohesive ports of <=12 members): the nil guard,
// driver-marker store, bg arrival mutex and the delegation identity answers.
type BatchCutoverGlueHost interface {
	Nil() bool
	DriverClaimer() BatchDriverClaimer
	BGArrival() *subagents.ContextMutex
	ForeignLiveDriver(ctx context.Context, sessionID string) (bool, error)
	Sessions() coresession.Service
	DurableChild(ctx context.Context, sessionID string) (bool, error)
	AutonomyConfigured() bool
	AutonomyEnabled() bool
}

// BatchCutoverGlueRuntimeHost is the coordinator arbiter/stop runtime port
// (half two of the moved batchCutoverGlueHost interface): the arbiter
// snapshot, driver hints, tree stop, cutover facts and rerun runtime.
type BatchCutoverGlueRuntimeHost interface {
	ArbSnapshot(sessionID string) drainctl.ArbiterSnapshot
	DriverHints() *batchlife.DriverHints
	StopTree(sessionID string)
	CutoverFacts() agentcall.BatchCutoverFacts
	RerunRuntime() (batchcore.RunnerHandle, string, *session.BatchStore)
}

// BatchCutoverGlueComponent is the moved batchCutoverGlueComponent.
type BatchCutoverGlueComponent struct {
	host        BatchCutoverGlueHost
	runtimeHost BatchCutoverGlueRuntimeHost
	gateSeam    factsGateSeam
}

// factsGateSeam is the moved readTurnFactsGateSeam hook call: the root
// adapter supplies the closure reading its package seam var.
type factsGateSeam = func()

// NewBatchCutoverGlueComponent builds the moved batchCutoverGlueComponent
// over its two cohesive host ports; gateSeam preserves the readTurnFacts
// test-only gate seam (was readTurnFactsGateSeam.Load() inside the moved
// body).
func NewBatchCutoverGlueComponent(host BatchCutoverGlueHost, runtimeHost BatchCutoverGlueRuntimeHost, gateSeam factsGateSeam) *BatchCutoverGlueComponent {
	return &BatchCutoverGlueComponent{host: host, runtimeHost: runtimeHost, gateSeam: gateSeam}
}

// DriverMarkerStore is the moved batchCutoverGlueComponent.driverMarkerStore:
// the durable driver-marker store the claim/release path consults: the
// injected HostStore. It returns a TRUE nil interface when no store is
// bound -- never a typed nil pointer -- so the caller's nil guard behaves
// like a concrete-pointer guard.
func (g *BatchCutoverGlueComponent) DriverMarkerStore() BatchDriverClaimer {
	if g.host.Nil() || g.host.DriverClaimer() == nil {
		return nil
	}
	return g.host.DriverClaimer()
}

// ReadTurnFactsBatch is the moved readTurnFactsBatch (readTurnFacts' only
// implementation): the same TurnFacts shape, with the DB half sourced from
// batch node reads and the in-process half (arbiter state, hint counter,
// external driver, gate) on the rehomed coordinator runtime state. Order is
// law: the debt rows first, then the memory half. A failed debt read is
// conservative: the input facts are echoed unchanged with the wrapped error,
// never a partial overwrite.
func (g *BatchCutoverGlueComponent) ReadTurnFactsBatch(ctx context.Context, facts agentcall.BatchCutoverFacts, sessionID string, f drainctl.TurnFacts) (drainctl.TurnFacts, error) {
	h := g.host
	// Gate order (ASYNC-02/09): the seam fires right
	// before the arrival gate and the rows read under bgArrival, so the debt
	// rows and the over-cap set are ONE consistent pair
	// (persistBGShellCompletion holds the same gate around insert + slot
	// decision).
	if g.gateSeam != nil {
		g.gateSeam()
	}
	if err := h.BGArrival().Lock(ctx); err != nil {
		return f, fmt.Errorf("turn facts: bg arrival: %w", err)
	}
	defer h.BGArrival().Unlock()
	rows, err := facts.PendingInclusiveDebt(ctx, sessionID)
	if err != nil {
		return f, fmt.Errorf("turn facts: batch debt rows: %w", err)
	}
	f.Debt.BGShellOnly = len(rows.Nodes) == 0 && len(rows.Notices) > 0
	for _, n := range rows.Notices {
		if n.Kind != session.NoticeKindBGShellDone {
			f.Debt.BGShellOnly = false
		}
	}
	f.Debt.BGShellNotices = len(rows.Notices)
	// CompletionOnly (#1270 rule 4b): notice rows count only as completions
	// for bg_shell_done and supervision kinds; batch node debt rows are
	// completion-class unconditionally (a finished node's selected notice
	// IS a completion), like job debt was on the ledger path.
	f.Debt.CompletionOnly = true
	for _, n := range rows.Notices {
		switch n.Kind {
		case session.NoticeKindBGShellDone, session.NoticeKindSupervision:
		default:
			f.Debt.CompletionOnly = false
		}
	}
	// Reaction-independent held questions: a child question whose answer was
	// never ACCEPTED stays non-completion debt even after the owner's
	// reaction flow marked the notice reacted, so rule 4b's armed sleep
	// cannot hold across a held child (the 45-minute hang). An unreadable
	// read is conservative: not completion-only.
	if src, ok := facts.(batchlife.BatchHeldQuestionSource); ok {
		if held, herr := src.ActionableHeldQuestions(ctx, sessionID); herr != nil || len(held) > 0 {
			f.Debt.CompletionOnly = false
		}
	}
	f.Debt.PendingIncl = len(rows.Nodes) > 0 || len(rows.Notices) > 0
	// The session driver marker is retained host infrastructure
	// (session_drivers, not batch rows).
	f.Session.ForeignDriverLive, err = h.ForeignLiveDriver(ctx, sessionID)
	if err != nil {
		return f, fmt.Errorf("turn facts: driver marker: %w", err)
	}
	// The child's parent is the composition key: the parent's live tree scan
	// answers "a live node names this child" (= running delegation).
	parent := ""
	if h.Sessions() != nil {
		if sess, gerr := h.Sessions().Get(ctx, sessionID); gerr == nil {
			parent = sess.ParentSessionID
		}
	}
	if parent != "" {
		f.Session.RunningDelegation, err = facts.LiveDelegationChildOf(ctx, parent, sessionID)
		if err != nil {
			return f, fmt.Errorf("turn facts: delegation state: %w", err)
		}
	}
	if !f.Session.ExternallyDrivenSelf {
		f.Session.DurableChild, err = h.DurableChild(ctx, sessionID)
		if err != nil {
			return f, fmt.Errorf("turn facts: delegation identity: %w", err)
		}
	}
	if h.AutonomyConfigured() {
		f.Session.AutonomyEnabled = h.AutonomyEnabled()
	}
	// ---- in-process half ----
	s := g.runtimeHost.ArbSnapshot(sessionID)
	owed := make(map[int64]struct{}, len(rows.Notices))
	for _, n := range rows.Notices {
		owed[n.ID] = struct{}{}
	}
	if s.AutoResumes >= drainctl.AutoResumeCap { // over-cap rows only count with every slot spent
		for id := range s.OverCap {
			if _, ok := owed[id]; ok {
				f.Debt.OverCapRows++
			}
		}
	}
	f.Session.AutoResumes = s.AutoResumes
	f.Session.Held = s.Held
	f.Session.Suspended = s.Suspended
	f.Session.SleepAll = s.SleepAll
	f.Session.ChainLinks = s.ChainLinks
	f.Session.ChainNoticed = s.ChainNoticed
	if len(s.ChainBatchRoots) > 0 {
		f.Session.ChainBatchRoots = make([]string, 0, len(s.ChainBatchRoots))
		for root := range s.ChainBatchRoots {
			f.Session.ChainBatchRoots = append(f.Session.ChainBatchRoots, root)
		}
	}
	if s.SleepAll {
		own, descendants, liveErr := facts.LiveWorkSummary(ctx, sessionID)
		if liveErr != nil {
			return f, fmt.Errorf("turn facts: batch live work: %w", liveErr)
		}
		// Own roots plus live delegation descendants count (#1270).
		f.Session.RunningOwnJobs = own + descendants
	}
	// Rule 5: the chain guard owns the debt by IDENTITY,
	// not by shape. Batch launches carry their launched root's tool_call_id
	// (the started tool response's own identity, recorded per leg by
	// recordChainEvidence into chainBatchRoots), and every node debt row is
	// keyed by its root id -- so the ON predicate is ownership: the chain
	// defers only when EVERY pending node debt row is a completion of a
	// root the chain itself launched, and no notice row intervenes. An
	// unrelated completion (a root the chain never launched) is NOT owned,
	// so it neither defers the chain nor gets deferred by it. Rule 5 defers
	// WITHOUT pacing: there is no "waits one pace" step anywhere on this
	// path -- the deferred launch is simply refused until the ownership
	// predicate changes.
	if f.Session.ChainLinks >= drainctl.ReactionChainLimit && len(rows.Nodes) > 0 && len(rows.Notices) == 0 {
		if len(f.Session.ChainBatchRoots) > 0 {
			ids := facts.DebtToolCallIDs(ctx, session.BatchDebtSnapshot{Owner: sessionID, Nodes: rows.Nodes})
			// No resolvable identity: fail closed (no defer) rather than
			// pretend ownership over rows we cannot name.
			owns := len(ids) > 0
			for _, id := range facts.DebtToolCallIDs(ctx, session.BatchDebtSnapshot{Owner: sessionID, Nodes: rows.Nodes}) {
				found := false
				for _, root := range f.Session.ChainBatchRoots {
					if root == id {
						found = true
						break
					}
				}
				if !found {
					owns = false
					break
				}
			}
			f.Session.ChainOwnsAllDebt = owns
		}
	}
	f.Gate = s.Gate
	f.Gate.HintNow = g.runtimeHost.DriverHints().HintSeqOf(sessionID)
	f.Session.ExternallyDrivenSelf = g.runtimeHost.DriverHints().IsExternalDriver(sessionID)
	return f, nil
}

// BatchRerunStopVoided is the moved batchCutoverGlueComponent body behind
// Coordinator.BatchRerunStopVoided: stop exactly the local live engine roots
// the committed reconciliation voided, and stop every voided delegation's
// child tree (the retained transitive-stop shape). The durable void marks
// were already written by BatchRerunReconcile in its truncation transaction;
// nothing here touches delivery state. Best effort and idempotent: the rows
// are already void-delivery, and the re-read below is the repeated-stop
// suppression -- after the first pass the stopped root settles terminal, so
// a second pass over the same Voided set is a no-op. A stop that misses
// (foreign host, engine gone, already retired) only means the executor's
// completion commits void instead of being stopped early.
func (g *BatchCutoverGlueComponent) BatchRerunStopVoided(ctx context.Context, sessionID string, voided []session.BatchRerunVoidedNode) {
	h := g.host
	rt := g.runtimeHost
	if h.Nil() || len(voided) == 0 {
		return
	}
	runner, host, store := rt.RerunRuntime()
	if runner == nil || host == "" {
		slog.Warn("coordinator.BatchRerunStopVoided: batch runtime not bound; voided incarnations retire by delivery fencing only",
			"session_id", sessionID, "voided", len(voided))
	}
	for i := range voided {
		v := voided[i]
		// Stop every voided delegation's child tree first, regardless of the
		// root's own state (the retained transitive-stop shape).
		if v.ChildSessionID != "" {
			rt.StopTree(v.ChildSessionID)
		}
		if !BatchRerunStopWorthy(v.State) {
			continue
		}
		if runner == nil {
			continue
		}
		if v.HostID != host {
			slog.Warn("coordinator.BatchRerunStopVoided: voided running incarnation lives on another host; its executor is not stopped, its completion commits void",
				"session_id", sessionID, "root_id", v.RootID, "tool_call_id", v.ToolCallID, "host_id", v.HostID)
			continue
		}
		// Exact-incarnation guard AND repeated-stop suppression: re-read the
		// row and stop only while THIS root is still live. The durable void
		// already took delivery out of the pullable world; once the executor
		// confirms the stop the root settles terminal, so a second pass over
		// the same Voided set never cancels again — and a provider-reused
		// tool_call_id on a NEW live root can never widen this stop onto the
		// new incarnation.
		if store != nil {
			snap, err := store.Read(ctx, sessionID, v.RootID)
			if err != nil {
				slog.Warn("coordinator.BatchRerunStopVoided: voided incarnation row unreadable; skipping the stop",
					"session_id", sessionID, "root_id", v.RootID, "err", err)
				continue
			}
			if !BatchRerunStopWorthy(snap.Root.State) {
				continue
			}
		}
		out := batchmeta.CancelCall(ctx, runner, jobbatch.ID(v.RootID))
		if out.Err != nil {
			slog.Warn("coordinator.BatchRerunStopVoided: stop request failed; the completion commits void",
				"session_id", sessionID, "root_id", v.RootID, "err", out.Err)
		}
	}
}

// HeldQuestionAwaitRefusal is the moved heldQuestionAwaitRefusal gate body:
// a non-empty route set (or an unreadable read) refuses the await before any
// sleep/timer is armed. A coordinator whose facts lack the
// batchlife.BatchHeldQuestionSource capability never gates.
func (g *BatchCutoverGlueComponent) HeldQuestionAwaitRefusal(ctx context.Context, owner string) error {
	if err := batchlife.RefuseDurableQuestionAction(ctx, g.runtimeHost.CutoverFacts(), owner, batchlife.DurableQuestionScopeOwner); err != nil {
		return fmt.Errorf("%w: %w; end your turn: the completion arrives as a notice", batchlife.ErrBatchAwaitHeldQuestion, err)
	}
	src, ok := g.runtimeHost.CutoverFacts().(batchlife.BatchHeldQuestionSource)
	if !ok {
		return nil
	}
	routes, err := src.ActionableHeldQuestions(ctx, owner)
	if err != nil {
		return batchlife.HeldQuestionAwaitError(routes)
	}
	if len(routes) == 0 {
		return nil
	}
	return batchlife.HeldQuestionAwaitError(routes)
}

// BatchHeldQuestionResumeRefusal is the moved batchHeldQuestionResumeRefusal
// body: it forbids a new Run while a held question exists. A read error does
// not prove the absence of a hold; legacy facts without the capability are
// left unchanged ("" refusal).
func (g *BatchCutoverGlueComponent) BatchHeldQuestionResumeRefusal(ctx context.Context, owner, child string) string {
	if err := batchlife.RefuseDurableQuestionAction(ctx, g.runtimeHost.CutoverFacts(), child, batchlife.DurableQuestionScopeChild); err != nil {
		return fmt.Sprintf("resume_session_id %q cannot be resumed: %v", child, err)
	}
	src, ok := g.runtimeHost.CutoverFacts().(batchlife.BatchHeldQuestionSource)
	if !ok {
		return ""
	}
	routes, err := src.ActionableHeldQuestions(ctx, owner)
	if err != nil {
		return fmt.Sprintf("resume_session_id %q cannot be resumed while held-question state is unavailable; inspect_agent or inject_agent must address the existing child, not create another delegation", child)
	}
	if len(routes) == 0 {
		return ""
	}
	var childRoutes []batchlife.BatchHeldQuestionRoute
	for _, route := range routes {
		if route.ChildSessionID == child {
			childRoutes = append(childRoutes, route)
		}
	}
	if len(childRoutes) == 0 {
		return ""
	}
	return fmt.Sprintf(
		"resume_session_id %q would queue a NEW run behind this child's HELD batch question; the held ask wakes only on inject_agent, so the queued run could not start. Answer the held question instead: %s",
		child, batchlife.HeldQuestionHintText(childRoutes))
}

// BatchHeldQuestionResumeHint is the moved batchHeldQuestionResumeHint body,
// the resume-error suffix for runSubAgent's refusal branches: "" when the
// capability is absent, the read fails, or no route exists.
func (g *BatchCutoverGlueComponent) BatchHeldQuestionResumeHint(ctx context.Context, owner string) string {
	src, ok := g.runtimeHost.CutoverFacts().(batchlife.BatchHeldQuestionSource)
	if !ok {
		return ""
	}
	routes, err := src.ActionableHeldQuestions(ctx, owner)
	if err != nil || len(routes) == 0 {
		return ""
	}
	return "\n" + batchlife.HeldQuestionHintText(routes)
}

// ActionableHeldQuestionRoutes is the moved batchActionableHeldQuestionRoutes
// helper over batchlife.ActionableHeldQuestionRoutes with the production
// marker/state deps. A nil writer fails closed with
// batchlife.ErrBatchFactsUnavailable and one placeholder route.
func ActionableHeldQuestionRoutes(ctx context.Context, writer *sql.DB, owner string) ([]batchlife.BatchHeldQuestionRoute, error) {
	return batchlife.ActionableHeldQuestionRoutes(ctx, writer, owner, batchlife.HeldQuestionRouteDeps{
		ParseMarker:      batchlife.ParseBatchQuestionMarker,
		MarkerChild:      batchlife.BatchQuestionMarkerChild,
		NodeStateLive:    batchlife.BatchNodeStateLive,
		FactsUnavailable: batchlife.ErrBatchFactsUnavailable,
	})
}

// BatchRerunStopWorthy reports whether a voided incarnation's executor can
// still be stopped: the live states. A terminal incarnation is already
// settled; a stop would only chase dead rows. (Moved from the root
// batch_glue.go as batchRerunStopWorthy.)
func BatchRerunStopWorthy(state string) bool {
	switch state {
	case "pending", "starting", "running", "cancelling":
		return true
	}
	return false
}
