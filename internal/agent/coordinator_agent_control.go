package agent

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst/diskport"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchlife"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/wakectl"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	sessionwake "github.com/PHPCraftdream/rush/internal/session/state/sessionwake"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/google/uuid"
)

// Coordinator-side implementation of tools.AgentControl — the
// inspect_agent/inject_agent/stop_agent tool family (task #1024, stage 3 of
// docs/plans/2026-09-24-agent-wakes-and-async-job-control.md; contract:
// docs/plans/2026-09-27-wake-tools-contract.md §4). Every method routes
// through agentFor (task #1054), so a delegated child's driver SessionAgent —
// not c.currentAgent — answers busy checks, injects and cancels.

var _ tools.AgentControl = (*coordinator)(nil)

// ErrBatchHeldInterruptRefused: with the exact capability installed,
// inject_agent(interrupt=true) on a child holding an actionable batch
// question is refused BEFORE the interrupt branch — the interrupt would
// discard the held ask instead of answering it.
var ErrBatchHeldInterruptRefused = errors.New("inject_agent interrupt is refused: this child holds an actionable batch question; answer it through the exact question address, never by interrupting")

// childActionableHeldRoutes is the route-set test shared with
// BatchHeldQuestionResumeRefusal (batchflow/batch_glue.go): the owner's
// ActionableHeldQuestions filtered to THIS child. A read error is fail-closed
// (unknown is never absence); facts without the capability return an empty
// set.
func (c *coordinator) childActionableHeldRoutes(ctx context.Context, owner, childSessionID string) ([]batchlife.BatchHeldQuestionRoute, error) {
	src, ok := coordinatorBatchCutoverFacts(c).(batchlife.BatchHeldQuestionSource)
	if !ok {
		return nil, nil
	}
	routes, err := src.ActionableHeldQuestions(ctx, owner)
	if err != nil {
		return nil, fmt.Errorf("held-question state is unavailable: %w", err)
	}
	var childRoutes []batchlife.BatchHeldQuestionRoute
	for _, route := range routes {
		if route.ChildSessionID == childSessionID {
			childRoutes = append(childRoutes, route)
		}
	}
	return childRoutes, nil
}

// InjectAgentExact implements tools.AgentBatchExactAnswerer (opt-in
// ExactModelAnswer): the address must match a live actionable route of this
// child, then AnswerBatchQuestionExact delivers. A stale address refuses
// (ErrBatchExactStaleAddress), a live-held question without a parked entry
// refuses (ErrBatchExactUnsupportedKind); never a legacy mailbox fallback.
func (c *coordinator) InjectAgentExact(ctx context.Context, callerSessionID, childSessionID string, addr tools.AgentExactAddress, text string) (string, error) {
	if coordinatorExactAnswerSinkFor(c) == nil { // no exact capability: node, token, sequence pin the current live question
		fact, err := c.AnswerBatchHeldQuestion(batchlife.ExpectHeldQuestion(ctx, addr.NodeID, addr.Token, addr.Sequence), callerSessionID, childSessionID, text)
		return batchlife.AddressedAnswerResult(fact, err)
	}
	routes, err := c.childActionableHeldRoutes(ctx, callerSessionID, childSessionID)
	if err != nil {
		return "", err
	}
	var hit *batchlife.BatchHeldQuestionRoute
	for i := range routes {
		if routes[i].NodeID == addr.NodeID && routes[i].Token == addr.Token && routes[i].Sequence == addr.Sequence {
			hit = &routes[i]
			break
		}
	}
	if hit == nil || hit.RootID != addr.RootID {
		return "", fmt.Errorf("%w: no live held question of child %q matches the exact address (root %q node %q token %d sequence %d)%s", batchlife.ErrBatchExactStaleAddress, childSessionID, addr.RootID, addr.NodeID, addr.Token, addr.Sequence, batchlife.ExactRefusalNext(batchlife.ExactOnly(coordinatorExactAnswerSinkFor(c))))
	}
	res, aerr := c.AnswerBatchQuestionExact(ctx, callerSessionID, ExactQuestionAddress{
		Kind:           ExactQuestionParked,
		Ref:            resume.QuestionRef{RootID: addr.RootID, NodeID: addr.NodeID, Token: addr.Token, Sequence: addr.Sequence},
		ChildSessionID: childSessionID, Depth: hit.Depth, RouteRevision: addr.RouteRevision,
	}, text)
	if aerr != nil {
		if errors.Is(aerr, batchlife.ErrBatchExactNotReady) {
			// The address matched a LIVE notice route but has no parked
			// registry entry: this question cannot be answered by the exact
			// route — typed refusal, never a silent legacy fallback.
			// A stored question may simply not be parked yet: its row comes first.
			return "", fmt.Errorf("%w: held question %s/%s (sequence %d) is live-held without a parked entry and cannot be answered by this route; if its step is still ending its turn, call inject_agent again%s", batchlife.ErrBatchExactUnsupportedKind, addr.RootID, addr.NodeID, addr.Sequence, batchlife.ExactRefusalNext(batchlife.ExactOnly(coordinatorExactAnswerSinkFor(c))))
		}
		return "", aerr
	}
	return fmt.Sprintf(
		"Answer accepted for the exact held question of batch node %s (token %d, sequence %d, depth %d); progress %d. The sub-agent continues in the SAME batch execution - no new generation.",
		res.Address.Ref.NodeID, res.Address.Ref.Token, res.Address.Ref.Sequence, res.Address.Depth, res.Progress,
	), nil
}

// controlChild is the shared ownership check (§4): the child must exist and
// be a direct child of the caller's session. Same wording as runSubAgent's
// resume_session_id check, with the action verb swapped in.
func (c *coordinator) controlChild(ctx context.Context, callerSessionID, childSessionID, verb string) error {
	child, err := c.sessions.Get(ctx, childSessionID)
	if err != nil {
		return fmt.Errorf("child_session_id %q not found: %s", childSessionID, err)
	}
	if child.ParentSessionID != callerSessionID {
		return fmt.Errorf(
			"child_session_id %q is not a child of this session; refusing to %s a session that does not belong to this agent call",
			childSessionID, verb,
		)
	}
	return nil
}

// childDelegationState reports childID's LIVE delegation state from the
// batch facts: "running" when the parent's live tree still names childID as
// its delegation child. ok is false when no live delegation exists — a
// child that was never delegated, or one whose delegation already delivered
// (invisible here by design; inspect_agent then falls back to the child's
// message history).
func (c *coordinator) childDelegationState(ctx context.Context, childID string) (state string, ok bool) {
	parent := c.childParentSession(childID)
	if parent == "" {
		return "", false
	}
	live, err := coordinatorBatchCutoverFacts(c).LiveDelegationChildOf(ctx, parent, childID)
	if err != nil || !live {
		return "", false
	}
	return "running", true
}

// childHasActiveWork reports whether childID has anything stop_agent could
// stop: a live turn (via its driver-aware busy check), live batch work it
// owns (its own task roots), or owned background shells. A failed live read
// is conservative (active).
func (c *coordinator) childHasActiveWork(childID string) bool {
	if c.agentFor(childID).IsSessionBusy(childID) {
		return true
	}
	own, desc, err := coordinatorBatchCutoverFacts(c).LiveWorkSummary(context.Background(), childID)
	if err != nil || own+desc > 0 {
		return true
	}
	return c.background != nil && (c.background.ActiveOwned(childID) > 0 || c.background.PendingCompletionsOwned(childID) > 0)
}

// childLastActivity reads the child's last FINISHED assistant message for
// inspect_agent's last_activity_* fields (the same List and the same
// finished-assistant scan refreshSubAgentCompletion uses) and reports
// whether it ends on a question-tool stop (§4.1's awaiting_answer signal).
// #1157: the literal "last message" of a paused child is its ask_question
// tool RESULT -- a tool message with no finish part -- which made a
// question-paused child read as idle; the question lives on the assistant
// message before it.
func (c *coordinator) childLastActivity(ctx context.Context, childID string) (msg *message.Message, awaiting bool) {
	msgs, err := c.messages.List(ctx, childID)
	if err != nil {
		return nil, false
	}
	for i := len(msgs) - 1; i >= 0; i-- {
		m := msgs[i]
		if m.Role != message.Assistant || !m.IsFinished() {
			continue
		}
		fp := m.FinishPart()
		awaiting = fp != nil && fp.Reason == message.FinishReasonError &&
			fp.Message == awaitingAnswerStoppedTitle
		return &m, awaiting
	}
	return nil, false
}

// InspectAgent implements tools.AgentControl (§4.1). Priority: a CONFIRMED
// held batch question (the fenced actionable route; carries the fenced
// held_question identity) beats everything; then running (driver-aware
// busy); then awaiting_answer (the exact
// question-stop finish literal); then a terminal registry state; then
// armed-but-not-running (idle); then a history-derived terminal for an
// already-delivered (gc'd) delegation; then idle for a never-run child.
func (c *coordinator) InspectAgent(ctx context.Context, callerSessionID, childSessionID string) (tools.AgentInspection, error) {
	if err := c.controlChild(ctx, callerSessionID, childSessionID, "inspect"); err != nil {
		return tools.AgentInspection{}, err
	}
	facts := coordinatorBatchCutoverFacts(c)
	durableHeld := false
	if err := batchlife.RefuseDurableQuestionAction(ctx, facts, childSessionID, batchlife.DurableQuestionScopeChild); err != nil {
		if !errors.Is(err, batchlife.ErrDurableQuestionOutstanding) {
			return tools.AgentInspection{}, err
		}
		durableHeld = true
	}
	insp := tools.AgentInspection{ChildSessionID: childSessionID}
	last, awaiting := c.childLastActivity(ctx, childSessionID)
	// A confirmed CURRENT held batch question outranks the generic busy
	// state: the batch ask parks the run INSIDE a tool call, so
	// IsSessionBusy alone masks the question as "running" and the parent
	// never learns it must answer. Only the fenced actionable route (live
	// incarnation, exact token) promotes the status; an ordinary executing
	// child stays "running"; an unreadable read falls through to the old
	// behaviour (never a fabricated awaiting_answer); answered/stale/
	// terminal/foreign-scope notices never change the status. A durable
	// waiting/answered-unconsumed row promotes the child even without a
	// current notice (unreadable durable state fails closed above).
	var heldRoute *batchlife.BatchHeldQuestionRoute
	if src, ok := facts.(batchlife.BatchHeldQuestionSource); ok {
		if routes, rerr := src.ActionableHeldQuestions(ctx, callerSessionID); rerr == nil {
			for i := range routes {
				if routes[i].ChildSessionID == childSessionID {
					heldRoute = &routes[i]
					break
				}
			}
		}
	}
	switch {
	case heldRoute != nil:
		insp.Status = "awaiting_answer"
		insp.HeldQuestion = &tools.AgentHeldQuestion{
			NodeID: heldRoute.NodeID, Token: heldRoute.Token,
			Depth: heldRoute.Depth, Sequence: heldRoute.Sequence,
		}
		if h := insp.HeldQuestion; heldRoute.RouteRevision > 0 || batchlife.ExactOnly(coordinatorExactAnswerSinkFor(c)) { // stored questions and the exact opt-in only
			h.RootID, h.RouteRevision, h.Question = heldRoute.RootID, heldRoute.RouteRevision, heldRoute.Question
		}
	case durableHeld:
		insp.Status = "awaiting_answer"
	case c.agentFor(childSessionID).IsSessionBusy(childSessionID):
		insp.Status = "running"
	case awaiting:
		insp.Status = "awaiting_answer"
	default:
		state, ok := c.childDelegationState(ctx, childSessionID)
		if ok {
			// §4.1: "running" means the child executes a turn (the busy case
			// above). A live delegation whose child is between turns is idle.
			if state == "running" {
				state = "idle"
			}
			insp.Status = state
		} else if last != nil {
			// Delivered (gc'd) delegation: derive the terminal state from
			// the last message's finish reason.
			insp.Status = finishedStatusFor(last)
		} else {
			insp.Status = "idle"
		}
	}
	if ag := c.agentFor(childSessionID); ag != nil {
		insp.QueuedMessages = len(ag.QueuedPromptsList(childSessionID))
	}
	if last != nil {
		insp.LastActivityAt = time.Unix(last.CreatedAt, 0).UTC().Format(time.RFC3339)
		insp.LastActivitySummary = tools.TruncateOutput(last.FullText())
	}
	return insp, nil
}

// ListDelegations implements tools.AgentControl: the no-argument
// inspect_agent listing. Live means the caller still owns the delegation in
// the batch facts (a live delegation node naming a child session); a
// delivered delegation is terminal in the facts by design and is not
// listed. Ordered oldest-first by start time.
func (c *coordinator) ListDelegations(ctx context.Context, callerSessionID string) ([]tools.AgentDelegationSummary, error) {
	nodes, err := coordinatorBatchCutoverFacts(c).LiveDelegationNodes(ctx, callerSessionID)
	if err != nil {
		return nil, err
	}
	type liveEntry struct {
		childID   string
		toolName  string
		startedAt time.Time
	}
	entries := make([]liveEntry, 0, len(nodes))
	for _, node := range nodes {
		if node.ChildSessionID == "" {
			continue
		}
		toolName := node.TaskKind
		if toolName == "" {
			toolName = "agent"
		}
		entries = append(entries, liveEntry{childID: node.ChildSessionID, toolName: toolName, startedAt: node.StartedAt})
	}
	// Oldest first, with the child id breaking ties: two delegations armed
	// inside the same clock tick read an equal startedAt (the process clock
	// is far coarser than the gap between two launches), and an unstable
	// sort would then list them in random map order.
	sort.Slice(entries, func(i, j int) bool {
		if !entries[i].startedAt.Equal(entries[j].startedAt) {
			return entries[i].startedAt.Before(entries[j].startedAt)
		}
		return entries[i].childID < entries[j].childID
	})
	summaries := make([]tools.AgentDelegationSummary, 0, len(entries))
	for _, e := range entries {
		insp, err := c.InspectAgent(ctx, callerSessionID, e.childID)
		if err != nil {
			return nil, err
		}
		summaries = append(summaries, tools.AgentDelegationSummary{
			ChildSessionID: e.childID,
			ToolName:       e.toolName,
			Status:         insp.Status,
			StartedAt:      e.startedAt.UTC().Format(time.RFC3339),
			AgeSeconds:     int(time.Since(e.startedAt).Seconds()),
			LastActivityAt: insp.LastActivityAt,
		})
	}
	return summaries, nil
}

// finishedStatusFor derives a terminal inspect status from a delivered
// delegation's last child message.
func finishedStatusFor(msg *message.Message) string {
	if fp := msg.FinishPart(); fp != nil {
		switch fp.Reason {
		case message.FinishReasonError:
			return "failed"
		case message.FinishReasonCanceled:
			return "cancelled"
		}
	}
	return "finished"
}

func (c *coordinator) DrainCredentialBoundary(ctx context.Context, sessionID string) bool {
	return c.drainCredentialBoundary(ctx, sessionID)
}

// be refused for lack of its tenant credentials. The in-process root marker is
// always consulted; the durable lineage walk (an extra session read per drain)
// runs only when a durable marker store is bound, so a coordinator without one
// keeps its previous behaviour exactly.
func (c *coordinator) drainCredentialBoundary(ctx context.Context, sessionID string) bool {
	if c.isCredentialedRoot(sessionID) {
		return true
	}
	if c.credentialReqs == nil {
		return false
	}
	return c.credentialedSessionOrAncestor(ctx, sessionID)
}

func (c *coordinator) credentialedSessionOrAncestor(ctx context.Context, sessionID string) bool {
	for sessionID != "" {
		if c.isCredentialedRoot(sessionID) {
			return true
		}
		if c.credentialReqs != nil {
			hasRequirement, err := c.credentialReqs.HasSessionCredentialRequirement(ctx, sessionID)
			if err != nil {
				return true // A durable lookup failure must not permit configured-provider fallback.
			}
			if hasRequirement {
				return true
			}
		}
		sess, err := c.sessions.Get(ctx, sessionID)
		if err != nil {
			return true
		}
		sessionID = sess.ParentSessionID
	}
	return false
}

// InjectAgent implements tools.AgentControl (§4.2).
func (c *coordinator) InjectAgent(ctx context.Context, callerSessionID, childSessionID, msg string, interrupt bool) (string, error) {
	if err := c.controlChild(ctx, callerSessionID, childSessionID, "inject"); err != nil {
		return "", err
	}
	if err := batchlife.RefuseDurableQuestionAction(ctx, coordinatorBatchCutoverFacts(c), childSessionID, batchlife.DurableQuestionScopeChild); err != nil {
		return "", fmt.Errorf("%w: %s", err, batchlife.StoredQuestionNext(coordinatorExactAnswerSinkFor(c) != nil))
	}
	exactInstalled := batchlife.ExactOnly(coordinatorExactAnswerSinkFor(c))
	if !interrupt && exactInstalled {
		// Exact opt-in ON: the legacy child-only answer is refused ONLY when
		// this child has an actionable held route set (same route-set test as
		// BatchHeldQuestionResumeRefusal); ordinary children keep the mailbox
		// bridge path byte-identically.
		routes, rerr := c.childActionableHeldRoutes(ctx, callerSessionID, childSessionID)
		if rerr != nil {
			return "", rerr
		}
		if len(routes) > 0 {
			return "", fmt.Errorf("%w: child %s holds %d actionable batch question(s); answer through inject_agent's exact question address (exact_root_id/exact_node_id/exact_token/exact_sequence/exact_route_revision), not the child-only message", errBatchExactIdentityRequired, childSessionID, len(routes))
		}
	} else if !interrupt {
		// Batch held-question bridge (D1): a committed, CURRENT-incarnation
		// held question of this child releases through the node's execution
		// (Runner.Inject) instead of the mailbox. A sink-less coordinator or
		// a "no held question" answer keeps the legacy path byte-identical.
		fact, batchErr := c.deliverBatchHeldAnswer(ctx, callerSessionID, childSessionID, msg)
		if batchErr == nil {
			return fmt.Sprintf(
				"Answer delivered to the held question of the existing batch node %s (token %d, depth %d); the sub-agent continues in the SAME batch execution - no new generation.",
				fact.NodeID, fact.Token, fact.Depth,
			), nil
		}
		if !errors.Is(batchErr, errBatchInjectBridgeMiss) {
			return "", batchErr
		}
	}
	if interrupt && exactInstalled {
		// Exact opt-in ON, BEFORE the interrupt branch: a child with an
		// actionable held route set (live AND durable) may never be
		// interrupted — the interrupt would discard the held ask. Same
		// route-set test as BatchHeldQuestionResumeRefusal.
		routes, rerr := c.childActionableHeldRoutes(ctx, callerSessionID, childSessionID)
		if rerr != nil {
			return "", rerr
		}
		if len(routes) > 0 {
			return "", fmt.Errorf("%w: child %s (question node %s, sequence %d)", ErrBatchHeldInterruptRefused, childSessionID, routes[0].NodeID, routes[0].Sequence)
		}
	}
	if !interrupt {
		busy := c.agentFor(childSessionID).IsSessionBusy(childSessionID)
		if _, err := c.InjectMessage(ctx, childSessionID, msg); err != nil {
			return "", err
		}
		if busy {
			return "Message delivered into the sub-agent's running turn; it merges at the next step boundary.", nil
		}
		return fmt.Sprintf(
			"Message saved to the sub-agent's session; it is idle, so nothing runs until you call agent with resume_session_id=%q.",
			childSessionID,
		), nil
	}
	ctx, ownedScope := ownDeferredCallScope(ctx)
	scopeTransferred := false
	if ownedScope != nil {
		defer func() {
			if !scopeTransferred {
				ownedScope.Close()
			}
		}()
	}
	driver, hasDriver := c.subAgentDrivers.Get(childSessionID)
	credentialed := c.credentialedSessionOrAncestor(ctx, childSessionID) || hasDriver && driver.Call.Credentials != nil
	if credentialed {
		if !hasDriver || driver.Call.Credentials == nil {
			return "", fmt.Errorf("%w: child session %s has no driver credential binding", diskport.ErrCredentialBindingUnavailable, childSessionID)
		}
		// Credentialed child work may only be replaced from its registered
		// driver's frozen call template. Resolving against coordinator config
		// here could silently switch the tenant to the operator's provider.
		if driver.Call.SmartModel == nil || driver.Call.SmartModel.Model == nil {
			return "", fmt.Errorf("%w: child session %s has no usable driver template", diskport.ErrCredentialBindingUnavailable, childSessionID)
		}
		if err := driver.Call.Credentials.Validate(); err != nil {
			return "", fmt.Errorf("%w: child session %s has unusable driver credentials: %v", diskport.ErrCredentialBindingUnavailable, childSessionID, err)
		}
		call := driver.CallFor(msg)
		call.SessionID = childSessionID
		call.LogicalCallID = uuid.NewString()
		callOptions := call.CallOptions
		if callOptions == nil {
			callOptions = callOptionsFrom(ctx)
		}
		if callOptions != nil {
			if ownedScope != nil {
				ownedScope.Close()
			}
			ownedOptions := *callOptions
			ownedOptions.BuildScope = newBuildResourceScope()
			call.CallOptions = &ownedOptions
			ownedScope = ownedOptions.BuildScope
		}
		if ownedScope != nil {
			call.OnQueueResolved = func(_ *fantasy.AgentResult, _ error) { ownedScope.Close() }
		}
		if c.agentFor(childSessionID).InterruptAndReplace(childSessionID, call) {
			scopeTransferred = true
			return "Interrupted the sub-agent's current turn; it will process this message next.", nil
		}
		if ownedScope != nil {
			ownedScope.Close()
			scopeTransferred = true
		}
		if _, err := c.InjectMessage(ctx, childSessionID, msg); err != nil {
			return "", err
		}
		return "child session was idle, nothing to interrupt — message queued instead; call agent with resume_session_id to resume it", nil
	}
	pinned, err := c.resolveSessionModels(ctx, childSessionID)
	if err != nil {
		return "", fmt.Errorf("failed to resolve session models for inject: %w", err)
	}
	call, err := c.buildCall(ctx, childSessionID, msg, pinned, nil)
	if err != nil {
		return "", err
	}
	if ownedScope != nil {
		call.OnQueueResolved = func(_ *fantasy.AgentResult, _ error) { ownedScope.Close() }
	}
	if c.agentFor(childSessionID).InterruptAndReplace(childSessionID, call) {
		scopeTransferred = true
		return "Interrupted the sub-agent's current turn; it will process this message next.", nil
	}
	// Idle fallback does not accept this built call; release its privately
	// resolved scope before preserving the historical InjectMessage behavior.
	if ownedScope != nil {
		ownedScope.Close()
		scopeTransferred = true
	}
	// Idle: nothing to interrupt — fall back to the queue behavior and say so.
	if _, err := c.InjectMessage(ctx, childSessionID, msg); err != nil {
		return "", err
	}
	return "child session was idle, nothing to interrupt — message queued instead; call agent with resume_session_id to resume it", nil
}

// StopAgent implements tools.AgentControl (§4.3): batch Stop via Cancel
// (stopTree: the child's live work, its own roots, wake zeroing and
// auto-resume suspension) plus the driver-aware Cancel for the child's live
// generation. Idempotent: a second call finds nothing left to stop.
func (c *coordinator) StopAgent(ctx context.Context, callerSessionID, childSessionID string) (string, error) {
	if err := c.controlChild(ctx, callerSessionID, childSessionID, "stop"); err != nil {
		return "", err
	}
	if !c.childHasActiveWork(childSessionID) {
		return "", fmt.Errorf("child_session_id %q has no active turn or pending delegation to stop", childSessionID)
	}
	c.Cancel(childSessionID)
	return fmt.Sprintf(
		"Sub-agent session %s stopped. Its history is preserved; resume with agent(resume_session_id=%q, prompt=\"...\") if needed.",
		childSessionID, childSessionID,
	), nil
}

// inject_agent bridge over the batch runtime's held questions (design D1:
// inject_agent is a direct control that must stay available to release a
// held execution — docs/plans/2026-10-12-job-batches-rush-integration.md).
// Production publishes a held child question with the marker header
// "[batch-question node=X token=N sequence=S depth=D child=C]"
// (batch_install_question.go) and the notice text tells the model to answer
// with inject_agent — but nothing wired Runner.Inject, so the answer could
// never release the child's held Ask and the child stayed parked until
// Stop/timeout. This file adds that bridge: a narrow sink installed at App
// install time (flag ON only), registered per coordinator, and consumed by
// the non-interrupt branch of InjectAgent. Flag OFF or a runnerless install
// never installs a sink, so InjectAgent keeps its legacy behaviour
// byte-identically.
//
// Pool discipline: the batch writer pool has exactly ONE connection
// (internal/db/connect.go SetMaxOpenConns(1)), so this file NEVER issues a
// second query on the pool while a rows/stmt/tx is open, and NEVER holds
// one across Runner.Inject — the notice rows are collected and closed
// first, then the per-candidate fence queries run (the LiveHeldQuestions
// shape).

// BatchHeldQuestionFact is the fenced identity of the held question an
// answer was delivered to (RE part B task #412: the type MOVED to
// batchlife/held_question.go; this alias keeps every root caller
// source-compatible).
type BatchHeldQuestionFact = batchlife.BatchHeldQuestionFact

var (
	// ErrBatchHeldAnswerNone: no committed held question names this child
	// session for this owner. The coordinator treats it as a bridge MISS and
	// takes the legacy InjectMessage path unchanged. (RE part B: the
	// sentinel moved to batchlife; identity preserved by alias.)
	ErrBatchHeldAnswerNone = batchlife.ErrBatchHeldAnswerNone
	// errBatchInjectBridgeMiss is the internal sentinel InjectAgent uses to
	// fall back to the legacy path; never returned to callers.
	errBatchInjectBridgeMiss = errors.New("batch inject bridge: miss")
	// errBatchExactIdentityRequired: the exact capability is installed on
	// this binding, so the LEGACY child-only delivery is refused with an
	// explicit identity requirement — never the bridge-miss sentinel (which
	// would silently fall back to the mailbox and could answer the wrong
	// question of a multi-question child).
	errBatchExactIdentityRequired = errors.New("batch inject bridge: exact profile installed; legacy delivery requires the exact question address (identity required)")
	// ErrBatchExactAnswerUnavailable: no exact capability is installed on
	// this coordinator's per-install binding — fail closed (internal API;
	// production stays unwired).
	ErrBatchExactAnswerUnavailable = errors.New("batch exact answer: exact capability is not installed on this coordinator binding")
)

// BatchHeldAnswerSink routes one inject_agent answer into the CURRENT
// incarnation's held question of the child's batch node. (RE part B: the
// implementation — SQL notice scan, wire construction, close — MOVED to
// batchlife/held_question.go; the interface alias keeps the App install and
// every root caller source-compatible.)
type BatchHeldAnswerSink = batchlife.BatchHeldAnswerSink

// batchInjectRunner is the sink's runner seam (moved to batchlife; alias).
type batchInjectRunner = batchlife.BatchInjectRunner

// NewBatchHeldAnswerSink builds the production sink over the batch writer
// pool and the installed Runner (body moved to batchlife). Nil arguments
// fail closed: the App then installs no sink and inject_agent keeps its
// legacy behaviour.
func NewBatchHeldAnswerSink(writer *sql.DB, runner batchInjectRunner) (BatchHeldAnswerSink, error) {
	return batchlife.NewBatchHeldAnswerSink(writer, runner)
}

// ---- Exact parked-question answer (RE part B, task #412): the internal
// coordinator API. No public surface, no production path (the App never
// installs the exact capability in RE), no schema/model change.

// Exact API type aliases (the API types live beside the exact sink in
// batchlife/held_question.go).
type (
	ExactQuestionKind    = batchlife.ExactQuestionKind
	ExactQuestionAddress = batchlife.ExactQuestionAddress
	ExactAnswerProgress  = batchlife.ExactAnswerProgress
	ExactAnswerResult    = batchlife.ExactAnswerResult
)

const (
	ExactQuestionParked   = batchlife.ExactQuestionParked
	ExactQuestionLiveHeld = batchlife.ExactQuestionLiveHeld

	ExactAnswerPending  = batchlife.ExactAnswerPending
	ExactAnswerConsumed = batchlife.ExactAnswerConsumed
	ExactAnswerAborted  = batchlife.ExactAnswerAborted
)

// coordinatorExactAnswerSinkFor returns the OPTIONAL exact capability on
// the coordinator's existing per-install binding (the same sync.Map entry
// as the legacy sink): the installed sink value must additionally implement
// batchlife.BatchExactQuestionAnswerer. Absent capability → nil (the
// coordinator fails closed).
func coordinatorExactAnswerSinkFor(c *coordinator) batchlife.BatchExactQuestionAnswerer {
	if c == nil {
		return nil
	}
	if v, ok := coordinatorHeldAnswerSinks.Load(c); ok {
		if exact, ok := v.(batchlife.BatchExactQuestionAnswerer); ok {
			return exact
		}
	}
	return nil
}

// AnswerBatchQuestionExact answers ONE parked question addressed by its
// FULL address (root, node, publishing token, positive sequence, child,
// depth, route revision). The capability is installed only under a
// park-resume profile (`rush serve`, durable batches).
//
// Owner is the trusted call context, never part of the address. Only Parked
// is supported: LiveHeld/unknown → typed unsupported, no change (no notice
// retired, nothing injected). Absent capability fails closed. Fresh accept
// order (in batchlife.ExactAnswerSink.AnswerExact): validate address+text →
// non-mutating registry probe → store accept with HOST time → drive. An
// authenticated same-actor same-bytes replay returns the ORIGINAL receipt
// with Replayed=true and repairs a pending drive; a post-commit drive
// failure returns the nonempty receipt with pending progress, never
// "answer rejected".
func (c *coordinator) AnswerBatchQuestionExact(ctx context.Context, owner string, addr ExactQuestionAddress, text string) (ExactAnswerResult, error) {
	// Kind FIRST: LiveHeld and unknown kinds are typed-unsupported with NO
	// change — before any owner-child authorization and before the optional
	// capability lookup, so a missing/unknown child or an unwired binding
	// still gets the same typed error and nothing else happens.
	switch addr.Kind {
	case ExactQuestionParked:
	default:
		return ExactAnswerResult{}, batchlife.ErrBatchExactUnsupportedKind
	}
	if err := c.controlChild(ctx, owner, addr.ChildSessionID, "answer"); err != nil {
		return ExactAnswerResult{}, err
	}
	exact := coordinatorExactAnswerSinkFor(c)
	if exact == nil {
		return ExactAnswerResult{}, ErrBatchExactAnswerUnavailable
	}
	return exact.AnswerExact(ctx, owner, addr, text)
}

// BatchHeldAnswerer is implemented by coordinators that can answer a held
// batch question strictly: unlike inject_agent it never falls back to the
// mailbox, so a stale or absent question is an error the caller can report.
type BatchHeldAnswerer interface {
	AnswerBatchHeldQuestion(ctx context.Context, owner, childSessionID, text string) (BatchHeldQuestionFact, error)
}

// AnswerBatchHeldQuestion delivers text to the CURRENT incarnation's held
// question of owner's direct child. ErrBatchHeldAnswerNone means no committed
// question names the child; the stale/stopped sentinels of the execution pass
// through unchanged.
func (c *coordinator) AnswerBatchHeldQuestion(ctx context.Context, owner, childSessionID, text string) (BatchHeldQuestionFact, error) {
	if err := c.controlChild(ctx, owner, childSessionID, "answer"); err != nil {
		return BatchHeldQuestionFact{}, err
	}
	if err := batchlife.RefuseDurableQuestionAction(ctx, coordinatorBatchCutoverFacts(c), childSessionID, batchlife.DurableQuestionScopeChild); err != nil {
		return BatchHeldQuestionFact{}, err
	}
	fact, err := c.deliverBatchHeldAnswer(ctx, owner, childSessionID, text)
	if errors.Is(err, errBatchInjectBridgeMiss) {
		return BatchHeldQuestionFact{}, ErrBatchHeldAnswerNone
	}
	return fact, err
}

// deliverBatchHeldAnswer routes one non-interrupt inject_agent message
// through the installed sink. A sink-less coordinator (flag OFF, install
// absent, or shutdown cleared) or a "no held question" answer returns
// errBatchInjectBridgeMiss so InjectAgent falls back to the legacy path
// byte-identically; any other error — including a sink closed mid-flight —
// is deterministic and propagates.
func (c *coordinator) deliverBatchHeldAnswer(ctx context.Context, callerSessionID, childSessionID, msg string) (BatchHeldQuestionFact, error) {
	// RE part B fail-closed guard: when answers are exact-only, the
	// legacy child-only delivery could answer the WRONG question (latest
	// notice of the child, not the caller's intended Q). It is refused with
	// an explicit identity requirement — never the bridge-miss sentinel, so
	// there is no mailbox fallback either. Without the exact capability this
	// line never fires and the legacy path stays byte-identical.
	if batchlife.ExactOnly(coordinatorExactAnswerSinkFor(c)) {
		return BatchHeldQuestionFact{}, errBatchExactIdentityRequired
	}
	sink := coordinatorHeldAnswerSinkFor(c)
	if sink == nil {
		return BatchHeldQuestionFact{}, errBatchInjectBridgeMiss
	}
	fact, err := sink.DeliverHeldAnswer(ctx, callerSessionID, childSessionID, msg)
	if err != nil {
		if errors.Is(err, ErrBatchHeldAnswerNone) {
			return BatchHeldQuestionFact{}, errBatchInjectBridgeMiss
		}
		return BatchHeldQuestionFact{}, err
	}
	return fact, nil
}

// The wake cluster (wakeSession / drain build errors / the wake-schedule
// lifetime filters) lives in runtime/wakectl as wakeComponent over the
// WakeHost port; this file keeps the thin coordinator delegates and the
// concrete port adapter.

func (c *coordinator) wakeSession(ctx context.Context, sessionID string, fact bool) error {
	return wakectl.NewWakeComponent(coordinatorWakeHost{coordinator: c}).WakeSession(ctx, sessionID, fact)
}

// StartWakeWorker starts c's durable wake worker over store. awaitDriver is for
// a process whose own loop claims a session (`rush run`): a wake launched
// before the claim would own the session, and the user's prompt would queue
// behind it and die with the process.
func StartWakeWorker(c Coordinator, store *sessionwake.WakeScheduleStore, awaitDriver bool) {
	if co, ok := c.(*coordinator); ok && awaitDriver {
		co.driverHints.AwaitDriver()
	}
	if ctrl, ok := c.(WakeScheduleController); ok && store != nil {
		ctrl.SetWakeScheduleStore(store)
	}
}

// wakeHasDriver reports that a wake of sessionID must launch nothing here. A
// held wake goes to the recheck set; its notice is already durable.
func (c *coordinator) wakeHasDriver(sessionID string) bool {
	if c.driverHints.AwaitingDriver() {
		c.addToRecheckSet(sessionID)
		return true
	}
	return c.driverHints.IsExternalDriver(sessionID)
}

func (c *coordinator) handleDrainBuildError(sessionID string, buildErr error) error {
	return wakectl.NewWakeComponent(coordinatorWakeHost{coordinator: c}).HandleDrainBuildError(sessionID, buildErr)
}

func (c *coordinator) openOnceWakeSchedules(ctx context.Context, sessionID string) ([]db.WakeSchedule, error) {
	return wakectl.NewWakeComponent(coordinatorWakeHost{coordinator: c}).OpenOnceWakeSchedules(ctx, sessionID)
}

func (c *coordinator) HasOpenOnceWakeSchedule(ctx context.Context, sessionID string) (bool, error) {
	return wakectl.NewWakeComponent(coordinatorWakeHost{coordinator: c}).HasOpenOnceWakeSchedule(ctx, sessionID)
}

func (c *coordinator) CancelLoopWakeSchedules(ctx context.Context, sessionID string) (int, error) {
	return wakectl.NewWakeComponent(coordinatorWakeHost{coordinator: c}).CancelLoopWakeSchedules(ctx, sessionID)
}

// LoopWakeCanceler is the optional interface the CLI loop asserts its
// ReactionDebtSource to (not part of ReactionDebtSource itself: every test
// fake would have to grow the method for nothing).
type LoopWakeCanceler interface {
	// CancelLoopWakeSchedules cancels every ACTIVE loop schedule owned by
	// sessionID and returns how many rows it moved to cancelled.
	CancelLoopWakeSchedules(ctx context.Context, sessionID string) (int, error)
}

// coordinatorWakeHost is the root-side port adapter: the coordinator surface
// the wakectl wakeComponent needs, unexported because only this package
// implements the port.
type coordinatorWakeHost struct {
	coordinator *coordinator
}

func (h coordinatorWakeHost) OwnerDataDir(sessionID string) (string, bool) {
	owner, ok := h.coordinator.agentFor(sessionID).(*sessionAgent)
	if !ok {
		return "", false
	}
	return owner.dataDir, true
}

func (h coordinatorWakeHost) AddToRecheckSet(sessionID string) {
	h.coordinator.addToRecheckSet(sessionID)
}

func (h coordinatorWakeHost) LaunchPorts() wakectl.LaunchPorts {
	return h.coordinator.wakeLaunchPorts()
}

func (h coordinatorWakeHost) BuildErrorPorts() wakectl.BuildErrorPorts {
	return h.coordinator.wakeBuildErrorPorts()
}

func (h coordinatorWakeHost) WakeWorker() *wakectl.Scheduler {
	return h.coordinator.wakeWorker()
}

// AutoTurnHolder is the OPTIONAL Coordinator surface a rerun uses to keep
// automatic (Drain) turns off a session while it cancels the live turn,
// truncates history and hands the reservation to the replacement turn: a
// cancelled turn's release would otherwise start a paid Drain that races the
// rerun (it fails "still stopping", or its reaction is truncated and re-pended
// and paid twice). Type-asserted by the caller like ParkedSubAgentWorkReporter
// so the many Coordinator fakes stay untouched.
type AutoTurnHolder interface {
	// HoldAutomaticTurns refuses automatic turns for sessionID until the
	// returned func is called (idempotent). Holds nest: automatic turns resume
	// when the last hold is released. While held the launch predicate answers
	// drainPaced with no clock (a temporary hold, never "deferred": a delegated
	// child's parent keeps the delegation open), so a skipped wake is retried by
	// the re-check tick and the release retry after the hold ends.
	HoldAutomaticTurns(sessionID string) (release func())
}

// HoldAutomaticTurns implements AutoTurnHolder.
func (c *coordinator) HoldAutomaticTurns(sessionID string) (release func()) {
	return c.arb.Hold(sessionID)
}

// automaticTurnsHeld reports whether a rerun currently holds sessionID's
// automatic turns.
func (c *coordinator) automaticTurnsHeld(sessionID string) bool {
	return c.arb.Held(sessionID)
}

// InjectMessage — see Coordinator interface.
func (c *coordinator) InjectMessage(ctx context.Context, sessionID, prompt string, attachments ...message.Attachment) (message.Message, error) {
	if err := c.readyWg.Wait(); err != nil {
		return message.Message{}, err
	}

	// Resolve the session's model configuration before building the call.
	pinned, err := c.resolveSessionModels(ctx, sessionID)
	if err != nil {
		return message.Message{}, fmt.Errorf("failed to resolve session models for inject: %w", err)
	}

	call, err := c.buildCall(ctx, sessionID, prompt, pinned, attachments)
	if err != nil {
		return message.Message{}, err
	}
	// Task #1054: see Cancel's identical reasoning above -- a delegated
	// child session's injectIfBusy merge must land on the mailbox its own
	// driver actually owns.
	return c.agentFor(sessionID).InjectMessage(ctx, call)
}
