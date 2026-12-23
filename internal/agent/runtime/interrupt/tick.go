package interrupt

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/google/uuid"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst/diskport"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/mailbox"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// HandleTick performs one poll of the interrupt-inject queue. It
// returns fired=true when it consumed an interrupt row and issued a
// cancel+requeue (the caller then stops ticking). Extracted from the ticker
// goroutine so it can be unit-tested directly with a real core.Service and
// message.Service, without a live provider. It is a no-op returning
// (false, nil) when no interrupt row is pending.
//
// P0-2 fix (atomic): uses ConsumeInterruptInjectAndEnqueue to delete and
// enqueue in a single transaction, eliminating the data loss window where
// a separate delete-then-enqueue sequence could lose the row if enqueue failed.
// This approach requires building the call data BEFORE the atomic transaction.
// Every fallible step (messages.Get, buildCall, marshal) runs BEFORE the
// atomic consume — PeekInterruptInject does not delete, so a failure there
// simply leaves the row in place for the next tick to retry naturally; no
// explicit recreation is needed. Once ConsumeInterruptInjectAndEnqueue
// commits, the call is durably enqueued. A generation fence loss then
// atomically removes that exact candidate and restores the source row before
// the tick reports no delivery.
func HandleTick(tree Tree, durable Durable, ops TickOps, ctx context.Context, sessionID string) (bool, error) {
	return HandleTickObserved(tree, durable, ops, ctx, sessionID, nil, nil)
}

func HandleTickObserved(tree Tree, durable Durable, ops TickOps, ctx context.Context, sessionID string, observeDelivery func(string), beforeDelivery func() error) (bool, error) {
	// Ownership is published before the first generation starts. If a
	// reservation exists but its call snapshot is not visible yet, retry the
	// tick: consuming now could rebuild with operator credentials or disk.
	activeCall, activeToken, owned, published, tokenAvailable := activeCallStateForSession(tree.CurrentAgent(), sessionID)
	if owned && !published {
		return false, nil
	}

	// First, peek at the row to get the message reference (SELECT only, no delete)
	pi, err := ops.Sessions().PeekInterruptInject(ctx, sessionID)
	if err != nil {
		return false, err
	}
	if pi == nil {
		return false, nil
	}
	if beforeDelivery != nil {
		if err := beforeDelivery(); err != nil {
			return false, err
		}
	}

	// Load the message to build call data
	injMsg, getErr := ops.Messages().Get(ctx, sessionID, pi.MessageID)
	if getErr != nil {
		return false, fmt.Errorf("interrupt inject references missing message %q: %w", pi.MessageID, getErr)
	}

	// Non-durable dependencies cannot cross the durable queue boundary. If the
	// active owner carries credentials or a DiskProvider, hand the persisted
	// message directly to that owner's mailbox so the replacement retains the
	// exact in-process execution identity.
	if published && diskport.CallCarriesNonDurableDependency(activeCall) {
		fired, err := handleActiveNonDurableInterrupt(tree, durable, ops, ctx, pi, injMsg, activeCall, activeToken, tokenAvailable)
		if fired && observeDelivery != nil {
			observeDelivery(injMsg.ID)
		}
		return fired, err
	}

	var call agentcall.SessionAgentCall
	// idlePrep is the fence resolution of the idle branch (R12-H2b §2.4):
	// kept held across a successful enqueue (the row-keyed holder then
	// covers the binding), released on every failure path so a refused
	// tick never leaks the Continuation owner.
	var idleRelease func()
	if owned && published {
		// The ticker context belongs to the dispatcher that started the active
		// turn. It is not the policy context of that turn, and may already be
		// stale after the dispatcher has moved to another queued call. Copy the
		// published call so every policy and pinned value comes from that turn.
		// CallFromActive: the operator's message never inherits the active call's kind or notice flags.
		call = agentcall.CallFromActive(activeCall)
		call.Prompt = injMsg.FullText()
		call.Attachments = nil
	} else {
		// An idle session has no active policy snapshot. Resolve a fresh call
		// from the tick context, as the normal detached path does.
		// An independently owned scope is needed only while building the durable
		// record. No live tool registry crosses serialization, so it is released
		// on every exit after the scope is created.
		if ownedCtx, closeOwned, ownedScope := ops.OwnDeferredCallScope(ctx); ownedScope {
			ctx = ownedCtx
			defer closeOwned()
		}
		idleCall, release, prepErr := ops.PrepareIdleContinuation(ctx, sessionID, injMsg.FullText())
		if prepErr != nil {
			return false, prepErr
		}
		call = idleCall
		idleRelease = release
	}

	// Layer 1 (T9 shape, design doc §7.3): refuse outright, BEFORE the
	// atomic consume below, a call carrying a caller-supplied
	// DiskProvider. The row PeekInterruptInject found above is left
	// untouched (peek never deletes), so the operator has a record
	// instead of losing the message with no trace — consuming it here
	// would durably enqueue a row that a restart could only replay onto
	// the REAL disk.
	// R12-H2b §2.4: only a live provider WITHOUT an execution requirement
	// envelope is refused here — an envelope-carrying call is durably
	// queued below with a row-keyed Continuation owner pinning its
	// binding until the pump rebuild releases it in either outcome.
	if diskport.CallCarriesDiskProvider(call) && diskport.RequirementFromCall(call) == nil {
		if idleRelease != nil {
			idleRelease()
		}
		if call.CallOptions.DiskBindingID != "" {
			return false, fmt.Errorf("%w: provider-dependent session continuation cannot be durably queued", durable.DiskUnavailable())
		}
		return false, fmt.Errorf("%w (session=%s)", diskport.ErrDiskProviderNotDurable, sessionID)
	}
	// The capability is process-local like the provider above: the peeked
	// row is left untouched (peek never deletes) as the operator's record
	// instead of being consumed into a row a restart could only replay as
	// a non-batch session.
	if call.BatchQuestion != nil {
		if idleRelease != nil {
			idleRelease()
		}
		slog.Error("coordinator: refusing to durably enqueue a call carrying batch question capability",
			"session_id", call.SessionID, "logical_call_id", call.LogicalCallID)
		return false, fmt.Errorf("%w (session=%s)", batchinst.ErrBatchQuestionCapabilityNotDurable, call.SessionID)
	}

	// Reference the existing row; the agent must not re-create it.
	call.ExistingMessageID = pi.MessageID
	call.InjectID = pi.ID
	// Each durable handoff is an attempt, not the source inject's identity.
	// The source ID remains in InjectID so restoring and retrying the source
	// cannot let stale cleanup delete a later attempt's queue row.
	call.LogicalCallID = uuid.NewString()
	call.OnUserMessageCreated = nil

	// Mark as originating from the durable queue so InterruptAndReplace skips
	// mb.Replacement to avoid double-execution (P0-1 fix). The pump will execute
	// the durable row directly; we only cancel the in-flight generation here.
	call.FromDurableQueue = true

	// Generate idempotency key
	var idempotencyKey string
	if call.LogicalCallID != "" {
		idempotencyKey = fmt.Sprintf("%s-%s", call.SessionID, call.LogicalCallID)
	} else {
		idempotencyKey = fmt.Sprintf("%s-%s", call.SessionID, call.InjectID)
	}

	// R12-H2b §2.4: hold the row-keyed Continuation owner for the window
	// between this durable enqueue and the pump's rebuild (which releases
	// it in both outcomes). A lost binding means the row could never
	// succeed — refuse typed and leave the peeked row untouched.
	var holdRelease func()
	if req := diskport.RequirementFromCall(call); req != nil {
		rel, ok := durable.HoldDurableContinuationOwner(req.BindingID, idempotencyKey)
		if !ok {
			if idleRelease != nil {
				idleRelease()
			}
			return false, fmt.Errorf("%w: interrupt replacement's disk provider binding %s is already lost (session=%s)", durable.DiskUnavailable(), req.BindingID, sessionID)
		}
		holdRelease = rel
	}

	// Convert to SessionAgentCallData for serialization
	callData := agentcall.ToSessionAgentCallData(call)
	callDataJSON, marshalErr := json.Marshal(callData)
	if marshalErr != nil {
		if holdRelease != nil {
			holdRelease()
		}
		if idleRelease != nil {
			idleRelease()
		}
		return false, fmt.Errorf("failed to serialize call data for interrupt inject: %w", marshalErr)
	}

	// Now atomically consume (delete) and enqueue in one transaction, matching
	// the exact row peeked above so a concurrent deletion of that row (rather
	// than a stale re-select of "the oldest row") can never cause us to
	// consume a different row than the one callData was built from.
	enqueuedPi, enqueueErr := ops.Sessions().ConsumeInterruptInjectAndEnqueue(ctx, sessionID, pi.ID, idempotencyKey, callDataJSON)
	if enqueueErr != nil {
		// Transaction rolled back, so row still exists for retry; the
		// row-keyed holder dies with it (a later tick re-holds).
		if holdRelease != nil {
			holdRelease()
		}
		if idleRelease != nil {
			idleRelease()
		}
		return false, fmt.Errorf("failed to enqueue interrupt inject: %w", enqueueErr)
	}
	if enqueuedPi == nil {
		// Row vanished between peek and enqueue — handled gracefully
		// (the transaction rolled back, so no durable row exists):
		// release the holders exactly as the enqueue-error branch
		// above, or the binding pin and the prep token leak.
		if holdRelease != nil {
			holdRelease()
		}
		if idleRelease != nil {
			idleRelease()
		}
		return false, nil
	}

	// InterruptAndReplace atomically records call and cancels only the
	// in-flight generation (design §4). Since we've already enqueued durably,
	// we just need to cancel the in-flight generation if there is one.
	delivered := interruptAndReplaceSnapshot(tree.CurrentAgent(), sessionID, call, activeToken, tokenAvailable)
	if !delivered && owned && published {
		// The generation fence lost after the durable transaction committed.
		// Remove only this candidate and restore the exact source row; a newer
		// generation's queue entry is never selected by this reconciliation.
		// The durable row is removed again, so the row-keyed holder must
		// go with it (R12-H2b §2.4); a later tick re-holds a fresh one.
		if req := diskport.RequirementFromCall(call); req != nil {
			durable.ReleaseDurableContinuationOwner(req.BindingID, idempotencyKey)
		}
		// The durable row is gone too, so the idle prep token's owner
		// has nothing left to cover; leaving it held pins the binding
		// until the next tick's re-resolution.
		if idleRelease != nil {
			idleRelease()
		}
		if reconcileErr := ops.ReconcileInterruptInjectEnqueue(ctx, *enqueuedPi, idempotencyKey); reconcileErr != nil {
			return false, fmt.Errorf("failed to reconcile undelivered interrupt inject: %w", reconcileErr)
		}
		return false, nil
	}
	if !delivered {
		// No owner — session is idle, the durable enqueue already handles it
		slog.Debug("coordinator: interrupt tick enqueued durable call for idle session",
			"session_id", sessionID, "idempotency_key", idempotencyKey)
	}

	// Notify only after ownership delivery succeeds, or after an idle durable
	// enqueue has become the authoritative owner of the message.
	// The row-keyed holder now owns the wait window; the idle prep
	// token's random owner must not pin the binding past dispatch.
	if idleRelease != nil {
		idleRelease()
	}
	ops.Messages().Notify(injMsg)
	if observeDelivery != nil {
		observeDelivery(injMsg.ID)
	}
	return true, nil
}

type activeCallSnapshotter interface {
	ActiveCall(sessionID string) (agentcall.SessionAgentCall, bool)
}

type activeCallInspector interface {
	ActiveCallState(sessionID string) (agentcall.SessionAgentCall, bool, bool)
}

type activeCallTokenInspector interface {
	ActiveCallStateWithToken(sessionID string) (agentcall.SessionAgentCall, mailbox.ActiveCallToken, bool, bool)
}

type activeCallReplacer interface {
	InterruptAndReplaceIfCurrent(sessionID string, call agentcall.SessionAgentCall, token mailbox.ActiveCallToken) bool
}

func activeCallStateForSession(currentAgent agentcall.SessionAgent, sessionID string) (agentcall.SessionAgentCall, mailbox.ActiveCallToken, bool, bool, bool) {
	if inspector, ok := currentAgent.(activeCallTokenInspector); ok {
		call, token, owned, published := inspector.ActiveCallStateWithToken(sessionID)
		return call, token, owned, published, true
	}
	if inspector, ok := currentAgent.(activeCallInspector); ok {
		call, owned, published := inspector.ActiveCallState(sessionID)
		return call, mailbox.ActiveCallToken{}, owned, published, false
	}
	snapshotter, ok := currentAgent.(activeCallSnapshotter)
	if !ok {
		return agentcall.SessionAgentCall{}, mailbox.ActiveCallToken{}, false, true, false
	}
	call, published := snapshotter.ActiveCall(sessionID)
	return call, mailbox.ActiveCallToken{}, published, published, false
}

func interruptAndReplaceSnapshot(currentAgent agentcall.SessionAgent, sessionID string, call agentcall.SessionAgentCall, token mailbox.ActiveCallToken, tokenAvailable bool) bool {
	if tokenAvailable {
		replacer, ok := currentAgent.(activeCallReplacer)
		if !ok {
			return false
		}
		return replacer.InterruptAndReplaceIfCurrent(sessionID, call, token)
	}
	return currentAgent.InterruptAndReplace(sessionID, call)
}

func handleActiveNonDurableInterrupt(
	tree Tree,
	durable Durable,
	ops TickOps,
	ctx context.Context,
	pi *coresession.PendingInject,
	msg message.Message,
	active agentcall.SessionAgentCall,
	token mailbox.ActiveCallToken,
	tokenAvailable bool,
) (bool, error) {
	call := agentcall.CallFromActive(active)
	call.Prompt = msg.FullText()
	call.ExistingMessageID = pi.MessageID
	call.InjectID = ""
	call.FromDurableQueue = false
	call.LogicalCallID = uuid.New().String()

	// Consume the signal before handing off the in-process replacement. If the
	// owner disappeared in the narrow window, recreate it so the next normal
	// run remains the durable owner rather than silently losing the inject.
	if err := ops.Sessions().DeleteInterruptInject(ctx, pi.SessionID, pi.ID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return false, fmt.Errorf("failed to consume disk-provider interrupt for session %s: %w", call.SessionID, err)
	}
	if !interruptAndReplaceSnapshot(tree.CurrentAgent(), call.SessionID, call, token, tokenAvailable) {
		if err := ops.RestorePendingInjectRow(ctx, pi); err != nil {
			return false, fmt.Errorf("active non-durable run ended before interrupt delivery and recovery failed: %w", err)
		}
		return false, nil
	}
	ops.Messages().Notify(msg)
	return true, nil
}
