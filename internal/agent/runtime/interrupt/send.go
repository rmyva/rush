package interrupt

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchcore/finalize"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst/diskport"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// InterruptAndSend queues a user message and cancels the running turn.
// agent.Run()'s cancel-handling branch drains the queue and the queued
// message becomes the next Run() — with all assistant content produced so
// far preserved in the DB (the cancel path writes a FinishReasonCanceled
// to the in-flight assistant message before unwinding).
func InterruptAndSend(tree Tree, durable Durable, ops SendOps, ctx context.Context, sessionID, prompt string, smart, fast *agentcall.ModelOverride, attachments ...message.Attachment) error {
	if err := ops.ReadyWait(); err != nil {
		return err
	}
	var scopeTransferred bool
	ctx, closeOwned, ownedScope := ops.OwnDeferredCallScope(ctx)
	if ownedScope {
		defer func() {
			if !scopeTransferred {
				closeOwned()
			}
		}()
	}
	call, err := ops.BuildInterruptCall(ctx, sessionID, prompt, smart, fast, attachments, "failed to resolve session models for interrupt:")
	if err != nil {
		return err
	}
	// Port substitution of the pre-move hook `call.OnQueueResolved =
	// func(_, _) { ownedScope.Close() }` (set only when ctx carried per-call
	// options): the replacement call closes the owned build-resource scope
	// when its queue resolution lands, in addition to the deferred close
	// above for the not-transferred path.
	if ownedScope {
		call.OnQueueResolved = func(_ *fantasy.AgentResult, _ error) { closeOwned() }
	}
	// The owned scope was established before resolution and is carried through
	// buildCall; do not replace it with a fresh, empty scope here.
	// InterruptAndReplace atomically records call as the replacement the
	// current owner runs next and cancels only the in-flight generation
	// (design §4) — replacing the QueueMessage+Cancel two-step that P0-2
	// made self-defeating (Cancel deterministically wiped what QueueMessage
	// just queued). When the session is idle there is nothing to interrupt,
	// and nobody is running who would ever drain a queued call — so we must
	// start the run ourselves (P0-B).
	if !tree.AgentFor(sessionID).InterruptAndReplace(sessionID, call) {
		if err := StartDetachedRun(durable, ops, ctx, call); err != nil {
			return fmt.Errorf("failed to enqueue interrupt for idle session %s: %w", sessionID, err)
		}
	} else {
		scopeTransferred = true
	}
	return nil
}

// StartDetachedRun durably enqueues call for the idle-session paths of
// InterruptAndSend (P0-B). Despite the name (kept
// for git-blame continuity with the pre-#340 version), it no longer runs
// call itself, in a goroutine or otherwise — see the task #340 paragraph
// below for what changed and why.
//
// Those paths used to call QueueMessage(call) when InterruptAndReplace
// reported no owner. That is a runnerless Qu: with the session idle
// there is no turn loop left to drain it, so the call sat there until
// some unrelated future Run() happened to come along — while the caller
// (and, through it, the web client) had already been told the message was
// "queued". For a user pressing interrupt on a session that had just
// finished, or landing in the race right after a release, the message
// simply never ran. Durably enqueuing here is what the mailbox's own
// contract says the caller must do when it is handed "no owner" (see
// mailbox.InterruptAndReplace's doc).
//
// Task #340, ROUND 3 migration: durably enqueues the call to the
// session_run_queue table (session.EnqueueRunQueueEntry) synchronously, in
// the CALLER's own goroutine and ctx — no longer spawns its own goroutine
// and no longer wraps ctx in context.WithoutCancel. The independent
// RunQueuePump is what actually executes the call later; this function's
// job ends once the durable-enqueue write has committed (or, on enqueue
// failure, once the pending_injects row has been recreated below). This
// eliminates data loss risks from the previous bounded-retry-then-log
// approach and ensures every accepted call gets a guaranteed runner (or an
// explicit terminal failure recorded in the queue), even across process
// restarts.
//
// For the interrupt inject path (InjectID non-empty), we still delete the
// pending_injects row at START to prevent duplicate detached runs if the
// pump picks up the same call before we return. If durable enqueue fails, we
// recreate the row so a future tick can retry (P0-2).
func StartDetachedRun(durable Durable, ops SendOps, ctx context.Context, call agentcall.SessionAgentCall) error {
	// Phase-4 step 3 (doc sec.3.4): a Drain call is NEVER durably enqueued.
	// Unreachable in practice today (a Drain never goes through
	// InterruptAndReplace/QueueExistingMessage), but this guard documents
	// the invariant at every EnqueueRunQueueEntry call site, not just the
	// one on the ordinary orphan-restart path.
	if call.IsDrain {
		return nil
	}
	// Layer 1 (T9 shape, design doc §7.3): refuse outright, before
	// touching anything (including the pending_injects row below), a
	// call carrying a caller-supplied DiskProvider. It has no
	// serializable form, so a durable row rebuilt from it would silently
	// restart on the REAL disk instead of the host's. Unlike
	// restartOrphanedWithRetry's finalizer, this error DOES reach the
	// original caller (InterruptAndSend wraps and returns it), so "Run
	// reports the refusal" holds for this producer.
	// R12-H2b §2.4: keep the legacy refusal (before ANY destructive step)
	// only for a live provider WITHOUT an execution requirement envelope;
	// an envelope-carrying call is durably queued below with a row-keyed
	// Continuation owner the pump rebuild releases in both outcomes.
	if diskport.CallCarriesDiskProvider(call) && diskport.RequirementFromCall(call) == nil {
		slog.Error("coordinator: refusing to durably enqueue a call carrying a caller-supplied disk provider with no execution requirement envelope",
			"session_id", call.SessionID, "logical_call_id", call.LogicalCallID)
		return fmt.Errorf("%w (session=%s)", diskport.ErrDiskProviderNotDurable, call.SessionID)
	}
	if call.Credentials != nil {
		slog.Error("coordinator: refusing to durably enqueue a call carrying per-call credentials",
			"session_id", call.SessionID, "logical_call_id", call.LogicalCallID)
		return fmt.Errorf("%w (session=%s)", diskport.ErrCredentialSetNotDurable, call.SessionID)
	}
	if call.BatchQuestion != nil {
		slog.Error("coordinator: refusing to durably enqueue a call carrying batch question capability",
			"session_id", call.SessionID, "logical_call_id", call.LogicalCallID)
		return fmt.Errorf("%w (session=%s)", batchinst.ErrBatchQuestionCapabilityNotDurable, call.SessionID)
	}

	// P2-1: Generate idempotency key from LogicalCallID (stable per logical
	// request) instead of timestamp (which changes on every retry). Fallback
	// to timestamp with warning if LogicalCallID is empty (should not happen
	// in normal flow). For the interrupt inject path, the InjectID joins the
	// key. Computed BEFORE the pending_injects delete (R12-H2b §2.4): the
	// row-keyed Continuation holder below must be taken before any
	// destructive step, and released on EVERY failure path after it.
	var idempotencyKey string
	if call.LogicalCallID != "" {
		idempotencyKey = fmt.Sprintf("%s-%s", call.SessionID, call.LogicalCallID)
	} else if call.InjectID != "" {
		idempotencyKey = fmt.Sprintf("%s-%s", call.SessionID, call.InjectID)
	} else {
		slog.Warn("coordinator: LogicalCallID is empty, falling back to timestamp-based idempotency key (non-idempotent retries)",
			"session_id", call.SessionID)
		idempotencyKey = fmt.Sprintf("%s-%d", call.SessionID, time.Now().UnixNano())
	}

	// R12-H2b §2.4: hold the row-keyed Continuation owner for the wait
	// window; the pump rebuild releases it in both outcomes. A lost
	// binding refuses typed, before the delete below.
	var holdRelease func()
	if req := diskport.RequirementFromCall(call); req != nil {
		rel, ok := durable.HoldDurableContinuationOwner(req.BindingID, idempotencyKey)
		if !ok {
			return fmt.Errorf("%w: detached replacement's disk provider binding %s is already lost (session=%s)", durable.DiskUnavailable(), req.BindingID, call.SessionID)
		}
		holdRelease = rel
	}

	// P0-2 fix: delete the pending_injects row at the START to prevent
	// duplicate detached runs. If durable enqueue fails, we'll recreate it.
	if call.InjectID != "" {
		slog.Debug("coordinator: detached run deleting pending_injects row at start",
			"inject_id", call.InjectID)
		if delErr := ops.Sessions().DeleteInterruptInject(ctx, call.SessionID, call.InjectID); delErr != nil {
			if errors.Is(delErr, sql.ErrNoRows) {
				// Another detached consumer won ownership of this inject. Its
				// durable handoff is authoritative; do not enqueue a duplicate.
				slog.Debug("coordinator: detached run inject was already consumed; skipping duplicate",
					"inject_id", call.InjectID)
				// gh#10c: another detached consumer won ownership of this inject and THIS
				// consumer enqueued nothing — its row-keyed holder must die with the
				// abandoned attempt, or the binding stays pinned until process exit.
				if holdRelease != nil {
					holdRelease()
				}
				return nil
			}
			slog.Error("coordinator: detached run failed to delete pending_injects row at start",
				"inject_id", call.InjectID, "err", delErr)
			// A genuine DB error leaves ownership uncertain. Continue to the
			// durable enqueue so the call remains recoverable; enqueue failure
			// below recreates the inject row.
		} else {
			slog.Debug("coordinator: detached run deleted pending_injects row at start",
				"inject_id", call.InjectID)
		}
	}

	// Convert to SessionAgentCallData for serialization
	callData := agentcall.ToSessionAgentCallData(call)
	callDataJSON, err := json.Marshal(callData)
	if err != nil {
		slog.Error("coordinator: failed to serialize call data for durable enqueue",
			"session_id", call.SessionID, "err", err)
		// For interrupt inject path, recreate the row to prevent data loss
		if call.InjectID != "" && call.ExistingMessageID != "" {
			if recreateErr := durable.RecreatePendingInjectRow(ctx, call); recreateErr != nil {
				slog.Error("coordinator: also failed to recreate pending_injects row during marshal recovery",
					"inject_id", call.InjectID, "recreate_err", recreateErr, "marshal_err", err)
			}
		}
		if holdRelease != nil {
			holdRelease()
		}
		return fmt.Errorf("failed to serialize call data for durable enqueue: %w", err)
	}

	// Finalization OnCancel (L6) fires only on this durable-handoff path,
	// strictly before the enqueue: the interrupted owner's in-process gate
	// must stop waiting before the continuation is handed to the pump. The
	// InterruptAndSend in-process branch and stopTree do NOT call it: they
	// are covered by ctx cancellation of the live generation plus the
	// durable fencing (cancel_requested and SealTx refusals).
	durable.FinalizationOnCancel(call.SessionID)

	// Durably enqueue the call BEFORE returning control (P0-2 requirement)
	// This ensures the call will eventually be executed even if this goroutine exits
	if enqueueErr := finalize.EnqueueFinalizationCall(ctx, ops.Sessions(), idempotencyKey, call, callDataJSON); enqueueErr != nil {
		slog.Error("coordinator: failed to durably enqueue call for recovery",
			"session_id", call.SessionID, "err", enqueueErr)
		// For interrupt inject path, recreate the row so a future tick can retry
		if call.InjectID != "" && call.ExistingMessageID != "" {
			if recreateErr := durable.RecreatePendingInjectRow(ctx, call); recreateErr != nil {
				slog.Error("coordinator: also failed to recreate pending_injects row during enqueue recovery",
					"inject_id", call.InjectID, "recreate_err", recreateErr, "enqueue_err", enqueueErr)
			}
		}
		// For non-inject interrupts, there is no fallback — the call is lost.
		// Return error so the caller can handle it (e.g., surface to HTTP response).
		// For inject interrupts, we've recreated the row so a future tick will retry.
		if holdRelease != nil {
			holdRelease()
		}
		return fmt.Errorf("failed to durably enqueue call for recovery: %w", enqueueErr)
	}

	slog.Debug("coordinator: durably enqueued call for pump recovery",
		"session_id", call.SessionID, "idempotency_key", idempotencyKey, "inject_id", call.InjectID)
	return nil
}
