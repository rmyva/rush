package bground

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchcore"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchmeta"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/google/uuid"
)

// This file is the moved external-interrupt poll, pending-inject
// recreate/restore/reconcile and stopBatchOwners bodies from
// internal/agent/coordinator_await_tasks.go. Every coordinator dependency
// arrives as a child-owned port; signatures that mentioned agent-root-only
// types (SessionAgentCall) are mapped to plain members, following the
// package's existing host-port pattern. The root keeps the exact required
// *coordinator method names as delegates.

// InterruptPollPort is the coordinator surface PollExternalInterrupt needs.
// TickTimeout carries the root's per-tick deadline const.
type InterruptPollPort interface {
	IsExternalDriver(sessionID string) bool
	IsSessionBusy(sessionID string) bool
	HandleInterruptTickObserved(ctx context.Context, sessionID string, observeDelivery func(string), beforeDelivery func() error) (bool, error)
	ClearSleepAll(sessionID string)
	BumpHint(sessionID string)
	TickTimeout() time.Duration
}

// PollExternalInterrupt is the moved coordinator body: poll for an external
// CLI-driver interrupt between turns. The existing atomic consume/enqueue
// keeps its generation and policy fences; a fired interrupt clears the
// arbiter's sleep and bumps the hint.
func PollExternalInterrupt(ctx context.Context, p InterruptPollPort, sessionID string, beforeDelivery func() error) (string, error) {
	if !p.IsExternalDriver(sessionID) || p.IsSessionBusy(sessionID) {
		return "", nil
	}
	tickCtx, cancel := context.WithTimeout(ctx, p.TickTimeout())
	defer cancel()
	var messageID string
	// Существующий atomic consume/enqueue сохраняет generation и policy fences.
	fired, err := p.HandleInterruptTickObserved(tickCtx, sessionID, func(id string) { messageID = id }, beforeDelivery)
	if fired {
		p.ClearSleepAll(sessionID)
		p.BumpHint(sessionID)
	}
	return messageID, err
}

// ExternalInterruptSource обслуживает interrupt между ходами CLI-драйвера.
type ExternalInterruptSource interface {
	PollExternalInterrupt(context.Context, string, func() error) (string, error)
}

// PendingInjectPort injects the two durable writes the pending-inject
// recovery helpers need (message read, pending_injects writes).
type PendingInjectPort interface {
	GetMessage(ctx context.Context, sessionID, id string) (message.Message, error)
	CreatePendingInject(ctx context.Context, inject coresession.PendingInject) error
	ReconcileInterruptInjectEnqueue(ctx context.Context, pi coresession.PendingInject, idempotencyKey string) error
}

// PendingInjectRetry is the child-owned mapping of the root-only
// SessionAgentCall fields the recreate path reads.
type PendingInjectRetry struct {
	InjectID          string
	SessionID         string
	ExistingMessageID string
}

// RecreatePendingInjectRow recreates a pending_injects row for future retry
// (helper for startDetachedRun error path, P0-2 fix). Uses a bounded context
// (WithoutCancel + timeout) to ensure recovery writes have a chance even if
// the calling context is being canceled.
//
// Returns the error from recreation (or nil on success) so the caller can surface it.
func RecreatePendingInjectRow(originalCtx context.Context, p PendingInjectPort, retry PendingInjectRetry) error {
	// Bounded context: disconnect from caller cancellation but enforce a timeout
	recoveryCtx, cancel := context.WithTimeout(context.WithoutCancel(originalCtx), 10*time.Second)
	defer cancel()

	slog.Debug("coordinator: attempting to recreate pending_injects row",
		"inject_id", retry.InjectID, "session_id", retry.SessionID, "message_id", retry.ExistingMessageID)
	// Get the message content to recreate the row.
	msg, getErr := p.GetMessage(recoveryCtx, retry.SessionID, retry.ExistingMessageID)
	if getErr != nil {
		slog.Error("coordinator: failed to recreate pending_injects row (could not get message)",
			"inject_id", retry.InjectID, "message_id", retry.ExistingMessageID, "err", getErr)
		return fmt.Errorf("could not get message for recreation: %w", getErr)
	}
	inject := coresession.PendingInject{
		ID:        uuid.New().String(), // Generate new ID to avoid UNIQUE constraint
		SessionID: retry.SessionID,
		MessageID: retry.ExistingMessageID,
		Content:   msg.FullText(),
		Interrupt: true,
	}
	createErr := p.CreatePendingInject(recoveryCtx, inject)
	if createErr != nil {
		slog.Error("coordinator: failed to recreate pending_injects row",
			"inject_id", retry.InjectID, "err", createErr)
		return fmt.Errorf("failed to recreate pending_injects row: %w", createErr)
	}
	slog.Info("coordinator: successfully recreated pending_injects row for future retry",
		"new_inject_id", inject.ID, "old_inject_id", retry.InjectID)
	return nil
}

// RestorePendingInjectRow puts back the exact row consumed before a stale
// snapshot was rejected. Retaining its ID and creation time makes a retry
// idempotent and preserves FIFO ordering; a competing consumer is detected by
// DeleteInterruptInject returning sql.ErrNoRows before this function runs.
func RestorePendingInjectRow(originalCtx context.Context, p PendingInjectPort, pi *coresession.PendingInject) error {
	recoveryCtx, cancel := context.WithTimeout(context.WithoutCancel(originalCtx), 10*time.Second)
	defer cancel()
	if err := p.CreatePendingInject(recoveryCtx, *pi); err != nil {
		return fmt.Errorf("failed to restore pending_injects row %q: %w", pi.ID, err)
	}
	return nil
}

// ReconcileInterruptInjectEnqueue uses a bounded recovery context because the
// ticker's context can be canceled immediately after a generation loses the
// delivery race. The candidate and source row must still be reconciled then.
func ReconcileInterruptInjectEnqueue(originalCtx context.Context, p PendingInjectPort, pi coresession.PendingInject, idempotencyKey string) error {
	recoveryCtx, cancel := context.WithTimeout(context.WithoutCancel(originalCtx), 10*time.Second)
	defer cancel()
	if err := p.ReconcileInterruptInjectEnqueue(recoveryCtx, pi, idempotencyKey); err != nil {
		return err
	}
	return nil
}

// BatchStopPort injects the two coordinator reads StopBatchOwners needs:
// the reaction store used to fence local batch roots (nil = no fence) and
// the rerun runtime runner plus local host (nil runner = no executor stops).
type BatchStopPort interface {
	StopOwnersStore() *session.BatchStore
	RuntimeRunner() (batchcore.RunnerHandle, string)
}

// StopBatchOwners durably fences local batch roots before issuing best-effort
// executor stops. The fence is authoritative even when cancellation fails.
// Moved from coordinator stopBatchOwners; it deliberately uses
// context.Background() and its original 10s/30s timeouts, so the API takes
// no ctx parameter (the original ignored caller cancellation).
func StopBatchOwners(p BatchStopPort, ids []string) {
	store := p.StopOwnersStore()
	if store == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	targets, err := store.BatchStopOwners(ctx, ids)
	cancel()
	if err != nil {
		slog.Error("coordinator.Cancel: failed to fence batch roots", "owners", ids, "err", err)
		return
	}
	if len(targets) == 0 {
		return
	}
	runtimeRunner, localHost := p.RuntimeRunner()
	if runtimeRunner == nil {
		return
	}
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer stopCancel()
	for _, target := range targets {
		if target.Host != "" && (localHost == "" || target.Host != localHost) {
			continue
		}
		if out := batchmeta.CancelCall(stopCtx, runtimeRunner, jobbatch.ID(target.Root)); out.Err != nil {
			// A failed cancellation must leave the durable request pending for retry.
			slog.Error("coordinator.Cancel: batch stop failed", "owner", target.Owner, "root", target.Root, "err", out.Err)
			continue
		}
		answerCtx, answerCancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := store.BatchAnswerOwnerStop(answerCtx, target); err != nil {
			slog.Error("coordinator.Cancel: failed to answer batch stop", "owner", target.Owner, "root", target.Root, "request_id", target.RequestID, "err", err)
		}
		answerCancel()
	}
}
