package routed

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
)

// Writes of a session row, its roles and launch requirements go to the
// database holding the session.

// write runs one write under at most one tree lease.
func (s *Service) write(ctx context.Context, sessionID string, f func(store) error) error {
	svc, release, err := s.onWrite(ctx, sessionID)
	if err != nil {
		return err
	}
	defer release()
	return f(svc)
}

// CreateTitleSession creates the title child in its parent's database.
func (s *Service) CreateTitleSession(ctx context.Context, parentID string) (out coresession.Session, err error) {
	err = s.write(ctx, parentID, func(t store) error {
		out, err = t.CreateTitleSession(ctx, parentID)
		return err
	})
	return out, err
}

func (s *Service) SetUsage(ctx context.Context, id string, promptTokens, completionTokens int64) error {
	return s.write(ctx, id, func(t store) error { return t.SetUsage(ctx, id, promptTokens, completionTokens) })
}

func (s *Service) SetSummaryAndUsage(ctx context.Context, id, summaryID string, promptTokens, completionTokens int64) error {
	return s.write(ctx, id, func(t store) error {
		return t.SetSummaryAndUsage(ctx, id, summaryID, promptTokens, completionTokens)
	})
}

func (s *Service) SetTodos(ctx context.Context, id string, todos []coresession.Todo, deleted []string) error {
	return s.write(ctx, id, func(t store) error { return t.SetTodos(ctx, id, todos, deleted) })
}

// IncrementCost with no delta is a read.
func (s *Service) IncrementCost(ctx context.Context, id string, delta float64) (out coresession.Session, err error) {
	if delta == 0 {
		return s.Get(ctx, id)
	}
	err = s.write(ctx, id, func(t store) error {
		out, err = t.IncrementCost(ctx, id, delta)
		return err
	})
	return out, err
}

func (s *Service) IncrementCostIfUnderMax(ctx context.Context, id string, delta, maxCost float64) (out coresession.Session, charged bool, err error) {
	if delta == 0 {
		out, err = s.Get(ctx, id)
		return out, err == nil, err
	}
	err = s.write(ctx, id, func(t store) error {
		out, charged, err = t.IncrementCostIfUnderMax(ctx, id, delta, maxCost)
		return err
	})
	return out, charged, err
}

func (s *Service) ResetCostBase(ctx context.Context, id string) error {
	return s.write(ctx, id, func(t store) error { return t.ResetCostBase(ctx, id) })
}

func (s *Service) RequestCancel(ctx context.Context, id string) error {
	return s.write(ctx, id, func(t store) error { return t.RequestCancel(ctx, id) })
}

func (s *Service) ClearCancelRequest(ctx context.Context, id string) error {
	return s.write(ctx, id, func(t store) error { return t.ClearCancelRequest(ctx, id) })
}

func (s *Service) CreatePendingInject(ctx context.Context, inject coresession.PendingInject) error {
	return s.write(ctx, inject.SessionID, func(t store) error { return t.CreatePendingInject(ctx, inject) })
}

func (s *Service) DeleteInterruptInject(ctx context.Context, sessionID, injectID string) error {
	return s.write(ctx, sessionID, func(t store) error { return t.DeleteInterruptInject(ctx, sessionID, injectID) })
}

// DrainPendingInjects consumes the session database's own rows.
func (s *Service) DrainPendingInjects(ctx context.Context, id string) (out []coresession.PendingInject, interrupt bool, err error) {
	err = s.write(ctx, id, func(t store) error {
		out, interrupt, err = t.DrainPendingInjects(ctx, id)
		return err
	})
	return out, interrupt, err
}

func (s *Service) StoreSessionCredentialRequirement(ctx context.Context, id string) error {
	return s.write(ctx, id, func(t store) error { return t.StoreSessionCredentialRequirement(ctx, id) })
}

func (s *Service) StoreSessionExecutionRequirement(ctx context.Context, id string, req coresession.SessionExecutionRequirement) error {
	return s.write(ctx, id, func(t store) error { return t.StoreSessionExecutionRequirement(ctx, id, req) })
}

func (s *Service) DeleteSessionExecutionRequirement(ctx context.Context, id string) error {
	return s.write(ctx, id, func(t store) error { return t.DeleteSessionExecutionRequirement(ctx, id) })
}

func (s *Service) UpdateModels(ctx context.Context, id string, smart, fast *coresession.ModelSlotUpdate) error {
	return s.write(ctx, id, func(t store) error { return t.UpdateModels(ctx, id, smart, fast) })
}

func (s *Service) UpdateWorkerReviewerModels(ctx context.Context, id string, worker, reviewer *coresession.ModelSlotUpdate) error {
	return s.write(ctx, id, func(t store) error { return t.UpdateWorkerReviewerModels(ctx, id, worker, reviewer) })
}

func (s *Service) UpdateReasoningEffort(ctx context.Context, id, smart, fast string) error {
	return s.write(ctx, id, func(t store) error { return t.UpdateReasoningEffort(ctx, id, smart, fast) })
}

func (s *Service) UpdateWorkerReviewerReasoningEffort(ctx context.Context, id, worker, reviewer string) error {
	return s.write(ctx, id, func(t store) error { return t.UpdateWorkerReviewerReasoningEffort(ctx, id, worker, reviewer) })
}

func (s *Service) UpdateSmartReasoningEffort(ctx context.Context, id, effort string) error {
	return s.write(ctx, id, func(t store) error { return t.UpdateSmartReasoningEffort(ctx, id, effort) })
}

func (s *Service) UpdateFastReasoningEffort(ctx context.Context, id, effort string) error {
	return s.write(ctx, id, func(t store) error { return t.UpdateFastReasoningEffort(ctx, id, effort) })
}

func (s *Service) UpdateWorkerReasoningEffort(ctx context.Context, id, effort string) error {
	return s.write(ctx, id, func(t store) error { return t.UpdateWorkerReasoningEffort(ctx, id, effort) })
}

func (s *Service) UpdateReviewerReasoningEffort(ctx context.Context, id, effort string) error {
	return s.write(ctx, id, func(t store) error { return t.UpdateReviewerReasoningEffort(ctx, id, effort) })
}

func (s *Service) UpdateSystemPrompt(ctx context.Context, id, prompt string) error {
	return s.write(ctx, id, func(t store) error { return t.UpdateSystemPrompt(ctx, id, prompt) })
}

func (s *Service) Rename(ctx context.Context, id, title string) error {
	return s.write(ctx, id, func(t store) error { return t.Rename(ctx, id, title) })
}

func (s *Service) SetEndedReason(ctx context.Context, id, reason string) error {
	return s.write(ctx, id, func(t store) error { return t.SetEndedReason(ctx, id, reason) })
}

func (s *Service) SetBudget(ctx context.Context, id string, maxCost float64, maxTokens, timeoutSec int64) error {
	return s.write(ctx, id, func(t store) error { return t.SetBudget(ctx, id, maxCost, maxTokens, timeoutSec) })
}

func (s *Service) LowerAgentDepth(ctx context.Context, id string, remaining int) error {
	return s.write(ctx, id, func(t store) error { return t.LowerAgentDepth(ctx, id, remaining) })
}

func (s *Service) BindAgentModelRole(ctx context.Context, id, role string) error {
	return s.write(ctx, id, func(t store) error { return t.BindAgentModelRole(ctx, id, role) })
}

func (s *Service) BindSessionRoleContract(ctx context.Context, id string, contract *coresession.RoleContract) error {
	return s.write(ctx, id, func(t store) error { return t.BindSessionRoleContract(ctx, id, contract) })
}

func (s *Service) BindRootRoleContract(ctx context.Context, id, logicalID string, contract *coresession.RoleContract) error {
	return s.write(ctx, id, func(t store) error { return t.BindRootRoleContract(ctx, id, logicalID, contract) })
}

// Delete of a tree session: intent in the registry, its shared rows, the tree
// commit, then the registry. A crash leaves the intent, which the next process
// finishes before it serves (see finishDeletes). A guarded intent is instead
// cancelled unless its tree commit is done.

func (s *Service) Delete(ctx context.Context, id string) error {
	return s.DeleteTreeGuarded(ctx, []string{id}, nil)
}

func (s *Service) DeleteTree(ctx context.Context, ids []string) error {
	return s.DeleteTreeGuarded(ctx, ids, nil)
}

// DeleteResidentGuarded deletes sessions of one tree. guard runs in that
// tree's write transaction and must read the tree's rows from tx. A queued task
// in shared also refuses the deletion.
func (s *Service) DeleteResidentGuarded(ctx context.Context, ids []string, guard func(context.Context, *sql.Tx) error) error {
	if err := s.tree.Unavailable(); err != nil {
		return err
	}
	var treeID string
	for _, id := range ids {
		found, err := s.tree.ResidentTree(ctx, id)
		if err != nil {
			return err
		}
		if found == "" || treeID != "" && found != treeID {
			return fmt.Errorf("session %q is not in the tree being deleted from", id)
		}
		treeID = found
	}
	if treeID == "" || guard == nil {
		return errors.New("guarded tree deletion needs sessions and a guard")
	}
	return s.deleteInTree(ctx, treeID, ids, guard)
}

// DeleteTreeGuarded refuses a tree session when guarded: its guard reads shared.
// Atomicity is per database.
func (s *Service) DeleteTreeGuarded(ctx context.Context, ids []string, guard func(context.Context, *sql.Tx) error) error {
	if s.tree.Unavailable() != nil {
		if err := s.refuse(ctx, ids...); err != nil {
			return err
		}
		return s.store.DeleteTreeGuarded(ctx, ids, guard)
	}
	var shared []string
	trees := map[string][]string{}
	for _, id := range ids {
		treeID, err := s.tree.ResidentTree(ctx, id)
		if err != nil {
			return err
		}
		if treeID == "" {
			shared = append(shared, id)
		} else {
			trees[treeID] = append(trees[treeID], id)
		}
	}
	if len(trees) == 0 {
		return s.store.DeleteTreeGuarded(ctx, ids, guard)
	}
	if guard != nil {
		return s.refuse(ctx, ids...)
	}
	for treeID, group := range trees {
		if err := s.deleteInTree(ctx, treeID, group, nil); err != nil {
			return err
		}
	}
	return s.store.DeleteTree(ctx, shared)
}

func (s *Service) deleteInTree(ctx context.Context, treeID string, ids []string, guard func(context.Context, *sql.Tx) error) error {
	unlock, err := s.tree.LockDeletes(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	conns, release, err := s.tree.Lease(ctx, treeID)
	if err != nil {
		return err
	}
	defer release()
	t := coresession.OnHandles(s.store, conns.Write, conns.Read).(store)
	for _, id := range ids {
		if _, err := t.Get(ctx, id); err != nil {
			return fmt.Errorf("delete session tree transaction: %w", err)
		}
	}
	// A guarded intent is recorded only once the guard has passed, and marked:
	// no replay may delete on the strength of that old check.
	if guard == nil {
		if err := s.tree.AddDelete(ctx, treeID, ids); err != nil {
			return fmt.Errorf("record session deletion: %w", err)
		}
	}
	refused := false
	var check func(context.Context, *sql.Tx) error
	if guard != nil {
		check = func(ctx context.Context, tx *sql.Tx) error {
			err := guard(ctx, tx)
			refused = err != nil
			return err
		}
	}
	sharedGone, err := s.finishDelete(ctx, treeID, ids, conns, release, check)
	if err != nil && (!sharedGone || refused) {
		if cancelErr := s.tree.CancelDelete(context.WithoutCancel(ctx), ids); cancelErr != nil {
			slog.Warn("Failed to cancel a session deletion", "tree_id", treeID, "error", cancelErr)
		}
	}
	return err
}

// finishDelete carries out a recorded deletion; every step may be repeated.
// sharedGone reports that the shared rows are deleted.
func (s *Service) finishDelete(ctx context.Context, treeID string, ids []string, conns treestore.Conns, release func(), guard func(context.Context, *sql.Tx) error) (sharedGone bool, err error) {
	t := coresession.OnHandles(s.store, conns.Write, conns.Read).(store)
	var present []string
	for _, id := range ids {
		switch _, err := t.Get(ctx, id); {
		case err == nil:
			present = append(present, id)
		case !errors.Is(err, sql.ErrNoRows):
			return false, err
		}
	}
	dropShared := func(ctx context.Context) error {
		if err := s.deleteSharedRows(ctx, ids, guard != nil); err != nil {
			return err
		}
		sharedGone = true
		if guard != nil {
			if err := s.tree.AddGuardedDelete(ctx, treeID, ids); err != nil {
				return fmt.Errorf("record session deletion: %w", err)
			}
		}
		return nil
	}
	if len(present) > 0 {
		err = coresession.DeleteTreeSessions(ctx, t, present, guard, dropShared)
	} else {
		err = dropShared(ctx)
	}
	if err != nil {
		return sharedGone, err
	}
	// The tree commit is done: the caller's cancellation must not stop now.
	ctx = context.WithoutCancel(ctx)
	var left int
	if err := conns.Write.QueryRowContext(ctx, `SELECT COUNT(*) FROM sessions`).Scan(&left); err != nil {
		return true, err
	}
	release()
	if err := s.tree.CommitDelete(ctx, treeID, ids, left == 0); err != nil {
		return true, fmt.Errorf("remove the registry entries of deleted sessions: %w", err)
	}
	if err := s.tree.DropTrees(ctx); err != nil {
		slog.Warn("Failed to remove deleted tree folders", "error", err)
	}
	return true, nil
}

// deleteSharedRows removes what the shared store holds of a tree session;
// keepQueued refuses instead of dropping a queued task.
func (s *Service) deleteSharedRows(ctx context.Context, ids []string, keepQueued bool) error {
	tx, err := s.shared.Write.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck
	for _, id := range ids {
		// The first statement takes the write lock, so the count stays true.
		if _, err := tx.ExecContext(ctx, `DELETE FROM session_permissions WHERE session_id = ?`, id); err != nil {
			return fmt.Errorf("delete shared rows of session %q: %w", id, err)
		}
		if keepQueued {
			var queued int
			if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM queue_tasks WHERE session_id = ? AND status IN ('pending','running')`, id).Scan(&queued); err != nil {
				return fmt.Errorf("read queued tasks of session %q: %w", id, err)
			}
			if queued > 0 {
				return fmt.Errorf("session %q has a queued task", id)
			}
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM queue_tasks WHERE session_id = ?`, id); err != nil {
			return fmt.Errorf("delete shared rows of session %q: %w", id, err)
		}
	}
	return tx.Commit()
}

// finishDeletes completes deletions a dead process left, and removes folders
// that were still open. Failures are retried by a later call.
func (s *Service) finishDeletes(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	left, err := s.tree.HasUnfinishedDeletes(ctx)
	if err != nil {
		slog.Warn("Failed to look for unfinished session deletions", "error", err)
	}
	if !left {
		return
	}
	unlock, err := s.tree.LockDeletes(ctx)
	if err != nil {
		slog.Warn("Failed to finish session deletions", "error", err)
		return
	}
	defer unlock()
	pending, err := s.tree.PendingDeletes(ctx)
	if err != nil {
		slog.Warn("Failed to list unfinished session deletions", "error", err)
	}
	guarded, err := s.tree.GuardedDeletes(ctx)
	if err != nil {
		slog.Warn("Failed to list unfinished session deletions", "error", err)
		return
	}
	for treeID, ids := range pending {
		if err := s.replayDelete(ctx, treeID, ids, guarded); err != nil {
			slog.Warn("Failed to finish a session deletion", "tree_id", treeID, "error", err)
		}
	}
	if err := s.tree.DropTrees(ctx); err != nil {
		slog.Warn("Failed to remove deleted tree folders", "error", err)
	}
}

func (s *Service) replayDelete(ctx context.Context, treeID string, ids []string, guarded map[string]bool) error {
	conns, release, err := s.tree.Lease(ctx, treeID)
	if err != nil {
		return err
	}
	defer release()
	ids, err = s.cancelGuarded(ctx, ids, guarded, conns)
	if err != nil || len(ids) == 0 {
		return err
	}
	_, err = s.finishDelete(ctx, treeID, ids, conns, release, nil)
	// Adopted since the request: the deletion is refused for good.
	if errors.Is(err, coresession.ErrSessionHasActiveAdoption) {
		return errors.Join(err, s.tree.CancelDelete(ctx, ids))
	}
	return err
}

// cancelGuarded drops the guarded intents of sessions still in the tree and
// returns the ids to finish. The next cleanup checks a kept session again.
func (s *Service) cancelGuarded(ctx context.Context, ids []string, guarded map[string]bool, conns treestore.Conns) ([]string, error) {
	t := coresession.OnHandles(s.store, conns.Write, conns.Read).(store)
	var finish, cancelled []string
	for _, id := range ids {
		if guarded[id] {
			_, err := t.Get(ctx, id)
			if err == nil {
				cancelled = append(cancelled, id)
				continue
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return nil, err
			}
		}
		finish = append(finish, id)
	}
	if len(cancelled) == 0 {
		return finish, nil
	}
	return finish, s.tree.CancelDelete(ctx, cancelled)
}

// Finalization of a tree session: its records are in the tree, and authorities
// lease it per operation.

func (s *Service) lease(sessionID string) coresession.TreeLease {
	return func(ctx context.Context) (*sql.DB, func(), error) {
		conns, release, err := s.tree.Route(ctx, sessionID, s.shared)
		if err != nil {
			return nil, nil, err
		}
		return conns.Write, release, nil
	}
}

func (s *Service) WithFinalizationTx(ctx context.Context, id string, accept func(*sql.Tx) error) error {
	return s.write(ctx, id, func(t store) error { return t.WithFinalizationTx(ctx, id, accept) })
}

func (s *Service) BindAgentFinalization(ctx context.Context, identity coresession.AgentFinalizationIdentity) (out *coresession.AgentFinalizationAuthority, err error) {
	err = s.write(ctx, identity.SessionID, func(t store) error {
		out, err = t.BindAgentFinalization(ctx, identity)
		if err == nil && t != s.store {
			out = out.InTree(s.lease(identity.SessionID))
		}
		return err
	})
	return out, err
}

func (s *Service) PrepareAgentFinalizationQueue(ctx context.Context, rowID string, data coresession.SessionAgentCallData) (out *coresession.AgentFinalizationQueuePreparation, err error) {
	err = s.write(ctx, data.SessionID, func(t store) error {
		out, err = t.PrepareAgentFinalizationQueue(ctx, rowID, data)
		if err == nil && t != s.store {
			out.Through(s)
		}
		return err
	})
	return out, err
}
