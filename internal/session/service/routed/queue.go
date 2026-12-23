package routed

import (
	"cmp"
	"context"
	"database/sql"
	"log/slog"
	"slices"
	"time"

	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
)

// The run queue and orphan outbox of a tree session are in its database, named
// by the tree's work pointer. A call that carries only a row id goes where this
// process saw the row (list or lease); an unknown id goes to shared.

// treeBudget bounds one tree within a pump scan.
const treeBudget = 2 * time.Second

var workLeft = map[treestore.WorkKind]string{
	treestore.WorkQueue:  `SELECT EXISTS(SELECT 1 FROM session_run_queue WHERE status IN ('pending','leased'))`,
	treestore.WorkOutbox: `SELECT EXISTS(SELECT 1 FROM orphan_call_outbox WHERE status = 'pending')`,
}

func hasWork(ctx context.Context, conn *sql.DB, kind treestore.WorkKind) (left bool, err error) {
	err = conn.QueryRowContext(ctx, workLeft[kind]).Scan(&left)
	return left, err
}

// addWork runs a write that leaves work of kind, under the tree's pointer.
func (s *Service) addWork(ctx context.Context, sessionID string, kind treestore.WorkKind, f func(store) error) error {
	treeID, err := s.tree.ResidentTree(ctx, sessionID)
	if err != nil {
		return err
	}
	if treeID == "" {
		return s.write(ctx, sessionID, f)
	}
	return s.tree.WithWork(ctx, treeID, kind, func() error { return s.write(ctx, sessionID, f) })
}

// settle drops the pointer once no work is left. A failure only keeps it, and
// the next scan retries.
func (s *Service) settle(ctx context.Context, treeID string, kind treestore.WorkKind) {
	err := s.tree.SettleWork(ctx, treeID, kind, func(c treestore.Conns) (bool, error) {
		return hasWork(ctx, c.Read, kind)
	})
	if err != nil {
		slog.Warn("Failed to settle tree work", "tree_id", treeID, "kind", kind, "error", err)
	}
}

func (s *Service) settleSession(ctx context.Context, sessionID string, kinds ...treestore.WorkKind) {
	treeID, err := s.tree.ResidentTree(ctx, sessionID)
	if err != nil {
		slog.Warn("Failed to find the tree of a session", "session_id", sessionID, "error", err)
	}
	if treeID == "" {
		return
	}
	for _, kind := range kinds {
		s.settle(ctx, treeID, kind)
	}
}

// eachWorkTree runs f on the trees pointed at for kind, one lease at a time,
// starting elsewhere each call. A tree that fails is skipped. It returns those
// left without work.
func (s *Service) eachWorkTree(ctx context.Context, kind treestore.WorkKind, f func(context.Context, store) error) (stale []string) {
	if s.tree.Unavailable() != nil {
		return nil
	}
	trees, err := s.tree.WorkTrees(ctx, kind)
	if err != nil {
		slog.Warn("Failed to list trees with work", "kind", kind, "error", err)
		return nil
	}
	start := int(s.turn.Add(1))
	for i := range trees {
		if ctx.Err() != nil {
			return stale
		}
		treeID := trees[(start+i)%len(trees)]
		left, err := s.visitTree(ctx, treeID, kind, f)
		switch {
		case err != nil:
			slog.Warn("Skipping a tree with work", "tree_id", treeID, "kind", kind, "error", err)
		case !left:
			stale = append(stale, treeID)
		}
	}
	return stale
}

func (s *Service) visitTree(ctx context.Context, treeID string, kind treestore.WorkKind, f func(context.Context, store) error) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, treeBudget)
	defer cancel()
	conns, release, err := s.tree.Lease(ctx, treeID)
	if err != nil {
		return false, err
	}
	defer release()
	if err := f(ctx, coresession.OnHandles(s.store, conns.Write, conns.Read).(store)); err != nil {
		return false, err
	}
	return hasWork(ctx, conns.Read, kind)
}

// scanQueue merges shared and tree rows, oldest first, and remembers where each
// tree row is.
func (s *Service) scanQueue(ctx context.Context, list func(context.Context, store) ([]coresession.RunQueueEntry, error)) ([]coresession.RunQueueEntry, error) {
	out, err := list(ctx, s.store)
	if err != nil {
		return nil, err
	}
	stale := s.eachWorkTree(ctx, treestore.WorkQueue, func(ctx context.Context, t store) error {
		entries, err := list(ctx, t)
		for _, e := range entries {
			s.rows.Store(e.ID, e.SessionID)
		}
		out = append(out, entries...)
		return err
	})
	for _, treeID := range stale {
		s.settle(ctx, treeID, treestore.WorkQueue)
	}
	slices.SortStableFunc(out, func(a, b coresession.RunQueueEntry) int { return cmp.Compare(a.CreatedAt, b.CreatedAt) })
	return out, nil
}

func (s *Service) ListPendingRunQueueEntries(ctx context.Context) ([]coresession.RunQueueEntry, error) {
	return s.scanQueue(ctx, func(ctx context.Context, t store) ([]coresession.RunQueueEntry, error) {
		return t.ListPendingRunQueueEntries(ctx)
	})
}

func (s *Service) ListStaleLeasedRunQueueEntries(ctx context.Context, before int64) ([]coresession.RunQueueEntry, error) {
	return s.scanQueue(ctx, func(ctx context.Context, t store) ([]coresession.RunQueueEntry, error) {
		return t.ListStaleLeasedRunQueueEntries(ctx, before)
	})
}

func (s *Service) CleanupExpiredLeases(ctx context.Context, before int64) error {
	err := s.store.CleanupExpiredLeases(ctx, before)
	s.eachWorkTree(ctx, treestore.WorkQueue, func(ctx context.Context, t store) error {
		return t.CleanupExpiredLeases(ctx, before)
	})
	return err
}

func (s *Service) EnqueueRunQueueEntry(ctx context.Context, key, id string, callData []byte) error {
	return s.addWork(ctx, id, treestore.WorkQueue, func(t store) error {
		return t.EnqueueRunQueueEntry(ctx, key, id, callData)
	})
}

func (s *Service) ConsumeInterruptInjectAndEnqueue(ctx context.Context, id, injectID, key string, callData []byte) (out *coresession.PendingInject, err error) {
	err = s.addWork(ctx, id, treestore.WorkQueue, func(t store) error {
		out, err = t.ConsumeInterruptInjectAndEnqueue(ctx, id, injectID, key, callData)
		return err
	})
	return out, err
}

func (s *Service) ReconcileInterruptInjectEnqueue(ctx context.Context, inject coresession.PendingInject, key string) error {
	err := s.write(ctx, inject.SessionID, func(t store) error { return t.ReconcileInterruptInjectEnqueue(ctx, inject, key) })
	if err == nil {
		s.settleSession(ctx, inject.SessionID, treestore.WorkQueue)
	}
	return err
}

func (s *Service) LeaseRunQueueEntry(ctx context.Context, id, leasedBy string, ttl time.Duration) (out *coresession.RunQueueEntry, err error) {
	err = s.write(ctx, id, func(t store) error {
		out, err = t.LeaseRunQueueEntry(ctx, id, leasedBy, ttl)
		if out != nil && t != s.store {
			out.FinalizationLease = out.FinalizationLease.InTree(s.lease(id))
		}
		return err
	})
	if out != nil {
		s.rows.Store(out.ID, id)
	}
	return out, err
}

// byRow runs f on the database of the row.
func (s *Service) byRow(ctx context.Context, rowID string, f func(store) error) error {
	if id, ok := s.rows.Load(rowID); ok {
		return s.write(ctx, id.(string), f)
	}
	return f(s.store)
}

// endRow forgets a row that left its table and settles its tree.
func (s *Service) endRow(ctx context.Context, rowID string, kind treestore.WorkKind) {
	if id, ok := s.rows.LoadAndDelete(rowID); ok {
		s.settleSession(ctx, id.(string), kind)
	}
}

func (s *Service) RenewRunQueueLease(ctx context.Context, id, leasedBy string, expiresAt int64) (renewed bool, err error) {
	err = s.byRow(ctx, id, func(t store) error {
		renewed, err = t.RenewRunQueueLease(ctx, id, leasedBy, expiresAt)
		return err
	})
	return renewed, err
}

func (s *Service) AckRunQueueEntry(ctx context.Context, id, leasedBy string) (deleted string, err error) {
	err = s.byRow(ctx, id, func(t store) error {
		deleted, err = t.AckRunQueueEntry(ctx, id, leasedBy)
		return err
	})
	if err == nil {
		s.endRow(ctx, id, treestore.WorkQueue)
	}
	return deleted, err
}

func (s *Service) TerminalFailRunQueueEntry(ctx context.Context, id, leasedBy string) error {
	err := s.byRow(ctx, id, func(t store) error { return t.TerminalFailRunQueueEntry(ctx, id, leasedBy) })
	if err == nil {
		s.endRow(ctx, id, treestore.WorkQueue)
	}
	return err
}

func (s *Service) NackRunQueueEntry(ctx context.Context, id, leasedBy, lastError string) error {
	return s.byRow(ctx, id, func(t store) error { return t.NackRunQueueEntry(ctx, id, leasedBy, lastError) })
}

func (s *Service) NackRunQueueEntryNoAttemptPenalty(ctx context.Context, id, leasedBy, lastError string) error {
	return s.byRow(ctx, id, func(t store) error { return t.NackRunQueueEntryNoAttemptPenalty(ctx, id, leasedBy, lastError) })
}

func (s *Service) GetRunQueueEntry(ctx context.Context, id string) (out *coresession.RunQueueEntry, err error) {
	err = s.byRow(ctx, id, func(t store) error {
		out, err = t.GetRunQueueEntry(ctx, id)
		return err
	})
	return out, err
}

// RestoreAgentFinalizationQueue returns authorities leasing the row's database.
func (s *Service) RestoreAgentFinalizationQueue(ctx context.Context, rowID string, data coresession.SessionAgentCallData) (out coresession.AgentFinalizationContext, err error) {
	err = s.write(ctx, data.SessionID, func(t store) error {
		out, err = t.RestoreAgentFinalizationQueue(ctx, rowID, data)
		if err == nil && t != s.store {
			out = out.InTree(s.lease(data.SessionID))
		}
		return err
	})
	return out, err
}

func (s *Service) PurgeQueuedWorkForSession(ctx context.Context, id string) (out coresession.PurgedQueuedWork, err error) {
	err = s.write(ctx, id, func(t store) error {
		out, err = t.PurgeQueuedWorkForSession(ctx, id)
		return err
	})
	if err == nil {
		s.settleSession(ctx, id, treestore.WorkQueue, treestore.WorkOutbox)
	}
	return out, err
}

func (s *Service) WriteToOrphanOutbox(ctx context.Context, rowID, id string, callData []byte) error {
	return s.addWork(ctx, id, treestore.WorkOutbox, func(t store) error {
		return t.WriteToOrphanOutbox(ctx, rowID, id, callData)
	})
}

func (s *Service) ListPendingOrphanOutboxEntries(ctx context.Context) ([]db.OrphanCallOutbox, error) {
	out, err := s.store.ListPendingOrphanOutboxEntries(ctx)
	if err != nil {
		return nil, err
	}
	stale := s.eachWorkTree(ctx, treestore.WorkOutbox, func(ctx context.Context, t store) error {
		entries, err := t.ListPendingOrphanOutboxEntries(ctx)
		for _, e := range entries {
			s.rows.Store(e.ID, e.SessionID)
		}
		out = append(out, entries...)
		return err
	})
	for _, treeID := range stale {
		s.settle(ctx, treeID, treestore.WorkOutbox)
	}
	slices.SortStableFunc(out, func(a, b db.OrphanCallOutbox) int { return cmp.Compare(a.CreatedAt, b.CreatedAt) })
	return out, nil
}

func (s *Service) GetOrphanOutboxEntry(ctx context.Context, id string) (out *db.OrphanCallOutbox, err error) {
	err = s.byRow(ctx, id, func(t store) error {
		out, err = t.GetOrphanOutboxEntry(ctx, id)
		return err
	})
	return out, err
}

// DrainOrphanOutboxEntry keeps the row id: the queue row is in the same database.
func (s *Service) DrainOrphanOutboxEntry(ctx context.Context, id string) (drained bool, err error) {
	sessionID, ok := s.rows.Load(id)
	if !ok {
		return s.store.DrainOrphanOutboxEntry(ctx, id)
	}
	err = s.addWork(ctx, sessionID.(string), treestore.WorkQueue, func(t store) error {
		drained, err = t.DrainOrphanOutboxEntry(ctx, id)
		return err
	})
	if err == nil {
		s.settleSession(ctx, sessionID.(string), treestore.WorkOutbox)
	}
	return drained, err
}

func (s *Service) RecordOrphanOutboxFailure(ctx context.Context, id, lastError string) (out coresession.OrphanOutboxFailureOutcome, err error) {
	err = s.byRow(ctx, id, func(t store) error {
		out, err = t.RecordOrphanOutboxFailure(ctx, id, lastError)
		return err
	})
	if err == nil && out.Quarantined {
		s.endRow(ctx, id, treestore.WorkOutbox)
	}
	return out, err
}
