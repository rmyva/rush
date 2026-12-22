package sessionbatch

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/store/db"
)

// batchRecoveryInterrupt interrupts a dead host's live nodes and closes their
// questions in the same transaction.
func batchRecoveryInterrupt(ctx context.Context, q *db.Queries, p db.BatchRecoveryInterruptParams) (int64, error) {
	n, err := q.BatchRecoveryInterrupt(ctx, p)
	if err != nil {
		return 0, err
	}
	_, err = resume.CloseSettledQuestionsTx(ctx, q, p.RootID, p.Now, 0)
	return n, err
}

// Use the same explicit cutoff for dry-run and purge to avoid clock drift.
func (s *BatchStore) BatchCountExpired(ctx context.Context, cutoff int64) (int64, error) {
	roots, err := db.New(s.retentionReadPool()).BatchRetentionRoots(ctx, db.BatchRetentionRootsParams{Cutoff: cutoff, OnlyRootID: ""})
	return int64(len(roots)), err
}

// retentionReadPool is the pool for the candidate scan: a reader never takes
// the SQLite write lock.
func (s *BatchStore) retentionReadPool() *sql.DB {
	if s.reader != nil {
		return s.reader
	}
	return s.writer
}

// BatchPurgeExpired removes only whole terminal, debt-free, idle delegations.
// FK cascades remove node/history identity links and controls, not history.
// Legacy notice purge and host/driver cleanup are deliberately not invoked.
// The expensive candidate scan runs WITHOUT the write lock (holding it queued
// every rush process on the database until commits timed out and exited 70);
// only the per-root re-check and the deletes run under the writer.
func (s *BatchStore) BatchPurgeExpired(ctx context.Context, cutoff int64) (int64, error) {
	return s.BatchPurgeExpiredWithin(ctx, cutoff, 0)
}

// BatchPurgeExpiredWithin is BatchPurgeExpired whose write phase stops after
// budget (<= 0: no limit). The deletes are chunked either way; the next pass
// continues where this one stopped.
func (s *BatchStore) BatchPurgeExpiredWithin(ctx context.Context, cutoff int64, budget time.Duration) (int64, error) {
	candidates, err := db.New(s.retentionReadPool()).BatchRetentionRoots(ctx, db.BatchRetentionRootsParams{Cutoff: cutoff, OnlyRootID: ""})
	if err != nil || len(candidates) == 0 {
		return 0, err
	}
	var deadline time.Time
	if budget > 0 {
		deadline = time.Now().Add(budget)
	}
	return s.purgeRetentionCandidates(ctx, cutoff, candidates, deadline)
}

// One retention write transaction deletes for at most retentionChunkBudget,
// then commits and waits retentionChunkPause: every other process queues on
// the same write lock and fails with "database is locked" after BusyTimeout, so
// a purge of thousands of roots in one transaction broke every concurrent
// `rush run` start. retentionAfterChunk is a test seam.
var (
	retentionChunkBudget = 200 * time.Millisecond
	retentionChunkPause  = 100 * time.Millisecond
	retentionAfterChunk  func()
)

// purgeRetentionCandidates re-evaluates the exact predicate per candidate under
// the writer and deletes only the roots that still qualify, chunk by chunk. A
// zero deadline means no limit; the result counts committed deletes only.
func (s *BatchStore) purgeRetentionCandidates(ctx context.Context, cutoff int64, candidates []db.BatchNode, deadline time.Time) (int64, error) {
	var total int64
	for len(candidates) > 0 {
		consumed, count, err := s.purgeRetentionChunk(ctx, cutoff, candidates)
		if err != nil {
			return total, err
		}
		total += count
		candidates = candidates[consumed:]
		if retentionAfterChunk != nil {
			retentionAfterChunk()
		}
		if len(candidates) == 0 {
			break
		}
		if err := ctx.Err(); err != nil {
			return total, err
		}
		if !deadline.IsZero() && !time.Now().Before(deadline) {
			return total, nil
		}
		if retentionChunkPause > 0 {
			timer := time.NewTimer(retentionChunkPause)
			select {
			case <-ctx.Done():
				timer.Stop()
				return total, ctx.Err()
			case <-timer.C:
			}
		}
	}
	return total, nil
}

// purgeRetentionChunk runs one write transaction over the head of candidates
// until retentionChunkBudget is spent (at least one candidate) and reports how
// many candidates it consumed and how many nodes it deleted.
func (s *BatchStore) purgeRetentionChunk(ctx context.Context, cutoff int64, candidates []db.BatchNode) (consumed int, count int64, err error) {
	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return 0, 0, err
	}
	defer tx.Rollback()
	q := db.New(tx)
	if err = q.BatchRetentionWriter(ctx); err != nil {
		return 0, 0, err
	}
	started := time.Now()
	var purged []db.BatchNode
	for consumed < len(candidates) {
		c := candidates[consumed]
		consumed++
		still, e := q.BatchRetentionRoots(ctx, db.BatchRetentionRootsParams{Cutoff: cutoff, OnlyRootID: c.RootID})
		if e != nil {
			return 0, 0, e
		}
		for _, r := range still {
			n, e := q.DeleteBatchSubtree(ctx, db.DeleteBatchSubtreeParams{RootID: r.RootID, NodeID: r.NodeID, HostID: r.HostID, OwnerSessionID: r.OwnerSessionID})
			if e != nil {
				return 0, 0, e
			}
			count += n
			purged = append(purged, r)
		}
		if time.Since(started) >= retentionChunkBudget {
			break
		}
	}
	for _, r := range purged {
		if err = q.DeleteBatchRunnerCheckpointIfIdle(ctx, db.DeleteBatchRunnerCheckpointIfIdleParams{HostID: r.HostID, RunnerID: r.RunnerID}); err != nil {
			return 0, 0, err
		}
	}
	if err = tx.Commit(); err != nil {
		return 0, 0, err
	}
	return consumed, count, nil
}

// BatchAPIRoot is one root batch of an API service session.
type BatchAPIRoot struct{ Root, State, Ref string }

// BatchAPIRoots lists the root batches an owner session holds, oldest first
// (Ref is the submit reference — the durable idempotency index).
func (s *BatchStore) BatchAPIRoots(ctx context.Context, owner string) ([]BatchAPIRoot, error) {
	rows, err := s.writer.QueryContext(ctx, `SELECT root_id,state,COALESCE(tool_call_id,'') FROM batch_nodes WHERE owner_session_id=? AND node_id=root_id ORDER BY created_at,root_id`, owner)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []BatchAPIRoot{}
	for rows.Next() {
		var x BatchAPIRoot
		if err = rows.Scan(&x.Root, &x.State, &x.Ref); err != nil {
			return nil, err
		}
		out = append(out, x)
	}
	return out, rows.Err()
}

// BatchAPIRootLive reports whether a root state still occupies a live-root
// budget slot (pending, starting, running, cancelling).
func BatchAPIRootLive(state string) bool {
	switch state {
	case "pending", "starting", "running", "cancelling":
		return true
	}
	return false
}

// BatchOwnsRows reports whether the session owns any batch row, live or
// terminal (sessions gc keeps it until batch retention purges the rows).
func (s *BatchStore) BatchOwnsRows(ctx context.Context, owner string) (bool, error) {
	var one int
	err := s.writer.QueryRowContext(ctx, `SELECT 1 FROM batch_nodes WHERE owner_session_id=? LIMIT 1`, owner).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}
