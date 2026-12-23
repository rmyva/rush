package treestore

import (
	"context"
	"fmt"
	"log/slog"
	"path/filepath"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/fs/filelock"
)

// WorkKind names a kind of work a tree database may hold. The registry keeps
// one pointer per tree and kind; a tree's work lock orders the writer that sets
// it against the collector that drops it. Take the lock holding no lease.
type WorkKind string

const (
	WorkQueue  WorkKind = "queue"  // session_run_queue
	WorkOutbox WorkKind = "outbox" // orphan_call_outbox
	WorkTurn   WorkKind = "turn"   // unfinished assistant messages
	WorkWake   WorkKind = "wake"   // wake_schedules
)

const (
	workLockName = "work.lock"
	workLockWait = 10 * time.Second
)

// WithWork points at treeID for kind, then runs write, under the work lock.
func (s *Store) WithWork(ctx context.Context, treeID string, kind WorkKind, write func() error) error {
	if s.unavailable != nil {
		return s.unavailable
	}
	unlock, err := s.lockWork(ctx, treeID)
	if err != nil {
		return err
	}
	defer unlock()
	if _, err := s.registry.ExecContext(ctx, `INSERT INTO tree_work(tree_id, kind) VALUES(?, ?) ON CONFLICT(tree_id, kind) DO NOTHING`,
		treeID, string(kind)); err != nil {
		return fmt.Errorf("record %s work of tree %q: %w", kind, treeID, err)
	}
	return write()
}

// SettleWork drops the pointer of treeID for kind unless has finds work left.
func (s *Store) SettleWork(ctx context.Context, treeID string, kind WorkKind, has func(Conns) (bool, error)) error {
	if s.unavailable != nil {
		return s.unavailable
	}
	unlock, err := s.lockWork(ctx, treeID)
	if err != nil {
		return err
	}
	defer unlock()
	conns, release, err := s.Lease(ctx, treeID)
	if err != nil {
		return err
	}
	defer release()
	left, err := has(conns)
	if err != nil || left {
		return err
	}
	_, err = s.registry.ExecContext(ctx, `DELETE FROM tree_work WHERE tree_id = ? AND kind = ?`, treeID, string(kind))
	return err
}

// WorkTrees returns the trees pointed at for kind.
func (s *Store) WorkTrees(ctx context.Context, kind WorkKind) ([]string, error) {
	if s.unavailable != nil {
		return nil, s.unavailable
	}
	rows, err := s.registry.QueryContext(ctx, `SELECT tree_id FROM tree_work WHERE kind = ? ORDER BY tree_id`, string(kind))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var trees []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		trees = append(trees, id)
	}
	return trees, rows.Err()
}

func (s *Store) lockWork(ctx context.Context, treeID string) (func(), error) {
	ctx, cancel := context.WithTimeout(ctx, workLockWait)
	defer cancel()
	lock, err := filelock.AcquireFileLockContext(ctx, filepath.Join(s.treeDir(treeID), workLockName))
	if err != nil {
		return nil, fmt.Errorf("lock work of tree %q: %w", treeID, err)
	}
	return func() {
		if err := lock.Release(); err != nil {
			slog.Warn("Failed to release a tree work lock", "tree_id", treeID, "error", err)
		}
	}, nil
}
