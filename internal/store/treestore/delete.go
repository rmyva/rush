package treestore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/fs/filelock"
)

// Session deletion spans the tree, the shared store and the registry. The
// intent row is the decision; whoever finds one finishes it under LockDeletes.
// Lock order: delete lock, lease, tree transaction, registry.

const deleteLockWait = 10 * time.Second

// LockDeletes serializes deletions and folder removals across processes.
func (s *Store) LockDeletes(ctx context.Context) (func(), error) {
	if s.unavailable != nil {
		return nil, s.unavailable
	}
	ctx, cancel := context.WithTimeout(ctx, deleteLockWait)
	defer cancel()
	lock, err := filelock.AcquireFileLockContext(ctx, filepath.Join(s.dir, "delete.lock"))
	if err != nil {
		return nil, fmt.Errorf("lock session deletion: %w", err)
	}
	return func() {
		if err := lock.Release(); err != nil {
			slog.Warn("Failed to release the session deletion lock", "error", err)
		}
	}, nil
}

// HasUnfinishedDeletes reports an intent or a tree folder left behind.
func (s *Store) HasUnfinishedDeletes(ctx context.Context) (left bool, err error) {
	if !s.Reserving() || s.unavailable != nil || s.readOnly {
		return false, nil
	}
	err = s.registry.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pending_deletes) OR EXISTS(SELECT 1 FROM tree_drops)`).Scan(&left)
	return left, err
}

// AddDelete records that sessions of treeID are to be deleted.
func (s *Store) AddDelete(ctx context.Context, treeID string, sessionIDs []string) error {
	return s.addDelete(ctx, treeID, sessionIDs, false)
}

// AddGuardedDelete records a deletion a guard allowed: it must not be replayed.
func (s *Store) AddGuardedDelete(ctx context.Context, treeID string, sessionIDs []string) error {
	return s.addDelete(ctx, treeID, sessionIDs, true)
}

// An unguarded intent already recorded stays unguarded.
func (s *Store) addDelete(ctx context.Context, treeID string, sessionIDs []string, guarded bool) error {
	return s.inRegistry(ctx, func(tx *sql.Tx) error {
		for _, id := range sessionIDs {
			if _, err := tx.ExecContext(ctx, `INSERT INTO pending_deletes(session_id, tree_id, guarded) VALUES(?, ?, ?)
				ON CONFLICT(session_id) DO UPDATE SET tree_id = excluded.tree_id, guarded = MIN(guarded, excluded.guarded)`,
				id, treeID, guarded); err != nil {
				return err
			}
		}
		return nil
	})
}

// GuardedDeletes returns the sessions whose intent is guarded.
func (s *Store) GuardedDeletes(ctx context.Context) (map[string]bool, error) {
	rows, err := s.registry.QueryContext(ctx, `SELECT session_id FROM pending_deletes WHERE guarded != 0`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]bool{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out[id] = true
	}
	return out, rows.Err()
}

// CancelDelete drops intents of a deletion that changed nothing.
func (s *Store) CancelDelete(ctx context.Context, sessionIDs []string) error {
	return s.inRegistry(ctx, func(tx *sql.Tx) error {
		for _, id := range sessionIDs {
			if _, err := tx.ExecContext(ctx, `DELETE FROM pending_deletes WHERE session_id = ?`, id); err != nil {
				return err
			}
		}
		return nil
	})
}

// PendingDeletes returns the recorded intents by tree.
func (s *Store) PendingDeletes(ctx context.Context) (map[string][]string, error) {
	rows, err := s.registry.QueryContext(ctx, `SELECT tree_id, session_id FROM pending_deletes ORDER BY tree_id, session_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string][]string{}
	for rows.Next() {
		var treeID, id string
		if err := rows.Scan(&treeID, &id); err != nil {
			return nil, err
		}
		out[treeID] = append(out[treeID], id)
	}
	return out, rows.Err()
}

// CommitDelete removes the registry entries of deleted sessions; with empty the
// whole tree goes and its folder is left to DropTrees.
func (s *Store) CommitDelete(ctx context.Context, treeID string, sessionIDs []string, empty bool) error {
	return s.inRegistry(ctx, func(tx *sql.Tx) error {
		for _, id := range sessionIDs {
			if _, err := tx.ExecContext(ctx, `DELETE FROM session_index WHERE session_id = ? AND tree_id = ?`, id, treeID); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `DELETE FROM pending_deletes WHERE session_id = ?`, id); err != nil {
				return err
			}
		}
		if !empty {
			return nil
		}
		for _, query := range []string{
			`DELETE FROM session_index WHERE tree_id = ?`,
			`DELETE FROM root_index WHERE tree_id = ?`,
			`DELETE FROM tree_work WHERE tree_id = ?`,
			`DELETE FROM pending_deletes WHERE tree_id = ?`,
			`DELETE FROM trees WHERE tree_id = ?`,
			`INSERT OR IGNORE INTO tree_drops(tree_id) VALUES(?)`,
		} {
			if _, err := tx.ExecContext(ctx, query, treeID); err != nil {
				return err
			}
		}
		return nil
	})
}

// DropTrees removes the folders of deleted trees; call under LockDeletes with no
// lease on them. A folder another process holds open stays for a later call.
func (s *Store) DropTrees(ctx context.Context) error {
	ids, err := s.droppedTrees(ctx)
	if err != nil {
		return err
	}
	for _, id := range ids {
		if err := s.removeTreeDir(id); err != nil {
			slog.Warn("Tree folder is in use, it will be removed later", "tree_id", id, "error", err)
			continue
		}
		if _, err := s.registry.ExecContext(ctx, `DELETE FROM tree_drops WHERE tree_id = ?`, id); err != nil {
			return err
		}
	}
	return nil
}

// droppedTrees is read whole, so no query is open while the registry is written.
func (s *Store) droppedTrees(ctx context.Context) ([]string, error) {
	rows, err := s.registry.QueryContext(ctx, `SELECT tree_id FROM tree_drops WHERE tree_id NOT IN (SELECT tree_id FROM trees)`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// keepDir runs before a tree folder is made: it finishes, if it can, and then
// cancels a removal left for the same id.
func (s *Store) keepDir(ctx context.Context, treeID string) error {
	var one int
	err := s.registry.QueryRowContext(ctx, `SELECT 1 FROM tree_drops WHERE tree_id = ?`, treeID).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	unlock, err := s.LockDeletes(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	// Still open elsewhere: the database stays and is used again.
	if err := s.removeTreeDir(treeID); err != nil {
		slog.Warn("Reusing a tree folder that is still open", "tree_id", treeID, "error", err)
	}
	_, err = s.registry.ExecContext(ctx, `DELETE FROM tree_drops WHERE tree_id = ?`, treeID)
	return err
}

func (s *Store) removeTreeDir(treeID string) error {
	s.mu.Lock()
	err := s.closeIdleLocked(treeID)
	s.mu.Unlock()
	if err != nil {
		return err
	}
	return os.RemoveAll(s.treeDir(treeID))
}

func (s *Store) inRegistry(ctx context.Context, f func(*sql.Tx) error) error {
	tx, err := s.registry.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck
	if err := f(tx); err != nil {
		return err
	}
	return tx.Commit()
}
