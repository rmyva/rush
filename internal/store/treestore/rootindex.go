package treestore

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"sync"
)

// AddRoot records the tree of a batch root; call it before writing its rows.
func (s *Store) AddRoot(ctx context.Context, rootID, treeID string) error {
	_, err := s.registry.ExecContext(ctx, `INSERT INTO root_index(root_id, tree_id) VALUES(?, ?) ON CONFLICT(root_id) DO UPDATE SET tree_id = excluded.tree_id`,
		rootID, treeID)
	return err
}

// DropRoot forgets the tree of a root whose rows were deleted.
func (s *Store) DropRoot(ctx context.Context, rootID string) error {
	_, err := s.registry.ExecContext(ctx, `DELETE FROM root_index WHERE root_id = ?`, rootID)
	return err
}

// RootTree returns the tree of a batch root, or "" for the shared store.
func (s *Store) RootTree(ctx context.Context, rootID string) (string, error) {
	if !s.Reserving() || s.unavailable != nil {
		return "", nil
	}
	var treeID string
	err := s.registry.QueryRowContext(ctx, `SELECT tree_id FROM root_index WHERE root_id = ?`, rootID).Scan(&treeID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return treeID, err
}

// ResidentTree returns the tree holding a session's data, or "" for shared.
func (s *Store) ResidentTree(ctx context.Context, sessionID string) (string, error) {
	if !s.Reserving() || s.unavailable != nil {
		return "", nil
	}
	return s.residentTree(ctx, sessionID)
}

// Lease is Open together with its release.
func (s *Store) Lease(ctx context.Context, treeID string) (Conns, func(), error) {
	conns, err := s.Open(ctx, treeID)
	if err != nil {
		return Conns{}, nil, err
	}
	return conns, sync.OnceFunc(func() {
		if err := s.Release(treeID); err != nil {
			slog.Warn("Failed to release a tree database", "tree_id", treeID, "error", err)
		}
	}), nil
}
