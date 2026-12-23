package treestore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"syscall"
)

// SwitchEnv set to "1" turns on the unfinished step R3 behaviour.
const SwitchEnv = "RUSH_STORE_TREE_DATA"

const registryName = "tree_registry.db"

// ResidencyShared marks a tree whose session data is in the shared store.
const ResidencyShared = "shared"

// openByState is OpenForLayout under SwitchEnv: an existing registry is opened
// whatever the layout says, and one that cannot be opened is reported by
// Unavailable instead of being ignored.
func openByState(ctx context.Context, dataDir, layout string) *Store {
	perTree := layout == "per_tree"
	if dataDir == "" {
		return nil
	}
	dir := filepath.Join(dataDir, "trees")
	path := filepath.Join(dir, registryName)
	if !perTree && !fileMayExist(path) {
		return nil
	}
	s, err := New(ctx, dataDir, DefaultMaxOpen)
	if err == nil {
		s.reserve, s.sharedRoots = true, !perTree
		return s
	}
	if !fileMayExist(path) {
		slog.Warn("Per-tree registry is unavailable, sessions stay unindexed", "error", err)
		return nil
	}
	slog.Warn("Tree registry cannot be opened", "path", path, "error", err)
	return &Store{
		dir:         dir,
		entries:     make(map[string]*entry),
		reserve:     true,
		unavailable: fmt.Errorf("tree registry %s cannot be opened: %w", path, err),
	}
}

func fileMayExist(path string) bool {
	_, err := os.Stat(path)
	return err == nil || !errors.Is(err, fs.ErrNotExist) && !errors.Is(err, syscall.ENOTDIR)
}

// Reserving reports that sessions are indexed before their row is inserted.
func (s *Store) Reserving() bool { return s != nil && s.reserve }

// Unavailable is why an existing registry could not be opened, or nil.
func (s *Store) Unavailable() error { return s.unavailable }

// Residency returns where the data of a session's tree lives.
func (s *Store) Residency(ctx context.Context, sessionID string) (string, error) {
	if s.unavailable != nil {
		return "", s.unavailable
	}
	var residency string
	err := s.registry.QueryRowContext(ctx, `SELECT t.residency FROM session_index i JOIN trees t ON t.tree_id = i.tree_id WHERE i.session_id = ?`,
		sessionID).Scan(&residency)
	if errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("%w: %q", ErrUnknownSession, sessionID)
	}
	return residency, err
}

// forget drops what a deleted session of the same id may have left.
func (s *Store) forget(ctx context.Context, sessionID string) error {
	_, err := s.registry.ExecContext(ctx, `DELETE FROM session_index WHERE session_id = ?`, sessionID)
	return err
}
