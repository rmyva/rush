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
// whatever the layout says. One that cannot be opened, or is missing while tree
// folders exist, is reported by Unavailable instead of being ignored.
func openByState(ctx context.Context, dataDir, layout string) *Store {
	perTree := layout == "per_tree"
	if dataDir == "" {
		return nil
	}
	dir := filepath.Join(dataDir, "trees")
	path := filepath.Join(dir, registryName)
	// Folders first: the registry is created before any tree folder.
	orphans := hasTreeDirs(dir)
	if !fileMayExist(path) {
		// Where the data is depends on the folders, not on this process's layout.
		if orphans {
			return unavailableStore(dir, fmt.Errorf("tree registry %s is missing but tree folders exist", path))
		}
		if !perTree {
			return nil
		}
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
	return unavailableStore(dir, fmt.Errorf("tree registry %s cannot be opened: %w", path, err))
}

// unavailableStore stands for a registry that must exist and cannot be used.
func unavailableStore(dir string, cause error) *Store {
	slog.Warn("Tree registry is unavailable", "error", cause)
	return &Store{dir: dir, entries: make(map[string]*entry), reserve: true, unavailable: cause}
}

// hasTreeDirs reports whether dir holds a tree database.
func hasTreeDirs(dir string) bool {
	// A missing or non-directory dir holds none.
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if e.IsDir() && fileMayExist(filepath.Join(dir, e.Name(), treeDBName)) {
			return true
		}
	}
	return false
}

func fileMayExist(path string) bool {
	_, err := os.Stat(path)
	return err == nil || !errors.Is(err, fs.ErrNotExist) && !errors.Is(err, syscall.ENOTDIR)
}

// Reserving reports that sessions are indexed before their row is inserted.
func (s *Store) Reserving() bool { return s != nil && s.reserve }

// NewRootsInTrees reports that a new root session's data goes to its own tree.
func (s *Store) NewRootsInTrees() bool {
	return s.Reserving() && !s.sharedRoots && s.unavailable == nil
}

// Unavailable is why the registry cannot be used, or nil.
func (s *Store) Unavailable() error { return s.unavailable }

// Residency returns where the data of a session's tree lives.
func (s *Store) Residency(ctx context.Context, sessionID string) (string, error) {
	_, residency, err := s.locate(ctx, sessionID)
	return residency, err
}

func (s *Store) locate(ctx context.Context, sessionID string) (treeID, residency string, err error) {
	if s.unavailable != nil {
		return "", "", s.unavailable
	}
	err = s.registry.QueryRowContext(ctx, `SELECT t.tree_id, t.residency FROM session_index i JOIN trees t ON t.tree_id = i.tree_id WHERE i.session_id = ?`,
		sessionID).Scan(&treeID, &residency)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", fmt.Errorf("%w: %q", ErrUnknownSession, sessionID)
	}
	return treeID, residency, err
}

// forget drops what a deleted session of the same id may have left.
func (s *Store) forget(ctx context.Context, sessionID string) error {
	_, err := s.registry.ExecContext(ctx, `DELETE FROM session_index WHERE session_id = ?`, sessionID)
	return err
}
