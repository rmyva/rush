// Package treestore is the router of the per-tree store layout: the registry of
// session trees, the session-to-tree index and a bounded pool of tree database
// handles. Session and query data stay in the shared store until step R3 of
// docs/plans/2026-11-15-per-tree-store-plan.md, so the registry is a rebuildable
// catalogue and never a source of truth.
package treestore

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// DefaultMaxOpen bounds the tree databases held open at once.
const DefaultMaxOpen = 32

var (
	ErrInUse          = errors.New("tree store is in use")
	ErrUnknownSession = errors.New("session is not registered in the tree store")
)

// Store owns the registry connection and an LRU of tree database handles.
// Opened handles are leased until Release; a leased handle is never evicted.
type Store struct {
	dir      string
	registry *sql.DB

	mu      sync.Mutex
	maxOpen int
	entries map[string]*entry
	clock   uint64

	// Set only under SwitchEnv.
	reserve     bool
	sharedRoots bool // the layout is not per_tree: new roots join no tree
	unavailable error
}

type entry struct {
	db   *sql.DB
	refs int
	used uint64
}

// OpenForLayout returns the router for per_tree and nil for any other layout.
// An unusable registry also yields nil: it must not stop the process while the
// shared store holds all the data. SwitchEnv replaces these rules.
func OpenForLayout(ctx context.Context, dataDir, layout string) *Store {
	if os.Getenv(SwitchEnv) == "1" {
		return openByState(ctx, dataDir, layout)
	}
	if layout != "per_tree" {
		return nil
	}
	s, err := New(ctx, dataDir, DefaultMaxOpen)
	if err != nil {
		slog.Warn("Per-tree registry is unavailable, sessions stay unindexed", "error", err)
		return nil
	}
	return s
}

// New opens <dataDir>/trees and its registry.
func New(ctx context.Context, dataDir string, maxOpen int) (*Store, error) {
	if dataDir == "" {
		return nil, errors.New("empty data directory")
	}
	if maxOpen <= 0 {
		maxOpen = DefaultMaxOpen
	}
	dir := filepath.Join(dataDir, "trees")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	registry, err := openRegistry(ctx, dir)
	if err != nil {
		return nil, err
	}
	return &Store{dir: dir, registry: registry, maxOpen: maxOpen, entries: make(map[string]*entry)}, nil
}

// treeDir hashes the id: ids are caller-supplied, and Windows forbids some
// characters and names and ignores case.
func (s *Store) treeDir(treeID string) string {
	sum := sha256.Sum256([]byte(treeID))
	return filepath.Join(s.dir, hex.EncodeToString(sum[:16]))
}

// Create makes the tree of a new root session. It is idempotent.
func (s *Store) Create(ctx context.Context, rootID string) error {
	if rootID == "" {
		return errors.New("empty root session id")
	}
	if s.unavailable != nil {
		return s.unavailable
	}
	if s.sharedRoots {
		return s.forget(ctx, rootID)
	}
	// The database comes first, so a registered tree always has one.
	dir := s.treeDir(rootID)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	conn, err := openTreeDB(ctx, dir)
	if err != nil {
		return err
	}
	if err := conn.Close(); err != nil {
		return err
	}
	tx, err := s.registry.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck
	if _, err := tx.ExecContext(ctx, `INSERT INTO trees(tree_id, created_at) VALUES(?, ?) ON CONFLICT(tree_id) DO NOTHING`,
		rootID, time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		return err
	}
	// The caller has just inserted the session, so an older entry is stale.
	if _, err := tx.ExecContext(ctx, `INSERT INTO session_index(session_id, tree_id) VALUES(?, ?) ON CONFLICT(session_id) DO UPDATE SET tree_id = excluded.tree_id`,
		rootID, rootID); err != nil {
		return err
	}
	return tx.Commit()
}

// AddChild indexes a new child session into the tree of its parent. A child of
// an unindexed parent stays unindexed.
func (s *Store) AddChild(ctx context.Context, sessionID, parentID string) error {
	if s.unavailable != nil {
		return s.unavailable
	}
	tx, err := s.registry.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck
	// Drop what a deleted session of the same id may have left.
	if _, err := tx.ExecContext(ctx, `DELETE FROM session_index WHERE session_id = ?`, sessionID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO session_index(session_id, tree_id) SELECT ?, tree_id FROM session_index WHERE session_id = ?`,
		sessionID, parentID); err != nil {
		return err
	}
	return tx.Commit()
}

// Resolve returns the tree of a session.
func (s *Store) Resolve(ctx context.Context, sessionID string) (string, error) {
	if s.unavailable != nil {
		return "", s.unavailable
	}
	var treeID string
	err := s.registry.QueryRowContext(ctx, `SELECT tree_id FROM session_index WHERE session_id = ?`, sessionID).Scan(&treeID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("%w: %q", ErrUnknownSession, sessionID)
	}
	return treeID, err
}

// Open leases the database of a registered tree; pair it with Release. A
// missing database is an error and is never recreated here.
func (s *Store) Open(ctx context.Context, treeID string) (*sql.DB, error) {
	if s.unavailable != nil {
		return nil, s.unavailable
	}
	var registered string
	if err := s.registry.QueryRowContext(ctx, `SELECT tree_id FROM trees WHERE tree_id = ?`, treeID).Scan(&registered); err != nil {
		return nil, fmt.Errorf("unknown tree %q: %w", treeID, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.clock++
	if e := s.entries[treeID]; e != nil {
		e.refs++
		e.used = s.clock
		return e.db, nil
	}
	if len(s.entries) >= s.maxOpen {
		if err := s.evictLocked(); err != nil {
			return nil, err
		}
	}
	dir := s.treeDir(treeID)
	if _, err := os.Stat(filepath.Join(dir, treeDBName)); err != nil {
		return nil, fmt.Errorf("registered tree %q has no database: %w", treeID, err)
	}
	conn, err := openTreeDB(ctx, dir)
	if err != nil {
		return nil, err
	}
	s.entries[treeID] = &entry{db: conn, refs: 1, used: s.clock}
	return conn, nil
}

// evictLocked closes the least recently used handle that nobody leases.
func (s *Store) evictLocked() error {
	var victim string
	oldest := ^uint64(0)
	for id, e := range s.entries {
		if e.refs == 0 && e.used < oldest {
			victim, oldest = id, e.used
		}
	}
	if victim == "" {
		return errors.New("tree store pool is full; all handles are in use")
	}
	if err := s.entries[victim].db.Close(); err != nil {
		return err
	}
	delete(s.entries, victim)
	return nil
}

// Release returns one Open lease.
func (s *Store) Release(treeID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.entries[treeID]
	if e == nil || e.refs == 0 {
		return errors.New("tree store is not leased")
	}
	e.refs--
	return nil
}

// Close closes every handle and the registry. It refuses while a lease is
// active. A nil Store has nothing to close.
func (s *Store) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range s.entries {
		if e.refs != 0 {
			return ErrInUse
		}
	}
	var errs []error
	for id, e := range s.entries {
		errs = append(errs, e.db.Close())
		delete(s.entries, id)
	}
	if s.registry != nil {
		errs = append(errs, s.registry.Close())
	}
	return errors.Join(errs...)
}
