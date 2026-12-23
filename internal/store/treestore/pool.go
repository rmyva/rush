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

	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/db/migrater"
)

// Conns are the handles of one tree database. Write has a single connection;
// Read is a read-only pool, or Write when that pool cannot be opened.
type Conns struct {
	Write *sql.DB
	Read  *sql.DB
}

func (c Conns) close() error {
	var readErr error
	if c.Read != c.Write {
		readErr = c.Read.Close()
	}
	return errors.Join(db.PdaBatchDrop(c.Write), readErr, c.Write.Close())
}

type entry struct {
	conns Conns
	file  os.FileInfo // of the database when it was opened
	refs  int
	used  uint64
}

func openConns(ctx context.Context, dir string) (Conns, error) {
	writer, err := openTreeDB(ctx, dir)
	if err != nil {
		return Conns{}, err
	}
	reader, err := migrater.OpenReadDB(filepath.Join(dir, treeDBName))
	if err == nil {
		// The result is cached, so the caller's cancellation must not decide it.
		pingCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		err = reader.PingContext(pingCtx)
		cancel()
		if err != nil {
			_ = reader.Close()
		}
	}
	if err != nil {
		slog.Warn("Tree read pool is unavailable, reads serialize with writes", "error", err)
		reader = writer
	}
	return Conns{Write: writer, Read: reader}, nil
}

// Open leases the database of a registered tree; pair it with Release. While
// every handle is leased it waits until one is released or ctx ends. A missing
// database is an error and is never recreated here.
func (s *Store) Open(ctx context.Context, treeID string) (Conns, error) {
	if s.unavailable != nil {
		return Conns{}, s.unavailable
	}
	if s.isClosed() {
		return Conns{}, ErrClosed
	}
	var registered string
	if err := s.registry.QueryRowContext(ctx, `SELECT tree_id FROM trees WHERE tree_id = ?`, treeID).Scan(&registered); err != nil {
		return Conns{}, fmt.Errorf("unknown tree %q: %w", treeID, err)
	}
	for {
		conns, wait, err := s.lease(ctx, treeID)
		if wait == nil {
			return conns, err
		}
		if s.onWait != nil {
			s.onWait()
		}
		select {
		case <-wait:
		case <-ctx.Done():
			return Conns{}, ctx.Err()
		}
	}
}

// lease returns a channel to wait on when the pool has no free handle.
func (s *Store) lease(ctx context.Context, treeID string) (Conns, <-chan struct{}, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return Conns{}, nil, ErrClosed
	}
	s.clock++
	path := filepath.Join(s.treeDir(treeID), treeDBName)
	if e := s.entries[treeID]; e != nil {
		// Another process may have deleted the tree and made it anew.
		if now, err := os.Stat(path); e.refs == 0 && (err != nil || !os.SameFile(e.file, now)) {
			if err := s.closeIdleLocked(treeID); err != nil {
				return Conns{}, nil, err
			}
		}
	}
	if e := s.entries[treeID]; e != nil {
		e.refs++
		e.used = s.clock
		return e.conns, nil, nil
	}
	if len(s.entries) >= s.maxOpen {
		victim := s.idleLocked()
		if victim == "" {
			if s.freed == nil {
				s.freed = make(chan struct{})
			}
			return Conns{}, s.freed, nil
		}
		if err := s.closeIdleLocked(victim); err != nil {
			return Conns{}, nil, err
		}
	}
	dir := s.treeDir(treeID)
	file, err := os.Stat(path)
	if err != nil {
		return Conns{}, nil, fmt.Errorf("registered tree %q has no database: %w", treeID, err)
	}
	open := openConns
	if s.readOnly {
		open = openReadConns
	}
	conns, err := open(ctx, dir)
	if err != nil {
		return Conns{}, nil, err
	}
	s.entries[treeID] = &entry{conns: conns, file: file, refs: 1, used: s.clock}
	return conns, nil, nil
}

// closeIdleLocked drops a pooled tree that nobody leases.
func (s *Store) closeIdleLocked(treeID string) error {
	e := s.entries[treeID]
	if e == nil || e.refs != 0 {
		return nil
	}
	if err := e.conns.close(); err != nil {
		return err
	}
	delete(s.entries, treeID)
	return nil
}

// idleLocked returns the least recently used tree that nobody leases, or "".
func (s *Store) idleLocked() string {
	var victim string
	oldest := ^uint64(0)
	for id, e := range s.entries {
		if e.refs == 0 && e.used < oldest {
			victim, oldest = id, e.used
		}
	}
	return victim
}

// Release returns one Open lease. After the store has closed it does nothing.
func (s *Store) Release(treeID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	e := s.entries[treeID]
	if e == nil || e.refs == 0 {
		return errors.New("tree store is not leased")
	}
	e.refs--
	if e.refs == 0 {
		s.wakeLocked()
	}
	return nil
}

func (s *Store) wakeLocked() {
	if s.freed != nil {
		close(s.freed)
		s.freed = nil
	}
}

func (s *Store) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

// Close closes every handle and the registry. It refuses while a lease is
// active. A nil or closed Store has nothing to close.
func (s *Store) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	for _, e := range s.entries {
		if e.refs != 0 {
			s.mu.Unlock()
			return ErrInUse
		}
	}
	err := s.closeLocked()
	s.mu.Unlock()
	if s.unhook != nil {
		s.unhook()
	}
	return err
}

// forceClose closes despite leases: the data directory is being released.
func (s *Store) forceClose() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	return s.closeLocked()
}

func (s *Store) closeLocked() error {
	s.closed = true
	var errs []error
	for id, e := range s.entries {
		errs = append(errs, e.conns.close())
		delete(s.entries, id)
	}
	if s.registry != nil {
		errs = append(errs, s.registry.Close())
	}
	s.wakeLocked()
	return errors.Join(errs...)
}
