package treestore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// UnreadableError reports tree sessions missing from a cross-tree read.
type UnreadableError struct {
	Sessions []string // empty when the registry itself cannot be used
	Err      error
}

func (e *UnreadableError) Error() string {
	if len(e.Sessions) == 0 {
		return fmt.Sprintf("tree sessions cannot be listed: %v", e.Err)
	}
	return fmt.Sprintf("tree session(s) %s cannot be read: %v", strings.Join(e.Sessions, ", "), e.Err)
}

func (e *UnreadableError) Unwrap() error { return e.Err }

// IsUnreadable reports that a result lacks only the trees named by err.
func IsUnreadable(err error) bool {
	var unreadable *UnreadableError
	return errors.As(err, &unreadable)
}

// ReadTrees calls read for every tree holding session data, one lease at a
// time. It reads past a tree that fails and reports it in an *UnreadableError.
func (s *Store) ReadTrees(ctx context.Context, read func(Conns) error) error {
	_, err := s.ReadTreesAfter(ctx, "", read)
	return err
}

// ReadTreesAfter is ReadTrees starting past the tree after and wrapping around,
// so callers with a deadline reach every tree over several calls. next is the
// last tree visited, or after if none was.
func (s *Store) ReadTreesAfter(ctx context.Context, after string, read func(Conns) error) (next string, err error) {
	if !s.Reserving() {
		return after, nil
	}
	if s.unavailable != nil {
		return after, &UnreadableError{Err: s.unavailable}
	}
	roots, err := s.treeRoots(ctx)
	if err != nil {
		return after, &UnreadableError{Err: err}
	}
	start, found := slices.BinarySearch(roots, after)
	if found {
		start++
	}
	next = after
	var failed []string
	var errs []error
	for i := range roots {
		if err := ctx.Err(); err != nil {
			return next, err
		}
		id := roots[(start+i)%len(roots)]
		err := s.readTree(ctx, id, read)
		next = id
		if err != nil {
			if ctx.Err() != nil {
				return next, ctx.Err()
			}
			failed, errs = append(failed, id), append(errs, err)
		}
	}
	if len(failed) == 0 {
		return next, nil
	}
	return next, &UnreadableError{Sessions: failed, Err: errors.Join(errs...)}
}

// ReadTreesInTurn is ReadTreesAfter continuing where the previous call of this
// Store stopped.
func (s *Store) ReadTreesInTurn(ctx context.Context, read func(Conns) error) error {
	s.mu.Lock()
	after := s.turn
	s.mu.Unlock()
	next, err := s.ReadTreesAfter(ctx, after, read)
	s.mu.Lock()
	s.turn = next
	s.mu.Unlock()
	return err
}

func (s *Store) readTree(ctx context.Context, treeID string, read func(Conns) error) error {
	conns, err := s.Open(ctx, treeID)
	if err != nil {
		return err
	}
	return errors.Join(read(conns), s.Release(treeID))
}

// treeRoots returns the roots whose session data is in their tree database.
func (s *Store) treeRoots(ctx context.Context) ([]string, error) {
	rows, err := s.registry.QueryContext(ctx, `SELECT tree_id FROM trees WHERE residency = ? ORDER BY tree_id`, ResidencyTree)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var roots []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		roots = append(roots, id)
	}
	return roots, rows.Err()
}
