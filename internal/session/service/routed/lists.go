package routed

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"slices"

	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
)

// List merges shared and tree roots. With a tree that cannot be read it returns
// the rest together with a *treestore.UnreadableError.
func (s *Service) List(ctx context.Context) ([]coresession.Session, error) {
	shared, err := s.store.List(ctx)
	if err != nil {
		return nil, err
	}
	return s.addTreeRoots(ctx, shared)
}

// ListAll is List plus shared children; tree children are not listed yet.
func (s *Service) ListAll(ctx context.Context) ([]coresession.Session, error) {
	shared, err := s.store.ListAll(ctx)
	if err != nil {
		return nil, err
	}
	return s.addTreeRoots(ctx, shared)
}

// GetLast picks the most recently active root anywhere. An unreadable tree
// fails it: that tree may hold the newest one.
func (s *Service) GetLast(ctx context.Context) (coresession.Session, error) {
	var last coresession.Session
	var active int64
	found := false
	consider := func(svc store) error {
		candidate, err := svc.GetLast(ctx)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		at, err := svc.SubtreeUpdatedAt(ctx, candidate.ID)
		if err != nil {
			return err
		}
		if !found || at > active {
			last, active, found = candidate, at, true
		}
		return nil
	}
	if err := consider(s.store); err != nil {
		return coresession.Session{}, err
	}
	if err := s.eachTree(ctx, consider); err != nil {
		return coresession.Session{}, err
	}
	if !found {
		return coresession.Session{}, sql.ErrNoRows
	}
	return last, nil
}

func (s *Service) eachTree(ctx context.Context, f func(store) error) error {
	return s.tree.ReadTrees(ctx, func(conns treestore.Conns) error {
		return f(coresession.OnHandles(s.store, conns.Write, conns.Read).(store))
	})
}

func (s *Service) addTreeRoots(ctx context.Context, out []coresession.Session) ([]coresession.Session, error) {
	err := s.eachTree(ctx, func(t store) error {
		roots, err := t.List(ctx)
		out = append(out, roots...)
		return err
	})
	if err != nil && !treestore.IsUnreadable(err) {
		return nil, err
	}
	slices.SortStableFunc(out, func(a, b coresession.Session) int { return cmp.Compare(b.UpdatedAt, a.UpdatedAt) })
	return out, err
}
