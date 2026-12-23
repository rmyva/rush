package routed

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"slices"

	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
)

// List merges shared and tree roots. With a tree that cannot be read it returns
// the rest together with a *treestore.UnreadableError.
func (s *Service) List(ctx context.Context) ([]coresession.Session, error) {
	shared, err := s.store.List(ctx)
	if err != nil {
		return nil, err
	}
	return s.addTrees(ctx, shared, store.List)
}

// ListAll is List plus the child sessions.
func (s *Service) ListAll(ctx context.Context) ([]coresession.Session, error) {
	shared, err := s.store.ListAll(ctx)
	if err != nil {
		return nil, err
	}
	return s.addTrees(ctx, shared, store.ListAll)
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

func (s *Service) addTrees(ctx context.Context, out []coresession.Session, list func(store, context.Context) ([]coresession.Session, error)) ([]coresession.Session, error) {
	err := s.eachTree(ctx, func(t store) error {
		part, err := list(t, ctx)
		out = append(out, part...)
		return err
	})
	if err != nil && !treestore.IsUnreadable(err) {
		return nil, err
	}
	slices.SortStableFunc(out, func(a, b coresession.Session) int { return cmp.Compare(b.UpdatedAt, a.UpdatedAt) })
	return out, err
}

// ReadableSessions drops from ids the tree sessions whose database cannot be
// read and names them, so a reader of many sessions can go on; sessions is a
// Service.
func ReadableSessions(ctx context.Context, sessions any, ids []string) ([]string, map[string]bool) {
	tree := treesOf(sessions)
	if tree == nil || tree.Unavailable() != nil {
		return ids, nil
	}
	readable := make([]string, 0, len(ids))
	broken := map[string]bool{}
	for _, id := range ids {
		if err := readSession(ctx, tree, id); err != nil {
			slog.Warn("Tree session cannot be read", "session_id", id, "error", err)
			broken[id] = true
			continue
		}
		readable = append(readable, id)
	}
	return readable, broken
}

// readSession queries the tree of a tree session: opening alone may read nothing.
func readSession(ctx context.Context, tree *treestore.Store, id string) error {
	// The zero shared handles come back for a shared session.
	conns, release, err := tree.Route(ctx, id, treestore.Conns{})
	if err != nil {
		return err
	}
	defer release()
	if conns.Read == nil {
		return nil
	}
	var found bool
	return conns.Read.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sessions WHERE id = ?)`, id).Scan(&found)
}

// SessionEndReasonRows reads ended_reason of ids from the databases holding
// them; sessions is a Service.
func SessionEndReasonRows(ctx context.Context, sessions any, shared *db.Queries, ids []string) ([]db.ListSessionEndReasonsForIDsRow, error) {
	rows, err := shared.ListSessionEndReasonsForIDs(ctx, ids)
	if err != nil || treesOf(sessions) == nil {
		return rows, err
	}
	for _, id := range ids {
		// A nil fallback leaves q nil for a shared session, already read above.
		q, release, err := BatchQueries(ctx, sessions, id, nil)
		if err != nil {
			return nil, err
		}
		if q != nil {
			var part []db.ListSessionEndReasonsForIDsRow
			part, err = q.ListSessionEndReasonsForIDs(ctx, []string{id})
			rows = append(rows, part...)
		}
		release()
		if err != nil {
			return nil, err
		}
	}
	return rows, nil
}
