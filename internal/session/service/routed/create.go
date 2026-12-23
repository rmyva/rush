package routed

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"

	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/google/uuid"
)

// A new root session keeps its data in its own tree database.

type sharedRootKey struct{}

// SharedRoot keeps a root created under ctx in the shared store: it owns batch
// work, which is not routed to trees yet.
func SharedRoot(ctx context.Context) context.Context {
	return context.WithValue(ctx, sharedRootKey{}, true)
}

func (s *Service) newRootInTree(ctx context.Context) bool {
	return s.tree.NewRootsInTrees() && ctx.Value(sharedRootKey{}) == nil
}

func (s *Service) Create(ctx context.Context, title string) (coresession.Session, error) {
	return s.CreateWithOrigin(ctx, title, message.OriginUnspecified)
}

func (s *Service) CreateWithOrigin(ctx context.Context, title string, origin message.Origin) (coresession.Session, error) {
	if s.newRootInTree(ctx) {
		id := uuid.New().String()
		err := s.tree.ReserveTreeRoot(ctx, id)
		if err == nil {
			return s.insertInTree(ctx, id, title, origin)
		}
		slog.Warn("Failed to reserve a tree, creating the session in the shared store", "error", err)
	}
	return s.store.CreateWithOrigin(ctx, title, origin)
}

func (s *Service) CreateWithID(ctx context.Context, id, title string) (coresession.Session, error) {
	return s.CreateWithIDAndOrigin(ctx, id, title, message.OriginUnspecified)
}

func (s *Service) CreateWithIDAndOrigin(ctx context.Context, id, title string, origin message.Origin) (coresession.Session, error) {
	var none coresession.Session
	// The service itself refuses an unknown id without a usable registry.
	if s.tree.Unavailable() != nil {
		return s.store.CreateWithIDAndOrigin(ctx, id, title, origin)
	}
	resident, err := s.tree.TreeResident(ctx, id)
	if err != nil {
		return none, err
	}
	switch {
	case resident:
		// Only a tree's own root may be inserted again (a retry or a race).
		treeID, err := s.tree.Resolve(ctx, id)
		if err != nil {
			return none, err
		}
		if treeID != id || !s.tree.NewRootsInTrees() {
			return none, fmt.Errorf("session %q: %w", id, treestore.ErrNotRouted)
		}
	case !s.newRootInTree(ctx):
		return s.store.CreateWithIDAndOrigin(ctx, id, title, origin)
	default:
		var one int
		err := s.shared.Write.QueryRowContext(ctx, `SELECT 1 FROM sessions WHERE id = ?`, id).Scan(&one)
		if err == nil {
			return s.store.CreateWithIDAndOrigin(ctx, id, title, origin)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return none, fmt.Errorf("look up session %q: %w", id, err)
		}
		if err := s.tree.ReserveTreeRoot(ctx, id); err != nil {
			return none, fmt.Errorf("refusing new session %q: its tree could not be reserved: %w", id, err)
		}
	}
	return s.insertInTree(ctx, id, title, origin)
}

func (s *Service) insertInTree(ctx context.Context, id, title string, origin message.Origin) (coresession.Session, error) {
	svc, release, err := s.onWrite(ctx, id)
	if err != nil {
		return coresession.Session{}, err
	}
	defer release()
	return svc.CreateWithIDAndOrigin(ctx, id, title, origin)
}

// A child session is created in its parent's database.

func (s *Service) CreateTaskSession(ctx context.Context, toolCallID, parentID, title string) (coresession.Session, error) {
	return s.createChild(ctx, toolCallID, parentID, func(t store) (coresession.Session, error) {
		return t.CreateTaskSession(ctx, toolCallID, parentID, title)
	})
}

func (s *Service) CreateTaskSessionWithAgentDepth(ctx context.Context, callID, parentID, title string, remaining int) (coresession.Session, error) {
	return s.createChild(ctx, callID, parentID, func(t store) (coresession.Session, error) {
		return t.CreateTaskSessionWithAgentDepth(ctx, callID, parentID, title, remaining)
	})
}

func (s *Service) createChild(ctx context.Context, id, parentID string, create func(store) (coresession.Session, error)) (coresession.Session, error) {
	var none coresession.Session
	resident := false
	if s.tree.Unavailable() == nil {
		var err error
		if resident, err = s.tree.TreeResident(ctx, parentID); err != nil {
			return none, err
		}
	}
	if !resident {
		if err := s.refuseNew(ctx, id); err != nil {
			return none, err
		}
		return create(s.store)
	}
	// Indexed before the row: an unindexed row in a tree is never found.
	if err := s.tree.AddChild(ctx, id, parentID); err != nil {
		return none, fmt.Errorf("refusing new session %q: its tree registry entry could not be written: %w", id, err)
	}
	svc, release, err := s.onWrite(ctx, parentID)
	if err != nil {
		return none, err
	}
	defer release()
	return create(svc)
}
