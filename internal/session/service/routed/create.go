package routed

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"

	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db/migrater"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/google/uuid"
)

// A new root session keeps its data in its own tree database.

// errNoBarrier: older builds could not be shut out, so the session stays shared.
var errNoBarrier = errors.New("older builds could not be shut out")

// reserveTree reserves a tree that will hold data, behind the tree fence.
func (s *Service) reserveTree(ctx context.Context, id string) error {
	return s.tree.ReserveTreeRoot(ctx, id, func(ctx context.Context) error {
		if err := migrater.FenceTreelessBuilds(ctx, s.shared.Write); err != nil {
			return fmt.Errorf("%w: %w", errNoBarrier, err)
		}
		return nil
	})
}

func (s *Service) Create(ctx context.Context, title string) (coresession.Session, error) {
	return s.CreateWithOrigin(ctx, title, message.OriginUnspecified)
}

func (s *Service) CreateWithOrigin(ctx context.Context, title string, origin message.Origin) (coresession.Session, error) {
	if s.tree.NewRootsInTrees() {
		id := uuid.New().String()
		err := s.reserveTree(ctx, id)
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
	s.finishDeletes(ctx) // an unfinished one must not hit the new row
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
	case !s.tree.NewRootsInTrees():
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
		if err := s.reserveTree(ctx, id); errors.Is(err, errNoBarrier) {
			slog.Warn("Failed to reserve a tree, creating the session in the shared store", "error", err)
			return s.store.CreateWithIDAndOrigin(ctx, id, title, origin)
		} else if err != nil {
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
	s.finishDeletes(ctx)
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

// A fork of a tree session reads its source, then writes the new session into
// the parent's database or a tree of its own, under one lease at a time. A
// crash leaves the source untouched and at most an empty registered tree.

func (s *Service) ForkSession(ctx context.Context, srcID, title string) (coresession.Session, error) {
	fork, _, err := s.ForkSessionTx(ctx, srcID, coresession.ForkOptions{Title: title})
	if err != nil {
		return coresession.Session{}, err
	}
	coresession.PublishCreated(s.store, fork)
	return fork, nil
}

func (s *Service) ForkSessionTx(ctx context.Context, srcID string, o coresession.ForkOptions) (coresession.Session, int, error) {
	var none coresession.Session
	if s.tree.Unavailable() != nil {
		if err := s.refuse(ctx, srcID, o.NewID, o.ParentID); err != nil {
			return none, 0, err
		}
		return s.store.ForkSessionTx(ctx, srcID, o)
	}
	srcTree, err := s.tree.ResidentTree(ctx, srcID)
	if err != nil {
		return none, 0, err
	}
	parentTree, err := s.tree.ResidentTree(ctx, o.ParentID)
	if err != nil {
		return none, 0, err
	}
	if srcTree == "" && parentTree == "" {
		if err := s.refuseNew(ctx, o.NewID); err != nil {
			return none, 0, err
		}
		return s.store.ForkSessionTx(ctx, srcID, o)
	}

	src, err := read(ctx, s, srcID, func(t store) (coresession.ForkSource, error) {
		return coresession.ReadForkSource(ctx, t, srcID, o.LimitMsgs)
	})
	if err != nil {
		return none, 0, err
	}
	id := o.NewID
	if id == "" {
		id = uuid.New().String()
	}
	inTree := parentTree != "" || o.ParentID == "" && s.tree.NewRootsInTrees()
	if o.NewID != "" {
		s.finishDeletes(ctx)
		// Checked before the registry changes: it must not move a live id.
		home := parentTree
		if home == "" && inTree {
			home = id
		}
		if err := s.requireUnused(ctx, id, home); err != nil {
			return none, 0, err
		}
	}
	switch {
	case !inTree:
		return coresession.WriteFork(ctx, s.store, src, o)
	case parentTree != "":
		if err := s.tree.AddChild(ctx, id, o.ParentID); err != nil {
			return none, 0, fmt.Errorf("refusing new session %q: its tree registry entry could not be written: %w", id, err)
		}
	default:
		if err := s.reserveTree(ctx, id); errors.Is(err, errNoBarrier) {
			slog.Warn("Failed to reserve a tree, forking into the shared store", "error", err)
			return coresession.WriteFork(ctx, s.store, src, o)
		} else if err != nil {
			return none, 0, fmt.Errorf("refusing new session %q: its tree could not be reserved: %w", id, err)
		}
	}
	o.NewID = id
	var fork coresession.Session
	var copied int
	err = s.write(ctx, id, func(t store) error {
		fork, copied, err = coresession.WriteFork(ctx, t, src, o)
		return err
	})
	return fork, copied, err
}

// requireUnused refuses an id taken in shared, or indexed in a tree other than
// home ("" for a fork that goes to shared).
func (s *Service) requireUnused(ctx context.Context, id, home string) error {
	var one int
	err := s.shared.Write.QueryRowContext(ctx, `SELECT 1 FROM sessions WHERE id = ?`, id).Scan(&one)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("look up session %q: %w", id, err)
	}
	treeID, treeErr := s.tree.ResidentTree(ctx, id)
	if treeErr != nil {
		return treeErr
	}
	if err == nil && home != "" || treeID != "" && treeID != home {
		return fmt.Errorf("create forked session: session %q already exists", id)
	}
	return nil
}
