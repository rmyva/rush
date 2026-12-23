package routed

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db/migrater"
)

// NewBatchCommitHook is sessionbatch.NewBatchCommitHook writing each root's
// rows to the database of its owner: one transaction per database, in tree id
// order, shared first. A failure faults the Runner as any hook error does.
func NewBatchCommitHook(store *BatchStore, id coresession.BatchCommitIdentity) func(context.Context, jobbatch.Transition) error {
	if store == nil || !store.tree.Reserving() {
		return sessionbatch.NewBatchCommitHook(store.Unrouted(), id)
	}
	// Commits are serialized by the Runner.
	closing := false
	return func(ctx context.Context, t jobbatch.Transition) error {
		parts, err := store.byTree(ctx, id, t)
		if err != nil {
			return err
		}
		for _, treeID := range slices.Sorted(maps.Keys(parts)) {
			if err := store.commit(ctx, id, treeID, closing, parts[treeID]); err != nil {
				return err
			}
		}
		if t.Event.Type == jobbatch.EventHostClosing {
			closing = true
		}
		return nil
	}
}

func (s *BatchStore) commit(ctx context.Context, id coresession.BatchCommitIdentity, treeID string, closing bool, t jobbatch.Transition) error {
	if treeID == "" {
		active, err := coresession.BatchFinalizationIdentityFromContext(ctx, id)
		if err != nil {
			return err
		}
		return sessionbatch.BatchCommitTransition(ctx, s.BatchStore, active, closing, t)
	}
	conns, release, err := s.tree.Lease(ctx, treeID)
	if err != nil {
		return err
	}
	defer release()
	// The installed finalization binding names the shared writer.
	bound, err := coresession.BatchIdentityOn(id, conns.Write, conns.Read)
	if err != nil {
		return err
	}
	active, err := coresession.BatchFinalizationIdentityFromContext(ctx, bound)
	if err != nil {
		return err
	}
	return sessionbatch.BatchCommitTransition(ctx, s.at(conns), active, closing, t)
}

// byTree cuts a transition by the tree of each root; "" is the shared store,
// which also takes a transition without roots.
func (s *BatchStore) byTree(ctx context.Context, id coresession.BatchCommitIdentity, t jobbatch.Transition) (map[string]jobbatch.Transition, error) {
	if t.Event.Type == jobbatch.EventSubmit {
		owner := id.Owner
		if id.OwnerFor != nil {
			if resolved := id.OwnerFor(t.Event.Spec); resolved != "" {
				owner = resolved
			}
		}
		treeID, err := s.tree.ResidentTree(ctx, owner)
		if err != nil {
			return nil, err
		}
		if treeID != "" {
			// A durable root shuts older builds out before its tree holds it.
			if t.Event.Stamp != nil {
				if _, err := s.shared.Write.ExecContext(ctx, migrater.FenceOlderWritersSQL); err != nil {
					return nil, fmt.Errorf("fence older writers: %w", err)
				}
			}
			if err := s.tree.AddRoot(ctx, string(t.Event.Root), treeID); err != nil {
				return nil, err
			}
		}
		return map[string]jobbatch.Transition{treeID: t}, nil
	}
	of := map[jobbatch.ID]string{}
	used := map[string]bool{}
	for _, root := range transitionRoots(t) {
		if _, ok := of[root]; ok {
			continue
		}
		treeID, err := s.tree.RootTree(ctx, string(root))
		if err != nil {
			return nil, err
		}
		of[root], used[treeID] = treeID, true
	}
	if len(used) <= 1 {
		for treeID := range used {
			return map[string]jobbatch.Transition{treeID: t}, nil
		}
		return map[string]jobbatch.Transition{"": t}, nil
	}
	out := make(map[string]jobbatch.Transition, len(used))
	for treeID := range used {
		mine := func(root jobbatch.ID) bool { return of[root] == treeID }
		part := t
		part.Changed = keep(t.Changed, func(v jobbatch.NodeView) bool { return mine(v.Root) })
		part.Notices = keep(t.Notices, func(v jobbatch.Notice) bool { return mine(v.Root) })
		part.Park = keep(t.Park, func(v jobbatch.ParkRecord) bool { return mine(v.Root) })
		part.Logic.Definitions = keep(t.Logic.Definitions, func(v jobbatch.LogicDefinitionRecord) bool { return mine(v.Root) })
		part.Logic.Decisions = keep(t.Logic.Decisions, func(v jobbatch.LogicDecisionRecord) bool { return mine(v.Root) })
		part.Logic.Created = keep(t.Logic.Created, func(v jobbatch.LogicCreatedNode) bool { return mine(v.Root) })
		part.Logic.AddRoots = keep(t.Logic.AddRoots, func(v jobbatch.LogicCreatedNode) bool { return mine(v.Root) })
		out[treeID] = part
	}
	return out, nil
}

func transitionRoots(t jobbatch.Transition) []jobbatch.ID {
	var out []jobbatch.ID
	for _, v := range t.Changed {
		out = append(out, v.Root)
	}
	for _, v := range t.Notices {
		out = append(out, v.Root)
	}
	for _, v := range t.Park {
		out = append(out, v.Root)
	}
	for _, v := range t.Logic.Definitions {
		out = append(out, v.Root)
	}
	for _, v := range t.Logic.Decisions {
		out = append(out, v.Root)
	}
	for _, v := range t.Logic.Created {
		out = append(out, v.Root)
	}
	for _, v := range t.Logic.AddRoots {
		out = append(out, v.Root)
	}
	return out
}

func keep[T any](list []T, ok func(T) bool) []T {
	var out []T
	for _, v := range list {
		if ok(v) {
			out = append(out, v)
		}
	}
	return out
}
