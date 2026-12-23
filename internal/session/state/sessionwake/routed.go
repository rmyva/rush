package sessionwake

import (
	"context"
	"database/sql"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
)

// The schedules of a tree session are in its database, named by the tree's
// wake work pointer. FireOccurrence has only a schedule id: it goes where this
// process claimed it.

// treeBudget bounds one tree within a scheduler scan.
const treeBudget = 2 * time.Second

type route struct {
	tree *treestore.Store
	rows sync.Map      // claimed schedule id -> owner
	turn atomic.Uint32 // rotates the tree a scan starts at
}

// Routed makes s keep a tree session's schedules in its tree database. It
// changes and returns s.
func (s *WakeScheduleStore) Routed(tree *treestore.Store) *WakeScheduleStore {
	if tree.Reserving() {
		s.route = &route{tree: tree}
	}
	return s
}

// onHandles is s bound to one tree database, unrouted.
func (s *WakeScheduleStore) onHandles(conn *sql.DB) *WakeScheduleStore {
	c := *s
	c.sqlDB, c.q, c.route = conn, db.New(conn), nil
	return &c
}

// on returns the store holding owner's schedules; call release once done.
func (s *WakeScheduleStore) on(ctx context.Context, owner string) (*WakeScheduleStore, func(), error) {
	if s.route == nil {
		return s, func() {}, nil
	}
	conns, release, err := s.route.tree.Route(ctx, owner, treestore.Conns{Write: s.sqlDB, Read: s.sqlDB})
	if err != nil {
		return nil, nil, err
	}
	if conns.Write == s.sqlDB {
		return s, release, nil
	}
	return s.onHandles(conns.Write), release, nil
}

// addWork runs a write that leaves an active schedule, under the tree's pointer.
func (s *WakeScheduleStore) addWork(ctx context.Context, owner string, f func(*WakeScheduleStore) error) error {
	write := func() error {
		t, release, err := s.on(ctx, owner)
		if err != nil {
			return err
		}
		defer release()
		return f(t)
	}
	if s.route == nil {
		return write()
	}
	treeID, err := s.route.tree.ResidentTree(ctx, owner)
	if err != nil {
		return err
	}
	if treeID == "" {
		return write()
	}
	return s.route.tree.WithWork(ctx, treeID, treestore.WorkWake, write)
}

// endWork runs a write that may end owner's last schedule, then settles.
func (s *WakeScheduleStore) endWork(ctx context.Context, owner string, f func(*WakeScheduleStore) error) error {
	t, release, err := s.on(ctx, owner)
	if err != nil {
		return err
	}
	err = f(t)
	release()
	if err != nil || s.route == nil {
		return err
	}
	treeID, lookup := s.route.tree.ResidentTree(ctx, owner)
	if lookup != nil {
		slog.Warn("Failed to find the tree of a session", "session_id", owner, "error", lookup)
	}
	if treeID != "" {
		s.settle(ctx, treeID)
	}
	return nil
}

// settle drops the pointer once no schedule is active; take it holding no
// lease. A failure only keeps the pointer for the next scan.
func (s *WakeScheduleStore) settle(ctx context.Context, treeID string) {
	err := s.route.tree.SettleWork(ctx, treeID, treestore.WorkWake, func(c treestore.Conns) (bool, error) {
		return hasActive(ctx, c)
	})
	if err != nil {
		slog.Warn("Failed to settle tree work", "tree_id", treeID, "kind", treestore.WorkWake, "error", err)
	}
}

func hasActive(ctx context.Context, c treestore.Conns) (active bool, err error) {
	err = c.Read.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM wake_schedules WHERE state = 'active')`).Scan(&active)
	return active, err
}

// eachTree runs f on the trees pointed at for wakes, one lease at a time,
// starting elsewhere each call. A tree that fails is skipped.
func (s *WakeScheduleStore) eachTree(ctx context.Context, f func(context.Context, *WakeScheduleStore) error) {
	if s.route == nil || s.route.tree.Unavailable() != nil {
		return
	}
	trees, err := s.route.tree.WorkTrees(ctx, treestore.WorkWake)
	if err != nil {
		slog.Warn("Failed to list trees with work", "kind", treestore.WorkWake, "error", err)
		return
	}
	start := int(s.route.turn.Add(1))
	for i := range trees {
		if ctx.Err() != nil {
			return
		}
		treeID := trees[(start+i)%len(trees)]
		active, err := s.visit(ctx, treeID, f)
		switch {
		case err != nil:
			slog.Warn("Skipping a tree with work", "tree_id", treeID, "kind", treestore.WorkWake, "error", err)
		case !active:
			s.settle(ctx, treeID)
		}
	}
}

func (s *WakeScheduleStore) visit(ctx context.Context, treeID string, f func(context.Context, *WakeScheduleStore) error) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, treeBudget)
	defer cancel()
	conns, release, err := s.route.tree.Lease(ctx, treeID)
	if err != nil {
		return false, err
	}
	defer release()
	if err := f(ctx, s.onHandles(conns.Write)); err != nil {
		return false, err
	}
	return hasActive(ctx, conns)
}
