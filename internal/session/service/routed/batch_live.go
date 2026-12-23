package routed

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"time"

	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatchread"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
)

// RouteLiveReader makes r's live reads take each tree session from its tree
// database. It changes and returns r.
func RouteLiveReader(r *sessionbatchread.BatchLiveReader, sessions any) *sessionbatchread.BatchLiveReader {
	tree := treesOf(sessions)
	if r == nil || tree == nil {
		return r
	}
	r.SplitLevel = func(ctx context.Context, ref sessionbatchread.BatchLiveRef, nodeID string) sessionbatchread.BatchLevelResult {
		one := *r
		one.Split, one.SplitLevel = nil, nil
		if tree.Unavailable() != nil {
			return one.BatchLevel(ctx, ref, nodeID)
		}
		conns, release, err := tree.Route(ctx, ref.OwnerSessionID, treestore.Conns{})
		if err != nil {
			return sessionbatchread.BatchLevelResult{Ref: ref, Err: err}
		}
		defer release()
		if conns.Write != nil {
			one.Source = db.New(conns.Read)
		}
		return one.BatchLevel(ctx, ref, nodeID)
	}
	r.Split = func(ctx context.Context, owners []string) map[string]sessionbatchread.BatchLiveResult {
		unrouted := *r
		unrouted.Split, unrouted.SplitLevel = nil, nil
		if tree.Unavailable() != nil {
			return unrouted.BatchLiveForSessions(ctx, owners)
		}
		out := make(map[string]sessionbatchread.BatchLiveResult, len(owners))
		var shared []string
		for _, owner := range owners {
			if owner == "" {
				continue
			}
			// The zero shared handles come back for a shared session.
			conns, release, err := tree.Route(ctx, owner, treestore.Conns{})
			if err != nil {
				out[owner] = sessionbatchread.BatchLiveResult{Err: err}
				continue
			}
			if conns.Write == nil {
				release()
				shared = append(shared, owner)
				continue
			}
			one := unrouted
			one.Source = db.New(conns.Read)
			if one.TxStarter != nil {
				one.TxStarter = conns.Write
			}
			maps.Copy(out, one.BatchLiveForSessions(ctx, []string{owner}))
			release()
		}
		if len(shared) > 0 {
			maps.Copy(out, unrouted.BatchLiveForSessions(ctx, shared))
		}
		return out
	}
	return r
}

// BatchQueries returns the Queries reading sessionID's batch rows: shared, or
// those of its tree. Call release once done.
func BatchQueries(ctx context.Context, sessions any, sessionID string, shared *db.Queries) (*db.Queries, func(), error) {
	tree := treesOf(sessions)
	if tree == nil || tree.Unavailable() != nil {
		return shared, func() {}, nil
	}
	conns, release, err := tree.Route(ctx, sessionID, treestore.Conns{})
	if err != nil {
		return nil, nil, err
	}
	if conns.Write == nil {
		return shared, release, nil
	}
	return db.New(conns.Read), release, nil
}

// SessionDriverRows returns the driver markers of shared and of every readable
// tree; sessions is a Service.
func SessionDriverRows(ctx context.Context, sessions any, shared *db.Queries) ([]db.SessionDriver, error) {
	rows, err := shared.ListSessionDrivers(ctx)
	tree := treesOf(sessions)
	if err != nil || tree == nil {
		return rows, err
	}
	err = tree.ReadTrees(ctx, func(conns treestore.Conns) error {
		part, err := db.New(conns.Read).ListSessionDrivers(ctx)
		rows = append(rows, part...)
		return err
	})
	if err != nil && !treestore.IsUnreadable(err) {
		return nil, err
	}
	return rows, nil
}

// SessionHandles returns write and read, or those of the tree holding
// sessionID. Call release once done.
func SessionHandles(ctx context.Context, sessions any, sessionID string, write, read *sql.DB) (*sql.DB, *sql.DB, func(), error) {
	conns, release, err := treesOf(sessions).Route(ctx, sessionID, treestore.Conns{Write: write, Read: read})
	if err != nil {
		return nil, nil, nil, err
	}
	return conns.Write, conns.Read, release, nil
}

// EachTreeWriter runs f on the writer of every readable tree.
func EachTreeWriter(ctx context.Context, sessions any, f func(*sql.DB) error) error {
	tree := treesOf(sessions)
	if tree == nil {
		return nil
	}
	return tree.ReadTrees(ctx, func(conns treestore.Conns) error { return f(conns.Write) })
}

// EachTreeWriterAfter is EachTreeWriter rotating past the tree after; see
// treestore.ReadTreesAfter.
func EachTreeWriterAfter(ctx context.Context, sessions any, after string, f func(*sql.DB) error) (string, error) {
	tree := treesOf(sessions)
	if tree == nil {
		return after, nil
	}
	return tree.ReadTreesAfter(ctx, after, func(conns treestore.Conns) error { return f(conns.Write) })
}

// RetentionStore is the periodic purge of finished batch work.
type RetentionStore interface {
	BatchPurgeExpiredWithin(ctx context.Context, cutoff int64, budget time.Duration) (int64, error)
}

// Retention is shared, followed by every tree in turn; a nil shared stays nil.
func Retention(shared *BatchStore, sessions any) RetentionStore {
	tree := treesOf(sessions)
	if tree == nil || shared == nil {
		return shared
	}
	return retention{shared: shared, tree: tree}
}

type retention struct {
	shared *BatchStore
	tree   *treestore.Store
}

// The trees have their own budget: a shared backlog must not starve them.
func (r retention) BatchPurgeExpiredWithin(ctx context.Context, cutoff int64, budget time.Duration) (int64, error) {
	total, sharedErr := r.shared.BatchPurgeExpiredWithin(ctx, cutoff, budget)
	if budget > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, budget)
		defer cancel()
	}
	err := r.tree.ReadTreesInTurn(ctx, func(conns treestore.Conns) error {
		n, err := purgeTree(ctx, r.tree, conns, func(t *BatchStore) (int64, error) {
			return t.BatchPurgeExpiredWithin(ctx, cutoff, budget)
		})
		total += n
		return err
	})
	return total, errors.Join(sharedErr, err)
}

// PurgeEachTree runs purge on the batch store of every readable tree and sums
// its results.
func PurgeEachTree(ctx context.Context, sessions any, purge func(*BatchStore) (int64, error)) (int64, error) {
	tree := treesOf(sessions)
	if tree == nil {
		return 0, nil
	}
	var total int64
	err := tree.ReadTrees(ctx, func(conns treestore.Conns) error {
		n, err := purgeTree(ctx, tree, conns, purge)
		total += n
		return err
	})
	return total, err
}

// purgeTree drops the index entries of the roots purge removed from one tree.
// Only roots seen before the purge: an entry is written before its rows.
func purgeTree(ctx context.Context, tree *treestore.Store, conns treestore.Conns, purge func(*BatchStore) (int64, error)) (int64, error) {
	before, err := treeBatchRoots(ctx, conns.Read)
	if err != nil {
		return 0, err
	}
	n, purgeErr := purge(NewBatchStore(conns.Write, conns.Read))
	if n == 0 {
		return 0, purgeErr
	}
	ctx = context.WithoutCancel(ctx)
	after, err := treeBatchRoots(ctx, conns.Read)
	if err != nil {
		return n, errors.Join(purgeErr, err)
	}
	for root := range before {
		if !after[root] {
			purgeErr = errors.Join(purgeErr, tree.DropRoot(ctx, root))
		}
	}
	return n, purgeErr
}

func treeBatchRoots(ctx context.Context, conn *sql.DB) (map[string]bool, error) {
	rows, err := conn.QueryContext(ctx, `SELECT root_id FROM batch_nodes WHERE node_id = root_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]bool{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out[id] = true
	}
	return out, rows.Err()
}
