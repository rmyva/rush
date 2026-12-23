package routed

import (
	"context"
	"database/sql"
	"maps"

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
