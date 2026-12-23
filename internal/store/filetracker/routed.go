package filetracker

import (
	"context"
	"database/sql"
	"log/slog"
	"time"

	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
)

// routedService sends each call to the database holding the session.
type routedService struct {
	*service
	tree   *treestore.Store
	shared treestore.Conns
}

// Routed makes svc keep a tree session's reads in its tree database. Without
// the tree data switch svc is unchanged.
func Routed(svc Service, tree *treestore.Store, write, read *sql.DB) Service {
	s, ok := svc.(*service)
	if !ok || !tree.Reserving() {
		return svc
	}
	if read == nil {
		read = write
	}
	return &routedService{service: s, tree: tree, shared: treestore.Conns{Write: write, Read: read}}
}

type router func(context.Context, string, treestore.Conns) (treestore.Conns, func(), error)

// on returns the service of sessionID's database; call release once done.
func (r *routedService) on(ctx context.Context, sessionID string, route router) (*service, func(), error) {
	conns, release, err := route(ctx, sessionID, r.shared)
	if err != nil {
		return nil, nil, err
	}
	if conns.Write == r.shared.Write {
		return r.service, release, nil
	}
	return &service{q: db.New(conns.Write)}, release, nil
}

func (r *routedService) RecordRead(ctx context.Context, sessionID, path string) {
	s, release, err := r.on(ctx, sessionID, r.tree.Route)
	if err != nil {
		slog.Error("Error recording file read", "error", err, "file", path)
		return
	}
	defer release()
	s.RecordRead(ctx, sessionID, path)
}

func (r *routedService) LastReadTime(ctx context.Context, sessionID, path string) time.Time {
	s, release, err := r.on(ctx, sessionID, r.tree.RouteRead)
	if err != nil {
		slog.Error("Error reading the last file read", "error", err, "file", path)
		return time.Time{}
	}
	defer release()
	return s.LastReadTime(ctx, sessionID, path)
}

func (r *routedService) ListReadFiles(ctx context.Context, sessionID string) ([]string, error) {
	s, release, err := r.on(ctx, sessionID, r.tree.RouteRead)
	if err != nil {
		return nil, err
	}
	defer release()
	return s.ListReadFiles(ctx, sessionID)
}
