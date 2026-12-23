package history

import (
	"context"
	"database/sql"

	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
)

// routedService sends each call naming a session to the database holding it.
// Get and Delete name a file id only and stay on shared, where the id of a tree
// file is not found.
type routedService struct {
	*service
	tree   *treestore.Store
	shared treestore.Conns
}

// Routed makes svc keep a tree session's file versions in its tree database.
// Without the tree data switch svc is unchanged.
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
	return &service{Broker: r.Broker, q: db.New(conns.Write), db: conns.Write}, release, nil
}

func (r *routedService) Create(ctx context.Context, sessionID, path, content string) (File, error) {
	s, release, err := r.on(ctx, sessionID, r.tree.Route)
	if err != nil {
		return File{}, err
	}
	defer release()
	return s.Create(ctx, sessionID, path, content)
}

func (r *routedService) CreateVersion(ctx context.Context, sessionID, path, content string) (File, error) {
	s, release, err := r.on(ctx, sessionID, r.tree.Route)
	if err != nil {
		return File{}, err
	}
	defer release()
	return s.CreateVersion(ctx, sessionID, path, content)
}

func (r *routedService) GetByPathAndSession(ctx context.Context, path, sessionID string) (File, error) {
	s, release, err := r.on(ctx, sessionID, r.tree.RouteRead)
	if err != nil {
		return File{}, err
	}
	defer release()
	return s.GetByPathAndSession(ctx, path, sessionID)
}

func (r *routedService) ListBySession(ctx context.Context, sessionID string) ([]File, error) {
	s, release, err := r.on(ctx, sessionID, r.tree.RouteRead)
	if err != nil {
		return nil, err
	}
	defer release()
	return s.ListBySession(ctx, sessionID)
}

func (r *routedService) ListLatestSessionFiles(ctx context.Context, sessionID string) ([]File, error) {
	s, release, err := r.on(ctx, sessionID, r.tree.RouteRead)
	if err != nil {
		return nil, err
	}
	defer release()
	return s.ListLatestSessionFiles(ctx, sessionID)
}

func (r *routedService) DeleteSessionFiles(ctx context.Context, sessionID string) error {
	s, release, err := r.on(ctx, sessionID, r.tree.Route)
	if err != nil {
		return err
	}
	defer release()
	return s.DeleteSessionFiles(ctx, sessionID)
}
