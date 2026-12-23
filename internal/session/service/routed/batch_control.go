package routed

import (
	"context"
	"sync"

	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
)

func (s *BatchStore) CreateControl(ctx context.Context, owner, host, root, node string) (db.BatchControlRequest, error) {
	return onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (db.BatchControlRequest, error) {
		return t.CreateControl(ctx, owner, host, root, node)
	})
}

func (s *BatchStore) AnswerControl(ctx context.Context, p db.AnswerBatchControlRequestParams) error {
	_, err := onOwner(ctx, s, p.OwnerSessionID, func(t *sessionbatch.BatchStore, _ treestore.Conns) (struct{}, error) {
		return struct{}{}, t.AnswerControl(ctx, p)
	})
	return err
}

func (s *BatchStore) BatchReadControl(ctx context.Context, target sessionbatch.BatchControlTarget, id string) (db.BatchControlRequest, error) {
	return onOwner(ctx, s, target.Owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (db.BatchControlRequest, error) {
		return t.BatchReadControl(ctx, target, id)
	})
}

func (s *BatchStore) BatchWaitControl(ctx context.Context, target sessionbatch.BatchControlTarget, id string) (db.BatchControlRequest, error) {
	return onOwner(ctx, s, target.Owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (db.BatchControlRequest, error) {
		return t.BatchWaitControl(ctx, target, id)
	})
}

func (s *BatchStore) BatchRequestStop(ctx context.Context, target sessionbatch.BatchControlTarget, probe sessionbatch.BatchHostProbe) (db.BatchControlRequest, error) {
	return onOwner(ctx, s, target.Owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (db.BatchControlRequest, error) {
		return t.BatchRequestStop(ctx, target, probe)
	})
}

// BatchControlPump is sessionbatch.BatchControlPump pumping each owner in its
// database; one per Runner, serial as that one is.
type BatchControlPump struct {
	mu     sync.Mutex
	store  *BatchStore
	host   string
	commit sessionbatch.BatchControlCommit
}

// NewBatchControlPump is a pump over s, which may be nil.
func NewBatchControlPump(s *BatchStore, host string, commit sessionbatch.BatchControlCommit) *BatchControlPump {
	return &BatchControlPump{store: s, host: host, commit: commit}
}

func (p *BatchControlPump) Pump(ctx context.Context, owner, root string) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.store == nil || p.store.tree == nil {
		return sessionbatch.NewBatchControlPump(p.store.Unrouted(), p.host, p.commit).Pump(ctx, owner, root)
	}
	return onOwner(ctx, p.store, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (int, error) {
		return sessionbatch.NewBatchControlPump(t, p.host, p.commit).Pump(ctx, owner, root)
	})
}
