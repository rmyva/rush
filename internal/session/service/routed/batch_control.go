package routed

import (
	"context"
	"sync"

	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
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

// Held and parked questions live beside their node.

func (s *BatchStore) BatchPublishQuestion(ctx context.Context, owner, node string, token int64, marker, text string, asks ...resume.Ask) error {
	_, err := onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (struct{}, error) {
		return struct{}{}, t.BatchPublishQuestion(ctx, owner, node, token, marker, text, asks...)
	})
	return err
}

func (s *BatchStore) BatchPublishQuestionExact(ctx context.Context, owner, node string, token int64, marker, text string, ask resume.Ask) error {
	_, err := onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (struct{}, error) {
		return struct{}{}, t.BatchPublishQuestionExact(ctx, owner, node, token, marker, text, ask)
	})
	return err
}

func (s *BatchStore) BatchNextQuestionSequence(ctx context.Context, owner, root, node string, token, attemptOrdinal int64, child string) (int64, error) {
	return onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (int64, error) {
		return t.BatchNextQuestionSequence(ctx, owner, root, node, token, attemptOrdinal, child)
	})
}

func (s *BatchStore) BatchConsumeChildAnswer(ctx context.Context, messages message.Service, owner, childSessionID string, ref resume.QuestionRef, routeRev int64, params message.CreateMessageParams) (message.Message, bool, error) {
	conns, release, err := s.tree.Route(ctx, owner, s.shared)
	if err != nil {
		return message.Message{}, false, err
	}
	defer release()
	return s.at(conns).BatchConsumeChildAnswer(ctx, s.bind(conns, messages), owner, childSessionID, ref, routeRev, params)
}

func (s *BatchStore) BatchResolveChildQuestions(ctx context.Context, owner, node, child string, token, sequence int64) (int64, error) {
	return onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (int64, error) {
		return t.BatchResolveChildQuestions(ctx, owner, node, child, token, sequence)
	})
}

func (s *BatchStore) BatchAcceptChildAnswerExact(ctx context.Context, owner string, in sessionbatch.BatchAcceptAnswerInput) (resume.Receipt, error) {
	return onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (resume.Receipt, error) {
		return t.BatchAcceptChildAnswerExact(ctx, owner, in)
	})
}
