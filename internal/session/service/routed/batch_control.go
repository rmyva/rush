package routed

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"time"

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

// Operator and API commands of `rush batch`.

// OwnerDB is write and read, or those of the tree holding sessionID. Call
// release once done.
func (s *BatchStore) OwnerDB(ctx context.Context, sessionID string, write, read *sql.DB) (*sql.DB, *sql.DB, func(), error) {
	conns, release, err := s.tree.Route(ctx, sessionID, treestore.Conns{Write: write, Read: read})
	if err != nil {
		return nil, nil, nil, err
	}
	return conns.Write, conns.Read, release, nil
}

// BatchCLIFind looks a node, or a root prefix, up in shared and every tree. An
// exact node wins; a prefix is refused while a tree cannot be read.
func (s *BatchStore) BatchCLIFind(ctx context.Context, prefix string) (sessionbatch.BatchCLIIdentity, string, error) {
	if !s.tree.Reserving() || s.tree.Unavailable() != nil {
		return s.BatchStore.BatchCLIFind(ctx, prefix)
	}
	var none sessionbatch.BatchCLIIdentity
	var identities []sessionbatch.BatchCLIIdentity
	var nodes []string
	var failed error
	find := func(t *sessionbatch.BatchStore) {
		identity, node, err := t.BatchCLIFind(ctx, prefix)
		switch {
		case err == nil:
			identities, nodes = append(identities, identity), append(nodes, node)
		case !errors.Is(err, sql.ErrNoRows):
			failed = err
		}
	}
	find(s.BatchStore)
	unread := s.tree.ReadTrees(ctx, func(conns treestore.Conns) error {
		find(s.at(conns))
		return nil
	})
	for i, node := range nodes {
		if node == prefix {
			return identities[i], node, nil
		}
	}
	switch {
	case failed != nil:
		return none, "", failed
	case unread != nil:
		return none, "", unread
	case len(nodes) == 0:
		return none, "", sql.ErrNoRows
	case len(nodes) > 1:
		return none, "", errors.New("batch target prefix is ambiguous")
	}
	return identities[0], nodes[0], nil
}

// BatchCLIIdentities lists the roots of shared and of every readable tree.
func (s *BatchStore) BatchCLIIdentities(ctx context.Context) ([]sessionbatch.BatchCLIIdentity, error) {
	out, err := s.BatchStore.BatchCLIIdentities(ctx)
	if err != nil {
		return nil, err
	}
	err = s.tree.ReadTrees(ctx, func(conns treestore.Conns) error {
		part, err := s.at(conns).BatchCLIIdentities(ctx)
		out = append(out, part...)
		return err
	})
	if err != nil && !treestore.IsUnreadable(err) {
		return nil, err
	}
	return out, nil
}

func (s *BatchStore) BatchCLIGetNode(ctx context.Context, owner, root, node string) (db.BatchNode, error) {
	return onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (db.BatchNode, error) {
		return t.BatchCLIGetNode(ctx, owner, root, node)
	})
}

func (s *BatchStore) BatchCLIPollControl(ctx context.Context, target sessionbatch.BatchControlTarget, id string, wait time.Duration) (db.BatchControlRequest, error) {
	return onOwner(ctx, s, target.Owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (db.BatchControlRequest, error) {
		return t.BatchCLIPollControl(ctx, target, id, wait)
	})
}

func (s *BatchStore) BatchSettleCLIWakeDebt(ctx context.Context, owner, root string) error {
	_, err := onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (struct{}, error) {
		return struct{}{}, t.BatchSettleCLIWakeDebt(ctx, owner, root)
	})
	return err
}

func (s *BatchStore) BatchRemoveFinishedRoot(ctx context.Context, owner, root string, probe sessionbatch.BatchHostProbe) (sessionbatch.BatchRemoval, error) {
	return onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (sessionbatch.BatchRemoval, error) {
		return t.BatchRemoveFinishedRoot(ctx, owner, root, probe)
	})
}

func (s *BatchStore) DeleteRoot(ctx context.Context, owner, host, root string) error {
	_, err := onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (struct{}, error) {
		return struct{}{}, t.DeleteRoot(ctx, owner, host, root)
	})
	return err
}

func (s *BatchStore) BatchAPIRoots(ctx context.Context, owner string) ([]sessionbatch.BatchAPIRoot, error) {
	return onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) ([]sessionbatch.BatchAPIRoot, error) {
		return t.BatchAPIRoots(ctx, owner)
	})
}

func (s *BatchStore) BatchAPIHeldQuestions(ctx context.Context, owner string) ([]sessionbatch.BatchAPIHeldQuestion, error) {
	return onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) ([]sessionbatch.BatchAPIHeldQuestion, error) {
		return t.BatchAPIHeldQuestions(ctx, owner)
	})
}

func (s *BatchStore) BatchOwnsRows(ctx context.Context, owner string) (bool, error) {
	return onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (bool, error) {
		return t.BatchOwnsRows(ctx, owner)
	})
}
