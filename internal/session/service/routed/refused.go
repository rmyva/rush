package routed

import (
	"context"
	"database/sql"
	"time"

	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// Writes that are not routed yet. In the shared store an UPDATE of a tree
// session changes no row and reports success, so each one is refused.

func (s *Service) refuse(ctx context.Context, sessionIDs ...string) error {
	return s.tree.RefuseTree(ctx, s.shared, sessionIDs...)
}

// refuseNew guards an id about to be created. The service itself refuses it
// when the registry cannot be used.
func (s *Service) refuseNew(ctx context.Context, sessionIDs ...string) error {
	return s.tree.RefuseResident(ctx, sessionIDs...)
}

func (s *Service) CreateWithID(ctx context.Context, id, title string) (coresession.Session, error) {
	if err := s.refuseNew(ctx, id); err != nil {
		return coresession.Session{}, err
	}
	return s.store.CreateWithID(ctx, id, title)
}

func (s *Service) CreateWithIDAndOrigin(ctx context.Context, id, title string, origin message.Origin) (coresession.Session, error) {
	if err := s.refuseNew(ctx, id); err != nil {
		return coresession.Session{}, err
	}
	return s.store.CreateWithIDAndOrigin(ctx, id, title, origin)
}

func (s *Service) CreateTaskSession(ctx context.Context, toolCallID, parentID, title string) (coresession.Session, error) {
	if err := s.refuseNew(ctx, toolCallID, parentID); err != nil {
		return coresession.Session{}, err
	}
	return s.store.CreateTaskSession(ctx, toolCallID, parentID, title)
}

func (s *Service) CreateTaskSessionWithAgentDepth(ctx context.Context, callID, parentID, title string, remaining int) (coresession.Session, error) {
	if err := s.refuseNew(ctx, callID, parentID); err != nil {
		return coresession.Session{}, err
	}
	return s.store.CreateTaskSessionWithAgentDepth(ctx, callID, parentID, title, remaining)
}

func (s *Service) ForkSession(ctx context.Context, srcID, title string) (coresession.Session, error) {
	if err := s.refuse(ctx, srcID); err != nil {
		return coresession.Session{}, err
	}
	return s.store.ForkSession(ctx, srcID, title)
}

func (s *Service) ForkSessionTx(ctx context.Context, srcID string, o coresession.ForkOptions) (coresession.Session, int, error) {
	if err := s.refuse(ctx, srcID, o.NewID, o.ParentID); err != nil {
		return coresession.Session{}, 0, err
	}
	return s.store.ForkSessionTx(ctx, srcID, o)
}

func (s *Service) ResetCostBase(ctx context.Context, id string) error {
	if err := s.refuse(ctx, id); err != nil {
		return err
	}
	return s.store.ResetCostBase(ctx, id)
}

func (s *Service) Delete(ctx context.Context, id string) error {
	if err := s.refuse(ctx, id); err != nil {
		return err
	}
	return s.store.Delete(ctx, id)
}

func (s *Service) ConsumeInterruptInjectAndEnqueue(ctx context.Context, id, injectID, key string, callData []byte) (*coresession.PendingInject, error) {
	if err := s.refuse(ctx, id); err != nil {
		return nil, err
	}
	return s.store.ConsumeInterruptInjectAndEnqueue(ctx, id, injectID, key, callData)
}

func (s *Service) ReconcileInterruptInjectEnqueue(ctx context.Context, inject coresession.PendingInject, key string) error {
	if err := s.refuse(ctx, inject.SessionID); err != nil {
		return err
	}
	return s.store.ReconcileInterruptInjectEnqueue(ctx, inject, key)
}

func (s *Service) EnqueueRunQueueEntry(ctx context.Context, key, id string, callData []byte) error {
	if err := s.refuse(ctx, id); err != nil {
		return err
	}
	return s.store.EnqueueRunQueueEntry(ctx, key, id, callData)
}

func (s *Service) LeaseRunQueueEntry(ctx context.Context, id, leasedBy string, ttl time.Duration) (*coresession.RunQueueEntry, error) {
	if err := s.refuse(ctx, id); err != nil {
		return nil, err
	}
	return s.store.LeaseRunQueueEntry(ctx, id, leasedBy, ttl)
}

func (s *Service) PurgeQueuedWorkForSession(ctx context.Context, id string) (coresession.PurgedQueuedWork, error) {
	if err := s.refuse(ctx, id); err != nil {
		return coresession.PurgedQueuedWork{}, err
	}
	return s.store.PurgeQueuedWorkForSession(ctx, id)
}

func (s *Service) WriteToOrphanOutbox(ctx context.Context, rowID, id string, callData []byte) error {
	if err := s.refuse(ctx, id); err != nil {
		return err
	}
	return s.store.WriteToOrphanOutbox(ctx, rowID, id, callData)
}

func (s *Service) WithFinalizationTx(ctx context.Context, id string, accept func(*sql.Tx) error) error {
	if err := s.refuse(ctx, id); err != nil {
		return err
	}
	return s.store.WithFinalizationTx(ctx, id, accept)
}

func (s *Service) BindAgentFinalization(ctx context.Context, identity coresession.AgentFinalizationIdentity) (*coresession.AgentFinalizationAuthority, error) {
	if err := s.refuse(ctx, identity.SessionID); err != nil {
		return nil, err
	}
	return s.store.BindAgentFinalization(ctx, identity)
}

func (s *Service) RestoreAgentFinalizationQueue(ctx context.Context, rowID string, data coresession.SessionAgentCallData) (coresession.AgentFinalizationContext, error) {
	if err := s.refuse(ctx, data.SessionID); err != nil {
		return coresession.AgentFinalizationContext{}, err
	}
	return s.store.RestoreAgentFinalizationQueue(ctx, rowID, data)
}

func (s *Service) PrepareAgentFinalizationQueue(ctx context.Context, rowID string, data coresession.SessionAgentCallData) (*coresession.AgentFinalizationQueuePreparation, error) {
	if err := s.refuse(ctx, data.SessionID); err != nil {
		return nil, err
	}
	return s.store.PrepareAgentFinalizationQueue(ctx, rowID, data)
}

func (s *Service) DeleteTree(ctx context.Context, ids []string) error {
	if err := s.refuse(ctx, ids...); err != nil {
		return err
	}
	return s.store.DeleteTree(ctx, ids)
}

func (s *Service) DeleteTreeGuarded(ctx context.Context, ids []string, guard func(context.Context, *sql.Tx) error) error {
	if err := s.refuse(ctx, ids...); err != nil {
		return err
	}
	return s.store.DeleteTreeGuarded(ctx, ids, guard)
}
