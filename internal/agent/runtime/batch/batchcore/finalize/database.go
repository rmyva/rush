package finalize

import (
	"context"
	"database/sql"

	gate "github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst/gate"
	sessionfacade "github.com/PHPCraftdream/rush/internal/session"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// FinalizationDatabase leases the database of a session for one operation; a
// nil writer is the shared one. No handle is kept after release.
type FinalizationDatabase func(ctx context.Context, sessionID string) (writer *sql.DB, release func(), err error)

// on returns the scope and messages of the database holding the owner.
func (s FinalizationPublicationScope) on(ctx context.Context, messages message.Service) (FinalizationPublicationScope, message.Service, func(), error) {
	if s.Database == nil {
		return s, messages, func() {}, nil
	}
	writer, release, err := s.Database(ctx, s.Identity.SessionID)
	if err != nil {
		return s, nil, nil, err
	}
	if writer != nil {
		s.Store = session.NewAgentFinalizationStore(writer)
		messages = message.OnHandles(messages, writer, writer)
	}
	return s, messages, release, nil
}

// TrySeal seals the recorded candidate in the owner's database.
func (s FinalizationPublicationScope) TrySeal(ctx context.Context, sealed session.AgentFinalizationCandidate, messages message.Service, facts session.AgentFinalizationScopeReader) (session.AgentFinalizationSealOutcome, error) {
	s, messages, release, err := s.on(ctx, messages)
	if err != nil {
		return session.AgentFinalizationSealOutcome{}, err
	}
	defer release()
	writer, ok := messages.(session.FinalizationSealWriter)
	if !ok {
		return session.AgentFinalizationSealOutcome{}, gate.ErrFinalizationFactsUnavailable
	}
	return s.Store.TrySeal(ctx, s.Identity, sealed, writer, facts)
}

// records is the record port of the database holding sessionID.
func (c *FinalizationComponent) records(ctx context.Context, sessionID string) (FinalizationRecordPort, func(), error) {
	if c.database == nil {
		return c.record, func() {}, nil
	}
	writer, release, err := c.database(ctx, sessionID)
	if err != nil {
		return nil, nil, err
	}
	if writer == nil {
		return c.record, release, nil
	}
	return &finalizationRecordAdapter{conn: writer, store: session.NewAgentFinalizationStore(writer), notices: c.noticeStore}, release, nil
}

// routedDebtSettler settles in the database holding the owner.
type routedDebtSettler struct{ c *FinalizationComponent }

func (r routedDebtSettler) SettleFinalizationDebts(ctx context.Context, ownerSessionID string) (int, error) {
	writer, release, err := r.c.database(ctx, ownerSessionID)
	if err != nil {
		return 0, err
	}
	defer release()
	if writer == nil {
		return r.c.settler.SettleFinalizationDebts(ctx, ownerSessionID)
	}
	return sessionfacade.NewFinalizationDebtStore(writer).SettleFinalizationDebts(ctx, ownerSessionID)
}
