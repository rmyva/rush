package sessguard

import (
	"context"
	"database/sql"
	"time"

	"github.com/PHPCraftdream/rush/internal/session/batch/finterm"
)

// TerminalGate decides whether a terminal notification may be delivered (CLI
// final output, SDK RunResult, HTTP/WS session-ended, batch result). Inertness
// by construction: no active finalization record means allowed, so with the
// flag off (no records are created) every gate behaves like a no-op.
type TerminalGate interface {
	// AllowTerminal reports false only while the owner holds a record in an
	// active phase (executing, waiting_work, composing). No record, a terminal
	// phase (accepted, failed, cancelled, interrupted), or an empty owner
	// allows the delivery; an unreadable store refuses (fail-closed).
	AllowTerminal(ctx context.Context, ownerSessionID string) bool

	// AwaitSealed blocks until the owner's record leaves the active phases or
	// there is nothing to wait for. It returns ctx.Err() or a store read error.
	AwaitSealed(ctx context.Context, ownerSessionID string) error
}

// defaultTerminalGate is the inert default: everything is allowed.
type defaultTerminalGate struct{}

func (defaultTerminalGate) AllowTerminal(context.Context, string) bool { return true }

func (defaultTerminalGate) AwaitSealed(context.Context, string) error { return nil }

// DefaultTerminalGate returns the inert gate.
func DefaultTerminalGate() TerminalGate { return defaultTerminalGate{} }

// gatePollInterval backs the polling gate when it is built with a non-positive
// interval.
const gatePollInterval = 500 * time.Millisecond

// pollingTerminalGate is the durable cross-process gate: it reads the owner's
// record on every poll because in-process signals cannot see other processes'
// finalizations.
type pollingTerminalGate struct {
	store *finterm.AgentFinalizationStore
	// tree, when set, leases the owner's tree database; a nil writer is shared.
	tree func(context.Context, string) (*sql.DB, func(), error)
	poll time.Duration
}

// NewRoutedTerminalGate builds the polling gate reading each owner from the
// database holding it; tree may be nil. A non-positive poll selects the default.
func NewRoutedTerminalGate(store *finterm.AgentFinalizationStore, tree func(context.Context, string) (*sql.DB, func(), error), poll time.Duration) TerminalGate {
	if poll <= 0 {
		poll = gatePollInterval
	}
	// A pointer: the func field would make the value uncomparable.
	return &pollingTerminalGate{store: store, tree: tree, poll: poll}
}

// hasActiveFinalization holds a lease for one query only, never across polls.
// A nil store, a canceled context, or a read error is an error, not "no
// record"; an empty owner has no record because Bind refuses empty ids.
func (g pollingTerminalGate) hasActiveFinalization(ctx context.Context, owner string) (bool, error) {
	store := g.store
	if g.tree != nil && owner != "" {
		writer, release, err := g.tree(ctx, owner)
		if err != nil {
			return false, err
		}
		defer release()
		if writer != nil {
			store = finterm.NewAgentFinalizationStore(writer)
		}
	}
	return store.HasActiveFinalization(ctx, owner)
}

// AllowTerminal refuses only a readable active record; unreadable state
// refuses too, so a broken store can never publish a premature terminal.
func (g pollingTerminalGate) AllowTerminal(ctx context.Context, ownerSessionID string) bool {
	active, err := g.hasActiveFinalization(ctx, ownerSessionID)
	return err == nil && !active
}

// AwaitSealed polls until the owner's record leaves the active phases, the
// context is done, or a read fails.
func (g pollingTerminalGate) AwaitSealed(ctx context.Context, ownerSessionID string) error {
	ticker := time.NewTicker(g.poll)
	defer ticker.Stop()
	for {
		active, err := g.hasActiveFinalization(ctx, ownerSessionID)
		if err != nil {
			return err
		}
		if !active {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
