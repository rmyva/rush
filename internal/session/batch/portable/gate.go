package portable

// gate.go is the PORT-D3 claim gate: the check PORT-C3 runs between a root
// claim and its first provider dispatch. It reconciles every question
// deadline of the root against the claimant's observed time and returns a
// typed verdict. It never starts anything and never reads a wall clock
// itself; the observed time is always caller-supplied.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
)

// GateVerdict is the typed outcome of GateBeforeDispatch.
type GateVerdict int

const (
	// GateOpen means at least one question of the root can still be
	// answered or resumed, so dispatch may proceed.
	GateOpen GateVerdict = iota
	// GateAllExpired means no question of the root can still be answered
	// or resumed: every open one has elapsed, or none is open at all (a
	// portable root always has parked questions, so the latter is
	// unreachable for it). The consumer must not apply timeout policy on
	// this verdict alone.
	GateAllExpired
)

// String renders the verdict for logs and receipts.
func (v GateVerdict) String() string {
	switch v {
	case GateOpen:
		return "open"
	case GateAllExpired:
		return "all_expired"
	}
	return fmt.Sprintf("unknown_verdict(%d)", int(v))
}

// Typed gate refusals: a rolled-back claimant clock is never trusted, and a
// root whose durable claim belongs to another host (or is still parked on
// the reserved portable owner, or was released) is not dispatchable here.
var (
	ErrGateClockRollback = errors.New("portable: observed time is below a stored time floor")
	ErrGateNotClaimed    = errors.New("portable: root is not claimed by this caller")
)

// GateBeforeDispatch reconciles the root's question deadlines and returns
// the verdict. A root with a durable adoption claim refuses unless the
// claim is active (claimed or imported) and held by the caller; a root
// with no adoption row at all has no claim fence. The reconciliation and
// its writes (expiry, resume_unavailable) commit in one transaction.
func GateBeforeDispatch(ctx context.Context, conn *sql.DB, root, owner string, now int64) (GateVerdict, error) {
	if conn == nil {
		return 0, fmt.Errorf("portable: gate connection: %w", resume.ErrValidation)
	}
	if root == "" || len(root) > resume.MaxIDBytes {
		return 0, fmt.Errorf("portable: gate root: %w", resume.ErrValidation)
	}
	if owner == "" {
		return 0, fmt.Errorf("portable: gate owner: %w", resume.ErrValidation)
	}
	if now <= 0 {
		return 0, fmt.Errorf("portable: gate observed time: %w", resume.ErrValidation)
	}
	adoption, err := resume.GetAdoption(ctx, conn, root)
	switch {
	case err == nil:
		if adoption.ClaimHostID != owner ||
			(adoption.State != resume.AdoptionClaimed && adoption.State != resume.AdoptionImported) {
			return 0, ErrGateNotClaimed
		}
	case errors.Is(err, resume.ErrUnknownAdoption):
		// No adoption row: the root was never handed off, so there is no
		// claim fence and the gate relies on the deadline pass alone.
	default:
		return 0, err
	}
	open, err := resume.ReconcileRootDeadlines(ctx, conn, root, owner, now)
	if err != nil {
		if errors.Is(err, resume.ErrClockRollback) {
			return 0, ErrGateClockRollback
		}
		return 0, err
	}
	if open {
		return GateOpen, nil
	}
	return GateAllExpired, nil
}
