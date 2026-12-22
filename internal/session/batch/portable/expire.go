package portable

// expire.go is PORT-D4: a root handed off and never taken expires. It is
// stopped by the driverless stop and projection in ONE fenced transaction,
// so exactly one of a claim and the expiry wins and a crash leaves nothing
// half done. An accepted, unused answer is never written off: retention
// keeps such a root until manual cleanup.

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/store/db"
)

// ExpiredOutcomeCode tells the nodes of an expired handoff from the nodes
// of a manual stop.
const ExpiredOutcomeCode = "handoff_expired"

const expiredOutcomeSummary = "Handoff expired unclaimed; the work was not resumed"

// ExpiryCandidate is one handoff row as observed when it was listed.
type ExpiryCandidate struct {
	RootID         string
	OwnerSessionID string
	Epoch          int64
	UpdatedAt      int64
}

// ListExpiredHandoffs lists at most limit handed-off roots whose row is
// older than cutoff and whose root id sorts after after.
func ListExpiredHandoffs(ctx context.Context, conn *sql.DB, cutoff int64, after string, limit int) ([]ExpiryCandidate, error) {
	rows, err := conn.QueryContext(ctx, `SELECT a.root_id, r.owner_session_id, a.epoch, a.updated_at
		FROM batch_adoptions a
		JOIN batch_nodes r ON r.root_id = a.root_id AND r.node_id = a.root_id
		WHERE a.claim_host_id = ? AND a.state = ? AND a.updated_at < ? AND a.root_id > ?
		ORDER BY a.root_id LIMIT ?`,
		HandoffClaimHost, resume.AdoptionClaimed, cutoff, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ExpiryCandidate
	for rows.Next() {
		var c ExpiryCandidate
		if err := rows.Scan(&c.RootID, &c.OwnerSessionID, &c.Epoch, &c.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// expiryRequestID is stable per handoff generation and bounded for any root id.
func expiryRequestID(c ExpiryCandidate) string {
	return fmt.Sprintf("%s:%d:%x", ExpiredOutcomeCode, c.Epoch, sha256.Sum256([]byte(c.RootID)))
}

func expiryStopRequest(c ExpiryCandidate, now int64) StopRequest {
	return StopRequest{
		OwnerSessionID: c.OwnerSessionID, RootID: c.RootID, NodeID: c.RootID,
		RequestID: expiryRequestID(c), Now: now, Ownership: StopOwnershipHandedOff,
		Fence: &HandoffFence{Epoch: c.Epoch, UpdatedAt: c.UpdatedAt},
	}
}

// ExpireHandoff expires one listed root: deadlines are reconciled, then the
// whole root is stopped and settled. A row claimed or handed off again since
// the listing is left untouched and reported as false.
func ExpireHandoff(ctx context.Context, conn *sql.DB, c ExpiryCandidate, now int64) (bool, error) {
	request := expiryStopRequest(c, now)
	if err := validStopRequest(request); err != nil {
		return false, err
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	q := db.New(tx)
	if err := q.BatchRetentionWriter(ctx); err != nil {
		return false, err
	}
	if err := stopHandoffVerified(ctx, q, request); err != nil {
		if errors.Is(err, ErrStopOwned) {
			return false, nil
		}
		return false, err
	}
	if _, err := resume.ReconcileRootDeadlinesTx(ctx, tx, c.RootID, c.OwnerSessionID, now); err != nil {
		return false, err
	}
	if _, err := stopParkedRootTx(ctx, q, request); err != nil {
		return false, err
	}
	receipt, err := projectStoppedRootTx(ctx, q, request, true)
	if err != nil || receipt.Replayed {
		return false, err
	}
	// Nothing will deliver into the parent any more, and an undelivered join
	// would keep the root out of retention for ever.
	if _, err := tx.ExecContext(ctx, `DELETE FROM batch_delegation_joins
		WHERE owner_session_id = ? AND root_id = ? AND delivery_receipt_message_id IS NULL`,
		c.OwnerSessionID, c.RootID); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

// ExpireHandoffs is one bounded pass over the roots handed off more than age
// before now. A failing root is reported and skipped. next is the listing
// cursor of the following pass, empty once the list was walked to its end.
func ExpireHandoffs(ctx context.Context, conn *sql.DB, now int64, age time.Duration, after string, limit int) (next string, err error) {
	page, err := ListExpiredHandoffs(ctx, conn, now-int64(age/time.Second), after, limit)
	if err != nil {
		return after, err
	}
	next = after
	var errs []error
	for _, c := range page {
		if err := ctx.Err(); err != nil {
			return next, errors.Join(append(errs, err)...)
		}
		if _, err := ExpireHandoff(ctx, conn, c, now); err != nil {
			errs = append(errs, fmt.Errorf("expire handoff %s: %w", c.RootID, err))
		}
		next = c.RootID
	}
	if len(page) < limit {
		next = ""
	}
	return next, errors.Join(errs...)
}
