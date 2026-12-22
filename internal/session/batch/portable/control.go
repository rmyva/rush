// Transactional stop of a handed-off parked batch root (PORT-D1, dormant).
// A root handed off by a voluntary exit or a dead host is one
// batch_adoptions row with the reserved claim host "portable-handoff" and
// state 'claimed'; no process can stop such a root: legacy recovery is
// fenced out of handed-off roots. StopParkedRoot stops it with NO execution
// driver, atomically on the caller's connection: the control request
// receipt, the question fence of the whole target subtree and the node stop
// intent commit together or not at all. Its one production path is the
// handoff expiry (expire.go); no command, no flag.
package portable

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/store/db"
)

// HandoffClaimHost is the reserved claim_host_id of a handed-off root: one
// batch_adoptions row (state 'claimed', claim_host_id = HandoffClaimHost).
// Real host ids are UUIDs, so this value can never collide.
const HandoffClaimHost = "portable-handoff"

// StopOwnership is the caller-OBSERVED ownership verdict of a stop request.
// The package never probes a host and never reads a clock: both the verdict
// and Now are plain caller-supplied values.
type StopOwnership string

// Ownership vocabulary. Only HandedOff may proceed; every other verdict (or
// an adoption row that does not name HandoffClaimHost as a claimed claim)
// is ErrStopOwned.
const (
	StopOwnershipHandedOff StopOwnership = "handed_off"
	StopOwnershipDead      StopOwnership = "dead"
	StopOwnershipLive      StopOwnership = "live"
	StopOwnershipUnknown   StopOwnership = "unknown"
)

// Stop-controlled typed refusals.
var (
	// ErrStopUnknown: the root row does not exist for exactly the given
	// owner session (missing root and foreign owner are the same absence),
	// or the target node is not the root or a node of that root.
	ErrStopUnknown = errors.New("portable stop: unknown root, owner or node")
	// ErrStopOwned: the root is not a parked handoff — the caller's
	// ownership verdict is not handed off, or batch_adoptions does not hold
	// state 'claimed' with claim_host_id = HandoffClaimHost.
	ErrStopOwned = errors.New("portable stop: root is not a parked handoff")
	// ErrStopContainment: a started live task leaf of the subtree lacks a latest
	// park image with quiesced=1 and charged=0 — the subtree is not fully
	// parked on confirmed questions, so a driverless stop is unsafe.
	ErrStopContainment = errors.New("portable stop: subtree not fully parked")
	// ErrStopConflict: the caller's request id already names a different
	// node of the same root and owner, or the stored row is not an answered
	// receipt of this exact stop.
	ErrStopConflict = errors.New("portable stop: request id conflict")
)

// StopRequest is one driverless stop of a root subtree. NodeID is the
// target: the root itself or any node of the root (the stop covers the
// target's whole subtree). RequestID is caller-chosen and idempotent. Now
// is the caller's observed Unix time; the package never reads a clock.
type StopRequest struct {
	OwnerSessionID string
	RootID         string
	NodeID         string
	RequestID      string
	Now            int64
	Ownership      StopOwnership
	// Fence, when set, refuses a handoff row that moved since it was read.
	Fence *HandoffFence
}

// HandoffFence is the observed version of a handoff row.
type HandoffFence struct{ Epoch, UpdatedAt int64 }

// StopReceipt is the stored answer of a stop request. Replayed marks an
// idempotent retry of an already-answered identical request; nothing is
// written on a replay.
type StopReceipt struct {
	RequestID      string
	RootID         string
	NodeID         string
	AnswerCode     string
	AnswerSequence int64
	AnsweredAt     int64
	Replayed       bool
}

// stopAnswerCode is the stored answer_code of an accepted stop.
const stopAnswerCode = "accepted"

func validStopID(s string) bool { return s != "" && len(s) <= resume.MaxIDBytes }

// validStopRequest enforces the typed input before any transaction opens.
func validStopRequest(r StopRequest) error {
	if !validStopID(r.OwnerSessionID) || !validStopID(r.RootID) ||
		!validStopID(r.NodeID) || !validStopID(r.RequestID) {
		return fmt.Errorf("portable stop: invalid address: %w", resume.ErrValidation)
	}
	if r.Now <= 0 {
		return fmt.Errorf("portable stop: observed time %d: %w", r.Now, resume.ErrValidation)
	}
	switch r.Ownership {
	case StopOwnershipHandedOff, StopOwnershipDead, StopOwnershipLive, StopOwnershipUnknown:
	default:
		return fmt.Errorf("portable stop: ownership %q: %w", r.Ownership, resume.ErrValidation)
	}
	return nil
}

// StopParkedRoot stops a handed-off parked root subtree with no execution
// driver, in ONE transaction on the caller's *sql.DB: begin, retention
// writer, re-read of the root row for exactly the owner, then every check
// and write on the same handle. Authorization runs in order: root row for
// the owner (else ErrStopUnknown), target membership (else
// ErrStopUnknown), handed-off adoption (else ErrStopOwned), confirmed park
// images on every started live task leaf of the subtree (else ErrStopContainment).
// The actor is the owner session: the request's OwnerSessionID is both
// actor and authority; a route assignee of a question is never one.
// Idempotency: a request id already answered for the same owner, root,
// node and host returns its stored receipt and writes nothing; the same id
// on another node is ErrStopConflict. The fence runs per open question
// through resume.StopQuestionTx inside the same transaction: waiting
// questions become cancelled/stop_requested with one question_stopped
// event; answered questions without a consumed message keep their bytes
// and become resume_unavailable with one resume_unavailable event; a
// consumed question is untouched. Any error rolls everything back: there
// is never an answered request without the fence, nor a fence without a
// receipt.
func StopParkedRoot(ctx context.Context, conn *sql.DB, request StopRequest) (StopReceipt, error) {
	return inStopTx(ctx, conn, request, stopParkedRootTx)
}

// inStopTx runs one stop step under the retention writer; a replayed
// receipt is rolled back.
func inStopTx(ctx context.Context, conn *sql.DB, request StopRequest,
	step func(context.Context, *db.Queries, StopRequest) (StopReceipt, error),
) (StopReceipt, error) {
	if err := validStopRequest(request); err != nil {
		return StopReceipt{}, err
	}
	if conn == nil {
		return StopReceipt{}, fmt.Errorf("portable stop: nil conn: %w", resume.ErrValidation)
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return StopReceipt{}, err
	}
	defer tx.Rollback()
	q := db.New(tx)
	if err := q.BatchRetentionWriter(ctx); err != nil {
		return StopReceipt{}, err
	}
	receipt, err := step(ctx, q, request)
	if err != nil || receipt.Replayed {
		return receipt, err
	}
	if err := tx.Commit(); err != nil {
		return StopReceipt{}, err
	}
	return receipt, nil
}

// stopParkedRootTx is StopParkedRoot inside the caller's transaction.
func stopParkedRootTx(ctx context.Context, q *db.Queries, request StopRequest) (StopReceipt, error) {
	root, err := q.GetBatchStopRoot(ctx, db.GetBatchStopRootParams{
		RootID: request.RootID, OwnerSessionID: request.OwnerSessionID,
	})
	if errors.Is(err, sql.ErrNoRows) {
		return StopReceipt{}, fmt.Errorf("portable stop: root %s for owner: %w", request.RootID, ErrStopUnknown)
	}
	if err != nil {
		return StopReceipt{}, err
	}
	member, err := q.CountBatchAdoptCursorPairNodes(ctx, db.CountBatchAdoptCursorPairNodesParams{
		RootID: request.RootID, NodeID: request.NodeID,
	})
	if err != nil {
		return StopReceipt{}, err
	}
	if member == 0 {
		return StopReceipt{}, fmt.Errorf("portable stop: target %s not in root %s: %w",
			request.NodeID, request.RootID, ErrStopUnknown)
	}
	if err := stopHandoffVerified(ctx, q, request); err != nil {
		return StopReceipt{}, err
	}
	unparked, err := q.CountBatchStopUnparkedLeaves(ctx, db.CountBatchStopUnparkedLeavesParams{
		RootID: request.RootID, OwnerSessionID: request.OwnerSessionID, NodeID: request.NodeID,
	})
	if err != nil {
		return StopReceipt{}, err
	}
	if unparked > 0 {
		return StopReceipt{}, fmt.Errorf("portable stop: %d unconfirmed leaves: %w", unparked, ErrStopContainment)
	}
	replay, err := stopReplay(ctx, q, request, root.HostID)
	if err != nil {
		return StopReceipt{}, err
	}
	if replay != nil {
		return *replay, nil
	}
	questions, err := q.ListBatchStopSubtreeQuestions(ctx, db.ListBatchStopSubtreeQuestionsParams{
		RootID: request.RootID, OwnerSessionID: request.OwnerSessionID, NodeID: request.NodeID,
	})
	if err != nil {
		return StopReceipt{}, err
	}
	for _, question := range questions {
		ref := resume.QuestionRef{
			RootID: question.RootID, NodeID: question.NodeID,
			Token: question.LogicalToken, Sequence: question.QuestionSeq,
		}
		if _, err := resume.StopQuestionTx(ctx, q, ref, request.Now); err != nil {
			return StopReceipt{}, err
		}
	}
	// Node stop intent: the live nodes of the TARGET'S SUBTREE only. The
	// ids come from the named recursive-CTE read and each node is armed by
	// the named per-node intent write, all inside THIS transaction (the
	// statement lives in sqlc; sqlc's SQLite analyzer rejects a recursive
	// CTE attached to an UPDATE, so the scoping rides on the caller's ids).
	subtree, err := q.ListBatchStopSubtreeNodes(ctx, db.ListBatchStopSubtreeNodesParams{
		RootID: request.RootID, OwnerSessionID: request.OwnerSessionID, NodeID: request.NodeID,
	})
	if err != nil {
		return StopReceipt{}, err
	}
	for _, nodeID := range subtree {
		if _, err := q.UpdateBatchStopIntent(ctx, db.UpdateBatchStopIntentParams{
			RootID: request.RootID, OwnerSessionID: request.OwnerSessionID, NodeID: nodeID,
		}); err != nil {
			return StopReceipt{}, err
		}
	}
	if root.RootSequence <= 0 {
		return StopReceipt{}, fmt.Errorf("portable stop: root %s sequence %d: %w",
			request.RootID, root.RootSequence, resume.ErrValidation)
	}
	inserted, err := q.CreateBatchControlRequest(ctx, db.CreateBatchControlRequestParams{
		RequestID: request.RequestID, OwnerSessionID: request.OwnerSessionID,
		HostID: root.HostID, RootID: request.RootID, NodeID: request.NodeID, CreatedAt: request.Now,
	})
	if err != nil {
		return StopReceipt{}, err
	}
	rows, err := q.AnswerBatchControlRequest(ctx, db.AnswerBatchControlRequestParams{
		AnswerCode:     stopAnswerCode,
		AnswerSequence: sql.NullInt64{Int64: root.RootSequence, Valid: true},
		AnsweredAt:     sql.NullInt64{Int64: request.Now, Valid: true},
		RequestID:      request.RequestID, RootID: request.RootID, NodeID: request.NodeID,
		HostID: root.HostID, RunnerID: inserted.RunnerID, OwnerSessionID: request.OwnerSessionID,
	})
	if err != nil {
		return StopReceipt{}, err
	}
	if rows != 1 {
		return StopReceipt{}, fmt.Errorf("portable stop: request %s not answerable: %w",
			request.RequestID, ErrStopConflict)
	}
	return StopReceipt{
		RequestID: request.RequestID, RootID: request.RootID, NodeID: request.NodeID,
		AnswerCode: stopAnswerCode, AnswerSequence: root.RootSequence,
		AnsweredAt: request.Now,
	}, nil
}

// stopHandoffVerified enforces the ownership fence INSIDE the transaction:
// the caller's verdict must be handed off AND batch_adoptions must hold
// state 'claimed' with claim_host_id = HandoffClaimHost.
func stopHandoffVerified(ctx context.Context, q *db.Queries, request StopRequest) error {
	if request.Ownership != StopOwnershipHandedOff {
		return fmt.Errorf("portable stop: ownership %q: %w", request.Ownership, ErrStopOwned)
	}
	row, err := q.GetBatchAdoption(ctx, request.RootID)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("portable stop: no adoption for root %s: %w", request.RootID, ErrStopOwned)
	}
	if err != nil {
		return err
	}
	if row.State != resume.AdoptionClaimed || row.ClaimHostID != HandoffClaimHost {
		return fmt.Errorf("portable stop: adoption %s/%s: %w", row.State, row.ClaimHostID, ErrStopOwned)
	}
	if f := request.Fence; f != nil && (row.Epoch != f.Epoch || row.UpdatedAt != f.UpdatedAt) {
		return fmt.Errorf("portable stop: handoff moved to epoch %d: %w", row.Epoch, ErrStopOwned)
	}
	return nil
}

// stopReplay classifies a repeated request id. A row answered for the same
// owner, root, node and host returns its stored receipt (Replayed); the
// same id on another node, or a row not in the answered state, is
// ErrStopConflict. The caller writes nothing on a replay.
func stopReplay(ctx context.Context, q *db.Queries, request StopRequest, hostID string) (*StopReceipt, error) {
	row, err := q.GetBatchControlRequest(ctx, db.GetBatchControlRequestParams{
		RequestID: request.RequestID, RootID: request.RootID,
		HostID: hostID, OwnerSessionID: request.OwnerSessionID,
	})
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if row.NodeID != request.NodeID || row.Status != "answered" ||
		row.AnswerCode != stopAnswerCode {
		return nil, fmt.Errorf("portable stop: request %s on node %s: %w",
			request.RequestID, row.NodeID, ErrStopConflict)
	}
	return &StopReceipt{
		RequestID: row.RequestID, RootID: row.RootID, NodeID: row.NodeID,
		AnswerCode: row.AnswerCode, AnswerSequence: row.AnswerSequence.Int64,
		AnsweredAt: row.AnsweredAt.Int64, Replayed: true,
	}, nil
}
