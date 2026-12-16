package resume

// adopt.go is the ADOPT-A store lane (#293, joint plan row 19, first
// increment): typed create-if-absent/read helpers over the additive,
// dormant adoption tables (batch_adoptions, batch_adopt_park_cursors).
// Dormant storage only: nothing in the legacy flow writes these rows,
// there is NO claim competition here (increment B owns the CAS duel and
// the recovery write predicates), and no physical process identity is
// ever stored -- a continuation re-attaches saved logical nodes (Q5),
// never pids. Every primitive runs on the caller-provided handle inside
// the caller's transaction discipline; the package never borrows engine
// trees.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/PHPCraftdream/rush/internal/store/db"
)

// ErrUnknownAdoption reports a read against a root or attempt that has no
// adoption metadata row: a caller must treat it as "not adopted", never as
// absence of a live claim.
var ErrUnknownAdoption = errors.New("resume: unknown adoption")

// ErrAddressNotInTree reports a helper write whose address fails the
// explicit tree-membership check: an adoption root is not an actual
// batch_nodes root row (node_id = root_id), or a park cursor's
// (root_id, node_id) pair does not name a node of THAT root. It is raised
// by the helper BEFORE the insert, so callers get this typed refusal even
// though the composite foreign keys would also refuse the row; the FKs
// stay the race-safe authority for concurrent deletions.
var ErrAddressNotInTree = errors.New("resume: adoption address is not in the batch tree")

// Adoption states: claimed = a host reserved the continuation, imported =
// the tree/child sessions were re-attached, released = the claim was given
// up. The set matches the migration CHECK exactly.
const (
	AdoptionClaimed  = "claimed"
	AdoptionImported = "imported"
	AdoptionReleased = "released"
)

// Adoption is one durable per-root adoption record. Epoch is monotone per
// root; ClaimHostID names the claiming host; DispatchHostID/DispatchEpoch
// carry the epoch-scoped PHYSICAL dispatch identity (they may differ per
// adoption attempt while every logical token stays stable). CreatedAt and
// UpdatedAt are writer-supplied commit timestamps.
type Adoption struct {
	RootID         string
	Epoch          int64
	ClaimHostID    string
	State          string
	DispatchHostID string
	DispatchEpoch  int64
	CreatedAt      int64
	UpdatedAt      int64
}

// ParkCursor is the durable park-image step cursor of one parked attempt
// (root, node, logical token): adoption resumes strictly after it; it
// never moves back. Steps is the attempt's committed-step-count bound the
// helper writes beside the cursor; the storage CHECK (cursor <= steps)
// makes an out-of-bound cursor unrepresentable in the table, so this
// bound is durable, not just a validator opinion (D2). Epoch pins the
// cursor to the adoption epoch that wrote
// it. DispatchID is the EPOCH-LOCAL physical dispatch identifier of the
// attempt's current dispatch -- distinct from the stable logical token
// (Q5/R-H: callbacks fence on (epoch, dispatch_id, node); host+epoch
// alone cannot distinguish multiple node dispatches in one epoch). It is
// an identifier, never a PID. Timestamps are writer-supplied.
type ParkCursor struct {
	RootID       string
	NodeID       string
	LogicalToken int64
	DispatchID   string
	Cursor       int64
	Steps        int64
	Epoch        int64
	CreatedAt    int64
	UpdatedAt    int64
}

func validAdoptionState(s string) bool {
	return s == AdoptionClaimed || s == AdoptionImported || s == AdoptionReleased
}

func validAdoptID(s string) bool { return s != "" && len(s) <= MaxIDBytes }

// ValidateAdoption enforces the typed invariants of a new adoption row
// before any write: exact root identity, positive epoch, a naming claim
// host, a state from the migration vocabulary, and a dispatch identity
// that is either wholly absent (epoch 0, no host) or wholly present.
func ValidateAdoption(a Adoption) error {
	if !validAdoptID(a.RootID) || !validAdoptID(a.ClaimHostID) {
		return fmt.Errorf("resume: adoption address: %w", ErrValidation)
	}
	if a.Epoch <= 0 {
		return fmt.Errorf("resume: adoption epoch %d: %w", a.Epoch, ErrValidation)
	}
	if !validAdoptionState(a.State) {
		return fmt.Errorf("resume: adoption state %q: %w", a.State, ErrValidation)
	}
	if a.DispatchEpoch < 0 || (a.DispatchEpoch == 0) != (a.DispatchHostID == "") {
		return fmt.Errorf("resume: adoption dispatch identity: %w", ErrValidation)
	}
	if len(a.DispatchHostID) > MaxIDBytes {
		return fmt.Errorf("resume: adoption dispatch host: %w", ErrValidation)
	}
	return nil
}

// ValidateParkCursor enforces the typed invariants of a new park cursor
// row before any write: exact attempt address, positive logical token and
// epoch, a named epoch-local dispatch identifier, a non-negative
// cursor (adoption resumes strictly after it), and a cursor that stays
// inside the attempt's committed-step-count bound (cursor <= steps; the
// storage CHECK makes the same inequality durable, D2).
func ValidateParkCursor(c ParkCursor) error {
	if !validAdoptID(c.RootID) || !validAdoptID(c.NodeID) || !validAdoptID(c.DispatchID) {
		return fmt.Errorf("resume: park cursor address: %w", ErrValidation)
	}
	if c.LogicalToken <= 0 || c.Epoch <= 0 || c.Cursor < 0 {
		return fmt.Errorf("resume: park cursor identity: %w", ErrValidation)
	}
	if c.Steps < 0 || c.Cursor > c.Steps {
		return fmt.Errorf("resume: park cursor %d outside committed-step bound %d: %w",
			c.Cursor, c.Steps, ErrValidation)
	}
	return nil
}

// CreateAdoptionIfAbsent installs the per-root adoption record exactly
// once: a second create for the same root inserts nothing and returns
// created=false without overwriting the committed winner (no claim
// competition is implemented; the caller reads back to classify).
func CreateAdoptionIfAbsent(ctx context.Context, conn *sql.DB, a Adoption) (bool, error) {
	if err := ValidateAdoption(a); err != nil {
		return false, err
	}
	if conn == nil {
		return false, fmt.Errorf("resume: adoption create: %w", ErrValidation)
	}
	if err := checkAdoptionRootInTree(ctx, db.New(conn), a.RootID); err != nil {
		return false, err
	}
	rows, err := db.New(conn).CreateBatchAdoptionIfAbsent(ctx, db.CreateBatchAdoptionIfAbsentParams{
		RootID: a.RootID, Epoch: a.Epoch, ClaimHostID: a.ClaimHostID, State: a.State,
		DispatchHostID: a.DispatchHostID, DispatchEpoch: a.DispatchEpoch,
		CreatedAt: a.CreatedAt, UpdatedAt: a.UpdatedAt,
	})
	if err != nil {
		return false, fmt.Errorf("resume: adoption create: %w", err)
	}
	return rows > 0, nil
}

// CreateAdoptionIfAbsentTx is the transactional core of
// CreateAdoptionIfAbsent on a caller-supplied transaction handle.
func CreateAdoptionIfAbsentTx(ctx context.Context, q *db.Queries, a Adoption) (bool, error) {
	if err := ValidateAdoption(a); err != nil {
		return false, err
	}
	if err := checkAdoptionRootInTree(ctx, q, a.RootID); err != nil {
		return false, err
	}
	rows, err := q.CreateBatchAdoptionIfAbsent(ctx, db.CreateBatchAdoptionIfAbsentParams{
		RootID: a.RootID, Epoch: a.Epoch, ClaimHostID: a.ClaimHostID, State: a.State,
		DispatchHostID: a.DispatchHostID, DispatchEpoch: a.DispatchEpoch,
		CreatedAt: a.CreatedAt, UpdatedAt: a.UpdatedAt,
	})
	if err != nil {
		return false, fmt.Errorf("resume: adoption create: %w", err)
	}
	return rows > 0, nil
}

// GetAdoption reads the committed per-root adoption record. A missing row
// is ErrUnknownAdoption, never a fabricated claim.
func GetAdoption(ctx context.Context, conn *sql.DB, rootID string) (Adoption, error) {
	if !validAdoptID(rootID) {
		return Adoption{}, fmt.Errorf("resume: adoption read: %w", ErrValidation)
	}
	if conn == nil {
		return Adoption{}, fmt.Errorf("resume: adoption read: %w", ErrValidation)
	}
	row, err := db.New(conn).GetBatchAdoption(ctx, rootID)
	if errors.Is(err, sql.ErrNoRows) {
		return Adoption{}, fmt.Errorf("resume: no adoption for root %s: %w", rootID, ErrUnknownAdoption)
	}
	if err != nil {
		return Adoption{}, fmt.Errorf("resume: adoption read: %w", err)
	}
	return Adoption{
		RootID: row.RootID, Epoch: row.Epoch, ClaimHostID: row.ClaimHostID, State: row.State,
		DispatchHostID: row.DispatchHostID, DispatchEpoch: row.DispatchEpoch,
		CreatedAt: row.CreatedAt, UpdatedAt: row.UpdatedAt,
	}, nil
}

// CreateParkCursorIfAbsent installs the durable park-image step cursor of
// one attempt exactly once: a second create for the same attempt inserts
// nothing and returns created=false without overwriting (the cursor lane
// of increment B owns monotone advancement).
func CreateParkCursorIfAbsent(ctx context.Context, conn *sql.DB, c ParkCursor) (bool, error) {
	if err := ValidateParkCursor(c); err != nil {
		return false, err
	}
	if conn == nil {
		return false, fmt.Errorf("resume: park cursor create: %w", ErrValidation)
	}
	if err := checkCursorPairInTree(ctx, db.New(conn), c.RootID, c.NodeID); err != nil {
		return false, err
	}
	rows, err := db.New(conn).CreateBatchAdoptParkCursorIfAbsent(ctx, db.CreateBatchAdoptParkCursorIfAbsentParams{
		RootID: c.RootID, NodeID: c.NodeID, LogicalToken: c.LogicalToken,
		DispatchID: c.DispatchID, Cursor: c.Cursor, Steps: c.Steps, Epoch: c.Epoch,
		CreatedAt: c.CreatedAt, UpdatedAt: c.UpdatedAt,
	})
	if err != nil {
		return false, fmt.Errorf("resume: park cursor create: %w", err)
	}
	return rows > 0, nil
}

// GetParkCursor reads the committed park-image step cursor of one attempt.
// A missing row is ErrUnknownAdoption.
func GetParkCursor(ctx context.Context, conn *sql.DB, rootID, nodeID string, logicalToken int64) (ParkCursor, error) {
	if !validAdoptID(rootID) || !validAdoptID(nodeID) || logicalToken <= 0 {
		return ParkCursor{}, fmt.Errorf("resume: park cursor read: %w", ErrValidation)
	}
	if conn == nil {
		return ParkCursor{}, fmt.Errorf("resume: park cursor read: %w", ErrValidation)
	}
	row, err := db.New(conn).GetBatchAdoptParkCursor(ctx, db.GetBatchAdoptParkCursorParams{
		RootID: rootID, NodeID: nodeID, LogicalToken: logicalToken,
	})
	if errors.Is(err, sql.ErrNoRows) {
		return ParkCursor{}, fmt.Errorf("resume: no park cursor for %s/%s/%d: %w",
			rootID, nodeID, logicalToken, ErrUnknownAdoption)
	}
	if err != nil {
		return ParkCursor{}, fmt.Errorf("resume: park cursor read: %w", err)
	}
	return ParkCursor{
		RootID: row.RootID, NodeID: row.NodeID, LogicalToken: row.LogicalToken,
		DispatchID: row.DispatchID, Cursor: row.Cursor, Steps: row.Steps, Epoch: row.Epoch,
		CreatedAt: row.CreatedAt, UpdatedAt: row.UpdatedAt,
	}, nil
}

// CreateParkCursorIfAbsentTx is the transactional core of
// CreateParkCursorIfAbsent on a caller-supplied transaction handle: the
// membership check runs on the SAME transaction as the insert.
func CreateParkCursorIfAbsentTx(ctx context.Context, q *db.Queries, c ParkCursor) (bool, error) {
	if err := ValidateParkCursor(c); err != nil {
		return false, err
	}
	if err := checkCursorPairInTree(ctx, q, c.RootID, c.NodeID); err != nil {
		return false, err
	}
	rows, err := q.CreateBatchAdoptParkCursorIfAbsent(ctx, db.CreateBatchAdoptParkCursorIfAbsentParams{
		RootID: c.RootID, NodeID: c.NodeID, LogicalToken: c.LogicalToken,
		DispatchID: c.DispatchID, Cursor: c.Cursor, Steps: c.Steps, Epoch: c.Epoch,
		CreatedAt: c.CreatedAt, UpdatedAt: c.UpdatedAt,
	})
	if err != nil {
		return false, fmt.Errorf("resume: park cursor create: %w", err)
	}
	return rows > 0, nil
}

// checkAdoptionRootInTree is the explicit helper-side tree-address check
// (binding decision: enforce the exact address in the DB AND the helper):
// the address must name an ACTUAL root row (batch_nodes.node_id = root_id).
func checkAdoptionRootInTree(ctx context.Context, q *db.Queries, rootID string) error {
	n, err := q.CountBatchAdoptionRootNodes(ctx, rootID)
	if err != nil {
		return fmt.Errorf("resume: adoption root membership: %w", err)
	}
	if n == 0 {
		return fmt.Errorf("resume: root %s is not a batch_nodes root row: %w", rootID, ErrAddressNotInTree)
	}
	return nil
}

// checkCursorPairInTree is the explicit helper-side tree-address check for
// a park cursor: (root_id, node_id) must name a node of THAT root.
func checkCursorPairInTree(ctx context.Context, q *db.Queries, rootID, nodeID string) error {
	n, err := q.CountBatchAdoptCursorPairNodes(ctx, db.CountBatchAdoptCursorPairNodesParams{
		RootID: rootID, NodeID: nodeID,
	})
	if err != nil {
		return fmt.Errorf("resume: park cursor pair membership: %w", err)
	}
	if n == 0 {
		return fmt.Errorf("resume: cursor pair %s/%s is not a same-root node: %w",
			rootID, nodeID, ErrAddressNotInTree)
	}
	return nil
}
