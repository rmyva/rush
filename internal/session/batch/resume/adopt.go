package resume

// adopt.go is the ADOPT store lane (#293, joint plan row 19): typed
// create-if-absent/read helpers (increment A) over the additive, dormant
// adoption tables (batch_adoptions, batch_adopt_park_cursors), plus the
// appended dormant ADOPT-B claim competition and host-keyed-row rebind
// (single-winner CAS duel; see the ADOPT-B section below). Both halves are
// dormant: nothing in the legacy flow writes these rows or calls the claim,
// and no physical process identity is ever stored -- a continuation
// re-attaches saved logical nodes (Q5), never pids. Every primitive runs on
// the caller-provided handle inside the caller's transaction discipline;
// the package never borrows engine trees.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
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

// ---------------------------------------------------------------------------
// ADOPT-B (#293, joint plan row 19): dormant store-level single-winner claim
// of a batch root plus transactional host-keyed-row rebind. DORMANT: nothing
// in the legacy flow calls this -- no production caller exists, and the
// legacy runtime recovery (BatchRecoverDeadHost and every writer it uses)
// is untouched. Liveness is TYPED INPUT ONLY: the claim never probes a host
// lock, never queries any liveness table, and trusts only the verdict a
// caller derived through the legacy dead-host probe contract
// (sessionhosts.HostLockStatus: dead/alive/unknown, plus self via
// IsOwnHostID -- see AdoptVerdictFromLockStatus). A continuation re-attaches
// saved logical nodes (Q5): the rebind rewrites host/runner identity only,
// never a pid, and never seeds a lower sequence floor.
//
// One DB transaction covers the adoption CAS and every rebind statement;
// any failure rolls the whole thing back. The transaction defers FK checks
// (PRAGMA defer_foreign_keys) so the host_id rebind across batch_nodes,
// batch_control_requests, batch_runner_checkpoints and
// batch_timeout_checkins stays atomic even though the parent rows (the
// batch_nodes subtree) and their children move in the same statement set;
// any residual FK violation surfaces at COMMIT and rolls back everything.
// ---------------------------------------------------------------------------

// AdoptVerdict is the typed liveness input of a claim. It mirrors the
// legacy dead-host probe vocabulary (sessionhosts.HostLockStatus plus the
// self-probe guard): dead = lock won / lock file absent, alive = another
// process holds the lock, unknown = the probe could not decide, self = the
// host id belongs to this process. Claim code never derives these values
// itself; a caller runs the real probe and passes the verdict in.
type AdoptVerdict string

// Claim verdicts (exact vocabulary).
const (
	VerdictDead    AdoptVerdict = "dead"
	VerdictAlive   AdoptVerdict = "alive"
	VerdictUnknown AdoptVerdict = "unknown"
	VerdictSelf    AdoptVerdict = "self"
)

func validAdoptVerdict(v AdoptVerdict) bool {
	switch v {
	case VerdictDead, VerdictAlive, VerdictUnknown, VerdictSelf:
		return true
	}
	return false
}

// AdoptVerdictFromLockStatus maps the legacy dead-host probe contract onto
// the typed claim verdict, so a caller reuses the existing probe instead of
// reimplementing host liveness: HostStatusDead/Alive/Unknown map 1:1 and a
// host id that passes sessionhosts.IsOwnHostID is Self (the shared probe
// refuses it with ErrProbeOwnHost, which the caller surfaces as Self).
func AdoptVerdictFromLockStatus(status sessionhosts.HostLockStatus, isSelf bool) AdoptVerdict {
	if isSelf {
		return VerdictSelf
	}
	switch status {
	case sessionhosts.HostStatusDead:
		return VerdictDead
	case sessionhosts.HostStatusAlive:
		return VerdictAlive
	default:
		return VerdictUnknown
	}
}

// AdoptHandoffProof is the optional plain-value handoff evidence an ALIVE
// verdict must carry: the previous host id, the previous runner identity
// whose input is closed, and whether the old host's quiescence join
// completed. Everything is a plain value; validation is purely typed
// (presence, both booleans true, equality with the claim's old host).
// No liveness is ever re-derived from a proof.
type AdoptHandoffProof struct {
	OldHostID        string // must equal the claim's OldHostID
	OldRunnerID      string // runner whose input is closed
	RunnerClosed     bool   // the old runner's input was closed
	QuiescenceJoined bool   // the old host's quiescence joined
}

// AdoptClaim is one dormant single-winner claim of a batch root plus its
// host-keyed-row rebind. ExpectedEpoch is the caller-OBSERVED epoch, never
// the desired one: 0 means the caller observed no adoption row (absent),
// and the stored epoch is ALWAYS computed as ExpectedEpoch+1 inside the
// transaction. An absent row requires ExpectedEpoch == 0 and stores exactly
// 1; a released row is reclaimed by a CAS that matches the observed epoch
// exactly (storing ExpectedEpoch+1), so a stale caller can never take a
// released epoch later than the one it observed; a claimed/imported row
// refuses EVERY claimant (including the same host) as ErrClaimLost. A
// negative ExpectedEpoch is a validation error; a zero ExpectedEpoch
// against an existing row always loses. NewRunnerID is the rebind's runner
// identity; OldHostID names the host whose rows move to the claimant (the
// rebind is root-scoped, so any other root on that same host is never
// touched). After the epoch fence, the claim transaction reads the root's
// batch_nodes ownership: the root must exist, at least one node must sit on
// OldHostID, no root node may sit on a different nonempty host, and for an
// ALIVE verdict every nonempty root runner_id must equal the proof's
// OldRunnerID (a multirunner root refuses a one-runner proof). A refusal
// rolls the whole transaction back.
type AdoptClaim struct {
	RootID         string
	ClaimantHostID string
	NewRunnerID    string
	OldHostID      string
	Verdict        AdoptVerdict
	Proof          *AdoptHandoffProof // required iff Verdict == VerdictAlive
	ExpectedEpoch  int64
	Now            int64
}

// Adoption claim typed refusals.
var (
	// ErrClaimLost is the CAS/competition loss: another claimant committed
	// first, the row is held, or the observed epoch is stale. The loser
	// committed NOTHING.
	ErrClaimLost = errors.New("resume: adoption claim lost")
	// ErrClaimRefused is the COMMON verdict-refusal classification: every
	// distinct verdict error below also chains it, so callers can classify
	// "refused" while still distinguishing the exact verdict fault.
	ErrClaimRefused = errors.New("resume: adoption claim refused")
	// ErrClaimRefusedUnknown: the probe could not decide liveness -- refuse.
	ErrClaimRefusedUnknown = errors.New("resume: unknown verdict cannot claim")
	// ErrClaimRefusedSelf: the host id belongs to this process -- refuse.
	ErrClaimRefusedSelf = errors.New("resume: self verdict cannot claim")
	// ErrClaimRefusedNoProof: alive without ANY handoff proof -- refuse.
	ErrClaimRefusedNoProof = errors.New("resume: alive verdict without handoff proof")
	// ErrClaimRefusedIncompleteProof: alive with a proof missing fields or
	// closed/joined flags -- refuse.
	ErrClaimRefusedIncompleteProof = errors.New("resume: incomplete handoff proof")
	// ErrClaimRefusedProofMismatch: alive with a proof naming a different
	// old host than the claim -- refuse.
	ErrClaimRefusedProofMismatch = errors.New("resume: handoff proof host mismatch")
	// ErrClaimRefusedOwnerMismatch: the root's committed batch_nodes
	// ownership inside the claim transaction does not match the caller's
	// old-host/proof runner binding -- the caller's probe observed a
	// different tree than the one the row now names. The transaction rolls
	// back; also chains ErrClaimRefused.
	ErrClaimRefusedOwnerMismatch = errors.New("resume: adoption claim owner mismatch")
)

// ValidateAdoptClaim enforces the typed claim invariants before any write:
// exact addresses, a non-negative observed epoch (negative is a validation
// error; 0 means the caller observed no row), a verdict from the
// vocabulary, and -- purely, from the typed input alone -- an ALIVE verdict
// carrying a complete, matching handoff proof. Unknown/self refuse
// outright; dead needs no proof.
func ValidateAdoptClaim(c AdoptClaim) error {
	if !validAdoptID(c.RootID) || !validAdoptID(c.ClaimantHostID) ||
		!validAdoptID(c.NewRunnerID) || !validAdoptID(c.OldHostID) {
		return fmt.Errorf("resume: adoption claim address: %w", ErrValidation)
	}
	if c.ExpectedEpoch < 0 {
		return fmt.Errorf("resume: adoption claim expected epoch %d: %w", c.ExpectedEpoch, ErrValidation)
	}
	if !validAdoptVerdict(c.Verdict) {
		return fmt.Errorf("resume: adoption claim verdict %q: %w", c.Verdict, ErrValidation)
	}
	switch c.Verdict {
	case VerdictUnknown:
		return fmt.Errorf("resume: unknown verdict cannot claim: %w %w", ErrClaimRefusedUnknown, ErrClaimRefused)
	case VerdictSelf:
		return fmt.Errorf("resume: self verdict cannot claim: %w %w", ErrClaimRefusedSelf, ErrClaimRefused)
	case VerdictAlive:
		p := c.Proof
		if p == nil {
			return fmt.Errorf("resume: alive verdict without handoff proof: %w %w",
				ErrClaimRefusedNoProof, ErrClaimRefused)
		}
		if !validAdoptID(p.OldHostID) || !validAdoptID(p.OldRunnerID) ||
			!p.RunnerClosed || !p.QuiescenceJoined {
			return fmt.Errorf("resume: incomplete handoff proof: %w %w",
				ErrClaimRefusedIncompleteProof, ErrClaimRefused)
		}
		if p.OldHostID != c.OldHostID {
			return fmt.Errorf("resume: handoff proof host %q != claim host %q: %w %w",
				p.OldHostID, c.OldHostID, ErrClaimRefusedProofMismatch, ErrClaimRefused)
		}
	}
	return nil
}

// txRunner is the statement surface the claim/rebind SQL runs on: the
// transaction handle, so every statement shares one transaction.
type txRunner interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// ClaimBatchRoot takes the single-winner adoption claim of one batch root
// and rebinds every host-keyed row of THAT root to the claimant, all in
// one DB transaction on conn. Verdicts dead/alive/unknown/self and the
// optional handoff proof are validated purely (typed input only, never
// queried). The adoption CAS is epoch-fenced on the caller-OBSERVED epoch:
// an absent row requires ExpectedEpoch 0 and stores exactly 1 (a concurrent
// winner's committed row turns the insert into ErrClaimLost); a released
// row is reclaimed only by a CAS matching the observed epoch exactly and
// state 'released', storing ExpectedEpoch+1 (a stale caller can never take
// a released epoch later than the one it observed, and a zero observed
// epoch against an existing row always loses); a stored claimed/imported
// row refuses EVERY claimant, including the same host, as ErrClaimLost.
// After the fence the transaction reads the root's batch_nodes ownership and
// refuses a caller whose old host or (for alive) proof runner does not match
// the committed rows (ErrClaimRefusedOwnerMismatch); the refusal rolls the
// adoption write back. The same
// transaction rebinds batch_nodes (host_id, runner_id),
// batch_control_requests (host_id, runner_id),
// batch_runner_checkpoints (host_id, runner_id composite key, moving each
// old runner's checkpoint row and never seeding a lower sequence) and
// batch_timeout_checkins (host_id), strictly scoped to the target root --
// no other root, even on the same old host, is touched. All stored
// sequence floors are preserved. Any failure rolls back the adoption, the
// rebind and the floors together.
func ClaimBatchRoot(ctx context.Context, conn *sql.DB, c AdoptClaim) (Adoption, error) {
	if err := ValidateAdoptClaim(c); err != nil {
		return Adoption{}, err
	}
	if conn == nil {
		return Adoption{}, fmt.Errorf("resume: adoption claim: %w", ErrValidation)
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return Adoption{}, fmt.Errorf("resume: adoption claim begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	// Host rebinds move parent (batch_nodes) and child rows in the same
	// statement set; FK NO ACTION cannot see a consistent intermediate
	// state, so the checks are deferred to COMMIT for this transaction
	// only. A residual violation fails the commit and everything rolls
	// back (atomic rollback test).
	if _, err := tx.ExecContext(ctx, "PRAGMA defer_foreign_keys = ON"); err != nil {
		return Adoption{}, fmt.Errorf("resume: adoption claim defer fk: %w", err)
	}
	runner := txRunner(tx)
	got, err := claimAdoptionRow(ctx, runner, c)
	if err != nil {
		return Adoption{}, err
	}
	if err := rebindRootHostRows(ctx, runner, c); err != nil {
		return Adoption{}, err
	}
	if err := tx.Commit(); err != nil {
		return Adoption{}, fmt.Errorf("resume: adoption claim commit: %w", err)
	}
	return got, nil
}

// claimAdoptionRow is the epoch-fenced create-or-CAS half of the claim, on
// the transaction runner. The SQL predicates are the only fence: an absent
// row is created at exactly epoch 1 (ExpectedEpoch must be 0); an existing
// row is taken only while it is 'released' AND still at the observed epoch
// (stored epoch = ExpectedEpoch+1). Every miss (held row, stale observed
// epoch, zero observed against an existing row, concurrent winner) is the
// typed loss ErrClaimLost, classified BEFORE the ownership check. An
// ownership refusal returns an error and the caller's transaction rolls the
// adoption write back with everything else.
func claimAdoptionRow(ctx context.Context, runner txRunner, c AdoptClaim) (Adoption, error) {
	won := Adoption{
		RootID: c.RootID, Epoch: c.ExpectedEpoch + 1, ClaimHostID: c.ClaimantHostID,
		State: AdoptionClaimed, CreatedAt: c.Now, UpdatedAt: c.Now,
	}
	var epoch int64
	err := runner.QueryRowContext(ctx, "SELECT epoch FROM batch_adoptions WHERE root_id = ?1", c.RootID).Scan(&epoch)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		if c.ExpectedEpoch != 0 {
			return Adoption{}, fmt.Errorf("resume: absent root %s refuses expected epoch %d (absent requires 0): %w",
				c.RootID, c.ExpectedEpoch, ErrClaimLost)
		}
		res, ierr := runner.ExecContext(ctx, `INSERT INTO batch_adoptions
			(root_id, epoch, claim_host_id, state, dispatch_host_id, dispatch_epoch, created_at, updated_at)
			VALUES (?1, ?2, ?3, 'claimed', '', 0, ?4, ?4)
			ON CONFLICT (root_id) DO NOTHING`, c.RootID, c.ExpectedEpoch+1, c.ClaimantHostID, c.Now)
		if ierr != nil {
			return Adoption{}, fmt.Errorf("resume: adoption claim insert: %w", ierr)
		}
		if n, aerr := res.RowsAffected(); aerr == nil && n == 0 {
			return Adoption{}, fmt.Errorf("resume: root %s already claimed: %w", c.RootID, ErrClaimLost)
		}
	case err != nil:
		return Adoption{}, fmt.Errorf("resume: adoption claim read: %w", err)
	default:
		res, uerr := runner.ExecContext(ctx, `UPDATE batch_adoptions
			SET epoch = ?2, claim_host_id = ?3, state = 'claimed', dispatch_host_id = '',
				dispatch_epoch = 0, updated_at = ?4
			WHERE root_id = ?1 AND epoch = ?5 AND state = 'released'`, c.RootID, c.ExpectedEpoch+1,
			c.ClaimantHostID, c.Now, c.ExpectedEpoch)
		if uerr != nil {
			return Adoption{}, fmt.Errorf("resume: adoption reclaim: %w", uerr)
		}
		if n, aerr := res.RowsAffected(); aerr != nil || n == 0 {
			return Adoption{}, fmt.Errorf("resume: root %s at epoch %d is not claimable at observed %d: %w",
				c.RootID, epoch, c.ExpectedEpoch, ErrClaimLost)
		}
	}
	if oerr := checkRootOwnership(ctx, runner, c); oerr != nil {
		return Adoption{}, oerr
	}
	return won, nil
}

// checkRootOwnership binds the caller's old-host identity (and, for an
// ALIVE verdict, the proof's single old runner) to the root's COMMITTED
// batch_nodes rows, INSIDE the claim transaction and BEFORE the rebind: the
// root must exist, at least one node must sit on OldHostID, no root node
// may sit on a different nonempty host, and for alive every nonempty root
// runner_id must equal the proof's OldRunnerID (a multirunner root refuses
// a one-runner proof). Any mismatch is the typed owner-mismatch refusal;
// the caller's transaction rolls back.
func checkRootOwnership(ctx context.Context, runner txRunner, c AdoptClaim) error {
	owners, err := runnerQueryColumn(ctx, runner,
		"SELECT DISTINCT host_id FROM batch_nodes WHERE root_id = ?1", c.RootID)
	if err != nil {
		return fmt.Errorf("resume: adoption claim ownership read: %w", err)
	}
	if len(owners) == 0 {
		return fmt.Errorf("resume: root %s has no batch_nodes rows: %w %w",
			c.RootID, ErrClaimRefusedOwnerMismatch, ErrClaimRefused)
	}
	hasOld := false
	for _, h := range owners {
		if h == c.OldHostID {
			hasOld = true
			continue
		}
		if h != "" {
			return fmt.Errorf("resume: root %s holds nodes on host %q, not only %q: %w %w",
				c.RootID, h, c.OldHostID, ErrClaimRefusedOwnerMismatch, ErrClaimRefused)
		}
	}
	if !hasOld {
		return fmt.Errorf("resume: root %s holds no nodes on old host %q: %w %w",
			c.RootID, c.OldHostID, ErrClaimRefusedOwnerMismatch, ErrClaimRefused)
	}
	if c.Verdict != VerdictAlive {
		return nil
	}
	// Defense in depth: an alive verdict that reaches here without a proof
	// (validation bypassed) is a typed refusal, never a nil dereference.
	if c.Proof == nil {
		return fmt.Errorf("resume: alive verdict without handoff proof: %w %w",
			ErrClaimRefusedNoProof, ErrClaimRefused)
	}
	runners, err := runnerQueryColumn(ctx, runner,
		"SELECT DISTINCT runner_id FROM batch_nodes WHERE root_id = ?1 AND runner_id != ''", c.RootID)
	if err != nil {
		return fmt.Errorf("resume: adoption claim ownership runners: %w", err)
	}
	for _, r := range runners {
		if r != c.Proof.OldRunnerID {
			return fmt.Errorf("resume: root %s is multirunner (%q != proof runner %q): a one-runner proof cannot adopt it: %w %w",
				c.RootID, r, c.Proof.OldRunnerID, ErrClaimRefusedOwnerMismatch, ErrClaimRefused)
		}
	}
	return nil
}

// rebindRootHostRows moves every host-keyed row of the target root from
// the old host to the claimant, on the same transaction runner. Strictly
// root-scoped: another root on the same old host is never touched. All
// stored sequence floors are preserved (checkpoint moves take the greater
// sequence and never seed a lower one).
func rebindRootHostRows(ctx context.Context, runner txRunner, c AdoptClaim) error {
	// batch_runner_checkpoints: host+runner keyed (no root column), so the
	// old runners of THIS root must be read from its batch_nodes rows
	// BEFORE the batch_nodes rebind overwrites runner_id. Source runners
	// are strictly bound to the OLD HOST: a runner that appears only on an
	// empty-host row of this root is NOT this claim's old identity, and its
	// (OldHostID, runner) checkpoint -- if one exists from another/rootless
	// writer -- must never be imported into the taker's floor.
	oldRunners, err := runnerQueryColumn(ctx, runner,
		"SELECT DISTINCT runner_id FROM batch_nodes WHERE root_id = ?1 AND host_id = ?2 AND runner_id != ''",
		c.RootID, c.OldHostID)
	if err != nil {
		return fmt.Errorf("resume: rebind checkpoint runners: %w", err)
	}
	// batch_nodes: every row of the target root, host and runner identity.
	if _, err := runner.ExecContext(ctx,
		"UPDATE batch_nodes SET host_id = ?2, runner_id = ?3, updated_at = ?4 WHERE root_id = ?1",
		c.RootID, c.ClaimantHostID, c.NewRunnerID, c.Now); err != nil {
		return fmt.Errorf("resume: rebind batch_nodes: %w", err)
	}
	// batch_control_requests: every row of the target root.
	if _, err := runner.ExecContext(ctx,
		"UPDATE batch_control_requests SET host_id = ?2, runner_id = ?3 WHERE root_id = ?1",
		c.RootID, c.ClaimantHostID, c.NewRunnerID); err != nil {
		return fmt.Errorf("resume: rebind batch_control_requests: %w", err)
	}
	for _, oldRunner := range oldRunners {
		if _, err := runner.ExecContext(ctx, `INSERT INTO batch_runner_checkpoints
			(host_id, runner_id, sequence, event_type, final, created_at, updated_at)
			SELECT ?2, ?3, sequence, event_type, final, created_at, updated_at
			FROM batch_runner_checkpoints WHERE host_id = ?1 AND runner_id = ?4
			ON CONFLICT (host_id, runner_id) DO UPDATE SET
				sequence = MAX(sequence, excluded.sequence),
				updated_at = MAX(updated_at, excluded.updated_at)`,
			c.OldHostID, c.ClaimantHostID, c.NewRunnerID, oldRunner); err != nil {
			return fmt.Errorf("resume: rebind checkpoint %s: %w", oldRunner, err)
		}
		// The old checkpoint row is deleted ONLY when no batch_nodes row still
		// references this old host/runner: batch_runner_checkpoints is keyed
		// (host_id, runner_id) with NO root column -- it is
		// runner-incarnation-wide (rootless capacity_available/release
		// transitions write it), and batch_nodes admits several roots on the
		// same host+runner. Another root sharing the old identity must keep
		// its checkpoint row byte-for-byte; the taker still received the
		// copied/max floor above.
		if _, err := runner.ExecContext(ctx, `DELETE FROM batch_runner_checkpoints
			WHERE host_id = ?1 AND runner_id = ?2
			  AND NOT EXISTS (SELECT 1 FROM batch_nodes
				WHERE host_id = ?1 AND runner_id = ?2)`,
			c.OldHostID, oldRunner); err != nil {
			return fmt.Errorf("resume: rebind checkpoint cleanup %s: %w", oldRunner, err)
		}
	}
	// batch_timeout_checkins: every row of the target root, host identity.
	if _, err := runner.ExecContext(ctx,
		"UPDATE batch_timeout_checkins SET host_id = ?2 WHERE root_id = ?1",
		c.RootID, c.ClaimantHostID); err != nil {
		return fmt.Errorf("resume: rebind batch_timeout_checkins: %w", err)
	}
	return nil
}

// runnerQueryColumn collects a single text column of rows from the runner.
func runnerQueryColumn(ctx context.Context, runner txRunner, query string, args ...any) ([]string, error) {
	r, err := runner.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	var out []string
	for r.Next() {
		var s string
		if err := r.Scan(&s); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, r.Err()
}

// receiptWalkPageSize bounds each backward page of the receipt ownership
// walk, so the delivery transaction never loads the whole session history.
const receiptWalkPageSize = 64

// receiptOwnedByGeneration proves the receipt tool result is owned by the
// generation: walking the owner session NEWEST-FIRST in bounded pages from
// the receipt backwards, the nearest preceding assistant message that carries
// the generation's tool call at the generation's position must be exactly the
// generation's assistant message. A receipt that follows a DIFFERENT
// assistant message with the same shared provider call id belongs to that
// sibling generation and is refused. The keyset pair
// ListMessagesBySessionAtCreatedAt (the receipt's boundary second, with the
// rowid tiebreaker) and ListMessagesBySessionOlderThanCreatedAt (older
// seconds, (created_at DESC, rowid DESC)) reproduces the same deterministic
// order as a full ListMessagesBySession scan without the unbounded read: the
// receipt's own row anchors the boundary so no receipt/assistant pair at a
// page edge is skipped or double-counted.
func receiptOwnedByGeneration(ctx context.Context, q *db.Queries, owner, receipt string, gen JoinKey) error {
	recMsg, err := q.GetMessage(ctx, receipt)
	if err != nil || recMsg.SessionID != owner {
		return fmt.Errorf("resume: receipt %s is not in owner %s history: %w", receipt, owner, ErrValidation)
	}
	mismatch := false
	// examine reports whether the walk must stop; it stops at the nearest
	// preceding assistant carrying the call, recording a sibling-generation
	// refusal when that assistant is not the generation's.
	examine := func(m db.Message) bool {
		if m.Role != "assistant" || !assistantCarriesCall(m.Parts, gen.CallPosition, gen.ToolCallID) {
			return false
		}
		if m.ID != gen.AssistantMessageID {
			mismatch = true
		}
		return true
	}
	verdict := func() error {
		if mismatch {
			return fmt.Errorf("resume: receipt %s answers the call of a sibling assistant, not generation %s: %w",
				receipt, gen.AssistantMessageID, ErrJoinBindingMismatch)
		}
		return nil
	}
	// Boundary second: keep only rows strictly older than the receipt in the
	// (created_at DESC, rowid DESC) order -- atRows (and boundary) are already
	// newest-first, scanned nearest-first like the receiptAt-1 walk it
	// replaces.
	atRows, err := q.ListMessagesBySessionAtCreatedAt(ctx, db.ListMessagesBySessionAtCreatedAtParams{
		SessionID: owner, CreatedAt: recMsg.CreatedAt,
	})
	if err != nil {
		return err
	}
	boundary := make([]db.Message, 0, len(atRows))
	sawReceipt := false
	for _, r := range atRows {
		if r.Message.ID == receipt {
			sawReceipt = true
			continue
		}
		if sawReceipt {
			boundary = append(boundary, r.Message)
		}
	}
	if !sawReceipt {
		return fmt.Errorf("resume: receipt %s is not in owner %s history: %w", receipt, owner, ErrValidation)
	}
	for i := range boundary {
		if examine(boundary[i]) {
			return verdict()
		}
	}
	cursor := recMsg.CreatedAt
	for {
		page, err := q.ListMessagesBySessionOlderThanCreatedAt(ctx, db.ListMessagesBySessionOlderThanCreatedAtParams{
			SessionID: owner, CreatedAt: cursor, Limit: receiptWalkPageSize,
		})
		if err != nil {
			return err
		}
		if len(page) == 0 {
			break
		}
		last := page[len(page)-1].CreatedAt
		rows := page
		if len(page) == receiptWalkPageSize {
			// created_at is in seconds: a full page may end inside a second,
			// and the next page starts strictly older, so read that second
			// whole instead of dropping the rest of it.
			same, err := q.ListMessagesBySessionAtCreatedAt(ctx, db.ListMessagesBySessionAtCreatedAtParams{
				SessionID: owner, CreatedAt: last,
			})
			if err != nil {
				return err
			}
			rows = make([]db.Message, 0, len(page)+len(same))
			for _, m := range page {
				if m.CreatedAt > last {
					rows = append(rows, m)
				}
			}
			for _, r := range same {
				rows = append(rows, r.Message)
			}
		}
		// Newest-first: the NEAREST preceding assistant wins.
		for i := range rows {
			if examine(rows[i]) {
				return verdict()
			}
		}
		cursor = last
	}
	return fmt.Errorf("resume: receipt %s has no preceding assistant call %s@%d: %w",
		receipt, gen.ToolCallID, gen.CallPosition, ErrJoinBindingMismatch)
}
