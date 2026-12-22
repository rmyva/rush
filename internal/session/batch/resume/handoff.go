package resume

// handoff.go is the PORTABLE HANDOFF lane: a parked, fully quiesced root
// changes its reserved claim without moving any node row. A handoff is
// exactly one batch_adoptions row (root, epoch, PortableOwner, "claimed");
// the batch_nodes subtree stays on the old host/runner until a taker later
// reclaims the handed-off row and runs the ordinary host-keyed rebind
// (ClaimBatchRoot's rebind, reused unchanged). The dead-host recovery
// helper and the taker both run inside one DB transaction and roll back
// completely on any failure; every timestamp is writer-supplied.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/PHPCraftdream/rush/internal/store/db"
)

// Handoff refusals, alongside the adopt.go sentinels.
var (
	// ErrHandoffStale is the root CAS loss: the caller's observed root
	// sequence no longer matches the committed row, so nothing is written.
	ErrHandoffStale = errors.New("resume: handoff stale")
	// ErrHandoffNotPortable reports a handoff against a root whose
	// portable stamp is missing: the root cannot be handed off.
	ErrHandoffNotPortable = errors.New("resume: handoff root not portable")
)

// LeafHandoff is what one live task leaf means for a handoff.
type LeafHandoff uint8

const (
	// LeafBlocks: the leaf started and is not parked; no handoff.
	LeafBlocks LeafHandoff = iota
	// LeafParked: quiesced and uncharged on a question.
	LeafParked
	// LeafNeverStarted: nothing to resume, the taker's engine starts it.
	LeafNeverStarted
)

// ClassifyLeaf is the one definition of leaf portability, over the node row
// and its latest park image (parkSeq 0: no park history). The query
// CountBatchStopUnparkedLeaves repeats the never-started test.
func ClassifyLeaf(state string, attempts, token int64, childSession string,
	image db.BatchParkImageState, parkSeq int64,
) LeafHandoff {
	if parkSeq == 0 {
		if state == "pending" && attempts == 0 && token == 0 && childSession == "" {
			return LeafNeverStarted
		}
		return LeafBlocks
	}
	if (image.Phase != "waiting_for_answer" && image.Phase != "answered") ||
		image.Charged || !image.Quiesced {
		return LeafBlocks
	}
	return LeafParked
}

// PortableOwner is the reserved claim_host_id of a handed-off root. It is
// never a real host id. A handoff is exactly one batch_adoptions row
// (root, epoch, PortableOwner, "claimed"); the nodes stay on the old
// host/runner until a taker reclaims the row and rebinds them.
const PortableOwner = "portable-handoff"

// Handoff is one typed portable-handoff commit input. ObservedRevision is
// the root_sequence the caller read on the root batch_nodes row; Now is
// the only timestamp source of the whole transaction.
type Handoff struct {
	RootID           string
	Owner            string
	Host             string
	Runner           string
	ObservedRevision int64
	Now              int64
}

func validHandoffInput(h Handoff) error {
	if !validAdoptID(h.RootID) || !validAdoptID(h.Owner) ||
		!validAdoptID(h.Host) || !validAdoptID(h.Runner) {
		return fmt.Errorf("resume: handoff address: %w", ErrValidation)
	}
	if h.Now <= 0 {
		return fmt.Errorf("resume: handoff now %d: %w", h.Now, ErrValidation)
	}
	if h.ObservedRevision < 0 {
		return fmt.Errorf("resume: handoff observed revision %d: %w",
			h.ObservedRevision, ErrValidation)
	}
	return nil
}

// CommitHandoffTx installs the reserved handoff claim of one parked root
// inside the caller's transaction, in order: the root CAS fences the
// caller's observed revision (a miss is ErrHandoffStale and writes
// NOTHING), the portable stamp must exist (else ErrHandoffNotPortable),
// any existing adoption row is a loss (ErrClaimLost), and only then is
// the single (root, epoch 1, PortableOwner, "claimed") row inserted. No
// node, control, question, join, notice or checkpoint row is touched;
// h.Now is the only timestamp source.
func CommitHandoffTx(ctx context.Context, q *db.Queries, h Handoff) (Adoption, error) {
	if err := validHandoffInput(h); err != nil {
		return Adoption{}, err
	}
	if err := handoffRootCAS(ctx, q, h); err != nil {
		return Adoption{}, err
	}
	// The portable stamp must exist in the SAME transaction.
	if _, found, err := ReadRootProfileTx(ctx, q, h.RootID); err != nil {
		return Adoption{}, err
	} else if !found {
		return Adoption{}, fmt.Errorf("resume: root %s has no stamp: %w",
			h.RootID, ErrHandoffNotPortable)
	}
	// Any existing adoption row refuses the handoff outright.
	var existing int64
	qerr := q.PdbBatchRawQueryRow(ctx,
		"SELECT COUNT(*) FROM batch_adoptions WHERE root_id = ?1", h.RootID).
		Scan(&existing)
	if qerr != nil {
		return Adoption{}, fmt.Errorf("resume: handoff adoption read: %w", qerr)
	}
	if existing != 0 {
		return Adoption{}, fmt.Errorf("resume: root %s already adopted: %w",
			h.RootID, ErrClaimLost)
	}
	if _, err := q.PdbBatchRawExec(ctx, `INSERT INTO batch_adoptions
		(root_id, epoch, claim_host_id, state, dispatch_host_id, dispatch_epoch,
		 created_at, updated_at)
		VALUES (?1, 1, ?2, 'claimed', '', 0, ?3, ?3)`,
		h.RootID, PortableOwner, h.Now); err != nil {
		return Adoption{}, fmt.Errorf("resume: handoff adoption insert: %w", err)
	}
	return Adoption{
		RootID:      h.RootID,
		Epoch:       1,
		ClaimHostID: PortableOwner,
		State:       AdoptionClaimed,
		CreatedAt:   h.Now,
		UpdatedAt:   h.Now,
	}, nil
}

// handoffRootCAS fences the observed root_sequence on the root batch_nodes
// row; zero affected rows means a concurrent writer moved the root past the
// caller's snapshot.
func handoffRootCAS(ctx context.Context, q *db.Queries, h Handoff) error {
	res, err := q.PdbBatchRawExec(ctx, `UPDATE batch_nodes
		SET root_sequence = ?1 + 1, updated_at = ?2
		WHERE node_id = ?3 AND root_id = ?3 AND owner_session_id = ?4
		  AND host_id = ?5 AND runner_id = ?6 AND root_sequence = ?1`,
		h.ObservedRevision, h.Now, h.RootID, h.Owner, h.Host, h.Runner)
	if err != nil {
		return fmt.Errorf("resume: handoff root cas: %w", err)
	}
	if n, aerr := res.RowsAffected(); aerr != nil || n == 0 {
		return fmt.Errorf("resume: root %s at revision %d: %w",
			h.RootID, h.ObservedRevision, ErrHandoffStale)
	}
	return nil
}

// RootPaused reports, read-only, that a stamped root is portable: at least one
// live task leaf is parked on a question, and every other live one is parked
// too or never started.
func RootPaused(ctx context.Context, conn *sql.DB, rootID, owner string) (bool, error) {
	if conn == nil {
		return false, fmt.Errorf("resume: paused read: %w", ErrValidation)
	}
	return recoverPortableReads(ctx, db.New(conn), rootID, owner)
}

// CommitPauseHandoff is the running host's own handoff of a paused root, in
// one transaction: the root CAS, then RecoverPortableRootTx with h.Host as the
// only named claimer it may replace. It serves both a root that was never
// adopted and one this host resumed. ErrHandoffNotPortable means not paused.
func CommitPauseHandoff(ctx context.Context, conn *sql.DB, h Handoff) error {
	if err := validHandoffInput(h); err != nil {
		return err
	}
	if conn == nil {
		return fmt.Errorf("resume: pause handoff: %w", ErrValidation)
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("resume: pause handoff begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	q := db.New(tx)
	if err := handoffRootCAS(ctx, q, h); err != nil {
		return err
	}
	paused, err := recoverPortableReads(ctx, q, h.RootID, h.Owner)
	if err != nil {
		return err
	}
	if !paused {
		return fmt.Errorf("resume: root %s is not paused: %w", h.RootID, ErrHandoffNotPortable)
	}
	moved, err := RecoverPortableRootTx(ctx, q, h.RootID, h.Owner, h.Host, h.Now)
	if err != nil {
		return err
	}
	if !moved {
		return fmt.Errorf("resume: root %s is claimed elsewhere: %w", h.RootID, ErrClaimLost)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("resume: pause handoff commit: %w", err)
	}
	return nil
}

// CommitHandoff is the transactional wrapper of CommitHandoffTx on conn:
// one transaction, rollback on any error, commit only after the row is
// installed.
func CommitHandoff(ctx context.Context, conn *sql.DB, h Handoff) (Adoption, error) {
	if err := validHandoffInput(h); err != nil {
		return Adoption{}, err
	}
	if conn == nil {
		return Adoption{}, fmt.Errorf("resume: handoff: %w", ErrValidation)
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return Adoption{}, fmt.Errorf("resume: handoff begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	got, err := CommitHandoffTx(ctx, db.New(tx), h)
	if err != nil {
		return Adoption{}, err
	}
	if err := tx.Commit(); err != nil {
		return Adoption{}, fmt.Errorf("resume: handoff commit: %w", err)
	}
	return got, nil
}

// recoverPortableReads is the read-only precondition probe of
// RecoverPortableRootTx. Every read is root-scoped; ANY error is returned
// as-is so the caller can refuse the transfer (a partial snapshot must
// never transfer). portable=false means a failed precondition, not an
// error: the caller keeps the legacy interrupt path.
func recoverPortableReads(ctx context.Context, q *db.Queries,
	rootID, owner string,
) (portable bool, err error) {
	if _, found, err := ReadRootProfileTx(ctx, q, rootID); err != nil {
		return false, err
	} else if !found {
		return false, nil
	}
	// Live task leaves: pending/running nodes with no child nodes, scoped
	// to the owner session, each classified by ClassifyLeaf.
	rows, err := q.PdbBatchRawQuery(ctx, `SELECT node_id, state, attempts, token,
		  COALESCE(child_session_id, '') FROM batch_nodes
		WHERE root_id = ?1 AND owner_session_id = ?2 AND kind = 'task'
		  AND state IN ('pending', 'running')
		  AND NOT EXISTS (SELECT 1 FROM batch_nodes c
			WHERE c.root_id = batch_nodes.root_id
			  AND c.parent_id = batch_nodes.node_id)`, rootID, owner)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	type leafRow struct {
		node, state, child string
		attempts, token    int64
	}
	var leaves []leafRow
	for rows.Next() {
		var l leafRow
		if err := rows.Scan(&l.node, &l.state, &l.attempts, &l.token, &l.child); err != nil {
			return false, err
		}
		leaves = append(leaves, l)
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	parked := 0
	for _, l := range leaves {
		img, _, seq, err := q.LatestBatchParkImageTx(ctx, rootID, l.node)
		if err != nil {
			return false, err
		}
		switch ClassifyLeaf(l.state, l.attempts, l.token, l.child, img, seq) {
		case LeafBlocks:
			return false, nil
		case LeafParked:
			parked++
		}
	}
	if parked == 0 {
		return false, nil // nothing parked: a handoff would carry nothing to resume
	}
	// No node may sit in a transitional state.
	var transitioning int64
	if err := q.PdbBatchRawQueryRow(ctx, `SELECT COUNT(*) FROM batch_nodes
		WHERE root_id = ?1 AND state IN ('starting', 'cancelling')`, rootID).
		Scan(&transitioning); err != nil {
		return false, err
	}
	if transitioning != 0 {
		return false, nil
	}
	// No pending control request may exist for the root.
	var pending int64
	if err := q.PdbBatchRawQueryRow(ctx, `SELECT COUNT(*) FROM batch_control_requests
		WHERE root_id = ?1 AND status = 'pending'`, rootID).Scan(&pending); err != nil {
		return false, err
	}
	if pending != 0 {
		return false, nil
	}
	return true, nil
}

// RecoverPortableRootTx probes one root's portability inside the caller's
// transaction and, when every precondition holds, moves ONLY the adoption
// row to the reserved PortableOwner claim: the stamp must exist, at least one
// live task leaf must be parked and every other one parked or never started
// (ClassifyLeaf), no node may be starting or cancelling, and no pending control
// request may exist. An unreadable part returns (false, err) -- a partial
// snapshot must never transfer; a failed precondition returns (false, nil)
// so the caller keeps the legacy interrupt path. The write is one
// INSERT ... ON CONFLICT upsert whose WHERE admits only an absent row, a
// row claimed by deadHost, or a row already claimed by PortableOwner
// (stored epoch + 1; absent stores 1); any OTHER claim host returns
// (false, nil). No node, control, question, join, notice or checkpoint
// row is touched.
func RecoverPortableRootTx(ctx context.Context, q *db.Queries,
	rootID, owner, deadHost string, now int64,
) (bool, error) {
	portable, err := recoverPortableReads(ctx, q, rootID, owner)
	if err != nil || !portable {
		return false, err
	}
	// The upsert WHERE is the whole claim admission: absent, deadHost or
	// PortableOwner only; any other holder loses with zero rows written.
	res, err := q.PdbBatchRawExec(ctx, `INSERT INTO batch_adoptions
		(root_id, epoch, claim_host_id, state, dispatch_host_id, dispatch_epoch,
		 created_at, updated_at)
		VALUES (?1, 1, ?2, 'claimed', '', 0, ?4, ?4)
		ON CONFLICT (root_id) DO UPDATE SET
			epoch = batch_adoptions.epoch + 1,
			claim_host_id = ?2,
			state = 'claimed',
			dispatch_host_id = '',
			dispatch_epoch = 0,
			updated_at = ?4
		WHERE batch_adoptions.claim_host_id IN (?3, ?2)`,
		rootID, PortableOwner, deadHost, now)
	if err != nil {
		return false, fmt.Errorf("resume: portable recovery upsert: %w", err)
	}
	n, aerr := res.RowsAffected()
	if aerr != nil {
		return false, fmt.Errorf("resume: portable recovery upsert: %w", aerr)
	}
	if n == 0 {
		// Held by a host that is neither the dead one nor the reserved
		// owner: keep the legacy interrupt path.
		return false, nil
	}
	return true, nil
}

// ClaimHandedOffRoot is the taker half of a handoff: one transaction
// CAS-reclaims the reserved PortableOwner adoption row and then runs the
// ordinary single-winner rebind (checkRootOwnership and
// rebindRootHostRows, UNCHANGED) so the nodes, control requests, runner
// checkpoints (floors preserved, old rows deleted only when unreferenced)
// and timeout checkins move from c.OldHostID to the claimant exactly as in
// ClaimBatchRoot. ValidateAdoptClaim runs first; unknown/self verdicts
// refuse with zero writes. The committed handoff row IS the proof, so the
// ownership check runs with the claim's Verdict forced to VerdictDead
// (checkRootOwnership refuses an alive verdict without a Proof; the handoff
// evidence lives in the adoption row, not in a typed proof).
func ClaimHandedOffRoot(ctx context.Context, conn *sql.DB, c AdoptClaim) (Adoption, error) {
	if err := ValidateAdoptClaim(c); err != nil {
		return Adoption{}, err
	}
	if conn == nil {
		return Adoption{}, fmt.Errorf("resume: handoff claim: %w", ErrValidation)
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return Adoption{}, fmt.Errorf("resume: handoff claim begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	// Same deferral discipline as ClaimBatchRoot: the rebind moves parent
	// and child rows in one statement set, so FK checks land at COMMIT.
	if _, err := tx.ExecContext(ctx, "PRAGMA defer_foreign_keys = ON"); err != nil {
		return Adoption{}, fmt.Errorf("resume: handoff claim defer fk: %w", err)
	}
	runner := txRunner(tx)
	// Epoch-fenced CAS of the reserved row: only a row still at the
	// observed epoch, still claimed BY PortableOwner, is takeable.
	res, err := runner.ExecContext(ctx, `UPDATE batch_adoptions
		SET epoch = ?2 + 1, claim_host_id = ?3, state = 'claimed',
			dispatch_host_id = '', dispatch_epoch = 0, updated_at = ?4
		WHERE root_id = ?1 AND epoch = ?2 AND claim_host_id = ?5
		  AND state = 'claimed'`,
		c.RootID, c.ExpectedEpoch, c.ClaimantHostID, c.Now, PortableOwner)
	if err != nil {
		return Adoption{}, fmt.Errorf("resume: handoff claim cas: %w", err)
	}
	if n, aerr := res.RowsAffected(); aerr != nil || n == 0 {
		return Adoption{}, fmt.Errorf("resume: root %s is not handed off at epoch %d: %w",
			c.RootID, c.ExpectedEpoch, ErrClaimLost)
	}
	// The handoff row is the proof: force the dead verdict for the
	// ownership check (an alive verdict would demand a typed Proof; none
	// exists -- the reserved claim itself certifies the handoff).
	dead := c
	dead.Verdict = VerdictDead
	dead.Proof = nil
	if err := checkRootOwnership(ctx, runner, dead); err != nil {
		return Adoption{}, err
	}
	if err := rebindRootHostRows(ctx, runner, c); err != nil {
		return Adoption{}, err
	}
	if err := tx.Commit(); err != nil {
		return Adoption{}, fmt.Errorf("resume: handoff claim commit: %w", err)
	}
	return Adoption{
		RootID:         c.RootID,
		Epoch:          c.ExpectedEpoch + 1,
		ClaimHostID:    c.ClaimantHostID,
		State:          AdoptionClaimed,
		DispatchHostID: "",
		DispatchEpoch:  0,
		CreatedAt:      c.Now,
		UpdatedAt:      c.Now,
	}, nil
}
