// adopt.go is the PORT-C3 dormant import builder: it assembles a complete
// jobbatch.AdoptedRoot for one parked root in ONE read-only transaction (one
// snapshot). It is pure read: nothing is written. A root that is not
// portable is refused with a typed NotPortableError naming the exact cause,
// reusing the portability definition of C1's recovery
// (resume.RecoverPortableRootTx): no root profile stamp; a live task leaf
// whose latest park image is not an uncharged, quiesced waiting/answered
// image; a node starting or cancelling; a pending control request. Any
// unreadable part fails the whole build; a partial image is never returned.
package portable

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch/park"
	"github.com/PHPCraftdream/rush/internal/store/db"
)

// ErrNotPortable is the sentinel every NotPortableError chains.
var ErrNotPortable = errors.New("portable: root is not portable")

// NotPortableReason names the exact failed precondition of the portability
// definition.
type NotPortableReason string

// The reason variants, one per C1 precondition.
const (
	NotPortableNoStamp        NotPortableReason = "no_root_profile_stamp"
	NotPortableLiveLeaf       NotPortableReason = "live_leaf_not_parked"
	NotPortableTransitioning  NotPortableReason = "starting_or_cancelling_node"
	NotPortablePendingControl NotPortableReason = "pending_control_request"
)

// NotPortableError reports a root whose stored facts fail the portability
// definition. Node names the offending node when one exists.
type NotPortableError struct {
	Reason NotPortableReason
	Node   string
}

func (e *NotPortableError) Error() string {
	if e.Node == "" {
		return fmt.Sprintf("%s: %s", ErrNotPortable.Error(), e.Reason)
	}
	return fmt.Sprintf("%s: %s at %s", ErrNotPortable.Error(), e.Reason, e.Node)
}
func (e *NotPortableError) Is(target error) bool { return target == ErrNotPortable }

// adoptionRow is the batch_adoptions projection BuildAdoptedRoot needs.
type adoptionRow struct {
	Epoch         int64
	DispatchEpoch int64
	ClaimHostID   string
}

// BuildAdoptedRoot assembles the jobbatch import image of one parked root:
// the full portable.Image read plus the park ledger, the adoption epoch and
// dispatch floors, and the per-root floors (token, projection, park
// question sequence, epoch, dispatch). One read-only transaction carries
// every read; any unreadable part aborts with an UnreadableError and no
// image; a missing root row is an AbsentError; a non-portable root is
// refused with a NotPortableError before any image is built.
func BuildAdoptedRoot(ctx context.Context, conn *sql.DB, owner, root string) (*jobbatch.AdoptedRoot, error) {
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, &UnreadableError{Part: "begin", Err: err}
	}
	defer tx.Rollback()
	img, ledger, err := buildImageTx(ctx, tx, owner, root)
	if err != nil {
		return nil, err
	}
	if err := checkPortable(&img, ledger); err != nil {
		return nil, err
	}
	var ad adoptionRow
	err = tx.QueryRowContext(ctx, `SELECT epoch, dispatch_epoch, claim_host_id
FROM batch_adoptions WHERE root_id = ?`, root).Scan(&ad.Epoch, &ad.DispatchEpoch, &ad.ClaimHostID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, &UnreadableError{Part: "adoption", Err: err}
	}
	out, err := buildAdopted(&img, ledger, ad)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, &UnreadableError{Part: "commit", Err: err}
	}
	return out, nil
}

// checkPortable mirrors the C1 read-only precondition probe
// (resume.recoverPortableReads) over the already-read snapshot facts.
func checkPortable(img *Image, ledger []db.BatchParkImageRow) error {
	if !img.ProfileFound {
		return &NotPortableError{Reason: NotPortableNoStamp}
	}
	hasChildren := make(map[string]bool, len(img.Nodes))
	for _, n := range img.Nodes {
		if n.ParentID.Valid && n.ParentID.String != "" {
			hasChildren[n.ParentID.String] = true
		}
	}
	latest := make(map[string]db.BatchParkImageRow, len(ledger))
	for _, r := range ledger { // ascending projection sequence: last wins.
		latest[r.NodeID] = r
	}
	for i := range img.Nodes {
		n := &img.Nodes[i]
		if n.State == "starting" || n.State == "cancelling" {
			return &NotPortableError{Reason: NotPortableTransitioning, Node: n.NodeID}
		}
		if n.Kind != "task" || n.State != "pending" && n.State != "running" || hasChildren[n.NodeID] {
			continue
		}
		r, ok := latest[n.NodeID]
		if !ok || r.Seq == 0 ||
			(r.State.Phase != "waiting_for_answer" && r.State.Phase != "answered") ||
			r.State.Charged || !r.State.Quiesced {
			return &NotPortableError{Reason: NotPortableLiveLeaf, Node: n.NodeID}
		}
	}
	for _, c := range img.Controls {
		if c.Status == "pending" {
			return &NotPortableError{Reason: NotPortablePendingControl, Node: c.NodeID}
		}
	}
	return nil
}

// buildAdopted maps the snapshot onto an AdoptedRoot. Floors:
// TokenFloor the highest saved logical token; ProjectionFloor the highest
// node/park projection sequence; ParkSeqFloor the highest question
// sequence; Epoch the highest park-cursor/adoption epoch (at least 1);
// DispatchFloor the adoption dispatch epoch. Saved dispatch identities are
// provenance only; the receiver allocates its own.
func buildAdopted(img *Image, ledger []db.BatchParkImageRow, ad adoptionRow) (*jobbatch.AdoptedRoot, error) {
	out := &jobbatch.AdoptedRoot{
		RootID:       jobbatch.ID(img.Root),
		RootSequence: uint64(img.RootSequenceFloor),
	}
	latest := make(map[string]db.BatchParkImageRow, len(ledger))
	for _, r := range ledger {
		latest[r.NodeID] = r
	}
	cursors := make(map[string]ParkCursorImage, len(img.ParkCursors))
	for _, c := range img.ParkCursors {
		if c.Epoch > int64(out.Epoch) {
			out.Epoch = uint64(c.Epoch)
		}
		cursors[c.NodeID] = c
		if out.DispatchID == "" {
			out.DispatchID = c.DispatchID
		}
	}
	if ad.Epoch > int64(out.Epoch) {
		out.Epoch = uint64(ad.Epoch)
	}
	if out.Epoch == 0 {
		out.Epoch = 1
	}
	out.DispatchFloor = uint64(ad.DispatchEpoch)
	for i := range img.Nodes {
		n := &img.Nodes[i]
		if uint64(n.Token) > out.TokenFloor {
			out.TokenFloor = uint64(n.Token)
		}
		if uint64(n.ProjectionSequence) > out.ProjectionFloor {
			out.ProjectionFloor = uint64(n.ProjectionSequence)
		}
		if r, ok := latest[n.NodeID]; ok && uint64(r.ProjectionSequence) > out.ProjectionFloor {
			out.ProjectionFloor = uint64(r.ProjectionSequence)
		}
	}
	for _, qu := range img.Questions {
		if uint64(qu.QuestionSeq) > out.ParkSeqFloor {
			out.ParkSeqFloor = uint64(qu.QuestionSeq)
		}
	}
	for _, r := range ledger {
		if uint64(r.Seq) > out.ParkSeqFloor {
			out.ParkSeqFloor = uint64(r.Seq)
		}
	}
	live := make(map[string]bool, len(img.Nodes))
	for _, n := range img.Nodes {
		live[n.NodeID] = !jobbatch.State(n.State).Terminal()
	}
	out.Nodes = make([]jobbatch.AdoptedNode, 0, len(img.Nodes))
	for i := range img.Nodes {
		n := &img.Nodes[i]
		an := jobbatch.AdoptedNode{
			ID:      jobbatch.ID(n.NodeID),
			Parent:  jobbatch.ID(n.ParentID.String),
			Ordinal: int(n.Ordinal),
			State:   jobbatch.State(n.State),
			Cause:   jobbatch.Cause(n.Cause),
			Outcome: jobbatch.Outcome{
				State: jobbatch.State(n.OutcomeState), Code: n.OutcomeCode, Summary: n.OutcomeSummary,
			},
			Token:          uint64(n.Token),
			Attempts:       int(n.Attempts),
			Control:        jobbatch.ControlState(n.ControlState),
			ControlError:   n.ControlError,
			ControlPending: n.ControlPending == 1,
			Announced:      n.Announced == 1,
			Spec:           adoptSpec(n),
		}
		if live[n.NodeID] && n.Kind == "task" {
			p, err := adoptPark(img, latest[n.NodeID], cursors[n.NodeID], ad)
			if err != nil {
				return nil, err
			}
			if p != nil {
				an.Park = p
				an.ResumePending = an.State == jobbatch.StatePending
			}
		}
		out.Nodes = append(out.Nodes, an)
	}
	return out, nil
}

// adoptSpec rebuilds the stored specification verbatim.
func adoptSpec(n *NodeImage) jobbatch.Spec {
	if n.Kind == "task" {
		var payload json.RawMessage
		if n.TaskPayload.Valid && n.TaskPayload.String != "" {
			payload = json.RawMessage(n.TaskPayload.String)
		}
		return jobbatch.Spec{Task: &jobbatch.TaskSpec{
			Kind: n.TaskKind.String, Group: n.TaskGroup,
			Payload: payload, Timeout: nsDuration(n.TimeoutNs),
		}}
	}
	return jobbatch.Spec{Batch: &jobbatch.BatchSpec{
		Mode: jobbatch.Mode(n.Mode.String), OnFail: jobbatch.OnFail(n.OnFail.String),
		Notify: jobbatch.Notify(n.Notify.String), MaxParallel: int(n.MaxParallel),
	}}
}

func nsDuration(ns int64) time.Duration { return time.Duration(ns) }

// adoptPark rebuilds the dormant saved park image of one live leaf from the
// ledger, the park cursor and the adoption row. A leaf without park history
// yields nil.
func adoptPark(img *Image, r db.BatchParkImageRow, c ParkCursorImage, ad adoptionRow) (*park.SavedImage, error) {
	if r.Seq == 0 {
		return nil, nil
	}
	if c.Token != r.Token || c.NodeID != r.NodeID {
		return nil, &UnreadableError{Part: "park_cursor", Err: fmt.Errorf(
			"node %s token %d has no matching park cursor", r.NodeID, r.Token)}
	}
	claim := ad.ClaimHostID
	return &park.SavedImage{
		Version: park.AdoptImageVersion,
		Image: park.Image{
			RootID: img.Root, NodeID: r.NodeID, Token: uint64(r.Token),
			QuestionToken: uint64(r.State.QuestionToken), Seq: uint64(r.Seq),
			Phase: park.Phase(r.State.Phase), Charged: r.State.Charged, Quiesced: r.State.Quiesced,
		},
		Cursor: c.Cursor, Steps: c.Steps, Epoch: uint64(c.Epoch),
		ClaimHostID: claim, DispatchID: c.DispatchID,
		ProjectionSeq: uint64(r.ProjectionSequence),
	}, nil
}
