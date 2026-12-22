package portable

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"

	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch/park"
	"github.com/PHPCraftdream/rush/internal/store/db"
)

// settled states, mirroring the engine's causeState (jobbatch/engine.go);
// D1's stop intent latches 'stop' unless a cause was already recorded.
func causeTerminalState(cause string) string {
	switch jobbatch.Cause(cause) {
	case jobbatch.CauseStop:
		return string(jobbatch.StateCancelled)
	case jobbatch.CauseTimeout:
		return string(jobbatch.StateTimedOut)
	case jobbatch.CauseHostClosing:
		return string(jobbatch.StateInterrupted)
	case jobbatch.CauseStopOnFail:
		return string(jobbatch.StateSkipped)
	}
	return string(jobbatch.StateFailed)
}

// StopAndProjectParkedRoot atomically records and settles a confirmed parked stop.
func StopAndProjectParkedRoot(ctx context.Context, conn *sql.DB, request StopRequest) (StopReceipt, error) {
	return inStopTx(ctx, conn, request, func(ctx context.Context, q *db.Queries, request StopRequest) (StopReceipt, error) {
		if _, err := stopParkedRootTx(ctx, q, request); err != nil {
			return StopReceipt{}, err
		}
		return projectStoppedRootTx(ctx, q, request, false)
	})
}

// ProjectStoppedRoot settles a stop recorded by StopParkedRoot for the same
// owner, root, node and request id. Refusals write NOTHING and carry the
// D1 typed errors: unknown root/owner/target (ErrStopUnknown), a root with
// no adoption row or a target that is not a parked handoff (ErrStopOwned),
// a subtree leaf not fully parked (ErrStopContainment), and a request id
// that does not name an answered receipt of this exact stop (ErrStopConflict
// — including a request never recorded and one still pending). The
// ownership fence runs BEFORE replay: a released adoption replays its
// stored receipt only under a handed-off/dead verdict; a live or unknown
// verdict is ErrStopOwned with zero writes. Settlement mirrors the live
// engine's commit for the same transition (oracle: sessionbatch
// batchProjectRoot, batch_commit.go batchNodeUpdate / batchCommitNotice,
// batch_delivery_store.go batchProjectParkTx): the root sequence advances
// by one for EVERY settled transition (root and subtree targets alike) and
// the settled node and park rows are stamped at the fresh sequence; every
// node of the target's subtree settles (leaves first, ancestors bottom-up,
// root last); each live leaf gains ONE 'cancel' park image (charged=0,
// quiesced=1, fresh projection sequence). Notices mirror engine.go
// selectNotices: the root notice for a root target always; a settled node
// under a notify='each' parent with no notify='all' ancestor and not the
// sole child of an also-settled parent — ordinals are the notice slice
// positions in the engine's postorder, counters are the engine's counts()
// of the notice node's subtree over the final leaf states (already
// terminal leaves included). A pending owner_stop:* control request on the
// root forces wake=0 (batch_store.go:470-475) and a void-delivered root
// keeps delivery void (the live path skips the notice update). The handoff
// adoption is released ONLY by a stop of the whole root; a subtree
// settlement leaves it claimed so the rest of the root stays parked,
// handed off, claimable and stoppable. ONE transaction on the caller's
// *sql.DB, same pattern as StopParkedRoot. Its one production path is the
// handoff expiry (expire.go); no command, no flag.
func ProjectStoppedRoot(ctx context.Context, conn *sql.DB, request StopRequest) (StopReceipt, error) {
	return inStopTx(ctx, conn, request, func(ctx context.Context, q *db.Queries, request StopRequest) (StopReceipt, error) {
		return projectStoppedRootTx(ctx, q, request, false)
	})
}

// projectStoppedRootTx is ProjectStoppedRoot inside the caller's
// transaction; expired marks the outcome of an unclaimed handoff.
func projectStoppedRootTx(ctx context.Context, q *db.Queries, request StopRequest, expired bool) (StopReceipt, error) {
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
	// Ownership first: a root never handed off has no adoption row at all,
	// and a live/unknown verdict is refused even for a replay of an
	// already-released (settled) stop. Only a released row under a
	// handed-off/dead verdict replays its stored receipt.
	adoption, err := q.GetBatchAdoption(ctx, request.RootID)
	if errors.Is(err, sql.ErrNoRows) {
		return StopReceipt{}, fmt.Errorf("portable stop: no adoption for root %s: %w", request.RootID, ErrStopOwned)
	}
	if err != nil {
		return StopReceipt{}, err
	}
	settled := adoption.State == resume.AdoptionReleased
	if settled {
		if request.Ownership == StopOwnershipLive || request.Ownership == StopOwnershipUnknown {
			return StopReceipt{}, fmt.Errorf("portable stop: ownership %q on settled root: %w",
				request.Ownership, ErrStopOwned)
		}
	} else if err := stopHandoffVerified(ctx, q, request); err != nil {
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
	// The recorded receipt: an answered row for this exact request id,
	// owner, root, node and host. A missing or pending row means the stop
	// was never recorded — refuse before any write.
	row, err := q.GetBatchControlRequest(ctx, db.GetBatchControlRequestParams{
		RequestID: request.RequestID, RootID: request.RootID,
		HostID: root.HostID, OwnerSessionID: request.OwnerSessionID,
	})
	if errors.Is(err, sql.ErrNoRows) {
		return StopReceipt{}, fmt.Errorf("portable stop: request %s not recorded: %w",
			request.RequestID, ErrStopConflict)
	}
	if err != nil {
		return StopReceipt{}, err
	}
	if row.NodeID != request.NodeID || row.Status != "answered" || row.AnswerCode != stopAnswerCode {
		return StopReceipt{}, fmt.Errorf("portable stop: request %s on node %s: %w",
			request.RequestID, row.NodeID, ErrStopConflict)
	}
	receipt := StopReceipt{
		RequestID: row.RequestID, RootID: row.RootID, NodeID: row.NodeID,
		AnswerCode: row.AnswerCode, AnswerSequence: row.AnswerSequence.Int64,
		AnsweredAt: row.AnsweredAt.Int64,
	}
	done, err := projectStoppedSubtree(ctx, q, request, root, expired)
	if err != nil {
		return StopReceipt{}, err
	}
	if done || settled {
		receipt.Replayed = true
		return receipt, nil
	}
	// Only a stop of the WHOLE root releases the handoff; a subtree
	// settlement keeps the row claimed so the rest of the root stays
	// parked, handed off, claimable and stoppable.
	if request.NodeID == request.RootID {
		released, err := q.BatchRecoveryReleaseAdoption(ctx, db.BatchRecoveryReleaseAdoptionParams{
			RootID: request.RootID, ClaimHost: HandoffClaimHost, UpdatedAt: request.Now,
		})
		if err != nil {
			return StopReceipt{}, err
		}
		if released != 1 {
			return StopReceipt{}, fmt.Errorf("portable stop: adoption %s/%s: %w",
				adoption.State, adoption.ClaimHostID, ErrStopOwned)
		}
	}
	return receipt, nil
}

// subtreeEntry is one fetched node row of the target's subtree: its depth
// below the target and its child count inside the subtree.
type subtreeEntry struct {
	db.BatchNode
	depth    int
	children int
}

// loadSubtree reads every node row of the target's subtree and orders it
// engine-style: leaves first (by node id), then internal nodes bottom-up
// (deepest first), the target's top last. The engine settles in this order
// (cancel walks the tree, settle runs children before parents).
func loadSubtree(ctx context.Context, q *db.Queries, request StopRequest) ([]subtreeEntry, error) {
	ids, err := q.ListBatchStopSubtreeNodes(ctx, db.ListBatchStopSubtreeNodesParams{
		RootID: request.RootID, OwnerSessionID: request.OwnerSessionID, NodeID: request.NodeID,
	})
	if err != nil {
		return nil, err
	}
	byID := make(map[string]subtreeEntry, len(ids))
	for _, id := range ids {
		row, err := q.GetBatchNode(ctx, db.GetBatchNodeParams{
			RootID: request.RootID, NodeID: id, OwnerSessionID: request.OwnerSessionID,
		})
		if err != nil {
			return nil, err
		}
		byID[id] = subtreeEntry{BatchNode: row}
	}
	depth := func(id string) int {
		d := 0
		for p := byID[id].ParentID; p.Valid && p.String != ""; p = byID[p.String].ParentID {
			d++
		}
		return d
	}
	out := make([]subtreeEntry, 0, len(ids))
	for id, e := range byID {
		e.depth = depth(id)
		for _, other := range byID {
			if other.ParentID.Valid && other.ParentID.String == id {
				e.children++
			}
		}
		byID[id] = e
		out = append(out, e)
	}
	leaves := 0
	for i, e := range out {
		if e.children == 0 {
			out[leaves], out[i] = out[i], out[leaves]
			leaves++
		}
	}
	head, tail := out[:leaves], out[leaves:]
	sort.Slice(head, func(i, j int) bool { return head[i].NodeID < head[j].NodeID })
	sort.Slice(tail, func(i, j int) bool {
		if tail[i].depth != tail[j].depth {
			return tail[i].depth > tail[j].depth
		}
		return tail[i].NodeID < tail[j].NodeID
	})
	return append(head, tail...), nil
}

// projectStoppedSubtree writes the engine's durable stop projection inside
// the caller's transaction: the root sequence advance (EVERY settled
// transition, root and subtree targets alike), the node projections, the
// selected notices, then the park deltas. It reports whether the target's
// subtree was ALREADY fully settled (a replay: the caller writes nothing).
func projectStoppedSubtree(ctx context.Context, q *db.Queries, request StopRequest, root db.GetBatchStopRootRow, expired bool) (bool, error) {
	nodes, err := loadSubtree(ctx, q, request)
	if err != nil {
		return false, err
	}
	live := 0
	for _, e := range nodes {
		if liveState(e.State) {
			live++
		}
	}
	if live == 0 {
		return true, nil // Already settled: a replay writes nothing.
	}
	if root.RootSequence <= 0 {
		return false, fmt.Errorf("portable stop: root %s sequence %d: %w",
			request.RootID, root.RootSequence, resume.ErrValidation)
	}
	sequence := root.RootSequence + 1
	advanced, err := q.AdvanceBatchRootSequence(ctx, db.AdvanceBatchRootSequenceParams{
		Sequence: sequence, UpdatedAt: request.Now, RootID: request.RootID,
		HostID: root.HostID, RunnerID: root.RunnerID, OwnerSessionID: request.OwnerSessionID,
	})
	if err != nil {
		return false, err
	}
	if advanced != 1 {
		return false, fmt.Errorf("portable stop: root %s sequence %d not advanced: %w",
			request.RootID, sequence, resume.ErrValidation)
	}
	// Final states of the whole subtree: the engine's causeState over the
	// latched cause for nodes settled by THIS call; already-terminal nodes
	// keep their stored state (engine counts() includes them). The engine
	// cancel no-ops on a terminal node: every byte is kept.
	finalState := make(map[string]string, len(nodes))
	finalCause := make(map[string]string, len(nodes))
	byID := make(map[string]subtreeEntry, len(nodes))
	var parkRows []db.BatchParkImageRow
	for _, e := range nodes {
		byID[e.NodeID] = e
		if !liveState(e.State) {
			finalState[e.NodeID], finalCause[e.NodeID] = e.State, e.Cause
			continue
		}
		cause := e.Cause
		if cause == "" {
			cause = string(jobbatch.CauseStop)
		}
		finalState[e.NodeID] = causeTerminalState(cause)
		finalCause[e.NodeID] = cause
		if e.children == 0 && e.Kind == string(jobbatch.KindTask) {
			image, err := leafCancelImage(ctx, q, request, e.BatchNode, sequence)
			if err != nil {
				return false, err
			}
			if image != nil {
				parkRows = append(parkRows, *image)
			}
		}
		// Engine terminal state of a settled stop (batch_commit.go
		// batchNodeUpdate over the settled view): state = causeState(cause),
		// control pair cleared to none, outcome preserved verbatim (the
		// engine never writes an outcome on a stop settle), envelope and
		// child session COALESCEd, fresh projection sequence. An expiry is
		// the exception: it names itself in an empty outcome.
		outcomeState, outcomeCode, outcomeSummary := e.OutcomeState, e.OutcomeCode, e.OutcomeSummary
		if expired && outcomeCode == "" {
			outcomeCode, outcomeSummary = ExpiredOutcomeCode, expiredOutcomeSummary
			if state := finalState[e.NodeID]; state != string(jobbatch.StateSkipped) {
				outcomeState = state // The column excludes 'skipped'.
			}
		}
		wrote, err := q.ProjectBatchNode(ctx, db.ProjectBatchNodeParams{
			NodeID: e.NodeID, State: finalState[e.NodeID], Cause: cause,
			Token: e.Token, Attempts: e.Attempts,
			ControlState: string(jobbatch.ControlNone), ControlError: "", ControlPending: 0,
			OutcomeState: outcomeState, OutcomeCode: outcomeCode, OutcomeSummary: outcomeSummary,
			ResponseEnvelopeRef: sql.NullString{}, ResponseEnvelope: sql.NullString{},
			ChildSessionID: sql.NullString{},
			Sequence:       sequence, UpdatedAt: request.Now,
			RootID: request.RootID, HostID: root.HostID, RunnerID: root.RunnerID,
			OwnerSessionID: request.OwnerSessionID,
		})
		if err != nil {
			return false, err
		}
		if wrote != 1 {
			return false, fmt.Errorf("portable stop: node %s not projected at sequence %d: %w",
				e.NodeID, sequence, resume.ErrValidation)
		}
	}
	if err := selectProjectNotices(ctx, q, request, root, byID, finalState, finalCause, sequence, expired); err != nil {
		return false, err
	}
	if len(parkRows) > 0 {
		return false, q.InsertBatchParkImagesTx(ctx, request.OwnerSessionID, request.RootID, request.Now, parkRows)
	}
	return false, nil
}

// noticePlan is one selected notice: the node row, its kind and its
// settled state/cause with the engine's counts() of its subtree.
type noticePlan struct {
	entry                                     subtreeEntry
	kind, state, cause                        string
	pending, active, completed, failed        int64
	cancelled, timedOut, interrupted, skipped int64
}

// selectProjectNotices mirrors engine.go selectNotices for the settled
// transition, in the engine's postorder walk over the target's subtree:
// the root notice for a root target always; a settled node otherwise only
// when its parent is notify='each', no ancestor is notify='all', and it is
// not the sole child of an also-settled parent (engine.go:784-794).
// Ordinals are the notice slice positions; counters are counts() over the
// notice node's subtree using the FINAL leaf states (already terminal
// leaves included, not only leaves settled by this call). The root
// notice's state/cause are the ROOT's settled values, a child notice's are
// the node's own. A pending owner_stop:* control request on the root
// forces wake=0 (batch_store.go:470-475); a void-delivered root keeps
// delivery void — the live path skips the notice update entirely
// (batch_store.go:461-468).
func selectProjectNotices(ctx context.Context, q *db.Queries, request StopRequest,
	root db.GetBatchStopRootRow, byID map[string]subtreeEntry,
	finalState, finalCause map[string]string, sequence int64, expired bool,
) error {
	byParent := make(map[string][]string, len(byID))
	for _, e := range byID {
		if e.ParentID.Valid && e.ParentID.String != "" {
			byParent[e.ParentID.String] = append(byParent[e.ParentID.String], e.NodeID)
		}
	}
	if len(byParent) == 0 {
		return nil
	}
	engineNotify := func(n sql.NullString) string {
		if n.Valid && n.String == string(jobbatch.NotifyEach) {
			return string(jobbatch.NotifyEach)
		}
		return string(jobbatch.NotifyAll)
	}
	// notifyOf resolves a node's engine-normalized notify mode, reading a
	// row when the node sits above the target's subtree.
	notifyOf := func(id string) (string, error) {
		if e, ok := byID[id]; ok {
			return engineNotify(e.Notify), nil
		}
		row, err := q.GetBatchNode(ctx, db.GetBatchNodeParams{
			RootID: request.RootID, NodeID: id, OwnerSessionID: request.OwnerSessionID,
		})
		if err != nil {
			return "", err
		}
		return engineNotify(row.Notify), nil
	}
	atRoot := request.NodeID == request.RootID
	settled := func(id string) bool { return liveState(byID[id].State) }
	childOrdinals := func(ids []string) []string {
		out := append([]string(nil), ids...)
		sort.Slice(out, func(i, j int) bool { return byID[out[i]].Ordinal < byID[out[j]].Ordinal })
		return out
	}
	// ancestorBlocks reports whether any ancestor above id (exclusive) up
	// to the root is notify='all' (engine.go:787-791).
	ancestorBlocks := func(id string) (bool, error) {
		p := byID[id].ParentID
		for p.Valid && p.String != "" {
			notify, err := notifyOf(p.String)
			if err != nil {
				return false, err
			}
			if notify == string(jobbatch.NotifyAll) {
				return true, nil
			}
			if e, ok := byID[p.String]; ok {
				p = e.ParentID
				continue
			}
			row, err := q.GetBatchNode(ctx, db.GetBatchNodeParams{
				RootID: request.RootID, NodeID: p.String, OwnerSessionID: request.OwnerSessionID,
			})
			if err != nil {
				return false, err
			}
			p = row.ParentID
		}
		return false, nil
	}
	var plans []noticePlan
	// Engine postorder walk (engine.go:772-797): children first, then the
	// node's own eligibility check.
	var walk func(id string) error
	walk = func(id string) error {
		for _, child := range childOrdinals(byParent[id]) {
			if err := walk(child); err != nil {
				return err
			}
		}
		if !settled(id) {
			return nil
		}
		e := byID[id]
		if id == request.RootID {
			if !atRoot {
				return nil // The root is not part of a subtree settlement.
			}
			plan := noticePlan{
				entry: e, kind: string(jobbatch.KindRoot),
				state: finalState[id], cause: finalCause[id],
			}
			plan.counts(id, byParent, finalState)
			plans = append(plans, plan)
			return nil
		}
		if !e.ParentID.Valid || e.ParentID.String == "" {
			return nil
		}
		mode, err := notifyOf(e.ParentID.String)
		if err != nil {
			return err
		}
		if mode != string(jobbatch.NotifyEach) {
			return nil
		}
		blocked, err := ancestorBlocks(id)
		if err != nil {
			return err
		}
		if blocked {
			return nil
		}
		// Sole child of an also-settled parent is suppressed
		// (engine.go:792-794); a parent above the target's subtree is
		// never settled by this call.
		if p, ok := byID[e.ParentID.String]; ok && settled(p.NodeID) && len(byParent[p.NodeID]) == 1 {
			return nil
		}
		plan := noticePlan{
			entry: e, kind: e.Kind,
			state: finalState[id], cause: finalCause[id],
		}
		plan.counts(id, byParent, finalState)
		plans = append(plans, plan)
		return nil
	}
	if err := walk(request.NodeID); err != nil {
		return err
	}
	if len(plans) == 0 {
		return nil
	}
	rootRow, err := q.GetBatchNode(ctx, db.GetBatchNodeParams{
		RootID: request.RootID, NodeID: request.RootID, OwnerSessionID: request.OwnerSessionID,
	})
	if err != nil {
		return err
	}
	if rootRow.Delivery == "void" {
		return nil
	}
	var fenced int
	if err := q.PdbBatchRawQueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM batch_control_requests
		WHERE owner_session_id = ?1 AND host_id = ?2 AND root_id = ?3 AND node_id = root_id
		  AND runner_id = ?4 AND request_id GLOB 'owner_stop:*')`,
		request.OwnerSessionID, root.HostID, request.RootID, root.RunnerID).Scan(&fenced); err != nil {
		return err
	}
	wake := int64(1)
	// Expiry is maintenance: like recovery, it never wakes a paid turn.
	if fenced != 0 || expired {
		wake = 0
	}
	for i, plan := range plans {
		selected, err := q.SelectBatchNodeNotice(ctx, db.SelectBatchNodeNoticeParams{
			NoticeKind:        sql.NullString{String: plan.kind, Valid: true},
			NoticeState:       sql.NullString{String: plan.state, Valid: true},
			NoticeCause:       sql.NullString{String: plan.cause, Valid: true},
			NoticeSequence:    sql.NullInt64{Int64: sequence, Valid: true},
			NoticeOrdinal:     sql.NullInt64{Int64: int64(i), Valid: true},
			NoticePending:     plan.pending,
			NoticeActive:      plan.active,
			NoticeCompleted:   plan.completed,
			NoticeFailed:      plan.failed,
			NoticeCancelled:   plan.cancelled,
			NoticeTimedOut:    plan.timedOut,
			NoticeInterrupted: plan.interrupted,
			NoticeSkipped:     plan.skipped,
			Wake:              wake,
			UpdatedAt:         request.Now,
			RootID:            request.RootID, NodeID: plan.entry.NodeID,
			HostID: root.HostID, RunnerID: root.RunnerID, OwnerSessionID: request.OwnerSessionID,
		})
		if err != nil {
			return err
		}
		if selected != 1 {
			return fmt.Errorf("portable stop: node %s notice not selected", plan.entry.NodeID)
		}
	}
	return nil
}

// counts tallies the engine's counts() of one notice node's subtree over
// the FINAL states of the settled transition (task leaves only).
func (p *noticePlan) counts(id string, byParent map[string][]string, finalState map[string]string) {
	var walk func(string)
	walk = func(node string) {
		children := byParent[node]
		if len(children) == 0 {
			switch finalState[node] {
			case "pending":
				p.pending++
			case "starting", "running", "cancelling":
				p.active++
			case "completed":
				p.completed++
			case "failed":
				p.failed++
			case "cancelled":
				p.cancelled++
			case "timed_out":
				p.timedOut++
			case "interrupted":
				p.interrupted++
			case "skipped":
				p.skipped++
			}
			return
		}
		for _, child := range children {
			walk(child)
		}
	}
	walk(id)
}

// leafCancelImage derives ONE 'cancel' park image for a settled live leaf,
// the engine's K disposition (parkCancel on a live W/A question, K before
// the cause terminal): the attempt folds park.InputCancel from the latest
// committed image and the terminal node row settles the unit (charged=0,
// quiesced=1, the oracle's terminal fence in batchProjectParkTx). A resumed
// leaf keeps its R receipt (the engine's parkCancel returns early on R):
// no row.
func leafCancelImage(ctx context.Context, q *db.Queries, request StopRequest, e db.BatchNode, sequence int64) (*db.BatchParkImageRow, error) {
	state, token, seq, err := q.LatestBatchParkImageTx(ctx, request.RootID, e.NodeID)
	if err != nil {
		return nil, err
	}
	phase := park.Phase(state.Phase)
	if phase != park.PhaseWaiting && phase != park.PhaseAnswered {
		return nil, nil
	}
	a := park.Image{
		RootID: request.RootID, NodeID: e.NodeID, Token: uint64(token),
		QuestionToken: uint64(state.QuestionToken), Seq: uint64(seq),
		Phase: phase, Charged: state.Charged, Quiesced: state.Quiesced,
	}.Attempt()
	out, _, err := park.Transition(a, park.InputCancel)
	if err != nil {
		return nil, err
	}
	out.Charged, out.Quiesced = false, true // Terminal row settles the held unit.
	image := park.Image{
		RootID: request.RootID, NodeID: e.NodeID, Token: a.Token,
		QuestionToken: out.QuestionToken, Seq: out.Seq,
		Phase: out.Phase, Charged: out.Charged, Quiesced: out.Quiesced,
	}
	if err := park.ValidateImage(image); err != nil {
		return nil, fmt.Errorf("portable stop: park image %s: %w", e.NodeID, err)
	}
	return &db.BatchParkImageRow{
		NodeID: e.NodeID, Token: token, Seq: seq, Kind: string(park.InputCancel),
		State: db.BatchParkImageState{
			Phase: string(out.Phase), QuestionToken: int64(out.QuestionToken),
			Charged: out.Charged, Quiesced: out.Quiesced,
		},
		ProjectionSequence: sequence,
	}, nil
}
