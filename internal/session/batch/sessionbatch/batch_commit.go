package sessionbatch

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch/park"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
)

// ErrBatchValueOverflow rejects uint64 Token/Sequence values at or above 2^63
// (SQL INTEGER truncation): the commit is refused before any DB write.
var ErrBatchValueOverflow = errors.New("batch commit: uint64 value exceeds sql int64 range")

// NewBatchCommitHook returns a RunnerConfig.CommitHook adapter. It maps one
// accepted Transition into one BatchProjection per touched root inside ONE
// store transaction (Submit: one atomic reservation-plus-view transaction).
// It reads no unpublished Runner views, dispatches nothing, never retries or
// reopens a faulted writer, and never synthesizes terminal outcomes.
func NewBatchCommitHook(store *BatchStore, id session.BatchCommitIdentity) func(context.Context, jobbatch.Transition) error {
	// Closing stays sticky once a HostClosing transition has committed: later
	// Settled settlements of interrupted tasks must also wake=0 (commits are
	// serialized by the Runner, so a plain bool is safe).
	closing := false
	return func(ctx context.Context, t jobbatch.Transition) error {
		activeIdentity, err := session.BatchFinalizationIdentityFromContext(ctx, id)
		if err != nil {
			return err
		}
		err = BatchCommitTransition(ctx, store, activeIdentity, closing, t)
		if err == nil && t.Event.Type == jobbatch.EventHostClosing {
			closing = true
		}
		return err
	}
}

const batchCommitInt63 = uint64(1) << 63

func batchCommitUint64(v uint64) (int64, error) {
	if v >= batchCommitInt63 {
		return 0, ErrBatchValueOverflow
	}
	return int64(v), nil
}

// BatchCommitTransition writes one transition to store.
func BatchCommitTransition(ctx context.Context, store *BatchStore, id session.BatchCommitIdentity, closing bool, t jobbatch.Transition) error {
	// Sequence 0 is never a real Runner transition; guard it like overflow.
	if t.Sequence == 0 || t.Sequence >= batchCommitInt63 {
		return ErrBatchValueOverflow
	}
	for _, v := range t.Changed {
		if _, err := batchCommitUint64(v.Token); err != nil {
			return err
		}
	}
	if t.Event.Type == jobbatch.EventSubmit {
		return batchCommitSubmit(ctx, store, id, t)
	}
	return batchCommitProject(ctx, store, id, closing, t)
}

// batchCommitSubmit reserves the complete accepted tree under the Runner's
// exact root ID with its initial Changed views written by the same insert
// (R5(a)). Live attach keys on (owner, tool_call_id=e.Ref) with the canonical
// Spec hash; concurrent retries attach once, mismatches are refused.
func batchCommitSubmit(ctx context.Context, store *BatchStore, id session.BatchCommitIdentity, t jobbatch.Transition) (retErr error) {
	e := t.Event
	// P1-1: the reservation's owner_session_id REFERENCES sessions(id), so
	// it must be the invoking session, never the host UUID. The resolver
	// reads the owner out of the accepted spec (batchLeafPayload.SessionID).
	owner := id.Owner
	if id.OwnerFor != nil {
		if resolved := id.OwnerFor(e.Spec); resolved != "" {
			owner = resolved
		}
	}
	views := make(map[jobbatch.ID]jobbatch.NodeView, len(t.Changed))
	for _, v := range t.Changed {
		views[v.ID] = v
	}
	root, err := batchSpecNode(e.Spec)
	if err != nil {
		return err
	}
	if err := batchSpecOverlay(&root, string(e.Root), views); err != nil {
		return err
	}
	notices := make([]db.SelectBatchNodeNoticeParams, len(t.Notices))
	for i, n := range t.Notices {
		p, err := batchCommitNotice(n, i, false)
		if err != nil {
			return err
		}
		notices[i] = p
	}
	release, admission, err := session.AdmitBatchCommitOwnersWithBeginAndPolicy(store.writer, ctx, id, t, []string{owner}, store.beginAuthorityTx, store.busyRetry.sqlitePolicy())
	if release != nil {
		defer func() { retErr = session.BatchCommitReleaseError(retErr, release()) }()
	}
	if err != nil {
		return err
	}
	logicRows, err := batchCommitLogicRows(&t)
	if err != nil {
		return err
	}
	var definitions []db.BatchLogicDefinitionRow
	var decisions []db.BatchLogicDecisionRow
	if logicRows != nil {
		definitions, decisions = logicRows.Definitions, logicRows.Decisions
	}
	stamp := e.Stamp // detached carrier, consumed off the committed transition
	res, err := store.ReserveIdentity(ctx, BatchReservation{
		finalizationAdmission: admission,
		Owner:                 owner, Host: id.Host, RunnerID: id.Runner, RootID: string(e.Root),
		ToolCallID: e.Ref, InputHash: resume.StampedEventSpecHash(e.Spec, stamp),
		OriginCLI: len(e.Ref) >= len("batch-cli:") && e.Ref[:len("batch-cli:")] == "batch-cli:",
		Sequence:  int64(t.Sequence), Root: root, Notices: notices,
		Definitions: definitions, Decisions: decisions,
		Stamp: resume.RootProfileFromStamp(stamp),
		Checkpoint: &db.UpdateBatchRunnerCheckpointParams{
			HostID: id.Host, RunnerID: id.Runner, Sequence: int64(t.Sequence),
			EventType: batchCommitCheckpointEvent(t), Final: batchCommitFlag(t.Final),
			UpdatedAt: time.Now().Unix(),
		},
	})
	if err != nil {
		return err
	}
	if res.Snapshot.Root.RootID != string(e.Root) {
		return session.ErrBatchProjectionConflict
	}
	return nil
}

// batchCommitSpecHash is the local name of the ONE shared canonical hash
// rule (resume.StampedSpecHash): reserve and probe/replay sides both derive
// through it; nil stamp is the historical unstamped rule, unchanged.
func batchCommitSpecHash(s jobbatch.Spec) string {
	return resume.StampedSpecHash(s, nil)
}

// batchSpecNode maps one immutable accepted Spec onto reservation values.
// Task kind, group, payload and timeout are reserved here because Changed
// views never describe them (R5(e)); no schema change is needed.
func batchSpecNode(s jobbatch.Spec) (BatchReservationNode, error) {
	var v db.ReserveBatchNodeParams
	var n BatchReservationNode
	switch {
	case s.Task != nil:
		v.Kind = "task"
		v.TaskKind = sql.NullString{String: s.Task.Kind, Valid: true}
		v.TaskGroup = s.Task.Group
		if len(s.Task.Payload) > 0 {
			v.TaskPayload = sql.NullString{String: string(s.Task.Payload), Valid: true}
		}
		v.TimeoutNs = int64(s.Task.Timeout)
		v.State, v.ControlState = "pending", "none"
	case s.Batch != nil:
		v.Kind = "batch"
		v.Mode = sql.NullString{String: string(s.Batch.Mode), Valid: true}
		if s.Batch.OnFail != "" {
			v.OnFail = sql.NullString{String: string(s.Batch.OnFail), Valid: true}
		}
		if s.Batch.Notify != "" {
			v.Notify = sql.NullString{String: string(s.Batch.Notify), Valid: true}
		}
		v.MaxParallel = int64(s.Batch.MaxParallel)
		v.State, v.ControlState = "pending", "none"
		n.Children = make([]BatchReservationNode, len(s.Batch.Items))
		for i, item := range s.Batch.Items {
			c, err := batchSpecNode(item)
			if err != nil {
				return n, err
			}
			n.Children[i] = c
		}
	default:
		return n, jobbatch.ErrInvalidSpec
	}
	n.Values = v
	return n, nil
}

// batchSpecOverlay applies each reserved node's initial Changed view so the
// reservation insert already projects the accepted initial state.
func batchSpecOverlay(n *BatchReservationNode, path string, views map[jobbatch.ID]jobbatch.NodeView) error {
	values, err := batchNodeReserveValues(n.Values, views[jobbatch.ID(path)])
	if err != nil {
		return err
	}
	n.Values = values
	for i := range n.Children {
		if err := batchSpecOverlay(&n.Children[i], fmt.Sprintf("%s.%d", path, i+1), views); err != nil {
			return err
		}
	}
	return nil
}

func batchNodeReserveValues(v db.ReserveBatchNodeParams, view jobbatch.NodeView) (db.ReserveBatchNodeParams, error) {
	if view.ID == "" {
		return v, nil
	}
	v.State, v.Cause = string(view.State), string(view.Cause)
	var err error
	if v.Token, err = batchCommitUint64(view.Token); err != nil {
		return v, err
	}
	v.Attempts = int64(view.Attempts)
	v.ControlState = batchCommitControlState(view.Control)
	v.ControlError = view.ControlError
	if view.ControlPending {
		v.ControlPending = 1
	}
	v.OutcomeState, v.OutcomeCode, v.OutcomeSummary = batchCommitOutcomeState(view.Outcome.State), view.Outcome.Code, view.Outcome.Summary
	// Batch nodes store the ENGINE-NORMALIZED policy (Notify ""→"all",
	// sequential OnFail ""→"stop"), never the raw Spec values.
	if view.Kind == jobbatch.KindBatch {
		v.Mode = sql.NullString{String: string(view.Mode), Valid: true}
		v.OnFail = sql.NullString{String: string(view.OnFail), Valid: true}
		v.Notify = sql.NullString{String: string(view.Notify), Valid: true}
		v.MaxParallel = int64(view.MaxParallel)
	}
	return v, nil
}

func batchCommitControlState(c jobbatch.ControlState) string {
	if c == "" {
		return string(jobbatch.ControlNone)
	}
	return string(c)
}

// batchCommitProject groups Changed, Notices and the logic payload by root
// into one BatchProjection; Add appends subtrees at accepted parent ordinals
// inside Project without a root Reserve.
func batchCommitProject(ctx context.Context, store *BatchStore, id session.BatchCommitIdentity, closing bool, t jobbatch.Transition) (retErr error) {
	e := t.Event
	groups := make(map[jobbatch.ID]*BatchRootProjection)
	group := func(root jobbatch.ID) *BatchRootProjection {
		g := groups[root]
		if g == nil {
			g = &BatchRootProjection{}
			groups[root] = g
		}
		return g
	}
	views := make(map[jobbatch.ID]jobbatch.NodeView, len(t.Changed))
	for _, v := range t.Changed {
		views[v.ID] = v
	}
	// Created subtrees are inserted at their accepted ordinals with their
	// whole final views written by the insert; their Changed views are never
	// re-written as updates (the update fence would find 0 rows). Additions
	// come ONLY from t.Logic.AddRoots, delta persistence gated by the
	// engine's explicit Delta bit — a wholly legacy Add carries exact
	// Created IDs but writes no logic rows. Nothing is inferred from
	// counters, Changed order or parent matching.
	inserted := make(map[jobbatch.ID]bool)
	created := make(map[jobbatch.ID]bool, len(t.Logic.Created))
	for _, c := range t.Logic.Created {
		created[c.Node] = true
	}
	if e.Type == jobbatch.EventAdd {
		item := 0
		for _, c := range t.Logic.AddRoots {
			if item >= len(e.Items) {
				return jobbatch.ErrInvalidSpec
			}
			v, ok := views[c.Node]
			if !ok {
				return jobbatch.ErrInvalidSpec
			}
			node, err := batchSpecNode(e.Items[item])
			if err != nil {
				return err
			}
			if err := batchSpecOverlay(&node, string(v.ID), views); err != nil {
				return err
			}
			batchCollectInserted(&node, string(v.ID), inserted)
			g := group(c.Root)
			g.Additions = append(g.Additions, BatchAddition{Parent: string(c.Parent), Ordinal: int64(c.Ordinal), Node: node})
			item++
		}
	}
	// Exact Add delta: EVERY authoritative created node (nested descendants
	// included, parent-local ordinals), persisted only under the engine's
	// explicit Delta bit; additions remain driven by AddRoots alone.
	if t.Logic.Delta {
		for _, c := range t.Logic.Created {
			g := group(c.Root)
			g.AddDelta = append(g.AddDelta, db.BatchLogicAddDeltaRow{NodeID: string(c.Node), Ordinal: int64(c.Ordinal)})
		}
	}
	for _, v := range t.Changed {
		if created[v.ID] || inserted[v.ID] {
			continue
		}
		update, err := batchNodeUpdate(v)
		if err != nil {
			return err
		}
		g := group(v.Root)
		g.Updates = append(g.Updates, update)
	}
	if err := batchCommitLogic(&t, group); err != nil {
		return err
	}
	// Settled events persist the full response envelope (state, code, summary,
	// details) and its reference on the reported node's row (R5(d)); COALESCE
	// in ProjectBatchNode preserves it across later unrelated updates.
	if e.Type == jobbatch.EventSettled {
		envelope, err := json.Marshal(batchCommitEnvelope{
			State: string(e.Result.State), Code: e.Result.Code,
			Summary: e.Result.Summary, Details: e.Result.Details, Outputs: json.RawMessage(e.Result.Facts),
		})
		if err != nil {
			return err
		}
		for root, g := range groups {
			for i := range g.Updates {
				u := &g.Updates[i]
				if u.NodeID == string(e.Node) {
					u.ResponseEnvelope = sql.NullString{String: string(envelope), Valid: true}
					u.ResponseEnvelopeRef = sql.NullString{String: fmt.Sprintf("%s#%d", e.Node, t.Sequence), Valid: true}
				}
			}
			_ = root
		}
	}
	for i, n := range t.Notices {
		notice, err := batchCommitNotice(n, i, closing)
		if err != nil {
			return err
		}
		group(n.Root).Notices = append(group(n.Root).Notices, notice)
	}
	// Park deltas project with the node rows: every durable question-phase
	// delta rides the SAME root group and writer transaction as the node
	// projection and the root sequence fence. Identifiers and the phase
	// value only; no text, bytes or receipt content.
	for _, rec := range t.Park {
		if rec.Root == "" || rec.Node == "" {
			return jobbatch.ErrInvalidEvent
		}
		g := group(rec.Root)
		g.ParkRecords = append(g.ParkRecords, rec)
	}
	p := BatchProjection{Host: id.Host, RunnerID: id.Runner, Sequence: int64(t.Sequence)}
	p.Checkpoint = &db.UpdateBatchRunnerCheckpointParams{
		HostID: id.Host, RunnerID: id.Runner, Sequence: int64(t.Sequence),
		EventType: batchCommitCheckpointEvent(t), Final: batchCommitFlag(t.Final),
		UpdatedAt: time.Now().Unix(),
	}
	owners := make([]string, 0, len(groups))
	for root, g := range groups {
		owner, err := store.RootOwner(ctx, string(root))
		if err != nil {
			return err
		}
		g.Root = string(root)
		g.Owner = owner
		owners = append(owners, owner)
		p.Roots = append(p.Roots, *g)
	}
	release, admission, err := session.AdmitBatchCommitOwnersWithBeginAndPolicy(store.writer, ctx, id, t, owners, store.beginAuthorityTx, store.busyRetry.sqlitePolicy())
	if release != nil {
		defer func() { retErr = session.BatchCommitReleaseError(retErr, release()) }()
	}
	if err != nil {
		return err
	}
	p.finalizationAdmission = admission
	return store.Project(ctx, p)
}

// batchCollectInserted records every node ID of one inserted subtree,
// keyed by the engine-derived ordinal paths (root, root.N, ...).
func batchCollectInserted(n *BatchReservationNode, id string, into map[jobbatch.ID]bool) {
	into[jobbatch.ID(id)] = true
	for i := range n.Children {
		batchCollectInserted(&n.Children[i], fmt.Sprintf("%s.%d", id, i+1), into)
	}
}

// batchLogicRows is one transition's detached logic payload mapped onto
// store rows, with each row's root alongside.
type batchLogicRows struct {
	defRoots    []jobbatch.ID
	Definitions []db.BatchLogicDefinitionRow
	decRoots    []jobbatch.ID
	Decisions   []db.BatchLogicDecisionRow
}

// batchCommitLogicRows maps a transition's durable logic payload onto store
// rows; empty (legacy) inputs map to nil. Definitions and decisions are
// detached copies from accept time; caller mutation after Apply is inert.
func batchCommitLogicRows(t *jobbatch.Transition) (*batchLogicRows, error) {
	if len(t.Logic.Definitions) == 0 && len(t.Logic.Decisions) == 0 {
		return nil, nil
	}
	rows := &batchLogicRows{}
	for _, d := range t.Logic.Definitions {
		needs := "[]"
		if len(d.Needs) > 0 {
			raw, err := json.Marshal(d.Needs)
			if err != nil {
				return nil, err
			}
			needs = string(raw)
		}
		var ifSource *string
		if d.HasIf {
			ifSource = &d.If
		}
		rows.defRoots = append(rows.defRoots, d.Root)
		rows.Definitions = append(rows.Definitions, db.BatchLogicDefinitionRow{
			NodeID: string(d.Node), Name: d.Name, NeedsJSON: needs,
			IfSource: ifSource, DefinitionVersion: db.BatchLogicDefinitionVersion(d.ContinueOnError, d.ExportsAnswer),
		}.InFamily(d.Family).WithValues(d.Outputs, d.Inputs).WithEnv(d.Env))
	}
	for _, d := range t.Logic.Decisions {
		if d.State != jobbatch.StateSkipped && d.State != jobbatch.StateFailed {
			return nil, fmt.Errorf("%w: decision state %s", jobbatch.ErrInvalidSpec, d.State)
		}
		rows.decRoots = append(rows.decRoots, d.Root)
		rows.Decisions = append(rows.Decisions, db.BatchLogicDecisionRow{
			NodeID: string(d.Node), OutcomeState: string(d.State), Reason: d.Reason,
			DecisionSequence: int64(t.Sequence),
		})
	}
	return rows, nil
}

// batchCommitLogic distributes the mapped rows into their root groups, so
// they are written by the SAME transaction as the node rows and checkpoint.
func batchCommitLogic(t *jobbatch.Transition, group func(jobbatch.ID) *BatchRootProjection) error {
	rows, err := batchCommitLogicRows(t)
	if err != nil {
		return err
	}
	if rows == nil {
		return nil
	}
	for i := range rows.Definitions {
		g := group(rows.defRoots[i])
		g.Definitions = append(g.Definitions, rows.Definitions[i])
	}
	for i := range rows.Decisions {
		g := group(rows.decRoots[i])
		g.Decisions = append(g.Decisions, rows.Decisions[i])
	}
	return nil
}

func batchCommitCheckpointEvent(t jobbatch.Transition) string {
	if t.Final {
		return "final"
	}
	return string(t.Event.Type)
}

func batchCommitFlag(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

// batchNodeUpdate maps a NodeView onto ProjectBatchNodeParams (outcome via
// batchCommitOutcomeState). Envelope, reference and child-session fields stay
// NULL: the SQL COALESCEs preserve facts written outside the projection.
func batchNodeUpdate(v jobbatch.NodeView) (db.ProjectBatchNodeParams, error) {
	token, err := batchCommitUint64(v.Token)
	if err != nil {
		return db.ProjectBatchNodeParams{}, err
	}
	p := db.ProjectBatchNodeParams{
		NodeID:         string(v.ID),
		State:          string(v.State),
		Cause:          string(v.Cause),
		Token:          token,
		Attempts:       int64(v.Attempts),
		ControlState:   batchCommitControlState(v.Control),
		ControlError:   v.ControlError,
		OutcomeState:   batchCommitOutcomeState(v.Outcome.State),
		OutcomeCode:    v.Outcome.Code,
		OutcomeSummary: v.Outcome.Summary,
	}
	if v.ControlPending {
		p.ControlPending = 1
	}
	return p, nil
}

// batchCommitNotice maps one selected Notice; the ordinal is the Notice's
// position in Transition.Notices, never a structural node ordinal. Host-
// closing notices never wake; every other selected notice is pending wake=1.
func batchCommitNotice(n jobbatch.Notice, ordinal int, closing bool) (db.SelectBatchNodeNoticeParams, error) {
	p := db.SelectBatchNodeNoticeParams{
		NodeID:            string(n.Node),
		NoticeKind:        sql.NullString{String: string(n.Kind), Valid: true},
		NoticeState:       sql.NullString{String: string(n.State), Valid: true},
		NoticeCause:       sql.NullString{String: string(n.Cause), Valid: true},
		NoticeOrdinal:     sql.NullInt64{Int64: int64(ordinal), Valid: true},
		NoticePending:     int64(n.Counts.Pending),
		NoticeActive:      int64(n.Counts.Active),
		NoticeCompleted:   int64(n.Counts.Completed),
		NoticeFailed:      int64(n.Counts.Failed),
		NoticeCancelled:   int64(n.Counts.Cancelled),
		NoticeTimedOut:    int64(n.Counts.TimedOut),
		NoticeInterrupted: int64(n.Counts.Interrupted),
		NoticeSkipped:     int64(n.Counts.Skipped),
		Wake:              1,
	}
	if closing {
		p.Wake = 0
	}
	return p, nil
}

// batchCommitEnvelope is the durable full response envelope of one Settled
// result. Summary and Details are opaque to the store and never logged.
type batchCommitEnvelope struct {
	State   string          `json:"state"`
	Code    string          `json:"code,omitempty"`
	Summary string          `json:"summary,omitempty"`
	Details json.RawMessage `json:"details,omitempty"`
	Outputs json.RawMessage `json:"outputs,omitempty"` // Published values, apart from Details.
}

// batchFreshRootFenceTx guards the FRESH reservation insert: a caller-supplied
// RootID that already exists as a node row — e.g. a live root reached under a
// DIFFERENT ToolCallID, or under a DIFFERENT owner — must surface
// ErrBatchProjectionConflict before the insert, never a raw uniqueness error.
// Node IDs are globally unique, so node_id alone fences (a descendant id like
// "r1.1" is equally unusable as a fresh root).
func batchFreshRootFenceTx(ctx context.Context, tx *sql.Tx, root string) error {
	var exists int
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM batch_nodes WHERE node_id = ?)`,
		root).Scan(&exists); err != nil {
		return err
	}
	if exists != 0 {
		return session.ErrBatchProjectionConflict
	}
	return nil
}

// batchAttachMismatch joins the typed attach-mismatch sentinel with
// session.ErrBatchProjectionConflict so a CHECKPOINT-BEARING attached
// reservation satisfies both contracts via errors.Is; nil-checkpoint
// reservations keep the bare typed sentinel.
func batchAttachMismatch(p BatchReservation, err error) error {
	if p.Checkpoint == nil {
		return err
	}
	return errors.Join(err, session.ErrBatchProjectionConflict)
}

// batchReserveCheckpointTx attempts the reservation's checkpoint write.
// rows == 1 commits. rows == 0 is a recorded no-op ONLY for a live attach of
// the exact same reservation — same owner/tool_call (the GetLiveBatchRoot
// lookup keys), same host/runner/input_hash (the attach checks), the same
// root (the p.RootID-vs-live-root replay fence below), and the checkpoint's
// own HostID/RunnerID exactly equal to the reservation identity (fenced
// BEFORE the statement) — whose stored checkpoint sequence, read in the SAME
// tx, is >= the attempted one; a missing stored row is a conflict, never an
// implicit zero. Any other row count, identity mismatch, or genuine error
// propagates as itself: the no-op path can never mask a failed UPDATE.
func batchReserveCheckpointTx(ctx context.Context, tx *sql.Tx, q *db.Queries, p BatchReservation, live db.BatchNode, attached bool) error {
	// Identity fence BEFORE any SQL: a checkpoint naming a different
	// host/runner must never reach the table — the upsert would INSERT a
	// foreign-identity row and report rows == 1.
	if p.Checkpoint.HostID != p.Host || p.Checkpoint.RunnerID != p.RunnerID {
		return session.ErrBatchProjectionConflict
	}
	// Replay root fence, also BEFORE any SQL: an attached reservation whose
	// caller-nominated RootID is not the live root is not a replay of THIS
	// reservation; with sequence > stored the upsert would otherwise succeed
	// (rows == 1) and rewrite the checkpoint.
	if attached && p.RootID != live.RootID {
		return session.ErrBatchProjectionConflict
	}
	rows, err := q.UpdateBatchRunnerCheckpoint(ctx, *p.Checkpoint)
	if err != nil {
		return err
	}
	switch {
	case rows == 1:
		return nil
	case rows != 0:
		return session.ErrBatchProjectionConflict
	case !attached || p.RootID != live.RootID || live.HostID != p.Host || live.RunnerID != p.RunnerID ||
		live.InputHash.String != p.InputHash || live.ToolCallID.String != p.ToolCallID:
		return session.ErrBatchProjectionConflict
	}
	var stored int64
	if e := tx.QueryRowContext(ctx, `SELECT sequence FROM batch_runner_checkpoints WHERE host_id = ? AND runner_id = ?`,
		p.Checkpoint.HostID, p.Checkpoint.RunnerID).Scan(&stored); e != nil {
		if errors.Is(e, sql.ErrNoRows) {
			return session.ErrBatchProjectionConflict
		}
		return e
	}
	if stored < p.Checkpoint.Sequence {
		return session.ErrBatchProjectionConflict
	}
	return nil
}

/*
Batch commit hook mapping (R11B, inert; no production caller wiring).

NewBatchCommitHook adapts one accepted jobbatch.Transition into store
projections. It owns no execution, delivers no history and publishes nothing:
the Runner alone dispatches effects after a nil error, and already faults the
Runner on hook error, panic or timeout (ErrCommitFailed), so every error here
is returned as-is, unwrapped-unchanged.

Transition field -> column mapping (batch_nodes unless noted):

  Transition.Sequence     root_sequence + projection_sequence of each touched
                          root, fenced by root_sequence/projection_sequence <
                          @sequence and runner_id = @runner_id; overflow at or
                          above 2^63 is ErrBatchValueOverflow, never truncated.
  Changed[].ID            node_id of the ProjectBatchNodeParams update (or the
                          reservation path for Submit/Add-created nodes).
  Changed[].State/Cause   state / cause (first-latched: the Runner's effective
                          view is written verbatim, never re-derived).
  Changed[].Token/Attempts/Control/ControlError/ControlPending
                          token / attempts / control_state / control_error /
                          control_pending (empty Control maps to 'none').
  Changed[].Outcome.*     outcome_state / outcome_code / outcome_summary.
  NodeView.Batch fields   reserved at Submit/Add insert time: mode, on_fail,
                          notify, max_parallel.
  NodeView.Task fields    reserved at insert time (R5(e)): task_kind,
                          task_group, task_payload, timeout_ns. Changed views
                          never describe them; Launch alone cannot, so never-
                          admitted tasks are durable from reservation on.
  Event.Spec / Items      the reservation tree; Submit reserves under the
                          Runner's exact root ID, Add inserts at the accepted
                          parent ordinals inside Project (no second root).
  Notices[i]              notice_* columns; ordinal = i, the position in
                          Transition.Notices, never a structural ordinal.
                          delivery='pending', wake=1, except HostClosing
                          notices which carry wake=0 and never rewrite an
                          already-latched cause.
  Event.Result (settled)  full envelope JSON (state, code, summary, details)
                          in response_envelope, plus reference "<node>#<seq>"
                          in response_envelope_ref. R5(d) proof: the only
                          pre-existing envelope column, response_envelope_ref,
                          holds a reference string; outcome_summary holds the
                          inspection Summary alone and is CHECK-free but
                          semantically the outcome, not an envelope; Details
                          had no column at all. Additive column, no backfill.
  child_session_id        written by the caller that owns that fact; the
                          update COALESCEs envelope, reference and
                          child_session_id so unrelated events preserve them.
  Transition.Logic        PLAN-TX (P1c): per-leaf definitions and closed
                          decisions map onto batch_logic_definitions /
                          batch_logic_decisions; EventAdd additions come ONLY
                          from Logic.Created and persist the exact delta in
                          batch_logic_add_delta. All in the SAME transaction;
                          legacy transitions write nothing.

Sequence identity is (host_id, runner_id, sequence): host_id and runner_id
fence every node update, root advance, notice selection and control answer.
runner_id is a fresh UUID per Runner instance; the root UUID stays the
execution incarnation. batch_runner_checkpoints records the same identity for
rootless transitions (capacity_available) and Final (event_type='final',
final=1); Release checkpoints too and leaves retention to R9 ordering.

Submit attachment keys on (owner, tool_call_id=Event.Ref) with
input_hash = sha256(canonical Event.Spec): the Transition carries no trusted
tool-call identity or input bytes of its own, so ingress (R11 package C) pins
them into Ref and the Spec. Same host, different runner incarnation on a live
root is ErrBatchRunnerMismatch — recovery is R9 work, never silent reattach;
a live root on a different host is ErrBatchForeignLiveHost and routes to the
owning Runner, never resubmits here.

Inert boundary: no production code calls NewBatchCommitHook, ReserveIdentity,
RootOwner or the new checkpoint query; legacy Reserve keeps its
store-generated-UUID behavior, and every existing caller's observable behavior
is unchanged. No new tests here; the second worker owns acceptance tests.
*/

// Typed bind failures: all fail closed; the task-node row stays untouched.
var (
	ErrBatchBindNodeUnknown     = errors.New("batch bind: task node not found") // no task node under this (owner, root, node); covers a foreign owner
	ErrBatchBindForeignIdentity = errors.New("batch bind: node held by another host or runner incarnation")
	ErrBatchBindStaleToken      = errors.New("batch bind: stale node token")
	ErrBatchBindNodeKind        = errors.New("batch bind: node is not a task")
	ErrBatchBindNodeNotLive     = errors.New("batch bind: task node is not live")
	ErrBatchBindRootNotLive     = errors.New("batch bind: root is terminal or voided")
	ErrBatchBindChildConflict   = errors.New("batch bind: node already bound to a different child session") // rebinding the SAME child is idempotent
	ErrBatchBindChildForeign    = errors.New("batch bind: child session missing or not owned by the delegating session")
	ErrBatchBindLostUpdate      = errors.New("batch bind: fenced update matched no row") // identity raced between read and write; fails closed
)

// BatchBindChildSession persists the delegation child-session link on a task
// node BEFORE the child session runs (task #1490). It writes only the
// immutable linkage columns child_session_id and updated_at — never state,
// cause, outcome, admission, notices or any sequence column — so the host
// event loop stays the single terminal authority and the projection SQL's
// COALESCE preserves the link across later NULL projections.
//
// The write is fenced on the full reservation identity: owner session, host,
// Runner incarnation, root, node, kind='task', incarnation token, a live node
// state ('starting'/'running'), a live root ('pending'/'starting'/'running',
// not history-voided), and a child session whose parent_session_id names the
// owner. Rebinding the SAME child is idempotent; a different child fails with
// ErrBatchBindChildConflict, and any zero-row fenced update after a passing
// classification is ErrBatchBindLostUpdate: both fail closed.
func (s *BatchStore) BatchBindChildSession(ctx context.Context, owner, host, runner, root, node string, token uint64, child string) (retErr error) {
	if token >= batchCommitInt63 {
		return ErrBatchValueOverflow
	}
	release, admission, err := session.AdmitFinalizationMutation(ctx, s.writer, owner, child)
	if release != nil {
		defer func() { retErr = session.BatchCommitReleaseError(retErr, release()) }()
	}
	if err != nil {
		return err
	}
	tok := int64(token)
	jobbatch.MarkCommitPhase(ctx, jobbatch.CommitPhaseAcquire)
	return s.busyRetry.run(ctx, s.writer, func(tx *sql.Tx) error {
		return s.batchBindChildSessionTx(ctx, tx, owner, host, runner, root, node, tok, child, admission)
	})
}

func (s *BatchStore) batchBindChildSessionTx(ctx context.Context, tx *sql.Tx, owner, host, runner, root, node string, tok int64, child string, admission *session.BatchFinalizationAdmission) error {
	var err error
	var kind, rowHost, rowRunner, rowState string
	var rowToken int64
	var rowChild sql.NullString
	err = tx.QueryRowContext(ctx,
		`SELECT kind, host_id, runner_id, token, state, child_session_id FROM batch_nodes WHERE owner_session_id = ? AND root_id = ? AND node_id = ?`,
		owner, root, node,
	).Scan(&kind, &rowHost, &rowRunner, &rowToken, &rowState, &rowChild)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrBatchBindNodeUnknown
	}
	if err != nil {
		return err
	}
	switch {
	case kind != "task":
		return ErrBatchBindNodeKind
	case rowHost != host || rowRunner != runner:
		return ErrBatchBindForeignIdentity
	case rowToken != tok:
		return ErrBatchBindStaleToken
	case rowState != "starting" && rowState != "running":
		return ErrBatchBindNodeNotLive
	case rowChild.Valid && rowChild.String != child:
		return ErrBatchBindChildConflict
	}

	var rootState, delivery string
	err = tx.QueryRowContext(ctx,
		`SELECT state, delivery FROM batch_nodes WHERE root_id = ? AND node_id = root_id AND owner_session_id = ?`,
		root, owner,
	).Scan(&rootState, &delivery)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrBatchBindRootNotLive
	}
	if err != nil {
		return err
	}
	liveRoot := rootState == "pending" || rootState == "starting" || rootState == "running"
	if !liveRoot || delivery == "void" {
		return ErrBatchBindRootNotLive
	}

	var parent sql.NullString
	err = tx.QueryRowContext(ctx,
		`SELECT parent_session_id FROM sessions WHERE id = ?`,
		child,
	).Scan(&parent)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrBatchBindChildForeign
	}
	if err != nil {
		return err
	}
	if !parent.Valid || parent.String != owner {
		return ErrBatchBindChildForeign
	}

	if err := session.ValidateBatchFinalizationTx(ctx, tx, []string{owner, child}, admission); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `
UPDATE batch_nodes
SET child_session_id = ?, updated_at = ?
WHERE owner_session_id = ? AND host_id = ? AND runner_id = ?
  AND root_id = ? AND node_id = ?
  AND kind = 'task' AND token = ?
  AND state IN ('starting', 'running')
  AND (child_session_id IS NULL OR child_session_id = ?)
  AND EXISTS (
      SELECT 1 FROM batch_nodes r
      WHERE r.node_id = batch_nodes.root_id
        AND r.root_id = batch_nodes.root_id
        AND r.owner_session_id = batch_nodes.owner_session_id
        AND r.host_id = batch_nodes.host_id
        AND r.runner_id = batch_nodes.runner_id
        AND r.state IN ('pending', 'starting', 'running')
        AND NOT (r.notice_selected = 1 AND r.delivery = 'void')
  )
  AND EXISTS (
      SELECT 1 FROM sessions s
      WHERE s.id = ?
        AND s.parent_session_id = batch_nodes.owner_session_id
  )`,
		child, time.Now().Unix(), owner, host, runner, root, node, tok, child, child)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrBatchBindLostUpdate
	}
	return nil
}

// batchParkInputs maps a park record kind onto its L-table input ("expire"
// is the engine deadline path's raw X edge).
var batchParkInputs = map[string]park.Input{
	string(jobbatch.EventParkPublished):    park.InputPublish,
	string(jobbatch.EventParkAcknowledged): park.InputAck,
	string(jobbatch.EventAnswerAccepted):   park.InputAccept,
	string(jobbatch.EventAnswerConsumed):   park.InputConsume,
	string(jobbatch.EventQuestionExpired):  park.InputExpire,
	string(park.InputExpire):               park.InputExpire,
	string(park.InputCancel):               park.InputCancel,
}

// batchParkExitClosures appends ONE exit_confirmed row per node updated
// TERMINALLY in this transition whose derived final image is still
// charged/unquiesced (a live C to starting never closes): the terminal node
// row settles the held unit, reusing the node's last delta identity.
func batchParkExitClosures(root string, terminal map[string]bool, attempts map[string]park.Attempt,
	preTok, preSeq map[string]uint64, seed func(string) error,
	validate func(string, string, park.Attempt) error,
	rows []db.BatchParkImageRow,
) ([]db.BatchParkImageRow, error) {
	for node := range terminal {
		if err := seed(node); err != nil {
			return rows, err
		}
		a := attempts[node]
		if !a.Charged || a.Quiesced || a.Phase == "" {
			continue // Already a terminal-confirmed image (or no attempt).
		}
		a.Charged, a.Quiesced = false, true
		if err := validate(node, "exit_confirmed", a); err != nil {
			return rows, err
		}
		rows = append(rows, db.BatchParkImageRow{NodeID: node, Token: int64(preTok[node]), Seq: int64(preSeq[node]), Kind: "exit_confirmed", State: db.BatchParkImageState{Phase: string(a.Phase), QuestionToken: int64(a.QuestionToken), Charged: false, Quiesced: true}})
	}
	return rows, nil
}
