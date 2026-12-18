package sessionbatch

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/db/migrater"
	"github.com/google/uuid"
)

var (
	ErrBatchInputMismatch = errors.New("batch store: live input mismatch")
	// R5(b): a live root for the same owner/tool-call belongs to its owning
	// host's Runner; attaching from another host would resubmit foreign work.
	ErrBatchForeignLiveHost = errors.New("batch store: live root owned by another host")
	// R5(c): same host, different Runner incarnation. Cross-incarnation
	// attachment is recovery work (R9); refused here, never silently fenced.
	ErrBatchRunnerMismatch = errors.New("batch store: live root held by another runner incarnation")
)

// pdcBatchRootFenceSQL is the root stop-fence probe inside the projection transactions; package-level so PD11C
// registration and the equivalence test pin the exact production text.
var pdcBatchRootFenceSQL = `SELECT EXISTS(SELECT 1 FROM batch_control_requests WHERE owner_session_id = ? AND host_id = ? AND root_id = ? AND node_id = ? AND runner_id = ? AND ` + psfOwnerStopSQLPredicate("") + `)`

// PD11C (e): register the fixed-text statements the batch transactions
// execute outside the generated layer so PdaBatchEnsure prepares them with
// the rest. Dynamic chunked IN (...) statements stay raw by design.
func init() {
	db.PdbBatchRegisterSQL(pdcBatchRootFenceSQL)
	db.PdbBatchRegisterSQL(batchOutboxPullVoidAware)
	db.PdbBatchRegisterSQL(pdcBatchDirectChildOutcomesSQL)
	db.PdbBatchRegisterSQL(batchOutboxReactNodesVoidAware)
}

// BatchStore is inert persistence: no execution, no outcome choice, no store locks across I/O; the supplied DB is
// the single-connection writer.
type BatchStore struct {
	writer    *sql.DB
	busyRetry batchBeginRetry
	// reader is the optional read pool for pure read snapshots; nil (or equal to writer, degraded) keeps
	// pre-PD11B writer-routed read txs.
	reader *sql.DB
	// snapshotFault is the test-only in-tx read-back injector (nil in production): an error aborts
	// reserveIdentityTx post-insert, pre-read.
	snapshotFault func() error
}

func NewBatchStore(writer *sql.DB) *BatchStore { return &BatchStore{writer: writer} }

// NewBatchStoreWithReader routes pure read snapshots to the optional read pool; nil or identical-to-writer keeps
// writer-routed reads. The reader must be a WAL handle for the same file (db.ConnectRead), ordered after any
// writer Commit by WAL read-your-committed-write.
func NewBatchStoreWithReader(writer, reader *sql.DB) *BatchStore {
	if reader == nil || reader == writer {
		return &BatchStore{writer: writer}
	}
	return &BatchStore{writer: writer, reader: reader}
}

func (s *BatchStore) beginCommitTx(ctx context.Context) (*sql.Tx, error) {
	return s.writer.BeginTx(ctx, nil)
}

func (s *BatchStore) beginAuthorityTx(ctx context.Context, writer *sql.DB) (*sql.Tx, error) {
	return writer.BeginTx(ctx, nil)
}

const batchBeginRetryAttempts = migrater.SQLiteBusyRetryAttempts

var batchBeginRetryWaits = migrater.SQLiteBusyRetryWaits()

type batchBeginRetry struct {
	attempts     int
	waits        []time.Duration
	sleep        func(context.Context, time.Duration) error
	onBegin      func(int)
	jitter       func(time.Duration) time.Duration
	afterBegin   func(*sql.Tx) error
	beforeCommit func(*sql.Tx) error
}

func (r batchBeginRetry) policy() batchBeginRetry {
	if r.attempts <= 0 {
		r.attempts = batchBeginRetryAttempts
	}
	if r.waits == nil {
		r.waits = batchBeginRetryWaits[:]
	}
	if r.sleep == nil {
		r.sleep = func(ctx context.Context, d time.Duration) error {
			timer := time.NewTimer(d)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
				return nil
			}
		}
	}
	return r
}

func (r batchBeginRetry) sqlitePolicy() migrater.SQLiteBusyRetryPolicy {
	p := r.policy()
	return migrater.SQLiteBusyRetryPolicy{
		Attempts:   p.attempts,
		Waits:      p.waits,
		Pause:      p.sleep,
		Jitter:     p.jitter,
		OnBegin:    p.onBegin,
		AfterBegin: p.afterBegin,
	}
}

func shouldRetryBusy(phase jobbatch.CommitPhase, err error) bool {
	return phase == jobbatch.CommitPhaseAcquire && migrater.IsTypedSQLiteBusy(err)
}

func (r batchBeginRetry) run(ctx context.Context, w *sql.DB, body func(*sql.Tx) error) error {
	p := r.policy()
	_, err := migrater.RetrySQLiteBusyTransaction(ctx, r.sqlitePolicy(), func() (*sql.Tx, error) { return w.BeginTx(ctx, nil) }, func(tx *sql.Tx) error {
		if err := body(tx); err != nil {
			return err
		}
		if p.beforeCommit != nil {
			return p.beforeCommit(tx)
		}
		return nil
	})
	return err
}

// beginReadTx opens the reader-pool read tx when wired, else the writer.
func (s *BatchStore) beginReadTx(ctx context.Context) (*sql.Tx, error) {
	pool := s.writer
	if s.reader != nil {
		pool = s.reader
	}
	return pool.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
}

// BatchReservationNode contains accepted values; identity and times are assigned by the store.
type BatchReservationNode struct {
	Values   db.ReserveBatchNodeParams
	Children []BatchReservationNode
}

// BatchReservation contains accepted values; times are assigned by the store. RootID empty means a fresh
// store-generated UUID root (legacy Reserve); Updates, Notices and logic rows project in the SAME transaction (R5(a)).
type BatchReservation struct {
	Owner, Host, RunnerID, RootID, ToolCallID, InputHash string
	Sequence                                             int64
	OriginCLI                                            bool
	Root                                                 BatchReservationNode
	Updates                                              []db.ProjectBatchNodeParams
	Notices                                              []db.SelectBatchNodeNoticeParams
	// Definitions and Decisions are detached per-leaf logic rows written in the SAME transaction; empty for legacy batches.
	Definitions []db.BatchLogicDefinitionRow
	Decisions   []db.BatchLogicDecisionRow
	// Checkpoint is written inside the same transaction when non-nil.
	Checkpoint *db.UpdateBatchRunnerCheckpointParams
	// Stamp is the OPTIONAL local-question admission stamp (LOCAL-Q phase 2,
	// dormant); nil keeps the pre-stamp reservation byte-for-byte.
	Stamp *resume.RootProfile

	finalizationAdmission *session.BatchFinalizationAdmission
}

type (
	BatchSnapshot struct {
		Root  db.BatchNode
		Nodes []db.BatchNode
		// Logic is the root's complete logic image, read in the SAME
		// consistent snapshot. Empty for legacy batches.
		Logic db.BatchLogicImage
	}
	BatchReservationResult struct {
		Snapshot BatchSnapshot
		Attached bool
	}
)

func batchSnapshot(ctx context.Context, q *db.Queries, owner, root string) (BatchSnapshot, error) {
	r, err := q.GetBatchRoot(ctx, db.GetBatchRootParams{RootID: root, OwnerSessionID: owner})
	if err != nil {
		return BatchSnapshot{}, err
	}
	nodes, err := q.ListBatchNodes(ctx, db.ListBatchNodesParams{RootID: root, OwnerSessionID: owner})
	if err != nil {
		return BatchSnapshot{}, err
	}
	logic, err := q.ReadBatchLogicImage(ctx, owner, root)
	return BatchSnapshot{Root: r, Nodes: nodes, Logic: logic}, err
}

// Reserve keeps the legacy store-generated-UUID path for existing callers.
func (s *BatchStore) Reserve(ctx context.Context, p BatchReservation) (BatchReservationResult, error) {
	return s.ReserveIdentity(ctx, p)
}

// ReserveIdentity reserves the accepted tree under the caller's root ID and projects views, notices and
// logic rows in ONE transaction; a live attach compares hash/host/runner and verifies the stored logic image both ways.
func (s *BatchStore) ReserveIdentity(ctx context.Context, p BatchReservation) (BatchReservationResult, error) {
	// Prepare the batch statement cache BEFORE the tx: the writer pool's one connection would deadlock if prepared
	// under the tx (misses → raw SQL).
	jobbatch.MarkCommitPhase(ctx, jobbatch.CommitPhasePrepare)
	if err := db.PdaBatchEnsure(ctx, s.writer); err != nil {
		return BatchReservationResult{}, err
	}
	jobbatch.MarkCommitPhase(ctx, jobbatch.CommitPhaseAcquire)
	var result BatchReservationResult
	err := s.busyRetry.run(ctx, s.writer, func(tx *sql.Tx) error {
		var bodyErr error
		result, bodyErr = s.reserveIdentityTx(ctx, p, tx)
		return bodyErr
	})
	return result, err
}

func (s *BatchStore) reserveIdentityTx(ctx context.Context, p BatchReservation, tx *sql.Tx) (BatchReservationResult, error) {
	jobbatch.MarkCommitPhase(ctx, jobbatch.CommitPhaseStatements)
	if err := session.ValidateBatchFinalizationTx(ctx, tx, []string{p.Owner}, p.finalizationAdmission); err != nil {
		return BatchReservationResult{}, err
	}
	q := db.PdaBatchTxQueries(ctx, s.writer, tx)
	live, err := q.GetLiveBatchRoot(ctx, db.GetLiveBatchRootParams{OwnerSessionID: p.Owner, ToolCallID: sql.NullString{String: p.ToolCallID, Valid: true}})
	attached := err == nil
	root := live.RootID
	if attached {
		if live.InputHash.String != p.InputHash {
			return BatchReservationResult{}, batchAttachMismatch(p, ErrBatchInputMismatch)
		}
		if live.HostID != p.Host {
			return BatchReservationResult{}, batchAttachMismatch(p, ErrBatchForeignLiveHost)
		}
		if live.RunnerID != p.RunnerID {
			return BatchReservationResult{}, batchAttachMismatch(p, ErrBatchRunnerMismatch)
		}
		// Live attach ALWAYS verifies the stored logic image in BOTH directions
		// (the private payload is not part of the spec hash): the Submit replay
		// is compared against the ORIGINAL Submit's definitions, not Add deltas.
		image, imgErr := q.ReadBatchLogicImage(ctx, p.Owner, root)
		if imgErr != nil {
			return BatchReservationResult{}, imgErr
		}
		if !db.BatchLogicSubmitDefinitionsMatch(image, p.Definitions) {
			return BatchReservationResult{}, batchAttachMismatch(p, ErrBatchInputMismatch)
		}
		// LOCAL-Q attach fence (dormant): a stamped attach reads-and-compares
		// the stored mode+profile both ways inside THIS tx; a nil stamp issues
		// zero SQL statements here.
		if p.Stamp != nil {
			if err = resume.CheckRootProfileAttachTx(ctx, q, root, p.InputHash, p.Stamp); err != nil {
				return BatchReservationResult{}, err
			}
		}
		p.Definitions, p.Decisions = nil, nil
	} else {
		if !errors.Is(err, sql.ErrNoRows) {
			return BatchReservationResult{}, err
		}
		if root = p.RootID; root == "" {
			root = uuid.NewString()
		} else if err = batchFreshRootFenceTx(ctx, tx, root); err != nil {
			return BatchReservationResult{}, err
		}
		if err = batchInsertTree(ctx, q, p.Root, p.Owner, p.Host, p.RunnerID, root, root, "", 0, p.Sequence, p.ToolCallID, p.InputHash, p.OriginCLI); err != nil {
			return BatchReservationResult{}, err
		}
		// LOCAL-Q fresh-root intake (dormant): with a stamp, mode+profile are recorded in the SAME tx as the
		// tree, OUTSIDE the checkpoint branch; a nil stamp is zero SQL. Failure rolls the reservation back.
		if err = resume.ReserveRootProfileTx(ctx, q, root, p.Owner, p.InputHash, p.Stamp); err != nil {
			return BatchReservationResult{}, err
		}
	}
	// Reservation inserts carry their sequence; no root advance here.
	if err = batchProjectRoot(ctx, q, p.Host, p.RunnerID, BatchRootProjection{Owner: p.Owner, Root: root, Updates: p.Updates, Notices: p.Notices, Definitions: p.Definitions, Decisions: p.Decisions}, p.Sequence, false); err != nil {
		return BatchReservationResult{}, err
	}
	if p.Checkpoint != nil {
		if err = batchReserveCheckpointTx(ctx, tx, q, p, live, attached); err != nil {
			return BatchReservationResult{}, err
		}
	}
	// Injected read-back fault: aborts after every insert, before the read.
	if s.snapshotFault != nil {
		if err = s.snapshotFault(); err != nil {
			return BatchReservationResult{}, err
		}
	}
	snapshot, err := batchSnapshot(ctx, q, p.Owner, root)
	if err != nil {
		return BatchReservationResult{}, err
	}
	jobbatch.MarkCommitPhase(ctx, jobbatch.CommitPhaseCommit)
	return BatchReservationResult{Snapshot: snapshot, Attached: attached}, nil
}

func batchInsertTree(ctx context.Context, q *db.Queries, spec BatchReservationNode, owner, host, runner, root, node, parent string, ordinal, sequence int64, call, hash string, originCLI bool) error {
	v := spec.Values
	v.NodeID, v.RootID, v.OwnerSessionID, v.HostID, v.RunnerID = node, root, owner, host, runner
	v.ParentID = sql.NullString{String: parent, Valid: parent != ""}
	v.Ordinal, v.RootSequence, v.ProjectionSequence = ordinal, 0, sequence
	v.ToolCallID, v.InputHash = sql.NullString{}, sql.NullString{}
	if parent == "" {
		v.RootSequence = sequence
		v.ToolCallID, v.InputHash = sql.NullString{String: call, Valid: true}, sql.NullString{String: hash, Valid: true}
		if originCLI {
			v.OriginCli = 1
		}
	}
	v.CreatedAt, v.UpdatedAt = time.Now().Unix(), time.Now().Unix()
	if _, err := q.ReserveBatchNode(ctx, v); err != nil {
		return err
	}
	for i, child := range spec.Children {
		if err := batchInsertTree(ctx, q, child, owner, host, runner, root, fmt.Sprintf("%s.%d", node, i+1), node, int64(i+1), sequence, "", "", false); err != nil {
			return err
		}
	}
	return nil
}

// BatchAddition reserves a new accepted subtree at its parent ordinal.
type (
	BatchAddition struct {
		Parent  string
		Ordinal int64
		Node    BatchReservationNode
	}
	BatchProjection struct {
		Host, RunnerID string
		Sequence       int64
		Roots          []BatchRootProjection
		// Checkpoint records the (host, incarnation) transition sequence for rootless transitions and
		// Final; optional, applied in the same tx.
		Checkpoint            *db.UpdateBatchRunnerCheckpointParams
		finalizationAdmission *session.BatchFinalizationAdmission
	}
	BatchRootProjection struct {
		Owner, Root string
		Updates     []db.ProjectBatchNodeParams
		Additions   []BatchAddition
		Notices     []db.SelectBatchNodeNoticeParams
		// Logic rows written in the same transaction; AddDelta is the exact engine-created node list
		// (never inferred during replay).
		Definitions []db.BatchLogicDefinitionRow
		Decisions   []db.BatchLogicDecisionRow
		AddDelta    []db.BatchLogicAddDeltaRow
		ParkRecords []jobbatch.ParkRecord // park deltas, same-tx park ledger
	}
)

// Project commits one accepted transition, including the (host, incarnation) sequence checkpoint. Any missing update rolls everything back.
func (s *BatchStore) Project(ctx context.Context, p BatchProjection) error {
	// See ReserveIdentity: prepare before the tx holds the pool's only connection.
	jobbatch.MarkCommitPhase(ctx, jobbatch.CommitPhasePrepare)
	if err := db.PdaBatchEnsure(ctx, s.writer); err != nil {
		return err
	}
	jobbatch.MarkCommitPhase(ctx, jobbatch.CommitPhaseAcquire)
	return s.busyRetry.run(ctx, s.writer, func(tx *sql.Tx) error { return s.projectTx(ctx, p, tx) })
}

func (s *BatchStore) projectTx(ctx context.Context, p BatchProjection, tx *sql.Tx) error {
	var err error
	jobbatch.MarkCommitPhase(ctx, jobbatch.CommitPhaseStatements)
	owners := make([]string, 0, len(p.Roots))
	for _, root := range p.Roots {
		owners = append(owners, root.Owner)
	}
	if err := session.ValidateBatchFinalizationTx(ctx, tx, owners, p.finalizationAdmission); err != nil {
		return err
	}
	q := db.PdaBatchTxQueries(ctx, s.writer, tx)
	// Roots project before the checkpoint, so a stale-sequence root fence fails on the very first statement.
	for _, root := range p.Roots {
		if err = batchProjectRoot(ctx, q, p.Host, p.RunnerID, root, p.Sequence, true); err != nil {
			return err
		}
	}
	if p.Checkpoint != nil {
		if err = session.BatchRequireRow(q.UpdateBatchRunnerCheckpoint(ctx, *p.Checkpoint)); err != nil {
			return err
		}
	}
	// Injected read-back fault (test-only): aborts after every write, before the commit boundary.
	if s.snapshotFault != nil {
		if err = s.snapshotFault(); err != nil {
			return err
		}
	}
	jobbatch.MarkCommitPhase(ctx, jobbatch.CommitPhaseCommit)
	return nil
}

func batchProjectRoot(ctx context.Context, q *db.Queries, host, runner string, p BatchRootProjection, sequence int64, advance bool) error {
	// Reservation inserts carry their sequence already; every other projection fences the root sequence first.
	if advance {
		if err := session.BatchRequireRow(q.AdvanceBatchRootSequence(ctx, db.AdvanceBatchRootSequenceParams{RootID: p.Root, HostID: host, RunnerID: runner, OwnerSessionID: p.Owner, Sequence: sequence, UpdatedAt: time.Now().Unix()})); err != nil {
			return err
		}
	}
	// Additions precede updates: a fresh node's own Changed view must find its row.
	for _, a := range p.Additions {
		parent, e := q.GetBatchNode(ctx, db.GetBatchNodeParams{RootID: p.Root, NodeID: a.Parent, OwnerSessionID: p.Owner})
		if e != nil {
			return e
		}
		if parent.HostID != host || parent.Kind != "batch" || !batchStateLive(parent.State) {
			return session.ErrBatchProjectionConflict
		}
		if err := batchInsertTree(ctx, q, a.Node, p.Owner, host, runner, p.Root, fmt.Sprintf("%s.%d", a.Parent, a.Ordinal), a.Parent, a.Ordinal, sequence, "", "", false); err != nil {
			return err
		}
	}
	// The park terminal fence must judge each delta node's PERSISTED PRE-transition state (captured before the
	// updates below), so a legal same-transition containment Y is not rejected; union covers both delta kinds.
	var parkPreState map[string]string
	if len(p.ParkRecords) > 0 {
		parkPreState = make(map[string]string, len(p.Updates)+len(p.ParkRecords))
		for _, v := range p.Updates {
			row, err := q.GetBatchNode(ctx, db.GetBatchNodeParams{RootID: p.Root, NodeID: v.NodeID, OwnerSessionID: p.Owner})
			if err != nil {
				return err
			}
			parkPreState[v.NodeID] = row.State
		}
		for _, rec := range p.ParkRecords {
			if _, ok := parkPreState[string(rec.Node)]; ok {
				continue
			}
			row, err := q.GetBatchNode(ctx, db.GetBatchNodeParams{RootID: p.Root, NodeID: string(rec.Node), OwnerSessionID: p.Owner})
			if err != nil {
				return err
			}
			parkPreState[string(rec.Node)] = row.State
		}
	}
	for _, v := range p.Updates {
		v.RootID, v.HostID, v.OwnerSessionID, v.Sequence, v.UpdatedAt, v.RunnerID = p.Root, host, p.Owner, sequence, time.Now().Unix(), runner
		if err := session.BatchRequireRow(q.ProjectBatchNode(ctx, v)); err != nil {
			return err
		}
	}
	for _, v := range p.Notices {
		v.RootID, v.HostID, v.OwnerSessionID, v.RunnerID = p.Root, host, p.Owner, runner
		v.NoticeSequence = sql.NullInt64{Int64: sequence, Valid: true}
		v.UpdatedAt = time.Now().Unix()
		// R12-F round 4: only a root durably retired by a rerun (delivery='void') tolerates zero selected notices.
		root, err := q.GetBatchNode(ctx, db.GetBatchNodeParams{RootID: p.Root, NodeID: p.Root, OwnerSessionID: p.Owner})
		if err != nil {
			return err
		}
		if root.Delivery == "void" {
			continue
		}
		var fenced int
		if err := q.PdbBatchRawQueryRow(ctx, pdcBatchRootFenceSQL, p.Owner, host, p.Root, p.Root, root.RunnerID).Scan(&fenced); err != nil {
			return err
		}
		if fenced != 0 {
			v.Wake = 0
		}
		// Settled nodes are always in this transition's Changed set (engine.go): 0 rows = notice_selected was
		// already 1, an exact replay of THIS projection_sequence (#347); anything else a projection identity
		// conflict; batchNoticeSelectOrReplay (batch_delivery_store.go) decides.
		if err := batchNoticeSelectOrReplay(ctx, q, v, host, runner, sequence); err != nil {
			return err
		}
	}
	// Park deltas close with the logic rows: same transaction, same fences.
	if err := batchProjectParkTx(ctx, q, host, runner, p, sequence, parkPreState); err != nil {
		return err
	}
	if len(p.Definitions)+len(p.Decisions)+len(p.AddDelta) > 0 {
		if err := q.ApplyBatchLogicTx(ctx, p.Owner, p.Root, sequence, p.Definitions, p.Decisions, p.AddDelta); err != nil {
			return err
		}
	}
	return nil
}

func batchStateLive(state string) bool {
	return state == "pending" || state == "starting" || state == "running" || state == "cancelling"
}

func (s *BatchStore) Read(ctx context.Context, owner, root string) (BatchSnapshot, error) {
	tx, err := s.beginReadTx(ctx)
	if err != nil {
		return BatchSnapshot{}, err
	}
	defer tx.Rollback()
	snapshot, err := batchSnapshot(ctx, db.New(tx), owner, root)
	if err != nil {
		return BatchSnapshot{}, err
	}
	if err = tx.Commit(); err != nil {
		return BatchSnapshot{}, err
	}
	return snapshot, nil
}

func (s *BatchStore) LiveRootsForHost(ctx context.Context, host string) ([]db.BatchNode, error) {
	return db.New(s.writer).ListLiveBatchRootsForHost(ctx, host)
}

func (s *BatchStore) CreateControl(ctx context.Context, owner, host, root, node string) (db.BatchControlRequest, error) {
	return db.New(s.writer).CreateBatchControlRequest(ctx, db.CreateBatchControlRequestParams{RequestID: uuid.NewString(), OwnerSessionID: owner, HostID: host, RootID: root, NodeID: node, CreatedAt: time.Now().Unix()})
}

func (s *BatchStore) PendingControls(ctx context.Context, owner, host, root string) ([]db.BatchControlRequest, error) {
	return db.New(s.writer).ListPendingBatchControlRequests(ctx, db.ListPendingBatchControlRequestsParams{OwnerSessionID: owner, HostID: host, RootID: root})
}

func (s *BatchStore) AnswerControl(ctx context.Context, p db.AnswerBatchControlRequestParams) error {
	return session.BatchRequireRow(db.New(s.writer).AnswerBatchControlRequest(ctx, p))
}

func (s *BatchStore) DeleteRoot(ctx context.Context, owner, host, root string) error {
	q, err := db.PdaBatchWriterQueries(ctx, s.writer)
	if err != nil {
		return err
	}
	return session.BatchRequireRow(q.DeleteBatchSubtree(ctx, db.DeleteBatchSubtreeParams{OwnerSessionID: owner, HostID: host, RootID: root, NodeID: root}))
}

// RootOwner resolves the owning session of any projected root; cross-root transitions (admission, Release) project under the row's owner, never the hook identity's owner. It is a single read, not a lock across writer I/O.
func (s *BatchStore) RootOwner(ctx context.Context, root string) (string, error) {
	q, err := db.PdaBatchWriterQueries(ctx, s.writer)
	if err != nil {
		return "", err
	}
	row, err := q.GetBatchRootIdentity(ctx, root)
	if err != nil {
		return "", err
	}
	return row.OwnerSessionID, nil
}

type BatchCLIIdentity struct{ Owner, Root, Host, Runner, State string }

func (s *BatchStore) BatchCLIIdentities(ctx context.Context) ([]BatchCLIIdentity, error) {
	rows, err := s.writer.QueryContext(ctx, `SELECT owner_session_id,root_id,host_id,runner_id,state FROM batch_nodes WHERE node_id=root_id ORDER BY created_at,root_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []BatchCLIIdentity{}
	for rows.Next() {
		var x BatchCLIIdentity
		if err = rows.Scan(&x.Owner, &x.Root, &x.Host, &x.Runner, &x.State); err != nil {
			return nil, err
		}
		out = append(out, x)
	}
	return out, rows.Err()
}

func (s *BatchStore) BatchCLIFind(ctx context.Context, prefix string) (BatchCLIIdentity, string, error) {
	if strings.TrimSpace(prefix) == "" {
		return BatchCLIIdentity{}, "", errors.New("batch target is empty")
	}
	// Exact nodes (including roots) take precedence over prefix matches.
	var x BatchCLIIdentity
	var node string
	err := s.writer.QueryRowContext(ctx, `SELECT owner_session_id,root_id,host_id,runner_id,node_id,state FROM batch_nodes WHERE node_id=?`, prefix).Scan(&x.Owner, &x.Root, &x.Host, &x.Runner, &node, &x.State)
	if err == nil {
		return x, node, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return BatchCLIIdentity{}, "", err
	}
	rows, err := s.writer.QueryContext(ctx, `SELECT owner_session_id,root_id,host_id,runner_id,node_id,state FROM batch_nodes WHERE node_id=root_id AND node_id LIKE ? ESCAPE '\' ORDER BY root_id`, strings.NewReplacer("\\", "\\\\", "%", "\\%", "_", "\\_").Replace(prefix)+"%")
	if err != nil {
		return BatchCLIIdentity{}, "", err
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		if err = rows.Scan(&x.Owner, &x.Root, &x.Host, &x.Runner, &node, &x.State); err != nil {
			return BatchCLIIdentity{}, "", err
		}
		count++
	}
	if err = rows.Err(); err != nil {
		return BatchCLIIdentity{}, "", err
	}
	if count == 0 {
		return BatchCLIIdentity{}, "", sql.ErrNoRows
	}
	if count > 1 {
		return BatchCLIIdentity{}, "", errors.New("batch target prefix is ambiguous")
	}
	return x, node, nil
}

func (s *BatchStore) BatchCLIGetNode(ctx context.Context, owner, root, node string) (db.BatchNode, error) {
	return db.New(s.writer).GetBatchNode(ctx, db.GetBatchNodeParams{OwnerSessionID: owner, RootID: root, NodeID: node})
}

func (s *BatchStore) BatchCLIPollControl(ctx context.Context, t BatchControlTarget, id string, wait time.Duration) (db.BatchControlRequest, error) {
	ctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	return s.BatchWaitControl(ctx, t, id)
}

// BatchLiveProbe is one read-only live-attach lookup with exactly ReserveIdentity's attach fences (input hash, owning
// host, Runner incarnation); a mismatch is an ERROR, never a resubmission. The AnnounceMessageID-derived log key names
// the generated started-ack message; SubmittedMessageID/SubmittedRegistryID are OPTIONAL diagnostics (review 4), never
// matched against.
type BatchLiveProbe struct {
	Owner, Host, RunnerID, ToolCallID, InputHash string
	// SubmittedMessageID and SubmittedRegistryID are diagnostics only.
	SubmittedMessageID  string
	SubmittedRegistryID string
}

// BatchProbeLive reports the live root reserved for (owner, tool call id) under the caller's fences, WITHOUT inserting
// or projecting anything: the commit hook reserves at engine Submit time, so a probe must stay read-only or a first
// caller would create two reservations. attached=false with nil error means no live root exists; the caller submits.
func (s *BatchStore) BatchProbeLive(ctx context.Context, p BatchLiveProbe) (string, bool, error) {
	tx, err := s.writer.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return "", false, err
	}
	defer tx.Rollback()
	live, err := db.New(tx).GetLiveBatchRoot(ctx, db.GetLiveBatchRootParams{OwnerSessionID: p.Owner, ToolCallID: sql.NullString{String: p.ToolCallID, Valid: true}})
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	// R11F round-2 (P1-7 item 7): the schema forces task_kind/task_payload to
	// NULL on the kind='batch' ROOT row, so the one-item TASK spec can only be
	// reconstructed from the root's TASK CHILD row(s). Read them inside the
	// same read-only tx.
	children, err := db.New(tx).ListBatchNodes(ctx, db.ListBatchNodesParams{RootID: live.RootID, OwnerSessionID: p.Owner})
	if err != nil {
		return "", false, err
	}
	detail := batchProbeHashDetail(live, children, p.InputHash)
	if !detail.direct && resume.ProbeTaskFallbackMatch(ctx, db.New(tx), live.RootID, children, p.InputHash) { // LOCAL-Q stamped fallback (dormant)
		detail.fallback = true
	}
	if !detail.direct && !detail.fallback {
		slog.Warn("batch probe live input mismatch",
			"root", live.RootID,
			"tool_call_id", p.ToolCallID,
			"stored_hash", live.InputHash.String,
			"submitted_hash", p.InputHash,
			"reconstructed_task_hash", detail.taskHash,
			"direct_match", detail.direct,
			"fallback_match", detail.fallback,
			"announce_message_id", live.AnnounceMessageID.String,
			"submitted_message_id", p.SubmittedMessageID,
			"submitted_registry_id", p.SubmittedRegistryID,
			"stored_registry_id", detail.storedRegistryID,
			"task_children", batchProbeTaskChildCount(live, children))
		return "", false, ErrBatchInputMismatch
	}
	slog.Debug("batch probe live attach",
		"root", live.RootID,
		"tool_call_id", p.ToolCallID,
		"match", batchProbeMatchName(detail),
		"announce_message_id", live.AnnounceMessageID.String,
		"submitted_message_id", p.SubmittedMessageID,
		"submitted_registry_id", p.SubmittedRegistryID,
		"stored_registry_id", detail.storedRegistryID)
	if live.HostID != p.Host {
		return "", false, ErrBatchForeignLiveHost
	}
	if live.RunnerID != p.RunnerID {
		return "", false, ErrBatchRunnerMismatch
	}
	if err = tx.Commit(); err != nil {
		return "", false, err
	}
	return live.RootID, true, nil
}

// batchProbeTaskChildCount counts the root's direct task children for the mismatch diagnostics.
func batchProbeTaskChildCount(live db.BatchNode, children []db.BatchNode) int {
	count := 0
	for _, n := range children {
		if n.Kind == "task" && n.ParentID.Valid && n.ParentID.String == live.RootID {
			count++
		}
	}
	return count
}

// batchProbeMatchName names which hash comparison matched, for diagnostics.
func batchProbeMatchName(d batchProbeHashes) string {
	if d.direct {
		return "direct"
	}
	return "fallback"
}

// batchProbeHashes is the outcome of the probe's two hash comparisons and the mismatch diagnostics (storedRegistryID
// carries the stored task payload's registry_id for diagnostics only).
type batchProbeHashes struct {
	direct   bool
	fallback bool
	taskHash string
	// storedRegistryID carries the stored task payload's registry_id for
	// mismatch diagnostics only.
	storedRegistryID string
}

// batchProbeHashDetail compares the probe hash against the reserved rows and reports which comparison matched plus the
// reconstructed task hash for diagnostics. The direct match covers probes carrying the commit hook's canonical Spec
// hash (via the shared resume.StampedSpecHash rule); the recomputed match covers probes hashing the one-item TASK
// spec, reconstructed from the root's single TASK CHILD row (zero or several children fails closed), with the
// child's stored group and timeout so callers hashing the FULL task spec match.
func batchProbeHashDetail(live db.BatchNode, children []db.BatchNode, hash string) batchProbeHashes {
	detail := batchProbeHashes{direct: live.InputHash.String == hash}
	var task *db.BatchNode
	for i := range children {
		n := children[i]
		if n.NodeID == live.RootID || !n.ParentID.Valid || n.ParentID.String != live.RootID {
			continue
		}
		if n.Kind != "task" || task != nil {
			detail.taskHash = ""
			return detail
		}
		task = &children[i]
	}
	if task == nil || !task.TaskKind.Valid || !task.TaskPayload.Valid {
		return detail
	}
	detail.storedRegistryID = batchProbeStoredRegistryID(*task)
	spec := jobbatch.Spec{Task: &jobbatch.TaskSpec{
		Kind:    task.TaskKind.String,
		Group:   task.TaskGroup,
		Payload: json.RawMessage(task.TaskPayload.String),
		Timeout: time.Duration(task.TimeoutNs),
	}}
	detail.taskHash = batchCommitSpecHash(spec)
	detail.fallback = false // LOCAL-Q: stamp-aware match decided below (dormant)
	return detail
}

// BatchDeliveryOneItemCompletion resolves THE completion of a one-item batch (R11F P1-2) from ONE consistent snapshot
// read: the commit hook writes the Settled envelope on the settled NODE — for a one-item batch the single task child
// (root.1), not the root — so the read is the root envelope when present, else the single task child's; more than one
// child of the root with an unreadable stored envelope fails CLOSED. Terminal-without-envelope roots (review 5a): done
// only when the root AND every direct child are terminal; a live root or task child stays live (ok=false). A missing
// root row is "no persisted completion" (LoadDone ok=false), NOT an error; only GetBatchRoot (:one) yields no-rows.
func (s *BatchStore) BatchDeliveryOneItemCompletion(ctx context.Context, owner, root string) (session.BatchDeliveryEnvelope, bool, error) {
	snap, err := s.Read(ctx, owner, root)
	if err != nil {
		// A missing root row is "no persisted completion", NOT an error: LoadDone reports ok=false and AwaitDone
		// keeps waiting. The no-rows error can only originate from batchSnapshot's FIRST query (GetBatchRoot,
		// :one); ListBatchNodes is :many and never returns sql.ErrNoRows.
		if errors.Is(err, sql.ErrNoRows) {
			return session.BatchDeliveryEnvelope{}, false, nil
		}
		return session.BatchDeliveryEnvelope{}, false, err
	}
	if e, ok, err := batchDeliveryEnvelopeOf(snap.Root); ok || err != nil {
		return e, ok, err
	}
	var children []db.BatchNode
	for _, n := range snap.Nodes {
		if n.NodeID != root && n.ParentID.Valid && n.ParentID.String == root {
			children = append(children, n)
		}
	}
	if len(children) == 1 {
		if e, ok, err := batchDeliveryEnvelopeOf(children[0]); ok || err != nil {
			return e, ok, err
		}
	}
	// No envelope anywhere. A terminal root WITHOUT an executor response is delivered honestly from persisted
	// terminal facts; a live root or a live task child stays live (ok=false) and keeps waiting.
	return batchTerminalCompletion(snap.Root, children)
}

// batchDeliveryEnvelopeOf decodes one node's stored response envelope.
// ok=false when the node has no envelope yet (or the column is empty).
func batchDeliveryEnvelopeOf(n db.BatchNode) (session.BatchDeliveryEnvelope, bool, error) {
	if !n.ResponseEnvelope.Valid || n.ResponseEnvelope.String == "" {
		return session.BatchDeliveryEnvelope{}, false, nil
	}
	var e session.BatchDeliveryEnvelope
	if err := json.Unmarshal([]byte(n.ResponseEnvelope.String), &e); err != nil {
		return session.BatchDeliveryEnvelope{}, false, err
	}
	e.Ref = n.ResponseEnvelopeRef.String
	return e, true, nil
}

// batchNodeTerminal reports whether one batch node row is in a final state.
// The set matches jobbatch's State.Terminal and the terminal-state SQL of
// batch_stop.go; pending, starting, running and cancelling are live.
var batchTerminalStates = map[string]bool{"completed": true, "failed": true, "cancelled": true, "timed_out": true, "interrupted": true, "skipped": true}

func batchNodeTerminal(n db.BatchNode) bool { return batchTerminalStates[n.State] }

// batchProbeStoredRegistryID extracts ONLY the registry_id metadata field from the stored task payload for mismatch
// diagnostics; empty when absent or unparseable.
func batchProbeStoredRegistryID(task db.BatchNode) string {
	if !task.TaskPayload.Valid {
		return ""
	}
	var p struct {
		RegistryID string `json:"registry_id"`
	}
	if err := json.Unmarshal([]byte(task.TaskPayload.String), &p); err != nil {
		return ""
	}
	return p.RegistryID
}

// batchTerminalEnvelope builds the derived envelope from the primary row's terminal facts, falling back to the
// fallback row when the primary has none.
func batchTerminalEnvelope(primary, fallback db.BatchNode) session.BatchDeliveryEnvelope {
	code := primary.OutcomeCode
	if code == "" {
		code = fallback.OutcomeCode
	}
	summary := primary.OutcomeSummary
	if summary == "" {
		summary = fallback.OutcomeSummary
	}
	if summary == "" {
		summary = primary.Cause
	}
	if summary == "" {
		summary = fallback.Cause
	}
	if summary == "" {
		summary = code
	}
	if summary == "" {
		summary = primary.State + " without executor response"
	}
	return session.BatchDeliveryEnvelope{
		State:   primary.State,
		Code:    code,
		Summary: summary,
	}
}

// batchTerminalCompletion derives the honest, error-shaped completion of a
// terminal root that has no executor response envelope: done only when the
// root AND every direct child are terminal in the SAME snapshot. A ONE-ITEM
// root derives from its single TASK CHILD's own terminal outcome; a
// MULTI-ITEM root returns the ROOT-level outcome, the only honest aggregate
// this scalar envelope can carry. No fabricated success.
func batchTerminalCompletion(root db.BatchNode, children []db.BatchNode) (session.BatchDeliveryEnvelope, bool, error) {
	if !batchNodeTerminal(root) {
		return session.BatchDeliveryEnvelope{}, false, nil
	}
	for _, n := range children {
		if !batchNodeTerminal(n) {
			return session.BatchDeliveryEnvelope{}, false, nil
		}
	}
	if len(children) == 1 {
		return batchTerminalEnvelope(children[0], root), true, nil
	}
	return batchTerminalEnvelope(root, root), true, nil
}
