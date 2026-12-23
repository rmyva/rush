// Bounded delegation-evidence reader for the session-status work (design
// docs/plans/2026-12-12-session-status-design.md, implementation item 2).
//
// This file is READ ONLY and deliberately narrow: it takes exactly the lane-1
// sessobs observer handle (never a writer, never app.New), walks the held
// batch roots of the requested owner sessions through the existing batch
// indexes, follows explicit task->child links and nested batch groups one
// bounded step at a time, and returns message evidence without ever keeping
// tool arguments, tool results or reasoning text.
//
// Every read runs inside one short read-only snapshot transaction begun from
// that handle, and is bounded BEFORE aggregation or JSON expansion: each query
// asks for at most (remaining category, remaining rollup-1) data rows plus one
// overflow sentinel. The sentinel is never returned but is charged to the hard
// shared 4500-row rollup, so no query ever returns more rows than the rollup
// left. A cap marks the affected fact groups unknown; a capped read never
// reports an exact zero.
package sesskit

import (
	"context"
	"database/sql"
	"os"
	"sort"

	"github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/sessions/sessobs"
	"github.com/PHPCraftdream/rush/internal/session"
	sessionlock "github.com/PHPCraftdream/rush/internal/session/proc/sessionlock"
)

// Engineering cost caps. These bound the additional read (not just its
// output); they are cost limits, never health thresholds.
const (
	EvidenceDepthCap            = 16
	EvidenceBatchRowCap         = 256
	EvidenceHierarchyRowCap     = 64
	EvidenceWorkerCap           = 64
	EvidenceWorkerMessageRowCap = 512
	EvidenceMessageRowCap       = 4096
	EvidenceRollupRowCap        = 4500
	EvidencePartByteCap         = 4 << 20
)

// Named unknown fact groups. A consumer must mark these fields unknown
// instead of reporting an exact zero or "only".
const (
	EvidenceUnknownRead             = "read_error"
	EvidenceUnknownDepth            = "depth"
	EvidenceUnknownBatchRows        = "batch_rows"
	EvidenceUnknownHierarchyRows    = "hierarchy_rows"
	EvidenceUnknownWorkers          = "workers"
	EvidenceUnknownMessageRows      = "message_rows"
	EvidenceUnknownParts            = "parts"
	EvidenceUnknownRollupRows       = "rollup_rows"
	EvidenceUnknownDuplicateSession = "duplicate_session"
	EvidenceUnknownDanglingSession  = "dangling_session"
)

// DelegationEvidence is one owner session's bounded evidence. Complete is
// true only when every read for this owner (including nested owners) stayed
// inside every cap and succeeded.
type DelegationEvidence struct {
	Owner    string
	Roots    []DelegationRootEvidence
	Nested   []DelegationEvidence
	Complete bool
	Unknown  []string
}

// DelegationRootEvidence is one held batch root incarnation and the bound
// worker sessions observed inside it.
type DelegationRootEvidence struct {
	RootID     string
	ToolCallID string
	State      string
	Workers    []EvidenceWorker
	Complete   bool
	Unknown    []string
}

// EvidenceWorker is one distinct child session bound by a task node. NodeState
// is the observed task state (a settled task may still lead to nested live
// work); Depth is the node's distance from the root node.
type EvidenceWorker struct {
	SessionID    string
	NodeID       string
	ParentNodeID string
	NodeState    string
	// AssignedAt is the task node's existing created_at (Unix seconds): when
	// this worker was assigned. 0 means the assignment baseline is unknown.
	AssignedAt int64
	Depth      int
	Messages   []EvidenceMessage
	Complete   bool
	Unknown    []string
}

// EvidenceMessage keeps only timing/identity metadata and a redacted part
// projection. It has no field capable of carrying text, tool input, tool
// result bodies or reasoning.
type EvidenceMessage struct {
	ID        string
	Role      string
	CreatedAt int64
	// RowID is SQLite's monotonic insertion rowid: the reducer orders
	// same-second rows by (CreatedAt, RowID), never by the non-monotonic ID.
	RowID         int64
	UpdatedAt     int64
	FinishedAt    int64
	HasFinishedAt bool
	Summary       bool
	Origin        string
	NoticeKind    string
	Parts         []EvidencePart
}

// EvidencePart names a part's kind and, where relevant, only its tool name,
// call id, timing flags and the optional lane-2 event stamps. IssuedAt and
// ResultAt are the stored `issued_at`/`result_at` values (zero on legacy
// rows); they are kept so a consumer can time a call without deriving it
// from message creation or update timestamps.
type EvidencePart struct {
	Kind                string
	ToolName            string
	CallID              string
	Finished            bool
	Partial             bool
	FinishReason        string
	IssuedAt            int64
	ResultAt            int64
	ReasoningStartedAt  int64
	ReasoningFinishedAt int64
}

// ReadDelegationEvidence reads one bounded snapshot of the held delegation
// evidence of owners through the read-only observer handle. The row and byte
// budgets are shared across every listed owner and every nested owner. A
// missing handle is reported as unknown evidence, never as "no live work".
func ReadDelegationEvidence(ctx context.Context, obs *sessobs.Observer, owners []string) map[string]DelegationEvidence {
	if ctx == nil {
		ctx = context.Background()
	}
	out := make(map[string]DelegationEvidence, len(owners))
	unique := make([]string, 0, len(owners))
	for _, owner := range owners {
		if _, ok := out[owner]; ok {
			continue
		}
		out[owner] = DelegationEvidence{Owner: owner, Unknown: []string{EvidenceUnknownRead}}
		unique = append(unique, owner)
	}
	if obs == nil || obs.DB == nil || ctx.Err() != nil {
		for owner := range out {
			out[owner] = DelegationEvidence{Owner: owner, Unknown: []string{EvidenceUnknownRead}}
		}
		return out
	}
	// One short deferred read-only snapshot per database, so a walk cannot
	// observe a mixed state; an owner that cannot be read stays unknown.
	w := &evidenceWalk{budget: newEvidenceBudget(), owners: map[string]bool{}, workers: map[string]*EvidenceWorker{}}
	var shared *sql.Tx
	defer func() {
		if shared != nil {
			_ = shared.Rollback()
		}
	}()
	read := func(owner string) {
		conn, release, err := obs.Reader(ctx, owner)
		if err != nil {
			return
		}
		defer release()
		tx := shared
		if conn != obs.DB || tx == nil {
			if tx, err = conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true}); err != nil {
				return
			}
			if conn == obs.DB {
				shared = tx
			} else {
				defer func() { _ = tx.Rollback() }()
			}
		}
		w.tx = tx
		out[owner] = w.walkOwner(ctx, owner, 0)
	}
	for _, owner := range unique {
		if owner != "" {
			read(owner)
		}
	}
	return out
}

// evidenceBudget is the one shared budget of a read. All counters are rows;
// partBytes is the projected parts budget.
type evidenceBudget struct {
	batch, hierarchy, workers, messages, rollup, partBytes int
}

func newEvidenceBudget() *evidenceBudget {
	return &evidenceBudget{
		batch:     EvidenceBatchRowCap,
		hierarchy: EvidenceHierarchyRowCap,
		workers:   EvidenceWorkerCap,
		messages:  EvidenceMessageRowCap,
		rollup:    EvidenceRollupRowCap,
		partBytes: EvidencePartByteCap,
	}
}

// take returns how many data rows a query may return. The query itself must
// ask for take()+1 so overflow is detected before any aggregation happens.
// Because that extra row is a real returned row charged to the rollup, one
// rollup row is reserved: take()+1 never exceeds the remaining rollup, and a
// rollup of 0 or 1 cannot safely probe a sentinel, so it yields no rows.
func (b *evidenceBudget) take(remaining *int) int {
	if *remaining <= 0 {
		return 0
	}
	n := b.rollup - 1
	if n <= 0 {
		return 0
	}
	if *remaining < n {
		n = *remaining
	}
	return n
}

// settle charges the returned data rows and, when the extra sentinel row was
// observed, the reserved rollup row for it. take() guarantees that data rows
// plus sentinel fit inside the rollup, so this cannot drive it negative.
func (b *evidenceBudget) settle(remaining *int, got int, overflow bool) {
	*remaining -= got
	b.rollup -= got
	if overflow {
		b.rollup--
	}
}

// settleShared is settle for the shared overall message budget.
func (b *evidenceBudget) settleShared(got int, overflow bool) {
	b.messages -= got
	b.rollup -= got
	if overflow {
		b.rollup--
	}
}

// chargeLookup charges one repeat lookup (deduplicated session/node or an
// extra latest-assistant seek).
func (b *evidenceBudget) chargeLookup() bool {
	if b.rollup <= 0 {
		return false
	}
	b.rollup--
	return true
}

type evidenceWalk struct {
	tx     *sql.Tx
	budget *evidenceBudget
	owners map[string]bool
	// workers is the snapshot-global identity map of linked child sessions.
	// The first link establishes the canonical worker; later links (from any
	// root or owner) merge into it and are charged as repeat lookups. It also
	// keeps worker and message budgets from being spent twice for one session.
	workers map[string]*EvidenceWorker
}

type queuedNode struct {
	id    string
	kind  string
	depth int
}

type batchRootRow struct {
	rootID, toolCallID, state string
}

type hierarchyRow struct {
	nodeID, parentID, kind, state, childSessionID string
	createdAt                                     int64
}

type messageRow struct {
	id, role, origin, noticeKind, parts string
	createdAt, updatedAt                int64
	sortFresh, sortRowID                int64
	partsLen                            int
	partsLoaded                         bool
	finishedAt                          int64
	hasFinishedAt                       bool
	summary                             bool
}

// walkOwner reads one owner's held roots plus the workers' nested owners.
func (w *evidenceWalk) walkOwner(ctx context.Context, owner string, depth int) (ev DelegationEvidence) {
	ev = DelegationEvidence{Owner: owner}
	defer ev.finish()
	if depth > EvidenceDepthCap {
		addEvidenceUnknown(&ev.Unknown, EvidenceUnknownDepth)
		return ev
	}
	if w.owners[owner] {
		if !w.budget.chargeLookup() {
			addEvidenceUnknown(&ev.Unknown, EvidenceUnknownRollupRows)
		}
		addEvidenceUnknown(&ev.Unknown, EvidenceUnknownDuplicateSession)
		return ev
	}
	w.owners[owner] = true
	if ctx.Err() != nil {
		addEvidenceUnknown(&ev.Unknown, EvidenceUnknownRead)
		return ev
	}

	n := w.budget.take(&w.budget.batch)
	if n == 0 {
		addEvidenceUnknown(&ev.Unknown, EvidenceUnknownBatchRows)
		if w.budget.rollup < 2 {
			addEvidenceUnknown(&ev.Unknown, EvidenceUnknownRollupRows)
		}
		return ev
	}
	roots, overflow, seen, err := w.readHeldRoots(ctx, owner, n)
	if seen > n {
		overflow = true
	}
	dataRows := seen
	if dataRows > n {
		dataRows = n
	}
	// Charge every row the driver returned, including the sentinel, even when
	// scanning or iteration failed and the walk stops here.
	w.budget.settle(&w.budget.batch, dataRows, overflow)
	if err != nil {
		addEvidenceUnknown(&ev.Unknown, EvidenceUnknownRead)
		if overflow {
			addEvidenceUnknown(&ev.Unknown, EvidenceUnknownBatchRows)
		}
		return ev
	}
	if overflow {
		addEvidenceUnknown(&ev.Unknown, EvidenceUnknownBatchRows)
	}

	for _, root := range roots {
		rev := w.walkRoot(ctx, root)
		ev.Roots = append(ev.Roots, rev)
	}

	// Read each distinct worker once, after every root of this owner has been
	// walked: a child linked from two roots is one worker session. Messages
	// are read through the canonical worker so the duplicate link cannot spend
	// the shared message budget twice.
	for i := range ev.Roots {
		for j := range ev.Roots[i].Workers {
			if worker := w.workers[ev.Roots[i].Workers[j].SessionID]; worker != nil {
				w.readWorkerMessages(ctx, worker)
			}
		}
	}
	w.syncWorkers(ev.Roots)

	for i := range ev.Roots {
		for j := range ev.Roots[i].Workers {
			worker := &ev.Roots[i].Workers[j]
			sessionID := worker.SessionID
			if sessionID == "" {
				continue
			}
			if hasEvidenceUnknown(worker.Unknown, EvidenceUnknownDanglingSession) {
				// A linked child that has no sessions row cannot own held work.
				continue
			}
			if depth+1 > EvidenceDepthCap {
				addEvidenceUnknown(&ev.Unknown, EvidenceUnknownDepth)
				continue
			}
			ev.Nested = append(ev.Nested, w.walkOwner(ctx, sessionID, depth+1))
		}
	}
	// Nested owners can merge another link into a worker that a parent root
	// already owns; copy the final canonical state back into every root.
	w.syncWorkers(ev.Roots)
	return ev
}

// finish aggregates the named unknowns upward, sorts them and derives every
// completeness bit: one capped worker makes its root and owner incomplete, and
// one incomplete nested owner makes its parent incomplete.
func (ev *DelegationEvidence) finish() {
	for i := range ev.Roots {
		rev := &ev.Roots[i]
		for j := range rev.Workers {
			wv := &rev.Workers[j]
			for _, name := range wv.Unknown {
				addEvidenceUnknown(&rev.Unknown, name)
			}
		}
		for _, name := range rev.Unknown {
			addEvidenceUnknown(&ev.Unknown, name)
		}
	}
	for i := range ev.Nested {
		for _, name := range ev.Nested[i].Unknown {
			addEvidenceUnknown(&ev.Unknown, name)
		}
	}
	sort.Strings(ev.Unknown)
	ev.Complete = len(ev.Unknown) == 0
	for i := range ev.Roots {
		rev := &ev.Roots[i]
		sort.Strings(rev.Unknown)
		rev.Complete = len(rev.Unknown) == 0
		for j := range rev.Workers {
			wv := &rev.Workers[j]
			sort.Strings(wv.Unknown)
			wv.Complete = len(wv.Unknown) == 0
			if !wv.Complete {
				rev.Complete = false
			}
		}
		if !rev.Complete {
			ev.Complete = false
		}
	}
	for i := range ev.Nested {
		if !ev.Nested[i].Complete {
			ev.Complete = false
		}
	}
}

// walkRoot reads one root's hierarchy breadth-first through the parent index,
// bounded by depth, hierarchy rows, workers and the shared rollup. Messages
// are read by walkOwner after every root is known, so a session linked from
// more than one root is fetched exactly once.
func (w *evidenceWalk) walkRoot(ctx context.Context, root batchRootRow) DelegationRootEvidence {
	rev := DelegationRootEvidence{RootID: root.rootID, ToolCallID: root.toolCallID, State: root.state}
	queue := []queuedNode{{id: root.rootID, kind: "batch", depth: 0}}
	visited := map[string]bool{root.rootID: true}

	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if ctx.Err() != nil {
			addEvidenceUnknown(&rev.Unknown, EvidenceUnknownRead)
			break
		}
		if cur.depth >= EvidenceDepthCap {
			if cur.kind == "batch" {
				addEvidenceUnknown(&rev.Unknown, EvidenceUnknownDepth)
			}
			continue
		}
		n := w.budget.take(&w.budget.hierarchy)
		if n == 0 {
			addEvidenceUnknown(&rev.Unknown, EvidenceUnknownHierarchyRows)
			if w.budget.rollup < 2 {
				addEvidenceUnknown(&rev.Unknown, EvidenceUnknownRollupRows)
			}
			break
		}
		rows, overflow, seen, err := w.readHierarchy(ctx, root.rootID, cur.id, n)
		if seen > n {
			overflow = true
		}
		dataRows := seen
		if dataRows > n {
			dataRows = n
		}
		// Charge every row the driver returned before deciding whether the
		// partial hierarchy can be used.
		w.budget.settle(&w.budget.hierarchy, dataRows, overflow)
		if err != nil {
			addEvidenceUnknown(&rev.Unknown, EvidenceUnknownRead)
			if overflow {
				addEvidenceUnknown(&rev.Unknown, EvidenceUnknownHierarchyRows)
			}
			break
		}
		if overflow {
			addEvidenceUnknown(&rev.Unknown, EvidenceUnknownHierarchyRows)
		}
		for _, row := range rows {
			if visited[row.nodeID] {
				if !w.budget.chargeLookup() {
					addEvidenceUnknown(&rev.Unknown, EvidenceUnknownRollupRows)
				}
				continue
			}
			visited[row.nodeID] = true
			childDepth := cur.depth + 1
			if row.kind == "task" && row.childSessionID != "" {
				w.addWorker(ctx, &rev, row, childDepth)
			}
			if row.kind == "batch" {
				queue = append(queue, queuedNode{id: row.nodeID, kind: row.kind, depth: childDepth})
			}
		}
		if overflow {
			break
		}
	}

	if len(queue) > 0 {
		// The walk stopped with unvisited batch nodes: their children are
		// unknown regardless of which cap stopped it.
		addEvidenceUnknown(&rev.Unknown, EvidenceUnknownHierarchyRows)
	}
	return rev
}

// addWorker registers one distinct bound child session across the whole
// snapshot. A repeat link (from this root, another root, or another owner) is
// charged one rollup lookup and merged into the canonical worker: live wins
// over settled in either input order, and the duplicate never spends the
// worker or message budget again.
func (w *evidenceWalk) addWorker(ctx context.Context, rev *DelegationRootEvidence, row hierarchyRow, depth int) {
	if worker, ok := w.workers[row.childSessionID]; ok {
		if !w.budget.chargeLookup() {
			addEvidenceUnknown(&rev.Unknown, EvidenceUnknownRollupRows)
		}
		if !batchStateTerminal(row.state) && row.createdAt > worker.AssignedAt {
			worker.AssignedAt = row.createdAt
		}
		if batchStateTerminal(worker.NodeState) && !batchStateTerminal(row.state) {
			worker.NodeState = row.state
			worker.NodeID = row.nodeID
			worker.ParentNodeID = row.parentID
			worker.Depth = depth
		}
		return
	}
	if w.budget.workers <= 0 {
		addEvidenceUnknown(&rev.Unknown, EvidenceUnknownWorkers)
		return
	}
	w.budget.workers--
	assignedAt := int64(0)
	if !batchStateTerminal(row.state) {
		assignedAt = row.createdAt
	}
	worker := &EvidenceWorker{
		SessionID:    row.childSessionID,
		NodeID:       row.nodeID,
		ParentNodeID: row.parentID,
		NodeState:    row.state,
		AssignedAt:   assignedAt,
		Depth:        depth,
	}
	w.workers[worker.SessionID] = worker
	rev.Workers = append(rev.Workers, *worker)
	w.bindWorkerSession(ctx, worker)
}

// bindWorkerSession performs the bounded primary-key existence read for one
// distinct linked child. One rollup row is charged per lookup (the query can
// return at most that one row). An absent session leaves the worker explicitly
// unknown: an empty message list is never reported as an exact zero for a
// child that does not exist.
func (w *evidenceWalk) bindWorkerSession(ctx context.Context, worker *EvidenceWorker) {
	if !w.budget.chargeLookup() {
		addEvidenceUnknown(&worker.Unknown, EvidenceUnknownRollupRows)
		return
	}
	var id string
	err := w.tx.QueryRowContext(ctx, EvidenceChildSessionQuery, worker.SessionID).Scan(&id)
	switch {
	case err == sql.ErrNoRows:
		addEvidenceUnknown(&worker.Unknown, EvidenceUnknownDanglingSession)
	case err != nil:
		addEvidenceUnknown(&worker.Unknown, EvidenceUnknownRead)
	}
}

// syncWorkers copies each canonical worker's merged state back into every
// root that recorded it. The canonical pointer is stable even when a root's
// worker slice is reallocated by later appends.
func (w *evidenceWalk) syncWorkers(roots []DelegationRootEvidence) {
	for i := range roots {
		for j := range roots[i].Workers {
			if worker := w.workers[roots[i].Workers[j].SessionID]; worker != nil {
				roots[i].Workers[j] = *worker
			}
		}
	}
}

// readWorkerMessages reads the newest message rows of one worker. The latest
// non-summary assistant is included when it falls outside the page and both row
// caps still have room; otherwise the message facts are marked unknown so a
// stale page row is never mistaken for it.
func (w *evidenceWalk) readWorkerMessages(ctx context.Context, worker *EvidenceWorker) {
	if hasEvidenceUnknown(worker.Unknown, EvidenceUnknownDanglingSession) {
		// There is no session row to read messages from; the worker already
		// carries the named unknown instead of an exact empty message list.
		return
	}
	latestID := w.latestAssistantID(ctx, worker)

	allowed := EvidenceWorkerMessageRowCap
	rollupBound := false
	if w.budget.messages < allowed {
		allowed = w.budget.messages
	}
	// readMessageRows asks for allowed+1: reserve one rollup row for that
	// sentinel so the query never returns more rows than the rollup left.
	if w.budget.rollup-1 < allowed {
		allowed = w.budget.rollup - 1
		rollupBound = true
	}
	if allowed <= 0 {
		addEvidenceUnknown(&worker.Unknown, EvidenceUnknownMessageRows)
		if rollupBound {
			addEvidenceUnknown(&worker.Unknown, EvidenceUnknownRollupRows)
		}
		return
	}

	rows, overflow, seen, err := w.readMessageRows(ctx, worker.SessionID, allowed)
	if seen > allowed {
		overflow = true
	}
	dataRows := seen
	if dataRows > allowed {
		dataRows = allowed
	}
	// Charge every row the driver returned, including the sentinel, before
	// handling a partial-read error so the shared rollup cannot be reused.
	w.budget.settleShared(dataRows, overflow)
	if err != nil {
		addEvidenceUnknown(&worker.Unknown, EvidenceUnknownMessageRows)
		addEvidenceUnknown(&worker.Unknown, EvidenceUnknownRead)
		if overflow && rollupBound && w.budget.rollup <= 0 {
			addEvidenceUnknown(&worker.Unknown, EvidenceUnknownRollupRows)
		}
		return
	}
	if overflow {
		addEvidenceUnknown(&worker.Unknown, EvidenceUnknownMessageRows)
		if rollupBound && w.budget.rollup <= 0 {
			addEvidenceUnknown(&worker.Unknown, EvidenceUnknownRollupRows)
		}
	}
	seenLatest := false
	for _, row := range rows {
		if row.id == latestID {
			seenLatest = true
		}
		worker.Messages = append(worker.Messages, w.projectMessage(worker, row))
	}
	if latestID == "" || seenLatest {
		return
	}
	// The extra latest-assistant row is still a message row: it must fit both
	// the per-worker cap and the shared overall cap. If it does not, leave it
	// out and mark the message facts unknown rather than exceed either cap or
	// silently let a stale page row stand in for the latest assistant.
	if len(worker.Messages) >= EvidenceWorkerMessageRowCap || w.budget.messages <= 0 {
		addEvidenceUnknown(&worker.Unknown, EvidenceUnknownMessageRows)
		return
	}
	if !w.budget.chargeLookup() {
		addEvidenceUnknown(&worker.Unknown, EvidenceUnknownMessageRows)
		addEvidenceUnknown(&worker.Unknown, EvidenceUnknownRollupRows)
		return
	}
	// Reserve the shared message row before the read; an error still leaves the
	// row conservatively charged.
	w.budget.messages--
	row, err := w.readLatestAssistant(ctx, worker.SessionID)
	if err != nil {
		addEvidenceUnknown(&worker.Unknown, EvidenceUnknownMessageRows)
		addEvidenceUnknown(&worker.Unknown, EvidenceUnknownRead)
		return
	}
	if row.id == "" {
		return
	}
	worker.Messages = append(worker.Messages, w.projectMessage(worker, row))
}

// projectMessage turns one raw row into redacted evidence. partsLoaded is
// false when SQL already nulled parts past the aggregate byte budget (the row
// keeps its metadata and the parts fact becomes unknown); loaded part bytes
// are charged before any JSON expansion.
func (w *evidenceWalk) projectMessage(worker *EvidenceWorker, row messageRow) EvidenceMessage {
	msg := EvidenceMessage{
		ID:            row.id,
		Role:          row.role,
		CreatedAt:     row.createdAt,
		RowID:         row.sortRowID,
		UpdatedAt:     row.updatedAt,
		FinishedAt:    row.finishedAt,
		HasFinishedAt: row.hasFinishedAt,
		Summary:       row.summary,
		Origin:        row.origin,
		NoticeKind:    row.noticeKind,
	}
	if !row.partsLoaded {
		// SQL already nulled parts outside the aggregate byte budget.
		addEvidenceUnknown(&worker.Unknown, EvidenceUnknownParts)
		return msg
	}
	if len(row.parts) > w.budget.partBytes {
		addEvidenceUnknown(&worker.Unknown, EvidenceUnknownParts)
		return msg
	}
	w.budget.partBytes -= len(row.parts)
	parts, ok := projectEvidenceParts(row.parts)
	if !ok {
		addEvidenceUnknown(&worker.Unknown, EvidenceUnknownParts)
		return msg
	}
	msg.Parts = parts
	return msg
}

// latestAssistantID charges and reads at most one newest-assistant identity
// without projecting any part bytes. Failure is not fatal: it only makes the
// message facts unknown.
func (w *evidenceWalk) latestAssistantID(ctx context.Context, worker *EvidenceWorker) string {
	if !w.budget.chargeLookup() {
		addEvidenceUnknown(&worker.Unknown, EvidenceUnknownMessageRows)
		addEvidenceUnknown(&worker.Unknown, EvidenceUnknownRollupRows)
		return ""
	}
	var id string
	err := w.tx.QueryRowContext(ctx, EvidenceLatestAssistantIDQuery, worker.SessionID).Scan(&id)
	switch {
	case err == sql.ErrNoRows:
		return ""
	case err != nil:
		addEvidenceUnknown(&worker.Unknown, EvidenceUnknownMessageRows)
		addEvidenceUnknown(&worker.Unknown, EvidenceUnknownRead)
		return ""
	}
	return id
}

// DelegationWorkerLiveness reads the separately sourced, nonblocking session
// lock facts of the named workers. Only a held or dead lock is a liveness
// fact; an absent, released or unreadable lock leaves the worker out of the
// map, which the reducer reports as unknown, never dead. A batch host being
// alive is deliberately not consulted: it does not prove its child is in a
// turn.
// DelegationWorkerPulses reads the nonblocking session-lock mtime pulse of
// each worker. An absent or unreadable lock contributes no pulse.
func DelegationWorkerPulses(dataDir string, ids []string) map[string]int64 {
	out := make(map[string]int64, len(ids))
	for _, id := range ids {
		st, err := os.Stat(sessionlock.SessionLockPath(dataDir, id))
		if err == nil {
			out[id] = st.ModTime().Unix()
		}
	}
	return out
}

func DelegationWorkerLiveness(ctx context.Context, a *app.App, ids []string) map[string]bool {
	out := make(map[string]bool, len(ids))
	if a == nil || len(ids) == 0 {
		return out
	}
	acts, err := a.SessionActivityBatch(ctx, ids)
	if err != nil {
		return out
	}
	for _, id := range ids {
		act, ok := acts.ByID[id]
		if !ok {
			continue
		}
		switch act.Facts.Lock.Kind {
		case session.LockHeld:
			out[id] = true
		case session.LockDead:
			out[id] = false
		}
	}
	return out
}
