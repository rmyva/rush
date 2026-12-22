package jobbatch

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"
)

const runnerPublicationLimit = 1024

type runnerPublication struct {
	transition Transition
	records    []Record
	snapshots  map[ID]BatchView
	batches    map[ID]*Batch
	request    *runnerRequest
	answer     runnerAnswer
	fenced     []fencedReply
	// undo is the Engine checkpoint taken before this event: a failed storage
	// commit restores it before the fault is published.
	undo *engineCheckpoint
}

// fencedReply is a recordless answer held behind an earlier queued item.
type fencedReply struct {
	q      *runnerRequest
	answer runnerAnswer
}

type runnerCommitResult struct {
	item *runnerPublication
	err  string
}

func (r *Runner) Faulted() <-chan struct{} { return r.faulted }
func (r *Runner) FaultErr() error          { r.mu.Lock(); defer r.mu.Unlock(); return r.faultErr }

// resultAfterFault arbitrates uncommitted public results against a recorded
// fatal outcome. Published summaries, retained records and written reply slots
// are checked by their callers before using this helper.
func (r *Runner) resultAfterFault(err error) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.faultErr != nil {
		return r.faultErr
	}
	return err
}

// The committer owns no Engine or execution bookkeeping. It returns ordered
// acknowledgements to the owner, which alone publishes and dispatches effects.
func (r *Runner) committer() {
	for {
		select {
		case <-r.exited:
			return
		case <-r.faulted:
			return
		case item := <-r.commitInput:
			if r.FaultErr() != nil {
				return
			}
			reason := ""
			if item.transition.Sequence != 0 {
				reason = r.commit(item.transition)
			}
			r.commitResults <- runnerCommitResult{item: item, err: reason}
			if reason != "" {
				return
			}
		}
	}
}

func (r *Runner) commit(t Transition) string {
	progress := newCommitProgress()
	ctx, cancel := context.WithCancel(context.WithValue(context.WithoutCancel(r.host), commitProgressKey{}, progress))
	defer cancel()
	result := make(chan string, 1)
	var gate sync.Mutex
	claimed := false
	claim := func(reason string, cause error) {
		gate.Lock()
		if claimed {
			gate.Unlock()
			return
		}
		claimed = true
		if reason != "" {
			fault := progress.fault(reason, t, r.commitTimeout, cause)
			cancel()
			r.signalFaultError(fault)
		}
		result <- reason
		gate.Unlock()
	}
	timer := r.clock.AfterFunc(r.commitTimeout, func() { claim("timeout", nil) })
	defer timer.Stop()
	go func() {
		reason := "error"
		var hookErr error
		defer func() {
			if recover() != nil {
				reason = "panic"
			}
			claim(reason, hookErr)
			if r.requestHooks != nil && r.requestHooks.commitReturned != nil {
				r.requestHooks.commitReturned()
			}
		}()
		// Hook entry and every fault signal share r.mu; the local gate also
		// excludes a watchdog claim before it has signalled the global fault.
		gate.Lock()
		r.mu.Lock()
		// This is the logical hook-start point. A later fault may overlap
		// an already-started hook, but cannot authorize another start.
		allowed := !claimed && r.faultErr == nil
		r.mu.Unlock()
		gate.Unlock()
		if !allowed {
			return
		}
		MarkCommitPhase(ctx, CommitPhaseHook)
		hookErr = r.commitHook(ctx, t)
		if hookErr == nil {
			reason = ""
		}
	}()
	return <-result
}

// applyDurable captures a publication at acceptance, before later Engine
// inputs. undo is the pre-event checkpoint attached to the publication so a
// failed storage commit can restore the Engine state exactly.
func (r *Runner) applyDurable(t Transition, undo *engineCheckpoint) (Transition, error) {
	// Detach the PARK phase deltas from the Engine's transition slice: a
	// delayed durable commit must never observe a caller mutating the
	// caller-owned slice after acceptance (D2: the committed delta is
	// frozen at acceptance).
	if len(t.Park) > 0 {
		t.Park = append([]ParkRecord(nil), t.Park...)
	}
	item := &runnerPublication{transition: t, records: r.captureRecords(t), snapshots: make(map[ID]BatchView), batches: make(map[ID]*Batch), undo: undo}
	for id := range r.feed.known {
		if v, ok := r.engine.View(id); ok && v.State.Terminal() {
			frozen, stored := r.frozenSnapshots[id]
			if stored {
				if frozen.Node.ID != "" {
					frozen.Sequence = t.Sequence
					item.snapshots[id] = frozen
				}
				continue
			}
			s, ok := r.engine.Snapshot(id)
			if !ok {
				// Task ids have no batch snapshot; cache the miss so later
				// transitions stop calling Snapshot for them.
				r.frozenSnapshots[id] = BatchView{}
				continue
			}
			frozen = runnerCopySnapshot(s)
			r.frozenSnapshots[id] = frozen
			frozen.Sequence = t.Sequence
			item.snapshots[id] = frozen
			continue
		}
		if snapshot, ok := r.engine.Snapshot(id); ok {
			item.snapshots[id] = runnerCopySnapshot(snapshot)
		}
	}
	for _, s := range t.SettledRoots {
		item.batches[s.Root] = r.batches[s.Root]
	}
	for _, cmd := range t.Commands {
		if cmd.Type == CommandStartLeaf {
			ctx, cancel := context.WithCancel(context.WithoutCancel(r.host))
			v, _ := r.engine.View(cmd.Launch.ID)
			a := &runnerAttempt{ctx: ctx, root: v.Root, launch: cmd.Launch, cancel: cancel}
			r.attempts[cmd.Launch.Token] = a
			r.indexAttempt(a)
		}
	}
	for _, cmd := range t.Commands {
		if cmd.Type == CommandStopLeaf {
			r.dispatchStopCommand(cmd, t.Sequence)
		}
	}
	e := t.Event
	if e.Type == EventSettled || e.Type == EventStartRejected {
		if a := r.attempts[e.Token]; a != nil {
			if a.timer != nil {
				a.timer.Stop()
				a.timer = nil
			}
			a.cancel()
			a.retired = true
			// Mirrors the non-durable retirement at runner.go:357; the attempt
			// stays indexed for late physical returns, but its Launch payload
			// must not stay reachable.
			a.launch.Task.Payload = nil
			if a.handle != nil {
				a.handle.terminate()
			}
			r.dropSuperseded(a)
		}
	}
	if e.Type == EventRelease {
		r.speculativeReleased[e.Root] = true
		r.mu.Lock()
		handles := append([]*runnerHandle(nil), r.handles...)
		r.mu.Unlock()
		for _, h := range handles {
			if h.root == e.Root {
				h.giveUp()
			}
		}
		delete(r.batches, e.Root)
	}
	if t.Final {
		r.finalApplied = true
		// Final snapshots include roots settled by earlier transitions.
		for id := range r.feed.known {
			if snapshot, ok := r.engine.Snapshot(id); ok {
				item.snapshots[id] = runnerCopySnapshot(snapshot)
			}
		}
	}
	r.publicationQueue = append(r.publicationQueue, item)
	r.currentPublication = item
	if r.requestHooks != nil && r.requestHooks.transitioned != nil {
		// Callback consumers get their OWN detached copy of the PARK delta:
		// item.transition.Park is the captured commit payload, and a hook
		// mutating tr.Park in place (it is a plain caller-visible slice)
		// must never reach this item's commit hook or the records (D2: the
		// capture boundary is applyDurable, not hook discipline).
		cb := t
		if len(t.Park) > 0 {
			cb.Park = append([]ParkRecord(nil), t.Park...)
		}
		if len(t.Changed) > 0 {
			// Detached from item.transition.Changed for the same D2 reason:
			// item.transition is the commit payload, and a hook mutating its
			// (aliased) Changed slice would corrupt publish's view refresh.
			cb.Changed = append([]NodeView(nil), t.Changed...)
		}
		r.requestHooks.transitioned(cb)
	}
	return t, nil
}

func (r *Runner) acceptRequest(q *runnerRequest) {
	if err := r.FaultErr(); err != nil {
		r.reply(q, runnerAnswer{err: err})
		return
	}
	if r.requestHooks != nil && r.requestHooks.queued != nil {
		r.requestHooks.queued(q)
	}
	if !q.state.CompareAndSwap(runnerQueued, runnerAccepted) {
		return
	}
	if r.requestHooks != nil && r.requestHooks.accepted != nil {
		r.requestHooks.accepted(q)
	}
	r.currentPublication = nil
	answer := r.handleRequest(q)
	if r.commitHook == nil {
		r.reply(q, answer)
		return
	}
	item := r.currentPublication
	if item == nil {
		if len(r.publicationQueue) == 0 {
			// Nothing earlier is pending, so there is no fence to sit
			// behind: reply immediately without allocating anything.
			r.reply(q, answer)
			return
		}
		// A recordless answer must not allocate a publication, but it stays
		// fenced behind the newest queued item: publish or failCommit
		// answers it right after that item's own outcome, preserving reply
		// order without growing the bounded queue. The list is bounded by
		// concurrently blocked callers, each holding its own request.
		tail := r.publicationQueue[len(r.publicationQueue)-1]
		tail.fenced = append(tail.fenced, fencedReply{q: q, answer: answer})
		return
	}
	item.request, item.answer = q, answer
	r.currentPublication = nil
}

func (r *Runner) reply(q *runnerRequest, answer runnerAnswer) {
	if r.requestHooks != nil && r.requestHooks.reply != nil {
		r.requestHooks.reply(q)
	}
	select {
	case q.reply <- answer:
	default:
	}
	if r.requestHooks != nil && r.requestHooks.committed != nil {
		r.requestHooks.committed(q)
	}
}

func (r *Runner) publishedRead(q *runnerRequest) runnerAnswer {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.releasedNode(q.node) {
		return runnerAnswer{err: ErrReleased}
	}
	v, ok := r.views[q.node]
	if !ok {
		return runnerAnswer{err: ErrUnknownNode}
	}
	if q.op == runnerRequestView {
		return runnerAnswer{view: v}
	}
	s, ok := r.snapshots[q.node]
	if !ok {
		return runnerAnswer{err: ErrUnsupported}
	}
	return runnerAnswer{snapshot: runnerCopySnapshot(s)}
}

func (r *Runner) publish(item *runnerPublication) {
	t := item.transition
	if t.Sequence != 0 {
		r.mu.Lock()
		for _, v := range t.Changed {
			r.views[v.ID] = v
		}
		for id, snapshot := range item.snapshots {
			r.snapshots[id] = snapshot
		}
		if t.Event.Type == EventRelease {
			r.released[t.Event.Root] = true
			r.pruneRootAttempts(t.Event.Root)
			for id, v := range r.views {
				if v.Root == t.Event.Root {
					delete(r.views, id)
					delete(r.snapshots, id)
					delete(r.feed.known, id)
					delete(r.frozenSnapshots, id)
				}
			}
			delete(r.speculativeReleased, t.Event.Root)
		}
		r.mu.Unlock()
		if r.requestHooks != nil && r.requestHooks.beforeAppend != nil {
			r.requestHooks.beforeAppend(t)
		}
		r.appendRecords(item.records, t.Final)
		for _, s := range t.SettledRoots {
			if b := item.batches[s.Root]; b != nil {
				b.summary = s
				close(b.done)
				if r.requestHooks != nil && r.requestHooks.donePublished != nil {
					r.requestHooks.donePublished(b, t)
				}
			}
		}

		if t.Final {
			r.mu.Lock()
			r.closed = true
			r.mu.Unlock()
		}
	}
	if item.request != nil {
		r.reply(item.request, item.answer)
	}
	for _, fr := range item.fenced {
		r.reply(fr.q, fr.answer)
	}
	item.fenced = nil
	for _, cmd := range t.Commands {
		if cmd.Type == CommandStartLeaf {
			r.dispatchStart(cmd.Launch)
		}
	}
}

func (r *Runner) signalFault(reason string) {
	r.signalFaultError(fmt.Errorf("%w: %s", ErrCommitFailed, reason))
}

func (r *Runner) signalFaultError(err error) {
	r.mu.Lock()
	if r.faultErr != nil {
		r.mu.Unlock()
		return
	}
	r.faultErr = err
	close(r.faulted)
	r.mu.Unlock()
	r.feed.mu.Lock()
	close(r.feed.changed)
	r.feed.changed = make(chan struct{})
	r.feed.mu.Unlock()
	r.enqueue(runnerMessage{kind: runnerFaultSignal})
}

func (r *Runner) failCommit(reason string) {
	// A failed Add must not leave the Engine advanced past its rejected
	// storage commit: restore every still-queued Add checkpoint newest-first
	// (commits are ordered, so the newest restore lands exactly before the
	// oldest queued Add). Published Runner state never carried the Add, and
	// the Runner faults irrecoverably, so no later Apply can re-diverge it.
	r.mu.Lock() // every other Engine mutation runs under r.mu (see apply)
	for i := len(r.publicationQueue) - 1; i >= 0; i-- {
		if item := r.publicationQueue[i]; item.undo != nil {
			item.undo.restore(r.engine)
			item.undo = nil
		}
	}
	r.mu.Unlock()
	r.signalFault(reason)
	r.containNode("")
	for _, item := range r.publicationQueue {
		if item.request != nil {
			if item.answer.handle != nil {
				item.answer.handle.unpin()
			}
			r.reply(item.request, runnerAnswer{err: r.FaultErr()})
		}
		for _, fr := range item.fenced {
			// The fenced caller never receives a handle answer, so the
			// deferred unpin its wrapper would install never runs: release
			// the pin here, mirroring the item.answer handling above.
			if fr.answer.handle != nil {
				fr.answer.handle.unpin()
			}
			r.reply(fr.q, runnerAnswer{err: r.FaultErr()})
		}
	}
	r.publicationQueue = nil
	r.mu.Lock()
	handles := append([]*runnerHandle(nil), r.handles...)
	r.mu.Unlock()
	for _, h := range handles {
		h.giveUp()
	}
}

func (r *Runner) containNode(id ID) {
	for _, a := range r.attempts {
		if a.retired {
			continue
		}
		node := a.launch.ID
		if id != "" && node != id && !strings.HasPrefix(string(node), string(id)+".") {
			continue
		}
		a.contain = true
		a.cancel()
		if !a.dispatched {
			a.physicalReturn = true
			a.retired = true
		}
		if a.handle != nil {
			r.containHandle(a.handle)
		}
	}
}

func (r *Runner) containHandle(h *runnerHandle) {
	h.mu.Lock()
	stopped := h.stopCall != nil || h.terminated
	h.mu.Unlock()
	if !stopped {
		r.startOrQueueStop(h)
	}
}

func (r *Runner) registerHandle(a *runnerAttempt, execution Execution) {
	if a.handle != nil {
		return
	}
	h := &runnerHandle{runner: r, node: a.launch.ID, root: a.root, token: a.launch.Token, execution: execution}
	_, h.disposeRequired = execution.(Disposer)
	a.handle = h
	r.mu.Lock()
	r.handles = append(r.handles, h)
	r.mu.Unlock()
	if r.commitHook != nil && a.stopWaiting {
		r.dispatchWaitingStop(a)
	}
	if a.contain {
		r.containHandle(h)
	}
	// A physical report may already have been processed before Start
	// returned (a completion callback firing inside Executor.Start): the
	// completion message precedes runnerStartReturned in the inbox, and
	// while the leaf is not yet accepted it can never be a parked W/A
	// supersede (P requires an accepted leaf, which implies the handle is
	// already registered), so the report here is a retained pre-acceptance
	// report or a fault-path physical fact — either way the driver must be
	// terminated at registration, on the durable AND the non-durable path
	// alike, or the Y barrier could stay blocked forever.
	if a.physicalReport {
		h.terminate()
	}
	// A single fault decision owns both containment and give-up. A fault
	// arriving later is handled by the owner before its next cleanup turn.
	if r.FaultErr() != nil {
		a.contain = true
		a.cancel()
		r.containHandle(h)
		h.giveUp()
	}
}

func (r *Runner) faultDrained() (bool, <-chan struct{}) {
	pending := false
	for _, a := range r.attempts {
		if a.timer != nil {
			a.timer.Stop()
			a.timer = nil
		}
		if !a.retired && (!a.physicalReturn || (a.handle != nil && !a.physicalReport)) {
			pending = true
		}
	}
	r.mu.Lock()
	handles := append([]*runnerHandle(nil), r.handles...)
	r.mu.Unlock()
	for _, h := range handles {
		h.giveUp()
	}
	_, cleanupPending, changed := r.cleanupStatus()
	return !pending && !cleanupPending, changed
}

func (r *Runner) closeFault(ctx context.Context) error {
	select {
	case <-r.exited:
	case <-ctx.Done():
	}
	return r.FaultErr()
}

// CommitPhase identifies an owning-layer boundary, never request content.
type CommitPhase string

const (
	CommitPhaseWaitingHook CommitPhase = "waiting_hook"
	CommitPhaseHook        CommitPhase = "hook"
	CommitPhasePrepare     CommitPhase = "prepare"
	CommitPhaseAcquire     CommitPhase = "acquire_transaction"
	CommitPhaseStatements  CommitPhase = "statements"
	CommitPhaseCommit      CommitPhase = "commit_transaction"
)

// CommitFaultDetails is the immutable first-claim diagnostic snapshot.
type CommitFaultDetails struct {
	Kind         string
	Sequence     uint64
	Event        EventType
	Budget       time.Duration
	Elapsed      time.Duration
	Phase        CommitPhase
	PhaseElapsed time.Duration
}

// CommitFault preserves error identity without exposing hook error text.
type CommitFault struct {
	details CommitFaultDetails
	cause   error
}

func (e *CommitFault) Error() string { return ErrCommitFailed.Error() + ": " + e.details.Kind }

func (e *CommitFault) Unwrap() []error {
	if e.cause == nil {
		return []error{ErrCommitFailed}
	}
	return []error{ErrCommitFailed, e.cause}
}

func (e *CommitFault) Details() CommitFaultDetails { return e.details }

type commitProgressKey struct{}

type commitProgress struct {
	mu      sync.Mutex
	started time.Time
	changed time.Time
	phase   CommitPhase
}

func newCommitProgress() *commitProgress {
	now := time.Now()
	return &commitProgress{started: now, changed: now, phase: CommitPhaseWaitingHook}
}

// MarkCommitPhase is inert outside a Runner-owned commit context.
func MarkCommitPhase(ctx context.Context, phase CommitPhase) {
	switch phase {
	case CommitPhaseHook, CommitPhasePrepare, CommitPhaseAcquire, CommitPhaseStatements, CommitPhaseCommit:
	default:
		return
	}
	progress, _ := ctx.Value(commitProgressKey{}).(*commitProgress)
	if progress == nil {
		return
	}
	progress.mu.Lock()
	progress.phase = phase
	progress.changed = time.Now()
	progress.mu.Unlock()
}

func (p *commitProgress) fault(kind string, tr Transition, budget time.Duration, cause error) *CommitFault {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	return &CommitFault{details: CommitFaultDetails{
		Kind: kind, Sequence: tr.Sequence, Event: tr.Event.Type, Budget: budget,
		Elapsed: now.Sub(p.started), Phase: p.phase, PhaseElapsed: now.Sub(p.changed),
	}, cause: cause}
}

// engineCheckpoint is a full detached snapshot of the Engine taken before
// an EventAdd — or any event whose Apply can emit park deltas — whose
// storage commit may fail. Restore replaces every piece of Engine state such
// an event could have advanced — sequence, token and admission counters, the
// node forest including each node's PARK phase value (views are value
// copies, so public views come back byte-for-byte), the pending/ready
// decision queues with their node back-links, logicLive, the root/live
// slices and the process flags/maps (closing, final, known, released) — so
// a rejected storage commit cannot leave quarantined in-memory state and a
// clean retry lands on the same sequence, ordinals and IDs. Frozen logic
// graphs and compiled programs are immutable and stay shared. Checkpoints
// are single-use: the fault path restores exactly once and the Runner is
// terminal afterwards.
type engineCheckpoint struct {
	sequence, token                     uint64
	active, cursor, pendingDue, defByte int
	liveParkStates, pendingResumeCount  int
	closing, final                      bool
	known, released                     map[ID]bool
	groups                              map[string]int
	generation, blocked                 map[string]uint64
	roots, live, logicLive              []*treeNode
	pending, ready                      []*queueEntry
	nodes                               map[ID]*treeNode
}

func copyTreeNode(n *treeNode, m map[*treeNode]*treeNode) *treeNode {
	c := &treeNode{}
	*c = *n
	m[n] = c
	c.children = nil
	for _, child := range n.children {
		c.children = append(c.children, copyTreeNode(child, m))
	}
	if n.parent != nil {
		c.parent = m[n.parent]
	}
	// The logic reverse index must point at the CLONES: the shallow copies
	// retain pointers into the speculative tree whose views the failed event
	// already mutated, so a restored engine would read mutated sibling facts
	// (logicNames) and never match wake identities (logicMembers). Both are
	// rebuilt per bind, but a bind is skipped when an Add carries no logic —
	// exactly the rollback-then-settle path this checkpoint exists for. The
	// frozen logicGraph and its compiled Programs are immutable and stay
	// shared.
	if n.logicMembers != nil {
		c.logicMembers = make([]*treeNode, len(n.logicMembers))
		for i, mem := range n.logicMembers {
			c.logicMembers[i] = m[mem]
		}
	}
	if n.park != nil {
		// Detach the PARK phase value: a checkpoint restored after a failed
		// commit holds the pre-event value, and a delayed commit holding the
		// transition's detached deltas never observes the restore's pointer.
		p := *n.park
		c.park = &p
	}
	if n.logicNames != nil {
		c.logicNames = make(map[string][]*treeNode, len(n.logicNames))
		for name, rows := range n.logicNames {
			for _, mem := range rows {
				c.logicNames[name] = append(c.logicNames[name], m[mem])
			}
		}
	}
	return c
}

// checkpoint captures the complete Engine state (see engineCheckpoint).
// Every field an Add or a park-capable event can advance, including the O(1)
// live park-state and pending-resume counts, is captured for exact durable-fault rollback.
func (e *Engine) checkpoint() *engineCheckpoint {
	if e.checkpointProbe != nil {
		e.checkpointProbe()
	}
	m := make(map[*treeNode]*treeNode, len(e.nodes))
	cp := &engineCheckpoint{
		sequence: e.sequence, token: e.token, active: e.active, cursor: e.cursor,
		pendingDue: e.pendingDue, defByte: e.defBytesPending,
		liveParkStates: e.liveParkStates, pendingResumeCount: e.pendingResumeCount,
		closing: e.closing, final: e.final,
		known: make(map[ID]bool, len(e.known)), released: make(map[ID]bool, len(e.released)),
		groups: make(map[string]int, len(e.groups)), generation: make(map[string]uint64, len(e.generation)),
		blocked: make(map[string]uint64, len(e.blocked)), nodes: make(map[ID]*treeNode, len(e.nodes)),
	}
	for id, yes := range e.known {
		cp.known[id] = yes
	}
	for id, yes := range e.released {
		cp.released[id] = yes
	}
	for g, n := range e.groups {
		cp.groups[g] = n
	}
	for g, n := range e.generation {
		cp.generation[g] = n
	}
	for g, n := range e.blocked {
		cp.blocked[g] = n
	}
	entries := make(map[*queueEntry]*queueEntry, len(e.pending))
	cp.roots = make([]*treeNode, len(e.roots))
	for i, r := range e.roots {
		cp.roots[i] = copyTreeNode(r, m)
	}
	remap := func(src []*treeNode) []*treeNode {
		out := make([]*treeNode, len(src))
		for i, n := range src {
			out[i] = m[n]
		}
		return out
	}
	cp.live, cp.logicLive = remap(e.live), remap(e.logicLive)
	cp.pending, cp.ready = remapEntries(e.pending, m, entries), remapEntries(e.ready, m, entries)
	for id, old := range e.nodes {
		cp.nodes[id] = m[old]
		if old.q != nil { // queued entries were copied by remapEntries above
			cp.nodes[id].q = entries[old.q]
		}
	}
	return cp
}

func remapEntries(src []*queueEntry, m map[*treeNode]*treeNode, entries map[*queueEntry]*queueEntry) []*queueEntry {
	out := make([]*queueEntry, len(src))
	for i, ent := range src {
		c := entries[ent]
		if c == nil {
			cc := *ent
			cc.n = m[ent.n]
			c = &cc
			entries[ent] = c
		}
		out[i] = c
	}
	return out
}

// restore puts the Engine back exactly as the checkpoint found it. It must
// run on the owner loop with no Apply in flight and is single-use.
func (cp *engineCheckpoint) restore(e *Engine) {
	e.sequence, e.token, e.active, e.cursor = cp.sequence, cp.token, cp.active, cp.cursor
	e.pendingDue, e.defBytesPending = cp.pendingDue, cp.defByte
	e.closing, e.final, e.known, e.released = cp.closing, cp.final, cp.known, cp.released
	e.groups, e.generation, e.blocked = cp.groups, cp.generation, cp.blocked
	e.roots, e.live, e.logicLive = cp.roots, cp.live, cp.logicLive
	e.pending, e.ready, e.nodes = cp.pending, cp.ready, cp.nodes
	e.liveParkStates = cp.liveParkStates
	e.pendingResumeCount = cp.pendingResumeCount
}

// View returns a detached view of an unreleased node (payload-free).
func (e *Engine) View(id ID) (NodeView, bool) {
	n, ok := e.nodes[id]
	if !ok {
		return NodeView{}, false
	}
	return n.view, true
}

func (e *Engine) Snapshot(id ID) (BatchView, bool) {
	n, ok := e.nodes[id]
	if !ok || n.task != nil {
		return BatchView{}, false
	}
	v := BatchView{Sequence: e.sequence, Node: n.view, Counts: e.counts(n)}
	var walk func(*treeNode)
	walk = func(p *treeNode) {
		for _, c := range p.children {
			v.Descendants = append(v.Descendants, c.view)
			e.parkSnapshotRef(&v, c)
			walk(c)
		}
	}
	walk(n)
	return v, true
}

func (e *Engine) counts(n *treeNode) Counts {
	var counts Counts
	var walk func(*treeNode)
	walk = func(p *treeNode) {
		if p.task == nil {
			for _, c := range p.children {
				walk(c)
			}
			return
		}
		switch p.view.State {
		case StatePending:
			counts.Pending++
		case StateStarting, StateRunning, StateCancelling:
			counts.Active++
		case StateCompleted:
			counts.Completed++
		case StateFailed:
			counts.Failed++
		case StateCancelled:
			counts.Cancelled++
		case StateTimedOut:
			counts.TimedOut++
		case StateInterrupted:
			counts.Interrupted++
		case StateSkipped:
			counts.Skipped++
		}
		parkCounts(p.park, &counts)
	}
	walk(n)
	return counts
}

// resumeAfterAnswer restarts a paused timeout once the answer is accepted, so a
// park that never finishes stays bounded. Loop-only.
func (r *Runner) resumeAfterAnswer(node ID) {
	left, ok := r.pausedTimeouts[node]
	if !ok {
		return
	}
	delete(r.pausedTimeouts, node)
	r.resumeDeadlines[node] = r.clock.Now().Add(left)
	r.armNodeDeadline(node)
}

// stopNodeDeadline stops the node-keyed timer, if any. Loop-only.
func (r *Runner) stopNodeDeadline(node ID) {
	if timer := r.nodeDeadlineTimers[node]; timer != nil {
		timer.Stop()
		delete(r.nodeDeadlineTimers, node)
	}
}

// pauseTimeout stops a pausing timeout at park publication and keeps the time
// left for the continuation. A deadline already reached is left to expire.
// Loop-only.
func (r *Runner) pauseTimeout(node ID, token uint64) {
	a := r.attempts[token]
	if a == nil || !a.launch.Task.PauseTimeoutWhenParked || a.timer == nil {
		return
	}
	left := a.resumeDeadline.Sub(r.clock.Now())
	if left <= 0 {
		return
	}
	a.timer.Stop()
	a.timer, a.resumeDeadline = nil, time.Time{}
	r.pausedTimeouts[node] = left
}
