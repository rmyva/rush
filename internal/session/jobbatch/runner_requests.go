package jobbatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

// ErrInvalidStamp refuses a Submit carrying an admission stamp outside the
// closed vocabulary (LOCAL-Q phase 2). It is command-scoped: the Runner is
// never faulted and no durable state is touched.
var ErrInvalidStamp = errors.New("jobbatch: invalid admission stamp")

// OneItem produces an ordinary batch and detaches the task's mutable payload.
func OneItem(task TaskSpec) Spec {
	task.Payload = append(json.RawMessage(nil), task.Payload...)
	return Spec{Batch: &BatchSpec{Mode: ModeParallel, Notify: NotifyAll, Items: []Spec{{Task: &task}}}}
}

func (r *Runner) Submit(ctx context.Context, req SubmitRequest) (*Batch, error) {
	// Stamp gate (LOCAL-Q phase 2): an invalid stamp is a typed, command-scoped
	// refusal returned to the caller BEFORE the runner loop sees the request —
	// no row, no fault; a subsequent valid submit must work.
	if req.Stamp != nil {
		if err := req.Stamp.Valid(); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidStamp, err)
		}
	}
	if err := r.FaultErr(); err != nil {
		return nil, err
	}
	if r.isClosed() {
		return nil, r.resultAfterFault(ErrClosed)
	}
	if req.Spec.Batch == nil || req.Spec.Task != nil {
		if r.commitHook != nil {
			return nil, r.request(ctx, &runnerRequest{validationErr: ErrInvalidSpec}).err
		}
		return nil, ErrInvalidSpec
	}
	items, err := r.cloneSpecs([]Spec{req.Spec})
	if err != nil {
		if r.commitHook != nil {
			return nil, r.request(ctx, &runnerRequest{validationErr: err}).err
		}
		return nil, err
	}
	if r.requestClosedRoot(req.Root) {
		return nil, fmt.Errorf("%w: %s was handed off", ErrReleased, req.Root)
	}
	a := r.request(ctx, &runnerRequest{event: Event{Type: EventSubmit, Root: req.Root, Spec: items[0], Ref: req.Ref, Stamp: req.Stamp}})
	return a.batch, a.err
}

// requestClosedRoot reports whether a root id was already handed off by a
// completed PORT-C2 handoff; such a root can never re-enter this Runner.
func (r *Runner) requestClosedRoot(root ID) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.detached[root]
}

func (r *Runner) Add(ctx context.Context, req AddRequest) ([]ID, error) {
	if err := r.FaultErr(); err != nil {
		return nil, err
	}
	if r.isClosed() {
		return nil, r.resultAfterFault(ErrClosed)
	}
	items, err := r.cloneSpecs(req.Items)
	if err != nil {
		if r.commitHook != nil {
			return nil, r.request(ctx, &runnerRequest{validationErr: err}).err
		}
		return nil, err
	}
	a := r.request(ctx, &runnerRequest{event: Event{Type: EventAdd, Parent: req.Parent, Items: items, Ref: req.Ref}})
	return a.ids, a.err
}

func (r *Runner) Stop(ctx context.Context, id ID) error {
	return r.request(ctx, &runnerRequest{event: Event{Type: EventStopRequested, Node: id}}).err
}

func (r *Runner) CapacityAvailable(ctx context.Context, group string) error {
	return r.request(ctx, &runnerRequest{event: Event{Type: EventCapacityAvailable, Group: group}}).err
}

func (r *Runner) Release(ctx context.Context, id ID) error {
	return r.request(ctx, &runnerRequest{event: Event{Type: EventRelease, Root: id}}).err
}

func (r *Runner) View(ctx context.Context, id ID) (NodeView, error) {
	a := r.request(ctx, &runnerRequest{op: runnerRequestView, node: id})
	return a.view, a.err
}

func (r *Runner) Snapshot(ctx context.Context, id ID) (BatchView, error) {
	a := r.request(ctx, &runnerRequest{op: runnerRequestSnapshot, node: id})
	return a.snapshot, a.err
}

func (r *Runner) Output(ctx context.Context, id ID, cursor uint64) (chunk OutputChunk, err error) {
	a := r.request(ctx, &runnerRequest{op: runnerRequestOutput, node: id})
	if a.err != nil {
		return OutputChunk{}, a.err
	}
	defer a.handle.unpin()
	defer func() {
		if fault := r.resultAfterFault(nil); fault != nil {
			err = fault
			chunk = OutputChunk{}
		}
	}()
	defer func() {
		if recover() != nil {
			chunk = OutputChunk{}
			err = ErrExecutorPanic
		}
	}()
	return a.handle.execution.(OutputReader).ReadOutput(ctx, cursor)
}

func (r *Runner) Inject(ctx context.Context, id ID, msg json.RawMessage) (err error) {
	msg = append(json.RawMessage(nil), msg...)
	a := r.request(ctx, &runnerRequest{op: runnerRequestInject, node: id})
	if a.err != nil {
		return a.err
	}
	defer a.handle.unpin()
	defer func() { err = r.resultAfterFault(err) }()
	defer func() {
		if recover() != nil {
			err = ErrExecutorPanic
		}
	}()
	return a.handle.execution.(Messenger).Inject(ctx, msg)
}

func (r *Runner) handleRequest(q *runnerRequest) runnerAnswer {
	if q.validationErr != nil {
		return runnerAnswer{err: q.validationErr}
	}
	if r.finalApplied {
		if q.op == runnerRequestView || q.op == runnerRequestSnapshot {
			return r.publishedRead(q)
		}
		return runnerAnswer{err: ErrClosed}
	}
	if q.op == runnerRequestProbe {
		q.probe()
		return runnerAnswer{}
	}
	if q.op == runnerRequestAdopt {
		// ADOPT-C dormant import: validate-then-seed on the owner loop; no
		// dispatch, no feed record, no commit hook call. PORT-C3: the answer
		// carries the Runner's own Batch handle of the imported root.
		batch, err := r.importAdoptedOnLoop(q.adopt)
		return runnerAnswer{batch: batch, err: err}
	}
	if q.op == runnerRequestAdoptReady {
		return runnerAnswer{err: r.adoptReadyOnLoop()}
	}
	if q.op == runnerRequestEnableAdopted {
		return runnerAnswer{err: r.enableAdoptedOnLoop(q.node)}
	}
	if q.op == runnerRequestHandoff {
		r.beginHandoff(q)
		return runnerAnswer{}
	}
	if q.op == runnerRequestClose {
		if !r.closing {
			r.closing = true
			_, err := r.apply(Event{Type: EventHostClosing})
			return runnerAnswer{err: err}
		}
		return runnerAnswer{}
	}
	if r.closing && (q.event.Type == EventSubmit || q.event.Type == EventAdd || q.op == runnerRequestInject) {
		return runnerAnswer{err: ErrClosing}
	}
	if q.op != runnerRequestEvent {
		return r.inspectRequest(q)
	}
	e := q.event
	// PORT-C2 freeze (dormant): a handing-off root admits no new attempt and
	// accepts no stop, park event or deadline message; other roots untouched.
	if r.handoff != nil {
		frozen := r.handoff.root
		switch {
		case e.Type == EventSubmit && e.Root == frozen,
			e.Type == EventAdd && r.handoffFrozenRoot(e.Parent) != "",
			e.Type == EventStopRequested && r.handoffFrozenRoot(e.Node) != "",
			isParkEvent(e.Type) && r.handoffFrozenRoot(e.Node) != "":
			return runnerAnswer{err: fmt.Errorf("%w: %s is handing off", ErrHandoffBusy, frozen)}
		}
	}
	if isParkEvent(e.Type) {
		// PARK physical Y barrier (owner loop, before any engine mutation):
		// a Y whose suspended driver has not returned, or whose execution
		// still holds pins, is refused without touching Engine state.
		if err := r.parkBarrier(e); err != nil {
			return runnerAnswer{err: err}
		}
	}
	if e.Type == EventStopRequested {
		v, err := r.lookup(e.Node)
		if err != nil {
			return runnerAnswer{err: err}
		}
		if v.State.Terminal() {
			return runnerAnswer{}
		}
		if r.commitHook != nil && v.State == StateCancelling && v.Cause != CauseNone && v.Control != ControlFailed && !r.engine.subtreeStopRetryable(e.Node) {
			// A stop is already in flight for this leaf: repeated redundant
			// stops coalesce into it instead of queueing another publication
			// behind a held commit. This is an authorized behavior change: a
			// coalesced stop no longer advances the sequence or appends a
			// feed record. ControlFailed is excluded so the engine's retry
			// path can still re-arm the stop.
			return runnerAnswer{}
		}
	}
	var batch *Batch
	if e.Type == EventSubmit {
		// Install before Apply, since an empty root can settle in its creating event.
		if _, exists := r.batches[e.Root]; exists {
			return runnerAnswer{err: ErrDuplicateRoot}
		}
		batch = &Batch{runner: r, id: e.Root, done: make(chan struct{})}
		r.batches[e.Root] = batch
	}
	// New direct children have append-only ordinals beyond the prior maximum.
	lastOrdinal := 0
	if e.Type == EventAdd {
		if s, ok := r.engine.Snapshot(e.Parent); ok {
			for _, v := range s.Descendants {
				if v.Parent == e.Parent && v.Ordinal > lastOrdinal {
					lastOrdinal = v.Ordinal
				}
			}
		}
	}
	t, err := r.apply(e)
	if err != nil {
		if batch != nil {
			delete(r.batches, e.Root)
		}
		return runnerAnswer{err: err}
	}
	answer := runnerAnswer{batch: batch}
	if e.Type == EventAdd {
		var direct []NodeView
		seen := make(map[ID]bool)
		for _, v := range t.Changed {
			if v.Ordinal > lastOrdinal && v.Parent == e.Parent && !seen[v.ID] {
				seen[v.ID] = true
				direct = append(direct, v)
			}
		}
		sort.Slice(direct, func(i, j int) bool { return direct[i].Ordinal < direct[j].Ordinal })
		for _, v := range direct {
			answer.ids = append(answer.ids, v.ID)
		}
	}
	return answer
}

func (r *Runner) releasedNode(id ID) bool {
	// Design §§3.4/4.5: Core may discard released views; only root
	// tombstones survive, including for descendant accesses. Root IDs never
	// contain a dot, so the root component is the first dot-separated token.
	root, _, _ := strings.Cut(string(id), ".")
	return r.released[ID(root)]
}

func (r *Runner) lookup(id ID) (NodeView, error) {
	if r.commitHook != nil {
		root, _, _ := strings.Cut(string(id), ".")
		if r.speculativeReleased[ID(root)] {
			return NodeView{}, ErrReleased
		}
	}
	if r.releasedNode(id) {
		return NodeView{}, ErrReleased
	}
	v, ok := r.engine.View(id)
	if !ok {
		return NodeView{}, ErrUnknownNode
	}
	if r.released[v.Root] {
		return NodeView{}, ErrReleased
	}
	return v, nil
}

func (r *Runner) inspectRequest(q *runnerRequest) runnerAnswer {
	if r.commitHook != nil && (q.op == runnerRequestView || q.op == runnerRequestSnapshot) {
		return r.publishedRead(q)
	}
	v, err := r.lookup(q.node)
	if r.handoff != nil && r.handoffFrozenRoot(q.node) != "" {
		return runnerAnswer{err: fmt.Errorf("%w: %s is handing off", ErrHandoffBusy, r.handoff.root)}
	}
	if r.commitHook != nil && q.op == runnerRequestOutput && err == nil {
		published := r.publishedRead(&runnerRequest{op: runnerRequestView, node: q.node})
		if published.err != nil {
			return published
		}
		v = published.view
		if v.Kind == KindTask && v.State == StateStarting {
			return runnerAnswer{err: ErrNotStarted}
		}
	}
	if err != nil {
		return runnerAnswer{err: err}
	}
	switch q.op {
	case runnerRequestView:
		return runnerAnswer{view: v}
	case runnerRequestSnapshot:
		if v.Kind != KindBatch {
			return runnerAnswer{err: ErrUnsupported}
		}
		s, ok := r.engine.Snapshot(q.node)
		if !ok {
			return runnerAnswer{err: ErrUnknownNode}
		}
		return runnerAnswer{snapshot: runnerCopySnapshot(s)}
	}
	if v.Kind != KindTask {
		return runnerAnswer{err: ErrUnsupported}
	}
	if q.op == runnerRequestOutput || q.op == runnerRequestInject {
		// PARK pin guard (finding 2, dormant): the guard must match the
		// token the pin operation actually SELECTS (v above — the published
		// view under a durable Runner). While an unresolved W/A question
		// stands, a new pin could invalidate the Y quiescence barrier; and
		// while a speculative C is applied but its commit/publication is
		// still pending, the continuation's R phase is live while the
		// selected token is still the stale pre-C published token, so the
		// pin would attach to the OLD execution. Parked leaves refuse new
		// pin operations; leaves without park state are byte-identical.
		if r.engine.parkQuestionLive(q.node) || r.engine.parkTokenStale(q.node, v.Token) || r.engine.parkDispositionCharged(q.node) {
			return runnerAnswer{err: ErrInvalidEvent}
		}
	}
	if q.op == runnerRequestInject && (v.State.Terminal() || v.State == StateCancelling) {
		return runnerAnswer{err: ErrTerminal}
	}
	a := r.attempts[v.Token]
	if a == nil || a.handle == nil {
		return runnerAnswer{err: ErrNotStarted}
	}
	h := a.handle
	if q.op == runnerRequestOutput {
		if _, ok := h.execution.(OutputReader); !ok {
			return runnerAnswer{err: ErrUnsupported}
		}
	} else {
		if _, ok := h.execution.(Messenger); !ok {
			return runnerAnswer{err: ErrUnsupported}
		}
	}
	h.mu.Lock()
	if h.givenUp {
		h.mu.Unlock()
		return runnerAnswer{err: ErrReleased}
	}
	h.pins++
	h.mu.Unlock()
	return runnerAnswer{handle: h}
}

func runnerCopySnapshot(s BatchView) BatchView {
	s.Descendants = append([]NodeView(nil), s.Descendants...)
	if len(s.ParkQuestions) > 0 {
		s.ParkQuestions = append([]ParkRef(nil), s.ParkQuestions...)
	}
	return s
}

// cloneSpecs is iterative, path-cycle aware and bounded before allocating child
// arrays. Shared acyclic subtrees are copied independently. Validation of policy
// and Add's root-relative depth/node budget still belongs to Engine.Apply.
func (r *Runner) cloneSpecs(src []Spec) ([]Spec, error) {
	if len(src) > r.maxNodes {
		return nil, ErrInvalidSpec
	}
	dst := make([]Spec, len(src))
	type frame struct {
		src   Spec
		dst   *Spec
		depth int
		leave *BatchSpec
	}
	stack := make([]frame, 0, len(src))
	for i := len(src) - 1; i >= 0; i-- {
		stack = append(stack, frame{src: src[i], dst: &dst[i], depth: 1})
	}
	path := make(map[*BatchSpec]bool)
	nodes := 0
	scheduled := len(src)
	for len(stack) > 0 {
		f := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if f.leave != nil {
			delete(path, f.leave)
			continue
		}
		nodes++
		if nodes > r.maxNodes || f.depth > r.maxDepth || (f.src.Task == nil) == (f.src.Batch == nil) {
			return nil, ErrInvalidSpec
		}
		if f.src.Task != nil {
			task := *f.src.Task
			task.Payload = append(json.RawMessage(nil), task.Payload...)
			task.logic = cloneLogic(task.logic)
			f.dst.Task = &task
			continue
		}
		b := f.src.Batch
		if path[b] || len(b.Items) > r.maxNodes-scheduled {
			return nil, ErrInvalidSpec
		}
		scheduled += len(b.Items)
		copyBatch := *b
		copyBatch.Items = make([]Spec, len(b.Items))
		f.dst.Batch = &copyBatch
		path[b] = true
		stack = append(stack, frame{leave: b})
		for i := len(b.Items) - 1; i >= 0; i-- {
			stack = append(stack, frame{src: b.Items[i], dst: &copyBatch.Items[i], depth: f.depth + 1})
		}
	}
	return dst, nil
}

func (r *Runner) Close(ctx context.Context) error {
	// Close's context bounds only this waiter; publish lifetime intent even
	// when it is already cancelled, without an abandonable request.
	r.closeOnce.Do(func() { r.enqueue(runnerMessage{kind: runnerClosingIntent}) })
	select {
	case <-r.faulted:
		return r.closeFault(ctx)
	case <-r.final:
	case <-ctx.Done():
		select {
		case <-r.final:
		default:
			if r.FaultErr() != nil {
				return r.closeFault(ctx)
			}
			if r.requestHooks != nil && r.requestHooks.closeBeforeFeedLock != nil {
				r.requestHooks.closeBeforeFeedLock()
			}
			// Final is the public boundary, not the later implicit give-up.
			// Hold the feed lock so timeout cannot race Final publication.
			r.feed.mu.Lock()
			if r.feed.final == 0 {
				err := r.closeTimeout()
				r.feed.mu.Unlock()
				if errors.Is(err, ErrCommitFailed) {
					return r.closeFault(ctx)
				}
				return r.resultAfterFault(err)
			}
			r.feed.mu.Unlock()
		}
	}
	for {
		failures, pending, changed := r.cleanupStatus()
		if !pending {
			if len(failures) > 0 {
				return r.resultAfterFault(&DisposeError{Failures: failures})
			}
			return r.resultAfterFault(nil)
		}
		select {
		case <-changed:
		case <-ctx.Done():
			failures, _, _ = r.cleanupStatus()
			if len(failures) == 0 {
				return r.resultAfterFault(nil)
			}
			return r.resultAfterFault(&DisposeError{Failures: failures})
		}
	}
}

func (r *Runner) closeTimeout() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.faultErr != nil {
		return r.faultErr
	}
	var nodes []ID
	for id, v := range r.views {
		if !v.State.Terminal() {
			nodes = append(nodes, id)
		}
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i] < nodes[j] })
	return &CloseTimeoutError{Nodes: nodes}
}

// runnerHandle's lock protects physical lifetime, independently of Engine state.
// The loop alone authorizes new calls; actual returns alone release pins.
type runnerHandle struct {
	mu              sync.Mutex
	runner          *Runner
	node, root      ID
	token           uint64
	execution       Execution
	pins            int
	terminated      bool
	givenUp         bool
	stopActive      bool
	stopQueued      bool
	stopCall        *runnerStopCall
	disposing       bool
	disposeDone     bool
	disposeCode     string
	disposeRequired bool
}
type runnerStopCall struct{ once sync.Once }

func (r *Runner) dispatchStopCommand(cmd Command, sequence uint64) {
	a := r.attempts[cmd.Token]
	if a == nil || a.retired || a.stopCommandSequence == sequence {
		return
	}
	a.cancel()
	a.stopCommandSequence = sequence
	a.stopWaiting = true
	if a.handle != nil {
		r.dispatchWaitingStop(a)
	}
}

// Dispatch identity belongs to the authorized command, not the handle's
// historical Stop slot. Only an initial containment Stop can be adopted.
func (r *Runner) dispatchWaitingStop(a *runnerAttempt) {
	if !a.stopWaiting || a.handle == nil || a.stopDispatchedSequence == a.stopCommandSequence {
		return
	}
	a.stopWaiting = false
	a.stopDispatchedSequence = a.stopCommandSequence

	r.startOrQueueStop(a.handle)
}

func (r *Runner) startOrQueueStop(h *runnerHandle) {
	h.mu.Lock()
	if h.terminated || h.givenUp {
		h.mu.Unlock()
		return
	}
	if h.stopActive {
		h.stopQueued = true
		h.mu.Unlock()
		return
	}
	call := &runnerStopCall{}
	h.stopCall = call
	h.stopQueued = false
	h.stopActive = true
	h.pins++
	h.mu.Unlock()
	ctx, cancel := context.WithCancel(context.WithoutCancel(r.host))
	answer := func(code string) {
		call.once.Do(func() {
			r.enqueue(runnerMessage{kind: runnerStopResult, token: h.token, code: code, control: call})
		})
	}
	// §3.1.2: claim timeout before cancellation can produce ctx.Err.
	timer := r.clock.AfterFunc(r.controlTimeout, func() { answer(CodeStopTimeout); r.cancelControlTimeout(cancel) })
	go func() {
		code := ""
		func() {
			defer func() {
				if recover() != nil {
					code = CodeStopPanic
				}
			}()
			if h.execution.Stop(ctx) != nil {
				code = CodeStopFailed
			}
		}()
		answer(code)
		timer.Stop()
		cancel()
		h.mu.Lock()
		h.stopActive = false
		h.pins--
		h.mu.Unlock()
		h.maybeDispose()
		r.enqueue(runnerMessage{kind: runnerStopReturned, token: h.token})
		r.controlReturned()
	}()
}

func (h *runnerHandle) terminate() {
	h.mu.Lock()
	h.terminated = true
	h.stopQueued = false
	h.mu.Unlock()
	h.maybeDispose()
}

func (h *runnerHandle) giveUp() {
	h.mu.Lock()
	h.givenUp = true
	h.stopQueued = false
	h.mu.Unlock()
	h.maybeDispose()
}

func (h *runnerHandle) unpin() {
	h.mu.Lock()
	h.pins--
	h.mu.Unlock()
	h.maybeDispose()
}

func (h *runnerHandle) maybeDispose() {
	r := h.runner
	h.mu.Lock()
	if !h.terminated || !h.givenUp || h.pins != 0 || h.disposing || h.disposeDone {
		h.mu.Unlock()
		return
	}
	disposer, ok := h.execution.(Disposer)
	if !ok {
		h.disposeDone = true
		h.execution = nil
		h.mu.Unlock()
		r.compactHandle(h)
		h.runner.cleanupNotify()
		return
	}
	h.disposing = true
	h.mu.Unlock()
	ctx, cancel := context.WithCancel(context.WithoutCancel(r.host))
	var answered atomic.Bool
	answer := func(code string) {
		if answered.CompareAndSwap(false, true) {
			h.mu.Lock()
			h.disposeDone = true
			h.disposeCode = code
			// §4.5: the physical Dispose goroutine owns its local capability;
			// a logical timeout need not retain it in Runtime metadata.
			h.execution = nil
			h.mu.Unlock()
			r.compactHandle(h)
			r.cleanupNotify()
		}
	}
	// §§3.4/4.5: timeout is the logical result, cancellation is its effect.
	timer := r.clock.AfterFunc(r.controlTimeout, func() { answer(CodeDisposeTimeout); r.cancelControlTimeout(cancel) })
	go func() {
		code := ""
		func() {
			defer func() {
				if recover() != nil {
					code = CodeDisposePanic
				}
			}()
			if disposer.Dispose(ctx) != nil {
				code = CodeDisposeFailed
			}
		}()
		answer(code)
		timer.Stop()
		cancel()
		r.controlReturned()
	}()
}

func (r *Runner) cleanupNotify() {
	r.mu.Lock()
	close(r.cleanupChanged)
	r.cleanupChanged = make(chan struct{})
	r.mu.Unlock()
}

func (r *Runner) compactHandlesLocked() {
	kept := r.handles[:0]
	for _, h := range r.handles {
		h.mu.Lock()
		cleaned := h.terminated && h.givenUp && h.disposeDone && (!h.disposeRequired || h.disposeCode == "")
		h.mu.Unlock()
		if cleaned {
			continue
		}
		kept = append(kept, h)
	}
	for i := len(kept); i < len(r.handles); i++ {
		r.handles[i] = nil
	}
	r.handles = kept
}

// compactHandle removes one handle from the ledger when its cleanup fully
// succeeded; failed or pending disposal evidence is kept. Safe on any
// goroutine; no locks are held by the caller.
func (r *Runner) compactHandle(h *runnerHandle) {
	h.mu.Lock()
	cleaned := h.terminated && h.givenUp && h.disposeDone && (!h.disposeRequired || h.disposeCode == "")
	h.mu.Unlock()
	if !cleaned {
		return
	}
	r.mu.Lock()
	for i, hh := range r.handles {
		if hh == h {
			r.handles = append(r.handles[:i], r.handles[i+1:]...)
			clear(r.handles[len(r.handles):cap(r.handles)])
			break
		}
	}
	r.mu.Unlock()
}

func (r *Runner) cleanupStatus() ([]DisposeFailure, bool, <-chan struct{}) {
	r.mu.Lock()
	r.compactHandlesLocked()
	handles := append([]*runnerHandle(nil), r.handles...)
	changed := r.cleanupChanged
	// Snapshot `detached` under r.mu: it is written on the owner loop and
	// this runs on the Close caller's goroutine (PORT-C2, no data race).
	detached := make(map[ID]bool, len(r.detached))
	for id := range r.detached {
		detached[id] = true
	}
	r.mu.Unlock()
	var failures []DisposeFailure
	pending := false
	for _, h := range handles {
		h.mu.Lock()
		if detached[h.root] {
			h.mu.Unlock()
			continue
		}
		if h.disposeRequired {
			code := h.disposeCode
			if !h.disposeDone {
				code = CodeDisposePending
				pending = true
			}
			if code != "" {
				failures = append(failures, DisposeFailure{Node: h.node, Token: h.token, Code: code})
			}
		}
		h.mu.Unlock()
	}
	sort.Slice(failures, func(i, j int) bool {
		if failures[i].Node == failures[j].Node {
			return failures[i].Token < failures[j].Token
		}
		return failures[i].Node < failures[j].Node
	})
	return failures, pending, changed
}

// ---------------------------------------------------------------------------
// PORT-C2 Runner handoff predicates and detach (dormant lane): the owner-loop
// freeze/join checks and the detach that prunes one root from the Runner.
// ---------------------------------------------------------------------------

// handoffOwnPublicationLive reports whether a queued or in-flight durable
// publication belongs to the root's own transitions.
func (r *Runner) handoffOwnPublicationLive(root ID) bool {
	if r.commitHook == nil {
		return false
	}
	if r.commitBusy && r.currentPublication != nil && r.handoffPublicationTouches(r.currentPublication, root) {
		return true
	}
	for _, item := range r.publicationQueue {
		if r.handoffPublicationTouches(item, root) {
			return true
		}
	}
	return false
}

func (r *Runner) handoffPublicationTouches(item *runnerPublication, root ID) bool {
	t := item.transition
	if t.Event.Root == root {
		return true
	}
	for _, v := range t.Changed {
		if v.Root == root {
			return true
		}
	}
	for _, p := range t.Park {
		if p.Root == root {
			return true
		}
	}
	for _, s := range t.SettledRoots {
		if s.Root == root {
			return true
		}
	}
	return false
}

// handoffSnapshotPartial was removed (PORT-C2 decision 5): a queued
// publication of ANOTHER root never blocks or refuses a handoff, and a
// publication of the handed-off root itself is already awaited by
// handoffOwnPublicationLive — a global snapshot copy in it carries no
// uncommitted state of the handed-off root.

// handoffRefusal refuses (typed error, root thawed by the caller) while a
// pin is outstanding, a node is starting or cancelling, or any node of the
// root could still be admitted once capacity frees — admission during the
// handoff window would create exactly the live work the join waits for.
func (r *Runner) handoffRefusal(root ID) error {
	r.mu.Lock()
	handles := append([]*runnerHandle(nil), r.handles...)
	r.mu.Unlock()
	for _, h := range handles {
		if h.root != root {
			continue
		}
		h.mu.Lock()
		pins := h.pins
		h.mu.Unlock()
		if pins > 0 {
			return fmt.Errorf("%w: pin outstanding on %s", ErrHandoffBusy, h.node)
		}
	}
	if s, ok := r.engine.Snapshot(root); ok {
		views := append([]NodeView{s.Node}, s.Descendants...)
		for _, v := range views {
			if v.State == StateStarting || v.State == StateCancelling {
				return fmt.Errorf("%w: node %s is %s", ErrHandoffBusy, v.ID, v.State)
			}
		}
	}
	if r.engine.HasAdmittableWork(root) {
		return fmt.Errorf("%w: %s still has admittable work", ErrHandoffBusy, root)
	}
	return nil
}

// handoffJoined reports whether the root's attempts and handles are quiet:
// every attempt is retired (or returned for a parked leaf) and every handle
// is terminated at zero pins with no stop in flight.
func (r *Runner) handoffJoined(root ID) bool {
	for token := range r.attemptsByRoot[root] {
		if a := r.attempts[token]; a != nil && !a.retired && !(a.startReturned && a.physicalReport && r.engine.parkDriverDone(a.launch.ID)) {
			return false
		}
	}
	r.mu.Lock()
	handles := append([]*runnerHandle(nil), r.handles...)
	r.mu.Unlock()
	for _, h := range handles {
		if h.root != root {
			continue
		}
		h.mu.Lock()
		quiet := h.terminated && h.pins == 0 && !h.stopActive
		h.mu.Unlock()
		if !quiet {
			return false
		}
	}
	return true
}
