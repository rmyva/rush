package jobbatch

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/PHPCraftdream/rush/internal/session/jobbatch/park"
)

// Runner serializes engine inputs; physical executor calls never run on its loop.
type Runner struct {
	commitHook          func(context.Context, Transition) error
	commitTimeout       time.Duration
	answers             AnswerReader
	faulted             chan struct{}
	faultErr            error
	faultHandled        bool
	publicationQueue    []*runnerPublication
	commitInput         chan *runnerPublication
	commitResults       chan runnerCommitResult
	commitBusy          bool
	finalApplied        bool
	speculativeReleased map[ID]bool
	currentPublication  *runnerPublication
	engine              *Engine
	executor            Executor
	controlTimeout      time.Duration
	maxDepth, maxNodes  int
	clock               runnerClock
	containmentRequests chan *runnerRequest
	requests            chan *runnerRequest
	wake                chan struct{}
	inboxMu             sync.Mutex
	inbox               []runnerMessage
	exited              chan struct{}
	final               chan struct{}
	host                context.Context
	attempts            map[uint64]*runnerAttempt
	attemptsByRoot      map[ID]map[uint64]bool
	// resumeDeadlines maps a parked leaf to the ABSOLUTE item deadline of
	// its pending continuation wait (PARK lane, dormant): set when C is
	// applied, kept across a capacity-refused claim, deleted on settlement
	// or a non-capacity rejection. Loop-only.
	resumeDeadlines map[ID]time.Time
	// pausedTimeouts is the time left of a timeout that pauses while parked. Loop-only.
	pausedTimeouts     map[ID]time.Duration
	nodeDeadlineTimers map[ID]runnerTimer
	frozenSnapshots    map[ID]BatchView
	batches            map[ID]*Batch
	released           map[ID]bool
	closing            bool
	closeOnce          sync.Once
	requestHooks       *runnerRequestHooks
	// dispatchProbe is the instance-local synchronous dispatch-boundary
	// oracle (test-only; nil in production). It runs inside dispatchStart on
	// the owner loop before any executor handoff, so observations are
	// ordered with publication without channel sampling or global state.
	dispatchProbe func(Launch)

	// PORT-C2 Runner handoff (dormant, loop-only): at most one frozen root;
	// detached lists roots handed off and removed from the Runner. The
	// rootSequences map keeps every root's last committed sequence.
	handoff        *runnerHandoff
	detached       map[ID]bool
	rootSequences  map[ID]uint64
	closingPending bool // closing intent deferred behind an in-flight commit

	// PORT-C3: adoption state is PER ROOT. adoptEpochs keeps every imported
	// root's epoch floor (host-local callback fencing); adoptDispatchFloors
	// keeps its dispatch-id floor. nextDispatchID stays the Runner-wide
	// monotone numeric watermark above every saved id.
	adoptEpochs         map[ID]uint64
	adoptDispatchFloors map[ID]uint64
	// PORT-F (dormant): adopted roots whose dispatch was explicitly enabled
	// per root. Absent entry + adoptEpochs[root] != 0 means dispatch-closed.
	adoptOpen      map[ID]bool
	nextDispatchID uint64
	adoptParks     map[ID]park.SavedImage
	adoptAnnounced map[ID]bool
	adoptSeedFault func() error

	// Published state and lifetime cleanup survive the engine loop.
	mu             sync.Mutex
	views          map[ID]NodeView
	snapshots      map[ID]BatchView
	handles        []*runnerHandle
	cleanupChanged chan struct{}
	closed         bool
	feed           runnerFeed
}

// Batch retains its immutable settlement even after Release or Runner closure.
type Batch struct {
	runner  *Runner
	id      ID
	done    chan struct{}
	summary Summary // written before done closes, then immutable
}

// runnerClock is an instance-local injection seam, not part of RunnerConfig.
// Tests construct via newRunnerWithClock before any goroutine can use the clock.
type (
	runnerClock interface {
		AfterFunc(time.Duration, func()) runnerTimer
		Now() time.Time
	}
	runnerTimer     interface{ Stop() bool }
	runnerRealClock struct{}
)

func (runnerRealClock) AfterFunc(d time.Duration, f func()) runnerTimer { return time.AfterFunc(d, f) }
func (runnerRealClock) Now() time.Time                                  { return time.Now() }

func NewRunner(ctx context.Context, cfg RunnerConfig) (*Runner, error) {
	return newRunnerWithClock(ctx, cfg, runnerRealClock{})
}

// PORT-F (dormant): an imported (adopted) root's dispatch stays disabled
// until EnableAdoptedDispatch opens it per root; a root this Runner never
// imported is refused there.
var (
	ErrAdoptDispatchDisabled = errors.New("jobbatch: adopted root dispatch is disabled until enabled")
	ErrNotAdoptedRoot        = errors.New("jobbatch: root was not imported for adoption")
)

const runnerRequestEnableAdopted runnerRequestOp = 201

type runnerRequestHooks struct {
	beforeRequestSubmit     func()
	beforeEventsContext     func()
	beforeEventsFault       func()
	queued, accepted, reply func(*runnerRequest)
	// Instance-local scheduling seams; copied before goroutine publication.
	timeoutCancel         func(context.CancelFunc)
	controlReturned       func()
	donePublished         func(*Batch, Transition)
	beforeAppend          func(Transition)
	committed             func(*runnerRequest)
	commitReturned        func()
	beforeMessage         func(runnerMessage)
	afterMessage          func(runnerMessage)
	transitioned          func(Transition)
	closeBeforeFeedLock   func()
	beforeSettlementApply func()
	beforeStartedApply    func()
}

func (r *Runner) cancelControlTimeout(cancel context.CancelFunc) {
	if r.requestHooks != nil && r.requestHooks.timeoutCancel != nil {
		r.requestHooks.timeoutCancel(cancel)
	} else {
		cancel()
	}
}

func (r *Runner) controlReturned() {
	if r.requestHooks != nil && r.requestHooks.controlReturned != nil {
		r.requestHooks.controlReturned()
	}
}

func newRunnerWithClock(ctx context.Context, cfg RunnerConfig, clock runnerClock) (*Runner, error) {
	return newRunnerWithClockAndHooks(ctx, cfg, clock, nil)
}

func newRunnerWithClockAndHooks(ctx context.Context, cfg RunnerConfig, clock runnerClock, hooks *runnerRequestHooks) (*Runner, error) {
	if ctx == nil || cfg.Executor == nil || cfg.ControlTimeout <= 0 || cfg.RecordRetention <= 0 || clock == nil || (cfg.CommitHook != nil && cfg.CommitTimeout <= 0) {
		return nil, ErrInvalidSpec
	}
	// The Engine alone owns copying/validating Limits, including ByGroup.
	engine, err := NewEngine(cfg.Limits)
	if err != nil {
		return nil, err
	}
	// Copy the instance hooks before publication; callers cannot replace them live.
	if hooks != nil {
		copyHooks := *hooks
		hooks = &copyHooks
	}
	r := &Runner{
		commitHook: cfg.CommitHook, commitTimeout: cfg.CommitTimeout, faulted: make(chan struct{}),
		answers: cfg.Answers,
		engine:  engine, executor: cfg.Executor, controlTimeout: cfg.ControlTimeout, requestHooks: hooks,
		maxDepth: cfg.Limits.MaxDepth, maxNodes: cfg.Limits.MaxNodes, clock: clock,
		containmentRequests: make(chan *runnerRequest), requests: make(chan *runnerRequest), wake: make(chan struct{}, 1), exited: make(chan struct{}), final: make(chan struct{}), host: ctx,
		attempts: make(map[uint64]*runnerAttempt), attemptsByRoot: make(map[ID]map[uint64]bool), resumeDeadlines: make(map[ID]time.Time), pausedTimeouts: make(map[ID]time.Duration), nodeDeadlineTimers: make(map[ID]runnerTimer), frozenSnapshots: make(map[ID]BatchView), batches: make(map[ID]*Batch), released: make(map[ID]bool), detached: make(map[ID]bool), rootSequences: make(map[ID]uint64),
		adoptEpochs: make(map[ID]uint64), adoptDispatchFloors: make(map[ID]uint64), adoptOpen: make(map[ID]bool),
		adoptAnnounced: make(map[ID]bool),
		views:          make(map[ID]NodeView), snapshots: make(map[ID]BatchView), cleanupChanged: make(chan struct{}),
		feed: runnerFeed{known: make(map[ID]bool)},
	}
	if cfg.CommitHook != nil {
		r.commitInput = make(chan *runnerPublication)
		r.commitResults = make(chan runnerCommitResult, 1)
		r.speculativeReleased = make(map[ID]bool)
		go r.committer()
	}
	r.feed = runnerFeed{retention: cfg.RecordRetention, changed: make(chan struct{}), known: make(map[ID]bool)}
	go r.loop()
	return r, nil
}

func (b *Batch) ID() ID                { return b.id }
func (b *Batch) Done() <-chan struct{} { return b.done }
func (b *Batch) Wait(ctx context.Context) (Summary, error) {
	select {
	case <-b.done:
		return b.summary, nil
	default:
	}
	select {
	case <-b.done:
		return b.summary, nil
	case <-b.runner.faulted:
		select {
		case <-b.done:
			return b.summary, nil
		default:
			return Summary{}, b.runner.FaultErr()
		}
	case <-ctx.Done():
		select {
		case <-b.done:
			return b.summary, nil
		default:
			return Summary{}, b.runner.resultAfterFault(ctx.Err())
		}
	}
}

// enqueue never waits for the loop (including synchronous Start callbacks).
func (r *Runner) enqueue(m runnerMessage) {
	select {
	case <-r.exited:
		return
	default:
	}
	r.inboxMu.Lock()
	select {
	case <-r.exited:
		r.inboxMu.Unlock()
		return
	default:
	}
	r.inbox = append(r.inbox, m)
	r.inboxMu.Unlock()
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

func (r *Runner) loop() {
	hostDone := r.host.Done()
	for {
		var cleanup <-chan struct{}
		if r.FaultErr() != nil {
			if !r.faultHandled {
				r.faultHandled = true
				r.failCommit("error")
			}
			drained, changed := r.faultDrained()
			cleanup = changed
			if drained {
				close(r.exited)
				r.cleanupNotify()
				return
			}
		}
		var send chan *runnerPublication
		var next *runnerPublication
		if r.FaultErr() == nil && r.commitHook != nil && !r.commitBusy && len(r.publicationQueue) > 0 {
			send = r.commitInput
			next = r.publicationQueue[0]
		}
		requests := r.requests
		if r.commitHook != nil && len(r.publicationQueue) >= runnerPublicationLimit {
			requests = nil
		}
		select {
		case <-cleanup:
		case <-hostDone:
			hostDone = nil
			if hf := r.handoff; hf != nil && hf.commit == nil {
				r.closingPending = true // resolve the in-flight commit first
			} else if !r.closing {
				r.closing = true
				r.apply(Event{Type: EventHostClosing})
			}
		case send <- next:
			r.commitBusy = true
		case result := <-r.commitResults:
			r.commitBusy = false
			if result.err != "" {
				if !r.faultHandled {
					r.faultHandled = true
					r.failCommit(result.err)
				}
				continue
			}
			r.publicationQueue = r.publicationQueue[1:]
			r.publish(result.item)
			r.handoffAdvanceRevision(result.item)
			r.stepHandoff()
		case q := <-r.containmentRequests:
			r.acceptRequest(q)
		case q := <-requests:
			r.acceptRequest(q)
		case <-r.wake:
			r.inboxMu.Lock()
			messages := r.inbox
			r.inbox = nil
			r.inboxMu.Unlock()
			for _, m := range messages {
				if r.requestHooks != nil && r.requestHooks.beforeMessage != nil {
					r.requestHooks.beforeMessage(m)
				}
				r.handleMessage(m)
				if r.requestHooks != nil && r.requestHooks.afterMessage != nil {
					r.requestHooks.afterMessage(m)
				}
				r.stepHandoff()

				if r.isClosed() {
					break
				}
			}
		}
		if r.isClosed() && len(r.publicationQueue) == 0 {
			// §3.4 preserves frozen views, not attempts or Launch payloads.
			clear(r.attempts)
			clear(r.attemptsByRoot)
			clear(r.frozenSnapshots)
			clear(r.batches)
			clear(r.feed.known)
			// Final snapshots are frozen in the Runtime maps; the Engine's own
			// TaskSpec payloads are dropped here, after the last apply.
			r.engine.dropTaskPayloads()
			// No further engine access after this point. Lifetime locks remain live.
			close(r.exited)
			r.inboxMu.Lock()
			r.inbox = nil
			r.inboxMu.Unlock()
			r.mu.Lock()
			handles := append([]*runnerHandle(nil), r.handles...)
			r.mu.Unlock()
			for _, h := range handles {
				h.giveUp()
			}
			close(r.final)
			return
		}
	}
}

func (r *Runner) isClosed() bool { r.mu.Lock(); defer r.mu.Unlock(); return r.closed }

// adoptDispatchClosed reports whether root is an imported root whose
// dispatch has not been explicitly enabled yet. Non-imported roots and
// enabled adopted roots are never closed.
func (r *Runner) adoptDispatchClosed(root ID) bool {
	return r.adoptEpochs[root] != 0 && !r.adoptOpen[root]
}

// eventRoot resolves the root identity of one event. Loop-only read.
func (r *Runner) eventRoot(e Event) ID {
	if e.Type == EventSubmit || e.Type == EventRelease {
		return e.Root
	}
	node := e.Node
	if e.Type == EventAdd {
		node = e.Parent
	}
	if node == "" {
		return ""
	}
	if n := r.engine.nodes[node]; n != nil {
		return n.view.Root
	}
	root, _, _ := strings.Cut(string(node), ".")
	return ID(root)
}

// EnableAdoptedDispatch explicitly enables dispatch for ONE imported root
// after its claim gate said open. Idempotent; writes nothing, dispatches
// nothing and appends no feed record. A root this Runner did not import is
// refused with ErrNotAdoptedRoot. Dormant (PORT-F): only the local drive
// calls it.
func (r *Runner) EnableAdoptedDispatch(ctx context.Context, root ID) error {
	if root == "" {
		return fmt.Errorf("%w: empty root", ErrNotAdoptedRoot)
	}
	if err := r.FaultErr(); err != nil {
		return err
	}
	if r.isClosed() {
		return r.resultAfterFault(ErrClosed)
	}
	return r.request(ctx, &runnerRequest{op: runnerRequestEnableAdopted, node: root}).err
}

func (r *Runner) enableAdoptedOnLoop(root ID) error {
	if err := r.FaultErr(); err != nil {
		return err
	}
	if r.closing || r.finalApplied {
		return ErrClosing
	}
	if r.detached[root] || r.released[root] {
		return fmt.Errorf("%w: %s", ErrReleased, root)
	}
	if r.adoptEpochs[root] == 0 {
		return fmt.Errorf("%w: %s", ErrNotAdoptedRoot, root)
	}
	r.adoptOpen[root] = true
	return nil
}

// apply publishes records before settlement channels or committed replies.
func (r *Runner) apply(e Event) (Transition, error) {
	r.mu.Lock()
	if r.faultErr != nil {
		err := r.faultErr
		r.mu.Unlock()
		return Transition{}, err
	}
	if r.finalApplied {
		r.mu.Unlock()
		return Transition{}, ErrClosed
	}
	// Only dispatch-opening events open a closed adopted root. Internal
	// lifecycle events (started/settled records for leaves an engine sweep
	// already launched) must still apply or the root could never settle.
	if e.Type == EventSubmit || e.Type == EventRelease || e.Type == EventAdd || isParkEvent(e.Type) {
		if root := r.eventRoot(e); root != "" && r.adoptDispatchClosed(root) {
			r.mu.Unlock()
			return Transition{}, fmt.Errorf("%w: %s", ErrAdoptDispatchDisabled, root)
		}
	}
	// Skipping ordinary no-live-park undo reverts to pre-D2 (only Add carried undo), safe because failed commits irrecoverably fault the Runner;
	// Add, park inputs, pending resume, and listed live-park lifecycle events stay checkpointed.
	var undo *engineCheckpoint
	if r.commitHook != nil && r.parkCheckpointEvent(e) {
		undo = r.engine.checkpoint()
	}
	t, err := r.engine.Apply(e)
	r.mu.Unlock()
	if err != nil {
		return Transition{}, err
	}
	if t.Sequence == 0 && isParkEvent(e.Type) {
		// Idempotent park replay (L10/f2): the Engine applied nothing — no
		// durable commit, feed publication, view refresh, settlement side
		// effect or deadline bookkeeping may run for a zero Transition.
		return t, nil
	}
	// PARK item-deadline bookkeeping (dormant): the continuation wait keeps
	// the FIRST Start's absolute deadline; a capacity-refused claim keeps it
	// (and re-arms a node-keyed timer for the blocked re-admission wait);
	// settlement or a non-capacity rejection ends it. Nothing here mutates
	// Engine or published state; every map below is loop-only.
	switch e.Type {
	case EventParkPublished:
		r.pauseTimeout(e.Node, e.Token)
	case EventAnswerAccepted:
		r.resumeAfterAnswer(e.Node)
	case EventAnswerConsumed:
		if a := r.attempts[e.Token]; a != nil && !a.resumeDeadline.IsZero() {
			r.resumeDeadlines[e.Node] = a.resumeDeadline
		}
	case EventStartRejected:
		kept := false
		if e.Reason == RejectCapacity {
			if n := r.engine.nodes[e.Node]; n != nil && n.parkResume {
				if a := r.attempts[e.Token]; a != nil && !a.resumeDeadline.IsZero() {
					// Rejected admission ran nothing, but the post-answer deadline
					// continues to bound the wait for capacity, including paused items.
					r.resumeDeadlines[e.Node] = a.resumeDeadline
					r.armNodeDeadline(e.Node)
					kept = true
				}
			}
		}
		if !kept {
			delete(r.resumeDeadlines, e.Node)
			delete(r.pausedTimeouts, e.Node)
			r.stopNodeDeadline(e.Node)
		}
	case EventSettled:
		delete(r.resumeDeadlines, e.Node)
		delete(r.pausedTimeouts, e.Node)
		r.stopNodeDeadline(e.Node)
	}
	// Imported announcements are historical: omit them from the transition
	// handed to both the durable hook and feed, not merely at feed capture.
	if len(t.Notices) > 0 && len(r.adoptAnnounced) > 0 {
		kept := t.Notices[:0]
		for _, notice := range t.Notices {
			if r.adoptAnnounced[notice.Node] {
				continue
			}
			r.adoptAnnounced[notice.Node] = true
			kept = append(kept, notice)
		}
		t.Notices = kept
	}
	if r.commitHook != nil {
		return r.applyDurable(t, undo)
	}

	r.mu.Lock()
	for _, v := range t.Changed {
		r.views[v.ID] = v
	}
	r.mu.Unlock()
	r.appendTransition(t)
	if e.Type == EventRelease {
		r.mu.Lock()
		r.released[e.Root] = true
		// §4.5: only a root tombstone and cleanup metadata survive Release.
		r.pruneRootAttempts(e.Root)
		for id, v := range r.views {
			if v.Root == e.Root {
				delete(r.views, id)
				delete(r.snapshots, id)
				delete(r.feed.known, id)
			}
		}
		delete(r.batches, e.Root)
		handles := append([]*runnerHandle(nil), r.handles...)
		r.mu.Unlock()
		for _, h := range handles {
			if h.root == e.Root {
				h.giveUp()
			}
		}
	}
	// Retire timers and controls on accepted rejection/termination, not callbacks.
	if e.Type == EventStartRejected || e.Type == EventSettled {
		if a := r.attempts[e.Token]; a != nil {
			if a.timer != nil {
				a.timer.Stop()
			}
			a.cancel()
			a.retired = true
			a.launch.Task.Payload = nil
			a.timer = nil
			if e.Type == EventStartRejected {
				delete(r.attempts, e.Token)
			}
			if a.handle != nil {
				a.handle.terminate()
			}
		}
	}
	if t.Final {
		r.mu.Lock()
		for id, v := range r.views {
			if v.Kind == KindBatch && !r.released[v.Root] {
				if s, ok := r.engine.Snapshot(id); ok {
					r.snapshots[id] = runnerCopySnapshot(s)
				}
			}
		}
		r.mu.Unlock()
	}
	for _, s := range t.SettledRoots {
		if b := r.batches[s.Root]; b != nil {
			b.summary = s
			close(b.done)
			if r.requestHooks != nil && r.requestHooks.donePublished != nil {
				r.requestHooks.donePublished(b, t)
			}
		}
	}
	for _, cmd := range t.Commands {
		switch cmd.Type {
		case CommandStartLeaf:
			r.dispatchStart(cmd.Launch)
		case CommandStopLeaf:
			if r.commitHook == nil {
				r.dispatchStopCommand(cmd, t.Sequence)
			}
		}
	}
	if t.Final {
		r.mu.Lock()
		r.closed = true
		r.mu.Unlock()
	}
	return t, nil
}

// parkCheckpointEvent reports the exact checkpoint boundary for a durable
// commit: Add and every park input always checkpoint; a pending resume makes
// every event checkpoint; the listed park-capable lifecycle events checkpoint
// iff liveParkStates is nonzero. Without either condition, ordinary events need
// no undo because commit failure irrecoverably faults the Runner (Add retains
// its pre-D2 rollback contract).
func (r *Runner) parkCheckpointEvent(e Event) bool {
	if e.Type == EventAdd || isParkEvent(e.Type) {
		return true
	}
	if r.engine.parkResumePending() {
		return true
	}
	switch e.Type {
	case EventSettled, EventStartRejected, EventStopRequested, EventDeadlineExpired,
		EventCapacityAvailable, EventRelease, EventHostClosing:
		return r.engine.liveParkStates > 0
	default:
		return false
	}
}

// armNodeDeadline re-arms the absolute item deadline for a parked leaf whose
// continuation claim was capacity-refused and whose re-admission is blocked
// by a competitor holding the slot: the retired continuation attempt's timer
// died with it, so a node-keyed deadline message keeps the FIRST Start's
// deadline absolute. Loop-only.
func (r *Runner) armNodeDeadline(node ID) {
	r.stopNodeDeadline(node)
	remaining := r.resumeDeadlines[node].Sub(r.clock.Now())
	if remaining < 0 {
		remaining = 0
	}
	r.nodeDeadlineTimers[node] = r.clock.AfterFunc(remaining, func() {
		r.enqueue(runnerMessage{kind: runnerDeadline, node: node})
	})
}

// parkEvent is the PARK lane's private same-owner dispatcher (joint plan
// #263 row E, resume design §4). SELECTION: a private (test-only) method
// over a RunnerConfig gate or public method — it crosses the exact
// production intake (r.request → owner loop → r.apply → single Engine →
// ordered commit publication), so ordering, fault fencing and commit
// publication are exercised identically to legacy events. This method is
// unexported; DeliverParkEvent below is its single exported delegate and
// grows no public API surface. The default remains dormant: zero production
// call sites.
func (r *Runner) parkEvent(ctx context.Context, ev Event) error {
	if !isParkEvent(ev.Type) {
		// Refused before the owner loop, the sequence or any engine state is
		// touched.
		return fmt.Errorf("%w: %s", ErrUnsupported, ev.Type)
	}
	return r.request(ctx, &runnerRequest{event: ev}).err
}

// DeliverParkEvent delivers exactly one PARK event (P, A1, Y, C and X only)
// through the same owner-loop intake, validation, ordering and fault fencing
// as parkEvent. Non-park events are rejected before the owner loop with
// ErrUnsupported. It grants no authority: the caller must prove the question,
// the route, and the answer before delivery.
func (r *Runner) DeliverParkEvent(ctx context.Context, ev Event) error {
	return r.parkEvent(ctx, ev)
}

// parkBarrier verifies, ON THE OWNER LOOP (handleRequest), the physical
// half of Y (finding 3): the question's attempt must have NO live driver
// and NO live pins before the engine may acknowledge quiescence. The
// attempt's Start must have returned and the execution must have reported
// physical completion with the handle terminated at zero pins (the
// containment stop returned and released its pin). Every acceptance
// additionally requires the owner-loop Start driver-return JOIN —
// a.startReturned AND a.physicalReturn — so a report/terminated/pins state
// can never satisfy Y without the suspended attempt's Start having
// actually returned. A nil attempt does NOT prove quiescence: the only
// deletions of an attempt entry (EventStartRejected retirement and the
// post-close clear) never certify that the driver behind a live park
// question physically returned, and Engine.validateParkEvent validates
// bookkeeping only. With no attempt entry there is no start-returned /
// physical-return / report evidence — the quiescence proof is derived from
// real pin/termination/report state, never a hand-authored flag — so the
// fence refuses rather than accepts.
func (r *Runner) parkBarrier(ev Event) error {
	if ev.Type != EventParkAcknowledged || r.engine == nil {
		return nil
	}
	// Validate before the physical fence: malformed, stale or replayed Y
	// cannot borrow a real completion to release capacity or settle a
	// disposition. An exact replay (nil leaf, nil error) short-circuits in
	// apply anyway and needs no physical fence.
	n, err := r.engine.validateParkEvent(ev)
	if err != nil {
		return err
	}
	if n == nil || n.park == nil {
		return nil
	}
	a := r.attempts[ev.Token]
	if a == nil {
		return fmt.Errorf("%w: %s: park Y barrier: no tracked attempt for token %d", ErrInvalidEvent, ev.Type, ev.Token)
	}
	// Owner-loop Start driver-return JOIN: the suspended attempt's Start
	// must have actually returned before any acceptance (nonnil-handle or
	// nil-handle). Derived from real dispatch evidence, never a test flag.
	if !a.startReturned || !a.physicalReturn {
		return fmt.Errorf("%w: %s: park Y barrier: start not returned (returned=%v physical=%v)", ErrInvalidEvent, ev.Type, a.startReturned, a.physicalReturn)
	}
	h := a.handle
	if h == nil {
		if a.physicalReturn && a.physicalReport {
			return nil // Start returned and the execution reported physical completion.
		}
		return fmt.Errorf("%w: %s: park Y barrier: driver not returned", ErrInvalidEvent, ev.Type)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if a.physicalReport && h.terminated && h.pins == 0 {
		return nil
	}
	return fmt.Errorf("%w: %s: park Y barrier: report=%v pins=%d terminated=%v", ErrInvalidEvent, ev.Type, a.physicalReport, h.pins, h.terminated)
}

const (
	runnerQueued uint32 = iota
	runnerAccepted
	runnerAbandoned
)

type runnerRequest struct {
	validationErr error
	state         atomic.Uint32
	op            runnerRequestOp
	event         Event
	node          ID
	adopt         *AdoptedRoot
	// PORT-C2 handoff (dormant): the reply travels on handoffDone, never on
	// reply, so the acceptRequest publication fence cannot answer early.
	handoffRoot   ID
	handoffCommit func(revision uint64) error
	handoffDone   chan error
	probe         func()
	reply         chan runnerAnswer
}
type runnerRequestOp uint8

const (
	runnerRequestEvent runnerRequestOp = iota
	runnerRequestView
	runnerRequestSnapshot
	runnerRequestOutput
	runnerRequestInject
	runnerRequestAdopt
	runnerRequestHandoff
	runnerRequestProbe // test-only: run probe on the owner loop
	runnerRequestClose
)

type runnerAnswer struct {
	batch    *Batch
	ids      []ID
	view     NodeView
	snapshot BatchView
	handle   *runnerHandle
	err      error
}

func (r *Runner) request(ctx context.Context, q *runnerRequest) runnerAnswer {
	if err := r.FaultErr(); err != nil {
		return runnerAnswer{err: err}
	}
	if r.requestHooks != nil && r.requestHooks.beforeRequestSubmit != nil {
		r.requestHooks.beforeRequestSubmit()
	}
	q.reply = make(chan runnerAnswer, 1)
	if r.isClosed() {
		return r.afterClosed(q)
	}
	if err := ctx.Err(); err != nil {
		return runnerAnswer{err: r.resultAfterFault(err)}
	}
	requests := r.requests
	if r.commitHook != nil && q.event.Type == EventStopRequested {
		requests = r.containmentRequests
	}
	select {
	case requests <- q:
	case <-ctx.Done():
		q.state.CompareAndSwap(runnerQueued, runnerAbandoned)
		return runnerAnswer{err: r.resultAfterFault(ctx.Err())}
	case <-r.faulted:
		return runnerAnswer{err: r.FaultErr()}
	case <-r.exited:
		return r.afterClosed(q)
	}
	select {
	case <-r.faulted:
		select {
		case answer := <-q.reply:
			return answer
		default:
			return runnerAnswer{err: r.FaultErr()}
		}
	case a := <-q.reply:
		return a
	case <-ctx.Done():
		if q.state.CompareAndSwap(runnerQueued, runnerAbandoned) {
			return runnerAnswer{err: r.resultAfterFault(ctx.Err())}
		}
		return <-q.reply
	case <-r.exited:
		if q.state.CompareAndSwap(runnerQueued, runnerAbandoned) {
			return r.afterClosed(q)
		}
		return <-q.reply
	}
}

func (r *Runner) afterClosed(q *runnerRequest) (answer runnerAnswer) {
	defer func() {
		if err := r.resultAfterFault(answer.err); err != nil {
			answer = runnerAnswer{err: err}
		}
	}()
	r.mu.Lock()
	defer r.mu.Unlock()
	if q.op != runnerRequestView && q.op != runnerRequestSnapshot {
		return runnerAnswer{err: ErrClosed}
	}
	if r.releasedNode(q.node) {
		return runnerAnswer{err: ErrReleased}
	}
	v, ok := r.views[q.node]
	if !ok {
		return runnerAnswer{err: ErrUnknownNode}
	}
	if r.released[v.Root] {
		return runnerAnswer{err: ErrReleased}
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

// runnerRequestAdoptReady is the read-only PORT-E adopt-precondition probe
// (explicit value: it must not disturb the runnerRequestOp iota constants).
const runnerRequestAdoptReady runnerRequestOp = 200

func (r *Runner) adoptReadyOnLoop() error {
	if err := r.FaultErr(); err != nil {
		return err
	}
	if r.closing || r.finalApplied {
		return ErrClosing
	}
	if len(r.engine.roots) > 0 || len(r.engine.nodes) > 0 || len(r.batches) > 0 {
		return ErrAdoptNonEmpty
	}
	return nil
}

// AdoptReady reports the read-only ImportAdopted preconditions: a live,
// EMPTY Runner (no roots, nodes or handles). It writes and dispatches nothing.
func (r *Runner) AdoptReady(ctx context.Context) error {
	return r.request(ctx, &runnerRequest{op: runnerRequestAdoptReady}).err
}

// readAnswer reads a finished exporter's value. Loop-only.
func (r *Runner) readAnswer(node ID) *sealedAnswer {
	if r.answers == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.host), r.controlTimeout)
	defer cancel()
	value, found, err := r.answers(ctx, node)
	return &sealedAnswer{value: value, found: found, err: err}
}
