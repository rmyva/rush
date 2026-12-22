package jobbatch

import (
	"fmt"
	"reflect"
	"strings"

	"github.com/PHPCraftdream/rush/internal/session/jobbatch/logic"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch/park"
)

// Engine is a deterministic, single-owner batch state machine.
type Engine struct {
	limits          Limits
	nodes           map[ID]*treeNode
	roots           []*treeNode
	live            []*treeNode
	known           map[ID]bool
	released        map[ID]bool
	sequence, token uint64
	cursor          int
	closing, final  bool
	active          int
	// liveParkStates counts nonterminal nodes with park attempts or pending
	// resume flags. Terminal park receipts remain stored but are not live.
	liveParkStates int
	// pendingResumeCount exactly counts nodes accepted by parkResumePendingNode.
	pendingResumeCount int
	groups             map[string]int
	generation         map[string]uint64
	blocked            map[string]uint64

	walkInstrument         func(source string, roots int) // Observes each root-forest walk size per Apply; nil in production, tests only.
	checkpointProbe        func()                         // Observes Engine.checkpoint calls; nil in production, tests only.
	decisions              *decisionInstrument            // Test-only evaluator budget override + observe hook; nil in production.
	logicLive              []*treeNode                    // Live roots carrying logic, insertion order.
	pending                []*queueEntry                  // Persistent pending-decision queue, (root rank, pre-order) sorted; lifecycle + stable order only.
	ready                  []*queueEntry                  // Due subset of pending, same order; Apply evaluates exactly these.
	pendingDue             int                            // Queue entries currently due for one evaluation (= len(ready)).
	defBytesPending        int                            // Staged definition-byte charge of the event being validated; committed only on success.
	draining               bool                           // True while drain owns the consumed ready batch (removals are flag-only).
	holeReady, holePending int                            // Lowest slot nilled by this drain pass per queue; -1 = none.
}

func NewEngine(l Limits) (*Engine, error) {
	if l.MaxConcurrent <= 0 || l.MaxDepth <= 0 || l.MaxNodes <= 0 {
		return nil, fmt.Errorf("%w: positive limits required", ErrInvalidSpec)
	}
	groups := make(map[string]int, len(l.ByGroup))
	for g, cap := range l.ByGroup {
		if cap <= 0 {
			return nil, fmt.Errorf("%w: positive group limits required", ErrInvalidSpec)
		}
		groups[g] = cap
	}
	l.ByGroup = groups
	return &Engine{limits: l, nodes: map[ID]*treeNode{}, known: map[ID]bool{}, released: map[ID]bool{}, groups: map[string]int{}, generation: map[string]uint64{}, blocked: map[string]uint64{}}, nil
}

type coreTransition struct {
	Transition
	changed []*treeNode
	facts   []*treeNode // Nodes that reached a terminal state this event, in settlement order.
	seen    map[ID]bool
	created map[ID]bool
	settled map[ID]bool
}

func (t *coreTransition) change(n *treeNode) {
	if !t.seen[n.view.ID] {
		t.seen[n.view.ID] = true
		t.changed = append(t.changed, n)
	}
}

func (e *Engine) Apply(ev Event) (Transition, error) {
	if e.final {
		return Transition{}, fmt.Errorf("%w", ErrClosed)
	}
	staged, n, err := e.validate(ev)
	if err != nil {
		return Transition{}, err
	}
	if n == nil && staged == nil && isParkEvent(ev.Type) {
		return Transition{}, nil // Idempotent park replay: zero Transition, no sequence, no settle/admit.
	}
	e.sequence++
	t := &coreTransition{Transition: Transition{Sequence: e.sequence, Event: ev}, seen: map[ID]bool{}, created: map[ID]bool{}, settled: map[ID]bool{}}
	switch ev.Type {
	case EventSubmit:
		e.roots, e.live = append(e.roots, staged[0]), append(e.live, staged[0])
		e.known[ev.Root], staged[0].rootRank = true, len(e.roots)
		e.install(staged[0], t)
		e.trackLogicRoot(staged[0])
	case EventAdd:
		recordAddRoots(t, staged)
		for _, child := range staged {
			n.children = append(n.children, child)
			e.install(child, t)
			if n.view.Cause != CauseNone {
				e.cancel(child, n.view.Cause, false, t)
			}
		}
		e.publishLogic(n)
	case EventStopRequested:
		e.cancel(n, CauseStop, true, t)
	case EventDeadlineExpired:
		e.cancel(n, CauseTimeout, false, t)
	case EventHostClosing:
		e.closing = true
		for _, root := range e.roots {
			e.cancel(root, CauseHostClosing, false, t)
		}
	case EventStarted:
		n.accepted = true
		if n.view.Cause == CauseNone {
			n.view.State = StateRunning
		}
		t.change(n)
	case EventStartRejected:
		e.releaseUnit(n)
		if ev.Reason == RejectCapacity && n.park != nil && n.park.Phase == park.PhaseResumed {
			e.parkStartRejected(n, t)
		} else {
			e.parkMirrorRelease(n, t)
		}
		n.view.Control = ControlNone
		n.view.ControlPending = false
		n.view.ControlError = ""
		if ev.Reason != RejectCapacity {
			if ev.Code == CodeEffectUnknown {
				n.view.Outcome = Outcome{State: StateInterrupted, Code: ev.Code}
			} else {
				n.view.Outcome = Outcome{State: StateFailed, Code: ev.Code}
			}
		}
		if n.view.Cause != CauseNone {
			e.terminal(n, causeState(n.view.Cause), t)
		} else if ev.Reason == RejectCapacity {
			n.view.State = StatePending
			if e.generation[n.task.Group] == n.authorized {
				e.blocked[n.task.Group] = n.authorized
			}
			t.change(n)
		} else if ev.Code == CodeEffectUnknown {
			e.terminal(n, StateInterrupted, t)
		} else {
			e.terminal(n, StateFailed, t)
		}
	case EventSettled:
		e.parkReleaseIfHeld(n) // PARK unit release is guarded; see engine_park.go.
		e.parkSettleLeaf(n, t) // K disposition + charge mirror before terminal.
		e.generation[n.task.Group]++
		t.Event.Result = n.publish(ev.Result) // The committed event carries published values.
		n.view.Outcome = Outcome{State: t.Event.Result.State, Code: t.Event.Result.Code, Summary: t.Event.Result.Summary}
		e.terminal(n, settledState(n, t.Event.Result), t)
	case EventControlReported:
		n.view.ControlPending = false
		n.view.ControlError = ev.Code
		n.view.Control = ControlAcked
		if ev.Code != "" {
			n.view.Control = ControlFailed
		}
		t.change(n)
	case EventCapacityAvailable:
		e.generation[ev.Group]++
	case EventRelease:
		n.released = true
		e.remove(n)
		e.released[ev.Root] = true
	case EventParkPublished, EventParkAcknowledged, EventAnswerAccepted, EventAnswerConsumed, EventQuestionExpired:
		e.applyPark(n, ev, t)
	}
	if e.walkInstrument != nil {
		e.walkInstrument("settle", len(e.live))
	}
	e.settleDecideAdmit(t)
	e.selectNotices(t)
	for _, changed := range t.changed {
		if t.created[changed.view.ID] || !t.settled[changed.view.ID] {
			t.Changed = append(t.Changed, changed.view)
		}
	}
	var settledViews func(*treeNode)
	settledViews = func(n *treeNode) {
		for _, c := range n.children {
			settledViews(c)
		}
		if t.settled[n.view.ID] && !t.created[n.view.ID] {
			t.Changed = append(t.Changed, n.view)
		}
	}
	if e.walkInstrument != nil {
		e.walkInstrument("settledViews", len(e.live))
	}
	for _, root := range e.live {
		settledViews(root)
	}
	e.retireSettledRoots()
	if e.closing {
		t.Final = true
		for _, root := range e.roots {
			if !root.view.State.Terminal() {
				t.Final = false
				break
			}
		}
		e.final = t.Final
	}
	return t.Transition, nil
}

func (e *Engine) retireSettledRoots() {
	if len(e.live) == 0 {
		return
	}
	live := e.live[:0]
	kept := 0
	for i, root := range e.live {
		if root.view.State.Terminal() {
			continue
		}
		live = append(live, root)
		if i < e.cursor {
			kept++
		}
	}
	e.live = live
	e.cursor = kept
	logicLive := e.logicLive[:0]
	for _, root := range e.logicLive {
		if root.view.State.Terminal() {
			root.logicQueued = false
			continue
		}
		logicLive = append(logicLive, root)
	}
	for j := len(logicLive); j < len(e.logicLive); j++ {
		e.logicLive[j] = nil
	}
	e.logicLive = logicLive
}

func (e *Engine) dropTaskPayloads() {
	for _, n := range e.nodes {
		if n.task != nil {
			n.task.Payload = nil
		}
	}
}

func (e *Engine) validate(ev Event) ([]*treeNode, *treeNode, error) {
	invalid := func() ([]*treeNode, *treeNode, error) {
		return nil, nil, fmt.Errorf("%w: %s", ErrInvalidEvent, ev.Type)
	}
	e.defBytesPending = 0 // staged byte charges never survive a rejected event
	rest := ev
	rest.Type = ""
	if ev.Seq != 0 && !isParkEvent(ev.Type) { // Seq is park-lane only; park types zero it in validateParkEvent.
		return invalid()
	}
	rest.Seq = 0
	switch ev.Type {
	case EventSubmit:
		rest.Root = ""
		rest.Spec = Spec{}
		rest.Ref = ""
		rest.Stamp = nil // detached carrier, consumed by the commit hook; never engine state
	case EventAdd:
		rest.Parent = ""
		rest.Items = nil
		rest.Ref = ""
	case EventStopRequested:
		rest.Node = ""
	case EventStarted, EventDeadlineExpired:
		rest.Node = ""
		rest.Token = 0
	case EventStartRejected:
		rest.Node = ""
		rest.Token = 0
		rest.Reason = ""
		rest.Code = ""
	case EventSettled:
		rest.Node = ""
		rest.Token = 0
		rest.Result = Result{}
	case EventControlReported:
		rest.Node = ""
		rest.Token = 0
		rest.Op = ""
		rest.Code = ""
	case EventCapacityAvailable:
		rest.Group = ""
	case EventParkPublished, EventParkAcknowledged, EventAnswerAccepted, EventAnswerConsumed, EventQuestionExpired:
		n, err := e.validateParkEvent(ev)
		return nil, n, err
	case EventHostClosing:
	case EventRelease:
		rest.Root = ""
	default:
		return invalid()
	}
	if !reflect.DeepEqual(rest, Event{}) || !ValidRef(ev.Ref) {
		return invalid()
	}
	if ev.Type == EventHostClosing {
		if e.closing {
			return invalid()
		}
		return nil, nil, nil
	}
	if ev.Type == EventCapacityAvailable {
		return nil, nil, nil
	}
	if ev.Type == EventSubmit {
		if e.closing {
			return nil, nil, fmt.Errorf("%w", ErrClosing)
		}
		if ev.Root == "" || strings.Contains(string(ev.Root), ".") {
			return nil, nil, fmt.Errorf("%w: root ID", ErrInvalidSpec)
		}
		if e.known[ev.Root] {
			return nil, nil, fmt.Errorf("%w", ErrDuplicateRoot)
		}
		if ev.Spec.Batch == nil || ev.Spec.Task != nil {
			return nil, nil, fmt.Errorf("%w: root must be batch", ErrInvalidSpec)
		}
		if ev.Stamp == nil { // Only a durable submit can receive an answer.
			if err := RequireNoExportedAnswer(ev.Spec, ""); err != nil {
				return nil, nil, err
			}
		}
		count := 0
		root, err := e.build(ev.Spec, ev.Root, nil, 0, 1, &count)
		if err != nil {
			return nil, nil, err
		}
		return []*treeNode{root}, nil, nil
	}
	id := ev.Node
	if ev.Type == EventAdd {
		id = ev.Parent
	}
	if ev.Type == EventRelease {
		id = ev.Root
	}
	n := e.nodes[id]
	if n == nil {
		root, _, _ := strings.Cut(string(id), ".")
		if e.released[ID(root)] {
			return nil, nil, fmt.Errorf("%w", ErrReleased)
		}
		return nil, nil, fmt.Errorf("%w", ErrUnknownNode)
	}
	if ev.Type == EventAdd {
		if e.closing {
			return nil, nil, fmt.Errorf("%w", ErrClosing)
		}
		if n.task != nil {
			return nil, nil, fmt.Errorf("%w", ErrUnsupported)
		}
		if n.view.State.Terminal() {
			return nil, nil, fmt.Errorf("%w", ErrTerminal)
		}
		count := e.nodeCount(e.nodes[n.view.Root])
		staged := make([]*treeNode, 0, len(ev.Items))
		direct, subtree := false, false
		for i, spec := range ev.Items {
			if err := RequireNoExportedAnswer(spec, fmt.Sprintf("items[%d]", i)); err != nil {
				return nil, nil, err // Add never creates an export.
			}
			ordinal := len(n.children) + i + 1
			child, err := e.build(spec, ID(fmt.Sprintf("%s.%d", id, ordinal)), n, ordinal, n.depth+1, &count)
			if err != nil {
				return nil, nil, err
			}
			direct, subtree = direct || child.logic != nil, subtree || child.logicSubtree
			staged = append(staged, child)
		}
		if err := e.refreshAddLogic(n, staged, direct, subtree); err != nil {
			return nil, nil, err
		}
		e.commitDefBytes(n.view.Root)
		return staged, n, nil
	}
	if ev.Type == EventRelease {
		if n.parent != nil {
			return nil, nil, fmt.Errorf("%w", ErrUnsupported)
		}
		if !n.view.State.Terminal() {
			return nil, nil, fmt.Errorf("%w", ErrNotTerminal)
		}
		return nil, n, nil
	}
	if n.view.State.Terminal() {
		return nil, nil, fmt.Errorf("%w", ErrTerminal)
	}
	if ev.Type == EventStopRequested {
		return nil, n, nil
	}
	if n.task == nil || ev.Token == 0 || ev.Token != n.view.Token || !(n.view.State.Active() || ev.Type == EventDeadlineExpired && n.parkResume) {
		return invalid()
	}
	switch ev.Type {
	case EventStarted:
		if n.accepted {
			return invalid()
		}
	case EventStartRejected:
		if n.accepted {
			return invalid()
		}
		switch ev.Reason {
		case RejectCapacity:
			if ev.Code != "" {
				return invalid()
			}
		case RejectFailure, RejectCancelled:
			if ev.Code == "" || !ValidCode(ev.Code) || (ReservedCode(ev.Code) && ev.Code != CodeStartFailed && ev.Code != CodeStartNilExecution && ev.Code != CodeStartPanic && ev.Code != CodeInvalid) {
				return invalid()
			}
			if ev.Reason == RejectCancelled && n.view.Cause == CauseNone {
				return invalid()
			}
		default:
			return invalid()
		}
	case EventSettled:
		if !n.accepted || !ev.Result.State.Reportable() || !ValidCode(ev.Result.Code) || (ReservedCode(ev.Result.Code) && ev.Result.Code != CodeInvalid && ev.Result.Code != CodeExecutorInvalidState) {
			return invalid()
		}
	case EventControlReported:
		if n.view.Control != ControlPending || ev.Op != ControlOpStop || (ev.Code != "" && ev.Code != CodeStopFailed && ev.Code != CodeStopPanic && ev.Code != CodeStopTimeout) {
			return invalid()
		}
	case EventDeadlineExpired:
	default:
		return invalid()
	}
	return nil, n, nil
}

type treeNode struct {
	view                  NodeView
	task                  *TaskSpec
	parent                *treeNode
	children              []*treeNode
	depth                 int
	authorized            uint64
	accepted, released    bool
	logic                 *logicDefinition
	decided, logicSubtree bool
	logicQueued           bool
	rootRank              int
	logicBytes            int
	logicGraph            *logicGraph
	park                  *park.Attempt // PARK lane question phase; nil without park events.
	parkCause             Cause
	answer                *sealedAnswer          // A finished exporter's value, read by the owner.
	parkResume            bool                   // C accepted; awaits ordered admission.
	logicNames            map[string][]*treeNode // A family name lists its rows.
	logicMembers          []*treeNode
	logicMemberAt         []int       // logicMembers[j] -> graph item index (built per bind, immutable)
	logicItemAt           []int       // graph item index -> logicMembers index, -1 if unnamed/order-only
	q                     *queueEntry // This leaf's entry in the persistent pending-decision queue.
	nodeValues
}

func (e *Engine) build(s Spec, id ID, parent *treeNode, ordinal, depth int, count *int) (*treeNode, error) {
	bad := func() (*treeNode, error) { return nil, fmt.Errorf("%w: subtree", ErrInvalidSpec) }
	*count++
	if depth > e.limits.MaxDepth || *count > e.limits.MaxNodes || (s.Task == nil) == (s.Batch == nil) {
		return bad()
	}
	n := &treeNode{parent: parent, depth: depth, view: NodeView{ID: id, Root: id, Ordinal: ordinal, State: StatePending}}
	if parent != nil {
		n.view.Parent = parent.view.ID
		n.view.Root = parent.view.Root
	}
	if err := n.declareValues(s); err != nil {
		return nil, err
	}
	if s.Task != nil {
		if s.Task.Kind == "" || s.Task.Timeout < 0 {
			return bad()
		}
		task := s.Task.withoutEnv()
		n.task = &task
		n.logic = cloneLogic(task.logic)
		n.logicSubtree = n.logic != nil
		n.view.Kind = KindTask
		n.view.Group = task.Group
		n.view.Control = ControlNone
		return n, nil
	}
	b := *s.Batch
	if b.Mode != ModeParallel && b.Mode != ModeSequential {
		return bad()
	}
	if b.Notify == "" {
		b.Notify = NotifyAll
	}
	if b.Notify != NotifyAll && b.Notify != NotifyEach {
		return bad()
	}
	if b.MaxParallel < 0 {
		return bad()
	}
	if b.Mode == ModeParallel {
		if b.OnFail != "" {
			return nil, fmt.Errorf("%w: on_fail is only valid for sequential batches", ErrInvalidSpec)
		}
	} else {
		if b.OnFail == "" {
			b.OnFail = OnFailStop
		}
		if b.OnFail != OnFailStop && b.OnFail != OnFailContinue || b.MaxParallel > 1 {
			return bad()
		}
	}
	n.view.Kind, n.view.Mode, n.view.OnFail, n.view.Notify, n.view.MaxParallel = KindBatch, b.Mode, b.OnFail, b.Notify, b.MaxParallel
	var direct, subtree bool
	for i, child := range b.Items {
		c, err := e.build(child, ID(fmt.Sprintf("%s.%d", id, i+1)), n, i+1, depth+1, count)
		if err != nil {
			return nil, err
		}
		n.children = append(n.children, c)
		direct, subtree = direct || c.logic != nil, subtree || c.logicSubtree
	}
	n.logicSubtree = subtree || direct
	if _, err := e.refreshLogic(n, nil, direct); err != nil {
		return nil, err
	}
	return n, nil
}

func (e *Engine) install(n *treeNode, t *coreTransition) {
	e.nodes[n.view.ID] = n
	t.created[n.view.ID] = true
	t.change(n)
	installLogicRecords(n, t)
	if n.logic != nil {
		e.queueLeaf(n)
	}
	for _, c := range n.children {
		e.install(c, t)
	}
}

func (e *Engine) remove(n *treeNode) {
	if n.q != nil {
		e.dequeue(n) // Exact removal; no scan over dormant entries.
	}
	if e.parkStateLive(n) {
		e.liveParkStates--
	}
	if e.parkResumePendingNode(n) {
		e.pendingResumeCount--
	}
	delete(e.nodes, n.view.ID)
	for _, c := range n.children {
		e.remove(c)
	}
	n.task = nil
	n.children = nil
}

func (e *Engine) terminal(n *treeNode, s State, t *coreTransition) {
	wasParkLive := e.parkStateLive(n)
	n.view.State = s
	if wasParkLive {
		e.liveParkStates-- // Terminal park receipts remain stored but are no longer live.
	}
	if n.q != nil {
		e.dequeue(n)
	}
	if n.task != nil {
		n.view.Control = ControlNone
		n.view.ControlPending = false
		n.view.ControlError = ""
	}
	t.settled[n.view.ID] = true
	root := e.nodes[n.view.Root]
	if root != nil && root.logicSubtree {
		if e.decisions != nil {
			e.decisions.factAppends++
		}
		t.facts = append(t.facts, n)
	}
	t.change(n)
}

func (e *Engine) cancel(n *treeNode, c Cause, retry bool, t *coreTransition) {
	if n.view.State.Terminal() {
		return
	}
	fresh := n.view.Cause == CauseNone
	if fresh {
		n.view.Cause = c
		t.change(n)
	}
	if n.task == nil {
		if n.view.State == StateRunning {
			n.view.State = StateCancelling
			t.change(n)
		}
		for _, child := range n.children {
			e.cancel(child, c, retry, t)
		}
		return
	}
	if e.parkCancelQuiesced(n, t) || n.view.State == StatePending {
		e.terminal(n, causeState(n.view.Cause), t) // L9/B5: a quiesced parked leaf (K disposition first) or a pending one settles here.
		return
	}
	if n.view.State != StateCancelling {
		n.view.State = StateCancelling
		t.change(n)
	}
	if fresh || retry && n.view.Control == ControlFailed {
		n.view.Control = ControlPending
		n.view.ControlPending = true
		t.change(n)
		t.Commands = append(t.Commands, Command{Type: CommandStopLeaf, Node: n.view.ID, Token: n.view.Token, Cause: n.view.Cause})
	}
}

func (e *Engine) settle(n *treeNode, t *coreTransition) {
	if n.task != nil || n.view.State.Terminal() {
		return
	}
	ready := true
	for i, c := range n.children {
		e.settle(c, t)
		if !c.view.State.Terminal() {
			ready = false
		}
		if c.view.State.Terminal() && n.view.Mode == ModeSequential && n.view.OnFail == OnFailStop && (c.view.State == StateFailed || c.view.State == StateTimedOut || c.view.State == StateInterrupted) {
			for _, successor := range n.children[i+1:] {
				e.cancel(successor, CauseStopOnFail, false, t)
				e.settle(successor, t)
			}
		}
	}
	if !ready {
		return
	}
	state := StateCompleted
	if n.view.Cause != CauseNone {
		state = causeState(n.view.Cause)
	} else {
		counts := e.counts(n)
		if counts.Failed+counts.TimedOut+counts.Interrupted > 0 {
			state = StateFailed
		} else if counts.Cancelled > 0 {
			state = StateCancelled
		}
	}
	e.terminal(n, state, t)
	if n.parent == nil {
		t.SettledRoots = append(t.SettledRoots, Summary{Root: n.view.ID, State: state, Counts: e.counts(n), Sequence: e.sequence})
	}
}

// RequireNoExportedAnswer refuses a spec that declares exports_answer where no
// answer can arrive; path names the spec inside its document.
func RequireNoExportedAnswer(s Spec, path string) error {
	if s.Task != nil && s.Task.ExportsAnswer {
		return fmt.Errorf("%w: %w", ErrInvalidSpec, &logic.Diagnostic{Code: "no_answer_route", Path: path, Feature: "exports_answer"})
	}
	if s.Batch != nil {
		for i, item := range s.Batch.Items {
			child := fmt.Sprintf("items[%d]", i)
			if path != "" {
				child = path + "." + child
			}
			if err := RequireNoExportedAnswer(item, child); err != nil {
				return err
			}
		}
	}
	return nil
}

func (e *Engine) releaseUnit(n *treeNode) { e.active--; e.groups[n.task.Group]-- }
func (e *Engine) subtreeActive(n *treeNode) int {
	if n.task != nil {
		if n.view.State.Active() && (n.park == nil || n.park.Charged) { // a parked leaf whose unit Y returned counts zero
			return 1
		}
		return 0
	}
	total := 0
	for _, c := range n.children {
		total += e.subtreeActive(c)
	}
	return total
}

func (e *Engine) eligible(n *treeNode) bool {
	if n.task == nil || n.view.State != StatePending || n.view.Cause != CauseNone || e.closing || e.active >= e.limits.MaxConcurrent || (n.logic != nil && !n.decided) {
		return false
	}
	g := n.task.Group
	if cap, ok := e.limits.ByGroup[g]; ok && e.groups[g] >= cap {
		return false
	}
	if gen, ok := e.blocked[g]; ok && gen == e.generation[g] {
		return false
	}
	child := n
	for p := n.parent; p != nil; p = p.parent {
		if p.released || p.view.State.Terminal() || p.view.Cause != CauseNone {
			return false
		}
		if p.view.MaxParallel > 0 && e.subtreeActive(p) >= p.view.MaxParallel {
			return false
		}
		if p.view.Mode == ModeSequential {
			for _, c := range p.children {
				if !c.view.State.Terminal() {
					if c != child {
						return false
					}
					break
				}
			}
		}
		child = p
	}
	return true
}

func (e *Engine) candidate(n *treeNode) *treeNode {
	if n.released || n.view.State.Terminal() || n.view.Cause != CauseNone {
		return nil
	}
	if n.task != nil {
		if r := e.parkResumeCandidate(n); r != nil {
			return r // PARK resume joins the SAME ordered scan as fresh work.
		}
		if e.eligible(n) {
			return n
		}
		return nil
	}
	for _, c := range n.children {
		if leaf := e.candidate(c); leaf != nil {
			return leaf
		}
	}
	return nil
}

func (e *Engine) admit(t *coreTransition) {
	if e.closing || len(e.live) == 0 {
		return
	}
	visited := 0
	for e.active < e.limits.MaxConcurrent {
		var leaf *treeNode
		for scanned := 0; scanned < len(e.live); scanned++ {
			visited++
			index := (e.cursor + scanned) % len(e.live)
			if leaf = e.candidate(e.live[index]); leaf != nil {
				e.cursor = index + 1
				break
			}
		}
		if leaf == nil {
			break
		}
		e.token++
		leaf.view.Token = e.token
		leaf.view.Attempts++
		leaf.view.State = StateStarting
		leaf.accepted = false
		leaf.authorized = e.generation[leaf.task.Group]
		leaf.view.Control = ControlNone
		leaf.view.ControlPending = false
		leaf.view.ControlError = ""
		e.active++
		e.groups[leaf.task.Group]++
		t.change(leaf)
		for p := leaf.parent; p != nil; p = p.parent {
			if p.view.State == StatePending {
				p.view.State = StateRunning
				t.change(p)
			}
		}
		t.Commands = append(t.Commands, Command{Type: CommandStartLeaf, Node: leaf.view.ID, Token: leaf.view.Token, Launch: Launch{ID: leaf.view.ID, Token: leaf.view.Token, Task: *leaf.task}})
		if leaf.parkResume {
			e.parkResumeCommit(leaf, t) // PARK C edge rides THIS transition.
		}
	}
	if e.walkInstrument != nil {
		e.walkInstrument("admit", visited)
	}
}

func (e *Engine) selectNotices(t *coreTransition) {
	var walk func(*treeNode)
	walk = func(n *treeNode) {
		for _, c := range n.children {
			walk(c)
		}
		if !t.settled[n.view.ID] {
			return
		}
		kind := n.view.Kind
		if n.parent == nil {
			kind = KindRoot
		} else {
			if n.parent.view.Notify != NotifyEach {
				return
			}
			for p := n.parent; p != nil; p = p.parent {
				if p.view.Notify == NotifyAll {
					return
				}
			}
			if len(n.parent.children) == 1 && t.settled[n.parent.view.ID] {
				return
			}
		}
		t.Notices = append(t.Notices, Notice{Root: n.view.Root, Node: n.view.ID, Kind: kind, State: n.view.State, Cause: n.view.Cause, Counts: e.counts(n)})
	}
	if e.walkInstrument != nil {
		e.walkInstrument("notices", len(e.live))
	}
	for _, root := range e.live {
		walk(root)
	}
}

func causeState(c Cause) State {
	switch c {
	case CauseStop:
		return StateCancelled
	case CauseTimeout:
		return StateTimedOut
	case CauseHostClosing:
		return StateInterrupted
	case CauseStopOnFail:
		return StateSkipped
	}
	return StateFailed
}

// faultCodes are settled failures that report a stop, a panic, an unknown
// effect or a start or contract fault, not the task's own failure. The
// literals are the executors' codes.
var faultCodes = map[string]bool{
	CodeInvalid: true, CodeExecutorInvalidState: true, CodeEffectUnknown: true,
	"stopped": true, "tool_panic": true,
	"bad_payload": true, "unknown_kind": true, "tool_unavailable": true, "binding_unavailable": true,
}

// settledState is the effective state of an accepted executor report. A
// latched cause wins; continue_on_error covers only an ordinary failure.
func settledState(n *treeNode, r Result) State {
	switch {
	case n.view.Cause != CauseNone:
		return causeState(n.view.Cause)
	case r.State == StateFailed && n.task.ContinueOnError && !r.Fault && !faultCodes[r.Code]:
		return StateCompleted
	}
	return r.State
}

// Tolerated reports a leaf whose failure continue_on_error covered: its
// effective state is completed while its outcome stays failed. Nothing else
// settles completed over a failed outcome, so stored rows derive it.
func Tolerated[S ~string](state, outcome S) bool {
	return string(state) == string(StateCompleted) && string(outcome) == string(StateFailed)
}
