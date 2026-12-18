package jobbatch

import (
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/PHPCraftdream/rush/internal/session/jobbatch/logic"
)

func TestCoreAdmissionLatchedAncestorGuard(t *testing.T) {
	e := coreTestEngine(t, 1)
	coreTestSubmit(t, e, "R", coreTestBatch(ModeParallel, 0, coreTestTask("")))
	n := e.nodes["R.1"]
	coreTestApply(t, e, Event{Type: EventStartRejected, Node: n.view.ID, Token: n.view.Token, Reason: RejectCapacity})
	coreTestApply(t, e, Event{Type: EventStopRequested, Node: "R"})
	// Probe the admission predicate against a pending proposal below the latched
	// ancestor. Public Apply also propagates the cause before admission.
	proposal := &treeNode{task: &TaskSpec{Kind: "controlled", Group: "unblocked"}, parent: e.roots[0], view: NodeView{State: StatePending}}
	if e.eligible(proposal) {
		t.Fatal("admission beneath terminal ancestor")
	}
	proposal.parent = &treeNode{view: NodeView{State: StateCancelling, Cause: CauseStop}}
	if e.eligible(proposal) {
		t.Fatal("admission beneath latched ancestor")
	}
}

func TestCoreStartLeafNeverUnderLatchedCause(t *testing.T) {
	e := coreTestEngine(t, 3)
	coreTestSubmit(t, e, "R", coreTestBatch(ModeParallel, 0, coreTestTask("")))
	coreTestApply(t, e, Event{Type: EventStopRequested, Node: "R"})
	tr := coreTestApply(t, e, Event{Type: EventAdd, Parent: "R", Items: []Spec{coreTestBatch(ModeParallel, 0, coreTestTask("")), coreTestTask("")}})
	if len(tr.Commands) != 0 {
		t.Fatal("launch under stopped root", tr.Commands)
	}
	for _, id := range []ID{"R.2", "R.2.1", "R.3"} {
		v, _ := e.View(id)
		if v.State != StateCancelled || v.Cause != CauseStop || v.Attempts != 0 {
			t.Fatal(v)
		}
	}
	tr = coreTestFinish(t, e, "R.1", StateCompleted)
	if tr.SettledRoots[0].Counts.Cancelled != 3 {
		t.Fatal(tr)
	}
}

func TestCoreE8StaleDuplicateDeadlineAndCauseWinner(t *testing.T) {
	for _, first := range []EventType{EventStopRequested, EventDeadlineExpired} {
		e := coreTestEngine(t, 1)
		tr := coreTestSubmit(t, e, "R", coreTestBatch(ModeParallel, 0, coreTestTask("")))
		token := tr.Commands[0].Token
		ev := Event{Type: first, Node: "R.1"}
		if first == EventDeadlineExpired {
			ev.Token = token
		}
		coreTestApply(t, e, ev)
		if first == EventStopRequested {
			coreTestApply(t, e, Event{Type: EventDeadlineExpired, Node: "R.1", Token: token})
		} else {
			coreTestApply(t, e, Event{Type: EventStopRequested, Node: "R.1"})
		}
		coreTestApply(t, e, Event{Type: EventStarted, Node: "R.1", Token: token})
		coreTestReject(t, e, Event{Type: EventStarted, Node: "R.1", Token: token}, ErrInvalidEvent)
		tr = coreTestFinish(t, e, "R.1", StateCompleted)
		state := StateCancelled
		cause := CauseStop
		if first == EventDeadlineExpired {
			state = StateTimedOut
			cause = CauseTimeout
		}
		v, _ := e.View("R.1")
		if v.State != state || v.Cause != cause || v.Outcome.State != StateCompleted {
			t.Fatal(v)
		}
		if len(tr.SettledRoots) != 1 || e.active != 0 || e.generation[""] != 1 {
			t.Fatal(tr)
		}
		coreTestReject(t, e, Event{Type: EventSettled, Node: v.ID, Token: token, Result: Result{State: StateFailed}}, ErrTerminal)
		coreTestReject(t, e, Event{Type: EventControlReported, Node: v.ID, Token: token, Op: ControlOpStop}, ErrTerminal)
		coreTestReject(t, e, Event{Type: EventDeadlineExpired, Node: v.ID, Token: token}, ErrTerminal)
	}
}

func TestCoreEveryForbiddenEventField(t *testing.T) {
	samples := Event{Root: "R", Parent: "R", Node: "R.1", Spec: coreTestBatch(ModeParallel, 0), Items: []Spec{coreTestTask("")}, Ref: "ref", Token: 1, Reason: RejectFailure, Op: ControlOpStop, Code: CodeStartFailed, Result: Result{State: StateCompleted}, Group: "g", Seq: 1} // Seq nonzero so the sweep actually exercises a set park-lane field on non-park types; zero Seq is indistinguishable from omitted and would pass validly.
	allowed := map[EventType][]string{
		EventSubmit: {"Root", "Spec", "Ref", "Stamp"}, EventAdd: {"Parent", "Items", "Ref"}, EventStopRequested: {"Node"}, EventStarted: {"Node", "Token"}, EventStartRejected: {"Node", "Token", "Reason", "Code"}, EventSettled: {"Node", "Token", "Result"}, EventControlReported: {"Node", "Token", "Op", "Code"}, EventCapacityAvailable: {"Group"}, EventDeadlineExpired: {"Node", "Token"}, EventHostClosing: {}, EventRelease: {"Root"},
	}
	for kind, fields := range allowed {
		for i := 1; i < reflect.TypeOf(samples).NumField(); i++ {
			field := reflect.TypeOf(samples).Field(i).Name
			permitted := false
			for _, name := range fields {
				permitted = permitted || name == field
			}
			if permitted {
				continue
			}
			t.Run(string(kind)+"/"+field, func(t *testing.T) {
				e := coreTestEngine(t, 1)
				ev := Event{Type: kind}
				v := reflect.ValueOf(samples).Field(i)
				if v.Kind() == reflect.Pointer && v.IsNil() {
					v = reflect.New(v.Type().Elem()) // exercise pointer fields generically
				}
				reflect.ValueOf(&ev).Elem().Field(i).Set(v)
				coreTestReject(t, e, ev, ErrInvalidEvent)
			})
		}
	}
}

func TestCoreAddLastSettleBothOrdersAndNestedDiscovery(t *testing.T) {
	e := coreTestEngine(t, 2)
	coreTestSubmit(t, e, "R", coreTestBatch(ModeParallel, 0, coreTestTask("")))
	coreTestApply(t, e, Event{Type: EventAdd, Parent: "R", Items: []Spec{coreTestBatch(ModeParallel, 0, coreTestTask(""))}})
	coreTestFinish(t, e, "R.1", StateCompleted)
	tr := coreTestApply(t, e, Event{Type: EventAdd, Parent: "R.2", Items: []Spec{coreTestTask("g")}})
	if tr.Changed[0].ID != "R.2.2" {
		t.Fatal(tr)
	}
	snapshot, _ := e.Snapshot("R")
	var ids []ID
	for _, v := range snapshot.Descendants {
		ids = append(ids, v.ID)
	}
	if !reflect.DeepEqual(ids, []ID{"R.1", "R.2", "R.2.1", "R.2.2"}) {
		t.Fatal(ids)
	}
	coreTestFinish(t, e, "R.2.1", StateCompleted)
	coreTestFinish(t, e, "R.2.2", StateCompleted)
	coreTestReject(t, e, Event{Type: EventAdd, Parent: "R", Items: []Spec{coreTestTask("")}}, ErrTerminal)
}

// Nested Add promotion: logic arriving via Add under a nested batch of a
// legacy root promotes the old root into the decision queue after the
// already queued logic roots, in root-rank order; the producer starts and
// the consumer skips in the producer's settle transition.
func TestCoreAddNestedLogicPromotesRootInRankOrder(t *testing.T) {
	e := coreTestEngine(t, 4)
	coreTestSubmit(t, e, "L", coreTestBatch(ModeParallel, 0,
		coreTestBatch(ModeParallel, 0, coreTestTask(""), coreTestTask(""))))
	coreTestFinish(t, e, "L.1.1", StateCompleted)
	coreTestSubmit(t, e, "M", coreTestBatch(ModeParallel, 0, logicTestTask("m")))
	tr := coreTestApply(t, e, Event{Type: EventAdd, Parent: "L.1", Items: []Spec{
		logicTestTask("p"), logicTestTask("cd", "p"),
	}})
	if e.logicLive[0].view.ID != "L" || e.logicLive[1].view.ID != "M" {
		t.Fatalf("logic queue %v %v", e.logicLive[0].view.ID, e.logicLive[1].view.ID)
	}
	starts := 0
	for _, c := range tr.Commands {
		if c.Node == "L.1.3" {
			starts++
		}
	}
	if starts != 1 {
		t.Fatal(tr.Commands)
	}
	coreTestFinish(t, e, "L.1.3", StateFailed)
	if v, _ := e.View("L.1.4"); v.State != StateSkipped || v.Outcome.Code != reasonNeedsNotSuccessful || v.Attempts != 0 {
		t.Fatal(v)
	}
	tr = coreTestFinish(t, e, "L.1.2", StateCompleted)
	if g, _ := e.View("L.1"); g.State != StateFailed {
		t.Fatal(g)
	}
	if len(tr.SettledRoots) != 1 || tr.SettledRoots[0].Root != "L" || tr.SettledRoots[0].State != StateFailed || tr.SettledRoots[0].Counts.Completed != 2 || tr.SettledRoots[0].Counts.Failed != 1 || tr.SettledRoots[0].Counts.Skipped != 1 {
		t.Fatal(tr.SettledRoots)
	}
}

// SEQ (lane 13): sequential parents bind every direct child into the sibling
// graph with order-only edges child[i] -> child[i+1]; a forward need closes a
// cycle even when statically false or always(); direct sequential leaves
// schedule once the position opens and every need is terminal.
func TestCoreSequentialLogicOrderGraph(t *testing.T) {
	cycleErr := func(t *testing.T, err error) {
		t.Helper()
		var d *logic.Diagnostic
		if !errors.Is(err, ErrInvalidSpec) || !errors.As(err, &d) || d.Code != "dependency_cycle" || d.Path != "items" || d.Feature == "" {
			t.Fatalf("rejection %+v: %v", err, err)
		}
	}
	e := coreTestEngine(t, 4)
	for _, spec := range []Spec{
		coreTestBatch(ModeSequential, 0, logicTestTask("a", "b"), logicTestTask("b")),
		coreTestBatch(ModeSequential, 0, logicTestTaskIf("a", logicTestStrptr("always()"), "b"), logicTestTask("b")),
		coreTestBatch(ModeSequential, 0, logicTestTaskIf("a", logicTestStrptr("false"), "b"), logicTestTask("b")),
	} {
		_, err := e.Apply(Event{Type: EventSubmit, Root: "S", Spec: spec})
		cycleErr(t, err)
		if _, ok := e.View("S"); ok {
			t.Fatal("rejected submit installed")
		}
	}
	coreTestSubmit(t, e, "S", coreTestBatch(ModeSequential, 0,
		logicTestTask("b"), logicTestTaskIf("r", logicTestStrptr("always()"), "b")))
	if v, _ := e.View("S.2"); v.State != StatePending || v.Attempts != 0 {
		t.Fatal(v)
	}
	coreTestFinish(t, e, "S.1", StateCompleted)
	if v, _ := e.View("S.2"); v.State != StateStarting || v.Attempts != 1 {
		t.Fatal(v)
	}
	tr := coreTestFinish(t, e, "S.2", StateCompleted)
	if len(tr.SettledRoots) != 1 || tr.SettledRoots[0].State != StateCompleted || tr.SettledRoots[0].Counts.Skipped != 0 {
		t.Fatal(tr.SettledRoots)
	}
	coreTestSubmit(t, e, "T", coreTestBatch(ModeSequential, 0, logicTestTask("b")))
	before := e.sequence
	_, err := e.Apply(Event{Type: EventAdd, Parent: "T", Items: []Spec{logicTestTask("x", "y"), coreTestTask(""), logicTestTask("y", "x")}})
	cycleErr(t, err)
	if e.sequence != before {
		t.Fatal("rejection advanced the sequence")
	}
	if _, ok := e.View("T.2"); ok {
		t.Fatal("rejection installed")
	}
}

// P1b DECIDE (lane 07): engine-side decision closure. Helpers build internal
// definitions directly; the pure component compiles and binds them.

func logicTestStrptr(s string) *string { return &s }

func logicTestTaskIf(name string, ifSrc *string, needs ...string) Spec {
	p, err := logic.CompileGuard(ifSrc, "test."+name+".if", needs)
	if err != nil {
		panic(err)
	}
	t := TaskSpec{Kind: "controlled"}
	t.logic = &logicDefinition{Name: name, Needs: needs, Program: p}
	return Spec{Task: &t}
}

func logicTestTask(name string, needs ...string) Spec {
	return logicTestTaskIf(name, nil, needs...)
}

func logicTestFailFamily(s State) bool {
	return s == StateFailed || s == StateTimedOut || s == StateInterrupted
}

// S1 NeedsStatusProduct: every ordered pair of terminal producer results
// across the default guard and the four status functions. A skipped producer
// is produced by its own failed hidden producer, since Settled accepts only
// reportable states.
func TestCoreDecideNeedsStatusProduct(t *testing.T) {
	terminals := []State{StateCompleted, StateFailed, StateCancelled, StateTimedOut, StateInterrupted, StateSkipped}
	type gate struct {
		id     ID
		ready  func(a, b State) bool
		reason string
	}
	gates := []gate{
		{"R.5", func(a, b State) bool { return a == StateCompleted && b == StateCompleted }, reasonNeedsNotSuccessful},
		{"R.6", func(a, b State) bool { return a == StateCompleted && b == StateCompleted }, reasonConditionFalse},
		{"R.7", func(a, b State) bool { return logicTestFailFamily(a) || logicTestFailFamily(b) }, reasonConditionFalse},
		{"R.8", func(a, b State) bool { return a == StateCancelled || b == StateCancelled }, reasonConditionFalse},
		{"R.9", func(a, b State) bool { return true }, ""},
	}
	settleProducer := func(t *testing.T, e *Engine, hidden, prod ID, result State) {
		t.Helper()
		if result == StateSkipped {
			coreTestFinish(t, e, hidden, StateFailed)
			return
		}
		coreTestFinish(t, e, hidden, StateCompleted)
		coreTestFinish(t, e, prod, result)
	}
	for _, sa := range terminals {
		for _, sb := range terminals {
			e := coreTestEngine(t, 8)
			coreTestSubmit(t, e, "R", coreTestBatch(ModeParallel, 0,
				logicTestTask("za"), logicTestTask("zb"),
				logicTestTask("a", "za"), logicTestTask("b", "zb"),
				logicTestTaskIf("cd", nil, "a", "b"),
				logicTestTaskIf("cs", logicTestStrptr("success()"), "a", "b"),
				logicTestTaskIf("cf", logicTestStrptr("failure()"), "a", "b"),
				logicTestTaskIf("cc", logicTestStrptr("cancelled()"), "a", "b"),
				logicTestTaskIf("ca", logicTestStrptr("always()"), "a", "b")))
			settleProducer(t, e, "R.1", "R.3", sa)
			settleProducer(t, e, "R.2", "R.4", sb)
			for _, g := range gates {
				v, _ := e.View(g.id)
				want := g.ready(sa, sb)
				if want != (v.State == StateStarting) {
					t.Fatalf("%v/%v gate %s: %s", sa, sb, g.id, v.State)
				}
				if want {
					if v.Attempts != 1 {
						t.Fatal(v)
					}
					coreTestFinish(t, e, g.id, StateCompleted)
				} else {
					if v.State != StateSkipped || v.Attempts != 0 || v.Outcome.Code != g.reason || v.Outcome.State != StateSkipped {
						t.Fatalf("%v/%v gate %s: %+v", sa, sb, g.id, v)
					}
				}
			}
			root := StateCompleted
			if logicTestFailFamily(sa) || logicTestFailFamily(sb) || sa == StateSkipped || sb == StateSkipped {
				root = StateFailed
			} else if sa == StateCancelled || sb == StateCancelled {
				root = StateCancelled
			}
			b, ok := e.View("R")
			if !ok || b.State != root || !b.State.Terminal() {
				t.Fatalf("%v/%v root %+v", sa, sb, b)
			}
		}
	}

	// S1 (running × skipped): a stays Running in the transition where b's
	// false-predicate skip lands (b is a gated leaf whose hidden need ha
	// settles while a runs); gates bind both producers directly and evaluate
	// once, on a's terminal fact (Completed, Skipped); counter sees gates only.
	e := coreTestEngine(t, 4)
	var gateCalls int
	gateLeaves := map[ID]bool{"R.4": true, "R.5": true, "R.6": true, "R.7": true, "R.8": true}
	e.decisions = &decisionInstrument{observe: func(id ID, _ logic.Outcome, _ string) {
		if gateLeaves[id] {
			gateCalls++
		}
	}}
	coreTestSubmit(t, e, "R", coreTestBatch(ModeParallel, 0,
		logicTestTask("a"), logicTestTask("ha"),
		logicTestTaskIf("b", logicTestStrptr("false"), "ha"),
		logicTestTaskIf("cd", nil, "a", "b"),
		logicTestTaskIf("cs", logicTestStrptr("success()"), "a", "b"),
		logicTestTaskIf("cf", logicTestStrptr("failure()"), "a", "b"),
		logicTestTaskIf("cc", logicTestStrptr("cancelled()"), "a", "b"),
		logicTestTaskIf("ca", logicTestStrptr("always()"), "a", "b")))
	v, _ := e.View("R.1")
	if v.State != StateStarting || v.Attempts != 1 {
		t.Fatal(v)
	}
	coreTestApply(t, e, Event{Type: EventStarted, Node: "R.1", Token: v.Token})
	if v, _ = e.View("R.1"); v.State != StateRunning {
		t.Fatal(v)
	}
	if v, _ = e.View("R.3"); v.State != StatePending || v.Attempts != 0 {
		t.Fatal(v)
	}
	coreTestFinish(t, e, "R.2", StateCompleted)
	// The second producer's final fact is Skipped while the first is Running.
	if v, _ := e.View("R.1"); v.State != StateRunning {
		t.Fatal(v)
	}
	if v, _ := e.View("R.3"); v.State != StateSkipped || v.Attempts != 0 || v.Outcome.Code != reasonConditionFalse || v.Outcome.State != StateSkipped {
		t.Fatal(v)
	}
	if gateCalls != 0 {
		t.Fatalf("gates evaluated while a running: %d", gateCalls)
	}
	for _, id := range []ID{"R.4", "R.5", "R.6", "R.7", "R.8"} {
		if v, _ := e.View(id); v.State != StatePending || v.Attempts != 0 {
			t.Fatal(v)
		}
	}
	coreTestFinish(t, e, "R.1", StateCompleted)
	// Gates decide on (Completed, Skipped): only always() dispatches.
	for _, g := range []struct {
		id     ID
		ready  bool
		reason string
	}{
		{"R.4", false, reasonNeedsNotSuccessful},
		{"R.5", false, reasonConditionFalse},
		{"R.6", false, reasonConditionFalse},
		{"R.7", false, reasonConditionFalse},
		{"R.8", true, ""},
	} {
		v, _ := e.View(g.id)
		if g.ready {
			if v.State != StateStarting || v.Attempts != 1 {
				t.Fatalf("gate %s: %+v", g.id, v)
			}
			continue
		}
		if v.State != StateSkipped || v.Attempts != 0 || v.Outcome.Code != g.reason || v.Outcome.State != StateSkipped {
			t.Fatalf("gate %s: %+v", g.id, v)
		}
	}
	if gateCalls != len(gateLeaves) {
		t.Fatalf("gate evaluations %d, want %d", gateCalls, len(gateLeaves))
	}
	coreTestFinish(t, e, "R.8", StateCompleted)
	if b, _ := e.View("R"); b.State != StateCompleted || !b.State.Terminal() {
		t.Fatal(b)
	}
	snap, _ := e.Snapshot("R")
	if snap.Counts.Completed != 3 || snap.Counts.Skipped != 5 || snap.Counts.Failed != 0 || snap.Counts.Cancelled != 0 {
		t.Fatal(snap.Counts)
	}
}

// S1 (nonterminal): wait × terminal in every permutation; the evaluator is
// called zero times until the last need is terminal, then exactly once.
func TestCoreDecideNonterminalWaitBothOrders(t *testing.T) {
	for _, order := range [][]int{{1, 2, 3}, {1, 3, 2}, {2, 1, 3}, {2, 3, 1}, {3, 1, 2}, {3, 2, 1}} {
		e := coreTestEngine(t, 8)
		coreTestSubmit(t, e, "R", coreTestBatch(ModeParallel, 0,
			logicTestTask("a"), logicTestTask("b"), logicTestTask("p"),
			logicTestTask("cd", "a", "b", "p")))
		var calls int
		e.decisions = &decisionInstrument{observe: func(ID, logic.Outcome, string) { calls++ }}
		for i, idx := range order {
			tr := coreTestFinish(t, e, ID(fmt.Sprintf("R.%d", idx)), StateCompleted)
			starts := 0
			for _, c := range tr.Commands {
				if c.Node == "R.4" {
					starts++
				}
			}
			want := map[int]int{2: 1}[i]
			if starts != want || calls != want {
				t.Fatalf("order %v step %d: starts %d calls %d want %d", order, i, starts, calls, want)
			}
			v, _ := e.View("R.4")
			if (i == 2) != (v.Attempts == 1) {
				t.Fatalf("order %v attempts %d", order, v.Attempts)
			}
		}
		coreTestFinish(t, e, "R.4", StateCompleted)
		if b, _ := e.View("R"); b.State != StateCompleted {
			t.Fatal(b.State)
		}
	}

	// Wait matrix: each feasible nonterminal hold state (pending, starting,
	// running, cancelling) crossed with each terminal producer result, in
	// both need orders. While any need is unresolved the evaluator is never
	// called, whatever the hold state; the settle of the last need evaluates
	// each gate exactly once. Feasibility: a logic-bearing producer can only
	// be held pending (it stays undecided until its own need closes), and a
	// cancelling plain producer can only complete as cancelled.
	terminals := []State{StateCompleted, StateFailed, StateCancelled, StateTimedOut, StateInterrupted, StateSkipped}
	plainTerminals := terminals[:5]
	gateCases := []struct {
		name   string
		src    *string
		ready  func(a, b State) bool
		reason string
	}{
		{"cd", nil, func(a, b State) bool { return a == StateCompleted && b == StateCompleted }, reasonNeedsNotSuccessful},
		{"cs", logicTestStrptr("success()"), func(a, b State) bool { return a == StateCompleted && b == StateCompleted }, reasonConditionFalse},
		{"cf", logicTestStrptr("failure()"), func(a, b State) bool { return logicTestFailFamily(a) || logicTestFailFamily(b) }, reasonConditionFalse},
		{"cc", logicTestStrptr("cancelled()"), func(a, b State) bool { return a == StateCancelled || b == StateCancelled }, reasonConditionFalse},
		{"ca", logicTestStrptr("always()"), func(a, b State) bool { return true }, ""},
	}
	matrixRoot := func() Spec {
		// b runs in the held group: unconstrained in the a-holds engines (no
		// ByGroup entry), group-capped in the pending b-hold engine below.
		items := []Spec{logicTestTask("ha"), logicTestTask("a", "ha"), logicTestTask("b")}
		items[2].Task.Group = "held"
		for _, g := range gateCases {
			items = append(items, logicTestTaskIf(g.name, g.src, "a", "b"))
		}
		return coreTestBatch(ModeParallel, 0, items...)
	}
	settleProducer := func(t *testing.T, e *Engine, hidden, prod ID, result State) {
		t.Helper()
		if result == StateSkipped {
			coreTestFinish(t, e, hidden, StateFailed)
			return
		}
		coreTestFinish(t, e, hidden, StateCompleted)
		coreTestFinish(t, e, prod, result)
	}
	assertGates := func(t *testing.T, e *Engine, sa, sb State, calls int) {
		t.Helper()
		if calls != len(gateCases)+1 { // +1: producer a's own single evaluation
			t.Fatalf("calls %d", calls)
		}
		for i, g := range gateCases {
			v, _ := e.View(ID(fmt.Sprintf("R.%d", i+4)))
			if g.ready(sa, sb) {
				if v.State != StateStarting || v.Attempts != 1 {
					t.Fatalf("gate %s: %+v", g.name, v)
				}
				coreTestFinish(t, e, v.ID, StateCompleted)
				continue
			}
			if v.State != StateSkipped || v.Attempts != 0 || v.Outcome.Code != g.reason || v.Outcome.State != StateSkipped {
				t.Fatalf("gate %s: %+v", g.name, v)
			}
		}
	}
	// Order a-holds: producer a is a logic leaf held pending while b settles.
	for _, sb := range plainTerminals {
		for _, sa := range terminals {
			e := coreTestEngine(t, 2)
			var calls int
			e.decisions = &decisionInstrument{observe: func(ID, logic.Outcome, string) { calls++ }}
			coreTestSubmit(t, e, "R", matrixRoot())
			coreTestFinish(t, e, "R.3", sb)
			if calls != 0 {
				t.Fatalf("evaluated while a pending: %d", calls)
			}
			settleProducer(t, e, "R.1", "R.2", sa)
			assertGates(t, e, sa, sb, calls)
		}
	}
	// Order b-holds: the plain producer b is held in each nonterminal state
	// while a settles.
	for _, hold := range []struct {
		state     State
		capacity  int
		byGroup   map[string]int
		advance   func(t *testing.T, e *Engine)
		release   func(t *testing.T, e *Engine)
		terminals []State
	}{
		// b stays pending because the active blocker root H.1 holds the
		// held-group slot; after the no-evaluation assertion the blocker is
		// released, admitting b. Feasible b terminals exclude skipped (a
		// plain producer cannot be produced as skipped), so only the five
		// reportable terminals run here; the terminal pair product in S1
		// already covers all six producer states.
		{StatePending, 2, map[string]int{"held": 1}, func(*testing.T, *Engine) {}, func(t *testing.T, e *Engine) {
			coreTestFinish(t, e, "H.1", StateCompleted)
		}, plainTerminals},
		{StateStarting, 3, nil, func(*testing.T, *Engine) {}, nil, plainTerminals},
		{StateRunning, 3, nil, func(t *testing.T, e *Engine) {
			v, _ := e.View("R.3")
			coreTestApply(t, e, Event{Type: EventStarted, Node: "R.3", Token: v.Token})
		}, nil, plainTerminals},
		{StateCancelling, 3, nil, func(t *testing.T, e *Engine) {
			v, _ := e.View("R.3")
			coreTestApply(t, e, Event{Type: EventStarted, Node: "R.3", Token: v.Token})
			coreTestApply(t, e, Event{Type: EventStopRequested, Node: "R.3"})
		}, nil, []State{StateCancelled}},
	} {
		for _, sa := range terminals {
			for _, sb := range hold.terminals {
				e := coreTestEngine(t, hold.capacity)
				if hold.byGroup != nil {
					e.limits.ByGroup = hold.byGroup
					// The blocker must already hold the held-group slot
					// before R is submitted, so b is never admitted.
					coreTestSubmit(t, e, "H", coreTestBatch(ModeParallel, 0, coreTestTask("held")))
				}
				var calls int
				e.decisions = &decisionInstrument{observe: func(ID, logic.Outcome, string) { calls++ }}
				coreTestSubmit(t, e, "R", matrixRoot())
				hold.advance(t, e)
				settleProducer(t, e, "R.1", "R.2", sa)
				if calls != 1 { // only a's own decision ran; gates wait on b
					t.Fatalf("evaluated while b %s: %d", hold.state, calls)
				}
				v, _ := e.View("R.3")
				if v.State != hold.state || (hold.state != StatePending && v.Attempts != 1) {
					t.Fatalf("hold %s: %+v", hold.state, v)
				}
				if hold.release != nil {
					hold.release(t, e)
				}
				if v.State == StateCancelling {
					coreTestApply(t, e, Event{Type: EventSettled, Node: "R.3", Token: v.Token, Result: Result{State: StateCompleted}})
				} else {
					coreTestFinish(t, e, "R.3", sb)
				}
				assertGates(t, e, sa, sb, calls)
			}
		}
	}
}

// S2: legacy structural order and the sequential first-failure oracle:
// stop skips whole later positions (nested or direct logic successors)
// with CauseStopOnFail, empty codes, zero attempts and zero decisions.
func TestCoreDecideLegacyNeighborsAndSequentialStopWins(t *testing.T) {
	e := coreTestEngine(t, 4)
	coreTestSubmit(t, e, "R", coreTestBatch(ModeParallel, 0,
		coreTestTask(""), logicTestTask("g"), logicTestTask("cd", "g")))
	coreTestFinish(t, e, "R.1", StateCompleted)
	tr := coreTestFinish(t, e, "R.2", StateFailed)
	v, _ := e.View("R.3")
	if v.State != StateSkipped || v.Outcome.Code != reasonNeedsNotSuccessful || v.Attempts != 0 {
		t.Fatal(v)
	}
	if len(tr.SettledRoots) != 1 || tr.SettledRoots[0].State != StateFailed || tr.SettledRoots[0].Counts.Skipped != 1 || tr.SettledRoots[0].Counts.Completed != 1 {
		t.Fatal(tr.SettledRoots)
	}
	e = coreTestEngine(t, 2)
	var calls int
	e.decisions = &decisionInstrument{observe: func(ID, logic.Outcome, string) { calls++ }}
	coreTestSubmit(t, e, "S", coreTestBatch(ModeSequential, 0,
		coreTestTask(""),
		coreTestBatch(ModeParallel, 0,
			logicTestTask("a"), logicTestTaskIf("x", logicTestStrptr("always()"), "a"))))
	tr = coreTestFinish(t, e, "S.1", StateFailed)
	v, _ = e.View("S.2")
	if v.State != StateSkipped || v.Cause != CauseStopOnFail || v.Outcome.Code != "" || v.Attempts != 0 {
		t.Fatal(v)
	}
	for _, id := range []ID{"S.2.1", "S.2.2"} {
		if v, _ := e.View(id); v.State != StateSkipped || v.Cause != CauseStopOnFail || v.Attempts != 0 || v.Outcome.Code != "" {
			t.Fatal(v)
		}
	}
	if calls != 0 {
		t.Fatalf("structural stop evaluated a decision %d times", calls)
	}
	if len(tr.SettledRoots) != 1 || tr.SettledRoots[0].Root != "S" || tr.SettledRoots[0].State != StateFailed || tr.SettledRoots[0].Counts.Skipped != 2 {
		t.Fatal(tr.SettledRoots)
	}
	if s, _ := e.View("S"); s.State != StateFailed {
		t.Fatal(s)
	}
	// Direct logic successors: the first failure stops before a's or x's
	// always() decision runs (calls stays 0); both later leaves skip.
	e = coreTestEngine(t, 2)
	calls = 0
	e.decisions = &decisionInstrument{observe: func(ID, logic.Outcome, string) { calls++ }}
	coreTestSubmit(t, e, "D", coreTestBatch(ModeSequential, 0,
		coreTestTask(""), logicTestTask("a"), logicTestTaskIf("x", logicTestStrptr("always()"), "a")))
	coreTestFinish(t, e, "D.1", StateFailed)
	for _, id := range []ID{"D.2", "D.3"} {
		if v, _ := e.View(id); v.State != StateSkipped || v.Cause != CauseStopOnFail || v.Attempts != 0 || v.Outcome.Code != "" {
			t.Fatal(v)
		}
	}
	if calls != 0 {
		t.Fatalf("structural stop evaluated a decision %d times", calls)
	}
}

// S3 CauseWins: root stop before ready suppresses the decision entirely; a
// producer-only deadline does not suppress an independent consumer.
func TestCoreDecideCauseWins(t *testing.T) {
	e := coreTestEngine(t, 4)
	coreTestSubmit(t, e, "R", coreTestBatch(ModeParallel, 0,
		logicTestTask("a"), logicTestTaskIf("cd", logicTestStrptr("always()"), "a")))
	var calls int
	e.decisions = &decisionInstrument{observe: func(ID, logic.Outcome, string) { calls++ }}
	coreTestApply(t, e, Event{Type: EventStopRequested, Node: "R"})
	coreTestFinish(t, e, "R.1", StateCompleted)
	v, _ := e.View("R.2")
	if v.State != StateCancelled || v.Cause != CauseStop || v.Attempts != 0 || calls != 0 {
		t.Fatalf("%+v calls %d", v, calls)
	}
	if tr := coreTestApply(t, e, Event{Type: EventRelease, Root: "R"}); len(tr.SettledRoots) != 0 || len(tr.Notices) != 0 {
		t.Fatal(tr)
	}
	e = coreTestEngine(t, 4)
	tr := coreTestSubmit(t, e, "S", coreTestBatch(ModeParallel, 0,
		logicTestTask("a"), logicTestTaskIf("cd", logicTestStrptr("always()"), "a")))
	token := tr.Commands[0].Token
	coreTestApply(t, e, Event{Type: EventDeadlineExpired, Node: "S.1", Token: token})
	coreTestFinish(t, e, "S.1", StateCompleted)
	v, _ = e.View("S.2")
	if v.State != StateStarting || v.Attempts != 1 {
		t.Fatal(v)
	}
	coreTestFinish(t, e, "S.2", StateCompleted)
	if s, _ := e.View("S"); s.State != StateFailed {
		t.Fatal(s)
	}
}

// S4 ClosureAndFairness: transitive skips, diamond/reverse-chain closure in
// the same transition while capacity is exhausted, a decided-true leaf
// started at a freed slot then rejected for capacity and re-admitted via
// CapacityAvailable with no re-evaluation, zero tokens for false/unresolved
// leaves, and an all-skipped group settling with zero capacity.
func TestCoreDecideClosureCapacityAndAllSkipped(t *testing.T) {
	e := coreTestEngine(t, 1)
	coreTestSubmit(t, e, "S", coreTestBatch(ModeParallel, 0, coreTestTask("")))
	var calls int
	e.decisions = &decisionInstrument{observe: func(ID, logic.Outcome, string) { calls++ }}
	tr := coreTestSubmit(t, e, "R", coreTestBatch(ModeParallel, 0,
		logicTestTask("c", "b"), logicTestTask("b", "a"),
		logicTestTaskIf("d", logicTestStrptr("always()"), "b", "c"),
		logicTestTaskIf("a", logicTestStrptr("false"))))
	if len(tr.Commands) != 0 {
		t.Fatal(tr.Commands)
	}
	for _, id := range []ID{"R.1", "R.2"} {
		v, _ := e.View(id)
		if v.State != StateSkipped || v.Outcome.Code != reasonNeedsNotSuccessful || v.Attempts != 0 {
			t.Fatal(v)
		}
	}
	if v, _ := e.View("R.3"); v.State != StatePending || v.Attempts != 0 {
		t.Fatal(v)
	}
	if v, _ := e.View("R.4"); v.State != StateSkipped || v.Outcome.Code != reasonConditionFalse || v.Attempts != 0 {
		t.Fatal(v)
	}
	if calls != 4 {
		t.Fatalf("calls %d", calls)
	}
	coreTestFinish(t, e, "S.1", StateCompleted)
	if v, _ := e.View("R.3"); v.State != StateStarting || v.Attempts != 1 {
		t.Fatal(v)
	}
	coreTestSubmit(t, e, "V", coreTestBatch(ModeParallel, 0, coreTestTask("v")))
	token := e.nodes["R.3"].view.Token
	tr = coreTestApply(t, e, Event{Type: EventStartRejected, Node: "R.3", Token: token, Reason: RejectCapacity})
	// The rejection frees the slot, so the admit immediately starts the next
	// eligible root V.1 (a distinct group, so the default-group block latch
	// cannot hold it); R.3 stays pending until a default-group wakeup. The
	// capacity-rejected decision stays latched true with no re-evaluation.
	if len(tr.Commands) != 1 || tr.Commands[0].Node != "V.1" {
		t.Fatal(tr.Commands)
	}
	if v, _ := e.View("R.3"); v.State != StatePending || v.Attempts != 1 || v.Outcome.State != "" || v.Outcome.Code != "" {
		t.Fatal(v)
	}
	if calls != 4 {
		t.Fatalf("reevaluated on capacity rejection: calls %d", calls)
	}
	tr = coreTestApply(t, e, Event{Type: EventCapacityAvailable, Group: ""})
	if len(tr.Commands) != 0 {
		t.Fatal(tr.Commands)
	}
	if v, _ := e.View("R.3"); v.State != StatePending || v.Attempts != 1 || calls != 4 {
		t.Fatalf("%+v calls %d", v, calls)
	}
	// Finishing V.1 frees the slot on that same EventSettled Apply, so admit
	// immediately starts R.3 (its capacity-rejected decision stays latched
	// true with no re-evaluation), as a real start.
	tr = coreTestFinish(t, e, "V.1", StateCompleted)
	if len(tr.Commands) != 1 || tr.Commands[0].Type != CommandStartLeaf || tr.Commands[0].Node != "R.3" {
		t.Fatal(tr.Commands)
	}
	if v, _ := e.View("R.3"); v.State != StateStarting || v.Attempts != 2 || calls != 4 {
		t.Fatalf("%+v calls %d", v, calls)
	}
	coreTestFinish(t, e, "R.3", StateCompleted)
	if b, _ := e.View("R"); b.State != StateCompleted {
		t.Fatal(b)
	}
	e = coreTestEngine(t, 1)
	coreTestSubmit(t, e, "U", coreTestBatch(ModeParallel, 0, coreTestTask("")))
	tr = coreTestSubmit(t, e, "T", coreTestBatch(ModeParallel, 0,
		coreTestBatch(ModeParallel, 0,
			logicTestTaskIf("a", logicTestStrptr("false")),
			logicTestTask("b", "a"))))
	if len(tr.Commands) != 0 {
		t.Fatal(tr.Commands)
	}
	if len(tr.SettledRoots) != 1 || tr.SettledRoots[0].State != StateCompleted {
		t.Fatal(tr.SettledRoots)
	}
	if g, _ := e.View("T.1"); g.State != StateCompleted {
		t.Fatal(g)
	}
	snap, _ := e.Snapshot("T.1")
	if snap.Counts.Skipped != 2 || snap.Counts.Completed != 0 || snap.Counts.Failed != 0 || snap.Counts.Cancelled != 0 {
		t.Fatal(snap.Counts)
	}
	if u, _ := e.View("U.1"); !u.State.Active() {
		t.Fatal(u)
	}

	// Fairness: two logic roots whose leaves are all decided true rotate
	// across transitions under a single slot. B is queued behind A but is
	// simultaneously eligible: finishing A.1 admits B.1 (root rotation, not
	// serial completion), then A.2, then B.2; A settles on A.2's transition.
	{
		e := coreTestEngine(t, 1)
		var starts []ID
		trA := coreTestSubmit(t, e, "A", coreTestBatch(ModeParallel, 0,
			logicTestTaskIf("a1", logicTestStrptr("true")), logicTestTaskIf("a2", logicTestStrptr("true"))))
		trB := coreTestSubmit(t, e, "B", coreTestBatch(ModeParallel, 0,
			logicTestTaskIf("b1", logicTestStrptr("true")), logicTestTaskIf("b2", logicTestStrptr("true"))))
		if e.logicLive[0].view.ID != "A" || e.logicLive[1].view.ID != "B" {
			t.Fatalf("logic queue %v %v", e.logicLive[0].view.ID, e.logicLive[1].view.ID)
		}
		if len(trB.Commands) != 0 || len(trA.Commands) != 1 || trA.Commands[0].Type != CommandStartLeaf || trA.Commands[0].Node != "A.1" {
			t.Fatal(trA.Commands, trB.Commands)
		}
		starts = append(starts, trA.Commands[0].Node)
		for _, step := range []struct{ fin, next, settled ID }{
			{"A.1", "B.1", ""}, {"B.1", "A.2", ""}, {"A.2", "B.2", "A"}, {"B.2", "", "B"},
		} {
			tr := coreTestFinish(t, e, step.fin, StateCompleted)
			if len(tr.Commands) > 0 && (len(tr.Commands) != 1 || tr.Commands[0].Type != CommandStartLeaf || tr.Commands[0].Node != step.next) {
				t.Fatal(tr.Commands)
			}
			if step.next != "" {
				starts = append(starts, tr.Commands[0].Node)
			}
			if step.settled != "" && (len(tr.SettledRoots) != 1 || tr.SettledRoots[0].Root != step.settled || tr.SettledRoots[0].State != StateCompleted) {
				t.Fatal(tr.SettledRoots)
			}
			if step.settled == "" && len(tr.SettledRoots) != 0 {
				t.Fatal(tr.SettledRoots)
			}
		}
		if !reflect.DeepEqual(starts, []ID{"A.1", "B.1", "A.2", "B.2"}) {
			t.Fatal(starts)
		}
		if len(e.logicLive) != 0 {
			t.Fatal(e.logicLive)
		}
	}
}

// S5 DecisionError: an evaluation failure is a terminal failed unstarted leaf
// with no attempt and no dispatch; consumers of the failure still decide.
// The failure is the evaluator's own typed work-limit error under the test
// instrument's per-evaluation budget: cd (needs the 10-byte "aaaaaaaaaa")
// charges len("aaaaaaaaaa") in the pending phase, so budget 6 (its implicit
// needs-only program would need 20) exhausts before any need is resolved,
// after both needs are terminal. The consumer f (needs cd, if "failure()")
// charges exactly 2 + 1 + 2 = 5 (pending bytes, call node, statuses key),
// so it evaluates under the same budget, sees cd failed and dispatches.
func TestCoreDecideEvaluationErrorNoDispatch(t *testing.T) {
	e := coreTestEngine(t, 4)
	coreTestSubmit(t, e, "R", coreTestBatch(ModeParallel, 0,
		logicTestTask("a"), logicTestTask("aaaaaaaaaa"),
		logicTestTask("cd", "a", "aaaaaaaaaa"),
		logicTestTaskIf("f", logicTestStrptr("failure()"), "cd")))
	e.decisions = &decisionInstrument{budget: 6}
	coreTestFinish(t, e, "R.2", StateCompleted)
	tr := coreTestFinish(t, e, "R.1", StateCompleted)
	if len(tr.Commands) != 1 || tr.Commands[0].Node != "R.4" {
		t.Fatal(tr.Commands)
	}
	v, _ := e.View("R.3")
	if v.State != StateFailed || v.Attempts != 0 || v.Outcome.Code != codeConditionError || v.Outcome.State != StateFailed {
		t.Fatal(v)
	}
	coreTestFinish(t, e, "R.4", StateCompleted)
	if b, _ := e.View("R"); b.State != StateFailed {
		t.Fatal(b)
	}
}

// B1 BoundedPureDecision: the engine's decision error is the evaluator's own
// per-evaluation work budget at exactly limit-1/limit/limit+1, not a separate
// surrogate counter. cd is needs a with if "true": a hasStatus-free expression
// under the implicit guard, so its compiled Program charges len("a") once in
// the pending phase, len("a") again in the implicit guard, and 1 for the bool
// node (eval.go: charge(1) per visited AST node) — total work 3. Budget 2
// exhausts on the bool node and is a terminal failed unstarted leaf; budget 3
// and 4 are Ready with one evaluation (one observe call) each. Pending leaves
// are never evaluated: only a's completion (then cd's needs becoming
// terminal) triggers cd's single evaluation.
func TestCoreDecideWorkBudgetLimits(t *testing.T) {
	cases := []struct {
		budget int
		ready  bool
		calls  int
	}{
		{2, false, 1},
		{3, true, 1},
		{4, true, 1},
	}
	for _, tc := range cases {
		e := coreTestEngine(t, 4)
		coreTestSubmit(t, e, "R", coreTestBatch(ModeParallel, 0,
			logicTestTask("a"), logicTestTaskIf("cd", logicTestStrptr("true"), "a")))
		var calls int
		e.decisions = &decisionInstrument{budget: tc.budget, observe: func(ID, logic.Outcome, string) { calls++ }}
		coreTestFinish(t, e, "R.1", StateCompleted)
		v, _ := e.View("R.2")
		if tc.ready {
			if v.State != StateStarting || v.Attempts != 1 || calls != tc.calls {
				t.Fatalf("budget %d: %+v calls %d", tc.budget, v, calls)
			}
			coreTestFinish(t, e, "R.2", StateCompleted)
			if b, _ := e.View("R"); b.State != StateCompleted {
				t.Fatal(b)
			}
		} else {
			if v.State != StateFailed || v.Attempts != 0 || v.Outcome.Code != codeConditionError || calls != tc.calls {
				t.Fatalf("budget %d: %+v calls %d", tc.budget, v, calls)
			}
			if b, _ := e.View("R"); b.State != StateFailed {
				t.Fatal(b)
			}
		}
	}
}
