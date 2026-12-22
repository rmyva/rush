package jobbatch

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
)

func TestContractStatePredicates(t *testing.T) {
	cases := []struct {
		s                        State
		terminal, active, report bool
	}{
		{StatePending, false, false, false},
		{StateStarting, false, true, false},
		{StateRunning, false, true, false},
		{StateCancelling, false, true, false},
		{StateCompleted, true, false, true},
		{StateFailed, true, false, true},
		{StateCancelled, true, false, true},
		{StateTimedOut, true, false, true},
		{StateInterrupted, true, false, true},
		{StateSkipped, true, false, false},
		{State(""), false, false, false},
		{State("bogus"), false, false, false},
	}
	for _, c := range cases {
		if got := c.s.Terminal(); got != c.terminal {
			t.Errorf("%q.Terminal() = %v, want %v", c.s, got, c.terminal)
		}
		if got := c.s.Active(); got != c.active {
			t.Errorf("%q.Active() = %v, want %v", c.s, got, c.active)
		}
		if got := c.s.Reportable(); got != c.report {
			t.Errorf("%q.Reportable() = %v, want %v", c.s, got, c.report)
		}
	}
}

func TestContractCodeAndRefGrammar(t *testing.T) {
	validCodes := []string{"", "exit_3", "a.b-c_d", strings.Repeat("x", MaxCodeBytes)}
	for _, c := range validCodes {
		if !ValidCode(c) {
			t.Errorf("ValidCode(%q) = false", c)
		}
	}
	invalidCodes := []string{"Exit", "a b", "é", "a/b", "a:b", strings.Repeat("x", MaxCodeBytes+1)}
	for _, c := range invalidCodes {
		if ValidCode(c) {
			t.Errorf("ValidCode(%q) = true", c)
		}
	}
	validRefs := []string{"", "r-1", "A.b:c_d", strings.Repeat("R", MaxRefBytes)}
	for _, r := range validRefs {
		if !ValidRef(r) {
			t.Errorf("ValidRef(%q) = false", r)
		}
	}
	invalidRefs := []string{"a b", "a/b", "é", strings.Repeat("R", MaxRefBytes+1)}
	for _, r := range invalidRefs {
		if ValidRef(r) {
			t.Errorf("ValidRef(%q) = true", r)
		}
	}
}

func TestContractReservedCodes(t *testing.T) {
	reserved := []string{
		CodeStartFailed, CodeStartNilExecution, CodeStartPanic,
		CodeExecutorInvalidState, CodeInvalid, CodeStopFailed, CodeStopPanic,
		CodeStopTimeout, CodeDisposeFailed, CodeDisposePanic,
		CodeDisposeTimeout, CodeDisposePending,
	}
	if len(reserved) != 12 {
		t.Fatalf("reserved set has %d entries, want 12", len(reserved))
	}
	for _, c := range reserved {
		if !ReservedCode(c) || !ValidCode(c) {
			t.Errorf("code %q: reserved=%v valid=%v", c, ReservedCode(c), ValidCode(c))
		}
	}
	for _, c := range []string{"", "exit_1", "missing_program"} {
		if ReservedCode(c) {
			t.Errorf("ReservedCode(%q) = true", c)
		}
	}
}

func TestContractErrorCarriers(t *testing.T) {
	d := error(&DisposeError{Failures: []DisposeFailure{{Node: "r.1", Token: 3, Code: CodeDisposeTimeout}}})
	if !errors.Is(d, ErrDispose) {
		t.Error("DisposeError does not match ErrDispose")
	}
	if want := "r.1#3 dispose_timeout"; !strings.Contains(d.Error(), want) {
		t.Errorf("DisposeError text %q lacks %q", d.Error(), want)
	}
	c := error(&CloseTimeoutError{Nodes: []ID{"r.1", "r.2"}})
	if !errors.Is(c, ErrCloseTimeout) {
		t.Error("CloseTimeoutError does not match ErrCloseTimeout")
	}
	if want := "r.1, r.2"; !strings.Contains(c.Error(), want) {
		t.Errorf("CloseTimeoutError text %q lacks %q", c.Error(), want)
	}
	if errors.Is(d, ErrCloseTimeout) || errors.Is(c, ErrDispose) {
		t.Error("carriers match each other's sentinel")
	}
}

func TestContractJSONTagsAreSnakeCase(t *testing.T) {
	b, err := json.Marshal(NodeView{ID: "r", Root: "r", Kind: KindBatch, State: StateTimedOut})
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{`"id"`, `"root"`, `"ordinal"`, `"kind"`, `"outcome"`, `"state":"timed_out"`} {
		if !strings.Contains(string(b), key) {
			t.Errorf("NodeView JSON %s lacks %s", b, key)
		}
	}
	lb, err := json.Marshal(Limits{MaxConcurrent: 2, ByGroup: map[string]int{"a": 1}, MaxDepth: 3, MaxNodes: 4})
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{`"max_concurrent":2`, `"by_group":{"a":1}`, `"max_depth":3`, `"max_nodes":4`} {
		if !strings.Contains(string(lb), key) {
			t.Errorf("Limits JSON %s lacks %s", lb, key)
		}
	}
}

func coreTestNoticeIDs(tr Transition) []ID {
	var ids []ID
	for _, n := range tr.Notices {
		ids = append(ids, n.Node)
	}
	return ids
}

func coreTestWantNotices(t *testing.T, tr Transition, want ...ID) {
	t.Helper()
	if !reflect.DeepEqual(coreTestNoticeIDs(tr), want) {
		t.Fatalf("notices %v want %v", coreTestNoticeIDs(tr), want)
	}
}

func TestCoreNoticeSingleTaskAndChain(t *testing.T) {
	for _, chain := range []bool{false, true} {
		e := coreTestEngine(t, 1)
		child := coreTestTask("")
		id := ID("R.1")
		if chain {
			child = coreTestBatch(ModeParallel, 0, child)
			id = "R.1.1"
		}
		coreTestSubmit(t, e, "R", coreTestBatch(ModeParallel, 0, child))
		if len(e.logicLive) != 0 {
			t.Fatal("legacy root queued for decisions")
		}
		tr := coreTestFinish(t, e, id, StateCompleted)
		coreTestWantNotices(t, tr, "R")
	}
}

func TestCoreNoticeNestedMultiChildAndAdd(t *testing.T) {
	for _, add := range []bool{false, true} {
		e := coreTestEngine(t, 3)
		coreTestSubmit(t, e, "R", coreTestBatch(ModeParallel, 0, coreTestBatch(ModeParallel, 0, coreTestTask(""), coreTestTask(""))))
		if add {
			coreTestApply(t, e, Event{Type: EventAdd, Parent: "R", Items: []Spec{coreTestTask("")}})
		}
		coreTestWantNotices(t, coreTestFinish(t, e, "R.1.1", StateCompleted), "R.1.1")
		tr := coreTestFinish(t, e, "R.1.2", StateCompleted)
		if add {
			coreTestWantNotices(t, tr, "R.1.2", "R.1")
			coreTestWantNotices(t, coreTestFinish(t, e, "R.2", StateCompleted), "R.2", "R")
		} else {
			coreTestWantNotices(t, tr, "R.1.2", "R")
		}
	}
	e := coreTestEngine(t, 1)
	coreTestSubmit(t, e, "R", coreTestBatch(ModeParallel, 0, coreTestTask("")))
	coreTestApply(t, e, Event{Type: EventAdd, Parent: "R", Items: []Spec{coreTestTask("")}})
	coreTestWantNotices(t, coreTestFinish(t, e, "R.1", StateCompleted), "R.1")
	coreTestWantNotices(t, coreTestFinish(t, e, "R.2", StateCompleted), "R.2", "R")
}

func TestCoreNoticeRootStopPreservesOwnCause(t *testing.T) {
	e := coreTestEngine(t, 1)
	coreTestSubmit(t, e, "R", coreTestBatch(ModeParallel, 0, coreTestTask("")))
	coreTestApply(t, e, Event{Type: EventStopRequested, Node: "R"})
	tr := coreTestFinish(t, e, "R.1", StateCompleted)
	coreTestWantNotices(t, tr, "R")
	if tr.Notices[0].State != StateCancelled || tr.Notices[0].Cause != CauseStop {
		t.Fatal(tr.Notices)
	}
	v, _ := e.View("R.1")
	if v.Outcome.State != StateCompleted {
		t.Fatal(v)
	}
}

func TestCoreNoticeSkippedCancelledAndAllSuppression(t *testing.T) {
	e := coreTestEngine(t, 1)
	coreTestSubmit(t, e, "R", coreTestBatch(ModeSequential, 0, coreTestTask(""), coreTestBatch(ModeParallel, 0, coreTestTask(""))))
	tr := coreTestFinish(t, e, "R.1", StateFailed)
	coreTestWantNotices(t, tr, "R.1", "R.2", "R")
	if tr.Notices[1].State != StateSkipped {
		t.Fatal(tr.Notices)
	}
	e = coreTestEngine(t, 1)
	s := coreTestBatch(ModeParallel, 0, coreTestTask(""), coreTestBatch(ModeParallel, 0, coreTestTask("")))
	s.Batch.Notify = NotifyAll
	coreTestSubmit(t, e, "R", s)
	tr = coreTestApply(t, e, Event{Type: EventStopRequested, Node: "R"})
	if len(tr.Notices) != 0 {
		t.Fatal(tr)
	}
	tr = coreTestFinish(t, e, "R.1", StateCompleted)
	coreTestWantNotices(t, tr, "R")
	if tr.Notices[0].Counts.Cancelled != 2 {
		t.Fatal(tr)
	}
}

// Immediate skip projection: a decision skip becomes a selected notice in
// the same transition that produced the terminal fact.
func TestCoreNoticeImmediateSkipProjection(t *testing.T) {
	e := coreTestEngine(t, 4)
	coreTestSubmit(t, e, "R", coreTestBatch(ModeParallel, 0,
		coreTestTask(""), logicTestTask("g"), logicTestTask("cd", "g")))
	coreTestWantNotices(t, coreTestFinish(t, e, "R.1", StateCompleted), "R.1")
	tr := coreTestFinish(t, e, "R.2", StateFailed)
	coreTestWantNotices(t, tr, "R.2", "R.3", "R")
	if tr.Notices[1].State != StateSkipped || tr.Notices[1].Cause != CauseNone {
		t.Fatal(tr.Notices)
	}
	if tr.Notices[2].State != StateFailed || tr.Notices[2].Counts.Skipped != 1 || tr.Notices[2].Counts.Completed != 1 || tr.Notices[2].Counts.Failed != 1 {
		t.Fatal(tr.Notices)
	}
}

// G3 LegacyNoticeProjection: exact selected notices (kind, state, cause and
// counts) from the same literal legacy_batch fixtures; runLegacyTrace asserts
// the full notice slice per transition, including suppression.

func TestLegacyNoticeProjectionEachAllAncestry(t *testing.T) {
	runLegacyTrace(t, "notice_each.json")
}

func TestLegacyNoticeProjectionSoleChildAndUnannotated(t *testing.T) {
	runLegacyTrace(t, "notice_sole.json")
}

func TestLegacyNoticeProjectionStopAckRootDone(t *testing.T) {
	runLegacyTrace(t, "notice_ack.json")
}

// RC-G3/seq: adding empty structural children emits two empty-batch notices
// with zero leaf counts; root completion counts only one actual leaf.
func TestLegacyNoticeProjectionEmptyDecisionSequence(t *testing.T) {
	runLegacyTrace(t, "seq.json")
}

// A success publishes every declared value or fails output_contract, which
// continue_on_error never covers; a tolerated failure publishes nothing.
// Fails if the engine stops validating the adapter facts, lets tolerance cover
// a broken contract, or publishes for a failed producer.
func TestCoreOutputContract(t *testing.T) {
	const declared = `{"kind":{"source":"resource_type","type":"string"}}`
	for _, tc := range []struct {
		name, facts, code, published string
		reported, producer, consumer State
	}{
		{"published", `{"resource_type":""}`, "", `{"kind":""}`, StateCompleted, StateCompleted, StateStarting},
		{"missing", "", "output_contract", "", StateCompleted, StateFailed, StateSkipped},
		{"tolerated", `{"resource_type":""}`, "", "", StateFailed, StateCompleted, StateSkipped},
	} {
		t.Run(tc.name, func(t *testing.T) {
			producer, err := LogicLeaf("p", "")
			if err != nil {
				t.Fatal(err)
			}
			producer.Task.Outputs, producer.Task.ContinueOnError = declared, true
			consumer, err := LogicLeaf("c", "needs.p.outputs.kind == ''", "p")
			if err != nil {
				t.Fatal(err)
			}
			e := coreTestEngine(t, 2)
			coreTestSubmit(t, e, "R", coreTestBatch(ModeParallel, 0, producer, consumer))
			v, _ := e.View("R.1")
			coreTestApply(t, e, Event{Type: EventStarted, Node: "R.1", Token: v.Token})
			tr := coreTestApply(t, e, Event{
				Type: EventSettled, Node: "R.1", Token: v.Token,
				Result: Result{State: tc.reported, Facts: tc.facts},
			})
			got, _ := e.View("R.1")
			next, _ := e.View("R.2")
			if got.State != tc.producer || got.Outcome.Code != tc.code || next.State != tc.consumer {
				t.Fatalf("producer %s code=%q consumer %s", got.State, got.Outcome.Code, next.State)
			}
			if tr.Event.Result.Facts != tc.published {
				t.Fatalf("published %q, want %q", tr.Event.Result.Facts, tc.published)
			}
		})
	}
}

// The engine reads a leaf's env for its predicate and hands none of it to the
// executor; a typed submit cannot declare an env nothing reads, or put a root
// env on a nested batch. Fails if build stops stripping TaskSpec.Env (the
// launch carries it) or if declareValues stops requiring a predicate.
func TestCoreEnvStaysInThePredicate(t *testing.T) {
	leaf, err := LogicLeaf("a", "env.who == 'leaf' && env.where == 'root'")
	if err != nil {
		t.Fatal(err)
	}
	other, err := LogicLeaf("b", "env.who == 'leaf'")
	if err != nil {
		t.Fatal(err)
	}
	leaf.Task.Env = `{"who":"leaf"}`
	spec := coreTestBatch(ModeParallel, 0, leaf, other)
	spec.Batch.Env = `{"where":"root","who":"root"}`
	tr := coreTestSubmit(t, coreTestEngine(t, 2), "R", spec)
	launched := 0
	for _, c := range tr.Commands {
		if c.Type != CommandStartLeaf {
			continue
		}
		launched++
		if c.Launch.ID != "R.1" || c.Launch.Task.Env != "" {
			t.Fatalf("launch %s env %q", c.Launch.ID, c.Launch.Task.Env)
		}
	}
	if launched != 1 || leaf.Task.Env == "" {
		t.Fatalf("launched %d, caller env %q", launched, leaf.Task.Env)
	}
	stored := map[ID]string{}
	for _, d := range tr.Logic.Definitions {
		stored[d.Node] = d.Env
	}
	if stored["R"] != spec.Batch.Env || stored["R.1"] != leaf.Task.Env || stored["R.2"] != "" {
		t.Fatalf("definitions %v", stored)
	}

	unread := coreTestTask("")
	unread.Task.Env = `{"a":"b"}`
	nested := coreTestBatch(ModeParallel, 0, coreTestTask(""))
	nested.Batch.Env = `{"a":"b"}`
	for code, item := range map[string]Spec{"env_without_if": unread, "invalid_placement": nested} {
		_, err := coreTestEngine(t, 2).Apply(Event{Type: EventSubmit, Root: "R", Spec: coreTestBatch(ModeParallel, 0, item)})
		if err == nil || !strings.Contains(err.Error(), code) {
			t.Fatalf("want %s, got %v", code, err)
		}
	}
}
