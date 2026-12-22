package jobbatch

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestCoreE9LimitsViewsAndFullLaunch(t *testing.T) {
	limits := Limits{MaxConcurrent: 3, ByGroup: map[string]int{"g": 1}, MaxDepth: 6, MaxNodes: 20}
	e, err := NewEngine(limits)
	if err != nil {
		t.Fatal(err)
	}
	limits.ByGroup["g"] = 3
	task := coreTestTask("g")
	task.Task.Payload = json.RawMessage(`{"sentinel":"payload"}`)
	task.Task.Timeout = time.Second
	tr := coreTestSubmit(t, e, "R", coreTestBatch(ModeParallel, 0, coreTestBatch(ModeParallel, 0, task, coreTestTask("g"))))
	if len(tr.Commands) != 1 {
		t.Fatal(tr)
	}
	launch := tr.Commands[0].Launch
	if launch.ID != "R.1.1" || launch.Token != tr.Commands[0].Token || launch.Task.Kind != "controlled" || launch.Task.Group != "g" || launch.Task.Timeout != time.Second || string(launch.Task.Payload) != string(task.Task.Payload) {
		t.Fatal(launch)
	}
	snapshot, ok := e.Snapshot("R.1")
	if !ok || len(snapshot.Descendants) != 2 || snapshot.Descendants[0].ID != "R.1.1" {
		t.Fatal(snapshot)
	}
	snapshot.Descendants[0].State = StateFailed
	v, _ := e.View("R.1.1")
	if v.State != StateStarting {
		t.Fatal(v)
	}
	data, err := json.Marshal(struct {
		Changed []NodeView
		Notices []Notice
	}{tr.Changed, tr.Notices})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "payload") {
		t.Fatal(string(data))
	}
	if _, ok = e.Snapshot("R.1.1"); ok {
		t.Fatal("task snapshot")
	}
}

func TestCoreValidationForbiddenFieldsAndCodes(t *testing.T) {
	e := coreTestEngine(t, 1)
	tr := coreTestSubmit(t, e, "R", coreTestBatch(ModeParallel, 0, coreTestTask("")))
	token := tr.Commands[0].Token
	for _, ev := range []Event{
		{Type: EventCapacityAvailable, Ref: "x"},
		{Type: EventHostClosing, Token: 1},
		{Type: EventStarted, Node: "R.1", Token: token, Group: "g"},
		{Type: EventStopRequested, Node: "R.1", Result: Result{Details: json.RawMessage{}}},
		{Type: EventStartRejected, Node: "R.1", Token: token, Reason: RejectCapacity, Code: "x"},
		{Type: EventStartRejected, Node: "R.1", Token: token, Reason: RejectFailure},
		{Type: EventStartRejected, Node: "R.1", Token: token, Reason: RejectFailure, Code: CodeStopFailed},
		{Type: EventStartRejected, Node: "R.1", Token: token, Reason: RejectFailure, Code: "PRIVATE/value"},
		{Type: EventSettled, Node: "R.1", Token: token, Result: Result{State: StateCompleted}},
	} {
		coreTestReject(t, e, ev, ErrInvalidEvent)
	}
	coreTestApply(t, e, Event{Type: EventStarted, Node: "R.1", Token: token})
	for _, result := range []Result{{State: StateSkipped}, {State: StateCompleted, Code: CodeStartFailed}, {State: StateFailed, Code: "BAD"}} {
		coreTestReject(t, e, Event{Type: EventSettled, Node: "R.1", Token: token, Result: result}, ErrInvalidEvent)
	}
	coreTestFinish(t, e, "R.1", StateCompleted)
	coreTestReject(t, e, Event{Type: EventSettled, Node: "R.1", Token: token, Result: Result{State: StateFailed}}, ErrTerminal)
	coreTestApply(t, e, Event{Type: EventRelease, Root: "R"})
	if _, ok := e.View("R.1"); ok {
		t.Fatal("released view")
	}
	coreTestReject(t, e, Event{Type: EventRelease, Root: "R"}, ErrReleased)
	coreTestReject(t, e, Event{Type: EventSubmit, Root: "R", Spec: coreTestBatch(ModeParallel, 0)}, ErrDuplicateRoot)
}

func TestCoreValidationSpecsAndLimits(t *testing.T) {
	for _, limits := range []Limits{{}, {MaxConcurrent: 1, MaxDepth: 1, MaxNodes: 1, ByGroup: map[string]int{"": 0}}} {
		if _, err := NewEngine(limits); err == nil {
			t.Fatal("limits accepted")
		}
	}
	e := coreTestEngine(t, 1)
	for _, s := range []Spec{{}, {Task: &TaskSpec{Kind: "x"}, Batch: &BatchSpec{Mode: ModeParallel}}, coreTestBatch("", 0), coreTestBatch(ModeSequential, 2), coreTestBatch(ModeParallel, -1)} {
		coreTestReject(t, e, Event{Type: EventSubmit, Root: "X", Spec: s}, ErrInvalidSpec)
	}
	for _, id := range []ID{"", "a.b"} {
		coreTestReject(t, e, Event{Type: EventSubmit, Root: id, Spec: coreTestBatch(ModeParallel, 0)}, ErrInvalidSpec)
	}
}

func toleratedTestTask(spec Spec) Spec {
	spec.Task.ContinueOnError = true
	return spec
}

// S6 TolerateOnlyOrdinaryFailure: only an unforced executor failure settles
// completed, for dependents too; the outcome stays the executor's.
func TestEngineToleratesOnlyOrdinaryFailure(t *testing.T) {
	failed := func(code string) Result { return Result{State: StateFailed, Code: code} }
	cases := []struct {
		name   string
		result Result
		off    bool
		before EventType
		want   State
	}{
		{name: "ordinary", result: failed("exit_1"), want: StateCompleted},
		{name: "no code", result: failed(""), want: StateCompleted},
		{name: "not declared", result: failed("exit_1"), off: true, want: StateFailed},
		{name: "stop", result: failed("exit_1"), before: EventStopRequested, want: StateCancelled},
		{name: "deadline", result: failed("exit_1"), before: EventDeadlineExpired, want: StateTimedOut},
		{name: "host closing", result: failed("exit_1"), before: EventHostClosing, want: StateInterrupted},
		{name: "reported timeout", result: Result{State: StateTimedOut}, want: StateTimedOut},
		{name: "reported interrupted", result: Result{State: StateInterrupted}, want: StateInterrupted},
		{name: "reported cancelled", result: Result{State: StateCancelled}, want: StateCancelled},
		{name: "host fault", result: Result{State: StateFailed, Fault: true}, want: StateFailed},
		{name: "child stopped", result: failed("stopped"), want: StateFailed},
		{name: "panic", result: failed("tool_panic"), want: StateFailed},
		{name: "invalid code", result: failed(CodeInvalid), want: StateFailed},
		{name: "invalid state", result: failed(CodeExecutorInvalidState), want: StateFailed},
		{name: "unknown effect", result: failed(CodeEffectUnknown), want: StateFailed},
		{name: "bad payload", result: failed("bad_payload"), want: StateFailed},
		{name: "unknown kind", result: failed("unknown_kind"), want: StateFailed},
		{name: "tool unavailable", result: failed("tool_unavailable"), want: StateFailed},
		{name: "binding unavailable", result: failed("binding_unavailable"), want: StateFailed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := coreTestEngine(t, 4)
			producer := logicTestTask("a")
			producer.Task.ContinueOnError = !tc.off
			tr := coreTestSubmit(t, e, "R", coreTestBatch(ModeParallel, 0, producer,
				logicTestTask("s", "a"), logicTestTaskIf("f", logicTestStrptr("failure()"), "a")))
			token := tr.Commands[0].Token
			coreTestApply(t, e, Event{Type: EventStarted, Node: "R.1", Token: token})
			switch tc.before {
			case EventStopRequested:
				coreTestApply(t, e, Event{Type: tc.before, Node: "R.1"})
			case EventDeadlineExpired:
				coreTestApply(t, e, Event{Type: tc.before, Node: "R.1", Token: token})
			case EventHostClosing:
				coreTestApply(t, e, Event{Type: tc.before})
			}
			coreTestApply(t, e, Event{Type: EventSettled, Node: "R.1", Token: token, Result: tc.result})
			a, _ := e.View("R.1")
			if a.State != tc.want || a.Outcome.State != tc.result.State || a.Outcome.Code != tc.result.Code {
				t.Fatalf("producer %+v, want state %s over outcome %+v", a, tc.want, tc.result)
			}
			if got := Tolerated(a.State, a.Outcome.State); got != (tc.want == StateCompleted) {
				t.Fatalf("Tolerated = %v for %+v", got, a)
			}
			s, _ := e.View("R.2")
			f, _ := e.View("R.3")
			if tc.want == StateCompleted && (s.State != StateStarting || f.State != StateSkipped) {
				t.Fatalf("dependents of a covered failure: success %s, failure %s", s.State, f.State)
			}
			if tc.want != StateCompleted && s.State == StateStarting {
				t.Fatalf("success dependent started after %s", tc.want)
			}
		})
	}
}

// A covered failure stops no sequence and fails no nested or root result, and
// hides no unrelated failure.
func TestEngineToleratedFailureInAggregates(t *testing.T) {
	e := coreTestEngine(t, 4)
	coreTestSubmit(t, e, "R", coreTestBatch(ModeSequential, 0,
		coreTestBatch(ModeSequential, 0, toleratedTestTask(coreTestTask(""))), coreTestTask("")))
	coreTestFinish(t, e, "R.1.1", StateFailed)
	nested, _ := e.View("R.1")
	next, _ := e.View("R.2")
	if nested.State != StateCompleted || next.State != StateStarting {
		t.Fatalf("after a covered failure: nested %s, successor %s", nested.State, next.State)
	}
	tr := coreTestFinish(t, e, "R.2", StateCompleted)
	if len(tr.SettledRoots) != 1 || tr.SettledRoots[0].State != StateCompleted || tr.SettledRoots[0].Counts != (Counts{Completed: 2}) {
		t.Fatalf("root summary %+v", tr.SettledRoots)
	}

	coreTestSubmit(t, e, "M", coreTestBatch(ModeParallel, 0, toleratedTestTask(coreTestTask("")), coreTestTask("")))
	coreTestFinish(t, e, "M.1", StateFailed)
	tr = coreTestFinish(t, e, "M.2", StateFailed)
	if len(tr.SettledRoots) != 1 || tr.SettledRoots[0].State != StateFailed || tr.SettledRoots[0].Counts != (Counts{Completed: 1, Failed: 1}) {
		t.Fatalf("mixed root summary %+v", tr.SettledRoots)
	}
}

// An expired question times its leaf out, whether or not the leaf was still
// holding its unit; a late ordinary failure does not undo that.
func TestEngineExpiredQuestionIsNotTolerated(t *testing.T) {
	for _, parked := range []bool{true, false} {
		e := coreTestEngine(t, 1)
		tr := coreTestSubmit(t, e, "R", coreTestBatch(ModeParallel, 0, toleratedTestTask(coreTestTask(""))))
		token := tr.Commands[0].Token
		coreTestApply(t, e, Event{Type: EventStarted, Node: "R.1", Token: token})
		parkTestApply(t, e, parkTestEvent(EventParkPublished, "R.1", token, 1))
		if parked {
			parkTestApply(t, e, parkTestEvent(EventParkAcknowledged, "R.1", token, 1))
		}
		parkTestApply(t, e, parkTestEvent(EventQuestionExpired, "R.1", token, 1))
		if !parked {
			parkTestApply(t, e, Event{Type: EventSettled, Node: "R.1", Token: token, Result: Result{State: StateFailed}})
		}
		if v, _ := e.View("R.1"); v.State != StateTimedOut {
			t.Fatalf("parked=%v: %+v", parked, v)
		}
	}
}

// Without the declaration nothing changes on the wire or in the persisted
// records; with it the spec bytes and the definition record carry it.
func TestContinueOnErrorIsSerializedAndRecordedOnlyWhenDeclared(t *testing.T) {
	for _, tc := range []struct {
		value any
		want  string
	}{
		{coreTestTask("").Task, `{"kind":"controlled"}`},
		{toleratedTestTask(coreTestTask("")).Task, `{"kind":"controlled","continue_on_error":true}`},
		{Result{State: StateFailed, Fault: true}, `{"state":"failed"}`},
	} {
		if got, err := json.Marshal(tc.value); err != nil || string(got) != tc.want {
			t.Fatalf("got %s (%v), want %s", got, err, tc.want)
		}
	}
	e := coreTestEngine(t, 4)
	tr := coreTestSubmit(t, e, "R", coreTestBatch(ModeParallel, 0, coreTestTask("")))
	if tr.Logic.Delta || len(tr.Logic.Definitions) != 0 {
		t.Fatalf("legacy submit persists logic: %+v", tr.Logic)
	}
	tr = coreTestApply(t, e, Event{Type: EventAdd, Parent: "R", Items: []Spec{toleratedTestTask(coreTestTask(""))}})
	defs := tr.Logic.Definitions
	if !tr.Logic.Delta || len(defs) != 1 || defs[0].Node != "R.2" || !defs[0].ContinueOnError || defs[0].Name != "" || defs[0].HasIf || defs[0].Needs != nil {
		t.Fatalf("tolerant add: %+v", tr.Logic)
	}
}
