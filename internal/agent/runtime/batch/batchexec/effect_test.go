package batchexec

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/batchdispatch"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/stretchr/testify/require"
)

type fakeEffectState struct {
	op       resume.Operation
	state    string
	retries  int64
	result   *jobbatch.Result
	decision string
}

type fakeEffectLedger struct {
	mu             sync.Mutex
	ops            map[string]*fakeEffectState
	joins          map[string]resume.JoinRecord
	steps          map[string]resume.StepPlanRecord
	events         []string
	decisions      int
	unknownErr     error
	recordAttempts int
}

func newFakeEffectLedger() *fakeEffectLedger {
	return &fakeEffectLedger{
		ops:   make(map[string]*fakeEffectState),
		joins: make(map[string]resume.JoinRecord),
		steps: make(map[string]resume.StepPlanRecord),
	}
}

func (l *fakeEffectLedger) log(event string) { l.events = append(l.events, event) }

func (l *fakeEffectLedger) record(op resume.Operation) resume.EffectRecord {
	st := l.ops[effectOpKey(op)]
	rec := resume.EffectRecord{Operation: op, State: st.state, RetryCount: st.retries, DecisionID: st.decision}
	if st.result != nil {
		copied := *st.result
		rec.Result = &copied
	}
	return rec
}

func (l *fakeEffectLedger) PrepareEffect(_ context.Context, op resume.Operation) (resume.EffectRecord, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	key := effectOpKey(op)
	st, ok := l.ops[key]
	if !ok {
		l.ops[key] = &fakeEffectState{op: op, state: resume.EffectPrepared}
		l.log("prepare:new")
		return l.record(op), nil
	}
	if st.op.PlanDigest != op.PlanDigest || st.op.InputDigest != op.InputDigest || st.op.AdapterName != op.AdapterName || st.op.AdapterVersion != op.AdapterVersion || st.op.IdempotencyKey != op.IdempotencyKey || st.op.OwnerSessionID != op.OwnerSessionID {
		return resume.EffectRecord{}, resume.ErrEffectMismatch
	}
	l.log("prepare:" + st.state)
	return l.record(op), nil
}

func (l *fakeEffectLedger) DispatchEffect(_ context.Context, op resume.Operation) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	st, ok := l.ops[effectOpKey(op)]
	if !ok {
		return resume.ErrEffectNotPrepared
	}
	if st.state != resume.EffectPrepared {
		return resume.ErrEffectDispatched
	}
	st.state = resume.EffectDispatched
	l.log("dispatch")
	return nil
}

func (l *fakeEffectLedger) RecordEffect(_ context.Context, op resume.Operation, result jobbatch.Result) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.recordAttempts++
	st, ok := l.ops[effectOpKey(op)]
	if !ok {
		return resume.ErrEffectNotPrepared
	}
	switch st.state {
	case resume.EffectDispatched:
		st.state = resume.EffectRecorded
		st.result = &result
		l.log("record")
		return nil
	case resume.EffectRecorded:
		if st.result != nil && st.result.State == result.State && st.result.Code == result.Code && st.result.Summary == result.Summary {
			l.log("record:replay")
			return nil
		}
		return resume.ErrEffectResultConflict
	case resume.EffectUnknown:
		if st.retries == 0 {
			l.log("record:unknown-refused")
			return resume.ErrEffectUnknownOutcome
		}
		st.state = resume.EffectRecorded
		st.result = &result
		l.log("record:after-retry")
		return nil
	default:
		return resume.ErrEffectNotPrepared
	}
}

func (l *fakeEffectLedger) ReconcileEffect(_ context.Context, op resume.Operation, result jobbatch.Result) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	st, ok := l.ops[effectOpKey(op)]
	if !ok {
		return resume.ErrEffectNotPrepared
	}
	if st.op.PlanDigest != op.PlanDigest || st.op.InputDigest != op.InputDigest || st.op.AdapterName != op.AdapterName || st.op.AdapterVersion != op.AdapterVersion || st.op.IdempotencyKey != op.IdempotencyKey {
		return resume.ErrEffectMismatch
	}
	switch st.state {
	case resume.EffectDispatched, resume.EffectUnknown:
		st.state = resume.EffectRecorded
		st.result = &result
		l.log("reconcile")
		return nil
	case resume.EffectRecorded:
		if st.result != nil && st.result.State == result.State && st.result.Code == result.Code {
			l.log("reconcile:replay")
			return nil
		}
		return resume.ErrEffectResultConflict
	default:
		return resume.ErrEffectNotPrepared
	}
}

func (l *fakeEffectLedger) RetryEffect(_ context.Context, op resume.Operation) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	st, ok := l.ops[effectOpKey(op)]
	if !ok {
		return resume.ErrEffectNotPrepared
	}
	if st.op.PlanDigest != op.PlanDigest || st.op.InputDigest != op.InputDigest || st.op.AdapterName != op.AdapterName || st.op.AdapterVersion != op.AdapterVersion || st.op.IdempotencyKey != op.IdempotencyKey {
		return resume.ErrEffectMismatch
	}
	switch st.state {
	case resume.EffectDispatched, resume.EffectUnknown:
		if st.retries >= resume.MaxEffectRetries {
			return resume.ErrEffectRetryExhausted
		}
		st.retries++
		st.state = resume.EffectDispatched
		l.log("retry")
		return nil
	case resume.EffectRecorded:
		return resume.ErrEffectResultConflict
	default:
		return resume.ErrEffectNotPrepared
	}
}

func (l *fakeEffectLedger) RecordEffectUnknown(_ context.Context, op resume.Operation) (resume.EffectRecord, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.unknownErr != nil {
		return resume.EffectRecord{}, l.unknownErr
	}
	st, ok := l.ops[effectOpKey(op)]
	if !ok {
		return resume.EffectRecord{}, resume.ErrEffectNotPrepared
	}
	switch st.state {
	case resume.EffectDispatched, resume.EffectUnknown:
	case resume.EffectRecorded:
		return resume.EffectRecord{}, resume.ErrEffectResultConflict
	default:
		return resume.EffectRecord{}, resume.ErrEffectNotPrepared
	}
	st.state = resume.EffectUnknown
	if st.decision == "" {
		st.decision = "effect_unknown:" + effectOpKey(op)
		l.decisions++
		l.log("decision")
	} else {
		l.log("decision:replay")
	}
	return l.record(op), nil
}

func (l *fakeEffectLedger) RecordJoin(_ context.Context, join resume.Join) (resume.JoinRecord, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	key := joinKeyOf(join.JoinKey)
	if existing, ok := l.joins[key]; ok {
		if existing.RootID != join.RootID || existing.NodeID != join.NodeID ||
			existing.Token != join.Token || existing.CallPosition != join.CallPosition ||
			existing.ChildSessionID != join.ChildSessionID || existing.ChildRootID != join.ChildRootID ||
			existing.HistoryCursor != join.HistoryCursor {
			return resume.JoinRecord{}, resume.ErrJoinConflict
		}
		return existing, nil
	}
	rec := resume.JoinRecord{Join: join}
	l.joins[key] = rec
	l.log("join")
	return rec, nil
}

func (l *fakeEffectLedger) snapshot(op resume.Operation) fakeEffectState {
	l.mu.Lock()
	defer l.mu.Unlock()
	st := l.ops[effectOpKey(op)]
	if st == nil {
		return fakeEffectState{}
	}
	return *st
}

func (l *fakeEffectLedger) resetLog() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = nil
}

func (l *fakeEffectLedger) logCopy() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.events...)
}

func (l *fakeEffectLedger) decisionCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.decisions
}

type countingExec struct{}

func (countingExec) Stop(context.Context) error { return nil }

type startFunc func(context.Context, LeafEnv, jobbatch.Launch, LeafPayload, func(jobbatch.Result)) (jobbatch.Execution, error)

func (f startFunc) Start(ctx context.Context, env LeafEnv, l jobbatch.Launch, p LeafPayload, report func(jobbatch.Result)) (jobbatch.Execution, error) {
	return f(ctx, env, l, p, report)
}

type effectWorld struct {
	t           *testing.T
	ledger      *fakeEffectLedger
	gate        *EffectGate
	exec        *Executor
	effects     int32
	reports     chan jobbatch.Result
	projections []jobbatch.Result
}

func newEffectWorld(t *testing.T, kind string, adapters *AdapterRegistry) *effectWorld {
	t.Helper()
	w := &effectWorld{t: t, ledger: newFakeEffectLedger(), reports: make(chan jobbatch.Result, 8)}
	w.gate = NewEffectGate(w.ledger, adapters).UseClock(func() int64 { return 1_700_000_000 })
	family := startFunc(func(_ context.Context, _ LeafEnv, _ jobbatch.Launch, _ LeafPayload, report func(jobbatch.Result)) (jobbatch.Execution, error) {
		atomic.AddInt32(&w.effects, 1)
		w.ledger.log("effect")
		report(jobbatch.Result{State: jobbatch.StateCompleted, Code: "ok"})
		return countingExec{}, nil
	})
	w.exec = NewExecutor(LeafEnv{Effects: w.gate}, map[string]LeafFamily{kind: family})
	return w
}

func newRealFamilyWorld(t *testing.T, kind string, adapters *AdapterRegistry, family LeafFamily, leafFor func(w *effectWorld) fantasy.AgentTool) *effectWorld {
	t.Helper()
	w := &effectWorld{t: t, ledger: newFakeEffectLedger(), reports: make(chan jobbatch.Result, 8)}
	w.gate = NewEffectGate(w.ledger, adapters).UseClock(func() int64 { return 1_700_000_000 })
	leaf := leafFor(w)
	w.exec = NewExecutor(LeafEnv{
		Effects: w.gate,
		Leaves: func(string) (*toolwrap.PolicyLeafRegistry, error) {
			return toolwrap.NewPolicyToolBuild([]fantasy.AgentTool{leaf}).Leaves, nil
		},
		Ports: LeafPorts{LeafRunContext: func(base context.Context, _ LeafPayload) context.Context { return base }},
	}, map[string]LeafFamily{kind: family})
	return w
}

func (w *effectWorld) report(result jobbatch.Result) {
	w.projections = append(w.projections, result)
	w.ledger.log("project")
	w.reports <- result
}

func (w *effectWorld) start(l jobbatch.Launch) (jobbatch.Execution, error) {
	return w.exec.Start(context.Background(), l, w.report)
}

func (w *effectWorld) startAwait(l jobbatch.Launch) error {
	w.t.Helper()
	if _, err := w.start(l); err != nil {
		return err
	}
	select {
	case <-w.reports:
		return nil
	case <-time.After(20 * time.Second):
		w.t.Fatal("no projection reported")
		return nil
	}
}

func effectLaunch(kind, tool, callID, input string) jobbatch.Launch {
	payload, _ := json.Marshal(LeafPayload{
		Tool: tool, ToolCallID: callID, SessionID: "parent", Input: json.RawMessage(input),
	})
	return jobbatch.Launch{ID: "root.node1", Token: 3, Task: jobbatch.TaskSpec{Kind: kind, Payload: payload}}
}

func operationOf(t *testing.T, gate *EffectGate, l jobbatch.Launch) resume.Operation {
	t.Helper()
	var plan launchPlan
	require.NoError(t, json.Unmarshal(l.Task.Payload, &plan))
	plan.Kind = l.Task.Kind
	op, err := gate.operation(l, plan)
	require.NoError(t, err)
	return op
}

func requireOrder(t *testing.T, events []string, order ...string) {
	t.Helper()
	at := -1
	for _, want := range order {
		found := -1
		for i := at + 1; i < len(events); i++ {
			if events[i] == want {
				found = i
				break
			}
		}
		require.NotEqual(t, -1, found, "event %q missing in %v", want, events)
		at = found
	}
}

func foundRegistry(kind, tool string) *AdapterRegistry {
	registry := NewAdapterRegistry()
	_ = registry.Register(AdapterRegistration{
		Family: kind, Tool: tool, Version: BuiltinAdapterVersion, Replay: EffectReceiverDedup,
		Lookup: func(context.Context, string, string) (jobbatch.Result, bool, error) {
			return jobbatch.Result{State: jobbatch.StateCompleted, Code: "receiver_saved"}, true, nil
		},
		Execute: receiverExecuteMustNotRun,
		Retry: func(context.Context, string, string) (jobbatch.Result, error) {
			return jobbatch.Result{}, errors.New("receiver retry must not run when lookup found")
		},
	})
	return registry
}

func TestNoReplayOfEffects(t *testing.T) {
	for _, tc := range []struct {
		name     string
		new      func(*testing.T, *AdapterRegistry) *effectWorld
		kind     string
		tool     string
		override bool
	}{
		{"shell", func(t *testing.T, adapters *AdapterRegistry) *effectWorld {
			return newRealFamilyWorld(t, batchdispatch.KindShell, adapters, ShellFamily{}, func(w *effectWorld) fantasy.AgentTool {
				return fantasy.NewAgentTool(tools.BashToolName, "", func(_ context.Context, _ tools.BashParams, _ fantasy.ToolCall) (fantasy.ToolResponse, error) {
					atomic.AddInt32(&w.effects, 1)
					w.ledger.log("effect")
					return fantasy.NewTextResponse("ok"), nil
				})
			})
		}, batchdispatch.KindShell, tools.BashToolName, false},
		{"argv", func(t *testing.T, adapters *AdapterRegistry) *effectWorld {
			return newRealFamilyWorld(t, batchdispatch.KindArgv, adapters, ArgvFamily{}, func(w *effectWorld) fantasy.AgentTool {
				return fantasy.NewAgentTool(tools.RunCommandToolName, "", func(_ context.Context, _ struct{}, _ fantasy.ToolCall) (fantasy.ToolResponse, error) {
					atomic.AddInt32(&w.effects, 1)
					w.ledger.log("effect")
					return fantasy.NewTextResponse("ok"), nil
				})
			})
		}, batchdispatch.KindArgv, tools.RunCommandToolName, false},
		{"generic", func(t *testing.T, adapters *AdapterRegistry) *effectWorld {
			return newEffectWorld(t, batchdispatch.KindGeneric, adapters)
		}, batchdispatch.KindGeneric, "mcp__search", false},
		{"override", func(t *testing.T, adapters *AdapterRegistry) *effectWorld {
			return newEffectWorld(t, batchdispatch.KindGeneric, adapters)
		}, batchdispatch.KindGeneric, "registry_search", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runNoReplayCase(t, tc.new, tc.kind, tc.tool, tc.override)
		})
	}
}

func runNoReplayCase(t *testing.T, newWorld func(*testing.T, *AdapterRegistry) *effectWorld, kind, tool string, override bool) {
	t.Helper()
	launch := effectLaunch(kind, tool, "call-1", `{"command":"echo hi"}`)
	w := newWorld(t, nil)
	op := operationOf(t, w.gate, launch)
	seeded, err := w.ledger.PrepareEffect(context.Background(), op)
	require.NoError(t, err)
	require.Equal(t, resume.EffectPrepared, seeded.State)
	require.NoError(t, w.startAwait(launch))
	require.EqualValues(t, 1, atomic.LoadInt32(&w.effects), "prepared-only operation must dispatch exactly once")
	requireOrder(t, w.ledger.logCopy(), "dispatch", "effect", "record", "project")
	require.Equal(t, resume.EffectRecorded, w.ledger.snapshot(op).state)
	w.ledger.resetLog()
	require.NoError(t, w.startAwait(launch))
	require.EqualValues(t, 1, atomic.LoadInt32(&w.effects), "a recorded operation must never run again")
	require.Equal(t, jobbatch.StateCompleted, w.projections[len(w.projections)-1].State)
	require.NotContains(t, w.ledger.logCopy(), "dispatch")
	require.NotContains(t, w.ledger.logCopy(), "effect")
	require.Zero(t, w.ledger.decisionCount())
	retryWorld := newWorld(t, nil)
	retryOp := operationOf(t, retryWorld.gate, launch)
	_, err = retryWorld.ledger.PrepareEffect(context.Background(), retryOp)
	require.NoError(t, err)
	require.NoError(t, retryWorld.ledger.DispatchEffect(context.Background(), retryOp))
	_, err = retryWorld.start(launch)
	var startErr *batchdispatch.StartError
	require.ErrorAs(t, err, &startErr)
	require.Equal(t, CodeEffectUnknown, startErr.Code())
	require.Zero(t, atomic.LoadInt32(&retryWorld.effects), "an unknown outcome is never dispatched again")
	require.Equal(t, 1, retryWorld.ledger.decisionCount())
	first := retryWorld.ledger.snapshot(retryOp)
	require.Equal(t, resume.EffectUnknown, first.state)
	require.Nil(t, first.result, "no result is invented for an unknown outcome")
	require.NotEmpty(t, first.decision)
	_, err = retryWorld.start(launch)
	require.ErrorAs(t, err, &startErr)
	require.Zero(t, atomic.LoadInt32(&retryWorld.effects))
	require.Equal(t, 1, retryWorld.ledger.decisionCount())
	require.Equal(t, first.decision, retryWorld.ledger.snapshot(retryOp).decision)
	changed := effectLaunch(kind, tool, "call-1", `{"command":"echo changed"}`)
	_, err = retryWorld.start(changed)
	require.Error(t, err)
	require.Zero(t, atomic.LoadInt32(&retryWorld.effects))
	require.Equal(t, 1, retryWorld.ledger.decisionCount())
	if !override {
		return
	}
	runReceiverInitialExecutionCase(t, kind, tool, launch)
	adapters := NewAdapterRegistry()
	require.NoError(t, adapters.Register(AdapterRegistration{
		Family: kind, Tool: tool, Version: BuiltinAdapterVersion, Replay: EffectReadOnlyReplay,
	}))
	replayWorld := newWorld(t, adapters)
	replayOp := operationOf(t, replayWorld.gate, launch)
	_, err = replayWorld.ledger.PrepareEffect(context.Background(), replayOp)
	require.NoError(t, err)
	require.NoError(t, replayWorld.ledger.DispatchEffect(context.Background(), replayOp))
	_, err = replayWorld.ledger.RecordEffectUnknown(context.Background(), replayOp)
	require.NoError(t, err)
	require.NoError(t, replayWorld.startAwait(launch))
	require.EqualValues(t, 1, atomic.LoadInt32(&replayWorld.effects), "a registered read-only adapter retries once")
	require.Equal(t, 1, replayWorld.ledger.decisionCount(), "the unknown decision stays as history")
	recorded := replayWorld.ledger.snapshot(replayOp)
	require.Equal(t, resume.EffectRecorded, recorded.state, "the safe retry result is durable")
	require.Equal(t, int64(1), recorded.retries)
	require.NotNil(t, recorded.result)
	retryWorld2 := newWorld(t, adapters)
	retryOp2 := operationOf(t, retryWorld2.gate, launch)
	_, err = retryWorld2.ledger.PrepareEffect(context.Background(), retryOp2)
	require.NoError(t, err)
	require.NoError(t, retryWorld2.ledger.DispatchEffect(context.Background(), retryOp2))
	require.NoError(t, retryWorld2.ledger.RetryEffect(context.Background(), retryOp2))
	_, err = retryWorld2.ledger.RecordEffectUnknown(context.Background(), retryOp2)
	require.NoError(t, err)
	_, err = retryWorld2.start(launch)
	require.ErrorAs(t, err, &startErr)
	require.Equal(t, CodeEffectUnknown, startErr.Code())
	require.Zero(t, atomic.LoadInt32(&retryWorld2.effects))
	require.Equal(t, 1, retryWorld2.ledger.decisionCount())
	mismatch := NewAdapterRegistry()
	require.NoError(t, mismatch.Register(AdapterRegistration{
		Family: kind, Tool: tool, Version: "2", Replay: EffectReadOnlyReplay,
	}))
	versionWorld := newWorld(t, mismatch)
	versionOp := operationOf(t, versionWorld.gate, launch)
	_, err = versionWorld.ledger.PrepareEffect(context.Background(), versionOp)
	require.NoError(t, err)
	require.NoError(t, versionWorld.ledger.DispatchEffect(context.Background(), versionOp))
	_, err = versionWorld.start(launch)
	require.ErrorAs(t, err, &startErr)
	require.Equal(t, CodeEffectUnknown, startErr.Code())
	require.Zero(t, atomic.LoadInt32(&versionWorld.effects))
	require.Equal(t, 1, versionWorld.ledger.decisionCount())
	keyless := newWorld(t, foundRegistry(kind, tool))
	keylessOp := operationOf(t, keyless.gate, launch)
	keylessOp.IdempotencyKey = ""
	_, err = keyless.ledger.PrepareEffect(context.Background(), keylessOp)
	require.NoError(t, err)
	require.NoError(t, keyless.ledger.DispatchEffect(context.Background(), keylessOp))
	rec := keyless.ledger.snapshot(keylessOp)
	decision, err := keyless.gate.resumeUnknown(context.Background(), context.Background(), resume.EffectRecord{
		Operation: keylessOp, State: rec.state,
	}, keylessOp)
	require.NoError(t, err)
	require.Equal(t, EffectBlocked, decision.Disposition)
	require.Zero(t, atomic.LoadInt32(&keyless.effects))
	require.Error(t, NewAdapterRegistry().Register(AdapterRegistration{
		Family: kind, Tool: tool, Version: BuiltinAdapterVersion, Replay: EffectReceiverDedup,
	}), "receiver_dedup without a lookup must be refused")
	require.Error(t, NewAdapterRegistry().Register(AdapterRegistration{
		Family: kind, Tool: tool, Version: BuiltinAdapterVersion, Replay: EffectReceiverDedup,
		Lookup: func(context.Context, string, string) (jobbatch.Result, bool, error) {
			return jobbatch.Result{}, false, nil
		},
	}), "receiver_dedup without an execute operation must be refused")
	require.Error(t, NewAdapterRegistry().Register(AdapterRegistration{
		Family: kind, Tool: tool, Version: BuiltinAdapterVersion, Replay: EffectReceiverDedup,
		Lookup: func(context.Context, string, string) (jobbatch.Result, bool, error) {
			return jobbatch.Result{}, false, nil
		},
		Execute: receiverExecuteMustNotRun,
	}), "receiver_dedup without a retry operation must be refused")
	require.Error(t, NewAdapterRegistry().Register(AdapterRegistration{
		Family: kind, Tool: tool, Version: BuiltinAdapterVersion, Replay: EffectNoReplay,
	}))
	found := NewAdapterRegistry()
	require.NoError(t, found.Register(AdapterRegistration{
		Family: kind, Tool: tool, Version: BuiltinAdapterVersion, Replay: EffectReceiverDedup,
		Lookup: func(context.Context, string, string) (jobbatch.Result, bool, error) {
			return jobbatch.Result{State: jobbatch.StateCompleted, Code: "receiver_saved"}, true, nil
		},
		Execute: receiverExecuteMustNotRun,
		Retry: func(context.Context, string, string) (jobbatch.Result, error) {
			return jobbatch.Result{}, errors.New("receiver retry must not run when lookup found")
		},
	}))
	foundWorld := newWorld(t, found)
	foundOp := operationOf(t, foundWorld.gate, launch)
	_, err = foundWorld.ledger.PrepareEffect(context.Background(), foundOp)
	require.NoError(t, err)
	require.NoError(t, foundWorld.ledger.DispatchEffect(context.Background(), foundOp))
	require.NoError(t, foundWorld.startAwait(launch))
	require.Zero(t, atomic.LoadInt32(&foundWorld.effects), "a receiver-saved result is applied, never executed")
	require.Equal(t, "receiver_saved", foundWorld.projections[len(foundWorld.projections)-1].Code)
	require.Equal(t, resume.EffectRecorded, foundWorld.ledger.snapshot(foundOp).state)
	require.Zero(t, foundWorld.ledger.decisionCount())
	exhaustedWorld := newWorld(t, foundRegistry(kind, tool))
	exhaustedOp := operationOf(t, exhaustedWorld.gate, launch)
	_, err = exhaustedWorld.ledger.PrepareEffect(context.Background(), exhaustedOp)
	require.NoError(t, err)
	require.NoError(t, exhaustedWorld.ledger.DispatchEffect(context.Background(), exhaustedOp))
	_, err = exhaustedWorld.ledger.RecordEffectUnknown(context.Background(), exhaustedOp)
	require.NoError(t, err)
	require.NoError(t, exhaustedWorld.ledger.RetryEffect(context.Background(), exhaustedOp))
	_, err = exhaustedWorld.ledger.RecordEffectUnknown(context.Background(), exhaustedOp)
	require.NoError(t, err)
	require.ErrorIs(t, exhaustedWorld.ledger.RetryEffect(context.Background(), exhaustedOp), resume.ErrEffectRetryExhausted)
	require.NoError(t, exhaustedWorld.startAwait(launch))
	require.Zero(t, atomic.LoadInt32(&exhaustedWorld.effects), "a reconciled result is never executed")
	require.Equal(t, "receiver_saved", exhaustedWorld.projections[len(exhaustedWorld.projections)-1].Code)
	exhaustedRec := exhaustedWorld.ledger.snapshot(exhaustedOp)
	require.Equal(t, resume.EffectRecorded, exhaustedRec.state)
	require.Equal(t, int64(1), exhaustedRec.retries, "reconciliation never consumes the retry budget")
	require.Equal(t, 1, exhaustedWorld.ledger.decisionCount(), "the decision identity remains")

	var notFoundWorld *effectWorld
	var executeCalls, retryCalls int32
	var executeKey, executeDigest, retryKey, retryDigest string
	notFound := NewAdapterRegistry()
	require.NoError(t, notFound.Register(AdapterRegistration{
		Family: kind, Tool: tool, Version: BuiltinAdapterVersion, Replay: EffectReceiverDedup,
		Lookup: func(context.Context, string, string) (jobbatch.Result, bool, error) {
			return jobbatch.Result{}, false, nil
		},
		Execute: func(_ context.Context, key, inputDigest string) (jobbatch.Result, error) {
			atomic.AddInt32(&executeCalls, 1)
			executeKey, executeDigest = key, inputDigest
			notFoundWorld.ledger.log("receiver-execute")
			return jobbatch.Result{State: jobbatch.StateCompleted, Code: "receiver_initial"}, nil
		},
		Retry: func(_ context.Context, key, inputDigest string) (jobbatch.Result, error) {
			atomic.AddInt32(&retryCalls, 1)
			retryKey, retryDigest = key, inputDigest
			notFoundWorld.ledger.log("receiver-retry")
			return jobbatch.Result{State: jobbatch.StateCompleted, Code: "receiver_retried"}, nil
		},
	}))
	notFoundWorld = newWorld(t, notFound)
	notFoundOp := operationOf(t, notFoundWorld.gate, launch)
	require.NoError(t, notFoundWorld.startAwait(launch))
	require.Zero(t, atomic.LoadInt32(&notFoundWorld.effects), "a receiver dispatch never falls through to the ordinary family start")
	require.EqualValues(t, 1, atomic.LoadInt32(&executeCalls), "the initial operation executes Execute exactly once after dispatch")
	require.Zero(t, atomic.LoadInt32(&retryCalls), "the initial operation never invokes Retry")
	require.Equal(t, notFoundOp.IdempotencyKey, executeKey, "Execute sees the exact stored key")
	require.Equal(t, notFoundOp.InputDigest, executeDigest, "Execute sees the exact stored digest")
	requireOrder(t, notFoundWorld.ledger.logCopy(), "dispatch", "receiver-execute", "record", "project")
	initialRec := notFoundWorld.ledger.snapshot(notFoundOp)
	require.Equal(t, resume.EffectRecorded, initialRec.state)
	require.NotNil(t, initialRec.result)
	require.Equal(t, "receiver_initial", initialRec.result.Code)
	notFoundWorld = newWorld(t, notFound)
	retryLaunch := effectLaunch(kind, tool, "call-2", `{"command":"echo hi"}`)
	notFoundRetryOp := operationOf(t, notFoundWorld.gate, retryLaunch)
	_, err = notFoundWorld.ledger.PrepareEffect(context.Background(), notFoundRetryOp)
	require.NoError(t, err)
	require.NoError(t, notFoundWorld.ledger.DispatchEffect(context.Background(), notFoundRetryOp))
	_, err = notFoundWorld.ledger.RecordEffectUnknown(context.Background(), notFoundRetryOp)
	require.NoError(t, err)
	notFoundWorld.ledger.resetLog()
	require.NoError(t, notFoundWorld.startAwait(retryLaunch))
	require.Zero(t, atomic.LoadInt32(&notFoundWorld.effects), "a receiver retry never falls through to the ordinary family start")
	require.EqualValues(t, 1, atomic.LoadInt32(&retryCalls), "a durable unknown invokes Retry exactly once")
	require.EqualValues(t, 1, atomic.LoadInt32(&executeCalls), "the retry path never re-invokes the initial Execute")
	require.Equal(t, notFoundRetryOp.IdempotencyKey, retryKey, "the retry callback sees the exact stored key")
	require.Equal(t, notFoundRetryOp.InputDigest, retryDigest, "the retry callback sees the exact stored digest")
	requireOrder(t, notFoundWorld.ledger.logCopy(), "retry", "receiver-retry", "record", "project")
	retryRec := notFoundWorld.ledger.snapshot(notFoundRetryOp)
	require.Equal(t, resume.EffectRecorded, retryRec.state)
	require.Equal(t, int64(1), retryRec.retries)
	require.NotNil(t, retryRec.result)
	require.Equal(t, "receiver_retried", retryRec.result.Code)
	require.Equal(t, "receiver_retried", notFoundWorld.projections[len(notFoundWorld.projections)-1].Code)

	notFoundWorld.ledger.resetLog()
	require.NoError(t, notFoundWorld.startAwait(retryLaunch))
	require.EqualValues(t, 1, atomic.LoadInt32(&retryCalls), "the receiver retry is never repeated")
	require.Zero(t, atomic.LoadInt32(&notFoundWorld.effects))
	require.NotContains(t, notFoundWorld.ledger.logCopy(), "retry")
	require.NotContains(t, notFoundWorld.ledger.logCopy(), "receiver-retry")
	require.Equal(t, "receiver_retried", notFoundWorld.projections[len(notFoundWorld.projections)-1].Code)
	retryErr := NewAdapterRegistry()
	require.NoError(t, retryErr.Register(AdapterRegistration{
		Family: kind, Tool: tool, Version: BuiltinAdapterVersion, Replay: EffectReceiverDedup,
		Lookup: func(context.Context, string, string) (jobbatch.Result, bool, error) {
			return jobbatch.Result{}, false, nil
		},
		Execute: receiverExecuteMustNotRun,
		Retry: func(context.Context, string, string) (jobbatch.Result, error) {
			return jobbatch.Result{}, errors.New("receiver retry failed")
		},
	}))
	retryErrWorld := newWorld(t, retryErr)
	retryErrOp := operationOf(t, retryErrWorld.gate, launch)
	_, err = retryErrWorld.ledger.PrepareEffect(context.Background(), retryErrOp)
	require.NoError(t, err)
	require.NoError(t, retryErrWorld.ledger.DispatchEffect(context.Background(), retryErrOp))
	_, err = retryErrWorld.start(launch)
	require.ErrorAs(t, err, &startErr)
	require.Equal(t, CodeEffectUnknown, startErr.Code())
	require.Zero(t, atomic.LoadInt32(&retryErrWorld.effects))
	require.Equal(t, 1, retryErrWorld.ledger.decisionCount())
	require.Equal(t, resume.EffectUnknown, retryErrWorld.ledger.snapshot(retryErrOp).state)

	lookupErr := NewAdapterRegistry()
	require.NoError(t, lookupErr.Register(AdapterRegistration{
		Family: kind, Tool: tool, Version: BuiltinAdapterVersion, Replay: EffectReceiverDedup,
		Lookup: func(context.Context, string, string) (jobbatch.Result, bool, error) {
			return jobbatch.Result{}, false, errors.New("lookup unavailable")
		},
		Execute: receiverExecuteMustNotRun,
		Retry: func(context.Context, string, string) (jobbatch.Result, error) {
			return jobbatch.Result{}, errors.New("receiver retry must not run after lookup error")
		},
	}))
	errWorld := newWorld(t, lookupErr)
	errOp := operationOf(t, errWorld.gate, launch)
	_, err = errWorld.ledger.PrepareEffect(context.Background(), errOp)
	require.NoError(t, err)
	require.NoError(t, errWorld.ledger.DispatchEffect(context.Background(), errOp))
	_, err = errWorld.start(launch)
	require.ErrorAs(t, err, &startErr)
	require.Zero(t, atomic.LoadInt32(&errWorld.effects), "a failed lookup fails closed")
	require.Equal(t, 1, errWorld.ledger.decisionCount())
}

func stepPlanFixture() StepPlan {
	return StepPlan{
		RootID: "root", NodeID: "root.child", OwnerSessionID: "parent",
		ChildSessionID: "child-1", AssistantMessageID: "assistant-1",
		Token: 5, StepOrdinal: 1, HistoryCursor: 4, Budget: 2,
		Operations: []StepOperation{
			{Position: 0, Tool: "agentic_fetch", ToolCallID: "call-fetch", Input: json.RawMessage(`{"url":"https://example.test"}`)},
			{Position: 1, Tool: "mcp__search", ToolCallID: "call-search", Input: json.RawMessage(`{"q":"x"}`)},
		},
	}
}

func TestResumeAgentStep(t *testing.T) {
	ctx := context.Background()
	w := newEffectWorld(t, batchdispatch.KindAgent, nil)
	plan := stepPlanFixture()

	fresh, err := w.gate.PlanStep(ctx, plan)
	require.NoError(t, err)
	require.Len(t, fresh.Run, 2, "a fresh step plans both operations")
	require.Empty(t, fresh.Applied)
	require.Nil(t, fresh.Blocked)
	require.Zero(t, atomic.LoadInt32(&w.effects), "planning never dispatches")

	require.NoError(t, w.ledger.DispatchEffect(ctx, fresh.Run[0]))
	require.NoError(t, w.ledger.RecordEffect(ctx, fresh.Run[0], jobbatch.Result{State: jobbatch.StateCompleted, Code: "fetch_ok"}))
	require.NoError(t, w.ledger.DispatchEffect(ctx, fresh.Run[1]))
	require.Zero(t, atomic.LoadInt32(&w.effects))

	resumed, err := w.gate.PlanStep(ctx, plan)
	require.NoError(t, err)
	require.Contains(t, resumed.Applied, int64(0), "the saved fetch result is applied")
	require.Empty(t, resumed.Run, "nothing runs while an operation is ambiguous")
	require.NotNil(t, resumed.Blocked)
	require.Equal(t, int64(2), resumed.Blocked.Operation.OperationOrdinal)
	require.NotEmpty(t, resumed.Blocked.DecisionID)
	require.Equal(t, 1, w.ledger.decisionCount())

	regenerated := plan
	regenerated.AssistantMessageID = "assistant-2"
	again, err := w.gate.PlanStep(ctx, regenerated)
	require.NoError(t, err)
	require.Contains(t, again.Applied, int64(0))
	require.NotNil(t, again.Blocked)
	require.Equal(t, 1, w.ledger.decisionCount())
	require.Equal(t, w.ledger.snapshot(resumed.Blocked.Operation).decision, again.Blocked.DecisionID)

	otherChild := regenerated
	otherChild.ChildSessionID = "child-2"
	_, err = w.gate.PlanStep(ctx, otherChild)
	require.ErrorIs(t, err, resume.ErrJoinConflict, "the atomic API validates the existing join before the step identity")

	changed := plan
	changed.Operations = append([]StepOperation(nil), plan.Operations...)
	changed.Operations[0].Input = json.RawMessage(`{"url":"https://other.test"}`)
	_, err = w.gate.PlanStep(ctx, changed)
	require.ErrorIs(t, err, resume.ErrEffectStepMismatch)

	over := plan
	over.Budget = 1
	_, err = w.gate.PlanStep(ctx, over)
	require.ErrorIs(t, err, ErrEffectBudgetExceeded)

	require.ErrorIs(t, w.ledger.RecordEffect(ctx, fresh.Run[1], jobbatch.Result{State: jobbatch.StateCompleted, Code: "search_ok"}), resume.ErrEffectUnknownOutcome)

	terminalWorld := newEffectWorld(t, batchdispatch.KindAgent, nil)
	planned, err := terminalWorld.gate.PlanStep(ctx, plan)
	require.NoError(t, err)
	require.Len(t, planned.Run, 2)
	for _, op := range planned.Run {
		require.NoError(t, terminalWorld.ledger.DispatchEffect(ctx, op))
		require.NoError(t, terminalWorld.ledger.RecordEffect(ctx, op, jobbatch.Result{State: jobbatch.StateCompleted, Code: "done"}))
	}
	terminal, err := terminalWorld.gate.PlanStep(ctx, plan)
	require.NoError(t, err)
	require.Empty(t, terminal.Run)
	require.Len(t, terminal.Applied, 2)
	require.Nil(t, terminal.Blocked)
	require.Zero(t, terminalWorld.ledger.decisionCount())
	require.Zero(t, atomic.LoadInt32(&terminalWorld.effects))

	join := resume.Join{
		JoinKey: resume.JoinKey{
			OwnerSessionID: "parent", AssistantMessageID: "assistant-1", ToolCallID: "call-fetch",
			CallPosition: 0,
		},
		RootID: "root", NodeID: "root.child", Token: 5,
		ChildSessionID: "child-1", ChildRootID: "sub-root", HistoryCursor: 4, At: 1,
	}
	nested := newEffectWorld(t, batchdispatch.KindAgent, nil)
	stored, err := nested.ledger.RecordJoin(ctx, join)
	require.NoError(t, err)
	require.Equal(t, "sub-root", stored.ChildRootID)
	replayed, err := nested.ledger.RecordJoin(ctx, join)
	require.NoError(t, err)
	require.Equal(t, stored.JoinKey, replayed.JoinKey)
	delivered, err := nested.ledger.DeliverJoin(ctx, join.JoinKey, "receipt-msg", 1, join.JoinKey)
	require.NoError(t, err)
	require.False(t, delivered)
	delivered, err = nested.ledger.DeliverJoin(ctx, join.JoinKey, "receipt-msg", 1, join.JoinKey)
	require.NoError(t, err)
	require.True(t, delivered)
	_, err = nested.ledger.DeliverJoin(ctx, join.JoinKey, "other-msg", 2, join.JoinKey)
	require.ErrorIs(t, err, resume.ErrJoinConflict)
}

func TestEffectGateNilKeepsLegacyStart(t *testing.T) {
	w := newEffectWorld(t, batchdispatch.KindGeneric, nil)
	w.exec = NewExecutor(LeafEnv{}, map[string]LeafFamily{
		batchdispatch.KindGeneric: startFunc(func(_ context.Context, _ LeafEnv, _ jobbatch.Launch, _ LeafPayload, report func(jobbatch.Result)) (jobbatch.Execution, error) {
			atomic.AddInt32(&w.effects, 1)
			report(jobbatch.Result{State: jobbatch.StateCompleted})
			return countingExec{}, nil
		}),
	})
	launch := effectLaunch(batchdispatch.KindGeneric, "mcp__search", "call-1", `{}`)
	_, err := w.start(launch)
	require.NoError(t, err)
	require.EqualValues(t, 1, atomic.LoadInt32(&w.effects))
	require.NotContains(t, w.ledger.logCopy(), "dispatch")
	require.NotContains(t, w.ledger.logCopy(), "record")
	require.Len(t, w.projections, 1)
}

func TestEffectGuardRecordsRefusedStart(t *testing.T) {
	w := newEffectWorld(t, batchdispatch.KindShell, nil)
	refused := errors.New("leaf unavailable")
	w.exec = NewExecutor(LeafEnv{Effects: w.gate}, map[string]LeafFamily{
		batchdispatch.KindShell: startFunc(func(context.Context, LeafEnv, jobbatch.Launch, LeafPayload, func(jobbatch.Result)) (jobbatch.Execution, error) {
			return nil, refused
		}),
	})
	launch := effectLaunch(batchdispatch.KindShell, tools.BashToolName, "call-1", `{}`)
	_, err := w.start(launch)
	require.ErrorIs(t, err, refused)
	op := operationOf(t, w.gate, launch)
	state := w.ledger.snapshot(op)
	require.Equal(t, resume.EffectRecorded, state.state)
	require.NotNil(t, state.result)
	require.Equal(t, jobbatch.StateFailed, state.result.State)
	require.Zero(t, w.ledger.decisionCount())
	require.Empty(t, w.projections)
}

func TestReceiverExecuteErrorLeavesDurableUnknown(t *testing.T) {
	var world *effectWorld
	var sawErr error
	registry := NewAdapterRegistry()
	require.NoError(t, registry.Register(AdapterRegistration{
		Family: batchdispatch.KindGeneric, Tool: "view", Version: BuiltinAdapterVersion, Replay: EffectReceiverDedup,
		Lookup: func(context.Context, string, string) (jobbatch.Result, bool, error) {
			return jobbatch.Result{}, false, nil
		},
		Execute: func(ctx context.Context, _, _ string) (jobbatch.Result, error) {
			sawErr = ctx.Err()
			return jobbatch.Result{}, ctx.Err()
		},
		Retry: func(context.Context, string, string) (jobbatch.Result, error) {
			return jobbatch.Result{}, errors.New("retry must not run")
		},
	}))
	world = newEffectWorld(t, batchdispatch.KindGeneric, registry)
	launch := effectLaunch(batchdispatch.KindGeneric, "view", "call-1", `{}`)
	op := operationOf(t, world.gate, launch)
	_, err := world.ledger.PrepareEffect(context.Background(), op)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = world.exec.Start(ctx, launch, world.report)
	require.Error(t, err)
	require.ErrorIs(t, sawErr, context.Canceled, "the receiver callback sees the caller cancellation")
	rec := world.ledger.snapshot(op)
	require.Equal(t, resume.EffectUnknown, rec.state)
	require.Nil(t, rec.result, "no failed result is recorded")
	require.Equal(t, 1, world.ledger.decisionCount())
	require.NotContains(t, world.ledger.logCopy(), "record:unknown-refused")
	require.Zero(t, atomic.LoadInt32(&world.effects))
}
