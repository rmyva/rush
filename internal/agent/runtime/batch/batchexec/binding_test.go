package batchexec

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/batchdispatch"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

func stepPlanKey(rec resume.StepPlanRecord) string {
	return fmt.Sprintf("%s|%s|%d|%d", rec.RootID, rec.NodeID, rec.Token, rec.StepOrdinal)
}

func effectOpKey(op resume.Operation) string {
	return fmt.Sprintf("%s|%s|%d|%d|%d", op.RootID, op.NodeID, op.Token, op.StepOrdinal, op.OperationOrdinal)
}

func joinKeyOf(key resume.JoinKey) string {
	return fmt.Sprintf("%s|%s|%s|%d", key.OwnerSessionID, key.AssistantMessageID, key.ToolCallID, key.CallPosition)
}

func (l *fakeEffectLedger) RecordStepPlan(_ context.Context, rec resume.StepPlanRecord) (resume.StepPlanRecord, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	key := stepPlanKey(rec)
	if existing, ok := l.steps[key]; ok {
		if existing.PlanDigest != rec.PlanDigest || existing.Budget != rec.Budget {
			return resume.StepPlanRecord{}, resume.ErrEffectStepMismatch
		}
		return existing, nil
	}
	l.steps[key] = rec
	l.log("step-plan")
	return rec, nil
}

func (l *fakeEffectLedger) joinCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.joins)
}

func (l *fakeEffectLedger) opCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.ops)
}

type bindingProbe struct {
	stopErr, disposeErr error
}

func (p *bindingProbe) Stop(context.Context) error    { return p.stopErr }
func (p *bindingProbe) Dispose(context.Context) error { return p.disposeErr }

type bindingOutput struct{ jobbatch.Execution }

func (bindingOutput) ReadOutput(_ context.Context, cursor uint64) (jobbatch.OutputChunk, error) {
	return jobbatch.OutputChunk{Next: cursor}, nil
}

type bindingMessenger struct{ jobbatch.Execution }

func (bindingMessenger) Inject(context.Context, json.RawMessage) error { return nil }

type bindingBoth struct {
	*bindingProbe
	jobbatch.OutputReader
	jobbatch.Messenger
}

func TestBatchBindingExecutionCapabilities(t *testing.T) {
	ctx := t.Context()
	stopErr := errors.New("stop failed")
	base := &bindingProbe{stopErr: stopErr}
	output, messenger := bindingOutput{base}, bindingMessenger{base}
	for _, tc := range []struct {
		name              string
		exec              jobbatch.Execution
		output, messenger bool
	}{
		{"neither", base, false, false},
		{"output", output, true, false},
		{"messenger", messenger, false, true},
		{"both", bindingBoth{base, output, messenger}, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			releases := 0
			exec := WithBindingLease(tc.exec, func() { releases++ })
			require.ErrorIs(t, exec.Stop(ctx), stopErr)
			require.Zero(t, releases)
			reader, ok := exec.(jobbatch.OutputReader)
			require.Equal(t, tc.output, ok)
			if ok {
				chunk, err := reader.ReadOutput(ctx, 42)
				require.NoError(t, err)
				require.EqualValues(t, 42, chunk.Next)
			}
			injector, ok := exec.(jobbatch.Messenger)
			require.Equal(t, tc.messenger, ok)
			if ok {
				require.NoError(t, injector.Inject(ctx, nil))
			}
			disposer := exec.(jobbatch.Disposer)
			require.NoError(t, disposer.Dispose(ctx))
			require.NoError(t, disposer.Dispose(ctx))
			require.Equal(t, 1, releases)
		})
	}
}

func TestBatchBindingExecutionRetriesDisposalBeforeRelease(t *testing.T) {
	physicalErr := errors.New("physical cleanup failed")
	base := &bindingProbe{disposeErr: physicalErr}
	releases := 0
	exec := WithBindingLease(base, func() { releases++ }).(jobbatch.Disposer)
	require.ErrorIs(t, exec.Dispose(t.Context()), physicalErr)
	require.Zero(t, releases)
	base.disposeErr = nil
	require.NoError(t, exec.Dispose(t.Context()))
	require.Equal(t, 1, releases)
}

func TestEffectGateRealSQLiteBeginDispatchRecordUnknown(t *testing.T) {
	ctx := t.Context()
	conn, err := db.Connect(ctx, t.TempDir())
	require.NoError(t, err)
	defer func() { require.NoError(t, db.ReleaseConn(conn)) }()
	q := db.New(conn)
	_, err = q.CreateSession(ctx, db.CreateSessionParams{ID: "parent", Title: "parent"})
	require.NoError(t, err)
	_, err = q.ReserveBatchNode(ctx, db.ReserveBatchNodeParams{
		NodeID: "root", RootID: "root", OwnerSessionID: "parent", HostID: "host",
		RunnerID: "runner", Ordinal: 0, Kind: "batch",
		ToolCallID: sql.NullString{String: "call-root", Valid: true},
		InputHash:  sql.NullString{String: "hash", Valid: true},
		OriginCli:  1, Mode: sql.NullString{String: "parallel", Valid: true},
		Notify: sql.NullString{String: "all", Valid: true}, State: "pending",
		ControlState: "none", RootSequence: 1, ProjectionSequence: 1,
		Token: 1, CreatedAt: 1, UpdatedAt: 1,
	})
	require.NoError(t, err)
	for i, node := range []string{"root.node1", "root.node2"} {
		_, err = q.ReserveBatchNode(ctx, db.ReserveBatchNodeParams{
			NodeID: node, RootID: "root", OwnerSessionID: "parent", HostID: "host",
			RunnerID: "runner", ParentID: sql.NullString{String: "root", Valid: true},
			Ordinal: int64(i), Kind: "task", TaskKind: sql.NullString{String: "task", Valid: true},
			OriginCli: 1, State: "pending",
			ControlState: "none", Token: 1, CreatedAt: 1, UpdatedAt: 1,
		})
		require.NoError(t, err)
	}
	recorder := resume.EffectRecorder{Conn: conn}
	gate := NewEffectGate(recorder, nil).UseClock(func() int64 { return 100 })

	l1 := effectLaunch(batchdispatch.KindGeneric, "mcp__search", "call-1", `{}`)
	op1 := operationOf(t, gate, l1)
	require.Equal(t, "launch:root.node1:call-1:generic", op1.IdempotencyKey, "stable derived key is literal")
	first, err := gate.Begin(ctx, op1)
	require.NoError(t, err)
	require.Equal(t, EffectDispatch, first.Disposition)
	require.Equal(t, int64(1), first.Operation.Token)
	interrupted := jobbatch.Result{State: jobbatch.StateInterrupted, Code: "effect_unknown"}
	require.NoError(t, recorder.RecordEffect(ctx, first.Operation, interrupted))
	applied, err := gate.Begin(ctx, op1)
	require.NoError(t, err)
	require.Equal(t, EffectApplied, applied.Disposition)
	require.Equal(t, interrupted, *applied.Saved)

	l2 := effectLaunch(batchdispatch.KindGeneric, "mcp__search", "call-2", `{}`)
	l2.ID = "root.node2"
	op2 := operationOf(t, gate, l2)
	first, err = gate.Begin(ctx, op2)
	require.NoError(t, err)
	require.Equal(t, EffectDispatch, first.Disposition)
	blocked, err := gate.Begin(ctx, op2)
	require.NoError(t, err)
	require.Equal(t, EffectBlocked, blocked.Disposition)
	require.NotEmpty(t, blocked.DecisionID)
	var state string
	require.NoError(t, conn.QueryRowContext(ctx,
		`SELECT state FROM batch_effect_operations WHERE node_id='root.node2'`).Scan(&state))
	require.Equal(t, resume.EffectUnknown, state)
	var decisions int
	require.NoError(t, conn.QueryRowContext(ctx,
		`SELECT count(*) FROM batch_effect_decisions WHERE node_id='root.node2'`).Scan(&decisions))
	require.Equal(t, 1, decisions)
	again, err := gate.Begin(ctx, op2)
	require.NoError(t, err)
	require.Equal(t, EffectBlocked, again.Disposition)
	require.Equal(t, blocked.DecisionID, again.DecisionID)
}

func TestEffectPlanStepCanonicalWholePlanRejectsAddedOrOmittedPosition(t *testing.T) {
	w := newEffectWorld(t, batchdispatch.KindAgent, nil)
	plan := stepPlanFixture()
	_, err := w.gate.PlanStep(t.Context(), plan)
	require.NoError(t, err)

	added := stepPlanFixture()
	added.Budget = 3
	added.Operations = append(added.Operations, StepOperation{
		Position: 2, Tool: "mcp__search", ToolCallID: "call-extra",
		Input: json.RawMessage(`{"q":"extra"}`),
	})
	_, err = w.gate.PlanStep(t.Context(), added)
	require.ErrorIs(t, err, resume.ErrEffectStepMismatch, "adding a position changes the whole-plan digest")

	omitted := stepPlanFixture()
	omitted.Operations = omitted.Operations[:1]
	_, err = w.gate.PlanStep(t.Context(), omitted)
	require.ErrorIs(t, err, resume.ErrEffectStepMismatch, "omitting a position changes the whole-plan digest")
}

// TestEffectPlanStepWholeIdentityPersists locks the whole-step identity: a
// retry that drops every position, keeps only a new one, keeps only the first,
// adds one, changes the budget or reorders is never a successful new plan.
func TestEffectPlanStepWholeIdentityPersists(t *testing.T) {
	ctx := t.Context()
	w := newEffectWorld(t, batchdispatch.KindAgent, nil)
	plan := stepPlanFixture()
	_, err := w.gate.PlanStep(ctx, plan)
	require.NoError(t, err)
	joins, ops := w.ledger.joinCount(), w.ledger.opCount()
	require.Equal(t, 2, joins)
	require.Equal(t, 2, ops)
	unchanged := func(what string) {
		t.Helper()
		require.Equal(t, joins, w.ledger.joinCount(), "%s must not add joins", what)
		require.Equal(t, ops, w.ledger.opCount(), "%s must not add operations", what)
	}

	empty := stepPlanFixture()
	empty.Operations = nil
	_, err = w.gate.PlanStep(ctx, empty)
	require.ErrorIs(t, err, resume.ErrEffectStepMismatch, "{0,1} -> {} is rejected")
	unchanged("{}")

	onlyNew := stepPlanFixture()
	onlyNew.Operations = []StepOperation{{Position: 2, Tool: "view", ToolCallID: "call-new", Input: json.RawMessage(`{}`)}}
	_, err = w.gate.PlanStep(ctx, onlyNew)
	require.ErrorIs(t, err, resume.ErrEffectStepMismatch, "{0,1} -> {2} is rejected")
	unchanged("{2}")

	onlyFirst := stepPlanFixture()
	onlyFirst.Operations = onlyFirst.Operations[:1]
	_, err = w.gate.PlanStep(ctx, onlyFirst)
	require.ErrorIs(t, err, resume.ErrEffectStepMismatch, "{0,1} -> {0} is rejected")
	unchanged("{0}")

	three := stepPlanFixture()
	three.Budget = 3
	three.Operations = append(three.Operations, StepOperation{Position: 2, Tool: "view", ToolCallID: "call-3", Input: json.RawMessage(`{}`)})
	_, err = w.gate.PlanStep(ctx, three)
	require.ErrorIs(t, err, resume.ErrEffectStepMismatch, "{0,1} -> {0,1,2} is rejected")
	unchanged("{0,1,2}")

	rebudget := stepPlanFixture()
	rebudget.Budget = 5
	_, err = w.gate.PlanStep(ctx, rebudget)
	require.ErrorIs(t, err, resume.ErrEffectStepMismatch, "a changed budget is rejected")
	unchanged("rebudget")

	reordered := stepPlanFixture()
	reordered.Operations = []StepOperation{plan.Operations[1], plan.Operations[0]}
	_, err = w.gate.PlanStep(ctx, reordered)
	require.ErrorIs(t, err, resume.ErrEffectStepMismatch, "a reordered plan is rejected")
	unchanged("reorder")

	again, err := w.gate.PlanStep(ctx, plan)
	require.NoError(t, err)
	require.Len(t, again.Run, 2)
	unchanged("exact persisted plan")
}

func TestEffectGuardBypassesAgentParkFamily(t *testing.T) {
	w := newEffectWorld(t, batchdispatch.KindAgent, nil)
	called := false
	_, err := w.gate.Guard()(t.Context(), effectLaunch(batchdispatch.KindAgent, "agent", "call-1", `{}`),
		func(jobbatch.Result) {}, func(func(jobbatch.Result)) (jobbatch.Execution, error) {
			called = true
			return countingExec{}, nil
		})
	require.NoError(t, err)
	require.True(t, called)
	require.Empty(t, w.ledger.logCopy(), "agent/park is never made durably recorded through a provisional report")
}

func receiverExecuteMustNotRun(context.Context, string, string) (jobbatch.Result, error) {
	return jobbatch.Result{}, errors.New("receiver execute must not run")
}

func TestEffectFamilyGating(t *testing.T) {
	for _, kind := range []string{batchdispatch.KindGeneric, batchdispatch.KindMCP, batchdispatch.KindShell, batchdispatch.KindArgv} {
		gated, _ := EffectFamilyGating(kind, "")
		require.True(t, gated, "%s is a gated safe IO family", kind)
	}
	for _, tool := range []string{"agent", "agentic_fetch"} {
		gated, reason := EffectFamilyGating(batchdispatch.KindAgent, tool)
		require.False(t, gated, "%s is NOT gated; it stays on the legacy path", tool)
		require.Contains(t, reason, "legacy")
	}
	gated, reason := EffectFamilyGating("mystery", "")
	require.False(t, gated, "an unlisted family is not gated")
	require.Contains(t, reason, "legacy")
}

func TestEffectLegacyFamiliesStartWithoutLedgerRows(t *testing.T) {
	for _, tool := range []string{"agent", "agentic_fetch"} {
		t.Run(tool, func(t *testing.T) {
			w := newEffectWorld(t, batchdispatch.KindAgent, nil)
			called := false
			_, err := w.gate.Guard()(t.Context(), effectLaunch(batchdispatch.KindAgent, tool, "call-1", `{}`), func(jobbatch.Result) { called = true }, func(func(jobbatch.Result)) (jobbatch.Execution, error) {
				called = true
				return countingExec{}, nil
			})
			require.NoError(t, err)
			require.True(t, called, "the legacy start ran")
			require.Empty(t, w.ledger.logCopy(), "legacy path writes no EFFECT rows")
			require.Zero(t, w.ledger.decisionCount())
		})
	}
}

func TestEffectReplayEntitlementPinnedToFamilyAndTool(t *testing.T) {
	ctx := t.Context()
	registry := NewAdapterRegistry()
	require.NoError(t, registry.Register(AdapterRegistration{
		Family: batchdispatch.KindGeneric, Tool: "mcp__search", Version: BuiltinAdapterVersion,
		Replay: EffectReadOnlyReplay,
	}))

	allowed := newEffectWorld(t, batchdispatch.KindGeneric, registry)
	allowedLaunch := effectLaunch(batchdispatch.KindGeneric, "mcp__search", "call-1", `{}`)
	allowedOp := operationOf(t, allowed.gate, allowedLaunch)
	_, err := allowed.ledger.PrepareEffect(ctx, allowedOp)
	require.NoError(t, err)
	require.NoError(t, allowed.ledger.DispatchEffect(ctx, allowedOp))
	require.NoError(t, allowed.startAwait(allowedLaunch))
	require.EqualValues(t, 1, atomic.LoadInt32(&allowed.effects))

	blocked := newEffectWorld(t, batchdispatch.KindGeneric, registry)
	blockedLaunch := effectLaunch(batchdispatch.KindGeneric, "mcp__write", "call-1", `{}`)
	blockedOp := operationOf(t, blocked.gate, blockedLaunch)
	_, err = blocked.ledger.PrepareEffect(ctx, blockedOp)
	require.NoError(t, err)
	require.NoError(t, blocked.ledger.DispatchEffect(ctx, blockedOp))
	_, err = blocked.start(blockedLaunch)
	var startErr *batchdispatch.StartError
	require.ErrorAs(t, err, &startErr)
	require.Equal(t, CodeEffectUnknown, startErr.Code())
	require.Zero(t, atomic.LoadInt32(&blocked.effects), "an unregistered writable generic tool stays blocked")
	require.Equal(t, 1, blocked.ledger.decisionCount())
}

func TestEffectReceiverExecuteSeesCallerCancellation(t *testing.T) {
	var sawErr error
	registry := NewAdapterRegistry()
	require.NoError(t, registry.Register(AdapterRegistration{
		Family: batchdispatch.KindGeneric, Tool: "mcp__search", Version: BuiltinAdapterVersion,
		Replay: EffectReceiverDedup,
		Lookup: func(context.Context, string, string) (jobbatch.Result, bool, error) {
			return jobbatch.Result{}, false, nil
		},
		Execute: func(ctx context.Context, _, _ string) (jobbatch.Result, error) {
			sawErr = ctx.Err()
			return jobbatch.Result{}, ctx.Err()
		},
		Retry: receiverExecuteMustNotRun,
	}))
	world := newEffectWorld(t, batchdispatch.KindGeneric, registry)
	launch := effectLaunch(batchdispatch.KindGeneric, "mcp__search", "call-1", `{}`)
	op := operationOf(t, world.gate, launch)
	_, err := world.ledger.PrepareEffect(t.Context(), op)
	require.NoError(t, err)
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = world.exec.Start(cancelled, launch, world.report)
	require.Error(t, err)
	require.ErrorIs(t, sawErr, context.Canceled, "receiver execute sees the caller cancellation")
	require.Zero(t, atomic.LoadInt32(&world.effects))
	require.Equal(t, resume.EffectUnknown, world.ledger.snapshot(op).state)
}

func runReceiverInitialExecutionCase(t *testing.T, kind, tool string, launch jobbatch.Launch) {
	t.Helper()
	var calls int32
	var key, digest string
	var world *effectWorld
	registry := NewAdapterRegistry()
	require.NoError(t, registry.Register(AdapterRegistration{
		Family: kind, Tool: tool, Version: BuiltinAdapterVersion, Replay: EffectReceiverDedup,
		Lookup: func(context.Context, string, string) (jobbatch.Result, bool, error) {
			return jobbatch.Result{}, false, nil
		},
		Execute: func(_ context.Context, k, d string) (jobbatch.Result, error) {
			atomic.AddInt32(&calls, 1)
			key, digest = k, d
			world.ledger.log("receiver-execute")
			return jobbatch.Result{State: jobbatch.StateCompleted, Code: "receiver_initial"}, nil
		},
		Retry: receiverExecuteMustNotRun,
	}))
	world = newEffectWorld(t, kind, registry)
	op := operationOf(t, world.gate, launch)
	require.NoError(t, world.startAwait(launch))
	require.Zero(t, atomic.LoadInt32(&world.effects), "receiver dispatch never calls the ordinary family")
	require.EqualValues(t, 1, atomic.LoadInt32(&calls))
	require.Equal(t, op.IdempotencyKey, key)
	require.Equal(t, op.InputDigest, digest)
	requireOrder(t, world.ledger.logCopy(), "dispatch", "receiver-execute", "record", "project")
	rec := world.ledger.snapshot(op)
	require.Equal(t, resume.EffectRecorded, rec.state)
	require.NotNil(t, rec.result)
	require.Equal(t, "receiver_initial", rec.result.Code)
	world.ledger.resetLog()
	require.NoError(t, world.startAwait(launch))
	require.EqualValues(t, 1, atomic.LoadInt32(&calls), "replay never re-executes the receiver operation")
	require.Zero(t, atomic.LoadInt32(&world.effects))
	require.NotContains(t, world.ledger.logCopy(), "receiver-execute")

	errRegistry := NewAdapterRegistry()
	require.NoError(t, errRegistry.Register(AdapterRegistration{
		Family: kind, Tool: tool, Version: BuiltinAdapterVersion, Replay: EffectReceiverDedup,
		Lookup: func(context.Context, string, string) (jobbatch.Result, bool, error) {
			return jobbatch.Result{}, false, nil
		},
		Execute: func(context.Context, string, string) (jobbatch.Result, error) {
			return jobbatch.Result{}, errors.New("receiver execute failed")
		},
		Retry: receiverExecuteMustNotRun,
	}))
	errWorld := newEffectWorld(t, kind, errRegistry)
	errOp := operationOf(t, errWorld.gate, launch)
	_, err := errWorld.start(launch)
	var startErr *batchdispatch.StartError
	require.ErrorAs(t, err, &startErr)
	require.Equal(t, CodeEffectUnknown, startErr.Code())
	require.Zero(t, atomic.LoadInt32(&errWorld.effects), "failed receiver execute never calls the family")
	require.Equal(t, resume.EffectUnknown, errWorld.ledger.snapshot(errOp).state)
	require.Equal(t, 1, errWorld.ledger.decisionCount())
}

func (l *fakeEffectLedger) RecordStepPlanWithJoins(_ context.Context, rec resume.StepPlanRecord, joins []resume.Join) ([]resume.JoinRecord, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, j := range joins {
		if j.AssistantMessageID == "missing" {
			return nil, resume.ErrJoinBindingMismatch
		}
		if existing, ok := l.joins[joinKeyOf(j.JoinKey)]; ok && (existing.RootID != j.RootID || existing.NodeID != j.NodeID || existing.Token != j.Token || existing.ChildSessionID != j.ChildSessionID || existing.ChildRootID != j.ChildRootID || existing.HistoryCursor != j.HistoryCursor) {
			return nil, resume.ErrJoinConflict
		}
	}
	key := stepPlanKey(rec)
	if existing, ok := l.steps[key]; ok && (existing.PlanDigest != rec.PlanDigest || existing.Budget != rec.Budget) {
		return nil, resume.ErrEffectStepMismatch
	}
	if _, ok := l.steps[key]; !ok {
		l.steps[key] = rec
		l.log("step-plan")
	}
	out := make([]resume.JoinRecord, len(joins))
	for i, j := range joins {
		k := joinKeyOf(j.JoinKey)
		r, ok := l.joins[k]
		if !ok {
			r = resume.JoinRecord{Join: j}
			l.joins[k] = r
			l.log("join")
		}
		out[i] = r
	}
	return out, nil
}

func (l *fakeEffectLedger) stepCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.steps)
}

func TestEffectPlanStepInvalidJoinLeavesNoRows(t *testing.T) {
	w := newEffectWorld(t, batchdispatch.KindAgent, nil)
	invalid := stepPlanFixture()
	invalid.AssistantMessageID = "missing"
	_, err := w.gate.PlanStep(t.Context(), invalid)
	require.ErrorIs(t, err, resume.ErrJoinBindingMismatch)
	require.Zero(t, w.ledger.stepCount())
	require.Zero(t, w.ledger.joinCount())
	require.Zero(t, w.ledger.opCount())
	valid := stepPlanFixture()
	_, err = w.gate.PlanStep(t.Context(), valid)
	require.NoError(t, err)
	require.Equal(t, 1, w.ledger.stepCount())
	require.Equal(t, 2, w.ledger.joinCount())
	require.Equal(t, 2, w.ledger.opCount())
}

func TestEffectAdapterVersionSelectsExactRegistration(t *testing.T) {
	registry := NewAdapterRegistry()
	for _, version := range []string{"1", "2"} {
		require.NoError(t, registry.Register(AdapterRegistration{Family: batchdispatch.KindGeneric, Tool: "view", Version: version, Replay: EffectReadOnlyReplay}))
	}
	identity := resume.AdapterIdentity(batchdispatch.KindGeneric, "view")
	for _, version := range []string{"1", "2"} {
		got, ok := registry.retryRegistration(resume.EffectRecord{Operation: resume.Operation{AdapterName: identity, AdapterVersion: version}})
		require.True(t, ok)
		require.Equal(t, version, got.version)
	}
	_, ok := registry.retryRegistration(resume.EffectRecord{Operation: resume.Operation{AdapterName: identity, AdapterVersion: "3"}})
	require.False(t, ok)
}

func (l *fakeEffectLedger) DeliverJoin(_ context.Context, key resume.JoinKey, receipt string, revision int64, generation resume.JoinKey) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if generation.AssistantMessageID != key.AssistantMessageID || generation.ToolCallID != key.ToolCallID || generation.CallPosition != key.CallPosition {
		return false, resume.ErrJoinConflict
	}
	existing, ok := l.joins[joinKeyOf(key)]
	if !ok {
		return false, resume.ErrValidation
	}
	if existing.ReceiptMessageID != "" {
		if existing.ReceiptMessageID != receipt || existing.ReceiptAssistantMessageID != generation.AssistantMessageID {
			return false, resume.ErrJoinConflict
		}
		return true, nil
	}
	existing.ReceiptMessageID = receipt
	existing.ReceiptRevision = revision
	existing.ReceiptAssistantMessageID = generation.AssistantMessageID
	existing.ReceiptToolCallID = generation.ToolCallID
	existing.ReceiptCallPosition = generation.CallPosition
	l.joins[joinKeyOf(key)] = existing
	l.log("deliver")
	return false, nil
}

func TestReceiverUnknownStoreFailureNeverRecordsTerminal(t *testing.T) {
	sentinel := errors.New("decision store down")
	registry := NewAdapterRegistry()
	require.NoError(t, registry.Register(AdapterRegistration{
		Family: batchdispatch.KindGeneric, Tool: "view", Version: BuiltinAdapterVersion, Replay: EffectReceiverDedup,
		Lookup: func(context.Context, string, string) (jobbatch.Result, bool, error) {
			return jobbatch.Result{}, false, nil
		},
		Execute: func(context.Context, string, string) (jobbatch.Result, error) {
			return jobbatch.Result{}, errors.New("receiver failed")
		},
		Retry: func(context.Context, string, string) (jobbatch.Result, error) {
			return jobbatch.Result{}, errors.New("no retry")
		},
	}))
	world := newEffectWorld(t, batchdispatch.KindGeneric, registry)
	launch := effectLaunch(batchdispatch.KindGeneric, "view", "call-1", `{}`)
	op := operationOf(t, world.gate, launch)
	_, err := world.ledger.PrepareEffect(context.Background(), op)
	require.NoError(t, err)
	world.ledger.unknownErr = sentinel
	_, err = world.exec.Start(context.Background(), launch, world.report)
	require.Error(t, err)
	require.ErrorIs(t, err, sentinel, "the store error surfaces")
	var startErr *batchdispatch.StartError
	require.ErrorAs(t, err, &startErr)
	require.Equal(t, CodeEffectUnknown, startErr.Code())
	require.Zero(t, world.ledger.recordAttempts, "Guard must not record a definitive result")
	rec := world.ledger.snapshot(op)
	require.Equal(t, resume.EffectDispatched, rec.state, "the operation stays dispatched; no decision or result")
	require.Nil(t, rec.result)
	require.Zero(t, world.ledger.decisionCount())
}

// P1: the effect guard runs Begin (and therefore resumeUnknown's receiver
// Lookup/Retry) BEFORE the router validates the receiver and resolves the
// pinned leaf. With the gate's receiver validation hook refusing the launch,
// nothing may cross the effect boundary: no lookup, no durable retry intent,
// no receiver retry, and no unknown decision.
func TestEffectGuardValidatesReceiverBeforeBegin(t *testing.T) {
	adapters := NewAdapterRegistry()
	var lookupCalls, retryCalls int32
	require.NoError(t, adapters.Register(AdapterRegistration{
		Family: batchdispatch.KindGeneric, Tool: "mcp__search", Version: BuiltinAdapterVersion, Replay: EffectReceiverDedup,
		Lookup: func(context.Context, string, string) (jobbatch.Result, bool, error) {
			atomic.AddInt32(&lookupCalls, 1)
			return jobbatch.Result{}, false, nil
		},
		Execute: receiverExecuteMustNotRun,
		Retry: func(_ context.Context, _, _ string) (jobbatch.Result, error) {
			atomic.AddInt32(&retryCalls, 1)
			return jobbatch.Result{State: jobbatch.StateCompleted, Code: "receiver_retried"}, nil
		},
	}))
	w := newEffectWorld(t, batchdispatch.KindGeneric, adapters)
	w.gate = w.gate.UseReceiverValidation(func(context.Context, jobbatch.Launch, LeafPayload) error {
		return errors.New("pinned leaf unresolved")
	})
	launch := effectLaunch(batchdispatch.KindGeneric, "mcp__search", "call-1", `{}`)
	op := operationOf(t, w.gate, launch)
	// A durable unknown outcome exists: the unsafe path would Lookup and then
	// run the receiver Retry under the uncancellable write context.
	_, err := w.ledger.PrepareEffect(context.Background(), op)
	require.NoError(t, err)
	require.NoError(t, w.ledger.DispatchEffect(context.Background(), op))
	_, err = w.ledger.RecordEffectUnknown(context.Background(), op)
	require.NoError(t, err)
	before := w.ledger.snapshot(op)

	_, err = w.start(launch)
	var startErr *batchdispatch.StartError
	require.ErrorAs(t, err, &startErr)
	require.Equal(t, batchdispatch.CodeNoLeaf, startErr.Code(),
		"an unresolved receiver is refused before any effect boundary crossing")
	require.Zero(t, atomic.LoadInt32(&lookupCalls), "an unresolved leaf never reaches Lookup")
	require.Zero(t, atomic.LoadInt32(&retryCalls), "Retry never runs for an unresolved leaf")
	after := w.ledger.snapshot(op)
	require.Equal(t, before, after, "the refused start leaves the durable effect row untouched")
	require.Zero(t, atomic.LoadInt32(&w.effects))
}

// The receiver Retry must never run for an unresolved leaf even when the
// unknown state was reached through the durable recovery path.
func TestResumeUnknownRefusesRetryForUnresolvedLeaf(t *testing.T) {
	adapters := NewAdapterRegistry()
	var lookupCalls, retryCalls int32
	require.NoError(t, adapters.Register(AdapterRegistration{
		Family: batchdispatch.KindGeneric, Tool: "mcp__search", Version: BuiltinAdapterVersion, Replay: EffectReceiverDedup,
		Lookup: func(context.Context, string, string) (jobbatch.Result, bool, error) {
			atomic.AddInt32(&lookupCalls, 1)
			return jobbatch.Result{}, false, nil
		},
		Execute: receiverExecuteMustNotRun,
		Retry: func(_ context.Context, _, _ string) (jobbatch.Result, error) {
			atomic.AddInt32(&retryCalls, 1)
			return jobbatch.Result{State: jobbatch.StateCompleted, Code: "receiver_retried"}, nil
		},
	}))
	w := newEffectWorld(t, batchdispatch.KindGeneric, adapters)
	w.gate = w.gate.UseReceiverValidation(func(context.Context, jobbatch.Launch, LeafPayload) error {
		return errors.New("pinned leaf unresolved")
	})
	launch := effectLaunch(batchdispatch.KindGeneric, "mcp__search", "call-1", `{}`)
	op := operationOf(t, w.gate, launch)
	_, err := w.ledger.PrepareEffect(context.Background(), op)
	require.NoError(t, err)
	require.NoError(t, w.ledger.DispatchEffect(context.Background(), op))
	rec := w.ledger.snapshot(op)
	decision, err := w.gate.resumeUnknown(context.Background(), context.Background(), resume.EffectRecord{
		Operation: op, State: rec.state,
	}, op)
	require.NoError(t, err)
	require.Equal(t, EffectBlocked, decision.Disposition, "an unresolved leaf blocks instead of retrying")
	require.NotEmpty(t, decision.DecisionID)
	require.Equal(t, 1, w.ledger.decisionCount())
	require.Zero(t, atomic.LoadInt32(&lookupCalls))
	require.Zero(t, atomic.LoadInt32(&retryCalls))
}

// P1: resumeUnknown runs the receiver Lookup and Retry on the uncancellable
// write context inherited from the guard, so an already-cancelled caller
// pushes receiver work that can never be cancelled back.
func TestResumeUnknownLookupHonorsCallerCancellation(t *testing.T) {
	adapters := NewAdapterRegistry()
	var lookupCalls, retryCalls atomic.Int32
	require.NoError(t, adapters.Register(AdapterRegistration{
		Family: batchdispatch.KindGeneric, Tool: "mcp__search", Version: BuiltinAdapterVersion, Replay: EffectReceiverDedup,
		Lookup: func(_ context.Context, _, _ string) (jobbatch.Result, bool, error) {
			lookupCalls.Add(1)
			return jobbatch.Result{}, false, nil
		},
		Execute: receiverExecuteMustNotRun,
		Retry: func(_ context.Context, _, _ string) (jobbatch.Result, error) {
			retryCalls.Add(1)
			return jobbatch.Result{State: jobbatch.StateCompleted, Code: "ok"}, nil
		},
	}))
	w := newEffectWorld(t, batchdispatch.KindGeneric, adapters)
	launch := effectLaunch(batchdispatch.KindGeneric, "mcp__search", "call-1", `{}`)
	op := operationOf(t, w.gate, launch)
	_, err := w.ledger.PrepareEffect(context.Background(), op)
	require.NoError(t, err)
	require.NoError(t, w.ledger.DispatchEffect(context.Background(), op))

	// Cancelled attempt: no receiver callback runs, no retry intent, no
	// unknown decision -- the ledger must stay untouched and the error must
	// not be a retry exhaustion.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cancel()
	_, err = w.exec.Start(ctx, launch, w.report)
	var startErr *batchdispatch.StartError
	require.ErrorAs(t, err, &startErr)
	require.NotErrorIs(t, err, resume.ErrEffectRetryExhausted)
	require.Equal(t, int32(0), lookupCalls.Load(), "a cancelled caller runs no receiver callback")
	rec, err := w.ledger.PrepareEffect(context.Background(), op)
	require.NoError(t, err)
	require.Equal(t, int64(0), rec.RetryCount, "the cancelled attempt consumes no retry budget")
	require.Equal(t, resume.EffectDispatched, rec.State, "the cancelled attempt records no decision")
	require.Equal(t, 0, w.ledger.decisionCount())

	// Live attempt on the same operation: the single retry is still
	// available and applies.
	_, err = w.exec.Start(context.Background(), launch, w.report)
	require.NoError(t, err)
	require.Equal(t, int32(1), lookupCalls.Load())
	require.Equal(t, int32(1), retryCalls.Load(), "the live attempt gets its one retry")
	rec, err = w.ledger.PrepareEffect(context.Background(), op)
	require.NoError(t, err)
	require.Equal(t, int64(1), rec.RetryCount)
	require.Equal(t, resume.EffectRecorded, rec.State)
	require.NotNil(t, rec.Result)
	require.Equal(t, jobbatch.StateCompleted, rec.Result.State)
}

// A caller cancelled while the receiver lookup ran must not commit the retry
// intent: the budget stays whole for the next live attempt.
func TestResumeUnknownCancelledDuringLookupKeepsRetryBudget(t *testing.T) {
	adapters := NewAdapterRegistry()
	var cancelCall context.CancelFunc
	var lookupCalls, retryCalls atomic.Int32
	require.NoError(t, adapters.Register(AdapterRegistration{
		Family: batchdispatch.KindGeneric, Tool: "mcp__search", Version: BuiltinAdapterVersion, Replay: EffectReceiverDedup,
		Lookup: func(_ context.Context, _, _ string) (jobbatch.Result, bool, error) {
			if lookupCalls.Add(1) == 1 {
				cancelCall()
			}
			return jobbatch.Result{}, false, nil
		},
		Execute: receiverExecuteMustNotRun,
		Retry: func(_ context.Context, _, _ string) (jobbatch.Result, error) {
			retryCalls.Add(1)
			return jobbatch.Result{State: jobbatch.StateCompleted, Code: "ok"}, nil
		},
	}))
	w := newEffectWorld(t, batchdispatch.KindGeneric, adapters)
	launch := effectLaunch(batchdispatch.KindGeneric, "mcp__search", "call-1", `{}`)
	op := operationOf(t, w.gate, launch)
	_, err := w.ledger.PrepareEffect(context.Background(), op)
	require.NoError(t, err)
	require.NoError(t, w.ledger.DispatchEffect(context.Background(), op))
	rec := resume.EffectRecord{Operation: op, State: w.ledger.snapshot(op).state}

	callCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cancelCall = cancel
	_, err = w.gate.resumeUnknown(context.Background(), callCtx, rec, op)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, retryCalls.Load(), "no receiver retry runs for a cancelled caller")
	got, err := w.ledger.PrepareEffect(context.Background(), op)
	require.NoError(t, err)
	require.Equal(t, int64(0), got.RetryCount, "the cancelled attempt consumes no retry budget")
	require.Equal(t, 0, w.ledger.decisionCount())

	_, err = w.gate.resumeUnknown(context.Background(), context.Background(), rec, op)
	require.NoError(t, err)
	require.Equal(t, int32(1), retryCalls.Load(), "the live attempt gets its one retry")
	got, err = w.ledger.PrepareEffect(context.Background(), op)
	require.NoError(t, err)
	require.Equal(t, int64(1), got.RetryCount)
}
