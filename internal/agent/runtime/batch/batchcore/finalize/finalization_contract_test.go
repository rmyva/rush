package finalize

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst/gate"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchlife"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	sessionfacade "github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	session "github.com/PHPCraftdream/rush/internal/session/service"
)

// unfilteredHoldSource answers every kind query with all of its keys, like a
// source that does not honour the requested kinds.
type unfilteredHoldSource struct{ fakeHoldSource }

func (f *unfilteredHoldSource) OwnerKeys(...BatchRootHoldOwnerKind) []BatchRootHoldOwnerKey {
	return f.keys
}

// TestFinalizationBatchRootHoldsEmptyOwnerIgnoresLiveExecutions: an empty
// owner means zero owned holds even while a live execution key would
// over-count a named owner.
// Revert: drop the empty-owner guard in the batch-root provider -> the live
// execution counts for "" too -> count 1 fails.
func TestFinalizationBatchRootHoldsEmptyOwnerIgnoresLiveExecutions(t *testing.T) {
	source := &fakeHoldSource{
		keys:       []BatchRootHoldOwnerKey{{Kind: BatchRootHoldOwnerExecution, Instance: "exec-1"}},
		leaseRoots: map[jobbatch.ID]struct{}{},
		owners:     map[jobbatch.ID]string{},
	}
	provider := NewFinalizationBatchRootHoldsProviderFromSource(source)
	if count, err := provider(context.Background(), ""); err != nil || count != 0 {
		t.Fatalf("empty owner: got (%d, %v), want (0, nil)", count, err)
	}
	if count, err := provider(context.Background(), "s1"); err != nil || count != 1 {
		t.Fatalf("named owner: got (%d, %v), want the execution counted once", count, err)
	}
}

// TestFinalizationBatchRootHoldsIgnoresOtherOwnerKinds: only root and
// execution owners are hold sources; any other kind a source hands back is
// skipped, never attributed through the lease ledger.
// Revert: drop the kind filter -> the "call" owner is looked up in the empty
// ledger and the count fails closed with an error.
func TestFinalizationBatchRootHoldsIgnoresOtherOwnerKinds(t *testing.T) {
	source := &unfilteredHoldSource{fakeHoldSource{
		keys: []BatchRootHoldOwnerKey{
			{Kind: "call", Instance: "call-1"},
			{Kind: "construction", Instance: "build-1"},
			{Kind: BatchRootHoldOwnerRoot, Instance: "root-1"},
		},
		leaseRoots: map[jobbatch.ID]struct{}{"root-1": {}},
		owners:     map[jobbatch.ID]string{"root-1": "s1"},
	}}
	count, err := NewFinalizationBatchRootHoldsProviderFromSource(source)(context.Background(), "s1")
	if err != nil || count != 1 {
		t.Fatalf("got (%d, %v), want only the root counted", count, err)
	}
}

// TestFinalizationBatchRootHoldsRootMissingFromTheLedgerFailsEvenWithAnOwner:
// a root owner that the lease ledger does not know is unattributable even when
// the ownership registry names a session for it.
// Revert: skip the lease ledger membership check -> the registry owner
// attributes the root and the count succeeds.
func TestFinalizationBatchRootHoldsRootMissingFromTheLedgerFailsEvenWithAnOwner(t *testing.T) {
	source := &fakeHoldSource{
		keys:       []BatchRootHoldOwnerKey{{Kind: BatchRootHoldOwnerRoot, Instance: "root-x"}},
		leaseRoots: map[jobbatch.ID]struct{}{},
		owners:     map[jobbatch.ID]string{"root-x": "s1"},
	}
	count, err := NewFinalizationBatchRootHoldsProviderFromSource(source)(context.Background(), "s1")
	if count != 0 || !errors.Is(err, FinalizationHoldsUnattributableError()) {
		t.Fatalf("got (%d, %v), want (0, unattributable)", count, err)
	}
}

// publishFailTurn fails the final publication with err.
type publishFailTurn struct {
	*fakeWaitTurn
	err error
}

func (f *publishFailTurn) Publish(scopeChanged *bool) func(context.Context, gate.Candidate) error {
	_ = f.fakeWaitTurn.Publish(scopeChanged) // keep counting the invocation
	return func(context.Context, gate.Candidate) error { return f.err }
}

// composeFailTurn fails the recomposition with err.
type composeFailTurn struct {
	*fakeWaitTurn
	err error
}

func (f *composeFailTurn) Compose(context.Context, *FinalizationExecution) error {
	f.composed++
	return f.err
}

// scopeChangedOnceTurn refuses the first publication as a durable "not yet".
type scopeChangedOnceTurn struct {
	*fakeWaitTurn
	refused bool
}

func (f *scopeChangedOnceTurn) Publish(scopeChanged *bool) func(context.Context, gate.Candidate) error {
	f.publishCalls++
	return func(context.Context, gate.Candidate) error {
		if !f.refused {
			f.refused = true
			*scopeChanged = true
			return gate.ErrFinalizationScopeChanged
		}
		f.published++
		return nil
	}
}

type countingSettler struct{ calls int }

func (s *countingSettler) SettleFinalizationDebts(context.Context, string) (int, error) {
	s.calls++
	return 0, nil
}

var _ sessionfacade.AgentFinalizationDebtSettler = (*countingSettler)(nil)

// staleStamp returns a gate whose candidate stamp is stale against quiet facts,
// so every seal attempt answers Compose.
func staleStampTurn(t *testing.T) *fakeWaitTurn {
	t.Helper()
	g := gate.New(1)
	durable := uint64(1)
	facts := func(context.Context) (gate.Facts, error) {
		return gate.Facts{Complete: true, DurableRevision: durable}, nil
	}
	stamp, err := g.BeginCandidate(context.Background(), facts)
	if err != nil {
		t.Fatalf("BeginCandidate: %v", err)
	}
	durable = 2
	return &fakeWaitTurn{
		execution: &FinalizationExecution{SessionID: "s1", LogicalID: "l1", Gate: g, Read: facts},
		stamp:     stamp,
		candidate: gate.Candidate{MessageID: "message", Hash: "hash"},
	}
}

// TestRunFinalizationWaitAcceptsAnAlreadySealedGateWithoutPublishingAgain:
// sealing twice is idempotent: the second run answers accepted, not an error,
// and publishes nothing more.
// Revert: drop the sealed-gate branch -> the second run returns "finalization
// seal failed: ..." and the nil-error assertion fails.
func TestRunFinalizationWaitAcceptsAnAlreadySealedGateWithoutPublishingAgain(t *testing.T) {
	turn := newWaitTurn(t, quietFactsReader)
	deps := FinalizationWaitLoopDeps{PollInterval: time.Millisecond, MaxRecompositions: -1}
	if err := RunFinalizationWait(context.Background(), turn, deps); err != nil {
		t.Fatalf("first run: %v", err)
	}
	var phases []FinalizationWaitPhase
	deps.OnState = func(st FinalizationWaitStatus) { phases = append(phases, st.Phase) }
	if err := RunFinalizationWait(context.Background(), turn, deps); err != nil {
		t.Fatalf("second run over a sealed gate must be idempotent: %v", err)
	}
	if turn.published != 1 {
		t.Fatalf("a sealed gate must not publish again: %d", turn.published)
	}
	if turn.composed != 0 {
		t.Fatalf("an already sealed gate must not recompose: %d", turn.composed)
	}
	// Each run requests the publish closure exactly once; only the first run
	// executes it.
	if turn.publishCalls != 2 {
		t.Fatalf("two runs must request the publish closure once each: %d", turn.publishCalls)
	}
	if len(phases) == 0 || phases[len(phases)-1] != FinalizationPhaseAccepted {
		t.Fatalf("the second run must report accepted: %v", phases)
	}
}

// TestRunFinalizationWaitReturnsASealFailure: a failed final publication stops
// the loop with the wrapped cause.
// Revert: swallow the seal error in the loop -> nil error fails.
func TestRunFinalizationWaitReturnsASealFailure(t *testing.T) {
	boom := errors.New("publication refused")
	turn := &publishFailTurn{fakeWaitTurn: newWaitTurn(t, quietFactsReader), err: boom}
	var phases []FinalizationWaitPhase
	err := RunFinalizationWait(context.Background(), turn, FinalizationWaitLoopDeps{
		PollInterval:      time.Millisecond,
		MaxRecompositions: -1,
		OnState:           func(st FinalizationWaitStatus) { phases = append(phases, st.Phase) },
	})
	if !errors.Is(err, boom) {
		t.Fatalf("got %v, want the publication error wrapped", err)
	}
	if len(phases) == 0 || phases[len(phases)-1] != FinalizationPhaseFailed {
		t.Fatalf("the last phase must be failed: %v", phases)
	}
	// The closure is requested once but never executes; no recomposition.
	if turn.publishCalls != 1 || turn.published != 0 || turn.composed != 0 {
		t.Fatalf("seal-failure calls = (pub %d, ran %d, composed %d), want (1, 0, 0)",
			turn.publishCalls, turn.published, turn.composed)
	}
}

// TestRunFinalizationWaitNegativeBudgetMeansTheDefault: a negative
// MaxRecompositions selects DefaultFinalizationMaxRecompositions, not zero.
// Revert: drop the default substitution -> a negative budget refuses at once
// and composes nothing.
func TestRunFinalizationWaitNegativeBudgetMeansTheDefault(t *testing.T) {
	turn := staleStampTurn(t)
	err := RunFinalizationWait(context.Background(), turn, FinalizationWaitLoopDeps{
		PollInterval:      time.Millisecond,
		MaxRecompositions: -1,
	})
	if !errors.Is(err, FinalizationRecomposeLimitError()) {
		t.Fatalf("got %v, want the recompose limit after the budget is spent", err)
	}
	if turn.composed != DefaultFinalizationMaxRecompositions {
		t.Fatalf("composed %d times, want the default budget %d", turn.composed, DefaultFinalizationMaxRecompositions)
	}
}

// TestRunFinalizationWaitReturnsAComposeFailure: a failed recomposition stops
// the loop with its own error.
// Revert: ignore the compose error -> the loop keeps composing until the limit
// and the error is the limit sentinel instead.
func TestRunFinalizationWaitReturnsAComposeFailure(t *testing.T) {
	boom := errors.New("compose failed")
	turn := &composeFailTurn{fakeWaitTurn: staleStampTurn(t), err: boom}
	err := RunFinalizationWait(context.Background(), turn, FinalizationWaitLoopDeps{
		PollInterval:      time.Millisecond,
		MaxRecompositions: 5,
	})
	if !errors.Is(err, boom) {
		t.Fatalf("got %v, want the compose error", err)
	}
	if turn.composed != 1 {
		t.Fatalf("composed %d times, want exactly one failed attempt", turn.composed)
	}
}

// TestRunFinalizationWaitNotYetSettlesAndWaitsWithoutSpendingBudget: a
// publication refused as a durable "not yet" settles debts and waits instead
// of recomposing.
// Revert: drop the scopeChanged branch -> the first phase after the refusal is
// composing and no debt is settled.
func TestRunFinalizationWaitNotYetSettlesAndWaitsWithoutSpendingBudget(t *testing.T) {
	turn := &scopeChangedOnceTurn{fakeWaitTurn: newWaitTurn(t, quietFactsReader)}
	settler := &countingSettler{}
	var phases []FinalizationWaitPhase
	_ = RunFinalizationWait(context.Background(), turn, FinalizationWaitLoopDeps{
		PollInterval:      time.Millisecond,
		MaxRecompositions: 1,
		Settler:           settler,
		OnState:           func(st FinalizationWaitStatus) { phases = append(phases, st.Phase) },
	})
	if len(phases) < 2 || phases[0] != FinalizationPhaseSealing || phases[1] != FinalizationPhaseWaiting {
		t.Fatalf("the refusal must lead to waiting, not composing: %v", phases)
	}
	// Exact not-yet accounting: one settle and one Publish request. The retry
	// after the wait recomposes because the fake never refreshes its stamp, so
	// the composed count is not part of this contract.
	if settler.calls != 1 || turn.publishCalls != 1 {
		t.Fatalf("not-yet calls = (settle %d, pub %d), want (1, 1)", settler.calls, turn.publishCalls)
	}
}

// TestRunFinalizationWaitStatusCarriesTheFactFlags: every observed status
// reports the held-question and cancelled flags of the facts it came from.
// Revert: drop either flag from the status -> that flag assertion fails.
func TestRunFinalizationWaitStatusCarriesTheFactFlags(t *testing.T) {
	observe := func(t *testing.T, turn *fakeWaitTurn) []FinalizationWaitStatus {
		t.Helper()
		var seen []FinalizationWaitStatus
		_ = RunFinalizationWait(context.Background(), turn, FinalizationWaitLoopDeps{
			PollInterval:      time.Millisecond,
			MaxRecompositions: -1,
			OnState:           func(st FinalizationWaitStatus) { seen = append(seen, st) },
		})
		if len(seen) == 0 {
			t.Fatal("no status observed")
		}
		return seen
	}
	t.Run("held question", func(t *testing.T) {
		for _, st := range observe(t, newWaitTurn(t, heldQuestionFactsReader)) {
			if !st.HeldQuestion || st.Cancelled {
				t.Fatalf("status %+v must carry held=true cancelled=false from the facts", st)
			}
		}
	})
	t.Run("cancelled", func(t *testing.T) {
		// The candidate begins on quiet facts; the facts then turn cancelled.
		turn := newWaitTurn(t, quietFactsReader)
		turn.execution.Read = func(context.Context) (gate.Facts, error) {
			return gate.Facts{Complete: true, Cancelled: true}, nil
		}
		for _, st := range observe(t, turn) {
			if !st.Cancelled || st.HeldQuestion {
				t.Fatalf("status %+v must carry cancelled=true held=false from the facts", st)
			}
		}
	})
}

// TestFinalizationComponentStartExecutionRunsTheRecoveryHook: a started
// execution passes through the recovery hook exactly once, before it is
// registered.
// Revert: skip the recovery hook in StartExecution -> zero calls fail.
func TestFinalizationComponentStartExecutionRunsTheRecoveryHook(t *testing.T) {
	fixture, messages := newComponentFixture(t)
	component, err := NewFinalizationComponent(FinalizationComponentDeps{
		Conn: fixture.conn, Messages: messages, NoticeStore: sessionfacade.NewSessionNoticeStore(fixture.conn),
		BindScope:  func(context.Context, agentcall.SessionAgentCall) error { return nil },
		Record:     &fakeRecordPort{beginTxFn: func(ctx context.Context) (*sql.Tx, error) { return fixture.conn.BeginTx(ctx, nil) }},
		ScopeFacts: &fakeScopeFacts{complete: true},
	})
	if err != nil {
		t.Fatalf("assembly: %v", err)
	}
	var recovered []*FinalizationExecution
	component.recoverScope = func(_ context.Context, execution *FinalizationExecution) (session.AgentFinalizationRecovery, error) {
		recovered = append(recovered, execution)
		return session.AgentFinalizationRecovery(0), nil
	}
	call := agentcall.SessionAgentCall{SessionID: fixture.identity.SessionID, LogicalCallID: fixture.identity.LogicalCallID}
	call.FinalizationAuthorities = fixture.snapshot
	execCtx, unregister, err := component.StartExecution(fixture.boundCtx, call)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	defer unregister()
	if len(recovered) != 1 || recovered[0] != FinalizationExecutionFor(execCtx, call) {
		t.Fatalf("recovery calls = %d, want one call with the started execution", len(recovered))
	}
}

// durableFinalizationFacts is the optional owner-scoped durable fact source
// for the finalization wait-loop guard.
type durableFinalizationFacts struct {
	outstanding bool
	err         error
}

func (f *durableFinalizationFacts) DurableQuestionOutstandingForOwner(context.Context, string) (bool, error) {
	return f.outstanding, f.err
}

type durableQuestionWaitTurn struct {
	*fakeWaitTurn
	facts any
}

func (f *durableQuestionWaitTurn) DurableQuestionFacts() any { return f.facts }

// TestRunFinalizationWaitDurableQuestionPausesAndFailsClosed: a durable
// waiting/answered-unconsumed owner question pauses the seal through the
// shared guard, while an unreadable ledger refuses before any publish.
// Revert: remove the DurableQuestionOutstandingForOwner method on NodeBatchCutoverFacts -> the waiting-row assertion fails.
// Revert: replace `return resume.HasOutstandingQuestionForOwner(ctx, n.writer, owner)` with `return false, nil` -> the unreadable assertion fails.
func TestRunFinalizationWaitDurableQuestionPausesAndFailsClosed(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name      string
		facts     *durableFinalizationFacts
		wantPause bool
		wantErrIs error
	}{
		{name: "W/A outstanding", facts: &durableFinalizationFacts{outstanding: true}, wantPause: true},
		{name: "C consumed", facts: &durableFinalizationFacts{outstanding: false}},
		{name: "unreadable", facts: &durableFinalizationFacts{err: errors.New("ledger down")}, wantErrIs: batchlife.ErrDurableQuestionStateUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := newWaitTurn(t, quietFactsReader)
			turn := &durableQuestionWaitTurn{fakeWaitTurn: base, facts: tc.facts}
			err := RunFinalizationWait(ctx, turn, FinalizationWaitLoopDeps{
				PollInterval:      time.Millisecond,
				MaxRecompositions: -1,
			})
			if tc.wantPause {
				var awaiting *agentcall.AwaitingAnswerError
				if !errors.As(err, &awaiting) {
					t.Fatalf("durable question must pause the turn: %v", err)
				}
				if base.published != 0 {
					t.Fatalf("a durable pause must not publish: %d", base.published)
				}
				return
			}
			if tc.wantErrIs != nil {
				if !errors.Is(err, tc.wantErrIs) {
					t.Fatalf("unreadable ledger must fail closed with %v: got %v", tc.wantErrIs, err)
				}
				if !errors.Is(err, gate.ErrFinalizationFactsUnavailable) {
					t.Fatalf("unreadable ledger must surface facts-unavailable: %v", err)
				}
				if base.published != 0 {
					t.Fatalf("an unreadable ledger must not publish: %d", base.published)
				}
				return
			}
			if err != nil {
				t.Fatalf("consumed durable row must allow sealing: %v", err)
			}
			if base.published != 1 {
				t.Fatalf("consumed durable row seals once: %d", base.published)
			}
		})
	}
}
