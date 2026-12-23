package finalize

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst/gate"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchlife"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	sessionfacade "github.com/PHPCraftdream/rush/internal/session"
	session "github.com/PHPCraftdream/rush/internal/session/service"
)

const (
	// DefaultFinalizationPollInterval covers changes that are invisible to the
	// in-process change signal (work in other processes, quiet durable moves).
	DefaultFinalizationPollInterval = 2 * time.Second
	// DefaultFinalizationMaxRecompositions bounds a runaway recompose loop.
	DefaultFinalizationMaxRecompositions = 8
	// FinalizationHeldQuestionText is the stable pause question surfaced to
	// the operator when the driver holds an open question.
	FinalizationHeldQuestionText = "An owned question is awaiting an answer."
)

// FinalizationWaitPhase names one observable phase of the FinalizeTurn loop.
type FinalizationWaitPhase string

const (
	FinalizationPhaseSealing   FinalizationWaitPhase = "sealing"
	FinalizationPhaseWaiting   FinalizationWaitPhase = "waiting"
	FinalizationPhaseComposing FinalizationWaitPhase = "composing"
	FinalizationPhasePaused    FinalizationWaitPhase = "paused"
	FinalizationPhaseAccepted  FinalizationWaitPhase = "accepted"
	FinalizationPhaseFailed    FinalizationWaitPhase = "failed"
)

// FinalizationWaitStatus is one observable transition of the wait loop; the
// typed refusal cause is the seal reason derived from the facts the gate saw.
type FinalizationWaitStatus struct {
	Phase         FinalizationWaitPhase
	Reason        session.AgentFinalizationSealReason
	Descendants   int
	Debt          int
	PhysicalHolds int
	QueuedCalls   int
	HeldQuestion  bool
	Cancelled     bool
}

// FinalizationWaitLoopDeps carries the collaborators of the FinalizeTurn
// wait loop. The compose callback is not carried here: it stays behind the
// FinalizationWaitTurn port because it needs the agent-root turnStream.
type FinalizationWaitLoopDeps struct {
	// PollInterval bounds every wait; <=0 means DefaultFinalizationPollInterval.
	PollInterval time.Duration
	// MaxRecompositions bounds recompositions; <0 means the default, 0
	// legally forbids recomposition.
	MaxRecompositions int
	// Settler settles reaction debts once per wait entry (lane L3).
	Settler sessionfacade.AgentFinalizationDebtSettler
	// OnState is an optional observer of every phase transition.
	OnState func(FinalizationWaitStatus)
}

// errFinalizationRecomposeLimit refuses to keep recomposing a candidate that
// can never become fresh enough; it is a fail-closed stop, not a wait.
// Access it through FinalizationRecomposeLimitError: the sentinel stays
// private (no new exported mutable vars).
var errFinalizationRecomposeLimit = errors.New("finalization recomposition limit reached")

// FinalizationRecomposeLimitError returns the canonical recompose-limit
// sentinel; callers wrap it and compare with errors.Is.
func FinalizationRecomposeLimitError() error {
	return errFinalizationRecomposeLimit
}

// FinalizationWaitTurn is the child-owned port (6 members) the wait loop uses
// to reach the agent-root turn (internal/agent turnStream) and its two
// agent-root closures (finalizationPublishClosure,
// composeFinalizationCandidate in agent_tool.go). The agent root adapts
// turnStream to this port in finalization_wiring.go.
type FinalizationWaitTurn interface {
	Execution() *FinalizationExecution
	Stamp() gate.Stamp
	Candidate() gate.Candidate
	SessionID() string
	Publish(scopeChanged *bool) func(context.Context, gate.Candidate) error
	Compose(ctx context.Context, execution *FinalizationExecution) error
}

// FinalizationDurableQuestionFacts is the OPTIONAL capability a wait turn may
// provide to guard sealing against the durable resume ledger. Returning nil
// preserves the legacy in-memory/notice-only behavior.
type FinalizationDurableQuestionFacts interface {
	DurableQuestionFacts() any
}

// finalizationDurableQuestionRead wraps the gate facts read with the shared
// durable-question guard: an outstanding owner question turns the read into
// HeldQuestion (so TrySeal pauses instead of sealing), while an unreadable
// ledger fails the read closed. The guard runs only when the turn supplies
// optional facts, so existing fixtures without the capability are unchanged.
func finalizationDurableQuestionRead(turn FinalizationWaitTurn, base func(context.Context) (gate.Facts, error)) func(context.Context) (gate.Facts, error) {
	source, ok := turn.(FinalizationDurableQuestionFacts)
	if !ok {
		return base
	}
	facts := source.DurableQuestionFacts()
	if facts == nil {
		return base
	}
	return func(ctx context.Context) (gate.Facts, error) {
		result, err := base(ctx)
		if err != nil {
			return result, err
		}
		if err := batchlife.RefuseDurableQuestionAction(ctx, facts, turn.SessionID(), batchlife.DurableQuestionScopeOwner); err != nil {
			if errors.Is(err, batchlife.ErrDurableQuestionOutstanding) {
				result.HeldQuestion = true
				return result, nil
			}
			return gate.Facts{}, err
		}
		return result, nil
	}
}

// FinalizationCandidateRecorder is the OPTIONAL capability to record a
// provisional answer whose step-time write lost to a durable revision move.
type FinalizationCandidateRecorder interface {
	RecordDroppedCandidate(context.Context) error
}

func (d FinalizationWaitLoopDeps) status(phase FinalizationWaitPhase, f gate.Facts) FinalizationWaitStatus {
	return FinalizationWaitStatus{
		Phase:         phase,
		Reason:        MapFinalizationSealReason(f),
		Descendants:   f.Descendants,
		Debt:          f.Debt,
		PhysicalHolds: f.PhysicalHolds,
		QueuedCalls:   f.QueuedCalls,
		HeldQuestion:  f.HeldQuestion,
		Cancelled:     f.Cancelled,
	}
}

func (d FinalizationWaitLoopDeps) emit(phase FinalizationWaitPhase, f gate.Facts) {
	st := d.status(phase, f)
	if d.OnState != nil {
		d.OnState(st)
	}
	slog.Debug("Finalization wait entered",
		"phase", string(phase),
		"reason", st.Reason.String(),
		"descendants", st.Descendants,
		"debt", st.Debt,
		"physical_holds", st.PhysicalHolds,
		"queued_calls", st.QueuedCalls,
		"held_question", st.HeldQuestion,
		"cancelled", st.Cancelled,
	)
}

// RunFinalizationWait loops trySeal until the candidate is accepted, the turn
// pauses on a held question, the context is done, or a fail-closed error stops
// the loop. Every wait is bounded by the poll timer and the context.
// (Moved verbatim from internal/agent/finalization_wiring.go runFinalizationWait,
// task 225 finalwiring lane, with ts field and closure reads routed through the
// FinalizationWaitTurn port.)
func RunFinalizationWait(ctx context.Context, turn FinalizationWaitTurn, deps FinalizationWaitLoopDeps) error {
	execution := turn.Execution()
	if execution == nil {
		return fmt.Errorf("%w: finalization execution unavailable", gate.ErrFinalizationFactsUnavailable)
	}
	poll := deps.PollInterval
	if poll <= 0 {
		poll = DefaultFinalizationPollInterval
	}
	allowed := deps.MaxRecompositions
	if allowed < 0 {
		allowed = DefaultFinalizationMaxRecompositions
	}
	// scopeChanged remembers that the last publication refused as a durable
	// "not yet"; that compose verdict must not burn recomposition budget.
	// The closure runs only inside gate.TrySeal under its mutex.
	scopeChanged := false
	publish := turn.Publish(&scopeChanged)
	read := finalizationDurableQuestionRead(turn, execution.Read)
	for {
		// Status facts are read directly, without re-entering the gate:
		// that helper requires the gate's mutex, which this loop does not
		// hold; trySeal re-reads and refuses under the lock.
		facts, err := read(ctx)
		if err != nil {
			facts = gate.Facts{}
		}
		if err := ctx.Err(); err != nil {
			deps.emit(FinalizationPhaseFailed, facts)
			return ctx.Err()
		}
		deps.emit(FinalizationPhaseSealing, facts)
		verdict, err := execution.Gate.TrySeal(ctx, turn.Stamp(), turn.Candidate(), read, publish)
		if err != nil {
			// An already sealed gate answers Accepted plus ErrFinalizationSealed;
			// sealing twice is idempotent and must not publish again.
			if verdict == gate.Accepted && errors.Is(err, gate.ErrFinalizationSealed) {
				deps.emit(FinalizationPhaseAccepted, facts)
				return nil
			}
			deps.emit(FinalizationPhaseFailed, facts)
			return fmt.Errorf("finalization seal failed: %w", err)
		}
		switch verdict {
		case gate.Accepted:
			deps.emit(FinalizationPhaseAccepted, facts)
			return nil
		case gate.PauseQuestion:
			deps.emit(FinalizationPhasePaused, facts)
			return &agentcall.AwaitingAnswerError{Question: FinalizationHeldQuestionText, SessionID: turn.SessionID()}
		case gate.Compose:
			if scopeChanged {
				scopeChanged = false
				deps.emit(FinalizationPhaseWaiting, facts)
				// The durable side said "not yet": time heals, recomposition
				// cannot, so settle debts and wait instead of burning budget.
				if err := SettleFinalizationDebts(ctx, deps.Settler, execution.SessionID); err != nil {
					return err
				}
				if err := WaitFinalizationRound(ctx, poll, nil); err != nil {
					return err
				}
				continue
			}
			if allowed <= 0 {
				deps.emit(FinalizationPhaseFailed, facts)
				return fmt.Errorf("%w: at most %d recompositions are allowed", FinalizationRecomposeLimitError(), allowed)
			}
			allowed--
			deps.emit(FinalizationPhaseComposing, facts)
			// A revision moved between stamp and write loses only this round;
			// the budget spent above bounds the retries.
			if err := turn.Compose(ctx, execution); err != nil && !errors.Is(err, gate.ErrFinalizationScopeChanged) {
				deps.emit(FinalizationPhaseFailed, facts)
				return err
			}
		case gate.WaitWork:
			deps.emit(FinalizationPhaseWaiting, facts)
			// The hold may be long: the answer must be durable meanwhile.
			if recorder, ok := turn.(FinalizationCandidateRecorder); ok {
				// A repeated revision race is retried next round.
				if err := recorder.RecordDroppedCandidate(ctx); err != nil && !errors.Is(err, gate.ErrFinalizationScopeChanged) {
					deps.emit(FinalizationPhaseFailed, facts)
					return err
				}
			}
			if err := SettleFinalizationDebts(ctx, deps.Settler, execution.SessionID); err != nil {
				return err
			}
			waitVerdict, changed, err := execution.Gate.WaitState(ctx, read)
			if err != nil {
				deps.emit(FinalizationPhaseFailed, facts)
				return fmt.Errorf("finalization wait state read failed: %w", err)
			}
			if waitVerdict != gate.WaitWork {
				// The facts moved while arming the signal; re-evaluate from the
				// top so trySeal sees the fresh state.
				continue
			}
			if changed == nil {
				deps.emit(FinalizationPhaseFailed, facts)
				return fmt.Errorf("%w: finalization change signal unavailable", gate.ErrFinalizationFactsUnavailable)
			}
			if err := WaitFinalizationRound(ctx, poll, changed); err != nil {
				return err
			}
		}
	}
}
