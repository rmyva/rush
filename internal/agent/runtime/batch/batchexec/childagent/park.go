package childagent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
)

// CHILD batch HOST HALF part A (task #369 lane RA2a): the child-side park
// ports (guard, exact P frame, settlement sequence); no production default
// wires the Park port. ParkPort delivers the engine park events (P/Y) for
// one parked incarnation; a strict event carries ONLY Node, Token and Seq.
type ParkPort interface {
	DeliverParkEvent(context.Context, jobbatch.Event) error
}

type ParkPortFunc func(context.Context, jobbatch.Event) error

func (f ParkPortFunc) DeliverParkEvent(ctx context.Context, e jobbatch.Event) error { return f(ctx, e) }

// ErrParkAskNotPortable is the typed refusal (task #480 PORT-A) for an ask
// the attached park-resume profile cannot carry (depth above 1): it is
// rejected instead of being advertised as portable or held on a channel.
var ErrParkAskNotPortable = errors.New("batch park: ask depth is not portable in the attached park-resume profile")

// ResumeEndpoint is the pre-bound authenticated recipient one attached
// park-resume install forwards answers through (task #480 PORT-A): the
// binding is established at install time with credentials, never per call.
type ResumeEndpoint struct {
	Kind, Address string
	Authenticated bool
}

// ParkAskDeps carries one durable ask's host seams (nil Quiet fails closed).
type ParkAskDeps struct {
	Quiet   func(context.Context) bool
	Attempt func(context.Context, agentcall.AskStep) (sequence uint64, err error)
}

// ParkAsk guards and completes one durable park ask: ask-only step (fails
// BEFORE any hold or publish), quiet descendants, success returns the outcome.
func ParkAsk(ctx context.Context, depth int, question string, deps ParkAskDeps) error {
	step, ok := agentcall.AskStepFrom(ctx)
	if !ok || !step.Alone {
		return agentcall.ErrParkStepNotAlone
	}
	if deps.Quiet == nil || !deps.Quiet(ctx) {
		return agentcall.ErrParkNotQuiet
	}
	sequence, err := deps.Attempt(ctx, step)
	if err != nil {
		return err
	}
	return &agentcall.ParkOutcome{Depth: depth, Sequence: sequence, ToolCallID: step.ToolCallID, Options: step.Options}
}

type ParkPublication struct {
	Request          QuestionSequenceRequest
	Depth            int
	Question         string
	AssistantMessage string
	ToolCallID       string
	CallPosition     int64
	Options          []string
	// PORT-A (task #480): the attached park-resume profile's real route
	// revision stamped into the P frame; 0 keeps the first-attempt value 1.
	RouteRevision int64
	// Principal is the first assignee of the question; zero keeps the owner session.
	Principal resume.RoutePrincipal
	// Deadline is the leaf timeout's end; the question cannot outlive it.
	Deadline time.Time
	// ExportID binds the question's answer to the step; empty keeps it private.
	ExportID string
}

// AskWithParkPublication applies the ask guards, holds, publishes, discards on failure.
func AskWithParkPublication(ctx context.Context, depth int, question string, scope *Scope, publisher QuestionPublisher,
	quiet func(context.Context) bool, publication ParkPublication, timeout time.Duration,
) error {
	return ParkAsk(ctx, depth, question, ParkAskDeps{
		Quiet: quiet,
		Attempt: func(ctx context.Context, step agentcall.AskStep) (uint64, error) {
			held, err := scope.HoldPark(depth)
			if err != nil {
				return 0, err
			}
			publication.Depth, publication.Question = depth, question
			publication.ToolCallID, publication.CallPosition, publication.Options = step.ToolCallID, int64(step.CallPosition), step.Options
			publication.ExportID = step.AnswerID
			sequence, err := PublishParkQuestion(ctx, scope, publisher, held, publication, timeout)
			if err != nil {
				scope.DiscardHold(held)
				return 0, err
			}
			return sequence, nil
		},
	})
}

// PublishParkQuestion publishes the notice and exact P frame under Scope's fence.
func PublishParkQuestion(ctx context.Context, scope *Scope, publisher QuestionPublisher, held *HeldQuestion, p ParkPublication, timeout time.Duration) (uint64, error) {
	sequenceReader, ok := publisher.(QuestionSequenceReader)
	if !ok {
		return 0, errors.New("batch question: sequence reader unavailable")
	}
	ask := ParkAskFrame(p.Request.RootID, p.Request.Owner, p.Request.NodeID, p.Request.ChildSessionID,
		p.AssistantMessage, p.ToolCallID, p.Request.Token, p.CallPosition, p.Question, p.Options)
	ask.ExportID = p.ExportID
	if p.RouteRevision > 0 { // PORT-A: real revision, never the constant 1.
		ask.RouteRevision = p.RouteRevision
	}
	if p.Principal != (resume.RoutePrincipal{}) {
		ask.RoutePrincipalKind, ask.RoutePrincipalID = p.Principal.Kind, p.Principal.ID
	}
	if !p.Deadline.IsZero() {
		// Whole seconds, rounded up and after publication, as the store requires.
		ask.HardDeadlineAt = max(p.Deadline.Add(time.Second-1).Unix(), ask.CreatedAt+1)
	}
	err := scope.PublishQuestionExact(func() (uint64, error) {
		readCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
		defer cancel()
		return sequenceReader.NextChildQuestionSequence(readCtx, p.Request)
	}, func(sequence uint64) error {
		publishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
		defer cancel()
		return publisher.PublishChildQuestion(publishCtx, QuestionNotice{
			Owner: p.Request.Owner, ChildSessionID: p.Request.ChildSessionID, NodeID: p.Request.NodeID,
			Token: p.Request.Token, Depth: p.Depth, Sequence: sequence, Question: p.Question, Ask: &ask,
		})
	})
	if err != nil {
		return 0, err
	}
	return held.Sequence(), nil
}

// parkSettleAttempts bounds park retries; parkSettleRetryDelay spaces them out.
const (
	parkSettleAttempts   = 5
	parkSettleRetryDelay = 5 * time.Millisecond
)

// ParkRetryWait is the per-call injected wait between bounded retry attempts
// (P ack, Y ack, durable resolution); NO mutable global; nil = default timer.
type ParkRetryWait func(ctx context.Context, attempt int)

// DefaultParkRetryWait spaces attempts out with a context-aware timer.
func DefaultParkRetryWait(ctx context.Context, _ int) {
	timer := time.NewTimer(parkSettleRetryDelay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

// parkRefusalFinal reports refusals no retry can change: the runner closed or
// faulted, or the step is already over. Disposal waits for the watcher.
func parkRefusalFinal(err error) bool {
	for _, final := range []error{
		jobbatch.ErrClosed, jobbatch.ErrClosing, jobbatch.ErrCommitFailed,
		jobbatch.ErrTerminal, jobbatch.ErrUnknownNode, jobbatch.ErrReleased,
	} {
		if errors.Is(err, final) {
			return true
		}
	}
	return false
}

// parkRetryDelayMax caps the pause of the retries that outlive the bounded group.
const parkRetryDelayMax = 2 * time.Second

// backoffPause doubles the pause between calls, so a lasting write fault does
// not spin; an injected wait replaces it.
func backoffPause(wait ParkRetryWait) func(context.Context) {
	delay := parkSettleRetryDelay
	return func(ctx context.Context) {
		if wait != nil {
			wait(ctx, 0)
			return
		}
		time.Sleep(delay)
		delay = min(2*delay, parkRetryDelayMax)
	}
}

func waitOf(wait ParkRetryWait) ParkRetryWait {
	if wait == nil {
		return DefaultParkRetryWait
	}
	return wait
}

func waitArg(wait []ParkRetryWait) ParkRetryWait {
	if len(wait) > 0 {
		return wait[0]
	}
	return nil
}

// RetryBounded runs fn until success or exhaustion with the injected wait; returns the LAST error.
func RetryBounded(ctx context.Context, wait ParkRetryWait, fn func() error) error {
	var err error
	for attempt := 0; attempt < parkSettleAttempts; attempt++ {
		if err = fn(); err == nil {
			return nil
		}
		if attempt == parkSettleAttempts-1 {
			break
		}
		waitOf(wait)(ctx, attempt)
		if ctx.Err() != nil {
			return err
		}
	}
	return err
}

// ParkPackedError reports PERMANENT P-ack exhaustion: host reverts and settles failed.
type ParkPackedError struct {
	internal error
}

func (e *ParkPackedError) Error() string {
	return fmt.Sprintf("batch park: park_published refused after %d attempts: %v", parkSettleAttempts, e.internal)
}
func (e *ParkPackedError) Unwrap() error { return e.internal }

// ParkOrResolve takes the parked path for a ParkOutcome; otherwise resolves
// any published durable park hold (after Turn.Done; excludes live-only
// questions), bounded-retried; exhaustion releases the hold anyway (no
// strand) and invokes fail for a terminal failed result.
func ParkOrResolve(turnErr error, parkReady bool, park func(*agentcall.ParkOutcome), heldSequence func() (uint64, bool), resolve func(uint64) error, release func(uint64), fail func(error), wait ...ParkRetryWait) bool {
	retryWait := waitArg(wait)
	var outcome *agentcall.ParkOutcome
	if parkReady && errors.As(turnErr, &outcome) {
		park(outcome)
		return true
	}
	// Turn.Done is the caller's fence: inspect the hold regardless of the turn error.
	if sequence, held := heldSequence(); held {
		if err := RetryBounded(context.Background(), retryWait, func() error { return resolve(sequence) }); err != nil {
			release(sequence)
			if fail != nil {
				fail(fmt.Errorf("batch park: durable question resolution failed after %d attempts (seq %d): %w", parkSettleAttempts, sequence, err))
			}
			return false
		}
		release(sequence)
	}
	return false
}

// ParkWatcher detaches P/Y delivery from the canceled turn context; Y exhaustion PROPAGATED.
func ParkWatcher(ctx context.Context, port ParkPort, node string, token, sequence uint64, timeout time.Duration,
	exit <-chan struct{}, quiet func(context.Context) bool, report func(jobbatch.Result), wait ...ParkRetryWait,
) error {
	retryWait := waitArg(wait)
	parkCtx := context.WithoutCancel(ctx)
	ack := func(t jobbatch.EventType) error {
		ackCtx, cancel := context.WithTimeout(parkCtx, timeout)
		defer cancel()
		return port.DeliverParkEvent(ackCtx, jobbatch.Event{Type: t, Node: jobbatch.ID(node), Token: token, Seq: sequence})
	}
	pause := backoffPause(retryWait)
	return ParkSequence(parkCtx, ParkSequenceCallbacks{
		Packed: func(context.Context) error { return ack(jobbatch.EventParkPublished) },
		Report: report,
		Exit:   exit,
		// Without Y an accepted answer never continues the step, so the watcher
		// waits for quiet and keeps delivering until the runner takes it or the
		// refusal is final.
		Quiet: func(ctx context.Context) bool {
			for quiet != nil && !quiet(ctx) {
				pause(ctx)
			}
			return quiet != nil
		},
		Yacked: func(ctx context.Context) error {
			for {
				err := ack(jobbatch.EventParkAcknowledged)
				if err == nil || parkRefusalFinal(err) {
					return err
				}
				pause(ctx)
			}
		},
		Wait: retryWait,
	})
}

// RegisteringParkPort wraps a park port so the RA2b continuation entry is
// registered EXACTLY ONCE, only after the watcher successfully delivered P
// (EventParkPublished): a refused or failed publish registers nothing.
func RegisteringParkPort(port ParkPort, onP func()) ParkPort {
	return ParkPortFunc(func(ctx context.Context, e jobbatch.Event) error {
		err := port.DeliverParkEvent(ctx, e)
		if err == nil && e.Type == jobbatch.EventParkPublished && onP != nil {
			onP()
		}
		return err
	})
}

// ParkAskFrame builds the exact resume.Ask P frame (first-attempt RA2a values).
func ParkAskFrame(root, owner, node, child, message, toolCallID string, token uint64, callPosition int64, question string, options []string) resume.Ask {
	return resume.Ask{
		RootID: root, NodeID: node, OwnerSessionID: owner, Token: int64(token),
		AttemptOrdinal: 1, ChildSessionID: child, AssistantMessageID: message,
		ToolCallID: toolCallID, CallPosition: callPosition, QuestionText: question, Options: options,
		RouteRevision: 1, RoutePrincipalKind: "session", RoutePrincipalID: owner, RouteReason: "batch child parked ask",
		CreatedAt: time.Now().Unix(),
	}
}

// ParkSequenceCallbacks are the host seams of the park settlement sequence.
type ParkSequenceCallbacks struct {
	Packed func(context.Context) error // P ack; failure PREVENTS the report.
	Report func(jobbatch.Result)       // settles the node with EXACTLY StateCompleted.
	Exit   <-chan struct{}             // turn exit channel; waited UNCONDITIONALLY first.
	Quiet  func(context.Context) bool  // nil/non-quiet SKIPS the Y ack (fail closed).
	Yacked func(context.Context) error // Y ack; bounded-retried (owner-queue race).
	Wait   ParkRetryWait               // per-call injected wait (P and Y); nil = default.
}

// ParkSequence runs P ack (bounded-retried with the injected Wait; PERMANENT
// exhaustion returns *ParkPackedError BEFORE any report so the host can
// revert and settle failed) -> report(StateCompleted) -> wait Turn.Exit ->
// quiet read -> Y ack (bounded-retried, same Wait).
func ParkSequence(ctx context.Context, cb ParkSequenceCallbacks) error {
	if err := RetryBounded(ctx, cb.Wait, func() error { return cb.Packed(ctx) }); err != nil {
		return &ParkPackedError{internal: err}
	}
	if cb.Report != nil {
		cb.Report(jobbatch.Result{State: jobbatch.StateCompleted})
	}
	// Unconditional exit barrier: join Turn.Exit even when ctx was already
	// canceled by the turn; nil channel blocks (fail closed).
	<-cb.Exit
	if cb.Quiet == nil || !cb.Quiet(ctx) {
		slog.Warn("batch park: descendants not quiet at acknowledgement; skipping park_acknowledged")
		return nil
	}
	if cb.Yacked != nil {
		if err := RetryBounded(ctx, cb.Wait, func() error { return cb.Yacked(ctx) }); err != nil {
			return fmt.Errorf("batch park: park_acknowledged refused after %d attempts: %w", parkSettleAttempts, err)
		}
	}
	return nil
}
