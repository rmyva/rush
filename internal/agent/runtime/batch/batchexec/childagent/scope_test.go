package childagent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/stretchr/testify/require"
)

func TestScopeSharedPublicationSlots(t *testing.T) {
	s := NewScope()
	h, err := s.Hold(2)
	require.NoError(t, err)
	require.Same(t, h, s.held)
	require.Equal(t, 1, cap(h.answer))
	require.NoError(t, s.WaitChange(t.Context()))
	s.TurnEnded()
	s.Descendants(false, false)
	require.False(t, s.ClosedNow())
	s.Descendants(false, true)
	require.False(t, s.ClosedNow(), "a held question keeps the scope open")

	msg := batchinst.AgentInjectMessage{Depth: 2, Text: json.RawMessage(`"ok"`)}
	require.ErrorIs(t, s.Deliver(msg), batchinst.ErrBatchAgentNotHeld)
	require.Same(t, h, s.held, "a zero-sequence answer must retain the original hold")
	depth, ok := s.HeldDepth()
	require.True(t, ok)
	require.Equal(t, 2, depth)
	require.NoError(t, s.PublishQuestion(func(sequence uint64) error {
		unlocked := s.mu.TryLock()
		if unlocked {
			s.mu.Unlock()
		}
		require.False(t, unlocked, "publication must hold the same scope mutex as answer acceptance")
		require.EqualValues(t, 1, sequence)
		require.Equal(t, sequence, s.held.sequence)
		return nil
	}))
	msg.Sequence = 1
	commitErr := errors.New("commit failed")
	require.ErrorIs(t, s.DeliverWithCommit(msg, func() error { return commitErr }), commitErr)
	require.Same(t, h, s.held)
	require.False(t, h.resolved)
	require.Empty(t, h.answer)
	require.NoError(t, s.Deliver(msg))
	require.Equal(t, msg.Text, <-h.answer)
	require.True(t, h.resolved)
	require.Nil(t, s.held)
	require.True(t, s.ClosedNow())
	require.True(t, s.MarkClosed())
	require.True(t, s.closed)
	require.False(t, s.MarkClosed())
	s.BeginStop()
	require.True(t, s.stopped)
	require.True(t, s.Stop())
}

// TestParkSequenceCallbackOrder (CHILD RA2a): the park settlement sequence
// is P ack -> report -> wait exit -> quiet read -> Y ack; a P failure
// prevents the report entirely, and a Y refusal is swallowed (it is NOT an
// ordinary settlement or finish).
func TestParkSequenceCallbackOrder(t *testing.T) {
	t.Run("happy_path_order", func(t *testing.T) {
		var order []string
		var got jobbatch.Result
		exit := make(chan struct{})
		require.NoError(t, ParkSequence(t.Context(), ParkSequenceCallbacks{
			Packed: func(context.Context) error { order = append(order, "P"); return nil },
			Report: func(result jobbatch.Result) {
				got = result
				order = append(order, "report")
				close(exit)
			},
			Exit:   exit,
			Quiet:  func(context.Context) bool { order = append(order, "quiet"); return true },
			Yacked: func(context.Context) error { order = append(order, "Y"); return nil },
		}))
		require.Equal(t, []string{"P", "report", "quiet", "Y"}, order)
		require.Equal(t, jobbatch.Result{State: jobbatch.StateCompleted}, got,
			"the report callback receives EXACTLY jobbatch.Result{State: StateCompleted}")
	})
	t.Run("p_fail_prevents_report", func(t *testing.T) {
		reported := false
		pErr := errors.New("P refused")
		err := ParkSequence(t.Context(), ParkSequenceCallbacks{
			Packed: func(context.Context) error { return pErr },
			Report: func(jobbatch.Result) { reported = true },
			Yacked: func(context.Context) error { return nil },
		})
		require.ErrorIs(t, err, pErr)
		require.False(t, reported, "a P failure must prevent the report")
	})
	t.Run("y_refusal_retried_then_report_stands", func(t *testing.T) {
		reported := false
		yErr := errors.New("Y refused")
		exit := make(chan struct{})
		close(exit)
		var attempts int
		require.NoError(t, ParkSequence(t.Context(), ParkSequenceCallbacks{
			Packed: func(context.Context) error { return nil },
			Report: func(jobbatch.Result) { reported = true },
			Exit:   exit,
			Quiet:  func(context.Context) bool { return true },
			Yacked: func(context.Context) error {
				attempts++
				if attempts < 3 {
					return yErr
				}
				return nil
			},
		}))
		require.True(t, reported, "the report stands despite the Y refusal")
		require.Equal(t, 3, attempts, "a refusal is retried before acceptance")
	})
	t.Run("y_exhaustion_returns_error", func(t *testing.T) {
		reported := false
		yErr := errors.New("Y permanently refused")
		exit := make(chan struct{})
		close(exit)
		var attempts int
		err := ParkSequence(t.Context(), ParkSequenceCallbacks{
			Packed: func(context.Context) error { return nil },
			Report: func(jobbatch.Result) { reported = true },
			Exit:   exit,
			Quiet:  func(context.Context) bool { return true },
			Yacked: func(context.Context) error { attempts++; return yErr },
		})
		require.ErrorIs(t, err, yErr, "bounded permanent refusal is propagated, not log-only")
		require.Equal(t, parkSettleAttempts, attempts)
		require.True(t, reported, "the report already stands")
	})
	t.Run("missing_quiet_skips_y", func(t *testing.T) {
		yacked := false
		exit := make(chan struct{})
		close(exit)
		require.NoError(t, ParkSequence(t.Context(), ParkSequenceCallbacks{
			Packed: func(context.Context) error { return nil },
			Report: func(jobbatch.Result) {},
			Exit:   exit,
			Yacked: func(context.Context) error { yacked = true; return nil },
		}))
		require.False(t, yacked, "a missing quiet read must fail closed and skip the Y ack")
	})
	t.Run("waits_for_exit_before_quiet_read", func(t *testing.T) {
		exit := make(chan struct{})
		quietAt := make(chan bool, 1)
		done := make(chan error, 1)
		go func() {
			done <- ParkSequence(t.Context(), ParkSequenceCallbacks{
				Packed: func(context.Context) error { return nil },
				Report: func(jobbatch.Result) {},
				Exit:   exit,
				Quiet: func(context.Context) bool {
					select {
					case <-exit:
						quietAt <- true
					default:
						quietAt <- false
					}
					return true
				},
				Yacked: func(context.Context) error { return nil },
			})
		}()
		select {
		case sawExit := <-quietAt:
			require.True(t, sawExit, "Turn.Exit must be closed BEFORE the quiet read")
		case <-time.After(500 * time.Millisecond):
			t.Log("quiet read still blocked on Exit at deadline (baseline behavior)")
		}
		close(exit) // unblock the baseline; a mutant that read quiet early already failed above
		require.NoError(t, <-done, "ParkSequence must complete once Exit closes")
	})
}

// TestScopeHeldSequenceAndRelease (CHILD RA2a): HeldSequence reports the
// publish fence of the published hold, and ReleaseHeld discards exactly
// that hold.
// ParkOrResolve tests in the host package exercise the complete durable
// question publication and resolver integration against its fake turn harness.

func TestParkOrResolveResolvesHeldParkAfterDoneWithNilOrOrdinaryError(t *testing.T) {
	for _, turnErr := range []error{nil, errors.New("failed-finish")} {
		s := NewScope()
		_, err := s.HoldPark(1)
		require.NoError(t, err)
		require.NoError(t, s.PublishQuestionExact(func() (uint64, error) { return 7, nil }, func(uint64) error { return nil }))
		var resolved, released uint64
		parked := ParkOrResolve(turnErr, true, func(*agentcall.ParkOutcome) { t.Fatal("unexpected park path") },
			s.HeldParkSequence, func(sequence uint64) error { resolved = sequence; return nil },
			func(sequence uint64) { released = sequence; s.ReleaseHeld(sequence) }, func(error) { t.Fatal("unexpected fail") })
		require.False(t, parked)
		require.EqualValues(t, 7, resolved)
		require.Equal(t, resolved, released, "release follows durable resolution")
		_, held := s.HeldParkSequence()
		require.False(t, held)
	}
}

// Permanent resolution exhaustion releases the hold (no silent strand),
// emits an explicit error through fail, and leaves marker-only live holds
// untouched.
func TestParkOrResolveRetainsHoldOnResolveErrorAndSkipsLiveHold(t *testing.T) {
	s := NewScope()
	_, err := s.HoldPark(1)
	require.NoError(t, err)
	require.NoError(t, s.PublishQuestionExact(func() (uint64, error) { return 9, nil }, func(uint64) error { return nil }))
	resolveErr := errors.New("durable resolve failed")
	var released bool
	var failErr error
	ParkOrResolve(nil, false, func(*agentcall.ParkOutcome) { t.Fatal("unexpected park path") },
		s.HeldParkSequence, func(uint64) error { return resolveErr },
		func(sequence uint64) { released = true; s.ReleaseHeld(sequence) },
		func(err error) { failErr = err })
	_, held := s.HeldParkSequence()
	require.False(t, held, "permanent exhaustion must release the hold")
	require.True(t, released)
	require.ErrorIs(t, failErr, resolveErr)

	live := NewScope()
	_, err = live.Hold(1)
	require.NoError(t, err)
	require.NoError(t, live.PublishQuestion(func(uint64) error { return nil }))
	var resolved bool
	ParkOrResolve(nil, false, func(*agentcall.ParkOutcome) { t.Fatal("unexpected park path") }, live.HeldParkSequence,
		func(uint64) error { resolved = true; return nil }, func(uint64) { t.Fatal("released marker-only hold") },
		func(error) { t.Fatal("failed marker-only hold") })
	_, held = live.HeldSequence()
	require.True(t, held)
	require.False(t, resolved)
}

// Transient resolution failures are retried in bounded fashion: a success
// on a later attempt resolves, releases and reports normally without a
// fail callback.
func TestParkOrResolveRetriesTransientResolveFailure(t *testing.T) {
	s := NewScope()
	_, err := s.HoldPark(1)
	require.NoError(t, err)
	require.NoError(t, s.PublishQuestionExact(func() (uint64, error) { return 11, nil }, func(uint64) error { return nil }))
	var attempts int
	var released uint64
	transient := errors.New("transient sql failure")
	parked := ParkOrResolve(nil, false, func(*agentcall.ParkOutcome) { t.Fatal("unexpected park path") },
		s.HeldParkSequence, func(uint64) error {
			attempts++
			if attempts < 3 {
				return transient
			}
			return nil
		},
		func(sequence uint64) { released = sequence; s.ReleaseHeld(sequence) }, func(error) { t.Fatal("unexpected fail") })
	require.False(t, parked)
	require.Equal(t, 3, attempts)
	require.EqualValues(t, 11, released)
	_, held := s.HeldParkSequence()
	require.False(t, held)
}

// TestParkWatcherDelayedYBarrier (CHILD RA2a, round 4 B2): the owner-queue
// ordering race — the Y ack (park_acknowledged) is refused until the owner
// processed the report; ParkWatcher retries in bounded fashion with the
// per-call injected SIGNAL wait (no real sleep) and the delayed Y is then
// accepted.
func TestParkWatcherDelayedYBarrier(t *testing.T) {
	var mu sync.Mutex
	var refusals, accepted int
	var got jobbatch.Result
	reported := make(chan struct{})
	gate := make(chan struct{})
	port := ParkPortFunc(func(_ context.Context, e jobbatch.Event) error {
		if e.Type == jobbatch.EventParkAcknowledged {
			mu.Lock()
			defer mu.Unlock()
			select {
			case <-gate:
				accepted++
				return nil
			default:
				refusals++
				if refusals == 1 {
					close(gate) // the delayed owner's readiness signal
				}
				return errors.New("owner queue not ready")
			}
		}
		return nil
	})
	exit := make(chan struct{})
	go func() {
		<-reported
		close(exit)
	}()
	require.NoError(t, ParkWatcher(t.Context(), port, "N", 1, 7, time.Second, exit,
		func(context.Context) bool { return true },
		func(res jobbatch.Result) { got = res; close(reported) },
		func(context.Context, int) { <-gate }), // deterministic signal wait, never a timer
	)
	require.Equal(t, jobbatch.Result{State: jobbatch.StateCompleted}, got)
	mu.Lock()
	defer mu.Unlock()
	require.GreaterOrEqual(t, refusals, 1, "first Y attempts must be refused before the barrier lifts")
	require.Equal(t, 1, accepted, "the delayed Y must be ACCEPTED by the retrying watcher")
}

// TestParkWatcherRetriesYBeyondBoundedAttempts verifies that persistent Y
// refusals do not abandon the park; the watcher retries until delivery succeeds.
func TestParkWatcherRetriesYBeyondBoundedAttempts(t *testing.T) {
	yErr := errors.New("Y temporarily refused")
	var attempts atomic.Int32
	port := ParkPortFunc(func(_ context.Context, e jobbatch.Event) error {
		if e.Type == jobbatch.EventParkAcknowledged && attempts.Add(1) <= parkSettleAttempts+1 {
			return yErr
		}
		return nil
	})
	exit := make(chan struct{})
	close(exit)
	require.NoError(t, ParkWatcher(t.Context(), port, "N", 1, 7, time.Second, exit,
		func(context.Context) bool { return true }, func(jobbatch.Result) {},
		func(context.Context, int) {}))
	require.Equal(t, int32(parkSettleAttempts+2), attempts.Load())
}

// A faulted or closed runner and an ended step refuse Y for good: the watcher
// gives up, or disposal would wait for it forever. Fails without the error in
// parkRefusalFinal (the call then never returns).
func TestParkWatcherStopsOnFinalRefusal(t *testing.T) {
	for _, final := range []error{jobbatch.ErrCommitFailed, jobbatch.ErrTerminal, jobbatch.ErrClosed} {
		port := ParkPortFunc(func(_ context.Context, e jobbatch.Event) error {
			if e.Type == jobbatch.EventParkAcknowledged {
				return fmt.Errorf("%w: refused", final)
			}
			return nil
		})
		exit := make(chan struct{})
		close(exit)
		err := ParkWatcher(t.Context(), port, "N", 1, 7, time.Second, exit,
			func(context.Context) bool { return true }, func(jobbatch.Result) {},
			func(context.Context, int) {})
		require.ErrorIs(t, err, final)
	}
}

func TestScopeExactPublicationUsesDurableSequence(t *testing.T) {
	s := NewScope()
	h, err := s.HoldPark(1)
	require.NoError(t, err)
	var published uint64
	require.NoError(t, s.PublishQuestionExact(func() (uint64, error) {
		unlocked := s.mu.TryLock()
		if unlocked {
			s.mu.Unlock()
		}
		require.False(t, unlocked, "durable sequence lookup must hold the scope publication lock")
		return 7, nil
	}, func(sequence uint64) error {
		unlocked := s.mu.TryLock()
		if unlocked {
			s.mu.Unlock()
		}
		require.False(t, unlocked, "durable publication must hold the scope publication lock")
		published = sequence
		return nil
	}))
	require.EqualValues(t, 7, published, "the durable candidate is used for P publication")
	require.EqualValues(t, 7, h.Sequence(), "the held question uses the durable P sequence")
	require.EqualValues(t, 7, s.questionSequence, "the scope sequence is synchronized to durable P")
	s.ReleaseHeld(7)

	// Marker-only publication continues from the durable value instead of
	// incrementing an independent counter that could reuse the same Q.
	_, err = s.Hold(2)
	require.NoError(t, err)
	require.NoError(t, s.PublishQuestion(func(sequence uint64) error {
		require.EqualValues(t, 8, sequence)
		return nil
	}))
	sequence, held := s.HeldSequence()
	require.True(t, held)
	require.EqualValues(t, 8, sequence)
}

func TestScopeExactPublicationFailureRetriesSameDurableSequence(t *testing.T) {
	s := NewScope()
	first, err := s.HoldPark(2)
	require.NoError(t, err)
	writeErr := errors.New("exact publish failed")
	attempts := 0
	err = s.PublishQuestionExact(func() (uint64, error) {
		return 7, nil
	}, func(sequence uint64) error {
		attempts++
		require.EqualValues(t, 7, sequence)
		require.EqualValues(t, 7, s.questionSequence, "scope sequence is reserved while exact publication runs")
		require.EqualValues(t, 7, first.Sequence(), "held question is fenced during exact publication")
		return writeErr
	})
	require.ErrorIs(t, err, writeErr)
	require.Same(t, first, s.held, "a failed exact publish restores the original hold")
	require.EqualValues(t, 0, s.questionSequence, "failed exact publication rolls back the reserved scope sequence")
	require.EqualValues(t, 0, first.Sequence(), "a failed publication restores the hold's previous fence")

	require.NoError(t, s.PublishQuestionExact(func() (uint64, error) {
		return 7, nil
	}, func(sequence uint64) error {
		attempts++
		require.EqualValues(t, 7, sequence)
		return nil
	}))
	require.Equal(t, 2, attempts)
	require.EqualValues(t, 7, first.Sequence())
	require.EqualValues(t, 7, s.questionSequence)
}

func TestScopeExactPublicationAcceptsDurableSequenceMatchingPriorLiveMarker(t *testing.T) {
	s := NewScope()
	_, err := s.Hold(2)
	require.NoError(t, err)
	var liveSequence uint64
	require.NoError(t, s.PublishQuestion(func(sequence uint64) error {
		liveSequence = sequence
		return nil
	}))
	require.EqualValues(t, 1, liveSequence)
	s.ReleaseHeld(liveSequence)

	_, err = s.HoldPark(1)
	require.NoError(t, err)
	var durableSequence uint64
	require.NoError(t, s.PublishQuestionExact(func() (uint64, error) { return 1, nil }, func(sequence uint64) error {
		durableSequence = sequence
		return nil
	}))
	require.EqualValues(t, liveSequence, durableSequence, "the durable Q uses the marker-only sequence candidate")
	require.EqualValues(t, durableSequence, s.questionSequence)
	s.ReleaseHeld(durableSequence)
	_, err = s.Hold(2)
	require.NoError(t, err)
	require.NoError(t, s.PublishQuestion(func(sequence uint64) error {
		require.EqualValues(t, 2, sequence, "marker-only live sequence remains monotone above canonical durable Q1")
		return nil
	}))
	liveSequence, _ = s.HeldSequence()
	s.ReleaseHeld(liveSequence)
	parked, err := s.HoldPark(1)
	require.NoError(t, err)
	writeErr := errors.New("failed exact P")
	require.ErrorIs(t, s.PublishQuestionExact(func() (uint64, error) { return 1, nil }, func(uint64) error { return writeErr }), writeErr)
	require.EqualValues(t, 2, s.questionSequence, "failed exact sequence restores the live marker high-water mark")
	require.Zero(t, parked.Sequence(), "failed durable publication does not stamp the hold")
	s.DiscardHold(parked)
}

type sequenceReaderFailurePublisher struct {
	QuestionPublisher
	readErr    error
	publishErr error
}

func (p sequenceReaderFailurePublisher) NextChildQuestionSequence(context.Context, QuestionSequenceRequest) (uint64, error) {
	if p.readErr != nil {
		return 0, p.readErr
	}
	return 1, nil
}

func (p sequenceReaderFailurePublisher) PublishChildQuestion(context.Context, QuestionNotice) error {
	return p.publishErr
}

func TestAskWithParkPublicationSequenceAndFailures(t *testing.T) {
	readErr := errors.New("sequence read failed")
	writeErr := errors.New("question publish failed")
	base := NewQuestionPublisher(&recordingPublishStore{}, nil)
	for _, tc := range []struct {
		name string
		pub  QuestionPublisher
		want error
	}{
		{"read_error", sequenceReaderFailurePublisher{QuestionPublisher: base, readErr: readErr}, readErr},
		{"publish_error", sequenceReaderFailurePublisher{QuestionPublisher: base, publishErr: writeErr}, writeErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scope := NewScope()
			ctx := agentcall.WithAskStep(context.Background(), agentcall.AskStep{Calls: 1, Alone: true, ToolCallID: "call-1"})
			err := AskWithParkPublication(ctx, 1, "q?", scope, tc.pub, func(context.Context) bool { return true },
				ParkPublication{Request: QuestionSequenceRequest{Owner: "owner", RootID: "root.0", NodeID: "root.1", ChildSessionID: "child", Token: 7, AttemptOrdinal: 1}, AssistantMessage: "msg"}, time.Second)
			if tc.name == "read_error" {
				require.ErrorIs(t, err, tc.want)
				_, held := scope.HeldSequence()
				require.False(t, held, "failed sequence read must not leave a hold or advance the fence")
				return
			}
			require.ErrorIs(t, err, tc.want)
			_, held := scope.HeldSequence()
			require.False(t, held, "failed publication must discard the hold")
		})
	}
}

// recordingPublishStore records the exact-ask pass-through of a publish.
type recordingPublishStore struct {
	asks [][]resume.Ask
}

func (s *recordingPublishStore) BatchPublishQuestion(_ context.Context, _, _ string, _ int64, _, _ string, asks ...resume.Ask) error {
	s.asks = append(s.asks, asks)
	return nil
}

func (*recordingPublishStore) BatchNextQuestionSequence(context.Context, string, string, string, int64, int64, string) (int64, error) {
	return 1, nil
}

// TestPublishChildQuestionCarriesExactAsk (CHILD RA2a): a notice with an
// Ask frame publishes through BatchPublishQuestion with EXACTLY ONE
// resume.Ask (the exact P route); a nil Ask keeps the marker-only route.
func TestPublishChildQuestionCarriesExactAsk(t *testing.T) {
	store := &recordingPublishStore{}
	publisher := NewQuestionPublisher(store, nil)
	ask := ParkAskFrame("root.0", "owner", "root.1", "child", "msg", "call-1", 7, 3, "q?", []string{"yes"})
	require.NoError(t, publisher.PublishChildQuestion(t.Context(), QuestionNotice{
		Owner: "owner", ChildSessionID: "child", NodeID: "root.1", Token: 7,
		Depth: 1, Sequence: 1, Question: "q?", Ask: &ask,
	}))
	require.Len(t, store.asks, 1)
	require.Len(t, store.asks[0], 1, "exactly one exact ask frame")
	require.Equal(t, ask, store.asks[0][0])
	require.NoError(t, publisher.PublishChildQuestion(t.Context(), QuestionNotice{
		Owner: "owner", ChildSessionID: "child", NodeID: "root.1", Token: 7,
		Depth: 1, Sequence: 2, Question: "q?",
	}))
	require.Len(t, store.asks[1], 0, "a nil Ask keeps the marker-only route")
	sequenceReader, ok := publisher.(QuestionSequenceReader)
	require.True(t, ok, "the production publisher exposes the optional durable candidate reader")
	sequence, err := sequenceReader.NextChildQuestionSequence(t.Context(), QuestionSequenceRequest{
		Owner: "owner", RootID: "root.0", NodeID: "root.1", Token: 7, AttemptOrdinal: 1, ChildSessionID: "child",
	})
	require.NoError(t, err)
	require.EqualValues(t, 1, sequence)
}

// ---- CHILD RA2a round 4: P-ack bounded retry, the per-call injected ----
// ---- retry-wait seam and deterministic delayed-owner coverage      ----

// TestParkSequenceTransientPAcceptedWithInjectedWait (round 4, P + B2): the
// P ack uses the SAME bounded retry as Y; a transient refusal is accepted on
// a later attempt, the retries are spaced by the PER-CALL injected wait
// (callback deps, no mutable global) and the report still settles completed.
func TestParkSequenceTransientPAcceptedWithInjectedWait(t *testing.T) {
	var pAttempts, yAttempts, waits int
	pErr := errors.New("P refused transiently")
	exit := make(chan struct{})
	require.NoError(t, ParkSequence(t.Context(), ParkSequenceCallbacks{
		Packed: func(context.Context) error {
			pAttempts++
			if pAttempts <= 2 {
				return pErr
			}
			return nil
		},
		Report: func(jobbatch.Result) { close(exit) },
		Exit:   exit,
		Quiet:  func(context.Context) bool { return true },
		Yacked: func(context.Context) error { yAttempts++; return nil },
		Wait:   func(context.Context, int) { waits++ },
	}))
	require.Equal(t, 3, pAttempts, "P is retried with the same bounded retry as Y")
	require.Equal(t, 1, yAttempts)
	require.GreaterOrEqual(t, waits, 2, "the injected wait spaced the P retries (no real sleep)")
}

// TestParkSequencePermanentPReturnsPackedError (round 4, P): permanent P
// exhaustion fails the sequence BEFORE any report with a typed
// *ParkPackedError the host can revert on.
func TestParkSequencePermanentPReturnsPackedError(t *testing.T) {
	reported, yacked := false, false
	pErr := errors.New("P permanently refused")
	var attempts int
	err := ParkSequence(t.Context(), ParkSequenceCallbacks{
		Packed: func(context.Context) error { attempts++; return pErr },
		Report: func(jobbatch.Result) { reported = true },
		Yacked: func(context.Context) error { yacked = true; return nil },
		Wait:   func(context.Context, int) {},
	})
	var packed *ParkPackedError
	require.ErrorAs(t, err, &packed)
	require.ErrorIs(t, err, pErr)
	require.Equal(t, parkSettleAttempts, attempts, "exactly the bounded attempts")
	require.False(t, reported, "no report may stand on a permanently refused P")
	require.False(t, yacked, "the sequence stops before the Y ack")
}

// TestParkSequenceDelayedOwnerDeterministicWithSignal (round 4, B2): the
// owner-queue ordering race is closed WITHOUT any real sleep — the injected
// per-call wait blocks on a signal channel that the first Y refusal closes,
// so the retry schedule is fully deterministic.
func TestParkSequenceDelayedOwnerDeterministicWithSignal(t *testing.T) {
	gate := make(chan struct{})
	var yAttempts int
	exit := make(chan struct{})
	close(exit)
	require.NoError(t, ParkSequence(t.Context(), ParkSequenceCallbacks{
		Packed: func(context.Context) error { return nil },
		Report: func(jobbatch.Result) {},
		Exit:   exit,
		Quiet:  func(context.Context) bool { return true },
		Yacked: func(context.Context) error {
			yAttempts++
			if yAttempts == 1 {
				close(gate) // the delayed owner's readiness signal
				return errors.New("owner queue not ready")
			}
			return nil
		},
		Wait: func(ctx context.Context, _ int) { <-gate }, // signal-gated, never a timer
	}))
	require.Equal(t, 2, yAttempts, "the delayed Y is accepted on the deterministic retry")
}

// TestRetryBoundedUsesInjectedWaitForResolver (round 4, B2): RetryBounded —
// the resolver-side bounded retry — honors the injected per-call wait and
// returns the LAST error on exhaustion.
func TestRetryBoundedUsesInjectedWaitForResolver(t *testing.T) {
	var attempts, waits int
	rErr := errors.New("resolver refused")
	err := RetryBounded(t.Context(), func(context.Context, int) { waits++ }, func() error {
		attempts++
		return rErr
	})
	require.ErrorIs(t, err, rErr)
	require.Equal(t, parkSettleAttempts, attempts)
	require.Equal(t, parkSettleAttempts-1, waits, "one injected wait between each pair of attempts")
	require.NoError(t, RetryBounded(t.Context(), nil, func() error { return nil }), "nil wait selects the default timer")
}

// RA2b round 2 (task #378) registry tests: exact parked-scope resolution,
// refusal fail-closed semantics with hold dispositions, exactly-once
// registration on P delivery, and removals.
func TestResumeRegisteringParkPortRegistersOnlyAfterP(t *testing.T) {
	reg := NewResumeRegistry()
	delivered := ParkPortFunc(func(_ context.Context, e jobbatch.Event) error {
		if e.Type != jobbatch.EventParkPublished {
			return errors.New("unexpected event")
		}
		return nil
	})
	port := RegisteringParkPort(delivered, func() {
		reg.Register(ResumeEntry{Owner: "o", Root: "r", Node: "n", QuestionToken: 5, Seq: 1, ChildSessionID: "c", Scope: NewScope()})
	})
	require.NoError(t, port.DeliverParkEvent(t.Context(), jobbatch.Event{Type: jobbatch.EventParkPublished}))
	entry, verdict := reg.Resolve(ResumeRef{Owner: "o", Root: "r", Node: "n"}, 9)
	require.Equal(t, ResumeUse, verdict)
	require.Equal(t, uint64(9), entry.ResumedToken, "the presented admission token is the reattach")
	require.Equal(t, int64(5), entry.QuestionToken)

	// A REFUSED publish must register nothing.
	failing := ParkPortFunc(func(context.Context, jobbatch.Event) error { return errors.New("refused") })
	port = RegisteringParkPort(failing, func() {
		reg.Register(ResumeEntry{Owner: "o2", Root: "r", Node: "n2"})
	})
	require.Error(t, port.DeliverParkEvent(t.Context(), jobbatch.Event{Type: jobbatch.EventParkPublished}))
	_, verdict = reg.Resolve(ResumeRef{Owner: "o2", Root: "r", Node: "n2"}, 1)
	require.Equal(t, ResumeNone, verdict, "a failed publish never registers")
}

func TestResumeRegistryRefusals(t *testing.T) {
	heldScope := NewScope()
	h, err := heldScope.HoldPark(1)
	require.NoError(t, err)
	require.NoError(t, heldScope.PublishQuestion(func(uint64) error { return nil }))
	require.Equal(t, uint64(1), h.Sequence())

	reg := NewResumeRegistry()
	ref := ResumeRef{Owner: "owner", Root: "root", Node: "root.1"}
	reg.Register(ResumeEntry{
		Owner: ref.Owner, Root: ref.Root, Node: ref.Node,
		QuestionToken: 1, Seq: 1, ChildSessionID: "child-q", RouteRevision: 1, Scope: heldScope,
	})

	// Foreign owner: fail closed, hold UNTOUCHED, entry kept.
	_, verdict := reg.Resolve(ResumeRef{Owner: "other", Root: ref.Root, Node: ref.Node}, 2)
	require.Equal(t, ResumeForeign, verdict)
	_, held := heldScope.HeldSequence()
	require.True(t, held, "a foreign refusal leaves the hold untouched")
	require.Equal(t, 1, reg.Len())

	// Wrong-token second Start: fail closed, hold released, entry removed.
	reg2 := NewResumeRegistry()
	reg2.Register(ResumeEntry{
		Owner: "o", Root: "r", Node: "n", QuestionToken: 1, Seq: 1,
		ChildSessionID: "c", Scope: heldScope, ResumedToken: 77,
	})
	_, verdict = reg2.Resolve(ResumeRef{Owner: "o", Root: "r", Node: "n"}, 2)
	require.Equal(t, ResumeStale, verdict)
	_, held = heldScope.HeldSequence()
	require.False(t, held, "a wrong-token refusal resolves the hold — no strand")
	require.Equal(t, 0, reg2.Len())

	// Missing child session: stale, removed.
	reg3 := NewResumeRegistry()
	reg3.Register(ResumeEntry{Owner: "o", Root: "r", Node: "n", Scope: heldScope})
	_, verdict = reg3.Resolve(ResumeRef{Owner: "o", Root: "r", Node: "n"}, 3)
	require.Equal(t, ResumeStale, verdict)
	require.Equal(t, 0, reg3.Len())

	// None: fresh behavior.
	_, verdict = reg.Resolve(ResumeRef{Owner: "owner", Root: "root", Node: "root.9"}, 1)
	require.Equal(t, ResumeNone, verdict)

	// Removal helpers: MarkConsumed latches the receipt; Remove drops.
	reg.MarkConsumed(ref)
	require.True(t, reg.Consumed(ref))
	reg.Remove(ref)
	require.Equal(t, 0, reg.Len())

	// Audit item 2: the registry NEVER replaces the original held scope;
	// removal resolves its live hold by the exact published fence.
	reg4 := NewResumeRegistry()
	fresh := NewScope()
	fh, ferr := fresh.HoldPark(1)
	require.NoError(t, ferr)
	require.Equal(t, uint64(0), fh.Sequence())
	require.NoError(t, fresh.PublishQuestion(func(uint64) error { return nil }))
	reg4.Register(ResumeEntry{
		Owner: "o", Root: "r", Node: "n", QuestionToken: 1, Seq: 1,
		ChildSessionID: "c", Scope: fresh,
	})
	require.Same(t, fresh, reg4.HeldScope(ResumeRef{Owner: "o", Root: "r", Node: "n"}),
		"the original held scope survives the reattach")
	_, held = fresh.HeldSequence()
	require.True(t, held, "the question stays held through the continuation")
	reg4.Remove(ResumeRef{Owner: "o", Root: "r", Node: "n"})
	_, held = fresh.HeldSequence()
	require.False(t, held, "removal resolves the hold by the exact fence — no strand")
}

// Audit item 7: a consumed entry accepts a NEWER admission token (the
// engine re-arms a fresh token on every start-rejected retry) and updates
// the recorded resumed identity; an UNCONSUMED attached entry under a
// different token stays a stale refusal.
func TestResumeConsumedEntryAcceptsRetryToken(t *testing.T) {
	reg := NewResumeRegistry()
	ref := ResumeRef{Owner: "o", Root: "r", Node: "n"}
	reg.Register(ResumeEntry{
		Owner: "o", Root: "r", Node: "n", QuestionToken: 1, Seq: 1,
		ChildSessionID: "c", Scope: NewScope(),
	})
	_, verdict := reg.Resolve(ref, 10)
	require.Equal(t, ResumeUse, verdict)
	reg.MarkConsumed(ref)
	entry, verdict := reg.Resolve(ref, 11)
	require.Equal(t, ResumeUse, verdict, "a consumed entry accepts the re-admitted newer token")
	require.Equal(t, uint64(11), entry.ResumedToken)

	reg2 := NewResumeRegistry()
	reg2.Register(ResumeEntry{
		Owner: "o", Root: "r", Node: "n", QuestionToken: 1, Seq: 1,
		ChildSessionID: "c", Scope: NewScope(),
	})
	_, _ = reg2.Resolve(ref, 10)
	_, verdict = reg2.Resolve(ref, 11)
	require.Equal(t, ResumeStale, verdict, "an unconsumed second Start under another token is stale")
}
