package agent

// Execution-side question-resolution regressions (Blocker 3): the hold's
// durable half. The published notice must never outlive the hold it
// advertises: an accepted inject resolves the incarnation's notices up to
// the answered sequence, a cancelled ask resolves them too (WithoutCancel
// — the caller's ctx may already be dying), and a NotHeld rejection never
// triggers a blind delete.
//
// Header mutation note: removing the execution-side resolution
// reintroduces the notice-outlives-hold window (direct Runner.Inject and
// caller-cancel paths), which the real-store regressions (AWa5,
// StopWhileHeld, incident chain) pin end to end. A rig without
// BindChildSession cannot exercise the resolver at all — the resolution
// guard skips when the execution's ChildSessionID is empty — so the bind
// is part of the fixture, not the test body.

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/batchdispatch"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/stretchr/testify/require"
)

// recordingQuestionResolver records every call as
// "owner|node|child|token|sequence"; ResolveChildQuestions returns r.err.
type recordingQuestionResolver struct {
	mu    sync.Mutex
	calls []string
	err   error
}

func (r *recordingQuestionResolver) ResolveChildQuestions(ctx context.Context, owner, node, child string, token, sequence int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, owner+"|"+node+"|"+child+"|"+strconv.FormatInt(token, 10)+"|"+strconv.FormatInt(sequence, 10))
	if err := ctx.Err(); err != nil {
		return err
	}
	return r.err
}

func (r *recordingQuestionResolver) recorded() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.calls...)
}

// resolutionRig builds the parking-ask rig used by all three tests: one ask
// at depth 1 through askAndShape, a recording resolver passed through deps
// (batchAgentTestRun preserves unknown deps fields). The returned reader is
// the rig's descendants poller: tests settle it (set(false, true)) at the
// end so the scope watcher can close after the answer/cancel.
func resolutionRig(t *testing.T, tl *questionTestTimeline) (*batchAgentExecution, *batchAgentTestFactory, *recordingQuestionResolver, *batchAgentTestReader) {
	t.Helper()
	turn := newBatchAgentTestTurn(childagent.TurnResult{}, nil)
	factory := newBatchAgentTestFactory(turn)
	factory.useTurn = func(t2 *batchAgentTestTurn, host childagent.Host) {
		// Production binds the child session inside the agent run before
		// any ask (batch_exec_agent.go launches with BindChildSession:
		// e.bindChildSession); the fixture mirrors that. The resolver guard
		// refuses an empty ChildSessionID (batch_exec_agent.go
		// resolvePublishedQuestions), so without the bind the resolution is
		// NEVER exercised. session_notices has no FK on a child id, so no
		// child session row is needed.
		host.BindChildSession(context.Background(), "sess-child-res")
		askAndShape(t2, host, 1, "why?")
	}
	rec := &recordingQuestionResolver{}
	e, factory, reader, _ := batchAgentTestRun(t, batchAgentDeps{QuestionResolver: rec}, factory)
	tl.addf("rig started; asked once at depth 1")
	return e, factory, rec, reader
}

func resolutionWaitHeldPublished(t *testing.T, e *batchAgentExecution, factory *batchAgentTestFactory, tl *questionTestTimeline) {
	t.Helper()
	require.Eventually(t, func() bool {
		depth, held := e.heldDepth()
		return held && depth == 1
	}, 2*time.Second, time.Millisecond, "the question is held at depth 1")
	// The stamp happens after the hold, so wait for the publish before
	// injecting (the sequence fence needs the stamped hold).
	require.Eventually(t, func() bool { return len(factory.questionRig().publishedNotices()) >= 1 },
		2*time.Second, time.Millisecond, "the question is published")
	n := factory.questionRig().publishedNotices()[0]
	tl.addf("published: node=%s token=%d seq=%d child=%s", n.NodeID, n.Token, n.Sequence, n.ChildSessionID)
}

func TestBatchAgentInjectResolvesNoticeWithSequence(t *testing.T) {
	tl := newQuestionTestTimeline(t)
	e, factory, rec, reader := resolutionRig(t, tl)
	resolutionWaitHeldPublished(t, e, factory, tl)
	req := e.snapshotExecutionRequest()
	require.NoError(t, jobbatch.Messenger(e).Inject(context.Background(),
		json.RawMessage(`{"depth":1,"sequence":1,"text":"x"}`)), "the matching answer is accepted")
	tl.addf("inject sequence=1 accepted")
	calls := rec.recorded()
	require.Len(t, calls, 1, "the resolver runs exactly once per accepted answer")
	want := req.SessionID + "|" + string(req.NodeID) + "|" + req.ChildSessionID + "|" + strconv.FormatInt(int64(req.Token), 10) + "|1"
	require.Equal(t, want, calls[0], "the resolution carries the execution's request identity and sequence 1")
	// No blind delete on NotHeld: a second inject at the same payload is
	// rejected and must NOT call the resolver again.
	require.ErrorIs(t, jobbatch.Messenger(e).Inject(context.Background(),
		json.RawMessage(`{"depth":1,"sequence":1,"text":"x"}`)), ErrBatchAgentNotHeld)
	tl.addf("second inject rejected ErrBatchAgentNotHeld")
	require.Len(t, rec.recorded(), 1, "NotHeld never triggers a resolution (no blind delete)")
	// Settle hygiene: confirm descendants terminal so the scope watcher can
	// settle after the answer instead of leaving the poller running.
	reader.set(false, true)
}

func TestBatchAgentInjectResolvesDespiteCancelledCallerCtx(t *testing.T) {
	tl := newQuestionTestTimeline(t)
	e, factory, rec, reader := resolutionRig(t, tl)
	resolutionWaitHeldPublished(t, e, factory, tl)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	// deliver ignores the caller ctx: an already-cancelled ctx must not
	// fail the inject, and the durable resolution must still run
	// (context.WithoutCancel proof).
	require.NoError(t, jobbatch.Messenger(e).Inject(ctx,
		json.RawMessage(`{"depth":1,"sequence":1,"text":"x"}`)),
		"the inject succeeds despite the cancelled caller ctx")
	tl.addf("inject accepted with cancelled caller ctx")
	require.Eventually(t, func() bool { return len(rec.recorded()) >= 1 },
		2*time.Second, time.Millisecond, "the resolution still ran (WithoutCancel)")
	// Settle hygiene: the answer landed; confirm descendants terminal so
	// the scope watcher settles instead of the poller outliving the test.
	reader.set(false, true)
}

func TestBatchAgentAskCancelResolvesNotice(t *testing.T) {
	tl := newQuestionTestTimeline(t)
	turn := newBatchAgentTestTurn(childagent.TurnResult{}, nil)
	factory := newBatchAgentTestFactory(turn)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	factory.useTurn = func(t2 *batchAgentTestTurn, host childagent.Host) {
		go func() {
			err := host.BindChildSession(context.Background(), "sess-child-res")
			if err == nil {
				_, err = host.Ask(ctx, 1, "why?")
			}
			if err == nil {
				t2.setRes(childagent.TurnResult{Response: fantasy.NewTextResponse("unexpected answer")}, nil)
			} else {
				t2.setRes(childagent.TurnResult{Response: fantasy.NewTextErrorResponse(err.Error())}, nil)
			}
			t2.finish()
			t2.exitNow()
		}()
	}
	rec := &recordingQuestionResolver{}
	e, factory, reader, _ := batchAgentTestRun(t, batchAgentDeps{QuestionResolver: rec}, factory)
	resolutionWaitHeldPublished(t, e, factory, tl)
	cancel()
	tl.addf("ask ctx cancelled after held question was published")
	require.Eventually(t, func() bool {
		calls := rec.recorded()
		return len(calls) == 1
	}, 2*time.Second, time.Millisecond,
		"the cancelled ask resolves its published notice exactly once (the cancelled lifecycle)")
	require.Contains(t, rec.recorded()[0], "|1", "the cancelled resolution names sequence 1")
	// Settle hygiene: the asker already finished (ctx.Err); confirm
	// descendants terminal so the scope watcher settles.
	reader.set(false, true)
}

func TestBatchAgentResolutionFailureDoesNotAcceptAnswer(t *testing.T) {
	tl := newQuestionTestTimeline(t)
	e, factory, rec, reader := resolutionRig(t, tl)
	resolutionWaitHeldPublished(t, e, factory, tl)
	failure := errors.New("question resolution transaction failed")
	rec.mu.Lock()
	rec.err = failure
	rec.mu.Unlock()
	raw := json.RawMessage(`{"depth":1,"sequence":1,"text":"x"}`)
	err := e.Inject(context.Background(), raw)
	depth, held := e.heldDepth()
	tl.addf("failed commit: err=%v held=%v depth=%d", err, held, depth)
	require.ErrorIs(t, err, failure)
	require.True(t, held, "the original question must remain answerable after a failed commit")
	require.Equal(t, 1, depth)
	rec.mu.Lock()
	rec.err = nil
	rec.mu.Unlock()
	err = e.Inject(context.Background(), raw)
	tl.addf("retry after store recovery: err=%v", err)
	require.NoError(t, err)
	require.Len(t, rec.recorded(), 2)
	require.ErrorIs(t, e.Inject(context.Background(), raw), ErrBatchAgentNotHeld)
	require.Len(t, rec.recorded(), 2, "duplicate delivery must not commit again")
	reader.set(false, true)
}

// TestBatchAgentRunnerRetriesParkYAfterTimeout exercises the production
// execution watcher and a real Runner: Y is refused while Exit is open, the
// accepted answer's deadline expires, and only after physical exit does the
// watcher's own retry deliver Y and let the Runner settle timeout.
func TestBatchAgentRunnerRetriesParkYAfterTimeout(t *testing.T) {
	turn := newBatchAgentTestTurn(childagent.TurnResult{}, &agentcall.ParkOutcome{Depth: 1, Sequence: 1})
	factory := newBatchAgentTestFactory(turn)
	var runner *jobbatch.Runner
	var p, y atomic.Int32
	const refusedYAttempts = 3
	allowSuccessfulY := make(chan struct{})
	successYAttempt := make(chan struct{}, 1)
	port := childagent.ParkPortFunc(func(ctx context.Context, ev jobbatch.Event) error {
		if ev.Type == jobbatch.EventParkPublished {
			p.Add(1)
		}
		if ev.Type == jobbatch.EventParkAcknowledged {
			attempt := y.Add(1)
			if attempt <= refusedYAttempts {
				return errors.New("transient Y persistence refusal")
			}
			successYAttempt <- struct{}{}
			select {
			case <-allowSuccessfulY:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return runner.DeliverParkEvent(ctx, ev)
	})
	reader := newBatchAgentTestReader(true, false)
	deps := batchAgentDeps{Runs: factory, Park: port, ParkRetryWait: func(ctx context.Context, _ int) {
		select {
		case <-ctx.Done():
		case <-time.After(time.Millisecond):
		}
	}}
	deps.Descendants = reader
	executor := newBatchExecutor(batchLeafEnv{}, map[string]batchLeafFamily{
		batchdispatch.KindAgent: newBatchAgentFamily(deps),
	})
	var err error
	runner, err = jobbatch.NewRunner(context.Background(), jobbatch.RunnerConfig{
		Executor: executor, Limits: jobbatch.Limits{MaxConcurrent: 1, MaxDepth: 4, MaxNodes: 8},
		ControlTimeout: time.Second, RecordRetention: 32,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = runner.Close(ctx)
	})
	payload, err := json.Marshal(batchLeafPayload{Tool: "agent", ToolCallID: "park-timeout", SessionID: t.Name(), Input: json.RawMessage(`{}`), QuestionRoute: true})
	require.NoError(t, err)
	batch, err := runner.Submit(context.Background(), jobbatch.SubmitRequest{Root: "park-timeout", Spec: jobbatch.OneItem(jobbatch.TaskSpec{
		Kind: batchdispatch.KindAgent, Payload: payload, Timeout: 150 * time.Millisecond, PauseTimeoutWhenParked: true,
	})})
	require.NoError(t, err)
	turn.finish()
	require.Eventually(t, func() bool { return p.Load() == 1 }, 2*time.Second, time.Millisecond, "watcher P reached Runner")
	view, err := runner.View(context.Background(), "park-timeout.1")
	require.NoError(t, err)
	require.NoError(t, runner.DeliverParkEvent(context.Background(), jobbatch.Event{Type: jobbatch.EventAnswerAccepted, Node: view.ID, Token: view.Token, Seq: 1}))
	require.Eventually(t, func() bool {
		v, verr := runner.View(context.Background(), view.ID)
		return verr == nil && v.Cause == jobbatch.CauseTimeout && v.State == jobbatch.StateCancelling
	}, 3*time.Second, time.Millisecond, "timeout latches but waits for physical quiescence/Y")
	require.Equal(t, int32(0), y.Load(), "Y cannot be delivered before turn.Exit")
	readsBeforeExit := reader.count()
	turn.exitOnly()
	require.Eventually(t, func() bool {
		return reader.count() > readsBeforeExit
	}, 2*time.Second, time.Millisecond, "watcher observes nonquiet descendants after physical exit")
	require.Equal(t, int32(0), y.Load(), "nonquiet descendants prevent all Y attempts")
	reader.set(false, true)
	select {
	case <-successYAttempt:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "watcher did not retry Y after descendants became quiet")
	}
	require.Equal(t, int32(refusedYAttempts+1), y.Load(), "refused Y attempts precede successful actual Runner Y")
	stillCancelling, err := runner.View(context.Background(), view.ID)
	require.NoError(t, err)
	require.Equal(t, jobbatch.StateCancelling, stillCancelling.State, "settlement awaits successful actual Runner Y")
	close(allowSuccessfulY)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	summary, err := batch.Wait(ctx)
	require.NoError(t, err)
	require.Equal(t, jobbatch.StateFailed, summary.State, "the parallel root aggregates a timed-out child as failed")
	leaf, err := runner.View(context.Background(), view.ID)
	require.NoError(t, err)
	require.Equal(t, jobbatch.StateTimedOut, leaf.State)
	require.Equal(t, jobbatch.CauseTimeout, leaf.Cause)
	require.Equal(t, int32(refusedYAttempts+1), y.Load(), "the production watcher retried Y and delivered it after quiet")
}
