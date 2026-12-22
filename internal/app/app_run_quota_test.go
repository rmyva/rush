package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"charm.land/fantasy"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/retrycls"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/usage"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/app/appbatch"
	"github.com/PHPCraftdream/rush/internal/app/apprun"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

// Revert-check: treating ordinary 429 as IsHardQuotaLimit prevents the coordinator retry.
func TestCLIQuotaRetryable429Unchanged(t *testing.T) {
	var firstAt time.Time
	h := newLoopHarness(t, func(_ *loopHarness, w http.ResponseWriter, _ []byte, _ bool, n int) {
		if n == 1 {
			firstAt = time.Now()
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Retry-After", "0.1")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"message":"server overloaded","type":"rate_limit","code":"rate_limit"}}`))
			return
		}
		loopText(w, "ok", "retry succeeded", 1, 1)
	})
	res, _, err := h.run(loopCtx(t), RunOverrides{})
	require.NoError(t, err)
	require.Equal(t, "end_turn", res.ExitReason)
	require.GreaterOrEqual(t, time.Since(firstAt), 100*time.Millisecond)
	require.Greater(t, h.requests.Load(), int32(1))
	require.Empty(t, res.ResumeCommand)
}

func quotaResponse(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Retry-After", "3600")
	w.WriteHeader(http.StatusTooManyRequests)
	_, _ = w.Write([]byte(`{"error":{"message":"hard usage limit quota exhausted","type":"quota","code":"quota"}}`))
}

// Revert-check: removing cliLoop.latchQuota from firstTurnPhase permits a completion Drain.
func TestCLIQuotaFirstWaitsPersistsAndResumes(t *testing.T) {
	setProviderMaxRetriesForTest(t, 0)
	defer agent.SetDrainPacingForTest(100*time.Millisecond, 50*time.Millisecond, 0)()
	var resume bool
	var lastQuotaAt atomic.Int64
	h := newLoopHarness(t, func(h *loopHarness, w http.ResponseWriter, body []byte, _ bool, n int) {
		if resume {
			require.Contains(t, string(body), "own-output")
			require.Contains(t, string(body), "child-output")
			loopText(w, "resumed", "resumed persisted results", 1, 1)
			return
		}
		require.LessOrEqual(t, n, agentcall.ProviderMaxRetries+1, "no own turn after quota")
		lastQuotaAt.Store(time.Now().UnixNano())
		quotaResponse(w)
	})
	ctx := loopCtx(t)
	child, err := h.app.Sessions.Create(ctx, "child")
	require.NoError(t, err)
	claimDelegation(t, ctx, h.app, h.sessionID, "child-job", child.ID)
	history, err := h.app.Sessions.Create(ctx, "historical child")
	require.NoError(t, err)
	claimDelegation(t, ctx, h.app, h.sessionID, "historical-child", history.ID)
	f6a2ClaimOwnCommandJob(t, ctx, h.app, h.sessionID, "own-bash")
	completeDelegation(t, ctx, h.app, h.sessionID, "historical-child", "historical-output", false)
	h.afterFirstTurn(func() {
		go func() {
			time.Sleep(150 * time.Millisecond)
			// Own command completion: the f6a2 root+task-child projection
			// with the wake notice on the task node. Error-returning for
			// this goroutine.
			e := e3CompleteOwnJobErr(ctx, h.app, h.sessionID, "own-bash", "own-output")
			require.NoError(t, e)
			time.Sleep(150 * time.Millisecond)
			completeDelegation(t, ctx, h.app, h.sessionID, "child-job", "child-output", true)
		}()
	})
	res, wire, runErr := h.run(ctx, RunOverrides{})
	require.Error(t, runErr)
	require.Equal(t, "provider_limit", res.ExitReason)
	require.EqualValues(t, agentcall.ProviderMaxRetries+1, h.requests.Load())
	// Identity-based: the raw key set is {own-bash, <ownRoot>.1, child-job,
	// <childRoot>.1} -- the root exports under its tool-call id AND each task
	// under its node id (app_batch_cutover_facts.go:151-202), so the alias
	// keys are validated then NORMALISED away before the exact-key check.
	_, ownAlias := f6FindDelegationNodes(t, h.app, h.sessionID, "own-bash")
	_, childAlias := f6FindDelegationNodes(t, h.app, h.sessionID, "child-job")
	results := map[string][]string{}
	for _, work := range res.FinishedWork {
		require.NotEqual(t, "historical-child", work.JobID)
		results[work.JobID] = append(results[work.JobID], work.Result)
	}
	for alias, want := range map[string]string{ownAlias: "own-output", childAlias: "child-output"} {
		entries, ok := results[alias]
		if !ok {
			continue
		}
		for _, aliasResult := range entries {
			require.Equal(t, want, aliasResult,
				"the task alias of %s must export the same result as its root", alias)
		}
		delete(results, alias)
	}
	require.Len(t, results, 2, "exactly the two logical jobs may be exported")
	require.Contains(t, results, "own-bash")
	require.Equal(t, []string{"own-output"}, results["own-bash"])
	require.Contains(t, results, "child-job")
	require.Equal(t, []string{"child-output"}, results["child-job"])
	require.Contains(t, wire, "own-output")
	require.Contains(t, wire, "child-output")
	require.Contains(t, res.ResumeCommand, "--role smart --session "+h.sessionID)
	reset, err := time.Parse(time.RFC3339, res.QuotaResetAt)
	require.NoError(t, err)
	require.WithinDuration(t, time.Unix(0, lastQuotaAt.Load()).Add(time.Hour), reset, 10*time.Second)
	deliveries := e3BatchNoticeDeliveries(t, h.app, h.sessionID)
	require.NotEmpty(t, deliveries)
	for _, delivery := range deliveries {
		require.Equal(t, "pending", delivery)
	}
	resume = true
	res, _, runErr = h.run(ctx, RunOverrides{})
	require.NoError(t, runErr)
	require.Equal(t, "resumed persisted results", res.FinalText)
	deliveries = e3BatchNoticeDeliveries(t, h.app, h.sessionID)
	require.NotEmpty(t, deliveries)
	for _, delivery := range deliveries {
		require.Equal(t, "done", delivery)
	}
}

// Revert-check: removing cliLoop.quotaPhase from decidePhase waits for the future once schedule.
func TestCLIQuotaDrainIgnoresFutureAwaitSchedule(t *testing.T) {
	setProviderMaxRetriesForTest(t, 0)
	defer agent.SetDrainPacingForTest(100*time.Millisecond, 50*time.Millisecond, 0)()
	h := newLoopHarness(t, func(h *loopHarness, w http.ResponseWriter, _ []byte, _ bool, n int) {
		if n == 1 {
			h.seedDebt()
			loopText(w, "first", "keep answer", 1, 1)
			return
		}
		require.LessOrEqual(t, n, agentcall.ProviderMaxRetries+2)
		quotaResponse(w)
	})
	ctx := loopCtx(t)
	scheduler := h.app.AgentCoordinator.(tools.WakeControl)
	_, err := scheduler.ScheduleWakeOnceDelay(ctx, h.sessionID, 3600, "await_tasks max_wait elapsed")
	require.NoError(t, err)
	start := time.Now()
	res, wire, runErr := h.run(ctx, RunOverrides{})
	require.Error(t, runErr)
	require.Equal(t, "provider_limit", res.ExitReason)
	require.Equal(t, "keep answer", res.FinalText)
	require.EqualValues(t, agentcall.ProviderMaxRetries+2, h.requests.Load())
	// Pinned waits are 15s total; 60s leaves ample headroom for
	// scheduling even if the pin is later raised.
	require.Less(t, time.Since(start), 60*time.Second)
	require.Contains(t, wire, "once schedules")
	require.True(t, cliScopeOf(t, h.app, h.sessionID).OnceWakeOpen)
}

// Revert-check: removing quotaPhase's durable finish metadata read drops pending child questions.
func TestCLIQuotaPreservesPendingChildQuestion(t *testing.T) {
	setProviderMaxRetriesForTest(t, 0)
	h := newLoopHarness(t, func(_ *loopHarness, w http.ResponseWriter, _ []byte, _ bool, _ int) { quotaResponse(w) })
	ctx := loopCtx(t)
	child, err := h.app.Sessions.Create(ctx, "question child")
	require.NoError(t, err)
	// The finish metadata alone never clears live work (cli_active_work.go
	// cliActiveWorkBatch); only the CURRENT committed held-question identity
	// makes the delegation dormant. Seed a token-carrying live delegation
	// (f6ReserveDelegation's nodes carry token 0, which BatchPublishQuestion
	// refuses) and publish through the real committed path.
	e3ReserveDelegationWithToken(t, h.app, h.sessionID, "held-child", child.ID)
	e3PublishHeldQuestion(t, ctx, h.app, h.sessionID, "held-child", child.ID, "which port?")
	_, err = h.app.Messages.Create(ctx, child.ID, message.CreateMessageParams{Role: message.Assistant, Parts: []message.ContentPart{
		message.Finish{Reason: message.FinishReasonError, Message: "Stopped: agent asked a question and is awaiting an answer", Details: agent.AwaitingAnswerGuidance("which port?", []string{"8080"}, child.ID, "smart")},
	}})
	require.NoError(t, err)
	res, wire, runErr := h.run(ctx, RunOverrides{})
	require.Error(t, runErr)
	require.Equal(t, "provider_limit", res.ExitReason)
	require.Len(t, res.PendingChildQuestions, 1)
	require.Contains(t, wire, "which port?")
	require.EqualValues(t, agentcall.ProviderMaxRetries+1, h.requests.Load())
	var decoded RunResult
	require.NoError(t, json.Unmarshal([]byte(wire), &decoded))
	require.Contains(t, strings.Join([]string{decoded.Error, decoded.ResumeCommand}, " "), "--role smart")
}

// Revert-check: treating the finish metadata alone as a
// committed question (dropping batchCommittedQuestionChildren's marker/token
// fence) would classify the live delegation dormant and let the run exit with
// a PendingChildQuestions entry -- losing the live work the delegation still
// holds. The twin seeds ONLY the finish block: the run must keep waiting on
// the live delegation ("still has active work") until the run deadline and
// never report a pending question.
func TestCLIQuotaFinishMetadataAloneDoesNotClearLiveWork(t *testing.T) {
	setProviderMaxRetriesForTest(t, 0)
	h := newLoopHarness(t, func(_ *loopHarness, w http.ResponseWriter, _ []byte, _ bool, _ int) { quotaResponse(w) })
	ctx := loopCtx(t)
	child, err := h.app.Sessions.Create(ctx, "twin child")
	require.NoError(t, err)
	claimDelegation(t, ctx, h.app, h.sessionID, "held-child-twin", child.ID)
	_, err = h.app.Messages.Create(ctx, child.ID, message.CreateMessageParams{Role: message.Assistant, Parts: []message.ContentPart{
		message.Finish{Reason: message.FinishReasonError, Message: "Stopped: agent asked a question and is awaiting an answer", Details: agent.AwaitingAnswerGuidance("which port?", []string{"8080"}, child.ID, "smart")},
	}})
	require.NoError(t, err)
	// The run is ended by the test the moment the "still has active work"
	// diagnostic appears (a generous cap guards a hang), not by a fixed 1 s
	// deadline: on a loaded machine the setup alone can outlast such a window
	// and the diagnostic would never be printed before the deadline.
	runCtx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	// Capture stderr exactly like app_run_quota_boundary_test.go:25-26:
	// the "still has active work" diagnostic goes to errOut()
	// (app_run_async.go:272-279 -> cliLoopStderr), never to the JSON wire.
	var stderrOut guardedBuffer
	prevStderr := cliLoopStderr
	cliLoopStderr = &stderrOut
	t.Cleanup(func() { cliLoopStderr = prevStderr })
	go func() {
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-tick.C:
				if strings.Contains(stderrOut.String(), "still has active work") {
					cancel()
					return
				}
			}
		}
	}()
	res, _, runErr := h.run(runCtx, RunOverrides{})
	require.Error(t, runErr)
	require.NotNil(t, res)
	// Deadline expiry while quotaPhase waits on the live delegation keeps
	// ExitReason "canceled" (app_run_async_exit.go:91-101).
	require.Equal(t, "canceled", res.ExitReason)
	require.Zero(t, len(res.PendingChildQuestions),
		"finish metadata without a committed marker question is NOT a pending child question")
	require.Contains(t, stderrOut.String(), "still has active work",
		"the loop must keep waiting on the live delegation")
}

// quotaLatchReaderCounter wraps the App's production BatchFinishedWork
// closure on a cliLoop's env AND host env with a call counter, never faking
// the reader itself: every quota read still goes through
// appbatch.BatchFinishedWork against the real database.
type quotaLatchReaderCounter struct {
	calls    int
	lastRows []appbatch.QuotaWorkRow
}

func wrapBatchFinishedWorkCounter(l *cliLoop) *quotaLatchReaderCounter {
	c := &quotaLatchReaderCounter{}
	orig := l.env.BatchFinishedWork
	wrapped := func(ctx context.Context, sessionID string) ([]appbatch.QuotaWorkRow, bool, error) {
		c.calls++
		rows, incomplete, err := orig(ctx, sessionID)
		c.lastRows = rows
		return rows, incomplete, err
	}
	l.env.BatchFinishedWork = wrapped
	// Rebuild the host from the wrapped env (LoopHost is an interface; the
	// concrete loopHost's env is unexported). newLoopHost copies the RunEnv
	// value, so l.host.BatchFinishedWork still resolves the wrapped closure,
	// whose orig IS the App's production batchFinishedWork.
	l.host = newLoopHost(l.env)
	return c
}

func newQuotaLatchLoop(t *testing.T, h *loopHarness, sessionID string) (*cliLoop, *bytes.Buffer) {
	t.Helper()
	errOut := &bytes.Buffer{}
	return &cliLoop{
		env:       h.app.runEnv(),
		host:      h.app.loopHost(),
		source:    driverSource(t, h.app),
		ctx:       loopCtx(t),
		sessionID: sessionID,
		output:    &bytes.Buffer{},
		stderr:    errOut,
		mode:      RunModeJSON,
	}, errOut
}

// Revert-check: deleting quotaPhase's durable quotaJobsInTree read (the fresh
// finished-work read at app_run_async_wait.go:683) makes the exit see only
// the latch snapshot; its first failure is the reader-was-called-again
// assertion (calls == 2). Alternate mutation: quotaRowExports (or its caller)
// requiring Announced; its first failure is the exact-one-FinishedWork
// assertion, because an unannounced root that finished after the latch must
// still export (quotaRowExports deliberately does not require Announced).
func TestCLIQuotaPhaseExportsUnannouncedFinishAfterLatch(t *testing.T) {
	h := newLoopHarness(t, func(_ *loopHarness, w http.ResponseWriter, _ []byte, _ bool, _ int) {
		quotaResponse(w)
	})
	ctx := loopCtx(t)
	owner := "quota-latch-owner"
	_, err := h.app.Sessions.CreateWithID(ctx, owner, owner)
	require.NoError(t, err)

	// One-task root, durably RUNNING and unannounced before the latch (no
	// started announcement, no notices): the quota latch must snapshot it as
	// not-yet-terminal. Reserved through the real batch store with the App's
	// actual host identity so the later sequence-fenced Project at sequence 2
	// is accepted.
	store := session.NewBatchStore(h.app.DB())
	res, err := store.Reserve(ctx, session.BatchReservation{
		Owner: owner, Host: f6HostID(t, h.app), RunnerID: f6BatchRunner, ToolCallID: "call-q-latch",
		InputHash: "q-latch-hash", Sequence: 1,
		Root: session.BatchReservationNode{Values: db.ReserveBatchNodeParams{
			Kind: "batch", Mode: nullString("parallel"), State: "running", ControlState: "none",
		}, Children: []session.BatchReservationNode{{Values: db.ReserveBatchNodeParams{
			Kind: "task", TaskKind: nullString("shell"), State: "running", ControlState: "none",
		}}}},
	})
	require.NoError(t, err)
	rootID, taskID := res.Snapshot.Root.RootID, res.Snapshot.Nodes[1].NodeID

	l, errOut := newQuotaLatchLoop(t, h, owner)
	counter := wrapBatchFinishedWorkCounter(l)
	l.final = &RunResult{SessionID: owner, ToolCalls: []ToolCallStat{}}

	// The latch: a real hard quota error takes the terminal snapshot first.
	l.latchQuota(fmt.Errorf("wrapped: %w", &fantasy.ProviderError{StatusCode: 429, Message: "quota exhausted"}))
	require.NotNil(t, l.quota, "the hard quota error must latch the quota stop")
	require.False(t, l.quota.snapshotIncomplete)
	require.Equal(t, 1, counter.calls, "the latch took exactly one finished-work read")
	require.Len(t, counter.lastRows, 1)
	require.Equal(t, "running", counter.lastRows[0].State, "the latch read saw the task still running")
	require.False(t, l.quota.terminal[rootID+"/"+taskID], "the running task was not terminal at the latch")

	// Finish AFTER the latch through the real batch store projection, with
	// NO completion notice selected (empty Notices): the root's announcement
	// never lands, so the exported row stays Announced=false.
	proj := session.BatchProjection{
		Host: f6HostID(t, h.app), RunnerID: f6BatchRunner, Sequence: 2,
		Roots: []session.BatchRootProjection{{Owner: owner, Root: rootID, Updates: []db.ProjectBatchNodeParams{
			{NodeID: rootID, State: "completed", OutcomeState: "completed", OutcomeSummary: "", ControlState: "none"},
			{NodeID: taskID, State: "completed", OutcomeState: "completed", OutcomeSummary: "q-latch output", ControlState: "none"},
		}}},
	}
	require.NoError(t, store.Project(ctx, proj))

	// The REAL quotaPhase on the App's actual coordinator as source.
	step := l.quotaPhase()
	require.Error(t, step.err)
	require.Equal(t, "provider_limit", l.final.ExitReason)
	require.Equal(t, 2, counter.calls, "quotaPhase made the later durable finished-work read after the latch")
	require.Len(t, counter.lastRows, 1)
	require.Equal(t, "completed", counter.lastRows[0].State)
	require.False(t, counter.lastRows[0].Announced, "the production reader returns the unannounced row")
	require.Equal(t, "q-latch output", counter.lastRows[0].Result)
	// The matching FinishedWork exports EXACTLY ONCE with the expected summary.
	require.Len(t, l.final.FinishedWork, 1, "the unannounced post-latch finish exports exactly once")
	work := l.final.FinishedWork[0]
	require.Equal(t, owner, work.SessionID)
	require.Equal(t, "call-q-latch", work.JobID, "the one-task root exports under its call id")
	require.Equal(t, "completed", work.State)
	require.Equal(t, "q-latch output", work.Result)
	// No completion notice was selected for the projected finish.
	for _, node := range []string{rootID, taskID} {
		var selected int
		require.NoError(t, h.app.DB().QueryRowContext(ctx,
			`SELECT notice_selected FROM batch_nodes WHERE node_id = ?`, node).Scan(&selected))
		require.Zero(t, selected, "the finish was projected without any completion notice")
	}
	require.Contains(t, errOut.String(), "Finished "+owner+"/call-q-latch (completed): q-latch output")

	// A second no-finished-task session on the SAME App exits as before with
	// no FinishedWork and no extra snapshot export.
	quiet := "quota-latch-quiet"
	_, err = h.app.Sessions.CreateWithID(ctx, quiet, quiet)
	require.NoError(t, err)
	l2, _ := newQuotaLatchLoop(t, h, quiet)
	l2.final = &RunResult{SessionID: quiet, ToolCalls: []ToolCallStat{}}
	counter2 := wrapBatchFinishedWorkCounter(l2)
	l2.latchQuota(fmt.Errorf("wrapped: %w", &fantasy.ProviderError{StatusCode: 429, Message: "quota exhausted"}))
	require.NotNil(t, l2.quota)
	step2 := l2.quotaPhase()
	require.Error(t, step2.err)
	require.Equal(t, "provider_limit", l2.final.ExitReason)
	require.Empty(t, l2.final.FinishedWork, "no finished work for the quiet session")
	require.Equal(t, 2, counter2.calls)
}

// quotaResponseAfter answers a hard quota with the given Retry-After
// delta-seconds; QuotaLimitResetTime turns it into seam-now+delta.
func quotaResponseAfter(w http.ResponseWriter, retryAfter string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Retry-After", retryAfter)
	w.WriteHeader(http.StatusTooManyRequests)
	_, _ = w.Write([]byte(`{"error":{"message":"hard usage limit quota exhausted","type":"quota","code":"quota"}}`))
}

// installQuotaWaitSeams pins the quota wait's clock and pacing to fake
// closures so no test below ever really sleeps. The returned resync re-arms
// the no-provider-call assertion for the next wait (used when a second wait
// legitimately follows a resumed provider request).
func installQuotaWaitSeams(t *testing.T, h *loopHarness) (func() time.Time, *int, func()) {
	t.Helper()
	t0 := time.Now()
	clock := t0
	cliLoopNow = func() time.Time { return clock }
	ticks := 0
	var prevRequests int32 = -1
	cliQuotaWaitTick = func(_ context.Context, d time.Duration) bool {
		cur := h.requests.Load()
		if prevRequests >= 0 {
			require.Equal(t, prevRequests, cur, "no provider request during the quota wait")
		}
		prevRequests = cur
		clock = clock.Add(d)
		ticks++
		return true
	}
	resync := func() { prevRequests = -1 }
	t.Cleanup(func() { cliLoopNow = nil; cliQuotaWaitTick = nil })
	return func() time.Time { return clock }, &ticks, resync
}

// waitRunCtx is a context WITHOUT a deadline: a deadline ctx would make
// QuotaWaitPlan refuse the wait (the reset sits past the cap) and the
// wait tests would silently exercise the exit path instead.
func waitRunCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	return ctx
}

// Revert-check m1: skipping the wait exits provider_limit instead of resuming.
func TestCLIQuotaWaitFlagWaitsAndResumesSameSession(t *testing.T) {
	setProviderMaxRetriesForTest(t, 0)
	h := newLoopHarness(t, func(h *loopHarness, w http.ResponseWriter, body []byte, _ bool, n int) {
		switch n {
		case 1:
			quotaResponseAfter(w, "90")
		case 2:
			require.Contains(t, string(body), apprun.ContinueUnfinishedPrompt,
				"the resumed continuation turn must carry the fixed continuation prompt")
			loopText(w, "r2", "resumed ok", 1, 1)
		default:
			t.Error("unexpected provider request after the resume")
		}
	})
	_, tickCount, _ := installQuotaWaitSeams(t, h)
	var stderrOut syncBuffer
	prevStderr := cliLoopStderr
	cliLoopStderr = &stderrOut
	t.Cleanup(func() { cliLoopStderr = prevStderr })
	res, _, runErr := h.run(waitRunCtx(t), RunOverrides{WaitQuotaReset: true})
	require.NoError(t, runErr)
	require.Equal(t, "end_turn", res.ExitReason)
	require.Equal(t, h.sessionID, res.SessionID, "the continuation runs on the SAME session")
	require.Equal(t, "resumed ok", res.FinalText)
	require.EqualValues(t, 2, h.requests.Load(), "exactly one resumed continuation request")
	require.GreaterOrEqual(t, *tickCount, 2, "the wait loop actually ticked")
	require.Contains(t, stderrOut.String(), "quota until")
	require.Regexp(t, `quota until \d{2}:\d{2}`, stderrOut.String())
}

// Revert-check m2: waiting past the run's remaining cap turns the
// provider_limit exit into a deadline-canceled wait.
func TestCLIQuotaWaitResetBeyondCapExitsAsToday(t *testing.T) {
	setProviderMaxRetriesForTest(t, 0)
	h := newLoopHarness(t, func(_ *loopHarness, w http.ResponseWriter, _ []byte, _ bool, n int) {
		if n == 1 {
			quotaResponseAfter(w, "90")
			return
		}
		t.Error("no request may follow the quota when the reset is past the cap")
	})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	res, wire, runErr := h.run(ctx, RunOverrides{WaitQuotaReset: true})
	require.Error(t, runErr)
	// provider_limit proves no wait: waiting would hit the 2s deadline and
	// exit canceled.
	require.Equal(t, "provider_limit", res.ExitReason)
	reset, err := time.Parse(time.RFC3339, res.QuotaResetAt)
	require.NoError(t, err)
	require.WithinDuration(t, time.Now().Add(90*time.Second), reset, 15*time.Second)
	require.Contains(t, res.ResumeCommand, "--role smart --session "+h.sessionID)
	require.EqualValues(t, 1, h.requests.Load())
	require.Contains(t, wire, "quota_reset_at")
	require.Contains(t, wire, "resume_command")
	require.ErrorContains(t, runErr, "Limit resets: "+reset.In(usage.DisplayZone()).Format("2006-01-02 15:04:05 -07:00")+" (local time)")
}

// Revert-check m7: treating an unknown reset as known must not wait.
func TestCLIQuotaWaitUnknownResetExitsAsToday(t *testing.T) {
	setProviderMaxRetriesForTest(t, 0)
	h := newLoopHarness(t, func(_ *loopHarness, w http.ResponseWriter, _ []byte, _ bool, _ int) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"message":"hard usage limit quota exhausted","type":"quota","code":"quota"}}`))
	})
	_, _, _ = installQuotaWaitSeams(t, h)
	res, _, runErr := h.run(waitRunCtx(t), RunOverrides{WaitQuotaReset: true})
	require.Error(t, runErr)
	require.Equal(t, "provider_limit", res.ExitReason)
	require.EqualValues(t, 1, h.requests.Load())
}

// Revert-check m3: honouring the wait without the flag hangs today's runs.
func TestCLIQuotaWaitFlagAbsentExitsAsToday(t *testing.T) {
	setProviderMaxRetriesForTest(t, 0)
	h := newLoopHarness(t, func(_ *loopHarness, w http.ResponseWriter, _ []byte, _ bool, n int) {
		if n == 1 {
			quotaResponseAfter(w, "90")
			return
		}
		t.Error("no request may follow the quota when the flag is absent")
	})
	_, _, _ = installQuotaWaitSeams(t, h)
	res, _, runErr := h.run(waitRunCtx(t), RunOverrides{})
	require.Error(t, runErr)
	require.Equal(t, "provider_limit", res.ExitReason)
	require.EqualValues(t, 1, h.requests.Load())
}

// Revert-check m4: ignoring the stop during the wait would resume the session
// after an operator cancel.
func TestCLIQuotaWaitCancelDuringWaitEndsCanceled(t *testing.T) {
	setProviderMaxRetriesForTest(t, 0)
	h := newLoopHarness(t, func(_ *loopHarness, w http.ResponseWriter, body []byte, _ bool, n int) {
		if n == 1 {
			quotaResponseAfter(w, "90")
			return
		}
		t.Errorf("no provider call may follow the cancel; got body %q", string(body))
	})
	_, tickCount, _ := installQuotaWaitSeams(t, h)
	ctx := waitRunCtx(t)
	cliQuotaWaitTick = func(tickCtx context.Context, d time.Duration) bool {
		ticks := *tickCount
		*tickCount++
		if ticks == 1 {
			require.NoError(t, h.app.Sessions.RequestCancel(ctx, h.sessionID))
		}
		return true
	}
	res, _, runErr := h.run(ctx, RunOverrides{WaitQuotaReset: true})
	require.Error(t, runErr)
	require.Equal(t, "canceled", res.ExitReason)
	require.EqualValues(t, 1, h.requests.Load(), "zero provider calls after the cancel")
}

// Revert-check: a second hard quota after the resume must wait again, still
// under the same cap, and then finish end_turn on the same session.
func TestCLIQuotaWaitSecondQuotaWaitsAgain(t *testing.T) {
	setProviderMaxRetriesForTest(t, 0)
	var resync func()
	h := newLoopHarness(t, func(_ *loopHarness, w http.ResponseWriter, _ []byte, _ bool, n int) {
		switch n {
		case 1, 2:
			quotaResponseAfter(w, "90")
			resync()
		case 3:
			loopText(w, "r3", "second resume ok", 1, 1)
		default:
			t.Error("unexpected provider request")
		}
	})
	_, tickCount, syncFn := installQuotaWaitSeams(t, h)
	resync = syncFn
	res, _, runErr := h.run(waitRunCtx(t), RunOverrides{WaitQuotaReset: true})
	require.NoError(t, runErr)
	require.Equal(t, "end_turn", res.ExitReason)
	require.Equal(t, "second resume ok", res.FinalText)
	require.EqualValues(t, 3, h.requests.Load())
	require.GreaterOrEqual(t, *tickCount, 4, "two waits happened")
	require.Equal(t, h.sessionID, res.SessionID)
}

// guardedBuffer is a mutex-guarded writer whose contents may be read while
// the run still writes to it.
type guardedBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (g *guardedBuffer) Write(p []byte) (int, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.b.Write(p)
}

func (g *guardedBuffer) String() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.b.String()
}

// TestCLIRateLimitExhaustedEnvelope: a provider 429 that ends the run
// (here retries disabled) maps to exit_reason "rate_limited" with
// retry_after_seconds and a final_text naming the provider and retry time.
func TestCLIRateLimitExhaustedEnvelope(t *testing.T) {
	setProviderMaxRetriesForTest(t, 0)
	h := newLoopHarness(t, func(_ *loopHarness, w http.ResponseWriter, _ []byte, _ bool, _ int) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Retry-After", "45")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"message":"Rate limit reached for requests","type":"rate_limit_exceeded","code":"rate_limit_exceeded"}}`))
	})
	live := h.app.Config()
	require.NotNil(t, live.Options)
	opts := *live.Options
	zero := 0
	opts.StreamStallRetries = &zero
	live.Options = &opts
	res, wire, err := h.run(loopCtx(t), RunOverrides{})
	require.Error(t, err)
	require.NotNil(t, res)
	require.Equal(t, "rate_limited", res.ExitReason)
	require.EqualValues(t, 45, res.RetryAfterSeconds)
	require.Contains(t, res.FinalText, "openaicompat")
	require.Contains(t, res.FinalText, "retry at")
	require.Contains(t, res.Error, "Rate limit reached for requests")
	require.Contains(t, wire, `"exit_reason":"rate_limited"`)
	require.Contains(t, wire, `"retry_after_seconds":45`)
	var coded interface{ ExitCode() int }
	require.False(t, errors.As(err, &coded), "rate_limited uses the generic non-zero exit code")
	var incomplete *RunIncompleteError
	require.ErrorAs(t, err, &incomplete)
	require.Equal(t, "rate_limited", incomplete.Reason)
}

// TestCLIRateLimitBudgetExhaustedEnvelope: exhausting the 429 retry budget
// ends the run with exit_reason "rate_limited", retry_after_seconds (the
// next scheduled wait when the provider sent none) and the generic
// failed-run exit path.
func TestCLIRateLimitBudgetExhaustedEnvelope(t *testing.T) {
	setProviderMaxRetriesForTest(t, 0)
	restoreBudget := agent.SetRateLimitBudgetForTest(0)
	t.Cleanup(restoreBudget)
	restoreJitter := retrycls.SetRateLimitJitterSourceForTest(func() float64 { return 0.5 })
	t.Cleanup(restoreJitter)
	h := newLoopHarness(t, func(_ *loopHarness, w http.ResponseWriter, _ []byte, _ bool, _ int) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"message":"Rate limit reached for requests","type":"rate_limit_exceeded","code":"rate_limit_exceeded"}}`))
	})
	res, wire, err := h.run(loopCtx(t), RunOverrides{})
	require.Error(t, err)
	require.NotNil(t, res)
	require.Equal(t, "rate_limited", res.ExitReason)
	require.EqualValues(t, 10, res.RetryAfterSeconds, "no Retry-After: the next scheduled wait (10s at center sample)")
	require.Contains(t, res.FinalText, "openaicompat")
	require.Contains(t, res.FinalText, "retry at")
	require.Contains(t, res.Error, "Rate limit reached for requests")
	require.Contains(t, wire, `"exit_reason":"rate_limited"`)
	require.Contains(t, wire, `"retry_after_seconds":10`)
	var coded interface{ ExitCode() int }
	require.False(t, errors.As(err, &coded), "rate_limited uses the generic non-zero exit code")
	var incomplete *RunIncompleteError
	require.ErrorAs(t, err, &incomplete)
	require.Equal(t, "rate_limited", incomplete.Reason)
}

// TestCLIRateLimitCarryOverFromDrainKeepsAnswer: a first turn that succeeds,
// then a Drain whose first provider step answers 429 with Retry-After, ends
// with exit_reason "rate_limited", retry_after_seconds equal to the
// Retry-After, the earlier answer kept in final_text, and an error naming the
// provider and the retry time.
func TestCLIRateLimitCarryOverFromDrainKeepsAnswer(t *testing.T) {
	setProviderMaxRetriesForTest(t, 0)
	defer agent.SetDrainPacingForTest(20*time.Millisecond, 0, 0)()
	h := newLoopHarness(t, func(_ *loopHarness, w http.ResponseWriter, _ []byte, drain bool, _ int) {
		if drain {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Retry-After", "45")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"message":"Rate limit reached for requests","type":"rate_limit_exceeded","code":"rate_limit_exceeded"}}`))
			return
		}
		loopText(w, "a", "first answer", 11, 3)
	})
	h.afterFirstTurn(h.seedDebt)
	res, wire, err := h.run(loopCtx(t), RunOverrides{})
	require.Error(t, err)
	require.NotNil(t, res)
	require.Equal(t, "rate_limited", res.ExitReason)
	require.EqualValues(t, 45, res.RetryAfterSeconds)
	require.Equal(t, "first answer", res.FinalText, "the earlier good answer stays in final_text")
	require.Contains(t, res.Error, "openaicompat")
	require.Contains(t, res.Error, "retry at")
	require.EqualValues(t, 3, h.drains.Load(), "three failed Drain attempts before the debt closes")
	require.EqualValues(t, 4, h.requests.Load(), "first turn + three Drain attempts")
	require.Contains(t, wire, `"exit_reason":"rate_limited"`)
	require.Contains(t, wire, `"retry_after_seconds":45`)
}

// rateLimitedReviewerHost returns result == nil plus the typed rate-limit
// error for the reviewer turn, exercising closePhase's result-nil carry-over.
type rateLimitedReviewerHost struct {
	LoopHost
	sessionID string
	rateErr   error
}

func (h *rateLimitedReviewerHost) executeRun(ctx context.Context, req RunRequest) (*RunResult, error) {
	if lc := req.LoopControls(); lc.ReviewerTurn {
		if lc.OnSessionResolved != nil {
			if err := lc.OnSessionResolved(h.sessionID); err != nil {
				return nil, err
			}
		}
		return nil, h.rateErr
	}
	return h.LoopHost.executeRun(ctx, req)
}

// TestClosePhaseRateLimitedReviewerNilResultCarryOver: the reviewer-pass
// result == nil branch (legacy reviewer mode) carries a 429 retry wait from
// the RateLimitExhaustedError onto the earlier envelope; the earlier good
// answer stays in final_text and Error names the provider and retry time.
func TestClosePhaseRateLimitedReviewerNilResultCarryOver(t *testing.T) {
	h := newLoopHarness(t, func(_ *loopHarness, _ http.ResponseWriter, _ []byte, _ bool, _ int) {
		t.Fatal("LoopHost owns the reviewer turn in this regression")
	})
	require.NoError(t, h.app.config.SetConfigFields(config.ScopeWorkspace, map[string]any{"options.reviewer_session_mode": "legacy"}))
	h.app.config.SetSelectedModelRuntime(config.SelectedModelTypeReviewer, config.SelectedModel{Provider: "openaicompat", Model: "probe"})
	rlErr := &retrycls.RateLimitExhaustedError{
		Err:        &fantasy.ProviderError{StatusCode: http.StatusTooManyRequests, Message: "Rate limit reached for requests"},
		Provider:   "openaicompat",
		RetryAfter: 45 * time.Second,
		RetryAt:    time.Now().Add(45 * time.Second),
	}
	host := &rateLimitedReviewerHost{LoopHost: h.app.loopHost(), sessionID: h.sessionID, rateErr: rlErr}
	var output bytes.Buffer
	l := &cliLoop{
		env: h.app.runEnv(), host: host, source: driverSource(t, h.app), ctx: t.Context(),
		sessionID: h.sessionID, output: &output, mode: RunModeJSON,
		overrides: RunOverrides{ModelRole: config.SelectedModelTypeSmart},
		final:     &RunResult{SessionID: h.sessionID, FinalText: "primary answer", ExitReason: "end_turn", ToolCalls: []ToolCallStat{}},
	}
	step := l.closePhase()
	require.Equal(t, evCloseEnded, step.ev)
	require.NotNil(t, step.final)
	require.Equal(t, "rate_limited", step.final.ExitReason)
	require.EqualValues(t, 45, step.final.RetryAfterSeconds)
	require.Equal(t, "primary answer", step.final.FinalText, "the earlier good answer stays in final_text")
	require.Contains(t, step.final.Error, "openaicompat")
	require.Contains(t, step.final.Error, "retry at")
}
