// The `rush run` loop follows the coordinator's launch decision (docs/reviews/
// 2026-09-30-async-phase4-round2-attempts-design.md sec.5, B1-B11): a real App,
// a real coordinator and SQLite store, an httptest provider. Debt is seeded as
// a plain session notice from the first turn's handler (after that turn's own
// pull, so it stays owed) or between turns through cliLoopTurnDoneSeam; faults
// are SQLite triggers; pacing is shrunk through agent.SetDrainPacingForTest.
package app

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/usage"
	"github.com/PHPCraftdream/rush/internal/app/apprun"
	"github.com/PHPCraftdream/rush/internal/config"
	stopctl "github.com/PHPCraftdream/rush/internal/kit/fs/stopcontrol"
	"github.com/PHPCraftdream/rush/internal/kit/fs/writescope"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

const loopNoticeMarker = "LOOP-OWED-NOTICE"

// loopHarness wraps one App whose provider counts first-turn and Drain
// requests (a Drain request is one whose newest user message is the seeded
// notice) and lets each test script the replies.
type loopHarness struct {
	t          *testing.T
	app        *App
	sessionID  string
	dataDir    string
	requestCtx context.Context

	requests atomic.Int32
	drains   atomic.Int32
	mu       sync.Mutex
	drainAt  []time.Time
}

type loopReply func(h *loopHarness, w http.ResponseWriter, body []byte, drain bool, n int)

func newLoopHarness(t *testing.T, reply loopReply) *loopHarness {
	t.Helper()
	h := &loopHarness{t: t}
	h.app, h.sessionID, h.dataDir = newLockBusyCLITestApp(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		h.requestCtx = r.Context()
		drain := strings.Contains(string(body), loopNoticeMarker)
		n := int(h.requests.Add(1))
		if drain {
			h.drains.Add(1)
			h.mu.Lock()
			h.drainAt = append(h.drainAt, time.Now())
			h.mu.Unlock()
		}
		reply(h, w, body, drain, n)
	})
	return h
}

func (h *loopHarness) seedDebt() {
	h.t.Helper()
	require.NoError(h.t, h.app.BatchNoticeStore().InsertSessionNotice(context.Background(), h.sessionID,
		"manual_test_notice", loopNoticeMarker+" something happened", true, ""))
}

func (h *loopHarness) debtOpen() bool {
	h.t.Helper()
	debts, err := h.app.batchCutoverDebtOwners(context.Background(), []string{h.sessionID})
	require.NoError(h.t, err)
	return debts[h.sessionID]
}

func (h *loopHarness) markers() int {
	h.t.Helper()
	notices, err := h.app.BatchNoticeStore().ListSessionNotices(context.Background(), h.sessionID)
	require.NoError(h.t, err)
	n := 0
	for _, no := range notices {
		if no.Kind == session.NoticeKindWakeFailed {
			n++
		}
	}
	return n
}

// afterFirstTurn installs the between-turns hook: fn runs once, right after
// the first turn's ExecuteRun returned and before the loop decides.
func (h *loopHarness) afterFirstTurn(fn func()) {
	var once sync.Once
	cliLoopTurnDoneSeam = func() { once.Do(fn) }
	h.t.Cleanup(func() { cliLoopTurnDoneSeam = nil })
}

func (h *loopHarness) run(ctx context.Context, o RunOverrides) (*RunResult, string, error) {
	var out syncBuffer
	o.Origin = message.OriginCLI
	res, err := h.app.RunNonInteractiveWithResult(ctx, &out, "do it", o, true, RunModeJSON, h.sessionID, false)
	return res, out.String(), err
}

func loopCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// loopText answers with one text step and the given usage.
func loopText(w http.ResponseWriter, id, text string, prompt, completion int) {
	admissionWriteSSE(w, []string{
		admissionSSEText(id, text),
		`{"id":"` + id + `","object":"chat.completion.chunk","created":1,"model":"probe","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":` +
			strconv.Itoa(prompt) + `,"completion_tokens":` + strconv.Itoa(completion) + `,"total_tokens":` + strconv.Itoa(prompt+completion) + `}}`,
	})
}

func TestRunNonInteractive_StopAtStepBoundaryPreservesWakeDebt(t *testing.T) {
	for _, scope := range []string{"local", "global"} {
		t.Run(scope, func(t *testing.T) {
			globalRoot := t.TempDir()
			t.Setenv("RUSH_GLOBAL_DIR", globalRoot)
			t.Setenv("RUSH_GLOBAL_DATA", filepath.Join(globalRoot, "data"))
			t.Setenv("RUSH_GLOBAL_CONFIG", filepath.Join(globalRoot, "config"))
			defer agent.SetDrainPacingForTest(time.Millisecond, time.Millisecond, time.Millisecond)()

			h := newLoopHarness(t, func(_ *loopHarness, w http.ResponseWriter, _ []byte, _ bool, _ int) {
				loopText(w, "a", "first answer", 11, 3)
			})
			oldRetryLimit := cliLockBusyRetryOverallLimit
			cliLockBusyRetryOverallLimit = 250 * time.Millisecond
			t.Cleanup(func() { cliLockBusyRetryOverallLimit = oldRetryLimit })
			stop := stopctl.Stop{
				End:       time.Now().UTC().Add(time.Hour),
				Reason:    "maintenance window",
				CreatedAt: time.Now().UTC(),
				Scope:     scope,
			}
			stopDataDir := h.dataDir
			if scope == "global" {
				stopDataDir = filepath.Join(globalRoot, "data")
			}
			h.afterFirstTurn(func() {
				h.seedDebt()
				require.NoError(t, stopctl.Write(stopDataDir, stop))
			})

			res, _, err := h.run(loopCtx(t), RunOverrides{})

			var stopped *stopctl.ErrStopped
			require.ErrorAs(t, err, &stopped)
			require.EqualValues(t, 1, h.requests.Load(), "the stop boundary rejects the reaction request before provider dispatch")
			require.NotNil(t, res)
			require.Equal(t, "stopped", res.ExitReason)
			require.Equal(t, stopctl.Format(stop), stopped.Error())
			require.True(t, h.debtOpen(), "a stopped step must leave its durable wake debt owed")
			msgs, listErr := h.app.Messages.List(context.Background(), h.sessionID)
			require.NoError(t, listErr)
			require.NotEmpty(t, msgs, "the successful first turn remains durable")
			require.Equal(t, "first answer", res.FinalText)
		})
	}
}

func TestRunNonInteractive_StopDuringProviderStreamPreservesPartialText(t *testing.T) {
	globalRoot := t.TempDir()
	t.Setenv("RUSH_GLOBAL_DIR", globalRoot)
	t.Setenv("RUSH_GLOBAL_DATA", filepath.Join(globalRoot, "data"))
	t.Setenv("RUSH_GLOBAL_CONFIG", filepath.Join(globalRoot, "config"))
	streamStarted := make(chan struct{})
	h := newLoopHarness(t, func(h *loopHarness, w http.ResponseWriter, _ []byte, _ bool, _ int) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, err := w.Write([]byte("data: " + admissionSSEText("partial", "partial answer") + "\n\n"))
		require.NoError(t, err)
		w.(http.Flusher).Flush()
		close(streamStarted)
		<-h.requestCtx.Done()
	})

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	runDone := make(chan struct {
		result *RunResult
		err    error
	}, 1)
	go func() {
		result, _, err := h.run(ctx, RunOverrides{})
		runDone <- struct {
			result *RunResult
			err    error
		}{result: result, err: err}
	}()
	select {
	case <-streamStarted:
	case <-ctx.Done():
		t.Fatal("provider stream did not start before deadline")
	}
	stop := stopctl.Stop{End: time.Now().UTC().Add(time.Hour), Reason: "stream maintenance", CreatedAt: time.Now().UTC(), Scope: "local"}
	require.NoError(t, stopctl.Write(h.dataDir, stop))

	select {
	case got := <-runDone:
		var stopped *stopctl.ErrStopped
		require.ErrorAs(t, got.err, &stopped)
		require.NotNil(t, got.result)
		require.Equal(t, "stopped", got.result.ExitReason)
		require.EqualValues(t, 1, h.requests.Load())
		msgs, err := h.app.Messages.List(context.Background(), h.sessionID)
		require.NoError(t, err)
		var partial string
		for _, msg := range msgs {
			partial += msg.Content().Text
		}
		require.Contains(t, partial, "partial answer")
	case <-ctx.Done():
		t.Fatal("run did not stop before deadline")
	}
}

// B1: --max-tokens: the Drain's step crosses the cap and is aborted, but the
// step is a recorded reaction, so the loop ends -- with an error -- instead of
// paying for the same reaction again and again.
//
// Revert-check: restoring the old onStepFinish order (caps before the
// reaction write) leaves the notice unreacted and this test goes red.
func TestRunNonInteractive_TokenCapDrainEndsLoop(t *testing.T) {
	h := newLoopHarness(t, func(h *loopHarness, w http.ResponseWriter, _ []byte, drain bool, _ int) {
		if drain {
			loopText(w, "d", "reacting", 30, 10) // 40 tokens > the cap of 20
			return
		}
		loopText(w, "a", "first answer", 11, 3)
	})
	h.afterFirstTurn(h.seedDebt)

	res, _, err := h.run(loopCtx(t), RunOverrides{MaxTokens: 20})

	require.Error(t, err, "a cap abort is an error exit")
	require.NotNil(t, res)
	require.EqualValues(t, 2, h.requests.Load(), "the first turn and exactly one Drain")
	require.False(t, h.debtOpen(), "the step that crossed the cap is a recorded reaction")
	require.NotEqual(t, "stop", res.ExitReason)
	require.Equal(t, "first answer", res.FinalText, "a failed Drain never replaces the last completed answer")
}

// B2: a question the agent asks in its reaction turn is the reaction: the loop
// ends with awaiting_answer after exactly one Drain (it does not re-prompt the
// model with its own unanswered question).
//
// Revert-check: writing the awaiting finish without recording the reaction
// leaves the notice owed, so the loop relaunches until K=3 (a fourth request)
// and this test goes red.
func TestRunNonInteractive_DrainAsksQuestion_AwaitingAnswer(t *testing.T) {
	defer agent.SetDrainPacingForTest(50*time.Millisecond, 0, 0)()
	h := newLoopHarness(t, func(h *loopHarness, w http.ResponseWriter, _ []byte, drain bool, _ int) {
		if drain {
			admissionWriteSSE(w, []string{
				admissionSSEToolCall("q", "call_q", "ask_question", `{"question":"which environment?"}`),
				admissionSSEStop("q", "tool_calls"),
			})
			return
		}
		loopText(w, "a", "first answer", 11, 3)
	})
	h.afterFirstTurn(h.seedDebt)

	res, _, err := h.run(loopCtx(t), RunOverrides{})

	var awaiting *agent.AwaitingAnswerError
	require.ErrorAs(t, err, &awaiting)
	require.NotNil(t, res)
	require.Equal(t, "awaiting_answer", res.ExitReason)
	require.EqualValues(t, 2, h.requests.Load(), "the first turn and exactly one Drain")
	require.False(t, h.debtOpen(), "the question is the reaction")
}

// B3: a Drain that keeps failing (a transient 403) is retried at the gate's
// pace -- never back to back -- and the debt is closed by failure with one
// marker on the third attempt; the run exits with an error.
//
// Revert-check: launching without the gate (drainPermitted returning the
// policy verdict only) retries back to back and the gap assertion goes red.
func TestRunNonInteractive_FailedDrainPacedThenSettled(t *testing.T) {
	const retry = 300 * time.Millisecond
	defer agent.SetDrainPacingForTest(retry, 0, 0)()
	h := newLoopHarness(t, func(h *loopHarness, w http.ResponseWriter, _ []byte, drain bool, _ int) {
		if drain {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error":{"message":"forbidden by the fronting balancer","type":"x"}}`))
			return
		}
		loopText(w, "a", "first answer", 11, 3)
	})
	h.afterFirstTurn(h.seedDebt)

	res, _, err := h.run(loopCtx(t), RunOverrides{})

	require.Error(t, err)
	require.NotNil(t, res)
	require.EqualValues(t, 3, h.drains.Load(), "three counted attempts, then the debt is closed")
	h.mu.Lock()
	times := append([]time.Time(nil), h.drainAt...)
	h.mu.Unlock()
	for i := 1; i < len(times); i++ {
		require.GreaterOrEqual(t, times[i].Sub(times[i-1]), retry*8/10, "attempts %d and %d are paced", i, i+1)
	}
	require.False(t, h.debtOpen())
	require.Equal(t, 1, h.markers(), "exactly one wake_failed marker")
	require.Equal(t, "first answer", res.FinalText)
	require.NotEqual(t, "stop", res.ExitReason)
}

// B4: a pull that never succeeds: the loop makes a bounded number of free
// no-turn attempts, then exits with an error and one stderr line; the Drain
// iterations write nothing to the session (budget columns stay as they were).
//
// Revert-check: without the dormant streak the loop keeps launching until the
// run's deadline and this test goes red.
func TestRunNonInteractive_PermanentPullFailure_ExitsStuck(t *testing.T) {
	defer agent.SetDrainPacingForTest(100*time.Millisecond, 0, 0)()
	h := newLoopHarness(t, func(h *loopHarness, w http.ResponseWriter, _ []byte, _ bool, _ int) {
		loopText(w, "a", "first answer", 11, 3)
	})
	_, err := h.app.DB().ExecContext(context.Background(), `CREATE TRIGGER fx_block_pull BEFORE UPDATE OF delivery ON session_notices
		WHEN NEW.delivery = 'done' BEGIN SELECT RAISE(ABORT, 'fx: pull blocked'); END`)
	require.NoError(t, err)
	h.afterFirstTurn(func() {
		h.seedDebt()
		require.NoError(t, h.app.Sessions.SetBudget(context.Background(), h.sessionID, 123, 456, 789))
	})

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	res, _, runErr := h.run(ctx, RunOverrides{})

	require.Error(t, runErr)
	require.NoError(t, ctx.Err(), "the loop must give up on its own, long before the deadline")
	require.NotNil(t, res)
	require.Equal(t, "error", res.ExitReason)
	require.EqualValues(t, 1, h.requests.Load(), "no provider turn for a debt that can never be pulled")
	var maxCost, maxTokens int64
	require.NoError(t, h.app.DB().QueryRowContext(context.Background(),
		`SELECT budget_max_cost, budget_max_tokens FROM sessions WHERE id = ?`, h.sessionID).Scan(&maxCost, &maxTokens))
	require.EqualValues(t, 123, maxCost, "Drain iterations do not rewrite the session budget columns")
	require.EqualValues(t, 456, maxTokens)
}

// B6: a refusal before the turn (here: the provider entered its peak-hours
// window between turns) is never counted or settled: the debt stays, the loop
// retries at the refusal pace and gives up with that refusal after the budget.
//
// Revert-check: settling on a refusal (the old peak-hours path) marks the
// notice reacted_failed and writes a marker; leaving the refusal untyped and
// unpaced (drainRefused returning the bare error) turns the loop into a hot
// spin that only ends at the deadline. Either turns this test red.
func TestRunNonInteractive_PeakRefusalNeverSettles(t *testing.T) {
	defer agent.SetDrainPacingForTest(0, 100*time.Millisecond, 0)()
	orig := cliLockBusyRetryOverallLimit
	cliLockBusyRetryOverallLimit = time.Second
	t.Cleanup(func() { cliLockBusyRetryOverallLimit = orig })
	h := newLoopHarness(t, func(h *loopHarness, w http.ResponseWriter, _ []byte, drain bool, _ int) {
		if drain {
			t.Error("a refused Drain must never reach the provider")
		}
		loopText(w, "a", "first answer", 11, 3)
	})
	h.afterFirstTurn(func() {
		h.seedDebt()
		cfg, ok := h.app.config.Config().Providers.Get("openaicompat")
		require.True(t, ok)
		window := peakWindowCovering(time.Now())
		cfg.PeakHours = &config.ProviderPeakHours{Legacy: &window}
		h.app.config.Config().Providers.Set("openaicompat", cfg)
	})

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	res, _, err := h.run(ctx, RunOverrides{})

	require.NoError(t, ctx.Err(), "the loop gives up on its own after the refusal budget")
	var peak *usage.PeakHoursError
	require.ErrorAs(t, err, &peak, "the run ends with the refusal's own error")
	require.NotNil(t, res)
	require.EqualValues(t, 1, h.requests.Load(), "only the first turn reached the provider")
	require.True(t, h.debtOpen(), "a refusal never closes the debt")
	require.Zero(t, h.markers(), "a refusal never writes a wake_failed marker")
}

// B8: Ctrl-C during a Drain keeps the previous completed answer and sums the
// usage of every turn of the invocation, including the interrupted one.
//
// Revert-check: replacing final with the cancelled Drain's result (or not
// adding its usage) turns the answer or the token assertion red.
func TestRunNonInteractive_CtrlCDuringDrain_KeepsAnswerSumsUsage(t *testing.T) {
	inDrain := make(chan struct{})
	var once sync.Once
	h := newLoopHarness(t, func(h *loopHarness, w http.ResponseWriter, body []byte, drain bool, _ int) {
		_, _, lastTool := lastTurnParts(body)
		switch {
		case drain && lastTool != "":
			// Step 2 of the Drain: blocks until the run is interrupted.
			once.Do(func() { close(inDrain) })
			<-h.t.Context().Done()
		case drain:
			// Step 1: a cheap tool call (real usage recorded).
			admissionWriteSSE(w, []string{
				admissionSSEToolCall("t", "call_ls", "ls", `{"path":"."}`),
				`{"id":"t","object":"chat.completion.chunk","created":1,"model":"probe","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":30,"completion_tokens":10,"total_tokens":40}}`,
			})
		default:
			loopText(w, "a", "first answer", 11, 3)
		}
	})
	h.afterFirstTurn(h.seedDebt)

	ctx, cancel := context.WithCancel(loopCtx(t))
	go func() {
		<-inDrain
		cancel()
	}()
	res, _, err := h.run(ctx, RunOverrides{})

	require.Error(t, err)
	require.NotNil(t, res)
	require.Equal(t, "canceled", res.ExitReason)
	require.Equal(t, "first answer", res.FinalText, "the interrupted Drain never replaces the last completed answer")
	require.EqualValues(t, 40, res.Usage.DeltaTokens, "usage of the first turn (14) plus the interrupted Drain's step (+26)")
}

// B9: a session driven by this very loop that is also the finished target of a
// delegation (a durable delegation child: `child_session_id` on a parent's
// row, `parent_session_id` set) still reacts to its own notice: the loop's own
// session skips the delegation-child refusal (its turns always run on the root
// agent) and its Drain iterations continue the session they already claimed.
//
// Revert-check: applying the released-child refusal to the loop's own session
// again leaves the notice unreacted (one request); resolving Drain iterations
// through the operator's child-session refusal fails them at session setup.
func TestRunNonInteractive_FormerDelegationChildReacts(t *testing.T) {
	h := newLoopHarness(t, func(h *loopHarness, w http.ResponseWriter, _ []byte, drain bool, _ int) {
		if drain {
			loopText(w, "d", "the child reacts to its own notice", 11, 3)
			return
		}
		loopText(w, "a", "first answer", 11, 3)
	})
	ctx := loopCtx(t)
	parent, err := h.app.Sessions.Create(ctx, "former-parent")
	require.NoError(t, err)
	h.afterFirstTurn(func() {
		// Between the turns a parent's delegation names the loop's session as
		// its (finished) child: the sessions-table parent link plus a live,
		// announced batch delegation that is then completed WITHOUT a wake
		// notice (the child's own debt already drives the loop).
		_, err := h.app.DB().ExecContext(ctx, `UPDATE sessions SET parent_session_id = ? WHERE id = ?`, parent.ID, h.sessionID)
		require.NoError(t, err)
		f6ClaimDelegation(t, ctx, h.app, parent.ID, "deleg-1", h.sessionID)
		f6CompleteDelegation(t, ctx, h.app, parent.ID, "deleg-1", "done", false)
		h.seedDebt()
	})

	res, _, runErr := h.run(ctx, RunOverrides{})

	require.NoError(t, runErr)
	require.NotNil(t, res)
	require.EqualValues(t, 2, h.requests.Load(), "the first turn and the reaction")
	require.Equal(t, "the child reacts to its own notice", res.FinalText)
	require.False(t, h.debtOpen())
}

// ---- Write-scope enforcement end-to-end over RunNonInteractiveWithResult ----
//
// These run the real post-run scope guard (real git baseline snapshot, real
// scope compile, real revert against HEAD) with the changed-files harness:
// a real App, an httptest openaicompat provider, mutate hooks that write
// inside the handler goroutine before the guard runs.

func scopeAppRun(t *testing.T, h *changedFilesHarness, sessionID string, overrides RunOverrides) (*RunResult, string, error) {
	t.Helper()
	var out bytes.Buffer
	res, err := h.app.RunNonInteractiveWithResult(
		context.Background(), &out, "do it", overrides, true, RunModeJSON, sessionID, false,
	)
	return res, out.String(), err
}

func TestRunScopeViolationPostRunEnvelope(t *testing.T) {
	dir := changedFilesInitRepo(t)
	h := newChangedFilesTestApp(t, dir, false, func(d string) error {
		if err := os.WriteFile(filepath.Join(d, "outside.txt"), []byte("bad\n"), 0o644); err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(d, "allowed.txt"), []byte("ok\n"), 0o644)
	})
	sess := createModelOverrideSession(t, h.app, "scope-postrun")

	res, stdout, runErr := scopeAppRun(t, h, sess.ID, RunOverrides{
		Origin:     message.OriginCLI,
		ModelRole:  config.SelectedModelTypeFast,
		WriteScope: []string{"allowed.txt"},
	})

	require.Error(t, runErr)
	var ve *writescope.ViolationError
	require.ErrorAs(t, runErr, &ve)
	require.Equal(t, 1, ve.ExitCode(), "a scope violation exits non-zero")
	require.NotNil(t, res)
	require.Equal(t, "scope_violation", res.ExitReason)
	require.Equal(t, []writescope.Violation{{Path: "outside.txt", Status: "added"}}, res.ScopeViolations)
	_, statErr := os.Stat(filepath.Join(dir, "outside.txt"))
	require.NoError(t, statErr, "without ScopeRevert the violating file stays on disk")
	require.Contains(t, stdout, `"scope_violations"`)
	require.Contains(t, stdout, `"scope_violation"`)
}

func TestRunScopeRevertAndPreDirtyRefusal(t *testing.T) {
	t.Run("revert", func(t *testing.T) {
		dir := changedFilesInitRepo(t)
		h := newChangedFilesTestApp(t, dir, false, func(d string) error {
			if err := os.WriteFile(filepath.Join(d, "edit.txt"), []byte("two\n"), 0o644); err != nil {
				return err
			}
			return os.WriteFile(filepath.Join(d, "new.txt"), []byte("fresh\n"), 0o644)
		})
		sess := createModelOverrideSession(t, h.app, "scope-revert")

		res, _, runErr := scopeAppRun(t, h, sess.ID, RunOverrides{
			Origin:      message.OriginCLI,
			ModelRole:   config.SelectedModelTypeFast,
			WriteScope:  []string{"allowed.txt"},
			ScopeRevert: true,
		})

		require.Error(t, runErr)
		require.NotNil(t, res)
		require.Equal(t, "scope_violation", res.ExitReason)
		content, err := os.ReadFile(filepath.Join(dir, "edit.txt"))
		require.NoError(t, err)
		require.Equal(t, "one\n", string(content), "the tracked violation is restored from HEAD")
		_, statErr := os.Stat(filepath.Join(dir, "new.txt"))
		require.True(t, os.IsNotExist(statErr), "the untracked violation is removed")
		require.ElementsMatch(t, []string{"edit.txt", "new.txt"}, res.ScopeReverted)
		require.Empty(t, res.ScopeRevertRefused)
	})

	t.Run("pre-dirty refusal", func(t *testing.T) {
		dir := changedFilesInitRepo(t)
		// Pre-dirty BEFORE the run's baseline capture: edit.txt already has
		// an uncommitted (staged) change when the snapshot is taken, so the
		// revert later refuses it instead of restoring it from HEAD.
		require.NoError(t, os.WriteFile(filepath.Join(dir, "edit.txt"), []byte("dirty\n"), 0o644))
		changedFilesGitRun(t, dir, "add", "edit.txt")
		h := newChangedFilesTestApp(t, dir, false, func(d string) error {
			return os.WriteFile(filepath.Join(d, "edit.txt"), []byte("run\n"), 0o644)
		})
		sess := createModelOverrideSession(t, h.app, "scope-predirty")

		res, _, runErr := scopeAppRun(t, h, sess.ID, RunOverrides{
			Origin:      message.OriginCLI,
			ModelRole:   config.SelectedModelTypeFast,
			WriteScope:  []string{"allowed.txt"},
			ScopeRevert: true,
		})

		require.Error(t, runErr)
		require.NotNil(t, res)
		require.Equal(t, "scope_violation", res.ExitReason)
		require.Len(t, res.ScopeRevertRefused, 1)
		require.Equal(t, "edit.txt", res.ScopeRevertRefused[0].Path)
		require.Contains(t, res.ScopeRevertRefused[0].Reason, "uncommitted changes")
		content, err := os.ReadFile(filepath.Join(dir, "edit.txt"))
		require.NoError(t, err)
		require.Equal(t, "run\n", string(content), "a pre-dirty path is never reverted")
		require.Empty(t, res.ScopeReverted)
	})
}

func TestRunScopeVerifyChangesExcluded(t *testing.T) {
	verifyLockEnv(t)
	lock := uniqueVerifyLockName(t)

	t.Run("verify-round changes excluded", func(t *testing.T) {
		dir := changedFilesInitRepo(t)
		h := newChangedFilesTestApp(t, dir, false, nil)
		sess := createModelOverrideSession(t, h.app, "scope-verify")

		res, _, runErr := scopeAppRun(t, h, sess.ID, RunOverrides{
			Origin:     message.OriginCLI,
			ModelRole:  config.SelectedModelTypeFast,
			WriteScope: []string{"allowed/**"},
			Verify:     &apprun.VerifyConfig{Command: "printf lock > Cargo.lock", Rounds: 0, Lock: lock},
		})

		require.NoError(t, runErr)
		require.NotNil(t, res)
		require.NotEqual(t, "scope_violation", res.ExitReason)
		_, statErr := os.Stat(filepath.Join(dir, "Cargo.lock"))
		require.NoError(t, statErr, "the verify command ran")
		require.Empty(t, res.ScopeViolations, "verify-made changes are excluded from the scope check")
	})

	t.Run("deny beats verify exclusion", func(t *testing.T) {
		dir := changedFilesInitRepo(t)
		h := newChangedFilesTestApp(t, dir, false, nil)
		sess := createModelOverrideSession(t, h.app, "scope-verify-deny")

		res, _, runErr := scopeAppRun(t, h, sess.ID, RunOverrides{
			Origin:     message.OriginCLI,
			ModelRole:  config.SelectedModelTypeFast,
			WriteScope: []string{"allowed/**"},
			WriteDeny:  []string{"Cargo.lock"},
			Verify:     &apprun.VerifyConfig{Command: "printf lock > Cargo.lock", Rounds: 0, Lock: lock},
		})

		require.Error(t, runErr)
		require.NotNil(t, res)
		require.Equal(t, "scope_violation", res.ExitReason)
		require.Contains(t, res.ScopeViolations, writescope.Violation{Path: "Cargo.lock", Status: "added"})
	})
}

// TestRunScopeSubagentInheritsScope proves a delegated worker's
// out-of-scope write is refused: the child's allowed write succeeds, the
// out-of-scope write is refused with the scope message, and the child
// recovers to answer normally.
func TestRunScopeSubagentInheritsScope(t *testing.T) {
	var mu sync.Mutex
	rootTurns, childTurns := 0, 0
	var bodies []string
	// childDone is closed once the child's final "child done" response has
	// been written; the root's second response waits on it so the root turn
	// stays alive (scope held) until the child's writes have finished.
	var childOnce sync.Once
	childDone := make(chan struct{})

	application, sessionID := newAdmissionRaceApp(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		system, lastUser, lastTool := lastTurnParts(body)
		// Title-generation requests are tool-less one-shots for a fresh
		// session; they embed the delegation prompt, so they must never be
		// routed into the child branch (see app_run_subagent_root_wait_test).
		isTitle := strings.Contains(system, "generate a short title")
		isChild := !isTitle && strings.Contains(lastUser, "CHILD write files")

		mu.Lock()
		bodies = append(bodies, string(body))
		var chunks []string
		var childFinal bool
		if isTitle {
			chunks = []string{
				admissionSSEText("title", "title"),
				admissionSSEStop("title", "stop"),
			}
		} else if isChild {
			switch {
			case lastTool == "":
				// Child turn 1: its ALLOWED write.
				childTurns++
				chunks = []string{
					admissionSSEToolCall("child1", "call-w1", "write", `{"file_path":"allowed/ok.txt","content":"ok"}`),
					admissionSSEStop("child1", "tool_calls"),
				}
			case strings.Contains(lastTool, "ok"):
				// Child turn 2: the OUT-OF-SCOPE write.
				childTurns++
				chunks = []string{
					admissionSSEToolCall("child2", "call-w2", "write", `{"file_path":"outside.txt","content":"bad"}`),
					admissionSSEStop("child2", "tool_calls"),
				}
			default:
				// Child turn 3+: after the refusal the child recovers with text.
				childTurns++
				childFinal = true
				chunks = []string{
					admissionSSEText("child3", "child done"),
					admissionSSEStop("child3", "stop"),
				}
			}
		} else {
			if rootTurns == 0 {
				// Root request 1: delegate to the agent tool.
				rootTurns++
				chunks = []string{
					admissionSSEToolCall("root1", "call-agent", "agent", `{"prompt":"CHILD write files"}`),
					admissionSSEStop("root1", "tool_calls"),
				}
			}
		}
		mu.Unlock()

		if !isTitle && !isChild && rootTurns > 0 && chunks == nil {
			// Root request 2: hold the root's response until the child has
			// written its final answer (or a bounded timeout), so the root's
			// build scope stays alive through the child's write dispatch.
			select {
			case <-childDone:
			case <-time.After(30 * time.Second):
				admissionWriteSSE(w, []string{
					admissionSSEText("root2", "root timeout"),
					admissionSSEStop("root2", "stop"),
				})
				return
			}
			admissionWriteSSE(w, []string{
				admissionSSEText("root2", "root done"),
				admissionSSEStop("root2", "stop"),
			})
			return
		}

		admissionWriteSSE(w, chunks)
		if childFinal {
			childOnce.Do(func() { close(childDone) })
		}
	})

	cfg := application.config.Config()
	application.config.SetSelectedModelRuntime(config.SelectedModelTypeWorker, config.SelectedModel{
		Provider: "openaicompat",
		Model:    "probe",
	})
	task, ok := cfg.Agents[config.AgentTask]
	require.True(t, ok, "the delegated task agent must be configured")
	tools := task.AllowedTools
	if !slices.Contains(tools, "write") {
		tools = append(tools, "write")
	}
	application.config.UpdateAgentAllowedTools(config.AgentTask, tools)

	var out bytes.Buffer
	res, runErr := application.RunNonInteractiveWithResult(
		context.Background(), &out, "delegate write",
		RunOverrides{
			Origin:           message.OriginCLI,
			ModelRole:        config.SelectedModelTypeSmart,
			DisableSubAgents: false,
			WriteScope:       []string{"allowed/**"},
		},
		true, RunModeJSON, sessionID, false,
	)

	if runErr != nil {
		var ve *writescope.ViolationError
		require.NotErrorAs(t, runErr, &ve, "the model recovers after the refusal; the run must not end as a scope violation")
	}

	workingDir := application.config.WorkingDir()
	okContent, err := os.ReadFile(filepath.Join(workingDir, "allowed", "ok.txt"))
	require.NoError(t, err, "the worker's allowed write must succeed")
	require.Equal(t, "ok", string(okContent))

	mu.Lock()
	refusalSeen := false
	for _, b := range bodies {
		if strings.Contains(b, "path outside the allowed write scope: outside.txt; allowed: allowed/**") {
			refusalSeen = true
			break
		}
	}
	childTurnsSeen := childTurns
	mu.Unlock()

	_, statErr := os.Stat(filepath.Join(workingDir, "outside.txt"))
	require.True(t, os.IsNotExist(statErr), "the out-of-scope write must be refused")
	require.GreaterOrEqual(t, childTurnsSeen, 1, "the child must have been asked to write")
	require.True(t, refusalSeen, "at least one provider request must carry the child's scope refusal")
	_ = res
}
