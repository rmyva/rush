// DUR-4 reaction-debt coverage (Ф4-4 review, P1 fix): a Drain call decides
// by VISIBLE debt (delivery='done'), never by the plain reaction-debt
// predicate (which includes 'pending' rows a broken pull can never clear),
// and settle-by-failure's classification/threshold behavior. Real SQLite
// throughout (batch store over the test env's conn).
package agent

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	stopctl "github.com/PHPCraftdream/rush/internal/kit/fs/stopcontrol"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

// failingCreateTxMessages wraps a real message.Service and makes CreateTx
// fail on demand -- CreateTx is the ONE call the driver's notice pull
// (agent_notice_pull.go) makes to insert a pulled row's history message, so
// failing it deterministically simulates a permanently broken pull without
// touching anything else a turn needs (Create/Update/List all still work).
type failingCreateTxMessages struct {
	message.Service
	fail atomic.Bool
}

func (f *failingCreateTxMessages) CreateTx(ctx context.Context, tx *sql.Tx, sessionID string, params message.CreateMessageParams) (message.Message, error) {
	if f.fail.Load() {
		return message.Message{}, errors.New("simulated permanent pull failure: CreateTx always fails")
	}
	return f.Service.CreateTx(ctx, tx, sessionID, params)
}

// wakeDebtFixture is the shared harness for this file's tests: a real
// coordinator + workLedger (real SQLite store) + a real *sessionAgent
// (probe HTTP model, OnSessionIdle wired exactly like production) driving
// one session registered as a driver (the routing shortcut every existing
// wakeSession test already uses -- drainCallFor's driver branch needs no
// cfg/model resolution).
type wakeDebtFixture struct {
	coord    *coordinator
	sa       *sessionAgent
	model    Model
	messages *failingCreateTxMessages
	sessID   string
	requests atomic.Int32
	srv      *httptest.Server
	// env is the test env backing sessions/messages and the batch facts'
	// database.
	env fakeEnv
}

// debtVisible reads back the VISIBLE (delivery='done') reaction debt
// predicate directly from the store -- what a Drain's turn-start decision
// itself uses (doc sec.6 review fix).
func (f *wakeDebtFixture) debtVisible(t *testing.T, ctx context.Context) bool {
	t.Helper()
	visible, err := session.NewBatchStore(f.env.conn).BatchReactionVisibleDebtExists(ctx, f.sessID)
	require.NoError(t, err)
	return visible
}

func TestWakeSessionLocalStopQueuesRecheckWithoutLaunching(t *testing.T) {
	t.Setenv("RUSH_GLOBAL_DIR", t.TempDir())
	t.Setenv("RUSH_GLOBAL_DATA", t.TempDir())
	t.Setenv("RUSH_GLOBAL_CONFIG", t.TempDir())
	f := newWakeDebtFixtureNoIdleHook(t, "local-stop-wake")
	f.claimAndFinish(t, context.Background(), "pending-wake")
	stop := stopctl.Stop{End: time.Now().Add(time.Hour).UTC(), CreatedAt: time.Now().UTC(), Reason: "local maintenance", Scope: "local"}
	require.NoError(t, stopctl.Write(f.env.workingDir, stop))
	f.sa.dataDir = f.env.workingDir
	require.NoError(t, f.coord.wakeSession(context.Background(), f.sessID, true))
	require.Zero(t, f.requests.Load(), "local stop must hold this owner's wake")
	f.coord.recheckMu.Lock()
	_, queued := f.coord.recheckSet[f.sessID]
	f.coord.recheckMu.Unlock()
	require.True(t, queued, "wake must use the existing recheck retry")
	row := readFixtureJobDebt(t, f.env.conn, f.sessID, "pending-wake")
	require.Equal(t, "pending", row.Delivery, "stop admission must leave durable wake notice pending")

	// Recheck is the retry mechanism: once the local record is lifted, one
	// pass must launch the deferred wake, and a subsequent pass must not
	// duplicate it.
	require.NoError(t, stopctl.Remove(f.env.workingDir))
	f.coord.RecheckPass(context.Background())
	require.Eventually(t, func() bool { return f.requests.Load() == 1 }, 3*time.Second, 10*time.Millisecond,
		"lifting stop should admit exactly one deferred provider turn")
	f.coord.RecheckPass(context.Background())
	time.Sleep(50 * time.Millisecond)
	require.EqualValues(t, 1, f.requests.Load(), "recheck passes must not replay an admitted wake")
	require.Eventually(t, func() bool {
		row := readFixtureJobDebt(t, f.env.conn, f.sessID, "pending-wake")
		return row.Delivery == "done"
	}, 3*time.Second, 10*time.Millisecond, "admitted Drain should consume the pending notice once")
}

func TestWakeSessionGlobalStopQueuesRecheckWithoutLaunching(t *testing.T) {
	globalRoot := t.TempDir()
	t.Setenv("RUSH_GLOBAL_DIR", globalRoot)
	t.Setenv("RUSH_GLOBAL_DATA", globalRoot+"/data")
	t.Setenv("RUSH_GLOBAL_CONFIG", globalRoot+"/config")
	f := newWakeDebtFixtureNoIdleHook(t, "global-stop-wake")
	f.claimAndFinish(t, context.Background(), "pending-global-wake")
	stop := stopctl.Stop{End: time.Now().Add(time.Hour).UTC(), CreatedAt: time.Now().UTC(), Reason: "global maintenance", Scope: "global"}
	globalData := globalRoot + "/data"
	require.NoError(t, stopctl.Write(globalData, stop))
	f.sa.dataDir = f.env.workingDir
	require.NoError(t, f.coord.wakeSession(context.Background(), f.sessID, true))
	require.Zero(t, f.requests.Load(), "global stop must hold this owner's wake")
	f.coord.recheckMu.Lock()
	_, queued := f.coord.recheckSet[f.sessID]
	f.coord.recheckMu.Unlock()
	require.True(t, queued)
	row := readFixtureJobDebt(t, f.env.conn, f.sessID, "pending-global-wake")
	require.Equal(t, "pending", row.Delivery)

	require.NoError(t, stopctl.Remove(globalData))
	f.coord.RecheckPass(context.Background())
	require.Eventually(t, func() bool { return f.requests.Load() == 1 }, 3*time.Second, 10*time.Millisecond,
		"lifting global stop should admit exactly one deferred provider turn")
	require.Eventually(t, func() bool {
		row := readFixtureJobDebt(t, f.env.conn, f.sessID, "pending-global-wake")
		return row.Delivery == "done"
	}, 3*time.Second, 10*time.Millisecond, "admitted Drain should consume the pending notice once")
}

func newWakeDebtFixture(t *testing.T, title string) *wakeDebtFixture {
	t.Helper()
	return newWakeDebtFixtureOpts(t, title, nil, true)
}

// newWakeDebtFixtureWithHandler is newWakeDebtFixture plus an optional
// onRequestBody hook invoked with each request's raw body, for tests that
// need to inspect what the provider actually received (not just how many
// times it was called).
func newWakeDebtFixtureWithHandler(t *testing.T, title string, onRequestBody func([]byte)) *wakeDebtFixture {
	t.Helper()
	return newWakeDebtFixtureOpts(t, title, onRequestBody, true)
}

// newWakeDebtFixtureNoIdleHook is newWakeDebtFixture without OnSessionIdle
// wired. A handful of tests fire two or more EXPLICIT, sequential
// wakeSession calls on the SAME session and need each to complete
// deterministically; with OnSessionIdle wired, the first call's own release
// spawns a background afterRelease goroutine (production's own
// automatic convergence path) that races the test's own next explicit call
// for the mailbox -- if that goroutine wins, the test's call can be queued
// and then orphaned by agent_ownership.go's abandonOwnershipWithHandoff
// (which drops an orphaned DRAIN call outright, by design: doc sec.3.4,
// "dropping an orphaned Drain here is always safe" since a later wake
// re-derives it) -- observed as the test's own explicit call silently doing
// nothing, ~25% of runs. Tests that want ONLY their own explicit calls to
// drive the outcome (not the automatic release-recheck too) use this
// variant; tests that specifically exercise the release-recheck path keep
// using the hook (newWakeDebtFixture/WithHandler).
func newWakeDebtFixtureNoIdleHook(t *testing.T, title string) *wakeDebtFixture {
	t.Helper()
	return newWakeDebtFixtureOpts(t, title, nil, false)
}

func newWakeDebtFixtureOpts(t *testing.T, title string, onRequestBody func([]byte), wireOnSessionIdle bool) *wakeDebtFixture {
	t.Helper()
	f := &wakeDebtFixture{}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.requests.Add(1)
		if onRequestBody != nil {
			body, _ := io.ReadAll(r.Body)
			onRequestBody(body)
		}
		textFinishResponse(w, "reacted")
	}))
	t.Cleanup(f.srv.Close)
	model := newProbeModel(t, f.srv)
	f.model = model

	env := testEnv(t)
	sess, err := env.sessions.Create(context.Background(), title)
	require.NoError(t, err)
	f.sessID = sess.ID

	f.coord = newBatchRuntimeCoordinator()
	f.env = env
	f.coord.sessions, f.coord.messages, f.coord.permissions = env.sessions, env.messages, env.permissions
	// Standalone fixture: an explicit node-facts binding is required under
	// the flag (batch_fixture_port_test.go's contract).
	bindBatchNodeFacts(t, f.coord, env.conn, env.workingDir)

	f.messages = &failingCreateTxMessages{Service: env.messages}
	opts := SessionAgentOptions{
		SmartModel: model, FastModel: model, SystemPrompt: "you are a probe",
		Sessions: env.sessions, Messages: f.messages,
		Tools: []fantasy.AgentTool{}, DisableAutoSummarize: true, Coord: coordinatorPortFrom(f.coord),
	}
	if wireOnSessionIdle {
		opts.OnSessionIdle = f.coord.onSessionIdleHook
	}
	sa := NewSessionAgent(opts)
	f.sa = sa.(*sessionAgent)
	f.coord.subAgentDrivers.Register(f.sessID, toolwrap.Driver{Agent: f.sa, Call: SessionAgentCall{SessionID: f.sessID}})
	t.Cleanup(func() { f.joinCallbacks(t) })
	return f
}

// joinCallbacks waits for the detached release and recheck goroutines: one
// still inside a query keeps the database file open past db.Release, and
// Windows then fails t.TempDir's removal.
func (f *wakeDebtFixture) joinCallbacks(t *testing.T) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.sa.runWg.Wait()
		f.coord.waitRecheckWakes()
		f.coord.releaseWG.Wait()
		f.coord.waitRecheckWakes()
	}()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		f.env.cleanupSafe.Store(false)
		t.Error("fixture callbacks did not stop")
	}
}

// claimAndFinish seeds toolCallID's terminal wake-armed debt for f.sessID in
// batch_nodes (delivery='pending' until something pulls it).
func (f *wakeDebtFixture) claimAndFinish(t *testing.T, ctx context.Context, toolCallID string) {
	t.Helper()
	_ = ctx
	// The terminal wake-armed debt lives in batch_nodes only.
	seedBatchJobDebt(t, f.env.conn, f.sessID, toolCallID, false)
}

// finishAndPullVisible is claimAndFinish plus the notice pull that makes the
// debt VISIBLE (delivery='done'), through the selected authority.
func (f *wakeDebtFixture) finishAndPullVisible(t *testing.T, ctx context.Context, toolCallID string) {
	t.Helper()
	_ = ctx
	seedBatchJobDebt(t, f.env.conn, f.sessID, toolCallID, true)
}

// breakNoticePulls makes every subsequent notice-pull history insert fail
// through the selected authority (the batch trigger guards the same
// messages table; the legacy path fails CreateTx through the wrapper).
func (f *wakeDebtFixture) breakNoticePulls(t *testing.T) {
	t.Helper()
	failFixturePull(t, f.env.conn)
}

// TestDrainTurn_PermanentPullFailure_NoProviderCallEver is the P1 fix's core
// proof (doc sec.6): a pull that NEVER succeeds leaves its row stuck at
// delivery='pending' forever. Because the Drain turn-start decision now
// asks VisibleReactionDebtExists (delivery='done' only), it takes the
// no-turn branch every single time -- the provider is NEVER called, no
// matter how many times the session is re-woken (a fresh wakeSession call,
// a duplicate onSessionIdleHook release, or a RecheckPass tick).
//
// REVERT CHECK: changed decideDrainTurn (agent_drain_decision.go) back to
// call reactionDebtExists (the plain, pending-inclusive predicate) instead
// of the visible-debt snapshot -- this test's `require.Zero(t, requests)`
// FAILED (the probe server received requests: the permanently-pending row
// still counted as debt, forcing an empty-prompt provider turn on every
// wake). Restored the visible-debt snapshot; re-ran, passed.
func TestDrainTurn_PermanentPullFailure_NoProviderCallEver(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newWakeDebtFixture(t, "permanent-pull-failure")
	f.claimAndFinish(t, ctx, "call-1") // seed the terminal wake-armed debt (ON: its announce message insert must precede the pull-blocking trigger)
	f.breakNoticePulls(t)              // every pull's history insert fails from here on

	// Trigger 1: an ordinary wake (a fresh hint) -- the Drain runs, its own
	// pull fails, decideDrainTurn sees no VISIBLE debt, no provider call.
	err := f.coord.wakeSession(ctx, f.sessID, true)
	require.NoError(t, err)
	require.Zero(t, f.requests.Load(), "a permanently failing pull must never reach the provider")

	row := readFixtureJobDebt(t, f.env.conn, f.sessID, "call-1")
	require.Equal(t, "pending", row.Delivery, "the row must still be stuck at pending -- the pull never succeeded")
	require.EqualValues(t, 0, row.Reacted)

	// Trigger 2: a duplicate/spurious release notification (e.g. a
	// supervision or delegation hook firing with nothing new to report) --
	// onSessionIdleHook's own separate-goroutine debt recheck fires
	// (nothing was consumed by rule (a) here, since THIS call is not the
	// original no-turn Drain's own release), reads the DB, finds no visible
	// debt, and does nothing.
	f.coord.onSessionIdleHook(f.sessID)
	require.Never(t, func() bool { return f.requests.Load() > 0 }, 300*time.Millisecond, 10*time.Millisecond,
		"the async recheck must correctly find no VISIBLE debt and do nothing")

	// Trigger 3: the 60s host-level pass, primed via the recheck set
	// exactly like a session-lock-busy refusal would prime it.
	f.coord.addToRecheckSet(f.sessID)
	f.coord.RecheckPass(ctx)
	f.coord.waitRecheckWakes() // the pass's wakes are detached
	require.Zero(t, f.requests.Load(), "the 60s pass must not force a provider call over permanently-pending debt either")

	row = readFixtureJobDebt(t, f.env.conn, f.sessID, "call-1")
	require.Equal(t, "pending", row.Delivery)
}

// TestWakeSession_ExternalDriver_HintOnlyNeverBuildsDrainCall pins doc
// sec.3.4: a session claimed by an external driver (the CLI root of a live
// `rush run` process) gets a hint only -- wakeSession must never submit it a
// Drain turn, no matter how much debt exists. internal/app's
// TestRunNonInteractiveWaitsForAsyncCommandAndReturnsOneFinalJSON already
// pins this at the black-box level (its exact request COUNT would be wrong
// if wakeSession also raced its own Drain turn in); this is the direct,
// narrow proof at the mechanism itself.
//
// REVERT CHECK: changed wakeSession's `if c.asyncJobs.isExternalDriver(job.owner)
// { return nil }` branch to `if false { ... }` -- this test's
// `require.Zero(t, f.requests.Load())` FAILED (a Drain turn ran, the probe
// server got a request). Restored the branch; re-ran, passed.
//
// C4 fix update: f.coord is a bare, non-persistent fixture (persistentMode
// defaults false, matching `rush run`), so ReleaseExternalDriver is now
// correctly a no-op for it (coordinator_reaction_source.go's own C4 fix --
// see its doc: a non-persistent coordinator keeps its root hint-only for the
// entire life of the process). The "release restores ordinary routing" half
// this test used to assert here is still real for a PERSISTENT (web)
// coordinator -- proven with TestReleaseExternalDriver_PersistentCoordinator_StillReleases
// instead of on this same fixture.
func TestWakeSession_ExternalDriver_HintOnlyNeverBuildsDrainCall(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newWakeDebtFixture(t, "external-driver-hint-only")
	f.finishAndPullVisible(t, ctx, "call-1")

	require.NoError(t, f.coord.ClaimExternalDriver(ctx, f.sessID))
	before := f.coord.driverHints.HintSeqOf(f.sessID)

	err := f.coord.wakeSession(ctx, f.sessID, true)
	require.NoError(t, err)
	require.Zero(t, f.requests.Load(), "an external-driver session must never get a Drain turn, only a hint")
	require.NotEqual(t, before, f.coord.driverHints.HintSeqOf(f.sessID), "the hint must still be delivered so the loop can react")

	f.coord.ReleaseExternalDriver(ctx, f.sessID)
	err = f.coord.wakeSession(ctx, f.sessID, true)
	require.NoError(t, err)
	require.Zero(t, f.requests.Load(),
		"a non-persistent coordinator must NEVER release its external-driver marker (C4 fix) -- routing must stay hint-only")
}

// TestSessionDrainPolicy_StopSuspendsUntilHumanMessage pins doc sec.3.4's
// web session-policy row: after a Stop, automatic turns are suspended until
// the next human message (ResetAutoResumeCounter) -- not merely capped, but
// actively suspended even from a fresh debt event. The "wakes as today"
// half of this row (before any Stop) is already pinned by
// TestWebAsyncJob_EndToEnd_OneNoticeOneTurn (internal/agent).
//
// REVERT CHECK (re-verified live, W-DRAIN B1): changed suspendAutoResume to
// a no-op (`func (c *coordinator) suspendAutoResume(sessionID string) {}`)
// -- this test's post-Stop `require.Zero(t, f.requests.Load())` FAILED (a
// turn ran despite Stop), while the SIBLING test
// TestStop_OneSecondAfterNaturalFinish_NoNewTurn (coordinator_stop_tree_
// test.go) stayed GREEN under the same change -- this test claimAndFinishes
// AFTER Cancel, so the wake-zero pass has nothing to zero and cannot be what
// is blocking the turn; only the suspended counter can be. Restored the
// real body; re-ran, both passed. Two independent mechanisms, two
// independent tests.
func TestSessionDrainPolicy_StopSuspendsUntilHumanMessage(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newWakeDebtFixture(t, "stop-suspends-web")
	f.coord.Cancel(f.sessID) // Stop, with no prior work -- just arms the suspension
	// Stop re-checks the tree and releases this idle session's driver record
	// (R7B-2); a real root has none, so the fixture puts its agent back.
	f.coord.subAgentDrivers.Register(f.sessID, toolwrap.Driver{Agent: f.sa, Call: SessionAgentCall{SessionID: f.sessID}})

	f.finishAndPullVisible(t, ctx, "call-1")

	err := f.coord.wakeSession(ctx, f.sessID, true)
	require.NoError(t, err)
	require.Zero(t, f.requests.Load(), "automatic turns must stay suspended after Stop until a human message")

	f.coord.ResetAutoResumeCounter(f.sessID) // the human-message reset path
	err = f.coord.wakeSession(ctx, f.sessID, true)
	require.NoError(t, err)
	require.NotZero(t, f.requests.Load(), "a human message must re-arm automatic turns")
}
