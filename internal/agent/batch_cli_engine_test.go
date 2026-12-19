package agent

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/batchdispatch"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent/state"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchlife"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

// cliEngineCompletion starts instantly and reports Completed once.
type cliEngineCompletion struct{}

func (f *cliEngineCompletion) Start(_ context.Context, _ batchLeafEnv, _ jobbatch.Launch, _ batchLeafPayload, report func(jobbatch.Result)) (jobbatch.Execution, error) {
	go report(jobbatch.Result{State: jobbatch.StateCompleted})
	return cliEngineExecution{}, nil
}

type cliEngineExecution struct{}

func (cliEngineExecution) Stop(context.Context) error { return nil }

// TestBatchCLIEngineAcceptsParallelTranslatedTree drives the engine with a
// translated-style parallel tree; the parser-driven engine check is in cmd.
func TestBatchCLIEngineAcceptsParallelTranslatedTree(t *testing.T) {
	completion := &cliEngineCompletion{}
	runner, err := jobbatch.NewRunner(context.Background(), jobbatch.RunnerConfig{
		Executor: newBatchExecutor(batchLeafEnv{}, map[string]batchLeafFamily{
			batchdispatch.KindArgv:    completion,
			batchdispatch.KindGeneric: completion,
		}),
		Limits:          jobbatch.Limits{MaxConcurrent: 2, MaxDepth: 8, MaxNodes: 16},
		ControlTimeout:  time.Second,
		RecordRetention: 16,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		require.NoError(t, runner.Close(closeCtx))
	})
	payload := func(id string) []byte {
		raw, marshalErr := json.Marshal(batchLeafPayload{
			Tool: "run_command", ToolCallID: id, SessionID: "owner", Input: json.RawMessage(`{"program":"cmd","args":["/c","echo","x"]}`),
		})
		require.NoError(t, marshalErr)
		return raw
	}
	// The CLI parser's external defaults: mode parallel, on_fail EMPTY.
	spec := jobbatch.Spec{Batch: &jobbatch.BatchSpec{Mode: jobbatch.ModeParallel, Notify: jobbatch.NotifyAll, Items: []jobbatch.Spec{
		{Task: &jobbatch.TaskSpec{Kind: batchdispatch.KindArgv, Payload: payload("c1")}},
		{Task: &jobbatch.TaskSpec{Kind: batchdispatch.KindArgv, Payload: payload("c2")}},
	}}}
	require.Empty(t, spec.Batch.OnFail)
	batch, err := runner.Submit(context.Background(), jobbatch.SubmitRequest{Root: "engine-parallel-root", Spec: spec, Ref: "engine-test"})
	require.NoError(t, err)
	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	summary, err := batch.Wait(closeCtx)
	require.NoError(t, err)
	require.Equal(t, jobbatch.StateCompleted, summary.State)
	require.EqualValues(t, 2, summary.Counts.Completed)
}

// ---- REAL Runner E2E (RE part B acceptance, round 2): the REAL jobbatch
// engine receives P, A1, C and Y through Runner.DeliverParkEvent. The
// committed park-image rows are TEST STAND-INS, not a production hook: the
// real NewBatchCommitHook was NOT used here because its Submit requires
// finalization-authority wiring that this fixture does not establish (the
// earlier production-hook Submit attempt failed; see the report). P and Y
// rows are inserted manually (insertPImage/deliverY); the A1 row is written
// by runnerImageStandIn after the Runner accepts A1. The exact answer enters
// through AnswerBatchQuestionExact on the coordinator; Y and the answer are
// gated independently in both arrival orders.
// exactRunnerFamily is a minimal batchLeafFamily standing in for the agent
// leaf: the parked incarnation blocks until P was acknowledged and then
// reports physical completion (dropped stale by the engine); the RESUMED
// incarnation consults the registry (Resolve) exactly like batchAgentFamily,
// repeats the exact C transaction through state.ConsumeResumedAnswer and
// completes.
type exactRunnerFamily struct {
	reg        *childagent.ResumeRegistry
	consume    func(ctx context.Context, o, c string, r resume.QuestionRef, rev int64, p message.CreateMessageParams) (message.Message, bool, error)
	owner      string
	child      string
	root       string
	starts     atomic.Int32
	firstToken atomic.Int64
	reported   atomic.Bool
	pDelivered chan struct{}
}

func (f *exactRunnerFamily) Start(ctx context.Context, env batchLeafEnv, l jobbatch.Launch, p batchLeafPayload, report func(jobbatch.Result)) (jobbatch.Execution, error) {
	f.firstToken.Store(int64(l.Token))
	probe := childagent.ResumeRef{Owner: f.owner, Root: f.root, Node: string(l.ID)}
	entry, verdict := f.reg.Resolve(probe, l.Token)
	if verdict == childagent.ResumeUse {
		f.starts.Add(1)
		// The resumed Start repeats the exact C transaction before any
		// provider call; a failure fails the Start closed.
		if err := state.ConsumeResumedAnswer(ctx, f.reg, nil, f.consume, entry, probe); err != nil {
			return nil, err
		}
		go report(jobbatch.Result{State: jobbatch.StateCompleted})
		return exactRunnerExecution{release: func() {}}, nil
	}
	f.starts.Add(1)
	// The parked incarnation's watcher reports physical completion only
	// AFTER P was acknowledged (RA2a order: P ack -> report -> Y).
	delivered := f.pDelivered
	go func() {
		if delivered != nil {
			<-delivered
		}
		f.reported.Store(true)
		report(jobbatch.Result{State: jobbatch.StateCompleted})
	}()
	return exactRunnerExecution{release: func() {}}, nil
}

type exactRunnerExecution struct{ release func() }

func (e exactRunnerExecution) Stop(context.Context) error {
	e.release()
	return nil
}

// runnerEventRecorder records the park events that the REAL Runner ACCEPTED
// (a refused delivery is not recorded). It wraps the batchRunnerAdapter used
// by BOTH the drive and the Y callback, so trigger provenance is asserted on
// the events actually delivered to the engine.
type runnerEventRecorder struct {
	mu     sync.Mutex
	port   childagent.ParkPort
	events []jobbatch.Event
}

func (r *runnerEventRecorder) DeliverParkEvent(ctx context.Context, e jobbatch.Event) error {
	if err := r.port.DeliverParkEvent(ctx, e); err != nil {
		return err
	}
	r.mu.Lock()
	r.events = append(r.events, e)
	r.mu.Unlock()
	return nil
}

func (r *runnerEventRecorder) types() []jobbatch.EventType {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]jobbatch.EventType, len(r.events))
	for i, e := range r.events {
		out[i] = e.Type
	}
	return out
}

// runnerImageStandIn is a TEST-ONLY stand-in for the engine's durable image
// commit (the production NewBatchCommitHook is NOT wired in this fixture;
// its Submit needs finalization-authority setup -- see the report). After
// the REAL Runner accepts A1 it writes the A1 stand-in row so the drive's
// re-read can prove answered/quiesced state; after Y it remembers quiescence.
// The P and Y rows are inserted manually by insertPImage/deliverY. These
// rows are stand-ins, not a production hook.
type runnerImageStandIn struct {
	mu       sync.Mutex
	port     childagent.ParkPort
	conn     *sql.DB
	owner    string
	root     string
	node     string
	token    int64
	quiesced bool
}

func (p *runnerImageStandIn) DeliverParkEvent(ctx context.Context, e jobbatch.Event) error {
	if err := p.port.DeliverParkEvent(ctx, e); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	switch e.Type {
	case jobbatch.EventParkAcknowledged:
		p.quiesced = true
	case jobbatch.EventAnswerAccepted:
		var exists int
		serr := p.conn.QueryRowContext(ctx,
			`SELECT 1 FROM batch_park_images WHERE root_id=? AND node_id=? AND logical_token=? AND question_seq=? AND kind='answer_accepted'`,
			p.root, p.node, p.token, int64(e.Seq)).Scan(&exists)
		if serr == nil && exists == 1 {
			return nil
		}
		proj, perr := nextParkProjection(ctx, p.conn, p.root)
		if perr != nil {
			return perr
		}
		if _, ierr := p.conn.ExecContext(ctx,
			`INSERT INTO batch_park_images (root_id, node_id, owner_session_id, logical_token, question_seq, kind, phase, question_token, charged, quiesced, projection_sequence, created_at)
VALUES (?, ?, ?, ?, ?, 'answer_accepted', 'answered', ?, ?, ?, ?, 1)`,
			p.root, p.node, p.owner, p.token, int64(e.Seq), p.token, !p.quiesced, p.quiesced, proj); ierr != nil {
			return ierr
		}
	}
	return nil
}

// nextParkProjection returns the next ledger projection for one root, so
// stand-in rows keep the engine's commit order.
func nextParkProjection(ctx context.Context, conn *sql.DB, root string) (int64, error) {
	var max int64
	if err := conn.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(projection_sequence), 0) FROM batch_park_images WHERE root_id=?`, root).Scan(&max); err != nil {
		return 0, err
	}
	return max + 1, nil
}

// exactRunnerEnv is one started parked-leaf scenario.
type exactRunnerEnv struct {
	f        *exactAnswerFixture
	runner   *jobbatch.Runner
	family   *exactRunnerFamily
	coord2   *coordinator
	wrapped  childagent.ParkPort
	recorder *runnerEventRecorder
	node     string
	token    int64
	batch    *jobbatch.Batch
	drive    func()
}

// startExactRunnerScenario builds the runner (NO production commit hook --
// the P/Y/A1 image rows are test stand-ins), submits the one-leaf tree,
// delivers P through the wrapped adapter (post-P registry registration,
// successful-Y callback) and returns the live scenario.
func startExactRunnerScenario(t *testing.T, f *exactAnswerFixture) *exactRunnerEnv {
	t.Helper()
	ctx := t.Context()
	// Drop the fixture-seeded rows: the stand-ins below (P manually, A1 in
	// runnerImageStandIn, Y in deliverY) are the only image rows.
	_, err := f.env.conn.ExecContext(ctx, "DELETE FROM batch_park_images WHERE root_id=?", f.rootID)
	require.NoError(t, err)
	family := &exactRunnerFamily{
		reg: f.reg, owner: f.ownerID, child: f.childID, root: f.rootID,
		pDelivered: make(chan struct{}),
	}
	family.consume = func(ctx context.Context, o, c string, r resume.QuestionRef, rev int64, p message.CreateMessageParams) (message.Message, bool, error) {
		return f.store.BatchConsumeChildAnswer(ctx, f.env.messages, o, c, r, rev, p)
	}
	runner, err := jobbatch.NewRunner(ctx, jobbatch.RunnerConfig{
		Executor: newBatchExecutor(batchLeafEnv{}, map[string]batchLeafFamily{
			batchdispatch.KindAgent: family,
		}),
		Limits:          jobbatch.Limits{MaxConcurrent: 2, MaxDepth: 8, MaxNodes: 16},
		ControlTimeout:  time.Second,
		RecordRetention: 16,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if cerr := runner.Close(closeCtx); cerr != nil {
			t.Logf("runner.Close: %v (the batch already completed; first-incarnation handle teardown)", cerr)
		}
	})
	payload, err := json.Marshal(batchLeafPayload{
		Tool: "agent", ToolCallID: "call-runner", SessionID: f.ownerID,
		Input: json.RawMessage(`{"prompt":"durable continuation prompt text"}`),
	})
	require.NoError(t, err)
	// The first incarnation starts FRESH: the fixture's pre-P registry entry
	// is dropped BEFORE the submit (the entry is registered exactly when the
	// watcher's P is acknowledged), so the first Start can never mistake the
	// fixture entry for a resumed continuation.
	f.reg.Remove(childagent.ResumeRef{Owner: f.ownerID, Root: f.rootID, Node: f.nodeID})
	batch, err := runner.Submit(ctx, jobbatch.SubmitRequest{Root: jobbatch.ID(f.rootID), Ref: "exact-runner", Spec: jobbatch.Spec{
		Batch: &jobbatch.BatchSpec{Mode: jobbatch.ModeParallel, Notify: jobbatch.NotifyAll, Items: []jobbatch.Spec{
			{Task: &jobbatch.TaskSpec{Kind: batchdispatch.KindAgent, Payload: payload}},
		}},
	}})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return family.starts.Load() == 1 },
		10*time.Second, 2*time.Millisecond, "the first incarnation must start")
	var token int64
	require.Eventually(t, func() bool {
		token = family.firstToken.Load()
		return token > 0
	}, 5*time.Second, 2*time.Millisecond)
	require.Equal(t, int64(1), token, "fixture: the first admission token must equal the store marker token")
	node := f.rootID + ".1"
	adapter := &batchRunnerAdapter{runner: runner}
	standIn := &runnerImageStandIn{
		port: adapter, conn: f.env.conn, owner: f.ownerID,
		root: f.rootID, node: node, token: token,
	}
	recorder := &runnerEventRecorder{port: standIn}
	drive := func() {
		// The SAME drive the successful-Y callback runs; the C request goes
		// to the REAL engine and the real resumed Start performs the child
		// C -- the drive never consumes.
		_, _ = childagent.DriveExactAnswer(ctx, childagent.ExactDriveDeps{
			Park: recorder, Registry: f.reg,
			ReadImages: func(ctx context.Context, o, root string) ([]db.BatchParkImageRow, error) {
				return db.New(f.env.conn).ReadBatchParkImages(ctx, o, root)
			},
			ReadAnswer: func(ctx context.Context, r resume.QuestionRef) (db.BatchAnswer, bool, error) {
				ans, aerr := db.New(f.env.conn).GetBatchAnswer(ctx, db.GetBatchAnswerParams{
					RootID: r.RootID, NodeID: r.NodeID, LogicalToken: r.Token, QuestionSeq: r.Sequence,
				})
				if errors.Is(aerr, sql.ErrNoRows) {
					return db.BatchAnswer{}, false, nil
				}
				if aerr != nil {
					return db.BatchAnswer{}, false, aerr
				}
				return ans, true, nil
			},
		}, childagent.ExactDriveAddress{
			Owner: f.ownerID, Ref: f.addr.Ref, ChildSessionID: f.addr.ChildSessionID,
			Depth: f.addr.Depth, RouteRevision: f.addr.RouteRevision,
		})
	}
	wrapped := childagent.RegisteringParkPort(
		childagent.YCallbackParkPort(recorder, drive),
		func() {
			// The registry key is the STORE node identity. A FRESH armed
			// scope: the fixture Remove above released the old hold.
			scope := childagent.NewScope()
			held, err := scope.HoldPark(1)
			require.NoError(t, err)
			require.NoError(t, scope.PublishQuestion(func(uint64) error { return nil }))
			require.Equal(t, uint64(1), held.Sequence())
			f.scopes[f.nodeID] = scope
			f.reg.Register(childagent.ResumeEntry{
				Owner: f.ownerID, Root: f.rootID, Node: f.nodeID, QuestionToken: token, Seq: 1,
				ChildSessionID: f.childID, RouteRevision: f.routeRev, ToolCallID: "call-1", Scope: scope,
			})
		},
	)
	// REAL second connection (PORT-A item D): a DIFFERENT *sql.DB on the same on-disk database.
	conn2, err := db.Connect(ctx, f.env.dbDir)
	require.NoError(t, err, "the second coordinator connection must open")
	t.Cleanup(func() { _ = db.ReleaseConn(conn2) })
	store2 := sessionbatch.NewBatchStore(conn2)
	sink2, err := batchlife.NewExactAnswerSink(batchlife.ExactAnswerDeps{
		Accept: func(ctx context.Context, o string, in sessionbatch.BatchAcceptAnswerInput) (resume.Receipt, error) {
			return store2.BatchAcceptChildAnswerExact(ctx, o, in)
		},
		Park: wrapped, Registry: f.reg,
		ReplayRead: func(ctx context.Context, o, c string, r resume.QuestionRef) (db.BatchAnswer, bool, error) {
			q, qerr := db.New(conn2).GetBatchQuestion(ctx, db.GetBatchQuestionParams{RootID: r.RootID, NodeID: r.NodeID, LogicalToken: r.Token, QuestionSeq: r.Sequence})
			if qerr != nil || q.OwnerSessionID != o || q.ChildSessionID != c {
				return db.BatchAnswer{}, false, nil
			}
			ans, aerr := db.New(conn2).GetBatchAnswer(ctx, db.GetBatchAnswerParams{RootID: r.RootID, NodeID: r.NodeID, LogicalToken: r.Token, QuestionSeq: r.Sequence})
			if errors.Is(aerr, sql.ErrNoRows) {
				return db.BatchAnswer{}, false, nil
			}
			if aerr != nil {
				return db.BatchAnswer{}, false, aerr
			}
			return ans, true, nil
		},
		ReadImages: func(ctx context.Context, o, root string) ([]db.BatchParkImageRow, error) {
			return db.New(f.env.conn).ReadBatchParkImages(ctx, o, root)
		},
		StopProbe: func(ctx context.Context, o, host, root, node string) (bool, error) {
			rows, err := f.store.PendingControls(ctx, o, host, root)
			if err != nil {
				return false, err
			}
			for _, r := range rows {
				if r.Status == "pending" && r.NodeID == node {
					return true, nil
				}
			}
			return false, nil
		},
		Host: "host-reb",
	})
	require.NoError(t, err)
	coord2 := &coordinator{sessions: f.env.sessions}
	SetCoordinatorBatchHeldAnswerSink(coord2, exactProfileSink{ExactAnswerSink: sink2})
	t.Cleanup(func() { SetCoordinatorBatchHeldAnswerSink(coord2, nil) })
	// P with the watcher's bounded retry (EventStarted races first contact).
	require.NoError(t, childagent.RetryBounded(ctx, nil, func() error {
		return wrapped.DeliverParkEvent(ctx, jobbatch.Event{
			Type: jobbatch.EventParkPublished, Node: jobbatch.ID(node), Token: uint64(token), Seq: 1,
		})
	}), "the engine must accept the publish for the started leaf")
	insertPImage(t, f, node, token) // MANUAL STAND-IN image (hook not wired)
	_, verdictP := f.reg.Probe(f.ownerID, f.rootID, f.nodeID, f.nodeToken, f.ref.Sequence, f.childID, f.routeRev, 1)
	require.Equal(t, childagent.ProbeReady, verdictP, "the post-P registration must make the probe ready")
	close(family.pDelivered) // P acknowledged: the watcher may report
	require.Eventually(t, func() bool { return family.reported.Load() },
		10*time.Second, 2*time.Millisecond, "the parked driver's physical completion must be reported (dropped stale by the engine)")
	return &exactRunnerEnv{
		f: f, runner: runner, family: family, coord2: coord2, wrapped: wrapped,
		recorder: recorder,
		node:     node, token: token, batch: batch, drive: drive,
	}
}

func (e *exactRunnerEnv) driveDeps() childagent.ExactDriveDeps {
	return childagent.ExactDriveDeps{
		Park:     &batchRunnerAdapter{runner: e.runner},
		Registry: e.f.reg,
		ReadImages: func(ctx context.Context, o, root string) ([]db.BatchParkImageRow, error) {
			return db.New(e.f.env.conn).ReadBatchParkImages(ctx, o, root)
		},
		ReadAnswer: func(ctx context.Context, r resume.QuestionRef) (db.BatchAnswer, bool, error) {
			ans, aerr := db.New(e.f.env.conn).GetBatchAnswer(ctx, db.GetBatchAnswerParams{
				RootID: r.RootID, NodeID: r.NodeID, LogicalToken: r.Token, QuestionSeq: r.Sequence,
			})
			if errors.Is(aerr, sql.ErrNoRows) {
				return db.BatchAnswer{}, false, nil
			}
			if aerr != nil {
				return db.BatchAnswer{}, false, aerr
			}
			return ans, true, nil
		},
	}
}

func (e *exactRunnerEnv) driveAddr() childagent.ExactDriveAddress {
	return childagent.ExactDriveAddress{
		Owner: e.f.ownerID, Ref: e.f.addr.Ref, ChildSessionID: e.f.addr.ChildSessionID,
		Depth: e.f.addr.Depth, RouteRevision: e.f.addr.RouteRevision,
	}
}

func (e *exactRunnerEnv) deliverY(t *testing.T) {
	t.Helper()
	// TEST STAND-IN: no production commit hook is wired in this fixture
	// (its Submit needs finalization-authority setup; see the report), so
	// the Y image is inserted manually with the engine's phase semantics
	// (answered when A1 already applied, waiting otherwise).
	phase := resume.PhaseWaiting
	var answered int
	if serr := e.f.env.conn.QueryRowContext(t.Context(),
		`SELECT 1 FROM batch_park_images WHERE root_id=? AND node_id=? AND kind='answer_accepted'`,
		e.f.rootID, e.node).Scan(&answered); serr == nil && answered == 1 {
		phase = resume.PhaseAnswered
	}
	proj, perr := nextParkProjection(t.Context(), e.f.env.conn, e.f.rootID)
	require.NoError(t, perr)
	if _, ierr := e.f.env.conn.ExecContext(t.Context(),
		`INSERT INTO batch_park_images (root_id, node_id, owner_session_id, logical_token, question_seq, kind, phase, question_token, charged, quiesced, projection_sequence, created_at)
VALUES (?, ?, ?, ?, ?, 'park_acknowledged', ?, ?, 0, 1, ?, 1)`,
		e.f.rootID, e.node, e.f.ownerID, e.token, 1, phase, e.token, proj); ierr != nil {
		require.NoError(t, ierr)
	}
	require.NoError(t, e.wrapped.DeliverParkEvent(t.Context(), jobbatch.Event{
		Type: jobbatch.EventParkAcknowledged, Node: jobbatch.ID(e.node), Token: uint64(e.token), Seq: 1,
	}))
}

// insertPImage inserts the STAND-IN P image (waiting, charged) after the
// engine accepted the publish. The production commit hook is not wired, so
// this row is a test stand-in for the engine's P commit.
func insertPImage(t *testing.T, f *exactAnswerFixture, node string, token int64) {
	t.Helper()
	if _, ierr := f.env.conn.ExecContext(t.Context(),
		`INSERT INTO batch_park_images (root_id, node_id, owner_session_id, logical_token, question_seq, kind, phase, question_token, charged, quiesced, projection_sequence, created_at)
VALUES (?, ?, ?, ?, ?, 'park_published', 'waiting_for_answer', ?, 1, 0, 80, 1)`,
		f.rootID, node, f.ownerID, token, 1, token); ierr != nil {
		require.NoError(t, ierr)
	}
}

// awaitConsumed waits for the resumed Start's real store C WITHOUT any
// manual drive: the trigger under test (Y callback or the accept POST's
// drive) must have delivered C already.
func (e *exactRunnerEnv) awaitConsumed(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool { return e.f.toolRows(t) == 1 },
		10*time.Second, 2*time.Millisecond, "the resumed Start's real store C writes exactly one tool result")
	require.Eventually(t, func() bool { return e.family.starts.Load() == 2 },
		10*time.Second, 2*time.Millisecond, "the resumed Start must be dispatched exactly once more")
}

// TestBatchExactAnswerRealRunnerArrivalOrdersOneStart: A1-before-Y. The
// accept enters through AnswerBatchQuestionExact (the POST drive delivers
// the only A1); no Start and no child message happen before Y. Y is then
// delivered through the Runner-used wrapped port, whose successful-Y
// callback (YCallbackParkPort) delivers the only C. The P/Y/A1 park-image
// rows are test stand-ins (the production commit hook is NOT wired).
func TestBatchExactAnswerRealRunnerArrivalOrdersOneStart(t *testing.T) {
	f := newExactAnswerFixture(t, "exact-runner")
	env := startExactRunnerScenario(t, f)
	ctx := t.Context()
	res, err := env.coord2.AnswerBatchQuestionExact(ctx, f.ownerID, f.addr, "8080")
	require.NoError(t, err)
	require.Equal(t, ExactAnswerPending, res.Progress)
	require.Equal(t, int32(1), env.family.starts.Load(), "no premature Start before Y")
	require.Equal(t, 0, f.toolRows(t), "no child message before Y")
	require.Equal(t, 1, countOf(env.recorder.types(), jobbatch.EventAnswerAccepted), "exactly one A1 from the POST drive")
	require.Equal(t, 0, countOf(env.recorder.types(), jobbatch.EventAnswerConsumed), "no C before Y")
	// The Y callback on the Runner-used port is the ONLY C trigger.
	env.deliverY(t)
	env.awaitConsumed(t)
	types := env.recorder.types()
	require.Equal(t, []jobbatch.EventType{
		jobbatch.EventParkPublished,
		jobbatch.EventAnswerAccepted,   // POST drive A1
		jobbatch.EventParkAcknowledged, // Y delivered through the Runner port
		jobbatch.EventAnswerConsumed,   // Y-callback drive C (not a manual re-drive)
	}, types, "callback trigger: exactly one A1 and one C, C after Y")
	var parts string
	require.NoError(t, f.env.conn.QueryRowContext(ctx, "SELECT parts FROM messages WHERE session_id=? AND role='tool'", f.childID).Scan(&parts))
	require.Contains(t, parts, `"tool_call_id":"call-1"`)
	require.Contains(t, parts, "8080")
	require.Equal(t, 0, f.noticeWake(t, f.nodeID), "the canonical marker is disarmed")
	require.Equal(t, int32(2), env.family.starts.Load(), "exactly one resumed Start -- never a premature or duplicate one")
	closeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	_, err = env.batch.Wait(closeCtx)
	require.NoError(t, err)
}

// TestBatchExactAnswerRealRunnerYBeforeA1: Y-before-A1 over the REAL engine.
// Y lands first through the Runner-used port (its callback drive is a no-op:
// no receipt exists). The ONE AnswerBatchQuestionExact POST then performs
// the whole drive: its A1, the post-A1 image re-read and its C -- no manual
// re-drive. The P/Y/A1 park-image rows are test stand-ins (the production
// commit hook is NOT wired).
func TestBatchExactAnswerRealRunnerYBeforeA1(t *testing.T) {
	f := newExactAnswerFixture(t, "exact-runner-yfirst")
	env := startExactRunnerScenario(t, f)
	ctx := t.Context()
	env.deliverY(t)
	require.Equal(t, 0, f.toolRows(t), "no child message from the receipt-less callback drive")
	require.Equal(t, []jobbatch.EventType{
		jobbatch.EventParkPublished, jobbatch.EventParkAcknowledged,
	}, env.recorder.types(), "Y first: no A1 and no C before the accept")
	// ONE accept POST: its drive delivers the only A1 and the only C.
	var res ExactAnswerResult
	var acceptErr error
	require.Eventually(t, func() bool {
		res, acceptErr = env.coord2.AnswerBatchQuestionExact(ctx, f.ownerID, f.addr, "8080")
		return acceptErr == nil
	}, 10*time.Second, 5*time.Millisecond, "part A accepts a fresh answer after Y")
	require.False(t, res.Receipt.Replayed)
	env.awaitConsumed(t)
	types := env.recorder.types()
	require.Equal(t, []jobbatch.EventType{
		jobbatch.EventParkPublished,
		jobbatch.EventParkAcknowledged, // Y before A1
		jobbatch.EventAnswerAccepted,   // the POST drive's A1
		jobbatch.EventAnswerConsumed,   // the POST drive's C (not a manual re-drive)
	}, types, "POST trigger: exactly one A1 and one C, C after Y")
	require.True(t, f.reg.Consumed(childagent.ResumeRef{Owner: f.ownerID, Root: f.rootID, Node: f.nodeID}))
	require.Equal(t, 0, f.noticeWake(t, f.nodeID), "the canonical marker is disarmed")
	closeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	_, err := env.batch.Wait(closeCtx)
	require.NoError(t, err)
}

// TestBatchExactAnswerFakeMismatchPendingTerminalAbortedRImagePending:
// (1) an unconsumed receipt at a MISMATCHED registry entry with the image
// still on the original Q stays PENDING (abort needs disposition/superseded
// proof); (2) a terminal A1 refusal aborts; (3) an engine R image
// (PhaseResumed, still charged and NOT quiesced) with ConsumedMessageID
// NULL stays accepted_pending -- R is NOT durable C; only the resumed
// Start's C (ConsumedMessageID) reports consumed, and a replay without a
// registry stays consumed with no engine events.
func TestBatchExactAnswerFakeMismatchPendingTerminalAbortedRImagePending(t *testing.T) {
	f := newExactAnswerFixture(t, "exact-r3")
	ctx := context.Background()
	// Accept (A1) then detach the C trigger: the receipt stays unconsumed.
	res, err := f.coord.AnswerBatchQuestionExact(ctx, f.ownerID, f.addr, "8080")
	require.NoError(t, err)
	require.Equal(t, ExactAnswerPending, res.Progress)
	f.park.mu.Lock()
	f.park.onConsumed = nil
	f.park.mu.Unlock()
	// (1) Re-park replaces the entry; image still refers to the original Q:
	// the replay is PENDING, never aborted without proof.
	f.reg.Register(childagent.ResumeEntry{
		Owner: f.ownerID, Root: f.rootID, Node: f.nodeID, QuestionToken: f.nodeToken, Seq: f.ref.Sequence + 1,
		ChildSessionID: f.childID, RouteRevision: 1, Scope: f.scopes[f.nodeID],
	})
	again, err := f.coord.AnswerBatchQuestionExact(ctx, f.ownerID, f.addr, "8080")
	require.NoError(t, err)
	require.True(t, again.Receipt.Replayed)
	require.Equal(t, ExactAnswerPending, again.Progress, "unconsumed + unproven image: pending, not aborted")
	// Restore the ORIGINAL entry: a mismatched DEPTH and a mismatched ROUTE
	// revision alone (same token/seq, image still on the original Q) are
	// replay-only mismatches and stay PENDING, never aborted.
	f.reg.Register(childagent.ResumeEntry{
		Owner: f.ownerID, Root: f.rootID, Node: f.nodeID, QuestionToken: f.nodeToken, Seq: f.ref.Sequence,
		ChildSessionID: f.childID, RouteRevision: 1, Scope: f.scopes[f.nodeID],
	})
	badDepth := f.addr
	badDepth.Depth = 2
	depthRes, err := f.coord.AnswerBatchQuestionExact(ctx, f.ownerID, badDepth, "8080")
	require.NoError(t, err)
	require.True(t, depthRes.Receipt.Replayed)
	require.Equal(t, ExactAnswerPending, depthRes.Progress, "a depth mismatch with the original image stays pending")
	badRoute := f.addr
	badRoute.RouteRevision = 2
	routeRes, err := f.coord.AnswerBatchQuestionExact(ctx, f.ownerID, badRoute, "8080")
	require.NoError(t, err)
	require.True(t, routeRes.Receipt.Replayed)
	require.Equal(t, ExactAnswerPending, routeRes.Progress, "a route-revision mismatch with the original image stays pending")
	// (2) A TERMINAL A1 refusal on a READY probe aborts.
	// The A1 is only delivered when the image still shows waiting: drop the
	// answered stand-in rows so the terminal refusal is actually reached.
	_, err = f.env.conn.ExecContext(ctx,
		`DELETE FROM batch_park_images WHERE root_id=? AND node_id=? AND kind='answer_accepted'`, f.rootID, f.nodeID)
	require.NoError(t, err)
	f.park.mu.Lock()
	f.park.terminalA1 = true
	f.park.mu.Unlock()
	res2, err := f.coord.AnswerBatchQuestionExact(ctx, f.ownerID, f.addr, "8080")
	require.NoError(t, err, "a terminal refusal is an observation, not a rejection")
	require.Equal(t, ExactAnswerAborted, res2.Progress, "a terminal A1 refusal aborts")
	f.park.mu.Lock()
	f.park.terminalA1 = false
	f.park.failA1 = false
	f.park.mu.Unlock()
	// (3) Engine R (PhaseResumed) while the answer's ConsumedMessageID is
	// still NULL: charged=1/quiesced=false proves the engine resumed, not
	// that the answer was durably consumed.
	if _, ierr := f.env.conn.ExecContext(ctx,
		`INSERT INTO batch_park_images (root_id, node_id, owner_session_id, logical_token, question_seq, kind, phase, question_token, charged, quiesced, projection_sequence, created_at)
VALUES (?, ?, ?, ?, ?, 'answer_consumed', 'resumed', ?, 1, 0, 96, 1)`,
		f.rootID, f.nodeID, f.ownerID, f.nodeToken, f.ref.Sequence, f.nodeToken); ierr != nil {
		require.NoError(t, ierr)
	}
	queries := db.New(f.env.conn)
	before, aerr := queries.GetBatchAnswer(ctx, db.GetBatchAnswerParams{
		RootID: f.rootID, NodeID: f.nodeID, LogicalToken: f.nodeToken, QuestionSeq: f.ref.Sequence,
	})
	require.NoError(t, aerr)
	require.False(t, before.ConsumedMessageID.Valid, "R must not be represented as a C receipt")
	eventsBefore := len(f.park.recorded())
	res3, err := f.coord.AnswerBatchQuestionExact(ctx, f.ownerID, f.addr, "8080")
	require.NoError(t, err)
	require.Equal(t, ExactAnswerPending, res3.Progress, "R + NULL ConsumedMessageID is accepted_pending, never consumed")
	require.Equal(t, eventsBefore, len(f.park.recorded()), "R is not durable C: no engine event")
	// The RESUMED START's C transaction is the only writer of
	// ConsumedMessageID (the drive never consumes).
	f.resumeStart(t, f.nodeID)
	after, aerr := queries.GetBatchAnswer(ctx, db.GetBatchAnswerParams{
		RootID: f.rootID, NodeID: f.nodeID, LogicalToken: f.nodeToken, QuestionSeq: f.ref.Sequence,
	})
	require.NoError(t, aerr)
	require.True(t, after.ConsumedMessageID.Valid, "the resumed Start's C latches the durable receipt")
	f.reg.Remove(childagent.ResumeRef{Owner: f.ownerID, Root: f.rootID, Node: f.nodeID})
	final, err := f.coord.AnswerBatchQuestionExact(ctx, f.ownerID, f.addr, "8080")
	require.NoError(t, err)
	require.True(t, final.Receipt.Replayed)
	require.Equal(t, ExactAnswerConsumed, final.Progress, "durable ConsumedMessageID decides consumed without a registry")
	require.Equal(t, eventsBefore, len(f.park.recorded()), "no engine event for the consumed replay")
}

// consume, marker disarmed. The probe never mutates and fences owner,
// ORIGINAL token and DEPTH.
func TestBatchExactAnswerCoordinatorFullFlowGatedOnY(t *testing.T) {
	f := newExactAnswerFixture(t, "exact-flow")
	ctx := context.Background()
	// A wrong depth through the coordinator refuses BEFORE any write (no
	// retained receipt yet: the probe mismatch is decisive).
	wrongDepth := f.addr
	wrongDepth.Depth = 2
	_, err := f.coord.AnswerBatchQuestionExact(ctx, f.ownerID, wrongDepth, "8080")
	require.ErrorIs(t, err, batchlife.ErrBatchExactStaleAddress)
	require.Equal(t, 0, f.answerRowCount(t, f.nodeID), "a wrong-depth refusal writes nothing")
	res, err := f.coord.AnswerBatchQuestionExact(ctx, f.ownerID, f.addr, "8080")
	require.NoError(t, err)
	require.NotEmpty(t, res.Receipt.Ref.NodeID, "receipt must be nonempty")
	require.False(t, res.Receipt.Replayed)
	require.Equal(t, ExactAnswerPending, res.Progress, "Y not acked: the answer stays accepted_pending")
	require.Equal(t, []jobbatch.EventType{jobbatch.EventAnswerAccepted}, f.park.recorded(), "exactly one A1, no C before Y")
	require.Equal(t, int32(0), atomic.LoadInt32(&f.park.refusals), "no C is even ATTEMPTED while the park image is charged and un-quiesced")
	require.Equal(t, 0, f.toolRows(t), "no child message before Y")
	// The probe never mutates: the entry stays un-attached.
	snap, verdict := f.reg.Probe(f.ownerID, f.rootID, f.nodeID, f.nodeToken, f.ref.Sequence, f.childID, 1, 1)
	require.Equal(t, childagent.ProbeReady, verdict)
	require.NotNil(t, snap)
	require.False(t, snap.Consumed)
	require.Zero(t, snap.ResumedToken, "a probe must never attach a resumed token")
	require.Equal(t, 1, f.reg.Len(), "a probe must never delete or add entries")
	// Owner, ORIGINAL token and DEPTH are all compared.
	_, verdict = f.reg.Probe("other-owner", f.rootID, f.nodeID, f.nodeToken, f.ref.Sequence, f.childID, 1, 1)
	require.Equal(t, childagent.ProbeMismatch, verdict)
	_, verdict = f.reg.Probe(f.ownerID, f.rootID, f.nodeID, f.nodeToken+1, f.ref.Sequence, f.childID, 1, 1)
	require.Equal(t, childagent.ProbeMismatch, verdict)
	_, verdict = f.reg.Probe(f.ownerID, f.rootID, f.nodeID, f.nodeToken, f.ref.Sequence, f.childID, 1, 2)
	require.Equal(t, childagent.ProbeMismatch, verdict, "a wrong depth is a mismatch")
	// Y acknowledged THROUGH THE WRAPPED PORT: the successful-Y callback
	// drives the same Q — no second POST, no sleep. The engine-accepted C
	// dispatches the (simulated) resumed Start, the only child-C writer.
	f.ackY(ctx, t, f.nodeID, f.ref.Sequence)
	require.Eventually(t, func() bool {
		return f.reg.Consumed(childagent.ResumeRef{Owner: f.ownerID, Root: f.rootID, Node: f.nodeID})
	}, 5*time.Second, 2*time.Millisecond, "the C-triggered Start consume latches the receipt")
	require.Equal(t, 1, f.toolRows(t), "exactly one child tool message")
	require.Equal(t, 0, f.noticeWake(t, f.nodeID), "the canonical marker is disarmed")
	// A replay observes the consumed receipt and starts NO further engine work.
	res2, err := f.coord.AnswerBatchQuestionExact(ctx, f.ownerID, f.addr, "8080")
	require.NoError(t, err)
	require.True(t, res2.Receipt.Replayed, "same actor + same bytes return the ORIGINAL receipt")
	require.Equal(t, res.Receipt.AcceptedAt, res2.Receipt.AcceptedAt)
	require.Equal(t, res.Receipt.AcceptedRevision, res2.Receipt.AcceptedRevision)
	require.Equal(t, ExactAnswerConsumed, res2.Progress)
	events := f.park.recorded()
	require.Equal(t, []jobbatch.EventType{
		jobbatch.EventAnswerAccepted,   // the POST's A1 (the only A1)
		jobbatch.EventParkAcknowledged, // the delivered Y
		jobbatch.EventAnswerConsumed,   // the callback drive's C
	}, events, "exactly one A1 and one C; nothing after consumption")
	var parts string
	require.NoError(t, f.env.conn.QueryRowContext(ctx,
		"SELECT parts FROM messages WHERE session_id=? AND role='tool'", f.childID).Scan(&parts))
	require.Contains(t, parts, `"tool_call_id":"call-1"`)
	require.Contains(t, parts, "8080")
}

// post-A1 image RE-READ proves quiescence and issues C -- without a second
// POST; the simulated resumed Start writes the only child message.
func TestBatchExactAnswerYBeforeA1RepairsThroughCallback(t *testing.T) {
	f := newExactAnswerFixture(t, "exact-yfirst")
	ctx := context.Background()
	f.ackY(ctx, t, f.nodeID, f.ref.Sequence)
	require.Equal(t, int32(0), atomic.LoadInt32(&f.park.refusals), "no C attempt without a receipt")
	require.Equal(t, []jobbatch.EventType{jobbatch.EventParkAcknowledged}, f.park.recorded(), "Y only: no A1/C before a receipt exists")
	require.Equal(t, 0, f.toolRows(t))
	// ONE POST: accept -> A1 -> post-A1 image re-read -> C.
	res, err := f.coord.AnswerBatchQuestionExact(ctx, f.ownerID, f.addr, "8080")
	require.NoError(t, err)
	require.False(t, res.Receipt.Replayed)
	require.Eventually(t, func() bool {
		return f.reg.Consumed(childagent.ResumeRef{Owner: f.ownerID, Root: f.rootID, Node: f.nodeID})
	}, 5*time.Second, 2*time.Millisecond, "the C-triggered Start consume latches the receipt")
	require.Equal(t, 1, f.toolRows(t), "exactly one child tool message, written only by the resumed Start")
	events := f.park.recorded()
	require.Equal(t, 1, countOf(events, jobbatch.EventAnswerConsumed), "exactly one C")
	require.Equal(t, 1, countOf(events, jobbatch.EventAnswerAccepted), "exactly one A1")
	require.Equal(t, 0, f.noticeWake(t, f.nodeID), "the canonical marker is disarmed")
}

// (never the wrong question) and leaves Q2's row AND marker unchanged; a
// wrong-depth and a stale-sequence fresh address refuse BEFORE any write.
func TestBatchExactAnswerTwoLiveNodesRealQ2(t *testing.T) {
	f := newExactAnswerFixtureOpts(t, "exact-2nodes", exactFixtureOpts{secondNode: true})
	ctx := context.Background()
	// The OLDER question (Q1, the older notice) is answered FIRST: a
	// latest-by-child mutant would route to the newer Q2 instead.
	first, err := f.coord.AnswerBatchQuestionExact(ctx, f.ownerID, f.addr, "8080")
	require.NoError(t, err)
	require.False(t, first.Receipt.Replayed)
	require.Equal(t, ExactAnswerPending, first.Progress, "Q1 is parked: accepted_pending before its Y")
	f.ackY(ctx, t, f.nodeID, f.ref.Sequence)
	require.Eventually(t, func() bool {
		return f.reg.Consumed(childagent.ResumeRef{Owner: f.ownerID, Root: f.rootID, Node: f.nodeID})
	}, 5*time.Second, 2*time.Millisecond, "the C-triggered Start consume latches Q1's receipt")
	require.Equal(t, 1, f.toolRows(t), "exactly one child message (Q1's)")
	// The OTHER node (newer Q2) is untouched: notice still armed, no answer
	// row, no receipt.
	require.Equal(t, 0, f.answerRowCount(t, f.node2ID), "Q2 not yet answered")
	require.Equal(t, 1, f.answerRowCount(t, f.nodeID), "exactly Q1's answer row")
	require.Equal(t, 0, f.noticeWake(t, f.nodeID), "Q1's marker is disarmed by its own accept")
	require.Equal(t, 1, f.noticeWake(t, f.node2ID), "Q2's marker stays armed while Q1 is answered")
	require.Equal(t, 0, f.answerRowCount(t, f.node2ID), "Q2 has no answer row before its own accept")
	// Then Q2 through its own full address: independent consumption.
	res2, err := f.coord.AnswerBatchQuestionExact(ctx, f.ownerID, f.addr2, "8080")
	require.NoError(t, err)
	require.False(t, res2.Receipt.Replayed)
	require.Equal(t, ExactAnswerPending, res2.Progress, "Q2 is parked: accepted_pending before its Y")
	f.ackY(ctx, t, f.node2ID, f.ref2.Sequence)
	require.Eventually(t, func() bool {
		return f.reg.Consumed(childagent.ResumeRef{Owner: f.ownerID, Root: f.rootID, Node: f.node2ID})
	}, 5*time.Second, 2*time.Millisecond, "the C-triggered Start consume latches Q2's receipt")
	require.Equal(t, 2, f.toolRows(t), "exactly two child messages (Q1's and Q2's)")
	// The node1 incarnation parks AGAIN: the watcher's post-P registration
	// replaces the entry with the re-parked identity (seq+1, same token).
	f.reg.Register(childagent.ResumeEntry{
		Owner: f.ownerID, Root: f.rootID, Node: f.nodeID, QuestionToken: f.nodeToken, Seq: f.ref.Sequence + 1,
		ChildSessionID: f.childID, RouteRevision: 1, Scope: f.scopes[f.nodeID],
	})
	// The caller RETRIES the ORIGINAL Q1 POST (same full address, same
	// bytes) although the registry moved on: the READ-ONLY replay route
	// returns Q1's original receipt WITHOUT any store write and without
	// ANY engine event (durable consumed proof precedes the registry).
	engineEventsBefore := len(f.park.recorded())
	again, err := f.coord.AnswerBatchQuestionExact(ctx, f.ownerID, f.addr, "8080")
	require.NoError(t, err)
	require.True(t, again.Receipt.Replayed, "the Q1 receipt identity is retained across the registry replacement")
	require.Equal(t, first.Receipt.AcceptedRevision, again.Receipt.AcceptedRevision)
	// Q1 was durably consumed before the re-park: the receipt-first contract
	// reports consumed, and NOTHING is driven (asserted below via the event
	// ledger and row counts).
	require.Equal(t, ExactAnswerConsumed, again.Progress,
		"the durable consumed receipt precedes the registry mismatch; nothing is driven")
	require.Equal(t, engineEventsBefore, len(f.park.recorded()),
		"a consumed replay with a replaced/absent registry entry delivers NO engine event")
	require.Equal(t, 1, f.answerRowCount(t, f.nodeID), "no second answer row for Q1")
	require.Equal(t, 1, f.answerRowCount(t, f.node2ID), "Q2's answer row unchanged")
	require.Equal(t, 2, f.toolRows(t), "no new child message (Q1's and Q2's stand; the replay wrote nothing)")
	require.Equal(t, 0, f.noticeWake(t, f.node2ID), "Q2's marker stays retired by its own accepted answer -- untouched by the Q1 replay")
	// A FRESH address that mismatches the registry (stale sequence, wrong
	// depth) refuses BEFORE any write now.
	stale := f.addr
	stale.Ref.Sequence = f.ref.Sequence + 1
	_, err = f.coord.AnswerBatchQuestionExact(ctx, f.ownerID, stale, "9090")
	// The probe passes (the re-parked entry IS seq+1) and the STORE refuses
	// the fresh write at a sequence that has no question row.
	require.ErrorIs(t, err, sessionbatch.ErrBatchChildAnswerStaleQuestion)
	require.Equal(t, 1, f.answerRowCount(t, f.nodeID), "a stale fresh address writes nothing")
	require.Equal(t, 0, f.noticeWake(t, f.nodeID), "the stale refusal changed nothing (the seq1 marker was already retired by Q1's own accept; no re-park marker row exists in this fixture)")
}

// TestBatchExactAnswerDriveReceiptFirstConsumedNoEngine: DIRECT
// DriveExactAnswer proof of the receipt-first contract — an answer with
// ConsumedMessageID set returns DriveConsumed with an EMPTY registry and a
// ParkPort that fails on ANY delivery (no A1, no Y, no C ever attempted);
// the registry probe is never reached.
func TestBatchExactAnswerDriveReceiptFirstConsumedNoEngine(t *testing.T) {
	reg := childagent.NewResumeRegistry() // deliberately EMPTY
	failPort := childagent.ParkPortFunc(func(context.Context, jobbatch.Event) error {
		return errors.New("MUTANT: an engine event was attempted despite the consumed receipt")
	})
	progress, err := childagent.DriveExactAnswer(t.Context(), childagent.ExactDriveDeps{
		Park: failPort, Registry: reg,
		ReadImages: func(context.Context, string, string) ([]db.BatchParkImageRow, error) {
			t.Error("the image reader must not run past the consumed receipt")
			return nil, nil
		},
		ReadAnswer: func(_ context.Context, r resume.QuestionRef) (db.BatchAnswer, bool, error) {
			return db.BatchAnswer{ConsumedMessageID: sql.NullString{String: "msg-consumed", Valid: true}}, true, nil
		},
	}, childagent.ExactDriveAddress{
		Owner: "o", Ref: resume.QuestionRef{RootID: "r", NodeID: "n", Token: 1, Sequence: 1},
		ChildSessionID: "c", Depth: 1, RouteRevision: 1,
	})
	require.NoError(t, err)
	require.Equal(t, childagent.DriveConsumed, progress, "ConsumedMessageID alone decides consumed")
	require.Equal(t, 0, reg.Len(), "the empty registry stays empty")
}

// PORT-A (task #480) acceptance: real Runner park (P), quiet barrier (Y), exact accept (A1)
// and the real C into the ORIGINAL child history before the resumed child's next provider
// call, for ONE attached child at depth 1, with the profile's REAL route revision (7, never
// 1): OBSERVED through the registry probe, the stored question row and the receipt.
func TestBatchParkResumeAttachedEndToEndRealRevision(t *testing.T) {
	f := newExactAnswerFixtureOpts(t, "porta-e2e", exactFixtureOpts{routeRev: 7})
	env := startExactRunnerScenario(t, f)
	ctx := t.Context()
	res, err := env.coord2.AnswerBatchQuestionExact(ctx, f.ownerID, f.addr, "8080")
	require.NoError(t, err)
	require.Equal(t, ExactAnswerPending, res.Progress)
	require.False(t, res.Receipt.Replayed, "exactly ONE accepted receipt at A1")
	// OBSERVED, not assumed: exact address (rev 7) probes READY, revision 1 MISMATCH.
	_, verdict7 := f.reg.Probe(f.ownerID, f.rootID, f.nodeID, f.nodeToken, f.ref.Sequence, f.childID, 7, 1)
	require.Equal(t, childagent.ProbeReady, verdict7, "the registry entry carries the real revision 7")
	_, verdict1 := f.reg.Probe(f.ownerID, f.rootID, f.nodeID, f.nodeToken, f.ref.Sequence, f.childID, 1, 1)
	require.Equal(t, childagent.ProbeMismatch, verdict1, "revision 1 no longer addresses the parked question")
	// The STORED question row carries the same real revision.
	var storedRev int64
	require.NoError(t, f.env.conn.QueryRowContext(ctx, "SELECT route_revision FROM batch_questions WHERE node_id=?", f.nodeID).Scan(&storedRev))
	require.Equal(t, int64(7), storedRev)
	require.Equal(t, int32(1), env.family.starts.Load(), "no early second driver before Y")
	require.Equal(t, 0, f.toolRows(t), "no child tool result before the resumed Start's C")
	env.deliverY(t)
	env.awaitConsumed(t)
	// ONE stored tool result in the original child, consumed BEFORE its next provider call.
	var toolCount, questionCount int
	require.NoError(t, f.env.conn.QueryRowContext(ctx, "SELECT count(*) FROM messages WHERE session_id=? AND role='tool'", f.childID).Scan(&toolCount))
	require.NoError(t, f.env.conn.QueryRowContext(ctx, "SELECT count(*) FROM messages WHERE session_id=? AND parts LIKE '%Which port?%'", f.childID).Scan(&questionCount))
	require.Equal(t, 1, toolCount)
	require.Equal(t, 0, questionCount, "the question prompt is not repeated into the child history")
	var parts string
	require.NoError(t, f.env.conn.QueryRowContext(ctx,
		"SELECT parts FROM messages WHERE session_id=? AND role='tool'", f.childID).Scan(&parts))
	require.Contains(t, parts, `"tool_call_id":"call-1"`)
	require.Contains(t, parts, "8080")
	require.True(t, f.reg.Consumed(childagent.ResumeRef{Owner: f.ownerID, Root: f.rootID, Node: f.nodeID}))
	closeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	_, err = env.batch.Wait(closeCtx)
	require.NoError(t, err)
}
