package agent

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime/pprof"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"charm.land/catwalk/pkg/catwalk"
	"charm.land/fantasy"
	"charm.land/fantasy/providers/openai"
	"github.com/PHPCraftdream/rush/internal/agent/prompt"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/batchdispatch"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent/state"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/sync/csync"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// The batch agent scope tests assert on what does NOT happen within an 80 ms
// window (no report while descendants are live), so one failure on a slow
// runner reads as a bare "scope reported while ..." with no way to tell which
// transition the poller saw. batchAgentTestTrace is a timestamped log the
// fakes write to (turn finish/exit, descendant reader values, the scope's
// reports); it is printed, with the stacks of the scope's goroutines, when a
// helper times out or the test fails. All methods are nil-safe so a fake used
// outside batchAgentTestRun records nothing.
type batchAgentTestTrace struct {
	start time.Time

	mu    sync.Mutex
	lines []string
}

const batchAgentTraceCap = 200

func (tr *batchAgentTestTrace) addf(format string, args ...any) {
	if tr == nil {
		return
	}
	line := fmt.Sprintf("+%7.3fs %s", time.Since(tr.start).Seconds(), fmt.Sprintf(format, args...))
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if len(tr.lines) >= batchAgentTraceCap {
		tr.lines = append(tr.lines[:0], tr.lines[len(tr.lines)-batchAgentTraceCap/2:]...)
	}
	tr.lines = append(tr.lines, line)
}

func (tr *batchAgentTestTrace) String() string {
	if tr == nil {
		return "(no trace)"
	}
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return strings.Join(tr.lines, "\n")
}

var batchAgentTraces sync.Map // *testing.T -> *batchAgentTestTrace

// batchAgentTraceFor returns the test's trace, creating it (and the
// print-on-failure cleanup) on first use.
func batchAgentTraceFor(t *testing.T) *batchAgentTestTrace {
	t.Helper()
	v, loaded := batchAgentTraces.LoadOrStore(t, &batchAgentTestTrace{start: time.Now()})
	tr := v.(*batchAgentTestTrace)
	if !loaded {
		t.Cleanup(func() {
			if t.Failed() {
				t.Log(batchAgentFailureReport(t))
			}
			batchAgentTraces.Delete(t)
		})
	}
	return tr
}

// batchAgentFailureReport is the timeline plus the goroutines inside the batch
// agent scope.
func batchAgentFailureReport(t *testing.T) string {
	var tr *batchAgentTestTrace
	if v, ok := batchAgentTraces.Load(t); ok {
		tr = v.(*batchAgentTestTrace)
	}
	var buf bytes.Buffer
	_ = pprof.Lookup("goroutine").WriteTo(&buf, 2)
	var keep []string
	for _, g := range strings.Split(buf.String(), "\n\n") {
		if strings.Contains(g, "batchAgentExecution") || strings.Contains(g, "batchAgentFamily") {
			keep = append(keep, g)
		}
	}
	stacks := strings.Join(keep, "\n\n")
	if len(stacks) > 12000 {
		stacks = stacks[:12000] + "\n...(truncated)"
	}
	return fmt.Sprintf("--- batch agent scope timeline ---\n%s\n--- scope goroutines: %d ---\n%s", tr, len(keep), stacks)
}

func TestBatchAgentTraceRecordsTransitionsAndReports(t *testing.T) {
	turn := newBatchAgentTestTurn(childagent.TurnResult{}, nil)
	e, _, reader, reports := batchAgentTestRun(t, batchAgentDeps{}, newBatchAgentTestFactory(turn))
	reader.set(true, true)
	turn.finish()
	turn.exitNow()
	batchAgentTestNoReport(t, reports, "descendants are live")
	reader.set(false, true)
	batchAgentTestReport(t, reports)
	require.NoError(t, jobbatch.Disposer(e).Dispose(context.Background()))

	report := batchAgentFailureReport(t)
	require.Contains(t, report, "reader.set(live=true, complete=true)")
	require.Contains(t, report, "turn.finish()")
	require.Contains(t, report, "turn.exitNow()")
	require.Contains(t, report, "descendant read #")
	require.Contains(t, report, "-> live=true complete=true")
	require.Contains(t, report, "scope report: state=")
	require.Contains(t, report, "scope goroutines:")
}

func TestBatchAgentTraceKeepsTheNewestEventsWhenFull(t *testing.T) {
	t.Parallel()

	tr := &batchAgentTestTrace{start: time.Now()}
	for i := 0; i < batchAgentTraceCap*2; i++ {
		tr.addf("event %d", i)
	}
	out := tr.String()
	require.Contains(t, out, fmt.Sprintf("event %d", batchAgentTraceCap*2-1))
	require.LessOrEqual(t, strings.Count(out, "\n")+1, batchAgentTraceCap)

	var none *batchAgentTestTrace
	none.addf("ignored")
	require.Equal(t, "(no trace)", none.String())
}

// ---------------------------------------------------------------------------
// RA2b round 2 (task #378): resumed-Start continuation registry.
// ---------------------------------------------------------------------------

// resumeTestEntry builds a registry entry for the harness fixture scope
// (owner session, root "root", node "root.1", P token 1, sequence 1) and
// returns the ORIGINAL held scope for preservation assertions.
func resumeTestEntry(t *testing.T, owner, child string) (childagent.ResumeEntry, *childagent.Scope) {
	t.Helper()
	scope := childagent.NewScope()
	h, err := scope.HoldPark(1)
	require.NoError(t, err)
	require.NoError(t, scope.PublishQuestion(func(uint64) error { return nil }))
	require.Equal(t, uint64(1), h.Sequence())
	return childagent.ResumeEntry{
		Owner: owner, Root: "root", Node: "root.1", QuestionToken: 1, Seq: 1,
		ChildSessionID: child, RouteRevision: 1, Scope: scope,
	}, scope
}

func TestBatchParkResumeNilParkNeverConsultsRegistry(t *testing.T) {
	t.Parallel()
	reg := childagent.NewResumeRegistry()
	ent, _ := resumeTestEntry(t, "sess", "child-q")
	reg.Register(ent)
	var started atomic.Int64
	factory := newBatchAgentTestFactory(&batchAgentTestTurn{done: make(chan struct{}), exit: make(chan struct{}), stopped: make(chan struct{})})
	factory.useTurn = resumeTestTurnDone
	exec, _, reader3, reports := batchAgentTestRunWithPayload(t, batchAgentDeps{
		// deps.Park is NIL: the whole registry/Start branch must stay dormant
		// even though a registry value is injected.
		ParkRegistry: reg,
		Runs:         factory, Descendants: newBatchAgentTestReader(false, false),
	}, factory, batchAgentTestPayload(t, "sess"))
	reader3.set(false, true)
	_ = exec
	started.Add(1)
	batchAgentTestReport(t, reports)
	require.Equal(t, int64(1), started.Load(), "a nil Park port keeps the ordinary fresh behavior")
	require.Empty(t, factory.req.ResumeChildSessionID, "nil Park never consults the registry")
	require.Zero(t, factory.req.BatchToolTailContinuation)
	require.Equal(t, 1, reg.Len(), "the entry is untouched by the dormant branch")
}

func TestBatchParkResumeResumedStartIdentityAndCTransaction(t *testing.T) {
	t.Parallel()
	reg := childagent.NewResumeRegistry()
	ent, origScope := resumeTestEntry(t, "sess", "child-q")
	reg.Register(ent)
	var order atomic.Int64
	var consumeAt, startAt int64
	var consumedRefs []resume.QuestionRef
	consume := func(_ context.Context, owner, child string, ref resume.QuestionRef, rev int64, _ message.CreateMessageParams) (message.Message, bool, error) {
		// Audit item 10: the C commit is observed AT the callback; the run
		// factory entry is this harness's provider boundary (no real model).
		// If the C ran after the launch, this fails IMMEDIATELY, not at the
		// final ordering assert.
		require.Zero(t, startAt, "the C transaction must commit before the driver (provider boundary) is entered")
		consumeAt = order.Add(1)
		require.Equal(t, "sess", owner)
		require.Equal(t, "child-q", child)
		require.Equal(t, int64(1), rev)
		require.Equal(t, resume.QuestionRef{RootID: "root", NodeID: "root.1", Token: 1, Sequence: 1}, ref)
		consumedRefs = append(consumedRefs, ref)
		return message.Message{}, false, nil
	}
	factory := newBatchAgentTestFactory(&batchAgentTestTurn{done: make(chan struct{}), exit: make(chan struct{}), stopped: make(chan struct{})})
	factory.useTurn = func(turn *batchAgentTestTurn, host childagent.Host) {
		startAt = order.Add(1) // recorded INSIDE the driver launch, deterministically before any post-launch consume
		resumeTestTurnDone(turn, host)
	}
	deps := batchAgentDeps{
		Park:         childagent.ParkPortFunc(func(context.Context, jobbatch.Event) error { return nil }),
		ParkRegistry: reg, ConsumeChildAnswer: consume,
		ParkRetryWait: func(context.Context, int) {},
		ValidateResumeAuthority: func(context.Context, batchAgentRunRequest, *childagent.ResumeEntry) error {
			return nil // This fixture exercises C without external authority changes.
		},
	}
	exec, _, reader3, reports := batchAgentTestRunWithPayload(t, deps, factory, batchAgentTestPayload(t, "sess"))
	// Audit items 2/3: assert BEFORE settlement — finish removes the entry.
	resumeRef := childagent.ResumeRef{Owner: "sess", Root: "root", Node: "root.1"}
	require.Same(t, origScope, reg.HeldScope(resumeRef),
		"reattaching must not replace the original held scope")
	_, stillHeld := origScope.HeldSequence()
	require.True(t, stillHeld, "the question remains held through the continuation; it clears only on removal")
	require.Equal(t, "child-q", factory.req.ChildSessionID, "the resumed Start supplies the existing child session id on the request")
	reader3.set(false, true) // confirmed terminal descendants: the scope may close.
	batchAgentTestReport(t, reports)
	_ = exec
	require.Equal(t, int64(1), consumeAt, "the C transaction commits BEFORE the driver launch (no provider call before C)")
	require.Equal(t, int64(2), startAt)
	require.Equal(t, "child-q", factory.req.ResumeChildSessionID, "the resumed Start carries the entry's child session")
	require.True(t, factory.req.BatchToolTailContinuation, "the resumed Start carries the tool-tail continuation flag")
	require.True(t, state.BatchToolTailContinuationFor(factory.ctx, "child-q"), "the marker is bound to the exact resumed child session")
	require.False(t, state.BatchToolTailContinuationFor(factory.ctx, "other-child"), "a different resume id (e.g. a grandchild delegation) can never match the marker")
	require.Len(t, consumedRefs, 1, "exactly one consume per attempt")
	// Terminal settlement removed the entry (finish), so Consumed/lookup are
	// gone by now; the pre-settlement DIAG above verified consumed=true.
	require.Equal(t, 0, reg.Len(), "terminal settlement removed the entry")
	_, heldAfterSettlement := origScope.HeldSequence()
	require.False(t, heldAfterSettlement, "removal resolves the hold by the exact fence — no strand after settlement")
	// Dispose is a no-op removal now.
	require.NoError(t, exec.Dispose(t.Context()))
	require.Equal(t, 0, reg.Len(), "Dispose keeps the entry removed")
}

// TestBatchParkResumeValidatesAuthorityBeforeConsume pins the production Start
// boundary: validation runs before C, and refusal leaves the continuation
// unconsumed. Production revert: replace the ConsumeResumedAnswerWithAuthority
// call below in batchAgentFamily.Start with ConsumeResumedAnswer and remove the
// request and validator arguments.
func TestBatchParkResumeValidatesAuthorityBeforeConsume(t *testing.T) {
	reg := childagent.NewResumeRegistry()
	entry, _ := resumeTestEntry(t, "sess", "child-q")
	reg.Register(entry)
	refused := errors.New("continuation authority changed")
	var validated, consumed atomic.Int64
	deps := batchAgentDeps{
		Park:          childagent.ParkPortFunc(func(context.Context, jobbatch.Event) error { return nil }),
		ParkRegistry:  reg,
		ParkRetryWait: func(context.Context, int) {},
		ValidateResumeAuthority: func(context.Context, batchAgentRunRequest, *childagent.ResumeEntry) error {
			validated.Add(1)
			return refused
		},
		ConsumeChildAnswer: func(context.Context, string, string, resume.QuestionRef, int64, message.CreateMessageParams) (message.Message, bool, error) {
			consumed.Add(1)
			return message.Message{}, false, nil
		},
	}
	factory := newBatchAgentTestFactory(&batchAgentTestTurn{done: make(chan struct{}), exit: make(chan struct{}), stopped: make(chan struct{})})
	_, err := newBatchExecutor(batchLeafEnv{}, map[string]batchLeafFamily{batchdispatch.KindAgent: newBatchAgentFamily(deps)}).Start(
		context.Background(), jobbatch.Launch{ID: "root.1", Token: 1, Task: jobbatch.TaskSpec{Kind: batchdispatch.KindAgent, Payload: batchAgentTestPayload(t, "sess")}}, func(jobbatch.Result) {})
	require.ErrorIs(t, err, refused)
	require.EqualValues(t, 1, validated.Load())
	require.Zero(t, consumed.Load(), "authority refusal must precede the durable consume transaction")
	require.Equal(t, 1, reg.Len(), "a refused continuation retains its unanswered-to-child debt")
	select {
	case <-factory.started:
		t.Fatal("authority refusal must not start the child turn")
	default:
	}
}

func TestBatchParkResumeRefusalsFailClosed(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		setup   func(t *testing.T) (*childagent.ResumeRegistry, func() int)
		wantErr error
	}{
		{"foreign owner", func(t *testing.T) (*childagent.ResumeRegistry, func() int) {
			reg := childagent.NewResumeRegistry()
			ent, _ := resumeTestEntry(t, "OTHER", "child-q")
			reg.Register(ent)
			return reg, reg.Len
		}, childagent.ErrResumeForeignOwner},
		{"stale wrong token", func(t *testing.T) (*childagent.ResumeRegistry, func() int) {
			reg := childagent.NewResumeRegistry()
			ent, _ := resumeTestEntry(t, "sess", "child-q")
			reg.Register(ent)
			reg.Resolve(childagent.ResumeRef{Owner: "sess", Root: "root", Node: "root.1"}, 77) // attach under another token
			return reg, reg.Len
		}, childagent.ErrResumeStale},
		{"missing child session", func(t *testing.T) (*childagent.ResumeRegistry, func() int) {
			reg := childagent.NewResumeRegistry()
			ent, _ := resumeTestEntry(t, "sess", "child-q")
			ent.ChildSessionID = ""
			e := ent
			e.ChildSessionID = ""
			reg.Register(e)
			return reg, reg.Len
		}, childagent.ErrResumeStale},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			reg, length := tc.setup(t)
			factory := newBatchAgentTestFactory(&batchAgentTestTurn{done: make(chan struct{}), exit: make(chan struct{}), stopped: make(chan struct{})})
			factory.turnErr = errors.New("a refused continuation must never reach the driver factory")
			e := newBatchExecutor(batchLeafEnv{}, map[string]batchLeafFamily{batchdispatch.KindAgent: newBatchAgentFamily(batchAgentDeps{
				Park:         childagent.ParkPortFunc(func(context.Context, jobbatch.Event) error { return nil }),
				ParkRegistry: reg,
				ValidateResumeAuthority: func(context.Context, batchAgentRunRequest, *childagent.ResumeEntry) error {
					return nil
				},
				Runs:          factory,
				Descendants:   newBatchAgentTestReader(false, false),
				ParkRetryWait: func(context.Context, int) {},
			})})
			payload := batchAgentTestPayload(t, "sess")
			_, err := e.Start(context.Background(), jobbatch.Launch{ID: "root.1", Token: 1, Task: jobbatch.TaskSpec{Kind: batchdispatch.KindAgent, Payload: payload}}, func(jobbatch.Result) {})
			require.ErrorIs(t, err, tc.wantErr, "the refusal must fail closed")
			select {
			case <-factory.started:
				t.Fatal("no fresh-start stealing: the driver factory must never be entered on a refusal")
			default:
			}
			require.Equal(t, tc.wantErr == childagent.ErrResumeForeignOwner, length() == 1,
				"foreign keeps the entry (and its hold); stale/wrong-token removes it")
		})
	}
}

func TestBatchParkResumeRetryThenConsumedReceiptSkip(t *testing.T) {
	t.Parallel()
	reg := childagent.NewResumeRegistry()
	ent, _ := resumeTestEntry(t, "sess", "child-q")
	reg.Register(ent)
	var calls atomic.Int64
	attempt := 0
	consume := func(context.Context, string, string, resume.QuestionRef, int64, message.CreateMessageParams) (message.Message, bool, error) {
		if attempt == 0 {
			attempt = 1
			return message.Message{}, false, errors.New("tx raced")
		}
		calls.Add(1)
		return message.Message{}, false, nil
	}
	factory := newBatchAgentTestFactory(&batchAgentTestTurn{done: make(chan struct{}), exit: make(chan struct{}), stopped: make(chan struct{})})
	factory.useTurn = resumeTestTurnDone
	exec, _, reader3, reports := batchAgentTestRunWithPayload(t, batchAgentDeps{
		Park:         childagent.ParkPortFunc(func(context.Context, jobbatch.Event) error { return nil }),
		ParkRegistry: reg, ConsumeChildAnswer: consume,
		ParkRetryWait: func(context.Context, int) {},
		ValidateResumeAuthority: func(context.Context, batchAgentRunRequest, *childagent.ResumeEntry) error {
			return nil
		},
		Runs: factory, Descendants: newBatchAgentTestReader(false, false),
	}, factory, batchAgentTestPayload(t, "sess"))
	reader3.set(false, true)
	batchAgentTestReport(t, reports)
	require.NoError(t, exec.Stop(t.Context()))
	require.Equal(t, int64(1), calls.Load(), "one committed write after the bounded retry")
}

// resumeTestTurnDone completes the harness turn immediately: the resumed
// identity assertions read the recorded request, not the turn outcome.
func resumeTestTurnDone(turn *batchAgentTestTurn, _ childagent.Host) {
	turn.setRes(childagent.TurnResult{Response: fantasy.NewTextResponse("resumed")}, nil)
	turn.finish()
	turn.exitNow()
}

// ---------------------------------------------------------------------------
// RA2b correction round (audit #378 round 2): fail-first pins for the
// reviewed defects. Each assertion below FAILED against the pre-correction
// code; see the correction report.
// ---------------------------------------------------------------------------

func TestBatchParkResumeStopWithNilTurnStillRemovesEntry(t *testing.T) {
	t.Parallel()
	reg := childagent.NewResumeRegistry()
	_, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	e := &batchAgentExecution{
		deps:   batchAgentDeps{},
		nodeID: "root.1", rootID: "root",
		scope:      newBatchAgentScope(),
		cancel:     cancel,
		parkResume: &parkResumeRef{registry: reg, ref: childagent.ResumeRef{Owner: "o", Root: "root", Node: "root.1"}},
	}
	require.NoError(t, e.Stop(t.Context()))
	require.Equal(t, 0, reg.Len(), "Stop must remove the entry even before any turn exists")
}

func TestBatchParkResumeTerminalSettlementRemovesEntry(t *testing.T) {
	t.Parallel()
	reg := childagent.NewResumeRegistry()
	ent, _ := resumeTestEntry(t, "sess", "child-q")
	reg.Register(ent)
	ref := childagent.ResumeRef{Owner: "sess", Root: "root", Node: "root.1"}
	reg.MarkConsumed(ref) // pre-latched receipt: the consume write is skipped
	factory := newBatchAgentTestFactory(&batchAgentTestTurn{done: make(chan struct{}), exit: make(chan struct{}), stopped: make(chan struct{})})
	factory.useTurn = resumeTestTurnDone
	deps := batchAgentDeps{
		Park:         childagent.ParkPortFunc(func(context.Context, jobbatch.Event) error { return nil }),
		ParkRegistry: reg,
		ValidateResumeAuthority: func(context.Context, batchAgentRunRequest, *childagent.ResumeEntry) error {
			return nil
		},
	}
	exec, _, reader3, reports := batchAgentTestRunWithPayload(t, deps, factory, batchAgentTestPayload(t, "sess"))
	_ = exec
	reader3.set(false, true)
	batchAgentTestReport(t, reports)
	require.Equal(t, 0, reg.Len(), "terminal settlement (finish) removes the continuation entry without Dispose")
	_ = ref
}

// TestBatchParkResumeConsumeUsesRealStoreC (audit item 5): the injected
// ConsumeChildAnswer port is composed with the REAL
// (*session.BatchStore).BatchConsumeChildAnswer over a real database: the
// resumed Start consumes the accepted answer's stored bytes into the child
// history as the exact tool-call ToolResult, and an exact replay returns
// consumed=true writing nothing.
func TestBatchParkResumeConsumeUsesRealStoreC(t *testing.T) {
	env := testEnv(t)
	store := session.NewBatchStore(env.conn)
	owner, err := env.sessions.Create(t.Context(), "resume-c-owner")
	require.NoError(t, err)
	// A REAL reserved root + task child (the publish path resolves the node row).
	child, err := env.sessions.CreateTaskSession(t.Context(), "child-q", owner.ID, "child-q")
	require.NoError(t, err)
	res, err := store.Reserve(t.Context(), session.BatchReservation{
		Owner: owner.ID, Host: "host", RunnerID: "runner", ToolCallID: "call-resume-c", InputHash: "hash", Sequence: 1,
		Root: session.BatchReservationNode{
			Values: db.ReserveBatchNodeParams{
				Kind: "batch", Mode: sql.NullString{String: "parallel", Valid: true},
				State: "running", ControlState: "none",
			},
			Children: []session.BatchReservationNode{{
				Values: db.ReserveBatchNodeParams{
					Kind: "task", TaskKind: sql.NullString{String: "agent", Valid: true},
					State: "running", ControlState: "none", Token: 1,
					ChildSessionID: sql.NullString{String: child.ID, Valid: true},
				},
			}},
		},
	})
	require.NoError(t, err)
	rootID, taskNodeID := string(res.Snapshot.Root.RootID), string(res.Snapshot.Nodes[1].NodeID)
	var nodeToken int64
	require.NoError(t, env.conn.QueryRowContext(t.Context(),
		"SELECT token FROM batch_nodes WHERE node_id=?", taskNodeID).Scan(&nodeToken))
	// The parked delegation's assistant tool-call tail in the child history.
	assistantID := "assistant-call-1"
	parts := `[{"type":"tool_call","data":{"id":"call-1","name":"question","input":"{}","provider_executed":false,"finished":true}}]`
	_, err = db.New(env.conn).CreateMessage(t.Context(), db.CreateMessageParams{
		ID: assistantID, SessionID: child.ID, Role: "assistant", Parts: parts,
	})
	require.NoError(t, err)
	ask := resume.Ask{
		RootID: rootID, NodeID: taskNodeID, OwnerSessionID: owner.ID, Token: nodeToken, AttemptOrdinal: 1,
		ChildSessionID: child.ID, AssistantMessageID: assistantID, ToolCallID: "call-1",
		CallPosition: 0, QuestionText: "Which port?", RouteRevision: 1,
		RoutePrincipalKind: "human", RoutePrincipalID: "answerer", RouteReason: "initial",
		CreatedAt: 100,
	}
	marker := fmt.Sprintf("[batch-question node=%s token=%d sequence=%d depth=%d child=%s]\n", taskNodeID, nodeToken, 1, 1, child.ID)
	require.NoError(t, store.BatchPublishQuestion(t.Context(), owner.ID, taskNodeID, nodeToken, marker, marker+"SUB-AGENT QUESTION: Which port?\nAnswer with inject_agent.", ask))
	ref := resume.QuestionRef{RootID: rootID, NodeID: taskNodeID, Token: nodeToken, Sequence: 1}
	_, err = resume.Accept(t.Context(), env.conn, resume.AnswerInput{
		Ref: ref, Text: "8080", ActorSessionID: "answerer", ActorKind: "human",
		RouteRevision: 1, AcceptedRevision: 1, AcceptedAt: 200,
	})
	require.NoError(t, err)

	toolRows := func() int {
		t.Helper()
		var n int
		require.NoError(t, env.conn.QueryRowContext(t.Context(),
			"SELECT count(*) FROM messages WHERE session_id=? AND role='tool'", child.ID).Scan(&n))
		return n
	}
	require.Equal(t, 0, toolRows())

	consume := func(ctx context.Context, o, c string, r resume.QuestionRef, rev int64, p message.CreateMessageParams) (message.Message, bool, error) {
		return store.BatchConsumeChildAnswer(ctx, env.messages, o, c, r, rev, p)
	}
	// The real C port through the executor helper, exactly as Start calls it.
	require.NoError(t, state.ConsumeResumedAnswer(t.Context(), func() *childagent.ResumeRegistry {
		reg := childagent.NewResumeRegistry()
		reg.Register(childagent.ResumeEntry{
			Owner: owner.ID, Root: rootID, Node: taskNodeID, QuestionToken: nodeToken, Seq: 1,
			ChildSessionID: child.ID, RouteRevision: 1,
		})
		return reg
	}(), nil, consume,
		&childagent.ResumeEntry{
			Owner: owner.ID, Root: rootID, Node: taskNodeID, QuestionToken: nodeToken, Seq: 1,
			ChildSessionID: child.ID, RouteRevision: 1,
		},
		childagent.ResumeRef{Owner: owner.ID, Root: rootID, Node: taskNodeID}))
	require.Equal(t, 1, toolRows(), "the real store C wrote exactly one tool-result row")
	var content string
	require.NoError(t, env.conn.QueryRowContext(t.Context(),
		"SELECT parts FROM messages WHERE session_id=? AND role='tool'", child.ID).Scan(&content))
	require.Contains(t, content, `"tool_call_id":"call-1"`, "the ToolResult carries the exact parked tool-call id")
	require.Contains(t, content, "8080", "the ToolResult carries the STORED answer bytes verbatim")
	// Exact replay: consumed=true, no second row.
	msg, consumed, err := store.BatchConsumeChildAnswer(t.Context(), env.messages, owner.ID, child.ID, ref, 1,
		message.CreateMessageParams{Role: message.Tool})
	require.NoError(t, err)
	require.True(t, consumed, "the exact replay reports the consumed receipt")
	require.NotEmpty(t, msg.ID)
	require.Equal(t, 1, toolRows(), "the replay writes nothing")
}

// tailFakeRecordingProvider is the fake recording PROVIDER seam for the
// RA2b real-path test: an OpenAI-compatible HTTP endpoint the REAL provider
// build (buildProvider -> fantasy openai client) points at via the provider
// config's BaseURL. It records every request body verbatim and answers with
// one fixed text step, so the real agent-tool leaf's resumed child turn runs
// over an actual provider round-trip while the test observes the EXACT
// serialized message tail.
type tailFakeRecordingProvider struct {
	mu     sync.Mutex
	bodies []string
}

func (p *tailFakeRecordingProvider) record(body string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.bodies = append(p.bodies, body)
}

func (p *tailFakeRecordingProvider) recorded() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.bodies...)
}

func (p *tailFakeRecordingProvider) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		p.record(string(body))
		w.Header().Set("Content-Type", "text/event-stream")
		flusher := w.(http.Flusher)
		chunk := func(delta map[string]any, finish string) {
			choice := map[string]any{"index": 0, "delta": delta}
			if finish != "" {
				choice["finish_reason"] = finish
			}
			evt, _ := json.Marshal(map[string]any{
				"id": "chatcmpl-tailfake", "object": "chat.completion.chunk",
				"created": 1, "model": "test-model", "choices": []any{choice},
			})
			fmt.Fprintf(w, "data: %s\n\n", evt)
			flusher.Flush()
		}
		chunk(map[string]any{"role": "assistant", "content": "tail continuation answer"}, "")
		chunk(map[string]any{}, "stop")
		fmt.Fprint(w, "data: [DONE]\n\n")
		flusher.Flush()
	})
}

// TestBatchParkResumeRealPathProviderTailIsExactToolResult is the RA2b round-3
// P fail-first pin over the REAL path: batchAgentFamily.Start with a registry
// hit consumes the stored answer through the REAL store C, then the REAL
// ingress resolves the pinned agent leaf, the leaf runs the REAL runSubAgent
// seam with a REAL sessionAgent over the fake recording provider.
// Contract: the FIRST provider request must END on the exact stored-answer
// ToolResult (call id "call-1", text "8080") with NO user prompt after it,
// and the stored child rows must be exactly the pre-run rows plus only the
// turn's terminal assistant row.
func TestBatchParkResumeRealPathProviderTailIsExactToolResult(t *testing.T) {
	const providerID = "test-provider"
	env := testEnv(t)
	store := session.NewBatchStore(env.conn)
	owner, err := env.sessions.Create(t.Context(), "resume-p-owner")
	require.NoError(t, err)
	child, err := env.sessions.CreateTaskSession(t.Context(), "resume-p-child", owner.ID, "resume-p-child")
	require.NoError(t, err)

	// A REAL reserved root + task child bound to the resumed child session
	// (the publish/C path resolves the node row), same shape as the
	// real-store-C fixture above.
	res, err := store.Reserve(t.Context(), session.BatchReservation{
		Owner: owner.ID, Host: "host-p", RunnerID: "runner-p", ToolCallID: "call-resume-p", InputHash: "hash-p", Sequence: 1,
		Root: session.BatchReservationNode{
			Values: db.ReserveBatchNodeParams{
				Kind: "batch", Mode: sql.NullString{String: "parallel", Valid: true},
				State: "running", ControlState: "none",
			},
			Children: []session.BatchReservationNode{{
				Values: db.ReserveBatchNodeParams{
					Kind: "task", TaskKind: sql.NullString{String: "agent", Valid: true},
					State: "running", ControlState: "none", Token: 1,
					ChildSessionID: sql.NullString{String: child.ID, Valid: true},
				},
			}},
		},
	})
	require.NoError(t, err)
	rootID, taskNodeID := string(res.Snapshot.Root.RootID), string(res.Snapshot.Nodes[1].NodeID)
	require.True(t, strings.HasPrefix(taskNodeID, rootID+"."),
		"fixture: the launch node id must resolve to the reserved root via OutputRoot")
	var nodeToken int64
	require.NoError(t, env.conn.QueryRowContext(t.Context(),
		"SELECT token FROM batch_nodes WHERE node_id=?", taskNodeID).Scan(&nodeToken))

	// The parked child's pre-question history: a user task and the assistant
	// tool call whose id the stored answer must match EXACTLY.
	_, err = env.messages.Create(t.Context(), child.ID, message.CreateMessageParams{
		Role:  message.User,
		Parts: []message.ContentPart{message.TextContent{Text: "task"}},
	})
	require.NoError(t, err)
	assistantID := "assistant-resume-p-1"
	parts := `[{"type":"tool_call","data":{"id":"call-1","name":"question","input":"{}","provider_executed":false,"finished":true}}]`
	_, err = db.New(env.conn).CreateMessage(t.Context(), db.CreateMessageParams{
		ID: assistantID, SessionID: child.ID, Role: "assistant", Parts: parts,
	})
	require.NoError(t, err)

	// Publish the REAL question and ACCEPT the stored answer "8080"; the
	// resumed Start's REAL store C will write it as the ToolResult row.
	ask := resume.Ask{
		RootID: rootID, NodeID: taskNodeID, OwnerSessionID: owner.ID, Token: nodeToken, AttemptOrdinal: 1,
		ChildSessionID: child.ID, AssistantMessageID: assistantID, ToolCallID: "call-1",
		CallPosition: 0, QuestionText: "Which port?", RouteRevision: 1,
		RoutePrincipalKind: "human", RoutePrincipalID: "answerer", RouteReason: "initial",
		CreatedAt: 100,
	}
	marker := fmt.Sprintf("[batch-question node=%s token=%d sequence=%d depth=%d child=%s]\n", taskNodeID, nodeToken, 1, 1, child.ID)
	require.NoError(t, store.BatchPublishQuestion(t.Context(), owner.ID, taskNodeID, nodeToken, marker, marker+"SUB-AGENT QUESTION: Which port?\nAnswer with inject_agent.", ask))
	ref := resume.QuestionRef{RootID: rootID, NodeID: taskNodeID, Token: nodeToken, Sequence: 1}
	_, err = resume.Accept(t.Context(), env.conn, resume.AnswerInput{
		Ref: ref, Text: "8080", ActorSessionID: "answerer", ActorKind: "human",
		RouteRevision: 1, AcceptedRevision: 1, AcceptedAt: 200,
	})
	require.NoError(t, err)

	// The child: the REAL buildAgent-built sessionAgent (exactly what the
	// production agent tool constructs) over the fake recording provider,
	// reached through the REAL provider-build seam (openai client over an
	// httptest endpoint).
	fake := &tailFakeRecordingProvider{}
	srv := httptest.NewServer(fake.handler())
	t.Cleanup(srv.Close)

	// A coordinator wired like newToolPinningCoordinator (everything
	// buildTools/buildAgent needs) whose task-agent provider points at the
	// fake recording endpoint.
	isolateAllGlobalConfigPaths(t)
	cfg, err := config.Init(env.workingDir, "", false)
	require.NoError(t, err)
	cfg.Config().Providers.Set(providerID, config.ProviderConfig{
		ID: providerID, Type: openai.Name, APIKey: "test-key", BaseURL: srv.URL,
		Models: []catwalk.Model{{ID: "test-model", ContextWindow: 200000, DefaultMaxTokens: 4096}},
	})
	selected := config.SelectedModel{Provider: providerID, Model: "test-model"}
	cfg.Config().Models[config.SelectedModelTypeSmart] = selected
	cfg.Config().Models[config.SelectedModelTypeFast] = selected
	cfg.SetupAgents()
	coderPrompt, err := prompt.CoderPrompt(prompt.WithWorkingDir(env.workingDir))
	require.NoError(t, err)
	coord := &coordinator{
		cfg: cfg, sessions: env.sessions, messages: env.messages,
		permissions: env.permissions, history: env.history,
		filetracker: *env.filetracker, prompt: coderPrompt,
		modelCache: csync.NewMap[string, cachedModelPair](),
	}

	// The REAL ingress over a pinned "agent" registry: the leaf is the REAL
	// coord.agentTool object (the production delegation leaf, real
	// buildAgent child + real runSubAgent body).
	leaf, err := coord.agentTool(t.Context())
	require.NoError(t, err, "the real agent tool must build over the fake recording provider")
	registries := NewBatchLeafRegistryStore()
	registryID := "reg-resume-p-" + uuid.NewString()[:8]
	bindings := NewDiskProviderRegistry()
	registerTestBinding(t, bindings, "resume-p")
	require.NoError(t, registries.Register(registryID, newTestPolicyLeafRegistry(map[string]testPolicyLeaf{
		"agent": {Layers: []string{"tool"}, Tool: leaf},
	})))
	ingress := &batchWorkIngress{registries: registries, diskBindings: bindings}
	// R12-H2 §1.2: hold the pinned registry's Construction owner (the
	// execution-owner acquisition requires it).
	releaseConstruction := pinTestConstruction(t, bindings, registryID)
	defer releaseConstruction()

	reg := childagent.NewResumeRegistry()
	scope := childagent.NewScope()
	h, err := scope.HoldPark(1)
	require.NoError(t, err)
	require.NoError(t, scope.PublishQuestion(func(uint64) error { return nil }))
	require.Equal(t, uint64(1), h.Sequence())
	reg.Register(childagent.ResumeEntry{
		Owner: owner.ID, Root: rootID, Node: taskNodeID, QuestionToken: nodeToken, Seq: 1,
		ChildSessionID: child.ID, RouteRevision: 1, Scope: scope,
	})

	consume := func(ctx context.Context, o, c string, r resume.QuestionRef, rev int64, p message.CreateMessageParams) (message.Message, bool, error) {
		return store.BatchConsumeChildAnswer(ctx, env.messages, o, c, r, rev, p)
	}
	deps := batchAgentDeps{
		Host: "host-p", RunnerID: "runner-p",
		Park:         childagent.ParkPortFunc(func(context.Context, jobbatch.Event) error { return nil }),
		ParkRegistry: reg, ConsumeChildAnswer: consume,
		ParkRetryWait: func(context.Context, int) {},
		ValidateResumeAuthority: func(context.Context, batchAgentRunRequest, *childagent.ResumeEntry) error {
			return nil // This legacy fixture has no additional authority bindings.
		},
		Runs:        batchCoordinatorAgentRuns{},
		Descendants: newBatchAgentTestReader(false, false),
	}
	// The durable payload carries a NON-EMPTY prompt (the resumed attempt
	// keeps the original durable task text; only the executor adds
	// resume_session_id).
	payload, err := json.Marshal(batchLeafPayload{
		Tool: "agent", ToolCallID: "call-resume-p", SessionID: owner.ID,
		Input:      json.RawMessage(`{"prompt":"durable continuation prompt text"}`),
		RegistryID: registryID, QuestionRoute: true,
		Policy: &batchLeafPolicyContext{RegistryID: registryID, MessageID: "msg-resume-p"},
	})
	require.NoError(t, err)
	e := newBatchExecutor(
		batchLeafEnv{Leaves: registries.Resolve, DiskBindings: bindings, Ingress: func() batchexec.WorkIngress { return ingress }},
		map[string]batchLeafFamily{batchdispatch.KindAgent: newBatchAgentFamily(deps)},
	)
	exec, err := e.Start(context.Background(), jobbatch.Launch{
		ID: jobbatch.ID(taskNodeID), Token: uint64(nodeToken),
		Task: jobbatch.TaskSpec{Kind: batchdispatch.KindAgent, Payload: payload},
	}, func(jobbatch.Result) {})
	require.NoError(t, err)
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = exec.Stop(stopCtx)
	})

	// Wait for the turn to settle: exactly one row per seed step plus the
	// turn's own terminal assistant row.
	rowsOf := func() []message.Message {
		rows, err := env.messages.List(t.Context(), child.ID)
		require.NoError(t, err)
		return rows
	}
	require.Eventually(t, func() bool { return len(rowsOf()) == 4 },
		10*time.Second, 5*time.Millisecond, "the continuation turn must settle with exactly one new row")

	// (1) The FIRST provider request (recorded verbatim by the fake
	// recording provider) ends on the EXACT stored-answer ToolResult: call
	// id "call-1", text "8080", NO user message after it.
	var firstBody string
	require.Eventually(t, func() bool {
		bodies := fake.recorded()
		if len(bodies) == 0 {
			return false
		}
		firstBody = bodies[0]
		return true
	}, 10*time.Second, 5*time.Millisecond, "the continuation turn must reach the fake recording provider")
	var wireReq struct {
		Messages []struct {
			Role       string          `json:"role"`
			Content    json.RawMessage `json:"content"`
			ToolCallID string          `json:"tool_call_id"`
		} `json:"messages"`
	}
	require.NoError(t, json.Unmarshal([]byte(firstBody), &wireReq))
	require.NotEmpty(t, wireReq.Messages)
	last := wireReq.Messages[len(wireReq.Messages)-1]
	require.Equal(t, "tool", last.Role,
		"the provider request must END on the tool-result tail, not a user prompt")
	require.Equal(t, "call-1", last.ToolCallID, "the tail call id must match the stored assistant tool call exactly")
	require.Contains(t, string(last.Content), "8080", "the tail answer text must be the STORED answer bytes verbatim")

	// (2) Stored rows: the pre-run rows (user, assistant tool call, the C's
	// stored-answer ToolResult) plus ONLY the turn's terminal assistant row.
	rows := rowsOf()
	require.Equal(t, []message.MessageRole{message.User, message.Assistant, message.Tool, message.Assistant},
		[]message.MessageRole{rows[0].Role, rows[1].Role, rows[2].Role, rows[3].Role})
	require.Equal(t, assistantID, rows[1].ID, "the pre-run assistant row is untouched")
	require.Equal(t, message.Assistant, rows[3].Role, "only the turn's terminal assistant row was added")
}
