package appbatch

// PORT-F local drive behavior tests: one fixture executor mirroring the
// production childagent resumed-Start path, then the full drive loop, the
// answer-before/after-enable ordering, crash-between-accept-and-consume
// exactly-once, and concurrent-drive single dispatch.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	childstate "github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent/state"
	"github.com/PHPCraftdream/rush/internal/session/batch/portable"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

// ---- fixture ---------------------------------------------------------------

// driveFixtureStart records one Start of the drive fixture executor.
type driveFixtureStart struct {
	Node     jobbatch.ID
	Token    uint64
	Resumed  bool
	Consumed bool
}

// driveFixtureExecutor mirrors the production childagent resumed-Start branch:
// Resolve the parked scope, consume the accepted answer exactly once through
// the real C transaction, then report a completed continuation.
type driveFixtureExecutor struct {
	mu       sync.Mutex
	starts   []driveFixtureStart
	host     *localHost
	owner    string
	block    map[jobbatch.ID]chan struct{}
	messages message.Service
	store    *sessionbatch.BatchStore
}

func (e *driveFixtureExecutor) Start(ctx context.Context, l jobbatch.Launch, report func(jobbatch.Result)) (jobbatch.Execution, error) {
	root := strings.SplitN(string(l.ID), ".", 2)[0]
	rec := driveFixtureStart{Node: l.ID, Token: l.Token}
	reg := e.host.install.ParkResumeRegistry()
	probe := childagent.ResumeRef{Owner: e.owner, Root: root, Node: string(l.ID)}
	entry, verdict := reg.Resolve(probe, l.Token)
	switch verdict {
	case childagent.ResumeUse:
		consume := func(ctx context.Context, owner, child string, ref resume.QuestionRef, routeRev int64, params message.CreateMessageParams) (message.Message, bool, error) {
			return e.store.BatchConsumeChildAnswer(ctx, e.messages, owner, child, ref, routeRev, params)
		}
		if err := childstate.ConsumeResumedAnswer(ctx, reg, nil, consume, entry, probe); err != nil {
			return nil, err
		}
		rec.Resumed = true
		rec.Consumed = true
	case childagent.ResumeForeign, childagent.ResumeStale:
		return nil, fmt.Errorf("drive fixture: resume refused (%d)", verdict)
	}
	e.mu.Lock()
	e.starts = append(e.starts, rec)
	blocked := !rec.Resumed && e.block != nil && e.block[l.ID] != nil
	var block chan struct{}
	if blocked {
		block = e.block[l.ID]
	}
	e.mu.Unlock()
	if blocked {
		select {
		case <-block:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	report(jobbatch.Result{State: jobbatch.StateCompleted, Summary: "resumed continuation completed"})
	return driveFixtureExecution{}, nil
}

// driveFixtureExecution is a no-op execution handle.
type driveFixtureExecution struct{}

func (driveFixtureExecution) Stop(context.Context) error { return nil }

func (e *driveFixtureExecutor) startsCopy() []driveFixtureStart {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]driveFixtureStart, len(e.starts))
	copy(out, e.starts)
	return out
}

func (e *driveFixtureExecutor) startCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.starts)
}

// newDriveTestHost installs one host with the drive fixture executor.
func newDriveTestHost(t *testing.T, dir, owner string) (*localHost, *driveFixtureExecutor) {
	t.Helper()
	exec := &driveFixtureExecutor{owner: owner}
	host := newLocalHostExec(t, dir, owner, "reg-1", exec, func() {})
	exec.host = host
	exec.messages = message.NewService(db.New(host.conn))
	exec.store = sessionbatch.NewBatchStore(host.conn)
	return host, exec
}

// ---- drive case ------------------------------------------------------------

// driveCase carries one seeded, attached parked root ready to drive.
type driveCase struct {
	dir      string
	host     *localHost
	exec     *driveFixtureExecutor
	owner    string
	root     string
	leaf     string
	token    int64
	seq      int64
	routeRev int64
}

func newDriveCase(t *testing.T) *driveCase {
	t.Helper()
	dir := t.TempDir()
	seedConn := openSeedDB(t, dir)
	host, exec := newDriveTestHost(t, dir, "owner")
	role := localRole(t, "coder")
	leafID := seedLocalParkedRoot(t, dir, seedConn, "owner", "child", "r1", "host-old", "runner-old", "", role, localSeedOpts{})
	attached, err := AttachLocalRoot(t.Context(), host.cli, "owner", "r1")
	require.NoError(t, err)
	require.NotNil(t, attached)
	require.Len(t, attached.Scope.LiveLeaves, 1)
	leaf := attached.Scope.LiveLeaves[0]
	require.Equal(t, leafID, leaf.NodeID)
	return &driveCase{
		dir: dir, host: host, exec: exec, owner: "owner", root: "r1", leaf: leaf.NodeID,
		token: leaf.QuestionToken, seq: leaf.QuestionSeq, routeRev: leaf.RouteRevision,
	}
}

// accept writes one authorized A1 answer through the real store accept.
func (c *driveCase) accept(t *testing.T, acceptedAt int64, text string) resume.Receipt {
	t.Helper()
	receipt, err := resume.Accept(t.Context(), c.host.conn, resume.AnswerInput{
		Ref: resume.QuestionRef{
			RootID: c.root, NodeID: c.leaf, Token: c.token, Sequence: c.seq,
		},
		Text: text, ActorSessionID: "human-1", ActorKind: "human",
		RouteRevision: c.routeRev, AcceptedRevision: 1, AcceptedAt: acceptedAt,
	})
	require.NoError(t, err)
	return receipt
}

// ---- DB assertion helpers ---------------------------------------------------

func driveAnswer(t *testing.T, conn *sql.DB, root, leaf string, token, seq int64) db.BatchAnswer {
	t.Helper()
	answer, err := db.New(conn).GetBatchAnswer(t.Context(), db.GetBatchAnswerParams{
		RootID: root, NodeID: leaf, LogicalToken: token, QuestionSeq: seq,
	})
	require.NoError(t, err)
	return answer
}

func driveQuestionPhase(t *testing.T, conn *sql.DB, root string) (phase, reason string) {
	t.Helper()
	require.NoError(t, conn.QueryRowContext(t.Context(),
		"SELECT phase, COALESCE(disposition_reason,'') FROM batch_questions WHERE root_id = ?", root).
		Scan(&phase, &reason))
	return phase, reason
}

func driveNodeState(t *testing.T, conn *sql.DB, root, node string) string {
	t.Helper()
	row, err := db.New(conn).GetBatchNode(t.Context(), db.GetBatchNodeParams{
		RootID: root, NodeID: node, OwnerSessionID: "owner",
	})
	require.NoError(t, err)
	return row.State
}

func driveToolMessages(t *testing.T, conn *sql.DB, session string) []message.Message {
	t.Helper()
	list, err := message.NewService(db.New(conn)).List(t.Context(), session)
	require.NoError(t, err)
	var tool []message.Message
	for _, m := range list {
		if m.Role == message.Tool {
			tool = append(tool, m)
		}
	}
	return tool
}

func driveFindToolResult(m message.Message, callID string) (message.ToolResult, bool) {
	for _, part := range m.Parts {
		if tr, ok := part.(message.ToolResult); ok && tr.ToolCallID == callID {
			return tr, true
		}
	}
	return message.ToolResult{}, false
}

func driveEventCount(t *testing.T, conn *sql.DB, root, kind string) int {
	t.Helper()
	var count int
	require.NoError(t, conn.QueryRowContext(t.Context(),
		"SELECT count(*) FROM batch_resume_events WHERE root_id = ? AND kind = ?", root, kind).
		Scan(&count))
	return count
}

// driveLeaseReleased waits for the attach-armed lease watcher to release the
// owner-only root lease while the CLI owner binding stays.
func driveLeaseReleased(t *testing.T, host *localHost, root string) {
	t.Helper()
	require.Eventually(t, func() bool {
		return host.install.RootLeases.OwnerForRoot(jobbatch.ID(root)) == ""
	}, 10*time.Second, time.Millisecond, "the root lease releases after Done")
	require.Equal(t, "owner", host.install.CLIOwner(jobbatch.ID(root)))
}

// requireDriveCompleted pins the full completed-drive end state.
func requireDriveCompleted(t *testing.T, c *driveCase, res LocalDriveResult, answerText string) {
	t.Helper()
	ctx := t.Context()
	require.Equal(t, portable.GateOpen, res.Verdict)
	require.True(t, res.Enabled)
	require.True(t, res.Completed)
	require.Equal(t, jobbatch.StateCompleted, res.RootState)
	require.Equal(t, 1, res.Returns)
	starts := c.exec.startsCopy()
	require.Len(t, starts, 1)
	require.Equal(t, jobbatch.ID(c.leaf), starts[0].Node)
	require.True(t, starts[0].Resumed)
	require.True(t, starts[0].Consumed)
	require.Greater(t, starts[0].Token, uint64(c.token))
	childMsgs := driveToolMessages(t, c.host.conn, "child")
	require.Len(t, childMsgs, 1)
	tr, ok := driveFindToolResult(childMsgs[0], "call-1")
	require.True(t, ok)
	require.Equal(t, answerText, tr.Content)
	require.False(t, tr.IsError)
	answer := driveAnswer(t, c.host.conn, c.root, c.leaf, c.token, c.seq)
	require.True(t, answer.ConsumedMessageID.Valid)
	require.Equal(t, childMsgs[0].ID, answer.ConsumedMessageID.String)
	phase, _ := driveQuestionPhase(t, c.host.conn, c.root)
	require.Equal(t, "consumed", phase)
	require.Equal(t, 1, driveEventCount(t, c.host.conn, c.root, "answer_consumed"))
	require.Equal(t, "completed", driveNodeState(t, c.host.conn, c.root, c.root))
	require.Equal(t, "completed", driveNodeState(t, c.host.conn, c.root, c.leaf))
	join, err := db.New(c.host.conn).GetBatchDelegationJoin(ctx, db.GetBatchDelegationJoinParams{
		OwnerSessionID: "owner", AssistantMessageID: "owner-msg", ToolCallID: "call-j", CallPosition: 0,
	})
	require.NoError(t, err)
	require.True(t, join.DeliveryReceiptMessageID.Valid)
	ownerMsgs := driveToolMessages(t, c.host.conn, "owner")
	require.Len(t, ownerMsgs, 1)
	otr, ok := driveFindToolResult(ownerMsgs[0], "call-j")
	require.True(t, ok)
	require.Equal(t, "resumed continuation completed", otr.Content)
	require.False(t, otr.IsError)
	require.Equal(t, join.DeliveryReceiptMessageID.String, ownerMsgs[0].ID)
	driveLeaseReleased(t, c.host, c.root)
}

// ---- tests -------------------------------------------------------------------

func TestLocalDriveFullLoopFromParkedRoot(t *testing.T) {
	t.Parallel()
	c := newDriveCase(t)
	c.accept(t, 100, "8080")
	phase, _ := driveQuestionPhase(t, c.host.conn, c.root)
	require.Equal(t, "answered", phase)
	answer := driveAnswer(t, c.host.conn, c.root, c.leaf, c.token, c.seq)
	require.False(t, answer.ConsumedMessageID.Valid)
	require.Empty(t, driveToolMessages(t, c.host.conn, "child"))
	require.Zero(t, c.exec.startCount())
	requireRunnerIdle(t, c.host)

	res, err := DriveLocalRoot(t.Context(), c.host.cli, "owner", "r1", func() int64 { return 120 })
	require.NoError(t, err)
	requireDriveCompleted(t, c, res, "8080")

	before := localDumpStore(t, c.host.conn)
	res2, err := DriveLocalRoot(t.Context(), c.host.cli, "owner", "r1", func() int64 { return 130 })
	require.NoError(t, err)
	require.True(t, res2.Completed)
	require.Zero(t, res2.Returns)
	require.Equal(t, 1, c.exec.startCount())
	require.Len(t, driveToolMessages(t, c.host.conn, "child"), 1)
	require.Len(t, driveToolMessages(t, c.host.conn, "owner"), 1)
	require.Equal(t, before, localDumpStore(t, c.host.conn), "the retry wrote nothing")
}

func TestLocalDriveAnswerBeforeAndAfterEnable(t *testing.T) {
	t.Parallel()
	t.Run("accepted_before_enable", func(t *testing.T) {
		t.Parallel()
		c := newDriveCase(t)
		c.accept(t, 100, "before")
		phase, _ := driveQuestionPhase(t, c.host.conn, c.root)
		require.Equal(t, "answered", phase)
		answer := driveAnswer(t, c.host.conn, c.root, c.leaf, c.token, c.seq)
		require.False(t, answer.ConsumedMessageID.Valid)
		require.Empty(t, driveToolMessages(t, c.host.conn, "child"))
		require.Zero(t, c.exec.startCount())
		res, err := DriveLocalRoot(t.Context(), c.host.cli, "owner", "r1", func() int64 { return 120 })
		require.NoError(t, err)
		requireDriveCompleted(t, c, res, "before")
	})
	t.Run("accepted_after_enable", func(t *testing.T) {
		t.Parallel()
		c := newDriveCase(t)
		res1, err := DriveLocalRoot(t.Context(), c.host.cli, "owner", "r1", func() int64 { return 100 })
		require.NoError(t, err)
		require.Equal(t, portable.GateOpen, res1.Verdict)
		require.True(t, res1.Enabled)
		require.False(t, res1.Completed)
		require.Equal(t, jobbatch.StateRunning, res1.RootState)
		require.Zero(t, res1.Returns)
		require.Zero(t, c.exec.startCount())
		phase, _ := driveQuestionPhase(t, c.host.conn, c.root)
		require.Equal(t, "waiting_for_answer", phase)

		c.accept(t, 110, "after")
		answer := driveAnswer(t, c.host.conn, c.root, c.leaf, c.token, c.seq)
		require.Greater(t, answer.AcceptedAt, int64(0))
		require.False(t, answer.ConsumedMessageID.Valid)
		require.Empty(t, driveToolMessages(t, c.host.conn, "child"))
		require.Zero(t, c.exec.startCount())

		res2, err := DriveLocalRoot(t.Context(), c.host.cli, "owner", "r1", func() int64 { return 120 })
		require.NoError(t, err)
		requireDriveCompleted(t, c, res2, "after")
	})
}

func TestLocalDriveConsumeExactlyOnceAfterCrashBetweenAcceptAndConsume(t *testing.T) {
	t.Parallel()
	c := newDriveCase(t)
	c.accept(t, 100, "8080")
	restore := setLocalAttachTestHook(c.dir, "r1", func(stage string) error {
		if stage == "drive_before_consume" {
			return errLocalDriveCrash
		}
		return nil
	})
	_, err := DriveLocalRoot(t.Context(), c.host.cli, "owner", "r1", func() int64 { return 120 })
	require.ErrorIs(t, err, errLocalDriveCrash)
	restore()
	phase, _ := driveQuestionPhase(t, c.host.conn, c.root)
	require.Equal(t, "answered", phase)
	answer := driveAnswer(t, c.host.conn, c.root, c.leaf, c.token, c.seq)
	require.False(t, answer.ConsumedMessageID.Valid)
	require.Empty(t, driveToolMessages(t, c.host.conn, "child"))
	require.Zero(t, c.exec.startCount())

	// Simulate process death and retry on a NEW host in the same dir.
	require.NoError(t, BatchHostStore(c.host.cli).SimulateCrashForTest())
	host2, exec2 := newDriveTestHost(t, c.dir, "owner")
	attached2, err := AttachLocalRoot(t.Context(), host2.cli, "owner", "r1")
	require.NoError(t, err)
	require.NotNil(t, attached2)
	leaf2 := attached2.Scope.LiveLeaves[0]
	c2 := &driveCase{
		dir: c.dir, host: host2, exec: exec2, owner: "owner", root: "r1", leaf: leaf2.NodeID,
		token: leaf2.QuestionToken, seq: leaf2.QuestionSeq, routeRev: leaf2.RouteRevision,
	}
	res, err := DriveLocalRoot(t.Context(), host2.cli, "owner", "r1", func() int64 { return 120 })
	require.NoError(t, err)
	require.Equal(t, portable.GateOpen, res.Verdict)
	require.True(t, res.Completed)
	require.Equal(t, jobbatch.StateCompleted, res.RootState)
	require.Equal(t, 1, res.Returns)
	starts := exec2.startsCopy()
	require.Len(t, starts, 1)
	require.True(t, starts[0].Resumed)
	require.True(t, starts[0].Consumed)
	require.Zero(t, c.exec.startCount())
	childMsgs := driveToolMessages(t, host2.conn, "child")
	require.Len(t, childMsgs, 1)
	tr, ok := driveFindToolResult(childMsgs[0], "call-1")
	require.True(t, ok)
	require.Equal(t, "8080", tr.Content)
	answer2 := driveAnswer(t, host2.conn, "r1", c2.leaf, c2.token, c2.seq)
	require.True(t, answer2.ConsumedMessageID.Valid)
	require.Equal(t, childMsgs[0].ID, answer2.ConsumedMessageID.String)
	require.Equal(t, 1, driveEventCount(t, host2.conn, "r1", "answer_consumed"))
	driveLeaseReleased(t, host2, "r1")

	res2, err := DriveLocalRoot(t.Context(), host2.cli, "owner", "r1", func() int64 { return 130 })
	require.NoError(t, err)
	require.True(t, res2.Completed)
	require.Zero(t, res2.Returns)
	require.Equal(t, 1, exec2.startCount())
	require.Len(t, driveToolMessages(t, host2.conn, "child"), 1)
	require.Len(t, driveToolMessages(t, host2.conn, "owner"), 1)
	require.Equal(t, 1, driveEventCount(t, host2.conn, "r1", "answer_consumed"))
}

func TestLocalDriveConcurrentCallsOneDispatch(t *testing.T) {
	t.Parallel()
	c := newDriveCase(t)
	c.accept(t, 100, "8080")
	barrier := make(chan struct{})
	type outcome struct {
		res LocalDriveResult
		err error
	}
	results := make(chan outcome, 2)
	for i := 0; i < 2; i++ {
		go func() {
			<-barrier
			res, err := DriveLocalRoot(context.Background(), c.host.cli, "owner", "r1", func() int64 { return 120 })
			results <- outcome{res, err}
		}()
	}
	close(barrier)
	first, second := <-results, <-results
	require.NoError(t, first.err)
	require.NoError(t, second.err)
	require.True(t, first.res.Completed)
	require.True(t, second.res.Completed)
	require.Equal(t, 1, first.res.Returns+second.res.Returns)
	require.Equal(t, 1, c.exec.startCount())
	require.Len(t, driveToolMessages(t, c.host.conn, "child"), 1)
	require.Len(t, driveToolMessages(t, c.host.conn, "owner"), 1)
	require.Equal(t, 1, driveEventCount(t, c.host.conn, "r1", "answer_consumed"))
	driveLeaseReleased(t, c.host, "r1")
}

// ---- LOCAL-Q-D resume operation tests --------------------------------------

// resumeTestCaps is the capable fixture DurableBatchCapabilities of the
// resume tests: the real store, a non-refusing writer list and no-op park /
// consume ports (attach and drive use the host install ports).
type resumeTestCaps struct{ conn *sql.DB }

func (c *resumeTestCaps) DurableStore(context.Context) (*sql.DB, *CapabilityRefusal) {
	return c.conn, nil
}

func (c *resumeTestCaps) CompatibleWriters(context.Context) ([]string, *CapabilityRefusal) {
	return []string{"resume-test"}, nil
}

func (c *resumeTestCaps) ParkRestore(context.Context) (DurableParkRestore, *CapabilityRefusal) {
	return DurableParkRestore{
		Park: childagent.ParkPortFunc(func(context.Context, jobbatch.Event) error { return nil }),
		Consume: func(context.Context, *sql.DB, resume.QuestionRef, string, int64) (resume.ConsumeResult, error) {
			return resume.ConsumeResult{}, nil
		},
	}, nil
}

func (c *resumeTestCaps) LeafBindings(context.Context, jobbatch.Spec) *CapabilityRefusal {
	return nil
}

type resumeCase struct {
	dir      string
	host     *localHost
	exec     *driveFixtureExecutor
	root     string
	leaf     string
	token    int64
	seq      int64
	routeRev int64
	op       resume.RoutePrincipal
}

// resumeSeedOperatorRoute re-addresses the seeded question to THE local
// operator principal (the production durable-local route).
func resumeSeedOperatorRoute(t *testing.T, conn *sql.DB, root, node string) resume.RoutePrincipal {
	t.Helper()
	op, err := LocalOperatorPrincipalChecked()
	require.NoError(t, err)
	hops := `[{"kind":"human","id":"` + op.ID + `","endpoint_kind":"invoking_process"}]`
	_, err = conn.ExecContext(t.Context(),
		`UPDATE batch_questions SET endpoint_kind='invoking_process', endpoint_id=? WHERE root_id=? AND node_id=?`,
		op.ID, root, node)
	require.NoError(t, err)
	_, err = conn.ExecContext(t.Context(),
		`UPDATE batch_question_routes SET principal_kind='human', principal_id=?, assignee_kind='human', assignee_id=?, endpoint_kind='invoking_process', endpoint_id=?, reached_hops_json=? WHERE root_id=? AND node_id=?`,
		op.ID, op.ID, op.ID, hops, root, node)
	require.NoError(t, err)
	return op
}

func newResumeCase(t *testing.T) *resumeCase {
	t.Helper()
	dir := t.TempDir()
	seedConn := openSeedDB(t, dir)
	host, exec := newDriveTestHost(t, dir, "owner")
	role := localRole(t, "coder")
	leafID := seedLocalParkedRoot(t, dir, seedConn, "owner", "child", "r1", "host-old", "runner-old", "", role, localSeedOpts{})
	op := resumeSeedOperatorRoute(t, seedConn, "r1", leafID)
	var token, seq, rev int64
	require.NoError(t, seedConn.QueryRowContext(t.Context(),
		`SELECT logical_token, question_seq, route_revision FROM batch_questions WHERE root_id='r1' AND node_id=?`, leafID).
		Scan(&token, &seq, &rev))
	return &resumeCase{
		dir: dir, host: host, exec: exec, root: "r1", leaf: leafID,
		token: token, seq: seq, routeRev: rev, op: op,
	}
}

// resumeAccept commits one authorized A1 answer from a second connection.
func resumeAccept(t *testing.T, conn *sql.DB, c *resumeCase, acceptedAt int64, text string) {
	t.Helper()
	_, err := resume.Accept(t.Context(), conn, resume.AnswerInput{
		Ref:            resume.QuestionRef{RootID: c.root, NodeID: c.leaf, Token: c.token, Sequence: c.seq},
		Text:           text,
		ActorSessionID: c.op.ID, ActorKind: "human",
		RouteRevision: c.routeRev, AcceptedRevision: 1, AcceptedAt: acceptedAt,
	})
	require.NoError(t, err)
}

func requireResumeReason(t *testing.T, err error, want string) {
	t.Helper()
	var refusal *ResumeRefusal
	if !errors.As(err, &refusal) {
		t.Fatalf("expected *ResumeRefusal, got %v", err)
	}
	require.Equal(t, want, refusal.Reason)
}

func TestResumeLocalRootEndToEndFromHandoff(t *testing.T) {
	t.Parallel()
	c := newResumeCase(t)
	answerConn := openSeedDB(t, c.dir)
	resumeAccept(t, answerConn, c, 100, "8080")
	res, err := ResumeLocalRoot(t.Context(), c.host.cli, c.root, &resumeTestCaps{conn: c.host.conn}, func() int64 { return 120 })
	require.NoError(t, err)
	require.Equal(t, LocalResumeFinished, res.Outcome)
	require.Equal(t, jobbatch.StateCompleted, res.State)
	require.Equal(t, portable.GateOpen, res.Verdict)
	dc := &driveCase{
		dir: c.dir, host: c.host, exec: c.exec, owner: "owner", root: c.root, leaf: c.leaf,
		token: c.token, seq: c.seq, routeRev: c.routeRev,
	}
	requireDriveCompleted(t, dc, LocalDriveResult{
		Verdict: res.Verdict, Enabled: true, Completed: true, RootState: res.State, Returns: res.Returns,
	}, "8080")
	states := map[string]string{}
	for _, n := range res.Nodes {
		states[n.NodeID] = n.State
	}
	require.Equal(t, "completed", states[c.root])
	require.Equal(t, "completed", states[c.leaf])

	// A second resume is a typed refusal and writes nothing.
	base := localDumpStore(t, c.host.conn)
	_, err = ResumeLocalRoot(t.Context(), c.host.cli, c.root, &resumeTestCaps{conn: c.host.conn}, func() int64 { return 130 })
	requireResumeReason(t, err, ResumeReasonFinished)
	require.Equal(t, base, localDumpStore(t, c.host.conn), "the second resume wrote nothing")
	require.Equal(t, 1, c.exec.startCount(), "the second resume dispatched nothing")
}

func TestResumeLocalRootPausedAgainReturnsQuestionData(t *testing.T) {
	t.Parallel()
	c := newResumeCase(t)
	res, err := ResumeLocalRoot(t.Context(), c.host.cli, c.root, &resumeTestCaps{conn: c.host.conn}, func() int64 { return 120 })
	require.NoError(t, err)
	require.Equal(t, LocalResumePaused, res.Outcome)
	require.Equal(t, jobbatch.StateRunning, res.State)
	require.Equal(t, portable.GateOpen, res.Verdict)
	require.Zero(t, c.exec.startCount())
	require.Len(t, res.Questions, 1)
	q := res.Questions[0]
	require.Equal(t, c.root, q.RootID)
	require.Equal(t, c.leaf, q.NodeID)
	require.True(t, q.Actionable)
	require.Equal(t, "which port?", q.QuestionText)
	require.Equal(t, fmt.Sprintf("%d", c.token), q.Token)
	require.Equal(t, fmt.Sprintf("%d", c.seq), q.Sequence)
}

// Fails if ResumeLocalRoot stops reporting the unused answers.
func TestResumeLocalRootAnswerPastResumeByIsKeptAndReported(t *testing.T) {
	t.Parallel()
	c := newResumeCase(t)
	answerConn := openSeedDB(t, c.dir)
	resumeAccept(t, answerConn, c, 100, "8080")
	res, err := ResumeLocalRoot(t.Context(), c.host.cli, c.root, &resumeTestCaps{conn: c.host.conn}, func() int64 { return 100 + resume.ResumeWindowSeconds })
	require.NoError(t, err)
	require.Equal(t, LocalResumeFinished, res.Outcome)
	require.Equal(t, jobbatch.StateFailed, res.State)
	require.Equal(t, []string{c.leaf}, res.UnusedAnswers)
	require.Zero(t, c.exec.startCount())
	phase, reason := driveQuestionPhase(t, c.host.conn, c.root)
	require.Equal(t, "answered", phase)
	require.Equal(t, "resume_unavailable", reason)
	require.Equal(t, 1, driveEventCount(t, c.host.conn, c.root, "resume_unavailable"))
	require.Equal(t, "8080", driveAnswer(t, c.host.conn, c.root, c.leaf, c.token, c.seq).AnswerText)
}

func TestResumeLocalRootRefusalsWriteNothing(t *testing.T) {
	t.Parallel()
	runResume := func(t *testing.T, c *resumeCase, target string) error {
		t.Helper()
		_, err := ResumeLocalRoot(t.Context(), c.host.cli, target, &resumeTestCaps{conn: c.host.conn}, func() int64 { return 120 })
		return err
	}
	t.Run("unknown_root", func(t *testing.T) {
		t.Parallel()
		c := newResumeCase(t)
		before := localDumpStore(t, c.host.conn)
		requireResumeReason(t, runResume(t, c, "no-such-root"), ResumeReasonUnknownRoot)
		require.Equal(t, before, localDumpStore(t, c.host.conn), "refusal wrote nothing")
	})
	t.Run("not_root", func(t *testing.T) {
		t.Parallel()
		c := newResumeCase(t)
		before := localDumpStore(t, c.host.conn)
		requireResumeReason(t, runResume(t, c, c.leaf), ResumeReasonNotRoot)
		require.Equal(t, before, localDumpStore(t, c.host.conn), "refusal wrote nothing")
	})
	t.Run("legacy_not_resumable", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		seedConn := openSeedDB(t, dir)
		host, _ := newDriveTestHost(t, dir, "owner")
		role := localRole(t, "coder")
		seedLocalParkedRoot(t, dir, seedConn, "owner", "child", "r1", "host-old", "runner-old", "", role, localSeedOpts{skipProfile: true, noHandoff: true})
		before := localDumpStore(t, host.conn)
		_, err := ResumeLocalRoot(t.Context(), host.cli, "r1", &resumeTestCaps{conn: host.conn}, func() int64 { return 120 })
		requireResumeReason(t, err, ResumeReasonNotResumable)
		require.Equal(t, before, localDumpStore(t, host.conn), "refusal wrote nothing")
	})
	t.Run("foreign_owner", func(t *testing.T) {
		t.Parallel()
		c := newResumeCase(t)
		_, err := c.host.conn.ExecContext(t.Context(),
			`UPDATE batch_local_question_profiles SET principal_id='deadbeef' WHERE root_id='r1'`)
		require.NoError(t, err)
		before := localDumpStore(t, c.host.conn)
		requireResumeReason(t, runResume(t, c, c.root), ResumeReasonPrincipalMismatch)
		require.Equal(t, before, localDumpStore(t, c.host.conn), "refusal wrote nothing")
	})
	t.Run("scope_mismatch", func(t *testing.T) {
		t.Parallel()
		c := newResumeCase(t)
		_, err := c.host.conn.ExecContext(t.Context(),
			`UPDATE batch_local_question_profiles SET scope_key='deadbeef' WHERE root_id='r1'`)
		require.NoError(t, err)
		before := localDumpStore(t, c.host.conn)
		requireResumeReason(t, runResume(t, c, c.root), ResumeReasonScopeMismatch)
		require.Equal(t, before, localDumpStore(t, c.host.conn), "refusal wrote nothing")
	})
	t.Run("no_handoff_record", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		seedConn := openSeedDB(t, dir)
		host, _ := newDriveTestHost(t, dir, "owner")
		role := localRole(t, "coder")
		seedLocalParkedRoot(t, dir, seedConn, "owner", "child", "r1", "host-old", "runner-old", "", role, localSeedOpts{noHandoff: true})
		before := localDumpStore(t, host.conn)
		_, err := ResumeLocalRoot(t.Context(), host.cli, "r1", &resumeTestCaps{conn: host.conn}, func() int64 { return 120 })
		requireResumeReason(t, err, ResumeReasonNotHandedOff)
		require.Equal(t, before, localDumpStore(t, host.conn), "refusal wrote nothing")
	})
	t.Run("already_driven_by_live_process", func(t *testing.T) {
		t.Parallel()
		c := newResumeCase(t)
		_, err := c.host.conn.ExecContext(t.Context(),
			`UPDATE batch_adoptions SET claim_host_id = ? WHERE root_id='r1'`, c.host.hostStore.HostID())
		require.NoError(t, err)
		before := localDumpStore(t, c.host.conn)
		requireResumeReason(t, runResume(t, c, c.root), ResumeReasonAlreadyDriven)
		require.Equal(t, before, localDumpStore(t, c.host.conn), "refusal wrote nothing")
	})
	t.Run("host_self_rule", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		seedConn := openSeedDB(t, dir)
		host, exec := newDriveTestHost(t, dir, "owner")
		_, runnerID := host.install.BatchIdentity()
		role := localRole(t, "coder")
		seedLocalParkedRoot(t, dir, seedConn, "owner", "child", "r1", host.hostStore.HostID(), runnerID, "", role, localSeedOpts{})
		before := localDumpStore(t, host.conn)
		_, err := ResumeLocalRoot(t.Context(), host.cli, "r1", &resumeTestCaps{conn: host.conn}, func() int64 { return 120 })
		requireResumeReason(t, err, ResumeReasonHostSelf)
		require.Equal(t, before, localDumpStore(t, host.conn), "refusal wrote nothing")
		require.Zero(t, exec.startCount())
	})
}

func TestResumeLocalRootParkCapabilityOffWritesNothing(t *testing.T) {
	t.Parallel()
	c := newResumeCase(t)
	before := localDumpStore(t, c.host.conn)
	_, err := ResumeLocalRoot(t.Context(), c.host.cli, c.root, nil, func() int64 { return 120 })
	requireResumeReason(t, err, CapsReasonParkUnavailable)
	require.Equal(t, before, localDumpStore(t, c.host.conn), "refusal wrote nothing")
	_, err = ResumeLocalRoot(t.Context(), c.host.cli, c.root, ProductionDurableCapabilities, func() int64 { return 120 })
	requireResumeReason(t, err, CapsReasonParkUnavailable)
	require.Equal(t, before, localDumpStore(t, c.host.conn), "refusal wrote nothing")
	require.Zero(t, c.exec.startCount())
}
