package sessionbatch

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/db/dbtest"
	"github.com/PHPCraftdream/rush/internal/store/db/storepath"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

func TestR9ControlNestedLifecycleTwoStores(t *testing.T) {
	for _, state := range []string{"pending", "cancelling"} {
		t.Run(state, func(t *testing.T) {
			a, b, conn, _, ctx := r9Stores(t)
			spec := batchStoreTestReservation()
			nested := spec.Root
			nested.Children = []BatchReservationNode{batchStoreTestTask(), batchStoreTestTask()}
			nested.Values.State = state
			spec.Root.Children = []BatchReservationNode{nested, batchStoreTestTask()}
			res, err := a.Reserve(ctx, spec)
			require.NoError(t, err)
			root := res.Snapshot.Root.RootID
			node := root + ".1.1"
			_, err = conn.ExecContext(ctx, "UPDATE batch_nodes SET state=? WHERE node_id=?", state, node)
			require.NoError(t, err)
			before, err := a.Read(ctx, "owner", root)
			require.NoError(t, err)
			target := BatchControlTarget{"owner", "host", root, node}
			alive := func(string) (sessionhosts.HostLockStatus, error) { return sessionhosts.HostStatusAlive, nil }
			request, err := b.BatchRequestStop(ctx, target, alive)
			require.NoError(t, err)
			calls := 0
			pump := NewBatchControlPump(a, "host", func(ctx context.Context, r db.BatchControlRequest) (BatchControlAccepted, error) {
				calls++
				require.Equal(t, node, r.NodeID)
				require.Equal(t, root, r.RootID)
				// Callback uses the same writer: a held pump tx would deadlock here.
				update := batchStoreTestUpdate(node, "cancelling")
				update.Cause = "stop"
				e := a.Project(ctx, BatchProjection{Host: "host", Sequence: 2, Roots: []BatchRootProjection{{Owner: "owner", Root: root, Updates: []db.ProjectBatchNodeParams{update}}}})
				return BatchControlAccepted{Code: "accepted", Sequence: 2}, e
			})
			var wg sync.WaitGroup
			errs := make([]error, 4)
			counts := make([]int, 4)
			for i := range 4 {
				wg.Add(1)
				go func() { defer wg.Done(); counts[i], errs[i] = pump.Pump(ctx, "owner", root) }()
			}
			wg.Wait()
			total := 0
			for i := range 4 {
				require.NoError(t, errs[i])
				total += counts[i]
			}
			require.Equal(t, 1, total)
			require.Equal(t, 1, calls)
			answer, err := b.BatchWaitControl(ctx, target, request.RequestID)
			require.NoError(t, err)
			require.Equal(t, "answered", answer.Status)
			require.Equal(t, "accepted", answer.AnswerCode)
			require.EqualValues(t, 2, answer.AnswerSequence.Int64)
			after, err := b.Read(ctx, "owner", root)
			require.NoError(t, err)
			for i, n := range after.Nodes {
				if n.NodeID == root || n.NodeID == node {
					continue
				}
				require.Equal(t, before.Nodes[i], n)
			}
			for _, n := range after.Nodes {
				require.True(t, batchStateLive(n.State))
				require.Zero(t, n.NoticeSelected)
			}
			replacement := NewBatchControlPump(b, "host", func(context.Context, db.BatchControlRequest) (BatchControlAccepted, error) {
				t.Fatal("answered redelivery")
				return BatchControlAccepted{}, nil
			})
			count, err := replacement.Pump(ctx, "owner", root)
			require.NoError(t, err)
			require.Zero(t, count)
		})
	}
}

func TestR9ControlRejectionsNoPersistence(t *testing.T) {
	a, _, conn, dir, ctx := r9Stores(t)
	snap := batchStoreTestReserve(t, a, ctx)
	target := BatchControlTarget{"owner", "host", snap.Root.RootID, snap.Nodes[1].NodeID}
	alive := func(string) (sessionhosts.HostLockStatus, error) { return sessionhosts.HostStatusAlive, nil }
	for _, tc := range []struct {
		name   string
		target BatchControlTarget
		want   error
	}{
		{"stale", BatchControlTarget{"owner", "host", "old", target.Node}, ErrBatchControlStale},
		{"wrong-owner", BatchControlTarget{"other", "host", target.Root, target.Node}, ErrBatchControlStale},
		{"wrong-host", BatchControlTarget{"owner", "foreign", target.Root, target.Node}, ErrBatchControlHostMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, e := a.BatchRequestStop(ctx, tc.target, alive)
			require.ErrorIs(t, e, tc.want)
			require.Empty(t, r.RequestID)
		})
	}
	_, err := a.BatchRequestStop(ctx, target, func(string) (sessionhosts.HostLockStatus, error) { return sessionhosts.HostStatusUnknown, nil })
	require.ErrorIs(t, err, ErrBatchControlUnknownHost)
	_, err = a.BatchRequestStop(ctx, target, BatchSharedHostProbe(dir))
	require.ErrorIs(t, err, ErrBatchControlStale)
	// Unannounced dead root was deleted, not callback-cancelled.
	_, err = a.Read(ctx, "owner", target.Root)
	require.ErrorIs(t, err, sql.ErrNoRows)
	snap = batchStoreTestReserve(t, a, ctx)
	target.Root, target.Node = snap.Root.RootID, snap.Nodes[1].NodeID
	_, err = conn.ExecContext(ctx, "UPDATE batch_nodes SET state='completed' WHERE node_id=?", target.Node)
	require.NoError(t, err)
	_, err = a.BatchRequestStop(ctx, target, alive)
	require.ErrorIs(t, err, ErrBatchControlTerminal)
	var count int
	require.NoError(t, conn.QueryRowContext(ctx, "SELECT count(*) FROM batch_control_requests").Scan(&count))
	require.Zero(t, count)
	pump := NewBatchControlPump(a, "foreign", func(context.Context, db.BatchControlRequest) (BatchControlAccepted, error) {
		t.Fatal("nonowner callback")
		return BatchControlAccepted{}, nil
	})
	_, err = pump.Pump(ctx, "owner", target.Root)
	require.ErrorIs(t, err, ErrBatchControlHostMismatch)
}

func TestR9ControlWaitTimeoutAndCommitProof(t *testing.T) {
	a, b, _, _, ctx := r9Stores(t)
	snap := batchStoreTestReserve(t, a, ctx)
	target := BatchControlTarget{"owner", "host", snap.Root.RootID, snap.Nodes[1].NodeID}
	r, err := b.BatchRequestStop(ctx, target, func(string) (sessionhosts.HostLockStatus, error) { return sessionhosts.HostStatusAlive, nil })
	require.NoError(t, err)
	wait, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	_, err = b.BatchWaitControl(wait, target, r.RequestID)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	pump := NewBatchControlPump(a, "host", func(context.Context, db.BatchControlRequest) (BatchControlAccepted, error) {
		return BatchControlAccepted{Code: "accepted"}, nil
	})
	_, err = pump.Pump(ctx, "owner", target.Root)
	require.ErrorIs(t, err, session.ErrBatchProjectionConflict)
	got, err := a.BatchReadControl(ctx, target, r.RequestID)
	require.NoError(t, err)
	require.Equal(t, r, got)
}

// ---- exact-frame resume lanes (childrq, store side) ----

type childResumeFx struct {
	a, b            *BatchStore
	conn            *sql.DB
	messages        message.Service
	ctx             context.Context
	root, node, dir string
	token           int64
	ref             resume.QuestionRef
}

func newChildResumeFx(t *testing.T, extraNode bool) *childResumeFx {
	t.Helper()
	fx := &childResumeFx{}
	fx.a, _, fx.conn, fx.dir, fx.ctx = r9Stores(t)
	// The racing writer uses the same immediate-txlock writer DSN the resume
	// CAS fixture uses: busy_timeout queues it behind the first commit, so
	// the loser is classified by the receipt protocol instead of failing on
	// a deferred-to-write lock upgrade (SQLITE_BUSY).
	b, err := sql.Open("sqlite", dbtest.DSN(storepath.StoreV1Path(fx.dir))+
		"&_pragma=busy_timeout(10000)&_txlock=immediate&_pragma=foreign_keys(ON)")
	require.NoError(t, err)
	b.SetMaxOpenConns(1)
	t.Cleanup(func() { require.NoError(t, b.Close()) })
	fx.b = NewBatchStore(b)
	require.NoError(t, seedSession(fx.ctx, db.New(fx.conn), "child-q"))
	children := []BatchReservationNode{{Values: db.ReserveBatchNodeParams{
		Kind: "task", TaskKind: batchStoreTestString("agent"), State: "running", ControlState: "none", Token: 1,
		ChildSessionID: sql.NullString{String: "child-q", Valid: true},
	}}}
	if extraNode {
		children = append(children, BatchReservationNode{Values: db.ReserveBatchNodeParams{
			Kind: "task", TaskKind: batchStoreTestString("agent"), State: "running", ControlState: "none", Token: 1,
			ChildSessionID: sql.NullString{String: "child-q", Valid: true},
		}})
	}
	res, err := fx.a.Reserve(fx.ctx, BatchReservation{
		Owner: "owner", Host: "host", RunnerID: "runner", ToolCallID: "call", InputHash: "hash", Sequence: 1,
		Root: BatchReservationNode{Values: db.ReserveBatchNodeParams{
			Kind: "batch", Mode: batchStoreTestString("parallel"), State: "running", ControlState: "none",
		}, Children: children},
	})
	require.NoError(t, err)
	fx.root = res.Snapshot.Root.RootID
	fx.node = res.Snapshot.Nodes[1].NodeID
	require.NoError(t, fx.conn.QueryRowContext(fx.ctx,
		"SELECT token FROM batch_nodes WHERE node_id=?", fx.node).Scan(&fx.token))
	fx.messages = message.NewService(db.New(fx.conn))
	return fx
}

// publishExact asks one exact-frame question on fx.node and returns its ref.
func (fx *childResumeFx) publishExact(t *testing.T, node, callID string, sequence int64) resume.QuestionRef {
	t.Helper()
	fx.ref = exactQuestionAsk(t, fx.a, fx.conn, fx.ctx, "owner", fx.root, node, "child-q", callID, fx.token, sequence, 1)
	return fx.ref
}

func exactQuestionAsk(t *testing.T, s *BatchStore, conn *sql.DB, ctx context.Context,
	owner, root, node, child, callID string, token, sequence int64, depth int,
) resume.QuestionRef {
	t.Helper()
	ask := exactQuestionAskFrame(t, conn, ctx, owner, root, node, child, callID, token)
	marker := fmt.Sprintf("[batch-question node=%s token=%d sequence=%d depth=%d child=%s]\n", node, token, sequence, depth, child)
	text := marker + "SUB-AGENT QUESTION: Which port?\nAnswer with inject_agent."
	require.NoError(t, s.BatchPublishQuestion(ctx, owner, node, token, marker, text, ask))
	var storedSequence int64
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT question_seq FROM batch_questions WHERE node_id=? AND tool_call_id=?", node, callID).Scan(&storedSequence))
	require.Equal(t, sequence, storedSequence, "the published ref sequence must equal the requested marker sequence")
	return resume.QuestionRef{RootID: root, NodeID: node, Token: token, Sequence: storedSequence}
}

func exactQuestionAskFrame(t *testing.T, conn *sql.DB, ctx context.Context,
	owner, root, node, child, callID string, token int64,
) resume.Ask {
	t.Helper()
	assistantMessageID := "assistant-" + callID
	parts := `[{"type":"tool_call","data":{"id":"` + callID +
		`","name":"question","input":"{}","provider_executed":false,"finished":true}}]`
	_, err := db.New(conn).CreateMessage(ctx, db.CreateMessageParams{
		ID: assistantMessageID, SessionID: child, Role: "assistant", Parts: parts,
	})
	require.NoError(t, err)
	return resume.Ask{
		RootID: root, NodeID: node, OwnerSessionID: owner, Token: token, AttemptOrdinal: 1,
		ChildSessionID: child, AssistantMessageID: assistantMessageID, ToolCallID: callID,
		CallPosition: 0, QuestionText: "Which port?", RouteRevision: 1,
		RoutePrincipalKind: "human", RoutePrincipalID: "answerer", RouteReason: "initial",
		CreatedAt: 100,
	}
}

func childResumeAccept(t *testing.T, conn *sql.DB, ctx context.Context, ref resume.QuestionRef, text string) {
	t.Helper()
	_, err := resume.Accept(ctx, conn, resume.AnswerInput{
		Ref: ref, Text: text, ActorSessionID: "answerer", ActorKind: "human",
		RouteRevision: 1, AcceptedRevision: 1, AcceptedAt: 200,
	})
	require.NoError(t, err)
}

func childResumeJunkParams() message.CreateMessageParams {
	// Caller-supplied identity is deliberately WRONG: the store must build
	// the exact tool-call ToolResult from the stored bytes instead.
	return message.CreateMessageParams{Role: message.Tool, Parts: []message.ContentPart{
		message.ToolResult{ToolCallID: "WRONG", Content: "JUNK TEXT"},
	}}
}

func childResumeToolMessages(t *testing.T, conn *sql.DB, ctx context.Context, child string) []message.Message {
	t.Helper()
	rows, err := conn.QueryContext(ctx,
		`SELECT id FROM messages WHERE session_id=? AND role='tool' ORDER BY id`, child)
	require.NoError(t, err)
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		require.NoError(t, rows.Scan(&id))
		ids = append(ids, id)
	}
	require.NoError(t, rows.Err())
	out := make([]message.Message, 0, len(ids))
	for _, id := range ids {
		msg, err := fxGetMessage(t, conn, ctx, child, id)
		require.NoError(t, err)
		out = append(out, msg)
	}
	return out
}

func fxGetMessage(t *testing.T, conn *sql.DB, ctx context.Context, sessionID, id string) (message.Message, error) {
	t.Helper()
	svc := message.NewService(db.New(conn))
	return svc.Get(ctx, sessionID, id)
}

// TestBatchPublishQuestionExactAtomicRollback: the exact-frame publish
// commits marker + ask frame together. A conflicting ask for an already
// published call fails after the marker insert WITHOUT writing anything, and
// a refused ask (node already has an open question) rolls the fresh marker
// insert back with it.
func TestBatchPublishQuestionExactAtomicRollback(t *testing.T) {
	fx := newChildResumeFx(t, false)
	ref := fx.publishExact(t, fx.node, "call-1", 1)

	count := func(query string, args ...any) int {
		t.Helper()
		var n int
		require.NoError(t, fx.conn.QueryRowContext(fx.ctx, query, args...).Scan(&n))
		return n
	}
	notices := count(`SELECT count(*) FROM session_notices WHERE owner='owner' AND kind='child_question'`)
	questions := count("SELECT count(*) FROM batch_questions")
	require.Equal(t, 1, notices, "the successful exact publish committed its marker")
	require.Equal(t, 1, questions, "the successful exact publish committed its question")

	// A marker of this node may not carry the ask of ANOTHER node: refused, nothing written.
	foreign := resume.Ask{
		RootID: fx.root, NodeID: fx.node + ".other", OwnerSessionID: "owner", Token: fx.token, AttemptOrdinal: 1,
		ChildSessionID: "child-q", AssistantMessageID: "assistant-call-1", ToolCallID: "call-1", QuestionText: "Foreign?", RouteRevision: 1,
		RoutePrincipalKind: "human", RoutePrincipalID: "answerer", RouteReason: "initial", CreatedAt: 100,
	}
	markerF := fmt.Sprintf("[batch-question node=%s token=%d sequence=%d depth=%d child=%s]\n", fx.node, fx.token, 4, 1, "child-q")
	require.Error(t, fx.a.BatchPublishQuestion(fx.ctx, "owner", fx.node, fx.token, markerF, markerF+"body", foreign))
	require.Equal(t, notices, count(`SELECT count(*) FROM session_notices WHERE owner='owner' AND kind='child_question'`))
	require.Equal(t, questions, count("SELECT count(*) FROM batch_questions"))

	// Conflicting body for the same call: PublishTx refuses and NOTHING new
	// is written (no second marker for the same call, no new question).
	conflict := resume.Ask{
		RootID: fx.root, NodeID: fx.node, OwnerSessionID: "owner", Token: fx.token, AttemptOrdinal: 1,
		ChildSessionID: "child-q", AssistantMessageID: "assistant-call-1", ToolCallID: "call-1",
		CallPosition: 0, QuestionText: "Which HOST instead?", RouteRevision: 1,
		RoutePrincipalKind: "human", RoutePrincipalID: "answerer", RouteReason: "initial",
		CreatedAt: 100,
	}
	marker2 := fmt.Sprintf("[batch-question node=%s token=%d sequence=%d depth=%d child=%s]\n", fx.node, fx.token, 2, 1, "child-q")
	require.ErrorIs(t, fx.a.BatchPublishQuestion(fx.ctx, "owner", fx.node, fx.token, marker2,
		marker2+"body", conflict), resume.ErrConflict)
	require.Equal(t, notices, count(`SELECT count(*) FROM session_notices WHERE owner='owner' AND kind='child_question'`),
		"conflicting exact publish must roll the marker back")
	require.Equal(t, questions, count("SELECT count(*) FROM batch_questions"))

	// Refused ask (open question on the node) after a FRESH marker insert:
	// the marker rolls back with the refused question.
	second := conflict
	second.AssistantMessageID = "assistant-call-9"
	second.ToolCallID = "call-9"
	second.QuestionText = "Second?"
	marker3 := fmt.Sprintf("[batch-question node=%s token=%d sequence=%d depth=%d child=%s]\n", fx.node, fx.token, 3, 1, "child-q")
	_, err := fx.conn.ExecContext(fx.ctx, `INSERT INTO messages (id, session_id, role, parts, created_at, updated_at)
VALUES ('assistant-call-9','child-q','assistant','[{"type":"tool_call","data":{"id":"call-9","name":"question","input":"{}","provider_executed":false,"finished":true}}]',1,1)`)
	require.NoError(t, err)
	require.ErrorIs(t, fx.a.BatchPublishQuestion(fx.ctx, "owner", fx.node, fx.token, marker3,
		marker3+"body", second), resume.ErrOpenQuestion)
	require.Equal(t, notices, count(`SELECT count(*) FROM session_notices WHERE owner='owner' AND kind='child_question'`),
		"refused exact publish must roll the fresh marker insert back")
	require.Equal(t, questions, count("SELECT count(*) FROM batch_questions"))
	require.Equal(t, ref, fx.ref)
}

func TestBatchResolveChildQuestionsCancelsUnansweredExactQuestion(t *testing.T) {
	fx := newChildResumeFx(t, false)
	ref := fx.publishExact(t, fx.node, "call-cancel", 1)
	closed, err := fx.a.BatchResolveChildQuestions(fx.ctx, "owner", fx.node, "child-q", fx.token, ref.Sequence)
	require.NoError(t, err)
	require.EqualValues(t, 1, closed)
	question, err := db.New(fx.conn).GetBatchQuestion(fx.ctx, db.GetBatchQuestionParams{
		RootID: fx.root, NodeID: fx.node, LogicalToken: fx.token, QuestionSeq: ref.Sequence,
	})
	require.NoError(t, err)
	require.Equal(t, resume.PhaseCancelled, question.Phase)
	require.Equal(t, "child_turn_finished", question.DispositionReason)
	var delivery string
	var wake int64
	require.NoError(t, fx.conn.QueryRowContext(fx.ctx,
		`SELECT delivery, wake FROM session_notices WHERE owner='owner' AND kind='child_question'`).Scan(&delivery, &wake))
	require.Equal(t, "void", delivery)
	require.Zero(t, wake)
	debt, err := db.New(fx.conn).CountBatchQuestionsWithDebt(fx.ctx, fx.root)
	require.NoError(t, err)
	require.Zero(t, debt, "an unanswered exact question has no active debt after cancellation")
}

func TestBatchResolveChildQuestionsLeavesNewerExactQuestionOpen(t *testing.T) {
	fx := newChildResumeFx(t, false)
	first := fx.publishExact(t, fx.node, "call-first", 1)
	closed, err := fx.a.BatchResolveChildQuestions(fx.ctx, "owner", fx.node, "child-q", fx.token, first.Sequence)
	require.NoError(t, err)
	require.EqualValues(t, 1, closed)

	second := exactQuestionAsk(t, fx.a, fx.conn, fx.ctx, "owner", fx.root, fx.node, "child-q", "call-second", fx.token, 2, 1)
	closed, err = fx.a.BatchResolveChildQuestions(fx.ctx, "owner", fx.node, "child-q", fx.token, first.Sequence)
	require.NoError(t, err)
	require.Zero(t, closed, "resolving Q1 must not close a newer Q2")
	question, err := db.New(fx.conn).GetBatchQuestion(fx.ctx, db.GetBatchQuestionParams{
		RootID: fx.root, NodeID: fx.node, LogicalToken: fx.token, QuestionSeq: second.Sequence,
	})
	require.NoError(t, err)
	require.Equal(t, resume.PhaseWaiting, question.Phase)
	var delivery string
	var wake int64
	require.NoError(t, fx.conn.QueryRowContext(fx.ctx,
		`SELECT delivery, wake FROM session_notices WHERE owner='owner' AND kind='child_question' AND substr(text, 1, length(?)) = ?`,
		fmt.Sprintf("[batch-question node=%s token=%d sequence=2 depth=1 child=child-q]\n", fx.node, fx.token),
		fmt.Sprintf("[batch-question node=%s token=%d sequence=2 depth=1 child=child-q]\n", fx.node, fx.token)).Scan(&delivery, &wake))
	require.Equal(t, "pending", delivery)
	require.EqualValues(t, 1, wake)
}

// TestBatchPublishQuestionExactMarkerSequenceFence pins the durable Q assigned
// by PublishTx to all four marker identity fields. Any mismatch rolls back the
// notice, attempt row and question, leaving the same candidate available.
func TestBatchPublishQuestionExactMarkerSequenceFence(t *testing.T) {
	for _, tc := range []struct {
		name      string
		badMarker func(node, child string, token int64) string
	}{
		{"sequence", func(node, child string, token int64) string {
			return fmt.Sprintf("[batch-question node=%s token=%d sequence=2 depth=1 child=%s]\n", node, token, child)
		}},
		{"node", func(node, child string, token int64) string {
			return fmt.Sprintf("[batch-question node=%s.other token=%d sequence=1 depth=1 child=%s]\n", node, token, child)
		}},
		{"token", func(node, child string, token int64) string {
			return fmt.Sprintf("[batch-question node=%s token=%d sequence=1 depth=1 child=%s]\n", node, token+1, child)
		}},
		{"child", func(node, child string, token int64) string {
			return fmt.Sprintf("[batch-question node=%s token=%d sequence=1 depth=1 child=%s.other]\n", node, token, child)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := newChildResumeFx(t, false)
			bad := tc.badMarker(fx.node, "child-q", fx.token)
			_, err := fx.conn.ExecContext(fx.ctx, `INSERT INTO messages (id, session_id, role, parts, created_at, updated_at)
VALUES ('assistant-mismatch','child-q','assistant','[{"type":"tool_call","data":{"id":"mismatch","name":"question","input":"{}","provider_executed":false,"finished":true}}]',1,1)`)
			require.NoError(t, err)
			ask := resume.Ask{
				RootID: fx.root, NodeID: fx.node, OwnerSessionID: "owner", Token: fx.token, AttemptOrdinal: 1,
				ChildSessionID: "child-q", AssistantMessageID: "assistant-mismatch", ToolCallID: "mismatch",
				CallPosition: 0, QuestionText: "Which port?", RouteRevision: 1,
				RoutePrincipalKind: "human", RoutePrincipalID: "answerer", RouteReason: "initial", CreatedAt: 100,
			}
			err = fx.a.BatchPublishQuestion(fx.ctx, "owner", fx.node, fx.token, bad, bad+"SUB-AGENT QUESTION: Which port?\nAnswer with inject_agent.", ask)
			// Only the sequence mismatch can be observed after PublishTx; the
			// marker node/token/child fences fire pre-write as caller-tuple
			// mismatches against the marker header.
			switch tc.name {
			case "sequence":
				var mismatch *BatchQuestionMarkerMismatchError
				require.ErrorAs(t, err, &mismatch)
				require.ErrorIs(t, err, ErrBatchQuestionMarkerMismatch)
				require.EqualValues(t, 1, mismatch.PublishedSequence)
				require.Equal(t, fx.node, mismatch.Node)
				require.EqualValues(t, fx.token, mismatch.Token)
				require.EqualValues(t, 2, mismatch.MarkerSeq)
			default:
				var cm *BatchQuestionCallerMismatchError
				require.ErrorAs(t, err, &cm)
				require.ErrorIs(t, err, ErrBatchQuestionMarkerMismatch)
				var wantField, wantMarker string
				var wantMarkerToken int64
				switch tc.name {
				case "node":
					wantField, wantMarker = "marker_node", fx.node+".other"
				case "token":
					wantField, wantMarkerToken = "marker_token", fx.token+1
				case "child":
					wantField, wantMarker = "marker_child", "child-q.other"
				}
				require.Equal(t, wantField, cm.Field)
				switch tc.name {
				case "token":
					require.EqualValues(t, wantMarkerToken, cm.MarkerToken)
				case "child":
					require.Equal(t, wantMarker, cm.MarkerChild)
				default:
					require.Equal(t, wantMarker, cm.MarkerNode)
				}
			}
			var notices, questions, attempts int
			require.NoError(t, fx.conn.QueryRowContext(fx.ctx, "SELECT count(*) FROM session_notices WHERE owner='owner' AND kind='child_question'").Scan(&notices))
			require.NoError(t, fx.conn.QueryRowContext(fx.ctx, "SELECT count(*) FROM batch_questions").Scan(&questions))
			require.NoError(t, fx.conn.QueryRowContext(fx.ctx, "SELECT count(*) FROM batch_resume_attempts").Scan(&attempts))
			require.Zero(t, notices)
			require.Zero(t, questions)
			require.Zero(t, attempts)
			candidate, err := fx.a.BatchNextQuestionSequence(fx.ctx, "owner", fx.root, fx.node, fx.token, 1, "child-q")
			require.NoError(t, err)
			require.EqualValues(t, 1, candidate, "failed publication cannot consume the persisted sequence")
			correct := fmt.Sprintf("[batch-question node=%s token=%d sequence=%d depth=1 child=child-q]\n", fx.node, fx.token, candidate)
			_, err = fx.conn.ExecContext(fx.ctx, `INSERT INTO messages (id, session_id, role, parts, created_at, updated_at)
VALUES ('assistant-mismatch-retry','child-q','assistant','[{"type":"tool_call","data":{"id":"mismatch-retry","name":"question","input":"{}","provider_executed":false,"finished":true}}]',1,1)`)
			require.NoError(t, err)
			ask.AssistantMessageID = "assistant-mismatch-retry"
			ask.ToolCallID = "mismatch-retry"
			require.NoError(t, fx.a.BatchPublishQuestion(fx.ctx, "owner", fx.node, fx.token, correct, correct+"SUB-AGENT QUESTION: Which port?\nAnswer with inject_agent.", ask))
			var sequence int64
			require.NoError(t, fx.conn.QueryRowContext(fx.ctx, "SELECT question_seq FROM batch_questions WHERE node_id=?", fx.node).Scan(&sequence))
			require.EqualValues(t, 1, sequence)
		})
	}
}

func TestBatchPublishQuestionExactCallerIdentity(t *testing.T) {
	for _, tc := range []struct {
		name      string
		wantField string
		badMarker func(node string, token int64) string
		mutateAsk func(ask resume.Ask) resume.Ask
	}{
		{"marker-node", "marker_node", func(node string, token int64) string {
			return fmt.Sprintf("[batch-question node=%s.other token=%d sequence=1 depth=1 child=child-q]\n", node, token)
		}, nil},
		{"marker-token", "marker_token", func(node string, token int64) string {
			return fmt.Sprintf("[batch-question node=%s token=%d sequence=1 depth=1 child=child-q]\n", node, token+1)
		}, nil},
		{"ask-node", "ask_node", func(node string, token int64) string {
			return fmt.Sprintf("[batch-question node=%s token=%d sequence=1 depth=1 child=child-q]\n", node, token)
		}, func(ask resume.Ask) resume.Ask { ask.NodeID = ask.NodeID + ".other"; return ask }},
		{"ask-token", "ask_token", func(node string, token int64) string {
			return fmt.Sprintf("[batch-question node=%s token=%d sequence=1 depth=1 child=child-q]\n", node, token)
		}, func(ask resume.Ask) resume.Ask { ask.Token = ask.Token + 1; return ask }},
		{"ask-owner", "ask_owner", func(node string, token int64) string {
			return fmt.Sprintf("[batch-question node=%s token=%d sequence=1 depth=1 child=child-q]\n", node, token)
		}, func(ask resume.Ask) resume.Ask { ask.OwnerSessionID = "other-owner"; return ask }},
		{"marker-child", "marker_child", func(node string, token int64) string {
			return fmt.Sprintf("[batch-question node=%s token=%d sequence=1 depth=1 child=child-q.other]\n", node, token)
		}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := newChildResumeFx(t, false)
			_, err := fx.conn.ExecContext(fx.ctx, `INSERT INTO messages (id, session_id, role, parts, created_at, updated_at)
VALUES ('assistant-caller','child-q','assistant','[{"type":"tool_call","data":{"id":"caller","name":"question","input":"{}","provider_executed":false,"finished":true}}]',1,1)`)
			require.NoError(t, err)
			ask := resume.Ask{
				RootID: fx.root, NodeID: fx.node, OwnerSessionID: "owner", Token: fx.token, AttemptOrdinal: 1,
				ChildSessionID: "child-q", AssistantMessageID: "assistant-caller", ToolCallID: "caller",
				CallPosition: 0, QuestionText: "Which port?", RouteRevision: 1,
				RoutePrincipalKind: "human", RoutePrincipalID: "answerer", RouteReason: "initial", CreatedAt: 100,
			}
			if tc.mutateAsk != nil {
				ask = tc.mutateAsk(ask)
			}
			marker := tc.badMarker(fx.node, fx.token)
			err = fx.a.BatchPublishQuestion(fx.ctx, "owner", fx.node, fx.token, marker,
				marker+"SUB-AGENT QUESTION: Which port?\nAnswer with inject_agent.", ask)
			var cm *BatchQuestionCallerMismatchError
			require.ErrorAs(t, err, &cm, "the caller-tuple fence must report a typed mismatch")
			require.ErrorIs(t, err, ErrBatchQuestionMarkerMismatch)
			require.Equal(t, tc.wantField, cm.Field)
			require.Equal(t, fx.node, cm.CallerNode)
			require.EqualValues(t, fx.token, cm.CallerToken)
			require.Equal(t, "owner", cm.Owner)
			var notices, questions, attempts int
			require.NoError(t, fx.conn.QueryRowContext(fx.ctx, "SELECT count(*) FROM session_notices WHERE owner='owner' AND kind='child_question'").Scan(&notices))
			require.NoError(t, fx.conn.QueryRowContext(fx.ctx, "SELECT count(*) FROM batch_questions").Scan(&questions))
			require.NoError(t, fx.conn.QueryRowContext(fx.ctx, "SELECT count(*) FROM batch_resume_attempts").Scan(&attempts))
			require.Zero(t, notices, "a caller-tuple mismatch must write no notice")
			require.Zero(t, questions, "a caller-tuple mismatch must write no question")
			require.Zero(t, attempts, "a caller-tuple mismatch must write no attempt row")
		})
	}
}

func TestBatchPublishQuestionExactDepthTwoMarkerMatchesDurableQuestion(t *testing.T) {
	fx := newChildResumeFx(t, false)
	ref := exactQuestionAsk(t, fx.a, fx.conn, fx.ctx, "owner", fx.root, fx.node, "child-q", "call-depth-2", fx.token, 1, 2)
	require.EqualValues(t, 1, ref.Sequence)
	var marker string
	require.NoError(t, fx.conn.QueryRowContext(fx.ctx,
		"SELECT text FROM session_notices WHERE owner='owner' AND kind='child_question'").Scan(&marker))
	expected := fmt.Sprintf("[batch-question node=%s token=%d sequence=%d depth=2 child=child-q]\n", fx.node, fx.token, ref.Sequence)
	require.True(t, strings.HasPrefix(marker, expected), "depth-2 notice marker must carry the persisted question sequence")
	var questionSequence int64
	require.NoError(t, fx.conn.QueryRowContext(fx.ctx,
		"SELECT question_seq FROM batch_questions WHERE node_id=? AND tool_call_id='call-depth-2'", fx.node).Scan(&questionSequence))
	require.EqualValues(t, ref.Sequence, questionSequence)
}

// read is value-only and refuses every stale or mismatched attempt identity.
func TestBatchNextQuestionSequenceReadOnlyAndIdentity(t *testing.T) {
	fx := newChildResumeFx(t, false)
	candidate, err := fx.a.BatchNextQuestionSequence(fx.ctx, "owner", fx.root, fx.node, fx.token, 1, "child-q")
	require.NoError(t, err)
	require.EqualValues(t, 1, candidate)
	var attempts int
	require.NoError(t, fx.conn.QueryRowContext(fx.ctx, "SELECT count(*) FROM batch_resume_attempts").Scan(&attempts))
	require.Zero(t, attempts, "sequence lookup is a value-only read")
	for _, identity := range []struct {
		owner, root, node, child string
		token, ordinal           int64
	}{
		{"wrong-owner", fx.root, fx.node, "child-q", fx.token, 1},
		{"owner", fx.root, fx.node, "child-q", fx.token + 1, 1},
		{"owner", fx.root, fx.node, "other-child", fx.token, 1},
	} {
		_, err = fx.a.BatchNextQuestionSequence(fx.ctx, identity.owner, identity.root, identity.node, identity.token, identity.ordinal, identity.child)
		require.ErrorIs(t, err, ErrBatchQuestionIdentity)
	}
	ref := fx.publishExact(t, fx.node, "call-1", 1)
	require.EqualValues(t, 1, ref.Sequence)
	candidate, err = fx.a.BatchNextQuestionSequence(fx.ctx, "owner", fx.root, fx.node, fx.token, 1, "child-q")
	require.NoError(t, err)
	require.EqualValues(t, 2, candidate)
}

// tool-result is built from the STORED answer bytes (caller text ignored), a
// stale route revision after the message insert rolls BOTH back, and an
// exact replay returns the saved identity without writing.
func TestBatchConsumeChildAnswerStoredBytesRollbackReplay(t *testing.T) {
	fx := newChildResumeFx(t, false)
	fx.ref = fx.publishExact(t, fx.node, "call-1", 1)
	childResumeAccept(t, fx.conn, fx.ctx, fx.ref, "8080")
	child := "child-q"

	toolCount := func() int {
		t.Helper()
		var n int
		require.NoError(t, fx.conn.QueryRowContext(fx.ctx,
			"SELECT count(*) FROM messages WHERE session_id=? AND role='tool'", child).Scan(&n))
		return n
	}
	before := toolCount()

	// Stale route revision: ConsumeTx refuses AFTER the message insert; the
	// whole transaction rolls both back.
	_, consumed, err := fx.a.BatchConsumeChildAnswer(fx.ctx, fx.messages, "owner", child, fx.ref, 2, childResumeJunkParams())
	require.ErrorIs(t, err, resume.ErrRouteStale)
	require.False(t, consumed)
	require.Equal(t, before, toolCount(), "stale-route consume must roll the message insert back")
	var receipts int
	require.NoError(t, fx.conn.QueryRowContext(fx.ctx,
		"SELECT count(*) FROM batch_answers WHERE consumed_message_id IS NOT NULL").Scan(&receipts))
	require.Zero(t, receipts)

	// Wrong child identity is refused before any insert.
	_, _, err = fx.a.BatchConsumeChildAnswer(fx.ctx, fx.messages, "owner", "other-child", fx.ref, 1, childResumeJunkParams())
	require.ErrorIs(t, err, ErrBatchChildAnswerIdentity)
	require.Equal(t, before, toolCount())

	// The exact consume: caller junk text is overridden by the stored bytes.
	msg, consumed, err := fx.a.BatchConsumeChildAnswer(fx.ctx, fx.messages, "owner", child, fx.ref, 1, childResumeJunkParams())
	require.NoError(t, err)
	require.True(t, consumed)
	results := msg.ToolResults()
	require.Len(t, results, 1)
	require.Equal(t, "call-1", results[0].ToolCallID)
	require.Equal(t, "8080", results[0].Content, "stored bytes must override the caller's text")
	require.Equal(t, child, msg.SessionID)
	require.Equal(t, before+1, toolCount())
	var eventRev int64
	require.NoError(t, fx.conn.QueryRowContext(fx.ctx,
		"SELECT revision FROM batch_resume_events WHERE kind='answer_consumed'").Scan(&eventRev))
	require.Positive(t, eventRev)
	var phase string
	require.NoError(t, fx.conn.QueryRowContext(fx.ctx,
		"SELECT phase FROM batch_questions WHERE root_id=? AND question_seq=?", fx.ref.RootID, fx.ref.Sequence).Scan(&phase))
	require.Equal(t, resume.PhaseConsumed, phase)

	// Exact replay: saved identity, no new message.
	saved, replayed, err := fx.a.BatchConsumeChildAnswer(fx.ctx, fx.messages, "owner", child, fx.ref, 1, childResumeJunkParams())
	require.NoError(t, err)
	require.True(t, replayed)
	require.Equal(t, msg.ID, saved.ID)
	require.Equal(t, before+1, toolCount())
}

// crashCutMessages wraps the real message.Service: CreateTx performs the
// embedded insert then fails, simulating a crash between the message insert
// and the consume CAS (distinct from batch_pull_test.go's always-failing
// failingCreateTxMessages).
type crashCutMessages struct {
	message.Service
	err error
}

func (f *crashCutMessages) CreateTx(ctx context.Context, tx *sql.Tx, sessionID string, params message.CreateMessageParams) (message.Message, error) {
	if _, err := f.Service.CreateTx(ctx, tx, sessionID, params); err != nil {
		return message.Message{}, err
	}
	return message.Message{}, f.err
}

// TestBatchConsumeChildAnswerInjectedCreateTxFailure: a failure injected
// AFTER the message insert must roll the whole transaction back — no tool
// message, no consumed receipt, no answer_consumed event.
func TestBatchConsumeChildAnswerInjectedCreateTxFailure(t *testing.T) {
	fx := newChildResumeFx(t, false)
	fx.ref = fx.publishExact(t, fx.node, "call-1", 1)
	childResumeAccept(t, fx.conn, fx.ctx, fx.ref, "8080")
	child := "child-q"
	count := func(query string, args ...any) int {
		t.Helper()
		var n int
		require.NoError(t, fx.conn.QueryRowContext(fx.ctx, query, args...).Scan(&n))
		return n
	}
	before := count("SELECT count(*) FROM messages WHERE session_id=? AND role='tool'", child)

	sentinel := errors.New("injected CreateTx failure")
	svc := &crashCutMessages{Service: fx.messages, err: sentinel}
	_, consumed, err := fx.a.BatchConsumeChildAnswer(fx.ctx, svc, "owner", child, fx.ref, 1, childResumeJunkParams())
	require.ErrorIs(t, err, sentinel)
	require.False(t, consumed)
	require.Equal(t, before, count("SELECT count(*) FROM messages WHERE session_id=? AND role='tool'", child),
		"injected CreateTx failure must roll the message insert back")
	require.Zero(t, count("SELECT count(*) FROM batch_answers WHERE consumed_message_id IS NOT NULL"),
		"no consumed receipt may survive the rollback")
	require.Zero(t, count("SELECT count(*) FROM batch_resume_events WHERE kind='answer_consumed'"),
		"no answer_consumed event may survive the rollback")
}

// TestBatchConsumeChildAnswerTwoNodesOneChild: two nodes share one child
// session; the exact ref decides which stored answer/tool call is consumed,
// never the shared session or the caller's text.
func TestBatchConsumeChildAnswerTwoNodesOneChild(t *testing.T) {
	fx := newChildResumeFx(t, true)
	nodeB := fx.root + ".2"
	refA := fx.publishExact(t, fx.node, "call-a", 1)
	refB := fx.publishExactOnB(t, nodeB, "call-b", 1)
	childResumeAccept(t, fx.conn, fx.ctx, refA, "answer-A")
	childResumeAccept(t, fx.conn, fx.ctx, refB, "answer-B")

	msgA, _, err := fx.a.BatchConsumeChildAnswer(fx.ctx, fx.messages, "owner", "child-q", refA, 1, childResumeJunkParams())
	require.NoError(t, err)
	require.Equal(t, "call-a", msgA.ToolResults()[0].ToolCallID)
	require.Equal(t, "answer-A", msgA.ToolResults()[0].Content)
	msgB, _, err := fx.a.BatchConsumeChildAnswer(fx.ctx, fx.messages, "owner", "child-q", refB, 1, childResumeJunkParams())
	require.NoError(t, err)
	require.Equal(t, "call-b", msgB.ToolResults()[0].ToolCallID)
	require.Equal(t, "answer-B", msgB.ToolResults()[0].Content)
	require.NotEqual(t, msgA.ID, msgB.ID)

	// Replay of A returns A's identity, not the latest message.
	replayA, replayed, err := fx.a.BatchConsumeChildAnswer(fx.ctx, fx.messages, "owner", "child-q", refA, 1, childResumeJunkParams())
	require.NoError(t, err)
	require.True(t, replayed)
	require.Equal(t, msgA.ID, replayA.ID)
}

func (fx *childResumeFx) publishExactOnB(t *testing.T, node, callID string, sequence int64) resume.QuestionRef {
	t.Helper()
	return exactQuestionAsk(t, fx.a, fx.conn, fx.ctx, "owner", fx.root, node, "child-q", callID, fx.token, sequence, 1)
}

// TestBatchConsumeChildAnswerWriterRace: two real independent writer
// connections race the same question's consume with the SAME and with
// DIFFERENT caller identities; exactly one tool message and one receipt can
// exist and the committed content is the stored bytes either way.
func TestBatchConsumeChildAnswerWriterRace(t *testing.T) {
	for _, sameIdentity := range []bool{true, false} {
		t.Run(map[bool]string{true: "same-identity", false: "different-identity"}[sameIdentity], func(t *testing.T) {
			fx := newChildResumeFx(t, false)
			fx.ref = fx.publishExact(t, fx.node, "call-1", 1)
			childResumeAccept(t, fx.conn, fx.ctx, fx.ref, "8080")
			child := "child-q"
			texts := []string{"8080", "8080"}
			if !sameIdentity {
				texts[1] = "DIFFERENT CALLER TEXT"
			}
			type outcome struct {
				msg      message.Message
				consumed bool
				err      error
			}
			start := make(chan struct{})
			var wg sync.WaitGroup
			results := make(chan outcome, 2)
			for i, store := range []*BatchStore{fx.a, fx.b} {
				wg.Add(1)
				go func(i int, s *BatchStore, text string) {
					defer wg.Done()
					<-start
					msg, consumed, err := s.BatchConsumeChildAnswer(fx.ctx, fx.messages, "owner", child,
						fx.ref, 1, message.CreateMessageParams{
							Role:  message.Tool,
							Parts: []message.ContentPart{message.ToolResult{ToolCallID: "WRONG", Content: text}},
						})
					results <- outcome{msg, consumed, err}
				}(i, store, texts[i])
			}
			close(start)
			wg.Wait()
			close(results)
			var committedIDs []string
			for r := range results {
				if r.err == nil {
					require.True(t, r.consumed)
					require.NotEmpty(t, r.msg.ID)
					committedIDs = append(committedIDs, r.msg.ID)
				} else {
					require.ErrorIs(t, r.err, resume.ErrConflict, "a racing loser is classified, never partially written")
				}
			}
			require.NotEmpty(t, committedIDs)
			for _, id := range committedIDs {
				require.Equal(t, committedIDs[0], id, "every successful writer reports the one committed identity")
			}
			msgs := childResumeToolMessages(t, fx.conn, fx.ctx, child)
			require.Len(t, msgs, 1, "exactly one tool message may be committed")
			require.Equal(t, "call-1", msgs[0].ToolResults()[0].ToolCallID)
			require.Equal(t, "8080", msgs[0].ToolResults()[0].Content,
				"the committed content is the stored bytes, not a caller identity")
			var receipts int
			require.NoError(t, fx.conn.QueryRowContext(fx.ctx,
				"SELECT count(*) FROM batch_answers WHERE consumed_message_id IS NOT NULL").Scan(&receipts))
			require.Equal(t, 1, receipts)
			require.Equal(t, msgs[0].ID, func() string {
				var id string
				require.NoError(t, fx.conn.QueryRowContext(fx.ctx,
					"SELECT consumed_message_id FROM batch_answers").Scan(&id))
				return id
			}())
		})
	}
}

// TestBatchConsumeChildAnswerIdentityFences: the caller's owner and requested
// child must match the exact stored question before any write AND before any
// replay return; mismatched identities write nothing, and a replay attempt
// with a wrong child is refused instead of returning the saved identity.
func TestBatchConsumeChildAnswerIdentityFences(t *testing.T) {
	fx := newChildResumeFx(t, false)
	fx.ref = fx.publishExact(t, fx.node, "call-1", 1)
	childResumeAccept(t, fx.conn, fx.ctx, fx.ref, "8080")
	child := "child-q"

	toolCount := func() int {
		t.Helper()
		var n int
		require.NoError(t, fx.conn.QueryRowContext(fx.ctx,
			"SELECT count(*) FROM messages WHERE session_id=? AND role='tool'", child).Scan(&n))
		return n
	}
	before := toolCount()

	// Wrong owner on the write path: refused before any insert.
	_, consumed, err := fx.a.BatchConsumeChildAnswer(fx.ctx, fx.messages, "other-owner", child, fx.ref, 1, childResumeJunkParams())
	require.ErrorIs(t, err, ErrBatchChildAnswerIdentity)
	require.ErrorContains(t, err, "owner")
	require.False(t, consumed)
	require.Equal(t, before, toolCount())

	// The exact consume for the fenced owner succeeds.
	msg, consumed, err := fx.a.BatchConsumeChildAnswer(fx.ctx, fx.messages, "owner", child, fx.ref, 1, childResumeJunkParams())
	require.NoError(t, err)
	require.True(t, consumed)

	// Replay with the wrong child: the fence fires even though the receipt
	// exists — the saved identity is never returned to a mismatched caller.
	replayed, replayedOK, err := fx.a.BatchConsumeChildAnswer(fx.ctx, fx.messages, "owner", "other-child", fx.ref, 1, childResumeJunkParams())
	require.ErrorIs(t, err, ErrBatchChildAnswerIdentity)
	require.ErrorContains(t, err, "child")
	require.False(t, replayedOK)
	require.Empty(t, replayed.ID)

	// Replay with the wrong owner: same fence.
	_, _, err = fx.a.BatchConsumeChildAnswer(fx.ctx, fx.messages, "other-owner", child, fx.ref, 1, childResumeJunkParams())
	require.ErrorIs(t, err, ErrBatchChildAnswerIdentity)

	// Exact replay for the fenced identity still returns the saved identity.
	saved, replayedOK, err := fx.a.BatchConsumeChildAnswer(fx.ctx, fx.messages, "owner", child, fx.ref, 1, childResumeJunkParams())
	require.NoError(t, err)
	require.True(t, replayedOK)
	require.Equal(t, msg.ID, saved.ID)
	require.Equal(t, before+1, toolCount())
}
