package resume

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

func originalAsk() Ask {
	return Ask{
		RootID: "root1", NodeID: "root1", OwnerSessionID: "owner", Token: 1, AttemptOrdinal: 1,
		ChildSessionID: "child", AssistantMessageID: "assistant-1", ToolCallID: "call-1",
		CallPosition: 0, QuestionText: "Which port?", RouteRevision: 1,
		RoutePrincipalKind: "human", RoutePrincipalID: "answerer", RouteReason: "initial", CreatedAt: 100,
	}
}

// routeChainFixture makes owner -> owner-parent -> root-agent in one workspace,
// with the first route assigned to the owner session.
func routeChainFixture(t *testing.T) (*sql.DB, context.Context, QuestionRef) {
	t.Helper()
	conn, ctx, ref, _ := resumeFixture(t)
	for _, stmt := range []string{
		`UPDATE batch_question_routes SET principal_kind='session', principal_id='owner', assignee_kind='session',
			assignee_id='owner', endpoint_kind='parent_batch', endpoint_id='owner',
			reached_hops_json='[{"kind":"session","id":"owner","endpoint_kind":"parent_batch"}]'
			WHERE route_revision=1`,
		`UPDATE sessions SET parent_session_id='owner-parent' WHERE id='owner'`,
		`INSERT INTO sessions (id, parent_session_id, title, workspace_root, updated_at, created_at)
			VALUES ('owner-parent', 'root-agent', 'p', (SELECT workspace_root FROM sessions WHERE id='owner'), 1, 1)`,
		`INSERT INTO sessions (id, parent_session_id, title, workspace_root, updated_at, created_at)
			VALUES ('root-agent', NULL, 'r', (SELECT workspace_root FROM sessions WHERE id='owner'), 1, 1)`,
	} {
		_, err := conn.ExecContext(ctx, stmt)
		require.NoError(t, err)
	}
	return conn, ctx, ref
}

func countEvents(t *testing.T, conn *sql.DB, ctx context.Context, kind string) int64 {
	t.Helper()
	var n int64
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_resume_events WHERE kind=?`, kind).Scan(&n))
	return n
}

func TestPublishRejectsForeignSessionPrincipal(t *testing.T) {
	conn, ctx, _, _ := resumeFixture(t)
	ask := originalAsk()
	ask.RoutePrincipalKind, ask.RoutePrincipalID = "session", "intruder"
	_, err := Publish(ctx, conn, ask)
	require.ErrorIs(t, err, ErrRouteUnauthorized)
}

func TestTwoForwardsAppendTwoEventsAndPublishReplayStaysIdempotent(t *testing.T) {
	conn, ctx, ref := routeChainFixture(t)
	require.NoError(t, ForwardQuestion(ctx, conn, RouteAssignment{
		Ref: ref, ExpectedRevision: 1, Assignee: RoutePrincipal{Kind: "session", ID: "owner-parent"},
		EndpointKind: EndpointParentBatch, Reason: "up", At: 120,
	}, RoutePrincipal{Kind: "session", ID: "owner"}))
	require.NoError(t, ForwardQuestion(ctx, conn, RouteAssignment{
		Ref: ref, ExpectedRevision: 2, Assignee: RoutePrincipal{Kind: "session", ID: "root-agent"},
		EndpointKind: EndpointRootAgent, Reason: "up again", At: 130,
	}, RoutePrincipal{Kind: "session", ID: "owner-parent"}))
	require.EqualValues(t, 2, countEvents(t, conn, ctx, "question_forwarded"), "each forward is its own ordered event")

	ask := originalAsk()
	ask.RoutePrincipalKind, ask.RoutePrincipalID = "session", "owner"
	replay, err := Publish(ctx, conn, ask)
	require.NoError(t, err, "replaying the original publish compares against the initial route")
	require.True(t, replay.Replayed)
}

func TestConsumeRefusedAfterResumeUnavailable(t *testing.T) {
	for _, order := range []string{"stop_after_answer", "resume_by_expiry"} {
		t.Run(order, func(t *testing.T) {
			conn, ctx, ref, _ := resumeFixture(t)
			_, err := Accept(ctx, conn, acceptInput(ref, "8080", "answerer"))
			require.NoError(t, err)
			var outcome string
			if order == "stop_after_answer" {
				outcome, err = StopQuestion(ctx, conn, ref, 300)
			} else {
				_, err = conn.ExecContext(ctx, `UPDATE batch_questions SET resume_by=250 WHERE root_id=?`, ref.RootID)
				require.NoError(t, err)
				outcome, err = ExpireQuestion(ctx, conn, ref, 300)
			}
			require.NoError(t, err)
			require.Equal(t, "resume_unavailable", outcome)

			_, err = Consume(ctx, conn, ref, "tool-result-1", 5)
			require.ErrorIs(t, err, ErrNotWaiting, "the answer must not be delivered after it was reported unavailable")
			require.Zero(t, countEvents(t, conn, ctx, "answer_consumed"))
			var consumed sql.NullString
			require.NoError(t, conn.QueryRowContext(ctx, `SELECT consumed_message_id FROM batch_answers WHERE root_id=?`, ref.RootID).Scan(&consumed))
			require.False(t, consumed.Valid)
		})
	}
}

func decisionChainFixture(t *testing.T) (context.Context, EffectRecorder, string) {
	t.Helper()
	conn, ctx := effectFixture(t)
	conn.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	t.Cleanup(cancel)
	store := EffectRecorder{Conn: conn}
	op := effectOperation()
	_, err := store.PrepareEffect(ctx, op)
	require.NoError(t, err)
	require.NoError(t, store.DispatchEffect(ctx, op))
	decision, err := store.RecordEffectUnknown(ctx, op)
	require.NoError(t, err)
	for _, stmt := range []string{
		`UPDATE sessions SET parent_session_id='owner-parent' WHERE id='owner'`,
		`INSERT INTO sessions (id, parent_session_id, title, workspace_root, updated_at, created_at)
			VALUES ('owner-parent', 'root-agent', 'p', (SELECT workspace_root FROM sessions WHERE id='owner'), 1, 1)`,
		`INSERT INTO sessions (id, parent_session_id, title, workspace_root, updated_at, created_at)
			VALUES ('root-agent', NULL, 'r', (SELECT workspace_root FROM sessions WHERE id='owner'), 1, 1)`,
	} {
		_, err := conn.ExecContext(ctx, stmt)
		require.NoError(t, err)
	}
	_, err = store.AssignDecisionRoute(ctx, decision.DecisionID, 0, RoutePrincipal{Kind: "session", ID: "owner"}, EndpointParentBatch, 200, 150)
	require.NoError(t, err)
	return ctx, store, decision.DecisionID
}

func TestEffectDecisionForwardReadByHopAndDeadline(t *testing.T) {
	ctx, store, id := decisionChainFixture(t)
	owner := RoutePrincipal{Kind: "session", ID: "owner"}
	parent := RoutePrincipal{Kind: "session", ID: "owner-parent"}
	root := RoutePrincipal{Kind: "session", ID: "root-agent"}

	require.ErrorIs(t, store.ForwardDecisionRoute(ctx, id, 1, parent, root, EndpointRootAgent, 160), ErrRouteUnauthorized, "only the current assignee forwards")
	require.ErrorIs(t, store.ForwardDecisionRoute(ctx, id, 1, owner, root, EndpointRootAgent, 160), ErrRouteNotReached, "no skipping an ownership edge")
	require.NoError(t, store.ForwardDecisionRoute(ctx, id, 1, owner, parent, EndpointParentBatch, 160))
	require.NoError(t, store.ForwardDecisionRoute(ctx, id, 2, parent, root, EndpointRootAgent, 170))

	for _, reader := range []RoutePrincipal{owner, parent, root} {
		got, err := store.ReadDecisionByHop(ctx, id, reader)
		require.NoError(t, err, reader.ID)
		require.EqualValues(t, 3, got.RouteRevision)
		require.Equal(t, "root-agent", got.AssigneeID)
	}
	_, err := store.ReadDecisionByHop(ctx, id, RoutePrincipal{Kind: "session", ID: "stranger"})
	require.ErrorIs(t, err, ErrRouteNotReached)

	stale := EffectDecisionDisposition{DecisionID: id, ExpectedRevision: 3, RouteRevision: 4, Actor: owner, Kind: "stop", Time: 175}
	require.ErrorIs(t, store.ForwardDecision(ctx, stale), ErrRouteUnauthorized, "a prior hop cannot decide")
	late := EffectDecisionDisposition{DecisionID: id, ExpectedRevision: 3, RouteRevision: 4, Actor: root, Kind: "stop", Time: 300}
	require.ErrorIs(t, store.ForwardDecision(ctx, late), ErrRouteExpired, "the deadline fences the disposition")
	late.Time = 180
	require.NoError(t, store.ForwardDecision(ctx, late))
}

func TestEffectDecisionForwardRefusedAfterDeadline(t *testing.T) {
	ctx, store, id := decisionChainFixture(t)
	err := store.ForwardDecisionRoute(ctx, id, 1,
		RoutePrincipal{Kind: "session", ID: "owner"}, RoutePrincipal{Kind: "session", ID: "owner-parent"}, EndpointParentBatch, 300)
	require.ErrorIs(t, err, ErrRouteExpired)
}

func TestEffectDecisionAssignmentUsesTransactionConnection(t *testing.T) {
	conn, ctx := effectFixture(t)
	conn.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	store := EffectRecorder{Conn: conn}
	op := effectOperation()
	_, err := store.PrepareEffect(ctx, op)
	require.NoError(t, err)
	require.NoError(t, store.DispatchEffect(ctx, op))
	decision, err := store.RecordEffectUnknown(ctx, op)
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() {
		_, err := store.AssignDecisionRoute(ctx, decision.DecisionID, 0,
			RoutePrincipal{Kind: "session", ID: "owner"}, EndpointParentBatch, 200, 150)
		done <- err
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("assignment blocked while the transaction held the only connection")
	}

	stored, err := db.New(conn).GetBatchEffectDecisionByID(ctx, decision.DecisionID)
	require.NoError(t, err)
	require.Equal(t, int64(1), stored.RouteRevision)
	require.Equal(t, "owner", stored.AssigneeID)
}
