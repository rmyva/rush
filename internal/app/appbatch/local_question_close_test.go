package appbatch

// A question row is closed by the settlement of its node, never by a handoff;
// an unanswered one fails its step after its stored deadline. Real installed
// Runner, store and maintenance pass; the leaf executor is the pause fixture.

import (
	"database/sql"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

// parkOne submits one root whose single leaf parks on a question.
func parkOne(t *testing.T, askedAt int64, timeout time.Duration) (string, *localHost, *pauseExec) {
	t.Helper()
	dir := t.TempDir()
	role := seedPauseSessions(t, dir)
	host, exec := newPauseHost(t, dir)
	exec.askedAt, exec.timeout = askedAt, timeout
	submitPauseRoot(t, host, exec, "p1", role, pauseAsk)
	exec.awaitParked(1)
	return dir, host, exec
}

// runMaintenance is one production pass with a budget a slow runner can meet.
func runMaintenance(host *localHost) {
	cli := host.cli
	cli.MaintenanceBounds = func() MaintenanceBounds { return MaintenanceBounds{PassBudget: 30 * time.Second} }
	BatchMaintenancePass(cli)
}

// earlyAnswer answers one second before the question's deadline.
func earlyAnswer(t *testing.T, conn *sql.DB, root string, op resume.RoutePrincipal) resume.AnswerInput {
	t.Helper()
	ref := resume.QuestionRef{RootID: root, NodeID: root + ".1"}
	var deadline int64
	require.NoError(t, conn.QueryRowContext(t.Context(),
		`SELECT logical_token, question_seq, expires_at FROM batch_questions WHERE root_id = ?`, root).
		Scan(&ref.Token, &ref.Sequence, &deadline))
	return resume.AnswerInput{
		Ref: ref, Text: "8080", ActorSessionID: op.ID, ActorKind: op.Kind,
		RouteRevision: 7, AcceptedRevision: 1, AcceptedAt: deadline - 1,
	}
}

func requireNoOpenQuestion(t *testing.T, conn *sql.DB) {
	t.Helper()
	outstanding, err := resume.HasOutstandingQuestionForOwner(t.Context(), conn, "owner")
	require.NoError(t, err)
	require.False(t, outstanding, "a closed question guards nothing")
	open, err := db.New(conn).CountOpenBatchQuestionsForOwner(t.Context(), "owner")
	require.NoError(t, err)
	require.Zero(t, open, "a closed question leaves the open cap")
}

func requireKeptAnswer(t *testing.T, conn *sql.DB, root string) {
	t.Helper()
	var kept int
	require.NoError(t, conn.QueryRowContext(t.Context(),
		`SELECT count(*) FROM batch_answers WHERE root_id = ? AND answer_text = '8080' AND consumed_message_id IS NULL`,
		root).Scan(&kept))
	require.Equal(t, 1, kept, "the accepted answer is never deleted")
}

func requireQuestion(t *testing.T, conn *sql.DB, root, phase, reason string) {
	t.Helper()
	gotPhase, gotReason := driveQuestionPhase(t, conn, root)
	require.Equal(t, phase+"/"+reason, gotPhase+"/"+gotReason)
}

func requireNodeState(t *testing.T, conn *sql.DB, root, state string) {
	t.Helper()
	require.Eventually(t, func() bool { return driveNodeState(t, conn, root, root+".1") == state },
		20*time.Second, 5*time.Millisecond, "leaf of %s reaches %s", root, state)
}

// Fails without the CloseSettledQuestionsTx call in batchProjectParkTx; the
// answered case also without the settled-node clause of hasOutstandingQuestion.
func TestLiveStopClosesParkedQuestion(t *testing.T) {
	t.Parallel()
	for name, answered := range map[string]bool{"waiting": false, "answered": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir, host, exec := parkOne(t, time.Now().Unix(), 0)
			if answered {
				require.NoError(t, acceptPauseAnswer(t, dir, LocalQuestion{RootID: "p1", NodeID: "p1.1"}, exec.op))
			}
			require.NoError(t, host.install.Runner.Stop(t.Context(), "p1"))
			requireNodeState(t, host.conn, "p1", "cancelled")
			requireNoOpenQuestion(t, host.conn)
			if !answered {
				requireQuestion(t, host.conn, "p1", "cancelled", "stop_requested")
				require.Equal(t, 1, driveEventCount(t, host.conn, "p1", "question_stopped"))
				return
			}
			requireQuestion(t, host.conn, "p1", "answered", "resume_unavailable")
			requireKeptAnswer(t, host.conn, "p1")
		})
	}
}

// Fails without the timed_out case of CloseSettledQuestionsTx.
func TestItemDeadlineTimesOutParkedQuestion(t *testing.T) {
	t.Parallel()
	_, host, _ := parkOne(t, time.Now().Unix(), 3*time.Second)
	requireNodeState(t, host.conn, "p1", "timed_out")
	requireQuestion(t, host.conn, "p1", "expired", "hard_deadline_exceeded")
	require.Equal(t, 1, driveEventCount(t, host.conn, "p1", "question_timed_out"))
	requireNoOpenQuestion(t, host.conn)
}

// Fails without the maintainQuestions call in BatchMaintenancePass.
func TestMaintenanceExpiresParkedQuestion(t *testing.T) {
	t.Parallel()
	_, host, exec := parkOne(t, 20, 0)
	registry := host.install.ParkResumeRegistry()
	registry.Register(childagent.ResumeEntry{Owner: "owner", Root: "p1", Node: "p1.1"})
	require.Equal(t, 1, registry.Len())
	require.Equal(t, "running", driveNodeState(t, host.conn, "p1", "p1.1"))

	runMaintenance(host)

	requireNodeState(t, host.conn, "p1", "timed_out")
	var cause, code string
	require.NoError(t, host.conn.QueryRowContext(t.Context(),
		`SELECT cause, outcome_code FROM batch_nodes WHERE node_id = 'p1.1'`).Scan(&cause, &code))
	require.Equal(t, "timeout", cause)
	require.Equal(t, "question_expired", code)
	view, err := host.install.Runner.View(t.Context(), jobbatch.ID("p1"))
	require.NoError(t, err)
	require.True(t, view.State.Terminal(), "the root gives back its live slot")
	require.Zero(t, registry.Len(), "the continuation entry is dropped")
	requireQuestion(t, host.conn, "p1", "expired", "question_expired")
	require.Equal(t, 1, driveEventCount(t, host.conn, "p1", "question_expired"))
	requireNoOpenQuestion(t, host.conn)
	_, err = resume.Accept(t.Context(), host.conn, earlyAnswer(t, host.conn, "p1", exec.op))
	require.ErrorIs(t, err, resume.ErrNotWaiting, "an expired question takes no answer")
}

// Fails if dueQuestionsSQL also lists 'answered' rows.
func TestAnswerBeforeDeadlineBeatsExpiry(t *testing.T) {
	t.Parallel()
	_, host, exec := parkOne(t, 20, 0)
	_, err := resume.Accept(t.Context(), host.conn, earlyAnswer(t, host.conn, "p1", exec.op))
	require.NoError(t, err)
	runMaintenance(host)
	require.Equal(t, "running", driveNodeState(t, host.conn, "p1", "p1.1"))
	requireQuestion(t, host.conn, "p1", "answered", "accepted")
	require.Zero(t, driveEventCount(t, host.conn, "p1", "question_expired"))
}

// Fails (on the runs that interleave) if ExpireDueQuestions returns a waiting
// row without winning ExpireQuestion first.
func TestAnswerAndExpiryRaceHasOneWinner(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	role := seedPauseSessions(t, dir)
	other := openRawWriter(t, dir) // the answerer's own connection
	host, exec := newPauseHost(t, dir)
	// Just expired: an answer dated long ago would be past its resume window
	// too, and maintenance would rightly close it.
	exec.askedAt = time.Now().Unix() - resume.RouteTTLSeconds - 5
	for i := range 6 {
		root := fmt.Sprintf("r%d", i)
		submitPauseRoot(t, host, exec, root, role, pauseAsk)
		exec.awaitParked(i + 1)
		answer := earlyAnswer(t, host.conn, root, exec.op)
		ctx := t.Context()
		var accepted error
		var wg sync.WaitGroup
		start := make(chan struct{})
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			if i%2 == 1 {
				time.Sleep(time.Duration(i) * time.Millisecond) // vary the interleaving
			}
			_, accepted = resume.Accept(ctx, other, answer)
		}()
		go func() {
			defer wg.Done()
			<-start
			runMaintenance(host)
		}()
		close(start)
		wg.Wait()
		if accepted == nil {
			require.Equal(t, "running", driveNodeState(t, host.conn, root, root+".1"))
			requireQuestion(t, host.conn, root, "answered", "accepted")
			require.Zero(t, driveEventCount(t, host.conn, root, "question_expired"))
			continue
		}
		require.ErrorIs(t, accepted, resume.ErrNotWaiting)
		requireNodeState(t, host.conn, root, "timed_out")
		requireQuestion(t, host.conn, root, "expired", "question_expired")
		require.Zero(t, driveEventCount(t, host.conn, root, "answer_accepted"))
	}
}

// Fails without the batch_adoptions clause of dueQuestionsSQL.
func TestHandedOffRootKeepsItsQuestion(t *testing.T) {
	t.Parallel()
	_, host, _ := parkOne(t, 20, 0) // already past its TTL
	out := receivePause(t, startPauseWait(t, t.Context(), host, "p1"))
	require.NoError(t, out.err)
	require.NotNil(t, out.paused)

	runMaintenance(host)

	requireHandedOff(t, host, "p1", 1)
	requireQuestion(t, host.conn, "p1", "waiting_for_answer", "")
	require.Equal(t, "running", driveNodeState(t, host.conn, "p1", "p1.1"))
}

// Fails without the CloseSettledQuestions call in maintainQuestions.
func TestMaintenanceClosesStuckQuestion(t *testing.T) {
	t.Parallel()
	for name, answered := range map[string]bool{"waiting": false, "answered": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			seed := openSeedDB(t, dir)
			leaf := seedLocalParkedRoot(t, dir, seed, "owner", "child", "r1", "host-old", "runner-old", "",
				localRole(t, "coder"), localSeedOpts{noHandoff: true})
			if answered {
				var token int64
				require.NoError(t, seed.QueryRowContext(t.Context(),
					`SELECT logical_token FROM batch_questions WHERE node_id = ?`, leaf).Scan(&token))
				_, err := resume.Accept(t.Context(), seed, resume.AnswerInput{
					Ref:  resume.QuestionRef{RootID: "r1", NodeID: leaf, Token: token, Sequence: 1},
					Text: "8080", ActorSessionID: "human-1", ActorKind: "human",
					RouteRevision: 7, AcceptedRevision: 1, AcceptedAt: 100,
				})
				require.NoError(t, err)
			}
			// The store an older binary left: nodes settled, question open.
			_, err := seed.ExecContext(t.Context(), `UPDATE batch_nodes SET state = 'interrupted',
				announced = (node_id = root_id), announce_message_id = CASE WHEN node_id = root_id THEN 'ack' END
				WHERE root_id = 'r1'`)
			require.NoError(t, err)

			host, _ := newPauseHost(t, dir)
			runMaintenance(host)

			requireNoOpenQuestion(t, host.conn)
			if !answered {
				requireQuestion(t, host.conn, "r1", "expired", "question_expired")
				return
			}
			requireQuestion(t, host.conn, "r1", "answered", "resume_unavailable")
			requireKeptAnswer(t, host.conn, "r1")
		})
	}
}
