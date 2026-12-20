package portable

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/stretchr/testify/require"
)

// racePair releases two independent writers off one start channel and
// collects both outcomes. Both connections are real and the loser is
// classified by the committed winner, never by lock timing.
func racePair(t *testing.T, a, b func(context.Context) error) (errA, errB error) {
	t.Helper()
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		ctx := context.Background()
		<-start
		errA = a(ctx)
	}()
	go func() {
		defer wg.Done()
		ctx := context.Background()
		<-start
		errB = b(ctx)
	}()
	close(start)
	wg.Wait()
	return errA, errB
}

func acceptInput(node string, token int64) resume.AnswerInput {
	return resume.AnswerInput{
		Ref: leafRef(node, token), Text: "yes", ActorSessionID: "owner",
		ActorKind: "session", RouteRevision: 1, AcceptedRevision: 1, AcceptedAt: 60,
	}
}

func claimReq() resume.AdoptClaim {
	return resume.AdoptClaim{
		RootID: "root1", ClaimantHostID: "claimant-9", NewRunnerID: "runner-9",
		OldHostID: "host-1", Verdict: resume.VerdictDead, ExpectedEpoch: 0, Now: 60,
	}
}

// T6: the driverless stop races a real independent writer. Exactly one
// winner per question and per node:
//   - answer first -> the question ends resume_unavailable (its answer
//     bytes stay, nothing is consumed);
//   - stop first -> the answer is refused (ErrStopRequested or
//     ErrNotWaiting) and NO answer row exists;
//   - consume first -> the consumed receipt is untouched and the stop still
//     commits; stop first -> the consume loses with ErrNotWaiting;
//   - stop first -> the claimant finds the stop intent already on the root
//     rows (cause='stop') and the held handoff claim refuses a second
//     claimant (ErrClaimLost) — the C2 contract: the stop intent survives
//     for the continuation;
//   - claim first (deterministic) -> the stop sees a foreign claimed
//     adoption row and refuses with ErrStopOwned.
func TestStopParkedRootRaces(t *testing.T) {
	t.Parallel()
	const runs = 20
	t.Run("stop at root vs accept", func(t *testing.T) {
		t.Parallel()
		for i := 0; i < runs; i++ {
			conn, second, _ := stopFixture(t)
			errStop, errAccept := racePair(t,
				func(ctx context.Context) error {
					_, err := StopParkedRoot(ctx, conn, stopReq("root1", "t6a"))
					return err
				},
				func(ctx context.Context) error {
					_, err := resume.Accept(ctx, second, acceptInput("root1.p.a", 2))
					return err
				})
			answered := countRows(t, conn,
				`SELECT count(*) FROM batch_answers WHERE root_id = 'root1' AND node_id = 'root1.p.a'`)
			if errStop == nil {
				phase := questionPhase(t, conn, "root1.p.a", 2)
				if answered == 1 {
					require.NoError(t, errAccept, "run %d", i) // accept won the race
					require.Equal(t, resume.PhaseAnswered+"/resume_unavailable", phase, "run %d", i)
				} else {
					require.Equal(t, resume.PhaseCancelled+"/stop_requested", phase, "run %d", i)
					require.True(t, errors.Is(errAccept, resume.ErrStopRequested) ||
						errors.Is(errAccept, resume.ErrNotWaiting), "run %d: %v", i, errAccept)
				}
			} else {
				require.ErrorIs(t, errStop, ErrStopOwned, "run %d", i)
			}
			require.LessOrEqual(t, answered, int64(1))
		}
	})
	t.Run("stop at sibling vs accept", func(t *testing.T) {
		t.Parallel()
		for i := 0; i < runs; i++ {
			conn, second, _ := stopFixture(t)
			errStop, errAccept := racePair(t,
				func(ctx context.Context) error {
					_, err := StopParkedRoot(ctx, conn, stopReq("root1.s", "t6b"))
					return err
				},
				func(ctx context.Context) error {
					_, err := resume.Accept(ctx, second, acceptInput("root1.s", 4))
					return err
				})
			answered := countRows(t, conn,
				`SELECT count(*) FROM batch_answers WHERE root_id = 'root1' AND node_id = 'root1.s'`)
			if errStop == nil {
				phase := questionPhase(t, conn, "root1.s", 4)
				if answered == 1 {
					require.NoError(t, errAccept, "run %d", i) // accept won the race
					require.Equal(t, resume.PhaseAnswered+"/resume_unavailable", phase, "run %d", i)
				} else {
					require.Equal(t, resume.PhaseCancelled+"/stop_requested", phase, "run %d", i)
					require.True(t, errors.Is(errAccept, resume.ErrStopRequested) ||
						errors.Is(errAccept, resume.ErrNotWaiting), "run %d: %v", i, errAccept)
				}
			}
			require.LessOrEqual(t, answered, int64(1))
		}
	})
	t.Run("stop at root vs consume", func(t *testing.T) {
		t.Parallel()
		for i := 0; i < runs; i++ {
			conn, second, _ := stopFixture(t)
			ctx := context.Background()
			_, err := resume.Accept(ctx, conn, acceptInput("root1.p.a", 2))
			require.NoError(t, err)
			errStop, errConsume := racePair(t,
				func(ctx context.Context) error {
					_, err := StopParkedRoot(ctx, conn, stopReq("root1", "t6c"))
					return err
				},
				func(ctx context.Context) error {
					_, err := resume.Consume(ctx, second, leafRef("root1.p.a", 2), "msg-1", 1)
					return err
				})
			phase := questionPhase(t, conn, "root1.p.a", 2)
			require.NoError(t, errStop, "run %d", i)
			if phase == resume.PhaseConsumed+"/consumed" {
				require.NoError(t, errConsume, "run %d", i)
			} else {
				require.Equal(t, resume.PhaseAnswered+"/resume_unavailable", phase, "run %d", i)
				require.ErrorIs(t, errConsume, resume.ErrNotWaiting, "run %d", i)
			}
		}
	})
	t.Run("stop at sibling vs consume", func(t *testing.T) {
		t.Parallel()
		for i := 0; i < runs; i++ {
			conn, second, _ := stopFixture(t)
			ctx := context.Background()
			_, err := resume.Accept(ctx, conn, acceptInput("root1.s", 4))
			require.NoError(t, err)
			errStop, errConsume := racePair(t,
				func(ctx context.Context) error {
					_, err := StopParkedRoot(ctx, conn, stopReq("root1.s", "t6d"))
					return err
				},
				func(ctx context.Context) error {
					_, err := resume.Consume(ctx, second, leafRef("root1.s", 4), "msg-1", 1)
					return err
				})
			phase := questionPhase(t, conn, "root1.s", 4)
			require.NoError(t, errStop, "run %d", i)
			if phase == resume.PhaseConsumed+"/consumed" {
				require.NoError(t, errConsume, "run %d", i)
			} else {
				require.Equal(t, resume.PhaseAnswered+"/resume_unavailable", phase, "run %d", i)
				require.ErrorIs(t, errConsume, resume.ErrNotWaiting, "run %d", i)
			}
		}
	})
	t.Run("stop at root vs claim", func(t *testing.T) {
		t.Parallel()
		for i := 0; i < runs; i++ {
			conn, second, _ := stopFixture(t)
			errStop, errClaim := racePair(t,
				func(ctx context.Context) error {
					_, err := StopParkedRoot(ctx, conn, stopReq("root1", "t6e"))
					return err
				},
				func(ctx context.Context) error {
					_, err := resume.ClaimBatchRoot(ctx, second, claimReq())
					return err
				})
			require.NoError(t, errStop, "run %d", i)
			// The handoff row is held (claimed at HandoffClaimHost), so the
			// claimant loses the CAS: the stop intent stays on the root rows
			// for the eventual continuation (the C2 contract).
			require.ErrorIs(t, errClaim, resume.ErrClaimLost, "run %d", i)
			cause, _, _ := nodeStop(t, conn, "root1")
			require.Equal(t, "stop", cause, "run %d", i)
		}
	})
	t.Run("stop at sibling vs claim", func(t *testing.T) {
		t.Parallel()
		for i := 0; i < runs; i++ {
			conn, second, _ := stopFixture(t)
			errStop, errClaim := racePair(t,
				func(ctx context.Context) error {
					_, err := StopParkedRoot(ctx, conn, stopReq("root1.s", "t6f"))
					return err
				},
				func(ctx context.Context) error {
					_, err := resume.ClaimBatchRoot(ctx, second, claimReq())
					return err
				})
			require.NoError(t, errStop, "run %d", i)
			require.ErrorIs(t, errClaim, resume.ErrClaimLost, "run %d", i)
			cause, _, _ := nodeStop(t, conn, "root1.s")
			require.Equal(t, "stop", cause, "run %d", i)
		}
	})
	t.Run("claim first then stop", func(t *testing.T) {
		t.Parallel()
		conn, _, _ := stopFixture(t)
		ctx := context.Background()
		_, err := conn.ExecContext(ctx, `DELETE FROM batch_adoptions WHERE root_id = 'root1'`)
		require.NoError(t, err)
		_, err = resume.ClaimBatchRoot(ctx, conn, claimReq())
		require.NoError(t, err)
		_, err = StopParkedRoot(ctx, conn, stopReq("root1", "t6g"))
		require.ErrorIs(t, err, ErrStopOwned)
	})
}
