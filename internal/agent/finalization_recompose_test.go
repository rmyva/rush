package agent

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst/gate"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

// newFinalizationRecomposeFixture prepares a quiet seam env with a real
// provisional candidate whose stamp is made stale, forcing one recomposition.
func newFinalizationRecomposeFixture(t *testing.T) *finalizationWaitFixture {
	t.Helper()
	f := newFinalizationWaitFixture(t)
	bumpGateRevision(t, f.env.execution.Gate)
	return f
}

func TestFinalizationRecomposeDefaultRebuildsAndSeals(t *testing.T) {
	f := newFinalizationRecomposeFixture(t)
	previous := f.ts.finalizationStamp
	hook := f.hook(func(d *FinalizationWaitDeps) { d.Compose = nil })
	require.NoError(t, hook(t.Context(), f.ts))
	recordAccepted(t, f)
	require.Greater(t, f.ts.finalizationStamp.Serial(), previous.Serial(), "recomposition takes a fresh stamp")
	require.NotEmpty(t, f.ts.finalizationCandidate.Candidate.MessageID)
	stored, err := f.env.messages.Get(t.Context(), f.ts.call.SessionID, f.ts.finalizationCandidate.Candidate.MessageID)
	require.NoError(t, err)
	require.True(t, stored.IsFinished())
	require.Equal(t, f.ts.finalizationCandidate.Candidate.MessageID, f.ts.currentAssistant.ID)
}

func TestFinalizationRecomposeWithoutProvisionalFailsClosed(t *testing.T) {
	for name, prepare := range map[string]func(*finalizationWaitFixture){
		"no-provisional": func(f *finalizationWaitFixture) { f.ts.currentAssistant = nil },
		"no-footer": func(f *finalizationWaitFixture) {
			plain, err := f.env.messages.Create(t.Context(), "session", message.CreateMessageParams{
				Role: message.Assistant, Parts: []message.ContentPart{message.TextContent{Text: "plain"}},
			})
			require.NoError(t, err)
			f.ts.currentAssistant = &plain
		},
		"foreign-key": func(f *finalizationWaitFixture) {
			m := *f.ts.currentAssistant
			require.NoError(t, m.MarkFinalizationCandidate(message.FinalizationIdentity{
				Key: "other", Generation: 1, Serial: 9,
			}))
			f.ts.currentAssistant = &m
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFinalizationRecomposeFixture(t)
			prepare(f)
			hook := f.hook(func(d *FinalizationWaitDeps) { d.Compose = nil })
			err := hook(t.Context(), f.ts)
			require.ErrorIs(t, err, ErrFinalizationComposeUnavailable)
			record, err := f.env.scope.Store.Snapshot(t.Context(), f.env.scope.Identity)
			require.NoError(t, err)
			require.Equal(t, "executing", record.Phase)
			if f.ts.currentAssistant != nil {
				require.False(t, f.ts.currentAssistant.IsFinished(), "a refused compose must not publish")
			}
		})
	}
}

// finalizationRevisionRaceProbe runs race before a finalization write, which is
// after the compose stamp was taken.
type finalizationRevisionRaceProbe struct {
	coresession.Service
	writes int
	race   func(write int)
}

func (p *finalizationRevisionRaceProbe) WithFinalizationTx(ctx context.Context, id string, accept func(*sql.Tx) error) error {
	p.writes++
	p.race(p.writes)
	return p.Service.(coresession.FinalizationTransaction).WithFinalizationTx(ctx, id, accept)
}

// moveFinalizationRevision advances the durable revision and the facts with it.
func moveFinalizationRevision(t *testing.T, f *finalizationWaitFixture, ticket string) {
	t.Helper()
	store, id := f.env.scope.Store, f.env.scope.Identity
	_, err := store.Admit(t.Context(), id, ticket)
	require.NoError(t, err)
	require.NoError(t, store.Release(t.Context(), id, ticket))
	record, err := store.Snapshot(t.Context(), id)
	require.NoError(t, err)
	f.facts.set(func(x *gate.Facts) { x.DurableRevision = uint64(record.Revision) })
}

func TestFinalizationRecomposeSurvivesRevisionMoveBeforeWrite(t *testing.T) {
	f := newFinalizationRecomposeFixture(t)
	probe := &finalizationRevisionRaceProbe{Service: f.env.sessions}
	probe.race = func(write int) {
		if write == 1 {
			moveFinalizationRevision(t, f, "race")
		}
	}
	f.ts.a.sessions = probe
	require.NoError(t, f.hook(nil)(t.Context(), f.ts))
	recordAccepted(t, f)
	require.Equal(t, 3, probe.writes, "lost write, recomposed write, publication")
	record, err := f.env.scope.Store.Snapshot(t.Context(), f.env.scope.Identity)
	require.NoError(t, err)
	require.EqualValues(t, record.Revision, f.ts.currentAssistant.FinishPart().FinalizationRevision)
}

func TestFinalizationRecomposeLostWritesSpendTheBudget(t *testing.T) {
	f := newFinalizationRecomposeFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	probe := &finalizationRevisionRaceProbe{Service: f.env.sessions}
	probe.race = func(write int) {
		moveFinalizationRevision(t, f, fmt.Sprintf("race-%d", write))
		if write > 2 {
			cancel() // fails instead of spinning if the budget is not spent
		}
	}
	f.ts.a.sessions = probe
	err := f.hook(func(d *FinalizationWaitDeps) { d.MaxRecompositions = 2 })(ctx, f.ts)
	require.ErrorIs(t, err, ErrFinalizationRecomposeLimit)
	require.Equal(t, 2, probe.writes)
}
