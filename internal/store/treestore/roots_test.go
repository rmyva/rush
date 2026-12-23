package treestore

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// A walk cut short by its deadline continues with the next tree. Fails if
// ReadTreesAfter ignores after, or returns it unchanged.
func TestReadTreesAfterContinuesPastTheDeadline(t *testing.T) {
	s := newStore(t, t.TempDir(), 1)
	s.reserve = true
	for _, id := range []string{"a", "b", "c"} {
		require.NoError(t, s.ReserveTreeRoot(context.Background(), id))
	}
	var seen []string
	after := ""
	for range 4 {
		ctx, cancel := context.WithCancel(context.Background())
		var err error
		after, err = s.ReadTreesAfter(ctx, after, func(Conns) error {
			cancel()
			return nil
		})
		require.ErrorIs(t, err, context.Canceled)
		seen = append(seen, after)
	}
	require.Equal(t, []string{"a", "b", "c", "a"}, seen)
}

// Short walks still reach every tree. Fails if ReadTreesInTurn drops the
// assignment of s.turn.
func TestReadTreesInTurnContinuesBetweenCalls(t *testing.T) {
	s := newStore(t, t.TempDir(), 1)
	s.reserve = true
	for _, id := range []string{"a", "b"} {
		require.NoError(t, s.ReserveTreeRoot(context.Background(), id))
	}
	for range 3 {
		ctx, cancel := context.WithCancel(context.Background())
		require.ErrorIs(t, s.ReadTreesInTurn(ctx, func(Conns) error {
			cancel()
			return nil
		}), context.Canceled)
	}
	require.Equal(t, "a", s.turn)
}
