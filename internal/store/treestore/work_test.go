package treestore

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A collector must not drop the pointer between a writer's pointer and its
// commit. Fails if WithWork or SettleWork skips lockWork.
func TestSettleWorkWaitsForAWriter(t *testing.T) {
	ctx := context.Background()
	s := newStore(t, t.TempDir(), 2)
	require.NoError(t, s.Create(ctx, "root"))

	marked, release := make(chan struct{}), make(chan struct{})
	var written atomic.Bool
	writer := make(chan error, 1)
	go func() {
		writer <- s.WithWork(ctx, "root", WorkQueue, func() error {
			close(marked)
			<-release
			written.Store(true)
			return nil
		})
	}()
	<-marked
	settled := make(chan error, 1)
	go func() {
		settled <- s.SettleWork(ctx, "root", WorkQueue, func(Conns) (bool, error) { return written.Load(), nil })
	}()
	var settleErr error
	done := false
	select {
	case settleErr = <-settled:
		done = true
	case <-time.After(time.Second):
	}
	close(release)
	require.NoError(t, <-writer)
	if !done {
		settleErr = <-settled
	}
	require.NoError(t, settleErr)
	trees, err := s.WorkTrees(ctx, WorkQueue)
	require.NoError(t, err)
	require.Equal(t, []string{"root"}, trees)
}

// Fails if SettleWork keeps the pointer of a tree without work, or drops the
// pointer of another kind.
func TestSettleWorkDropsOnlyItsKind(t *testing.T) {
	ctx := context.Background()
	s := newStore(t, t.TempDir(), 1)
	require.NoError(t, s.Create(ctx, "root"))
	write := func() error { return nil }
	require.NoError(t, s.WithWork(ctx, "root", WorkQueue, write))
	require.NoError(t, s.WithWork(ctx, "root", WorkOutbox, write))

	require.NoError(t, s.SettleWork(ctx, "root", WorkQueue, func(Conns) (bool, error) { return false, nil }))

	trees, err := s.WorkTrees(ctx, WorkQueue)
	require.NoError(t, err)
	require.Empty(t, trees)
	trees, err = s.WorkTrees(ctx, WorkOutbox)
	require.NoError(t, err)
	require.Equal(t, []string{"root"}, trees)
}
