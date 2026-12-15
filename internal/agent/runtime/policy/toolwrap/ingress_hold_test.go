package toolwrap

import (
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// raceOwners follows the capability manager's owner rules: Acquire shares an
// existing construction record, AcquireConstruction pins a missing one once.
// The first Acquire miss of every instance waits at a barrier until all
// `parties` instances have missed, so every dispatch sees the lost record
// before any of them re-creates it.
type raceOwners struct {
	mu      sync.Mutex
	pinned  bool
	owners  int
	parties int
	missed  map[string]bool
	arrived chan struct{}
}

func newRaceOwners(parties int) *raceOwners {
	return &raceOwners{parties: parties, missed: map[string]bool{}, arrived: make(chan struct{})}
}

func (o *raceOwners) Acquire(_, instance string) error {
	o.mu.Lock()
	if o.pinned {
		o.owners++
		o.mu.Unlock()
		return nil
	}
	first := !o.missed[instance]
	o.missed[instance] = true
	if first && len(o.missed) == o.parties {
		close(o.arrived)
	}
	o.mu.Unlock()
	if first {
		<-o.arrived
	}
	return errors.New("lost record")
}

func (o *raceOwners) AcquireConstruction(id, _ string) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.pinned {
		return fmt.Errorf("disk capability manager: construction %q is already pinned", id)
	}
	o.pinned = true
	o.owners++
	return nil
}

func (o *raceOwners) Release(_, _ string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.owners--
	if o.owners == 0 {
		o.pinned = false
	}
}

type failingOwners struct{ err error }

func (failingOwners) Acquire(_, _ string) error { return errors.New("lost record") }

func (f failingOwners) AcquireConstruction(_, _ string) error { return f.err }

func (failingOwners) Release(_, _ string) {}

// Parallel dispatches of one deferred tool that all find the construction
// record lost must not fail the loser with "already pinned": it shares the
// winner's record.
func TestHoldConstructionSharesRecordRecreatedByConcurrentDispatch(t *testing.T) {
	const parties = 3
	owners := newRaceOwners(parties)
	tool := &BatchIngressTool{Bind: &DeferredBuild{Owners: owners}}
	releases := make([]func(), parties)
	errs := make([]error, parties)
	var wg sync.WaitGroup
	for i := range parties {
		wg.Add(1)
		go func() {
			defer wg.Done()
			releases[i], errs[i] = tool.holdConstruction("registry-1")
		}()
	}
	wg.Wait()
	for i := range parties {
		require.NoError(t, errs[i], "dispatch %d", i)
	}
	owners.mu.Lock()
	require.Equal(t, parties, owners.owners, "every dispatch holds its own owner")
	owners.mu.Unlock()
	for _, release := range releases {
		release()
	}
	owners.mu.Lock()
	defer owners.mu.Unlock()
	require.False(t, owners.pinned, "the last release prunes the record")
}

// A construction failure that is not a lost race still reaches the caller.
func TestHoldConstructionReturnsRealConstructionFailure(t *testing.T) {
	boom := errors.New("binding unavailable")
	tool := &BatchIngressTool{Bind: &DeferredBuild{Owners: failingOwners{err: boom}}}
	release, err := tool.holdConstruction("registry-1")
	require.ErrorIs(t, err, boom)
	require.Nil(t, release)
}
