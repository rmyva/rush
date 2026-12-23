package treee2etest

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/stretchr/testify/require"
)

const (
	activeWakes = `SELECT COUNT(*) FROM wake_schedules WHERE state = 'active'`
	wakeNotices = `SELECT COUNT(*) FROM session_notices WHERE kind = 'wake_fired'`
	answers     = `SELECT COUNT(*) FROM messages WHERE role = 'assistant'`
)

// killWithWake runs "CALL-wake" in session "moved", lets the model call wakein
// and kills the run before the schedule is due.
func (f *fixture) killWithWake(t *testing.T, delaySeconds int) {
	t.Helper()
	f.model.tools["wake"] = toolCall{"wakein", map[string]any{"delay_seconds": delaySeconds, "message": "tea"}}
	held, release := make(chan struct{}, 1), make(chan struct{})
	var requests int // guarded by f.model.mu
	f.model.hold = func(users string) bool {
		if !strings.Contains(users, "CALL-wake") || strings.Contains(users, nextText) {
			return false
		}
		f.model.mu.Lock()
		requests++
		second := requests == 2
		f.model.mu.Unlock()
		if !second {
			return false
		}
		held <- struct{}{}
		<-release
		return true
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	cmd, stdout, stderr := f.command(t, ctx, "run", "--role", "smart", "--json", "--session", "moved", "--timeout", "45s", "CALL-wake")
	require.NoError(t, cmd.Start())
	exited := make(chan struct{})
	go func() { _ = cmd.Wait(); close(exited) }()
	// Runs before the server's Close, which waits for held requests.
	t.Cleanup(func() {
		close(release)
		_ = cmd.Process.Kill()
		<-exited
		time.Sleep(500 * time.Millisecond)
	})
	select {
	case <-held:
	case <-exited:
		t.Fatalf("run exited before wakein answered: %s\n%s", stdout, stderr)
	case <-time.After(30 * time.Second):
		t.Fatal("no request after wakein")
	}
	require.NoError(t, cmd.Process.Kill())
	<-exited
}

func (f *fixture) wakePointers(t *testing.T) []string {
	t.Helper()
	ctx := context.Background()
	store, err := treestore.New(ctx, f.data, 1)
	require.NoError(t, err)
	defer func() { require.NoError(t, store.Close()) }()
	trees, err := store.WorkTrees(ctx, treestore.WorkWake)
	require.NoError(t, err)
	return trees
}

// A wake set by a tree session outlives a killed run and fires once. Fails if
// ClaimDue skips the trees (no notice), or FireOccurrence goes to shared.
func TestWakeOfTreeSessionFiresOnce(t *testing.T) {
	f := newFixture(t)
	f.killWithWake(t, 10)
	f.inTree(t, "moved", func(count func(string) int) {
		require.Equal(t, 1, count(activeWakes))
	})
	require.Equal(t, []string{"moved"}, f.wakePointers(t))

	time.Sleep(11 * time.Second)
	f.run(t, "moved", nextText)

	var answered int
	f.inTree(t, "moved", func(count func(string) int) {
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM wake_schedules WHERE state = 'done'`))
		require.Equal(t, 1, count(wakeNotices+` AND delivery = 'done' AND reacted = 1`))
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM messages WHERE role = 'user' AND parts LIKE '%Wake wake\_%' ESCAPE '\'`))
		answered = count(answers)
	})
	require.Empty(t, f.wakePointers(t))

	f.run(t, "moved", nextText)
	f.inTree(t, "moved", func(count func(string) int) {
		require.Equal(t, 1, count(wakeNotices))
		require.Equal(t, answered+1, count(answers), "no turn for the settled wake")
	})
	f.requireNothingShared(t)
}

// Fails if CancelAllForOwner stays on the shared store.
func TestSessionsCancelCancelsTreeWake(t *testing.T) {
	f := newFixture(t)
	f.killWithWake(t, 3600)

	f.rush(t, "sessions", "cancel", "moved")

	f.inTree(t, "moved", func(count func(string) int) {
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM wake_schedules WHERE state = 'cancelled'`))
	})
	require.Empty(t, f.wakePointers(t))
	f.requireNothingShared(t)
}

// A supervision check-in of a tree session reaches the model while its job
// runs. Fails if BatchNoticeStore is not Routed: the insert then breaks the
// shared store's foreign key and is only logged. No await_tasks here: its
// "all" sleep holds check-ins until the job ends, which voids them.
func TestSupervisionCheckInReachesTreeSession(t *testing.T) {
	const checkIn = "Supervision check-in"
	f := newFixture(t)
	dir := t.TempDir()
	release := filepath.Join(dir, "release")
	free := func() { _ = os.WriteFile(release, nil, 0o600) }
	t.Cleanup(free)
	f.model.scripts["sup"] = []step{
		func([]string) toolCall {
			return batchRun(f.program("held", filepath.Join(dir, "started"), release))
		},
	}
	f.model.hold = func(users string) bool {
		if strings.Contains(users, checkIn) {
			free()
		}
		return false
	}

	f.rush(t, "run", "--role", "smart", "--json", "--session", "t", "--timeout", "45s",
		"--supervision-interval", "2s", "CALL-sup")

	f.inTree(t, "t", func(count func(string) int) {
		require.Positive(t, count(`SELECT COUNT(*) FROM session_notices WHERE kind = 'supervision' AND delivery = 'done'`))
		require.Positive(t, count(`SELECT COUNT(*) FROM messages WHERE role = 'user' AND parts LIKE '%`+checkIn+`%'`))
	})
	f.requireNothingShared(t)
}
