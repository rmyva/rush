package machinelock

import (
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestProgressBetweenTable(t *testing.T) {
	t.Parallel()
	base := progressSample{io: 100, userCPU: 50, kernelCPU: 20, childKey: "1,2"}
	cases := []struct {
		name string
		prev progressSample
		cur  progressSample
		want bool
	}{
		{"nothing changed", base, base, false},
		{"io grew", base, progressSample{io: 150, userCPU: 50, kernelCPU: 20, childKey: "1,2"}, true},
		{"io shrank", base, progressSample{io: 50, userCPU: 50, kernelCPU: 20, childKey: "1,2"}, true},
		{"child appeared", base, progressSample{io: 100, userCPU: 50, kernelCPU: 20, childKey: "1,2,3"}, true},
		{"child exited", base, progressSample{io: 100, userCPU: 50, kernelCPU: 20, childKey: "1"}, true},
		{"user cpu grew", base, progressSample{io: 100, userCPU: 60, kernelCPU: 20, childKey: "1,2"}, true},
		{"user cpu shrank", base, progressSample{io: 100, userCPU: 40, kernelCPU: 20, childKey: "1,2"}, false},
		{"kernel-only cpu grew", base, progressSample{io: 100, userCPU: 50, kernelCPU: 40, childKey: "1,2"}, false},
		{"kernel-only cpu shrank", base, progressSample{io: 100, userCPU: 50, kernelCPU: 10, childKey: "1,2"}, false},
		{"combined cpu grew", progressSample{io: 100, userCPU: 50, childKey: "1,2", combined: true}, progressSample{io: 100, userCPU: 60, childKey: "1,2", combined: true}, true},
		{"combined cpu flat", progressSample{io: 100, userCPU: 50, childKey: "1,2", combined: true}, progressSample{io: 100, userCPU: 50, childKey: "1,2", combined: true}, false},
	}
	for _, c := range cases {
		require.Equal(t, c.want, progressBetween(c.prev, c.cur), c.name)
	}
}

func TestProgressTrackerTable(t *testing.T) {
	t.Parallel()
	started := time.Date(2026, time.December, 5, 0, 0, 0, 0, time.UTC)
	base := progressSample{io: 100, userCPU: 50, kernelCPU: 20, childKey: "1"}
	cases := []struct {
		name   string
		sample progressSample
		want   bool // expired at started+window
	}{
		{"kernel-only growth is not progress and expires", progressSample{io: 100, userCPU: 50, kernelCPU: 90, childKey: "1"}, true},
		{"io growth resets", progressSample{io: 200, userCPU: 50, kernelCPU: 90, childKey: "1"}, false},
		{"child change resets", progressSample{io: 100, userCPU: 50, kernelCPU: 90, childKey: "1,2"}, false},
		{"user cpu growth resets", progressSample{io: 100, userCPU: 80, kernelCPU: 90, childKey: "1"}, false},
		{"flat sample expires", base, true},
	}
	for _, c := range cases {
		tracker := newProgressTracker(started, base, 10*time.Second)
		require.Equal(t, c.want, tracker.expired(started.Add(10*time.Second), c.sample), c.name)
	}
}

func TestTreeChildKeyTable(t *testing.T) {
	t.Parallel()
	cases := []struct {
		pids []int
		want string
	}{
		{[]int{3, 1, 2}, "1,2,3"},
		{[]int{7}, "7"},
		{nil, ""},
	}
	for _, c := range cases {
		require.Equal(t, c.want, treeChildKey(c.pids))
	}
}

// Not parallel: the subtests replace package-level seams.
func TestLegacyRecordAliveByCreationTable(t *testing.T) {
	started := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	key := "the-key"
	cases := []struct {
		name    string
		record  Record
		created time.Time
		ok      bool
		want    bool
	}{
		{"created before record is alive", Record{PID: 1, StartedAt: started}, started.Add(-time.Hour), true, true},
		{"created within tolerance is alive", Record{PID: 1, StartedAt: started}, started.Add(time.Second), true, true},
		{"child created seconds after acquire is alive", Record{PID: 1, StartedAt: started}, started.Add(3 * time.Second), true, true},
		{"created exactly at tolerance boundary is alive", Record{PID: 1, StartedAt: started}, started.Add(legacyStartKeyTolerance), true, true},
		{"created just past the tolerance is dead", Record{PID: 1, StartedAt: started}, started.Add(legacyStartKeyTolerance + time.Second), true, false},
		{"created much later is dead", Record{PID: 1, StartedAt: started}, started.Add(time.Hour), true, false},
		{"unreadable creation stays alive", Record{PID: 1, StartedAt: started}, time.Time{}, false, true},
		{"zero StartedAt stays alive", Record{PID: 1}, started.Add(time.Hour), true, true},
		{"nonempty matching key is alive", Record{PID: 1, StartedAt: started, StartKey: key}, started.Add(time.Hour), true, true},
		{"nonempty wrong key is dead", Record{PID: 1, StartedAt: started, StartKey: "other"}, started.Add(-time.Hour), true, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			orig := processCreationOf
			processCreationOf = func(int) (time.Time, bool) { return c.created, c.ok }
			t.Cleanup(func() { processCreationOf = orig })
			origAlive := processAliveOf
			processAliveOf = func(int) bool { return true }
			t.Cleanup(func() { processAliveOf = origAlive })
			origKey := startKeyOf
			startKeyOf = func(int) (string, bool) { return key, true }
			t.Cleanup(func() { startKeyOf = origKey })
			require.Equal(t, c.want, recordAliveFrom(c.record), c.name)
		})
	}
}

// Real-process check of the creation-time comparison on the live platform
// sampler: this process was created before "now" and long before +1h.
func TestLegacyRecordRealProcessCreation(t *testing.T) {
	self := os.Getpid()
	created, ok := processCreationUnix(self)
	require.True(t, ok, "the live platform must expose the current process creation time")
	require.True(t, created.Before(time.Now()), "creation time must be in the past")
	require.True(t, recordAliveFrom(Record{PID: self, StartedAt: time.Now()}), "a record written by this process stays alive")
	require.False(t, recordAliveFrom(Record{PID: self, StartedAt: created.Add(-time.Hour)}), "a record written before this process was created names a reused PID and must be dead")
}
