package sessionlock

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// writeReuseLock shapes a lock file plus an optional .gen sidecar token for
// PID-reuse tests.
func writeReuseLock(t *testing.T, dataDir, sessionID string, pid int, gen string) string {
	t.Helper()
	path := SessionLockPath(dataDir, sessionID)
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, []byte(strconv.Itoa(pid)+"\n"), 0o644))
	// The dead holder's last heartbeat.
	old := time.Now().Add(-24 * time.Hour)
	require.NoError(t, os.Chtimes(path, old, old))
	if gen != "" {
		require.NoError(t, os.WriteFile(path+".gen", []byte(gen), 0o644))
	}
	return path
}

func TestLockHolderPIDReused(t *testing.T) {
	self := os.Getpid()
	started, ok := processStartTimeOf(self)
	require.True(t, ok)

	cases := []struct {
		name string
		gen  string
		want bool
	}{
		{
			name: "old acquire time names a reused PID",
			gen:  fmt.Sprintf("%d-%d", self, started.Add(-(lockStartTimeTolerance + time.Second)).UnixNano()),
			want: true,
		},
		{
			name: "acquire time within tolerance stays held",
			gen:  fmt.Sprintf("%d-%d", self, started.Add(-(lockStartTimeTolerance / 2)).UnixNano()),
			want: false,
		},
		{
			name: "missing acquire time stays held",
			gen:  "",
			want: false,
		},
		{
			name: "malformed generation stays held",
			gen:  "junk",
			want: false,
		},
		{
			name: "generation for another PID stays held",
			gen:  fmt.Sprintf("1-%d", started.Add(-time.Hour).UnixNano()),
			want: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeReuseLock(t, t.TempDir(), "reuse-case", self, tc.gen)
			require.Equal(t, tc.want, LockHolderPIDReused(path, self))
		})
	}
}

func TestLockHolderPIDReusedPIDSidecarMtimeFallback(t *testing.T) {
	self := os.Getpid()
	started, ok := processStartTimeOf(self)
	require.True(t, ok)

	path := writeReuseLock(t, t.TempDir(), "reuse-mtime", self, "")
	sidecar := PIDSidecarPath(path)
	require.NoError(t, os.WriteFile(sidecar, []byte(strconv.Itoa(self)+"\n"), 0o644))
	old := started.Add(-(lockStartTimeTolerance + time.Second))
	require.NoError(t, os.Chtimes(sidecar, old, old))
	require.True(t, LockHolderPIDReused(path, self))
}

func TestLockHolderPIDReusedUnknownStartTimeStaysHeld(t *testing.T) {
	orig := processStartTimeOf
	processStartTimeOf = func(int) (time.Time, bool) { return time.Time{}, false }
	t.Cleanup(func() { processStartTimeOf = orig })

	self := os.Getpid()
	path := writeReuseLock(t, t.TempDir(), "reuse-unknown-start", self,
		fmt.Sprintf("%d-%d", self, time.Now().Add(-time.Hour).UnixNano()))
	require.False(t, LockHolderPIDReused(path, self))
}

func TestInspectSessionLockReusedPIDIsNotLive(t *testing.T) {
	dir := t.TempDir()
	self := os.Getpid()
	gen := fmt.Sprintf("%d-%d", self, time.Now().Add(-time.Hour).UnixNano())
	path := writeReuseLock(t, dir, "inspect-reused", self, gen)
	sidecar := PIDSidecarPath(path)
	require.NoError(t, os.WriteFile(sidecar, []byte(strconv.Itoa(self)+"\n"), 0o644))
	// Inside the 60-minute bound, so only the reuse check can decide.
	lastBeat := time.Now().Add(-10 * time.Minute)
	require.NoError(t, os.Chtimes(path, lastBeat, lastBeat))

	st := InspectSessionLock(dir, "inspect-reused", externalOwnerLiveThresholdForTest)
	require.True(t, st.Exists)
	require.False(t, st.Live)
}

// The clock was stepped forward while the holder runs: its start time now reads
// later than its acquire, but its heartbeat keeps coming.
func TestLockHolderPIDReusedHeartbeatKeepsALiveHolder(t *testing.T) {
	self := os.Getpid()
	started, ok := processStartTimeOf(self)
	require.True(t, ok)
	path := writeReuseLock(t, t.TempDir(), "reuse-clock-step", self,
		fmt.Sprintf("%d-%d", self, started.Add(-3*time.Hour).UnixNano()))
	require.True(t, LockHolderPIDReused(path, self), "no heartbeat since the acquire")
	now := time.Now()
	require.NoError(t, os.Chtimes(path, now, now))
	require.False(t, LockHolderPIDReused(path, self), "a live holder must never read as dead")
}
