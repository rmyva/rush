//go:build linux

package procinfo

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestProbeTriState(t *testing.T) {
	alive, token, known := Probe(0)
	if alive || token != "" || !known {
		t.Fatalf("invalid pid: %v %q %v", alive, token, known)
	}
	alive, token, known = Probe(2147483647)
	if alive || token != "" || !known {
		t.Fatalf("definitely-dead pid: %v %q %v", alive, token, known)
	}
	// High unmapped pid: ESRCH => known-dead.
	alive, token, known = Probe(1 << 30)
	if alive || token != "" || !known {
		t.Fatalf("high unmapped pid: %v %q %v", alive, token, known)
	}
}

func TestProcessStartTimeProcFixture(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "88")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	stat := "88 (proc) S 1 88 88 0 -1 0 0 0 0 0 1 1 0 0 20 0 1 0 123456 0 0 0 0 0 0 0 0 0 0 17 0 0 0\n"
	if err := os.WriteFile(filepath.Join(dir, "stat"), []byte(stat), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "stat"), []byte("cpu info\nbtime 1765000000\nprocs 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	prev := procRoot
	procRoot = root
	t.Cleanup(func() { procRoot = prev })
	start, ok := ProcessStartTime(88)
	if !ok {
		t.Fatal("fixture start time is unknown")
	}
	if want := time.Unix(1765000000+1234, 0); !start.Equal(want) {
		t.Fatalf("start = %v, want %v", start, want)
	}
	if err := os.Remove(filepath.Join(root, "stat")); err != nil {
		t.Fatal(err)
	}
	if _, ok := ProcessStartTime(88); ok {
		t.Fatal("start time known without /proc/stat btime")
	}
}
