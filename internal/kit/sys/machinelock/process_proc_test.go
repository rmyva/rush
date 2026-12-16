//go:build linux

package machinelock

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

func writeFixture(t *testing.T, root string, pid int, stat, io string) {
	t.Helper()
	dir := filepath.Join(root, strconv.Itoa(pid))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "stat"), []byte(stat), 0o644); err != nil {
		t.Fatal(err)
	}
	if io != "" {
		if err := os.WriteFile(filepath.Join(dir, "io"), []byte(io), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestParseProcStatNameSpaces(t *testing.T) {
	cases := []struct {
		name           string
		stat           string
		wantU, wantS   uint64
		wantParseError bool
	}{
		{
			name:  "plain comm",
			stat:  "42 (bash) S 1 42 42 0 -1 4194560 1 0 0 0 10 20 0 0 20 0 1 0 123 456 7 18446744073709551615 1 1 0 0 0 0 0 0 0 0 0 0 17 0 0 0\n",
			wantU: 10, wantS: 20,
		},
		{
			name:  "comm with spaces and parentheses, cut at LAST ')'",
			stat:  "7 (tail -f (x) y) S 1 7 7 0 -1 4194560 1 0 0 0 3 4 0 0 20 0 1 0 9 1 1 0 0 0 0 0 0 0 0 0 0 0 0 0 17 0 0 0\n",
			wantU: 3, wantS: 4,
		},
		{
			name:           "no closing parenthesis",
			stat:           "7 (unclosed S 1 7",
			wantParseError: true,
		},
		{
			name:           "truncated remainder",
			stat:           "7 (x) S 1 2",
			wantParseError: true,
		},
	}
	for _, c := range cases {
		st, err := parseProcStat(c.stat)
		if c.wantParseError {
			if err == nil {
				t.Errorf("%s: parseProcStat succeeded, want error", c.name)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: parseProcStat: %v", c.name, err)
			continue
		}
		if st.utime != c.wantU || st.stime != c.wantS {
			t.Errorf("%s: got utime=%d stime=%d, want %d/%d", c.name, st.utime, st.stime, c.wantU, c.wantS)
		}
	}
}

func TestParseProcIO(t *testing.T) {
	cases := []struct {
		name           string
		io             string
		wantRead       uint64
		wantWrite      uint64
		wantParseError bool
	}{
		{
			name:     "valid read and write with unrelated lines",
			io:       "rchar: 100\nwchar: 200\nread_bytes: 1000\nwrite_bytes: 2000\ncancelled_write_bytes: 5\n",
			wantRead: 1000, wantWrite: 2000,
		},
		{
			name:           "malformed required value",
			io:             "read_bytes: notanumber\n",
			wantParseError: true,
		},
	}
	for _, c := range cases {
		io, err := parseProcIO(c.io)
		if c.wantParseError {
			if err == nil {
				t.Errorf("%s: parseProcIO succeeded, want error", c.name)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: parseProcIO: %v", c.name, err)
			continue
		}
		if io.readBytes != c.wantRead || io.writeBytes != c.wantWrite {
			t.Errorf("%s: got read=%d write=%d, want %d/%d", c.name, io.readBytes, io.writeBytes, c.wantRead, c.wantWrite)
		}
	}
}

// fixturePS is the descendant listing the production treeCounterSampleFrom
// receives; pid 99 is listed but has no proc fixture (vanished pid).
const fixturePS = "  1     0 worker one\n  2     1 worker two\n  3     1 ioonly\n  4     1 darkio\n 99     1 vanished\n 70     9 outsider\n"

func TestProcTreeCounterSampleFrom(t *testing.T) {
	root := t.TempDir()
	stat1 := "1 (worker one (sub)) S 1 1 1 0 -1 0 0 0 0 0 7 2 0 0 20 0 1 0 1 1 1 0 0 0 0 0 0 0 0 0 0 0 0 0 17 0 0 0\n"
	stat2 := "2 (worker two) S 1 2 2 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 2 1 1 0 0 0 0 0 0 0 0 0 0 0 0 0 17 0 0 0\n"
	stat3 := "3 (ioonly) S 1 3 3 0 -1 0 0 0 0 0 6 4 0 0 20 0 1 0 3 1 1 0 0 0 0 0 0 0 0 0 0 0 0 0 17 0 0 0\n"
	io1 := "rchar: 0\nwchar: 0\nread_bytes: 400\nwrite_bytes: 60\ncancelled_write_bytes: 0\n"
	io2 := "rchar: 0\nwchar: 0\nread_bytes: 999\nwrite_bytes: 999\n"
	writeFixture(t, root, 1, stat1, io1)
	writeFixture(t, root, 2, stat2, io2)
	writeFixture(t, root, 3, stat3, "")
	// io exists but is unreadable: a directory in place of the io file.
	if err := os.MkdirAll(filepath.Join(root, "4"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "4", "stat"), []byte("4 (darkio) S 1 4 4 0 -1 0 0 0 0 0 5 5 0 0 20 0 1 0 4 1 1 0 0 0 0 0 0 0 0 0 0 0 0 0 17 0 0 0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(root, "4", "io"), 0o755); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name     string
		ps       string
		want     uint64
		wantPIDs []int
		wantOK   bool
	}{
		{"tree sum with io, unreadable io, and vanished pid", fixturePS, 7 + 2 + 400 + 60 + 999 + 999 + 6 + 4 + 5 + 5, []int{1, 2, 3, 4, 99}, true},
		{"descendants only, outsider excluded", "  2     1 worker two\n 70     9 outsider\n", 999 + 999, []int{2}, true},
		{"vanished root only contributes nothing", " 99     1 vanished\n", 0, []int{99}, true},
		{"empty listing", " 70     9 outsider\n", 0, nil, false},
	}
	for _, c := range cases {
		total, pids, ok := treeCounterSampleFrom(root, 1, []byte(c.ps))
		if total != c.want || ok != c.wantOK {
			t.Errorf("%s: treeCounterSampleFrom = (%d, %v), want (%d, %v)", c.name, total, ok, c.want, c.wantOK)
		}
		if len(pids) != len(c.wantPIDs) {
			t.Errorf("%s: pids = %v, want %v", c.name, pids, c.wantPIDs)
		} else {
			for i, p := range pids {
				if p != c.wantPIDs[i] {
					t.Errorf("%s: pids = %v, want %v", c.name, pids, c.wantPIDs)
					break
				}
			}
		}
	}
	if _, err := readProcStat(filepath.Join(root, "missing"), 1); !os.IsNotExist(err) {
		t.Errorf("readProcStat on missing root: err=%v, want not-exist", err)
	}
	if _, err := readProcIO(filepath.Join(root, "missing"), 1); !os.IsNotExist(err) {
		t.Errorf("readProcIO on missing root: err=%v, want not-exist", err)
	}
}

func TestProcTreeCounterEmpty(t *testing.T) {
	total, pids, ok := treeCounterSampleFrom(t.TempDir(), 1, nil)
	if total != 0 || len(pids) != 0 || ok {
		t.Errorf("treeCounterSampleFrom(nil) = (%d, %v, %v), want (0, [], false)", total, pids, ok)
	}
}

// TestLockProgressVersusCPUSample proves the fixture separation guarantee:
// an I/O-only byte change moves the lock-progress counter
// (treeCounterSampleFrom) but leaves the public CPU-only sample
// (treeCPUSampleFrom, over the pid=,ppid=,time= listing) untouched.
func TestLockProgressVersusCPUSample(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, 1, "1 (worker) S 1 1 1 0 -1 0 0 0 0 0 3 4 0 0 20 0 1 0 1 1 1 0 0 0 0 0 0 0 0 0 0 0 0 0 17 0 0 0\n", "read_bytes: 0\nwrite_bytes: 0\n")
	writeFixture(t, root, 2, "2 (ioonly) S 1 2 2 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 2 1 1 0 0 0 0 0 0 0 0 0 0 0 0 0 17 0 0 0\n", "read_bytes: 0\nwrite_bytes: 0\n")
	// pid=,ppid=,time= listing for the CPU-only sampler: owner 3s + child 4s
	// = 7 whole seconds; child is I/O-only in the lock counter.
	cpuPS := "  1     0 0:03.00 worker\n  2     1 0:04.00 ioonly\n"
	// pid=,ppid= listing for the lock-progress sampler over the same tree.
	ppidPS := "  1     0 worker\n  2     1 ioonly\n"

	lockBefore, _, _ := treeCounterSampleFrom(root, 1, []byte(ppidPS))
	cpuBefore, cpuPIDs, cpuOK := treeCPUSampleFrom(1, []byte(cpuPS))
	if !cpuOK || len(cpuPIDs) != 2 {
		t.Fatalf("cpu sample = (%v, %v), want ok with 2 pids", cpuPIDs, cpuOK)
	}

	// I/O-only change: io bytes advance, stat ticks do not.
	if err := os.WriteFile(filepath.Join(root, "2", "io"), []byte("read_bytes: 4096\nwrite_bytes: 512\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	lockAfter, _, _ := treeCounterSampleFrom(root, 1, []byte(ppidPS))
	cpuAfter, _, _ := treeCPUSampleFrom(1, []byte(cpuPS))
	if lockAfter <= lockBefore {
		t.Errorf("lock progress did not advance on I/O-only change: before=%d after=%d", lockBefore, lockAfter)
	}
	if cpuAfter != cpuBefore {
		t.Errorf("CPU-only sample changed on I/O-only change: before=%d after=%d", cpuBefore, cpuAfter)
	}
	if want := uint64(3 + 4); cpuBefore != want {
		t.Errorf("cpu sample = %d, want %d (whole seconds)", cpuBefore, want)
	}
}

func TestProcessStartKeyProcStat(t *testing.T) {
	root := t.TempDir()
	// comm with spaces and parentheses; starttime is field 22 (remainder
	// index 19 after the LAST ')').
	writeFixture(t, root, 77, "77 (tail -f (x) y) S 1 77 77 0 -1 4194560 1 0 0 0 3 4 0 0 20 0 1 0 987654321 0 0 0 0 0 0 0 0 0 0 17 0 0 0\n", "")
	orig := procRoot
	procRoot = root
	t.Cleanup(func() { procRoot = orig })
	key, ok := processStartKey(77)
	if !ok {
		t.Fatal("processStartKey failed for a well-formed fixture stat")
	}
	if key != "987654321" {
		t.Errorf("processStartKey = %q, want 987654321", key)
	}
}

func TestProcessCreationUnixProc(t *testing.T) {
	root := t.TempDir()
	// starttime (remainder index 19) = 123456 ticks; btime = 1765000000 s.
	writeFixture(t, root, 88, "88 (proc) S 1 88 88 0 -1 0 0 0 0 0 1 1 0 0 20 0 1 0 123456 0 0 0 0 0 0 0 0 0 0 17 0 0 0\n", "")
	if err := os.WriteFile(filepath.Join(root, "stat"), []byte("cpu info\nbtime 1765000000\nprocs 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	origRoot, origTicks := procRoot, procClockTicksOf
	procRoot, procClockTicksOf = root, func() int64 { return 100 }
	t.Cleanup(func() { procRoot, procClockTicksOf = origRoot, origTicks })

	created, ok := processCreationUnix(88)
	if !ok || !created.Equal(time.Unix(1765000000+123456/100, 0)) {
		t.Errorf("processCreationUnix = (%v, %v), want (%v, true)", created, ok, time.Unix(1765000012, 0))
	}
	if err := os.Remove(filepath.Join(root, "stat")); err != nil {
		t.Fatal(err)
	}
	if _, ok := processCreationUnix(88); ok {
		t.Errorf("processCreationUnix without /proc/stat btime = ok, want not ok (conservative)")
	}
}
