//go:build linux

package machinelock

import (
	"context"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
)

// procRoot is the procfs mount point; tests inject a fixture root here.
var procRoot = "/proc"

// procStat holds utime+stime ticks from /proc/<pid>/stat.
type procStat struct {
	utime uint64
	stime uint64
}

// procIO holds read_bytes+write_bytes from /proc/<pid>/io.
type procIO struct {
	readBytes  uint64
	writeBytes uint64
}

// readProcStat parses /proc/<root>/<pid>/stat. The comm field may contain
// spaces and parentheses, so everything after the LAST ')' is the fixed
// remainder; utime is field 11 and stime field 12 of that remainder
// (0-based), i.e. fields 14/15 of the whole line.
func readProcStat(root string, pid int) (procStat, error) {
	b, err := os.ReadFile(statPath(root, pid))
	if err != nil {
		return procStat{}, err
	}
	return parseProcStat(string(b))
}

func statPath(root string, pid int) string {
	return root + "/" + strconv.Itoa(pid) + "/stat"
}

func parseProcStat(s string) (procStat, error) {
	i := strings.LastIndexByte(s, ')')
	if i < 0 {
		return procStat{}, strconv.ErrSyntax
	}
	fields := strings.Fields(s[i+1:])
	// state ppid pgrp session tty tpgid flags minflt cminflt majflt
	// cmajflt utime stime ...
	if len(fields) < 13 {
		return procStat{}, strconv.ErrSyntax
	}
	utime, err := strconv.ParseUint(fields[11], 10, 64)
	if err != nil {
		return procStat{}, err
	}
	stime, err := strconv.ParseUint(fields[12], 10, 64)
	if err != nil {
		return procStat{}, err
	}
	return procStat{utime: utime, stime: stime}, nil
}

// readProcIO parses read_bytes and write_bytes from /proc/<pid>/io. Some
// processes (and some kernels/filesystems) do not expose io; callers must
// treat unreadable io as zero counters, never as an error.
func readProcIO(root string, pid int) (procIO, error) {
	b, err := os.ReadFile(root + "/" + strconv.Itoa(pid) + "/io")
	if err != nil {
		return procIO{}, err
	}
	return parseProcIO(string(b))
}

func parseProcIO(s string) (procIO, error) {
	var io procIO
	for _, line := range strings.Split(s, "\n") {
		key, value, ok := strings.Cut(line, ": ")
		if !ok {
			continue
		}
		n, err := strconv.ParseUint(strings.TrimSpace(value), 10, 64)
		if err != nil {
			return procIO{}, err
		}
		switch strings.TrimSpace(key) {
		case "read_bytes":
			io.readBytes = n
		case "write_bytes":
			io.writeBytes = n
		}
	}
	return io, nil
}

// procTreeCounter sums process CPU time (utime+stime ticks) plus process
// I/O (read_bytes+write_bytes) for the given pids under the fixture root.
// A vanished pid contributes nothing; an unreadable io file still
// contributes its CPU time. Errors never escape.
func procTreeCounter(root string, pids []int) uint64 {
	var total uint64
	for _, pid := range pids {
		st, err := readProcStat(root, pid)
		if err != nil {
			continue
		}
		total += st.utime + st.stime
		if io, err := readProcIO(root, pid); err == nil {
			total += io.readBytes + io.writeBytes
		}
	}
	return total
}

// processProgressSample is the production lock-progress sampler on Linux:
// descendant discovery from a live ps "pid=,ppid=" listing plus split
// procfs counters for the selected pids.
func processProgressSample(pid int) (progressSample, bool) {
	if !processAlive(pid) {
		return progressSample{}, false
	}
	out, err := platform.Command(context.Background(), "ps", "-eo", "pid=,ppid=").Output()
	if err != nil {
		return progressSample{}, false
	}
	return treeProgressSampleFrom(procRoot, pid, out)
}

// treeCounter is the Linux lock-progress counter: CPU ticks plus procfs
// read_bytes+write_bytes. Those io values are block-device bytes only
// (socket traffic is not seen) and the combined total may decrease when a
// process exits; the idle tracker only counts classified progress (io and
// user CPU), never kernel-only CPU growth.
func treeCounter(pid int) uint64 { value, _, _ := treeCounterSample(pid); return value }

// treeCounterSample is the production lock-progress entry: descendant
// discovery from a live ps "pid=,ppid=" listing plus procfs counter
// summation for the selected pids.
func treeCounterSample(pid int) (uint64, []int, bool) {
	if !processAlive(pid) {
		return 0, nil, false
	}
	out, err := platform.Command(context.Background(), "ps", "-eo", "pid=,ppid=").Output()
	if err != nil {
		return 0, nil, false
	}
	return treeCounterSampleFrom(procRoot, pid, out)
}

// treeCounterSampleFrom is the production lock-progress variant over an
// injectable proc root: descendant selection from the ps "pid ppid" bytes
// followed by proc counter summation for the selected pids. Tests exercise
// this exact function, not the live I/O wrapper.
func treeCounterSampleFrom(root string, pid int, psOutput []byte) (uint64, []int, bool) {
	sample, ok := treeProgressSampleFrom(root, pid, psOutput)
	return sample.userCPU + sample.kernelCPU + sample.io, sample.childPIDs, ok
}

// treeProgressSampleFrom is the production lock-progress entry: the same
// tree selection as treeCounterSampleFrom, split into user CPU (utime),
// kernel CPU (stime), procfs I/O bytes and the tree PID signature.
func treeProgressSampleFrom(root string, pid int, psOutput []byte) (progressSample, bool) {
	selected := descendantPIDs(pid, psOutput)
	pids := make([]int, 0, len(selected))
	for _, line := range strings.Split(string(psOutput), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		p, _ := strconv.Atoi(fields[0])
		if selected[p] {
			pids = append(pids, p)
		}
	}
	var sample progressSample
	for _, p := range pids {
		st, err := readProcStat(root, p)
		if err != nil {
			continue
		}
		sample.userCPU += st.utime
		sample.kernelCPU += st.stime
		if io, err := readProcIO(root, p); err == nil {
			sample.io += io.readBytes + io.writeBytes
		}
	}
	sample.childKey = treeChildKey(pids)
	sample.childPIDs = pids
	return sample, len(pids) > 0
}

// processStartKey returns /proc/<pid>/stat field 22 (starttime, in clock
// ticks since boot). The comm field may contain spaces and parentheses, so
// everything after the LAST ')' is the fixed remainder; starttime is field
// 22 of the whole line, i.e. index 19 of the remainder (state is field 3).
func processStartKey(pid int) (string, bool) {
	b, err := os.ReadFile(statPath(procRoot, pid))
	if err != nil {
		return "", false
	}
	i := strings.LastIndexByte(string(b), ')')
	if i < 0 {
		return "", false
	}
	fields := strings.Fields(string(b)[i+1:])
	if len(fields) < 20 {
		return "", false
	}
	return fields[19], true
}

// procClockTicksOf is a seam so tests can pin the clock-tick rate.
var procClockTicksOf = procClockTicks

func procClockTicks() int64 {
	// golang.org/x/sys/unix (v0.50.0) has no Sysconf(SC_CLK_TCK) on Linux
	// (Solaris only), so derive the tick rate from the procfs convention:
	// Linux kernel exposes all /proc/<pid>/stat CPU times in fixed USER_HZ
	// units, which equals 100 ticks/sec on every supported Linux arch
	// (CONFIG_HZ is internal; userspace ABI is hardwired to 100).
	return 100
}

// parseProcBootTime reads the boot time (btime, seconds) from /proc/stat.
func parseProcBootTime(s string) (int64, bool) {
	for _, line := range strings.Split(s, "\n") {
		key, value, ok := strings.Cut(strings.TrimSpace(line), " ")
		if !ok || key != "btime" {
			continue
		}
		n, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
		if err != nil {
			return 0, false
		}
		return n, true
	}
	return 0, false
}

// processCreationUnix combines the existing start-ticks start key with the
// boot time recorded in the same procfs tree (btime), so a legacy record's
// StartedAt can be compared with the live PID's creation without a second
// process probe.
func processCreationUnix(pid int) (time.Time, bool) {
	key, ok := processStartKey(pid)
	if !ok {
		return time.Time{}, false
	}
	ticks, err := strconv.ParseUint(key, 10, 64)
	if err != nil {
		return time.Time{}, false
	}
	b, err := os.ReadFile(procRoot + "/stat")
	if err != nil {
		return time.Time{}, false
	}
	btime, ok := parseProcBootTime(string(b))
	if !ok {
		return time.Time{}, false
	}
	return time.Unix(btime+int64(ticks/uint64(procClockTicksOf())), 0), true
}
