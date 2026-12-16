//go:build !windows && !linux

package machinelock

import (
	"context"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
)

// treeCounter is the lock-progress counter on this platform: ps cannot
// report I/O counters here, so progress equals accumulated CPU time in
// centiseconds (fractional, via parsePSCPU).
func treeCounter(pid int) uint64 { value, _, _ := treeCounterSample(pid); return value }

// treeCounterSample aggregates tree CPU time via a portable ps sampling
// pass. On this platform (e.g. macOS) there is no procfs and ps cannot
// report I/O counters, so the counter is CPU-time only, in centiseconds.
func treeCounterSample(pid int) (uint64, []int, bool) {
	if !processAlive(pid) {
		return 0, nil, false
	}
	out, err := platform.Command(context.Background(), "ps", "-eo", "pid=,ppid=,time=").Output()
	if err != nil {
		return 0, nil, false
	}
	selected := descendantPIDs(pid, out)
	var total uint64
	pids := make([]int, 0, len(selected))
	for _, line := range strings.Split(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 3 {
			continue
		}
		p, _ := strconv.Atoi(fields[0])
		if selected[p] {
			total += parsePSCPU(fields[2])
			pids = append(pids, p)
		}
	}
	return total, pids, len(pids) > 0
}

// processProgressSample is the production lock-progress sampler on this
// platform: ps reports only combined CPU time (kernel folded into user),
// so the sample is marked combined and the old any-CPU-change rule applies.
func processProgressSample(pid int) (progressSample, bool) {
	value, pids, ok := treeCounterSample(pid)
	if !ok {
		return progressSample{}, false
	}
	return progressSample{userCPU: value, childKey: treeChildKey(pids), childPIDs: pids, combined: true}, true
}

// processCreationUnix parses the existing TZ=UTC/LC_ALL=C lstart start key
// into a comparable wall-clock time: no second probe.
func processCreationUnix(pid int) (time.Time, bool) {
	key, ok := processStartKey(pid)
	if !ok {
		return time.Time{}, false
	}
	t, err := time.Parse("Mon Jan _2 15:04:05 2006", key)
	if err != nil {
		return time.Time{}, false
	}
	return t, true
}

// processStartKey returns the process start time from portable ps. The
// whole "lstart" line (day, month, time, year) is the identity; an
// unreadable or empty start time is reported as not ok. lstart is local
// time, so the call pins TZ and the locale: every caller must see the same
// text for the same process.
func processStartKey(pid int) (string, bool) {
	cmd := platform.Command(context.Background(), "ps", "-o", "lstart=", "-p", strconv.Itoa(pid))
	cmd.Env = append(os.Environ(), "TZ=UTC", "LC_ALL=C")
	out, err := cmd.Output()
	if err != nil {
		return "", false
	}
	key := strings.TrimSpace(string(out))
	return key, key != ""
}
