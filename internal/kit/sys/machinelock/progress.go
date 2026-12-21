package machinelock

import (
	"sort"
	"strconv"
	"strings"
)

// progressSample is one injected counter observation of the supervised tree.
// Platforms with full counter access fill every field; combined-CPU-only
// platforms (portable ps) fold kernel time into userCPU and set combined,
// so they retain the old any-CPU-change rule.
type progressSample struct {
	io        uint64 // I/O counter (bytes transferred, or ops on Windows)
	userCPU   uint64 // user CPU time, or the combined CPU time when combined
	kernelCPU uint64 // kernel CPU time (zero on combined-only platforms)
	childKey  string // sorted tree PID signature; change means appear/exit
	childPIDs []int  // tree PID list for legacy combined-counter wrappers
	combined  bool   // only combined CPU time is available
}

// treeChildKey renders a stable signature of the tree's PID set so a child
// appearing or exiting changes it regardless of sampler order.
func treeChildKey(pids []int) string {
	sorted := append([]int(nil), pids...)
	sort.Ints(sorted)
	parts := make([]string, len(sorted))
	for i, pid := range sorted {
		parts[i] = strconv.Itoa(pid)
	}
	return strings.Join(parts, ",")
}

// progressBetween is the pure idle-progress classifier over two injected
// counter samples: I/O movement, a tree child appearing or exiting, or user
// CPU growth mean progress. Kernel-only CPU growth with flat I/O, tree and
// user CPU is not progress: the kernel burns time on behalf of a stalled
// tree (sleep timers, waits, page faults) without the tree doing work.
func progressBetween(prev, cur progressSample) bool {
	if cur.io != prev.io {
		return true
	}
	if cur.childKey != prev.childKey {
		return true
	}
	if prev.combined || cur.combined {
		// Combined-CPU-only platform: the old rule stands, any CPU change counts.
		return cur.userCPU != prev.userCPU
	}
	return cur.userCPU > prev.userCPU
}

// TreeProgress is one progress observation of a process tree for idle
// supervision: the same classifier the machine lock's --on-stuck idle
// deadline uses (I/O movement, tree membership change, or user-CPU growth;
// kernel-only CPU growth is not progress).
type TreeProgress struct{ sample progressSample }

// ProcessTreeProgressSample samples the process tree rooted at pid with the
// production lock-progress sampler. ok=false when the tree cannot be sampled.
func ProcessTreeProgressSample(pid int) (TreeProgress, bool) {
	s, ok := processProgressSample(pid)
	if !ok {
		return TreeProgress{}, false
	}
	return TreeProgress{sample: s}, true
}

// PIDs returns the sampled process-tree member PIDs.
func (p TreeProgress) PIDs() []int { return p.sample.childPIDs }

// ProgressedFrom reports whether p shows real progress since prev.
func (p TreeProgress) ProgressedFrom(prev TreeProgress) bool {
	return progressBetween(prev.sample, p.sample)
}
