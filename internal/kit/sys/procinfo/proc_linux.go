//go:build linux

package procinfo

// tokensSupported: /proc/<pid>/stat exposes start ticks.

import (
	"errors"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Procfs mount point; tests inject a fixture root.
var procRoot = "/proc"

const tokensSupported = true

// Probe returns liveness, the proc start token, and whether both are known.
// EPERM => alive but unknown; unreadable stat => alive but unknown token.
func Probe(pid int) (alive bool, token string, known bool) {
	if pid <= 0 {
		return false, "", true
	}
	err := syscall.Kill(pid, 0)
	if err != nil && !errors.Is(err, syscall.EPERM) {
		if errors.Is(err, syscall.ESRCH) {
			return false, "", true
		}
		return true, "", false
	}
	b, e := os.ReadFile(procRoot + "/" + strconv.Itoa(pid) + "/stat")
	if e != nil {
		return true, "", false
	}
	token, ok := parseStartTicks(string(b))
	if !ok {
		return true, "", false
	}
	return true, token, true
}

// parseStartTicks extracts field 19 (starttime) after the last ')' in a
// /proc/<pid>/stat line, so comm contents cannot shift the fields.
func parseStartTicks(s string) (string, bool) {
	i := strings.LastIndexByte(s, ')')
	if i < 0 {
		return "", false
	}
	f := strings.Fields(s[i+1:])
	if len(f) <= 19 {
		return "", false
	}
	return f[19], true
}

// Procfs USER_HZ is fixed at 100 ticks/sec.
const procClockTicks = 100

// parseBootTime reads the boot time (btime, seconds) from /proc/stat.
func parseBootTime(s string) (int64, bool) {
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

// ProcessStartTime returns the process start time derived from procfs, or
// false when it cannot be determined.
func ProcessStartTime(pid int) (time.Time, bool) {
	if pid <= 0 {
		return time.Time{}, false
	}
	b, err := os.ReadFile(procRoot + "/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return time.Time{}, false
	}
	token, ok := parseStartTicks(string(b))
	if !ok {
		return time.Time{}, false
	}
	ticks, err := strconv.ParseUint(token, 10, 64)
	if err != nil {
		return time.Time{}, false
	}
	sb, err := os.ReadFile(procRoot + "/stat")
	if err != nil {
		return time.Time{}, false
	}
	btime, ok := parseBootTime(string(sb))
	if !ok {
		return time.Time{}, false
	}
	return time.Unix(btime+int64(ticks/procClockTicks), 0), true
}

// Alive reports whether pid identifies a running process.
func Alive(pid int) bool {
	a, _, _ := Probe(pid)
	return a
}

// StartToken returns Linux proc start ticks, or "" if unknown.
func StartToken(pid int) string {
	_, t, _ := Probe(pid)
	return t
}
