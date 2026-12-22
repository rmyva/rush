//go:build darwin || freebsd || openbsd || netbsd

package procinfo

import (
	"context"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
)

// tokensSupported: no portable start token on these platforms.
const tokensSupported = false

// Probe conservatively reports liveness where start tokens are unavailable.
// Liveness is known; tokens are always unknown on these platforms.
func Probe(pid int) (alive bool, token string, known bool) {
	if pid <= 0 {
		return false, "", true
	}
	err := syscall.Kill(pid, 0)
	if err == nil || err == syscall.EPERM {
		return true, "", false
	}
	if err == syscall.ESRCH {
		return false, "", true
	}
	return true, "", false
}

// Alive reports whether pid identifies a running process.
func Alive(pid int) bool {
	alive, _, _ := Probe(pid)
	return alive
}

// StartToken is unavailable on these platforms.
func StartToken(int) string { return "" }

// ProcessStartTime returns the process start time via ps lstart, or false
// when it cannot be determined.
func ProcessStartTime(pid int) (time.Time, bool) {
	if pid <= 0 {
		return time.Time{}, false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cmd := platform.Command(ctx, "ps", "-o", "lstart=", "-p", strconv.Itoa(pid))
	cmd.Env = append(os.Environ(), "TZ=UTC", "LC_ALL=C")
	out, err := cmd.Output()
	if err != nil {
		return time.Time{}, false
	}
	t, err := time.Parse("Mon Jan _2 15:04:05 2006", strings.TrimSpace(string(out)))
	if err != nil {
		return time.Time{}, false
	}
	return t, true
}
