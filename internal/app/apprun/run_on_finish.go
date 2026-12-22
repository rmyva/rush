package apprun

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"runtime"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/gitcmd"
	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
)

// Fork patch: batch 24 (run --on-finish hook), review-fix (30s timeout to prevent hangs).
const onFinishHookTimeout = 30 * time.Second

// RunOnFinishHook executes a shell command after the agent run completes.
// Errors from the hook are printed to stderr but don't affect the exit code.
// Uses CommandContext with 30s timeout so a misbehaving hook cannot hang rush.
func RunOnFinishHook(hook, sessionID, exitReason string, cost float64, tokens int64, duration time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), onFinishHookTimeout)
	defer cancel()

	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "windows":
		cmd = platform.Command(ctx, "cmd", "/c", hook)
	default:
		cmd = platform.Command(ctx, "bash", "-c", hook)
	}

	cmd.Env = gitcmd.WithoutHookEnv(append(
		os.Environ(),
		"RUSH_SESSION_ID="+sessionID,
		"RUSH_EXIT_REASON="+exitReason,
		fmt.Sprintf("RUSH_COST_USD=%.6f", cost),
		fmt.Sprintf("RUSH_TOKENS=%d", tokens),
		fmt.Sprintf("RUSH_DURATION_SEC=%.0f", duration.Seconds()),
	))

	output, err := cmd.CombinedOutput()
	if err != nil {
		fmt.Fprintf(os.Stderr, "on-finish hook error: %v\n%s\n", err, output)
		return
	}
	if len(output) > 0 {
		slog.Debug("on-finish hook output", "output", string(output))
	}
}
