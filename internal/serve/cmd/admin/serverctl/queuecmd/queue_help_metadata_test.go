package queuecmd

// Task #267 (lane helps, fix round 1): standalone pins for the queue
// subcommand help metadata, verified against the implementations:
//   - `queue list --status` filters with an exact SQL match
//     (queue.Service.List, WHERE status = ?); the usage must list only the
//     real statuses pending|waiting_retry|waiting_quota|running|done|failed|
//     cancelled — the raw status constants plus the two derived waiting
//     states (queue.StateWaitingRetry/StateWaitingQuota), which List resolves
//     via the wait_reason column. The flag is
//     registered inside NewQueueCmd()'s sync.Once, so the test must call
//     NewQueueCmd() before looking the flag up on the package-level
//     command variable (a bare Lookup on the un-constructed command finds
//     nothing).
//   - `queue show` truncates the prompt line to at most 200 terminal
//     display cells (cliout.Truncate(t.Prompt, 200) in the RunE).
//   - `queue rm` deletes only pending/done/failed/cancelled rows
//     (queue.Service.Remove: DELETE ... AND status IN (...)); running is
//     excluded, so the Long must not say "pending" alone.
//   - `queue clear` defaults to pending/done/failed/cancelled and leaves
//     running rows (queue.Service.Clear's empty-status default); with
//     --status it matches that exact status only.
// Revert-check: restoring the old "Remove a pending queue task by id"/
// "all of them" Longs or the "…|all" flag usage turns the assertions red.

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestQueueListStatusUsage_ListsOnlyRealStatuses(t *testing.T) {
	NewQueueCmd() // registers the flags (sync.Once) before the lookup
	require.Equal(t, "Filter by status: pending|waiting_retry|waiting_quota|running|done|failed|cancelled",
		queueListCmd.Flags().Lookup("status").Usage)
}

func TestQueueShowLong_PinsPromptTruncation(t *testing.T) {
	require.Contains(t, queueShowCmd.Long, "truncated to at most 200 terminal display cells")
}

func TestQueueRmLong_PinsDeletableStatuses(t *testing.T) {
	require.Contains(t, queueRmCmd.Long, "pending, done, failed or cancelled")
	require.NotContains(t, strings.ToLower(queueRmCmd.Long), "remove a pending queue task")
}

func TestQueueRunLong_PinsQuotaPauseAndRetrySemantics(t *testing.T) {
	// lane RUSH-WT-UX item 2: the run Long documents quota pausing, verified
	// against the runner (queue.go RunE + queue.ClassifyRunOutcome):
	//   - hard quota with a known reset: task marked waiting_quota (not
	//     failed), dispatch sleeps until the reset instant, then continues;
	//   - unknown reset: queue stops and a resume command is printed;
	//   - transient 429: retried per --retries as waiting_retry with a
	//     due_at backoff (ClaimPendingAt skips rows until due_at elapses).
	require.Contains(t, queueRunCmd.Long, "waiting_quota")
	require.Contains(t, queueRunCmd.Long, "resumes automatically")
	require.Contains(t, queueRunCmd.Long, "unknown reset instant")
	require.Contains(t, queueRunCmd.Long, "resume command")
	require.Contains(t, queueRunCmd.Long, "waiting_retry")
	require.Contains(t, queueRunCmd.Long, "--retries")
}

func TestQueueListLong_MentionsWaitingStates(t *testing.T) {
	// lane RUSH-WT-UX item 2: the list Long must not advertise only the
	// persisted statuses while --status also accepts the two derived
	// waiting states (queue.StateWaitingRetry/StateWaitingQuota).
	require.Contains(t, queueListCmd.Long, "waiting_retry")
	require.Contains(t, queueListCmd.Long, "waiting_quota")
}

func TestQueueClearLong_PinsDefaultStatusesAndExactStatusFlag(t *testing.T) {
	require.Contains(t, queueClearCmd.Long, "pending, done, failed and cancelled")
	require.Contains(t, queueClearCmd.Long, "leaves running tasks alone")
	require.Contains(t, queueClearCmd.Long, "exact status")
}
