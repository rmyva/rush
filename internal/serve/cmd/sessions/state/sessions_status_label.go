package sessstate

// One STATUS vocabulary for the session surfaces: `sessions list`'s STATUS
// column, `sessions why`'s status line and `sessions status`'s phase mapping
// all render the shared session-activity classifier's verdict through this
// file, so the commands cannot drift apart on how a recorded ended_reason is
// presented (task FIX-STATUS (a)/(c): one source of truth).

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	cliout "github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit/out"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/sessions/sesskit"
	sessionfacts "github.com/PHPCraftdream/rush/internal/session/state/sessionfacts"
)

// sessionStatusOutstandingJob names one nonterminal task node under a live
// batch root and how long it has been running.
type sessionStatusOutstandingJob struct {
	NodeID     string `json:"node_id"`
	Kind       string `json:"kind,omitempty"`
	AgeSeconds int64  `json:"age_seconds"`
}

// statusBatchRoot builds one batch-root entry with the root's age and its
// earliest outstanding job (zero ages are left out).
func statusBatchRoot(r sesskit.BatchRootFact, now time.Time) sessionStatusBatchRoot {
	br := sessionStatusBatchRoot{RootID: r.RootID, State: r.State, Held: r.Held, ToolCallID: r.ToolCallID}
	if !r.StartedAt.IsZero() {
		br.AgeSeconds = max(int64(now.Sub(r.StartedAt).Seconds()), 0)
	}
	if r.JobNodeID != "" {
		job := &sessionStatusOutstandingJob{NodeID: r.JobNodeID, Kind: r.JobKind}
		if !r.JobStartedAt.IsZero() {
			job.AgeSeconds = max(int64(now.Sub(r.JobStartedAt).Seconds()), 0)
		}
		br.OutstandingJob = job
	}
	return br
}

// batchRootPart renders one root of the plain-text batch line.
func batchRootPart(r sessionStatusBatchRoot, state string) string {
	part := fmt.Sprintf("root %s %s", cliout.Short(r.RootID), state)
	if extra := batchRootJobText(r); extra != "" {
		part += "; " + extra
	}
	return part
}

// batchRootJobText names the root's tool call/job ("outstanding job") and
// age for the plain-text status line (empty when no job data exists).
func batchRootJobText(r sessionStatusBatchRoot) string {
	parts := make([]string, 0, 3)
	if r.ToolCallID != "" {
		parts = append(parts, "job "+cliout.Short(r.ToolCallID))
	}
	if r.AgeSeconds > 0 {
		parts = append(parts, "age "+sesskit.FormatDurationShort(time.Duration(r.AgeSeconds)*time.Second))
	}
	if r.OutstandingJob != nil && r.OutstandingJob.NodeID != "" {
		job := "outstanding " + cliout.Short(r.OutstandingJob.NodeID)
		if r.OutstandingJob.Kind != "" {
			job += " (" + r.OutstandingJob.Kind + ")"
		}
		if r.OutstandingJob.AgeSeconds > 0 {
			job += " age " + sesskit.FormatDurationShort(time.Duration(r.OutstandingJob.AgeSeconds)*time.Second)
		}
		parts = append(parts, job)
	}
	return strings.Join(parts, ", ")
}

const endedReasonPeakHours = sesskit.EndedReasonPeakHours

func sessionStatusLabel(v sessionfacts.ActivityVerdict, recordedEnd string) string {
	return sesskit.SessionStatusLabel(v, recordedEnd)
}

func annotateRecordedEnd(status, recordedEnd string) string {
	return sesskit.AnnotateRecordedEnd(status, recordedEnd)
}

func endedStatusLabel(reason string) string {
	return sesskit.EndedStatusLabel(reason)
}

func knownEndedReason(reason string) bool {
	return sesskit.KnownEndedReason(reason)
}

func delegationSpan(seconds int64) string {
	return sesskit.FormatDelegationSpan(time.Duration(seconds) * time.Second)
}

func delegationCount(n *int) string {
	if n == nil {
		return "unknown"
	}
	return strconv.Itoa(*n)
}

func delegationCallMixLine(mix *sesskit.DelegationCallMix) string {
	if mix == nil {
		return "unknown"
	}
	return fmt.Sprintf("%d read, %d write, %d command, %d delegation, %d other", mix.Read, mix.Write, mix.Command, mix.Delegation, mix.Other)
}

func delegationGapLine(gap *int64, a *sesskit.DelegationActivity) string {
	if gap != nil {
		return delegationSpan(*gap)
	}
	if strings.Contains(strings.Join(a.UnknownFields, ","), "gap_30m") {
		return "unknown"
	}
	return "none"
}
