package sessclean

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	cliout "github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit/out"
	sesslocks "github.com/PHPCraftdream/rush/internal/serve/cmd/sessions/live/locks"
	sessbatch "github.com/PHPCraftdream/rush/internal/serve/cmd/sessions/report/batch"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/sessions/sesskit"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db/dbconn"
	"github.com/spf13/cobra"
)

var sessionsGcCmd = &cobra.Command{
	Use:   "gc",
	Args:  cobra.NoArgs,
	Short: "Garbage-collect stale sessions",
	Long: `Delete sessions that are no longer useful:

  1. Sessions older than --older-than (default 7 days) with zero messages.
  2. Sessions with ID prefix "ping-" older than 1 hour.
  3. Child sessions (parent_id != "") whose parent no longer exists,
     older than 24h.

With --jobs-older-than, ALSO purges terminal, delivered-and-debt-free batch
work older than the given age (through the batch retention API). Live batch
work and unreacted delivery debt are NEVER purged regardless of age, nor is a
session whose child still has running work or unreacted debt -- this only
removes finished work whose notices were delivered and reacted to, past the
age.
Without --jobs-older-than, job retention runs only with its own
fixed 7-day window, and only where a rush process is running: the web
server purges every 60s (together with its dead-host sweep), and each
"rush run" loop purges when it starts and again every 60s while it runs (the
same pass). Nothing else purges in the background, so rows of a workspace
used through neither wait for one of those. This flag is a separate, opt-in, one-shot trigger with its own age,
not a replacement for either.

Use --dry-run to print what would be deleted (or purged) without deleting.
Use --no-reclaim to skip both incremental reclamation and the legacy NONE-store compact hint.
Use --max-sessions to cap the number of SESSION deletions per run (does not
bound --jobs-older-than's purge).
Use --json to emit one JSON object per deleted (or would-be-deleted) session;
with --jobs-older-than a first line {"kind":"batch_retention","dry_run":...,
"batch_nodes":N} reports the purged (or would-be-purged) batch node count.`,
	Example: `
# Dry run: show what would be collected
rush sessions gc --dry-run

# Collect with defaults (7 days, no limit)
rush sessions gc

# Collect sessions older than 3 days, max 50 deletions
rush sessions gc --older-than 3d --max-sessions 50

# Also purge finished batch work older than 3 days
rush sessions gc --jobs-older-than 3d

# Machine-readable output
rush sessions gc --dry-run --json
  `,
	RunE: func(cmd *cobra.Command, args []string) error {
		return sessionsGcCmdRun(cmd, args, cmdkit.SetupApp)
	},
}

var sessionsGcFlagsOnce sync.Once

func NewSessionsGcCmd(setup func(*cobra.Command) (*app.App, error)) *cobra.Command {
	sessionsGcFlagsOnce.Do(func() {
		sessionsGcCmd.Flags().Bool("dry-run", false, "Print what would be deleted without deleting")
		sessionsGcCmd.Flags().String("older-than", "7d", "Delete empty sessions older than this (e.g. 7d, 24h, 30m)")
		sessionsGcCmd.Flags().String("jobs-older-than", "", "Also purge finished, debt-free batch work older than this (e.g. 3d, 12h); empty = only the fixed 7-day retention (web server every 60s, each rush run at start and every 60s while it runs)")
		sessionsGcCmd.Flags().Int("max-sessions", 0, "Maximum number of sessions to delete (0 = unlimited)")
		sessionsGcCmd.Flags().Bool("json", false, "Emit one JSON object per deleted session (plus a job-count summary line with --jobs-older-than)")
		sessionsGcCmd.Flags().Bool("no-reclaim", false, "Skip reclaim and the legacy NONE-store compact hint")
	})
	cmd := cmdkit.DeepFreshCmd(sessionsGcCmd)
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		return sessionsGcCmdRun(cmd, args, setup)
	}
	return cmd
}

// gcBatchRetentionSummary is the --json line for --jobs-older-than: how many
// expired batch node rows were purged (or, with --dry-run, would be).
type gcBatchRetentionSummary struct {
	Kind       string `json:"kind"`
	DryRun     bool   `json:"dry_run"`
	OlderThan  string `json:"older_than"`
	BatchNodes int64  `json:"batch_nodes"`
}

func sessionsGcCmdRun(cmd *cobra.Command, args []string, setup func(*cobra.Command) (*app.App, error)) error {
	dryRun, _ := cmd.Flags().GetBool("dry-run")
	olderThanStr, _ := cmd.Flags().GetString("older-than")
	jobsOlderThanStr, _ := cmd.Flags().GetString("jobs-older-than")
	maxSessions, _ := cmd.Flags().GetInt("max-sessions")
	asJSON, _ := cmd.Flags().GetBool("json")
	noReclaim, _ := cmd.Flags().GetBool("no-reclaim")

	olderThan, err := parseDurationDays(olderThanStr)
	if err != nil {
		return fmt.Errorf("--older-than: %w", err)
	}
	// "" means the flag was never passed: job retention stays entirely on
	// the fixed 7-day window run by the 60s pass of the web server and of each
	// running `rush run` loop, and at its start (doc sec.3.7) -- this step is
	// opt-in, not a second default-7d trigger every plain `sessions gc`
	// invocation would also pay for.
	var (
		jobsOlderThan time.Duration
		purgeJobs     bool
	)
	if jobsOlderThanStr != "" {
		jobsOlderThan, err = parseDurationDays(jobsOlderThanStr)
		if err != nil {
			return fmt.Errorf("--jobs-older-than: %w", err)
		}
		// A5: an age <= 0 makes the retention cutoff "now or later", purging
		// terminal rows regardless of how recent -- including unreacted debt
		// that just hasn't been read yet. Reject outright rather than letting
		// an operator typo (or an intentional "purge everything now") nuke
		// live obligations.
		if jobsOlderThan <= 0 {
			return fmt.Errorf("--jobs-older-than: must be a positive duration, got %q", jobsOlderThanStr)
		}
		purgeJobs = true
	}

	a, err := setup(cmd)
	if err != nil {
		return err
	}
	defer a.Shutdown()

	sessions, err := a.Sessions.ListAll(cmd.Context())
	if err != nil {
		return fmt.Errorf("failed to list sessions: %w", err)
	}

	// Build a set of existing session IDs for orphan detection.
	existingIDs := make(map[string]struct{}, len(sessions))
	for _, s := range sessions {
		existingIDs[s.ID] = struct{}{}
	}

	now := time.Now()
	var toDelete []sessbatch.GcItem
	inTree := map[string]bool{}

	for _, s := range sessions {
		age := now.Sub(time.Unix(s.CreatedAt, 0))
		reason := classifyForGC(s, age, existingIDs, olderThan)
		if reason == "" {
			continue
		}
		// A tree session is listed only if its own database allows it.
		resident, protection := sesslocks.TreeSessionProtection(cmd.Context(), a, s.ID)
		if protection != "" {
			fmt.Fprintf(os.Stderr, "kept session %s (%s): %s\n", cliout.Short(session.HashID(s.ID)), cliout.Truncate(s.Title, 40), protection)
			continue
		}
		inTree[s.ID] = resident
		toDelete = append(toDelete, sessbatch.GcItem{
			ID:       s.ID,
			Title:    s.Title,
			AgeHours: age.Hours(),
			Reason:   reason,
		})
	}

	// Cap deletions if --max-sessions is set.
	if maxSessions > 0 && len(toDelete) > maxSessions {
		toDelete = toDelete[:maxSessions]
	}

	// Never collect a session that owns live or unknown batch work (or
	// unreacted batch debt); each keep is reported.
	toDelete = sessbatch.GcDropBatchProtected(a, toDelete)
	toDelete = sessbatch.GcDropServiceBatchOwners(cmd.Context(), a, toDelete, sessions)
	toDelete = gcDropMaintenanceProtected(cmd.Context(), a, toDelete)

	// --jobs-older-than: independent of the session-collection rules above
	// and of --max-sessions (which only bounds SESSION deletions) -- runs
	// regardless of whether any session was collected, so `sessions gc
	// --jobs-older-than` with nothing to collect on the session side still
	// performs job retention. The batch retention API (R10c) owns the
	// cutoff policy; no legacy ledger table is queried.
	var batchAffectedTotal int64
	if purgeJobs && sesslocks.HasTreeSessions(cmd.Context(), a) {
		fmt.Fprintln(os.Stderr, "note: --jobs-older-than does not purge batch work of tree sessions")
	}
	if purgeJobs {
		batchAffected, batchErr := sessbatch.GcBatchRetention(cmd.Context(), a, dryRun, jobsOlderThan)
		if batchErr != nil {
			return fmt.Errorf("--jobs-older-than (batch retention): %w", batchErr)
		}
		batchAffectedTotal = batchAffected
		if asJSON {
			if err := json.NewEncoder(os.Stdout).Encode(gcBatchRetentionSummary{
				Kind: "batch_retention", DryRun: dryRun, OlderThan: jobsOlderThanStr, BatchNodes: batchAffected,
			}); err != nil {
				return err
			}
		}
		if !asJSON && batchAffected > 0 {
			verb := "would purge"
			if !dryRun {
				verb = "purged"
			}
			fmt.Fprintf(os.Stderr, "%s %d expired batch node row(s)\n", verb, batchAffected)
		}
	}

	if len(toDelete) == 0 {
		if !asJSON {
			fmt.Println("(nothing to collect)")
		}
		if batchAffectedTotal == 0 {
			return nil
		}
	}

	// Rule 1's classification is exactly MessageCount == 0 (classifyForGC)
	// and deliberately does NOT consider message roles: message_count is a
	// plain row count maintained by unconditional insert/delete triggers,
	// so a session holding only system messages has MessageCount > 0 and
	// is kept.

	deletedSessions := 0
	for _, item := range toDelete {
		if dryRun {
			if asJSON {
				if err := json.NewEncoder(os.Stdout).Encode(item); err != nil {
					return err
				}
			} else {
				fmt.Fprintf(os.Stderr, "would delete session %s (%s): %s\n", cliout.Short(session.HashID(item.ID)), cliout.Truncate(item.Title, 40), item.Reason)
			}
			continue
		}

		if protectionReason := liveOwnerProtection(cmd.Context(), a, item.ID); protectionReason != "" {
			fmt.Fprintf(os.Stderr, "kept session %s (%s): %s\n", cliout.Short(session.HashID(item.ID)), cliout.Truncate(item.Title, 40), protectionReason)
			continue
		}
		remove := a.Sessions.Delete
		if inTree[item.ID] {
			remove = func(ctx context.Context, id string) error { return sesslocks.DeleteTreeSession(ctx, a, id) }
		}
		if err := remove(cmd.Context(), item.ID); err != nil {
			fmt.Fprintf(os.Stderr, "warning: failed to delete session %s: %v\n", item.ID, err)
			continue
		}
		deletedSessions++
		if asJSON {
			if err := json.NewEncoder(os.Stdout).Encode(item); err != nil {
				return err
			}
		} else {
			fmt.Fprintf(os.Stderr, "deleted session %s (%s): %s\n", cliout.Short(session.HashID(item.ID)), cliout.Truncate(item.Title, 40), item.Reason)
		}
	}

	if !asJSON {
		prefix := "would delete"
		if !dryRun {
			prefix = "deleted"
		}
		fmt.Fprintf(os.Stderr, "%s %d session(s)\n", prefix, map[bool]int{true: len(toDelete), false: deletedSessions}[dryRun])
	}

	// Reclaim only after actual deletions. Liveness is a fail-closed skip, not
	// a failure of the already-completed deletion command.
	if !dryRun && !noReclaim && (deletedSessions > 0 || batchAffectedTotal > 0) {
		stats, err := dbconn.Stats(cmd.Context(), a.DB())
		if err != nil {
			return fmt.Errorf("read session store mode: %w", err)
		}
		shouldReclaim := dbconn.ShouldReclaim(stats) ||
			(stats.AutoVacuum == "NONE" && dbconn.ReclaimThresholdExceeded(stats))
		if !shouldReclaim {
			return nil
		}
		batchOffenders, batchErr := sessbatch.CompactBatchLiveSessions(cmd.Context(), a, a.Config().Options.DataDirectory)
		if batchErr != nil {
			if !asJSON {
				fmt.Fprintf(os.Stderr, "reclaim skipped: live work could not be verified (%v)\n", batchErr)
			}
			return nil
		}
		if len(batchOffenders) > 0 {
			if !asJSON {
				fmt.Fprintf(os.Stderr, "reclaim skipped: live work (%s)\n", strings.Join(batchOffenders, ", "))
			}
			return nil
		}
		if liveErr := sesskit.ReclaimLiveWorkRefusal(a.Config().Options.DataDirectory, reclaimOwnHostID(a)); liveErr != nil {
			if !asJSON {
				fmt.Fprintf(os.Stderr, "reclaim skipped: live work (%v)\n", liveErr)
			}
			return nil
		}
		if stats.AutoVacuum == "NONE" {
			if !asJSON {
				// Setup resolved --cwd to an absolute path and changed into it; the working directory is the right target for a copied command.
				cwd, _ := os.Getwd()
				fmt.Fprintf(os.Stderr, "session store: %d free pages; estimated reclaim %s; run 'rush sessions compact --data-dir %q --cwd %q'\n", stats.FreelistCount, sesskit.HumanBytes(stats.FreeBytes), a.Config().Options.DataDirectory, cwd)
			}
			return nil
		}
		if !asJSON {
			fmt.Fprintf(os.Stderr, "reclaiming eligible free pages: %d (%s)\n", stats.FreelistCount, sesskit.HumanBytes(stats.FreeBytes))
		}
		if err := sesskit.ReclaimStore(cmd.Context(), a.DB(), false, func(format string, args ...any) { fmt.Fprintf(os.Stderr, format, args...) }); err != nil {
			if sesskit.IsCheckpointBusy(err) {
				if !asJSON {
					fmt.Fprintln(os.Stderr, "free pages were released; the file shrinks at the next WAL checkpoint (a reader holds the WAL now)")
				}
				return nil
			}
			return fmt.Errorf("reclaim session store: %w", err)
		}
	}

	return nil
}

func reclaimOwnHostID(a *app.App) string {
	if a == nil || a.BatchHostStore() == nil {
		return ""
	}
	return a.BatchHostStore().HostID()
}

// classifyForGC returns a human-readable reason if the session should be
// garbage-collected, or "" if it should be kept.
func classifyForGC(s session.Session, age time.Duration, existingIDs map[string]struct{}, olderThan time.Duration) string {
	// Rule 2: ping- sessions older than 1 hour.
	if strings.HasPrefix(s.ID, "ping-") && age > 1*time.Hour {
		return "ping session older than 1 hour"
	}

	// Rule 3: orphaned child sessions older than 24h.
	if s.ParentSessionID != "" {
		if _, ok := existingIDs[s.ParentSessionID]; !ok && age > 24*time.Hour {
			return "orphaned child session (parent deleted)"
		}
	}

	// Rule 1: old sessions with zero messages.
	if age > olderThan && s.MessageCount == 0 {
		return "empty session older than threshold"
	}

	return ""
}

// parseDurationDays parses a duration string like "7d", "3d", "24h", or
// standard Go duration formats.
func parseDurationDays(s string) (time.Duration, error) {
	if s == "" {
		return 7 * 24 * time.Hour, nil
	}
	if strings.HasSuffix(s, "d") {
		days := strings.TrimSuffix(s, "d")
		// strconv.Atoi, not fmt.Sscanf: Sscanf parses the leading digits and
		// reports no error for the remainder, so "7dd" trimmed to "7d" parsed
		// as 7 and was silently accepted as a week. Same partial-parse class
		// as the --since bug fixed in parsePlainInt.
		d, err := strconv.Atoi(days)
		if err != nil {
			return 0, fmt.Errorf("invalid duration %q: %w", s, err)
		}
		return time.Duration(d) * 24 * time.Hour, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, fmt.Errorf("invalid duration %q: %w", s, err)
	}
	return d, nil
}
