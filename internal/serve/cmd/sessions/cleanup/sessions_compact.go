package sessclean

// `rush sessions compact` (task #1161): explicit SQLite VACUUM of the
// shared session store. Deletions (`sessions gc`/`purge`, `sessions delete`)
// hand pages back to SQLite's freelist but never shrink the file; this
// command rebuilds it. Nothing runs automatically — every invocation is
// an explicit operator request.

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/fs/filelock"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	cliout "github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit/out"
	sesslocks "github.com/PHPCraftdream/rush/internal/serve/cmd/sessions/live/locks"
	sessbatch "github.com/PHPCraftdream/rush/internal/serve/cmd/sessions/report/batch"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/sessions/sesskit"
	"github.com/PHPCraftdream/rush/internal/session"
	sessionlock "github.com/PHPCraftdream/rush/internal/session/proc/sessionlock"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	"github.com/PHPCraftdream/rush/internal/store/db/dbconn"
	"github.com/PHPCraftdream/rush/internal/store/db/storepath"
	"github.com/spf13/cobra"
)

var sessionsCompactCmd = &cobra.Command{
	Use:   "compact [session]",
	Args:  cobra.RangeArgs(0, 1),
	Short: "Compact a session history or reclaim store space with SQLite VACUUM",
	Long: `Rebuild the session store with SQLite VACUUM to return freed pages to the
filesystem.

Deleting sessions moves pages to the freelist. INCREMENTAL stores reclaim large
free lists after purge/gc when they exceed 20% of file size or 256 MiB; use
--no-reclaim to skip the reclaim and legacy NONE-store hint. Older NONE stores
are left untouched until this explicit command converts them and runs VACUUM.

While it runs the database is locked for writes for the duration of the
operation (typically seconds for a database whose live data is tens of
MB). A migrate.lock is held for the whole run, so new rush processes
(web server, "rush run") started against the same data directory wait at
startup until the compaction finishes. Refusals:

  - live rush hosts (hosts/*.lock probes) or live session locks
    (locks/session-*.lock inspected like "sessions locks") refuse conversion
    of a legacy NONE store; --force cannot bypass that conversion safety gate;
  - for an already-INCREMENTAL store, --force skips ONLY these two checks
    (host and session locks); live/unknown batch work always refuses;
  - the startup migrate.lock and a busy WAL checkpoint (another
    connection with an open transaction) are NEVER bypassed, even with --force;
  - free disk space is checked in advance on both the data volume and the
    temp volume: roughly 2x the live data plus the current WAL plus a
    64 MB reserve is needed; a refusal reports the required and available
    space.

Known blind spot: a rush process that holds an open database pool but
registers no host lock and no session lock is invisible to the liveness
gates. As of this writing the web server registers its host lock lazily —
only when it first claims batch work (internal/app) — so an IDLE web server
with no claimed work is exactly such an invisible process. SQLite still
protects the file itself (the idle server's writers get SQLITE_BUSY after
the 30s busy timeout), and the checkpoint gate catches an open transaction,
but a wedged idle server may leave the compaction unable to truncate the WAL.
Stop other rush processes on this data directory for a clean run.

Use --dry-run to print the current size, freelist, estimated result and the
liveness-gate verdicts without compacting (the only side effect is a WAL
checkpoint truncation). Use --json for one machine-readable summary. The
--force flag bypasses host/session-lock checks only on already-INCREMENTAL
stores; it cannot bypass the live-work checks needed for legacy conversion.

With a session ID, compact its conversation history instead. The default
role is worker; --role also accepts smart, fast, or reviewer. Each requested
role resolves from the session's matching role override first, then the
configured role slot. Only direct providers are supported; a role resolving to
local-cli is refused without native tools or authority bypass. A missing,
unavailable, or unsupported requested role is an error with no fallback. Live or unreadable ownership state is refused, and busy
admission does not queue a later compaction. Session mode uses normal summary
persistence, including its cancellation and failure cleanup behavior;
--dry-run, --force and --json are database-only options. Summary input capacity
is not guaranteed; provider errors leave the existing history available.`,
	Example: `
# What would be reclaimed, without touching anything
rush sessions compact --dry-run

# Compact the database
rush sessions compact

# Machine-readable summary
rush sessions compact --json

# Compact one conversation with the worker model
rush sessions compact my-session
rush sessions compact my-session --role reviewer
  `,
	RunE: sessionsCompactCmdRun,
}

var sessionsCompactFlagsOnce sync.Once

func NewSessionsCompactCmd() *cobra.Command {
	sessionsCompactFlagsOnce.Do(func() {
		sessionsCompactCmd.Flags().Bool("dry-run", false, "Print size, freelist, estimate and gate verdicts without compacting")
		sessionsCompactCmd.Flags().Bool("force", false, "Compact despite live rush hosts or live session locks (their writers may fail with SQLITE_BUSY); never bypasses migrate.lock or a busy WAL checkpoint")
		sessionsCompactCmd.Flags().Bool("json", false, "Emit a single JSON summary object instead of text")
		sessionsCompactCmd.Flags().String("role", "worker", "Model role used for session-history compaction (smart, fast, worker, or reviewer)")
	})
	return cmdkit.DeepFreshCmd(sessionsCompactCmd)
}

// compactDiskFreeBytes is injectable so refusal tests can exercise the real
// insufficient-space command gate.
var compactDiskFreeBytes = dbconn.DiskFreeBytes

var (
	// compactMinReclaimBytes: below this much freelist the command prints
	// "nothing to reclaim" and exits 0 without running VACUUM.
	compactMinReclaimBytes = int64(1 << 20)
	// compactReserveBytes computes the free disk space a compaction needs:
	// a temp copy of the live pages (VACUUM's temp store) plus the current
	// WAL plus a fixed reserve.
	compactReserveBytes = func(liveBytes, walBytes int64) int64 {
		return 2*liveBytes + walBytes + 64<<20
	}
)

// compactResult is the --json summary object.
type compactResult struct {
	Path           string `json:"path"`
	DryRun         bool   `json:"dry_run"`
	BeforeBytes    int64  `json:"before_bytes"`
	BeforeFree     int64  `json:"before_free_bytes"`
	AfterBytes     int64  `json:"after_bytes"`
	AfterFree      int64  `json:"after_free_bytes"`
	ReclaimedBytes int64  `json:"reclaimed_bytes"`
	DurationMS     int64  `json:"duration_ms"`
}

func sessionsCompactConversation(cmd *cobra.Command, sessionArg, roleArg string) error {
	a, err := cmdkit.SetupAppLite(cmd)
	if err != nil {
		return err
	}
	defer a.Shutdown()
	sess, err := cmdkit.ResolveSessionID(cmd.Context(), a.Sessions, sessionArg)
	if err != nil {
		return err
	}
	activity, err := a.SessionActivity(cmd.Context(), sess.ID)
	if err != nil {
		return fmt.Errorf("cannot verify session ownership: %w", err)
	}
	if sesskit.KindIsLive(activity.Verdict.Kind) || len(activity.Facts.Unreadable) > 0 {
		return fmt.Errorf("session %s is still being worked on; stop it before compacting", sess.ID)
	}
	if a.AgentCoordinator != nil {
		return fmt.Errorf("standalone summary is not available in this setup")
	}
	summarizer := agent.NewStandaloneSummarizer(a.Store(), a.Sessions, a.Messages)
	if err := summarizer.SummarizeWithRole(cmd.Context(), sess.ID, config.SelectedModelType(roleArg)); err != nil {
		return err
	}
	fmt.Fprintf(cmd.OutOrStdout(), "compacted session %s (%s) with %s model\n", sess.ID, cliout.Short(coresession.HashID(sess.ID)), roleArg)
	return nil
}

func sessionsCompactCmdRun(cmd *cobra.Command, args []string) error {
	dryRun, _ := cmd.Flags().GetBool("dry-run")
	force, _ := cmd.Flags().GetBool("force")
	asJSON, _ := cmd.Flags().GetBool("json")
	role, _ := cmd.Flags().GetString("role")
	if cmd.Flags().Changed("role") && !agent.SummaryRoleAllowed(config.SelectedModelType(role)) {
		return fmt.Errorf("unsupported summary role %q", role)
	}
	if len(args) == 1 {
		if cmd.Flags().Changed("dry-run") || cmd.Flags().Changed("force") || cmd.Flags().Changed("json") {
			return fmt.Errorf("--dry-run, --force, and --json apply only to database compaction")
		}
		return sessionsCompactConversation(cmd, args[0], role)
	}
	if len(args) != 0 {
		return fmt.Errorf("compact accepts zero arguments for the session database or one session ID for conversation history")
	}
	if cmd.Flags().Changed("role") {
		return fmt.Errorf("--role applies only when compacting a session conversation")
	}

	a, err := cmdkit.SetupAppLite(cmd)
	if err != nil {
		return err
	}
	defer a.Shutdown()

	ctx := cmd.Context()
	if sesslocks.HasTreeSessions(ctx, a) {
		fmt.Fprintln(os.Stderr, "note: tree session databases are not compacted, only the shared store")
	}
	dataDir := a.Config().Options.DataDirectory
	dbPath := storepath.ActivePath(dataDir)
	conn := a.DB()

	before, err := dbconn.Stats(ctx, conn)
	if err != nil {
		return fmt.Errorf("read database stats: %w", err)
	}

	result := compactResult{
		Path:        dbPath,
		DryRun:      dryRun,
		BeforeBytes: before.Bytes,
		BeforeFree:  before.FreeBytes,
	}

	// First line of the human output is always the database path: with the
	// shared data directory (#1143) it is not necessarily the .rush next
	// to the cwd.
	if !asJSON {
		fmt.Printf("database: %s\n", dbPath)
	}

	if before.AutoVacuum == "INCREMENTAL" && before.FreeBytes < compactMinReclaimBytes {
		if asJSON {
			return json.NewEncoder(os.Stdout).Encode(result)
		}
		fmt.Println("nothing to reclaim")
		return nil
	}

	// Gates 3-4: live hosts and live session locks. A legacy NONE-to-INCREMENTAL
	// conversion refuses these unconditionally; --force remains limited to the
	// existing already-INCREMENTAL VACUUM path.
	hostOffenders, hostErr := compactLiveHosts(dataDir, compactOwnHostID(a))
	sessionOffenders, sessionErr := compactLiveSessionLocks(dataDir)
	// Flag ON (R12-B part 2): sessions owning live or unknown batch work are
	// a gate of their own. It is NEVER bypassed -- not by --force (whose
	// documented scope is host and session locks only) and not in a real run;
	// in a dry run it is only reported.
	batchOffenders, batchGateErr := sessbatch.CompactBatchLiveSessions(ctx, a, dataDir)
	if batchGateErr != nil {
		return batchGateErr
	}
	if !dryRun && len(batchOffenders) > 0 {
		return fmt.Errorf("refusing to compact: %d session(s) own live or unknown batch work: %s; resolve the batch work first (e.g. rush sessions jobs <id> / rush batch stop)",
			len(batchOffenders), strings.Join(batchOffenders, ", "))
	}
	if !dryRun {
		if err := compactLiveWorkRefusal(before.AutoVacuum == "NONE", force, hostErr, hostOffenders, sessionErr, sessionOffenders); err != nil {
			return err
		}
	}

	// Gate 5: a busy checkpoint is the last SQLite-level check. It is
	// never bypassed — not in a real run, not with --force. In a dry run
	// the checkpoint's only effect is truncating the -wal sidecar; the
	// main database file is not modified.
	busyErr := dbconn.CheckpointTruncate(ctx, conn)

	live := before.LiveBytes()
	need := compactReserveBytes(live, before.WALBytes)
	freeData, totalData, dfErr := compactDiskFreeBytes(dataDir)
	if dfErr == nil {
		// The VACUUM's temp store lives in the temp directory (temp_store
		// is switched to FILE for the run), so that volume needs room too.
		var freeTemp, totalTemp uint64
		freeTemp, totalTemp, dfErr = compactDiskFreeBytes(os.TempDir())
		if freeTemp < freeData {
			freeData = freeTemp
		}
		if totalTemp < totalData {
			totalData = totalTemp
		}
	}

	if dryRun {
		if !asJSON {
			fmt.Printf("before: %s (free pages %s, %d%%)\n",
				humanBytes(before.Bytes), humanBytes(before.FreeBytes), percentOf(before.FreeBytes, before.Bytes))
			fmt.Printf("after (estimated): %s (live data)\n", humanBytes(live))
			if dfErr != nil {
				fmt.Printf("disk space: unavailable (%v)\n", dfErr)
			} else {
				fmt.Printf("disk space needed: %s; free: %s\n", humanBytes(need), humanBytes(int64(freeData)))
			}
			fmt.Printf("gates: hosts %s; session locks %s; wal checkpoint %s\n",
				compactGateVerdict(hostErr, hostOffenders),
				compactGateVerdict(sessionErr, sessionOffenders),
				compactGateVerdict(busyErr, nil))
			if batchOffenders != nil {
				if len(batchOffenders) > 0 {
					fmt.Printf("batch gate: LIVE (%s)\n", strings.Join(batchOffenders, ", "))
				} else {
					fmt.Println("batch gate: clear")
				}
			}
		} else {
			result.AfterBytes = live
			if dfErr == nil {
				result.AfterFree = int64(freeData)
			}
			if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
				return err
			}
		}
		return nil
	}

	if busyErr != nil {
		return fmt.Errorf("refusing to compact: %w", busyErr)
	}
	if err := compactSpaceRefusal(dfErr, need, freeData, totalData); err != nil {
		return err
	}

	// Gate 2: hold migrate.lock for the rest of the run so new rush
	// processes wait at startup instead of writing mid-VACUUM. Strictly
	// AFTER Connect (the setup above): connect() itself takes this lock,
	// so grabbing it first would deadlock against our own startup. Never
	// bypassed, not even with --force.
	migrateLock, err := filelock.TryAcquireFileLock(filepath.Join(dataDir, "migrate.lock"))
	if err != nil {
		return fmt.Errorf("refusing to compact: migrate.lock is held (a rush process may be starting on this database); retry when it is free: %w", err)
	}
	defer migrateLock.Release()

	start := time.Now()
	after, err := dbconn.Compact(ctx, conn)
	if err != nil {
		return fmt.Errorf("compact failed (the database is left unchanged): %w", err)
	}
	elapsed := time.Since(start)

	result.AfterBytes = after.Bytes
	result.AfterFree = after.FreeBytes
	result.ReclaimedBytes = before.Bytes - after.Bytes
	result.DurationMS = elapsed.Milliseconds()

	if asJSON {
		return json.NewEncoder(os.Stdout).Encode(result)
	}
	fmt.Printf("before: %s (free pages %s, %d%%)\n",
		humanBytes(before.Bytes), humanBytes(before.FreeBytes), percentOf(before.FreeBytes, before.Bytes))
	fmt.Printf("after: %s (free pages %s)\n", humanBytes(after.Bytes), humanBytes(after.FreeBytes))
	fmt.Printf("reclaimed %s in %.1fs\n", humanBytes(result.ReclaimedBytes), elapsed.Seconds())
	return nil
}

// compactLiveWorkRefusal refuses unverified or active host/session locks for
// legacy conversion; force only relaxes these gates on already-incremental stores.
func compactLiveWorkRefusal(convertingLegacy, force bool, hostErr error, hosts []string, sessionErr error, sessions []string) error {
	if !force || convertingLegacy {
		if err := compactGateRefusal(hostErr, hosts, sessionErr, sessions); err != nil {
			if convertingLegacy && force {
				return fmt.Errorf("refusing legacy store conversion: --force cannot bypass live-work checks: %w", err)
			}
			return err
		}
	}
	return nil
}

// compactGateRefusal turns host/session-lock findings into the documented refusal.
// Probe errors refuse as well: an unverifiable liveness check is not a pass.
func compactGateRefusal(hostErr error, hosts []string, sessionErr error, sessions []string) error {
	var parts []string
	if hostErr != nil {
		parts = append(parts, fmt.Sprintf("host locks could not be probed: %v", hostErr))
	} else if len(hosts) > 0 {
		parts = append(parts, fmt.Sprintf("%d live rush host(s): %s", len(hosts), strings.Join(hosts, ", ")))
	}
	if sessionErr != nil {
		parts = append(parts, fmt.Sprintf("session locks could not be inspected: %v", sessionErr))
	} else if len(sessions) > 0 {
		parts = append(parts, fmt.Sprintf("%d live session lock(s): %s", len(sessions), strings.Join(sessions, ", ")))
	}
	if len(parts) == 0 {
		return nil
	}
	return fmt.Errorf("refusing to compact: %s; stop them or re-run with --force", strings.Join(parts, "; "))
}

func compactGateVerdict(err error, offenders []string) string {
	switch {
	case err != nil:
		return "UNKNOWN (" + err.Error() + ")"
	case len(offenders) > 0:
		return fmt.Sprintf("LIVE (%s)", strings.Join(offenders, ", "))
	default:
		return "clear"
	}
}

// compactSpaceRefusal refuses when the free-disk-space probe failed or
// came back short of the reservation, with the numbers in the message.
func compactSpaceRefusal(probeErr error, need int64, free uint64, total uint64) error {
	if probeErr != nil {
		return fmt.Errorf("refusing to compact: cannot verify free disk space: %w", probeErr)
	}
	if int64(free) < need {
		return fmt.Errorf("refusing to compact: not enough free disk space: need ~%s (2x live data + wal + reserve), free %s of %s",
			humanBytes(need), humanBytes(int64(free)), humanBytes(int64(total)))
	}
	return nil
}

// compactLiveHosts probes every hosts/*.lock under dataDir with the
// shared, non-acquiring probe: Alive and Unknown both refuse — an
// unverifiable host could be mid-write.
func compactOwnHostID(a *app.App) string {
	if a == nil || a.BatchHostStore() == nil {
		return ""
	}
	return a.BatchHostStore().HostID()
}

func compactLiveHosts(dataDir string, ownHostID ...string) ([]string, error) {
	self := ""
	if len(ownHostID) > 0 {
		self = ownHostID[0]
	}
	entries, err := os.ReadDir(sessionhosts.HostsDir(dataDir))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var offenders []string
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".lock" {
			continue
		}
		path := filepath.Join(sessionhosts.HostsDir(dataDir), entry.Name())
		hostID := strings.TrimSuffix(entry.Name(), filepath.Ext(entry.Name()))
		// The compact command's own App may hold this process-local host lock;
		// it cannot be a concurrent writer. Never exempt foreign live hosts.
		if self != "" && hostID == self {
			continue
		}
		status, err := sessionhosts.ProbeHostLockShared(path)
		if err != nil {
			offenders = append(offenders, fmt.Sprintf("%s (probe error: %v)", entry.Name(), err))
			continue
		}
		if status != session.HostStatusDead {
			offenders = append(offenders, entry.Name())
		}
	}
	return offenders, nil
}

// compactLiveSessionLocks inspects every locks/session-*.lock under
// dataDir exactly like `sessions locks` does (InspectSessionLock, with its
// bounded PID fallback): a lock whose holder is live refuses the run.
func compactLiveSessionLocks(dataDir string) ([]string, error) {
	entries, err := os.ReadDir(filepath.Join(dataDir, "locks"))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var offenders []string
	for _, entry := range entries {
		if entry.IsDir() || !fileStemMatches(entry.Name(), "session-", ".lock") {
			continue
		}
		id := trimAffixes(entry.Name(), "session-", ".lock")
		state := sessionlock.InspectSessionLock(dataDir, id, sessionlock.LockStaleDuration)
		if state.StatErr != nil {
			offenders = append(offenders, fmt.Sprintf("%s (stat error: %v)", id, state.StatErr))
			continue
		}
		if state.Live {
			offenders = append(offenders, fmt.Sprintf("%s (pid %d)", id, state.PID))
		}
	}
	return offenders, nil
}

func fileStemMatches(name, prefix, suffix string) bool {
	return len(name) > len(prefix)+len(suffix) &&
		name[:len(prefix)] == prefix &&
		name[len(name)-len(suffix):] == suffix
}

func trimAffixes(name, prefix, suffix string) string {
	return name[len(prefix) : len(name)-len(suffix)]
}

// CompactHint prints the exact compact command and estimate for a legacy
// NONE-mode database whose freelist exceeds either reclaim threshold.
func CompactHint(ctx context.Context, conn *sql.DB) {
	sesskit.CompactHint(ctx, conn)
}

func humanBytes(v int64) string {
	return sesskit.HumanBytes(v)
}

func percentOf(part, total int64) int {
	return sesskit.PercentOf(part, total)
}
