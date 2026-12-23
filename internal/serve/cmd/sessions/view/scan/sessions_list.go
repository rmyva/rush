package sessscan

// The `sessions list` subcommand: table / NDJSON listing of top-level
// sessions. The STATUS column is the one session-activity classifier's
// verdict (App.SessionActivityBatch), the same verdicts `sessions why`
// prints -- there is no second status machinery here.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	"github.com/PHPCraftdream/rush/internal/config/domains/datadir"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	cliout "github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit/out"
	runwtree "github.com/PHPCraftdream/rush/internal/serve/cmd/run/wtree"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/sessions/sesskit"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/sessions/sessobs"
	"github.com/PHPCraftdream/rush/internal/session/heartbeat"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	sessionfacts "github.com/PHPCraftdream/rush/internal/session/state/sessionfacts"
	sessionnotice "github.com/PHPCraftdream/rush/internal/session/state/sessionnotice"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/spf13/cobra"
)

var sessionsListCmd = &cobra.Command{
	Use:   "list",
	Args:  cobra.NoArgs,
	Short: "List all top-level sessions",
	Long: `List all top-level (non-child) sessions in this workspace.

Without --json the output is a fixed-width table; with --json each line is
one JSON object suitable for jq / streaming consumers.

Cross-store enumeration (--all-stores / --store):

DISCOVERED: the configured/selected data directory (options.data_directory
or the workspace default, worktree shared and dev-isolated selection
included), every <main-checkout>/.rush/agent-dbs/<slug>/.rush isolated
store (--isolated-store), and every rush worktree's .rush / .rush/dev
data directory that exists on disk. A discovered directory that holds no
session store file is skipped: it has no sessions and is not an error.
NOT DISCOVERED: a store another run created with its own --data-dir — pass
it explicitly as --store <path> (a --data-dir given to this command is
searched as the selected store). Nothing is ever created, locked or written:
every store is opened strictly read-only.

With --all-stores or --store, ONE table is printed across all discovered
stores, ordered by last activity (newest first), with columns SESSION,
WORKTREE, BRANCH, STATE, LAST ACTIVITY, ELAPSED, STORE. STATE is one of
running (the same live evidence ` + "`sessions status`" + ` reads: a held session
lock, a live ` + "`rush run`" + ` driver marker or running
batch work), waiting (its heartbeat reports a future provider rate-limit
deadline), finished (optionally "finished (exit <reason>)" when an exit
state is recorded, or "finished (driver died)" when the driver process is
gone and left work open: continue the session to resume it), or
"unreadable: <reason>" for a store that exists but could not be read (the
listing never aborts on such a store) or for a session whose liveness facts
could not be read in time.
--since <duration> omits rows whose last activity is older; --state
(repeatable) filters by the classified state
(running/waiting/finished/unreadable).

With --json, each row is one NDJSON object with the stable snake_case
fields: session, worktree, branch, state, last_activity, elapsed_seconds,
store.`,
	Example: `
# Human-readable table
rush sessions list

# Machine-readable (one object per line)
rush sessions list --json | jq 'select(.message_count > 0)'

# All known stores across worktrees and isolated stores
rush sessions list --all-stores
  `,
	RunE: func(cmd *cobra.Command, args []string) error {
		asJSON, _ := cmd.Flags().GetBool("json")
		// Cross-store enumeration (additive): with --all-stores or any
		// --store, one table spans every discovered store. Without them
		// the pre-existing single-store behavior below is untouched and
		// its output stays byte-identical.
		allStores, _ := cmd.Flags().GetBool("all-stores")
		storeOverrides, _ := cmd.Flags().GetStringSlice("store")
		if allStores || len(storeOverrides) > 0 {
			since, _ := cmd.Flags().GetDuration("since")
			states, _ := cmd.Flags().GetStringSlice("state")
			return runCrossStoreList(cmd, asJSON, since, states, storeOverrides)
		}
		// Keep the config-only models-integrity gate setupApp applied; the
		// store itself is then opened by the strictly read-only observer:
		// the same selected store setupApp would pick, mode=ro — no
		// writer-init/migrate lock, no migration, no recovery. A
		// missing/incompatible/locked store is reported unavailable instead
		// of being created.
		cwd, err := cmdkit.ResolveCwd(cmd)
		if err != nil {
			return err
		}
		if err := cmdkit.CheckObserverGatesAt(cwd, cmd); err != nil {
			return err
		}
		dataDir, err := sessobs.ResolveDataDirFrom(cwd, cmd)
		if err != nil {
			return err
		}
		obs, err := sessobs.Open(cmd.Context(), dataDir)
		if err != nil {
			return err
		}
		defer obs.Close()
		a := obs.App

		sessions, err := a.Sessions.List(cmd.Context())
		if treestore.IsUnreadable(err) {
			fmt.Fprintln(cmd.ErrOrStderr(), "warning: the list is incomplete:", err)
		} else if err != nil {
			return fmt.Errorf("failed to list sessions: %w", err)
		}

		// Filter out internal child sessions (sub-agents, title-generators).
		visible := sessions[:0]
		for _, s := range sessions {
			if s.ParentSessionID != "" {
				continue
			}
			visible = append(visible, s)
		}
		sessions = visible

		// Order by delegation-subtree activity (#1130): a busy child keeps
		// its root on top without the child ever writing the parent's
		// updated_at. A failed activity read degrades to the row's own
		// timestamp (the unsorted order is still valid output).
		sesskit.OrderBySubtreeActivity(cmd.Context(), a.Sessions, sessions)

		// One classifier for the whole list (R-ACT): every STATUS comes from
		// App.SessionActivityBatch -- the same verdicts `sessions why` prints --
		// with no per-session promotion layers. The verdict renders through
		// the one shared STATUS label (sessionStatusLabel,
		// sessions_status_label.go): in turn / between turns -> "running"
		// (live work), delegating -> "delegating", crashed -> "crashed"; an
		// ended session renders from its recorded ended_reason -- "done" for
		// the known vocabulary, "paused: provider peak hours" for
		// peak_hours, anything unknown verbatim (never "done"); idle ->
		// blank (at rest). A live status with a recorded ended_reason is
		// annotated "(exit <reason>)" so list surfaces the same exit fact
		// `sessions status` reports. In-process knowledge (the coordinator's parked-delegation
		// registry) is deliberately not consulted: a parked delegation keeps
		// its own live batch root, so another process sees the same
		// verdict (decision 9).
		ids := idsOf(sessions)
		batchFacts := sesskit.BatchRuntimeFacts(cmd.Context(), a, dataDir, ids)
		var statusByID map[string]string
		var awaitingByID map[string]sessionnotice.ChildQuestion
		activities, actErr := a.SessionActivityBatch(cmd.Context(), ids)
		if actErr != nil {
			return fmt.Errorf("failed to classify sessions: %w", actErr)
		}
		statusByID, awaitingByID = sesskit.ListStatusesWithAwaiting(cmd.Context(), sesskit.SessionQuestionReaderForApp(a), activities, ids)
		for _, id := range ids {
			bf := batchFacts[id]
			st := statusByID[id]
			st += sesskit.BatchStatusAnnotation(bf)
			// A held batch question annotates the status with the
			// same "(awaiting answer)" substate the legacy path used to print.
			// The fallback also surfaces when the status is empty (at
			// rest), so a held question never renders as blank/at rest.
			if bf.HasQuestion {
				if st == "" {
					st = "batch question awaiting answer"
				} else if !strings.Contains(st, "awaiting answer") {
					st += " (awaiting answer)"
				}
			}
			statusByID[id] = st
		}

		// Additive delegation-activity annotation on delegating rows only:
		// the same word status/watch print. Column meanings stay as they
		// are; a row with no held batch evidence is untouched.
		nowUnix := time.Now().Unix()
		delegatingIDs := make([]string, 0)
		for _, id := range ids {
			bf := batchFacts[id]
			if !strings.HasPrefix(statusByID[id], "delegating") || (!bf.Live && len(bf.Roots) == 0) {
				continue
			}
			delegatingIDs = append(delegatingIDs, id)
		}
		delegationSuffix := map[string]string{}
		if len(delegatingIDs) > 0 {
			evidence := sesskit.ReadDelegationEvidence(cmd.Context(), obs, delegatingIDs)
			for _, id := range delegatingIDs {
				ev := evidence[id]
				workers := sesskit.DelegationLiveWorkerIDs(ev)
				kind, detail := sesskit.DelegationWaitForBatch(activities.ByID[id].Verdict.WaitingOn, batchFacts[id].AwaitingAnswer(), batchFacts[id].Roots)
				act := sesskit.ReduceDelegationActivity(sesskit.DelegationActivityInput{
					Evidence:   ev,
					Now:        nowUnix,
					Alive:      sesskit.DelegationWorkerLiveness(cmd.Context(), a, workers),
					Pulse:      sesskit.DelegationWorkerPulses(dataDir, workers),
					WaitKind:   kind,
					WaitDetail: detail,
				})
				delegationSuffix[id] = delegationStatusAnnotation(act)
			}
		}

		if asJSON {
			enc := json.NewEncoder(os.Stdout)
			for _, s := range sessions {
				item := makeSessionListItem(s, sesskit.SessionBudget(cmd.Context(), a.Sessions, s))
				if st := statusByID[s.ID]; st != "" {
					item.Status = st
				}
				if q, ok := awaitingByID[s.ID]; ok {
					item.AwaitingAnswer = true
					item.AwaitingChild = q.ChildSessionID
					item.AwaitingQuestion = q.Question
				}
				if bf, ok := batchFacts[s.ID]; ok {
					// A held question with no visible root and a complete read
					// must still surface, so the answer flag sits outside the
					// roots/unknown guard (false in the common no-question
					// case, so the omitempty wire shape is unchanged).
					item.BatchAwaitingAnswer = bf.AwaitingAnswer()
					if len(bf.Roots) > 0 || bf.Unknown {
						item.BatchRoots = len(bf.Roots)
						item.BatchDebt = bf.Debt
						if bf.Unknown {
							item.BatchStatus = "unknown"
						} else {
							item.BatchStatus = "live"
						}
					}
				}
				if err := enc.Encode(item); err != nil {
					return err
				}
			}
			return nil
		}

		tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
		fmt.Fprintln(tw, "HASH\tID\tTITLE\tMSGS\tSTATUS\tUPDATED\tTOKENS\tCOST")
		for _, s := range sessions {
			cost := sesskit.SessionBudget(cmd.Context(), a.Sessions, s)
			fmt.Fprint(tw, formatSessionRow(s, statusOrDash(statusByID[s.ID]+delegationSuffix[s.ID]), cost))
		}
		return tw.Flush()
	},
}

var sessionsListFlagsOnce sync.Once

// NewSessionsListCmd returns a fresh `sessions list` command.
func NewSessionsListCmd() *cobra.Command {
	sessionsListFlagsOnce.Do(func() {
		// Each flag is registered only when absent: the shared command is also
		// touched by tests (the list fixture may register --json first).
		if sessionsListCmd.Flags().Lookup("json") == nil {
			sessionsListCmd.Flags().Bool("json", false, "Emit one JSON object per line instead of a table")
		}
		// Cross-store enumeration (additive; no effect without --all-stores
		// or --store, whose absence keeps the output byte-identical).
		if sessionsListCmd.Flags().Lookup("all-stores") == nil {
			sessionsListCmd.Flags().Bool("all-stores", false, "List sessions from every discovered store (see the long help for what is and is not discovered)")
		}
		if sessionsListCmd.Flags().Lookup("store") == nil {
			sessionsListCmd.Flags().StringSlice("store", nil, "Additional store data directory to include (repeatable); implies cross-store listing")
		}
		if sessionsListCmd.Flags().Lookup("since") == nil {
			sessionsListCmd.Flags().Duration("since", 0, "With --all-stores/--store: omit rows whose last activity is older than this duration")
		}
		if sessionsListCmd.Flags().Lookup("state") == nil {
			sessionsListCmd.Flags().StringSlice("state", nil, "With --all-stores/--store: filter by classified state (running, waiting, finished, unreadable; repeatable)")
		}
	})
	return cmdkit.DeepFreshCmd(sessionsListCmd)
}

// idsOf projects the session list to the id slice the batched
// classifier takes.
func idsOf(sessions []coresession.Session) []string {
	ids := make([]string, len(sessions))
	for i, s := range sessions {
		ids[i] = s.ID
	}
	return ids
}

// listStatus maps the classifier's verdict to the STATUS-column vocabulary
// ("running" / "delegating" / "crashed" / "done"; "" = at rest) through the
// one shared label this file, `sessions why` and `sessions status` render
// from. The verdict-only shape carries no recorded end: callers holding the
// facts call sessionStatusLabel directly, so a live session's recorded exit
// is annotated instead of hidden (FIX-STATUS (a)).
func listStatus(v sessionfacts.ActivityVerdict) string {
	return sesskit.SessionStatusLabel(v, "")
}

// delegationStatusAnnotation renders the additive STATUS suffix for a
// delegating row: state plus the named worker's activity age when known.
func delegationStatusAnnotation(a sesskit.DelegationActivity) string {
	if a.State == "" {
		return ""
	}
	if a.Worker != nil && a.Worker.ActivityAgeS != nil {
		return " · " + string(a.State) + " " +
			sesskit.FormatDelegationSpan(time.Duration(*a.Worker.ActivityAgeS)*time.Second)
	}
	return " · " + string(a.State)
}

// formatSessionRow is the one table-row formatter (tab-separated fields).
func formatSessionRow(s coresession.Session, status string, cost float64) string {
	return fmt.Sprintf("%s\t%s\t%s\t%d\t%s\t%s\t%d\t$%.4f\n",
		cliout.Short(coresession.HashID(s.ID)),
		s.ID,
		cliout.Truncate(s.Title, 40),
		s.MessageCount,
		status,
		time.Unix(s.UpdatedAt, 0).Format("2006-01-02 15:04"),
		s.PromptTokens+s.CompletionTokens,
		cost,
	)
}

func statusOrDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// sessionListItem is the JSON shape of `rush sessions list --json`. Held
// as a separate struct (rather than just marshalling coresession.Session
// directly) so the wire-stable field names don't drift if coresession.Session
// gains internal fields we don't want to publish.
type sessionListItem struct {
	ID           string  `json:"id"`
	Hash         string  `json:"hash"`
	Title        string  `json:"title"`
	MessageCount int64   `json:"message_count"`
	CreatedAt    int64   `json:"created_at"`
	UpdatedAt    int64   `json:"updated_at"`
	Tokens       int64   `json:"tokens"`
	CostUSD      float64 `json:"cost_usd"`
	YoloEnabled  bool    `json:"yolo_enabled"`
	// WorkspaceRoot/GitBranch are the WS-1 audit fields (#1142 step C): the
	// canonical checkout root the session is bound to and the branch that
	// checkout was on at creation. Empty for legacy (pre-binding) rows.
	// Additive to the JSON shape.
	WorkspaceRoot string `json:"workspace_root"`
	GitBranch     string `json:"git_branch"`
	// EndedReason is how the session's last run ended (its exit_reason);
	// empty while a run is in progress or when none ever ended.
	EndedReason string `json:"ended_reason,omitempty"`
	// Status is "running" (live work: in a turn or between turns),
	// "delegating" (a live sub-agent delegation), "crashed" (a crash fact,
	// no live work), "done" (a recorded ended_reason; "paused: provider
	// peak hours" for ended_reason peak_hours; an unknown ended_reason
	// renders verbatim) or absent (at rest). A live status with a recorded
	// ended_reason is annotated "(exit <reason>)" instead of hiding it.
	// Classified by the one session-activity classifier; omitempty keeps
	// the wire shape minimal for at-rest sessions.
	Status string `json:"status,omitempty"`
	// AwaitingAnswer marks a live session whose held delegation's child
	// paused on a question (#1158): additive to the wire shape, set only
	// together with AwaitingChild/AwaitingQuestion.
	AwaitingAnswer   bool   `json:"awaiting_answer,omitempty"`
	AwaitingChild    string `json:"awaiting_child,omitempty"`
	AwaitingQuestion string `json:"awaiting_question,omitempty"`
	// Batch read fields: BatchStatus is
	// "live" (held batch root) or "unknown" (incomplete/failed read).
	BatchRoots  int    `json:"batch_roots,omitempty"`
	BatchDebt   int64  `json:"batch_debt,omitempty"`
	BatchStatus string `json:"batch_status,omitempty"`
	// BatchAwaitingAnswer marks a held batch question (or undelivered batch
	// notice) awaiting an answer; additive, flag ON only.
	BatchAwaitingAnswer bool `json:"batch_awaiting_answer,omitempty"`
}

// makeSessionListItem projects a coresession.Session into the wire-stable
// sessionListItem shape used by `rush sessions list --json`.
func makeSessionListItem(s coresession.Session, costUSD float64) sessionListItem {
	return sessionListItem{
		ID:           s.ID,
		Hash:         coresession.HashID(s.ID),
		Title:        s.Title,
		MessageCount: s.MessageCount,
		CreatedAt:    s.CreatedAt,
		UpdatedAt:    s.UpdatedAt,
		Tokens:       s.PromptTokens + s.CompletionTokens,
		// #1130: cost_usd keeps its meaning (subtree budget since the last
		// reset); the node's own ledger is shown separately where relevant.
		CostUSD:     costUSD,
		YoloEnabled: s.YoloEnabled,
		EndedReason: s.EndedReason,
		// WS-1 audit fields (#1142 step C).
		WorkspaceRoot: s.WorkspaceRoot,
		GitBranch:     s.GitBranch,
	}
}

// --- Cross-store listing (--all-stores / --store) ---
//
// One table spans every store the datadir discovery helper names. Every
// store is opened ONLY through the strictly read-only observer
// (sessobs.Open: mode=ro + PRAGMA query_only, no writer-init, no lock
// acquire, no migration); a store that cannot be read becomes an
// "unreadable" row and never aborts the command.

// crossStoreOpenBudget bounds each store's open+read so one hung store
// cannot hang the listing.
const crossStoreOpenBudget = 3 * time.Second

// crossStoreActivityBudget bounds the separate liveness read of one store.
const crossStoreActivityBudget = 10 * time.Second

// crossStoreRow is one output row of the cross-store table / NDJSON stream.
type crossStoreRow struct {
	session      string
	worktree     string
	branch       string
	state        string
	lastActivity int64
	store        string
}

// runCrossStoreList implements the --all-stores / --store path.
func runCrossStoreList(cmd *cobra.Command, asJSON bool, since time.Duration, states, storeOverrides []string) error {
	if err := validateCrossStoreStates(states); err != nil {
		return err
	}
	ctx := cmd.Context()
	cwd, err := cmdkit.ResolveCwd(cmd)
	if err != nil {
		return err
	}
	selected, err := sessobs.ResolveDataDirFrom(cwd, cmd)
	if err != nil {
		return err
	}
	mainRoot, mainErr := runwtree.MainCheckoutRoot(ctx, cwd)
	if mainErr != nil {
		// Outside a git repository there is no main checkout: discovery
		// degrades to cwd (agent-dbs and --store still work there).
		mainRoot = cwd
	}

	worktrees := sessobs.WorktreeRefsForDiscovery(ctx, mainRoot)
	cands, err := datadir.DiscoverStoreCandidates(mainRoot, selected, worktrees, storeOverrides)
	if err != nil {
		return fmt.Errorf("failed to discover stores: %w", err)
	}

	beats := crossStoreHeartbeats()
	now := time.Now()
	rows := make([]crossStoreRow, 0, len(cands))
	for _, cand := range cands {
		rows = append(rows, crossStoreRowsForStore(ctx, mainRoot, cand, worktrees, beats, now, since)...)
	}

	// Newest first; the session id breaks ties deterministically.
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].lastActivity != rows[j].lastActivity {
			return rows[i].lastActivity > rows[j].lastActivity
		}
		return rows[i].session < rows[j].session
	})
	if len(states) > 0 {
		rows = filterCrossStoreRowsByState(rows, states)
	}

	if asJSON {
		enc := json.NewEncoder(os.Stdout)
		for _, r := range rows {
			if err := enc.Encode(crossStoreListItem{
				Session:        r.session,
				Worktree:       r.worktree,
				Branch:         r.branch,
				State:          r.state,
				LastActivity:   r.lastActivity,
				ElapsedSeconds: int64(now.Sub(time.Unix(r.lastActivity, 0)).Seconds()),
				Store:          r.store,
			}); err != nil {
				return err
			}
		}
		return nil
	}

	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "SESSION\tWORKTREE\tBRANCH\tSTATE\tLAST ACTIVITY\tELAPSED\tSTORE")
	for _, r := range rows {
		elapsed := now.Sub(time.Unix(r.lastActivity, 0)).Truncate(time.Second)
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			r.session,
			statusOrDash(r.worktree),
			statusOrDash(r.branch),
			r.state,
			time.Unix(r.lastActivity, 0).Format("2006-01-02 15:04"),
			elapsed,
			r.store,
		)
	}
	return tw.Flush()
}

// crossStoreHeartbeats indexes the global heartbeat snapshots by session
// id. A read failure degrades to no heartbeat evidence (lock liveness
// still applies); this scan never acquires anything.
func crossStoreHeartbeats() map[string]heartbeat.Entry {
	entries, err := heartbeat.ReadAll()
	if err != nil {
		return nil
	}
	m := make(map[string]heartbeat.Entry, len(entries))
	for _, e := range entries {
		if e.Session != "" {
			m[e.Session] = e
		}
	}
	return m
}

// crossStoreRowsForStore reads one store read-only and returns its rows.
// An unreadable store yields exactly one row naming the reason, with
// absolute paths folded into the store's relative label. A discovered
// directory with no session store file yields no rows: it holds no
// sessions and is not an error.
func crossStoreRowsForStore(ctx context.Context, mainRoot string, cand datadir.StoreCandidate, worktrees []datadir.WorktreeRef, beats map[string]heartbeat.Entry, now time.Time, since time.Duration) []crossStoreRow {
	storeCell := cand.Label
	if rel, err := filepath.Rel(mainRoot, cand.Path); err == nil && !strings.HasPrefix(rel, "..") {
		storeCell = filepath.ToSlash(rel)
	}

	openCtx, cancel := context.WithTimeout(ctx, crossStoreOpenBudget)
	defer cancel()
	obs, err := sessobs.Open(openCtx, cand.Path)
	if err != nil {
		if errors.Is(err, sessobs.ErrStoreMissing) {
			return nil
		}
		reason := strings.ReplaceAll(err.Error(), cand.Path, storeCell)
		return []crossStoreRow{{
			state: "unreadable: " + reason,
			store: storeCell,
		}}
	}
	defer obs.Close()

	// Trees that cannot be read get one row; the other sessions are still listed.
	var rows []crossStoreRow
	sessions, err := obs.App.Sessions.List(openCtx)
	if err != nil {
		rows = []crossStoreRow{{
			state: "unreadable: session list failed: " + strings.ReplaceAll(err.Error(), cand.Path, storeCell),
			store: storeCell,
		}}
		if !treestore.IsUnreadable(err) {
			return rows
		}
	}

	var cutoff int64
	if since > 0 {
		cutoff = now.Add(-since).Unix()
	}
	visible := make([]coresession.Session, 0, len(sessions))
	ids := make([]string, 0, len(sessions))
	for _, s := range sessions {
		// Top-level rows only, same as the single-store listing.
		if s.ParentSessionID != "" {
			continue
		}
		if cutoff > 0 && s.UpdatedAt < cutoff {
			continue
		}
		visible = append(visible, s)
		ids = append(ids, s.ID)
	}
	// The same activity reader `sessions status` uses: lock, run-driver
	// markers, batch work, wake schedules and the shared classifier.
	// It gets its own budget: a slow open must not turn a store whose
	// sessions were already read into an unreadable one.
	actCtx, cancelAct := context.WithTimeout(ctx, crossStoreActivityBudget)
	defer cancelAct()
	activities, err := obs.App.SessionActivityBatch(actCtx, ids)
	if err != nil {
		return []crossStoreRow{{
			state: "unreadable: session activity failed: " + strings.ReplaceAll(err.Error(), cand.Path, storeCell),
			store: storeCell,
		}}
	}
	rows = slices.Grow(rows, len(visible))
	for _, s := range visible {
		worktree, branch := crossStoreRowWorktree(s, cand, worktrees)
		rows = append(rows, crossStoreRow{
			session:      s.ID,
			worktree:     worktree,
			branch:       branch,
			state:        crossStoreState(activities.ByID[s.ID].Verdict, s, beats, now),
			lastActivity: s.UpdatedAt,
			store:        storeCell,
		})
	}
	return rows
}

// crossStoreRowWorktree resolves the WORKTREE/BRANCH cells from the
// worktree the run recorded on the session row, not from the store
// directory name (an isolated store is named by the session id).
func crossStoreRowWorktree(s coresession.Session, cand datadir.StoreCandidate, worktrees []datadir.WorktreeRef) (string, string) {
	if s.WorkspaceRoot != "" {
		for _, wt := range worktrees {
			if wt.Path == "" || !datadir.SameDir(wt.Path, s.WorkspaceRoot) {
				continue
			}
			slug := wt.Slug
			if slug == "" {
				slug = cand.Worktree
			}
			branch := s.GitBranch
			if branch == "" {
				branch = wt.Branch
			}
			return slug, branch
		}
		// No git worktree ref (probe failed): a worktree-scoped store
		// still names the recorded checkout, never the store dir.
		if cand.Worktree != "" {
			branch := s.GitBranch
			if branch == "" {
				branch = cand.Branch
			}
			return filepath.Base(filepath.Clean(s.WorkspaceRoot)), branch
		}
	}
	return cand.Worktree, cand.Branch
}

// crossStoreState classifies one session from the same activity verdict
// `sessions status` reads:
//   - "waiting" only on a live heartbeat entry carrying a future provider
//     rate-limit deadline (the reliable signal; it outranks running for a
//     live process currently rate-limit-waiting);
//   - "running" when the shared classifier reports live work (a held
//     session lock, a live `rush run` driver marker or running batch work;
//     an open wake schedule alone runs nothing);
//   - "finished (driver died)" when that work is held only by a provably dead
//     driver;
//   - "unreadable: <facts>" when liveness facts could not be read and nothing
//     else proves live work;
//   - "finished" otherwise, with the recorded exit reason as a suffix.
func crossStoreState(v sessionfacts.ActivityVerdict, s coresession.Session, beats map[string]heartbeat.Entry, now time.Time) string {
	if e, ok := beats[s.ID]; ok && e.Alive && crossStoreRateLimitedUntilFuture(e, now) {
		return "waiting"
	}
	if sesskit.KindIsLive(v.Kind) && !crossStoreNoWorkProven(v) {
		// Work left by a killed driver stays open on paper; nothing runs it.
		if v.DriverDead {
			return "finished (driver died)"
		}
		return "running"
	}
	// Facts that were not read prove neither running nor finished.
	if len(v.Unreadable) > 0 && !v.DriverDead {
		if beats[s.ID].Alive {
			return "running"
		}
		return "unreadable: " + strings.Join(v.Unreadable, ", ")
	}
	if s.EndedReason != "" {
		return "finished (exit " + s.EndedReason + ")"
	}
	return "finished"
}

// crossStoreNoWorkProven reports a "live" verdict without a driver that rests
// only on an open wake schedule (a plan, not a process) or on unread facts.
func crossStoreNoWorkProven(v sessionfacts.ActivityVerdict) bool {
	if v.Kind != sessionfacts.ActivityBetweenTurns || v.PID != 0 || v.DriverDead || len(v.WaitingOn) == 0 {
		return false
	}
	for _, w := range v.WaitingOn {
		if w != sessionfacts.WaitSchedule && w != sessionfacts.WaitUnknown {
			return false
		}
	}
	return true
}

// crossStoreRateLimitedUntilFuture reports whether the entry's
// rate_limited_until is a parseable timestamp still in the future.
func crossStoreRateLimitedUntilFuture(e heartbeat.Entry, now time.Time) bool {
	if e.RateLimitedUntil == "" {
		return false
	}
	t, err := time.Parse(time.RFC3339, e.RateLimitedUntil)
	return err == nil && t.After(now)
}

// crossStoreAllowedStates are the classified states --state accepts.
var crossStoreAllowedStates = []string{"running", "waiting", "finished", "unreadable"}

// validateCrossStoreStates rejects any --state token outside the
// documented vocabulary, naming the allowed states.
func validateCrossStoreStates(states []string) error {
	for _, st := range states {
		ok := false
		for _, allowed := range crossStoreAllowedStates {
			if st == allowed {
				ok = true
				break
			}
		}
		if !ok {
			return fmt.Errorf("invalid --state %q: allowed states are %s",
				st, strings.Join(crossStoreAllowedStates, ", "))
		}
	}
	return nil
}

// filterCrossStoreRowsByState keeps rows whose classified state starts
// with any requested state token (so "finished" also matches
// "finished (exit done)").
func filterCrossStoreRowsByState(rows []crossStoreRow, states []string) []crossStoreRow {
	out := rows[:0]
	for _, r := range rows {
		for _, want := range states {
			if strings.HasPrefix(r.state, want) {
				out = append(out, r)
				break
			}
		}
	}
	return out
}

// crossStoreListItem is the wire-stable NDJSON shape of the cross-store
// listing: fields session, worktree, branch, state, last_activity,
// elapsed_seconds, store.
type crossStoreListItem struct {
	Session        string `json:"session"`
	Worktree       string `json:"worktree"`
	Branch         string `json:"branch"`
	State          string `json:"state"`
	LastActivity   int64  `json:"last_activity"`
	ElapsedSeconds int64  `json:"elapsed_seconds"`
	Store          string `json:"store"`
}
