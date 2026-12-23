package sesslocks

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	cliout "github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit/out"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/sessions/sesskit"
	"github.com/PHPCraftdream/rush/internal/session/proc/sessionlock"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db/storepath"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/spf13/cobra"
	_ "modernc.org/sqlite"
)

// Ownership note: sessions purge and expire are implemented with other
// lock-family commands; setup and maintenance helpers are qualified through
// cmdkit and sesskit, and output uses cliout.
func reclaimOwnHostID(a *app.App) string {
	if a == nil || a.BatchHostStore() == nil {
		return ""
	}
	return a.BatchHostStore().HostID()
}

func expireTreeMembers(ctx context.Context, tx *sql.Tx, root string) ([]string, error) {
	rows, err := tx.QueryContext(ctx, "SELECT id, COALESCE(parent_session_id,'') FROM sessions")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	parents := make(map[string]string)
	for rows.Next() {
		var id, parent string
		if err := rows.Scan(&id, &parent); err != nil {
			rows.Close()
			return nil, err
		}
		parents[id] = parent
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	links := make(map[string][]string)
	for id, parent := range parents {
		if parent != "" {
			links[parent] = append(links[parent], id)
		}
	}
	rows, err = tx.QueryContext(ctx, "SELECT owner_session_id, child_session_id FROM batch_nodes WHERE child_session_id IS NOT NULL AND child_session_id != ''")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var owner, child string
		if err := rows.Scan(&owner, &child); err != nil {
			rows.Close()
			return nil, err
		}
		if _, ok := parents[owner]; ok {
			if _, ok := parents[child]; ok {
				links[owner] = append(links[owner], child)
			}
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	seen := make(map[string]bool)
	stack := []string{root}
	members := make([]string, 0)
	for len(stack) > 0 {
		id := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if seen[id] {
			continue
		}
		seen[id] = true
		if _, ok := parents[id]; !ok {
			return nil, fmt.Errorf("session tree root/member missing: %q", id)
		}
		members = append(members, id)
		stack = append(stack, links[id]...)
	}
	return members, nil
}

func sameSessionIDs(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	seen := make(map[string]bool, len(a))
	for _, id := range a {
		if seen[id] {
			return false
		}
		seen[id] = true
	}
	for _, id := range b {
		if !seen[id] {
			return false
		}
	}
	return true
}

var (
	expireGuardTestHook         func(context.Context, *sql.Tx) error
	expireBeforeProbeTestHook   func() error
	expireReadOnlyProbeTestHook func(dataDir, sessionID string) error
)

const (
	expireDeleteBudget = 2 * time.Minute  // Generous bound for guarded deletion and reclaim.
	expireSweepBudget  = 10 * time.Minute // Bounds discovery, lock probes, deletion, and reclaim.
)

func NewSessionsExpireCmd() *cobra.Command { return newExpireSessionsCmd() }

func newExpireSessionsCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use: "expire", Short: "Delete old inactive session trees", Args: cobra.NoArgs,
		Long: `Delete finished session trees whose newest activity is older than --age
(minimum 1d; defaults to the configured auto_purge_max_age). Refuses to
delete without --yes; --dry-run shows the eligible trees without deleting.`,
	}
	cmd.Flags().Bool("dry-run", false, "Show eligible trees without deleting")
	cmd.Flags().String("age", "", "Minimum inactive age (at least 1d; defaults to configured auto_purge_max_age)")
	cmd.Flags().Bool("yes", false, "Confirm deletion")
	cmd.RunE = func(cmd *cobra.Command, _ []string) error {
		ageText, _ := cmd.Flags().GetString("age")
		var age time.Duration
		if cmd.Flags().Changed("age") {
			var err error
			age, err = config.ParseAutoPurgeDuration(ageText)
			if err != nil || age < 24*time.Hour {
				return fmt.Errorf("--age must be at least 1d: %q", ageText)
			}
		}
		dryRun, _ := cmd.Flags().GetBool("dry-run")
		yes, _ := cmd.Flags().GetBool("yes")
		if !dryRun && !yes {
			return fmt.Errorf("refusing to expire session trees without --yes")
		}
		// Resolve the working directory once and canonicalize the flag. Keep the
		// canonical absolute value in the --cwd flag: the preflight, dry-run, and
		// confirmed paths (via cmdkit.SetupAppLite → InitCommandConfig →
		// ResolveCwd) all re-resolve the --cwd flag. A canonical absolute value is
		// idempotent on those re-resolutions (filepath.Abs of an absolute path is
		// the same path; the second os.Chdir re-enters the same directory), so the
		// same selected directory is preserved end-to-end. Clearing the flag
		// instead would make the confirmed path fall back to a fresh os.Getwd,
		// which can differ from the canonical path (e.g. when the original cwd was
		// reached through a symlink).
		canonical, err := cmdkit.ResolveCwd(cmd)
		if err != nil {
			return err
		}
		if err := cmd.Flags().Set("cwd", canonical); err != nil {
			return err
		}
		missing, err := expireReportMissingStore(cmd, canonical)
		if err != nil {
			return err
		}
		if missing {
			return nil
		}
		if !dryRun {
			return expireSessions(cmd, age, false, yes, cmdkit.SetupAppLite)
		}
		return expireDryRunReadOnly(cmd, canonical, age)
	}
	return cmd
}

// cwd is the canonical absolute working directory resolved by the command's
// RunE, which also left the same canonical absolute value in the --cwd flag.
// Downstream paths (SetupAppLite → ResolveCwd) re-resolve that flag, but a
// canonical absolute value is idempotent: filepath.Abs returns it unchanged
// and the process re-chdirs into the same directory, so the same selected
// directory is used throughout.
func expireReportMissingStore(cmd *cobra.Command, cwd string) (bool, error) {
	dataDirFlag, _ := cmd.Flags().GetString("data-dir")
	dataDir, err := config.ResolveDataDirectory(cwd, dataDirFlag)
	if err != nil {
		return false, fmt.Errorf("failed to resolve data directory: %w", err)
	}
	if _, err := os.Stat(storepath.ActivePath(dataDir)); err != nil {
		if os.IsNotExist(err) {
			fmt.Fprintf(cmd.OutOrStdout(), "no session store found in %s; nothing was created or changed\n", dataDir)
			return true, nil
		}
		return false, fmt.Errorf("stat session store in %s: %w", dataDir, err)
	}
	return false, nil
}

func expireDryRunReadOnly(cmd *cobra.Command, cwd string, age time.Duration) error {
	ctx, cancel := context.WithTimeout(cmd.Context(), expireSweepBudget)
	defer cancel()
	dataDirFlag, _ := cmd.Flags().GetString("data-dir")
	dataDir, err := config.ResolveDataDirectory(cwd, dataDirFlag)
	if err != nil {
		return fmt.Errorf("failed to resolve data directory: %w", err)
	}
	if age == 0 {
		store, err := config.Load(cwd, dataDir, false, config.WithDiscoveryProviders())
		if err != nil {
			return fmt.Errorf("load expiry config: %w", err)
		}
		ageText := strings.TrimSpace(store.Config().Options.AutoPurgeMaxAge)
		if ageText == "" {
			ageText = "30d"
		}
		age, err = config.ParseAutoPurgeDuration(ageText)
		if err != nil || age < 24*time.Hour {
			return fmt.Errorf("configured auto_purge_max_age must be at least 1d: %q", ageText)
		}
	}
	dbPath := storepath.ActivePath(dataDir)
	dsn := "file:" + (&url.URL{Path: filepath.ToSlash(dbPath)}).EscapedPath() + "?mode=ro"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return fmt.Errorf("open session store read-only: %w", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.ExecContext(ctx, "PRAGMA query_only=ON"); err != nil {
		return err
	}
	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("read session store: %w", err)
	}
	trees := treestore.OpenReadOnly(ctx, dataDir)
	defer func() {
		if err := trees.Close(); err != nil {
			fmt.Fprintf(os.Stderr, "warning: close tree databases: %v\n", err)
		}
	}()
	return evaluateExpireDryRun(ctx, db, trees, dataDir, age, time.Now())
}

type expireQuerier interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

type expireCandidate struct {
	Tree    bool // rows are in a tree database
	Root    string
	Members []string
	Newest  int64
	Size    int64
}

type sessionRefClass struct {
	class  string
	active string
}

var sessionRefClasses = map[string]sessionRefClass{
	"mcp_outputs": {"HISTORY", ""}, "mcp_output_chunks": {"HISTORY", ""},
	"session_role_contracts": {"HISTORY", ""}, "session_root_role_contracts": {"HISTORY", ""},
	"session_agent_finalization_continuations": {"WORK", "consumed=0"},
	"session_agent_finalization_tickets":       {"WORK", "released=0"},
	"session_agent_finalizations":              {"WORK", "phase IN ('executing','waiting_work','composing')"},
	"session_agent_model_role":                 {"HISTORY", ""}, "session_agent_depth": {"HISTORY", ""},
	"batch_timeout_checkins": {"HISTORY", ""}, "batch_runner_checkpoints": {"HISTORY", ""},
	"batch_logic_definitions": {"HISTORY", ""}, "batch_logic_decisions": {"HISTORY", ""}, "batch_logic_add_delta": {"HISTORY", ""},
	"batch_effect_operations": {"HISTORY", ""}, "batch_effect_decisions": {"HISTORY", ""}, "batch_effect_steps": {"HISTORY", ""}, "batch_delegation_joins": {"HISTORY", ""},
	"batch_resume_attempts": {"HISTORY", ""}, "batch_questions": {"HISTORY", ""}, "batch_answers": {"HISTORY", ""}, "batch_resume_events": {"HISTORY", ""},
	"batch_question_routes": {"HISTORY", ""}, "batch_park_images": {"HISTORY", ""},
	"batch_adoptions": {"HISTORY", ""}, "batch_adopt_park_cursors": {"HISTORY", ""},
	"pending_injects": {"WORK", "1=1"}, "session_permissions": {"HISTORY", ""},
	"messages": {"HISTORY", ""}, "sessions": {"HISTORY", ""},
	"files": {"HISTORY", ""}, "read_files": {"HISTORY", ""},
	"orphan_call_outbox":     {"WORK", "status IN ('pending','processing')"},
	"session_run_queue":      {"WORK", "status IN ('pending','leased')"},
	"queue_tasks":            {"WORK", "status IN ('pending','running')"},
	"batch_control_requests": {"WORK", "status='pending'"},
	"wake_schedules":         {"WORK", "state='active'"},
	"session_notices":        {"WORK", "delivery='pending' OR (wake=1 AND reacted=0 AND delivery!='void') OR reacted_failed=1"},
	"batch_nodes":            {"WORK", "state IN ('pending','starting','running','cancelling') OR notice_pending>0 OR notice_active>0 OR (notice_selected=1 AND delivery='pending') OR (notice_selected=1 AND wake=1 AND reacted=0 AND delivery!='void') OR reacted_failed=1 OR control_state='pending' OR control_pending=1"},
	"session_drivers":        {"WORK", "1=1"},
}

var sessionReferenceColumns = map[string]bool{"session_id": true, "owner_session_id": true, "child_session_id": true, "parent_session_id": true, "owner": true}

func classifySessionRefTable(table string) (sessionRefClass, error) {
	class, ok := sessionRefClasses[table]
	if !ok {
		return sessionRefClass{}, fmt.Errorf("session-reference table %q has no expiry classification", table)
	}
	return class, nil
}

func DiscoverSessionReferenceTables(ctx context.Context, db *sql.DB) (map[string][]string, error) {
	return discoverSessionReferenceTables(ctx, db)
}

func discoverSessionReferenceTables(ctx context.Context, q expireQuerier) (map[string][]string, error) {
	rows, err := q.QueryContext(ctx, `SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			_ = rows.Close()
			return nil, err
		}
		tables = append(tables, name)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}

	discovered := make(map[string][]string)
	for _, table := range tables {
		refs, err := discoverTableSessionReferences(ctx, q, table)
		if err != nil {
			return nil, err
		}
		if len(refs) > 0 {
			discovered[table] = refs
		}
	}
	return discovered, nil
}

func discoverTableSessionReferences(ctx context.Context, q expireQuerier, table string) ([]string, error) {
	columns, err := q.QueryContext(ctx, `PRAGMA table_info(`+quoteSQLiteIdentifier(table)+`)`)
	if err != nil {
		return nil, err
	}
	defer columns.Close()
	var refs []string
	for columns.Next() {
		var cid, notnull, pk int
		var name, typ string
		var def any
		if err := columns.Scan(&cid, &name, &typ, &notnull, &def, &pk); err != nil {
			_ = columns.Close()
			return nil, err
		}
		if sessionReferenceColumns[name] {
			refs = append(refs, name)
		}
	}
	if err := columns.Err(); err != nil {
		_ = columns.Close()
		return nil, err
	}
	if err := columns.Close(); err != nil {
		return nil, err
	}

	foreignKeys, err := q.QueryContext(ctx, `PRAGMA foreign_key_list(`+quoteSQLiteIdentifier(table)+`)`)
	if err != nil {
		return nil, err
	}
	defer foreignKeys.Close()
	for foreignKeys.Next() {
		var id, seq int
		var refTable, from, to, onUpdate, onDelete, match string
		if err := foreignKeys.Scan(&id, &seq, &refTable, &from, &to, &onUpdate, &onDelete, &match); err != nil {
			_ = foreignKeys.Close()
			return nil, err
		}
		if strings.EqualFold(refTable, "sessions") || sessionReferenceColumns[from] {
			found := false
			for _, ref := range refs {
				if ref == from {
					found = true
					break
				}
			}
			if !found {
				refs = append(refs, from)
			}
		}
	}
	if err := foreignKeys.Err(); err != nil {
		_ = foreignKeys.Close()
		return nil, err
	}
	if err := foreignKeys.Close(); err != nil {
		return nil, err
	}
	return refs, nil
}

func validateSessionReferenceClassifications(ctx context.Context, q expireQuerier) (map[string][]string, error) {
	references, err := discoverSessionReferenceTables(ctx, q)
	if err != nil {
		return nil, err
	}
	for table := range references {
		if _, err := classifySessionRefTable(table); err != nil {
			return nil, err
		}
	}
	return references, nil
}

func countSessionWorkReferences(ctx context.Context, q expireQuerier, id string) (int64, error) {
	references, err := validateSessionReferenceClassifications(ctx, q)
	if err != nil {
		return 0, err
	}
	var total int64
	for table, refs := range references {
		classification, err := classifySessionRefTable(table)
		if err != nil {
			return 0, err
		}
		if classification.class != "WORK" {
			continue
		}
		parts := make([]string, 0, len(refs))
		for _, column := range refs {
			parts = append(parts, quoteSQLiteIdentifier(column)+"=?")
		}
		query := `SELECT COUNT(*) FROM ` + quoteSQLiteIdentifier(table) + ` WHERE (` + strings.Join(parts, " OR ") + `) AND (` + classification.active + `)`
		args := make([]any, len(refs))
		for i := range args {
			args[i] = id
		}
		var count int64
		if err := q.QueryRowContext(ctx, query, args...).Scan(&count); err != nil {
			return 0, fmt.Errorf("classify session work %s: %w", table, err)
		}
		total += count
	}
	return total, nil
}

func quoteSQLiteIdentifier(value string) string {
	return `"` + strings.ReplaceAll(value, `"`, `""`) + `"`
}

func discoverExpireCandidates(ctx context.Context, q expireQuerier, dataDir string, age time.Duration, now time.Time) ([]expireCandidate, error) {
	if _, err := validateSessionReferenceClassifications(ctx, q); err != nil {
		return nil, err
	}
	rows, err := q.QueryContext(ctx, "SELECT id, COALESCE(parent_session_id,''), updated_at FROM sessions")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	all := map[string]struct {
		parent  string
		updated int64
	}{}
	for rows.Next() {
		var id string
		var v struct {
			parent  string
			updated int64
		}
		if err := rows.Scan(&id, &v.parent, &v.updated); err != nil {
			rows.Close()
			return nil, err
		}
		all[id] = v
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	children, batchChild := map[string][]string{}, map[string]bool{}
	for id, v := range all {
		if v.parent != "" {
			children[v.parent] = append(children[v.parent], id)
		}
	}
	br, err := q.QueryContext(ctx, "SELECT owner_session_id,child_session_id FROM batch_nodes WHERE child_session_id IS NOT NULL AND child_session_id!=''")
	if err != nil {
		return nil, err
	}
	defer br.Close()
	for br.Next() {
		var owner, child string
		if err := br.Scan(&owner, &child); err != nil {
			br.Close()
			return nil, err
		}
		if _, ok := all[owner]; ok {
			if _, ok := all[child]; ok {
				children[owner] = append(children[owner], child)
				batchChild[child] = true
			}
		}
	}
	if err := br.Err(); err != nil {
		br.Close()
		return nil, err
	}
	if err := br.Close(); err != nil {
		return nil, err
	}
	visited := map[string]bool{}
	var candidates []expireCandidate
	for root, rootRow := range all {
		if visited[root] || rootRow.parent != "" || batchChild[root] {
			continue
		}
		c := expireCandidate{Root: root}
		stack := []string{root}
		for len(stack) > 0 {
			id := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			if visited[id] {
				continue
			}
			visited[id] = true
			v, ok := all[id]
			if !ok {
				continue
			}
			c.Members = append(c.Members, id)
			if v.updated > c.Newest {
				c.Newest = v.updated
			}
			stack = append(stack, children[id]...)
		}
		fresh := false
		for _, id := range c.Members {
			probe, probeErr := tryExpirePreviewLockProbe(dataDir, id)
			if probeErr != nil {
				fmt.Fprintf(os.Stderr, "keep tree %s: session lock probe unavailable for %s: %v\n", cliout.Short(session.HashID(root)), cliout.Short(session.HashID(id)), probeErr)
				fresh = true
				continue
			}
			if probe == nil {
				continue
			}
			lockMtime, statErr := probe.ModTime()
			if statErr != nil {
				fmt.Fprintf(os.Stderr, "keep tree %s: session lock mtime unavailable for %s: %v\n", cliout.Short(session.HashID(root)), cliout.Short(session.HashID(id)), statErr)
				fresh = true
			} else if lockMtime.Unix() > c.Newest {
				c.Newest = lockMtime.Unix()
			}
			if releaseErr := probe.Release(); releaseErr != nil {
				fmt.Fprintf(os.Stderr, "keep tree %s: session lock probe release failed for %s: %v\n", cliout.Short(session.HashID(root)), cliout.Short(session.HashID(id)), releaseErr)
				fresh = true
			}
		}
		for _, id := range c.Members {
			var msg, batch, size int64
			for _, x := range []struct {
				query  string
				target *int64
			}{
				{"SELECT COALESCE(MAX(updated_at),0) FROM messages WHERE session_id=?", &msg},
				{"SELECT COALESCE(MAX(updated_at),0) FROM batch_nodes WHERE owner_session_id=?", &batch},
				{"SELECT COALESCE(SUM(length(parts)),0) FROM messages WHERE session_id=?", &size},
			} {
				if err := q.QueryRowContext(ctx, x.query, id).Scan(x.target); err != nil {
					return nil, err
				}
			}
			work, workErr := countSessionWorkReferences(ctx, q, id)
			if workErr != nil {
				return nil, workErr
			}
			for _, at := range []int64{msg, batch} {
				if at > c.Newest {
					c.Newest = at
				}
			}
			c.Size += size
			if work > 0 {
				fresh = true
			}
		}
		if fresh || c.Newest == 0 || now.Sub(time.Unix(c.Newest, 0)) < age {
			continue
		}
		candidates = append(candidates, c)
	}
	return candidates, nil
}

func tryExpirePreviewLockProbe(dataDir, sessionID string) (*sessionlock.SharedLockProbe, error) {
	if expireReadOnlyProbeTestHook != nil {
		if err := expireReadOnlyProbeTestHook(dataDir, sessionID); err != nil {
			return nil, err
		}
	}
	return sessionlock.TryHoldExistingSessionLockShared(dataDir, sessionID)
}

func findExpireCandidate(candidates []expireCandidate, root string) (expireCandidate, bool) {
	for _, candidate := range candidates {
		if candidate.Root == root {
			return candidate, true
		}
	}
	return expireCandidate{}, false
}

func evaluateExpireDryRun(ctx context.Context, db *sql.DB, trees *treestore.Store, dataDir string, age time.Duration, now time.Time) error {
	candidates, err := discoverExpireCandidates(ctx, db, dataDir, age, now)
	if err != nil {
		return err
	}
	inTrees, err := discoverTreeExpireCandidates(ctx, db, trees, dataDir, age, now)
	if err != nil {
		return err
	}
	candidates = append(candidates, inTrees...)
	for _, c := range candidates {
		fmt.Fprintf(os.Stderr, "would expire tree %s members=%d age=%s size~%s\n", cliout.Short(session.HashID(c.Root)), len(c.Members), now.Sub(time.Unix(c.Newest, 0)).Round(time.Hour), sesskit.HumanBytes(c.Size))
	}
	return nil
}

func expireSessions(cmd *cobra.Command, age time.Duration, dryRun, yes bool, setup func(*cobra.Command) (*app.App, error)) error {
	return expireSessionsAt(cmd, age, dryRun, yes, time.Now, setup)
}

func expireSessionsAt(cmd *cobra.Command, age time.Duration, dryRun, yes bool, clock func() time.Time, setup func(*cobra.Command) (*app.App, error)) error {
	ctx, cancel := context.WithTimeout(cmd.Context(), expireSweepBudget)
	defer cancel()
	a, err := setup(cmd)
	if err != nil {
		return err
	}
	defer a.Shutdown()
	if age == 0 {
		ageText := strings.TrimSpace(a.Config().Options.AutoPurgeMaxAge)
		if ageText == "" {
			ageText = "30d"
		}
		var err error
		age, err = config.ParseAutoPurgeDuration(ageText)
		if err != nil || age < 24*time.Hour {
			return fmt.Errorf("configured auto_purge_max_age must be at least 1d: %q", ageText)
		}
	}
	return expireApp(ctx, a, age, clock(), "", 0, dryRun, yes)
}

func withExpireCandidateProbes(dataDir, rootID string, members []string, deleteTree func() error) error {
	probes := make([]*sessionlock.SharedLockProbe, 0, len(members))
	defer func() {
		for _, probe := range probes {
			if err := probe.Release(); err != nil {
				fmt.Fprintf(os.Stderr, "warning: release shared session lock probe for %s: %v\n", cliout.Short(session.HashID(rootID)), err)
			}
		}
	}()
	for _, id := range members {
		probe, err := sessionlock.TryHoldSessionLockShared(dataDir, id)
		if err != nil {
			return fmt.Errorf("skip tree %s: session lock unavailable for %s: %w", cliout.Short(session.HashID(rootID)), cliout.Short(session.HashID(id)), err)
		}
		probes = append(probes, probe)
	}
	return deleteTree()
}

func expireApp(ctx context.Context, a *app.App, age time.Duration, now time.Time, caller string, maxTrees int, dryRun, yes bool) error {
	const expireDiscoveryBudget = 5 * time.Second // Keep the expiry scan bounded.
	started := time.Now()
	candidates, err := discoverExpireCandidates(ctx, a.DB(), a.Config().Options.DataDirectory, age, now)
	if err != nil {
		return err
	}
	inTrees, err := discoverTreeExpireCandidates(ctx, a.DB(), sessionTrees(a), a.Config().Options.DataDirectory, age, now)
	if err != nil {
		return err
	}
	candidates = append(candidates, inTrees...)
	removed := 0
	var kept []error
	for _, candidate := range candidates {
		rootID := candidate.Root
		if maxTrees > 0 && time.Since(started) > expireDiscoveryBudget {
			break
		}
		tree, newest, size := candidate.Members, candidate.Newest, candidate.Size
		if maxTrees > 0 && time.Since(started) > expireDiscoveryBudget {
			break
		}
		fmt.Fprintf(os.Stderr, "%s tree %s members=%d age=%s size~%s\n", map[bool]string{true: "would expire", false: "expire"}[dryRun], cliout.Short(session.HashID(rootID)), len(tree), now.Sub(time.Unix(newest, 0)).Round(time.Hour), sesskit.HumanBytes(size))
		if dryRun {
			continue
		}
		if !yes {
			return fmt.Errorf("refusing to delete without --yes")
		}
		if maxTrees > 0 && removed >= maxTrees {
			break
		}
		if maxTrees > 0 && time.Since(started) > expireDiscoveryBudget {
			break
		}
		if expireBeforeProbeTestHook != nil {
			if err := expireBeforeProbeTestHook(); err != nil {
				return err
			}
		}
		err = withExpireCandidateProbes(a.Config().Options.DataDirectory, rootID, tree, func() error {
			deleteCtx, cancelDelete := context.WithTimeout(ctx, expireDeleteBudget)
			defer cancelDelete()
			guard := expireGuard(rootID, tree, age, now, caller)
			if candidate.Tree {
				return deleteResidentSessions(deleteCtx, a, tree, guard)
			}
			deleter, ok := a.Sessions.(interface {
				DeleteTreeGuarded(context.Context, []string, func(context.Context, *sql.Tx) error) error
			})
			if !ok {
				return fmt.Errorf("session store does not support guarded atomic tree deletion")
			}
			return deleter.DeleteTreeGuarded(deleteCtx, tree, guard)
		})
		if err != nil {
			if strings.HasPrefix(err.Error(), "skip tree ") {
				fmt.Fprintln(os.Stderr, err)
				continue
			}
			if candidate.Tree {
				// One tree that refuses does not stop the others.
				kept = append(kept, fmt.Errorf("keep tree %s: %w", cliout.Short(session.HashID(rootID)), err))
				continue
			}
			return err
		}
		removed++
	}
	if removed > 0 && !dryRun {
		reclaimCtx, cancelReclaim := context.WithTimeout(ctx, expireDeleteBudget)
		defer cancelReclaim()
		kept = append(kept, sesskit.ReclaimStore(reclaimCtx, a.DB(), false, nil))
	}
	return errors.Join(kept...)
}

// expireGuard rechecks a candidate inside the write transaction holding its rows.
// Session lock probes are held from before the transaction through commit.
func expireGuard(rootID string, tree []string, age time.Duration, now time.Time, caller string) func(context.Context, *sql.Tx) error {
	return func(txCtx context.Context, tx *sql.Tx) error {
		if expireGuardTestHook != nil {
			if err := expireGuardTestHook(txCtx, tx); err != nil {
				return err
			}
		}
		members, err := expireTreeMembers(txCtx, tx, rootID)
		if err != nil {
			return err
		}
		if !sameSessionIDs(tree, members) {
			return fmt.Errorf("session tree changed while expiring %q", rootID)
		}
		var newest int64
		for _, id := range members {
			var updated, messageAt, batchAt int64
			if err := tx.QueryRowContext(txCtx, "SELECT updated_at FROM sessions WHERE id=?", id).Scan(&updated); err != nil {
				return err
			}
			if err := tx.QueryRowContext(txCtx, "SELECT COALESCE(MAX(updated_at),0) FROM messages WHERE session_id=?", id).Scan(&messageAt); err != nil {
				return err
			}
			if err := tx.QueryRowContext(txCtx, "SELECT COALESCE(MAX(updated_at),0) FROM batch_nodes WHERE owner_session_id=?", id).Scan(&batchAt); err != nil {
				return err
			}
			for _, at := range []int64{updated, messageAt, batchAt} {
				if at > newest {
					newest = at
				}
			}
			work, err := countSessionWorkReferences(txCtx, tx, id)
			if err != nil {
				return err
			}
			if work > 0 {
				return fmt.Errorf("session tree has pending work: %q", id)
			}
		}
		if newest == 0 || now.Sub(time.Unix(newest, 0)) < age {
			return fmt.Errorf("session tree is no longer expired: %q", rootID)
		}
		if caller != "" {
			for _, id := range members {
				if id == caller {
					return fmt.Errorf("caller is in session tree: %q", id)
				}
			}
		}
		return nil
	}
}
