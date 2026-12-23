// Package sessobs is the strictly read-only observer of the selected
// session store shared by `sessions list`, `sessions status` and
// `sessions watch`: it resolves the same data directory today's writer
// commands select (flag, project config, dev isolation included), opens
// `storepath.ActivePath` directly with mode=ro / deferred transactions /
// query_only / a zero busy wait and a bounded context, and returns a
// read-services handle that never goes through setupApp or app.New — so no
// writer-init/migrate lock, no migration, no repair, no recovery sweep, and
// no global heartbeat scan can ever block or modify the store. A missing,
// incompatible or locked store is reported as unavailable; nothing is ever
// created or written.
package sessobs

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/session/service/routed"
	"github.com/PHPCraftdream/rush/internal/store/db/storepath"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/spf13/cobra"
)

// ErrStoreUnavailable is returned (wrapped) when the selected store cannot
// be observed: missing, not a Rush schema, or unreadable. Consumers must
// report unavailability for the affected command, never fall back to a
// writer.
var ErrStoreUnavailable = errors.New("session store unavailable")

// ErrStoreMissing marks the "no store file exists in this data directory"
// case inside ErrStoreUnavailable. Cross-store listing omits such
// directories; commands that require their selected store still report the
// wrapped ErrStoreUnavailable text.
var ErrStoreMissing = errors.New("no session store found")

// openBudget bounds every I/O Open performs: an unresponsive or locked
// store fails fast instead of hanging the command.
const openBudget = 5 * time.Second

// requiredTables is the minimal Rush schema the observation commands read.
// A database missing any of them is not a Rush store (or is too old to
// read without migrating, which the observer must never do).
var requiredTables = []string{"sessions", "messages", "batch_nodes"}

// requiredColumns is the minimal column set the observation commands'
// queries actually touch, per table (the audit rules and the classifier's
// end/driver reads included). A store missing any of them predates a
// migration the observer refuses to run: it is unavailable, with the
// missing column and the migration hint named.
var requiredColumns = map[string][]string{
	"sessions": {
		"id", "parent_session_id", "title", "message_count", "prompt_tokens",
		"completion_tokens", "created_at", "updated_at", "ended_reason",
		"yolo_enabled", "workspace_root", "git_branch", "budget_max_cost", "cost",
	},
	"messages": {
		"id", "session_id", "role", "parts", "created_at", "updated_at",
		"finished_at", "is_summary_message", "origin", "notice_kind",
	},
	"batch_nodes": {
		"node_id", "root_id", "owner_session_id", "child_session_id", "state",
		"kind", "tool_call_id", "announced", "parent_id", "ordinal",
		"created_at", "updated_at",
	},
}

// Observer is one read-only session-store handle. App is a hand-assembled
// read-only App (never app.New): the session-activity classifier, the
// child-question reader, the run-driver facts, the open wake schedules and
// the batch live reader all work on it unchanged, and the only OS probes
// they use are the non-acquiring liveness ones.
type Observer struct {
	App     *app.App
	DB      *sql.DB
	DataDir string

	tree *treestore.Store // nil unless tree data is switched on
}

// Close releases the read-only pool. It performs no store cleanup: a
// strictly read-only observer creates no sidecar files and removes none.
func (o *Observer) Close() error {
	if o == nil || o.DB == nil {
		return nil
	}
	return errors.Join(o.tree.Close(), o.DB.Close())
}

// Reader returns the database holding sessionID; call release once done.
func (o *Observer) Reader(ctx context.Context, sessionID string) (*sql.DB, func(), error) {
	conns, release, err := o.tree.RouteRead(ctx, sessionID, treestore.Conns{Write: o.DB, Read: o.DB})
	if err != nil {
		return nil, nil, err
	}
	return conns.Read, release, nil
}

// ResolveDataDirFrom resolves exactly the data directory the writer
// commands select today from an already-resolved absolute working directory
// (resolve --cwd once per command): --data-dir first, then the project's
// configured data_directory, then the workspace default (shared /
// dev-isolated included). Never setupApp: it would open the database
// read-write.
func ResolveDataDirFrom(cwd string, cmd *cobra.Command) (string, error) {
	dataDirFlag, _ := cmd.Flags().GetString("data-dir")
	dataDir, err := config.ResolveDataDirectory(cwd, dataDirFlag)
	if err != nil {
		return "", fmt.Errorf("failed to resolve data directory: %w", err)
	}
	return dataDir, nil
}

// Open opens the selected data directory's active session store strictly
// read-only. A missing store, a foreign schema, or a store that cannot be
// read returns a wrapped ErrStoreUnavailable and nothing else is touched.
func Open(ctx context.Context, dataDir string) (*Observer, error) {
	dbPath := storepath.ActivePath(dataDir)
	if _, err := os.Stat(dbPath); err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("%w: %w in %s", ErrStoreUnavailable, ErrStoreMissing, dataDir)
		}
		return nil, fmt.Errorf("%w: stat %s: %v", ErrStoreUnavailable, dbPath, err)
	}
	ctx, cancel := context.WithTimeout(ctx, openBudget)
	defer cancel()
	conn, err := OpenRO(ctx, dbPath)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrStoreUnavailable, err)
	}
	if err := checkSchema(ctx, conn); err != nil {
		_ = conn.Close()
		return nil, err
	}
	observed := app.NewStoreObserver(conn, dataDir)
	tree := treestore.OpenReadOnly(ctx, dataDir)
	observed.Sessions = routed.Wrap(observed.Sessions, tree)
	observed.Messages = message.Routed(observed.Messages, tree, conn, conn)
	observed.WakeScheduleStore().Routed(tree)
	return &Observer{App: observed, DB: conn, DataDir: dataDir, tree: tree}, nil
}

// checkSchema verifies the store is a Rush schema of the shape the
// observation commands read. A missing table, or a missing column the
// commands' queries touch, makes the store unavailable: the observer must
// never migrate or repair, so the report names the gap and points at the
// migration instead.
func checkSchema(ctx context.Context, conn *sql.DB) error {
	for _, table := range requiredTables {
		var n int
		if err := conn.QueryRowContext(ctx,
			"SELECT count(*) FROM sqlite_master WHERE type='table' AND name=?", table,
		).Scan(&n); err != nil {
			return fmt.Errorf("%w: schema check of %s failed: %v", ErrStoreUnavailable, table, err)
		}
		if n == 0 {
			return fmt.Errorf("%w: unrecognized schema: no %s table", ErrStoreUnavailable, table)
		}
		have, err := tableColumns(ctx, conn, table)
		if err != nil {
			return err
		}
		for _, col := range requiredColumns[table] {
			if !have[col] {
				return fmt.Errorf(
					"%w: schema of %s predates this build: missing column %s; run \"rush\" once in this workspace to migrate the store, or point --data-dir at a migrated store",
					ErrStoreUnavailable, table, col)
			}
		}
	}
	return nil
}

// tableColumns reads one table's column names via PRAGMA table_info.
func tableColumns(ctx context.Context, conn *sql.DB, table string) (map[string]bool, error) {
	rows, err := conn.QueryContext(ctx, "PRAGMA table_info("+table+")")
	if err != nil {
		return nil, fmt.Errorf("%w: schema check of %s failed: %v", ErrStoreUnavailable, table, err)
	}
	defer rows.Close()
	have := map[string]bool{}
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull, pk int
		var dflt any
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			return nil, fmt.Errorf("%w: schema check of %s failed: %v", ErrStoreUnavailable, table, err)
		}
		have[name] = true
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%w: schema check of %s failed: %v", ErrStoreUnavailable, table, err)
	}
	return have, nil
}
