package migrater

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/fs/filelock"
	"github.com/pressly/goose/v3"
)

// BusyTimeout is how long a statement waits on a locked database before
// SQLITE_BUSY. Callers bounding a write on the DB must account for this duration.
const BusyTimeout = 30 * time.Second

// pragmaList is applied to every new connection in this order. busy_timeout must
// come first, before journal_mode and other settings that may need a lock.
var pragmaList = []struct{ name, value string }{
	{"busy_timeout", strconv.FormatInt(BusyTimeout.Milliseconds(), 10)},
	{"foreign_keys", "ON"},
	{"journal_mode", "WAL"},
	{"page_size", "4096"},
	{"temp_store", "MEMORY"},
	{"cache_size", "-8000"},
	{"synchronous", "NORMAL"},
	{"secure_delete", "ON"},
}

func writerPragmas(dbPath string) []struct{ name, value string } {
	// A pre-existing database keeps its file-wide auto_vacuum mode. Only
	// request INCREMENTAL when SQLite is about to create a new/empty file;
	// existing files (including FULL) must never be converted during open.
	newStore := false
	if st, err := os.Stat(dbPath); err != nil {
		newStore = os.IsNotExist(err)
	} else {
		newStore = st.Size() == 0
	}
	return writerPragmasForStore(newStore)
}

func writerPragmasForStore(newStore bool) []struct{ name, value string } {
	pragmas := make([]struct{ name, value string }, 0, len(pragmaList)+1)
	inserted := false
	for _, p := range pragmaList {
		if newStore && !inserted && p.name == "journal_mode" {
			pragmas = append(pragmas, struct{ name, value string }{"auto_vacuum", "INCREMENTAL"})
			inserted = true
		}
		pragmas = append(pragmas, p)
	}
	return pragmas
}

// IsTypedSQLiteBusy reports only a typed SQLite primary SQLITE_BUSY code.
// The retry path uses this instead of IsBusy's intentionally broader text classifier.
func IsTypedSQLiteBusy(err error) bool {
	var coded interface{ Code() int }
	return errors.As(err, &coded) && coded.Code()&0xff == 5
}

// SQLiteBusyRetryPolicy controls bounded transaction acquisition retries.
const SQLiteBusyRetryAttempts = 4

var sqliteBusyRetryWaits = [...]time.Duration{200 * time.Millisecond, time.Second, 3 * time.Second}

func SQLiteBusyRetryWaits() []time.Duration {
	return append([]time.Duration(nil), sqliteBusyRetryWaits[:]...)
}

type SQLiteBusyRetryPolicy struct {
	Attempts   int
	Waits      []time.Duration
	Pause      func(context.Context, time.Duration) error
	Jitter     func(time.Duration) time.Duration
	OnBegin    func(int)
	OnRetry    func(int, string, time.Duration)
	AfterBegin func(*sql.Tx) error
}

func RetrySQLiteBusyTransaction(ctx context.Context, policy SQLiteBusyRetryPolicy, begin func() (*sql.Tx, error), body func(*sql.Tx) error) (int, error) {
	if policy.Attempts <= 0 || begin == nil || body == nil {
		return 0, errors.New("invalid SQLite transaction retry configuration")
	}
	for attempt := 1; attempt <= policy.Attempts; attempt++ {
		if policy.OnBegin != nil {
			policy.OnBegin(attempt)
		}
		tx, err := begin()
		if err != nil {
			if IsTypedSQLiteBusy(err) && attempt < policy.Attempts && ctx.Err() == nil {
				if pauseErr := pauseSQLiteBusyRetry(ctx, policy, attempt); pauseErr != nil {
					return attempt, pauseErr
				}
				continue
			}
			slog.Info("SQLite transaction retry result", "outcome", "failed", "attempt", attempt, "attempt_count", policy.Attempts)
			return attempt, err
		}
		committed := false
		defer func() {
			if !committed {
				_ = tx.Rollback()
			}
		}()
		if policy.AfterBegin != nil {
			if err := policy.AfterBegin(tx); err != nil {
				_ = tx.Rollback()
				slog.Info("SQLite transaction retry result", "outcome", "failed", "attempt", attempt, "attempt_count", policy.Attempts)
				return attempt, err
			}
		}
		if err := body(tx); err != nil {
			_ = tx.Rollback()
			slog.Info("SQLite transaction retry result", "outcome", "failed", "attempt", attempt, "attempt_count", policy.Attempts)
			return attempt, err
		}
		err = tx.Commit()
		committed = true
		outcome := "succeeded"
		if err != nil {
			outcome = "failed"
		}
		slog.Info("SQLite transaction retry result", "outcome", outcome, "attempt", attempt, "attempt_count", policy.Attempts)
		return attempt, err
	}
	return policy.Attempts, errors.New("SQLite transaction retry exhausted")
}

func pauseSQLiteBusyRetry(ctx context.Context, policy SQLiteBusyRetryPolicy, attempt int) error {
	wait := time.Duration(0)
	waitKind := "immediate"
	if len(policy.Waits) > 0 {
		wait = policy.Waits[min(attempt-1, len(policy.Waits)-1)]
		waitKind = []string{"200ms", "1s", "3s"}[min(attempt-1, 2)]
	}
	jitter := policy.Jitter
	if jitter == nil {
		jitter = func(base time.Duration) time.Duration {
			if base <= 0 {
				return 0
			}
			return time.Duration(rand.Int64N(int64(base/5) + 1))
		}
	}
	wait += jitter(wait)
	slog.Warn("retrying SQLite transaction begin after typed busy", "attempt", attempt, "attempt_count", policy.Attempts, "wait_kind", waitKind, "wait", wait)
	if policy.OnRetry != nil {
		policy.OnRetry(attempt, waitKind, wait)
	}
	if policy.Pause == nil {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return nil
		}
	}
	return policy.Pause(ctx, wait)
}

// IsBusy reports a SQLITE_BUSY / "database is locked" failure from either SQLite driver.
func IsBusy(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "database is locked") || strings.Contains(msg, "sqlite_busy")
}

// OpenWriter opens and proves the single-connection writer usable, retrying
// transient busy failures for up to BusyTimeout.
func OpenWriter(ctx context.Context, dbPath string) (*sql.DB, error) {
	// SQL drivers defer opening the SQLite handle until Ping. Hold a separate
	// cross-process lock across both the stat-based pragma decision (inside
	// OpenDB) and Ping, which forces the driver to apply those pragmas. Do not
	// reuse migrate.lock: Connect acquires that only after OpenWriter returns.
	initLock, err := filelock.AcquireFileLock(filepath.Join(filepath.Dir(dbPath), "writer-init.lock"))
	if err != nil {
		return nil, fmt.Errorf("failed to acquire writer initialization lock: %w", err)
	}
	defer func() { _ = initLock.Release() }()

	deadline := time.Now().Add(BusyTimeout)
	for attempt := 0; ; attempt++ {
		conn, err := OpenDB(dbPath)
		if err != nil {
			return nil, err
		}
		conn.SetMaxOpenConns(1)
		err = conn.PingContext(ctx)
		if err == nil {
			return conn, nil
		}
		_ = conn.Close()
		if !IsBusy(err) || time.Now().After(deadline) || ctx.Err() != nil {
			return nil, fmt.Errorf("failed to connect to database: %w", err)
		}
		wait := time.Duration(20*(attempt+1))*time.Millisecond + time.Duration(rand.IntN(40))*time.Millisecond
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("failed to connect to database: %w", err)
		case <-time.After(min(wait, 500*time.Millisecond)):
		}
	}
}

//go:embed migrations/*.sql
var migrationsFS embed.FS

// Writer fence. A build opens a store whose schema is merely newer than its
// own, but every build that ever opened this store refuses one that also lacks
// a migration it carries (SchemaDivergedError), before writing anything. The
// fence produces that state: the initial migration's row is renamed to a
// version no build embeds, and this build reads it back as the initial one.
const (
	initialVersion     int64 = 20261022000001
	writerFenceVersion int64 = 99999999999999
)

// FenceOlderWritersSQL shuts older builds out of the store. Run it in the
// transaction that writes the first state they would damage; a repeat is a
// no-op.
const FenceOlderWritersSQL = "UPDATE goose_db_version SET version_id = 99999999999999 WHERE version_id = 20261022000001"

// Tree fence, the second barrier: builds that pass the first one but do not
// read trees would clean up and recover from partial data. Same device, on the
// agent_depth row.
const (
	agentDepthVersion int64 = 20261107000001
	treeFenceVersion  int64 = 99999999999998
)

// FenceTreelessBuilds shuts out every build that does not read trees; run it
// before the first tree holds data. Irreversible; a repeat is a no-op. One
// statement renames both rows, so neither fence can stand alone.
func FenceTreelessBuilds(ctx context.Context, conn *sql.DB) error {
	if _, err := conn.ExecContext(ctx, `UPDATE goose_db_version
		SET version_id = CASE version_id WHEN 20261022000001 THEN 99999999999999 ELSE 99999999999998 END
		WHERE version_id IN (20261022000001, 20261107000001)`); err != nil {
		return fmt.Errorf("fence builds without trees: %w", err)
	}
	var marks int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(DISTINCT version_id) FROM goose_db_version
		WHERE is_applied = 1 AND version_id IN (99999999999998, 99999999999999)`).Scan(&marks); err != nil {
		return fmt.Errorf("fence builds without trees: %w", err)
	}
	if marks != 2 {
		return fmt.Errorf("fence builds without trees: %d of 2 markers are in place", marks)
	}
	return nil
}

// SchemaDivergedError reports applied unknown versions combined with pending versions.
type SchemaDivergedError struct {
	Unknown []int64
	Pending []int64
}

func (e *SchemaDivergedError) Error() string {
	return fmt.Sprintf("schema diverged: unknown versions %s are not in this binary and pending versions %s are not applied; restore the binary that applied the unknown versions or fix the database manually (see docs/plans/2026-10-01-shared-data-dir.md)", formatVersions(e.Unknown), formatVersions(e.Pending))
}

// SchemaMigrationNotAllowedError reports unapplied migrations when migration is forbidden.
type SchemaMigrationNotAllowedError struct{ Pending []int64 }

func (e *SchemaMigrationNotAllowedError) Error() string {
	return fmt.Sprintf("migration not allowed: pending versions %s; point --data-dir at a disposable directory", formatVersions(e.Pending))
}

func formatVersions(versions []int64) string {
	if len(versions) == 0 {
		return "[]"
	}
	parts := make([]string, 0, len(versions))
	for _, v := range versions {
		parts = append(parts, strconv.FormatInt(v, 10))
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

type MigrateOptions struct {
	MayMigrate         bool
	MigrationLockPath  string
	dbPath             string
	PreMigrationChecks []PreMigrationCheck
}
type (
	PreMigrationCheck func(ctx context.Context, conn *sql.DB, dbPath string) error
	MigrateOption     func(*MigrateOptions)
)

func WithMayMigrate(v bool) MigrateOption { return func(o *MigrateOptions) { o.MayMigrate = v } }
func WithPreMigrationChecks(checks ...PreMigrationCheck) MigrateOption {
	return func(o *MigrateOptions) { o.PreMigrationChecks = append(o.PreMigrationChecks, checks...) }
}

func WithMigrationLockPath(p string) MigrateOption {
	return func(o *MigrateOptions) { o.MigrationLockPath = p }
}

func NewMigrateOptions(opts []MigrateOption, dbPath string) MigrateOptions {
	o := MigrateOptions{MayMigrate: true, dbPath: dbPath}
	for _, opt := range opts {
		opt(&o)
	}
	return o
}

var onVersionsRead func(dbPath string)

func ActiveFS() (fs.FS, error) { return fs.Sub(migrationsFS, "migrations") }

func migrate(ctx context.Context, conn *sql.DB, dbPath string, fsys fs.FS, opts MigrateOptions) error {
	provider, err := newMigrationProvider(conn, fsys, providerOptions()...)
	if err != nil {
		return fmt.Errorf("failed to initialize goose provider: %w", err)
	}
	applied, err := appliedVersions(ctx, conn, provider)
	if err != nil {
		return err
	}
	embedded, err := embeddedVersions(fsys)
	if err != nil {
		return err
	}
	if onVersionsRead != nil {
		onVersionsRead(dbPath)
	}
	unknown, pending := subtractVersions(applied, embedded), subtractVersions(embedded, applied)
	switch {
	case len(unknown) > 0 && len(pending) > 0:
		return &SchemaDivergedError{Unknown: unknown, Pending: pending}
	case len(unknown) > 0:
		slog.Warn("Database contains unknown migration versions, opening without migrating", "unknown", formatVersions(unknown))
		return nil
	case len(pending) > 0 && !opts.MayMigrate:
		return &SchemaMigrationNotAllowedError{Pending: pending}
	case len(pending) > 0:
		for i, check := range opts.PreMigrationChecks {
			if err := check(ctx, conn, dbPath); err != nil {
				return fmt.Errorf("pre-migration check %d failed: %w", i+1, err)
			}
		}
		upOpts := []goose.ProviderOption{goose.WithAllowOutofOrder(true)}
		// A fenced store has no row under these versions; goose must not run them again.
		done := slices.DeleteFunc([]int64{initialVersion, agentDepthVersion},
			func(v int64) bool { return slices.Contains(pending, v) })
		if len(done) > 0 {
			upOpts = append(upOpts, goose.WithExcludeVersions(done))
		}
		upProvider, err := newMigrationProvider(conn, fsys, upOpts...)
		if err != nil {
			return fmt.Errorf("failed to initialize goose provider: %w", err)
		}
		if _, err := upProvider.Up(ctx); err != nil {
			return fmt.Errorf("failed to apply migrations: %w", err)
		}
		return nil
	default:
		return nil
	}
}

func ApplyLocked(ctx context.Context, conn *sql.DB, dbPath string, fsys fs.FS, opts MigrateOptions) error {
	if opts.MigrationLockPath == "" {
		return migrate(ctx, conn, dbPath, fsys, opts)
	}
	lock, err := filelock.AcquireFileLock(opts.MigrationLockPath)
	if err != nil {
		return fmt.Errorf("failed to acquire migration lock: %w", err)
	}
	defer func() { _ = lock.Release() }()
	return migrate(ctx, conn, dbPath, fsys, opts)
}

func Migrate(ctx context.Context, conn *sql.DB) error {
	fsys, err := ActiveFS()
	if err != nil {
		return err
	}
	return migrate(ctx, conn, "", fsys, MigrateOptions{MayMigrate: true})
}

func providerOptions() []goose.ProviderOption {
	if testing.Testing() {
		return []goose.ProviderOption{goose.WithLogger(goose.NopLogger())}
	}
	return nil
}

func newMigrationProvider(conn *sql.DB, fsys fs.FS, extra ...goose.ProviderOption) (*goose.Provider, error) {
	opts := append(providerOptions(), extra...)
	return goose.NewProvider(goose.DialectSQLite3, conn, fsys, opts...)
}

func appliedVersions(ctx context.Context, conn *sql.DB, provider *goose.Provider) ([]int64, error) {
	status, err := provider.Status(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to read migration status: %w", err)
	}
	seen := make(map[int64]struct{}, len(status)+8)
	versions := make([]int64, 0, len(status)+8)
	add := func(v int64) {
		if v <= 0 {
			return
		}
		if _, ok := seen[v]; ok {
			return
		}
		seen[v] = struct{}{}
		versions = append(versions, v)
	}
	for _, s := range status {
		if s.State == goose.StateApplied {
			add(s.Source.Version)
		}
	}
	rows, err := conn.QueryContext(ctx, "SELECT version_id FROM goose_db_version WHERE is_applied = 1")
	if err != nil {
		return nil, fmt.Errorf("failed to read applied migration versions: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var v int64
		if err := rows.Scan(&v); err != nil {
			return nil, fmt.Errorf("failed to read applied migration versions: %w", err)
		}
		switch v {
		case writerFenceVersion:
			v = initialVersion
		case treeFenceVersion:
			v = agentDepthVersion
		}
		add(v)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read applied migration versions: %w", err)
	}
	sort.Slice(versions, func(i, j int) bool { return versions[i] < versions[j] })
	return versions, nil
}

func embeddedVersions(fsys fs.FS) ([]int64, error) {
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return nil, fmt.Errorf("failed to list embedded migrations: %w", err)
	}
	versions := make([]int64, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		prefix, _, ok := strings.Cut(entry.Name(), "_")
		if !ok {
			continue
		}
		v, err := strconv.ParseInt(prefix, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("failed to parse migration version from %q: %w", entry.Name(), err)
		}
		versions = append(versions, v)
	}
	sort.Slice(versions, func(i, j int) bool { return versions[i] < versions[j] })
	return versions, nil
}

func PendingVersions() ([]int64, error) {
	fsys, err := ActiveFS()
	if err != nil {
		return nil, err
	}
	return embeddedVersions(fsys)
}

func subtractVersions(from, minus []int64) []int64 {
	skip := make(map[int64]struct{}, len(minus))
	for _, v := range minus {
		skip[v] = struct{}{}
	}
	out := make([]int64, 0, len(from))
	for _, v := range from {
		if _, ok := skip[v]; !ok {
			out = append(out, v)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}
