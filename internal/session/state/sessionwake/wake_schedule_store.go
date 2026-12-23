// WakeScheduleStore is the durable wake-schedule store (stage 4a,
// docs/plans/2026-09-24-agent-wakes-and-async-job-control.md sec.4,
// contract 2026-09-27-wake-tools-contract.md sec.1/sec.6). Storage and
// lifecycle only: the worker/timer that polls ClaimDue is stage 4b. Every
// mutation is a lease-keyed CAS, so two concurrent schedulers can never
// double-fire an occurrence (SCHED-1/SCHED-2 in docs/async-invariants.md).
package sessionwake

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"time"
	"unicode/utf8"

	coresession "github.com/PHPCraftdream/rush/internal/session/service"

	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/google/uuid"
)

// WakeKind is the wake_schedules.kind vocabulary.
type WakeKind string

const (
	WakeKindOnce WakeKind = "once"
	WakeKindLoop WakeKind = "loop"
)

// Contract limits (2026-09-27-wake-tools-contract.md sec.6).
const (
	MaxActiveWakeSchedulesPerSession = 20
	MaxWakeMessageLength             = 4000 // runes
	MinWakeOnceDelay                 = 5 * time.Second
	MinLoopInterval                  = 300 * time.Second
	MaxLoopRuns                      = 10000
	MaxWakeHorizon                   = 100 * 365 * 24 * time.Hour // unit-mistake guard only
	// WakeLeaseTTL is how long a ClaimDue lease lasts by default: longer
	// than any single fire's transactional work, short enough that a dead
	// scheduler's rows are recovered on the next sweep.
	WakeLeaseTTL = 5 * time.Minute

	// NoticeKindWakeFired is the session_notices kind for a fired
	// occurrence (existing transport, no new mechanism).
	NoticeKindWakeFired = "wake_fired"
)

// ErrWakeScheduleLimit is the 20-active-schedules-per-session refusal
// (SCHED-4).
var ErrWakeScheduleLimit = errors.New("maximum number of active schedules (20) reached for this session")

// ErrWakeScheduleNotOwned means the caller is not the owning session.
var ErrWakeScheduleNotOwned = errors.New("wake schedule does not belong to this session")

// WakeScheduleStore reads and writes wake_schedules through the shared
// connection pool. It holds no host lock: schedules are claimed by lease
// columns, not OS locks.
//
// WS-1 (#1142 step C): the store also carries the workspace of the process
// it was created in, and scopes BOTH of its scheduler-facing reads
// (ClaimDue's ListDueWakeSchedules and NextDueWakeScheduleAt) by the same
// ownership predicate as coresession.Owns. Filtering only the claim would spin
// the scheduler forever: NextDue would keep returning a due moment that can
// never be claimed.
type WakeScheduleStore struct {
	sqlDB *sql.DB
	q     *db.Queries

	// workspaceRoot is the process's canonical checkout root, and workDir
	// the directory its branch would be read from. home is the SEPARATE
	// "owns its own data directory" flag (config.WorkspaceHome() in
	// production) -- never derived from the root. None are mutated after
	// construction.
	workspaceRoot string
	workDir       string
	home          bool

	route *route // nil: shared only
}

// NewWakeScheduleStore wires the store onto an already-migrated DB handle.
// The legacy (pre-WS-1) shape: workspace "" and home=true -- a home process,
// which owns the unbound rows.
func NewWakeScheduleStore(conn *sql.DB) *WakeScheduleStore {
	return NewWakeScheduleStoreWithWorkspace(conn, "", "", true)
}

// NewWakeScheduleStoreWithWorkspace is NewWakeScheduleStore bound to a
// workspace (#1142 step C). home is the explicit "owns its own data
// directory" flag, not a function of workspaceRoot.
func NewWakeScheduleStoreWithWorkspace(conn *sql.DB, workspaceRoot string, workDir string, home bool) *WakeScheduleStore {
	return &WakeScheduleStore{sqlDB: conn, q: db.New(conn), workspaceRoot: workspaceRoot, workDir: workDir, home: home}
}

// ownsArgs are the store's (workspace_root, home) SQL parameters -- the same
// predicate the session service passes, so both services of one process agree
// on which schedules are theirs. The home flag is the constructor value, not
// a re-derivation from the root.
func (s *WakeScheduleStore) ownsArgs() (workspaceRoot string, home int64) {
	return s.workspaceRoot, coresession.HomeFlag(s.home)
}

// CreateWakeScheduleParams is CreateSchedule's input. RunAt is the first
// scheduled firing (UTC). For a loop, Every must be set; MaxRuns == 0 means
// unbounded (Until still applies); Until == nil means unbounded.
type CreateWakeScheduleParams struct {
	Owner   string
	Kind    WakeKind
	Message string
	RunAt   time.Time
	Every   time.Duration
	MaxRuns int
	Until   *time.Time
}

// Validate enforces the contract limits; the schedule's own clock is the
// caller-supplied now.
func (p CreateWakeScheduleParams) Validate(now time.Time) error {
	if p.Owner == "" {
		return errors.New("wake schedule: owner session is required")
	}
	if n := utf8.RuneCountInString(p.Message); n == 0 || n > MaxWakeMessageLength {
		return fmt.Errorf("wake schedule: message must be 1..%d characters (got %d)", MaxWakeMessageLength, n)
	}
	if p.RunAt.Sub(now) > MaxWakeHorizon {
		return errors.New("wake schedule: scheduled time is over 100 years away")
	}
	switch p.Kind {
	case WakeKindOnce:
		if p.RunAt.Sub(now) < MinWakeOnceDelay {
			return fmt.Errorf("wake schedule: scheduled time must be at least %s in the future", MinWakeOnceDelay)
		}
	case WakeKindLoop:
		if p.Every < MinLoopInterval {
			return fmt.Errorf("wake schedule: every must be at least %s", MinLoopInterval)
		}
		if p.MaxRuns < 0 || p.MaxRuns > MaxLoopRuns {
			return fmt.Errorf("wake schedule: max_runs must be between 1 and %d", MaxLoopRuns)
		}
		if p.Until != nil {
			if p.Until.Sub(now) < MinWakeOnceDelay {
				return fmt.Errorf("wake schedule: until must be at least %s in the future", MinWakeOnceDelay)
			}
			if p.Until.Sub(now) > MaxWakeHorizon {
				return errors.New("wake schedule: until is over 100 years away")
			}
		}
	default:
		return fmt.Errorf("wake schedule: unknown kind %q", p.Kind)
	}
	return nil
}

// CreateSchedule validates and inserts a schedule, enforcing the
// 20-active-per-session limit in the same transaction as the insert
// (SCHED-4).
func (s *WakeScheduleStore) CreateSchedule(ctx context.Context, p CreateWakeScheduleParams, now time.Time) (db.WakeSchedule, error) {
	if err := p.Validate(now); err != nil {
		return db.WakeSchedule{}, err
	}
	var row db.WakeSchedule
	err := s.addWork(ctx, p.Owner, func(t *WakeScheduleStore) (err error) {
		row, err = t.insertSchedule(ctx, p, now)
		return err
	})
	return row, err
}

func (s *WakeScheduleStore) insertSchedule(ctx context.Context, p CreateWakeScheduleParams, now time.Time) (db.WakeSchedule, error) {
	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return db.WakeSchedule{}, fmt.Errorf("wake schedule: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }() // no-op once committed
	q := s.q.WithTx(tx)

	count, err := q.CountActiveWakeSchedulesForOwner(ctx, p.Owner)
	if err != nil {
		return db.WakeSchedule{}, fmt.Errorf("wake schedule: count active: %w", err)
	}
	if count >= MaxActiveWakeSchedulesPerSession {
		return db.WakeSchedule{}, ErrWakeScheduleLimit
	}

	ts := now.Unix()
	row, err := q.InsertWakeSchedule(ctx, db.InsertWakeScheduleParams{
		ID:             "wake_" + uuid.NewString(),
		OwnerSessionID: p.Owner,
		Kind:           string(p.Kind),
		Message:        p.Message,
		NextRunAt:      p.RunAt.UTC().Unix(),
		EveryMs:        p.Every.Milliseconds(),
		MaxRuns:        wakeNullMaxRuns(p.MaxRuns),
		UntilAt:        wakeNullUntil(p.Until),
		CreatedAt:      ts,
		UpdatedAt:      ts,
	})
	if err != nil {
		return db.WakeSchedule{}, fmt.Errorf("wake schedule: insert: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return db.WakeSchedule{}, fmt.Errorf("wake schedule: commit: %w", err)
	}
	return row, nil
}

// ListSchedules returns the owner's schedules, soonest first (wake_list).
func (s *WakeScheduleStore) ListSchedules(ctx context.Context, owner string) ([]db.WakeSchedule, error) {
	t, release, err := s.on(ctx, owner)
	if err != nil {
		return nil, err
	}
	defer release()
	return t.q.ListWakeSchedulesForOwner(ctx, owner)
}

// CountActive returns the owner's active schedule count (limit checks,
// wake_list summaries).
func (s *WakeScheduleStore) CountActive(ctx context.Context, owner string) (int64, error) {
	t, release, err := s.on(ctx, owner)
	if err != nil {
		return 0, err
	}
	defer release()
	return t.q.CountActiveWakeSchedulesForOwner(ctx, owner)
}

// CancelSchedule moves an active schedule to cancelled. Idempotent: an
// already done/cancelled row is a nil no-op; a foreign owner is refused
// (SCHED-5). Cancelling a leased row also drops the lease so a pending
// claim can never fire a cancelled schedule.
func (s *WakeScheduleStore) CancelSchedule(ctx context.Context, owner, id string, now time.Time) error {
	_, err := s.CancelScheduleReport(ctx, owner, id, now)
	return err
}

// CancelScheduleReport is CancelSchedule that also reports whether THIS call
// moved the row from active to cancelled -- the CAS's own rows-affected, so a
// schedule that fired between the caller's look and the cancel reads as
// "nothing cancelled", never as a disguised success.
func (s *WakeScheduleStore) CancelScheduleReport(ctx context.Context, owner, id string, now time.Time) (cancelled bool, err error) {
	err = s.endWork(ctx, owner, func(t *WakeScheduleStore) (err error) {
		cancelled, err = t.cancelOne(ctx, owner, id, now)
		return err
	})
	return cancelled, err
}

func (s *WakeScheduleStore) cancelOne(ctx context.Context, owner, id string, now time.Time) (bool, error) {
	row, err := s.q.GetWakeSchedule(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil // nothing to cancel
	}
	if err != nil {
		return false, fmt.Errorf("wake schedule: get: %w", err)
	}
	if row.OwnerSessionID != owner {
		return false, ErrWakeScheduleNotOwned
	}
	n, err := s.q.CancelWakeSchedule(ctx, db.CancelWakeScheduleParams{
		UpdatedAt: now.Unix(), ID: id, OwnerSessionID: owner,
	})
	if err != nil {
		return false, fmt.Errorf("wake schedule: cancel: %w", err)
	}
	return n > 0, nil
}

// CancelAllForOwner cancels every active schedule of the owner
// (`sessions reset` sibling of ResetOwnerHistory's void passes).
func (s *WakeScheduleStore) CancelAllForOwner(ctx context.Context, owner string, now time.Time) (n int64, err error) {
	err = s.endWork(ctx, owner, func(t *WakeScheduleStore) (err error) {
		n, err = t.cancelAll(ctx, owner, now)
		return err
	})
	return n, err
}

func (s *WakeScheduleStore) cancelAll(ctx context.Context, owner string, now time.Time) (int64, error) {
	n, err := s.q.CancelAllWakeSchedulesForOwner(ctx, db.CancelAllWakeSchedulesForOwnerParams{
		UpdatedAt: now.Unix(), OwnerSessionID: owner,
	})
	if err != nil {
		return 0, fmt.Errorf("wake schedule: cancel all: %w", err)
	}
	return n, nil
}

// ClaimDue atomically leases up to limit due active schedules to leaseOwner
// until now+leaseTTL and returns the claimed rows. The read, the per-row
// lease CAS and the commit are one transaction (the writer connection holds
// the write lock from BEGIN), so concurrent callers get disjoint sets
// (SCHED-2); a row whose lease expired is claimable again.
func (s *WakeScheduleStore) ClaimDue(ctx context.Context, leaseOwner string, now time.Time, limit int, leaseTTL time.Duration) ([]db.WakeSchedule, error) {
	if limit <= 0 {
		return nil, nil
	}
	claimed, err := s.claimDue(ctx, leaseOwner, now, limit, leaseTTL)
	if err != nil {
		return nil, err
	}
	s.eachTree(ctx, func(ctx context.Context, t *WakeScheduleStore) error {
		if len(claimed) >= limit {
			return nil
		}
		part, err := t.claimDue(ctx, leaseOwner, now, limit-len(claimed), leaseTTL)
		for _, row := range part {
			s.route.rows.Store(row.ID, row.OwnerSessionID)
		}
		claimed = append(claimed, part...)
		return err
	})
	return claimed, nil
}

func (s *WakeScheduleStore) claimDue(ctx context.Context, leaseOwner string, now time.Time, limit int, leaseTTL time.Duration) ([]db.WakeSchedule, error) {
	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("wake schedule: claim begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }() // no-op once committed
	q := s.q.WithTx(tx)

	workspaceRoot, home := s.ownsArgs()
	due, err := q.ListDueWakeSchedules(ctx, db.ListDueWakeSchedulesParams{
		NextRunAt:      now.Unix(),
		LeaseExpiresAt: sql.NullInt64{Int64: now.Unix(), Valid: true},
		WorkspaceRoot:  workspaceRoot,
		Home:           home,
		Limit:          int64(limit),
	})
	if err != nil {
		return nil, fmt.Errorf("wake schedule: list due: %w", err)
	}
	nowTS := now.Unix()
	lease := sql.NullString{String: leaseOwner, Valid: true}
	expiry := sql.NullInt64{Int64: now.Add(leaseTTL).Unix(), Valid: true}
	claimed := make([]db.WakeSchedule, 0, len(due))
	for _, row := range due {
		n, err := q.ClaimWakeScheduleLease(ctx, db.ClaimWakeScheduleLeaseParams{
			LeaseOwner: lease, LeaseExpiresAt: expiry, UpdatedAt: nowTS,
			ID: row.ID, LeaseExpiresAt_2: sql.NullInt64{Int64: nowTS, Valid: true},
		})
		if err != nil {
			return nil, fmt.Errorf("wake schedule: claim lease: %w", err)
		}
		if n == 1 {
			// The SELECT row predates the lease write; re-read so callers
			// see the lease they just won.
			fresh, err := q.GetWakeSchedule(ctx, row.ID)
			if err != nil {
				return nil, fmt.Errorf("wake schedule: re-read claimed: %w", err)
			}
			claimed = append(claimed, fresh)
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("wake schedule: claim commit: %w", err)
	}
	return claimed, nil
}

// RecoverExpiredLeases releases every active row whose lease expired
// without firing (SCHED-2). Firing clears the lease in the same
// transaction as the state change, so recovery never duplicates an
// occurrence.
func (s *WakeScheduleStore) RecoverExpiredLeases(ctx context.Context, now time.Time) (int64, error) {
	total, err := s.recoverLeases(ctx, now)
	if err != nil {
		return 0, err
	}
	s.eachTree(ctx, func(ctx context.Context, t *WakeScheduleStore) error {
		n, err := t.recoverLeases(ctx, now)
		total += n
		return err
	})
	return total, nil
}

func (s *WakeScheduleStore) recoverLeases(ctx context.Context, now time.Time) (int64, error) {
	n, err := s.q.RecoverExpiredWakeLeases(ctx, db.RecoverExpiredWakeLeasesParams{
		UpdatedAt: now.Unix(), LeaseExpiresAt: sql.NullInt64{Int64: now.Unix(), Valid: true},
	})
	if err != nil {
		return 0, fmt.Errorf("wake schedule: recover leases: %w", err)
	}
	return n, nil
}

// NextDue returns the earliest next_run_at among the ACTIVE schedules this
// process owns, or nil when none are left -- the scheduler timer's sleep
// target. WS-1 (#1142 step C): the read carries the same ownership filter as
// ClaimDue, so a foreign workspace's due schedule can never move this
// process's timer (that would wake it to an empty claim, forever).
func (s *WakeScheduleStore) NextDue(ctx context.Context) (*time.Time, error) {
	next, err := s.nextDue(ctx)
	if err != nil {
		return nil, err
	}
	s.eachTree(ctx, func(ctx context.Context, t *WakeScheduleStore) error {
		due, err := t.nextDue(ctx)
		if due != nil && (next == nil || due.Before(*next)) {
			next = due
		}
		return err
	})
	return next, nil
}

func (s *WakeScheduleStore) nextDue(ctx context.Context) (*time.Time, error) {
	workspaceRoot, home := s.ownsArgs()
	v, err := s.q.NextDueWakeScheduleAt(ctx, db.NextDueWakeScheduleAtParams{
		WorkspaceRoot: workspaceRoot,
		Home:          home,
	})
	if err != nil {
		return nil, fmt.Errorf("wake schedule: next due: %w", err)
	}
	if v == nil {
		return nil, nil
	}
	sec, ok := v.(int64)
	if !ok {
		return nil, nil
	}
	t := time.Unix(sec, 0).UTC()
	return &t, nil
}

// OpenWakeSchedule is one ACTIVE once schedule as the CLI lifetime and the
// `sessions` readers see it (stage 5a): a wakein/wakeon timer that still
// holds its session's `rush run` open.
type OpenWakeSchedule struct {
	ID        string
	Message   string
	NextRunAt time.Time
}

// OpenOnceWakeSchedules lists owner's ACTIVE once schedules, soonest first.
// Loop schedules are not open work (the CLI cancels them at scope close),
// so they are not reported.
func OpenOnceWakeSchedules(ctx context.Context, s *WakeScheduleStore, owner string) ([]OpenWakeSchedule, error) {
	rows, err := s.ListSchedules(ctx, owner)
	if err != nil {
		return nil, err
	}
	var open []OpenWakeSchedule
	for _, row := range rows {
		if row.Kind != string(WakeKindOnce) || row.State != "active" {
			continue
		}
		open = append(open, OpenWakeSchedule{
			ID: row.ID, Message: row.Message,
			NextRunAt: time.Unix(row.NextRunAt, 0).UTC(),
		})
	}
	sort.Slice(open, func(i, j int) bool { return open[i].NextRunAt.Before(open[j].NextRunAt) })
	return open, nil
}

// OpenOnceWakeSchedulesForOwners is the batched OpenOnceWakeSchedules
// (architect decision 13): the same kind='once'/state='active' predicates in
// one statement (ListOpenOnceWakeSchedulesForOwners), soonest first within
// each owner. Test-binding vs the single-owner read:
// TestOpenOnceWakeSchedulesForOwners_MatchesSingleOwnerRead.
func OpenOnceWakeSchedulesForOwners(ctx context.Context, s *WakeScheduleStore, owners []string) (map[string][]OpenWakeSchedule, error) {
	rows, err := s.openOnceRows(ctx, owners)
	if err != nil {
		return nil, err
	}
	out := make(map[string][]OpenWakeSchedule, len(owners))
	for _, row := range rows {
		out[row.OwnerSessionID] = append(out[row.OwnerSessionID], OpenWakeSchedule{
			ID: row.ID, Message: row.Message,
			NextRunAt: time.Unix(row.NextRunAt, 0).UTC(),
		})
	}
	return out, nil
}

// openOnceRows is one statement for the shared owners and one per tree owner.
func (s *WakeScheduleStore) openOnceRows(ctx context.Context, owners []string) ([]db.WakeSchedule, error) {
	if s.route == nil {
		return s.q.ListOpenOnceWakeSchedulesForOwners(ctx, owners)
	}
	var shared []string
	var out []db.WakeSchedule
	for _, owner := range owners {
		t, release, err := s.on(ctx, owner)
		if err != nil {
			return nil, err
		}
		if t == s {
			release()
			shared = append(shared, owner)
			continue
		}
		rows, err := t.q.ListOpenOnceWakeSchedulesForOwners(ctx, []string{owner})
		release()
		if err != nil {
			return nil, err
		}
		out = append(out, rows...)
	}
	if len(shared) == 0 {
		return out, nil
	}
	rows, err := s.q.ListOpenOnceWakeSchedulesForOwners(ctx, shared)
	return append(out, rows...), err
}
