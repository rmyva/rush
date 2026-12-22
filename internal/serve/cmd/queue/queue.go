// Package queue provides persistent task queue CRUD for batched rush run
// invocations. The backing store is a SQLite table (queue_tasks) created by
// migration 20260520000002.
package queue

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

// TaskStatus represents the lifecycle state of a queue task.
type TaskStatus string

const (
	StatusPending   TaskStatus = "pending"
	StatusRunning   TaskStatus = "running"
	StatusDone      TaskStatus = "done"
	StatusFailed    TaskStatus = "failed"
	StatusCancelled TaskStatus = "cancelled"
)

// Derived waiting states: a task in the waiting state is stored as
// status='pending' plus a wait_reason ('retry' or 'quota') and a due_at unix
// timestamp; State exposes the derived state on every read.
const (
	StateWaitingRetry = "waiting_retry"
	StateWaitingQuota = "waiting_quota"
)

// Task is a row from the queue_tasks table.
type Task struct {
	ID             string
	SessionID      string
	Prompt         string
	Role           string
	MaxCost        float64
	MaxTokens      int64
	TimeoutSec     int64
	Status         TaskStatus
	Cost           float64
	Tokens         int64
	ExitReason     string
	CreatedAt      int64
	StartedAt      sql.NullInt64
	FinishedAt     sql.NullInt64
	WorkspaceRoot  string
	Worktree       string
	WorktreeBase   string
	WorktreeBranch string
	WorktreeFetch  bool
	Attempts       int64
	RetryCount     int64
	WaitReason     string
	DueAt          int64
	State          string
	// Fork patch (verify): the `rush run --verify*` flags stored on the row
	// and forwarded verbatim to the spawned rush run. VerifyRounds is NULL
	// unless the task carries --verify (the flag's "unset" is
	// indistinguishable from an explicit 0 otherwise); VerifyEnv is the
	// KEY=VAL pairs joined with newlines (env values cannot contain newlines
	// in practice); VerifyTimeout keeps the duration string ("300ms", "5m")
	// so sub-second deadlines survive the round trip.
	VerifyCommand string
	VerifyRounds  sql.NullInt64
	VerifyLock    string
	VerifyEnv     string
	VerifyTimeout string
	// Fork patch (write scope): the `rush run --write-scope/--write-deny/
	// --scope-revert` flags stored on the row and forwarded verbatim to the
	// spawned rush run. WriteScope and WriteDeny are the newline-joined
	// globs (stored like VerifyEnv); ScopeRevert is the plain bool.
	WriteScope  string
	WriteDeny   string
	ScopeRevert bool
	// VerifyCommands is a JSON array of additional --verify commands (2nd
	// onward) when more than one --verify was given; VerifyRows is a JSON
	// array of raw --verify-row specs; VerifyWrap is --verify-wrap.
	VerifyCommands string
	VerifyRows     string
	VerifyWrap     string
	// Fork patch (runopts): the shared run-input flags stored on the row
	// and forwarded verbatim to the spawned rush run:
	// --until-review-pass, --max-attempts (NULL when not stored) and the
	// --system-prompt-include paths as a JSON array ('' = none).
	UntilReviewPass      bool
	MaxAttempts          sql.NullInt64
	SystemPromptIncludes string
}

// deriveState maps (status, wait_reason) to the public State value: a pending
// row waiting on retry or quota backoff reports the dedicated waiting state;
// everything else reports its raw status.
func deriveState(status TaskStatus, waitReason string) string {
	if status == StatusPending {
		switch waitReason {
		case "retry":
			return StateWaitingRetry
		case "quota":
			return StateWaitingQuota
		}
	}
	return string(status)
}

// scanTask scans one row of taskColumns into t, setting Status and the
// derived State. Shared by List, Get, and ClaimPendingAt.
func scanTask(scanner interface{ Scan(dest ...any) error }) (Task, error) {
	var t Task
	if err := scanner.Scan(&t.ID, &t.SessionID, &t.Prompt, &t.Role,
		&t.MaxCost, &t.MaxTokens, &t.TimeoutSec, &t.Status,
		&t.Cost, &t.Tokens, &t.ExitReason,
		&t.CreatedAt, &t.StartedAt, &t.FinishedAt, &t.WorkspaceRoot,
		&t.Worktree, &t.WorktreeBase, &t.WorktreeBranch, &t.WorktreeFetch,
		&t.Attempts, &t.RetryCount, &t.WaitReason, &t.DueAt,
		&t.VerifyCommand, &t.VerifyRounds, &t.VerifyLock, &t.VerifyEnv, &t.VerifyTimeout,
		&t.VerifyCommands, &t.VerifyRows, &t.VerifyWrap,
		&t.WriteScope, &t.WriteDeny, &t.ScopeRevert,
		&t.UntilReviewPass, &t.MaxAttempts, &t.SystemPromptIncludes,
	); err != nil {
		return Task{}, err
	}
	t.State = deriveState(t.Status, t.WaitReason)
	return t, nil
}

// taskColumns is the explicit column list every queue_tasks read scans
// ("SELECT *" style expansion, matching internal/db/sql). workspace_root is
// part of it since WS-1 (#1142 step C): an operator listing the queue must
// see which checkout a task belongs to.
const taskColumns = `id, COALESCE(session_id,''), prompt, COALESCE(role,''), COALESCE(max_cost,0), COALESCE(max_tokens,0), COALESCE(timeout_sec,0), status, cost, tokens, COALESCE(exit_reason,''), created_at, started_at, finished_at, workspace_root, COALESCE(worktree,''), COALESCE(worktree_base,''), COALESCE(worktree_branch,''), COALESCE(worktree_fetch,0), COALESCE(attempts,0), COALESCE(retry_count,0), COALESCE(wait_reason,''), COALESCE(due_at,0)` + verifyColumnsSuffix + scopeColumnsSuffix + runOptsColumnsSuffix

// runOptsColumnsSuffix is the additive shared run-input flag persistence
// suffix, in scanTask order.
const runOptsColumnsSuffix = `, COALESCE(until_review_pass,0), max_attempts, COALESCE(system_prompt_includes,'')`

// verifyColumnsSuffix is the additive `rush run --verify*` persistence suffix
// (fork patch (verify)): one entry per Task verify field, in scanTask order.
const verifyColumnsSuffix = `, COALESCE(verify_command,''), verify_rounds, COALESCE(verify_lock,''), COALESCE(verify_env,''), COALESCE(verify_timeout,''), COALESCE(verify_commands,''), COALESCE(verify_rows,''), COALESCE(verify_wrap,'')`

// EncodeVerifyList encodes a string list for storage on a queue row
// ("" for an empty list).
func EncodeVerifyList(vals []string) string {
	if len(vals) == 0 {
		return ""
	}
	b, err := json.Marshal(vals)
	if err != nil {
		return ""
	}
	return string(b)
}

func decodeVerifyList(raw string) []string {
	if raw == "" {
		return nil
	}
	var out []string
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil
	}
	return out
}

// VerifyCommandList decodes the additional --verify commands on the row.
func (t Task) VerifyCommandList() []string { return decodeVerifyList(t.VerifyCommands) }

// VerifyRowSpecs decodes the raw --verify-row specs stored on the row.
func (t Task) VerifyRowSpecs() []string { return decodeVerifyList(t.VerifyRows) }

// scopeColumnsSuffix is the additive `rush run --write-scope*` persistence
// suffix (fork patch (write scope)): one entry per Task scope field, in
// scanTask order.
const scopeColumnsSuffix = ", COALESCE(write_scope,''), COALESCE(write_deny,''), COALESCE(scope_revert,0)"

// Service provides CRUD for the queue_tasks table.
type Service struct {
	db *sql.DB

	// workspaceRoot is the canonical checkout root of the process this
	// service belongs to ("" = home). WS-1 (#1142 step C, P1 of
	// docs/plans/2026-10-01-shared-data-dir.md): Add stamps it on every row,
	// and the claim/reclaim ownership filters below scope a runner to its own
	// workspace's rows, so one shared data dir does not hand one checkout's
	// tasks to another checkout's runner.
	workspaceRoot string
	// home is the explicit "owns its own data directory" flag
	// (config.WorkspaceHome() in production; false only for a linked worktree on the shared data directory, SD-D #1143) -- it,
	// not the workspace root, decides whether legacy '' rows are claimable
	// here.
	home bool

	// ensureOnce/ensureErr back s.ensure: the runtime column migration below
	// (ensureQueueColumns) must run exactly once per Service.
	ensureOnce sync.Once
	ensureErr  error
}

// NewService creates a queue service backed by the given database. It is a
// home service (home=true, workspace "") -- the pre-WS-1 behaviour, kept for
// operator-facing callers.
func NewService(db *sql.DB) *Service {
	return NewServiceWithWorkspace(db, "", true)
}

// NewServiceWithWorkspace is NewService bound to the process's workspace
// (#1142 step C, WS-1/P1). home is the SEPARATE "owns its own data directory"
// flag, never derived from workspaceRoot: a git-checkout runner today is a
// home process (it must keep claiming its legacy ” rows) even though its
// root is non-empty.
func NewServiceWithWorkspace(db *sql.DB, workspaceRoot string, home bool) *Service {
	return &Service{db: db, workspaceRoot: workspaceRoot, home: home}
}

// ensure lazily adds the lane/retry columns (worktree, attempts, wait state,
// ...) and the partial unique index, exactly once per Service. No migration
// file can be added (the migrations package is version-pinned by tests), so
// the schema upgrade happens here at runtime; it is idempotent and tolerant
// of a table that already has some of the columns.
func (s *Service) ensure(ctx context.Context) error {
	s.ensureOnce.Do(func() { s.ensureErr = ensureQueueColumns(ctx, s.db) })
	return s.ensureErr
}

// queueColumns lists the current column names of queue_tasks (empty when the
// table does not exist yet).
func queueColumns(ctx context.Context, db *sql.DB) (map[string]bool, error) {
	rows, err := db.QueryContext(ctx, "PRAGMA table_info(queue_tasks)")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	existing := map[string]bool{}
	for rows.Next() {
		var cid int
		var name, typ string
		var notNull int
		var dflt sql.NullString
		var pk int
		if err := rows.Scan(&cid, &name, &typ, &notNull, &dflt, &pk); err != nil {
			return nil, err
		}
		existing[name] = true
	}
	return existing, rows.Err()
}

// ensureQueueColumns adds any missing queue_tasks columns via ALTER TABLE and
// creates the active-worktree uniqueness index. If PRAGMA table_info returns
// no rows (table not created yet), it returns nil and lets the normal
// queries fail naturally.
func ensureQueueColumns(ctx context.Context, db *sql.DB) error {
	existing, err := queueColumns(ctx, db)
	if err != nil {
		return err
	}
	if len(existing) == 0 {
		return nil
	}

	type colDef struct{ name, ddl string }
	wanted := []colDef{
		{"worktree", "ALTER TABLE queue_tasks ADD COLUMN worktree TEXT NOT NULL DEFAULT ''"},
		{"worktree_base", "ALTER TABLE queue_tasks ADD COLUMN worktree_base TEXT NOT NULL DEFAULT ''"},
		{"worktree_branch", "ALTER TABLE queue_tasks ADD COLUMN worktree_branch TEXT NOT NULL DEFAULT ''"},
		{"worktree_fetch", "ALTER TABLE queue_tasks ADD COLUMN worktree_fetch INTEGER NOT NULL DEFAULT 0"},
		{"attempts", "ALTER TABLE queue_tasks ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0"},
		{"retry_count", "ALTER TABLE queue_tasks ADD COLUMN retry_count INTEGER NOT NULL DEFAULT 0"},
		{"wait_reason", "ALTER TABLE queue_tasks ADD COLUMN wait_reason TEXT NOT NULL DEFAULT ''"},
		{"due_at", "ALTER TABLE queue_tasks ADD COLUMN due_at INTEGER"},
		{"verify_command", "ALTER TABLE queue_tasks ADD COLUMN verify_command TEXT NOT NULL DEFAULT ''"},
		{"verify_rounds", "ALTER TABLE queue_tasks ADD COLUMN verify_rounds INTEGER"},
		{"verify_lock", "ALTER TABLE queue_tasks ADD COLUMN verify_lock TEXT NOT NULL DEFAULT ''"},
		{"verify_env", "ALTER TABLE queue_tasks ADD COLUMN verify_env TEXT NOT NULL DEFAULT ''"},
		{"verify_timeout", "ALTER TABLE queue_tasks ADD COLUMN verify_timeout TEXT NOT NULL DEFAULT ''"},
		{"write_scope", "ALTER TABLE queue_tasks ADD COLUMN write_scope TEXT NOT NULL DEFAULT ''"},
		{"write_deny", "ALTER TABLE queue_tasks ADD COLUMN write_deny TEXT NOT NULL DEFAULT ''"},
		{"scope_revert", "ALTER TABLE queue_tasks ADD COLUMN scope_revert INTEGER NOT NULL DEFAULT 0"},
		{"verify_commands", "ALTER TABLE queue_tasks ADD COLUMN verify_commands TEXT NOT NULL DEFAULT ''"},
		{"verify_rows", "ALTER TABLE queue_tasks ADD COLUMN verify_rows TEXT NOT NULL DEFAULT ''"},
		{"verify_wrap", "ALTER TABLE queue_tasks ADD COLUMN verify_wrap TEXT NOT NULL DEFAULT ''"},
		{"until_review_pass", "ALTER TABLE queue_tasks ADD COLUMN until_review_pass INTEGER NOT NULL DEFAULT 0"},
		{"max_attempts", "ALTER TABLE queue_tasks ADD COLUMN max_attempts INTEGER"},
		{"system_prompt_includes", "ALTER TABLE queue_tasks ADD COLUMN system_prompt_includes TEXT NOT NULL DEFAULT ''"},
	}
	for _, c := range wanted {
		if existing[c.name] {
			continue
		}
		if _, err := db.ExecContext(ctx, c.ddl); err != nil {
			// A concurrent process added it between our PRAGMA read and this ALTER.
			if strings.Contains(err.Error(), "duplicate column name") {
				continue
			}
			return fmt.Errorf("queue ensure column %s: %w", c.name, err)
		}
	}
	_, err = db.ExecContext(ctx,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_queue_worktree_active ON queue_tasks(workspace_root, worktree) WHERE worktree != '' AND status IN ('pending','running')`)
	if err != nil {
		return fmt.Errorf("queue ensure worktree index: %w", err)
	}
	return nil
}

// ownsRow reports whether a queue row's workspace_root belongs to this
// service's workspace -- the same predicate as session.Owns, duplicated here
// because queue is a leaf package and must not import session: a row is ours
// when its workspace_root equals the service's root, or when it is a legacy
// unbound row (”) and the service is a home process.
func (s *Service) ownsRow(rowWorkspaceRoot string) bool {
	if rowWorkspaceRoot == s.workspaceRoot {
		return true
	}
	if rowWorkspaceRoot != "" {
		return false
	}
	return s.home
}

// ownershipFilter is the SQL form of ownsRow, for the claim/reclaim queries.
// Bound through two ? parameters (ownershipArgs): the service's
// workspace_root and its home flag.
const ownershipFilter = ` AND (workspace_root = ? OR (workspace_root = '' AND ? = 1))`

// ownershipArgs are ownershipFilter's parameters: the service's workspace
// root and its home flag (1 for a home process), mirroring session.Owns. The
// flag is the constructor value, not a function of the root.
func (s *Service) ownershipArgs() (workspaceRoot string, home int64) {
	return s.workspaceRoot, homeFlag(s.home)
}

// homeFlag is queue's local copy of the bool->SQL-int mapping (the session
// package's helper of the same name is unexported there).
func homeFlag(home bool) int64 {
	if home {
		return 1
	}
	return 0
}

// Add inserts a new pending task and returns its generated ID.
// WS-1 (#1142 step C): the row is stamped with this service's workspace_root
// so the claim/reclaim ownership filters can keep it with this checkout's
// runner.
func (s *Service) Add(ctx context.Context, sessionID, prompt, role string, maxCost float64, maxTokens, timeoutSec int64) (string, error) {
	return s.AddTask(ctx, Task{
		SessionID: sessionID, Prompt: prompt, Role: role,
		MaxCost: maxCost, MaxTokens: maxTokens, TimeoutSec: timeoutSec,
	})
}

// verifyInsertCols is the additive verify_* column list shared by both
// AddTask INSERT statements (fork patch (verify)).
const verifyInsertCols = `, verify_command, verify_rounds, verify_lock, verify_env, verify_timeout, verify_commands, verify_rows, verify_wrap`

// scopeInsertCols is the additive write-scope column list shared by both
// AddTask INSERT statements (fork patch (write scope)).
const scopeInsertCols = `, write_scope, write_deny, scope_revert`

// verifyInsertArgs appends the matching argument values to args.
func verifyInsertArgs(args []any, t Task) []any {
	return append(args, t.VerifyCommand, t.VerifyRounds, t.VerifyLock, t.VerifyEnv, t.VerifyTimeout,
		t.VerifyCommands, t.VerifyRows, t.VerifyWrap,
		t.WriteScope, t.WriteDeny, t.ScopeRevert)
}

// WriteScopePatterns splits the stored newline-joined write-scope globs
// (nil when the task carries none).
func (t Task) WriteScopePatterns() []string {
	if t.WriteScope == "" {
		return nil
	}
	return strings.Split(t.WriteScope, "\n")
}

// WriteDenyPatterns splits the stored newline-joined write-deny globs
// (nil when the task carries none).
func (t Task) WriteDenyPatterns() []string {
	if t.WriteDeny == "" {
		return nil
	}
	return strings.Split(t.WriteDeny, "\n")
}

// runOptsInsertCols is the additive shared run-input flag column list
// shared by both AddTask INSERT statements.
const runOptsInsertCols = `, until_review_pass, max_attempts, system_prompt_includes`

// runOptsInsertArgs appends the matching argument values to args.
func runOptsInsertArgs(args []any, t Task) []any {
	return append(args, t.UntilReviewPass, t.MaxAttempts, t.SystemPromptIncludes)
}

// VerifyEnvPairs splits the stored newline-joined --verify-env pairs back
// into KEY=VAL entries (empty when the task carries no verify env).
func (t Task) VerifyEnvPairs() []string {
	if t.VerifyEnv == "" {
		return nil
	}
	return strings.Split(t.VerifyEnv, "\n")
}

// SystemPromptIncludePaths decodes the stored JSON array of
// --system-prompt-include paths; nil when empty or malformed.
func (t Task) SystemPromptIncludePaths() []string {
	if t.SystemPromptIncludes == "" {
		return nil
	}
	var paths []string
	if err := json.Unmarshal([]byte(t.SystemPromptIncludes), &paths); err != nil {
		return nil
	}
	return paths
}

// EncodeSystemPromptIncludes encodes --system-prompt-include paths for
// storage (” when none).
func EncodeSystemPromptIncludes(paths []string) string {
	if len(paths) == 0 {
		return ""
	}
	b, err := json.Marshal(paths)
	if err != nil {
		return ""
	}
	return string(b)
}

// AddTask inserts a new pending task, storing lane worktree metadata
// (worktree/worktree_base/worktree_branch). When a worktree slug is given, a
// transaction first refuses to enqueue a second ACTIVE task for the same
// worktree (the (workspace_root, worktree) partial unique index is the
// concurrency backstop).
func (s *Service) AddTask(ctx context.Context, t Task) (string, error) {
	if err := s.ensure(ctx); err != nil {
		return "", err
	}
	id := fmt.Sprintf("q-%d-%s", time.Now().Unix(), uuid.New().String()[:8])
	now := time.Now().Unix()

	ws, home := s.ownershipArgs()

	if t.Worktree != "" {
		rx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return "", fmt.Errorf("queue add: %w", err)
		}
		dup := "worktree %q already has an active queue task"
		var count int
		if err := rx.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM queue_tasks WHERE worktree = ? AND status IN ('pending','running')"+ownershipFilter,
			t.Worktree, ws, home,
		).Scan(&count); err != nil {
			rx.Rollback()
			return "", fmt.Errorf("queue add: %w", err)
		}
		if count > 0 {
			rx.Rollback()
			return "", fmt.Errorf(dup, t.Worktree)
		}
		_, err = rx.ExecContext(ctx,
			`INSERT INTO queue_tasks (id, session_id, prompt, role, max_cost, max_tokens, timeout_sec, status, created_at, workspace_root, worktree, worktree_base, worktree_branch, worktree_fetch`+verifyInsertCols+scopeInsertCols+runOptsInsertCols+`)
			 VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			runOptsInsertArgs(verifyInsertArgs([]any{
				id,
				sql.NullString{String: t.SessionID, Valid: t.SessionID != ""},
				t.Prompt,
				sql.NullString{String: t.Role, Valid: t.Role != ""},
				t.MaxCost, t.MaxTokens, t.TimeoutSec, now, s.workspaceRoot,
				t.Worktree, t.WorktreeBase, t.WorktreeBranch, t.WorktreeFetch,
			}, t), t)...,
		)
		if err != nil {
			rx.Rollback()
			if strings.Contains(err.Error(), "UNIQUE") {
				return "", fmt.Errorf(dup, t.Worktree)
			}
			return "", fmt.Errorf("queue add: %w", err)
		}
		if err := rx.Commit(); err != nil {
			return "", fmt.Errorf("queue add: %w", err)
		}
		return id, nil
	}

	_, err := s.db.ExecContext(ctx,
		`INSERT INTO queue_tasks (id, session_id, prompt, role, max_cost, max_tokens, timeout_sec, status, created_at, workspace_root, worktree, worktree_base, worktree_branch, worktree_fetch`+verifyInsertCols+scopeInsertCols+runOptsInsertCols+`)
		 VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		runOptsInsertArgs(verifyInsertArgs([]any{
			id,
			sql.NullString{String: t.SessionID, Valid: t.SessionID != ""},
			t.Prompt,
			sql.NullString{String: t.Role, Valid: t.Role != ""},
			t.MaxCost, t.MaxTokens, t.TimeoutSec, now, s.workspaceRoot,
			t.Worktree, t.WorktreeBase, t.WorktreeBranch, t.WorktreeFetch,
		}, t), t)...,
	)
	if err != nil {
		return "", fmt.Errorf("queue add: %w", err)
	}
	return id, nil
}

// List returns tasks filtered by status. Empty status means all.
//
// Deliberately NOT ownership-filtered (WS-1, #1142 step C): this is the
// operator's view of the whole queue -- every workspace's tasks, exactly like
// the web session list shows every workspace's sessions. A runner must NOT
// use it to pick work; ClaimPending is the ownership-scoped path.
func (s *Service) List(ctx context.Context, status TaskStatus) ([]Task, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	query := "SELECT " + taskColumns + " FROM queue_tasks"
	var args []any
	switch status {
	case "":
		// all
	case TaskStatus(StateWaitingRetry):
		query += " WHERE status = 'pending' AND wait_reason = 'retry'"
	case TaskStatus(StateWaitingQuota):
		query += " WHERE status = 'pending' AND wait_reason = 'quota'"
	default:
		query += " WHERE status = ?"
		args = append(args, string(status))
	}
	query += " ORDER BY created_at ASC"

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var tasks []Task
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, t)
	}
	return tasks, rows.Err()
}

// Get returns a single task by ID. No ownership filter: an operator (or the
// web payload) asking for one task by its ID gets it, whatever workspace it
// belongs to -- same operator-view rule as List.
func (s *Service) Get(ctx context.Context, id string) (Task, error) {
	if err := s.ensure(ctx); err != nil {
		return Task{}, err
	}
	return scanTask(s.db.QueryRowContext(ctx,
		"SELECT "+taskColumns+" FROM queue_tasks WHERE id = ?",
		id,
	))
}

// ClaimPending atomically picks up to n pending tasks and sets them to
// running. Returns the claimed tasks.
//
// WS-1 (#1142 step C, P1): the scan only sees this service's workspace's
// rows (ownershipFilter / ownsRow). A foreign workspace's pending row is not
// even read here -- it stays 'pending' with started_at NULL and its attempts
// never grow, waiting for its own checkout's runner to claim it. A home
// service ("") claims only legacy ” rows; a linked worktree's rows are none
// of its business.
func (s *Service) ClaimPending(ctx context.Context, n int) ([]Task, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	return s.ClaimPendingAt(ctx, n, time.Now().Unix())
}

// ClaimPendingAt is ClaimPending with an explicit claim clock: rows whose
// due_at backoff has not elapsed (waiting_retry/waiting_quota) are skipped.
// The returned Task values keep the PRE-claim WaitReason so the caller can
// recognise a requeued retry/quota task and continue its session, but report
// status/State running and Attempts incremented by one, matching the UPDATE.
func (s *Service) ClaimPendingAt(ctx context.Context, n int, now int64) ([]Task, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	ws, home := s.ownershipArgs()
	rows, err := tx.QueryContext(ctx,
		"SELECT "+taskColumns+" FROM queue_tasks WHERE status = 'pending' AND (due_at IS NULL OR due_at <= ?)"+ownershipFilter+" ORDER BY created_at ASC LIMIT ?", now, ws, home, n)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tasks []Task
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, t)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// Release the read cursor before issuing writes on the same tx (SQLite
	// dislikes an open cursor during writes); the deferred Close is then a
	// harmless no-op.
	rows.Close()

	for i := range tasks {
		if _, err := tx.ExecContext(ctx,
			"UPDATE queue_tasks SET status = 'running', started_at = ?, attempts = COALESCE(attempts,0)+1, wait_reason = '', due_at = NULL WHERE id = ?",
			now, tasks[i].ID,
		); err != nil {
			return nil, err
		}
		tasks[i].Status = StatusRunning
		tasks[i].State = string(StatusRunning)
		tasks[i].Attempts++
	}
	return tasks, tx.Commit()
}

// UpdateStatus sets the task's final state and metrics.
func (s *Service) UpdateStatus(ctx context.Context, id string, status TaskStatus, cost float64, tokens int64, exitReason string) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	return s.UpdateStatusWithSession(ctx, id, "", status, cost, tokens, exitReason)
}

// UpdateStatusWithSession also records the child run's resolved session ID and
// clears any retry/quota wait state: a terminal status ends the waiting.
func (s *Service) UpdateStatusWithSession(ctx context.Context, id, sessionID string, status TaskStatus, cost float64, tokens int64, exitReason string) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	now := time.Now().Unix()
	_, err := s.db.ExecContext(ctx,
		"UPDATE queue_tasks SET session_id = CASE WHEN ? = '' THEN session_id ELSE ? END, status = ?, cost = ?, tokens = ?, exit_reason = ?, finished_at = ?, wait_reason = '', due_at = NULL WHERE id = ?",
		sessionID, sessionID, string(status), cost, tokens, exitReason, now, id,
	)
	return err
}

// ReclaimRunning resets every task stuck in 'running' back to 'pending' so a
// future `queue run` can pick it up again, clearing the run-scoped fields
// (cost/tokens/exit_reason/started_at/finished_at) left over from the
// abandoned attempt.
//
// Callers MUST call this only while holding the process-exclusive queue.lock
// OS lock (see acquireSpawnLock in internal/cmd/queue.go) — winning that lock
// is authoritative proof no other `queue run` is alive, because a live
// runner keeps the OS lock held for its entire run (flock/LockFileEx
// auto-releases only on process death, mirroring internal/session/lock.go's
// SessionLock). Given that invariant, EVERY row still marked 'running' at
// this point necessarily belongs to a previous runner that died or was
// killed before it could write a final status; there is no live owner it
// could ever steal from.
//
// This deliberately does NOT use a per-task lease, heartbeat, runner ID, or
// any mtime/PID-based liveness threshold. Task #269 (see
// internal/session/lock.go's package doc) found that reclaiming a lock by
// "PID looks dead" or "mtime looks stale" can steal ownership from a holder
// that is merely busy on one long tool call (up to ~45 minutes is normal),
// producing two simultaneous owners. That failure mode requires multiple
// candidate owners racing a time/liveness guess. The queue has none: only
// one process can ever hold queue.lock at a time, so there is nothing for a
// threshold to disambiguate — the OS lock itself is the exact, zero-latency
// answer "is a previous runner still alive", with no window in which a
// healthy runner can be mistaken for a dead one.
//
// WS-1 (#1142 step C, P1): the UPDATE is ownership-filtered, so this only
// reclaims rows of THIS service's workspace. A foreign workspace's running
// row is left exactly as it is: if its runner is alive, that runner holds its
// own OS lock and will finish the row itself; if it is orphaned, it is the
// other checkout's backlog to reclaim, not this one's — the same ownership
// predicate as ClaimPending (and session.Owns).
func (s *Service) ReclaimRunning(ctx context.Context) (int64, error) {
	if err := s.ensure(ctx); err != nil {
		return 0, err
	}
	ws, home := s.ownershipArgs()
	res, err := s.db.ExecContext(ctx,
		`UPDATE queue_tasks
		    SET status = 'pending', cost = 0, tokens = 0, exit_reason = '',
		        started_at = NULL, finished_at = NULL, wait_reason = '', due_at = NULL
		  WHERE status = 'running'`+ownershipFilter,
		ws, home,
	)
	if err != nil {
		return 0, fmt.Errorf("reclaim running tasks: %w", err)
	}
	return res.RowsAffected()
}

// Remove deletes a task by ID (only if in a terminal state).
func (s *Service) Remove(ctx context.Context, id string) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx,
		"DELETE FROM queue_tasks WHERE id = ? AND status IN ('pending', 'done', 'failed', 'cancelled')",
		id,
	)
	return err
}

// Clear removes tasks matching the given statuses. Empty means all terminal states.
func (s *Service) Clear(ctx context.Context, statuses ...TaskStatus) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	if len(statuses) == 0 {
		statuses = []TaskStatus{StatusPending, StatusDone, StatusFailed, StatusCancelled}
	}
	ph := ""
	args := make([]any, len(statuses))
	for i, s := range statuses {
		if i > 0 {
			ph += ","
		}
		ph += "?"
		args[i] = string(s)
	}
	_, err := s.db.ExecContext(ctx,
		"DELETE FROM queue_tasks WHERE status IN ("+ph+")",
		args...,
	)
	return err
}

// MarkWaiting puts a task back into the pending queue under a wait reason
// ('retry' or 'quota') with a due_at backoff deadline, recording the metrics
// of the failed attempt. The task becomes claimable again once ClaimPendingAt's
// clock passes dueAt.
func (s *Service) MarkWaiting(ctx context.Context, id, sessionID, reason string, dueAt int64, retryCount int, cost float64, tokens int64, exitReason string) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx,
		`UPDATE queue_tasks
		    SET session_id = CASE WHEN ? = '' THEN session_id ELSE ? END,
		        status = 'pending', wait_reason = ?, due_at = ?, retry_count = ?,
		        cost = ?, tokens = ?, exit_reason = ?,
		        started_at = NULL, finished_at = NULL
		  WHERE id = ?`,
		sessionID, sessionID, reason, dueAt, retryCount, cost, tokens, exitReason, id,
	)
	return err
}

// NextPendingAt reports the earliest due_at among pending tasks still waiting
// (due_at strictly in the future relative to now), if any.
func (s *Service) NextPendingAt(ctx context.Context, now int64) (int64, bool, error) {
	if err := s.ensure(ctx); err != nil {
		return 0, false, err
	}
	ws, home := s.ownershipArgs()
	var due sql.NullInt64
	err := s.db.QueryRowContext(ctx,
		"SELECT MIN(due_at) FROM queue_tasks WHERE status = 'pending' AND due_at IS NOT NULL AND due_at > ?"+ownershipFilter,
		now, ws, home,
	).Scan(&due)
	if err != nil {
		return 0, false, err
	}
	return due.Int64, due.Valid, nil
}

// WaitingQuotaUntil reports the latest due_at among pending quota-waiting
// tasks, if any: the runner should idle until then before looking for more
// work.
func (s *Service) WaitingQuotaUntil(ctx context.Context, now int64) (int64, bool, error) {
	if err := s.ensure(ctx); err != nil {
		return 0, false, err
	}
	ws, home := s.ownershipArgs()
	var due sql.NullInt64
	err := s.db.QueryRowContext(ctx,
		"SELECT MAX(due_at) FROM queue_tasks WHERE status = 'pending' AND wait_reason = 'quota' AND due_at IS NOT NULL AND due_at > ?"+ownershipFilter,
		now, ws, home,
	).Scan(&due)
	if err != nil {
		return 0, false, err
	}
	return due.Int64, due.Valid, nil
}
