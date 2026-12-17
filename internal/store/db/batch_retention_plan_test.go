package db

import (
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestBatchRetentionRootsJoinUsesOwnerActiveIndex pins the plan of the
// retention query. Its child join (owner_session_id = delegation.child_session_id)
// has no usable index except the partial idx_batch_nodes_owner_active; without it the
// planner scans batch_nodes once per candidate root (or builds a transient
// index per root), which held the writer for over an hour on a store with
// ~10k expired roots.
func TestBatchRetentionRootsJoinUsesOwnerActiveIndex(t *testing.T) {
	t.Parallel()
	conn, _ := newCallTreeTestDB(t)
	rows, err := conn.QueryContext(t.Context(), "EXPLAIN QUERY PLAN "+batchRetentionRoots, time.Now().Unix(), "")
	require.NoError(t, err)
	defer rows.Close()
	var plan []string
	for rows.Next() {
		var id, parent, unused int64
		var detail string
		require.NoError(t, rows.Scan(&id, &parent, &unused, &detail))
		plan = append(plan, detail)
	}
	require.NoError(t, rows.Err())
	joined := strings.Join(plan, "\n")
	require.Contains(t, joined, "idx_batch_nodes_owner_active", "plan:\n%s", joined)
	for _, line := range plan {
		require.NotContains(t, line, "AUTOMATIC", "plan:\n%s", joined)
		require.NotEqual(t, "SCAN child", strings.TrimSpace(line), "plan:\n%s", joined)
	}
}

// TestBatchRetentionRootsFenceTermsUseRootKeys pins the plans of the three
// ADOPT/JOIN/EFFECT fence NOT EXISTS terms: the adoption term must search
// batch_adoptions by its PRIMARY KEY (root_id), the join/effect terms must be
// driven by the root's own keys: the join term searches batch_delegation_joins
// through its PRIMARY KEY (owner_session_id probe) — no transient automatic
// index and no per-candidate scan may enter the plan.
func TestBatchRetentionRootsFenceTermsUseRootKeys(t *testing.T) {
	t.Parallel()
	conn, _ := newCallTreeTestDB(t)
	positional := regexp.MustCompile(`\?(\d+)`).ReplaceAllString(batchRetentionRoots, "?")
	plan := explainQueryPlan(t, conn, positional,
		make([]any, strings.Count(positional, "?"))...)
	joined := strings.Join(plan, "\n")
	t.Logf("BatchRetentionRoots plan (generated SQL):\n%s", joined)
	require.Contains(t, joined, "SEARCH a USING INDEX sqlite_autoindex_batch_adoptions_1 (root_id=?)",
		"the adoption fence term must search batch_adoptions by its PK; plan:\n%s", joined)
	// The join fence term probes batch_delegation_joins by its PRIMARY KEY
	// (owner_session_id, assistant_message_id, tool_call_id, call_position): the
	// owner_session_id= r.owner_session_id equality drives an indexed SEARCH,
	// so no transient automatic index is needed. Pin that SEARCH (never an
	// AUTOMATIC index nor a per-candidate SCAN of batch_delegation_joins)
	// plus the indexed adoption/effect terms.
	require.Contains(t, joined, "SEARCH j USING INDEX sqlite_autoindex_batch_delegation_joins_1 (owner_session_id=?)",
		"the join fence term must search batch_delegation_joins via its PK owner probe; plan:\n%s", joined)
	require.Contains(t, joined, "idx_batch_effect_operations_owner", "plan:\n%s", joined)
	require.Contains(t, joined, "SEARCH e USING INDEX idx_batch_effect_operations_owner (owner_session_id=? AND state=?)",
		"the effect fence term must search batch_effect_operations by the owner index; plan:\n%s", joined)
	for _, line := range plan {
		// The fence terms must never fall back to scanning the fenced tables
		// per candidate nor build transient automatic indexes.
		require.NotContains(t, line, "AUTOMATIC", "plan:\n%s", joined)
		require.NotContains(t, line, "SCAN j", "plan:\n%s", joined)
		require.NotContains(t, line, "SCAN e", "plan:\n%s", joined)
		require.NotContains(t, line, "SCAN a ", "plan:\n%s", joined)
	}
}

// oldBatchOutboxConsumeWithToolResultSQL and oldBatchOutboxInlineElectSQL are
// the OLD literal SQL forms of the two generated outbox queries, copied
// verbatim from the pre-fix hand-written source
// internal/store/db/sql/batch_outbox.sql (named-parameter form, before sqlc
// rewrote them into the ?N-positional literals batchOutboxConsumeWithToolResult
// / batchOutboxInlineElect). NOTE: the OLD EXISTS guard deliberately OMITS the
// root-equality term `c.root_id = batch_nodes.root_id`; the fix ADDS exactly
// that term, so the differential test below can observe the difference.
const oldBatchOutboxConsumeWithToolResultSQL = `UPDATE batch_nodes SET announced = 1, announce_message_id = @message_id, notice_message_id = @message_id,
  delivery = 'done', wake = 0, reacted = 1, updated_at = @updated_at
WHERE batch_nodes.owner_session_id = @owner AND batch_nodes.root_id = @root_id AND batch_nodes.node_id = @node_id
  AND batch_nodes.node_id = batch_nodes.root_id AND batch_nodes.host_id = @host_id AND batch_nodes.runner_id = @runner_id
  AND batch_nodes.tool_call_id = @tool_call_id
  AND batch_nodes.announced = 0 AND batch_nodes.notice_selected = 1 AND batch_nodes.delivery = 'pending'
  AND batch_nodes.state IN ('completed', 'failed', 'cancelled', 'timed_out', 'interrupted', 'skipped')
  AND (SELECT count(*) FROM batch_nodes c WHERE c.root_id = batch_nodes.root_id AND c.node_id != c.root_id) = 1
  AND EXISTS (SELECT 1 FROM batch_nodes c WHERE c.parent_id = batch_nodes.root_id AND c.kind = 'task')`

const oldBatchOutboxInlineElectSQL = `UPDATE batch_nodes SET delivery = 'done', wake = 0, reacted = 1, updated_at = @updated_at
WHERE batch_nodes.owner_session_id = @owner AND batch_nodes.root_id = @root_id AND batch_nodes.node_id = batch_nodes.root_id
  AND batch_nodes.announced = 0 AND batch_nodes.notice_selected = 1 AND batch_nodes.delivery = 'pending'
  AND batch_nodes.state IN ('completed', 'failed', 'cancelled', 'timed_out', 'interrupted', 'skipped')
  AND (SELECT count(*) FROM batch_nodes c WHERE c.root_id = batch_nodes.root_id AND c.node_id != c.root_id) = 1
  AND EXISTS (SELECT 1 FROM batch_nodes c WHERE c.parent_id = batch_nodes.root_id AND c.kind = 'task')
RETURNING *`

// explainQueryPlan returns the EXPLAIN QUERY PLAN detail lines for a statement.
func explainQueryPlan(t *testing.T, conn *sql.DB, query string, args ...any) []string {
	t.Helper()
	rows, err := conn.QueryContext(t.Context(), "EXPLAIN QUERY PLAN "+query, args...)
	require.NoError(t, err)
	defer rows.Close()
	var plan []string
	for rows.Next() {
		var id, parent, unused int64
		var detail string
		require.NoError(t, rows.Scan(&id, &parent, &unused, &detail))
		plan = append(plan, detail)
	}
	require.NoError(t, rows.Err())
	return plan
}

// positionalizeOldLiteral substitutes every @name in an OLD literal with a
// positional ? in order of appearance (SQLite binds plain ? by position;
// identical names always carry identical values here).
func positionalizeOldLiteral(t *testing.T, literal string, vals map[string]any) (string, []any) {
	t.Helper()
	paramRe := regexp.MustCompile(`@[a-z_]+`)
	matches := paramRe.FindAllString(literal, -1)
	args := make([]any, 0, len(matches))
	positional := paramRe.ReplaceAllStringFunc(literal, func(m string) string {
		v, ok := vals[m[1:]]
		require.True(t, ok, "old literal references unbound parameter %s", m)
		args = append(args, v)
		return "?"
	})
	return positional, args
}

// runOldLiteral executes an OLD named-parameter literal via positionalizeOldLiteral.
func runOldLiteral(t *testing.T, conn *sql.DB, literal string, vals map[string]any) (int64, error) {
	t.Helper()
	positional, args := positionalizeOldLiteral(t, literal, vals)
	if strings.Contains(strings.ToUpper(positional), "RETURNING") {
		// RETURNING form: the affected count is the number of returned rows.
		rows, err := conn.QueryContext(t.Context(), positional, args...)
		if err != nil {
			return 0, err
		}
		defer rows.Close()
		n := int64(0)
		for rows.Next() {
			n++
		}
		return n, rows.Err()
	}
	res, err := conn.ExecContext(t.Context(), positional, args...)
	if err != nil {
		return 0, err
	}
	n, err := res.RowsAffected()
	return n, err
}

// batchOutboxFixture is one seeded batch root scenario.
type batchOutboxFixture struct {
	name  string
	owner string
	root  string
}

// seedBatchOutboxFixtures seeds the six differential fixtures into conn.
// All six roots live in one database so predicate-removal mutants that widen
// the correlated subqueries become observable (cross-root contamination).
func seedBatchOutboxFixtures(t *testing.T, conn *sql.DB) []batchOutboxFixture {
	t.Helper()
	fixtures := []batchOutboxFixture{
		{"one-task", "own-1", "root-1"},
		{"two-tasks", "own-2", "root-2"},
		{"only-non-task", "own-3", "root-3"},
		{"nested-batch-task-grandchild", "own-4", "root-4"},
		{"announced", "own-5", "root-5"},
		{"nonterminal", "own-6", "root-6"},
	}
	// Fixed seed time: both copies must start byte-identical.
	const now = int64(1700000000)
	for _, f := range fixtures {
		insertSession(t, conn, f.owner, "", now, now)
	}
	insertBatchNode := func(nodeID, rootID, owner, parentID string, ordinal int, kind, state string, announced int, noticeSelected int, delivery string) {
		t.Helper()
		var announceMsg any
		if announced == 1 {
			announceMsg = nodeID + "-am"
		}
		var noticeKind, noticeState, noticeCause any
		var noticeSeq, noticeOrd any
		if noticeSelected == 1 {
			noticeKind = "root"
			noticeState = "completed"
			noticeCause = "stop"
			noticeSeq = int64(1)
			noticeOrd = int64(0)
		}
		_, err := conn.ExecContext(t.Context(), `INSERT INTO batch_nodes (
			node_id, root_id, owner_session_id, host_id, parent_id, ordinal, kind,
			tool_call_id, input_hash, announced, announce_message_id, mode, task_kind,
			state, cause, notice_selected, notice_kind, notice_state, notice_cause,
			notice_sequence, notice_ordinal, delivery, wake, created_at, updated_at, runner_id
		) VALUES (?, ?, ?, 'host-x', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'runner-x')`,
			nodeID, rootID, owner, nullableStr(parentID), ordinal, kind,
			rootOnly(nodeID, rootID, nodeID+"-tc"), rootOnly(nodeID, rootID, nodeID+"-ih"), announced, announceMsg,
			kindMode(kind), kindTaskKind(kind), state,
			noticeSelected, noticeKind, noticeState, noticeCause,
			noticeSeq, noticeOrd, delivery, noticeSelected, now, now,
		)
		require.NoError(t, err, "seed %s", nodeID)
	}
	for _, f := range fixtures {
		rootState := "completed"
		if f.name == "nonterminal" {
			rootState = "running"
		}
		rootAnnounced := 0
		if f.name == "announced" {
			rootAnnounced = 1
		}
		insertBatchNode(f.root, f.root, f.owner, "", 0, "batch", rootState, rootAnnounced, 1, "pending")
		switch f.name {
		case "one-task", "announced", "nonterminal":
			insertBatchNode(f.root+"-t1", f.root, f.owner, f.root, 1, "task", "completed", 0, 0, "none")
		case "two-tasks":
			insertBatchNode(f.root+"-t1", f.root, f.owner, f.root, 1, "task", "completed", 0, 0, "none")
			insertBatchNode(f.root+"-t2", f.root, f.owner, f.root, 2, "task", "completed", 0, 0, "none")
		case "only-non-task":
			insertBatchNode(f.root+"-b1", f.root, f.owner, f.root, 1, "batch", "completed", 0, 0, "none")
		case "nested-batch-task-grandchild":
			insertBatchNode(f.root+"-b1", f.root, f.owner, f.root, 1, "batch", "completed", 0, 0, "none")
			insertBatchNode(f.root+"-g1", f.root, f.owner, f.root+"-b1", 1, "task", "completed", 0, 0, "none")
		}
	}
	return fixtures
}

func nullableStr(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// Roots carry NOT NULL tool_call_id/input_hash; children must leave them NULL.
func rootOnly(nodeID, rootID, value string) any {
	if nodeID == rootID {
		return value
	}
	return nil
}

func kindMode(kind string) any {
	if kind == "batch" {
		return "parallel"
	}
	return nil
}

func kindTaskKind(kind string) any {
	if kind == "task" {
		return "local"
	}
	return nil
}

// dumpBatchNodes returns a stable full-table dump for row comparison.
func dumpBatchNodes(t *testing.T, conn *sql.DB) []string {
	t.Helper()
	rows, err := conn.QueryContext(t.Context(), `SELECT * FROM batch_nodes ORDER BY node_id`)
	require.NoError(t, err)
	defer rows.Close()
	cols, err := rows.Columns()
	require.NoError(t, err)
	vals := make([]any, len(cols))
	scan := make([]any, len(cols))
	for i := range vals {
		scan[i] = &vals[i]
	}
	formatVal := func(v any) string {
		switch tv := v.(type) {
		case nil:
			return "NULL"
		case []byte:
			return string(tv)
		case int64:
			return strconv.FormatInt(tv, 10)
		case float64:
			return strconv.FormatFloat(tv, 'g', -1, 64)
		default:
			return fmt.Sprintf("%v", tv)
		}
	}
	var out []string
	for rows.Next() {
		require.NoError(t, rows.Scan(scan...))
		parts := make([]string, len(cols))
		for i, col := range cols {
			parts[i] = col + "=" + formatVal(vals[i])
		}
		out = append(out, strings.Join(parts, "|"))
	}
	require.NoError(t, rows.Err())
	return out
}

// TestBatchOutboxConsumeAndElectPlansUseParentIndex pins the plans of both
// generated outbox election queries. Their shared EXISTS/count guards search
// batch_nodes by (root_id, parent_id); the partial root of
// idx_batch_nodes_parent (root_id, parent_id, ordinal) is the only usable
// index. It also logs the before-plan using the OLD literal SQL and the
// after-plan of the generated SQL for comparison.
func TestBatchOutboxConsumeAndElectPlansUseParentIndex(t *testing.T) {
	t.Parallel()
	conn, _ := newCallTreeTestDB(t)

	type queryCase struct {
		name      string
		oldSQL    string
		generated string
	}
	for _, qc := range []queryCase{
		{"BatchOutboxConsumeWithToolResult", oldBatchOutboxConsumeWithToolResultSQL, batchOutboxConsumeWithToolResult},
		{"BatchOutboxInlineElect", oldBatchOutboxInlineElectSQL, batchOutboxInlineElect},
	} {
		beforeSQL, beforeArgs := positionalizeOldLiteral(t, qc.oldSQL, map[string]any{
			"message_id": "", "updated_at": int64(0), "owner": "", "root_id": "",
			"node_id": "", "host_id": "", "runner_id": "", "tool_call_id": "",
		})
		beforePlan := explainQueryPlan(t, conn, beforeSQL, beforeArgs...)
		// The generated SQL uses sqlc's ?N numbered placeholders; rewrite them
		// to plain positional ? for the EXPLAIN-only binding and supply a
		// zero argument per placeholder.
		positionalGenerated := regexp.MustCompile(`\?(\d+)`).ReplaceAllString(qc.generated, "?")
		afterPlan := explainQueryPlan(t, conn, positionalGenerated,
			make([]any, strings.Count(positionalGenerated, "?"))...)
		t.Logf("%s before-plan (OLD literal SQL):\n%s", qc.name, strings.Join(beforePlan, "\n"))
		t.Logf("%s after-plan (generated SQL):\n%s", qc.name, strings.Join(afterPlan, "\n"))
		// The FIXED generated SQL must use the (root_id, parent_id, ordinal)
		// index for its EXISTS guard and must not scan batch_nodes per root.
		joined := strings.Join(afterPlan, "\n")
		require.Contains(t, afterPlan, "SEARCH c USING INDEX idx_batch_nodes_parent (root_id=? AND parent_id=?)",
			"%s after-plan:\n%s", qc.name, joined)
		for _, line := range afterPlan {
			require.NotEqual(t, "SCAN c", strings.TrimSpace(line), "%s after-plan:\n%s", qc.name, joined)
		}
		// The OLD literal (root-equality omitted) is expected to show the bad
		// full SCAN of batch_nodes inside the EXISTS subquery — that scan is
		// exactly what the fix eliminates. If the old plan ever starts using
		// the index too, the differential setup below needs revisiting.
		require.Contains(t, strings.Join(beforePlan, "\n"), "SCAN c",
			"%s before-plan unexpectedly optimised; old/new plans now indistinguishable", qc.name)
	}
}

// TestBatchOutboxOldLiteralMatchesGenerated is a differential test: the OLD
// named-parameter literals and the generated ?N-positional SQL must behave
// identically on identical seeded database copies. The seed carries six
// fixtures (one task, two tasks, only non-task, nested batch+task grandchild,
// announced, nonterminal) in ONE database so widened-predicate mutants are
// observable. For each query and each fixture root it compares the affected
// count and the entire resulting batch_nodes table.
func TestBatchOutboxOldLiteralMatchesGenerated(t *testing.T) {
	t.Parallel()

	// freshPair returns two independently seeded, structurally identical
	// database copies (fresh files, fresh migrations) plus their queries.
	freshPair := func(t *testing.T) (*sql.DB, *Queries, *sql.DB, *Queries) {
		oldConn, oldQ := newCallTreeTestDB(t)
		genConn, genQ := newCallTreeTestDB(t)
		seedBatchOutboxFixtures(t, oldConn)
		seedBatchOutboxFixtures(t, genConn)
		// The two copies must start identical.
		require.Equal(t, dumpBatchNodes(t, oldConn), dumpBatchNodes(t, genConn), "seeded copies differ")
		return oldConn, oldQ, genConn, genQ
	}

	// Fixed and distinct from the seed time: a missing updated_at write shows.
	const now = int64(1700000100)

	for _, f := range []struct {
		name  string
		owner string
		root  string
	}{
		{"one-task", "own-1", "root-1"},
		{"two-tasks", "own-2", "root-2"},
		{"only-non-task", "own-3", "root-3"},
		{"nested-batch-task-grandchild", "own-4", "root-4"},
		{"announced", "own-5", "root-5"},
		{"nonterminal", "own-6", "root-6"},
	} {
		for _, stmt := range []string{"consume", "elect"} {
			t.Run(f.name+"/"+stmt, func(t *testing.T) {
				t.Parallel()
				// Fresh independent old/new fixture copies per statement, so
				// no earlier statement's mutations contaminate this one.
				oldConn, _, genConn, genQ := freshPair(t)

				switch stmt {
				case "consume":
					oldVals := map[string]any{
						"message_id": f.root + "-msg", "updated_at": now,
						"owner": f.owner, "root_id": f.root, "node_id": f.root,
						"host_id": "host-x", "runner_id": "runner-x", "tool_call_id": f.root + "-tc",
					}
					oldAffected, err := runOldLiteral(t, oldConn, oldBatchOutboxConsumeWithToolResultSQL, oldVals)
					require.NoError(t, err)
					genAffected, err := genQ.BatchOutboxConsumeWithToolResult(t.Context(),
						BatchOutboxConsumeWithToolResultParams{
							MessageID:  sql.NullString{String: f.root + "-msg", Valid: true},
							UpdatedAt:  now,
							Owner:      f.owner,
							RootID:     f.root,
							NodeID:     f.root,
							HostID:     "host-x",
							RunnerID:   "runner-x",
							ToolCallID: sql.NullString{String: f.root + "-tc", Valid: true},
						})
					require.NoError(t, err)
					require.Equal(t, oldAffected, genAffected,
						"consume affected mismatch for %s (old=%d generated=%d)", f.name, oldAffected, genAffected)
				case "elect":
					oldAffected, err := runOldLiteral(t, oldConn, oldBatchOutboxInlineElectSQL, map[string]any{
						"updated_at": now, "owner": f.owner, "root_id": f.root,
					})
					require.NoError(t, err)
					_, genErr := genQ.BatchOutboxInlineElect(t.Context(),
						BatchOutboxInlineElectParams{UpdatedAt: now, Owner: f.owner, RootID: f.root})
					require.True(t, genErr == nil || errors.Is(genErr, sql.ErrNoRows),
						"generated inline-elect error: %v", genErr)
					genAffected := int64(0)
					if genErr == nil {
						genAffected = 1
					}
					require.Equal(t, oldAffected, genAffected,
						"inline-elect affected mismatch for %s (old=%d generated=%d)", f.name, oldAffected, genAffected)
				}

				// All resulting rows must match too.
				require.Equal(t, dumpBatchNodes(t, oldConn), dumpBatchNodes(t, genConn),
					"resulting rows mismatch for %s/%s", f.name, stmt)
			})
		}
	}
}

// TestBatchOutboxReactNodesPlanUsesDebtIndex pins the plan of the generated
// BatchOutboxReactNodes statement: the redundant-but-planner-visible
// `delivery != 'void'` fence term lets SQLite use the partial
// idx_batch_nodes_debt (owner_session_id=?) instead of scanning batch_nodes.
func TestBatchOutboxReactNodesPlanUsesDebtIndex(t *testing.T) {
	t.Parallel()
	conn, _ := newCallTreeTestDB(t)
	positional := regexp.MustCompile(`\?(\d+)`).ReplaceAllString(batchOutboxReactNodes, "?")
	plan := explainQueryPlan(t, conn, positional,
		make([]any, strings.Count(positional, "?"))...)
	joined := strings.Join(plan, "\n")
	t.Logf("BatchOutboxReactNodes plan (generated SQL):\n%s", joined)
	require.Contains(t, joined,
		"SEARCH batch_nodes USING INDEX idx_batch_nodes_debt (owner_session_id=?)",
		"react must drive the partial debt index; plan:\n%s", joined)
	for _, line := range plan {
		require.NotContains(t, line, "SCAN batch_nodes", "plan:\n%s", joined)
	}
}

// TestBatchOutboxClearFailurePlan and TestBatchOutboxWakeZeroPlan pin the
// plans of the two remaining outbox statements: both must be exactly
// `SCAN batch_nodes`. No existing index can serve them, since their
// predicates match no partial index WHERE clause (reacted_failed=1 matches
// nothing; wake=1 without reacted=0 excludes idx_batch_nodes_debt and
// idx_batch_nodes_owner_active; delivery IN ('pending','done') excludes
// idx_batch_nodes_pending_notice), and a migration was ruled out for this
// lane, so the full scans are intentional.
func TestBatchOutboxClearFailurePlan(t *testing.T) {
	t.Parallel()
	conn, _ := newCallTreeTestDB(t)
	positional := regexp.MustCompile(`\?(\d+)`).ReplaceAllString(batchOutboxClearFailure, "?")
	plan := explainQueryPlan(t, conn, positional,
		make([]any, strings.Count(positional, "?"))...)
	require.Equal(t, []string{"SCAN batch_nodes"}, plan, "clear-failure plan must be a bare scan")
}

func TestBatchOutboxWakeZeroPlan(t *testing.T) {
	t.Parallel()
	conn, _ := newCallTreeTestDB(t)
	positional := regexp.MustCompile(`\?(\d+)`).ReplaceAllString(batchOutboxWakeZero, "?")
	plan := explainQueryPlan(t, conn, positional,
		make([]any, strings.Count(positional, "?"))...)
	require.Equal(t, []string{"SCAN batch_nodes"}, plan, "wake-zero plan must be a bare scan")
}

// oldBatchOutboxReactNodesSQL is the pre-fix named-parameter literal, kept
// verbatim as the differential baseline for BatchOutboxReactNodes.
const oldBatchOutboxReactNodesSQL = `-- name: BatchOutboxReactNodes :execrows
UPDATE batch_nodes SET reacted = 1, updated_at = @updated_at
WHERE batch_nodes.owner_session_id = @owner AND notice_selected = 1 AND batch_nodes.delivery = 'done' AND batch_nodes.wake = 1 AND batch_nodes.reacted = 0
  AND EXISTS (SELECT 1 FROM batch_nodes r WHERE r.node_id = batch_nodes.root_id AND r.announced = 1)
`

// TestBatchOutboxReactNodesOldLiteralMatchesGenerated is a differential test:
// the pre-fix old literal and the generated ?N SQL (which adds the logically
// implied `delivery != 'void'` fence term) must behave identically on
// identical seeded database copies. Four fixtures (matched, void delivery,
// unannounced root, pending delivery) live in ONE database so widened
// predicates are observable; per-owner subtests compare the affected count
// and the entire resulting batch_nodes table.
func TestBatchOutboxReactNodesOldLiteralMatchesGenerated(t *testing.T) {
	t.Parallel()

	// seedReactFixtures seeds the four react fixtures into conn.
	seedReactFixtures := func(t *testing.T, conn *sql.DB) {
		t.Helper()
		const now = int64(1700000000)
		insertNode := func(nodeID, rootID, owner, parentID, kind, delivery string, announced, noticeSelected int) {
			t.Helper()
			var announceMsg any
			if announced == 1 {
				announceMsg = nodeID + "-am"
			}
			var noticeKind, noticeState, noticeCause any
			var noticeSeq, noticeOrd any
			if noticeSelected == 1 {
				noticeKind = "root"
				noticeState = "completed"
				noticeCause = "stop"
				noticeSeq = int64(1)
				noticeOrd = int64(0)
			}
			_, err := conn.ExecContext(t.Context(), `INSERT INTO batch_nodes (
				node_id, root_id, owner_session_id, host_id, parent_id, ordinal, kind,
				tool_call_id, input_hash, announced, announce_message_id, mode, task_kind,
				state, cause, notice_selected, notice_kind, notice_state, notice_cause,
				notice_sequence, notice_ordinal, delivery, wake, created_at, updated_at, runner_id
			) VALUES (?, ?, ?, 'host-x', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'runner-x')`,
				nodeID, rootID, owner, nullableStr(parentID), 0, kind,
				rootOnly(nodeID, rootID, nodeID+"-tc"), rootOnly(nodeID, rootID, nodeID+"-ih"),
				announced, announceMsg, kindMode(kind), kindTaskKind(kind), "completed",
				noticeSelected, noticeKind, noticeState, noticeCause,
				noticeSeq, noticeOrd, delivery, noticeSelected, now, now,
			)
			require.NoError(t, err, "seed %s", nodeID)
		}
		for _, f := range []struct {
			owner, root, childDelivery string
			rootAnnounced              int
		}{
			{"own-1", "root-1", "done", 1},
			{"own-2", "root-2", "void", 1},
			{"own-3", "root-3", "done", 0},
			{"own-4", "root-4", "pending", 1},
		} {
			insertSession(t, conn, f.owner, "", now, now)
			insertNode(f.root, f.root, f.owner, "", "batch", "none", f.rootAnnounced, 0)
			insertNode(f.root+"-c1", f.root, f.owner, f.root, "task", f.childDelivery, 0, 1)
		}
	}

	// Fixed and distinct from the seed time: a missing updated_at write shows.
	const now = int64(1700000100)

	for _, f := range []struct {
		name  string
		owner string
	}{
		{"matched", "own-1"},
		{"void", "own-2"},
		{"unannounced", "own-3"},
		{"pending", "own-4"},
	} {
		t.Run(f.name, func(t *testing.T) {
			t.Parallel()
			// Fresh independent old/new fixture copies per subtest, so no
			// earlier subtest's mutations contaminate this one.
			oldConn, _ := newCallTreeTestDB(t)
			genConn, genQ := newCallTreeTestDB(t)
			seedReactFixtures(t, oldConn)
			seedReactFixtures(t, genConn)
			// The two copies must start identical.
			require.Equal(t, dumpBatchNodes(t, oldConn), dumpBatchNodes(t, genConn),
				"seeded copies differ")

			oldAffected, err := runOldLiteral(t, oldConn, oldBatchOutboxReactNodesSQL, map[string]any{
				"updated_at": now, "owner": f.owner,
			})
			require.NoError(t, err)
			genAffected, err := genQ.BatchOutboxReactNodes(t.Context(),
				BatchOutboxReactNodesParams{UpdatedAt: now, Owner: f.owner})
			require.NoError(t, err)
			require.Equal(t, oldAffected, genAffected,
				"react affected mismatch for %s (old=%d generated=%d)", f.name, oldAffected, genAffected)

			// All resulting rows must match too.
			require.Equal(t, dumpBatchNodes(t, oldConn), dumpBatchNodes(t, genConn),
				"resulting rows mismatch for %s", f.name)
		})
	}
}
