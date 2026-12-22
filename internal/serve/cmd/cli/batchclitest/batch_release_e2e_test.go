package clibatchtest

// Both opt-ins in one durable batch, on a clean store and on a store a build
// without them left: each CLI command in its own process with the real App and
// the real tools; only the model is a fake HTTP provider.

import (
	"context"
	"database/sql"
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"testing/fstest"
	"time"

	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/db/migrater"
	"github.com/PHPCraftdream/rush/internal/store/db/storepath"
	"github.com/PHPCraftdream/rush/sdk"
	"github.com/stretchr/testify/require"
)

const (
	oldRoot  = "old-root"
	oldOwner = "old-owner"
)

// seedOldStore writes the store of a build before the logic and resume
// migrations, holding one finished batch.
func (c *durableCLI) seedOldStore(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	path := storepath.ActivePath(c.data)
	conn, err := migrater.OpenWriter(ctx, path)
	require.NoError(t, err)
	defer func() { require.NoError(t, conn.Close()) }()
	all, err := migrater.ActiveFS()
	require.NoError(t, err)
	entries, err := fs.ReadDir(all, ".")
	require.NoError(t, err)
	old := fstest.MapFS{}
	for _, entry := range entries {
		if entry.Name() < "20261208" {
			data, err := fs.ReadFile(all, entry.Name())
			require.NoError(t, err)
			old[entry.Name()] = &fstest.MapFile{Data: data}
		}
	}
	require.Less(t, len(old), len(entries))
	require.NoError(t, migrater.ApplyLocked(ctx, conn, path, old, migrater.MigrateOptions{MayMigrate: true}))

	// "app" is what a build before the writer fence registers; this one is gone.
	hosts := sessionhosts.NewHostStore(conn, c.data, os.Getpid(), "app")
	host, err := hosts.EnsureHost(ctx)
	require.NoError(t, err)
	require.NoError(t, hosts.SimulateCrashForTest())

	q := db.New(conn)
	_, err = q.CreateSession(ctx, db.CreateSessionParams{ID: oldOwner, Title: "old", Origin: "cli"})
	require.NoError(t, err)
	now := time.Now().Unix()
	text := func(value string) sql.NullString { return sql.NullString{String: value, Valid: true} }
	node := db.ReserveBatchNodeParams{
		RootID: oldRoot, OwnerSessionID: oldOwner, HostID: host, RunnerID: "old-runner",
		State: "completed", OutcomeState: "completed", ControlState: "none",
		ProjectionSequence: 2, CreatedAt: now, UpdatedAt: now,
	}
	root, leaf := node, node
	root.NodeID, root.Kind, root.Mode, root.Notify = oldRoot, "batch", text("parallel"), text("all")
	root.ToolCallID, root.InputHash = text("old-call"), text("old-hash")
	root.OriginCli, root.RootSequence = 1, 2
	leaf.NodeID, leaf.ParentID, leaf.Kind, leaf.TaskKind = oldRoot+".1", text(oldRoot), "task", text("test")
	for _, params := range []db.ReserveBatchNodeParams{root, leaf} {
		_, err = q.ReserveBatchNode(ctx, params)
		require.NoError(t, err)
	}
	var newer int
	require.NoError(t, conn.QueryRowContext(ctx,
		`SELECT count(*) FROM sqlite_master WHERE name IN ('batch_questions', 'batch_logic_definitions')`).Scan(&newer))
	require.Zero(t, newer)
}

func (c *durableCLI) oldRows(t *testing.T) []db.BatchNode {
	t.Helper()
	conn, err := db.Connect(context.Background(), c.data)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.ReleaseConn(conn)) }()
	rows, err := db.New(conn).ListBatchNodes(context.Background(), db.ListBatchNodesParams{RootID: oldRoot, OwnerSessionID: oldOwner})
	require.NoError(t, err)
	require.Len(t, rows, 2)
	return rows
}

func (c *durableCLI) fenced(t *testing.T) string {
	t.Helper()
	return c.query(t, `SELECT count(*) FROM goose_db_version WHERE version_id = 99999999999999`)
}

// composedSpec is one durable batch with every opt-in: typed inputs and
// outputs, env with a shadow, two matrix families (one tolerated), an exported
// answer read in `if`, declared timeouts and a second question.
func (c *durableCLI) composedSpec(t *testing.T) []string {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(c.project, "notes.txt"), []byte("alpha-line\nbravo-line\ncharlie-line\n"), 0o600))
	shadow := gatedOn("env.target == 'staging' && env.kind == needs.check.outputs.kind", "check")
	shadow["env"] = map[string]any{"target": "staging"}
	raw, err := json.Marshal(map[string]any{
		"mode": "parallel", "resumable": true,
		"inputs": map[string]any{"target": "prod"},
		"env":    map[string]any{"target": "prod", "kind": "skill", "unread": "declared-only"},
		"items": []any{
			viewProducer("check", builtinSkillFile, map[string]any{"timeout": "90s"}),
			map[string]any{
				"id": "scan", "tool": "view", "input": map[string]any{"file_path": "notes.txt"},
				"matrix": map[string]any{"lines": []int{1, 2}}, "matrix_bind": map[string]any{"limit": "matrix.lines"},
			},
			// Both rows fail and are tolerated: the file does not exist.
			map[string]any{
				"id": "probe", "matrix": map[string]any{"n": []int{1, 2}}, "continue_on_error": true,
				"tool": "view", "input": map[string]any{"file_path": "absent.txt"},
			},
			agentStep("review", "STEP-REVIEW", map[string]any{"exports_answer": true, "timeout": "1h"}),
			agentStep("sign", "STEP-SIGN", gatedOn("answers.review == 'yes' && inputs.target == 'prod'", "review")),
			agentStep("publish", "STEP-PUBLISH", gatedOn(
				"needs.check.outputs.kind == env.kind && env.target == inputs.target && answers.review == 'yes' && needs.probe.result == 'completed'",
				"check", "scan", "probe", "review", "sign")),
			agentStep("reject", "STEP-REJECT", gatedOn("answers.review != 'yes'", "review")),
			matrixCommand(shadow, "echo", "shadowed"),
		},
	})
	require.NoError(t, err)
	return []string{"batch", "run", "-f", c.writeSpec(t, "release.json", string(raw))}
}

func (c *durableCLI) resumeThroughSDK(t *testing.T, root string) {
	t.Helper()
	ctx := context.Background()
	scope, err := sdk.NewBatchQuestionScope(sdk.BatchQuestionScopeSession,
		c.query(t, `SELECT owner_session_id FROM batch_nodes WHERE node_id = ?`, root))
	require.NoError(t, err)
	first := c.openSDK(t, sdk.BatchAnswererLocalOperator)
	questions, _, err := first.ListBatchQuestions(ctx, scope, root)
	require.NoError(t, err)
	_, err = first.AnswerBatchQuestion(ctx, scope, sdkQuestion(t, questions, "Ship it?"), "yes")
	require.NoError(t, err)
	result, err := first.ResumeBatch(ctx, scope, root)
	require.NoError(t, err)
	require.Equal(t, sdk.BatchResumePaused, result.Outcome)
	_, err = first.AnswerBatchQuestion(ctx, scope, sdkQuestion(t, result.Questions, "Which port?"), "8080")
	require.NoError(t, err)
	require.False(t, first.Close().Forced)

	second := c.openSDK(t, sdk.BatchAnswererLocalOperator)
	result, err = second.ResumeBatch(ctx, scope, root)
	require.NoError(t, err)
	require.Equal(t, sdk.BatchResumeFinished, result.Outcome)
	require.Equal(t, "completed", result.State)
	require.False(t, second.Close().Forced)
}

// The batch is interrupted twice and continued by other processes, through the
// CLI and through the SDK. Fails if adoption drops any stored declaration
// (inputs, env, matrix family, tolerance, export) or published output, if the
// upgrade rewrites or loses a row of the old batch, or if a durable batch on
// an upgraded store does not shut older builds out.
func TestBatchReleaseComposedResume(t *testing.T) {
	for _, tc := range []struct {
		name          string
		upgraded, sdk bool
	}{{"clean_cli", false, false}, {"upgraded_cli", true, false}, {"upgraded_sdk", true, true}} {
		t.Run(tc.name, func(t *testing.T) {
			c := newDurableCLI(t, map[string][]durableTurn{
				"STEP-REVIEW":  {askExportTurn("Ship it?", "review"), sayTurn("review done")},
				"STEP-SIGN":    {askTurn("Which port?"), sayTurn("sign done")},
				"STEP-PUBLISH": {sayTurn("publish done")},
				"STEP-REJECT":  {sayTurn("reject done")},
			})
			if tc.sdk {
				for name, value := range map[string]string{
					"RUSH_GLOBAL_DATA": c.global, "XDG_DATA_HOME": c.global,
					"RUSH_GLOBAL_CONFIG": c.config, "XDG_CONFIG_HOME": c.config,
					"RUSH_PROVIDER_CACHE_ONLY": "1",
				} {
					t.Setenv(name, value)
				}
			}
			var oldShow string
			var oldRows []db.BatchNode
			show := func() string {
				code, stdout, stderr := c.run(t, "", "batch", "show", oldRoot)
				require.Equal(t, 0, code, "stdout: %s\nstderr: %s", stdout, stderr)
				return stdout
			}
			if tc.upgraded {
				c.seedOldStore(t)
				oldShow = show() // The first command of this build migrates the store.
				require.Contains(t, oldShow, oldRoot+".1")
				require.Equal(t, "0", c.fenced(t), "upgrading alone must leave rollback possible")
				oldRows = c.oldRows(t)
			}

			hint := c.paused(t, []string{"Ship it?"}, c.composedSpec(t)...)[0]
			root := hint.root
			node := func(n string) string { return root + "." + n }
			require.Equal(t, "1", c.fenced(t))
			for _, n := range []string{"1", "2", "3", "4", "5", "10"} {
				require.Equal(t, "completed", c.state(t, node(n)), "node %s", n)
			}
			for _, n := range []string{"7", "8", "9"} {
				require.Equal(t, "pending", c.state(t, node(n)), "node %s", n)
			}
			require.Equal(t, "2", c.query(t,
				`SELECT count(*) FROM batch_nodes WHERE root_id = ? AND outcome_state = 'failed' AND state = 'completed'`, root))
			require.NotEqual(t, "0", c.query(t,
				`SELECT COALESCE(hard_deadline, 0) FROM batch_questions WHERE node_id = ?`, node("6")))
			review := c.childSession(t, node("6"))

			if tc.sdk {
				c.resumeThroughSDK(t, root)
			} else {
				c.answer(t, hint, "yes")
				second := c.paused(t, []string{"Which port?"}, "batch", "resume", root)[0]
				require.Equal(t, node("7"), second.node)
				require.Equal(t, "completed", c.state(t, node("6")))
				require.Equal(t, "pending", c.state(t, node("8")))
				require.Empty(t, c.provider.seen("STEP-PUBLISH"))
				c.answer(t, second, "8080")
				c.finished(t, root)
			}

			require.Equal(t, "completed", c.state(t, root))
			require.Equal(t, "completed", c.state(t, node("8")))
			require.Equal(t, "skipped", c.state(t, node("9")))
			require.Equal(t, "1", c.decisions(t, node("9")))
			require.Len(t, c.provider.seen("STEP-PUBLISH"), 1)
			require.Empty(t, c.provider.seen("STEP-REJECT"))
			require.Equal(t, review, c.childSession(t, node("6")))
			c.requireOneResult(t, review, "call-STEP-REVIEW-0")
			c.requireOneResult(t, c.childSession(t, node("7")), "call-STEP-SIGN-0")
			for _, step := range []string{"STEP-REVIEW", "STEP-SIGN", "STEP-PUBLISH"} {
				for _, request := range c.provider.seen(step) {
					sent, err := json.Marshal(request)
					require.NoError(t, err)
					require.NotContains(t, string(sent), "declared-only", step)
				}
			}
			if tc.upgraded {
				require.Equal(t, oldRows, c.oldRows(t))
				require.Equal(t, oldShow, show())
				require.Equal(t, "0", c.query(t,
					`SELECT (SELECT count(*) FROM batch_logic_definitions WHERE root_id = ?1)
					+ (SELECT count(*) FROM batch_resume_roots WHERE root_id = ?1)
					+ (SELECT count(*) FROM batch_questions WHERE root_id = ?1)`, oldRoot))
			}
		})
	}
}
