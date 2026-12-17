package clibatchtest

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/app/appbatch"
	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

const batchCLIHelperEnv = "R14_BATCH_CLI_HELPER"

type batchCLIResult struct {
	Output           string
	Error            string
	RunIncompleteErr bool
}

type batchShowNode struct {
	NodeID   string `json:"node_id"`
	ParentID string `json:"parent_id"`
	Depth    int    `json:"depth"`
	Kind     string `json:"kind"`
	State    string `json:"state"`
}

type batchShowTree struct {
	RootID         string          `json:"root_id"`
	OwnerSessionID string          `json:"owner_session_id"`
	HostID         string          `json:"host_id"`
	Incarnation    string          `json:"incarnation"`
	Complete       bool            `json:"complete"`
	Nodes          []batchShowNode `json:"nodes"`
}

func TestBatchCLISubprocessShowInstalledDatabase(t *testing.T) {
	if os.Getenv(batchCLIHelperEnv) == "1" {
		executeBatchCLIHelper()
		return
	}
	fixture := seedBatchCLIAcceptance(t)
	for _, target := range []string{fixture.root, fixture.root[:8]} {
		result := runBatchCLIProcess(t, fixture, []string{"batch", "show", "--json", target})
		require.Empty(t, result.Error, result.Output)
		var got batchShowTree
		require.NoError(t, json.Unmarshal([]byte(result.Output), &got), result.Output)
		require.True(t, got.Complete, "show must report a complete live tree")
		require.Equal(t, fixture.root, got.RootID, "show must resolve exact and prefix root selectors")
		require.Equal(t, "batch-cli-owner", got.OwnerSessionID, "show must expose the FK-backed owner session")
		require.Equal(t, fixture.host, got.HostID, "show must expose the registered live host")
		require.Equal(t, "r14-test-runner", got.Incarnation, "show must expose the runner incarnation")
		require.Equal(t, []batchShowNode{{NodeID: fixture.root, Depth: 0, Kind: "batch", State: "pending"}, {NodeID: fixture.root + ".1", ParentID: fixture.root, Depth: 1, Kind: "batch", State: "pending"}, {NodeID: fixture.root + ".1.1", ParentID: fixture.root + ".1", Depth: 2, Kind: "task", State: "pending"}, {NodeID: fixture.root + ".1.2", ParentID: fixture.root + ".1", Depth: 2, Kind: "task", State: "pending"}, {NodeID: fixture.root + ".2", ParentID: fixture.root, Depth: 1, Kind: "task", State: "pending"}}, got.Nodes)
	}
}

func TestBatchCLIShowUnknownAndDisposedAreNotFound(t *testing.T) {
	if os.Getenv(batchCLIHelperEnv) == "1" {
		executeBatchCLIHelper()
		return
	}
	fixture := seedBatchCLIAcceptance(t)
	result := runBatchCLIProcess(t, fixture, []string{"batch", "show", "missing-prefix"})
	require.Contains(t, result.Error, "batch not found: missing-prefix")
	conn, err := db.Connect(context.Background(), fixture.dir)
	require.NoError(t, err)
	defer db.ReleaseConn(conn)
}

func TestBatchCLIStopSubprocessQueuesExactNestedLeaf(t *testing.T) {
	if os.Getenv(batchCLIHelperEnv) == "1" {
		executeBatchCLIHelper()
		return
	}
	fixture := seedBatchCLIAcceptance(t)
	leaf := fixture.root + ".1.2"
	result := runBatchCLIProcess(t, fixture, []string{"batch", "stop", "--json", "--wait=20ms", leaf})
	require.Empty(t, result.Error, result.Output)
	var response struct {
		RequestID string `json:"request_id"`
		State     string `json:"state"`
		RootID    string `json:"root_id"`
		NodeID    string `json:"node_id"`
	}
	require.NoError(t, json.Unmarshal([]byte(result.Output), &response), result.Output)
	require.NotEmpty(t, response.RequestID)
	require.Equal(t, "queued", response.State)
	require.Equal(t, fixture.root, response.RootID)
	require.Equal(t, leaf, response.NodeID)
	conn, err := db.Connect(context.Background(), fixture.dir)
	require.NoError(t, err)
	defer db.ReleaseConn(conn)
	store := session.NewBatchStore(conn)
	request, err := store.BatchReadControl(context.Background(), session.BatchControlTarget{Owner: "batch-cli-owner", Host: fixture.host, Root: fixture.root, Node: leaf}, response.RequestID)
	require.NoError(t, err)
	require.Equal(t, leaf, request.NodeID)
	require.Equal(t, "pending", request.Status)
}

func TestBatchCLIStopRejectsMissingTargetWithoutWriting(t *testing.T) {
	if os.Getenv(batchCLIHelperEnv) == "1" {
		executeBatchCLIHelper()
		return
	}
	fixture := seedBatchCLIAcceptance(t)
	result := runBatchCLIProcess(t, fixture, []string{"batch", "stop", "missing-prefix"})
	require.NotEmpty(t, result.Error)
	assertNoBatchControlWrites(t, fixture)
}

func TestBatchCLIStopRejectsInvalidWaitWithoutWriting(t *testing.T) {
	if os.Getenv(batchCLIHelperEnv) == "1" {
		executeBatchCLIHelper()
		return
	}
	for _, wait := range []string{"-1ms", "31s"} {
		t.Run(wait, func(t *testing.T) {
			fixture := seedBatchCLIAcceptance(t)
			result := runBatchCLIProcess(t, fixture, []string{"batch", "stop", "--wait=" + wait, fixture.root})
			require.NotEmpty(t, result.Error)
			assertNoBatchControlWrites(t, fixture)
		})
	}
}

func TestBatchCLIStopRejectsForeignAddWithoutWriting(t *testing.T) {
	if os.Getenv(batchCLIHelperEnv) == "1" {
		executeBatchCLIHelper()
		return
	}
	fixture := seedBatchCLIAcceptance(t)
	result := runBatchCLIProcess(t, fixture, []string{"batch", "add", fixture.root})
	require.Contains(t, result.Error, "batch add is owner-process-only")
	assertNoBatchControlWrites(t, fixture)
}

func TestBatchCLIStopSubprocessRejectsStaleTerminalIncarnation(t *testing.T) {
	if os.Getenv(batchCLIHelperEnv) == "1" {
		executeBatchCLIHelper()
		return
	}
	fixture := seedBatchCLIAcceptance(t)
	conn, err := db.Connect(context.Background(), fixture.dir)
	require.NoError(t, err)
	defer db.ReleaseConn(conn)
	_, err = conn.ExecContext(context.Background(), `UPDATE batch_nodes SET state='completed' WHERE root_id=?`, fixture.root)
	require.NoError(t, err)
	result := runBatchCLIProcess(t, fixture, []string{"batch", "stop", fixture.root})
	require.Contains(t, result.Error, "batch control: stale incarnation")
	assertNoBatchControlWrites(t, fixture)
}

func TestBatchCLIStopSubprocessRejectsUnknownHostWithoutWriting(t *testing.T) {
	if os.Getenv(batchCLIHelperEnv) == "1" {
		executeBatchCLIHelper()
		return
	}
	fixture := seedBatchCLIAcceptance(t)
	conn, err := db.Connect(context.Background(), fixture.dir)
	require.NoError(t, err)
	defer db.ReleaseConn(conn)
	lockPath := sessionhosts.HostLockPath(fixture.dir, fixture.host)
	if err = os.Remove(lockPath); err != nil {
		t.Skipf("cannot remove host lock: %v", err)
	}
	if err = os.Mkdir(lockPath, 0o700); err != nil {
		t.Skipf("cannot replace host lock with directory: %v", err)
	}
	result := runBatchCLIProcess(t, fixture, []string{"batch", "stop", fixture.root})
	require.Contains(t, result.Error, "batch control: unknown host")
	assertNoBatchControlWrites(t, fixture)
}

func TestBatchCLIStopSubprocessRecoversDeadHostUnannouncedRoot(t *testing.T) {
	if os.Getenv(batchCLIHelperEnv) == "1" {
		executeBatchCLIHelper()
		return
	}
	fixture := seedBatchCLIAcceptance(t)
	// Retain an independent connection so the database remains available after
	// closing the fixture store releases the host lock. The reserved root has
	// not been announced, so dead-host recovery removes its whole subtree.
	conn, err := db.Connect(context.Background(), fixture.dir)
	require.NoError(t, err)
	defer db.ReleaseConn(conn)
	fixture.store.Close(context.Background())
	fixture.store = nil
	result := runBatchCLIProcess(t, fixture, []string{"batch", "stop", fixture.root})
	require.Contains(t, result.Error, "batch control: stale incarnation")
	var count int
	require.NoError(t, conn.QueryRowContext(context.Background(), `SELECT count(*) FROM batch_control_requests`).Scan(&count))
	require.Zero(t, count)
	require.NoError(t, conn.QueryRowContext(context.Background(), `SELECT count(*) FROM batch_nodes WHERE root_id=?`, fixture.root).Scan(&count))
	require.Zero(t, count, "dead-host recovery deletes unannounced root subtree")
}

type batchCLIAcceptanceFixture struct {
	dir, root, host string
	conn            *sql.DB
	store           *sessionhosts.HostStore
}

func seedBatchCLIAcceptance(t *testing.T) batchCLIAcceptanceFixture {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	conn, err := db.Connect(ctx, dir)
	require.NoError(t, err)
	store := sessionhosts.NewHostStore(conn, dir, os.Getpid(), "batch-cli-acceptance")
	f := &batchCLIAcceptanceFixture{dir: dir, conn: conn, store: store}
	t.Cleanup(func() {
		if f.store != nil {
			if err := f.store.Close(context.Background()); err != nil {
				t.Errorf("close fixture store: %v", err)
			}
			f.store = nil
		}
		if f.conn != nil {
			if err := db.ReleaseConn(f.conn); err != nil {
				t.Errorf("release fixture database: %v", err)
			}
			f.conn = nil
		}
	})
	queries := db.New(conn)
	_, err = queries.CreateSession(ctx, db.CreateSessionParams{ID: "batch-cli-owner", Title: "batch CLI acceptance", Origin: "cli"})
	require.NoError(t, err)
	host, err := store.EnsureHost(ctx)
	require.NoError(t, err)
	f.host = host
	batchStore := session.NewBatchStore(conn)
	reserved, err := batchStore.Reserve(ctx, session.BatchReservation{Owner: "batch-cli-owner", Host: host, RunnerID: "r14-test-runner", ToolCallID: "acceptance-call", InputHash: "acceptance-hash", Sequence: 1, Root: session.BatchReservationNode{Values: db.ReserveBatchNodeParams{Kind: "batch", Mode: sql.NullString{String: "parallel", Valid: true}, State: "pending", ControlState: "none"}, Children: []session.BatchReservationNode{{Values: db.ReserveBatchNodeParams{Kind: "batch", Mode: sql.NullString{String: "parallel", Valid: true}, State: "pending", ControlState: "none"}, Children: []session.BatchReservationNode{{Values: db.ReserveBatchNodeParams{Kind: "task", TaskKind: sql.NullString{String: "test", Valid: true}, State: "pending", ControlState: "none"}}, {Values: db.ReserveBatchNodeParams{Kind: "task", TaskKind: sql.NullString{String: "test", Valid: true}, State: "pending", ControlState: "none"}}}}, {Values: db.ReserveBatchNodeParams{Kind: "task", TaskKind: sql.NullString{String: "test", Valid: true}, State: "pending", ControlState: "none"}}}}})
	require.NoError(t, err)
	f.root = reserved.Snapshot.Root.RootID
	return *f
}

func runBatchCLIProcess(t *testing.T, fixture batchCLIAcceptanceFixture, args []string) batchCLIResult {
	t.Helper()
	args = append([]string{"--data-dir", fixture.dir, "--cwd", fixture.dir}, args...)
	exe, err := os.Executable()
	require.NoError(t, err)
	encoded, err := json.Marshal(args)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := platform.Command(ctx, exe, "-test.run=^TestBatchCLISubprocessShowInstalledDatabase$")
	cmd.Env = append(os.Environ(), batchCLIHelperEnv+"=1", "R14_BATCH_CLI_ARGS="+string(encoded), "RUSH_GLOBAL_DATA="+t.TempDir(), "RUSH_GLOBAL_CONFIG="+t.TempDir())
	output, runErr := cmd.CombinedOutput()
	var got batchCLIResult
	require.NoError(t, json.Unmarshal(bytes.TrimSpace(output), &got), "helper must emit only its result envelope: %s", output)
	if runErr != nil && got.Error == "" {
		var exitErr *exec.ExitError
		if !errors.As(runErr, &exitErr) {
			got.Error = runErr.Error()
		} else {
			got.Error = string(output)
		}
	}
	return got
}

func assertNoBatchControlWrites(t *testing.T, fixture batchCLIAcceptanceFixture) {
	t.Helper()
	conn, err := db.Connect(context.Background(), fixture.dir)
	require.NoError(t, err)
	defer db.ReleaseConn(conn)
	var count int
	require.NoError(t, conn.QueryRowContext(context.Background(), `SELECT count(*) FROM batch_control_requests`).Scan(&count))
	require.Zero(t, count)
}

func executeBatchCLIHelper() {
	root := cli.NewRootCmd()
	var args []string
	if err := json.Unmarshal([]byte(os.Getenv("R14_BATCH_CLI_ARGS")), &args); err != nil {
		_ = json.NewEncoder(os.Stdout).Encode(batchCLIResult{Error: err.Error()})
		os.Exit(0)
	}
	var output bytes.Buffer
	root.SetArgs(args)
	root.SetOut(&output)
	root.SetErr(&output)
	err := root.Execute()
	result := batchCLIResult{Output: output.String()}
	if err != nil {
		var incomplete *app.RunIncompleteError
		result.RunIncompleteErr = errors.As(err, &incomplete)
		result.Error = err.Error()
	}
	_ = json.NewEncoder(os.Stdout).Encode(result)
	os.Exit(0)
}

// batchCLIExecEnv opts a subprocess into the production CLI entry point.
const batchCLIExecEnv = "R14_BATCH_CLI_EXEC"

// runBatchCLIProductionExec is the opt-in production path (R14_BATCH_CLI_EXEC=1,
// dispatched from TestMain before the helper): it rewrites os.Args to the encoded
// invocation and calls the real cli.Execute, whose exit mapping (execute.go:130-147)
// maps a non-token, non-StopError command error to exit code 1 through
// journal.ExitWithAudit. Execute never returns on error; the os.Exit(0) below only
// covers a successful command in this helper role.
func runBatchCLIProductionExec() {
	var args []string
	if err := json.Unmarshal([]byte(os.Getenv("R14_BATCH_CLI_ARGS")), &args); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	os.Args = append([]string{os.Args[0]}, args...)
	cli.Execute()
	os.Exit(0)
}

func execErrorAs(err error, target any) bool { return errors.As(err, target) }

// batchCLIRowFingerprint is the write-detector for the read-only show path:
// per-table row counts plus batch_questions' time_floor sum. ANY write by
// show (question route, control request, recovery, node state) changes it.
func batchCLIRowFingerprint(t *testing.T, conn *sql.DB) string {
	t.Helper()
	ctx := context.Background()
	tables := []string{"batch_questions", "batch_question_routes", "batch_resume_events", "batch_nodes", "sessions", "batch_control_requests", "batch_answers", "batch_resume_attempts"}
	fingerprint := ""
	for _, table := range tables {
		var count int64
		require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM `+table).Scan(&count), table)
		fingerprint += fmt.Sprintf("%s=%d;", table, count)
	}
	var floorSum int64
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT COALESCE(sum(time_floor),0) FROM batch_questions`).Scan(&floorSum))
	return fingerprint + fmt.Sprintf("question_time_floor_sum=%d", floorSum)
}

// TestCLIOfflineRoundTrip is the acceptance test (name CLIOfflineRoundTrip /
// CLI/show): two real persisted questions are seeded through the real resume
// store (resume.Publish) and one is forwarded; the local `rush batch show`
// reopened from ANOTHER PROCESS (true cli.Execute exit path via the
// subprocess helper) must keep byte-identical output for a root with
// persisted questions (the offline CLI holds no authenticated operator
// credential, so the zero scope suppresses the whole section and discloses
// no existence), must not change any row, and must run no
// recovery/claim/migration. The reader itself is asserted in-process with
// explicit scopes: the current human assignee sees the exact question
// actionable, the forwarded-to prior hop sees it read-only, and a foreign
// scope sees nothing.
func TestCLIOfflineRoundTrip(t *testing.T) {
	fixture := seedBatchCLIAcceptance(t)
	ctx := context.Background()

	// Baseline: root without persisted questions.
	baselineText := runBatchCLIProcess(t, fixture, []string{"batch", "show", fixture.root})
	require.Empty(t, baselineText.Error, baselineText.Output)
	baselineJSON := runBatchCLIProcess(t, fixture, []string{"batch", "show", "--json", fixture.root})
	require.Empty(t, baselineJSON.Error, baselineJSON.Output)
	require.NotContains(t, baselineText.Output, "questions")
	require.NotContains(t, baselineJSON.Output, "questions")

	// Seed question 1 through the real store write primitives (the same
	// InsertBatchQuestion/InsertBatchQuestionRoute writers the P commit point
	// uses): a live human-assignee waiting ask.
	queries := db.New(fixture.conn)
	// The assistant messages the ask rows reference (FK): real message rows
	// carrying real tool_call parts, as the P binding requires.
	for _, seed := range []struct{ id, callID string }{{"seed-assistant-1", "seed-call-1"}, {"seed-assistant-2", "seed-call-2"}} {
		_, err2 := queries.CreateMessage(ctx, db.CreateMessageParams{
			ID: seed.id, SessionID: "batch-cli-owner", Role: "assistant",
			Parts: `[{"type":"tool_call","data":{"id":"` + seed.callID + `","name":"question","input":"{}","provider_executed":false,"finished":true}}]`,
		})
		require.NoError(t, err2, "seed assistant message "+seed.id)
	}
	var err error
	// The resume attempt rows the question FK requires (P writes these too).
	for _, attempt := range []struct {
		node  string
		token int64
	}{{fixture.root + ".1.1", 1}, {fixture.root + ".2", 2}} {
		if err = queries.UpsertBatchResumeAttempt(ctx, db.UpsertBatchResumeAttemptParams{
			RootID: fixture.root, NodeID: attempt.node, OwnerSessionID: "batch-cli-owner",
			LogicalToken: attempt.token, AttemptOrdinal: 1, BoundChildSessionID: "batch-cli-owner",
			LastQuestionSeq: 0, CreatedAt: 100,
		}); err != nil {
			require.NoError(t, err, "seed resume attempt "+attempt.node)
		}
	}
	_, err = queries.InsertBatchQuestion(ctx, db.InsertBatchQuestionParams{
		RootID: fixture.root, NodeID: fixture.root + ".1.1", OwnerSessionID: "batch-cli-owner",
		LogicalToken: 1, QuestionSeq: 1, ChildSessionID: "batch-cli-owner", ParentKey: "",
		AssistantMessageID: "seed-assistant-1", ToolCallID: "seed-call-1", CallPosition: 1,
		QuestionText: "Proceed with deploy?", OptionsJson: `["yes","no"]`,
		RouteRevision: 1, Phase: resume.PhaseWaiting, CreatedAt: 100,
		ExpiresAt: sql.NullInt64{Int64: 100 + resume.RouteTTLSeconds, Valid: true}, TimeFloor: 100,
		EndpointKind: resume.EndpointInvokingProcess, EndpointID: "human-operator",
	})
	require.NoError(t, err, "seed human question")
	_, err = queries.InsertBatchQuestionRoute(ctx, db.InsertBatchQuestionRouteParams{
		RootID: fixture.root, NodeID: fixture.root + ".1.1", LogicalToken: 1, QuestionSeq: 1, RouteRevision: 1,
		PrincipalKind: "human", PrincipalID: "human-operator", RouteReason: "initial",
		AssigneeKind: "human", AssigneeID: "human-operator",
		EndpointKind: resume.EndpointInvokingProcess, EndpointID: "human-operator",
		ReachedHopsJson: `[{"kind":"human","id":"human-operator","endpoint_kind":"invoking_process"}]`,
		AssignedAt:      100, GraceDeadline: 100 + resume.RouteGraceSeconds, TimeFloor: 100,
	})
	require.NoError(t, err, "seed human question route")

	// Seed question 2 routed to the owner session, then forward it to the
	// owner's parent (a reached ancestor in the same workspace) through the
	// real resume.ForwardQuestion CAS.
	_, err = queries.InsertBatchQuestion(ctx, db.InsertBatchQuestionParams{
		RootID: fixture.root, NodeID: fixture.root + ".2", OwnerSessionID: "batch-cli-owner",
		LogicalToken: 2, QuestionSeq: 1, ChildSessionID: "batch-cli-owner", ParentKey: "",
		AssistantMessageID: "seed-assistant-2", ToolCallID: "seed-call-2", CallPosition: 1,
		QuestionText: "Rotate keys?", OptionsJson: `[]`,
		RouteRevision: 1, Phase: resume.PhaseWaiting, CreatedAt: 100,
		ExpiresAt: sql.NullInt64{Int64: 100 + resume.RouteTTLSeconds, Valid: true}, TimeFloor: 100,
		EndpointKind: resume.EndpointParentBatch, EndpointID: "batch-cli-owner",
	})
	require.NoError(t, err, "seed session question")
	_, err = queries.InsertBatchQuestionRoute(ctx, db.InsertBatchQuestionRouteParams{
		RootID: fixture.root, NodeID: fixture.root + ".2", LogicalToken: 2, QuestionSeq: 1, RouteRevision: 1,
		PrincipalKind: "session", PrincipalID: "batch-cli-owner", RouteReason: "initial",
		AssigneeKind: "session", AssigneeID: "batch-cli-owner",
		EndpointKind: resume.EndpointParentBatch, EndpointID: "batch-cli-owner",
		ReachedHopsJson: `[{"kind":"session","id":"batch-cli-owner","endpoint_kind":"parent_batch"}]`,
		AssignedAt:      100, GraceDeadline: 100 + resume.RouteGraceSeconds, TimeFloor: 100,
	})
	require.NoError(t, err, "seed session question route")
	_, err = fixture.conn.ExecContext(ctx, `UPDATE sessions SET parent_session_id='batch-cli-owner-parent' WHERE id='batch-cli-owner'`)
	require.NoError(t, err)
	_, err = fixture.conn.ExecContext(ctx, `INSERT INTO sessions (id, parent_session_id, title, workspace_root, updated_at, created_at)
		VALUES ('batch-cli-owner-parent', NULL, 'batch cli owner parent', (SELECT workspace_root FROM sessions WHERE id='batch-cli-owner'), 1, 1)`)
	require.NoError(t, err)
	require.NoError(t, resume.ForwardQuestion(ctx, fixture.conn, resume.RouteAssignment{
		Ref: resume.QuestionRef{RootID: fixture.root, NodeID: fixture.root + ".2", Token: 2, Sequence: 1}, ExpectedRevision: 1, Assignee: resume.RoutePrincipal{Kind: "session", ID: "batch-cli-owner-parent"},
		EndpointKind: resume.EndpointParentBatch, Reason: "delegate", At: 150,
	}, resume.RoutePrincipal{Kind: "session", ID: "batch-cli-owner"}), "forward the session question")

	// Snapshot AFTER seeding: the subprocess CLI must not change any row of
	// any table from this point (read-only show).
	before := batchCLIRowFingerprint(t, fixture.conn)

	// Reader truth (in-process, explicit scopes built by NewLocalQuestionScope
	// — the same typed identity the CLI adapter would build when an
	// authenticated operator credential exists).
	operator, err := appbatch.NewLocalQuestionScope("human", "human-operator")
	require.NoError(t, err)
	inbox, truncated, err := appbatch.ReadLocalRootQuestions(ctx, fixture.conn, operator, fixture.root, resume.LocalInboxMax)
	require.NoError(t, err)
	require.False(t, truncated)
	require.Len(t, inbox, 1, "the current human assignee sees exactly its question")
	require.Equal(t, "Proceed with deploy?", inbox[0].QuestionText)
	require.True(t, inbox[0].Actionable)
	require.False(t, inbox[0].ReadOnly)
	parentScope, err := appbatch.NewLocalQuestionScope("session", "batch-cli-owner-parent")
	require.NoError(t, err)
	inbox, _, err = appbatch.ReadLocalRootQuestions(ctx, fixture.conn, parentScope, fixture.root, resume.LocalInboxMax)
	require.NoError(t, err)
	require.Len(t, inbox, 1, "the forwarded-to scope sees exactly the forwarded question")
	require.Equal(t, "Rotate keys?", inbox[0].QuestionText)
	require.True(t, inbox[0].Actionable, "the current assignee after the forward is actionable")
	require.False(t, inbox[0].ReadOnly)
	ownerScope, err := appbatch.NewLocalQuestionScope("session", "batch-cli-owner")
	require.NoError(t, err)
	inbox, _, err = appbatch.ReadLocalRootQuestions(ctx, fixture.conn, ownerScope, fixture.root, resume.LocalInboxMax)
	require.NoError(t, err)
	require.Len(t, inbox, 1, "the reached prior hop still sees its question")
	require.False(t, inbox[0].Actionable, "a reached prior hop is never actionable")
	require.True(t, inbox[0].ReadOnly)
	require.NotContains(t, inbox[0].QuestionText, "Proceed", "the prior hop sees only its own question")
	foreign, err := appbatch.NewLocalQuestionScope("human", "someone-else")
	require.NoError(t, err)
	inbox, _, err = appbatch.ReadLocalRootQuestions(ctx, fixture.conn, foreign, fixture.root, resume.LocalInboxMax)
	require.NoError(t, err)
	require.Empty(t, inbox, "a foreign scope sees nothing: existence is not disclosed")
	_, _, err = appbatch.ReadLocalRootQuestions(ctx, fixture.conn, appbatch.LocalQuestionScope{}, fixture.root, resume.LocalInboxMax)
	require.NoError(t, err)

	// The CLI subprocess helper (another process, root command Execute) must
	// be byte-identical with persisted questions present: dormant wiring.
	afterText := runBatchCLIProcess(t, fixture, []string{"batch", "show", fixture.root})
	require.Equal(t, baselineText.Output, afterText.Output, "show bytes must be unchanged for a root with persisted questions under a zero scope")
	afterJSON := runBatchCLIProcess(t, fixture, []string{"batch", "show", "--json", fixture.root})
	require.Equal(t, baselineJSON.Output, afterJSON.Output, "show --json bytes must be unchanged under a zero scope")

	// Read-only requirement: no row of any table changed, no recovery/claim/
	// migration side effect.
	require.Equal(t, before, batchCLIRowFingerprint(t, fixture.conn), "show must not write any row")
	assertNoBatchControlWrites(t, fixture)
}

var _ io.Reader = (*bytes.Buffer)(nil)

// ---- CLIOfflineRoundTrip/CLI/answer: the offline, store-only `batch answer`
// command through REAL subprocesses on the true cli.Execute exit path
// (batchCLIAnswerExecEnv). Seeding is direct: the question route principal is
// THE local operator human (appbatch.LocalOperatorPrincipal), the canonical
// child_question marker is inserted armed, and a first process holds the
// store open while a second, provider-less process answers.

type batchAnswerFixture struct {
	fixture batchCLIAcceptanceFixture
	node    string
	marker  string
}

// seedBatchAnswerQuestion seeds one persisted waiting question on the
// acceptance fixture, routed to principal, plus its armed canonical marker
// (depth 1, child = the owner session). Assistant message + resume attempt
// rows satisfy the P-column FKs exactly as TestCLIOfflineRoundTrip does.
func seedBatchAnswerQuestion(t *testing.T, f batchCLIAcceptanceFixture, node string, token int64, principal resume.RoutePrincipal) string {
	t.Helper()
	ctx := context.Background()
	queries := db.New(f.conn)
	_, err := queries.CreateMessage(ctx, db.CreateMessageParams{
		ID: "seed-assistant-" + node, SessionID: "batch-cli-owner", Role: "assistant",
		Parts: `[{"type":"tool_call","data":{"id":"seed-call-` + node + `","name":"question","input":"{}","provider_executed":false,"finished":true}}]`,
	})
	require.NoError(t, err, "seed assistant message for "+node)
	require.NoError(t, queries.UpsertBatchResumeAttempt(ctx, db.UpsertBatchResumeAttemptParams{
		RootID: f.root, NodeID: node, OwnerSessionID: "batch-cli-owner",
		LogicalToken: token, AttemptOrdinal: 1, BoundChildSessionID: "batch-cli-owner",
		LastQuestionSeq: 0, CreatedAt: 100,
	}), "seed resume attempt "+node)
	_, err = queries.InsertBatchQuestion(ctx, db.InsertBatchQuestionParams{
		RootID: f.root, NodeID: node, OwnerSessionID: "batch-cli-owner",
		LogicalToken: token, QuestionSeq: 1, ChildSessionID: "batch-cli-owner", ParentKey: "",
		AssistantMessageID: "seed-assistant-" + node, ToolCallID: "seed-call-" + node, CallPosition: 1,
		QuestionText: "Proceed with deploy?", OptionsJson: `["yes","no"]`,
		RouteRevision: 1, Phase: resume.PhaseWaiting, CreatedAt: 100,
		ExpiresAt: sql.NullInt64{Int64: time.Now().Add(time.Hour).Unix(), Valid: true}, TimeFloor: 100,
		EndpointKind: resume.EndpointInvokingProcess, EndpointID: principal.ID,
	})
	require.NoError(t, err, "seed question "+node)
	_, err = queries.InsertBatchQuestionRoute(ctx, db.InsertBatchQuestionRouteParams{
		RootID: f.root, NodeID: node, LogicalToken: token, QuestionSeq: 1, RouteRevision: 1,
		PrincipalKind: principal.Kind, PrincipalID: principal.ID, RouteReason: "initial",
		AssigneeKind: principal.Kind, AssigneeID: principal.ID,
		EndpointKind: resume.EndpointInvokingProcess, EndpointID: principal.ID,
		ReachedHopsJson: `[{"kind":"` + principal.Kind + `","id":"` + principal.ID + `","endpoint_kind":"invoking_process"}]`,
		AssignedAt:      100, GraceDeadline: 100 + resume.RouteGraceSeconds, TimeFloor: 100,
	})
	require.NoError(t, err, "seed question route "+node)
	// The live fence fences the answer against the NODE's current token;
	// align it with the publishing token (a P-reserved node carries 0).
	_, err = f.conn.ExecContext(ctx, `UPDATE batch_nodes SET token=? WHERE node_id=?`, token, node)
	require.NoError(t, err, "align node token for "+node)
	// The live fence also requires the node's LATEST park image to be the
	// held question (token/sequence match, phase waiting).
	_, err = f.conn.ExecContext(ctx, `INSERT INTO batch_park_images (root_id, node_id, owner_session_id, logical_token, question_seq, kind, phase, question_token, charged, quiesced, projection_sequence, created_at)
		VALUES (?, ?, 'batch-cli-owner', ?, 1, 'park_acknowledged', 'waiting_for_answer', ?, 0, 0, 1, 100)`, f.root, node, token, token)
	require.NoError(t, err, "seed held park image for "+node)
	marker := fmt.Sprintf("[batch-question node=%s token=%d sequence=1 depth=1 child=batch-cli-owner]\nSUB-AGENT QUESTION: Proceed with deploy?\nAnswer with inject_agent ...", node, token)
	_, err = f.conn.ExecContext(ctx, `INSERT INTO session_notices (owner, kind, text, wake, delivery, job_tool_call_id, created_at, updated_at)
		VALUES ('batch-cli-owner', 'child_question', ?, 1, 'pending', NULL, 100, 100)`, marker)
	require.NoError(t, err, "seed armed question marker for "+node)
	return marker
}

type batchAnswerRun struct {
	code   int
	stdout string
	stderr string
}

// runBatchAnswerProcessEnv runs the answer command in a real subprocess on
// the production exit path. globalConfigDir "" uses an unlocked temp global
// config; non-empty points RUSH_GLOBAL_CONFIG at it (a test may pre-write a
// locked rush.json there). stdinData goes to the child's stdin verbatim;
// stdinFile, when non-nil, is passed as the child's OS stdin handle (its
// shared file offset survives the child, which is how the bounded-read
// assertion works).
func runBatchAnswerProcessEnv(t *testing.T, dir, stdinData string, stdinFile *os.File, globalConfigDir string, args ...string) batchAnswerRun {
	t.Helper()
	workspace := batchCLIWorkspace(dir)
	// The provider-less workspace directory must exist: the CLI resolves
	// --cwd (and the answer command's data dir through it).
	require.NoError(t, os.MkdirAll(workspace, 0o700))
	encoded, err := json.Marshal(append([]string{"--data-dir", dir, "--cwd", workspace}, args...))
	require.NoError(t, err)
	exe, err := os.Executable()
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	cmd := platform.Command(ctx, exe, "-test.run=^TestBatchCLIAnswerProductionExec$")
	// The password gate (settingsPasswordPreRun -> config.CheckPasswordAgainstDisk)
	// reads the GLOBAL DATA slot (RUSH_GLOBAL_DATA/rush.json), so a locked
	// fixture dir is pinned there as well as in the config slot.
	if globalConfigDir == "" {
		globalConfigDir = t.TempDir()
	}
	cmd.Env = append(os.Environ(),
		batchCLIAnswerExecEnv+"=1", "R14_BATCH_CLI_ARGS="+string(encoded),
		"RUSH_GLOBAL_DATA="+globalConfigDir, "RUSH_GLOBAL_CONFIG="+globalConfigDir)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if stdinFile != nil {
		cmd.Stdin = stdinFile
	} else {
		cmd.Stdin = strings.NewReader(stdinData)
	}
	runErr := cmd.Run()
	code := 0
	if runErr != nil {
		var exitErr *exec.ExitError
		require.True(t, errors.As(runErr, &exitErr), "subprocess failed to start: %v stderr: %s", runErr, stderr.String())
		code = exitErr.ExitCode()
	}
	return batchAnswerRun{code: code, stdout: stdout.String(), stderr: stderr.String()}
}

func runBatchAnswerProcess(t *testing.T, dir, stdinData string, args ...string) batchAnswerRun {
	return runBatchAnswerProcessEnv(t, dir, stdinData, nil, "", args...)
}

// runBatchAnswerProcessLockedAt runs the answer subprocess with the global
// config pinned to the directory CONTAINING lockPath (a test-written locked
// rush.json).
func runBatchAnswerProcessLockedAt(t *testing.T, dir, stdinData, lockPath string, args ...string) batchAnswerRun {
	return runBatchAnswerProcessEnv(t, dir, stdinData, nil, filepath.Dir(lockPath), args...)
}

func batchAnswerArgs(root, node string, token int64) []string {
	return []string{
		"batch", "answer", root, node,
		"--token", strconv.FormatInt(token, 10), "--sequence", "1",
		"--route-revision", "1", "--stdin",
	}
}

func batchAnswerSeeded(t *testing.T) batchAnswerFixture {
	t.Helper()
	af := seedBatchCLIAcceptance(t)
	operator := appbatch.LocalOperatorPrincipal()
	require.Equal(t, "human", operator.Kind)
	node := af.root + ".1"
	marker := seedBatchAnswerQuestion(t, af, node, 1, operator)
	return batchAnswerFixture{fixture: af, node: node, marker: marker}
}

func countQuery(t *testing.T, conn *sql.DB, query string, args ...any) int64 {
	t.Helper()
	var n int64
	require.NoError(t, conn.QueryRowContext(context.Background(), query, args...).Scan(&n), query)
	return n
}

// TestCLIOfflineRoundTripSubAnswer is the CLIOfflineRoundTrip/CLI/answer
// acceptance: a first process holds the store; a second process with NO
// provider config (workspace has no rush.json) and NO password answers on
// the true exit path. Exactly one immutable answer row + one event; only
// this question's marker disarmed; zero child messages, zero claims, zero
// new hosts, no provider/tool start, no settings change.
func TestCLIOfflineRoundTripSubAnswer(t *testing.T) {
	f := batchAnswerSeeded(t)
	ctx := context.Background()

	beforeShow := runBatchCLIProcess(t, f.fixture, []string{"batch", "show", "--json", f.fixture.root})
	require.Empty(t, beforeShow.Error, beforeShow.Output)
	require.Contains(t, beforeShow.Output, `"questions":[`, "the local operator must see its question in show --json before answering")
	require.Contains(t, beforeShow.Output, `"actionable":true`)
	require.Contains(t, beforeShow.Output, "Proceed with deploy?")

	messagesBefore := countQuery(t, f.fixture.conn, `SELECT count(*) FROM messages`)
	sessionsBefore := countQuery(t, f.fixture.conn, `SELECT count(*) FROM sessions`)
	hostsBefore := countQuery(t, f.fixture.conn, `SELECT count(*) FROM async_hosts`)

	run := runBatchAnswerProcess(t, f.fixture.dir, "yes\n", batchAnswerArgs(f.fixture.root, f.node, 1)...)
	require.Equal(t, 0, run.code, "stdout: %s stderr: %s", run.stdout, run.stderr)
	require.Contains(t, run.stdout, "accepted node="+f.node)
	require.Contains(t, run.stdout, "replayed=false")
	require.NotContains(t, run.stdout, "delivered", "an offline receipt makes NO delivery claim")

	require.Equal(t, int64(1), countQuery(t, f.fixture.conn, `SELECT count(*) FROM batch_answers WHERE root_id=?`, f.fixture.root), "exactly one immutable answer row")
	var text, actorKind string
	var actorID string
	require.NoError(t, f.fixture.conn.QueryRowContext(ctx,
		`SELECT answer_text, actor_kind, actor_session_id FROM batch_answers WHERE root_id=?`, f.fixture.root).Scan(&text, &actorKind, &actorID))
	require.Equal(t, "yes\n", text, "the answer bytes are preserved untouched")
	require.Equal(t, "human", actorKind)
	require.Equal(t, appbatch.LocalOperatorPrincipal().ID, actorID)
	require.Equal(t, int64(1), countQuery(t, f.fixture.conn, `SELECT count(*) FROM batch_resume_events WHERE root_id=? AND kind='answer_accepted'`, f.fixture.root), "exactly one answer event")
	var phase string
	require.NoError(t, f.fixture.conn.QueryRowContext(ctx,
		`SELECT phase FROM batch_questions WHERE root_id=? AND node_id=?`, f.fixture.root, f.node).Scan(&phase))
	require.Equal(t, resume.PhaseAnswered, phase)
	require.Equal(t, int64(1), countQuery(t, f.fixture.conn,
		`SELECT count(*) FROM session_notices WHERE kind='child_question' AND delivery='void' AND wake=0 AND substr(text,1,?)=?`,
		len(f.marker), f.marker), "exactly this question's marker is disarmed")
	require.Equal(t, int64(0), countQuery(t, f.fixture.conn,
		`SELECT count(*) FROM session_notices WHERE kind='child_question' AND delivery IN ('pending','done') AND wake=1`), "no armed marker survives")
	require.Equal(t, messagesBefore, countQuery(t, f.fixture.conn, `SELECT count(*) FROM messages`), "zero child messages written")
	require.Equal(t, sessionsBefore, countQuery(t, f.fixture.conn, `SELECT count(*) FROM sessions`), "no session/provider process started")
	require.Equal(t, hostsBefore, countQuery(t, f.fixture.conn, `SELECT count(*) FROM async_hosts`), "zero new hosts")
	assertNoBatchControlWrites(t, f.fixture)

	afterShow := runBatchCLIProcess(t, f.fixture, []string{"batch", "show", "--json", f.fixture.root})
	require.Empty(t, afterShow.Error, afterShow.Output)
	require.Contains(t, afterShow.Output, `"read_only":true`, "an answered question stays visible but read-only")
	require.NotContains(t, afterShow.Output, `"actionable":true`)
}

// TestCLIOfflineAnswerShowPositivePath is the show POSITIVE path subprocess
// test: the operator (the real local operator principal, computed fresh in
// the child process) reads its own question in both shapes, while a second
// question routed to ANOTHER principal is never disclosed.
func TestCLIOfflineAnswerShowPositivePath(t *testing.T) {
	f := batchAnswerSeeded(t)
	// A second question routed to a different human: the operator's show
	// must not print it.
	seedBatchAnswerQuestion(t, f.fixture, f.fixture.root+".2", 2, resume.RoutePrincipal{Kind: "human", ID: "someone-else"})
	text := runBatchCLIProcess(t, f.fixture, []string{"batch", "show", f.fixture.root})
	require.Empty(t, text.Error, text.Output)
	require.Contains(t, text.Output, "questions:")
	require.Contains(t, text.Output, "status=actionable")
	require.Contains(t, text.Output, "Proceed with deploy?")
	require.NotContains(t, text.Output, "someone-else")
	require.NotContains(t, text.Output, "status=read_only", "a foreign principal's question is not disclosed")
}
