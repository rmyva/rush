// H4 W2 scope-time batch dead-host recovery: the coordinator hooks
// (runningWorkOpen, CLIActiveWork's batch branch, the turn preamble) must
// recover this owner's dead-host roots before answering, bounded to ONE
// candidate root per call, with negative verdicts (alive/unknown/probe
// error) writing nothing.
package agent

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchcore/modelcontrol"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/drainctl"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"

	"github.com/PHPCraftdream/rush/internal/session"
	sessionlock "github.com/PHPCraftdream/rush/internal/session/proc/sessionlock"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

// batchScopeRecoveryFixture is the shared standalone-coordinator fixture: a
// temp data dir + raw conn, a bound node facts source, and a dead host whose
// lock file has been created and released.
func batchScopeRecoveryFixture(t *testing.T, deadHost string) (*coordinator, *sql.DB, string) {
	t.Helper()
	conn, dataDir := batchFixtureConn(t)
	lk, err := sessionlock.TryAcquireFileLock(sessionhosts.HostLockPath(dataDir, deadHost))
	require.NoError(t, err)
	require.NoError(t, lk.Release())
	c := newBatchRuntimeCoordinator()
	bindBatchNodeFacts(t, c, conn, dataDir)
	return c, conn, dataDir
}

// batchScopeRootState reads the ROOT node's (state, outcome_code) for rootID.
func batchScopeRootState(t *testing.T, conn *sql.DB, rootID string) (string, string) {
	t.Helper()
	var state, outcome string
	require.NoError(t, conn.QueryRowContext(t.Context(), `SELECT state, outcome_code FROM batch_nodes WHERE root_id = ? AND kind = 'batch'`, rootID).Scan(&state, &outcome))
	return state, outcome
}

// batchScopeSelectedNotices reads (count, max wake) over the root's selected
// recovery notices.
func batchScopeSelectedNotices(t *testing.T, conn *sql.DB, rootID string) (int, int) {
	t.Helper()
	var count, wake int
	require.NoError(t, conn.QueryRowContext(t.Context(), `SELECT count(*), coalesce(max(wake), 0) FROM batch_nodes WHERE root_id = ? AND notice_selected = 1`, rootID).Scan(&count, &wake))
	return count, wake
}

// batchScopeInterruptedRoots counts INTERRUPTED ROOT rows among rootIDs.
func batchScopeInterruptedRoots(t *testing.T, conn *sql.DB, rootIDs ...string) int {
	t.Helper()
	var n int
	args := make([]any, 0, len(rootIDs))
	placeholders := ""
	for i, id := range rootIDs {
		if i > 0 {
			placeholders += ","
		}
		placeholders += "?"
		args = append(args, id)
	}
	require.NoError(t, conn.QueryRowContext(t.Context(), `SELECT count(*) FROM batch_nodes WHERE kind = 'batch' AND state = 'interrupted' AND root_id IN (`+placeholders+`)`, args...).Scan(&n))
	return n
}

// TestBatchScopeRecovery_CLIScopeRecoversDeadCandidate pins runningWorkOpen's
// H4 W2 hook: CLIScope recovers the dead-host root BEFORE the fresh live
// read, so a recovered root (wake=1) with nothing else outstanding closes
// the scope.
func TestBatchScopeRecovery_CLIScopeRecoversDeadCandidate(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	c, conn, _ := batchScopeRecoveryFixture(t, "scope-dead-host")
	root, _ := b1SeedBatchRootOnHost(t, conn, "sess-scope", "call-scope", "scope-dead-host", "running")

	st, err := c.CLIScope(ctx, "sess-scope")
	require.NoError(t, err)
	require.False(t, st.WorkOpen, "a recovered root (wake=1) with nothing else outstanding must close the scope")
	require.Equal(t, DrainOwed, st.Drain)

	state, outcome := batchScopeRootState(t, conn, root)
	require.Equal(t, "interrupted", state)
	require.Equal(t, "host_lost", outcome)

	count, wake := batchScopeSelectedNotices(t, conn, root)
	require.Equal(t, 1, count)
	require.Equal(t, 1, wake, "the settled root's notice wakes the owning session's model")
}

// TestBatchScopeRecovery_CLIActiveWorkRecoversDeadCandidate pins
// cliActiveWorkBatch's hook: a recovered dead root must not keep the CLI
// active.
func TestBatchScopeRecovery_CLIActiveWorkRecoversDeadCandidate(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	c, conn, _ := batchScopeRecoveryFixture(t, "scope-cli-dead")
	root, _ := b1SeedBatchRootOnHost(t, conn, "sess-cli", "call-cli", "scope-cli-dead", "running")

	active, err := c.CLIActiveWork(ctx, "sess-cli")
	require.NoError(t, err)
	require.False(t, active, "a recovered dead root must not keep the CLI active")

	state, _ := batchScopeRootState(t, conn, root)
	require.Equal(t, "interrupted", state)
}

// TestBatchScopeRecovery_AllDeadHostRootsSettleInOneCall: every live root on a
// provably dead host settles in ONE scope call; there is no one-root budget
// that could leave a dead host's root keeping the scope open.
func TestBatchScopeRecovery_AllDeadHostRootsSettleInOneCall(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	c, conn, _ := batchScopeRecoveryFixture(t, "scope-budget-dead")
	root1, _ := b1SeedBatchRootOnHost(t, conn, "sess-budget", "call-b1", "scope-budget-dead", "running")
	root2, _ := b1SeedBatchRootOnHost(t, conn, "sess-budget", "call-b2", "scope-budget-dead", "running")

	active, err := c.CLIActiveWork(ctx, "sess-budget")
	require.NoError(t, err)
	require.False(t, active, "every dead-host root settles in one scope call")
	require.Equal(t, 2, batchScopeInterruptedRoots(t, conn, root1, root2))
}

// TestBatchScopeRecovery_NegativeVerdictsWriteNothing pins the dead-only
// authority: alive hosts, unknown hosts and failed probes never write.
func TestBatchScopeRecovery_NegativeVerdictsWriteNothing(t *testing.T) {
	t.Parallel()
	t.Run("alive", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		conn, dataDir := batchFixtureConn(t)
		holder, err := sessionlock.TryAcquireFileLock(sessionhosts.HostLockPath(dataDir, "scope-alive-host"))
		require.NoError(t, err)
		t.Cleanup(func() { _ = holder.Release() })
		c := newBatchRuntimeCoordinator()
		bindBatchNodeFacts(t, c, conn, dataDir)
		root, _ := b1SeedBatchRootOnHost(t, conn, "sess-alive", "call-alive", "scope-alive-host", "running")

		st, err := c.CLIScope(ctx, "sess-alive")
		require.NoError(t, err)
		require.True(t, st.WorkOpen, "a running root on a live host must keep the scope open")
		state, _ := batchScopeRootState(t, conn, root)
		require.Equal(t, "running", state, "a live host's root must never be recovered")
	})

	t.Run("unknown", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		conn, dataDir := batchFixtureConn(t)
		require.NoError(t, os.MkdirAll(sessionhosts.HostLockPath(dataDir, "scope-unknown-host"), 0o755))
		probeStatus, probeErr := sessionhosts.ProbeHostShared(dataDir, "scope-unknown-host")
		require.Equal(t, session.HostStatusUnknown, probeStatus)
		require.Error(t, probeErr)
		c := newBatchRuntimeCoordinator()
		bindBatchNodeFacts(t, c, conn, dataDir)
		root, _ := b1SeedBatchRootOnHost(t, conn, "sess-unknown", "call-unknown", "scope-unknown-host", "running")
		beforeNodes, err := db.New(conn).ListBatchNodes(ctx, db.ListBatchNodesParams{RootID: root, OwnerSessionID: "sess-unknown"})
		require.NoError(t, err)

		beforeState, beforeOutcome := batchScopeRootState(t, conn, root)
		require.Equal(t, "running", beforeState)
		require.Empty(t, beforeOutcome)
		st, err := c.CLIScope(ctx, "sess-unknown")
		require.NoError(t, err)
		require.True(t, st.WorkOpen, "an unknown host must keep the scope open (conservative)")
		state, outcome := batchScopeRootState(t, conn, root)
		require.Equal(t, beforeState, state)
		require.Equal(t, beforeOutcome, outcome)
		count, wake := batchScopeSelectedNotices(t, conn, root)
		require.Zero(t, count)
		require.Zero(t, wake)
		afterNodes, err := db.New(conn).ListBatchNodes(ctx, db.ListBatchNodesParams{RootID: root, OwnerSessionID: "sess-unknown"})
		require.NoError(t, err)
		require.Equal(t, beforeNodes, afterNodes)
	})

	t.Run("dead-with-probe-error", func(t *testing.T) {
		t.Parallel()
		// The production scope helper (recoverDeadCandidates) deliberately
		// drops this error (best-effort), which is why the helper-level
		// guarantee is asserted on the store primitive here.
		ctx := context.Background()
		_, conn, dataDir := batchScopeRecoveryFixture(t, "scope-err-host")
		lk, err := sessionlock.TryAcquireFileLock(sessionhosts.HostLockPath(dataDir, "scope-err-host"))
		require.NoError(t, err)
		require.NoError(t, lk.Release())
		root, _ := b1SeedBatchRootOnHost(t, conn, "sess-err", "call-err", "scope-err-host", "running")

		probe := func(string) (sessionhosts.HostLockStatus, error) {
			return session.HostStatusDead, errors.New("probe failure")
		}
		out, _, err := session.NewBatchStore(conn).RecoverHostsOnce(ctx, probe, []string{"scope-err-host"}, 1)
		// RecoverHostsOnce appends every probe error to errs and returns
		// errors.Join(errs...) (internal/session/batch_recovery_candidates.go):
		// a probe error is reported per host, never swallowed, so err is
		// non-nil here.
		require.Error(t, err, "a probe error is reported per host, never swallowed")
		require.Zero(t, out.Interrupted, "a (Dead, err) verdict is not recoverable")
		state, _ := batchScopeRootState(t, conn, root)
		require.Equal(t, "running", state, "a failed probe must write nothing")
	})
}

func TestBatchScopeRecovery_DeadHostMissingLock(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn, dataDir := batchFixtureConn(t)
	c := newBatchRuntimeCoordinator()
	bindBatchNodeFacts(t, c, conn, dataDir)
	_, err := os.Stat(sessionhosts.HostLockPath(dataDir, "scope-missing-lock"))
	require.ErrorIs(t, err, os.ErrNotExist)
	probeStatus, probeErr := sessionhosts.ProbeHostShared(dataDir, "scope-missing-lock")
	require.Equal(t, session.HostStatusDead, probeStatus)
	require.NoError(t, probeErr)
	root, _ := b1SeedBatchRootOnHost(t, conn, "sess-missing", "call-missing", "scope-missing-lock", "running")
	st, err := c.CLIScope(ctx, "sess-missing")
	require.NoError(t, err)
	require.False(t, st.WorkOpen)
	state, outcome := batchScopeRootState(t, conn, root)
	require.Equal(t, "interrupted", state)
	require.Equal(t, "host_lost", outcome)
	count, wake := batchScopeSelectedNotices(t, conn, root)
	require.Equal(t, 1, count)
	require.Equal(t, 1, wake)
}

// TestBatchScopeRecovery_PreambleHookRecoversBeforePull pins the turn
// preamble ordering (agent_turn.go): the scope hook runs BEFORE
// pullPendingNotices, so the recovery notice committed by the hook is
// pulled in the SAME turn.
//
// Limit of this test: it pins the ordering at COMPOSITION level (helper
// then pull), not through runTurn itself. The production entry (runTurn's
// ON hook, agent_turn.go feeding pullPendingNotices right after) needs a
// live provider stream + session lock + mailbox; the only existing harness
// that drives runTurn end-to-end is the SSE provider fixture in
// drain_notice_pull_test.go, which would re-test the entire turn rather
// than the recovery hook (grep for `runTurn(` in internal/agent/*_test.go
// finds no lighter seam). The ordering is also pinned at code level by the
// adjacent placement of the hook and the pull in agent_turn.go.
func TestBatchScopeRecovery_PreambleHookRecoversBeforePull(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	c, conn, _ := batchScopeRecoveryFixture(t, "scope-preamble-dead")
	root, _ := b1SeedBatchRootOnHost(t, conn, "sess-preamble", "call-preamble", "scope-preamble-dead", "running")

	a := &sessionAgent{coord: c, messages: message.NewService(db.New(conn))}

	recoverBatchScopeDeadCandidates(ctx, c, "sess-preamble")
	pulled := a.pullPendingNotices(ctx, "sess-preamble")
	require.Len(t, pulled, 1, "the recovery notice committed by the preamble hook must be pulled in the SAME turn")
	require.Contains(t, pulled[0].Parts[0].(message.TextContent).Text, "was interrupted")

	state, _ := batchScopeRootState(t, conn, root)
	require.Equal(t, "interrupted", state)
}

// TestBatchScopeRecovery_OffModeInert pins the OFF coordinator's inertness:
// an unbound (OFF) coordinator's hook is a no-op — the node state must stay
// "running" and no notice may be selected.
func TestBatchScopeRecovery_OffModeInert(t *testing.T) {
	ctx := context.Background()
	conn, dataDir := batchFixtureConn(t)
	lk, err := sessionlock.TryAcquireFileLock(sessionhosts.HostLockPath(dataDir, "scope-off-dead"))
	require.NoError(t, err)
	require.NoError(t, lk.Release())
	// NO facts binding: an unbound coordinator has no node source, so the
	// hook's unknown source must recover nothing.
	c := newBatchRuntimeCoordinator()
	root, _ := b1SeedBatchRootOnHost(t, conn, "sess-off", "call-off", "scope-off-dead", "running")

	recoverBatchScopeDeadCandidates(ctx, c, "sess-off")

	state, _ := batchScopeRootState(t, conn, root)
	require.Equal(t, "running", state, "the OFF coordinator's hook must be a no-op")
	count, _ := batchScopeSelectedNotices(t, conn, root)
	require.Zero(t, count)
}

// TestBatchNoticeClassification_RecoveredNodeIsInterruption pins
// drainctl.BuildBatchNoticeMessageParams's H4 W2 classification: state "interrupted"
// or outcome_code "host_lost" reads as an interruption; a plain failure
// stays a failure.
func TestBatchNoticeClassification_RecoveredNodeIsInterruption(t *testing.T) {
	t.Parallel()

	textOf := func(row session.BatchNoticeRow) string {
		params := drainctl.BuildBatchNoticeMessageParams(row)
		require.Len(t, params.Parts, 1)
		return params.Parts[0].(message.TextContent).Text
	}

	t.Run("state interrupted", func(t *testing.T) {
		t.Parallel()
		text := textOf(session.BatchNoticeRow{ToolCallID: "w2-i", Kind: "root", State: "interrupted", OutcomeCode: "host_lost", OutcomeSummary: "Host lost; execution was not resumed"})
		require.Contains(t, text, "was interrupted", "a recovered node must be presented as an interruption, not a completion")
	})

	t.Run("outcome host_lost", func(t *testing.T) {
		t.Parallel()
		text := textOf(session.BatchNoticeRow{ToolCallID: "w2-l", Kind: "root", State: "completed", OutcomeCode: "host_lost", OutcomeSummary: "Host lost; execution was not resumed"})
		require.Contains(t, text, "was interrupted", "the outcome-code half of the classification must also read as an interruption")
	})

	t.Run("plain failure stays a failure", func(t *testing.T) {
		t.Parallel()
		text := textOf(session.BatchNoticeRow{ToolCallID: "w2-f", Kind: "root", State: "failed", OutcomeSummary: "boom"})
		require.Contains(t, text, "failed")
		require.NotContains(t, text, "was interrupted", "no over-classification: a plain failure is not an interruption")
	})
}

// b1SeedBatchRootKindOnHost seeds an announced live root whose sole task leaf
// carries taskKind on an explicit host id.
func b1SeedBatchRootKindOnHost(t *testing.T, conn *sql.DB, owner, callID, host, state, taskKind string) (root, child string) {
	t.Helper()
	ctx := context.Background()
	ensureFixtureSession(t, conn, owner)
	store := session.NewBatchStore(conn)
	res, err := store.Reserve(ctx, session.BatchReservation{
		Owner: owner, Host: host, RunnerID: "fixture-runner", ToolCallID: callID,
		InputHash: "fixture-hash-" + callID, Sequence: 1,
		Root: session.BatchReservationNode{Values: db.ReserveBatchNodeParams{
			Kind: "batch", Mode: sql.NullString{String: "parallel", Valid: true}, State: state, ControlState: "none",
		}, Children: []session.BatchReservationNode{{Values: db.ReserveBatchNodeParams{
			Kind: "task", TaskKind: sql.NullString{String: taskKind, Valid: true}, State: state, ControlState: "none",
		}}}},
	})
	require.NoError(t, err)
	root, child = res.Snapshot.Root.RootID, res.Snapshot.Nodes[1].NodeID
	start, err := store.BatchAnnounceStarted(ctx, message.NewService(db.New(conn)), owner, root, batchFixtureMessage("fixture started"))
	require.NoError(t, err)
	require.NotEmpty(t, start.ID)
	return root, child
}

// deadHostRootFixture binds a full coordinator (sessions, messages, node
// facts over env.workingDir) and leaves deadHost's lock file released.
func deadHostRootFixture(t *testing.T, deadHost string) (*coordinator, fakeEnv, *sql.DB) {
	t.Helper()
	coord, _, conn, getEnv := newChildPolicyTestCoordinator(t)
	env := getEnv(context.Background())
	lk, err := sessionlock.TryAcquireFileLock(sessionhosts.HostLockPath(env.workingDir, deadHost))
	require.NoError(t, err)
	require.NoError(t, lk.Release())
	return coord, env, conn
}

// TestDeadHostRoot_DeadAgentRootSettlesAndWakesModel: a running agent root on
// a provably dead host must not keep the CLI scope open; it settles terminal
// (host_lost) and the model gets a turn naming the call, its age, the reason
// and that files left on disk are kept.
func TestDeadHostRoot_DeadAgentRootSettlesAndWakesModel(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	coord, env, conn := deadHostRootFixture(t, "dead-agent-host")
	sess, err := env.sessions.Create(ctx, "dead-agent")
	require.NoError(t, err)
	root, _ := b1SeedBatchRootKindOnHost(t, conn, sess.ID, "call-dead-agent", "dead-agent-host", "running", "agent")
	_, err = conn.ExecContext(ctx, `UPDATE batch_nodes SET created_at = ? WHERE node_id = ?`, time.Now().Add(-90*time.Second).Unix(), root)
	require.NoError(t, err)

	st, err := coord.CLIScope(ctx, sess.ID)
	require.NoError(t, err)
	require.False(t, st.WorkOpen, "a provably dead host's root must not keep the scope open")
	require.Equal(t, DrainOwed, st.Drain, "the model must get a turn naming the lost root")

	var state, outcome string
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT state, outcome_code FROM batch_nodes WHERE node_id = ?`, root).Scan(&state, &outcome))
	require.Equal(t, "interrupted", state)
	require.Equal(t, "host_lost", outcome)
	var wake int
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT wake FROM batch_nodes WHERE node_id = ?`, root).Scan(&wake))
	require.Equal(t, 1, wake, "the settled root's notice must wake the waiting model")

	pulled, err := coordinatorBatchCutoverFacts(coord).PullBatchNotices(ctx, env.messages, sess.ID)
	require.NoError(t, err)
	require.Len(t, pulled, 1)
	text := pulled[0].Message.Parts[0].(message.TextContent).Text
	require.Contains(t, text, "call-dead-agent")
	require.Regexp(t, `after 1m3\ds`, text, "the turn names the root's age")
	require.Contains(t, text, "host process ended", "the turn names the reason")
	require.Contains(t, text, "Files left on disk are kept.")
}

// TestDeadHostRoot_DeadShellRootSettlesAndWakesModel is the shell twin.
func TestDeadHostRoot_DeadShellRootSettlesAndWakesModel(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	coord, env, conn := deadHostRootFixture(t, "dead-shell-host")
	sess, err := env.sessions.Create(ctx, "dead-shell")
	require.NoError(t, err)
	root, _ := b1SeedBatchRootKindOnHost(t, conn, sess.ID, "call-dead-shell", "dead-shell-host", "running", "shell")

	st, err := coord.CLIScope(ctx, sess.ID)
	require.NoError(t, err)
	require.False(t, st.WorkOpen, "a provably dead host's shell root must not keep the scope open")
	require.Equal(t, DrainOwed, st.Drain, "the model must get a turn naming the lost shell root")

	var state, outcome string
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT state, outcome_code FROM batch_nodes WHERE node_id = ?`, root).Scan(&state, &outcome))
	require.Equal(t, "interrupted", state)
	require.Equal(t, "host_lost", outcome)
	var wake int
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT wake FROM batch_nodes WHERE node_id = ?`, root).Scan(&wake))
	require.Equal(t, 1, wake)

	pulled, err := coordinatorBatchCutoverFacts(coord).PullBatchNotices(ctx, env.messages, sess.ID)
	require.NoError(t, err)
	require.Len(t, pulled, 1)
	text := pulled[0].Message.Parts[0].(message.TextContent).Text
	require.Contains(t, text, "call-dead-shell")
	require.Contains(t, text, "host process ended")
	require.Contains(t, text, "Files left on disk are kept.")
}

// TestDeadHostRoot_LiveHostKeepsScopeOpen pins unchanged behavior for a live host.
func TestDeadHostRoot_LiveHostKeepsScopeOpen(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	coord, _, conn, getEnv := newChildPolicyTestCoordinator(t)
	env := getEnv(ctx)
	sess, err := env.sessions.Create(ctx, "live-host-sess")
	require.NoError(t, err)
	holder, err := sessionlock.TryAcquireFileLock(sessionhosts.HostLockPath(env.workingDir, "live-host-x"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = holder.Release() })
	root, _ := b1SeedBatchRootKindOnHost(t, conn, sess.ID, "call-live", "live-host-x", "running", "agent")

	st, err := coord.CLIScope(ctx, sess.ID)
	require.NoError(t, err)
	require.True(t, st.WorkOpen, "a live host's root keeps the scope open")
	require.Equal(t, DrainNone, st.Drain)
	state, outcome := batchScopeRootState(t, conn, root)
	require.Equal(t, "running", state, "a live host's root must never be settled")
	require.Empty(t, outcome)
}

// TestDeadHostRoot_UnknownHostKeepsScopeOpen pins unchanged behavior for an
// unprovable host: Unknown is NOT dead.
func TestDeadHostRoot_UnknownHostKeepsScopeOpen(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	coord, _, conn, getEnv := newChildPolicyTestCoordinator(t)
	env := getEnv(ctx)
	sess, err := env.sessions.Create(ctx, "unknown-host-sess")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(sessionhosts.HostLockPath(env.workingDir, "unknown-host-x"), 0o755))
	root, _ := b1SeedBatchRootKindOnHost(t, conn, sess.ID, "call-unknown", "unknown-host-x", "running", "agent")

	st, err := coord.CLIScope(ctx, sess.ID)
	require.NoError(t, err)
	require.True(t, st.WorkOpen, "an unprovable host keeps the scope open")
	state, outcome := batchScopeRootState(t, conn, root)
	require.Equal(t, "running", state, "an unknown host's root must never be settled")
	require.Empty(t, outcome)
}

// TestDeadHostRoot_DeadHostIsNotOpenWorkWithoutSettle pins the decision layer:
// a root on a provably dead host is settleable, never open work, even before
// any settlement write runs.
func TestDeadHostRoot_DeadHostIsNotOpenWorkWithoutSettle(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	coord, env, conn := deadHostRootFixture(t, "dead-nowork-host")
	sess, err := env.sessions.Create(ctx, "dead-nowork")
	require.NoError(t, err)
	root, _ := b1SeedBatchRootKindOnHost(t, conn, sess.ID, "call-dead-nowork", "dead-nowork-host", "running", "agent")

	entries, err := coordinatorBatchCutoverFacts(coord).LiveScopeForOwners(ctx, []string{sess.ID})
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.False(t, entries[0].Live, "a root on a provably dead host is settleable, never open work")
	state, _ := batchScopeRootState(t, conn, root)
	require.Equal(t, "running", state, "the decision read must not write")
}

// deadHostStopRunner satisfies modelcontrol.ReadStopRunner; a dead-host stop
// never reaches it.
type deadHostStopRunner struct{}

func (deadHostStopRunner) Snapshot(context.Context, jobbatch.ID) (jobbatch.BatchView, error) {
	return jobbatch.BatchView{}, nil
}

func (deadHostStopRunner) Output(context.Context, jobbatch.ID, uint64) (jobbatch.OutputChunk, error) {
	return jobbatch.OutputChunk{}, nil
}

func (deadHostStopRunner) Stop(context.Context, jobbatch.ID) error { return nil }

// TestDeadHostRoot_ModelBatchStopSettlesThroughSharedSettle: the in-session
// batch_stop tool settles a root of a provably dead foreign host through the
// same shared dead-host settlement the scope path uses.
func TestDeadHostRoot_ModelBatchStopSettlesThroughSharedSettle(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, env, conn := deadHostRootFixture(t, "dead-model-stop-host")
	sess, err := env.sessions.Create(ctx, "dead-model-stop")
	require.NoError(t, err)
	root, _ := b1SeedBatchRootKindOnHost(t, conn, sess.ID, "call-dead-stop", "dead-model-stop-host", "running", "agent")
	store := session.NewBatchStore(conn)
	probe := func(host string) (sessionhosts.HostLockStatus, error) {
		return sessionhosts.ProbeHostShared(env.workingDir, host)
	}
	access := modelcontrol.NewAccess(store, nil, env.sessions, deadHostStopRunner{}, nil, "other-host", "runner")
	access.HostStatus = probe
	access.SettleDeadHostRoot = func(ctx context.Context, owner, root string) (bool, error) {
		out, err := store.BatchSettleDeadHostRoot(ctx, owner, root, probe, true)
		return out.Interrupted > 0 || out.DeletedRoots > 0, err
	}
	res, err := access.Stop(ctx, sess.ID, root, root)
	require.NoError(t, err)
	got, ok := res.(map[string]any)
	require.True(t, ok)
	require.Equal(t, true, got["accepted"])
	require.Equal(t, "interrupted", got["state"])
	var state, outcome string
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT state, outcome_code FROM batch_nodes WHERE node_id = ?`, root).Scan(&state, &outcome))
	require.Equal(t, "interrupted", state)
	require.Equal(t, "host_lost", outcome)
	var wake int
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT wake FROM batch_nodes WHERE node_id = ?`, root).Scan(&wake))
	require.Equal(t, 1, wake)
}
