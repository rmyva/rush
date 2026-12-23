package appbatch

// PORT-F gate tests: the GateBeforeDispatch integration of DriveLocalRoot.
// They pin the timeout of closed questions, the byte-identical refusal paths
// (clock rollback, not claimed), and the isolation between the imported root
// and non-imported roots submitted to the same Runner.

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/batchdispatch"
	"github.com/PHPCraftdream/rush/internal/session/batch/portable"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/stretchr/testify/require"
)

// ---- helpers -----------------------------------------------------------------

// driveSubmitPayload builds the generic-task payload of one non-imported root.
func driveSubmitPayload(root string) json.RawMessage {
	payload, err := json.Marshal(map[string]any{
		"tool": "view", "tool_call_id": "call-" + root, "session_id": "owner",
		"input": map[string]any{"path": "y"}, "registry_id": "reg-1",
	})
	if err != nil {
		panic(err)
	}
	return payload
}

// driveSubmitNonImported submits one fresh non-imported root to the fixture
// Runner, like PORT-E's busy-runner case.
func driveSubmitNonImported(t *testing.T, c *driveCase, root string) *jobbatch.Batch {
	t.Helper()
	batch, err := c.host.install.Runner.Submit(t.Context(), jobbatch.SubmitRequest{
		Root: jobbatch.ID(root),
		Spec: jobbatch.OneItem(jobbatch.TaskSpec{Kind: batchdispatch.KindGeneric, Payload: driveSubmitPayload(root)}),
	})
	require.NoError(t, err)
	require.NotNil(t, batch)
	return batch
}

// driveWaitBatch waits one batch to settle with a bounded context.
func driveWaitBatch(t *testing.T, batch *jobbatch.Batch) jobbatch.Summary {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	summary, err := batch.Wait(ctx)
	require.NoError(t, err)
	return summary
}

// driveWaitRunnerQuiet waits until the Runner checkpoint row records the
// blocked live root's dispatch (the fixture blocks inside Start, so the
// started projection stays pending and the lifecycle is quiet at "submit").
func driveWaitRunnerQuiet(t *testing.T, c *driveCase) {
	t.Helper()
	require.Eventually(t, func() bool {
		var kind string
		err := c.host.conn.QueryRowContext(t.Context(),
			"SELECT event_type FROM batch_runner_checkpoints WHERE host_id = ?", c.host.hostStore.HostID()).Scan(&kind)
		return err == nil && kind == "submit"
	}, 10*time.Second, 5*time.Millisecond, "the live leaf's dispatch must be committed")
}

// driveStartFor returns the recorded fixture start of one node id.
func driveStartFor(t *testing.T, c *driveCase, node string) (driveFixtureStart, bool) {
	t.Helper()
	for _, s := range c.exec.startsCopy() {
		if s.Node == jobbatch.ID(node) {
			return s, true
		}
	}
	return driveFixtureStart{}, false
}

// driveParkProbe probes that dispatch stays disabled for the imported root.
func driveParkProbe(t *testing.T, c *driveCase) {
	t.Helper()
	err := c.host.install.Runner.DeliverParkEvent(t.Context(), jobbatch.Event{
		Type: jobbatch.EventAnswerAccepted, Node: jobbatch.ID(c.leaf),
		Token: uint64(c.token), Seq: uint64(c.seq),
	})
	require.ErrorIs(t, err, jobbatch.ErrAdoptDispatchDisabled)
}

// ---- tests --------------------------------------------------------------------

// Fails if driveLocalRoot returns early on GateAllExpired, or if
// closeDueQuestion stops treating resume_unavailable as closed.
func TestLocalDriveAnswerPastResumeByEndsStepTimedOut(t *testing.T) {
	t.Parallel()
	c := newDriveCase(t)
	c.accept(t, 100, "8080")
	res, err := DriveLocalRoot(t.Context(), c.host.cli, "owner", "r1", func() int64 { return 100 + resume.ResumeWindowSeconds })
	require.NoError(t, err)
	require.Equal(t, portable.GateAllExpired, res.Verdict)
	require.True(t, res.Completed)
	require.Equal(t, jobbatch.StateFailed, res.RootState)
	require.Equal(t, 1, res.Returns)
	require.Equal(t, "timed_out", driveNodeState(t, c.host.conn, c.root, c.leaf))
	require.Zero(t, c.exec.startCount())
	phase, reason := driveQuestionPhase(t, c.host.conn, c.root)
	require.Equal(t, "answered", phase)
	require.Equal(t, "resume_unavailable", reason)
	require.Equal(t, 1, driveEventCount(t, c.host.conn, c.root, "resume_unavailable"))
	answer := driveAnswer(t, c.host.conn, c.root, c.leaf, c.token, c.seq)
	require.Equal(t, "8080", answer.AnswerText)
	require.False(t, answer.ConsumedMessageID.Valid)
}

// A process dies after the gate expired the row and before the engine saw it.
// Fails if reconstructLocalResumeScope refuses an expired question row.
func TestLocalDriveCrashBeforeExpiryLeavesRootResumable(t *testing.T) {
	t.Parallel()
	c := newDriveCase(t)
	clock := func() int64 { return 20 + resume.RouteTTLSeconds }
	restore := setLocalAttachTestHook(c.dir, "r1", func(stage string) error {
		if stage == "drive_before_expiry" {
			return errLocalDriveCrash
		}
		return nil
	})
	_, err := DriveLocalRoot(t.Context(), c.host.cli, "owner", "r1", clock)
	require.ErrorIs(t, err, errLocalDriveCrash)
	restore()
	phase, _ := driveQuestionPhase(t, c.host.conn, c.root)
	require.Equal(t, "expired", phase)
	require.Equal(t, "running", driveNodeState(t, c.host.conn, c.root, c.leaf))

	require.NoError(t, BatchHostStore(c.host.cli).SimulateCrashForTest())
	host2, exec2 := newDriveTestHost(t, c.dir, "owner")
	_, err = AttachLocalRoot(t.Context(), host2.cli, "owner", "r1")
	require.NoError(t, err)
	res, err := DriveLocalRoot(t.Context(), host2.cli, "owner", "r1", clock)
	require.NoError(t, err)
	require.True(t, res.Completed)
	require.Equal(t, jobbatch.StateFailed, res.RootState)
	require.Equal(t, "timed_out", driveNodeState(t, host2.conn, c.root, c.leaf))
	require.Zero(t, exec2.startCount())
}

func TestLocalDriveRefusalLeavesStoreByteIdentical(t *testing.T) {
	t.Parallel()

	// newBlockedCase builds one answered case plus one live blocked unrelated
	// root r2 on the same Runner, quiet before any baseline dump.
	newBlockedCase := func(t *testing.T) *driveCase {
		t.Helper()
		c := newDriveCase(t)
		c.accept(t, 200, "8080")
		ch := make(chan struct{})
		var once sync.Once
		release := func() { once.Do(func() { close(ch) }) }
		c.exec.mu.Lock()
		c.exec.block = map[jobbatch.ID]chan struct{}{"r2.1": ch}
		c.exec.mu.Unlock()
		batch := driveSubmitNonImported(t, c, "r2")
		t.Cleanup(func() {
			release()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_, _ = batch.Wait(ctx)
		})
		driveWaitRunnerQuiet(t, c)
		// The dispatch commits before the executor's Start runs.
		require.Eventually(t, func() bool { return c.exec.startCount() == 1 }, 10*time.Second, 5*time.Millisecond)
		starts := c.exec.startsCopy()
		require.Equal(t, jobbatch.ID("r2.1"), starts[0].Node)
		return c
	}

	t.Run("clock_rollback", func(t *testing.T) {
		t.Parallel()
		c := newBlockedCase(t)
		before := localDumpStore(t, c.host.conn, "r2")
		res, err := DriveLocalRoot(t.Context(), c.host.cli, "owner", "r1", func() int64 { return 100 })
		require.ErrorIs(t, err, portable.ErrGateClockRollback)
		require.False(t, res.Enabled)
		require.Equal(t, before, localDumpStore(t, c.host.conn, "r2"), "the rolled-back clock refusal wrote nothing")
		require.Equal(t, 1, c.exec.startCount())
		driveParkProbe(t, c)
		phase, _ := driveQuestionPhase(t, c.host.conn, c.root)
		require.Equal(t, "answered", phase)
	})
	t.Run("not_claimed", func(t *testing.T) {
		t.Parallel()
		c := newBlockedCase(t)
		_, err := c.host.conn.ExecContext(t.Context(),
			"UPDATE batch_adoptions SET claim_host_id = 'stranger' WHERE root_id = 'r1'")
		require.NoError(t, err)
		before := localDumpStore(t, c.host.conn, "r2")
		res, err := DriveLocalRoot(t.Context(), c.host.cli, "owner", "r1", func() int64 { return 300 })
		require.ErrorIs(t, err, portable.ErrGateNotClaimed)
		require.False(t, res.Enabled)
		require.Equal(t, before, localDumpStore(t, c.host.conn, "r2"), "the not-claimed refusal wrote nothing")
		require.Equal(t, 1, c.exec.startCount())
		driveParkProbe(t, c)
		phase, _ := driveQuestionPhase(t, c.host.conn, c.root)
		require.Equal(t, "answered", phase)
	})
}

func TestLocalDriveImportedRootDoesNotAffectNonImportedRoot(t *testing.T) {
	t.Parallel()
	c := newDriveCase(t)
	c.exec.mu.Lock()
	require.Nil(t, c.exec.block)
	c.exec.mu.Unlock()

	batch2 := driveSubmitNonImported(t, c, "r2")
	summary := driveWaitBatch(t, batch2)
	require.Equal(t, jobbatch.StateCompleted, summary.State)
	starts := c.exec.startsCopy()
	require.Len(t, starts, 1)
	require.Equal(t, jobbatch.ID("r2.1"), starts[0].Node)
	require.False(t, starts[0].Resumed)
	require.False(t, starts[0].Consumed)
	require.Equal(t, "completed", driveNodeState(t, c.host.conn, "r2", "r2"))

	driveParkProbe(t, c)
	_, addErr := c.host.install.Runner.Add(t.Context(), jobbatch.AddRequest{
		Parent: jobbatch.ID(c.root), Ref: "add-probe",
		Items: []jobbatch.Spec{{Task: &jobbatch.TaskSpec{Kind: batchdispatch.KindGeneric, Payload: driveSubmitPayload(c.root)}}},
	})
	require.ErrorIs(t, addErr, jobbatch.ErrAdoptDispatchDisabled)
	phase, _ := driveQuestionPhase(t, c.host.conn, c.root)
	require.Equal(t, "waiting_for_answer", phase)
	require.Equal(t, "running", driveNodeState(t, c.host.conn, c.root, c.root))

	require.ErrorIs(t, c.host.install.Runner.EnableAdoptedDispatch(t.Context(), "r2"), jobbatch.ErrNotAdoptedRoot)
	_, err := DriveLocalRoot(t.Context(), c.host.cli, "owner", "r2", func() int64 { return 100 })
	require.ErrorIs(t, err, ErrLocalDriveNotAttached)
	require.Equal(t, 1, c.exec.startCount())
	require.Equal(t, "completed", driveNodeState(t, c.host.conn, "r2", "r2"))
	// A different owner never drives an attached root either.
	_, err = DriveLocalRoot(t.Context(), c.host.cli, "stranger", "r1", func() int64 { return 100 })
	require.ErrorIs(t, err, ErrLocalDriveNotAttached)
	require.Equal(t, 1, c.exec.startCount())

	c.accept(t, 100, "8080")
	res, err := DriveLocalRoot(t.Context(), c.host.cli, "owner", "r1", func() int64 { return 120 })
	require.NoError(t, err)
	require.Equal(t, portable.GateOpen, res.Verdict)
	require.True(t, res.Enabled)
	require.True(t, res.Completed)
	require.Equal(t, jobbatch.StateCompleted, res.RootState)
	require.Equal(t, 1, res.Returns)
	require.Equal(t, "completed", driveNodeState(t, c.host.conn, c.root, c.leaf))
	require.Equal(t, "completed", driveNodeState(t, c.host.conn, c.root, c.root))
	childMsgs := driveToolMessages(t, c.host.conn, "child")
	require.Len(t, childMsgs, 1)
	tr, ok := driveFindToolResult(childMsgs[0], "call-1")
	require.True(t, ok)
	require.Equal(t, "8080", tr.Content)
	starts = c.exec.startsCopy()
	require.Len(t, starts, 2)
	byNode := map[jobbatch.ID]driveFixtureStart{}
	for _, s := range starts {
		byNode[s.Node] = s
	}
	r2Start, ok := byNode["r2.1"]
	require.True(t, ok)
	require.False(t, r2Start.Resumed)
	require.False(t, r2Start.Consumed)
	r1Start, ok := byNode[jobbatch.ID(c.leaf)]
	require.True(t, ok)
	require.True(t, r1Start.Resumed)
	require.True(t, r1Start.Consumed)
	require.Equal(t, "completed", driveNodeState(t, c.host.conn, "r2", "r2"))
	driveLeaseReleased(t, c.host, "r1")

	batch3 := driveSubmitNonImported(t, c, "r3")
	summary3 := driveWaitBatch(t, batch3)
	require.NoError(t, err)
	require.Equal(t, jobbatch.StateCompleted, summary3.State)
	require.Equal(t, 3, c.exec.startCount())
	_, ok = driveStartFor(t, c, "r3.1")
	require.True(t, ok)
	require.Equal(t, "completed", driveNodeState(t, c.host.conn, "r3", "r3"))
	require.Equal(t, "completed", driveNodeState(t, c.host.conn, c.root, c.root))
}
