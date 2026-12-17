package sessionbatch

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

func batchProbeTestReserve(t *testing.T, s *BatchStore, ctx context.Context, host, runner, hash string, task db.ReserveBatchNodeParams) string {
	t.Helper()
	p := batchStoreTestReservation()
	p.Host, p.RunnerID, p.InputHash = host, runner, hash
	p.Root.Children = []BatchReservationNode{{Values: task}}
	r, err := s.ReserveIdentity(ctx, p)
	require.NoError(t, err)
	return r.Snapshot.Root.RootID
}

func batchProbeTestTask(payload string) db.ReserveBatchNodeParams {
	return db.ReserveBatchNodeParams{Kind: "task", TaskKind: batchStoreTestString("shell"), TaskPayload: batchStoreTestString(payload), State: "pending", ControlState: "none"}
}

func TestBatchProbeLiveAttachesMatchingLiveRoot(t *testing.T) {
	t.Parallel()
	s, _, ctx := batchStoreTestDB(t)
	root := batchProbeTestReserve(t, s, ctx, "host", "runner-1", "hash-1", batchProbeTestTask("1"))
	got, attached, err := s.BatchProbeLive(ctx, BatchLiveProbe{Owner: "owner", Host: "host", RunnerID: "runner-1", ToolCallID: "call", InputHash: "hash-1"})
	require.NoError(t, err)
	require.True(t, attached)
	require.Equal(t, root, got)
}

func TestBatchProbeLiveRefusesMismatchesAsErrors(t *testing.T) {
	t.Parallel()
	s, _, ctx := batchStoreTestDB(t)
	batchProbeTestReserve(t, s, ctx, "host", "runner-1", "hash-1", batchProbeTestTask("1"))
	for name, probe := range map[string]BatchLiveProbe{
		"hash mismatch":   {Owner: "owner", Host: "host", RunnerID: "runner-1", ToolCallID: "call", InputHash: "other"},
		"foreign host":    {Owner: "owner", Host: "elsewhere", RunnerID: "runner-1", ToolCallID: "call", InputHash: "hash-1"},
		"runner mismatch": {Owner: "owner", Host: "host", RunnerID: "runner-2", ToolCallID: "call", InputHash: "hash-1"},
	} {
		_, attached, err := s.BatchProbeLive(ctx, probe)
		require.Error(t, err, name)
		require.False(t, attached, name)
	}
	_, _, err := s.BatchProbeLive(ctx, BatchLiveProbe{Owner: "owner", Host: "host", RunnerID: "runner-1", ToolCallID: "call", InputHash: "other"})
	require.ErrorIs(t, err, ErrBatchInputMismatch)
	_, _, err = s.BatchProbeLive(ctx, BatchLiveProbe{Owner: "owner", Host: "elsewhere", RunnerID: "runner-1", ToolCallID: "call", InputHash: "hash-1"})
	require.ErrorIs(t, err, ErrBatchForeignLiveHost)
	_, _, err = s.BatchProbeLive(ctx, BatchLiveProbe{Owner: "owner", Host: "host", RunnerID: "runner-2", ToolCallID: "call", InputHash: "hash-1"})
	require.ErrorIs(t, err, ErrBatchRunnerMismatch)
}

func TestBatchProbeLiveNoLiveRootIsNotAttached(t *testing.T) {
	t.Parallel()
	s, _, ctx := batchStoreTestDB(t)
	root, attached, err := s.BatchProbeLive(ctx, BatchLiveProbe{Owner: "owner", Host: "host", RunnerID: "runner-1", ToolCallID: "call", InputHash: "hash-1"})
	require.NoError(t, err)
	require.False(t, attached)
	require.Empty(t, root)
}

// The ingress probe hash is the canonical hash of the one-item TASK spec,
// not the commit hook's stored batch-spec hash. R11F round-2 (P1-7 item 7):
// the batch ROOT row's task_kind is NULL by schema CHECK — the task kind and
// payload live only on the root's single TASK CHILD row — so the probe must
// recompute the hash from the CHILD, never from the root.
func TestBatchProbeLiveRecomputesTaskSpecHash(t *testing.T) {
	t.Parallel()
	s, _, ctx := batchStoreTestDB(t)
	root := batchProbeTestReserve(t, s, ctx, "host", "runner-1", "commit-hook-hash", batchProbeTestTask("123"))
	// The reserved root itself must be the schema-forced shape this test
	// pins: kind batch, task_kind NULL.
	snap, err := s.Read(ctx, "owner", root)
	require.NoError(t, err)
	require.Equal(t, "batch", snap.Root.Kind)
	require.False(t, snap.Root.TaskKind.Valid, "a batch root row must have task_kind NULL (schema CHECK); the recompute may never read the root")

	spec := jobbatch.Spec{Task: &jobbatch.TaskSpec{Kind: "shell", Payload: json.RawMessage("123")}}
	got, attached, err := s.BatchProbeLive(ctx, BatchLiveProbe{Owner: "owner", Host: "host", RunnerID: "runner-1", ToolCallID: "call", InputHash: batchCommitSpecHash(spec)})
	require.NoError(t, err)
	require.True(t, attached, "the task-spec hash recomputed from the TASK CHILD row attaches")
	require.Equal(t, root, got)
	// The same probe against a task with a different payload is a mismatch
	// even though the stored InputHash column is unrelated.
	other := jobbatch.Spec{Task: &jobbatch.TaskSpec{Kind: "shell", Payload: json.RawMessage("456")}}
	_, _, err = s.BatchProbeLive(ctx, BatchLiveProbe{Owner: "owner", Host: "host", RunnerID: "runner-1", ToolCallID: "call", InputHash: batchCommitSpecHash(other)})
	require.ErrorIs(t, err, ErrBatchInputMismatch)
}

// ModeChangesReservationHash pins the dormant resumable declaration's hash
// contract: true changes the reservation input hash (and the marshaled spec
// bytes, which is also what batchInvocationHash canonicalizes in
// internal/agent), while false and absence stay byte-identical.
func TestModeChangesReservationHash(t *testing.T) {
	base := jobbatch.Spec{Batch: &jobbatch.BatchSpec{
		Mode:   jobbatch.ModeParallel,
		Notify: jobbatch.NotifyAll,
		Items:  []jobbatch.Spec{{Task: &jobbatch.TaskSpec{Kind: "shell"}}},
	}}
	withTrue := jobbatch.Spec{Batch: &jobbatch.BatchSpec{
		Mode: jobbatch.ModeParallel, Notify: jobbatch.NotifyAll, Resumable: true,
		Items: []jobbatch.Spec{{Task: &jobbatch.TaskSpec{Kind: "shell"}}},
	}}
	withFalse := jobbatch.Spec{Batch: &jobbatch.BatchSpec{
		Mode: jobbatch.ModeParallel, Notify: jobbatch.NotifyAll, Resumable: false,
		Items: []jobbatch.Spec{{Task: &jobbatch.TaskSpec{Kind: "shell"}}},
	}}
	require.NotEqual(t, batchCommitSpecHash(base), batchCommitSpecHash(withTrue),
		"an explicit true declaration must enter the reservation hash")
	require.Equal(t, batchCommitSpecHash(base), batchCommitSpecHash(withFalse),
		"false normalizes to omission: the reservation hash must not change")
	baseBytes, err := json.Marshal(base.Batch)
	require.NoError(t, err)
	require.NotContains(t, string(baseBytes), "resumable")
	trueBytes, err := json.Marshal(withTrue.Batch)
	require.NoError(t, err)
	require.Contains(t, string(trueBytes), `"resumable":true`)
	falseBytes, err := json.Marshal(withFalse.Batch)
	require.NoError(t, err)
	require.Equal(t, string(baseBytes), string(falseBytes))
}
