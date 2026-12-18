package app

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchmeta"
	"github.com/PHPCraftdream/rush/internal/app/appbatch"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch/logic"
	sessionlock "github.com/PHPCraftdream/rush/internal/session/proc/sessionlock"
	runq "github.com/PHPCraftdream/rush/internal/session/run/sessionrun"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

func TestBatchCLISessionValidatesExistingIDs(t *testing.T) {
	ctx := context.Background()
	a := newFullNewApp(t)

	foreignRoot := wsGitRepo(t)
	foreignSvc := coresession.NewServiceWithWorkspace(db.New(a.DB()), a.DB(), nil, nil, foreignRoot, foreignRoot, false)
	foreign, err := foreignSvc.Create(ctx, "foreign")
	require.NoError(t, err)
	_, err = a.BatchCLISession(ctx, foreign.ID)
	require.ErrorIs(t, err, runq.ErrForeignWorkspace)

	parent, err := a.Sessions.Create(ctx, "parent")
	require.NoError(t, err)
	child, err := a.Sessions.CreateTaskSession(ctx, "tool-call", parent.ID, "child")
	require.NoError(t, err)
	_, err = a.BatchCLISession(ctx, child.ID)
	require.ErrorContains(t, err, "cannot continue a child session")

	_, err = a.BatchCLISession(ctx, "unknown-batch-session-id")
	require.Error(t, err)
	_, err = a.Sessions.Get(ctx, "unknown-batch-session-id")
	require.Error(t, err, "batch lookup must not create an unknown ID")
}

func TestBatchCLISessionFreshAndBusy(t *testing.T) {
	ctx := context.Background()
	a := newFullNewApp(t)
	fresh, err := a.BatchCLISession(ctx, "")
	require.NoError(t, err)
	require.Equal(t, "rush batch", fresh.Title)

	busy, err := a.Sessions.Create(ctx, "busy")
	require.NoError(t, err)
	_, epoch, cancel, ok := a.AgentCoordinator.ReserveExclusive(ctx, busy.ID)
	require.True(t, ok)
	defer a.AgentCoordinator.ReleaseExclusive(busy.ID, epoch, cancel)
	_, err = a.BatchCLISession(ctx, busy.ID)
	require.ErrorIs(t, err, agent.ErrSessionBusy)
}

func TestBatchCLISessionRespectsOSSessionLock(t *testing.T) {
	ctx := context.Background()
	a := newFullNewApp(t)
	sess, err := a.Sessions.Create(ctx, "locked")
	require.NoError(t, err)

	lock, err := sessionlock.TryAcquireSessionLock(a.dataDir, sess.ID)
	require.NoError(t, err)
	_, err = a.BatchCLISession(ctx, sess.ID)
	require.ErrorIs(t, err, agent.ErrSessionBusy)
	require.ErrorContains(t, err, fmt.Sprintf("PID %d", lock.HolderPID))
	require.NoError(t, lock.Release())

	_, err = a.BatchCLISession(ctx, sess.ID)
	require.NoError(t, err)
	reacquired, err := sessionlock.TryAcquireSessionLock(a.dataDir, sess.ID)
	require.NoError(t, err)
	require.NoError(t, reacquired.Release())
}

func TestAppBatchResultFailureAndSkippedLeaf(t *testing.T) {
	a := newFullNewApp(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	sess, err := a.BatchCLISession(ctx, "")
	require.NoError(t, err)
	a.Permissions.AutoApproveSession(sess.ID)
	badProgram := "rush-command-that-does-not-exist-92831"
	failed := jobbatch.Spec{Task: &jobbatch.TaskSpec{Payload: mustJSON(t, map[string]any{
		"tool": "run_command", "input": map[string]any{"program": badProgram},
	})}}
	second := jobbatch.Spec{Task: &jobbatch.TaskSpec{Payload: mustJSON(t, map[string]any{
		"tool": "run_command", "input": map[string]any{"program": "sh", "args": []string{"-c", "printf should-not-run"}},
	})}}
	if runtime.GOOS == "windows" {
		second = jobbatch.Spec{Task: &jobbatch.TaskSpec{Payload: mustJSON(t, map[string]any{
			"tool": "run_command", "input": map[string]any{"program": "cmd", "args": []string{"/c", "echo", "should-not-run"}},
		})}}
	}
	root, err := a.BatchSubmit(ctx, sess.ID, jobbatch.Spec{Batch: &jobbatch.BatchSpec{Mode: jobbatch.ModeSequential, OnFail: jobbatch.OnFailStop, Items: []jobbatch.Spec{failed, second}}})
	require.NoError(t, err)
	_, err = a.BatchWait(ctx, sess.ID, root)
	require.NoError(t, err)
	nodes, outputs, statuses, err := a.BatchResult(ctx, sess.ID, root)
	require.NoError(t, err)
	leaves := make(map[string]db.BatchNode, 2)
	for _, node := range nodes {
		if node.Kind == "task" {
			leaves[node.NodeID] = node
		}
	}
	require.Len(t, leaves, 2)
	first, secondNode := leaves[root+".1"], leaves[root+".2"]
	require.Equal(t, string(jobbatch.StateFailed), first.State)
	require.Equal(t, string(jobbatch.StateSkipped), secondNode.State)
	require.Equal(t, appbatch.BatchOutputAvailable, statuses[first.NodeID], "a failed leaf that ran still reports its output as available")
	require.Equal(t, appbatch.BatchOutputNotStarted, statuses[secondNode.NodeID], "a sequential stop skip is not_started, not available or expired")
	_, hasSkippedOutput := outputs[secondNode.NodeID]
	require.False(t, hasSkippedOutput, "a not_started leaf has no output-map entry")
	require.Len(t, statuses, len(leaves), "every task node has exactly one status entry")
	require.NoError(t, a.BatchRelease(ctx, sess.ID, root))
}

func TestAppBatchSubmitRunCommandParallelAndSequential(t *testing.T) {
	a := newFullNewApp(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	sess, err := a.BatchCLISession(ctx, "")
	require.NoError(t, err)
	a.Permissions.AutoApproveSession(sess.ID)
	var outputNumber atomic.Int64
	runCommand := func(label string) jobbatch.Spec {
		labelOutput := fmt.Sprintf("%s-%d", label, outputNumber.Add(1))
		command, program := []string{"/c", "echo", labelOutput}, "cmd"
		if runtime.GOOS != "windows" {
			program = "sh"
			command = []string{"-c", fmt.Sprintf("printf '%%s\\n' %q", labelOutput)}
		}
		return jobbatch.Spec{Task: &jobbatch.TaskSpec{Payload: mustJSON(t, map[string]any{
			"tool":  "run_command",
			"input": map[string]any{"program": program, "args": command},
		})}}
	}
	for _, mode := range []jobbatch.Mode{jobbatch.ModeParallel, jobbatch.ModeSequential} {
		t.Run(string(mode), func(t *testing.T) {
			before := outputNumber.Load()
			firstLabel, secondLabel := "alpha", "beta"
			first, second := runCommand(firstLabel), runCommand(secondLabel)
			expectedFirst, expectedSecond := fmt.Sprintf("%s-%d", firstLabel, before+1), fmt.Sprintf("%s-%d", secondLabel, before+2)
			items := []jobbatch.Spec{first, second}
			spec := jobbatch.Spec{Batch: &jobbatch.BatchSpec{Mode: mode, Items: items}}
			if mode == jobbatch.ModeSequential {
				spec.Batch.OnFail = jobbatch.OnFailStop
			}
			root, err := a.BatchSubmit(ctx, sess.ID, spec)
			require.NoError(t, err)
			snapshot, err := a.BatchWait(ctx, sess.ID, root)
			require.NoError(t, err)
			require.Equal(t, string(jobbatch.StateCompleted), snapshot.State)
			nodes, outputs, statuses, err := a.BatchResult(ctx, sess.ID, root)
			require.NoError(t, err)
			outcomes := batchCLINodeOutcomes(t, a, root)
			require.Len(t, outcomes, 3)
			require.Equal(t, string(jobbatch.StateCompleted), outcomes[1].state)
			require.Equal(t, string(jobbatch.StateCompleted), outcomes[2].state)
			leaves := make(map[string]db.BatchNode, 2)
			for _, node := range nodes {
				if node.Kind == "task" {
					leaves[node.NodeID] = node
				}
			}
			require.Len(t, leaves, 2)
			require.Contains(t, outputs, outcomes[1].id)
			require.Contains(t, outputs, outcomes[2].id)
			require.Equal(t, string(jobbatch.StateCompleted), leaves[outcomes[1].id].State)
			require.Equal(t, string(jobbatch.StateCompleted), leaves[outcomes[2].id].State)
			require.Contains(t, outputs[outcomes[1].id], expectedFirst)
			require.Contains(t, outputs[outcomes[2].id], expectedSecond)
			require.Len(t, statuses, len(leaves), "every task node has exactly one status entry before release")
			for id := range statuses {
				require.Equal(t, appbatch.BatchOutputAvailable, statuses[id], "node %s: a completed leaf's read is available while cached", id)
			}
			require.NoError(t, a.BatchRelease(ctx, sess.ID, root))
			// After release the outcomes still report; the Runner is gone but the
			// App cache deliberately keeps the bytes, so an ordinary release keeps
			// every completed leaf's status available with unchanged output. Only
			// an absent/evicted cache entry reports expired (see the retained-
			// sink test below).
			released, releasedOutputs, releasedStatuses, err := a.BatchResult(ctx, sess.ID, root)
			require.NoError(t, err)
			require.Len(t, released, len(nodes))
			require.Len(t, releasedStatuses, len(leaves), "every task node still has exactly one status entry after release")
			for id := range releasedStatuses {
				require.Equal(t, appbatch.BatchOutputAvailable, releasedStatuses[id], "node %s: ordinary release keeps a completed leaf's status available via the App cache", id)
				require.Equal(t, outputs[id], releasedOutputs[id], "node %s: released output bytes are unchanged", id)
			}
		})
	}
}

// TestAppBatchAddNestedParentAcceptsDistinctRootAndNode characterizes the
// two-ID App.BatchAdd contract (distinct root and append-node inputs).
func TestAppBatchAddNestedParentAcceptsDistinctRootAndNode(t *testing.T) {
	a := newFullNewApp(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	sess, err := a.BatchCLISession(ctx, "")
	require.NoError(t, err)
	a.Permissions.AutoApproveSession(sess.ID)
	echo := func(label string) jobbatch.Spec {
		command, program := []string{"/c", "echo", label}, "cmd"
		if runtime.GOOS != "windows" {
			program = "sh"
			command = []string{"-c", "echo " + label}
		}
		return jobbatch.Spec{Task: &jobbatch.TaskSpec{Payload: mustJSON(t, map[string]any{
			"tool": "run_command", "input": map[string]any{"program": program, "args": command},
		})}}
	}
	// The sentinel holds the nested parent live when the add arrives (a
	// finished parent would be refused as terminal); a bounded ping keeps the
	// leaf held on Windows.
	release := filepath.ToSlash(filepath.Join(t.TempDir(), "nested-add-release"))
	gateProgram, gateArgs := "sh", []string{"-c", `while [ ! -f "` + release + `" ]; do sleep 0.1; done`}
	if runtime.GOOS == "windows" {
		gateProgram, gateArgs = "cmd", []string{"/c", "ping -n 3 127.0.0.1 >nul"}
	}
	gate := jobbatch.Spec{Task: &jobbatch.TaskSpec{Payload: mustJSON(t, map[string]any{
		"tool": "run_command", "input": map[string]any{"program": gateProgram, "args": gateArgs},
	})}}
	nested := jobbatch.Spec{Batch: &jobbatch.BatchSpec{Mode: jobbatch.ModeSequential, Items: []jobbatch.Spec{gate}}}
	root, err := a.BatchSubmit(ctx, sess.ID, jobbatch.Spec{Batch: &jobbatch.BatchSpec{Mode: jobbatch.ModeParallel, Items: []jobbatch.Spec{nested}}})
	require.NoError(t, err)
	var releaseOnce sync.Once
	releaseGate := func() {
		releaseOnce.Do(func() {
			if writeErr := os.WriteFile(release, nil, 0o644); writeErr != nil {
				t.Logf("release sentinel write failed: %v", writeErr)
			}
			waitCtx, waitCancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer waitCancel()
			if _, waitErr := a.BatchWait(waitCtx, sess.ID, root); waitErr != nil {
				t.Logf("root %s did not settle after the gate release: %v", root, waitErr)
			}
		})
	}
	t.Cleanup(releaseGate)
	items := []jobbatch.Spec{{Batch: &jobbatch.BatchSpec{Mode: jobbatch.ModeSequential, Items: []jobbatch.Spec{echo("added")}}}}
	err = a.BatchAdd(ctx, root, root+".1", items)
	require.NoError(t, err)
	// BatchResult settles the gate before the tree is read.
	releaseGate()
	nodes, _, _, err := a.BatchResult(ctx, sess.ID, root)
	require.NoError(t, err)
	found := 0
	for _, node := range nodes {
		if node.NodeID == root+".1.2" {
			found++
			require.True(t, node.ParentID.Valid)
			require.Equal(t, root+".1", node.ParentID.String)
			require.Equal(t, "batch", node.Kind)
		}
	}
	require.Equal(t, 1, found, "exactly one appended child under the nested parent")
	_ = a.BatchRelease(ctx, sess.ID, root)
}

// TestAppBatchResultStatusesDistinguishEmptyFromMissing characterizes the
// G4/#277 F2 contract: a zero-byte read reports available with an empty
// output-map entry, distinct from not_started/expired. Sequential mode pins
// the silent leaf as root+.1 and the loud leaf as root+.2.
func TestAppBatchResultStatusesDistinguishEmptyFromMissing(t *testing.T) {
	a := newFullNewApp(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	sess, err := a.BatchCLISession(ctx, "")
	require.NoError(t, err)
	a.Permissions.AutoApproveSession(sess.ID)
	silent := jobbatch.Spec{Task: &jobbatch.TaskSpec{Payload: mustJSON(t, map[string]any{
		"tool": "run_command", "input": map[string]any{"program": "cmd", "args": []string{"/c", "exit", "0"}},
	})}}
	loud := jobbatch.Spec{Task: &jobbatch.TaskSpec{Payload: mustJSON(t, map[string]any{
		"tool": "run_command", "input": map[string]any{"program": "cmd", "args": []string{"/c", "echo", "loud"}},
	})}}
	if runtime.GOOS != "windows" {
		silent.Task.Payload = mustJSON(t, map[string]any{"tool": "run_command", "input": map[string]any{"program": "sh", "args": []string{"-c", "exit 0"}}})
		loud.Task.Payload = mustJSON(t, map[string]any{"tool": "run_command", "input": map[string]any{"program": "sh", "args": []string{"-c", "echo loud"}}})
	}
	root, err := a.BatchSubmit(ctx, sess.ID, jobbatch.Spec{Batch: &jobbatch.BatchSpec{Mode: jobbatch.ModeSequential, Items: []jobbatch.Spec{silent, loud}}})
	require.NoError(t, err)
	_, err = a.BatchWait(ctx, sess.ID, root)
	require.NoError(t, err)
	nodes, outputs, statuses, err := a.BatchResult(ctx, sess.ID, root)
	require.NoError(t, err)
	states := map[string]string{}
	for _, node := range nodes {
		if node.Kind == "task" {
			states[node.NodeID] = node.State
		}
	}
	require.Len(t, states, 2)
	for _, id := range []string{root + ".1", root + ".2"} {
		require.Equal(t, string(jobbatch.StateCompleted), states[id], "both leaves completed")
	}
	expectedLoud := "loud\n"
	if runtime.GOOS == "windows" {
		expectedLoud = "loud\r\n"
	}
	require.Equal(t, expectedLoud, outputs[root+".2"], "the loud leaf's output is retrieved with its exact line ending")
	require.Equal(t, appbatch.BatchOutputAvailable, statuses[root+".2"])
	require.Contains(t, outputs, root+".1", "a successful zero-byte output is present with an empty value, not absent")
	require.Empty(t, outputs[root+".1"])
	require.Equal(t, appbatch.BatchOutputAvailable, statuses[root+".1"], "a successful empty read is available, not not_started or expired")
	require.Len(t, statuses, 2, "every task node has exactly one status entry")
	require.NoError(t, a.BatchRelease(ctx, sess.ID, root))
}

// TestAppBatchResultExpiredWhenCacheEntryAbsent drives the expired status
// through an existing seam: a no-op Retain sink simulates an evicted cache
// entry; after BatchRelease, CLIOutput misses the cache and BatchResult
// reports expired.
func TestAppBatchResultExpiredWhenCacheEntryAbsent(t *testing.T) {
	a := newFullNewApp(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	require.NotNil(t, a.batchInstall, "a full App installs the batch runtime")
	require.NotNil(t, a.batchInstall.OutputCache)
	a.batchInstall.OutputCache.Retain = func(id, root jobbatch.ID, chunk jobbatch.OutputChunk, contract batchmeta.OutputCursorContract) {}
	defer func() { a.batchInstall.OutputCache.Retain = nil }()
	sess, err := a.BatchCLISession(ctx, "")
	require.NoError(t, err)
	a.Permissions.AutoApproveSession(sess.ID)
	program, args := "sh", []string{"-c", "echo gone-soon"}
	if runtime.GOOS == "windows" {
		program, args = "cmd", []string{"/c", "echo", "gone-soon"}
	}
	root, err := a.BatchSubmit(ctx, sess.ID, jobbatch.Spec{Batch: &jobbatch.BatchSpec{Mode: jobbatch.ModeParallel, Items: []jobbatch.Spec{{Task: &jobbatch.TaskSpec{Payload: mustJSON(t, map[string]any{
		"tool": "run_command", "input": map[string]any{"program": program, "args": args},
	})}}}}})
	require.NoError(t, err)
	_, err = a.BatchWait(ctx, sess.ID, root)
	require.NoError(t, err)
	nodes, outputs, statuses, err := a.BatchResult(ctx, sess.ID, root)
	require.NoError(t, err)
	require.Len(t, nodes, 2)
	// The sink discarded the bytes, but the Runner is still alive, so the
	// live read returns the command's actual output, not expired.
	for _, node := range nodes {
		if node.Kind != "task" {
			continue
		}
		require.Equal(t, appbatch.BatchOutputAvailable, statuses[node.NodeID], "node %s: a live read without cached bytes is available, not expired", node.NodeID)
		require.Contains(t, outputs[node.NodeID], "gone-soon", "node %s: a live read without cached bytes still reports the Runner's own output", node.NodeID)
	}
	require.NoError(t, a.BatchRelease(ctx, sess.ID, root))
	_, _, expiredStatuses, err := a.BatchResult(ctx, sess.ID, root)
	require.NoError(t, err)
	require.Len(t, expiredStatuses, 1, "the single task leaf still has exactly one status entry")
	for id, status := range expiredStatuses {
		require.Equal(t, appbatch.BatchOutputExpired, status, "leaf %s: released with no cache entry reports expired", id)
	}
}

type batchCLIOutcome struct {
	id, state, code, summary, envelope string
}

func batchCLINodeOutcomes(t *testing.T, a *App, root string) []batchCLIOutcome {
	t.Helper()
	rows, err := a.DB().QueryContext(context.Background(), `SELECT node_id, state, COALESCE(outcome_code, ''), COALESCE(outcome_summary, ''), COALESCE(response_envelope, '') FROM batch_nodes WHERE root_id = ? ORDER BY node_id`, root)
	require.NoError(t, err)
	defer rows.Close()
	var outcomes []batchCLIOutcome
	for rows.Next() {
		var outcome batchCLIOutcome
		require.NoError(t, rows.Scan(&outcome.id, &outcome.state, &outcome.code, &outcome.summary, &outcome.envelope))
		outcomes = append(outcomes, outcome)
	}
	require.NoError(t, rows.Err())
	return outcomes
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	raw, err := json.Marshal(v)
	require.NoError(t, err)
	return raw
}

// TestAppBatchCLILogicNeedsSkipAndFailureIf runs a real external JSON spec
// with P1 needs/if through the CLI intake: a failed producer skips its
// default-guard consumer; an explicit failure() consumer runs.
func TestAppBatchCLILogicNeedsSkipAndFailureIf(t *testing.T) {
	a := newFullNewApp(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	sess, err := a.BatchCLISession(ctx, "")
	require.NoError(t, err)
	a.Permissions.AutoApproveSession(sess.ID)
	badProgram := "rush-command-that-does-not-exist-92831"
	okInput := map[string]any{"program": "sh", "args": []string{"-c", "printf ok"}}
	if runtime.GOOS == "windows" {
		okInput = map[string]any{"program": "cmd", "args": []string{"/c", "echo", "ok"}}
	}
	external := map[string]any{
		"mode": "parallel",
		"items": []map[string]any{
			{"id": "flaky", "tool": "run_command", "input": map[string]any{"program": badProgram}},
			{"id": "ok", "tool": "run_command", "input": okInput},
			{"id": "join", "needs": []string{"flaky", "ok"}, "tool": "run_command", "input": okInput},
			{"id": "diagnose", "needs": []string{"flaky", "ok"}, "if": "failure()", "tool": "run_command", "input": okInput},
		},
	}
	raw, err := json.Marshal(external)
	require.NoError(t, err)
	spec, err := agent.ParseBatchExternalSpecJSONWithLogic(raw)
	require.NoError(t, err)
	root, err := a.BatchSubmitRefUnattended(ctx, sess.ID, spec)
	require.NoError(t, err)
	_, err = a.BatchWait(ctx, sess.ID, root)
	require.NoError(t, err)
	nodes, _, _, err := a.BatchResult(ctx, sess.ID, root)
	require.NoError(t, err)
	leaves := make(map[string]db.BatchNode, 4)
	for _, node := range nodes {
		if node.Kind == "task" {
			leaves[node.NodeID] = node
		}
	}
	require.Len(t, leaves, 4)
	require.Equal(t, string(jobbatch.StateFailed), leaves[root+".1"].State, "flaky producer fails")
	require.Equal(t, string(jobbatch.StateCompleted), leaves[root+".2"].State, "independent sibling completes")
	require.Equal(t, string(jobbatch.StateSkipped), leaves[root+".3"].State, "implicit success guard skips the join over the failed producer")
	require.Equal(t, string(jobbatch.StateCompleted), leaves[root+".4"].State, "explicit failure() consumer runs")
}

// TestAppBatchCLILogicDuplicateNameRejectedOnline: the online engine binder
// refuses the duplicate-name spec with the same typed diagnostic.
func TestAppBatchCLILogicDuplicateNameRejectedOnline(t *testing.T) {
	a := newFullNewApp(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	sess, err := a.BatchCLISession(ctx, "")
	require.NoError(t, err)
	a.Permissions.AutoApproveSession(sess.ID)
	raw := []byte(`{"mode":"parallel","items":[{"id":"dup","tool":"view","input":{"path":"x"}},{"id":"dup","tool":"view","input":{"path":"y"}}]}`)
	spec, err := agent.ParseBatchExternalSpecJSONWithLogic(raw)
	require.NoError(t, err)
	_, err = a.BatchSubmitRefUnattended(ctx, sess.ID, spec)
	require.Error(t, err)
	require.ErrorContains(t, err, "duplicate_name")
	// Full-path parity with the offline validate table.
	var d *logic.Diagnostic
	require.True(t, errors.As(err, &d), "expected typed diagnostic, got %v", err)
	require.Equal(t, "items[1].id", d.Path)
}

// ---- LOCAL-Q C3b: the stamped durable submit behind the capability port.

// c3bDurableCaps is a configurable capability port; calls counts invocations.
type c3bDurableCaps struct {
	app                                           *App
	failStore, failWriters, failPark, failRestore bool
	failBindings, nilRestorePort, nilParkPort     bool
	calls                                         int
}

func (c *c3bDurableCaps) DurableStore(ctx context.Context) (*sql.DB, *appbatch.CapabilityRefusal) {
	c.calls++
	if c.failStore {
		return nil, &appbatch.CapabilityRefusal{Reason: appbatch.CapsReasonStoreNotPersistent}
	}
	return c.app.DB(), nil
}

func (c *c3bDurableCaps) CompatibleWriters(ctx context.Context) ([]string, *appbatch.CapabilityRefusal) {
	c.calls++
	if c.failWriters {
		return nil, &appbatch.CapabilityRefusal{Reason: appbatch.CapsReasonWritersIncompatible}
	}
	return []string{"current"}, nil
}

func (c *c3bDurableCaps) ParkRestore(ctx context.Context) (appbatch.DurableParkRestore, *appbatch.CapabilityRefusal) {
	c.calls++
	if c.failPark {
		return appbatch.DurableParkRestore{}, &appbatch.CapabilityRefusal{Reason: appbatch.CapsReasonParkUnavailable}
	}
	// The refusal is the ONLY failure signal: the ports stay valid.
	park := childagent.ParkPortFunc(func(context.Context, jobbatch.Event) error { return nil })
	ports := appbatch.DurableParkRestore{Park: park, Consume: resume.Consume}
	if c.failRestore {
		return ports, &appbatch.CapabilityRefusal{Reason: appbatch.CapsReasonRestoreUnavailable}
	}
	if c.failPark {
		return ports, &appbatch.CapabilityRefusal{Reason: appbatch.CapsReasonParkUnavailable}
	}
	if c.nilRestorePort {
		// No refusal, but the restore half is missing: only the restore
		// gate can refuse.
		return appbatch.DurableParkRestore{Park: park}, nil
	}
	if c.nilParkPort {
		// No refusal, but the park half is missing: only the park gate can refuse.
		return appbatch.DurableParkRestore{Consume: resume.Consume}, nil
	}
	return ports, nil
}

func (c *c3bDurableCaps) LeafBindings(ctx context.Context, spec jobbatch.Spec) *appbatch.CapabilityRefusal {
	c.calls++
	if c.failBindings {
		return &appbatch.CapabilityRefusal{Reason: appbatch.CapsReasonBindingsUnavailable}
	}
	// Every leaf's role/tool binding must resolve NOW via role admission.
	if _, err := agent.AdmitBatchRoleContracts(ctx, c.app.AgentCoordinator, spec); err != nil {
		return &appbatch.CapabilityRefusal{Reason: appbatch.CapsReasonBindingsUnavailable, Cause: err}
	}
	return nil
}

// c3bScopeKey derives the expected scope key: hashed canonical data dir.
func c3bScopeKey(t *testing.T, dataDir string) string {
	t.Helper()
	abs, err := filepath.Abs(dataDir)
	require.NoError(t, err)
	canonical := filepath.Clean(abs)
	if resolved, linkErr := filepath.EvalSymlinks(canonical); linkErr == nil {
		canonical = filepath.Clean(resolved)
	}
	sum := sha256.Sum256([]byte(canonical))
	return hex.EncodeToString(sum[:16])
}

// c3bCountRows counts the rows a refused submit must never write.
func c3bCountRows(t *testing.T, a *App, owner string) (nodes, profiles, modes, depth int) {
	t.Helper()
	require.NoError(t, a.DB().QueryRowContext(context.Background(),
		`SELECT count(*) FROM batch_nodes`).Scan(&nodes))
	require.NoError(t, a.DB().QueryRowContext(context.Background(),
		`SELECT count(*) FROM batch_local_question_profiles`).Scan(&profiles))
	require.NoError(t, a.DB().QueryRowContext(context.Background(),
		`SELECT count(*) FROM batch_resume_roots`).Scan(&modes))
	require.NoError(t, a.DB().QueryRowContext(context.Background(),
		`SELECT count(*) FROM session_agent_depth WHERE session_id = ?`, owner).Scan(&depth))
	return nodes, profiles, modes, depth
}

// c3bEchoSpec is a one-leaf parallel batch whose leaf echoes a unique label.
func c3bEchoSpec(t *testing.T, label string) jobbatch.Spec {
	t.Helper()
	program, args := "sh", []string{"-c", fmt.Sprintf("printf '%%s' %q", label)}
	if runtime.GOOS == "windows" {
		program, args = "cmd", []string{"/c", "echo", label}
	}
	return jobbatch.Spec{Batch: &jobbatch.BatchSpec{Mode: jobbatch.ModeParallel, Items: []jobbatch.Spec{{
		Task: &jobbatch.TaskSpec{Payload: mustJSON(t, map[string]any{
			"tool": "run_command", "input": map[string]any{"program": program, "args": args},
		})},
	}}}}
}

func TestAppBatchSubmitDurableCapable(t *testing.T) {
	a := newFullNewApp(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	sess, err := a.BatchCLISession(ctx, "")
	require.NoError(t, err)
	a.Permissions.AutoApproveSession(sess.ID)
	label := "c3b-durable-echo-1"
	caps := &c3bDurableCaps{app: a}
	root, err := a.BatchSubmitDurable(ctx, sess.ID, c3bEchoSpec(t, label), caps)
	require.NoError(t, err)
	snapshot, err := a.BatchWait(ctx, sess.ID, root)
	require.NoError(t, err)
	require.Equal(t, string(jobbatch.StateCompleted), snapshot.State)
	_, outputs, statuses, err := a.BatchResult(ctx, sess.ID, root)
	require.NoError(t, err)
	require.Len(t, outputs, 1)
	require.Len(t, statuses, 1)
	require.Contains(t, outputs[root+".1"], label)
	q := db.New(a.DB())
	profile, found, err := resume.ReadRootProfileTx(ctx, q, root)
	require.NoError(t, err)
	require.True(t, found, "the stamped durable submit records the root profile")
	require.Equal(t, "human", profile.PrincipalKind)
	expectedPrincipal, err := appbatch.LocalOperatorPrincipalChecked()
	require.NoError(t, err)
	require.Equal(t, expectedPrincipal.ID, profile.PrincipalID)
	require.Equal(t, c3bScopeKey(t, a.dataDir), profile.ScopeKey, "scope key is the hashed canonical data dir, never raw")
	require.Equal(t, jobbatch.StampProfileVersionV1, profile.ProfileVersion)
	require.Equal(t, jobbatch.StampEndpointInvokingProcess, profile.EndpointKind)
	modeRow, err := q.BatchResumeRootByRootID(ctx, root)
	require.NoError(t, err)
	require.Equal(t, resume.ModeResumable, resume.RootMode(modeRow.Mode))
	// Rebuild the translated spec the reservation hashed from the durable
	// rows (translation mints fresh ids per call, so the stored rows are the
	// submitted truth).
	rootNode, err := q.GetBatchRoot(ctx, db.GetBatchRootParams{RootID: root, OwnerSessionID: sess.ID})
	require.NoError(t, err)
	children, err := q.ListBatchChildren(ctx, db.ListBatchChildrenParams{RootID: root, ParentID: sql.NullString{String: root, Valid: true}, OwnerSessionID: sess.ID})
	require.NoError(t, err)
	require.Len(t, children, 1)
	child := children[0]
	var leafPayload map[string]any
	require.NoError(t, json.Unmarshal([]byte(child.TaskPayload.String), &leafPayload))
	route, ok := leafPayload["question_route"].(bool)
	require.True(t, ok && route, "the durable submit translates with the question route enabled")
	rebuilt := jobbatch.Spec{Batch: &jobbatch.BatchSpec{
		Mode: jobbatch.Mode(rootNode.Mode.String),
		Items: []jobbatch.Spec{{Task: &jobbatch.TaskSpec{
			Kind: child.TaskKind.String, Group: child.TaskGroup,
			Payload: json.RawMessage(child.TaskPayload.String),
		}}},
	}}
	require.Equal(t, resume.StampedSpecHash(rebuilt, &profile), modeRow.SpecHash,
		"root input hash equals StampedSpecHash(translatedSpec, profile)")
	reopened, err := db.Connect(ctx, a.dataDir)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.ReleaseConn(reopened)) }()
	profile2, found2, err := resume.ReadRootProfileTx(ctx, db.New(reopened), root)
	require.NoError(t, err)
	require.True(t, found2)
	require.Equal(t, profile, profile2)
	mode2, err := resume.ReadRootMode(ctx, reopened, root)
	require.NoError(t, err)
	require.Equal(t, resume.ModeResumable, mode2)
}

// TestAppBatchSubmitDurableRefusalsLeaveZeroRows: refused submits write zero rows.
func TestAppBatchSubmitDurableRefusalsLeaveZeroRows(t *testing.T) {
	a := newFullNewApp(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	sess, err := a.BatchCLISession(ctx, "")
	require.NoError(t, err)
	a.Permissions.AutoApproveSession(sess.ID)
	beforeNodes, beforeProfiles, beforeModes, beforeDepth := c3bCountRows(t, a, sess.ID)
	spec := c3bEchoSpec(t, "c3b-refused-echo")
	// Unauthorized UNTAKEN leaf: never runs, but its binding must resolve NOW.
	unauthorized := jobbatch.Spec{Batch: &jobbatch.BatchSpec{
		Mode: jobbatch.ModeSequential, OnFail: jobbatch.OnFailStop,
		Items: []jobbatch.Spec{
			{Task: &jobbatch.TaskSpec{Payload: mustJSON(t, map[string]any{
				"tool":  "run_command",
				"input": map[string]any{"program": "sh", "args": []string{"-c", "echo never-checked"}},
			})}},
			{Task: &jobbatch.TaskSpec{Payload: mustJSON(t, map[string]any{
				"tool":  "agent",
				"input": map[string]any{"prompt": "x", "role": "c3b-no-such-role"},
			})}},
		},
	}}
	rows := []struct {
		name   string
		spec   jobbatch.Spec
		mutate func(c *c3bDurableCaps)
		reason string
	}{
		{"store_not_persistent", spec, func(c *c3bDurableCaps) { c.failStore = true }, appbatch.CapsReasonStoreNotPersistent},
		{"writers_incompatible", spec, func(c *c3bDurableCaps) { c.failWriters = true }, appbatch.CapsReasonWritersIncompatible},
		{"park_unavailable", spec, func(c *c3bDurableCaps) { c.failPark = true }, appbatch.CapsReasonParkUnavailable},
		{"restore_unavailable", spec, func(c *c3bDurableCaps) { c.failRestore = true }, appbatch.CapsReasonRestoreUnavailable},
		{"restore_port_missing_silently", spec, func(c *c3bDurableCaps) { c.nilRestorePort = true }, appbatch.CapsReasonRestoreUnavailable},
		{"park_port_missing_silently", spec, func(c *c3bDurableCaps) { c.nilParkPort = true }, appbatch.CapsReasonParkUnavailable},
		{"bindings_unavailable", spec, func(c *c3bDurableCaps) { c.failBindings = true }, appbatch.CapsReasonBindingsUnavailable},
		{"unauthorized_untaken_leaf", unauthorized, func(c *c3bDurableCaps) {}, appbatch.CapsReasonBindingsUnavailable},
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			caps := &c3bDurableCaps{app: a}
			tc.mutate(caps)
			root, err := a.BatchSubmitDurable(ctx, sess.ID, tc.spec, caps)
			require.Empty(t, root, "a refused durable submit returns no root")
			var refusal *appbatch.CapabilityRefusal
			require.ErrorAs(t, err, &refusal)
			require.Equal(t, tc.reason, refusal.Reason, "exact refusal reason")
			afterNodes, afterProfiles, afterModes, afterDepth := c3bCountRows(t, a, sess.ID)
			require.Equal(t, beforeNodes, afterNodes, "zero batch_nodes rows written")
			require.Equal(t, beforeProfiles, afterProfiles, "zero profile rows written")
			require.Equal(t, beforeModes, afterModes, "zero mode rows written")
			require.Equal(t, beforeDepth, afterDepth, "no session state touched: the gates run BEFORE translation")
		})
	}
	params := a.batchCLIParams()
	params.DataDir = func() string { return "" }
	root, err := appbatch.BatchSubmitDurable(params, ctx, sess.ID, spec, &c3bDurableCaps{app: a})
	require.Empty(t, root)
	var refusal *appbatch.CapabilityRefusal
	require.ErrorAs(t, err, &refusal)
	require.Equal(t, appbatch.CapsReasonScopeUnavailable, refusal.Reason)
	afterNodes, afterProfiles, afterModes, afterDepth := c3bCountRows(t, a, sess.ID)
	require.Equal(t, beforeNodes, afterNodes)
	require.Equal(t, beforeProfiles, afterProfiles)
	require.Equal(t, beforeModes, afterModes)
	require.Equal(t, beforeDepth, afterDepth)
}

// TestAppBatchSubmitDurableProductionDefaultRefuses with park_unavailable.
func TestAppBatchSubmitDurableProductionDefaultRefuses(t *testing.T) {
	a := newFullNewApp(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	sess, err := a.BatchCLISession(ctx, "")
	require.NoError(t, err)
	a.Permissions.AutoApproveSession(sess.ID)
	beforeNodes, beforeProfiles, beforeModes, beforeDepth := c3bCountRows(t, a, sess.ID)
	root, err := a.BatchSubmitDurable(ctx, sess.ID, c3bEchoSpec(t, "c3b-default-echo"), appbatch.ProductionDurableCapabilities)
	require.Empty(t, root)
	var refusal *appbatch.CapabilityRefusal
	require.ErrorAs(t, err, &refusal)
	require.Equal(t, appbatch.CapsReasonParkUnavailable, refusal.Reason)
	afterNodes, afterProfiles, afterModes, afterDepth := c3bCountRows(t, a, sess.ID)
	require.Equal(t, beforeNodes, afterNodes)
	require.Equal(t, beforeProfiles, afterProfiles)
	require.Equal(t, beforeModes, afterModes)
	require.Equal(t, beforeDepth, afterDepth)
}

// TestAppBatchSubmitRefUnattendedControls: unattended bytes/rows unchanged.
func TestAppBatchSubmitRefUnattendedControls(t *testing.T) {
	a := newFullNewApp(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	sess, err := a.BatchCLISession(ctx, "")
	require.NoError(t, err)
	a.Permissions.AutoApproveSession(sess.ID)
	spec := c3bEchoSpec(t, "c3b-unattended-echo")
	root, err := a.BatchSubmitRefUnattended(ctx, sess.ID, spec)
	require.NoError(t, err)
	require.NotEmpty(t, root)
	snapshot, err := a.BatchWait(ctx, sess.ID, root)
	require.NoError(t, err)
	require.Equal(t, string(jobbatch.StateCompleted), snapshot.State)
	q := db.New(a.DB())
	var modeRows int
	require.NoError(t, a.DB().QueryRowContext(ctx,
		`SELECT count(*) FROM batch_resume_roots WHERE root_id = ?`, root).Scan(&modeRows))
	require.Zero(t, modeRows, "the unattended path records no resumable mode row")
	_, found, err := resume.ReadRootProfileTx(ctx, q, root)
	require.NoError(t, err)
	require.False(t, found, "the unattended path stays unstamped: no profile row")
	_, outputs, _, err := a.BatchResult(ctx, sess.ID, root)
	require.NoError(t, err)
	require.Contains(t, outputs[root+".1"], "c3b-unattended-echo")
	require.NoError(t, a.BatchRelease(ctx, sess.ID, root))
}

// ---- LOCAL-Q C4: an owner-process add under a durable root inherits the
// stored profile's route (true); legacy roots keep route=false; the decision
// is read-only and dormant without a durable row.

func addEchoItem(t *testing.T, label string) jobbatch.Spec {
	t.Helper()
	program, args := "sh", []string{"-c", "echo " + label}
	if runtime.GOOS == "windows" {
		program, args = "cmd", []string{"/c", "echo", label}
	}
	return jobbatch.Spec{Task: &jobbatch.TaskSpec{Payload: mustJSON(t, map[string]any{
		"tool": "run_command", "input": map[string]any{"program": program, "args": args},
	})}}
}

func TestAddCannotUpgradeRootPolicy(t *testing.T) {
	a := newFullNewApp(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	sess, err := a.BatchCLISession(ctx, "")
	require.NoError(t, err)
	a.Permissions.AutoApproveSession(sess.ID)
	sessID := sess.ID
	rootFor := func(label string, durable bool) string {
		gateProgram, gateArgs := "sh", []string{"-c", "sleep 30"}
		if runtime.GOOS == "windows" {
			gateProgram, gateArgs = "cmd", []string{"/c", "ping -n 6 127.0.0.1 >nul"}
		}
		gate := jobbatch.Spec{Task: &jobbatch.TaskSpec{Payload: mustJSON(t, map[string]any{
			"tool": "run_command", "input": map[string]any{"program": gateProgram, "args": gateArgs},
		})}}
		root, submitErr := func() (string, error) {
			spec := jobbatch.Spec{Batch: &jobbatch.BatchSpec{Mode: jobbatch.ModeParallel, Items: []jobbatch.Spec{
				{Batch: &jobbatch.BatchSpec{Mode: jobbatch.ModeSequential, Items: []jobbatch.Spec{gate}}},
			}}}
			if durable {
				return a.BatchSubmitDurable(ctx, sessID, spec, &c3bDurableCaps{app: a})
			}
			return a.BatchSubmitRefUnattended(ctx, sessID, spec)
		}()
		require.NoError(t, submitErr)
		t.Cleanup(func() {
			waitCtx, waitCancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer waitCancel()
			if _, waitErr := a.BatchWait(waitCtx, sessID, root); waitErr != nil {
				t.Logf("root %s did not settle: %v", root, waitErr)
			}
			_ = a.BatchRelease(waitCtx, sessID, root)
		})
		return root
	}
	leaf := func(root string) string {
		var payload string
		require.NoError(t, a.DB().QueryRowContext(ctx,
			`SELECT task_payload FROM batch_nodes WHERE node_id=?`, root+".2").Scan(&payload))
		return payload
	}
	nodes := func(root string) int {
		var n int
		require.NoError(t, a.DB().QueryRowContext(ctx,
			`SELECT count(*) FROM batch_nodes WHERE root_id=?`, root).Scan(&n))
		return n
	}
	t.Run("legacy_root_keeps_route_false_and_refuses_resumable", func(t *testing.T) {
		root := rootFor("legacy-a", false)
		require.NoError(t, a.BatchAdd(ctx, root, root, []jobbatch.Spec{addEchoItem(t, "legacy-add")}))
		require.NotContains(t, leaf(root), `"question_route":true`, "legacy add keeps route=false bytes")
		before := nodes(root)
		addErr := a.BatchAdd(ctx, root, root, []jobbatch.Spec{{Batch: &jobbatch.BatchSpec{Resumable: true}}})
		var diag *logic.Diagnostic
		require.ErrorAs(t, addErr, &diag)
		require.Equal(t, "invalid_placement", diag.Code)
		require.Equal(t, before, nodes(root), "a refused add writes no node")
	})
	t.Run("durable_matching_profile_inherits_route_true", func(t *testing.T) {
		root := rootFor("durable-b", true)
		q := db.New(a.DB())
		beforeProfile, found, err := resume.ReadRootProfileTx(ctx, q, root)
		require.NoError(t, err)
		require.True(t, found)
		require.NoError(t, a.BatchAdd(ctx, root, root, []jobbatch.Spec{addEchoItem(t, "durable-add")}))
		require.Contains(t, leaf(root), `"question_route":true`, "the inherited add leaf routes questions")
		afterProfile, found, err := resume.ReadRootProfileTx(ctx, q, root)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, beforeProfile, afterProfile, "the stored profile row is byte-identical")
	})
	for _, m := range []struct{ name, column, reason string }{
		{"unknown_profile_version", "profile_version", resume.AddRouteProfileUnsupported},
		{"principal_mismatch", "principal_id", resume.AddRoutePrincipalMismatch},
		{"scope_mismatch", "scope_key", resume.AddRouteScopeMismatch},
	} {
		t.Run("refused_"+m.name, func(t *testing.T) {
			root := rootFor("durable-"+m.name, true)
			before := nodes(root)
			_, err := a.DB().ExecContext(ctx, `PRAGMA ignore_check_constraints=ON`)
			require.NoError(t, err)
			_, err = a.DB().ExecContext(ctx,
				`UPDATE batch_local_question_profiles SET `+m.column+`='deadbeef' WHERE root_id=?`, root)
			require.NoError(t, err)
			_, err = a.DB().ExecContext(ctx, `PRAGMA ignore_check_constraints=OFF`)
			require.NoError(t, err)
			addErr := a.BatchAdd(ctx, root, root, []jobbatch.Spec{addEchoItem(t, "refused")})
			var refusal *resume.AddRouteRefusal
			require.ErrorAs(t, addErr, &refusal)
			require.Equal(t, m.reason, refusal.Reason)
			require.Equal(t, before, nodes(root), "a refused add writes zero nodes")
		})
	}
	t.Run("explicit_route_pass_through_positive_control", func(t *testing.T) {
		root := rootFor("explicit-route", false)
		require.NoError(t, a.BatchAddWithQuestionRoute(ctx, root, root, []jobbatch.Spec{addEchoItem(t, "explicit")}, true))
		require.Contains(t, leaf(root), `"question_route":true`, "the served intake's explicit route is unchanged")
	})
	// store_unavailable/identity_unavailable: see TestInheritAddRoute and
	// TestAddInheritRefusalsDormantWithoutCoordinator.
}
