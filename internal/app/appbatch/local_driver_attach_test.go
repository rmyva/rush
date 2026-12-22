package appbatch

// PORT-E local attach behavior tests: attach from a production-written parked
// root, crash recovery, concurrency, refusals that leave the store
// byte-identical, compensation, and the requirement fence.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/batchdispatch"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

// ---- shared assertions -------------------------------------------------------

// requireRunnerIdle pins the resting-import invariant: the Runner feed carries
// no dispatch records (cursor 0 is always behind the feed's oldest cursor when
// nothing was ever dispatched, which surfaces as the typed ErrGap).
func requireRunnerIdle(t *testing.T, h *localHost) {
	t.Helper()
	page, err := h.install.Runner.Events(t.Context(), 0)
	if err == nil {
		require.Empty(t, page.Records, "the imported root rests inert")
	} else {
		require.ErrorIs(t, err, jobbatch.ErrGap)
	}
}

// requireAttachCommon pins the attach-result invariants every success shares.
func requireAttachCommon(t *testing.T, h *localHost, attached *LocalAttachedRoot, owner, root, leafID string, role *coresession.RoleContract) {
	t.Helper()
	require.NotNil(t, attached.Batch)
	require.Equal(t, root, attached.Root)
	require.Equal(t, owner, attached.Owner)
	require.Equal(t, h.hostStore.HostID(), attached.Host)
	_, runner := h.install.BatchIdentity()
	require.Equal(t, runner, attached.RunnerID)
	rootID := jobbatch.ID(root)
	require.Equal(t, owner, h.install.CLIOwner(rootID))
	require.True(t, h.install.OwnsCLI(rootID))
	require.Equal(t, owner, h.install.RootLeases.OwnerForRoot(rootID))
	require.NoError(t, h.install.PumpCLIControls(t.Context(), owner, rootID))
	require.Zero(t, h.exec.starts.Load(), "attach must not dispatch anything")
	requireRunnerIdle(t, h)
	scope := attached.Scope
	require.Equal(t, []string{"reg-1"}, scope.RegistryIDs)
	stored := scope.Roles[leafID]
	require.NotNil(t, stored)
	require.True(t, stored.Equal(role))
	require.Len(t, scope.ParentReturns, 1)
	require.Equal(t, owner, scope.ParentReturns[0].OwnerSessionID)
	require.Equal(t, "owner-msg", scope.ParentReturns[0].AssistantMessageID)
	require.Equal(t, "call-j", scope.ParentReturns[0].ToolCallID)
	require.Equal(t, int64(0), scope.ParentReturns[0].CallPosition)
	require.Equal(t, []string{"child"}, scope.ChildSessions)
	require.Len(t, scope.LiveLeaves, 1)
	leaf := scope.LiveLeaves[0]
	require.Equal(t, leafID, leaf.NodeID)
	require.Equal(t, "child", leaf.ChildSessionID)
	require.Greater(t, leaf.LogicalToken, int64(0))
	require.Greater(t, leaf.QuestionToken, int64(0))
	require.Equal(t, int64(1), leaf.QuestionSeq)
	require.Equal(t, int64(7), leaf.RouteRevision)
	require.Equal(t, 1, leaf.Depth)
	require.GreaterOrEqual(t, leaf.Steps, int64(1))
	require.Equal(t, resume.MaxAsksPerRoot-1, scope.RemainingRootAsks)
	require.Equal(t, resume.MaxOpenAsksPerOwner-1, scope.RemainingOwnerAsks)
	require.Equal(t, 3, scope.AgentDepth[owner])
	reg := h.install.ParkResumeRegistry()
	_, pverdict := reg.Probe(owner, root, leafID, leaf.QuestionToken, 1, "child", 7, 1)
	require.Equal(t, childagent.ProbeReady, pverdict)
	entry, verdict := reg.Resolve(childagent.ResumeRef{Owner: owner, Root: root, Node: leafID}, 5)
	require.Equal(t, childagent.ResumeUse, verdict)
	require.NotNil(t, entry)
	require.Equal(t, "child", entry.ChildSessionID)
	_, miss := reg.Resolve(childagent.ResumeRef{Owner: owner, Root: root, Node: root + ".missing"}, 5)
	require.Equal(t, childagent.ResumeStale, miss)
}

// requireDriverRows pins the session_drivers state of child after attach.
func requireDriverRows(t *testing.T, conn *sql.DB, child, hostID string) {
	t.Helper()
	var count int
	var host string
	require.NoError(t, conn.QueryRowContext(t.Context(),
		"SELECT count(*), min(host_id) FROM session_drivers WHERE session_id = ?", child).Scan(&count, &host))
	require.Equal(t, 1, count)
	require.Equal(t, hostID, host)
}

// requireCursorRow pins one park-cursor row per leaf.
func requireCursorRow(t *testing.T, conn *sql.DB, root, leafID string, wantEpoch int64) {
	t.Helper()
	var count int
	var epoch int64
	var dispatch int
	require.NoError(t, conn.QueryRowContext(t.Context(),
		"SELECT count(*), min(epoch), min(length(dispatch_id)>0) FROM batch_adopt_park_cursors WHERE root_id = ? AND node_id = ?",
		root, leafID).Scan(&count, &epoch, &dispatch))
	require.Equal(t, 1, count)
	require.Equal(t, wantEpoch, epoch)
	require.Equal(t, 1, dispatch)
}

// requireUnclaimed pins the post-refusal no-side-effect vocabulary.
func requireUnclaimed(t *testing.T, h *localHost, root string) {
	t.Helper()
	require.Empty(t, h.install.CLIOwner(jobbatch.ID(root)))
	require.Empty(t, h.install.RootLeases.OwnerForRoot(jobbatch.ID(root)))
}

// ---- A. end-to-end -----------------------------------------------------------

func TestLocalAttachEndToEndFromProductionParkedRoot(t *testing.T) {
	dir := t.TempDir()
	seedConn := openSeedDB(t, dir)
	host := newLocalHost(t, dir, "owner", "reg-1")
	bindingID := registerStubBinding(t, host)
	role := localRole(t, "coder")
	leafID := seedLocalParkedRoot(t, dir, seedConn, "owner", "child", "r1", "host-old", "runner-old", bindingID, role, localSeedOpts{})
	t.Setenv("OPENAI_API_KEY", "ambient-should-be-ignored")

	attached, err := AttachLocalRoot(t.Context(), host.cli, "owner", "r1")
	require.NoError(t, err)
	requireAttachCommon(t, host, attached, "owner", "r1", leafID, role)
	require.Equal(t, bindingID, attached.Scope.ProviderRequirement.BindingID)
	require.Equal(t, []string{bindingID}, attached.Scope.DiskBindings)
	requireCursorRow(t, host.conn, "r1", leafID, 2)
	requireDriverRows(t, host.conn, "child", host.hostStore.HostID())
	claim, epoch := localAdoptionRow(t, host.conn, "r1")
	require.Equal(t, host.hostStore.HostID(), claim)
	require.Equal(t, int64(2), epoch)

	// Idempotent second call: same handle, byte-identical store.
	before := localDumpStore(t, host.conn)
	again, err := AttachLocalRoot(t.Context(), host.cli, "owner", "r1")
	require.NoError(t, err)
	require.Same(t, attached, again)
	require.Equal(t, before, localDumpStore(t, host.conn))

	// A different owner is refused by the binding fence.
	_, err = AttachLocalRoot(t.Context(), host.cli, "stranger", "r1")
	require.ErrorIs(t, err, ErrLocalAttachBinding)
}

// ---- B. crash recovery --------------------------------------------------------

func TestLocalAttachCrashRecovery(t *testing.T) {
	t.Parallel()
	for _, stage := range []string{"after_root_claim", "after_child_claim", "after_register"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			seedConn := openSeedDB(t, dir)
			host1 := newLocalHost(t, dir, "owner", "reg-1")
			role := localRole(t, "coder")
			leafID := seedLocalParkedRoot(t, dir, seedConn, "owner", "child", "r1", "host-old", "runner-old", "", role, localSeedOpts{})
			restore := setLocalAttachTestHook(DataDirectory(host1.cli), "r1", func(s string) error {
				if s == stage {
					return errLocalAttachCrash
				}
				return nil
			})
			_, err := AttachLocalRoot(t.Context(), host1.cli, "owner", "r1")
			require.ErrorIs(t, err, errLocalAttachCrash, "simulated crash: no compensation")
			restore()
			require.NoError(t, BatchHostStore(host1.cli).SimulateCrashForTest())
			host2 := newLocalHost(t, dir, "owner", "reg-1")
			attached, err := AttachLocalRoot(t.Context(), host2.cli, "owner", "r1")
			require.NoError(t, err)
			require.NotNil(t, attached.Batch)
			require.Equal(t, host2.hostStore.HostID(), attached.Host)
			require.Equal(t, "child", attached.Scope.LiveLeaves[0].ChildSessionID)
			leaf := attached.Scope.LiveLeaves[0]
			_, pverdict := host2.install.ParkResumeRegistry().Probe("owner", "r1", leafID, leaf.QuestionToken, 1, "child", 7, 1)
			require.Equal(t, childagent.ProbeReady, pverdict)
			claim, epoch := localAdoptionRow(t, host2.conn, "r1")
			require.Equal(t, host2.hostStore.HostID(), claim)
			require.Greater(t, epoch, int64(2), "dead-claimant recovery bumped the epoch")
			requireCursorRow(t, host2.conn, "r1", leafID, epoch)
			requireDriverRows(t, host2.conn, "child", host2.hostStore.HostID())
			require.Equal(t, "owner", host2.install.CLIOwner(jobbatch.ID("r1")))
			again, err := AttachLocalRoot(t.Context(), host2.cli, "owner", "r1")
			require.NoError(t, err)
			require.Same(t, attached, again)
			require.Zero(t, host2.exec.starts.Load())
			requireRunnerIdle(t, host2)
		})
	}
}

// ---- C. concurrent attach, one host -------------------------------------------

func TestLocalAttachConcurrentSameHostOneHandle(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	seedConn := openSeedDB(t, dir)
	host := newLocalHost(t, dir, "owner", "reg-1")
	role := localRole(t, "coder")
	seedLocalParkedRoot(t, dir, seedConn, "owner", "child", "r1", "host-old", "runner-old", "", role, localSeedOpts{})
	type outcome struct {
		res *LocalAttachedRoot
		err error
	}
	results := make(chan outcome, 2)
	for i := 0; i < 2; i++ {
		go func() {
			res, err := AttachLocalRoot(context.Background(), host.cli, "owner", "r1")
			results <- outcome{res, err}
		}()
	}
	first, second := <-results, <-results
	require.NoError(t, first.err)
	require.NoError(t, second.err)
	require.Same(t, first.res, second.res)
	claim, epoch := localAdoptionRow(t, host.conn, "r1")
	require.Equal(t, host.hostStore.HostID(), claim)
	require.Equal(t, int64(2), epoch, "exactly one claim committed")
	var count int
	require.NoError(t, host.conn.QueryRowContext(t.Context(),
		"SELECT count(*) FROM session_drivers WHERE session_id='child'").Scan(&count))
	require.Equal(t, 1, count)
	require.NoError(t, host.conn.QueryRowContext(t.Context(),
		"SELECT count(*) FROM batch_adopt_park_cursors WHERE root_id='r1'").Scan(&count))
	require.Equal(t, 1, count)
	require.Equal(t, "owner", host.install.CLIOwner(jobbatch.ID("r1")))
	require.Equal(t, "owner", host.install.RootLeases.OwnerForRoot(jobbatch.ID("r1")))
	require.Zero(t, host.exec.starts.Load())
}

// ---- D. concurrent attach, two connections --------------------------------------

func TestLocalAttachConcurrentTwoConnectionsOneWinner(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	seedConn := openSeedDB(t, dir)
	role := localRole(t, "coder")
	// No disk requirement: binding ids are per-host mints and could not
	// resolve on both hosts.
	seedLocalParkedRoot(t, dir, seedConn, "owner", "child", "r1", "host-old", "runner-old", "", role, localSeedOpts{})
	hostA := newLocalHost(t, dir, "owner", "reg-1")
	hostB := newLocalHost(t, dir, "owner", "reg-1")
	type outcome struct {
		res *LocalAttachedRoot
		err error
	}
	barrier := make(chan struct{})
	results := make(chan outcome, 2)
	for _, h := range []*localHost{hostA, hostB} {
		go func(h *localHost) {
			<-barrier
			res, err := AttachLocalRoot(context.Background(), h.cli, "owner", "r1")
			results <- outcome{res, err}
		}(h)
	}
	close(barrier)
	first, second := <-results, <-results
	var winner, loser *outcome
	for _, r := range []*outcome{&first, &second} {
		if r.err == nil {
			require.Nil(t, winner, "exactly one attach wins")
			winner = r
		} else {
			loser = r
		}
	}
	require.NotNil(t, winner)
	require.NotNil(t, loser)
	require.True(t, errors.Is(loser.err, ErrLocalAttachClaim) || errors.Is(loser.err, ErrLocalAttachNotHandedOff),
		"loser error: %v", loser.err)
	loserHost := hostA
	winnerHost := hostB
	if winner.res.Host == hostA.hostStore.HostID() {
		loserHost, winnerHost = hostB, hostA
	}
	require.Equal(t, winnerHost.hostStore.HostID(), winner.res.Host)
	claim, epoch := localAdoptionRow(t, winnerHost.conn, "r1")
	require.Equal(t, winnerHost.hostStore.HostID(), claim)
	require.Equal(t, int64(2), epoch)
	var count int
	require.NoError(t, winnerHost.conn.QueryRowContext(t.Context(),
		"SELECT count(*) FROM session_drivers WHERE session_id='child'").Scan(&count))
	require.Equal(t, 1, count)
	var driverHost string
	require.NoError(t, winnerHost.conn.QueryRowContext(t.Context(),
		"SELECT count(*), min(host_id) FROM session_drivers WHERE session_id='child'").Scan(&count, &driverHost))
	require.Equal(t, 1, count)
	require.Equal(t, winnerHost.hostStore.HostID(), driverHost)
	var cursorEpoch int64
	require.NoError(t, winnerHost.conn.QueryRowContext(t.Context(),
		"SELECT count(*), min(epoch) FROM batch_adopt_park_cursors WHERE root_id='r1'").Scan(&count, &cursorEpoch))
	require.Equal(t, 1, count)
	require.Equal(t, int64(2), cursorEpoch)
	require.Equal(t, "owner", winnerHost.install.CLIOwner(jobbatch.ID("r1")))
	require.Empty(t, loserHost.install.CLIOwner(jobbatch.ID("r1")))
	require.Empty(t, loserHost.install.RootLeases.OwnerForRoot(jobbatch.ID("r1")))
	require.Zero(t, loserHost.exec.starts.Load())
}

// ---- E. refusals leave the store byte-identical ---------------------------------

func TestLocalAttachRefusalsLeaveStoreByteIdentical(t *testing.T) {
	t.Parallel()
	mkHost := func(t *testing.T, dir string, opts localSeedOpts, role *coresession.RoleContract) (*localHost, *sql.DB, string, string) {
		t.Helper()
		seedConn := openSeedDB(t, dir)
		host := newLocalHost(t, dir, "owner", "reg-1")
		bindingID := ""
		if !opts.wrongScope {
			bindingID = registerStubBinding(t, host)
		}
		leafID := seedLocalParkedRoot(t, dir, seedConn, "owner", "child", "r1", "host-old", "runner-old", bindingID, role, opts)
		return host, seedConn, bindingID, leafID
	}
	// zero for every refusal except busy-runner, whose own submit
	// legitimately started one leaf on the executor.
	assertRefused := func(t *testing.T, host *localHost, want error, wantStarts int32, exclude ...string) string {
		t.Helper()
		before := localDumpStore(t, host.conn, exclude...)
		_, err := AttachLocalRoot(t.Context(), host.cli, "owner", "r1")
		require.ErrorIs(t, err, want)
		require.Equal(t, before, localDumpStore(t, host.conn, exclude...), "refusal wrote NOTHING")
		requireUnclaimed(t, host, "r1")
		require.Equal(t, wantStarts, host.exec.starts.Load())
		var cursors int
		require.NoError(t, host.conn.QueryRowContext(t.Context(),
			"SELECT count(*) FROM batch_adopt_park_cursors WHERE root_id='r1'").Scan(&cursors))
		require.Zero(t, cursors)
		return before
	}

	t.Run("missing profile binding", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		host, seedConn, _, _ := mkHost(t, dir, localSeedOpts{}, localRole(t, "coder"))
		_, err := seedConn.ExecContext(t.Context(), "DELETE FROM batch_local_question_profiles WHERE root_id='r1'")
		require.NoError(t, err)
		assertRefused(t, host, ErrLocalAttachBinding, 0)
	})
	t.Run("wrong binding", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		host, _, _, _ := mkHost(t, dir, localSeedOpts{wrongScope: true}, localRole(t, "coder"))
		assertRefused(t, host, ErrLocalAttachBinding, 0)
	})
	t.Run("changed role", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		host, _, _, _ := mkHost(t, dir, localSeedOpts{}, localRole(t, "coder"))
		otherJSON, err := json.Marshal(localRole(t, "other"))
		require.NoError(t, err)
		_, err = host.conn.ExecContext(t.Context(),
			"UPDATE session_root_role_contracts SET contract_json = ? WHERE session_id='owner'", string(otherJSON))
		require.NoError(t, err)
		assertRefused(t, host, ErrLocalAttachRoleChanged, 0)
	})
	t.Run("live child driver", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		host, _, _, _ := mkHost(t, dir, localSeedOpts{}, localRole(t, "coder"))
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		other := sessionhosts.NewHostStore(host.conn, dir, os.Getpid(), "other")
		_, err := other.EnsureHost(ctx)
		require.NoError(t, err)
		require.NoError(t, other.ClaimSessionDriver(ctx, "child"))
		t.Cleanup(func() {
			_ = other.ReleaseSessionDriver(ctx, "child")
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer closeCancel()
			_ = other.Close(closeCtx)
		})
		assertRefused(t, host, ErrLocalAttachDriver, 0)
	})
	t.Run("unknown child driver", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		host, _, _, _ := mkHost(t, dir, localSeedOpts{}, localRole(t, "coder"))
		ghostHostDir(t, dir)
		_, err := host.conn.ExecContext(t.Context(),
			"INSERT INTO session_drivers(session_id, host_id, pid, claimed_at) VALUES ('child','ghost',1,1)")
		require.NoError(t, err)
		assertRefused(t, host, ErrLocalAttachDriver, 0)
	})
	t.Run("busy runner", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		host, _, _, _ := mkHost(t, dir, localSeedOpts{}, localRole(t, "coder"))
		payload, err := json.Marshal(map[string]any{
			"tool": "view", "tool_call_id": "call-b", "session_id": "owner",
			"input": map[string]any{"path": "x"}, "registry_id": "reg-1",
		})
		require.NoError(t, err)
		_, err = host.install.Runner.Submit(t.Context(), jobbatch.SubmitRequest{
			Root: "busy-root", Spec: jobbatch.OneItem(jobbatch.TaskSpec{Kind: batchdispatch.KindGeneric, Payload: payload}),
		})
		require.NoError(t, err)
		// The busy root's own leaf goes starting -> running asynchronously. Wait until the
		// live Runner's checkpoint records the start, so the byte comparison starts quiet;
		// the busy root's own rows are not the attach's and stay out of it.
		require.Eventually(t, func() bool {
			var kind string
			err := host.conn.QueryRowContext(t.Context(),
				"SELECT event_type FROM batch_runner_checkpoints WHERE host_id = ?", host.hostStore.HostID()).Scan(&kind)
			return err == nil && kind == "started"
		}, 10*time.Second, 5*time.Millisecond, "the busy leaf's start must be committed")
		assertRefused(t, host, ErrLocalAttachRunnerBusy, 1, "busy-root")
	})
	t.Run("no handoff row", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		host, _, _, _ := mkHost(t, dir, localSeedOpts{noHandoff: true}, localRole(t, "coder"))
		assertRefused(t, host, ErrLocalAttachNotHandedOff, 0)
	})
	t.Run("adoption row not claimed", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		host, _, _, _ := mkHost(t, dir, localSeedOpts{}, localRole(t, "coder"))
		_, err := host.conn.ExecContext(t.Context(),
			"UPDATE batch_adoptions SET state = ? WHERE root_id = 'r1'", resume.AdoptionImported)
		require.NoError(t, err)
		assertRefused(t, host, ErrLocalAttachNotHandedOff, 0)
	})
	t.Run("claimed by a live foreign host", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		host, _, _, _ := mkHost(t, dir, localSeedOpts{}, localRole(t, "coder"))
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		other := sessionhosts.NewHostStore(host.conn, dir, os.Getpid(), "other")
		otherHost, err := other.EnsureHost(ctx)
		require.NoError(t, err)
		t.Cleanup(func() {
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer closeCancel()
			_ = other.Close(closeCtx)
		})
		_, err = host.conn.ExecContext(ctx,
			"UPDATE batch_adoptions SET claim_host_id = ? WHERE root_id = 'r1'", otherHost)
		require.NoError(t, err)
		assertRefused(t, host, ErrLocalAttachNotHandedOff, 0)
	})
	t.Run("unavailable durable lock", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		host, _, _, _ := mkHost(t, dir, localSeedOpts{}, localRole(t, "coder"))
		require.NoError(t, BatchHostStore(host.cli).SimulateCrashForTest())
		require.NoError(t, os.RemoveAll(filepath.Join(dir, "hosts")))
		require.NoError(t, os.WriteFile(filepath.Join(dir, "hosts"), []byte("block"), 0o644))
		assertRefused(t, host, ErrLocalAttachLock, 0)
	})
}

// ---- F. child claim failure releases the generation ------------------------------

func TestLocalAttachChildClaimFailureReleasesGeneration(t *testing.T) {
	dir := t.TempDir()
	seedConn := openSeedDB(t, dir)
	host := newLocalHost(t, dir, "owner", "reg-1")
	role := localRole(t, "coder")
	seedLocalParkedRoot(t, dir, seedConn, "owner", "child", "r1", "host-old", "runner-old", "", role, localSeedOpts{})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var other *sessionhosts.HostStore
	var hookErr error
	var once sync.Once
	restore := setLocalAttachTestHook(DataDirectory(host.cli), "r1", func(string) error {
		once.Do(func() {
			other = sessionhosts.NewHostStore(host.conn, dir, os.Getpid(), "other")
			_, hookErr = other.EnsureHost(ctx)
			if hookErr != nil {
				return
			}
			hookErr = other.ClaimSessionDriver(ctx, "child")
		})
		return nil
	})
	_, err := AttachLocalRoot(t.Context(), host.cli, "owner", "r1")
	restore()
	require.ErrorIs(t, err, ErrLocalAttachDriver)
	require.NoError(t, hookErr)
	claim, epoch := localAdoptionRow(t, host.conn, "r1")
	require.Equal(t, resume.PortableOwner, claim)
	require.Equal(t, int64(2), epoch)
	var rows int
	require.NoError(t, host.conn.QueryRowContext(t.Context(),
		"SELECT count(*) FROM session_drivers WHERE host_id = ?", host.hostStore.HostID()).Scan(&rows))
	require.Zero(t, rows)
	require.NoError(t, host.conn.QueryRowContext(t.Context(),
		"SELECT count(*) FROM batch_adopt_park_cursors WHERE root_id='r1'").Scan(&rows))
	require.Zero(t, rows)
	requireUnclaimed(t, host, "r1")
	require.Zero(t, host.exec.starts.Load())

	// Retry on a NEW host once the injected foreign driver is gone.
	require.NoError(t, other.ReleaseSessionDriver(ctx, "child"))
	require.NoError(t, other.Close(ctx))
	host2 := newLocalHost(t, dir, "owner", "reg-1")
	attached, err := AttachLocalRoot(t.Context(), host2.cli, "owner", "r1")
	require.NoError(t, err)
	require.Equal(t, "child", attached.Scope.LiveLeaves[0].ChildSessionID)
	require.Equal(t, "child", attached.Scope.ChildSessions[0])
	leaf := attached.Scope.LiveLeaves[0]
	_, pverdict := host2.install.ParkResumeRegistry().Probe("owner", "r1", leaf.NodeID, leaf.QuestionToken, 1, "child", 7, 1)
	require.Equal(t, childagent.ProbeReady, pverdict)
	require.Equal(t, "owner", host2.install.CLIOwner(jobbatch.ID("r1")))
	again, err := AttachLocalRoot(t.Context(), host2.cli, "owner", "r1")
	require.NoError(t, err)
	require.Same(t, attached, again)
	requireDriverRows(t, host2.conn, "child", host2.hostStore.HostID())
}

// ---- G. requirement refusal and the ambient fence ----------------------------

func TestLocalAttachRequirementRefusalAndAmbient(t *testing.T) {
	dir := t.TempDir()
	seedConn := openSeedDB(t, dir)
	role := localRole(t, "coder")
	seedLocalParkedRoot(t, dir, seedConn, "owner", "child", "r1", "host-old", "runner-old", "", role, localSeedOpts{})
	host := newLocalHost(t, dir, "owner", "reg-1")
	sessions := coresession.NewService(db.New(seedConn), seedConn).(coresession.SessionExecutionRequirementStore)
	require.NoError(t, sessions.StoreSessionExecutionRequirement(t.Context(), "owner",
		coresession.SessionExecutionRequirement{BindingID: "missing-binding"}))
	t.Setenv("OPENAI_API_KEY", "ambient-key")
	t.Setenv("RUSH_DISK_PROVIDER", "ambient-disk")

	before := localDumpStore(t, host.conn)
	_, err := AttachLocalRoot(t.Context(), host.cli, "owner", "r1")
	require.ErrorIs(t, err, ErrLocalAttachRequirement)
	require.Equal(t, before, localDumpStore(t, host.conn), "refusal wrote NOTHING")
	requireUnclaimed(t, host, "r1")
	require.Zero(t, host.exec.starts.Load())
	var cursors int
	require.NoError(t, host.conn.QueryRowContext(t.Context(),
		"SELECT count(*) FROM batch_adopt_park_cursors WHERE root_id='r1'").Scan(&cursors))
	require.Zero(t, cursors)

	// Positive: a requirement naming a binding registered on THIS host.
	valid := registerStubBinding(t, host)
	require.NoError(t, sessions.StoreSessionExecutionRequirement(t.Context(), "owner",
		coresession.SessionExecutionRequirement{BindingID: valid}))
	attached, err := AttachLocalRoot(t.Context(), host.cli, "owner", "r1")
	require.NoError(t, err)
	require.NotNil(t, attached.Scope.ProviderRequirement)
	require.Equal(t, valid, attached.Scope.ProviderRequirement.BindingID, "the stored binding wins, never the ambient provider")
	require.Equal(t, []string{valid}, attached.Scope.DiskBindings)
}

// ---- H. canceled caller after the root claim ------------------------------------

// TestLocalAttachCanceledAfterClaimReleasesAndRetries pins two post-claim
// failure paths. "after_root_claim": the context dies right after the claim, so
// BeginTx for the cursor transaction fails and returns a nil *sql.Tx; an
// unguarded Rollback on it panics. "after_cursors": a failure after the cursors
// were written, with a dead context: the compensation must still run, so the
// claim is handed back, the cursors are gone and a rightful retry attaches.
// Revert-check: drop the tx!=nil guard (panic) or compensate on the caller's
// context (claim stays on this host, retry is refused).
func TestLocalAttachCanceledAfterClaimReleasesAndRetries(t *testing.T) {
	for _, stage := range []string{"after_root_claim", "after_cursors"} {
		t.Run(stage, func(t *testing.T) {
			dir := t.TempDir()
			seedConn := openSeedDB(t, dir)
			host := newLocalHost(t, dir, "owner", "reg-1")
			role := localRole(t, "coder")
			root := "rc-" + stage
			seedLocalParkedRoot(t, dir, seedConn, "owner", "child", root, "host-old", "runner-old", "", role, localSeedOpts{})

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			restore := setLocalAttachTestHook(DataDirectory(host.cli), root, func(s string) error {
				if s != stage {
					return nil
				}
				cancel()
				if stage == "after_cursors" {
					return errors.New("injected failure after the cursors")
				}
				return nil
			})
			_, err := AttachLocalRoot(ctx, host.cli, "owner", root)
			restore()
			require.Error(t, err, "a canceled attach is refused, not a panic")

			claim, _ := localAdoptionRow(t, host.conn, root)
			require.Equal(t, resume.PortableOwner, claim, "the claim is handed back despite the dead context")
			var cursors, drivers int
			require.NoError(t, host.conn.QueryRowContext(t.Context(),
				"SELECT count(*) FROM batch_adopt_park_cursors WHERE root_id = ?", root).Scan(&cursors))
			require.Zero(t, cursors, "this generation's cursors are removed")
			require.NoError(t, host.conn.QueryRowContext(t.Context(),
				"SELECT count(*) FROM session_drivers WHERE session_id = 'child'").Scan(&drivers))
			require.Zero(t, drivers)
			requireUnclaimed(t, host, root)

			attached, err := AttachLocalRoot(t.Context(), host.cli, "owner", root)
			require.NoError(t, err, "a rightful retry on the same host attaches")
			require.Equal(t, host.hostStore.HostID(), attached.Host)
			require.Zero(t, host.exec.starts.Load())
		})
	}
}

// A process that cannot rebuild the stored toolset refuses before any write,
// so the root stays handed off for a process that can.
func TestLocalAttachUnavailableToolsetKeepsHandoff(t *testing.T) {
	dir := t.TempDir()
	seedConn := openSeedDB(t, dir)
	host := newLocalHost(t, dir, "owner", "another-registry")
	seedLocalParkedRoot(t, dir, seedConn, "owner", "child", "r1", "host-old", "runner-old", "", localRole(t, "coder"), localSeedOpts{})
	before, beforeEpoch := localAdoptionRow(t, host.conn, "r1")
	require.Equal(t, resume.PortableOwner, before)
	_, err := AttachLocalRoot(t.Context(), host.cli, "owner", "r1")
	require.ErrorIs(t, err, ErrLocalAttachTools)
	var refusal *ResumeRefusal
	require.ErrorAs(t, resumeAttachRefusal(t.Context(), host.conn, "r1", err), &refusal)
	require.Equal(t, CapsReasonBindingsUnavailable, refusal.Reason)
	after, afterEpoch := localAdoptionRow(t, host.conn, "r1")
	require.Equal(t, before, after)
	require.Equal(t, beforeEpoch, afterEpoch)
	requireUnclaimed(t, host, "r1")
	require.Zero(t, host.exec.starts.Load())
}
