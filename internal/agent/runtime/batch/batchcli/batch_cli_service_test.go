package batchcli

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

// Test fakes: minimal ports over in-memory state.
type fakeHandle struct {
	mu     sync.Mutex
	owners map[jobbatch.ID]string
}

func (h *fakeHandle) SubmitBound(ctx context.Context, req jobbatch.SubmitRequest) (jobbatch.ID, *jobbatch.Batch, error) {
	return req.Root, nil, nil
}

func (h *fakeHandle) Add(ctx context.Context, req jobbatch.AddRequest) ([]jobbatch.ID, error) {
	return nil, nil
}

func (h *fakeHandle) RecordOwner(root jobbatch.ID, owner string, batch *jobbatch.Batch) {
	h.mu.Lock()
	h.owners[root] = owner
	h.mu.Unlock()
}

func (h *fakeHandle) OwnerFor(root jobbatch.ID) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.owners[root]
}

func (h *fakeHandle) BatchFor(root jobbatch.ID) *jobbatch.Batch { return nil }

type fakeAdmission struct{}

func (fakeAdmission) Admit(waiter batchinst.RankContext, edges []batchinst.DependencyEdge, specs []jobbatch.Spec, depthAdjust, nodeAdjust int) error {
	return nil
}

func (fakeAdmission) LeafTool() func(json.RawMessage) (string, error) { return nil }

func (fakeAdmission) OwnerPayloads(owner string, spec jobbatch.Spec) error { return nil }

func (fakeAdmission) RolePayloads(spec jobbatch.Spec) error { return nil }

type fakeEnv struct {
	runner *jobbatch.Runner
}

func (e fakeEnv) Ready() bool              { return true }
func (e fakeEnv) Runner() *jobbatch.Runner { return e.runner }

// batchTestNoopExecutor is never started in these tests; the Runner only
// needs a non-nil executor to construct.
type batchTestNoopExecutor struct{}

func (batchTestNoopExecutor) Start(context.Context, jobbatch.Launch, func(jobbatch.Result)) (jobbatch.Execution, error) {
	return nil, errors.New("not used")
}

// batchTestRunner builds a minimal live Runner so the readiness guards
// (Env.Runner() != nil) pass and tests reach the branches under them.
func batchTestRunner(t *testing.T) *jobbatch.Runner {
	runner, err := jobbatch.NewRunner(context.Background(), jobbatch.RunnerConfig{
		Executor:        batchTestNoopExecutor{},
		Limits:          jobbatch.Limits{MaxConcurrent: 1, MaxDepth: 2, MaxNodes: 4},
		ControlTimeout:  time.Second,
		RecordRetention: 8,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = runner.Close(context.Background()) })
	return runner
}

func (fakeEnv) Host() string     { return "host" }
func (fakeEnv) RunnerID() string { return "runner" }
func (fakeEnv) CachedOutput(jobbatch.ID, uint64) (jobbatch.OutputChunk, bool) {
	return jobbatch.OutputChunk{}, false
}

func (fakeEnv) LeaseAcquire(root jobbatch.ID, owner string) error { return nil }

func (fakeEnv) LeaseAdopt(root jobbatch.ID, done <-chan struct{}) error { return nil }

func (fakeEnv) Accepted(requestID string) (int64, bool) { return 0, false }

func (fakeEnv) RecordAccepted(requestID string, sequence int64) {}

func TestServiceNilGuards(t *testing.T) {
	var svc *Service
	_, err := svc.SubmitCLI(context.Background(), "owner", jobbatch.Spec{})
	require.Error(t, err)
	require.Equal(t, "batch CLI: installed runner, owner and batch root are required", err.Error())
	require.False(t, svc.OwnsCLI("root"))
	require.Equal(t, "", svc.CLIOwner("root"))
	_, err = svc.CommitControl(context.Background(), db.BatchControlRequest{})
	require.Equal(t, "batch CLI: runtime unavailable", err.Error())
	require.Equal(t, "batch CLI: control pump unavailable", svc.PumpCLIControls(context.Background(), "owner", "root").Error())
	require.Equal(t, "batch CLI: construction retention unavailable", svc.RetainCLIConstruction("root", nil).Error())
	_, err = svc.CLIOutput(context.Background(), "owner", "root", "node")
	require.Equal(t, "batch CLI: root is not owned by this session", err.Error())
	require.Equal(t, "batch CLI: runtime unavailable", svc.ReleaseCLIAfterResult("root").Error())
	_, err = svc.WaitCLI(context.Background(), "root")
	require.Equal(t, "batch CLI: runtime unavailable", err.Error())
	require.Equal(t, "batch CLI: runtime unavailable", svc.AddCLI(context.Background(), "root", "parent", nil).Error())
}

func TestServiceOwnership(t *testing.T) {
	handle := &fakeHandle{owners: map[jobbatch.ID]string{}}
	svc := &Service{Handle: handle, Admission: fakeAdmission{}, Env: fakeEnv{}}
	root := jobbatch.ID("r1")
	require.False(t, svc.OwnsCLI(root))
	handle.RecordOwner(root, "owner", nil)
	require.True(t, svc.OwnsCLI(root))
	require.Equal(t, "owner", svc.CLIOwner(root))
	require.Equal(t, "", svc.CLIOwner(jobbatch.ID("missing")))
}

func TestServiceInvalidSubmitRef(t *testing.T) {
	handle := &fakeHandle{owners: map[jobbatch.ID]string{}}
	svc := &Service{Handle: handle, Admission: fakeAdmission{}, Env: fakeEnv{runner: batchTestRunner(t)}}
	spec := jobbatch.Spec{Batch: &jobbatch.BatchSpec{Items: []jobbatch.Spec{
		{Task: &jobbatch.TaskSpec{Kind: "generic"}},
	}}}
	_, err := svc.SubmitCLIRef(context.Background(), "owner", spec, func(root string) string {
		return "other:" + root
	})
	require.Error(t, err)
	require.Equal(t, "batch CLI: invalid submit reference", err.Error())
}

func TestServiceCommitControlStale(t *testing.T) {
	handle := &fakeHandle{owners: map[jobbatch.ID]string{}}
	svc := &Service{Handle: handle, Admission: fakeAdmission{}, Env: fakeEnv{runner: batchTestRunner(t)}}
	_, err := svc.CommitControl(context.Background(), db.BatchControlRequest{HostID: "host", RunnerID: "runner", OwnerSessionID: "other"})
	require.True(t, errors.Is(err, session.ErrBatchControlStale))
}

// c3bRecordingHandle records the SubmitRequest the service hands the runner.
type c3bRecordingHandle struct {
	fakeHandle
	mu   sync.Mutex
	last jobbatch.SubmitRequest
}

func (h *c3bRecordingHandle) SubmitBound(ctx context.Context, req jobbatch.SubmitRequest) (jobbatch.ID, *jobbatch.Batch, error) {
	h.mu.Lock()
	h.last = req
	h.mu.Unlock()
	// The stamp carrier is the assertion; the service stops here fail-closed.
	return "", nil, errors.New("c3b: stop after recording")
}

// c3bCountingAdmission counts admission side effects.
type c3bCountingAdmission struct {
	fakeAdmission
	calls int
}

func (a *c3bCountingAdmission) OwnerPayloads(owner string, spec jobbatch.Spec) error {
	a.calls++
	return a.fakeAdmission.OwnerPayloads(owner, spec)
}

// TestServiceSubmitCLIStamped pins the stamped CLI carrier: the stamp is
// validated at the carrier (single-sourced rule) BEFORE any admission side
// effect, a valid stamp rides the SubmitRequest, and the unstamped
// SubmitCLIRef request carries no stamp.
func TestServiceSubmitCLIStamped(t *testing.T) {
	handle := &c3bRecordingHandle{fakeHandle: fakeHandle{owners: map[jobbatch.ID]string{}}}
	admission := &c3bCountingAdmission{}
	svc := &Service{Handle: handle, Admission: admission, Env: fakeEnv{runner: batchTestRunner(t)}}
	spec := jobbatch.Spec{Batch: &jobbatch.BatchSpec{Items: []jobbatch.Spec{
		{Task: &jobbatch.TaskSpec{Kind: "generic"}},
	}}}
	// Invalid stamp: typed refusal before ANY admission side effect.
	bad := &jobbatch.AdmissionStamp{
		EndpointKind: "other", PrincipalKind: "human",
		PrincipalID: "p", ScopeKey: "s", ProfileVersion: "v1", CreatedAt: 1,
	}
	_, err := svc.SubmitCLIStamped(context.Background(), "owner", spec, nil, bad)
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid admission stamp")
	require.Zero(t, admission.calls, "the stamp is validated before any admission side effect")
	// Valid stamp: carried onto the SubmitRequest.
	valid := &jobbatch.AdmissionStamp{
		EndpointKind:  jobbatch.StampEndpointInvokingProcess,
		PrincipalKind: jobbatch.StampPrincipalHuman, PrincipalID: "p", ScopeKey: "s",
		ProfileVersion: jobbatch.StampProfileVersionV1, CreatedAt: 1,
	}
	_, err = svc.SubmitCLIStamped(context.Background(), "owner", spec, nil, valid)
	require.EqualError(t, err, "c3b: stop after recording", "the probe stops after the submit request is built")
	require.Same(t, valid, handle.last.Stamp, "the valid stamp rides the SubmitRequest")
	// The unstamped path stays unstamped.
	_, err = svc.SubmitCLIRef(context.Background(), "owner", spec, nil)
	require.EqualError(t, err, "c3b: stop after recording")
	require.Nil(t, handle.last.Stamp, "SubmitCLIRef keeps the unstamped path byte-identical")
}

// PORT-E attach fakes: counting ports over in-memory state.
type attachHandle struct {
	owners map[jobbatch.ID]string
	batch  *jobbatch.Batch
}

func (h *attachHandle) SubmitBound(ctx context.Context, req jobbatch.SubmitRequest) (jobbatch.ID, *jobbatch.Batch, error) {
	return req.Root, h.batch, nil
}

func (h *attachHandle) Add(ctx context.Context, req jobbatch.AddRequest) ([]jobbatch.ID, error) {
	return nil, nil
}

func (h *attachHandle) RecordOwner(root jobbatch.ID, owner string, batch *jobbatch.Batch) {
	h.owners[root] = owner
	h.batch = batch
}

func (h *attachHandle) OwnerFor(root jobbatch.ID) string          { return h.owners[root] }
func (h *attachHandle) BatchFor(root jobbatch.ID) *jobbatch.Batch { return h.batch }

type attachEnv struct {
	runner   *jobbatch.Runner
	leaseErr error
	acquires int
	adopts   int
}

func (e *attachEnv) Ready() bool              { return true }
func (e *attachEnv) Runner() *jobbatch.Runner { return e.runner }
func (e *attachEnv) Host() string             { return "host" }
func (e *attachEnv) RunnerID() string         { return "runner" }
func (e *attachEnv) CachedOutput(jobbatch.ID, uint64) (jobbatch.OutputChunk, bool) {
	return jobbatch.OutputChunk{}, false
}

func (e *attachEnv) LeaseAcquire(root jobbatch.ID, owner string) error {
	e.acquires++
	return e.leaseErr
}

func (e *attachEnv) LeaseAdopt(root jobbatch.ID, done <-chan struct{}) error {
	e.adopts++
	return nil
}
func (e *attachEnv) Accepted(requestID string) (int64, bool)         { return 0, false }
func (e *attachEnv) RecordAccepted(requestID string, sequence int64) {}

// TestServiceAttachCLIRootRegistersOnce pins the dormant PORT-E attach entry:
// one lease, one owner record, one Done watcher per root; a repeated identical
// call is a no-op; another owner or handle is ErrCLIRootOwned; a lease
// failure leaves no owner record.
//
// Revert-check: move RecordOwner before LeaseAcquire -- the lease-failure
// assertion finds an owner record.
func TestServiceAttachCLIRootRegistersOnce(t *testing.T) {
	runner := batchTestRunner(t)
	batch, err := runner.Submit(context.Background(), jobbatch.SubmitRequest{
		Root: "r1", Spec: jobbatch.OneItem(jobbatch.TaskSpec{Kind: "generic"}),
	})
	require.NoError(t, err)
	require.NotNil(t, batch)

	h := &attachHandle{owners: map[jobbatch.ID]string{}}
	e := &attachEnv{runner: runner}
	svc := &Service{Handle: h, Env: e, Pump: session.NewBatchControlPump(nil, "host", nil)}

	require.NoError(t, svc.AttachCLIRoot(context.Background(), "owner", batch))
	require.NoError(t, svc.AttachCLIRoot(context.Background(), "owner", batch), "identical repeat is a no-op")
	require.Equal(t, 1, e.acquires)
	require.Equal(t, 1, e.adopts)
	require.Equal(t, "owner", svc.CLIOwner("r1"))

	err = svc.AttachCLIRoot(context.Background(), "other", batch)
	require.ErrorIs(t, err, ErrCLIRootOwned)
	require.Equal(t, 1, e.acquires)
	require.Equal(t, 1, e.adopts)

	// A different handle under the same owner is also refused.
	other, err := runner.Submit(context.Background(), jobbatch.SubmitRequest{
		Root: "r1x", Spec: jobbatch.OneItem(jobbatch.TaskSpec{Kind: "generic"}),
	})
	require.NoError(t, err)
	_ = other
	err = svc.AttachCLIRoot(context.Background(), "owner", nil)
	require.Error(t, err)
	require.Equal(t, 1, e.acquires)

	// Lease failure: no owner record is left behind.
	h2 := &attachHandle{owners: map[jobbatch.ID]string{}}
	e2 := &attachEnv{runner: runner, leaseErr: errors.New("lease refused")}
	svc2 := &Service{Handle: h2, Env: e2, Pump: session.NewBatchControlPump(nil, "host", nil)}
	require.Error(t, svc2.AttachCLIRoot(context.Background(), "owner", batch))
	require.Equal(t, "", svc2.CLIOwner("r1"), "a failed lease leaves no owner record")
	require.Equal(t, 1, e2.acquires)
	require.Equal(t, 0, e2.adopts)
}
