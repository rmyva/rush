package agent

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"

	"charm.land/fantasy"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchcore"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/batchdispatch"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst/installwire"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// installFakeExecutor completes every launch with a full envelope.
type installFakeExecutor struct{ content string }

func (e installFakeExecutor) Start(_ context.Context, _ jobbatch.Launch, report func(jobbatch.Result)) (jobbatch.Execution, error) {
	report(jobbatch.Result{State: jobbatch.StateCompleted, Details: batchdispatch.Envelope(fantasy.NewTextResponse(e.content))})
	return installFakeExecution{}, nil
}

type installFakeExecution struct{}

func (installFakeExecution) Stop(context.Context) error { return nil }

// gatingInstallExecutor keeps the one-item batch LIVE (the node stays
// running, so the reserved root stays a live batch root) until the test
// releases it — the same gating pattern as gatingLeaf. Without it the
// instant completion settles the root asynchronously and the fence probes
// race the settlement: once the root is Final, GetLiveBatchRoot returns no
// rows and every probe legitimately reports attached=false, err=nil.
type gatingInstallExecutor struct {
	release chan struct{}
	started chan struct{}
	once    sync.Once
	content string
}

type gatingInstallExecution struct{ content string }

func (e gatingInstallExecution) Stop(context.Context) error { return nil }
func (e gatingInstallExecution) ReadOutput(context.Context, uint64) (jobbatch.OutputChunk, error) {
	return jobbatch.OutputChunk{Data: []byte(e.content), Next: uint64(len(e.content)), EOF: true}, nil
}

func newGatingInstallExecutor(content string) *gatingInstallExecutor {
	return &gatingInstallExecutor{release: make(chan struct{}), content: content}
}

func (e *gatingInstallExecutor) Start(ctx context.Context, _ jobbatch.Launch, report func(jobbatch.Result)) (jobbatch.Execution, error) {
	if e.started != nil {
		e.started <- struct{}{}
	}
	select {
	case <-e.release:
	case <-ctx.Done():
		return gatingInstallExecution{}, ctx.Err()
	}
	report(jobbatch.Result{State: jobbatch.StateCompleted, Details: batchdispatch.Envelope(fantasy.NewTextResponse(e.content))})
	return gatingInstallExecution{content: e.content}, nil
}

func (e *gatingInstallExecutor) letGo() { e.once.Do(func() { close(e.release) }) }

// newTestBatchStore builds a BatchStore on a fresh temp SQLite database with
// foreign keys off, matching the isolated fixture convention.
func newTestBatchStore(t *testing.T) (*session.BatchStore, *sql.DB, context.Context) {
	t.Helper()
	dataDir := t.TempDir()
	ctx := context.Background()
	conn, err := db.Connect(ctx, dataDir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Release(dataDir)) })
	_, err = conn.ExecContext(ctx, `PRAGMA foreign_keys = OFF`)
	require.NoError(t, err)
	return session.NewBatchStore(conn), conn, ctx
}

func installTestDeps(t *testing.T, store *session.BatchStore, conn *sql.DB, content string) BatchInstallDeps {
	t.Helper()
	profile, err := NewBatchProfile(BatchProfileCaps{IO: 4, CLIDriver: 4, AgentDriver: 4, Default: 4, Global: 16})
	require.NoError(t, err)
	return BatchInstallDeps{
		Host: "host", RunnerID: "runner-1", Owner: "owner",
		Profile: profile, Registries: NewBatchLeafRegistryStore(),
		DiskBindings: NewDiskProviderRegistry(),
		Store:        store, Messages: message.NewService(db.New(conn)),
		Executor: installFakeExecutor{content: content}, DonePoll: time.Millisecond,
		// R11F round-2 (P1-7 item 6): jobbatch.NewRunner fails closed on zero
		// budgets AND on zero limits (engine.go validate), so every adapter
		// test needs positive limits and budgets or it aborts before its
		// assertions.
		Limits:        jobbatch.Limits{MaxConcurrent: 8, MaxDepth: 8, MaxNodes: 64},
		CommitTimeout: testHookTimeout, ControlTimeout: testHookTimeout, RecordRetention: 64,
	}
}

func installOneItemSpec(t *testing.T, content string) jobbatch.Spec {
	// The content rides in the canonical input so two specs with different
	// contents carry different hashes (the mismatch probes rely on that).
	payload, err := json.Marshal(batchLeafPayload{Tool: "view", ToolCallID: "call-1", SessionID: "owner", Input: json.RawMessage(`{"path":"` + content + `"}`), RegistryID: "reg-1"})
	require.NoError(t, err)
	return jobbatch.Spec{Task: &jobbatch.TaskSpec{Kind: batchdispatch.KindGeneric, Payload: payload}}
}

func installSubmit(t *testing.T, install *BatchInstall, spec jobbatch.Spec) jobbatch.ID {
	return installSubmitAs(t, install, spec, "call-1")
}

func installSubmitAs(t *testing.T, install *BatchInstall, spec jobbatch.Spec, ref string) jobbatch.ID {
	t.Helper()
	root := jobbatch.ID(uuid.NewString())
	got, err := install.RunnerHandle.Submit(context.Background(), jobbatch.SubmitRequest{Root: root, Spec: spec, Ref: ref})
	require.NoError(t, err)
	require.Equal(t, root, got, "runner root equals requested root")
	return root
}

// installRunnerForTest installs the real Runner and registers its cleanup:
// the checked Close drains the Runner; Stop alone does not.
func installRunnerForTest(t *testing.T, ctx context.Context, deps BatchInstallDeps) *BatchInstall {
	t.Helper()
	install, err := InstallBatchRuntime(ctx, deps)
	require.NoError(t, err)
	if install.Runner != nil {
		t.Cleanup(func() {
			closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			require.NoError(t, install.Runner.Close(closeCtx))
		})
	}
	return install
}

func TestBatchRunnerAdapterPreservesExplicitNestedBatch(t *testing.T) {
	t.Parallel()
	store, conn, ctx := newTestBatchStore(t)
	install := installRunnerForTest(t, ctx, installTestDeps(t, store, conn, "ok"))
	explicit := jobbatch.Spec{Batch: &jobbatch.BatchSpec{
		Mode: jobbatch.ModeParallel, Notify: jobbatch.NotifyEach, MaxParallel: 3,
		Items: []jobbatch.Spec{{Batch: &jobbatch.BatchSpec{
			Mode: jobbatch.ModeSequential, MaxParallel: 1,
			Items: []jobbatch.Spec{installOneItemSpec(t, "")},
		}}},
	}}
	root := installSubmit(t, install, explicit)
	view, err := install.RunnerHandle.Snapshot(ctx, root)
	require.NoError(t, err)
	require.Equal(t, jobbatch.ModeParallel, view.Node.Mode)
	require.Equal(t, jobbatch.NotifyEach, view.Node.Notify)
	require.Equal(t, 3, view.Node.MaxParallel)
	require.Len(t, view.Descendants, 2)
	require.Equal(t, jobbatch.KindBatch, view.Descendants[0].Kind)
	require.Equal(t, jobbatch.ModeSequential, view.Descendants[0].Mode)
	require.Equal(t, 1, view.Descendants[0].MaxParallel)
}

func TestBatchRunnerAdapterRejectsMalformedSpecShapes(t *testing.T) {
	t.Parallel()
	store, conn, ctx := newTestBatchStore(t)
	install := installRunnerForTest(t, ctx, installTestDeps(t, store, conn, "ok"))
	for _, spec := range []jobbatch.Spec{
		{},
		{Task: &jobbatch.TaskSpec{Kind: batchdispatch.KindGeneric}, Batch: &jobbatch.BatchSpec{Mode: jobbatch.ModeParallel}},
	} {
		_, err := install.RunnerHandle.Submit(ctx, jobbatch.SubmitRequest{Root: jobbatch.ID(uuid.NewString()), Spec: spec})
		require.ErrorIs(t, err, jobbatch.ErrInvalidSpec)
	}
}

func TestBatchRunnerAdapterSubmitsOneItemAndSettles(t *testing.T) {
	t.Parallel()
	store, conn, ctx := newTestBatchStore(t)
	install := installRunnerForTest(t, ctx, installTestDeps(t, store, conn, "ok"))
	spec := installOneItemSpec(t, "")
	root := installSubmit(t, install, spec)
	require.NotNil(t, install.RunnerHandle.batchFor(root), "the started root is registered")
	view, err := install.RunnerHandle.Snapshot(ctx, root)
	require.NoError(t, err)
	rootView, err := install.RunnerHandle.View(ctx, root)
	require.NoError(t, err)
	require.Equal(t, jobbatch.KindBatch, rootView.Kind, "ordinary one-item root is a batch node, distinct from root notices")
	require.Equal(t, jobbatch.NotifyAll, rootView.Notify, "direct task submissions use a NotifyAll root batch")
	require.Len(t, view.Descendants, 1)
	require.Equal(t, jobbatch.KindTask, view.Descendants[0].Kind)
	storeView, err := store.Read(ctx, "owner", string(root))
	require.NoError(t, err)
	require.Len(t, storeView.Nodes, 2)
	var gotPayload batchLeafPayload
	require.True(t, storeView.Nodes[1].TaskPayload.Valid)
	require.NoError(t, json.Unmarshal([]byte(storeView.Nodes[1].TaskPayload.String), &gotPayload))
	var wantPayload batchLeafPayload
	require.NoError(t, json.Unmarshal(spec.Task.Payload, &wantPayload))
	require.Equal(t, wantPayload, gotPayload, "task payload is preserved in the wrapped root")
	resp, ok, err := install.Done.AwaitDone(ctx, "owner", root)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "ok", resp.Content)
	require.False(t, resp.IsError)
}

// A probe whose hash is the canonical one-item TASK spec hash attaches to the
// live root the engine Submit reserved via the commit hook.
func TestBatchAttachAdapterProbesLiveRootWithFences(t *testing.T) {
	t.Parallel()
	store, conn, ctx := newTestBatchStore(t)
	deps := installTestDeps(t, store, conn, "ok")
	// A GATED executor keeps the root genuinely live while every probe runs:
	// the engine settles the root asynchronously with the instant fake, so
	// the fence probes below would otherwise race the settlement and read
	// no live root at all (GetLiveBatchRoot: attached=false, err=nil).
	gate := newGatingInstallExecutor("ok")
	deps.Executor = gate
	install := installRunnerForTest(t, ctx, deps)
	// Registered AFTER the Close cleanup, so LIFO runs letGo first and the
	// gate is released before the Runner closes.
	t.Cleanup(gate.letGo)
	spec := installOneItemSpec(t, "")
	// These exact bytes are the SHA-256 preimages; each digest below was computed
	// with an independent hashlib run over the literal bytes, not by Go code.
	const identicalPreimage = `{"task":{"kind":"generic","payload":{"tool":"view","tool_call_id":"call-1","session_id":"owner","input":{"path":""},"registry_id":"reg-1"}}}`
	rawSpec, err := json.Marshal(spec)
	require.NoError(t, err)
	require.Equal(t, identicalPreimage, string(rawSpec))
	const identicalHash = "c40fc5441479290c80aba74dbaf4ba6bb674153efde0c38283bd9735b4eab23e"
	root := installSubmit(t, install, spec)
	got, attached, err := install.Attach.ProbeLive(ctx, batchcore.AttachProbe{Owner: "owner", Host: "host", RunnerID: "runner-1", ToolCallID: "call-1", InputHash: identicalHash})
	require.NoError(t, err)
	require.True(t, attached, "the exact preimage hash attaches to the live root")
	require.Equal(t, root, got)
	mismatchSpec := installOneItemSpec(t, "other")
	const mismatchPreimage = `{"task":{"kind":"generic","payload":{"tool":"view","tool_call_id":"call-1","session_id":"owner","input":{"path":"other"},"registry_id":"reg-1"}}}`
	mismatchRaw, err := json.Marshal(mismatchSpec)
	require.NoError(t, err)
	require.Equal(t, mismatchPreimage, string(mismatchRaw))
	const mismatchHash = "07f223b7db73d55d26c3915c3803479474f440ca5e967ae90522f9f6a4f70f52"
	for name, tc := range map[string]struct {
		probe batchcore.AttachProbe
		want  error
	}{
		"hash mismatch":   {probe: batchcore.AttachProbe{Owner: "owner", Host: "host", RunnerID: "runner-1", ToolCallID: "call-1", InputHash: mismatchHash}, want: session.ErrBatchInputMismatch},
		"foreign host":    {probe: batchcore.AttachProbe{Owner: "owner", Host: "elsewhere", RunnerID: "runner-1", ToolCallID: "call-1", InputHash: identicalHash}, want: session.ErrBatchForeignLiveHost},
		"runner mismatch": {probe: batchcore.AttachProbe{Owner: "owner", Host: "host", RunnerID: "runner-2", ToolCallID: "call-1", InputHash: identicalHash}, want: session.ErrBatchRunnerMismatch},
	} {
		_, attached, err := install.Attach.ProbeLive(ctx, tc.probe)
		require.Error(t, err, name+": mismatch is an error, not a resubmission")
		require.ErrorIs(t, err, tc.want, name)
		require.False(t, attached, name)
	}
	// Release the gate: the root settles cleanly and the runner closes
	// without leaving engine goroutines behind.
	gate.letGo()
	_, ok, err := install.Done.AwaitDone(ctx, "owner", root)
	require.NoError(t, err)
	require.True(t, ok)
}

// LoadDone reads a persisted completion without waiting; a settled row
// without envelope details is projected from its stored summary, never
// invented.
func TestBatchStoreDoneSourceLoadDoneProjection(t *testing.T) {
	t.Parallel()
	store, conn, ctx := newTestBatchStore(t)
	install := installRunnerForTest(t, ctx, installTestDeps(t, store, conn, "ok"))
	// Unsettled/unknown root: no completion is reported (a missing root row
	// maps to ok=false, never sql.ErrNoRows — see
	// BatchDeliveryOneItemCompletion in internal/session/batch_adapters.go).
	_, ok, err := install.Done.LoadDone(ctx, "owner", "root-none")
	require.NoError(t, err)
	require.False(t, ok)
	root := installSubmit(t, install, installOneItemSpec(t, ""))
	// Submit acknowledgement does not await settlement (the runner applies
	// EventSettled asynchronously), so wait for the REAL completion first —
	// only then can LoadDone find the persisted envelope.
	resp, ok, err := install.Done.AwaitDone(ctx, "owner", root)
	require.NoError(t, err)
	require.True(t, ok)
	got, ok, err := install.Done.LoadDone(ctx, "owner", root)
	require.NoError(t, err)
	require.True(t, ok, "settled root reports its envelope")
	require.Equal(t, resp, got, "LoadDone projects the same settled envelope")
}

func TestBatchStoreDoneSourceForeignRootWaitsDurably(t *testing.T) {
	t.Parallel()
	store, conn, ctx := newTestBatchStore(t)
	install := installRunnerForTest(t, ctx, installTestDeps(t, store, conn, "ok"))
	pollCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, ok, err := install.Done.AwaitDone(pollCtx, "owner", "root-foreign")
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, ok)
	}()
	// The poll cadence keeps the wait alive until the caller goes away.
	select {
	case <-done:
		cancel()
		require.FailNow(t, "foreign root must wait durably")
	case <-time.After(50 * time.Millisecond):
	}
	cancel()
	<-done
}

// Each election commits exactly once: an unannounced settled root elects its
// inline completion; a started ack elects the started history. The two
// elections exclude each other (inline requires an unannounced root), so
// they run on separate roots.
func TestBatchStoreElectorCASExactlyOneWinner(t *testing.T) {
	t.Parallel()
	store, conn, ctx := newTestBatchStore(t)
	install := installRunnerForTest(t, ctx, installTestDeps(t, store, conn, "ok"))
	// Distinct call identities (Ref and InputHash) for the two submissions:
	// the first root may still be live during the second Submit's
	// reservation, and a duplicated identity would conflict with the second
	// requested engine root instead of electing a fresh one.
	root := installSubmitAs(t, install, installOneItemSpec(t, "started"), "call-started")
	won, err := install.Elector.ElectStarted(ctx, "owner", root)
	require.NoError(t, err)
	require.True(t, won, "first started election wins")
	won, err = install.Elector.ElectStarted(ctx, "owner", root)
	require.NoError(t, err)
	require.False(t, won, "second started election loses without error")

	inlineRoot := installSubmitAs(t, install, installOneItemSpec(t, "inline"), "call-inline")
	resp, ok, err := install.Done.AwaitDone(ctx, "owner", inlineRoot)
	require.NoError(t, err)
	require.True(t, ok)
	won, err = install.Elector.ElectInline(ctx, "owner", inlineRoot, resp)
	require.NoError(t, err)
	require.True(t, won, "first inline election wins")
	won, err = install.Elector.ElectInline(ctx, "owner", inlineRoot, resp)
	require.NoError(t, err)
	require.False(t, won, "second inline election loses without error")
}

func TestBatchStoreNoticePullSelectedOnly(t *testing.T) {
	t.Parallel()
	store, conn, ctx := newTestBatchStore(t)
	install := installRunnerForTest(t, ctx, installTestDeps(t, store, conn, "ok"))
	root := installSubmit(t, install, installOneItemSpec(t, ""))
	_, ok, err := install.Done.AwaitDone(ctx, "owner", root)
	require.NoError(t, err)
	require.True(t, ok)
	// Nothing announced yet: nothing is pullable, and Pull returns promptly.
	n, err := install.NoticePull.Pull(ctx)
	require.NoError(t, err)
	require.Zero(t, n)
	won, err := install.Elector.ElectStarted(ctx, "owner", root)
	require.NoError(t, err)
	require.True(t, won)
	_, ok, err = install.Done.AwaitDone(ctx, "owner", root)
	require.NoError(t, err)
	require.True(t, ok)
	n, err = install.NoticePull.Pull(ctx)
	require.NoError(t, err)
	require.Positive(t, n, "the selected completion notice is pulled")
	// Drained: a second pull is empty and never waits for running work.
	n, err = install.NoticePull.Pull(ctx)
	require.NoError(t, err)
	require.Zero(t, n)
}

func TestBatchLeafRegistryStoreFailsClosed(t *testing.T) {
	t.Parallel()
	s := NewBatchLeafRegistryStore()
	_, err := s.Resolve("unknown")
	require.Error(t, err, "unknown identity fails closed")
	require.Error(t, s.Register("", nil), "empty identity is refused")
	require.Error(t, s.Register("reg-1", nil), "nil registry is refused")
	registry := toolwrap.NewPolicyToolBuild(nil).Leaves
	require.NoError(t, s.Register("reg-1", registry))
	got, err := s.Resolve("reg-1")
	require.NoError(t, err)
	require.NotSame(t, registry, got)
	require.NoError(t, s.Register("reg-2", registry))
	other, err := s.Resolve("reg-2")
	require.NoError(t, err)
	require.NotSame(t, got, other)
	require.Error(t, s.Register("reg-1", registry), "pinned-once: no replacement")
}

func TestInstallBatchRuntimeFailsClosed(t *testing.T) {
	t.Parallel()
	store, conn, ctx := newTestBatchStore(t)
	deps := installTestDeps(t, store, conn, "ok")
	for name, mutate := range map[string]func(*BatchInstallDeps){
		"missing host":   func(d *BatchInstallDeps) { d.Host = "" },
		"missing runner": func(d *BatchInstallDeps) { d.RunnerID = "" },
		// R11F P1-1: a missing Owner is NO LONGER an error — the dormant
		// default owner (batchDormantInstallOwner) applies and the commit
		// hook resolves per-invocation owners, so that case is gone here.
		"missing profile":  func(d *BatchInstallDeps) { d.Profile = nil },
		"missing registry": func(d *BatchInstallDeps) { d.Registries = nil },
		"missing store":    func(d *BatchInstallDeps) { d.Store = nil },
		"missing messages": func(d *BatchInstallDeps) { d.Messages = nil },
	} {
		broken := deps
		mutate(&broken)
		_, err := InstallBatchRuntime(ctx, broken)
		require.Error(t, err, name)
	}
}

func TestNewBatchExecutorFamiliesRegistersAllKinds(t *testing.T) {
	t.Parallel()
	families := newBatchExecutorFamilies(batchAgentDeps{})
	for _, kind := range []string{batchdispatch.KindGeneric, batchdispatch.KindMCP, batchdispatch.KindShell, batchdispatch.KindArgv, batchdispatch.KindAgent} {
		require.Contains(t, families, kind, kind)
	}
	require.Equal(t, families[batchdispatch.KindGeneric], families[batchdispatch.KindMCP], "MCP leaves run through the pinned generic leaf path")
}

type effectUnknownExecutor struct{}

func (effectUnknownExecutor) Start(context.Context, jobbatch.Launch, func(jobbatch.Result)) (jobbatch.Execution, error) {
	return nil, batchdispatch.NewStartError(jobbatch.CodeEffectUnknown, errors.New("effect unknown"))
}

func TestBatchUnknownEffectStartPersistsInterrupted(t *testing.T) {
	t.Parallel()
	store, conn, ctx := newTestBatchStore(t)
	deps := installTestDeps(t, store, conn, "ok")
	deps.Executor = effectUnknownExecutor{}
	install := installRunnerForTest(t, ctx, deps)
	root := installSubmit(t, install, installOneItemSpec(t, ""))
	var nodeID string
	require.Eventually(t, func() bool {
		view, err := store.Read(ctx, "owner", string(root))
		if err != nil {
			return false
		}
		for _, n := range view.Nodes {
			if n.Kind == "task" && n.State == string(jobbatch.StateInterrupted) {
				nodeID = n.NodeID
				return true
			}
		}
		return false
	}, 5*time.Second, 10*time.Millisecond)
	var state, cause, outcomeState, outcomeCode string
	require.NoError(t, conn.QueryRowContext(ctx,
		`SELECT state, cause, outcome_state, outcome_code FROM batch_nodes WHERE node_id = ?`, nodeID).
		Scan(&state, &cause, &outcomeState, &outcomeCode))
	require.Equal(t, string(jobbatch.StateInterrupted), state)
	require.Empty(t, cause, "base cause vocabulary is unchanged")
	require.Equal(t, string(jobbatch.StateInterrupted), outcomeState)
	require.Equal(t, "effect_unknown", outcomeCode)
}

func TestBatchInstallEffectLedgerRefusesCustomExecutor(t *testing.T) {
	t.Run("nil-gate-custom-executor-still-installs", func(t *testing.T) {
		store, conn, ctx := newTestBatchStore(t)
		_, err := InstallBatchRuntimeDeferred(ctx, installTestDeps(t, store, conn, "ok"))
		require.NoError(t, err)
	})
	t.Run("effect-ledger-custom-executor-refused", func(t *testing.T) {
		store, conn, ctx := newTestBatchStore(t)
		deps := installTestDeps(t, store, conn, "ok")
		deps.EffectLedger = resume.EffectRecorder{Conn: conn}
		_, err := InstallBatchRuntimeDeferred(ctx, deps)
		require.ErrorContains(t, err, "EFFECT requires the built-in executor")
	})
}

// authaMatrixTool is a minimal named production-registry leaf for the
// installed authority matrix.
type authaMatrixTool struct{ name string }

func (t authaMatrixTool) Info() fantasy.ToolInfo                     { return fantasy.ToolInfo{Name: t.name} }
func (t authaMatrixTool) ProviderOptions() fantasy.ProviderOptions   { return nil }
func (t authaMatrixTool) SetProviderOptions(fantasy.ProviderOptions) {}
func (t authaMatrixTool) Run(context.Context, fantasy.ToolCall) (fantasy.ToolResponse, error) {
	return fantasy.NewTextResponse("ok"), nil
}
func authaGroup(names ...string) *[]string { return &names }

// authaRun is one real-store resumed-Start scenario: real SQLite question and
// answer rows, a real park registry and the installed authority validator.
type authaRun struct {
	install   BatchInstallDeps
	base      BatchInstallDeps
	payload   batchLeafPayload
	basePay   batchLeafPayload
	parent    *coresession.RoleContract
	selected  *coresession.RoleContract
	bindOwner func(*coresession.RoleContract)
	launch    func() error
	phase     func() string
	consumed  func() bool
	history   func() int
}

func (r *authaRun) reset() {
	r.install, r.payload = r.base, r.basePay
	// Rows mutate the payload in place: never share its pointers with basePay.
	if r.basePay.SelectedRoleContract != nil {
		r.payload.SelectedRoleContract = r.basePay.SelectedRoleContract.Clone()
	}
	if r.basePay.Policy != nil {
		policy := *r.basePay.Policy
		r.payload.Policy = &policy
	}
	wireContinuationAuthority(&r.install)
	r.bindOwner(r.parent)
}

func newAuthaRun(t *testing.T, roles bool) *authaRun {
	t.Helper()
	ctx := t.Context()
	env := testEnv(t)
	store := session.NewBatchStore(env.conn)
	owner, err := env.sessions.Create(ctx, "autha-real-owner")
	require.NoError(t, err)
	child, err := env.sessions.CreateTaskSession(ctx, "autha-real-child", owner.ID, "child")
	require.NoError(t, err)
	reservation, err := store.Reserve(ctx, session.BatchReservation{Owner: owner.ID, Host: "h", RunnerID: "r", ToolCallID: "c", InputHash: "x", Sequence: 1, Root: session.BatchReservationNode{Values: db.ReserveBatchNodeParams{Kind: "batch", Mode: sql.NullString{String: "parallel", Valid: true}, State: "running", ControlState: "none"}, Children: []session.BatchReservationNode{{Values: db.ReserveBatchNodeParams{Kind: "task", TaskKind: sql.NullString{String: "agent", Valid: true}, State: "running", ControlState: "none", Token: 1, ChildSessionID: sql.NullString{String: child.ID, Valid: true}}}}}})
	require.NoError(t, err)
	root, node := string(reservation.Snapshot.Root.RootID), string(reservation.Snapshot.Nodes[1].NodeID)
	var token int64
	require.NoError(t, env.conn.QueryRowContext(ctx, "SELECT token FROM batch_nodes WHERE node_id=?", node).Scan(&token))

	r := &authaRun{}
	input := `{"prompt":"continue"}`
	roots := env.sessions.(coresession.SessionRootRoleContractStore)
	logical := 0
	r.bindOwner = func(c *coresession.RoleContract) {
		logical++
		require.NoError(t, roots.BindRootRoleContract(ctx, owner.ID, fmt.Sprintf("logical-%d", logical), c))
	}
	if roles {
		// The frozen ceiling is the owner's role at submit time; the admitted
		// child role inherits it (its first inherited group is the parent's tools).
		r.parent = &coresession.RoleContract{Version: 1, Model: coresession.ModelCfg{Provider: "p", Model: "m"}, Tools: authaGroup("agent", "view")}
		r.selected = &coresession.RoleContract{Version: 1, Name: "coder", Model: coresession.ModelCfg{Provider: "p", Model: "m"}, Tools: authaGroup("agent"), Inherited: [][]string{{"agent", "view"}}}
		require.NoError(t, env.sessions.(coresession.SessionRoleContractStore).BindSessionRoleContract(ctx, child.ID, r.selected))
		input = `{"role":"coder","prompt":"continue"}`
	}
	_, err = env.messages.Create(ctx, child.ID, message.CreateMessageParams{Role: message.User, Parts: []message.ContentPart{message.TextContent{Text: "task"}}})
	require.NoError(t, err)
	assistant := "autha-assistant"
	_, err = db.New(env.conn).CreateMessage(ctx, db.CreateMessageParams{ID: assistant, SessionID: child.ID, Role: "assistant", Parts: `[{"type":"tool_call","data":{"id":"q","name":"question","input":"{}","provider_executed":false,"finished":true}}]`})
	require.NoError(t, err)
	ask := resume.Ask{RootID: root, NodeID: node, OwnerSessionID: owner.ID, Token: token, AttemptOrdinal: 1, ChildSessionID: child.ID, AssistantMessageID: assistant, ToolCallID: "q", QuestionText: "q?", RouteRevision: 1, RoutePrincipalKind: "human", RoutePrincipalID: "a", RouteReason: "initial", CreatedAt: time.Now().Unix()}
	marker := fmt.Sprintf("[batch-question node=%s token=%d sequence=1 depth=1 child=%s]\n", node, token, child.ID)
	require.NoError(t, store.BatchPublishQuestion(ctx, owner.ID, node, token, marker, marker+"q", ask))
	_, err = resume.Accept(ctx, env.conn, resume.AnswerInput{Ref: resume.QuestionRef{RootID: root, NodeID: node, Token: token, Sequence: 1}, Text: "yes", ActorSessionID: "a", ActorKind: "human", RouteRevision: 1, AcceptedRevision: 1, AcceptedAt: time.Now().Unix()})
	require.NoError(t, err)

	registryID := "autha-agent-reg"
	registries := NewBatchLeafRegistryStore()
	agentTools := []fantasy.AgentTool{authaMatrixTool{"agent"}}
	require.NoError(t, registries.Register(registryID, toolwrap.NewPolicyToolBuild(agentTools).Leaves))
	bindings := NewDiskProviderRegistry()
	registerTestBinding(t, bindings, "autha-real")
	pinTestConstruction(t, bindings, registryID)
	parks := childagent.NewResumeRegistry()
	scope := childagent.NewScope()
	_, err = scope.HoldPark(1)
	require.NoError(t, err)
	require.NoError(t, scope.PublishQuestion(func(uint64) error { return nil }))
	parks.Register(childagent.ResumeEntry{Owner: owner.ID, Root: root, Node: node, QuestionToken: token, Seq: 1, ChildSessionID: child.ID, RouteRevision: 1, Scope: scope})
	deps := CoordinatorBatchAgentDeps()
	deps.Park = childagent.ParkPortFunc(func(context.Context, jobbatch.Event) error { return nil })
	deps.ParkRegistry = parks
	deps.ConsumeChildAnswer = func(ctx context.Context, o, c string, q resume.QuestionRef, rev int64, p message.CreateMessageParams) (message.Message, bool, error) {
		return store.BatchConsumeChildAnswer(ctx, env.messages, o, c, q, rev, p)
	}
	r.base = BatchInstallDeps{Sessions: env.sessions, Registries: registries, DiskBindings: bindings, AgentDeps: deps}
	depth := 1
	r.basePay = batchLeafPayload{
		Tool: "agent", ToolCallID: "resume", SessionID: owner.ID, Input: json.RawMessage(input), RegistryID: registryID, QuestionRoute: true, AgentDepth: &depth,
		Policy: &batchLeafPolicyContext{RegistryID: registryID, RestrictedToolset: installwire.ToolsetFingerprint(agentTools), RoleContract: r.parent},
	}
	if roles {
		r.basePay.SelectedRoleContract = r.selected.Clone()
	}
	r.reset()

	r.launch = func() error {
		payload, err := json.Marshal(r.payload)
		require.NoError(t, err)
		ingress := &batchWorkIngress{registries: r.install.Registries, diskBindings: r.install.DiskBindings}
		executor := newBatchExecutor(batchLeafEnv{
			Leaves:       func(id string) (*toolwrap.PolicyLeafRegistry, error) { return r.install.Registries.Resolve(id) },
			DiskBindings: r.install.DiskBindings,
			Ingress:      func() batchexec.WorkIngress { return ingress },
		}, map[string]batchLeafFamily{batchdispatch.KindAgent: newBatchAgentFamily(r.install.AgentDeps)})
		// Token 2 is one attempt redelivered: a refused Start leaves the parked
		// entry in place and the same attempt is started again.
		started, err := executor.Start(context.Background(), jobbatch.Launch{ID: jobbatch.ID(node), Token: 2, Task: jobbatch.TaskSpec{Kind: batchdispatch.KindAgent, Payload: payload}}, func(jobbatch.Result) {})
		if err == nil {
			// An unstopped execution keeps polling for the rest of the package run.
			t.Cleanup(func() { _ = started.Stop(context.Background()) })
		}
		return err
	}
	r.phase = func() string {
		var p string
		require.NoError(t, env.conn.QueryRowContext(ctx, "SELECT phase FROM batch_questions WHERE node_id=? AND logical_token=? AND question_seq=1", node, token).Scan(&p))
		return p
	}
	r.consumed = func() bool {
		var p sql.NullString
		require.NoError(t, env.conn.QueryRowContext(ctx, "SELECT consumed_message_id FROM batch_answers WHERE node_id=? AND logical_token=? AND question_seq=1", node, token).Scan(&p))
		return p.Valid
	}
	r.history = func() int {
		rows, err := env.messages.List(ctx, child.ID)
		require.NoError(t, err)
		return len(rows)
	}
	return r
}

// A refused continuation leaves the answer answered, unconsumed and the child
// history untouched; the same attempt retried with valid bindings consumes
// exactly once. Rows change LIVE state (current roles, registry, validator
// wiring) or the frozen payload; the pure matrix in batchinst covers every
// remaining refusal.
func TestContinuationAuthorityRealStoreBeforeC(t *testing.T) {
	r := newAuthaRun(t, true)
	debt := func(t *testing.T, want error) {
		t.Helper()
		err := r.launch()
		if want != nil {
			require.ErrorIs(t, err, want)
		} else {
			require.Error(t, err)
		}
		require.Equal(t, resume.PhaseAnswered, r.phase())
		require.False(t, r.consumed())
		require.Equal(t, 2, r.history(), "a refusal must not touch the child history")
	}
	other := func() *coresession.RoleContract {
		c := r.parent.Clone()
		c.Model.Model = "m-other"
		return c
	}
	rows := []struct {
		name  string
		setup func()
		want  error
	}{
		{"owner role changed since the ask", func() { r.bindOwner(other()) }, batchinst.ErrContinuationAuthority},
		{"admitted child role differs from the bound role", func() {
			r.payload.SelectedRoleContract.Model.Model = "m-other"
		}, batchinst.ErrContinuationAuthority},
		{"credentials cannot cross the durable boundary", func() { r.payload.CallCredentials = true }, batchinst.ErrContinuationCredentials},
		{"authority validator not wired", func() { r.install.AgentDeps.ValidateResumeAuthority = nil }, batchinst.ErrContinuationAuthority},
		{"depth above the ceiling", func() { d := batchinst.MaxContinuationDepth + 1; r.payload.AgentDepth = &d }, batchinst.ErrContinuationAuthority},
		{"pinned registry gone", func() { r.install.Registries = NewBatchLeafRegistryStore() }, nil},
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			r.reset()
			tc.setup()
			debt(t, tc.want)
		})
	}
	r.reset()
	require.NoError(t, r.launch())
	require.True(t, r.consumed())
	require.Equal(t, resume.PhaseConsumed, r.phase())
	require.Equal(t, 3, r.history(), "C writes exactly once")
}

// A child and an owner without any bound role continue: absence of a role row
// is a known "no role", not a missing source.
func TestContinuationAuthorityRealStoreRolelessAccepted(t *testing.T) {
	r := newAuthaRun(t, false)
	require.NoError(t, r.launch())
	require.True(t, r.consumed())
	require.Equal(t, 3, r.history())
}

func c3aTestStamp(principal string) *jobbatch.AdmissionStamp {
	return &jobbatch.AdmissionStamp{
		EndpointKind: jobbatch.StampEndpointInvokingProcess, PrincipalKind: jobbatch.StampPrincipalHuman,
		PrincipalID: principal, ScopeKey: "c3a-scope",
		ProfileVersion: jobbatch.StampProfileVersionV1, CreatedAt: 1700000000,
	}
}

// TestC3AStampedSubmitRecordsProfileAndHash drives the REAL runner + commit
// hook + store: a stamped submit records mode+profile (C2 readers) and the
// root input_hash equal to the stamped reservation rule; unstamped and
// different-principal probes are refused; an invalid stamp is a typed
// refusal that leaves no row and never faults the runner.
func TestC3AStampedSubmitRecordsProfileAndHash(t *testing.T) {
	t.Parallel()
	store, conn, ctx := newTestBatchStore(t)
	deps := installTestDeps(t, store, conn, "ok")
	gate := newGatingInstallExecutor("ok")
	deps.Executor = gate
	install := installRunnerForTest(t, ctx, deps)
	t.Cleanup(gate.letGo)
	q := db.New(conn)
	stamp := c3aTestStamp("c3a-principal-1")
	spec := installOneItemSpec(t, "c3a")
	// Submit through the real adapter: the adapter's rebuild forwards the
	// stamp onto the engine event, the hook consumes it into the reservation.
	root := jobbatch.ID(uuid.NewString())
	got, err := install.RunnerHandle.Submit(ctx, jobbatch.SubmitRequest{Root: root, Spec: spec, Ref: "c3a-call", Stamp: stamp})
	require.NoError(t, err)
	require.Equal(t, root, got)

	profile, found, err := resume.ReadRootProfileTx(ctx, q, string(root))
	require.NoError(t, err)
	require.True(t, found, "the stamped submit records the root profile")
	require.Equal(t, *resume.RootProfileFromStamp(stamp), profile)
	modeRow, err := q.BatchResumeRootByRootID(ctx, string(root))
	require.NoError(t, err)
	require.Equal(t, resume.ModeResumable, resume.RootMode(modeRow.Mode))
	// The reservation hash covers the adapter-wrapped one-item batch, stamped.
	wrapped := jobbatch.OneItem(*spec.Task)
	inputHash := resume.StampedEventSpecHash(wrapped, stamp)
	require.Equal(t, inputHash, modeRow.SpecHash)
	require.NotEqual(t, resume.StampedEventSpecHash(spec, nil), inputHash)
	// Root row input hash; public rows never carry the stamp values.
	storeView, err := store.Read(ctx, "owner", string(root))
	require.NoError(t, err)
	require.Equal(t, inputHash, storeView.Root.InputHash.String)
	publicJSON, err := json.Marshal(storeView.Nodes)
	require.NoError(t, err)
	require.NotContains(t, string(publicJSON), "c3a-principal")
	require.NotContains(t, string(publicJSON), "Stamp")

	// Unstamped and different-principal probes of a stamped root: refused.
	// (The stamped retry attach is pinned end-to-end by
	// TestC3AStampedInvocationEndToEnd: same root, no second physical leaf.)
	_, _, err = install.Attach.ProbeLive(ctx, batchcore.AttachProbe{Owner: "owner", Host: deps.Host, RunnerID: deps.RunnerID, ToolCallID: "c3a-call", InputHash: resume.StampedEventSpecHash(wrapped, nil)})
	require.ErrorIs(t, err, session.ErrBatchInputMismatch)
	_, _, err = install.Attach.ProbeLive(ctx, batchcore.AttachProbe{Owner: "owner", Host: deps.Host, RunnerID: deps.RunnerID, ToolCallID: "c3a-call", InputHash: resume.StampedEventSpecHash(wrapped, c3aTestStamp("c3a-principal-2"))})
	require.ErrorIs(t, err, session.ErrBatchInputMismatch)

	// Attach fence (CheckRootProfileAttachTx): a stamp disagreeing with the
	// stored profile is refused inside the reservation tx.
	stored := modeRow.SpecHash
	tampered := profile
	tampered.PrincipalID = "c3a-principal-evil"
	_, err = conn.ExecContext(ctx, `UPDATE batch_local_question_profiles SET principal_id = 'c3a-principal-evil' WHERE root_id = ?`, string(root))
	require.NoError(t, err)
	_, err = store.ReserveIdentity(ctx, session.BatchReservation{
		Owner: "owner", Host: deps.Host, RunnerID: deps.RunnerID, RootID: string(root),
		ToolCallID: "c3a-call", InputHash: stored, Sequence: 2,
		Stamp: resume.RootProfileFromStamp(stamp),
		Root:  c3aOneItemReservation(t, spec),
		Checkpoint: &db.UpdateBatchRunnerCheckpointParams{
			HostID: deps.Host, RunnerID: deps.RunnerID, Sequence: 2,
			EventType: "submit", UpdatedAt: time.Now().Unix(),
		},
	})
	require.Error(t, err, "a stamp disagreeing with the stored profile is refused on attach")
	require.ErrorIs(t, err, resume.ErrConflict)
	_ = tampered

	// Invalid stamp: typed refusal BEFORE any row; a following valid submit works.
	bad := c3aTestStamp("c3a-principal-1")
	bad.PrincipalKind = "robot"
	_, err = install.RunnerHandle.Submit(ctx, jobbatch.SubmitRequest{Root: jobbatch.ID(uuid.NewString()), Spec: spec, Ref: "c3a-bad-ref", Stamp: bad})
	require.ErrorIs(t, err, jobbatch.ErrInvalidStamp, "the carrier refuses an invalid stamp before any row")
	require.NoError(t, install.Runner.FaultErr(), "the runner is never faulted by a stamp refusal")
	okRoot, err := install.RunnerHandle.Submit(ctx, jobbatch.SubmitRequest{Root: jobbatch.ID(uuid.NewString()), Spec: installOneItemSpec(t, "c3a-later"), Ref: "c3a-later", Stamp: c3aTestStamp("c3a-principal-3")})
	require.NoError(t, err, "a different stamp on a NEW root works after a refusal (no staged state exists)")
	require.NotEmpty(t, okRoot)

	// Attach-site probe (batchadapter.StoreAttach.ProbeLive): stamped attaches,
	// unstamped does not.
	gotRoot, attached, err := install.Attach.ProbeLive(ctx, batchcore.AttachProbe{Owner: "owner", Host: deps.Host, RunnerID: deps.RunnerID, ToolCallID: "c3a-call", InputHash: inputHash})
	require.NoError(t, err)
	require.True(t, attached, "the stamped probe hash attaches to the stamped root")
	require.Equal(t, root, gotRoot)
	_, attached, err = install.Attach.ProbeLive(ctx, batchcore.AttachProbe{Owner: "owner", Host: deps.Host, RunnerID: deps.RunnerID, ToolCallID: "c3a-call", InputHash: resume.StampedEventSpecHash(spec, nil)})
	require.ErrorIs(t, err, session.ErrBatchInputMismatch, "the unstamped probe of a stamped root is refused")
	require.False(t, attached)

	gate.letGo()
	_, ok, err := install.Done.AwaitDone(ctx, "owner", root)
	require.NoError(t, err)
	require.True(t, ok)
}

// TestC3AStampedInvocationEndToEnd: an invocation carrying a stamp reaches
// the reservation through the REAL submit path (Invoke → r.submit carrier →
// Runner → commit hook); a retry attaches; unstamped and invalid stamps are
// refused.
func TestC3AStampedInvocationEndToEnd(t *testing.T) {
	t.Parallel()
	leaf := newGatingLeaf("view")
	env := newBatchP1Env(t, leaf)
	t.Cleanup(leaf.letGo)
	invokeCtx, cancel := context.WithTimeout(env.ctx, 10*time.Second)
	t.Cleanup(cancel)
	env.install.Runtime.cfg.Delivery = attachStartedDelivery{}
	inv := BatchInvocation{
		SessionID: env.sessionID, MessageID: "msg-1", RegistryID: env.registryID,
		Origin: "coordinator", WaiterRank: batchGroupRankOf(batchGroupIO),
		Policy: batchLeafPolicyContext{RegistryID: env.registryID, MessageID: "msg-1", RestrictedToolset: env.registryID},
		Stamp:  c3aTestStamp("c3a-e2e-principal"),
	}
	call := fantasy.ToolCall{ID: "c3a-e2e-call", Name: "view", Input: `{"p":1}`}
	first, err := env.install.Runtime.Invoke(invokeCtx, inv, leaf, call)
	require.NoError(t, err)
	require.Contains(t, first.Content, " started")
	root := env.liveRootID()
	profile, found, err := resume.ReadRootProfileTx(invokeCtx, env.q, root)
	require.NoError(t, err)
	require.True(t, found, "the stamped invocation reaches the reservation profile")
	require.Equal(t, "c3a-e2e-principal", profile.PrincipalID)
	// The physical start is asynchronous: wait for it before counting runs.
	select {
	case <-leaf.started:
	case <-invokeCtx.Done():
		t.Fatal("the first physical leaf never started")
	}

	// Identical stamped retry attaches to the SAME root, no new leaf work.
	second, err := env.install.Runtime.Invoke(invokeCtx, inv, leaf, call)
	require.NoError(t, err)
	require.Contains(t, second.Content, " started")
	require.Equal(t, root, env.liveRootID(), "the stamped retry attaches to the same live root")
	require.Equal(t, 1, leaf.runCount(), "the stamped retry launches no second physical leaf")

	// Unstamped invocation of a stamped root: refused.
	unstamped := inv
	unstamped.Stamp = nil
	_, err = env.install.Runtime.Invoke(invokeCtx, unstamped, leaf, call)
	require.ErrorIs(t, err, session.ErrBatchInputMismatch)

	// Invalid stamp at the chokepoint: typed refusal before any probe or row.
	bad := inv
	bad.Stamp = c3aTestStamp("c3a-e2e-principal")
	bad.Stamp.EndpointKind = "other_endpoint"
	_, err = env.install.Runtime.Invoke(invokeCtx, bad, leaf, call)
	require.ErrorIs(t, err, errBatchInvalidStamp)
	require.Equal(t, 1, leaf.runCount(), "refusals launch no physical work")

	leaf.letGo()
	_, ok, err := env.install.Done.AwaitDone(invokeCtx, env.sessionID, jobbatch.ID(root))
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, 1, leaf.runCount(), "no second physical leaf ran before completion")
}

// c3aOneItemReservation builds the reservation node tree of a one-item batch
// root (the shape the commit hook reserves for a wrapped direct call).
func c3aOneItemReservation(t *testing.T, spec jobbatch.Spec) session.BatchReservationNode {
	t.Helper()
	payload := spec.Task.Payload
	return session.BatchReservationNode{
		Values: db.ReserveBatchNodeParams{
			Kind: "batch", Mode: sql.NullString{String: "parallel", Valid: true},
			State: "pending", ControlState: "none",
		},
		Children: []session.BatchReservationNode{{
			Values: db.ReserveBatchNodeParams{
				Kind: "task", TaskKind: sql.NullString{String: spec.Task.Kind, Valid: true},
				TaskPayload: sql.NullString{String: string(payload), Valid: true},
				State:       "pending", ControlState: "none",
			},
		}},
	}
}
