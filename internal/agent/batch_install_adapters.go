package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchadapter"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchcli"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchcore"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/batchdispatch"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent/state"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchflow"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst/installwire"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchlife"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchmeta"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// and keeps the returned Batch for the done source. The durable reservation
// is written by the commit hook during engine Submit.
type batchRunnerAdapter struct {
	outputCache *batchOutputCache
	runner      *jobbatch.Runner
	credentials *batchCredentialEscrow
	state       batchadapter.RunnerState
	// Compatibility views for SubmitCLIRef's paired update. The state owns
	// both maps and their lock; these are not separate storage.
	mu      *sync.Mutex
	started map[jobbatch.ID]*jobbatch.Batch
	owners  map[jobbatch.ID]string
}

func newBatchRunnerAdapter(runner *jobbatch.Runner) *batchRunnerAdapter {
	return bindBatchRunnerAdapter(runner, nil, newBatchCredentialEscrow())
}

func bindBatchRunnerAdapter(runner *jobbatch.Runner, cache *batchOutputCache, credentials *batchCredentialEscrow) *batchRunnerAdapter {
	a := &batchRunnerAdapter{runner: runner, outputCache: cache, credentials: credentials, state: batchadapter.NewRunnerState()}
	a.mu, a.started, a.owners = a.state.CLIState()
	return a
}

var _ batchcore.RunnerHandle = (*batchRunnerAdapter)(nil)

func (a *batchRunnerAdapter) DeliverParkEvent(ctx context.Context, e jobbatch.Event) error {
	if a.runner == nil {
		return errors.New("batch runner unavailable")
	}
	return a.runner.DeliverParkEvent(ctx, e)
}
func (a *batchRunnerAdapter) OutputCache() *batchOutputCache { return a.outputCache }
func (a *batchRunnerAdapter) engineAdapter() *batchadapter.Runner {
	return &batchadapter.Runner{
		Engine:             func() *jobbatch.Runner { return a.runner },
		Stamp:              stampBatchCallCredentials,
		Register:           a.registerCredentials,
		ReleaseCredentials: a.credentials.releaseRoot,
		State:              &a.state,
	}
}

func (a *batchRunnerAdapter) registerCredentials(ctx context.Context, root string, specs []jobbatch.Spec) (func(), error) {
	var registrations []batchadapter.CredentialRegistration
	for _, spec := range specs {
		entries, err := batchadapter.CollectCredentialRegistrations(root, spec, batchdispatch.KindAgent, callCredentialsFrom(ctx), decodeBatchCredentialRegistration)
		if err != nil {
			return nil, err
		}
		registrations = append(registrations, entries...)
	}
	if a.credentials != nil {
		return a.credentials.RegisterBatch(registrations)
	}
	if len(registrations) > 0 {
		return nil, batchadapter.ErrCredentialEscrowMissing
	}
	return func() {}, nil
}

func (a *batchRunnerAdapter) Submit(ctx context.Context, req jobbatch.SubmitRequest) (jobbatch.ID, error) {
	return a.engineAdapter().Submit(ctx, req)
}

func (a *batchRunnerAdapter) SubmitBound(ctx context.Context, req jobbatch.SubmitRequest) (jobbatch.ID, *jobbatch.Batch, error) {
	return a.engineAdapter().SubmitBound(ctx, req)
}

func (a *batchRunnerAdapter) Stop(ctx context.Context, id jobbatch.ID) error {
	return a.engineAdapter().Stop(ctx, id)
}

func (a *batchRunnerAdapter) Release(ctx context.Context, id jobbatch.ID) error {
	return a.engineAdapter().Release(ctx, id)
}

func (a *batchRunnerAdapter) Add(ctx context.Context, req jobbatch.AddRequest) ([]jobbatch.ID, error) {
	return a.engineAdapter().Add(ctx, req)
}

func (a *batchRunnerAdapter) Snapshot(ctx context.Context, id jobbatch.ID) (jobbatch.BatchView, error) {
	return a.engineAdapter().Snapshot(ctx, id)
}

func (a *batchRunnerAdapter) View(ctx context.Context, id jobbatch.ID) (jobbatch.NodeView, error) {
	return a.engineAdapter().View(ctx, id)
}

func (a *batchRunnerAdapter) Output(ctx context.Context, id jobbatch.ID, cursor uint64) (jobbatch.OutputChunk, error) {
	return a.engineAdapter().Output(ctx, id, cursor)
}

func (a *batchRunnerAdapter) credentialRegistrations(ctx context.Context, root string, spec jobbatch.Spec) ([]batchCredentialRegistration, error) {
	entries, err := batchadapter.CollectCredentialRegistrations(root, spec, batchdispatch.KindAgent, callCredentialsFrom(ctx), decodeBatchCredentialRegistration)
	if len(entries) == 0 {
		return nil, err
	}
	result := make([]batchCredentialRegistration, len(entries))
	for i, entry := range entries {
		k := entry.Key
		result[i] = batchCredentialRegistration{key: batchCredentialKey{registryID: k.RegistryID, sessionID: k.SessionID, messageID: k.MessageID, callID: k.CallID, tool: k.Tool}, root: entry.Root, creds: entry.Credentials}
	}
	return result, err
}

func (a *batchRunnerAdapter) batchFor(root jobbatch.ID) *jobbatch.Batch {
	return a.state.BatchFor(root)
}

func (a *batchRunnerAdapter) ownerFor(root jobbatch.ID) string {
	return a.state.OwnerFor(root)
}

// Compatibility for cutover store access and existing installer tests.
type batchAttachAdapter struct{ store *session.BatchStore }

func (a batchAttachAdapter) ProbeLive(ctx context.Context, p batchcore.AttachProbe) (jobbatch.ID, bool, error) {
	return (batchadapter.StoreAttach{Store: a.store}).ProbeLive(ctx, p)
}

func newBatchExecutorFamilies(agentDeps batchAgentDeps) map[string]batchLeafFamily {
	generic := newBatchGenericFamily()
	return map[string]batchLeafFamily{
		batchdispatch.KindGeneric: generic,
		batchdispatch.KindMCP:     generic,
		batchdispatch.KindShell:   batchShellFamily{},
		batchdispatch.KindArgv:    batchArgvFamily{},
		batchdispatch.KindAgent:   newBatchAgentFamily(agentDeps),
	}
}

type BatchParkResumeWiring struct {
	Enable        bool
	Endpoint      childagent.ResumeEndpoint
	RouteRevision int64
	Registry      *childagent.ResumeRegistry
}

// BatchInstallDeps carries everything one flagged install needs. All fields
// are required except Executor, Limits, CommitTimeout, ControlTimeout and
// RecordRetention (zero selects the engine defaults). Construction makes no
// store or engine calls; only InstallBatchRuntime does.
type BatchInstallDeps struct {
	// Host, RunnerID and Owner are the commit-hook identity: one Runner, one
	// owner session (coresession.BatchCommitIdentity contract).
	Host, RunnerID, Owner string
	// Profile is the R11A closed capacity profile.
	Profile *BatchProfile
	// Registries is the pinned R1 registry resolver (identity index only:
	// retention is the capability manager's owner set, never refs).
	Registries *BatchLeafRegistryStore
	// Store and Messages are the persistence and history services.
	Store        *session.BatchStore
	Messages     message.Service
	EffectLedger batchexec.EffectLedger
	Adapters     *batchexec.AdapterRegistry
	// Executor optionally replaces the default R7 router; nil builds the
	// default generic/MCP/shell/argv/agent registration with the AgentDeps
	// below (zero deps keep the M1 fail-closed agent family).
	Executor jobbatch.Executor
	// DecorateExecution is an optional per-install wrapper applied to each
	// successfully started default-family execution before capability leases.
	// Nil leaves the production execution path unchanged.
	DecorateExecution func(jobbatch.Execution) jobbatch.Execution
	// AgentDeps wires the R7c agent executor family (R11F/M3 coordinator
	// seams); zero keeps the M1 fail-closed registration.
	AgentDeps BatchAgentDeps
	// Resolver resolves MCP admission capabilities (R11A); nil rejects
	// every MCP leaf as unresolved.
	Resolver installwire.MCPCapabilityResolver
	// Limits, CommitTimeout, ControlTimeout and RecordRetention mirror
	// jobbatch.RunnerConfig; zero values select the engine defaults.
	Limits                        jobbatch.Limits
	CommitTimeout, ControlTimeout time.Duration
	RecordRetention               int
	// DonePoll is the done source's durable poll cadence; zero selects the
	// default.
	DonePoll time.Duration
	// CompletionWake, when non-nil, receives the touched root after every
	// successful commit that selected completion notices (the ordinary
	// completion wake bridge; the App wires the bounded timeout-wake
	// dispatcher). Nil keeps the plain durable commit hook.
	CompletionWake func(context.Context, string)
	QuestionWake   func(context.Context, string)
	// ArmSupervision, when non-nil, arms the invoking session's supervision
	// timer when a batch delivery answers with the started response (psv
	// legacy-parity restoration). The app factory wires
	// PsvBatchSupervisionArmingLate over the late-bound coordinator. Nil
	// (older wiring, tests) arms nothing.
	ArmSupervision func(context.Context, string)
	// FinalizationAuthorityFor is the process-wide owner-to-authority
	// lookup the composition root installs when the finalization flag is
	// on; it lets the commit hook admit batch commits for the bound owner
	// without the submitting call's context. Nil keeps the exact legacy
	// behavior.
	FinalizationAuthorityFor func(string) *coresession.AgentFinalizationAuthority
	Sessions                 coresession.Service
	DiskBindings             *DiskProviderRegistry
	// ParkResume, when Enable, attaches the PORT-A park-resume profile (validated before Build; zero = OFF).
	ParkResume BatchParkResumeWiring
}

// pwCompletionWakeHook wraps a durable batch commit hook with the ordinary
// selected-completion wake: after a SUCCESSFUL commit that selected completion
// notices it nonblocking-calls wake with the touched root (owner resolved by
// the dispatcher from the durable row). HostClosing (and later interrupted
// settlements, wake=0) never wakes; a failed commit never wakes.
func pwCompletionWakeHook(next func(context.Context, jobbatch.Transition) error, wake func(context.Context, string)) func(context.Context, jobbatch.Transition) error {
	closing := false
	return func(ctx context.Context, t jobbatch.Transition) error {
		err := next(ctx, t)
		if err == nil && t.Event.Type == jobbatch.EventHostClosing {
			closing = true
		}
		if err != nil || closing || wake == nil || len(t.Notices) == 0 {
			return err
		}
		// The touched roots come from the SELECTED NOTICES: Event.Root is
		// zero for a settled/control event (only submit and release carry
		// it), so it cannot identify the root of an ordinary completion.
		var woken map[jobbatch.ID]bool
		for _, n := range t.Notices {
			if n.Root == "" || woken[n.Root] {
				continue
			}
			if woken == nil {
				woken = make(map[jobbatch.ID]bool, len(t.Notices))
			}
			woken[n.Root] = true
			wake(ctx, string(n.Root))
		}
		return nil
	}
}

// BatchInstall is one fully adapted, still-dormant installation.
type BatchInstall struct {
	mu           sync.Mutex
	runnerCfg    jobbatch.RunnerConfig
	Runner       *jobbatch.Runner
	CommitHook   func(context.Context, jobbatch.Transition) error
	Runtime      *batchRuntime
	RunnerHandle *batchRunnerAdapter
	Attach       batchcore.AttachStore
	Delivery     batchDelivery
	Done         batchDoneSource
	Elector      batchcore.Elector
	NoticePull   batchlife.NoticePull
	Sessions     coresession.Service
	CLIPump      *session.BatchControlPump
	DiskBindings *DiskProviderRegistry
	// RootLeases is the per-root capability identity store the model control
	// shares with the runtime; exported so app wiring can pass it through
	// (NewBatchModelControl) without a runtime accessor.
	RootLeases         *BatchRootLeaseStore
	OutputCache        *batchOutputCache
	parkResumePort     childagent.ParkPort
	parkResumeConsume  func(context.Context, string, string, resume.QuestionRef, int64, message.CreateMessageParams) (message.Message, bool, error)
	parkResumeRegistry *childagent.ResumeRegistry
	parkResumeRevision int64
	cliAccepted        map[string]int64
	// cli is the CLI component (runtime/batch/batchcli) installed over this
	// install's ports; the exported CLI methods below are thin wrappers
	// preserving the *BatchInstall surface.
	cli *batchcli.Service
}

// ParkResumePort exposes the attached composition's ONE late Runner park port for observability (nil when OFF).
func (i *BatchInstall) ParkResumePort() childagent.ParkPort {
	if i == nil {
		return nil
	}
	return i.parkResumePort
}

// BindFinalizationResultGate installs the terminal gate that withholds batch
// result reads until the owner's finalization record seals. Nil gate keeps
// the ungated legacy reads; only the durable done source is affected.
func (i *BatchInstall) BindFinalizationResultGate(gate coresession.FinalizationTerminalGate) {
	if i == nil {
		return
	}
	if done, ok := i.Done.(*batchadapter.StoreDoneSource); ok && done != nil {
		done.BindFinalizationResultGate(gate)
	}
}

// InstallBatchRuntime builds the real Runner, commit hook, attach store,
// done source, elector, delivery seam, notice pull and ingress runtime.
// The Runner's engine loop starts here (inert until Submit); the app fault
// watcher does NOT start until its own Start is called.
func InstallBatchRuntime(ctx context.Context, deps BatchInstallDeps) (*BatchInstall, error) {
	install, err := newBatchInstall(ctx, deps, true)
	if err != nil {
		return nil, err
	}
	runner, err := install.BuildRunner(ctx)
	if err != nil {
		return nil, err
	}
	install.Runner = runner
	return install, nil
}

// batchDormantInstallOwner is the dormant DEFAULT commit-hook/delivery owner
// when an install carries no fixed owner (R11F P1-1). NEVER written as an
// owner_session_id: Submit owners resolve from the spec payload (OwnerFor);
// deliveries fence by the invocation's session (batchDeliveryImpl.owner).
const batchDormantInstallOwner = "batch-install:per-invocation-owner"

// batchCommitOwnerFor is the P1-1 OwnerFor resolver: the INVOKING session in
// the one-item spec payload (batchLeafPayload.SessionID). The runner adapter
// submits jobbatch.OneItem(*req.Spec.Task) — a BATCH-root spec whose task
// rides in spec.Batch.Items[0].Task — so the resolver walks batch items too;
// an unparseable spec keeps the dormant default.
func batchCommitOwnerFor(spec jobbatch.Spec) string {
	if spec.Task != nil {
		var p batchLeafPayload
		if err := json.Unmarshal(spec.Task.Payload, &p); err != nil {
			return ""
		}
		return p.SessionID
	}
	if spec.Batch == nil {
		return ""
	}
	for _, child := range spec.Batch.Items {
		if owner := batchCommitOwnerFor(child); owner != "" {
			return owner
		}
	}
	return ""
}

// InstallBatchRuntimeDeferred builds everything InstallBatchRuntime builds
// EXCEPT the Runner (R11F P1-6: no engine goroutines until BatchRuntime.Start
// constructs it via the runtime's RunnerFactory). The runner handle adapter
// is wired immediately; Submit fails closed until BuildRunner attaches.
func InstallBatchRuntimeDeferred(ctx context.Context, deps BatchInstallDeps) (*BatchInstall, error) {
	return newBatchInstall(ctx, deps, false)
}

// newBatchInstall is the shared construction core. withRunner=false keeps
// the Runner unconstructed (dormant install).
func newBatchInstall(_ context.Context, deps BatchInstallDeps, withRunner bool) (*BatchInstall, error) {
	// R11F P1-1: Owner is no longer required — the flagged install resolves
	// the per-invocation owner from the spec payload; a fixed Owner is only
	// the dormant default.
	switch {
	case deps.Host == "" || deps.RunnerID == "":
		return nil, errors.New("batch install: host and runner id are required")
	case deps.Profile == nil:
		return nil, errors.New("batch install: profile is required")
	case deps.Registries == nil:
		return nil, errors.New("batch install: pinned registry store is required")
	case deps.Store == nil:
		return nil, errors.New("batch install: batch store is required")
	case deps.Messages == nil:
		return nil, errors.New("batch install: message service is required")
	}
	owner := deps.Owner
	if owner == "" || owner == batchDormantInstallOwner {
		owner = batchDormantInstallOwner
	}
	cache := newBatchOutputCache()
	runnerAdapter := bindBatchRunnerAdapter(nil, cache, deps.Registries.credentialEscrow())
	done := batchadapter.NewStoreDoneSource(deps.Store, runnerAdapter.state.BatchFor, deps.DonePoll)
	elector := batchadapter.NewStoreElector(deps.Store, deps.Messages)
	delivery, err := newBatchDelivery(batchDeliveryDeps{
		Owner: owner, Done: done, Elect: elector, Runner: runnerAdapter, ArmSupervision: deps.ArmSupervision,
		ToolResultReceipt: func(ctx context.Context, owner string, root jobbatch.ID, callID string, sink *toolResultReceiptSink) error {
			if sink == nil {
				return nil
			}
			snapshot, err := deps.Store.Read(ctx, owner, string(root))
			if err != nil {
				return err
			}
			n := snapshot.Root
			if !n.ToolCallID.Valid || n.ToolCallID.String == "" || n.ToolCallID.String != callID || n.OwnerSessionID != owner || n.RootID != string(root) || n.NodeID != n.RootID || n.HostID == "" || n.RunnerID == "" {
				return errors.New("batch tool result: root identity mismatch")
			}
			return sink.Add(batchmeta.NewReceipt(
				session.BatchToolResultIdentity{Owner: owner, RootID: n.RootID, NodeID: n.NodeID, HostID: n.HostID, RunnerID: n.RunnerID, ToolCallID: n.ToolCallID.String},
				func(ctx context.Context, params message.CreateMessageParams) (message.Message, bool, error) {
					return deps.Store.BatchConsumeToolResult(ctx, deps.Messages, owner,
						session.BatchToolResultIdentity{Owner: owner, RootID: n.RootID, NodeID: n.NodeID, HostID: n.HostID, RunnerID: n.RunnerID, ToolCallID: n.ToolCallID.String},
						params)
				},
			))
		},
	})
	if err != nil {
		return nil, err
	}
	if deps.DiskBindings == nil {
		return nil, errors.New("batch install: app-owned disk provider registry is required")
	}
	// The capability manager drops identity-index entries when a construction
	// record dies — the index is a lookup, never an ownership counter.
	deps.DiskBindings.setRegistryDrop(deps.Registries.Delete)
	rootLeases := newBatchRootLeaseStore(deps.DiskBindings)
	// R12-H2 3c: the runtime is constructed BEFORE the executor env so the
	// env can carry a lazy ingress accessor — the App binds the ingress only
	// AFTER install (BindRuntimeIngress), so an eager value copy would stay
	// nil forever and the agent driver would fail closed for every
	// provider-bound agent incarnation.
	runtime, err := newBatchRuntime(batchRuntimeConfig{
		Host: deps.Host, RunnerID: deps.RunnerID, Profile: deps.Profile,
		Resolver: deps.Resolver, Leaves: deps.Registries.Resolve,
		RegistryCount: deps.Registries.Count,
		DiskBindings:  deps.DiskBindings,
		RootLeases:    rootLeases,
		Attach:        batchAttachAdapter{store: deps.Store}, Delivery: delivery, Runner: runnerAdapter,
	})
	if err != nil {
		return nil, err
	}
	env := batchLeafEnv{OutputCache: cache, Leaves: deps.Registries.Resolve, DiskBindings: deps.DiskBindings, Ingress: func() batchexec.WorkIngress { return runtime.ingress() }}
	if deps.EffectLedger != nil {
		env.Effects = batchexec.NewEffectGate(deps.EffectLedger, deps.Adapters)
		env.ValidateReceiver = func(ctx context.Context, l jobbatch.Launch, p batchLeafPayload) error {
			return batchValidateReceiver(ctx, env, l, p)
		}
	}
	var parkResumePort childagent.ParkPort // PORT-A: the attached composition handles (test-observable).
	var parkResumeConsume func(context.Context, string, string, resume.QuestionRef, int64, message.CreateMessageParams) (message.Message, bool, error)
	if deps.ParkResume.Enable { // PORT-A: attach the shared composition, fail closed when incomplete
		if deps.ParkResume.Registry == nil || !deps.ParkResume.Endpoint.Authenticated || deps.ParkResume.RouteRevision <= 1 {
			return nil, errors.New("batch install: park-resume composition incomplete")
		}
		parkResumePort = runnerAdapter // ONE late Runner park port (the adapter's runner binds at BuildRunner).
		parkResumeConsume = func(ctx context.Context, owner, child string, ref resume.QuestionRef, rev int64, params message.CreateMessageParams) (message.Message, bool, error) {
			return deps.Store.BatchConsumeChildAnswer(ctx, deps.Messages, owner, child, ref, rev, params)
		}
		deps.AgentDeps.Park, deps.AgentDeps.ParkRegistry, deps.AgentDeps.ConsumeChildAnswer = parkResumePort, deps.ParkResume.Registry, parkResumeConsume // PORT-A: one tuple, mutant-visible.
		deps.AgentDeps.ParkResumeAttached, deps.AgentDeps.ParkRouteRevision = true, deps.ParkResume.RouteRevision
	}
	if deps.AgentDeps.Runs != nil {
		deps.AgentDeps.QuestionPublisher = batchCoordinatorQuestionPublisher{store: deps.Store, wake: deps.QuestionWake}
		deps.AgentDeps.QuestionResolver = batchStoreQuestionResolver{store: deps.Store} // the durable half
		deps.AgentDeps.Host = deps.Host
		deps.AgentDeps.RunnerID = deps.RunnerID
		deps.AgentDeps.Bind = batchStoreChildBind(deps.Store, deps.Host, deps.RunnerID)
		wireContinuationAuthority(&deps)
	}
	if deps.EffectLedger != nil && deps.Executor != nil {
		return nil, errors.New("batch install: EFFECT requires the built-in executor")
	}
	executor := deps.Executor
	if executor == nil {
		built := newBatchExecutor(env, newBatchExecutorFamilies(deps.AgentDeps))
		built.DecorateExecution = deps.DecorateExecution
		executor = built
	}
	// R11F P1-1: the commit hook reserves every Submit under the INVOKING
	// session (OwnerFor); the fixed Owner stays the dormant default.
	commitIdentity := coresession.BatchCommitIdentity{
		Host: deps.Host, Runner: deps.RunnerID, Owner: owner, OwnerFor: batchCommitOwnerFor,
		AuthorityFor: deps.FinalizationAuthorityFor,
	}
	if authorityService, ok := deps.Sessions.(coresession.AgentFinalizationService); ok {
		commitIdentity, err = authorityService.WithAgentFinalizationAuthorities(commitIdentity)
		if err != nil {
			return nil, fmt.Errorf("batch install: finalization authority: %w", err)
		}
	}
	commitHook := session.NewBatchCommitHook(deps.Store, commitIdentity)
	// Ordinary-completion wake bridge: after a SUCCESSFUL durable commit that
	// selected completion notices, notify the owning session (the wrapper only
	// ENQUEUES the touched root — never a provider turn on the Runner commit
	// stack, never a second delivery authority). Nil keeps the hook byte-identical.
	if deps.CompletionWake != nil {
		commitHook = pwCompletionWakeHook(commitHook, deps.CompletionWake)
	}
	runnerCfg := jobbatch.RunnerConfig{
		CommitHook: commitHook, CommitTimeout: deps.CommitTimeout,
		Limits: deps.Limits, Executor: executor,
		ControlTimeout: deps.ControlTimeout, RecordRetention: deps.RecordRetention,
	}
	if withRunner {
		runner, err := jobbatch.NewRunner(context.Background(), runnerCfg)
		if err != nil {
			return nil, err
		}
		runnerAdapter.runner = runner
	}
	install := &BatchInstall{
		CommitHook: commitHook, Runtime: runtime,
		RunnerHandle: runnerAdapter, Attach: batchAttachAdapter{store: deps.Store},
		Delivery: delivery, Done: done, Elector: elector,
		cliAccepted: make(map[string]int64),
		// R11F P1-5(d): the notice-pull drain adapter has NO production
		// consumer yet — it is consumed by the web drain surface in
		// R12/R15b; wired inertly until then. Do not invent a consumer.
		NoticePull:         batchadapter.NewStoreNoticePull(deps.Store, deps.Messages, owner),
		Sessions:           deps.Sessions,
		DiskBindings:       deps.DiskBindings,
		RootLeases:         rootLeases,
		OutputCache:        cache,
		parkResumePort:     deps.AgentDeps.Park,
		parkResumeConsume:  deps.AgentDeps.ConsumeChildAnswer, // record reads back the STAMPED deps (mutant-visible).
		parkResumeRegistry: deps.AgentDeps.ParkRegistry,
		parkResumeRevision: deps.AgentDeps.ParkRouteRevision,
		runnerCfg:          runnerCfg,
	}
	if withRunner {
		install.Runner = runnerAdapter.runner
	}
	install.CLIPump = session.NewBatchControlPump(deps.Store, deps.Host, install.commitCLIControl)
	install.cli = &batchcli.Service{
		Handle:    runnerAdapter,
		Admission: batchCLIAdmission{install: install},
		Env:       batchCLIEnv{install: install},
		Pump:      install.CLIPump,
	}
	return install, nil
}

// DrainDiskBindings closes residual construction scopes on the GRACEFUL
// shutdown path: construction records whose only remaining owners are their
// own Construction pins are released, so unused toolsets never outlive the
// calls that built them. R12-H2b §2.3: residual Continuation owners are
// dropped alongside (durable rows are picked up by the next process against
// ITS OWN store). Forced shutdown never calls this — owners are retained
// until process exit, never bulk-decremented.
func (i *BatchInstall) DrainDiskBindings() {
	if i == nil || i.DiskBindings == nil {
		return
	}
	i.DiskBindings.releaseResidualConstructions()
	i.DiskBindings.releaseResidualContinuations()
}

// BuildRunner constructs the real Runner for a deferred install (R11F P1-6)
// and attaches it to the runner handle (making the ingress live). Idempotent
// per install: the first construction wins; later calls return the same
// Runner.
func (i *BatchInstall) BuildRunner(ctx context.Context) (*jobbatch.Runner, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.Runner != nil {
		return i.Runner, nil
	}
	runner, err := jobbatch.NewRunner(ctx, i.runnerCfg)
	if err != nil {
		return nil, err
	}
	i.Runner = runner
	i.RunnerHandle.runner = runner
	return runner, nil
}

// batchStoreChildBind adapts the store's durable child-link write onto the
// family's bind seam.
func batchStoreChildBind(store *session.BatchStore, host, runner string) func(context.Context, string, string, string, uint64, string) error {
	return func(ctx context.Context, owner, root, node string, token uint64, child string) error {
		return store.BatchBindChildSession(ctx, owner, host, runner, root, node, token, child)
	}
}

// CoordinatorBatchAgentDepsWithLive builds the flagged agent-family seams
// with the R10a live descendant reader wired (P1-5b). The app install passes
// the reader over the same writer pool the batch store uses. Nil keeps the
// fail-closed incomplete read.
func CoordinatorBatchAgentDepsWithLive(live *session.BatchLiveReader) BatchAgentDeps {
	return batchAgentDeps{
		Runs:        batchCoordinatorAgentRuns{},
		Descendants: batchCoordinatorDescendants{live: live},
	}
}

// CoordinatorBatchAgentDepsWithChildScope is the flagged install seam with
// the child reaction-scope reader wired (package S, jb/psc). Poll is
// raised from the 10ms default: each poll now runs the child's full
// CLIScope read (live scope, debt, arbiter verdict), which must not run
// at 100Hz.
func CoordinatorBatchAgentDepsWithChildScope(live *session.BatchLiveReader, child state.BatchChildReactionFacts) BatchAgentDeps {
	return batchAgentDeps{
		Runs:        batchCoordinatorAgentRuns{},
		Descendants: batchCoordinatorDescendants{live: live, child: child},
		ChildFacts:  child,
		Poll:        state.ChildScopePollInterval,
	}
}

func withBatchAgentQuestionBinding(ctx context.Context, b batchAgentQuestionBinding) context.Context {
	return state.WithQuestionBinding(ctx, b)
}

func batchAgentQuestionBindingFrom(ctx context.Context) (batchAgentQuestionBinding, bool) {
	return state.QuestionBindingFrom(ctx)
}

type batchCoordinatorDescendants struct {
	live  *session.BatchLiveReader
	child state.BatchChildReactionFacts
}

func (d batchCoordinatorDescendants) DescendantsLive(ctx context.Context, req batchAgentRunRequest) (bool, bool) {
	return (state.Descendants{Live: d.live, Child: d.child}).DescendantsLive(ctx, req.ChildSessionID)
}

type pscChildReactionFacts struct {
	scope   func(context.Context, string) (CLIScopeState, error)
	outcome func(context.Context, string, batchdispatch.AsyncCompletion) (batchdispatch.AsyncCompletion, bool)
}

func projectChildScope(st CLIScopeState) state.ChildScope {
	return state.ChildScope{WorkOpen: st.WorkOpen, DrainOwed: st.Drain == DrainOwed, DrainPaced: st.Drain == DrainPaced}
}
func pscChildScopeOpen(st CLIScopeState) bool { return projectChildScope(st).Open() }
func (f pscChildReactionFacts) ChildReactionScopeOpen(ctx context.Context, childSessionID string) (bool, bool) {
	var facts state.ReactionFacts
	if scope := f.scope; scope != nil {
		facts.Scope = func(ctx context.Context, id string) (state.ChildScope, error) {
			st, err := scope(ctx, id)
			return projectChildScope(st), err
		}
	}
	return facts.ChildReactionScopeOpen(ctx, childSessionID)
}

func (f pscChildReactionFacts) ChildFinalOutcome(ctx context.Context, childSessionID string, initial batchdispatch.AsyncCompletion) (batchdispatch.AsyncCompletion, bool) {
	return (state.ReactionFacts{Outcome: f.outcome}).ChildFinalOutcome(ctx, childSessionID, initial)
}

type (
	batchAgentAskQuestionTool = childagent.AskQuestionTool[batchQuestionContextPort]
)

// The store literals remain compatible with root callers and fixtures. The
// runtime adapters own question publication and resolution.
type batchCoordinatorQuestionPublisher struct {
	store *session.BatchStore
	wake  func(context.Context, string)
}

func (p batchCoordinatorQuestionPublisher) PublishChildQuestion(ctx context.Context, n childagent.QuestionNotice) error {
	return newBatchQuestionPublisher(p.store, p.wake).PublishChildQuestion(ctx, n)
}

func (p batchCoordinatorQuestionPublisher) NextChildQuestionSequence(ctx context.Context, req childagent.QuestionSequenceRequest) (uint64, error) {
	return childagent.NewQuestionPublisher(p.store, p.wake).(childagent.QuestionSequenceReader).NextChildQuestionSequence(ctx, req)
}

func newBatchQuestionPublisher(store *session.BatchStore, wake func(context.Context, string)) childagent.QuestionPublisher {
	if store == nil {
		return childagent.NewQuestionPublisher(nil, wake)
	}
	return childagent.NewQuestionPublisher(store, wake)
}

type batchStoreQuestionResolver struct{ store *session.BatchStore }

func (r batchStoreQuestionResolver) ResolveChildQuestions(ctx context.Context, owner, node, child string, token, sequence int64) error {
	return childagent.NewQuestionResolver(r.store).ResolveChildQuestions(ctx, owner, node, child, token, sequence)
}

func (e *batchAgentExecution) parkQuietImpl(ctx context.Context) bool {
	req := e.snapshotExecutionRequest()
	if req.NoChildSelected {
		return true
	}
	if e.deps.Descendants == nil {
		return false
	}
	live, complete := e.deps.Descendants.DescendantsLive(ctx, req)
	return complete && !live
}

// parkAckFailureImpl reverts a permanently refused P ack (CHILD RA2a round
// 4, finding P): the durable question is resolved (bounded-retried with the
// injected per-call wait) and the hold released either way — no strand, no
// leak — and the node settles StateFailed with the P failure summary
// through e.finish (exactly one terminal report).
func (e *batchAgentExecution) parkAckFailureImpl(ctx context.Context, perr error, report func(jobbatch.Result)) {
	if sequence, held := e.scope.state.HeldParkSequence(); held {
		if err := childagent.RetryBounded(ctx, e.deps.ParkRetryWait, func() error { return e.resolvePublishedQuestions(ctx, sequence) }); err != nil {
			slog.Error("batch park: durable question resolution failed after P-ack exhaustion", "node", string(e.nodeID), "seq", sequence, "err", err)
		}
		e.scope.state.ReleaseHeld(sequence)
	}
	e.finish(jobbatch.Result{State: jobbatch.StateFailed, Summary: perr.Error()}, report)
}

func (e *batchAgentExecution) parkAskImpl(ctx context.Context, depth int, question string) error {
	if e.deps.QuestionPublisher == nil {
		return errors.New("batch question: publisher unavailable")
	}
	req := e.snapshotExecutionRequest()
	return childagent.AskWithParkPublication(ctx, depth, question, e.scope.state, e.deps.QuestionPublisher, e.parkQuietImpl,
		childagent.ParkPublication{
			Request: childagent.QuestionSequenceRequest{
				Owner: req.SessionID, RootID: string(e.rootID), NodeID: string(e.nodeID), Token: req.Token, AttemptOrdinal: 1, ChildSessionID: req.ChildSessionID,
			},
			AssistantMessage: tools.GetMessageFromContext(ctx),
			RouteRevision:    e.deps.ParkRouteRevision, // PORT-A: 0 keeps the first-attempt value 1.
		}, batchQuestionPersistenceTimeout)
}

func buildBatchQuestionTools(list []fantasy.AgentTool, ctx context.Context) ([]fantasy.AgentTool, error) {
	return childagent.BuildQuestionTools[batchQuestionContextPort](list, ctx)
}

type batchQuestionContextPort struct{}

func (batchQuestionContextPort) AskFrom(ctx context.Context) (func(context.Context, int, string) (json.RawMessage, error), bool) {
	binding, ok := batchAgentQuestionBindingFrom(ctx)
	return binding.Ask, ok
}
func (batchQuestionContextPort) Depth(ctx context.Context) int { return state.QuestionDepth(ctx) }
func (batchQuestionContextPort) NoRouteError() error           { return batchinst.ErrBatchQuestionNoRoute }

// NOTE: the root admission helpers (batchAdmissionPolicy, batchAdmissionTool,
// batchAdmissionProfile, ValidateSubmit, ValidateAdd, validateBatch,
// validateBatchOwnerPayloads) were relocated verbatim to batch_exec_agent.go
// (2026-12-01 line-count correction); they remain package-private with
// identical bodies.
// ---------------------------------------------------------------------------
// CLI surface wrappers + ports (moved from batch_cli_runtime.go). The bodies
// live in runtime/batch/batchcli; these adapters close over the root-private
// runtime state and the exported *BatchInstall methods delegate verbatim.
// ---------------------------------------------------------------------------
// RecordOwner pairs a CLI-submitted root with its owning session in the
// adapter's compatibility views (same lock as SubmitCLIRef historically).
func (a *batchRunnerAdapter) RecordOwner(root jobbatch.ID, owner string, batch *jobbatch.Batch) {
	a.mu.Lock()
	a.started[root] = batch
	a.owners[root] = owner
	a.mu.Unlock()
}

// OwnerFor reports the session that CLI-submitted this root, or "".
func (a *batchRunnerAdapter) OwnerFor(root jobbatch.ID) string {
	return a.ownerFor(root)
}

// BatchFor returns the in-process Batch of a CLI-submitted root, or nil.
func (a *batchRunnerAdapter) BatchFor(root jobbatch.ID) *jobbatch.Batch {
	return a.batchFor(root)
}

// batchCLIAdmission implements the batchcli.Admission port over the root
// admission helpers (profile conversion, group policy, leaf payload decode).
type batchCLIAdmission struct{ install *BatchInstall }

func (a batchCLIAdmission) Admit(waiter batchinst.RankContext, edges []batchinst.DependencyEdge, specs []jobbatch.Spec, depthAdjust, nodeAdjust int) error {
	if a.install == nil || a.install.Runtime == nil {
		return errors.New("batch CLI: runtime unavailable")
	}
	cfg := a.install.Runtime.cfg
	return validateBatch(cfg.Profile, waiter, edges, specs, cfg.MaxDepth+depthAdjust, cfg.MaxNodes+nodeAdjust, cfg.Resolver)
}

func (batchCLIAdmission) LeafTool() func(json.RawMessage) (string, error) { return batchAdmissionTool }

func (batchCLIAdmission) OwnerPayloads(owner string, spec jobbatch.Spec) error {
	return validateBatchOwnerPayloads(owner, spec)
}

func (batchCLIAdmission) RolePayloads(spec jobbatch.Spec) error {
	return validateBatchRolePayloads(spec)
}

// batchCLIEnv implements the batchcli.Env port over the install's runtime
// identity, output cache fallback, root lease ledger and accepted-sequence
// store.
type batchCLIEnv struct{ install *BatchInstall }

func (e batchCLIEnv) Ready() bool { return e.install != nil && e.install.Runtime != nil }
func (e batchCLIEnv) Runner() *jobbatch.Runner {
	if e.install == nil {
		return nil
	}
	return e.install.Runner
}
func (e batchCLIEnv) Host() string     { return e.install.Runtime.cfg.Host }
func (e batchCLIEnv) RunnerID() string { return e.install.Runtime.cfg.RunnerID }
func (e batchCLIEnv) CachedOutput(node jobbatch.ID, cursor uint64) (jobbatch.OutputChunk, bool) {
	cached, _, _, _, ok := e.install.OutputCache.ReadWithMetadata(node, cursor)
	return cached, ok
}

func (e batchCLIEnv) LeaseAcquire(root jobbatch.ID, owner string) error {
	if e.install.RootLeases == nil {
		return nil
	}
	return e.install.RootLeases.Acquire(root, owner, "", "")
}

func (e batchCLIEnv) LeaseAdopt(root jobbatch.ID, done <-chan struct{}) error {
	if e.install.RootLeases == nil {
		return nil
	}
	return e.install.RootLeases.Adopt(root, done, "", "", nil)
}

func (e batchCLIEnv) Accepted(requestID string) (int64, bool) {
	seq, ok := e.install.cliAccepted[requestID]
	return seq, ok
}

func (e batchCLIEnv) RecordAccepted(requestID string, sequence int64) {
	e.install.cliAccepted[requestID] = sequence
}

// cliService returns the installed CLI component; a nil install yields a nil
// component whose nil-receiver guards reproduce the historical errors.
func (i *BatchInstall) cliService() *batchcli.Service {
	if i == nil {
		return nil
	}
	return i.cli
}

// SubmitCLI submits an explicitly translated tree through the installed Runner.
func (i *BatchInstall) SubmitCLI(ctx context.Context, owner string, spec jobbatch.Spec) (*jobbatch.Batch, error) {
	return i.cliService().SubmitCLI(ctx, owner, spec)
}

// SubmitCLIRef is SubmitCLI with a caller-chosen submit reference.
func (i *BatchInstall) SubmitCLIRef(ctx context.Context, owner string, spec jobbatch.Spec, ref func(root string) string) (*jobbatch.Batch, error) {
	return i.cliService().SubmitCLIRef(ctx, owner, spec, ref)
}

func (i *BatchInstall) OwnsCLI(root jobbatch.ID) bool {
	return i.cliService().OwnsCLI(root)
}

func (i *BatchInstall) CLIOwner(root jobbatch.ID) string {
	return i.cliService().CLIOwner(root)
}

func (i *BatchInstall) commitCLIControl(ctx context.Context, request db.BatchControlRequest) (session.BatchControlAccepted, error) {
	return i.cliService().CommitControl(ctx, request)
}

func (i *BatchInstall) PumpCLIControls(ctx context.Context, owner string, root jobbatch.ID) error {
	return i.cliService().PumpCLIControls(ctx, owner, root)
}

func (i *BatchInstall) RetainCLIConstruction(root jobbatch.ID, release func()) error {
	return i.cliService().RetainCLIConstruction(root, release)
}

// ErrBatchCLIOutputExpired reports that a released leaf's output is no
// longer cached; its persisted outcome is still valid.
var ErrBatchCLIOutputExpired = batchflow.ErrBatchCLIOutputExpired

func (i *BatchInstall) CLIOutput(ctx context.Context, owner string, root, node jobbatch.ID) (jobbatch.OutputChunk, error) {
	return i.cliService().CLIOutput(ctx, owner, root, node)
}

func (i *BatchInstall) ReleaseCLIAfterResult(root jobbatch.ID) error {
	return i.cliService().ReleaseCLIAfterResult(root)
}

func (i *BatchInstall) WaitCLI(ctx context.Context, root jobbatch.ID) (jobbatch.Summary, error) {
	return i.cliService().WaitCLI(ctx, root)
}

// AddCLI admits additions only for roots created by this exact install.
func (i *BatchInstall) AddCLI(ctx context.Context, root, parent jobbatch.ID, items []jobbatch.Spec) error {
	return i.cliService().AddCLI(ctx, root, parent, items)
}
