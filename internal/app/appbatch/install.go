package appbatch

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchlife"
	"github.com/PHPCraftdream/rush/internal/kit/diag/version"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/google/uuid"
)

// EffectInstall is the explicit typed opt-in for the EFFECT gate. Zero means
// OFF; there is no config/env knob.
type EffectInstall struct {
	Enable   bool
	Adapters *batchexec.AdapterRegistry
}

// ExactModelAnswerInstall is the explicit typed opt-in for the exact-model-
// answer route: when ON, the batch install additionally builds the exact
// parked-question answerer beside the legacy held-answer sink and inject_agent
// may address ONE held question by its full published identity. Zero means
// OFF: every behavior, model-visible string and hash stays byte-identical to
// the legacy path. No config key, no env.
type ExactModelAnswerInstall struct {
	Enable bool
}

// ParkResumeInstall is the explicit typed opt-in for the attached park-resume
// profile (task #480 PORT-A). When ON, the install binds together: ONE late
// Runner park port (the runner adapter), ONE *childagent.ResumeRegistry shared
// by the child executor and the exact answer sink, the exact store consume
// callback, and the pre-bound authenticated endpoint + route revision the
// answers forward through. Every piece is required together; an incomplete
// composition or an exact-sink setup failure is a typed install error BEFORE
// any launch — never a legacy-sink or channel-hold fallback. Zero (and the
// default App literal) keeps everything OFF and byte-identical.
type ParkResumeInstall struct {
	Enable        bool
	Endpoint      childagent.ResumeEndpoint
	RouteRevision int64 // must be > 1: the constant 1 is the first-attempt value.
	// Principal is the human who answers parked questions; zero keeps the owner session.
	Principal resume.RoutePrincipal
	// NoOwnerTurns stops batch events from starting model turns of owner
	// sessions: the questions go to a person, not to the owner's model.
	NoOwnerTurns bool
	// Owners names whose leaves park.
	Owners ParkOwners
}

// ParkOwners names whose leaves park. Any value but ParkEveryOwner is a server
// profile: the other sessions keep the live hold, an accepted answer continues
// the step in this process, and a question is offered once its step is parked.
type ParkOwners int

const (
	// ParkEveryOwner parks every session's leaves and refuses nested asks.
	ParkEveryOwner ParkOwners = iota
	// ParkServiceOwners parks leaves of API service sessions.
	ParkServiceOwners
	// ParkChatOwners parks leaves of chat sessions that have no parent: a page
	// answers only for the session it has open.
	ParkChatOwners
)

// parkRouteRevision is the route fence of a parked question under the built-in
// profiles; 1 is the first-attempt value.
const parkRouteRevision = 2

// LocalParkResume is the profile of a one-shot CLI process that runs or resumes
// a durable batch: the local operator answers.
func LocalParkResume() (ParkResumeInstall, error) {
	principal, err := LocalOperatorPrincipalChecked()
	if err != nil {
		return ParkResumeInstall{}, newCapabilityRefusal(CapsReasonIdentityUnavailable, err)
	}
	return ParkResumeInstall{
		Enable: true,
		Endpoint: childagent.ResumeEndpoint{
			Kind: jobbatch.StampEndpointInvokingProcess, Address: "local", Authenticated: true,
		},
		RouteRevision: parkRouteRevision,
		Principal:     principal,
		NoOwnerTurns:  true,
	}, nil
}

// ServedParkResume is the profile of a server process. Only batches of API
// service sessions park: the token holder answers, as that session, and no
// model turn runs for it (the default of apiServiceOwner).
func ServedParkResume() ParkResumeInstall {
	return ParkResumeInstall{
		Enable: true,
		Endpoint: childagent.ResumeEndpoint{
			Kind: jobbatch.StampEndpointInvokingProcess, Address: "local", Authenticated: true,
		},
		RouteRevision: parkRouteRevision,
		Owners:        ParkServiceOwners,
	}
}

// WebParkResume is the profile of `rush web`: sub-agents of a top-level chat
// session park. The person on the page and the chat model both answer as that
// session, and the first stored answer wins.
func WebParkResume() ParkResumeInstall {
	profile := ServedParkResume()
	profile.Owners = ParkChatOwners
	return profile
}

// DurableCapabilities is the durable-batch port of one App: real with the
// park-resume profile attached, refusing without it.
func DurableCapabilities(p BatchCLIParams) DurableBatchCapabilities {
	if p.BatchInstall == nil || p.BatchInstall() == nil || p.BatchInstall().ParkResumeRegistry() == nil {
		return ProductionDurableCapabilities
	}
	return attachedDurableCaps{p}
}

type attachedDurableCaps struct{ p BatchCLIParams }

func (c attachedDurableCaps) DurableStore(ctx context.Context) (*sql.DB, *CapabilityRefusal) {
	writer, hs := CutoverWriter(c.p), BatchHostStore(c.p)
	if DataDirectory(c.p) == "" || writer == nil || hs == nil {
		return nil, newCapabilityRefusal(CapsReasonStoreNotPersistent, nil)
	}
	// A handoff names this host; without its lock file nothing can take over.
	if _, err := hs.EnsureHost(ctx); err != nil {
		return nil, newCapabilityRefusal(CapsReasonStoreNotPersistent, err)
	}
	return writer, nil
}

// Host labels in async_hosts. Older builds register unfencedHostLabel, so a
// running one is told apart from a build that obeys the writer fence.
const (
	unfencedHostLabel = "app"
	appHostLabel      = "app/fenced"
)

// CompatibleWriters refuses while a process of an older build runs on the data
// directory: it passed its store check before any fence existed. One started
// after the first durable batch is refused by the store itself
// (migrater.FenceOlderWritersSQL).
func (c attachedDurableCaps) CompatibleWriters(ctx context.Context) ([]string, *CapabilityRefusal) {
	writer, ref := c.DurableStore(ctx)
	if ref != nil {
		return nil, ref
	}
	hosts, err := db.New(writer).ListAsyncHostRows(ctx)
	if err != nil {
		return nil, newCapabilityRefusal(CapsReasonWritersIncompatible, err)
	}
	probe := session.BatchSharedHostProbe(DataDirectory(c.p))
	for _, h := range hosts {
		if h.Label != unfencedHostLabel {
			continue
		}
		// An unreadable lock counts as running.
		if status, _ := probe(h.ID); status != sessionhosts.HostStatusDead {
			return nil, newCapabilityRefusal(CapsReasonWritersIncompatible, fmt.Errorf(
				"a process of an older Rush build (pid %d) uses this data directory; stop it and retry", h.Pid))
		}
	}
	return []string{version.Version}, nil
}

func (c attachedDurableCaps) ParkRestore(context.Context) (DurableParkRestore, *CapabilityRefusal) {
	port := c.p.BatchInstall().ParkResumePort()
	if port == nil {
		return DurableParkRestore{}, newCapabilityRefusal(CapsReasonParkUnavailable, nil)
	}
	return DurableParkRestore{Park: port, Consume: resume.Consume}, nil
}

func (c attachedDurableCaps) LeafBindings(ctx context.Context, spec jobbatch.Spec) *CapabilityRefusal {
	if c.p.Coord == nil || c.p.Coord() == nil {
		return newCapabilityRefusal(CapsReasonBindingsUnavailable, errors.New("no agent coordinator"))
	}
	if _, err := agent.AdmitBatchRoleContracts(ctx, c.p.Coord(), spec); err != nil {
		return newCapabilityRefusal(CapsReasonBindingsUnavailable, err)
	}
	return nil
}

// ErrParkResumeIncomplete is the typed refusal for an incomplete attached
// park-resume composition or a failed exact-sink setup under that profile.
var ErrParkResumeIncomplete = errors.New("batch park resume: incomplete install composition")

// InstallParams is the explicit input of the Sh5 install port:
// InstallRuntime, ReleaseBatchRuntimeGate and their release seams.
type InstallParams struct {
	CLI                    BatchCLIParams
	Effects                EffectInstall
	ExactModelAnswer       ExactModelAnswerInstall
	ParkResume             ParkResumeInstall
	HostEnsure             func(context.Context) (string, error)
	HostRelease            func(context.Context) error
	HostReleaseKeepLock    func()
	DrainResidual          func()
	HandleFaultOutput      func(error)
	ReleaseWriter          func() error
	FinalizationAuth       func() *agent.FinalizationAuthorityRegistry
	GetBatchHeldAnswerSink func() agent.BatchHeldAnswerSink
	SetBatchHeldAnswerSink func(agent.BatchHeldAnswerSink)
	SetBatchWorkIngress    func(agent.BatchWorkIngress)
	SetBatchModelControl   func(agent.BatchModelControl)
	SetBatchLiveReader     func(*session.BatchLiveReader)
	SetBatchRuntime        func(*BatchRuntime)
	SetBatchInstall        func(*agent.BatchInstall)
	RuntimeConfigHook      func(*BatchRuntimeConfig)
	InstallDepsHook        func(*agent.BatchInstallDeps)
	InstallWiringHook      func(agent.BatchInstallDeps)
}

// R11F (M2) batch-runtime installation: App.New builds the batch runtime
// via the M1 factory unconditionally for every persisted agent-setup App,
// and the shutdown path replaces the "release host identity and writer on
// agent-idle" sites with the R11E drain gate (BatchRuntime.DrainAndRelease).
// BatchDrainTimeout bounds the Runner drain inside an ordinary
// (graceful) App shutdown. A Close that outlives it makes the gate retain
// the still-draining host identity and writer and report Forced — the same
// verdict the agent CancelAll grace produces, and the same consequence:
// the caller must exit its process. 5s matches the per-cleanup shutdownCtx
// budget of releaseResources.
const BatchDrainTimeout = 5 * time.Second

// applyEffectWiring installs the durable EFFECT ledger ONLY for an explicit
// typed opt-in, using the App DB writer. Default off passes no ledger.
func applyEffectWiring(p InstallParams, deps *agent.BatchInstallDeps) error {
	if !p.Effects.Enable {
		if deps.EffectLedger != nil {
			return errors.New("batch install: effect ledger requires the typed opt-in")
		}
		return nil
	}
	if deps.EffectLedger != nil {
		return errors.New("batch install: effect ledger already set")
	}
	writer := p.CLI.DB()
	if writer == nil {
		return errors.New("batch runtime factory: no db writer")
	}
	deps.EffectLedger = resume.EffectRecorder{Conn: writer}
	deps.Adapters = p.Effects.Adapters
	return nil
}

// arms its fault watcher. It fails closed: any missing resource surfaces as
// a New error — the process never silently continues with a half-installed
// runtime. Caller must have ensured agent setup and a non-empty data dir.
func InstallRuntime(p InstallParams, ctx context.Context) error {
	if p.CLI.BatchRuntime() != nil {
		// First wins: one install, one authority per App. A second call
		// (only possible from tests/re-entry) never swaps the Runner.
		return nil
	}
	// R11F (M3): the commit-hook identity must exist BEFORE the first Claim,
	// so the install registers the host up front (HostID() is empty until
	// the lazy ensureHost registration). The identity is the job-independent
	// HostStore's.
	host, err := p.HostEnsure(ctx)
	if err != nil {
		return err
	}
	deps := agent.BatchInstallDeps{
		// R11F round-2 (P1-1) decision — delivery ownership: the install
		// carries NO fixed owner. Owner=host was an FK violation on the
		// first Submit (batch_nodes.owner_session_id REFERENCES
		// sessions(id); async_hosts rows are not sessions). The commit hook
		// resolves every Submit's owner from the INVOKING session carried
		// in the spec payload (BatchCommitIdentity.OwnerFor); deliveries
		// and elections fence by the invocation's session
		// (batchDeliveryImpl.owner); Host stays ONLY the fence identity.
		Host: host, RunnerID: uuid.NewString(),
		DiskBindings: agent.NewDiskProviderRegistry(),
	}
	// W1c: the flag-on registry must exist before the batch install so the
	// commit-hook identity carries the same lookup the finalization wiring
	// registers authorities into. Flag off: nil, byte-identical install.
	if registry := p.FinalizationAuth(); registry != nil {
		deps.FinalizationAuthorityFor = registry.Lookup
	}
	if p.InstallDepsHook != nil {
		p.InstallDepsHook(&deps)
	}
	if err := applyEffectWiring(p, &deps); err != nil {
		return err
	}
	if err := applyParkResumeWiring(p, &deps); err != nil { // PORT-A: refuse incomplete composition BEFORE any launch.
		return err
	}
	factory, err := NewBatchRuntimeFactory(p, deps)
	if err != nil {
		return err
	}
	p.CLI.SetBatchTimeoutWake(NewTimeoutWakeDispatcher())
	// Ordinary completions ride the same bounded dispatcher: the commit
	// hook enqueues the touched root (nonblocking, off the Runner commit
	// stack); the dispatcher resolves the owner from the durable row and
	// hands it to the coordinator's existing wake gates. The dispatcher
	// is NOT a delivery authority — the durable selected notice stays
	// the only fact; the wake only schedules the reaction turn.
	p.CLI.BatchTimeoutWake().SetRootOwner(CompletionRootOwner(p.CLI))
	skipOwner := apiServiceOwner(p.CLI)
	if p.ParkResume.Enable && p.ParkResume.NoOwnerTurns {
		skipOwner = func(context.Context, string) bool { return true }
	}
	p.CLI.BatchTimeoutWake().setSkipOwner(skipOwner)
	factory.wake = p.CLI.BatchTimeoutWake().Wake
	factory.Deps.CompletionWake = p.CLI.BatchTimeoutWake().WakeCompletion
	factory.Deps.QuestionWake = p.CLI.BatchTimeoutWake().Wake
	if p.InstallWiringHook != nil {
		p.InstallWiringHook(factory.Deps)
	}
	if factory.Deps.Profile == nil {
		profile, perr := agent.NewBatchProfileDefault()
		if perr != nil {
			if wake := p.CLI.BatchTimeoutWake(); wake != nil {
				wake.Stop()
				p.CLI.SetBatchTimeoutWake(nil)
			}
			return perr
		}
		factory.Deps.Profile = profile
	}
	if factory.Deps.Registries == nil {
		factory.Deps.Registries = agent.NewBatchLeafRegistryStore()
	}
	if p.ParkResume.Enable {
		factory.Deps.AgentDeps.ReadParkAnswer, factory.Deps.AgentDeps.ReadParkImages = parkReaders(factory.Deps.Store, CutoverWriter(p.CLI))
	}
	rt, install, err := factory.Build(ctx)
	if err != nil {
		if wake := p.CLI.BatchTimeoutWake(); wake != nil {
			wake.Stop()
			p.CLI.SetBatchTimeoutWake(nil)
		}
		return err
	}
	// Held-question inject bridge (D1): with a live Runner and writer,
	// install the sink inject_agent uses to release a child's
	// CURRENT-incarnation held question through Runner.Inject.
	bindSink := func() error {
		runner := install.Runner
		sink, serr := agent.NewBatchHeldAnswerSink(CutoverWriter(p.CLI), runner)
		if serr != nil {
			if p.ParkResume.Enable { // PORT-A: never fall back under the attached profile.
				return fmt.Errorf("%w: held-answer sink: %v", ErrParkResumeIncomplete, serr)
			}
			slog.Warn("app: batch held-answer sink unavailable; inject_agent keeps the legacy path", "err", serr)
			return nil
		}
		bound, berr := exactOrLegacySink(p.ExactModelAnswer.Enable, p.ParkResume.Enable, sink, func() (agent.BatchHeldAnswerSink, error) {
			wd := factory.Deps
			if p.ParkResume.Enable { // PORT-A: the attached pieces live on the install's own deps copy.
				wd.AgentDeps.Park = install.RunnerHandle
				wd.AgentDeps.ParkRegistry = deps.ParkResume.Registry
			}
			return newExactCapableSink(CutoverWriter(p.CLI), runner, wd)
		})
		if berr != nil {
			return berr
		}
		p.SetBatchHeldAnswerSink(batchlife.RouteHeldAnswerSink(bound, factory.Deps.Store.TreeWriter))
		return nil
	}
	stopWake := func() {
		if wake := p.CLI.BatchTimeoutWake(); wake != nil {
			wake.Stop()
			p.CLI.SetBatchTimeoutWake(nil)
		}
	}
	// PORT-A (task #480): obtain the runner BEFORE any Set* hook or
	// rt.Start() — BuildRunner is idempotent (first-wins; Start reuses it) —
	// and bind the sink BEFORE any launch. A build or sink failure under the
	// attached profile is the typed refusal BEFORE any launch. The Runner
	// host context is Background, as in the RunnerFactory below: the install
	// ctx ending must not close a live Runner.
	if p.ParkResume.Enable {
		if _, berr := install.BuildRunner(context.Background()); berr != nil {
			stopWake()
			return fmt.Errorf("%w: runner build: %w", ErrParkResumeIncomplete, berr)
		}
		if serr := bindSink(); serr != nil {
			stopWake()
			return serr
		}
	}
	// R11F (M3): the exported one-authority ingress seam over the installed
	// runtime; InitCoderAgent binds it to the coordinator.
	ingress, err := agent.NewBatchWorkIngressWithDiskBindings(install.Runtime, factory.Deps.Registries, install.DiskBindings)
	if err != nil {
		if wake := p.CLI.BatchTimeoutWake(); wake != nil {
			wake.Stop()
			p.CLI.SetBatchTimeoutWake(nil)
		}
		return err
	}
	p.SetBatchWorkIngress(ingress)
	// R12-H2 P1-2/P1-4: bind the ingress into the runtime so batchLeafEnv
	// carries it — without this, provider-bound delegation fails closed.
	agent.BindRuntimeIngress(install.Runtime, p.CLI.BatchWorkIngress())
	p.SetBatchModelControl(agent.NewBatchModelControlWithResumeDB(install.RunnerHandle, install.Delivery, factory.Deps.Store, factory.live, p.CLI.Sessions(), factory.Deps.Host, factory.Deps.RunnerID, factory.Deps.Profile, factory.Deps.Resolver, factory.Writer, install.RootLeases))
	p.SetBatchLiveReader(factory.live)
	// Wire the R11E release seams onto the gate BEFORE the watcher starts:
	// RetainHostIdentity mirrors the forced path's CloseKeepLock,
	// ReleaseHostIdentity the graceful Close, and ReleaseWriter the
	// generation-safe per-reference DB release of releaseResources.
	// Host release goes through the HostStore -- CloseKeepLock pins the OS
	// lock, Close deletes via DeleteAsyncHostIfNoNodes, never async_jobs.
	rt.Config.BeforeExit = p.HandleFaultOutput
	rt.Config.RetainHostIdentity = p.HostReleaseKeepLock
	rt.Config.ReleaseHostIdentity = func(ctx context.Context) error {
		// R12-H2 §1.3: residual construction scopes close AFTER the
		// disposal drain and BEFORE host/writer release (the gate's
		// release order is host, then writer). Forced shutdown and the
		// fault fence never reach this seam, so the manager's remaining
		// owners are retained until process exit.
		p.DrainResidual()
		return p.HostRelease(ctx)
	}
	rt.Config.ReleaseWriter = func(ctx context.Context) error {
		return p.ReleaseWriter()
	}
	if p.RuntimeConfigHook != nil {
		p.RuntimeConfigHook(&rt.Config)
	}
	rt.Config.TimeoutCheckin = batchTimeoutWakeRuntime{checkin: rt.Config.TimeoutCheckin, dispatch: p.CLI.BatchTimeoutWake()}
	p.SetBatchRuntime(rt)
	p.SetBatchInstall(install)
	// Start arms the fault watcher (idempotent; SetRunner already ran inside
	// build — Start and SetRunner are order-independent).
	rt.Start()
	// Legacy held-question bridge (unchanged order): after Start constructs
	// the Runner through the RunnerFactory; a runnerless legacy install
	// (Start logged the RunnerFactory failure) leaves the sink nil and
	// inject_agent keeps its legacy behaviour byte-identically.
	if !p.ParkResume.Enable {
		if runner := install.Runner; runner != nil {
			if serr := bindSink(); serr != nil { // legacy: exactOrLegacySink never errors when not attached.
				stopWake()
				return serr
			}
		}
	}
	// H4 W2: arm the App-owned dead-host maintenance (startup pass + 60s
	// periodic pass) alongside the fault watcher. Covers CLI, server and
	// SDK hosts; stopped and joined by releaseResources.
	StartBatchMaintenance(p.CLI)
	slog.Info("app: batch runtime installed", "host", host)
	return nil
}

// DrainResidualConstructions closes residual construction scopes on the
// graceful path only: construction records whose only remaining owners are
// their Construction pins are dropped (R12-H2 §1.3) — the forced path never
// calls this, retaining the manager and its owners until process exit.
func DrainResidualConstructions(p BatchCLIParams) {
	if p.BatchInstall() != nil {
		p.BatchInstall().DrainDiskBindings()
	}
}

// ReleaseBatchRuntimeGate is the replacement for the "release host
// identity and writer on agent-idle" block of releaseResources: the Runner
// drains first, then host identity, then writer — all inside
// DrainAndRelease. It returns the (possibly promoted) stillBusy verdict.
//
//   - Graceful (stillBusy=false): drain bounded by BatchDrainTimeout;
//     a Close timeout or fault fence retains the draining resources and
//     promotes the shutdown to Forced — the DB block below then skips the
//     release exactly like the forced path.
//   - Forced (stillBusy=true): the watcher is disarmed, the host lock is
//     kept (CloseKeepLock) and the DB is never touched.
func ReleaseBatchRuntimeGate(p InstallParams, ctx context.Context, stillBusy bool, record func(error)) bool {
	// Disarm the held-question inject bridge first: once the drain begins no
	// answer may be routed into a draining Runner (the sink lookup is gone,
	// so a racing inject_agent takes the legacy path instead).
	// Close first: a sink already loaded by an in-flight inject_agent must
	// fail deterministically (jobbatch.ErrReleased-shaped) instead of
	// delivering into the draining Runner or silently degrading to the
	// mailbox with a half-delivered answer.
	if sink := p.GetBatchHeldAnswerSink(); sink != nil {
		sink.Close()
	}
	agent.SetCoordinatorBatchHeldAnswerSink(p.CLI.Coord(), nil)
	p.SetBatchHeldAnswerSink(nil)
	rt := p.CLI.BatchRuntime()
	if rt == nil {
		if wake := p.CLI.BatchTimeoutWake(); wake != nil {
			wake.Stop()
			p.CLI.SetBatchTimeoutWake(nil)
		}
		// Defensive: an App without an installed runtime must never take
		// this path; retain the host identity if it somehow does.
		p.HostReleaseKeepLock()
		return stillBusy
	}
	if stillBusy {
		rt.Stop()
		p.HostReleaseKeepLock()
		return true
	}
	rt.Stop()
	res := rt.DrainAndRelease(ctx, BatchDrainTimeout)
	if res.Err != nil {
		record(res.Err)
	}
	if res.Forced {
		slog.Warn("app: batch drain forced - host identity and writer retained; caller must exit the process")
		return true
	}
	return false
}

// R11F app factory (dormant): assembles the batch runtime from App-owned
// resources. Nothing here touches the database, starts a watcher or registers
// a session — Start arms the fault watcher, and no Runner input exists until
// a session invokes the ingress.

// defaultBatchCommitTimeout is the normal watchdog budget for hooks without
// bounded acquisition retries.
const defaultBatchCommitTimeout = 45 * time.Second

// retryingBatchCommitTimeout is scoped to the App factory's durable batch
// commit hook, whose four SQLite begin waits each honor db.BusyTimeout.
const retryingBatchCommitTimeout = 4*db.BusyTimeout + 20*time.Second

// batchRuntimeFactory builds the R11E BatchRuntime plus the adapted R11C/D
// seams from App-owned resources: the host identity, the DB writer, the
// history service. Host, store and messages come from the App; the remaining
// install deps (profile, pinned registries, runner budgets, agent family
// seams) are supplied by the install wiring (M2/M3).
type BatchRuntimeFactory struct {
	Deps   agent.BatchInstallDeps
	live   *session.BatchLiveReader
	Writer *sql.DB
	wake   func(context.Context, string)
	trees  session.BatchTreeWalk
}

// newBatchRuntimeFactory resolves the App-owned resources. It fails closed
// when the App has no host store or message service (SkipAgentSetup, empty
// data directory): the runtime never installs half-wired.
func NewBatchRuntimeFactory(p InstallParams, deps agent.BatchInstallDeps) (*BatchRuntimeFactory, error) {
	if p.CLI.Owner == nil {
		return nil, errors.New("batch runtime factory: nil app")
	}
	if BatchHostStore(p.CLI) == nil {
		return nil, errors.New("batch runtime factory: no host store (agent setup skipped)")
	}
	if p.CLI.Messages() == nil {
		return nil, errors.New("batch runtime factory: no message service")
	}
	writer := p.CLI.DB()
	if writer == nil {
		return nil, errors.New("batch runtime factory: no db writer")
	}
	if deps.Host == "" {
		if hs := BatchHostStore(p.CLI); hs != nil {
			deps.Host = hs.HostID()
		}
	}
	deps.Store = session.NewBatchStoreWithReader(writer, CutoverReader(p.CLI, writer)).Routed(p.CLI.Sessions())
	deps.Messages = p.CLI.Messages()
	deps.Sessions = p.CLI.Sessions()
	// Package psv: restore legacy supervision arming at the batch started
	// boundary. The coordinator is assigned later by InitCoderAgent, so the
	// getter re-reads it per call; a not-yet-bound coordinator is a no-op.
	deps.ArmSupervision = agent.PsvBatchSupervisionArmingLate(func() agent.Coordinator { return p.CLI.Coord() })
	// R11F (M3): closed defaults so a bare install never builds half-wired.
	// The install keeps its own idempotent guards on top.
	if deps.Profile == nil {
		profile, err := agent.NewBatchProfileDefault()
		if err != nil {
			return nil, err
		}
		deps.Profile = profile
	}
	if deps.Registries == nil {
		deps.Registries = agent.NewBatchLeafRegistryStore()
	}
	if deps.AgentDeps.Runs == nil {
		// R11F round-2 (P1-5b): the install wires the R10a
		// store-backed live-descendant reader over the same writer pool the
		// batch store uses; a nil reader would report an incomplete read
		// forever (scope never closes).
		reader := session.RouteBatchLiveReader(session.NewBatchLiveReader(db.New(writer), p.CLI.DataDir()), p.CLI.Sessions())
		// TxStarter: every live read runs in ONE read-only tx on the writer.
		reader.TxStarter = writer
		// Package S (jb/psc): keep the delegation open through the child's
		// actionable/paced completion-reaction debt (CLIScope) and settle
		// with the child's refreshed final outcome (review 4 §4.3 items
		// 2-3). The coordinator is assigned later by InitCoderAgent, so
		// the facts resolve it lazily per read.
		deps.AgentDeps = agent.CoordinatorBatchAgentDepsWithChildScope(reader,
			agent.PscCoordinatorChildReactionFactsLate(func() agent.Coordinator { return p.CLI.Coord() }))
	}
	if deps.Resolver == nil {
		deps.Resolver = agent.BatchNonReentrantMCPResolver()
	}
	// Engine defaults: jobbatch.NewRunner fails closed on zero budgets, so a
	// bare install gets the documented one-item direct-call shape (mirrors
	// the R11A admission defaults) and ordinary control/commit budgets.
	if deps.Limits.MaxConcurrent <= 0 {
		deps.Limits = jobbatch.Limits{MaxConcurrent: 16, MaxDepth: 8, MaxNodes: 256}
	}
	if deps.ControlTimeout <= 0 {
		deps.ControlTimeout = 60 * time.Second
	}
	if deps.CommitTimeout <= 0 {
		deps.CommitTimeout = retryingBatchCommitTimeout
	}
	if deps.RecordRetention <= 0 {
		deps.RecordRetention = 256
	}
	live := session.RouteBatchLiveReader(session.NewBatchLiveReader(db.New(writer), p.CLI.DataDir()), p.CLI.Sessions())
	// TxStarter: every live read runs in ONE read-only tx on the writer.
	live.TxStarter = writer
	f := &BatchRuntimeFactory{Deps: deps, live: live, Writer: writer, trees: treeWalk(p.CLI.Sessions())}
	return f, nil
}

// build constructs the adapted install and a new DORMANT BatchRuntime
// without a Runner (R11F P1-6): the Runner is constructed by
// BatchRuntime.Start through the wired RunnerFactory, so build has NO side
// effects at all — no engine goroutines, no store row, no notice pull, and
// the fault watcher stays disarmed until Start. The install's ingress stays
// fail-closed until Start constructs the Runner (the runner handle adapter
// refuses Submit until then). Runner construction is idempotent per install
// (BuildRunner first-wins); a faulted or closed App must not call build.
func (f *BatchRuntimeFactory) Build(ctx context.Context) (rt *BatchRuntime, install *agent.BatchInstall, err error) {
	install, err = agent.InstallBatchRuntimeDeferred(ctx, f.Deps)
	if err != nil {
		return nil, nil, fmt.Errorf("batch runtime factory: %w", err)
	}
	checkin := session.NewBatchTimeoutCheckin(f.Writer)
	checkin.SetTreeWalk(f.trees)
	if f.wake != nil {
		checkin.SetWakeFunc(f.wake)
	}
	rt = NewBatchRuntime(BatchRuntimeConfig{CommitHook: install.CommitHook, TimeoutCheckin: checkin})
	rt.CommitDiagnostics = BatchCommitDiagnostics{Writer: f.Writer, Baseline: f.Writer.Stats()}
	// R11F P1-6: Start constructs the Runner from the install's deps before
	// any Invoke can run (Start happens at New-time install; Invoke only
	// after the App is built).
	rt.Config.RunnerFactory = func() (BatchRunner, error) {
		return install.BuildRunner(context.Background())
	}
	return rt, install, nil
}

// applyParkResumeWiring validates the attached park-resume composition
// (PORT-A) BEFORE any launch and binds the shared registry into the install
// deps. OFF (zero value) keeps the install byte-identical.
func applyParkResumeWiring(p InstallParams, deps *agent.BatchInstallDeps) error {
	if !p.ParkResume.Enable {
		return nil
	}
	if p.ParkResume.Endpoint.Kind == "" || p.ParkResume.Endpoint.Address == "" || !p.ParkResume.Endpoint.Authenticated || p.ParkResume.RouteRevision <= 1 {
		return fmt.Errorf("%w: authenticated endpoint and route revision above 1 are required", ErrParkResumeIncomplete)
	}
	if pr := p.ParkResume.Principal; pr != (resume.RoutePrincipal{}) && (pr.Kind != "human" || pr.ID == "") {
		return fmt.Errorf("%w: question principal must be an identified human", ErrParkResumeIncomplete)
	}
	if deps.ParkResume.Registry != nil {
		return errors.New("batch install: park-resume registry already set")
	}
	deps.ParkResume = agent.BatchParkResumeWiring{
		Enable: true, Endpoint: p.ParkResume.Endpoint,
		RouteRevision: p.ParkResume.RouteRevision, Registry: childagent.NewResumeRegistry(),
		Principal: p.ParkResume.Principal,
	}
	switch p.ParkResume.Owners {
	case ParkServiceOwners:
		deps.ParkResume.ParkOwner = apiServiceOwner(p.CLI)
	case ParkChatOwners:
		deps.ParkResume.ParkOwner = chatOwner(p.CLI)
	}
	return nil
}

// chatOwner reports whether owner is a chat session without a parent.
func chatOwner(p BatchCLIParams) func(context.Context, string) bool {
	return func(ctx context.Context, owner string) bool {
		if p.Sessions == nil || p.Sessions() == nil {
			return false
		}
		item, err := p.Sessions().Get(ctx, owner)
		return err == nil && item.ParentSessionID == "" && item.Origin != message.OriginAPIService
	}
}

// exactOrLegacySink picks the held-answer sink to bind: with both opt-ins OFF
// the legacy sink and no exact build at all; the exact-model opt-in alone
// builds the exact-capable sink, or falls back to the legacy sink when the
// exact build fails closed. Under the attached park-resume profile (attached
// ON) an exact build failure is a TYPED error, never a legacy fallback.
func exactOrLegacySink(enable, attached bool, legacy agent.BatchHeldAnswerSink, build func() (agent.BatchHeldAnswerSink, error)) (agent.BatchHeldAnswerSink, error) {
	if !enable && !attached {
		return legacy, nil
	}
	exact, err := build()
	if err != nil {
		if attached {
			return nil, fmt.Errorf("%w: exact answer sink: %v", ErrParkResumeIncomplete, err)
		}
		slog.Warn("app: batch exact answer sink unavailable; inject_agent keeps the legacy path", "err", err)
		return legacy, nil
	}
	return exact, nil
}

// newExactCapableSink wires the exact parked-question answerer (opt-in
// ExactModelAnswer) beside the legacy held-answer sink as ONE binding value.
// Accept/StopProbe run over the batch session store, the read-only receipt
// and park-image rereads over the cutover writer; Park, the resume registry
// and the retry wait come from AgentDeps and stay nil (fail closed) until
// the park half is wired. The sink
// value satisfies both the legacy BatchHeldAnswerSink and the exact
// answerer, so the coordinator's type assertion sees the exact capability.
func newExactCapableSink(writer *sql.DB, runner batchlife.BatchInjectRunner, deps agent.BatchInstallDeps) (agent.BatchHeldAnswerSink, error) {
	if deps.Store == nil || writer == nil {
		return nil, errors.New("batch exact answer: store or writer unavailable")
	}
	store := deps.Store
	_, readImages := parkReaders(store, writer)
	return batchlife.NewBatchHeldAnswerSinkExact(writer, runner, batchlife.ExactAnswerDeps{
		Accept: func(ctx context.Context, owner string, in sessionbatch.BatchAcceptAnswerInput) (resume.Receipt, error) {
			return store.BatchAcceptChildAnswerExact(ctx, owner, in)
		},
		ReplayRead: func(ctx context.Context, owner, childSessionID string, ref resume.QuestionRef) (db.BatchAnswer, bool, error) {
			conn, release, rerr := store.OwnerWriter(ctx, owner, writer)
			if rerr != nil {
				return db.BatchAnswer{}, false, rerr
			}
			defer release()
			q, qerr := db.New(conn).GetBatchQuestion(ctx, db.GetBatchQuestionParams{
				RootID: ref.RootID, NodeID: ref.NodeID, LogicalToken: ref.Token, QuestionSeq: ref.Sequence,
			})
			if qerr != nil || q.OwnerSessionID != owner || q.ChildSessionID != childSessionID {
				return db.BatchAnswer{}, false, nil
			}
			ans, aerr := db.New(conn).GetBatchAnswer(ctx, db.GetBatchAnswerParams{
				RootID: ref.RootID, NodeID: ref.NodeID, LogicalToken: ref.Token, QuestionSeq: ref.Sequence,
			})
			if errors.Is(aerr, sql.ErrNoRows) {
				return db.BatchAnswer{}, false, nil
			}
			if aerr != nil {
				return db.BatchAnswer{}, false, aerr
			}
			return ans, true, nil
		},
		ReadImages: readImages,
		StopProbe: func(ctx context.Context, owner, host, root, node string) (bool, error) {
			rows, err := store.PendingControls(ctx, owner, host, root)
			if err != nil {
				return false, err
			}
			for _, r := range rows {
				if r.Status == "pending" && r.NodeID == node {
					return true, nil
				}
			}
			return false, nil
		},
		Host: deps.Host, Park: deps.AgentDeps.Park, Registry: deps.AgentDeps.ParkRegistry,
		Wait: deps.AgentDeps.ParkRetryWait, DurableOnly: deps.ParkResume.ParkOwner != nil,
	})
}

// exactAnswerer is the coordinator's exact answer of one parked question.
type exactAnswerer interface {
	AnswerBatchQuestionExact(context.Context, string, agent.ExactQuestionAddress, string) (agent.ExactAnswerResult, error)
}

const answerDriveTimeout = 30 * time.Second

// DrivenAccept is the accept of a serving App: the installed exact answer,
// which also continues the parked leaf in this process. Nil keeps the
// store-only accept: under any other profile the answered root is paused, and
// only a resume runs it.
func DrivenAccept(profile ParkResumeInstall, coord agent.Coordinator) AnswerAccept {
	exact, ok := coord.(exactAnswerer)
	if !profile.Enable || profile.Owners == ParkEveryOwner || !ok {
		return nil
	}
	return func(ctx context.Context, owner string, in sessionbatch.BatchAcceptAnswerInput) (resume.Receipt, error) {
		// A caller that hangs up must not strand an accepted answer.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), answerDriveTimeout)
		defer cancel()
		res, err := exact.AnswerBatchQuestionExact(ctx, owner, agent.ExactQuestionAddress{
			Kind: agent.ExactQuestionParked, Ref: in.Ref, ChildSessionID: in.ChildSessionID,
			Depth: int(in.Depth), RouteRevision: in.RouteRevision,
		}, in.Text)
		return res.Receipt, typedAnswerError(err)
	}
}

// typedAnswerError gives the sink's refusals the store sentinels that callers
// already map.
func typedAnswerError(err error) error {
	for _, m := range []struct{ sink, store error }{
		{batchlife.ErrBatchExactNotReady, resume.ErrNotWaiting}, // not parked yet or gone: retry reads again
		{batchlife.ErrBatchExactStaleAddress, resume.ErrRouteStale},
		{batchlife.ErrBatchExactAnswerStopPending, resume.ErrStopRequested},
	} {
		if errors.Is(err, m.sink) {
			return fmt.Errorf("%w: %w", m.store, err)
		}
	}
	return err
}

// parkReaders are the read-only answer and park-image reads of an answer drive.
func parkReaders(store *session.BatchStore, writer *sql.DB) (
	func(context.Context, resume.QuestionRef) (db.BatchAnswer, bool, error),
	func(context.Context, string, string) ([]db.BatchParkImageRow, error),
) {
	answer := func(ctx context.Context, ref resume.QuestionRef) (db.BatchAnswer, bool, error) {
		conn, release, err := store.RootWriter(ctx, ref.RootID, writer)
		if err != nil {
			return db.BatchAnswer{}, false, err
		}
		defer release()
		row, err := db.New(conn).GetBatchAnswer(ctx, db.GetBatchAnswerParams{
			RootID: ref.RootID, NodeID: ref.NodeID, LogicalToken: ref.Token, QuestionSeq: ref.Sequence,
		})
		if errors.Is(err, sql.ErrNoRows) {
			return db.BatchAnswer{}, false, nil
		}
		if err != nil {
			return db.BatchAnswer{}, false, err
		}
		return row, true, nil
	}
	images := func(ctx context.Context, owner, root string) ([]db.BatchParkImageRow, error) {
		conn, release, err := store.OwnerWriter(ctx, owner, writer)
		if err != nil {
			return nil, err
		}
		defer release()
		return db.New(conn).ReadBatchParkImages(ctx, owner, root)
	}
	return answer, images
}
