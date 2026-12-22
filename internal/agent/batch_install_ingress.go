package agent

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchadapter"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchadapter/delegation"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchcore/finalize"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchcore/modelcontrol"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/batchdispatch"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent/state"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchflow"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst/installwire"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchmeta"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/bground"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit/apimode"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	"github.com/PHPCraftdream/rush/internal/agent/safety/notify"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/sync/pubsub"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	sessionnotice "github.com/PHPCraftdream/rush/internal/session/state/sessionnotice"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// R11F (M3): the exported one-authority seam between the app-owned batch
// runtime and the coordinator's tool construction. Everything here is inert
// until BindCoordinatorBatchRuntime is called (flag-on wiring only); with no
// binding the construction code takes the old branch untouched.

type BatchModelControl = installwire.ModelControl[BatchInvocation, modelcontrol.Spec, modelcontrol.Item]

func NewBatchModelControl(runner batchModelRunner, delivery batchDelivery, store *session.BatchStore, live *session.BatchLiveReader, sessions coresession.Service, host, runnerID string, profile *BatchProfile, resolver batchinst.MCPCapabilityResolver, leases ...*batchRootLeaseStore) BatchModelControl {
	return NewInstalledBatchModelControl(runner, delivery, store, live, sessions, host, runnerID, profile, resolver, leases...)
}

func NewBatchModelControlWithResumeDB(runner batchModelRunner, delivery batchDelivery, store *session.BatchStore, live *session.BatchLiveReader, sessions coresession.Service, host, runnerID string, profile *BatchProfile, resolver batchinst.MCPCapabilityResolver, writer *sql.DB, leases ...*batchRootLeaseStore) BatchModelControl {
	return NewInstalledBatchModelControlWithResumeDB(runner, delivery, store, live, sessions, host, runnerID, profile, resolver, writer, leases...)
}

// BatchWorkIngress is the ONE authority for work-tool invocation on the
// flag-on path: validate, attach-or-submit through the engine, deliver once.
type BatchWorkIngress interface {
	// Invoke is batchRuntime.Invoke (R11C ingress API).
	Invoke(ctx context.Context, inv BatchInvocation, leaf fantasy.AgentTool, call fantasy.ToolCall) (fantasy.ToolResponse, error)
	// PinLeafRegistry pins one construction's leaf registry under a fresh
	// identity (pinned-once: an identity is never replaced).
	PinLeafRegistry(registry *toolwrap.PolicyLeafRegistry) (string, error)
	// ResolveLeaf resolves one pinned leaf by registry identity and name.
	ResolveLeaf(registryID, name string) (fantasy.AgentTool, error)
	// Registry returns the pinned registry of an identity (bridge wiring).
	Registry(registryID string) (*toolwrap.PolicyLeafRegistry, error)
}

// batchWorkIngress adapts the unexported R11C runtime plus the M1 registry
// store onto the exported seam.
type batchWorkIngress struct {
	rt           *batchRuntime
	registries   *BatchLeafRegistryStore
	diskBindings *DiskProviderRegistry
	// caps is the same App-owned capability manager (typed alias); it owns
	// construction records and the owner set (R12-H2 §1).
	caps *diskCapabilityManager
}

// NewBatchWorkIngress builds the exported ingress over a dormant runtime.
func NewBatchWorkIngress(rt *batchRuntime, registries *BatchLeafRegistryStore) (BatchWorkIngress, error) {
	var bindings *DiskProviderRegistry
	if rt != nil {
		bindings = rt.cfg.DiskBindings
	}
	return newBatchWorkIngress(rt, registries, bindings, nil)
}

// NewBatchWorkIngressWithDiskBindings injects the owning App's registry.
func NewBatchWorkIngressWithDiskBindings(rt *batchRuntime, registries *BatchLeafRegistryStore, bindings *DiskProviderRegistry) (BatchWorkIngress, error) {
	return newBatchWorkIngress(rt, registries, bindings, func(b *DiskProviderRegistry) { rt.cfg.DiskBindings = b })
}

func newBatchWorkIngress(rt *batchRuntime, registries *BatchLeafRegistryStore, bindings *DiskProviderRegistry, configure func(*DiskProviderRegistry)) (BatchWorkIngress, error) {
	var run installwire.Invoke[BatchInvocation]
	if rt != nil {
		run = rt.Invoke
	}
	var index installwire.RegistryIndex
	if registries != nil {
		index = registries
	}
	wire, err := installwire.NewIngress(run, index, bindings, configure, withDiskProviderRegistry)
	if err != nil {
		return nil, err
	}
	return &batchWorkIngress{rt: rt, registries: registries, diskBindings: wire.DiskBindings, caps: wire.DiskBindings}, nil
}

// Keep the root fixture's fields as the source of truth, including for
// test-only ingress values built without a runtime.
func (b *batchWorkIngress) wire() installwire.Ingress[BatchInvocation, *DiskProviderRegistry] {
	return installwire.Ingress[BatchInvocation, *DiskProviderRegistry]{Run: b.rt.Invoke, Registries: b.registries, DiskBindings: b.diskBindings, WithDiskBindings: withDiskProviderRegistry}
}

func (b *batchWorkIngress) Invoke(ctx context.Context, inv BatchInvocation, leaf fantasy.AgentTool, call fantasy.ToolCall) (fantasy.ToolResponse, error) {
	return b.wire().Invoke(ctx, inv, leaf, call)
}

func (b *batchWorkIngress) PinLeafRegistry(registry *toolwrap.PolicyLeafRegistry) (string, error) {
	return b.wire().PinLeafRegistry(registry)
}

func (b *batchWorkIngress) ResolveLeaf(registryID, name string) (fantasy.AgentTool, error) {
	return b.wire().ResolveLeaf(registryID, name)
}

func (b *batchWorkIngress) Registry(registryID string) (*toolwrap.PolicyLeafRegistry, error) {
	return b.wire().Registry(registryID)
}

func (b *batchWorkIngress) InstallDiskBindings() *DiskProviderRegistry { return b.diskBindings }

func registryForIngress(ingress BatchWorkIngress) *DiskProviderRegistry {
	return installwire.RegistryForIngress[*DiskProviderRegistry, *batchWorkIngress](ingress)
}

// batchCoordinatorBinding is one coordinator's flag-on binding. R11F P1-4:
// it carries NO "latest pinned registry" — the CLI bridge binds to the
// TRUSTED ENCLOSING INVOCATION through a typed context value stamped by the
// agent-family driver (batchBridgeInvocation), so two concurrent invocations
// with different pinned registries can never cross-contaminate.
type batchCoordinatorBinding struct {
	ingress      BatchWorkIngress
	controls     BatchModelControl
	live         *session.BatchLiveReader
	diskBindings *DiskProviderRegistry
	// coord is the coordinator this binding was created for; nil for a
	// binding built without one (test fixtures). It carries ONLY the
	// test-visible delivery window (inlineWindowDisabled) -- never runtime
	// authority, which lives in ingress/controls.
	coord *coordinator
}

func (b *batchCoordinatorBinding) pin(registry *toolwrap.PolicyLeafRegistry) (string, error) {
	return b.ingress.PinLeafRegistry(registry)
}

type batchCoordinatorBindingIndex interface {
	Store(Coordinator, *batchCoordinatorBinding)
	Load(Coordinator) (*batchCoordinatorBinding, bool)
}

var (
	installedBatchBindings   installwire.Bindings[Coordinator, batchCoordinatorBinding]
	coordinatorBatchBindings batchCoordinatorBindingIndex = &installedBatchBindings
	processBatchBinding                                   = installedBatchBindings.ProcessSlot()
)

// BindCoordinatorBatchRuntime binds one coordinator (and, first-wins, the
// process) to the flag-on batch runtime. After this returns, every new tool
// build re-arms its work tools through the ingress; the old async/stall
// wrappers are no longer installed. It fails closed on nil arguments.
func BindCoordinatorBatchRuntime(c Coordinator, ingress BatchWorkIngress) error {
	return installwire.BindCoordinatorRuntime(c, ingress, func(c Coordinator, ingress BatchWorkIngress) error {
		return BindCoordinatorBatchControls(c, ingress, nil)
	})
}

func BindCoordinatorBatchControls(c Coordinator, ingress BatchWorkIngress, controls BatchModelControl, live ...*session.BatchLiveReader) error {
	return BindCoordinatorBatchRuntimeBindings(c, ingress, controls, registryForIngress(ingress), live...)
}

// coordinatorBatchBindingFor returns c's binding, or nil (flag-off).
func coordinatorBatchBindingFor(c *coordinator) *batchCoordinatorBinding {
	if c == nil {
		return nil
	}
	bind, _ := coordinatorBatchBindings.Load(c)
	return bind
}

// coordinatorPrivateFetchIngress returns the coordinator's OWN batch
// binding's ingress (the per-App explicit binding), or nil when the
// coordinator has no binding (flag-off). R12-H2a (P1-3): the agentic_fetch
// tool stamps THIS ingress — never the process-global binding — into the
// sub-agent build context so delegated private-fetch dispatch goes through
// the ONE per-App authority.
func coordinatorPrivateFetchIngress(c *coordinator) BatchWorkIngress {
	return installwire.CoordinatorIngress(coordinatorBatchBindingFor(c), func(bind *batchCoordinatorBinding) BatchWorkIngress { return bind.ingress })
}

// BindRuntimeIngress attaches the App-owned ingress to one install's
// runtime (R12-H2 P1-4) so every leaf env carries it and the agent-family
// driver resolves pinned leaves through the invocation's own authority
// instead of the process-global binding. Called from the app during
// install, before the runtime ever Invokes.
func BindRuntimeIngress(rt *batchRuntime, ingress BatchWorkIngress) {
	if rt == nil || ingress == nil {
		return
	}
	installwire.BindRuntimeIngress(rt.setIngress, ingress)
}

// invokeBatchWithCallContext fills the invocation's per-call identity from
// the call-time context (session, message, model, image support) and hands
// it to the ONE authority. Missing identity fails closed inside Validate.
// A call option carrying a custom (non-OS) DiskProvider carries its
// IMMUTABLE binding handle (minted when the trusted call state was
// created); its opaque ID is stamped into the policy — the ID joins the
// canonical spec payload hash, so live attach with a different binding is
// rejected. A template pinning a binding already keeps it verbatim
// (nested/Add inheritance never re-resolves). A custom provider without a
// handle fails closed; nothing re-mints through a copied options object.
func invokeBatchWithCallContext(ctx context.Context, ingress BatchWorkIngress, tpl BatchInvocation, leaf fantasy.AgentTool, call fantasy.ToolCall) (fantasy.ToolResponse, error) {
	inv := tpl
	inv.SessionID = tools.GetSessionFromContext(ctx)
	inv.MessageID = tools.GetMessageFromContext(ctx)
	inv.CallID = call.ID
	if !inv.AgentDepthSet {
		inv.AgentDepth = DefaultAgentDepth
		inv.AgentDepthSet = true
	}
	if opts := callOptionsFrom(ctx); opts != nil && opts.AgentDepthSet && opts.MaxAgentDepth < inv.AgentDepth {
		inv.AgentDepth = opts.MaxAgentDepth
	}
	if inv.AgentDepth < 0 || inv.AgentDepth > 32 {
		return fantasy.ToolResponse{}, errors.New("agent depth must be between 0 and 32")
	}
	inv.Policy.MessageID = inv.MessageID
	inv.Policy.SupportsImages = tools.GetSupportsImagesFromContext(ctx)
	inv.Policy.ModelName = tools.GetModelNameFromContext(ctx)
	if opts := callOptionsFrom(ctx); opts != nil {
		ctx = withDiskProviderRegistry(ctx, registryForIngress(ingress))
		if inv.Policy.DiskBindingID == "" && tools.IsCustomDiskProvider(opts.DiskProvider) {
			if opts.DiskBindingID == "" {
				return fantasy.ToolResponse{}, fmt.Errorf(
					"%w: a custom disk provider must carry its binding handle before the call options are shared",
					ErrDiskProviderUnavailable)
			}
			inv.Policy.DiskBindingID = opts.DiskBindingID
		}
		inv.Policy.DiskProvider = inv.Policy.DiskBindingID != ""
		if opts.WriteScope != nil {
			inv.Policy.WriteScope = opts.WriteScope.Spec()
		}
	}
	if inv.Policy.DiskProvider && inv.Policy.DiskBindingID == "" {
		return fantasy.ToolResponse{}, ErrDiskProviderUnavailable
	}
	inv.Policy.CustomDisk = strings.TrimSpace(inv.Policy.CustomDisk)
	// The calling session's own answer route — the same rule as the model
	// control (modelInvocationAtCall): an absent marker is a top-level
	// session whose own surface is the established route; a present marker
	// is a batch incarnation inheriting its durable payload value. This
	// adapter is the ordinary direct-call path, so without the stamp a
	// parent-owned `agent` delegation would silently lose the route and a
	// no-route child could mint route-ful leaves.
	inv.QuestionRoute = true
	if route, ok := batchmeta.BatchQuestionRouteFrom(ctx); ok {
		inv.QuestionRoute = route
	}
	return ingress.Invoke(ctx, inv, leaf, call)
}

// batchPinnedInvoke closes the R7d childagent.PinnedInvoke over the ingress and a
// BatchInvocation template. Delegation target for the CLI bridge and the
// agentic_fetch private tools.
func batchPinnedInvoke(ingress BatchWorkIngress, tpl BatchInvocation) childagent.PinnedInvoke {
	return installwire.PinnedInvoke(ingress, tpl, invokeBatchWithCallContext)
}

// Exported aliases so the app package can wire the M1 install deps without
// naming unexported R7 types. Zero values keep the M1 fail-closed shapes.
type (
	BatchAgentDeps             = batchAgentDeps
	BatchAgentRunFactory       = batchAgentRunFactory
	BatchAgentDescendantReader = batchAgentDescendantReader
)

// BatchNonReentrantMCPResolver is the flag-on default MCP admission
// resolver: every MCP tool is admitted as NON-reentrant (io group). A
// reentrant MCP tool therefore always fails closed
// (errBatchReentrantMCPUnannotated), never silently re-enters.
func BatchNonReentrantMCPResolver() installwire.MCPCapabilityResolver {
	return installwire.NonReentrantMCPResolver()
}

// BatchLeafRegistryStore is the pinned R1 registry resolver keyed by the
// invocation's registry identity. Registration is pinned-once: an identity
// can never be replaced, so a live call's leaf set cannot change under it.
// Lookup fails closed on an unknown identity.
type BatchLeafRegistryStore struct {
	store installwire.RegistryStore[batchCredentialEscrow]
}

func (s *BatchLeafRegistryStore) credentialEscrow() *batchCredentialEscrow {
	return s.store.CredentialEscrow(newBatchCredentialEscrow)
}

func NewBatchLeafRegistryStore() *BatchLeafRegistryStore {
	return &BatchLeafRegistryStore{store: installwire.NewRegistryStore(newBatchCredentialEscrow)}
}

func (s *BatchLeafRegistryStore) Register(registryID string, registry *toolwrap.PolicyLeafRegistry) error {
	return s.store.Register(registryID, registry, newBatchCredentialEscrow, func(tool fantasy.AgentTool, escrow *batchCredentialEscrow) fantasy.AgentTool {
		return &batchCredentialLeaf{AgentTool: tool, escrow: escrow}
	})
}

func (s *BatchLeafRegistryStore) Resolve(id string) (*toolwrap.PolicyLeafRegistry, error) {
	return s.store.Resolve(id)
}

func (s *BatchLeafRegistryStore) Delete(id string) { s.store.Delete(id) }
func (s *BatchLeafRegistryStore) Count() int       { return s.store.Count() }

// R11F (M3): coordinator seams of the R7c agent executor family. The M2
// install left batchAgentDeps zero; the flagged install wires
// CoordinatorBatchAgentDeps, whose factory resolves the ENCLOSED
// invocation's pinned "agent" leaf (hooks/restricted retained) through the
// one ingress and runs it as the incarnation's turn loop.

// errBatchCoordinatorNotBound: the flag-on wiring (BindCoordinatorBatchRuntime)
// has not run — the agent family refuses instead of dispatching raw.
var errBatchCoordinatorNotBound = errors.New("batch agent family: no coordinator batch binding (flag-on wiring missing)")

// batchCoordinatorAgentRuns is the R7c run factory over the process binding.
type batchCoordinatorAgentRuns struct{}

// StartAgentTurn launches one incarnation: the pinned delegation leaf runs
// to completion on its own goroutine. R11F round-2 (P1-3): dispatch is by
// the RECORDED tool name (req.Tool) — an "agentic_fetch" payload resolves
// its own pinned leaf and names the call agentic_fetch; an empty name fails
// closed.
func (batchCoordinatorAgentRuns) StartAgentTurn(ctx context.Context, req batchAgentRunRequest, host childagent.Host) (childagent.Turn, error) {
	// R12-H2 P1-4: resolve the pinned leaf through the App-owned ingress
	// carried on the request (the invocation's own authority). The
	// process-global binding is only a fallback for flag-off-adjacent
	// fixtures — NEVER for provider-bound work: a bound incarnation with no
	// request ingress fails closed instead of touching process state.
	ingress := req.Ingress
	if ingress == nil {
		if req.DiskBindingID != "" {
			return nil, ErrDiskProviderUnavailable
		}
		if bind := installwire.ProcessBinding(processBatchBinding); bind != nil {
			ingress = bind.ingress
		}
	}
	if ingress == nil {
		return nil, errBatchCoordinatorNotBound
	}
	if req.RegistryID == "" {
		return nil, fmt.Errorf("%w: batch agent incarnation", errBatchMissingRegistryID)
	}
	if req.Tool == "" {
		// P1-3: fail closed rather than silently dispatching "agent".
		return nil, fmt.Errorf("%w: batch agent incarnation without a recorded tool name", batchinst.ErrBatchUnknownTool)
	}
	leaf, err := ingress.ResolveLeaf(req.RegistryID, req.Tool)
	if err != nil {
		return nil, err
	}
	if req.CallCredentials {
		credentialLeaf, ok := leaf.(interface {
			credentialEscrow() *batchCredentialEscrow
		})
		if !ok {
			return nil, batchadapter.ErrCredentialEscrowMissing
		}
		creds, releaseCredentials, err := credentialLeaf.credentialEscrow().consume(batchCredentialKey{
			registryID: req.RegistryID, sessionID: req.SessionID, messageID: req.MessageID,
			callID: req.ToolCallID, tool: req.Tool,
		}, string(req.NodeID))
		if err != nil {
			return nil, err
		}
		return startBatchAgentTurn(ctx, req, host, leaf, creds, releaseCredentials)
	}
	return startBatchAgentTurn(ctx, req, host, leaf, nil, func() {})
}

func startBatchAgentTurn(ctx context.Context, req batchAgentRunRequest, host childagent.Host, leaf fantasy.AgentTool, creds *CredentialSet, releaseCredentials func()) (childagent.Turn, error) {
	if req.DiskBindingID != "" && batchdispatch.DiskProviderFrom(ctx) == nil {
		releaseCredentials()
		return nil, ErrDiskProviderUnavailable
	}
	if req.AgentDepth < 0 || req.AgentDepth > 32 {
		return nil, errors.New("batch agent depth must be between 0 and 32")
	}
	depth := state.QuestionDepth(ctx) + 1
	if depth <= 0 {
		depth = 1
	}
	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	if req.Policy != nil && req.Policy.RoleContract != nil {
		runCtx = WithCallRoleContract(runCtx, req.Policy.RoleContract)
	}
	if req.SelectedRoleContract != nil {
		runCtx = WithSelectedRoleContract(runCtx, req.SelectedRoleContract)
	}
	if req.CallCredentials {
		runCtx = withCallCredentials(runCtx, creds)
	}
	runCtx = state.WithQuestionContext(runCtx, depth)
	runCtx = withPolicyWriteScope(runCtx, req.Policy)
	// The question marker travels on EVERY batch incarnation's run context
	// (both values), so the per-call child toolset shaping can tell a
	// no-route incarnation from a non-batch one. The held-answer bridge
	// itself is armed ONLY for route-ful incarnations: an unattended
	// batch child never gets a working-looking ask.
	runCtx = batchmeta.WithBatchQuestionRoute(runCtx, req.QuestionRoute)
	if req.QuestionRoute {
		runCtx = withBatchAgentQuestionBinding(runCtx, batchAgentQuestionBinding{Ask: host.Ask, ExportID: req.ExportID})
	}
	tracked := childagent.TrackChild(host, req.ChildSessionID != "")
	lifecycle := state.Lifecycle{NoChildSelected: tracked.NoChildSelected, BindChildSession: tracked.BindChildSession}
	runCtx = state.WithLifecycle(runCtx, lifecycle)
	runCtx = context.WithValue(runCtx, tools.SessionIDContextKey, req.SessionID)
	runCtx = context.WithValue(runCtx, tools.MessageIDContextKey, req.MessageID)
	// P1-4: stamp the TRUSTED enclosing invocation so the CLI bridge binds
	// to THIS invocation's pinned registry (never the latest one).
	runCtx = state.WithBridgeInvocation(runCtx, state.BridgeInvocation{RegistryID: req.RegistryID, MessageID: req.MessageID, AgentDepth: req.AgentDepth, AgentDepthSet: true})
	callOptions, err := WithAgentDepth(runCtx, req.AgentDepth)
	if err != nil {
		cancel()
		releaseCredentials()
		return nil, err
	}
	runCtx = callOptions
	var childScope *buildResourceScope
	var provider tools.DiskProvider
	if req.DiskBindingID != "" {
		provider = batchdispatch.DiskProviderFrom(ctx)
		if provider == nil {
			cancel()
			releaseCredentials()
			return nil, ErrDiskProviderUnavailable
		}
		co := boundCallOptions(provider, req.DiskBindingID, batchDiskRegistryFromContext(ctx))
		co.MaxAgentDepth = req.AgentDepth
		co.AgentDepthSet = true
		co.BuildScope = newBuildResourceScope()
		childScope = co.BuildScope
		runCtx = WithCallOptions(runCtx, co)
	}
	call := fantasy.ToolCall{ID: req.ToolCallID, Name: req.Tool, Input: string(req.Input)}
	// RA2b round 2 (task #378): a resumed attempt continues the EXISTING
	// child session — same durable payload, the executor adds the
	// resume_session_id (the tool-tail flag itself travels the context,
	// never the durable payload).
	if req.ResumeChildSessionID != "" {
		input, inErr := state.ResumeCallInput(req.Input, req.ResumeChildSessionID)
		if inErr != nil {
			cancel()
			releaseCredentials()
			return nil, inErr
		}
		call.Input = input
	}
	return childagent.RunTool(runCtx, cancel, leaf, call, lifecycle.NoChildSelected, childScope.Close, releaseCredentials), nil
}

// CoordinatorBatchAgentDeps builds the flag-on agent-family seams for the
// M1 install (BatchInstallDeps.AgentDeps). Before the process binding runs
// the family fails closed with errBatchCoordinatorNotBound.
// CoordinatorBatchAgentDeps builds the flag-on agent-family seams WITHOUT
// the store-backed descendant reader: DescendantsLive then reports an
// INCOMPLETE read (false, false) — the scope stays open, never an optimistic
// closure. Flagged installs use CoordinatorBatchAgentDepsWithLive (P1-5b).
func CoordinatorBatchAgentDeps() BatchAgentDeps {
	return batchAgentDeps{
		Runs:        batchCoordinatorAgentRuns{},
		Descendants: batchCoordinatorDescendants{},
	}
}

// Background-job completion notices, Phase-4 autonomous idle-resume, busy
// queries, and the web bg-shell auto-turn cap. Bodies moved from
// coordinator_background.go, coordinator_bgshell_cap.go and bgshell_claim.go
// (the drainComponent/wakeComponent host pattern: the component never holds
// the raw *coordinator, only the backgroundHost port); those files keep the
// thin coordinator delegates. The component bodies and their three cohesive
// child-owned ports (wakePort/shellPort/policyPort) now live in
// internal/agent/runtime/bground; this adapter stays in the root and
// satisfies all three ports.
func newBackgroundComponent(c *coordinator) *bground.BackgroundComponent {
	host := coordinatorBackgroundHost{coordinator: c}
	return &bground.BackgroundComponent{Wake: host, Shells: host, Policy: host}
}

type coordinatorBackgroundHost struct{ coordinator *coordinator }

func (h coordinatorBackgroundHost) CoordinatorIsNil() bool { return h.coordinator == nil }
func (h coordinatorBackgroundHost) Cfg() *config.ConfigStore {
	return h.coordinator.cfg
}

func (h coordinatorBackgroundHost) Sessions() coresession.Service {
	return h.coordinator.sessions
}

func (h coordinatorBackgroundHost) SubAgentDrivers() *toolwrap.Registry {
	return h.coordinator.subAgentDrivers
}

func (h coordinatorBackgroundHost) AgentBusy() bool {
	return h.coordinator.currentAgent.IsBusy()
}

func (h coordinatorBackgroundHost) AgentSessionBusy(sessionID string) bool {
	return h.coordinator.currentAgent.IsSessionBusy(sessionID)
}

func (h coordinatorBackgroundHost) NotifyWG() *sync.WaitGroup { return &h.coordinator.notifyWG }
func (h coordinatorBackgroundHost) NotifyCallbackHook() func(context.Context) {
	return h.coordinator.notifyCallbackHook
}

func (h coordinatorBackgroundHost) RecheckWakes() *sync.WaitGroup {
	return &h.coordinator.recheckWakes
}

func (h coordinatorBackgroundHost) AdmitCallback(wg *sync.WaitGroup) (context.Context, bool) {
	return h.coordinator.admitCallback(wg)
}

func (h coordinatorBackgroundHost) WakeSession(ctx context.Context, sessionID string, fact bool) error {
	return h.coordinator.wakeSession(ctx, sessionID, fact)
}

func (h coordinatorBackgroundHost) NoteSubAgentChildRunEnded(sessionID string) {
	h.coordinator.noteSubAgentChildRunEnded(sessionID)
}

func (h coordinatorBackgroundHost) BgShellRowCancelled(sessionID, shellID string) bool {
	return h.coordinator.bgShellRowCancelled(sessionID, shellID)
}

func (h coordinatorBackgroundHost) AddToRecheckSet(sessionID string) {
	h.coordinator.addToRecheckSet(sessionID)
}

func (h coordinatorBackgroundHost) ConsecutiveResume(sessionID string) int {
	return h.coordinator.consecutiveResume(sessionID)
}

func (h coordinatorBackgroundHost) LiveDelegationChildOf(ctx context.Context, parent, child string) (bool, error) {
	return coordinatorBatchCutoverFacts(h.coordinator).LiveDelegationChildOf(ctx, parent, child)
}

func (h coordinatorBackgroundHost) PendingInclusiveDebt(ctx context.Context, sessionID string) (sessionbatch.BatchPendingDebt, error) {
	return coordinatorBatchCutoverFacts(h.coordinator).PendingInclusiveDebt(ctx, sessionID)
}

func (h coordinatorBackgroundHost) BgArrivalLock(ctx context.Context) error {
	return h.coordinator.bgArrival.Lock(ctx)
}
func (h coordinatorBackgroundHost) BgArrivalUnlock() { h.coordinator.bgArrival.Unlock() }
func (h coordinatorBackgroundHost) SessionNoticeStore() *session.SessionNoticeStore {
	return h.coordinator.sessionNoticeStore()
}

func (h coordinatorBackgroundHost) PersistentMode() bool {
	return h.coordinator.persistentMode.Load()
}

func (h coordinatorBackgroundHost) AutonomyEnabled() bool {
	return h.coordinator.autonomyEnabled()
}

func (h coordinatorBackgroundHost) ClaimAutoResumeSlot(sessionID string, rowID int64, eligible bool) bool {
	return h.coordinator.claimAutoResumeSlot(sessionID, rowID, eligible)
}

// ArrivalEnteredSeam surfaces the root test-only hook (bgArrivalEnteredSeam)
// to the moved persistBGShellCompletion body.
func (h coordinatorBackgroundHost) ArrivalEnteredSeam() func(sessionID string) {
	if f := bgArrivalEnteredSeam.Load(); f != nil {
		return *f
	}
	return nil
}

// ArrivalInsertedSeam surfaces the root test-only hook (bgArrivalInsertedSeam)
// to the moved persistBGShellCompletion body.
func (h coordinatorBackgroundHost) ArrivalInsertedSeam() func() {
	if f := bgArrivalInsertedSeam.Load(); f != nil {
		return *f
	}
	return nil
}

func (h coordinatorBackgroundHost) DebtCheckBudget() time.Duration {
	return recheckDebtCheckBudget
}

func (h coordinatorBackgroundHost) PruneOverCap(sessionID string, notices []sessionnotice.PendingNoticeDebt) {
	h.coordinator.arb.PruneOverCap(sessionID, notices)
}

func (h coordinatorBackgroundHost) OverCapCount(sessionID string) int {
	return h.coordinator.arb.OverCapCount(sessionID)
}

// newSubagentsComponent wires the coordinator adapter into the moved
// sub-agent dispatch component (internal/agent/runtime/bground); the adapter
// satisfies all three child-owned ports.
func newSubagentsComponent(c *coordinator) *bground.SubagentsComponent {
	host := coordinatorSubAgentHost{coordinator: c}
	return &bground.SubagentsComponent{Dispatch: host, Models: host, Policy: host}
}

// Thin coordinator delegates for the moved sub-agent component bodies.

func (c *coordinator) runSubAgent(ctx context.Context, params subAgentParams) (fantasy.ToolResponse, error) {
	return newSubagentsComponent(c).RunSubAgent(ctx, params)
}

// inheritBatchQuestionState pins a registered batch delegation's frozen
// question capability onto a freshly built call for the same child
// session, together with the delegation's shaped child toolset. Without
// it, a replacement call built from the parent's context runs the child
// as a non-batch session: the raw ask tool is reachable and descendant
// batch invocations default to route-ful. Top-level sessions (no
// registered driver) and non-batch delegations (no capability on the
// template) are untouched, byte-identical.
func (c *coordinator) inheritBatchQuestionState(ctx context.Context, childSessionID string, call *SessionAgentCall) error {
	return newSubagentsComponent(c).InheritBatchQuestionState(ctx, childSessionID, call)
}

func (c *coordinator) agentFor(sessionID string) SessionAgent {
	return newSubagentsComponent(c).AgentFor(sessionID)
}

func (c *coordinator) releaseDriverIfScopeClosed(childSessionID string) {
	bground.ReleaseDriverIfScopeClosed(newSubagentsComponent(c).Dispatch, childSessionID)
}

func (c *coordinator) releaseDriverGeneration(childSessionID string, generation uint64) {
	bground.ReleaseDriverGeneration(newSubagentsComponent(c).Dispatch, childSessionID, generation)
}

// Exported port-method surface of coordinatorSubAgentHost (the root adapter
// satisfying bground.SubDispatchPort / SubModelPort / SubPolicyPort). Each
// delegates to the same coordinator member its legacy lowercase twin reads.

func (h coordinatorSubAgentHost) ReadyWait() error { return h.coordinator.readyWg.Wait() }

func (h coordinatorSubAgentHost) Sessions() coresession.Service {
	return h.coordinator.sessions
}

func (h coordinatorSubAgentHost) Cfg() *config.ConfigStore { return h.coordinator.cfg }

func (h coordinatorSubAgentHost) Permissions() permission.Service {
	return h.coordinator.permissions
}

func (h coordinatorSubAgentHost) CurrentAgent() SessionAgent {
	return h.coordinator.currentAgent
}

func (h coordinatorSubAgentHost) RunAwaitingAdmission(ctx context.Context, agent SessionAgent, call SessionAgentCall) (result *fantasy.AgentResult, err error, queued bool) {
	return h.coordinator.runAwaitingAdmission(ctx, agent, call)
}

func (h coordinatorSubAgentHost) RunWithUnauthorizedRetry(ctx context.Context, providerCfg config.ProviderConfig, fn func() error, rebuildCall func() error) error {
	return h.coordinator.runWithUnauthorizedRetry(ctx, providerCfg, fn, rebuildCall)
}

func (h coordinatorSubAgentHost) IsUnauthorized(err error) bool {
	return modelkit.IsUnauthorized(err)
}

func (h coordinatorSubAgentHost) NotifyPublisher() pubsub.Publisher[notify.Notification] {
	return h.coordinator.notify
}

func (h coordinatorSubAgentHost) ChildQuestionPreamble(childSessionID string) string {
	return h.coordinator.childQuestionPreamble(childSessionID)
}

func (h coordinatorSubAgentHost) SubAgentDrivers() *toolwrap.Registry {
	return h.coordinator.subAgentDrivers
}

func (h coordinatorSubAgentHost) ResetConsecutiveResume(sessionID string) {
	h.coordinator.resetConsecutiveResume(sessionID)
}

func (h coordinatorSubAgentHost) BatchHeldQuestionResumeHint(ctx context.Context, owner string) string {
	return h.coordinator.batchHeldQuestionResumeHint(ctx, owner)
}

func (h coordinatorSubAgentHost) BatchHeldQuestionResumeRefusal(ctx context.Context, owner, child string) string {
	return h.coordinator.batchHeldQuestionResumeRefusal(ctx, owner, child)
}

func (h coordinatorSubAgentHost) RebuiltChildQuestionState(ctx context.Context, sessionID string) (*agentcall.BatchChildQuestionState, error) {
	return h.coordinator.rebuiltChildQuestionState(ctx, sessionID)
}

func (h coordinatorSubAgentHost) CheckPeakHours(providerCfg config.ProviderConfig) error {
	return checkPeakHours(providerCfg)
}

func (h coordinatorSubAgentHost) CallModelRole(ctx context.Context) config.SelectedModelType {
	return callModelRole(ctx)
}

func (h coordinatorSubAgentHost) ErrUnauthorizedRefreshUnavailable() error {
	return errUnauthorizedRefreshUnavailable
}

func (h coordinatorSubAgentHost) ErrModelProviderNotConfigured() error {
	return errModelProviderNotConfigured
}

func (h coordinatorSubAgentHost) ErrAgentDepthExceeded() error {
	return ErrAgentDepthExceeded
}

func (h coordinatorSubAgentHost) ErrAgentRoleUnconfigured() error {
	return ErrAgentRoleUnconfigured
}

func (h coordinatorSubAgentHost) ErrAgentRoleMismatch() error {
	return ErrAgentRoleMismatch
}

// ChildMessages lists a child session's stored history through the ACTUAL
// message service (bground.SubPolicyPort): the batch tool-tail continuation
// admission gate validates this tail before the child runs.
func (h coordinatorSubAgentHost) ChildMessages(ctx context.Context, sessionID string) ([]message.Message, error) {
	return h.coordinator.messages.List(ctx, sessionID)
}

// BatchChildTools performs the *sessionAgent type assertion the moved
// runSubAgent body used to do inline and shapes the batch child's question
// toolset.
func (h coordinatorSubAgentHost) BatchChildTools(agent SessionAgent, ctx context.Context) []fantasy.AgentTool {
	if sa, ok := agent.(*sessionAgent); ok {
		tools, _ := buildBatchQuestionTools(sa.tools.Copy(), ctx)
		return tools
	}
	return nil
}

func (h coordinatorSubAgentHost) ResolveRequestedDelegationModel(ctx context.Context, cfg *config.Config, parentID string, role RequestedModelRole) (delegation.DelegationRoleModel, error) {
	return h.coordinator.resolveRequestedDelegationModel(ctx, cfg, parentID, role)
}

func (h coordinatorSubAgentHost) BuildModelsFromCfg(ctx context.Context, cfg *config.Config, smartModelCfg, fastModelCfg config.SelectedModel, isSubAgent bool) (Model, Model, error) {
	return h.coordinator.buildModelsFromCfg(ctx, cfg, smartModelCfg, fastModelCfg, isSubAgent)
}

func (h coordinatorSubAgentHost) BuildCredentialModel(ctx context.Context, cfg *config.Config, creds *CredentialSet, choice ModelChoice) (Model, config.ProviderConfig, error) {
	return h.coordinator.buildCredentialModel(ctx, cfg, creds, choice)
}

func (h coordinatorSubAgentHost) ResolveSubAgentModelOverride(ctx context.Context, sessionID string) (*Model, error) {
	return h.coordinator.resolveSubAgentModelOverride(ctx, sessionID)
}

func (h coordinatorSubAgentHost) WorkerSubAgentActiveForCall(ctx context.Context, cfg *config.Config) bool {
	return h.coordinator.workerSubAgentActiveForCall(ctx, cfg)
}

func (h coordinatorSubAgentHost) RefreshSubAgentSlotModel(ctx context.Context, cfg *config.Config, role config.SelectedModelType, model Model) (Model, bool) {
	return h.coordinator.refreshSubAgentSlotModel(ctx, cfg, role, model)
}

func (h coordinatorSubAgentHost) ProviderAPIStore() *apimode.Store { return newProviderAPIStore() }

func (h coordinatorSubAgentHost) RebuildInputs(providerID string) (*config.Config, config.ProviderConfig, error) {
	return h.coordinator.rebuildInputs(providerID)
}

func (h coordinatorSubAgentHost) RebuildPinnedModel(ctx context.Context, cfg *config.Config, model Model, providerCfg config.ProviderConfig, isSubAgent bool) (Model, error) {
	return h.coordinator.rebuildPinnedModel(ctx, cfg, model, providerCfg, isSubAgent)
}

func (h coordinatorSubAgentHost) RefreshOAuth2Token(ctx context.Context, providerCfg config.ProviderConfig) error {
	return h.coordinator.refreshOAuth2Token(ctx, providerCfg)
}

func (h coordinatorSubAgentHost) CallCredentialsFrom(ctx context.Context) *CredentialSet {
	return callCredentialsFrom(ctx)
}

type coordinatorSubAgentHost struct{ coordinator *coordinator }

// A rebuilt delegation has no live answer binding.
func (c *coordinator) rebuiltChildQuestionState(ctx context.Context, sessionID string) (*batchChildQuestionState, error) {
	delegated, err := batchflow.RebuiltChildQuestionState(ctx, sessionID, c.isDurableDelegationChild)
	if err != nil {
		return nil, err
	}
	if !delegated {
		return nil, nil
	}
	return &batchChildQuestionState{Route: false}, nil
}

// Durable run-queue call rebuild and execution for the RunQueuePump.
// Extracted from coordinator_interrupt.go — pure code move, bodies unchanged.

// batchRootHoldSourceAdapter adapts the agent-root disk cluster
// (DiskProviderRegistry/diskCapabilityManager and
// BatchRootLeaseStore/batchRootLeaseStore) to the child-owned
// finalize.BatchRootHoldSource port. The disk cluster files are reshaped by
// another lane and were not edited here; this adapter is the only reach-in.
type batchRootHoldSourceAdapter struct {
	leases *BatchRootLeaseStore
	caps   *DiskProviderRegistry
}

func (a batchRootHoldSourceAdapter) OwnerKeys(kinds ...finalize.BatchRootHoldOwnerKind) []finalize.BatchRootHoldOwnerKey {
	rootKinds := make([]diskOwnerKind, len(kinds))
	for i, kind := range kinds {
		rootKinds[i] = diskOwnerKind(kind)
	}
	keys := diskOwnerKeysOfKind(a.caps, rootKinds...)
	out := make([]finalize.BatchRootHoldOwnerKey, len(keys))
	for i, key := range keys {
		out[i] = finalize.BatchRootHoldOwnerKey{
			Kind:     finalize.BatchRootHoldOwnerKind(key.kind),
			Instance: key.instance,
		}
	}
	return out
}

func (a batchRootHoldSourceAdapter) LeaseRoots() map[jobbatch.ID]struct{} {
	return batchRootLeaseRoots(a.leases)
}

func (a batchRootHoldSourceAdapter) OwnerForRoot(root jobbatch.ID) string {
	return a.leases.OwnerForRoot(root)
}

// NewFinalizationBatchRootHoldsProviderForInstall wires the provider to one
// installed batch runtime: live holds come from install.DiskBindings and
// attribution from install.RootLeases — the lease ledger the install's
// acquire call sites record owners into. RunnerHandle and any ownerFor
// delegate are no longer consulted. All fields are nil-guarded: a nil
// install or a dormant install (nil registries) fails closed at call time,
// never panics.
func NewFinalizationBatchRootHoldsProviderForInstall(install *BatchInstall) session.FinalizationHoldsProvider {
	var leases *BatchRootLeaseStore
	var caps *DiskProviderRegistry
	if install != nil {
		leases, caps = install.RootLeases, install.DiskBindings
	}
	return NewFinalizationBatchRootHoldsProvider(leases, caps)
}

// NewFinalizationTrackedProcessHoldsProvider counts the tracked process
// trees; the body is child-owned by
// runtime/batch/batchcore/finalize.NewFinalizationTrackedProcessHoldsProvider
// (task 225 finalwiring lane), including its full no-self-deadlock evidence
// comment. This agent-root function keeps the outside-package identity.
func NewFinalizationTrackedProcessHoldsProvider() session.FinalizationHoldsProvider {
	return finalize.NewFinalizationTrackedProcessHoldsProvider()
}
