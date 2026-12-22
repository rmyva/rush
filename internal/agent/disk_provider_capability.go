package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"sync"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/provider/codexprovider"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchcore/finalize"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst/diskport"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchlife"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchmeta"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/drainctl"
	sessionowner "github.com/PHPCraftdream/rush/internal/agent/runtime/exec/sessionowner"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/kit/fs/writescope"
	batchsession "github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/google/uuid"
)

// Process-bound disk provider bindings (R12-H2 §3.2/§3.3): an app/client-
// owned IMMUTABLE mapping of opaque binding IDs onto the caller-supplied
// tools.DiskProvider objects pinned to pending/accepted batch work. The
// mapping is absorbed into the App-owned capability manager
// (disk_provider_capability.go): registration mints a binding with an
// EMPTY owner set; only owner keys retain it, and it is deleted when its
// owner set becomes empty. Binding IDs are minted here and never derived
// from provider contents; providers are never compared (valid provider
// values need not be comparable). Only the opaque ID travels in durable
// invocation metadata — never a pointer, credential or provider state.
// Lookup fails closed with ErrDiskProviderUnavailable; a missing binding
// never falls back to OS disk.
type diskBindingID string

// providerStreamModel stamps each live provider stream, per fantasy step.
type providerStreamModel struct {
	fantasy.LanguageModel
	stall *drainctl.StallClock
}

func (m providerStreamModel) Stream(ctx context.Context, call fantasy.Call) (fantasy.StreamResponse, error) {
	m.stall.MarkStreamOpened()
	diagCtx := codexprovider.WithStreamDiagnostics(ctx, m.stall.RecordStreamEvent, m.stall.RecordWebSocketConnectionAge)
	return m.LanguageModel.Stream(diagCtx, call)
}

// diskBindingEntry is one immutable registration: opaque ID, borrowed
// provider (Rush NEVER closes it), App/host/Runner generation marker, and
// the owner keys that retain it. There is no reference counter — the
// owners map IS the retention state, and the binding dies when it empties.
type diskBindingEntry struct {
	id           diskBindingID
	provider     tools.DiskProvider
	owner        string
	processBound bool
	owners       map[diskOwnerKey]struct{}
}

// DiskProviderRegistry is the exported name of the App-owned capability
// manager. The historical registry API is deliberately reduced to
// registration and fail-closed lookup: all retention is expressed through
// typed owner keys on the manager, never through refs.
type DiskProviderRegistry = diskCapabilityManager

// NewDiskProviderRegistry builds one isolated capability manager instance.
// Hosts inject a distinct instance into each App/runtime.
func NewDiskProviderRegistry() *DiskProviderRegistry {
	return newDiskCapabilityManager()
}

func (m *diskCapabilityManager) OwnerDiagnostics() (owners, constructions int, registries int) {
	if m == nil {
		return 0, 0, 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.owners), len(m.constructions), len(m.constructions)
}

// manager instance is nil.
var ErrNilDiskProviderRegistry = errors.New("disk provider registry: nil registry")

// Register pins provider under a fresh opaque binding ID with an empty
// owner set. A nil provider or the canonical OS disk is refused
// (registerDiskBinding maps those to ""). The owner (app/runtime
// generation) is recorded when known.
func (m *diskCapabilityManager) Register(provider tools.DiskProvider) (string, error) {
	return m.RegisterForOwner("", provider)
}

// RegisterProvider is the host-facing registration API for one app-owned
// manager. CallOptions retain the returned immutable ID for their
// lifetime.
func (m *diskCapabilityManager) RegisterProvider(provider tools.DiskProvider) (string, error) {
	return m.Register(provider)
}

// RegisterForOwner is Register with an explicit owning app/runtime marker.
func (m *diskCapabilityManager) RegisterForOwner(owner string, provider tools.DiskProvider) (string, error) {
	if m == nil {
		return "", ErrNilDiskProviderRegistry
	}
	if !tools.HasDiskProvider(provider) || isNilDiskProvider(provider) || tools.IsOSDisk(provider) {
		return "", errors.New("disk provider registry: only a custom provider is registrable")
	}
	id := diskBindingID(uuid.NewString())
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.bindings == nil {
		m.bindings = make(map[string]*diskBindingEntry)
	}
	if m.owners == nil {
		m.owners = make(map[diskOwnerKey]struct{})
	}
	m.bindings[string(id)] = &diskBindingEntry{id: id, provider: provider, owner: owner, processBound: true, owners: make(map[diskOwnerKey]struct{})}
	return string(id), nil
}

// EnsureUsableDiskProvider reports whether a caller-supplied DiskProvider
// override is safe to touch. A nil interface, the canonical OS disk, or a
// genuinely usable custom provider is accepted; a TYPED-NIL custom provider
// (a non-nil interface holding a nil concrete value, e.g. (*myDisk)(nil))
// is rejected: it passes tools.HasDiskProvider but panics on any method call,
// so it must fail fast BEFORE any disk-touching work (folder-scope
// canonicalization, provider traffic).
func EnsureUsableDiskProvider(provider tools.DiskProvider) error {
	if !tools.HasDiskProvider(provider) || tools.IsOSDisk(provider) {
		return nil
	}
	if isNilDiskProvider(provider) {
		return errors.New("invalid DiskProvider override: the provider is a nil-valued custom DiskProvider (typed nil); supply a usable custom provider or leave RunOverrides.DiskProvider unset")
	}
	return nil
}

func isNilDiskProvider(provider tools.DiskProvider) bool {
	value := reflect.ValueOf(provider)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

// Lookup resolves id to the registered provider. Unknown/released bindings
// fail closed with ErrDiskProviderUnavailable — never nil, never OS disk.
func (m *diskCapabilityManager) Lookup(id string) (tools.DiskProvider, error) {
	if m == nil {
		return nil, fmt.Errorf("%w: nil registry", ErrDiskProviderUnavailable)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	entry, ok := m.bindings[id]
	if !ok || entry == nil || !tools.HasDiskProvider(entry.provider) || isNilDiskProvider(entry.provider) {
		return nil, fmt.Errorf("%w: binding %q", ErrDiskProviderUnavailable, id)
	}
	return entry.provider, nil
}

type diskBindingRegistryContextKey struct{}

// withDiskProviderRegistry carries one App-owned manager through trusted
// coordinator/tool-control context construction (never caller JSON).
func withDiskProviderRegistry(ctx context.Context, registry *DiskProviderRegistry) context.Context {
	return withDiskCapabilityManager(ctx, registry)
}

func batchDiskRegistryFromContext(ctx context.Context) *DiskProviderRegistry {
	return diskCapabilityManagerFrom(ctx)
}

// registerDiskBinding maps a caller DiskProvider onto a required binding ID:
// canonical OS and nil map to ""; a custom provider requires an injected
// app-owned manager, and absence fails closed rather than using a global.
func registerDiskBinding(provider tools.DiskProvider, reg *diskCapabilityManager) (string, error) {
	if !tools.HasDiskProvider(provider) || isNilDiskProvider(provider) || tools.IsOSDisk(provider) {
		return "", nil
	}
	if reg == nil {
		return "", ErrNilDiskProviderRegistry
	}
	return reg.Register(provider)
}

// DiskCapabilityAnchor allows diskport to retain the manager without using it.
func (*diskCapabilityManager) DiskCapabilityAnchor() {}

func diskBindingOwners(caps *DiskProviderRegistry, kind diskOwnerKind) diskport.BindingOwners {
	return diskport.BindingOwners{
		Caps: caps,
		Acquire: func(instance, bindingID string) error {
			return caps.acquire(diskOwnerKey{kind: kind, instance: instance, bindingID: bindingID})
		},
		Release: func(instance, bindingID string) {
			caps.release(diskOwnerKey{kind: kind, instance: instance, bindingID: bindingID})
		},
	}
}

func boundCallOptions(provider tools.DiskProvider, bindingID string, caps *DiskProviderRegistry) *CallOptions {
	return diskport.BoundCallOptions(provider, bindingID, caps)
}

// BindCallDiskProvider initializes trusted call options and returns the Call owner's release token.
func BindCallDiskProvider(caps *DiskProviderRegistry, provider tools.DiskProvider, instance string, opts *CallOptions) (*CallOptions, func(), error) {
	var register func(tools.DiskProvider) (string, error)
	if caps != nil {
		register = caps.RegisterProvider
	}
	return diskport.BindCallDiskProvider(register, diskBindingOwners(caps, diskOwnerCall), provider, instance, opts, ErrNilDiskProviderRegistry)
}

func bindExistingCallDiskBinding(caps *DiskProviderRegistry, bindingID, instance string, opts *CallOptions) (*CallOptions, func(), error) {
	return diskport.BindExistingCallDiskBinding(caps.Lookup, diskBindingOwners(caps, diskOwnerCall), bindingID, instance, opts, ErrDiskProviderUnavailable)
}

// One App-owned capability manager (R12-H2 §1): the SINGLE authority that
// owns every provider binding, every pinned construction record and every
// owner that retains them. There are no separate provider/registry/root
// reference counters — exactly ONE set of typed owner keys, where a key is
// (kind, unique-instance-id, optional binding id, optional registry id).
// Repeated acquisition of the SAME key is idempotent; independent
// acquisitions require independent instance IDs; Release removes exactly
// that key. Deletion decisions happen under the manager lock: a
// construction record is deleted when no owner names its registry, a
// binding is deleted when its owner set is empty. Any diagnostic count is
// derived from the set, never stored.
// diskOwnerKind is the typed kind of one owner key.
type diskOwnerKind string

const (
	// diskOwnerCall retains the provider for one trusted SDK invocation,
	// WITHOUT retaining every previously constructed toolset.
	diskOwnerCall diskOwnerKind = "call"
	// diskOwnerConstruction retains one pinned construction (decorated
	// leaves + policy) while the call/build scope that may still use it is
	// open.
	diskOwnerConstruction diskOwnerKind = "construction"
	// diskOwnerRoot covers accepted-but-not-started children of one root.
	diskOwnerRoot diskOwnerKind = "root"
	// diskOwnerExecution covers one accepted execution until its physical
	// disposal succeeds.
	diskOwnerExecution diskOwnerKind = "execution"
	// diskOwnerContinuation is RESERVED for H2b durable continuations; it
	// is intentionally unused in H2a.
	diskOwnerContinuation diskOwnerKind = "continuation"
)

// diskOwnerKey is one owner. The zero value is never a valid owner.
type diskOwnerKey struct {
	kind      diskOwnerKind
	instance  string
	bindingID string
	// registryID names the construction this owner needs (construction,
	// root and execution owners); empty for call owners.
	registryID string
}

// diskCapabilityManager is the App-owned owner-set authority. Construct
// with newDiskCapabilityManager (NewDiskProviderRegistry keeps the
// historical constructor name for app wiring).
type diskCapabilityManager struct {
	mu            sync.Mutex
	bindings      map[string]*diskBindingEntry
	constructions map[string]*diskConstructionRecord
	owners        map[diskOwnerKey]struct{}
	// dropRegistry deletes one registry identity from the leaf-registry
	// identity index when its construction record dies. It is NOT an
	// ownership counter — only an identity lookup hook.
	dropRegistry func(registryID string)
}

func (m *diskCapabilityManager) ownerCounts() (owners, constructions int) {
	if m == nil {
		return 0, 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.owners), len(m.constructions)
}

// registry: the registry identity plus the binding it was pinned for
// (empty for ordinary OS-disk constructions).
type diskConstructionRecord struct {
	registryID string
	bindingID  string
}

func newDiskCapabilityManager() *diskCapabilityManager {
	return &diskCapabilityManager{
		bindings:      make(map[string]*diskBindingEntry),
		constructions: make(map[string]*diskConstructionRecord),
		owners:        make(map[diskOwnerKey]struct{}),
	}
}

// setRegistryDrop installs the identity-index deletion hook (called once
// during install, before any pin).
func (m *diskCapabilityManager) setRegistryDrop(drop func(registryID string)) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dropRegistry = drop
}

// acquire is idempotent for the SAME key. A key naming a binding or a
// construction fails closed when that capability no longer exists.
func (m *diskCapabilityManager) acquire(key diskOwnerKey) error {
	if m == nil {
		return fmt.Errorf("%w: nil capability manager", ErrDiskProviderUnavailable)
	}
	if key.instance == "" {
		return fmt.Errorf("%w: owner key needs a unique instance id", ErrDiskProviderUnavailable)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if key.bindingID != "" {
		if _, ok := m.bindings[key.bindingID]; !ok {
			return fmt.Errorf("%w: binding %q", ErrDiskProviderUnavailable, key.bindingID)
		}
	}
	if key.registryID != "" && key.kind != diskOwnerConstruction {
		// Root/execution owners name a construction that must exist.
		if _, ok := m.constructions[key.registryID]; !ok {
			return fmt.Errorf("%w: construction %q", ErrDiskProviderUnavailable, key.registryID)
		}
	}
	if key.kind == diskOwnerConstruction {
		if _, ok := m.constructions[key.registryID]; !ok {
			return fmt.Errorf("%w: construction %q", ErrDiskProviderUnavailable, key.registryID)
		}
	}
	m.owners[key] = struct{}{}
	return nil
}

// acquireConstruction pins the construction record (pinned-once) and takes
// one Construction owner atomically. Re-pinning the same identity is
// refused; a second Construction owner on an existing identity is allowed
// (independent instance IDs) and keeps the record alive until every owner
// releases.
func (m *diskCapabilityManager) acquireConstruction(bindingID, registryID string, instance string) error {
	if m == nil || registryID == "" || instance == "" {
		return fmt.Errorf("%w: construction owner needs a registry and instance id", ErrDiskProviderUnavailable)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.constructions[registryID]; ok {
		return fmt.Errorf("disk capability manager: construction %q is already pinned", registryID)
	}
	if bindingID != "" {
		if _, ok := m.bindings[bindingID]; !ok {
			return fmt.Errorf("%w: binding %q", ErrDiskProviderUnavailable, bindingID)
		}
	}
	m.constructions[registryID] = &diskConstructionRecord{registryID: registryID, bindingID: bindingID}
	m.owners[diskOwnerKey{kind: diskOwnerConstruction, instance: instance, bindingID: bindingID, registryID: registryID}] = struct{}{}
	return nil
}

// release removes exactly the given key and then prunes, under the same
// lock: construction records no owner names are deleted (and dropped from
// the identity index); bindings whose owner set is empty are deleted.
func (m *diskCapabilityManager) release(key diskOwnerKey) {
	if m == nil || key.kind == "" || key.instance == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.owners, key)
	m.pruneLocked()
}

// releaseResidualConstructions drops every Construction owner key (graceful
// shutdown: the calls are gone; an unused toolset must not outlive them).
// Root/execution owner KEYS are never touched. Deleting the Construction
// keys even when root/execution owners still name the same registry is
// CORRECT: pruneLocked deletes a construction RECORD only when NO owner
// names its registry, so a registry still named by live root/execution work
// keeps its record (and its identity-index entry) — only the scope-open
// Construction pins are dropped.
func (m *diskCapabilityManager) releaseResidualConstructions() {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for key := range m.owners {
		if key.kind == diskOwnerConstruction {
			delete(m.owners, key)
		}
	}
	m.pruneLocked()
}

// releaseResidualContinuations drops every Continuation owner key (graceful
// shutdown: durable rows are picked up by the next process against ITS OWN
// store, so an in-process Continuation owner must not pin the binding
// forever). Call/Construction/Root/Execution owner KEYS are never touched:
// pruneLocked deletes a binding only when its owner set is empty, so a
// binding still retained by live call or execution work survives.
func (m *diskCapabilityManager) releaseResidualContinuations() {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for key := range m.owners {
		if key.kind == diskOwnerContinuation {
			delete(m.owners, key)
		}
	}
	m.pruneLocked()
}

// pruneLocked applies the deletion rules. Callers hold m.mu.
func (m *diskCapabilityManager) pruneLocked() {
	// Delete a construction record when no owner names its registry.
	for id := range m.constructions {
		if m.registryNamedLocked(id) {
			continue
		}
		delete(m.constructions, id)
		if m.dropRegistry != nil {
			m.dropRegistry(id)
		}
	}
	// Delete a binding when its owner set is empty.
	for id, entry := range m.bindings {
		if m.bindingRetainedLocked(id) {
			continue
		}
		delete(m.bindings, id)
		entry.owners = nil
	}
}

func (m *diskCapabilityManager) registryNamedLocked(registryID string) bool {
	for key := range m.owners {
		if key.registryID == registryID {
			return true
		}
	}
	return false
}

func (m *diskCapabilityManager) bindingRetainedLocked(bindingID string) bool {
	for key := range m.owners {
		if key.bindingID == bindingID {
			return true
		}
	}
	return false
}

// ownerCount is a diagnostic DERIVED from the set — never a stored counter.
func (m *diskCapabilityManager) ownerCount() int {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.owners)
}

// withDiskCapabilityManager carries the App-owned manager through trusted
// coordinator/tool-control context construction (never caller JSON).
func withDiskCapabilityManager(ctx context.Context, manager *diskCapabilityManager) context.Context {
	return context.WithValue(ctx, diskCapabilityManagerContextKey{}, manager)
}

type diskCapabilityManagerContextKey struct{}

func diskCapabilityManagerFrom(ctx context.Context) *diskCapabilityManager {
	manager, _ := ctx.Value(diskCapabilityManagerContextKey{}).(*diskCapabilityManager)
	return manager
}

// Keep the root-facing shape for existing drain, wake and queue callsites.
type preparedContinuation struct {
	port        *diskport.PreparedContinuation
	requirement session.SessionExecutionRequirement
	provider    tools.DiskProvider
	release     func()
}

func (c *coordinator) PrepareContinuation(ctx context.Context, sessionID string, source *session.SessionExecutionRequirement) (*preparedContinuation, error) {
	var load func(context.Context, string) (*session.SessionExecutionRequirement, error)
	if c.execReqs != nil {
		load = c.execReqs.LoadSessionExecutionRequirement
	}
	var lookup func(string) (tools.DiskProvider, error)
	caps := c.diskCaps
	if caps != nil {
		lookup = caps.Lookup
	}
	p, err := diskport.PrepareContinuation(ctx, sessionID, source, load, lookup, continuationOwners(caps), ErrDiskProviderUnavailable)
	if p == nil {
		return nil, err
	}
	return &preparedContinuation{port: p, requirement: p.Requirement, provider: p.Provider, release: p.Release}, nil
}

func (p *preparedContinuation) restorePolicyBaseline(ctx context.Context, sessionID string, opts *CallOptions) (*permission.RunAllowlistSpec, error) {
	return p.port.RestorePolicyBaseline(ctx, sessionID, opts, ErrDiskProviderUnavailable)
}

func (p *preparedContinuation) applyToOptions(opts *CallOptions) { p.port.ApplyToOptions(opts) }

func (p *preparedContinuation) applyTo(call *SessionAgentCall) {
	if p != nil {
		p.port.ApplyTo(call)
	}
}

func continuationOwners(caps *DiskProviderRegistry) diskport.BindingOwners {
	if caps == nil {
		return diskport.BindingOwners{}
	}
	return diskBindingOwners(caps, diskOwnerContinuation)
}

func holdDurableContinuationOwner(caps *DiskProviderRegistry, bindingID, rowKey string) (func(), bool) {
	return diskport.HoldDurableContinuationOwner(continuationOwners(caps), bindingID, rowKey)
}

func releaseDurableContinuationOwner(caps *DiskProviderRegistry, bindingID, rowKey string) {
	diskport.ReleaseDurableContinuationOwner(continuationOwners(caps), bindingID, rowKey)
}

// HoldDurableContinuationOwnerForTest pins the binding using the fixture's exact durable row ID.
func HoldDurableContinuationOwnerForTest(caps *DiskProviderRegistry, bindingID, rowKey string) (func(), bool) {
	return diskport.HoldDurableContinuationOwnerForTest(continuationOwners(caps), bindingID, rowKey)
}

// guardTurnDiskFence is the ordinary-turn fence check (R12-H2b §2.4
// "Ordinary/idle rebuilt calls"): run before provider-sensitive tool
// resolution. A session with a persisted fence must not run a turn that
// cannot name a live binding; an explicit SDK run establishing a new
// epoch passes (its own binding supersedes), and an explicit canonical
// OS provider (sdk.OSDiskProvider()) is the same new-epoch operator
// choice with no binding to name — it also passes. Returns nil for
// unfenced sessions.
func (c *coordinator) guardTurnDiskFence(ctx context.Context, sessionID string, opts *CallOptions) error {
	// An EXPLICIT canonical OS provider on the call options is a
	// deliberate operator choice (sdk.OSDiskProvider()), never a silent
	// fallback: it starts a NEW execution epoch for the session and its
	// run supersedes the stored fence at admission (internal/app
	// ExecuteRun). It must pass without consulting a stale fence that may
	// name a binding this process no longer holds.
	if opts != nil && batchlife.ExecutionProviderIntentFrom(ctx, sessionID) == batchlife.ExecutionProviderOS && opts.DiskBindingID == "" && tools.IsOSDisk(opts.DiskProvider) {
		return nil
	}
	var source *session.SessionExecutionRequirement
	if opts != nil {
		source = opts.Requirement
	}
	prep, err := c.PrepareContinuation(ctx, sessionID, source)
	if err != nil {
		return err
	}
	if prep == nil {
		return nil
	}
	defer prep.release()
	if opts == nil || opts.DiskBindingID == "" {
		return fmt.Errorf("%w: session %s requires its process-bound disk provider; supply it with an explicit SDK run (R12-H2b)", ErrDiskProviderUnavailable, sessionID)
	}
	// A binding mismatch is a new epoch (an explicit run re-bound the
	// session); its own binding supersedes the fence, so it passes.
	return nil
}

func requirementFromCall(call SessionAgentCall) *session.SessionExecutionRequirement {
	return diskport.RequirementFromCall(call)
}

var (
	ErrDiskProviderNotDurable = diskport.ErrDiskProviderNotDurable

	ErrCredentialSetNotDurable = diskport.ErrCredentialSetNotDurable
)

// ErrDiskProviderUnavailable is returned when batch work requires a
// process-bound disk binding that is no longer registered (released,
// drained, or lost to a restart). It never falls back to OS disk.
var ErrDiskProviderUnavailable = errors.New(
	"agent: the process-bound disk provider for this work is no longer available")

func callCarriesDiskProvider(call SessionAgentCall) bool {
	return diskport.CallCarriesDiskProvider(call)
}

func callCarriesNonDurableDependency(call SessionAgentCall) bool {
	return diskport.CallCarriesNonDurableDependency(call)
}

func callCarriesBatchQuestionCapability(call SessionAgentCall) bool {
	return diskport.CallCarriesBatchQuestionCapability(call)
}

// batchContinuationAuthority rechecks, before the answer receipt (C), that the
// frozen continuation still holds: launch identity from the engine launch,
// registry/tool/disk bindings from the live stores, and the CURRENT roles of
// the child and the owner from the session store. An absent or unreadable
// source refuses; nothing falls back to the saved payload or a default.
func batchContinuationAuthority(ctx context.Context, deps BatchInstallDeps, req batchAgentRunRequest, entry *childagent.ResumeEntry) error {
	if entry == nil || deps.Registries == nil {
		return fmt.Errorf("%w: continuation install ports missing", batchinst.ErrContinuationAuthority)
	}
	child, childKnown := currentBoundRole(ctx, deps.Sessions, entry.ChildSessionID)
	owner, ownerKnown := currentOwnerRole(ctx, deps.Sessions, req.SessionID)
	var ceiling *session.RoleContract
	toolsetID, diskRequired := "", false
	if req.Policy != nil {
		ceiling, toolsetID = req.Policy.RoleContract, req.Policy.RestrictedToolset
		diskRequired = req.Policy.DiskProvider || req.Policy.CustomDisk != ""
	}
	return batchinst.ValidateContinuationAuthority(ctx, batchinst.ContinuationAuthority{
		LaunchOwner: req.SessionID, LaunchRoot: string(batchmeta.OutputRoot(req.NodeID)), LaunchID: string(req.NodeID),
		RegistryID: req.RegistryID, ToolsetID: toolsetID, Tool: req.Tool, Depth: req.AgentDepth,
		SavedCeiling: ceiling, SavedSelected: req.SelectedRoleContract,
		CurrentRole: child, CurrentRoleKnown: childKnown, OwnerRole: owner, OwnerRoleKnown: ownerKnown,
		DiskBindingID: req.DiskBindingID, DiskRequired: diskRequired, CredentialsRequired: req.CallCredentials,
		Entry:           batchinst.ContinuationIdentity{Owner: entry.Owner, ChildSessionID: entry.ChildSessionID, RootID: entry.Root, NodeID: entry.Node},
		ResolveRegistry: func(id string) (*toolwrap.PolicyLeafRegistry, error) { return deps.Registries.Resolve(id) },
		LookupDisk: func(id string) error {
			if deps.DiskBindings == nil {
				return ErrDiskProviderUnavailable
			}
			_, err := deps.DiskBindings.Lookup(id)
			return err
		},
	})
}

// currentBoundRole reads a session's immutable bound role: known with a nil
// role when none is bound; an unwired or unreadable store is not known.
func currentBoundRole(ctx context.Context, svc session.Service, sessionID string) (*session.RoleContract, bool) {
	store, ok := svc.(session.SessionRoleContractStore)
	if !ok {
		return nil, false
	}
	role, found, err := store.GetSessionRoleContract(ctx, sessionID)
	if err != nil {
		return nil, false
	}
	if !found {
		return nil, true
	}
	return role, true
}

// currentOwnerRole reads the owner's current role: its own binding when it is
// a delegated session, else the root session's current logical-call contract.
func currentOwnerRole(ctx context.Context, svc session.Service, ownerID string) (*session.RoleContract, bool) {
	role, known := currentBoundRole(ctx, svc, ownerID)
	if !known || role != nil {
		return role, known
	}
	roots, ok := svc.(session.SessionRootRoleContractStore)
	if !ok {
		return nil, false
	}
	_, root, found, err := roots.GetRootRoleContract(ctx, ownerID)
	if err != nil {
		return nil, false
	}
	if !found {
		return nil, true
	}
	return root, true
}

func wireContinuationAuthority(deps *BatchInstallDeps) {
	deps.AgentDeps.ValidateResumeAuthority = func(ctx context.Context, req batchAgentRunRequest, entry *childagent.ResumeEntry) error {
		return batchContinuationAuthority(ctx, *deps, req, entry)
	}
}

// diskOwnerKeysOfKind snapshots the manager's owner keys of the given kinds
// under one lock acquisition, releasing the lock before attribution runs.
func diskOwnerKeysOfKind(m *diskCapabilityManager, kinds ...diskOwnerKind) []diskOwnerKey {
	if m == nil {
		return nil
	}
	selected := make(map[diskOwnerKind]struct{}, len(kinds))
	for _, kind := range kinds {
		selected[kind] = struct{}{}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	keys := make([]diskOwnerKey, 0, len(m.owners))
	for key := range m.owners {
		if _, ok := selected[key.kind]; ok {
			keys = append(keys, key)
		}
	}
	return keys
}

// batchRootLeaseRoots snapshots the lease ledger's root ids under one lock
// acquisition — delegated to the lease's Roots read (batchflow port via
// batchRootLeaseStore.roots), one independent observation beside the caps
// owners snapshot in the caller.
func batchRootLeaseRoots(s *batchRootLeaseStore) map[jobbatch.ID]struct{} {
	if s == nil {
		return nil
	}
	return s.Roots()
}

// NewFinalizationBatchRootHoldsProvider counts the batch-root physical holds
// owned by one session from the live capability owner set and the lease
// ledger. The attribution body is child-owned by
// runtime/batch/batchcore/finalize.NewFinalizationBatchRootHoldsProviderFromSource
// behind the finalize.BatchRootHoldSource port (task 225 finalwiring lane);
// this agent-root function keeps the outside-package identity and adapts the
// disk cluster (BatchRootLeaseStore, DiskProviderRegistry) to the port.
func NewFinalizationBatchRootHoldsProvider(
	leases *BatchRootLeaseStore,
	caps *DiskProviderRegistry,
) batchsession.FinalizationHoldsProvider {
	if caps == nil || leases == nil {
		return finalize.NewFinalizationBatchRootHoldsProviderFromSource(nil)
	}
	return finalize.NewFinalizationBatchRootHoldsProviderFromSource(batchRootHoldSourceAdapter{leases: leases, caps: caps})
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

func leafHostPorts() batchexec.LeafPorts {
	return batchexec.LeafPorts{
		ValidateAgentRoleInput:     validateAgentRoleInput,
		RoleContractAllowsTool:     roleContractAllowsTool,
		WithSelectedRoleContract:   WithSelectedRoleContract,
		LeafRunContext:             batchLeafRunContext,
		ErrDiskProviderUnavailable: ErrDiskProviderUnavailable,
		AcquireExecutionOwner: func(reg batchexec.DiskBindingRegistry, key batchexec.ExecutionOwnerKey) error {
			m, ok := reg.(*DiskProviderRegistry)
			if !ok || m == nil {
				return ErrDiskProviderUnavailable
			}
			return m.acquire(diskOwnerKey{kind: diskOwnerExecution, instance: key.Instance, bindingID: key.BindingID, registryID: key.RegistryID})
		},
		ReleaseExecutionOwner: func(reg batchexec.DiskBindingRegistry, key batchexec.ExecutionOwnerKey) {
			if m, ok := reg.(*DiskProviderRegistry); ok && m != nil {
				m.release(diskOwnerKey{kind: diskOwnerExecution, instance: key.Instance, bindingID: key.BindingID, registryID: key.RegistryID})
			}
		},
	}
}

func diskRegistryOf(reg batchexec.DiskBindingRegistry) *DiskProviderRegistry {
	m, _ := reg.(*DiskProviderRegistry)
	return m
}

// withPolicyWriteScope re-attaches the enclosing run's write scope to a
// batch leaf's call options. The leaf's runner context is not derived from
// the caller's, so the serialized spec in the batch policy is the only
// carrier; a compiled scope replaces (never merges with) any existing one.
func withPolicyWriteScope(ctx context.Context, policy *batchLeafPolicyContext) context.Context {
	if policy == nil || policy.WriteScope == nil {
		return ctx
	}
	scope, err := writescope.CompileSpec(policy.WriteScope)
	if err != nil {
		// A scope that cannot be rebuilt must not turn into "unrestricted".
		slog.Error("Batch leaf write scope is unreadable; refusing every write", "error", err)
		scope, _ = writescope.Compile(".", nil, []string{"**"})
	}
	var opts *CallOptions
	if existing := callOptionsFrom(ctx); existing != nil {
		cp := *existing
		opts = &cp
	} else {
		opts = &CallOptions{}
	}
	opts.WriteScope = scope
	return WithCallOptions(ctx, opts)
}

// promptHash delegates to sessionowner.PromptHash (task #114 pure move:
// the safe-log prompt hashing helper lives with the durable-enqueue
// producer; the agent root's orphan-outbox regression test reaches it by
// the original unexported name).
func promptHash(prompt string) string {
	return sessionowner.PromptHash(prompt)
}

// ErrStoredToolsetUnavailable reports that this process cannot rebuild the
// exact toolset a stored batch leaf was admitted with.
var ErrStoredToolsetUnavailable = errors.New("batch CLI: stored toolset cannot be rebuilt")

// RestoreRegistry rebuilds the toolset of stored leaves under their stored
// registry identity, which only the process that admitted them had in memory.
// The stored role ceiling, allowlist and folder scope shape the build, and a
// different set of tool names refuses. release drops the identity.
func (b *BatchCLIBuilder) RestoreRegistry(ctx context.Context, sessionID, registryID string, policy *batchexec.PolicyContext) (release func(), err error) {
	if b == nil || registryID == "" || policy == nil {
		return nil, fmt.Errorf("%w: stored policy is missing", ErrStoredToolsetUnavailable)
	}
	if policy.DiskBindingID != "" || policy.DiskProvider || policy.CustomDisk != "" {
		return nil, fmt.Errorf("%w: a custom disk provider does not outlive its process", ErrStoredToolsetUnavailable)
	}
	ingress, ok := b.ingress.(*batchWorkIngress)
	if !ok || ingress.registries == nil || ingress.caps == nil {
		return nil, fmt.Errorf("%w: installed runtime is missing", ErrStoredToolsetUnavailable)
	}
	if policy.RoleContract != nil {
		ctx = toolwrap.WithRoleToolContract(ctx, policy.RoleContract)
		ctx = WithCallRoleContract(ctx, policy.RoleContract)
	}
	if policy.RunAllowlist != nil {
		ctx = WithRunAllowlistSpec(ctx, policy.RunAllowlist)
	}
	if policy.FolderScope != nil {
		ctx = WithFolderScopeSpec(ctx, policy.FolderScope)
	}
	if policy.ChildAsk {
		ctx = batchmeta.WithChildAsk(ctx)
	}
	bind, err := b.bind(ctx, sessionID, policy.MessageID)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrStoredToolsetUnavailable, err)
	}
	if !bind.registry.HasToolset(policy.RestrictedToolset) {
		bind.scope.Close()
		return nil, fmt.Errorf("%w: the available tools changed since the work was started (%s)",
			ErrStoredToolsetUnavailable, toolwrap.ToolsetChange(policy.RestrictedToolset, bind.toolset))
	}
	if err := ingress.registries.Register(registryID, bind.registry); err != nil {
		bind.scope.Close()
		return nil, fmt.Errorf("%w: %w", ErrStoredToolsetUnavailable, err)
	}
	key := diskOwnerKey{kind: diskOwnerConstruction, instance: uuid.NewString(), registryID: registryID}
	if err := ingress.caps.acquireConstruction("", registryID, key.instance); err != nil {
		ingress.registries.Delete(registryID)
		bind.scope.Close()
		return nil, fmt.Errorf("%w: %w", ErrStoredToolsetUnavailable, err)
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			ingress.caps.release(key)
			bind.scope.Close()
		})
	}, nil
}
