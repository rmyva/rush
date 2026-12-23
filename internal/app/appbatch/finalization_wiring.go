// Agent finalization wiring (W1a): builds the finalization driver wiring from
// this App's configuration and database and binds it to the agent
// coordinator. Everything is flag-gated: with options.finalization.enabled
// off this is a no-op that neither allocates, nor opens connections, nor
// touches the terminal gate.
//
// The root internal/app package keeps thin adapters; this child owns the
// behavior through the FinalizationHost port so the child never imports the
// root.

package appbatch

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"sync"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/session"
	runq "github.com/PHPCraftdream/rush/internal/session/run/sessionrun"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// FinalizationHost is the child-owned port the composition root implements
// (11 members; the root implements it on an unexported adapter type so the
// public App API gains no methods). Nil semantics, guarded at every child
// entry below via finalizationHostAbsent:
//   - a nil host — or a typed-nil host (a non-nil interface holding a nil
//     pointer, which a plain == nil comparison misses) — short-circuits
//     every entry to its nil/zero outcome;
//   - FinalizationFlagEnabled reports false without a config, so flag-off and
//     config-less hosts behave identically;
//   - FinalizationDB returns nil when the host has no database accessor; a
//     non-nil accessor may still yield a nil connection, which each caller
//     treats as "unavailable" (fail-closed in the wiring install, nil gate in
//     the accessor);
//   - FinalizationNoticeStore may return nil (configless/hostless App): the
//     wiring install fails closed, nothing else consumes it;
//   - FinalizationCoordinator and FinalizationMessages return interface
//     values that can legitimately hold typed-nil concrete pointers; the
//     root adapter sanitizes typed nils to true nil interface values, and
//     the child additionally treats a nil Coordinator as "flag off" in the
//     wiring install, so no typed nil reaches agent.SetCoordinatorFinalizationWiring;
//   - FinalizationInstall, FinalizationAuthorities and
//     EphemeralDiskBindings may return nil pointers; ResolveDiskBindings and
//     FinalizationAuthorityRegistry handle nil exactly as the original root
//     code did.
type FinalizationHost interface {
	FinalizationOwnerKey() *Owner
	FinalizationFlagEnabled() bool
	FinalizationDB() func() *sql.DB
	FinalizationNoticeStore() *session.SessionNoticeStore
	FinalizationMessages() message.Service
	FinalizationDataDir() string
	FinalizationInstall() *agent.BatchInstall
	FinalizationCoordinator() agent.Coordinator
	FinalizationAuthorities() *agent.FinalizationAuthorityRegistry
	SetFinalizationAuthorities(*agent.FinalizationAuthorityRegistry)
	EphemeralDiskBindings() *agent.DiskProviderRegistry
}

// finalizationHostAbsent reports whether the port value is unusable: a nil
// interface or a typed-nil (a non-nil interface holding a nil pointer/func/
// map/slice/chan), both of which a plain == nil comparison misses.
func finalizationHostAbsent(h FinalizationHost) bool {
	if h == nil {
		return true
	}
	rv := reflect.ValueOf(h)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	}
	return false
}

// InstallAgentFinalizationWiring wires the finalization driver when the flag
// is on. It runs once from InitCoderAgent, after the batch runtime install,
// so the batch install and the notice store are already available. Flag off:
// immediate nil, zero side effects. Flag on: any missing collaborator fails
// closed and aborts agent setup.
func InstallAgentFinalizationWiring(h FinalizationHost) error {
	if finalizationHostAbsent(h) {
		return nil
	}
	coord := h.FinalizationCoordinator()
	if coord == nil || !h.FinalizationFlagEnabled() {
		return nil
	}
	db := h.FinalizationDB()
	if db == nil {
		return errors.New("finalization wiring: database accessor is unavailable")
	}
	conn := db()
	if conn == nil {
		return errors.New("finalization wiring: database is unavailable")
	}
	noticeStore := h.FinalizationNoticeStore()
	if noticeStore == nil {
		return errors.New("finalization wiring: session notice store is unavailable")
	}
	return agent.SetCoordinatorFinalizationWiring(coord, agent.FinalizationWiringDeps{
		Enabled:     true,
		Conn:        conn,
		Messages:    h.FinalizationMessages(),
		NoticeStore: noticeStore,
		DataDir:     h.FinalizationDataDir(),
		Install:     h.FinalizationInstall(),
		// W1c: the same registry the batch install put into the commit
		// identity; the root bind registers each bound authority here.
		Authorities: FinalizationAuthorityRegistry(h),
		ResultGate:  FinalizationTerminalGate(h),
	})
}

// finalizationGateEntry caches one App's terminal gate behind a sync.Once
// so repeated subscription wiring shares one gate without re-reading the
// config or rebuilding the store. Entries are keyed per App because tests
// assemble many App values in one process; the key is the App's stable
// appbatch.Owner handle (per-App identity), matching the old *App key.
type finalizationGateEntry struct {
	once sync.Once
	gate coresession.FinalizationTerminalGate
}

// finalizationGates holds the per-App gate cache entries.
var finalizationGates sync.Map // *Owner -> *finalizationGateEntry

// FinalizationTerminalGate returns the durable terminal gate used to delay
// terminal deliveries (CLI final output, WS session events, SSE run events)
// until the owner's finalization record is sealed. With
// options.finalization.enabled off — or without a usable config or database
// writer — it returns nil: every consumer treats nil as "no gate" and keeps
// the legacy byte-for-byte behavior. With the flag on it polls the App's
// agent finalization store; the poll interval 0 selects the gate's built-in
// 500ms default, because the supervision interval is a minutes-scale silence
// window, far too coarse for a terminal-delivery poll. The result is cached
// per App; no goroutines are created.
func FinalizationTerminalGate(h FinalizationHost) coresession.FinalizationTerminalGate {
	if finalizationHostAbsent(h) {
		return nil
	}
	key := h.FinalizationOwnerKey()
	if key == nil {
		return nil
	}
	entryAny, _ := finalizationGates.LoadOrStore(key, &finalizationGateEntry{})
	entry := entryAny.(*finalizationGateEntry)
	entry.once.Do(func() { entry.gate = newFinalizationTerminalGate(h) })
	return entry.gate
}

// newFinalizationTerminalGate builds the gate once per App: nil unless the
// finalization flag is on and a database writer is available.
func newFinalizationTerminalGate(h FinalizationHost) coresession.FinalizationTerminalGate {
	if !h.FinalizationFlagEnabled() {
		return nil
	}
	db := h.FinalizationDB()
	if db == nil {
		return nil
	}
	conn := db()
	if conn == nil {
		return nil
	}
	// The notice store is resolved per read: it is wired after the batch install.
	tree := func(ctx context.Context, owner string) (*sql.DB, func(), error) {
		if notices := h.FinalizationNoticeStore(); notices != nil {
			return notices.TreeWriter(ctx, owner)
		}
		return nil, func() {}, nil
	}
	return coresession.NewRoutedFinalizationTerminalGate(coresession.NewAgentFinalizationStore(conn), tree, 0)
}

func RunMarkedFinalizationQueue(ctx context.Context, coordinator agent.Coordinator, data coresession.SessionAgentCallData) (bool, *any, error) {
	if data.FinalizationRequirement == nil {
		return false, nil, nil
	}
	combined, ok := coordinator.(agent.FinalizationQueueCoordinator)
	if !ok {
		return false, nil, nil
	}
	result, err := combined.RunFinalizationQueuedCall(ctx, runq.RunQueueRowIDFrom(ctx), data)
	if result == nil && err == nil {
		return true, nil, coresession.ErrCallQueuedNotExecuted
	}
	var value any
	if result != nil {
		value = result
	}
	return true, &value, err
}

// FinalizationAuthorityRegistry returns the App's single owner-to-authority
// registry when the finalization flag is on, building it on first use. The
// batch install runs before the agent wiring, so the instance the commit
// hook sees is the same one the wiring binds authorities into. A disabled
// flag (or a config-less App) returns nil and allocates nothing.
func FinalizationAuthorityRegistry(h FinalizationHost) *agent.FinalizationAuthorityRegistry {
	if finalizationHostAbsent(h) {
		return nil
	}
	// Single read: the original root code read app.finalizationAuthorities
	// exactly once before testing it, and the port must do the same.
	existing := h.FinalizationAuthorities()
	if existing != nil {
		return existing
	}
	if !h.FinalizationFlagEnabled() {
		return nil
	}
	registry := agent.NewFinalizationAuthorityRegistry()
	h.SetFinalizationAuthorities(registry)
	return registry
}

// TurnStallCallTimeout resolves the call's turn-stall threshold: the
// configured Options.TurnStallTimeoutSeconds, or the 30-minute default when
// unset (0).
func TurnStallCallTimeout(opts *config.Options) time.Duration {
	if opts == nil || opts.TurnStallTimeoutSeconds <= 0 {
		return 30 * time.Minute
	}
	return time.Duration(opts.TurnStallTimeoutSeconds) * time.Second
}

// ApplyTurnStallCallTimeout pins the resolved threshold onto CallOptions.
func ApplyTurnStallCallTimeout(call *agent.CallOptions, opts *config.Options) {
	call.TurnStallTimeout = TurnStallCallTimeout(opts)
}

// Ephemeral (dataDir == "") library-mode Apps run with the batch runtime
// always installed (since H4), but they have no batchInstall.DiskBindings,
// so a custom-DiskProvider run has nothing to bind against. These two
// helpers give such an App its own App-owned registry, without any
// filesystem-backed host infra.
//
// ResolveDiskBindings returns the DiskProviderRegistry a custom-DiskProvider
// run binds its per-call Call owner against (R12-H2
// §1.2, see app_run_setup.go's BindCallDiskProvider site). A persisted App
// (dataDir != "") uses the batch runtime install's registry, exactly as
// before this seam existed; an ephemeral library-mode App (dataDir == "")
// falls back to the in-memory registry built in New. A nil return means no
// registry is available and the caller must keep failing closed with
// agent.ErrDiskProviderUnavailable.
func ResolveDiskBindings(h FinalizationHost) *agent.DiskProviderRegistry {
	if finalizationHostAbsent(h) {
		return nil
	}
	install := h.FinalizationInstall()
	if install != nil && install.DiskBindings != nil {
		return install.DiskBindings
	}
	return h.EphemeralDiskBindings()
}

// NewEphemeralDiskBindings builds the ephemeral App's binding registry.
// DiskProviderRegistry (internal/agent/disk_provider_capability.go) is a
// purely process-local in-memory capability manager: it keeps no hosts/
// directory, takes no lock files and touches no database, so constructing
// one for an ephemeral (dataDir == "") App adds no filesystem-backed host
// infra. It has no Close method (GC-managed); it is closed implicitly with
// the App itself.
func NewEphemeralDiskBindings() *agent.DiskProviderRegistry {
	return agent.NewDiskProviderRegistry()
}
