package appbatch

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"modernc.org/sqlite"
)

// App-owned batch runtime owner. Construction has no side
// effects: no goroutine, no registration, no Runner. The install wires the
// Runner and the gate into app_lifecycle.go.

// BatchRunner is the narrow surface the host lifecycle needs from the
// Runner. *jobbatch.Runner satisfies it (runner_commit.go:26-27,
// runner_requests.go:350).
type BatchRunner interface {
	// Faulted closes exactly once when a commit fault latches.
	Faulted() <-chan struct{}
	// FaultErr returns the latched fault error, nil before a fault.
	FaultErr() error
	// Close drains the Runner to Final, bounded by ctx. It returns a
	// *jobbatch.CloseTimeoutError (errors.Is jobbatch.ErrCloseTimeout) when
	// nodes are still nonterminal after the bound, the fault error on a
	// faulted Runner, or a *jobbatch.DisposeError for dispose failures.
	Close(ctx context.Context) error
}

// The real Runner satisfies the narrow interface; asserted at compile time
// so an upstream API drift fails the build here, not at R11F install time.
var _ BatchRunner = (*jobbatch.Runner)(nil)

// BatchRuntimeConfig configures one BatchRuntime. All fields are optional;
// zero values select production defaults.
type BatchRuntimeConfig struct {
	// CommitHook is the R11B projection adapter (session.NewBatchCommitHook)
	// handed to the Runner at R11F construction time. The runtime only holds
	// it; it never invokes it.
	CommitHook func(context.Context, jobbatch.Transition) error

	// ContainmentWait bounds the fault handler's wait before process exit.
	// Zero selects DefaultBatchFaultContainment (10 s, decision D4).
	ContainmentWait time.Duration

	// WaitFunc is injectable for tests: given a duration it returns the
	// channel that fires when the containment bound expires. Nil selects
	// time.After.
	WaitFunc func(d time.Duration) <-chan time.Time

	// ExitFunc is the injectable process exit. Nil selects os.Exit.
	ExitFunc func(code int)

	// BeforeExit runs after the fault is fenced and containment has elapsed,
	// immediately before the process exit. Hosts may publish a final result.
	BeforeExit func(error)

	// RetainHostIdentity forgets the in-process host-lock handle without
	// releasing the OS lock (the CloseKeepLock convention of the forced
	// shutdown path in app_lifecycle.go). Nil means no host identity.
	RetainHostIdentity func()

	// ReleaseHostIdentity releases the host identity (HostStore.Close
	// convention: OS lock release plus best-effort row cleanup). Nil means
	// no host identity.
	ReleaseHostIdentity func(context.Context) error

	// ReleaseWriter releases the database writer (db.ReleaseConn/Release
	// convention). Nil means no writer.
	ReleaseWriter func(context.Context) error

	// R11F (P1-6), minimal additive hunk: RunnerFactory constructs the
	// Runner LAZILY at Start, so a factory-built runtime has NO side
	// effects (no engine goroutines) until Start runs. When set, Start
	// calls it exactly once and attaches the result with the first-wins
	// SetRunner policy; a construction error is logged and the runtime
	// stays runnerless — the ingress then fails closed on Invoke. Mutually
	// exclusive with constructing the Runner before NewBatchRuntime (an
	// eager SetRunner still wins).
	RunnerFactory func() (BatchRunner, error)

	// TimeoutCheckin, when non-nil, is the wake_only check-in timer service
	// owned by the batch runtime: Start arms it (inside Start's once block,
	// after the fault watcher is up) and Stop disarms it. Nil disables the
	// service. Declared as an interface so app never imports session here.
	TimeoutCheckin interface {
		Start()
		Stop()
	}
}

// DefaultBatchFaultContainment is the bounded containment wait the fault
// handler runs before process exit (decision D4).
const DefaultBatchFaultContainment = 10 * time.Second

// BatchRuntime is the dormant app-owned owner of the batch Runner, the
// commit hook, the fault watcher and the drain gate.
//
// It owns the lifecycle responsibilities of the host identity release
// (HostStore.CloseKeepLock/Close through the wired release seams) and the
// DB writer release (db.ReleaseConn/Release on agent-idle) via the drain
// gate DrainAndRelease. Construction has NO side effects: no goroutine, no
// signal handler, no Runner registration. Start arms the fault watcher;
// Stop disarms it.
type BatchRuntime struct {
	Config            BatchRuntimeConfig
	CommitDiagnostics BatchCommitDiagnostics

	mu        sync.Mutex
	runner    BatchRunner
	runnerSet chan struct{} // Buffered 1; wakes the dormant watcher.
	stop      chan struct{}
	watch     sync.Once

	// exitOnce guards exactly-once process exit (code 70) on a fault.
	exitOnce sync.Once

	// fenced is set BEFORE the containment wait on a fault (and observed by
	// the drain gate), so a shutdown that starts after a fault can never
	// release the host lock or the writer. It is never unset: a faulted
	// process only exits.
	fenced atomic.Bool

	// testParked is a per-instance TEST-ONLY seam: when non-nil, the dormant
	// watchFaults select reports each park on it. It lets a test establish
	// THIS runtime's dormant boundary (replacing a process-wide
	// goroutine-stack check that any parallel test's watcher could satisfy).
	// Production never sets it.
	TestParked chan struct{}
}

// NewBatchRuntime builds a dormant runtime owner. It performs no I/O and
// starts no goroutines.
func NewBatchRuntime(cfg BatchRuntimeConfig) *BatchRuntime {
	return &BatchRuntime{Config: cfg, stop: make(chan struct{}), runnerSet: make(chan struct{}, 1)}
}

// SetRunner attaches the live Runner. It is safe to call before or after
// Start: Start may be called while dormant, and SetRunner wakes the watcher
// via runnerSet, so the two are order-independent. Policy is FIRST WINS: the
// first SetRunner attaches; a second SetRunner with a DIFFERENT runner is
// refused with a warning and no state change; re-setting the same pointer is
// a no-op. R11F calls this at Runner construction.
func (rt *BatchRuntime) SetRunner(r BatchRunner) {
	rt.mu.Lock()
	if rt.runner != nil {
		prev := rt.runner
		rt.mu.Unlock()
		if prev != r {
			slog.Warn("Batch runtime: refusing second SetRunner with a different runner (first wins)")
		}
		return
	}
	rt.runner = r
	rt.mu.Unlock()
	select {
	case rt.runnerSet <- struct{}{}:
	default:
	}
}

// Runner returns the attached Runner, nil while dormant.
func (rt *BatchRuntime) Runner() BatchRunner {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.runner
}

// CommitHook returns the held commit hook (for R11F Runner construction).
func (rt *BatchRuntime) CommitHook() func(context.Context, jobbatch.Transition) error {
	return rt.Config.CommitHook
}

// Fenced reports whether a fault has been observed: either the watcher set
// the fence, or the attached Runner's Faulted channel is already closed —
// the latter independently of the watcher goroutine and of Start having
// been called. While fenced, the drain gate refuses every release: the host
// lock and the writer are retained until the process exits with code 70.
func (rt *BatchRuntime) Fenced() bool {
	if rt.fenced.Load() {
		return true
	}
	r := rt.Runner()
	if r == nil {
		return false
	}
	select {
	case <-r.Faulted():
		return true
	default:
		return false
	}
}

// Start arms the fault watcher goroutine and — R11F P1-6 — constructs the
// Runner through cfg.RunnerFactory when one is wired, so no factory-built
// runtime starts engine goroutines before this point. It is idempotent; the
// watcher exits on Stop or on handling a fault. Dormant (no Runner yet) it
// waits.
func (rt *BatchRuntime) Start() {
	rt.watch.Do(func() {
		if rt.Config.RunnerFactory != nil {
			r, err := rt.Config.RunnerFactory()
			if err != nil {
				// Fail closed: no Runner attached, the ingress refuses
				// every Invoke; the watcher still runs for Stop/Drain.
				slog.Error("batch runtime: runner construction failed; runtime stays runnerless", "err", err)
			} else if r != nil {
				rt.SetRunner(r)
			}
		}
		go rt.watchFaults()
		if rt.Config.TimeoutCheckin != nil {
			rt.Config.TimeoutCheckin.Start()
		}
	})
}

// Stop disarms the fault watcher. It does NOT drain the Runner and does NOT
// release anything — that is DrainAndRelease's job.
func (rt *BatchRuntime) Stop() {
	rt.mu.Lock()
	select {
	case <-rt.stop:
	default:
		close(rt.stop)
	}
	rt.mu.Unlock()
	if rt.Config.TimeoutCheckin != nil {
		rt.Config.TimeoutCheckin.Stop()
	}
}

func (rt *BatchRuntime) watchFaults() {
	for {
		rt.mu.Lock()
		runner := rt.runner
		stop := rt.stop
		rt.mu.Unlock()
		if runner != nil {
			select {
			case <-runner.Faulted():
				rt.HandleFault(runner.FaultErr())
				return
			case <-stop:
				return
			}
		}
		// Dormant: wait for a Runner to be set (or shutdown); then re-read.
		if rt.TestParked != nil {
			select {
			case rt.TestParked <- struct{}{}:
			default:
			}
		}
		select {
		case <-rt.runnerSet:
		case <-stop:
			return
		}
	}
}

type BatchCommitDiagnostics struct {
	Writer   *sql.DB
	Baseline sql.DBStats
}

// snapshot never acquires a database connection or invokes an error's callbacks.
func (d BatchCommitDiagnostics) Snapshot(err error) []any {
	attrs := make([]any, 0, 32)
	classification := "unknown"
	if fault, ok := err.(*jobbatch.CommitFault); ok && fault != nil {
		details := fault.Details()
		attrs = append(attrs,
			"commit_kind", details.Kind, "commit_sequence", details.Sequence,
			"commit_event", details.Event, "commit_budget", details.Budget,
			"commit_elapsed", details.Elapsed, "commit_phase", details.Phase,
			"commit_phase_elapsed", details.PhaseElapsed)
		// Store SQL errors are returned directly. Do not walk arbitrary wrappers:
		// their As/Unwrap methods may block or execute host code on the fatal path.
		for _, cause := range fault.Unwrap() {
			if sqlErr, ok := cause.(*sqlite.Error); ok && sqlErr != nil {
				switch sqlErr.Code() & 0xff {
				case 5:
					classification = "sqlite_busy"
				case 6:
					classification = "sqlite_locked"
				}
			}
		}
	} else {
		attrs = append(attrs, "commit_kind", "unknown", "commit_phase", "unknown")
	}
	attrs = append(attrs, "commit_error_class", classification)
	if d.Writer != nil {
		stats := d.Writer.Stats()
		attrs = append(attrs,
			"pool_max_open", stats.MaxOpenConnections, "pool_open", stats.OpenConnections,
			"pool_in_use", stats.InUse, "pool_idle", stats.Idle,
			"pool_wait_count_since_runtime_start", stats.WaitCount-d.Baseline.WaitCount,
			"pool_wait_duration_since_runtime_start", stats.WaitDuration-d.Baseline.WaitDuration)
	}
	return attrs
}

func BatchCommitSafeFaultText(err error) string {
	if fault, ok := err.(*jobbatch.CommitFault); ok && fault != nil {
		return fault.Error()
	}
	return "jobbatch: commit failed: unknown"
}

// collectLocalAttachRequirements validates every stored disk requirement
// against THIS install's registered bindings and loads the persisted session
// execution requirements of the owner and children. No env var, config,
// provider or ambient credential is read.
func collectLocalAttachRequirements(ctx context.Context, p BatchCLIParams, install *agent.BatchInstall, owner string, scope *LocalResumeScope, payloads []localAttachPayload) error {
	bindings := install.DiskBindings
	checkBinding := func(id string) error {
		if bindings == nil {
			return ErrLocalAttachRequirement
		}
		if _, err := bindings.Lookup(id); err != nil {
			return fmt.Errorf("%w: %v", ErrLocalAttachRequirement, err)
		}
		return nil
	}
	bindingSet := map[string]bool{}
	addBinding := func(id string) {
		if !bindingSet[id] {
			bindingSet[id] = true
			scope.DiskBindings = append(scope.DiskBindings, id)
		}
	}
	for _, entry := range payloads {
		policy := entry.payload.Policy
		if policy == nil {
			continue
		}
		if policy.DiskBindingID != "" {
			if err := checkBinding(policy.DiskBindingID); err != nil {
				return err
			}
			addBinding(policy.DiskBindingID)
			continue
		}
		if policy.DiskProvider || policy.CustomDisk != "" {
			return ErrLocalAttachRequirement
		}
	}

	var sessions coresession.Service
	if p.Sessions != nil {
		sessions = p.Sessions()
	}
	reqStore, ok := sessions.(coresession.SessionExecutionRequirementStore)
	if !ok || reqStore == nil {
		return nil
	}
	ids := []string{owner}
	ids = append(ids, scope.ChildSessions...)
	sort.Strings(ids)
	for _, sid := range ids {
		req, err := reqStore.LoadSessionExecutionRequirement(ctx, sid)
		if err != nil {
			return ErrLocalAttachRequirement
		}
		if req == nil {
			continue
		}
		if req.BindingID == "" {
			return ErrLocalAttachRequirement
		}
		if err := checkBinding(req.BindingID); err != nil {
			return err
		}
		addBinding(req.BindingID)
		scope.Requirements[sid] = req
		if sid == owner {
			scope.ProviderRequirement = req
		}
	}
	return nil
}

// restoreLocalRegistries rebuilds in this process the toolsets the unfinished
// leaves were admitted with. It writes nothing durable; the returned release
// drops everything it registered.
func restoreLocalRegistries(ctx context.Context, p BatchCLIParams, owner string, policies map[string]*batchexec.PolicyContext) (func(), error) {
	ids := make([]string, 0, len(policies))
	for id := range policies {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var releases []func()
	release := func() {
		for _, r := range releases {
			r()
		}
	}
	ingress := p.BatchWorkIngress()
	for _, id := range ids {
		if ingress != nil {
			if _, err := ingress.Registry(id); err == nil {
				continue // Already pinned here.
			}
		}
		builder, err := agent.NewBatchCLIBuilder(p.Coord(), ingress)
		if err == nil {
			var r func()
			if r, err = builder.RestoreRegistry(ctx, owner, id, policies[id]); err == nil {
				releases = append(releases, r)
				continue
			}
		}
		release()
		return nil, fmt.Errorf("%w: %w", ErrLocalAttachTools, err)
	}
	return release, nil
}
