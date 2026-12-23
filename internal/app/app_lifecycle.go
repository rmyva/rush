package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"charm.land/catwalk/pkg/catwalk"
	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/app/appbatch"
	"github.com/PHPCraftdream/rush/internal/app/apprun"
	"github.com/PHPCraftdream/rush/internal/app/apprun/review"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/fs/writescope"
	"github.com/PHPCraftdream/rush/internal/kit/sync/pubsub"
	"github.com/PHPCraftdream/rush/internal/kit/sys/shell/shellbg"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/heartbeat"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
)

// Coordinator wiring and model selection: InitCoderAgent builds the
// agent.Coordinator, and the model-override helpers resolve per-run
// smart/fast model choices for `rush run`.

func (app *App) UpdateAgentModel(ctx context.Context) error {
	if app.AgentCoordinator == nil {
		return fmt.Errorf("agent configuration is missing")
	}
	return app.AgentCoordinator.UpdateModels(ctx)
}

// resolveModelOverridesForNonInteractive parses and validates model strings
// without publishing or changing any process-wide model state.
// Format: "model-name" (searches all providers) or "provider/model-name".
func (app *App) resolveModelOverridesForNonInteractive(smartModel, fastModel string) (*agent.ModelOverride, *agent.ModelOverride, error) {
	providers := app.config.Config().Providers.Copy()

	smartMatches, fastMatches, err := findModels(providers, smartModel, fastModel)
	if err != nil {
		return nil, nil, err
	}

	var smartOverride, fastOverride *agent.ModelOverride

	if smartModel != "" {
		found, err := validateMatches(smartMatches, smartModel, "smart")
		if err != nil {
			return nil, nil, err
		}
		slog.Info("Overriding smart model for non-interactive run", "provider", found.provider, "model", found.modelID)
		smartOverride = &agent.ModelOverride{
			Provider: found.provider,
			Model:    found.modelID,
		}
	}

	if fastModel != "" {
		found, err := validateMatches(fastMatches, fastModel, "fast")
		if err != nil {
			return nil, nil, err
		}
		slog.Info("Overriding fast model for non-interactive run", "provider", found.provider, "model", found.modelID)
		fastOverride = &agent.ModelOverride{
			Provider: found.provider,
			Model:    found.modelID,
		}
	}

	return smartOverride, fastOverride, nil
}

// GetDefaultFastModel returns the default fast model for the given
// provider. Falls back to the smart model if no default is found.
func (app *App) GetDefaultFastModel(providerID string) config.SelectedModel {
	cfg := app.config.Config()
	smartModelCfg := cfg.Models[config.SelectedModelTypeSmart]

	// Find the provider in the known providers list to get its default fast model.
	knownProviders, _ := config.Providers(cfg)
	var knownProvider *catwalk.Provider
	for _, p := range knownProviders {
		if string(p.ID) == providerID {
			knownProvider = &p
			break
		}
	}

	// For unknown/local providers, use the smart model as small.
	if knownProvider == nil {
		slog.Warn("Using smart model as fast model for unknown provider", "provider", providerID, "model", smartModelCfg.Model)
		return smartModelCfg
	}

	defaultFastModelID := knownProvider.DefaultSmallModelID
	model := cfg.GetModel(providerID, defaultFastModelID)
	if model == nil {
		slog.Warn("Default fast model not found, using smart model", "provider", providerID, "model", smartModelCfg.Model)
		return smartModelCfg
	}

	slog.Info("Using provider default fast model", "provider", providerID, "model", defaultFastModelID)
	return config.SelectedModel{
		Provider:        providerID,
		Model:           defaultFastModelID,
		MaxTokens:       model.DefaultMaxTokens,
		ReasoningEffort: model.DefaultReasoningEffort,
	}
}

// Fork merge note (origin/main 6716ef09 "feat(skills): user invocable skills"):
// upstream added setupEvents/setupSubscriber to forward service events into a
// bubbletea pubsub broker. We rejected this — our WebSocket hub
// (internal/server/hub.go) handles event fan-out to browser clients directly
// without going through tea.Msg. See CHANGELOG.fork.md Section 2.
func (app *App) InitCoderAgent(ctx context.Context) error {
	if app.BackgroundShellManager == nil {
		app.BackgroundShellManager = shellbg.NewBackgroundShellManager()
	}
	coderAgentCfg := app.config.Config().Agents[config.AgentCoder]
	if coderAgentCfg.ID == "" {
		// Self-heal: config.Load/reload always call SetupAgents once
		// IsConfigured() becomes true, but a caller that mutates
		// Providers/SelectedModel directly on an already-published config
		// (bypassing Load/reload entirely — a test-only pattern; found via
		// a CI-only failure this exact class of gap caused, "coder agent
		// configuration is missing", that never reproduced on a dev machine
		// with some stray provider config making IsConfigured() true at
		// initial Init) never triggers that population. SetupAgents is
		// idempotent (derives Agents purely from Options/DisabledTools, no
		// I/O), so re-deriving it here on a genuine miss is safe and closes
		// the whole class of gap at the one place every caller (test or
		// production) funnels through, rather than requiring every caller
		// to remember an explicit SetupAgents call of their own.
		app.config.SetupAgents()
		coderAgentCfg = app.config.Config().Agents[config.AgentCoder]
	}
	if coderAgentCfg.ID == "" {
		return fmt.Errorf("coder agent configuration is missing")
	}
	var err error
	batchCaps := agent.BatchRuntimeCapabilities{
		// R11F (M3): bind the coordinator to the batch runtime. After
		// this every tool build re-arms its work tools through the ONE ingress
		// authority and the old async/stall wrappers are not installed.
		Ingress:      app.batchWorkIngress,
		ModelControl: app.batchModelControl,
		LiveReader:   app.batchLiveReader,
		// F7b: an ephemeral App (dataDir == "") never installs the batch
		// runtime, so BindCoordinatorBatchControls below never runs and
		// the coordinator is left with NO capability manager. Its run path
		// (coordinator.PrepareContinuation) then fails closed with
		// agent.ErrDiskProviderUnavailable ("no capability manager is bound")
		// for every custom-DiskProvider run whose admission persisted a
		// session execution requirement — even though app_run_setup.go bound
		// the Call owner against the App's own in-memory registry. Bind the
		// SAME registry so continuations resolve through it. Persisted Apps
		// are untouched: app.New constructs ephemeralDiskBindings only on the
		// ephemeral branch.
		DiskBindings: app.ephemeralDiskBindings,
		// Held-question inject bridge: bind the App-owned sink to THIS
		// coordinator (never a process global) so non-interrupt inject_agent
		// releases a child's committed held question through Runner.Inject.
		HeldAnswerSink: app.batchHeldAnswerSink,
		NoticeStore:    app.batchNoticeStore(),
	}
	// The CLI loop's durable driver markers route through the
	// job-independent HostStore (released by the shutdown drain gate), so
	// no legacy store ever ensures a host or creates a hosts/<id>.lock.
	if app.batchWorkIngress != nil {
		if hs := app.batchHostStore(); hs != nil {
			batchCaps.DriverClaimer = hs
		}
	}
	// Bind the node-backed cutover facts so every App that runs turns reads
	// batch_nodes instead of the conservative unknown fail-safe (its
	// permanent "node source unavailable" error made the CLI
	// loop retry a wiring defect for the full retry bound).
	if writer := app.batchCutoverWriter(); writer != nil {
		live := app.batchLiveReader
		if live == nil {
			live = session.RouteBatchLiveReader(session.NewBatchLiveReader(db.New(writer), app.dataDir), app.Sessions)
			// TxStarter: every live read runs in ONE read-only tx on the writer.
			live.TxStarter = writer
		}
		batchCaps.CutoverFacts = agent.NewBatchCutoverNodeFacts(session.NewBatchStoreWithReader(writer, app.batchCutoverReader(writer)).Routed(app.Sessions), live, writer)
	}
	var execCaps agent.SessionExecutionCapabilities
	// R12-H2b §2.3: wire the durable session-execution-fence store so
	// continuations resolve the fence through the same session service; a
	// service that does not implement the store simply means no fence.
	if reqStore, ok := app.Sessions.(coresession.SessionExecutionRequirementStore); ok {
		execCaps.ExecReqs = reqStore
	}
	if reqStore, ok := app.Sessions.(coresession.SessionCredentialRequirementStore); ok {
		execCaps.CredReqs = reqStore
	}
	app.AgentCoordinator, err = agent.NewCoordinator(
		ctx,
		app.config,
		app.Sessions,
		app.Messages,
		app.Permissions,
		app.History,
		app.FileTracker,
		app.agentNotifications,
		app.mcpOwner,
		batchCaps,
		execCaps,
		app.BackgroundShellManager,
	)
	if err != nil {
		slog.Error("Failed to create coder agent", "err", err)
		return err
	}
	// Stage 4b: start the durable wake-schedule worker over this App's
	// store. Optional-interface assertion (agent.WakeScheduleController):
	// the Coordinator interface is not grown for it, so existing test
	// fakes keep compiling.
	if app.wakeScheduleStore != nil {
		if ctrl, ok := app.AgentCoordinator.(agent.WakeScheduleController); ok {
			ctrl.SetWakeScheduleStore(app.wakeScheduleStore)
		}
	}
	if app.batchTimeoutWake != nil {
		app.batchTimeoutWake.Attach(app.AgentCoordinator)
	}
	// Rate-limit wait diagnostics are run-scoped now: prepareExecuteRun
	// attaches a CLI-origin-gated sink (agent.WithRateLimitNotifySink) to
	// each run's context and the coordinator's notifier call site consumes
	// it, so an embedded/API run's diagnostics go to that run's stderr
	// instead of the process stderr, and non-CLI runs get none. The former
	// app-wide SetRateLimitNotify(os.Stderr/cliLoopStderr) callback is gone.
	// W1a: bind the finalization driver wiring when the flag is on; a nil
	// wiring below keeps every production path byte-identical to legacy.
	if err := app.installAgentFinalizationWiring(); err != nil {
		slog.Error("Failed to install agent finalization wiring", "err", err)
		return err
	}
	return nil
}

// Lifecycle tail end: graceful/forced Shutdown — agent cancellation,
// run-queue pump stop, bounded cleanup, DB release.

// ShutdownResult reports how an App shutdown completed.
type ShutdownResult struct {
	// Forced is true when at least one agent Run goroutine or the
	// run-queue pump was still busy after the grace period. On a forced
	// shutdown the database is deliberately NOT released, to avoid
	// closing it under live writers; the CLI reclaims the handle by
	// exiting, but a long-lived host process must decide its own
	// follow-up (e.g. db.ReleaseAll once it knows no writers remain).
	//
	// The phase-4 host lock is pinned the same way, with no in-process
	// follow-up: the goroutines that outlive the grace (agent runs, pump
	// workers, ledger executors) have only per-agent/per-job signals, no
	// single one to wait on for all of them, so no moment exists at which
	// releasing the lock is provably safe (A12). The rows this App's host
	// had running stay `running` on a locked host, and a new App in the SAME
	// process cannot recover them (the host id is still this process's own)
	// until the process exits. A library caller that sees Forced must exit
	// its process, as the CLI does.
	//
	// On the ShutdownAfterDrain path (the SDK's Close) the same holds,
	// with one refinement: a caller-side drain that stalls past its
	// grace period is cancelled first, and Forced reflects whether work
	// was STILL busy after that cancellation — a run that unwinds once
	// cancelled keeps the shutdown graceful.
	Forced bool
	// CleanupErrors carries the errors returned by the parallel cleanup
	// goroutines (registered cleanup funcs) and by the per-reference
	// db.Release calls on the graceful path. Each error is also logged
	// by Shutdown; they are surfaced here so library callers can react.
	// When the outer cleanup timeout fires, goroutines abandoned past
	// it may still log later — the returned slice is a snapshot taken
	// before returning and never aliases live state.
	CleanupErrors []error
}

// CancelAgents signals cancellation to every agent Run/Summarize
// goroutine the coordinator is tracking and joins them, bounded by the
// coordinator's grace period (agent.DefaultCancelAllGrace, unless the
// agent was built with an explicit CancelAllGrace). It returns whether
// agent work was still busy once that grace period expired — the verdict
// that decides a forced shutdown. On an idle App it returns immediately:
// CancelAll does not burn its grace period when there is nothing to join.
//
// This is the ONLY code path that cancels in-flight agent work (R3-2): a
// shutdown that merely waits for its callers' work to finish can block
// forever on a run stuck in a non-cancellable provider or tool call, so
// any shutdown that bounds its own duration must call this — before it
// starts releasing resources.
func (app *App) CancelAgents() bool {
	if app.AgentCoordinator != nil {
		return app.AgentCoordinator.CancelAll()
	}
	return false
}

// ShutdownAfterDrain performs the full shutdown — agent cancellation,
// run-queue pump stop, bounded parallel cleanup, DB release — and, when
// drained is non-nil, first gives the CALLER's already-admitted work a
// chance to finish, cancelling it only once it stalls:
//
//   - drained == nil (the CLI shape, what ShutdownWithResult does):
//     cancel first, then release — unchanged behavior.
//
//   - drained != nil (library hosts, the SDK's Close): admitted work
//     gets one agent.DefaultCancelAllGrace window to finish against the
//     fully live App — a call that finishes inside that window is never
//     cancelled and never touches a released resource. Work still
//     running when the window expires is cancelled immediately, while
//     every resource is still open, so a run stuck on a non-cancellable
//     provider or tool call unwinds instead of blocking the shutdown
//     forever. Cancellation's own join is bounded by the same grace
//     policy; work that ignores cancellation makes the shutdown forced
//     and the drain is abandoned rather than waited on. After agent work
//     has fully unwound, the residual wait for the caller's remaining
//     admitted calls is unbounded — cancellation cannot reach non-agent
//     calls (a store read), so a host needing a total bound must cancel
//     the contexts it handed to its own calls.
//
// Resources are released only once the drain completed or was
// force-abandoned, under the graceful/forced policy documented in the
// release phase's body. Returns a ShutdownResult describing how it went.
func (app *App) ShutdownAfterDrain(drained <-chan struct{}) ShutdownResult {
	start := time.Now()
	defer func() { slog.Debug("Shutdown took " + time.Since(start).String()) }()

	app.shutdownOnce.Do(func() {
		app.shutdownResult = app.releaseResources(app.cancelAgentsBeforeRelease(drained))
	})
	return app.shutdownResult
}

// cancelAgentsBeforeRelease is ShutdownAfterDrain's first phase: cancel
// agent work, respecting the caller's drain up to the shared grace
// policy, and return the still-busy verdict the release phase needs. The
// ordering is the whole point (R3-2): cancellation — the only thing that
// can unblock a stuck run — must fire while the App and its resources
// are still fully live, never after the drain has been waited on to
// completion.
func (app *App) cancelAgentsBeforeRelease(drained <-chan struct{}) bool {
	if drained == nil {
		// No caller-side drain to respect: cancel immediately, the CLI
		// shape ShutdownWithResult has always had.
		return app.CancelAgents()
	}

	// First window: give admitted work one grace period to finish
	// against the fully live App.
	timer := time.NewTimer(agent.DefaultCancelAllGrace)
	defer timer.Stop()
	select {
	case <-drained:
		// Everything drained cooperatively. Cancellation still runs:
		// for the drained calls it is a formality, but it joins any
		// background agent work (title generation, cache keep-alive
		// replays) that no admitted call was blocked on — the same
		// single CancelAll the drain-less path performs.
		return app.CancelAgents()
	case <-timer.C:
		slog.Warn("Shutdown: drain did not finish within grace period - cancelling agent work while the app is still live")
	}

	// Second window: cancellation is now signalled — a stuck run can
	// unwind and even flush its state, because nothing has been released
	// yet — and CancelAgents' grace-bounded join decides whether
	// uncooperative work makes the shutdown forced.
	if app.CancelAgents() {
		// Work ignored cancellation and is still running after the
		// join's grace period: proceed WITHOUT waiting for the drain;
		// the forced release below leaves live writers' resources open.
		return true
	}

	// Agent work fully unwound. Whatever still holds the drain open is
	// either unwinding imminently or a non-agent call cancellation
	// cannot reach; wait for it without a second bound (see
	// ShutdownAfterDrain).
	<-drained
	return false
}

// releaseResources is ShutdownAfterDrain's second phase: run-queue pump
// stop, bounded parallel cleanup, and the conditional DB release. It
// runs only once cancelAgentsBeforeRelease has returned — no resource is
// touched while agent work may still be using it, except on the forced
// path, where live writers' DB and in-memory handles are deliberately
// LEFT OPEN (see the policy comment below).
func (app *App) releaseResources(stillBusy bool) ShutdownResult {
	var result ShutdownResult

	// Stop the run queue pump (task #340 P0-3). This must complete before DB
	// close to ensure no pump goroutines are writing when we close the connection.
	// It also deliberately precedes broker shutdown: a pump worker can publish
	// its terminal event while it unwinds after cancellation, and subscribers
	// must get the bounded Stop grace period to receive that event before EOF.
	// Pump.Stop() returns true if shutdown was forced (workers still running
	// after grace). On that path the brokers are closed immediately after the
	// same bounded window; live workers retain the DB but cannot keep shutdown
	// open indefinitely.
	if app.RunQueuePump != nil {
		pumpStillBusy := app.RunQueuePump.Stop()
		stillBusy = stillBusy || pumpStillBusy
		slog.Info("app: stopped run queue pump")
	}

	// Stop the stage-4b wake-schedule worker (the same before-DB-close
	// ordering as the pump): its timer goroutine must not claim or fire
	// schedules under a closing DB. Stop is synchronous (waits for the
	// worker loop to exit); a wake delivery already detached into its own
	// goroutine follows the same policy as supervision's detached wakes.
	if ctrl, ok := app.AgentCoordinator.(agent.WakeScheduleController); ok {
		ctrl.StopWakeScheduler()
	}

	// All subscriptions exposed by this App are owned by the App, not by the
	// caller's context. Close every broker after the pump's bounded stop/drain
	// chance so a subscriber using context.Background receives EOF only after
	// terminal events from normally unwinding pump workers have been published.
	// This ordering applies equally to graceful and forced shutdown. Forced
	// shutdown does not wait for workers beyond Pump.Stop's grace period, which
	// preserves the total shutdown bound and the no-DB-use-after-close policy.
	if app.Messages != nil {
		app.Messages.Shutdown()
	}
	if app.Sessions != nil {
		app.Sessions.Shutdown()
	}
	if shutdowner, ok := app.History.(pubsub.Shutdowner); ok {
		shutdowner.Shutdown()
	}
	if shutdowner, ok := app.Permissions.(pubsub.Shutdowner); ok {
		shutdowner.Shutdown()
	}
	if app.agentNotifications != nil {
		app.agentNotifications.Shutdown()
	}
	if app.events != nil {
		app.events.Shutdown()
	}
	// Publish heartbeat rows stopped and flush, bounded; see internal/heartbeat.
	heartbeat.Shutdown(2 * time.Second)
	result.Forced = stillBusy

	// Shutdown policy: distinguish between graceful and forced shutdown.
	//
	// Graceful shutdown (stillBusy=false): All Run() goroutines finished cleanly.
	// We can safely close resources including the DB, waiting synchronously for cleanup.
	//
	// Forced shutdown (stillBusy=true): Some Run() goroutines did not finish within
	// the 5-second grace period. Closing the DB under live writers risks corruption,
	// so we log a warning and SKIP DB cleanup. The OS will reclaim file descriptors
	// when the process exits (which CLI callers do immediately after Shutdown()).
	// This is the policy choice: bounded shutdown time over perfect cleanup.
	//
	// For library/server callers who want to combine cancellation with a
	// custom release policy, CancelAgents returns the same still-busy
	// verdict Shutdown uses; ShutdownAfterDrain is the ready-made
	// drain-aware variant.
	if stillBusy {
		slog.Warn("Shutdown: some agents did not finish within grace period - proceeding with forced shutdown (DB will NOT be closed, in-progress work may be incomplete)")
	} else {
		slog.Debug("Shutdown: all agents finished gracefully - closing resources")
	}

	// Shared shutdown context for all timeout-bounded cleanup.
	// In forced-shutdown mode we still give non-DB cleanup a bounded window,
	// but skip DB cleanup entirely.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Fork merge note: upstream 6938dedd added FlushAll for its debounced
	// message-update layer. We removed that layer (see message/message.go);
	// Update() writes synchronously, so there is nothing to drain here.

	// Collect cleanup errors from the parallel goroutines into the
	// result. A mutex-guarded slice is enough: the goroutines run
	// concurrently under wg, and Shutdown snapshots the slice under the
	// same mutex before returning.
	var errMu sync.Mutex
	var collected []error
	recordCleanupError := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		collected = append(collected, err)
		errMu.Unlock()
	}

	// Release this App's host identity AFTER agent work has been cancelled
	// (cancelAgentsBeforeRelease already ran, above, on every path into
	// releaseResources) -- graceful exit is deliberately NOT a clean
	// transition of any still-running work: this only releases the OS lock
	// / deletes the host's own row if it has no live nodes left.
	//
	// Run SEQUENTIALLY, before the parallel cleanup batch below, and bounded
	// by the same shutdownCtx -- not inside the parallel wg. The host
	// release is a DB write that must complete (or be abandoned on its own
	// bounded budget) before anything else in this function assumes the DB
	// is free to close; racing it against an arbitrary set of cleanupFuncs
	// under one best-effort timeout (which can abandon a goroutine still
	// mid-write) is exactly the ordering this sequencing avoids.
	//
	// A12: on the FORCED path, live Run goroutines did not finish within
	// the grace period and may still be writing -- releasing the host lock
	// here would let another process recover this host's still-in-flight
	// work while it is still being written. Keep the lock held until the
	// process itself exits, exactly like DB close is already skipped on
	// this same path below -- CloseKeepLock only forgets the in-memory
	// handle.

	// H4 W2: stop and join the batch dead-host maintenance goroutine BEFORE
	// any host-identity or writer release below: a pass must never run
	// against a closing/released DB. Idempotent and nil-safe.
	if app.batchRuntime != nil {
		app.batchRuntime.Stop()
	}
	app.stopBatchMaintenance()

	if app.batchRuntime != nil {
		// R11F (M2) path: the drain gate releases host identity and writer
		// — Runner drain, then host identity, then writer, all inside
		// DrainAndRelease. A Close timeout or fault fence promotes the
		// shutdown to Forced (resources retained).
		stillBusy = app.releaseBatchRuntimeGate(shutdownCtx, stillBusy, recordCleanupError)
	} else if app.batchHostStore() != nil {
		// An App whose batch runtime was never installed still owns a
		// HostStore identity if anything ensured it — release it here
		// exactly like the drain gate's graceful/forced split, so every
		// host lock is released on the real shutdown path.
		if stillBusy {
			app.batchHostReleaseKeepLock()
		} else if err := app.batchHostRelease(shutdownCtx); err != nil {
			slog.Warn("Failed to release batch host identity on shutdown", "error", err)
			recordCleanupError(err)
		}
	}
	if stillBusy {
		// The drain gate may promote a graceful shutdown to Forced (Close
		// timeout or fault fence); result.Forced was snapshotted before the
		// gate ran, so re-publish the verdict here.
		result.Forced = true
	}

	// Package B (docs/plans/2026-10-15-role-models-hot-reload.md §3.4): stop
	// and join the config disk-sync poller synchronously BEFORE the parallel
	// cleanupFuncs batch, so no poll-driven reload can run against a closing
	// MCP owner. Idempotent; nil-safe for bare App literals.
	app.stopConfigDiskSync()

	// D6 (docs/plans/2026-10-15-role-models-hot-reload.md): stop and join the
	// OAuth disk-sync poller and its journal workers synchronously BEFORE the
	// parallel cleanupFuncs batch, so no adoption or journal recovery runs
	// against closing resources. Idempotent; nil for bare App literals.
	if app.config != nil {
		app.config.StopOAuthDiskSync()
	}
	// Now run remaining cleanup tasks in parallel with an overall bounded timeout.
	var wg sync.WaitGroup

	// Stop only this App's background shells. The manager is created per App;
	// it is never a process-wide registry shared by SDK clients.
	wg.Go(func() {
		if app.BackgroundShellManager != nil {
			app.BackgroundShellManager.Close(shutdownCtx)
		}
	})

	// Call all cleanup functions.
	for _, cleanup := range app.cleanupFuncs {
		if cleanup != nil {
			wg.Go(func() {
				if err := cleanup(shutdownCtx); err != nil {
					slog.Error("Failed to cleanup app properly on shutdown", "error", err)
					recordCleanupError(err)
				}
			})
		}
	}

	// Wait for all cleanup with an independent outer timeout to guarantee
	// bounded shutdown even if a cleanup goroutine ignores shutdownCtx.
	// 10 seconds is generous: shutdownCtx already gives each cleanup 5 seconds,
	// and we want to ensure the overall Shutdown() never hangs indefinitely.
	waitTimeout := time.After(10 * time.Second)
	waitDone := make(chan struct{})
	go func() {
		wg.Wait()
		close(waitDone)
	}()

	select {
	case <-waitDone:
		// All cleanup completed within timeout.
	case <-waitTimeout:
		slog.Error("Shutdown: cleanup did not complete within outer timeout - exiting anyway (some resources may not be fully released)")
	}

	// DB cleanup: handled here, not in cleanupFuncs, so we can distinguish
	// graceful from forced shutdown. The policy is:
	// - Graceful shutdown (stillBusy=false): Close the DB synchronously.
	// - Forced shutdown (stillBusy=true): Skip DB close to avoid corrupting
	//   live writers; the OS will reclaim file descriptors on process exit.
	// R11F (M2): on the graceful path the writer was already released
	// by the drain gate (ReleaseWriter), so the DB block runs only for
	// Apps without an installed runtime or on forced shutdowns (which skip
	// the release via stillBusy, exactly as before).
	if app.dataDir != "" && (app.batchRuntime == nil || stillBusy) {
		if !stillBusy {
			// Graceful shutdown: wait synchronously for generation-safe releases.
			slog.Debug("Shutdown: closing database (graceful shutdown)")
			if len(app.dbConns) > 0 {
				for _, conn := range app.dbConns {
					if err := db.ReleaseConn(conn); err != nil {
						slog.Error("Shutdown: failed to release database connection", "error", err)
						recordCleanupError(err)
					}
				}
			} else {
				for i := 0; i < app.dbReleasesNeeded; i++ {
					if err := db.Release(app.dataDir); err != nil {
						slog.Error("Shutdown: failed to release database connection", "error", err)
						recordCleanupError(err)
					}
				}
			}
		} else {
			// Forced shutdown: skip DB close. Live writers may still be active.
			slog.Warn("Shutdown: skipping database close due to forced shutdown (live writers may still be active; OS will reclaim resources on process exit)")
		}
	}

	// Snapshot under the mutex: if the outer timeout fired, abandoned
	// cleanup goroutines may still append after this returns, and the
	// caller must never observe that live slice.
	errMu.Lock()
	result.CleanupErrors = append([]error(nil), collected...)
	errMu.Unlock()
	return result
}

// ShutdownWithResult performs the full shutdown — agent cancellation,
// run-queue pump stop, bounded parallel cleanup, DB release — and returns
// a ShutdownResult describing how it went: whether the shutdown was
// forced (agents still busy, DB release skipped) and which cleanup
// errors occurred. See the policy comment in releaseResources' body.
//
// Cancellation comes first, with no caller-side drain to respect — see
// ShutdownAfterDrain for the drain-aware variant library hosts use.
func (app *App) ShutdownWithResult() ShutdownResult {
	return app.ShutdownAfterDrain(nil)
}

// Shutdown performs the same shutdown as ShutdownWithResult and discards
// the result. Kept as the call-site-compatible entry point for the CLI's
// many `defer a.Shutdown()` sites. A caller that discards the result also
// discards ShutdownResult.Forced: after a forced shutdown the DB and the host
// lock stay pinned for the process's life, so a long-lived embedder should
// use ShutdownWithResult and exit the process when Forced is set.
func (app *App) Shutdown() {
	app.ShutdownWithResult()
}

// The update check used to live here. It is gone rather than fixed,
// because there is nothing left for it to tell.
//
// Upstream's version (afc8fd0b) ended by publishing a
// pubsub.UpdateAvailableMsg, which the Bubble Tea TUI rendered. This fork
// removed that TUI (7ff2292e) and the message type with it, leaving a
// function that spent a 30-second-bounded HTTP request on every startup
// and then discarded the answer — and doing so against the real network,
// which is why a test had to isolate around it (see
// p348_p0_1_pump_coordinator_wiring_test.go).
//
// Restoring the feature means routing it to the web UI, which is a design
// decision and a piece of work, not a one-line repair. Filed separately.

// installAgentFinalizationWiring delegates the finalization wiring install to
// the appbatch port; the behavior moved verbatim to
// appbatch.InstallAgentFinalizationWiring over FinalizationHost.
func (app *App) installAgentFinalizationWiring() error {
	return appbatch.InstallAgentFinalizationWiring(app.finalizationHost())
}

// attachVerifyRounds re-attaches the accumulated verify rounds to a freshly
// produced turn result: every turn replaces l.final, so without this only
// the last round would survive into the envelope (fork patch (verify)).
// The rounds are copied into the new slice, never aliased, so a later turn
// cannot mutate them.
func (l *cliLoop) attachVerifyRounds(result *RunResult) {
	if result == nil || len(l.verifyRoundsAll) == 0 || result.Verify != nil {
		return
	}
	result.Verify = append(result.Verify, l.verifyRoundsAll...)
}

// verifyCloseStep is the `rush run --verify` hook of the close phase: it
// runs BEFORE the reviewer pass, only when the agent's turn ended cleanly.
// A passing round (or a skipped pass) returns (_, true) and the close phase
// proceeds unchanged. A failing round with fix budget left sets the
// continuation triple to the fix prompt and returns evVerifyFix: the FSM
// loops through phaseFirst (the fix turn on the SAME session) and comes
// back here for the next round. The last failing round exits with the
// additive exit_reason=verify_failed and a non-zero exit through the
// loop's ordinary exit path.
func (l *cliLoop) verifyCloseStep() (cliStepResult, bool) {
	cfg := l.overrides.Verify
	if cfg == nil || l.verifyRoundsRun > cfg.Rounds || l.reviewerDone ||
		l.runErr != nil || l.final == nil || !l.verifyEligible {
		// A ctx that died before the loop even got here (between turns, or
		// while the fix turn ran) still ends the run canceled/timeout — never
		// as a clean exit through the close phase below.
		if cfg != nil && l.final != nil && l.ctx.Err() != nil {
			return l.verifyCanceledExit(l.sessionUsage(), nil)
		}
		return cliStepResult{}, true
	}
	// Clean end-of-turn only (the reviewerCandidate/reviewerDue family);
	// never after question, error, cancel, quota or timeout; never for a
	// reviewer-only role. There is no plan mode in this fork to gate on.
	switch l.final.ExitReason {
	case "", "stop", "end_turn", "tool_use":
	default:
		return cliStepResult{}, true
	}
	if !apprun.VerifyRoleEligible(l.overrides.ModelRole) {
		return cliStepResult{}, true
	}
	usageBefore := l.sessionUsage()
	var (
		entries   []apprun.VerifyRound
		failed    bool
		verifyErr error
	)
	l.scope.AroundVerify(l.ctx, func() {
		entries, failed, verifyErr = apprun.RunVerifyRoundRows(l.ctx, *cfg, l.env.Config.WorkingDir(), l.verifyRoundsRun+1)
	})
	// A cancelled or deadline-expired run NEVER looks successful: the
	// classification is checked before any other handling, including a
	// lock error (a cancelled lock wait is a cancellation, not a failure).
	if res, ended := l.verifyCanceledExit(usageBefore, entries); ended {
		return res, false
	}
	last := apprun.VerifyRound{Round: l.verifyRoundsRun + 1, RC: -1}
	if len(entries) > 0 {
		last = entries[len(entries)-1]
	}
	if verifyErr != nil {
		// Fail-closed: the lock could not be acquired within the wait (or
		// another setup error hit) — the run ends verify_failed with the
		// reason in the verify entry, never as a survived warning.
		if len(entries) == 0 {
			entries = []apprun.VerifyRound{last}
		}
		entries[len(entries)-1].Tail = verifyErr.Error()
		l.recordVerifyRounds(entries)
		verifyFail := apprun.VerifyLockError(*cfg, l.verifyRoundsRun, entries[len(entries)-1], verifyErr)
		final, exitErr := l.exit(verifyFail, "verify_failed")
		return cliStepResult{ev: evCloseEnded, final: final, err: exitErr}, false
	}
	l.recordVerifyRounds(entries)
	if res, ended := l.scopeGuard(); ended {
		return res, false
	}
	// An operator stop recorded between rounds is honored before the
	// outcome decision — including before a passing round returns success.
	if stopErr := l.stopError(); stopErr != nil {
		final, exitErr := l.exitPrecheck(stopErr)
		return cliStepResult{ev: evCloseEnded, final: final, err: exitErr}, false
	}
	if !failed {
		return cliStepResult{}, true
	}
	// The first failing row is the last executed entry.
	failing := entries[len(entries)-1]
	if l.verifyRoundsRun <= cfg.Rounds {
		// A fix turn remains: the tail goes back into the SAME session
		// as a new agent turn, then the loop verifies again.
		l.prompt, l.continueSessionID, l.useLast = apprun.VerifyFixPrompt(*cfg, failing), l.sessionID, false
		return cliStepResult{ev: evVerifyFix}, false
	}
	verifyFail := apprun.VerifyFailureError(*cfg, l.verifyRoundsRun, failing)
	if l.final != nil {
		l.final.ExitReason = "verify_failed"
		l.final.Error = verifyFail.Error()
	}
	final, exitErr := l.exit(verifyFail, "verify_failed")
	return cliStepResult{ev: evCloseEnded, final: final, err: exitErr}, false
}

// verifyCanceledExit classifies a run ctx that ended during the verify step:
// an owned deadline (InstallRunDeadline's WithTimeoutCause) routes through
// the SAME classifyRunTimeout a between-turns --timeout hit uses, so the
// message and exit_reason=timeout match exactly; a Ctrl-C / parent cancel
// exits canceled like a cancel between turns (turnCanceled's envelope-less
// branch: the round's usage deltas are kept). The partial round (RC -1), if
// one came back, stays in the envelope; a success is never invented. Returns
// ended=false when the ctx is still alive.
func (l *cliLoop) verifyCanceledExit(usageBefore usageMark, entries []apprun.VerifyRound) (cliStepResult, bool) {
	ctxErr := l.ctx.Err()
	if ctxErr == nil {
		return cliStepResult{}, false
	}
	if len(entries) > 0 {
		l.recordVerifyRounds(entries)
	}
	if errors.Is(ctxErr, context.DeadlineExceeded) {
		final, timeoutErr := classifyRunTimeout(l.ctx, l.final, ctxErr, l.sessionID, l.resumeRole())
		l.final = final
		final, exitErr := l.exit(timeoutErr, "timeout")
		return cliStepResult{ev: evCloseEnded, final: final, err: exitErr}, true
	}
	l.tot.addSince(usageBefore, l.sessionUsage())
	final, exitErr := l.exitCanceled()
	return cliStepResult{ev: evCloseEnded, final: final, err: exitErr}, true
}

// scopeGuard ends the run with exit_reason scope_violation when the worktree
// changed outside the write scope.
func (l *cliLoop) scopeGuard() (cliStepResult, bool) {
	if l.scope == nil || l.final == nil {
		return cliStepResult{}, false
	}
	reportCtx, cancel := review.DetachedReportContext(l.ctx)
	defer cancel()
	err := l.checkScope(reportCtx)
	if err == nil {
		return cliStepResult{}, false
	}
	final, exitErr := l.exit(err, "scope_violation")
	return cliStepResult{ev: evCloseEnded, final: final, err: exitErr}, true
}

// checkScope reports a write-scope violation once: on the envelope and as the
// returned error. A worktree that cannot be compared (not a git repository,
// git failed) is a warning, never a silent pass.
func (l *cliLoop) checkScope(ctx context.Context) error {
	if l.scope == nil || l.final == nil || l.scopeViolated {
		return nil
	}
	violations, err := l.scope.Check(ctx)
	if err != nil {
		warning := "write scope: changes made outside the file tools were NOT checked: " + err.Error()
		if !slices.Contains(l.final.Warnings, warning) {
			l.final.Warnings = append(l.final.Warnings, warning)
		}
		return nil
	}
	if len(violations) == 0 {
		return nil
	}
	l.scopeViolated = true
	var reverted []string
	var refused []writescope.RevertRefusal
	if l.overrides.ScopeRevert {
		reverted, refused = l.scope.Revert(ctx, violations)
	}
	return apprun.ApplyScopeViolations(l.final, violations, reverted, refused)
}

// recordVerifyRounds keeps the round's entries (completed or the interrupted
// partial) in the loop's accumulated list and the current envelope: every
// turn replaces l.final, and attachVerifyRounds carries the list forward.
func (l *cliLoop) recordVerifyRounds(entries []apprun.VerifyRound) {
	if len(entries) == 0 {
		return
	}
	l.verifyRoundsRun++
	l.verifyRoundsAll = append(l.verifyRoundsAll, entries...)
	if l.final != nil {
		l.final.Verify = append(l.final.Verify, entries...)
	}
}
