// Temporary bridge for the 0b-a seams of internal/app; deleted by design lane
// D2-4 (docs/plans/2026-11-15-sprint0-split-app.md section 5).

package app

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/app/appbatch"
	"github.com/PHPCraftdream/rush/internal/app/apprecovery"
	"github.com/PHPCraftdream/rush/internal/app/apprun"
	"github.com/PHPCraftdream/rush/internal/app/apprun/review"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// C4/C5 (design §3.6): the run request/overrides type cluster and the
// terminal-reconciliation cluster moved to the apprun package (request.go,
// reconcile.go); these identity aliases keep every existing root reference
// and external pin compiling.
type (
	// RunEnv is child-owned by internal/app/apprun (env.go); this alias
	// preserves the root package's public identity.
	RunEnv                 = apprun.RunEnv
	RunMode                = apprun.RunMode
	RunRequest             = apprun.RunRequest
	RunOverrides           = apprun.RunOverrides
	RunLoopControls        = apprun.RunLoopControls
	terminalReconciliation = apprun.TerminalReconciliation
)

// C4 (design §3.6): the RunMode constants are pinned by sdk/sdk.go and
// internal/serve/cmd/run as app.RunMode*; type aliases do not carry
// constants, so the root re-declares them over the child values.
const (
	RunModeTerse  = apprun.RunModeTerse
	RunModeStream = apprun.RunModeStream
	RunModeJSON   = apprun.RunModeJSON
)

// C5: continuationChainText moved to apprun (reconcile.go); this forwarder
// keeps the root unit test callers unchanged.
var continuationChainText = apprun.ContinuationChainText

// C7: reviewerToolCalls moved to apprun (run_loop.go); this forwarder
// keeps the root reviewer-outcome callers unchanged.
var reviewerToolCalls = apprun.ReviewerToolCalls

// Maintenance limits retain their original package-private locations. The
// appbatch provider closes over these values and reads them on demand.
var (
	batchMaintenanceInterval   = 60 * time.Second
	batchMaintenancePassBudget = 1 * time.Second
	batchMaintenanceMaxRoots   = 64
	batchMaintenancePageSize   = 64
)

// recoverSessionListSeam / recoverSessionPreWriteSeam are test-only seams of
// the startup recovery sweep (moved to apprecovery in lane D2-2); they are
// threaded into apprecovery.RecoverParams by recoverInterruptedTurns so
// package-app white tests keep setting them. Nil in production.
var recoverSessionListSeam func()

// recoverSessionPreWriteSeam is the blocking pre-write seam of the recovery
// sweep (task #777); see apprecovery.RecoverParams.PreWriteSeam. Nil in
// production.
var recoverSessionPreWriteSeam func()

// recoverInterruptedTurns delegates the startup recovery sweep to
// apprecovery.RecoverInterruptedTurns. Called from New (app.go) after the
// mcpOwner setup and before InitCoderAgent; the call position must not move.
// Closures resolve App fields at call time, matching the old direct reads
// (nil-field meaning preserved for bare &App{}).
func (app *App) recoverInterruptedTurns(ctx context.Context) {
	apprecovery.RecoverInterruptedTurns(ctx, apprecovery.RecoverParams{
		Messages:        app.Messages,
		Config:          app.config,
		OrphanAge:       app.recoveryOrphanAge,
		DataDirOverride: app.recoveryDataDir,
		ListSeam:        recoverSessionListSeam,
		PreWriteSeam:    recoverSessionPreWriteSeam,
	})
}

func runOnFinishHook(hook, sessionID, exitReason string, cost float64, tokens int64, duration time.Duration) {
	apprun.RunOnFinishHook(hook, sessionID, exitReason, cost, tokens, duration)
}

// Thin same-name private wrappers over the Sh2 run-cluster free functions,
// kept so cliLoop/RunLoop call sites and tests stay unchanged.
func (app *App) resolveSession(ctx context.Context, continueSessionID string, useLast bool) (coresession.Session, error) {
	return apprun.ResolveSession(app.gateParams(), ctx, continueSessionID, useLast)
}

func (app *App) resolveRunRole(overrides *RunOverrides) error {
	return resolveRunRole(app.runEnv(), overrides)
}

func (app *App) drainPendingBeforeRun(ctx context.Context, sessionID string) error {
	return apprun.DrainPendingBeforeRun(app.gateParams(), ctx, sessionID)
}

func (app *App) waitLocalOwnerReleased(ctx context.Context, sessionID string) error {
	return apprun.WaitLocalOwnerReleased(app.gateParams(), ctx, sessionID)
}

func (app *App) disableSubAgentToolsInConfig() {
	apprun.DisableSubAgentToolsInConfig(app.gateParams())
}

func (app *App) disableToolsInConfig(toolNames []string) {
	apprun.DisableToolsInConfig(app.gateParams(), toolNames)
}

func (app *App) captureReviewBasis(ctx context.Context, role config.SelectedModelType, prompt string, start time.Time) *review.ReviewBasis {
	return apprun.CaptureReviewBasis(app.gateParams(), ctx, role, prompt, start)
}

func (app *App) reviewerTurnPrompt(ctx context.Context, sessionID string, basis *review.ReviewBasis) string {
	return reviewerTurnPrompt(app.runEnv(), ctx, sessionID, basis)
}

func (app *App) gateParams() apprun.GateParams {
	return runGateParams(app.runEnv())
}

func (app *App) reviewerPassBlocked(ctx context.Context, source agent.ReactionDebtSource, sessionID string, stderr io.Writer) bool {
	return apprun.ReviewerPassBlocked(app.gateParams(), ctx, source, sessionID, stderr)
}

func (app *App) attachReview(ctx context.Context, final *RunResult, sessionID, reviewText string, stderr io.Writer) {
	attachReview(app.runEnv(), ctx, final, sessionID, reviewText, stderr)
}

func (app *App) reconcileTerminalMessage(
	ctx context.Context,
	sessionID string,
	baselineIDs map[string]struct{},
	baselineKnown bool,
	runStart time.Time,
	ownID string,
	ownIDs map[string]struct{},
) (terminalReconciliation, error) {
	return apprun.ReconcileTerminalMessage(app.runEnv(), ctx, sessionID, baselineIDs, baselineKnown, runStart, ownID, ownIDs)
}

func (app *App) collectSubAgentOutputs(ctx context.Context, parentSessionID string) []SubAgentOutput {
	return collectSubAgentOutputs(app.runEnv(), ctx, parentSessionID)
}

func (app *App) subAgentSummaryStats(ctx context.Context, parentSessionID string) (count int, totalChars int) {
	return subAgentSummaryStats(app.runEnv(), ctx, parentSessionID)
}

func (app *App) prepareExecuteRun(ctx context.Context, req RunRequest) (_ context.Context, cancel context.CancelFunc, setup *runExecSetup, err error) {
	return prepareExecuteRun(app.runEnv(), ctx, req)
}

// batchCLIParams snapshots the batch capability set at wrapper entry (the
// Sh5 port input, appbatch.BatchCLIParams). Every closure resolves its App
// field lazily at the same moment the old method body read it. A nil App
// yields a zero params (nil closures); the appbatch bodies keep the
// nil-App behaviour through their own guards.
func (app *App) batchCLIParams() appbatch.BatchCLIParams {
	if app == nil {
		return appbatch.BatchCLIParams{}
	}
	env := app.runEnv()
	return appbatch.BatchCLIParams{
		WorkspaceRoot:       env.WorkspaceRoot,
		Sessions:            env.Sessions,
		Messages:            env.Messages,
		Coord:               env.Coord,
		Perms:               env.Perms,
		DB:                  env.DB,
		DataDir:             env.DataDir,
		ProcessHome:         env.ProcessHome,
		GetBatchFaultOutput: env.GetBatchFaultOutput,
		DBConns:             func() []*sql.DB { return app.dbConns },
		ReadDB:              func() *sql.DB { return app.readDB },
		DBReleasesNeeded:    func() int { return app.dbReleasesNeeded },
		ActivityConn:        app.activityConn,
		Owner:               app.batchOwnerHandle,
		MaintenanceBounds: func() appbatch.MaintenanceBounds {
			return appbatch.MaintenanceBounds{
				Interval:   batchMaintenanceInterval,
				PassBudget: batchMaintenancePassBudget,
				MaxRoots:   batchMaintenanceMaxRoots,
				PageSize:   batchMaintenancePageSize,
			}
		},
		BatchInstall:        func() *agent.BatchInstall { return app.batchInstall },
		BatchRuntime:        func() *appbatch.BatchRuntime { return app.batchRuntime },
		BatchWorkIngress:    func() agent.BatchWorkIngress { return app.batchWorkIngress },
		BatchTimeoutWake:    func() *appbatch.TimeoutWakeDispatcher { return app.batchTimeoutWake },
		SetBatchTimeoutWake: func(d *appbatch.TimeoutWakeDispatcher) { app.batchTimeoutWake = d },
	}
}

// batchOwnerHandle returns this App's registry key, creating it on first
// use. Safe for concurrent callers and for bare App literals; a nil App
// yields a nil key, as the nil *App key did before.
func (app *App) batchOwnerHandle() *appbatch.Owner {
	if app == nil {
		return nil
	}
	if o := app.batchOwner.Load(); o != nil {
		return o
	}
	app.batchOwner.CompareAndSwap(nil, &appbatch.Owner{})
	return app.batchOwner.Load()
}

// batchInstallParams is the explicit input of the Sh5 install port
// (appbatch.InstallParams): InstallRuntime, ReleaseBatchRuntimeGate and
// their release seams.
func (app *App) batchInstallParams() appbatch.InstallParams {
	if app == nil {
		return appbatch.InstallParams{}
	}
	cli := app.batchCLIParams()
	return appbatch.InstallParams{
		CLI:                    cli,
		ParkResume:             app.batchParkResume,
		HostEnsure:             func(ctx context.Context) (string, error) { return appbatch.BatchHostEnsure(cli, ctx) },
		HostRelease:            func(ctx context.Context) error { return appbatch.BatchHostRelease(cli, ctx) },
		HostReleaseKeepLock:    func() { appbatch.BatchHostReleaseKeepLock(cli) },
		DrainResidual:          func() { appbatch.DrainResidualConstructions(cli) },
		HandleFaultOutput:      func(fault error) { appbatch.HandleBatchFaultOutput(cli, fault) },
		ReleaseWriter:          func() error { return releaseBatchWriterParams(cli) },
		FinalizationAuth:       app.finalizationAuthorityRegistry,
		GetBatchHeldAnswerSink: func() agent.BatchHeldAnswerSink { return app.batchHeldAnswerSink },
		SetBatchHeldAnswerSink: func(sink agent.BatchHeldAnswerSink) { app.batchHeldAnswerSink = sink },
		SetBatchWorkIngress:    func(ingress agent.BatchWorkIngress) { app.batchWorkIngress = ingress },
		SetBatchModelControl:   func(mc agent.BatchModelControl) { app.batchModelControl = mc },
		SetBatchLiveReader:     func(r *session.BatchLiveReader) { app.batchLiveReader = r },
		SetBatchRuntime:        func(rt *appbatch.BatchRuntime) { app.batchRuntime = rt },
		SetBatchInstall:        func(install *agent.BatchInstall) { app.batchInstall = install },
	}
}

// releaseBatchWriterParams releases the App's pooled DB references exactly
// like the graceful branch of releaseResources' DB block (per
// Connect/ConnectRead call, or the legacy dbReleasesNeeded count for
// hand-assembled Apps). Delegates to the appbatch pool-release helper.
func releaseBatchWriterParams(cli appbatch.BatchCLIParams) error {
	var firstErr error
	record := func(err error) {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if conns := cli.DBConns(); len(conns) > 0 {
		for _, conn := range conns {
			record(db.ReleaseConn(conn))
		}
		return firstErr
	}
	for i := 0; i < cli.DBReleasesNeeded(); i++ {
		record(db.Release(cli.DataDir()))
	}
	return firstErr
}

// batchFaultRunResult builds the fault envelope payload for the batch-fault
// JSON writer; it stays in package app because it constructs the run-result
// protocol types. appbatch.FaultEnvelopeWriter receives it as the injected
// fault-result builder.
func batchFaultRunResult(sessionID string, fault error) any {
	text := "batch runner fault"
	if fault != nil {
		text = fault.Error()
	}
	return &RunResult{SessionID: sessionID, ExitReason: "batch_fault", Error: text, ToolCalls: []ToolCallStat{}, FinalText: "", Usage: UsageInfo{}}
}

// Thin same-signature wrappers over the appbatch exported free functions,
// kept so the composition root, lifecycle, agent setup and tests keep
// calling the App methods. The bodies live in internal/app/appbatch.
func (app *App) BatchOwnerRuntime() bool {
	return appbatch.BatchOwnerRuntime(app.batchCLIParams())
}

func (app *App) DataDirectory() string {
	return appbatch.DataDirectory(app.batchCLIParams())
}

func (app *App) BatchCLISession(ctx context.Context, id string) (coresession.Session, error) {
	return appbatch.BatchCLISession(app.batchCLIParams(), ctx, id)
}

func (app *App) BatchCLISpec(ctx context.Context, owner, messageID string, spec jobbatch.Spec) (jobbatch.Spec, func(), error) {
	return appbatch.BatchCLISpecWithQuestionRoute(app.batchCLIParams(), ctx, owner, messageID, spec, true)
}

func (app *App) BatchSubmit(ctx context.Context, owner string, spec jobbatch.Spec) (string, error) {
	return appbatch.BatchSubmitRefWithQuestionRoute(app.batchCLIParams(), ctx, owner, spec, nil, true)
}

// BatchAutoApproveOwner lets the tool calls of an API-owned batch service
// session run without a prompt. Only the "auto" token permission mode asks for
// it; the service session has no user to answer a prompt, and it is never a
// conversational session.
func (app *App) BatchAutoApproveOwner(owner string) {
	appbatch.BatchAutoApproveOwner(app.batchCLIParams(), owner)
}

// BatchSubmitRef is kept for the served intake and other route-ful callers.
func (app *App) BatchSubmitRef(ctx context.Context, owner string, spec jobbatch.Spec, ref func(root string) string) (string, error) {
	return appbatch.BatchSubmitRefWithQuestionRoute(app.batchCLIParams(), ctx, owner, spec, ref, true)
}

// BatchSubmitRefUnattended serves the standalone unattended CLI batch surface:
// no answering process is bound, so agent leaves must not get ask_question.
func (app *App) BatchSubmitRefUnattended(ctx context.Context, owner string, spec jobbatch.Spec) (string, error) {
	return appbatch.BatchSubmitRefWithQuestionRoute(app.batchCLIParams(), ctx, owner, spec, nil, false)
}

// BatchNodeOutput returns the live output of one node of a root this process
// still holds, or an error when it is released, expired or not started. It is
// bounded by ctx: the output of a node that is still running blocks until it
// ends, so callers pass only terminal nodes with a short deadline.
func (app *App) BatchNodeOutput(ctx context.Context, owner, root, node string) (string, error) {
	return appbatch.BatchNodeOutput(app.batchCLIParams(), ctx, owner, root, node)
}

// BatchAnswerHeld answers the held question of a child of an owner session in
// the same batch execution (never as a new generation). The error is
// agent.ErrBatchHeldAnswerNone or a stale/stopped sentinel when there is no
// current question to answer.
func (app *App) BatchAnswerHeld(ctx context.Context, owner, childSessionID, text string) error {
	return appbatch.BatchAnswerHeld(app.batchCLIParams(), ctx, owner, childSessionID, text)
}

func (app *App) BatchRelease(ctx context.Context, owner, root string) error {
	return appbatch.BatchRelease(app.batchCLIParams(), ctx, owner, root)
}

// BatchResult reads the stored tree plus, for every task node, its captured
// output and one output status (appbatch.BatchOutputAvailable including a
// zero-byte read, BatchOutputNotStarted for a never-started leaf, or
// BatchOutputExpired after release evicted the cache entry). Non-sentinel
// output-read failures are returned wrapped as before.
func (app *App) BatchResult(ctx context.Context, owner, root string) ([]db.BatchNode, map[string]string, map[string]string, error) {
	return appbatch.BatchResult(app.batchCLIParams(), ctx, owner, root)
}

func (app *App) BatchAdd(ctx context.Context, root, node string, items []jobbatch.Spec) error {
	return appbatch.BatchAdd(app.batchCLIParams(), ctx, root, node, items)
}

// BatchAddWithQuestionRoute appends to an owned live root using the route
// decision selected by the trusted intake, preserving BatchAdd's ownership checks.
func (app *App) BatchAddWithQuestionRoute(ctx context.Context, root, node string, items []jobbatch.Spec, questionRoute bool) error {
	return appbatch.BatchAddWithQuestionRoute(app.batchCLIParams(), ctx, root, node, items, questionRoute)
}

// BatchOwnerQuestions lists the exact questions of one owned root that the
// actor (appbatch.QuestionActor: the owner session, or the local operator a
// park-resume profile declares) was reached by. It reads through the App's read pool: it opens no connection and runs no
// migration. A store fault is an error, never an empty list.
func (app *App) BatchOwnerQuestions(ctx context.Context, owner, root string) ([]appbatch.LocalQuestion, bool, error) {
	conn, release, err := app.BatchOwnerDB(ctx, owner, true)
	if err != nil {
		return nil, false, err
	}
	defer release()
	actor, err := appbatch.QuestionActor(ctx, conn, app.batchParkResume.Principal, owner, root)
	if err != nil {
		return nil, false, err
	}
	if actor.Kind == "session" {
		return appbatch.ReadOwnerRootQuestions(ctx, conn, owner, root, appbatch.BatchQuestionListCap)
	}
	scope, err := appbatch.NewLocalQuestionScopeFromPrincipal(actor)
	if err != nil {
		return nil, false, err
	}
	return appbatch.ReadLocalRootQuestions(ctx, conn, scope, root, appbatch.BatchQuestionListCap)
}

// BatchQuestionAnswerable reports whether a listed question of owner can be
// answered now (appbatch.QuestionAnswerable).
func (app *App) BatchQuestionAnswerable(owner string, q appbatch.LocalQuestion) bool {
	return appbatch.QuestionAnswerable(app.batchParkResume, app.batchInstall, owner, q)
}

// BatchOwnerAnswerExact accepts one exact served answer for a root the owner
// session owns (appbatch.BatchActorAnswerExact). The owner is a parameter,
// never read from a request body, and the actor is appbatch.QuestionActor's;
// the receipt carries the deterministic answer ref and the consumption
// receipt read after the accept (delivered is true only when the answer row's
// consumed_message_id exists). Typed refusals surface the resume and
// sessionbatch sentinels (unknown or foreign root, stale revision, different
// bytes, not live, read-only hop); any other error is a store fault and is
// never a receipt.
func (app *App) BatchOwnerAnswerExact(ctx context.Context, owner, root, node string, token, sequence, routeRevision int64, text string) (appbatch.BatchOwnerAnswerReceipt, error) {
	if app == nil || app.DB == nil {
		return appbatch.BatchOwnerAnswerReceipt{}, errors.New("appbatch: exact answer: no database handle")
	}
	conn, release, err := app.BatchOwnerDB(ctx, owner, false)
	if err != nil {
		return appbatch.BatchOwnerAnswerReceipt{}, err
	}
	defer release()
	actor, err := appbatch.QuestionActor(ctx, conn, app.batchParkResume.Principal, owner, root)
	if err != nil {
		return appbatch.BatchOwnerAnswerReceipt{}, err
	}
	return appbatch.BatchActorAnswerExact(ctx, conn, actor, owner, root, node, token, sequence, routeRevision, text,
		appbatch.DrivenAccept(app.batchParkResume, app.AgentCoordinator))
}

// BatchOwnerAnswerStatus reports the truthful state of one accepted exact
// answer (appbatch.ReadOwnerAnswerStatus) for a root the owner session owns.
// The owner is a parameter, never read from a request body; an unknown or
// foreign ref and a foreign root are the same resume.ErrUnknownQuestion.
func (app *App) BatchOwnerAnswerStatus(ctx context.Context, owner, root, node, ref string) (appbatch.BatchOwnerAnswerStatus, error) {
	conn, release, err := app.BatchOwnerDB(ctx, owner, true)
	if err != nil {
		return appbatch.BatchOwnerAnswerStatus{}, err
	}
	defer release()
	return appbatch.ReadOwnerAnswerStatus(ctx, conn, owner, root, node, ref)
}

func (app *App) findOrphanPartial(ctx context.Context, sessionID string) *RecoveredPartial {
	return findOrphanPartial(app.runEnv(), ctx, sessionID)
}

// findOrphanPartial scans the session for the latest assistant message that
// has a Partial finish (mid-stream checkpoint) and is unfinished. Used by
// RunNonInteractive to surface recovered text in the envelope.
// Returns nil if no orphan found. Fork patch: batch 8.
// It stays in package app: it consumes RunEnv and produces the run-result
// protocol type RecoveredPartial.
func findOrphanPartial(env RunEnv, ctx context.Context, sessionID string) *RecoveredPartial {
	msgs, err := env.Messages().List(ctx, sessionID)
	if err != nil {
		return nil
	}
	// Find the LATEST assistant message that is partial and unfinished.
	for i := len(msgs) - 1; i >= 0; i-- {
		m := msgs[i]
		if m.Role != message.Assistant {
			continue
		}
		if m.IsPartial() && !m.IsFinished() {
			text := m.FullText()
			var lastFlushAt int64
			if f := m.FinishPart(); f != nil {
				lastFlushAt = f.Time
			}
			return &RecoveredPartial{
				MessageID:   m.ID,
				Chars:       len(text),
				LastFlushAt: lastFlushAt,
				Text:        text,
			}
		}
		// Only surface the LATEST orphan — stop at the first assistant
		// message we encounter (going backwards).
		break
	}
	return nil
}

func (app *App) batchCutoverWriter() *sql.DB {
	return appbatch.CutoverWriter(app.batchCLIParams())
}

func (app *App) batchCutoverReader(writer *sql.DB) *sql.DB {
	return appbatch.CutoverReader(app.batchCLIParams(), writer)
}

func (app *App) batchFinishedWork(ctx context.Context, sessionID string) ([]appbatch.QuotaWorkRow, bool, error) {
	return appbatch.BatchFinishedWork(app.batchCLIParams(), ctx, sessionID)
}

func (app *App) batchHostStore() *sessionhosts.HostStore {
	return appbatch.BatchHostStore(app.batchCLIParams())
}

func (app *App) batchNoticeStore() *session.SessionNoticeStore {
	return appbatch.BatchNoticeStore(app.batchCLIParams())
}

func (app *App) batchHostEnsure(ctx context.Context) (string, error) {
	return appbatch.BatchHostEnsure(app.batchCLIParams(), ctx)
}

func (app *App) batchHostRelease(ctx context.Context) error {
	return appbatch.BatchHostRelease(app.batchCLIParams(), ctx)
}

func (app *App) batchHostReleaseKeepLock() {
	appbatch.BatchHostReleaseKeepLock(app.batchCLIParams())
}

func (app *App) batchCutoverStoresForget() {
	appbatch.BatchCutoverStoresForget(app.batchCLIParams())
}

func (app *App) batchCutoverHostLiveness() func(string) sessionhosts.HostLockStatus {
	return appbatch.BatchCutoverHostLiveness(app.batchCLIParams())
}

func (app *App) batchCutoverDebtOwners(ctx context.Context, ids []string) (map[string]bool, error) {
	return appbatch.BatchCutoverDebtOwners(app.batchCLIParams(), ctx, ids)
}

func (app *App) batchCutoverLiveWork(ctx context.Context, ids []string) map[string]appbatch.BatchWorkFacts {
	return appbatch.BatchCutoverLiveWork(app.batchCLIParams(), ctx, ids)
}

func (app *App) drainResidualConstructions() {
	appbatch.DrainResidualConstructions(app.batchCLIParams())
}

func (app *App) startBatchMaintenance() {
	appbatch.StartBatchMaintenance(app.batchCLIParams())
}

func (app *App) batchMaintenancePass() {
	appbatch.BatchMaintenancePass(app.batchCLIParams())
}

func (app *App) stopBatchMaintenance() {
	appbatch.StopBatchMaintenance(app.batchCLIParams())
}

func (app *App) handleBatchFaultOutput(fault error) {
	appbatch.HandleBatchFaultOutput(app.batchCLIParams(), fault)
}

// batchRuntimeConfigHook is a test-only seam applied to the runtime config
// right after the factory build and BEFORE the fault watcher starts; it is
// threaded into appbatch.InstallRuntime through InstallParams so package-app
// white tests keep setting it. Nil in production.
var batchRuntimeConfigHook func(*appbatch.BatchRuntimeConfig)

// batchInstallDepsHook is a test-only, per-install dependency decorator.
var batchInstallDepsHook func(*agent.BatchInstallDeps)

// batchInstallWiringHook observes the completed app-owned wake wiring in tests.
var batchInstallWiringHook func(agent.BatchInstallDeps)

func (app *App) installBatchRuntime(ctx context.Context) error {
	params := app.batchInstallParams()
	params.RuntimeConfigHook = batchRuntimeConfigHook
	params.InstallDepsHook = batchInstallDepsHook
	params.InstallWiringHook = batchInstallWiringHook
	return appbatch.InstallRuntime(params, ctx)
}

func (app *App) releaseBatchRuntimeGate(ctx context.Context, stillBusy bool, record func(error)) bool {
	return appbatch.ReleaseBatchRuntimeGate(app.batchInstallParams(), ctx, stillBusy, record)
}

// Temporary bridge declarations (LoopHost seam and turnRunFunc); deleted by design lanes D2-3/D2-4.
// LoopHost is the pipeline seam the run loops (cliLoop, RunLoop) call
// back through: free-function-shaped methods over a RunEnv captured by the
// implementation. Unexported by design; package-app tests may use it.
type LoopHost interface {
	executeRun(ctx context.Context, req RunRequest) (*RunResult, error)
	drainPendingBeforeRun(ctx context.Context, sessionID string, stderr io.Writer) error
	waitLocalOwnerReleased(ctx context.Context, sessionID string, stderr io.Writer) error
	captureReviewBasis(ctx context.Context, role config.SelectedModelType, prompt string, start time.Time) *review.ReviewBasis
	attachReview(ctx context.Context, final *RunResult, sessionID, reviewText string, stderr io.Writer)
	reconcileTerminalMessage(ctx context.Context, sessionID string, baselineIDs map[string]struct{}, baselineKnown bool, runStart time.Time, ownID string, ownIDs map[string]struct{}) (terminalReconciliation, error)
	collectSubAgentOutputs(ctx context.Context, parentSessionID string) []SubAgentOutput
	subAgentSummaryStats(ctx context.Context, parentSessionID string) (count int, totalChars int)
	findOrphanPartial(ctx context.Context, sessionID string) *RecoveredPartial
	batchCutoverWriter() *sql.DB
	batchCutoverReader(writer *sql.DB) *sql.DB
	batchFinishedWork(ctx context.Context, sessionID string) ([]appbatch.QuotaWorkRow, bool, error)
}

// loopHost adapts a RunEnv to LoopHost: every method resolves through the
// env's closures, so the adapter carries no *App. App itself must not
// satisfy LoopHost: executeRun is a free function, not an App method.
type loopHost struct {
	env RunEnv
}

func newLoopHost(env RunEnv) *loopHost {
	return &loopHost{env: env}
}

func (app *App) loopHost() *loopHost {
	return newLoopHost(app.runEnv())
}

func (h *loopHost) executeRun(ctx context.Context, req RunRequest) (*RunResult, error) {
	return executeRun(h.env, ctx, req)
}

func (h *loopHost) drainPendingBeforeRun(ctx context.Context, sessionID string, stderr io.Writer) error {
	return apprun.DrainPendingBeforeRun(waitingGateParams(h.env, stderr), ctx, sessionID)
}

func (h *loopHost) waitLocalOwnerReleased(ctx context.Context, sessionID string, stderr io.Writer) error {
	return apprun.WaitLocalOwnerReleased(waitingGateParams(h.env, stderr), ctx, sessionID)
}

// cliWaitNoticeFirst delays the first line of a silent in-process wait; a var
// so a test can shrink it.
var cliWaitNoticeFirst = apprun.WaitNoticeFirst

// waitingGateParams is runGateParams plus the sink of those lines.
func waitingGateParams(env RunEnv, stderr io.Writer) apprun.GateParams {
	p := runGateParams(env)
	p.Stderr, p.WaitNoticeFirst = stderr, cliWaitNoticeFirst
	return p
}

// tickQueuedWait counts one Drain that queued behind another turn.
func (l *cliLoop) tickQueuedWait() {
	l.queuedWait.Out, l.queuedWait.SessionID, l.queuedWait.First = l.errOut(), l.sessionID, cliWaitNoticeFirst
	l.queuedWait.What = "the reaction turn queued behind another turn of this process"
	l.queuedWait.Tick()
}

func (h *loopHost) captureReviewBasis(ctx context.Context, role config.SelectedModelType, prompt string, start time.Time) *review.ReviewBasis {
	return apprun.CaptureReviewBasis(runGateParams(h.env), ctx, role, prompt, start)
}

func (h *loopHost) attachReview(ctx context.Context, final *RunResult, sessionID, reviewText string, stderr io.Writer) {
	attachReview(h.env, ctx, final, sessionID, reviewText, stderr)
}

func (h *loopHost) reconcileTerminalMessage(ctx context.Context, sessionID string, baselineIDs map[string]struct{}, baselineKnown bool, runStart time.Time, ownID string, ownIDs map[string]struct{}) (terminalReconciliation, error) {
	return apprun.ReconcileTerminalMessage(h.env, ctx, sessionID, baselineIDs, baselineKnown, runStart, ownID, ownIDs)
}

func (h *loopHost) collectSubAgentOutputs(ctx context.Context, parentSessionID string) []SubAgentOutput {
	return collectSubAgentOutputs(h.env, ctx, parentSessionID)
}

func (h *loopHost) subAgentSummaryStats(ctx context.Context, parentSessionID string) (count int, totalChars int) {
	return subAgentSummaryStats(h.env, ctx, parentSessionID)
}

func (h *loopHost) findOrphanPartial(ctx context.Context, sessionID string) *RecoveredPartial {
	return findOrphanPartial(h.env, ctx, sessionID)
}

func (h *loopHost) batchCutoverWriter() *sql.DB {
	return h.env.BatchCutoverWriter()
}

func (h *loopHost) batchCutoverReader(writer *sql.DB) *sql.DB {
	return h.env.BatchCutoverReader(writer)
}

func (h *loopHost) batchFinishedWork(ctx context.Context, sessionID string) ([]appbatch.QuotaWorkRow, bool, error) {
	return h.env.BatchFinishedWork(ctx, sessionID)
}

// turnRunFunc is the shape of the per-turn runner the phase loop hands to
// its turn goroutine: the coordinator Run/RunWithOverrides/
// RunWithCredentials dispatch for the primary turn, or the reviewer pass's
// fixed RunWithOverrides call.
type turnRunFunc func(ctx context.Context, sessionID, prompt string) (*fantasy.AgentResult, error)

// cliLoopTurnDoneSeam is a test-only hook called right after each loop turn's
// ExecuteRun returns, before its result is classified. Lets a test land a
// cancellation exactly between a finished turn and the loop's next decision.
// nil in every production path.
var cliLoopTurnDoneSeam func()

// cliLoopBeforeDrainSeam is a test-only hook called after the pre-launch
// checks passed and right before a Drain's ExecuteRun starts: the window in
// which an operator's `sessions cancel` can land after the check. nil in every
// production path.
var cliLoopBeforeDrainSeam func()

// ---------------------------------------------------------------------------
// Temporary D2-3 bottom-plane bridge: package review
// (internal/app/apprun/review) owns these names now. Lane D2-4 deletes this
// block together with the rest of app_bridge.go.
// ---------------------------------------------------------------------------

// RunResult forwards to package review.
type RunResult = review.RunResult

// RecoveredPartial forwards to package review.
type RecoveredPartial = review.RecoveredPartial

// ToolCallStat forwards to package review.
type ToolCallStat = review.ToolCallStat

// SubAgentOutput forwards to package review.
type SubAgentOutput = review.SubAgentOutput

// UsageInfo forwards to package review.
type UsageInfo = review.UsageInfo

// SessionUsageInfo forwards to package review.
type SessionUsageInfo = review.SessionUsageInfo

// RunIncompleteError forwards to package review.
type RunIncompleteError = review.RunIncompleteError

// runIncompleteError is the package-app spelling of review.RunIncompleteError.
type runIncompleteError = review.RunIncompleteError

// runQueuedError is the package-app spelling of review.RunQueuedError.
type runQueuedError = review.RunQueuedError

// agentTurnResponse is the package-app spelling of review.AgentTurnResponse.
type agentTurnResponse = review.AgentTurnResponse

// credentialsRunner is the package-app spelling of review.CredentialsRunner.
type credentialsRunner = review.CredentialsRunner

// FinishedWork forwards to package review.
type FinishedWork = review.FinishedWork

// PendingChildQuestion forwards to package review.
type PendingChildQuestion = review.PendingChildQuestion

const (
	reviewerPassMarker       = review.ReviewerPassMarker
	reviewerPassPrompt       = review.ReviewerPassPrompt
	reviewerPassTimeout      = review.ReviewerPassTimeout
	reviewerStallMaxAttempts = review.ReviewerStallMaxAttempts
)

// ErrInvalidStripJSON forwards to package review.
var ErrInvalidStripJSON = review.ErrInvalidStripJSON

// ErrRunQueued forwards to package review.
var ErrRunQueued = review.ErrRunQueued

// ErrReviewerUnresponsive forwards to package review.
var ErrReviewerUnresponsive = review.ErrReviewerUnresponsive

// NewRunIncompleteError forwards to package review.
func NewRunIncompleteError(reason, detail string) *RunIncompleteError {
	return review.NewRunIncompleteError(reason, detail)
}

var (
	buildSessionUsageInfo       = review.BuildSessionUsageInfo
	buildRunResult              = review.BuildRunResult
	stripAndExtractJSON         = review.StripAndExtractJSON
	stripAndValidateJSON        = review.StripAndValidateJSON
	stripJSONEnvelope           = review.StripJSONEnvelope
	isSessionsIDConstraintError = review.IsSessionsIDConstraintError
	runFailed                   = review.RunFailed
	isPeakHoursStop             = review.IsPeakHoursStop
	sessionBusyGuidance         = review.SessionBusyGuidance
	cancelledRunError           = review.CancelledRunError
	turnRefusedByOwner          = review.TurnRefusedByOwner
	runAgentTurnRecovered       = review.RunAgentTurnRecovered
	drainOutcomeError           = review.DrainOutcomeError
	retryStalledReviewerPass    = review.RetryStalledReviewerPass
)

// C7 (design §3.1): the loopHost adapter implements the child-owned
// apprun.LoopHost exported method set alongside the root lowercase set
// (distinct methods, no conflict). apprun.NewRunLoop's host field and the
// moved RunLoop methods call this set.
func (h *loopHost) ExecuteRun(ctx context.Context, req RunRequest) (*RunResult, error) {
	return executeRun(h.env, ctx, req)
}

func (h *loopHost) DrainPendingBeforeRun(ctx context.Context, sessionID string) error {
	return apprun.DrainPendingBeforeRun(runGateParams(h.env), ctx, sessionID)
}

func (h *loopHost) WaitLocalOwnerReleased(ctx context.Context, sessionID string) error {
	return apprun.WaitLocalOwnerReleased(runGateParams(h.env), ctx, sessionID)
}

func (h *loopHost) CaptureReviewBasis(ctx context.Context, role config.SelectedModelType, prompt string, start time.Time) *review.ReviewBasis {
	return apprun.CaptureReviewBasis(runGateParams(h.env), ctx, role, prompt, start)
}

func (h *loopHost) AttachReview(ctx context.Context, final *RunResult, sessionID, reviewText string, stderr io.Writer) {
	attachReview(h.env, ctx, final, sessionID, reviewText, stderr)
}

func (h *loopHost) ReconcileTerminalMessage(ctx context.Context, sessionID string, baselineIDs map[string]struct{}, baselineKnown bool, runStart time.Time, ownID string, ownIDs map[string]struct{}) (terminalReconciliation, error) {
	return apprun.ReconcileTerminalMessage(h.env, ctx, sessionID, baselineIDs, baselineKnown, runStart, ownID, ownIDs)
}

func (h *loopHost) CollectSubAgentOutputs(ctx context.Context, parentSessionID string) []SubAgentOutput {
	return collectSubAgentOutputs(h.env, ctx, parentSessionID)
}

func (h *loopHost) SubAgentSummaryStats(ctx context.Context, parentSessionID string) (count int, totalChars int) {
	return subAgentSummaryStats(h.env, ctx, parentSessionID)
}

func (h *loopHost) FindOrphanPartial(ctx context.Context, sessionID string) *RecoveredPartial {
	return findOrphanPartial(h.env, ctx, sessionID)
}

func (h *loopHost) BatchCutoverWriter() *sql.DB {
	return h.env.BatchCutoverWriter()
}

func (h *loopHost) BatchCutoverReader(writer *sql.DB) *sql.DB {
	return h.env.BatchCutoverReader(writer)
}

func (h *loopHost) BatchFinishedWork(ctx context.Context, sessionID string) ([]appbatch.QuotaWorkRow, bool, error) {
	return h.env.BatchFinishedWork(ctx, sessionID)
}

// finalizationAuthorityRegistry delegates to the appbatch port; the behavior
// moved verbatim to appbatch.FinalizationAuthorityRegistry over
// FinalizationHost.
func (app *App) finalizationAuthorityRegistry() *agent.FinalizationAuthorityRegistry {
	return appbatch.FinalizationAuthorityRegistry(app.finalizationHost())
}

// BatchDurableCapabilities is this App's durable-batch port: it works only
// with WithBatchParkResume.
func (app *App) BatchDurableCapabilities() appbatch.DurableBatchCapabilities {
	return appbatch.DurableCapabilities(app.batchCLIParams())
}

// BatchSubmitDurable is the stamped durable submit behind the fail-closed
// capability port; nil caps refuse with park_unavailable.
func (app *App) BatchSubmitDurable(ctx context.Context, owner string, spec jobbatch.Spec, caps appbatch.DurableBatchCapabilities) (string, error) {
	return appbatch.BatchSubmitDurable(app.batchCLIParams(), ctx, owner, spec, caps)
}

// BatchWaitDurable waits for a durable root until it settles or pauses on
// human questions (appbatch.BatchWaitDurable).
func (app *App) BatchWaitDurable(ctx context.Context, owner, root string) (db.BatchNode, *appbatch.LocalResumeResult, error) {
	return appbatch.BatchWaitDurable(app.batchCLIParams(), ctx, owner, root)
}

// BatchResumeLocal drives one handed-off durable local root from this
// process (appbatch.ResumeLocalRoot): exact root resolution, owner-principal
// check, old-host probe, claim/attach and drive. caps and clock are caller
// parameters; nil caps refuse with park_unavailable.
func (app *App) BatchResumeLocal(ctx context.Context, target string, caps appbatch.DurableBatchCapabilities, clock func() int64) (appbatch.LocalResumeResult, error) {
	return appbatch.ResumeLocalRoot(ctx, app.batchCLIParams(), target, caps, clock)
}

// BatchResumeOwned is BatchResumeLocal for one root the owner session holds,
// with this App's capabilities and the wall clock. A missing root and another
// session's root are the same unknown_root refusal.
func (app *App) BatchResumeOwned(ctx context.Context, owner, root string) (appbatch.LocalResumeResult, error) {
	var none appbatch.LocalResumeResult
	if app == nil || app.DB == nil {
		return none, &appbatch.ResumeRefusal{Reason: appbatch.ResumeReasonUnavailable}
	}
	conn, release, err := app.BatchOwnerDB(ctx, owner, false)
	if err != nil {
		return none, &appbatch.ResumeRefusal{Reason: appbatch.ResumeReasonUnavailable, Cause: err}
	}
	owned, err := appbatch.OwnsBatchRoot(ctx, conn, owner, root)
	release()
	if err != nil {
		return none, &appbatch.ResumeRefusal{Reason: appbatch.ResumeReasonUnavailable, Cause: err}
	}
	if !owned {
		return none, &appbatch.ResumeRefusal{Reason: appbatch.ResumeReasonUnknownRoot}
	}
	return app.BatchResumeLocal(ctx, root, app.BatchDurableCapabilities(), nil)
}
