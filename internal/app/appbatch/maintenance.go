package appbatch

// H4 W2: the App-owned batch dead-host maintenance pass — the flag-ON
// equivalent of the OFF path's registration-time SweepDeadHosts and the
// 60s coordinator maintenance sweep. One bounded pass per invocation
// (one 1s context, at most the configured MaxRoots root attempts) over
// the W1 keyset-cursor primitive (session.BatchRecoverPass), with the
// cursor kept between passes so repeated passes rotate through the
// candidate set instead of rescanning. Covers every host kind served by
// this App (CLI, server, SDK): it runs at composition, not behind the
// web-only recheck ticker. Recovery semantics are the store's: only a
// (Dead, nil probe error) verdict writes, each root commits separately,
// and recovery never wakes a paid turn (wake=0). The same recovery then runs
// on the tree databases. The pass also closes
// questions left open on settled nodes, fails parked steps whose question
// passed its deadline, and expires handoffs nobody took
// (portable.ExpireHandoffs). Question upkeep and handoff expiry walk the tree
// databases too.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/batch/portable"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch/park"
	"github.com/PHPCraftdream/rush/internal/session/service/routed"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	sessionnotice "github.com/PHPCraftdream/rush/internal/session/state/sessionnotice"
	"github.com/PHPCraftdream/rush/internal/store/db"
)

// MaintenanceBounds is a value snapshot of the limits used by batch
// dead-host maintenance. Providers may return updated values between passes.
type MaintenanceBounds struct {
	Interval   time.Duration
	PassBudget time.Duration
	MaxRoots   int
	PageSize   int
}

const (
	defaultBatchMaintenanceInterval   = 60 * time.Second
	defaultBatchMaintenancePassBudget = 1 * time.Second
	defaultBatchMaintenanceMaxRoots   = 64
	defaultBatchMaintenancePageSize   = 64
)

func maintenanceBounds(p BatchCLIParams) MaintenanceBounds {
	bounds := MaintenanceBounds{}
	if p.MaintenanceBounds != nil {
		bounds = p.MaintenanceBounds()
	}
	if bounds.Interval == 0 {
		bounds.Interval = defaultBatchMaintenanceInterval
	}
	if bounds.PassBudget == 0 {
		bounds.PassBudget = defaultBatchMaintenancePassBudget
	}
	if bounds.MaxRoots == 0 {
		bounds.MaxRoots = defaultBatchMaintenanceMaxRoots
	}
	if bounds.PageSize == 0 {
		bounds.PageSize = defaultBatchMaintenancePageSize
	}
	return bounds
}

// batchMaintenanceLoop is one App's maintenance goroutine state: the stop
// signal, the cancelable base context (so a stop also abandons the
// in-flight pass at its next root boundary), the join channel, and the
// rotating keyset cursor kept between passes.
type batchMaintenanceLoop struct {
	mu      sync.Mutex
	baseCtx context.Context
	cancel  context.CancelFunc
	cursor  session.BatchRecoveryCursor
	expiry  string // portable.ExpireHandoffs cursor of the shared store
	// recoveryTree and expiryTree are the last trees visited by each walk.
	recoveryTree string
	expiryTree   string
	stop         chan struct{}
	done         chan struct{}
}

// batchMaintenanceLoops memoizes each App's maintenance loop (one
// goroutine per App, never per candidate), mirroring batchHostStores.
var batchMaintenanceLoops sync.Map // *Owner -> *batchMaintenanceLoop

// StartBatchMaintenance runs the startup maintenance pass synchronously
// (bounded by the provider's PassBudget) and arms the periodic pass at the
// provider's Interval. Without a data dir or DB writer,
// it is a no-op. First wins: a second call never starts a second loop.
func StartBatchMaintenance(p BatchCLIParams) {
	if p.DataDir == nil || p.DataDir() == "" || CutoverWriter(p) == nil {
		return
	}
	base, cancel := context.WithCancel(context.Background())
	loop := &batchMaintenanceLoop{baseCtx: base, cancel: cancel, stop: make(chan struct{}), done: make(chan struct{})}
	if _, loaded := batchMaintenanceLoops.LoadOrStore(p.Owner(), loop); loaded {
		cancel()
		return
	}
	// Startup pass: outside host-registration locks, before the App
	// advertises readiness, exactly one bounded pass.
	BatchMaintenancePass(p)
	go func() {
		defer close(loop.done)
		ticker := time.NewTicker(maintenanceBounds(p).Interval)
		defer ticker.Stop()
		for {
			select {
			case <-loop.stop:
				return
			case <-ticker.C:
				BatchMaintenancePass(p)
			}
		}
	}()
}

// BatchMaintenancePass is ONE bounded recovery pass of the shared store and of
// the trees, then question upkeep and handoff expiry.
// Recovery takes a fresh timeout on the loop's cancelable base context, at
// most the provider's MaxRoots root attempts, probing each distinct host at most once, with the keyset
// cursor carried across passes. A failed or expired pass leaves the
// cursor resumable — the next pass continues where this one stopped.
// Best-effort: the pass never fails its caller.
func BatchMaintenancePass(p BatchCLIParams) {
	v, ok := batchMaintenanceLoops.Load(p.Owner())
	if !ok {
		return
	}
	loop := v.(*batchMaintenanceLoop)
	loop.mu.Lock()
	defer loop.mu.Unlock()
	passBudget := maintenanceBounds(p).PassBudget
	ctx, cancel := context.WithTimeout(loop.baseCtx, passBudget)
	defer cancel()
	cursor := loop.cursor
	store := session.NewBatchStore(CutoverWriter(p))
	probe := probeOnce(session.BatchSharedHostProbe(p.DataDir()))
	limits := maintenanceBounds(p)
	out, cursor, done, err := store.BatchRecoverPass(ctx, probe,
		session.BatchRecoveryLimits{MaxRoots: limits.MaxRoots, PageSize: limits.PageSize},
		cursor)
	loop.cursor = cursor
	_ = out
	_ = done
	if err != nil {
		slog.Debug("app: batch maintenance pass finished with errors", "err", err)
	}
	// Each later step has its own budget so an earlier one cannot starve it.
	// Trees are recovered before question upkeep, which closes what that settled.
	recoveryCtx, cancelRecovery := context.WithTimeout(loop.baseCtx, passBudget)
	defer cancelRecovery()
	loop.recoveryTree, err = routed.EachTreeWriterAfter(recoveryCtx, cutoverSessions(p), loop.recoveryTree,
		func(conn *sql.DB) error {
			return recoverAllRoots(recoveryCtx, conn, probe,
				session.BatchRecoveryLimits{MaxRoots: limits.MaxRoots, PageSize: limits.PageSize})
		})
	if err != nil {
		slog.Debug("app: batch tree recovery finished with errors", "err", err)
	}
	questionCtx, cancelQuestions := context.WithTimeout(loop.baseCtx, passBudget)
	defer cancelQuestions()
	if err := maintainQuestions(questionCtx, p, time.Now().Unix(), limits.MaxRoots); err != nil {
		slog.Debug("app: batch question maintenance finished with errors", "err", err)
	}
	expiryCtx, cancelExpiry := context.WithTimeout(loop.baseCtx, passBudget)
	defer cancelExpiry()
	loop.expiry, err = portable.ExpireHandoffs(expiryCtx, CutoverWriter(p), time.Now().Unix(),
		session.AsyncDataRetentionAge, loop.expiry, limits.MaxRoots)
	if err != nil {
		slog.Debug("app: batch handoff expiry finished with errors", "err", err)
	}
	// The trees have their own budget: a slow shared store must not starve them.
	treeCtx, cancelTrees := context.WithTimeout(loop.baseCtx, passBudget)
	defer cancelTrees()
	loop.expiryTree, err = routed.EachTreeWriterAfter(treeCtx, cutoverSessions(p), loop.expiryTree,
		func(conn *sql.DB) error { return expireAllHandoffs(treeCtx, conn, time.Now().Unix(), limits.MaxRoots) })
	if err != nil {
		slog.Debug("app: batch tree handoff expiry finished with errors", "err", err)
	}
}

// probeOnce asks probe once per host, however many databases name that host.
// Only the store's (Dead, nil) verdict ever writes.
func probeOnce(probe session.BatchHostProbe) session.BatchHostProbe {
	type verdict struct {
		status sessionhosts.HostLockStatus
		err    error
	}
	seen := map[string]verdict{}
	return func(host string) (sessionhosts.HostLockStatus, error) {
		v, ok := seen[host]
		if !ok {
			v.status, v.err = probe(host)
			seen[host] = v
		}
		return v.status, v.err
	}
}

// recoverAllRoots recovers every dead-host root of one tree.
func recoverAllRoots(ctx context.Context, conn *sql.DB, probe session.BatchHostProbe, limits session.BatchRecoveryLimits) error {
	store := session.NewBatchStore(conn)
	var errs []error
	for cursor := session.BatchRecoveryCursorStart; ; {
		_, next, done, err := store.BatchRecoverPass(ctx, probe, limits, cursor)
		errs = append(errs, err)
		if done || ctx.Err() != nil || next == cursor {
			return errors.Join(errs...)
		}
		cursor = next
	}
}

// treeWalk walks the tree databases of sessions, a Service.
func treeWalk(sessions any) session.BatchTreeWalk {
	return func(ctx context.Context, after string, scan func(*sql.DB) error) (string, error) {
		return routed.EachTreeWriterAfter(ctx, sessions, after, scan)
	}
}

// expireAllHandoffs walks every page of one tree's handed-off roots.
func expireAllHandoffs(ctx context.Context, conn *sql.DB, now int64, limit int) error {
	var errs []error
	for after := ""; ; {
		next, err := portable.ExpireHandoffs(ctx, conn, now, session.AsyncDataRetentionAge, after, limit)
		errs = append(errs, err)
		if next == "" || next == after {
			return errors.Join(errs...)
		}
		after = next
	}
}

// maintainQuestions is maintainQuestionsOn for the shared store and every tree.
func maintainQuestions(ctx context.Context, p BatchCLIParams, now int64, limit int) error {
	one := func(conn *sql.DB) error { return maintainQuestionsOn(ctx, p, conn, now, limit) }
	return errors.Join(one(CutoverWriter(p)), routed.EachTreeWriter(ctx, cutoverSessions(p), one))
}

// maintainQuestionsOn closes questions left open on settled nodes and fails the
// parked steps of this Runner whose question passed its deadline. The row is
// decided first, so only one of answer and expiry wins; node, slot and park
// then settle through the engine, retried next pass if it refuses.
func maintainQuestionsOn(ctx context.Context, p BatchCLIParams, conn *sql.DB, now int64, limit int) error {
	_, closeErr := resume.CloseSettledQuestions(ctx, conn, now, limit)
	if p.BatchInstall == nil || p.BatchInstall() == nil || p.BatchInstall().Runner == nil {
		return closeErr
	}
	install := p.BatchInstall()
	host, runner := install.BatchIdentity()
	due, err := resume.ExpireDueQuestions(ctx, conn, host, runner, now, limit)
	errs := []error{closeErr, err}
	for _, d := range due {
		if err := deliverQuestionExpiry(ctx, install, d.Owner, d.Ref); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// deliverQuestionExpiry settles one parked step as timed out, through the engine.
func deliverQuestionExpiry(ctx context.Context, install *agent.BatchInstall, owner string, ref resume.QuestionRef) error {
	if err := install.Runner.DeliverParkEvent(ctx, jobbatch.Event{
		Type: jobbatch.EventQuestionExpired, Node: jobbatch.ID(ref.NodeID),
		Token: uint64(ref.Token), Seq: uint64(ref.Sequence),
	}); err != nil {
		return fmt.Errorf("expire question of %s: %w", ref.NodeID, err)
	}
	if registry := install.ParkResumeRegistry(); registry != nil {
		registry.Remove(childagent.ResumeRef{Owner: owner, Root: ref.RootID, Node: ref.NodeID})
	}
	return nil
}

// ownerDB is the database holding owner's batch rows: shared, or its tree's.
// Call release once done.
func ownerDB(ctx context.Context, p BatchCLIParams, owner string) (write, read *sql.DB, release func(), err error) {
	write = CutoverWriter(p)
	read = write
	if p.ReadDB != nil {
		read = CutoverReader(p, write)
	}
	return routed.SessionHandles(ctx, cutoverSessions(p), owner, write, read)
}

// releaseDrivenRoot forgets a handed-off root. The child drivers are released
// so the next host can claim them while this process is still alive.
func releaseDrivenRoot(ctx context.Context, hs *sessionhosts.HostStore, driver *localAttachHostDriver, root string, children []string) {
	driver.mu.Lock()
	delete(driver.attached, root)
	driver.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	for _, child := range children {
		_ = hs.ReleaseSessionDriver(ctx, child)
	}
}

// localDriveRootState reads the committed root state.
func localDriveRootState(ctx context.Context, writer *sql.DB, owner, root string) (jobbatch.State, error) {
	node, err := db.New(writer).GetBatchNode(ctx, db.GetBatchNodeParams{
		RootID: root, NodeID: root, OwnerSessionID: owner,
	})
	if err != nil {
		return "", fmt.Errorf("batch drive: root state: %w", err)
	}
	return jobbatch.State(node.State), nil
}

// endClosedQuestions ends every parked step of one claimed root whose question
// time has closed: unanswered past its deadline, or answered and past resume-by
// (the answer stays stored). Maintenance skips claimed roots, so the claimant
// does this itself. The row is decided first and only the engine settles the
// node, so a crash in between is repeated by the next resume. It returns the
// nodes it ended.
func endClosedQuestions(ctx context.Context, p BatchCLIParams, owner, root string, now int64) (map[string]bool, error) {
	conn, _, release, err := ownerDB(ctx, p, owner)
	if err != nil {
		return nil, fmt.Errorf("question expiry: %w", err)
	}
	defer release()
	images, err := db.New(conn).ReadBatchParkImages(ctx, owner, root)
	if err != nil {
		return nil, fmt.Errorf("question expiry: park images: %w", err)
	}
	latest := make(map[string]db.BatchParkImageRow, len(images))
	for _, image := range images {
		latest[image.NodeID] = image
	}
	ended := map[string]bool{}
	for _, node := range slices.Sorted(maps.Keys(latest)) {
		image := latest[node]
		if image.State.Phase != string(park.PhaseWaiting) {
			continue
		}
		ref := resume.QuestionRef{RootID: root, NodeID: node, Token: image.State.QuestionToken, Sequence: image.Seq}
		closed, err := closeDueQuestion(ctx, conn, ref, now)
		if err != nil {
			return ended, fmt.Errorf("question expiry of %s: %w", node, err)
		}
		if !closed {
			continue
		}
		err = deliverQuestionExpiry(ctx, p.BatchInstall(), owner, ref)
		if errors.Is(err, jobbatch.ErrTerminal) {
			continue
		}
		if err != nil {
			return ended, err
		}
		ended[node] = true
	}
	return ended, nil
}

// closeDueQuestion reports whether time has closed the question, writing the
// row first when its deadline has only now passed.
func closeDueQuestion(ctx context.Context, conn *sql.DB, ref resume.QuestionRef, now int64) (bool, error) {
	row, err := db.New(conn).GetBatchQuestion(ctx, db.GetBatchQuestionParams{
		RootID: ref.RootID, NodeID: ref.NodeID, LogicalToken: ref.Token, QuestionSeq: ref.Sequence,
	})
	if err != nil {
		return false, err
	}
	deadline := effectiveLocalDeadline(row.ExpiresAt.Int64, row.HardDeadline.Int64, row.HardDeadline.Valid)
	switch {
	case row.Phase == resume.PhaseExpired,
		row.Phase == resume.PhaseAnswered && row.DispositionReason == "resume_unavailable":
		return true, nil
	case row.Phase == resume.PhaseWaiting && deadline > 0 && now >= deadline:
	case row.Phase == resume.PhaseAnswered && row.ResumeBy.Valid && now >= row.ResumeBy.Int64:
	default:
		return false, nil
	}
	_, err = resume.ExpireQuestion(ctx, conn, ref, now)
	// An answer or another writer got there first: the next pass rereads.
	if errors.Is(err, resume.ErrNotWaiting) || errors.Is(err, resume.ErrRouteStale) {
		return false, nil
	}
	return err == nil, err
}

// unusedAnswers lists, best effort, the steps of root whose accepted answer
// can no longer be delivered. The answer row is kept.
func unusedAnswers(ctx context.Context, conn *sql.DB, root string) []string {
	rows, err := conn.QueryContext(ctx, `SELECT DISTINCT q.node_id FROM batch_questions q
		JOIN batch_answers a ON a.root_id = q.root_id AND a.node_id = q.node_id
			AND a.logical_token = q.logical_token AND a.question_seq = q.question_seq
		WHERE q.root_id = ? AND q.disposition_reason = 'resume_unavailable' AND a.consumed_message_id IS NULL
		ORDER BY q.node_id`, root)
	if err != nil {
		slog.Warn("app: batch unused answers unreadable", "root", root, "err", err)
		return nil
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var node string
		if err := rows.Scan(&node); err != nil {
			slog.Warn("app: batch unused answers unreadable", "root", root, "err", err)
			return nil
		}
		out = append(out, node)
	}
	if err := rows.Err(); err != nil {
		slog.Warn("app: batch unused answers unreadable", "root", root, "err", err)
		return nil
	}
	return out
}

// StopBatchMaintenance signals the periodic pass goroutine, cancels any
// in-flight pass, and joins the goroutine — the same synchronous
// before-DB-close ordering as the other App pollers. Idempotent and
// nil-safe for bare App literals.
// MaintenanceLoopRegistered reports whether a periodic maintenance loop is
// armed for this owner (registry observability; a nil owner answers false).
func (o *Owner) MaintenanceLoopRegistered() bool {
	if o == nil {
		return false
	}
	_, ok := batchMaintenanceLoops.Load(o)
	return ok
}

// MaintenanceLoopCursor snapshots the rotating keyset cursor under the loop
// lock (cursor observability; BatchRecoveryCursorStart when no loop is armed).
func (o *Owner) MaintenanceLoopCursor() session.BatchRecoveryCursor {
	v, ok := batchMaintenanceLoops.Load(o)
	if !ok {
		return session.BatchRecoveryCursorStart
	}
	loop := v.(*batchMaintenanceLoop)
	loop.mu.Lock()
	defer loop.mu.Unlock()
	return loop.cursor
}

func StopBatchMaintenance(p BatchCLIParams) {
	v, ok := batchMaintenanceLoops.LoadAndDelete(p.Owner())
	if !ok {
		return
	}
	loop := v.(*batchMaintenanceLoop)
	close(loop.stop)
	if loop.cancel != nil {
		loop.cancel()
	}
	// Each pass is bounded by the provider's PassBudget and the goroutine
	// selects on stop between passes, so the join is bounded in practice;
	// the select has no timeout on purpose, matching the other pollers'
	// synchronous joins.
	<-loop.done
}

// The drain gate: in ordinary shutdown the Runner drain precedes
// projection/DB/host-identity release; a Close timeout RETAINS the
// still-draining writer and host identity and reports Forced, like the
// existing CancelAll convention (coordinator_interrupt.go:119). This is the
// single place R11F will call from app_lifecycle.go instead of "release on
// agent-idle".

// BatchDrainResult reports how the drain gate completed.
type BatchDrainResult struct {
	// Forced is true when the Runner was still draining after the drain
	// bound (Close timeout) or when a fault fence is active. On Forced the
	// host identity and the writer are deliberately NOT released — the same
	// policy as app_lifecycle.go's forced shutdown path: never release
	// resources beneath a draining Runner. A caller that sees Forced must
	// exit its process, as the CLI does and as ShutdownResult documents.
	Forced bool
	// Err is the Runner.Close error (CloseTimeoutError, DisposeError, fault
	// error) or the host-identity release error on the graceful path.
	Err error
}

// DrainAndRelease is the shutdown gate. Order, in ordinary shutdown:
//
//  1. Runner.Close (drain to Final) bounded by drainTimeout.
//  2. Host identity release.
//  3. Writer release.
//
// The gate never releases anything beneath a draining Runner: a Close
// timeout returns Forced with both the writer and the host identity
// retained. If the fault fence is active (fault observed before or during
// the drain) nothing is released at all and Forced is reported; the fault
// handler owns the process from that point and exits 70.
func (rt *BatchRuntime) DrainAndRelease(ctx context.Context, drainTimeout time.Duration) BatchDrainResult {
	// Fault already observed: the fault path retains everything until exit.
	if rt.Fenced() {
		slog.Warn("Batch drain: fault fence active - retaining host identity and writer until exit")
		return BatchDrainResult{Forced: true, Err: rt.faultErrLocked()}
	}

	runner := rt.Runner()
	if runner == nil {
		// Dormant runtime (no Runner ever attached): nothing to drain; keep
		// the existing release order so flag-off behavior is unchanged.
		return rt.releaseAll(ctx, BatchDrainResult{})
	}

	closeCtx, cancel := context.WithTimeout(ctx, drainTimeout)
	defer cancel()
	closeErr := runner.Close(closeCtx)

	// Fault fired while (or before) draining: the fence wins over any
	// release the drain was about to perform.
	if rt.Fenced() {
		slog.Warn("Batch drain: fault observed during drain - retaining host identity and writer until exit")
		return BatchDrainResult{Forced: true, Err: closeErr}
	}

	if closeErr != nil {
		// Close timeout (ErrCloseTimeout) or dispose failures: retain the
		// still-draining resources. Forced, like CancelAll's still-busy
		// verdict; the caller exits the process.
		slog.Warn("Batch drain: runner did not drain within bound - retaining host identity and writer (forced)",
			"error", closeErr)
		rt.retainHostIdentity()
		return BatchDrainResult{Forced: true, Err: closeErr}
	}

	// Ordinary shutdown: the Runner reached Final. Only now may projection
	// support (host identity) and the DB writer be released.
	return rt.releaseAll(ctx, BatchDrainResult{})
}

// releaseAll performs the ordinary-shutdown releases in order: host identity
// first (it may write cleanup rows through the writer), then the writer.
// Each step re-checks the fence: a fault racing a graceful shutdown resolves
// in favour of the fault — the step after the fence observes it and retains.
func (rt *BatchRuntime) releaseAll(ctx context.Context, res BatchDrainResult) BatchDrainResult {
	if rt.Fenced() {
		return BatchDrainResult{Forced: true, Err: rt.faultErrLocked()}
	}
	if rt.Config.ReleaseHostIdentity != nil {
		if err := rt.Config.ReleaseHostIdentity(ctx); err != nil {
			slog.Warn("Batch drain: failed to release host identity", "error", err)
			res.Err = errors.Join(res.Err, err)
		}
	}
	if rt.Fenced() {
		return BatchDrainResult{Forced: true, Err: rt.faultErrLocked()}
	}
	if rt.Config.ReleaseWriter != nil {
		if err := rt.Config.ReleaseWriter(ctx); err != nil {
			slog.Warn("Batch drain: failed to release writer", "error", err)
			res.Err = errors.Join(res.Err, err)
		}
	}
	return res
}

// faultErrLocked snapshots the attached Runner's fault error, if any.
func (rt *BatchRuntime) faultErrLocked() error {
	if r := rt.Runner(); r != nil {
		return r.FaultErr()
	}
	return nil
}

// HeldQuestionNotice reads the text of owner's held child question in the
// database holding owner; sql.ErrNoRows once it no longer holds.
func HeldQuestionNotice(ctx context.Context, store *session.BatchStore, shared *sql.DB, owner string, id int64) (string, error) {
	writer, release, err := store.TreeWriter(ctx, owner)
	if err != nil {
		return "", err
	}
	defer release()
	if writer == nil {
		writer = shared
	}
	var text string
	err = writer.QueryRowContext(ctx, `SELECT text FROM session_notices WHERE id = ?1 AND owner = ?2 AND kind = ?3 AND delivery IN ('pending','done') AND wake = 1 AND reacted = 0`,
		id, owner, sessionnotice.NoticeKindChildQuestion).Scan(&text)
	return text, err
}
