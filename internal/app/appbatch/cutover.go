package appbatch

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/batch/portable"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	"github.com/PHPCraftdream/rush/internal/store/db"
)

// Batch fact readers for the app layer's activity
// and quota surfaces: reaction debt, live work, host
// liveness and finished-work export read ONLY batch node state
// (batch_nodes and its debt predicates). Nothing here reads async_jobs.
// The readers build their own handles from the App's pools, so they work
// on an App with no batch runtime installed (no provider configured).

// BatchWorkFacts is the live-work shape the classifier consumes:
// the counts and the unreadable flags.
type BatchWorkFacts struct {
	Own, Descendants      int
	DescendantSessionIDs  []string
	OwnIncomplete         bool
	DescendantsIncomplete bool
}

// CutoverWriter is the pool the batch debt store opens its read-only
// transactions on (same pool choice as BatchCLIStore). Nil without a DB.
func CutoverWriter(p BatchCLIParams) *sql.DB {
	if p.DB == nil {
		return nil
	}
	writer := p.DB()
	if writer == nil {
		return nil
	}
	if conns := p.DBConns(); len(conns) > 0 && conns[0] != nil {
		writer = conns[0]
	}
	return writer
}

// CutoverReader returns the read pool the batch live reader runs on
// (nil falls back to the writer, like BatchCLIStore).
func CutoverReader(p BatchCLIParams, writer *sql.DB) *sql.DB {
	if read := p.ReadDB(); read != nil {
		return read
	}
	return writer
}

// BatchCutoverDebtOwners answers the pending-inclusive reaction-debt fact
// from batch node/outbox predicates only. A nil pool answers "no debt"
// (the configless-App rule), never an error.
func BatchCutoverDebtOwners(p BatchCLIParams, ctx context.Context, ids []string) (map[string]bool, error) {
	writer := CutoverWriter(p)
	if writer == nil {
		return map[string]bool{}, nil
	}
	return session.NewBatchStore(writer).Routed(cutoverSessions(p)).BatchReactionDebtOwners(ctx, ids)
}

// BatchCutoverLiveWork derives the live own-work and live-delegation facts
// from batch nodes: BatchLiveForSessions walks the owner's live roots and,
// delegation links included, the child-session forest in one shared BFS.
// Host death never settles nodes (dead hosts stay live until recovery
// commits), so there is no dead-host-running-rows fact under the batch
// authority; a failed or Unknown-host read stays incomplete and surfaces
// as an Unreadable entry, never as "nothing running".
func BatchCutoverLiveWork(p BatchCLIParams, ctx context.Context, ids []string) map[string]BatchWorkFacts {
	out := make(map[string]BatchWorkFacts, len(ids))
	writer := CutoverWriter(p)
	if writer == nil {
		return out
	}
	reader := session.RouteBatchLiveReader(session.NewBatchLiveReader(db.New(CutoverReader(p, writer)), p.DataDir()), cutoverSessions(p))
	// TxStarter: every live read runs in ONE read-only tx on the writer.
	reader.TxStarter = writer
	for id, r := range reader.BatchLiveForSessions(ctx, ids) {
		f := BatchWorkFacts{
			Own:                   len(r.Own),
			Descendants:           len(r.Descendants),
			OwnIncomplete:         !r.OwnComplete,
			DescendantsIncomplete: !r.Complete,
		}
		seen := make(map[string]struct{}, len(r.Descendants))
		for _, n := range r.Descendants {
			child := n.ChildSessionID
			if child == "" {
				continue
			}
			if _, dup := seen[child]; dup {
				continue
			}
			seen[child] = struct{}{}
			f.DescendantSessionIDs = append(f.DescendantSessionIDs, child)
		}
		out[id] = f
	}
	return out
}

// BatchCutoverHostLiveness decides host liveness for the driver
// facts with the shared, non-acquiring probe (the same predicate
// BatchLiveReader uses). A host id
// registered as this process's own is Alive by definition (the shared
// probe refuses to answer it with ErrProbeOwnHost); foreign hosts keep
// the conservative probe verdict.
func BatchCutoverHostLiveness(p BatchCLIParams) func(string) sessionhosts.HostLockStatus {
	return func(hostID string) sessionhosts.HostLockStatus {
		if hostID == "" || p.DataDir() == "" {
			return session.HostStatusUnknown
		}
		if sessionhosts.IsOwnHostID(hostID) {
			return session.HostStatusAlive
		}
		st, err := sessionhosts.ProbeHostShared(p.DataDir(), hostID)
		if err != nil {
			return session.HostStatusUnknown
		}
		if st != session.HostStatusAlive && st != session.HostStatusDead {
			return session.HostStatusUnknown
		}
		return st
	}
}

// QuotaWorkRow is the finished-work row the quota terminal snapshot
// consumes. Key is the per-node identity the quota terminal snapshot dedupes
// on (the root/node incarnation); Announced mirrors the root row's
// announcement (the tree's delivery is announced by the root).
type QuotaWorkRow struct {
	OwnerSessionID string
	Key            string
	ToolCallID     string
	State          string
	Announced      bool
	Result         string
	ChildSessionID string
}

// BatchFinishedWork exports every task node of the session's batch tree
// (owner roots and, via child_session_id, the descendants' roots --
// terminal roots INCLUDED, which is why the enumeration reads
// BatchHistoryRootsForOwner, not the live-roots query). Roots and nested
// structural batch nodes are structure, never work, so they are not
// exported. A one-task root keeps the original tool-call id as the
// exported identity; a multi-task root exports each task by its node id.
// The root/node Key keeps incarnations distinct for the quota terminal
// latch. Errors report incomplete, never a partial silent answer.
func BatchFinishedWork(p BatchCLIParams, ctx context.Context, sessionID string) ([]QuotaWorkRow, bool, error) {
	conn := p.ActivityConn()
	if conn == nil {
		return nil, false, nil
	}
	// Delegated sessions share their parent's tree.
	conn, release, err := session.BatchSessionQueries(ctx, cutoverSessions(p), sessionID, conn)
	if err != nil {
		return nil, true, fmt.Errorf("quota exit: batch finished work: %w", err)
	}
	defer release()
	visited := map[string]bool{sessionID: true}
	frontier := []string{sessionID}
	var out []QuotaWorkRow
	for depth := 0; depth <= batchReadMaxDepth && len(frontier) > 0; depth++ {
		var next []string
		for _, owner := range frontier {
			roots, err := conn.BatchHistoryRootsForOwner(ctx, owner)
			if err != nil {
				return nil, true, fmt.Errorf("quota exit: batch finished work: roots: %w", err)
			}
			for _, root := range roots {
				nodes, err := conn.BatchLevelNodes(ctx, db.BatchLevelNodesParams{Owner: root.OwnerSessionID, RootID: root.RootID})
				if err != nil {
					return nil, true, fmt.Errorf("quota exit: batch finished work: nodes: %w", err)
				}
				announced := root.Announced != 0
				// Export only task nodes; the root and nested batch nodes
				// are structure. The child-link visiting must still run for
				// every node so terminal descendant sessions stay reachable.
				var tasks []db.BatchNode
				for _, n := range nodes {
					child := n.ChildSessionID.String
					if n.ChildSessionID.Valid && child != "" && !visited[child] {
						visited[child] = true
						next = append(next, child)
					}
					if n.Kind == "task" {
						tasks = append(tasks, n)
					}
				}
				// An ordinary one-task root (the OneItem wrapper of a direct
				// tool call) keeps the original tool-call id as its exported
				// identity; a multi-task root exports each task by its node
				// id. The Key stays root/node, so a reused id in a new root
				// incarnation still yields a distinct row.
				oneTask := len(tasks) == 1 && root.ToolCallID.Valid && root.ToolCallID.String != ""
				for _, n := range tasks {
					jobID := n.NodeID
					if oneTask {
						jobID = root.ToolCallID.String
					}
					out = append(out, QuotaWorkRow{
						OwnerSessionID: n.OwnerSessionID,
						Key:            n.RootID + "/" + n.NodeID,
						ToolCallID:     jobID,
						State:          n.State,
						Announced:      announced,
						Result:         n.OutcomeSummary,
						ChildSessionID: n.ChildSessionID.String,
					})
				}
			}
		}
		frontier = next
	}
	// A depth-bounded walk must never read as complete (same rule as the
	// session live-work walk).
	if len(frontier) > 0 {
		return out, true, nil
	}
	return out, false, nil
}

// batchReadMaxDepth matches the session-side batch walk depth bound.
const batchReadMaxDepth = 16

// Owner is the identity key of the package-level batch registries
// (batchHostStores, batchNoticeStores, batchMaintenanceLoops). Its pointer
// identity replaces the old *App key; it carries no state because the
// registry code reads dataDir and the DB pools from the composition root
// at the same lazy moments as before. The blank byte is load-bearing: a
// zero-size struct makes every &Owner{} the same address
// (runtime.zerobase), so all roots would share one registry key and a
// later root would adopt an earlier root's HostStore.
type Owner struct{ _ byte }

// Host-identity and session-notice plumbing
// (package R12-F chunk C): the App's host lifecycle lives in
// sessionhosts.HostStore, and the job-independent session-notice machinery in
// session.SessionNoticeStore, so registration, teardown and the notice
// surfaces never query the async_jobs table.

// batchHostStores memoizes each App's HostStore. The App struct
// (app.go) does not hold the field, so the store lives in this
// package-level map keyed by the App pointer; the entry is created once at
// the install and lives as long as the App.
var batchHostStores sync.Map // *Owner -> *sessionhosts.HostStore

// batchNoticeStores memoizes each App's SessionNoticeStore.
var batchNoticeStores sync.Map // *Owner -> *session.SessionNoticeStore

// BatchHostStore returns this App's HostStore, building it on first
// use over the writer pool (same pool choice as BatchCLIStore). Nil without
// a database or data dir (the configless-App rule): callers treat nil as
// "no host identity", never panic.
func BatchHostStore(p BatchCLIParams) *sessionhosts.HostStore {
	if p.DataDir == nil || p.DataDir() == "" {
		return nil
	}
	if s, ok := batchHostStores.Load(p.Owner()); ok {
		return s.(*sessionhosts.HostStore)
	}
	writer := CutoverWriter(p)
	if writer == nil {
		return nil
	}
	s := sessionhosts.NewHostStore(writer, p.DataDir(), os.Getpid(), appHostLabel)
	actual, loaded := batchHostStores.LoadOrStore(p.Owner(), s)
	if loaded {
		// A concurrent caller won: one store per App.
		return actual.(*sessionhosts.HostStore)
	}
	return s
}

// BatchHostEnsure registers this App's host identity exactly once
// (lazy, memoized inside the HostStore). Fail closed: the caller aborts the
// install on error.
func BatchHostEnsure(p BatchCLIParams, ctx context.Context) (string, error) {
	s := BatchHostStore(p)
	if s == nil {
		return "", errors.New("batch host store unavailable: no db writer or data dir")
	}
	return s.EnsureHost(ctx)
}

// BatchHostRelease is the graceful host release (HostStore.Close:
// OS lock release plus row cleanup via DeleteAsyncHostIfNoNodes).
func BatchHostRelease(p BatchCLIParams, ctx context.Context) error {
	s := BatchHostStore(p)
	if s == nil {
		return nil
	}
	if err := s.Close(ctx); err != nil {
		return err
	}
	// The graceful release is the last legitimate consumer moment: forget the
	// memoized stores so the package maps never retain a closed App (P2-6).
	BatchCutoverStoresForget(p)
	return nil
}

// BatchCutoverStoresForget drops this App's memoized stores from the
// package-level maps (batchHostStores, batchNoticeStores), which are keyed by
// *App with no other deletion: without this, closed Apps and their
// coordinators leak for the life of the process. Nil-safe.
func BatchCutoverStoresForget(p BatchCLIParams) {
	if p.Owner == nil {
		return
	}
	batchHostStores.Delete(p.Owner())
	batchNoticeStores.Delete(p.Owner())
}

// BatchHostReleaseKeepLock is the forced counterpart
// (HostStore.CloseKeepLock: forget the handle, pin the OS lock).
func BatchHostReleaseKeepLock(p BatchCLIParams) {
	if s := BatchHostStore(p); s != nil {
		s.CloseKeepLock()
	}
}

// BatchNoticeStore returns this App's SessionNoticeStore, built
// with the batch implementations and wired to the HostStore-backed
// host identity and liveness. Nil without a database (configless App).
func BatchNoticeStore(p BatchCLIParams) *session.SessionNoticeStore {
	if p.Owner == nil {
		return nil
	}
	if s, ok := batchNoticeStores.Load(p.Owner()); ok {
		return s.(*session.SessionNoticeStore)
	}
	writer := CutoverWriter(p)
	if writer == nil {
		return nil
	}
	s := session.NewSessionNoticeStore(writer)
	s.SetReadConn(db.New(CutoverReader(p, writer)))
	if hs := BatchHostStore(p); hs != nil {
		s.SetHostIDFunc(hs.HostID)
		s.SetHostNotDeadFunc(func(own, host string) bool {
			if host == "" {
				return false
			}
			if host == own {
				return true
			}
			// Fail-open on an unreadable probe (alive-or-unknown keeps the
			// notice), exactly like the legacy store's HostNotDead.
			st, err := sessionhosts.ProbeHostShared(p.DataDir(), host)
			return err != nil || st != session.HostStatusDead
		})
	}
	actual, loaded := batchNoticeStores.LoadOrStore(p.Owner(), s)
	if loaded {
		return actual.(*session.SessionNoticeStore)
	}
	return s
}

// Owner is the identity key of the package-level batch registries
// (batchHostStores, batchNoticeStores, batchMaintenanceLoops). Its pointer
// identity replaces the *App key; it carries no state because the registry
// code reads dataDir and the DB pools from the App at the same lazy moments
// as before. The blank byte is load-bearing: a zero-size struct makes every
// &Owner{} the same address (runtime.zerobase), so all Apps would share

// ---- LOCAL-Q-D: dormant local resume of a handed-off durable root --------

// Stable typed refusal reasons of the local resume operation. The capability
// reasons reuse the durable-submit vocabulary; the denial reasons reuse the
// add-route profile vocabulary.
const (
	ResumeReasonUnavailable        = "unavailable"
	ResumeReasonParkUnavailable    = CapsReasonParkUnavailable
	ResumeReasonRestoreUnavailable = CapsReasonRestoreUnavailable
	ResumeReasonUnknownRoot        = "unknown_root"
	ResumeReasonInvalidTarget      = "invalid_target"
	ResumeReasonNotRoot            = "not_root"
	ResumeReasonFinished           = "finished"
	ResumeReasonNotResumable       = "not_resumable"
	ResumeReasonProfileUnsupported = resume.AddRouteProfileUnsupported
	ResumeReasonPrincipalMismatch  = resume.AddRoutePrincipalMismatch
	ResumeReasonScopeMismatch      = resume.AddRouteScopeMismatch
	ResumeReasonNotHandedOff       = "not_handed_off"
	ResumeReasonAlreadyDriven      = "already_driven"
	ResumeReasonHostSelf           = "host_self"
	ResumeReasonHostUnknown        = "host_unknown"
	ResumeReasonStaleQuestion      = "stale_question"
	ResumeReasonClockRollback      = "clock_rollback"
	ResumeReasonRunnerBusy         = "runner_busy"
	ResumeReasonDriverBusy         = "driver_busy"
	ResumeReasonClaimLost          = "claim_lost"
	ResumeReasonForeignWorkspace   = "foreign_workspace"
)

// ResumeRefusal is the typed refusal of one local resume: a stable reason
// plus the underlying cause. It never carries a silent success.
type ResumeRefusal struct {
	Reason string
	Cause  error
}

func (r *ResumeRefusal) Error() string {
	if r == nil {
		return ""
	}
	if r.Cause != nil {
		return "batch resume: " + r.Reason + ": " + r.Cause.Error()
	}
	return "batch resume: " + r.Reason
}

func (r *ResumeRefusal) Unwrap() error {
	if r == nil {
		return nil
	}
	return r.Cause
}

func resumeRefuse(reason string, cause error) error {
	return &ResumeRefusal{Reason: reason, Cause: cause}
}

// LocalResumeOutcome is the typed outcome of one resume operation.
type LocalResumeOutcome uint8

const (
	LocalResumeFinished LocalResumeOutcome = iota
	LocalResumePaused
)

// LocalResumeResult is the typed observation of one ResumeLocalRoot call:
// finished (nodes/output/status like the batch run result) or paused again
// (the operator's questions).
type LocalResumeResult struct {
	Owner     string
	Root      string
	Outcome   LocalResumeOutcome
	State     jobbatch.State
	Nodes     []db.BatchNode
	Outputs   map[string]string
	Statuses  map[string]string
	Questions []LocalQuestion
	Verdict   portable.GateVerdict
	Returns   int
	// Answered: paused, but no question waits any more; only a resume is left.
	Answered bool
	// UnusedAnswers: steps whose accepted answer can no longer be delivered.
	UnusedAnswers []string
}

// ResumeLocalRoot drives one handed-off durable local root from THIS host:
// exact root resolution, owner-principal check, capability gate, old-host
// probe, claim/attach (AttachLocalRoot) and drive (DriveLocalRoot). Every
// refusal precedes any attach write; caps and clock are caller parameters
// (the production default caps refuse with park_unavailable).
func ResumeLocalRoot(ctx context.Context, p BatchCLIParams, target string, caps DurableBatchCapabilities, clock func() int64) (LocalResumeResult, error) {
	var res LocalResumeResult
	install := p.BatchInstall()
	writer := CutoverWriter(p)
	switch {
	case !BatchOwnerRuntime(p):
		return res, resumeRefuse(ResumeReasonUnavailable, errors.New("batch owner runtime not installed"))
	case install == nil || install.Runner == nil:
		return res, resumeRefuse(ResumeReasonUnavailable, errors.New("installed runner unavailable"))
	case writer == nil:
		return res, resumeRefuse(ResumeReasonUnavailable, errors.New("database writer unavailable"))
	case DataDirectory(p) == "":
		return res, resumeRefuse(ResumeReasonUnavailable, errors.New("data directory unavailable"))
	}
	principal, err := LocalOperatorPrincipalChecked()
	if err != nil {
		return res, resumeRefuse(CapsReasonIdentityUnavailable, err)
	}
	scopeKey, err := durableScopeKey(DataDirectory(p))
	if err != nil {
		return res, resumeRefuse(CapsReasonScopeUnavailable, err)
	}
	if err := resumeCapabilityGate(ctx, caps); err != nil {
		return res, err
	}
	fac, err := NewBatchCLIStore(p)
	if err != nil {
		return res, resumeRefuse(ResumeReasonUnavailable, err)
	}
	identity, nodeID, err := fac.Store.BatchCLIFind(ctx, target)
	if errors.Is(err, sql.ErrNoRows) {
		return res, resumeRefuse(ResumeReasonUnknownRoot, err)
	}
	if err != nil {
		return res, resumeRefuse(ResumeReasonInvalidTarget, err)
	}
	if nodeID != identity.Root {
		return res, resumeRefuse(ResumeReasonNotRoot, nil)
	}
	root := identity.Root
	mode, err := resume.ReadRootMode(ctx, writer, root)
	if err != nil {
		return res, resumeRefuse(ResumeReasonUnavailable, err)
	}
	if mode != resume.ModeResumable {
		return res, resumeRefuse(ResumeReasonNotResumable, nil)
	}
	prof, found, err := resume.ReadRootProfileTx(ctx, db.New(writer), root)
	if err != nil {
		return res, resumeRefuse(ResumeReasonUnavailable, err)
	}
	if !found {
		return res, resumeRefuse(ResumeReasonNotResumable, nil)
	}
	if resume.ValidateRootProfile(prof) != nil ||
		prof.ProfileVersion != resume.ProfileVersionV1 ||
		prof.EndpointKind != resume.ProfileEndpointInvokingProcess {
		return res, resumeRefuse(ResumeReasonProfileUnsupported, nil)
	}
	if prof.PrincipalKind != resume.ProfilePrincipalHuman || prof.PrincipalID != principal.ID {
		return res, resumeRefuse(ResumeReasonPrincipalMismatch, nil)
	}
	if prof.ScopeKey != scopeKey {
		return res, resumeRefuse(ResumeReasonScopeMismatch, nil)
	}
	if jobbatch.State(identity.State).Terminal() {
		return res, resumeRefuse(ResumeReasonFinished, nil)
	}
	if err := resumeWorkspaceGate(ctx, p, identity.Owner); err != nil {
		return res, err
	}
	if err := resumeAdoptionGate(ctx, p, root, identity.Host); err != nil {
		return res, err
	}
	// As `batch run` does: an unattended leaf has nobody to approve its tools.
	BatchAutoApproveOwner(p, identity.Owner)
	if _, err := AttachLocalRoot(ctx, p, identity.Owner, root); err != nil {
		return res, resumeAttachRefusal(ctx, writer, root, err)
	}
	if clock == nil {
		clock = func() int64 { return time.Now().Unix() }
	}
	drive, derr := driveLocalRoot(ctx, p, identity.Owner, root, clock, true)
	if derr != nil {
		return res, resumeDriveRefusal(derr)
	}
	if drive.Paused != nil {
		res = *drive.Paused
		res.Verdict, res.Returns = drive.Verdict, drive.Returns
		res.UnusedAnswers = unusedAnswers(ctx, writer, root)
		return res, nil
	}
	nodes, outputs, statuses, rerr := resumeBatchResult(p, ctx, identity.Owner, root)
	if rerr != nil {
		return res, resumeRefuse(ResumeReasonUnavailable, rerr)
	}
	res = LocalResumeResult{
		Owner: identity.Owner, Root: root, State: drive.RootState,
		Nodes: nodes, Outputs: outputs, Statuses: statuses,
		Verdict: drive.Verdict, Returns: drive.Returns, UnusedAnswers: unusedAnswers(ctx, writer, root),
	}
	if drive.Completed {
		res.Outcome = LocalResumeFinished
		if relErr := BatchRelease(p, ctx, identity.Owner, root); relErr != nil {
			return res, resumeRefuse(ResumeReasonUnavailable, relErr)
		}
		// A finished root needs no claim, whoever holds it: retention waits for this.
		if _, err := writer.ExecContext(ctx, `UPDATE batch_adoptions SET state = 'released', updated_at = ?2
			WHERE root_id = ?1 AND state IN ('claimed', 'imported')`, root, time.Now().Unix()); err != nil {
			slog.Warn("batch resume: the adoption claim was not released", "root", root, "error", err)
		}
	} else {
		res.Outcome = LocalResumePaused
	}
	return res, nil
}

// ---- durable pause: hand off a root whose started leaves all await a human ----

// batchPausePollInterval paces the pause check: parking notifies no waiter.
const batchPausePollInterval = 200 * time.Millisecond

// waitRootOrPause waits until the root settles (nil result) or every started
// unfinished leaf waits for a human answer and no other can start without one.
// A paused root is handed off and its stored result returned. Queued controls
// are pumped meanwhile. A resuming process passes its time in now and ends the
// steps whose question time closes while it waits; nil leaves that to maintenance.
func waitRootOrPause(ctx context.Context, p BatchCLIParams, owner, root string, now func() int64) (*LocalResumeResult, error) {
	install := p.BatchInstall()
	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := install.WaitCLI(waitCtx, jobbatch.ID(root)); done <- err }()
	controls := time.NewTicker(20 * time.Millisecond)
	defer controls.Stop()
	pause := time.NewTicker(batchPausePollInterval)
	defer pause.Stop()
	for {
		select {
		case err := <-done:
			return nil, err
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-controls.C:
			if err := install.PumpCLIControls(ctx, owner, jobbatch.ID(root)); err != nil {
				return nil, err
			}
		case <-pause.C:
			if now != nil {
				if _, err := endClosedQuestions(ctx, p, owner, root, now()); err != nil {
					slog.Debug("app: batch question expiry will be retried", "err", err)
				}
			}
			paused, err := handoffPausedRoot(ctx, p, owner, root)
			if err != nil || paused != nil {
				return paused, err
			}
		}
	}
}

// handoffPausedRoot hands a paused root to the handoff owner. A nil result
// with a nil error means the root is not quiescent yet.
func handoffPausedRoot(ctx context.Context, p BatchCLIParams, owner, root string) (*LocalResumeResult, error) {
	writer := CutoverWriter(p)
	paused, err := resume.RootPaused(ctx, CutoverReader(p, writer), root, owner)
	if err != nil || !paused {
		return nil, err
	}
	if err := localAttachStage(DataDirectory(p), root, "pause_before_handoff"); err != nil {
		return nil, err
	}
	// Outputs live only in the Runner: read them before it drops the root.
	nodes, outputs, statuses, err := resumeBatchResult(p, ctx, owner, root)
	if err != nil {
		return nil, err
	}
	install := p.BatchInstall()
	host, runner := install.BatchIdentity()
	err = install.Runner.Handoff(ctx, jobbatch.ID(root), func(revision uint64) error {
		return resume.CommitPauseHandoff(ctx, writer, resume.Handoff{
			RootID: root, Owner: owner, Host: host, Runner: runner,
			ObservedRevision: int64(revision), Now: nowUnix(),
		})
	})
	if errors.Is(err, jobbatch.ErrHandoffBusy) || errors.Is(err, resume.ErrHandoffStale) ||
		errors.Is(err, resume.ErrHandoffNotPortable) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("batch pause: hand off %s: %w", root, err)
	}
	res := &LocalResumeResult{
		Owner: owner, Root: root, Outcome: LocalResumePaused,
		Nodes: nodes, Outputs: outputs, Statuses: statuses,
	}
	for _, node := range nodes {
		if node.NodeID == root {
			res.State = jobbatch.State(node.State)
		}
	}
	res.Questions, res.Answered = pausedQuestions(ctx, writer, root)
	return res, nil
}

// pausedQuestions lists the operator's still unanswered questions (best
// effort); answered reports that no question of the root waits any more.
func pausedQuestions(ctx context.Context, writer *sql.DB, root string) (out []LocalQuestion, answered bool) {
	var waiting int
	err := writer.QueryRowContext(ctx,
		`SELECT count(*) FROM batch_questions WHERE root_id = ? AND phase = ?`,
		root, resume.PhaseWaiting).Scan(&waiting)
	answered = err == nil && waiting == 0
	principal, err := LocalOperatorPrincipalChecked()
	if err != nil {
		return nil, answered
	}
	scope, err := LocalQuestionScopeFromOperator(principal.ID)
	if err != nil {
		return nil, answered
	}
	qs, _, err := ReadLocalRootQuestions(ctx, writer, scope, root, resume.LocalInboxMax)
	if err != nil {
		return nil, answered
	}
	for _, q := range qs {
		if q.Phase == resume.PhaseWaiting {
			out = append(out, q)
		}
	}
	return out, answered
}

// resumeBatchResult reads the stored result of a resumed root: the nodes come
// from the store snapshot and every task node's output is read best-effort
// (an adopted root has no retained Runner output history, reported expired).
func resumeBatchResult(p BatchCLIParams, ctx context.Context, owner, root string) ([]db.BatchNode, map[string]string, map[string]string, error) {
	fac, err := NewBatchCLIStore(p)
	if err != nil {
		return nil, nil, nil, err
	}
	snapshot, err := fac.Store.Read(ctx, owner, root)
	if err != nil {
		return nil, nil, nil, err
	}
	outputs := make(map[string]string, len(snapshot.Nodes))
	statuses := make(map[string]string, len(snapshot.Nodes))
	for _, node := range snapshot.Nodes {
		if node.Kind != "task" {
			continue
		}
		chunk, oerr := p.BatchInstall().CLIOutput(ctx, owner, jobbatch.ID(root), jobbatch.ID(node.NodeID))
		switch {
		case oerr == nil:
			outputs[node.NodeID] = string(chunk.Data)
			statuses[node.NodeID] = BatchOutputAvailable
		case errors.Is(oerr, jobbatch.ErrNotStarted) && node.Attempts == 0:
			statuses[node.NodeID] = BatchOutputNotStarted
		// Parked by an earlier process: nothing printed yet, as in that process.
		case errors.Is(oerr, jobbatch.ErrNotStarted) && !jobbatch.State(node.State).Terminal():
			statuses[node.NodeID] = BatchOutputAvailable
		default:
			statuses[node.NodeID] = BatchOutputExpired
		}
	}
	return snapshot.Nodes, outputs, statuses, nil
}

// resumeCapabilityGate applies the fail-closed durable capability chain in
// the same order as BatchSubmitDurable, before any root read or write.
func resumeCapabilityGate(ctx context.Context, caps DurableBatchCapabilities) error {
	if caps == nil {
		caps = ProductionDurableCapabilities
	}
	if _, ref := caps.DurableStore(ctx); ref != nil {
		return resumeRefuse(ref.Reason, ref.Cause)
	}
	if _, ref := caps.CompatibleWriters(ctx); ref != nil {
		return resumeRefuse(ref.Reason, ref.Cause)
	}
	ports, ref := caps.ParkRestore(ctx)
	if ref != nil {
		return resumeRefuse(ref.Reason, ref.Cause)
	}
	if ports.Park == nil {
		return resumeRefuse(CapsReasonParkUnavailable, nil)
	}
	if ports.Consume == nil {
		return resumeRefuse(CapsReasonRestoreUnavailable, nil)
	}
	return nil
}

// resumeWorkspaceGate refuses a root of another checkout: its leaves would run
// their tools in this process's working directory.
func resumeWorkspaceGate(ctx context.Context, p BatchCLIParams, owner string) error {
	if p.Sessions == nil || p.Sessions() == nil || p.ProcessHome == nil {
		return nil
	}
	sess, err := p.Sessions().Get(ctx, owner)
	if err != nil {
		return resumeRefuse(ResumeReasonUnavailable, err)
	}
	if _, err := ValidateResolvedSession(sess, owner, p.WorkspaceRoot, p.ProcessHome()); err != nil {
		return resumeRefuse(ResumeReasonForeignWorkspace, err)
	}
	return nil
}

// resumeAdoptionGate checks the handoff record and probes the old host
// before any claim write: a missing or inactive handoff row, a live claimer
// and this process's own host (the host rule) all refuse read-only.
func resumeAdoptionGate(ctx context.Context, p BatchCLIParams, root, oldHost string) error {
	adoption, err := resume.GetAdoption(ctx, CutoverWriter(p), root)
	if errors.Is(err, resume.ErrUnknownAdoption) {
		return resumeRefuse(ResumeReasonNotHandedOff, nil)
	}
	if err != nil {
		return resumeRefuse(ResumeReasonUnavailable, err)
	}
	if adoption.State != resume.AdoptionClaimed {
		return resumeRefuse(ResumeReasonNotHandedOff, nil)
	}
	dir := DataDirectory(p)
	if adoption.ClaimHostID == resume.PortableOwner {
		if oldHost == "" {
			return resumeRefuse(ResumeReasonUnavailable, errors.New("root host unavailable"))
		}
		status, perr := sessionhosts.ProbeHostShared(dir, oldHost)
		if errors.Is(perr, sessionhosts.ErrProbeOwnHost) {
			return resumeRefuse(ResumeReasonHostSelf, perr)
		}
		if perr != nil || status == sessionhosts.HostStatusUnknown {
			return resumeRefuse(ResumeReasonHostUnknown, perr)
		}
		return nil
	}
	if sessionhosts.IsOwnHostID(adoption.ClaimHostID) {
		return resumeRefuse(ResumeReasonAlreadyDriven, nil)
	}
	status, perr := sessionhosts.ProbeHostShared(dir, adoption.ClaimHostID)
	if errors.Is(perr, sessionhosts.ErrProbeOwnHost) {
		return resumeRefuse(ResumeReasonAlreadyDriven, perr)
	}
	if perr != nil || status == sessionhosts.HostStatusUnknown {
		return resumeRefuse(ResumeReasonHostUnknown, perr)
	}
	if status == sessionhosts.HostStatusAlive {
		return resumeRefuse(ResumeReasonAlreadyDriven, nil)
	}
	return nil
}

// resumeAttachRefusal classifies one AttachLocalRoot refusal into the resume
// vocabulary; a consumed question is the stale-question refusal.
func resumeAttachRefusal(ctx context.Context, writer *sql.DB, root string, err error) error {
	switch {
	case errors.Is(err, ErrLocalAttachProfileOff):
		return resumeRefuse(CapsReasonParkUnavailable, err)
	case errors.Is(err, ErrLocalAttachNotHandedOff):
		return resumeRefuse(ResumeReasonNotHandedOff, err)
	case errors.Is(err, ErrLocalAttachClaim):
		return resumeRefuse(ResumeReasonClaimLost, err)
	case errors.Is(err, ErrLocalAttachRunnerBusy):
		return resumeRefuse(ResumeReasonRunnerBusy, err)
	case errors.Is(err, ErrLocalAttachDriver):
		return resumeRefuse(ResumeReasonDriverBusy, err)
	case errors.Is(err, ErrLocalAttachTools):
		return resumeRefuse(CapsReasonBindingsUnavailable, err)
	case errors.Is(err, ErrLocalAttachBinding):
		return resumeRefuse(ResumeReasonProfileUnsupported, err)
	case errors.Is(err, ErrLocalAttachScope):
		if resumeHasConsumedQuestion(ctx, writer, root) {
			return resumeRefuse(ResumeReasonStaleQuestion, err)
		}
		return resumeRefuse(ResumeReasonUnavailable, err)
	case errors.Is(err, jobbatch.ErrAdoptHandedOff):
		return resumeRefuse(ResumeReasonHostSelf, err)
	default:
		return resumeRefuse(ResumeReasonUnavailable, err)
	}
}

// resumeHasConsumedQuestion reports whether the root carries a consumed
// question row (read-only).
func resumeHasConsumedQuestion(ctx context.Context, writer *sql.DB, root string) bool {
	if writer == nil {
		return false
	}
	var n int
	err := writer.QueryRowContext(ctx,
		`SELECT count(*) FROM batch_questions WHERE root_id = ? AND phase = ?`,
		root, resume.PhaseConsumed).Scan(&n)
	return err == nil && n > 0
}

// resumeDriveRefusal classifies one DriveLocalRoot error into the resume
// vocabulary.
func resumeDriveRefusal(err error) error {
	switch {
	case errors.Is(err, portable.ErrGateClockRollback):
		return resumeRefuse(ResumeReasonClockRollback, err)
	case errors.Is(err, portable.ErrGateNotClaimed):
		return resumeRefuse(ResumeReasonClaimLost, err)
	case errors.Is(err, ErrLocalDriveAborted):
		return resumeRefuse(ResumeReasonStaleQuestion, err)
	default:
		return resumeRefuse(ResumeReasonUnavailable, err)
	}
}
