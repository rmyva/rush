package appbatch

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchmeta"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch/logic"
	sessionlock "github.com/PHPCraftdream/rush/internal/session/proc/sessionlock"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/session/service/routed"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/google/uuid"
)

// BatchCLIParams is the explicit capability set the batch free functions
// read from the composition root (Sh5 port). Every closure is resolved
// lazily by the App-side constructor at the same moment the old method
// body read the App field; a zero params (nil closures) keeps the
// configless-App behaviour through the nil guards in the bodies.
type BatchCLIParams struct {
	WorkspaceRoot       string
	Sessions            func() coresession.Service
	Messages            func() message.Service
	Coord               func() agent.Coordinator
	Perms               func() permission.Service
	DB                  func() *sql.DB
	DataDir             func() string
	ProcessHome         func() bool
	GetBatchFaultOutput func() func(error)
	DBConns             func() []*sql.DB
	ReadDB              func() *sql.DB
	DBReleasesNeeded    func() int
	ActivityConn        func() *db.Queries
	Owner               func() *Owner
	MaintenanceBounds   func() MaintenanceBounds
	BatchInstall        func() *agent.BatchInstall
	BatchRuntime        func() *BatchRuntime
	BatchWorkIngress    func() agent.BatchWorkIngress
	BatchTimeoutWake    func() *TimeoutWakeDispatcher
	SetBatchTimeoutWake func(*TimeoutWakeDispatcher)
}

// SessionExecutionProviderIntent records which disk provider a session's
// execution was admitted under (the session execution requirement fence).
type SessionExecutionProviderIntent uint8

const (
	SessionExecutionProviderOmitted SessionExecutionProviderIntent = iota
	SessionExecutionProviderCustom
	SessionExecutionProviderOS
)

type BatchCLIStore struct {
	Store  *session.BatchStore
	Reader *session.BatchLiveReader
}

func NewBatchCLIStore(p BatchCLIParams) (*BatchCLIStore, error) {
	if p.DB == nil {
		return nil, errors.New("batch store unavailable")
	}
	writer := p.DB()
	if conns := p.DBConns(); len(conns) > 0 {
		writer = conns[0]
	}
	if writer == nil {
		return nil, errors.New("batch store unavailable")
	}
	read := p.ReadDB()
	if read == nil {
		read = writer
	}
	return &BatchCLIStore{session.NewBatchStoreWithReader(writer, read), session.NewBatchLiveReader(db.New(read), p.DataDir())}, nil
}

func BatchOwnerRuntime(p BatchCLIParams) bool {
	return p.BatchRuntime != nil && p.BatchRuntime() != nil && p.BatchInstall() != nil && p.BatchInstall().Runner != nil
}

func DataDirectory(p BatchCLIParams) string {
	if p.DataDir == nil {
		return ""
	}
	return p.DataDir()
}

func BatchCLISession(p BatchCLIParams, ctx context.Context, id string) (coresession.Session, error) {
	if id == "" {
		return p.Sessions().Create(routed.SharedRoot(ctx), "rush batch")
	}
	if p.Sessions().IsAgentToolSession(id) {
		return coresession.Session{}, fmt.Errorf("cannot continue an agent tool session: %s", id)
	}
	sess, err := p.Sessions().Get(ctx, id)
	if err != nil {
		return coresession.Session{}, err
	}
	// Before any write of the batch: batch tables are not routed yet.
	if err := routed.RequireShared(ctx, p.Sessions(), id); err != nil {
		return coresession.Session{}, err
	}
	sess, err = ValidateResolvedSession(sess, id, p.WorkspaceRoot, p.ProcessHome())
	if err != nil {
		return coresession.Session{}, err
	}
	if p.Coord() != nil && p.Coord().IsSessionBusy(sess.ID) {
		return coresession.Session{}, fmt.Errorf("session %q is already processing another request: %w", sess.ID, agent.ErrSessionBusy)
	}
	if p.DataDir() == "" {
		return sess, nil
	}
	// Another process (rush run, web) holds the session's OS lock while it
	// drives a turn; probe it and release at once: the batch's own leaves
	// may need the lock.
	lock, err := sessionlock.TryAcquireSessionLock(p.DataDir(), sess.ID)
	if err != nil {
		var busyErr *sessionlock.SessionLockBusyError
		if errors.As(err, &busyErr) {
			return coresession.Session{}, fmt.Errorf("session %q is already processing another request (held by PID %d): %w", sess.ID, busyErr.HolderPID, agent.ErrSessionBusy)
		}
		return coresession.Session{}, fmt.Errorf("check session %q lock: %w", sess.ID, err)
	}
	if err := lock.Release(); err != nil {
		return coresession.Session{}, fmt.Errorf("release session %q lock probe: %w", sess.ID, err)
	}
	return sess, nil
}

func BatchCLISpecWithQuestionRoute(p BatchCLIParams, ctx context.Context, owner, messageID string, spec jobbatch.Spec, questionRoute bool) (jobbatch.Spec, func(), error) {
	if !BatchOwnerRuntime(p) || p.Coord() == nil {
		return jobbatch.Spec{}, nil, errors.New("batch runtime unavailable")
	}
	admitted, err := agent.AdmitBatchRoleContracts(ctx, p.Coord(), spec)
	if err != nil {
		return jobbatch.Spec{}, nil, err
	}
	ctx = agent.WithAdmittedBatchRoleContracts(ctx)
	spec = admitted
	if err := PersistSessionExecutionIntent(ctx, p.Sessions(), owner, SessionExecutionProviderOmitted, nil, false); err != nil {
		return jobbatch.Spec{}, nil, err
	}
	requestedDepth, depthErr := agent.MaxAgentDepthFrom(ctx)
	if depthErr != nil {
		return jobbatch.Spec{}, nil, depthErr
	}
	remainingDepth, depthErr := agent.PersistSessionAgentDepth(ctx, p.Sessions(), owner, requestedDepth)
	if depthErr != nil {
		return jobbatch.Spec{}, nil, depthErr
	}
	ctx, err = agent.WithAgentDepth(ctx, remainingDepth)
	if err != nil {
		return jobbatch.Spec{}, nil, err
	}
	b, err := agent.NewBatchCLIBuilderWithQuestionRoute(p.Coord(), p.BatchWorkIngress(), questionRoute)
	if err != nil {
		return jobbatch.Spec{}, nil, err
	}
	return b.TranslateSpec(ctx, owner, messageID, spec)
}

// OwnsBatchRoot reports whether root is exactly a batch root of the owner
// session.
func OwnsBatchRoot(ctx context.Context, conn *sql.DB, owner, root string) (bool, error) {
	var stored string
	err := conn.QueryRowContext(ctx,
		`SELECT owner_session_id FROM batch_nodes WHERE node_id = ? AND root_id = ?`, root, root).Scan(&stored)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil && stored == owner, err
}

// QuestionActor is who lists and answers the owner's questions of root: the
// declared operator for a root the owner holds that was stamped for that
// operator, else the owner session. A zero operator declares nobody.
func QuestionActor(ctx context.Context, conn *sql.DB, operator resume.RoutePrincipal, owner, root string) (resume.RoutePrincipal, error) {
	session := resume.RoutePrincipal{Kind: "session", ID: owner}
	if operator == (resume.RoutePrincipal{}) {
		return session, nil
	}
	owned, err := OwnsBatchRoot(ctx, conn, owner, root)
	if err != nil || !owned {
		return session, err
	}
	profile, found, err := resume.ReadRootProfileTx(ctx, db.New(conn), root)
	if err != nil || !found || profile.PrincipalKind != operator.Kind || profile.PrincipalID != operator.ID {
		return session, err
	}
	return operator, nil
}

// QuestionAnswerable is false only under a server profile, for a waiting
// question whose step is not parked yet: its row is written before the park.
func QuestionAnswerable(profile ParkResumeInstall, install *agent.BatchInstall, owner string, q LocalQuestion) bool {
	if !profile.Enable || profile.Owners == ParkEveryOwner || q.Phase != resume.PhaseWaiting {
		return true
	}
	token, terr := resume.ParsePositiveDecimal(q.Token)
	sequence, serr := resume.ParsePositiveDecimal(q.Sequence)
	registry := install.ParkResumeRegistry()
	return terr == nil && serr == nil && registry != nil && registry.Parked(owner, q.RootID, q.NodeID, token, sequence)
}

// BatchOwnerAnswerExact is BatchActorAnswerExact with the owner session as the
// actor.
func BatchOwnerAnswerExact(ctx context.Context, conn *sql.DB, owner, rootID, nodeID string, token, sequence, routeRevision int64, text string) (BatchOwnerAnswerReceipt, error) {
	return BatchActorAnswerExact(ctx, conn, resume.RoutePrincipal{Kind: "session", ID: owner}, owner,
		rootID, nodeID, token, sequence, routeRevision, text, nil)
}

func BatchAutoApproveOwner(p BatchCLIParams, owner string) {
	if p.Perms == nil || p.Perms() == nil {
		return
	}
	p.Perms().AutoApproveSession(owner)
}

func BatchSubmitRefWithQuestionRoute(p BatchCLIParams, ctx context.Context, owner string, spec jobbatch.Spec, ref func(root string) string, questionRoute bool) (string, error) {
	if !BatchOwnerRuntime(p) {
		return "", errors.New("batch submit requires owning runtime")
	}
	if spec.Batch == nil || spec.Task != nil {
		return "", errors.New("batch submit requires batch root")
	}
	translated, release, err := BatchCLISpecWithQuestionRoute(p, ctx, owner, uuid.NewString(), spec, questionRoute)
	if err != nil {
		return "", err
	}
	batch, err := p.BatchInstall().SubmitCLIRef(ctx, owner, translated, ref)
	if err != nil {
		release()
		return "", err
	}
	if err := p.BatchInstall().RetainCLIConstruction(batch.ID(), release); err != nil {
		release()
		return "", err
	}
	return string(batch.ID()), nil
}

func BatchNodeOutput(p BatchCLIParams, ctx context.Context, owner, root, node string) (string, error) {
	if p.BatchInstall() == nil {
		return "", errors.New("batch runtime unavailable")
	}
	if p.BatchInstall().CLIOwner(jobbatch.ID(root)) != owner {
		return "", errors.New("batch CLI: root is not owned by this session")
	}
	chunk, err := p.BatchInstall().CLIOutput(ctx, owner, jobbatch.ID(root), jobbatch.ID(node))
	if err != nil {
		return "", err
	}
	return string(chunk.Data), nil
}

func BatchAnswerHeld(p BatchCLIParams, ctx context.Context, owner, childSessionID, text string) error {
	answerer, ok := p.Coord().(agent.BatchHeldAnswerer)
	if !ok {
		return errors.New("batch runtime unavailable")
	}
	_, err := answerer.AnswerBatchHeldQuestion(ctx, owner, childSessionID, text)
	return err
}

func BatchSettleDebt(p BatchCLIParams, ctx context.Context, owner, root string) error {
	if p.BatchInstall() == nil || p.BatchInstall().CLIOwner(jobbatch.ID(root)) != owner {
		return errors.New("batch CLI: root is not owned by this session")
	}
	fac, err := NewBatchCLIStore(p)
	if err != nil {
		return err
	}
	return fac.Store.BatchSettleCLIWakeDebt(ctx, owner, root)
}

func BatchRelease(p BatchCLIParams, ctx context.Context, owner, root string) error {
	if p.BatchInstall() == nil || p.BatchInstall().CLIOwner(jobbatch.ID(root)) != owner {
		return errors.New("batch CLI: root is not owned by this session")
	}
	fac, err := NewBatchCLIStore(p)
	if err != nil {
		return err
	}
	if err = fac.Store.BatchSettleCLIWakeDebt(ctx, owner, root); err != nil {
		return err
	}
	return p.BatchInstall().ReleaseCLIAfterResult(jobbatch.ID(root))
}

// Batch CLI per-node output statuses reported by BatchResult. Every task
// node has exactly one status entry: the output was read (BatchOutputAvailable,
// including a successful read of zero bytes), the leaf never started
// (BatchOutputNotStarted, e.g. a sequential stop skip), or the released
// leaf's output cache entry is gone (BatchOutputExpired).
const (
	BatchOutputAvailable  = "available"
	BatchOutputNotStarted = "not_started"
	BatchOutputExpired    = "expired"
)

func BatchResult(p BatchCLIParams, ctx context.Context, owner, root string) ([]db.BatchNode, map[string]string, map[string]string, error) {
	if p.BatchInstall() == nil {
		return nil, nil, nil, errors.New("batch runtime unavailable")
	}
	if p.BatchInstall().CLIOwner(jobbatch.ID(root)) != owner {
		return nil, nil, nil, errors.New("batch CLI: root is not owned by this session")
	}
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
		chunk, outputErr := p.BatchInstall().CLIOutput(ctx, owner, jobbatch.ID(root), jobbatch.ID(node.NodeID))
		if outputErr != nil {
			// Never started, or released and no longer cached: the outcome
			// still reports, with an explicit per-node status and no output.
			if errors.Is(outputErr, jobbatch.ErrNotStarted) {
				statuses[node.NodeID] = BatchOutputNotStarted
				continue
			}
			if errors.Is(outputErr, agent.ErrBatchCLIOutputExpired) {
				statuses[node.NodeID] = BatchOutputExpired
				continue
			}
			return nil, nil, nil, fmt.Errorf("batch CLI output for %s: %w", node.NodeID, outputErr)
		}
		outputs[node.NodeID] = string(chunk.Data)
		statuses[node.NodeID] = BatchOutputAvailable
	}
	return snapshot.Nodes, outputs, statuses, nil
}

func BatchWait(p BatchCLIParams, ctx context.Context, owner, root string) (db.BatchNode, error) {
	if p.BatchInstall() == nil {
		return db.BatchNode{}, errors.New("batch runtime unavailable")
	}
	if p.BatchInstall().CLIOwner(jobbatch.ID(root)) != owner {
		return db.BatchNode{}, errors.New("batch CLI: root is not owned by this session")
	}
	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := p.BatchInstall().WaitCLI(waitCtx, jobbatch.ID(root)); done <- err }()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case err := <-done:
			if err != nil {
				return db.BatchNode{}, err
			}
			goto completed
		case <-ctx.Done():
			return db.BatchNode{}, ctx.Err()
		case <-ticker.C:
			if err := p.BatchInstall().PumpCLIControls(ctx, owner, jobbatch.ID(root)); err != nil {
				return db.BatchNode{}, err
			}
		}
	}
completed:
	fac, err := NewBatchCLIStore(p)
	if err != nil {
		return db.BatchNode{}, err
	}
	snapshot, err := fac.Store.Read(ctx, owner, root)
	if err != nil {
		return db.BatchNode{}, err
	}
	return snapshot.Root, nil
}

// BatchWaitDurable is BatchWait for a durable root: it also ends when every
// unfinished leaf waits for a human answer. The root is then handed off and
// paused carries its stored result.
func BatchWaitDurable(p BatchCLIParams, ctx context.Context, owner, root string) (db.BatchNode, *LocalResumeResult, error) {
	if p.BatchInstall() == nil || p.BatchInstall().Runner == nil {
		return db.BatchNode{}, nil, errors.New("batch runtime unavailable")
	}
	if p.BatchInstall().CLIOwner(jobbatch.ID(root)) != owner {
		return db.BatchNode{}, nil, errors.New("batch CLI: root is not owned by this session")
	}
	paused, err := waitRootOrPause(ctx, p, owner, root, nil)
	if err != nil || paused != nil {
		return db.BatchNode{}, paused, err
	}
	fac, err := NewBatchCLIStore(p)
	if err != nil {
		return db.BatchNode{}, nil, err
	}
	snapshot, err := fac.Store.Read(ctx, owner, root)
	if err != nil {
		return db.BatchNode{}, nil, err
	}
	return snapshot.Root, nil, nil
}

func BatchAdd(p BatchCLIParams, ctx context.Context, root, node string, items []jobbatch.Spec) error {
	return batchAddRoute(p, ctx, root, node, items, false, true)
}

// BatchAddWithQuestionRoute appends through the owning runtime after the same
// exact root/parent/host checks as BatchAdd, choosing the trusted intake's
// question routing behavior for every translated child.
func BatchAddWithQuestionRoute(p BatchCLIParams, ctx context.Context, root, node string, items []jobbatch.Spec, questionRoute bool) error {
	return batchAddRoute(p, ctx, root, node, items, questionRoute, false)
}

// batchAddRoute is the shared add core. questionRoute is the caller-selected
// explicit route (passed through unchanged when resolveRoute is false, the
// served intake); resolveRoute makes the LOCAL-Q durable lane inherit the
// root's stored admission profile instead, after all existing checks.
func batchAddRoute(p BatchCLIParams, ctx context.Context, root, node string, items []jobbatch.Spec, questionRoute bool, resolveRoute bool) error {
	if !BatchOwnerRuntime(p) {
		return errors.New("batch add is owner-process-only; use rush batch stop for cross-process control")
	}
	if err := rejectAddedRootPolicy(items); err != nil {
		return err
	}
	fac, err := NewBatchCLIStore(p)
	if err != nil {
		return err
	}
	rootIdentity, rootID, err := fac.Store.BatchCLIFind(ctx, root)
	if err != nil {
		return err
	}
	if rootID != rootIdentity.Root {
		return errors.New("first add argument must identify exact root")
	}
	nodeIdentity, nodeID, err := fac.Store.BatchCLIFind(ctx, node)
	if err != nil {
		return err
	}
	if nodeIdentity.Owner != rootIdentity.Owner || nodeIdentity.Root != rootIdentity.Root {
		return errors.New("node does not belong to selected root")
	}
	if hs := BatchHostStore(p); hs == nil || hs.HostID() != rootIdentity.Host {
		return errors.New("batch add is owner-process-only; use rush batch stop for cross-process control")
	}
	if p.BatchInstall().CLIOwner(jobbatch.ID(rootID)) != rootIdentity.Owner {
		return errors.New("batch add is owner-process-only; use rush batch stop for cross-process control")
	}
	// LOCAL-Q C4: a durable resumable root inherits its stored admission
	// profile's question route for this owner-process add. Read-only decision;
	// a refusal returns before the builder is constructed, so nothing is
	// translated, written or noticed on the refusal path.
	route := questionRoute
	if resolveRoute {
		writer := p.DB()
		if conns := p.DBConns(); len(conns) > 0 {
			writer = conns[0]
		}
		// The identity and scope resolve lazily: a legacy root (no durable
		// row) must keep adding on a host whose OS identity cannot be read.
		inherited, ref := resume.InheritAddRoute(ctx, writer, rootID, func() (resume.CurrentProfile, *resume.AddRouteRefusal) {
			principal, perr := LocalOperatorPrincipalChecked()
			if perr != nil {
				return resume.CurrentProfile{}, &resume.AddRouteRefusal{Reason: resume.AddRouteIdentityUnavailable, Cause: perr}
			}
			scopeKey, serr := durableScopeKey(DataDirectory(p))
			if serr != nil {
				return resume.CurrentProfile{}, &resume.AddRouteRefusal{Reason: resume.AddRouteScopeMismatch, Cause: serr}
			}
			return resume.CurrentProfile{PrincipalKind: principal.Kind, PrincipalID: principal.ID, ScopeKey: scopeKey}, nil
		})
		if ref != nil {
			return ref
		}
		route = inherited
		if inherited { // Only a durable root inherits a route.
			ctx = batchmeta.WithChildAsk(ctx)
		}
	}
	// Keep the caller-selected question route while retaining owner-process Add checks.
	b, err := agent.NewBatchCLIBuilderWithQuestionRoute(p.Coord(), p.BatchWorkIngress(), route)
	if err != nil {
		return err
	}
	owner := rootIdentity.Owner
	translated, release, err := b.TranslateItems(ctx, owner, uuid.NewString(), items)
	if err != nil {
		return err
	}
	if err := p.BatchInstall().AddCLI(ctx, jobbatch.ID(rootID), jobbatch.ID(nodeID), translated); err != nil {
		release()
		return err
	}
	if err := p.BatchInstall().RetainCLIConstruction(jobbatch.ID(rootID), release); err != nil {
		release()
		return err
	}
	return nil
}

func ValidateResolvedSession(sess coresession.Session, id, workspaceRoot string, home bool) (coresession.Session, error) {
	if sess.ParentSessionID != "" {
		return coresession.Session{}, fmt.Errorf("cannot continue a child session: %s", id)
	}
	if !coresession.Owns(sess.WorkspaceRoot, workspaceRoot, home) {
		return coresession.Session{}, agent.ForeignWorkspaceError(sess)
	}
	return sess, nil
}

// resolveSession resolves which session to use for a non-interactive run
func PersistSessionExecutionIntent(ctx context.Context, sessions coresession.Service, sessionID string, intent SessionExecutionProviderIntent, requirement *coresession.SessionExecutionRequirement, customFenceEnabled bool) error {
	reqStore, hasStore := sessions.(coresession.SessionExecutionRequirementStore)
	switch intent {
	case SessionExecutionProviderCustom:
		if !customFenceEnabled {
			return nil
		}
		if !hasStore {
			return fmt.Errorf("%w: session service cannot persist the session execution requirement", agent.ErrDiskProviderUnavailable)
		}
		if requirement == nil {
			return fmt.Errorf("%w: admitted provider run carries no execution requirement envelope", agent.ErrDiskProviderUnavailable)
		}
		if err := reqStore.StoreSessionExecutionRequirement(ctx, sessionID, *requirement); err != nil {
			return fmt.Errorf("%w: failed to persist the session execution requirement: %v", agent.ErrDiskProviderUnavailable, err)
		}
	case SessionExecutionProviderOS:
		if hasStore {
			if err := reqStore.DeleteSessionExecutionRequirement(ctx, sessionID); err != nil {
				return fmt.Errorf("%w: failed to supersede the session execution requirement: %v", agent.ErrDiskProviderUnavailable, err)
			}
		}
	case SessionExecutionProviderOmitted:
		if hasStore {
			fence, err := reqStore.LoadSessionExecutionRequirement(ctx, sessionID)
			if err != nil {
				return fmt.Errorf("%w: session execution requirement cannot be validated: %v", agent.ErrDiskProviderUnavailable, err)
			}
			if fence != nil {
				return fmt.Errorf("%w: session has a persistent custom-provider requirement", agent.ErrDiskProviderUnavailable)
			}
		}
	}
	return nil
}

// Package R11E — dormant host lifecycle scaffolding (decomposition row E,
// docs/research/2026-10-12-r11-ingress-decomposition.md). This file is
// documentation only; it holds no code and compiles to nothing.
//
// Old -> new mapping (all anchors re-verified at f7d1bf27):
//
//   app_lifecycle.go releaseResources (stillBusy path) releases the host
//   identity via asyncJobStore.CloseKeepLock/Close and the writer via
//   db.ReleaseConn/Release on agent-idle — which is NOT proof of a drained
//   Runner, because no Runner exists in the lifecycle yet. R11F replaces
//   those two release sites with a single call to
//   BatchRuntime.DrainAndRelease, the drain gate in app_batch_drain.go,
//   which drains the Runner first and only then releases.
//
//   app_lifecycle.go cancelAgentsBeforeRelease stays authoritative for agent
//   cancellation; the gate runs after it (R11F wires the order).
//
//   D4 fatal exit (docs/plans/2026-10-12-job-batches-rush-integration.md,
//   decision D4; decomposition row E): app_batch_fault.go owns the
//   process-wide exit-70 handler for every host kind (CLI `rush run`,
//   long-lived server, SDK host — an SDK host also exits the process, not
//   only returns an error). R11F installs the handler alongside Runner
//   construction; today nothing calls it from production paths.
//
// Ownership transfer plan for R11F (files/lines are anchors at f7d1bf27):
//
//   1. app.go New: construct BatchRuntime with the R11B commit hook
//      (session.NewBatchCommitHook) and release funcs bound to
//      app.asyncJobStore / app.dbConns; store it in a new App field
//      (e.g. app.batchRuntime). No behavior change.
//   2. app_lifecycle.go cancelAgentsBeforeRelease: after agent
//      cancellation, call app.batchRuntime.Start (installs the fault
//      watcher) — or start it at first Runner set. Start and SetRunner are
//      order-independent: Start may be called while dormant, and SetRunner
//      wakes the dormant watcher. SetRunner is FIRST WINS: the first
//      Runner attaches and any later SetRunner with a different Runner is
//      refused. Fenced() does not depend on the watcher having run — it
//      also observes the Runner's closed Faulted channel directly.
//   3. app_lifecycle.go releaseResources: replace the asyncJobStore
//      CloseKeepLock/Close block and the db release block with
//      app.batchRuntime.DrainAndRelease(ctx, drainTimeout); the gate
//      drains the Runner, then releases host identity then writer.
//   4. Runner construction site (R11F, coordinator/ingress install):
//      call BatchRuntime.SetRunner so the narrow BatchRunner interface
//      points at the live *jobbatch.Runner.
//
// Assumed engine contracts (verified against internal/jobbatch at
// f7d1bf27):
//
//   - Runner.Faulted() <-chan struct{} closes exactly once on the first
//     commit fault; FaultErr() returns the fault error thereafter
//     (runner_commit.go:26-31).
//   - Runner.Close(ctx) publishes closing intent exactly once, waits for
//     Final bounded by ctx, returns ErrCloseTimeout-wrapped
//     *CloseTimeoutError on timeout without fault, DisposeError for
//     dispose failures, or the fault error (runner_requests.go:350).
//   - On a fault the Runner contains all attempts and never publishes
//     failed transitions; the process is expected to exit (R4 fault
//     semantics, gate 3 of the decomposition doc).
//
// NOT-DONE (left for R11F or later packages):
//
//   - No production call sites: RESOLVED — R11F wired the runtime (app.go
//     InstallRuntime), and H4 W2 added the App-owned dead-host
//     maintenance pass (app_batch_maintenance.go) started at install and
//     joined in releaseResources.
//   - No Runner construction, no commit-hook installation (RESOLVED by
//     R11F; listed as non-goals here). The store schema ships as ONE
//     embedded migration in the store file rush_store_v1.db
//     (storepath.DataDirPath(dir, storepath.ActiveFilename)); opening the
//     data dir applies it automatically — no separate migration step, and
//     no async_jobs table.
//   - No per-host-kind wiring: CLI/server/SDK all share the same handler;
//     only the CLI subprocess is exercised end-to-end in tests because
//     server/SDK hosts only exist after installation (R11F).
//   - No integration with R9 recovery/probe: RESOLVED — H4 W2 wires the W1
//     bounded recovery primitives (BatchRecoverPass/RecoverHostsOnce) into
//     App startup/periodic maintenance, the turn preamble, runningWorkOpen,
//     CLIActiveWork and the batch reset entry; the gate's fault/timeout
//     retention semantics are unchanged.
//   - No metrics, no configurable exit code (70 is fixed by D4).

// rejectAddedRootPolicy: Add cannot upgrade a root, so the root-only
// resumable declaration is never valid on an appended fragment item.
func rejectAddedRootPolicy(items []jobbatch.Spec) error {
	for i, item := range items {
		if item.Batch != nil && item.Batch.Resumable {
			return &logic.Diagnostic{Code: "invalid_placement", Path: fmt.Sprintf("items[%d]", i), Feature: "mode"}
		}
	}
	return nil
}

// Durable-submit capability refusal reasons. THE single vocabulary: every
// typed refusal of the capability port carries exactly one of these stable
// strings.
const (
	CapsReasonIdentityUnavailable = "identity_unavailable"
	CapsReasonScopeUnavailable    = "scope_unavailable"
	CapsReasonStoreNotPersistent  = "store_not_persistent"
	CapsReasonWritersIncompatible = "writers_incompatible"
	CapsReasonParkUnavailable     = "park_unavailable"
	CapsReasonRestoreUnavailable  = "restore_unavailable"
	CapsReasonBindingsUnavailable = "bindings_unavailable"
)

// CapabilityRefusal is the typed refusal of one capability gate: a stable
// reason from the closed vocabulary above plus the underlying cause.
type CapabilityRefusal struct {
	Reason string
	Cause  error
}

func (r *CapabilityRefusal) Error() string {
	if r == nil {
		return ""
	}
	if r.Cause != nil {
		return "capability " + r.Reason + ": " + r.Cause.Error()
	}
	return "capability " + r.Reason
}

func (r *CapabilityRefusal) Unwrap() error {
	if r == nil {
		return nil
	}
	return r.Cause
}

func newCapabilityRefusal(reason string, cause error) *CapabilityRefusal {
	return &CapabilityRefusal{Reason: reason, Cause: cause}
}

// DurableParkRestore carries the installed park port and the same-tree
// restore/consume port; both halves must be non-nil for a capable port.
type DurableParkRestore struct {
	Park    childagent.ParkPort
	Consume func(context.Context, *sql.DB, resume.QuestionRef, string, int64) (resume.ConsumeResult, error)
}

// DurableBatchCapabilities is the fail-closed capability port of the durable
// submit: every method either resolves its capability now or returns a typed
// refusal with a stable reason. No method takes a boolean; no method reads
// the environment; production never calls the durable path with a capable
// implementation.
type DurableBatchCapabilities interface {
	// DurableStore returns the persistent, reopenable store of the same data
	// directory the profile rows live in.
	DurableStore(ctx context.Context) (*sql.DB, *CapabilityRefusal)
	// CompatibleWriters returns the writer versions allowed to open that
	// store: no older writer, no auto-restart can open it.
	CompatibleWriters(ctx context.Context) ([]string, *CapabilityRefusal)
	// ParkRestore resolves the installed park port AND the same-tree
	// restore/consume port.
	ParkRestore(ctx context.Context) (DurableParkRestore, *CapabilityRefusal)
	// LeafBindings resolves the current role/tool/storage bindings for every
	// leaf of the spec NOW, through the existing admission functions.
	LeafBindings(ctx context.Context, spec jobbatch.Spec) *CapabilityRefusal
}

// refusingDurableCaps is the port of an App without the park-resume profile:
// every capability is refused with park_unavailable.
type refusingDurableCaps struct{}

func (refusingDurableCaps) DurableStore(context.Context) (*sql.DB, *CapabilityRefusal) {
	return nil, newCapabilityRefusal(CapsReasonParkUnavailable, nil)
}

func (refusingDurableCaps) CompatibleWriters(context.Context) ([]string, *CapabilityRefusal) {
	return nil, newCapabilityRefusal(CapsReasonParkUnavailable, nil)
}

func (refusingDurableCaps) ParkRestore(context.Context) (DurableParkRestore, *CapabilityRefusal) {
	return DurableParkRestore{}, newCapabilityRefusal(CapsReasonParkUnavailable, nil)
}

func (refusingDurableCaps) LeafBindings(context.Context, jobbatch.Spec) *CapabilityRefusal {
	return newCapabilityRefusal(CapsReasonParkUnavailable, nil)
}

// ProductionDurableCapabilities is the fail-closed default port value.
var ProductionDurableCapabilities DurableBatchCapabilities = refusingDurableCaps{}

// durableScopeKey derives the durable scope key from the authenticated local
// data directory: canonical absolute path, hashed, never stored raw.
func durableScopeKey(dataDir string) (string, error) {
	if strings.TrimSpace(dataDir) == "" {
		return "", errors.New("no authenticated local data directory")
	}
	abs, err := filepath.Abs(dataDir)
	if err != nil {
		return "", fmt.Errorf("resolve data directory: %w", err)
	}
	canonical := filepath.Clean(abs)
	if resolved, linkErr := filepath.EvalSymlinks(canonical); linkErr == nil {
		canonical = filepath.Clean(resolved)
	}
	sum := sha256.Sum256([]byte(canonical))
	return hex.EncodeToString(sum[:16]), nil
}

// CheckDurableCapabilities refuses, before anything is written, a batch that
// could not be saved for a resume. The refusal is a *CapabilityRefusal.
func CheckDurableCapabilities(ctx context.Context, spec jobbatch.Spec, caps DurableBatchCapabilities) error {
	if caps == nil {
		caps = ProductionDurableCapabilities
	}
	if _, ref := caps.DurableStore(ctx); ref != nil {
		return ref
	}
	if _, ref := caps.CompatibleWriters(ctx); ref != nil {
		return ref
	}
	ports, ref := caps.ParkRestore(ctx)
	if ref != nil {
		return ref
	}
	if ports.Park == nil {
		return newCapabilityRefusal(CapsReasonParkUnavailable, nil)
	}
	if ports.Consume == nil {
		return newCapabilityRefusal(CapsReasonRestoreUnavailable, nil)
	}
	if ref := caps.LeafBindings(ctx, spec); ref != nil {
		return ref
	}
	return nil
}

// BatchSubmitDurable is the stamped durable submit behind the fail-closed
// capability port: nil caps refuse with park_unavailable. Gate order: owner
// runtime and batch-root checks, identity, scope key, every capability
// method, translation with the question route enabled, stamp composition,
// stamped submit. A refusal at any gate happens BEFORE translation and
// before any reservation, provider call or effect marker.
func BatchSubmitDurable(p BatchCLIParams, ctx context.Context, owner string, spec jobbatch.Spec, caps DurableBatchCapabilities) (string, error) {
	if !BatchOwnerRuntime(p) {
		return "", errors.New("batch submit requires owning runtime")
	}
	if spec.Batch == nil || spec.Task != nil {
		return "", errors.New("batch submit requires batch root")
	}
	principal, err := LocalOperatorPrincipalChecked()
	if err != nil || principal.Kind != "human" {
		return "", newCapabilityRefusal(CapsReasonIdentityUnavailable, err)
	}
	scopeKey, err := durableScopeKey(DataDirectory(p))
	if err != nil {
		return "", newCapabilityRefusal(CapsReasonScopeUnavailable, err)
	}
	if err := CheckDurableCapabilities(ctx, spec, caps); err != nil {
		return "", err
	}
	createdAt := time.Now().Unix()
	stamp := jobbatch.AdmissionStamp{
		EndpointKind:   jobbatch.StampEndpointInvokingProcess,
		PrincipalKind:  principal.Kind,
		PrincipalID:    principal.ID,
		ScopeKey:       scopeKey,
		ProfileVersion: jobbatch.StampProfileVersionV1,
		CreatedAt:      createdAt,
	}
	translated, release, err := BatchCLISpecWithQuestionRoute(p, batchmeta.WithChildAsk(ctx), owner, uuid.NewString(), spec, true)
	if err != nil {
		return "", err
	}
	batch, err := p.BatchInstall().SubmitCLIStamped(ctx, owner, translated, nil, &stamp)
	if err != nil {
		release()
		return "", err
	}
	if err := p.BatchInstall().RetainCLIConstruction(batch.ID(), release); err != nil {
		release()
		return "", err
	}
	return string(batch.ID()), nil
}
