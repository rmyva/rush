package appbatch

// PORT-E dormant local attach: one host attaches a handed-off, parked batch
// root into its EMPTY installed Runner, resting and inert, registering the
// imported handle ONCE with the CLI owner. Refusals precede writes; partial
// acquisitions compensate via localReleaseAttach (except simulated crashes,
// which compensate NOTHING so tests model process death and retry).

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/session/batch/portable"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	"github.com/PHPCraftdream/rush/internal/store/db"
)

var (
	ErrLocalAttachUnavailable  = errors.New("batch attach: runtime unavailable")
	ErrLocalAttachProfileOff   = errors.New("batch attach: attached park-resume profile is required")
	ErrLocalAttachBinding      = errors.New("batch attach: root scope binding mismatch")
	ErrLocalAttachNotHandedOff = errors.New("batch attach: root is not handed off")
	ErrLocalAttachRoleChanged  = errors.New("batch attach: stored role changed")
	ErrLocalAttachDriver       = errors.New("batch attach: child driver refused")
	ErrLocalAttachRunnerBusy   = errors.New("batch attach: installed runner is busy or not empty")
	ErrLocalAttachLock         = errors.New("batch attach: durable host lock unavailable")
	ErrLocalAttachScope        = errors.New("batch attach: stored scope unavailable")
	ErrLocalAttachRequirement  = errors.New("batch attach: stored requirement unavailable")
	ErrLocalAttachClaim        = errors.New("batch attach: root claim refused")
)

// LocalParkedLeaf is one parked live leaf: the stored question scope its
// continuation registry entry reconstructs.
type LocalParkedLeaf struct {
	NodeID         string
	LogicalToken   int64
	QuestionToken  int64
	QuestionSeq    int64
	ChildSessionID string
	ToolCallID     string
	RouteRevision  int64
	Depth          int
	Steps          int64
}

// LocalResumeScope is the read-only reconstruction of everything the root's
// stored state demands of THIS host. Fully computed BEFORE any write.
type LocalResumeScope struct {
	Owner               string
	Root                string
	RootHost            string
	Profile             resume.RootProfile
	RegistryIDs         []string
	Roles               map[string]*coresession.RoleContract
	ProviderRequirement *coresession.SessionExecutionRequirement
	Requirements        map[string]*coresession.SessionExecutionRequirement
	DiskBindings        []string
	AgentDepth          map[string]int
	RemainingRootAsks   int
	RemainingOwnerAsks  int
	ParentReturns       []resume.JoinKey
	ChildSessions       []string
	LiveLeaves          []LocalParkedLeaf
	RegistryLeaves      []childagent.AdoptedLeaf
}

// LocalAttachedRoot is the attach result: the imported resting Batch handle
// registered once with the installed CLI owner, plus the attach scope.
type LocalAttachedRoot struct {
	Owner    string
	Root     string
	Host     string
	RunnerID string
	Batch    *jobbatch.Batch
	Scope    LocalResumeScope
}

// errLocalAttachCrash is the simulated-process-death sentinel: a hook that
// returns it aborts with NO compensation (like a killed process).
var errLocalAttachCrash = errors.New("batch attach: simulated crash")

var (
	localAttachHookMu sync.Mutex
	localAttachHooks  = map[string]func(stage string) error{}
)

// setLocalAttachTestHook registers a stage hook for one root in one data
// directory (concurrent tests reusing a root id must not share a hook).
func setLocalAttachTestHook(dir, root string, hook func(stage string) error) func() {
	root = dir + "\x00" + root
	localAttachHookMu.Lock()
	defer localAttachHookMu.Unlock()
	prev, had := localAttachHooks[root]
	localAttachHooks[root] = hook
	return func() {
		localAttachHookMu.Lock()
		defer localAttachHookMu.Unlock()
		if had {
			localAttachHooks[root] = prev
			return
		}
		delete(localAttachHooks, root)
	}
}

// localAttachStage fires the root's hook at one named stage.
func localAttachStage(dir, root, stage string) error {
	localAttachHookMu.Lock()
	hook := localAttachHooks[dir+"\x00"+root]
	localAttachHookMu.Unlock()
	if hook == nil {
		return nil
	}
	return hook(stage)
}

// localAttachHostDriver serializes concurrent attaches on one host and gives
// per-root idempotence (same owner -> same handle; different owner -> binding
// refusal).
type localAttachHostDriver struct {
	mu       sync.Mutex
	attached map[string]*LocalAttachedRoot
}

var (
	localAttachDriversMu sync.Mutex
	// Lazily materialized: no init, no panic. Keyed by host id.
	localAttachDrivers map[string]*localAttachHostDriver
)

// localAttachDriverFor returns the per-host driver state, creating it on
// first use.
func localAttachDriverFor(host string) *localAttachHostDriver {
	localAttachDriversMu.Lock()
	defer localAttachDriversMu.Unlock()
	if localAttachDrivers == nil {
		localAttachDrivers = map[string]*localAttachHostDriver{}
	}
	d, ok := localAttachDrivers[host]
	if !ok {
		d = &localAttachHostDriver{attached: map[string]*LocalAttachedRoot{}}
		localAttachDrivers[host] = d
	}
	return d
}

// nowUnix is the writer-supplied timestamp source of the attach writes.
func nowUnix() int64 { return time.Now().Unix() }

// localAttachRun carries the compensation state of one in-flight attach.
type localAttachRun struct {
	writer   *sql.DB
	hs       *sessionhosts.HostStore
	host     string
	dir      string // data directory: part of the test-hook key
	root     string
	epoch    int64 // claimed epoch; 0 (and no-op release) before the claim
	children []string
}

// fire runs the test hook at one stage. A non-crash error releases this
// generation's writes (except after "after_register": registration cannot be
// undone); a crash error is returned with NO compensation.
func (a *localAttachRun) fire(ctx context.Context, stage string) error {
	err := localAttachStage(a.dir, a.root, stage)
	if err == nil {
		return nil
	}
	if errors.Is(err, errLocalAttachCrash) {
		return err
	}
	if stage == "after_register" {
		return err
	}
	return a.release(ctx, err)
}

// release compensates this generation and returns err (fail with release).
func (a *localAttachRun) release(ctx context.Context, err error) error {
	localReleaseAttach(ctx, a.writer, a.hs, a.host, a.root, a.epoch, a.children)
	return err
}

// AttachLocalRoot attaches one handed-off, parked root into THIS host's empty
// installed Runner, resting and inert. Dormant: only tests call it.
func AttachLocalRoot(ctx context.Context, p BatchCLIParams, owner, root string) (*LocalAttachedRoot, error) {
	install := p.BatchInstall()
	unavailable := func(detail string) error {
		return fmt.Errorf("%w: %s", ErrLocalAttachUnavailable, detail)
	}
	switch {
	case !BatchOwnerRuntime(p):
		return nil, unavailable("batch owner runtime not installed")
	case install == nil:
		return nil, unavailable("batch install unavailable")
	case install.Runner == nil:
		return nil, unavailable("installed runner unavailable")
	case p.DataDir == nil || DataDirectory(p) == "":
		return nil, unavailable("data directory unavailable")
	case owner == "" || root == "":
		return nil, unavailable("owner or root missing")
	case CutoverWriter(p) == nil:
		return nil, unavailable("database writer unavailable")
	case install.ParkResumeRegistry() == nil:
		return nil, ErrLocalAttachProfileOff
	}
	hs := BatchHostStore(p)
	if hs == nil {
		return nil, unavailable("host store unavailable")
	}
	writer := CutoverWriter(p)

	// 2. Host identity; the per-host driver mutex is held for the WHOLE attach.
	host, err := hs.EnsureHost(ctx)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrLocalAttachLock, err)
	}
	driver := localAttachDriverFor(host)
	driver.mu.Lock()
	defer driver.mu.Unlock()
	if existing, ok := driver.attached[root]; ok {
		if existing.Owner == owner {
			return existing, nil
		}
		return nil, ErrLocalAttachBinding
	}

	// 3. Installed identity: the Runner must be THIS host's and EMPTY (AdoptReady refuses live handles).
	iHost, iRunner := install.BatchIdentity()
	if iHost == "" || iRunner == "" || iHost != host {
		return nil, ErrLocalAttachRunnerBusy
	}
	if err := install.Runner.AdoptReady(ctx); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrLocalAttachRunnerBusy, err)
	}

	// 4. Read-only reconstruct/validate: every refusal happens BEFORE any write.
	scope, err := reconstructLocalResumeScope(ctx, writer, p, install, owner, root)
	if err != nil {
		return nil, err
	}

	// 5. Adoption precondition: handed off to the reserved owner or a DEAD host.
	adoption, err := resume.GetAdoption(ctx, writer, root)
	if errors.Is(err, resume.ErrUnknownAdoption) {
		return nil, ErrLocalAttachNotHandedOff
	}
	if err != nil {
		return nil, ErrLocalAttachScope
	}
	if adoption.State != resume.AdoptionClaimed {
		return nil, ErrLocalAttachNotHandedOff
	}
	expectedEpoch := adoption.Epoch
	deadHost := ""
	if adoption.ClaimHostID != resume.PortableOwner {
		status, probeErr := sessionhosts.ProbeHostShared(DataDirectory(p), adoption.ClaimHostID)
		if status != sessionhosts.HostStatusDead || probeErr != nil {
			return nil, ErrLocalAttachNotHandedOff
		}
		deadHost = adoption.ClaimHostID
	}

	// 6. Child-driver precheck: every child must be claimable by THIS host.
	childSessions := append([]string(nil), scope.ChildSessions...)
	sort.Strings(childSessions)
	for _, child := range childSessions {
		if err := hs.ClaimSessionDriverReady(ctx, child); err != nil {
			if errors.Is(err, sessionhosts.ErrDriverMarkerUnavailable) {
				return nil, fmt.Errorf("%w: %v", ErrLocalAttachLock, err)
			}
			return nil, fmt.Errorf("%w: %v", ErrLocalAttachDriver, err)
		}
	}

	run := &localAttachRun{writer: writer, hs: hs, host: host, dir: DataDirectory(p), root: root}

	// 7. Dead claimant recovery: hand the row back to the reserved owner first.
	if deadHost != "" {
		tx, err := writer.BeginTx(ctx, nil)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrLocalAttachClaim, err)
		}
		ok, err := resume.RecoverPortableRootTx(ctx, db.New(tx), root, owner, deadHost, nowUnix())
		if err != nil || !ok {
			_ = tx.Rollback()
			return nil, ErrLocalAttachClaim
		}
		if err := tx.Commit(); err != nil {
			_ = tx.Rollback()
			return nil, ErrLocalAttachClaim
		}
		adoption, err := resume.GetAdoption(ctx, writer, root)
		if err != nil {
			return nil, ErrLocalAttachScope
		}
		expectedEpoch = adoption.Epoch
	}

	// 8. Claim: CAS-reclaim the handed-off row and rebind it to THIS host.
	claimed, err := resume.ClaimHandedOffRoot(ctx, writer, resume.AdoptClaim{
		RootID:         root,
		ClaimantHostID: host,
		NewRunnerID:    iRunner,
		OldHostID:      scope.RootHost,
		Verdict:        resume.VerdictDead,
		ExpectedEpoch:  expectedEpoch,
		Now:            nowUnix(),
	})
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrLocalAttachClaim, err)
	}
	run.epoch = claimed.Epoch
	if err := run.fire(ctx, "after_root_claim"); err != nil {
		return nil, err
	}

	// 9. Park cursors in ONE tx: delete stale generations, create this one.
	now := nowUnix()
	tx, err := writer.BeginTx(ctx, nil)
	if err == nil {
		q := db.New(tx)
		for _, leaf := range scope.LiveLeaves {
			if _, derr := q.PdbBatchRawExec(ctx,
				"DELETE FROM batch_adopt_park_cursors WHERE root_id = ?1 AND node_id = ?2 AND epoch <> ?3",
				root, leaf.NodeID, run.epoch); derr != nil {
				err = derr
				break
			}
			if _, cerr := resume.CreateParkCursorIfAbsentTx(ctx, q, resume.ParkCursor{
				RootID:       root,
				NodeID:       leaf.NodeID,
				LogicalToken: leaf.LogicalToken,
				DispatchID:   fmt.Sprintf("%s:%s:%s:%d", host, root, leaf.NodeID, run.epoch),
				Cursor:       leaf.Steps,
				Steps:        leaf.Steps,
				Epoch:        run.epoch,
				CreatedAt:    now,
				UpdatedAt:    now,
			}); cerr != nil {
				err = cerr
				break
			}
		}
		if err == nil {
			err = tx.Commit()
		}
	}
	if err != nil {
		if tx != nil { // BeginTx failed (e.g. canceled ctx): no transaction to roll back
			_ = tx.Rollback()
		}
		return nil, run.release(ctx, fmt.Errorf("%w: %v", ErrLocalAttachScope, err))
	}
	if err := run.fire(ctx, "after_cursors"); err != nil {
		return nil, err
	}

	// 10. Import: build the adopt image, import it into the Runner.
	image, err := portable.BuildAdoptedRoot(ctx, writer, owner, root)
	if err != nil {
		return nil, run.release(ctx, fmt.Errorf("%w: %v", ErrLocalAttachScope, err))
	}
	batch, err := install.Runner.ImportAdopted(ctx, image)
	if err != nil {
		return nil, run.release(ctx, fmt.Errorf("%w: %v", ErrLocalAttachRunnerBusy, err))
	}
	if err := run.fire(ctx, "after_import"); err != nil {
		return nil, err
	}
	if err := run.fire(ctx, "before_child_claim"); err != nil {
		return nil, err
	}

	// 11. Child driver claims AFTER import (a "before_child_claim" hook may inject a live foreign driver).
	for _, child := range childSessions {
		if err := hs.ClaimSessionDriver(ctx, child); err != nil {
			return nil, run.release(ctx, fmt.Errorf("%w: %v", ErrLocalAttachDriver, err))
		}
		run.children = append(run.children, child)
	}
	if err := run.fire(ctx, "after_child_claim"); err != nil {
		return nil, err
	}

	// 12. Registry: rebuild and seal the parked leaves' continuation scopes.
	if err := install.ParkResumeRegistry().AdoptRoot(root, scope.RegistryLeaves); err != nil {
		return nil, run.release(ctx, fmt.Errorf("%w: %v", ErrLocalAttachScope, err))
	}
	if err := run.fire(ctx, "after_registry"); err != nil {
		return nil, err
	}

	// 13. Registration: register the handle with the CLI owner, exactly once.
	if err := install.AttachCLIRoot(ctx, owner, batch); err != nil {
		return nil, run.release(ctx, fmt.Errorf("%w: %v", ErrLocalAttachBinding, err))
	}
	if err := run.fire(ctx, "after_register"); err != nil {
		return nil, err
	}

	// 14. Commit the in-process result; further attaches are idempotent.
	attached := &LocalAttachedRoot{
		Owner: owner, Root: root, Host: host, RunnerID: iRunner, Batch: batch, Scope: scope,
	}
	driver.attached[root] = attached
	return attached, nil
}

// localReleaseAttach is the best-effort compensation of one attach
// generation: child driver markers, ONLY this generation's park cursors, and
// the adoption claim handed back to the reserved PortableOwner by CAS. Node
// rows stay intact (tree untouched).
func localReleaseAttach(ctx context.Context, writer *sql.DB, hs *sessionhosts.HostStore, host, root string, epoch int64, children []string) {
	// Compensation must outlive the caller's cancellation, else a canceled ctx leaks the claim.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	for _, child := range children {
		_ = hs.ReleaseSessionDriver(ctx, child)
	}
	if writer == nil {
		return
	}
	_, _ = writer.ExecContext(ctx,
		"DELETE FROM batch_adopt_park_cursors WHERE root_id = ? AND epoch = ?", root, epoch)
	_, _ = writer.ExecContext(ctx,
		`UPDATE batch_adoptions SET claim_host_id = ?, dispatch_host_id = '', dispatch_epoch = 0, updated_at = ?
		WHERE root_id = ? AND epoch = ? AND claim_host_id = ? AND state = 'claimed'`,
		resume.PortableOwner, nowUnix(), root, epoch, host)
}

// localAttachPayload is one decoded stored task payload plus its node row.
type localAttachPayload struct {
	node    portable.NodeImage
	payload *batchexec.LeafPayload
}

// reconstructLocalResumeScope rebuilds the attach scope read-only from the
// stored state: no writes, no env/config/provider/credential reads, and a
// deterministic refusal before AttachLocalRoot commits anything.
func reconstructLocalResumeScope(ctx context.Context, writer *sql.DB, p BatchCLIParams, install *agent.BatchInstall, owner, root string) (LocalResumeScope, error) {
	scope := LocalResumeScope{
		Roles:        map[string]*coresession.RoleContract{},
		Requirements: map[string]*coresession.SessionExecutionRequirement{},
		AgentDepth:   map[string]int{},
	}
	img, err := portable.BuildImage(ctx, writer, owner, root)
	if errors.Is(err, portable.ErrImageAbsent) {
		return scope, ErrLocalAttachBinding
	}
	if err != nil {
		return scope, fmt.Errorf("%w: %v", ErrLocalAttachScope, err)
	}

	// Binding/scope auth: the stored profile must pin THIS process's local
	// operator and data directory.
	if !img.ProfileFound {
		return scope, ErrLocalAttachBinding
	}
	principal, perr := LocalOperatorPrincipalChecked()
	scopeKey, serr := durableScopeKey(DataDirectory(p))
	if perr != nil || serr != nil {
		return scope, ErrLocalAttachBinding
	}
	prof := img.Profile
	if resume.ValidateRootProfile(prof) != nil ||
		prof.ProfileVersion != resume.ProfileVersionV1 ||
		prof.EndpointKind != resume.ProfileEndpointInvokingProcess ||
		prof.PrincipalKind != resume.ProfilePrincipalHuman ||
		prof.PrincipalID != principal.ID ||
		prof.ScopeKey != scopeKey {
		return scope, ErrLocalAttachBinding
	}
	mode, err := resume.ReadRootMode(ctx, writer, root)
	if err != nil || mode != resume.ModeResumable {
		return scope, ErrLocalAttachBinding
	}
	scope.Profile = img.Profile
	scope.Owner = owner
	scope.Root = root

	// RootHost, transition precheck and parent map in ONE nodes pass.
	rootHosts := map[string]bool{}
	hasChildren := map[string]bool{}
	for _, n := range img.Nodes {
		if n.HostID != "" {
			rootHosts[n.HostID] = true
		}
		if n.State == "starting" || n.State == "cancelling" {
			return scope, ErrLocalAttachScope
		}
		if n.ParentID.Valid && n.ParentID.String != "" {
			hasChildren[n.ParentID.String] = true
		}
	}
	if len(rootHosts) != 1 {
		return scope, fmt.Errorf("%w: wrong binding", ErrLocalAttachBinding)
	}
	for host := range rootHosts {
		scope.RootHost = host
	}
	for _, c := range img.Controls {
		if c.Status == "pending" {
			return scope, ErrLocalAttachScope
		}
	}

	// Park ledger: latest row per node and per-(node, token) step counts.
	ledger, err := db.New(writer).ReadBatchParkImages(ctx, owner, root)
	if err != nil {
		return scope, ErrLocalAttachScope
	}
	latest := make(map[string]db.BatchParkImageRow, len(ledger))
	tokenSteps := make(map[[2]any]int64, len(ledger)) // keyed (nodeID, token)
	for _, r := range ledger {                        // ascending projection sequence: last wins.
		latest[r.NodeID] = r
		tokenSteps[[2]any{r.NodeID, r.Token}]++
	}

	// Decode every stored task payload.
	payloads := make([]localAttachPayload, 0, len(img.Nodes))
	for _, n := range img.Nodes {
		if n.Kind != "task" || !n.TaskPayload.Valid || n.TaskPayload.String == "" {
			continue
		}
		var leaf batchexec.LeafPayload
		if err := json.Unmarshal([]byte(n.TaskPayload.String), &leaf); err != nil {
			return scope, fmt.Errorf("%w: %v", ErrLocalAttachScope, err)
		}
		payloads = append(payloads, localAttachPayload{node: n, payload: &leaf})
	}

	// Live parked leaves: pending/running task leaves without children.
	// Latest question per node from img.Questions (max QuestionSeq).
	latestQuestion := make(map[string]portable.QuestionImage, len(img.Questions))
	for _, qu := range img.Questions {
		if cur, ok := latestQuestion[qu.NodeID]; !ok || qu.QuestionSeq > cur.QuestionSeq {
			latestQuestion[qu.NodeID] = qu
		}
	}
	for _, entry := range payloads {
		n := entry.node
		if n.State != "pending" && n.State != "running" || hasChildren[n.NodeID] {
			continue
		}
		r, ok := latest[n.NodeID]
		if !ok || r.Token <= 0 ||
			(r.State.Phase != "waiting_for_answer" && r.State.Phase != "answered") ||
			r.State.Charged || !r.State.Quiesced {
			return scope, ErrLocalAttachScope
		}
		qu, ok := latestQuestion[n.NodeID]
		if !ok || qu.ChildSessionID == "" || qu.ToolCallID == "" || qu.RouteRevision <= 0 ||
			qu.Token != r.Token ||
			(qu.Phase != "waiting_for_answer" && qu.Phase != "answered") {
			return scope, ErrLocalAttachScope
		}
		leaf, leafRegistry := entry.payload, entry.payload.RegistryID
		if leafRegistry == "" && leaf.Policy != nil {
			leafRegistry = leaf.Policy.RegistryID
		}
		if leafRegistry == "" {
			return scope, ErrLocalAttachScope
		}
		questionToken := max(qu.Token, int64(0))
		if questionToken == 0 {
			questionToken = r.Token
		}
		steps := max(tokenSteps[[2]any{n.NodeID, r.Token}], int64(1))
		scope.LiveLeaves = append(scope.LiveLeaves, LocalParkedLeaf{
			NodeID:         n.NodeID,
			LogicalToken:   r.Token,
			QuestionToken:  questionToken,
			QuestionSeq:    qu.QuestionSeq,
			ChildSessionID: qu.ChildSessionID,
			ToolCallID:     qu.ToolCallID,
			RouteRevision:  qu.RouteRevision,
			Depth:          1,
			Steps:          steps,
		})
		scope.RegistryLeaves = append(scope.RegistryLeaves, childagent.AdoptedLeaf{
			Owner:          owner,
			Root:           root,
			Node:           n.NodeID,
			QuestionToken:  questionToken,
			Seq:            qu.QuestionSeq,
			ChildSessionID: qu.ChildSessionID,
			RouteRevision:  qu.RouteRevision,
			ToolCallID:     qu.ToolCallID,
			Depth:          1,
		})
	}
	if len(scope.LiveLeaves) == 0 {
		return scope, ErrLocalAttachScope
	}

	// Child sessions: every distinct nonempty child the stored state names.
	childSet := map[string]bool{}
	addChild := func(s string) {
		if s != "" {
			childSet[s] = true
		}
	}
	for _, qu := range img.Questions {
		addChild(qu.ChildSessionID)
	}
	for _, j := range img.Joins {
		addChild(j.ChildSessionID)
	}
	for _, n := range img.Nodes {
		if n.ChildSessionID.Valid {
			addChild(n.ChildSessionID.String)
		}
	}
	for _, leaf := range scope.LiveLeaves {
		addChild(leaf.ChildSessionID)
	}
	for child := range childSet {
		scope.ChildSessions = append(scope.ChildSessions, child)
	}
	sort.Strings(scope.ChildSessions)

	// Role contracts: the stored payload contracts must match the live
	// owner/root/child session contracts exactly.
	if err := validateLocalAttachRoles(ctx, p, owner, &scope, payloads); err != nil {
		return scope, err
	}

	// Registry identities: every task payload carries exactly one.
	registrySet := map[string]bool{}
	for _, entry := range payloads {
		leaf, policy := entry.payload, (*batchexec.PolicyContext)(nil)
		if entry.payload.Policy != nil {
			policy = entry.payload.Policy
		}
		top, pid := leaf.RegistryID, policy.RegistryID
		if top != "" && pid != "" && top != pid {
			return scope, ErrLocalAttachScope
		}
		if top != "" {
			registrySet[top] = true
		} else if pid != "" {
			registrySet[pid] = true
		}
	}
	for id := range registrySet {
		scope.RegistryIDs = append(scope.RegistryIDs, id)
	}
	sort.Strings(scope.RegistryIDs)

	// Disk requirements and the provider requirement fence.
	if err := collectLocalAttachRequirements(ctx, p, install, owner, &scope, payloads); err != nil {
		return scope, err
	}

	// Parent return points: joins without a delivery receipt, in image order.
	for _, j := range img.Joins {
		if j.ReceiptMessageID == "" {
			scope.ParentReturns = append(scope.ParentReturns, resume.JoinKey{
				OwnerSessionID:     j.OwnerSessionID,
				AssistantMessageID: j.AssistantMessageID,
				ToolCallID:         j.ToolCallID,
				CallPosition:       j.CallPosition,
			})
		}
	}

	// Remaining ask quotas.
	q := db.New(writer)
	countRoot, err := q.CountBatchQuestionsForRoot(ctx, root)
	if err != nil {
		return scope, ErrLocalAttachScope
	}
	scope.RemainingRootAsks = max(int(resume.MaxAsksPerRoot)-int(countRoot), 0)
	openOwner, err := q.CountOpenBatchQuestionsForOwner(ctx, owner)
	if err != nil {
		return scope, ErrLocalAttachScope
	}
	scope.RemainingOwnerAsks = max(int(resume.MaxOpenAsksPerOwner)-int(openOwner), 0)

	// Persisted agent depth: only rows that exist are recorded.
	sessions := []string{owner}
	sessions = append(sessions, scope.ChildSessions...)
	for _, sid := range sessions {
		var depth int
		err := writer.QueryRowContext(ctx,
			"SELECT remaining_depth FROM session_agent_depth WHERE session_id = ?", sid).Scan(&depth)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return scope, ErrLocalAttachScope
		}
		scope.AgentDepth[sid] = depth
	}

	return scope, nil
}

// validateLocalAttachRoles compares every stored payload role contract
// against the live session contracts (owner, root, child) and records the
// winning contract per node in scope.Roles.
func validateLocalAttachRoles(ctx context.Context, p BatchCLIParams, owner string, scope *LocalResumeScope, payloads []localAttachPayload) error {
	var sessions coresession.Service
	if p.Sessions != nil {
		sessions = p.Sessions()
	}
	roleSessions, _ := sessions.(coresession.SessionRoleContractStore)
	rootRoleStore, _ := sessions.(coresession.SessionRootRoleContractStore)

	sessionContract := func(sid string) (*coresession.RoleContract, error) {
		if roleSessions == nil {
			return nil, nil
		}
		c, found, err := roleSessions.GetSessionRoleContract(ctx, sid)
		if err != nil {
			return nil, ErrLocalAttachRoleChanged
		}
		if found && c != nil {
			return c, nil
		}
		return nil, nil
	}
	ownerContract, err := sessionContract(owner)
	if err != nil {
		return err
	}
	rootContract := (*coresession.RoleContract)(nil)
	if rootRoleStore != nil {
		_, c, found, rerr := rootRoleStore.GetRootRoleContract(ctx, owner)
		if rerr != nil {
			return ErrLocalAttachRoleChanged
		}
		if found && c != nil {
			rootContract = c
		}
	}
	childContracts := map[string]*coresession.RoleContract{}
	childContract := func(sid string) (*coresession.RoleContract, bool, error) {
		if sid == "" {
			return nil, false, nil
		}
		if c, ok := childContracts[sid]; ok {
			return c, c != nil, nil
		}
		c, err := sessionContract(sid)
		if err != nil {
			return nil, false, err
		}
		childContracts[sid] = c
		return c, c != nil, nil
	}
	// compare validates a stored contract and fences it against the live
	// owner and root contracts.
	compare := func(pc *coresession.RoleContract) error {
		if err := pc.Validate(); err != nil {
			return ErrLocalAttachRoleChanged
		}
		if ownerContract != nil && !ownerContract.Equal(pc) {
			return ErrLocalAttachRoleChanged
		}
		if rootContract != nil && !rootContract.Equal(pc) {
			return ErrLocalAttachRoleChanged
		}
		return nil
	}

	for _, entry := range payloads {
		leaf := entry.payload
		if leaf.Policy != nil && leaf.Policy.RoleContract != nil {
			if cerr := compare(leaf.Policy.RoleContract); cerr != nil {
				return cerr
			}
			scope.Roles[entry.node.NodeID] = leaf.Policy.RoleContract.Clone()
		}
		if leaf.SelectedRoleContract != nil {
			sc := leaf.SelectedRoleContract
			if cerr := compare(sc); cerr != nil {
				return cerr
			}
			if entry.node.ChildSessionID.Valid {
				cc, ok, cerr := childContract(entry.node.ChildSessionID.String)
				if cerr != nil {
					return cerr
				}
				if ok && !cc.Equal(sc) {
					return ErrLocalAttachRoleChanged
				}
			}
			// A selection, when present, wins the recorded contract.
			scope.Roles[entry.node.NodeID] = sc.Clone()
		}
	}
	return nil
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
