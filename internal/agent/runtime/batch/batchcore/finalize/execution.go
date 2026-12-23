package finalize

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst/gate"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	sessionfacade "github.com/PHPCraftdream/rush/internal/session"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// FinalizationExecution belongs to one logical call, not its inherited
// children.
type FinalizationExecution struct {
	SessionID string
	LogicalID string
	Gate      *gate.Gate
	Read      func(context.Context) (gate.Facts, error)
	// Scope is the durable record candidates are persisted against; without
	// it a candidate cannot be persisted and the step fails closed.
	Scope FinalizationPublicationScope
	// ScopeFacts is the durable scope-facts reader TrySeal consults; without
	// it the seal refuses (fail-closed) until a later slice installs the
	// reader.
	ScopeFacts session.AgentFinalizationScopeReader
}

type finalizationExecutionContextKey struct{}

// WithFinalizationExecution installs the execution in ctx.
func WithFinalizationExecution(ctx context.Context, execution *FinalizationExecution) (context.Context, error) {
	if execution == nil || execution.SessionID == "" || execution.LogicalID == "" || execution.Gate == nil || execution.Gate.Epoch() == 0 {
		return nil, gate.ErrFinalizationFactsUnavailable
	}
	return context.WithValue(ctx, finalizationExecutionContextKey{}, execution), nil
}

// FinalizationExecutionFor returns the execution installed for exactly this
// session/logical-call pair.
func FinalizationExecutionFor(ctx context.Context, call agentcall.SessionAgentCall) *FinalizationExecution {
	if ctx == nil {
		return nil
	}
	execution, _ := ctx.Value(finalizationExecutionContextKey{}).(*FinalizationExecution)
	if execution == nil || execution.SessionID != call.SessionID || execution.LogicalID != call.LogicalCallID {
		return nil
	}
	return execution
}

// IsFinalizationCandidate reports an unfinished provisional footer.
func IsFinalizationCandidate(m message.Message) bool {
	finish := m.FinishPart()
	return finish != nil && finish.Partial && finish.FinalizationKey != ""
}

// FinalizationLogicalIdentity reads an already trusted capability, never a
// payload declaration. It does not bind a scope or change an existing call ID.
func FinalizationLogicalIdentity(snapshot session.AgentFinalizationContext, sessionID, logicalID string) (string, error) {
	requirement := snapshot.Requirement()
	if requirement == nil {
		return logicalID, nil
	}
	for _, identity := range requirement.Authorities {
		if identity.SessionID != sessionID {
			continue
		}
		if logicalID != "" && logicalID != identity.LogicalCallID {
			return "", session.ErrAgentFinalizationChanged
		}
		return identity.LogicalCallID, nil
	}
	return logicalID, nil
}

// finalizationRecordPhaseActive reports whether a durable record phase still
// allows recovery work. The active phases mirror the frozen fencing SQL.
func finalizationRecordPhaseActive(phase string) bool {
	switch phase {
	case "executing", "waiting_work", "composing":
		return true
	default:
		return false
	}
}

// NewFinalizationRecoverScopeHook builds the start/restart RecoverScope hook.
func NewFinalizationRecoverScopeHook(messages message.Service) func(context.Context, *FinalizationExecution) (session.AgentFinalizationRecovery, error) {
	return func(ctx context.Context, execution *FinalizationExecution) (session.AgentFinalizationRecovery, error) {
		if err := ctx.Err(); err != nil {
			return session.AgentFinalizationNoCandidate, err
		}
		if execution == nil || execution.Gate == nil || execution.Scope.Store == nil {
			return session.AgentFinalizationNoCandidate, gate.ErrFinalizationFactsUnavailable
		}
		scope, messages, release, err := execution.Scope.on(ctx, messages)
		if err != nil {
			return session.AgentFinalizationNoCandidate, err
		}
		defer release()
		record, err := scope.Store.Snapshot(ctx, scope.Identity)
		if err != nil {
			return session.AgentFinalizationNoCandidate, err
		}
		if !finalizationRecordPhaseActive(record.Phase) {
			execution.Gate.ResumeCandidateSerial(uint64(record.CandidateSerial))
			return session.AgentFinalizationNoCandidate, nil
		}
		return recoverFinalizationCandidate(ctx, messages, scope, execution.Gate)
	}
}

// FinalizationRecordPort is the child-owned narrow port over the durable
// finalization record store plus the pending-child-question notice read and
// the raw scope transaction (5 members). The production adapter wraps the
// service store, the session notice store and the wiring connection; tests
// install fakes.
type FinalizationRecordPort interface {
	Snapshot(ctx context.Context, identity session.AgentFinalizationIdentity) (session.AgentFinalizationRecord, error)
	RetireStaleActive(ctx context.Context, sessionID, keepLogicalCallID string) (int, error)
	RetireCancelledLogical(ctx context.Context, sessionID, logicalCallID string) (int, error)
	// PendingChildQuestions counts the owner's still-pending child questions;
	// ReadFacts only needs the count, so the port stays narrow.
	PendingChildQuestions(ctx context.Context, owner string) (int, error)
	BeginTx(ctx context.Context) (*sql.Tx, error)
}

// FinalizationScopeFactsPort is the child-owned narrow port that binds the
// composite scope-facts reader to one owner session (1 member). The
// agent-root adapter implements it over the assembled descendants, queued,
// physical-holds and debt facts sources.
type FinalizationScopeFactsPort interface {
	ScopeFacts(ownerSessionID string) session.AgentFinalizationScopeReader
}

// FinalizationTurnPort is the child-owned narrow port for the FinalizeTurn
// policy (2 members): the agent-root turn adapter reports whether the turn
// carries an execution and runs the agent-owned wait/compose/seal hook.
type FinalizationTurnPort interface {
	HasExecution() bool
	Finalize(ctx context.Context) error
}

// FinalizationComponentDeps carries what the composition root owns and the
// component needs. BindScope nil keeps the component inert (no hooks), which
// is the test-assembly shape; a non-nil BindScope installs the full hook set
// or fails closed.
type FinalizationComponentDeps struct {
	Conn        *sql.DB
	Messages    message.Service
	NoticeStore *sessionfacade.SessionNoticeStore
	DataDir     string
	// Authorities is the process-wide owner-to-authority registry; optional
	// for direct assembly, required by the agent-root bind.
	Authorities *FinalizationAuthorityRegistry
	ResultGate  session.FinalizationTerminalGate
	// Database leases the tree database of a session, a nil writer meaning
	// Conn; nil keeps everything on Conn.
	Database FinalizationDatabase
	// BindScope is the agent-root hook that resolves the live session agent
	// at driver-start time; nil keeps every hook unset (inert component).
	BindScope func(context.Context, agentcall.SessionAgentCall) error
	// Record defaults to the production adapter over Conn+NoticeStore.
	Record FinalizationRecordPort
	// ScopeFacts defaults to the child-side host-driver assembly; production
	// installs the agent-root adapter that owns the install-time holds.
	ScopeFacts FinalizationScopeFactsPort
	Poll       time.Duration
}

// FinalizationComponent is the child-owned finalization wiring component:
// durable stores, the scope/read-facts ports, the cancellation registry and
// the driver execution plus finalize-turn/cancel policy. It holds no
// reference to any agent-root type; the root keeps only thin adapters.
type FinalizationComponent struct {
	conn        *sql.DB
	database    FinalizationDatabase
	store       *session.AgentFinalizationStore
	messages    message.Service
	noticeStore *sessionfacade.SessionNoticeStore
	dataDir     string
	// resultGate is owned by the app-side batch gate; the component only
	// carries it and never reads it.
	resultGate   session.FinalizationTerminalGate
	record       FinalizationRecordPort
	scopeFacts   FinalizationScopeFactsPort
	settler      sessionfacade.AgentFinalizationDebtSettler
	cancel       *FinalizationCancelRegistry
	authorities  *FinalizationAuthorityRegistry
	poll         time.Duration
	bindScope    func(context.Context, agentcall.SessionAgentCall) error
	recoverScope func(context.Context, *FinalizationExecution) (session.AgentFinalizationRecovery, error)
	onCancel     func(sessionID string)
	finalizeTurn func(context.Context, FinalizationTurnPort) error
}

// finalizationRecordAdapter is the production FinalizationRecordPort over the
// durable store, the notice store and the wiring connection.
type finalizationRecordAdapter struct {
	conn    *sql.DB
	store   *session.AgentFinalizationStore
	notices *sessionfacade.SessionNoticeStore
}

func (a *finalizationRecordAdapter) Snapshot(ctx context.Context, identity session.AgentFinalizationIdentity) (session.AgentFinalizationRecord, error) {
	return a.store.Snapshot(ctx, identity)
}

func (a *finalizationRecordAdapter) RetireStaleActive(ctx context.Context, sessionID, keepLogicalCallID string) (int, error) {
	return a.store.RetireStaleActive(ctx, sessionID, keepLogicalCallID)
}

func (a *finalizationRecordAdapter) RetireCancelledLogical(ctx context.Context, sessionID, logicalCallID string) (int, error) {
	return a.store.RetireCancelledLogical(ctx, sessionID, logicalCallID)
}

func (a *finalizationRecordAdapter) PendingChildQuestions(ctx context.Context, owner string) (int, error) {
	questions, err := a.notices.PendingChildQuestions(ctx, owner)
	return len(questions), err
}

func (a *finalizationRecordAdapter) BeginTx(ctx context.Context) (*sql.Tx, error) {
	return a.conn.BeginTx(ctx, nil)
}

// finalizationDefaultScopeFacts is the child-side default scope-facts
// assembly: the host-driver holds source plus the standard readers.
type finalizationDefaultScopeFacts struct {
	descendants sessionfacade.FinalizationDescendantsFacts
	queued      sessionfacade.FinalizationQueuedCallsFacts
	holds       sessionfacade.FinalizationPhysicalHoldsFacts
	debt        sessionfacade.FinalizationReactionDebtFacts
}

func (a *finalizationDefaultScopeFacts) ScopeFacts(ownerSessionID string) session.AgentFinalizationScopeReader {
	return sessionfacade.NewAgentFinalizationScopeReader(ownerSessionID, a.descendants, a.queued, a.holds, a.debt)
}

// NewFinalizationComponent assembles the component. A partially installable
// configuration fails closed instead of running with missing collaborators.
func NewFinalizationComponent(deps FinalizationComponentDeps) (*FinalizationComponent, error) {
	var missing []string
	if deps.Conn == nil {
		missing = append(missing, "conn")
	}
	if deps.Messages == nil {
		missing = append(missing, "messages")
	}
	if deps.NoticeStore == nil {
		missing = append(missing, "notice store")
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("finalization wiring: missing collaborators: %s",
			fmt.Sprint(missing))
	}
	record := deps.Record
	if record == nil {
		record = &finalizationRecordAdapter{
			conn:    deps.Conn,
			store:   session.NewAgentFinalizationStore(deps.Conn),
			notices: deps.NoticeStore,
		}
	}
	scopeFacts := deps.ScopeFacts
	if scopeFacts == nil {
		// Without an installed scope port the hold facts degrade to the host
		// driver facts, which report zero holds for batch roots.
		scopeFacts = &finalizationDefaultScopeFacts{
			descendants: sessionfacade.NewFinalizationDescendantsReader(),
			queued:      sessionfacade.NewFinalizationQueuedCallsFacts(),
			holds:       sessionfacade.NewFinalizationHostDriverHoldsFacts(deps.DataDir),
			debt:        sessionfacade.NewFinalizationDebtStore(deps.Conn),
		}
	}
	c := &FinalizationComponent{
		conn:        deps.Conn,
		database:    deps.Database,
		store:       session.NewAgentFinalizationStore(deps.Conn),
		messages:    deps.Messages,
		noticeStore: deps.NoticeStore,
		dataDir:     deps.DataDir,
		resultGate:  deps.ResultGate,
		record:      record,
		scopeFacts:  scopeFacts,
		settler:     sessionfacade.NewFinalizationDebtStore(deps.Conn),
		cancel:      NewFinalizationCancelRegistry(),
		authorities: deps.Authorities,
		poll:        deps.Poll,
	}
	if c.poll <= 0 {
		// The wait loop re-reads durable facts at this cadence; changes made
		// by the batch runner never signal the in-process gate. The 5-minute
		// supervision window is far too coarse for a parent waiting on a child.
		c.poll = DefaultFinalizationPollInterval
	}
	if deps.BindScope != nil {
		c.bindScope = deps.BindScope
		c.recoverScope = NewFinalizationRecoverScopeHook(deps.Messages)
		c.onCancel = NewFinalizationOnCancelHook(c.cancel)
		c.finalizeTurn = finalizationRunFinalizeTurn
		if err := c.ValidateHooks(); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// finalizationRunFinalizeTurn is the installed FinalizeTurn policy: it
// delegates to the turn adapter, which runs the agent-owned wait loop.
func finalizationRunFinalizeTurn(ctx context.Context, turn FinalizationTurnPort) error {
	return turn.Finalize(ctx)
}

// ValidateHooks accepts the fully empty (inert) and the fully installed hook
// set, and refuses a partially filled set by naming the unset hooks.
func (c *FinalizationComponent) ValidateHooks() error {
	var unset []string
	if c.bindScope == nil {
		unset = append(unset, "BindScope")
	}
	if c.recoverScope == nil {
		unset = append(unset, "RecoverScope")
	}
	if c.finalizeTurn == nil {
		unset = append(unset, "FinalizeTurn")
	}
	if c.onCancel == nil {
		unset = append(unset, "OnCancel")
	}
	if len(unset) == 0 || len(unset) == 4 {
		return nil
	}
	return fmt.Errorf("%w: unset hooks: %s", errFinalizationHooksIncomplete, joinHookNames(unset))
}

func joinHookNames(names []string) string {
	out := ""
	for i, name := range names {
		if i > 0 {
			out += ", "
		}
		out += name
	}
	return out
}

// errFinalizationHooksIncomplete marks the installation of a partially filled
// hooks set, which is refused instead of silently running with missing steps.
var errFinalizationHooksIncomplete = fmt.Errorf("finalization driver hooks incomplete")

// FinalizationHooksIncompleteError exposes the canonical finalization hooks
// sentinel so other packages (e.g. the agent root) can wrap or compare against
// it via errors.Is without the child package exporting a mutable var.
func FinalizationHooksIncompleteError() error {
	return errFinalizationHooksIncomplete
}

// BindScopeHook returns the installed driver-start bind hook (nil when inert).
func (c *FinalizationComponent) BindScopeHook() func(context.Context, agentcall.SessionAgentCall) error {
	if c == nil {
		return nil
	}
	return c.bindScope
}

// SetBindScopeHook replaces the bind hook (test seam; production installs it
// once at assembly).
func (c *FinalizationComponent) SetBindScopeHook(hook func(context.Context, agentcall.SessionAgentCall) error) {
	if c == nil {
		return
	}
	c.bindScope = hook
}

// RecoverScopeHook returns the installed recovery hook (nil when inert).
func (c *FinalizationComponent) RecoverScopeHook() func(context.Context, *FinalizationExecution) (session.AgentFinalizationRecovery, error) {
	if c == nil {
		return nil
	}
	return c.recoverScope
}

// FinalizeTurnHook returns the installed finalize-turn policy (nil when
// inert).
func (c *FinalizationComponent) FinalizeTurnHook() func(context.Context, FinalizationTurnPort) error {
	if c == nil {
		return nil
	}
	return c.finalizeTurn
}

// CancelSession runs the cancellation entry for one owner session (silent
// when inert).
func (c *FinalizationComponent) CancelSession(sessionID string) {
	if c == nil || c.onCancel == nil {
		return
	}
	c.onCancel(sessionID)
}

// Store returns the durable finalization record store.
func (c *FinalizationComponent) Store() *session.AgentFinalizationStore {
	if c == nil {
		return nil
	}
	return c.store
}

// Conn returns the wiring database connection.
func (c *FinalizationComponent) Conn() *sql.DB {
	if c == nil {
		return nil
	}
	return c.conn
}

// NoticeStore returns the session notice store.
func (c *FinalizationComponent) NoticeStore() *sessionfacade.SessionNoticeStore {
	if c == nil {
		return nil
	}
	return c.noticeStore
}

// Settler returns the reaction-debt settler.
func (c *FinalizationComponent) Settler() sessionfacade.AgentFinalizationDebtSettler {
	if c == nil {
		return nil
	}
	if c.database != nil {
		return routedDebtSettler{c}
	}
	return c.settler
}

// ScopeFactsPort returns the installed scope-facts port.
func (c *FinalizationComponent) ScopeFactsPort() FinalizationScopeFactsPort {
	if c == nil {
		return nil
	}
	return c.scopeFacts
}

// Poll returns the durable-facts re-read cadence.
func (c *FinalizationComponent) Poll() time.Duration {
	if c == nil {
		return 0
	}
	return c.poll
}

// Cancel returns the cancellation registry.
func (c *FinalizationComponent) Cancel() *FinalizationCancelRegistry {
	if c == nil {
		return nil
	}
	return c.cancel
}

// Authorities returns the process-wide authority registry.
func (c *FinalizationComponent) Authorities() *FinalizationAuthorityRegistry {
	if c == nil {
		return nil
	}
	return c.authorities
}

// SetAuthorities replaces the authority registry (test seam; production
// installs it once at assembly).
func (c *FinalizationComponent) SetAuthorities(registry *FinalizationAuthorityRegistry) {
	if c == nil {
		return
	}
	c.authorities = registry
}

// RetireStaleActive retires every active record of the session except the
// given logical call, through the record port.
func (c *FinalizationComponent) RetireStaleActive(ctx context.Context, sessionID, keepLogicalCallID string) (int, error) {
	if c == nil || c.record == nil {
		return 0, gate.ErrFinalizationFactsUnavailable
	}
	records, release, err := c.records(ctx, sessionID)
	if err != nil {
		return 0, err
	}
	defer release()
	return records.RetireStaleActive(ctx, sessionID, keepLogicalCallID)
}

// RetireCancelledLogical retires exactly one logical call's active record as
// cancelled, through the record port.
func (c *FinalizationComponent) RetireCancelledLogical(ctx context.Context, sessionID, logicalCallID string) (int, error) {
	if c == nil || c.record == nil {
		return 0, gate.ErrFinalizationFactsUnavailable
	}
	records, release, err := c.records(ctx, sessionID)
	if err != nil {
		return 0, err
	}
	defer release()
	return records.RetireCancelledLogical(ctx, sessionID, logicalCallID)
}

// ReadFacts is the production adapter from durable facts to the in-process
// gate.Facts snapshot. The database runs with a single open connection, so
// the reads below are strictly sequential and no read runs outside a
// transaction while one is open.
func (c *FinalizationComponent) ReadFacts(ctx context.Context, identity session.AgentFinalizationIdentity) (gate.Facts, error) {
	if c == nil || c.record == nil || c.scopeFacts == nil {
		return gate.Facts{}, gate.ErrFinalizationFactsUnavailable
	}
	if err := ctx.Err(); err != nil {
		return gate.Facts{}, err
	}
	if identity.SessionID == "" || identity.LogicalCallID == "" || identity.Generation <= 0 {
		return gate.Facts{}, gate.ErrFinalizationFactsUnavailable
	}
	records, release, err := c.records(ctx, identity.SessionID)
	if err != nil {
		return gate.Facts{}, fmt.Errorf("finalization facts: database: %w", err)
	}
	defer release()
	questions, err := records.PendingChildQuestions(ctx, identity.SessionID)
	if err != nil {
		return gate.Facts{}, fmt.Errorf("finalization facts: pending child questions: %w", err)
	}
	record, err := records.Snapshot(ctx, identity)
	if err != nil {
		return gate.Facts{}, fmt.Errorf("finalization facts: durable snapshot: %w", err)
	}
	tx, err := records.BeginTx(ctx)
	if err != nil {
		return gate.Facts{}, fmt.Errorf("finalization facts: begin scope transaction: %w", err)
	}
	facts, scopeErr := c.scopeFacts.ScopeFacts(identity.SessionID).FinalizationSealScopeFacts(ctx, tx)
	if rollbackErr := tx.Rollback(); rollbackErr != nil && scopeErr == nil {
		scopeErr = fmt.Errorf("finalization facts: rollback scope transaction: %w", rollbackErr)
	}
	if scopeErr != nil {
		return gate.Facts{}, fmt.Errorf("finalization facts: scope facts: %w", scopeErr)
	}
	if !facts.Complete {
		// Fail closed: incomplete facts must never look quiet.
		return gate.Facts{}, fmt.Errorf("%w: finalization scope facts incomplete",
			gate.ErrFinalizationFactsUnavailable)
	}
	return gate.Facts{
		DurableRevision: uint64(record.Revision),
		Complete:        true,
		Own:             int(record.OpenTickets),
		Descendants:     facts.ActiveDescendants,
		PhysicalHolds:   facts.PhysicalHolds,
		Debt:            facts.ReactionDebt,
		QueuedCalls:     facts.QueuedCalls,
		HeldQuestion:    questions > 0,
		Cancelled:       record.Cancelled,
	}, nil
}

// NewExecution builds the per-call execution when the call owns a
// finalization authority of its own. Calls without a requirement, or
// descendants that only inherit a foreign authority, get no execution and
// stay inert.
func (c *FinalizationComponent) NewExecution(call agentcall.SessionAgentCall) (*FinalizationExecution, error) {
	if c == nil {
		return nil, nil
	}
	requirement := call.FinalizationAuthorities.Requirement()
	if requirement == nil {
		return nil, nil
	}
	var identity session.AgentFinalizationIdentity
	found := false
	for _, candidate := range requirement.Authorities {
		if candidate.SessionID == call.SessionID {
			identity = candidate
			found = true
			break
		}
	}
	if !found {
		return nil, nil
	}
	execution := &FinalizationExecution{
		SessionID:  identity.SessionID,
		LogicalID:  identity.LogicalCallID,
		Gate:       gate.New(uint64(identity.Generation)),
		Scope:      FinalizationPublicationScope{Store: c.store, Identity: identity, Database: c.database},
		ScopeFacts: c.scopeFacts.ScopeFacts(identity.SessionID),
	}
	execution.Read = func(ctx context.Context) (gate.Facts, error) {
		return c.ReadFacts(ctx, identity)
	}
	return execution, nil
}

// StartExecution is the driver entry from Run: it binds the scope, builds
// the execution, recovers a persisted candidate, and registers cancellation.
// A nil component and an inert one (no bind hook installed) are the flag-off
// no-op.
func (c *FinalizationComponent) StartExecution(ctx context.Context, call agentcall.SessionAgentCall) (context.Context, func(), error) {
	if c == nil || c.bindScope == nil {
		return ctx, func() {}, nil
	}
	if err := c.bindScope(ctx, call); err != nil {
		return nil, nil, err
	}
	execution, err := c.NewExecution(call)
	if err != nil {
		return nil, nil, err
	}
	if execution == nil {
		return ctx, func() {}, nil
	}
	execCtx, err := WithFinalizationExecution(ctx, execution)
	if err != nil {
		return nil, nil, err
	}
	if c.recoverScope != nil {
		recovery, err := c.recoverScope(execCtx, execution)
		if err != nil {
			return nil, nil, err
		}
		// The verdict itself is informational here; adopt/fail side effects
		// already happened inside the hook.
		slog.Debug("Finalization recovery verdict",
			"session_id", execution.SessionID,
			"logical_call_id", execution.LogicalID,
			"recovery", uint8(recovery),
		)
	}
	c.cancel.Register(execution)
	return execCtx, func() { c.cancel.Unregister(execution) }, nil
}

// FinalizeTurn is the driver exit policy from runTurn. A turn without an
// execution takes the legacy queue/drain/replacement path.
func (c *FinalizationComponent) FinalizeTurn(ctx context.Context, turn FinalizationTurnPort) error {
	if c == nil || turn == nil || !turn.HasExecution() || c.finalizeTurn == nil {
		return nil
	}
	return c.finalizeTurn(ctx, turn)
}
