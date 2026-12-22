package state

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	core "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// RunRequest identifies one incarnation attempt of the leaf.
type RunRequest[Policy, Ingress any] struct {
	NodeID     jobbatch.ID
	Token      uint64
	SessionID  string
	ToolCallID string
	Input      json.RawMessage
	// R11F (M3): the invocation's pinned registry identity (leaf resolution
	// through the ingress) and enclosing message id (child-session creation).
	RegistryID           string
	MessageID            string
	DiskBindingID        string
	Policy               Policy
	SelectedRoleContract *core.RoleContract
	pctHandoff           *toolwrap.PctDelegationHandoff // pct: owned by the executor through confirmed disposal.
	CallCredentials      bool
	// QuestionRoute is carried verbatim from the durable payload; false
	// means the incarnation must never hold or publish questions.
	QuestionRoute bool
	AgentDepth    int
	// Deadline is the leaf timeout's end (Launch.Deadline); zero without one.
	Deadline time.Time
	// ExportID is the answer_id of a leaf declaring exports_answer.
	ExportID string
	// R11F round-2 (P1-3): the RECORDED tool name of the delegation leaf.
	// Dispatch resolves the pinned leaf by this name and names the call
	// with it, so an "agentic_fetch" payload reaches its OWN leaf, never
	// the "agent" leaf. Empty fails closed in the driver.
	Tool            string
	ChildSessionID  string
	NoChildSelected bool
	// R12-H2 P1-4: the App-owned ingress carried in the leaf env, so the
	// driver resolves the pinned leaf through THIS invocation's authority —
	// never the process-global binding. Nil keeps the driver's flag-off
	// fallback (tests), except on the provider path where it fails closed.
	Ingress Ingress
	// RA2b round 2 (task #378): the resumed-Start overlay. Same durable
	// task payload, NEW admission identity (Launch.Token); when
	// ResumeChildSessionID is non-empty the driver continues the EXISTING
	// child session from its validated stored tool tail — the answer bytes
	// were committed into the child history by the C transaction before
	// launch (no user row is added; see SubAgentParams).
	ResumeChildSessionID      string
	BatchToolTailContinuation bool
}

// SetHandoff records the executor-owned captured handoff.
func (r *RunRequest[P, I]) SetHandoff(h *toolwrap.PctDelegationHandoff) { r.pctHandoff = h }

// Handoff returns the captured handoff without transferring ownership.
func (r RunRequest[P, I]) Handoff() *toolwrap.PctDelegationHandoff { return r.pctHandoff }

// RunFactory launches the turn loop for one incarnation.
type RunFactory[Request any] interface {
	StartAgentTurn(context.Context, Request, childagent.Host) (childagent.Turn, error)
}

// QuestionResolver closes durable notices after an answer or cancellation.
type QuestionResolver interface {
	ResolveChildQuestions(ctx context.Context, owner, node, child string, token, sequence int64) error
}

// DescendantReader reports liveness and whether the read was complete.
// An incomplete read keeps the scope open.
type DescendantReader[Request any] interface {
	DescendantsLive(ctx context.Context, req Request) (live bool, complete bool)
}

// ChildBinder durably links a child before it can run.
type ChildBinder = func(ctx context.Context, owner, root, node string, token uint64, child string) error

// Deps contains the injected ports for an agent incarnation.
type Deps[Request any] struct {
	Runs        RunFactory[Request]
	Descendants DescendantReader[Request]
	// Zero means a single read after the turn ends.
	Poll              time.Duration
	QuestionPublisher childagent.QuestionPublisher
	// Nil keeps published notices pending (test and flag-off installs).
	QuestionResolver QuestionResolver
	// Commit-hook identity for the injected Bind closure.
	Host, RunnerID string
	// Nil updates only the in-memory request.
	Bind ChildBinder
	// Nil disables completion-reaction gating and final-outcome refresh.
	ChildFacts BatchChildReactionFacts
	// Nil (the production default) disables durable park asks: depth-1
	// asks keep the legacy held-question path (CHILD RA2a).
	Park childagent.ParkPort
	// Per-call injected retry wait for the bounded park retries (P ack, Y
	// ack, durable resolution); nil selects the default context-aware
	// timer (CHILD RA2a round 4).
	ParkRetryWait childagent.ParkRetryWait
	// RA2b round 2 (task #378): the resumed-Start continuation registry
	// value. Nil (the production default) keeps the whole branch dormant;
	// it is consulted ONLY when Park is also non-nil, so a registry without
	// a park port never fires and every nil-Park path stays byte-identical.
	ParkRegistry *childagent.ResumeRegistry
	// ConsumeChildAnswer is the exact-frame C transaction port
	// (sessionbatch.BatchConsumeChildAnswer shape); injected with the
	// install's store and message service. Nil fails the resumed branch
	// closed before any provider call.
	ConsumeChildAnswer func(ctx context.Context, owner, childSessionID string, ref resume.QuestionRef, routeRev int64, params message.CreateMessageParams) (message.Message, bool, error)
	// ValidateResumeAuthority rechecks frozen continuation bindings against
	// current policy before C. Nil refuses durable continuation rather than
	// falling back to invocation defaults.
	ValidateResumeAuthority func(context.Context, Request, *childagent.ResumeEntry) error
	// PORT-A (task #480): the attached park-resume profile flag and its real
	// route revision. Dormant defaults (false / 0) keep every path
	// byte-identical; when attached, depth-1 asks stamp ParkRouteRevision
	// (never the constant 1). The endpoint is a composition gate only in
	// this increment — checked at install time, not forwarded here.
	ParkResumeAttached bool
	ParkRouteRevision  int64
	// ParkPrincipal is who answers depth-1 park asks; zero keeps the owner session.
	ParkPrincipal resume.RoutePrincipal
	// ParkOwner names the owners whose leaves park; every other ask keeps the
	// live hold. Nil parks every owner.
	ParkOwner func(ctx context.Context, owner string) bool
	// ReadParkAnswer and ReadParkImages serve the drive run once a park is
	// acknowledged; nil skips it.
	ReadParkAnswer func(context.Context, resume.QuestionRef) (db.BatchAnswer, bool, error)
	ReadParkImages func(ctx context.Context, owner, root string) ([]db.BatchParkImageRow, error)
}

// ConsumeResumedAnswer performs the exact-frame C transaction for one
// resumed attempt BEFORE its first provider call: exactly once per attempt,
// bounded-retried with the injected park wait, skipping the write when the
// consumed receipt is already latched. Exact C API semantics
// (sessionbatch.BatchConsumeChildAnswer): consumed=false means THIS call
// committed the fresh write+CAS; consumed=true means an exact replay
// returned the saved receipt identity and wrote nothing — BOTH outcomes
// leave a durable consumed receipt, so the latch is set on err==nil
// regardless of the bool, and the bool distinguishes only write-vs-replay.
// On exhaustion the hold is resolved through registry.FailStale and the
// caller fails the Start closed through the lease-owning wrapper — no
// stranded hold.
func ConsumeResumedAnswer(ctx context.Context, registry *childagent.ResumeRegistry, wait childagent.ParkRetryWait, consume func(ctx context.Context, owner, childSessionID string, ref resume.QuestionRef, routeRev int64, params message.CreateMessageParams) (message.Message, bool, error), entry *childagent.ResumeEntry, ref childagent.ResumeRef) error {
	return consumeResumedAnswer(ctx, registry, wait, consume, entry, ref)
}

// ConsumeResumedAnswerWithAuthority validates the frozen authority before the
// exact-frame C transaction. A refusal leaves the answered row unconsumed.
func ConsumeResumedAnswerWithAuthority[Request any](ctx context.Context, registry *childagent.ResumeRegistry, wait childagent.ParkRetryWait, consume func(ctx context.Context, owner, childSessionID string, ref resume.QuestionRef, routeRev int64, params message.CreateMessageParams) (message.Message, bool, error), entry *childagent.ResumeEntry, ref childagent.ResumeRef, request Request, validate func(context.Context, Request, *childagent.ResumeEntry) error) error {
	if validate == nil {
		return ErrResumeAuthorityUnavailable
	}
	if err := validate(ctx, request, entry); err != nil {
		return err
	}
	return consumeResumedAnswer(ctx, registry, wait, consume, entry, ref)
}

var ErrResumeAuthorityUnavailable = errors.New("batch park resume: authority validator unavailable")

func consumeResumedAnswer(ctx context.Context, registry *childagent.ResumeRegistry, wait childagent.ParkRetryWait, consume func(ctx context.Context, owner, childSessionID string, ref resume.QuestionRef, routeRev int64, params message.CreateMessageParams) (message.Message, bool, error), entry *childagent.ResumeEntry, ref childagent.ResumeRef) error {
	// Mutable entry state is read ONLY through the registry's locked
	// getters: the entry pointer escapes Resolve under the lock, so a raw
	// field read here could race MarkConsumed/Remove.
	if registry.Consumed(ref) {
		return nil // Consumed receipt: skip the write; never repeat.
	}
	if consume == nil {
		registry.FailStale(ref)
		return errors.New("batch park resume: consume transaction unavailable")
	}
	qref := resume.QuestionRef{
		RootID: entry.Root, NodeID: entry.Node,
		Token: entry.QuestionToken, Sequence: entry.Seq,
	}
	err := childagent.RetryBounded(ctx, wait, func() error {
		// consumed is inspected for the write-vs-replay distinction only;
		// both outcomes are terminal successes for the latch below.
		_, _, err := consume(ctx, entry.Owner, entry.ChildSessionID, qref, entry.RouteRevision, message.CreateMessageParams{Role: message.Tool})
		return err
	})
	if err != nil {
		registry.FailStale(ref)
		return fmt.Errorf("batch park resume: consume transaction failed: %w", err)
	}
	registry.MarkConsumed(ref)
	return nil
}

// ResumeCallInput rewrites the delegation call input so the resumed attempt
// continues the EXISTING child session (same durable task payload, the
// resume_session_id field added by the executor — never by the payload).
func ResumeCallInput(input json.RawMessage, childSessionID string) (string, error) {
	var fields map[string]json.RawMessage
	if len(input) > 0 {
		if err := json.Unmarshal(input, &fields); err != nil {
			return "", fmt.Errorf("batch park resume: payload input: %w", err)
		}
	}
	raw, err := json.Marshal(childSessionID)
	if err != nil {
		return "", err
	}
	fields["resume_session_id"] = raw
	out, err := json.Marshal(fields)
	if err != nil {
		return "", err
	}
	return string(out), nil
}

// SnapshotRequest copies the request header under the execution lock. Its
// borrowed fields retain their original identities.
func SnapshotRequest[Request any](mu *sync.Mutex, req *Request) Request {
	mu.Lock()
	defer mu.Unlock()
	return *req
}

// BindChildSession updates the request only after the durable write succeeds.
func BindChildSession[P, I any](ctx context.Context, mu *sync.Mutex, req *RunRequest[P, I], bind ChildBinder, root, node jobbatch.ID, id string) error {
	if bind != nil {
		if err := bind(ctx, req.SessionID, string(root), string(node), req.Token, id); err != nil {
			return fmt.Errorf("batch bind child session: %w", err)
		}
	}
	mu.Lock()
	req.ChildSessionID = id
	mu.Unlock()
	return nil
}

// MarkNoChildSelected records that the turn did not select a child.
func MarkNoChildSelected[P, I any](mu *sync.Mutex, req *RunRequest[P, I]) {
	mu.Lock()
	req.NoChildSelected = true
	mu.Unlock()
}

// ResolvePublishedQuestions closes the durable notices published for this incarnation after an answer or cancellation.
func ResolvePublishedQuestions[P, I any](ctx context.Context, resolver QuestionResolver, snapshot func() RunRequest[P, I], timeout time.Duration, sequence uint64) error {
	if resolver == nil {
		return nil
	}
	req := snapshot()
	if req.SessionID == "" || req.NodeID == "" || req.ChildSessionID == "" || req.Token == 0 || sequence == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	if err := resolver.ResolveChildQuestions(ctx, req.SessionID, string(req.NodeID), req.ChildSessionID, int64(req.Token), int64(sequence)); err != nil {
		slog.Warn("Batch question resolution failed", "node", string(req.NodeID), "err", err)
		return err
	}
	return nil
}

// Launch invokes the factory with panic containment. The caller supplies the
// engine-specific panic classification and the incarnation's host callbacks.
func Launch[Request any](ctx context.Context, runs RunFactory[Request], snapshot func() Request, host childagent.Host, panicError func(error) error) (turn childagent.Turn, err error) {
	defer func() {
		if r := recover(); r != nil {
			turn, err = nil, panicError(fmt.Errorf("%v", r))
		}
	}()
	return runs.StartAgentTurn(ctx, snapshot(), host)
}
