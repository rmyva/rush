package batchexec

// effect.go is the EFFECT lane driver half (joint plan #263 row 16, R-F): the
// registered-adapter registry, the per-launch operation gate that commits the
// dispatch intent BEFORE the family hands work to an external executor,
// persists the matching result BEFORE projecting it, applies a saved result
// without executing, and turns a dispatched-without-result operation into
// exactly ONE durable recovery decision instead of a second dispatch. The
// gate is dormant: LeafEnv.Effects is nil unless a host installs it.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/batchdispatch"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchmeta"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
)

// BuiltinAdapterVersion is the declared version of a built-in family adapter.
// A replay entitlement never comes from a family or tool name: only an
// entry registered in the AdapterRegistry can authorize a retry.
const BuiltinAdapterVersion = "1"

// CodeEffectUnknown is the start code of a blocked unknown-outcome operation.
const CodeEffectUnknown = "effect_unknown"

// ErrEffectUnknownDecision reports a dispatched operation with no reliable
// result and no replay-entitled adapter. The decision identity is durable.
var ErrEffectUnknownDecision = errors.New("batchexec: effect outcome unknown")

// EffectBudgetExceeded marks a step plan wider than its admitted budget.
var ErrEffectBudgetExceeded = errors.New("batchexec: step plan exceeds the admitted operation budget")

// EffectReplay is the registered replay entitlement of one adapter.
type EffectReplay string

const (
	// EffectNoReplay: an unknown outcome is never retried.
	EffectNoReplay EffectReplay = ""
	// EffectReadOnlyReplay: the adapter only reads, so re-invoking the same
	// key and digest cannot change the world.
	EffectReadOnlyReplay EffectReplay = "read_only"
	// EffectReceiverDedup: the receiver enforces the durable idempotency key
	// and result lookup itself.
	EffectReceiverDedup EffectReplay = "receiver_dedup"
)

// EffectLookup is the registered adapter's REAL result-lookup capability:
// given the stable idempotency key and the input digest it either returns the
// already-committed result (found=true) or proves that the receiver holds no
// result for that key (found=false). A registration without this capability
// cannot claim receiver-enforced deduplication.
type EffectLookup func(ctx context.Context, key, inputDigest string) (jobbatch.Result, bool, error)

// EffectRetryFunc is the registered adapter's REAL safe retry operation: it
// receives the exact stored idempotency key and input digest and returns the
// operation result. A registration without this capability cannot retry a
// receiver-deduplicated operation: the ordinary family start receives neither
// value, so it could not prove the same receiver key and digest.
type EffectRetryFunc func(ctx context.Context, key, inputDigest string) (jobbatch.Result, error)

// AdapterRegistration is one registered replay entitlement. Family and Tool
// are the pinned composite identity: family kind + exact tool name. Version
// must match the operation's persisted adapter version exactly.
// EffectReceiverDedup additionally requires a nonempty operation key, Lookup,
// Execute and Retry: Lookup proves whether bytes exist; Execute performs the
// initial receiver operation; Retry performs the safe replay after a durable
// unknown. Both receive the exact stored key and digest.
type AdapterRegistration struct {
	Family  string
	Tool    string
	Version string
	Replay  EffectReplay
	Lookup  EffectLookup
	Execute EffectRetryFunc
	Retry   EffectRetryFunc
}

type registeredAdapter struct {
	version string
	replay  EffectReplay
	lookup  EffectLookup
	execute EffectRetryFunc
	retry   EffectRetryFunc
}

// AdapterRegistry is the explicit, versioned allowlist of replay-entitled
// adapters. Registering nothing means every unknown outcome blocks.
type AdapterRegistry struct {
	adapters map[string]registeredAdapter
}

// NewAdapterRegistry returns an empty registry.
func NewAdapterRegistry() *AdapterRegistry {
	return &AdapterRegistry{adapters: make(map[string]registeredAdapter)}
}

// Register adds one pinned family+tool/version with its declared entitlement.
// A receiver-deduplicated adapter MUST supply Lookup, Execute and Retry: a
// bare enum is not a safe capability, and the ordinary family start receives
// neither the key nor the digest.
func (r *AdapterRegistry) Register(reg AdapterRegistration) error {
	if reg.Family == "" || reg.Tool == "" || reg.Version == "" {
		return errors.New("batchexec: adapter family, tool and version are required")
	}
	key := adapterKey(resume.AdapterIdentity(reg.Family, reg.Tool), reg.Version)
	switch reg.Replay {
	case EffectReadOnlyReplay:
	case EffectReceiverDedup:
		if reg.Lookup == nil {
			return fmt.Errorf("batchexec: adapter %s/%s claims receiver_dedup without a result lookup", reg.Family, reg.Tool)
		}
		if reg.Execute == nil {
			return fmt.Errorf("batchexec: adapter %s/%s claims receiver_dedup without an execute operation", reg.Family, reg.Tool)
		}
		if reg.Retry == nil {
			return fmt.Errorf("batchexec: adapter %s/%s claims receiver_dedup without a retry operation", reg.Family, reg.Tool)
		}
	default:
		return fmt.Errorf("batchexec: adapter %s/%s replay class %q", reg.Family, reg.Tool, reg.Replay)
	}
	if _, exists := r.adapters[key]; exists {
		return fmt.Errorf("batchexec: adapter %s/%s already registered", reg.Family, reg.Tool)
	}
	r.adapters[key] = registeredAdapter{
		version: reg.Version, replay: reg.Replay, lookup: reg.Lookup, execute: reg.Execute, retry: reg.Retry,
	}
	return nil
}

func adapterKey(identity, version string) string { return identity + "\x1f" + version }

// retryRegistration returns the adapter registration admitted for a recorded
// operation: exact name+version plus the registered class. A version or class
// mismatch refuses the retry. Receiver deduplication additionally requires the
// operation's nonempty stable key and BOTH the lookup and retry callbacks.
func (r *AdapterRegistry) retryRegistration(rec resume.EffectRecord) (registeredAdapter, bool) {
	if r == nil {
		return registeredAdapter{}, false
	}
	registered, ok := r.adapters[adapterKey(rec.Operation.AdapterName, rec.Operation.AdapterVersion)]
	if !ok {
		return registeredAdapter{}, false
	}
	switch registered.replay {
	case EffectReadOnlyReplay:
		return registered, true
	case EffectReceiverDedup:
		if rec.Operation.IdempotencyKey == "" {
			return registeredAdapter{}, false
		}
		return registered, registered.lookup != nil && registered.execute != nil && registered.retry != nil
	default:
		return registeredAdapter{}, false
	}
}

// receiverExecution returns the exact registered receiver-dedup adapter an
// initial dispatch must execute through with the stable key and digest.
func (r *AdapterRegistry) receiverExecution(op resume.Operation) (registeredAdapter, bool) {
	if r == nil || op.IdempotencyKey == "" {
		return registeredAdapter{}, false
	}
	registered, ok := r.adapters[adapterKey(op.AdapterName, op.AdapterVersion)]
	if !ok || registered.replay != EffectReceiverDedup {
		return registeredAdapter{}, false
	}
	return registered, registered.lookup != nil && registered.execute != nil && registered.retry != nil
}

// EffectLedger is the durable effect store port. resume.EffectRecorder
// satisfies it directly; the methods are the only persistence the driver uses.
type EffectLedger interface {
	PrepareEffect(context.Context, resume.Operation) (resume.EffectRecord, error)
	DispatchEffect(context.Context, resume.Operation) error
	RecordEffect(context.Context, resume.Operation, jobbatch.Result) error
	RecordEffectUnknown(context.Context, resume.Operation) (resume.EffectRecord, error)
	ReconcileEffect(context.Context, resume.Operation, jobbatch.Result) error
	RetryEffect(context.Context, resume.Operation) error
	RecordStepPlanWithJoins(context.Context, resume.StepPlanRecord, []resume.Join) ([]resume.JoinRecord, error)
	RecordJoin(context.Context, resume.Join) (resume.JoinRecord, error)
	DeliverJoin(context.Context, resume.JoinKey, string, int64, resume.JoinKey) (bool, error)
}

// EffectRecorder is the durable implementation of this port.
var _ EffectLedger = resume.EffectRecorder{}

// EffectGate decides every operation boundary. Ledger is required; Adapters
// is optional (nil means no adapter may retry an unknown outcome).
type EffectGate struct {
	ledger   EffectLedger
	adapters *AdapterRegistry
	now      func() int64
	mu       sync.Mutex
	pending  map[jobbatch.ID]EffectDecision
	// receiverValidate, when installed, refuses a launch whose pinned leaf
	// does not resolve BEFORE any effect boundary crossing (Begin, receiver
	// Lookup or Retry). Nil keeps the pre-EFFECT behavior.
	receiverValidate func(context.Context, jobbatch.Launch, LeafPayload) error
}

// UseReceiverValidation installs the receiver leaf check the gate runs before
// committing any effect boundary on a launch (Begin, Lookup, Retry).
func (g *EffectGate) UseReceiverValidation(fn func(context.Context, jobbatch.Launch, LeafPayload) error) *EffectGate {
	g.receiverValidate = fn
	return g
}

// validateReceiver refuses a launch whose pinned leaf does not resolve.
func (g *EffectGate) validateReceiver(ctx context.Context, l jobbatch.Launch) error {
	if g.receiverValidate == nil {
		return nil
	}
	var p LeafPayload
	if err := json.Unmarshal(l.Task.Payload, &p); err != nil || p.Tool == "" || p.SessionID == "" {
		return batchdispatch.NewStartError(batchdispatch.CodeBadPayload, errors.New("payload needs tool, session_id and input"))
	}
	return g.receiverValidate(ctx, l, p)
}

// NewEffectGate binds the durable ledger and the replay registry.
func NewEffectGate(ledger EffectLedger, adapters *AdapterRegistry) *EffectGate {
	return &EffectGate{
		ledger: ledger, adapters: adapters, now: func() int64 { return time.Now().Unix() },
		pending: make(map[jobbatch.ID]EffectDecision),
	}
}

// UseClock replaces the commit-time source (deterministic tests only).
func (g *EffectGate) UseClock(now func() int64) *EffectGate {
	g.now = now
	return g
}

func (g *EffectGate) at() int64 {
	if g.now == nil {
		return time.Now().Unix()
	}
	return g.now()
}

// EffectDisposition is the durable decision for one operation.
type EffectDisposition int

const (
	// EffectDispatch: no intent crossed the dispatch boundary yet (or only
	// prepared): dispatch once under this commit.
	EffectDispatch EffectDisposition = iota
	// EffectApplied: a matching result is recorded; apply it, never execute.
	EffectApplied
	// EffectBlocked: dispatched with no reliable result and no entitled
	// adapter; exactly one durable decision was recorded and nothing runs.
	EffectBlocked
	// EffectRetry: dispatched with no result, but a registered versioned
	// read-only/receiver-deduplicated adapter takes the same key and digest.
	EffectRetry
)

// EffectDecision is the gate's verdict for one operation.
type EffectDecision struct {
	Disposition EffectDisposition
	Operation   resume.Operation
	Saved       *jobbatch.Result
	DecisionID  string
}

type launchPlan struct {
	Kind       string          `json:"kind"`
	Tool       string          `json:"tool"`
	ToolCallID string          `json:"tool_call_id"`
	SessionID  string          `json:"session_id"`
	Input      json.RawMessage `json:"input"`
}

// canonicalJSON re-encodes a JSON value deterministically (object keys
// sorted by encoding/json); invalid input is used verbatim.
func canonicalJSON(raw []byte) []byte {
	if len(bytes.TrimSpace(raw)) == 0 {
		return []byte("null")
	}
	var value any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil {
		return append([]byte(nil), raw...)
	}
	canonical, err := json.Marshal(value)
	if err != nil {
		return append([]byte(nil), raw...)
	}
	return canonical
}

func digestOf(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// operation derives the canonical operation identity of one launch: root and
// node from the launch id, one step/operation ordinal per launch, the plan
// digest over the canonical launch plan, the input digest and the adapter
// identity of the executing kind.
func (g *EffectGate) operation(l jobbatch.Launch, plan launchPlan) (resume.Operation, error) {
	owner := plan.SessionID
	if owner == "" || plan.Tool == "" {
		return resume.Operation{}, errors.New("batchexec: effect payload needs tool and session_id")
	}
	input := canonicalJSON(plan.Input)
	planJSON, err := json.Marshal(launchPlan{
		Kind: plan.Kind, Tool: plan.Tool, ToolCallID: plan.ToolCallID,
		SessionID: owner, Input: input,
	})
	if err != nil {
		return resume.Operation{}, err
	}
	// The persisted adapter identity is the one that executes this kind and
	// version, independent of the replay registry: a registry entry is a
	// separate declaration compared against this row at retry time. Token 0
	// makes the store resolve the LOGICAL attempt token from the reserved
	// node: Launch.Token is a runner-local physical token and must never key
	// the durable operation, or a fresh runner would re-execute the same leaf.
	return resume.Operation{
		RootID: string(batchmeta.OutputRoot(l.ID)), NodeID: string(l.ID), OwnerSessionID: owner,
		Token: 0, StepOrdinal: 1, OperationOrdinal: 1,
		PlanDigest: digestOf(planJSON), InputDigest: digestOf(input),
		AdapterName: resume.AdapterIdentity(plan.Kind, plan.Tool), AdapterVersion: BuiltinAdapterVersion,
		IdempotencyKey: fmt.Sprintf("launch:%s:%s:%s", l.ID, plan.ToolCallID, plan.Kind),
		At:             g.at(),
	}, nil
}

// receiverValidatedKey marks a caller context whose launch passed the gate's
// receiver validation (pinned leaf resolved) before any effect boundary.
type receiverValidatedKey struct{}

// Begin commits the prepared intent and returns the durable disposition. The
// dispatch intent is committed here, before the caller invokes the family.
func (g *EffectGate) Begin(ctx context.Context, op resume.Operation) (EffectDecision, error) {
	return g.BeginOn(ctx, ctx, op)
}

// BeginOn is Begin with the caller's LIVE context separated from the durable
// write context: receiver Lookup/Retry callbacks run on callCtx (cancellation
// is honored), every ledger write stays on ctx (never cancellable).
func (g *EffectGate) BeginOn(ctx context.Context, callCtx context.Context, op resume.Operation) (EffectDecision, error) {
	rec, err := g.ledger.PrepareEffect(ctx, op)
	if err != nil {
		return EffectDecision{}, err
	}
	// From here on the store-normalized identity (resolved logical token and
	// any same-intent fields) is the one every later commit uses.
	op = rec.Operation
	switch rec.State {
	case resume.EffectRecorded:
		if rec.Result == nil {
			return EffectDecision{}, fmt.Errorf("batchexec: recorded operation without result: %w", resume.ErrEffectResultConflict)
		}
		return EffectDecision{Disposition: EffectApplied, Operation: op, Saved: rec.Result}, nil
	case resume.EffectPrepared:
		if err := g.ledger.DispatchEffect(ctx, op); err != nil {
			return EffectDecision{}, err
		}
		return EffectDecision{Disposition: EffectDispatch, Operation: op}, nil
	case resume.EffectDispatched, resume.EffectUnknown:
		return g.resumeUnknown(ctx, callCtx, rec, op)
	default:
		return EffectDecision{}, fmt.Errorf("batchexec: effect state %q", rec.State)
	}
}

// resumeUnknown handles an operation that may already have run. A safe,
// host-registered, exact-version adapter with a REAL result lookup either
// applies the receiver's stored result or takes ONE durable retry under the
// same key and digest. The receiver callbacks run on the CALLER context, and
// a gate with installed receiver validation only reaches them when the
// launch's pinned leaf was proven to resolve; anything else records the
// single durable effect_unknown decision and blocks; a lookup or retry error
// fails closed.
func (g *EffectGate) resumeUnknown(ctx context.Context, callCtx context.Context, rec resume.EffectRecord, op resume.Operation) (EffectDecision, error) {
	cancelled := func() (EffectDecision, error) {
		return EffectDecision{}, fmt.Errorf("batchexec: effect recovery cancelled: %w", callCtx.Err())
	}
	blocked := func() (EffectDecision, error) {
		// A caller cancelled while its receiver callback ran must leave no
		// ledger trace either: the unknown decision stays uncommitted so a
		// later LIVE attempt re-decides with its full budget.
		if callCtx.Err() != nil {
			return cancelled()
		}
		decision, err := g.ledger.RecordEffectUnknown(ctx, op)
		if err != nil {
			return EffectDecision{}, err
		}
		return EffectDecision{Disposition: EffectBlocked, Operation: op, DecisionID: decision.DecisionID}, nil
	}
	registered, admitted := g.adapters.retryRegistration(rec)
	if !admitted {
		return blocked()
	}
	if g.receiverValidate != nil {
		if proven, _ := callCtx.Value(receiverValidatedKey{}).(bool); !proven {
			return blocked()
		}
	}
	if callCtx.Err() != nil {
		return cancelled()
	}
	if registered.lookup != nil {
		result, found, err := registered.lookup(callCtx, op.IdempotencyKey, op.InputDigest)
		if err != nil {
			return blocked()
		}
		if found {
			// The trusted receiver result is recorded directly against the
			// unknown/dispatched operation. This path never consumes the
			// replay retry budget: even with an exhausted retry count and an
			// existing decision row, the found bytes are applied once.
			if err := g.ledger.ReconcileEffect(ctx, op, result); err != nil {
				return EffectDecision{}, err
			}
			applied := result
			return EffectDecision{Disposition: EffectApplied, Operation: op, Saved: &applied}, nil
		}
	}
	// The retry intent is durable BEFORE any receiver operation runs -- but
	// never on a cancelled caller, which must leave no ledger trace.
	if callCtx.Err() != nil {
		return cancelled()
	}
	if err := g.ledger.RetryEffect(ctx, op); err != nil {
		if errors.Is(err, resume.ErrEffectRetryExhausted) {
			return blocked()
		}
		return EffectDecision{}, err
	}
	if registered.replay != EffectReceiverDedup {
		// Read-only replay is side-effect free, so the ordinary family start
		// may run the operation again under the durable retry intent.
		return EffectDecision{Disposition: EffectRetry, Operation: op}, nil
	}
	if callCtx.Err() != nil {
		return cancelled()
	}
	result, err := registered.retry(callCtx, op.IdempotencyKey, op.InputDigest)
	if err != nil {
		return blocked()
	}
	if err := g.ledger.RecordEffect(ctx, op, result); err != nil {
		return EffectDecision{}, err
	}
	applied := result
	return EffectDecision{Disposition: EffectApplied, Operation: op, Saved: &applied}, nil
}

// StepOperation is one canonical assistant-step operation.
type StepOperation struct {
	Position   int64
	Tool       string
	ToolCallID string
	Input      json.RawMessage
}

// StepPlan is the canonical plan of one assistant step in one child: the
// parent assistant message, both ends of the parent call -> child join, the
// child history cursor, the admitted operation budget and the ordered
// operations the generation intends.
type StepPlan struct {
	RootID             string
	NodeID             string
	OwnerSessionID     string
	ChildSessionID     string
	ChildRootID        string
	AssistantMessageID string
	Token              int64
	StepOrdinal        int64
	HistoryCursor      int64
	Budget             int
	Operations         []StepOperation
}

// StepVerdict is the resume verdict of one step: Run holds the operations
// that may be dispatched (absent/prepared or entitled retries), Applied the
// already recorded results, Blocked the single unknown operation that stops
// the plan. A blocked plan runs nothing.
type StepVerdict struct {
	Run     []resume.Operation
	Applied map[int64]jobbatch.Result
	Blocked *EffectDecision
}

// PlanStep commits the step plan and its joins, dedupes every operation by
// (step, position, input digest) and returns the resume verdict. An operation
// recorded earlier is applied, never rerun; a changed retried generation or a
// different child session under the same call is refused before dispatch.
func (g *EffectGate) PlanStep(ctx context.Context, plan StepPlan) (StepVerdict, error) {
	if plan.RootID == "" || plan.NodeID == "" || plan.OwnerSessionID == "" ||
		plan.ChildSessionID == "" || plan.AssistantMessageID == "" || plan.Token <= 0 || plan.StepOrdinal <= 0 {
		return StepVerdict{}, fmt.Errorf("batchexec: step plan identity: %w", resume.ErrValidation)
	}
	if plan.Budget < 0 {
		return StepVerdict{}, fmt.Errorf("batchexec: step budget: %w", resume.ErrValidation)
	}
	if plan.Budget > 0 && len(plan.Operations) > plan.Budget {
		return StepVerdict{}, fmt.Errorf("%w: %d > %d", ErrEffectBudgetExceeded, len(plan.Operations), plan.Budget)
	}
	verdict := StepVerdict{Applied: make(map[int64]jobbatch.Result)}
	type canonicalOp struct {
		Position int64           `json:"position"`
		Tool     string          `json:"tool"`
		CallID   string          `json:"call_id"`
		Input    json.RawMessage `json:"input"`
	}
	canonical := make([]canonicalOp, 0, len(plan.Operations))
	for _, stepOp := range plan.Operations {
		if stepOp.Position < 0 || stepOp.ToolCallID == "" || stepOp.Tool == "" {
			return StepVerdict{}, fmt.Errorf("batchexec: step operation: %w", resume.ErrValidation)
		}
		canonical = append(canonical, canonicalOp{
			Position: stepOp.Position, Tool: stepOp.Tool, CallID: stepOp.ToolCallID,
			Input: canonicalJSON(stepOp.Input),
		})
	}
	// The assistant message id is deliberately NOT part of the digest: a
	// retried provider generation carries a new message but the same plan.
	// The digest covers the ordered positions, the whole plan and the
	// admitted budget, so a dropped/added/reordered position or a different
	// budget is an identity mismatch, not a new independent plan.
	planJSON, err := json.Marshal(struct {
		Step    int64         `json:"step"`
		Child   string        `json:"child"`
		Token   int64         `json:"token"`
		History int64         `json:"history"`
		Budget  int           `json:"budget"`
		Ops     []canonicalOp `json:"ops"`
	}{plan.StepOrdinal, plan.ChildSessionID, plan.Token, plan.HistoryCursor, plan.Budget, canonical})
	if err != nil {
		return StepVerdict{}, err
	}
	planDigest := digestOf(planJSON)
	operations := make([]resume.Operation, 0, len(canonical))
	joins := make([]resume.Join, 0, len(canonical))
	for i, stepOp := range plan.Operations {
		joins = append(joins, resume.Join{
			JoinKey: resume.JoinKey{
				OwnerSessionID: plan.OwnerSessionID, AssistantMessageID: plan.AssistantMessageID,
				ToolCallID: stepOp.ToolCallID, CallPosition: stepOp.Position,
			},
			RootID: plan.RootID, NodeID: plan.NodeID, Token: plan.Token,
			ChildSessionID: plan.ChildSessionID,
			ChildRootID:    plan.ChildRootID, HistoryCursor: plan.HistoryCursor,
			At: g.at(),
		})
		operations = append(operations, resume.Operation{
			RootID: plan.RootID, NodeID: plan.NodeID, OwnerSessionID: plan.OwnerSessionID,
			Token: plan.Token, StepOrdinal: plan.StepOrdinal, OperationOrdinal: stepOp.Position + 1,
			PlanDigest: planDigest, InputDigest: digestOf(canonical[i].Input),
			AdapterName: resume.AdapterIdentity("", stepOp.Tool), AdapterVersion: BuiltinAdapterVersion,
			IdempotencyKey: fmt.Sprintf("step:%s:%s:%d:%d", plan.NodeID, stepOp.ToolCallID,
				plan.Token, stepOp.Position),
			At: g.at(),
		})
	}
	if _, err := g.ledger.RecordStepPlanWithJoins(ctx, resume.StepPlanRecord{
		RootID: plan.RootID, NodeID: plan.NodeID, OwnerSessionID: plan.OwnerSessionID,
		Token: plan.Token, StepOrdinal: plan.StepOrdinal, PlanDigest: planDigest,
		Budget: plan.Budget, At: g.at(),
	}, joins); err != nil {
		return StepVerdict{}, err
	}
	for _, op := range operations {
		rec, err := g.ledger.PrepareEffect(ctx, op)
		if err != nil {
			return StepVerdict{}, err
		}
		op = rec.Operation
		switch rec.State {
		case resume.EffectRecorded:
			if rec.Result == nil {
				return StepVerdict{}, resume.ErrEffectResultConflict
			}
			verdict.Applied[op.OperationOrdinal-1] = *rec.Result
		case resume.EffectPrepared:
			verdict.Run = append(verdict.Run, op)
		case resume.EffectDispatched, resume.EffectUnknown:
			decision, err := g.resumeUnknown(ctx, ctx, rec, op)
			if err != nil {
				return StepVerdict{}, err
			}
			switch decision.Disposition {
			case EffectRetry:
				verdict.Run = append(verdict.Run, decision.Operation)
			case EffectApplied:
				verdict.Applied[op.OperationOrdinal-1] = *decision.Saved
			default:
				verdict.Run = nil
				verdict.Blocked = &decision
				return verdict, nil
			}
		default:
			return StepVerdict{}, fmt.Errorf("batchexec: effect state %q", rec.State)
		}
	}
	return verdict, nil
}

// effectApplied is the inert execution of an already recorded operation.
type effectApplied struct{}

func (effectApplied) Stop(context.Context) error { return nil }

// EffectFamilyGating is the explicit gate boundary: safe IO families are
// gated; agent/park and agentic_fetch are NOT gated and stay on the legacy
// path because a provisional StateCompleted precedes exit, so no receipt can
// be proven.
func EffectFamilyGating(kind, tool string) (bool, string) {
	switch kind {
	case batchdispatch.KindGeneric, batchdispatch.KindMCP, batchdispatch.KindShell, batchdispatch.KindArgv:
		return true, ""
	case batchdispatch.KindAgent:
		switch tool {
		case "agent":
			return false, "not gated: agent/park legacy path (provisional StateCompleted precedes exit)"
		case "agentic_fetch":
			return false, "not gated: agentic_fetch legacy path (no safe completion/receipt proof)"
		default:
			return false, "not gated: agent family legacy path"
		}
	default:
		return false, "not gated: unlisted family legacy path"
	}
}

// Guard adapts the gate onto the dispatch router: it wraps the ordinary
// start body with the durable operation boundary and the persist-before-
// project report.
func (g *EffectGate) Guard() batchdispatch.Guard {
	return func(ctx context.Context, l jobbatch.Launch, report func(jobbatch.Result),
		start func(func(jobbatch.Result)) (jobbatch.Execution, error),
	) (jobbatch.Execution, error) {
		if covered, _ := EffectFamilyGating(l.Task.Kind, ""); !covered {
			return start(report)
		}
		var plan launchPlan
		if err := json.Unmarshal(l.Task.Payload, &plan); err != nil || plan.SessionID == "" || plan.Tool == "" {
			return nil, batchdispatch.NewStartError(batchdispatch.CodeBadPayload,
				errors.New("effect payload needs tool and session_id"))
		}
		plan.Kind = l.Task.Kind
		op, err := g.operation(l, plan)
		if err != nil {
			return nil, batchdispatch.NewStartError(batchdispatch.CodeBadPayload, err)
		}
		// The pinned receiver is resolved and validated BEFORE any effect
		// boundary crossing: Begin (and its unknown-outcome recovery Lookup or
		// Retry) never runs for an unresolved leaf.
		if g.receiverValidate != nil {
			if err := g.validateReceiver(ctx, l); err != nil {
				var startErr *batchdispatch.StartError
				if errors.As(err, &startErr) {
					return nil, err
				}
				return nil, batchdispatch.NewStartError(batchdispatch.CodeNoLeaf, err)
			}
			ctx = context.WithValue(ctx, receiverValidatedKey{}, true)
		}
		// Durable writes never inherit the caller's cancellation.
		writeCtx := context.WithoutCancel(ctx)
		decision, err := g.BeginOn(writeCtx, ctx, op)
		if err != nil {
			// An unbound operation never crossed dispatch: it is a payload
			// fault, not an unknown outcome.
			code := CodeEffectUnknown
			if errors.Is(err, resume.ErrEffectBindingMismatch) {
				code = batchdispatch.CodeBadPayload
			}
			return nil, batchdispatch.NewStartError(code, err)
		}
		// The store-normalized identity (resolved logical token) is the one
		// every later durable commit uses.
		op = decision.Operation
		switch decision.Disposition {
		case EffectApplied:
			report(*decision.Saved)
			return effectApplied{}, nil
		case EffectBlocked:
			return nil, batchdispatch.NewStartError(CodeEffectUnknown,
				fmt.Errorf("%w: %s", ErrEffectUnknownDecision, decision.DecisionID))
		}
		if decision.Disposition == EffectDispatch {
			g.mu.Lock()
			g.pending[l.ID] = decision
			g.mu.Unlock()
			defer func() {
				g.mu.Lock()
				delete(g.pending, l.ID)
				g.mu.Unlock()
			}()
		}
		var reported atomic.Bool
		wrapped := func(result jobbatch.Result) {
			reported.Store(true)
			if err := g.ledger.RecordEffect(writeCtx, op, result); err != nil {
				report(jobbatch.Result{
					State: jobbatch.StateInterrupted, Code: "effect_unrecorded",
					Summary: "operation result could not be recorded",
				})
				return
			}
			report(result)
		}
		execution, err := start(wrapped)
		if err != nil {
			// A receiver operation that may already have run is unknown, not a
			// refused non-effect: PreExecute already committed its decision.
			var startErr *batchdispatch.StartError
			if !reported.Load() && !(errors.As(err, &startErr) && startErr.Code() == CodeEffectUnknown) {
				_ = g.ledger.RecordEffect(writeCtx, op, refusedResult(err))
			}
			return nil, err
		}
		return execution, nil
	}
}

// PreExecute runs the receiver-dedup initial operation only after the router
// validated payload, role, binding and family. It receives the CALLER context
// so cancellation is honored; the durable writes do not inherit cancellation.
func (g *EffectGate) PreExecute(ctx context.Context, env LeafEnv, l jobbatch.Launch, payload LeafPayload, report func(jobbatch.Result)) (jobbatch.Execution, bool, error) {
	g.mu.Lock()
	decision, ok := g.pending[l.ID]
	delete(g.pending, l.ID)
	g.mu.Unlock()
	if !ok || decision.Disposition != EffectDispatch {
		return nil, false, nil
	}
	registered, ok := g.adapters.receiverExecution(decision.Operation)
	if !ok {
		return nil, false, nil
	}
	op := decision.Operation
	writeCtx := context.WithoutCancel(ctx)
	if env.ValidateReceiver != nil {
		if err := env.ValidateReceiver(ctx, l, payload); err != nil {
			return nil, true, err
		}
	}
	result, err := registered.execute(ctx, op.IdempotencyKey, op.InputDigest)
	if err != nil {
		blocked, derr := g.ledger.RecordEffectUnknown(writeCtx, op)
		if derr != nil {
			return nil, false, batchdispatch.NewStartError(CodeEffectUnknown,
				fmt.Errorf("%w: decision store failed: %w (receiver: %w)", ErrEffectUnknownDecision, derr, err))
		}
		return nil, false, batchdispatch.NewStartError(CodeEffectUnknown,
			fmt.Errorf("%w: %s", ErrEffectUnknownDecision, blocked.DecisionID))
	}
	report(result)
	return effectApplied{}, true, nil
}

// refusedResult is the definitive non-effect result of a start the family
// rejected: no execution existed, so no unknown outcome is ever created.
func refusedResult(err error) jobbatch.Result {
	code := "start_failed"
	var startErr *batchdispatch.StartError
	if errors.As(err, &startErr) {
		code = startErr.Code()
	}
	return jobbatch.Result{State: jobbatch.StateFailed, Code: code}
}
