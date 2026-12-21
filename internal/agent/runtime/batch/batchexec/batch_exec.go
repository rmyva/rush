package batchexec

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/batchdispatch"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchmeta"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/kit/sys/shell/shellbg"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/google/uuid"
)

// LeafPayload is the JSON carried in jobbatch.TaskSpec.Payload for every
// kind. Input is the model's tool input exactly as the policy leaf expects it.
// RegistryID and Policy are the R11C ingress transport: when set, leaf
// resolution is keyed by the invocation's pinned registry identity, never by
// session, and Policy carries the invocation's immutable executor context.
type LeafPayload struct {
	Tool       string          `json:"tool"`
	ToolCallID string          `json:"tool_call_id"`
	SessionID  string          `json:"session_id"`
	Input      json.RawMessage `json:"input"`
	RegistryID string          `json:"registry_id,omitempty"`
	Policy     *PolicyContext  `json:"policy,omitempty"`
	// SelectedRoleContract is the trusted admission-time selection for this
	// agent leaf, separate from the inherited parent ceiling in Policy.
	SelectedRoleContract *session.RoleContract `json:"selected_role_contract,omitempty"`
	CallCredentials      bool                  `json:"call_credentials,omitempty"`
	// QuestionRoute records whether THIS incarnation was submitted through
	// a surface with an established held-question answer route (served API
	// intake or a parent-owned orchestrator delegation). It is stamped by
	// trusted intake code after parsing, never accepted from external or
	// model input; absent means NO route (an unattended batch): ask_question
	// is stripped from the incarnation's toolset and any stale or forged ask
	// call is rejected before a hold or a child_question notice can exist.
	QuestionRoute bool `json:"question_route,omitempty"`
	// Timeout carries a normalized direct/explicit-leaf wake_only timeout
	// intent: the originally requested seconds. The ABSOLUTE call-start due
	// time is deliberately NOT carried: a now()-derived field would make
	// the canonical spec hash (batch_invocation.go batchInvocationHash,
	// mirroring internal/session/batch_commit.go batchCommitSpecHash)
	// nondeterministic across retries of one logical call, breaking
	// in-flight singleflight matching and live-root attach. The durable
	// call-start anchor is batch_nodes.created_at (set once at reservation,
	// never updated); the session-package check-in scanner
	// (batch_timeout_checkin.go) computes due = created_at + seconds. The
	// scanner reads this JSON shape from batch_nodes.task_payload; the json
	// tags are a cross-package contract, do not rename them.
	Timeout *LeafTimeoutSpec `json:"timeout,omitempty"`
	// BackgroundJobIdleQuietSeconds is the durable per-job idle-stall quiet
	// period in seconds for batch bash/run_command leaves (0 = off; absent =
	// legacy manager default).
	BackgroundJobIdleQuietSeconds *int `json:"background_job_idle_quiet_seconds,omitempty"`
	// BackgroundJobWallTimeoutSeconds is the durable per-job wall-clock
	// deadline seconds for batch bash/run_command leaves (0 = off; absent =
	// legacy shellbg/argv manager defaults).
	BackgroundJobWallTimeoutSeconds *int `json:"background_job_wall_timeout_seconds,omitempty"`
	// AgentDepth is the trusted parent budget remaining for an agent leaf.
	AgentDepth *int `json:"agent_depth,omitempty"`
	// DiskProvider is the in-process resolution of Policy.DiskBindingID,
	// stamped by the executor router before family start; never serialized.
	DiskProvider tools.DiskProvider `json:"-"`
}

// LeafTimeoutSpec is the durable payload form of a wake_only intent.
type LeafTimeoutSpec struct {
	Kind    string `json:"kind"`    // always "wake_only" today
	Seconds int    `json:"seconds"` // originally requested duration
}

type LeafEnv struct {
	OutputCache OutputStore
	// Leaves resolves a pinned policy-leaf registry by identity.
	Leaves       func(sessionID string) (*toolwrap.PolicyLeafRegistry, error)
	DiskBindings DiskBindingRegistry
	// Ingress lazily resolves the App-owned BatchWorkIngress (R12-H2 P1-4):
	// the agent family passes it onto the run request so the driver resolves
	// pinned leaves through the invocation's authority, never the process
	// global. It is a function because the ingress is bound to the runtime
	// only after install (BindRuntimeIngress); an eager value copy would
	// capture nil forever.
	Ingress func() WorkIngress
	// Ports carries the injected host capability set (see LeafPorts in
	// leaf_ports.go); the host stamps it before handing the env to
	// NewExecutor. There is deliberately no package-global host var.
	Ports LeafPorts
	// Effects is the optional EFFECT (#290) durable operation gate. Nil
	// keeps every start byte-identical to the pre-EFFECT path; a host that
	// sets it gets the prepared/dispatched/recorded ledger, saved-result
	// application and the single unknown-outcome decision.
	Effects *EffectGate
	// ValidateReceiver runs the ordinary family validation and pinned leaf
	// resolution before a receiver callback. Nil skips it.
	ValidateReceiver func(context.Context, jobbatch.Launch, LeafPayload) error
}

// LeafFamily executes one kind. Start follows jobbatch.Executor.Start:
// a non-nil error means no execution exists; report is called exactly once
// after the execution has really stopped.
type LeafFamily interface {
	Start(ctx context.Context, env LeafEnv, l jobbatch.Launch, p LeafPayload, report func(jobbatch.Result)) (jobbatch.Execution, error)
}

// Executor adapts the host's post-construction execution decorator to the
// dispatch router. Installation sets the decorator before publishing the executor.
type Executor struct {
	router            batchdispatch.Executor[LeafEnv, LeafPayload]
	DecorateExecution func(jobbatch.Execution) jobbatch.Execution
	effects           *EffectGate
}

var _ jobbatch.Executor = (*Executor)(nil)

func NewExecutor(env LeafEnv, families map[string]LeafFamily) *Executor {
	router := batchdispatch.NewExecutor(
		env,
		func(kind string) (batchdispatch.LeafFamily[LeafEnv, LeafPayload], bool) {
			f, ok := families[kind]
			if !ok {
				return nil, false
			}
			return f.Start, true
		},
		prepareLeaf,
		WithBindingLease,
		func(code string, err error) error { return batchdispatch.NewStartError(code, err) },
		env.Ports.ErrDiskProviderUnavailable,
	)
	return &Executor{router: router, effects: env.Effects}
}

func (e *Executor) Start(ctx context.Context, l jobbatch.Launch, report func(jobbatch.Result)) (jobbatch.Execution, error) {
	router := e.router
	router.DecorateExecution = e.DecorateExecution
	if e.effects != nil {
		router.Guard = e.effects.Guard()
		router.PreExecute = e.effects.PreExecute
	}
	return router.Start(ctx, l, report)
}

func prepareLeaf(ctx context.Context, env LeafEnv, raw json.RawMessage) (LeafPayload, func(), error) {
	var p LeafPayload
	if err := json.Unmarshal(raw, &p); err != nil || p.Tool == "" || p.SessionID == "" {
		return p, nil, batchdispatch.NewStartError(batchdispatch.CodeBadPayload, errors.New("payload needs tool, session_id and input"))
	}
	if p.Tool == modelkit.AgentToolName {
		if err := env.Ports.ValidateAgentRoleInput(p.Input); err != nil {
			return p, nil, batchdispatch.NewStartError(batchdispatch.CodeBadPayload, err)
		}
		var requested struct {
			Role agentcall.RequestedModelRole `json:"role"`
		}
		if err := json.Unmarshal(p.Input, &requested); err != nil {
			return p, nil, batchdispatch.NewStartError(batchdispatch.CodeBadPayload, err)
		}
		if requested.Role != "" && !requested.Role.Builtin() {
			if p.SelectedRoleContract == nil || p.SelectedRoleContract.Name != string(requested.Role) {
				return p, nil, batchdispatch.NewStartError(batchdispatch.CodeBadPayload, fmt.Errorf("%w: selected custom role snapshot missing or mismatched", agentcall.ErrAgentRoleMismatch))
			}
		} else if p.SelectedRoleContract != nil {
			return p, nil, batchdispatch.NewStartError(batchdispatch.CodeBadPayload, fmt.Errorf("%w: custom snapshot supplied for built-in or omitted role", agentcall.ErrAgentRoleMismatch))
		}
	} else if p.SelectedRoleContract != nil {
		return p, nil, batchdispatch.NewStartError(batchdispatch.CodeBadPayload, fmt.Errorf("%w: custom role snapshot on non-agent leaf", agentcall.ErrAgentRoleMismatch))
	}
	if p.Policy != nil && p.Policy.RoleContract != nil {
		if err := p.Policy.RoleContract.Validate(); err != nil {
			return p, nil, batchdispatch.NewStartError(batchdispatch.CodeBadPayload, fmt.Errorf("invalid inherited role contract: %w", err))
		}
	}
	if p.SelectedRoleContract != nil {
		if err := p.SelectedRoleContract.Validate(); err != nil {
			return p, nil, batchdispatch.NewStartError(batchdispatch.CodeBadPayload, fmt.Errorf("invalid admitted role contract: %w", err))
		}
		if p.Tool != modelkit.AgentToolName || p.SelectedRoleContract.Name == "" || !batchinst.RoleContractInherits(p.SelectedRoleContract, func() *session.RoleContract {
			if p.Policy == nil {
				return nil
			}
			return p.Policy.RoleContract
		}()) {
			return p, nil, batchdispatch.NewStartError(batchdispatch.CodeBadPayload, errors.New("admitted role contract does not match leaf or inherited ceiling"))
		}
	}
	dispatchCtx := ctx
	if p.Policy != nil && p.Policy.RoleContract != nil {
		dispatchCtx = toolwrap.WithRoleToolContract(dispatchCtx, p.Policy.RoleContract)
	}
	if !toolwrap.RoleToolAllowed(dispatchCtx, p.Tool) {
		return p, nil, batchdispatch.NewStartError(batchdispatch.CodeNoLeaf, toolwrap.GuardRoleContractError(p.Tool))
	}
	// A required provider dependency is never accepted with only the
	// legacy boolean/free-text marker; this avoids OS-disk promotion.
	if p.Policy != nil && (p.Policy.DiskProvider || strings.TrimSpace(p.Policy.CustomDisk) != "") && p.Policy.DiskBindingID == "" {
		return p, nil, batchdispatch.NewStartError(batchdispatch.CodeNoBinding, env.Ports.ErrDiskProviderUnavailable)
	}
	// Execution owner (R12-H2 §1.2): acquired BEFORE resolving leaves or
	// starting any side effect. One key per accepted execution — instance
	// is a fresh unique id, the key names the construction the execution
	// needs and retains the binding. It is released ONLY by the
	// interface-preserving physical-Dispose wrapper (batch_exec_binding.go),
	// after provider operations/readers and the child-driver exit drain;
	// never on Stop acknowledgement. A disposal timeout/error retains the
	// owner, so start-error paths are the only early releasers here.
	var execRelease func()
	if p.RegistryID != "" {
		if env.DiskBindings == nil {
			return p, nil, batchdispatch.NewStartError(batchdispatch.CodeNoBinding, env.Ports.ErrDiskProviderUnavailable)
		}
		bindingID := ""
		if p.Policy != nil {
			bindingID = p.Policy.DiskBindingID
			if bindingID != "" {
				if _, err := env.DiskBindings.Lookup(bindingID); err != nil {
					return p, nil, batchdispatch.NewStartError(batchdispatch.CodeNoBinding, err)
				}
			}
		}
		execKey := ExecutionOwnerKey{Instance: uuid.NewString(), BindingID: bindingID, RegistryID: p.RegistryID}
		if err := env.Ports.AcquireExecutionOwner(env.DiskBindings, execKey); err != nil {
			return p, nil, batchdispatch.NewStartError(batchdispatch.CodeNoBinding, err)
		}
		var once sync.Once
		execRelease = func() { once.Do(func() { env.Ports.ReleaseExecutionOwner(env.DiskBindings, execKey) }) }
		if bindingID != "" {
			registry, err := env.Leaves(p.RegistryID)
			if err != nil || registry == nil || !registry.HasToolset(p.Policy.RestrictedToolset) {
				if err == nil {
					err = env.Ports.ErrDiskProviderUnavailable
				}
				execRelease()
				return p, nil, batchdispatch.NewStartError(batchdispatch.CodeNoBinding, err)
			}
			leaf, err := registry.Resolve(p.Tool)
			if err != nil {
				execRelease()
				return p, nil, batchdispatch.NewStartError(batchdispatch.CodeNoBinding, err)
			}
			_ = leaf
			provider, err := env.DiskBindings.Lookup(bindingID)
			if err != nil {
				execRelease()
				return p, nil, batchdispatch.NewStartError(batchdispatch.CodeNoBinding, err)
			}
			p.DiskProvider = provider
		}
	}
	return p, execRelease, nil
}

// Leaf resolution identity comes from batchdispatch.LeafLookupID: the
// invocation's pinned registry identity when present, else the legacy
// session-keyed lookup.
func (env LeafEnv) ResolveLeaf(p LeafPayload) (fantasy.AgentTool, error) {
	if env.Leaves == nil {
		return nil, batchdispatch.NewStartError(batchdispatch.CodeNoLeaf, errors.New("no toolset provider"))
	}
	registry, err := env.Leaves(batchdispatch.LeafLookupID(p.RegistryID, p.SessionID))
	if err != nil {
		return nil, batchdispatch.NewStartError(batchdispatch.CodeNoLeaf, err)
	}
	tool, err := registry.Resolve(p.Tool)
	if err != nil {
		return nil, batchdispatch.NewStartError(batchdispatch.CodeNoLeaf, err)
	}
	return tool, nil
}

// ArgvFamily is inert until explicitly registered with an Executor.
// It uses the pinned policy leaf, never a raw run_command factory.
type ArgvFamily struct{}

var _ LeafFamily = ArgvFamily{}

func (ArgvFamily) Start(ctx context.Context, env LeafEnv, l jobbatch.Launch, p LeafPayload, report func(jobbatch.Result)) (jobbatch.Execution, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if p.Tool != tools.RunCommandToolName {
		return nil, batchdispatch.NewStartError(batchdispatch.CodeBadPayload, errors.New("argv requires run_command"))
	}
	if p.Policy != nil && p.Policy.RoleContract != nil && !env.Ports.RoleContractAllowsTool(p.Policy.RoleContract, p.Tool) {
		return nil, batchdispatch.NewStartError(batchdispatch.CodeNoLeaf, fmt.Errorf("role tool denied: %s", p.Tool))
	}
	leaf, err := env.ResolveLeaf(p)
	if err != nil {
		return nil, err
	}
	if leaf == nil || leaf.Info().Name != tools.RunCommandToolName {
		return nil, batchdispatch.NewStartError(batchdispatch.CodeNoLeaf, errors.New("pinned argv leaf is not run_command"))
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Acceptance is the boundary: subsequent caller cancellation cannot reject
	// setup and abandon a process. Values survive, lifetime belongs to Stop.
	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	// R11F round-2 (P1-5c): the PINNED policy wins — rebuilt exclusively
	// from the payload's immutable policy transport.
	runCtx = env.Ports.LeafRunContext(runCtx, p)
	if p.Policy != nil && p.Policy.RoleContract != nil {
		runCtx = toolwrap.WithRoleToolContract(runCtx, p.Policy.RoleContract)
	}
	if p.SelectedRoleContract != nil {
		runCtx = env.Ports.WithSelectedRoleContract(runCtx, p.SelectedRoleContract)
	}
	e := NewRetainedArgv(cancel, env.OutputCache, l.ID, batchmeta.OutputRoot(l.ID))
	runCtx = e.WithArgvHandle(runCtx)
	batchmeta.NoteJobStarted(string(l.ID), time.Now())
	runCtx = tools.WithBackgroundJobOutput(runCtx, func(at time.Time) { batchmeta.NoteJobOutput(string(l.ID), at) })
	go e.Run(runCtx, leaf, fantasy.ToolCall{ID: p.ToolCallID, Name: p.Tool, Input: string(p.Input)}, report)
	return e, nil
}

func NewRetainedArgv(cancel context.CancelFunc, cache OutputStore, id, root jobbatch.ID) *ArgvExecution {
	output := ExecutionOutput(cache, id, root, batchmeta.OutputCursorArgvRestart)
	var capture func(ArgvHandle)
	if cache != nil {
		capture = func(p ArgvHandle) {
			_ = cache.Capture(id, root, ArgvOutputReader{p}, batchmeta.OutputCursorArgvRestart)
		}
	}
	e := NewArgv(cancel, output, capture)
	e.nodeID = id
	return e
}

type ShellFamily struct{}

var _ LeafFamily = ShellFamily{}

func (ShellFamily) Start(ctx context.Context, env LeafEnv, l jobbatch.Launch, p LeafPayload, report func(jobbatch.Result)) (jobbatch.Execution, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if p.Tool != tools.BashToolName {
		return nil, batchdispatch.NewStartError(batchdispatch.CodeBadPayload, errors.New("shell kind requires bash"))
	}
	if p.Policy != nil && p.Policy.RoleContract != nil && !env.Ports.RoleContractAllowsTool(p.Policy.RoleContract, p.Tool) {
		return nil, batchdispatch.NewStartError(batchdispatch.CodeNoLeaf, fmt.Errorf("role tool denied: %s", p.Tool))
	}
	leaf, err := env.ResolveLeaf(p)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	// R11F round-2 (P1-5c): the PINNED policy wins — rebuilt exclusively
	// from the payload's immutable policy transport.
	runCtx = env.Ports.LeafRunContext(runCtx, p)
	if p.Policy != nil && p.Policy.RoleContract != nil {
		runCtx = toolwrap.WithRoleToolContract(runCtx, p.Policy.RoleContract)
	}
	if p.SelectedRoleContract != nil {
		runCtx = env.Ports.WithSelectedRoleContract(runCtx, p.SelectedRoleContract)
	}
	e := NewRetainedShell(cancel, env.OutputCache, l.ID, batchmeta.OutputRoot(l.ID))
	runCtx = e.WithShellHandle(runCtx)
	batchmeta.NoteJobStarted(string(l.ID), time.Now())
	runCtx = shellbg.WithJobOutputProgress(runCtx, func(at time.Time) { batchmeta.NoteJobOutput(string(l.ID), at) })
	go e.Run(runCtx, leaf, fantasy.ToolCall{ID: p.ToolCallID, Name: p.Tool, Input: string(p.Input)}, report)
	return e, nil
}

func NewRetainedShell(cancel context.CancelFunc, cache OutputStore, id, root jobbatch.ID) *ShellExecution {
	output := ExecutionOutput(cache, id, root, batchmeta.OutputCursorClamp)
	var capture func(jobbatch.OutputReader)
	if cache != nil {
		capture = func(reader jobbatch.OutputReader) {
			_ = cache.Capture(id, root, reader, batchmeta.OutputCursorClamp)
		}
	}
	e := NewShell(cancel, output, capture)
	e.nodeID = id
	return e
}

// ExecutionOutput builds the leaf Output over the host output-cache port;
// body preserved from agent.batchExecutionOutput (batch_exec_agent.go).
func ExecutionOutput(cache OutputStore, id, root jobbatch.ID, contract batchmeta.OutputCursorContract) Output {
	output := Output{Result: batchdispatch.ResultFromResponse}
	if cache != nil {
		output.Store = func(chunk jobbatch.OutputChunk) { cache.PutForContract(id, root, chunk, contract) }
	}
	return output
}
