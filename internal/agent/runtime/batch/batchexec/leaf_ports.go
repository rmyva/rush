package batchexec

import (
	"context"
	"encoding/json"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchmeta"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/kit/fs/writescope"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	session "github.com/PHPCraftdream/rush/internal/session/service"
)

// OutputStore is the child-owned output-cache port of LeafEnv.OutputCache.
// The child's own *OutputCache (output_cache.go, moved from
// agent.batchOutputCache) satisfies it directly; a typed-nil cache keeps
// the historical no-op semantics through the nil guards.
type OutputStore interface {
	PutForContract(id, root jobbatch.ID, chunk jobbatch.OutputChunk, contract batchmeta.OutputCursorContract)
	Capture(id, root jobbatch.ID, reader jobbatch.OutputReader, contract batchmeta.OutputCursorContract) error
}

// DiskBindingRegistry is the child-owned lookup port of LeafEnv.DiskBindings.
// The host's *agent.DiskProviderRegistry satisfies it; owner-key acquisition
// and release stay host-side through LeafPorts (the manager's owner set
// is unexported host state).
type DiskBindingRegistry interface {
	Lookup(bindingID string) (tools.DiskProvider, error)
}

// WorkIngress is the child-owned ingress port of LeafEnv.Ingress. It is a
// minimal subset of the host's agent.BatchWorkIngress (R11C): every host
// ingress value satisfies it, and the host recovers the full
// BatchWorkIngress at its callsites by type assertion.
type WorkIngress interface {
	// Registry returns the pinned registry of an identity (bridge wiring).
	Registry(registryID string) (*toolwrap.PolicyLeafRegistry, error)
}

// ExecutionOwnerKey is the child-owned form of one execution owner. The
// host adapter maps it onto its diskOwnerKey{kind: execution} 1:1.
type ExecutionOwnerKey struct {
	Instance  string
	BindingID string
	// RegistryID names the construction this owner needs.
	RegistryID string
}

// LeafPorts carries the host (package agent) capabilities the leaf
// executor needs. It is injected as a LeafEnv value field at construction
// (the host's newBatchExecutor adapter stamps env.Ports before calling
// NewExecutor); there is deliberately NO package-global host var. Every
// field must be non-nil on any env that reaches a leaf start.
type LeafPorts struct {
	// ValidateAgentRoleInput validates an agent leaf's raw model input
	// (host delegation_role.go).
	ValidateAgentRoleInput func(raw json.RawMessage) error
	// RoleContractAllowsTool reports the inherited role contract's tool
	// ceiling (host contract_bridge.go).
	RoleContractAllowsTool func(contract *session.RoleContract, name string) bool
	// WithSelectedRoleContract stamps the admitted role snapshot onto a run
	// context (host contract_bridge.go).
	WithSelectedRoleContract func(ctx context.Context, contract *session.RoleContract) context.Context
	// LeafRunContext rebuilds the pinned run context from the payload's
	// immutable policy transport (host batch_cli.go batchLeafRunContext).
	LeafRunContext func(base context.Context, p LeafPayload) context.Context
	// ErrDiskProviderUnavailable is the host sentinel returned when batch
	// work requires a process-bound disk binding that is no longer
	// registered; it never falls back to OS disk.
	ErrDiskProviderUnavailable error
	// AcquireExecutionOwner takes the R12-H2 §1.2 execution owner on the
	// host registry (diskOwnerKey{kind: diskOwnerExecution} 1:1).
	AcquireExecutionOwner func(reg DiskBindingRegistry, key ExecutionOwnerKey) error
	// ReleaseExecutionOwner releases that owner exactly once.
	ReleaseExecutionOwner func(reg DiskBindingRegistry, key ExecutionOwnerKey)
}

// ArgvOutputReader adapts a retained argv handle onto the jobbatch output
// reader seam (moved from agent.batchArgvOutputReader, batch_delivery.go).
type ArgvOutputReader struct{ process ArgvHandle }

func (r ArgvOutputReader) ReadOutput(ctx context.Context, cursor uint64) (jobbatch.OutputChunk, error) {
	return batchmeta.NewArgvOutputReader(r.process).ReadOutput(ctx, cursor)
}

// PolicyContext is the immutable executor-side policy transport: the
// trusted restricted-run and execution context of ONE invocation, carried in
// the task payload so concurrent calls with different folder scopes, disks or
// restricted toolsets never collide on a session-keyed lookup. It carries
// everything batch_exec_generic.go rebuilds from the caller context today
// (message id, image support, model name) plus the values it loses (the
// pinned registry identity, the folder scope, the restricted-run allowlist
// and the custom disk identity).
type PolicyContext struct {
	RegistryID     string                       `json:"registry_id"`
	MessageID      string                       `json:"message_id,omitempty"`
	SupportsImages bool                         `json:"supports_images,omitempty"`
	ModelName      string                       `json:"model_name,omitempty"`
	FolderScope    *permission.FolderScopeSpec  `json:"folder_scope,omitempty"`
	RunAllowlist   *permission.RunAllowlistSpec `json:"run_allowlist,omitempty"`
	CustomDisk     string                       `json:"custom_disk,omitempty"`
	DiskProvider   bool                         `json:"disk_provider,omitempty"`
	// DiskBindingID is the REQUIRED process-bound provider binding
	// (disk_provider_binding.go) when this invocation carries a custom
	// DiskProvider; empty means no custom disk. Liveness is the
	// executor's job; the ID flows into the canonical spec payload hash.
	DiskBindingID     string `json:"disk_binding_id,omitempty"`
	RestrictedToolset string `json:"restricted_toolset"`
	// ChildAsk marks a leaf of a durable batch: a restored toolset gives its
	// delegated agent ask_question as the first build did.
	ChildAsk bool `json:"child_ask,omitempty"`
	// WriteScope is the compiled write-scope spec of the enclosing run
	// (nil = unrestricted). It rides the durable payload so a rebuilt leaf
	// re-attaches the same scope to its CallOptions.
	WriteScope *writescope.Spec `json:"write_scope,omitempty"`
	// RoleContract is the trusted parent's immutable tool ceiling. It is
	// carried separately from a leaf's selected role snapshot and is never
	// populated from public request fields.
	RoleContract *session.RoleContract `json:"role_contract,omitempty"`
	// RunModels are the run's one-off model flags, by delegated role. The
	// executor's context does not descend from the run's, so they ride here.
	RunModels agentcall.RunDelegationModels `json:"run_models,omitempty"`
}

// DelegatedModels returns RunModels, nil for a nil policy.
func (p *PolicyContext) DelegatedModels() agentcall.RunDelegationModels {
	if p == nil {
		return nil
	}
	return p.RunModels
}
