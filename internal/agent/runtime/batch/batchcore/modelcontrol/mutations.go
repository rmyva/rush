package modelcontrol

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchcore"
	toolwrap "github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
)

type MutationRunner interface {
	Submit(context.Context, jobbatch.SubmitRequest) (jobbatch.ID, error)
	Add(context.Context, jobbatch.AddRequest) ([]jobbatch.ID, error)
}

type boundRunner interface {
	SubmitBound(context.Context, jobbatch.SubmitRequest) (jobbatch.ID, *jobbatch.Batch, error)
}

type releaseRunner interface {
	Release(context.Context, jobbatch.ID) error
}

type RootLeases struct {
	Matches func(jobbatch.ID, string, string) bool
	Acquire func(jobbatch.ID, string, string, string) error
	Release func(jobbatch.ID, string, string)
	Adopt   func(jobbatch.ID, <-chan struct{}, string, string, func(context.Context, jobbatch.ID) error) error
}

type MutationInvocation struct {
	SessionID, CallID, RegistryID, PolicyRegistryID, RestrictedToolset, DiskBindingID string
	AgentDepth, WaiterRank                                                            int
	AgentDepthSet                                                                     bool
	RoleConfig                                                                        *config.Config
	RoleContract                                                                      *coresession.RoleContract
}

type Mutations[I any] struct {
	Access  Access
	Runner  MutationRunner
	Probe   func(context.Context, sessionbatch.BatchLiveProbe) (string, bool, error)
	Deliver func(context.Context, jobbatch.ID, I) (fantasy.ToolResponse, error)
	Leases  RootLeases
	RunMu   *sync.Mutex

	Invocation       func(I) MutationInvocation
	Configure        func(*I, int, *config.Config)
	Validate         func(*I) error
	ParentRoleConfig func(context.Context) (*config.Config, bool)
	DefaultDepth     int
	Build            func(Spec, I, *toolwrap.PolicyLeafRegistry, int) (jobbatch.Spec, error)
	AdmitRoles       func(*config.Config, *coresession.RoleContract, jobbatch.Spec) (jobbatch.Spec, error)
	RewriteLeaf      RewriteLeaf
	ValidateSubmit   func(int, jobbatch.Spec) error
	ValidateAdd      func(int, jobbatch.ID, jobbatch.Spec, int, int) error
	Measure          func([]jobbatch.Spec) (int, int, error)
	StampCredentials func(context.Context, jobbatch.Spec) (jobbatch.Spec, error)
	Hash             func(jobbatch.Spec) string
	// Stamp resolves the invocation's OPTIONAL detached admission stamp
	// (LOCAL-Q phase 2, dormant). Nil resolver, or nil result, keeps every
	// hash and submission byte-identical to the historical unstamped path.
	Stamp                func(I) *jobbatch.AdmissionStamp
	ValidateResumeTarget func(context.Context, string) error

	RoleUnconfigured, DiskUnavailable, MissingCallID error
}

var batchModelRunFallbackMu sync.Mutex

// stampOf resolves the optional admission stamp; a nil resolver yields nil.
func (c Mutations[I]) stampOf(invocation I) *jobbatch.AdmissionStamp {
	if c.Stamp == nil {
		return nil
	}
	return c.Stamp(invocation)
}

func validateResumeTargets(ctx context.Context, spec jobbatch.Spec, validate func(context.Context, string) error) error {
	if spec.Task != nil {
		var payload struct {
			Tool  string          `json:"tool"`
			Input json.RawMessage `json:"input"`
		}
		if err := json.Unmarshal(spec.Task.Payload, &payload); err != nil {
			return fmt.Errorf("batch resume target: invalid leaf payload: %w", err)
		}
		if payload.Tool == "agent" {
			var input struct {
				ResumeSessionID string `json:"resume_session_id"`
			}
			if err := json.Unmarshal(payload.Input, &input); err != nil {
				return fmt.Errorf("batch resume target: invalid agent input: %w", err)
			}
			if input.ResumeSessionID != "" {
				if err := validate(ctx, input.ResumeSessionID); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if spec.Batch != nil {
		for _, child := range spec.Batch.Items {
			if err := validateResumeTargets(ctx, child, validate); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c Mutations[I]) prepare(ctx context.Context, invocation *I, requiresRoleConfig func(MutationInvocation) bool) (MutationInvocation, error) {
	inv := c.Invocation(*invocation)
	if !inv.AgentDepthSet {
		inv.AgentDepth = c.DefaultDepth
	}
	if inv.RoleConfig == nil {
		if cfg, ok := c.ParentRoleConfig(ctx); ok {
			inv.RoleConfig = cfg
		}
	}
	if inv.RoleConfig == nil {
		if requiresRoleConfig(inv) {
			return MutationInvocation{}, c.RoleUnconfigured
		}
		inv.RoleConfig = &config.Config{}
	}
	c.Configure(invocation, inv.AgentDepth, inv.RoleConfig)
	if err := c.Validate(invocation); err != nil {
		return MutationInvocation{}, err
	}
	return c.Invocation(*invocation), nil
}

func (c Mutations[I]) Run(ctx context.Context, invocation I, reg *toolwrap.PolicyLeafRegistry, raw Spec) (jobbatch.ID, error) {
	if c.Runner == nil || c.Probe == nil || c.Deliver == nil {
		return "", errors.New("batch runtime unavailable")
	}
	inv, err := c.prepare(ctx, &invocation, func(inv MutationInvocation) bool {
		return inv.RoleContract != nil || modelSpecHasCustomRole(raw)
	})
	if err != nil {
		return "", err
	}
	if inv.CallID == "" || reg == nil || inv.RegistryID != inv.PolicyRegistryID || !reg.HasToolset(inv.RestrictedToolset) {
		return "", c.MissingCallID
	}
	spec, err := c.Build(raw, invocation, reg, inv.AgentDepth)
	if err != nil {
		return "", err
	}
	spec, err = c.AdmitRoles(inv.RoleConfig, inv.RoleContract, spec)
	if err != nil {
		return "", err
	}
	if err := assignModelBatchCallIDs(&spec, inv.CallID, "run", c.RewriteLeaf); err != nil {
		return "", err
	}
	if c.ValidateResumeTarget != nil {
		if err := validateResumeTargets(ctx, spec, c.ValidateResumeTarget); err != nil {
			return "", err
		}
	}
	if err := c.ValidateSubmit(inv.WaiterRank, spec); err != nil {
		return "", err
	}
	// Hash the exact spec the adapter submits. Credential stamping adds a
	// CallCredentials marker to agent payloads, and the durable reservation
	// hashes that stamped spec; probing the unstamped form misses live retries.
	spec, err = c.StampCredentials(ctx, spec)
	if err != nil {
		return "", err
	}
	// Stamped probe hash (LOCAL-Q phase 2): MUST equal the reservation hash
	// (StampedEventSpecHash); nil stamp keeps the historical c.Hash rule.
	stamp := c.stampOf(invocation)
	if stamp != nil {
		if err := stamp.Valid(); err != nil {
			return "", fmt.Errorf("batch mutation: %w", err)
		}
	}
	inputHash := c.Hash(spec)
	if stamp != nil {
		inputHash = resume.StampedEventSpecHash(spec, stamp)
	}
	var runMu *sync.Mutex
	if c.RunMu != nil {
		runMu = c.RunMu
	} else {
		runMu = &batchModelRunFallbackMu
	}
	runMu.Lock()
	locked := true
	defer func() {
		if locked {
			runMu.Unlock()
		}
	}()
	liveRoot, attached, err := c.Probe(ctx, sessionbatch.BatchLiveProbe{
		Owner: inv.SessionID, Host: c.Access.host, RunnerID: c.Access.runnerID,
		ToolCallID: inv.CallID, InputHash: inputHash,
	})
	if err != nil {
		return "", fmt.Errorf("batch attach: %w", err)
	}
	if attached {
		if c.Leases.Matches == nil || !c.Leases.Matches(jobbatch.ID(liveRoot), inv.DiskBindingID, inv.RegistryID) {
			return "", c.DiskUnavailable
		}
		// P1-b: the reservation hash covers only the serialized spec, and a
		// logic definition is never serialized (TaskSpec.logic is internal),
		// so an identical payload with a changed only-`if` or only-`needs`
		// member hashes the same and would attach to the old graph. Compare
		// the requested definitions against the live root's durable logic
		// image before delivering.
		if err := c.verifyAttachedLogic(ctx, inv, raw, jobbatch.ID(liveRoot)); err != nil {
			return "", err
		}
		locked = false
		runMu.Unlock()
		resp, err := c.Deliver(ctx, jobbatch.ID(liveRoot), invocation)
		if err != nil {
			return "", err
		}
		if resp.IsError {
			return "", fmt.Errorf("batch delivery failed: %s", resp.Content)
		}
		return jobbatch.ID(liveRoot), nil
	}
	root := batchcore.RootID()
	// Reservation identity is the caller's tool-call ID, so matching retries
	// attach to the live root before attempting another Runner submission.
	request := jobbatch.SubmitRequest{Root: root, Spec: spec, Ref: inv.CallID, Stamp: stamp}
	// Root owner: acquired BEFORE Submit with the already-minted root ID;
	// it covers accepted-but-not-started children. Released on definite
	// rejection below; a successful Submit keeps it and the Done watcher
	// releases it when no further child can start.
	rootOwned := false
	if inv.RegistryID != "" {
		if c.Leases.Acquire == nil {
			return "", c.DiskUnavailable
		}
		if err := c.Leases.Acquire(root, inv.SessionID, inv.DiskBindingID, inv.RegistryID); err != nil {
			return "", err
		}
		rootOwned = true
	}
	releaseRoot := func() {
		if rootOwned {
			c.Leases.Release(root, inv.DiskBindingID, inv.RegistryID)
		}
	}
	var id jobbatch.ID
	var batch *jobbatch.Batch
	if rootOwned {
		bound, ok := c.Runner.(boundRunner)
		if !ok {
			releaseRoot()
			return "", c.DiskUnavailable
		}
		id, batch, err = bound.SubmitBound(ctx, request)
	} else {
		id, err = c.Runner.Submit(ctx, request)
	}
	if err != nil {
		releaseRoot()
		return "", err
	}
	if id != root {
		releaseRoot()
		return "", fmt.Errorf("runner root %q differs from requested %q", id, root)
	}
	if rootOwned {
		if batch == nil {
			releaseRoot()
			return "", c.DiskUnavailable
		}
		if batch.ID() != root {
			releaseRoot()
			return "", fmt.Errorf("runner root %q differs from requested %q", batch.ID(), root)
		}
		release, ok := c.Runner.(releaseRunner)
		if !ok {
			return "", c.DiskUnavailable
		}
		if err := c.Leases.Adopt(root, batch.Done(), inv.DiskBindingID, inv.RegistryID, release.Release); err != nil {
			return "", err
		}
	}
	locked = false
	runMu.Unlock()
	resp, err := c.Deliver(ctx, root, invocation)
	if err != nil {
		return "", err
	}
	if resp.IsError {
		return "", fmt.Errorf("batch delivery failed: %s", resp.Content)
	}
	return root, nil
}

func (c Mutations[I]) Add(ctx context.Context, caller, root, parent string, invocation I, reg *toolwrap.PolicyLeafRegistry, items []Item) ([]jobbatch.ID, error) {
	if c.Runner == nil || c.Access.store == nil {
		return nil, errors.New("batch runtime unavailable")
	}
	if caller == "" || caller != c.Invocation(invocation).SessionID || root == "" || len(items) == 0 {
		return nil, errors.New("batch_add requires caller, root and items")
	}
	inv, err := c.prepare(ctx, &invocation, func(inv MutationInvocation) bool {
		return slices.ContainsFunc(items, itemHasCustomRole) || inv.RoleContract != nil
	})
	if err != nil {
		return nil, err
	}
	s, err := c.Access.ReadAuthorized(ctx, caller, root)
	if err != nil {
		return nil, err
	}
	if s.Root.RootID != root || s.Root.Kind != "batch" || s.Root.HostID != c.Access.host || TerminalBatchStoreState(s.Root.State) {
		return nil, errors.New("batch_add requires live local owned root")
	}
	if c.Leases.Matches == nil || !c.Leases.Matches(jobbatch.ID(root), inv.DiskBindingID, inv.RegistryID) {
		return nil, c.DiskUnavailable
	}
	if parent == "" {
		parent = root
	}
	depths := map[string]int{root: 1}
	for progress := true; progress; {
		progress = false
		for _, n := range s.Nodes {
			if depths[n.NodeID] == 0 && n.ParentID.Valid {
				if d := depths[n.ParentID.String]; d > 0 {
					depths[n.NodeID] = d + 1
					progress = true
				}
			}
		}
	}
	depth := depths[parent]
	if depth == 0 {
		return nil, errors.New("batch_add parent not in root")
	}
	pn, ok := FindBatchNode(s.Nodes, parent)
	if !ok || pn.Kind != "batch" {
		return nil, errors.New("batch_add parent must be batch")
	}
	specs, err := BuildAddNodes(items, inv.AgentDepth, inv.CallID, func(raw Spec, depth int) (jobbatch.Spec, error) {
		return c.Build(raw, invocation, reg, depth)
	}, c.RewriteLeaf)
	if err != nil {
		return nil, err
	}
	for i := range specs {
		specs[i], err = c.AdmitRoles(inv.RoleConfig, inv.RoleContract, specs[i])
		if err != nil {
			return nil, err
		}
	}
	if c.ValidateResumeTarget != nil {
		for i := range specs {
			if err := validateResumeTargets(ctx, specs[i], c.ValidateResumeTarget); err != nil {
				return nil, err
			}
		}
	}
	used := len(s.Nodes)
	for i := range specs {
		spec := specs[i]
		if err := assignModelBatchCallIDs(&spec, inv.CallID, fmt.Sprintf("add-%d", i), c.RewriteLeaf); err != nil {
			return nil, err
		}
		if err := c.ValidateAdd(inv.WaiterRank, jobbatch.ID(root), spec, depth, used); err != nil {
			return nil, err
		}
		_, added, err := c.Measure([]jobbatch.Spec{spec})
		if err != nil {
			return nil, err
		}
		used += added
		specs[i] = spec
	}
	return c.Runner.Add(ctx, jobbatch.AddRequest{Parent: jobbatch.ID(parent), Items: specs, Ref: inv.CallID})
}

// verifyAttachedLogic refuses a live-root attach whose requested sibling
// logic does not match the root's durable logic image (P1-b, model-side
// only). The reservation hash covers only the serialized spec — TaskSpec's
// internal logic definition is never serialized — so a changed only-`if` or
// only-`needs` member, a definition moved to a different nested parent or
// ordinal, or a retry that REMOVED all logic fields all hash (or skip)
// identically and must not re-attach to the old graph. The requested rows
// carry the engine's own node IDs (build() rule: "<parent>.<1-based item
// ordinal>", nested batches included), definition version 1 like the
// durable writer, exact needs JSON and exact if presence+source; the
// comparison is the existing DB replay contract
// db.BatchLogicSubmitDefinitionsMatch (source-inspected, not modified):
// exact two-directional NodeID match against stored definitions EXCLUDING
// nodes introduced by a later batch_add (the durable Add delta), so an
// unchanged retry after an append still attaches. An empty requested set is
// accepted only when no original-submit definition is stored — a legacy
// retry of a no-logic root reads an empty image and attaches exactly as
// before, while a logic-free retry of a logic root is refused. The probe
// InputHash is never diverged from the reservation hash.
func (c Mutations[I]) verifyAttachedLogic(ctx context.Context, inv MutationInvocation, raw Spec, root jobbatch.ID) error {
	requested := requestedSubmitLogicDefs(string(root), raw)
	snap, err := c.Access.ReadAuthorized(ctx, inv.SessionID, string(root))
	if err != nil {
		if len(requested) == 0 {
			// Residual risk: an unreadable live root may contain logic. We
			// fail open only for a no-logic legacy retry to preserve the
			// historical attach contract; any logic-bearing request remains
			// fail-closed because its identity cannot be verified.
			return nil
		}
		return fmt.Errorf("batch attach: logic image unavailable: %w", err)
	}
	if len(snap.Logic.Definitions) == 0 && len(requested) == 0 {
		return nil // legacy no-logic attach, no logic rows anywhere
	}
	if !db.BatchLogicSubmitDefinitionsMatch(snap.Logic, requested) {
		return errors.New("batch attach: requested sibling logic differs from the live root's stored definitions")
	}
	return nil
}

// requestedSubmitLogicDefs rebuilds the definition rows the ORIGINAL Submit
// would have persisted for raw, with the engine's node-ID rule (engine.go
// build(): every item, task or batch, is "<parent>.<1-based ordinal>"
// starting at the root ID; nested batch items extend the parent path), the
// durable writer's needs encoding ("[]" for none), if presence+source and
// definition version 1. Logic members never sit on a batch container
// (BuildSpec rejects that placement), so only leaf items produce rows.
func requestedSubmitLogicDefs(root string, raw Spec) []db.BatchLogicDefinitionRow {
	var defs []db.BatchLogicDefinitionRow
	var walk func(items []Item, parent string)
	walk = func(items []Item, parent string) {
		for i, it := range items {
			id := fmt.Sprintf("%s.%d", parent, i+1)
			if it.Batch != nil {
				walk(it.Batch.Items, id)
				continue
			}
			if it.ID == nil && it.Needs == nil && it.If == nil {
				continue
			}
			name := ""
			if it.ID != nil {
				name = *it.ID
			}
			needs := "[]"
			if len(it.Needs) > 0 {
				if b, err := json.Marshal(it.Needs); err == nil {
					needs = string(b)
				}
			}
			row := db.BatchLogicDefinitionRow{NodeID: id, Name: name, NeedsJSON: needs, DefinitionVersion: 1}
			if it.If != nil {
				src := *it.If
				row.IfSource = &src
			}
			defs = append(defs, row)
		}
	}
	walk(raw.Items, root)
	return defs
}
