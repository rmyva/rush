// Package batchcli owns the installed batch CLI surface: submitting,
// polling, controlling and draining CLI-created batch roots. The component
// is receiver-agnostic — the agent package injects small ports over its
// root-private runtime state and keeps *BatchInstall itself.
package batchcli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchflow"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/google/uuid"
)

// Handle is the installed runner handle port: submission, additions and the
// in-process ownership views the CLI surface relies on.
type Handle interface {
	SubmitBound(ctx context.Context, req jobbatch.SubmitRequest) (jobbatch.ID, *jobbatch.Batch, error)
	Add(ctx context.Context, req jobbatch.AddRequest) ([]jobbatch.ID, error)
	RecordOwner(root jobbatch.ID, owner string, batch *jobbatch.Batch)
	OwnerFor(root jobbatch.ID) string
	BatchFor(root jobbatch.ID) *jobbatch.Batch
}

// Admission is the admission port: the leaf decoder, payload validators and
// the closed-over profile/budget admission check.
type Admission interface {
	// Admit applies the closed-over profile and runtime budgets, shifted by
	// the caller's depth/node adjustments (0, 0 for submits; negative deltas
	// for additions under an existing parent).
	Admit(waiter batchinst.RankContext, edges []batchinst.DependencyEdge, specs []jobbatch.Spec, depthAdjust, nodeAdjust int) error
	LeafTool() func(json.RawMessage) (string, error)
	OwnerPayloads(owner string, spec jobbatch.Spec) error
	RolePayloads(spec jobbatch.Spec) error
}

// Env is the runtime-environment port: identity, the live Runner, the output
// cache fallback, the root lease ledger and the CLI accepted-sequence store.
type Env interface {
	Ready() bool
	Runner() *jobbatch.Runner
	Host() string
	RunnerID() string
	CachedOutput(node jobbatch.ID, cursor uint64) (jobbatch.OutputChunk, bool)
	LeaseAcquire(root jobbatch.ID, owner string) error
	LeaseAdopt(root jobbatch.ID, done <-chan struct{}) error
	Accepted(requestID string) (int64, bool)
	RecordAccepted(requestID string, sequence int64)
}

// Service is the CLI component installed over the batch runner.
type Service struct {
	Handle    Handle
	Admission Admission
	Env       Env
	Pump      *session.BatchControlPump
}

// SubmitCLI submits an explicitly translated tree through the installed Runner.
func (s *Service) SubmitCLI(ctx context.Context, owner string, spec jobbatch.Spec) (*jobbatch.Batch, error) {
	return s.SubmitCLIRef(ctx, owner, spec, nil)
}

// SubmitCLIRef is SubmitCLI with a caller-chosen submit reference. ref receives
// the new root id and must return a reference that keeps the "batch-cli:" family
// prefix (such roots do not wake the owner) and is unique per root; nil keeps
// the default "batch-cli:<root>".
func (s *Service) SubmitCLIRef(ctx context.Context, owner string, spec jobbatch.Spec, ref func(root string) string) (*jobbatch.Batch, error) {
	return s.submitCLI(ctx, owner, spec, ref, nil)
}

// SubmitCLIStamped is SubmitCLIRef carrying an admitted admission stamp onto
// the frozen submission (LOCAL-Q durable lane). The stamp is validated here —
// the single-sourced rule is jobbatch.AdmissionStamp.Valid — BEFORE any
// admission side effect; a nil stamp keeps the unstamped path byte-identical.
func (s *Service) SubmitCLIStamped(ctx context.Context, owner string, spec jobbatch.Spec, ref func(root string) string, stamp *jobbatch.AdmissionStamp) (*jobbatch.Batch, error) {
	return s.submitCLI(ctx, owner, spec, ref, stamp)
}

func (s *Service) submitCLI(ctx context.Context, owner string, spec jobbatch.Spec, ref func(root string) string, stamp *jobbatch.AdmissionStamp) (*jobbatch.Batch, error) {
	if stamp != nil {
		if err := stamp.Valid(); err != nil {
			return nil, fmt.Errorf("batch CLI: invalid admission stamp: %w", err)
		}
	}
	if s == nil || s.Env == nil || s.Env.Runner() == nil || s.Handle == nil || !s.Env.Ready() || owner == "" {
		return nil, errors.New("batch CLI: installed runner, owner and batch root are required")
	}
	if spec.Batch == nil || spec.Task != nil {
		return nil, errors.New("batch CLI: installed runner, owner and batch root are required")
	}
	if err := s.Admission.OwnerPayloads(owner, spec); err != nil {
		return nil, err
	}
	if err := s.Admission.RolePayloads(spec); err != nil {
		return nil, err
	}
	_, _, leaves, err := batchinst.SpecNodes([]jobbatch.Spec{spec}, s.Admission.LeafTool())
	if err != nil {
		return nil, fmt.Errorf("batch CLI admission: %w", err)
	}
	if len(leaves) == 0 {
		return nil, errors.New("batch CLI: empty task tree is unsupported")
	}
	root := jobbatch.ID(uuid.NewString())
	submitRef := "batch-cli:" + string(root)
	if ref != nil {
		submitRef = ref(string(root))
		if !strings.HasPrefix(submitRef, "batch-cli:") || !strings.HasSuffix(submitRef, string(root)) || !jobbatch.ValidRef(submitRef) {
			return nil, errors.New("batch CLI: invalid submit reference")
		}
	}
	if err := s.Admission.Admit(batchinst.RankContext{Root: root}, nil, []jobbatch.Spec{spec}, 0, 0); err != nil {
		return nil, fmt.Errorf("batch CLI admission: %w", err)
	}
	_, batch, err := s.Handle.SubmitBound(ctx, jobbatch.SubmitRequest{Root: root, Spec: spec, Ref: submitRef, Stamp: stamp})
	if err != nil {
		return nil, err
	}
	if batch == nil {
		return nil, errors.New("batch CLI: runner returned no batch")
	}
	s.Handle.RecordOwner(root, owner, batch)
	// Record the CLI root's owning session in the lease ledger (owner-only
	// entry: no disk capability owner exists for CLI roots) and arm the Done
	// watcher so a settled root's owner entry does not linger — the watcher
	// releases the never-acquired caps key (a no-op) and forgets the entry.
	if err := s.Env.LeaseAcquire(root, owner); err != nil {
		return nil, fmt.Errorf("batch CLI: record root owner: %w", err)
	}
	_ = s.Env.LeaseAdopt(root, batch.Done())
	return batch, nil
}

// ErrCLIRootOwned refuses registering a root already owned by another
// session or with a different handle.
var ErrCLIRootOwned = errors.New("batch CLI: root is owned by another owner or handle")

// AttachCLIRoot registers an already-imported root handle with the installed
// CLI owner EXACTLY once: the owner-only root lease, the owner record and the
// Done watcher that releases the lease at Done, plus the installed control
// pump. Repeating the call with the same owner and handle is an idempotent
// no-op (no second lease/watcher/record); another owner or handle is
// ErrCLIRootOwned. Dormant PORT-E entry.
func (s *Service) AttachCLIRoot(ctx context.Context, owner string, batch *jobbatch.Batch) error {
	if s == nil || s.Env == nil || s.Handle == nil || s.Env.Runner() == nil || !s.Env.Ready() || owner == "" || batch == nil {
		return errors.New("batch CLI: installed runner, owner and batch root are required")
	}
	if batch.ID() == "" {
		return errors.New("batch CLI: empty batch root")
	}
	if s.Pump == nil {
		return errors.New("batch CLI: control pump unavailable")
	}
	root := batch.ID()
	if existing := s.Handle.OwnerFor(root); existing != "" {
		if existing != owner || s.Handle.BatchFor(root) != batch {
			return fmt.Errorf("%w: %s", ErrCLIRootOwned, root)
		}
		return nil
	}
	if err := s.Env.LeaseAcquire(root, owner); err != nil {
		return fmt.Errorf("batch CLI: record root owner: %w", err)
	}
	s.Handle.RecordOwner(root, owner, batch)
	_ = s.Env.LeaseAdopt(root, batch.Done())
	return nil
}

func (s *Service) OwnsCLI(root jobbatch.ID) bool {
	return s != nil && s.Handle != nil && s.Handle.OwnerFor(root) != ""
}

func (s *Service) CLIOwner(root jobbatch.ID) string {
	if s == nil || s.Handle == nil {
		return ""
	}
	return s.Handle.OwnerFor(root)
}

func (s *Service) CommitControl(ctx context.Context, request db.BatchControlRequest) (session.BatchControlAccepted, error) {
	if s == nil || s.Env == nil || s.Env.Runner() == nil || !s.Env.Ready() {
		return session.BatchControlAccepted{}, errors.New("batch CLI: runtime unavailable")
	}
	if request.HostID != s.Env.Host() || request.RunnerID != s.Env.RunnerID() || s.CLIOwner(jobbatch.ID(request.RootID)) != request.OwnerSessionID {
		return session.BatchControlAccepted{}, session.ErrBatchControlStale
	}
	if seq, ok := s.Env.Accepted(request.RequestID); ok {
		return session.BatchControlAccepted{Code: "accepted", Sequence: seq}, nil
	}
	runner := s.Env.Runner()
	snapshot, err := runner.Snapshot(ctx, jobbatch.ID(request.RootID))
	if err != nil {
		return session.BatchControlAccepted{}, err
	}
	found := snapshot.Node.ID == jobbatch.ID(request.NodeID)
	terminal := found && batchflow.IsTerminalBatchState(snapshot.Node.State)
	for _, node := range snapshot.Descendants {
		if node.ID == jobbatch.ID(request.NodeID) {
			found = true
			terminal = batchflow.IsTerminalBatchState(node.State)
			break
		}
	}
	if !found {
		return session.BatchControlAccepted{}, session.ErrBatchControlStale
	}
	if terminal {
		return session.BatchControlAccepted{Code: "terminal", Sequence: int64(snapshot.Sequence)}, nil
	}
	if err = runner.Stop(ctx, jobbatch.ID(request.NodeID)); err != nil {
		return session.BatchControlAccepted{}, err
	}
	snapshot, err = runner.Snapshot(ctx, jobbatch.ID(request.RootID))
	if err != nil {
		return session.BatchControlAccepted{}, err
	}
	if snapshot.Sequence <= 0 {
		return session.BatchControlAccepted{}, errors.New("batch CLI: invalid committed sequence")
	}
	s.Env.RecordAccepted(request.RequestID, int64(snapshot.Sequence))
	return session.BatchControlAccepted{Code: "accepted", Sequence: int64(snapshot.Sequence)}, nil
}

func (s *Service) PumpCLIControls(ctx context.Context, owner string, root jobbatch.ID) error {
	if s == nil || s.Pump == nil {
		return errors.New("batch CLI: control pump unavailable")
	}
	_, err := s.Pump.Pump(ctx, owner, string(root))
	return err
}

func (s *Service) RetainCLIConstruction(root jobbatch.ID, release func()) error {
	if s == nil || s.Handle == nil || release == nil {
		return errors.New("batch CLI: construction retention unavailable")
	}
	batch := s.Handle.BatchFor(root)
	if batch == nil {
		return errors.New("batch CLI: root is not owned by this installed Runner")
	}
	go func() {
		<-batch.Done()
		release()
	}()
	return nil
}

func (s *Service) CLIOutput(ctx context.Context, owner string, root, node jobbatch.ID) (jobbatch.OutputChunk, error) {
	if s == nil || s.Handle == nil || s.Env == nil || s.Env.Runner() == nil || s.CLIOwner(root) != owner {
		return jobbatch.OutputChunk{}, errors.New("batch CLI: root is not owned by this session")
	}
	chunk, err := s.Env.Runner().Output(ctx, node, 0)
	if err == nil {
		return chunk, nil
	}
	if !errors.Is(err, jobbatch.ErrReleased) {
		return jobbatch.OutputChunk{}, err
	}
	cached, ok := s.Env.CachedOutput(node, 0)
	if !ok {
		return jobbatch.OutputChunk{}, batchflow.ErrBatchCLIOutputExpired
	}
	return cached, nil
}

func (s *Service) ReleaseCLIAfterResult(root jobbatch.ID) error {
	if s == nil || s.Handle == nil || s.Env == nil || s.Env.Runner() == nil {
		return errors.New("batch CLI: runtime unavailable")
	}
	batch := s.Handle.BatchFor(root)
	if batch == nil {
		return errors.New("batch CLI: root is not owned by this installed Runner")
	}
	if _, err := batch.Wait(context.Background()); err != nil {
		return err
	}
	if err := s.Env.Runner().Release(context.Background(), root); err != nil && !errors.Is(err, jobbatch.ErrReleased) {
		return err
	}
	return nil
}

func (s *Service) WaitCLI(ctx context.Context, root jobbatch.ID) (jobbatch.Summary, error) {
	if s == nil || s.Handle == nil {
		return jobbatch.Summary{}, errors.New("batch CLI: runtime unavailable")
	}
	batch := s.Handle.BatchFor(root)
	if batch == nil {
		return jobbatch.Summary{}, errors.New("batch CLI: root is not owned by this installed Runner")
	}
	return batch.Wait(ctx)
}

// AddCLI admits additions only for roots created by this exact install.
func (s *Service) AddCLI(ctx context.Context, root, parent jobbatch.ID, items []jobbatch.Spec) error {
	if s == nil || s.Env == nil || s.Env.Runner() == nil || s.Handle == nil || !s.Env.Ready() {
		return errors.New("batch CLI: runtime unavailable")
	}
	owner := s.Handle.OwnerFor(root)
	if owner == "" {
		return errors.New("batch CLI: root is not owned by this installed runtime")
	}
	if len(items) == 0 {
		return errors.New("batch CLI: add requires items")
	}
	runner := s.Env.Runner()
	snapshot, err := runner.Snapshot(ctx, root)
	if err != nil {
		return err
	}
	parentDepth := 0
	nodes := make(map[jobbatch.ID]jobbatch.NodeView, 1+len(snapshot.Descendants))
	nodes[snapshot.Node.ID] = snapshot.Node
	for _, node := range snapshot.Descendants {
		nodes[node.ID] = node
	}
	if _, ok := nodes[parent]; !ok {
		return errors.New("batch CLI: parent is not in the requested root")
	}
	for current := parent; current != ""; {
		node, ok := nodes[current]
		if !ok {
			return errors.New("batch CLI: parent ancestry is incomplete")
		}
		parentDepth++
		current = node.Parent
	}
	for _, item := range items {
		if err := s.Admission.OwnerPayloads(owner, item); err != nil {
			return err
		}
		if err := s.Admission.RolePayloads(item); err != nil {
			return err
		}
	}
	if err := s.Admission.Admit(batchinst.RankContext{Root: root}, nil, items, -parentDepth, -(1 + len(snapshot.Descendants))); err != nil {
		return fmt.Errorf("batch CLI add admission: %w", err)
	}
	_, err = s.Handle.Add(ctx, jobbatch.AddRequest{Parent: parent, Items: items, Ref: "batch-cli-add:" + string(root)})
	return err
}
