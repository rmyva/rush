package jobbatch

// Step 0 is deliberately RESTING-ONLY: recovery/settlement must retire live
// executors and classify in-flight nodes before constructing this image. Import
// never assigns physical dispatch identities, starts work, or fabricates park
// receipts. It restores the complete tree/floors and dormant, quiesced park
// receipts; ordinary admission remains an explicit later Runner operation.
//
// IMPORTED: node structure/specification, saved state/cause/outcome/control,
// logical tokens/attempt counts, validated dormant park values and floors.
// NOT IMPORTED: live executors, process ids, feed history, answer bytes,
// notice/debt history, or physical dispatch identities.
// REFUSED before mutation: malformed trees/state, active task leaves without
// a dormant park, and charged/nonquiesced/non-W-or-A park receipts. Failed
// seeding restores the pre-import Engine checkpoint exactly.
//
// Terminal node values win verbatim (including Outcome.State == StateSkipped);
// stale optional park data is ignored because terminal handling precedes park
// seeding. Active batch states are preserved. Parked W/A leaves remain dormant;
// a parked leaf with charged or nonquiesced attempt data is refused before the
// seed path, rather than converted into a fabricated interrupted outcome.
//
// Sequence floors are seeded at imported values, so new transitions and
// tokens are strictly above the corresponding floors; a floor at the counter
// limit is refused (the next transition would wrap). Child ids must be the
// Engine's own "parent.ordinal", so a later Add can never reuse an imported id.
// Receipts of terminal leaves are history: never validated, never seeding floors.

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/PHPCraftdream/rush/internal/session/jobbatch/park"
)

// Typed, mutually distinct import refusals (errors.Is). Park-image failures
// pass through the park sentinels (park.ErrUnknownVersion, ...ErrMissingParts,
// ...ErrSavedImageCorrupt, ...ErrCursorOutside, ...ErrEpochBelowFloor,
// ...ErrSeqBelowFloor, ...ErrProjectionBelowFloor) wrapped with the node id.
var (
	ErrAdoptBrokenTree = errors.New("jobbatch: adopt: broken tree")
	ErrAdoptOverLimits = errors.New("jobbatch: adopt: over limits")
	ErrAdoptState      = errors.New("jobbatch: adopt: invalid imported state")
	ErrAdoptNonEmpty   = errors.New("jobbatch: adopt: runner not empty")
	ErrAdoptInFlight   = errors.New("jobbatch: adopt: live task attempt in flight")
	// PORT-C3 import refusals, distinct from the ones above.
	ErrAdoptPresent = errors.New("jobbatch: adopt: root already present in this runner")
	// ErrAdoptHandedOff refuses importing a root THIS Runner handed off
	// itself: the detached tombstone stays, and a process never resumes a
	// root it handed off (host identity is process-wide).
	ErrAdoptHandedOff = errors.New("jobbatch: adopt: a process never resumes a root it handed off")
)

// AdoptedNode is one saved node of an adopted root, as a plain value.
type AdoptedNode struct {
	ID       ID
	Parent   ID
	Ordinal  int
	Spec     Spec
	State    State
	Cause    Cause
	Outcome  Outcome
	Token    uint64 // Saved logical admission token; preserved, never reused physically.
	Attempts int
	// Control state columns of batch_nodes (stop-control gate of the saved
	// attempt); preserved exactly, never fabricated.
	Control        ControlState
	ControlError   string
	ControlPending bool
	Park           *park.SavedImage
	// ResumePending is the persisted Engine admission latch: true only after C.
	// It distinguishes consumed A (Pending after a capacity refusal) from an
	// accepted but unconsumed A (Running); phase alone cannot do so.
	ResumePending bool
	Announced     bool
}

// AdoptedRoot is the complete import image of one adopted root.
type AdoptedRoot struct {
	RootID ID
	// Epoch is a receiving-host callback fence, not a physical dispatch identity.
	// The receiver allocates all dispatch ids; saved DispatchID fields are only
	// validated park provenance and never identify new attempts.
	Epoch         uint64
	DispatchID    string
	DispatchFloor uint64 // Receiver-local dispatch ids restart above it; saved ids are never reused.
	// SeqFloor is the imported engine-sequence floor; TokenFloor the
	// imported logical-token floor; ProjectionFloor the imported
	// projection/runner-sequence floor; ParkSeqFloor the imported QUESTION
	// sequence floor the park validator clears per parked leaf. The Engine
	// is seeded AT the floors, so the first new transition/token lands
	// strictly above.
	SeqFloor        uint64
	TokenFloor      uint64
	ProjectionFloor uint64
	ParkSeqFloor    uint64
	// RootSequence is the root's last committed store revision (the
	// root_sequence column of its root row); the Runner seeds its per-root
	// revision map from it so a handoff commits at the observed revision.
	// The PORT-C3 import increment fills it from the image.
	RootSequence uint64
	Nodes        []AdoptedNode
}

// importAdopted is the dormant entry used by the existing import tests: it
// validates the whole image, then rebuilds the Engine on the owner loop. It
// never dispatches, never starts work, and appends no feed record; on any
// refusal the Runner is byte-for-byte what it was.
func (r *Runner) importAdopted(ctx context.Context, image AdoptedRoot) error {
	return r.request(ctx, &runnerRequest{op: runnerRequestAdopt, adopt: &image}).err
}

// ImportAdopted is the exported PORT-C3 entry over the dormant import path.
// It returns the Runner's OWN Batch handle of the imported root
// (r.batches[root]), never a fresh one. Every refusal leaves the Runner and
// its store untouched: a root already present in this Runner, a closing or
// faulted Runner, and a root this Runner handed off itself (the detached
// tombstone stays: a process never resumes a root it handed off). The
// import dispatches nothing, appends no feed record, calls no commit hook
// and writes no store row.
func (r *Runner) ImportAdopted(ctx context.Context, image *AdoptedRoot) (*Batch, error) {
	if image == nil {
		return nil, fmt.Errorf("%w: nil image", ErrAdoptState)
	}
	if err := r.FaultErr(); err != nil {
		return nil, err
	}
	if r.isClosed() {
		return nil, r.resultAfterFault(ErrClosed)
	}
	r.mu.Lock()
	handedOff := r.detached[image.RootID]
	r.mu.Unlock()
	if handedOff {
		return nil, fmt.Errorf("%w: %s", ErrAdoptHandedOff, image.RootID)
	}
	a := r.request(ctx, &runnerRequest{op: runnerRequestAdopt, adopt: image})
	return a.batch, a.err
}

// runnerRequestAdoptReady is the read-only PORT-E adopt-precondition probe
// (explicit value: it must not disturb the runnerRequestOp iota constants).
const runnerRequestAdoptReady runnerRequestOp = 200

func (r *Runner) adoptReadyOnLoop() error {
	if err := r.FaultErr(); err != nil {
		return err
	}
	if r.closing || r.finalApplied {
		return ErrClosing
	}
	if len(r.engine.roots) > 0 || len(r.engine.nodes) > 0 || len(r.batches) > 0 {
		return ErrAdoptNonEmpty
	}
	return nil
}

// AdoptReady reports the read-only ImportAdopted preconditions: a live,
// EMPTY Runner (no roots, nodes or handles). It writes and dispatches nothing.
func (r *Runner) AdoptReady(ctx context.Context) error {
	if err := r.FaultErr(); err != nil {
		return err
	}
	if r.isClosed() {
		return r.resultAfterFault(ErrClosed)
	}
	return r.request(ctx, &runnerRequest{op: runnerRequestAdoptReady}).err
}

// importAdoptedOnLoop runs the import on the owner loop (handleRequest) and
// returns the published Batch handle of the imported root.
func (r *Runner) importAdoptedOnLoop(image *AdoptedRoot) (*Batch, error) {
	if err := r.FaultErr(); err != nil {
		return nil, err
	}
	if r.closing {
		return nil, ErrClosing
	}
	// PORT-C3: the presence refusal is per ROOT, not Runner-wide; other
	// roots (or a detached handoff tombstone) never refuse a different root.
	if _, present := r.batches[image.RootID]; present || r.engine.known[image.RootID] {
		return nil, fmt.Errorf("%w: %s", ErrAdoptPresent, image.RootID)
	}
	if err := r.validateAdopted(image); err != nil {
		return nil, err
	}
	undo := r.engine.checkpoint()
	priorSeq, hadSeq := r.rootSequences[image.RootID]
	priorEpoch, hadEpoch := r.adoptEpochs[image.RootID]
	priorFloor, hadFloor := r.adoptDispatchFloors[image.RootID]
	priorDispatch := r.nextDispatchID
	priorParks, addedParks := make(map[ID]park.SavedImage), make(map[ID]bool)
	for i := range image.Nodes {
		n := &image.Nodes[i]
		if n.Park == nil || n.State.Terminal() {
			continue
		}
		addedParks[n.ID] = true
		if p, ok := r.adoptParks[n.ID]; ok {
			priorParks[n.ID] = p
		}
	}
	if err := r.seedAdopted(image); err != nil {
		// Atomicity: no partially imported state survives, including the
		// per-root adoption maps.
		undo.restore(r.engine)
		// The revision write precedes the seed fault probe; roll it back too.
		if hadSeq {
			r.rootSequences[image.RootID] = priorSeq
		} else {
			delete(r.rootSequences, image.RootID)
		}
		if hadEpoch {
			r.adoptEpochs[image.RootID] = priorEpoch
		} else {
			delete(r.adoptEpochs, image.RootID)
		}
		if hadFloor {
			r.adoptDispatchFloors[image.RootID] = priorFloor
		} else {
			delete(r.adoptDispatchFloors, image.RootID)
		}
		r.nextDispatchID = priorDispatch
		for id := range addedParks {
			if p, ok := priorParks[id]; ok {
				r.adoptParks[id] = p
			} else {
				delete(r.adoptParks, id)
			}
		}
		return nil, err
	}
	r.publishAdopted(image)
	return r.batches[image.RootID], nil
}

// validateAdopted checks the complete image WITHOUT mutating anything.
// It is INDEPENDENT of the order of image.Nodes: structure, ordinals,
// depth and cycles are computed from parent/ordinal fields over maps.
// Order: identity, per-node id/token/spec/state, per-parent ordinals,
// reachability/depth from the root, then every parked leaf through
// park.ValidateSavedImage plus node/root token and epoch match.
func (r *Runner) validateAdopted(image *AdoptedRoot) error {
	if len(r.engine.roots) > 0 || len(r.engine.nodes) > 0 || len(r.batches) > 0 {
		return fmt.Errorf("%w: import needs a fresh Runner", ErrAdoptNonEmpty)
	}
	if image.RootID == "" || strings.Contains(string(image.RootID), ".") || image.Epoch == 0 || image.DispatchID == "" || len(image.Nodes) == 0 {
		return fmt.Errorf("%w: root identity", park.ErrMissingParts)
	}
	byID := make(map[ID]*AdoptedNode, len(image.Nodes))
	tokens := make(map[uint64]ID, len(image.Nodes))
	kids := make(map[ID][]*AdoptedNode, len(image.Nodes))
	count := 0
	for i := range image.Nodes {
		n := &image.Nodes[i]
		if n.ID == "" || byID[n.ID] != nil || tokens[n.Token] != "" && n.Token != 0 {
			return fmt.Errorf("%w: node id %q", ErrAdoptBrokenTree, n.ID)
		}
		byID[n.ID] = n
		tokens[n.Token] = n.ID
		count++
		if count > r.maxNodes {
			return fmt.Errorf("%w: %d nodes", ErrAdoptOverLimits, count)
		}
		if err := adoptValidateSpec(n.Spec); err != nil {
			return err
		}
		if err := adoptValidateState(n); err != nil {
			return err
		}
		if err := adoptValidateControl(n); err != nil {
			return err
		}
		if n.Token > image.TokenFloor {
			return fmt.Errorf("%w: token %d above floor at %q", ErrAdoptBrokenTree, n.Token, n.ID)
		}
	}
	root := byID[image.RootID]
	if root == nil || root.Parent != "" || root.Ordinal != 0 {
		return fmt.Errorf("%w: missing root %q", ErrAdoptBrokenTree, image.RootID)
	}
	if root.State.Terminal() {
		return fmt.Errorf("%w: terminal root", ErrAdoptState)
	}
	if root.Spec.Batch == nil {
		return fmt.Errorf("%w: root %q is not a batch", ErrAdoptBrokenTree, image.RootID)
	}
	// The next transition and token must not wrap around.
	if image.SeqFloor == math.MaxUint64 || image.ProjectionFloor == math.MaxUint64 || image.TokenFloor == math.MaxUint64 || image.DispatchFloor == math.MaxUint64 {
		return fmt.Errorf("%w: floor at the counter limit", ErrAdoptOverLimits)
	}
	// Children and unique ordinals per parent, order-free.
	for i := range image.Nodes {
		n := &image.Nodes[i]
		if n == root {
			continue
		}
		p := byID[n.Parent]
		if p == nil {
			return fmt.Errorf("%w: missing parent %q of %q", ErrAdoptBrokenTree, n.Parent, n.ID)
		}
		if p.Spec.Task != nil {
			return fmt.Errorf("%w: parent %q of %q", ErrAdoptBrokenTree, n.Parent, n.ID)
		}
		// The Engine names child i of p as "p.i"; a later Add would otherwise
		// reuse an imported id and overwrite its node.
		if n.ID != ID(fmt.Sprintf("%s.%d", n.Parent, n.Ordinal)) {
			return fmt.Errorf("%w: node id %q is not %s.%d", ErrAdoptBrokenTree, n.ID, n.Parent, n.Ordinal)
		}
		kids[n.Parent] = append(kids[n.Parent], n)
	}
	// Order-free input: sort each parent's children by Ordinal so every
	// per-parent pass below — the sequential child-order validation in
	// particular — reads the saved sibling order, never the input slice order.
	for _, list := range kids {
		sort.Slice(list, func(i, j int) bool { return list[i].Ordinal < list[j].Ordinal })
	}
	for parent, list := range kids {
		seen := make(map[int]bool, len(list))
		for _, n := range list {
			if seen[n.Ordinal] {
				return fmt.Errorf("%w: duplicate ordinal %d of %q under %q", ErrAdoptBrokenTree, n.Ordinal, n.ID, parent)
			}
			seen[n.Ordinal] = true
		}
		for o := 1; o <= len(list); o++ {
			if !seen[o] {
				return fmt.Errorf("%w: ordinal gap %d under %q", ErrAdoptBrokenTree, o, parent)
			}
		}
	}
	// Reachability and depth from the root over kids (cycle fence: every
	// node must be reached within the count; a cycle is unreachable).
	depth := make(map[ID]int, len(image.Nodes))
	depth[image.RootID] = 1
	queue := []ID{image.RootID}
	visited := 1
	for len(queue) > 0 {
		p := queue[0]
		queue = queue[1:]
		for _, c := range kids[p] {
			d := depth[p] + 1
			if d > r.maxDepth {
				return fmt.Errorf("%w: depth %d at %q", ErrAdoptOverLimits, d, c.ID)
			}
			depth[c.ID] = d
			queue = append(queue, c.ID)
			visited++
		}
	}
	if visited != len(image.Nodes) {
		return fmt.Errorf("%w: cycle or unreachable node under %q", ErrAdoptBrokenTree, image.RootID)
	}
	for i := range image.Nodes {
		n := &image.Nodes[i]
		if n.State.Terminal() && n.Spec.Batch != nil && hasNonterminalChild(byID, n.ID) {
			return fmt.Errorf("%w: terminal batch %q has nonterminal child", ErrAdoptState, n.ID)
		}
		if n.Spec.Batch != nil && n.Spec.Batch.Mode == ModeSequential && n.Cause == CauseNone {
			seenNonterminal := false
			for _, c := range kids[n.ID] {
				if !c.State.Terminal() {
					if seenNonterminal && (c.State != StatePending || c.Park != nil) {
						return fmt.Errorf("%w: sequential child order at %q", ErrAdoptState, c.ID)
					}
					seenNonterminal = true
				}
			}
		}
	}

	// projection) through the pure park validator, and matches the adopted
	// node's token and the adoption epoch, before any mutation.
	for i := range image.Nodes {
		n := &image.Nodes[i]
		if n.State.Terminal() && n.Park != nil {
			// Terminal node values win; stale park data is deliberately ignored.
			continue
		}
		if n.Spec.Task != nil && n.State.Active() && n.Park == nil {
			return fmt.Errorf("%w: active task %q has no parked receipt", ErrAdoptInFlight, n.ID)
		}
		if n.Park == nil {
			continue
		}
		if n.Spec.Task == nil {
			return fmt.Errorf("%w: park on batch at %q", ErrAdoptState, n.ID)
		}
		if n.Park.Image.Charged || !n.Park.Image.Quiesced || (n.Park.Image.Phase != park.PhaseWaiting && n.Park.Image.Phase != park.PhaseAnswered) {
			return fmt.Errorf("%w: park not dormant at %q", ErrAdoptInFlight, n.ID)
		}
		if n.State != StateRunning && !(n.State == StatePending && n.ResumePending && n.Park.Image.Phase == park.PhaseAnswered) {
			return fmt.Errorf("%w: invalid parked state at %q", ErrAdoptInFlight, n.ID)
		}
		if n.ResumePending && n.Park.Image.Phase != park.PhaseAnswered {
			return fmt.Errorf("%w: invalid pending continuation %q", ErrAdoptInFlight, n.ID)
		}
		floor := park.AdoptFloor{Epoch: image.Epoch, Seq: image.ParkSeqFloor, Projection: image.ProjectionFloor}
		if err := park.ValidateSavedImage(*n.Park, floor); err != nil {
			return fmt.Errorf("jobbatch: adopt: node %s: %w", n.ID, err)
		}
		if n.Park.ProjectionSeq == math.MaxUint64 {
			return fmt.Errorf("%w: park projection at the counter limit at %q", ErrAdoptOverLimits, n.ID)
		}
		if n.Park.Epoch != image.Epoch || n.Park.Image.RootID != string(image.RootID) || n.Park.Image.NodeID != string(n.ID) || n.Park.Image.Token != n.Token {
			return fmt.Errorf("%w: park identity at %q", ErrAdoptState, n.ID)
		}
	}
	return nil
}

func hasNonterminalChild(nodes map[ID]*AdoptedNode, id ID) bool {
	for _, n := range nodes {
		if n.Parent == id && !n.State.Terminal() {
			return true
		}
	}
	return false
}

func adoptValidateSpec(s Spec) error {
	if (s.Task == nil) == (s.Batch == nil) {
		return fmt.Errorf("%w: exactly one of task/batch", ErrAdoptState)
	}
	if s.Task != nil {
		if s.Task.Kind == "" || s.Task.Timeout < 0 {
			return fmt.Errorf("%w: task spec", ErrAdoptState)
		}
		return nil
	}
	b := *s.Batch
	if b.Mode != ModeParallel && b.Mode != ModeSequential {
		return fmt.Errorf("%w: batch mode", ErrAdoptState)
	}
	if b.Notify != "" && b.Notify != NotifyAll && b.Notify != NotifyEach {
		return fmt.Errorf("%w: batch notify", ErrAdoptState)
	}
	if b.MaxParallel < 0 {
		return fmt.Errorf("%w: batch max_parallel", ErrAdoptState)
	}
	if b.Mode == ModeParallel && b.OnFail != "" {
		return fmt.Errorf("%w: parallel on_fail", ErrAdoptState)
	}
	if b.Mode == ModeSequential && b.OnFail != OnFailStop && b.OnFail != OnFailContinue && b.OnFail != "" {
		return fmt.Errorf("%w: sequential on_fail", ErrAdoptState)
	}
	if b.Mode == ModeSequential && b.MaxParallel > 1 {
		return fmt.Errorf("%w: sequential max_parallel", ErrAdoptState)
	}
	return nil
}

// adoptValidateState accepts exactly, per actual Engine/store semantics: any
// terminal state with its saved outcome VERBATIM (a terminal batch node may
// carry empty result fields; a cause may win over the result state, so
// Outcome.State is not forced equal to Node.State; only a NONTERMINAL
// outcome value is corrupt), StatePending without an outcome, or any active
// state. Active task leaves without a dormant park image are refused.
func adoptValidateState(n *AdoptedNode) error {
	if n.Cause != CauseNone && n.Cause != CauseStop && n.Cause != CauseTimeout && n.Cause != CauseHostClosing && n.Cause != CauseStopOnFail {
		return fmt.Errorf("%w: cause %q at %q", ErrAdoptState, n.Cause, n.ID)
	}
	if n.State.Terminal() {
		if n.Outcome.State != "" && !n.Outcome.State.Reportable() && n.Outcome.State != StateSkipped {
			return fmt.Errorf("%w: outcome state at %q", ErrAdoptState, n.ID)
		}
		return nil
	}
	if n.State == StatePending {
		if n.Outcome.State != "" || n.Outcome.Code != "" {
			return fmt.Errorf("%w: outcome on pending %q", ErrAdoptState, n.ID)
		}
		return nil
	}
	if !n.State.Active() {
		return fmt.Errorf("%w: state %q at %q", ErrAdoptState, n.State, n.ID)
	}
	return nil
}

// adoptValidateControl accepts the saved control columns verbatim: any
// valid ControlState (or empty), with error/pending only where the Engine
// keeps them — on a task leaf. A batch node never holds a live control.
func adoptValidateControl(n *AdoptedNode) error {
	switch n.Control {
	case "", ControlNone, ControlPending, ControlAcked, ControlFailed:
	default:
		return fmt.Errorf("%w: control %q at %q", ErrAdoptState, n.Control, n.ID)
	}
	if n.Spec.Task == nil && (n.Control != "" && n.Control != ControlNone || n.ControlError != "" || n.ControlPending) {
		return fmt.Errorf("%w: control on batch %q", ErrAdoptState, n.ID)
	}
	return nil
}

// seedAdopted rebuilds the Engine forest. Every fallible check has already
// run; the only failure path is the instance-local test fault probe, which
// fires AFTER at least one Engine mutation (nodes and floors are seeded
// first) so the caller's checkpoint restore provably rolls back real
// imported state.
func (r *Runner) seedAdopted(image *AdoptedRoot) error {
	byID := make(map[ID]*treeNode, len(image.Nodes))
	kids := make(map[ID][]*treeNode, len(image.Nodes))
	for i := range image.Nodes {
		n := &image.Nodes[i]
		t := &treeNode{accepted: true, view: NodeView{
			ID: n.ID, Parent: n.Parent, Ordinal: n.Ordinal, State: n.State, Cause: n.Cause,
			Outcome: n.Outcome, Token: n.Token, Attempts: n.Attempts,
			Control: n.Control, ControlError: n.ControlError, ControlPending: n.ControlPending,
		}}
		if s := n.Spec.Task; s != nil {
			task := *s
			t.task = &task
			t.view.Kind, t.view.Group = KindTask, task.Group
		} else {
			b := *n.Spec.Batch
			if b.Notify == "" {
				b.Notify = NotifyAll
			}
			if b.Mode == ModeSequential && b.OnFail == "" {
				b.OnFail = OnFailStop
			}
			t.view.Kind, t.view.Mode, t.view.OnFail, t.view.Notify, t.view.MaxParallel = KindBatch, b.Mode, b.OnFail, b.Notify, b.MaxParallel
		}
		switch {
		case n.State.Terminal(), n.State == StatePending && n.Park == nil:
			// Terminal nodes import EXACTLY as saved; stale park data is ignored.
		case n.Park != nil:
			// Validated parked leaf, dormant and uncharged.
			if n.Park.Image.Attempt().Charged || !n.Park.Image.Quiesced || (n.Park.Image.Phase != park.PhaseWaiting && n.Park.Image.Phase != park.PhaseAnswered) {
				return fmt.Errorf("%w: park image is not dormant at %q", ErrAdoptInFlight, n.ID)
			}
			att := n.Park.Image.Attempt()
			r.engine.parkSetAttempt(t, &att)
			r.engine.parkSetResume(t, n.ResumePending)
			if n.ResumePending {
				t.view.State = n.State
			} else {
				t.view.State = StateRunning
			}
		default:
			// Nonterminal batch state is preserved exactly; leaves were refused above.
			if t.task == nil {
				break
			}
			return fmt.Errorf("%w: active task %q", ErrAdoptInFlight, n.ID)
		}
		byID[n.ID] = t
		r.engine.nodes[n.ID] = t
		if n.Parent != "" {
			kids[n.Parent] = append(kids[n.Parent], t)
		}
	}
	// Children in ORDINAL order (input order is irrelevant); roots appended.
	for parent, list := range kids {
		sort.Slice(list, func(i, j int) bool { return list[i].view.Ordinal < list[j].view.Ordinal })
		p := byID[parent]
		p.children = append(p.children, list...)
	}
	for i := range image.Nodes {
		n := &image.Nodes[i]
		t := byID[n.ID]
		if n.Parent != "" {
			t.parent = byID[n.Parent]
			t.view.Root = image.RootID
		} else {
			t.view.Root, t.rootRank = image.RootID, 1
			r.engine.roots = append(r.engine.roots, t)
			r.engine.live = append(r.engine.live, t)
			r.engine.known[image.RootID] = true
		}
	}
	// Depth by walking the (validated, acyclic) parent chain now that every
	// link exists — independent of the input slice order.
	for i := range image.Nodes {
		t := byID[image.Nodes[i].ID]
		d := 1
		for c := t; c.parent != nil; c = c.parent {
			d++
		}
		t.depth = d
	}
	// Floors: seed AT the floors so the first new transition and token are
	// strictly above every imported floor.
	seq := image.SeqFloor
	if image.ProjectionFloor > seq {
		seq = image.ProjectionFloor
	}
	for i := range image.Nodes {
		if n := &image.Nodes[i]; n.Park != nil && !n.State.Terminal() && n.Park.ProjectionSeq > seq {
			seq = n.Park.ProjectionSeq
		}
	}
	if seq > r.engine.sequence {
		r.engine.sequence = seq
	}
	// The adopted root carries its last committed store revision: the Runner's
	// per-root revision map starts AT it (PORT-C2 handoff observed revision).
	if image.RootSequence > r.rootSequences[image.RootID] {
		r.rootSequences[image.RootID] = image.RootSequence
	}
	token := image.TokenFloor
	for i := range image.Nodes {
		if n := &image.Nodes[i]; n.Token > token {
			token = n.Token
		}
	}
	if token > r.engine.token {
		r.engine.token = token
	}
	// The test-only fault probe fires HERE: nodes and floors are already
	// mutated, so a restore after it proves real rollback.
	if r.adoptSeedFault != nil {
		if err := r.adoptSeedFault(); err != nil {
			return err
		}
	}
	// PORT-C3: per-root floors. Importing a second root never moves the
	// first root's epoch or dispatch floors.
	r.adoptEpochs[image.RootID] = image.Epoch
	r.adoptDispatchFloors[image.RootID] = image.DispatchFloor
	// Keep newly allocated host-local ids above the saved numeric watermark;
	// no saved dispatch identity is reused.
	if image.DispatchFloor > r.nextDispatchID {
		r.nextDispatchID = image.DispatchFloor
	}
	if r.adoptParks == nil {
		r.adoptParks = make(map[ID]park.SavedImage)
	}
	for i := range image.Nodes {
		n := &image.Nodes[i]
		if n.Park != nil && !n.State.Terminal() {
			r.adoptParks[n.ID] = *n.Park // validated value copy, dormant.
		}
	}
	return nil
}

// adoptSavedPark returns a private VALUE COPY of the validated saved park
// image of an imported node (durable cursor/steps and per-node dispatch
// identity included) for the later internal continuation only; no exported
// contract, no mutation of the copy affects the saved state.
func (r *Runner) adoptSavedPark(node ID) (park.SavedImage, bool) {
	p, ok := r.adoptParks[node]
	return p, ok
}

// publishAdopted fills the published view/snapshot maps (no feed records,
// no commit hook call, no dispatch): views equal the saved values.
func (r *Runner) publishAdopted(image *AdoptedRoot) {
	r.batches[image.RootID] = &Batch{runner: r, id: image.RootID, done: make(chan struct{})}
	if r.adoptAnnounced == nil {
		r.adoptAnnounced = make(map[ID]bool)
	}
	for i := range image.Nodes {
		n := &image.Nodes[i]
		if n.Announced {
			r.adoptAnnounced[n.ID] = true
		}
	}
	r.mu.Lock()
	if r.feed.known == nil {
		r.feed.known = make(map[ID]bool)
	}
	for id, n := range r.engine.nodes {
		r.views[id] = n.view
		r.feed.known[id] = true
		if s, ok := r.engine.Snapshot(id); ok {
			r.snapshots[id] = runnerCopySnapshot(s)
		}
	}
	r.mu.Unlock()
}

// ---------------------------------------------------------------------------
// PORT-C2 Runner handoff (dormant lane: no production caller, no command, no
// flag, no config key). One root is frozen, its outgoing work joined, the
// caller's commit runs OFF the owner loop at the root's last committed
// sequence, and only a nil commit detaches that root. Every state read and
// mutation below runs on the owner loop.
// ---------------------------------------------------------------------------

// runnerHandoff is the loop-only state of one in-progress handoff. commit
// becomes nil while the commit callback runs off the loop.
type runnerHandoff struct {
	root     ID
	commit   func(revision uint64) error
	revision uint64
	done     chan error
}

// Handoff freezes one root, joins its attempts and handles, runs commit with
// the root's last committed sequence off the owner loop, and detaches only
// that root after a nil commit. A failed commit thaws the root, returns the
// error and detaches nothing; a refusal (ErrHandoffBusy) thaws the root
// before returning. Other roots keep running.
func (r *Runner) Handoff(ctx context.Context, root ID, commit func(revision uint64) error) error {
	if commit == nil { // typed refusal: a handoff always commits (dormant lane).
		return fmt.Errorf("%w: nil commit", ErrHandoffBusy)
	}
	if err := r.FaultErr(); err != nil {
		return err
	}
	q := &runnerRequest{op: runnerRequestHandoff, handoffRoot: root, handoffCommit: commit, handoffDone: make(chan error, 1)}
	select {
	case r.requests <- q:
	case <-ctx.Done():
		return r.resultAfterFault(ctx.Err())
	case <-r.faulted:
		return r.FaultErr()
	case <-r.exited:
		return ErrClosed
	}
	select {
	case err := <-q.handoffDone:
		return r.resultAfterFault(err)
	case <-r.faulted:
		select {
		case err := <-q.handoffDone:
			return r.resultAfterFault(err)
		default:
			return r.FaultErr()
		}
	case <-ctx.Done():
		// PORT-C2: retract the abandoned handoff so the owner loop thaws the
		// root and never runs its queued commit (an already dispatched commit
		// still resolves through finishHandoff).
		r.enqueue(runnerMessage{kind: runnerHandoffAbandon, handoffRoot: root})
		return r.resultAfterFault(ctx.Err())
	case <-r.exited:
		return ErrClosed
	}
}

// beginHandoff installs the freeze on the owner loop and starts stepping.
func (r *Runner) beginHandoff(q *runnerRequest) {
	if r.handoff != nil {
		q.handoffDone <- fmt.Errorf("%w: handoff of %s already in progress", ErrHandoffBusy, r.handoff.root)
		return
	}
	if r.closing || r.finalApplied {
		q.handoffDone <- ErrClosing
		return
	}
	if r.detached[q.handoffRoot] {
		q.handoffDone <- fmt.Errorf("%w: %s was handed off", ErrReleased, q.handoffRoot)
		return
	}
	if _, ok := r.batches[q.handoffRoot]; !ok {
		q.handoffDone <- fmt.Errorf("%w: %s", ErrUnknownNode, q.handoffRoot)
		return
	}
	r.handoff = &runnerHandoff{
		root: q.handoffRoot, commit: q.handoffCommit, done: q.handoffDone,
		revision: r.rootSequences[q.handoffRoot],
	}
	r.stepHandoff()
}

// stepHandoff advances the handoff by one owner-loop step. The loop calls it
// after every published commit and inbox message, so waiting for queued
// publications or in-flight callbacks costs no sleep and never blocks the
// loop; frozen roots admit no new work, so the wait converges.
func (r *Runner) stepHandoff() {
	hf := r.handoff
	if hf == nil || hf.commit == nil {
		return
	}
	if r.closing || r.finalApplied || r.FaultErr() != nil {
		r.handoff = nil
		r.resolveHandoffClosing()
		hf.done <- ErrClosing
		return
	}
	// Freeze ordered behind the queued publications OF THAT ROOT.
	if r.handoffOwnPublicationLive(hf.root) {
		return
	}
	if err := r.handoffRefusal(hf.root); err != nil {
		r.handoff = nil // Thaw: the refusal detached nothing.
		r.resolveHandoffClosing()
		hf.done <- err
		return
	}
	if !r.handoffJoined(hf.root) {
		return
	}
	// Re-check admission one last time, immediately before the commit is
	// dispatched: a leaf that could still be admitted once capacity frees
	// must refuse and thaw, never be admitted during the handoff window.
	if r.engine.HasAdmittableWork(hf.root) {
		r.handoff = nil // Thaw: the refusal detached nothing.
		r.resolveHandoffClosing()
		hf.done <- fmt.Errorf("%w: %s still has admittable work", ErrHandoffBusy, hf.root)
		return
	}
	commit := hf.commit
	hf.commit = nil
	revision := hf.revision
	if r.commitHook == nil {
		revision = r.engine.sequence
	}
	go func() {
		err := func() (err error) {
			defer func() {
				if recover() != nil {
					err = fmt.Errorf("%w: commit panicked", ErrHandoffBusy)
				}
			}()
			return commit(revision)
		}()
		r.enqueue(runnerMessage{kind: runnerHandoffDone, handoffErr: err})
	}()
}

// finishHandoff answers the waiting caller: a failed commit thaws and
// detaches nothing; only a nil commit detaches. A closing intent received
// while the commit was in flight is applied only AFTER the outcome is
// resolved, so HostClosing can never interrupt a frozen subtree under a
// committed handoff row.
func (r *Runner) finishHandoff(err error) {
	hf := r.handoff
	if hf == nil || hf.commit != nil {
		return
	}
	r.handoff = nil
	if err != nil {
		hf.done <- err
	} else {
		r.detachHandedOffRoot(hf.root)
		hf.done <- nil
	}
	r.resolveHandoffClosing()
}

// resolveHandoffClosing applies a closing intent deferred behind an in-flight
// handoff once the handoff is fully resolved. Every exit path that clears
// r.handoff calls it, so a Close issued during the commit window can never
// hang.
func (r *Runner) resolveHandoffClosing() {
	if !r.closingPending {
		return
	}
	r.closingPending = false
	if r.closing || r.FaultErr() != nil {
		return
	}
	r.closing = true
	r.apply(Event{Type: EventHostClosing})
}

// handoffAdvanceRevision tracks every root's last committed sequence as its
// publications drain, so commit runs at the observed revision (PORT-C2). ONE
// transition can touch MANY roots (a settle of one root admits another
// root's leaf in the same transition), so the sequence is credited to the
// WHOLE touched set: Event.Root ∪ Changed ∪ Park ∪ SettledRoots.
func (r *Runner) handoffAdvanceRevision(item *runnerPublication) {
	if r.commitHook == nil || item == nil || item.transition.Sequence == 0 {
		return
	}
	t := item.transition
	seen := make(map[ID]bool, 4)
	credit := func(root ID) {
		if root == "" || seen[root] {
			return
		}
		seen[root] = true
		if cur := r.rootSequences[root]; t.Sequence > cur {
			r.rootSequences[root] = t.Sequence
		}
		if hf := r.handoff; hf != nil && hf.root == root && t.Sequence > hf.revision {
			hf.revision = t.Sequence
		}
	}
	credit(t.Event.Root)
	for _, v := range t.Changed {
		credit(v.Root)
	}
	for _, p := range t.Park {
		credit(p.Root)
	}
	for _, s := range t.SettledRoots {
		credit(s.Root)
	}
}
