package childagent

import (
	"errors"
	"slices"
	"sync"
)

// CHILD batch HOST HALF part B (task #378 lane RA2b round 2): the resumed-Start
// continuation registry. It is a VALUE owned by the installer and injected
// through state.Deps.ParkRegistry — nil disables every lookup and the whole
// Start branch (dormant default, also gated on state.Deps.Park being non-nil).
// There is deliberately NO package-global mutable state and NO exported test
// hook: tests construct their own registry value and inject it.
//
// One entry lives per (owner session, root, node) parked leaf. It is written
// EXACTLY ONCE, immediately after the park watcher successfully delivered the
// engine publish event (P) for the incarnation's held question; removal is
// best-effort and only via the explicit paths listed in LIFECYCLE below.
//
// LIFECYCLE (RA2b round 3, read-only audit of the real Runner): the removal
// signals are the C-consumption path (finish after the committed answer),
// stale refusal (Resolve/FailStale), and the host Stop/Dispose wrappers
// (batch_exec_agent.go dropParkResume). Two related lifecycle facts are NOT
// removal signals:
//   - The FIRST parked incarnation's Dispose is NOT a terminal signal.
//     The real Runner terminates a parked incarnation's handle and runs
//     its Dispose while the node REMAINS PARKED: a physical completion of
//     the suspended driver arriving while the leaf holds an unresolved
//     W/A question is stale by contract and is terminated, never applied
//     (jobbatch runner_dispatch.go "Finding 2" → runnerHandle.terminate →
//     maybeDispose → Disposer.Dispose). The parked leaf stays non-terminal
//     and a later resumed Start is still the designed continuation, so the
//     entry MUST NOT be removed at that Dispose.
//   - Root Release fires NO per-execution callback: the Runner only
//     giveUp()s the root's handles (maybeDispose needs terminated too), so
//     there is no Release-side removal signal without editing jobbatch.
//
// Consequently removal is best-effort at Stop/Dispose. The ONLY explicit
// removal paths that exist are: successful continuation finish (C consumed
// after the committed answer), stale refusal (Resolve/FailStale), and the
// host Stop/Dispose wrappers (batch_exec_agent.go dropParkResume). Two
// non-removal cases to keep in mind:
//   - The FIRST parked incarnation's Dispose may fire while the park remains
//     resumable (see above); that Dispose is a handle teardown only and must
//     NOT remove the entry.
//   - There is NO safe host-side signal when a parked node settles terminally
//     on expiry/cancel, or when the root releases: neither fires an execution
//     callback the registry can observe. Such a settlement can therefore
//     leave a STALE entry that survives until process exit.
//
// There is deliberately NO TTL, NO size cap and NO reaper, and none of the
// missing signals is fabricable host-side without touching
// internal/session/jobbatch (out of scope by contract).
//
// Resume identity (justification — engine_park.go / runner_dispatch.go): a
// resumed Start is dispatched by the ordinary admit loop after the R phase
// delta; parkResumeCommit re-arms the unit with the NEW admission token
// (park.Reacquire / out.Token = n.view.Token), while Launch carries the SAME
// durable task payload (runner_dispatch.dispatchStart never rewrites
// l.Task). So the durable P identity of the held question is
// (QuestionToken, Seq) — the token that published the question and the
// engine-allocated sequence — and the resumed admission presents a NEW
// token, recorded here as ResumedToken when the Start reattaches. The
// registry key is therefore exactly (Owner, Root, Node) plus the P identity;
// a lookup must present owner/root/node exactly and the probe's token is
// fenced against the entry.
type ResumeEntry struct {
	// Owner is the owning (parent) session that published the question.
	Owner string
	// Root and Node are the parked leaf's root and node ids.
	Root, Node string
	// QuestionToken is the logical token that published the held question
	// (the P frame's Token); Seq is the engine-allocated question sequence.
	QuestionToken int64
	Seq           int64
	// ChildSessionID is the parked incarnation's durably bound child session.
	ChildSessionID string
	// RouteRevision is the ask frame's route fence (RA2a first-attempt
	// value: 1).
	RouteRevision int64
	// ToolCallID is the parked delegation's recorded tool-call id (the C
	// tool-result frame's ToolCallID comes from the stored question).
	ToolCallID string
	// Scope is the live held-question scope of the parked incarnation
	// (reattached to the resumed incarnation's own scope on resume).
	Scope *Scope
	// ResumedToken is the admission token of the Start that attached this
	// entry (zero until the first resumed Start reattaches).
	ResumedToken uint64
	// Consumed records that the C transaction committed (the accepted
	// answer's bytes are in the child history); a receipt replay skips the
	// write.
	Consumed bool
}

// ResumeRef is the exact parked scope a resumed Start must address.
type ResumeRef struct{ Owner, Root, Node string }

// ResumeVerdict classifies one Start-probe lookup.
type ResumeVerdict uint8

const (
	// ResumeNone: no entry for the exact scope — ordinary fresh behavior.
	ResumeNone ResumeVerdict = iota
	// ResumeUse: a consumed-or-consumable continuation exists; the caller
	// resumes entry.ChildSessionID with the tool-tail continuation flag.
	ResumeUse
	// ResumeForeign: an entry exists for the scope but was registered by a
	// DIFFERENT owner session. The Start fails closed; the hold is left
	// UNTOUCHED (the rightful owner may still consume it — a foreign
	// session must never resolve another session's parked question).
	ResumeForeign
	// ResumeStale: the entry is stale (wrong/unbound child session, a
	// second concurrent Start under a different admission token, or a
	// missing live hold). The Start fails closed; the entry is removed and
	// the held scope is released — no stranded hold.
	ResumeStale
)

// Refusal sentinels for the Start branch's fail-closed error.
var (
	ErrResumeForeignOwner = errors.New("batch park resume: continuation belongs to another owner session")
	ErrResumeStale        = errors.New("batch park resume: stale continuation registration")
)

// ResumeRegistry is the injected continuation registry value (see the file
// comment). Safe for concurrent use.
type ResumeRegistry struct {
	mu      sync.Mutex
	entries map[resumeScopeKey]*ResumeEntry
	adopted map[string]bool
	// fresh: never-started leaves of adopted roots, exempt from the seal.
	fresh map[resumeScopeKey]bool
}

// resumeScopeKey keys ONE parked leaf: (root, node). The OWNER is carried
// in the entry and verified at Resolve, so a foreign owner's probe hits the
// entry and is REFUSED (fail closed) instead of silently starting fresh
// beside another session's parked scope.
type resumeScopeKey struct{ Root, Node string }

// NewResumeRegistry builds an empty registry value.
func NewResumeRegistry() *ResumeRegistry {
	return &ResumeRegistry{entries: make(map[resumeScopeKey]*ResumeEntry), adopted: make(map[string]bool)}
}

func keyOf(root, node string) resumeScopeKey { return resumeScopeKey{Root: root, Node: node} }

// Register records the entry exactly at the moment the watcher delivered P.
// A subsequent P for the same parked scope (a resumed incarnation parking
// again under a new token/sequence) replaces the superseded entry; nothing
// else mutates an existing entry through this path.
func (r *ResumeRegistry) Register(entry ResumeEntry) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.entries == nil {
		r.entries = make(map[resumeScopeKey]*ResumeEntry)
	}
	r.entries[keyOf(entry.Root, entry.Node)] = &entry
	delete(r.fresh, keyOf(entry.Root, entry.Node))
}

// Resolve resolves one resumed Start probe against the exact parked scope.
// Verdicts and hold dispositions follow the ResumeVerdict contract above;
// ResumeUse additionally records the presented admission token as the
// entry's ResumedToken (the reattach).
func (r *ResumeRegistry) Resolve(probe ResumeRef, token uint64) (*ResumeEntry, ResumeVerdict) {
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok := r.entries[keyOf(probe.Root, probe.Node)]
	if !ok {
		if r.adopted[probe.Root] && !r.fresh[keyOf(probe.Root, probe.Node)] {
			// An adopted (imported resting) root is sealed: a Start probe that
			// misses the registry fails closed — never a fresh Start.
			return nil, ResumeStale
		}
		return nil, ResumeNone
	}
	if entry.Owner != probe.Owner {
		// Defense-in-depth for a forged/replayed payload: (Root, Node) is
		// unique across roots (node ids embed their root id), so a hit means
		// the SAME parked node — whose durable batch_nodes row names exactly
		// one owner session. A different owner presenting that scope is
		// refused; the hold is left untouched.
		return entry, ResumeForeign
	}
	if entry.ChildSessionID == "" || entry.Scope == nil {
		r.releaseLocked(entry)
		delete(r.entries, keyOf(probe.Root, probe.Node))
		return entry, ResumeStale
	}
	// Retry policy: an entry already attached under a DIFFERENT admission
	// token whose C receipt has NOT latched is a racing second Start — stale
	// refusal (hold resolved, entry dropped). Once the receipt latched, a
	// re-admitted continuation under a NEWER token is legitimate (the
	// engine re-arms a fresh token on every start-rejected retry): accept
	// and update the recorded resumed identity.
	if entry.ResumedToken != 0 && !entry.Consumed && entry.ResumedToken != token {
		// A second Start is racing the attached continuation under a
		// different admission token: the hold is released and dropped so no
		// strand survives, and the probe fails closed.
		r.releaseLocked(entry)
		delete(r.entries, keyOf(probe.Root, probe.Node))
		return entry, ResumeStale
	}
	entry.ResumedToken = token
	return entry, ResumeUse
}

// AdoptedLeaf is one stored parked leaf of an imported resting root: the
// exact scope the continuation registry reconstructs from the stored ask.
type AdoptedLeaf struct {
	Owner          string
	Root, Node     string
	QuestionToken  int64
	Seq            int64
	ChildSessionID string
	RouteRevision  int64
	ToolCallID     string
	Depth          int
}

// AdoptRoot reconstructs and seals the scoped continuation registry of ONE
// imported resting root: each stored parked leaf is registered with an armed
// park hold at its depth, and the root is marked adopted so a later Start
// probe that misses the registry fails closed, except for the fresh nodes:
// they never started, so their first Start is an ordinary one. It is
// atomic and idempotent: identical repeated calls change nothing and return
// nil; a conflicting existing entry or an invalid leaf returns an error and
// writes nothing.
func (r *ResumeRegistry) AdoptRoot(root string, leaves []AdoptedLeaf, fresh ...string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.entries == nil {
		r.entries = make(map[resumeScopeKey]*ResumeEntry)
	}
	if r.adopted == nil {
		r.adopted = make(map[string]bool)
	}
	if root == "" {
		return errors.New("resume registry: empty adopted root")
	}
	for i := range leaves {
		leaf := &leaves[i]
		if leaf.Root != root || leaf.Owner == "" || leaf.Node == "" ||
			leaf.ChildSessionID == "" || leaf.RouteRevision <= 0 ||
			leaf.QuestionToken <= 0 || leaf.Seq <= 0 || leaf.Depth <= 0 {
			return errors.New("resume registry: invalid adopted leaf")
		}
		for j := 0; j < i; j++ {
			if leaves[j].Node == leaf.Node {
				return errors.New("resume registry: conflicting adopted leaf")
			}
		}
	}
	for _, node := range fresh {
		if node == "" || slices.ContainsFunc(leaves, func(l AdoptedLeaf) bool { return l.Node == node }) {
			return errors.New("resume registry: invalid fresh node")
		}
	}
	entries := make([]*ResumeEntry, 0, len(leaves))
	for i := range leaves {
		leaf := &leaves[i]
		scope := NewScope()
		if _, err := scope.HoldPark(leaf.Depth); err != nil {
			return err
		}
		if err := scope.PublishQuestionExact(func() (uint64, error) { return uint64(leaf.Seq), nil }, func(uint64) error { return nil }); err != nil {
			return err
		}
		entry := &ResumeEntry{
			Owner: leaf.Owner, Root: leaf.Root, Node: leaf.Node,
			QuestionToken: leaf.QuestionToken, Seq: leaf.Seq,
			ChildSessionID: leaf.ChildSessionID, RouteRevision: leaf.RouteRevision,
			ToolCallID: leaf.ToolCallID, Scope: scope,
		}
		if existing := r.entries[keyOf(leaf.Root, leaf.Node)]; existing != nil {
			identical := existing.Owner == entry.Owner &&
				existing.Root == entry.Root && existing.Node == entry.Node &&
				existing.QuestionToken == entry.QuestionToken && existing.Seq == entry.Seq &&
				existing.ChildSessionID == entry.ChildSessionID &&
				existing.RouteRevision == entry.RouteRevision &&
				existing.ToolCallID == entry.ToolCallID
			if !identical {
				return errors.New("resume registry: conflicting adopted leaf")
			}
			scope.ReleaseHeld(uint64(leaf.Seq))
			continue
		}
		entries = append(entries, entry)
	}
	for _, entry := range entries {
		r.entries[keyOf(entry.Root, entry.Node)] = entry
	}
	r.adopted[root] = true
	if r.fresh == nil {
		r.fresh = make(map[resumeScopeKey]bool)
	}
	for _, node := range fresh {
		if _, parked := r.entries[keyOf(root, node)]; !parked {
			r.fresh[keyOf(root, node)] = true
		}
	}
	return nil
}

// releaseLocked resolves the entry's live hold (exact-fence release).
func (r *ResumeRegistry) releaseLocked(entry *ResumeEntry) {
	if entry.Scope != nil && entry.Seq > 0 {
		entry.Scope.ReleaseHeld(uint64(entry.Seq))
	}
}

// ProbeVerdict classifies one non-mutating exact-answer probe (RE part B,
// task #412). Unlike Resolve, a Probe NEVER attaches a resumed token, never
// deletes an entry and never releases a hold: it is a pure read.
type ProbeVerdict uint8

const (
	// ProbeReady: the entry matches the presented address exactly and its
	// held park hold is armed; the detached snapshot carries the drive facts.
	ProbeReady ProbeVerdict = iota
	// ProbeNone: no entry for (root, node). For an exact accept this is
	// RETRYABLE not-ready: a notice seen before the watcher's P registration
	// lands here — never a live fallback.
	ProbeNone
	// ProbeNotReady: an entry exists but its held park scope is missing or
	// its hold is not armed (e.g. not yet reattached). Retryable, like
	// ProbeNone; never a live fallback.
	ProbeNotReady
	// ProbeMismatch: an entry exists but disagrees with the address (owner,
	// original question token/sequence, child, route revision or park
	// depth). Refusal — the answer must never drive a different question.
	ProbeMismatch
)

// ProbeSnapshot is the DETACHED copy of one entry's drive facts. The Scope
// pointer is deliberately NOT copied: consumers never deliver through it —
// the drive crosses the injected ParkPort only.
type ProbeSnapshot struct {
	Owner          string
	Root, Node     string
	QuestionToken  int64
	Seq            int64
	ChildSessionID string
	RouteRevision  int64
	ResumedToken   uint64
	Consumed       bool
	// ParkDepth is the armed held park depth of the entry's ORIGINAL scope
	// (0 with ParkArmed=false when the hold is not armed).
	ParkDepth  int
	ParkArmed  bool
	ToolCallID string
}

// Parked reports that the exact question is registered with its hold armed,
// so an answer can drive it.
func (r *ResumeRegistry) Parked(owner, root, node string, token, seq int64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok := r.entries[keyOf(root, node)]
	if !ok || entry.Owner != owner || entry.QuestionToken != token || entry.Seq != seq || entry.Scope == nil {
		return false
	}
	_, armed := entry.Scope.HeldDepth()
	return armed
}

// Probe compares the presented exact address against the registry entry
// WITHOUT mutating anything (Resolve mutates, HeldScope ignores owner and is
// NOT authorization). owner, root, node, the ORIGINAL token (QuestionToken)
// and sequence, child, route revision AND the armed held park depth are all
// compared; any disagreement is ProbeMismatch. Detached snapshot returned
// only with ProbeReady.
func (r *ResumeRegistry) Probe(owner, root, node string, token, seq int64, child string, routeRevision int64, depth int) (*ProbeSnapshot, ProbeVerdict) {
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok := r.entries[keyOf(root, node)]
	if !ok {
		return nil, ProbeNone
	}
	switch {
	case entry.Owner != owner, entry.QuestionToken != token, entry.Seq != seq,
		entry.ChildSessionID != child, entry.RouteRevision != routeRevision:
		return nil, ProbeMismatch
	case entry.Scope == nil:
		return nil, ProbeNotReady
	}
	depthArmed := false
	var armedDepth int
	if depth, ok := entry.Scope.HeldDepth(); ok {
		depthArmed, armedDepth = true, depth
	}
	if !depthArmed {
		return nil, ProbeNotReady // entry registered, hold not (yet) armed
	}
	if armedDepth != depth {
		// The answer addresses exactly the HELD depth; a different depth is
		// a different question frame.
		return nil, ProbeMismatch
	}
	snap := &ProbeSnapshot{
		Owner: entry.Owner, Root: entry.Root, Node: entry.Node,
		QuestionToken: entry.QuestionToken, Seq: entry.Seq,
		ChildSessionID: entry.ChildSessionID, RouteRevision: entry.RouteRevision,
		ResumedToken: entry.ResumedToken, Consumed: entry.Consumed,
		ParkDepth: armedDepth, ParkArmed: true,
		ToolCallID: entry.ToolCallID,
	}
	return snap, ProbeReady
}

// FailStale is the caller-driven stale refusal path (C-transaction
// exhaustion): the hold is released and the entry removed — no stranded
// hold, and the Start fails closed.
func (r *ResumeRegistry) FailStale(ref ResumeRef) {
	r.mu.Lock()
	entry := r.entries[keyOf(ref.Root, ref.Node)]
	if entry != nil {
		r.releaseLocked(entry)
		delete(r.entries, keyOf(ref.Root, ref.Node))
	}
	r.mu.Unlock()
}

// MarkConsumed latches the C receipt so a replay skips the write.
func (r *ResumeRegistry) MarkConsumed(ref ResumeRef) {
	r.mu.Lock()
	if entry := r.entries[keyOf(ref.Root, ref.Node)]; entry != nil {
		entry.Consumed = true
	}
	r.mu.Unlock()
}

// Consumed reports whether the entry's C receipt latched.
func (r *ResumeRegistry) Consumed(ref ResumeRef) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	entry := r.entries[keyOf(ref.Root, ref.Node)]
	return entry != nil && entry.Consumed
}

// HeldScope returns the ORIGINAL parked incarnation's held-question scope
// (nil when no entry exists). The registry never replaces it: the published
// question stays held through the continuation and clears only through the
// exact-fence release on stale refusal or removal.
func (r *ResumeRegistry) HeldScope(ref ResumeRef) *Scope {
	r.mu.Lock()
	defer r.mu.Unlock()
	entry := r.entries[keyOf(ref.Root, ref.Node)]
	if entry == nil {
		return nil
	}
	return entry.Scope
}

// Remove drops the entry for the exact scope (continuation consumed,
// terminal settlement, Stop, Dispose — Dispose may fire while the node is
// still parked, see the file lifecycle comment) and resolves the ORIGINAL
// held scope's live hold by its exact published fence — removal is always
// no-strand.
func (r *ResumeRegistry) Remove(ref ResumeRef) {
	r.mu.Lock()
	if entry := r.entries[keyOf(ref.Root, ref.Node)]; entry != nil {
		r.releaseLocked(entry)
	}
	delete(r.entries, keyOf(ref.Root, ref.Node))
	r.mu.Unlock()
}

// Len reports the number of live entries (observability/tests only).
func (r *ResumeRegistry) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.entries)
}
