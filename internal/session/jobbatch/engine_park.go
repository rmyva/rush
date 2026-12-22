package jobbatch

import (
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/PHPCraftdream/rush/internal/session/jobbatch/park"
)

// PARK lane engine wiring (joint plan #263 row E, resume design §1 L1–L10).
//
// The park events are engine-only inputs and DORMANT: nothing in production
// delivers them (the Runner intake is a later lane), so every no-park path
// stays byte-identical and the wiring below is exercised by tests only. The
// engine keeps the question phase as base lifecycle × question phase (resume
// design §1): the leaf's base state and view fields are untouched except
// for first-cause disposition settlement, so legacy views, records and
// Counts JSON (omitempty park fields) are unchanged for any root that
// never receives a park event.
//
// Capacity follows the design's capacity choice: only Y (park_acknowledged,
// the confirmed physical-quiescence barrier) returns the execution unit,
// exactly once; A1 never admits; C is a pure REQUEST — the continuation is
// admitted through the ordinary admit loop (Engine.admit), the same ordered
// scheduler as fresh starts (round-robin roots, tree order, global/group/
// ancestor gates), and the Start command is only dispatched after the commit
// that carries the R delta. A capacity refusal keeps A with no attempt
// increment. W/A count charged leaves, not rows, toward ancestor
// parallel caps (subtreeActive), and the sequential order gate is never
// released by a parked head (a parked leaf is not terminal).

// isParkEvent reports whether t is a PARK-lane engine input.
func isParkEvent(t EventType) bool {
	switch t {
	case EventParkPublished, EventParkAcknowledged, EventAnswerAccepted, EventAnswerConsumed, EventQuestionExpired:
		return true
	}
	return false
}

// parkInput maps an engine event type onto its park contract input.
func parkInput(t EventType) (park.Input, bool) {
	switch t {
	case EventParkPublished:
		return park.InputPublish, true
	case EventParkAcknowledged:
		return park.InputAck, true
	case EventAnswerAccepted:
		return park.InputAccept, true
	case EventAnswerConsumed:
		return park.InputConsume, true
	case EventQuestionExpired:
		return park.InputExpire, true
	}
	return "", false
}

// parkAttemptOf returns the current phase value of the leaf's logical
// attempt, if one exists. The value is a copy: every accepted edge writes a
// fresh *park.Attempt back (n.park = &out), so no live engine state is ever
// mutated in place and a delayed durable commit holding an older Transition
// can never observe a later mutation.
func parkAttemptOf(n *treeNode) (park.Attempt, bool) {
	if n.park == nil {
		return park.Attempt{}, false
	}
	return *n.park, true
}

// parkStructuralGates reports whether the leaf passes the ordinary
// structural ancestor gates exactly as fresh eligibility enforces them: no
// resume under a released/terminal/cause-held ancestor, never past an
// ancestor MaxParallel charge, and the sequential order gate is never
// released by a parked (non-terminal) head.
func (e *Engine) parkStructuralGates(n *treeNode) bool {
	child := n
	for p := n.parent; p != nil; p = p.parent {
		if p.released || p.view.State.Terminal() || p.view.Cause != CauseNone {
			return false
		}
		if p.view.MaxParallel > 0 && e.subtreeActive(p) >= p.view.MaxParallel {
			return false
		}
		if p.view.Mode == ModeSequential {
			for _, c := range p.children {
				if !c.view.State.Terminal() {
					if c != child {
						return false
					}
					break
				}
			}
		}
		child = p
	}
	return true
}

// parkResumeCandidate reports whether n is a leaf whose consumed answer
// (C accepted) still awaits its continuation admission. Admission is NOT
// decided here: the leaf is returned as a CANDIDATE to the ordinary admit
// loop (Engine.admit), the one ordered scheduler for fresh starts and
// resumes alike — round-robin by root rank, then tree order, while global
// capacity lasts. At cap 1 the loop admits one candidate per pass and the
// round-robin cursor alternates, so resumes cannot starve fresh work and
// fresh work cannot starve a resume: both compete in the same ordered
// scan. The C EVENT itself never charges and never dispatches.
func (e *Engine) parkResumeCandidate(n *treeNode) *treeNode {
	if n.task == nil || !n.parkResume || n.released || n.view.State.Terminal() || n.view.Cause != CauseNone || e.closing {
		return nil
	}
	if n.park == nil || !n.park.Quiesced || n.park.Charged ||
		(n.park.Phase != park.PhaseAnswered && n.park.Phase != park.PhaseResumed) {
		return nil // Not an admission-ready answer/continuation receipt.
	}
	g := n.task.Group
	if cap, ok := e.limits.ByGroup[g]; ok && e.groups[g] >= cap {
		return nil
	}
	if gen, ok := e.blocked[g]; ok && gen == e.generation[g] {
		return nil
	}
	if !e.parkStructuralGates(n) {
		return nil
	}
	return n
}

func (e *Engine) parkStateLive(n *treeNode) bool {
	return n.task != nil && !n.view.State.Terminal() &&
		(n.parkResume || (n.park != nil && (!n.park.Phase.Disposition() || n.park.Charged)))
}

// parkResumePendingNode preserves the old O(n) predicate's node test exactly.
func (e *Engine) parkResumePendingNode(n *treeNode) bool {
	return n.parkResume && n.park != nil && n.park.Phase == park.PhaseAnswered
}

func (e *Engine) parkSetResume(n *treeNode, resume bool) {
	wasLive := e.parkStateLive(n)
	wasPending := e.parkResumePendingNode(n)
	n.parkResume = resume
	if wasPending != e.parkResumePendingNode(n) {
		if e.parkResumePendingNode(n) {
			e.pendingResumeCount++
		} else {
			e.pendingResumeCount--
		}
	}
	if wasLive != e.parkStateLive(n) {
		if e.parkStateLive(n) {
			e.liveParkStates++
		} else {
			e.liveParkStates--
		}
	}
}

func (e *Engine) parkSetAttempt(n *treeNode, attempt *park.Attempt) {
	wasLive := e.parkStateLive(n)
	wasPending := e.parkResumePendingNode(n)
	n.park = attempt
	if wasPending != e.parkResumePendingNode(n) {
		if e.parkResumePendingNode(n) {
			e.pendingResumeCount++
		} else {
			e.pendingResumeCount--
		}
	}
	if wasLive != e.parkStateLive(n) {
		if e.parkStateLive(n) {
			e.liveParkStates++
		} else {
			e.liveParkStates--
		}
	}
}

// parkResumeCommit applies the deferred C edge at the moment the ordinary
// admit loop won admission for the continuation: the value re-arms the
// unit with the NEW admission token (charged, quiescence cleared), the R
// phase delta rides the SAME transition as the Start command, and the
// ledgers were already incremented by the shared admit body — so the
// continuation dispatch is only ever published after the commit that
// carries the R delta.
func (e *Engine) parkResumeCommit(n *treeNode, t *coreTransition) {
	cur := *n.park
	var out park.Attempt
	if cur.Phase == park.PhaseAnswered {
		o, _, err := park.Transition(cur, park.InputConsume)
		if err != nil {
			return // Unreachable after parkResumeCandidate; never mutate on doubt.
		}
		out = o
	} else {
		// A rejected continuation Start re-arms the settled R receipt.
		o, err := park.Reacquire(cur, n.view.Token)
		if err != nil {
			return // Unreachable after parkResumeCandidate; never mutate on doubt.
		}
		out = o
	}
	out.Token = n.view.Token
	e.parkSetAttempt(n, &out)
	e.parkSetResume(n, false)
	t.Park = append(t.Park, ParkRecord{
		Root: n.view.Root, Node: n.view.ID, Token: n.view.Token, Seq: out.Seq,
		Kind: string(EventAnswerConsumed), Phase: out.Phase,
	})
}

// parkNoOp reports whether ev is an idempotent redelivery of an already
// applied edge (L10/f2): the exact question re-addressed to an edge whose
// effect the value already carries, regardless of later progress. A
// redelivery is accepted as a TRUE no-op — no phase delta, no publication
// row, no ledger or admission movement — never re-applied and never merely
// Past C the Y of the original question is history (no-op); a charged R
// accepts only a live-token containment ack carrying a latched cause.
func parkNoOp(cur park.Attempt, in park.Input, seq uint64, resumePending bool) bool {
	switch in {
	case park.InputPublish:
		// Only the current question is replayable; older questions are fenced.
		return seq == cur.Seq
	case park.InputAck:
		// The unit was already returned by an applied Y; past C the Y of that question is history.
		return seq == cur.Seq && (cur.Phase == park.PhaseResumed || !cur.Charged && cur.Quiesced)
	case park.InputAccept:
		// The bytes were already committed (phase moved past W).
		return seq == cur.Seq && (cur.Phase == park.PhaseAnswered || cur.Phase == park.PhaseResumed)
	case park.InputConsume:
		// Already consumed (R), or the C is accepted and only awaiting its
		// ordered admission — a redelivered C neither re-admits nor queues.
		return seq == cur.Seq && (cur.Phase == park.PhaseResumed || resumePending)
	case park.InputExpire:
		// The unanswered question's expiry is already latched (including
		// while its containment unit is still held).
		return seq == cur.Seq && cur.Phase == park.PhaseExpired
	}
	return false
}

// validateParkEvent validates one PARK event against the live leaf and the
// L-table without mutating anything. Validation is complete before any
// state change: a rejected park event leaves the engine untouched and does
// not advance the sequence (Apply validates first, as for every event).
//
// Return contract:
//
//	n, err — the leaf is accepted for application;
//	nil, nil — the event is an idempotent park no-op: Apply must return a
//	zero Transition without advancing the sequence, without settle/admit,
//	and the Runner must short-circuit before commit/feed/publication.
func (e *Engine) validateParkEvent(ev Event) (*treeNode, error) {
	invalid := func() (*treeNode, error) {
		return nil, fmt.Errorf("%w: %s", ErrInvalidEvent, ev.Type)
	}
	// Whole-event strictness (L10): every field the park contract does not
	// carry (Root, Parent, Spec, Ref, Items, Op, Reason, Code, Result,
	// Group) must be zero, exactly like the legacy per-type rest checks; a
	// polluted park event is rejected whole, before any semantic check.
	rest := ev
	rest.Type, rest.Node, rest.Token, rest.Seq = "", "", 0, 0
	if !reflect.DeepEqual(rest, Event{}) || !ValidRef(ev.Ref) {
		return invalid()
	}
	n := e.nodes[ev.Node]
	if n == nil {
		root, _, _ := strings.Cut(string(ev.Node), ".")
		if e.released[ID(root)] {
			return nil, fmt.Errorf("%w", ErrReleased)
		}
		return nil, fmt.Errorf("%w", ErrUnknownNode)
	}
	if n.task == nil {
		return invalid() // Questions belong to answer-capable leaves only.
	}
	if n.view.State.Terminal() {
		return nil, fmt.Errorf("%w", ErrTerminal) // L10: no input after terminal.
	}
	in, ok := parkInput(ev.Type)
	if !ok {
		return invalid()
	}
	cur, exists := parkAttemptOf(n)
	if exists && ev.Token == cur.QuestionToken && ev.Seq == cur.Seq && parkNoOp(cur, in, ev.Seq, n.parkResume) {
		return nil, nil // Exact original-question replay: no live-token check or Y release.
	}
	// Every non-replay edge is fenced to the current active admission.
	if ev.Token == 0 || ev.Token != n.view.Token || !n.view.State.Active() {
		return invalid()
	}
	if ev.Type == EventParkAcknowledged && n.park != nil && n.park.Phase == park.PhaseResumed && n.view.Cause == CauseNone {
		return invalid() // A continuation Y is only a latched-cause containment ack.
	}
	if !exists {
		// First contact: only a publish with question sequence 1, from a
		// started leaf with no stop intent, may create the attempt (the
		// leaf's admission charge arms it below).
		if ev.Type != EventParkPublished || ev.Seq != 1 || n.view.Cause != CauseNone || !n.accepted {
			return invalid()
		}
		if e.closing {
			return invalid()
		}
		return n, nil
	}
	// Replay eligibility was decided above using both QuestionToken and Seq.
	switch in {
	case park.InputPublish:
		// L4/L7: the sequence is engine-allocated and grows; no second
		// question while one is unresolved (the L-table refuses W/A), and
		// never after a stop intent (L9).
		// Open #1: EVERY publish requires an accepted attempt — the leaf's
		// CURRENT admission must have returned Start (EventStarted), not
		// merely dispatched; otherwise a second P between C and EventStarted
		// would re-arm W under a not-yet-accepted continuation.
		if ev.Seq != cur.Seq+1 || n.view.Cause != CauseNone || !n.accepted {
			return invalid()
		}
		if e.closing {
			return invalid()
		}
	case park.InputConsume:
		if ev.Seq != cur.Seq {
			return invalid()
		}
		if e.closing {
			return invalid()
		}
		// NO admission decision happens here: C only REQUESTS the resume;
		// parkResumeCandidate hands the leaf to the ordinary admit loop,
		// which arbitrates fairly against fresh work. A capacity refusal
		// keeps A, with no attempt increment.
	default:
		if ev.Seq != cur.Seq {
			return invalid() // Must address exactly the last published question.
		}
	}
	// Dry-run the exact L-table edge; a stale or duplicate input (L10),
	// consume before confirmed quiescence, or any disallowed edge is
	// rejected here without touching engine state.
	if _, _, err := park.Transition(cur, in); err != nil {
		return nil, fmt.Errorf("%w: %s: %v", ErrInvalidEvent, ev.Type, err)
	}
	return n, nil
}

// applyPark applies one pre-validated PARK edge. The phase delta rides the
// Transition as t.Park so the durable commit persists it in the SAME
// ordered commit as the node projection (store projection is the next
// chunk); the records are detached value copies, safe to hold across the
// delayed publication queue.
func (e *Engine) applyPark(n *treeNode, ev Event, t *coreTransition) {
	in, _ := parkInput(ev.Type)
	cur, exists := parkAttemptOf(n)
	if !exists {
		// validateParkEvent admitted only a first publish; the attempt is
		// armed with the leaf's own admission charge (the leaf already holds
		// the unit; publish does not consume capacity).
		armed, err := park.Charge(park.Attempt{}, n.view.Token)
		if err != nil {
			return // Unreachable after validation; never mutate on doubt.
		}
		cur = armed
	}
	if in == park.InputConsume {
		// C is a pure admission REQUEST: the value stays A, the ledger and
		// the attempt counter are untouched, and the R delta + unit re-arm
		// happen in parkResumeCommit when the ordinary admit loop admits
		// the continuation. Capacity refusal retains A with no attempt increment.
		if _, _, err := park.Transition(cur, in); err != nil {
			return // Unreachable after validation; never mutate on doubt.
		}
		e.parkSetResume(n, true)
		return
	}
	out, effect, err := park.Transition(cur, in)
	if err != nil {
		return // Unreachable after validation; never mutate on doubt.
	}
	if in == park.InputPublish && out.Seq != ev.Seq {
		return // The engine allocates the sequence; never diverge from it.
	}
	if in == park.InputPublish {
		out.QuestionToken = ev.Token // P binds the replay fence to this admission.
	}
	e.parkSetAttempt(n, &out)
	t.Park = append(t.Park, ParkRecord{
		Root: n.view.Root, Node: n.view.ID, Token: ev.Token, Seq: ev.Seq,
		Kind: string(ev.Type), Phase: out.Phase,
	})
	if in == park.InputExpire {
		n.parkCause = CauseTimeout
		n.view.Outcome = Outcome{State: StateTimedOut, Code: "question_expired"}
	}
	if effect == park.EffectReleaseUnit {
		e.releaseUnit(n) // Y-only, exactly once (park.Release enforces it).
	}
	if effect == park.EffectReleaseUnit && out.Phase == park.PhaseResumed &&
		!out.Charged && out.Quiesced && n.view.Cause != CauseNone {
		// The containment Y of a charged R under a latched cause (stop or
		// hard item deadline): the leaf now holds no unit and no
		// unconfirmed physical activity, so it settles DIRECTLY to the
		// cause state (L9/B5) — the Outcome code (e.g. task_deadline) was
		// latched at expiry/deadline or by parkCancel — with no Cancelling
		// wait and no extra stop command; the pending containment stop's
		// report, if any, is stale against a terminal leaf.
		e.parkSetResume(n, false) // A stopped leaf's pending continuation never admits.
		e.terminal(n, causeState(n.view.Cause), t)
	}
	if in == park.InputExpire && out.Charged {
		// Expire while unconfirmed driver/claim activity still holds the
		// unit (L9): latch the cause NOW (first-cause-wins, so a later stop
		// can never beat the earlier expiry) and contain the activity with
		// the ordinary stop command; the disposition settles through the
		// containment Y, which returns the unit.
		if n.view.Cause == CauseNone {
			n.view.Cause = CauseTimeout
			t.change(n)
		}
		if n.view.State != StateCancelling {
			n.view.State = StateCancelling
			t.change(n)
		}
		if !n.view.ControlPending {
			n.view.Control = ControlPending
			n.view.ControlPending = true
			t.change(n)
			t.Commands = append(t.Commands, Command{Type: CommandStopLeaf, Node: n.view.ID, Token: n.view.Token, Cause: n.view.Cause})
		}
	}
	if out.Phase.Disposition() && !out.Charged {
		// L8: the disposition settles only after the held unit is returned.
		if n.view.Cause == CauseNone {
			n.view.Cause = n.parkCause
			t.change(n)
		}
		e.terminal(n, causeState(n.view.Cause), t) // The Outcome code was latched at expiry or deadline.
	}
	// No t.change for a pure phase delta: the leaf's NodeView is unchanged
	// (base lifecycle × question phase), so legacy views/records stay
	// byte-identical; dispositions changed the view via terminal above.
}

// parkCancel records the K disposition on an ordinary stop of a leaf with a
// live question phase (L8: stop before C cancels the question; stop after C
// cancels the continuation). The cause latch and stop command are the
// caller's (Engine.cancel); a dispositioned attempt is left alone — it
// already holds its final receipt, and a still-charged disposition returns
// its unit only through the containment Y. The charge is never released
// here: unconfirmed physical activity keeps the unit (L9), and a resumed
// phase is never rewritten (L7/L8): stop/deadline after C preserves the R
// receipt and cancels the running continuation — only an unresolved W/A
// question becomes K.
func (e *Engine) parkCancel(n *treeNode, t *coreTransition) {
	if n.park == nil {
		return
	}
	if n.view.Cause == CauseTimeout {
		// A hard item deadline is distinct from the unanswered-question TTL.
		n.view.Outcome = Outcome{State: StateTimedOut, Code: "task_deadline"}
		n.parkCause = CauseTimeout
	}
	if n.park.Phase.Disposition() || n.park.Phase == park.PhaseResumed {
		return
	}
	e.parkSetResume(n, false) // A cancelled question never resumes (L8).
	// L8: an UNANSWERED wait disposed by the item's hard deadline (the
	// only cause the deadline path latches here) is an expiry, not a
	// cancellation — the X receipt matches the question-TTL disposition.
	in := park.InputCancel
	if n.park.Phase == park.PhaseWaiting && n.view.Cause == CauseTimeout {
		in = park.InputExpire
		n.parkCause = CauseTimeout
	} else if n.view.Cause == CauseTimeout {
		n.parkCause = CauseTimeout
	}
	out, _, err := park.Transition(*n.park, in)
	if err != nil {
		return // Unreachable for a non-dispositioned phase; never mutate on doubt.
	}
	e.parkSetAttempt(n, &out)
	t.Park = append(t.Park, ParkRecord{
		Root: n.view.Root, Node: n.view.ID, Token: n.view.Token, Seq: out.Seq,
		Kind: string(in), Phase: out.Phase,
	})
}

// parkSettleLeaf disposes the park lane when a leaf settles through
// the ordinary path (executor report, start failure, pending cancellation):
// an unresolved W/A question gets its K disposition (stale W/A must never
// survive a terminal leaf), and the charge mirror is cleared exactly once
// with the unit ledger the caller already decremented. The phase delta rides
// t.Park like every park edge. A resumed phase keeps its R receipt (L7/L8):
// only its charge mirror is aligned, the consumed answer is never rewritten
// to K. The final phase value is stored back UNCONDITIONALLY: a post-Y
// uncharged W/A ordinary settlement previously left the stale W/A phase on
// a terminal node.
func (e *Engine) parkSettleLeaf(n *treeNode, t *coreTransition) {
	if n.park == nil {
		return
	}
	e.parkSetResume(n, false) // A settled leaf's pending continuation never admits.
	cur := *n.park
	if cur.Phase == park.PhaseResumed {
		// The caller's releaseUnit already cleared the ledger; mirror it as
		// the CONFIRMED exit the settlement report physically is: uncharged
		// AND quiesced, so the settled R image validates. The R receipt and
		// its phase stand (L7/L8); parkSettleLeaf entry already cleared the
		// pending continuation admission.
		if cur.Charged {
			released, err := park.Release(cur)
			if err != nil {
				return // Unreachable after the caller's ledger release; never mutate on doubt.
			}
			cur = released
		}
		e.parkSetAttempt(n, &cur)
		t.Park = append(t.Park, ParkRecord{
			Root: n.view.Root, Node: n.view.ID, Token: n.view.Token, Seq: cur.Seq,
			Kind: string(EventSettled), Phase: cur.Phase,
		})
		return
	}
	if !cur.Phase.Disposition() {
		out, _, err := park.Transition(cur, park.InputCancel)
		if err != nil {
			return
		}
		cur = out
		t.Park = append(t.Park, ParkRecord{
			Root: n.view.Root, Node: n.view.ID, Token: n.view.Token, Seq: cur.Seq,
			Kind: string(park.InputCancel), Phase: cur.Phase,
		})
	}
	if cur.Charged {
		// Mirror of the caller's releaseUnit: the attempt image must agree
		// with the ledger (parkTestCheckAccounting), exactly once per unit.
		if out, err := park.Release(cur); err == nil {
			cur = out
		}
	}
	e.parkSetAttempt(n, &cur)
}

// parkCounts adds the PARK-lane leaf counts. All three fields are zero for
// every leaf without a park attempt, so legacy Counts JSON is byte-identical.
func parkCounts(a *park.Attempt, counts *Counts) {
	if a == nil || a.Phase == park.PhaseNone {
		return
	}
	switch a.Phase {
	case park.PhaseWaiting:
		counts.WaitingForAnswer++
	case park.PhaseAnswered:
		counts.AnsweredNotConsumed++
	}
	if a.Charged {
		counts.ParkedCharged++
	}
}

// parkCancelQuiesced is the PARK cancellation step of Engine.cancel for a
// leaf past StatePending: it first records the K disposition on a live
// question phase (parkCancel), then reports whether this same projection
// can settle the leaf directly as a terminal cause state. That is the L9/B5
// case: a parked, already-confirmed-quiesced leaf holds no unit and no
// unconfirmed physical activity, so the owner settles it here (K recorded
// before the cause terminal, sequential on_fail still handled by the settle
// pass), with no Cancelling hop and no stop command issued. Returns true
// only when the caller must return immediately after the terminal.
func (e *Engine) parkCancelQuiesced(n *treeNode, t *coreTransition) bool {
	e.parkCancel(n, t)        // K/X disposition for a live question phase, if any.
	e.parkSetResume(n, false) // A stopped leaf's pending continuation never admits.
	return n.park != nil && n.park.Quiesced && !n.park.Charged
}

// parkResumePending reports whether any node matches the pre-change O(n) test.
func (e *Engine) parkResumePending() bool {
	return e.pendingResumeCount > 0
}

// parkQuestionLive reports whether the leaf holds an UNRESOLVED question
// (W or A): while it stands, a late completion of the SUSPENDED driver is
// stale by contract and new Output/Inject pins are refused, so a pin
// acquired after P can never invalidate the Y quiescence barrier.
func (e *Engine) parkQuestionLive(id ID) bool {
	n := e.nodes[id]
	return n != nil && n.park != nil && (n.park.Phase == park.PhaseWaiting || n.park.Phase == park.PhaseAnswered)
}

// parkAnswerSuperseded reports whether the leaf's park attempt supersedes
// the suspended old driver: an unresolved W/A question, or a charged X/K
// disposition (finding: stale-completion policy extended past W/A), does.
// A completion/settlement reported in either window is stale by contract
// and must be ignored AND terminated by the Runner — never applied as an
// EventSettled that would settle the parked attempt or beat the latched
// task_deadline outcome (only the containment Y settles a charged X/K).
func (e *Engine) parkAnswerSuperseded(id ID) bool {
	n := e.nodes[id]
	if n == nil || n.park == nil {
		return false
	}
	if n.park.Phase == park.PhaseWaiting || n.park.Phase == park.PhaseAnswered {
		return true
	}
	// A charged R under a latched cause whose continuation Start has NOT
	// returned (the leaf's current admission is not yet accepted) is a
	// pre-return containment window: the continuation never began, only
	// the containment Y may dispose it, so a completion reported here is
	// stale by contract — dropped AND terminated, never applied as an
	// EventSettled. Without this fence the report terminalizes the leaf
	// before its Y (L10 then refuses the ack with ErrTerminal forever),
	// while the Runner's Y quiescence barrier demands a physical report —
	// the containment ack would be unreachable through real intake. An
	// ACCEPTED continuation (Start returned) keeps the ordinary settlement:
	// its completion is a real termination fact that settles the leaf.
	if n.park.Phase == park.PhaseResumed && n.park.Charged && n.view.Cause != CauseNone && !n.accepted {
		return true
	}
	return n.park.Phase.Disposition() && n.park.Charged
}

// parkDispositionCharged reports a charged X/K containment hold: new
// Output/Inject pins are refused for the same reason as a live W/A — a pin
// could keep the containment Y barrier blocked or attach to the doomed
// execution.
func (e *Engine) parkDispositionCharged(id ID) bool {
	n := e.nodes[id]
	return n != nil && n.park != nil && n.park.Phase.Disposition() && n.park.Charged
}

// parkTokenStale reports whether a completion token predates the leaf's
// current park attempt identity: after C the continuation admission re-armed
// a NEW token (R), so a completion physically returned by the old driver is
// stale by contract — the Runner must terminate it and drop the report,
// never pass it as an EventSettled (validation would reject the stale token
// and leave the report retained on the attempt).
func (e *Engine) parkTokenStale(id ID, token uint64) bool {
	n := e.nodes[id]
	return n != nil && n.park != nil && n.park.Phase == park.PhaseResumed && n.view.Token != token
}

// parkDriverDone reports a leaf whose Runner attempt never retires by itself:
// parked on a quiesced question, or settled by the Engine while parked.
func (e *Engine) parkDriverDone(id ID) bool {
	n := e.nodes[id]
	return n != nil && n.park != nil && (n.view.State.Terminal() || n.park.Quiesced && !n.park.Charged)
}

// parkReleaseIfHeld releases the unit ledger only while the leaf still
// holds it: a park attempt whose unit Y already returned (uncharged) must
// not release again, so the mirror stays exact. Legacy leaves (no park
// attempt) and charged leaves always release here, byte-identical to
// before. Call parkSettleLeaf right after to dispose the lane and align
// the charge mirror before the terminal.
func (e *Engine) parkReleaseIfHeld(n *treeNode) {
	if n.park == nil || n.park.Charged {
		e.releaseUnit(n)
	}
}

// ParkRef is one actionable parked leaf reference inside a BatchView
// snapshot (dormant, internal): identifiers and the phase value only, no
// question text, answer bytes or receipt content. QuestionToken and Seq
// carry the Q fence — the admission token that published the current
// question and its engine-allocated sequence — so an authorized reader
// can list the exact question; carrying them grants no answer authority.
type ParkRef struct {
	Node          ID
	Phase         park.Phase
	Charged       bool
	QuestionToken uint64
	Seq           uint64
}

// parkSnapshotRef appends the actionable park reference of leaf c to the
// batch snapshot v, inside the SAME single pass that captured the counts:
// an unresolved question (W/A), a pending continuation admission or a
// charged attempt (containment hold or running continuation) is
// actionable; a dispositioned, uncharged attempt is a final receipt and is
// not.
func (e *Engine) parkSnapshotRef(v *BatchView, c *treeNode) {
	if c.task == nil || c.park == nil || c.park.Phase == park.PhaseNone ||
		c.park.Phase.Disposition() && !c.park.Charged || c.park.Phase == park.PhaseResumed && !c.park.Charged {
		return
	}
	v.ParkQuestions = append(v.ParkQuestions, ParkRef{
		Node: c.view.ID, Phase: c.park.Phase, Charged: c.park.Charged,
		QuestionToken: c.park.QuestionToken, Seq: c.park.Seq,
	})
}

func (e *Engine) parkStartRejected(n *treeNode, t *coreTransition) {
	if n.park == nil || !n.park.Charged {
		return
	}
	out, err := park.Release(*n.park)
	if err != nil {
		return
	}
	out.Phase = park.PhaseAnswered
	e.parkSetAttempt(n, &out)
	e.parkSetResume(n, true)
	n.view.Attempts-- // A refused transient claim is not an attempt.
	t.Park = append(t.Park, ParkRecord{
		Root: n.view.Root, Node: n.view.ID, Token: n.view.Token, Seq: out.Seq,
		Kind: string(EventStartRejected), Phase: out.Phase,
	})
}

// parkMirrorRelease mirrors a ledger release performed outside the park
// edges into the value: the continuation dispatched by the ordered admit
// loop is charged in the value (parkResumeCommit), so when its Start is
// rejected and the shared body's releaseUnit returns the unit, the R value
// must not keep a charge the ledger no longer counts. The settled R receipt
// stands; a capacity rejection re-requests the continuation under the
// ordinary gates (settled R is a valid admission-ready image).
func (e *Engine) parkMirrorRelease(n *treeNode, t *coreTransition) {
	if n.park == nil || !n.park.Charged {
		return
	}
	out, err := park.Release(*n.park)
	if err != nil {
		return // Unreachable for a charged, unquiesced R; never mutate on doubt.
	}
	e.parkSetAttempt(n, &out)
	e.parkSetResume(n, out.Phase == park.PhaseResumed)
	t.Park = append(t.Park, ParkRecord{
		Root: n.view.Root, Node: n.view.ID, Token: n.view.Token, Seq: out.Seq,
		Kind: string(EventStartRejected), Phase: out.Phase,
	})
}

// Detach drops one handed-off root from the engine WITHOUT a host-closing
// cancel (PORT-C2, dormant: called only by the Runner handoff detach). The
// subtree leaves every index, live park states and admitted task units are
// returned, and any later host closing skips the root because it is no longer
// in e.roots. Stored floors are untouched.
func (e *Engine) Detach(root ID) {
	n := e.nodes[root]
	if n == nil || n.parent != nil || n.view.Root != root {
		return
	}
	for _, t := range e.nodes {
		if t.view.Root == root && t.task != nil && t.view.State.Active() && (t.park == nil || t.park.Charged) {
			e.releaseUnit(t)
		}
	}
	e.remove(n)
	kept := e.roots[:0]
	for _, r := range e.roots {
		if r != n {
			kept = append(kept, r)
		}
	}
	e.roots = kept
	live := e.live[:0]
	for i, l := range e.live {
		if l != n {
			live = append(live, l)
		} else if i < e.cursor {
			e.cursor--
		}
	}
	e.live = live
	logicLive := e.logicLive[:0]
	for _, l := range e.logicLive {
		if l != n {
			logicLive = append(logicLive, l)
		}
	}
	e.logicLive = logicLive
	delete(e.known, root)
}

// HasAdmittableWork reports whether any node of the root could still be
// admitted WITHOUT a parked leaf being answered (PORT-C2 handoff). It mirrors
// candidate() over parkResumeCandidate()/eligible() WITHOUT the capacity
// gates (global, group and ancestor MaxParallel clear as work settles). The
// sequential order gate counts only behind a head that waits for an answer;
// a running head will clear it by itself. A released, terminal or cause-held
// ancestor gets the leaf SKIPPED, never started. A consumed answer latched
// for resume (parkResume) is admittable; a leaf holding an unconsumed park
// receipt (open question, or answer accepted but not yet consumed) is dormant
// and admission never restarts it.
func (e *Engine) HasAdmittableWork(root ID) bool {
	for _, n := range e.nodes {
		if n.view.Root != root || n.released || n.view.State.Terminal() || n.view.Cause != CauseNone {
			continue
		}
		if n.task == nil {
			continue // Only leaves are ever admitted.
		}
		if n.parkResume {
			// Mirror parkResumeCandidate minus the capacity gates.
			if n.park != nil && n.park.Quiesced && !n.park.Charged &&
				(n.park.Phase == park.PhaseAnswered || n.park.Phase == park.PhaseResumed) {
				return true
			}
			continue
		}
		if n.park != nil {
			continue // Unconsumed receipt: admission never restarts the leaf.
		}
		// Mirror eligible minus the capacity and temporal gates: a PENDING
		// leaf whose logic is decided and whose ancestors can never force a
		// skip.
		if n.view.State == StatePending && (n.logic == nil || n.decided) && e.parkAncestorsAdmittable(n) {
			return true
		}
	}
	return false
}

// parkAncestorsAdmittable reports whether every ancestor allows the leaf to
// be admitted without an answer: no released, terminal or cause-held ancestor,
// and no earlier sequential sibling waiting for one.
func (e *Engine) parkAncestorsAdmittable(n *treeNode) bool {
	child := n
	for p := n.parent; p != nil; p = p.parent {
		if p.released || p.view.State.Terminal() || p.view.Cause != CauseNone {
			return false
		}
		if p.view.Mode == ModeSequential {
			for _, c := range p.children {
				if !c.view.State.Terminal() {
					if c != child && e.parkAwaitsAnswer(c) {
						return false
					}
					break
				}
			}
		}
		child = p
	}
	return true
}

// parkAwaitsAnswer reports a subtree holding a leaf parked on an unconsumed
// question: it cannot settle without an answer.
func (e *Engine) parkAwaitsAnswer(n *treeNode) bool {
	if n.task != nil {
		return n.park != nil && !n.view.State.Terminal() && !n.parkResume && n.park.Quiesced &&
			!n.park.Charged && (n.park.Phase == park.PhaseWaiting || n.park.Phase == park.PhaseAnswered)
	}
	return slices.ContainsFunc(n.children, e.parkAwaitsAnswer)
}

// sealedAnswers gathers the answers n's predicate reads from producers that
// completed. A trailing line break is how the value was typed, not the value:
// no literal can contain one, so it is dropped before comparing.
func sealedAnswers(n *treeNode) (map[string]string, error) {
	var values map[string]string // Allocated only for a found answer.
	for _, id := range n.logic.Program.AnswerRefs() {
		producer := n.parent.logicNames[id][0] // A family never exports.
		a := producer.answer
		if a == nil || producer.view.State != StateCompleted {
			continue
		}
		if a.err != nil {
			return nil, a.err
		}
		if a.found {
			if values == nil {
				values = map[string]string{}
			}
			values[id] = strings.TrimRight(a.value, "\r\n")
		}
	}
	return values, nil
}
