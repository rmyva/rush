// RE part B (task #412 lane REB): the exact parked-answer DRIVE helper. The
// coordinator's exact accept (BatchAcceptChildAnswerExact) commits the bytes;
// this helper then drives the parked execution to consume them through the
// injected ParkPort (Runner.DeliverParkEvent) ONLY — it never holds a writer
// connection, the registry lock or a scope lock across a Runner call, never
// launches a Start manually, and never invents a Y.
//
// Order contract (re_design §3 step 4, jobbatch engine_park.go): the host
// adapter sends EventAnswerAccepted (A1) after the accept commit; the engine
// C request (EventAnswerConsumed) may follow ONLY after the parked
// execution's own watcher delivered and the engine acknowledged Y
// (quiescence), PROVEN here by the committed park image (latest-by-NODE,
// still referring to the ORIGINAL Q: publishing token, sequence, quiesced,
// uncharged). A1 may precede Y; C cannot. Both events carry ONLY the
// ORIGINAL question's Node, Token and Seq.
//
// C is a pure ADMISSION REQUEST (engine_park.go §capacity): the ordinary
// scheduler admits the continuation, commits the R delta and dispatches the
// Start; the resumed Start's state.ConsumeResumedAnswer executes the real
// child C transaction before any provider call. This helper therefore NEVER
// consumes store-side and never launches anything after C.
//
// Fail-closed reads: BOTH the retained-receipt reader (ReadAnswer) and the
// committed park-image reader (ReadImages) are REQUIRED; a read error or a
// missing receipt returns DrivePending and delivers nothing. The post-Y
// callback (YCallbackParkPort) can fire before any accept POST: without a
// receipt there is nothing to drive — pending, no A1, no C, no sleep.
// Either arrival order is repaired by driving the same Q again. A repeated
// accepted event or a C already pending/admitted is an engine no-op
// (jobbatch parkNoOp). An expired/cancelled image disposition, a terminal
// leaf, or an image that no longer refers to the ORIGINAL Q (re-park) is
// DriveAborted — never work against a different question.
package childagent

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch/park"
	"github.com/PHPCraftdream/rush/internal/store/db"
)

// ExactDriveProgress is the drive observation of one driveExact(Q) call:
// an observation, never a new identity.
type ExactDriveProgress uint8

const (
	// DrivePending: the answer is accepted (durable A1 receipt) and still
	// waiting to be consumed (park image still charged and un-quiesced, or
	// a read proved nothing yet). Retry by calling DriveExactAnswer again
	// (or through the post-Y callback).
	DrivePending ExactDriveProgress = iota
	// DriveConsumed: the committed park image shows the RESUMED phase (the
	// engine C edge applied) or the registry latched the C receipt — no
	// further engine call is made.
	DriveConsumed
	// DriveAborted: the parked question is gone or superseded — a
	// terminal/expired/cancelled image disposition, an image that no longer
	// refers to the ORIGINAL Q, or a registry mismatch. Never drive a
	// different question.
	DriveAborted
)

// ExactDriveAddress is the full address one drive call is fenced to.
type ExactDriveAddress struct {
	Owner          string
	Ref            resume.QuestionRef
	ChildSessionID string
	Depth          int
	RouteRevision  int64
}

// ExactDriveDeps are the injected drive ports; ALL are required (fail
// closed). ReadAnswer is the read-only retained-receipt reread
// (db.Queries.GetBatchAnswer shape); ReadImages the read-only committed
// park-image ledger reread (db.Queries.ReadBatchParkImages shape) — both run
// to completion on the caller's handle, with NO open rows, BEFORE any
// ParkPort call. Wait bounds the idempotent A1 retry only.
type ExactDriveDeps struct {
	Park       ParkPort
	Registry   *ResumeRegistry
	ReadAnswer func(ctx context.Context, ref resume.QuestionRef) (db.BatchAnswer, bool, error)
	ReadImages func(ctx context.Context, owner, root string) ([]db.BatchParkImageRow, error)
	Wait       ParkRetryWait
}

// YCallbackParkPort wraps port so that AFTER a successful
// EventParkAcknowledged delivery the caller's onY runs: the watcher's
// successful-Y callback and a post-A1 call both invoke the same drive, so
// either arrival order consumes without a sleep or an invented Y.
func YCallbackParkPort(port ParkPort, onY func()) ParkPort {
	return ParkPortFunc(func(ctx context.Context, e jobbatch.Event) error {
		err := port.DeliverParkEvent(ctx, e)
		if err == nil && e.Type == jobbatch.EventParkAcknowledged && onY != nil {
			onY()
		}
		return err
	})
}

// DriveOnAck drives the parked question once its park is acknowledged: an
// answer accepted before that has nothing else to deliver it. Without both
// readers the port is returned unchanged.
func DriveOnAck(port ParkPort, d ExactDriveDeps, parked func() ExactDriveAddress) ParkPort {
	if d.ReadAnswer == nil || d.ReadImages == nil {
		return port
	}
	return YCallbackParkPort(port, func() {
		ctx, cancel := context.WithTimeout(context.Background(), driveOnAckTimeout)
		defer cancel()
		if _, err := DriveExactAnswer(ctx, d, parked()); err != nil {
			slog.Warn("batch park: drive after acknowledgement failed", "err", err)
		}
	})
}

const driveOnAckTimeout = 10 * time.Second

// parkEventRefusal classifies one engine refusal: terminal/released leaves
// must never start work; every other refusal is the retryable "answer
// pending" signal — retried only by another drive call, never by sleeping
// here.
func parkEventRefusal(err error) ExactDriveProgress {
	switch {
	case errors.Is(err, jobbatch.ErrTerminal), errors.Is(err, jobbatch.ErrReleased),
		errors.Is(err, jobbatch.ErrUnknownNode):
		return DriveAborted
	}
	return DrivePending
}

// exactImageFor inspects the node's LATEST committed park image (the ledger
// is ascending; the last row for the node wins) and classifies it against
// the ORIGINAL question:
//
//	found=false            — no image at all (conservative pending)
//	superseded             — the latest image no longer refers to this Q
//	                       (token/sequence mismatch: a re-park replaced it)
//	disposition            — expired/cancelled: the question is gone
//	resumed                — the engine C edge applied (consumed)
//	ready                  — answered, quiesced, uncharged: C may go
//	charged                — still charged (and/or not quiesced): pending
//
// ClassifyImage inspects the node's LATEST committed park image (ascending
// ledger, last row for the node wins) against the ORIGINAL question and
// reports its phase plus one of the ExactImage states (exported for
// read-only consumers that must classify without driving).
func ClassifyImage(images []db.BatchParkImageRow, ref resume.QuestionRef) (park.Phase, ExactImageState) {
	return exactImageFor(images, ref)
}

// ExactImage states, exported for read-only classifiers.
const (
	ExactImageNone        = exactImageNone
	ExactImageCharged     = exactImageCharged
	ExactImageReady       = exactImageReady
	ExactImageResumed     = exactImageResumed
	ExactImageDisposition = exactImageDisposition
	ExactImageSuperseded  = exactImageSuperseded
)

// ExactImageState is the classification result of ClassifyImage.
type ExactImageState = exactImageState

func exactImageFor(images []db.BatchParkImageRow, ref resume.QuestionRef) (phase park.Phase, state exactImageState) {
	var latest *db.BatchParkImageRow
	for i := range images {
		if images[i].NodeID == ref.NodeID {
			latest = &images[i] // ascending ledger: latest-by-node wins
		}
	}
	if latest == nil {
		return "", exactImageNone
	}
	phase = park.Phase(latest.State.Phase)
	if latest.State.QuestionToken != ref.Token || latest.Seq != ref.Sequence {
		return phase, exactImageSuperseded
	}
	if phase.Disposition() {
		return phase, exactImageDisposition
	}
	if phase == park.PhaseResumed {
		return phase, exactImageResumed
	}
	if phase == park.PhaseAnswered && latest.State.Quiesced && !latest.State.Charged {
		return phase, exactImageReady
	}
	return phase, exactImageCharged
}

type exactImageState uint8

const (
	exactImageNone exactImageState = iota
	exactImageCharged
	exactImageReady
	exactImageResumed
	exactImageDisposition
	exactImageSuperseded
)

// DriveExactAnswer drives one parked question's accepted answer to
// consumption. Fresh-accept order is the CALLER's (probe first, accept via
// the store with host time, THEN drive); this helper is also the post-A1 and
// post-Y repair path: it re-reads the registry snapshot, the retained
// receipt and the matching committed park image on EVERY call and, while
// the question is still charged and unanswered, leaves the answer pending
// instead of forcing anything. The resumed Start — never this helper —
// performs the real child C transaction.
func DriveExactAnswer(ctx context.Context, d ExactDriveDeps, a ExactDriveAddress) (ExactDriveProgress, error) {
	switch {
	case d.Park == nil, d.Registry == nil, d.ReadAnswer == nil, d.ReadImages == nil:
		// Fail closed: without both read-only proofs nothing is delivered.
		return DrivePending, errors.New("batch park drive: park port, registry, receipt and image readers are required")
	}
	// The retained receipt is read FIRST — before the registry and the
	// image — and it is the ONLY consumed proof: ConsumedMessageID set
	// returns DriveConsumed immediately, with NO registry and NO engine
	// call, even when the registry entry is absent or replaced.
	answer, answerOK, answerErr := d.ReadAnswer(ctx, a.Ref)
	if answerErr != nil || !answerOK {
		// Read error or the post-Y callback firing before any accept POST:
		// pending, no registry, no engine call.
		return DrivePending, nil
	}
	if answer.ConsumedMessageID.Valid {
		return DriveConsumed, nil
	}
	_, verdict := d.Registry.Probe(a.Owner, a.Ref.RootID, a.Ref.NodeID, a.Ref.Token, a.Ref.Sequence, a.ChildSessionID, a.RouteRevision, a.Depth)
	switch verdict {
	case ProbeMismatch:
		// The registry moved to another question of this scope: refuse —
		// never answer the wrong question.
		return DriveAborted, nil
	case ProbeNone, ProbeNotReady:
		// Entry consumed-and-removed, not yet registered, or hold disarmed:
		// an UNCONSUMED receipt stays pending; a retry (or the post-Y
		// callback) repairs. Missing registry is never an abort or a live
		// fallback.
		return DrivePending, nil
	}
	// Read-only park-image reread (closed before the Runner call).
	images, readErr := d.ReadImages(ctx, a.Owner, a.Ref.RootID)
	if readErr != nil {
		return DrivePending, nil // conservative: unknown image state stays pending
	}
	_, imageState := exactImageFor(images, a.Ref)
	switch imageState {
	case exactImageSuperseded, exactImageDisposition:
		// The image no longer refers to the ORIGINAL Q, or the question is
		// expired/cancelled: never work against a different question.
		return DriveAborted, nil
	case exactImageResumed:
		// R (PhaseResumed) is the RESUMED phase, not yet the durable C
		// proof (ConsumedMessageID): the resumed Start may still be repeating
		// its C transaction. Stay pending; the receipt read decides consumed.
		return DrivePending, nil
	}
	// A1 is delivered ONLY when the committed image does not already show it
	// applied (answered/resumed): the Y-before-A1 drive must A1, the
	// A1-before-Y callback drive must NOT re-send it (the engine would treat
	// a repeated A1 as a park no-op, but the trigger contract asserts the
	// effective edges: exactly one A1). A failed/absent A1 (image still
	// waiting) is retried idempotently.
	phase, _ := exactImageFor(images, a.Ref)
	if phase != park.PhaseAnswered && phase != park.PhaseResumed {
		a1 := jobbatch.Event{Type: jobbatch.EventAnswerAccepted, Node: jobbatch.ID(a.Ref.NodeID), Token: uint64(a.Ref.Token), Seq: uint64(a.Ref.Sequence)}
		if err := RetryBounded(ctx, d.Wait, func() error { return d.Park.DeliverParkEvent(ctx, a1) }); err != nil {
			return parkEventRefusal(err), err
		}
	}
	// RE-READ the latest image AFTER the acknowledged A1: the pre-A1 read
	// is stale by construction in the Y-before-A1 arrival order (the image
	// was still waiting when read; A1 just answered it), and the Y callback
	// may already have fired — there is no second POST to repair.
	images, readErr = d.ReadImages(ctx, a.Owner, a.Ref.RootID)
	if readErr != nil {
		return DrivePending, nil
	}
	_, imageState = exactImageFor(images, a.Ref)
	switch imageState {
	case exactImageSuperseded, exactImageDisposition:
		return DriveAborted, nil
	case exactImageResumed:
		// R, not durable C: pending (see the pre-A1 read above).
		return DrivePending, nil
	}
	if imageState != exactImageReady {
		// The matching park image is still charged and un-quiesced: leave
		// the answer pending WITHOUT attempting a C (C cannot precede Y)
		// and WITHOUT sleeping — the successful-Y callback (wrapped park
		// port) or a replay drives the same Q again.
		return DrivePending, nil
	}
	// C — ONLY after the committed image proved quiescence for the ORIGINAL
	// Q. ONE attempt: a refusal here is the "Y still pending" signal
	// (pending, no sleep); a terminal refusal aborts; the post-Y callback or
	// a replay repairs. C is a pure ADMISSION REQUEST: the ordinary
	// scheduler commits R and dispatches the Start whose
	// state.ConsumeResumedAnswer performs the real child C — this helper
	// never consumes and never launches anything.
	c := jobbatch.Event{Type: jobbatch.EventAnswerConsumed, Node: jobbatch.ID(a.Ref.NodeID), Token: uint64(a.Ref.Token), Seq: uint64(a.Ref.Sequence)}
	if err := d.Park.DeliverParkEvent(ctx, c); err != nil {
		if prog := parkEventRefusal(err); prog == DriveAborted {
			return DriveAborted, nil
		}
		return DrivePending, nil // post-commit drive failure keeps the nonempty receipt pending
	}
	// The C request is IN: the ordinary scheduler owes the admission, the R
	// commit, the Start and the resumed Start's real child C. Until those
	// land the observation stays accepted_pending (an honest observation,
	// never a promise).
	return DrivePending, nil
}
