package resume

// answer_exact.go is the A1 transactional core (RE store half, task #411
// part A): the transaction body of resume.Accept MOVED here verbatim from
// store.go so the RE store writer (sessionbatch) can run it inside its OWN
// caller-owned transaction with the canonical notice-marker disarm instead
// of nesting a second writer. Accept keeps only its BeginTx /
// classify / Commit wrapper. Validation, the replay-first receipt
// classification and the lost-race rollback contract are byte-for-byte the
// pre-split behavior.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"

	"github.com/PHPCraftdream/rush/internal/store/db"
)

// LostRaceReplay carries a receipt classified after this transaction lost
// the batch_answers insert race. The outer caller must ROLLBACK its own
// partial rows (including the work event appended before the loss) and
// return the receipt WITHOUT committing anything. (Moved from store.go and
// exported so a fused external writer can honor the same contract the
// Accept wrapper implements.)
type LostRaceReplay struct{ Receipt Receipt }

func (e *LostRaceReplay) Error() string { return "resume: lost the answer insert race" }

// validateAnswerInput is the shared A1 request validation: the exact ref,
// the answer bytes, the actor identity and the positive monotone inputs. It
// runs before any transaction is opened (the Accept wrapper) and again on
// the caller-owned handle (AcceptTx, the fused writer).
func validateAnswerInput(in AnswerInput) error {
	if err := ValidateRef(in.Ref); err != nil {
		return err
	}
	if err := ValidateAnswerText(in.Text); err != nil {
		return err
	}
	if !validActorKind(in.ActorKind) {
		return fmt.Errorf("resume: actor_kind: %w", ErrValidation)
	}
	if err := validID("actor_session_id", in.ActorSessionID, MaxIDBytes); err != nil {
		return err
	}
	if in.AcceptedRevision <= 0 {
		return fmt.Errorf("resume: accepted_revision: %w", ErrValidation)
	}
	if in.AcceptedAt <= 0 {
		return fmt.Errorf("resume: accepted_at: %w", ErrValidation)
	}
	if in.RouteRevision <= 0 {
		return fmt.Errorf("resume: route_revision: %w", ErrValidation)
	}
	return nil
}

// AcceptTx is Accept's transactional core on a caller-supplied handle inside
// the caller's own transaction (the sessionbatch exact-answer writer fuses it
// with the session_notices marker disarm). Behavior is identical to the
// wrapper: validation, replay/conflict classification and every write run
// here; only BeginTx/Commit (and the lost-race rollback) stay with the
// wrapper. A lost race is reported as *LostRaceReplay: the caller must roll
// its transaction back and return the carried receipt without committing.
func AcceptTx(ctx context.Context, q *db.Queries, in AnswerInput) (Receipt, error) {
	if err := validateAnswerInput(in); err != nil {
		return Receipt{}, err
	}
	question, err := q.GetBatchQuestion(ctx, db.GetBatchQuestionParams{
		RootID: in.Ref.RootID, NodeID: in.Ref.NodeID, LogicalToken: in.Ref.Token, QuestionSeq: in.Ref.Sequence,
	})
	if errors.Is(err, sql.ErrNoRows) {
		return Receipt{}, fmt.Errorf("resume: no question for ref: %w", ErrUnknownQuestion)
	}
	if err != nil {
		return Receipt{}, err
	}
	// Receipt replay is classified BEFORE any new-write fence: an
	// original-actor same-byte retry returns the saved receipt even after
	// expiry, consume, a later question or a route reassignment. A
	// different actor gets no disclosure of the receipt; a different byte
	// payload is a conflict. Only a NEW answer is subject to the
	// assigned-principal, stale-route and expiry fences below.
	existing, err := q.GetBatchAnswer(ctx, db.GetBatchAnswerParams{
		RootID: in.Ref.RootID, NodeID: in.Ref.NodeID, LogicalToken: in.Ref.Token, QuestionSeq: in.Ref.Sequence,
	})
	if err == nil {
		return replayVerdict(ctx, q, in, existing)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Receipt{}, err
	}
	// New-write fences: the assigned principal at the CURRENT route
	// revision runs before any write; a missing route row fails closed.
	if question.RouteRevision != in.RouteRevision {
		return Receipt{}, fmt.Errorf("resume: route revision %d != current %d: %w",
			in.RouteRevision, question.RouteRevision, ErrRouteStale)
	}
	if err := authorizedActor(ctx, q, question, in); err != nil {
		return Receipt{}, err
	}
	if question.Phase != PhaseWaiting {
		return Receipt{}, fmt.Errorf("resume: phase %s: %w", question.Phase, ErrNotWaiting)
	}
	stopping, err := q.HasPendingBatchStop(ctx, db.HasPendingBatchStopParams{
		RootID: in.Ref.RootID, OwnerSessionID: question.OwnerSessionID, NodeID: in.Ref.NodeID,
		HostID: in.Host,
	})
	if err != nil {
		return Receipt{}, err
	}
	if stopping != 0 {
		return Receipt{}, ErrStopRequested
	}
	now, err := effectiveTime(in.AcceptedAt, question.TimeFloor)
	if err != nil {
		return Receipt{}, err
	}
	if question.HardDeadline.Valid && now >= question.HardDeadline.Int64 {
		return Receipt{}, ErrExpired
	}
	if question.ExpiresAt.Valid && now >= question.ExpiresAt.Int64 {
		return Receipt{}, ErrExpired
	}
	if now > math.MaxInt64-ResumeWindowSeconds {
		return Receipt{}, ErrOverflow
	}
	resumeBy := nullableTime(now + ResumeWindowSeconds)
	if question.HardDeadline.Valid && question.HardDeadline.Int64 < resumeBy.Int64 {
		resumeBy = question.HardDeadline
	}
	rows, err := q.UpdateBatchQuestionRevision(ctx, db.UpdateBatchQuestionRevisionParams{
		RouteRevision: question.RouteRevision, TimeFloor: now, ResumeBy: resumeBy,
		RootID: in.Ref.RootID, NodeID: in.Ref.NodeID, LogicalToken: in.Ref.Token,
		QuestionSeq: in.Ref.Sequence, ExpectedRevision: question.RouteRevision,
	})
	if err != nil {
		return Receipt{}, err
	}
	if rows != 1 {
		return Receipt{}, ErrRouteStale
	}
	// The ordered work event commits FIRST so the answer's persisted
	// accepted_revision is exactly the appended A1 event revision, all in
	// this one transaction; overflow (MaxInt64) is refused before any row
	// is written and a mismatching dedupe collision aborts everything.
	revision, err := appendWork(ctx, q, in.Ref.RootID, question.OwnerSessionID, "answer_accepted", in.Ref, in.AcceptedAt)
	if err != nil {
		return Receipt{}, err
	}
	inserted, err := q.InsertBatchAnswer(ctx, db.InsertBatchAnswerParams{
		RootID: in.Ref.RootID, NodeID: in.Ref.NodeID, LogicalToken: in.Ref.Token, QuestionSeq: in.Ref.Sequence,
		AnswerText: in.Text, TextSha256: sha256Hex(in.Text),
		ActorSessionID: in.ActorSessionID, ActorKind: in.ActorKind,
		AcceptedRevision: revision, AcceptedAt: now,
		DecisionKind: "answer", ResultReference: "",
	})
	if err != nil {
		// Lost the PK CAS race against an independent writer: classify
		// against the winner, but force a ROLLBACK so this transaction's
		// own work-event row is never committed alongside the winner.
		winner, rerr := q.GetBatchAnswer(ctx, db.GetBatchAnswerParams{
			RootID: in.Ref.RootID, NodeID: in.Ref.NodeID, LogicalToken: in.Ref.Token, QuestionSeq: in.Ref.Sequence,
		})
		if rerr != nil {
			return Receipt{}, err
		}
		verdict, verr := replayVerdict(ctx, q, in, winner)
		if verr != nil {
			return Receipt{}, verr
		}
		return Receipt{}, &LostRaceReplay{Receipt: verdict}
	}
	if rows, err := q.TransitionBatchQuestion(ctx, db.TransitionBatchQuestionParams{
		Phase: PhaseAnswered, DispositionReason: "accepted", TimeFloor: now, ResumeBy: resumeBy,
		ExpectedPhase: PhaseWaiting, RouteRevision: question.RouteRevision,
		RootID: in.Ref.RootID, NodeID: in.Ref.NodeID, LogicalToken: in.Ref.Token, QuestionSeq: in.Ref.Sequence,
	}); err != nil {
		return Receipt{}, err
	} else if rows != 1 {
		return Receipt{}, ErrRouteStale
	}
	return receiptFrom(inserted, false), nil
}
