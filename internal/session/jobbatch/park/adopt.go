package park

// adopt.go is the ADOPT-A pure validator (#293, joint plan row 19, first
// increment): value-only validation of a SAVED park image plus its durable
// step cursor and adoption epoch, exactly as a later adoption lane will
// read them from batch_park_images + batch_adopt_park_cursors. It is pure:
// no Runner, no engine, no database, no I/O, no clock, and it NEVER
// mutates its input (all value receivers). Distinct typed refusals let a
// recovery caller classify corrupt history from stale identity (RC-H).

import "errors"

// AdoptImageVersion is the only saved-image format version this validator
// understands. A higher (or non-positive) version is refused, never guessed.
const AdoptImageVersion = 1

// Typed, mutually distinct refusals for the adoption validator. Callers
// match with errors.Is; each reports exactly one failure class.
var (
	// ErrSavedImageCorrupt: the image itself violates a durable invariant
	// (ValidateImage failed) -- truncated or internally inconsistent history.
	ErrSavedImageCorrupt = errors.New("park: adopt: saved image corrupt")
	// ErrUnknownVersion: the saved image's format version is not
	// AdoptImageVersion; its bytes are not interpretable here.
	ErrUnknownVersion = errors.New("park: adopt: unknown image version")
	// ErrMissingParts: a required adoption field is absent (claim host,
	// epoch, or a non-positive attempt identity at the adoption level).
	ErrMissingParts = errors.New("park: adopt: missing image parts")
	// ErrCursorOutside: the durable step cursor is not inside the saved
	// image's durable committed-step-count bound (negative or beyond the
	// persisted steps bound). It is compared against the STORED bound, not
	// the image's own cursor field (D2).
	ErrCursorOutside = errors.New("park: adopt: cursor outside image")
	// ErrEpochBelowFloor: the adoption epoch is below the stored epoch
	// floor (RC-H-Epoch: stale taker).
	ErrEpochBelowFloor = errors.New("park: adopt: epoch below stored floor")
	// ErrSeqBelowFloor: the image's QUESTION sequence is below the stored
	// question-sequence floor (stale origin replaying old history).
	ErrSeqBelowFloor = errors.New("park: adopt: sequence below stored floor")
	// ErrProjectionBelowFloor: the saved/imported projection/runner
	// sequence is below the stored sequence floor. A receiving host must
	// never seed a lower sequence than an imported checkpoint floor (R-H:
	// seed above imported root/node sequence floors and existing runner
	// sequence). Deliberately DISTINCT from ErrSeqBelowFloor: Image.Seq
	// is the logical QUESTION sequence and never proves the projection
	// high-water; a high question sequence must not mask a low projection
	// sequence.
	ErrProjectionBelowFloor = errors.New("park: adopt: projection sequence below stored floor")
)

// SavedImage is one saved park image as adoption reads it durably: the
// format version, the attempt image, the durable step cursor stored beside
// it, the epoch-scoped adoption identity that saved it, and the
// epoch-local physical dispatch identifier fencing callbacks (R-H:
// (epoch, dispatch_id, node); never a PID). The logical token is
// Image.QuestionToken/Image.Token and is NEVER rewritten here.
type SavedImage struct {
	Version     int
	Image       Image
	Cursor      int64  // durable step cursor; adoption resumes strictly after it.
	Steps       int64  // durable committed-step-count bound the cursor row stores (D2): cursor must satisfy 0 <= cursor <= steps.
	Epoch       uint64 // adoption epoch that saved the image.
	ClaimHostID string // claiming host identity (domain), never a process id.
	DispatchID  string // epoch-local dispatch identifier; required.
	// ProjectionSeq is the imported checkpoint/runner projection sequence
	// high-water SAVED WITH THIS IMAGE. It is NOT Image.Seq (the logical
	// question sequence): a receiving host seeds the restored driver from
	// this value and must never seed below the stored floor.
	ProjectionSeq uint64
}

// AdoptFloor is the stored floor a saved image must clear to be adoptable:
// the minimum epoch, the minimum QUESTION sequence, and the minimum
// projection/runner sequence the store has already committed for this
// root/node. The projection floor is durably represented today by
// batch_nodes (root_sequence/projection_sequence) and
// batch_runner_checkpoints (sequence), so the dormant ADOPT tables need no
// new floor column; this is the pure contract those floors feed.
type AdoptFloor struct {
	Epoch      uint64
	Seq        uint64 // question-sequence floor.
	Projection uint64 // projection/runner sequence floor.
}

// ValidateSavedImage checks a saved image + cursor against the stored
// floors and returns nil iff the pair is adoptable. Refusals are typed and
// mutually distinct; evaluation order is version, missing parts (address,
// adoption identity, dispatch identifier, and a no-phase/no-attempt image
// -- an all-zero image is INCOMPLETE, not restorable), image integrity,
// cursor range, then floors. The input is never mutated.
func ValidateSavedImage(in SavedImage, floor AdoptFloor) error {
	if in.Version != AdoptImageVersion {
		return ErrUnknownVersion
	}
	if in.ClaimHostID == "" || in.Epoch == 0 || in.DispatchID == "" {
		return ErrMissingParts
	}
	// A missing address is an incomplete save (missing parts), not corrupt
	// history; only a PRESENT but inconsistent image is corrupt.
	if in.Image.RootID == "" || in.Image.NodeID == "" {
		return ErrMissingParts
	}
	if in.Image.Phase == PhaseNone {
		return ErrMissingParts // no published attempt: nothing restorable.
	}
	if err := ValidateImage(in.Image); err != nil {
		return ErrSavedImageCorrupt
	}
	// D2: the cursor is compared against the durable committed-step-count
	// bound the cursor row carries (steps), NOT against Image.Cursor: the
	// image's in-memory cursor field is not the persisted bound and a
	// corrupted or stale image must not move the acceptance boundary.
	if in.Steps < 0 || in.Cursor < 0 || in.Cursor > in.Steps {
		return ErrCursorOutside
	}
	if in.Epoch < floor.Epoch {
		return ErrEpochBelowFloor
	}
	if in.Image.Seq < floor.Seq {
		return ErrSeqBelowFloor
	}
	// Independent projection guard: a high QUESTION sequence never proves
	// the projection/runner high-water; both floors must clear on their
	// own terms.
	if in.ProjectionSeq < floor.Projection {
		return ErrProjectionBelowFloor
	}
	return nil
}
