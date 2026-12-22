package sdk

import (
	"errors"
	"fmt"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
)

// ErrDiskProviderUnavailable is the stable re-export of the sentinel
// returned when batch work requires a process-bound disk binding that is no
// longer available (released, drained, or lost to a restart). Aliased in
// sdk (not documented as agent.*) for the same internal/-visibility reason
// as ErrSessionBusy / ErrDiskProviderNotDurable: an external consumer can
// only compile errors.Is against the sdk aliases. It never falls back to
// OS disk. Kept in its own file because sdk/sdk.go is capped at 1000 lines.
var ErrDiskProviderUnavailable = agent.ErrDiskProviderUnavailable

// Batch-question sentinels (ListBatchQuestions / AnswerBatchQuestion
// preview). The two sdk-native ones carry no internal alias; the rest are
// stable re-exports of the resume/sessionbatch sentinels the exact-answer
// path surfaces — an external consumer can only compile errors.Is against
// these sdk aliases. PREVIEW: may change until the enabling step.
var (
	// ErrBatchQuestionScopeKindReserved: a BatchQuestionScope kind other
	// than the accepted "session" was requested; other kinds are reserved.
	ErrBatchQuestionScopeKindReserved = errors.New("sdk: batch question scope kind is reserved")
	// ErrBatchQuestionStoreUnavailable: a store read/write faulted; it is
	// never an empty list and never a receipt.
	ErrBatchQuestionStoreUnavailable = errors.New("sdk: batch question store unavailable")
	// ErrBatchQuestionNotFound: unknown root or question — the same
	// not-found a foreign (not-owned) root produces, without disclosure.
	ErrBatchQuestionNotFound = resume.ErrUnknownQuestion
	// ErrBatchQuestionStaleQuestion: another sequence or token of the node's
	// question — the ref names a superseded question.
	ErrBatchQuestionStaleQuestion = sessionbatch.ErrBatchChildAnswerStaleQuestion
	// ErrBatchQuestionRouteStale: the ref's route revision does not match
	// the question's current route revision.
	ErrBatchQuestionRouteStale = resume.ErrRouteStale
	// ErrBatchQuestionConflict: different bytes were already accepted for
	// the same question reference.
	ErrBatchQuestionConflict = resume.ErrConflict
	// ErrBatchQuestionNotWaiting: the question is no longer waiting for an
	// answer.
	ErrBatchQuestionNotWaiting = resume.ErrNotWaiting
	// ErrBatchQuestionReadOnlyHop: the scope is a reached prior hop that is
	// no longer the current assignee and may not answer.
	ErrBatchQuestionReadOnlyHop = resume.ErrRouteUnauthorized
	// ErrBatchQuestionValidation: malformed ref, root id or answer text.
	ErrBatchQuestionValidation = resume.ErrValidation
	// ErrBatchQuestionExpired: the question's deadline passed.
	ErrBatchQuestionExpired = resume.ErrExpired
	// ErrBatchQuestionStopRequested: a stop was requested for the question's
	// subtree; the question no longer takes an answer.
	ErrBatchQuestionStopRequested = resume.ErrStopRequested
)

// batchQuestionRefusals are the typed, pass-through refusals of the exact
// answer path (the served route's 404, 409 and 400 classes); anything else
// is a store fault.
var batchQuestionRefusals = []error{
	ErrBatchQuestionNotFound, ErrBatchQuestionStaleQuestion, ErrBatchQuestionRouteStale,
	ErrBatchQuestionConflict, ErrBatchQuestionNotWaiting, ErrBatchQuestionReadOnlyHop,
	ErrBatchQuestionValidation, ErrBatchQuestionExpired, ErrBatchQuestionStopRequested,
}

// classifyBatchQuestionAnswerError maps the exact-answer refusals onto the
// typed SDK sentinels the way the served route maps them onto 403 (the
// scope is not the question's current assignee), 409 and 404; any other
// error is a store fault and is never a receipt.
func classifyBatchQuestionAnswerError(err error) error {
	if errors.Is(err, resume.ErrNotOriginalActor) || errors.Is(err, resume.ErrRouteNotReached) {
		return fmt.Errorf("sdk: answer batch question: %w: %w", ErrBatchQuestionReadOnlyHop, err)
	}
	for _, refusal := range batchQuestionRefusals {
		if errors.Is(err, refusal) {
			return err
		}
	}
	return fmt.Errorf("sdk: answer batch question: %w", errors.Join(ErrBatchQuestionStoreUnavailable, err))
}

// classifyBatchQuestionListError keeps a malformed root id a validation
// refusal and reports every other read failure as a store fault, never as an
// empty list.
func classifyBatchQuestionListError(err error) error {
	if errors.Is(err, resume.ErrValidation) {
		return fmt.Errorf("sdk: list batch questions: %w", err)
	}
	return fmt.Errorf("sdk: list batch questions: %w", errors.Join(ErrBatchQuestionStoreUnavailable, err))
}

// ErrClientResumeOnly is returned by Run and RunWithCredentials on a Client
// opened with Options.BatchAnswerer: its batch questions end the asking turn
// and wait, so it drives paused batches only. PREVIEW: may change until the
// enabling step.
var ErrClientResumeOnly = errors.New("sdk: client opened to resume batches does not run turns")

// Reasons of a BatchResumeRefusal that a host can act on. Other reasons use
// the vocabulary `rush batch resume` prints. PREVIEW: may change until the
// enabling step.
const (
	// BatchResumeReasonNotEnabled: the Client was opened without
	// Options.BatchAnswerer.
	BatchResumeReasonNotEnabled = "not_enabled"
	// BatchResumeReasonUnknownRoot: no such root in the scope's session.
	BatchResumeReasonUnknownRoot = "unknown_root"
	// BatchResumeReasonFinished: the batch already ended.
	BatchResumeReasonFinished = "finished"
	// BatchResumeReasonNotPaused: the batch is not paused.
	BatchResumeReasonNotPaused = "not_handed_off"
	// BatchResumeReasonAlreadyDriven: a live process is running the batch.
	BatchResumeReasonAlreadyDriven = "already_driven"
	// BatchResumeReasonPausedHere: a Client of this process paused the batch
	// and is still open. Close it and resume with a new Client, or resume
	// from another process.
	BatchResumeReasonPausedHere = "host_self"
	// BatchResumeReasonBusy: the Client is already driving a batch.
	BatchResumeReasonBusy = "runner_busy"
)

// BatchResumeRefusal is why ResumeBatch did not continue a batch. PREVIEW: may
// change until the enabling step.
type BatchResumeRefusal struct {
	Reason string
	cause  error
}

func (r *BatchResumeRefusal) Error() string {
	if r.cause != nil {
		return "sdk: resume batch refused: " + r.Reason + ": " + r.cause.Error()
	}
	return "sdk: resume batch refused: " + r.Reason
}

// Unwrap returns the underlying error, so errors.Is sees a cancelled context.
func (r *BatchResumeRefusal) Unwrap() error { return r.cause }
