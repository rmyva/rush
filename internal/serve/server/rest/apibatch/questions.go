package apibatch

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/app/appbatch"
	"github.com/PHPCraftdream/rush/internal/kit/sync/pubsub"
	"github.com/PHPCraftdream/rush/internal/serve/server/rest/api"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

const (
	// batchAnswerWaitCap bounds the optional answer-status wait in seconds.
	batchAnswerWaitCap = 30
	// batchAnswerWaitPoll is the fallback store poll interval of the wait.
	batchAnswerWaitPoll = 100 * time.Millisecond
	// textAnswerDeprecation dates the text-only answer route (RFC 9745).
	textAnswerDeprecation = "@1797897600"
	// answerIdentityDetail words the 428 of an answer that names no question.
	answerIdentityDetail = "the answer text carries no exact question identity"
	// answerLostDetail words an accepted answer whose batch ended with its
	// server process; a served batch is never started as resumable.
	answerLostDetail = "saved, not delivered: the batch cannot be resumed (its process ended and it was not started as resumable)"
)

var (
	errBatchAnswerLost     = errors.New(answerLostDetail)
	errBatchAnswerIdentity = errors.New(answerIdentityDetail)
)

// exactQuestionRoutes wires the exact-question declarations to their handlers,
// in the declaration order.
func (s *APIBatchService) exactQuestionRoutes() []APIRoute {
	routes := api.ExactQuestionRouteDeclarations()
	handlers := []http.HandlerFunc{s.listQuestionsHandler(), s.answerExactHandler(), s.answerStatusHandler()}
	for i := range routes {
		routes[i].Handler = handlers[i]
	}
	return routes
}

// questionOpen reports a question not yet consumed or closed.
func questionOpen(q appbatch.LocalQuestion) bool {
	return q.Phase == resume.PhaseWaiting || q.Phase == resume.PhaseAnswered
}

// questionsResponse is the exact-questions document of one root. Each item is
// the whitelisted appbatch.LocalQuestion projection itself, so the wire JSON
// is key-for-key the reader's own.
type questionsResponse struct {
	RootID    string                   `json:"root_id"`
	Questions []appbatch.LocalQuestion `json:"questions"`
	Truncated bool                     `json:"truncated"`
}

// listQuestionsHandler serves GET /batches/{root}/questions.
func (s *APIBatchService) listQuestionsHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		principal, _ := PrincipalFrom(r.Context())
		questions, truncated, err := s.listQuestions(r.Context(), principal.TokenID, r.PathValue("root"))
		if err != nil {
			apiBatchFailure(w, r, err)
			return
		}
		WriteAPIResponse(w, r, http.StatusOK, questionsResponse{
			RootID: r.PathValue("root"), Questions: questions, Truncated: truncated,
		})
	}
}

// listQuestions reads the exact questions of the token's own root. The owner
// is ALWAYS the token's hidden service session, never a request field. A root
// of another token (or a missing one) is today's errBatchNotFound wording; a
// store read fault is a 503-class failure, never an empty list.
func (s *APIBatchService) listQuestions(ctx context.Context, tokenID, root string) ([]appbatch.LocalQuestion, bool, error) {
	if s.app == nil || !s.app.BatchOwnerRuntime() {
		return nil, false, errBatchUnavailable
	}
	fac, err := s.app.BatchCLIStore()
	if err != nil {
		return nil, false, err
	}
	owner := ServiceSessionID(tokenID)
	if _, err := fac.Store.Read(ctx, owner, root); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, false, errBatchNotFound
		}
		return nil, false, fmtUnavailable(err)
	}
	questions, truncated, err := s.app.BatchOwnerQuestions(ctx, owner, root)
	if err != nil {
		return nil, false, fmtUnavailable(err)
	}
	questions = slices.DeleteFunc(questions, func(q appbatch.LocalQuestion) bool {
		return !s.app.BatchQuestionAnswerable(owner, q)
	})
	return questions, truncated, nil
}

// fmtUnavailable marks a store fault as the 503-class batch failure.
func fmtUnavailable(cause error) error {
	return errors.Join(errBatchUnavailable, cause)
}

// deprecateTextAnswer marks the text-only answer route and links its
// successor; only where the exact route exists.
func deprecateTextAnswer(w http.ResponseWriter, root, node string) {
	successor := apiBasePath + "/batches/" + url.PathEscape(root) + "/nodes/" + url.PathEscape(node) + "/answer-exact"
	w.Header().Set("Deprecation", textAnswerDeprecation)
	w.Header().Set("Link", "<"+successor+`>; rel="successor-version"`)
}

// textAnswerRefusal refuses a text answer where the node's question is stored:
// text names no question, so a late one could answer a newer question. nil: the
// node has none, and a question held in the running turn takes the text.
func (s *APIBatchService) textAnswerRefusal(ctx context.Context, tokenID, root, node string) error {
	if s.app == nil || !s.app.BatchExactQuestions() || s.app.DB == nil {
		return nil
	}
	conn, release, err := s.app.BatchOwnerDB(ctx, ServiceSessionID(tokenID), false)
	if err != nil {
		return fmtUnavailable(err)
	}
	question, found, err := resume.OpenNodeQuestion(ctx, conn, ServiceSessionID(tokenID), root, node)
	release()
	switch {
	case err != nil:
		return fmtUnavailable(err)
	case !found:
		return nil
	case question.Phase == resume.PhaseWaiting:
		return errBatchAnswerIdentity
	case s.lostAnswerDetail(ctx, tokenID, root, node) != "": // already answered
		return errBatchAnswerLost
	}
	return errBatchNoQuestion
}

// SubmitWithPrincipalForTest runs the production intake with an explicit
// principal. It is a test seam: the served handlers derive the principal from
// authentication and remain the only production entry point. Listener tests
// use it for an owner whose token lacks the run scope. It returns the
// submitted root id.
func (s *APIBatchService) SubmitWithPrincipalForTest(ctx context.Context, principal Principal, spec jobbatch.Spec, key, body string) (string, error) {
	result, err := s.submit(ctx, principal, spec, key, body)
	return result.Root, err
}

// apiBatchAnswerExactRequest is the exact answer body: the three identity
// numbers arrive as canonical decimal strings.
type apiBatchAnswerExactRequest struct {
	Token         string `json:"token"`
	Sequence      string `json:"sequence"`
	RouteRevision string `json:"route_revision"`
	Text          string `json:"text"`
}

// apiBatchAnswerExactResponse is the receipt on the wire. First accept is a
// 202; an identical authorized retry is a 200 with replayed=true.
type apiBatchAnswerExactResponse struct {
	Accepted         bool   `json:"accepted"`
	Delivered        bool   `json:"delivered"`
	Replayed         bool   `json:"replayed"`
	AcceptedAt       int64  `json:"accepted_at"`
	AcceptedRevision int64  `json:"accepted_revision"`
	ConsumedRevision int64  `json:"consumed_revision,omitempty"`
	Ref              string `json:"ref"`
	Detail           string `json:"detail,omitempty"`
}

func (s *APIBatchService) answerExactHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		principal, _ := PrincipalFrom(r.Context())
		wait, waitErr := parseAnswerWait(r)
		if waitErr != nil {
			WriteAPIProblem(w, r, http.StatusBadRequest, "Bad Request", "invalid wait", "", nil)
			return
		}
		raw, err := apiBatchBody(r)
		if err != nil {
			var maxBytesError *http.MaxBytesError
			if errors.As(err, &maxBytesError) {
				WriteAPIProblem(w, r, http.StatusRequestEntityTooLarge, "Request Entity Too Large", "request body too large", "", nil)
				return
			}
			WriteAPIProblem(w, r, http.StatusBadRequest, "Bad Request", "invalid request body", "", err)
			return
		}
		decoder := json.NewDecoder(strings.NewReader(string(raw)))
		decoder.DisallowUnknownFields()
		var payload apiBatchAnswerExactRequest
		if err = decoder.Decode(&payload); err == nil && decoder.Decode(new(any)) != io.EOF {
			err = errors.New("trailing JSON value")
		}
		if err != nil {
			WriteAPIProblem(w, r, http.StatusBadRequest, "Bad Request", "invalid request body", "", err)
			return
		}
		if strings.TrimSpace(payload.Text) == "" || len(payload.Text) > apiRunMaxFieldBytes {
			WriteAPIProblem(w, r, http.StatusBadRequest, "Bad Request", "invalid request body", "", nil)
			return
		}
		// Text without the exact identity is a precondition failure, not a
		// generic malformed body.
		if payload.Token == "" || payload.Sequence == "" || payload.RouteRevision == "" {
			WriteAPIProblem(w, r, http.StatusPreconditionRequired, "Precondition Required", answerIdentityDetail, "", nil)
			return
		}
		token, tokenErr := resume.ParsePositiveDecimal(payload.Token)
		sequence, seqErr := resume.ParsePositiveDecimal(payload.Sequence)
		revision, revErr := resume.ParsePositiveDecimal(payload.RouteRevision)
		if tokenErr != nil || seqErr != nil || revErr != nil {
			WriteAPIProblem(w, r, http.StatusBadRequest, "Bad Request", "question identity numbers must be canonical decimals", "", errors.Join(tokenErr, seqErr, revErr))
			return
		}
		receipt, err := s.answerExact(r.Context(), principal.TokenID, r.PathValue("root"), r.PathValue("node"), token, sequence, revision, payload.Text)
		if err != nil {
			answerExactFailure(w, r, err)
			return
		}
		status := appbatch.BatchOwnerAnswerStatus{State: "accepted", Delivered: receipt.Delivered, ConsumedRevision: receipt.ConsumedRevision}
		if status.Delivered {
			status.State = "delivered"
		}
		if wait > 0 && !status.Delivered {
			waited, waitErr := s.waitAnswerStatus(r.Context(), principal.TokenID, r.PathValue("root"), r.PathValue("node"), receipt.Ref, status, wait)
			if waitErr != nil {
				if r.Context().Err() != nil {
					return
				}
				answerExactFailure(w, r, waitErr)
				return
			}
			status = waited
		}
		code := http.StatusAccepted
		if receipt.Replayed {
			code = http.StatusOK
		}
		if wait > 0 {
			if status.Delivered {
				code = http.StatusOK
			} else {
				code = http.StatusAccepted
			}
		}
		detail := ""
		if !status.Delivered {
			detail = s.lostAnswerDetail(r.Context(), principal.TokenID, r.PathValue("root"), r.PathValue("node"))
		}
		WriteAPIResponse(w, r, code, apiBatchAnswerExactResponse{
			Accepted: true, Delivered: status.Delivered, Replayed: receipt.Replayed,
			AcceptedAt: receipt.AcceptedAt, AcceptedRevision: receipt.AcceptedRevision,
			ConsumedRevision: status.ConsumedRevision, Ref: receipt.Ref, Detail: detail,
		})
	}
}

// answerExact accepts one exact answer for the token's own root. The owner is
// ALWAYS the token's hidden service session; a root of another token (or a
// missing one) is today's errBatchNotFound. Typed store refusals pass
// through; a store fault is a 503-class failure, never a receipt.
func (s *APIBatchService) answerExact(ctx context.Context, tokenID, root, node string, token, sequence, revision int64, text string) (appbatch.BatchOwnerAnswerReceipt, error) {
	if s.app == nil || !s.app.BatchOwnerRuntime() || !s.app.BatchExactQuestions() {
		return appbatch.BatchOwnerAnswerReceipt{}, errBatchUnavailable
	}
	fac, err := s.app.BatchCLIStore()
	if err != nil {
		return appbatch.BatchOwnerAnswerReceipt{}, err
	}
	owner := ServiceSessionID(tokenID)
	if _, err := fac.Store.Read(ctx, owner, root); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return appbatch.BatchOwnerAnswerReceipt{}, errBatchNotFound
		}
		return appbatch.BatchOwnerAnswerReceipt{}, fmtUnavailable(err)
	}
	return s.app.BatchOwnerAnswerExact(ctx, owner, root, node, token, sequence, revision, text)
}

// answerExactFailure maps the exact answer refusals onto the wire codes: a
// store error is never a 200 or 202.
func answerExactFailure(w http.ResponseWriter, r *http.Request, err error) {
	conflict := func(detail string) {
		WriteAPIProblem(w, r, http.StatusConflict, "Conflict", detail, "", nil)
	}
	switch {
	case errors.Is(err, errBatchAnswerIdentity):
		WriteAPIProblem(w, r, http.StatusPreconditionRequired, "Precondition Required", answerIdentityDetail, "", nil)
	case errors.Is(err, errBatchAnswerLost):
		conflict(answerLostDetail)
	case errors.Is(err, errBatchNoQuestion):
		apiBatchFailure(w, r, err)
	case errors.Is(err, errBatchNotFound), errors.Is(err, resume.ErrUnknownQuestion):
		apiNotFound(w, r, "batch")
	case errors.Is(err, resume.ErrNotOriginalActor),
		errors.Is(err, resume.ErrRouteNotReached),
		errors.Is(err, resume.ErrRouteUnauthorized):
		WriteAPIProblem(w, r, http.StatusForbidden, "Forbidden", "the answer is refused for this question's route", "", nil)
	case errors.Is(err, resume.ErrRouteStale),
		errors.Is(err, sessionbatch.ErrBatchChildAnswerStaleQuestion):
		conflict("the question identity is stale; list the questions again")
	case errors.Is(err, resume.ErrNotWaiting):
		conflict("the question cannot be answered now: its step is not parked yet or the question is closed; list the questions again")
	case errors.Is(err, resume.ErrExpired), errors.Is(err, resume.ErrRouteExpired):
		conflict("the question expired")
	case errors.Is(err, resume.ErrStopRequested),
		errors.Is(err, session.ErrBatchControlStale),
		errors.Is(err, session.ErrBatchControlTerminal):
		conflict("the step is stopping or has ended")
	case errors.Is(err, resume.ErrConflict):
		conflict("the answer conflicts with the question's current state")
	case errors.Is(err, resume.ErrValidation):
		WriteAPIProblem(w, r, http.StatusBadRequest, "Bad Request", "invalid answer", "", nil)
	default:
		apiBatchFailure(w, r, fmtUnavailable(err))
	}
}

// apiBatchAnswerStatusResponse is the status read body: delivered is true only
// when the answer's consumption receipt exists.
type apiBatchAnswerStatusResponse struct {
	State            string `json:"state"`
	Delivered        bool   `json:"delivered"`
	ConsumedRevision int64  `json:"consumed_revision,omitempty"`
	Detail           string `json:"detail,omitempty"`
}

// lostAnswerDetail is answerLostDetail when the step of an accepted, unconsumed
// answer was interrupted: only the end of the server process does that. An
// unreadable store words nothing.
func (s *APIBatchService) lostAnswerDetail(ctx context.Context, tokenID, root, node string) string {
	fac, err := s.app.BatchCLIStore()
	if err != nil {
		return ""
	}
	snapshot, err := fac.Store.Read(ctx, ServiceSessionID(tokenID), root)
	if err != nil {
		return ""
	}
	for _, n := range snapshot.Nodes {
		if n.NodeID == node && n.State == string(jobbatch.StateInterrupted) {
			return answerLostDetail
		}
	}
	return ""
}

// parseAnswerWait parses the optional wait query: integer seconds, default 0,
// capped at batchAnswerWaitCap. A negative, empty, fractional or repeated
// value is a 400-class error.
func parseAnswerWait(r *http.Request) (time.Duration, error) {
	values, present := r.URL.Query()["wait"]
	if !present {
		return 0, nil
	}
	if len(values) != 1 {
		return 0, errors.New("wait must be a single integer")
	}
	raw := values[0]
	if raw == "" {
		return 0, errors.New("wait must be an integer")
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return 0, errors.New("wait must be a non-negative integer")
		}
	}
	seconds, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || seconds > batchAnswerWaitCap {
		seconds = batchAnswerWaitCap
	}
	return time.Duration(seconds) * time.Second, nil
}

// answerStatusHandler serves GET /batches/{root}/nodes/{node}/answer-exact/{ref}.
func (s *APIBatchService) answerStatusHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		principal, _ := PrincipalFrom(r.Context())
		status, err := s.answerStatus(r.Context(), principal.TokenID, r.PathValue("root"), r.PathValue("node"), r.PathValue("ref"))
		if err != nil {
			answerExactFailure(w, r, err)
			return
		}
		detail := ""
		if !status.Delivered {
			detail = s.lostAnswerDetail(r.Context(), principal.TokenID, r.PathValue("root"), r.PathValue("node"))
		}
		WriteAPIResponse(w, r, http.StatusOK, apiBatchAnswerStatusResponse{
			State: status.State, Delivered: status.Delivered, ConsumedRevision: status.ConsumedRevision, Detail: detail,
		})
	}
}

// answerStatus reads one accepted answer's status for the token's own root.
// The owner is always the token's hidden service session; a foreign root is
// errBatchNotFound and a foreign/unknown ref is the same 404 via the App.
func (s *APIBatchService) answerStatus(ctx context.Context, tokenID, root, node, ref string) (appbatch.BatchOwnerAnswerStatus, error) {
	if s.app == nil || !s.app.BatchOwnerRuntime() || !s.app.BatchExactQuestions() {
		return appbatch.BatchOwnerAnswerStatus{}, errBatchUnavailable
	}
	fac, err := s.app.BatchCLIStore()
	if err != nil {
		return appbatch.BatchOwnerAnswerStatus{}, err
	}
	owner := ServiceSessionID(tokenID)
	if _, err := fac.Store.Read(ctx, owner, root); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return appbatch.BatchOwnerAnswerStatus{}, errBatchNotFound
		}
		return appbatch.BatchOwnerAnswerStatus{}, fmtUnavailable(err)
	}
	return s.app.BatchOwnerAnswerStatus(ctx, owner, root, node, ref)
}

// waitAnswerStatus waits for the consumption receipt without holding a store
// transaction: an in-process message event wakes it on the same host, and a
// bounded store poll covers a root consumed by another host after a handoff
// (no cross-process notification seam exists). The cap comes from the
// injected clock; the client's context cancels only the wait.
func (s *APIBatchService) waitAnswerStatus(ctx context.Context, tokenID, root, node, ref string, status appbatch.BatchOwnerAnswerStatus, wait time.Duration) (appbatch.BatchOwnerAnswerStatus, error) {
	now := s.answerWaitNow()
	deadline := now.Add(wait)
	var events <-chan pubsub.Event[message.Message]
	if s.app != nil && s.app.Messages != nil {
		events = s.app.Messages.Subscribe(ctx)
	}
	for {
		// Any state but accepted is final: waiting longer changes nothing.
		if status.Delivered || status.State != "" && status.State != "accepted" {
			return status, nil
		}
		if !now.Before(deadline) {
			return status, nil
		}
		var tick <-chan time.Time
		var timer *time.Timer
		if s.AnswerWaitTick != nil {
			tick = s.AnswerWaitTick()
		} else {
			timer = time.NewTimer(s.answerWaitPoll())
			tick = timer.C
		}
		select {
		case <-ctx.Done():
			if timer != nil {
				timer.Stop()
			}
			return status, ctx.Err()
		case _, ok := <-events:
			if !ok {
				events = nil
			}
		case <-tick:
		}
		if timer != nil {
			timer.Stop()
		}
		next, err := s.answerStatus(ctx, tokenID, root, node, ref)
		if err != nil {
			return status, err
		}
		status = next
		now = s.answerWaitNow()
	}
}

func (s *APIBatchService) answerWaitNow() time.Time {
	if s.AnswerWaitNow != nil {
		return s.AnswerWaitNow()
	}
	return time.Now()
}

func (s *APIBatchService) answerWaitPoll() time.Duration {
	if s.AnswerWaitPoll > 0 {
		return s.AnswerWaitPoll
	}
	return batchAnswerWaitPoll
}
