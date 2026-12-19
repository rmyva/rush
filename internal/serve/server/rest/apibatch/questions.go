package apibatch

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	appPkg "github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/app/appbatch"
	"github.com/PHPCraftdream/rush/internal/serve/server/rest/api"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
)

// listBatchQuestionsRoute is the dormant opt-in route declaration appended to
// the wired batch table only when the App built itself with
// app.WithBatchExactQuestions. Everything else about the batch route table
// stays byte-identical.
func listBatchQuestionsRoute(a *appPkg.App) api.APIRoute {
	root := api.APIParam{Name: "root", In: "path", Required: true, Description: "Batch root ID"}
	return api.APIRoute{
		Method:  http.MethodGet,
		Pattern: "/batches/{root}/questions",
		Scope:   "read",
		Summary: "List exact questions",
		// OperationID listBatchQuestions: the OpenAPI identity of the exact
		// questions read.
		OperationID:         "listBatchQuestions",
		Handler:             retainAPIBatchService(a).listQuestionsHandler(),
		Params:              []api.APIParam{root},
		ResponseDescription: "Exact questions of the batch the token was reached by",
	}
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
	return questions, truncated, nil
}

// fmtUnavailable marks a store fault as the 503-class batch failure.
func fmtUnavailable(cause error) error {
	return errors.Join(errBatchUnavailable, cause)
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

// answerBatchQuestionExactRoute is the dormant opt-in answer route
// declaration appended to the wired batch table only when the App built
// itself with app.WithBatchExactQuestions. The owner is always the token's
// hidden service session; the route never reads one from the body.
func answerBatchQuestionExactRoute(a *appPkg.App) api.APIRoute {
	root := api.APIParam{Name: "root", In: "path", Required: true, Description: "Batch root ID"}
	node := api.APIParam{Name: "node", In: "path", Required: true, Description: "Node ID"}
	return api.APIRoute{
		Method:  http.MethodPost,
		Pattern: "/batches/{root}/nodes/{node}/answer-exact",
		Scope:   "run",
		Summary: "Answer an exact question",
		// OperationID answerBatchQuestionExact: the OpenAPI identity of the
		// exact served answer.
		OperationID:         "answerBatchQuestionExact",
		Handler:             retainAPIBatchService(a).answerExactHandler(),
		Params:              []api.APIParam{root, node},
		ResponseDescription: "Exact answer receipt; never a delivery claim",
	}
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
	Accepted         bool  `json:"accepted"`
	Delivered        bool  `json:"delivered"`
	Replayed         bool  `json:"replayed"`
	AcceptedAt       int64 `json:"accepted_at"`
	AcceptedRevision int64 `json:"accepted_revision"`
}

func (s *APIBatchService) answerExactHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		principal, _ := PrincipalFrom(r.Context())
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
			WriteAPIProblem(w, r, http.StatusPreconditionRequired, "Precondition Required", "the answer text carries no exact question identity", "", nil)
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
		status := http.StatusAccepted
		if receipt.Replayed {
			status = http.StatusOK
		}
		WriteAPIResponse(w, r, status, apiBatchAnswerExactResponse{
			Accepted: true, Delivered: false, Replayed: receipt.Replayed,
			AcceptedAt: receipt.AcceptedAt, AcceptedRevision: receipt.AcceptedRevision,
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
	switch {
	case errors.Is(err, errBatchNotFound), errors.Is(err, resume.ErrUnknownQuestion):
		apiNotFound(w, r, "batch")
	case errors.Is(err, resume.ErrNotOriginalActor),
		errors.Is(err, resume.ErrRouteNotReached),
		errors.Is(err, resume.ErrRouteUnauthorized):
		WriteAPIProblem(w, r, http.StatusForbidden, "Forbidden", "the answer is refused for this question's route", "", nil)
	case errors.Is(err, resume.ErrRouteStale),
		errors.Is(err, resume.ErrConflict),
		errors.Is(err, resume.ErrNotWaiting),
		errors.Is(err, resume.ErrExpired),
		errors.Is(err, resume.ErrStopRequested),
		errors.Is(err, sessionbatch.ErrBatchChildAnswerStaleQuestion):
		WriteAPIProblem(w, r, http.StatusConflict, "Conflict", "the answer conflicts with the question's current state", "", nil)
	case errors.Is(err, resume.ErrValidation):
		WriteAPIProblem(w, r, http.StatusBadRequest, "Bad Request", "invalid answer", "", nil)
	default:
		apiBatchFailure(w, r, fmtUnavailable(err))
	}
}
