package apibatch

import (
	"context"
	"database/sql"
	"errors"
	"net/http"

	appPkg "github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/app/appbatch"
	"github.com/PHPCraftdream/rush/internal/serve/server/rest/api"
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
