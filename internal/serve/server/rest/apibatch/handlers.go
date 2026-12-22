package apibatch

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/serve/server/rest/api"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
)

const (
	apiBatchRetryAfter        = 5 * time.Second
	apiBatchTrustedAgentDepth = 2
)

// APIBatchNode is the explicit DTO of one batch node: never a raw row.
type APIBatchNode struct {
	ID             string `json:"id"`
	ParentID       string `json:"parent_id,omitempty"`
	Kind           string `json:"kind"`
	Ordinal        int64  `json:"ordinal"`
	State          string `json:"state"`
	Cause          string `json:"cause,omitempty"`
	Tool           string `json:"tool,omitempty"`
	OutcomeState   string `json:"outcome_state,omitempty"`
	OutcomeCode    string `json:"outcome_code,omitempty"`
	OutcomeSummary string `json:"outcome_summary,omitempty"`
	// Tolerated marks a completed leaf whose outcome_state stays failed.
	Tolerated      bool    `json:"tolerated,omitempty"`
	ChildSessionID string  `json:"child_session_id,omitempty"`
	Output         *string `json:"output,omitempty"`
	OutputStatus   string  `json:"output_status,omitempty"`
	OutputExpired  bool    `json:"output_expired,omitempty"`
	// AwaitingAnswer is set while the node's child holds an unanswered question.
	AwaitingAnswer bool   `json:"awaiting_answer,omitempty"`
	Question       string `json:"question,omitempty"`
	// Exact question identity, present only when the App opted into the
	// exact-questions chain and the owner session was reached by the
	// question. Additive: absent on legacy responses.
	Token         string `json:"token,omitempty"`
	Sequence      string `json:"sequence,omitempty"`
	RouteRevision string `json:"route_revision,omitempty"`
	Actionable    bool   `json:"actionable,omitempty"`
	// Author logic controls, read from the root's durable logic image
	// (batch_logic_definitions via ReadBatchLogicImage). Present only on
	// task nodes that actually carry author logic: a no-logic node omits
	// all three members, so legacy responses stay byte-identical.
	ItemID string   `json:"item_id,omitempty"` // the author `id`; the `id` member above is the physical engine node id
	Needs  []string `json:"needs,omitempty"`   // author-declared sibling needs
	If     *string  `json:"if,omitempty"`      // author-declared predicate source; nil = implicit guard
	// Set for a row of a static matrix: the rows share item_id. MatrixRow
	// counts from 1; MatrixValues maps each axis to the row's value.
	MatrixRow    int             `json:"matrix_row,omitempty"`
	MatrixValues json.RawMessage `json:"matrix_values,omitempty"`
}

type APIBatch struct {
	RootID    string         `json:"root_id"`
	State     string         `json:"state"`
	Done      bool           `json:"done"`
	CreatedAt int64          `json:"created_at"`
	UpdatedAt int64          `json:"updated_at"`
	Nodes     []APIBatchNode `json:"nodes"`
}

type APIBatchAccepted struct {
	RootID   string `json:"root_id"`
	State    string `json:"state"`
	Replayed bool   `json:"replayed,omitempty"`
}

type apiTaskRequest struct {
	Role            agent.RequestedModelRole `json:"role,omitempty"`
	Prompt          string                   `json:"prompt"`
	ResumeSessionID string                   `json:"resume_session_id,omitempty"`
	TimeoutSeconds  int                      `json:"timeout_seconds,omitempty"`
	MaxAgentDepth   *int                     `json:"max_agent_depth,omitempty"`
}

func batchStateDone(state string) bool {
	switch state {
	case "completed", "failed", "cancelled", "timed_out", "interrupted", "skipped":
		return true
	}
	return false
}

// batchToolName reads the tool name out of a leaf payload without exposing the payload.
func batchToolName(payload string) string {
	var leaf struct {
		Tool string `json:"tool"`
	}
	if json.Unmarshal([]byte(payload), &leaf) != nil {
		return ""
	}
	return leaf.Tool
}

func apiBatchDTO(view apiBatchView) APIBatch {
	out := APIBatch{RootID: view.Root.NodeID, State: view.Root.State, Done: batchStateDone(view.Root.State), CreatedAt: view.Root.CreatedAt, UpdatedAt: view.Root.UpdatedAt, Nodes: make([]APIBatchNode, 0, len(view.Nodes))}
	for _, node := range view.Nodes {
		out.Nodes = append(out.Nodes, apiBatchNodeDTO(node, view))
	}
	return out
}

func apiBatchNodeDTO(node db.BatchNode, view apiBatchView) APIBatchNode {
	dto := APIBatchNode{ID: node.NodeID, Kind: node.Kind, Ordinal: node.Ordinal, State: node.State, Cause: node.Cause, OutcomeState: node.OutcomeState, OutcomeCode: node.OutcomeCode, OutcomeSummary: node.OutcomeSummary}
	dto.Tolerated = jobbatch.Tolerated(node.State, node.OutcomeState)
	if node.ParentID.Valid {
		dto.ParentID = node.ParentID.String
	}
	if node.ChildSessionID.Valid {
		dto.ChildSessionID = node.ChildSessionID.String
	}
	if question, held := view.Held[node.NodeID]; held && !batchStateDone(node.State) {
		dto.AwaitingAnswer, dto.Question = true, question
		if exact, ok := view.HeldExact[node.NodeID]; ok {
			dto.Token, dto.Sequence, dto.RouteRevision = exact.Token, exact.Sequence, exact.RouteRevision
			dto.Actionable = exact.Actionable
		}
	}
	if node.Kind == "task" {
		if node.TaskPayload.Valid {
			dto.Tool = batchToolName(node.TaskPayload.String)
		}
		// Author logic is attached only from an actually read definition
		// row: a missing row leaves item_id/needs/if absent, which is exact
		// for both legacy no-logic leaves and non-leaf nodes.
		if def, ok := view.Logic[node.NodeID]; ok {
			dto.ItemID = def.Name
			dto.If = def.IfSource
			if json.Unmarshal([]byte(def.NeedsJSON), &dto.Needs) != nil || len(dto.Needs) == 0 {
				dto.Needs = nil
			}
			var family struct {
				Row    int             `json:"row"`
				Values json.RawMessage `json:"values"`
			}
			if def.Family != "" && json.Unmarshal([]byte(def.Family), &family) == nil {
				dto.MatrixRow, dto.MatrixValues = family.Row, family.Values
			}
		}
		if output, ok := view.Outputs[node.NodeID]; ok {
			dto.OutputStatus = output.Status
			if output.Status == "available" {
				dto.Output = &output.Text
			}
		} else if !view.Live {
			// An unwatched root is never observed: absent means the output
			// cannot be served, not that the task is running.
			dto.OutputStatus = "unavailable"
		} else if node.State == "pending" {
			// A pending leaf has not started, so it cannot have output.
			dto.OutputStatus = "not_started"
		} else if !batchStateDone(node.State) {
			// A watched, nonterminal leaf is genuinely running.
			dto.OutputStatus = "running"
		} else {
			// Terminal but unexpectedly absent from the live read.
			dto.OutputStatus = "unavailable"
		}
		dto.OutputExpired = dto.OutputStatus == "expired"
	}
	return dto
}

func apiBatchFailure(w http.ResponseWriter, r *http.Request, err error) {
	var invalid *batchInvalidError
	switch {
	case errors.As(err, &invalid):
		WriteAPIProblem(w, r, http.StatusBadRequest, "Bad Request", invalid.Error(), "", nil)
	case errors.Is(err, errBatchKeyConflict):
		WriteAPIProblem(w, r, http.StatusUnprocessableEntity, "Unprocessable Entity", "idempotency key was used with a different request body", "", nil)
	case errors.Is(err, errBatchOverloaded):
		retryResponseProblem(w, r)
	case errors.Is(err, errBatchNotFound):
		apiNotFound(w, r, "batch")
	case errors.Is(err, errBatchNoQuestion):
		WriteAPIProblem(w, r, http.StatusConflict, "Conflict", "the node has no current question to answer", "", nil)
	case errors.Is(err, errBatchUnavailable):
		WriteAPIProblem(w, r, http.StatusServiceUnavailable, "Service Unavailable", "batch service unavailable", "", err)
	default:
		apiReadFailure(w, r, err)
	}
}

func retryResponseProblem(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Retry-After", "5")
	WriteAPIProblem(w, r, http.StatusTooManyRequests, "Too Many Requests", "batch intake is at capacity; retry later", "", nil)
}

func apiBatchBody(r *http.Request) ([]byte, error) {
	body, err := io.ReadAll(io.LimitReader(r.Body, apiRunMaxBody+1))
	if err != nil {
		return nil, err
	}
	if len(body) > apiRunMaxBody {
		return nil, &http.MaxBytesError{Limit: apiRunMaxBody}
	}
	return body, nil
}

func apiBatchIdempotencyKey(w http.ResponseWriter, r *http.Request) (string, bool) {
	key := r.Header.Get("Idempotency-Key")
	if key != "" && !validIdempotencyKey(key) {
		WriteAPIProblem(w, r, http.StatusBadRequest, "Bad Request", "invalid Idempotency-Key", "", nil)
		return "", false
	}
	return key, true
}

func apiBatchSubmitResponse(w http.ResponseWriter, r *http.Request, result apiBatchSubmitResult) {
	w.Header().Set("Location", apiBasePath+"/batches/"+result.Root)
	WriteAPIResponse(w, r, http.StatusAccepted, APIBatchAccepted{RootID: result.Root, State: "pending", Replayed: result.Replay})
}

func (s *APIBatchService) createBatchHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		principal, _ := PrincipalFrom(r.Context())
		key, ok := apiBatchIdempotencyKey(w, r)
		if !ok {
			return
		}
		body, err := apiBatchBody(r)
		if err != nil {
			WriteAPIProblem(w, r, http.StatusBadRequest, "Bad Request", "invalid request body", "", err)
			return
		}
		// The served intake accepts only P1 fields; unsupported later-lane
		// spellings remain typed not_yet_available diagnostics. The typed
		// walker diagnostic (code and field path) is the problem detail; the
		// generic wording covers only the bare non-batch shape (err == nil).
		spec, err := agent.ParseBatchExternalSpecJSONWithAgentDepthAndLogic(body, apiBatchTrustedAgentDepth)
		if err != nil || spec.Batch == nil {
			detail := "request body must be a batch within the trusted depth cap"
			if err != nil {
				detail = err.Error()
			}
			WriteAPIProblem(w, r, http.StatusBadRequest, "Bad Request", detail, "", err)
			return
		}
		if spec.Batch.Resumable {
			WriteAPIProblem(w, r, http.StatusBadRequest, "Bad Request", "resumable batches are CLI-only; use rush batch run", "", nil)
			return
		}
		depth := apiBatchTrustedAgentDepth
		var external agent.BatchExternalSpec
		if err := json.Unmarshal(body, &external); err != nil {
			WriteAPIProblem(w, r, http.StatusBadRequest, "Bad Request", "invalid request body", "", err)
			return
		}
		if external.MaxAgentDepth != nil {
			depth = *external.MaxAgentDepth
		}
		ctx, depthErr := agent.WithAgentDepth(r.Context(), depth)
		if depthErr != nil {
			apiReadFailure(w, r, depthErr)
			return
		}
		result, err := s.submit(ctx, principal, spec, key, string(body))
		if err != nil {
			apiBatchFailure(w, r, err)
			return
		}
		apiBatchSubmitResponse(w, r, result)
	}
}

// createTaskHandler is the one-prompt convenience: one `agent` item in a batch.
func (s *APIBatchService) createTaskHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		principal, _ := PrincipalFrom(r.Context())
		key, ok := apiBatchIdempotencyKey(w, r)
		if !ok {
			return
		}
		var payload apiTaskRequest
		raw, err := apiBatchBody(r)
		if err == nil {
			decoder := json.NewDecoder(strings.NewReader(string(raw)))
			decoder.DisallowUnknownFields()
			err = decoder.Decode(&payload)
			if err == nil && decoder.Decode(new(any)) != io.EOF {
				err = errors.New("trailing JSON value")
			}
		}
		if err != nil || strings.TrimSpace(payload.Prompt) == "" || len(payload.Prompt) > apiRunMaxFieldBytes || payload.TimeoutSeconds < 0 || (payload.MaxAgentDepth != nil && (*payload.MaxAgentDepth < 0 || *payload.MaxAgentDepth > apiBatchTrustedAgentDepth)) {
			WriteAPIProblem(w, r, http.StatusBadRequest, "Bad Request", "invalid request body", "", err)
			return
		}
		input := map[string]string{"prompt": payload.Prompt}
		if payload.Role != "" {
			input["role"] = string(payload.Role)
		}
		if payload.ResumeSessionID != "" {
			input["resume_session_id"] = payload.ResumeSessionID
		}
		inputJSON, err := json.Marshal(input)
		if err != nil {
			apiReadFailure(w, r, err)
			return
		}
		depth := apiBatchTrustedAgentDepth
		if payload.MaxAgentDepth != nil {
			depth = *payload.MaxAgentDepth
		}
		leafTask := agent.BatchCLITask{Tool: agentToolName, Input: inputJSON, AgentDepth: &depth}
		leaf, err := json.Marshal(leafTask)
		if err != nil {
			apiReadFailure(w, r, err)
			return
		}
		task := &jobbatch.TaskSpec{Payload: leaf, Timeout: time.Duration(payload.TimeoutSeconds) * time.Second}
		spec := jobbatch.Spec{Batch: &jobbatch.BatchSpec{Mode: jobbatch.ModeSequential, OnFail: jobbatch.OnFailStop, Notify: jobbatch.NotifyAll, Items: []jobbatch.Spec{{Task: task}}}}
		ctx, depthErr := agent.WithAgentDepth(r.Context(), depth)
		if depthErr != nil {
			apiReadFailure(w, r, depthErr)
			return
		}
		result, err := s.submit(ctx, principal, spec, key, string(raw))
		if err != nil {
			apiBatchFailure(w, r, err)
			return
		}
		apiBatchSubmitResponse(w, r, result)
	}
}

func (s *APIBatchService) getBatchHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		principal, _ := PrincipalFrom(r.Context())
		view, err := s.read(r.Context(), principal.TokenID, r.PathValue("root"))
		if err != nil {
			apiBatchFailure(w, r, err)
			return
		}
		WriteAPIResponse(w, r, http.StatusOK, apiBatchDTO(view))
	}
}

func (s *APIBatchService) getNodeHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		principal, _ := PrincipalFrom(r.Context())
		view, err := s.read(r.Context(), principal.TokenID, r.PathValue("root"))
		if err != nil {
			apiBatchFailure(w, r, err)
			return
		}
		for _, node := range view.Nodes {
			if node.NodeID == r.PathValue("node") {
				WriteAPIResponse(w, r, http.StatusOK, apiBatchNodeDTO(node, view))
				return
			}
		}
		apiNotFound(w, r, "node")
	}
}

func (s *APIBatchService) stopHandler(node bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		principal, _ := PrincipalFrom(r.Context())
		target := ""
		if node {
			target = r.PathValue("node")
		}
		request, err := s.stopRequest(r.Context(), principal.TokenID, r.PathValue("root"), target)
		if err != nil {
			switch {
			case errors.Is(err, session.ErrBatchControlStale), errors.Is(err, session.ErrBatchControlUnknownHost):
				WriteAPIProblem(w, r, http.StatusConflict, "Conflict", "the batch is no longer running in a live process", "", err)
			default:
				apiBatchFailure(w, r, err)
			}
			return
		}
		WriteAPIResponse(w, r, http.StatusAccepted, struct {
			RequestID string `json:"request_id"`
			State     string `json:"state"`
		}{request.RequestID, "queued"})
	}
}

type apiBatchAnswerRequest struct {
	Text string `json:"text"`
}

func (s *APIBatchService) answerHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		principal, _ := PrincipalFrom(r.Context())
		root, node := r.PathValue("root"), r.PathValue("node")
		if s.app != nil && s.app.BatchExactQuestions() {
			deprecateTextAnswer(w, root, node)
		}
		var payload apiBatchAnswerRequest
		if err := apiDecodeStrictBody(r, &payload); err != nil || strings.TrimSpace(payload.Text) == "" || len(payload.Text) > apiRunMaxFieldBytes {
			WriteAPIProblem(w, r, http.StatusBadRequest, "Bad Request", "invalid request body", "", err)
			return
		}
		if err := s.textAnswerRefusal(r.Context(), principal.TokenID, root, node); err != nil {
			answerExactFailure(w, r, err)
			return
		}
		if err := s.answerHeld(r.Context(), principal.TokenID, root, node, payload.Text); err != nil {
			apiBatchFailure(w, r, err)
			return
		}
		WriteAPIResponse(w, r, http.StatusAccepted, struct {
			NodeID    string `json:"node_id"`
			Delivered bool   `json:"delivered"`
		}{node, true})
	}
}

// apiBatchRoutes wires the declarations to the service handlers.
func (s *APIBatchService) apiBatchRoutes() []APIRoute {
	routes := api.BatchRouteDeclarations()
	handlers := []http.HandlerFunc{s.createBatchHandler(), s.createTaskHandler(), s.getBatchHandler(), s.getNodeHandler(), s.addItemsHandler(), s.stopHandler(false), s.stopHandler(true), s.answerHandler()}
	for i := range routes {
		routes[i].Handler = handlers[i]
	}
	return routes
}

func (s *APIBatchService) addItemsHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		principal, _ := PrincipalFrom(r.Context())
		raw, err := apiBatchBody(r)
		if err != nil {
			WriteAPIProblem(w, r, http.StatusBadRequest, "Bad Request", "invalid request body", "", err)
			return
		}
		var fragment []json.RawMessage
		decoder := json.NewDecoder(strings.NewReader(string(raw)))
		decoder.DisallowUnknownFields()
		if err = decoder.Decode(&fragment); err != nil || len(fragment) == 0 {
			WriteAPIProblem(w, r, http.StatusBadRequest, "Bad Request", "request body must be a nonempty array of external batch items", "", err)
			return
		}
		if decoder.Decode(new(any)) != io.EOF {
			WriteAPIProblem(w, r, http.StatusBadRequest, "Bad Request", "invalid request body", "", errors.New("trailing JSON value"))
			return
		}
		wrapped, err := json.Marshal(struct {
			Mode  string            `json:"mode"`
			Items []json.RawMessage `json:"items"`
		}{"parallel", fragment})
		if err != nil {
			apiReadFailure(w, r, err)
			return
		}
		spec, err := agent.ParseBatchExternalSpecJSONWithAgentDepthAndLogic(wrapped, apiBatchTrustedAgentDepth)
		if err != nil || spec.Batch == nil {
			// The typed walker diagnostic (code and field path) is the problem
			// detail; the generic wording covers only a fragment that carries no
			// batch at all (err == nil).
			detail := "invalid Add fragment"
			if err != nil {
				detail = err.Error()
			}
			WriteAPIProblem(w, r, http.StatusBadRequest, "Bad Request", detail, "", err)
			return
		}
		policy := batchIntakePolicyFor(principal)
		policy.MaxItemTimeout = s.ItemTimeout
		normalized, fragmentNodes, fragmentDepth, err := policy.NormalizeWithCounts(spec)
		if err != nil {
			apiBatchFailure(w, r, &batchInvalidError{err})
			return
		}
		normalized, err = agent.AdmitBatchRoleContracts(r.Context(), s.app.AgentCoordinator, normalized)
		if err != nil {
			apiBatchFailure(w, r, &batchInvalidError{err})
			return
		}
		// Mark the request context after trusted admission so the Add route's
		// TranslateItems keeps the pinned snapshots, mirroring submit.
		ctx := agent.WithAdmittedBatchRoleContracts(r.Context())
		items := normalized.Batch.Items
		if err := s.add(ctx, principal.TokenID, r.PathValue("root"), r.PathValue("node"), items, policy, fragmentNodes, fragmentDepth); err != nil {
			apiBatchFailure(w, r, err)
			return
		}
		WriteAPIResponse(w, r, http.StatusAccepted, struct {
			RootID string `json:"root_id"`
			NodeID string `json:"node_id"`
			Added  bool   `json:"added"`
		}{r.PathValue("root"), r.PathValue("node"), true})
	}
}
