package apiclient

import (
	"context"
	"net/http"
	"net/url"
)

// BatchQuestion is one exact question of a batch as the listBatchQuestions
// route reports it. Token, Sequence and RouteRevision are decimal strings.
type BatchQuestion struct {
	RootID        string   `json:"root_id"`
	NodeID        string   `json:"node_id"`
	Token         string   `json:"token"`
	Sequence      string   `json:"sequence"`
	RouteRevision string   `json:"route_revision"`
	Kind          string   `json:"kind"`
	QuestionText  string   `json:"question_text"`
	Options       []string `json:"options"`
	Deadline      int64    `json:"deadline"`
	Phase         string   `json:"phase"`
	Actionable    bool     `json:"actionable"`
	ReadOnly      bool     `json:"read_only"`
}

// BatchQuestions is the exact-questions document of one root.
type BatchQuestions struct {
	RootID    string          `json:"root_id"`
	Questions []BatchQuestion `json:"questions"`
	Truncated bool            `json:"truncated"`
}

// ListBatchQuestions lists the exact questions of one root for the token's
// own hidden service session. A root of another token (or a missing one) is
// an ordinary APIError (404; IsNotFound / exit code 4).
func (c *Client) ListBatchQuestions(ctx context.Context, root string) (*BatchQuestions, error) {
	var out BatchQuestions
	if err := c.getJSON(ctx, "/batches/"+url.PathEscape(root)+"/questions", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// BatchAnswerExactRef is the exact question identity an answer names. All
// three members are canonical decimal strings as the questions list reports
// them.
type BatchAnswerExactRef struct {
	Token         string
	Sequence      string
	RouteRevision string
}

// BatchAnswerReceipt is the exact answer receipt. The route never claims
// delivery: Delivered is always false, a first accept is served as a 202 and
// an identical authorized retry as a 200 with Replayed true.
type BatchAnswerReceipt struct {
	Accepted         bool  `json:"accepted"`
	Delivered        bool  `json:"delivered"`
	Replayed         bool  `json:"replayed"`
	AcceptedAt       int64 `json:"accepted_at"`
	AcceptedRevision int64 `json:"accepted_revision"`
}

// AnswerBatchQuestionExact answers one exact question of a node of the
// token's own root. The legacy held-answer client keeps its own name in
// api.go. A foreign or unknown root (404) and a conflicting answer (409) are
// ordinary APIErrors: IsNotFound / IsConflict work and no table changes.
func (c *Client) AnswerBatchQuestionExact(ctx context.Context, root, node string, ref BatchAnswerExactRef, text string) (*BatchAnswerReceipt, error) {
	var receipt BatchAnswerReceipt
	body := struct {
		Token         string `json:"token"`
		Sequence      string `json:"sequence"`
		RouteRevision string `json:"route_revision"`
		Text          string `json:"text"`
	}{ref.Token, ref.Sequence, ref.RouteRevision, text}
	if err := c.mutateJSON(ctx, http.MethodPost, "/batches/"+url.PathEscape(root)+"/nodes/"+url.PathEscape(node)+"/answer-exact", body, "", &receipt); err != nil {
		return nil, err
	}
	return &receipt, nil
}
