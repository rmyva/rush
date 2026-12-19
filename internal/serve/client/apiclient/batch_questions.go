package apiclient

import (
	"context"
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
