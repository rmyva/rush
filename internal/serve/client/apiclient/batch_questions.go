package apiclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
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

// BatchAnswerReceipt is the exact answer receipt. Delivered is true only when
// the server observed the store's consumption receipt; a replay of a consumed
// answer reports Delivered true with Replayed true.
type BatchAnswerReceipt struct {
	Accepted         bool   `json:"accepted"`
	Delivered        bool   `json:"delivered"`
	Replayed         bool   `json:"replayed"`
	AcceptedAt       int64  `json:"accepted_at"`
	AcceptedRevision int64  `json:"accepted_revision"`
	ConsumedRevision int64  `json:"consumed_revision,omitempty"`
	Ref              string `json:"ref,omitempty"`
	// Detail says why an accepted answer will never be delivered.
	Detail string `json:"detail,omitempty"`
}

// BatchAnswerStatus is the delivery status of one accepted exact answer.
type BatchAnswerStatus struct {
	State            string `json:"state"`
	Delivered        bool   `json:"delivered"`
	ConsumedRevision int64  `json:"consumed_revision,omitempty"`
	Detail           string `json:"detail,omitempty"`
}

// BatchAnswerExactOption adjusts one exact-answer request.
type BatchAnswerExactOption func(*batchAnswerExactOptions)

type batchAnswerExactOptions struct {
	wait int
}

// WithBatchAnswerWait asks the server to wait up to seconds (the server caps
// it at 30) for the consumption receipt. Zero omits the query parameter and
// returns immediately.
func WithBatchAnswerWait(seconds int) BatchAnswerExactOption {
	return func(o *batchAnswerExactOptions) { o.wait = seconds }
}

// AnswerBatchQuestionExact answers one exact question of a node of the
// token's own root. The legacy held-answer client keeps its own name in
// api.go. A foreign or unknown root (404) and a conflicting answer (409) are
// ordinary APIErrors: IsNotFound / IsConflict work and no table changes. A
// negative wait is a UsageError refused before any request.
func (c *Client) AnswerBatchQuestionExact(ctx context.Context, root, node string, ref BatchAnswerExactRef, text string, opts ...BatchAnswerExactOption) (*BatchAnswerReceipt, error) {
	var options batchAnswerExactOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&options)
		}
	}
	if options.wait < 0 {
		return nil, &UsageError{Err: errors.New("wait must be non-negative")}
	}
	var query url.Values
	if options.wait > 0 {
		query = url.Values{"wait": {strconv.Itoa(options.wait)}}
	}
	var receipt BatchAnswerReceipt
	body := struct {
		Token         string `json:"token"`
		Sequence      string `json:"sequence"`
		RouteRevision string `json:"route_revision"`
		Text          string `json:"text"`
	}{ref.Token, ref.Sequence, ref.RouteRevision, text}
	_, _, data, err := c.do(ctx, http.MethodPost, "/batches/"+url.PathEscape(root)+"/nodes/"+url.PathEscape(node)+"/answer-exact", query, body, reqOpts{})
	if err != nil {
		return nil, err
	}
	if len(data) > 0 {
		if err := json.Unmarshal(data, &receipt); err != nil {
			return nil, fmt.Errorf("decode API response: %w", err)
		}
	}
	return &receipt, nil
}

// GetBatchAnswerExact reads the status of an accepted answer by the ref its
// accept returned. A foreign or unknown ref (or root) is an ordinary APIError
// (404; IsNotFound / exit code 4).
func (c *Client) GetBatchAnswerExact(ctx context.Context, root, node, ref string) (*BatchAnswerStatus, error) {
	var status BatchAnswerStatus
	if err := c.getJSON(ctx, "/batches/"+url.PathEscape(root)+"/nodes/"+url.PathEscape(node)+"/answer-exact/"+url.PathEscape(ref), nil, &status); err != nil {
		return nil, err
	}
	return &status, nil
}
