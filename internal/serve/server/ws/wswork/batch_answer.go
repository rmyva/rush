package wswork

import (
	"context"
	"encoding/json"
	"errors"

	appPkg "github.com/PHPCraftdream/rush/internal/app"
	appbatch "github.com/PHPCraftdream/rush/internal/app/appbatch"
	"github.com/PHPCraftdream/rush/internal/serve/server/hub"
	wire "github.com/PHPCraftdream/rush/internal/serve/server/wire"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	sessionbatch "github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
)

// ── Wire (v: 1) ──────────────────────────────────────────────────────────────

// batchCountsWire counts task-kind nodes of one root by state; Active sums
// the nonterminal states. Structural batches never double count (mirrors
// session.BatchLiveCounts).
type batchCountsWire struct {
	Pending     int `json:"pending"`
	Starting    int `json:"starting"`
	Running     int `json:"running"`
	Cancelling  int `json:"cancelling"`
	Completed   int `json:"completed"`
	Failed      int `json:"failed"`
	Cancelled   int `json:"cancelled"`
	TimedOut    int `json:"timed_out"`
	Interrupted int `json:"interrupted"`
	Skipped     int `json:"skipped"`
	Active      int `json:"active"`
}

// batchDeliveryWire summarizes the R8 notice-delivery state of one root's
// Counts notice state on every node, including suppressed and delayed selection.
type batchDeliveryWire struct {
	Selected   int `json:"selected"`
	Pending    int `json:"pending"`
	Delivered  int `json:"delivered"`
	Suppressed int `json:"suppressed"`
}

// batchNodeWire is one batch_nodes row of a live root. Host is the
// conservative probe verdict ("alive"|"dead"|"unknown"), never a guess:
// "unknown" keeps the whole snapshot incomplete.
type batchNodeWire struct {
	NodeID         string             `json:"nodeID"`
	ParentID       string             `json:"parentID"`
	Kind           string             `json:"kind"`
	TaskKind       string             `json:"taskKind"`
	ToolCallID     string             `json:"toolCallID"`
	State          string             `json:"state"`
	Cause          string             `json:"cause"`
	Ordinal        int64              `json:"ordinal"`
	Depth          int                `json:"depth"`
	ChildSessionID string             `json:"childSessionID"`
	Host           string             `json:"host"`
	OutcomeCode    string             `json:"outcomeCode"`
	OutcomeSummary string             `json:"outcomeSummary"`
	OutcomeRef     string             `json:"outcomeRef"`
	ItemID         string             `json:"itemID,omitempty"`
	Needs          []string           `json:"needs,omitempty"`
	If             *string            `json:"if,omitempty"`
	DecisionReason string             `json:"decisionReason,omitempty"`
	HeldQuestion   string             `json:"heldQuestion,omitempty"`
	NoticeSelected bool               `json:"noticeSelected"`
	NoticeState    string             `json:"noticeState,omitempty"`
	Question       *BatchQuestionWire `json:"question,omitempty"`
	// Tolerated marks a completed leaf whose raw outcome is failed.
	Tolerated bool `json:"tolerated,omitempty"`
}

// batchRootWire is one live (nonterminal) root of the requested session's
// tree with its full node subtree. Complete is conservative: false whenever
// any node's host could not be proven alive or dead.
type batchRootWire struct {
	RootID         string            `json:"rootID"`
	OwnerSessionID string            `json:"ownerSessionID"`
	ToolCallID     string            `json:"toolCallID"`
	Kind           string            `json:"kind"`
	TaskKind       string            `json:"taskKind"`
	State          string            `json:"state"`
	Cause          string            `json:"cause"`
	StartedAt      int64             `json:"startedAt"`
	Host           string            `json:"host"`
	Complete       bool              `json:"complete"`
	Counts         batchCountsWire   `json:"counts"`
	Delivery       batchDeliveryWire `json:"delivery"`
	Nodes          []batchNodeWire   `json:"nodes"`
}

// batchCompletionWire is one structured completion: a TERMINAL node inside
// a returned live root, or a TERMINAL ROOT (R12-C: NodeID == RootID; the
// live-node read excludes terminal roots, so each finished root's outcome —
// its state and result-summary columns — is delivered here, read from the
// batch_nodes history projection). No prose is parsed anywhere on this path.
type batchCompletionWire struct {
	RootID      string `json:"rootID"`
	NodeID      string `json:"nodeID"`
	OutcomeCode string `json:"outcomeCode"`
	OutcomeRef  string `json:"outcomeRef"`
	// Root completions only; node completions leave all three zero (shape
	// pinned by TestBatchWorkSnapshot_StructuredCompletions).
	State          string `json:"state,omitempty"`
	OutcomeSummary string `json:"outcomeSummary,omitempty"`
	// The terminal root's own tool call identity — the join key the web
	// uses when no legacy prose metadata exists for the root.
	ToolCallID string `json:"toolCallID,omitempty"`
}

// batchWorkSnapshotWire is both the session_batch_work push and the
// get_session_batch_work reply (V: 1). Complete=false means the read was
// partial: clients must MERGE it into the previous snapshot, never replace.
// Completions are keyed by root_id (roots) or (root_id, node_id) (nodes in
// live roots); a terminal root is carried once per snapshot and a reload
// re-reads it from the structured store. Root completions carry toolCallID.
type batchWorkSnapshotWire struct {
	V           int                   `json:"v"`
	SessionID   string                `json:"sessionID"`
	Complete    bool                  `json:"complete"`
	Roots       []batchRootWire       `json:"roots"`
	Completions []batchCompletionWire `json:"completions"`
}

// BatchQuestionWire is the whitelisted projection of one held exact question
// attached to a snapshot node (WEB-Q-1). Token, sequence and routeRevision
// are strings mirroring the REST wire; the client echoes them back verbatim
// on batch_answer.
type BatchQuestionWire struct {
	RootID        string   `json:"rootID"`
	NodeID        string   `json:"nodeID"`
	Token         string   `json:"token"`
	Sequence      string   `json:"sequence"`
	RouteRevision string   `json:"routeRevision"`
	Phase         string   `json:"phase"`
	Question      string   `json:"question"`
	Options       []string `json:"options"`
	Deadline      int64    `json:"deadline"`
	Actionable    bool     `json:"actionable"`
}

// attachBatchQuestions fills each carried node's Question from the App's
// exact-questions read (dormant off by default: no App, no DB, or the option
// off leaves every node without the field). A per-root read fault or refusal
// only leaves that root's nodes unannotated — the snapshot stays complete.
func attachBatchQuestions(ctx context.Context, a *appPkg.App, snap *batchWorkSnapshotWire) {
	if a == nil || a.DB == nil || !a.BatchExactQuestions() {
		return
	}
	for i := range snap.Roots {
		root := &snap.Roots[i]
		// The second return is the list-cap truncation flag, not a
		// visibility verdict: only an error leaves the root unannotated.
		questions, _, err := a.BatchOwnerQuestions(ctx, root.OwnerSessionID, root.RootID)
		if err != nil {
			continue
		}
		byNode := make(map[string]appbatch.LocalQuestion, len(questions))
		for _, q := range questions {
			byNode[q.NodeID] = q
		}
		for j := range root.Nodes {
			q, ok := byNode[root.Nodes[j].NodeID]
			if !ok {
				continue
			}
			root.Nodes[j].Question = &BatchQuestionWire{
				RootID:        root.RootID,
				NodeID:        q.NodeID,
				Token:         q.Token,
				Sequence:      q.Sequence,
				RouteRevision: q.RouteRevision,
				Phase:         q.Phase,
				Question:      q.QuestionText,
				Options:       q.Options,
				Deadline:      q.Deadline,
				Actionable:    q.Actionable,
			}
		}
	}
}

// batchAnswerPayload is the inbound batch_answer envelope; token, sequence
// and routeRevision echo the strings the snapshot question carried.
type batchAnswerPayload struct {
	SessionID     string `json:"sessionID"`
	RootID        string `json:"rootID"`
	NodeID        string `json:"nodeID"`
	Token         int64  `json:"token"`
	Sequence      int64  `json:"sequence"`
	RouteRevision int64  `json:"routeRevision"`
	Text          string `json:"text"`
}

// handleBatchAnswer accepts one exact served answer for a held batch node
// question through the App's owner-session boundary (dormant off by default).
// The answer is never claimed delivered: the result enumerates saved,
// replayed, stale, denied, unknown, conflict, expired, stopped and
// not_enabled only.
func handleBatchAnswer(ctx context.Context, a *appPkg.App, c *hub.Client, msg wire.WSMessage, seams Seams) {
	_ = seams
	var p batchAnswerPayload
	if err := json.Unmarshal(msg.Payload, &p); err != nil || p.SessionID == "" {
		c.Reply(msg.ID, wire.EventError, nil, "invalid payload: sessionID required")
		return
	}
	if _, err := a.Sessions.Get(ctx, p.SessionID); err != nil {
		c.Reply(msg.ID, wire.EventError, nil, "session not found")
		return
	}
	if !a.BatchExactQuestions() {
		batchAnswerReply(c, msg, p, "not_enabled", false, "")
		return
	}
	if p.NodeID == "" {
		batchAnswerReply(c, msg, p, "unknown", false, "nodeID required")
		return
	}
	fac, err := a.BatchCLIStore()
	if err != nil {
		batchAnswerReply(c, msg, p, "unknown", false, err.Error())
		return
	}
	identity, nodeID, err := fac.Store.BatchCLIFind(ctx, p.NodeID)
	if err != nil || identity.Owner != p.SessionID || (p.RootID != "" && identity.Root != p.RootID) {
		batchAnswerReply(c, msg, p, "denied", false, "")
		return
	}
	receipt, err := a.BatchOwnerAnswerExact(ctx, p.SessionID, identity.Root, nodeID, p.Token, p.Sequence, p.RouteRevision, p.Text)
	switch {
	case err == nil:
		if receipt.Replayed {
			batchAnswerReply(c, msg, p, "replayed", true, "")
			return
		}
		batchAnswerReply(c, msg, p, "saved", true, "")
	case errors.Is(err, resume.ErrUnknownQuestion):
		batchAnswerReply(c, msg, p, "unknown", false, "")
	case errors.Is(err, resume.ErrNotOriginalActor),
		errors.Is(err, resume.ErrRouteUnauthorized),
		errors.Is(err, resume.ErrRouteNotReached):
		batchAnswerReply(c, msg, p, "denied", false, "")
	case errors.Is(err, resume.ErrExpired),
		errors.Is(err, resume.ErrRouteExpired):
		batchAnswerReply(c, msg, p, "expired", false, "")
	case errors.Is(err, resume.ErrStopRequested):
		batchAnswerReply(c, msg, p, "stopped", false, "")
	case errors.Is(err, resume.ErrConflict),
		errors.Is(err, resume.ErrNotWaiting):
		batchAnswerReply(c, msg, p, "conflict", false, "")
	case errors.Is(err, resume.ErrValidation),
		errors.Is(err, sessionbatch.ErrBatchChildAnswerStaleQuestion),
		errors.Is(err, resume.ErrRouteStale):
		batchAnswerReply(c, msg, p, "stale", false, "")
	default:
		batchAnswerReply(c, msg, p, "unknown", false, err.Error())
	}
}

// batchAnswerReply is the batch_control_result envelope shape with an
// optional error text for store faults.
func batchAnswerReply(c *hub.Client, msg wire.WSMessage, p batchAnswerPayload, result string, ok bool, errText string) {
	c.Reply(msg.ID, wire.EventBatchControlResult, map[string]any{
		"sessionID": p.SessionID, "rootID": p.RootID, "nodeID": p.NodeID,
		"action": msg.Type, "result": result, "ok": ok,
	}, errText)
}
