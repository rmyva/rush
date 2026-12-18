package portable

import (
	"fmt"
	"strings"

	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
)

// Start is one resumable parked node in saved parent/ordinal order.
type Start struct {
	NodeID string `json:"node_id"`
	Token  int64  `json:"token"`
}

// Delivery is one outstanding parent result to hand back, keyed by the FULL
// parent join identity (parent call, assistant generation, call position):
// two assistant generations may reuse one provider call id, so the call id
// alone never selects a join. The receipt CAS that records the delivery
// stays in resume.EffectRecorder.DeliverJoin.
type Delivery struct {
	Key            resume.JoinKey `json:"key"`
	NodeID         string         `json:"node_id"`
	ChildSessionID string         `json:"child_session_id"`
	ChildRootID    string         `json:"child_root_id"`
	Position       int64          `json:"position"`
	HistoryCursor  int64          `json:"history_cursor"`
}

// Decision is exactly ONE scoped effect_unknown decision for an operation
// that was dispatched without a recorded result. The operator routes it
// through the existing effect decision path; no command is repeated and no
// prepared state is fabricated.
type Decision struct {
	DecisionID string `json:"decision_id"`
	NodeID     string `json:"node_id"`
	Reason     string `json:"reason"`
}

// Plan is what a resuming process would do, in saved order.
type Plan struct {
	Starts     []Start    `json:"starts"`
	Deliveries []Delivery `json:"deliveries"`
	Decisions  []Decision `json:"decisions"`
	Reused     []string   `json:"reused"`
}

// PlanRestore validates the image and produces the restore plan. A corrupt
// image yields a typed CorruptError and a ZERO-start plan.
func PlanRestore(img Image) (Plan, error) {
	if err := validateImage(img); err != nil {
		return Plan{}, err
	}
	plan := Plan{
		Starts:     []Start{},
		Deliveries: []Delivery{},
		Decisions:  []Decision{},
		Reused:     []string{},
	}
	seenDecisions := make(map[string]bool)
	for i := range img.Nodes {
		n := &img.Nodes[i]
		if liveState(n.State) {
			plan.Starts = append(plan.Starts, Start{NodeID: n.NodeID, Token: n.Token})
		}
		for _, op := range n.Operations {
			switch op.State {
			case "recorded":
				plan.Reused = append(plan.Reused, reuseKey(n.NodeID, op))
			case "dispatched", "unknown":
				id := decisionID(img.Root, op)
				if seenDecisions[id] {
					continue
				}
				seenDecisions[id] = true
				plan.Decisions = append(plan.Decisions, Decision{
					DecisionID: id, NodeID: n.NodeID,
					Reason: "effect dispatched without a recorded result",
				})
			}
		}
	}
	// Saved parent order: the image carries joins in commit order with the
	// call position inside one generation; restore exactly that order, one
	// delivery per join, and never redeliver an already-receipted join. The
	// outstanding check matches on the FULL join key including call position,
	// never the tool call id alone.
	for _, j := range img.Joins {
		if j.ReceiptMessageID != "" {
			continue
		}
		plan.Deliveries = append(plan.Deliveries, Delivery{
			Key: resume.JoinKey{
				OwnerSessionID:     j.OwnerSessionID,
				AssistantMessageID: j.AssistantMessageID,
				ToolCallID:         j.ToolCallID,
				CallPosition:       j.CallPosition,
			},
			NodeID:         j.NodeID,
			ChildSessionID: j.ChildSessionID,
			ChildRootID:    j.ChildRootID,
			Position:       j.CallPosition,
			HistoryCursor:  j.HistoryCursor,
		})
	}
	return plan, nil
}

func liveState(state string) bool {
	switch state {
	case "pending", "starting", "running", "cancelling":
		return true
	}
	return false
}

func reuseKey(node string, op OperationImage) string {
	return fmt.Sprintf("%s:%d:%d:%d", node, op.Token, op.StepOrdinal, op.OperationOrdinal)
}

// decisionID mirrors the stored batch_effect_decisions decision_id identity
// so the routed decision lands on the exact durable row.
func decisionID(root string, op OperationImage) string {
	return strings.Join([]string{
		"effect_unknown", root, op.NodeID,
		fmt.Sprint(op.Token), fmt.Sprint(op.StepOrdinal), fmt.Sprint(op.OperationOrdinal),
	}, ":")
}
