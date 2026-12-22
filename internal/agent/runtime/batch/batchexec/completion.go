// Package batchexec owns accepted batch-leaf execution lifetimes and binding leases.
package batchexec

import (
	"context"
	"encoding/json"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch/logic"
)

// Runner is the run-only view of an already resolved policy leaf.
type Runner interface {
	Run(context.Context, fantasy.ToolCall) (fantasy.ToolResponse, error)
}

// Output supplies the host's result envelope mapping and optional cache handoff.
// Store runs synchronously before report; the host chooses the cursor contract.
type Output struct {
	Result func(fantasy.ToolResponse, error, bool) jobbatch.Result
	Store  func(jobbatch.OutputChunk)
}

// ViewFacts gives the result of a `view` leaf that declared outputs its typed,
// non-secret classification; no other part of the response is read. A response
// whose classification cannot be read yields no facts, so the contract fails.
func ViewFacts(out Output, tool, declared string) Output {
	if declared == "" || tool != tools.ViewToolName {
		return out
	}
	result := out.Result
	out.Result = func(resp fantasy.ToolResponse, err error, cancelled bool) jobbatch.Result {
		r := result(resp, err, cancelled)
		if r.State == jobbatch.StateCompleted {
			r.Facts = viewClassification(resp.Metadata)
		}
		return r
	}
	return out
}

// viewClassification is {"resource_type": ...}: "" is an ordinary resource,
// which includes a response that carries no metadata, such as an image.
func viewClassification(metadata string) string {
	var meta struct {
		ResourceType string `json:"resource_type"`
	}
	if metadata != "" && json.Unmarshal([]byte(metadata), &meta) != nil {
		return ""
	}
	facts, err := json.Marshal(map[string]string{logic.SourceResourceType: meta.ResourceType})
	if err != nil {
		return ""
	}
	return string(facts)
}
