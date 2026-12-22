package modelcontrol

import (
	"context"
	"encoding/json"
	"errors"

	"charm.land/fantasy"
	toolwrap "github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
)

const OutputLimit = 16 << 10

type (
	Spec struct {
		Mode          string `json:"mode"`
		MaxAgentDepth *int   `json:"max_agent_depth,omitempty"`
		OnFail        string `json:"on_fail,omitempty"`
		Notify        string `json:"notify,omitempty"`
		MaxParallel   int    `json:"max_parallel,omitempty"`
		// Resumable is a dormant root-only mode declaration; the raw walker
		// rejects it anywhere but the batch_run spec root.
		Resumable bool `json:"resumable,omitempty"`
		// Inputs is the root-only object of immutable typed literals.
		Inputs json.RawMessage `json:"inputs,omitempty"`
		// Env is the default predicate-only environment of the batch_run root.
		Env   json.RawMessage `json:"env,omitempty"`
		Items []Item          `json:"items"`
	}
	Item struct {
		Tool    string          `json:"tool,omitempty"`
		Input   json.RawMessage `json:"input,omitempty"`
		Timeout string          `json:"timeout,omitempty"`
		Batch   *Spec           `json:"batch,omitempty"`
		// P1 logic members (MODEL-LOGIC lane), same names and semantics as
		// the external CLI leaves: an optional author `id`, an optional
		// nonempty `needs` array of sibling ids and an optional `if`
		// predicate string. Pointers preserve raw-field presence: a present
		// but empty member is rejected instead of normalizing to absence.
		ID    *string  `json:"id,omitempty"`
		Needs []string `json:"needs,omitempty"`
		If    *string  `json:"if,omitempty"`
		// ContinueOnError is the leaf-only tolerance declaration.
		ContinueOnError bool `json:"continue_on_error,omitempty"`
		// Outputs declares what a successful `view` item publishes.
		Outputs json.RawMessage `json:"outputs,omitempty"`
		// Env shadows the root's env by key for this item's own `if`.
		Env json.RawMessage `json:"env,omitempty"`
		// Matrix and MatrixBind expand a leaf under a parallel batch into rows.
		Matrix     json.RawMessage `json:"matrix,omitempty"`
		MatrixBind json.RawMessage `json:"matrix_bind,omitempty"`
		// family is the encoded family of an expanded row.
		family string
	}
	Control[I any] interface {
		Run(context.Context, I, *toolwrap.PolicyLeafRegistry, Spec) (jobbatch.ID, error)
		Add(context.Context, string, string, string, I, *toolwrap.PolicyLeafRegistry, []Item) ([]jobbatch.ID, error)
		StatusNode(context.Context, string, string, string) (any, error)
		Output(context.Context, string, string, string, uint64) (any, error)
		Stop(context.Context, string, string, string) (any, error)
	}
)

type Params struct {
	Spec   Spec   `json:"spec,omitempty"`
	Root   string `json:"root_id,omitempty"`
	Parent string `json:"parent_id,omitempty"`
	Items  []Item `json:"items,omitempty"`
	Node   string `json:"node_id,omitempty"`
	Cursor uint64 `json:"cursor,omitempty"`
}

func WithoutPlaceholders(list []fantasy.AgentTool) []fantasy.AgentTool {
	out := list[:0]
	for _, tool := range list {
		switch tool.Info().Name {
		case "batch_run", "batch_add", "batch_status", "batch_output", "batch_stop":
			continue
		default:
			out = append(out, tool)
		}
	}
	return out
}

func NewPlaceholder(name string) fantasy.AgentTool {
	return fantasy.NewAgentTool(name, "Reserved batch control; requires an enabled batch runtime.", func(context.Context, Params, fantasy.ToolCall) (fantasy.ToolResponse, error) {
		return fantasy.NewTextErrorResponse("batch runtime control is not installed"), nil
	})
}

func NewTools[I any](c Control[I], reg *toolwrap.PolicyLeafRegistry, atCall func(context.Context, fantasy.ToolCall) (I, string, error), workerStopScope bool) []fantasy.AgentTool {
	mk := func(n, d string, run func(context.Context, Params, fantasy.ToolCall) (any, error)) fantasy.AgentTool {
		return fantasy.NewAgentTool(n, d, func(ctx context.Context, p Params, call fantasy.ToolCall) (fantasy.ToolResponse, error) {
			// MODEL-LOGIC raw gate: duplicate logic keys, wrong-case aliases,
			// duplicated items arrays and later-lane spellings are invisible to
			// the lenient Params decode, so they are rejected from the raw
			// tool-call bytes before the spec is built (logic.go).
			if n == "batch_run" || n == "batch_add" {
				if err := CheckModelCallLogic(n, call.Input); err != nil {
					return fantasy.NewTextErrorResponse(err.Error()), nil
				}
			}
			v, e := run(ctx, p, call)
			if e != nil {
				return fantasy.NewTextErrorResponse(e.Error()), nil
			}
			raw, e := json.Marshal(v)
			if e != nil {
				return fantasy.NewTextErrorResponse(e.Error()), nil
			}
			return fantasy.NewTextResponse(string(raw)), nil
		})
	}
	return []fantasy.AgentTool{
		mk("batch_run", "Run explicit recursive batch spec: {mode,on_fail,notify,max_parallel,items}; item is {tool,input,timeout} or {batch:{...}}. A task item may carry sibling-logic members: an optional author id (unique among siblings of the same batch), an optional nonempty needs array of sibling ids, and an optional if predicate string, e.g. {\"id\":\"guide\",\"tool\":\"view\",\"input\":{...}},{\"needs\":[\"guide\"],\"if\":\"failure()\",\"tool\":\"view\",\"input\":{...}} — the second item waits for guide and runs only if it fails; with needs and no if the predicate is success(), and the named siblings must exist and be admitted even when the predicate is statically false. A task item with continue_on_error: true counts its own ordinary failure as success for needs, sequential order and the root; its outcome stays failed (stop, timeout and start faults are never covered). A task item with an id under a parallel batch may declare matrix, an object of up to 4 axes with up to 16 distinct strings, booleans or integers each (at most 64 combinations): it becomes one task per combination. matrix_bind {\"limit\":\"matrix.<axis>\"} sets view's limit per combination; if may read matrix.<axis>; needs on the id waits for every combination and reads failed, else cancelled, else skipped, else completed. The spec root may declare inputs, an object of immutable strings, booleans and integers that if reads as inputs.<key>. A view item with an id may declare outputs {\"kind\":{\"source\":\"resource_type\",\"type\":\"string\"}}; a sibling that needs it reads needs.<id>.outputs.kind (\"skill\" or \"\", null when the item did not succeed). if also has contains(a,b), startsWith(a,b) and fromJSON(text). The spec root and an item with its own if may declare env, an object of literal strings that only if reads, as env.<key>; an item's keys shadow the root's, and env never reaches a tool or the process environment. Omitted notify defaults all; each is explicit. Tool names resolve only in this calling toolset.", func(ctx context.Context, p Params, call fantasy.ToolCall) (any, error) {
			callInv, _, err := atCall(ctx, call)
			if err != nil {
				return nil, err
			}
			return c.Run(ctx, callInv, reg, p.Spec)
		}),
		mk("batch_add", "Add items (batch_run item schema, including the paired needs/if sibling logic, e.g. {\"id\":\"guide\",\"tool\":\"view\",\"input\":{...}} then {\"needs\":[\"guide\"],\"if\":\"failure()\",\"tool\":\"view\",\"input\":{...}}) to an owned live batch root. An appended item may need existing sibling ids and later members of its own append; names are never reused. Added children inherit the target parent's notification mode. Optional parent_id selects a nested batch.", func(ctx context.Context, p Params, call fantasy.ToolCall) (any, error) {
			callInv, caller, err := atCall(ctx, call)
			if err != nil {
				return nil, err
			}
			return c.Add(ctx, caller, p.Root, p.Parent, callInv, reg, p.Items)
		}),
		mk("batch_status", "Read structured status for an owned root; incomplete reads remain nonterminal.", func(ctx context.Context, p Params, call fantasy.ToolCall) (any, error) {
			return c.StatusNode(ctx, tools.GetSessionFromContext(ctx), p.Root, p.Node)
		}),
		mk("batch_output", "Best-effort detached output cache (10-minute TTL; pressure eviction or process exit may end it sooner). Newest 1 MiB/task, 32 MiB/App. Read output_expired/output_truncated statuses; provide root_id,node_id,cursor and continue at next_cursor.", func(ctx context.Context, p Params, _ fantasy.ToolCall) (any, error) {
			v, err := c.Output(ctx, tools.GetSessionFromContext(ctx), p.Root, p.Node, p.Cursor)
			if err != nil {
				return nil, err
			}
			switch chunk := v.(type) {
			case jobbatch.OutputChunk:
				return OutputResponse(chunk, chunk.Next, int(chunk.Next), chunk.Truncated), nil
			case map[string]any:
				return chunk, nil
			default:
				return nil, errors.New("batch output returned invalid chunk")
			}
		}),
		mk("batch_stop", "Request durable stop of an owned root or descendant. Workers are restricted to their own batch trees; accepted is cancellation intent, not termination.", func(ctx context.Context, p Params, _ fantasy.ToolCall) (any, error) {
			if workerStopScope {
				ctx = WithWorkerStopScope(ctx)
			}
			return c.Stop(ctx, tools.GetSessionFromContext(ctx), p.Root, p.Node)
		}),
	}
}
