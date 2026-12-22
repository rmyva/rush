package modelcontrol

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch/logic"
)

type SpecDeps struct {
	HasRegistry        bool
	MaxDepth, MaxNodes int
	Measure            func([]jobbatch.Spec) (depth, nodes int, err error)
	BuildLeaf          func(item Item, path string, agentDepth int) (*jobbatch.TaskSpec, error)
}

func BuildSpec(raw Spec, inherited int, deps SpecDeps) (jobbatch.Spec, error) {
	if inherited < 0 || inherited > 32 {
		return jobbatch.Spec{}, errors.New("agent depth must be between 0 and 32")
	}
	return buildSpecAt(raw, inherited, "", deps)
}

func buildSpecAt(raw Spec, inherited int, path string, deps SpecDeps) (jobbatch.Spec, error) {
	if raw.MaxAgentDepth != nil {
		if *raw.MaxAgentDepth < 0 || *raw.MaxAgentDepth > inherited {
			return jobbatch.Spec{}, errors.New("nested max_agent_depth may only narrow the inherited cap")
		}
		if path == "" {
			inherited = *raw.MaxAgentDepth
		}
	}
	if !deps.HasRegistry {
		return jobbatch.Spec{}, errors.New("calling pinned tool registry is unavailable")
	}
	mode := jobbatch.Mode(raw.Mode)
	if mode != "parallel" && mode != "sequential" {
		return jobbatch.Spec{}, errors.New("mode must be parallel or sequential")
	}
	onFail := jobbatch.OnFail(raw.OnFail)
	if mode == jobbatch.ModeSequential {
		if onFail == "" {
			onFail = jobbatch.OnFailStop
		}
		if onFail != jobbatch.OnFailStop && onFail != jobbatch.OnFailContinue {
			return jobbatch.Spec{}, errors.New("on_fail must be stop or continue")
		}
	} else if onFail != "" {
		return jobbatch.Spec{}, errors.New("on_fail is only valid for sequential batches")
	}
	notify := jobbatch.Notify(raw.Notify)
	if notify == "" {
		notify = jobbatch.NotifyAll
	}
	if notify != "all" && notify != "each" {
		return jobbatch.Spec{}, errors.New("notify must be all or each")
	}
	if raw.MaxParallel < 0 {
		return jobbatch.Spec{}, errors.New("max_parallel must not be negative")
	}
	if len(raw.Items) == 0 {
		return jobbatch.Spec{}, errors.New("items must not be empty")
	}
	items := make([]jobbatch.Spec, 0, len(raw.Items))
	for index, it := range raw.Items {
		if it.Tool == "" && it.Batch == nil {
			return jobbatch.Spec{}, errors.New("item must contain a task or nested batch")
		}
		if (it.Batch != nil) == (it.Tool != "") {
			return jobbatch.Spec{}, errors.New("each item must contain exactly one of tool or batch")
		}
		childPath := fmt.Sprintf("%s%d.", path, index)
		if it.Batch != nil {
			// Logic members are leaf controls: on a nested batch container
			// they are a typed placement error, mirroring the external
			// walker's invalid_placement diagnostic.
			if it.ID != nil || it.Needs != nil || it.If != nil || it.ContinueOnError {
				return jobbatch.Spec{}, &logic.Diagnostic{Code: "invalid_placement", Path: fmt.Sprintf("items[%s%d]", path, index), Feature: "logic"}
			}
			nestedCap := inherited
			if it.Batch.MaxAgentDepth != nil {
				if *it.Batch.MaxAgentDepth < 0 || *it.Batch.MaxAgentDepth > nestedCap {
					return jobbatch.Spec{}, errors.New("nested max_agent_depth may only narrow the inherited cap")
				}
				nestedCap = *it.Batch.MaxAgentDepth
			}
			nested, e := buildSpecAt(*it.Batch, nestedCap, childPath, deps)
			if e != nil {
				return jobbatch.Spec{}, e
			}
			items = append(items, nested)
			continue
		}
		cap := inherited
		if raw.MaxAgentDepth != nil {
			cap = *raw.MaxAgentDepth
		}
		task, err := deps.BuildLeaf(it, fmt.Sprintf("%s%d", path, index), cap)
		if err != nil {
			return jobbatch.Spec{}, err
		}
		task.ContinueOnError = it.ContinueOnError
		if it.ID != nil || it.Needs != nil || it.If != nil {
			// Logic-bearing model leaf: compile the predicate with the
			// declared needs through the same typed P1 ingress the CLI uses
			// (jobbatch.LogicLeaf). Graph resolution (unknown need, duplicate
			// name, cycles) stays with the engine's sibling binder, which sees
			// the whole sibling set — so an Add fragment may reference
			// existing and later members of its own append without this
			// per-leaf build rejecting either.
			itemPath := fmt.Sprintf("%s%d", path, index)
			if it.ID != nil && *it.ID == "" {
				return jobbatch.Spec{}, &logic.Diagnostic{Code: "empty_id", Path: itemPath + ".id", Feature: "logic"}
			}
			if it.If != nil && *it.If == "" {
				return jobbatch.Spec{}, &logic.Diagnostic{Code: "empty_if", Path: itemPath + ".if", Feature: "logic"}
			}
			if it.Needs != nil && len(it.Needs) == 0 {
				return jobbatch.Spec{}, &logic.Diagnostic{Code: "empty_needs", Path: itemPath + ".needs", Feature: "logic"}
			}
			name, ifSrc := "", ""
			if it.ID != nil {
				name = *it.ID
			}
			if it.If != nil {
				ifSrc = *it.If
			}
			leafSpec, err := jobbatch.LogicLeaf(name, ifSrc, it.Needs...)
			if err != nil {
				return jobbatch.Spec{}, err
			}
			t := leafSpec.Task
			// Preserve the model leaf's own dispatch identity: payload (the
			// codec and trusted call id), tool kind, admission group and the
			// model-only item timeout all stay exactly as built above; only
			// the internal decision definition is added.
			t.Payload, t.Kind, t.Group, t.Timeout = task.Payload, task.Kind, task.Group, task.Timeout
			t.ContinueOnError = task.ContinueOnError
			// The logic leaf joins the ordered Batch.Items exactly like a plain
			// leaf: returning it whole here would drop every later sibling from
			// the submitted tree and yield a task-shaped root the engine's
			// Submit rejects. Every declared item is preserved; nested batches
			// stay nested and the root is always a batch.
			items = append(items, jobbatch.Spec{Task: t})
			continue
		}
		items = append(items, jobbatch.Spec{Task: task})
	}
	if depth, nodes, err := deps.Measure([]jobbatch.Spec{{Batch: &jobbatch.BatchSpec{Items: items}}}); err != nil {
		return jobbatch.Spec{}, err
	} else if depth > deps.MaxDepth || nodes > deps.MaxNodes {
		return jobbatch.Spec{}, errors.New("batch spec exceeds depth or node budget")
	}
	// Root-only dormant declaration: only the true root batch is stamped;
	// nested batches never carry it (the walker rejects them upstream).
	batch := &jobbatch.BatchSpec{Mode: mode, OnFail: onFail, Notify: notify, MaxParallel: raw.MaxParallel, Items: items}
	if path == "" {
		batch.Resumable = raw.Resumable
	}
	return jobbatch.Spec{Batch: batch}, nil
}

// RewriteLeaf preserves the host payload codec while assigning trusted call IDs.
// A non-nil maxDepth additionally checks the cap for a top-level Add leaf.
type RewriteLeaf func(task *jobbatch.TaskSpec, callID string, maxDepth *int) error

func assignModelBatchCallIDs(spec *jobbatch.Spec, base, path string, rewrite RewriteLeaf) error {
	if spec == nil {
		return errors.New("nil batch spec")
	}
	if spec.Task != nil {
		return rewrite(spec.Task, fmt.Sprintf("%s-%s", base, path), nil)
	}
	if spec.Batch != nil {
		for i := range spec.Batch.Items {
			if err := assignModelBatchCallIDs(&spec.Batch.Items[i], base, fmt.Sprintf("%s-%d", path, i), rewrite); err != nil {
				return err
			}
		}
		return nil
	}
	return errors.New("invalid empty batch spec")
}

func BuildAddNodes(items []Item, trustedDepth int, callID string, build func(Spec, int) (jobbatch.Spec, error), rewrite RewriteLeaf) ([]jobbatch.Spec, error) {
	out := make([]jobbatch.Spec, 0, len(items))
	for i, item := range items {
		var spec jobbatch.Spec
		var err error
		if item.Batch != nil {
			depth := trustedDepth
			if cap := item.Batch.MaxAgentDepth; cap != nil {
				if *cap < 0 || *cap > trustedDepth {
					return nil, errors.New("batch_add max_agent_depth exceeds trusted caller cap")
				}
				depth = *cap
			}
			spec, err = build(*item.Batch, depth)
		} else {
			var wrapper jobbatch.Spec
			wrapper, err = build(Spec{Mode: "parallel", Notify: "each", Items: []Item{item}}, trustedDepth)
			if err == nil {
				// The one-item wrapper build ALWAYS yields a Batch whose first
				// item is the built leaf — a logic leaf included. The shape is
				// checked before indexing so a builder change can never nil-
				// dereference on wrapper.Batch.
				if wrapper.Batch == nil || len(wrapper.Batch.Items) != 1 {
					return nil, errors.New("batch_add one-item wrapper must contain exactly one item")
				}
				spec = wrapper.Batch.Items[0]
			}
		}
		if err != nil {
			return nil, err
		}
		if spec.Task != nil {
			if err := rewrite(spec.Task, fmt.Sprintf("%s-add-%d", callID, i), &trustedDepth); err != nil {
				return nil, err
			}
		}
		out = append(out, spec)
	}
	return out, nil
}

func modelSpecHasCustomRole(spec Spec) bool {
	for _, item := range spec.Items {
		if itemHasCustomRole(item) {
			return true
		}
	}
	return false
}

func itemHasCustomRole(item Item) bool {
	if item.Batch != nil {
		for _, child := range item.Batch.Items {
			if itemHasCustomRole(child) {
				return true
			}
		}
		return false
	}
	if item.Tool != "agent" {
		return false
	}
	var input struct {
		Role agentcall.RequestedModelRole `json:"role"`
	}
	if json.Unmarshal(item.Input, &input) != nil {
		return false
	}
	return input.Role != "" && !input.Role.Builtin()
}
