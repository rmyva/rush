package jobbatch

import (
	"fmt"

	"github.com/PHPCraftdream/rush/internal/session/jobbatch/logic"
)

// engine_values.go owns the frozen values of a root: its immutable inputs, the
// predicate environment and the typed outputs a successful producer publishes. A value is committed with
// the settlement that publishes it, so no dependant can start ahead of it.

// codeOutputContract fails a successful producer that broke its declaration.
const codeOutputContract = "output_contract"

// nodeValues are the canonical encodings one node holds.
type nodeValues struct {
	inputs  string // Root only.
	env     string // The root's default, or a leaf's own keys.
	outputs string // What a successful producer published; "" is absent.
}

// withoutEnv is the task as the tree keeps and launches it: the environment is
// read by predicates only and never reaches an executor.
func (t *TaskSpec) withoutEnv() TaskSpec {
	out := *t
	out.Env = ""
	return out
}

// declareValues accepts the value declarations of one spec node, so a typed
// submit cannot bypass the intake checks.
func (n *treeNode) declareValues(s Spec) error {
	refuse := func(code, feature string) error {
		return fmt.Errorf("%w: %w", ErrInvalidSpec, &logic.Diagnostic{Code: code, Path: feature, Feature: feature})
	}
	invalid := func(err error) error { return fmt.Errorf("%w: %w", ErrInvalidSpec, err) }
	if t := s.Task; t != nil {
		if t.Env != "" {
			// Only its own predicate reads a leaf's environment.
			if t.logic == nil {
				return refuse("env_without_if", "env")
			}
			if _, ok := t.logic.Program.Source(); !ok {
				return refuse("env_without_if", "env")
			}
			if _, err := logic.DecodeEnv(t.Env); err != nil {
				return invalid(err)
			}
			n.env = t.Env
		}
		if t.Outputs == "" {
			return nil
		}
		if t.logic == nil || t.logic.Name == "" {
			return refuse("invalid_placement", "outputs")
		}
		if _, err := logic.OutputSources(t.Outputs); err != nil {
			return invalid(err)
		}
		return nil
	}
	b := s.Batch
	if b.Inputs == "" && b.Env == "" {
		return nil
	}
	if n.parent != nil {
		if b.Inputs != "" {
			return refuse("invalid_placement", "inputs")
		}
		return refuse("invalid_placement", "env")
	}
	if _, err := logic.DecodeInputs(b.Inputs); err != nil {
		return invalid(err)
	}
	if _, err := logic.DecodeEnv(b.Env); err != nil {
		return invalid(err)
	}
	if b.Env != "" && len(b.Inputs)+len(b.Env) > logic.MaxFrozenBytes {
		return refuse("limit_value_bytes", "env")
	}
	n.inputs, n.env = b.Inputs, b.Env
	return nil
}

// publish applies n's output contract to an accepted report. The returned
// Facts are the published values: all of them on a real success, none
// otherwise. A broken promise fails the leaf and is never tolerated.
func (n *treeNode) publish(r Result) Result {
	facts := r.Facts
	r.Facts = ""
	if n.task.Outputs == "" || r.State != StateCompleted || n.view.Cause != CauseNone || r.Fault {
		return r
	}
	root := logicRoot(n)
	out, err := logic.PublishOutputs(n.task.Outputs, facts, frozenBytes(root))
	if err != nil {
		r.State, r.Code, r.Fault = StateFailed, codeOutputContract, true
		return r
	}
	n.outputs, r.Facts = out, out
	return r
}

// frozenBytes is what one root already holds against logic.MaxFrozenBytes; a
// leaf's env counts against the definition bytes instead.
func frozenBytes(n *treeNode) int {
	total := len(n.inputs) + len(n.outputs)
	if n.parent == nil {
		total += len(n.env)
	}
	for _, c := range n.children {
		total += frozenBytes(c)
	}
	return total
}

// publishedOutputs gathers what n's direct needs published. A need that
// published nothing has no entry: its outputs read as null.
func publishedOutputs(n *treeNode) map[string]string {
	var out map[string]string
	for _, need := range n.logic.Needs {
		producer := n.parent.logicNames[need][0] // A family never publishes.
		if producer.outputs == "" {
			continue
		}
		if out == nil {
			out = map[string]string{}
		}
		out[need] = producer.outputs
	}
	return out
}

// declarationRecord is the declaration part of one durable definition; n is a
// task leaf or a root with inputs or env.
func declarationRecord(n *treeNode) LogicDefinitionRecord {
	rec := LogicDefinitionRecord{Root: n.view.Root, Node: n.view.ID, Inputs: n.inputs, Env: n.env}
	if t := n.task; t != nil {
		rec.ContinueOnError, rec.ExportsAnswer, rec.Outputs = t.ContinueOnError, t.ExportsAnswer, t.Outputs
	}
	return rec
}

// adoptValues restores one imported node's frozen values. A producer that
// succeeded without its committed values refuses the import: unreadable is
// never treated as absent.
func (t *treeNode) adoptValues(n *AdoptedNode) error {
	if t.task == nil {
		if b := n.Spec.Batch; b.Inputs != "" || b.Env != "" {
			_, inputsErr := logic.DecodeInputs(b.Inputs)
			_, envErr := logic.DecodeEnv(b.Env)
			if inputsErr != nil || envErr != nil || n.Parent != "" {
				return fmt.Errorf("%w: inputs or env at %q", ErrAdoptState, n.ID)
			}
			t.inputs, t.env = b.Inputs, b.Env
		}
		return nil
	}
	if _, err := logic.DecodeEnv(n.Spec.Task.Env); err != nil {
		return fmt.Errorf("%w: env of %q: %w", ErrAdoptState, n.ID, err)
	}
	t.env = n.Spec.Task.Env
	promised := t.task.Outputs != "" && n.State == StateCompleted && n.Outcome.State == StateCompleted
	if !promised {
		return nil
	}
	if err := logic.CheckPublished(t.task.Outputs, n.Outputs); err != nil {
		return fmt.Errorf("%w: outputs of %q: %w", ErrAdoptState, n.ID, err)
	}
	t.outputs = n.Outputs
	return nil
}
