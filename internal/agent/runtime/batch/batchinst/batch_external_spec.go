package batchinst

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch/logic"
)

const (
	agentToolName     = "agent"
	DefaultAgentDepth = 2
	// servedMatrixRows is the served intake's node ceiling: more rows than
	// that can never be admitted, so they are not expanded.
	servedMatrixRows = 64
)

type BatchExternalSpec struct {
	MaxAgentDepth *int                `json:"max_agent_depth,omitempty"`
	Mode          string              `json:"mode"`
	OnFail        string              `json:"on_fail,omitempty"`
	Notify        string              `json:"notify,omitempty"`
	MaxParallel   int                 `json:"max_parallel,omitempty"`
	Items         []BatchExternalSpec `json:"items,omitempty"`
	Tool          string              `json:"tool,omitempty"`
	Input         json.RawMessage     `json:"input,omitempty"`
	// P1 logic members (CLI-LOGIC lane). They are decoded only by the
	// logic-enabled entry; the plain parser rejects their presence before
	// decoding, so legacy and served behavior never sees them.
	ID    *string  `json:"id,omitempty"`
	Needs []string `json:"needs,omitempty"`
	If    *string  `json:"if,omitempty"`
	// ContinueOnError is the leaf-only tolerance declaration.
	ContinueOnError bool `json:"continue_on_error,omitempty"`
	// Timeout is the leaf-only duration string, e.g. "45s".
	Timeout *string `json:"timeout,omitempty"`
	// ExportsAnswer is the leaf-only declaration of an `agent` step with an
	// `id` whose answered question later steps may read.
	ExportsAnswer bool `json:"exports_answer,omitempty"`
	// Matrix and MatrixBind expand one leaf under a parallel batch into rows.
	Matrix     json.RawMessage `json:"matrix,omitempty"`
	MatrixBind json.RawMessage `json:"matrix_bind,omitempty"`
	// Inputs is the root-only object of immutable typed literals.
	Inputs json.RawMessage `json:"inputs,omitempty"`
	// Outputs declares what a successful `view` leaf publishes.
	Outputs json.RawMessage `json:"outputs,omitempty"`
	// Env is the predicate-only literal environment of the root or one leaf.
	Env json.RawMessage `json:"env,omitempty"`
	// family is the encoded family of an expanded row.
	family string
	// Resumable is a dormant root-level mode declaration. The walker accepts
	// it only at the top-level batch root; specAt stamps it only there.
	Resumable bool `json:"resumable,omitempty"`
}

// SpecWithAgentDepth translates an external tree under a trusted caller cap.
func (x BatchExternalSpec) SpecWithAgentDepth(trusted int) (jobbatch.Spec, error) {
	if trusted < 0 || trusted > 32 {
		return jobbatch.Spec{}, errors.New("max_agent_depth must be between 0 and 32")
	}
	depth := trusted
	if x.MaxAgentDepth != nil {
		if *x.MaxAgentDepth < 0 || *x.MaxAgentDepth > trusted {
			return jobbatch.Spec{}, errors.New("max_agent_depth exceeds trusted caller cap")
		}
		depth = *x.MaxAgentDepth
	}
	// The served entry: values stay closed however the walker is configured.
	if feature := x.declaredValues(); feature != "" {
		return jobbatch.Spec{}, &logic.Diagnostic{Code: "not_yet_available", Path: feature, Feature: feature}
	}
	return x.specRoot(depth, servedMatrixRows)
}

// declaredValues names the first value declaration of the tree; "" is none.
func (x BatchExternalSpec) declaredValues() string {
	switch {
	case x.Inputs != nil:
		return "inputs"
	case x.Outputs != nil:
		return "outputs"
	}
	for _, child := range x.Items {
		if feature := child.declaredValues(); feature != "" {
			return feature
		}
	}
	return ""
}

// Spec translates the external schema using the CLI default cap.
func (x BatchExternalSpec) Spec() (jobbatch.Spec, error) {
	depth := DefaultAgentDepth
	if x.MaxAgentDepth != nil {
		depth = *x.MaxAgentDepth
		if depth < 0 || depth > 32 {
			return jobbatch.Spec{}, errors.New("max_agent_depth must be between 0 and 32")
		}
	}
	return x.specRoot(depth, logic.MaxItems)
}

// specRoot translates the top-level document and stamps the root-only
// Resumable declaration onto the root batch; nested batches never carry it
// (the walker rejects them before decode). rows bounds the matrix rows the
// whole document may expand.
func (x BatchExternalSpec) specRoot(depth, rows int) (jobbatch.Spec, error) {
	if x.Matrix != nil || x.MatrixBind != nil {
		return jobbatch.Spec{}, &logic.Diagnostic{Code: "invalid_placement", Path: "matrix", Feature: "matrix"}
	}
	spec, err := x.specAt(depth, "", &rows)
	if err != nil {
		return jobbatch.Spec{}, err
	}
	if spec.Batch != nil {
		spec.Batch.Resumable = x.Resumable
	}
	if x.Inputs != nil {
		if spec.Batch == nil {
			return jobbatch.Spec{}, &logic.Diagnostic{Code: "invalid_placement", Path: "inputs", Feature: "inputs"}
		}
		if spec.Batch.Inputs, err = logic.ParseInputs(x.Inputs); err != nil {
			return jobbatch.Spec{}, err
		}
	}
	if x.Env != nil && spec.Batch != nil {
		if spec.Batch.Env, err = logic.ParseEnv(x.Env, "env"); err != nil {
			return jobbatch.Spec{}, err
		}
	}
	return spec, nil
}

func (x BatchExternalSpec) specAt(depth int, path string, rows *int) (jobbatch.Spec, error) {
	if depth < 0 || depth > 32 {
		return jobbatch.Spec{}, errors.New("max_agent_depth must be between 0 and 32")
	}
	if x.MaxAgentDepth != nil {
		if *x.MaxAgentDepth < 0 || *x.MaxAgentDepth > depth {
			return jobbatch.Spec{}, errors.New("nested max_agent_depth may only narrow the inherited cap")
		}
		depth = *x.MaxAgentDepth
	}
	if x.Tool != "" || x.Input != nil {
		if x.Tool == "" || x.Mode != "" || x.OnFail != "" || x.Notify != "" || x.MaxParallel != 0 || len(x.Items) != 0 {
			return jobbatch.Spec{}, errors.New("task and batch fields cannot be mixed")
		}
		base, err := externalLeafTask(x, depth)
		if err != nil {
			return jobbatch.Spec{}, err
		}
		base.ContinueOnError = x.ContinueOnError
		if x.ExportsAnswer {
			switch {
			case x.Tool != agentToolName:
				return jobbatch.Spec{}, &logic.Diagnostic{Code: "invalid_placement", Path: "exports_answer", Feature: "exports_answer"}
			case x.ID == nil:
				return jobbatch.Spec{}, &logic.Diagnostic{Code: "missing_id", Path: "id", Feature: "exports_answer"}
			}
			base.ExportsAnswer = true
		}
		if x.Outputs != nil {
			switch {
			case x.Tool != tools.ViewToolName:
				return jobbatch.Spec{}, &logic.Diagnostic{Code: "invalid_placement", Path: path + "outputs", Feature: "outputs"}
			case x.ID == nil:
				return jobbatch.Spec{}, &logic.Diagnostic{Code: "missing_id", Path: path + "id", Feature: "outputs"}
			}
			if base.Outputs, err = logic.ParseOutputs(x.Outputs); err != nil {
				return jobbatch.Spec{}, err
			}
		}
		if x.Env != nil {
			if base.Env, err = logic.ParseLeafEnv(x.Env, x.If, path+"env"); err != nil {
				return jobbatch.Spec{}, err
			}
		}
		if x.Timeout != nil {
			timeout, code := parseLeafTimeout(*x.Timeout)
			if code != "" {
				return jobbatch.Spec{}, &logic.Diagnostic{Code: code, Path: "timeout", Feature: "timeout"}
			}
			base.Timeout = timeout
		}
		if x.ID != nil || x.Needs != nil || x.If != nil {
			// Logic-bearing leaf: compile the predicate with the declared
			// needs through the typed P1 ingress. Graph resolution (unknown
			// need, duplicates, cycles) stays with the sibling binder at
			// admission, which sees the whole sibling set.
			name, ifSrc := "", ""
			if x.ID != nil {
				name = *x.ID
			}
			if x.If != nil {
				ifSrc = *x.If
			}
			leafSpec, err := jobbatch.MatrixLeaf(name, ifSrc, x.family, x.Needs...)
			if err != nil {
				return jobbatch.Spec{}, err
			}
			leafSpec.Task.Payload, leafSpec.Task.ContinueOnError = base.Payload, base.ContinueOnError
			leafSpec.Task.Timeout, leafSpec.Task.ExportsAnswer = base.Timeout, base.ExportsAnswer
			leafSpec.Task.Outputs, leafSpec.Task.Env = base.Outputs, base.Env
			return leafSpec, nil
		}
		return jobbatch.Spec{Task: base}, nil
	}
	if x.Env != nil && path != "" {
		return jobbatch.Spec{}, &logic.Diagnostic{Code: "invalid_placement", Path: path + "env", Feature: "env"}
	}
	if x.Mode == "" {
		x.Mode = string(jobbatch.ModeParallel)
	}
	if x.OnFail == "" && x.Mode == string(jobbatch.ModeSequential) {
		x.OnFail = string(jobbatch.OnFailStop)
	}
	if x.Notify == "" {
		x.Notify = string(jobbatch.NotifyAll)
	}
	b := &jobbatch.BatchSpec{Mode: jobbatch.Mode(x.Mode), OnFail: jobbatch.OnFail(x.OnFail), Notify: jobbatch.Notify(x.Notify), MaxParallel: x.MaxParallel}
	if b.Mode == jobbatch.ModeParallel && b.OnFail != "" {
		return jobbatch.Spec{}, errors.New("on_fail is only valid for sequential batches")
	}
	for i, child := range x.Items {
		at := fmt.Sprintf("%sitems[%d]", path, i)
		legs, err := child.matrixRows(at, x.Mode, rows)
		if err != nil {
			return jobbatch.Spec{}, err
		}
		for _, leg := range legs {
			item, err := leg.specAt(depth, at+".", rows)
			if err != nil {
				return jobbatch.Spec{}, err
			}
			b.Items = append(b.Items, item)
		}
	}
	return jobbatch.Spec{Batch: b}, nil
}

// matrixRows splices a matrix template into its ordinary rows, each with its
// own tool input; any other item is returned as it is.
func (x BatchExternalSpec) matrixRows(path, mode string, budget *int) ([]BatchExternalSpec, error) {
	if x.Matrix == nil && x.MatrixBind == nil {
		return []BatchExternalSpec{x}, nil
	}
	rows, err := logic.Expand(logic.Template{
		Tool: x.Tool, ID: x.ID, Mode: mode, ExportsAnswer: x.ExportsAnswer,
		Input: x.Input, Matrix: x.Matrix, Bind: x.MatrixBind,
		Path: path, Budget: *budget, MaxViewLimit: tools.MaxReadLines,
	})
	if err != nil {
		return nil, err
	}
	*budget -= len(rows)
	legs := make([]BatchExternalSpec, len(rows))
	for i, row := range rows {
		legs[i] = x
		legs[i].Matrix, legs[i].MatrixBind = nil, nil
		legs[i].Input, legs[i].family = row.Input, row.Family
	}
	return legs, nil
}

func externalLeafTask(x BatchExternalSpec, depth int) (*jobbatch.TaskSpec, error) {
	if x.Tool == agentToolName {
		if err := validateAgentRoleInput(x.Input); err != nil {
			return nil, err
		}
	}
	if x.Tool == agentToolName || x.Tool == "agentic_fetch" {
		// The runner consumes the edge when it creates the child.
		task := ExternalDepthPayload{Tool: x.Tool, Input: x.Input, AgentDepth: depth}
		payload, marshalErr := json.Marshal(task)
		if marshalErr != nil {
			return nil, marshalErr
		}
		return &jobbatch.TaskSpec{Payload: payload}, nil
	}
	raw, err := json.Marshal(struct {
		Tool  string          `json:"tool"`
		Input json.RawMessage `json:"input"`
	}{x.Tool, x.Input})
	if err != nil {
		return nil, err
	}
	return &jobbatch.TaskSpec{Payload: raw}, nil
}

func ParseBatchExternalSpecJSON(raw []byte) (jobbatch.Spec, error) {
	return parseBatchExternalSpecJSON(raw, false, DefaultAgentDepth, false)
}

func ParseBatchExternalSpecJSONWithAgentDepth(raw []byte, trusted int) (jobbatch.Spec, error) {
	return parseBatchExternalSpecJSON(raw, true, trusted, false)
}

// ParseBatchExternalSpecJSONWithLogic enables P1 structural fields for
// CLI whole-batch and fragment intakes.
func ParseBatchExternalSpecJSONWithLogic(raw []byte) (jobbatch.Spec, error) {
	return parseBatchExternalSpecJSON(raw, false, DefaultAgentDepth, true)
}

// ParseBatchExternalSpecJSONWithAgentDepthAndLogic enables P1 logic fields
// for a served intake while retaining the caller's trusted agent-depth cap.
func ParseBatchExternalSpecJSONWithAgentDepthAndLogic(raw []byte, trusted int) (jobbatch.Spec, error) {
	return parseBatchExternalSpecJSON(raw, true, trusted, true)
}

func parseBatchExternalSpecJSON(raw []byte, withTrustedDepth bool, trusted int, allowLogic bool) (jobbatch.Spec, error) {
	// The served entry carries a trusted depth and has no answer route yet.
	if err := rejectUnavailableExternalFields(raw, allowLogic, allowLogic && !withTrustedDepth); err != nil {
		return jobbatch.Spec{}, err
	}
	var input BatchExternalSpec
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&input); err != nil {
		return jobbatch.Spec{}, err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			err = errors.New("trailing JSON value")
		}
		return jobbatch.Spec{}, err
	}
	if withTrustedDepth {
		return input.SpecWithAgentDepth(trusted)
	}
	return input.Spec()
}

type ExternalDepthPayload struct {
	Tool       string          `json:"tool"`
	Input      json.RawMessage `json:"input"`
	AgentDepth int             `json:"agent_depth"`
}

// parseLeafTimeout reads a declared leaf timeout; a nonempty code refuses it.
// A value too large for a duration is invalid_duration.
func parseLeafTimeout(value string) (time.Duration, string) {
	if value == "" {
		return 0, "empty_timeout"
	}
	d, err := time.ParseDuration(value)
	switch {
	case err != nil:
		return 0, "invalid_duration"
	case d <= 0:
		return 0, "non_positive_duration"
	}
	return d, ""
}

// typedLeafTimeout reads the typed task member: a duration string, or the
// original number of nanoseconds.
func typedLeafTimeout(raw json.RawMessage) (time.Duration, error) {
	var d time.Duration
	if len(raw) == 0 {
		return d, nil
	}
	if raw[0] == '"' {
		var text string
		if err := json.Unmarshal(raw, &text); err != nil {
			return 0, err
		}
		d, code := parseLeafTimeout(text)
		if code != "" {
			return 0, &logic.Diagnostic{Code: code, Path: "timeout", Feature: "timeout"}
		}
		return d, nil
	}
	err := json.Unmarshal(raw, &d)
	return d, err
}

type TimeoutIntent struct {
	Kind     string
	Seconds  int
	Duration time.Duration
}

const (
	TimeoutWakeOnly         = "wake_only"
	TimeoutTerminateAndWake = "terminate_and_wake"
)

const (
	batchTimeoutSecondsFloor = 5
	batchTimeoutSecondsCeil  = 604800 // 7 days
)

type batchTimeoutParamInput struct {
	Timeout        json.RawMessage `json:"timeout,omitempty"`
	TimeoutSeconds int             `json:"timeout_seconds,omitempty"`
}

// ParseTimeoutParam normalizes bash, run_command and agent timeouts. A bare
// number means wake_only; legacy timeout_seconds means terminate_and_wake.
// Supplying both is ambiguous. Malformed outer input belongs to tool validation.
func ParseTimeoutParam(toolName, input string) (*TimeoutIntent, error) {
	if toolName != tools.BashToolName && toolName != tools.RunCommandToolName && toolName != agentToolName {
		return nil, nil
	}
	var parsed batchTimeoutParamInput
	if err := json.Unmarshal([]byte(input), &parsed); err != nil {
		return nil, nil
	}
	raw := bytes.TrimSpace(parsed.Timeout)
	timeoutSet := len(raw) > 0 && string(raw) != "null"
	if timeoutSet && parsed.TimeoutSeconds != 0 {
		return nil, fmt.Errorf("provide at most one of timeout or the legacy timeout_seconds, not both")
	}
	if !timeoutSet {
		if parsed.TimeoutSeconds == 0 {
			return nil, nil
		}
		return &TimeoutIntent{
			Kind:     TimeoutTerminateAndWake,
			Seconds:  parsed.TimeoutSeconds,
			Duration: time.Duration(parsed.TimeoutSeconds) * time.Second,
		}, nil
	}
	const shape = `timeout must be an object {"seconds": N, "kind": "wake_only"|"terminate_and_wake"} or a bare number of seconds`
	var (
		seconds int
		kind    string
	)
	if raw[0] == '{' {
		var obj struct {
			Seconds int    `json:"seconds"`
			Kind    string `json:"kind"`
		}
		if err := json.Unmarshal(raw, &obj); err != nil {
			return nil, fmt.Errorf("%s: %s", shape, err)
		}
		seconds, kind = obj.Seconds, obj.Kind
	} else {
		if err := json.Unmarshal(raw, &seconds); err != nil {
			return nil, fmt.Errorf("%s, got %s", shape, raw)
		}
		// Bare number: the safe kind -- the deadline never kills the work.
		kind = TimeoutWakeOnly
	}
	if seconds < batchTimeoutSecondsFloor || seconds > batchTimeoutSecondsCeil {
		return nil, fmt.Errorf("timeout.seconds must be between %d and %d (7 days), got %d", batchTimeoutSecondsFloor, batchTimeoutSecondsCeil, seconds)
	}
	switch kind {
	case TimeoutWakeOnly, TimeoutTerminateAndWake:
	default:
		return nil, fmt.Errorf("timeout.kind must be %q or %q, got %q", TimeoutWakeOnly, TimeoutTerminateAndWake, kind)
	}
	return &TimeoutIntent{
		Kind:     kind,
		Seconds:  seconds,
		Duration: time.Duration(seconds) * time.Second,
	}, nil
}

// typedLogicTask mirrors the typed WebSocket task leaf: the public jobbatch
// TaskSpec shape plus the P1 id/needs/if members a struct decode would
// silently drop.
type typedLogicTask struct {
	Kind            string          `json:"kind"`
	Group           string          `json:"group,omitempty"`
	Payload         json.RawMessage `json:"payload,omitempty"`
	Timeout         json.RawMessage `json:"timeout,omitempty"`
	ID              *string         `json:"id,omitempty"`
	Needs           []string        `json:"needs,omitempty"`
	If              *string         `json:"if,omitempty"`
	ContinueOnError bool            `json:"continue_on_error,omitempty"`
	Env             json.RawMessage `json:"env,omitempty"`
}

// ParseTypedLogicTask validates one typed task object (P1 fields, later-lane
// refusals as typed diagnostics; timeout also keeps its original nanosecond
// number) and compiles id/needs/if into a logic-bearing Spec. A leaf without
// P1 members decodes as a plain task.
func ParseTypedLogicTask(raw []byte) (jobbatch.Spec, error) {
	if err := ValidateTypedLogicRaw(raw); err != nil {
		return jobbatch.Spec{}, err
	}
	var task typedLogicTask
	if err := json.Unmarshal(raw, &task); err != nil {
		return jobbatch.Spec{}, err
	}
	if task.Kind == "" {
		return jobbatch.Spec{}, errors.New("typed batch task requires kind")
	}
	timeout, err := typedLeafTimeout(task.Timeout)
	if err != nil {
		return jobbatch.Spec{}, err
	}
	spec := jobbatch.Spec{Task: &jobbatch.TaskSpec{Kind: task.Kind, Group: task.Group, Payload: task.Payload, Timeout: timeout}}
	if task.ID != nil || task.Needs != nil || task.If != nil {
		name, source := "", ""
		if task.ID != nil {
			name = *task.ID
		}
		if task.If != nil {
			source = *task.If
		}
		gated, err := jobbatch.LogicLeaf(name, source, task.Needs...)
		if err != nil {
			return jobbatch.Spec{}, err
		}
		gated.Task.Kind, gated.Task.Group, gated.Task.Payload, gated.Task.Timeout = task.Kind, task.Group, task.Payload, timeout
		spec = gated
	}
	spec.Task.ContinueOnError = task.ContinueOnError
	if task.Env != nil {
		if spec.Task.Env, err = logic.ParseLeafEnv(task.Env, task.If, "env"); err != nil {
			return jobbatch.Spec{}, err
		}
	}
	return spec, nil
}
