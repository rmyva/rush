package childagent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchmeta"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
)

// QuestionNotice identifies a held question in a specific child incarnation.
type QuestionNotice struct {
	Owner, ChildSessionID string
	NodeID                string
	Token                 uint64
	Depth                 int
	Sequence              uint64
	Question              string
	// Ask is the exact resumable P frame of a durable PARK ask (CHILD RA2a);
	// nil keeps the legacy marker-only publish.
	Ask *resume.Ask
}

type QuestionPublisher interface {
	PublishChildQuestion(context.Context, QuestionNotice) error
}

// QuestionSequenceRequest identifies one exact child attempt whose next
// durable Q sequence is being read. This read does not reserve the value.
type QuestionSequenceRequest struct {
	Owner, RootID, NodeID, ChildSessionID string
	Token, AttemptOrdinal                 uint64
}

// QuestionSequenceReader is the optional durable-sequence side of a question
// publisher. Exact park publication requires it; marker-only publication does not.
type QuestionSequenceReader interface {
	NextChildQuestionSequence(context.Context, QuestionSequenceRequest) (uint64, error)
}

type questionPublishStore interface {
	BatchPublishQuestion(context.Context, string, string, int64, string, string, ...resume.Ask) error
}

type questionSequenceStore interface {
	BatchNextQuestionSequence(context.Context, string, string, string, int64, int64, string) (int64, error)
}

type coordinatorQuestionPublisher struct {
	store         questionPublishStore
	sequenceStore questionSequenceStore
	wake          func(context.Context, string)
}

// NewQuestionPublisher installs notice persistence and the optional owner wake.
func NewQuestionPublisher(store questionPublishStore, wake func(context.Context, string)) QuestionPublisher {
	sequenceStore, _ := store.(questionSequenceStore)
	return coordinatorQuestionPublisher{store: store, sequenceStore: sequenceStore, wake: wake}
}

// NextChildQuestionSequence reads the persisted candidate without reserving
// it. Publication remains serialized by the child scope's publication lock.
func (p coordinatorQuestionPublisher) NextChildQuestionSequence(ctx context.Context, r QuestionSequenceRequest) (uint64, error) {
	if p.sequenceStore == nil {
		return 0, errors.New("batch question: sequence reader unavailable")
	}
	if r.Token == 0 || r.Token > uint64(1<<63-1) || r.AttemptOrdinal == 0 || r.AttemptOrdinal > uint64(1<<63-1) {
		return 0, errors.New("batch question: invalid sequence identity")
	}
	sequence, err := p.sequenceStore.BatchNextQuestionSequence(ctx, r.Owner, r.RootID, r.NodeID,
		int64(r.Token), int64(r.AttemptOrdinal), r.ChildSessionID)
	if err != nil {
		return 0, err
	}
	if sequence <= 0 {
		return 0, errors.New("batch question: invalid durable sequence")
	}
	return uint64(sequence), nil
}

// PublishChildQuestion persists the notice before waking its owner.
func (p coordinatorQuestionPublisher) PublishChildQuestion(ctx context.Context, n QuestionNotice) error {
	if p.store == nil {
		return errors.New("batch question: publisher unavailable")
	}
	if n.Owner == "" || n.ChildSessionID == "" || n.NodeID == "" || n.Token == 0 || n.Depth <= 0 || n.Sequence == 0 {
		return errors.New("batch question: incomplete identity")
	}
	marker := fmt.Sprintf("[batch-question node=%s token=%d sequence=%d depth=%d child=%s]\n", n.NodeID, n.Token, n.Sequence, n.Depth, n.ChildSessionID)
	// Readers cut the question at "\nAnswer with inject_agent".
	guidance := "\nAnswer with inject_agent for this existing batch node; do not resume the delegation as a new generation."
	var asks []resume.Ask
	if n.Ask != nil { // a stored question: a person can answer it too.
		asks = []resume.Ask{*n.Ask}
		guidance = fmt.Sprintf("\nAnswer with inject_agent only if this conversation already settles the answer, taking the exact_* fields from inspect_agent's held_question for child_session_id %q; otherwise tell the person what is asked and end your turn.", n.ChildSessionID)
	}
	text := marker + "SUB-AGENT QUESTION: " + n.Question + guidance
	if err := p.store.BatchPublishQuestion(ctx, n.Owner, n.NodeID, int64(n.Token), marker, text, asks...); err != nil {
		return err
	}
	if p.wake != nil {
		p.wake(ctx, n.Owner)
	}
	return nil
}

type questionResolveStore interface {
	BatchResolveChildQuestions(context.Context, string, string, string, int64, int64) (int64, error)
}

type storeQuestionResolver struct{ store questionResolveStore }

// NewQuestionResolver adapts the installed store to the execution-side resolver.
func NewQuestionResolver(store questionResolveStore) storeQuestionResolver {
	return storeQuestionResolver{store: store}
}

func (r storeQuestionResolver) ResolveChildQuestions(ctx context.Context, owner, node, child string, token, sequence int64) error {
	_, err := r.store.BatchResolveChildQuestions(ctx, owner, node, child, token, sequence)
	return err
}

// QuestionContextPort reads the installed held-answer binding from the call
// context. Its zero value must be usable so direct wrappers share the same reads.
type QuestionContextPort interface {
	AskFrom(context.Context) (func(context.Context, int, string) (json.RawMessage, error), bool)
	// ExportID is the answer_id of a step declaring exports_answer, or "".
	ExportID(context.Context) string
	Depth(context.Context) int
	NoRouteError() error
}

// BuildQuestionTools strips asks when no answer route exists, or wraps them
// when a held-answer binding is present.
func BuildQuestionTools[P QuestionContextPort](list []fantasy.AgentTool, ctx context.Context) ([]fantasy.AgentTool, error) {
	if route, ok := batchmeta.BatchQuestionRouteFrom(ctx); ok && !route {
		return batchmeta.StripAskQuestionTools(list), nil
	}
	var port P
	if _, ok := port.AskFrom(ctx); !ok {
		return list, nil
	}
	wrapped := append([]fantasy.AgentTool(nil), list...)
	exportID := ""
	if port.Depth(ctx) <= 1 { // Only the step's own agent can export.
		exportID = port.ExportID(ctx)
	}
	for i, tool := range wrapped {
		if tool.Info().Name == tools.AskQuestionToolName {
			wrapped[i] = AskQuestionTool[P]{AgentTool: tool, exportID: exportID}
		}
	}
	return wrapped, nil
}

// ExportID is the sibling id of a leaf declaring exports_answer, or "".
func ExportID(task jobbatch.TaskSpec) string {
	if !task.ExportsAnswer {
		return ""
	}
	name, _, _, _ := jobbatch.LogicMetadata(jobbatch.Spec{Task: &task})
	return name
}

// AskQuestionTool routes ask_question through the held-answer bridge.
type AskQuestionTool[P QuestionContextPort] struct {
	fantasy.AgentTool
	exportID string
}

func (t AskQuestionTool[P]) Info() fantasy.ToolInfo {
	info := t.AgentTool.Info()
	if t.exportID == "" {
		return info
	}
	info.Parameters = maps.Clone(info.Parameters)
	if info.Parameters == nil {
		info.Parameters = map[string]any{}
	}
	info.Parameters["answer_id"] = map[string]any{
		"type":        "string",
		"description": fmt.Sprintf("Set to %q only on the one question whose answer later batch steps need; omit it on every other question.", t.exportID),
	}
	info.Description += fmt.Sprintf("\n\nLater steps of this batch read the answer of one of your questions. Ask that question with answer_id %q.", t.exportID)
	return info
}

func (t AskQuestionTool[P]) ProviderOptions() fantasy.ProviderOptions {
	return t.AgentTool.ProviderOptions()
}

func (t AskQuestionTool[P]) SetProviderOptions(p fantasy.ProviderOptions) {
	t.AgentTool.SetProviderOptions(p)
}

const answerIDRefused = "answer_id is not allowed: only a step declaring exports_answer may use it, set to its own id, on one question; ask again without answer_id"

const noQuestionRoute = "ask_question is not available: this batch incarnation has no answer route (unattended batch); finish the work without asking"

func (t AskQuestionTool[P]) Run(ctx context.Context, call fantasy.ToolCall) (fantasy.ToolResponse, error) {
	// Deny stale wrappers before looking up a binding or invoking the raw tool.
	if allowed, ok := batchmeta.BatchQuestionRouteFrom(ctx); ok && !allowed {
		return fantasy.NewTextErrorResponse(noQuestionRoute), nil
	}
	var port P
	ask, ok := port.AskFrom(ctx)
	if !ok {
		return t.AgentTool.Run(ctx, call)
	}
	// Validate the full original schema, including fields the bridge doesn't use.
	var params struct {
		tools.AskQuestionParams
		AnswerID string `json:"answer_id"`
	}
	if err := json.Unmarshal([]byte(call.Input), &params); err != nil {
		return fantasy.NewTextErrorResponse("question must be valid JSON"), nil
	}
	question := strings.TrimSpace(params.Question)
	if question == "" {
		return fantasy.NewTextErrorResponse("question must not be empty"), nil
	}
	depth := port.Depth(ctx)
	if depth <= 0 {
		depth = 1
	}
	if params.AnswerID != "" && (depth != 1 || params.AnswerID != port.ExportID(ctx)) {
		return fantasy.NewTextErrorResponse(answerIDRefused), nil
	}
	askCtx := ctx
	// CHILD RA2a: stamp the exact ask step (this call's id and options) so
	// a durable park ask can address the originating tool call.
	step := agentcall.AskStep{Calls: 1, Alone: true, ToolCallID: call.ID, Options: params.Options}
	if registry, ok := agentcall.AskStepRegistryFrom(ctx); ok {
		step = registry.SnapshotFor(call.ID)
		step.ToolCallID, step.Options = call.ID, params.Options
	}
	step.AnswerID = params.AnswerID
	askCtx = agentcall.WithAskStep(ctx, step)
	answer, err := ask(askCtx, depth, question)
	if err != nil {
		var parked *agentcall.ParkOutcome
		if errors.As(err, &parked) {
			return fantasy.ToolResponse{}, err
		}
		if errors.Is(err, agentcall.ErrParkStepNotAlone) {
			return fantasy.NewTextErrorResponse("Call ask_question alone in its step."), nil
		}
		if errors.Is(err, resume.ErrExportBound) {
			return fantasy.NewTextErrorResponse(answerIDRefused), nil
		}
		if errors.Is(err, agentcall.ErrParkNotQuiet) {
			return fantasy.NewTextErrorResponse("ask_question is unavailable while other batch descendants are running or unresolved; await or finish them first, then retry"), nil
		}
		if errors.Is(err, port.NoRouteError()) {
			return fantasy.NewTextErrorResponse(noQuestionRoute), nil
		}
		// A released hold cannot continue as an ordinary tool error.
		return fantasy.NewTextErrorResponse(err.Error()), err
	}
	var text string
	if json.Unmarshal(answer, &text) == nil {
		return fantasy.NewTextResponse(text), nil
	}
	return fantasy.NewTextResponse(string(answer)), nil
}
