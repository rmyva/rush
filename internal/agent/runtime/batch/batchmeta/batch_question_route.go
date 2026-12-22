package batchmeta

import (
	"context"
	"slices"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/config"
)

// The batch question answer-route capability is established ONLY by a real
// answering surface, decided at trusted intake time: a served API intake
// and a parent-owned orchestrator delegation have one; the standalone
// unattended `rush batch run` CLI surface has none. The decision is carried
// durably in the agent leaf payload field `question_route`, stamped
// verbatim onto each incarnation's run context by the driver, inherited by
// nested delegations from the calling incarnation, and never derivable
// from model input, session ids, file names, config switches or an old
// pinned registry.
//
// The context marker is present EXACTLY inside batch-driven incarnations
// (both values). Its absence means a non-batch (top-level interactive or
// served) session whose own surface is the established answer route.
type batchQuestionRouteContext struct{ Route bool }

type QuestionRouteContextKey struct{}

func WithBatchQuestionRoute(ctx context.Context, route bool) context.Context {
	return context.WithValue(ctx, QuestionRouteContextKey{}, batchQuestionRouteContext{Route: route})
}

// ArmBatchQuestionTurnContext re-arms the delegation's question capability
// from the call's frozen state. A nil state leaves ctx unchanged. Builders and
// durable consumers reconstruct deny-only state when the live driver is missing;
// ordinary roots and forks remain nil.
func ArmBatchQuestionTurnContext(
	ctx context.Context,
	call agentcall.SessionAgentCall,
	withDepth func(context.Context, int) context.Context,
	withBinding func(context.Context, agentcall.BatchAgentQuestionBinding) context.Context,
) context.Context {
	question := call.BatchQuestion
	if question == nil {
		return ctx
	}
	ctx = withDepth(ctx, question.Depth)
	ctx = WithBatchQuestionRoute(ctx, question.Route)
	if question.BindingOK {
		ctx = withBinding(ctx, question.Binding)
	}
	return ctx
}

// BatchQuestionRouteFrom reports the route only when the marker is present;
// a missing marker means a non-batch session, not a route decision.
func BatchQuestionRouteFrom(ctx context.Context) (route, ok bool) {
	if ctx == nil {
		return false, false
	}
	v, ok := ctx.Value(QuestionRouteContextKey{}).(batchQuestionRouteContext)
	if !ok {
		return false, false
	}
	return v.Route, true
}

// ApplyBatchQuestionRouteFloor is the final AllowedTools floor for batch
// incarnations without an answer route. It must run AFTER worker tool
// layering (workerToolNames re-adds ask_question) and every other per-call
// layering so an explicit model role can never restore the tool. The
// marker being absent or carrying route=true changes nothing, so every
// non-batch and route-ful build stays byte-identical.
func ApplyBatchQuestionRouteFloor(ctx context.Context, agent config.Agent) config.Agent {
	route, ok := BatchQuestionRouteFrom(ctx)
	if !ok || route {
		return agent
	}
	kept := make([]string, 0, len(agent.AllowedTools))
	for _, name := range agent.AllowedTools {
		if name == tools.AskQuestionToolName {
			continue
		}
		kept = append(kept, name)
	}
	agent.AllowedTools = kept
	return agent
}

type childAskContextKey struct{}

// WithChildAsk marks the tool build of a durable batch. The mark is per build:
// an attached park profile says nothing about other batches of the process.
func WithChildAsk(ctx context.Context) context.Context {
	return context.WithValue(ctx, childAskContextKey{}, true)
}

// ChildAskFrom reports whether ctx builds the tools of a durable batch.
func ChildAskFrom(ctx context.Context) bool {
	marked, _ := ctx.Value(childAskContextKey{}).(bool)
	return marked
}

// ApplyChildAsk gives the delegated agent of a durable batch ask_question,
// with or without a worker model, unless the operator disabled the tool.
func ApplyChildAsk(ctx context.Context, cfg *config.Config, agent config.Agent, isSubAgent bool) config.Agent {
	if !isSubAgent || !ChildAskFrom(ctx) || slices.Contains(agent.AllowedTools, tools.AskQuestionToolName) {
		return agent
	}
	if cfg != nil && cfg.Options != nil && slices.Contains(cfg.Options.DisabledTools, tools.AskQuestionToolName) {
		return agent
	}
	// Clone: the slice is shared with the configured agent.
	agent.AllowedTools = append(slices.Clone(agent.AllowedTools), tools.AskQuestionToolName)
	return agent
}

// StripAskQuestionTools drops ask_question from a toolset slice. It is the
// ONE strip implementation: the no-route shaping in buildBatchQuestionTools
// and runTurn's fail-closed floor for fallback toolsets both call it, so
// the two surfaces can never drift.
func StripAskQuestionTools(list []fantasy.AgentTool) []fantasy.AgentTool {
	kept := make([]fantasy.AgentTool, 0, len(list))
	for _, tool := range list {
		if tool.Info().Name == tools.AskQuestionToolName {
			continue
		}
		kept = append(kept, tool)
	}
	return kept
}
