package tools

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"charm.land/fantasy"
	"github.com/stretchr/testify/require"
)

// fakeAgentControl records the routing decision each tool made, so the tests
// below pin the tool layer's thinness: session id from context, parameter
// validation, and pass-through of model-safe errors.
type fakeAgentControl struct {
	caller, child string
	msg           string
	interrupt     bool
	inspection    AgentInspection
	answer        string
	err           error
	calls         int
	exactAddr     AgentExactAddress
	exactCalls    int
	delegations   []AgentDelegationSummary
}

func (f *fakeAgentControl) InspectAgent(_ context.Context, caller, child string) (AgentInspection, error) {
	f.calls++
	f.caller, f.child = caller, child
	return f.inspection, f.err
}

func (f *fakeAgentControl) ListDelegations(_ context.Context, caller string) ([]AgentDelegationSummary, error) {
	f.calls++
	f.caller = caller
	return f.delegations, f.err
}

func (f *fakeAgentControl) InjectAgent(_ context.Context, caller, child, msg string, interrupt bool) (string, error) {
	f.calls++
	f.caller, f.child, f.msg, f.interrupt = caller, child, msg, interrupt
	return f.answer, f.err
}

func (f *fakeAgentControl) InjectAgentExact(_ context.Context, caller, child string, addr AgentExactAddress, msg string) (string, error) {
	f.calls++
	f.exactCalls++
	f.caller, f.child, f.msg = caller, child, msg
	f.exactAddr = addr
	return f.answer, f.err
}

// noExactControl has NO exact capability (it does NOT embed
// fakeAgentControl, whose InjectAgentExact would be promoted): it pins the
// fail-closed refusal for an exact-addressed call against a
// capability-absent control.
type noExactControl struct {
	caller, child string
	msg           string
	interrupt     bool
	calls         int
}

func (f *noExactControl) InspectAgent(_ context.Context, caller, child string) (AgentInspection, error) {
	f.calls++
	f.caller, f.child = caller, child
	return AgentInspection{}, nil
}

func (f *noExactControl) ListDelegations(_ context.Context, caller string) ([]AgentDelegationSummary, error) {
	f.calls++
	f.caller = caller
	return nil, nil
}

func (f *noExactControl) InjectAgent(_ context.Context, caller, child, msg string, interrupt bool) (string, error) {
	f.calls++
	f.caller, f.child, f.msg, f.interrupt = caller, child, msg, interrupt
	return "", nil
}

func (f *noExactControl) StopAgent(_ context.Context, caller, child string) (string, error) {
	f.calls++
	f.caller, f.child = caller, child
	return "", nil
}

func (f *fakeAgentControl) StopAgent(_ context.Context, caller, child string) (string, error) {
	f.calls++
	f.caller, f.child = caller, child
	return f.answer, f.err
}

func agentControlContext(sessionID string) context.Context {
	return context.WithValue(context.Background(), SessionIDContextKey, sessionID)
}

func runToolTool(t *testing.T, tool fantasy.AgentTool, ctx context.Context, params any) fantasy.ToolResponse {
	t.Helper()
	input, err := json.Marshal(params)
	require.NoError(t, err)
	resp, err := tool.Run(ctx, fantasy.ToolCall{ID: "call-1", Input: string(input)})
	require.NoError(t, err, "control tools surface every refusal as a model-safe error response")
	return resp
}

func TestInspectAgentTool_RoutesThroughControl(t *testing.T) {
	ctrl := &fakeAgentControl{inspection: AgentInspection{
		ChildSessionID: "child-1", Status: "running", QueuedMessages: 2,
	}}
	resp := runToolTool(t, NewInspectAgentTool(ctrl), agentControlContext("parent-1"),
		InspectAgentParams{ChildSessionID: "child-1"})
	require.False(t, resp.IsError)
	require.Equal(t, "parent-1", ctrl.caller)
	require.Equal(t, "child-1", ctrl.child)
	require.Contains(t, resp.Content, `"status":"running"`)
	require.Contains(t, resp.Content, `"queued_messages":2`)
}

func TestInspectAgentTool_MissingSessionIDRefused(t *testing.T) {
	ctrl := &fakeAgentControl{}
	resp := runToolTool(t, NewInspectAgentTool(ctrl), context.Background(),
		InspectAgentParams{ChildSessionID: "child-1"})
	require.True(t, resp.IsError)
	require.Contains(t, resp.Content, "session ID is required")
	require.Zero(t, ctrl.calls)
}

func TestInspectAgentTool_NoChildListsDelegations(t *testing.T) {
	// Zero delegations: an answer, not an error.
	ctrl := &fakeAgentControl{}
	resp := runToolTool(t, NewInspectAgentTool(ctrl), agentControlContext("parent-1"), InspectAgentParams{})
	require.False(t, resp.IsError)
	require.Contains(t, resp.Content, "No live sub-agent delegations")

	// Exactly one: the single child's full summary, no round-trip needed.
	ctrl = &fakeAgentControl{
		delegations: []AgentDelegationSummary{{ChildSessionID: "child-1", Status: "running"}},
		inspection:  AgentInspection{ChildSessionID: "child-1", Status: "running", QueuedMessages: 1},
	}
	resp = runToolTool(t, NewInspectAgentTool(ctrl), agentControlContext("parent-1"), InspectAgentParams{})
	require.False(t, resp.IsError)
	require.Contains(t, resp.Content, `"status":"running"`)
	require.Equal(t, "child-1", ctrl.child, "the single delegation must be inspected directly")

	// Several: the listing with a pointer back at child_session_id.
	ctrl = &fakeAgentControl{delegations: []AgentDelegationSummary{
		{ChildSessionID: "child-a", Status: "running"},
		{ChildSessionID: "child-b", Status: "idle"},
	}}
	resp = runToolTool(t, NewInspectAgentTool(ctrl), agentControlContext("parent-1"), InspectAgentParams{})
	require.False(t, resp.IsError)
	require.Contains(t, resp.Content, `"child_session_id":"child-a"`)
	require.Contains(t, resp.Content, `"child_session_id":"child-b"`)
	require.Contains(t, resp.Content, "child_session_id from this list")
}

func TestInjectAgentTool_PassesInterruptAndMessage(t *testing.T) {
	ctrl := &fakeAgentControl{answer: "queued"}
	resp := runToolTool(t, NewInjectAgentTool(ctrl), agentControlContext("parent-1"),
		InjectAgentParams{ChildSessionID: "child-1", Message: "stop at X", Interrupt: true})
	require.False(t, resp.IsError)
	require.Equal(t, "stop at X", ctrl.msg)
	require.True(t, ctrl.interrupt)
	require.Equal(t, "queued", resp.Content)
}

func TestInjectAgentTool_EmptyMessageRefused(t *testing.T) {
	ctrl := &fakeAgentControl{}
	resp := runToolTool(t, NewInjectAgentTool(ctrl), agentControlContext("parent-1"),
		InjectAgentParams{ChildSessionID: "child-1"})
	require.True(t, resp.IsError)
	require.Contains(t, resp.Content, "message is required")
	require.Zero(t, ctrl.calls)
}

// A control call without child_session_id used to answer a bare "is required"
// (session wmeta: five such calls, three of them urgent injects meant to stop
// a duplicate worker). The refusal must point at the way to learn the id.
//
// Revert-check: restore the bare message and both subtests go red.
func TestControlTools_MissingChildIDPointsAtInspectAgent(t *testing.T) {
	ctrl := &fakeAgentControl{}
	for name, tool := range map[string]fantasy.AgentTool{
		"inject_agent": NewInjectAgentTool(ctrl),
		"stop_agent":   NewStopAgentTool(ctrl),
	} {
		t.Run(name, func(t *testing.T) {
			resp := runToolTool(t, tool, agentControlContext("parent-1"), map[string]any{"message": "stop now"})
			require.True(t, resp.IsError)
			require.Contains(t, resp.Content, "child_session_id is required")
			require.Contains(t, resp.Content, "inspect_agent with no arguments")
		})
	}
	require.Zero(t, ctrl.calls)
}

func TestStopAgentTool_ModelSafeErrorNotGoError(t *testing.T) {
	ctrl := &fakeAgentControl{err: errors.New("child_session_id \"child-1\" has no active turn or pending delegation to stop")}
	resp := runToolTool(t, NewStopAgentTool(ctrl), agentControlContext("parent-1"),
		StopAgentParams{ChildSessionID: "child-1"})
	require.True(t, resp.IsError)
	require.Contains(t, resp.Content, "no active turn or pending delegation")
	require.Equal(t, "parent-1", ctrl.caller)
}

// TestInjectAgentTool_ExactAddressRouted: a FULL exact address routes to
// InjectAgentExact verbatim; the legacy InjectAgent is never consulted.
func TestInjectAgentTool_ExactAddressRouted(t *testing.T) {
	t.Parallel()
	ctrl := &fakeAgentControl{answer: "accepted"}
	resp := runToolTool(t, NewInjectAgentTool(ctrl), agentControlContext("parent-1"),
		InjectAgentParams{
			ChildSessionID: "child-1", Message: "8080",
			ExactRootID: "root-9", ExactNodeID: "node-9",
			ExactToken: 7, ExactSequence: 1, ExactRouteRevision: 1,
		})
	require.False(t, resp.IsError)
	require.Equal(t, "accepted", resp.Content)
	require.Equal(t, 1, ctrl.exactCalls)
	require.Equal(t, AgentExactAddress{RootID: "root-9", NodeID: "node-9", Token: 7, Sequence: 1, RouteRevision: 1}, ctrl.exactAddr)
	require.Zero(t, ctrl.interrupt, "the exact route is interrupt-independent")
}

// What inspect_agent reports for an unstored question (no root, no revision)
// addresses it. Fails if the tool requires either of the two.
func TestInjectAgentTool_AddressWithoutRootAndRevisionRouted(t *testing.T) {
	t.Parallel()
	for name, root := range map[string]string{"neither": "", "derived root": "root-9"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctrl := &fakeAgentControl{answer: "accepted"}
			resp := runToolTool(t, NewInjectAgentTool(ctrl), agentControlContext("parent-1"),
				InjectAgentParams{
					ChildSessionID: "child-1", Message: "8080",
					ExactRootID: root, ExactNodeID: "node-9", ExactToken: 7, ExactSequence: 1,
				})
			require.False(t, resp.IsError, resp.Content)
			require.Equal(t, AgentExactAddress{RootID: root, NodeID: "node-9", Token: 7, Sequence: 1}, ctrl.exactAddr)
		})
	}
}

// TestInjectAgentTool_PartialExactAddressRefused: node, token and sequence come
// together; a partial address is refused before any control call.
func TestInjectAgentTool_PartialExactAddressRefused(t *testing.T) {
	t.Parallel()
	drops := map[string]func(*InjectAgentParams){
		"node":     func(p *InjectAgentParams) { p.ExactNodeID = "" },
		"token":    func(p *InjectAgentParams) { p.ExactToken = 0 },
		"sequence": func(p *InjectAgentParams) { p.ExactSequence = 0 },
		"negative": func(p *InjectAgentParams) { p.ExactSequence = -1 },
	}
	for name, drop := range drops {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctrl := &fakeAgentControl{}
			params := InjectAgentParams{
				ChildSessionID: "child-1", Message: "8080",
				ExactRootID: "root-9", ExactNodeID: "node-9",
				ExactToken: 7, ExactSequence: 1, ExactRouteRevision: 1,
			}
			drop(&params)
			resp := runToolTool(t, NewInjectAgentTool(ctrl), agentControlContext("parent-1"), params)
			require.True(t, resp.IsError)
			require.Contains(t, resp.Content, "all required together")
			require.Zero(t, ctrl.calls)
		})
	}
}

// TestInjectAgentTool_ExactAddressCapabilityAbsentRefused: an exact call
// against a control WITHOUT the exact capability fails closed.
func TestInjectAgentTool_ExactAddressCapabilityAbsentRefused(t *testing.T) {
	t.Parallel()
	ctrl := &noExactControl{}
	resp := runToolTool(t, NewInjectAgentTool(ctrl), agentControlContext("parent-1"),
		InjectAgentParams{
			ChildSessionID: "child-1", Message: "8080",
			ExactRootID: "root-9", ExactNodeID: "node-9",
			ExactToken: 7, ExactSequence: 1, ExactRouteRevision: 1,
		})
	require.True(t, resp.IsError)
	require.Contains(t, resp.Content, "exact question address is not available")
	require.Zero(t, ctrl.calls)
}
