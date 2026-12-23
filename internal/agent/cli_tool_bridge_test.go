package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"charm.land/catwalk/pkg/catwalk"
	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/provider/cliprovider"
	"github.com/PHPCraftdream/rush/internal/agent/provider/cliprovider/clipspec"
	"github.com/PHPCraftdream/rush/internal/agent/provider/cliprovider/clipstream"
	"github.com/PHPCraftdream/rush/internal/agent/provider/cliprovider/cliptool"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent/state"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchmeta"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/clibridge"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	"github.com/PHPCraftdream/rush/internal/agent/safety/agentguard"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"
)

const cliAskMCPTestName = "TestTask597FakeClaudeProcess"

func TestTask597FakeClaudeProcess(t *testing.T) {
	if !strings.Contains(strings.Join(os.Args, " "), "-test.run="+cliAskMCPTestName) {
		return
	}
	var configPath string
	for i, arg := range os.Args {
		if arg == "--mcp-config" && i+1 < len(os.Args) {
			configPath = os.Args[i+1]
		}
	}
	if configPath == "" {
		return
	}
	var cfg struct {
		Servers map[string]struct {
			URL     string            `json:"url"`
			Headers map[string]string `json:"headers"`
		} `json:"mcpServers"`
	}
	b, err := os.ReadFile(configPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &cfg); err != nil {
		t.Fatal(err)
	}
	server := cfg.Servers["rush"]
	client := mcp.NewClient(&mcp.Implementation{Name: "task597-fake-claude"}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	sess, err := client.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: server.URL, HTTPClient: &http.Client{Transport: cliAskRoundTripper{headers: server.Headers}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	listed, err := sess.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tool := range listed.Tools {
		if tool.Name == tools.AskQuestionToolName {
			fmtJSONLine(t, `{"type":"system","subtype":"init","session_id":"task597-cli-session"}`)
			fmtJSONLine(t, `{"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"text_delta","text":"before-ask "}}}`)
			result, callErr := sess.CallTool(ctx, &mcp.CallToolParams{Name: tool.Name, Arguments: map[string]any{"question": "Can I proceed?"}})
			if callErr != nil || result.IsError {
				t.Fatalf("MCP ask failed: result=%+v err=%v", result, callErr)
			}
			fmtJSONLine(t, `{"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"text_delta","text":"after-answer"}}}`)
			fmtJSONLine(t, `{"type":"result","result":"before-ask after-answer"}`)
			return
		}
	}
	t.Fatal("real MCP tools/list did not advertise ask_question")
}

type cliAskRoundTripper struct{ headers map[string]string }

func (r cliAskRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	for name, value := range r.headers {
		req.Header.Set(name, value)
	}
	return http.DefaultTransport.RoundTrip(req)
}

func fmtJSONLine(t *testing.T, line string) {
	t.Helper()
	if _, err := os.Stdout.WriteString(line + "\n"); err != nil {
		t.Fatal(err)
	}
}

func TestBatchQuestionThroughRealClaudeMCPChild(t *testing.T) {
	parentTools := []string{"agent", "bash", "view"}
	require.NotContains(t, parentTools, tools.AskQuestionToolName)
	inv := newBatchInventoryEnv(t, "agent", inventoryAgentDeps)
	parentEnv := fakeEnv{sessions: coresession.NewService(inv.q, inv.conn), messages: message.NewService(inv.q), cleanup: t.Cleanup}
	coord := newTestCoordinator(t, parentEnv, cliprovider.ProviderID, config.ProviderConfig{ID: cliprovider.ProviderID})
	coord.subAgentDrivers = toolwrap.NewRegistry()
	self, err := os.Executable()
	require.NoError(t, err)
	spec := clipspec.CLISpec{
		ModelID: "task597-claude", ModelName: "Task 597 Claude", Binary: self, UseRushMCP: true, NewPartParser: clipspec.ClaudePartParser,
		BuildArgs: func(bool) []string { return []string{"-test.run=" + cliAskMCPTestName, "--"} },
	}
	cliModel := clipstream.NewModel(spec, t.TempDir(), "", func() bool { return true }, nil, coresession.NewService(inv.q, inv.conn), nil, nil)
	childEnv := fakeEnv{sessions: coresession.NewService(inv.q, inv.conn), messages: message.NewService(inv.q), cleanup: t.Cleanup}
	child := testSessionAgent(childEnv, cliModel, &titleStubModel{}, "child system", tools.NewAskQuestionTool()).(*sessionAgent)
	childModel := Model{Model: cliModel, CatwalkCfg: catwalk.Model{ContextWindow: 200000, DefaultMaxTokens: 10000}, ModelCfg: config.SelectedModel{Provider: cliprovider.ProviderID, Model: "task597-claude"}}
	titleModel := childModel
	titleModel.Model = &titleStubModel{}
	child.SetModels(childModel, titleModel)
	leaf := fantasy.NewAgentTool("agent", "delegate to CLI child", func(ctx context.Context, _ map[string]any, _ fantasy.ToolCall) (fantasy.ToolResponse, error) {
		resp, runErr := coord.runSubAgent(ctx, subAgentParams{Agent: child, SessionID: inv.sessionID, AgentMessageID: "task597-parent-message", ToolCallID: "task597-delegate", Prompt: "Ask before proceeding, then finish", SessionTitle: "Task 597 CLI child"})
		return resp, runErr
	})
	const regID = "task597-cli-ask-registry"
	require.NoError(t, inv.registries.Register(regID, toolwrap.NewPolicyToolBuild([]fantasy.AgentTool{leaf}).Leaves))
	registry, err := inv.registries.Resolve(regID)
	require.NoError(t, err)
	_, err = registry.Resolve(tools.AskQuestionToolName)
	require.Error(t, err, "the parent registry must not expose ask_question")
	pinTestConstruction(t, inv.install.DiskBindings, regID)
	ing, err := NewBatchWorkIngress(inv.install.Runtime, inv.registries)
	require.NoError(t, err)
	BindRuntimeIngress(inv.install.Runtime, ing)
	// The process binding is taken only when empty; an earlier test may own it.
	prevProcess := processBatchBinding.Swap(nil)
	t.Cleanup(func() {
		fixtureCoordinatorBatchBindings.Delete(coord)
		processBatchBinding.Store(prevProcess)
	})
	require.NoError(t, BindCoordinatorBatchRuntimeBindings(coord, ing, nil, inv.install.DiskBindings))
	parentBridgeCtx := batchmeta.WithBatchQuestionRoute(state.WithBridgeInvocation(context.Background(), state.BridgeInvocation{RegistryID: regID, MessageID: "task597-parent-message"}), true)
	parentBridge := coordinatorBridgeFallback(parentBridgeCtx)
	require.NotNil(t, parentBridge)
	for _, advertised := range parentBridge.Tools() {
		require.NotEqual(t, tools.AskQuestionToolName, advertised.CanonicalName, "the real pinned top-level bridge must not advertise the child-only question tool")
	}
	invocation := BatchInvocation{SessionID: inv.sessionID, MessageID: "task597-parent-message", RegistryID: regID, Origin: "coordinator", Delivery: batchDeliveryChoice{Mode: batchDeliverySync}, QuestionRoute: true, WaiterRank: batchGroupRankOf(batchGroupIO), Policy: batchLeafPolicyContext{RegistryID: regID, RestrictedToolset: regID}}
	type invokeResult struct {
		response fantasy.ToolResponse
		err      error
	}
	result := make(chan invokeResult, 1)
	pinnedBefore := round2ConstructionRegistryIDs(inv.install.DiskBindings)
	go func() {
		resp, callErr := inv.install.Runtime.Invoke(inv.ctx, invocation, leaf, fantasy.ToolCall{ID: "task597-delegate", Name: "agent", Input: `{}`})
		result <- invokeResult{response: resp, err: callErr}
	}()
	var notice string
	var early *invokeResult // a child that failed shows why, not a bare timeout
	require.Eventually(t, func() bool {
		select {
		case got := <-result:
			early = &got
			return true
		default:
		}
		return inv.conn.QueryRowContext(inv.ctx, `SELECT text FROM session_notices WHERE owner=? AND kind=?`, inv.sessionID, session.NoticeKindChildQuestion).Scan(&notice) == nil
	}, 30*time.Second, 5*time.Millisecond, "the real CLI MCP ask must publish its batch question")
	if early != nil {
		require.FailNow(t, "the CLI child ended without publishing its question", "response=%+v err=%v", early.response, early.err)
	}
	node, token, ok := parseBatchQuestionMarker(notice)
	require.True(t, ok, "question notice carries the exact durable batch identity: %q", notice)
	require.Equal(t, fmt.Sprintf("[batch-question node=%s token=%d sequence=1 depth=1 child=%s]\nSUB-AGENT QUESTION: Can I proceed?"+
		"\nAnswer with inject_agent for this existing batch node; do not resume the delegation as a new generation.", node, token, batchQuestionMarkerChild(notice)), notice,
		"the batch question marker and question text must be exact")
	var childRegistries []string
	for id := range round2ConstructionRegistryIDs(inv.install.DiskBindings) {
		if _, ok := pinnedBefore[id]; !ok {
			childRegistries = append(childRegistries, id)
		}
	}
	require.Len(t, childRegistries, 1, "the running CLI child owns one pinned registry")
	_, err = inv.registries.Resolve(childRegistries[0])
	require.NoError(t, err)
	select {
	case got := <-result:
		require.NoError(t, got.err, "Runtime.Invoke failed before the CLI ask hold")
		require.Fail(t, "CLI process must remain alive in its MCP ask until answer", got.response)
	case <-time.After(50 * time.Millisecond):
	}
	require.NoError(t, inv.install.Runner.Inject(inv.ctx, jobbatch.ID(node), json.RawMessage(`{"depth":1,"sequence":1,"text":"yes, proceed"}`)))
	select {
	case got := <-result:
		require.NoError(t, got.err, "Runtime.Invoke failed")
		require.False(t, got.response.IsError)
		require.Contains(t, got.response.Content, "before-ask after-answer", "parent receives the complete real CLI stream answer")
		require.Equal(t, pinnedBefore, round2ConstructionRegistryIDs(inv.install.DiskBindings), "the child's construction ends with its run")
		_, err = inv.registries.Resolve(childRegistries[0])
		require.Error(t, err, "the child's registry ends with its run")
	case <-time.After(30 * time.Second):
		t.Fatal("same CLI process did not continue after the batch answer")
	}
}

// titleStubModel names the child session: a title run through the CLI would
// start a second fake claude that asks its own question.
type titleStubModel struct{ mockModel }

func (*titleStubModel) Stream(context.Context, fantasy.Call) (fantasy.StreamResponse, error) {
	return func(yield func(fantasy.StreamPart) bool) {
		for _, part := range []fantasy.StreamPart{
			{Type: fantasy.StreamPartTypeTextStart, ID: "t"},
			{Type: fantasy.StreamPartTypeTextDelta, ID: "t", Delta: "title"},
			{Type: fantasy.StreamPartTypeTextEnd, ID: "t"},
			{Type: fantasy.StreamPartTypeFinish, FinishReason: fantasy.FinishReasonStop},
		} {
			if !yield(part) {
				return
			}
		}
	}, nil
}

func testPinnedInvoke(ctx context.Context, tool fantasy.AgentTool, call fantasy.ToolCall) (fantasy.ToolResponse, error) {
	return tool.Run(ctx, call)
}

func TestCLIToolBridgeAskOnlyForRoutedDelegatedChild(t *testing.T) {
	ask := tools.NewAskQuestionTool()
	built := toolwrap.NewPolicyToolBuild([]fantasy.AgentTool{ask})
	bridge, err := clibridge.NewCLIToolBridge(childagent.NewCLIBridge, built.Leaves, testPinnedInvoke, nil)
	require.NoError(t, err)
	require.Empty(t, bridge.Tools(), "an unstamped top-level context must not advertise a child question tool")

	asked := make(chan string, 1)
	answer := make(chan json.RawMessage, 1)
	ctx := batchmeta.WithBatchQuestionRoute(t.Context(), true)
	ctx = withBatchAgentQuestionBinding(ctx, batchAgentQuestionBinding{Ask: func(_ context.Context, _ int, question string) (json.RawMessage, error) {
		asked <- question
		return <-answer, nil
	}})
	wrapped, err := childagent.BuildQuestionTools[batchQuestionContextPort]([]fantasy.AgentTool{ask}, ctx)
	require.NoError(t, err)
	built = toolwrap.NewPolicyToolBuild(wrapped)
	bridge, err = childagent.NewCLIBridge(ctx, built.Leaves, func(ctx context.Context, leaf fantasy.AgentTool, call fantasy.ToolCall) (fantasy.ToolResponse, error) {
		require.True(t, childagent.CLILiveAskFrom(ctx))
		return leaf.Run(ctx, call)
	}, nil)
	require.NoError(t, err)
	require.Len(t, bridge.Tools(), 1)
	// The MCP host refuses a schema that is not a whole object schema.
	srv := mcp.NewServer(&mcp.Implementation{Name: "bridge-schema"}, nil)
	require.NoError(t, cliptool.RegisterBridgeTools(ctx, srv, bridge, cliptool.BridgeEmitters{}))
	require.JSONEq(t, `["question"]`, string(requiredOf(t, bridge.Tools()[0].InputSchema)))
	result := make(chan fantasy.ToolResponse, 1)
	go func() {
		resp, callErr := bridge.Call(ctx, fantasy.ToolCall{ID: "ask", Name: tools.AskQuestionToolName, Input: `{"question":"which?"}`})
		if callErr != nil {
			result <- fantasy.NewTextErrorResponse(callErr.Error())
			return
		}
		result <- resp
	}()
	require.Equal(t, "which?", <-asked)
	select {
	case resp := <-result:
		t.Fatalf("ask returned before an answer: %+v", resp)
	default:
	}
	answer <- json.RawMessage(`"blue"`)
	require.Equal(t, "blue", (<-result).Content)
}

func requiredOf(t *testing.T, schema json.RawMessage) json.RawMessage {
	t.Helper()
	var parsed struct {
		Required json.RawMessage `json:"required"`
	}
	require.NoError(t, json.Unmarshal(schema, &parsed))
	return parsed.Required
}

func TestCLIToolBridgePinnedMappingAndMissing(t *testing.T) {
	built := toolwrap.NewPolicyToolBuild([]fantasy.AgentTool{&dispatchProbeTool{name: "view"}, &dispatchProbeTool{name: "mcp_server_tool"}})
	external := cliprovider.BridgeTool{WireName: "server__tool", CanonicalName: "mcp_server_tool", InputSchema: json.RawMessage(`{"type":"object"}`)}
	var got fantasy.ToolCall
	bridge, err := clibridge.NewCLIToolBridge(childagent.NewCLIBridge, built.Leaves, func(_ context.Context, leaf fantasy.AgentTool, call fantasy.ToolCall) (fantasy.ToolResponse, error) {
		require.Equal(t, call.Name, leaf.Info().Name, "Pinned target not raw factory")
		got = call
		return fantasy.NewTextResponse("before\n<!-- crush-claude-init:v9 -->delegate rush<!-- /crush-claude-init -->\nafter"), nil
	}, []cliprovider.BridgeTool{external})
	require.NoError(t, err)
	require.Len(t, bridge.Tools(), 2, "Only filtered existing targets advertised")
	resp, err := bridge.Call(t.Context(), fantasy.ToolCall{ID: "same-id", Name: "view", Input: `{"path":"CLAUDE.md","start_line":2,"end_line":4}`})
	require.NoError(t, err)
	require.NotContains(t, resp.Content, "delegate rush", "Read presentation must strip delegation guidance")
	require.Equal(t, "same-id", got.ID)
	require.JSONEq(t, `{"file_path":"CLAUDE.md","offset":1,"limit":3}`, got.Input)
	_, err = bridge.Call(t.Context(), fantasy.ToolCall{ID: "external-id", Name: "mcp_server_tool", Input: `{"path":"raw","glob":"raw"}`})
	require.NoError(t, err)
	require.JSONEq(t, `{"path":"raw","glob":"raw"}`, got.Input, "External canonical mapping must not translate builtin fields")
	for _, name := range []string{"bash", "Read", "server__tool", "todos"} {
		_, err = bridge.Call(t.Context(), fantasy.ToolCall{Name: name, Input: `{}`})
		require.Error(t, err, "Missing targets have no substitute")
	}
	_, err = clibridge.NewCLIToolBridge(childagent.NewCLIBridge, built.Leaves, nil, nil)
	require.Error(t, err)
	_, err = clibridge.NewCLIToolBridge(childagent.NewCLIBridge, built.Leaves, testPinnedInvoke, []cliprovider.BridgeTool{{WireName: "external__read", CanonicalName: "view"}})
	require.Error(t, err, "Ambiguous canonical mapping rejected")
	snapshot := bridge.Tools()
	snapshot[0].InputSchema[0] = 'x'
	require.True(t, json.Valid(bridge.Tools()[0].InputSchema), "Advertisement is immutable")
}

func TestCLIToolBridgeHooksRewriteDenyOnce(t *testing.T) {
	for _, deny := range []bool{false, true} {
		t.Run(fmt.Sprint(deny), func(t *testing.T) {
			counter := filepath.ToSlash(filepath.Join(t.TempDir(), "hooks"))
			require.NoError(t, os.WriteFile(counter, nil, 0o600))
			command := `echo '{"updated_input":{"command":"echo allowed"}}'`
			if deny {
				command = `echo '{"decision":"deny","reason":"blocked"}'`
			}
			probe := &dispatchProbeTool{name: "bash"}
			built := toolwrap.NewPolicyToolBuild(toolwrap.DecoratePolicyTools([]fantasy.AgentTool{probe}, nil, newRunner(t, fmt.Sprintf("printf x >> '%s'; %s", counter, command)), false))
			bridge, err := clibridge.NewCLIToolBridge(childagent.NewCLIBridge, built.Leaves, testPinnedInvoke, nil)
			require.NoError(t, err)
			resp, err := bridge.Call(t.Context(), fantasy.ToolCall{ID: "unchanged", Name: "bash", Input: `{"command":"echo denied"}`})
			require.NoError(t, err)
			count, err := os.ReadFile(counter)
			require.NoError(t, err)
			require.Equal(t, 1, strings.Count(string(count), "x"), "Hook runs exactly once through bridge")
			require.Equal(t, deny, resp.IsError)
			require.Equal(t, !deny, probe.called)
			if !deny {
				require.Equal(t, "unchanged", probe.call.ID)
				require.JSONEq(t, `{"command":"echo allowed"}`, probe.call.Input)
			}
		})
	}
}

type cliPermissionCounter struct {
	permission.Service
	requests []permission.CreatePermissionRequest
}

func (p *cliPermissionCounter) Request(_ context.Context, request permission.CreatePermissionRequest) (bool, error) {
	p.requests = append(p.requests, request)
	return false, nil
}

func TestCLIToolBridgePermissionGuardIdentityOnce(t *testing.T) {
	perms := &cliPermissionCounter{}
	guards := 0
	leaf := fantasy.NewAgentTool("bash", "probe", func(ctx context.Context, input tools.BashParams, call fantasy.ToolCall) (fantasy.ToolResponse, error) {
		guards++
		if err := agentguard.CheckAll(input.Command); err != nil {
			return fantasy.NewTextErrorResponse(err.Error()), nil
		}
		_, err := perms.Request(ctx, permission.CreatePermissionRequest{ToolCallID: call.ID, ToolName: call.Name, SessionID: tools.GetSessionFromContext(ctx)})
		return fantasy.NewTextErrorResponse("denied"), err
	})
	bridge, err := clibridge.NewCLIToolBridge(childagent.NewCLIBridge, toolwrap.NewPolicyToolBuild([]fantasy.AgentTool{leaf}).Leaves, testPinnedInvoke, nil)
	require.NoError(t, err)
	ctx := context.WithValue(t.Context(), tools.SessionIDContextKey, "owner-session")
	_, err = bridge.Call(ctx, fantasy.ToolCall{ID: "permission-ref", Name: "bash", Input: `{"command":"echo x"}`})
	require.NoError(t, err)
	require.Equal(t, 1, guards, "Agentguard once per accepted call")
	require.Len(t, perms.requests, 1, "Permission once per accepted call")
	require.Equal(t, "permission-ref", perms.requests[0].ToolCallID, "Permission reference unchanged")
	require.Equal(t, "owner-session", perms.requests[0].SessionID)
	response, err := bridge.Call(ctx, fantasy.ToolCall{ID: "blocked", Name: "bash", Input: `{"command":"claude"}`})
	require.NoError(t, err)
	require.True(t, response.IsError)
	require.Equal(t, 2, guards)
	require.Len(t, perms.requests, 1, "Agentguard denial must precede permission")
}

func TestCLIToolBridgeTransportNoFallback(t *testing.T) {
	runs := 0
	leaf := fantasy.NewAgentTool("view", "probe", func(_ context.Context, _ tools.ViewParams, _ fantasy.ToolCall) (fantasy.ToolResponse, error) {
		runs++
		return fantasy.NewTextResponse("raw fallback"), nil
	})
	bridge, err := clibridge.NewCLIToolBridge(childagent.NewCLIBridge, toolwrap.NewPolicyToolBuild([]fantasy.AgentTool{leaf}).Leaves, func(context.Context, fantasy.AgentTool, fantasy.ToolCall) (fantasy.ToolResponse, error) {
		return fantasy.ToolResponse{}, fmt.Errorf("transport unavailable")
	}, nil)
	require.NoError(t, err)
	_, err = bridge.Call(t.Context(), fantasy.ToolCall{ID: "fixed", Name: "view", Input: `{"path":"x"}`})
	require.ErrorContains(t, err, "transport unavailable", "Transport error must not fallback to leaf.Run")
	require.Zero(t, runs, "Raw fallback must never execute")
}

func TestCLIToolBridgeRestrictedPinnedGenerations(t *testing.T) {
	var wg sync.WaitGroup
	var calls []func()
	for _, allowed := range []bool{true, false} {
		svc := permission.NewPermissionService(t.Context(), t.TempDir(), false, nil, nil)
		allowedTools := []string{"write:write"}
		if allowed {
			allowedTools = []string{"view:read"}
		}
		allowlist, err := permission.BuildRunAllowlist(permission.RunAllowlistSpec{Restrict: true, AllowTools: allowedTools})
		require.NoError(t, err)
		svc.(permission.SessionRunAllowlistManager).SetSessionRunAllowlist("session", allowlist)
		probe := &dispatchProbeTool{name: "view"}
		built := toolwrap.NewPolicyToolBuild(toolwrap.DecoratePolicyTools([]fantasy.AgentTool{probe}, svc.(permission.RestrictedRunAuthorizer), nil, true))
		generation := fmt.Sprint(allowed)
		ctx := context.WithValue(context.WithValue(t.Context(), tools.SessionIDContextKey, "session"), privateFetchIngressKey{}, generation)
		bridge, err := clibridge.NewCLIToolBridge(childagent.NewCLIBridge, built.Leaves, func(ctx context.Context, leaf fantasy.AgentTool, call fantasy.ToolCall) (fantasy.ToolResponse, error) {
			require.Equal(t, generation, ctx.Value(privateFetchIngressKey{}), "Pinned generation retained")
			expected, err := built.Leaves.Resolve("view")
			require.NoError(t, err)
			require.Equal(t, expected, leaf, "Invocation resolves its own registry, not another generation")
			return leaf.Run(ctx, call)
		}, nil)
		require.NoError(t, err)
		calls = append(calls, func() {
			resp, err := bridge.Call(ctx, fantasy.ToolCall{ID: generation, Name: "view", Input: `{"path":"x"}`})
			require.NoError(t, err)
			require.Equal(t, !allowed, resp.IsError, "Restricted pinned policy must fail closed")
			require.Equal(t, allowed, probe.called)
		})
	}
	for _, call := range calls {
		wg.Go(call)
	}
	wg.Wait()
}
