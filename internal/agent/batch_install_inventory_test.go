// R11F round-2 P1-7 item 1: REAL per-family acceptance inventory. Every work
// family is driven through the REAL ingress (batchRuntime.Invoke, the
// installed wiring — for the CLI bridge through coordinatorBridgeFallback on
// a stamped invocation context) over a REAL Runner on a REAL in-memory-shape
// SQLite database (db.Connect, FKs ON, a real sessions row for the invoking
// session, the commit hook wired), with a FAKE executor leaf (worker A's P1
// convention) wrapped in COUNTING hook and permission fakes so the once-only
// guarantees are observable. Compile-only in this worktree (CI runs it).
//
// Per family it asserts: exactly ONE batch root for the call (root row +
// single task child), the OLD async ledger recorded NOTHING for the owner
// session, the hook ran EXACTLY ONCE and the permission gate was asked
// EXACTLY ONCE, and exactly ONE completion is delivered carrying the
// executor's FULL envelope. A fake ingress would prove none of this.
package agent

import (
	"context"
	"database/sql"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/batchdispatch"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent/state"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"

	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// inventoryCounters counts hook firings and permission-gate asks across one
// inventory environment.
type inventoryCounters struct {
	hooks atomic.Int64
	perms atomic.Int64
}

// inventoryHookLeaf mirrors the hookedTool LAYER of toolwrap.DecoratePolicyTools
// (hooks outermost, restriction inside) with a counting hook body. The
// production hooks.Runner is a concrete type with no seam, so the counting
// fake reproduces the layering contract instead of wrapping it.
type inventoryHookLeaf struct {
	fantasy.AgentTool
	c *inventoryCounters
}

func (h inventoryHookLeaf) Run(ctx context.Context, call fantasy.ToolCall) (fantasy.ToolResponse, error) {
	h.c.hooks.Add(1)
	return h.AgentTool.Run(ctx, call)
}

// inventoryPermAuthorizer is the counting permission fake: it answers the
// restricted-run gate "not restricted" for both the dispatch and tool
// authorizer shapes, and counts every ask.
type inventoryPermAuthorizer struct{ c *inventoryCounters }

func (a inventoryPermAuthorizer) AuthorizeRestrictedRun(permission.CreatePermissionRequest) (bool, bool) {
	a.c.perms.Add(1)
	return false, false
}

func (a inventoryPermAuthorizer) AuthorizeRestrictedTool(permission.CreatePermissionRequest) (bool, bool) {
	a.c.perms.Add(1)
	return false, false
}

// inventoryWrappedLeaf builds one pinned leaf with the production layer
// order: counting hook outermost, the production restrictedTool (with the
// counting authorizer) inside, the counting executor leaf innermost.
func inventoryWrappedLeaf(tool string, c *inventoryCounters) fantasy.AgentTool {
	inner := &countingTool{name: tool}
	restricted := toolwrap.WrapToolsWithRestrictedRun([]fantasy.AgentTool{inner}, inventoryPermAuthorizer{c: c})[0]
	return inventoryHookLeaf{AgentTool: restricted, c: c}
}

// batchInventoryEnv is one real end-to-end environment per family case.
type batchInventoryEnv struct {
	t          *testing.T
	conn       *sql.DB
	store      *session.BatchStore
	q          *db.Queries
	sessionID  string
	install    *BatchInstall
	registries *BatchLeafRegistryStore
	registryID string
	leaf       fantasy.AgentTool
	counters   *inventoryCounters
	ctx        context.Context
}

// newBatchInventoryEnv installs the full runtime over a real database with
// the family's counting-wrapped leaf pinned as its only registry entry.
func newBatchInventoryEnv(t *testing.T, tool string, opts ...func(*BatchInstallDeps)) *batchInventoryEnv {
	return newBatchInventoryEnvWithExecutor(t, tool, nil, opts...)
}

func newBatchInventoryEnvWithExecutor(t *testing.T, tool string, executor jobbatch.Executor, opts ...func(*BatchInstallDeps)) *batchInventoryEnv {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	dataDir := t.TempDir()
	conn, err := db.Connect(ctx, dataDir)
	if err != nil {
		cancel()
		t.Fatalf("db.Connect: %v", err)
	}
	t.Cleanup(func() { cancel(); _ = db.ReleaseConn(conn) })
	q := db.New(conn)
	sessionID := "sess-" + uuid.NewString()
	if _, err := q.CreateSession(ctx, db.CreateSessionParams{ID: sessionID, Title: sessionID}); err != nil {
		t.Fatalf("create session: %v", err)
	}
	counters := &inventoryCounters{}
	leaf := inventoryWrappedLeaf(tool, counters)
	built := toolwrap.NewPolicyToolBuild([]fantasy.AgentTool{leaf})
	registries := NewBatchLeafRegistryStore()
	registryID := uuid.NewString()
	if err := registries.Register(registryID, built.Leaves); err != nil {
		t.Fatalf("register registry: %v", err)
	}
	profile, err := NewBatchProfileDefault()
	if err != nil {
		t.Fatalf("profile: %v", err)
	}
	deps := BatchInstallDeps{
		Host: "host-" + uuid.NewString(), RunnerID: "runner-" + uuid.NewString(),
		Executor: executor,
		Profile:  profile, Registries: registries,
		DiskBindings: NewDiskProviderRegistry(),
		Store:        session.NewBatchStore(conn), Messages: message.NewService(q), Sessions: coresession.NewService(q, conn),
		// Round-2 P1-7 item 6: NewRunner fails closed on zero limits.
		Limits:        jobbatch.Limits{MaxConcurrent: 8, MaxDepth: 8, MaxNodes: 64},
		CommitTimeout: testHookTimeout, ControlTimeout: testHookTimeout, RecordRetention: 64,
	}
	for _, opt := range opts {
		opt(&deps)
	}
	install, err := InstallBatchRuntime(ctx, deps)
	if err != nil {
		t.Fatalf("InstallBatchRuntime: %v", err)
	}
	t.Cleanup(func() { _ = install.Runner.Close(context.Background()) })
	// R12-H2 §1.2: the executor's Execution owner (and the root lease) name
	// the pinned registry's construction record; hold its Construction owner
	// for the env lifetime exactly as the real call/build scope would.
	pinTestConstruction(t, install.DiskBindings, registryID)
	return &batchInventoryEnv{
		t: t, conn: conn, store: session.NewBatchStore(conn), q: q,
		sessionID: sessionID, install: install, registries: registries,
		registryID: registryID, leaf: leaf, counters: counters, ctx: ctx,
	}
}

// inventoryBindProcess wires the env's real ingress as the process batch
// binding (the coordinator seams the agent family and the CLI bridge read).
func inventoryBindProcess(t *testing.T, env *batchInventoryEnv) {
	t.Helper()
	ingress, err := NewBatchWorkIngress(env.install.Runtime, env.registries)
	if err != nil {
		t.Fatalf("ingress: %v", err)
	}
	setProcessBatchBindingForTest(t, &batchCoordinatorBinding{ingress: ingress, diskBindings: env.install.DiskBindings})
}

// inventoryAgentDeps wires the R7c coordinator agent-family seams with a
// confirmed-complete descendant read (the driver runs the delegation to
// completion inside the call).
func inventoryAgentDeps(deps *BatchInstallDeps) {
	d := CoordinatorBatchAgentDeps()
	d.Descendants = batchCompleteDescendantsReader{}
	deps.AgentDeps = d
}

// inventoryMCPResolver admits every (non-reentrant) MCP leaf.
func inventoryMCPResolver(deps *BatchInstallDeps) {
	deps.Resolver = BatchNonReentrantMCPResolver()
}

// invoke runs the REAL ingress for one call.
func (e *batchInventoryEnv) invoke(callID, toolName string) (fantasy.ToolResponse, error) {
	inv := BatchInvocation{
		SessionID: e.sessionID, MessageID: "msg-1", RegistryID: e.registryID,
		Origin: "coordinator", WaiterRank: batchGroupRankOf(batchGroupIO),
		Policy: batchLeafPolicyContext{RegistryID: e.registryID, RestrictedToolset: e.registryID},
	}
	return e.install.Runtime.Invoke(e.ctx, inv, e.leaf, fantasy.ToolCall{ID: callID, Name: toolName, Input: `{"p":1}`})
}

// assertDelivered is the per-family acceptance contract: one completion, the
// executor's full envelope, exactly one root (root row + one task child of
// the wanted kind), an EMPTY old async ledger for the owner session, and
// exactly one hook firing and one permission ask.
func (e *batchInventoryEnv) assertDelivered(callID, toolName, wantKind string, resp fantasy.ToolResponse, err error) {
	e.t.Helper()
	if err != nil {
		e.t.Fatalf("%s: Invoke: %v", toolName, err)
	}
	// (4) exactly ONE completion, the executor's FULL envelope.
	if resp.Content != "ok" || resp.IsError {
		e.t.Fatalf("%s: completion envelope content %q IsError %v, want the executor's own \"ok\"", toolName, resp.Content, resp.IsError)
	}
	// (1) EXACTLY ONE root for the call: one root row plus its task child.
	var rootID string
	if err := e.conn.QueryRowContext(e.ctx,
		`SELECT root_id FROM batch_nodes WHERE owner_session_id = ?1 AND tool_call_id = ?2 AND node_id = root_id`,
		e.sessionID, callID).Scan(&rootID); err != nil {
		e.t.Fatalf("%s: no root row reserved for the call: %v", toolName, err)
	}
	var roots int
	if err := e.conn.QueryRowContext(e.ctx,
		`SELECT COUNT(*) FROM batch_nodes WHERE owner_session_id = ?1 AND tool_call_id = ?2 AND node_id = root_id`,
		e.sessionID, callID).Scan(&roots); err != nil {
		e.t.Fatalf("%s: count roots: %v", toolName, err)
	}
	if roots != 1 {
		e.t.Fatalf("%s: %d root rows for one call, want exactly 1", toolName, roots)
	}
	var nodes int
	if err := e.conn.QueryRowContext(e.ctx,
		`SELECT COUNT(*) FROM batch_nodes WHERE root_id = ?1`, rootID).Scan(&nodes); err != nil {
		e.t.Fatalf("%s: count nodes: %v", toolName, err)
	}
	if nodes != 2 {
		e.t.Fatalf("%s: %d node rows under the root, want root + one task child", toolName, nodes)
	}
	// The task child carries the family's executor kind (the ROOT row's
	// task_kind is NULL by schema CHECK — see batch_adapters.go).
	var kind sql.NullString
	if err := e.conn.QueryRowContext(e.ctx,
		`SELECT task_kind FROM batch_nodes WHERE root_id = ?1 AND parent_id = root_id`, rootID).Scan(&kind); err != nil {
		e.t.Fatalf("%s: read task child: %v", toolName, err)
	}
	if !kind.Valid || kind.String != wantKind {
		e.t.Fatalf("%s: task child kind %q, want %q", toolName, kind.String, wantKind)
	}
	// (2) the removed legacy authority is gone from the schema: ANY read of
	// its table fails.
	var jobs int
	if err := e.conn.QueryRowContext(e.ctx,
		`SELECT COUNT(*) FROM async_jobs`).Scan(&jobs); err == nil {
		e.t.Fatalf("%s: the legacy async_jobs table is still readable", toolName)
	}
	// (3) hook EXACTLY once, permission gate asked EXACTLY once.
	if got := e.counters.hooks.Load(); got != 1 {
		e.t.Fatalf("%s: hook ran %d times, want exactly 1", toolName, got)
	}
	if got := e.counters.perms.Load(); got != 1 {
		e.t.Fatalf("%s: permission gate asked %d times, want exactly 1", toolName, got)
	}
	// ... and the delivered envelope is the persisted completion itself.
	e2, ok, err := e.store.BatchDeliveryOneItemCompletion(e.ctx, e.sessionID, rootID)
	if err != nil || !ok {
		e.t.Fatalf("%s: one-item completion read ok=%v err=%v", toolName, ok, err)
	}
	if e2.State != "completed" {
		e.t.Fatalf("%s: persisted envelope state %q, want completed", toolName, e2.State)
	}
}

// TestBatchWorkInventoryRealFamilies drives every work family through the
// REAL installed system and pins the per-family contract above.
func TestBatchWorkInventoryRealFamilies(t *testing.T) {
	cases := []struct {
		name   string
		tool   string
		kind   string
		opts   []func(*BatchInstallDeps)
		run    func(t *testing.T, env *batchInventoryEnv) (fantasy.ToolResponse, error)
		callID string
	}{
		{name: "bash (shell family)", tool: "bash", kind: batchdispatch.KindShell, callID: "call-inv-bash"},
		{name: "run_command (argv family)", tool: "run_command", kind: batchdispatch.KindArgv, callID: "call-inv-argv"},
		{name: "view (generic family)", tool: "view", kind: batchdispatch.KindGeneric, callID: "call-inv-view"},
		{name: "edit (generic family)", tool: "edit", kind: batchdispatch.KindGeneric, callID: "call-inv-edit"},
		{name: "fs_read (generic family)", tool: "fs_read", kind: batchdispatch.KindGeneric, callID: "call-inv-fsread"},
		{
			name: "MCP (mcp_ name routes through the MCP kind)", tool: "mcp_files__read",
			kind: batchdispatch.KindMCP, opts: []func(*BatchInstallDeps){inventoryMCPResolver}, callID: "call-inv-mcp",
			run: func(t *testing.T, env *batchInventoryEnv) (fantasy.ToolResponse, error) {
				// The flag-on binding sets exactly this override
				// (batch_install_ingress.go); reproduce it so the kind
				// routing is observable without a full coordinator.
				setBatchLeafKindOverride(func(tool string) (string, bool) {
					if len(tool) >= 4 && tool[:4] == "mcp_" {
						return batchdispatch.KindMCP, true
					}
					return "", false
				})
				t.Cleanup(func() { setBatchLeafKindOverride(nil) })
				return env.invoke("call-inv-mcp", "mcp_files__read")
			},
		},
		{
			name: "agent (delegation through the pinned registry)", tool: "agent",
			kind: batchdispatch.KindAgent, opts: []func(*BatchInstallDeps){inventoryAgentDeps}, callID: "call-inv-agent",
			run: func(t *testing.T, env *batchInventoryEnv) (fantasy.ToolResponse, error) {
				inventoryBindProcess(t, env)
				return env.invoke("call-inv-agent", "agent")
			},
		},
		{
			name: "agentic_fetch (delegation dispatches by the recorded tool)", tool: "agentic_fetch",
			kind: batchdispatch.KindAgent, opts: []func(*BatchInstallDeps){inventoryAgentDeps}, callID: "call-inv-fetch",
			run: func(t *testing.T, env *batchInventoryEnv) (fantasy.ToolResponse, error) {
				inventoryBindProcess(t, env)
				return env.invoke("call-inv-fetch", "agentic_fetch")
			},
		},
		{
			name: "CLI bridge call (stamped invocation ctx)", tool: "view",
			kind: batchdispatch.KindGeneric, callID: "call-inv-bridge",
			run: func(t *testing.T, env *batchInventoryEnv) (fantasy.ToolResponse, error) {
				inventoryBindProcess(t, env)
				ctx := batchCallCtx(env.sessionID)
				stamped := state.WithBridgeInvocation(ctx, state.BridgeInvocation{RegistryID: env.registryID, MessageID: "msg-1"})
				bridge := coordinatorBridgeFallback(stamped)
				if bridge == nil {
					t.Fatal("a stamped invocation must resolve its bridge through ITS pinned registry")
				}
				return bridge.Call(ctx, fantasy.ToolCall{ID: "call-inv-bridge", Name: "view", Input: `{"path":"x"}`})
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newBatchInventoryEnv(t, tc.tool, tc.opts...)
			run := tc.run
			if run == nil {
				run = func(*testing.T, *batchInventoryEnv) (fantasy.ToolResponse, error) {
					return env.invoke(tc.callID, tc.tool)
				}
			}
			resp, err := run(t, env)
			env.assertDelivered(tc.callID, tc.tool, tc.kind, resp, err)
		})
	}
}

// TestBatchWorkTargetD1ComplementNotBatchWrapped (P1-7 item 1 (5),
// structural): every D1 control name is outside batchWorkTarget, so a build
// containing them (TestBatchWorkInventoryPerFamilyFlagOn) leaves them on
// their direct pinned leaves — never batchIngressTool-armed.
func TestBatchWorkTargetD1ComplementNotBatchWrapped(t *testing.T) {
	for _, name := range []string{
		"ask_question", "await_tasks", "batch_run", "batch_add",
		"batch_status", "batch_output", "batch_stop", "wakein", "wakeon", "loop",
		"wake_list", "wake_cancel", "inspect_agent", "inject_agent", "stop_agent",
	} {
		if batchWorkTarget(name) {
			t.Fatalf("D1 control %s must NOT be a batch work target", name)
		}
	}
}

// e6ParkExecutor is the E6 fake jobbatch.Executor: Start captures the REAL
// engine launch (node id + admission token) and the exact report callback,
// and returns a minimal execution; the report callback stays under the
// test's control so the old-completion timing is exact.
type e6ParkExecutor struct {
	mu     sync.Mutex
	report func(jobbatch.Result)
	starts chan jobbatch.Launch
}

func newE6ParkExecutor() *e6ParkExecutor {
	return &e6ParkExecutor{starts: make(chan jobbatch.Launch, 1)}
}

func (e *e6ParkExecutor) Start(_ context.Context, l jobbatch.Launch, report func(jobbatch.Result)) (jobbatch.Execution, error) {
	e.mu.Lock()
	e.report = report
	e.mu.Unlock()
	select {
	case e.starts <- l:
	default:
	}
	return e6ParkExecution{}, nil
}

type e6ParkExecution struct{}

func (e6ParkExecution) Stop(context.Context) error { return nil }

func (e *e6ParkExecutor) reportOnce(res jobbatch.Result) {
	e.mu.Lock()
	report := e.report
	e.mu.Unlock()
	if report != nil {
		report(res)
	}
}

// e6DeliverPark delivers one park event through the REAL Runner with a
// bounded deadline, retrying only the pre-application race (the owner loop
// applies events asynchronously, so P can arrive before EventStarted is
// applied); it never sleeps on a timer.
func e6DeliverPark(t *testing.T, runner *jobbatch.Runner, ev jobbatch.Event, deadline time.Duration) error {
	t.Helper()
	limit := time.Now().Add(deadline)
	var err error
	for {
		if err = runner.DeliverParkEvent(context.Background(), ev); err == nil || time.Now().After(limit) {
			break
		}
		runtime.Gosched()
	}
	return err
}

// TestBatchWorkInventoryParkOldDriverYJoin (E6, REAL Runner): through the
// installed runtime over newBatchInventoryEnvWithExecutor, the suspended
// leaf's old-completion report is DROPPED while a park question is live, the
// first Y is REFUSED by the real Runner's physical quiescence barrier before
// the report/terminate join, and the Y delivered after the old driver's
// report and handle termination is ACCEPTED — with the node parked (never
// settled by the old completion).
func TestBatchWorkInventoryParkOldDriverYJoin(t *testing.T) {
	exec := newE6ParkExecutor()
	env := newBatchInventoryEnvWithExecutor(t, "bash", exec)
	// Detached delivery: the invocation returns started; completion stays
	// under the test's control (the node never settles in this test).
	go func() {
		inv := BatchInvocation{
			SessionID: env.sessionID, MessageID: "msg-e6", RegistryID: env.registryID,
			Origin: "coordinator", WaiterRank: batchGroupRankOf(batchGroupIO),
			Policy:   batchLeafPolicyContext{RegistryID: env.registryID, RestrictedToolset: env.registryID},
			Delivery: batchDeliveryChoice{Mode: batchDeliveryDetached},
		}
		_, _ = env.install.Runtime.Invoke(env.ctx, inv, env.leaf, fantasy.ToolCall{ID: "call-e6", Name: "bash", Input: `{"p":1}`})
	}()

	// The REAL Runner dispatches the fake executor; capture the REAL launch.
	var launch jobbatch.Launch
	select {
	case launch = <-exec.starts:
	case <-time.After(5 * time.Second):
		t.Fatal("the real runner never dispatched the leaf")
	}
	if launch.ID == "" || launch.Token == 0 {
		t.Fatalf("invalid real launch: %+v", launch)
	}

	// P: publish the park question for the accepted leaf (bounded retries
	// only over the owner-loop application race).
	if err := e6DeliverPark(t, env.install.Runner, jobbatch.Event{
		Type: jobbatch.EventParkPublished, Node: launch.ID, Token: launch.Token, Seq: 1,
	}, 2*time.Second); err != nil {
		t.Fatalf("P refused: %v", err)
	}

	// Y BEFORE the old report/physical join: the real Runner's park barrier
	// must refuse (no physical report, handle not terminated).
	yerr := env.install.Runner.DeliverParkEvent(context.Background(), jobbatch.Event{
		Type: jobbatch.EventParkAcknowledged, Node: launch.ID, Token: launch.Token, Seq: 1,
	})
	if yerr == nil {
		t.Fatal("Y accepted before the old driver's report/termination join — quiescence barrier missing")
	}
	if !strings.Contains(yerr.Error(), "park Y barrier") {
		t.Fatalf("Y refused for the wrong reason (want the physical barrier): %v", yerr)
	}

	// The OLD driver's completion: invoke the exact Start report callback.
	// The leaf holds a live W question, so the REAL Runner must DROP the
	// report (parkAnswerSuperseded) and terminate the handle — never settle.
	exec.reportOnce(jobbatch.Result{State: jobbatch.StateCompleted, Code: "executor_done", Summary: "old driver done"})

	// Y AFTER the report/termination join: the barrier is satisfied
	// (physicalReport && terminated && pins==0) and the engine accepts.
	limit := time.Now().Add(2 * time.Second)
	var yerr2 error
	for {
		yerr2 = env.install.Runner.DeliverParkEvent(context.Background(), jobbatch.Event{
			Type: jobbatch.EventParkAcknowledged, Node: launch.ID, Token: launch.Token, Seq: 1,
		})
		if yerr2 == nil || time.Now().After(limit) {
			break
		}
		runtime.Gosched()
	}
	if yerr2 != nil {
		t.Fatalf("Y refused after the old driver's report/termination join: %v", yerr2)
	}

	// The node is PARKED, not settled: the dropped old completion must never
	// have settled the leaf (still running, still W in the park lane).
	var state string
	if err := env.conn.QueryRowContext(env.ctx,
		`SELECT state FROM batch_nodes WHERE node_id = ?1`, launch.ID).Scan(&state); err != nil {
		t.Fatalf("read parked node: %v", err)
	}
	if state != "running" {
		t.Fatalf("parked node state %q, want running (the old dropped completion must not settle)", state)
	}
	// The accepted Y itself is the strongest non-settlement proof: a terminal
	// leaf refuses every park input (ErrTerminal), so a successful Y after
	// the dropped report shows the leaf is still live and parked (W,
	// uncharged, quiesced) — the old completion was applied as a drop, never
	// as an EventSettled.
}

// PORT-A (task #480): the attached park-resume composition over a REAL
// InstallBatchRuntime. The attached install carries the full port pair (the
// late Runner park port IS install.RunnerHandle), the SHARED registry and a
// REAL consume callback that performs the exact C transaction (one tool
// result row in the ORIGINAL child history) — each observable piece kills a
// distinct wiring mutant.
func TestBatchInstallParkResumeWiringStampsAgentDeps(t *testing.T) {
	endpoint := childagent.ResumeEndpoint{Kind: "runner-process", Address: "127.0.0.1:48002", Authenticated: true}
	env := newBatchInventoryEnv(t, "view", func(deps *BatchInstallDeps) {
		deps.ParkResume = BatchParkResumeWiring{Enable: true, Endpoint: endpoint, RouteRevision: 7, Registry: childagent.NewResumeRegistry(), Principal: resume.RoutePrincipal{Kind: "human", ID: "operator-1"}}
	})
	require.NotNil(t, env.install.parkResumePort, "the P half is bound")
	require.NotNil(t, env.install.parkResumeRegistry, "the registry half is bound")
	require.NotNil(t, env.install.parkResumeConsume, "the C half is bound")
	require.True(t, env.install.parkResumeRegistry.Len() == 0, "nothing registered yet")
	require.Equal(t, int64(7), env.install.parkResumeRevision, "the install records the REAL wiring revision stamped into deps.AgentDeps, never 1")
	require.Equal(t, resume.RoutePrincipal{Kind: "human", ID: "operator-1"}, env.install.parkQuestionHuman, "the question assignee reaches deps.AgentDeps")
	off := newBatchInventoryEnv(t, "view")
	require.Zero(t, off.install.parkQuestionHuman)
	require.Zero(t, off.install.parkResumeRevision, "the OFF profile records no revision")
}

func TestBatchInstallParkResumeAttachedComposition(t *testing.T) {
	endpoint := childagent.ResumeEndpoint{Kind: "runner-process", Address: "127.0.0.1:48001", Authenticated: true}
	var sharedReg *childagent.ResumeRegistry
	env := newBatchInventoryEnv(t, "view", func(deps *BatchInstallDeps) {
		sharedReg = childagent.NewResumeRegistry()
		deps.ParkResume = BatchParkResumeWiring{
			Enable: true, Endpoint: endpoint, RouteRevision: 7, Registry: sharedReg,
		}
	})
	install := env.install
	port, reg, consume := install.parkResumePort, install.parkResumeRegistry, install.parkResumeConsume
	attached := install.parkResumePort != nil
	require.True(t, attached, "the attached profile is recorded on the install")
	require.Same(t, install.RunnerHandle, port, "the ONE late Runner park port is the runner adapter (full port pair)")
	require.Same(t, sharedReg, reg, "the registry is the SHARED one from the wiring")
	require.NotNil(t, consume, "the exact C consume callback is bound")
	// The REAL consume: publish a parked question for a real child, accept
	// the answer, then the consume callback writes exactly ONE tool result
	// into the ORIGINAL child history BEFORE any next provider call.
	ctx := env.ctx
	ownerID := env.sessionID
	childID := "child-" + uuid.NewString()
	child, err := coresession.NewService(env.q, env.conn).CreateTaskSession(ctx, childID, ownerID, "porta-child")
	require.NoError(t, err)
	res, err := env.store.Reserve(ctx, sessionbatch.BatchReservation{
		Owner: ownerID, Host: "host-porta", RunnerID: "runner-porta", ToolCallID: "call-porta",
		InputHash: "hash-porta", Sequence: 1,
		Root: sessionbatch.BatchReservationNode{
			Values: db.ReserveBatchNodeParams{Kind: "batch", Mode: sql.NullString{String: "parallel", Valid: true}, State: "running", ControlState: "none"},
			Children: []sessionbatch.BatchReservationNode{{
				Values: db.ReserveBatchNodeParams{
					Kind: "task", TaskKind: sql.NullString{String: "agent", Valid: true},
					State: "running", ControlState: "none", Token: 1,
					ChildSessionID: sql.NullString{String: childID, Valid: true},
				},
			}},
		},
	})
	require.NoError(t, err)
	rootID, node := string(res.Snapshot.Root.RootID), string(res.Snapshot.Nodes[1].NodeID)
	var token int64
	require.NoError(t, env.conn.QueryRowContext(ctx, "SELECT token FROM batch_nodes WHERE node_id=?", node).Scan(&token))
	ask := resume.Ask{
		RootID: rootID, NodeID: node, OwnerSessionID: ownerID, Token: token, AttemptOrdinal: 1,
		ChildSessionID: child.ID, AssistantMessageID: "assistant-porta", ToolCallID: "call-porta",
		CallPosition: 0, QuestionText: "Which port?", RouteRevision: 7,
		RoutePrincipalKind: "session", RoutePrincipalID: ownerID, RouteReason: "batch child parked ask",
		CreatedAt: time.Now().Unix(),
	}
	_, err = db.New(env.conn).CreateMessage(ctx, db.CreateMessageParams{
		ID: "assistant-porta", SessionID: child.ID, Role: "assistant",
		Parts: `[{"type":"tool_call","data":{"id":"call-porta","name":"question","input":"{}","provider_executed":false,"finished":true}}]`,
	})
	require.NoError(t, err)
	marker := fmt.Sprintf("[batch-question node=%s token=%d sequence=%d depth=%d child=%s]\n", node, token, 1, 1, child.ID)
	require.NoError(t, env.store.BatchPublishQuestion(ctx, ownerID, node, token, marker, marker+"SUB-AGENT QUESTION: Which port?\n", ask))
	var seq int64
	require.NoError(t, env.conn.QueryRowContext(ctx,
		"SELECT question_seq FROM batch_questions WHERE node_id=?", node).Scan(&seq))
	// The committed park image the accept fence reads (engine P commit stand-in).
	require.NoError(t, db.New(env.conn).InsertBatchParkImagesTx(ctx, ownerID, rootID, 1, []db.BatchParkImageRow{{
		NodeID: node, Token: token, Seq: seq, Kind: "park_published",
		State:              db.BatchParkImageState{Phase: resume.PhaseWaiting, QuestionToken: token, Charged: true},
		ProjectionSequence: 1,
	}}))
	ref := resume.QuestionRef{RootID: rootID, NodeID: node, Token: token, Sequence: seq}
	_, err = env.store.BatchAcceptChildAnswerExact(ctx, ownerID, sessionbatch.BatchAcceptAnswerInput{
		Ref: ref, ChildSessionID: child.ID, ActorSessionID: ownerID, ActorKind: "session",
		Text: "8080", RouteRevision: 7, Depth: 1, AcceptedAt: time.Now().Unix(), Host: "host-porta",
	})
	require.NoError(t, err)
	msg, consumed, err := consume(ctx, ownerID, child.ID, ref, 7, message.CreateMessageParams{Role: message.Tool})
	require.NoError(t, err)
	_ = consumed // write-vs-replay is store-internal; BOTH leave a durable receipt.
	require.NotEmpty(t, msg.ID)
	var toolRows int
	require.NoError(t, env.conn.QueryRowContext(ctx,
		"SELECT count(*) FROM messages WHERE session_id=? AND role='tool'", childID).Scan(&toolRows))
	require.Equal(t, 1, toolRows, "exactly ONE tool result in the original child history")
	// OFF install: the composition is entirely absent.
	off := newBatchInventoryEnv(t, "view")
	offAttached := off.install.parkResumePort != nil
	require.False(t, offAttached, "the OFF profile leaves the composition dormant")
}
