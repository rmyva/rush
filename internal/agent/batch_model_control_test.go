package agent

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchcore/modelcontrol"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/batchdispatch"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchlife"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

type testBatchSessions struct {
	coresession.Service
	rows map[string]coresession.Session
}

func (s testBatchSessions) Get(_ context.Context, id string) (coresession.Session, error) {
	v, ok := s.rows[id]
	if !ok {
		return coresession.Session{}, fmt.Errorf("missing session")
	}
	return v, nil
}

func (s testBatchSessions) ListSubSessions(_ context.Context, parent string) ([]coresession.Session, error) {
	var out []coresession.Session
	for _, v := range s.rows {
		if v.ParentSessionID == parent {
			out = append(out, v)
		}
	}
	return out, nil
}

func batchTestSessions(owner string) coresession.Service {
	return testBatchSessions{rows: map[string]coresession.Session{owner: {ID: owner}, "child": {ID: "child", ParentSessionID: owner}, "grandchild": {ID: "grandchild", ParentSessionID: "child"}, "stranger": {ID: "stranger"}}}
}

func batchControlProfile(t *testing.T) *BatchProfile {
	t.Helper()
	p, err := NewBatchProfileDefault()
	require.NoError(t, err)
	return p
}

func batchOwnerTree(t *testing.T, env *batchInventoryEnv, root jobbatch.ID, children []jobbatch.Spec, ref string) session.BatchSnapshot {
	t.Helper()
	var identify func(*jobbatch.Spec, string)
	identify = func(spec *jobbatch.Spec, path string) {
		if spec.Task != nil {
			var payload batchLeafPayload
			require.NoError(t, json.Unmarshal(spec.Task.Payload, &payload))
			payload.SessionID = env.sessionID
			payload.ToolCallID = fmt.Sprintf("%s-%s", ref, path)
			raw, err := json.Marshal(payload)
			require.NoError(t, err)
			spec.Task.Payload = raw
		}
		if spec.Batch != nil {
			for i := range spec.Batch.Items {
				identify(&spec.Batch.Items[i], fmt.Sprintf("%s-%d", path, i))
			}
		}
	}
	for i := range children {
		identify(&children[i], fmt.Sprintf("%d", i))
	}
	_, err := env.install.RunnerHandle.Submit(env.ctx, jobbatch.SubmitRequest{Root: root, Spec: jobbatch.Spec{Batch: &jobbatch.BatchSpec{Mode: jobbatch.ModeParallel, Notify: jobbatch.NotifyAll, Items: children}}, Ref: ref})
	require.NoError(t, err)
	s, err := env.store.Read(env.ctx, env.sessionID, string(root))
	require.NoError(t, err)
	return s
}

func batchOwnedControl(t *testing.T, env *batchInventoryEnv, p *BatchProfile) *installedBatchModelControl {
	t.Helper()
	runner, ok := any(env.install.RunnerHandle).(batchModelRunner)
	require.True(t, ok, "installed runner handle must expose model controls")
	// R12-H2 §1.2: Run/Add acquire and validate the Root owner through a
	// WORKING BatchRootLeaseStore — the install's own store over the
	// install's App-owned capability manager (whose construction record the
	// env pins). A control without one refuses every Run/Add.
	return &installedBatchModelControl{runner: runner, delivery: env.install.Delivery, store: env.store, live: session.NewBatchLiveReader(db.New(env.conn), ""), sessions: batchTestSessions(env.sessionID), host: env.install.Runtime.cfg.Host, runnerID: env.install.Runtime.cfg.RunnerID, profile: p, rootLeases: env.install.Runtime.cfg.RootLeases, outputCache: env.install.OutputCache, maxDepth: 8, maxNodes: 64}
}

func batchTestModelInv(env *batchInventoryEnv, call string) BatchInvocation {
	return BatchInvocation{SessionID: env.sessionID, MessageID: "msg", CallID: call, RegistryID: env.registryID, Origin: "coordinator", WaiterRank: batchGroupRankOf(batchGroupDefault), Delivery: batchDeliveryChoice{Mode: batchDeliveryDetached}, Policy: batchLeafPolicyContext{RegistryID: env.registryID, RestrictedToolset: "view"}}
}

// holdDurableChildQuestion seeds a waiting durable question of a child of the
// env owner. No legacy notice exists: only the resume ledger holds the child.
func holdDurableChildQuestion(t *testing.T, env *batchInventoryEnv, child string) {
	t.Helper()
	_, err := env.q.CreateSession(env.ctx, db.CreateSessionParams{ID: child, Title: child})
	require.NoError(t, err)
	root, err := env.store.Reserve(env.ctx, session.BatchReservation{Owner: env.sessionID, Host: env.install.Runtime.cfg.Host, RunnerID: env.install.Runtime.cfg.RunnerID, ToolCallID: "held-" + child, InputHash: "held-hash-" + child, Sequence: 1, Root: session.BatchReservationNode{Values: db.ReserveBatchNodeParams{Kind: "batch", Mode: sql.NullString{String: "parallel", Valid: true}, State: "running", ControlState: "none", Token: 8}, Children: []session.BatchReservationNode{{Values: db.ReserveBatchNodeParams{Kind: "task", TaskKind: sql.NullString{String: "agent", Valid: true}, ChildSessionID: sql.NullString{String: child, Valid: true}, State: "running", ControlState: "none", Token: 8}}}}})
	require.NoError(t, err)
	askMsg, err := message.NewService(db.New(env.conn)).Create(env.ctx, child, message.CreateMessageParams{Role: message.Assistant, Parts: []message.ContentPart{message.ToolCall{ID: "ask-resume", Name: "ask_question", Input: "{}", Finished: true}}})
	require.NoError(t, err)
	_, err = resume.Publish(env.ctx, env.conn, resume.Ask{RootID: root.Snapshot.Root.RootID, NodeID: root.Snapshot.Nodes[1].NodeID, OwnerSessionID: env.sessionID, Token: 8, AttemptOrdinal: 1, ChildSessionID: child, AssistantMessageID: askMsg.ID, ToolCallID: "ask-resume", CallPosition: 0, QuestionText: "Continue?", RouteRevision: 1, RoutePrincipalKind: "human", RoutePrincipalID: "operator", RouteReason: "initial", CreatedAt: time.Now().Unix()})
	require.NoError(t, err)
}

// agentModelInv is batchTestModelInv for an env whose only registered tool is
// "agent": the pinned toolset id is the tool name.
func agentModelInv(env *batchInventoryEnv, call string) BatchInvocation {
	inv := batchTestModelInv(env, call)
	inv.Policy.RestrictedToolset = "agent"
	return inv
}

func resumeTargetItems(target string) []modelcontrol.Item {
	raw, _ := json.Marshal(map[string]any{"resume_session_id": target, "prompt": "go"})
	return []modelcontrol.Item{{Tool: "agent", Input: raw}}
}

// Revert: drop the validateResumeTargets call in Mutations.Run -> the held
// target is submitted and the node count grows.
func TestInstalledModelControlRunRejectsDurableResumeTargetsBeforeSubmit(t *testing.T) {
	env := newBatchInventoryEnv(t, "agent", inventoryAgentDeps)
	ctrl := batchOwnedControl(t, env, batchControlProfile(t))
	ctrl.resumeDB = env.conn
	reg, err := env.registries.Resolve(env.registryID)
	require.NoError(t, err)
	holdDurableChildQuestion(t, env, "resume-held-child")
	count := func() int {
		var n int
		require.NoError(t, env.conn.QueryRowContext(env.ctx, `SELECT count(*) FROM batch_nodes WHERE owner_session_id=?`, env.sessionID).Scan(&n))
		return n
	}
	before := count()
	_, err = ctrl.Run(env.ctx, agentModelInv(env, "resume-target-guard"), reg, modelcontrol.Spec{Mode: "parallel", Items: resumeTargetItems("resume-held-child")})
	require.ErrorIs(t, err, batchlife.ErrDurableQuestionOutstanding)
	require.Equal(t, before, count(), "bad target performs no submit/write")
	_, err = ctrl.Run(env.ctx, agentModelInv(env, "resume-target-retry"), reg, modelcontrol.Spec{Mode: "parallel", Items: resumeTargetItems("unheld-child")})
	require.NoError(t, err, "valid retry after refused submit succeeds")
	require.Equal(t, before+2, count(), "only the valid retry added a root and leaf")
}

// Revert: drop the validateResumeTargets loop in Mutations.Add -> the held
// target is appended and the node count grows.
func TestInstalledModelControlAddRejectsDurableResumeTargetsBeforeAppend(t *testing.T) {
	gate := newGatingInstallExecutor("held")
	t.Cleanup(gate.letGo)
	gate.started = make(chan struct{}, 4)
	env := newBatchInventoryEnvWithExecutor(t, "agent", gate, inventoryAgentDeps)
	ctrl := batchOwnedControl(t, env, batchControlProfile(t))
	ctrl.resumeDB = env.conn
	reg, err := env.registries.Resolve(env.registryID)
	require.NoError(t, err)
	holdDurableChildQuestion(t, env, "add-held-child")
	root, err := ctrl.Run(env.ctx, agentModelInv(env, "add-seed"), reg, modelcontrol.Spec{Mode: "parallel", Items: resumeTargetItems("unheld-seed")})
	require.NoError(t, err)
	select {
	case <-gate.started:
	case <-env.ctx.Done():
		t.Fatal("seed task did not enter held Start")
	}
	nodes := func() int {
		var n int
		require.NoError(t, env.conn.QueryRowContext(env.ctx, `SELECT count(*) FROM batch_nodes WHERE root_id=?`, string(root)).Scan(&n))
		return n
	}
	before := nodes()
	_, err = ctrl.Add(env.ctx, env.sessionID, string(root), "", agentModelInv(env, "add-held-call"), reg, resumeTargetItems("add-held-child"))
	require.ErrorIs(t, err, batchlife.ErrDurableQuestionOutstanding)
	require.Equal(t, before, nodes(), "a held target appends nothing")
	ids, err := ctrl.Add(env.ctx, env.sessionID, string(root), "", agentModelInv(env, "add-ok-call"), reg, resumeTargetItems("unheld-child"))
	require.NoError(t, err, "valid retry after a refused add succeeds")
	require.Len(t, ids, 1)
	require.Equal(t, before+1, nodes())
}

func TestModelBatchRunHonorsIOGroupLimit(t *testing.T) {
	const limit = 2
	gate := newGatingInstallExecutor("held")
	started := make(chan struct{}, limit+1)
	gate.started = started
	env := newBatchInventoryEnvWithExecutor(t, "view", gate, func(deps *BatchInstallDeps) {
		deps.Limits = jobbatch.Limits{MaxConcurrent: 8, ByGroup: map[string]int{batchGroupIO: limit}, MaxDepth: 8, MaxNodes: 64}
	})
	profile, err := NewBatchProfile(BatchProfileCaps{IO: limit, CLIDriver: 1, AgentDriver: 1, Default: 1, Global: 8})
	require.NoError(t, err)
	control := batchOwnedControl(t, env, profile)
	inv := batchTestModelInv(env, "limited-run")
	reg, err := env.registries.Resolve(env.registryID)
	require.NoError(t, err)
	modelTools, err := control.InstallBatchModelControls(reg, inv)
	require.NoError(t, err)
	var runTool fantasy.AgentTool
	for _, tool := range modelTools {
		if tool.Info().Name == "batch_run" {
			runTool = tool
		}
	}
	require.NotNil(t, runTool)
	items := make([]modelcontrol.Item, limit+1)
	for i := range items {
		items[i] = modelcontrol.Item{Tool: "view", Input: json.RawMessage(`{}`)}
	}
	input, err := json.Marshal(modelcontrol.Params{Spec: modelcontrol.Spec{Mode: "parallel", Items: items}})
	require.NoError(t, err)
	ctx := batchCallCtx(env.sessionID)
	resp, err := runTool.Run(ctx, fantasy.ToolCall{ID: "model-facing-limited-run", Name: "batch_run", Input: string(input)})
	require.NoError(t, err)
	require.False(t, resp.IsError, resp.Content)
	for i := 0; i < limit; i++ {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatalf("only %d leaves entered; expected %d", i, limit)
		}
	}
	select {
	case <-started:
		t.Fatalf("admitted more than group limit %d leaves", limit)
	case <-time.After(100 * time.Millisecond):
	}
	gate.letGo()
	for i := limit; i < limit+1; i++ {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatalf("leaf %d did not start after capacity was released", i+1)
		}
	}
}

func TestInstalledModelControlRecursiveDefaultsAndPinnedPolicy(t *testing.T) {
	inv := BatchInvocation{SessionID: "owner", CallID: "call", RegistryID: "reg", Policy: batchLeafPolicyContext{RegistryID: "reg", RestrictedToolset: "view"}}
	spec, err := modelBatchSpec(modelcontrol.Spec{Mode: "parallel", Items: []modelcontrol.Item{{Tool: "view", Input: json.RawMessage(`{"path":"x"}`)}, {Batch: &modelcontrol.Spec{Mode: "sequential", Notify: "each", Items: []modelcontrol.Item{{Tool: "view", Input: json.RawMessage(`{"path":"y"}`)}}}}}}, inv, modelRegistry("view"))
	require.NoError(t, err)
	require.Equal(t, jobbatch.NotifyAll, spec.Batch.Notify, "explicit omitted notify defaults to all")
	require.Empty(t, spec.Batch.OnFail)
	var p batchLeafPayload
	require.NoError(t, json.Unmarshal(spec.Batch.Items[0].Task.Payload, &p))
	require.Equal(t, "call-item-0", p.ToolCallID)
	var nestedPayload batchLeafPayload
	require.NoError(t, json.Unmarshal(spec.Batch.Items[1].Batch.Items[0].Task.Payload, &nestedPayload))
	require.NotEqual(t, p.ToolCallID, nestedPayload.ToolCallID)
	require.Equal(t, "call-item-1.0", nestedPayload.ToolCallID)
}

func TestInstalledModelControlRejectsNestedControlAndUnavailableLeaf(t *testing.T) {
	inv := BatchInvocation{SessionID: "owner", CallID: "c", RegistryID: "reg", Policy: batchLeafPolicyContext{RegistryID: "reg", RestrictedToolset: "view"}}
	_, err := modelBatchSpec(modelcontrol.Spec{Mode: "parallel", Items: []modelcontrol.Item{{Batch: &modelcontrol.Spec{Mode: "parallel", Items: []modelcontrol.Item{{Tool: "batch_stop", Input: json.RawMessage(`{}`)}}}}}}, inv, modelRegistry("view"))
	require.ErrorContains(t, err, "cannot be a batch leaf")
	_, err = modelBatchSpec(modelcontrol.Spec{Mode: "parallel", Items: []modelcontrol.Item{{Tool: "edit", Input: json.RawMessage(`{}`)}}}, inv, modelRegistry("view"))
	require.ErrorContains(t, err, "unavailable")
}

func TestInstalledModelControlRunAdmissionAndDelivery(t *testing.T) {
	for _, notify := range []string{"", "each"} {
		t.Run("notify-"+notify, func(t *testing.T) {
			env := newBatchInventoryEnv(t, "view")
			c := NewInstalledBatchModelControl(env.install.RunnerHandle, env.install.Delivery, env.store, session.NewBatchLiveReader(db.New(env.conn), ""), batchTestSessions(env.sessionID), env.install.Runtime.cfg.Host, env.install.Runtime.cfg.RunnerID, batchControlProfile(t), nil, env.install.Runtime.cfg.RootLeases).(*installedBatchModelControl)
			inv := batchTestModelInv(env, "real-run-"+notify)
			reg, err := env.registries.Resolve(env.registryID)
			require.NoError(t, err)
			root, err := c.Run(env.ctx, inv, reg, modelcontrol.Spec{Mode: "parallel", Notify: notify, Items: []modelcontrol.Item{{Tool: "view", Input: json.RawMessage(`{}`)}}})
			require.NoError(t, err)
			require.NotEmpty(t, root)
			snap, err := env.store.Read(env.ctx, env.sessionID, string(root))
			require.NoError(t, err)
			require.Equal(t, env.sessionID, snap.Root.OwnerSessionID)
			require.Equal(t, "real-run-"+notify, snap.Root.ToolCallID.String)
			if notify == "each" {
				require.Equal(t, "each", snap.Root.Notify.String)
			} else {
				require.Equal(t, "all", snap.Root.Notify.String)
			}
		})
	}
}

func TestInstalledModelControlRunMatchesOneItemNotifyAll(t *testing.T) {
	env := newBatchInventoryEnv(t, "view")
	task := batchTestLeaf(batchdispatch.KindGeneric, "view", "").Task
	var payload batchLeafPayload
	require.NoError(t, json.Unmarshal(task.Payload, &payload))
	payload.SessionID, payload.ToolCallID = env.sessionID, "oneitem-call"
	task.Payload, _ = json.Marshal(payload)
	root := jobbatch.ID("oneitem-notify-root")
	_, err := env.install.RunnerHandle.Submit(env.ctx, jobbatch.SubmitRequest{Root: root, Ref: "oneitem-call", Spec: jobbatch.OneItem(*task)})
	require.NoError(t, err)
	snap, err := env.store.Read(env.ctx, env.sessionID, string(root))
	require.NoError(t, err)
	require.Equal(t, "all", snap.Root.Notify.String)
}

func TestInstalledModelControlNestedAddAndOwnedAncestor(t *testing.T) {
	// R12-H2a (P1-2): the root is created through the REAL model control
	// Run (not a direct RunnerHandle.Submit), so the root-lease store
	// records the Run-created root's identity — the ordinary OS-disk empty
	// binding under the invocation's registry — and Add's matches fence
	// accepts it. The gating executor keeps the one-item root live while
	// Add runs: the fence rejects terminal roots, and the detached delivery
	// means Run returns before the held leaf settles.
	gate := newGatingInstallExecutor("held")
	t.Cleanup(gate.letGo)
	env := newBatchInventoryEnvWithExecutor(t, "view", gate)
	started := make(chan struct{}, 1)
	gate.started = started
	c := batchOwnedControl(t, env, batchControlProfile(t))
	rows := map[string]coresession.Session{env.sessionID: {ID: env.sessionID}, "direct-child": {ID: "direct-child", ParentSessionID: env.sessionID}, "grandchild": {ID: "grandchild", ParentSessionID: "direct-child"}, "other": {ID: "other"}}
	c.sessions = testBatchSessions{rows: rows}
	reg, err := env.registries.Resolve(env.registryID)
	require.NoError(t, err)
	inv := batchTestModelInv(env, "run-seed-call")
	root, err := c.Run(env.ctx, inv, reg, modelcontrol.Spec{Mode: "parallel", Items: []modelcontrol.Item{{Tool: "view", Input: json.RawMessage(`{}`)}}})
	require.NoError(t, err)
	require.NotEmpty(t, root)
	select {
	case <-started:
	case <-env.ctx.Done():
		t.Fatal("seed task did not enter held Start")
	}
	addInv := batchTestModelInv(env, "nested-add")
	addInv.SessionID = "grandchild"
	items := []modelcontrol.Item{{Batch: &modelcontrol.Spec{Mode: "sequential", Items: []modelcontrol.Item{{Tool: "view", Input: json.RawMessage(`{}`)}}}}}
	ids, err := c.Add(env.ctx, "grandchild", string(root), "", addInv, reg, items)
	require.NoError(t, err)
	require.Len(t, ids, 1)
	_, err = c.Add(env.ctx, "other", string(root), "", addInv, reg, items)
	require.Error(t, err)
}

func TestInstalledModelControlStatusOwnershipAndIncomplete(t *testing.T) {
	env := newBatchInventoryEnv(t, "view")
	root := jobbatch.ID("status-root")
	task := batchTestLeaf(batchdispatch.KindGeneric, "view", "").Task
	snap := batchOwnerTree(t, env, root, []jobbatch.Spec{{Task: task}}, "status-call")
	c := batchOwnedControl(t, env, batchControlProfile(t))
	got, err := c.StatusNode(env.ctx, "child", string(root), snap.Nodes[1].NodeID)
	require.NoError(t, err)
	require.Contains(t, got.(map[string]any), "complete")
	got, err = c.StatusNode(env.ctx, "stranger", string(root), snap.Nodes[1].NodeID)
	require.NoError(t, err)
	require.False(t, got.(map[string]any)["terminal"].(bool))
}

func TestInstalledModelControlOutputGapAndLimit(t *testing.T) {
	gate := newGatingInstallExecutor(strings.Repeat("x", batchModelOutputLimit+4))
	env := newBatchInventoryEnvWithExecutor(t, "view", gate)
	started := make(chan struct{}, 1)
	gate.started = started
	root := jobbatch.ID("output-root-r13")
	task := batchTestLeaf(batchdispatch.KindGeneric, "view", "").Task
	snap := batchOwnerTree(t, env, root, []jobbatch.Spec{{Task: task}}, "output-call")
	node := snap.Nodes[1].NodeID
	select {
	case <-started:
	case <-env.ctx.Done():
		t.Fatal("executor did not enter held Start")
	}
	gate.letGo()
	require.Eventually(t, func() bool {
		var state string
		_ = env.conn.QueryRowContext(env.ctx, `SELECT state FROM batch_nodes WHERE root_id=? AND node_id=?`, root, node).Scan(&state)
		return state == "completed"
	}, time.Second, time.Millisecond)
	c := batchOwnedControl(t, env, batchControlProfile(t))
	got, err := c.Output(env.ctx, env.sessionID, string(root), node, 0)
	require.NoError(t, err)
	chunk := got.(map[string]any)
	require.Equal(t, batchModelOutputLimit, len(chunk["data"].(string)))
	require.Equal(t, uint64(batchModelOutputLimit), chunk["next_cursor"])
	require.True(t, chunk["truncated"].(bool))
	require.False(t, chunk["eof"].(bool))
	toolSet := newBatchModelTools(c, batchTestModelInv(env, "output-tool"), modelRegistry("view"))
	params, err := json.Marshal(modelcontrol.Params{Root: string(root), Node: node})
	require.NoError(t, err)
	resp, err := toolSet[3].Run(context.WithValue(env.ctx, tools.SessionIDContextKey, env.sessionID), fantasy.ToolCall{Name: "batch_output", Input: string(params)})
	require.NoError(t, err)
	require.Contains(t, resp.Content, `"data":"`+strings.Repeat("x", 32))
}

func TestInstalledModelControlAddNotifyEachOutbox(t *testing.T) {
	gate := newGatingInstallExecutor("added-result")
	t.Cleanup(gate.letGo)
	env := newBatchInventoryEnvWithExecutor(t, "view", gate)
	started := make(chan struct{}, 2)
	gate.started = started
	// R12-H2a (P1-2): the root is seeded through the REAL model control Run
	// so the root-lease store records the Run-created root's identity for
	// the later Add's matches fence; the explicit NotifyEach mode survives
	// reservation and governs notices for items appended later.
	c := batchOwnedControl(t, env, batchControlProfile(t))
	reg, err := env.registries.Resolve(env.registryID)
	require.NoError(t, err)
	seedInv := batchTestModelInv(env, "seed-run-call")
	root, err := c.Run(env.ctx, seedInv, reg, modelcontrol.Spec{Mode: "parallel", Notify: "each", Items: []modelcontrol.Item{{Tool: "view", Input: json.RawMessage(`{}`)}}})
	require.NoError(t, err)
	require.NotEmpty(t, root)
	select {
	case <-started:
	case <-env.ctx.Done():
		t.Fatal("seed task did not enter held Start")
	}
	inv := batchTestModelInv(env, "later-add-call")
	ids, err := c.Add(env.ctx, env.sessionID, string(root), "", inv, reg, []modelcontrol.Item{{Tool: "view", Input: json.RawMessage(`{}`)}})
	require.NoError(t, err)
	require.Len(t, ids, 1)
	select {
	case <-started:
	case <-env.ctx.Done():
		t.Fatal("added task did not enter held Start")
	}
	gate.letGo()
	addedID := string(ids[0])
	require.Eventually(t, func() bool {
		var state string
		_ = env.conn.QueryRowContext(env.ctx, `SELECT state FROM batch_nodes WHERE root_id=? AND node_id=?`, root, addedID).Scan(&state)
		return state == "completed"
	}, time.Second, time.Millisecond)
	var selected, wake int64
	require.NoError(t, env.conn.QueryRowContext(env.ctx, `SELECT notice_selected,wake FROM batch_nodes WHERE root_id=? AND node_id=?`, root, addedID).Scan(&selected, &wake))
	require.Equal(t, int64(1), selected)
	require.Equal(t, int64(1), wake)
}

func TestInstalledModelControlStopRootAndDescendant(t *testing.T) {
	for _, target := range []string{"root", "node"} {
		t.Run(target, func(t *testing.T) {
			gate := newGatingInstallExecutor("held")
			t.Cleanup(gate.letGo)
			env := newBatchInventoryEnvWithExecutor(t, "view", gate)
			started := make(chan struct{}, 1)
			gate.started = started
			root := jobbatch.ID("stop-root-r13-" + target)
			task := batchTestLeaf(batchdispatch.KindGeneric, "view", "").Task
			snap := batchOwnerTree(t, env, root, []jobbatch.Spec{{Task: task}}, "stop-call-"+target)
			select {
			case <-started:
			case <-env.ctx.Done():
				t.Fatal("executor did not enter held Start")
			}
			node := snap.Nodes[1].NodeID
			if target == "root" {
				node = string(root)
			}
			c := batchOwnedControl(t, env, batchControlProfile(t))
			got, err := c.Stop(env.ctx, env.sessionID, string(root), node)
			require.NoError(t, err)
			result := got.(map[string]any)
			require.True(t, result["accepted"].(bool))
			require.False(t, result["terminal"].(bool))
			var status string
			require.NoError(t, env.conn.QueryRowContext(env.ctx, `SELECT status FROM batch_control_requests WHERE request_id=?`, result["request_id"]).Scan(&status))
			require.Equal(t, "answered", status)
			var answerCode sql.NullString
			require.NoError(t, env.conn.QueryRowContext(env.ctx, `SELECT answer_code FROM batch_control_requests WHERE request_id=?`, result["request_id"]).Scan(&answerCode))
			require.True(t, answerCode.Valid)
			require.Equal(t, "accepted", answerCode.String)
			var answerSequence sql.NullInt64
			require.NoError(t, env.conn.QueryRowContext(env.ctx, `SELECT answer_sequence FROM batch_control_requests WHERE request_id=?`, result["request_id"]).Scan(&answerSequence))
			require.True(t, answerSequence.Valid)
			require.Positive(t, answerSequence.Int64)
			gate.letGo()
			require.Eventually(t, func() bool {
				var state string
				_ = env.conn.QueryRowContext(env.ctx, `SELECT state FROM batch_nodes WHERE root_id=? AND node_id=root_id`, root).Scan(&state)
				return modelcontrol.TerminalBatchStoreState(state)
			}, time.Second, time.Millisecond)
		})
	}
}

// Legacy spellings used by the separate terminal-cache and worker-stop tests.
// Keep their coverage wired to the extracted implementation until those callers migrate.
const batchModelOutputLimit = modelcontrol.OutputLimit

var (
	outputResponse  = modelcontrol.OutputResponse
	liveBatchOutput = modelcontrol.LiveOutput
)

type batchWorkerStopScopeKey = modelcontrol.WorkerStopScopeKey
