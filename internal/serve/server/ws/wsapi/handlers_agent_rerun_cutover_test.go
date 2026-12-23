// Final-world rerun cutover acceptance (chunk 2c): the committed truncation
// is the batch node-row reconciliation (session.BatchStore.BatchRerunReconcile
// via the batchRerunReconcile seam) and the post-commit stop goes to the
// exact-incarnation agent side (agent.BatchRerunStopper) on a detached
// goroutine. The legacy flag-off VoidedAsyncJob/StopRerunJobs contract is an
// obsolete contract: neither the legacy path nor its types remain in the
// rerun handler, so the flag gate and its test are deleted. Real SQLite
// throughout (the rerun handler fixture is the p630 real-App harness; batch
// rows are real batch_nodes rows reserved through session.BatchStore).
package wsapi

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/service/routed"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/stretchr/testify/require"
)

// TestRerun_StopsExactBatchIncarnations: the committed reconciliation's Voided
// set routes to the exact-incarnation agent side.
//
// Revert-check: wire the stop back to any legacy surface (or drop the
// BatchRerunReconcile truncation) and this fails — the coordinator receives
// no voided set, or one that is not the exact committed root incarnation.
func TestRerun_StopsExactBatchIncarnations(t *testing.T) {
	f := newRerunHandlerFx(t, "rerun-batch-cutover")
	snap := f.batchSnap

	// SCHEMA TRACE (first real assertion): the incarnation is a REAL
	// batch_nodes root row — kind 'batch', node_id = root_id, tool_call_id
	// NOT NULL — read back through session.BatchStore.Read over the real
	// migrations behind the App's DB.
	root, err := session.NewBatchStore(f.a.DB()).Read(context.Background(), f.sessionID, snap.Root.RootID)
	require.NoError(t, err)
	require.Equal(t, "batch", root.Root.Kind)
	require.Equal(t, snap.Root.RootID, root.Root.NodeID)
	require.Equal(t, rerunCallID, root.Root.ToolCallID.String)

	coord := &batchStopCoordinator{joined: make(chan struct{})}
	f.a.AgentCoordinator = coord
	f.run(t)

	select {
	case <-coord.joined:
	case <-time.After(5 * time.Second):
		t.Fatal("the detached BatchRerunStopVoided never ran")
	}
	calls, voided := coord.stopVoided()
	require.Equal(t, 1, calls, "the batch stop must run exactly once")
	require.Len(t, voided, 1)
	require.Equal(t, snap.Root.RootID, voided[0].RootID, "the stop set carries the EXACT committed incarnation")
	require.Equal(t, snap.Root.RootID, voided[0].NodeID)
	require.Equal(t, rerunCallID, voided[0].ToolCallID)
	require.Equal(t, "running", voided[0].State)
}

// startRecordingCoordinator records the session of every turn a handler starts.
type startRecordingCoordinator struct {
	fakeIsSessionBusyCoordinator
	started []string
}

func (c *startRecordingCoordinator) Run(_ context.Context, sessionID, _ string, _ ...message.Attachment) (*fantasy.AgentResult, error) {
	c.started = append(c.started, sessionID)
	return nil, nil
}

func (c *startRecordingCoordinator) InterruptAndSend(_ context.Context, sessionID, _ string, _, _ *agent.ModelOverride, _ ...message.Attachment) error {
	c.started = append(c.started, sessionID)
	return nil
}

func (c *startRecordingCoordinator) RunWithReservedOwnership(_ context.Context, sessionID, _ string, _ uint64, _ context.CancelFunc, onHandoff func(), _, _ *agent.ModelOverride, _ ...message.Attachment) (*fantasy.AgentResult, error) {
	onHandoff()
	c.started = append(c.started, sessionID)
	return nil, nil
}

func TestTurnStartingCommandsRefuseChildSession(t *testing.T) {
	// No t.Parallel: newAttachmentsTestApp calls t.Setenv.
	a := newAttachmentsTestApp(t, t.TempDir(), t.TempDir())
	ctx := t.Context()
	parent, err := a.Sessions.Create(ctx, "parent")
	require.NoError(t, err)
	child, err := a.Sessions.CreateTaskSession(ctx, "child-run-refusal", parent.ID, "delegation child")
	require.NoError(t, err)
	target, err := a.Messages.Create(ctx, child.ID, message.CreateMessageParams{
		Role:  message.User,
		Parts: []message.ContentPart{message.TextContent{Text: "delegated prompt"}},
	})
	require.NoError(t, err)

	send := SendMessagePayload{SessionID: child.ID, Content: "prompt"}
	for _, tc := range []struct {
		name    string
		handle  func(*Client, WSMessage)
		payload any
	}{
		{"send", func(c *Client, m WSMessage) { handleSendMessage(ctx, a, c, m) }, send},
		{"interrupt", func(c *Client, m WSMessage) { handleInterruptAndSend(ctx, a, c, m) }, send},
		{
			"rerun", func(c *Client, m WSMessage) { handleRerunMessage(ctx, a, c, m) },
			RerunMessagePayload{SessionID: child.ID, MessageID: target.ID},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			coord := &startRecordingCoordinator{}
			a.AgentCoordinator = coord
			raw, err := json.Marshal(tc.payload)
			require.NoError(t, err)
			client := newTestClient()
			tc.handle(client, WSMessage{ID: tc.name, Payload: raw})

			require.Empty(t, coord.started)
			select {
			case sent := <-client.SendChan():
				var reply WSMessage
				require.NoError(t, json.Unmarshal(sent, &reply))
				require.Equal(t, EventError, reply.Type)
				require.Equal(t, "cannot continue a child session: "+child.ID, reply.Error)
			default:
				t.Fatal("no refusal reply")
			}
			_, err = a.Messages.Get(ctx, child.ID, target.ID)
			require.NoError(t, err, "the child transcript must stay intact")
		})
	}

	t.Run("top-level still runs", func(t *testing.T) {
		coord := &startRecordingCoordinator{}
		a.AgentCoordinator = coord
		raw, err := json.Marshal(SendMessagePayload{SessionID: parent.ID, Content: "prompt"})
		require.NoError(t, err)
		handleSendMessage(ctx, a, newTestClient(), WSMessage{ID: "top", Payload: raw})
		require.Equal(t, []string{parent.ID}, coord.started)
	})
}

// cancelRecordingCoordinator also records the turns a handler cancels.
type cancelRecordingCoordinator struct {
	startRecordingCoordinator
	cancelled []string
}

func (c *cancelRecordingCoordinator) CancelTurn(sessionID string) {
	c.cancelled = append(c.cancelled, sessionID)
}

// A tree session is truncated in its tree. Fails if handleRerunMessage passes
// a.DB() to batchRerunReconcile (the target is "not found" there).
func TestRerunOfTreeSessionTruncatesInTree(t *testing.T) {
	// No t.Parallel: t.Setenv.
	t.Setenv(treestore.SwitchEnv, "1")
	cwd := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(cwd, "rush.json"), []byte(`{"options":{"store":{"layout":"per_tree"}}}`), 0o600))
	a := newAttachmentsTestApp(t, cwd, t.TempDir())
	ctx := t.Context()
	sess, err := a.Sessions.Create(ctx, "tree")
	require.NoError(t, err)
	require.ErrorIs(t, routed.RequireShared(ctx, a.Sessions, sess.ID), treestore.ErrNotRouted, "precondition: a tree session")
	create := func(role message.MessageRole, text string) message.Message {
		m, createErr := a.Messages.Create(ctx, sess.ID, message.CreateMessageParams{
			Role:  role,
			Parts: []message.ContentPart{message.TextContent{Text: text}},
		})
		require.NoError(t, createErr)
		return m
	}
	kept := create(message.User, "kept")
	target := create(message.User, "prompt")
	create(message.Assistant, "tail")
	coord := &cancelRecordingCoordinator{}
	a.AgentCoordinator = coord
	raw, err := json.Marshal(RerunMessagePayload{SessionID: sess.ID, MessageID: target.ID})
	require.NoError(t, err)
	client := newTestClient()

	handleRerunMessage(ctx, a, client, WSMessage{ID: "rerun", Payload: raw})

	reply := decodeReply(t, client)
	require.Equal(t, EventResponse, reply.Type, reply.Error)
	require.Equal(t, []string{sess.ID}, coord.cancelled)
	require.Equal(t, []string{sess.ID}, coord.started)
	left, err := a.Messages.List(ctx, sess.ID)
	require.NoError(t, err)
	require.Len(t, left, 1)
	require.Equal(t, kept.ID, left[0].ID)
}
