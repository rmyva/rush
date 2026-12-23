package treee2etest

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/serve/cmd/sessions/sessobs"
	wire "github.com/PHPCraftdream/rush/internal/serve/server/wire"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

type webSocket struct{ conn *websocket.Conn }

// serveWeb starts `rush serve` and connects the web socket the UI uses.
func (f *fixture) serveWeb(t *testing.T) (restAPI, webSocket) {
	t.Helper()
	api := f.serve(t, strings.TrimSpace(f.rush(t, "tokens", "create", "--name", "web", "--scope", "read,run")))
	dialer := websocket.Dialer{HandshakeTimeout: 10 * time.Second, Subprotocols: []string{"rush.v1", "rush.bearer." + api.token}}
	conn, _, err := dialer.Dial("ws"+strings.TrimPrefix(api.base, "http")+"/ws", nil) //nolint:bodyclose // gorilla upgrade responses carry no body
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return api, webSocket{conn}
}

func (s webSocket) send(t *testing.T, command string, payload any) {
	t.Helper()
	raw, err := json.Marshal(payload)
	require.NoError(t, err)
	require.NoError(t, s.conn.WriteJSON(wire.WSMessage{ID: command, Type: command, Payload: raw}))
}

// request sends command and decodes its reply, skipping broadcast events.
func (s webSocket) request(t *testing.T, command string, payload any, want string, into any) {
	t.Helper()
	s.send(t, command, payload)
	require.NoError(t, s.conn.SetReadDeadline(time.Now().Add(30*time.Second)))
	for {
		var reply wire.WSMessage
		require.NoError(t, s.conn.ReadJSON(&reply), command)
		if reply.ID != command {
			continue
		}
		require.Equal(t, want, reply.Type, reply.Error)
		require.NoError(t, json.Unmarshal(reply.Payload, into))
		return
	}
}

// The web list and "delete others" go past a broken tree. Fails if
// handleListSessions or handleDeleteOtherSessions returns the unreadable error.
func TestWebSocketListSkipsUnreadableTree(t *testing.T) {
	f := mixedStore(t)
	_, ws := f.serveWeb(t)

	var listed []struct{ ID string }
	ws.request(t, "list_sessions", map[string]any{}, wire.EventSessionsList, &listed)
	var ids []string
	for _, s := range listed {
		ids = append(ids, s.ID)
	}
	require.ElementsMatch(t, []string{"s", "t", "w"}, ids)

	var deleted wire.DeleteOtherSessionsResult
	ws.request(t, wire.CmdDeleteOtherSessions, wire.DeleteOtherSessionsPayload{KeepID: "s"}, wire.EventResponse, &deleted)
	require.ElementsMatch(t, []string{"t", "w"}, deleted.DeletedIDs)
	require.Empty(t, deleted.FailedIDs)
}

// The web Stop reaches the batch of a tree session. Fails if BatchStopOwners
// stays on the shared store (the root keeps running).
func TestWebSocketStopReachesTreeBatch(t *testing.T) {
	f := newFixture(t)
	dir := t.TempDir()
	started, release := filepath.Join(dir, "started"), filepath.Join(dir, "release")
	// Ends the program even when the stop did not.
	t.Cleanup(func() { _ = os.WriteFile(release, nil, 0o600) })
	f.model.scripts["stop"] = []step{func([]string) toolCall { return batchRun(f.program("held", started, release)) }}
	api, ws := f.serveWeb(t)

	var session, run struct {
		ID string `json:"id"`
	}
	api.call(t, http.MethodPost, "/sessions", `{"title":"stop"}`, &session)
	api.call(t, http.MethodPost, "/sessions/"+session.ID+"/runs", `{"prompt":"CALL-stop"}`, &run)
	require.Eventually(t, func() bool {
		_, err := os.Stat(started)
		return err == nil
	}, 30*time.Second, 100*time.Millisecond)

	ws.send(t, "cancel_agent", wire.CancelAgentPayload{SessionID: session.ID})

	require.Eventually(t, func() bool {
		cancelled := 0
		f.inTree(t, session.ID, func(count func(string) int) {
			cancelled = count(`SELECT COUNT(*) FROM batch_nodes WHERE node_id = root_id AND state = 'cancelled'`)
		})
		return cancelled == 1
	}, 30*time.Second, 200*time.Millisecond)
	f.requireNothingShared(t)
}

// The web panel reads and cancels the wake schedule of a tree session. Fails if
// wakeScheduleStoreFor builds a store over the shared database.
func TestWebSocketCancelsTreeWake(t *testing.T) {
	f := newFixture(t)
	f.killWithWake(t, 3600)
	_, ws := f.serveWeb(t)

	var snap wire.SessionWakeSchedulesPayload
	ws.request(t, "get_session_wake_schedules", map[string]any{"sessionID": "moved"}, wire.EventSessionWakeSchedules, &snap)
	require.Len(t, snap.Schedules, 1)
	require.Equal(t, "active", snap.Schedules[0].State)

	ws.request(t, "cancel_wake_schedule", wire.CancelWakeSchedulePayload{SessionID: "moved", ScheduleID: snap.Schedules[0].ID},
		wire.EventSessionWakeSchedules, &snap)
	require.Len(t, snap.Schedules, 1)
	require.Equal(t, "cancelled", snap.Schedules[0].State)
	f.inTree(t, "moved", func(count func(string) int) { require.Zero(t, count(activeWakes)) })
}

// listStatuses reads the STATUS of every row of `sessions list --json`.
func (f *fixture) listStatuses(t *testing.T) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, line := range strings.Split(strings.TrimSpace(f.rush(t, "sessions", "list", "--json")), "\n") {
		item := decode[struct {
			ID     string `json:"id"`
			Status string `json:"status"`
		}](t, line)
		out[item.ID] = item.Status
	}
	return out
}

// The observer sees the open wake of a tree session. Fails if sessobs.Open does
// not route the wake-schedule store: the killed run then reads "crashed".
func TestSessionsListSeesWakeOfTreeSession(t *testing.T) {
	f := newFixture(t)
	f.killWithWake(t, 3600)

	status := f.listStatuses(t)["moved"]
	require.True(t, strings.HasPrefix(status, "running"), "status %q", status)
}

// A finished tree session reads "done", and a broken tree asked for together
// with others marks only itself. Fails if sessionEndReasons reads shared only,
// or SessionActivityBatch reads the facts of all ids instead of the readable ones.
func TestActivityBatchSkipsUnreadableTree(t *testing.T) {
	f := mixedStore(t)
	statuses := f.listStatuses(t)
	require.Equal(t, "done", statuses["s"])
	require.Equal(t, "done", statuses["t"])

	t.Setenv(treestore.SwitchEnv, "1")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	obs, err := sessobs.Open(ctx, f.data)
	require.NoError(t, err)
	defer func() { require.NoError(t, obs.Close()) }()
	batch, err := obs.App.SessionActivityBatch(ctx, []string{"s", "t", "gone"})
	require.NoError(t, err)

	for _, id := range []string{"s", "t"} {
		require.Empty(t, batch.ByID[id].Facts.Unreadable, id)
		require.NotEmpty(t, batch.ByID[id].Facts.EndedReason, id)
	}
	require.Equal(t, []string{"the session's tree database"}, batch.ByID["gone"].Facts.Unreadable)
}

// A deadline of await_tasks in a tree session is a wake schedule of the tree; it
// fires in the waiting run. Takes the 60s minimum. Fails if await_tasks refuses
// max_wait_seconds in a tree session, or ClaimDue skips the trees.
func TestAwaitTasksDeadlineFiresInTreeSession(t *testing.T) {
	const elapsed = "await_tasks max_wait elapsed"
	f := newFixture(t)
	dir := t.TempDir()
	release := filepath.Join(dir, "release")
	free := func() { _ = os.WriteFile(release, nil, 0o600) }
	t.Cleanup(free)
	f.model.scripts["late"] = []step{
		func([]string) toolCall {
			return batchRun(f.program("outlast", filepath.Join(dir, "started"), release))
		},
		func([]string) toolCall {
			return toolCall{"await_tasks", map[string]any{"until": "all", "max_wait_seconds": 60}}
		},
	}
	// The job ends only once the model has seen the deadline.
	f.model.hold = func(users string) bool {
		if strings.Contains(users, elapsed) {
			free()
		}
		return false
	}

	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	cmd, stdout, stderr := f.command(t, ctx, "run", "--role", "smart", "--json", "--session", "t", "--timeout", "150s", "CALL-late")
	require.NoError(t, cmd.Run(), "stdout: %s\nstderr: %s", stdout, stderr)

	f.inTree(t, "t", func(count func(string) int) {
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM wake_schedules WHERE state = 'done'`))
		require.Equal(t, 1, count(wakeNotices+` AND delivery = 'done'`))
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM messages WHERE role = 'user' AND parts LIKE '%`+elapsed+`%'`))
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM messages WHERE role = 'tool' AND parts LIKE '%Sleeping (all)%'`))
	})
	require.Empty(t, f.wakePointers(t))
	f.requireNothingShared(t)
}

// Rerun cuts the history and the batch delivery of a tree session in its tree
// and answers again. Fails if handleRerunMessage passes a.DB() to
// batchRerunReconcile (the reply is an error).
func TestWebSocketRerunsTreeSession(t *testing.T) {
	const orphaned = `SELECT COUNT(*) FROM batch_nodes WHERE delivery = 'done' AND notice_message_id NOT IN (SELECT id FROM messages)`
	f := newFixture(t)
	f.model.scripts["wait"] = []step{
		func([]string) toolCall { return batchRun(f.program("one", "sleep")) },
		func([]string) toolCall { return toolCall{"await_tasks", map[string]any{"until": "all"}} },
	}
	f.run(t, "t", "CALL-plain FIRST-TEXT")
	f.run(t, "t", "CALL-wait SECOND-TEXT")
	f.run(t, "t", "CALL-plain THIRD-TEXT")
	f.inTree(t, "t", func(count func(string) int) {
		require.Positive(t, count(`SELECT COUNT(*) FROM batch_nodes WHERE delivery = 'done'`))
	})
	target := f.treeText(t, "t", `SELECT id FROM messages WHERE role = 'user' AND parts LIKE '%SECOND-TEXT%'`)
	// The replacement turn answers without launching the batch again.
	f.model.mu.Lock()
	delete(f.model.scripts, "wait")
	f.model.mu.Unlock()
	_, ws := f.serveWeb(t)

	var reply struct {
		Status string `json:"status"`
	}
	ws.request(t, wire.CmdRerunMessage, wire.RerunMessagePayload{SessionID: "t", MessageID: target}, wire.EventResponse, &reply)

	f.inTree(t, "t", func(count func(string) int) {
		require.Zero(t, count(`SELECT COUNT(*) FROM messages WHERE id = '`+target+`'`))
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM messages WHERE role = 'user' AND parts LIKE '%FIRST-TEXT%'`))
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM messages WHERE role = 'user' AND parts LIKE '%SECOND-TEXT%'`))
		require.Zero(t, count(`SELECT COUNT(*) FROM messages WHERE parts LIKE '%THIRD-TEXT%'`))
		require.Zero(t, count(orphaned))
	})
	f.requireNothingShared(t)
}
