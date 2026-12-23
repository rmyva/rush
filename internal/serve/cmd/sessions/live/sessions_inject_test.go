package sesslive

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchlife"
	"github.com/PHPCraftdream/rush/internal/kit/sys/procinfo"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdtest"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	sessionfacts "github.com/PHPCraftdream/rush/internal/session/state/sessionfacts"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

func TestSessionsInject_Success(t *testing.T) {
	t.Parallel()

	conn, q := cmdtest.NewTestDB(t)
	s := coresession.NewService(q, conn)
	m := message.NewService(q)

	sess, err := s.Create(context.Background(), "inject target")
	require.NoError(t, err)

	gotSess, msg, err := doInject(context.Background(), s, m, sess.ID, "hello from CLI", false)
	require.NoError(t, err)
	require.Equal(t, sess.ID, gotSess.ID)

	// Message created as a normal user message.
	msgs, err := m.List(context.Background(), sess.ID)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.Equal(t, message.User, msgs[0].Role)
	require.Equal(t, msg.ID, msgs[0].ID)
	require.Equal(t, "hello from CLI", msgs[0].Content().Text)
	require.Equal(t, message.OriginCLI, msgs[0].Origin)

	// pending_injects row created with the right message_id, not interrupt.
	injects, hasInterrupt, err := s.DrainPendingInjects(context.Background(), sess.ID)
	require.NoError(t, err)
	require.False(t, hasInterrupt)
	require.Len(t, injects, 1)
	require.Equal(t, msg.ID, injects[0].MessageID)
	require.Equal(t, sess.ID, injects[0].SessionID)
	require.False(t, injects[0].Interrupt)
	require.Equal(t, "hello from CLI", injects[0].Content)
}

func TestSessionsInject_NoMessageOrFile(t *testing.T) {
	t.Parallel()
	_, err := resolveInjectText("", "")
	require.Error(t, err)
	require.Contains(t, err.Error(), "exactly one")
}

func TestSessionsInject_BothMessageAndFile(t *testing.T) {
	t.Parallel()
	_, err := resolveInjectText("text", "some/file.md")
	require.Error(t, err)
	require.Contains(t, err.Error(), "exactly one")
}

func TestSessionsInject_FileRead(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, "msg.md")
	require.NoError(t, os.WriteFile(path, []byte("from a file\n"), 0o644))

	text, err := resolveInjectText("", path)
	require.NoError(t, err)
	require.Equal(t, "from a file\n", text)
}

func TestSessionsInject_SessionNotFound(t *testing.T) {
	t.Parallel()

	conn, q := cmdtest.NewTestDB(t)
	s := coresession.NewService(q, conn)
	m := message.NewService(q)

	_, _, err := doInject(context.Background(), s, m, "does-not-exist", "hi", false)
	require.Error(t, err)
	require.Contains(t, err.Error(), "session not found")
}

func TestSessionsInject_InterruptFlag(t *testing.T) {
	t.Parallel()

	conn, q := cmdtest.NewTestDB(t)
	s := coresession.NewService(q, conn)
	m := message.NewService(q)

	sess, err := s.Create(context.Background(), "interrupt target")
	require.NoError(t, err)

	_, msg, err := doInject(context.Background(), s, m, sess.ID, "stop now", true)
	require.NoError(t, err)

	// Interrupt rows are NOT drained by DrainPendingInjects; it only reports
	// their presence. Verify the flag round-tripped via a raw query.
	var interrupt int
	var messageID string
	row := conn.QueryRowContext(context.Background(),
		`SELECT interrupt, message_id FROM pending_injects WHERE session_id = ?`, sess.ID)
	require.NoError(t, row.Scan(&interrupt, &messageID))
	require.Equal(t, 1, interrupt)
	require.Equal(t, msg.ID, messageID)

	// DrainPendingInjects reports the pending interrupt but returns no rows.
	drained, hasInterrupt, err := s.DrainPendingInjects(context.Background(), sess.ID)
	require.NoError(t, err)
	require.True(t, hasInterrupt)
	require.Empty(t, drained)
}

// The lock half of inject's "running" is the classifier's LockFact enum
// (D10), so these tests pin the enum, not an mtime rule: a readable empty
// record IS a release (fresh mtime or not), an alive recorded PID is held
// whatever the mtime, and a dead recorded PID is dead.
func TestSessionLockFact_FreshEmptyRecordIsReleased(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()
	locksDir := filepath.Join(dataDir, "locks")
	require.NoError(t, os.MkdirAll(locksDir, 0o755))

	lockPath := filepath.Join(locksDir, "session-running.lock")
	require.NoError(t, os.WriteFile(lockPath, []byte(""), 0o644))

	require.Equal(t, session.LockReleased, sessionfacts.InspectSessionLockFact(dataDir, "running").Kind,
		"D10: a readable empty record is a clean release, not a live holder")
}

func TestSessionLockFact_LivePIDIsHeld(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns a real child process; skipped in -short")
	}

	dataDir := t.TempDir()
	holder := spawnKillTestLockHolder(t, dataDir, "inject-stale-live", false)
	defer holder.stop(t)

	lockPath := filepath.Join(dataDir, "locks", "session-inject-stale-live.lock")
	staleTime := time.Now().Add(-time.Hour)
	require.NoError(t, os.Chtimes(lockPath, staleTime, staleTime),
		"back-dating mtime: the enum must not depend on it")

	require.True(t, procinfo.IsProcessAlive(holder.pid), "helper process must still be alive for this test to be meaningful")

	require.Equal(t, session.LockHeld, sessionfacts.InspectSessionLockFact(dataDir, "inject-stale-live").Kind,
		"an alive recorded PID is held, whatever the mtime")
}

func TestSessionLockFact_DeadPIDIsDead(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()
	locksDir := filepath.Join(dataDir, "locks")
	require.NoError(t, os.MkdirAll(locksDir, 0o755))

	lockPath := filepath.Join(locksDir, "session-inject-stale-dead.lock")
	// PID 0x7FFFFFFE is virtually guaranteed not to be a running process
	// (same sentinel internal/session/lock_test.go uses).
	require.NoError(t, os.WriteFile(lockPath, []byte("2147483646\n"), 0o644))
	cmdtest.BackDateLock(t, lockPath)

	require.Equal(t, session.LockDead, sessionfacts.InspectSessionLockFact(dataDir, "inject-stale-dead").Kind)
}

// TestSessionsInjectDurableQuestionGuard: CLI `sessions inject` consults the
// shared durable-ledger guard BEFORE persisting any user message or pending
// inject: W and answered-unconsumed refuse with zero side effects, consumed
// allows the legacy path, and an unreadable ledger fails closed.
// Revert: remove the guard call from doInject/RunE -> the W and A side-effect assertions fail.
func TestSessionsInjectDurableQuestionGuard(t *testing.T) {
	ctx := context.Background()
	a, dataDir := newLiveTestEnv(t)
	owner, err := a.Sessions.CreateWithID(ctx, "inject-durable-owner", "owner")
	require.NoError(t, err)
	child, err := a.Sessions.CreateTaskSession(ctx, "call-inject-durable", owner.ID, "child")
	require.NoError(t, err)

	host, store := cmdtest.BatchSeedHost(t, a)
	const token int64 = 7
	res, err := store.Reserve(ctx, session.BatchReservation{
		Owner: owner.ID, Host: host, RunnerID: "inject-durable-runner",
		ToolCallID: "call-inject-durable", InputHash: "hash-inject-durable", Sequence: 1,
		Root: session.BatchReservationNode{Values: db.ReserveBatchNodeParams{
			Kind: "batch", Mode: sql.NullString{String: "parallel", Valid: true},
			State: "running", ControlState: "none", Token: token,
		}, Children: []session.BatchReservationNode{{Values: db.ReserveBatchNodeParams{
			Kind: "task", TaskKind: sql.NullString{String: "agent", Valid: true},
			ChildSessionID: sql.NullString{String: child.ID, Valid: true},
			State:          "running", ControlState: "none", Token: token,
		}}}},
	})
	require.NoError(t, err)
	askMsg, err := a.Messages.Create(ctx, child.ID, message.CreateMessageParams{
		Role:  message.Assistant,
		Parts: []message.ContentPart{message.ToolCall{ID: "call-q", Name: "ask_question", Input: "{}", Finished: true}},
	})
	require.NoError(t, err)
	published, err := resume.Publish(ctx, a.DB(), resume.Ask{
		RootID: res.Snapshot.Root.RootID, NodeID: res.Snapshot.Nodes[1].NodeID,
		OwnerSessionID: owner.ID, Token: token, AttemptOrdinal: 1,
		ChildSessionID: child.ID, AssistantMessageID: askMsg.ID, ToolCallID: "call-q",
		CallPosition: 0, QuestionText: "Which port?", RouteRevision: 1,
		RoutePrincipalKind: "human", RoutePrincipalID: "answerer", RouteReason: "initial",
		CreatedAt: time.Now().Unix(),
	})
	require.NoError(t, err)
	ref := published.Ref
	a.Shutdown()
	conn, err := cmdtest.DBConnectForTest(t, dataDir)
	require.NoError(t, err)
	messages := message.NewService(db.New(conn))
	sessions := coresession.NewService(db.New(conn), conn)

	runInjectErr := func() error {
		cmd := NewSessionsInjectCmd()
		ensureSessionsLiveRootFlags(cmd, dataDir)
		if f := cmd.Flags().Lookup("cwd"); f == nil {
			cmd.Flags().StringP("cwd", "c", "", "")
		}
		require.NoError(t, cmd.Flags().Set("cwd", ""))
		require.NoError(t, cmd.Flags().Set("message", "generic answer"))
		require.NoError(t, cmd.Flags().Set("file", ""))
		require.NoError(t, cmd.Flags().Set("interrupt", "false"))
		require.NoError(t, cmd.Flags().Set("json", "false"))
		cmd.SetContext(ctx)
		var runErr error
		_, _ = cmdtest.CaptureStdoutAndStderr(t, func() { runErr = cmd.RunE(cmd, []string{child.ID}) })
		return runErr
	}
	messageCount := func() int {
		var n int
		require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM messages WHERE session_id = ?`, child.ID).Scan(&n))
		return n
	}
	pendingCount := func() int {
		var n int
		require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM pending_injects WHERE session_id = ?`, child.ID).Scan(&n))
		return n
	}

	require.ErrorIs(t, runInjectErr(), batchlife.ErrDurableQuestionOutstanding, "W: generic CLI inject is refused")
	require.Zero(t, pendingCount(), "W: no pending inject row created")
	require.Equal(t, 1, messageCount(), "W: only the original assistant ask message exists")

	_, err = resume.Accept(ctx, conn, resume.AnswerInput{
		Ref: ref, Text: "8080", ActorSessionID: "answerer", ActorKind: "human",
		RouteRevision: 1, AcceptedRevision: 1, AcceptedAt: time.Now().Unix(),
	})
	require.NoError(t, err)
	require.ErrorIs(t, runInjectErr(), batchlife.ErrDurableQuestionOutstanding, "A: answered-unconsumed still refuses")
	require.Zero(t, pendingCount(), "A: no pending inject row created")
	require.Equal(t, 1, messageCount(), "A: no user message created")

	toolMsg, err := messages.Create(ctx, child.ID, message.CreateMessageParams{
		Role:  message.Tool,
		Parts: []message.ContentPart{message.ToolResult{ToolCallID: "call-q", Name: "ask_question", Content: "8080"}},
	})
	require.NoError(t, err)
	_, err = resume.Consume(ctx, conn, ref, toolMsg.ID, 5)
	require.NoError(t, err)
	require.NoError(t, runInjectErr(), "consumed: allowed: consumption clears the durable block")
	require.Equal(t, 1, pendingCount(), "consumed: legacy pending inject row created")
	require.Equal(t, 3, messageCount(), "consumed: user message created beside ask and tool result")

	closed, err := sql.Open("sqlite", ":memory:")
	require.NoError(t, err)
	require.NoError(t, closed.Close())
	beforeMessages := messageCount()
	_, _, err = doInject(ctx, sessions, messages, child.ID, "unreadable", false,
		func(ctx context.Context, sessionID string) error {
			return cliInjectDurableQuestionGuard(ctx, closed, nil, sessionID)
		})
	require.ErrorIs(t, err, batchlife.ErrDurableQuestionStateUnavailable, "unreadable ledger fails closed")
	require.False(t, errors.Is(err, batchlife.ErrDurableQuestionOutstanding))
	require.Equal(t, beforeMessages, messageCount(), "unreadable: no message created")
}

// ---- --status delivery status (RUSH-MINOR feature B) ----

func TestSessionsInjectStatusPendingThenDelivered(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	conn, q := cmdtest.NewTestDB(t)
	s := coresession.NewService(q, conn)
	m := message.NewService(q)

	sess, err := s.Create(ctx, "status target")
	require.NoError(t, err)

	_, inj, err := doInject(ctx, s, m, sess.ID, "first", false)
	require.NoError(t, err)

	msgs, err := m.List(ctx, sess.ID)
	require.NoError(t, err)
	status, assistantID, turn := injectDeliveryStatus(msgs, inj.ID)
	require.Equal(t, "pending", status)
	require.Empty(t, assistantID)
	require.Zero(t, turn)

	asst, err := m.Create(ctx, sess.ID, message.CreateMessageParams{
		Role:  message.Assistant,
		Parts: []message.ContentPart{message.TextContent{Text: "ok"}},
	})
	require.NoError(t, err)

	msgs, err = m.List(ctx, sess.ID)
	require.NoError(t, err)
	status, assistantID, turn = injectDeliveryStatus(msgs, inj.ID)
	require.Equal(t, "delivered", status)
	require.Equal(t, asst.ID, assistantID)
	require.Equal(t, 1, turn)
}

func TestSessionsInjectStatusSecondInjectStaysPending(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	conn, q := cmdtest.NewTestDB(t)
	s := coresession.NewService(q, conn)
	m := message.NewService(q)

	sess, err := s.Create(ctx, "status two injects")
	require.NoError(t, err)

	_, inj1, err := doInject(ctx, s, m, sess.ID, "one", false)
	require.NoError(t, err)
	asst1, err := m.Create(ctx, sess.ID, message.CreateMessageParams{
		Role:  message.Assistant,
		Parts: []message.ContentPart{message.TextContent{Text: "a1"}},
	})
	require.NoError(t, err)
	_, inj2, err := doInject(ctx, s, m, sess.ID, "two", false)
	require.NoError(t, err)

	msgs, err := m.List(ctx, sess.ID)
	require.NoError(t, err)
	status, assistantID, turn := injectDeliveryStatus(msgs, inj1.ID)
	require.Equal(t, "delivered", status)
	require.Equal(t, asst1.ID, assistantID)
	require.Equal(t, 1, turn)
	status, assistantID, turn = injectDeliveryStatus(msgs, inj2.ID)
	require.Equal(t, "pending", status)
	require.Empty(t, assistantID)
	require.Zero(t, turn)

	asst2, err := m.Create(ctx, sess.ID, message.CreateMessageParams{
		Role:  message.Assistant,
		Parts: []message.ContentPart{message.TextContent{Text: "a2"}},
	})
	require.NoError(t, err)

	msgs, err = m.List(ctx, sess.ID)
	require.NoError(t, err)
	status, assistantID, turn = injectDeliveryStatus(msgs, inj2.ID)
	require.Equal(t, "delivered", status)
	require.Equal(t, asst2.ID, assistantID)
	require.Equal(t, 2, turn)
	// #1 still reports the FIRST assistant after it, not the newest.
	status, assistantID, turn = injectDeliveryStatus(msgs, inj1.ID)
	require.Equal(t, "delivered", status)
	require.Equal(t, asst1.ID, assistantID)
	require.Equal(t, 1, turn)
}

func TestSessionsInjectStatusUnknown(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	conn, q := cmdtest.NewTestDB(t)
	s := coresession.NewService(q, conn)
	m := message.NewService(q)

	here, err := s.Create(ctx, "status unknown here")
	require.NoError(t, err)
	other, err := s.Create(ctx, "status unknown other")
	require.NoError(t, err)

	_, foreign, err := doInject(ctx, s, m, other.ID, "elsewhere", false)
	require.NoError(t, err)
	asstHere, err := m.Create(ctx, here.ID, message.CreateMessageParams{
		Role:  message.Assistant,
		Parts: []message.ContentPart{message.TextContent{Text: "hi"}},
	})
	require.NoError(t, err)

	msgs, err := m.List(ctx, here.ID)
	require.NoError(t, err)

	status, _, _ := injectDeliveryStatus(msgs, foreign.ID)
	require.Equal(t, "unknown", status, "a message of another session is unknown here")

	status, _, _ = injectDeliveryStatus(msgs, "9b2f0e11-2233-4455-8667-8899aabbccdd")
	require.Equal(t, "unknown", status, "a random uuid that does not exist is unknown")

	status, _, _ = injectDeliveryStatus(msgs, asstHere.ID)
	require.Equal(t, "unknown", status, "an assistant row's own id is unknown")
}

// TestSessionsInjectStatusOrderNotIDs pins that status follows List's
// (created_at, rowid) slice order, never lexicographic id order. This
// deterministically kills an implementation that compares ids instead of
// slice order: the assistant row gets the lexicographically tiny id and the
// injected user row the huge one, so id ordering would flip the verdict.
func TestSessionsInjectStatusOrderNotIDs(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	conn, q := cmdtest.NewTestDB(t)
	s := coresession.NewService(q, conn)
	m := message.NewService(q)

	sess, err := s.Create(ctx, "status order not ids")
	require.NoError(t, err)

	_, inj, err := doInject(ctx, s, m, sess.ID, "injected", false)
	require.NoError(t, err)
	asst, err := m.Create(ctx, sess.ID, message.CreateMessageParams{
		Role:  message.Assistant,
		Parts: []message.ContentPart{message.TextContent{Text: "ok"}},
	})
	require.NoError(t, err)

	_, err = conn.ExecContext(ctx,
		`UPDATE messages SET id = '00000000-0000-0000-0000-000000000001' WHERE id = ?`, asst.ID)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx,
		`UPDATE messages SET id = 'ffffffff-ffff-ffff-ffff-ffffffffffff' WHERE id = ?`, inj.ID)
	require.NoError(t, err)

	msgs, err := m.List(ctx, sess.ID)
	require.NoError(t, err)
	status, assistantID, turn := injectDeliveryStatus(msgs, "ffffffff-ffff-ffff-ffff-ffffffffffff")
	require.Equal(t, "delivered", status)
	require.Equal(t, "00000000-0000-0000-0000-000000000001", assistantID)
	require.Equal(t, 1, turn)
}

func TestSessionsInjectStatusCLI(t *testing.T) {
	ctx := context.Background()
	a, dataDir := newLiveTestEnv(t)

	sess, err := a.Sessions.Create(ctx, "status cli target")
	require.NoError(t, err)
	_, inj, err := doInject(ctx, a.Sessions, a.Messages, sess.ID, "hi", false)
	require.NoError(t, err)

	// Free the app (and its MCP owner) so RunE's own SetupApp can run, as the
	// durable-question guard test does; later DB access goes through a fresh
	// test connection.
	a.Shutdown()
	conn, err := cmdtest.DBConnectForTest(t, dataDir)
	require.NoError(t, err)
	messages := message.NewService(db.New(conn))

	runStatus := func(args []string, setFlags func(t *testing.T, cmd *cobra.Command)) (string, error) {
		cmd := NewSessionsInjectCmd()
		ensureSessionsLiveRootFlags(cmd, dataDir)
		if f := cmd.Flags().Lookup("cwd"); f == nil {
			cmd.Flags().StringP("cwd", "c", "", "")
		}
		require.NoError(t, cmd.Flags().Set("cwd", ""))
		var buf bytes.Buffer
		cmd.SetContext(ctx)
		cmd.SetOut(&buf)
		cmd.SetErr(&buf)
		setFlags(t, cmd)
		err := cmd.RunE(cmd, args)
		return buf.String(), err
	}

	// JSON, --session flag form, pending.
	out, err := runStatus(nil, func(t *testing.T, cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("status", inj.ID))
		require.NoError(t, cmd.Flags().Set("session", sess.ID))
		require.NoError(t, cmd.Flags().Set("json", "true"))
	})
	require.NoError(t, err)
	var res injectStatusResult
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(out)), &res))
	require.Equal(t, "pending", res.Status)
	require.Equal(t, sess.ID, res.SessionID)
	require.Equal(t, inj.ID, res.MessageID)
	require.Empty(t, res.AssistantMessage)
	require.Zero(t, res.Turn)

	// A provider step starts: delivered with the assistant id and turn.
	asst, err := messages.Create(ctx, sess.ID, message.CreateMessageParams{
		Role:  message.Assistant,
		Parts: []message.ContentPart{message.TextContent{Text: "done"}},
	})
	require.NoError(t, err)

	out, err = runStatus(nil, func(t *testing.T, cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("status", inj.ID))
		require.NoError(t, cmd.Flags().Set("session", sess.ID))
		require.NoError(t, cmd.Flags().Set("json", "true"))
	})
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(out)), &res))
	require.Equal(t, "delivered", res.Status)
	require.Equal(t, asst.ID, res.AssistantMessage)
	require.Equal(t, 1, res.Turn)

	// Positional session form, text output.
	out, err = runStatus([]string{sess.ID}, func(t *testing.T, cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("status", inj.ID))
		require.NoError(t, cmd.Flags().Set("session", ""))
		require.NoError(t, cmd.Flags().Set("json", "false"))
	})
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(strings.TrimSpace(out), "delivered:"), "text line: %q", out)
	require.Contains(t, out, asst.ID)

	// --status combined with -m errors.
	_, err = runStatus(nil, func(t *testing.T, cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("status", inj.ID))
		require.NoError(t, cmd.Flags().Set("session", sess.ID))
		require.NoError(t, cmd.Flags().Set("message", "x"))
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "--status cannot be combined")

	// ...and so are --interrupt and --file, each on its own.
	for name, set := range map[string]func(t *testing.T, cmd *cobra.Command){
		"interrupt": func(t *testing.T, cmd *cobra.Command) {
			require.NoError(t, cmd.Flags().Set("interrupt", "true"))
		},
		"file": func(t *testing.T, cmd *cobra.Command) {
			require.NoError(t, cmd.Flags().Set("file", "note.txt"))
		},
	} {
		_, err = runStatus(nil, func(t *testing.T, cmd *cobra.Command) {
			require.NoError(t, cmd.Flags().Set("status", inj.ID))
			require.NoError(t, cmd.Flags().Set("session", sess.ID))
			set(t, cmd)
		})
		require.ErrorContains(t, err, "--status cannot be combined", name)
	}

	// --status with no session at all errors.
	_, err = runStatus(nil, func(t *testing.T, cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("status", inj.ID))
		require.NoError(t, cmd.Flags().Set("session", ""))
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "--status")

	// Positional session plus a different --session errors.
	_, err = runStatus([]string{sess.ID}, func(t *testing.T, cmd *cobra.Command) {
		require.NoError(t, cmd.Flags().Set("status", inj.ID))
		require.NoError(t, cmd.Flags().Set("session", "other-session"))
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "both positionally")
}

func TestSessionsInjectStatusHelp(t *testing.T) {
	cmd := NewSessionsInjectCmd()
	require.NotNil(t, cmd.Long)
	for _, want := range []string{"--status", "pending", "delivered", "unknown", "--session"} {
		require.Contains(t, cmd.Long, want)
	}
	require.True(t,
		strings.Contains(cmd.Long, "NOT prove") || strings.Contains(cmd.Long, "does not prove"),
		"help must say delivered does not prove the model acted on it")
}

// TestSessionsInjectStatusOnlyAssistantRowDelivers pins that a later USER row
// is not a provider step: two injects with no assistant row between them both
// stay pending. Revert-check: counting any later row as delivery makes the
// first of two back-to-back injects report delivered.
func TestSessionsInjectStatusOnlyAssistantRowDelivers(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	conn, q := cmdtest.NewTestDB(t)
	s := coresession.NewService(q, conn)
	m := message.NewService(q)

	sess, err := s.Create(ctx, "status back to back")
	require.NoError(t, err)
	_, inj1, err := doInject(ctx, s, m, sess.ID, "one", false)
	require.NoError(t, err)
	_, inj2, err := doInject(ctx, s, m, sess.ID, "two", false)
	require.NoError(t, err)

	msgs, err := m.List(ctx, sess.ID)
	require.NoError(t, err)
	for _, id := range []string{inj1.ID, inj2.ID} {
		status, assistantID, turn := injectDeliveryStatus(msgs, id)
		require.Equal(t, "pending", status, id)
		require.Empty(t, assistantID)
		require.Zero(t, turn)
	}
}

// TestSessionsInjectStatusArgsRule pins the positional-argument rule: the
// inject path needs exactly one session, --status accepts zero or one (the
// session may come from --session). Revert-check: keeping ExactArgs(1) for
// --status makes the zero-positional form fail argument validation.
func TestSessionsInjectStatusArgsRule(t *testing.T) {
	cmd := NewSessionsInjectCmd()
	require.Error(t, cmd.Args(cmd, nil), "inject needs the session")
	require.NoError(t, cmd.Args(cmd, []string{"s1"}))
	require.NoError(t, cmd.Flags().Set("status", "m1"))
	require.NoError(t, cmd.Args(cmd, nil), "--status may take the session from --session")
	require.NoError(t, cmd.Args(cmd, []string{"s1"}))
	require.Error(t, cmd.Args(cmd, []string{"s1", "s2"}), "never more than one session")
}
