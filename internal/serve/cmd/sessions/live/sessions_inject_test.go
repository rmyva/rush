package sesslive

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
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
			return cliInjectDurableQuestionGuard(ctx, closed, sessionID)
		})
	require.ErrorIs(t, err, batchlife.ErrDurableQuestionStateUnavailable, "unreadable ledger fails closed")
	require.False(t, errors.Is(err, batchlife.ErrDurableQuestionOutstanding))
	require.Equal(t, beforeMessages, messageCount(), "unreadable: no message created")
}
