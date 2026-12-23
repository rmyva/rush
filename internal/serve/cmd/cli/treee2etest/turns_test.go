package treee2etest

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/stretchr/testify/require"
)

// The answer a killed run left unfinished in its tree is closed by the next run
// of any session. Fails if Create skips underTurnPointer.
func TestInterruptedTurnOfTreeSessionIsRecovered(t *testing.T) {
	f := newFixture(t)
	held, release := make(chan struct{}, 1), make(chan struct{})
	f.model.hold = func(users string) bool {
		if !strings.Contains(users, "CALL-first") {
			return false
		}
		select {
		case held <- struct{}{}:
		default:
		}
		<-release
		return true
	}

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	cmd, stdout, stderr := f.command(t, ctx, "run", "--role", "smart", "--json", "--session", "moved", "--timeout", "60s", "CALL-first")
	require.NoError(t, cmd.Start())
	exited := make(chan struct{})
	go func() { _ = cmd.Wait(); close(exited) }()
	// Runs before the server's Close, which waits for held requests.
	t.Cleanup(func() {
		close(release)
		_ = cmd.Process.Kill()
		<-exited
		time.Sleep(500 * time.Millisecond)
	})
	select {
	case <-held:
	case <-exited:
		t.Fatalf("run exited before the request: %s\n%s", stdout, stderr)
	case <-time.After(30 * time.Second):
		t.Fatal("no request")
	}
	require.NoError(t, cmd.Process.Kill())
	<-exited

	const unfinished = `SELECT COUNT(*) FROM messages WHERE role = 'assistant' AND finished_at IS NULL`
	const restarted = `SELECT COUNT(*) FROM messages WHERE role = 'assistant' AND finished_at IS NOT NULL AND parts LIKE '%Process restarted%'`
	f.inTree(t, "moved", func(count func(string) int) {
		require.Equal(t, 1, count(unfinished))
	})
	require.Equal(t, []string{"moved"}, f.turnPointers(t))

	// Outlives the orphan age of the recovery sweep (30s).
	time.Sleep(32 * time.Second)
	f.run(t, "other", "hi")

	f.inTree(t, "moved", func(count func(string) int) {
		require.Zero(t, count(unfinished))
		require.Equal(t, 1, count(restarted))
	})
	// A finished turn keeps its pointer until the next sweep.
	require.Equal(t, []string{"other"}, f.turnPointers(t))
	f.run(t, "third", "hi")
	require.Equal(t, []string{"third"}, f.turnPointers(t))
	f.requireNothingShared(t)
}

func (f *fixture) turnPointers(t *testing.T) []string {
	t.Helper()
	ctx := context.Background()
	store, err := treestore.New(ctx, f.data, 1)
	require.NoError(t, err)
	defer func() { require.NoError(t, store.Close()) }()
	trees, err := store.WorkTrees(ctx, treestore.WorkTurn)
	require.NoError(t, err)
	return trees
}

// What no run reaches without a kill: a child session, and the pointer around
// each step of the sweep.
func TestTurnPointerOfTreeSession(t *testing.T) {
	t.Setenv(treestore.SwitchEnv, "1")
	ctx := context.Background()
	dataDir := t.TempDir()
	conn, err := db.Connect(ctx, dataDir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(conn)) })
	tree := treestore.OpenForLayout(ctx, dataDir, "per_tree")
	require.NotNil(t, tree)
	t.Cleanup(func() { require.NoError(t, tree.Close()) })
	messages := message.Routed(message.NewService(db.New(conn)), tree, conn, conn)

	require.NoError(t, tree.ReserveTreeRoot(ctx, "root"))
	require.NoError(t, tree.AddChild(ctx, "child", "root"))
	conns, release, err := tree.Lease(ctx, "root")
	require.NoError(t, err)
	inTree := coresession.NewService(db.New(conns.Write), conns.Write)
	_, err = inTree.CreateWithID(ctx, "root", "root")
	require.NoError(t, err)
	_, err = inTree.CreateTaskSession(ctx, "child", "root", "child")
	require.NoError(t, err)
	release()

	pointers := func() []string {
		t.Helper()
		trees, err := tree.WorkTrees(ctx, treestore.WorkTurn)
		require.NoError(t, err)
		return trees
	}
	create := func(session string, role message.MessageRole) message.Message {
		t.Helper()
		created, err := messages.Create(ctx, session, message.CreateMessageParams{Role: role})
		require.NoError(t, err)
		return created
	}

	// Fails if underTurnPointer points for every role.
	create("child", message.User)
	require.Empty(t, pointers())

	answer := create("child", message.Assistant)
	require.Equal(t, []string{"root"}, pointers())

	// Fails if the candidate list reads the shared store only.
	found, err := messages.ListCandidateInterruptedAssistantSessions(ctx)
	require.NoError(t, err)
	require.Equal(t, []message.InterruptedAssistantCandidate{
		{SessionID: "child", MessageID: answer.ID, ParentSessionID: "root"},
	}, found)
	// Fails if a tree with candidates is settled.
	require.Equal(t, []string{"root"}, pointers())

	// Fails if the stamp is refused or written to the shared store.
	answer.AddFinish(message.FinishReasonError, "Process restarted", "")
	applied, err := messages.StampInterruptedAssistantIfStillLast(ctx, "child", answer)
	require.NoError(t, err)
	require.True(t, applied)
	// Fails if the stamp does not settle the pointer.
	require.Empty(t, pointers())

	finished := create("root", message.Assistant)
	finished.AddFinish(message.FinishReasonEndTurn, "", "")
	require.NoError(t, messages.Update(ctx, finished))
	require.Equal(t, []string{"root"}, pointers())
	// Fails if the list keeps the pointer of a tree without candidates.
	found, err = messages.ListCandidateInterruptedAssistantSessions(ctx)
	require.NoError(t, err)
	require.Empty(t, found)
	require.Empty(t, pointers())
}

// The first tree that holds data shuts older builds out. Fails if reserveTree
// drops the FenceTreelessBuilds call.
func TestFirstTreeShutsOutOlderBuilds(t *testing.T) {
	f := newFixture(t)
	f.run(t, "moved", "FIRST-TEXT")
	f.requireFenced(t)
}

// The single layout without trees writes no marker. Fails if the tree fence is
// written when the database is opened or migrated.
func TestSingleLayoutKeepsOlderBuilds(t *testing.T) {
	f := newFixture(t)
	path := filepath.Join(f.cwd, "rush.json")
	config, err := os.ReadFile(path)
	require.NoError(t, err)
	single := strings.Replace(string(config), `"layout":"per_tree"`, `"layout":"single"`, 1)
	require.NotEqual(t, string(config), single)
	require.NoError(t, os.WriteFile(path, []byte(single), 0o600))

	f.run(t, "plain", "FIRST-TEXT")
	f.rush(t, "sessions", "list")

	conn, err := db.Connect(t.Context(), f.data)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.ReleaseConn(conn)) }()
	require.Zero(t, counter(t, conn)(`SELECT COUNT(*) FROM goose_db_version WHERE version_id IN (99999999999998, 99999999999999)`))
}
