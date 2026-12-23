package appbatch

import (
	"context"
	"database/sql"
	"testing"

	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/session/service/routed"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/stretchr/testify/require"
)

// Question upkeep reaches tree databases: a question left open on a settled node
// is closed. Fails without the EachTreeWriter call in maintainQuestions.
func TestMaintainQuestionsReachesTrees(t *testing.T) {
	t.Setenv(treestore.SwitchEnv, "1")
	ctx := context.Background()
	data := t.TempDir()
	shared, err := db.Connect(ctx, data)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(shared)) })
	tree := treestore.OpenForLayout(ctx, data, "per_tree")
	require.NotNil(t, tree)
	t.Cleanup(func() { require.NoError(t, tree.Close()) })
	sessions := routed.Wrap(coresession.NewService(db.New(shared), shared), tree)
	owner, err := sessions.CreateWithID(ctx, "owner", "owner")
	require.NoError(t, err)
	conns, release, err := tree.Route(ctx, owner.ID, treestore.Conns{Write: shared, Read: shared})
	require.NoError(t, err)
	t.Cleanup(release)
	require.NotSame(t, shared, conns.Write)
	seedSettledQuestion(t, conns.Write, owner.ID)

	params := BatchCLIParams{
		DB:       func() *sql.DB { return shared },
		DBConns:  func() []*sql.DB { return nil },
		Sessions: func() coresession.Service { return sessions },
	}
	require.NoError(t, maintainQuestions(ctx, params, 1000, 16))

	var phase string
	require.NoError(t, conns.Write.QueryRowContext(ctx, `SELECT phase FROM batch_questions`).Scan(&phase))
	require.NotEqual(t, "waiting_for_answer", phase)
}

// seedSettledQuestion leaves a waiting question on a completed node.
func seedSettledQuestion(t *testing.T, conn *sql.DB, owner string) {
	t.Helper()
	for _, query := range []string{
		// The question's resume attempt row is not what upkeep reads.
		`PRAGMA foreign_keys = OFF`,
		`INSERT INTO batch_nodes (node_id, root_id, owner_session_id, host_id, ordinal, kind, tool_call_id, input_hash, mode, state, created_at, updated_at)
			VALUES ('root', 'root', '` + owner + `', 'host', 0, 'batch', 'call', 'hash', 'parallel', 'completed', 1, 1)`,
		`INSERT INTO batch_questions (root_id, node_id, owner_session_id, logical_token, question_seq, child_session_id, parent_key,
			assistant_message_id, tool_call_id, call_position, question_text, route_revision, phase, created_at, expires_at)
			VALUES ('root', 'root', '` + owner + `', 1, 1, 'child', 'key', 'message', 'ask', 0, 'Which port?', 1, 'waiting_for_answer', 1, 100000)`,
		`PRAGMA foreign_keys = ON`,
	} {
		_, err := conn.ExecContext(context.Background(), query)
		require.NoError(t, err, query)
	}
}
