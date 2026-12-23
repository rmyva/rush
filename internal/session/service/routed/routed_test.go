package routed_test

import (
	"context"
	"database/sql"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"testing"

	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/session/service/routed"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/db/migrater"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/stretchr/testify/require"
)

// Where each method of the store-backed Service goes.
var (
	routedMethods = []string{
		"Get", "ListSubSessions", "GetCallTreeActivity", "GetCallTreeActivityBatch",
		"SubtreeBudget", "SubtreeSpent", "SubtreeUpdatedAt", "IsCancelRequested", "PeekInterruptInject",
		"HasOutstandingRunQueueEntriesForSession", "GetSessionRoleContract", "GetRootRoleContract",
		"GetAgentModelRole", "ResolveAgentDepth", "ResolveSavedAgentDepth",
		"LoadSessionExecutionRequirement", "HasSessionCredentialRequirement",
		"GetLast", "List", "ListAll",
	}
	// A new root goes to its own tree database.
	createMethods = []string{"Create", "CreateWithOrigin", "CreateWithID", "CreateWithIDAndOrigin"}
	// Shared: no session id, a row id, pure, or the broker.
	sharedMethods = []string{
		"CreateAgentToolSessionID", "ParseAgentToolSessionID", "IsAgentToolSession",
		"WithAgentFinalizationAuthorities",
		"Subscribe", "Shutdown",
	}
	// Broker methods outside the Service interface; the wrapper has none of them.
	brokerMethods = []string{
		"Publish", "PublishMustDeliver", "SetMustDeliverTimeout",
		"GetSubscriberCount", "DropCount", "MustDeliverDropCount",
	}
	routedWrites = []string{
		"CreateTitleSession", "SetUsage", "SetSummaryAndUsage", "SetTodos", "IncrementCost",
		"IncrementCostIfUnderMax", "RequestCancel", "ClearCancelRequest", "DrainPendingInjects",
		"UpdateModels", "UpdateWorkerReviewerModels", "UpdateReasoningEffort",
		"UpdateWorkerReviewerReasoningEffort", "UpdateSmartReasoningEffort", "UpdateFastReasoningEffort",
		"UpdateWorkerReasoningEffort", "UpdateReviewerReasoningEffort", "UpdateSystemPrompt", "Rename",
		"SetEndedReason", "SetBudget", "LowerAgentDepth", "BindAgentModelRole", "BindSessionRoleContract",
		"BindRootRoleContract", "ResetCostBase", "StoreSessionExecutionRequirement", "DeleteSessionExecutionRequirement",
		"StoreSessionCredentialRequirement", "CreatePendingInject", "DeleteInterruptInject",
		"CreateTaskSession", "CreateTaskSessionWithAgentDepth",
		"WithFinalizationTx", "BindAgentFinalization", "PrepareAgentFinalizationQueue",
	}
	refusedMethods = []string{}
	// Fork reads one database and writes another; delete spans three.
	forkDeleteMethods = []string{"ForkSession", "ForkSessionTx", "Delete", "DeleteTree", "DeleteTreeGuarded"}
	// Run queue and orphan outbox (queue.go): by session, by row id, or a scan.
	queueMethods = []string{
		"EnqueueRunQueueEntry", "ConsumeInterruptInjectAndEnqueue", "ReconcileInterruptInjectEnqueue",
		"LeaseRunQueueEntry", "RenewRunQueueLease", "AckRunQueueEntry", "NackRunQueueEntry",
		"NackRunQueueEntryNoAttemptPenalty", "TerminalFailRunQueueEntry", "ListPendingRunQueueEntries",
		"ListStaleLeasedRunQueueEntries", "CleanupExpiredLeases", "GetRunQueueEntry",
		"RestoreAgentFinalizationQueue", "PurgeQueuedWorkForSession", "WriteToOrphanOutbox",
		"ListPendingOrphanOutboxEntries", "DrainOrphanOutboxEntry", "GetOrphanOutboxEntry",
		"RecordOrphanOutboxFailure",
	}
)

type fixture struct {
	dataDir  string
	shared   *sql.DB
	base     coresession.Service
	sessions coresession.Service
	messages message.Service
	written  message.Message
}

// newFixture holds session "resident" and its child only in a tree database.
func newFixture(t *testing.T) *fixture {
	t.Helper()
	t.Setenv(treestore.SwitchEnv, "1")
	ctx := context.Background()
	dataDir := t.TempDir()
	conn, err := db.Connect(ctx, dataDir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(conn)) })
	tree := treestore.OpenForLayout(ctx, dataDir, "per_tree")
	require.NotNil(t, tree)
	t.Cleanup(func() { require.NoError(t, tree.Close()) })

	q := db.New(conn)
	f := &fixture{dataDir: dataDir, shared: conn}
	f.base = coresession.NewServiceWithWorkspace(q, conn, nil, nil, "", "", true, coresession.WithTreeStore(tree))
	f.sessions = routed.Wrap(f.base, tree)
	f.messages = message.Routed(message.NewService(q), tree, conn, conn)

	require.NoError(t, tree.Create(ctx, "resident"))
	require.NoError(t, tree.AddChild(ctx, "child", "resident"))
	conns, err := tree.Open(ctx, "resident")
	require.NoError(t, err)
	defer func() { require.NoError(t, tree.Release("resident")) }()
	inTree := coresession.NewService(db.New(conns.Write), conns.Write)
	_, err = inTree.CreateWithID(ctx, "resident", "tree title")
	require.NoError(t, err)
	_, err = inTree.CreateTaskSession(ctx, "child", "resident", "child title")
	require.NoError(t, err)
	_, err = inTree.IncrementCost(ctx, "resident", 2)
	require.NoError(t, err)
	f.written, err = message.NewService(db.New(conns.Write)).Create(ctx, "resident", message.CreateMessageParams{
		Role: message.User, Parts: []message.ContentPart{message.TextContent{Text: "in the tree"}},
	})
	require.NoError(t, err)

	registry, err := migrater.OpenWriter(ctx, filepath.Join(dataDir, "trees", "tree_registry.db"))
	require.NoError(t, err)
	defer func() { require.NoError(t, registry.Close()) }()
	_, err = registry.ExecContext(ctx, `UPDATE trees SET residency = ? WHERE tree_id = 'resident'`, treestore.ResidencyTree)
	require.NoError(t, err)
	return f
}

// arguments names "resident" in every place a method takes a session id.
func arguments(method reflect.Type) []reflect.Value {
	var out []reflect.Value
	count := method.NumIn()
	if method.IsVariadic() {
		count--
	}
	for i := range count {
		in := method.In(i)
		value := reflect.New(in).Elem()
		switch {
		case in == reflect.TypeFor[context.Context]():
			value.Set(reflect.ValueOf(context.Background()))
		case in.Kind() == reflect.String:
			value.SetString("resident")
		case in.Kind() == reflect.Float64:
			value.SetFloat(1)
		case in.Kind() == reflect.Slice && in.Elem().Kind() == reflect.String:
			value.Set(reflect.ValueOf([]string{"resident"}))
		case in.Kind() == reflect.Struct:
			if field := value.FieldByName("SessionID"); field.IsValid() {
				field.SetString("resident")
			}
		}
		out = append(out, value)
	}
	return out
}

// Fails when the Service gains a method that no list names, or when the wrapper
// inherits a routed or refused one instead of overriding it.
func TestEveryMethodIsClassified(t *testing.T) {
	f := newFixture(t)
	require.IsType(t, &routed.Service{}, f.sessions)
	base, wrapper := reflect.TypeOf(f.base), reflect.TypeOf(f.sessions)
	listed := slices.Concat(routedMethods, routedWrites, createMethods, sharedMethods, refusedMethods, queueMethods, forkDeleteMethods)
	for i := range base.NumMethod() {
		name := base.Method(i).Name
		if slices.Contains(brokerMethods, name) {
			continue
		}
		require.Contains(t, listed, name, "classify the new method and override it unless it is shared")
		_, ok := wrapper.MethodByName(name)
		require.True(t, ok, "the wrapper lost %s", name)
	}
	for _, name := range slices.Concat(routedMethods, routedWrites, createMethods, refusedMethods, queueMethods, forkDeleteMethods) {
		method, ok := wrapper.MethodByName(name)
		require.True(t, ok, name)
		pc := method.Func.Pointer()
		file, _ := runtime.FuncForPC(pc).FileLine(pc)
		require.NotEqual(t, "<autogenerated>", file, "%s is inherited from the shared store", name)
	}
}

// Fails if any refused method drops its refuse call.
func TestTreeSessionWritesAreRefused(t *testing.T) {
	f := newFixture(t)
	for _, name := range refusedMethods {
		method := reflect.ValueOf(f.sessions).MethodByName(name)
		results := method.Call(arguments(method.Type()))
		err, _ := results[len(results)-1].Interface().(error)
		require.ErrorIs(t, err, treestore.ErrNotRouted, name)
	}
	var rows int
	require.NoError(t, f.shared.QueryRowContext(context.Background(),
		`SELECT (SELECT COUNT(*) FROM sessions) + (SELECT COUNT(*) FROM messages)`).Scan(&rows))
	require.Zero(t, rows)
}

// Fails if DeleteTreeGuarded stops refusing a guarded tree delete (expire).
func TestGuardedDeleteOfTreeSessionIsRefused(t *testing.T) {
	f := newFixture(t)
	deleter := f.sessions.(interface {
		DeleteTreeGuarded(context.Context, []string, func(context.Context, *sql.Tx) error) error
	})
	err := deleter.DeleteTreeGuarded(context.Background(), []string{"resident"},
		func(context.Context, *sql.Tx) error { return nil })
	require.ErrorIs(t, err, treestore.ErrNotRouted)
	_, err = f.sessions.Get(context.Background(), "resident")
	require.NoError(t, err)
}

// Each block names its own breaking change.
func TestNewRootsAreCreatedInTheirTrees(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	creator := f.sessions.(coresession.OriginCreator)
	sharedSessions := func() (n int) {
		t.Helper()
		require.NoError(t, f.shared.QueryRowContext(ctx, `SELECT COUNT(*) FROM sessions`).Scan(&n))
		return n
	}
	// Fails if CreateWithOrigin or CreateWithIDAndOrigin stays on shared.
	generated, err := f.sessions.Create(ctx, "generated")
	require.NoError(t, err)
	_, err = creator.CreateWithIDAndOrigin(ctx, "named", "named", message.OriginCLI)
	require.NoError(t, err)
	for _, id := range []string{generated.ID, "named"} {
		got, err := f.sessions.Get(ctx, id)
		require.NoError(t, err, id)
		require.Equal(t, id, got.ID)
	}
	require.Zero(t, sharedSessions())
	// Fails if a resident id is refused instead of inserted into its tree: a
	// lost create race must report the sessions.id constraint.
	_, err = f.sessions.CreateWithID(ctx, "named", "again")
	require.ErrorContains(t, err, "sessions.id")
	// Fails if a child of a tree can become a root inside that tree.
	_, err = f.sessions.CreateWithID(ctx, "child", "again")
	require.ErrorIs(t, err, treestore.ErrNotRouted)
	// A session already in the shared store stays there.
	_, err = f.base.CreateWithID(ctx, "service", "service")
	require.NoError(t, err)
	require.Equal(t, 1, sharedSessions())
	// Fails if the shared lookup before ReserveTreeRoot is dropped: the id gets
	// a second row in a tree.
	_, err = f.sessions.CreateWithID(ctx, "service", "again")
	require.ErrorContains(t, err, "sessions.id")
	// Fails if a fork without a parent leaves the shared store.
	fork, _, err := f.sessions.ForkSessionTx(ctx, "service", coresession.ForkOptions{})
	require.NoError(t, err)
	require.NoError(t, routed.RequireShared(ctx, f.sessions, fork.ID))
	require.Equal(t, 2, sharedSessions())
}

// Fails if on() returns the shared store for a tree session.
func TestTreeSessionReadsComeFromTheTree(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	for _, name := range routedMethods {
		method := reflect.ValueOf(f.sessions).MethodByName(name)
		results := method.Call(arguments(method.Type()))
		err, _ := results[len(results)-1].Interface().(error)
		require.NoError(t, err, name)
	}
	got, err := f.sessions.Get(ctx, "resident")
	require.NoError(t, err)
	require.Equal(t, "tree title", got.Title)
	children, err := f.sessions.ListSubSessions(ctx, "resident")
	require.NoError(t, err)
	require.Len(t, children, 1)
	spent, err := f.sessions.SubtreeSpent(ctx, "resident")
	require.NoError(t, err)
	require.InDelta(t, 2, spent, 1e-9)
	activity, err := f.sessions.GetCallTreeActivityBatch(ctx, []string{"resident", "unknown"})
	require.NoError(t, err)
	require.Contains(t, activity, "resident")
}

// Each block fails if that message method skips on().
func TestTreeSessionMessagesAreReadFromTheTree(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	got, err := f.messages.Get(ctx, "resident", f.written.ID)
	require.NoError(t, err)
	require.Equal(t, f.written.ID, got.ID)
	all, err := f.messages.List(ctx, "resident")
	require.NoError(t, err)
	require.Len(t, all, 1)
	page, err := f.messages.ListPaginated(ctx, "resident", 10, 0)
	require.NoError(t, err)
	require.Len(t, page, 1)
	count, err := f.messages.Count(ctx, "resident")
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	window, total, err := f.messages.ListPaginatedSnapshot(ctx, "resident", 10, 0)
	require.NoError(t, err)
	require.Len(t, window, 1)
	require.EqualValues(t, 1, total)
	users, err := f.messages.ListUserMessages(ctx, "resident")
	require.NoError(t, err)
	require.Len(t, users, 1)
	usage, err := f.messages.UsageBySession(ctx, "resident")
	require.NoError(t, err)
	require.Zero(t, usage.MissingUsage) // the only message is a user's
}

// Each step fails if that write stays on the shared store.
func TestTreeSessionWritesReachTheTree(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	require.NoError(t, f.sessions.SetSummaryAndUsage(ctx, "resident", f.written.ID, 11, 7))
	require.NoError(t, f.sessions.Rename(ctx, "resident", "renamed"))
	require.NoError(t, f.sessions.SetEndedReason(ctx, "resident", "done"))
	require.NoError(t, f.sessions.SetBudget(ctx, "resident", 1, 2, 3))
	require.NoError(t, f.sessions.RequestCancel(ctx, "resident"))
	cancelled, err := f.sessions.IsCancelRequested(ctx, "resident")
	require.NoError(t, err)
	require.True(t, cancelled)
	require.NoError(t, f.sessions.ClearCancelRequest(ctx, "resident"))
	charged, err := f.sessions.IncrementCost(ctx, "resident", 1)
	require.NoError(t, err)
	require.InDelta(t, 3, charged.OwnCost, 1e-9)
	require.NoError(t, f.sessions.ResetCostBase(ctx, "resident"))
	reset, err := f.sessions.Get(ctx, "resident")
	require.NoError(t, err)
	require.InDelta(t, 3, reset.CostBase, 1e-9)
	title, err := f.sessions.CreateTitleSession(ctx, "resident")
	require.NoError(t, err)

	got, err := f.sessions.Get(ctx, "resident")
	require.NoError(t, err)
	require.Equal(t, "renamed", got.Title)
	require.Equal(t, "done", got.EndedReason)
	require.EqualValues(t, 11, got.PromptTokens)
	require.EqualValues(t, 3, got.BudgetTimeoutSec)
	require.False(t, got.CancelRequested)
	child, err := f.sessions.Get(ctx, title.ID)
	require.NoError(t, err)
	require.Equal(t, "resident", child.ParentSessionID)

	inject := coresession.PendingInject{ID: "inject", SessionID: "resident", MessageID: f.written.ID}
	require.NoError(t, f.sessions.CreatePendingInject(ctx, inject))
	require.NoError(t, f.sessions.DeleteInterruptInject(ctx, "resident", inject.ID))
	inject.Interrupt = true
	require.NoError(t, f.sessions.CreatePendingInject(ctx, inject))
	require.NoError(t, f.sessions.DeleteInterruptInject(ctx, "resident", inject.ID))

	added, err := f.messages.Create(ctx, "resident", message.CreateMessageParams{Role: message.User})
	require.NoError(t, err)
	added.Parts = []message.ContentPart{message.TextContent{Text: "edited"}}
	require.NoError(t, f.messages.Update(ctx, added))
	require.NoError(t, f.messages.SetPinned(ctx, "resident", added.ID, true))
	require.NoError(t, f.messages.SetUsage(ctx, "resident", added.ID, message.TokenUsage{TotalTokens: 1}))
	stored, err := f.messages.Get(ctx, "resident", added.ID)
	require.NoError(t, err)
	require.Equal(t, "edited", stored.Content().Text)
	require.True(t, stored.Pinned)
	require.NotNil(t, stored.Usage)
	require.NoError(t, f.messages.Delete(ctx, "resident", added.ID))
	require.NoError(t, f.messages.ForceDelete(ctx, "resident", f.written.ID))
	count, err := f.messages.Count(ctx, "resident")
	require.NoError(t, err)
	require.Zero(t, count)

	// Fails if createChild creates a tree parent's child in shared.
	task, err := f.sessions.CreateTaskSession(ctx, "task", "resident", "task")
	require.NoError(t, err)
	require.Equal(t, "resident", task.ParentSessionID)
	depths := f.sessions.(coresession.AgentDepthStore)
	_, err = depths.CreateTaskSessionWithAgentDepth(ctx, "deep", "resident", "deep", 1)
	require.NoError(t, err)
	depth, err := depths.ResolveSavedAgentDepth(ctx, "deep")
	require.NoError(t, err)
	require.Equal(t, 1, depth)
	// Fails if createChild does not index the child.
	for _, id := range []string{"task", "deep"} {
		_, err = f.sessions.Get(ctx, id)
		require.NoError(t, err, id)
	}

	var rows int
	require.NoError(t, f.shared.QueryRowContext(ctx,
		`SELECT (SELECT COUNT(*) FROM sessions) + (SELECT COUNT(*) FROM messages)`).Scan(&rows))
	require.Zero(t, rows)
}

// Fails if SessionDriverRows reads the shared store only.
func TestSessionDriverRowsReadTheTrees(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	tree := f.sessions.(*routed.Service).Trees()
	conns, err := tree.Open(ctx, "resident")
	require.NoError(t, err)
	_, err = db.New(conns.Write).InsertSessionDriver(ctx, db.InsertSessionDriverParams{
		SessionID: "resident", HostID: "host", Pid: 1, ClaimedAt: 1,
	})
	require.NoError(t, err)
	require.NoError(t, tree.Release("resident"))

	rows, err := routed.SessionDriverRows(ctx, f.sessions, db.New(f.shared))
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "resident", rows[0].SessionID)
}

// Each call fails if that message write drops its refusal.
func TestTreeSessionMessageWritesAreRefused(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	id := f.written.ID
	require.ErrorIs(t, f.messages.DeleteSessionMessages(ctx, "resident"), treestore.ErrNotRouted)

	tx, err := f.shared.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, tx.Rollback()) }()
	_, err = f.messages.CreateTx(ctx, tx, "resident", message.CreateMessageParams{Role: message.User})
	require.ErrorIs(t, err, treestore.ErrNotRouted)
	_, err = f.messages.UpdateTx(ctx, tx, f.written)
	require.ErrorIs(t, err, treestore.ErrNotRouted)
	_, _, err = f.messages.DeleteTx(ctx, tx, "resident", []string{id})
	require.ErrorIs(t, err, treestore.ErrNotRouted)
}

// Fails if Wrap or Routed install themselves without the switch.
func TestSwitchOffInstallsNothing(t *testing.T) {
	ctx := context.Background()
	t.Setenv(treestore.SwitchEnv, "")
	dataDir := t.TempDir()
	conn, err := db.Connect(ctx, dataDir)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.ReleaseConn(conn)) }()
	tree := treestore.OpenForLayout(ctx, dataDir, "per_tree")
	require.NotNil(t, tree)
	defer func() { require.NoError(t, tree.Close()) }()
	base := coresession.NewService(db.New(conn), conn)
	require.Same(t, base, routed.Wrap(base, tree))
}

// A tree holds data only behind the tree fence; without it the session stays
// shared. Fails if reserveTree skips the fence, or if CreateWithID or
// ForkSessionTx drops its errNoBarrier branch.
func TestNoTreeWithoutTheTreeFence(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	trees := f.sessions.(*routed.Service).Trees()
	_, err := f.shared.ExecContext(ctx, `CREATE TRIGGER no_fence BEFORE UPDATE ON goose_db_version
		BEGIN SELECT RAISE(ABORT, 'no fence'); END`)
	require.NoError(t, err)

	created, err := f.sessions.Create(ctx, "new")
	require.NoError(t, err)
	byID, err := f.sessions.CreateWithID(ctx, "by-id", "new")
	require.NoError(t, err)
	fork, err := f.sessions.ForkSession(ctx, "resident", "copy")
	require.NoError(t, err)
	for _, id := range []string{created.ID, byID.ID, fork.ID} {
		resident, err := trees.TreeResident(ctx, id)
		require.NoError(t, err)
		require.False(t, resident, id)
		_, err = f.base.Get(ctx, id)
		require.NoError(t, err, id)
	}

	_, err = f.shared.ExecContext(ctx, `DROP TRIGGER no_fence`)
	require.NoError(t, err)
	after, err := f.sessions.Create(ctx, "after")
	require.NoError(t, err)
	resident, err := trees.TreeResident(ctx, after.ID)
	require.NoError(t, err)
	require.True(t, resident)
	var marks int
	require.NoError(t, f.shared.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM goose_db_version WHERE version_id = 99999999999998`).Scan(&marks))
	require.Equal(t, 1, marks)
}
