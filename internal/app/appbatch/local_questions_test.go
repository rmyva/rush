package appbatch

// LOCAL-Q increment A (dormant, read-only): the typed local question reader.
// Questions are seeded through the REAL store path (db.Connect + resume
// Publish + ForwardQuestion/Accept, the same primitives production uses),
// then read through ReadLocalRootQuestions with explicit typed scopes.

import (
	"context"
	"database/sql"
	"errors"
	"os/user"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

func nullText(s string) sql.NullString { return sql.NullString{String: s, Valid: s != ""} }

// localFixture opens the real migrated store and seeds the owner/child
// ancestry plus one published question assigned to session "owner".
func localFixture(t *testing.T) (*sql.DB, context.Context, string) {
	t.Helper()
	conn, ctx, root, _ := localFixtureDir(t)
	return conn, ctx, root
}

// localFixtureDir is localFixture that also returns the data directory, so a
// test can open a second, read-only handle on the same store.
func localFixtureDir(t *testing.T) (*sql.DB, context.Context, string, string) {
	t.Helper()
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	conn, err := db.Connect(ctx, dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(conn)) })
	q := db.New(conn)
	for _, id := range []string{"owner", "child"} {
		_, err := q.CreateSession(ctx, db.CreateSessionParams{ID: id, Title: id})
		require.NoError(t, err)
	}
	_, err = q.ReserveBatchNode(ctx, db.ReserveBatchNodeParams{
		NodeID: "root1", RootID: "root1", OwnerSessionID: "owner",
		HostID: "host-1", RunnerID: "runner-1", Ordinal: 0, Kind: "batch",
		ToolCallID: nullText("call-root"), InputHash: nullText("hash-root"),
		OriginCli: 1, Mode: nullText("parallel"), Notify: nullText("all"),
		TaskGroup: "", State: "pending", ControlState: "none", RootSequence: 1, ProjectionSequence: 1,
		Token: 1, ChildSessionID: nullText("child"), CreatedAt: 1, UpdatedAt: 1,
	})
	require.NoError(t, err)
	return conn, ctx, "root1", dir
}

// seedChild reserves an additional child node on the root.
func seedChild(t *testing.T, ctx context.Context, conn *sql.DB, nodeID string) {
	t.Helper()
	var ordinal int64
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_nodes WHERE root_id='root1' AND node_id != root_id").Scan(&ordinal))
	_, err := db.New(conn).ReserveBatchNode(ctx, db.ReserveBatchNodeParams{
		NodeID: nodeID, RootID: "root1", OwnerSessionID: "owner",
		HostID: "host-1", RunnerID: "runner-1", ParentID: nullText("root1"), Ordinal: ordinal, Kind: "batch",
		OriginCli: 1, Mode: nullText("parallel"), Notify: nullText("all"),
		TaskGroup: "", State: "pending", ControlState: "none", RootSequence: 0, ProjectionSequence: 0,
		Token: 1, ChildSessionID: nullText("child"), CreatedAt: 1, UpdatedAt: 1,
	})
	require.NoError(t, err)
}

// publishQuestion reserves the child ask message and publishes one question
// through the real Publish primitive, initially assigned to session "owner".
func publishQuestion(t *testing.T, ctx context.Context, conn *sql.DB, nodeID, callID, text string, options []string, expiresAt int64) resume.QuestionRef {
	t.Helper()
	parts := `[{"type":"tool_call","data":{"id":"` + callID +
		`","name":"question","input":"{}","provider_executed":false,"finished":true}}]`
	_, err := db.New(conn).CreateMessage(ctx, db.CreateMessageParams{
		ID: "assistant-" + callID, SessionID: "child", Role: "assistant", Parts: parts,
	})
	require.NoError(t, err)
	_, err = db.New(conn).CreateMessage(ctx, db.CreateMessageParams{
		ID: "tool-result-" + callID, SessionID: "child", Role: "tool",
		Parts: `[{"type":"tool_result","data":{"tool_call_id":"` + callID +
			`","name":"question","content":"","data":"","mime_type":"","metadata":"","is_error":false}}]`,
	})
	require.NoError(t, err)
	res, err := resume.Publish(ctx, conn, resume.Ask{
		RootID: "root1", NodeID: nodeID, OwnerSessionID: "owner", Token: 1, AttemptOrdinal: 1,
		ChildSessionID: "child", AssistantMessageID: "assistant-" + callID, ToolCallID: callID,
		CallPosition: 0, QuestionText: text, Options: options, RouteRevision: 1,
		RoutePrincipalKind: "session", RoutePrincipalID: "owner", RouteReason: "initial",
		EndpointKind: resume.EndpointParentBatch, CreatedAt: 100, ExpiresAt: expiresAt,
	})
	require.NoError(t, err)
	require.False(t, res.Replayed)
	return res.Ref
}

// seedOwnerChain builds the real parent ancestry owner -> owner-parent ->
// root-agent used by forwarding.
func seedOwnerChain(t *testing.T, ctx context.Context, conn *sql.DB) {
	t.Helper()
	q := db.New(conn)
	for _, id := range []string{"owner-parent", "root-agent"} {
		_, err := q.CreateSession(ctx, db.CreateSessionParams{ID: id, Title: id})
		require.NoError(t, err)
	}
	_, err := conn.ExecContext(ctx, `UPDATE sessions SET parent_session_id='owner-parent' WHERE id='owner'`)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `UPDATE sessions SET parent_session_id='root-agent' WHERE id='owner-parent'`)
	require.NoError(t, err)
}

func localScope(t *testing.T, kind, id string) LocalQuestionScope {
	t.Helper()
	scope, err := NewLocalQuestionScope(kind, id)
	require.NoError(t, err)
	return scope
}

// TestLocalQuestionFieldWhitelist pins the projection to the whitelisted
// fields only: no answer body, no DB row passthrough.
func TestLocalQuestionFieldWhitelist(t *testing.T) {
	t.Parallel()
	allowed := map[string]bool{
		"root_id": true, "node_id": true, "token": true, "sequence": true,
		"route_revision": true, "kind": true, "question_text": true, "options": true,
		"deadline": true, "phase": true, "actionable": true, "read_only": true,
	}
	typ := reflect.TypeOf(LocalQuestion{})
	got := map[string]bool{}
	for i := 0; i < typ.NumField(); i++ {
		tag := strings.SplitN(typ.Field(i).Tag.Get("json"), ",", 2)[0]
		require.NotEmpty(t, tag, "every projected field must carry a json tag")
		got[tag] = true
	}
	require.Equal(t, allowed, got)
	scope, err := NewLocalQuestionScope("bogus", "x")
	require.Error(t, err)
	require.True(t, scope.IsZero())
	zero, err := LocalQuestionScopeFromOperator("")
	require.NoError(t, err)
	require.True(t, zero.IsZero(), "no authenticated operator: no invented credential")
	op, err := LocalQuestionScopeFromOperator("operator-1")
	require.NoError(t, err)
	require.False(t, op.IsZero())
	require.Equal(t, "operator-1", op.Principal().ID)
	require.Equal(t, "human", op.Principal().Kind)
}

// TestLocalInboxExactScopeAndHops: current assignee sees actionable, prior
// hop read-only, saved status survives the disarmed marker, and
// unreached/foreign scopes see nothing without existence disclosure.
func TestLocalInboxExactScopeAndHops(t *testing.T) {
	conn, ctx, root := localFixture(t)
	seedOwnerChain(t, ctx, conn)
	ref := publishQuestion(t, ctx, conn, "root1", "call-1", "Which port?", []string{"8080", "9090"}, 0)

	ownerScope := localScope(t, "session", "owner")
	qs, truncated, err := ReadLocalRootQuestions(ctx, conn, ownerScope, root, 16)
	require.NoError(t, err)
	require.False(t, truncated)
	require.Len(t, qs, 1)
	require.Equal(t, ref.RootID, qs[0].RootID)
	require.Equal(t, ref.NodeID, qs[0].NodeID)
	require.Equal(t, "1", qs[0].Token)
	require.Equal(t, "1", qs[0].Sequence)
	require.Equal(t, "1", qs[0].RouteRevision)
	require.Equal(t, "question", qs[0].Kind)
	require.Equal(t, "Which port?", qs[0].QuestionText)
	require.Equal(t, []string{"8080", "9090"}, qs[0].Options)
	require.Equal(t, resume.PhaseWaiting, qs[0].Phase)
	require.True(t, qs[0].Actionable)
	require.False(t, qs[0].ReadOnly)

	// The root-agent session is in the ancestry but was never reached: it
	// must not even learn the question exists.
	qs, err = readInbox(ctx, conn, localScope(t, "session", "root-agent"), root)
	require.NoError(t, err)
	require.Empty(t, qs, "unreached ancestry sees nothing")
	qs, err = readInbox(ctx, conn, localScope(t, "token", "foreign-token"), root)
	require.NoError(t, err)
	require.Empty(t, qs, "foreign scope sees nothing")
	qs, err = readInbox(ctx, conn, LocalQuestionScope{}, root)
	require.NoError(t, err)
	require.Empty(t, qs, "zero scope (no authenticated operator) sees nothing")

	// A forward makes the parent the one current assignee; the old owner
	// stays a reached read hop.
	require.NoError(t, resume.ForwardQuestion(ctx, conn, resume.RouteAssignment{
		Ref: ref, ExpectedRevision: 1, Assignee: resume.RoutePrincipal{Kind: "session", ID: "owner-parent"},
		EndpointKind: resume.EndpointParentBatch, Reason: "escalate", At: 120,
	}, resume.RoutePrincipal{Kind: "session", ID: "owner"}))

	current, err := readInbox(ctx, conn, localScope(t, "session", "owner-parent"), root)
	require.NoError(t, err)
	require.Len(t, current, 1)
	require.True(t, current[0].Actionable, "the current assignee sees the question actionable")
	require.False(t, current[0].ReadOnly)
	require.Equal(t, "2", current[0].RouteRevision)

	prior, err := readInbox(ctx, conn, ownerScope, root)
	require.NoError(t, err)
	require.Len(t, prior, 1)
	require.False(t, prior[0].Actionable, "a prior hop is not actionable")
	require.True(t, prior[0].ReadOnly)

	// A1 by the current assignee disarms the outstanding marker, but the
	// saved status stays readable to the reached scopes.
	in := resume.AnswerInput{
		Ref: ref, Text: "8080", ActorSessionID: "owner-parent", ActorKind: "session",
		RouteRevision: 2, AcceptedRevision: 2, AcceptedAt: 200,
	}
	_, err = resume.Accept(ctx, conn, in)
	require.NoError(t, err)
	answered, err := readInbox(ctx, conn, localScope(t, "session", "owner-parent"), root)
	require.NoError(t, err)
	require.Len(t, answered, 1, "saved status after the marker is disarmed is still listed")
	require.Equal(t, resume.PhaseAnswered, answered[0].Phase)
	require.False(t, answered[0].Actionable, "an answered question is no longer actionable")

	// A question routed only to "answerer" (a revoked/reassigned style row
	// the owner was never reached by) is invisible to the owner scope.
	seedChild(t, ctx, conn, "n2")
	_, err = conn.ExecContext(ctx, `UPDATE sessions SET parent_session_id=NULL WHERE id='owner'`)
	require.NoError(t, err)
	ref2 := publishQuestion(t, ctx, conn, "n2", "call-2", "Deploy?", nil, 0)
	_, err = conn.ExecContext(ctx, `UPDATE batch_question_routes SET principal_kind='human', principal_id='answerer',
		assignee_kind='human', assignee_id='answerer',
		reached_hops_json='[{"kind":"human","id":"answerer","endpoint_kind":"parent_batch"}]'
		WHERE root_id=? AND route_revision=1`, ref2.RootID)
	require.NoError(t, err)
	hidden, err := readInbox(ctx, conn, ownerScope, root)
	require.NoError(t, err)
	for _, h := range hidden {
		require.NotEqual(t, ref2.NodeID, h.NodeID, "an unreached question is not disclosed: no existence leak")
	}
	require.Len(t, hidden, 1, "only the reached question is listed")
	require.Equal(t, ref.NodeID, hidden[0].NodeID)
}

// TestLocalInboxRevokedAncestryHidden: a reached session that is no longer
// in the owner's ancestry (the grant was revoked) sees nothing, even though
// the route still lists it as a hop.
func TestLocalInboxRevokedAncestryHidden(t *testing.T) {
	conn, ctx, root := localFixture(t)
	seedOwnerChain(t, ctx, conn)
	ref := publishQuestion(t, ctx, conn, "root1", "call-1", "Which port?", nil, 0)
	require.NoError(t, resume.ForwardQuestion(ctx, conn, resume.RouteAssignment{
		Ref: ref, ExpectedRevision: 1, Assignee: resume.RoutePrincipal{Kind: "session", ID: "owner-parent"},
		EndpointKind: resume.EndpointParentBatch, Reason: "escalate", At: 120,
	}, resume.RoutePrincipal{Kind: "session", ID: "owner"}))
	parent := localScope(t, "session", "owner-parent")
	visible, err := readInbox(ctx, conn, parent, root)
	require.NoError(t, err)
	require.Len(t, visible, 1, "the reached ancestor sees the forwarded question")

	_, err = conn.ExecContext(ctx, `UPDATE sessions SET parent_session_id=NULL WHERE id='owner'`)
	require.NoError(t, err)
	revoked, err := readInbox(ctx, conn, parent, root)
	require.NoError(t, err)
	require.Empty(t, revoked, "a hop outside the owner's current ancestry sees nothing")
}

// TestLocalInboxReadOnlyHandle runs the reader on a genuine read-only
// handle, the one the CLI show command holds.
func TestLocalInboxReadOnlyHandle(t *testing.T) {
	conn, ctx, root, dir := localFixtureDir(t)
	publishQuestion(t, ctx, conn, "root1", "call-1", "Which port?", nil, 0)
	read, err := db.ConnectRead(ctx, dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(read)) })
	qs, truncated, err := ReadLocalRootQuestions(ctx, read, localScope(t, "session", "owner"), root, 16)
	require.NoError(t, err)
	require.False(t, truncated)
	require.Len(t, qs, 1)
	require.Equal(t, "Which port?", qs[0].QuestionText)
	require.True(t, qs[0].Actionable)
	_, err = read.ExecContext(ctx, `UPDATE batch_questions SET phase=phase`)
	require.Error(t, err, "the read handle must refuse writes")
}

// TestLocalInboxCapTruncated pins the hard cap and the truncated flag.
func TestLocalInboxCapTruncated(t *testing.T) {
	conn, ctx, root := localFixture(t)
	seedChild(t, ctx, conn, "n2")
	seedChild(t, ctx, conn, "n3")
	publishQuestion(t, ctx, conn, "root1", "call-1", "q1", nil, 0)
	publishQuestion(t, ctx, conn, "n2", "call-2", "q2", nil, 0)
	publishQuestion(t, ctx, conn, "n3", "call-3", "q3", nil, 0)
	scope := localScope(t, "session", "owner")
	qs, truncated, err := ReadLocalRootQuestions(ctx, conn, scope, root, 2)
	require.NoError(t, err)
	require.Len(t, qs, 2, "the cap bounds the returned inbox")
	require.True(t, truncated, "more matching questions exist beyond the cap")
	require.Equal(t, "q2", qs[0].QuestionText, "deterministic (node, token, seq) order")
	require.Equal(t, "q3", qs[1].QuestionText)
	qs, truncated, err = ReadLocalRootQuestions(ctx, conn, scope, root, 16)
	require.NoError(t, err)
	require.Len(t, qs, 3)
	require.False(t, truncated)
	for _, q := range qs {
		require.True(t, q.Actionable, "owner is the current assignee of every question")
	}
	_, _, err = ReadLocalRootQuestions(ctx, conn, scope, root, 0)
	require.Error(t, err, "cap must be positive")
}

// A closed question never takes the place of a waiting one under the cap.
func TestLocalInboxCapKeepsOpenQuestions(t *testing.T) {
	conn, ctx, root := localFixture(t)
	seedChild(t, ctx, conn, "n2")
	seedChild(t, ctx, conn, "n3")
	closed := publishQuestion(t, ctx, conn, "n2", "call-2", "closed", nil, 0)
	publishQuestion(t, ctx, conn, "n3", "call-3", "open", nil, 0)
	_, err := resume.StopQuestion(ctx, conn, closed, 200)
	require.NoError(t, err)
	qs, truncated, err := ReadLocalRootQuestions(ctx, conn, localScope(t, "session", "owner"), root, 1)
	require.NoError(t, err)
	require.True(t, truncated)
	require.Len(t, qs, 1)
	require.Equal(t, "open", qs[0].QuestionText)
}

// TestLocalInboxDBErrorIsError: a database failure is an error, never an
// empty inbox.
func TestLocalInboxDBErrorIsError(t *testing.T) {
	conn, ctx, root := localFixture(t)
	publishQuestion(t, ctx, conn, "root1", "call-1", "Which port?", nil, 0)
	scope := localScope(t, "session", "owner")
	require.NoError(t, conn.Close())
	qs, _, err := ReadLocalRootQuestions(ctx, conn, scope, root, 16)
	require.Error(t, err, "unreadable store is not evidence of an empty inbox")
	require.Nil(t, qs)
}

func readInbox(ctx context.Context, conn *sql.DB, scope LocalQuestionScope, root string) ([]LocalQuestion, error) {
	qs, _, err := ReadLocalRootQuestions(ctx, conn, scope, root, 16)
	return qs, err
}

// TestLocalOperatorPrincipalDeterministic proves the ONE local operator
// principal builder: kind human, a stable nonempty hashed id (never the raw
// OS user id), identical across repeated calls.
func TestLocalOperatorPrincipalDeterministic(t *testing.T) {
	p1 := LocalOperatorPrincipal()
	p2 := LocalOperatorPrincipal()
	require.Equal(t, p1, p2, "the local operator principal must be deterministic across calls")
	require.Equal(t, "human", p1.Kind)
	require.NotEmpty(t, p1.ID)
	require.Len(t, p1.ID, 32, "the id is a truncated SHA-256 hex hash")
	require.NotContains(t, p1.ID, string(osUserRawID(t)), "the raw OS user id must never be the principal id")
	scope, err := NewLocalQuestionScopeFromPrincipal(p1)
	require.NoError(t, err)
	require.Equal(t, p1, scope.Principal())
}

// forceLocalOSUserID swaps the OS user lookup seam for the duration of the
// test and restores it via t.Cleanup. The swap mutates package state, so
// tests using it must NOT be parallel.
func forceLocalOSUserID(t *testing.T, fn func() (string, bool)) {
	t.Helper()
	prev := localOSUserID
	localOSUserID = fn
	t.Cleanup(func() { localOSUserID = prev })
}

// TestLocalOperatorPrincipalCheckedRefusesFailedLookup pins the refusal: a
// failed OS user lookup (or an empty id) must yield an ERROR from
// LocalOperatorPrincipalChecked, never a principal derived from "".
func TestLocalOperatorPrincipalCheckedRefusesFailedLookup(t *testing.T) {
	forceLocalOSUserID(t, func() (string, bool) { return "", false })
	p, err := LocalOperatorPrincipalChecked()
	require.Error(t, err, "a failed OS user lookup must refuse, not hash the empty string")
	require.Equal(t, resume.RoutePrincipal{}, p, "no principal may be returned without an identity")
}

// TestLocalOperatorPrincipalCheckedRefusesEmptyID: a lookup that "succeeds"
// with an empty id is still a refusal.
func TestLocalOperatorPrincipalCheckedRefusesEmptyID(t *testing.T) {
	forceLocalOSUserID(t, func() (string, bool) { return "", true })
	_, err := LocalOperatorPrincipalChecked()
	require.Error(t, err, "an empty raw id must refuse, never hash \"\"")
}

// TestLocalOperatorPrincipalCheckedDeterministic: two successful derivations
// for the same user give the SAME, nonempty id.
func TestLocalOperatorPrincipalCheckedDeterministic(t *testing.T) {
	p1, err1 := LocalOperatorPrincipalChecked()
	require.NoError(t, err1)
	p2, err2 := LocalOperatorPrincipalChecked()
	require.NoError(t, err2)
	require.Equal(t, p1, p2, "the checked principal must be deterministic across calls")
	require.Equal(t, "human", p1.Kind)
	require.NotEmpty(t, p1.ID)
}

// osUserRawID returns the raw OS user id the principal builder hashes (test
// mirror of the builder's raw input selection).
func osUserRawID(t *testing.T) string {
	t.Helper()
	u, err := user.Current()
	require.NoError(t, err)
	if u.Uid != "" {
		return u.Uid
	}
	return u.Username
}

// c3bNoopExecutor never starts; the Runner only needs a non-nil executor to
// construct (the durable gates refuse before any runner call).
type c3bNoopExecutor struct{}

func (c3bNoopExecutor) Start(context.Context, jobbatch.Launch, func(jobbatch.Result)) (jobbatch.Execution, error) {
	return nil, errors.New("not used")
}

// c3bDurableParams is the minimal BatchCLIParams whose owner-runtime check
// passes: the identity, scope and production-default refusals all happen
// BEFORE translation, so no coordinator, store or capability is consulted.
func c3bDurableParams(t *testing.T, dataDir string) BatchCLIParams {
	t.Helper()
	runner, err := jobbatch.NewRunner(context.Background(), jobbatch.RunnerConfig{
		Executor: c3bNoopExecutor{}, Limits: jobbatch.Limits{MaxConcurrent: 1, MaxDepth: 2, MaxNodes: 4},
		ControlTimeout: time.Second, RecordRetention: 8,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = runner.Close(context.Background()) })
	return BatchCLIParams{
		BatchRuntime: func() *BatchRuntime { return &BatchRuntime{} },
		BatchInstall: func() *agent.BatchInstall { return &agent.BatchInstall{Runner: runner} },
		DataDir:      func() string { return dataDir },
	}
}

// TestBatchSubmitDurableGatesBeforeCapabilities pins the gate order and the
// closed refusal vocabulary at the free-function boundary: a failed identity
// lookup is identity_unavailable, an absent data directory is
// scope_unavailable, and the production-default port (and a nil port) refuse
// everything with park_unavailable — with ZERO capability calls.
type c3bCountingCaps struct{ calls int }

func (c *c3bCountingCaps) DurableStore(context.Context) (*sql.DB, *CapabilityRefusal) {
	c.calls++
	return nil, &CapabilityRefusal{Reason: CapsReasonStoreNotPersistent}
}

func (c *c3bCountingCaps) CompatibleWriters(context.Context) ([]string, *CapabilityRefusal) {
	c.calls++
	return []string{"current"}, nil
}

func (c *c3bCountingCaps) ParkRestore(context.Context) (DurableParkRestore, *CapabilityRefusal) {
	c.calls++
	return DurableParkRestore{}, nil
}

func (c *c3bCountingCaps) LeafBindings(context.Context, jobbatch.Spec) *CapabilityRefusal { return nil }

func TestBatchSubmitDurableGatesBeforeCapabilities(t *testing.T) {
	ctx := context.Background()
	spec := jobbatch.Spec{Batch: &jobbatch.BatchSpec{Items: []jobbatch.Spec{
		{Task: &jobbatch.TaskSpec{Kind: "shell"}},
	}}}
	refuse := func(t *testing.T, err error, want string) *CapabilityRefusal {
		t.Helper()
		var refusal *CapabilityRefusal
		require.ErrorAs(t, err, &refusal)
		require.Equal(t, want, refusal.Reason)
		return refusal
	}
	// Identity unavailable: the OS user lookup fails.
	orig := localOSUserID
	t.Cleanup(func() { localOSUserID = orig })
	localOSUserID = func() (string, bool) { return "", false }
	caps := &c3bCountingCaps{}
	_, err := BatchSubmitDurable(c3bDurableParams(t, t.TempDir()), ctx, "owner", spec, caps)
	refuse(t, err, CapsReasonIdentityUnavailable)
	require.Zero(t, caps.calls, "the identity gate refuses before ANY capability call")
	localOSUserID = orig
	// Scope unavailable: no authenticated local data directory.
	_, err = BatchSubmitDurable(c3bDurableParams(t, ""), ctx, "owner", spec, caps)
	refuse(t, err, CapsReasonScopeUnavailable)
	require.Zero(t, caps.calls, "the scope gate refuses before ANY capability call")
	// Production-default port value refuses everything with park_unavailable.
	_, err = BatchSubmitDurable(c3bDurableParams(t, t.TempDir()), ctx, "owner", spec, ProductionDurableCapabilities)
	refuse(t, err, CapsReasonParkUnavailable)
	// A nil port is the production-default port.
	_, err = BatchSubmitDurable(c3bDurableParams(t, t.TempDir()), ctx, "owner", spec, nil)
	refuse(t, err, CapsReasonParkUnavailable)
}

// TestAddInheritRefusalsDormantWithoutCoordinator drives the LOCAL-Q C4
// add-route inheritance gates over a REAL installed runtime and store: a
// resumable root whose stored profile mismatches the live local operator is
// refused with the exact reason BEFORE the builder is constructed (a nil
// coordinator would fail later), and nothing is ever written. The matching
// success path needs an installed coordinator, so it is covered at the App
// composition (internal/app TestAddCannotUpgradeRootPolicy).
func TestAddInheritRefusalsDormantWithoutCoordinator(t *testing.T) {
	cli, _, install := installedEffectRuntime(t, false, nil)
	ctx := context.Background()
	require.NoError(t, func() error { _, err := BatchHostEnsure(cli, ctx); return err }())
	// A legacy unattended root: no durable rows, the add decision is dormant.
	spec := jobbatch.Spec{Batch: &jobbatch.BatchSpec{Mode: jobbatch.ModeParallel, Items: []jobbatch.Spec{installedEffectSpec(t)}}}
	var root string
	_, err := install.SubmitCLIRef(ctx, "owner", spec, func(r string) string { root = r; return "batch-cli:" + r })
	require.NoError(t, err)
	require.NotEmpty(t, root)
	items := []jobbatch.Spec{installedEffectSpec(t)}
	// Explicit route is untouched for the served intake: the core proceeds
	// past the decision point and fails at the nil coordinator instead.
	err = batchAddRoute(cli, ctx, root, root, items, true, false)
	require.ErrorContains(t, err, "installed coordinator")
	// A legacy root never needs the local identity: with the OS lookup failing
	// the add still passes the route gate (and stops at the nil coordinator).
	origUser := localOSUserID
	localOSUserID = func() (string, bool) { return "", false }
	err = batchAddRoute(cli, ctx, root, root, items, false, true)
	localOSUserID = origUser
	require.ErrorContains(t, err, "installed coordinator", "a legacy root is never refused for an unreadable identity")
	// Seed the durable admission state (mode row, then profile row).
	principal, err := LocalOperatorPrincipalChecked()
	require.NoError(t, err)
	scopeKey, err := durableScopeKey(DataDirectory(cli))
	require.NoError(t, err)
	q := db.New(cli.DB())
	require.NoError(t, resume.RecordRootModeTx(ctx, q, root, resume.ModeResumable, "spec-1"))
	seedProfile := resume.RootProfile{
		ProfileVersion: resume.ProfileVersionV1, EndpointKind: resume.ProfileEndpointInvokingProcess,
		PrincipalKind: "human", PrincipalID: principal.ID, ScopeKey: scopeKey, CreatedAt: 42,
	}
	require.NoError(t, resume.RecordRootProfileTx(ctx, q, root, "owner", seedProfile))
	countNodes := func(t *testing.T) int {
		t.Helper()
		var n int
		require.NoError(t, cli.DB().QueryRowContext(ctx, `SELECT count(*) FROM batch_nodes`).Scan(&n))
		return n
	}
	refuse := func(t *testing.T, err error, reason string) {
		t.Helper()
		var refusal *resume.AddRouteRefusal
		require.ErrorAs(t, err, &refusal)
		require.Equal(t, reason, refusal.Reason)
	}
	// The owner/host fences precede the route resolution: a caller whose data
	// directory (hence host id) differs gets the owner-process refusal even
	// though the stored profile would refuse the route resolution too.
	t.Run("host_fence_precedes_route_resolution", func(t *testing.T) {
		_, err := cli.DB().ExecContext(ctx,
			`UPDATE batch_local_question_profiles SET principal_id='deadbeef' WHERE root_id=?`, root)
		require.NoError(t, err)
		fence := cli
		fence.DataDir = func() string { return filepath.Join(t.TempDir(), "other-host") }
		fence.Owner = func() *Owner { return &Owner{} }
		err = batchAddRoute(fence, ctx, root, root, items, false, true)
		require.ErrorContains(t, err, "batch add is owner-process-only")
		_, err = cli.DB().ExecContext(ctx,
			`UPDATE batch_local_question_profiles SET principal_id=? WHERE root_id=?`, principal.ID, root)
		require.NoError(t, err)
	})
	t.Run("profile_unsupported", func(t *testing.T) {
		// The column is CHECK-pinned; bypass only for the patch.
		_, err := cli.DB().ExecContext(ctx, `PRAGMA ignore_check_constraints=ON`)
		require.NoError(t, err)
		_, err = cli.DB().ExecContext(ctx,
			`UPDATE batch_local_question_profiles SET profile_version='v9' WHERE root_id=?`, root)
		require.NoError(t, err)
		_, err = cli.DB().ExecContext(ctx, `PRAGMA ignore_check_constraints=OFF`)
		require.NoError(t, err)
		refuse(t, batchAddRoute(cli, ctx, root, root, items, false, true), resume.AddRouteProfileUnsupported)
		_, err = cli.DB().ExecContext(ctx,
			`UPDATE batch_local_question_profiles SET profile_version=? WHERE root_id=?`, resume.ProfileVersionV1, root)
		require.NoError(t, err)
	})
	t.Run("principal_mismatch", func(t *testing.T) {
		_, err := cli.DB().ExecContext(ctx,
			`UPDATE batch_local_question_profiles SET principal_id='deadbeef' WHERE root_id=?`, root)
		require.NoError(t, err)
		refuse(t, batchAddRoute(cli, ctx, root, root, items, false, true), resume.AddRoutePrincipalMismatch)
		_, err = cli.DB().ExecContext(ctx,
			`UPDATE batch_local_question_profiles SET principal_id=? WHERE root_id=?`, principal.ID, root)
		require.NoError(t, err)
	})
	t.Run("scope_mismatch", func(t *testing.T) {
		_, err := cli.DB().ExecContext(ctx,
			`UPDATE batch_local_question_profiles SET scope_key='deadbeef' WHERE root_id=?`, root)
		require.NoError(t, err)
		refuse(t, batchAddRoute(cli, ctx, root, root, items, false, true), resume.AddRouteScopeMismatch)
		_, err = cli.DB().ExecContext(ctx,
			`UPDATE batch_local_question_profiles SET scope_key=? WHERE root_id=?`, scopeKey, root)
		require.NoError(t, err)
	})
	t.Run("profile_missing", func(t *testing.T) {
		_, err := cli.DB().ExecContext(ctx, `DELETE FROM batch_local_question_profiles WHERE root_id=?`, root)
		require.NoError(t, err)
		refuse(t, batchAddRoute(cli, ctx, root, root, items, false, true), resume.AddRouteProfileMissing)
	})
	t.Run("identity_unavailable_writes_nothing", func(t *testing.T) {
		// The seam swap mutates package state: this subtest stays serial. The
		// identity is resolved only for a root with a valid profile (the
		// profile_missing subtest deleted it), so restore the matching row.
		require.NoError(t, resume.RecordRootProfileTx(ctx, q, root, "owner", seedProfile))
		forceLocalOSUserID(t, func() (string, bool) { return "", false })
		before := countNodes(t)
		refuse(t, batchAddRoute(cli, ctx, root, root, items, false, true), resume.AddRouteIdentityUnavailable)
		require.Equal(t, before, countNodes(t), "a refused add writes zero nodes")
	})
	t.Run("store_unavailable", func(t *testing.T) {
		// A params whose writer is a closed handle fails the read.
		closed, err := db.Connect(ctx, t.TempDir())
		require.NoError(t, err)
		require.NoError(t, db.ReleaseConn(closed))
		p := cli
		p.DB = func() *sql.DB { return closed }
		p.DBConns = func() []*sql.DB { return []*sql.DB{closed} }
		p.ReadDB = func() *sql.DB { return closed }
		// NewBatchCLIStore succeeds on the closed handle; the root lookup
		// itself now fails on the closed writer, so assert the typed refusal
		// only via the decision function on the same handle.
		route, refusal := resume.InheritAddRoute(ctx, closed, root, func() (resume.CurrentProfile, *resume.AddRouteRefusal) {
			return resume.CurrentProfile{PrincipalKind: principal.Kind, PrincipalID: principal.ID, ScopeKey: scopeKey}, nil
		})
		require.False(t, route)
		require.NotNil(t, refusal)
		require.Equal(t, resume.AddRouteStoreUnavailable, refusal.Reason)
		_ = p
	})
	t.Run("matching_profile_writes_nothing_on_decision", func(t *testing.T) {
		// The profile row was removed by the profile_missing subtest; the
		// matching profile is restored here. The decision inherits true but the
		// nil coordinator still stops the add before translation.
		require.NoError(t, resume.RecordRootProfileTx(ctx, q, root, "owner", seedProfile))
		err := batchAddRoute(cli, ctx, root, root, items, false, true)
		require.ErrorContains(t, err, "installed coordinator")
		var modes, profiles int
		require.NoError(t, cli.DB().QueryRowContext(ctx, `SELECT count(*) FROM batch_resume_roots`).Scan(&modes))
		require.NoError(t, cli.DB().QueryRowContext(ctx, `SELECT count(*) FROM batch_local_question_profiles`).Scan(&profiles))
		require.Equal(t, 1, modes)
		require.Equal(t, 1, profiles)
	})
}

// TestReadOwnerRootQuestionsScopeAndFault pins the ONE owner-scoped reader
// behind the served exact-questions route: the owner session sees its
// assigned question actionable, a reached prior hop read-only, a foreign
// principal nothing, and an unreadable row is an error, never a list.
func TestReadOwnerRootQuestionsScopeAndFault(t *testing.T) {
	conn, ctx, root := localFixture(t)
	seedOwnerChain(t, ctx, conn)
	ref := publishQuestion(t, ctx, conn, "root1", "call-ow1", "Which port?", []string{"8080"}, 0)

	qs, truncated, err := ReadOwnerRootQuestions(ctx, conn, "owner", root, BatchQuestionListCap)
	require.NoError(t, err)
	require.False(t, truncated)
	require.Len(t, qs, 1)
	require.Equal(t, ref.NodeID, qs[0].NodeID)
	require.True(t, qs[0].Actionable, "the persisted route assigns the owner session")
	require.False(t, qs[0].ReadOnly)

	foreign, _, err := ReadOwnerRootQuestions(ctx, conn, "someone-else", root, BatchQuestionListCap)
	require.NoError(t, err)
	require.Empty(t, foreign, "a foreign principal sees nothing")

	require.NoError(t, resume.ForwardQuestion(ctx, conn, resume.RouteAssignment{
		Ref: ref, ExpectedRevision: 1, Assignee: resume.RoutePrincipal{Kind: "session", ID: "owner-parent"},
		EndpointKind: resume.EndpointParentBatch, Reason: "escalate", At: 120,
	}, resume.RoutePrincipal{Kind: "session", ID: "owner"}))
	prior, _, err := ReadOwnerRootQuestions(ctx, conn, "owner", root, BatchQuestionListCap)
	require.NoError(t, err)
	require.Len(t, prior, 1)
	require.False(t, prior[0].Actionable, "a reached prior hop is not actionable")
	require.True(t, prior[0].ReadOnly)

	_, err = conn.ExecContext(ctx, `UPDATE batch_questions SET options_json='{broken' WHERE root_id=?`, root)
	require.NoError(t, err)
	broken, _, err := ReadOwnerRootQuestions(ctx, conn, "owner-parent", root, BatchQuestionListCap)
	require.Error(t, err, "an unreadable row is an error, not a list")
	require.Nil(t, broken)
}

func TestBatchOwnerAnswerRefDeterministicAndOpaque(t *testing.T) {
	t.Parallel()
	ref := BatchOwnerAnswerRef("root-1", "node-1", 7, 2, 9)
	require.Len(t, ref, 32)
	require.Equal(t, ref, BatchOwnerAnswerRef("root-1", "node-1", 7, 2, 9), "the ref is deterministic")
	for i := 0; i < len(ref); i++ {
		c := ref[i]
		require.True(t, (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'), "URL-safe lowercase hex")
	}
	require.NotContains(t, ref, "root-1")
	require.NotContains(t, ref, "node-1")
	for name, other := range map[string]string{
		"root":     BatchOwnerAnswerRef("root-2", "node-1", 7, 2, 9),
		"node":     BatchOwnerAnswerRef("root-1", "node-2", 7, 2, 9),
		"token":    BatchOwnerAnswerRef("root-1", "node-1", 8, 2, 9),
		"sequence": BatchOwnerAnswerRef("root-1", "node-1", 7, 3, 9),
		"revision": BatchOwnerAnswerRef("root-1", "node-1", 7, 2, 10),
	} {
		require.NotEqual(t, ref, other, name)
	}
}

func TestReadOwnerAnswerStatusLifecycleAndIsolation(t *testing.T) {
	conn, ctx, root := localFixture(t)
	seedOwnerChain(t, ctx, conn)
	ref := publishQuestion(t, ctx, conn, "root1", "call-1", "Which port?", nil, 0)
	receipt, err := resume.Accept(ctx, conn, resume.AnswerInput{
		Ref: ref, Text: "8080", ActorSessionID: "owner", ActorKind: "session",
		RouteRevision: 1, AcceptedRevision: 1, AcceptedAt: 200,
	})
	require.NoError(t, err)
	answerRef := BatchOwnerAnswerRef(root, ref.NodeID, ref.Token, ref.Sequence, receipt.AcceptedRevision)

	status, err := ReadOwnerAnswerStatus(ctx, conn, "owner", root, ref.NodeID, answerRef)
	require.NoError(t, err)
	require.Equal(t, "accepted", status.State)
	require.False(t, status.Delivered)
	require.Zero(t, status.ConsumedRevision)

	// A second question on another node, answered but not consumed.
	seedChild(t, ctx, conn, "n2")
	ref2 := publishQuestion(t, ctx, conn, "n2", "call-2", "Deploy?", nil, 0)
	receipt2, err := resume.Accept(ctx, conn, resume.AnswerInput{
		Ref: ref2, Text: "yes", ActorSessionID: "owner", ActorKind: "session",
		RouteRevision: 1, AcceptedRevision: 1, AcceptedAt: 201,
	})
	require.NoError(t, err)
	answerRef2 := BatchOwnerAnswerRef(root, ref2.NodeID, ref2.Token, ref2.Sequence, receipt2.AcceptedRevision)

	// Consume the FIRST answer only: its status is delivered with the store's
	// consuming revision; the second stays accepted.
	_, err = db.New(conn).CreateMessage(ctx, db.CreateMessageParams{
		ID: "tool-result-1", SessionID: "child", Role: "tool",
		Parts: `[{"type":"tool_result","data":{"tool_call_id":"call-1","content":"8080"}}]`,
	})
	require.NoError(t, err)
	_, err = resume.Consume(ctx, conn, ref, "tool-result-1", 5)
	require.NoError(t, err)
	status, err = ReadOwnerAnswerStatus(ctx, conn, "owner", root, ref.NodeID, answerRef)
	require.NoError(t, err)
	require.Equal(t, "delivered", status.State)
	require.True(t, status.Delivered)
	require.Equal(t, int64(5), status.ConsumedRevision)
	other, err := ReadOwnerAnswerStatus(ctx, conn, "owner", root, ref2.NodeID, answerRef2)
	require.NoError(t, err)
	require.Equal(t, "accepted", other.State, "another question's receipt is never read")
	require.False(t, other.Delivered)

	// Foreign owner, foreign ref and unknown ref are the same typed unknown.
	for _, tc := range []struct {
		name, owner string
		node, ref   string
	}{
		{"foreign-owner", "stranger", ref.NodeID, answerRef},
		{"unknown-ref", "owner", ref.NodeID, "00000000000000000000000000000000"},
		{"foreign-node", "owner", "no-such-node", answerRef},
	} {
		_, err := ReadOwnerAnswerStatus(ctx, conn, tc.owner, root, tc.node, tc.ref)
		require.ErrorIs(t, err, resume.ErrUnknownQuestion, tc.name)
	}

	// The store's phases classify the non-delivered states.
	_, err = conn.ExecContext(ctx, `UPDATE batch_questions SET phase='expired', disposition_reason='question_expired' WHERE root_id=? AND node_id=?`, root, ref2.NodeID)
	require.NoError(t, err)
	status, err = ReadOwnerAnswerStatus(ctx, conn, "owner", root, ref2.NodeID, answerRef2)
	require.NoError(t, err)
	require.Equal(t, "expired", status.State)
	_, err = conn.ExecContext(ctx, `UPDATE batch_questions SET phase='cancelled', disposition_reason='stop_requested' WHERE root_id=? AND node_id=?`, root, ref2.NodeID)
	require.NoError(t, err)
	status, err = ReadOwnerAnswerStatus(ctx, conn, "owner", root, ref2.NodeID, answerRef2)
	require.NoError(t, err)
	require.Equal(t, "stopped", status.State)
	_, err = conn.ExecContext(ctx, `UPDATE batch_questions SET phase='answered', disposition_reason='resume_unavailable' WHERE root_id=? AND node_id=?`, root, ref2.NodeID)
	require.NoError(t, err)
	status, err = ReadOwnerAnswerStatus(ctx, conn, "owner", root, ref2.NodeID, answerRef2)
	require.NoError(t, err)
	require.Equal(t, "stale", status.State)
}

// commitAfterAnswerRows runs commit before the first single-row read that
// follows the answer rows, where a second statement sees a newer store.
type commitAfterAnswerRows struct {
	*sql.DB
	rowsRead bool
	commit   func()
}

func (h *commitAfterAnswerRows) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	h.rowsRead = true
	return h.DB.QueryContext(ctx, query, args...)
}

func (h *commitAfterAnswerRows) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	if h.rowsRead && h.commit != nil {
		h.commit()
		h.commit = nil
	}
	return h.DB.QueryRowContext(ctx, query, args...)
}

// Fails if the question is read by a statement of its own: a delivery committed
// in between reports "stale" and ends an answer wait as undelivered.
func TestReadOwnerAnswerStatusIsOneSnapshot(t *testing.T) {
	conn, ctx, root := localFixture(t)
	seedOwnerChain(t, ctx, conn)
	ref := publishQuestion(t, ctx, conn, "root1", "call-snap", "Which port?", nil, 0)
	receipt, err := resume.Accept(ctx, conn, resume.AnswerInput{
		Ref: ref, Text: "8080", ActorSessionID: "owner", ActorKind: "session",
		RouteRevision: 1, AcceptedRevision: 1, AcceptedAt: 200,
	})
	require.NoError(t, err)
	answerRef := BatchOwnerAnswerRef(root, ref.NodeID, ref.Token, ref.Sequence, receipt.AcceptedRevision)
	consume := func() {
		_, err := db.New(conn).CreateMessage(ctx, db.CreateMessageParams{
			ID: "tool-result-snap", SessionID: "child", Role: "tool",
			Parts: `[{"type":"tool_result","data":{"tool_call_id":"call-snap","content":"8080"}}]`,
		})
		require.NoError(t, err)
		_, err = resume.Consume(ctx, conn, ref, "tool-result-snap", 5)
		require.NoError(t, err)
	}
	hooked := &commitAfterAnswerRows{DB: conn, commit: consume}

	status, err := ReadOwnerAnswerStatus(ctx, hooked, "owner", root, ref.NodeID, answerRef)
	require.NoError(t, err)
	require.True(t, hooked.rowsRead, "the reader went through the hooked handle")
	require.Equal(t, "accepted", status.State, "one read sees one moment of the store")

	if hooked.commit != nil {
		consume()
	}
	status, err = ReadOwnerAnswerStatus(ctx, conn, "owner", root, ref.NodeID, answerRef)
	require.NoError(t, err)
	require.True(t, status.Delivered)
}
