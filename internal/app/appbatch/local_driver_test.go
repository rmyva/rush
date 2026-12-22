package appbatch

// PORT-E local attach fixtures: everything is written through PRODUCTION
// paths. The parked root is seeded by driving a real jobbatch.Engine and
// committing every transition through the real sessionbatch.NewBatchCommitHook
// (the ONLY writer of the park ledger), then the real resume primitives
// (Publish, RecordJoin, RecordRootMode, RecordRootProfile, CommitHandoff).

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/batchdispatch"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/db/storepath"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

// ---- connections -----------------------------------------------------------

// openSeedDB opens the real migrated store pool for seeding. Its Close
// cleanup registers FIRST so LIFO runs the runtime-gate release before the
// store closes.
func openSeedDB(t *testing.T, dir string) *sql.DB {
	t.Helper()
	conn, err := db.Connect(t.Context(), dir)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.ReleaseConn(conn) })
	return conn
}

// openRawWriter opens one INDEPENDENT physical writer connection with the
// production writer pragmas. Its Close cleanup registers before any runtime
// cleanup so LIFO releases the runtime gate first.
func openRawWriter(t *testing.T, dir string) *sql.DB {
	t.Helper()
	conn, err := sql.Open("sqlite", storepath.DataDirPath(dir, storepath.ActiveFilename)+
		"?_pragma=busy_timeout(10000)&_txlock=immediate&_pragma=foreign_keys(ON)")
	require.NoError(t, err)
	conn.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// ---- executor stub ---------------------------------------------------------

// localTestExecution reports an interrupted result exactly once on Stop.
type localTestExecution struct {
	once   sync.Once
	report func(jobbatch.Result)
}

func (e *localTestExecution) Stop(context.Context) error {
	e.once.Do(func() { e.report(jobbatch.Result{State: jobbatch.StateInterrupted}) })
	return nil
}

// localTestExecutor records every Start so tests can pin ZERO dispatch on
// attach (dormant import), and settles busy-runner submissions on cleanup.
type localTestExecutor struct {
	starts  atomic.Int32
	mu      sync.Mutex
	reports map[jobbatch.ID]func(jobbatch.Result)
}

func (e *localTestExecutor) Start(_ context.Context, l jobbatch.Launch, report func(jobbatch.Result)) (jobbatch.Execution, error) {
	e.starts.Add(1)
	e.mu.Lock()
	e.reports[l.ID] = report
	e.mu.Unlock()
	return &localTestExecution{report: report}, nil
}

// settle reports every started leaf interrupted so a Runner drain completes.
func (e *localTestExecutor) settle() {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, report := range e.reports {
		report(jobbatch.Result{State: jobbatch.StateInterrupted})
	}
	e.reports = map[jobbatch.ID]func(jobbatch.Result){}
}

// ---- installed host fixture ------------------------------------------------

// localHost is one fully installed App-side batch runtime on one data dir.
type localHost struct {
	dir       string
	conn      *sql.DB
	cli       BatchCLIParams
	params    InstallParams
	rt        *BatchRuntime
	install   *agent.BatchInstall
	hostStore *sessionhosts.HostStore
	ownerKey  *Owner
	exec      *localTestExecutor
}

func newLocalHost(t *testing.T, dir, ownerSession, registryID string) *localHost {
	t.Helper()
	exec := &localTestExecutor{reports: map[jobbatch.ID]func(jobbatch.Result){}}
	host := newLocalHostExec(t, dir, ownerSession, registryID, exec, exec.settle)
	host.exec = exec
	return host
}

// newLocalHostExec is newLocalHost with an injected executor (PORT-F drive
// fixtures): settle runs at cleanup and host.exec stays nil.
func newLocalHostExec(t *testing.T, dir, ownerSession, registryID string, exec jobbatch.Executor, settle func()) *localHost {
	t.Helper()
	conn := openRawWriter(t, dir) // cleanup registers FIRST
	queries := db.New(conn)
	messages := message.NewService(queries)
	sessions := coresession.NewService(queries, conn)
	ownerKey := &Owner{}
	var rt *BatchRuntime
	var install *agent.BatchInstall
	var ingress agent.BatchWorkIngress
	var wake *TimeoutWakeDispatcher
	cli := BatchCLIParams{
		DB:                  func() *sql.DB { return conn },
		DBConns:             func() []*sql.DB { return []*sql.DB{conn} },
		ReadDB:              func() *sql.DB { return conn },
		DataDir:             func() string { return dir },
		Owner:               func() *Owner { return ownerKey },
		Messages:            func() message.Service { return messages },
		Sessions:            func() coresession.Service { return sessions },
		Coord:               func() agent.Coordinator { return nil },
		BatchRuntime:        func() *BatchRuntime { return rt },
		BatchInstall:        func() *agent.BatchInstall { return install },
		BatchWorkIngress:    func() agent.BatchWorkIngress { return ingress },
		BatchTimeoutWake:    func() *TimeoutWakeDispatcher { return wake },
		SetBatchTimeoutWake: func(w *TimeoutWakeDispatcher) { wake = w },
		// Fixture questions are dated 1970: only an explicit pass may expire them.
		MaintenanceBounds: func() MaintenanceBounds { return MaintenanceBounds{Interval: time.Hour} },
	}
	params := InstallParams{
		CLI: cli,
		ParkResume: ParkResumeInstall{
			Enable:        true,
			Endpoint:      childagent.ResumeEndpoint{Kind: "local-test", Address: "127.0.0.1:0", Authenticated: true},
			RouteRevision: 7,
		},
		HostEnsure:             func(ctx context.Context) (string, error) { return BatchHostEnsure(cli, ctx) },
		HostRelease:            func(ctx context.Context) error { return BatchHostRelease(cli, ctx) },
		HostReleaseKeepLock:    func() {},
		DrainResidual:          func() {},
		HandleFaultOutput:      func(error) {},
		ReleaseWriter:          func() error { return nil },
		FinalizationAuth:       func() *agent.FinalizationAuthorityRegistry { return nil },
		GetBatchHeldAnswerSink: func() agent.BatchHeldAnswerSink { return nil },
		SetBatchHeldAnswerSink: func(agent.BatchHeldAnswerSink) {},
		SetBatchWorkIngress:    func(v agent.BatchWorkIngress) { ingress = v },
		SetBatchModelControl:   func(agent.BatchModelControl) {},
		SetBatchLiveReader:     func(*session.BatchLiveReader) {},
		SetBatchRuntime:        func(r *BatchRuntime) { rt = r },
		SetBatchInstall:        func(i *agent.BatchInstall) { install = i },
		InstallDepsHook: func(deps *agent.BatchInstallDeps) {
			deps.Registries = agent.NewBatchLeafRegistryStore()
			if registryID != "" {
				// The fixture host has no coordinator, so its toolset is pre-pinned.
				leaf := fantasy.NewAgentTool("view", "", func(context.Context, struct{}, fantasy.ToolCall) (fantasy.ToolResponse, error) {
					return fantasy.NewTextResponse("ok"), nil
				})
				_ = deps.Registries.Register(registryID, toolwrap.NewPolicyToolBuild([]fantasy.AgentTool{leaf}).Leaves)
			}
			deps.Executor = exec
		},
	}
	require.NoError(t, InstallRuntime(params, t.Context()))
	require.NotNil(t, install)
	require.NotNil(t, install.Runner)
	hostStore := BatchHostStore(cli)
	require.NotNil(t, hostStore)
	hostID := hostStore.HostID()
	require.NotEmpty(t, hostID, "InstallRuntime registers the host identity up front")
	t.Cleanup(func() {
		settle()
		StopBatchMaintenance(cli)
		ReleaseBatchRuntimeGate(params, context.Background(), false, func(error) {})
		// An imported resting root makes the drain fault-fence and retain the
		// host identity ("caller must exit"); a test process instead releases
		// the retained OS host lock so the temp dir can be removed.
		_ = BatchHostRelease(cli, context.Background())
	})
	return &localHost{dir: dir, conn: conn, cli: cli, params: params, rt: rt, install: install, hostStore: hostStore, ownerKey: ownerKey}
}

// ---- role contracts --------------------------------------------------------

func localRole(t *testing.T, name string) *coresession.RoleContract {
	t.Helper()
	role := &coresession.RoleContract{
		Version: coresession.RoleContractVersion,
		Name:    name,
		Model:   coresession.ModelCfg{Provider: "local", Model: "test"},
	}
	require.NoError(t, role.Validate())
	return role
}

// ---- disk stub -------------------------------------------------------------

// localDiskStub passes tools.HasDiskProvider and is not the OS disk, so it is
// registrable; it is never called (attach never dispatches).
type localDiskStub struct{ tools.DiskProvider }

// ---- parked-root seeding ---------------------------------------------------

type localSeedOpts struct {
	skipProfile bool
	wrongScope  bool
	noHandoff   bool
}

// seedLocalParkedRoot builds one production-written parked root: sessions,
// messages, an Engine-driven tree committed through the REAL batch commit
// hook (the only park-ledger writer), a published question, a parent join,
// role contracts, the agent-depth quota, the portable stamp and the handoff.
// Returns the leaf node id.
func seedLocalParkedRoot(t *testing.T, dir string, seedConn *sql.DB, owner, child, root, oldHost, oldRunner, bindingID string, role *coresession.RoleContract, opts localSeedOpts) string {
	t.Helper()
	ctx := t.Context()
	q := db.New(seedConn)
	for _, id := range []string{owner, child} {
		_, err := q.CreateSession(ctx, db.CreateSessionParams{ID: id, Title: id})
		require.NoError(t, err)
	}
	// The delegation link requires the child session's parent to name the owner.
	_, err := seedConn.ExecContext(ctx,
		"UPDATE sessions SET parent_session_id = ? WHERE id = ?", owner, child)
	require.NoError(t, err)
	childParts := `[{"type":"tool_call","data":{"id":"call-1","name":"ask_question","input":"{}","provider_executed":false,"finished":true}}]`
	_, err = q.CreateMessage(ctx, db.CreateMessageParams{ID: "child-msg", SessionID: child, Role: "assistant", Parts: childParts})
	require.NoError(t, err)
	ownerParts := `[{"type":"tool_call","data":{"id":"call-j","name":"agent","input":"{}","provider_executed":false,"finished":true}}]`
	_, err = q.CreateMessage(ctx, db.CreateMessageParams{ID: "owner-msg", SessionID: owner, Role: "assistant", Parts: ownerParts})
	require.NoError(t, err)

	payload := batchexec.LeafPayload{
		Tool: "view", ToolCallID: "call-1", SessionID: owner,
		Input:      json.RawMessage(`{"path":"x"}`),
		RegistryID: "reg-1",
		Policy: &batchexec.PolicyContext{
			RegistryID: "reg-1", DiskBindingID: bindingID, DiskProvider: bindingID != "",
			RoleContract: role.Clone(), RestrictedToolset: "reg-1",
		},
		QuestionRoute: true,
	}
	payloadJSON, err := json.Marshal(payload)
	require.NoError(t, err)
	spec := jobbatch.Spec{Batch: &jobbatch.BatchSpec{
		Mode: jobbatch.ModeParallel, Notify: jobbatch.NotifyAll,
		Items: []jobbatch.Spec{{Task: &jobbatch.TaskSpec{Kind: batchdispatch.KindGeneric, Payload: payloadJSON}}},
	}}
	store := sessionbatch.NewBatchStore(seedConn)
	hook := sessionbatch.NewBatchCommitHook(store, coresession.BatchCommitIdentity{Host: oldHost, Runner: oldRunner, Owner: owner})
	engine, err := jobbatch.NewEngine(jobbatch.Limits{MaxConcurrent: 4, MaxDepth: 8, MaxNodes: 32})
	require.NoError(t, err)
	apply := func(ev jobbatch.Event) jobbatch.Transition {
		tr, aerr := engine.Apply(ev)
		require.NoError(t, aerr)
		require.NoError(t, hook(ctx, tr))
		return tr
	}
	apply(jobbatch.Event{Type: jobbatch.EventSubmit, Root: jobbatch.ID(root), Ref: "call-root", Spec: spec})
	leafID := jobbatch.ID(root) + ".1"
	v, ok := engine.View(leafID)
	require.True(t, ok, "the batch leaf exists after submit")
	require.NotZero(t, v.Token)
	apply(jobbatch.Event{Type: jobbatch.EventStarted, Node: leafID, Token: v.Token})
	require.NoError(t, store.BatchBindChildSession(ctx, owner, oldHost, oldRunner, root, string(leafID), v.Token, child))
	_, err = resume.Publish(ctx, seedConn, resume.Ask{
		RootID: root, NodeID: string(leafID), OwnerSessionID: owner, Token: int64(v.Token),
		AttemptOrdinal: 1, ChildSessionID: child, AssistantMessageID: "child-msg",
		ToolCallID: "call-1", CallPosition: 0, QuestionText: "which port?",
		RouteRevision: 7, RoutePrincipalKind: "human", RoutePrincipalID: "human-1",
		RouteReason: "local test", CreatedAt: 20,
	})
	require.NoError(t, err)
	apply(jobbatch.Event{Type: jobbatch.EventParkPublished, Node: leafID, Token: v.Token, Seq: 1})
	apply(jobbatch.Event{Type: jobbatch.EventParkAcknowledged, Node: leafID, Token: v.Token, Seq: 1})
	_, err = resume.EffectRecorder{Conn: seedConn}.RecordJoin(ctx, resume.Join{
		JoinKey: resume.JoinKey{OwnerSessionID: owner, AssistantMessageID: "owner-msg", ToolCallID: "call-j", CallPosition: 0},
		RootID:  root, NodeID: string(leafID), Token: int64(v.Token), ChildSessionID: child,
		HistoryCursor: 0, At: 30,
	})
	require.NoError(t, err)

	sessions := coresession.NewService(db.New(seedConn), seedConn)
	require.NoError(t, sessions.(coresession.SessionRoleContractStore).BindSessionRoleContract(ctx, owner, role.Clone()))
	require.NoError(t, sessions.(coresession.SessionRootRoleContractStore).BindRootRoleContract(ctx, owner, "logical-1", role.Clone()))
	if bindingID != "" {
		require.NoError(t, sessions.(coresession.SessionExecutionRequirementStore).
			StoreSessionExecutionRequirement(ctx, owner, coresession.SessionExecutionRequirement{BindingID: bindingID}))
	}
	_, err = seedConn.ExecContext(ctx,
		"INSERT INTO session_agent_depth(session_id, remaining_depth) VALUES (?, 3)", owner)
	require.NoError(t, err)

	if !opts.skipProfile {
		principal, perr := LocalOperatorPrincipalChecked()
		require.NoError(t, perr)
		scopeKey, serr := durableScopeKey(dir)
		require.NoError(t, serr)
		profile := resume.RootProfile{
			ProfileVersion: resume.ProfileVersionV1, EndpointKind: resume.ProfileEndpointInvokingProcess,
			PrincipalKind: resume.ProfilePrincipalHuman, PrincipalID: principal.ID,
			ScopeKey: scopeKey, CreatedAt: 42,
		}
		if opts.wrongScope {
			profile.ScopeKey = "wrong-scope"
		}
		require.NoError(t, resume.RecordRootMode(ctx, seedConn, root, resume.ModeResumable, "hash-r1"))
		require.NoError(t, resume.RecordRootProfileTx(ctx, db.New(seedConn), root, owner, profile))
	}
	if !opts.noHandoff {
		var seq int64
		require.NoError(t, seedConn.QueryRowContext(ctx,
			"SELECT root_sequence FROM batch_nodes WHERE node_id = ?", root).Scan(&seq))
		_, err = resume.CommitHandoff(ctx, seedConn, resume.Handoff{
			RootID: root, Owner: owner, Host: oldHost, Runner: oldRunner,
			// Fresh: the host's maintenance pass expires week-old handoffs.
			ObservedRevision: seq, Now: nowUnix(),
		})
		require.NoError(t, err)
	}
	return string(leafID)
}

// ---- deterministic full-store dump ------------------------------------------

// localDumpStore renders EVERY column of EVERY row of EVERY user table
// deterministically; equal strings = byte-identical store. Rows that mention
// an exclude marker are skipped: a live Runner under test (the busy-runner case)
// keeps committing its OWN root's lifecycle (starting -> running) asynchronously.
func localDumpStore(t *testing.T, conn *sql.DB, exclude ...string) string {
	t.Helper()
	ctx := t.Context()
	names, err := conn.QueryContext(ctx,
		"SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
	require.NoError(t, err)
	defer names.Close()
	var tables []string
	for names.Next() {
		var name string
		require.NoError(t, names.Scan(&name))
		if strings.HasPrefix(name, "sqlite_") {
			continue
		}
		tables = append(tables, name)
	}
	require.NoError(t, names.Err())
	var b strings.Builder
	for _, table := range tables {
		fmt.Fprintf(&b, "table %s\n", table)
		func() {
			rows, qerr := conn.QueryContext(ctx, fmt.Sprintf("SELECT * FROM %q ORDER BY rowid", table))
			require.NoError(t, qerr)
			defer rows.Close()
			cols, _ := rows.Columns()
			vals := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			for rows.Next() {
				require.NoError(t, rows.Scan(ptrs...))
				var rb strings.Builder
				for i, v := range vals {
					if i > 0 {
						rb.WriteString("\x1f")
					}
					if bb, ok := v.([]byte); ok {
						rb.Write(bb)
					} else {
						fmt.Fprintf(&rb, "%v", v)
					}
				}
				rb.WriteString("\x1e")
				if !localRowExcluded(rb.String(), exclude) {
					b.WriteString(rb.String())
				}
			}
			require.NoError(t, rows.Err())
		}()
	}
	return b.String()
}

// localRowExcluded reports whether a rendered row mentions an exclude marker.
func localRowExcluded(row string, exclude []string) bool {
	for _, marker := range exclude {
		if strings.Contains(row, marker) {
			return true
		}
	}
	return false
}

// localAdoptionRow reads the adoption claim of one root.
func localAdoptionRow(t *testing.T, conn *sql.DB, root string) (claim string, epoch int64) {
	t.Helper()
	require.NoError(t, conn.QueryRowContext(t.Context(),
		"SELECT claim_host_id, epoch FROM batch_adoptions WHERE root_id = ?", root).Scan(&claim, &epoch))
	return claim, epoch
}

// registerStubBinding registers a non-OS custom disk provider on the host's
// install and returns the minted binding id.
func registerStubBinding(t *testing.T, h *localHost) string {
	t.Helper()
	id, err := h.install.DiskBindings.RegisterProvider(localDiskStub{})
	require.NoError(t, err)
	return id
}

// ghostHostDir creates a hosts/ghost.lock DIRECTORY so any probe of the
// "ghost" host is unknown, never cleanly dead.
func ghostHostDir(t *testing.T, dir string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "hosts", "ghost.lock"), 0o755))
}
