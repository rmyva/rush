package appbatch

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"charm.land/fantasy"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/batchdispatch"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchlife"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

func TestTurnStallCallTimeoutResolvesDefault(t *testing.T) {
	require.Equal(t, 30*time.Minute, TurnStallCallTimeout(nil))
	require.Equal(t, 30*time.Minute, TurnStallCallTimeout(&config.Options{}))
	require.Equal(t, 30*time.Minute, TurnStallCallTimeout(&config.Options{TurnStallTimeoutSeconds: 0}))
	require.Equal(t, 30*time.Minute, TurnStallCallTimeout(&config.Options{TurnStallTimeoutSeconds: -5}))
}

func TestTurnStallCallTimeoutPositiveOverrideSeconds(t *testing.T) {
	require.Equal(t, 45*time.Second, TurnStallCallTimeout(&config.Options{TurnStallTimeoutSeconds: 45}))
	require.Equal(t, 90*time.Minute, TurnStallCallTimeout(&config.Options{TurnStallTimeoutSeconds: 5400}))
}

func TestApplyTurnStallCallTimeoutAssignsCallOptions(t *testing.T) {
	call := &agent.CallOptions{}
	ApplyTurnStallCallTimeout(call, nil)
	require.Equal(t, 30*time.Minute, call.TurnStallTimeout)

	call = &agent.CallOptions{}
	ApplyTurnStallCallTimeout(call, &config.Options{TurnStallTimeoutSeconds: 90})
	require.Equal(t, 90*time.Second, call.TurnStallTimeout)
}

func TestApplyEffectWiringDefaultOff(t *testing.T) {
	deps := &agent.BatchInstallDeps{}
	p := InstallParams{CLI: BatchCLIParams{DB: func() *sql.DB {
		t.Fatal("default-off must not read the DB writer")
		return nil
	}}}
	require.NoError(t, applyEffectWiring(p, deps))
	require.Nil(t, deps.EffectLedger, "default install passes no ledger")
	require.Nil(t, deps.Adapters)
	require.Error(t, applyEffectWiring(p, &agent.BatchInstallDeps{EffectLedger: resume.EffectRecorder{}}),
		"a hidden ledger without the typed opt-in is refused")
}

func TestApplyEffectWiringExplicitOptIn(t *testing.T) {
	conn, err := db.Connect(t.Context(), t.TempDir())
	require.NoError(t, err)
	defer func() { require.NoError(t, db.ReleaseConn(conn)) }()
	registry := batchexec.NewAdapterRegistry()
	deps := &agent.BatchInstallDeps{}
	p := InstallParams{
		Effects: EffectInstall{Enable: true, Adapters: registry},
		CLI:     BatchCLIParams{DB: func() *sql.DB { return conn }},
	}
	require.NoError(t, applyEffectWiring(p, deps))
	require.NotNil(t, deps.EffectLedger)
	require.Same(t, registry, deps.Adapters)
	_, ok := deps.EffectLedger.(resume.EffectRecorder)
	require.True(t, ok, "the App DB writer backs the durable recorder")
}

func installedEffectRuntime(t *testing.T, optIn bool, adapters *batchexec.AdapterRegistry) (BatchCLIParams, *BatchRuntime, *agent.BatchInstall) {
	t.Helper()
	ctx := t.Context()
	dir := t.TempDir()
	conn, err := db.Connect(ctx, dir)
	require.NoError(t, err)
	require.NoError(t, func() error {
		_, err := db.New(conn).CreateSession(ctx, db.CreateSessionParams{ID: "owner", Title: "owner"})
		return err
	}())
	owner := &Owner{}
	queries := db.New(conn)
	messages := message.NewService(queries)
	sessions := coresession.NewService(queries, conn)
	var runtime *BatchRuntime
	var install *agent.BatchInstall
	var ingress agent.BatchWorkIngress
	var wake *TimeoutWakeDispatcher
	cli := BatchCLIParams{
		DB:                  func() *sql.DB { return conn },
		DBConns:             func() []*sql.DB { return []*sql.DB{conn} },
		ReadDB:              func() *sql.DB { return conn },
		DataDir:             func() string { return dir },
		Owner:               func() *Owner { return owner },
		Messages:            func() message.Service { return messages },
		Sessions:            func() coresession.Service { return sessions },
		Coord:               func() agent.Coordinator { return nil },
		BatchRuntime:        func() *BatchRuntime { return runtime },
		BatchInstall:        func() *agent.BatchInstall { return install },
		BatchWorkIngress:    func() agent.BatchWorkIngress { return ingress },
		BatchTimeoutWake:    func() *TimeoutWakeDispatcher { return wake },
		SetBatchTimeoutWake: func(w *TimeoutWakeDispatcher) { wake = w },
	}
	p := InstallParams{
		CLI:                    cli,
		Effects:                EffectInstall{Enable: optIn, Adapters: adapters},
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
		SetBatchRuntime:        func(r *BatchRuntime) { runtime = r },
		SetBatchInstall:        func(i *agent.BatchInstall) { install = i },
		InstallDepsHook: func(deps *agent.BatchInstallDeps) {
			registries := agent.NewBatchLeafRegistryStore()
			leaf := fantasy.NewAgentTool("view", "", func(context.Context, struct{}, fantasy.ToolCall) (fantasy.ToolResponse, error) {
				return fantasy.NewTextResponse("ok"), nil
			})
			require.NoError(t, registries.Register("owner", toolwrap.NewPolicyToolBuild([]fantasy.AgentTool{leaf}).Leaves))
			deps.Registries = registries
		},
	}
	require.NoError(t, InstallRuntime(p, ctx))
	require.NotNil(t, runtime)
	require.NotNil(t, install)
	require.NotNil(t, install.Runner)
	t.Cleanup(func() {
		StopBatchMaintenance(cli)
		ReleaseBatchRuntimeGate(p, context.Background(), false, func(error) {})
		require.NoError(t, db.ReleaseConn(conn))
	})
	return cli, runtime, install
}

func installedEffectSpec(t *testing.T) jobbatch.Spec {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"tool": "view", "tool_call_id": "call-1", "session_id": "owner",
		"input": map[string]any{"path": "x"},
	})
	require.NoError(t, err)
	return jobbatch.Spec{Task: &jobbatch.TaskSpec{Kind: batchdispatch.KindGeneric, Payload: payload}}
}

func TestInstallRuntimeTypedEffectOptIn(t *testing.T) {
	registry := batchexec.NewAdapterRegistry()
	require.NoError(t, registry.Register(batchexec.AdapterRegistration{
		Family: batchdispatch.KindGeneric, Tool: "view", Version: batchexec.BuiltinAdapterVersion,
		Replay: batchexec.EffectReceiverDedup,
		Lookup: func(context.Context, string, string) (jobbatch.Result, bool, error) {
			return jobbatch.Result{}, false, nil
		},
		Execute: func(context.Context, string, string) (jobbatch.Result, error) {
			return jobbatch.Result{}, errors.New("receiver execute failed")
		},
		Retry: func(context.Context, string, string) (jobbatch.Result, error) {
			return jobbatch.Result{}, errors.New("receiver retry must not run")
		},
	}))

	t.Run("default-off", func(t *testing.T) {
		cli, _, install := installedEffectRuntime(t, false, nil)
		conn := cli.DB()
		root := jobbatch.ID(uuid.NewString())
		_, err := install.RunnerHandle.Submit(t.Context(), jobbatch.SubmitRequest{
			Root: root, Spec: installedEffectSpec(t), Ref: "call-1",
		})
		require.NoError(t, err)
		waitInstalledTerminal(t, conn, root)
		var count int
		require.NoError(t, conn.QueryRowContext(t.Context(),
			`SELECT count(*) FROM batch_effect_operations`).Scan(&count))
		require.Zero(t, count, "default OFF writes no effect operation")
	})

	t.Run("typed-opt-in", func(t *testing.T) {
		cli, _, install := installedEffectRuntime(t, true, registry)
		conn := cli.DB()
		root := jobbatch.ID(uuid.NewString())
		_, err := install.RunnerHandle.Submit(t.Context(), jobbatch.SubmitRequest{
			Root: root, Spec: installedEffectSpec(t), Ref: "call-1",
		})
		require.NoError(t, err)
		state, code := waitInstalledTerminal(t, conn, root)
		require.Equal(t, string(jobbatch.StateInterrupted), state)
		require.Equal(t, "effect_unknown", code)
		var opState, decision string
		require.NoError(t, conn.QueryRowContext(t.Context(),
			`SELECT state FROM batch_effect_operations WHERE owner_session_id='owner'`).Scan(&opState))
		require.Equal(t, resume.EffectUnknown, opState)
		require.NoError(t, conn.QueryRowContext(t.Context(),
			`SELECT decision_id FROM batch_effect_decisions`).Scan(&decision))
		require.NotEmpty(t, decision)
	})
}

// markerSink is an identity-only held-answer sink.
type markerSink struct{ agent.BatchHeldAnswerSink }

type noopInjectRunner struct{}

func (noopInjectRunner) Inject(context.Context, jobbatch.ID, json.RawMessage) error { return nil }

func TestExactOrLegacySinkOptIn(t *testing.T) {
	legacy, exact := &markerSink{}, &markerSink{}
	build := func(built *int, err error) func() (agent.BatchHeldAnswerSink, error) {
		return func() (agent.BatchHeldAnswerSink, error) {
			*built++
			return exact, err
		}
	}
	t.Run("off never builds the exact sink", func(t *testing.T) {
		var built int
		got, err := exactOrLegacySink(false, false, legacy, build(&built, nil))
		require.NoError(t, err)
		require.Same(t, legacy, got)
		require.Zero(t, built, "the opt-in OFF attempts no exact build")
	})
	t.Run("on installs the exact sink", func(t *testing.T) {
		var built int
		got, err := exactOrLegacySink(true, false, legacy, build(&built, nil))
		require.NoError(t, err)
		require.Same(t, exact, got)
		require.Equal(t, 1, built)
	})
	t.Run("on keeps the legacy sink when the build fails closed", func(t *testing.T) {
		var built int
		got, err := exactOrLegacySink(true, false, legacy, build(&built, errors.New("park half unavailable")))
		require.NoError(t, err)
		require.Same(t, legacy, got)
		require.Equal(t, 1, built)
	})
	// PORT-A (task #480): under the attached park-resume profile an exact
	// setup failure is a TYPED install error, never a legacy-sink fallback.
	t.Run("attached profile refuses on exact build failure", func(t *testing.T) {
		var built int
		_, err := exactOrLegacySink(false, true, legacy, build(&built, errors.New("exact half down")))
		require.ErrorIs(t, err, ErrParkResumeIncomplete)
		require.Contains(t, err.Error(), "exact half down")
		require.Equal(t, 1, built)
	})
}

func TestNewExactCapableSinkNeedsParkHalf(t *testing.T) {
	conn, err := db.Connect(t.Context(), t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(conn)) })
	deps := agent.BatchInstallDeps{Store: session.NewBatchStore(conn), Host: "host-exact"}

	_, err = newExactCapableSink(conn, noopInjectRunner{}, deps)
	require.Error(t, err, "production deps leave the park half unassigned: fail closed")

	deps.AgentDeps.Park = childagent.ParkPortFunc(func(context.Context, jobbatch.Event) error { return nil })
	deps.AgentDeps.ParkRegistry = childagent.NewResumeRegistry()
	sink, err := newExactCapableSink(conn, noopInjectRunner{}, deps)
	require.NoError(t, err)
	_, ok := sink.(batchlife.BatchExactQuestionAnswerer)
	require.True(t, ok, "the one binding value carries the exact capability")

	deps.Store = nil
	_, err = newExactCapableSink(conn, noopInjectRunner{}, deps)
	require.Error(t, err, "no batch store: fail closed")
}

func waitInstalledTerminal(t *testing.T, conn *sql.DB, root jobbatch.ID) (string, string) {
	t.Helper()
	store := session.NewBatchStoreWithReader(conn, conn)
	var state, code string
	require.Eventually(t, func() bool {
		view, err := store.Read(t.Context(), "owner", string(root))
		if err != nil {
			return false
		}
		for _, n := range view.Nodes {
			if n.Kind == "task" && (n.State == string(jobbatch.StateInterrupted) || n.State == string(jobbatch.StateFailed) || n.State == string(jobbatch.StateCancelled) || n.State == string(jobbatch.StateCompleted)) {
				state, code = n.State, n.OutcomeCode
				return true
			}
		}
		return false
	}, 10*time.Second, 20*time.Millisecond)
	return state, code
}

// PORT-A (task #480): the attached park-resume install composition. The
// composition is validated BEFORE any launch (a refusal never constructs the
// runtime), the full composition installs with ONE shared registry, the late
// Runner park port and the exact C consume callback wired into the agent
// deps, and the OFF profile installs byte-identically.
func TestParkResumeInstallComposition(t *testing.T) {
	type out struct {
		err    error
		rt     *BatchRuntime
		inst   *agent.BatchInstall
		sinks  []agent.BatchHeldAnswerSink
		wiring *agent.BatchInstallDeps
	}
	run := func(t *testing.T, pr ParkResumeInstall) out {
		var cli BatchCLIParams
		dir, err := os.MkdirTemp("", "porta-t480-install") // best-effort cleanup: a retained host lock may block RemoveAll.
		require.NoError(t, err)
		conn, err := db.Connect(t.Context(), dir)
		require.NoError(t, err)
		t.Cleanup(func() {
			_ = BatchHostRelease(cli, t.Context())
			_ = db.ReleaseConn(conn)
			_ = os.RemoveAll(dir)
		})
		_, err = db.New(conn).CreateSession(t.Context(), db.CreateSessionParams{ID: "owner", Title: "owner"})
		require.NoError(t, err)
		queries := db.New(conn)
		var rt *BatchRuntime
		var inst *agent.BatchInstall
		var wake *TimeoutWakeDispatcher
		res := out{}
		cli = BatchCLIParams{
			DB: func() *sql.DB { return conn }, DBConns: func() []*sql.DB { return []*sql.DB{conn} },
			ReadDB: func() *sql.DB { return conn }, DataDir: func() string { return dir },
			Owner:               func() *Owner { return &Owner{} },
			Messages:            func() message.Service { return message.NewService(queries) },
			Sessions:            func() coresession.Service { return coresession.NewService(queries, conn) },
			Coord:               func() agent.Coordinator { return nil },
			BatchRuntime:        func() *BatchRuntime { return rt },
			BatchInstall:        func() *agent.BatchInstall { return inst },
			BatchWorkIngress:    func() agent.BatchWorkIngress { return nil },
			BatchTimeoutWake:    func() *TimeoutWakeDispatcher { return wake },
			SetBatchTimeoutWake: func(w *TimeoutWakeDispatcher) { wake = w },
		}
		p := InstallParams{
			CLI: cli, ParkResume: pr,
			HostEnsure:             func(ctx context.Context) (string, error) { return BatchHostEnsure(cli, ctx) },
			HostRelease:            func(ctx context.Context) error { return BatchHostRelease(cli, ctx) },
			HostReleaseKeepLock:    func() {},
			DrainResidual:          func() {},
			HandleFaultOutput:      func(error) {},
			ReleaseWriter:          func() error { return nil },
			FinalizationAuth:       func() *agent.FinalizationAuthorityRegistry { return nil },
			GetBatchHeldAnswerSink: func() agent.BatchHeldAnswerSink { return nil },
			SetBatchHeldAnswerSink: func(s agent.BatchHeldAnswerSink) { res.sinks = append(res.sinks, s) },
			SetBatchWorkIngress:    func(agent.BatchWorkIngress) {},
			SetBatchModelControl:   func(agent.BatchModelControl) {},
			SetBatchLiveReader:     func(*session.BatchLiveReader) {},
			SetBatchRuntime:        func(r *BatchRuntime) { rt = r },
			SetBatchInstall:        func(i *agent.BatchInstall) { inst = i },
			InstallDepsHook: func(deps *agent.BatchInstallDeps) {
				registries := agent.NewBatchLeafRegistryStore()
				leaf := fantasy.NewAgentTool("view", "", func(context.Context, struct{}, fantasy.ToolCall) (fantasy.ToolResponse, error) {
					return fantasy.NewTextResponse("ok"), nil
				})
				require.NoError(t, registries.Register("owner", toolwrap.NewPolicyToolBuild([]fantasy.AgentTool{leaf}).Leaves))
				deps.Registries = registries
			},
			InstallWiringHook: func(d agent.BatchInstallDeps) { res.wiring = &d },
		}
		res.err = InstallRuntime(p, t.Context())
		if res.err != nil { // release the host identity so TempDir cleanup can remove the lock.
			_ = BatchHostRelease(cli, t.Context())
		}
		res.rt, res.inst = rt, inst
		return res
	}
	endpoint := childagent.ResumeEndpoint{Kind: "runner-process", Address: "127.0.0.1:48001", Authenticated: true}
	// Incomplete composition: the endpoint and the revision (>1) are required
	// together; the refusal happens BEFORE any launch.
	for _, tc := range []struct {
		name string
		pr   ParkResumeInstall
	}{
		{"no endpoint", ParkResumeInstall{Enable: true, RouteRevision: 7}},
		{"unauthenticated endpoint", ParkResumeInstall{Enable: true, Endpoint: childagent.ResumeEndpoint{Kind: "k", Address: "a"}, RouteRevision: 7}},
		{"revision 0", ParkResumeInstall{Enable: true, Endpoint: endpoint}},
		{"revision exactly 1", ParkResumeInstall{Enable: true, Endpoint: endpoint, RouteRevision: 1}},
		{"session principal", ParkResumeInstall{Enable: true, Endpoint: endpoint, RouteRevision: 7, Principal: resume.RoutePrincipal{Kind: "session", ID: "owner"}}},
		{"human without id", ParkResumeInstall{Enable: true, Endpoint: endpoint, RouteRevision: 7, Principal: resume.RoutePrincipal{Kind: "human"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res := run(t, tc.pr)
			require.ErrorIs(t, res.err, ErrParkResumeIncomplete, "typed refusal before any launch")
			require.Nil(t, res.rt, "no runtime constructed on refusal")
			require.Nil(t, res.inst, "no install constructed on refusal")
			require.Empty(t, res.sinks, "no sink bound on refusal")
		})
	}
	// Full composition: the install succeeds and the wiring hook observes the
	// shared registry, the real revision and the endpoint.
	human := resume.RoutePrincipal{Kind: "human", ID: "operator-1"}
	res := run(t, ParkResumeInstall{Enable: true, Endpoint: endpoint, RouteRevision: 7, Principal: human})
	require.NoError(t, res.err)
	require.NotNil(t, res.rt)
	require.NotNil(t, res.inst)
	port := res.inst.ParkResumePort()
	require.NotNil(t, port, "the attached profile records the Runner park port")
	require.True(t, port == childagent.ParkPort(res.inst.RunnerHandle), "the recorded port IS the runner adapter")
	require.NotNil(t, res.wiring, "the wiring hook observed the composed deps")
	require.NotNil(t, res.wiring.ParkResume.Registry, "ONE shared resume registry")
	require.Equal(t, int64(7), res.wiring.ParkResume.RouteRevision)
	require.True(t, res.wiring.ParkResume.Endpoint.Authenticated)
	require.Equal(t, human, res.wiring.ParkResume.Principal, "the human assignee reaches the install")
	require.Len(t, res.sinks, 1, "the exact-capable sink is bound under the attached profile")
	_, onExact := any(res.sinks[0]).(interface {
		AnswerExact(context.Context, string, batchlife.ExactQuestionAddress, string) (batchlife.ExactAnswerResult, error)
	})
	require.True(t, onExact, "the attached profile binds the EXACT answerer capability")
	// The OFF profile installs byte-identically: no wiring, legacy sink path.
	off := run(t, ParkResumeInstall{})
	require.NoError(t, off.err)
	require.NotNil(t, off.rt)
	require.NotNil(t, off.wiring)
	require.False(t, off.wiring.ParkResume.Enable, "OFF profile: no park-resume wiring at all")
	require.Nil(t, off.wiring.ParkResume.Registry)
	require.Len(t, off.sinks, 1, "OFF profile: only the legacy held-answer sink is bound")
	_, offExact := any(off.sinks[0]).(interface {
		AnswerExact(context.Context, string, batchlife.ExactQuestionAddress, string) (batchlife.ExactAnswerResult, error)
	})
	require.False(t, offExact, "OFF profile: the bound sink is NOT the exact answerer")
	require.Nil(t, off.inst.ParkResumePort(), "OFF profile: no park port recorded")
}

// PORT-A (task #480): refuse-before-launch — under the attached profile a
// Runner build failure is the typed refusal BEFORE any Set* hook or
// rt.Start(): no runtime is installed, no sink is bound, and the timeout-wake
// dispatcher is stopped. The test fails if the refusal happens after launch
// (a launched runtime would surface through SetBatchRuntime).
func TestParkResumeInstallRefusesBeforeLaunchOnRunnerBuildFailure(t *testing.T) {
	type out struct {
		err      error
		rt       *BatchRuntime
		inst     *agent.BatchInstall
		sinks    []agent.BatchHeldAnswerSink
		liveRead *session.BatchLiveReader
	}
	run := func(t *testing.T) out {
		var cli BatchCLIParams
		dir, err := os.MkdirTemp("", "porta-t480-refuse")
		require.NoError(t, err)
		conn, err := db.Connect(t.Context(), dir)
		require.NoError(t, err)
		t.Cleanup(func() {
			_ = BatchHostRelease(cli, t.Context())
			_ = db.ReleaseConn(conn)
			_ = os.RemoveAll(dir)
		})
		_, err = db.New(conn).CreateSession(t.Context(), db.CreateSessionParams{ID: "owner", Title: "owner"})
		require.NoError(t, err)
		queries := db.New(conn)
		res := out{}
		var rt *BatchRuntime
		var inst *agent.BatchInstall
		var wake *TimeoutWakeDispatcher
		cli = BatchCLIParams{
			DB: func() *sql.DB { return conn }, DBConns: func() []*sql.DB { return []*sql.DB{conn} },
			ReadDB: func() *sql.DB { return conn }, DataDir: func() string { return dir },
			Owner:               func() *Owner { return &Owner{} },
			Messages:            func() message.Service { return message.NewService(queries) },
			Sessions:            func() coresession.Service { return coresession.NewService(queries, conn) },
			Coord:               func() agent.Coordinator { return nil },
			BatchRuntime:        func() *BatchRuntime { return rt },
			BatchInstall:        func() *agent.BatchInstall { return inst },
			BatchWorkIngress:    func() agent.BatchWorkIngress { return nil },
			BatchTimeoutWake:    func() *TimeoutWakeDispatcher { return wake },
			SetBatchTimeoutWake: func(w *TimeoutWakeDispatcher) { wake = w },
		}
		p := InstallParams{
			CLI: cli,
			ParkResume: ParkResumeInstall{
				Enable:        true,
				Endpoint:      childagent.ResumeEndpoint{Kind: "runner-process", Address: "127.0.0.1:48001", Authenticated: true},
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
			SetBatchHeldAnswerSink: func(s agent.BatchHeldAnswerSink) { res.sinks = append(res.sinks, s) },
			SetBatchWorkIngress:    func(agent.BatchWorkIngress) {},
			SetBatchModelControl:   func(agent.BatchModelControl) {},
			SetBatchLiveReader:     func(*session.BatchLiveReader) { res.liveRead = nil },
			SetBatchRuntime:        func(r *BatchRuntime) { rt = r },
			SetBatchInstall:        func(i *agent.BatchInstall) { inst = i },
			InstallDepsHook: func(deps *agent.BatchInstallDeps) {
				registries := agent.NewBatchLeafRegistryStore()
				leaf := fantasy.NewAgentTool("view", "", func(context.Context, struct{}, fantasy.ToolCall) (fantasy.ToolResponse, error) {
					return fantasy.NewTextResponse("ok"), nil
				})
				require.NoError(t, registries.Register("owner", toolwrap.NewPolicyToolBuild([]fantasy.AgentTool{leaf}).Leaves))
				deps.Registries = registries
				// Force the runner BUILD failure: a non-positive group cap makes
				// jobbatch.NewEngine (inside NewRunner) fail with ErrInvalidSpec.
				deps.Limits = jobbatch.Limits{MaxConcurrent: 4, MaxDepth: 2, MaxNodes: 8, ByGroup: map[string]int{"broken": 0}}
			},
		}
		res.err = InstallRuntime(p, t.Context())
		if res.err != nil {
			_ = BatchHostRelease(cli, t.Context())
		}
		res.rt, res.inst = rt, inst
		return res
	}
	res := run(t)
	require.ErrorIs(t, res.err, ErrParkResumeIncomplete, "typed refusal, not a silent skip")
	require.ErrorIs(t, res.err, jobbatch.ErrInvalidSpec, "the runner build failure is the cause")
	require.Nil(t, res.rt, "refusal BEFORE launch: no runtime was set")
	require.Nil(t, res.inst, "refusal BEFORE launch: no install was set")
	require.Empty(t, res.sinks, "no sink bound on the pre-launch refusal")
}

// PORT-A (task #480): the runnerless LEGACY install control — the Runner
// build failure does NOT refuse the legacy profile: the runtime still starts
// (Start logs the RunnerFactory failure), the sink stays nil and the install
// succeeds byte-identically.
func TestLegacyRunnerlessInstallStillSucceedsWithNilSink(t *testing.T) {
	var cli BatchCLIParams
	dir, err := os.MkdirTemp("", "porta-t480-legacy")
	require.NoError(t, err)
	conn, err := db.Connect(t.Context(), dir)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = BatchHostRelease(cli, t.Context())
		_ = db.ReleaseConn(conn)
		_ = os.RemoveAll(dir)
	})
	_, err = db.New(conn).CreateSession(t.Context(), db.CreateSessionParams{ID: "owner", Title: "owner"})
	require.NoError(t, err)
	queries := db.New(conn)
	var rt *BatchRuntime
	var wake *TimeoutWakeDispatcher
	cli = BatchCLIParams{
		DB: func() *sql.DB { return conn }, DBConns: func() []*sql.DB { return []*sql.DB{conn} },
		ReadDB: func() *sql.DB { return conn }, DataDir: func() string { return dir },
		Owner:               func() *Owner { return &Owner{} },
		Messages:            func() message.Service { return message.NewService(queries) },
		Sessions:            func() coresession.Service { return coresession.NewService(queries, conn) },
		Coord:               func() agent.Coordinator { return nil },
		BatchRuntime:        func() *BatchRuntime { return rt },
		BatchInstall:        func() *agent.BatchInstall { return nil },
		BatchWorkIngress:    func() agent.BatchWorkIngress { return nil },
		BatchTimeoutWake:    func() *TimeoutWakeDispatcher { return wake },
		SetBatchTimeoutWake: func(w *TimeoutWakeDispatcher) { wake = w },
	}
	var sinks []agent.BatchHeldAnswerSink
	p := InstallParams{
		CLI:                    cli, // ParkResume zero = OFF
		HostEnsure:             func(ctx context.Context) (string, error) { return BatchHostEnsure(cli, ctx) },
		HostRelease:            func(ctx context.Context) error { return BatchHostRelease(cli, ctx) },
		HostReleaseKeepLock:    func() {},
		DrainResidual:          func() {},
		HandleFaultOutput:      func(error) {},
		ReleaseWriter:          func() error { return nil },
		FinalizationAuth:       func() *agent.FinalizationAuthorityRegistry { return nil },
		GetBatchHeldAnswerSink: func() agent.BatchHeldAnswerSink { return nil },
		SetBatchHeldAnswerSink: func(s agent.BatchHeldAnswerSink) { sinks = append(sinks, s) },
		SetBatchWorkIngress:    func(agent.BatchWorkIngress) {},
		SetBatchModelControl:   func(agent.BatchModelControl) {},
		SetBatchLiveReader:     func(*session.BatchLiveReader) {},
		SetBatchRuntime:        func(r *BatchRuntime) { rt = r },
		SetBatchInstall:        func(*agent.BatchInstall) {},
		InstallDepsHook: func(deps *agent.BatchInstallDeps) {
			registries := agent.NewBatchLeafRegistryStore()
			leaf := fantasy.NewAgentTool("view", "", func(context.Context, struct{}, fantasy.ToolCall) (fantasy.ToolResponse, error) {
				return fantasy.NewTextResponse("ok"), nil
			})
			require.NoError(t, registries.Register("owner", toolwrap.NewPolicyToolBuild([]fantasy.AgentTool{leaf}).Leaves))
			deps.Registries = registries
			deps.Limits = jobbatch.Limits{MaxConcurrent: 4, MaxDepth: 2, MaxNodes: 8, ByGroup: map[string]int{"broken": 0}} // same build failure, legacy profile
		},
	}
	require.NoError(t, InstallRuntime(p, t.Context()), "legacy runnerless install still succeeds")
	require.NotNil(t, rt, "the legacy runtime still starts")
	require.Empty(t, sinks, "the runnerless legacy install leaves the sink nil")
}
