package appbatch

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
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
		got := exactOrLegacySink(false, legacy, build(&built, nil))
		require.Same(t, legacy, got)
		require.Zero(t, built, "the opt-in OFF attempts no exact build")
	})
	t.Run("on installs the exact sink", func(t *testing.T) {
		var built int
		got := exactOrLegacySink(true, legacy, build(&built, nil))
		require.Same(t, exact, got)
		require.Equal(t, 1, built)
	})
	t.Run("on keeps the legacy sink when the build fails closed", func(t *testing.T) {
		var built int
		got := exactOrLegacySink(true, legacy, build(&built, errors.New("park half unavailable")))
		require.Same(t, legacy, got)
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
