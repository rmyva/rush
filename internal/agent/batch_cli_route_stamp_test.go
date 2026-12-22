package agent

// The batch CLI intake is the trusted translator for both the served HTTP
// batch intake and the standalone unattended CLI intake. Only the intake —
// never the external spec — decides the answer-route capability: the external
// BatchCLITask parser never sees a question-route field, so the stamp in the
// leaf payload can only come from the builder's own decision. These tests pin
// both directions of that decision.
//
// Production entry points exercised:
//   - NewBatchCLIBuilderWithQuestionRoute (batch_cli.go)
//   - TranslateSpec / translate: the batchLeafPayload stamp.
//
// Oracles: route=false produces a task payload WITHOUT the question_route
// key; route=true produces one WITH question_route == true.
//
// Fixture rules: the same coordinator setup as the bind-gate test — real
// coordinator, no batch actually executed.

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/stretchr/testify/require"
)

func routeStampIngressSetup(t *testing.T) (*coordinator, *batchWorkIngress) {
	t.Helper()
	env := testEnv(t)
	coord := newToolPinningCoordinator(t, env, false)
	coder, ok := coord.cfg.Config().Agents[config.AgentCoder]
	require.True(t, ok)
	coder.AllowedTools = []string{"view"}
	coord.cfg.Config().Agents[config.AgentCoder] = coder
	caps := NewDiskProviderRegistry()
	registries := NewBatchLeafRegistryStore()
	caps.setRegistryDrop(registries.Delete)
	ingress := &batchWorkIngress{registries: registries, diskBindings: caps, caps: caps}
	prevProcess := processBatchBinding.Load()
	t.Cleanup(func() {
		fixtureCoordinatorBatchBindings.Delete(coord)
		processBatchBinding.Store(prevProcess)
	})
	require.NoError(t, BindCoordinatorBatchRuntimeBindings(coord, ingress, nil, caps))
	return coord, ingress
}

func routeStampTranslate(t *testing.T, coord *coordinator, ingress *batchWorkIngress, questionRoute bool) []byte {
	t.Helper()
	builder, err := NewBatchCLIBuilderWithQuestionRoute(coord, ingress, questionRoute)
	require.NoError(t, err)
	spec := jobbatch.Spec{Batch: &jobbatch.BatchSpec{Mode: jobbatch.ModeParallel, Items: []jobbatch.Spec{{Task: &jobbatch.TaskSpec{Payload: json.RawMessage(`{"tool":"view","input":{}}`)}}}}}
	translated, release, err := builder.TranslateSpec(context.Background(), "owner", "message", spec)
	require.NoError(t, err)
	require.NotNil(t, translated.Batch)
	if release != nil {
		release()
	}
	require.Len(t, translated.Batch.Items, 1)
	return []byte(translated.Batch.Items[0].Task.Payload)
}

func TestBatchCLIBuilderUnattendedStampOmitsQuestionRoute(t *testing.T) {
	coord, ingress := routeStampIngressSetup(t)
	payload := routeStampTranslate(t, coord, ingress, false)
	var decoded map[string]any
	require.NoError(t, json.Unmarshal(payload, &decoded))
	require.NotContains(t, decoded, "question_route")
}

func TestBatchCLIBuilderServedStampSetsQuestionRoute(t *testing.T) {
	coord, ingress := routeStampIngressSetup(t)
	payload := routeStampTranslate(t, coord, ingress, true)
	var decoded map[string]any
	require.NoError(t, json.Unmarshal(payload, &decoded))
	route, ok := decoded["question_route"].(bool)
	require.True(t, ok, "question_route key must be present")
	require.True(t, route)
}

// A leaf stored by one process must find its exact toolset in the next one:
// under the stored identity, with the stored tool names, and owned until
// release.
func TestBatchCLIBuilderRestoresStoredRegistry(t *testing.T) {
	coord, ingress := routeStampIngressSetup(t)
	var stored batchexec.LeafPayload
	require.NoError(t, json.Unmarshal(routeStampTranslate(t, coord, ingress, true), &stored))
	require.Equal(t, "view", stored.Policy.RestrictedToolset, "the leaf stores the toolset fingerprint the continuation check compares")
	_, err := ingress.Registry(stored.RegistryID)
	require.Error(t, err, "the old process is gone and so is its registry")

	builder, err := NewBatchCLIBuilder(coord, ingress)
	require.NoError(t, err)
	release, err := builder.RestoreRegistry(t.Context(), "owner", stored.RegistryID, stored.Policy)
	require.NoError(t, err)
	registry, err := ingress.Registry(stored.RegistryID)
	require.NoError(t, err)
	require.True(t, registry.HasToolset(stored.Policy.RestrictedToolset))
	_, err = ingress.ResolveLeaf(stored.RegistryID, "view")
	require.NoError(t, err)
	exec := diskOwnerKey{kind: diskOwnerExecution, instance: "run-1", registryID: stored.RegistryID}
	require.NoError(t, ingress.caps.acquire(exec), "an execution can own the restored toolset")
	ingress.caps.release(exec)
	_, err = builder.RestoreRegistry(t.Context(), "owner", stored.RegistryID, stored.Policy)
	require.ErrorIs(t, err, ErrStoredToolsetUnavailable, "a pinned identity is never replaced")
	_, err = ingress.Registry(stored.RegistryID)
	require.NoError(t, err, "the refused second restore leaves the first one in place")

	release()
	release()
	_, err = ingress.Registry(stored.RegistryID)
	require.Error(t, err)
	owners, constructions := ingress.caps.ownerCounts()
	require.Zero(t, owners)
	require.Zero(t, constructions)
}

func TestBatchCLIBuilderRestoreRefusesChangedToolset(t *testing.T) {
	coord, ingress := routeStampIngressSetup(t)
	var stored batchexec.LeafPayload
	require.NoError(t, json.Unmarshal(routeStampTranslate(t, coord, ingress, true), &stored))
	builder, err := NewBatchCLIBuilder(coord, ingress)
	require.NoError(t, err)
	custom := *stored.Policy
	custom.DiskBindingID = "binding-of-the-old-process"
	coder := coord.cfg.Config().Agents[config.AgentCoder]
	coder.AllowedTools = []string{"view", "ls"}
	coord.cfg.Config().Agents[config.AgentCoder] = coder
	for name, policy := range map[string]*batchexec.PolicyContext{"changed_tools": stored.Policy, "custom_disk": &custom, "no_policy": nil} {
		t.Run(name, func(t *testing.T) {
			_, err := builder.RestoreRegistry(t.Context(), "owner", stored.RegistryID, policy)
			require.ErrorIs(t, err, ErrStoredToolsetUnavailable)
			owners, constructions := ingress.caps.ownerCounts()
			require.Zero(t, owners, "a refusal leaves nothing pinned")
			require.Zero(t, constructions)
		})
	}
}

// Only a timeout the caller declared replaces the shell's own limits; one the
// served intake filled in keeps them.
func TestBatchCLIBuilderDeclaredTimeoutReplacesShellLimits(t *testing.T) {
	coord, ingress := routeStampIngressSetup(t)
	coder := coord.cfg.Config().Agents[config.AgentCoder]
	coder.AllowedTools = []string{"run_command", "view"}
	coord.cfg.Config().Agents[config.AgentCoder] = coder
	builder, err := NewBatchCLIBuilder(coord, ingress)
	require.NoError(t, err)
	leaf := func(payload string, timeout time.Duration) jobbatch.Spec {
		return jobbatch.Spec{Task: &jobbatch.TaskSpec{Payload: json.RawMessage(payload), Timeout: timeout}}
	}
	const run = `{"tool":"run_command","input":{"program":"git"}`
	translated, release, err := builder.TranslateSpec(context.Background(), "owner", "message", jobbatch.Spec{Batch: &jobbatch.BatchSpec{
		Mode: jobbatch.ModeParallel, Items: []jobbatch.Spec{
			leaf(run+`}`, time.Minute),
			leaf(run+`,"default_timeout":true}`, time.Minute),
			leaf(run+`}`, 0),
			leaf(`{"tool":"view","input":{}}`, time.Minute),
		},
	}})
	require.NoError(t, err)
	defer release()
	for i, declared := range []bool{true, false, false, false} {
		var stored batchexec.LeafPayload
		require.NoError(t, json.Unmarshal(translated.Batch.Items[i].Task.Payload, &stored))
		if !declared {
			require.Nil(t, stored.BackgroundJobWallTimeoutSeconds, "item %d", i)
			require.Nil(t, stored.BackgroundJobIdleQuietSeconds, "item %d", i)
			continue
		}
		require.NotNil(t, stored.BackgroundJobWallTimeoutSeconds, "item %d", i)
		require.NotNil(t, stored.BackgroundJobIdleQuietSeconds, "item %d", i)
		require.Zero(t, *stored.BackgroundJobWallTimeoutSeconds)
		require.Zero(t, *stored.BackgroundJobIdleQuietSeconds)
	}
}
