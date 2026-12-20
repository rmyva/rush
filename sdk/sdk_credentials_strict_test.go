package sdk_test

// Strict CredentialSet isolation tests (review-round-1 finding R1-5):
// a CredentialSet that does not cover a smart/fast role must fail
// CLOSED — rejected by validation, or hard-errored by the coordinator —
// BEFORE any provider traffic, so tenant data can never leak onto the
// operator's configured provider through a missing or misspelled role.
// The operator's provider below is a live httptest server: every
// fail-closed test asserts it received zero requests, and the one
// fallback test asserts the AllowConfiguredRoleFallback crossing
// actually lands on the operator's provider, API key and all.

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/sdk"
	"github.com/stretchr/testify/require"
)

// strictHarness wires the operator-vs-tenant provider split used by
// the run-level tests in this file: the operator's provider comes from
// a rush.json in the workspace (config smart/fast), the tenant's from
// a CredentialSet pointing at a different httptest server.
type strictHarness struct {
	client   *sdk.Client
	operator *credentialServer
	tenant   *credentialServer
	workDir  string
}

func newStrictHarness(t *testing.T) *strictHarness {
	t.Helper()
	// Same global-config isolation as
	// TestRunWithCredentialsConcurrentTenantsIsolated: config.Init
	// inside sdk.Open must read only the rush.json written below.
	isolationTmp := t.TempDir()
	t.Setenv("XDG_DATA_HOME", isolationTmp)
	t.Setenv("RUSH_GLOBAL_DATA", isolationTmp)
	isolationConfigDir := filepath.Join(isolationTmp, "config")
	require.NoError(t, os.MkdirAll(isolationConfigDir, 0o755))
	t.Setenv("XDG_CONFIG_HOME", isolationConfigDir)
	t.Setenv("RUSH_GLOBAL_CONFIG", isolationConfigDir)
	t.Setenv("RUSH_PROVIDER_CACHE_ONLY", "1")

	h := &strictHarness{
		operator: newCredentialServer(t, "OPERATOR_PROVIDER_MUST_NOT_BE_HIT"),
		tenant:   newCredentialServer(t, "TENANT_PROVIDER_OK"),
		workDir:  t.TempDir(),
	}
	rushJSON := fmt.Sprintf(`{
  "disable_default_providers": true,
  "providers": {
    "operator": {
      "id": "operator",
      "name": "operator",
      "type": "openai-compat",
      "base_url": %q,
      "api_key": "operator-key",
      "discover_models": false,
      "models": [
        {"id": "operator-model", "name": "operator-model", "context_window": 200000, "default_max_tokens": 1000}
      ]
    }
  },
  "models": {
    "smart": {"provider": "operator", "model": "operator-model"},
    "fast": {"provider": "operator", "model": "operator-model"}
  }
}`, h.operator.srv.URL)
	require.NoError(t, os.WriteFile(filepath.Join(h.workDir, "rush.json"), []byte(rushJSON), 0o644))

	client, err := sdk.Open(context.Background(), sdk.Options{WorkingDir: h.workDir})
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	h.client = client
	return h
}

// strictCreds builds a CredentialSet over the harness's tenant server
// with exactly the given role coverage.
func strictCreds(h *strictHarness, models map[sdk.Role]sdk.ModelChoice, allowFallback bool) sdk.CredentialSet {
	return sdk.CredentialSet{
		Credentials: []sdk.Credential{
			{
				Provider: "tenant-provider",
				Type:     sdk.ProviderTypeOpenAICompat,
				APIKey:   "sk-tenant-strict-secret",
				BaseURL:  h.tenant.srv.URL,
				Models: []sdk.CredentialModel{
					{ID: "tenant-model", ContextWindow: 200000, DefaultMaxTokens: 1000},
				},
			},
		},
		Models:                      models,
		AllowConfiguredRoleFallback: allowFallback,
	}
}

// offlineCreds is strictCreds without a live server, for pure
// Validate() unit tests.
func offlineCreds(models map[sdk.Role]sdk.ModelChoice) sdk.CredentialSet {
	return sdk.CredentialSet{
		Credentials: []sdk.Credential{
			{
				Provider: "tenant-provider",
				Type:     sdk.ProviderTypeOpenAICompat,
				APIKey:   "sk-offline",
				BaseURL:  "https://tenant.example/v1",
				Models: []sdk.CredentialModel{
					{ID: "tenant-model", ContextWindow: 200000, DefaultMaxTokens: 1000},
				},
			},
		},
		Models: models,
	}
}

// validStrictModels is the minimal compliant coverage: smart + fast.
func validStrictModels() map[sdk.Role]sdk.ModelChoice {
	return map[sdk.Role]sdk.ModelChoice{
		sdk.RoleSmart: {Provider: "tenant-provider", Model: "tenant-model"},
		sdk.RoleFast:  {Provider: "tenant-provider", Model: "tenant-model"},
	}
}

// runStrictTurn performs one RunWithCredentials turn on a fresh
// session id (get-or-create, no seeding, so background title
// generation fires on whatever the fast role resolves to — that is
// exactly the traffic the fail-closed tests must not see on the
// operator).
func runStrictTurn(t *testing.T, h *strictHarness, sessionID string, creds sdk.CredentialSet) (*sdk.RunResult, error) {
	t.Helper()
	var buf bytes.Buffer
	res, err := h.client.RunWithCredentials(context.Background(), sdk.RunRequest{
		Prompt:            "reply with exactly the marker text and nothing else",
		Mode:              sdk.RunModeJSON,
		ContinueSessionID: sessionID,
		Stdout:            &buf,
		HideSpinner:       true,
	}, creds)
	if err == nil && res != nil && res.ExitReason != "end_turn" {
		return res, fmt.Errorf("exit_reason=%q error=%q warnings=%v output=%q", res.ExitReason, res.Error, res.Warnings, buf.String())
	}
	return res, err
}

func TestCredentialSetValidateRejectsMalformedRole(t *testing.T) {
	for _, role := range []sdk.Role{"bad/role", " smart", "Smart", ""} {
		t.Run(string(role), func(t *testing.T) {
			models := validStrictModels()
			models[role] = sdk.ModelChoice{Provider: "tenant-provider", Model: "tenant-model"}
			cs := offlineCreds(models)
			require.ErrorContains(t, cs.Validate(), "unknown role")
		})
	}
}

func TestCredentialSetValidateAcceptsExactCustomRoleSlot(t *testing.T) {
	models := validStrictModels()
	choice := sdk.ModelChoice{Provider: "tenant-provider", Model: "tenant-model"}
	models[sdk.Role("analyst")] = choice
	cs := offlineCreds(models)
	require.NoError(t, cs.Validate(), "credential syntax validation must allow custom role slots")
	require.Equal(t, choice, cs.Models[sdk.Role("analyst")])
}

func TestCredentialSetValidateRejectsUnknownProviderType(t *testing.T) {
	cs := offlineCreds(validStrictModels())
	cs.Credentials[0].Type = sdk.ProviderType("myapi")
	err := cs.Validate()
	require.ErrorContains(t, err, "unknown type")
}

func TestCredentialSetValidateRejectsReservedProviderIDs(t *testing.T) {
	for _, id := range []string{"openai-codex", "hyper", "opencode-go", "opencode-zen", "zai", "minimax", "minimax-cn", "copilot"} {
		t.Run(id, func(t *testing.T) {
			cs := offlineCreds(validStrictModels())
			cs.Credentials[0].Provider = id
			for role, choice := range cs.Models {
				choice.Provider = id
				cs.Models[role] = choice
			}
			err := cs.Validate()
			require.ErrorContains(t, err, "reserved")
		})
	}
}

func TestCredentialSetValidateRequiresLiteralAPIKey(t *testing.T) {
	t.Run("openai-compat allows keyless URL", func(t *testing.T) {
		cs := offlineCreds(validStrictModels())
		cs.Credentials[0].APIKey = ""
		require.NoError(t, cs.Validate())
	})
	for _, providerType := range []sdk.ProviderType{
		sdk.ProviderTypeOpenAI, sdk.ProviderTypeOpenRouter,
		sdk.ProviderTypeAnthropic, sdk.ProviderTypeGoogle, sdk.ProviderTypeAzure,
		sdk.ProviderTypeBedrock, sdk.ProviderTypeVercel,
	} {
		t.Run(string(providerType), func(t *testing.T) {
			cs := offlineCreds(validStrictModels())
			cs.Credentials[0].Type = providerType
			cs.Credentials[0].APIKey = ""
			err := cs.Validate()
			require.ErrorContains(t, err, "api_key is required")
		})
	}
}

func TestCredentialSetValidateRejectsGoogleVertex(t *testing.T) {
	cs := offlineCreds(validStrictModels())
	cs.Credentials[0].Type = sdk.ProviderTypeGoogleVertex
	err := cs.Validate()
	require.ErrorContains(t, err, "google-vertex credentials are unsupported")
}

func TestCredentialSetValidateRequiresSmartRole(t *testing.T) {
	missingSmart := offlineCreds(map[sdk.Role]sdk.ModelChoice{
		sdk.RoleFast: {Provider: "tenant-provider", Model: "tenant-model"},
	})
	err := missingSmart.Validate()
	require.ErrorContains(t, err, "must define the smart role")

	// The minimal compliant set needs only the smart role: Validate
	// does NOT require fast (library mode documents fast as optional);
	// the fast-role strictness lives in the coordinator's resolve path.
	onlySmart := offlineCreds(map[sdk.Role]sdk.ModelChoice{
		sdk.RoleSmart: {Provider: "tenant-provider", Model: "tenant-model"},
	})
	require.NoError(t, onlySmart.Validate())
}

func TestCredentialSetCloneDeepCopiesMutableState(t *testing.T) {
	original := offlineCreds(validStrictModels())
	clone := original.Clone()

	original.Credentials[0].Models[0].ID = "mutated-model"
	original.Credentials = append(original.Credentials, sdk.Credential{Provider: "mutated"})
	original.Models[sdk.RoleSmart] = sdk.ModelChoice{Provider: "mutated", Model: "mutated-model"}

	require.Equal(t, "tenant-model", clone.Credentials[0].Models[0].ID)
	require.Len(t, clone.Credentials, 1)
	require.Equal(t, "tenant-provider", clone.Models[sdk.RoleSmart].Provider)
}

type credentialSnapshotProbe struct {
	model            string
	maxTokens        int64
	auth             string
	operatorRequests int
}

func runCredentialSnapshotProbe(
	t *testing.T,
	models map[sdk.Role]sdk.ModelChoice,
	mutate func(*sdk.CredentialSet),
) credentialSnapshotProbe {
	t.Helper()
	h := newStrictHarness(t)
	seedTenantSession(t, h.workDir, "sdk-credential-snapshot")
	h.tenant.srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	arrived := make(chan struct{})
	release := make(chan struct{})
	workerSeen := make(chan credentialSnapshotProbe, 1)
	workerResponded := make(chan struct{}, 1)
	var mu sync.Mutex
	topLevelTurns := 0

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if bytes.Contains(body, []byte("Generate a concise title")) {
			sseChunks(t, w, []map[string]any{textChunk("probe", "title"), finishChunk("probe", "stop")})
			return
		}

		names := r14ToolNamesFromBody(body)
		if containsName(names, "agent") {
			mu.Lock()
			first := topLevelTurns == 0
			topLevelTurns++
			mu.Unlock()
			if first {
				close(arrived)
				select {
				case <-release:
				case <-ctx.Done():
					return
				}
				sseChunks(t, w, []map[string]any{
					toolCallChunkNamed("probe", "snapshot-agent", "agent", map[string]any{
						"prompt": "complete the delegated probe",
					}),
					finishChunk("probe", "tool_calls"),
				})
				return
			}
			sseChunks(t, w, []map[string]any{textChunk("probe", "SNAPSHOT_OK"), finishChunk("probe", "stop")})
			return
		}

		var request struct {
			Model               string `json:"model"`
			MaxTokens           int64  `json:"max_tokens"`
			MaxCompletionTokens int64  `json:"max_completion_tokens"`
		}
		if err := json.Unmarshal(body, &request); err != nil {
			t.Errorf("decode credential snapshot request: %v", err)
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		if request.MaxTokens == 0 {
			request.MaxTokens = request.MaxCompletionTokens
		}
		select {
		case workerSeen <- credentialSnapshotProbe{model: request.Model, maxTokens: request.MaxTokens, auth: r.Header.Get("Authorization")}:
		case <-ctx.Done():
			return
		}
		sseChunks(t, w, []map[string]any{textChunk("probe", "worker done"), finishChunk("probe", "stop")})
		workerResponded <- struct{}{}
	}))
	t.Cleanup(srv.Close)
	h.tenant = &credentialServer{srv: srv, auth: map[string]int{}}

	var buf bytes.Buffer
	creds := strictCreds(h, models, false)
	type runResult struct {
		result *sdk.RunResult
		err    error
	}
	runDone := make(chan runResult, 1)
	joined := false
	releaseOnce := sync.Once{}
	releaseResponse := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(func() {
		releaseResponse()
		cancel()
		if !joined {
			<-runDone
		}
	})
	go func() {
		result, err := h.client.RunWithCredentials(ctx, sdk.RunRequest{
			Prompt:            "reply with exactly the marker text and nothing else",
			Mode:              sdk.RunModeJSON,
			ContinueSessionID: "sdk-credential-snapshot",
			Stdout:            &buf,
			HideSpinner:       true,
		}, creds)
		runDone <- runResult{result: result, err: err}
	}()
	select {
	case <-arrived:
	case result := <-runDone:
		joined = true
		require.NoError(t, result.err)
		t.Fatalf("turn completed before the barrier")
	case <-ctx.Done():
		t.Fatal("timed out waiting for first provider request")
	}
	mutate(&creds)
	releaseResponse()
	result := <-runDone
	joined = true
	require.NoError(t, result.err)
	require.NotNil(t, result.result)
	require.Equal(t, "end_turn", string(result.result.ExitReason))
	// RunWithCredentials is single-turn (ExecuteRun): it may return end_turn
	// while the delegated worker is still in flight, so wait for its request.
	select {
	case probe := <-workerSeen:
		select {
		case <-workerResponded:
		case <-ctx.Done():
			t.Fatal("the delegated worker did not finish its provider response")
		}
		probe.operatorRequests = h.operator.totalRequests()
		require.Never(t, func() bool {
			return h.operator.totalRequests() != 0
		}, 3*time.Second, 20*time.Millisecond, "credential snapshot probe must settle without a later operator-provider fallback")
		return probe
	case <-ctx.Done():
		t.Fatal("the delegated worker made no provider request")
		return credentialSnapshotProbe{}
	}
}

func TestRunWithCredentialsSnapshotsCallerStateBeforeDelegation(t *testing.T) {
	t.Run("models map", func(t *testing.T) {
		probe := runCredentialSnapshotProbe(t, validStrictModels(), func(creds *sdk.CredentialSet) {
			creds.Credentials[0].Models[0].ID = "mutated-model"
			creds.Models[sdk.RoleWorker] = sdk.ModelChoice{
				Provider: "tenant-provider",
				Model:    "mutated-model",
			}
		})
		require.Equal(t, "tenant-model", probe.model,
			"the delegated worker must use the pre-call Models map")
		require.Equal(t, "Bearer sk-tenant-strict-secret", probe.auth)
		require.Equal(t, 0, probe.operatorRequests)
	})

	t.Run("nested credential model metadata", func(t *testing.T) {
		models := validStrictModels()
		models[sdk.RoleWorker] = sdk.ModelChoice{Provider: "tenant-provider", Model: "tenant-model"}
		probe := runCredentialSnapshotProbe(t, models, func(creds *sdk.CredentialSet) {
			creds.Credentials[0].Models[0].DefaultMaxTokens = 7777
		})
		require.Equal(t, int64(1000), probe.maxTokens,
			"the delegated worker must use pre-call nested credential metadata")
		require.Equal(t, "Bearer sk-tenant-strict-secret", probe.auth)
		require.Equal(t, 0, probe.operatorRequests)
	})
}

func TestRunWithCredentialsMalformedRoleFailsBeforeAnyTraffic(t *testing.T) {
	h := newStrictHarness(t)
	models := validStrictModels()
	models[sdk.Role("bad/role")] = sdk.ModelChoice{Provider: "tenant-provider", Model: "tenant-model"}

	_, err := runStrictTurn(t, h, "sdk-strict-invalid-role", strictCreds(h, models, false))
	require.ErrorContains(t, err, "unknown role")
	require.Equal(t, 0, h.operator.totalRequests(),
		"a malformed role must fail validation before any provider traffic")
	require.Equal(t, 0, h.tenant.totalRequests())
}

func TestRunWithCredentialsMissingSmartFailsBeforeAnyTraffic(t *testing.T) {
	h := newStrictHarness(t)
	models := map[sdk.Role]sdk.ModelChoice{
		sdk.RoleFast:   {Provider: "tenant-provider", Model: "tenant-model"},
		sdk.RoleWorker: {Provider: "tenant-provider", Model: "tenant-model"},
	}

	_, err := runStrictTurn(t, h, "sdk-strict-no-smart", strictCreds(h, models, false))
	require.ErrorContains(t, err, "must define the smart role")
	require.Equal(t, 0, h.operator.totalRequests(),
		"a missing smart role must fail validation before any provider traffic")
	require.Equal(t, 0, h.tenant.totalRequests())
}

func TestRunWithCredentialsMissingFastFailsClosedByDefault(t *testing.T) {
	h := newStrictHarness(t)
	models := map[sdk.Role]sdk.ModelChoice{
		sdk.RoleSmart:  {Provider: "tenant-provider", Model: "tenant-model"},
		sdk.RoleWorker: {Provider: "tenant-provider", Model: "tenant-model"},
	}

	// No AllowConfiguredRoleFallback: the old behavior silently served
	// title generation (the fast role) from the operator's configured
	// model. It must now be a hard error with zero provider traffic.
	_, err := runStrictTurn(t, h, "sdk-strict-no-fast", strictCreds(h, models, false))
	require.ErrorContains(t, err, "does not cover the fast role")
	require.Equal(t, 0, h.operator.totalRequests(),
		"a missing fast role must NOT fall back to the operator's configured provider")
	require.Equal(t, 0, h.tenant.totalRequests())
}

func TestRunWithCredentialsMissingFastFallbackCrossesBoundary(t *testing.T) {
	h := newStrictHarness(t)
	models := map[sdk.Role]sdk.ModelChoice{
		sdk.RoleSmart: {Provider: "tenant-provider", Model: "tenant-model"},
	}

	// AllowConfiguredRoleFallback=true is the documented escape hatch:
	// title generation (the uncovered fast role) deliberately rides the
	// OPERATOR's configured provider and API key, while the main turn
	// still runs on the tenant's credentials.
	res, err := runStrictTurn(t, h, "sdk-strict-fallback", strictCreds(h, models, true))
	require.NoError(t, err)
	require.NotNil(t, res)
	require.Equal(t, "TENANT_PROVIDER_OK", res.FinalText,
		"the main turn must still be served by the tenant's provider")

	require.GreaterOrEqual(t, h.operator.totalRequests(), 1,
		"AllowConfiguredRoleFallback=true must actually serve the uncovered fast role from the operator's configured model")
	for auth := range h.operator.hits() {
		require.Equal(t, "Bearer operator-key", auth,
			"fallback title generation must use the OPERATOR's API key, proving the documented boundary crossing")
	}
	for auth := range h.tenant.hits() {
		require.Equal(t, "Bearer sk-tenant-strict-secret", auth,
			"the tenant's provider must only ever see the tenant's API key")
	}
}

func TestRunWithCredentialsWorkerAndReviewerOptionalStayIsolated(t *testing.T) {
	h := newStrictHarness(t)
	// worker and reviewer legitimately absent: sub-agent spawns would
	// fall back to the tenant's smart model INSIDE the credential set,
	// never to config. The turn (including background title generation
	// on the covered fast role) must stay entirely on the tenant.
	res, err := runStrictTurn(t, h, "sdk-strict-no-worker", strictCreds(h, validStrictModels(), false))
	require.NoError(t, err)
	require.NotNil(t, res)
	require.Equal(t, "TENANT_PROVIDER_OK", res.FinalText)
	require.GreaterOrEqual(t, h.tenant.totalRequests(), 1,
		"the tenant's provider must serve the turn and its title generation")
	require.Equal(t, 0, h.operator.totalRequests(),
		"absent worker/reviewer roles must not send anything to the operator's provider")
}

// ---- SDK batch-question surface (SDK-Q-1) shared fixture ----

// seededBatchQuestion mirrors the ref the seeded question was published
// under (sequence resolved from the store after the exact publish).
type seededBatchQuestion struct {
	RootID        string
	NodeID        string
	Token         int64
	Sequence      int64
	RouteRevision int64
}

// qNullText is the fixtures' null-string helper.
func qNullText(s string) sql.NullString { return sql.NullString{String: s, Valid: s != ""} }

// openQuestionSeedConn opens a second real SQLite connection on a client
// work directory's data directory, AFTER sdk.Open migrated it.
func openQuestionSeedConn(t *testing.T, workDir string) *sql.DB {
	t.Helper()
	conn, err := db.Connect(context.Background(), filepath.Join(workDir, ".rush"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(conn)) })
	return conn
}

// seedBatchQuestion seeds owner/child sessions, a live batch root and task
// node, and publishes one exact question routed to the owner SESSION — all
// through the real store primitives (db store + sessionbatch BatchPublishQuestion),
// never raw SQL.
func seedBatchQuestion(t *testing.T, conn *sql.DB, root, node, owner, child, callID, text string, options []string) seededBatchQuestion {
	t.Helper()
	ctx := context.Background()
	q := db.New(conn)
	for _, id := range []string{owner, child} {
		_, err := q.CreateSession(ctx, db.CreateSessionParams{ID: id, Title: id})
		require.NoError(t, err)
	}
	_, err := q.ReserveBatchNode(ctx, db.ReserveBatchNodeParams{
		NodeID: root, RootID: root, OwnerSessionID: owner, HostID: "host-1", RunnerID: "runner-1",
		Ordinal: 0, Kind: "batch", ToolCallID: qNullText("call-" + root), InputHash: qNullText("hash-" + root),
		OriginCli: 1, Mode: qNullText("parallel"), Notify: qNullText("all"), State: "running",
		ControlState: "none", RootSequence: 1, ProjectionSequence: 1, Token: 1,
		ChildSessionID: qNullText(child), CreatedAt: 1, UpdatedAt: 1,
	})
	require.NoError(t, err)
	_, err = q.ReserveBatchNode(ctx, db.ReserveBatchNodeParams{
		NodeID: node, RootID: root, OwnerSessionID: owner, HostID: "host-1", RunnerID: "runner-1",
		ParentID: qNullText(root), Ordinal: 1, Kind: "batch", OriginCli: 1, Mode: qNullText("parallel"),
		Notify: qNullText("all"), State: "running", ControlState: "none", Token: 1,
		ChildSessionID: qNullText(child), CreatedAt: 1, UpdatedAt: 1,
	})
	require.NoError(t, err)
	parts := `[{"type":"tool_call","data":{"id":"` + callID +
		`","name":"question","input":"{}","provider_executed":false,"finished":true}}]`
	_, err = q.CreateMessage(ctx, db.CreateMessageParams{
		ID: "assistant-" + callID, SessionID: child, Role: "assistant", Parts: parts,
	})
	require.NoError(t, err)
	_, err = q.CreateMessage(ctx, db.CreateMessageParams{
		ID: "tool-result-" + callID, SessionID: child, Role: "tool",
		Parts: `[{"type":"tool_result","data":{"tool_call_id":"` + callID +
			`","name":"question","content":"","data":"","mime_type":"","metadata":"","is_error":false}}]`,
	})
	require.NoError(t, err)
	ask := resume.Ask{
		RootID: root, NodeID: node, OwnerSessionID: owner, Token: 1, AttemptOrdinal: 1,
		ChildSessionID: child, AssistantMessageID: "assistant-" + callID, ToolCallID: callID,
		CallPosition: 0, QuestionText: text, Options: options, RouteRevision: 1,
		RoutePrincipalKind: "session", RoutePrincipalID: owner, RouteReason: "initial",
		EndpointKind: resume.EndpointParentBatch, CreatedAt: time.Now().Unix(),
	}
	marker := fmt.Sprintf("[batch-question node=%s token=1 sequence=1 depth=1 child=%s]\n", node, child)
	body := marker + "SUB-AGENT QUESTION: " + text + "\nAnswer with inject_agent."
	require.NoError(t, sessionbatch.NewBatchStore(conn).BatchPublishQuestion(ctx, owner, node, 1, marker, body, ask))
	// The park image the exact accept reads (same store primitive the
	// production publish path uses).
	require.NoError(t, db.New(conn).InsertBatchParkImagesTx(ctx, owner, root, 1, []db.BatchParkImageRow{{
		NodeID: node, Token: 1, Seq: 1, Kind: "park_published",
		State:              db.BatchParkImageState{Phase: resume.PhaseWaiting, QuestionToken: 1, Charged: true},
		ProjectionSequence: 1,
	}}))
	return seededBatchQuestion{RootID: root, NodeID: node, Token: 1, Sequence: 1, RouteRevision: 1}
}

// batchQuestionScope builds the only accepted scope kind.
func batchQuestionScope(id string) sdk.BatchQuestionScope {
	scope, err := sdk.NewBatchQuestionScope(sdk.BatchQuestionScopeSession, id)
	if err != nil {
		panic(err)
	}
	return scope
}

// TestBatchQuestionScopePerTenantStrict: one Client, two tenants. Scope A
// lists and answers only A's question; scope B sees nothing of A's root
// and is refused on A's question without disclosure.
func TestBatchQuestionScopePerTenantStrict(t *testing.T) {
	isolateGlobalConfig(t)
	workDir := evalTempDir(t)
	client, err := sdk.Open(context.Background(), sdk.Options{WorkingDir: workDir})
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	conn := openQuestionSeedConn(t, workDir)

	a := seedBatchQuestion(t, conn, "bq-root-a", "bq-node-a", "tenant-a", "child-a", "call-a",
		"Which port for A?", []string{"8080", "9090"})
	b := seedBatchQuestion(t, conn, "bq-root-b", "bq-node-b", "tenant-b", "child-b", "call-b",
		"Which port for B?", nil)
	scopeA := batchQuestionScope("tenant-a")
	scopeB := batchQuestionScope("tenant-b")

	// Scope A lists exactly its own question with whitelisted fields.
	qs, truncated, err := client.ListBatchQuestions(context.Background(), scopeA, a.RootID)
	require.NoError(t, err)
	require.False(t, truncated)
	require.Len(t, qs, 1)
	require.Equal(t, "Which port for A?", qs[0].QuestionText)
	require.Equal(t, a.RootID, qs[0].RootID)
	require.Equal(t, a.NodeID, qs[0].NodeID)
	require.Equal(t, "1", qs[0].Token)
	require.Equal(t, "1", qs[0].Sequence)
	require.Equal(t, "1", qs[0].RouteRevision)
	require.Equal(t, "waiting_for_answer", qs[0].Phase)
	require.Equal(t, []string{"8080", "9090"}, qs[0].Options)
	require.True(t, qs[0].Actionable)
	require.False(t, qs[0].ReadOnly)

	// Scope B sees nothing of A's root: the same empty not-found as a
	// missing root, never A's question.
	foreign, _, err := client.ListBatchQuestions(context.Background(), scopeB, a.RootID)
	require.NoError(t, err)
	require.Empty(t, foreign)
	missing, _, err := client.ListBatchQuestions(context.Background(), scopeB, "bq-root-missing")
	require.NoError(t, err)
	require.Empty(t, missing)

	// Scope A answers its own question exactly; the receipt never claims
	// delivery.
	receipt, err := client.AnswerBatchQuestion(context.Background(), scopeA, sdk.BatchQuestionRef{
		RootID: a.RootID, NodeID: a.NodeID, Token: a.Token, Sequence: a.Sequence, RouteRevision: a.RouteRevision,
	}, "8080")
	require.NoError(t, err)
	require.False(t, receipt.Replayed)
	require.Positive(t, receipt.AcceptedRevision)
	require.Positive(t, receipt.AcceptedAt)

	// Scope B is refused on A's question with the same not-found as a
	// missing question — A's question is not disclosed.
	_, err = client.AnswerBatchQuestion(context.Background(), scopeB, sdk.BatchQuestionRef{
		RootID: a.RootID, NodeID: a.NodeID, Token: a.Token, Sequence: a.Sequence, RouteRevision: a.RouteRevision,
	}, "9090")
	require.ErrorIs(t, err, sdk.ErrBatchQuestionNotFound)

	// Scope B still lists and answers its own question afterwards.
	own, _, err := client.ListBatchQuestions(context.Background(), scopeB, b.RootID)
	require.NoError(t, err)
	require.Len(t, own, 1)
	_, err = client.AnswerBatchQuestion(context.Background(), scopeB, sdk.BatchQuestionRef{
		RootID: b.RootID, NodeID: b.NodeID, Token: b.Token, Sequence: b.Sequence, RouteRevision: b.RouteRevision,
	}, "7070")
	require.NoError(t, err)

	// The scope constructor: only kind "session" is accepted; other kinds
	// are a typed reserved error; the zero scope is rejected before any
	// store read.
	_, err = sdk.NewBatchQuestionScope("human", "someone")
	require.ErrorIs(t, err, sdk.ErrBatchQuestionScopeKindReserved)
	_, err = sdk.NewBatchQuestionScope("token", "tok-1")
	require.ErrorIs(t, err, sdk.ErrBatchQuestionScopeKindReserved)
	_, err = sdk.NewBatchQuestionScope(sdk.BatchQuestionScopeSession, "")
	require.Error(t, err)
	// The zero-scope refusals are the SDK's own, before any store read —
	// not a store fault surfaced afterwards.
	_, _, err = client.ListBatchQuestions(context.Background(), sdk.BatchQuestionScope{}, a.RootID)
	require.ErrorContains(t, err, "empty scope")
	require.NotErrorIs(t, err, sdk.ErrBatchQuestionStoreUnavailable)
	_, err = client.AnswerBatchQuestion(context.Background(), sdk.BatchQuestionScope{}, sdk.BatchQuestionRef{}, "x")
	require.ErrorContains(t, err, "empty scope")
	require.NotErrorIs(t, err, sdk.ErrBatchQuestionStoreUnavailable)
}
