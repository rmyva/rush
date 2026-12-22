package server

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

// The parse-failure problem detail carries the typed raw-walker diagnostic —
// exact code and field path — at BOTH intake routes; the generic wording is
// kept only for the bare non-batch shape the walker accepts without a fault.
func TestBatchIntakeParseFailuresCarryTypedDiagnosticDetail(t *testing.T) {
	f := newBatchFixture(t, batchTextProvider("ok"))
	token := f.token(t, "parsediag", []string{"read", "run"}, "ask", config.APITokenBinding{})
	for _, tc := range []struct {
		name, route, body, code, field string
	}{
		{"create duplicate field", "/batches", `{"mode":"parallel","items":[{"tool":"agent","input":{"prompt":"p"}}],"items":[{"tool":"agent","input":{"prompt":"p"}}]}`, "duplicate_field", "items"},
		{"create wrong case field", "/batches", `{"mode":"parallel","items":[{"ID":"a","tool":"agent","input":{"prompt":"p"}}]}`, "wrong_case_field", "items[0].ID"},
		{"create later-lane field", "/batches", `{"mode":"parallel","items":[{"tool":"agent","input":{"prompt":"p"},"answers":{}}]}`, "not_yet_available", "items[0].answers"},
		{"create matrix sequential parent", "/batches", `{"mode":"sequential","items":[{"id":"s","matrix":{"n":[1]},"tool":"agent","input":{"prompt":"p"}}]}`, "invalid_placement", "items[0].matrix"},
		{"create matrix unnamed", "/batches", `{"mode":"parallel","items":[{"matrix":{"n":[1]},"tool":"agent","input":{"prompt":"p"}}]}`, "missing_id", "items[0].id"},
		{"create matrix answer", "/batches", `{"mode":"parallel","items":[{"id":"s","exports_answer":true,"matrix":{"n":[1]},"tool":"agent","input":{"prompt":"p"}}]}`, "not_yet_available", "items[0].exports_answer"},
		{"add matrix duplicate value", "/batches/r/nodes/n/add", `[{"id":"s","matrix":{"n":[1,1]},"tool":"agent","input":{"prompt":"p"}}]`, "duplicate_matrix_value", "items[0].matrix.n"},
		{"add duplicate field", "/batches/r/nodes/n/add", `[{"id":"a","id":"b","tool":"agent","input":{"prompt":"p"}}]`, "duplicate_field", "items[0].id"},
		{"add wrong case field", "/batches/r/nodes/n/add", `[{"ID":"a","tool":"agent","input":{"prompt":"p"}}]`, "wrong_case_field", "items[0].ID"},
		{"add later-lane field", "/batches/r/nodes/n/add", `[{"tool":"agent","input":{"prompt":"p"},"answers":{}}]`, "not_yet_available", "items[0].answers"},
	} {
		resp := f.do(t, token, http.MethodPost, tc.route, tc.body)
		require.Equal(t, http.StatusBadRequest, resp.Status, "%s: %s", tc.name, resp.Body)
		require.Contains(t, string(resp.Body), tc.code, "%s: the typed diagnostic code is the detail: %s", tc.name, resp.Body)
		require.Contains(t, string(resp.Body), tc.field, "%s: the typed diagnostic path is the detail: %s", tc.name, resp.Body)
		require.NotContains(t, string(resp.Body), "500", "%s: a parse refusal is never a server fault: %s", tc.name, resp.Body)
	}
	// The bare non-batch shape is the only parse failure that keeps the
	// generic detail (the walker accepts it without any diagnostic).
	bare := f.do(t, token, http.MethodPost, "/batches", `{"tool":"agent","input":{"prompt":"p"}}`)
	require.Equal(t, http.StatusBadRequest, bare.Status, string(bare.Body))
	require.Contains(t, string(bare.Body), "request body must be a batch within the trusted depth cap")
	require.NotContains(t, string(bare.Body), "logic:")
}

func TestBatchIntakeTaskRunsToCompletionThroughProductionListener(t *testing.T) {
	f := newBatchFixture(t, batchTextProvider("task done"))
	token := f.token(t, "intake", []string{"read", "run"}, "ask", config.APITokenBinding{})
	accepted := f.do(t, token, http.MethodPost, "/tasks", map[string]any{"prompt": "do the thing"}).accepted(t)
	done := f.waitBatchDone(t, token, accepted.RootID)
	require.Equal(t, "completed", done.State)
	require.Equal(t, accepted.RootID, done.RootID)
	require.Len(t, done.Nodes, 2, "the one-item batch is a root and one leaf")
	var leaf apiBatchNode
	for _, node := range done.Nodes {
		if node.Kind == "task" {
			leaf = node
		}
	}
	require.Equal(t, "agent", leaf.Tool)
	require.Equal(t, "completed", leaf.State)
	require.NotEmpty(t, leaf.ChildSessionID, "child_session_id is exposed once bound")
	child, err := f.app.Sessions.Get(t.Context(), leaf.ChildSessionID)
	require.NoError(t, err)
	require.Equal(t, serviceSessionID(token2ID(t, f, token)), child.ParentSessionID, "the child belongs to the token's service session")

	service, err := f.app.Sessions.Get(t.Context(), child.ParentSessionID)
	require.NoError(t, err)
	require.Equal(t, message.OriginAPIService, service.Origin)

	// Node read.
	node := f.do(t, token, http.MethodGet, "/batches/"+accepted.RootID+"/nodes/"+leaf.ID, nil)
	require.Equal(t, http.StatusOK, node.Status, string(node.Body))
	require.NotContains(t, string(node.Body), "task_payload", "DTOs never carry raw rows")
	require.NotContains(t, string(node.Body), "owner_session_id")
}

func token2ID(t *testing.T, f *batchFixture, token string) string {
	t.Helper()
	id, _, _ := strings.Cut(strings.TrimPrefix(token, "rush_"), ".")
	return id
}

func TestBatchIntakeAllowlistRefusesBeforeAnyRowIsWritten(t *testing.T) {
	f := newBatchFixture(t, batchTextProvider("never"))
	token := f.token(t, "allowlist", []string{"read", "run"}, "ask", config.APITokenBinding{})
	body := `{"mode":"parallel","items":[{"tool":"agent","input":{"prompt":"p"}},{"mode":"sequential","items":[{"tool":"run_command","input":{"command":"echo x"}}]}]}`
	resp := f.do(t, token, http.MethodPost, "/batches", body)
	require.Equal(t, http.StatusBadRequest, resp.Status, string(resp.Body))
	require.Contains(t, string(resp.Body), "run_command")

	fac, err := f.app.BatchCLIStore()
	require.NoError(t, err)
	roots, err := fac.Store.BatchAPIRoots(t.Context(), serviceSessionID(token2ID(t, f, token)))
	require.NoError(t, err)
	require.Empty(t, roots, "a refused submission wrote nothing")
	_, err = f.app.Sessions.Get(t.Context(), serviceSessionID(token2ID(t, f, token)))
	require.Error(t, err, "a refused submission did not even create the service session")

	for name, bad := range map[string]string{
		"unknown field": `{"mode":"parallel","bogus":1}`,
		"not a batch":   `{"tool":"agent","input":{"prompt":"p"}}`,
		"trailing":      `{"mode":"parallel","items":[]} {}`,
		"empty":         ``,
	} {
		require.Equal(t, http.StatusBadRequest, f.do(t, token, http.MethodPost, "/batches", bad).Status, name)
	}
	require.Equal(t, http.StatusBadRequest, f.do(t, token, http.MethodPost, "/batches", `{"mode":"parallel","items":[{"tool":"agent","input":{"prompt":"p"}}]}`, "Idempotency-Key", "bad key!").Status)
}

func TestBatchIntakeExactNameOptInThroughBinding(t *testing.T) {
	f := newBatchFixture(t, batchTextProvider("ok"))
	plain := f.token(t, "plain", []string{"run"}, "ask", config.APITokenBinding{})
	opted := f.token(t, "opted", []string{"run"}, "ask", config.APITokenBinding{Kind: "batch", Batch: &config.APITokenBatchBinding{Tools: []string{"bash"}, MaxRoots: 2, MaxParallel: 2}})
	spec := `{"mode":"parallel","items":[{"tool":"bash","input":{"command":"echo hi"}}]}`
	require.Equal(t, http.StatusBadRequest, f.do(t, plain, http.MethodPost, "/batches", spec).Status, "bash is off by default")
	// The opted-in token passes the allowlist; whether the leaf then runs is the engine's business.
	resp := f.do(t, opted, http.MethodPost, "/batches", spec)
	require.NotEqual(t, http.StatusBadRequest, resp.Status, string(resp.Body))
}

func TestBatchIntakeReadonlyTokenCannotSubmitAgents(t *testing.T) {
	f := newBatchFixture(t, batchTextProvider("never"))
	token := f.token(t, "readonly", []string{"run"}, "readonly", config.APITokenBinding{})
	resp := f.do(t, token, http.MethodPost, "/tasks", map[string]any{"prompt": "p"})
	require.Equal(t, http.StatusBadRequest, resp.Status, string(resp.Body))
	require.Contains(t, string(resp.Body), "not available to a read-only token", "the agent tool is refused by name, not by falling off the read-only list")
}

func TestBatchIntakeIdempotencyIsDurableAndBodyBound(t *testing.T) {
	f := newBatchFixture(t, batchTextProvider("ok"))
	token := f.token(t, "idem", []string{"read", "run"}, "ask", config.APITokenBinding{})
	first := f.do(t, token, http.MethodPost, "/tasks", map[string]any{"prompt": "same"}, "Idempotency-Key", "k-1").accepted(t)
	f.waitBatchDone(t, token, first.RootID)
	again := f.do(t, token, http.MethodPost, "/tasks", map[string]any{"prompt": "same"}, "Idempotency-Key", "k-1").accepted(t)
	require.Equal(t, first.RootID, again.RootID, "a replay returns the original root")
	require.True(t, again.Replayed)

	conflict := f.do(t, token, http.MethodPost, "/tasks", map[string]any{"prompt": "different"}, "Idempotency-Key", "k-1")
	require.Equal(t, http.StatusUnprocessableEntity, conflict.Status, string(conflict.Body))

	other := f.do(t, token, http.MethodPost, "/tasks", map[string]any{"prompt": "same"}, "Idempotency-Key", "k-2").accepted(t)
	require.NotEqual(t, first.RootID, other.RootID, "another key is another root")

	fac, err := f.app.BatchCLIStore()
	require.NoError(t, err)
	roots, err := fac.Store.BatchAPIRoots(t.Context(), serviceSessionID(token2ID(t, f, token)))
	require.NoError(t, err)
	require.Len(t, roots, 2)
	for _, root := range roots {
		require.True(t, strings.HasPrefix(root.Ref, "batch-cli:api:"), "the submit reference keeps the batch-cli: family: %s", root.Ref)
		require.LessOrEqual(t, len(root.Ref), 128)
	}

	// G1 (LegacyWireAndHash) API replay digest characterization: the digest is
	// NOT the role snapshot alone — service.go computes
	// hashShort(body+BatchRoleSnapshotHash(normalized), 16), i.e. a TRUNCATED
	// 16-hex-char hash over the ORIGINAL request bytes concatenated with the
	// normalized role snapshot hash. Because it is truncated, it is
	// collision-prone and is a replay-dedup key, not a cryptographic
	// integrity proof. A whitespace-only re-serialization therefore conflicts
	// under the same key even though the parsed batch is identical. A
	// different token is an independent digest scope: the same key and bytes
	// make a new root.
	const spec = `{"mode":"parallel","items":[{"tool":"agent","input":{"prompt":"same"}}]}`
	replay := f.do(t, token, http.MethodPost, "/batches", spec, "Idempotency-Key", "k-raw").accepted(t)
	require.False(t, replay.Replayed)
	// G1: identical bytes under the identical key replay the same root.
	identical := f.do(t, token, http.MethodPost, "/batches", spec, "Idempotency-Key", "k-raw").accepted(t)
	require.Equal(t, replay.RootID, identical.RootID, "an identical same-key same-body retry replays the original root")
	require.True(t, identical.Replayed)
	respaced := f.do(t, token, http.MethodPost, "/batches", `{ "mode" : "parallel", "items":[{"tool":"agent","input":{"prompt":"same"}}] }`, "Idempotency-Key", "k-raw")
	require.Equal(t, http.StatusUnprocessableEntity, respaced.Status, string(respaced.Body),
		"the same batch with different original bytes conflicts under the same key")
	otherToken := f.token(t, "idem-other", []string{"read", "run"}, "ask", config.APITokenBinding{})
	independent := f.do(t, otherToken, http.MethodPost, "/batches", spec, "Idempotency-Key", "k-raw").accepted(t)
	require.NotEqual(t, replay.RootID, independent.RootID, "a different token scopes its own digests")
	require.False(t, independent.Replayed)
}

func TestBatchIntakeRoleChangeConflictsForSameOriginalBody(t *testing.T) {
	f := newBatchFixture(t, batchTextProvider("ok"))
	tools := []string{"view"}
	role := config.CustomRoleUpdate{
		Model: config.SelectedModel{Provider: "openaicompat", Model: "probe"},
		Tools: &tools,
	}
	require.NoError(t, f.cfg.SetCustomRole(config.ScopeWorkspace, "Replay Role", role))
	token := f.token(t, "role-replay", []string{"read", "run"}, "ask", config.APITokenBinding{})
	const body = `{"mode":"parallel","items":[{"tool":"agent","input":{"prompt":"same","role":"Replay Role"}}]}`
	first := f.do(t, token, http.MethodPost, "/batches", body, "Idempotency-Key", "role-key").accepted(t)
	f.waitBatchDone(t, token, first.RootID)

	// Keep the wire body fixed while changing the admitted contract. The
	// fixture's configured `openaicompat/probe` model is valid; changing the
	// explicit tool cap produces a different selected_role_contract snapshot.
	tools = []string{"view", "grep"}
	role.Tools = &tools
	require.NoError(t, f.cfg.SetCustomRole(config.ScopeWorkspace, "Replay Role", role))
	changedRole := f.do(t, token, http.MethodPost, "/batches", body, "Idempotency-Key", "role-key")
	require.Equal(t, http.StatusUnprocessableEntity, changedRole.Status, string(changedRole.Body),
		"the same original request bytes and key conflict when the admitted role contract changes")
}

func TestBatchIntakeRootsAreConfinedToTheirToken(t *testing.T) {
	f := newBatchFixture(t, batchTextProvider("ok"))
	owner := f.token(t, "owner", []string{"read", "run"}, "ask", config.APITokenBinding{})
	stranger := f.token(t, "stranger", []string{"read", "run"}, "ask", config.APITokenBinding{})
	accepted := f.do(t, owner, http.MethodPost, "/tasks", map[string]any{"prompt": "mine"}).accepted(t)
	f.waitBatchDone(t, owner, accepted.RootID)

	foreign := f.do(t, stranger, http.MethodGet, "/batches/"+accepted.RootID, nil)
	missing := f.do(t, stranger, http.MethodGet, "/batches/no-such-root", nil)
	require.Equal(t, http.StatusNotFound, foreign.Status)
	require.Equal(t, http.StatusNotFound, missing.Status)
	require.Equal(t, problemShape(t, string(missing.Body)), problemShape(t, string(foreign.Body)), "a foreign root is indistinguishable from a missing one")
	require.Equal(t, http.StatusNotFound, f.do(t, stranger, http.MethodPost, "/batches/"+accepted.RootID+"/stop", nil).Status)
	require.Equal(t, http.StatusNotFound, f.do(t, stranger, http.MethodGet, "/batches/"+accepted.RootID+"/nodes/"+accepted.RootID, nil).Status)

	// A read token cannot submit or stop.
	reader := f.token(t, "reader", []string{"read"}, "ask", config.APITokenBinding{})
	require.Equal(t, http.StatusForbidden, f.do(t, reader, http.MethodPost, "/tasks", map[string]any{"prompt": "p"}).Status)
	require.Equal(t, http.StatusForbidden, f.do(t, reader, http.MethodPost, "/batches/"+accepted.RootID+"/stop", nil).Status)

	// A session-pinned token never reaches batch intake.
	pinTarget, err := f.app.Sessions.Create(t.Context(), "pin target")
	require.NoError(t, err)
	pinned := f.token(t, "pinned", []string{"read", "run"}, "ask", config.APITokenBinding{Kind: "session", Pin: &config.APITokenPinBinding{Session: pinTarget.ID, Workspace: f.workspace}})
	require.Equal(t, http.StatusForbidden, f.do(t, pinned, http.MethodPost, "/tasks", map[string]any{"prompt": "p"}).Status)
	require.Equal(t, http.StatusForbidden, f.do(t, pinned, http.MethodGet, "/batches/"+accepted.RootID, nil).Status)
}

func TestBatchServiceSessionIsHiddenFromSessionRoutes(t *testing.T) {
	f := newBatchFixture(t, batchTextProvider("ok"))
	token := f.token(t, "hide", []string{"read", "run"}, "ask", config.APITokenBinding{})
	f.do(t, token, http.MethodPost, "/tasks", map[string]any{"prompt": "p"}).accepted(t)
	service := serviceSessionID(token2ID(t, f, token))

	list := f.do(t, token, http.MethodGet, "/sessions", nil)
	require.Equal(t, http.StatusOK, list.Status)
	require.NotContains(t, string(list.Body), service, "the service session is not listed")
	require.Equal(t, http.StatusNotFound, f.do(t, token, http.MethodGet, "/sessions/"+service, nil).Status)
	require.Equal(t, http.StatusNotFound, f.do(t, token, http.MethodGet, "/sessions/"+service+"/messages", nil).Status)
	require.Equal(t, http.StatusNotFound, f.do(t, token, http.MethodPost, "/sessions/"+service+"/runs", map[string]any{"prompt": "talk"}).Status, "a service session never accepts conversational runs")
	require.Equal(t, http.StatusNotFound, f.do(t, token, http.MethodPost, "/sessions/"+service+"/inject", map[string]any{"message": "hi"}).Status)
}

func TestBatchServiceSessionIdCollisionIsRefused(t *testing.T) {
	f := newBatchFixture(t, batchTextProvider("ok"))
	token := f.token(t, "collide", []string{"read", "run"}, "ask", config.APITokenBinding{})
	id := serviceSessionID(token2ID(t, f, token))
	conversational, err := f.app.Sessions.CreateWithID(t.Context(), id, "squatter")
	require.NoError(t, err)
	require.Equal(t, id, conversational.ID)
	resp := f.do(t, token, http.MethodPost, "/tasks", map[string]any{"prompt": "p"})
	require.GreaterOrEqual(t, resp.Status, 500, "a conversational session squatting the id must not become an owner: %s", resp.Body)
}

func TestAPIBatchResumeContinuesOnlyADirectChildOfTheServiceSession(t *testing.T) {
	f := newBatchFixture(t, batchTextProvider("ok"))
	token := f.token(t, "resume", []string{"read", "run"}, "ask", config.APITokenBinding{})
	other := f.token(t, "other", []string{"read", "run"}, "ask", config.APITokenBinding{})
	first := f.do(t, token, http.MethodPost, "/tasks", map[string]any{"prompt": "first"}).accepted(t)
	firstDone := f.waitBatchDone(t, token, first.RootID)
	var child string
	for _, node := range firstDone.Nodes {
		if node.Kind == "task" {
			child = node.ChildSessionID
		}
	}
	require.NotEmpty(t, child)
	before, err := f.app.Messages.List(t.Context(), child)
	require.NoError(t, err)

	resumed := f.do(t, token, http.MethodPost, "/tasks", map[string]any{"prompt": "follow up", "resume_session_id": child}).accepted(t)
	resumedDone := f.waitBatchDone(t, token, resumed.RootID)
	require.Equal(t, "completed", resumedDone.State)
	for _, node := range resumedDone.Nodes {
		if node.Kind == "task" {
			require.Equal(t, child, node.ChildSessionID, "the resume continued the same child, it did not create another")
		}
	}
	after, err := f.app.Messages.List(t.Context(), child)
	require.NoError(t, err)
	require.Greater(t, len(after), len(before), "resuming appends to the child's conversation")

	// Not the owner's child: another token's child, the service session itself, an unrelated session, a missing one.
	otherRoot := f.do(t, other, http.MethodPost, "/tasks", map[string]any{"prompt": "theirs"}).accepted(t)
	otherDone := f.waitBatchDone(t, other, otherRoot.RootID)
	var foreignChild string
	for _, node := range otherDone.Nodes {
		if node.Kind == "task" {
			foreignChild = node.ChildSessionID
		}
	}
	unrelated, err := f.app.Sessions.Create(t.Context(), "unrelated")
	require.NoError(t, err)
	for name, target := range map[string]string{
		"another token's child": foreignChild,
		"the service session":   serviceSessionID(token2ID(t, f, token)),
		"an unrelated session":  unrelated.ID,
		"a missing session":     "no-such-session",
	} {
		resp := f.do(t, token, http.MethodPost, "/tasks", map[string]any{"prompt": "x", "resume_session_id": target})
		require.Equal(t, http.StatusBadRequest, resp.Status, "%s: %s", name, resp.Body)
		require.Contains(t, string(resp.Body), "not a child")
	}
}

func TestAPIBatchAgentDepthCaps(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		want int
	}{
		{"default", `{"mode":"parallel","items":[{"tool":"agent","input":{"prompt":"p"}}]}`, 2},
		{"narrow", `{"max_agent_depth":1,"mode":"parallel","items":[{"tool":"agent","input":{"prompt":"p"}}]}`, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newBatchFixture(t, batchTextProvider("depth"))
			token := f.token(t, "depth", []string{"read", "run"}, "ask", config.APITokenBinding{})
			accepted := f.do(t, token, http.MethodPost, "/batches", tc.body).accepted(t)
			fac, err := f.app.BatchCLIStore()
			require.NoError(t, err)
			snapshot, err := fac.Store.Read(t.Context(), serviceSessionID(token2ID(t, f, token)), accepted.RootID)
			require.NoError(t, err)
			found := false
			for _, node := range snapshot.Nodes {
				if node.Kind != "task" || !node.TaskPayload.Valid {
					continue
				}
				var leaf agent.BatchCLITask
				require.NoError(t, json.Unmarshal([]byte(node.TaskPayload.String), &leaf))
				require.NotNil(t, leaf.AgentDepth)
				require.Equal(t, tc.want, *leaf.AgentDepth)
				found = true
			}
			require.True(t, found)
		})
	}
	f := newBatchFixture(t, batchTextProvider("depth"))
	token := f.token(t, "depth", []string{"read", "run"}, "ask", config.APITokenBinding{})
	for _, routeCase := range []struct{ path, body string }{
		{"/tasks", `{"prompt":"p","max_agent_depth":3}`},
		{"/batches", `{"max_agent_depth":3,"mode":"parallel","items":[{"tool":"agent","input":{"prompt":"p"}}]}`},
	} {
		resp := f.do(t, token, http.MethodPost, routeCase.path, routeCase.body)
		require.Equal(t, http.StatusBadRequest, resp.Status, string(resp.Body))
	}
	before, err := f.app.Sessions.ListAll(t.Context())
	require.NoError(t, err)
	for _, routeCase := range []struct{ path, body string }{
		{"/tasks", `{"prompt":"p","max_agent_depth":0}`},
		{"/batches", `{"max_agent_depth":0,"items":[{"tool":"agent","input":{"prompt":"p"}}]}`},
	} {
		zero := f.do(t, token, http.MethodPost, routeCase.path, routeCase.body)
		require.Equal(t, http.StatusBadRequest, zero.Status, string(zero.Body))
		require.Contains(t, string(zero.Body), agent.ErrAgentDepthExceeded.Error())
	}
	after, err := f.app.Sessions.ListAll(t.Context())
	require.NoError(t, err)
	require.Len(t, after, len(before), "exhausted intake must refuse before creating any service or child session")
	valid := f.do(t, token, http.MethodPost, "/tasks", `{"prompt":"p","max_agent_depth":1}`)
	require.Equal(t, http.StatusAccepted, valid.Status, "a refused zero-cap request must not lower the next request's budget: %s", string(valid.Body))
}

func TestBatchIntakeDoneLeafWithOutputIsReturned(t *testing.T) {
	f := newBatchFixture(t, batchTextProvider("ok"))
	token := f.token(t, "output", []string{"read", "run"}, "ask", config.APITokenBinding{Kind: "batch", Batch: &config.APITokenBatchBinding{Tools: []string{"bash"}, MaxRoots: 2, MaxParallel: 2}})
	owner := serviceSessionID(token2ID(t, f, token))
	f.app.BatchAutoApproveOwner(owner)
	accepted := f.do(t, token, http.MethodPost, "/batches", `{"mode":"parallel","items":[{"tool":"bash","input":{"command":"echo output-present"}}]}`).accepted(t)
	done := f.waitBatchDone(t, token, accepted.RootID)
	var leaf apiBatchNode
	for _, node := range done.Nodes {
		if node.Kind == "task" {
			leaf = node
		}
	}
	require.NotEmpty(t, leaf.ID)
	require.Equal(t, "completed", leaf.State)
	output, err := f.app.BatchNodeOutput(t.Context(), owner, accepted.RootID, leaf.ID)
	require.NoError(t, err)
	require.Contains(t, output, "output-present")
	f.service.Mu.Lock()
	_, watching := f.service.Watching[accepted.RootID]
	f.service.Mu.Unlock()
	require.True(t, watching, "output is retrieved while the production listener still watches the root")

	response := f.do(t, token, http.MethodGet, "/batches/"+accepted.RootID, nil)
	require.Equal(t, http.StatusOK, response.Status, string(response.Body))
	var body apiBatch
	require.NoError(t, json.Unmarshal(response.Body, &body), string(response.Body))
	var returned *apiBatchNode
	for i := range body.Nodes {
		if body.Nodes[i].ID == leaf.ID {
			returned = &body.Nodes[i]
		}
	}
	require.NotNil(t, returned)
	require.NotNil(t, returned.Output)
	require.Equal(t, output, *returned.Output)
	require.False(t, returned.OutputExpired)
}

func TestBatchIntakeUnavailableFinishedOutputIsLabeledUnavailable(t *testing.T) {
	f := newBatchFixture(t, batchTextProvider("ok"))
	token := f.token(t, "unavailable", []string{"read", "run"}, "ask", config.APITokenBinding{Kind: "batch", Batch: &config.APITokenBatchBinding{Tools: []string{"bash"}, MaxRoots: 2, MaxParallel: 2}})
	owner := serviceSessionID(token2ID(t, f, token))
	f.app.BatchAutoApproveOwner(owner)
	accepted := f.do(t, token, http.MethodPost, "/batches", `{"mode":"parallel","items":[{"tool":"bash","input":{"command":"echo output-present"}}]}`).accepted(t)
	done := f.waitBatchDone(t, token, accepted.RootID)
	var leaf apiBatchNode
	for _, node := range done.Nodes {
		if node.Kind == "task" {
			leaf = node
		}
	}
	require.NotEmpty(t, leaf.ID)
	require.Equal(t, "completed", leaf.State)
	output, err := f.app.BatchNodeOutput(t.Context(), owner, accepted.RootID, leaf.ID)
	require.NoError(t, err)
	require.Contains(t, output, "output-present")

	// Release the finished root through the existing service seam, then stop
	// advertising it as live. This deterministically exercises unavailable
	// output without a timer or actual process restart.
	require.NoError(t, f.app.BatchRelease(t.Context(), owner, accepted.RootID))
	f.service.Mu.Lock()
	_, watching := f.service.Watching[accepted.RootID]
	f.service.Mu.Unlock()
	require.True(t, watching, "the production listener still watches the root before release")
	f.service.Mu.Lock()
	delete(f.service.Watching, accepted.RootID)
	_, watching = f.service.Watching[accepted.RootID]
	f.service.Mu.Unlock()
	require.False(t, watching, "the root is non-live for the REST read")
	response := f.do(t, token, http.MethodGet, "/batches/"+accepted.RootID, nil)
	require.Equal(t, http.StatusOK, response.Status, string(response.Body))
	var body apiBatch
	require.NoError(t, json.Unmarshal(response.Body, &body), string(response.Body))
	var unavailable *apiBatchNode
	for i := range body.Nodes {
		if body.Nodes[i].ID == leaf.ID {
			unavailable = &body.Nodes[i]
		}
	}
	require.NotNil(t, unavailable)
	require.Nil(t, unavailable.Output, "non-live finished output is not read")
	require.Equal(t, "unavailable", unavailable.OutputStatus, "the DTO marks non-live finished output unavailable")
	require.False(t, unavailable.OutputExpired)
}

// TestBatchIntakeDoneLeafWithEmptyOutputIsAvailable verifies that a successful
// empty output remains explicitly present in the REST DTO. The test uses an
// ask token with the same production auto-approve seam used for auto mode,
// since auto tokens cannot carry batch bindings. It verifies completion and
// a successful direct empty-output lookup before checking the REST JSON.
func TestBatchIntakeDoneLeafWithEmptyOutputIsAvailable(t *testing.T) {
	f := newBatchFixture(t, batchTextProvider("ok"))
	token := f.token(t, "silent", []string{"read", "run"}, "ask", config.APITokenBinding{Kind: "batch", Batch: &config.APITokenBatchBinding{Tools: []string{"bash"}, MaxRoots: 2, MaxParallel: 2}})
	// "auto" tokens cannot carry a batch binding (admin-scope conflict), so the
	// owner is preapproved through the same exported seam the service uses.
	owner := serviceSessionID(token2ID(t, f, token))
	f.app.BatchAutoApproveOwner(owner)
	accepted := f.do(t, token, http.MethodPost, "/batches", `{"mode":"parallel","items":[{"tool":"bash","input":{"command":"true"}}]}`).accepted(t)
	done := f.waitBatchDone(t, token, accepted.RootID)
	var leaf apiBatchNode
	for _, node := range done.Nodes {
		if node.Kind == "task" {
			leaf = node
		}
	}
	require.NotEmpty(t, leaf.ID)
	require.Equal(t, "completed", leaf.State, "the auto-approved `true` leaf finishes successfully")
	silent, err := f.app.BatchNodeOutput(t.Context(), owner, accepted.RootID, leaf.ID)
	require.NoError(t, err, "the output lookup for the silent leaf must succeed")
	require.Empty(t, silent, "the completed leaf's stored output is genuinely empty")
	response := f.do(t, token, http.MethodGet, "/batches/"+accepted.RootID, nil)
	require.Equal(t, http.StatusOK, response.Status, string(response.Body))
	raw := string(response.Body)
	var body apiBatch
	require.NoError(t, json.Unmarshal(response.Body, &body), raw)
	var labeled *apiBatchNode
	for i := range body.Nodes {
		if body.Nodes[i].ID == leaf.ID {
			labeled = &body.Nodes[i]
		}
	}
	require.NotNil(t, labeled, "the silent leaf appears by ID in the response body: %s", raw)
	require.Equal(t, "available", labeled.OutputStatus)
	require.False(t, labeled.OutputExpired)
	require.Contains(t, raw, `"output":""`, "known-empty output is explicitly represented")
	require.NotContains(t, raw, `"logic"`, "old views expose no logic members")

	// The typed apiclient decodes the same wire body: the available empty
	// output keeps its status and its explicit empty value.
	client := f.apiClient(t, token)
	typed, typedErr := client.GetBatch(t.Context(), accepted.RootID)
	require.NoError(t, typedErr)
	for _, node := range typed.Nodes {
		if node.ID == leaf.ID {
			require.Equal(t, "available", node.OutputStatus, "the typed client keeps the status of an empty output")
			require.NotNil(t, node.Output, "the typed client keeps the explicit empty value")
			require.Empty(t, *node.Output, "the typed client keeps the explicit empty value")
			require.False(t, node.OutputExpired)
		}
	}
}

// TestBatchIntakeReplayDigestIsLiteralBodyPlusRoleSnapshotHash pins the exact
// replay digest bytes (RC-G1 stamp, lane basegaps). The submit reference
// stores hashShort(body+BatchRoleSnapshotHash(normalized), 16)
// (internal/serve/server/rest/apibatch/service.go:263, hashShort at :191–194
// = first 16 hex chars of sha256) next to hashShort(key, 16) inside
// "batch-cli:api:<tokenID>:<keyHash>:<bodyHash>:<rootID>" (service.go:198–213).
// The body operand is the LITERAL request bytes, not a re-serialization: a
// whitespace-variant of the same parsed batch conflicts under the same key
// (asserted in TestBatchIntakeIdempotencyIsDurableAndBodyBound). For a spec
// whose agent leaves carry no role, admission returns the spec unchanged
// (batch_role_admission.go:131–141) so no snapshot is ever appended and
// BatchRoleSnapshotHash marshals a NIL []any slice (batch_role_admission.go
// :299-302): json.Marshal(nil slice) emits the literal bytes "null", NOT
// "[]", so the role operand is hex(sha256("null")) =
// 74234e98afe7498fb5daf1f36ac2d78acc339464f950703b8c019892f982b90b.
// The digest preimage is therefore exactly:
//
//	utf8(literal body) ++ hex(sha256("null"))   (concatenated ASCII hex, no separator)
func TestBatchIntakeReplayDigestIsLiteralBodyPlusRoleSnapshotHash(t *testing.T) {
	f := newBatchFixture(t, batchTextProvider("ok"))
	token := f.token(t, "digest", []string{"read", "run"}, "ask", config.APITokenBinding{})
	const body = `{"mode":"parallel","items":[{"tool":"agent","input":{"prompt":"same"}}]}`

	// Independently computed oracle: sha256(literal body bytes + role snapshot
	// hash hex). The FULL 64-hex digest is frozen as a literal (independently
	// recomputed with a standalone hashlib script over the exact preimage
	// bytes, not a guess and not copied from a test run); the stored submit
	// reference keeps only its first 16 hex chars (service.go:263, hashShort
	// :191–194). Freezing the whole digest means an encoder change (hashing a
	// re-serialized body, the parsed spec, the key, or a longer/shorter
	// truncation) breaks this assertion instead of silently re-scoping every
	// replay. roleSnapshotHash = hex(sha256("null")) because the nil snapshot
	// slice marshals as null.
	const roleSnapshotHash = "74234e98afe7498fb5daf1f36ac2d78acc339464f950703b8c019892f982b90b"
	sum := sha256.Sum256([]byte(body + roleSnapshotHash))
	expectedBodyDigest := hex.EncodeToString(sum[:])
	const expectedBodyDigestConstant = "4a2c8a65f2ff9fc61369ce9a34d07b801118b6aa2ba10f80b78175b9a7703ceb"
	const expectedBodyDigestPrefix = "4a2c8a65f2ff9fc6"
	// Full calculated digest must equal the frozen literal, and the frozen
	// 16-char prefix constant must equal both the head of that digest and the
	// stored reference truncation.
	require.Equal(t, expectedBodyDigestConstant, expectedBodyDigest,
		"the literal FULL sha256 digest must equal the independently computed sha256 of literal body bytes + role snapshot hash; if this fails the encoder moved and the constant must be re-derived from service.go:263, not regressed")
	require.Equal(t, expectedBodyDigestPrefix, expectedBodyDigestConstant[:16],
		"the frozen 16-char prefix constant is the head of the frozen full digest")

	const idempotencyKey = "digest-key"
	accepted := f.do(t, token, http.MethodPost, "/batches", body, "Idempotency-Key", idempotencyKey).accepted(t)
	require.False(t, accepted.Replayed)

	fac, err := f.app.BatchCLIStore()
	require.NoError(t, err)
	roots, err := fac.Store.BatchAPIRoots(t.Context(), serviceSessionID(token2ID(t, f, token)))
	require.NoError(t, err)
	require.NotEmpty(t, roots)
	const expectedKeyDigest = "a4e354d72cf17a12" // hex(sha256("digest-key"))[:16]
	found := false
	for _, root := range roots {
		if root.Root != accepted.RootID {
			continue
		}
		found = true
		rest, ok := strings.CutPrefix(root.Ref, "batch-cli:api:"+token2ID(t, f, token)+":")
		require.True(t, ok, "submit reference keeps the token-scoped api family: %s", root.Ref)
		parts := strings.Split(rest, ":")
		require.Len(t, parts, 3, "ref = keyHash:bodyHash:rootID: %s", root.Ref)
		require.Equal(t, expectedKeyDigest, parts[0], "the key is hashed as sha256(key)[:16], never stored raw")
		require.Equal(t, expectedBodyDigestPrefix, parts[1],
			"the stored body digest is hashShort(literal body bytes + role snapshot hash, 16) (service.go:263), i.e. the frozen 16-char prefix of the full frozen digest")
		require.Equal(t, accepted.RootID, parts[2])
	}
	require.True(t, found, "the accepted root carries its submit reference")

	// A whitespace re-serialization of the identical parsed batch is a
	// DIFFERENT digest over the literal bytes: it must conflict, not replay.
	respaced := f.do(t, token, http.MethodPost, "/batches", `{ "mode" : "parallel", "items":[{"tool":"agent","input":{"prompt":"same"}}] }`, "Idempotency-Key", idempotencyKey)
	require.Equal(t, http.StatusUnprocessableEntity, respaced.Status, string(respaced.Body),
		"whitespace-only bytes change the digest and conflict under the same key")
	require.NotContains(t, string(respaced.Body), accepted.RootID)
}

// TestBatchIntakeReplayDigestIncludesTheLogicSnapshot pins the logic operand
// of the replay digest. The submit reference stores
// hashShort(literal body + BatchRoleSnapshotHash(normalized), 16); the
// BatchRoleSnapshotHash operand MUST include the author-logic metadata of
// every logic leaf, so the same key with a body whose needs/if differ can
// never replay the old graph. This oracle is computed independently of the
// production hash: the snapshot slice for the two leaves below (every leaf
// carrying an id is a logic leaf, including the plain needs target b) marshals
// as [{"node":"root.1","name":"a","needs":["b"],"if":"always()"},
// {"node":"root.2","name":"b","needs":null}] (field order fixed by the struct
// in batch_role_admission.go, not by a map).
// Removing the LogicMetadata operand from BatchRoleSnapshotHash changes the
// digest and turns this assertion red.
func TestBatchIntakeReplayDigestIncludesTheLogicSnapshot(t *testing.T) {
	f := newBatchFixture(t, batchTextProvider("ok"))
	token := f.token(t, "logicdigest", []string{"read", "run"}, "ask", config.APITokenBinding{})
	const body = `{"mode":"parallel","items":[{"id":"a","needs":["b"],"if":"always()","tool":"agent","input":{"prompt":"logic digest"}},{"id":"b","tool":"agent","input":{"prompt":"logic digest"}}]}`

	type logicSnapshotEntry struct {
		Node  string   `json:"node"`
		Name  string   `json:"name"`
		Needs []string `json:"needs"`
		If    *string  `json:"if,omitempty"`
	}
	ifSource := "always()"
	snapshots := []logicSnapshotEntry{
		{Node: "root.1", Name: "a", Needs: []string{"b"}, If: &ifSource},
		{Node: "root.2", Name: "b"},
	}
	snapshotJSON, err := json.Marshal(snapshots)
	require.NoError(t, err)
	snapshotSum := sha256.Sum256(snapshotJSON)
	digestSum := sha256.Sum256([]byte(body + hex.EncodeToString(snapshotSum[:])))
	expectedDigest := hex.EncodeToString(digestSum[:])[:16]

	const idempotencyKey = "logic-digest-key"
	accepted := f.do(t, token, http.MethodPost, "/batches", body, "Idempotency-Key", idempotencyKey).accepted(t)
	require.False(t, accepted.Replayed)

	fac, err := f.app.BatchCLIStore()
	require.NoError(t, err)
	roots, err := fac.Store.BatchAPIRoots(t.Context(), serviceSessionID(token2ID(t, f, token)))
	require.NoError(t, err)
	found := false
	for _, root := range roots {
		if root.Root != accepted.RootID {
			continue
		}
		found = true
		rest, ok := strings.CutPrefix(root.Ref, "batch-cli:api:"+token2ID(t, f, token)+":")
		require.True(t, ok, "submit reference keeps the token-scoped api family: %s", root.Ref)
		parts := strings.Split(rest, ":")
		require.Len(t, parts, 3, "ref = keyHash:bodyHash:rootID: %s", root.Ref)
		require.Equal(t, expectedDigest, parts[1],
			"the stored body digest includes the logic snapshot operand: if this fails, BatchRoleSnapshotHash dropped the author-logic metadata")
	}
	require.True(t, found, "the accepted root carries its submit reference")

	// The same key with a body whose `needs` resolve differently must
	// conflict, never replay the old graph. The third node exists only so the
	// renamed need parses; only a's needs differ from the accepted body.
	changed := f.do(t, token, http.MethodPost, "/batches",
		`{"mode":"parallel","items":[{"id":"a","needs":["c"],"if":"always()","tool":"agent","input":{"prompt":"logic digest"}},{"id":"b","tool":"agent","input":{"prompt":"logic digest"}},{"id":"c","tool":"agent","input":{"prompt":"logic digest"}}]}`,
		"Idempotency-Key", idempotencyKey)
	require.Equal(t, http.StatusUnprocessableEntity, changed.Status, string(changed.Body))
	require.NotContains(t, string(changed.Body), accepted.RootID)

	// The same key with a body differing ONLY in `if` must also conflict —
	// the predicate source is part of the role snapshot operand of the
	// digest — never replay the old root.
	changedIf := f.do(t, token, http.MethodPost, "/batches",
		`{"mode":"parallel","items":[{"id":"a","needs":["b"],"if":"success()","tool":"agent","input":{"prompt":"logic digest"}},{"id":"b","tool":"agent","input":{"prompt":"logic digest"}}]}`,
		"Idempotency-Key", idempotencyKey)
	require.Equal(t, http.StatusUnprocessableEntity, changedIf.Status, string(changedIf.Body))
	require.NotContains(t, string(changedIf.Body), accepted.RootID)
}
