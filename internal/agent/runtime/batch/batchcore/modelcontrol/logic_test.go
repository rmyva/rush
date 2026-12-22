package modelcontrol

// MODEL-LOGIC lane tests: the raw batch_run/batch_add tool-argument gate
// (logic.go) and the model BuildSpec logic-leaf path (spec.go).
//
// Oracles:
//   - every raw diagnostic carries the CLI's exact code, path and byte
//     offset (duplicate logic keys, duplicated items arrays, wrong-case
//     aliases, later-lane spellings, null/empty/type/placement);
//   - a legacy spec without logic members passes the raw gate unchanged;
//   - BuildSpec turns logic items into engine-admissible leaves: the whole
//     spec passes a real jobbatch Submit event, and an unknown sibling need
//     is rejected by the engine's binder with a typed path.

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchmeta"
	toolwrap "github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatchread"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch/logic"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

func TestBatchSpecFormatsDocumentsModelAddContract(t *testing.T) {
	doc, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "..", "..", "docs", "batch-spec-formats.md"))
	require.NoError(t, err)
	text := string(doc)
	addExample := strings.Index(text, `"id":"next1"`)
	followup := strings.Index(text, `"id":"next2"`)
	require.NotEqual(t, -1, addExample, "document the model batch_add example")
	require.NotEqual(t, -1, followup, "document the dependent appended member")
	require.Less(t, addExample, followup, "next1 must appear before next2")
	require.Contains(t, text[followup:], `"needs":["guide","next1"]`)
	require.Contains(t, text, "generic invalid-parameters decode failure")
}

func modelLogicDiagnostic(t *testing.T, tool, raw string) *logic.Diagnostic {
	t.Helper()
	err := CheckModelCallLogic(tool, raw)
	require.Error(t, err, "raw gate must reject: %s", raw)
	diag, ok := err.(*logic.Diagnostic)
	require.True(t, ok, "rejection must be a typed *logic.Diagnostic, got %T: %v", err, err)
	return diag
}

func TestModelRawGateDiagnostics(t *testing.T) {
	cases := []struct {
		name    string
		tool    string
		raw     string
		code    string
		path    string
		feature string
		// offset pins the byte offset of the offending key relative to the
		// SAME enclosing raw object the external CLI walker reports (the
		// item object for item members, the spec/args object for items and
		// spec), the CLI diagnostic convention.
		offset int
	}{
		{
			name: "duplicate if key on one item",
			tool: "batch_run",
			raw:  `{"spec":{"mode":"parallel","items":[{"tool":"view","input":{},"if":"failure()","if":"always()"}]}}`,
			code: "duplicate_field", path: "items[0].if", feature: "logic", offset: 43,
		},
		{
			name: "duplicate needs key",
			tool: "batch_run",
			raw:  `{"spec":{"mode":"parallel","items":[{"tool":"view","needs":["a"],"needs":["b"],"input":{}}]}}`,
			code: "duplicate_field", path: "items[0].needs", feature: "logic", offset: 29,
		},
		{
			name: "duplicate items arrays",
			tool: "batch_run",
			raw:  `{"spec":{"mode":"parallel","items":[{"tool":"view","input":{}}],"items":[{"id":"x","needs":["y"],"tool":"view","input":{}}]}}`,
			code: "duplicate_field", path: "items", feature: "logic", offset: 56,
		},
		{
			name: "wrong-case needs alias",
			tool: "batch_run",
			raw:  `{"spec":{"mode":"parallel","items":[{"tool":"view","NEEDS":["a"],"input":{}}]}}`,
			code: "wrong_case_field", path: "items[0].NEEDS", feature: "logic", offset: 15,
		},
		{
			name: "wrong-case id alias",
			tool: "batch_run",
			raw:  `{"spec":{"mode":"parallel","items":[{"ID":"a","tool":"view","input":{}}]}}`,
			code: "wrong_case_field", path: "items[0].ID", feature: "logic", offset: 1,
		},
		{
			name: "non-boolean continue_on_error",
			tool: "batch_run",
			raw:  `{"spec":{"mode":"parallel","items":[{"tool":"view","continue_on_error":"true","input":{}}]}}`,
			code: "invalid_type", path: "items[0].continue_on_error", feature: "logic", offset: 15,
		},
		{
			name: "continue_on_error on a nested batch container",
			tool: "batch_run",
			raw:  `{"spec":{"mode":"parallel","items":[{"continue_on_error":true,"batch":{"mode":"parallel","items":[{"tool":"view","input":{}}]}}]}}`,
			code: "invalid_placement", path: "items[0].continue_on_error", feature: "logic", offset: 1,
		},
		{
			name: "later-lane matrix alias on nested batch",
			tool: "batch_run",
			raw:  `{"spec":{"mode":"parallel","items":[{"batch":{"mode":"parallel","items":[{"tool":"view","Matrix":[1],"input":{}}]}}]}}`,
			code: "wrong_case_field", path: "items[0].batch.items[0].Matrix", feature: "logic", offset: 15,
		},
		{
			name: "logic member on nested batch container",
			tool: "batch_run",
			raw:  `{"spec":{"mode":"parallel","items":[{"needs":["a"],"batch":{"mode":"parallel","items":[{"tool":"view","input":{}}]}}]}}`,
			code: "invalid_placement", path: "items[0].needs", feature: "logic", offset: 1,
		},
		{
			name: "null id",
			tool: "batch_run",
			raw:  `{"spec":{"mode":"parallel","items":[{"id":null,"tool":"view","input":{}}]}}`,
			code: "invalid_null", path: "items[0].id", feature: "logic", offset: 1,
		},
		{
			name: "empty id string",
			tool: "batch_run",
			raw:  `{"spec":{"mode":"parallel","items":[{"id":"","tool":"view","input":{}}]}}`,
			code: "empty_id", path: "items[0].id", feature: "logic", offset: 1,
		},
		{
			name: "empty needs array",
			tool: "batch_run",
			raw:  `{"spec":{"mode":"parallel","items":[{"tool":"view","needs":[],"input":{}}]}}`,
			code: "empty_needs", path: "items[0].needs", feature: "logic", offset: 15,
		},
		{
			name: "non-string need member",
			tool: "batch_run",
			raw:  `{"spec":{"mode":"parallel","items":[{"tool":"view","needs":["a",1],"input":{}}]}}`,
			code: "invalid_type", path: "items[0].needs[1]", feature: "logic", offset: 15,
		},
		{
			name: "mixed tool and batch item",
			tool: "batch_run",
			raw:  `{"spec":{"mode":"parallel","items":[{"tool":"view","batch":{"mode":"parallel","items":[{"tool":"view","input":{}}]}}]}}`,
			code: "invalid_placement", path: "items[0]", feature: "logic", offset: 15,
		},
		{
			name: "mixed tool and batch add item",
			tool: "batch_add",
			raw:  `{"items":[{"tool":"view","batch":{"mode":"parallel","items":[{"tool":"view","input":{}}]}}]}`,
			code: "invalid_placement", path: "items[0]", feature: "logic", offset: 15,
		},
		{
			name: "add fragment duplicate id key",
			tool: "batch_add",
			raw:  `{"root_id":"R","items":[{"id":"a","id":"b","tool":"view","input":{}}]}`,
			code: "duplicate_field", path: "items[0].id", feature: "logic", offset: 10,
		},
		{
			name: "add fragment later-lane answers",
			tool: "batch_add",
			raw:  `{"root_id":"R","items":[{"tool":"view","answers":{"x":1},"input":{}}]}`,
			code: "not_yet_available", path: "items[0].answers", feature: "answers", offset: 15,
		},
		{
			name: "add fragment duplicate items arrays",
			tool: "batch_add",
			raw:  `{"root_id":"R","items":[{"tool":"view","input":{}}],"items":[{"tool":"view","input":{}}]}`,
			code: "duplicate_field", path: "items", feature: "logic", offset: 52,
		},
		{
			name: "nested duplicate batch objects with earlier forbidden id",
			tool: "batch_run",
			raw:  `{"spec":{"mode":"parallel","items":[{"batch":{"mode":"parallel","items":[{"id":null,"tool":"view","input":{}}]},"batch":{"mode":"parallel","items":[{"tool":"view","input":{}}]}}]}}`,
			// The earlier batch object carries `id:null`, but the duplicate
			// batch rule fires BEFORE the walk descends, so the hidden member
			// can never bypass the gate. Offset 76 is the second `"batch"`
			// opening quote inside the item object (CLI enclosing-object
			// convention, counted by hand: `{`=0, `"batch"`=1, `:`=8, the
			// 66-byte first batch value at 9..74, `,`=75, second key at 76).
			code: "duplicate_field", path: "items[0].batch", feature: "logic", offset: 76,
		},
		{
			name: "nested duplicate items arrays inside batch",
			tool: "batch_add",
			raw:  `{"root_id":"R","items":[{"batch":{"mode":"parallel","items":[{"tool":"view","input":{}}],"items":[{"tool":"view","input":{}}]}}]}`,
			// Envelope/nested locations are policed identically: the duplicate
			// is at the nested batch object level, path items[0].batch.items,
			// offset relative to THAT object (CLI parity).
			code: "duplicate_field", path: "items[0].batch.items", feature: "logic", offset: 56,
		},
		{
			name: "duplicate spec envelope member",
			tool: "batch_run",
			raw:  `{"spec":{"mode":"parallel","items":[{"tool":"view","continue_on_error":true,"input":{}}]},"spec":{"mode":"parallel","items":[{"tool":"view","input":{}}]}}`,
			code: "duplicate_field", path: "spec", feature: "logic", offset: 90,
		},
		{
			name: "wrong-case spec envelope alias",
			tool: "batch_run",
			raw:  `{"Spec":{"mode":"parallel","items":[{"id":"a","tool":"view","input":{}}]}}`,
			code: "wrong_case_field", path: "Spec", feature: "logic", offset: 1,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			diag := modelLogicDiagnostic(t, tc.tool, tc.raw)
			require.Equal(t, tc.code, diag.Code)
			require.Equal(t, tc.path, diag.Path)
			require.Equal(t, tc.feature, diag.Feature)
			require.Equal(t, tc.offset, diag.Offset, "byte offset of the offending key in the enclosing raw object")
		})
	}
}

// TestModelRawGateDuplicateIfOffset pins the exact byte offset of the
// duplicated key relative to the enclosing item object's raw bytes, the
// same convention the external CLI walker reports.
func TestModelRawGateDuplicateIfOffset(t *testing.T) {
	item := `{"tool":"view","input":{},"if":"failure()","if":"always()"}`
	err := walkModelLogicNode([]byte(item), "items[0]")
	require.Error(t, err)
	diag, ok := err.(*logic.Diagnostic)
	require.True(t, ok)
	require.Equal(t, "duplicate_field", diag.Code)
	require.Equal(t, "items[0].if", diag.Path)
	require.Equal(t, 43, diag.Offset, "byte offset of the second \"if\" opening quote inside the item object (hand count: {=0, tool=1, :7, view=8, ,14, input=15, :22, {}=23, ,25, first if=26, :30, failure()=31, ,42, second if=43)")
}

// TestModelRawGateAcceptsLegacy proves the gate is invisible for calls
// without logic members, including lenient legacy spellings and unknown
// extra keys (G1: no behavior change without the new fields).
func TestModelRawGateAcceptsLegacy(t *testing.T) {
	legacy := []string{
		`{"spec":{"mode":"parallel","items":[{"tool":"view","input":{"x":1},"timeout":"45s"}]}}`,
		`{"spec":{"Mode":"sequential","items":[{"tool":"view","Timeout":"5s","input":{}}]}}`,
		`{"spec":{"mode":"parallel","items":[{"tool":"view","input":{}}],"unknown_key":{"nested":[1,2]}}}`,
		`{"root_id":"R","items":[{"tool":"view","input":{}}],"parent_id":"R.1"}`,
	}
	for _, raw := range legacy {
		require.NoError(t, CheckModelCallLogic("batch_run", raw))
		require.NoError(t, CheckModelCallLogic("batch_add", raw))
	}
	require.NoError(t, CheckModelCallLogic("batch_run", `{"spec":{"mode":"parallel","items":[{"tool":"view","input":{},"if":"failure()"}]}}`), "a well-formed logic item passes the raw gate; typing is checked here, semantics by the binder")
	require.NoError(t, CheckModelCallLogic("batch_status", `{"whatever":1}`), "non-spec calls are not gated")
}

// modelLogicSpecDeps mirrors the production model deps closely enough for
// the engine binder: leaves resolve, measurement is bounded.
func modelLogicSpecDeps(t *testing.T) SpecDeps {
	t.Helper()
	return SpecDeps{
		HasRegistry: true, MaxDepth: 8, MaxNodes: 64,
		Measure: func(specs []jobbatch.Spec) (int, int, error) {
			return 1, len(specs), nil
		},
		BuildLeaf: func(item Item, path string, agentDepth int) (*jobbatch.TaskSpec, error) {
			payload, err := json.Marshal(map[string]any{"tool": item.Tool, "input": item.Input})
			require.NoError(t, err)
			return &jobbatch.TaskSpec{Kind: "controlled", Payload: payload}, nil
		},
	}
}

func stampLogicTestKinds(spec jobbatch.Spec) {
	if spec.Task != nil {
		if spec.Task.Kind == "" {
			spec.Task.Kind = "controlled"
		}
		return
	}
	if spec.Batch == nil {
		return
	}
	for i := range spec.Batch.Items {
		stampLogicTestKinds(spec.Batch.Items[i])
	}
}

func submitLogicSpec(t *testing.T, spec jobbatch.Spec) error {
	t.Helper()
	stampLogicTestKinds(spec)
	eng, err := jobbatch.NewEngine(jobbatch.Limits{MaxConcurrent: 1, MaxDepth: 33, MaxNodes: 65536})
	require.NoError(t, err)
	_, err = eng.Apply(jobbatch.Event{Type: jobbatch.EventSubmit, Root: "R", Spec: spec})
	return err
}

func strPtr(s string) *string { return &s }

// TestBuildSpecModelLogicLeavesAdmit proves the model path constructs the
// same graph as the CLI: a join/diagnose shape passes a real Submit event,
// and the engine binder rejects an unknown sibling need with a typed path.
func TestBuildSpecModelLogicLeavesAdmit(t *testing.T) {
	spec, err := BuildSpec(Spec{Mode: "parallel", Items: []Item{
		{Tool: "view", Input: json.RawMessage(`{}`), ID: strPtr("guide")},
		{Tool: "view", Input: json.RawMessage(`{}`), ID: strPtr("readme")},
		{Tool: "view", Input: json.RawMessage(`{}`), ID: strPtr("join"), Needs: []string{"guide", "readme"}},
		{Tool: "view", Input: json.RawMessage(`{}`), ID: strPtr("diagnose"), Needs: []string{"guide", "readme"}, If: strPtr("failure()")},
		{Tool: "view", Input: json.RawMessage(`{}`), ID: strPtr("report"), Needs: []string{"join", "diagnose"}, If: strPtr("always()")},
	}}, 2, modelLogicSpecDeps(t))
	require.NoError(t, err)
	require.NoError(t, submitLogicSpec(t, spec), "the CLI-equivalent join graph must pass a real Submit event")

	// Sibling needs are bound by the engine at Submit, not by BuildSpec.
	unknown, err := BuildSpec(Spec{Mode: "parallel", Items: []Item{
		{Tool: "view", Input: json.RawMessage(`{}`), Needs: []string{"missing"}, If: strPtr("always()")},
	}}, 2, modelLogicSpecDeps(t))
	require.NoError(t, err)
	err = submitLogicSpec(t, unknown)
	require.Error(t, err, "unknown sibling need must be rejected by the engine binder")
	var diag *logic.Diagnostic
	require.ErrorAs(t, err, &diag)
	require.Equal(t, "unknown_need", diag.Code)

	// A nested batch container cannot carry leaf controls.
	_, err = BuildSpec(Spec{Mode: "parallel", Items: []Item{
		{Batch: &Spec{Mode: "parallel", Items: []Item{{Tool: "view", Input: json.RawMessage(`{}`)}}}, Needs: []string{"a"}},
	}}, 2, modelLogicSpecDeps(t))
	require.ErrorAs(t, err, &diag)
	require.Equal(t, "invalid_placement", diag.Code)
}

// TestBuildAddNodesForwardSiblingBindIsOuterOnly proves the Add wrapper
// builds each item once without resolving needs against a partial sibling
// set: an appended item may need another member of the SAME append (the
// engine's single outer bind sees the whole union), and both built leaves
// carry their decision definitions into the one Add request.
func TestBuildAddNodesForwardSiblingBindIsOuterOnly(t *testing.T) {
	items := []Item{
		{Tool: "view", Input: json.RawMessage(`{}`), ID: strPtr("next1")},
		{Tool: "view", Input: json.RawMessage(`{}`), ID: strPtr("next2"), Needs: []string{"base", "next1"}, If: strPtr("always()")},
	}
	specs, err := BuildAddNodes(items, 2, "call-1", func(raw Spec, depth int) (jobbatch.Spec, error) {
		return BuildSpec(raw, depth, modelLogicSpecDeps(t))
	}, func(task *jobbatch.TaskSpec, callID string, maxDepth *int) error { return nil })
	require.NoError(t, err, "the fragment must build per node without rejecting its own appended sibling")
	require.Len(t, specs, 2)
	for i, spec := range specs {
		require.NotNil(t, spec.Task, "appended item %d stays a task leaf", i)
	}
}

// registeredToolDiagnostic drives one registered model tool through the REAL
// NewTools Run wrapper and returns the raw response, so P2 diagnostics are
// asserted on the actual tool boundary (error envelope), not just
// CheckModelCallLogic.
func registeredToolDiagnostic(t *testing.T, toolName, raw string) fantasy.ToolResponse {
	t.Helper()
	var gateTool fantasy.AgentTool
	for _, tool := range NewTools[struct{}](&modelOutputControl{}, nil, nil, false) {
		if tool.Info().Name == toolName {
			gateTool = tool
			break
		}
	}
	require.NotNil(t, gateTool, "registered %s tool missing", toolName)
	resp, err := gateTool.Run(context.Background(), fantasy.ToolCall{ID: "call-1", Name: toolName, Input: raw})
	require.NoError(t, err, "raw-gate rejections surface in the response envelope, not as errors")
	return resp
}

// TestRegisteredBatchRunRejectsDuplicateNestedBatchBeforeDecode drives the
// actual registered batch_run wrapper: a duplicated `batch` object whose
// EARLIER object carries `id:null` must be refused with the typed
// duplicate_field diagnostic before any decoding or walking, so the hidden
// member can never bypass the gate. First assertion to fail under a
// revert-to-walk-after-decode mutation: the response becomes non-error (the
// map decode kept the last batch, the walk never saw the hidden id:null) and
// the exact code/path/byte content below is lost.
func TestRegisteredBatchRunRejectsDuplicateNestedBatchBeforeDecode(t *testing.T) {
	raw := `{"spec":{"mode":"parallel","items":[{"batch":{"mode":"parallel","items":[{"id":null,"tool":"view","input":{}}]},"batch":{"mode":"parallel","items":[{"tool":"view","input":{}}]}}]}}`
	resp := registeredToolDiagnostic(t, "batch_run", raw)
	require.True(t, resp.IsError, "duplicate batch objects must be refused at the tool boundary: %s", resp.Content)
	// CLI scanner convention parity: duplicate_field, path items[0].batch,
	// byte offset 76 of the second "batch" opening quote inside the ITEM
	// object (hand count in the table case above).
	require.Contains(t, string(resp.Content), `logic: duplicate_field at items[0].batch (byte 76)`)
}

// attachLogicFixture is the P1-b attach boundary: Probe always attaches
// live-root-9, the store snapshot carries defs as the root's durable logic
// image (empty Add delta), Deliver records delivery through the returned
// flag. Access.ReadAuthorized resolves through the snapshot's root row
// (owner caller-session), so the fixture read succeeds.
func attachLogicFixture(t *testing.T, defs []db.BatchLogicDefinitionRow, delivered *bool) Mutations[struct{}] {
	t.Helper()
	return attachLogicFixtureDelta(t, defs, nil, delivered)
}

// attachLogicFixtureDelta is attachLogicFixture with an explicit durable Add
// delta (db.BatchLogicImage.Delta), as ReadBatchLogicImage returns it.
func attachLogicFixtureDelta(t *testing.T, defs []db.BatchLogicDefinitionRow, delta []db.BatchLogicDeltaEntry, delivered *bool) Mutations[struct{}] {
	t.Helper()
	store := modelOutputStore{snapshot: sessionbatch.BatchSnapshot{
		Root:  db.BatchNode{RootID: "live-root-9", HostID: "probe-host", Kind: "batch", OwnerSessionID: "caller-session"},
		Logic: db.BatchLogicImage{Definitions: defs, Delta: delta},
	}}
	return Mutations[struct{}]{
		Access: NewAccess(store, nil, modelOutputSessions{}, &modelOutputRunner{}, nil, "probe-host", "probe-runner"),
		Runner: &stampProbeRunner{},
		Probe: func(context.Context, sessionbatch.BatchLiveProbe) (string, bool, error) {
			return "live-root-9", true, nil
		},
		Deliver: func(context.Context, jobbatch.ID, struct{}) (fantasy.ToolResponse, error) {
			*delivered = true
			return fantasy.NewTextResponse("ok"), nil
		},
		Leases: RootLeases{Matches: func(jobbatch.ID, string, string) bool { return true }},
		Invocation: func(struct{}) MutationInvocation {
			return MutationInvocation{
				SessionID: "caller-session", CallID: "call-7",
				RegistryID: "agent", PolicyRegistryID: "agent", RestrictedToolset: "agent",
				DiskBindingID: "disk-1", AgentDepthSet: true,
			}
		},
		Configure:        func(*struct{}, int, *config.Config) {},
		Validate:         func(*struct{}) error { return nil },
		ParentRoleConfig: func(context.Context) (*config.Config, bool) { return nil, false },
		Build: func(raw Spec, _ struct{}, _ *toolwrap.PolicyLeafRegistry, _ int) (jobbatch.Spec, error) {
			items := make([]jobbatch.Spec, 0, len(raw.Items))
			for range raw.Items {
				items = append(items, jobbatch.Spec{Task: &jobbatch.TaskSpec{Kind: "agent"}})
			}
			return jobbatch.Spec{Batch: &jobbatch.BatchSpec{Mode: jobbatch.ModeParallel, Notify: jobbatch.NotifyAll, Items: items}}, nil
		},
		AdmitRoles: func(_ *config.Config, _ *coresession.RoleContract, spec jobbatch.Spec) (jobbatch.Spec, error) {
			return spec, nil
		},
		RewriteLeaf:      func(*jobbatch.TaskSpec, string, *int) error { return nil },
		ValidateSubmit:   func(int, jobbatch.Spec) error { return nil },
		StampCredentials: func(_ context.Context, spec jobbatch.Spec) (jobbatch.Spec, error) { return spec, nil },
		Hash:             marshalSpecHash,
	}
}

func attachRegistry(t *testing.T) *toolwrap.PolicyLeafRegistry {
	t.Helper()
	return toolwrap.NewPolicyToolBuild([]fantasy.AgentTool{
		fantasy.NewAgentTool("agent", "leaf", func(context.Context, Params, fantasy.ToolCall) (fantasy.ToolResponse, error) {
			return fantasy.NewTextResponse(""), nil
		}),
	}).Leaves
}

func ifStr(s string) *string { return &s }

// TestModelRunAttachRejectsChangedLogicDefinition pins the P1-b fix: the
// reservation hash never covers logic definitions (TaskSpec.logic is not
// serialized), so a changed only-`if` or only-`needs` member, a definition
// moved to a different nested parent/ordinal, or a retry that REMOVED all
// logic fields keeps the same (or no) hash signal yet must NOT attach to the
// old graph; the refusal happens after the probe, before delivery. Hand
// trace per case: requestedSubmitLogicDefs derives the engine node IDs
// (root+".1"/".2"; nested batch case root+".1.1"/".1.2"), and
// db.BatchLogicSubmitDefinitionsMatch performs an exact two-directional
// NodeID/definition match against the stored image minus the Add delta; every
// refusal below fails on NodeID or field mismatch with Deliver never invoked.
func TestModelRunAttachRejectsChangedLogicDefinition(t *testing.T) {
	// Stored image: exactly what the engine persisted for the original run.
	defs := []db.BatchLogicDefinitionRow{
		{NodeID: "live-root-9.1", Name: "guide", NeedsJSON: "[]", DefinitionVersion: 1},
		{NodeID: "live-root-9.2", Name: "follower", NeedsJSON: `["guide"]`, IfSource: ifStr("failure()"), DefinitionVersion: 1},
	}
	run := func(t *testing.T, raw Spec) error {
		delivered := false
		m := attachLogicFixture(t, defs, &delivered)
		_, err := m.Run(context.Background(), struct{}{}, attachRegistry(t), raw)
		if err != nil {
			require.False(t, delivered, "a refused attach must never deliver")
		}
		return err
	}
	logicItems := func(ifSrc string, needs []string) Spec {
		return Spec{Mode: "parallel", Items: []Item{
			{Tool: "agent", ID: ifStr("guide"), Input: json.RawMessage(`{}`)},
			{Tool: "agent", ID: ifStr("follower"), Needs: needs, If: ifStr(ifSrc), Input: json.RawMessage(`{}`)},
		}}
	}

	// Changed only-`if`: same payload hash, refused.
	err := run(t, logicItems("always()", []string{"guide"}))
	require.ErrorContains(t, err, "requested sibling logic differs from the live root")

	// Changed only-`needs`: same payload hash, refused.
	err = run(t, logicItems("failure()", []string{"guide", "ghost"}))
	require.ErrorContains(t, err, "requested sibling logic differs from the live root")

	// Removed all logic fields: no hash signal at all, still refused because
	// the original submit stored definitions (empty-vs-nonempty contract).
	err = run(t, Spec{Mode: "parallel", Items: []Item{
		{Tool: "agent", Input: json.RawMessage(`{}`)},
		{Tool: "agent", Input: json.RawMessage(`{}`)},
	}})
	require.ErrorContains(t, err, "requested sibling logic differs from the live root")

	// Same definitions MOVED into a nested batch (ordinal paths root.1.1 and
	// root.1.2 instead of root.1/root.2): refused even though every
	// (name, needs, if) triple is identical — position is identity.
	moved := Spec{Mode: "parallel", Items: []Item{{Batch: &Spec{Mode: "parallel", Items: []Item{
		{Tool: "agent", ID: ifStr("guide"), Input: json.RawMessage(`{}`)},
		{Tool: "agent", ID: ifStr("follower"), Needs: []string{"guide"}, If: ifStr("failure()"), Input: json.RawMessage(`{}`)},
	}}}}}
	err = run(t, moved)
	require.ErrorContains(t, err, "requested sibling logic differs from the live root")

	// Unchanged retry attaches and delivers.
	delivered := false
	m := attachLogicFixture(t, defs, &delivered)
	root, err := m.Run(context.Background(), struct{}{}, attachRegistry(t), logicItems("failure()", []string{"guide"}))
	require.NoError(t, err, "an unchanged logic retry must attach: %v", err)
	require.Equal(t, jobbatch.ID("live-root-9"), root)
	require.True(t, delivered, "the attached retry delivers through the live root")

	// Concurrent same-call retries serialize at RunMu but must independently
	// validate their logic image before delivery: the exact image attaches,
	// while a same-payload divergent image is refused.
	t.Run("concurrent same-call retry checks logic image", func(t *testing.T) {
		var deliveries atomic.Int32
		m := attachLogicFixture(t, defs, new(bool))
		m.Deliver = func(context.Context, jobbatch.ID, struct{}) (fantasy.ToolResponse, error) {
			deliveries.Add(1)
			return fantasy.NewTextResponse("ok"), nil
		}

		type result struct {
			index int
			root  jobbatch.ID
			err   error
		}
		ready := make(chan struct{}, 2)
		start := make(chan struct{})
		results := make(chan result, 2)
		inputs := []Spec{
			logicItems("failure()", []string{"guide"}),
			logicItems("always()", []string{"guide"}),
		}
		for i, input := range inputs {
			go func(index int, raw Spec) {
				ready <- struct{}{}
				<-start
				root, err := m.Run(context.Background(), struct{}{}, attachRegistry(t), raw)
				results <- result{index: index, root: root, err: err}
			}(i, input)
		}
		// Both goroutines announce readiness before release; buffered result
		// channels ensure neither worker can block while the test collects.
		<-ready
		<-ready
		close(start)
		got := make([]result, 2)
		for range 2 {
			result := <-results
			got[result.index] = result
		}

		// Check the divergent call first: this is the guard that fails if the
		// live-image comparison is removed, even if the exact call also passes.
		require.ErrorContains(t, got[1].err, "requested sibling logic differs from the live root")
		require.Equal(t, jobbatch.ID(""), got[1].root)
		require.NoError(t, got[0].err)
		require.Equal(t, jobbatch.ID("live-root-9"), got[0].root)
		require.EqualValues(t, 1, deliveries.Load(), "only the exact retry may deliver")
		runner := m.Runner.(*stampProbeRunner)
		require.Empty(t, runner.submitted, "both same-call attempts must attach/refuse, never submit")
	})

	// Stored image with EXTRA definitions from a later batch_add (recorded in
	// the durable Add delta) still attaches: the replay contract excludes
	// delta nodes, so the unchanged original-submit set matches.
	extra := append(append([]db.BatchLogicDefinitionRow{}, defs...),
		db.BatchLogicDefinitionRow{NodeID: "live-root-9.5", Name: "later", NeedsJSON: "[]", DefinitionVersion: 1})
	delta := []db.BatchLogicDeltaEntry{{Sequence: 2, NodeID: "live-root-9.5", Ordinal: 5}}
	delivered = false
	m = attachLogicFixtureDelta(t, extra, delta, &delivered)
	_, err = m.Run(context.Background(), struct{}{}, attachRegistry(t), logicItems("failure()", []string{"guide"}))
	require.NoError(t, err, "definitions added by a later append must not block a matching retry: %v", err)
	require.True(t, delivered)

	// The SAME extra definition WITHOUT a delta entry is part of the original
	// submit image as far as the contract can tell — the retry (which does not
	// declare it) must be refused: a caller cannot smuggle an Add leaf's
	// definition into a Submit replay, nor drop one from it.
	delivered = false
	m = attachLogicFixture(t, extra, &delivered)
	_, err = m.Run(context.Background(), struct{}{}, attachRegistry(t), logicItems("failure()", []string{"guide"}))
	require.ErrorContains(t, err, "requested sibling logic differs from the live root")
	require.False(t, delivered)
}

// TestModelRunLegacyAttachWithoutLogicIsByteIdentical pins the legacy side of
// P1-b: a no-logic retry of a no-logic root reads an EMPTY durable logic
// image, the exact-match contract accepts empty-vs-empty, and the probe
// InputHash and attach decision are byte-identical to the pre-lane behavior.
// (The image read now always runs; only the DECISION is byte-identical — the
// read itself is one extra ReadAuthorized against the same snapshot.)
// A no-logic retry of a logic root is refused by
// TestModelRunAttachRejectsChangedLogicDefinition's removed-all-logic case.
func TestModelRunLegacyAttachWithoutLogicIsByteIdentical(t *testing.T) {
	delivered := false
	m := attachLogicFixture(t, nil, &delivered)
	root, err := m.Run(context.Background(), struct{}{}, attachRegistry(t),
		Spec{Mode: "parallel", Items: []Item{{Tool: "agent", Input: json.RawMessage(`{"prompt":"hi"}`)}}})
	require.NoError(t, err)
	require.Equal(t, jobbatch.ID("live-root-9"), root)
	require.True(t, delivered)
}

// TestModelRawGateAcceptsLegacyBytes pins the no-logic legacy acceptance
// byte-for-byte: the concrete fixture is decoded by the SAME lenient Params
// decoder and its re-marshal is asserted equal to the input document as an
// exact string (no semantic JSONEq), so any decode change — dropped members,
// reordered fields, alias renormalization — fails this comparison. For this
// fixture the struct field order (mode; tool,input,timeout) reproduces the
// input bytes exactly, so the pin makes no false claim.
func TestModelRawGateAcceptsLegacyBytes(t *testing.T) {
	const fixture = `{"spec":{"mode":"parallel","items":[{"tool":"view","input":{"x":1},"timeout":"45s"}]}}`
	require.NoError(t, CheckModelCallLogic("batch_run", fixture))
	var params Params
	require.NoError(t, json.Unmarshal([]byte(fixture), &params))
	remarshaled, err := json.Marshal(params)
	require.NoError(t, err)
	require.Equal(t, fixture, string(remarshaled),
		"decoded re-marshal of the no-logic legacy call must be byte-identical to the input document")
}

// ResumeIntakeShapes_Model pins the model lane's root-only resumable
// declaration: accepted at the batch_run spec root, refused (null, type,
// wrong-case, duplicate, placement) everywhere else; exports_answer and
// answer_id stay later-lane rejections on both tools.
func TestResumeIntakeShapes_Model(t *testing.T) {
	t.Parallel()
	require.NoError(t, CheckModelCallLogic("batch_run", `{"spec":{"mode":"parallel","resumable":true,"items":[{"tool":"view","input":{}}]}}`))
	require.NoError(t, CheckModelCallLogic("batch_run", `{"spec":{"mode":"parallel","resumable":false,"items":[{"tool":"view","input":{}}]}}`))
	for _, tc := range []struct{ tool, raw, code, path string }{
		{"batch_run", `{"spec":{"mode":"parallel","resumable":null,"items":[{"tool":"view","input":{}}]}}`, "invalid_null", "resumable"},
		{"batch_run", `{"spec":{"mode":"parallel","resumable":1,"items":[{"tool":"view","input":{}}]}}`, "invalid_type", "resumable"},
		{"batch_run", `{"spec":{"mode":"parallel","Resumable":true,"items":[{"tool":"view","input":{}}]}}`, "wrong_case_field", "Resumable"},
		{"batch_run", `{"spec":{"mode":"parallel","resumable":true,"resumable":false,"items":[{"tool":"view","input":{}}]}}`, "duplicate_field", "resumable"},
		{"batch_run", `{"spec":{"mode":"parallel","resumable":true,"items":[{"tool":"view","input":{},"resumable":true}]}}`, "invalid_placement", "items[0].resumable"},
		{"batch_run", `{"spec":{"mode":"parallel","resumable":true,"items":[{"batch":{"mode":"parallel","resumable":true,"items":[{"tool":"view","input":{}}]}}]}}`, "invalid_placement", "items[0].batch.resumable"},
		{"batch_add", `{"items":[{"batch":{"mode":"parallel","resumable":true,"items":[{"tool":"view","input":{}}]}}]}`, "invalid_placement", "items[0].batch.resumable"},
		{"batch_run", `{"spec":{"mode":"parallel","items":[{"tool":"view","input":{}}],"answers":[1]}}`, "not_yet_available", "answers"},
		{"batch_run", `{"spec":{"mode":"parallel","items":[{"tool":"view","input":{}}],"exports_answer":true}}`, "not_yet_available", "exports_answer"},
		{"batch_run", `{"spec":{"mode":"parallel","items":[{"tool":"view","input":{}}],"answer_id":"a"}}`, "not_yet_available", "answer_id"},
	} {
		err := CheckModelCallLogic(tc.tool, tc.raw)
		require.Error(t, err, "input %s", tc.raw)
		d, ok := err.(*logic.Diagnostic)
		require.True(t, ok, "input %s", tc.raw)
		require.Equal(t, tc.code, d.Code, "input %s", tc.raw)
		require.Equal(t, tc.path, d.Path, "input %s", tc.raw)
	}
}

// AddCannotUpgradeRootPolicy pins item 5: neither the mode spelling
// (resumable) nor the later declaration spellings may ride an Add fragment
// or a nested batch; the model invocation spec root is the only carrier.
func TestAddCannotUpgradeRootPolicy(t *testing.T) {
	t.Parallel()
	err := CheckModelCallLogic("batch_add", `{"items":[{"resumable":true,"batch":{"mode":"parallel","items":[]}}]}`)
	d, ok := err.(*logic.Diagnostic)
	require.True(t, ok)
	require.Equal(t, "invalid_placement", d.Code)
	require.Equal(t, "items[0].resumable", d.Path)
	for _, raw := range []string{
		`{"items":[{"batch":{"mode":"parallel","exports_answer":true,"items":[]}}]}`,
		`{"items":[{"batch":{"mode":"parallel","answer_id":"a","items":[]}}]}`,
	} {
		err := CheckModelCallLogic("batch_add", raw)
		require.Error(t, err, "input %s", raw)
		d, ok := err.(*logic.Diagnostic)
		require.True(t, ok, "input %s", raw)
		require.Equal(t, "not_yet_available", d.Code, "input %s", raw)
	}
}

// BuildSpec stamps the dormant resumable declaration onto the true root
// batch only: a nested batch container never carries it, and false stays
// byte-identically omitted.
func TestBuildSpecStampsResumableRootOnly(t *testing.T) {
	t.Parallel()
	root, err := BuildSpec(Spec{Mode: "parallel", Resumable: true, Items: []Item{
		{Tool: "view", Input: json.RawMessage(`{}`)},
		{Batch: &Spec{Mode: "parallel", Resumable: true, Items: []Item{{Tool: "view", Input: json.RawMessage(`{}`)}}}},
	}}, 2, modelLogicSpecDeps(t))
	require.NoError(t, err)
	require.True(t, root.Batch.Resumable)
	require.False(t, root.Batch.Items[1].Batch.Resumable,
		"only the true root batch may carry the declaration, even when a nested container declares it")
	falseSpec, err := BuildSpec(Spec{Mode: "parallel", Items: []Item{
		{Tool: "view", Input: json.RawMessage(`{}`)},
		{Batch: &Spec{Mode: "parallel", Items: []Item{{Tool: "view", Input: json.RawMessage(`{}`)}}}},
	}}, 2, modelLogicSpecDeps(t))
	require.NoError(t, err)
	trueBytes, err := json.Marshal(root.Batch)
	require.NoError(t, err)
	require.Contains(t, string(trueBytes), `"resumable":true`)
	falseBytes, err := json.Marshal(falseSpec.Batch)
	require.NoError(t, err)
	require.Equal(t,
		strings.Replace(string(falseBytes), `"notify":"all",`, `"notify":"all","resumable":true,`, 1),
		string(trueBytes),
		"true must differ from the omitted baseline by exactly the inserted declaration")
}

type runningOutputLiveReader struct {
	result sessionbatchread.BatchLevelResult
}

func (l runningOutputLiveReader) BatchLevel(context.Context, sessionbatchread.BatchLiveRef, string) sessionbatchread.BatchLevelResult {
	return l.result
}

type runningOutputBlockRunner struct{}

func (runningOutputBlockRunner) Snapshot(context.Context, jobbatch.ID) (jobbatch.BatchView, error) {
	return jobbatch.BatchView{}, nil
}

func (runningOutputBlockRunner) Output(ctx context.Context, _ jobbatch.ID, _ uint64) (jobbatch.OutputChunk, error) {
	<-ctx.Done()
	return jobbatch.OutputChunk{}, ctx.Err()
}

func (runningOutputBlockRunner) Stop(context.Context, jobbatch.ID) error { return nil }

func TestAccessOutputRunningStatusListsJobsAgeIdleAndCancel(t *testing.T) {
	old := batchOutputReadWait
	batchOutputReadWait = 40 * time.Millisecond
	t.Cleanup(func() { batchOutputReadWait = old })

	now := time.Now()
	batchmeta.NoteJobStarted("n1", now.Add(-120*time.Second))
	batchmeta.NoteJobOutput("n1", now.Add(-10*time.Second))
	batchmeta.NoteJobStarted("n2", now.Add(-60*time.Second))
	t.Cleanup(func() {
		batchmeta.ForgetJobProgress("n1")
		batchmeta.ForgetJobProgress("n2")
		batchmeta.ForgetJobProgress("n3")
	})

	root := db.BatchNode{RootID: "root", Kind: "batch", OwnerSessionID: "caller", HostID: "host"}
	store := modelOutputStore{snapshot: sessionbatch.BatchSnapshot{
		Root: root,
		Nodes: []db.BatchNode{
			root,
			{NodeID: "n1", RootID: "root", Kind: "task", ParentID: sql.NullString{String: "root", Valid: true}},
			{NodeID: "n2", RootID: "root", Kind: "task", ParentID: sql.NullString{String: "root", Valid: true}},
			{NodeID: "n3", RootID: "root", Kind: "task", ParentID: sql.NullString{String: "root", Valid: true}},
		},
	}}
	live := runningOutputLiveReader{result: sessionbatchread.BatchLevelResult{
		Complete: true,
		Node:     sessionbatchread.BatchLiveNode{NodeID: "root", Kind: "batch"},
		Subtree: []sessionbatchread.BatchLiveNode{
			{NodeID: "n1", Kind: "task", TaskKind: "bash", State: "running", StartedAt: now.Add(-120 * time.Second)},
			{NodeID: "n2", Kind: "task", TaskKind: "run_command", State: "running", StartedAt: now.Add(-60 * time.Second)},
			{NodeID: "n3", Kind: "task", TaskKind: "generic", State: "running", StartedAt: now.Add(-30 * time.Second)},
		},
	}}
	access := NewAccess(store, live, modelOutputSessions{}, runningOutputBlockRunner{}, nil, "host", "runner")
	start := time.Now()
	got, err := access.Output(context.Background(), "caller", "root", "n1", 0)
	require.NoError(t, err)
	require.Less(t, time.Since(start), 5*time.Second, "bounded read must return promptly")

	out, ok := got.(map[string]any)
	require.True(t, ok)
	require.Equal(t, "running", out["output_status"])
	jobs, ok := out["running_jobs"].([]map[string]any)
	require.True(t, ok)
	require.Len(t, jobs, 3)
	byID := map[string]map[string]any{}
	for _, job := range jobs {
		id, _ := job["node_id"].(string)
		byID[id] = job
	}
	n1, n2, n3 := byID["n1"], byID["n2"], byID["n3"]
	require.NotNil(t, n1)
	require.NotNil(t, n2)
	require.NotNil(t, n3)
	require.Equal(t, "bash", n1["kind"])
	require.Equal(t, "running", n1["state"])
	require.GreaterOrEqual(t, n1["age_seconds"].(int64), int64(100))
	n1Idle := n1["idle_seconds"].(int64)
	require.GreaterOrEqual(t, n1Idle, int64(5))
	require.LessOrEqual(t, n1Idle, int64(20))
	require.Equal(t, "run_command", n2["kind"])
	require.GreaterOrEqual(t, n2["age_seconds"].(int64), int64(50))
	require.GreaterOrEqual(t, n2["idle_seconds"].(int64), int64(40))
	require.Equal(t, "generic", n3["kind"])
	require.GreaterOrEqual(t, n3["age_seconds"].(int64), int64(20))
	if _, hasIdle := n3["idle_seconds"]; hasIdle {
		t.Fatal("unobserved leaf n3 must omit idle_seconds from running_jobs")
	}
	require.GreaterOrEqual(t, out["age_seconds"].(int64), int64(100))
	outIdle := out["idle_seconds"].(int64)
	require.GreaterOrEqual(t, outIdle, int64(5))
	require.LessOrEqual(t, outIdle, int64(20))

	cancel, ok := out["cancel"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, "batch_stop", cancel["tool"])
	require.Equal(t, "root", cancel["root_id"])
	require.Equal(t, "n1", cancel["node_id"])
	require.Contains(t, out["message"], "batch_stop")

	got3, err := access.Output(context.Background(), "caller", "root", "n3", 0)
	require.NoError(t, err)
	out3, ok := got3.(map[string]any)
	require.True(t, ok)
	require.Equal(t, "running", out3["output_status"])
	if _, hasIdle := out3["idle_seconds"]; hasIdle {
		t.Fatal("unobserved leaf n3 must omit top-level idle_seconds")
	}
	require.NotContains(t, out3["message"], "idle")
}

// continue_on_error reaches the built leaf, and an attach retry derives the
// same stored definition rows the original Submit wrote.
func TestModelContinueOnErrorBuildsAndAttaches(t *testing.T) {
	raw := Spec{Mode: "parallel", Items: []Item{
		{Tool: "view", Input: json.RawMessage(`{}`), ContinueOnError: true},
		{Tool: "view", Input: json.RawMessage(`{}`), ID: strPtr("b"), ContinueOnError: true},
	}}
	spec, err := BuildSpec(raw, 2, modelLogicSpecDeps(t))
	require.NoError(t, err)
	require.True(t, spec.Batch.Items[0].Task.ContinueOnError)
	require.True(t, spec.Batch.Items[1].Task.ContinueOnError)
	require.Equal(t, []db.BatchLogicDefinitionRow{
		{NodeID: "R.1", NeedsJSON: "[]", DefinitionVersion: db.BatchLogicContinueOnErrorVersion},
		{NodeID: "R.2", Name: "b", NeedsJSON: "[]", DefinitionVersion: db.BatchLogicContinueOnErrorVersion},
	}, requestedSubmitLogicDefs("R", raw))
}
