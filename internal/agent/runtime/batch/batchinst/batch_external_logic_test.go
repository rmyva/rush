package batchinst

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch/logic"
	"github.com/stretchr/testify/require"
)

// batch_external_logic_test.go covers the CLI-LOGIC external intake (I1
// parse layer): the logic-enabled parser accepts P1 id/needs/if on task
// leaves, the plain parser (the served REST entry, traced at
// internal/serve/server/rest/apibatch/handlers.go:195 via
// agent.ParseBatchExternalSpecJSONWithAgentDepth) refuses them with a typed
// not_yet_available diagnostic, and later-lane spellings are refused on
// both entries with their own typed diagnostic.

const logicJoinSpecJSON = `{"mode":"parallel","items":[
 {"id":"guide","tool":"run_command","input":{"program":"git","args":["status"]}},
 {"id":"readme","tool":"view","input":{"file_path":"README.md"}},
 {"id":"join_checks","needs":["guide","readme"],"tool":"run_command","input":{"program":"git","args":["log","-1"]}},
 {"id":"diagnose","needs":["guide","readme"],"if":"failure()","tool":"run_command","input":{"program":"git","args":["diff","--stat"]}},
 {"id":"report","needs":["join_checks","diagnose"],"if":"always()","tool":"view","input":{"file_path":"docs.md"}}
]}`

func logicDiagnostic(t *testing.T, err error) *logic.Diagnostic {
	t.Helper()
	require.Error(t, err)
	var d *logic.Diagnostic
	require.True(t, errors.As(err, &d), "expected typed logic diagnostic, got %v", err)
	return d
}

func TestTypedLogicValidationPreservesTaskSpecTimeout(t *testing.T) {
	raw := []byte(`{"kind":"controlled","payload":{"tool":"view","input":{}},"timeout":45000000000,"id":"appended","needs":["prior"],"if":"always()"}`)
	require.NoError(t, ValidateTypedLogicRaw(raw))
	var task jobbatch.TaskSpec
	require.NoError(t, json.Unmarshal(raw, &task))
	require.Equal(t, 45*time.Second, task.Timeout)

	// TaskSpec.Payload is omitempty: a typed task with `kind` but no
	// payload is still a leaf, so kind alone passes and P1 id/needs/if
	// remain valid on it with payload optional.
	require.NoError(t, ValidateTypedLogicRaw([]byte(`{"kind":"controlled"}`)))
	require.NoError(t, ValidateTypedLogicRaw([]byte(`{"kind":"controlled","id":"a","needs":["b"],"if":"always()"}`)))
	require.NoError(t, ValidateTypedControlItem([]byte(`{"task":{"kind":"controlled","id":"a","needs":["b"],"if":"always()"}}`)))

	// Later-lane-only members remain unavailable on typed task inputs.
	for _, field := range []string{`"matrix":{}`, `"inputs":{}`} {
		unsupported := []byte(`{"kind":"controlled","payload":{},` + field + `}`)
		d := logicDiagnostic(t, ValidateTypedLogicRaw(unsupported))
		require.Equal(t, "not_yet_available", d.Code)
	}
}

func TestExternalLogicParseAcceptsNeedsAndIf(t *testing.T) {
	spec, err := ParseBatchExternalSpecJSONWithLogic([]byte(logicJoinSpecJSON))
	require.NoError(t, err)
	require.NotNil(t, spec.Batch)
	require.Len(t, spec.Batch.Items, 5)
	for i := range spec.Batch.Items {
		require.NotNil(t, spec.Batch.Items[i].Task, "leaf %d must stay a task", i)
	}
}

func TestExternalLogicPlainParserRefusesLogicFields(t *testing.T) {
	// Served-path gate: the plain parser (used by the served REST intake)
	// must refuse every P1 member with a typed not_yet_available diagnostic.
	for _, raw := range []string{
		`{"mode":"parallel","items":[{"id":"a","tool":"view","input":{}}]}`,
		`{"mode":"parallel","items":[{"needs":["a"],"tool":"view","input":{}}]}`,
		`{"mode":"parallel","items":[{"if":"always()","tool":"view","input":{}}]}`,
		`{"id":"a","mode":"parallel","items":[{"tool":"view","input":{}}]}`,
	} {
		_, err := ParseBatchExternalSpecJSONWithAgentDepth([]byte(raw), 2)
		d := logicDiagnostic(t, err)
		require.Equal(t, "not_yet_available", d.Code, "input %s", raw)
		require.Equal(t, "logic", d.Feature, "input %s", raw)
	}
	// Plain and WithAgentDepth agree: both are gated entries.
	_, err := ParseBatchExternalSpecJSON([]byte(`{"mode":"parallel","items":[{"id":"a","tool":"view","input":{}}]}`))
	d := logicDiagnostic(t, err)
	require.Equal(t, "not_yet_available", d.Code)
}

func TestExternalLogicRefusesLaterLaneFields(t *testing.T) {
	for _, tc := range []struct {
		raw, feature string
	}{
		{`{"mode":"parallel","items":[{"id":"a","answers":{"x":"y"},"tool":"view","input":{}}]}`, "answers"},
	} {
		_, err := ParseBatchExternalSpecJSONWithLogic([]byte(tc.raw))
		d := logicDiagnostic(t, err)
		require.Equal(t, "not_yet_available", d.Code, "input %s", tc.raw)
		require.Equal(t, tc.feature, d.Feature, "feature label matches logic.Bind, input %s", tc.raw)
		require.Equal(t, "items[0]."+tc.feature, d.Path, "input %s", tc.raw)
		require.Greater(t, d.Offset, 0, "byte offset of the offending key, input %s", tc.raw)
	}
}

func TestExternalLogicRejectsNullAndWrongTypeIf(t *testing.T) {
	_, err := ParseBatchExternalSpecJSONWithLogic([]byte(`{"mode":"parallel","items":[{"id":"a","if":null,"tool":"view","input":{}}]}`))
	d := logicDiagnostic(t, err)
	require.Equal(t, "invalid_null", d.Code)

	// JSON "if":false (and Ktav if: false, which converts to the same JSON)
	// is not an expression and must be rejected as a typed invalid_type
	// diagnostic at the raw boundary, not an ordinary decoder type error.
	_, err = ParseBatchExternalSpecJSONWithLogic([]byte(`{"mode":"parallel","items":[{"id":"a","if":false,"tool":"view","input":{}}]}`))
	d = logicDiagnostic(t, err)
	require.Equal(t, "invalid_type", d.Code)
}

func TestExternalLogicRejectsWrongTypeMembers(t *testing.T) {
	// Explicit wrong JSON types for P1 members are caught at the raw
	// boundary with a stable invalid_type code, field path, logic feature
	// and key byte offset; null keeps invalid_null and empties keep their
	// exact emptiness codes.
	for _, tc := range []struct {
		raw, path string
	}{
		{`{"mode":"parallel","items":[{"id":1,"tool":"view","input":{}}]}`, "items[0].id"},
		{`{"mode":"parallel","items":[{"id":"a","needs":"x","tool":"view","input":{}}]}`, "items[0].needs"},
		{`{"mode":"parallel","items":[{"id":"a","if":false,"tool":"view","input":{}}]}`, "items[0].if"},
		{`{"mode":"parallel","items":[{"id":"a","if":{},"tool":"view","input":{}}]}`, "items[0].if"},
		// Every member of a present needs array must be a string: a
		// non-string member is a typed invalid_type diagnostic naming the
		// member index, not an ordinary decoder type error.
		{`{"mode":"parallel","items":[{"id":"a","needs":[1],"tool":"view","input":{}}]}`, "items[0].needs[0]"},
		{`{"mode":"parallel","items":[{"id":"a","needs":["b",2],"tool":"view","input":{}}]}`, "items[0].needs[1]"},
	} {
		_, err := ParseBatchExternalSpecJSONWithLogic([]byte(tc.raw))
		d := logicDiagnostic(t, err)
		require.Equal(t, "invalid_type", d.Code, "input %s", tc.raw)
		require.Equal(t, tc.path, d.Path, "input %s", tc.raw)
		require.Equal(t, "logic", d.Feature, "input %s", tc.raw)
		require.Greater(t, d.Offset, 0, "byte offset of the offending key, input %s", tc.raw)
	}
	// null and empties keep their exact codes alongside invalid_type.
	_, err := ParseBatchExternalSpecJSONWithLogic([]byte(`{"mode":"parallel","items":[{"id":"a","needs":null,"tool":"view","input":{}}]}`))
	d := logicDiagnostic(t, err)
	require.Equal(t, "invalid_null", d.Code)
	_, err = ParseBatchExternalSpecJSONWithLogic([]byte(`{"mode":"parallel","items":[{"id":"a","if":"","tool":"view","input":{}}]}`))
	d = logicDiagnostic(t, err)
	require.Equal(t, "empty_if", d.Code)
}

func TestExternalLogicRejectsEscapedKeySpellings(t *testing.T) {
	// JSON escapes in key tokens decode to the same member name, so an
	// escaped duplicate ("i\u0064" == "id") and an escaped wrong-case alias
	// are caught by the same bounded key scan as their plain spellings.
	for _, tc := range []struct {
		raw, code, path string
	}{
		{`{"mode":"parallel","items":[{"id":"a","i\u0064":"b","tool":"view","input":{}}]}`, "duplicate_field", "items[0].id"},
		{`{"mode":"parallel","items":[{"I\u0044":"a","tool":"view","input":{}}]}`, "wrong_case_field", "items[0].ID"},
		{`{"mode":"parallel","items":[{"id":"a","N\u0065eds":["b"],"tool":"view","input":{}}]}`, "wrong_case_field", "items[0].Needs"},
	} {
		_, err := ParseBatchExternalSpecJSONWithLogic([]byte(tc.raw))
		d := logicDiagnostic(t, err)
		require.Equal(t, tc.code, d.Code, "input %s", tc.raw)
		require.Equal(t, tc.path, d.Path, "input %s", tc.raw)
		require.Equal(t, "logic", d.Feature, "input %s", tc.raw)
		require.Greater(t, d.Offset, 0, "input %s", tc.raw)
	}
	// Escaped `input` keys stay opaque: the scan never descends into one.
	_, err := ParseBatchExternalSpecJSONWithLogic([]byte(`{"mode":"parallel","items":[{"tool":"run_command","input":{"i\u0064":"x"}}]}`))
	require.NoError(t, err)
}

func TestExternalLogicRejectsLogicOnBatchContainer(t *testing.T) {
	_, err := ParseBatchExternalSpecJSONWithLogic([]byte(`{"mode":"parallel","needs":["a"],"items":[{"tool":"view","input":{}}]}`))
	d := logicDiagnostic(t, err)
	require.Equal(t, "invalid_placement", d.Code)
	require.Equal(t, "needs", d.Path)
}

func TestExternalLogicRejectsBadPredicate(t *testing.T) {
	_, err := ParseBatchExternalSpecJSONWithLogic([]byte(`{"mode":"parallel","items":[{"id":"a","needs":["a"],"if":"needs.a.result == failed","tool":"view","input":{}}]}`))
	d := logicDiagnostic(t, err)
	require.NotEmpty(t, d.Code, "expected a typed compile diagnostic")
}

func TestExternalLogicNestedDiagnosticPath(t *testing.T) {
	raw := `{"mode":"parallel","items":[{"tool":"view","input":{}},{"mode":"parallel","items":[{"id":"x","if":"failure()","tool":"view","input":{}},{"id":"y","answers":{},"tool":"view","input":{}}]}]}`
	_, err := ParseBatchExternalSpecJSONWithLogic([]byte(raw))
	d := logicDiagnostic(t, err)
	require.Equal(t, "not_yet_available", d.Code)
	require.Contains(t, d.Path, "items[1].items[1].answers")
	require.Greater(t, d.Offset, 0, "byte offset relative to the enclosing object")
}

func TestExternalLogicRejectsExplicitEmptyMembers(t *testing.T) {
	// Design V1: a present `needs` is nonempty, an explicit empty `id` and
	// an explicit empty `if` are invalid. Each is rejected at the raw
	// boundary with its own typed diagnostic, field path and byte offset,
	// so true absence and explicit emptiness can never be conflated.
	for _, tc := range []struct {
		raw, code, path string
	}{
		{`{"mode":"parallel","items":[{"id":"a","needs":[],"tool":"view","input":{}}]}`, "empty_needs", "items[0].needs"},
		{`{"mode":"parallel","items":[{"id":"","tool":"view","input":{}}]}`, "empty_id", "items[0].id"},
		{`{"mode":"parallel","items":[{"id":"a","if":"","tool":"view","input":{}}]}`, "empty_if", "items[0].if"},
		// Spaced empty array: the empty-needs detection decodes the value's
		// JSON shape and checks its length, never compares text, so `[ ]`
		// (which the struct decoder would expand to zero variadic args and
		// bypass logic.Bind's nonempty rule) is caught identically. The
		// offset is the exact byte offset of the `"needs"` key within the
		// item object (`{"id":"a",` = 10 bytes).
		{`{"mode":"parallel","items":[{"id":"a","needs":[ ],"tool":"view","input":{}}]}`, "empty_needs", "items[0].needs"},
	} {
		_, err := ParseBatchExternalSpecJSONWithLogic([]byte(tc.raw))
		d := logicDiagnostic(t, err)
		require.Equal(t, tc.code, d.Code, "input %s", tc.raw)
		require.Equal(t, tc.path, d.Path, "input %s", tc.raw)
		require.Equal(t, "logic", d.Feature, "input %s", tc.raw)
		require.Greater(t, d.Offset, 0, "byte offset of the offending key, input %s", tc.raw)
	}
	_, err := ParseBatchExternalSpecJSONWithLogic([]byte(`{"mode":"parallel","items":[{"id":"a","needs":[ ],"tool":"view","input":{}}]}`))
	d := logicDiagnostic(t, err)
	require.Equal(t, 10, d.Offset, "exact byte offset of the needs key within the item object")
}

func TestExternalLogicRejectsDuplicateLogicKeys(t *testing.T) {
	// The map decode keeps only the last duplicate, so duplicates are
	// caught by the bounded byte-level key scan before struct decode.
	for _, tc := range []struct {
		raw, key string
	}{
		{`{"mode":"parallel","items":[{"id":"a","id":"b","tool":"view","input":{}}]}`, "id"},
		{`{"mode":"parallel","items":[{"id":"a","needs":["b"],"needs":["c"],"tool":"view","input":{}}]}`, "needs"},
		{`{"mode":"parallel","items":[{"id":"a","if":"always()","if":"failure()","tool":"view","input":{}}]}`, "if"},
	} {
		_, err := ParseBatchExternalSpecJSONWithLogic([]byte(tc.raw))
		d := logicDiagnostic(t, err)
		require.Equal(t, "duplicate_field", d.Code, "input %s", tc.raw)
		require.Equal(t, "items[0]."+tc.key, d.Path, "input %s", tc.raw)
		require.Greater(t, d.Offset, 0, "input %s", tc.raw)
	}
}

func TestExternalLogicAcceptsExactCanonicalKeys(t *testing.T) {
	// Regression (round 2): the wrong-case scan previously rejected the
	// exact canonical spellings themselves (EqualFold matched "mode"
	// against "mode"), so every ordinary spec was refused. Exact canonical
	// keys — structural, P1 and later-lane names — must be accepted; only
	// a case-insensitive match with a different spelling is rejected.
	// mode sequential keeps this a valid canonical example: a parallel spec
	// carrying on_fail is rejected (specAt refuses on_fail outside sequential),
	// and a sequential spec caps max_parallel at 1.
	raw := `{"mode":"sequential","notify":"all","on_fail":"stop","max_parallel":1,"max_agent_depth":1,` +
		`"items":[{"id":"a","needs":["b"],"if":"failure()","tool":"run_command","input":{"program":"git"}}]}`
	_, err := ParseBatchExternalSpecJSONWithLogic([]byte(raw))
	require.NoError(t, err)
	// The plain entry accepts the same spec minus the logic members.
	_, err = ParseBatchExternalSpecJSON([]byte(`{"tool":"view","input":{"path":"x"}}`))
	require.NoError(t, err)
	// Aliases of members the walker reads (here items, which would hide its
	// children from the walk) stay rejected; the key is quoted valid JSON.
	for _, alias := range []string{"Items", "ITEMS"} {
		wrapped := `{"mode":"parallel","` + alias + `":[{"tool":"view","input":{}}]}`
		_, err := ParseBatchExternalSpecJSONWithLogic([]byte(wrapped))
		d := logicDiagnostic(t, err)
		require.Equal(t, "wrong_case_field", d.Code, "input %s", wrapped)
		require.Equal(t, alias, d.Path, "input %s", wrapped)
	}
}

// Review item 2: a legacy batch without any logic key keeps today's
// behavior. The presentation members the walker never reads (mode, notify,
// on_fail, max_parallel, max_agent_depth) stay case-insensitive, exactly as
// the struct decoder always matched them; only members the walker acts on
// are exact-case. Revert check: drop the legacyCaseInsensitiveKeys skip in
// checkExternalKeySpellings and `Mode` / `Notify` become wrong_case_field.
func TestExternalLogicLegacyPresentationKeysStayCaseInsensitive(t *testing.T) {
	for _, raw := range []string{
		`{"Mode":"parallel","items":[{"tool":"view","input":{}}]}`,
		`{"mode":"parallel","Notify":"all","items":[{"tool":"view","input":{}}]}`,
		`{"mode":"sequential","On_Fail":"stop","items":[{"tool":"view","input":{}}]}`,
		`{"mode":"parallel","MAX_AGENT_DEPTH":1,"items":[{"tool":"view","input":{}}]}`,
	} {
		_, err := ParseBatchExternalSpecJSON([]byte(raw))
		require.NoError(t, err, "plain parser, input %s", raw)
		_, err = ParseBatchExternalSpecJSONWithLogic([]byte(raw))
		require.NoError(t, err, "logic parser, input %s", raw)
	}
}

func TestExternalLogicRejectsDuplicateItemsArrays(t *testing.T) {
	// Round 2 served-gate fix: a duplicate `items` array is rejected on
	// every entry. The map decode walks only the last array, so without
	// this rejection an earlier array could carry members the walker never
	// visits — P1 logic keys hidden from the plain served gate (the struct
	// decoder reuses slice elements across duplicate arrays).
	hidden := `{"mode":"parallel","items":[{"id":"a","tool":"view","input":{}}],"items":[{"tool":"view","input":{}}]}`
	_, err := ParseBatchExternalSpecJSONWithAgentDepth([]byte(hidden), 2)
	d := logicDiagnostic(t, err)
	require.Equal(t, "duplicate_field", d.Code)
	require.Equal(t, "items", d.Path)
	require.Greater(t, d.Offset, 0)
	// Same rejection on the logic-enabled entry, where the visible last
	// array is clean.
	_, err = ParseBatchExternalSpecJSONWithLogic([]byte(`{"mode":"parallel","items":[{"tool":"view","input":{}}],"items":[{"tool":"view","input":{}}]}`))
	d = logicDiagnostic(t, err)
	require.Equal(t, "duplicate_field", d.Code)
}

func TestExternalLogicDuplicateLegacyKeysUnpoliced(t *testing.T) {
	// Plan design §6: duplicate rejection is scoped to the structural logic
	// keys (`id`, `needs`, `if`) — opaque legacy structural input is not
	// policed for duplicates. A duplicate `mode` keeps legacy JSON map
	// semantics (last duplicate wins, decode succeeds), and a duplicate key
	// inside an opaque `input` payload is never even seen by the scan.
	raw := `{"mode":"sequential","mode":"parallel","items":[{"id":"a","tool":"edit","tool":"view","input":{"mode":"x","mode":"y","tool":"z","tool":"w"}}]}`
	_, err := ParseBatchExternalSpecJSONWithLogic([]byte(raw))
	require.NoError(t, err)
}

func TestExternalLogicRejectsWrongCaseAliases(t *testing.T) {
	// The struct decoder matches keys case-insensitively, so "ID" would
	// otherwise decode into the id field; the key scan rejects every
	// wrong-case alias of a known structural member before decode.
	// The scan path mirrors the container nesting: nested item keys carry
	// the items[0]. prefix, top-level keys do not.
	for _, tc := range []struct {
		raw, key string
	}{
		{`{"mode":"parallel","items":[{"ID":"a","tool":"view","input":{}}]}`, "items[0].ID"},
		{`{"mode":"parallel","items":[{"id":"a","Needs":["b"],"tool":"view","input":{}}]}`, "items[0].Needs"},
		{`{"mode":"parallel","items":[{"id":"a","IF":"always()","tool":"view","input":{}}]}`, "items[0].IF"},
		{`{"mode":"parallel","items":[{"id":"a","TOOL":"view","input":{}}]}`, "items[0].TOOL"},
	} {
		_, err := ParseBatchExternalSpecJSONWithLogic([]byte(tc.raw))
		d := logicDiagnostic(t, err)
		require.Equal(t, "wrong_case_field", d.Code, "input %s", tc.raw)
		require.Equal(t, tc.key, d.Path, "path carries the raw spelling with container prefix, input %s", tc.raw)
		require.Greater(t, d.Offset, 0, "input %s", tc.raw)
	}
	// Wrong-case later-lane spellings are rejected too, and the served
	// plain parser gets the same scan.
	_, err := ParseBatchExternalSpecJSONWithAgentDepth([]byte(`{"mode":"parallel","items":[{"id":"a","Timeout":"45s","tool":"view","input":{}}]}`), 2)
	d := logicDiagnostic(t, err)
	require.Equal(t, "wrong_case_field", d.Code)
	require.Equal(t, "items[0].Timeout", d.Path)
}

func TestExternalLogicTypedFieldOffsetUsesRawScanForEscapedKeys(t *testing.T) {
	// A typed field diagnostic for an escaped key spelling must report the
	// raw scanner offset of the escaped key token, never 0: keyOffset
	// searches for the literal spelling ("id") and would miss "i\u0064".
	// The escaped id with a numeric value yields invalid_type on the
	// decoded name with the exact offset of the escaped token (1, right
	// after the item object's opening brace).
	raw := `{"mode":"parallel","items":[{"i\u0064":1,"tool":"view","input":{}}]}`
	_, err := ParseBatchExternalSpecJSONWithLogic([]byte(raw))
	d := logicDiagnostic(t, err)
	require.Equal(t, "invalid_type", d.Code)
	require.Equal(t, "items[0].id", d.Path)
	require.Equal(t, "logic", d.Feature)
	require.Equal(t, 1, d.Offset)
}

func TestExternalLogicOpaqueInputNotInterpreted(t *testing.T) {
	// Tool input stays opaque: keys that collide with later-lane names
	// inside `input` are literal bytes, never logic diagnostics.
	raw := `{"mode":"parallel","items":[{"tool":"run_command","input":{"env":{"matrix":"1"},"outputs":"x"}}]}`
	_, err := ParseBatchExternalSpecJSONWithLogic([]byte(raw))
	require.NoError(t, err)
}

// The typed-control tests below cover the typed WebSocket control-item gate:
// exactly one of task or batch per item, unknown / wrong-case / duplicate
// members rejected at every wrapper and nested-batch level before decode,
// P1 members confined to task leaves, and the ordinary typed timeout kept
// working on task leaves at any depth.

const typedControlTaskLeaf = `{"kind":"controlled","payload":{"tool":"view","input":{}}}`

func TestTypedControlItemAcceptsTaskAndBatchShapes(t *testing.T) {
	require.NoError(t, ValidateTypedControlItem([]byte(`{"task":`+typedControlTaskLeaf+`}`)))
	require.NoError(t, ValidateTypedControlItem([]byte(`{"batch":{"mode":"parallel","items":[{"task":`+typedControlTaskLeaf+`}]}}`)))
	// Nested batch containers and a leaf carrying the ordinary typed
	// timeout are accepted at any depth.
	nested := `{"batch":{"mode":"sequential","items":[{"batch":{"mode":"parallel","items":[{"task":{"kind":"controlled","payload":{},"timeout":45000000000}}]}}]}}`
	require.NoError(t, ValidateTypedControlItem([]byte(nested)))
}

func TestTypedControlItemRequiresExactlyOneChild(t *testing.T) {
	// Neither task nor batch: rejected before decode, as the prior
	// []jobbatch.Spec boundary did, now as a typed missing_field diagnostic.
	err := ValidateTypedControlItem([]byte(`{}`))
	d := logicDiagnostic(t, err)
	require.Equal(t, "missing_field", d.Code)

	// Both task and batch: the singleton slot is filled twice; the silent
	// task discard of the previous decoder is a rejection now.
	both := `{"task":` + typedControlTaskLeaf + `,"batch":{"mode":"parallel","items":[]}}`
	err = ValidateTypedControlItem([]byte(both))
	d = logicDiagnostic(t, err)
	require.Equal(t, "duplicate_field", d.Code)
}

func TestTypedControlItemRejectsUnknownWrapperMembers(t *testing.T) {
	// An unknown sibling of `batch` — previously silently dropped, e.g. a
	// second task object under another name or wrapper-level logic metadata
	// — must be refused, never discarded.
	for _, tc := range []struct {
		raw, code string
	}{
		{`{"batch":{"mode":"parallel","items":[]},"group":"x"}`, "unknown_field"},
		{`{"batch":{"mode":"parallel","items":[]},"needs":["a"]}`, "invalid_placement"},
		{`{"batch":{"mode":"parallel","items":[]},"id":"w","if":"always()"}`, "invalid_placement"},
	} {
		err := ValidateTypedControlItem([]byte(tc.raw))
		d := logicDiagnostic(t, err)
		require.Equal(t, tc.code, d.Code, "input %s", tc.raw)
	}
	// The task-beside-batch case the old decoder dropped: unknown wrapper
	// member `task` alongside `batch` is refused before the singleton check.
	err := ValidateTypedControlItem([]byte(`{"batch":{"mode":"parallel","items":[]},"task":` + typedControlTaskLeaf + `}`))
	d := logicDiagnostic(t, err)
	require.Equal(t, "duplicate_field", d.Code)
}

func TestTypedControlItemRejectsUnknownBatchContainerMembers(t *testing.T) {
	for _, raw := range []string{
		`{"batch":{"mode":"parallel","items":[],"tool":"view"}}`,
		`{"batch":{"mode":"parallel","items":[],"on_fail":"stop","notify":"none","max_parallel":2,"group":"x"}}`,
	} {
		err := ValidateTypedControlItem([]byte(raw))
		d := logicDiagnostic(t, err)
		require.Equal(t, "unknown_field", d.Code, "input %s", raw)
	}
	// `timeout` is a leaf member: a batch container refuses it as misplaced.
	err := ValidateTypedControlItem([]byte(`{"batch":{"mode":"parallel","items":[],"timeout":"45s"}}`))
	d := logicDiagnostic(t, err)
	require.Equal(t, "invalid_placement", d.Code)
	require.Equal(t, "timeout", d.Feature)
	// P1 keys directly on a batch container are invalid_placement, not
	// unknown_field: they are known members that cannot live here.
	err = ValidateTypedControlItem([]byte(`{"batch":{"mode":"parallel","needs":["a"],"items":[]}}`))
	d = logicDiagnostic(t, err)
	require.Equal(t, "invalid_placement", d.Code)
	require.Equal(t, "batch.needs", d.Path)
}

func TestTypedControlItemRejectsDuplicateAndWrongCaseKeys(t *testing.T) {
	for _, tc := range []struct {
		raw, code, path string
	}{
		{`{"task":` + typedControlTaskLeaf + `,"task":` + typedControlTaskLeaf + `}`, "duplicate_field", "task"},
		{`{"batch":{"mode":"parallel","items":[],"items":[]}}`, "duplicate_field", "batch.items"},
		{`{"batch":{"mode":"parallel","mode":"sequential","items":[]}}`, "duplicate_field", "batch.mode"},
		{`{"Task":` + typedControlTaskLeaf + `}`, "wrong_case_field", "Task"},
		{`{"batch":{"Mode":"parallel","items":[]}}`, "wrong_case_field", "batch.Mode"},
		{`{"batch":{"mode":"parallel","Items":[]}}`, "wrong_case_field", "batch.Items"},
		{`{"batch":{"mode":"parallel","items":[{"task":{"kind":"c","ID":"x"}}]}}`, "wrong_case_field", "ID"},
	} {
		err := ValidateTypedControlItem([]byte(tc.raw))
		d := logicDiagnostic(t, err)
		require.Equal(t, tc.code, d.Code, "input %s", tc.raw)
		require.Equal(t, tc.path, d.Path, "input %s", tc.raw)
	}
}

func TestTypedControlItemTaskLeafKeepsLogicValidation(t *testing.T) {
	// P1 members stay valid on the leaf and keep their dedicated diagnostics;
	// later-lane spellings there are still not_yet_available.
	good := `{"task":{"kind":"controlled","payload":{},"id":"a","needs":["b"],"if":"always()"}}`
	require.NoError(t, ValidateTypedControlItem([]byte(good)))
	err := ValidateTypedControlItem([]byte(`{"task":{"kind":"controlled","payload":{},"matrix":{}}}`))
	d := logicDiagnostic(t, err)
	require.Equal(t, "not_yet_available", d.Code)
}

func TestExternalContinueOnErrorIntake(t *testing.T) {
	const leaf = `{"tool":"view","input":{}`
	parse := func(item string) (jobbatch.Spec, error) {
		return ParseBatchExternalSpecJSONWithLogic([]byte(`{"mode":"parallel","items":[` + item + `]}`))
	}
	for _, item := range []string{leaf + `,"continue_on_error":true}`, leaf + `,"id":"a","continue_on_error":true}`} {
		spec, err := parse(item)
		require.NoError(t, err, item)
		require.True(t, spec.Batch.Items[0].Task.ContinueOnError, item)
	}
	plain, err := parse(leaf + `}`)
	require.NoError(t, err)
	off, err := parse(leaf + `,"continue_on_error":false}`)
	require.NoError(t, err)
	on, err := parse(leaf + `,"continue_on_error":true}`)
	require.NoError(t, err)
	bytesOf := func(spec jobbatch.Spec) string {
		raw, err := json.Marshal(spec)
		require.NoError(t, err)
		return string(raw)
	}
	require.Equal(t, bytesOf(plain), bytesOf(off))
	require.NotContains(t, bytesOf(plain), "continue_on_error")
	require.Contains(t, bytesOf(on), `"continue_on_error":true`)

	for item, code := range map[string]string{
		leaf + `,"continue_on_error":null}`:                                    "invalid_null",
		leaf + `,"continue_on_error":"true"}`:                                  "invalid_type",
		leaf + `,"continue_on_error":1}`:                                       "invalid_type",
		leaf + `,"continue_on_error":true,"continue_on_error":false}`:          "duplicate_field",
		leaf + `,"Continue_On_Error":true}`:                                    "wrong_case_field",
		`{"mode":"parallel","continue_on_error":true,"items":[` + leaf + `}]}`: "invalid_placement",
	} {
		_, err := parse(item)
		require.Equal(t, code, logicDiagnostic(t, err).Code, item)
	}
	_, err = ParseBatchExternalSpecJSON([]byte(`{"mode":"parallel","items":[` + leaf + `,"continue_on_error":true}]}`))
	require.Equal(t, "not_yet_available", logicDiagnostic(t, err).Code)

	typed := []byte(`{"kind":"controlled","continue_on_error":true}`)
	spec, err := ParseTypedLogicTask(typed)
	require.NoError(t, err)
	require.True(t, spec.Task.ContinueOnError)
	spec, err = ParseTypedLogicTask([]byte(`{"kind":"controlled","id":"a","continue_on_error":true}`))
	require.NoError(t, err)
	require.True(t, spec.Task.ContinueOnError)
	d := logicDiagnostic(t, ValidateTypedControlItem([]byte(`{"batch":{"mode":"parallel","continue_on_error":true,"items":[]}}`)))
	require.Equal(t, "invalid_placement", d.Code)
}

func TestExternalLeafTimeoutIntake(t *testing.T) {
	const view = `{"tool":"view","input":{}`
	parse := func(item string) (jobbatch.Spec, error) {
		return ParseBatchExternalSpecJSONWithLogic([]byte(`{"mode":"parallel","items":[` + item + `]}`))
	}
	for _, item := range []string{
		view + `,"timeout":"45s"}`,
		view + `,"timeout":"45s","id":"a"}`,
		view + `,"timeout":"45s","continue_on_error":true}`,
		// view has no timeout intent of its own: its input stays opaque.
		`{"tool":"view","input":{"timeout":3},"timeout":"45s"}`,
	} {
		spec, err := parse(item)
		require.NoError(t, err, item)
		require.Equal(t, 45*time.Second, spec.Batch.Items[0].Task.Timeout, item)
	}
	served, err := ParseBatchExternalSpecJSONWithAgentDepthAndLogic([]byte(`{"mode":"parallel","items":[`+view+`,"timeout":"1h30m"}]}`), 2)
	require.NoError(t, err)
	require.Equal(t, 90*time.Minute, served.Batch.Items[0].Task.Timeout)

	for item, code := range map[string]string{
		view + `,"timeout":null}`:                                              "invalid_null",
		view + `,"timeout":""}`:                                                "empty_timeout",
		view + `,"timeout":45}`:                                                "invalid_type",
		view + `,"timeout":{"seconds":45}}`:                                    "invalid_type",
		view + `,"timeout":"45"}`:                                              "invalid_duration",
		view + `,"timeout":"soon"}`:                                            "invalid_duration",
		view + `,"timeout":"9999999999h"}`:                                     "invalid_duration",
		view + `,"timeout":"0s"}`:                                              "non_positive_duration",
		view + `,"timeout":"-45s"}`:                                            "non_positive_duration",
		view + `,"timeout":"45s","timeout":"46s"}`:                             "duplicate_field",
		view + `,"Timeout":"45s"}`:                                             "wrong_case_field",
		`{"mode":"parallel","timeout":"45s","items":[` + view + `}]}`:          "invalid_placement",
		`{"tool":"bash","input":{"command":"x","timeout":30},"timeout":"45s"}`: "conflicting_timeout",
		`{"tool":"bash","input":{"command":"x","timeout":{"seconds":1}},"timeout":"45s"}`:     "conflicting_timeout",
		`{"tool":"run_command","input":{"program":"x","timeout_seconds":30},"timeout":"45s"}`: "conflicting_timeout",
		`{"tool":"agent","input":{"prompt":"x","Timeout":{"seconds":30}},"timeout":"45s"}`:    "conflicting_timeout",
	} {
		_, err := parse(item)
		d := logicDiagnostic(t, err)
		require.Equal(t, code, d.Code, item)
		require.Equal(t, "timeout", d.Feature, item)
	}
	_, err = ParseBatchExternalSpecJSON([]byte(`{"mode":"parallel","items":[` + view + `,"timeout":"45s"}]}`))
	require.Equal(t, "not_yet_available", logicDiagnostic(t, err).Code)
}

// The typed task takes the duration string and keeps its nanosecond number.
func TestTypedLeafTimeoutIntake(t *testing.T) {
	const task = `{"kind":"controlled","payload":{"tool":"bash","input":{"command":"x"}}`
	for member, want := range map[string]time.Duration{
		`,"timeout":"45s"}`:                45 * time.Second,
		`,"timeout":"45s","id":"a"}`:       45 * time.Second,
		`,"timeout":45000000000}`:          45 * time.Second,
		`,"timeout":45000000000,"id":"a"}`: 45 * time.Second,
		`}`:                                0,
	} {
		spec, err := ParseTypedLogicTask([]byte(task + member))
		require.NoError(t, err, member)
		require.Equal(t, want, spec.Task.Timeout, member)
	}
	for member, code := range map[string]string{
		`,"timeout":null}`:                  "invalid_null",
		`,"timeout":""}`:                    "empty_timeout",
		`,"timeout":true}`:                  "invalid_type",
		`,"timeout":"x"}`:                   "invalid_duration",
		`,"timeout":"-1s"}`:                 "non_positive_duration",
		`,"timeout":"45s","timeout":"45s"}`: "duplicate_field",
		`,"TIMEOUT":"45s"}`:                 "wrong_case_field",
	} {
		_, err := ParseTypedLogicTask([]byte(task + member))
		require.Equal(t, code, logicDiagnostic(t, err).Code, member)
		require.Error(t, ValidateTypedControlItem([]byte(`{"task":`+task+member+`}`)), member)
	}
	_, err := ParseTypedLogicTask([]byte(`{"kind":"controlled","payload":{"tool":"bash","input":{"command":"x","timeout":30}},"timeout":"45s"}`))
	require.Equal(t, "conflicting_timeout", logicDiagnostic(t, err).Code)
}

// Fails if a CLI entry drops exports_answer or accepts it outside a named
// agent leaf, or if the served entry starts accepting it.
func TestExternalExportsAnswerEntries(t *testing.T) {
	t.Parallel()
	const spec = `{"mode":"parallel","items":[
 {"id":"review","exports_answer":true,"tool":"agent","input":{"prompt":"x"}},
 {"id":"publish","needs":["review"],"if":"answers.review == 'yes'","tool":"view","input":{}}]}`
	parsed, err := ParseBatchExternalSpecJSONWithLogic([]byte(spec))
	require.NoError(t, err)
	require.True(t, parsed.Batch.Items[0].Task.ExportsAnswer)
	require.False(t, parsed.Batch.Items[1].Task.ExportsAnswer)

	_, err = ParseBatchExternalSpecJSONWithAgentDepthAndLogic([]byte(spec), DefaultAgentDepth)
	require.Equal(t, "not_yet_available", logicDiagnostic(t, err).Code)

	for _, tc := range []struct{ item, code string }{
		{`{"id":"a","exports_answer":true,"tool":"view","input":{}}`, "invalid_placement"},
		{`{"exports_answer":true,"tool":"agent","input":{"prompt":"x"}}`, "missing_id"},
		{`{"id":"a","exports_answer":"yes","tool":"agent","input":{"prompt":"x"}}`, "invalid_type"},
		{`{"id":"a","exports_answer":true,"exports_answer":false,"tool":"agent","input":{"prompt":"x"}}`, "duplicate_field"},
		{`{"id":"a","answer_id":"a","tool":"agent","input":{"prompt":"x"}}`, "not_yet_available"},
	} {
		_, err := ParseBatchExternalSpecJSONWithLogic([]byte(`{"mode":"parallel","items":[` + tc.item + `]}`))
		require.Equal(t, tc.code, logicDiagnostic(t, err).Code, tc.item)
	}
}
