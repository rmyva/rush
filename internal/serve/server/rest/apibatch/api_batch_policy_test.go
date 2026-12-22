package apibatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

func intakeTask(t *testing.T, tool string) jobbatch.Spec {
	t.Helper()
	payload, err := json.Marshal(agent.BatchCLITask{Tool: tool, Input: json.RawMessage(`{"prompt":"p"}`)})
	require.NoError(t, err)
	return jobbatch.Spec{Task: &jobbatch.TaskSpec{Payload: payload}}
}

func intakeBatch(items ...jobbatch.Spec) jobbatch.Spec {
	return jobbatch.Spec{Batch: &jobbatch.BatchSpec{Mode: jobbatch.ModeParallel, Notify: jobbatch.NotifyAll, Items: items}}
}

func TestBatchIntakePreservesLogicMetadataAndPolicy(t *testing.T) {
	logicLeaf, err := jobbatch.LogicLeaf("report", "always()", "check")
	require.NoError(t, err)
	logicLeaf.Task.Payload = json.RawMessage(`{"tool":"agent","input":{"prompt":"report"}}`)
	got, err := (BatchIntakePolicy{}).Normalize(intakeBatch(logicLeaf))
	require.NoError(t, err)
	name, needs, predicate, ok := jobbatch.LogicMetadata(got.Batch.Items[0])
	require.True(t, ok)
	require.Equal(t, "report", name)
	require.Equal(t, []string{"check"}, needs)
	require.NotNil(t, predicate)
	require.Equal(t, "always()", *predicate)
}

func TestBatchIntake_AgentOnlyRejectsNestedRunCommandBeforeConstruction(t *testing.T) {
	policy := BatchIntakePolicy{}
	nested := intakeBatch(intakeTask(t, "agent"), intakeBatch(intakeTask(t, "run_command")))
	_, err := policy.Normalize(nested)
	require.ErrorContains(t, err, `"run_command" is not allowed`)

	_, err = policy.Normalize(intakeBatch(intakeTask(t, "agent"), intakeTask(t, "bash")))
	require.ErrorContains(t, err, `"bash" is not allowed`)
	_, err = policy.Normalize(intakeTask(t, "agentic_fetch"))
	require.ErrorContains(t, err, `"agentic_fetch" is not allowed`, "agentic_fetch is off unless listed by exact name")

	_, err = policy.Normalize(intakeBatch(intakeTask(t, "agent"), intakeBatch(intakeTask(t, "agent"))))
	require.NoError(t, err)
}

func TestBatchIntakeExactNameOptIn(t *testing.T) {
	policy := BatchIntakePolicy{Tools: []string{"bash", "mcp_files_read", "agentic_fetch"}}
	for _, tool := range []string{"agent", "bash", "mcp_files_read", "agentic_fetch"} {
		_, err := policy.Normalize(intakeTask(t, tool))
		require.NoError(t, err, tool)
	}
	for _, tool := range []string{"run_command", "mcp_files_write", "mcp_files", "bas", "BASH", ""} {
		_, err := policy.Normalize(intakeTask(t, tool))
		require.Error(t, err, "%q is not listed by exact name", tool)
	}
}

func TestBatchIntakeReadOnlyTokenGetsOnlyReadOnlyTools(t *testing.T) {
	policy := BatchIntakePolicy{ReadOnly: true, Tools: []string{"bash", "agent", "agentic_fetch", "mcp_files_read", "view"}}
	for _, tool := range []string{"view", "grep", "glob", "ls"} {
		_, err := policy.Normalize(intakeTask(t, tool))
		require.NoError(t, err, tool)
	}
	for _, tool := range []string{"agent", "agentic_fetch", "mcp_files_read", "bash", "fs_write"} {
		_, err := policy.Normalize(intakeTask(t, tool))
		require.Error(t, err, "%s must be refused for a read-only token even when listed", tool)
	}
}

func TestBatchIntakeForcesParallelismAndTimeouts(t *testing.T) {
	policy := BatchIntakePolicy{MaxParallel: 2, MaxItemTimeout: time.Hour}
	spec := intakeBatch(intakeTask(t, "agent"), intakeBatch(intakeTask(t, "agent")))
	spec.Batch.MaxParallel = 50
	spec.Batch.Items[1].Batch.MaxParallel = 0
	out, err := policy.Normalize(spec)
	require.NoError(t, err)
	require.Equal(t, 2, out.Batch.MaxParallel, "a larger cap is lowered to the token cap")
	require.Equal(t, 2, out.Batch.Items[1].Batch.MaxParallel, "an absent cap is forced")
	require.Equal(t, time.Hour, out.Batch.Items[0].Task.Timeout, "an absent item timeout becomes the token maximum")
	require.Equal(t, time.Duration(0), spec.Batch.Items[0].Task.Timeout, "the caller's spec is not mutated")

	sequential := intakeBatch(intakeTask(t, "agent"))
	sequential.Batch.Mode = jobbatch.ModeSequential
	sequential.Batch.MaxParallel = 9
	out, err = policy.Normalize(sequential)
	require.NoError(t, err)
	require.Equal(t, 1, out.Batch.MaxParallel, "a sequential batch is capped at one, as the engine requires")

	below := intakeBatch(intakeTask(t, "agent"))
	below.Batch.MaxParallel = 1
	out, err = policy.Normalize(below)
	require.NoError(t, err)
	require.Equal(t, 1, out.Batch.MaxParallel, "a positive requested cap below the token cap stays as requested")

	equal := intakeBatch(intakeTask(t, "agent"))
	equal.Batch.MaxParallel = 2
	out, err = policy.Normalize(equal)
	require.NoError(t, err)
	require.Equal(t, 2, out.Batch.MaxParallel, "a requested cap equal to the token cap stays")

	negative := intakeBatch(intakeTask(t, "agent"))
	negative.Batch.MaxParallel = -3
	out, err = policy.Normalize(negative)
	require.NoError(t, err)
	require.Equal(t, 2, out.Batch.MaxParallel, "a nonpositive cap is replaced with the token cap")

	explicit := intakeTask(t, "agent")
	explicit.Task.Timeout = 10 * time.Minute
	out, err = policy.Normalize(explicit)
	require.NoError(t, err)
	require.Equal(t, 10*time.Minute, out.Task.Timeout)
	require.False(t, out.Task.PauseTimeoutWhenParked, "an author's timeout runs while parked")

	explicit.Task.Timeout = 2 * time.Hour
	_, err = policy.Normalize(explicit)
	require.ErrorContains(t, err, "exceeds the token maximum")
	explicit.Task.Timeout = -time.Second
	_, err = policy.Normalize(explicit)
	require.Error(t, err)

	out, err = (BatchIntakePolicy{}).Normalize(intakeTask(t, "agent"))
	require.NoError(t, err)
	require.Equal(t, BatchIntakeDefaultTimeout, out.Task.Timeout, "the default timeout is 30 minutes")
	require.True(t, out.Task.PauseTimeoutWhenParked, "the server's own limit pauses while parked")
}

func TestBatchIntakeNodeAndDepthLimits(t *testing.T) {
	policy := BatchIntakePolicy{}
	items := make([]jobbatch.Spec, 0, BatchIntakeMaxNodes)
	for i := 0; i < BatchIntakeMaxNodes-1; i++ {
		items = append(items, intakeTask(t, "agent"))
	}
	_, err := policy.Normalize(intakeBatch(items...))
	require.NoError(t, err, "root + 63 leaves is exactly 64 nodes")
	_, err = policy.Normalize(intakeBatch(append(items, intakeTask(t, "agent"))...))
	require.ErrorContains(t, err, "nodes")

	deep := intakeBatch(intakeBatch(intakeTask(t, "agent")))
	_, err = policy.Normalize(deep)
	require.NoError(t, err, "three levels are allowed")
	_, err = policy.Normalize(intakeBatch(deep))
	require.ErrorContains(t, err, "levels deep")

	// A caller-side policy cannot raise the ceilings.
	_, err = (BatchIntakePolicy{MaxNodes: 1000, MaxDepth: 50}).Normalize(intakeBatch(deep))
	require.Error(t, err)
}

func TestBatchIntakeRejectsMalformedItems(t *testing.T) {
	policy := BatchIntakePolicy{}
	_, err := policy.Normalize(jobbatch.Spec{})
	require.Error(t, err, "an empty spec")
	both := intakeTask(t, "agent")
	both.Batch = &jobbatch.BatchSpec{Mode: jobbatch.ModeParallel}
	_, err = policy.Normalize(both)
	require.Error(t, err, "task and batch together")
	_, err = policy.Normalize(jobbatch.Spec{Task: &jobbatch.TaskSpec{Payload: json.RawMessage(`not json`)}})
	require.Error(t, err, "an unparsable payload")
}

func dtoTask(id, state string) db.BatchNode {
	return db.BatchNode{NodeID: id, RootID: "r1", Kind: "task", State: state}
}

func TestAPIBatchOutputStatusClassifiesOnlyReturnedErrors(t *testing.T) {
	require.Equal(t, "available", apiBatchOutputStatus(nil), "a successful read is available even when empty")
	require.Equal(t, "expired", apiBatchOutputStatus(fmt.Errorf("read: %w", agent.ErrBatchCLIOutputExpired)), "only the genuine expiry error is expired")
	require.Equal(t, "not_started", apiBatchOutputStatus(fmt.Errorf("read: %w", jobbatch.ErrNotStarted)), "a never-started job is not started")
	require.Equal(t, "unavailable", apiBatchOutputStatus(context.DeadlineExceeded), "a timed-out read is unavailable, not expired")
	require.Equal(t, "unavailable", apiBatchOutputStatus(errors.New("boom")), "any other returned error is unavailable")
}

func TestAPIBatchNodeDTOOutputStatusSemantics(t *testing.T) {
	live := apiBatchView{Live: true, Outputs: map[string]apiBatchOutput{
		"empty": {Text: "", Status: "available"},
		"gone":  {Status: "expired"},
	}}
	empty := apiBatchNodeDTO(dtoTask("empty", "completed"), live)
	require.Equal(t, "available", empty.OutputStatus, "a present classification is used verbatim")
	require.NotNil(t, empty.Output, "available output keeps an explicit value, even empty")
	require.Empty(t, *empty.Output)
	require.False(t, empty.OutputExpired)

	gone := apiBatchNodeDTO(dtoTask("gone", "completed"), live)
	require.Equal(t, "expired", gone.OutputStatus)
	require.Nil(t, gone.Output)
	require.True(t, gone.OutputExpired, "only expired is flagged output_expired")

	require.Equal(t, "not_started", apiBatchNodeDTO(dtoTask("t", "pending"), live).OutputStatus, "a watched pending leaf has not started")
	require.Equal(t, "running", apiBatchNodeDTO(dtoTask("t", "running"), live).OutputStatus, "a watched active leaf is running")
	require.Equal(t, "running", apiBatchNodeDTO(dtoTask("t", "starting"), live).OutputStatus)
	require.Equal(t, "running", apiBatchNodeDTO(dtoTask("t", "cancelling"), live).OutputStatus)
	require.Equal(t, "unavailable", apiBatchNodeDTO(dtoTask("t", "completed"), live).OutputStatus, "terminal but absent from the live read is unavailable")
	require.Equal(t, "unavailable", apiBatchNodeDTO(dtoTask("t", "failed"), live).OutputStatus)

	frozen := apiBatchView{Live: false}
	require.Equal(t, "unavailable", apiBatchNodeDTO(dtoTask("t", "completed"), frozen).OutputStatus, "an unwatched root is never observed running")
	require.Equal(t, "unavailable", apiBatchNodeDTO(dtoTask("t", "running"), frozen).OutputStatus, "an active leaf of an unwatched root is not available")
	require.Equal(t, "unavailable", apiBatchNodeDTO(dtoTask("t", "pending"), frozen).OutputStatus)
	require.False(t, apiBatchNodeDTO(dtoTask("t", "running"), frozen).OutputExpired, "unavailable is never mislabeled expired")

	released := apiBatchView{Live: false, Outputs: map[string]apiBatchOutput{"t": {Status: "unavailable"}}}
	require.Equal(t, "unavailable", apiBatchNodeDTO(dtoTask("t", "completed"), released).OutputStatus)

	// A non-task node has no output classification: the wire form omits the
	// member entirely instead of emitting an empty output_status.
	group := apiBatchNodeDTO(db.BatchNode{NodeID: "g", RootID: "r1", Kind: "batch", State: "completed"}, apiBatchView{})
	require.Empty(t, group.OutputStatus)
	raw, err := json.Marshal(group)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "output_status", "a non-task node carries no output_status: %s", raw)

	// A task node whose author-logic definition was read serves the stored
	// item_id/needs/if verbatim; a no-logic node omits all three members,
	// so legacy response bytes are unchanged.
	ifSource := "success()"
	logic := apiBatchView{Live: true, Logic: map[string]db.BatchLogicDefinitionRow{
		"guarded": {NodeID: "guarded", Name: "report", NeedsJSON: `["check"]`, IfSource: &ifSource},
		"plain":   {NodeID: "plain", Name: "seed", NeedsJSON: `[]`},
	}}
	guarded := apiBatchNodeDTO(dtoTask("guarded", "running"), logic)
	require.Equal(t, "report", guarded.ItemID)
	require.Equal(t, []string{"check"}, guarded.Needs)
	require.NotNil(t, guarded.If)
	require.Equal(t, "success()", *guarded.If)
	raw, err = json.Marshal(guarded)
	require.NoError(t, err)
	require.Contains(t, string(raw), `"item_id":"report"`, "the author id is served as item_id: %s", raw)
	require.Contains(t, string(raw), `"needs":["check"]`, "the declared needs are served: %s", raw)
	require.Contains(t, string(raw), `"if":"success()"`, "the declared predicate is served: %s", raw)

	plain := apiBatchNodeDTO(dtoTask("plain", "running"), logic)
	require.Equal(t, "seed", plain.ItemID, "an id-only leaf still serves its author name")
	require.Nil(t, plain.Needs, "empty needs stay absent from the wire")
	require.Nil(t, plain.If, "an implicit guard stays absent from the wire")
	raw, err = json.Marshal(plain)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "needs")
	require.NotContains(t, string(raw), `"if"`)

	legacy := apiBatchNodeDTO(dtoTask("t", "running"), apiBatchView{Live: true})
	require.Empty(t, legacy.ItemID)
	require.Nil(t, legacy.Needs)
	require.Nil(t, legacy.If)
	raw, err = json.Marshal(legacy)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "item_id", "a no-logic node carries no author id: %s", raw)
	require.NotContains(t, string(raw), "needs", "a no-logic node carries no needs: %s", raw)
	require.NotContains(t, string(raw), `"if"`, "a no-logic node carries no if: %s", raw)
}

// The documented 10-minute output TTL is the literal default constant.
func TestBatchOutputTTLDefaultIsTenMinutes(t *testing.T) {
	require.Equal(t, 10*time.Minute, batchOutputTTL)
	require.Equal(t, batchOutputTTL, newAPIBatchService(nil).OutputTTL)
}

func TestBatchIntakeKeepsContinueOnErrorAndReportsTolerated(t *testing.T) {
	item := intakeTask(t, "agent")
	item.Task.ContinueOnError = true
	out, err := BatchIntakePolicy{}.Normalize(intakeBatch(item))
	require.NoError(t, err)
	require.True(t, out.Batch.Items[0].Task.ContinueOnError)

	node := db.BatchNode{NodeID: "r.1", Kind: "task", State: "completed", OutcomeState: "failed"}
	dto := apiBatchNodeDTO(node, apiBatchView{})
	require.True(t, dto.Tolerated)
	require.Equal(t, "completed", dto.State)
	require.Equal(t, "failed", dto.OutcomeState)
	node.State = "failed"
	require.False(t, apiBatchNodeDTO(node, apiBatchView{}).Tolerated)
}

// The served ceiling stays authoritative over a declared timeout, and only a
// timeout the intake filled in is marked so.
func TestBatchIntakeDeclaredTimeoutBelowTheCeiling(t *testing.T) {
	policy := BatchIntakePolicy{MaxItemTimeout: time.Hour}
	spec, err := agent.ParseBatchExternalSpecJSONWithAgentDepthAndLogic([]byte(
		`{"mode":"parallel","items":[{"tool":"agent","input":{"prompt":"a"},"timeout":"45s"},{"tool":"agent","input":{"prompt":"b"}}]}`), 2)
	require.NoError(t, err)
	out, err := policy.Normalize(spec)
	require.NoError(t, err)
	require.Equal(t, 45*time.Second, out.Batch.Items[0].Task.Timeout)
	require.Equal(t, time.Hour, out.Batch.Items[1].Task.Timeout)
	require.NotContains(t, string(out.Batch.Items[0].Task.Payload), "default_timeout")
	require.Contains(t, string(out.Batch.Items[1].Task.Payload), `"default_timeout":true`)
	require.False(t, out.Batch.Items[0].Task.PauseTimeoutWhenParked)
	require.True(t, out.Batch.Items[1].Task.PauseTimeoutWhenParked)

	over, err := agent.ParseBatchExternalSpecJSONWithAgentDepthAndLogic([]byte(
		`{"mode":"parallel","items":[{"tool":"agent","input":{"prompt":"a"},"timeout":"2h"}]}`), 2)
	require.NoError(t, err)
	_, err = policy.Normalize(over)
	require.ErrorContains(t, err, "exceeds the token maximum")
}

// Matrix rows are ordinary leaves to the token policy: allow-list, node and
// depth limits and the served item limit. Fails if walk stops visiting a task
// through toolAllowed, stops counting it, or drops PauseTimeoutWhenParked.
func TestBatchIntakeMatrixRowsCarryTheServedLimits(t *testing.T) {
	spec, err := agent.ParseBatchExternalSpecJSONWithAgentDepthAndLogic([]byte(
		`{"mode":"parallel","items":[{"id":"s","matrix":{"n":[1,2]},"tool":"view","input":{}}]}`), 2)
	require.NoError(t, err)
	_, err = (BatchIntakePolicy{}).Normalize(spec)
	require.ErrorContains(t, err, `"view" is not allowed`)

	policy := BatchIntakePolicy{Tools: []string{"view"}, MaxItemTimeout: time.Hour}
	out, err := policy.Normalize(spec)
	require.NoError(t, err)
	require.Len(t, out.Batch.Items, 2)
	for _, row := range out.Batch.Items {
		require.Equal(t, time.Hour, row.Task.Timeout)
		require.True(t, row.Task.PauseTimeoutWhenParked)
		name, _, _, ok := jobbatch.LogicMetadata(row)
		require.True(t, ok)
		require.Equal(t, "s", name)
	}

	policy.MaxNodes = 2
	_, err = policy.Normalize(spec)
	require.ErrorContains(t, err, "more than 2 nodes")
	policy.MaxNodes, policy.MaxDepth = 0, 1
	_, err = policy.Normalize(spec)
	require.ErrorContains(t, err, "more than 1 levels deep")
}
