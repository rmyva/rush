package queuecmd

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"testing"

	"github.com/PHPCraftdream/rush/internal/app/appbatch"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

// batchCLIResult is a byte-identical local copy of the type in
// cli/batchclitest/batch_cli_test.go.
type batchCLIResult struct {
	Output           string
	Error            string
	RunIncompleteErr bool
}

// TestBatchRunResultIncludesEveryLeafOutcome proves the leaf-result mapping:
// batchLeafResults turns stored nodes plus the per-node output and status maps
// into leaves that carry each node's state, outcome code, summary, exact
// output bytes, output_status, and stored envelope details.
func TestBatchRunResultIncludesEveryLeafOutcome(t *testing.T) {
	nodes := []db.BatchNode{
		{NodeID: "r", Kind: "batch", State: "failed"},
		{NodeID: "r.1", Kind: "task", State: "completed", OutcomeCode: "ok", OutcomeSummary: "first", ResponseEnvelope: dbString(`{"details":{"data":"alpha"}}`)},
		{NodeID: "r.2", Kind: "task", State: "failed", OutcomeCode: "exit_7", OutcomeSummary: "second", ResponseEnvelope: dbString(`{"details":{"data":"beta"}}`)},
	}
	got := batchLeafResults(nodes, map[string]string{"r.1": "alpha", "r.2": "beta"}, map[string]string{"r.1": appbatch.BatchOutputAvailable, "r.2": appbatch.BatchOutputAvailable})
	require.Len(t, got, 2)
	require.Equal(t, "completed", got[0].State)
	require.Equal(t, "ok", got[0].Code)
	require.Equal(t, "first", got[0].Summary)
	require.Equal(t, "alpha", got[0].Output)
	require.Equal(t, appbatch.BatchOutputAvailable, got[0].OutputStatus)
	require.True(t, bytes.Contains(got[0].Details, []byte("alpha")))
	require.Equal(t, "failed", got[1].State)
	require.Equal(t, "exit_7", got[1].Code)
	require.Equal(t, "second", got[1].Summary)
	require.Equal(t, "beta", got[1].Output)
	require.Equal(t, appbatch.BatchOutputAvailable, got[1].OutputStatus)
	require.True(t, bytes.Contains(got[1].Details, []byte("beta")))
}

func dbString(s string) sql.NullString { return sql.NullString{String: s, Valid: true} }

// TestBatchRunLeafResultJSONShape pins the literal JSON bytes of the
// `rush batch run --json` leaf object (G4 LegacyOutputContract, #277 FIX-CLI-OUT):
// exactly node_id, state, code, summary, output, output_status (always
// present, no omitempty — the three statuses stay distinguishable), and
// details only when the stored envelope carried one. Both assertions compare
// exact marshaled bytes (field order and omitempty behavior included), not
// semantic JSON. A leaf with empty output and no status is structurally
// identical to an available zero-byte read at the marshal layer; the
// distinction lives in the output_status value itself.
func TestBatchRunLeafResultJSONShape(t *testing.T) {
	raw, err := json.Marshal([]batchRunLeafResult{{
		NodeID: "r.1", State: "completed", Code: "ok", Summary: "first", Output: "alpha", OutputStatus: appbatch.BatchOutputAvailable,
	}})
	require.NoError(t, err)
	require.Equal(t, `[{"node_id":"r.1","state":"completed","code":"ok","summary":"first","output":"alpha","output_status":"available"}]`, string(raw))

	withDetails, err := json.Marshal(batchRunLeafResult{
		NodeID: "r.2", State: "failed", Code: "exit_7", Output: "beta", OutputStatus: appbatch.BatchOutputAvailable, Details: json.RawMessage(`{"data":"beta"}`),
	})
	require.NoError(t, err)
	// Exact bytes in struct field order: summary and output_status have no
	// omitempty (output_status renders even when ""), details does (omitted
	// entirely in the first assertion).
	require.Equal(t, `{"node_id":"r.2","state":"failed","code":"exit_7","summary":"","output":"beta","output_status":"available","details":{"data":"beta"}}`, string(withDetails))

	notStarted, err := json.Marshal(batchRunLeafResult{
		NodeID: "r.3", State: "skipped", OutputStatus: appbatch.BatchOutputNotStarted,
	})
	require.NoError(t, err)
	// A not_started leaf renders output as "" and its own output_status:
	// JSON makes all three outcomes distinguishable.
	require.Equal(t, `{"node_id":"r.3","state":"skipped","code":"","summary":"","output":"","output_status":"not_started"}`, string(notStarted))
}

// TestBatchLeafLineAvailableKeepsLegacyShape proves the text contract: an
// available leaf's line is byte-identical to the legacy
// `<node> <state> code=<c> summary=<s> output=<o>` shape, including the
// known-empty case, with no output_status suffix.
func TestBatchLeafLineAvailableKeepsLegacyShape(t *testing.T) {
	require.Equal(t, "r.1 completed code=ok summary=first output=alpha", batchLeafLine(batchRunLeafResult{NodeID: "r.1", State: "completed", Code: "ok", Summary: "first", Output: "alpha", OutputStatus: appbatch.BatchOutputAvailable}))
	require.Equal(t, "r.2 completed code=ok summary= output=", batchLeafLine(batchRunLeafResult{NodeID: "r.2", State: "completed", Code: "ok", OutputStatus: appbatch.BatchOutputAvailable}))
}

// TestBatchLeafLineAppendsStatusForUnavailable proves that only not_started
// and expired lines append ` output_status=<value>`; both render with an
// empty output because an unavailable leaf never carries output bytes.
func TestBatchLeafLineAppendsStatusForUnavailable(t *testing.T) {
	require.Equal(t, "r.3 skipped code= summary=skipped-by-stop output= output_status=not_started", batchLeafLine(batchRunLeafResult{NodeID: "r.3", State: "skipped", Summary: "skipped-by-stop", OutputStatus: appbatch.BatchOutputNotStarted}))
	require.Equal(t, "r.4 failed code=exit_1 summary= output= output_status=expired", batchLeafLine(batchRunLeafResult{NodeID: "r.4", State: "failed", Code: "exit_1", OutputStatus: appbatch.BatchOutputExpired}))
}

// Revert-check: return the store error for a dead host and the operator reads
// "stale incarnation" about a root the command has just settled.
func TestBatchStopReportsASettledDeadHostRoot(t *testing.T) {
	isolateConfigEnvForTests(t)
	ctx, dataDir := t.Context(), t.TempDir()
	conn, err := db.Connect(ctx, dataDir)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.ReleaseConn(conn) })
	_, err = conn.ExecContext(ctx, `INSERT INTO sessions (id, title, created_at, updated_at) VALUES ('owner', 't', 1, 1)`)
	require.NoError(t, err)
	store := session.NewBatchStore(conn)
	reserve := func(call string) string {
		res, err := store.Reserve(ctx, session.BatchReservation{
			Owner: "owner", Host: "dead-cli-host", RunnerID: "r", ToolCallID: call, InputHash: call, Sequence: 1,
			Root: session.BatchReservationNode{Values: db.ReserveBatchNodeParams{
				Kind: "batch", Mode: sql.NullString{String: "parallel", Valid: true}, State: "running", ControlState: "none",
			}, Children: []session.BatchReservationNode{{Values: db.ReserveBatchNodeParams{
				Kind: "task", TaskKind: sql.NullString{String: "shell", Valid: true}, State: "running", ControlState: "none",
			}}}},
		})
		require.NoError(t, err)
		root := res.Snapshot.Root.RootID
		_, err = store.BatchAnnounceStarted(ctx, message.NewService(db.New(conn)), "owner", root,
			message.CreateMessageParams{Role: message.User, Parts: []message.ContentPart{message.TextContent{Text: "started"}}, BackgroundJobNotice: true})
		require.NoError(t, err)
		return root
	}
	stop := func(root string, asJSON bool) (string, error) {
		cmd := &cobra.Command{}
		cmd.Flags().String("data-dir", dataDir, "")
		cmd.Flags().String("cwd", "", "")
		cmd.Flags().Duration("wait", 0, "")
		cmd.Flags().Bool("json", asJSON, "")
		cmd.SetContext(ctx)
		var out bytes.Buffer
		cmd.SetOut(&out)
		err := batchStop(cmd, []string{root})
		return out.String(), err
	}
	root := reserve("call-text")
	out, err := stop(root, false)
	require.NoError(t, err)
	require.Contains(t, out, "stop settled: the host of root "+root+" is dead")

	out, err = stop(reserve("call-json"), true)
	require.NoError(t, err)
	require.Contains(t, out, `"state":"settled"`)
	require.Contains(t, out, `"cause":"host_lost"`)
}
