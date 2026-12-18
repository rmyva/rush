package clibatchtest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

type batchRunResult struct {
	RootID         string               `json:"root_id"`
	OwnerSessionID string               `json:"owner_session_id"`
	State          string               `json:"state"`
	Leaves         []batchRunLeafResult `json:"leaves"`
}

type batchRunLeafResult struct {
	NodeID       string          `json:"node_id"`
	State        string          `json:"state"`
	Code         string          `json:"code"`
	Summary      string          `json:"summary"`
	Output       string          `json:"output"`
	OutputStatus string          `json:"output_status"`
	Details      json.RawMessage `json:"details,omitempty"`
}

func TestBatchCLIRunTextJSONAndConsecutiveRuns(t *testing.T) {
	if os.Getenv(batchCLIHelperEnv) == "1" {
		executeBatchCLIHelper()
		return
	}
	dir := t.TempDir()
	writeBatchCLISpec(t, dir, batchRunCommandForOutput("FIRST"))
	text := runBatchCLIRunSubprocess(t, dir, false)
	require.Empty(t, text.Error)
	require.Contains(t, text.Output, "FIRST")
	require.Contains(t, text.Output, "completed")

	writeBatchCLISpec(t, dir, batchRunCommandForOutput("SECOND"))
	structured := runBatchCLIRunSubprocess(t, dir, true)
	require.Empty(t, structured.Error)
	var result struct {
		RootID string `json:"root_id"`
		State  string `json:"state"`
		Leaves []struct {
			State  string `json:"state"`
			Output string `json:"output"`
		} `json:"leaves"`
	}
	require.NoError(t, json.Unmarshal([]byte(structured.Output), &result), structured.Output)
	require.NotEmpty(t, result.RootID)
	require.Equal(t, "completed", result.State)
	require.Len(t, result.Leaves, 1)
	require.Equal(t, "completed", result.Leaves[0].State)
	require.Contains(t, result.Leaves[0].Output, "SECOND")

	show := runBatchCLIRunSubprocessArgs(t, dir, []string{"batch", "show", result.RootID})
	require.Empty(t, show.Error)
	require.Contains(t, show.Output, result.RootID)
	root := result.RootID
	persisted := runBatchCLIRunSubprocessArgs(t, dir, []string{"batch", "show", root})
	require.Empty(t, persisted.Error)
	require.Contains(t, persisted.Output, root)
	writeBatchCLISpec(t, dir, batchRunCommandForOutput("THIRD"))
	third := runBatchCLIRunSubprocess(t, dir, true)
	require.Empty(t, third.Error)
	var last struct {
		RootID string `json:"root_id"`
	}
	require.NoError(t, json.Unmarshal([]byte(third.Output), &last))
	require.NotEqual(t, root, last.RootID)
	old := runBatchCLIRunSubprocessArgs(t, dir, []string{"batch", "show", root})
	require.Empty(t, old.Error)
	require.Contains(t, old.Output, root)
	conn, err := db.Connect(context.Background(), dir)
	require.NoError(t, err)
	var rows int
	require.NoError(t, conn.QueryRowContext(context.Background(), `SELECT count(*) FROM batch_nodes WHERE root_id=?`, root).Scan(&rows))
	require.Greater(t, rows, 0, "Runner.Release disposes handles but does not delete durable batch rows")
	require.NoError(t, db.ReleaseConn(conn))
}

func TestBatchCLIRunRootDisposalAfterPurge(t *testing.T) {
	if os.Getenv(batchCLIHelperEnv) == "1" {
		executeBatchCLIHelper()
		return
	}
	dir := t.TempDir()
	writeBatchCLISpec(t, dir, batchRunCommandForOutput("PURGE-ME"))
	run := runBatchCLIRunSubprocess(t, dir, true)
	require.Empty(t, run.Error)
	var result struct {
		RootID string `json:"root_id"`
	}
	require.NoError(t, json.Unmarshal([]byte(run.Output), &result), run.Output)
	require.NotEmpty(t, result.RootID)

	conn, err := db.Connect(context.Background(), dir)
	require.NoError(t, err)
	store := session.NewBatchStore(conn)
	purged, err := store.BatchPurgeExpired(context.Background(), time.Now().Add(time.Second).Unix())
	require.NoError(t, err)
	require.Greater(t, purged, int64(0))
	require.NoError(t, db.ReleaseConn(conn))

	show := runBatchCLIRunSubprocessArgs(t, dir, []string{"batch", "show", result.RootID})
	require.Contains(t, show.Error, "not found: ")
}

func TestBatchCLIRunFailedRootPrintsResultAndReturnsError(t *testing.T) {
	if os.Getenv(batchCLIHelperEnv) == "1" {
		executeBatchCLIHelper()
		return
	}
	dir := t.TempDir()
	command := batchRunCommandSpec("sh", []string{"-c", "printf FAILURE; exit 7"})
	if runtime.GOOS == "windows" {
		command = batchRunCommandSpec("cmd", []string{"/c", "echo FAILURE& exit /b 7"})
	}
	writeBatchCLISpec(t, dir, command)

	for _, asJSON := range []bool{false, true} {
		run := runBatchCLIRunSubprocess(t, dir, asJSON)
		require.True(t, run.RunIncompleteErr, "batch failed root must use the rush run incomplete error type")
		require.Equal(t, "run did not complete cleanly (batch): root state failed", run.Error)
		require.Contains(t, run.Output, "failed")
		require.Contains(t, run.Output, "FAILURE")
		if asJSON {
			var result batchRunResult
			jsonOutput := strings.SplitN(run.Output, "\n", 2)[0]
			require.NoError(t, json.Unmarshal([]byte(jsonOutput), &result), run.Output)
			require.Equal(t, "failed", result.State)
			require.Len(t, result.Leaves, 1)
			require.Equal(t, "failed", result.Leaves[0].State)
		}
	}
}

// A completed leaf that legitimately printed nothing is reported as an
// available, empty read (#277 FIX-CLI-OUT) next to a loud leaf, through the
// real process, in both JSON and text. RC (revert): restoring the
// len(data) > 0 presence filter in appbatch.BatchResult drops the silent
// leaf's status, so the first failing assertion is the silent leaf's
// output_status == "available".
func TestBatchCLIRunReportsOutputStatusPerLeaf(t *testing.T) {
	if os.Getenv(batchCLIHelperEnv) == "1" {
		executeBatchCLIHelper()
		return
	}
	dir := t.TempDir()
	silent := map[string]any{"tool": "run_command", "input": map[string]any{"program": "sh", "args": []string{"-c", "exit 0"}}}
	loud := map[string]any{"tool": "run_command", "input": map[string]any{"program": "sh", "args": []string{"-c", "printf cliready"}}}
	if runtime.GOOS == "windows" {
		silent = map[string]any{"tool": "run_command", "input": map[string]any{"program": "cmd", "args": []string{"/c", "exit", "0"}}}
		loud = map[string]any{"tool": "run_command", "input": map[string]any{"program": "cmd", "args": []string{"/c", "echo", "cliready"}}}
	}
	raw, err := json.Marshal(map[string]any{"mode": "parallel", "items": []any{silent, loud}})
	require.NoError(t, err)
	writeBatchCLISpec(t, dir, string(raw))

	structured := runBatchCLIRunSubprocess(t, dir, true)
	require.Empty(t, structured.Error)
	var result batchRunResult
	jsonOutput := strings.SplitN(structured.Output, "\n", 2)[0]
	require.NoError(t, json.Unmarshal([]byte(jsonOutput), &result), structured.Output)
	require.Len(t, result.Leaves, 2)
	loudCount, silentCount := 0, 0
	for _, leaf := range result.Leaves {
		require.Equal(t, "completed", leaf.State, "leaf %s must complete", leaf.NodeID)
		if strings.Contains(leaf.Output, "cliready") {
			loudCount++
		} else {
			silentCount++
			require.Empty(t, leaf.Output, "the silent leaf's zero-byte read stays empty")
		}
		require.Equal(t, "available", leaf.OutputStatus, "leaf %s: a completed leaf's read is available, including a zero-byte read", leaf.NodeID)
	}
	require.Equal(t, 1, loudCount, "exactly one loud leaf carries the captured bytes")
	require.Equal(t, 1, silentCount, "exactly one silent leaf")

	text := runBatchCLIRunSubprocess(t, dir, false)
	require.Empty(t, text.Error)
	require.Contains(t, text.Output, "output=cliready")
	require.NotContains(t, text.Output, "output_status=", "available leaves keep the exact legacy text shape")
	require.Contains(t, text.Output, "completed")
}

func batchRunCommandSpec(program string, args []string) string {
	raw, _ := json.Marshal(map[string]any{"items": []any{map[string]any{"tool": "run_command", "input": map[string]any{"program": program, "args": args}}}})
	return string(raw)
}

func batchRunCommandForOutput(output string) string {
	if runtime.GOOS == "windows" {
		return batchRunCommandSpec("cmd", []string{"/c", "echo", output})
	}
	return batchRunCommandSpec("sh", []string{"-c", "printf " + output})
}

// batchCLIWorkspaceConfig gives the helper a configured provider: without one
// the App builds no coordinator and batch run reports the runtime unavailable,
// so the test must not depend on whatever the CI host happens to configure.
const batchCLIWorkspaceConfig = `{
  "providers": {
    "batch-e2e": {
      "name": "Batch E2E",
      "type": "openai",
      "api_key": "sk-1234567890abcdef",
      "base_url": "http://127.0.0.1:9/v1",
      "models": [{"id": "batch-e2e-model"}]
    }
  }
}`

func writeBatchCLISpec(t *testing.T, dir, raw string) {
	t.Helper()
	require.NoError(t, os.WriteFile(dir+string(os.PathSeparator)+"spec.json", []byte(raw), 0o600))
	ws := batchCLIWorkspace(dir)
	require.NoError(t, os.MkdirAll(ws, 0o700))
	require.NoError(t, os.WriteFile(ws+string(os.PathSeparator)+"rush.json", []byte(batchCLIWorkspaceConfig), 0o600))
}

// The workspace is kept apart from the data dir, whose rush.json is app-owned.
func batchCLIWorkspace(dir string) string { return dir + string(os.PathSeparator) + "ws" }

func runBatchCLIRunSubprocess(t *testing.T, dir string, asJSON bool) batchCLIResult {
	args := []string{"batch", "run", "-f", dir + string(os.PathSeparator) + "spec.json"}
	if asJSON {
		args = append(args, "--json")
	}
	return runBatchCLIRunSubprocessArgs(t, dir, args)
}

func runBatchCLIRunSubprocessArgs(t *testing.T, dir string, args []string) batchCLIResult {
	t.Helper()
	encoded, err := json.Marshal(append([]string{"--data-dir", dir, "--cwd", batchCLIWorkspace(dir)}, args...))
	require.NoError(t, err)
	exe, err := os.Executable()
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cmd := platform.Command(ctx, exe, "-test.run=^TestBatchCLIRunTextJSONAndConsecutiveRuns$")
	cmd.Env = append(os.Environ(), batchCLIHelperEnv+"=1", "R14_BATCH_CLI_ARGS="+string(encoded), "RUSH_GLOBAL_DATA="+t.TempDir(), "RUSH_GLOBAL_CONFIG="+t.TempDir())
	// The envelope is on stdout; startup logs go to stderr and must not mix in.
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	output, runErr := cmd.Output()
	var got batchCLIResult
	require.NoError(t, json.Unmarshal(bytes.TrimSpace(output), &got), fmt.Sprintf("helper output: %s\nstderr: %s", output, stderr.String()))
	if runErr != nil && got.Error == "" {
		got.Error = runErr.Error()
	}
	return got
}

// ---- G4 LegacyOutputContract byte goldens through the real batch run process
// (Task #319). testdata/batch_run goldens are exact expected bytes of the CLI's
// raw stdout, recovered losslessly from the helper envelope's Output string.
// RUSH_UPDATE_GOLDENS=1 (never set by any test) rewrites each golden with the
// actual normalized bytes including the trailing newline; comparison mode
// requires byte equality including that newline. This single local updater
// helper carries BASE runLegacyTrace's update semantics (internal/session/
// jobbatch engine_test.go: rewrite when env==1, else compare). REUSE OF
// runLegacyTrace IS IMPOSSIBLE/UNVERIFIED: it is package-private in a _test.go
// file of another package, hence not importable cross-package; equivalence is
// by reading, not by execution. RC-G4 /bytes mutation "read exports instead of
// cursor": UNVERIFIED here (no cursor oracle exists in this harness); the
// golden byte compare only guarantees that a NON-PARSEABLE byte mutation fails
// first at the json.Unmarshal in normalizeBatchGoldenJSONBytes — every other
// mutation fails first at the exact-byte require.Equal inside assertBatchGolden
// (run_completed.json is the first such compare). No claim is made that it
// catches the cursor mutation. VERIFIED-BY-READING the encoders; UNVERIFIED at
// runtime: the committed goldens were derived by hand from those production
// lines and are labeled UNVERIFIED (no tests run).
const batchGoldenUpdateEnv = "RUSH_UPDATE_GOLDENS"

// batchGoldenPlatformDir splits the run goldens by shell newline style: the
// spec commands run through cmd on Windows (CRLF) and sh on Unix (no newline),
// so their output bytes differ; show goldens carry no command output and are
// shared. The unix files are the windows files with every embedded CRLF removed.
func batchGoldenPlatformDir(name string) string {
	if !strings.HasPrefix(name, "run_") {
		return ""
	}
	if runtime.GOOS == "windows" {
		return "windows"
	}
	return "unix"
}

func assertBatchGolden(t *testing.T, name string, got []byte) {
	t.Helper()
	path := filepath.Join("testdata", "batch_run", batchGoldenPlatformDir(name), name+".golden") // *.golden is -text in .gitattributes: CRLF bytes survive
	if os.Getenv(batchGoldenUpdateEnv) == "1" {
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, got, 0o644), name)
		return
	}
	want, err := os.ReadFile(path)
	require.NoError(t, err, "golden %s must exist (generate with %s=1)", name, batchGoldenUpdateEnv)
	require.Equal(t, want, got, "golden %s must match byte for byte including the trailing newline", name)
}

type batchRunMetadata struct {
	StartTime        int64  `json:"start_time"`
	EndTime          int64  `json:"end_time"`
	Output           string `json:"output"`
	Description      string `json:"description"`
	WorkingDirectory string `json:"working_directory"`
}

// batchGoldenRunSpecs builds BOTH golden specs and — as a DOCUMENTED SIDE
// EFFECT — writes the completed spec to dir/spec.json via writeBatchCLISpec
// (so a caller that immediately runs the completed batch needs no extra
// write; callers wanting the failed spec MUST still call writeBatchCLISpec
// themselves, as every caller below does). Callers must not rely on which
// spec dir happens to hold; they always write what they run.
func batchGoldenRunSpecs(t *testing.T, dir string) (completed, failed string) {
	t.Helper()
	silent := map[string]any{"tool": "run_command", "input": map[string]any{"program": "sh", "args": []string{"-c", "exit 0"}}}
	loud := map[string]any{"tool": "run_command", "input": map[string]any{"program": "sh", "args": []string{"-c", "printf cliready"}}}
	fail := map[string]any{"tool": "run_command", "input": map[string]any{"program": "sh", "args": []string{"-c", "printf FAILURE; exit 7"}}}
	if runtime.GOOS == "windows" {
		silent = map[string]any{"tool": "run_command", "input": map[string]any{"program": "cmd", "args": []string{"/c", "exit", "0"}}}
		loud = map[string]any{"tool": "run_command", "input": map[string]any{"program": "cmd", "args": []string{"/c", "echo", "cliready"}}}
		fail = map[string]any{"tool": "run_command", "input": map[string]any{"program": "cmd", "args": []string{"/c", "echo FAILURE& exit /b 7"}}}
	}
	completedRaw, err := json.Marshal(map[string]any{"mode": "sequential", "items": []any{silent, loud}})
	require.NoError(t, err)
	failedRaw, err := json.Marshal(map[string]any{"mode": "sequential", "on_fail": "stop", "items": []any{fail, loud}})
	require.NoError(t, err)
	writeBatchCLISpec(t, dir, string(completedRaw))
	return string(completedRaw), string(failedRaw)
}

// batchGoldenLeafExpectation pins the EXACT production-derived leaf values
// (keyed by GOOS because the Windows `echo` shell bytes differ): Summary is the
// leaf summary, which production guarantees equals details.content and
// details.metadata.output (batchdispatch.ResultFromResponse, batch_exec.go:
// 152-154; run_command.go:319-327 error text / 331-339 BashNoOutput fallback
// "no output" from internal/agent/tools/bash.go:72). StoredOutput is the raw
// captured stdout bytes stored per leaf (run_command.go:284-289); it is never
// reconstructed from the summary.
type batchGoldenLeafExpectation struct {
	NodeSuffix   string // appended to the root id, e.g. root+".1"
	State        string
	Code         string
	Summary      string
	StoredOutput string
	OutputStatus string // "available" or, for unavailable reads, "not_started"/expired
	HasDetails   bool
}

// batchGoldenRunTextExpectation pins the EXACT root state plus the per-leaf
// states for the text goldens; the text normalizer builds the whole expected
// stdout from it before any id normalization.
type batchGoldenRunTextExpectation struct {
	RootState string
	Leaves    []batchGoldenLeafExpectation
}

func batchGoldenLeafExpectations(kind string) []batchGoldenLeafExpectation {
	loud := "cliready" // sh printf emits no trailing newline
	failedStdout := "FAILURE"
	if runtime.GOOS == "windows" {
		loud = "cliready\r\n" // cmd echo emits CRLF
		failedStdout = "FAILURE\r\n"
	}
	switch kind {
	case "completed":
		return []batchGoldenLeafExpectation{
			{NodeSuffix: "1", State: "completed", Code: "", Summary: "no output", StoredOutput: "", OutputStatus: "available", HasDetails: true}, // silent leaf: BashNoOutput fallback
			{NodeSuffix: "2", State: "completed", Code: "", Summary: loud, StoredOutput: loud, OutputStatus: "available", HasDetails: true},
		}
	case "failed":
		// The failed leaf's summary pins the exact embedded newline:
		// "FAILURE\r\n" (CRLF stdout) + "\n" + "Exit code 7".
		return []batchGoldenLeafExpectation{
			{NodeSuffix: "1", State: "failed", Code: "exit_7", Summary: failedStdout + "\nExit code 7", StoredOutput: failedStdout, OutputStatus: "available", HasDetails: true},
			{NodeSuffix: "2", State: "skipped", Code: "", Summary: "", StoredOutput: "", OutputStatus: "not_started", HasDetails: false}, // stop-skipped leaf
		}
	}
	panic("unknown golden kind " + kind)
}

func batchGoldenRunTextExpectations(kind string) batchGoldenRunTextExpectation {
	rootState := "completed"
	if kind == "failed" {
		rootState = "failed"
	}
	return batchGoldenRunTextExpectation{RootState: rootState, Leaves: batchGoldenLeafExpectations(kind)}
}

// buildBatchRunTextBytes reproduces the exact production text shape
// (queuecmd/batch_cli.go printBatchResult): `batch <root> <state>\n` then one
// `<nodeID> <state> code=<code> summary=<summary> output=<output>` line per
// leaf, with the unavailable-read ` output_status=<status>` suffix appended
// ONLY when the read is not available (not_started/expired). Summary/output
// may themselves embed \n or \r\n; no escaping happens in production text.
func buildBatchRunTextBytes(root string, exp batchGoldenRunTextExpectation) []byte {
	var b bytes.Buffer
	fmt.Fprintf(&b, "batch %s %s\n", root, exp.RootState)
	for _, leaf := range exp.Leaves {
		fmt.Fprintf(&b, "%s.%s %s code=%s summary=%s output=%s", root, leaf.NodeSuffix, leaf.State, leaf.Code, leaf.Summary, leaf.StoredOutput)
		if leaf.OutputStatus != "available" {
			fmt.Fprintf(&b, " output_status=%s", leaf.OutputStatus)
		}
		b.WriteByte('\n')
	}
	return b.Bytes()
}

// normalizeBatchGoldenJSONBytes (JSON goldens only — NO text golden ever
// reaches this function) replaces ONLY the random ids and ONLY the three
// volatile details.metadata members (start_time, end_time, working_directory)
// with placeholders, and guarantees the trailing newline; every other byte —
// leaf summary, leaf output, details.content, metadata.output,
// metadata.description, envelope type/is_error, all structure — stays exactly
// as the production encoders emitted it (json.NewEncoder over batchRunResult/
// batchRunLeafResult and batchLeafLine, queuecmd/batch_cli.go:161-194;
// batchShow, queuecmd/batch_cli.go:280-291). Before replacing, every pinned
// value is asserted equal to the per-GOOS expectation derived from production
// (run_command.go:284-289, 319-327, 331-339; batchdispatch/batch_exec.go:
// 119-131, 152-154; argv.go:88-91 for code exit_7). The details.metadata string
// (run_command RunCommandResponseMetadata, run_command.go:92-98) is verified by
// rebuilding its exact encoded value, requiring those bytes verbatim in the
// raw stdout, then swapping in the placeholder form. NO broad regex masking of
// summary/output/content exists; show goldens pass nil expectations.
func normalizeBatchGoldenJSONBytes(t *testing.T, raw []byte, expects []batchGoldenLeafExpectation, root, owner, host, incarnation string) []byte {
	t.Helper()
	var probe struct {
		State  string               `json:"state"`
		Leaves []batchRunLeafResult `json:"leaves"`
	}
	require.NoError(t, json.Unmarshal(bytes.TrimSpace(raw), &probe), "raw stdout must be one JSON line")
	if expects == nil {
		require.Empty(t, probe.Leaves, "show goldens carry no run leaves")
	} else {
		require.Len(t, probe.Leaves, len(expects), "leaf count must match the pinned expectations")
	}
	for i, leaf := range probe.Leaves {
		exp := expects[i]
		require.Equal(t, exp.State, leaf.State, "leaf %d state must equal the production-pinned value", i+1)
		require.Equal(t, exp.Code, leaf.Code, "leaf %d code must equal the production-pinned value (argv.go:88-91 for exit_7)", i+1)
		require.Equal(t, exp.OutputStatus, leaf.OutputStatus, "leaf %d output_status must equal the production-pinned value", i+1)
		require.Equal(t, exp.Summary, leaf.Summary, "leaf %d summary must equal the production-pinned value", i+1)
		require.Equal(t, exp.StoredOutput, leaf.Output, "leaf %d output must equal the captured stdout bytes", i+1)
		if !exp.HasDetails {
			require.Nil(t, leaf.Details, "leaf %d: a skipped leaf stores no details envelope", i+1)
			continue
		}
		var envelope struct {
			Type     string `json:"type"`
			Content  string `json:"content"`
			Metadata string `json:"metadata"`
			IsError  bool   `json:"is_error"`
		}
		require.NoError(t, json.Unmarshal(leaf.Details, &envelope), "details envelope must parse: %s", leaf.Details)
		require.Equal(t, exp.Summary, envelope.Content, "details content must equal the leaf summary (ResultFromResponse default branch)")
		if envelope.Metadata == "" {
			continue
		}
		var meta batchRunMetadata
		require.NoError(t, json.Unmarshal([]byte(envelope.Metadata), &meta), "details.metadata must parse as run_command metadata: %s", envelope.Metadata)
		require.Equal(t, exp.Summary, meta.Output, "details.metadata.output must equal the leaf summary")
		require.Empty(t, meta.Description, "these specs carry no description")
		require.NotEmpty(t, meta.WorkingDirectory)
		inner, err := json.Marshal(batchRunMetadata{meta.StartTime, meta.EndTime, meta.Output, meta.Description, meta.WorkingDirectory})
		require.NoError(t, err)
		oldMeta := `"metadata":` + mustGoldenJSON(t, string(inner))
		require.Contains(t, string(raw), oldMeta, "raw stdout must contain the exact encoded details.metadata value")
		// Only the three volatile members become placeholders; metadata.output
		// stays the exact production bytes.
		newInner := fmt.Sprintf(`{"start_time":@START@,"end_time":@END@,"output":%s,"description":"","working_directory":"@CWD@"}`, mustGoldenJSON(t, meta.Output))
		raw = bytes.Replace(raw, []byte(oldMeta), []byte(`"metadata":`+mustGoldenJSON(t, string(newInner))), 1)
	}
	for _, pair := range [][2]string{{root, "ROOTID"}, {owner, "OWNERID"}, {host, "HOSTID"}, {incarnation, "INCARNATIONID"}} {
		if pair[0] != "" {
			raw = bytes.ReplaceAll(raw, []byte(pair[0]), []byte(pair[1]))
		}
	}
	if !bytes.HasSuffix(raw, []byte("\n")) {
		raw = append(raw, '\n')
	}
	return raw
}

// normalizeBatchRunGoldenTextBytes pins the EXACT deterministic text stdout
// bytes BEFORE any id normalization (RC-G4 /bytes, text path): the expected
// bytes are built from batchGoldenRunTextExpectations plus the production
// text shape, compared with require.Equal so the FIRST mismatch is shown as
// exact bytes. No JSON parser touches text output. Only then is the actual
// root UUID replaced with ROOTID and the raw normalized bytes compared to the
// golden. The cursor variant of /bytes remains UNVERIFIED (no cursor oracle).
func normalizeBatchRunGoldenTextBytes(t *testing.T, raw []byte, exp batchGoldenRunTextExpectation, root string) []byte {
	t.Helper()
	require.NotEqual(t, "", root, "text root id must be extracted before normalization")
	require.Equal(t, buildBatchRunTextBytes(root, exp), raw,
		"RC-G4 /bytes: text stdout must equal the exact production-shaped bytes BEFORE id normalization; the diff shows the first mismatching byte region")
	require.NotContains(t, string(raw), " output_status=available",
		"available leaves never carry the output_status suffix in text")
	raw = bytes.ReplaceAll(raw, []byte(root), []byte("ROOTID"))
	if !bytes.HasSuffix(raw, []byte("\n")) {
		raw = append(raw, '\n')
	}
	return raw
}

// normalizeBatchShowGoldenTextBytes pins the exact `batch show` text bytes
// (RC-G4 /shape, text path) before replacing only the four volatile ids; no
// JSON parser touches text output. The /shape first failing assertion is the
// require.Equal below; the show.json byte compare (assertBatchGolden) fires
// earlier in the test. Cursor variant UNVERIFIED.
func normalizeBatchShowGoldenTextBytes(t *testing.T, raw []byte, root, owner, host, incarnation string) []byte {
	t.Helper()
	expected := fmt.Sprintf("owner_session_id=%s host_id=%s incarnation=%s\n%s batch completed\n  %s.1 task completed\n  %s.2 task completed\n",
		owner, host, incarnation, root, root, root)
	require.Equal(t, expected, string(raw), "RC-G4 /shape: show.txt must equal the exact production bytes before id normalization")
	raw = bytes.ReplaceAll(raw, []byte(root), []byte("ROOTID"))
	raw = bytes.ReplaceAll(raw, []byte(owner), []byte("OWNERID"))
	raw = bytes.ReplaceAll(raw, []byte(host), []byte("HOSTID"))
	raw = bytes.ReplaceAll(raw, []byte(incarnation), []byte("INCARNATIONID"))
	if !bytes.HasSuffix(raw, []byte("\n")) {
		raw = append(raw, '\n')
	}
	return raw
}

func batchTextRootID(t *testing.T, output string) string {
	t.Helper()
	first := strings.SplitN(output, "\n", 2)[0]
	m := regexp.MustCompile(`^batch ([0-9a-f-]{36}) (\w+)$`).FindStringSubmatch(first)
	require.NotNil(t, m, "text stdout first line must be `batch <root> <state>`: %q", first)
	return m[1]
}

func mustGoldenJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return string(b)
}

// TestBatchCLIRunGoldenTextJSONBytes pins the exact raw stdout bytes of
// `rush batch run` (RC-G4 /bytes): run_completed.json is the first golden
// compare; text goldens are asserted against exact expected bytes BEFORE id
// normalization (normalizeBatchRunGoldenTextBytes), so the first failing
// assertion of any text mutation is the exact byte diff. The /bytes mutation
// "read exports instead of cursor" is UNVERIFIED here (no cursor oracle) —
// see the assertBatchGolden comment. Summary and
// output inside the goldens are EXACT pinned production values (no @S/@O
// masking); placeholders exist only for ids and the three volatile metadata
// members.
func TestBatchCLIRunGoldenTextJSONBytes(t *testing.T) {
	if os.Getenv(batchCLIHelperEnv) == "1" {
		executeBatchCLIHelper()
		return
	}
	dir := t.TempDir()
	_, failedSpec := batchGoldenRunSpecs(t, dir)

	// Completed batch: silent leaf then loud leaf; pinned: empty code, output_status available incl. the zero-byte read (#277 FIX-CLI-OUT).
	structured := runBatchCLIRunSubprocess(t, dir, true)
	require.Empty(t, structured.Error, structured.Output)
	var result batchRunResult
	require.NoError(t, json.Unmarshal([]byte(strings.SplitN(structured.Output, "\n", 2)[0]), &result), structured.Output)
	require.Equal(t, "completed", result.State)
	require.Len(t, result.Leaves, 2)
	for _, leaf := range result.Leaves {
		require.Equal(t, "completed", leaf.State, leaf.NodeID)
		require.Empty(t, leaf.Code, leaf.NodeID)
		require.Equal(t, "available", leaf.OutputStatus, leaf.NodeID)
	}
	require.Empty(t, result.Leaves[0].Output, "the silent leaf's zero-byte read stays empty")
	require.Contains(t, result.Leaves[1].Output, "cliready", "the loud leaf carries its stdout bytes")
	assertBatchGolden(t, "run_completed.json", normalizeBatchGoldenJSONBytes(t, []byte(structured.Output), batchGoldenLeafExpectations("completed"), result.RootID, result.OwnerSessionID, "", ""))

	text := runBatchCLIRunSubprocess(t, dir, false)
	require.Empty(t, text.Error, "the completed text run must report no helper-envelope error")
	assertBatchGolden(t, "run_completed.txt", normalizeBatchRunGoldenTextBytes(t, []byte(text.Output), batchGoldenRunTextExpectations("completed"), batchTextRootID(t, text.Output)))

	// Failed batch: exit-7 leaf then the sequential stop-skip. The helper
	// envelope always exits 0; the real exit status is pinned in
	// TestBatchCLIProductionExitCodeFailedRoot. Failed leaf: code exit_7
	// (batchexec/argv.go:88-91), captured stdout available, details content =
	// captured output + "\nExit code 7" — the embedded newline preceding
	// `Exit code 7` is pinned exactly in run_failed.json/.txt; the skipped
	// entry is a LEAF, never a root (CauseStopOnFail children).
	writeBatchCLISpec(t, dir, failedSpec)
	failedRun := runBatchCLIRunSubprocess(t, dir, true)
	require.True(t, failedRun.RunIncompleteErr, "a failed batch run must surface the run-incomplete error type")
	require.Equal(t, "run did not complete cleanly (batch): root state failed", failedRun.Error)
	var failedResult batchRunResult
	require.NoError(t, json.Unmarshal([]byte(strings.SplitN(failedRun.Output, "\n", 2)[0]), &failedResult), failedRun.Output)
	require.Equal(t, "failed", failedResult.State)
	require.Len(t, failedResult.Leaves, 2)
	require.Equal(t, "failed", failedResult.Leaves[0].State)
	require.Equal(t, "exit_7", failedResult.Leaves[0].Code)
	require.Equal(t, "available", failedResult.Leaves[0].OutputStatus)
	require.Contains(t, failedResult.Leaves[0].Output, "FAILURE")
	var failedDetails struct {
		Content string `json:"content"`
	}
	require.NoError(t, json.Unmarshal(failedResult.Leaves[0].Details, &failedDetails), "failed leaf details must parse")
	require.Equal(t, failedResult.Leaves[0].Output+"\nExit code 7", failedDetails.Content)
	require.Equal(t, batchRunLeafResult{NodeID: failedResult.RootID + ".2", State: "skipped", OutputStatus: "not_started"}, failedResult.Leaves[1])
	failedJSONLine := strings.SplitN(failedRun.Output, "\n", 2)[0] + "\n"
	assertBatchGolden(t, "run_failed.json", normalizeBatchGoldenJSONBytes(t, []byte(failedJSONLine), batchGoldenLeafExpectations("failed"), failedResult.RootID, failedResult.OwnerSessionID, "", ""))

	failedText := runBatchCLIRunSubprocess(t, dir, false)
	require.True(t, failedText.RunIncompleteErr, "the failed text run must surface the run-incomplete error type")
	// The failed text expectation struct pins the embedded newline inside the
	// failed leaf's summary ("FAILURE\r\n" + "\n" + "Exit code 7") and the
	// not_started suffix on the skipped leaf; the exact-byte compare below is
	// the first mismatch oracle — no substring-only assertion remains.
	// The helper appends the run-incomplete error line after the stdout bytes:
	// pin that line exactly and compare the stdout part on its own.
	const failedTextErrorLine = "Error: run did not complete cleanly (batch): root state failed\n"
	require.True(t, strings.HasSuffix(failedText.Output, failedTextErrorLine), "the failed text run must end with the run-incomplete error line: %q", failedText.Output)
	failedTextStdout := strings.TrimSuffix(failedText.Output, failedTextErrorLine)
	assertBatchGolden(t, "run_failed.txt", normalizeBatchRunGoldenTextBytes(t, []byte(failedTextStdout), batchGoldenRunTextExpectations("failed"), batchTextRootID(t, failedTextStdout)))
}

// TestBatchCLIProductionExitCodeFailedRoot pins the production CLI exit
// mapping for a FAILED batch ROOT through a real process exit (RC-G4 /exit,
// R14_BATCH_CLI_EXEC dispatched from TestMain): the subprocess runs the actual
// cli.Execute (execute.go:130-147), which maps the batch run-incomplete error
// — not a token command and not a run.StopError — to exit code 1 via
// journal.ExitWithAudit (journal.go:233-245). A startup/config/parse failure
// (also exit 1) fails EARLIER, at the first-line JSON unmarshal or the state
// assertions, before the exit-code check; the first failing assertion for the
// /exit mapping itself is require.Equal(t, 1, ...) below. VERIFIED-BY-READING
// those call sites; UNVERIFIED at runtime. A SKIPPED ROOT exit is intentionally
// UNPINNED: StateSkipped arises only from CauseStopOnFail (engine.go
// causeState) — a leaf, never the root — and `rush batch run` always reserves
// a fresh pending root in-process, so no CLI-reachable scenario constructs
// one; the failed root's skipped sibling leaf in the run_failed goldens is
// deliberately NOT a skipped root.
func TestBatchCLIProductionExitCodeFailedRoot(t *testing.T) {
	if os.Getenv(batchCLIExecEnv) == "1" {
		return // dispatched in TestMain before any test runs
	}
	dir := t.TempDir()
	_, failedSpec := batchGoldenRunSpecs(t, dir)
	writeBatchCLISpec(t, dir, failedSpec)
	encoded, err := json.Marshal([]string{
		"--data-dir", dir, "--cwd", batchCLIWorkspace(dir),
		"batch", "run", "--json", "-f", dir + string(os.PathSeparator) + "spec.json",
	})
	require.NoError(t, err)
	exe, err := os.Executable()
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cmd := platform.Command(ctx, exe, "-test.run=^TestBatchCLIProductionExitCodeFailedRoot$")
	cmd.Env = append(os.Environ(), batchCLIExecEnv+"=1", "R14_BATCH_CLI_ARGS="+string(encoded),
		"RUSH_GLOBAL_DATA="+t.TempDir(), "RUSH_GLOBAL_CONFIG="+t.TempDir())
	// exec.Cmd.Output panics/errs when Stdout is pre-assigned; capture both
	// streams with Run instead.
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	runErr := cmd.Run()
	require.Error(t, runErr, "a failed batch root must end the process via ExitWithAudit (stderr: %s)", stderr.String())
	first := strings.SplitN(strings.TrimSpace(stdout.String()), "\n", 2)[0]
	var result batchRunResult
	require.NoError(t, json.Unmarshal([]byte(first), &result), "production stdout first line must be the batchRunResult JSON: %q (stderr: %s)", first, stderr.String())
	require.Equal(t, "failed", result.State)
	require.Len(t, result.Leaves, 2)
	require.Equal(t, "failed", result.Leaves[0].State, "the failed leaf outcome, not a skipped leaf or root")
	require.Contains(t, result.Leaves[0].Output, "FAILURE", "the failed leaf's captured stdout")
	var exitErr *exec.ExitError
	require.ErrorAs(t, runErr, &exitErr, "stderr: %s", stderr.String())
	require.Equal(t, 1, exitErr.ExitCode(), "production CLI exit mapping: a failed batch root exits 1")
}

// TestBatchCLIShowExactShapeTextAndJSON pins the exact `rush batch show` bytes
// (RC-G4 shape): text header + depth-indented node lines and the JSON tree
// field order for the flat two-leaf tree. /shape first failing assertion: the
// show.json byte equality inside assertBatchGolden (before show.txt).
// VERIFIED-BY-READING the encoder call sites; UNVERIFIED at runtime.
func TestBatchCLIShowExactShapeTextAndJSON(t *testing.T) {
	if os.Getenv(batchCLIHelperEnv) == "1" {
		executeBatchCLIHelper()
		return
	}
	dir := t.TempDir()
	completedSpec, _ := batchGoldenRunSpecs(t, dir)
	writeBatchCLISpec(t, dir, completedSpec)
	run := runBatchCLIRunSubprocess(t, dir, true)
	require.Empty(t, run.Error, run.Output)
	var result batchRunResult
	require.NoError(t, json.Unmarshal([]byte(strings.SplitN(run.Output, "\n", 2)[0]), &result), run.Output)
	root := result.RootID

	showJSON := runBatchCLIRunSubprocessArgs(t, dir, []string{"batch", "show", "--json", root})
	require.Empty(t, showJSON.Error, showJSON.Output)
	var tree batchShowTree
	require.NoError(t, json.Unmarshal([]byte(strings.SplitN(showJSON.Output, "\n", 2)[0]), &tree), showJSON.Output)
	require.True(t, tree.Complete)
	require.Len(t, tree.Nodes, 3, "the flat two-item spec yields exactly root + two task leaves")
	assertBatchGolden(t, "show.json", normalizeBatchGoldenJSONBytes(t, []byte(showJSON.Output), nil, root, tree.OwnerSessionID, tree.HostID, tree.Incarnation))

	showText := runBatchCLIRunSubprocessArgs(t, dir, []string{"batch", "show", root})
	require.Empty(t, showText.Error, showText.Output)
	assertBatchGolden(t, "show.txt", normalizeBatchShowGoldenTextBytes(t, []byte(showText.Output), root, tree.OwnerSessionID, tree.HostID, tree.Incarnation))
}

// batchCLINormalizeUUIDs replaces every uuid-like token so two unattended
// subprocess runs compare byte-for-byte after id normalization.
var batchCLIUUIDPattern = regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`)

// TestBatchCLIRunDefaultTreeResumableSpecStaysUnattended: the DEFAULT tree
// (no --questions flag) submits a resumable:true spec unattended — output
// bytes identical to a non-resumable run, and zero durable profile or
// resume-root rows in the data directory.
func TestBatchCLIRunDefaultTreeResumableSpecStaysUnattended(t *testing.T) {
	dir := t.TempDir()
	writeBatchCLISpec(t, dir, batchRunCommandForOutput("UNATTENDED-BASELINE"))
	resumable, err := json.Marshal(map[string]any{
		"mode": "parallel", "resumable": true,
		"items": []any{map[string]any{"tool": "run_command", "input": batchRunOKLeafInputE2E()}},
	})
	require.NoError(t, err)
	specPath := dir + string(os.PathSeparator) + "resumable.json"
	require.NoError(t, os.WriteFile(specPath, resumable, 0o600))
	run := runBatchCLIRunSubprocessArgs(t, dir, []string{"batch", "run", "-f", specPath})
	require.Empty(t, run.Error, run.Output)
	require.Contains(t, run.Output, "UNATTENDED-BASELINE")
	require.Contains(t, run.Output, "completed")

	plainDir := t.TempDir()
	writeBatchCLISpec(t, plainDir, batchRunCommandForOutput("UNATTENDED-BASELINE"))
	plain := runBatchCLIRunSubprocessArgs(t, plainDir, []string{"batch", "run", "-f", plainDir + string(os.PathSeparator) + "spec.json"})
	require.Empty(t, plain.Error, plain.Output)
	require.Equal(t, batchCLIUUIDPattern.ReplaceAllString(plain.Output, "UUID"),
		batchCLIUUIDPattern.ReplaceAllString(run.Output, "UUID"), "today's unattended output bytes are unchanged")

	for _, dataDir := range []string{dir, plainDir} {
		conn, err := db.Connect(context.Background(), dataDir)
		require.NoError(t, err)
		var n int
		require.NoError(t, conn.QueryRowContext(context.Background(), `SELECT count(*) FROM batch_local_question_profiles`).Scan(&n))
		require.Zero(t, n, "unattended submit writes no durable profile")
		require.NoError(t, conn.QueryRowContext(context.Background(), `SELECT count(*) FROM batch_resume_roots`).Scan(&n))
		require.Zero(t, n)
		require.NoError(t, db.ReleaseConn(conn))
	}
}

func batchRunOKLeafInputE2E() map[string]any {
	if runtime.GOOS == "windows" {
		return map[string]any{"program": "cmd", "args": []string{"/c", "echo", "UNATTENDED-BASELINE"}}
	}
	return map[string]any{"program": "sh", "args": []string{"-c", "printf UNATTENDED-BASELINE"}}
}
