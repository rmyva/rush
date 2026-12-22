package queuecmd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/app/appbatch"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

// runBatchRunCobra executes the real `rush batch run` Cobra command against
// the fixture's data directory. The leaves are run_command echoes, so the
// batch settles completed with no model provider round-trip.
func runBatchRunCobra(t *testing.T, dataDir string, args []string, stdin string) error {
	t.Helper()
	cmd := NewBatchCmd()
	runCmd, _, findErr := cmd.Find([]string{"run"})
	require.NoError(t, findErr)
	ensureRootFlagStandIns(runCmd, dataDir)
	full := append([]string{"run"}, args...)
	cmd.SetArgs(full)
	if stdin != "" {
		cmd.SetIn(strings.NewReader(stdin))
	}
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	return cmd.Execute()
}

// batchRunOKLeafInput is a cross-platform run_command echo input.
func batchRunOKLeafInput() map[string]any {
	if runtime.GOOS == "windows" {
		return map[string]any{"program": "cmd", "args": []string{"/c", "echo", "ok"}}
	}
	return map[string]any{"program": "sh", "args": []string{"-c", "printf ok"}}
}

// TestBatchRunCommandExecutesLogicSpecThroughCobra drives the real
// `rush batch run` command (I1): a P1 needs/if spec is parsed, admitted and
// executed through actual Cobra execution for every encoding and input
// form (JSON file, Ktav file, JSON stdin, Ktav stdin).
func TestBatchRunCommandExecutesLogicSpecThroughCobra(t *testing.T) {
	// No fixture App: `batch run` opens its own, and a process holds one MCP
	// owner. The project config is written to disk (a stub openai-compat
	// provider and selected models) so the command builds a coordinator on
	// any machine instead of relying on a developer's provider cache.
	tmp := isolateConfigEnvForTests(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	t.Cleanup(srv.Close)
	project := filepath.Join(tmp, "project")
	require.NoError(t, os.MkdirAll(project, 0o755))
	cfg := fmt.Sprintf(`{"options":{"disable_default_providers":true},"providers":{"local":{"id":"local","name":"Local","type":"openai-compat","base_url":%q,"api_key":"test-only","discover_models":false,"models":[{"id":"probe","name":"Probe","context_window":200000,"default_max_tokens":1000}]}},"models":{"smart":{"provider":"local","model":"probe"},"fast":{"provider":"local","model":"probe"}}}`, srv.URL)
	require.NoError(t, os.WriteFile(filepath.Join(project, "rush.json"), []byte(cfg), 0o600))
	t.Chdir(project)
	dataDir := filepath.Join(tmp, "run-data")
	require.NoError(t, os.MkdirAll(dataDir, 0o755))
	okInput := batchRunOKLeafInput()
	buildSpec := func() map[string]any {
		return map[string]any{
			"mode": "parallel",
			"items": []map[string]any{
				{"id": "guide", "tool": "run_command", "input": okInput},
				{"id": "readme", "tool": "run_command", "input": okInput},
				{"id": "join", "needs": []string{"guide", "readme"}, "tool": "run_command", "input": okInput},
			},
		}
	}
	raw, err := json.Marshal(buildSpec())
	require.NoError(t, err)
	jsonSpec := string(raw)
	// Ktav spelling of the same definition: `if::` is the raw-string form.
	program := okInput["program"].(string)
	argsToken := ktavArgs(okInput)
	leaf := "{ id: %s, tool: run_command, input: { program: " + program + ", args: [" + argsToken + "] } }"
	ktavSpec := "mode: parallel\nitems: [\n" +
		"    " + fmt.Sprintf(leaf, "guide") + "\n" +
		"    " + fmt.Sprintf(leaf, "readme") + "\n" +
		"    { id: join, needs: [guide, readme], if:: success(), tool: run_command, input: { program: " + program + ", args: [" + argsToken + "] } }\n" +
		"]\n"
	writeSpec := func(t *testing.T, name, body string) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), name)
		require.NoError(t, os.WriteFile(path, []byte(body), 0o600))
		return path
	}
	for _, tc := range []struct {
		name  string
		args  []string
		stdin string
	}{
		{"json file", []string{"--spec", writeSpec(t, "spec.json", jsonSpec)}, ""},
		{"json stdin", []string{"--spec", "-"}, jsonSpec},
		{"ktav file", []string{"--spec", writeSpec(t, "spec.ktav", ktavSpec)}, ""},
		{"ktav stdin", []string{"--spec", "-"}, ktavSpec},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, runBatchRunCobra(t, dataDir, tc.args, tc.stdin))
		})
	}
}

// ktavArgs renders the args array of a run_command input in Ktav form. Ktav
// has no quoting: an inline array item is its raw trimmed text, so a quote
// character would become part of the argument.
func ktavArgs(input map[string]any) string {
	args, _ := input["args"].([]string)
	return strings.Join(args, ", ")
}

// ---- LOCAL-Q C3c durable `batch run` (Q lane). Everything below drives
// NewBatchRunCmdWithQuestions (replaceable capability port) or the default
// tree.

// c3cSetupBatchProject isolates config/env, writes the stub openai-compat
// provider and returns the project data directory for one batch run test.
func c3cSetupBatchProject(t *testing.T) string {
	t.Helper()
	tmp := isolateConfigEnvForTests(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	t.Cleanup(srv.Close)
	project := filepath.Join(tmp, "project")
	require.NoError(t, os.MkdirAll(project, 0o755))
	cfg := fmt.Sprintf(`{"options":{"disable_default_providers":true},"providers":{"local":{"id":"local","name":"Local","type":"openai-compat","base_url":%q,"api_key":"test-only","discover_models":false,"models":[{"id":"probe","name":"Probe","context_window":200000,"default_max_tokens":1000}]}},"models":{"smart":{"provider":"local","model":"probe"},"fast":{"provider":"local","model":"probe"}}}`, srv.URL)
	require.NoError(t, os.WriteFile(filepath.Join(project, "rush.json"), []byte(cfg), 0o600))
	t.Chdir(project)
	dataDir := filepath.Join(tmp, "data")
	require.NoError(t, os.MkdirAll(dataDir, 0o755))
	return dataDir
}

// runBatchRunFixture executes the fixture command with its --questions flag.
func runBatchRunFixture(t *testing.T, dataDir string, fixture *batchQuestionsFixtureResult, args []string, stdin string) (string, error) {
	t.Helper()
	cmd := NewBatchRunCmdWithQuestions(fixture)
	ensureRootFlagStandIns(cmd, dataDir)
	cmd.SetArgs(args)
	if stdin != "" {
		cmd.SetIn(strings.NewReader(stdin))
	}
	var out, errBuf bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errBuf)
	err := cmd.Execute()
	return out.String(), err
}

// runBatchRunBare executes batchRun through a bare command that carries the
// --questions flag but no fixture context (the durable-without-fixture
// control).
func runBatchRunBare(t *testing.T, dataDir string, args []string, stdin string) (string, error) {
	t.Helper()
	cmd := &cobra.Command{Use: "run", Args: cobra.NoArgs, RunE: batchRun}
	cmd.Flags().StringP("spec", "f", "-", "")
	cmd.Flags().String("questions", "", "")
	cmd.Flags().Bool("json", false, "")
	ensureRootFlagStandIns(cmd, dataDir)
	cmd.SetArgs(args)
	if stdin != "" {
		cmd.SetIn(strings.NewReader(stdin))
	}
	var out, errBuf bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errBuf)
	err := cmd.Execute()
	return out.String(), err
}

// runBatchRunDefaultTree captures the default-tree run output bytes.
func runBatchRunDefaultTree(t *testing.T, dataDir string, args []string, stdin string) (string, error) {
	t.Helper()
	cmd := NewBatchCmd()
	runCmd, _, findErr := cmd.Find([]string{"run"})
	require.NoError(t, findErr)
	ensureRootFlagStandIns(runCmd, dataDir)
	full := append([]string{"run"}, args...)
	cmd.SetArgs(full)
	if stdin != "" {
		cmd.SetIn(strings.NewReader(stdin))
	}
	var out, errBuf bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errBuf)
	err := cmd.Execute()
	return out.String(), err
}

// c3cCaps is the capable DurableBatchCapabilities implementation of the
// fixture tests: the real data-dir store, a non-refusing writer list, a no-op
// park port and a no-op consume port. Each field turns exactly one gate
// refusing.
type c3cCaps struct {
	dataDir   string
	conn      *sql.DB
	storeRef  *appbatch.CapabilityRefusal
	writerRef *appbatch.CapabilityRefusal
	parkRef   *appbatch.CapabilityRefusal
	bindRef   *appbatch.CapabilityRefusal
	noPark    bool
	noConsume bool
}

// Close releases the cached durable-store handle so temp dirs clean up.
func (c *c3cCaps) Close() {
	if c.conn != nil {
		_ = db.ReleaseConn(c.conn)
		c.conn = nil
	}
}

func (c *c3cCaps) DurableStore(ctx context.Context) (*sql.DB, *appbatch.CapabilityRefusal) {
	if c.storeRef != nil {
		return nil, c.storeRef
	}
	if c.conn != nil {
		return c.conn, nil
	}
	conn, err := db.Connect(ctx, c.dataDir)
	if err != nil {
		return nil, &appbatch.CapabilityRefusal{Reason: appbatch.CapsReasonStoreNotPersistent, Cause: err}
	}
	c.conn = conn
	return conn, nil
}

func (c *c3cCaps) CompatibleWriters(context.Context) ([]string, *appbatch.CapabilityRefusal) {
	if c.writerRef != nil {
		return nil, c.writerRef
	}
	return []string{"c3c-test-writer"}, nil
}

func (c *c3cCaps) ParkRestore(context.Context) (appbatch.DurableParkRestore, *appbatch.CapabilityRefusal) {
	if c.parkRef != nil {
		return appbatch.DurableParkRestore{}, c.parkRef
	}
	rest := appbatch.DurableParkRestore{
		Park: childagent.ParkPortFunc(func(context.Context, jobbatch.Event) error { return nil }),
		Consume: func(context.Context, *sql.DB, resume.QuestionRef, string, int64) (resume.ConsumeResult, error) {
			return resume.ConsumeResult{}, nil
		},
	}
	if c.noPark {
		rest.Park = nil
	}
	if c.noConsume {
		rest.Consume = nil
	}
	return rest, nil
}

func (c *c3cCaps) LeafBindings(context.Context, jobbatch.Spec) *appbatch.CapabilityRefusal {
	return c.bindRef
}

func c3cEchoItems() []map[string]any {
	return []map[string]any{{"id": "echo", "tool": "run_command", "input": batchRunOKLeafInput()}}
}

func c3cEchoSpecJSON() string {
	raw, err := json.Marshal(map[string]any{"mode": "parallel", "items": c3cEchoItems()})
	if err != nil {
		panic(err)
	}
	return string(raw)
}

func c3cEchoSpecResumable(resumable bool) string {
	raw, err := json.Marshal(map[string]any{"mode": "parallel", "resumable": resumable, "items": c3cEchoItems()})
	if err != nil {
		panic(err)
	}
	return string(raw)
}

func c3cEchoSpecKtav() string {
	input := batchRunOKLeafInput()
	program, _ := input["program"].(string)
	return "mode: parallel\nitems: [\n  { id: echo, tool: run_command, input: { program: " + program + ", args: [" + ktavArgs(input) + "] } }\n]\n"
}

// c3cScopeKey recomputes the durable scope key with the same rules the
// appbatch scope derivation applies to the data directory.
func c3cScopeKey(t *testing.T, dataDir string) string {
	t.Helper()
	abs, err := filepath.Abs(dataDir)
	require.NoError(t, err)
	canonical := filepath.Clean(abs)
	if resolved, linkErr := filepath.EvalSymlinks(canonical); linkErr == nil {
		canonical = filepath.Clean(resolved)
	}
	sum := sha256.Sum256([]byte(canonical))
	return hex.EncodeToString(sum[:16])
}

// c3cCountRows counts rows of one table over a second db.Connect.
func c3cCountRows(t *testing.T, dataDir, table string) int {
	t.Helper()
	conn, err := db.Connect(context.Background(), dataDir)
	require.NoError(t, err)
	defer func() { _ = db.ReleaseConn(conn) }()
	var n int
	require.NoError(t, conn.QueryRowContext(context.Background(), "SELECT count(*) FROM "+table).Scan(&n))
	return n
}

// c3cRefusal asserts one typed durable refusal end to end.
func c3cRefusal(t *testing.T, dataDir string, fixture *batchQuestionsFixtureResult, out string, err error, reason string) {
	t.Helper()
	var qe *batchQuestionsError
	require.ErrorAs(t, err, &qe, "out: %q", out)
	require.Equal(t, 8, qe.ExitCode())
	require.Equal(t, "unavailable: "+reason, qe.Error())
	require.Equal(t, reason, fixture.RefusalReason)
	require.Empty(t, fixture.RootID)
	require.Empty(t, out, "no root id printed on refusal")
	require.Zero(t, c3cCountRows(t, dataDir, "batch_nodes"), "refusal writes nothing")
	require.Zero(t, c3cCountRows(t, dataDir, "batch_local_question_profiles"), "refusal writes nothing")
}

// TestBatchRunFixtureDurableSubmitsStampedRoot: a durable request through the
// fixture command submits a stamped root; the profile row (OS-identity
// principal, data-dir scope key, v1), the resumable root mode and exactly one
// echo-leaf start are all real on a second db.Connect.
func TestBatchRunFixtureDurableSubmitsStampedRoot(t *testing.T) {
	dataDir := c3cSetupBatchProject(t)
	ctx := context.Background()
	caps := &c3cCaps{dataDir: dataDir}
	t.Cleanup(caps.Close)
	fixture := &batchQuestionsFixtureResult{Capabilities: caps}
	out, err := runBatchRunFixture(t, dataDir, fixture, []string{"--questions", "durable", "--spec", "-"}, c3cEchoSpecJSON())
	require.NoError(t, err, out)
	require.NotEmpty(t, fixture.RootID)
	require.Empty(t, fixture.RefusalReason)
	require.True(t, fixture.DurableRequested)
	require.Contains(t, out, fixture.RootID)
	require.Contains(t, out, "completed")

	ktavFixture := &batchQuestionsFixtureResult{Capabilities: caps}
	out, err = runBatchRunFixture(t, dataDir, ktavFixture, []string{"--questions", "durable", "--spec", "-"}, c3cEchoSpecKtav())
	require.NoError(t, err, out)
	require.NotEmpty(t, ktavFixture.RootID)
	require.NotEqual(t, fixture.RootID, ktavFixture.RootID)

	conn, err := db.Connect(ctx, dataDir)
	require.NoError(t, err)
	defer func() { _ = db.ReleaseConn(conn) }()
	queries := db.New(conn)
	principal, err := appbatch.LocalOperatorPrincipalChecked()
	require.NoError(t, err)
	require.Equal(t, "human", principal.Kind)
	scopeKey := c3cScopeKey(t, dataDir)
	for _, rootID := range []string{fixture.RootID, ktavFixture.RootID} {
		prof, err := queries.BatchLocalQuestionProfileByRootID(ctx, rootID)
		require.NoError(t, err)
		require.Equal(t, "human", prof.PrincipalKind, "principal is the OS identity, not a session")
		require.Equal(t, principal.ID, prof.PrincipalID)
		require.Equal(t, jobbatch.StampProfileVersionV1, prof.ProfileVersion)
		require.Equal(t, jobbatch.StampEndpointInvokingProcess, prof.EndpointKind)
		require.Equal(t, scopeKey, prof.ScopeKey, "scope key is the hash of the same data dir")
		mode, err := queries.BatchResumeRootByRootID(ctx, rootID)
		require.NoError(t, err)
		require.Equal(t, "resumable", mode.Mode)
		var tasks, started int
		require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_nodes WHERE root_id=? AND kind='task'`, rootID).Scan(&tasks))
		require.Equal(t, 1, tasks, "exactly one echo leaf row")
		require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM batch_nodes WHERE root_id=? AND kind='task' AND state='completed' AND attempts>=1`, rootID).Scan(&started))
		require.Equal(t, 1, started, "the echo leaf physically started exactly once")
	}
}

// TestBatchRunFixtureDurableRefusals: each independently refused capability
// yields the typed exit-8 "unavailable: <reason>" command error, records the
// reason in the fixture and writes nothing.
func TestBatchRunFixtureDurableRefusals(t *testing.T) {
	dataDirBase := c3cSetupBatchProject(t)
	spec := c3cEchoSpecJSON()
	refusal := func(reason string) *appbatch.CapabilityRefusal {
		return &appbatch.CapabilityRefusal{Reason: reason}
	}
	cases := []struct {
		name   string
		reason string
		caps   func(dataDir string) *c3cCaps
	}{
		{"store refuses", appbatch.CapsReasonStoreNotPersistent, func(dir string) *c3cCaps {
			return &c3cCaps{dataDir: dir, storeRef: refusal(appbatch.CapsReasonStoreNotPersistent)}
		}},
		{"writers refuse", appbatch.CapsReasonWritersIncompatible, func(dir string) *c3cCaps {
			return &c3cCaps{dataDir: dir, writerRef: refusal(appbatch.CapsReasonWritersIncompatible)}
		}},
		{"park refuses", appbatch.CapsReasonParkUnavailable, func(dir string) *c3cCaps {
			return &c3cCaps{dataDir: dir, parkRef: refusal(appbatch.CapsReasonParkUnavailable)}
		}},
		{"park nil", appbatch.CapsReasonParkUnavailable, func(dir string) *c3cCaps {
			return &c3cCaps{dataDir: dir, noPark: true}
		}},
		{"consume nil", appbatch.CapsReasonRestoreUnavailable, func(dir string) *c3cCaps {
			return &c3cCaps{dataDir: dir, noConsume: true}
		}},
		{"bindings refuse", appbatch.CapsReasonBindingsUnavailable, func(dir string) *c3cCaps {
			return &c3cCaps{dataDir: dir, bindRef: refusal(appbatch.CapsReasonBindingsUnavailable)}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dataDir := filepath.Join(dataDirBase, "refusal-"+strings.ReplaceAll(tc.name, " ", "-"))
			caps := tc.caps(dataDir)
			t.Cleanup(caps.Close)
			fixture := &batchQuestionsFixtureResult{Capabilities: caps}
			out, err := runBatchRunFixture(t, dataDir, fixture, []string{"--questions", "durable", "--spec", "-"}, spec)
			c3cRefusal(t, dataDir, fixture, out, err, tc.reason)
		})
	}
}

// TestBatchRunDurableUsesTheAppCapabilities: without a replaced port a durable
// request is submitted by the App's own. Fails if batchRun stops attaching the
// park-resume profile (the run would refuse with park_unavailable).
func TestBatchRunDurableUsesTheAppCapabilities(t *testing.T) {
	dataDir := c3cSetupBatchProject(t)
	fixture := &batchQuestionsFixtureResult{}
	out, err := runBatchRunFixture(t, dataDir, fixture, []string{"--questions", "durable", "--spec", "-"}, c3cEchoSpecJSON())
	require.NoError(t, err, out)
	require.NotEmpty(t, fixture.RootID)
	require.Equal(t, 1, c3cCountRows(t, dataDir, "batch_local_question_profiles"))
}

// TestBatchRunDurableRefusesWithoutIdentityBeforeTheStore: exit 8 and nothing
// on disk. Fails if batchRun opens the App before building the profile. Not
// parallel: it swaps a package seam.
func TestBatchRunDurableRefusesWithoutIdentityBeforeTheStore(t *testing.T) {
	dataDirBase := c3cSetupBatchProject(t)
	prev := batchParkResumeProfile
	batchParkResumeProfile = func() (appbatch.ParkResumeInstall, error) {
		return appbatch.ParkResumeInstall{}, &appbatch.CapabilityRefusal{Reason: appbatch.CapsReasonIdentityUnavailable}
	}
	t.Cleanup(func() { batchParkResumeProfile = prev })
	dataDir := filepath.Join(dataDirBase, "no-identity")
	out, err := runBatchRunDefaultTree(t, dataDir, []string{"--spec", "-"}, c3cEchoSpecResumable(true))
	var qe *batchQuestionsError
	require.ErrorAs(t, err, &qe, "out: %q", out)
	require.Equal(t, 8, qe.ExitCode())
	require.Equal(t, "unavailable: identity_unavailable", qe.Error())
	require.NoDirExists(t, dataDir)
}

// TestBatchRunFixtureDurableRequestsAndContradiction: a true resumable
// declaration alone requests durable; a false declaration with
// --questions=durable keeps the existing exit-2 refusal; a durable request
// without a test context is durable too.
func TestBatchRunFixtureDurableRequestsAndContradiction(t *testing.T) {
	dataDirBase := c3cSetupBatchProject(t)

	declDir := filepath.Join(dataDirBase, "decl")
	declCaps := &c3cCaps{dataDir: declDir}
	t.Cleanup(declCaps.Close)
	declFixture := &batchQuestionsFixtureResult{Capabilities: declCaps}
	out, err := runBatchRunFixture(t, declDir, declFixture, []string{"--spec", "-"}, c3cEchoSpecResumable(true))
	require.NoError(t, err, out)
	require.True(t, declFixture.DurableRequested)
	require.NotEmpty(t, declFixture.RootID)

	contraDir := filepath.Join(dataDirBase, "contra")
	_, err = runBatchRunFixture(t, contraDir, &batchQuestionsFixtureResult{Capabilities: &c3cCaps{dataDir: contraDir}}, []string{"--questions", "durable", "--spec", "-"}, c3cEchoSpecResumable(false))
	var qe *batchQuestionsError
	require.ErrorAs(t, err, &qe)
	require.Equal(t, 2, qe.ExitCode())
	require.Equal(t, "invalid_spec: resumable conflicts with --questions=durable", qe.Error())
	require.Zero(t, c3cCountRows(t, contraDir, "batch_local_question_profiles"))

	// No test context: the same durable submit.
	nilCtxDir := filepath.Join(dataDirBase, "nilctx")
	out, err = runBatchRunBare(t, nilCtxDir, []string{"--questions", "durable", "--spec", "-"}, c3cEchoSpecResumable(true))
	require.NoError(t, err, out)
	require.Contains(t, out, "completed")
	require.Equal(t, 1, c3cCountRows(t, nilCtxDir, "batch_local_question_profiles"))
	require.Equal(t, 1, c3cCountRows(t, nilCtxDir, "batch_resume_roots"))
}

// c3cNormalizeUUIDs replaces every uuid-like token so two unattended runs of
// different specs compare byte-for-byte after id normalization.
var c3cUUIDPattern = regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`)

func c3cNormalizeUUIDs(s string) string { return c3cUUIDPattern.ReplaceAllString(s, "UUID") }

// TestBatchRunDefaultTreeResumableIsDurable: the DEFAULT tree submits a
// resumable:true spec durable; when nobody asks the output bytes match a
// non-resumable run, which stays unattended.
func TestBatchRunDefaultTreeResumableIsDurable(t *testing.T) {
	dataDirBase := c3cSetupBatchProject(t)
	resumableDir := filepath.Join(dataDirBase, "resumable")
	outResumable, err := runBatchRunDefaultTree(t, resumableDir, []string{"--spec", "-"}, c3cEchoSpecResumable(true))
	require.NoError(t, err, outResumable)
	privateDir := filepath.Join(dataDirBase, "private")
	outPrivate, err := runBatchRunDefaultTree(t, privateDir, []string{"--spec", "-"}, c3cEchoSpecJSON())
	require.NoError(t, err, outPrivate)
	require.Equal(t, c3cNormalizeUUIDs(outPrivate), c3cNormalizeUUIDs(outResumable), "a durable run that asks nothing prints the same bytes")
	require.Equal(t, 1, c3cCountRows(t, resumableDir, "batch_local_question_profiles"))
	require.Equal(t, 1, c3cCountRows(t, resumableDir, "batch_resume_roots"))
	require.Zero(t, c3cCountRows(t, privateDir, "batch_local_question_profiles"))

	// The fixture command without a durable request keeps the unattended
	// path too (no durable request, no refusal, no fixture records).
	plainFixture := &batchQuestionsFixtureResult{Capabilities: &c3cCaps{dataDir: dataDirBase}}
	out, err := runBatchRunFixture(t, filepath.Join(dataDirBase, "fixture-plain"), plainFixture, []string{"--spec", "-"}, c3cEchoSpecJSON())
	require.NoError(t, err, out)
	require.False(t, plainFixture.DurableRequested)
	require.Empty(t, plainFixture.RootID)
	require.Empty(t, plainFixture.RefusalReason)
	require.Zero(t, c3cCountRows(t, filepath.Join(dataDirBase, "fixture-plain"), "batch_local_question_profiles"))

	// The zero code of the generalized typed error keeps the exit-2 default.
	require.Equal(t, 2, (&batchQuestionsError{reason: "invalid_spec: x"}).ExitCode())
}

// TestBatchAddRouteRefusalMapping pins the owner-process `batch add` typed
// refusal mapping: principal/scope denials become exit-3 "denied: <reason>",
// every unavailable state becomes exit-8 "unavailable: <reason>", and any
// non-refusal error passes through byte-identical (including nil).
func TestBatchAddRouteRefusalMapping(t *testing.T) {
	cases := []struct {
		reason string
		code   int
		text   string
	}{
		{resume.AddRoutePrincipalMismatch, 3, "denied: principal_mismatch"},
		{resume.AddRouteScopeMismatch, 3, "denied: scope_mismatch"},
		{resume.AddRouteProfileMissing, 8, "unavailable: profile_missing"},
		{resume.AddRouteProfileUnsupported, 8, "unavailable: profile_unsupported"},
		{resume.AddRouteIdentityUnavailable, 8, "unavailable: identity_unavailable"},
		{resume.AddRouteStoreUnavailable, 8, "unavailable: store_unavailable"},
	}
	for _, tc := range cases {
		t.Run(tc.reason, func(t *testing.T) {
			mapped := mapBatchAddRouteRefusal(&resume.AddRouteRefusal{Reason: tc.reason})
			var qe *batchQuestionsError
			require.ErrorAs(t, mapped, &qe)
			require.Equal(t, tc.code, qe.ExitCode())
			require.Equal(t, tc.text, qe.Error())
		})
	}
	t.Run("unknown reason is unavailable", func(t *testing.T) {
		mapped := mapBatchAddRouteRefusal(&resume.AddRouteRefusal{Reason: "something_new"})
		var qe *batchQuestionsError
		require.ErrorAs(t, mapped, &qe)
		require.Equal(t, 8, qe.ExitCode())
		require.Equal(t, "unavailable: something_new", qe.Error())
	})
	t.Run("non-refusal passthrough", func(t *testing.T) {
		plain := fmt.Errorf("boom")
		require.Equal(t, plain, mapBatchAddRouteRefusal(plain), "non-refusal errors are returned unchanged")
		require.NoError(t, mapBatchAddRouteRefusal(nil))
		// A wrapped refusal (BatchAdd may wrap with %w) is still mapped.
		mapped := mapBatchAddRouteRefusal(fmt.Errorf("add failed: %w", &resume.AddRouteRefusal{Reason: resume.AddRoutePrincipalMismatch}))
		var qe *batchQuestionsError
		require.ErrorAs(t, mapped, &qe)
		require.Equal(t, 3, qe.ExitCode())
	})
}

// ---- LOCAL-Q-D `batch resume ROOT`

func TestBatchResumeAndAnswerRegisteredInDefaultTree(t *testing.T) {
	root := NewBatchCmd()
	names := make([]string, 0)
	for _, c := range root.Commands() {
		names = append(names, c.Name())
		require.NotEmpty(t, c.Short, c.Name())
		require.NotEmpty(t, c.Long, c.Name())
	}
	require.ElementsMatch(t, []string{"run", "show", "add", "stop", "validate", "answer", "resume"}, names)
	require.NotNil(t, queueChild(t, root, "run").Flags().Lookup("questions"))
}

func TestBatchResumeErrorMapping(t *testing.T) {
	cases := []struct {
		reason string
		code   int
		text   string
	}{
		{appbatch.CapsReasonParkUnavailable, 8, "unavailable: park_unavailable"},
		{appbatch.CapsReasonRestoreUnavailable, 8, "unavailable: restore_unavailable"},
		{appbatch.ResumeReasonPrincipalMismatch, 3, "denied: principal_mismatch"},
		{appbatch.ResumeReasonScopeMismatch, 3, "denied: scope_mismatch"},
		{appbatch.ResumeReasonStaleQuestion, 7, "conflict: stale_question"},
		{appbatch.ResumeReasonFinished, 1, "refused: finished"},
		{appbatch.ResumeReasonUnknownRoot, 1, "refused: unknown_root"},
		{appbatch.ResumeReasonHostSelf, 1, "refused: host_self"},
	}
	for _, tc := range cases {
		t.Run(tc.reason, func(t *testing.T) {
			mapped := batchResumeError(&appbatch.ResumeRefusal{Reason: tc.reason})
			var qe *batchQuestionsError
			require.ErrorAs(t, mapped, &qe)
			require.Equal(t, tc.code, qe.ExitCode())
			require.Equal(t, tc.text, qe.Error())
		})
	}
	plain := fmt.Errorf("boom")
	require.Equal(t, plain, batchResumeError(plain))
	require.NoError(t, batchResumeError(nil))
}

func TestBatchResumePausedOutputAndExit6(t *testing.T) {
	q := appbatch.LocalQuestion{
		RootID: "r1", NodeID: "r1.1", Token: "5", Sequence: "1", RouteRevision: "7",
		QuestionText: "which port?", Phase: "waiting_for_answer", Actionable: true,
	}
	res := appbatch.LocalResumeResult{
		Owner: "owner", Root: "r1", Outcome: appbatch.LocalResumePaused,
		State: jobbatch.StateRunning, Questions: []appbatch.LocalQuestion{q},
	}
	cmd := NewBatchResumeCmd(nil)
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	require.NoError(t, renderBatchResume(cmd, res))
	require.Contains(t, out.String(), "batch r1 running")
	require.Contains(t, out.String(), "node=r1.1 seq=1 token=5 status=actionable")
	require.Contains(t, out.String(), "which port?")
	require.Contains(t, out.String(), "answer with: rush batch answer r1 r1.1 --token 5 --sequence 1 --route-revision 7 --stdin")
	err := batchResumeOutcomeError(res)
	var qe *batchQuestionsError
	require.ErrorAs(t, err, &qe)
	require.Equal(t, 6, qe.ExitCode())
	require.Contains(t, qe.Error(), "awaits an answer")
	require.Contains(t, out.String(), "resume with: rush batch resume r1")
	answered := res
	answered.Questions, answered.Answered = nil, true
	require.ErrorAs(t, batchResumeOutcomeError(answered), &qe)
	require.Equal(t, 6, qe.ExitCode())
	require.Contains(t, qe.Error(), "answered and awaits resume")

	jsonCmd := NewBatchResumeCmd(nil)
	require.NoError(t, jsonCmd.Flags().Set("json", "true"))
	var jout bytes.Buffer
	jsonCmd.SetOut(&jout)
	jsonCmd.SetErr(&jout)
	require.NoError(t, renderBatchResume(jsonCmd, res))
	var got struct {
		RootID         string                   `json:"root_id"`
		OwnerSessionID string                   `json:"owner_session_id"`
		State          string                   `json:"state"`
		Leaves         []map[string]any         `json:"leaves"`
		Questions      []appbatch.LocalQuestion `json:"questions"`
	}
	require.NoError(t, json.Unmarshal(jout.Bytes(), &got))
	require.Equal(t, "r1", got.RootID)
	require.Equal(t, "owner", got.OwnerSessionID)
	require.Equal(t, "running", got.State)
	require.Empty(t, got.Leaves)
	require.Len(t, got.Questions, 1)
	require.Equal(t, "r1.1", got.Questions[0].NodeID)

	fin := appbatch.LocalResumeResult{
		Owner: "owner", Root: "r1", Outcome: appbatch.LocalResumeFinished,
		State:    jobbatch.StateCompleted,
		Nodes:    []db.BatchNode{{NodeID: "r1.1", Kind: "task", State: "completed", OutcomeCode: "ok", OutcomeSummary: "done"}},
		Outputs:  map[string]string{"r1.1": "out"},
		Statuses: map[string]string{"r1.1": appbatch.BatchOutputAvailable},
	}
	cmd = NewBatchResumeCmd(nil)
	require.NoError(t, cmd.Flags().Set("json", "true"))
	out.Reset()
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	require.NoError(t, renderBatchResume(cmd, fin))
	require.NotContains(t, out.String(), `"questions"`)
	require.Contains(t, out.String(), `"leaves":[{"node_id":"r1.1","state":"completed","code":"ok","summary":"done","output":"out","output_status":"available"}]`)
	require.NoError(t, batchResumeOutcomeError(fin))
}

func c3dRowCounts(t *testing.T, dataDir string) string {
	t.Helper()
	conn, err := db.Connect(context.Background(), dataDir)
	require.NoError(t, err)
	defer func() { _ = db.ReleaseConn(conn) }()
	var b strings.Builder
	for _, table := range []string{
		"batch_nodes", "batch_adoptions", "batch_questions", "batch_answers",
		"batch_local_question_profiles", "batch_resume_roots", "batch_resume_events",
	} {
		var n int
		require.NoError(t, conn.QueryRowContext(context.Background(), "SELECT count(*) FROM "+table).Scan(&n))
		fmt.Fprintf(&b, "%s=%d\n", table, n)
	}
	return b.String()
}

func runBatchResumeFixtureComm(t *testing.T, dataDir string, fixture *batchResumeFixtureResult, args []string) (string, error) {
	t.Helper()
	cmd := NewBatchResumeCmd(fixture)
	ensureRootFlagStandIns(cmd, dataDir)
	cmd.SetArgs(args)
	var out, errBuf bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errBuf)
	err := cmd.Execute()
	return out.String(), err
}

func TestBatchResumeRefusalsThroughCommandRealApp(t *testing.T) {
	parseRoot := func(t *testing.T, out string) string {
		t.Helper()
		fields := strings.Fields(out)
		require.GreaterOrEqual(t, len(fields), 2, out)
		return fields[1]
	}

	t.Run("park_unavailable", func(t *testing.T) {
		dataDir := c3cSetupBatchProject(t)
		out, err := runBatchRunDefaultTree(t, dataDir, []string{"--spec", "-"}, c3cEchoSpecJSON())
		require.NoError(t, err, out)
		root := parseRoot(t, out)
		before := c3dRowCounts(t, dataDir)
		resumeOut, err := runBatchResumeFixtureComm(t, dataDir,
			&batchResumeFixtureResult{Capabilities: appbatch.ProductionDurableCapabilities}, []string{root})
		var qe *batchQuestionsError
		require.ErrorAs(t, err, &qe, "out: %q", resumeOut)
		require.Equal(t, 8, qe.ExitCode())
		require.Equal(t, "unavailable: park_unavailable", qe.Error())
		require.Empty(t, resumeOut)
		require.Equal(t, before, c3dRowCounts(t, dataDir), "the refusal wrote nothing")
	})

	t.Run("unknown_root", func(t *testing.T) {
		dataDir := c3cSetupBatchProject(t)
		caps := &c3cCaps{dataDir: dataDir}
		t.Cleanup(caps.Close)
		resumeOut, err := runBatchResumeFixtureComm(t, dataDir, &batchResumeFixtureResult{Capabilities: caps}, []string{"no-such-root"})
		var qe *batchQuestionsError
		require.ErrorAs(t, err, &qe, "out: %q", resumeOut)
		require.Equal(t, 1, qe.ExitCode())
		require.Equal(t, "refused: unknown_root", qe.Error())
		require.Empty(t, resumeOut)
		require.Equal(t, "batch_nodes=0\nbatch_adoptions=0\nbatch_questions=0\nbatch_answers=0\nbatch_local_question_profiles=0\nbatch_resume_roots=0\nbatch_resume_events=0\n", c3dRowCounts(t, dataDir))
	})

	t.Run("legacy_not_resumable", func(t *testing.T) {
		dataDir := c3cSetupBatchProject(t)
		out, err := runBatchRunDefaultTree(t, dataDir, []string{"--spec", "-"}, c3cEchoSpecJSON())
		require.NoError(t, err, out)
		root := parseRoot(t, out)
		caps := &c3cCaps{dataDir: dataDir}
		t.Cleanup(caps.Close)
		before := c3dRowCounts(t, dataDir)
		_, err = runBatchResumeFixtureComm(t, dataDir, &batchResumeFixtureResult{Capabilities: caps}, []string{root})
		var qe *batchQuestionsError
		require.ErrorAs(t, err, &qe)
		require.Equal(t, 1, qe.ExitCode())
		require.Equal(t, "refused: not_resumable", qe.Error())
		require.Equal(t, before, c3dRowCounts(t, dataDir))
	})

	t.Run("finished_and_foreign_owner", func(t *testing.T) {
		dataDir := c3cSetupBatchProject(t)
		submitCaps := &c3cCaps{dataDir: dataDir}
		t.Cleanup(submitCaps.Close)
		fixture := &batchQuestionsFixtureResult{Capabilities: submitCaps}
		out, err := runBatchRunFixture(t, dataDir, fixture, []string{"--questions", "durable", "--spec", "-"}, c3cEchoSpecJSON())
		require.NoError(t, err, out)
		root := fixture.RootID
		require.NotEmpty(t, root)

		caps := &c3cCaps{dataDir: dataDir}
		t.Cleanup(caps.Close)
		before := c3dRowCounts(t, dataDir)
		_, err = runBatchResumeFixtureComm(t, dataDir, &batchResumeFixtureResult{Capabilities: caps}, []string{root})
		var qe *batchQuestionsError
		require.ErrorAs(t, err, &qe)
		require.Equal(t, 1, qe.ExitCode())
		require.Equal(t, "refused: finished", qe.Error())
		require.Equal(t, before, c3dRowCounts(t, dataDir), "a finished root refusal wrote nothing")

		conn, err := db.Connect(context.Background(), dataDir)
		require.NoError(t, err)
		_, err = conn.ExecContext(context.Background(),
			`UPDATE batch_local_question_profiles SET principal_id='deadbeef' WHERE root_id=?`, root)
		require.NoError(t, err)
		require.NoError(t, db.ReleaseConn(conn))
		before = c3dRowCounts(t, dataDir)
		_, err = runBatchResumeFixtureComm(t, dataDir, &batchResumeFixtureResult{Capabilities: caps}, []string{root})
		var qe2 *batchQuestionsError
		require.ErrorAs(t, err, &qe2)
		require.Equal(t, 3, qe2.ExitCode())
		require.Equal(t, "denied: principal_mismatch", qe2.Error())
		require.Equal(t, before, c3dRowCounts(t, dataDir), "a foreign-owner refusal wrote nothing")
	})

	t.Run("stale_question_is_exit_7", func(t *testing.T) {
		mapped := batchResumeError(&appbatch.ResumeRefusal{Reason: appbatch.ResumeReasonStaleQuestion})
		var qe *batchQuestionsError
		require.ErrorAs(t, mapped, &qe)
		require.Equal(t, 7, qe.ExitCode())
	})
}
