package run

// Chunk 3b (RUSH-LIMITS): integration tests for the machine-wide run-slot
// gate wired into `rush run` (run_limits.go + the gate block in run.go).
// Real t.TempDir() workspaces, real machinelock gates and (for the queue
// contract) real child processes spawned via platform.Command — never
// exec.Command directly (TestNoUnhardenedProcessSpawns fails the build).

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	"github.com/PHPCraftdream/rush/internal/config"
	rushlog "github.com/PHPCraftdream/rush/internal/kit/diag/log"
	"github.com/PHPCraftdream/rush/internal/kit/sys/machinelock"
	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	cmdkit "github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
)

// ---------------------------------------------------------------------------
// Fixture
// ---------------------------------------------------------------------------

// slotFixture is the isolated workspace + fake-provider harness for the
// gate tests, mirroring captureProvider from run_continuation_test.go but
// returning everything the gate assertions need.
type slotFixture struct {
	workspace     string
	dataDir       string       // <workspace>/.rush
	globalDataDir string       // RUSH_GLOBAL_DATA; gate lives at <this>/run-slots
	gateDir       string       // what runSlotGateDir() resolves to
	requests      func() int32 // provider hit counter
}

// slotProviderFixture returns the workspace rush.json body pointing the
// local openai-compat provider at the given URL.
func slotProviderFixture(serverURL string) string {
	return fmt.Sprintf(`{"options":{"disable_default_providers":true},"providers":{"local":{"id":"local","name":"Local","type":"openai-compat","base_url":%q,"api_key":"test-only","discover_models":false,"models":[{"id":"m","name":"M","context_window":200000,"default_max_tokens":128}]}},"models":{"smart":{"provider":"local","model":"m"},"fast":{"provider":"local","model":"m"}}}`, serverURL)
}

// newSlotFixture builds the fixture with a counting provider: handler nil
// means "always answer 400". Every test gets its own temp global dirs, so
// the gate files never leak across tests.
func newSlotFixture(t *testing.T, handler func(http.ResponseWriter, *http.Request)) *slotFixture {
	t.Helper()
	workspace, globalData, globalConfig := t.TempDir(), t.TempDir(), t.TempDir()
	t.Setenv("RUSH_GLOBAL_DATA", globalData)
	t.Setenv("RUSH_GLOBAL_CONFIG", globalConfig)
	t.Setenv("RUSH_GLOBAL_DIR", "")
	dataDir := filepath.Join(workspace, ".rush")
	require.NoError(t, os.MkdirAll(dataDir, 0o700))
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if handler != nil {
			handler(w, r)
			return
		}
		http.Error(w, `{"error":{"message":"fake provider"}}`, http.StatusBadRequest)
	}))
	t.Cleanup(server.Close)
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, "rush.json"), []byte(slotProviderFixture(server.URL)), 0o600))
	old, err := os.Getwd()
	require.NoError(t, err)
	require.NoError(t, os.Chdir(workspace))
	t.Cleanup(func() { _ = os.Chdir(old) })
	rushlog.Setup("", false)
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	if !cmdkit.LoadOptionsInstalled() {
		cmdkit.UseCommandLoadOptions(func(*cobra.Command) []config.LoadOption { return nil })
		t.Cleanup(func() { cmdkit.UseCommandLoadOptions(nil) })
	}
	return &slotFixture{
		workspace:     workspace,
		dataDir:       dataDir,
		globalDataDir: globalData,
		gateDir:       filepath.Join(globalData, "run-slots"),
		requests:      requests.Load,
	}
}

// writeGlobalConfig writes the global config the ceiling resolver reads.
func (fx *slotFixture) writeGlobalConfig(t *testing.T, body string) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(fx.globalDataDir, "rush.json"), []byte(body), 0o600))
}

// holdSlot takes a slot straight from the gate, from the test process.
func holdSlot(t *testing.T, fx *slotFixture, limit int) *machinelock.SlotHandle {
	t.Helper()
	h, _, err := machinelock.AcquireSlot(context.Background(), machinelock.SlotOptions{
		GateDir: fx.gateDir,
		Limit:   limit,
		Command: "test-holder",
	})
	require.NoError(t, err)
	require.NotNil(t, h)
	return h
}

// setFlagsPairwise sets CLI flags: a value that itself starts with "--"
// means the flag is boolean and set to "true".
func setFlagsPairwise(t *testing.T, cmd *cobra.Command, flags []string) {
	t.Helper()
	for i := 0; i < len(flags); i++ {
		name := strings.TrimPrefix(flags[i], "--")
		if i+1 < len(flags) && !strings.HasPrefix(flags[i+1], "--") {
			require.NoError(t, cmd.Flags().Set(name, flags[i+1]))
			i++
			continue
		}
		require.NoError(t, cmd.Flags().Set(name, "true"))
	}
}

// runSlotOnce builds a fresh NewRunCmd() with the fixture's flags plus any
// extra flags, runs it synchronously, and returns the stdout buffer.
// stderrSink may be nil (a discard buffer is used).
func (fx *slotFixture) runSlotOnce(t *testing.T, extraFlags []string, stderrSink io.Writer, args ...string) (stdout string, runErr error) {
	t.Helper()
	cmd := NewRunCmd()
	cmd.Flags().String("cwd", fx.workspace, "")
	cmd.Flags().String("data-dir", fx.dataDir, "")
	setFlagsPairwise(t, cmd, []string{
		"--json", "true", "--role", "fast",
		"--session", fmt.Sprintf("slot-%d-%d", os.Getpid(), time.Now().UnixNano()),
	})
	setFlagsPairwise(t, cmd, extraFlags)
	var stdoutBuf bytes.Buffer
	if stderrSink == nil {
		stderrSink = io.Discard
	}
	cmd.SetOut(&stdoutBuf)
	cmd.SetErr(stderrSink)
	cmd.SetContext(t.Context())
	// The --json envelope is printed to the process stdout (not
	// cmd.OutOrStdout), so capture the process stream around RunE too.
	captured := captureProcessStdout(t, func() {
		runErr = cmd.RunE(cmd, args)
	})
	return stdoutBuf.String() + captured, runErr
}

// captureProcessStdout runs fn while os.Stdout is redirected to a pipe,
// returning everything the process wrote to it during fn.
func captureProcessStdout(t *testing.T, fn func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	require.NoError(t, err)
	old := os.Stdout
	os.Stdout = w
	var buf bytes.Buffer
	copied := make(chan struct{})
	go func() {
		_, _ = io.Copy(&buf, r)
		close(copied)
	}()
	fn()
	os.Stdout = old
	require.NoError(t, w.Close())
	<-copied
	require.NoError(t, r.Close())
	return buf.String()
}

// lastEnvelope returns the last line of stdout that parses as a JSON
// object (the --json envelope; child helpers may print non-JSON noise).
func lastEnvelope(t *testing.T, stdout string) map[string]any {
	t.Helper()
	var env map[string]any
	for _, line := range strings.Split(strings.TrimSpace(stdout), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || !strings.HasPrefix(line, "{") {
			continue
		}
		var m map[string]any
		if json.Unmarshal([]byte(line), &m) == nil {
			env = m
		}
	}
	require.NotNil(t, env, "no JSON envelope found in stdout:\n%s", stdout)
	return env
}

// waitForLine scans lines with a generous deadline; ordering events through
// the pipe, never through sleeps.
func waitForLine(t *testing.T, lines <-chan string, desc string, contains string) string {
	t.Helper()
	deadline := time.After(60 * time.Second)
	for {
		select {
		case line := <-lines:
			if contains == "" || strings.Contains(line, contains) {
				return line
			}
		case <-deadline:
			t.Fatalf("timed out waiting for stderr line %s", desc)
		}
	}
}

// pipeStderr wires an os.Pipe and returns a line channel fed by a scanner
// goroutine plus the pipe writer to pass to cmd.SetErr; ordering events
// through the pipe, never through sleeps.
func pipeStderr(t *testing.T) (lines <-chan string, pw io.WriteCloser, closePipe func()) {
	t.Helper()
	pr, pw, err := os.Pipe()
	require.NoError(t, err)
	ch := make(chan string, 256)
	done := make(chan struct{})
	go func() {
		defer close(done)
		sc := bufio.NewScanner(pr)
		sc.Buffer(make([]byte, 64*1024), 1024*1024)
		for sc.Scan() {
			ch <- sc.Text()
		}
	}()
	return ch, pw, func() {
		_ = pw.Close()
		// Drain any unread lines so the scanner goroutine never blocks.
		go func() {
			for range ch {
			}
		}()
		<-done
		_ = pr.Close()
	}
}

// ---------------------------------------------------------------------------
// 1. parseSlotWait
// ---------------------------------------------------------------------------

func TestParseSlotWait(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want time.Duration
	}{
		{"4h", 4 * time.Hour},
		{"0", 0},
		{"90", 90 * time.Minute},
		{"30m", 30 * time.Minute},
		{"1h30m", 90 * time.Minute},
	} {
		got, err := parseSlotWait(tc.raw)
		require.NoError(t, err, "input %q", tc.raw)
		require.Equal(t, tc.want, got, "input %q", tc.raw)
	}
	for _, bad := range []string{"abc", "-5m", ""} {
		_, err := parseSlotWait(bad)
		require.Error(t, err, "input %q must be rejected", bad)
	}
}

// ---------------------------------------------------------------------------
// 2. No ceiling configured: the gate must not exist at all
// ---------------------------------------------------------------------------

func TestRunSlotLimitUnsetTouchesNothing(t *testing.T) {
	fx := newSlotFixture(t, nil)

	stdout, _ := fx.runSlotOnce(t, nil, nil, "hello gate")

	// The run reached the provider (the 400 error is the fixture's design).
	require.GreaterOrEqual(t, fx.requests(), int32(1), "run must reach the provider")
	env := lastEnvelope(t, stdout)
	require.NotContains(t, env, "slot_wait_ms", "no ceiling configured: envelope must not carry slot_wait_ms")

	// No gate directory, no holder/waiter file was ever created.
	_, statErr := os.Stat(fx.gateDir)
	require.True(t, os.IsNotExist(statErr), "gate dir %s must not exist when no ceiling is configured", fx.gateDir)
}

// ---------------------------------------------------------------------------
// 3. A ceiling makes the run wait and report on stderr, then proceed
// ---------------------------------------------------------------------------

func TestRunSlotCeilingMakesRunWait(t *testing.T) {
	fx := newSlotFixture(t, nil)
	fx.writeGlobalConfig(t, `{"options":{"max_concurrent_runs":1}}`)

	held := holdSlot(t, fx, 1)
	heldPID := os.Getpid()

	lines, pw, closePipe := pipeStderr(t)
	type runResult struct {
		stdout string
		err    error
	}
	done := make(chan runResult, 1)
	go func() {
		out, cmdErr := fx.runSlotOnce(t, []string{"--slot-wait", "4h"}, pw, "wait for me")
		done <- runResult{out, cmdErr}
	}()

	line := waitForLine(t, lines, "waiting for a run slot", "waiting for a run slot")
	require.Contains(t, line, "holders=1")
	require.Contains(t, line, fmt.Sprintf("oldest_pid=%d", heldPID))
	require.Contains(t, line, "queue_position=1")
	require.Equal(t, int32(0), fx.requests(), "a blocked run must not reach the provider")

	require.NoError(t, held.Release())
	res := <-done
	closePipe()
	require.GreaterOrEqual(t, fx.requests(), int32(1), "released holder must let the run proceed")
	env := lastEnvelope(t, res.stdout)
	waitMs, ok := env["slot_wait_ms"].(float64)
	require.True(t, ok, "envelope must carry slot_wait_ms after a real wait: %v", env)
	require.GreaterOrEqual(t, waitMs, float64(1))
}

// ---------------------------------------------------------------------------
// 4. RUSH_MAX_RUNS raises the ceiling above the config
// ---------------------------------------------------------------------------

func TestRunSlotRUSHMaxRunsOverridesConfig(t *testing.T) {
	fx := newSlotFixture(t, nil)
	fx.writeGlobalConfig(t, `{"options":{"max_concurrent_runs":1}}`)
	t.Setenv("RUSH_MAX_RUNS", "2")

	held := holdSlot(t, fx, 1)
	t.Cleanup(func() { _ = held.Release() })

	var stderrBuf bytes.Buffer
	stdout, runErr := fx.runSlotOnce(t, []string{"--slot-wait", "4h"}, &stderrBuf, "no wait needed")
	_ = runErr // provider 400 is fine; the point is that the run went through
	require.GreaterOrEqual(t, fx.requests(), int32(1), "env ceiling 2 must let the run past the single held slot")
	env := lastEnvelope(t, stdout)
	require.NotContains(t, env, "slot_wait_ms", "no waiting happened, envelope must omit slot_wait_ms")
	require.NotContains(t, stderrBuf.String(), "waiting for a run slot", "the run must never report waiting")
}

// ---------------------------------------------------------------------------
// 5. --slot-wait timeout: error, envelope, no leaked waiter record
// ---------------------------------------------------------------------------

func TestRunSlotWaitTimeout(t *testing.T) {
	fx := newSlotFixture(t, nil)
	t.Setenv("RUSH_MAX_RUNS", "1")

	held := holdSlot(t, fx, 1)
	t.Cleanup(func() { _ = held.Release() })

	stdout, runErr := fx.runSlotOnce(t, []string{"--slot-wait", "150ms"}, nil, "never gets a slot")

	var timeoutErr SlotWaitTimeoutError
	require.Error(t, runErr)
	require.ErrorAs(t, runErr, &timeoutErr)
	require.Equal(t, 1, timeoutErr.ExitCode(), "slot-wait timeout exits with the generic run-error code")
	require.Contains(t, timeoutErr.Error(), "pid=", "timeout message must name the holders")

	env := lastEnvelope(t, stdout)
	require.Equal(t, "slot_wait_timeout", env["exit_reason"], "envelope: %v", env)
	waitMs, ok := env["slot_wait_ms"].(float64)
	require.True(t, ok, "envelope must carry slot_wait_ms on timeout: %v", env)
	require.GreaterOrEqual(t, waitMs, float64(1))
	errMsg, _ := env["error"].(string)
	require.Contains(t, errMsg, "pid=", "envelope error must name the holder")

	require.Equal(t, int32(0), fx.requests(), "a timed-out run must never reach the provider")

	// No waiter record leaked; the held holder record is still there.
	require.Equal(t, 0, slotCountRecords(t, filepath.Join(fx.gateDir, "waiters")))
	require.Equal(t, 1, slotCountRecords(t, filepath.Join(fx.gateDir, "holders")))
	require.NoError(t, held.Release())
	require.Eventually(t, func() bool {
		return slotCountRecords(t, filepath.Join(fx.gateDir, "holders")) == 0
	}, 10*time.Second, 25*time.Millisecond, "released holder record must be removed")
}

// slotCountRecords counts non-temp files in dir (0 when it does not exist).
func slotCountRecords(t *testing.T, dir string) int {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return 0
	}
	require.NoError(t, err)
	n := 0
	for _, e := range entries {
		if !e.IsDir() && !strings.HasPrefix(e.Name(), ".tmp-") {
			n++
		}
	}
	return n
}

// TestRunSlotHolderRecordPrivacy pins the holder-record privacy contract:
// the gate must never record prompt text (os.Args) into holder records or
// timeout messages; records carry only "rush run" plus a session/worktree
// label. The provider blocks the FIRST request it sees, so the granted run
// sits in-flight holding its slot while the test reads its record.
func TestRunSlotHolderRecordPrivacy(t *testing.T) {
	proceed := make(chan struct{})
	var requests atomic.Int32
	fx := newSlotFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			<-proceed
		}
		http.Error(w, `{"error":{"message":"fake provider"}}`, http.StatusBadRequest)
	})
	t.Setenv("RUSH_MAX_RUNS", "1")

	held := holdSlot(t, fx, 1)
	t.Cleanup(func() { _ = held.Release() })

	const marker = "SECRETPROMPTMARKER4242"
	stdout, runErr := fx.runSlotOnce(t, []string{"--slot-wait", "150ms"}, nil,
		marker+" do things")

	var timeoutErr SlotWaitTimeoutError
	require.Error(t, runErr)
	require.ErrorAs(t, runErr, &timeoutErr)
	require.NotContains(t, timeoutErr.Error(), marker,
		"timeout message must never carry prompt text")
	env := lastEnvelope(t, stdout)
	envMsg, _ := env["error"].(string)
	require.NotContains(t, envMsg, marker, "envelope error must never carry prompt text")

	// No file in the gate may carry the prompt text.
	holdersDir := filepath.Join(fx.gateDir, "holders")
	entries, err := os.ReadDir(holdersDir)
	require.NoError(t, err)
	require.NotEmpty(t, entries, "the held slot must have a holder record")
	for _, e := range entries {
		b, err := os.ReadFile(filepath.Join(holdersDir, e.Name()))
		require.NoError(t, err)
		require.NotContains(t, string(b), marker,
			"holder record %s must never carry prompt text", e.Name())
	}

	// A granted run's holder record still identifies the run by its label.
	require.NoError(t, held.Release())
	type runResult struct {
		stdout string
		err    error
	}
	done := make(chan runResult, 1)
	go func() {
		out, cmdErr := fx.runSlotOnce(t, []string{"--slot-wait", "4h"}, nil,
			marker+" do things again")
		done <- runResult{out, cmdErr}
	}()
	require.Eventually(t, func() bool {
		return slotCountRecords(t, holdersDir) == 1
	}, 10*time.Second, 25*time.Millisecond, "the granted run must hold its slot in-flight")
	entries2, err := os.ReadDir(holdersDir)
	require.NoError(t, err)
	b, err := os.ReadFile(filepath.Join(holdersDir, entries2[0].Name()))
	require.NoError(t, err)
	var rec struct {
		Command string `json:"command"`
	}
	require.NoError(t, json.Unmarshal(b, &rec))
	require.Contains(t, rec.Command, "rush run", "holder record must identify the run: %q", rec.Command)
	require.Contains(t, rec.Command, "session=", "holder record must carry the session label: %q", rec.Command)
	require.NotContains(t, rec.Command, marker)
	close(proceed)
	<-done // the provider 400s by fixture design; the gate assertions above hold
}

// ---------------------------------------------------------------------------
// 6. The slot wait is not charged to --timeout
// ---------------------------------------------------------------------------

func TestRunSlotWaitNotChargedToTimeout(t *testing.T) {
	fx := newSlotFixture(t, nil)
	t.Setenv("RUSH_MAX_RUNS", "1")

	held := holdSlot(t, fx, 1)
	t.Cleanup(func() { _ = held.Release() })

	lines, pw, closePipe := pipeStderr(t)
	type runResult struct {
		stdout string
		err    error
	}
	done := make(chan runResult, 1)
	go func() {
		out, err := fx.runSlotOnce(t, []string{"--slot-wait", "4h", "--timeout", "10s", "--json"}, pw, "wait then run")
		done <- runResult{out, err}
	}()

	// Step 1: the run must report that it is waiting for a run slot. While
	// the slot is held there is no grant, so the only thing that can end the
	// run before release is a deadline armed before the gate (the mutant).
	waitDeadline := time.After(30 * time.Second)
	waiting := false
WaitLoop:
	for {
		select {
		case line := <-lines:
			if strings.Contains(line, "waiting for a run slot") {
				waiting = true
				break WaitLoop
			}
		case res := <-done:
			t.Fatalf("run exited before reporting a slot wait (deadline armed before the gate?): err=%v stdout=%s", res.err, res.stdout)
		case <-waitDeadline:
			t.Fatalf("timed out waiting for the 'waiting for a run slot' stderr line")
		}
	}
	require.True(t, waiting)

	// Step 2: observation window = timeout + 5s, measured from the waiting
	// line. A mutant that arms the deadline before the gate fires 10s after
	// process start — at most ~7s after the line appears — well inside the
	// 15s window; the correct code cannot finish because the slot is held.
	select {
	case <-time.After(15 * time.Second):
	case res := <-done:
		t.Fatalf("run finished while the slot was still held; the wait is charged to --timeout: err=%v stdout=%s", res.err, res.stdout)
	}

	require.NoError(t, held.Release())
	_ = pw.Close()
	closePipe()
	select {
	case res := <-done:
		// Load-bearing: requests>=1 proves the deadline clock started at
		// grant (the provider was reached after a >2s wait), i.e. the slot
		// wait was not charged to --timeout. Any error must be the
		// provider's, never a run or slot-wait timeout.
		require.GreaterOrEqual(t, fx.requests(), int32(1),
			"slot wait must not be charged to --timeout; provider must be reached")
		if res.err != nil {
			errMsg := res.err.Error()
			require.NotContains(t, errMsg, "timed out waiting for a run slot",
				"the only permitted error is the provider's, never the slot wait")
			require.NotContains(t, errMsg, "context deadline exceeded",
				"the only permitted error is the provider's, never a run timeout")
		}
	case <-time.After(60 * time.Second):
		t.Fatalf("run did not finish within 60s of releasing the held slot")
	}
}

// ---------------------------------------------------------------------------
// 7. Invalid ceiling values refuse to run
// ---------------------------------------------------------------------------

func TestRunSlotInvalidValuesRefuse(t *testing.T) {
	for _, tc := range []struct {
		name         string
		env          string
		globalBody   string
		wantErrParts []string
	}{
		{"env not a number", "abc", "", []string{"RUSH_MAX_RUNS", "non-negative integer"}},
		{"env negative", "-1", "", []string{"RUSH_MAX_RUNS", "non-negative integer"}},
		{"global negative", "", `{"options":{"max_concurrent_runs":-2}}`, []string{"options.max_concurrent_runs"}},
		{"global not a number", "", `{"options":{"max_concurrent_runs":"two"}}`, []string{"max_concurrent_runs"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := newSlotFixture(t, nil)
			if tc.env != "" {
				t.Setenv("RUSH_MAX_RUNS", tc.env)
			}
			if tc.globalBody != "" {
				fx.writeGlobalConfig(t, tc.globalBody)
			}

			_, runErr := fx.runSlotOnce(t, []string{"--slot-wait", "4h"}, nil, "refused")
			require.Error(t, runErr)
			for _, part := range tc.wantErrParts {
				require.Contains(t, runErr.Error(), part)
			}
			require.Equal(t, int32(0), fx.requests(), "a refused run must never reach the provider")
			_, statErr := os.Stat(fx.gateDir)
			require.True(t, os.IsNotExist(statErr), "a refused run must not create the gate dir")
		})
	}
}

// ---------------------------------------------------------------------------
// 8. Real separate processes: K=4 children over a ceiling of 2, peak == 2,
// no deadlock. This is the queue-child contract: `rush queue run` spawns
// exactly `run --session <id> --json --role <role>` children, and the queue
// parent itself never takes a slot — so 4 children over a ceiling of 2 must
// complete with a peak concurrency of exactly 2, in two waves of two.
// ---------------------------------------------------------------------------

// TestRunLimitsHelperProcess is the re-exec target for
// TestRunSlotRealProcessesPeakTwoNoDeadlock. It is a no-op unless
// RUSH_RUN_LIMITS_HELPER=1 selects it.
func TestRunLimitsHelperProcess(t *testing.T) {
	if os.Getenv("RUSH_RUN_LIMITS_HELPER") != "1" {
		return
	}
	workspace := os.Getenv("RUSH_RUN_LIMITS_WORKSPACE")
	dataDir := filepath.Join(workspace, ".rush")
	if workspace != "" {
		_ = os.Chdir(workspace)
	}
	if !cmdkit.LoadOptionsInstalled() {
		cmdkit.UseCommandLoadOptions(func(*cobra.Command) []config.LoadOption { return nil })
	}
	var flags []string
	if err := json.Unmarshal([]byte(os.Getenv("RUSH_RUN_LIMITS_ARGS")), &flags); err != nil {
		fmt.Fprintf(os.Stderr, "helper args: %v\n", err)
		os.Exit(1)
	}
	var prompt []string
	cmd := NewRunCmd()
	cmd.Flags().String("cwd", workspace, "")
	cmd.Flags().String("data-dir", dataDir, "")
	for i := 0; i < len(flags); i++ {
		if !strings.HasPrefix(flags[i], "--") {
			prompt = append(prompt, flags[i])
			continue
		}
		name := strings.TrimPrefix(flags[i], "--")
		value := "true"
		if i+1 < len(flags) && !strings.HasPrefix(flags[i+1], "--") {
			value = flags[i+1]
			i++
		}
		if err := cmd.Flags().Set(name, value); err != nil {
			fmt.Fprintf(os.Stderr, "helper flag %s: %v\n", name, err)
			os.Exit(1)
		}
	}
	cmd.SetOut(os.Stdout)
	cmd.SetErr(os.Stderr)
	// The run's DB layer reads cmd.Context(); without it the helper panics.
	cmd.SetContext(context.Background())
	if err := cmd.RunE(cmd, prompt); err != nil {
		fmt.Fprintf(os.Stderr, "helper run error: %v\n", err)
	}
	os.Exit(0)
}

// slotChild is one live helper child process.
type slotChild struct {
	cmd    *exec.Cmd
	stdout *bytes.Buffer
	stderr *bytes.Buffer
	done   <-chan struct{}
}

func (c *slotChild) isDone() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

// startSlotChild re-executes the test binary as a run helper through
// platform.Command (never exec.Command) so hardened process handling applies.
func startSlotChild(t *testing.T, exe, workspace string, index int) *slotChild {
	t.Helper()
	argsJSON, err := json.Marshal([]string{
		"--json", "--role", "fast", "--session", fmt.Sprintf("child-%d", index),
		"--slot-wait", "4h", fmt.Sprintf("prompt-%d", index),
	})
	require.NoError(t, err)
	cmd := platform.Command(t.Context(), exe, "-test.run", "^TestRunLimitsHelperProcess$", "-test.timeout", "10m")
	cmd.Dir = workspace
	child := &slotChild{cmd: cmd, stdout: &bytes.Buffer{}, stderr: &bytes.Buffer{}}
	cmd.Stdout = child.stdout
	cmd.Stderr = child.stderr
	cmd.Env = filterEnvForChild(os.Environ())
	cmd.Env = append(cmd.Env,
		"RUSH_RUN_LIMITS_HELPER=1",
		"RUSH_RUN_LIMITS_WORKSPACE="+workspace,
		"RUSH_RUN_LIMITS_ARGS="+string(argsJSON),
		"RUSH_MAX_RUNS=2",
		"RUSH_GLOBAL_DATA="+os.Getenv("RUSH_GLOBAL_DATA"),
		"RUSH_GLOBAL_CONFIG="+os.Getenv("RUSH_GLOBAL_CONFIG"),
		"RUSH_GLOBAL_DIR=",
	)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start child %d: %v", index, err)
	}
	done := make(chan struct{})
	child.done = done
	go func() { _ = cmd.Wait(); close(done) }()
	// No orphan children: every child is killed and waited for on cleanup.
	t.Cleanup(func() {
		select {
		case <-done:
			return
		default:
		}
		_ = cmd.Process.Kill()
		<-done
	})
	return child
}

// filterEnvForChild drops ceiling/global overrides the parent test process
// may carry, so only the explicitly appended values apply to the child.
func filterEnvForChild(env []string) []string {
	out := make([]string, 0, len(env))
	for _, kv := range env {
		key, _, _ := strings.Cut(kv, "=")
		switch key {
		case "RUSH_MAX_RUNS", "RUSH_GLOBAL_DATA", "RUSH_GLOBAL_CONFIG", "RUSH_GLOBAL_DIR", "RUSH_RUN_LIMITS_HELPER":
			continue
		default:
			out = append(out, kv)
		}
	}
	return out
}

// childEnvelopeOK parses the child's stdout and reports exit_reason.
func childEnvelope(t *testing.T, child *slotChild) string {
	t.Helper()
	var reason string
	for _, line := range strings.Split(strings.TrimSpace(child.stdout.String()), "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "{") {
			continue
		}
		var env map[string]any
		if json.Unmarshal([]byte(line), &env) == nil {
			if r, ok := env["exit_reason"].(string); ok {
				reason = r
			}
		}
	}
	require.NotEmpty(t, reason, "child stdout must carry a JSON envelope:\nstdout=%s\nstderr=%s",
		child.stdout.String(), child.stderr.String())
	return reason
}

func TestRunSlotRealProcessesPeakTwoNoDeadlock(t *testing.T) {
	// The ceiling is on RUNS, and one run may hold several provider requests at
	// once (the first turn also asks for a title), so the provider counts
	// DISTINCT CHILDREN with a request in flight, never raw requests. Every
	// request body carries its child's prompt ("prompt-<index>").
	var mu sync.Mutex
	active := map[string]int{}
	seen := map[string]bool{}
	peakChildren := 0
	var trace []string
	// Copy under the lock and release it BEFORE any assertion: a FailNow that
	// left mu held froze every handler on its second Lock and so hung
	// httptest.Server.Close for the whole package timeout.
	snapshot := func() (peak, distinctSeen int, tr string) {
		mu.Lock()
		defer mu.Unlock()
		return peakChildren, len(seen), strings.Join(trace, "\n")
	}
	twoChildren := make(chan struct{}, 1)
	proceed := make(chan struct{})
	requests := atomic.Int32{}
	fx := newSlotFixture(t, func(w http.ResponseWriter, r *http.Request) {
		n := int(requests.Add(1))
		body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		who := "?"
		if i := bytes.Index(body, []byte("prompt-")); i >= 0 && i+7 < len(body) {
			who = string(body[i+7 : i+8])
		}
		mu.Lock()
		active[who]++
		seen[who] = true
		if len(active) > peakChildren {
			peakChildren = len(active)
		}
		distinct := len(active)
		trace = append(trace, fmt.Sprintf("req %d child=%s enter children=%d", n, who, distinct))
		mu.Unlock()
		if distinct == 2 {
			select {
			case twoChildren <- struct{}{}:
			default:
			}
		}
		// The timeout bound exists so a flaky run can never hang Server.Close.
		timer := time.NewTimer(90 * time.Second)
		select {
		case <-proceed:
		case <-timer.C:
		}
		timer.Stop()
		mu.Lock()
		if active[who]--; active[who] == 0 {
			delete(active, who)
		}
		trace = append(trace, fmt.Sprintf("req %d child=%s leave children=%d", n, who, len(active)))
		mu.Unlock()
		http.Error(w, `{"error":{"message":"fake provider"}}`, http.StatusBadRequest)
	})
	t.Setenv("RUSH_MAX_RUNS", "2")

	exe, err := os.Executable()
	require.NoError(t, err)
	exe, err = filepath.Abs(exe)
	require.NoError(t, err)

	children := make([]*slotChild, 4)
	for i := range children {
		children[i] = startSlotChild(t, exe, fx.workspace, i)
	}

	allDone := make(chan struct{}, len(children))
	var wg sync.WaitGroup
	for _, child := range children {
		wg.Add(1)
		go func(c *slotChild) { defer wg.Done(); <-c.done; allDone <- struct{}{} }(child)
	}

	// Two children take the two slots and hold the provider.
	select {
	case <-twoChildren:
	case <-time.After(120 * time.Second):
		for i, c := range children {
			t.Logf("child %d done=%v stdout=%q stderr=%q", i, c.isDone(), c.stdout.String(), c.stderr.String())
		}
		t.Fatalf("two children never reached the provider together")
	}
	// The other two must be QUEUED for a slot, not at the provider: wait until
	// both have written their waiter record, then check no third child showed up.
	waiters := filepath.Join(fx.gateDir, "waiters")
	require.Eventually(t, func() bool {
		entries, err := os.ReadDir(waiters)
		return err == nil && len(entries) >= 2
	}, 60*time.Second, 50*time.Millisecond, "the two surplus children never queued for a slot")
	peak, _, tr := snapshot()
	require.Equal(t, 2, peak, "ceiling 2 must cap the children at the provider at exactly 2; trace:\n%s", tr)
	close(proceed) // the first two finish and release their slots; the queued two run next

	// All four children exit within the deadline.
	deadline := time.After(120 * time.Second)
	for range children {
		select {
		case <-allDone:
		case <-deadline:
			t.Fatalf("children did not all exit within the deadline (deadlock)")
		}
	}
	wg.Wait()

	for i, child := range children {
		reason := childEnvelope(t, child)
		require.NotEqual(t, "slot_wait_timeout", reason,
			"child %d must not time out waiting for a slot (stderr=%s)", i, child.stderr.String())
	}
	peak, distinctSeen, tr := snapshot()
	require.Equal(t, 2, peak, "peak children across the whole run must be exactly 2; trace:\n%s", tr)
	require.Equal(t, 4, distinctSeen, "every child must have reached the provider; trace:\n%s", tr)
}
