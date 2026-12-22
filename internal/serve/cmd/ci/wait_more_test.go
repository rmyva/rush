package ci

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"

	out "github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit/out"
	"github.com/stretchr/testify/require"
)

func TestWaitRunIDNotAcquiredNoRerunIsNotAPass(t *testing.T) {
	sha := strings.Repeat("9e", 20)
	poll := includeResponse("200 OK", [][2]string{{"Etag", `W/"etag-P"`}},
		checkRunsBody(t, 3,
			fakeCheck{ID: 41, Name: "unit", Status: "completed", Conclusion: "success"},
			fakeCheck{ID: 40, Name: "lint", Status: "completed", Conclusion: "failure", HTMLURL: "https://x/lint"},
			fakeCheck{ID: 42, Name: "macos", Status: "completed", Conclusion: "cancelled", HTMLURL: "https://x/macos"}))
	job := `{"id":42,"run_id":777,"status":"completed","conclusion":"cancelled","runner_id":null,"runner_name":null,` +
		`"steps":[{"name":"Set up job","status":"queued","started_at":null}]}`
	annotations := `[{"message":"The job was not acquired by Runner of type hosted even after multiple attempts"}]`
	f := installFakeGh(t, authOK,
		fakeGhResp{Exit: 1, Stderr: "gh: Not Found (HTTP 404)"},
		fakeGhResp{Stdout: runResp(t, sha)},
		fakeGhResp{Stdout: poll},
		fakeGhResp{Stdout: job},
		fakeGhResp{Stdout: annotations})
	stdout, _, err := runWaitCLI(t, newFakeClock().runtime(), "wait", "42592777832", "--repo", "owner/name", "--allow-fail", "lint")
	require.Equal(t, exitCodeNotAcquired, exitCodeOf(t, err))
	require.ErrorContains(t, err, "1 never ran because no runner picked them up: macos")
	for _, want := range []string{
		"result: not_acquired",
		"allowed_failure:",
		"  - lint (failure) https://x/lint",
		"not_acquired:",
		"  - macos (cancelled) https://x/macos (run 777)",
	} {
		require.Contains(t, stdout, want)
	}
	require.NotContains(t, stdout, "failed:")
	calls := f.calls(t)
	require.Equal(t, []string{"auth", "status"}, calls[0])
	require.Equal(t, []string{"api", "repos/owner/name/pulls/42592777832"}, calls[1])
	require.Equal(t, []string{"api", "repos/owner/name/actions/runs/42592777832"}, calls[2])
	require.Equal(t, []string{"api", "repos/owner/name/actions/jobs/42"}, calls[4])
	require.Equal(t, []string{"api", "repos/owner/name/check-runs/42/annotations"}, calls[5])
	for _, call := range calls {
		require.NotEqual(t, "run", call[0])
	}
}

func TestWaitCancelledWithRunnerIsFailure(t *testing.T) {
	sha := strings.Repeat("1a", 20)
	poll := includeResponse("200 OK", [][2]string{{"Etag", `W/"etag-X"`}},
		checkRunsBody(t, 1,
			fakeCheck{ID: 43, Name: "macos", Status: "completed", Conclusion: "cancelled"}))
	job := `{"id":43,"run_id":888,"status":"completed","conclusion":"cancelled","runner_id":99,"runner_name":"runner-x",` +
		`"steps":[{"name":"Run tests","status":"completed","started_at":"2026-01-01T00:00:00Z"}]}`
	f := installFakeGh(t, authOK,
		fakeGhResp{Stdout: poll},
		fakeGhResp{Stdout: job},
		fakeGhResp{Stdout: `[]`})
	stdout, _, err := runWaitCLI(t, newFakeClock().runtime(), "wait", sha, "--repo", "owner/name", "--json")
	require.Equal(t, 1, exitCodeOf(t, err))
	calls := f.calls(t)
	require.Len(t, calls, 4)
	require.Equal(t, []string{"auth", "status"}, calls[0])
	require.Equal(t, []string{"api", "repos/owner/name/actions/jobs/43"}, calls[2])
	require.Equal(t, []string{"api", "repos/owner/name/check-runs/43/annotations"}, calls[3])
	var res waitResult
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(stdout)), &res))
	require.Equal(t, "fail", res.Result)
	require.Len(t, res.Failed, 1)
	require.Equal(t, "macos", res.Failed[0].Name)
	require.Equal(t, "cancelled", res.Failed[0].Conclusion)
	require.Equal(t, outcomeFailed, res.Failed[0].Outcome)
	require.Len(t, res.NotAcquired, 0)
}

func TestWaitRerunUnacquiredBudgetContinues(t *testing.T) {
	sha := strings.Repeat("2b", 20)
	poll1 := includeResponse("200 OK", [][2]string{{"Etag", `W/"etag-R1"`}},
		checkRunsBody(t, 1,
			fakeCheck{ID: 50, Name: "macos", Status: "completed", Conclusion: "cancelled"}))
	poll2 := includeResponse("200 OK", [][2]string{{"Etag", `W/"etag-R2"`}},
		checkRunsBody(t, 1,
			fakeCheck{ID: 50, Name: "macos", Status: "completed", Conclusion: "success"}))
	job := `{"id":50,"run_id":555,"status":"completed","conclusion":"cancelled","runner_id":null,"runner_name":null,` +
		`"steps":[{"name":"Set up job","status":"queued","started_at":null}]}`
	annotations := `[{"message":"The job was not acquired by Runner of type hosted even after multiple attempts"}]`
	f := installFakeGh(t, authOK,
		fakeGhResp{Stdout: poll1},
		fakeGhResp{Stdout: job},
		fakeGhResp{Stdout: annotations},
		fakeGhResp{Exit: 0},
		fakeGhResp{Stdout: poll2})
	clock := newFakeClock()
	stdout, stderr, err := runWaitCLI(t, clock.runtime(), "wait", sha, "--repo", "owner/name", "--rerun-unacquired", "1", "--json")
	require.NoError(t, err)
	var res waitResult
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(stdout)), &res))
	require.Equal(t, "pass", res.Result)
	require.Equal(t, 2, res.Polls)
	require.Len(t, res.Reruns, 1)
	require.Equal(t, int64(555), res.Reruns[0].RunID)
	require.True(t, res.Reruns[0].OK)
	require.Empty(t, res.Failed)
	require.Contains(t, stderr, "rerun 1/1: run 555")
	require.Len(t, filterPollLines(stderr), 2)

	calls := f.calls(t)
	var rerunCall []string
	for _, call := range calls {
		if len(call) > 1 && call[0] == "run" && call[1] == "rerun" {
			rerunCall = call
		}
	}
	pollCount := 0
	for _, call := range calls {
		if len(call) > 0 && call[0] == "api" && strings.Contains(strings.Join(call, " "), "check-runs?per_page=100") {
			pollCount++
			require.NotContains(t, strings.Join(call, " "), "If-None-Match")
		}
	}
	require.Equal(t, 2, pollCount)
	require.Equal(t, []string{"run", "rerun", "555", "--failed", "--repo", "owner/name"}, rerunCall)
	require.Equal(t, []time.Duration{300 * time.Second}, clock.sleeps)
}

func TestWaitRerunFailureFinalizesAndReports(t *testing.T) {
	sha := strings.Repeat("3c", 20)
	poll := includeResponse("200 OK", [][2]string{{"Etag", `W/"etag-R3"`}},
		checkRunsBody(t, 1,
			fakeCheck{ID: 51, Name: "macos", Status: "completed", Conclusion: "cancelled"}))
	job := `{"id":51,"run_id":555,"status":"completed","conclusion":"cancelled","runner_id":null,"runner_name":null,` +
		`"steps":[{"name":"Set up job","status":"queued","started_at":null}]}`
	annotations := `[{"message":"The job was not acquired by Runner of type hosted even after multiple attempts"}]`
	f := installFakeGh(t, authOK,
		fakeGhResp{Stdout: poll},
		fakeGhResp{Stdout: job},
		fakeGhResp{Stdout: annotations},
		fakeGhResp{Exit: 1, Stderr: "gh: Cannot rerun (HTTP 422)"})
	clock := newFakeClock()
	stdout, stderr, err := runWaitCLI(t, clock.runtime(), "wait", sha, "--repo", "owner/name", "--rerun-unacquired", "2", "--json")
	require.Equal(t, exitCodeNotAcquired, exitCodeOf(t, err))
	var res waitResult
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(stdout)), &res))
	require.Equal(t, "not_acquired", res.Result)
	require.Len(t, res.NotAcquired, 1)
	require.Len(t, res.Reruns, 1)
	require.Equal(t, int64(555), res.Reruns[0].RunID)
	require.False(t, res.Reruns[0].OK)
	require.Contains(t, res.Reruns[0].Error, "HTTP 422")
	require.Contains(t, stderr, "rerun 1/2: run 555: FAILED")
	require.Contains(t, stderr, "HTTP 422")

	pollCalls := 0
	for _, call := range f.calls(t) {
		if call[0] == "api" && strings.Contains(strings.Join(call, " "), "check-runs?per_page=100") {
			pollCalls++
		}
	}
	require.Equal(t, 1, pollCalls)
	require.Empty(t, clock.sleeps)
}

func TestWaitTimeoutExit124(t *testing.T) {
	sha := strings.Repeat("4d", 20)
	poll := includeResponse("200 OK", [][2]string{{"Etag", `W/"etag-T"`}},
		checkRunsBody(t, 1, fakeCheck{ID: 60, Name: "check", Status: "in_progress"}))
	f := installFakeGh(t, authOK,
		fakeGhResp{Stdout: poll},
		fakeGhResp{Stdout: poll})
	clock := newFakeClock()
	stdout, _, err := runWaitCLI(t, clock.runtime(), "wait", sha, "--timeout", "400s", "--json")
	require.Error(t, err)
	require.Equal(t, 124, exitCodeOf(t, err))
	code, ok := out.TokensExitCode([]string{"ci", "wait"}, err)
	require.Equal(t, 124, code)
	require.True(t, ok)
	var res waitResult
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(stdout)), &res))
	require.Equal(t, "timeout", res.Result)
	require.Equal(t, 2, res.Polls)
	require.Len(t, res.Pending, 1)
	require.Equal(t, "check", res.Pending[0].Name)
	require.Equal(t, outcomePending, res.Pending[0].Outcome)
	require.Len(t, res.Checks, 1)
	require.Contains(t, strings.Join(f.calls(t)[2], " "), "If-None-Match: "+`W/"etag-T"`)
	require.Equal(t, []time.Duration{300 * time.Second, 100 * time.Second}, clock.sleeps)

	t.Run("short timeout", func(t *testing.T) {
		f2 := installFakeGh(t, authOK, fakeGhResp{Stdout: poll})
		clock2 := newFakeClock()
		stdout2, _, err2 := runWaitCLI(t, clock2.runtime(), "wait", sha, "--timeout", "5s", "--json")
		require.Error(t, err2)
		require.Equal(t, 124, exitCodeOf(t, err2))
		var res2 waitResult
		require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(stdout2)), &res2))
		require.Equal(t, "timeout", res2.Result)
		require.Equal(t, 1, res2.Polls)
		require.Equal(t, []time.Duration{5 * time.Second}, clock2.sleeps)
		require.Len(t, f2.calls(t), 2)
	})
}

func TestWaitZeroCheckRunsWaits(t *testing.T) {
	sha := strings.Repeat("5e", 20)
	poll1 := includeResponse("200 OK", [][2]string{{"Etag", `W/"etag-Z"`}}, `{"total_count":0,"check_runs":[]}`)
	poll2 := includeResponse("200 OK", [][2]string{{"Etag", `W/"etag-Z2"`}},
		checkRunsBody(t, 1, fakeCheck{ID: 61, Name: "unit", Status: "completed", Conclusion: "success"}))
	installFakeGh(t, authOK,
		fakeGhResp{Stdout: poll1},
		fakeGhResp{Stdout: poll2})
	clock := newFakeClock()
	stdout, stderr, err := runWaitCLI(t, clock.runtime(), "wait", sha, "--timeout", "900s", "--json")
	require.NoError(t, err)
	var res waitResult
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(stdout)), &res))
	require.Equal(t, "pass", res.Result)
	require.Equal(t, 2, res.Polls)
	require.Equal(t, []time.Duration{300 * time.Second}, clock.sleeps)
	require.Contains(t, stderr, "0 check runs (waiting for checks to appear)")
}

func TestWaitPaginationMergesPages(t *testing.T) {
	sha := strings.Repeat("6f", 20)
	checks := make([]fakeCheck, 0, 100)
	for i := 0; i < 100; i++ {
		checks = append(checks, fakeCheck{ID: int64(100 + i), Name: "job-" + strconv.Itoa(i), Status: "completed", Conclusion: "success"})
	}
	page1 := includeResponse("200 OK", [][2]string{{"Etag", `W/"etag-PG"`}}, checkRunsBody(t, 101, checks...))
	page2 := checkRunsBody(t, 101, fakeCheck{ID: 99, Name: "extra", Status: "completed", Conclusion: "success"})
	installFakeGh(t, authOK,
		fakeGhResp{Stdout: page1},
		fakeGhResp{Stdout: page2})
	clock := newFakeClock()
	stdout, _, err := runWaitCLI(t, clock.runtime(), "wait", sha, "--repo", "owner/name", "--json")
	require.NoError(t, err)
	var res waitResult
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(stdout)), &res))
	require.Equal(t, "pass", res.Result)
	require.Len(t, res.Checks, 101)
	require.Empty(t, clock.sleeps)
}

func TestWaitHelpAndCommandShape(t *testing.T) {
	parent := NewCICmd()
	require.False(t, parent.Runnable())
	require.Len(t, parent.Commands(), 1)
	require.Equal(t, "wait", parent.Commands()[0].Name())

	wait := NewWaitCmd()
	require.Equal(t, "5m0s", wait.Flags().Lookup("interval").DefValue)
	require.Equal(t, "0s", wait.Flags().Lookup("timeout").DefValue)
	require.Equal(t, "0", wait.Flags().Lookup("rerun-unacquired").DefValue)
	require.Equal(t, "false", wait.Flags().Lookup("json").DefValue)
	require.Equal(t, "", wait.Flags().Lookup("repo").DefValue)
	require.Equal(t, "[]", wait.Flags().Lookup("allow-fail").DefValue)
	require.True(t, strings.HasPrefix(wait.Use, "wait <pr-number | run-id | head-sha>"))

	for _, want := range []string{
		"300", "5000", "5000 requests/hour", "If-None-Match", "304", "ETag",
		"workflow_dispatch", "not_acquired", "allowed_failure",
		"0    pass", "1    fail", "124  timeout",
		"--allow-fail", "--rerun-unacquired", "--timeout", "--interval", "--repo", "--json",
	} {
		require.Contains(t, wait.Long, want)
	}
	require.Contains(t, wait.Example, "--rerun-unacquired")

	var outBuf, errBuf strings.Builder
	cmd := newWaitCmd(newFakeClock().runtime())
	cmd.SetArgs([]string{"--help"})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true
	cmd.SetOut(&outBuf)
	cmd.SetErr(&errBuf)
	require.NoError(t, cmd.ExecuteContext(t.Context()))
	help := outBuf.String()
	for _, want := range []string{"TARGET FORMS", "EXIT CODES", "--rerun-unacquired", "124  timeout"} {
		require.Contains(t, help, want)
	}

	cmd2 := newWaitCmd(newFakeClock().runtime())
	cmd2.SetArgs([]string{})
	cmd2.SetOut(&outBuf)
	cmd2.SetErr(&errBuf)
	require.Error(t, cmd2.ExecuteContext(t.Context()))
}

func TestWaitEnvTokenSkipsAuthRefusal(t *testing.T) {
	sha := strings.Repeat("7a", 20)
	poll := includeResponse("200 OK", [][2]string{{"Etag", `W/"etag-E"`}},
		checkRunsBody(t, 1, fakeCheck{ID: 70, Name: "unit", Status: "completed", Conclusion: "success"}))
	installFakeGh(t, fakeGhResp{Exit: 1},
		fakeGhResp{Stdout: prResp(t, sha)},
		fakeGhResp{Stdout: poll})
	t.Setenv("GH_TOKEN", "dummy")
	stdout, _, err := runWaitCLI(t, newFakeClock().runtime(), "wait", "1234", "--json")
	require.NoError(t, err)
	var res waitResult
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(stdout)), &res))
	require.Equal(t, "pass", res.Result)
}

// Between two stages GitHub shows only the finished jobs of the first one.
// Revert-check: skip the workflow-run read and the wait passes before the tests exist.
func TestWaitDoesNotPassBetweenStages(t *testing.T) {
	sha := strings.Repeat("7a", 20)
	stage1 := includeResponse("200 OK", [][2]string{{"Etag", `W/"s1"`}},
		checkRunsBody(t, 1, fakeCheck{ID: 1, Name: "plan", Status: "completed", Conclusion: "success"}))
	stage2 := includeResponse("200 OK", [][2]string{{"Etag", `W/"s2"`}},
		checkRunsBody(t, 2,
			fakeCheck{ID: 1, Name: "plan", Status: "completed", Conclusion: "success"},
			fakeCheck{ID: 2, Name: "tests", Status: "completed", Conclusion: "failure"}))
	f := installFakeGh(t, authOK, fakeGhResp{Stdout: stage1}, fakeGhResp{Stdout: stage2})
	f.scriptRuns(t, fakeGhResp{Stdout: `{"workflow_runs":[{"id":9,"status":"in_progress"}]}`})
	stdout, stderr, err := runWaitCLI(t, newFakeClock().runtime(), "wait", sha)
	require.Equal(t, 1, exitCodeOf(t, err))
	require.Contains(t, stdout, "result: fail")
	require.Contains(t, stderr, "workflow run 9 is in_progress: more jobs may follow")
}

// Revert-check: return the poll error at once and one network drop ends a wait of hours.
func TestWaitSurvivesTransientPollErrors(t *testing.T) {
	sha := strings.Repeat("8b", 20)
	pending := includeResponse("200 OK", nil, checkRunsBody(t, 1, fakeCheck{ID: 1, Name: "unit", Status: "in_progress"}))
	done := includeResponse("200 OK", nil, checkRunsBody(t, 1, fakeCheck{ID: 1, Name: "unit", Status: "completed", Conclusion: "success"}))
	drop := fakeGhResp{Exit: 1, Stderr: "error connecting to api.github.com"}
	installFakeGh(t, authOK, fakeGhResp{Stdout: pending}, drop, drop, fakeGhResp{Stdout: done})
	stdout, stderr, err := runWaitCLI(t, newFakeClock().runtime(), "wait", sha)
	require.NoError(t, err)
	require.Contains(t, stdout, "result: pass")
	require.Contains(t, stderr, "poll 3 failed (2 of 12 in a row")

	installFakeGh(t, authOK, drop)
	_, _, err = runWaitCLI(t, newFakeClock().runtime(), "wait", sha)
	require.ErrorContains(t, err, "error connecting", "the first poll reports the problem at once")

	responses := []fakeGhResp{authOK, {Stdout: pending}}
	for range maxPollFailures {
		responses = append(responses, drop)
	}
	installFakeGh(t, responses...)
	_, _, err = runWaitCLI(t, newFakeClock().runtime(), "wait", sha)
	require.ErrorContains(t, err, "error connecting", "a lasting outage ends the wait")
}
