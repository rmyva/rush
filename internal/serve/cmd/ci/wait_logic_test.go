package ci

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func ptrInt64(v int64) *int64    { return &v }
func ptrString(v string) *string { return &v }

func TestParseGhInclude(t *testing.T) {
	t.Parallel()
	resp, err := parseGhInclude("HTTP/2.0 200 OK\r\nEtag: W/\"abc\"\r\nContent-Type: application/json\r\n\r\n{\"a\":1}")
	require.NoError(t, err)
	require.Equal(t, 200, resp.status)
	require.Equal(t, `W/"abc"`, resp.etag)
	require.Equal(t, `{"a":1}`, resp.body)

	resp, err = parseGhInclude("HTTP/2.0 304 Not Modified\r\nEtag: W/\"abc\"\r\nX-Misc: 1\r\n\r\n")
	require.NoError(t, err)
	require.Equal(t, 304, resp.status)
	require.Empty(t, resp.body)

	resp, err = parseGhInclude("HTTP/2.0 200 OK\netag: \"x\"\n\nbody-here")
	require.NoError(t, err)
	require.Equal(t, 200, resp.status)
	require.Equal(t, `"x"`, resp.etag)
	require.Equal(t, "body-here", resp.body)

	_, err = parseGhInclude("")
	require.Error(t, err)
	_, err = parseGhInclude("gh: Not Found (HTTP 404)")
	require.Error(t, err)
}

func TestIsNotAcquired(t *testing.T) {
	t.Parallel()
	queued := ghJob{RunnerID: nil, RunnerName: nil, Steps: []ghJobStep{{Status: "queued"}}}
	require.True(t, isNotAcquired("cancelled", &queued, nil))

	unrun := ghJob{RunnerID: ptrInt64(0), RunnerName: ptrString("")}
	require.True(t, isNotAcquired("cancelled", &unrun, nil))

	withRunner := ghJob{RunnerID: ptrInt64(123), RunnerName: ptrString("runner-1")}
	require.False(t, isNotAcquired("cancelled", &withRunner, nil))

	inProg := ghJob{RunnerID: nil, RunnerName: nil, Steps: []ghJobStep{{Status: "in_progress"}}}
	require.False(t, isNotAcquired("cancelled", &inProg, nil))

	started := ghJob{RunnerID: nil, RunnerName: nil, Steps: []ghJobStep{{StartedAt: ptrString("2026-01-01T00:00:00Z")}}}
	require.False(t, isNotAcquired("cancelled", &started, nil))

	ann := []ghAnnotation{{Message: "The job was not acquired by Runner of type hosted even after multiple attempts"}}
	require.True(t, isNotAcquired("cancelled", nil, ann))
	require.False(t, isNotAcquired("cancelled", nil, nil))
	require.False(t, isNotAcquired("failure", &unrun, nil))
	require.False(t, isNotAcquired("success", nil, ann))
}

func TestParseTargetAndValidateOptions(t *testing.T) {
	t.Parallel()
	pt, err := parseTarget("1234")
	require.NoError(t, err)
	require.True(t, pt.numeric)
	require.Equal(t, int64(1234), pt.number)
	require.Equal(t, "1234", pt.raw)

	pt, err = parseTarget("0123456789ABCDEF0123456789ABCDEF01234567")
	require.NoError(t, err)
	require.False(t, pt.numeric)
	require.Equal(t, strings.ToLower("0123456789ABCDEF0123456789ABCDEF01234567"), pt.sha)
	require.Len(t, pt.sha, 40)

	pt, err = parseTarget("abc1234")
	require.NoError(t, err)
	require.Equal(t, "abc1234", pt.sha)

	for _, bad := range []string{"", "abc", "12x", "0", "-5", strings.Repeat("a", 41), "zzzzzzz"} {
		_, err = parseTarget(bad)
		require.Error(t, err, "target %q", bad)
	}

	base := waitOptions{interval: 300 * time.Second, target: "1234"}
	opts := base
	opts.interval = 299 * time.Second
	_, err = validateWaitOptions(&opts)
	require.ErrorContains(t, err, "below the 300s floor")
	require.ErrorContains(t, err, "5000")

	opts = base
	opts.interval = 0
	_, err = validateWaitOptions(&opts)
	require.Error(t, err)
	opts.interval = -time.Second
	_, err = validateWaitOptions(&opts)
	require.Error(t, err)

	opts = base
	opts.timeout = -time.Second
	_, err = validateWaitOptions(&opts)
	require.ErrorContains(t, err, "--timeout")

	opts = base
	opts.rerunUnacquired = -1
	_, err = validateWaitOptions(&opts)
	require.ErrorContains(t, err, "--rerun-unacquired")

	opts = base
	opts.allowFail = []string{" "}
	_, err = validateWaitOptions(&opts)
	require.ErrorContains(t, err, "--allow-fail")

	for _, bad := range []string{"a/b/c", "bad repo/x", "a/", "/b"} {
		opts = base
		opts.repo = bad
		_, err = validateWaitOptions(&opts)
		require.ErrorContains(t, err, "expected owner/name", "repo %q", bad)
	}

	opts = base
	opts.repo = "owner/name"
	pt, err = validateWaitOptions(&opts)
	require.NoError(t, err)
	require.True(t, pt.numeric)

	opts = base
	opts.rerunUnacquired = 2
	_, err = validateWaitOptions(&opts)
	require.NoError(t, err)

	opts = base
	opts.timeout = 10 * time.Second
	_, err = validateWaitOptions(&opts)
	require.NoError(t, err)
}

func TestCheckOutcomeAndBuildResult(t *testing.T) {
	t.Parallel()
	mk := func(name, status, conclusion string) checkRun {
		return checkRun{Name: name, Status: status, Conclusion: conclusion}
	}
	newWaiter := func(checks []checkRun) *waiter {
		return &waiter{
			opts:      waitOptions{repo: "owner/name", interval: 300 * time.Second},
			target:    parsedTarget{raw: "abc1234"},
			headSHA:   strings.Repeat("a", 40),
			pollCount: 2,
			allowFail: map[string]bool{"lint": true},
			jobCache: map[int64]jobClassification{
				7: {checked: true, notAcquired: false},
				8: {checked: true, notAcquired: true, runID: 55},
				9: {checked: true, notAcquired: false},
			},
			checks: checks,
		}
	}
	checks := []checkRun{
		mk("build", "completed", "failure"),
		mk("lint", "completed", "failure"),
		mk("unit", "completed", "success"),
		mk("macos", "completed", "cancelled"),
		mk("pkg", "completed", "neutral"),
		mk("docs", "completed", "skipped"),
		mk("macos2", "completed", "cancelled"),
		mk("win", "completed", "cancelled"),
	}
	checks[0].HTMLURL = "https://x/1"
	checks[1].HTMLURL = "https://x/2"
	checks[3].ID = 7
	checks[6].ID = 8
	checks[7].ID = 9

	res := newWaiter(checks).buildResult("")
	require.Equal(t, "fail", res.Result)
	// macos and win are cancelled but classified as real failures.
	var failedNames []string
	for _, c := range res.Failed {
		failedNames = append(failedNames, c.Name)
	}
	require.Equal(t, []string{"build", "macos", "win"}, failedNames)
	require.Equal(t, "build", res.Failed[0].Name)
	require.Len(t, res.AllowedFailures, 1)
	require.Equal(t, "lint", res.AllowedFailures[0].Name)
	require.Equal(t, outcomeAllowedFailure, res.AllowedFailures[0].Outcome)
	require.Len(t, res.NotAcquired, 1)
	require.Equal(t, "macos2", res.NotAcquired[0].Name)
	require.Equal(t, int64(55), res.NotAcquired[0].RunID)
	require.Equal(t, outcomeNotAcquired, res.NotAcquired[0].Outcome)
	for _, c := range res.Checks {
		if c.Name == "unit" || c.Name == "pkg" || c.Name == "docs" {
			require.Equal(t, outcomeOK, c.Outcome)
		}
	}

	trimmed := []checkRun{}
	for _, c := range checks {
		if c.Name != "build" && c.Name != "macos" && c.Name != "win" {
			trimmed = append(trimmed, c)
		}
	}
	res = newWaiter(trimmed).buildResult("")
	require.Equal(t, "not_acquired", res.Result, "a job that never ran is not a pass")
	allowed := newWaiter(trimmed)
	allowed.allowFail["macos2"] = true
	require.Equal(t, "pass", allowed.buildResult("").Result, "--allow-fail accepts it by name")
	require.Len(t, res.AllowedFailures, 1)
	require.Len(t, res.NotAcquired, 1)
	require.Empty(t, res.Failed)

	res = newWaiter([]checkRun{
		mk("unit", "completed", "success"),
		mk("win", "in_progress", ""),
	}).buildResult(resultTimeout)
	require.Equal(t, "timeout", res.Result)
	require.Len(t, res.Pending, 1)
	require.Equal(t, "win", res.Pending[0].Name)
	require.Equal(t, outcomePending, res.Pending[0].Outcome)

	res = newWaiter(nil).buildResult("")
	b, err := json.Marshal(res)
	require.NoError(t, err)
	require.Contains(t, string(b), `"failed":[]`)
	require.Contains(t, string(b), `"checks":[]`)
	require.NotContains(t, string(b), `"failed":null`)
	require.NotContains(t, string(b), `"not_acquired":null`)
}

func TestWriteResultJSONAndHuman(t *testing.T) {
	t.Parallel()
	build := resultCheck{Name: "build", Status: "completed", Conclusion: "failure", Outcome: outcomeFailed, URL: "https://x/1"}
	res := waitResult{
		Result:          "fail",
		Target:          "1234",
		HeadSHA:         strings.Repeat("a", 40),
		Polls:           3,
		Checks:          []resultCheck{build},
		Failed:          []resultCheck{build},
		AllowedFailures: []resultCheck{{Name: "lint", Conclusion: "failure", Outcome: outcomeAllowedFailure, URL: "https://x/2"}},
		NotAcquired:     []resultCheck{{Name: "macos", Conclusion: "cancelled", Outcome: outcomeNotAcquired, URL: "https://x/3", RunID: 55}},
	}

	var buf bytes.Buffer
	require.NoError(t, writeResult(&buf, res, true))
	var m map[string]any
	require.NoError(t, json.Unmarshal(buf.Bytes(), &m))
	for _, key := range []string{"result", "target", "head_sha", "polls", "checks", "failed", "allowed_failures", "not_acquired"} {
		require.Contains(t, m, key)
	}
	failed := m["failed"].([]any)
	require.Len(t, failed, 1)
	f0 := failed[0].(map[string]any)
	require.Equal(t, "build", f0["name"])
	require.Equal(t, "failure", f0["conclusion"])
	require.Equal(t, "https://x/1", f0["url"])

	res.Reruns = []rerunRecord{{RunID: 555, OK: false, Error: "boom"}, {RunID: 556, OK: true}}
	res.Pending = []resultCheck{{Name: "win", Status: "in_progress", Outcome: outcomePending}}
	buf.Reset()
	require.NoError(t, writeResult(&buf, res, false))
	out := buf.String()
	for _, want := range []string{
		"result: fail",
		"failed:",
		"  - build (failure) https://x/1",
		"allowed_failure:",
		"  - lint (failure) https://x/2",
		"not_acquired:",
		"  - macos (cancelled) https://x/3 (run 55)",
		"pending:",
		"  - win (in_progress)",
		"reruns:",
		"  - run 555: failed: boom",
		"  - run 556: ok",
	} {
		require.Contains(t, out, want)
	}
}

func TestWriteProgressOneLinePerPoll(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	w := &waiter{
		pollCount: 3,
		stderr:    &buf,
		checks: []checkRun{
			{Status: "completed", Conclusion: "success"},
			{Status: "in_progress"},
		},
	}
	w.writeProgress(false)
	require.Equal(t, 1, strings.Count(buf.String(), "\n"))
	require.Contains(t, buf.String(), "poll 3: 2 check runs: 1 completed, 1 pending")

	w.writeProgress(true)
	out := buf.String()
	require.Contains(t, out, "poll")
	require.Contains(t, out, "not modified (304, ETag matched)")
	require.Contains(t, out, "1 completed, 1 pending")

	empty := &waiter{pollCount: 1, stderr: &buf, checks: nil}
	empty.writeProgress(false)
	require.Contains(t, buf.String(), "0 check runs (waiting for checks to appear)")
}
