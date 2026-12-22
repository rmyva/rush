package ci

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	out "github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit/out"
	"github.com/stretchr/testify/require"
)

// fakeGhResp is one scripted gh invocation result.
type fakeGhResp struct {
	Exit   int    `json:"exit"`
	Stdout string `json:"stdout"`
	Stderr string `json:"stderr"`
}

type fakeGhScript struct {
	Responses []fakeGhResp `json:"responses"`
	// Runs scripts the reads of the head's workflow runs apart from Responses;
	// past its end every run is completed.
	Runs []fakeGhResp `json:"runs"`
}

// isRunsRead matches the read that confirms every workflow run is completed.
func isRunsRead(args []string) bool {
	return strings.Contains(strings.Join(args, " "), "/actions/runs?head_sha=")
}

type fakeGh struct {
	dir string
}

type fakeGhCallLine struct {
	Args []string `json:"args"`
}

// fakeGhMain re-executes the test binary as a fake gh; TestMain dispatches here.
func fakeGhMain() int {
	dir := os.Getenv("RUSH_TEST_FAKE_GH_DIR")
	if dir == "" {
		fmt.Fprintln(os.Stderr, "fake gh: RUSH_TEST_FAKE_GH_DIR not set")
		return 91
	}
	var gitEnv []string
	for _, name := range []string{"GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE"} {
		if value := os.Getenv(name); value != "" {
			gitEnv = append(gitEnv, name+"="+value)
		}
	}
	_ = os.WriteFile(filepath.Join(dir, "git-env.txt"), []byte(strings.Join(gitEnv, "\n")), 0o600)
	callsFile := "calls.jsonl"
	if isRunsRead(os.Args[1:]) {
		callsFile = "runs.jsonl"
	}
	n := 0
	if f, err := os.Open(filepath.Join(dir, callsFile)); err == nil {
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			if strings.TrimSpace(sc.Text()) != "" {
				n++
			}
		}
		_ = f.Close()
	}
	rec, _ := os.OpenFile(filepath.Join(dir, callsFile), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if rec != nil {
		b, _ := json.Marshal(fakeGhCallLine{Args: os.Args[1:]})
		_, _ = rec.Write(append(b, '\n'))
		_ = rec.Close()
	}
	var script fakeGhScript
	sb, err := os.ReadFile(filepath.Join(dir, "script.json"))
	if err == nil {
		_ = json.Unmarshal(sb, &script)
	}
	if callsFile == "runs.jsonl" {
		script.Responses = script.Runs
		if n >= len(script.Runs) {
			fmt.Fprint(os.Stdout, `{"workflow_runs":[{"id":1,"status":"completed"}]}`)
			return 0
		}
	}
	if n >= len(script.Responses) {
		fmt.Fprintf(os.Stderr, "fake gh: unexpected invocation %v\n", os.Args[1:])
		return 92
	}
	resp := script.Responses[n]
	fmt.Fprint(os.Stdout, resp.Stdout)
	fmt.Fprint(os.Stderr, resp.Stderr)
	return resp.Exit
}

func TestMain(m *testing.M) {
	base := strings.ToLower(filepath.Base(os.Args[0]))
	if base == "gh" || base == "gh.exe" {
		os.Exit(fakeGhMain())
	}
	os.Exit(m.Run())
}

func installFakeGh(t *testing.T, responses ...fakeGhResp) *fakeGh {
	t.Helper()
	dir := t.TempDir()
	exe, err := os.Executable()
	require.NoError(t, err)
	name := "gh"
	if runtime.GOOS == "windows" {
		name = "gh.exe"
	}
	dst := filepath.Join(dir, name)
	src, err := os.Open(exe)
	require.NoError(t, err)
	outF, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o700)
	require.NoError(t, err)
	_, err = io.Copy(outF, src)
	require.NoError(t, err)
	require.NoError(t, src.Close())
	require.NoError(t, outF.Close())

	script := fakeGhScript{Responses: responses}
	b, err := json.Marshal(script)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "script.json"), b, 0o600))

	t.Setenv("RUSH_TEST_FAKE_GH_DIR", dir)
	t.Setenv("GH_TOKEN", "")
	t.Setenv("GITHUB_TOKEN", "")
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	if runtime.GOOS == "windows" && !strings.Contains(strings.ToUpper(os.Getenv("PATHEXT")), ".EXE") {
		t.Setenv("PATHEXT", ".COM;.EXE;.BAT;.CMD")
	}
	return &fakeGh{dir: dir}
}

// scriptRuns scripts the reads of the head's workflow runs.
func (f *fakeGh) scriptRuns(t *testing.T, runs ...fakeGhResp) {
	t.Helper()
	path := filepath.Join(f.dir, "script.json")
	b, err := os.ReadFile(path)
	require.NoError(t, err)
	var script fakeGhScript
	require.NoError(t, json.Unmarshal(b, &script))
	script.Runs = runs
	b, err = json.Marshal(script)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, b, 0o600))
}

// calls returns the recorded gh invocations in order.
func (f *fakeGh) calls(t *testing.T) [][]string {
	t.Helper()
	fh, err := os.Open(filepath.Join(f.dir, "calls.jsonl"))
	if err != nil {
		return nil
	}
	defer fh.Close()
	var calls [][]string
	sc := bufio.NewScanner(fh)
	sc.Buffer(make([]byte, 1024*1024), 4*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var cl fakeGhCallLine
		require.NoError(t, json.Unmarshal([]byte(line), &cl))
		calls = append(calls, cl.Args)
	}
	return calls
}

// includeResponse builds a `gh api -i` style HTTP response block.
func includeResponse(statusLine string, headers [][2]string, body string) string {
	var b strings.Builder
	b.WriteString("HTTP/2.0 " + statusLine + "\r\n")
	for _, h := range headers {
		b.WriteString(h[0] + ": " + h[1] + "\r\n")
	}
	b.WriteString("\r\n")
	b.WriteString(body)
	return b.String()
}

type fakeCheck struct {
	ID         int64  `json:"id"`
	Name       string `json:"name"`
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
	HTMLURL    string `json:"html_url"`
}

// checkRunsBody builds a check-runs list payload.
func checkRunsBody(t *testing.T, total int, checks ...fakeCheck) string {
	t.Helper()
	b, err := json.Marshal(struct {
		TotalCount int         `json:"total_count"`
		CheckRuns  []fakeCheck `json:"check_runs"`
	}{TotalCount: total, CheckRuns: checks})
	require.NoError(t, err)
	return string(b)
}

func prResp(t *testing.T, sha string) string {
	t.Helper()
	return `{"head":{"sha":"` + sha + `"}}`
}

func runResp(t *testing.T, sha string) string {
	t.Helper()
	return `{"head_sha":"` + sha + `"}`
}

var authOK = fakeGhResp{Exit: 0}

// fakeClock is a controllable clock and sleep seam.
type fakeClock struct {
	t      time.Time
	sleeps []time.Duration
}

func newFakeClock() *fakeClock {
	return &fakeClock{t: time.Unix(1_700_000_000, 0)}
}

func (c *fakeClock) now() time.Time { return c.t }

func (c *fakeClock) sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.sleeps = append(c.sleeps, d)
	c.t = c.t.Add(d)
	return nil
}

func (c *fakeClock) runtime() waitRuntime {
	return waitRuntime{now: c.now, sleep: c.sleep}
}

// runWaitCLI executes `rush ci wait` with the given arguments.
func runWaitCLI(t *testing.T, rt waitRuntime, args ...string) (string, string, error) {
	t.Helper()
	// The command under test IS `wait`; drop the literal subcommand token.
	if len(args) > 0 && args[0] == "wait" {
		args = args[1:]
	}
	var outBuf, errBuf bytes.Buffer
	cmd := newWaitCmd(rt)
	cmd.SetArgs(args)
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true
	cmd.SetOut(&outBuf)
	cmd.SetErr(&errBuf)
	err := cmd.ExecuteContext(t.Context())
	return outBuf.String(), errBuf.String(), err
}

func exitCodeOf(t *testing.T, err error) int {
	t.Helper()
	if err == nil {
		return 0
	}
	var coder interface{ ExitCode() int }
	require.ErrorAs(t, err, &coder)
	return coder.ExitCode()
}

func filterPollLines(stderr string) []string {
	var lines []string
	for _, l := range strings.Split(stderr, "\n") {
		l = strings.TrimSpace(l)
		if strings.HasPrefix(l, "poll ") {
			lines = append(lines, l)
		}
	}
	return lines
}

func TestWaitRefusalsChangeNothing(t *testing.T) {
	// Each subtest gets its own fake gh with zero responses: any gh call fails.
	cases := []struct {
		name     string
		args     []string
		contains []string
	}{
		{"interval floor", []string{"wait", "1234", "--interval", "299s"}, []string{"below the 300s floor", "5000"}},
		{"interval zero", []string{"wait", "1234", "--interval", "0s"}, nil},
		{"timeout negative", []string{"wait", "1234", "--timeout", "-1s"}, nil},
		{"rerun negative", []string{"wait", "1234", "--rerun-unacquired", "-1"}, nil},
		{"allow-fail empty", []string{"wait", "1234", "--allow-fail", ""}, nil},
		{"repo invalid", []string{"wait", "1234", "--repo", "bad repo/x"}, nil},
		{"target invalid", []string{"wait", "zzz"}, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := installFakeGh(t)
			stdout, _, err := runWaitCLI(t, newFakeClock().runtime(), tc.args...)
			require.Error(t, err)
			require.Empty(t, stdout)
			for _, want := range tc.contains {
				require.ErrorContains(t, err, want)
			}
			require.Empty(t, f.calls(t))
			var coder interface{ ExitCode() int }
			require.False(t, errorAsExitCoder(err, &coder), "refusal must be a plain error")
		})
	}

	t.Run("missing gh", func(t *testing.T) {
		empty := t.TempDir()
		t.Setenv("PATH", empty)
		t.Setenv("GH_TOKEN", "")
		t.Setenv("GITHUB_TOKEN", "")
		stdout, _, err := runWaitCLI(t, newFakeClock().runtime(), "wait", "1234")
		require.Error(t, err)
		require.ErrorContains(t, err, "was not found on PATH")
		require.ErrorContains(t, err, "https://cli.github.com/")
		require.ErrorContains(t, err, "gh auth login")
		require.Empty(t, stdout)
	})

	t.Run("unauthenticated", func(t *testing.T) {
		f := installFakeGh(t, fakeGhResp{Exit: 1, Stderr: "You are not logged into any GitHub hosts. To log in, run: gh auth login"})
		stdout, _, err := runWaitCLI(t, newFakeClock().runtime(), "wait", "1234")
		require.Error(t, err)
		require.ErrorContains(t, err, "not authenticated")
		require.ErrorContains(t, err, "gh auth login")
		require.Empty(t, stdout)
		calls := f.calls(t)
		require.Len(t, calls, 1)
		require.Equal(t, []string{"auth", "status"}, calls[0])
	})

	t.Run("api failure while resolving", func(t *testing.T) {
		f := installFakeGh(t, authOK, fakeGhResp{Exit: 1, Stderr: "gh: Bad credentials (HTTP 401)"})
		stdout, _, err := runWaitCLI(t, newFakeClock().runtime(), "wait", "1234")
		require.Error(t, err)
		require.ErrorContains(t, err, "resolving pull request #1234")
		require.ErrorContains(t, err, "Bad credentials")
		require.Empty(t, stdout)
		for _, call := range f.calls(t) {
			require.NotEqual(t, "run", call[0], "no mutation calls on refusal")
		}
	})

	t.Run("neither pr nor run", func(t *testing.T) {
		notFound := fakeGhResp{Exit: 1, Stderr: "gh: Not Found (HTTP 404)"}
		f := installFakeGh(t, authOK, notFound, notFound)
		stdout, _, err := runWaitCLI(t, newFakeClock().runtime(), "wait", "1234")
		require.Error(t, err)
		require.ErrorContains(t, err, "neither a pull request nor a workflow run")
		require.Empty(t, stdout)
		require.Len(t, f.calls(t), 3)
	})
}

// errorAsExitCoder mirrors errors.As for the ExitCode interface without os/exec.
func errorAsExitCoder(err error, target *interface{ ExitCode() int }) bool {
	for err != nil {
		if c, ok := err.(interface{ ExitCode() int }); ok {
			*target = c
			return true
		}
		u, ok := err.(interface{ Unwrap() error })
		if !ok {
			return false
		}
		err = u.Unwrap()
	}
	return false
}

func TestWaitPRNumberConditionalRequestsAndPass(t *testing.T) {
	sha := strings.Repeat("ab", 20)
	etag1 := `W/"etag-1"`
	etag2 := `W/"etag-2"`
	poll1 := includeResponse("200 OK", [][2]string{{"Etag", etag1}},
		checkRunsBody(t, 2,
			fakeCheck{Name: "build", Status: "completed", Conclusion: "success"},
			fakeCheck{Name: "test", Status: "in_progress"}))
	poll304 := includeResponse("304 Not Modified", [][2]string{{"Etag", etag1}}, "")
	poll2 := includeResponse("200 OK", [][2]string{{"Etag", etag2}},
		checkRunsBody(t, 2,
			fakeCheck{Name: "build", Status: "completed", Conclusion: "success"},
			fakeCheck{Name: "test", Status: "completed", Conclusion: "success"}))
	f := installFakeGh(t, authOK,
		fakeGhResp{Stdout: prResp(t, sha)},
		fakeGhResp{Stdout: poll1},
		fakeGhResp{Stdout: poll304},
		fakeGhResp{Stdout: poll2})
	clock := newFakeClock()
	stdout, stderr, err := runWaitCLI(t, clock.runtime(), "wait", "1234")
	require.NoError(t, err)
	require.Contains(t, stdout, "result: pass")
	require.Contains(t, stdout, "head_sha: "+sha)

	polls := filterPollLines(stderr)
	require.Len(t, polls, 3)
	require.Contains(t, polls[0], "poll 1: 2 check runs: 1 completed, 1 pending")
	require.Contains(t, polls[1], "not modified (304, ETag matched)")
	require.Contains(t, polls[2], "poll 3: 2 check runs: 2 completed, 0 pending")
	require.Equal(t, []time.Duration{300 * time.Second, 300 * time.Second}, clock.sleeps)

	calls := f.calls(t)
	require.Len(t, calls, 5)
	require.Equal(t, []string{"api", "repos/{owner}/{repo}/pulls/1234"}, calls[1])
	require.Equal(t, []string{
		"api", "-i", "-H", "Accept: application/vnd.github+json",
		"repos/{owner}/{repo}/commits/" + sha + "/check-runs?per_page=100&page=1",
	}, calls[2])
	for _, call := range calls[3:5] {
		require.Contains(t, call, "-H")
		require.Contains(t, call, "If-None-Match: "+etag1)
	}
}

func TestWaitSHAEtagUpdateAndFailJSON(t *testing.T) {
	upper := strings.ToUpper(strings.Repeat("c1d2e3f4a5", 4))
	sha := strings.ToLower(upper)
	pollA := includeResponse("200 OK", [][2]string{{"Etag", `W/"etag-A"`}},
		checkRunsBody(t, 2,
			fakeCheck{Name: "build", Status: "in_progress"},
			fakeCheck{Name: "lint", Status: "queued"}))
	pollB := includeResponse("200 OK", [][2]string{{"Etag", `W/"etag-B"`}},
		checkRunsBody(t, 2,
			fakeCheck{Name: "build", Status: "in_progress"},
			fakeCheck{Name: "lint", Status: "queued"}))
	pollC := includeResponse("200 OK", [][2]string{{"Etag", `W/"etag-C"`}},
		checkRunsBody(t, 2,
			fakeCheck{Name: "build", Status: "completed", Conclusion: "failure", HTMLURL: "https://x/build"},
			fakeCheck{Name: "lint", Status: "completed", Conclusion: "failure", HTMLURL: "https://x/lint"}))
	f := installFakeGh(t, authOK,
		fakeGhResp{Stdout: pollA},
		fakeGhResp{Stdout: pollB},
		fakeGhResp{Stdout: pollC})
	clock := newFakeClock()
	stdout, _, err := runWaitCLI(t, clock.runtime(), "wait", upper, "--repo", "owner/name", "--allow-fail", "lint", "--json")
	code := exitCodeOf(t, err)
	require.Equal(t, 1, code)
	got, ok := out.TokensExitCode([]string{"ci", "wait"}, err)
	require.Equal(t, 1, got)
	require.True(t, ok)

	var res waitResult
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(stdout)), &res))
	require.Equal(t, "fail", res.Result)
	require.Equal(t, sha, res.HeadSHA)
	require.Equal(t, "owner/name", res.Repo)
	require.Equal(t, 3, res.Polls)
	require.Len(t, res.Failed, 1)
	require.Equal(t, "build", res.Failed[0].Name)
	require.Equal(t, "failure", res.Failed[0].Conclusion)
	require.Equal(t, "https://x/build", res.Failed[0].URL)
	require.Equal(t, outcomeFailed, res.Failed[0].Outcome)
	require.Len(t, res.AllowedFailures, 1)
	require.Equal(t, "lint", res.AllowedFailures[0].Name)
	require.Equal(t, outcomeAllowedFailure, res.AllowedFailures[0].Outcome)
	outcomes := map[string]string{}
	for _, c := range res.Checks {
		outcomes[c.Name] = c.Outcome
	}
	require.Equal(t, outcomeFailed, outcomes["build"])
	require.Equal(t, outcomeAllowedFailure, outcomes["lint"])

	calls := f.calls(t)
	for _, call := range calls {
		joined := strings.Join(call, " ")
		require.NotContains(t, joined, "/pulls/")
		require.NotContains(t, joined, "/actions/runs/")
	}
	require.Contains(t, strings.Join(calls[1], " "),
		"repos/owner/name/commits/"+sha+"/check-runs?per_page=100&page=1")
	require.Contains(t, strings.Join(calls[2], " "), "If-None-Match: "+`W/"etag-A"`)
	require.Contains(t, strings.Join(calls[3], " "), "If-None-Match: "+`W/"etag-B"`)
	require.Equal(t, []time.Duration{300 * time.Second, 300 * time.Second}, clock.sleeps)
}
