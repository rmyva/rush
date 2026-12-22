package ci

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"
)

// checkRun mirrors GitHub's check-run object.
type checkRun struct {
	ID         int64  `json:"id"`
	Name       string `json:"name"`
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
	HeadSHA    string `json:"head_sha"`
	HTMLURL    string `json:"html_url"`
	DetailsURL string `json:"details_url"`
}

// checkRunsResponse mirrors the check-runs list payload.
type checkRunsResponse struct {
	TotalCount int        `json:"total_count"`
	CheckRuns  []checkRun `json:"check_runs"`
}

// ghJobStep mirrors one step of an Actions job.
type ghJobStep struct {
	Name        string  `json:"name"`
	Status      string  `json:"status"`
	Conclusion  *string `json:"conclusion"`
	StartedAt   *string `json:"started_at"`
	CompletedAt *string `json:"completed_at"`
	Number      int     `json:"number"`
}

// ghJob mirrors an Actions job detail payload.
type ghJob struct {
	ID          int64       `json:"id"`
	RunID       int64       `json:"run_id"`
	Status      string      `json:"status"`
	Conclusion  string      `json:"conclusion"`
	RunnerID    *int64      `json:"runner_id"`
	RunnerName  *string     `json:"runner_name"`
	StartedAt   *string     `json:"started_at"`
	CompletedAt *string     `json:"completed_at"`
	Steps       []ghJobStep `json:"steps"`
}

// ghAnnotation mirrors one check-run annotation.
type ghAnnotation struct {
	Path       string `json:"path"`
	Title      string `json:"title"`
	Message    string `json:"message"`
	RawDetails string `json:"raw_details"`
}

// url returns the best available link for the check run.
func (c checkRun) url() string {
	if c.HTMLURL != "" {
		return c.HTMLURL
	}
	return c.DetailsURL
}

// isNotAcquired reports whether a completed check run is a cancelled job
// that no runner ever picked up ("The job was not acquired by Runner").
// Signals read from the GitHub API:
//  1. the check run conclusion is "cancelled";
//  2. the Actions job detail has no runner: runner_id is null or 0 and
//     runner_name is null or empty;
//  3. the Actions job detail has no started step: every step's started_at
//     is null/empty and no step is in_progress or completed;
//  4. the check-run annotations carry GitHub's own text containing
//     "not acquired by Runner" (case-insensitive).
//
// Signal 1 is required; 2+3 together or 4 classify the run as not
// acquired. Any other cancelled job stays an ordinary failed check.
func isNotAcquired(conclusion string, job *ghJob, annotations []ghAnnotation) bool {
	if strings.ToLower(strings.TrimSpace(conclusion)) != "cancelled" {
		return false
	}
	if job != nil && jobHasNoRunner(job) && jobHasNoStartedStep(job) {
		return true
	}
	var sb strings.Builder
	for _, a := range annotations {
		sb.WriteString(a.Message)
		sb.WriteString("\n")
		sb.WriteString(a.Title)
		sb.WriteString("\n")
		sb.WriteString(a.RawDetails)
		sb.WriteString("\n")
	}
	return strings.Contains(strings.ToLower(sb.String()), "not acquired by runner")
}

// jobHasNoRunner implements signal 2: the job never reached a runner.
func jobHasNoRunner(job *ghJob) bool {
	return (job.RunnerID == nil || *job.RunnerID == 0) &&
		(job.RunnerName == nil || strings.TrimSpace(*job.RunnerName) == "")
}

// jobHasNoStartedStep implements signal 3: no step ever started.
func jobHasNoStartedStep(job *ghJob) bool {
	for _, s := range job.Steps {
		status := strings.ToLower(strings.TrimSpace(s.Status))
		if (s.StartedAt != nil && strings.TrimSpace(*s.StartedAt) != "") ||
			status == "in_progress" || status == "completed" {
			return false
		}
	}
	return true
}

// jobClassification caches how one cancelled check run was classified.
type jobClassification struct {
	checked     bool
	notAcquired bool
	runID       int64
}

// waiter drives the rate-limited polling loop.
type waiter struct {
	opts    waitOptions
	rt      waitRuntime
	stderr  io.Writer
	target  parsedTarget
	headSHA string

	allowFail map[string]bool

	etag      string
	checks    []checkRun
	hasChecks bool

	pollCount   int
	polledOK    bool // at least one poll succeeded
	pollFails   int  // consecutive failed polls
	lastRequest time.Time

	jobCache       map[int64]jobClassification
	rerunAttempted map[int64]bool
	rerunCount     int
	reruns         []rerunRecord
}

// isTerminalStatus reports whether a check-run status is terminal.
func isTerminalStatus(status string) bool {
	return strings.ToLower(strings.TrimSpace(status)) == "completed"
}

// allCompleted reports whether every check run is terminal; zero runs is not.
func allCompleted(checks []checkRun) bool {
	if len(checks) == 0 {
		return false
	}
	for _, c := range checks {
		if !isTerminalStatus(c.Status) {
			return false
		}
	}
	return true
}

// sortedCheckRuns returns a stable name/id-sorted copy.
func sortedCheckRuns(in []checkRun) []checkRun {
	out := make([]checkRun, len(in))
	copy(out, in)
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Name != out[j].Name {
			return out[i].Name < out[j].Name
		}
		return out[i].ID < out[j].ID
	})
	return out
}

// writeProgress prints exactly one progress line per poll to stderr.
func (w *waiter) writeProgress(notModified bool) {
	if notModified {
		fmt.Fprintf(w.stderr, "poll %d: not modified (304, ETag matched); %d check runs: %d completed, %d pending\n",
			w.pollCount, len(w.checks), countCompleted(w.checks), len(w.checks)-countCompleted(w.checks))
		return
	}
	if len(w.checks) == 0 {
		fmt.Fprintf(w.stderr, "poll %d: 0 check runs (waiting for checks to appear)\n", w.pollCount)
		return
	}
	fmt.Fprintf(w.stderr, "poll %d: %d check runs: %d completed, %d pending\n",
		w.pollCount, len(w.checks), countCompleted(w.checks), len(w.checks)-countCompleted(w.checks))
}

// countCompleted counts terminal check runs.
func countCompleted(checks []checkRun) int {
	n := 0
	for _, c := range checks {
		if isTerminalStatus(c.Status) {
			n++
		}
	}
	return n
}

// sleepUntil sleeps until the given instant, honouring cancellation.
func (w *waiter) sleepUntil(ctx context.Context, until time.Time) error {
	d := until.Sub(w.rt.now())
	if d <= 0 {
		return nil
	}
	if err := w.rt.sleep(ctx, d); err != nil {
		return fmt.Errorf("waiting between polls: %w", err)
	}
	return nil
}

// pollOnce issues one conditional check-runs request (plus rare overflow pages).
func (w *waiter) pollOnce(ctx context.Context) (notModified bool, err error) {
	endpoint := fmt.Sprintf("repos/%s/commits/%s/check-runs?per_page=%d&page=1", repoAPIRoot(w.opts.repo), w.headSHA, ghCheckRunsPerPage)
	args := []string{"api", "-i"}
	if w.etag != "" {
		args = append(args, "-H", "If-None-Match: "+w.etag)
	}
	args = append(args, "-H", "Accept: "+ghAcceptJSON, endpoint)
	out, err := runGh(ctx, args...)
	if err != nil {
		return false, err
	}
	resp, perr := parseGhInclude(out.stdout)
	if perr == nil && resp.status == 304 {
		if !w.hasChecks {
			return false, fmt.Errorf("gh api %s returned HTTP 304 before any successful response", endpoint)
		}
		if resp.etag != "" {
			w.etag = resp.etag
		}
		return true, nil
	}
	if out.code != 0 && stderrIsNotModified(out) {
		if !w.hasChecks {
			return false, fmt.Errorf("gh api %s returned HTTP 304 before any successful response", endpoint)
		}
		return true, nil
	}
	if out.code != 0 {
		return false, fmt.Errorf("polling check runs for %s: %s", w.headSHA, describeGhFailure(args, out))
	}
	if perr != nil {
		return false, fmt.Errorf("parsing gh api output for %s: %w", endpoint, perr)
	}
	if resp.status != 200 {
		return false, fmt.Errorf("gh api %s returned HTTP %d: %s", endpoint, resp.status, strings.TrimSpace(resp.body))
	}
	var page checkRunsResponse
	if err := json.Unmarshal([]byte(resp.body), &page); err != nil {
		return false, fmt.Errorf("decoding check-runs response for %s: %w", w.headSHA, err)
	}
	checks := page.CheckRuns
	if page.TotalCount > len(checks) {
		for pageNo := 2; len(checks) < page.TotalCount && pageNo <= 100; pageNo++ {
			pageEndpoint := fmt.Sprintf("repos/%s/commits/%s/check-runs?per_page=%d&page=%d", repoAPIRoot(w.opts.repo), w.headSHA, ghCheckRunsPerPage, pageNo)
			pageArgs := []string{"api", "-H", "Accept: " + ghAcceptJSON, pageEndpoint}
			pageOut, runErr := runGh(ctx, pageArgs...)
			if runErr != nil {
				return false, runErr
			}
			if pageOut.code != 0 {
				return false, fmt.Errorf("fetching check runs page %d for %s: %s", pageNo, w.headSHA, describeGhFailure(pageArgs, pageOut))
			}
			var more checkRunsResponse
			if err := json.Unmarshal([]byte(strings.TrimSpace(pageOut.stdout)), &more); err != nil {
				return false, fmt.Errorf("decoding check-runs page %d response for %s: %w", pageNo, w.headSHA, err)
			}
			if len(more.CheckRuns) == 0 {
				break
			}
			checks = append(checks, more.CheckRuns...)
		}
	}
	w.checks = checks
	w.hasChecks = true
	w.etag = resp.etag
	return false, nil
}

// classifyCancelled inspects each cancelled check run once and caches it.
func (w *waiter) classifyCancelled(ctx context.Context) error {
	for _, c := range w.checks {
		if strings.ToLower(strings.TrimSpace(c.Conclusion)) != "cancelled" {
			continue
		}
		if w.jobCache[c.ID].checked {
			continue
		}
		var warnings []string
		var job *ghJob
		var runID int64
		jobEndpoint := fmt.Sprintf("repos/%s/actions/jobs/%d", repoAPIRoot(w.opts.repo), c.ID)
		out, err := runGh(ctx, "api", jobEndpoint)
		if err != nil {
			if ctx.Err() != nil {
				return fmt.Errorf("fetching job detail for check run %d: %w", c.ID, err)
			}
			warnings = append(warnings, err.Error())
		} else if out.code == 0 {
			var j ghJob
			if uerr := json.Unmarshal([]byte(strings.TrimSpace(out.stdout)), &j); uerr != nil {
				warnings = append(warnings, fmt.Sprintf("job detail decode: %v", uerr))
			} else {
				job = &j
				runID = j.RunID
			}
		} else if !looksLikeNotFound(out) {
			warnings = append(warnings, describeGhFailure([]string{"api", jobEndpoint}, out))
		}
		var annotations []ghAnnotation
		annEndpoint := fmt.Sprintf("repos/%s/check-runs/%d/annotations", repoAPIRoot(w.opts.repo), c.ID)
		annOut, err := runGh(ctx, "api", annEndpoint)
		if err != nil {
			if ctx.Err() != nil {
				return fmt.Errorf("fetching annotations for check run %d: %w", c.ID, err)
			}
			warnings = append(warnings, err.Error())
		} else if annOut.code == 0 {
			if uerr := json.Unmarshal([]byte(strings.TrimSpace(annOut.stdout)), &annotations); uerr != nil {
				warnings = append(warnings, fmt.Sprintf("annotations decode: %v", uerr))
			}
		} else if !looksLikeNotFound(annOut) {
			warnings = append(warnings, describeGhFailure([]string{"api", annEndpoint}, annOut))
		}
		ok := isNotAcquired(c.Conclusion, job, annotations)
		w.jobCache[c.ID] = jobClassification{checked: true, notAcquired: ok, runID: runID}
		if len(warnings) > 0 && !ok {
			fmt.Fprintf(w.stderr, "warning: cancelled check run %q (id %d) details could not be read (%s); treating it as a failed check\n",
				c.Name, c.ID, strings.Join(warnings, "; "))
		}
	}
	return nil
}

// rerunNotAcquired reruns runs with not-acquired jobs within the budget.
func (w *waiter) rerunNotAcquired(ctx context.Context) (continued bool, err error) {
	if w.opts.rerunUnacquired <= 0 {
		return false, nil
	}
	byRun := make(map[int64][]int64)
	for _, c := range w.checks {
		class, ok := w.jobCache[c.ID]
		if !ok || !class.checked || !class.notAcquired || class.runID <= 0 {
			continue
		}
		if w.rerunAttempted[c.ID] {
			continue
		}
		byRun[class.runID] = append(byRun[class.runID], c.ID)
	}
	runIDs := make([]int64, 0, len(byRun))
	for id := range byRun {
		runIDs = append(runIDs, id)
	}
	sort.Slice(runIDs, func(i, j int) bool { return runIDs[i] < runIDs[j] })
	anySuccess := false
	for _, runID := range runIDs {
		if w.rerunCount >= w.opts.rerunUnacquired {
			break
		}
		w.rerunCount++
		args := []string{"run", "rerun", strconv.FormatInt(runID, 10), "--failed"}
		if w.opts.repo != "" {
			args = append(args, "--repo", w.opts.repo)
		}
		out, runErr := runGh(ctx, args...)
		if runErr != nil {
			if ctx.Err() != nil {
				return false, runErr
			}
		}
		ok := runErr == nil && out.code == 0
		errText := ""
		if !ok {
			if runErr != nil {
				errText = runErr.Error()
			} else {
				errText = strings.TrimSpace(out.stderr)
				if errText == "" {
					errText = strings.TrimSpace(out.stdout)
				}
			}
		}
		w.reruns = append(w.reruns, rerunRecord{RunID: runID, OK: ok, Error: errText})
		if ok {
			fmt.Fprintf(w.stderr, "rerun %d/%d: run %d: gh run rerun %d --failed: ok\n", w.rerunCount, w.opts.rerunUnacquired, runID, runID)
			anySuccess = true
		} else {
			fmt.Fprintf(w.stderr, "rerun %d/%d: run %d: FAILED: %s\n", w.rerunCount, w.opts.rerunUnacquired, runID, errText)
		}
		for _, id := range byRun[runID] {
			w.rerunAttempted[id] = true
		}
		w.lastRequest = w.rt.now()
	}
	if anySuccess {
		w.etag = ""
		w.hasChecks = false
		w.checks = nil
		return true, nil
	}
	return false, nil
}

// wait runs the poll loop until terminal or timeout.
func (w *waiter) wait(ctx context.Context) (waitResult, error) {
	start := w.rt.now()
	var deadline time.Time
	if w.opts.timeout > 0 {
		deadline = start.Add(w.opts.timeout)
	}
	for {
		if !deadline.IsZero() && !w.rt.now().Before(deadline) {
			return w.timeoutResult(), nil
		}
		if !w.lastRequest.IsZero() {
			next := w.lastRequest.Add(w.opts.interval)
			if !deadline.IsZero() && !deadline.After(next) {
				if err := w.sleepUntil(ctx, deadline); err != nil {
					return waitResult{}, err
				}
				return w.timeoutResult(), nil
			}
			if err := w.sleepUntil(ctx, next); err != nil {
				return waitResult{}, err
			}
			if !deadline.IsZero() && !w.rt.now().Before(deadline) {
				return w.timeoutResult(), nil
			}
		}
		w.lastRequest = w.rt.now()
		w.pollCount++
		notModified, err := w.pollOnce(ctx)
		if err != nil {
			if err = w.tolerate(ctx, err); err != nil {
				return waitResult{}, err
			}
			continue
		}
		w.polledOK = true
		w.writeProgress(notModified)
		if !allCompleted(w.checks) {
			w.pollFails = 0
			continue
		}
		settled, err := w.runsSettled(ctx)
		if err != nil {
			if err = w.tolerate(ctx, err); err != nil {
				return waitResult{}, err
			}
			continue
		}
		w.pollFails = 0
		if !settled {
			continue
		}
		if err := w.classifyCancelled(ctx); err != nil {
			return waitResult{}, err
		}
		continued, err := w.rerunNotAcquired(ctx)
		if err != nil {
			return waitResult{}, err
		}
		if continued {
			continue
		}
		return w.buildResult(""), nil
	}
}

// tolerate decides what a failed poll means. A wait lasts hours, so once a poll
// has succeeded a network or API error only skips that poll; the first poll and
// maxPollFailures consecutive failures abort.
func (w *waiter) tolerate(ctx context.Context, err error) error {
	w.pollFails++
	if ctx.Err() != nil || !w.polledOK || w.pollFails >= maxPollFailures {
		return err
	}
	fmt.Fprintf(w.stderr, "warning: poll %d failed (%d of %d in a row before giving up), trying again at the next poll: %v\n",
		w.pollCount, w.pollFails, maxPollFailures, err)
	return nil
}

// runsSettled reports whether every workflow run of the head is completed.
// GitHub creates a job's check run only when the jobs it needs are finished, so
// between two stages every existing check run is completed while the run is not.
func (w *waiter) runsSettled(ctx context.Context) (bool, error) {
	sha := w.headSHA
	for _, c := range w.checks {
		if c.HeadSHA != "" {
			sha = c.HeadSHA // the runs filter needs the full SHA
			break
		}
	}
	args := []string{"api", fmt.Sprintf("repos/%s/actions/runs?head_sha=%s&per_page=100", repoAPIRoot(w.opts.repo), sha)}
	out, err := runGh(ctx, args...)
	if err != nil {
		return false, err
	}
	if out.code != 0 {
		return false, fmt.Errorf("reading the workflow runs of %s: %s", sha, describeGhFailure(args, out))
	}
	var page struct {
		WorkflowRuns []struct {
			ID     int64  `json:"id"`
			Status string `json:"status"`
		} `json:"workflow_runs"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(out.stdout)), &page); err != nil {
		return false, fmt.Errorf("decoding the workflow runs of %s: %w", sha, err)
	}
	for _, run := range page.WorkflowRuns {
		if !isTerminalStatus(run.Status) {
			fmt.Fprintf(w.stderr, "all check runs are completed, but workflow run %d is %s: more jobs may follow\n", run.ID, run.Status)
			return false, nil
		}
	}
	return true, nil
}

// checkOutcome classifies one check run and returns its workflow run id.
func (w *waiter) checkOutcome(c checkRun) (string, int64) {
	if !isTerminalStatus(c.Status) {
		return outcomePending, 0
	}
	switch strings.ToLower(strings.TrimSpace(c.Conclusion)) {
	case "success", "neutral", "skipped":
		return outcomeOK, 0
	}
	if class, ok := w.jobCache[c.ID]; ok && class.checked && class.notAcquired {
		return outcomeNotAcquired, class.runID
	}
	if w.allowFail[c.Name] {
		return outcomeAllowedFailure, 0
	}
	return outcomeFailed, 0
}

// buildResult assembles the final waitResult from the last poll.
func (w *waiter) buildResult(forced string) waitResult {
	var res waitResult
	res.Checks = []resultCheck{}
	res.Failed = []resultCheck{}
	res.AllowedFailures = []resultCheck{}
	res.NotAcquired = []resultCheck{}
	var pending []resultCheck
	for _, c := range sortedCheckRuns(w.checks) {
		rc := resultCheck{Name: c.Name, Status: c.Status, Conclusion: c.Conclusion, URL: c.url()}
		outcome, runID := w.checkOutcome(c)
		rc.Outcome = outcome
		rc.RunID = runID
		res.Checks = append(res.Checks, rc)
		switch outcome {
		case outcomeFailed:
			res.Failed = append(res.Failed, rc)
		case outcomeAllowedFailure:
			res.AllowedFailures = append(res.AllowedFailures, rc)
		case outcomeNotAcquired:
			res.NotAcquired = append(res.NotAcquired, rc)
		case outcomePending:
			pending = append(pending, rc)
		}
	}
	if len(pending) > 0 {
		res.Pending = pending
	}
	if len(w.reruns) > 0 {
		res.Reruns = append([]rerunRecord(nil), w.reruns...)
	}
	switch {
	case forced != "":
		res.Result = forced
	case len(res.Failed) > 0:
		res.Result = resultFail
	case len(w.unrunChecks(res)) > 0:
		res.Result = resultNotAcquired
	default:
		res.Result = resultPass
	}
	res.Target = w.target.raw
	res.HeadSHA = w.headSHA
	res.Repo = w.opts.repo
	res.Polls = w.pollCount
	return res
}

// unrunChecks lists the not-acquired checks --allow-fail does not name: their
// tests never ran, so the head must not read as passed.
func (w *waiter) unrunChecks(res waitResult) []resultCheck {
	var unrun []resultCheck
	for _, c := range res.NotAcquired {
		if !w.allowFail[c.Name] {
			unrun = append(unrun, c)
		}
	}
	return unrun
}

// timeoutResult builds the timeout-flavoured result.
func (w *waiter) timeoutResult() waitResult {
	return w.buildResult(resultTimeout)
}
