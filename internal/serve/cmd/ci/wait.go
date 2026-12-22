package ci

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"
)

const (
	minPollInterval     = 300 * time.Second
	defaultPollInterval = 300 * time.Second
	ghCheckRunsPerPage  = 100
	// maxPollFailures in a row end the wait: an hour at the default interval.
	maxPollFailures = 12
)

// waitRuntime carries the clock and sleep seams so tests can drive the
// 300s poll spacing without wall-clock waits.
type waitRuntime struct {
	now   func() time.Time
	sleep func(context.Context, time.Duration) error
}

func defaultWaitRuntime() waitRuntime {
	return waitRuntime{now: time.Now, sleep: sleepContext}
}

func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// waitOptions are the parsed `rush ci wait` flags.
type waitOptions struct {
	target          string
	interval        time.Duration
	timeout         time.Duration
	allowFail       []string
	rerunUnacquired int
	repo            string
	jsonOut         bool
}

// parsedTarget is a resolved command-line target.
type parsedTarget struct {
	raw     string
	sha     string
	number  int64
	numeric bool
}

// NewWaitCmd builds the `rush ci wait` command.
func NewWaitCmd() *cobra.Command {
	return newWaitCmd(defaultWaitRuntime())
}

// newWaitCmd builds the wait command with explicit runtime seams.
func newWaitCmd(rt waitRuntime) *cobra.Command {
	var opts waitOptions
	cmd := &cobra.Command{
		Use:   "wait <pr-number | run-id | head-sha>",
		Short: "Wait for check runs of a PR, workflow run or head SHA without exceeding one API call per 300s",
		Args:  cobra.ExactArgs(1),
		Long: `Wait for every check run on a pull request, workflow run or head SHA.

TARGET FORMS
  <number>  A pull request number or a workflow run id. The number is
            resolved ONCE to its head SHA: first as a pull request head
            SHA, then (only if that 404s) as a workflow run head SHA —
            at most two resolution requests, and only when both are tried.
  <sha>     A 7-40 character hex commit SHA is used directly, without
            any resolution request.

This repository's CI workflow is dispatched with workflow_dispatch (not
push or pull_request), so workflow run ids matter: pass the run id, the
PR number or the head SHA.

POLLING CONTRACT
  The first checks request is sent immediately; later polls are spaced at
  least --interval apart (default 300s). --interval values below 300s are
  refused with no override, because the shared GitHub REST limit is 5000 requests/hour.
  Each poll sends exactly one "gh api -i" request for
  GET /repos/<owner>/<repo>/commits/<sha>/check-runs?per_page=100.
  Conditional requests send the previous ETag as If-None-Match; a
  304 Not Modified reuses the cached state and is not charged to the rate
  limit. Extra requests are made only when needed: overflow pages if more
  than 100 check runs exist, one job-detail plus one annotation read per
  distinct cancelled check run after terminal (cached per check run), and
  one "gh run rerun" per detected not-acquired run under
  --rerun-unacquired (a rerun resets the poll timer), and one read of the
  head's workflow runs whenever every check run is completed. An API or
  transport error aborts with exit code 1 on the first poll; later it is a
  warning and the poll is repeated at the next interval, up to 12 failures
  in a row. Only check runs are covered; legacy commit statuses are not.

TERMINAL RULE
  Every check run must have status "completed", and so must every workflow
  run of the head: GitHub adds a job's check run only when the jobs it needs
  are finished. Zero check runs is NOT terminal — the wait continues until
  checks appear.

OUTCOMES AND RESULT
  ok            conclusion success, neutral or skipped.
  failed        any other conclusion; reported with name, conclusion and url.
  allowed_failure
                a failing check listed with --allow-fail <name>
                (repeatable, exact name); it is reported, never hidden,
                but does not fail the result.
  not_acquired  a cancelled check run no runner ever picked up (the job
                has no runner and no started step, or the annotation text
                says the job was not acquired by Runner). It is never a
                code failure, and never a pass either: its tests did not
                run, so the result is not_acquired unless --allow-fail
                names the check.
  pending       check run not yet completed (only in the timeout result).

  --rerun-unacquired N reruns runs containing not-acquired jobs with
  "gh run rerun <run-id> --failed" (plus --repo if given) at most N times
  in total (default 0 = never). Every rerun is reported on stderr and the
  wait continues afterwards.

  Result values: pass, fail, not_acquired, timeout. A failure outranks
  not_acquired.
  --timeout 0 (the default) waits indefinitely; a positive timeout gives
  up with result timeout and exit code 124.

  --json prints one JSON object on stdout with keys result, target,
  head_sha, repo, polls, checks, failed, allowed_failures, not_acquired,
  pending, reruns (repo, pending and reruns only when not empty).

OUTPUT
  Foreground: one progress line per poll on stderr; the final result is
  printed on stdout. Refusals print the reason on stderr, change nothing,
  and exit 1 (no result is printed for a refusal).

EXIT CODES
  0    pass
  1    fail, or a usage/environment refusal (invalid flags, target,
       --repo, missing or unauthenticated gh, gh API error)
  3    not_acquired: nothing failed, but some jobs never ran
  124  timeout`,
		Example: `  # Wait for all check runs of workflow run 1234
  rush ci wait 1234

  # Wait in another repository and print one JSON result object
  rush ci wait 42592777832 --repo PHPCraftdream/rush --json

  # Tolerate a failing macOS check and rerun not-acquired runs at most twice
  rush ci wait 0123456789abcdef0123456789abcdef01234567 --allow-fail "macos" --rerun-unacquired 2`,
		RunE: func(cmd *cobra.Command, args []string) error {
			opts.target = args[0]
			return runWait(cmd.Context(), cmd.OutOrStdout(), cmd.ErrOrStderr(), opts, rt)
		},
	}
	cmd.Flags().DurationVar(&opts.interval, "interval", defaultPollInterval,
		"Minimum time between polls (default 300s; hard floor: values below 300s are refused because the shared GitHub API limit is 5000 requests/hour and there is no override)")
	cmd.Flags().DurationVar(&opts.timeout, "timeout", 0,
		"Give up with result timeout after this long (0 = no timeout); exits with code 124")
	cmd.Flags().StringArrayVar(&opts.allowFail, "allow-fail", nil,
		"Check-run name whose failure is reported as allowed_failure instead of failing the result (repeatable, exact match)")
	cmd.Flags().IntVar(&opts.rerunUnacquired, "rerun-unacquired", 0,
		"Once checks are terminal, rerun runs containing not-acquired cancelled jobs with `gh run rerun <id> --failed`, at most this many times in total (0 = never rerun)")
	cmd.Flags().StringVar(&opts.repo, "repo", "",
		"Repository as owner/name (default: the current repository resolved by gh)")
	cmd.Flags().BoolVar(&opts.jsonOut, "json", false,
		"Print the final result as one JSON object on stdout")
	return cmd
}

// isAllDigits reports whether s is a non-empty digit string.
func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// isHexSHA reports whether s is a 7-40 character hex string.
func isHexSHA(s string) bool {
	if len(s) < 7 || len(s) > 40 {
		return false
	}
	for _, r := range s {
		if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'f') || (r >= 'A' && r <= 'F')) {
			return false
		}
	}
	return true
}

// validateRepo checks the --repo owner/name form.
func validateRepo(repo string) error {
	if repo == "" {
		return nil
	}
	parts := strings.Split(repo, "/")
	if len(parts) != 2 {
		return fmt.Errorf("invalid --repo %q: expected owner/name", repo)
	}
	for _, p := range parts {
		if p == "" || p == "." || p == ".." {
			return fmt.Errorf("invalid --repo %q: expected owner/name", repo)
		}
		for _, r := range p {
			isAlnum := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9')
			if !isAlnum && r != '-' && r != '_' && r != '.' {
				return fmt.Errorf("invalid --repo %q: expected owner/name", repo)
			}
		}
	}
	return nil
}

// parseTarget classifies the raw target argument.
func parseTarget(raw string) (parsedTarget, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return parsedTarget{}, fmt.Errorf("target is required: pass a pull request number, a workflow run id or a 7-40 character hex commit SHA")
	}
	if isAllDigits(trimmed) {
		n, err := strconv.ParseInt(trimmed, 10, 64)
		if err != nil || n <= 0 {
			return parsedTarget{}, fmt.Errorf("invalid numeric target %q: pass a positive pull request number or workflow run id", trimmed)
		}
		return parsedTarget{raw: trimmed, number: n, numeric: true}, nil
	}
	if isHexSHA(trimmed) {
		return parsedTarget{raw: trimmed, sha: strings.ToLower(trimmed)}, nil
	}
	return parsedTarget{}, fmt.Errorf("invalid target %q: expected a pull request number, a workflow run id or a 7-40 character hex commit SHA", trimmed)
}

// validateWaitOptions validates every flag and parses the target.
func validateWaitOptions(opts *waitOptions) (parsedTarget, error) {
	if opts.interval < minPollInterval {
		return parsedTarget{}, fmt.Errorf("--interval %s is below the 300s floor: the shared GitHub API limit is 5000 requests/hour and the floor cannot be overridden", opts.interval)
	}
	if opts.timeout < 0 {
		return parsedTarget{}, fmt.Errorf("--timeout %s is negative: use 0 (no timeout) or a positive duration", opts.timeout)
	}
	if opts.rerunUnacquired < 0 {
		return parsedTarget{}, fmt.Errorf("--rerun-unacquired %d is negative: use 0 (never rerun) or a positive count", opts.rerunUnacquired)
	}
	if err := validateRepo(opts.repo); err != nil {
		return parsedTarget{}, err
	}
	for _, name := range opts.allowFail {
		if strings.TrimSpace(name) == "" {
			return parsedTarget{}, fmt.Errorf("--allow-fail requires a non-empty check-run name")
		}
	}
	return parseTarget(opts.target)
}

// ghPRHead is the minimal pull request payload used for head resolution.
type ghPRHead struct {
	Head struct {
		SHA string `json:"sha"`
	} `json:"head"`
}

// ghRunHead is the minimal workflow run payload used for head resolution.
type ghRunHead struct {
	HeadSHA string `json:"head_sha"`
}

// resolveHead turns a numeric target into its head SHA.
func (w *waiter) resolveHead(ctx context.Context) (string, error) {
	if !w.target.numeric {
		return w.target.sha, nil
	}
	root := repoAPIRoot(w.opts.repo)
	prEndpoint := fmt.Sprintf("repos/%s/pulls/%d", root, w.target.number)
	out, err := runGh(ctx, "api", prEndpoint)
	if err != nil {
		return "", fmt.Errorf("resolving pull request #%d: %w", w.target.number, err)
	}
	if out.code == 0 {
		var pr ghPRHead
		if uerr := json.Unmarshal([]byte(strings.TrimSpace(out.stdout)), &pr); uerr != nil {
			return "", fmt.Errorf("resolving pull request #%d: decoding response: %w", w.target.number, uerr)
		}
		if !isHexSHA(pr.Head.SHA) {
			return "", fmt.Errorf("resolving pull request #%d: response head sha %q is not a 7-40 character hex SHA", w.target.number, pr.Head.SHA)
		}
		return strings.ToLower(pr.Head.SHA), nil
	}
	if !looksLikeNotFound(out) {
		return "", fmt.Errorf("resolving pull request #%d: %s", w.target.number, describeGhFailure([]string{"api", prEndpoint}, out))
	}
	runEndpoint := fmt.Sprintf("repos/%s/actions/runs/%d", root, w.target.number)
	runOut, err := runGh(ctx, "api", runEndpoint)
	if err != nil {
		return "", fmt.Errorf("resolving workflow run %d: %w", w.target.number, err)
	}
	if runOut.code == 0 {
		var run ghRunHead
		if uerr := json.Unmarshal([]byte(strings.TrimSpace(runOut.stdout)), &run); uerr != nil {
			return "", fmt.Errorf("resolving workflow run %d: decoding response: %w", w.target.number, uerr)
		}
		if !isHexSHA(run.HeadSHA) {
			return "", fmt.Errorf("resolving workflow run %d: response head_sha %q is not a 7-40 character hex SHA", w.target.number, run.HeadSHA)
		}
		return strings.ToLower(run.HeadSHA), nil
	}
	if looksLikeNotFound(runOut) {
		repoLabel := w.opts.repo
		if repoLabel == "" {
			repoLabel = "the current repository (or pass --repo owner/name)"
		}
		return "", fmt.Errorf("target %d is neither a pull request nor a workflow run in %s (pass a PR number, a workflow run id or a head SHA)", w.target.number, repoLabel)
	}
	return "", fmt.Errorf("resolving workflow run %d: %s", w.target.number, describeGhFailure([]string{"api", runEndpoint}, runOut))
}

// failedNames renders the failing check names as a comma-separated list.
func failedNames(checks []resultCheck) string {
	if len(checks) == 0 {
		return "?"
	}
	names := make([]string, 0, len(checks))
	for _, c := range checks {
		names = append(names, c.Name)
	}
	return strings.Join(names, ", ")
}

// runWait validates options, resolves the head and runs the poll loop.
func runWait(ctx context.Context, stdout, stderr io.Writer, opts waitOptions, rt waitRuntime) error {
	target, err := validateWaitOptions(&opts)
	if err != nil {
		return err
	}
	if err := preflightGh(ctx); err != nil {
		return err
	}
	allowFail := make(map[string]bool)
	for _, name := range opts.allowFail {
		allowFail[name] = true
	}
	w := &waiter{
		opts:           opts,
		rt:             rt,
		stderr:         stderr,
		target:         target,
		allowFail:      allowFail,
		jobCache:       make(map[int64]jobClassification),
		rerunAttempted: make(map[int64]bool),
	}
	head, err := w.resolveHead(ctx)
	if err != nil {
		return err
	}
	w.headSHA = head
	res, err := w.wait(ctx)
	if err != nil {
		return err
	}
	if err := writeResult(stdout, res, opts.jsonOut); err != nil {
		return err
	}
	switch res.Result {
	case resultFail:
		return &waitExitError{code: exitCodeFail, msg: fmt.Sprintf("ci wait: %d check(s) failed: %s", len(res.Failed), failedNames(res.Failed))}
	case resultNotAcquired:
		return &waitExitError{code: exitCodeNotAcquired, msg: fmt.Sprintf("ci wait: no check failed, but %d never ran because no runner picked them up: %s", len(w.unrunChecks(res)), failedNames(w.unrunChecks(res)))}
	case resultTimeout:
		return &waitExitError{code: exitCodeTimeout, msg: fmt.Sprintf("ci wait: timed out after %s with %d check(s) pending", opts.timeout, len(res.Pending))}
	default:
		return nil
	}
}
