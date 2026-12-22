package ci

import (
	"encoding/json"
	"fmt"
	"io"
)

const (
	resultPass    = "pass"
	resultFail    = "fail"
	resultTimeout = "timeout"
	// resultNotAcquired: nothing failed, but some jobs never ran.
	resultNotAcquired = "not_acquired"

	outcomeOK             = "ok"
	outcomeFailed         = "failed"
	outcomeAllowedFailure = "allowed_failure"
	outcomeNotAcquired    = "not_acquired"
	outcomePending        = "pending"

	exitCodeFail = 1
	// exitCodeNotAcquired keeps "never ran" apart from both pass and fail.
	exitCodeNotAcquired = 3
	exitCodeTimeout     = 124
)

// resultCheck is one check run in the final result.
type resultCheck struct {
	Name       string `json:"name"`
	Status     string `json:"status,omitempty"`
	Conclusion string `json:"conclusion"`
	Outcome    string `json:"outcome"`
	URL        string `json:"url,omitempty"`
	RunID      int64  `json:"run_id,omitempty"`
}

// rerunRecord reports one gh run rerun attempt.
type rerunRecord struct {
	RunID int64  `json:"run_id"`
	OK    bool   `json:"ok"`
	Error string `json:"error,omitempty"`
}

// waitResult is the structured result of one ci wait run.
type waitResult struct {
	Result          string        `json:"result"`
	Target          string        `json:"target"`
	HeadSHA         string        `json:"head_sha"`
	Repo            string        `json:"repo,omitempty"`
	Polls           int           `json:"polls"`
	Checks          []resultCheck `json:"checks"`
	Failed          []resultCheck `json:"failed"`
	AllowedFailures []resultCheck `json:"allowed_failures"`
	NotAcquired     []resultCheck `json:"not_acquired"`
	Pending         []resultCheck `json:"pending,omitempty"`
	Reruns          []rerunRecord `json:"reruns,omitempty"`
}

// waitExitError carries the explicit process exit code of a failed or
// timed-out wait (1, 3 and 124).
type waitExitError struct {
	code int
	msg  string
}

func (e *waitExitError) Error() string { return e.msg }

func (e *waitExitError) ExitCode() int { return e.code }

// writeResult prints the final result as JSON or stable human lines.
func writeResult(w io.Writer, r waitResult, asJSON bool) error {
	if asJSON {
		b, err := json.Marshal(r)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(w, string(b))
		return err
	}
	var firstErr error
	line := func(format string, args ...any) {
		if _, err := fmt.Fprintf(w, format+"\n", args...); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	line("result: %s", r.Result)
	line("target: %s", r.Target)
	line("head_sha: %s", r.HeadSHA)
	if r.Repo != "" {
		line("repo: %s", r.Repo)
	}
	var ok, failed, allowed, na, pending int
	for _, c := range r.Checks {
		switch c.Outcome {
		case outcomeOK:
			ok++
		case outcomeFailed:
			failed++
		case outcomeAllowedFailure:
			allowed++
		case outcomeNotAcquired:
			na++
		case outcomePending:
			pending++
		}
	}
	line("polls: %d", r.Polls)
	line("checks: %d total: %d ok, %d failed, %d allowed_failure, %d not_acquired, %d pending",
		len(r.Checks), ok, failed, allowed, na, pending)
	if len(r.Failed) > 0 {
		line("failed:")
		for _, c := range r.Failed {
			if c.URL != "" {
				line("  - %s (%s) %s", c.Name, c.Conclusion, c.URL)
			} else {
				line("  - %s (%s)", c.Name, c.Conclusion)
			}
		}
	}
	if len(r.AllowedFailures) > 0 {
		line("allowed_failure:")
		for _, c := range r.AllowedFailures {
			if c.URL != "" {
				line("  - %s (%s) %s", c.Name, c.Conclusion, c.URL)
			} else {
				line("  - %s (%s)", c.Name, c.Conclusion)
			}
		}
	}
	if len(r.NotAcquired) > 0 {
		line("not_acquired:")
		for _, c := range r.NotAcquired {
			tail := ""
			if c.URL != "" {
				tail = " " + c.URL
			}
			if c.RunID > 0 {
				tail += fmt.Sprintf(" (run %d)", c.RunID)
			}
			line("  - %s (%s)%s", c.Name, c.Conclusion, tail)
		}
	}
	if len(r.Pending) > 0 {
		line("pending:")
		for _, c := range r.Pending {
			line("  - %s (%s)", c.Name, c.Status)
		}
	}
	if len(r.Reruns) > 0 {
		line("reruns:")
		for _, rr := range r.Reruns {
			if rr.OK {
				line("  - run %d: ok", rr.RunID)
			} else {
				line("  - run %d: failed: %s", rr.RunID, rr.Error)
			}
		}
	}
	return firstErr
}
