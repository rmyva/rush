package run

// `rush run --help` is the operator's only in-terminal documentation of the
// reviewer pass, and it is prose: no compiler, schema or wire check keeps it
// true. This test pins the contract both an operator and a wrapper reading
// `--json` depend on — the envelope carries the parsed verdict
// `review_verdict` beside `review`, the reviewer turn holds a read-only
// toolset, and the verdict is by default an opinion that does not change
// the exit code.
//
// A regression here is not a typo: it is the help going back to describing
// the reviewer as a slot with a full write+shell toolset whose verdict
// silently decided a run's fate — exactly what the reviewer-pass verification
// work (#1165) removed. Revert-check: restoring the old paragraph (only
// "review", no read-only toolset, no unverified/unparsed/error states, no
// "does not change the exit code") makes every assertion below fail.
//
// Note the phrasing: the fact must be carried by a phrase short enough to
// survive cobra's wrapping on an 80-column terminal. "does not change the
// exit code" is 29 characters and the wire split it across two lines, so the
// substring never appeared contiguously and the collapsed oneLine() assertion
// could not catch it. The wording keeps "does not change the exit code" (29
// characters) together on a single wire line.

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func oneLine(s string) string { return strings.Join(strings.Fields(s), " ") }

func TestRunHelp_DocumentsReviewerVerdictAndReadOnly(t *testing.T) {
	long := oneLine(NewRunCmd().Long)
	require.Contains(t, long, "review_verdict")
	require.Contains(t, long, "read-only")
	require.Contains(t, long, "unverified")
	require.Contains(t, long, "unparsed")
	require.Contains(t, long, "pass_with_notes")
	require.Contains(t, long, "does not change the exit code")
}

// Task #267 (lane helps, fix round 1): the reviewer bullet's "never
// auto-selected" statement must be scoped to the run's TOP-LEVEL role — the
// automatic review pass (Reviewer auto-pass) genuinely runs on the Reviewer
// model without being requested, so "Never auto-selected anywhere" was
// self-contradictory. It also must state the --fail-on-review exit mapping
// (run.go: verdict "fail" + --fail-on-review -> exit 3; other verdicts and a
// failed run keep their own exit codes). Revert-check: restoring "Never
// auto-selected anywhere" or dropping the "--fail-on-review a \"fail\""
// sentence turns the assertions red.
func TestRunHelp_ReviewerScopeStatementAndFailOnReview(t *testing.T) {
	long := oneLine(NewRunCmd().Long)
	require.Contains(t, long, "Never auto-selected as a run's top-level role")
	require.NotContains(t, long, "Never auto-selected anywhere")
	require.Contains(t, long, "different mechanism")
	require.Contains(t, long, `With --fail-on-review a "fail" verdict maps the run's exit to code 3`)
}

// TestRunHelp_ExitCodePhraseSurvivesWrapping pins the help text the way an
// operator actually sees it: cobra (and then the terminal) re-wraps Long to the
// terminal width, so a phrase that straddles a source line break can be split
// again on the wire even though oneLine(L) — which collapses every newline —
// sees it whole. This therefore asserts on the RAW text: the phrase must sit
// on ONE source line, with no line break inside it.
func TestRunHelp_ExitCodePhraseSurvivesWrapping(t *testing.T) {
	long := NewRunCmd().Long
	require.Contains(t, long, "does not change the exit code",
		"the phrase must stay contiguous on one source line; cobra re-wraps Long to the terminal width, so a phrase split across two source lines can be split again on the wire")
}

// The --json bullet must not claim the exit code is always the executor's:
// --fail-on-review applies in JSON mode too (run.go). Revert-check: dropping
// the "unless --fail-on-review" clause turns this red.
func TestRunHelp_JSONBulletExitCodeMentionsFailOnReview(t *testing.T) {
	long := oneLine(NewRunCmd().Long)
	require.Contains(t, long, `code stays the executor's unless --fail-on-review maps a "fail" verdict to code 3`)
}

func TestRunHelp_DocumentsRateLimitedExit(t *testing.T) {
	long := oneLine(NewRunCmd().Long)
	require.Contains(t, long, `exit_reason "rate_limited"`)
	require.Contains(t, long, "retry_after_seconds")
	require.Contains(t, long, "code 1")
	require.Contains(t, long, "bounded spread")
}

// TestRunHelp_MentionsIncompleteStreamExitReason pins the help prose for the
// incomplete-stream exit: an operator reading `rush run --help` must learn
// that a provider stream closing without a finish reason is retried within
// the stream_stall_retries budget and that exhausting it surfaces
// exit_reason "incomplete_stream".
func TestRunHelp_MentionsIncompleteStreamExitReason(t *testing.T) {
	long := oneLine(NewRunCmd().Long)
	require.Contains(t, long, "incomplete_stream")
	require.Contains(t, long, "stream_stall_retries")
}
