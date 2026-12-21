// Fork-only tests for the `rush result` command (result.go).
// Revert-check comments state which product change each test catches.

package reports

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"
	"unicode/utf8"

	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdtest"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	warnEnv    = `{"session_id":"s2","exit_reason":"stop","final_text":"","warnings":["final_text is empty and no tools were called this turn.","reduction-loss: final_text is 0 chars."]}`
	warnErrEnv = `{"session_id":"s2","exit_reason":"stop","final_text":"","error":"Provider X stopped sending streaming data","warnings":["final_text is empty and no tools were called this turn."]}`
	minEnv     = `{"exit_reason":"stop"}`
)

// newResultHarness builds a fresh result command sharing resultCmd's
// RunE and flag set, so flag state never leaks between tests that may
// run concurrently.
func newResultHarness(t *testing.T) (*cobra.Command, *bytes.Buffer) {
	t.Helper()
	var buf bytes.Buffer
	cmd := &cobra.Command{Use: "result", RunE: resultCmd.RunE, SilenceUsage: true}
	addResultFlags(cmd)
	cmd.SetOut(&buf)
	cmd.SetErr(io.Discard)
	return cmd, &buf
}

func writeEnv(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
	return path
}

// Revert-check: any future encoding conversion / codepage-aware writer
// would corrupt Cyrillic; the raw-passthrough guarantee is what the
// acceptance criterion "no failures at any console codepage" rests on.
func TestResultTextCyrillic(t *testing.T) {
	cmd, buf := newResultHarness(t)
	path := writeEnv(t, "cyr.out", cmdtest.CyrillicEnvelope)
	cmd.SetArgs([]string{path})
	require.NoError(t, cmd.Execute())

	out := buf.String()
	assert.Contains(t, out, "Проверено: замечаний нет.")
	assert.True(t, utf8.Valid(buf.Bytes()))
	assert.Contains(t, out, "exit reason: end_turn")
	assert.Contains(t, out, "usage: 120 tokens")
	assert.Contains(t, out, "duration: 1m5s")
}

// Revert-check: text mode must not hide warnings/error when final_text
// is empty.
func TestResultTextEmptyFinalTextWithWarnings(t *testing.T) {
	cmd, buf := newResultHarness(t)
	path := writeEnv(t, "warn.out", warnErrEnv)
	cmd.SetArgs([]string{path})
	require.NoError(t, cmd.Execute())

	out := buf.String()
	assert.Contains(t, out, "final text:")
	assert.Contains(t, out, "(empty)")
	assert.Contains(t, out, "- final_text is empty and no tools were called this turn.")
	assert.Contains(t, out, "error: Provider X stopped sending streaming data")

	cmd2, buf2 := newResultHarness(t)
	path2 := writeEnv(t, "warn2.out", warnEnv)
	cmd2.SetArgs([]string{path2})
	require.NoError(t, cmd2.Execute())
	assert.Contains(t, buf2.String(), "- reduction-loss: final_text is 0 chars.")
}

// Revert-check: an envelope with omitted fields must render, not panic.
func TestResultTextMinimal(t *testing.T) {
	cmd, buf := newResultHarness(t)
	path := writeEnv(t, "min.out", minEnv)
	cmd.SetArgs([]string{path})
	require.NoError(t, cmd.Execute())

	out := buf.String()
	assert.Contains(t, out, "exit reason: stop")
	assert.Contains(t, out, "(empty)")
	assert.NotContains(t, out, "warnings:")
}

// Revert-check: --json must not re-marshal/reorder/re-encode the
// envelope; scripts diff the bytes.
func TestResultJSONPassthrough(t *testing.T) {
	cmd, buf := newResultHarness(t)
	// No trailing newline on purpose: the bytes must be written back
	// exactly as stored.
	path := writeEnv(t, "raw.out", cmdtest.CyrillicEnvelope)
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	require.False(t, bytes.HasSuffix(raw, []byte("\n")))
	cmd.SetArgs([]string{path, "--json"})
	require.NoError(t, cmd.Execute())
	assert.True(t, bytes.Equal(buf.Bytes(), raw))
}

// Revert-check: --review mode scoping — only verdict and review text,
// never the executor's final_text or the text-mode labels.
func TestResultReview(t *testing.T) {
	cmd, buf := newResultHarness(t)
	path := writeEnv(t, "cyr.out", cmdtest.CyrillicEnvelope)
	cmd.SetArgs([]string{path, "--review"})
	require.NoError(t, cmd.Execute())

	out := buf.String()
	assert.Contains(t, out, "verdict: pass")
	assert.Contains(t, out, "Замечаний нет, изменения точны.")
	assert.NotContains(t, out, "Проверено")
	assert.NotContains(t, out, "exit reason")
}

// Revert-check: an envelope without a review prints nothing and still
// exits 0 (nil error).
func TestResultReviewEmpty(t *testing.T) {
	cmd, buf := newResultHarness(t)
	path := writeEnv(t, "min.out", minEnv)
	cmd.SetArgs([]string{path, "--review"})
	require.NoError(t, cmd.Execute())
	assert.Empty(t, buf.String())
}

// Revert-check: raw-string contract for scripts — the field value is
// written without quotes, plus exactly one trailing newline.
func TestResultFieldString(t *testing.T) {
	cmd, buf := newResultHarness(t)
	path := writeEnv(t, "cyr.out", cmdtest.CyrillicEnvelope)
	cmd.SetArgs([]string{path, "--field", "final_text"})
	require.NoError(t, cmd.Execute())
	assert.Equal(t, "Проверено: замечаний нет.\n", buf.String())
}

// Revert-check: non-string fields render as JSON, not Go syntax.
func TestResultFieldNonString(t *testing.T) {
	cmd, buf := newResultHarness(t)
	path := writeEnv(t, "cyr.out", cmdtest.CyrillicEnvelope)
	cmd.SetArgs([]string{path, "--field", "usage"})
	require.NoError(t, cmd.Execute())
	var m map[string]any
	require.NoError(t, json.Unmarshal(buf.Bytes(), &m))
	assert.Contains(t, buf.String(), "delta_tokens")

	cmd2, buf2 := newResultHarness(t)
	path2 := writeEnv(t, "warn.out", warnEnv)
	cmd2.SetArgs([]string{path2, "--field", "warnings"})
	require.NoError(t, cmd2.Execute())
	var arr []any
	require.NoError(t, json.Unmarshal(buf2.Bytes(), &arr))
	assert.Len(t, arr, 2)
}

// Revert-check: an absent field must fail loudly, not silently print
// an empty line.
func TestResultFieldMissing(t *testing.T) {
	cmd, _ := newResultHarness(t)
	path := writeEnv(t, "cyr.out", cmdtest.CyrillicEnvelope)
	cmd.SetArgs([]string{path, "--field", "nope"})
	err := cmd.Execute()
	require.Error(t, err)
	assert.Contains(t, err.Error(), `"nope"`)
	assert.Contains(t, err.Error(), "not found in envelope")
}

// Revert-check: a missing envelope must exit non-zero, never render
// garbage.
func TestResultMissingEnvelope(t *testing.T) {
	cmd, _ := newResultHarness(t)
	cmd.SetArgs([]string{filepath.Join(t.TempDir(), "absent.out")})
	assert.Error(t, cmd.Execute())
}

// Revert-check: --json, --review, --history and --field are mutually exclusive;
// the conflict must error instead of picking one silently.
func TestResultConflictingModes(t *testing.T) {
	cmd, _ := newResultHarness(t)
	path := writeEnv(t, "cyr.out", cmdtest.CyrillicEnvelope)
	cmd.SetArgs([]string{path, "--json", "--review"})
	err := cmd.Execute()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "mutually exclusive")
}

func TestResultHistoryListsArchivedEnvelopes(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "s2.20250304T050607.000000000Z.out"), []byte(`{"exit_reason":"stop","review_verdict":"pass"}`), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "s2.20250304T060607.000000000Z.out"), []byte(`{"exit_reason":"end_turn","review_verdict":"fail"}`), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "s2.UNRELATED.out"), []byte(`not json`), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "s2.20250304T070607.000000000Z.out"), []byte(`not json`), 0o644))
	var buf bytes.Buffer
	require.NoError(t, writeResultHistoryFromDir(&buf, dir, "s2"))
	assert.Equal(t, "20250304T050607.000000000Z\texit_reason=stop\treview_verdict=pass\n20250304T060607.000000000Z\texit_reason=end_turn\treview_verdict=fail\n20250304T070607.000000000Z\tunreadable\n", buf.String())
}

func TestResultHistoryNoArchives(t *testing.T) {
	err := writeResultHistoryFromDir(io.Discard, t.TempDir(), "absent")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no archived envelopes")
}

// Revert-check: guards accidental flag renames that would break
// scripts relying on --json/--review/--field/--history.
func TestResultMutualFlagHelper(t *testing.T) {
	cmd := &cobra.Command{Use: "result"}
	addResultFlags(cmd)
	names := make(map[string]bool)
	cmd.Flags().VisitAll(func(f *pflag.Flag) { names[f.Name] = true })
	assert.Len(t, names, 6)
	assert.True(t, names["check-capture"])
	assert.True(t, names["json"])
	assert.True(t, names["review"])
	assert.True(t, names["field"])
	assert.True(t, names["history"])
	assert.True(t, names["reconstruct"])
}

// RUSH-GUARD-REVIEW defect 2: a failed reviewer pass has no verdict —
// text mode and --review mode must print `review: not run (<reason>)`
// instead of a verdict line. Envelopes with a real verdict keep their
// existing rendering (TestResultReview above).
func TestResultReviewNotRun(t *testing.T) {
	env := `{"session_id":"s9","exit_reason":"stop","final_text":"answer","review_verdict":"error","review_error":"reviewer pass failed: bad request: The max_tokens parameter is illegal"}`

	cmd, buf := newResultHarness(t)
	path := writeEnv(t, "notrun.out", env)
	cmd.SetArgs([]string{path})
	require.NoError(t, cmd.Execute())
	out := buf.String()
	assert.Contains(t, out, "review: not run (reviewer pass failed: bad request: The max_tokens parameter is illegal)")
	assert.NotContains(t, out, "review verdict:")

	cmd, buf = newResultHarness(t)
	cmd.SetArgs([]string{path, "--review"})
	require.NoError(t, cmd.Execute())
	assert.Contains(t, buf.String(), "review: not run (reviewer pass failed: bad request: The max_tokens parameter is illegal)")
	assert.NotContains(t, buf.String(), "verdict:")
}
