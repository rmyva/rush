// Fork-only file: the `rush result` command. Prints a run's result
// envelope (see app.RunResult) as readable text, raw JSON, the review
// section, or a single field. The default path is pure file reads;
// --reconstruct additionally reads the session store (read-only) and
// runs read-only git in the session's worktree. Nothing is ever
// written to disk.

package reports

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	cliout "github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit/out"
	"github.com/spf13/cobra"
)

var resultCmd = &cobra.Command{
	Use:   "result <session-id|path>",
	Short: "Print a run's result envelope as readable text, JSON, review, or a single field",
	Long: `Print a run's result envelope as readable text, JSON, the review, or one field.

The argument is either a session id — looked up as
<main-checkout>/.rush/stdin/<id>.out via ` + "`git rev-parse --git-common-dir`" + `,
so it resolves from inside a linked worktree too — or a direct path to
an envelope file. Use --history with a session id to list timestamped
archived envelopes with their exit reason and review verdict.

By default the envelope is rendered as readable text: exit reason,
error, final text, review verdict and review, warnings, brief usage
and duration. The default read is the NEWEST attempt: the latest
<id>.out file; when the read envelope is an archive, or its mtime
predates the newest archived attempt (a newer run started but never
wrote a latest envelope), a STALE line is printed and --field stale
reports true. Fresh envelopes print no STALE line. The line goes to
STDOUT in text mode and to STDERR in --json mode (whose stdout stays
byte-exact passthrough and is never annotated); the JSON key "stale"
(present only when true) follows the same rule.

Limitation (hard kill): archive stamps are written only when a later
attempt finishes. When the newest run was killed before it could
finish, no archive stamp exists and the previous envelope is reported
fresh even though a newer run started. The session lock file does not
close this gap: it records no durable run-start time (acquired_at in
"rush sessions locks" is just the heartbeat-touched mtime) and lock
files legitimately persist between turns and after crashes, so a lock
file's presence does not prove a run is in flight.

--reconstruct rebuilds a minimal envelope for a session whose driver
is gone (e.g. after a crash): it reads the session store (read-only,
no migrations) for the session row, the top-level session's newest
assistant text (capped at 4000 chars, field last_text) and the
session's usage totals, and the session's worktree (its recorded
workspace_root, or <main>/worktrees/<session-id>) for git status
changed files (added/modified/deleted/renamed). It writes nothing
anywhere and marks the output reconstructed: true, stating plainly
what could not be established, e.g. "exit_reason: unknown (driver
gone)". It is explicit-flag only: reconstruction never runs
automatically.

Output is always raw UTF-8 bytes on stdout regardless of
the Windows console code page. Exit code 0 when the envelope was read;
non-zero when it was not found or is not valid JSON.

` + "`rush result`" + ` --history needs no database, session store or network and
writes nothing to disk (--reconstruct reads the session store and runs
read-only git in the session's worktree, still writing nothing). It
pairs with ` + "`rush run --worktree`" + ` (which stores
the latest envelope at <main>/.rush/stdin/<session>.out and archives
previous runs there) and with
` + "`rush run --findings-from`" + ` (which feeds the latest envelope back into
a new run).

Strict invocation-owned capture mode:
  rush result <full-session-id> --check-capture <attempt.out> [--json]
Use only the exact capture owned by that invocation. Mirror bytes are for
diagnosis only, and freshness is always unverified; matching bytes do not
prove latest output. A top-level awaiting_answer is surfaced as a pause and
never resumed. Checked-mode exit classifies capture readability, not run or
review success; invalid arguments exit 2.`,
	Example: `  rush result s1-review                    # human-readable text
  rush result s1-review --history           # timestamped archived runs
  rush result s1-review --reconstruct       # rebuild after the driver is gone
  rush result s1-review --review             # verdict + review only
  rush result s1-review --field final_text   # raw final_text for scripting
  rush result s1-review --json | jq .exit_reason
  rush result /abs/path/envelope.out         # explicit file
  rush result s1-review --check-capture attempt.out # strict invocation capture`,
	Args: func(cmd *cobra.Command, args []string) error {
		if cmd.Flags().Lookup("check-capture") != nil && cmd.Flags().Lookup("check-capture").Changed {
			if len(args) != 1 {
				return checkedArgumentError{"--check-capture requires exactly one full session ID"}
			}
			return nil
		}
		return cobra.ExactArgs(1)(cmd, args)
	},
	RunE:         runResultCmd,
	SilenceUsage: true,
}

// addResultFlags registers result's flags. Kept as a named helper so
// tests can build a fresh command with the same flag set.
func addResultFlags(c *cobra.Command) {
	c.Flags().String("check-capture", "", "Strictly check this invocation-owned capture file against the full session ID argument.")
	c.SetFlagErrorFunc(resultFlagError)
	c.Flags().Bool("json", false, "Write the envelope bytes to stdout exactly as stored (no re-formatting, no re-encoding).")
	c.Flags().Bool("review", false, "Write only the reviewer verdict and the review text (nothing when the envelope has neither).")
	c.Flags().String("field", "", "Write one envelope field's value; strings are written raw (no quotes), other types as JSON. Fails when the field is absent.")
	c.Flags().Bool("history", false, "List timestamped archived envelopes for this session with exit reason and review verdict.")
	c.Flags().Bool("reconstruct", false, "Rebuild a minimal envelope for a session whose driver is gone from the session store and the session worktree's git status (read-only; exit reason, review, warnings and duration cannot be established).")
}

func runResultCmd(cmd *cobra.Command, args []string) error {
	asJSON, _ := cmd.Flags().GetBool("json")
	asReview, _ := cmd.Flags().GetBool("review")
	history, _ := cmd.Flags().GetBool("history")
	field, _ := cmd.Flags().GetString("field")
	capture, _ := cmd.Flags().GetString("check-capture")
	reconstruct, _ := cmd.Flags().GetBool("reconstruct")
	if cmd.Flags().Lookup("check-capture").Changed {
		if asReview || history || field != "" || reconstruct {
			return checkedArgumentError{"--check-capture is incompatible with --review, --history, --field and --reconstruct"}
		}
		return runCheckedResult(cmd, args[0], capture, asJSON)
	}
	set := 0
	for _, b := range []bool{asJSON, asReview, history, reconstruct} {
		if b {
			set++
		}
	}
	if field != "" {
		set++
	}
	// --json is allowed with --reconstruct (it selects the JSON rendering of
	// the reconstructed envelope), but with nothing else.
	if set > 1 && !(asJSON && reconstruct && set == 2) {
		return fmt.Errorf("--json, --review, --history, --field and --reconstruct are mutually exclusive")
	}
	out := cmd.OutOrStdout()
	if reconstruct {
		if strings.ContainsAny(args[0], `/\\*?[]`) || args[0] == "." || args[0] == ".." {
			return fmt.Errorf("--reconstruct requires a session id, not an envelope path")
		}
		return runResultReconstruct(cmd, args[0], asJSON)
	}
	if history {
		if strings.ContainsAny(args[0], `/\\*?[]`) || args[0] == "." || args[0] == ".." {
			return fmt.Errorf("--history requires a session id, not an envelope path")
		}
		return writeResultHistory(out, args[0])
	}
	path, err := cliout.ResolveEnvelopePath(args[0])
	if err != nil {
		return err
	}
	raw, env, m, err := cliout.LoadEnvelope(path)
	if err != nil {
		return err
	}
	// Freshness: the envelope just read is stale when it is an archive or
	// predates the newest archive stamp (see result_reconstruct.go for the
	// mechanism). Text mode prints a STALE line; --field exposes the key
	// "stale" (true only). --json stays byte-exact passthrough and never
	// annotates.
	staleInfo := resultStalenessFor(path)
	if staleInfo.Stale {
		m["stale"] = true
	}
	switch {
	case asJSON:
		// --json stays byte-exact passthrough: the STALE line goes to
		// STDERR, never to stdout.
		if staleInfo.Stale {
			fmt.Fprintf(cmd.ErrOrStderr(), "STALE: %s\n", staleInfo.Reason)
		}
		// Bytes pass through unchanged: valid UTF-8 in the file stays
		// valid UTF-8 on stdout on every platform, including Windows
		// consoles configured with a legacy code page (cp1252 etc.).
		// Go performs no ANSI/OEM transcoding on os.Stdout.
		_, err := out.Write(raw)
		return err
	case asReview:
		// RUSH-GUARD-REVIEW defect 2: a failed reviewer pass has no
		// verdict — say why it did not run instead of a verdict line.
		if env.ReviewError != "" {
			fmt.Fprintf(out, "review: not run (%s)\n", env.ReviewError)
		} else if env.ReviewVerdict != "" {
			fmt.Fprintf(out, "verdict: %s\n", env.ReviewVerdict)
		}
		if env.Review != "" {
			fmt.Fprintf(out, "%s\n", env.Review)
		}
		return nil
	case field != "":
		v, ok := m[field]
		if !ok {
			return fmt.Errorf("field %q not found in envelope %s", field, path)
		}
		if s, isStr := v.(string); isStr {
			// Raw string value, no quoting: scripts slice this directly.
			fmt.Fprintf(out, "%s\n", s)
			return nil
		}
		b, err := json.Marshal(v)
		if err != nil {
			return fmt.Errorf("cannot render field %q of envelope %s: %w", field, path, err)
		}
		fmt.Fprintf(out, "%s\n", b)
		return nil
	default:
		if staleInfo.Stale {
			fmt.Fprintf(out, "STALE: %s\n", staleInfo.Reason)
		}
		writeResultText(out, env, m)
		return nil
	}
}

func writeResultHistory(w io.Writer, sessionID string) error {
	root, err := cliout.MainCheckoutRoot()
	if err != nil {
		return err
	}
	dir := filepath.Join(root, ".rush", "stdin")
	return writeResultHistoryFromDir(w, dir, sessionID)
}

func writeResultHistoryFromDir(w io.Writer, dir, sessionID string) error {
	matches, err := filepath.Glob(filepath.Join(dir, sessionID+".*.out"))
	if err != nil {
		return err
	}
	if len(matches) == 0 {
		return fmt.Errorf("no archived envelopes for session %q", sessionID)
	}
	sort.Strings(matches)
	found := false
	for _, path := range matches {
		stamp := strings.TrimSuffix(strings.TrimPrefix(filepath.Base(path), sessionID+"."), ".out")
		if !isResultHistoryTimestamp(stamp) {
			continue
		}
		found = true
		_, env, _, err := cliout.LoadEnvelope(path)
		if err != nil {
			fmt.Fprintf(w, "%s\tunreadable\n", stamp)
			continue
		}
		fmt.Fprintf(w, "%s\texit_reason=%s\treview_verdict=%s\n", stamp, env.ExitReason, env.ReviewVerdict)
	}
	if !found {
		return fmt.Errorf("no archived envelopes for session %q", sessionID)
	}
	return nil
}

func isResultHistoryTimestamp(stamp string) bool {
	parsed, err := time.Parse("20060102T150405.000000000Z", stamp)
	return err == nil && parsed.UTC().Format("20060102T150405.000000000Z") == stamp
}

// All writes are raw UTF-8 bytes via fmt.Fprintf: no encoding layer
// exists between the envelope's strings and stdout, so Cyrillic and
// any other Unicode survive on Windows regardless of the console code
// page.
func writeResultText(w io.Writer, env *app.RunResult, m map[string]any) {
	var buf bytes.Buffer
	if env.SessionID != "" {
		fmt.Fprintf(&buf, "session: %s\n", env.SessionID)
	}
	fmt.Fprintf(&buf, "exit reason: %s\n", env.ExitReason)
	if env.Error != "" {
		fmt.Fprintf(&buf, "error: %s\n", env.Error)
	}
	buf.WriteString("\nfinal text:\n")
	if body := strings.TrimSpace(env.FinalText); body != "" {
		buf.WriteString(env.FinalText)
		if !strings.HasSuffix(env.FinalText, "\n") {
			buf.WriteString("\n")
		}
	} else {
		buf.WriteString("(empty)\n")
	}
	if env.ReviewError != "" {
		// RUSH-GUARD-REVIEW defect 2: a failed reviewer pass has no
		// verdict — say so instead of a verdict line.
		buf.WriteString("\n")
		fmt.Fprintf(&buf, "review: not run (%s)\n", env.ReviewError)
	} else if env.ReviewVerdict != "" {
		buf.WriteString("\n")
		fmt.Fprintf(&buf, "review verdict: %s\n", env.ReviewVerdict)
	}
	if env.Review != "" {
		buf.WriteString("review:\n")
		buf.WriteString(env.Review)
		if !strings.HasSuffix(env.Review, "\n") {
			buf.WriteString("\n")
		}
	}
	if len(env.Warnings) > 0 {
		buf.WriteString("\nwarnings:\n")
		for _, warn := range env.Warnings {
			fmt.Fprintf(&buf, "- %s\n", warn)
		}
	}
	// last_text: the model's last written words when final_text is empty
	// (run timed out or ended on a tool_call before composing a reply).
	if env.LastText != "" {
		buf.WriteString("\nlast text:\n")
		buf.WriteString(env.LastText)
		if !strings.HasSuffix(env.LastText, "\n") {
			buf.WriteString("\n")
		}
	}
	// Synthesized envelope (empty-stdout --worktree attempt): the writer
	// contract (run_worktree.go) is {exit_reason, exit_code, stderr_tail,
	// session_id, synthesized}. Those last two fields have no app.RunResult
	// counterpart, so they are read from the raw envelope map.
	if m["synthesized"] == true {
		buf.WriteString("\nsynthesized: true (no stdout; record written by the --worktree mirror writer)\n")
		if tail, _ := m["stderr_tail"].(string); tail != "" {
			buf.WriteString("stderr tail:\n")
			buf.WriteString(tail)
			if !strings.HasSuffix(tail, "\n") {
				buf.WriteString("\n")
			}
		}
	}
	if env.ChangedFiles != nil {
		files := *env.ChangedFiles
		fmt.Fprintf(&buf, "\nchanged files: %d\n", len(files))
		for i, f := range files {
			if i >= 5 {
				fmt.Fprintf(&buf, "- ... %d more\n", len(files)-5)
				break
			}
			if f.From != "" {
				fmt.Fprintf(&buf, "- %s %s (from %s)\n", f.Status, f.Path, f.From)
			} else {
				fmt.Fprintf(&buf, "- %s %s\n", f.Status, f.Path)
			}
		}
	}
	if len(env.DeletedFiles) > 0 {
		fmt.Fprintf(&buf, "\ndeleted files: %d\n", len(env.DeletedFiles))
		for i, p := range env.DeletedFiles {
			if i >= 5 {
				fmt.Fprintf(&buf, "- ... %d more\n", len(env.DeletedFiles)-5)
				break
			}
			fmt.Fprintf(&buf, "- %s\n", p)
		}
	}
	buf.WriteString("\n")
	fmt.Fprintf(&buf, "usage: %d tokens, $%s this run",
		env.Usage.DeltaTokens,
		strconv.FormatFloat(env.Usage.DeltaCostUSD, 'f', -1, 64))
	if s := env.Usage.Session; s != nil {
		fmt.Fprintf(&buf, ", $%s / %d tokens session total",
			strconv.FormatFloat(s.CostUSD, 'f', -1, 64), s.TotalTokens)
	}
	humanized := (time.Duration(env.DurationMs) * time.Millisecond).String()
	fmt.Fprintf(&buf, " duration: %s\n", humanized)

	// The payload is written as raw UTF-8 bytes; valid UTF-8 in the
	// envelope stays valid UTF-8 on stdout on every platform, no
	// code-page conversion involved.
	if !utf8.Valid(buf.Bytes()) {
		// Defensive: cannot happen with JSON-decoded strings, but a
		// non-UTF-8 payload must never be silently transcoded.
		w.Write([]byte("(envelope contains invalid UTF-8)\n"))
		return
	}
	w.Write(buf.Bytes())
}

// NewResultCmd returns the rush resultCmd command tree, registering its flags and children
// exactly once (former package init body; lane K2 of the sprint0 cmd split
// removed package init registration). The command object itself is a package
// var that only this constructor mutates.
var newResultCmdOnce sync.Once

func NewResultCmd() *cobra.Command {
	newResultCmdOnce.Do(func() {
		addResultFlags(resultCmd)
	})
	cmd := cmdkit.DeepFreshCmd(resultCmd)
	// DeepFreshCmd does not copy the unexported flag-error handler.
	cmd.SetFlagErrorFunc(resultFlagError)
	return cmd
}

// resultFlagError types every flag-parse failure of `result` as an invalid
// argument (exit 2) instead of the generic exit-1 path.
func resultFlagError(_ *cobra.Command, err error) error {
	return checkedArgumentError{"invalid result flag: " + err.Error()}
}
