// Package wait implements the top-level `rush wait` command: a strictly
// read-only blocker that returns once named sessions have finished. It is
// for the orchestrating parent process that started the lanes; a lane's
// own agent must never call it.
package wait

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/PHPCraftdream/rush/internal/serve/cmd/admin/reports"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/sessions/sesskit"
	sessobs "github.com/PHPCraftdream/rush/internal/serve/cmd/sessions/sessobs"
	"github.com/spf13/cobra"
)

// waitPollInterval is the internal poll cadence. It is deliberately not a
// flag: every re-read is a batched, strictly read-only pass, so two seconds
// bounds detection latency without loading the store.
const waitPollInterval = 2 * time.Second

var waitCmd = &cobra.Command{
	Use:   "wait <session-id>...",
	Short: "Block until sessions have finished — driver exited and batch work terminal",
	Long: `Block until the named sessions have finished, then print each finished
session's result envelope (the same rendering "rush result <id>" gives).

WHAT IS WAITED FOR. A session counts as done when BOTH hold: (1) the
shared session-activity classifier reports no live work — no held
session lock, no live "rush run" driver marker, no live delegations,
no running jobs, and no unreadable live-work facts; and
(2) the shared batch live reader reports the session's batch work
terminal and readable. The two readers are the exact ones "sessions
status" uses, evaluated in one batched pass per store per poll, so
this command never re-derives liveness with its own logic. A crashed
session is done. So is a session whose "rush run" was killed while its
work was open (state "driver died"): nothing runs that work until the
session is continued, so waiting for it would never end. A wake
schedule without a live driver is a plan, not running work. A recorded ended_reason alone is NOT
trusted as proof of completion — the classifier only reports an end
when no live work or crash fact outranks it. An already-done session
returns at once, and an idle session with no live work and no
recorded end also counts as done (nothing is running it). A read
failure (for example an unreadable store) means NOT done: the command
keeps waiting rather than guessing.

MODES. By default every named session must be done before the command
returns (--all). With --any it returns as soon as AT LEAST ONE named
session is done. --any and --all are mutually exclusive.

TIMEOUT. --timeout caps the total wait: a Go duration like 30s or 5m,
or a bare integer meaning seconds. 0 (the default) waits forever. A
negative or invalid value is refused before any waiting starts. When
the timeout elapses first, the command still writes the output for
the sessions that DID finish, then exits with code 124 and an error
naming every still-not-done session.

STRICTLY READ-ONLY. This command takes no lock, writes no database
row, creates or migrates no store, and touches no network: it reads
local files and opens the session store strictly read-only (the same
observer "sessions status" uses). Waiting changes nothing.

TEXT OUTPUT. One block per finished session, in argument order:
a "session: <id>" line followed by the envelope exactly as
"rush result <id>" renders it (exit reason, final text, usage), with
a blank line between sessions. If the stored envelope is missing or
unreadable, the rendering falls back to "rush result <id>
--reconstruct" (marked "reconstructed: true" with exit reason
"unknown (driver gone)"). If even reconstruction fails, the command
fails with exit code 1 and writes no stdout.

JSON OUTPUT. --json emits ONE JSON array on stdout (never NDJSON, one
line, one element per finished session, in argument order). Each
element is an object with exactly these keys:
  session_id   the resolved session id
  state        the shared status word: "done", "crashed", "driver died",
               "paused: provider peak hours", "at rest", or a recorded
               ended_reason verbatim when this binary does not know it
  exit_reason  the envelope's exit_reason field ("unknown" for a
               reconstructed envelope)
  envelope     the raw envelope object exactly as "rush result <id>
               --json" (or --json --reconstruct) writes it

SESSION IDS. Ids may be exact ids or hash prefixes. An id not in the
selected store is searched across the known stores read-only (the
same fallback "sessions status" uses); --store <path> (repeatable)
adds candidate store data directories. A session found in another
store is reported with a "found in store <label>" line on stderr and
rendered from that store. An id found NOWHERE is a refusal: exit
code 1, an error naming every store searched, and nothing changed.

POLLING. The poll interval is internal (about 2 seconds) and is not a
flag. Each poll is one batched read per store; an already-done set
returns after a single read with no sleep.

EXIT CODES. 0 = the wait condition was met (every session done for
--all, at least one done for --any). 124 = --timeout elapsed before
the condition was met. 1 = refusal or failure: no session id given,
--any together with --all, an invalid or negative --timeout, an
unknown session id, an unreadable store, or output that could not be
rendered.

AUDIENCE. This command is for the orchestrating parent process that
started the lanes. A lane's own agent must NOT call it: it would
block on work that includes itself.`,
	Example: `
# Wait until both lanes are finished, then print both envelopes
rush wait lane-a lane-b

# Return as soon as the first lane finishes; cap the wait at 5 minutes
rush wait --any --timeout 5m lane-a lane-b lane-c

# Machine-readable: one JSON array, one element per finished session
rush wait --json --timeout 120 lane-a lane-b

# Add another store location to search ids in (repeatable)
rush wait --store /srv/team/.rush/data lane-a
  `,
	Args: cobra.MinimumNArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		return waitCmdRun(cmd, args)
	},
}

var waitFlagsOnce sync.Once

// NewWaitCmd returns a fresh copy of `rush wait` with its flags registered
// exactly once (the same DeepFreshCmd pattern the other commands use).
func NewWaitCmd() *cobra.Command {
	waitFlagsOnce.Do(func() {
		waitCmd.Flags().Bool("any", false, "Return as soon as at least one named session is done")
		waitCmd.Flags().Bool("all", false, "Return only when every named session is done (the default)")
		waitCmd.Flags().String("timeout", "0", "Maximum time to wait (Go duration like 30s/5m, or a bare integer = seconds; 0 = wait forever)")
		waitCmd.Flags().Bool("json", false, "Emit one JSON array on stdout instead of text")
		waitCmd.Flags().StringSlice("store", nil, "Additional store data directory to search for ids not in the selected store (repeatable)")
		waitCmd.MarkFlagsMutuallyExclusive("any", "all")
	})
	cmd := cmdkit.DeepFreshCmd(waitCmd)
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		return waitCmdRun(cmd, args)
	}
	return cmd
}

// waitStore is one open read-only store observer plus the data directory it
// was opened from, so envelope rendering and the batch readers can target it.
type waitStore struct {
	obs     *sessobs.Observer
	dataDir string
	noted   bool // the "found in store" line was already printed for this store
}

// waitTarget is one resolved session argument pinned to the store index that
// resolved it.
type waitTarget struct {
	ID       string
	StoreIdx int
}

// waitCmdRun is the RunE body: validate, resolve, poll, render, emit.
func waitCmdRun(cmd *cobra.Command, args []string) error {
	anyFlag, err := cmd.Flags().GetBool("any")
	if err != nil {
		return err
	}
	allFlag, err := cmd.Flags().GetBool("all")
	if err != nil {
		return err
	}
	if anyFlag && allFlag {
		return fmt.Errorf("--any and --all are mutually exclusive: pick one wait condition")
	}
	timeout, err := parseWaitTimeout(flagString(cmd, "timeout"))
	if err != nil {
		return err
	}
	asJSON, err := cmd.Flags().GetBool("json")
	if err != nil {
		return err
	}
	if len(args) == 0 {
		return fmt.Errorf("no session id given: name at least one session to wait for")
	}

	ctx := cmd.Context()
	if ctx == nil {
		ctx = context.Background()
	}
	cwd, err := cmdkit.ResolveCwd(cmd)
	if err != nil {
		return err
	}
	if err := cmdkit.CheckObserverGatesAt(cwd, cmd); err != nil {
		return err
	}
	dataDir, err := sessobs.ResolveDataDirFrom(cwd, cmd)
	if err != nil {
		return err
	}
	obs, err := sessobs.Open(ctx, dataDir)
	if err != nil {
		return err
	}
	stores := []*waitStore{{obs: obs, dataDir: dataDir}}
	defer func() {
		for _, st := range stores {
			_ = st.obs.Close()
		}
	}()

	targets, err := resolveWaitTargets(ctx, cmd, cwd, &stores, args)
	if err != nil {
		return err
	}

	// One batched, strictly read-only evaluation per store per poll.
	observe := func(pollCtx context.Context) map[string]waitObservation {
		return observeWaitStores(pollCtx, stores, targets)
	}
	loop := waitLoop{
		pollInterval: waitPollInterval,
		timeout:      timeout,
		anyMode:      anyFlag,
		observe:      observe,
	}
	outcome, loopErr := loop.run(ctx, targetIDs(targets))
	if loopErr != nil {
		return loopErr
	}

	// Compute every rendering BEFORE writing any stdout, so a render
	// failure refuses the whole command instead of emitting half the
	// output.
	type rendered struct {
		id      string
		state   string
		text    string
		envelop json.RawMessage
		reason  string
	}
	renderedOK := make([]rendered, 0, len(outcome.Finished))
	for _, id := range outcome.Finished {
		st := stores[storeForTarget(targets, id)]
		r, err := renderWaitResult(ctx, cmd, st.dataDir, id, asJSON)
		if err != nil {
			return err
		}
		item := rendered{id: id, state: outcome.States[id].stateText()}
		if asJSON {
			reason, raw, jerr := envelopeExitReason(r.stdout)
			if jerr != nil {
				return fmt.Errorf("wait: envelope for %s was not valid JSON: %v", id, jerr)
			}
			item.reason = reason
			item.envelop = raw
		} else {
			item.text = r.stdout
		}
		// The nested result command's stderr (a STALE line, a "found in
		// store" note) is forwarded, never swallowed.
		if r.stderr != "" {
			fmt.Fprint(cmd.ErrOrStderr(), r.stderr)
		}
		renderedOK = append(renderedOK, item)
	}

	out := cmd.OutOrStdout()
	if asJSON {
		elements := make([]waitJSONResult, 0, len(renderedOK))
		for _, r := range renderedOK {
			elements = append(elements, waitJSONResult{
				SessionID:  r.id,
				State:      r.state,
				ExitReason: r.reason,
				Envelope:   r.envelop,
			})
		}
		buf, err := json.Marshal(elements)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(out, string(buf))
		if err != nil {
			return err
		}
	} else {
		for i, r := range renderedOK {
			if i > 0 {
				fmt.Fprintln(out)
			}
			fmt.Fprintf(out, "session: %s\n", r.id)
			fmt.Fprint(out, ensureTrailingNewline(r.text))
		}
	}

	if outcome.TimedOut {
		return &waitTimeoutError{Timeout: timeout, Pending: outcome.Pending, States: outcome.States}
	}
	return nil
}

// waitJSONResult is one element of the single JSON array `rush wait --json`
// writes to stdout.
type waitJSONResult struct {
	SessionID  string          `json:"session_id"`
	State      string          `json:"state"`
	ExitReason string          `json:"exit_reason"`
	Envelope   json.RawMessage `json:"envelope"`
}

// resolveWaitTargets resolves every argument in order against the already
// open stores, then falls back to the cross-store search. A hit found in a
// fallback store is registered as an additional store (or folds into an
// already registered store with the same data directory). Duplicate resolved
// ids collapse: the first occurrence wins.
func resolveWaitTargets(ctx context.Context, cmd *cobra.Command, cwd string, st *[]*waitStore, args []string) ([]waitTarget, error) {
	targets := make([]waitTarget, 0, len(args))
	seen := make(map[string]bool, len(args))
	for _, arg := range args {
		var resolved string
		storeIdx := -1
		var firstErr error
		for i, st := range *st {
			sess, err := cmdkit.ResolveSessionID(ctx, st.obs.App.Sessions, arg)
			if err == nil {
				resolved = sess.ID
				storeIdx = i
				break
			}
			if firstErr == nil {
				firstErr = err
			}
		}
		if storeIdx < 0 {
			hit, probes, ferr := sessobs.FindSessionInStores(ctx, cwd, cmd, sessobs.StoreFlag(cmd), arg)
			if ferr != nil {
				return nil, ferr
			}
			if hit == nil {
				return nil, sessobs.NotFoundAcrossStores(arg, firstErr, probes)
			}
			// Fold the hit into the store list: reuse an already open
			// observer for the same data directory, register a new one
			// otherwise (the deferred close covers both).
			label := hit.Label
			folded := false
			for i, st := range *st {
				if st.dataDir == hit.Observer.DataDir {
					_ = hit.Observer.Close()
					resolved = hit.Session.ID
					storeIdx = i
					folded = true
					break
				}
			}
			if !folded {
				*st = append(*st, &waitStore{obs: hit.Observer, dataDir: hit.Observer.DataDir})
				storeIdx = len(*st) - 1
				resolved = hit.Session.ID
			}
			if !(*st)[storeIdx].noted {
				(*st)[storeIdx].noted = true
				fmt.Fprintln(cmd.ErrOrStderr(), "found in store", label)
			}
		}
		if seen[resolved] {
			continue
		}
		seen[resolved] = true
		targets = append(targets, waitTarget{ID: resolved, StoreIdx: storeIdx})
	}
	return targets, nil
}

// observeWaitStores evaluates every target in one batched pass per store.
// A store read failure means not done (keep waiting), never done.
func observeWaitStores(ctx context.Context, stores []*waitStore, targets []waitTarget) map[string]waitObservation {
	out := make(map[string]waitObservation, len(targets))
	perStore := make([][]string, len(stores))
	for _, t := range targets {
		perStore[t.StoreIdx] = append(perStore[t.StoreIdx], t.ID)
	}
	for i, st := range stores {
		ids := perStore[i]
		if len(ids) == 0 {
			continue
		}
		acts, actErr := st.obs.App.SessionActivityBatch(ctx, ids)
		bfs := sesskit.BatchRuntimeFacts(ctx, st.obs.App, st.dataDir, ids)
		for _, id := range ids {
			out[id] = waitObservationFromReads(acts.ByID[id], actErr == nil, bfs[id])
		}
	}
	return out
}

// targetIDs lists the resolved target ids in argument order.
func targetIDs(targets []waitTarget) []string {
	ids := make([]string, 0, len(targets))
	for _, t := range targets {
		ids = append(ids, t.ID)
	}
	return ids
}

// storeForTarget returns the store index a resolved id was pinned to.
func storeForTarget(targets []waitTarget, id string) int {
	for _, t := range targets {
		if t.ID == id {
			return t.StoreIdx
		}
	}
	return 0
}

// renderWaitResult renders one finished session's envelope by reusing the
// `rush result` command unchanged: the normal path first, then the explicit
// --reconstruct fallback when no readable envelope exists. It returns the
// stdout text and whatever the nested command wrote to stderr.
func renderWaitResult(ctx context.Context, cmd *cobra.Command, dataDir, sessionID string, asJSON bool) (waitRender, error) {
	r, err := runResultOnce(ctx, cmd, dataDir, sessionID, asJSON, false)
	if err == nil {
		return r, nil
	}
	rec, recErr := runResultOnce(ctx, cmd, dataDir, sessionID, asJSON, true)
	if recErr != nil {
		return waitRender{}, fmt.Errorf(
			"wait: could not render the result of %s: no readable envelope (%v) and reconstruction failed (%v)",
			sessionID, err, recErr)
	}
	return rec, nil
}

// waitRender carries one nested result run's stdout and stderr.
type waitRender struct {
	stdout string
	stderr string
}

// runResultOnce runs one fresh `rush result <id>` invocation with the given
// flags and returns its captured stdout and stderr.
func runResultOnce(ctx context.Context, cmd *cobra.Command, dataDir, sessionID string, asJSON, reconstruct bool) (waitRender, error) {
	rc := reports.NewResultCmd()
	var outBuf, errBuf strings.Builder
	rc.SetContext(ctx)
	rc.SetOut(&outBuf)
	rc.SetErr(&errBuf)
	if rc.Flags().Lookup("data-dir") == nil {
		rc.Flags().String("data-dir", "", "")
	}
	if err := rc.Flags().Set("data-dir", dataDir); err != nil {
		return waitRender{}, err
	}
	if asJSON {
		if err := rc.Flags().Set("json", "true"); err != nil {
			return waitRender{}, err
		}
	}
	if reconstruct {
		if err := rc.Flags().Set("reconstruct", "true"); err != nil {
			return waitRender{}, err
		}
	}
	if err := rc.RunE(rc, []string{sessionID}); err != nil {
		return waitRender{}, err
	}
	return waitRender{stdout: outBuf.String(), stderr: errBuf.String()}, nil
}

// envelopeExitReason validates the rendered JSON and extracts its
// exit_reason plus the raw envelope bytes for the wait element.
func envelopeExitReason(rendered string) (string, json.RawMessage, error) {
	raw := []byte(strings.TrimSpace(rendered))
	if !json.Valid(raw) {
		return "", nil, fmt.Errorf("stdout was not valid JSON")
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return "", nil, err
	}
	reason, _ := obj["exit_reason"].(string)
	return reason, json.RawMessage(raw), nil
}

// ensureTrailingNewline guarantees the text block ends with exactly one
// newline so session blocks separate cleanly.
func ensureTrailingNewline(s string) string {
	s = strings.TrimRight(s, "\n")
	if s == "" {
		return ""
	}
	return s + "\n"
}

// flagString reads a string flag defensively (a missing flag yields "").
func flagString(cmd *cobra.Command, name string) string {
	v, err := cmd.Flags().GetString(name)
	if err != nil {
		return ""
	}
	return v
}
