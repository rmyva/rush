// Package sessverify implements `rush sessions verify <session-id>`:
// parent-only re-running of a finished lane's verification rows in the
// session's recorded worktree, with the same executor and machine lock as
// `rush run --verify`, and an optional fix-turn budget that feeds a failing
// row's tail back into the same session.
package sessverify

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/app/apprun"
	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/run/verifyrows"
	"github.com/PHPCraftdream/rush/internal/session/state/sessionfacts"
	"github.com/spf13/cobra"
)

const sessionsVerifyLong = `Run the verification rows (--verify / --verify-row) of a finished
session IMMEDIATELY in that session's worktree — the same executor and the
same machine-wide lock as "rush run --verify", without starting a model turn.

WHAT IT DOES
  Resolve the session by exact id or hash prefix, resolve its worktree from
  the session row's recorded workspace_root (falls back to the current
  working directory when the row has none; refuses when the path is not a
  directory), then run the verification rows there:
    - rows run strictly sequentially, one machine lock per round
      (--verify-lock names the lock, default "verify");
    - the first failing row stops the round;
    - the next round restarts at row 1.
  With --rounds 0 (the default) NO model turn is ever started: the rows run
  once and the command exits.

PARENT-ONLY SAFETY
  For the parent/orchestrator only: agentguard refuses it for a lane agent.
  It never touches git branches, remotes, refs or the index; it never
  forces, never commits. Every refusal changes nothing and says why:
    - unknown session;
    - a live "rush run" driver on the session (the lane must have exited
      before verifying);
    - missing / non-directory worktree;
    - invalid flags;
    - no --verify / --verify-row given.

FIX-TURN BUDGET (--rounds N)
  0 (default): verify once, no model turn ever.
  N > 0: when a row fails, the failing row's tail is fed into the SAME
  session as a fix turn (the same apprun.VerifyFixPrompt text as
  "rush run --verify") by spawning
    rush run --role smart --session <id> --cwd <worktree>
             --data-dir <data-dir> --json <fix prompt>
  then the rows re-run from row 1, up to N fix turns (at most N+1 verify
  rounds). --verify-rounds is an alias for --rounds; pass only one.

FLAGS
  --verify <cmd>         Verification row: repeatable; each occurrence is
                         one row, run in order.
  --verify-row <spec>    Row with per-row settings, repeatable:
                         name=<n>;timeout=<d>;cwd=<rel>;env=K=V;cmd=<command>
                         (fields separated by ';'; cmd= is REQUIRED and must
                         be LAST so ';' and '=' inside the command are safe).
                         Mutually exclusive with --verify.
  --verify-wrap <pfx>    Shell prefix prepended to every row command
                         (e.g. --verify-wrap "capc 10"). Requires --verify or
                         --verify-row. In a row "a && b" it covers only a:
                         give each command its own row.
  --verify-lock <name>   Machine-wide lock name serializing rounds (default
                         "verify"; same namespace as "rush lock run").
  --verify-env K=V       Extra KEY=VAL environment entries for every row
                         (repeatable).
  --verify-timeout <d>   Per-row wall-clock deadline (e.g. 5m, 300 — plain
                         number = seconds); a --verify-row timeout=<d>
                         overrides it for that row. Default 20m0s.
  --rounds N             Fix-turn budget: failing rounds that feed a fix
                         turn into the session and re-verify. 0 (default)
                         runs the rows once and NEVER starts a model turn.
  --verify-rounds N      Alias for --rounds (same setting; pass only one).
  --json                 Emit a single JSON result document instead of the
                         text table.

OUTPUT
  Text: a per-row table with header
      ROUND  ROW  NAME  RC  DURATION_MS  CMD
  and, for each failed row, a block
      --- round <n> row <i> (<name>) rc <rc> ---
  followed by the row's output tail.
  --json: one JSON document
      {"session_id":"...","worktree":"/abs/path","ok":true,
       "rounds":[{"round":1,"failed":false,"rows":[
         {"round":1,"row":1,"name":"row-1","cmd":"...","rc":0,
          "tail":"...","duration_ms":3}]}]}

Exit codes
  0  every row passed (after any fix turns).
  1  a row failed, a fix turn failed, or the command refused/errored
     (unknown session, live driver, missing worktree, invalid flags,
     nothing to run).

EXAMPLES
  # Verify a finished lane once, machine-readable:
  rush sessions verify s_abc123 --json --verify "go test ./..."

  # Per-row settings with a resource-capped wrap, text table:
  rush sessions verify 9f3e --verify-row "name=lint;timeout=10m;cmd=capc 10 golangci-lint run" \
      --verify-row "name=fmt;cmd=gofumpt -l ." --verify-wrap "capc 8"

  # Allow up to 2 fix turns on the same session when a row fails:
  rush sessions verify s_abc123 --verify "go test ./..." --rounds 2
`

// fixTurnRunner is the seam the fix-turn loop uses to run one fix turn.
type fixTurnRunner func(ctx context.Context, sessionID, worktree, dataDir, prompt string) error

// buildFixTurnArgs builds the argv of the fix-turn `rush run` child.
func buildFixTurnArgs(sessionID, worktree, dataDir, prompt string) []string {
	return []string{"run", "--role", "smart", "--session", sessionID, "--cwd", worktree, "--data-dir", dataDir, "--json", prompt}
}

// spawnFixTurn runs one fix turn on the session via a `rush run` child.
func spawnFixTurn(ctx context.Context, sessionID, worktree, dataDir, prompt string) error {
	exe, err := os.Executable()
	if err != nil {
		return fmt.Errorf("fix turn: locate rush executable: %w", err)
	}
	c := platform.Command(ctx, exe, buildFixTurnArgs(sessionID, worktree, dataDir, prompt)...)
	c.Dir = worktree
	var out bytes.Buffer
	c.Stdout = &out
	c.Stderr = &out
	if err := c.Run(); err != nil {
		return fmt.Errorf("fix turn (rush run) failed: %w; output tail:\n%s", err, apprun.VerifyTail(out.Bytes()))
	}
	return nil
}

type verifyRoundReport struct {
	Round  int                  `json:"round"`
	Failed bool                 `json:"failed"`
	Rows   []apprun.VerifyRound `json:"rows"`
}

type verifyReport struct {
	SessionID string              `json:"session_id"`
	Worktree  string              `json:"worktree"`
	OK        bool                `json:"ok"`
	Rounds    []verifyRoundReport `json:"rounds"`
}

// NewSessionsVerifyCmd builds the fresh `sessions verify` command.
func NewSessionsVerifyCmd(setup func(*cobra.Command) (*app.App, error)) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "verify <session-id>",
		Short: "Run verification rows in a finished lane's worktree (parent-only; no model turn unless --rounds > 0)",
		Long:  sessionsVerifyLong,
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runSessionsVerify(cmd, args, setup, spawnFixTurn)
		},
	}
	verifyrows.RegisterRowFlags(cmd)
	cmd.Flags().Int("rounds", 0, "Fix-turn budget: failing rounds that feed a fix turn into the session and re-verify. 0 (default) runs the rows once and NEVER starts a model turn.")
	cmd.Flags().Int("verify-rounds", 0, "Alias for --rounds (same setting; pass only one).")
	cmd.Flags().Bool("json", false, "Emit a single JSON result document instead of the text table.")
	return cmd
}

func runSessionsVerify(cmd *cobra.Command, args []string, setup func(*cobra.Command) (*app.App, error), runner fixTurnRunner) error {
	ctx := cmd.Context()
	fs := cmd.Flags()
	jsonOut, _ := fs.GetBool("json")

	roundsFlag, _ := fs.GetInt("rounds")
	verifyRoundsFlag, _ := fs.GetInt("verify-rounds")
	roundsChanged := fs.Changed("rounds")
	verifyRoundsChanged := fs.Changed("verify-rounds")
	if roundsChanged && verifyRoundsChanged {
		return fmt.Errorf("--rounds and --verify-rounds are the same setting; pass one")
	}
	rounds := roundsFlag
	if verifyRoundsChanged {
		rounds = verifyRoundsFlag
	}
	if rounds < 0 {
		return fmt.Errorf("--rounds: must be zero or greater")
	}

	cfg, err := verifyrows.FromRowFlags(cmd, rounds, "--rounds")
	if err != nil {
		return err
	}
	if cfg == nil {
		return fmt.Errorf("sessions verify: nothing to run: pass --verify <cmd> or --verify-row <spec>")
	}

	a, err := setup(cmd)
	if err != nil {
		return err
	}
	defer a.Shutdown()

	sess, err := cmdkit.ResolveSessionID(ctx, a.Sessions, args[0])
	if err != nil {
		return fmt.Errorf("sessions verify: %w", err)
	}

	root := strings.TrimSpace(sess.WorkspaceRoot)
	if root == "" {
		root, err = os.Getwd()
		if err != nil {
			return fmt.Errorf("sessions verify: resolve worktree: %w", err)
		}
	}
	info, statErr := os.Stat(root)
	if statErr != nil || !info.IsDir() {
		return fmt.Errorf("sessions verify: session %s worktree %q is not a directory (%v); nothing was run", sess.ID, root, statErr)
	}

	// Refuse a live driver BEFORE running anything: the lane must have exited.
	act, actErr := a.SessionActivity(ctx, sess.ID)
	if actErr != nil {
		return fmt.Errorf("sessions verify: session %s live-work state could not be read (%v); refusing, nothing was run", sess.ID, actErr)
	}
	if err := refuseLiveLane(sess.ID, act.Facts); err != nil {
		return err
	}

	report := verifyReport{SessionID: sess.ID, Worktree: root}
	var (
		lastFail  apprun.VerifyRound
		failRound int
		fixErr    error
	)
	for round := 1; ; round++ {
		entries, failed, runErr := apprun.RunVerifyRoundRows(ctx, *cfg, root, round)
		if !cfg.RowsMode() {
			// `rush run` omits these for a single --verify; this report always names the row.
			for i := range entries {
				entries[i].Row, entries[i].Name, entries[i].Cmd = i+1, fmt.Sprintf("row-%d", i+1), cfg.Command
			}
		}
		report.Rounds = append(report.Rounds, verifyRoundReport{Round: round, Failed: failed || runErr != nil, Rows: entries})
		if runErr != nil {
			printReport(cmd, jsonOut, report)
			return fmt.Errorf("sessions verify: round %d could not run: %w", round, runErr)
		}
		if ctx.Err() != nil {
			printReport(cmd, jsonOut, report)
			return fmt.Errorf("sessions verify: canceled: %w", ctx.Err())
		}
		if !failed {
			report.OK = true
			break
		}
		if len(entries) == 0 {
			printReport(cmd, jsonOut, report)
			return fmt.Errorf("sessions verify: round %d failed without a failing row report", round)
		}
		failing := entries[len(entries)-1]
		if round > cfg.Rounds {
			lastFail = failing
			failRound = round
			break
		}
		if err := runner(ctx, sess.ID, root, a.DataDirectory(), apprun.VerifyFixPrompt(*cfg, failing)); err != nil {
			fixErr = err
			lastFail = failing
			failRound = round
			break
		}
		lastFail = failing
		failRound = round
	}
	printReport(cmd, jsonOut, report)
	if report.OK {
		return nil
	}
	if fixErr != nil {
		return fmt.Errorf("sessions verify: fix turn failed after round %d (row %d (%s)): %w", failRound, lastFail.Row, lastFail.Name, fixErr)
	}
	return fmt.Errorf("sessions verify: verification failed after %d round(s): row %d (%s): %s (rc %d)", failRound, lastFail.Row, lastFail.Name, lastFail.Cmd, lastFail.RC)
}

// refuseLiveLane refuses a session with a live `rush run` driver, and one whose
// facts were not read: a slow store must not make a live lane look finished.
func refuseLiveLane(sessionID string, facts sessionfacts.ActivityFacts) error {
	if facts.Driver != nil {
		return fmt.Errorf("sessions verify: session %s has a live driver (rush run PID %d); the lane must have exited before verifying; nothing was run", sessionID, facts.Driver.PID)
	}
	if len(facts.Unreadable) > 0 {
		return fmt.Errorf("sessions verify: could not read %s of session %s; refusing, nothing was run", strings.Join(facts.Unreadable, ", "), sessionID)
	}
	return nil
}

func printReport(cmd *cobra.Command, jsonOut bool, report verifyReport) {
	out := cmd.OutOrStdout()
	if jsonOut {
		_ = json.NewEncoder(out).Encode(report)
		return
	}
	fmt.Fprintln(out, "ROUND  ROW  NAME  RC  DURATION_MS  CMD")
	for _, r := range report.Rounds {
		for _, row := range r.Rows {
			fmt.Fprintf(out, "%-5d %-3d %-12s %-3d %-11d %s\n", row.Round, row.Row, row.Name, row.RC, row.DurationMS, row.Cmd)
		}
	}
	for _, r := range report.Rounds {
		for _, row := range r.Rows {
			if row.RC != 0 {
				fmt.Fprintf(out, "--- round %d row %d (%s) rc %d ---\n%s\n", row.Round, row.Row, row.Name, row.RC, row.Tail)
			}
		}
	}
}
