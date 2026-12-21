package install_test

// Pins the corrected CLI-fact statements and the current-CLI additions in the
// editable command sources so a regression turns red. Every pinned string was
// audited against the CLI implementation (2026-12-06 skills ledger,
// docs/plans/2026-12-06-skills-ledger.md):
//   - `rush sessions fork <id> --cwd <path>` IS valid: --cwd is an inherited
//     root persistent flag (cli/root.go) and the fork writes the new session
//     into the invoking process's workspace (session service ForkSessionTx);
//   - `rush sessions truncate` does not exist; reset/delete do
//     (sessions_reset.go, sessions_delete.go);
//   - genericity: no private task IDs, project-internal source paths, or
//     user-config-only model names may appear in the installed sources
//     (task 371, docs/sessions-compact.md, internal/agent/... paths,
//     `sh`/`oh`/`fm` agent ids, web/dist/.gitkeep all removed 2026-12-06);
//   - additions: roles.go (custom roles), verify/command.go + verify.go
//     ("all seven guards passed"), diag/ps.go, diag/logs_summary.go,
//     queuecmd/batch_cli.go Long texts, settings/lock.go + the
//     ErrSettingsLocked refusal pinned in
//     internal/serve/cmd/cli/command_journal_fallback_test.go.
//   - 2026-12-07 corrections: `rush run --worktree` rejects --cwd but
//     accepts --data-dir (explicit data-dir overrides the isolated per-
//     session store); the fallback no longer mandates an unconditional
//     same-session retry (caller/operator authorization + safe-resume rules
//     govern) and a `RESUME AT: unknown` refusal arms no timed cron; the
//     batch row distinguishes the owner agent's batch_add tool from the
//     standalone CLI; `rush lock` non-interactive use needs `--yes`.

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"

	"github.com/PHPCraftdream/rush/internal/app"
	cfgmodel "github.com/PHPCraftdream/rush/internal/config/model"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/stretchr/testify/require"

	"github.com/PHPCraftdream/rush/internal/serve/cmd/admin/install/targets"
)

func TestSkillSourcesDoNotInventStaleCLIFacts(t *testing.T) {
	rushBody, err := loadSkillBody(t, "claude_slash_command")
	require.NoError(t, err)
	require.Contains(t, rushBody, "`rush sessions fork <id> --cwd <path>` (optionally `--session <new-id>`) to continue there",
		"--cwd is a valid inherited root flag for sessions fork")
	require.Contains(t, rushBody, "Output truncation and `sessions reset`/`delete` are not context compaction",
		"there is no `rush sessions truncate` command")
	require.Contains(t, rushBody, "See the CLI help for `rush sessions compact`",
		"compaction pointer is generic, not a private repo docs link")
	require.NotContains(t, rushBody, "task 371",
		"no private task IDs in installed sources")
	require.NotContains(t, rushBody, "docs/sessions-compact.md",
		"no private repo doc paths in installed sources")

	wrushBody, err := loadSkillBody(t, "claude_wrush_command")
	require.NoError(t, err)
	require.Contains(t, wrushBody, "`rush sessions fork <id> --cwd <path>` (optionally `--session <new-id>`) to continue elsewhere",
		"--cwd is a valid inherited root flag for sessions fork")
	// --worktree lane flag compatibility (run_worktree.go): the worktree
	// defines the working directory, so --cwd is refused, but an explicit
	// --data-dir is NOT refused and overrides the per-session isolated store.
	require.Contains(t, wrushBody, "is incompatible with `--cwd` (the worktree defines the working directory",
		"--worktree rejects --cwd")
	require.Contains(t, wrushBody, "`--data-dir` is not refused — an explicit `--data-dir` overrides `--isolated-store`'s per-session store",
		"--worktree accepts --data-dir; explicit data-dir overrides the isolated store")

	fallbackBody, err := loadSkillBody(t, "claude_crush_fallback_command")
	require.NoError(t, err)
	require.Contains(t, fallbackBody, "Rush's peak-hours guidance (`PeakHoursGuidance`) for top-level refusal",
		"peak-hours full-guidance shape and top-level refusal meaning must stay")
	require.NotContains(t, fallbackBody, "internal/agent/",
		"installed command sources must not reference private repo source paths")
	require.NotContains(t, fallbackBody, "(e.g. `sh`, `oh`, `fm`)",
		"installed command sources must not name private local Agent type ids")
	require.NotContains(t, fallbackBody, ": sh — armed",
		"marker task example subjects must use a generic <agent>, not a private local Agent type id")
	require.NotContains(t, fallbackBody, ": sh — ACTIVE",
		"marker task example subjects must use a generic <agent>, not a private local Agent type id")
	// The fallback no longer mandates an unconditional same-session retry:
	// recoverable issues are retried only when caller/operator-authorized and
	// permitted by /rush's safe-resume rules.
	require.NotContains(t, fallbackBody, "all of those mean **re-run `rush run` against the same `--session`**, not switch",
		"no unconditional same-session retry mandate for recoverable issues")
	require.Contains(t, fallbackBody, "all of those are recoverable issues, not triggers: switch nothing, and re-run `rush run` against the same `--session` only when caller/operator-authorized",
		"same-session retry is gated on caller/operator authorization and safe-resume rules")
	// Full guidance gives the timestamp shape only when a reopen time is known;
	// with no usable reset time PeakHoursGuidance emits `RESUME AT: unknown`.
	require.Contains(t, fallbackBody, "**Full guidance:** includes `RESUME AT:` with a local date-time and RFC3339 timestamp when a reopen time is known, or `RESUME AT: unknown` when no usable reset time exists; it also includes `peak-hours window`; emitted by Rush's peak-hours guidance (`PeakHoursGuidance`) for top-level refusal.",
		"full guidance must distinguish known and unknown reopen times")
	require.NotContains(t, fallbackBody, "RESUME AT: (local date-time + RFC3339)",
		"full guidance must not promise a timestamp unconditionally")
	// `RESUME AT: unknown` (or no usable time) means NO timed cron: no
	// CronCreate, no assumed armed cron; only /rush-fallback clear or explicit
	// operator direction resumes rush run in that state.
	require.Contains(t, fallbackBody, "If it says `RESUME AT: unknown` or supplies no usable time, there is no timed resume: set `UNTIL: unknown` and `CRON_JOB_ID: none`, create no cron, and do not assume an active cron already exists",
		"unknown RESUME AT arms no timed cron")
	require.Contains(t, fallbackBody, "Only with a concrete reopen time, create the one-shot auto-revert cron below and save its id as `CRON_JOB_ID`; with no timed resume, skip this step",
		"cron creation is conditional on a concrete reopen time")
	require.Contains(t, fallbackBody, "For `TRIGGER: hard-limit` or peak-hours with no timed resume (no cron), only `/rush-fallback clear` or explicit operator direction — honoring `/rush`'s caller/operator authorization and safe-resume rules — ends this state",
		"no-cron fallbacks end only via clear or explicit operator direction, honoring authorization rules")
	// Hard-limit section itself must agree with the active-state rule: clear OR
	// explicit operator direction under authorization/safe-resume rules.
	require.Contains(t, fallbackBody, "Only `/rush-fallback clear` or explicit operator direction — honoring `/rush`'s caller/operator authorization and safe-resume rules — ends it",
		"hard-limit ending must allow explicit operator direction like the active-state rule")
	require.NotContains(t, fallbackBody, "Only `/rush-fallback clear` ends it",
		"old hard-limit wording contradicted the active-state rule")

	wcrushBody, err := loadSkillBody(t, "claude_wcrush_command")
	require.NoError(t, err)
	require.NotContains(t, wcrushBody, "internal/agent/tools/mcp/init.go",
		"installed command sources must not reference private repo source paths")
	require.Contains(t, wcrushBody, "injecting a lock around a disk read in production code",
		"the revert-check hang warning must stay, generically worded")
	require.NotContains(t, wcrushBody, "web/dist/.gitkeep",
		"installed command sources must not name project-internal files")
	require.Contains(t, wcrushBody, "tracked placeholder/generated files (such as `.gitkeep`)",
		"path-protection principle must stay, generalized")
}

func TestSkillSourcesPinCurrentCLISurface(t *testing.T) {
	rushBody, err := loadSkillBody(t, "claude_slash_command")
	require.NoError(t, err)
	// Custom roles (roles.go; run.go --role accepts an exact configured name).
	require.Contains(t, rushBody, "`rush roles set <name> <provider/model[@effort]>`")
	require.Contains(t, rushBody, "`rush run --role <exact name>`")
	require.Contains(t, rushBody, "never redefine the built-in smart/fast/worker/reviewer slots and grant no permissions")
	// Verify guards (ops/verify/command.go `guards [path]` + --json; verify.go
	// "all seven guards passed").
	require.Contains(t, rushBody, "`rush verify guards [path]` (`--json`) — exactly seven repo guards")
	// Diagnostics (diag/ps.go, diag/logs_summary.go).
	require.Contains(t, rushBody, "`rush ps`")
	require.Contains(t, rushBody, "`rush logs summary` (strictly read-only)")
	// Batch controls (queuecmd/batch_cli.go Long texts): the owner agent's
	// batch_add tool appends to an owned live root or nested parent; the
	// standalone CLI cannot add from a separate process. `rush batch run`
	// remains a distinct synchronous command.
	require.Contains(t, rushBody, "the owner agent appends items with its `batch_add` tool to an owned live batch root or nested parent. Standalone `rush batch add <root-or-parent>` is owner-process-only and cannot add from a separate CLI process",
		"batch guidance must lead with the owner agent tool and explain the standalone CLI limit")
	require.NotContains(t, rushBody, "`rush batch add <root-or-parent>` — owner-process-only",
		"batch guidance must not lead with the unusable standalone CLI")
	require.Contains(t, rushBody, "The argument identifies a root or nested batch parent (not a leaf)")
	require.Contains(t, rushBody, "synchronous and unattended")
	require.Contains(t, rushBody, "an ack confirms acceptance, not termination")
	// Settings lock refusal (settings/lock.go; ErrSettingsLocked refusal text):
	// lock protects settings, non-interactive lock needs --yes, unlock removes.
	require.Contains(t, rushBody, "never bypass, unlock, or work around it; ask the user")
	require.Contains(t, rushBody, "`rush lock <password>` protects settings (non-interactive use needs `--yes`) and `rush unlock <password>` removes it",
		"non-interactive settings lock requires --yes")
	// Worktree result envelope: an empty-stdout --worktree attempt now
	// writes its own synthesized envelope (run_worktree.go finishWithExit)
	// and archives the prior .out, so the old previous-envelope warning and
	// the --check-capture ceremony are gone from the playbook.
	require.NotContains(t, rushBody, "does not replace the session's `.out` when this run's stdout is empty",
		"empty-stdout --worktree runs must not be described as leaving the previous envelope")
	require.NotContains(t, rushBody, "may show the previous envelope",
		"the stale previous-envelope warning is obsolete")
	require.Contains(t, rushBody, "synthesized: true", "the synthesized worktree envelope fields must be documented")
	require.Contains(t, rushBody, "--reconstruct", "--reconstruct must be documented")
	require.Contains(t, rushBody, "rebuilds a minimal read-only envelope", "reconstruction output must be described")
	// Harness-run --verify (apprun/verify.go; app_lifecycle.go verifyCloseStep).
	require.Contains(t, rushBody, "the HARNESS, never the agent, runs the command after the agent's turn ends cleanly and BEFORE the reviewer pass",
		"--verify must say the harness runs it before the reviewer")
	require.Contains(t, rushBody, "verify: [{round, rc, tail, duration_ms}]", "the verify envelope array must be pinned")
	require.Contains(t, rushBody, `exit_reason: "verify_failed"`, "verify_failed must be documented")
	require.Contains(t, rushBody, "A run canceled or past `--timeout` during verify ends `canceled` or `timeout` with the partial round kept",
		"cancel/timeout during verify must be documented")
	// Machine-wide run ceiling (run_limits.go; settings/limits.go).
	require.Contains(t, rushBody, "options.max_concurrent_runs", "the run ceiling config key must be named")
	require.Contains(t, rushBody, "RUSH_MAX_RUNS", "the env override must be named")
	require.Contains(t, rushBody, "The wait is NOT charged to `--timeout`", "the slot wait must not count toward --timeout")
	require.Contains(t, rushBody, "slot_wait_ms", "the slot wait envelope field must be named")
	require.Contains(t, rushBody, `exit_reason: "slot_wait_timeout"`, "slot_wait_timeout must be documented")
	// 429 spread + rate_limited exit (retry_classify.go; review/results.go).
	require.Contains(t, rushBody, `exit_reason: "rate_limited"`, "rate_limited must be documented")
	require.Contains(t, rushBody, "retry_after_seconds", "retry_after_seconds must be documented")
	require.Contains(t, rushBody, "bounded ±20% spread", "429 wait spread must be documented")
	// Guard forms and reviewer limits (shpolicy/command_policy_rushforms.go; apprun/gates.go).
	require.Contains(t, rushBody, "Only narrow forms pass the guard", "the agent's permitted rush subcommand forms must be documented")
	require.Contains(t, rushBody, "`--reconstruct` is NOT accepted", "the guard does not accept --reconstruct")
	require.Contains(t, rushBody, "`review_error: \"reviewer pass failed: ...\"`", "review_error must be documented")
	require.Contains(t, rushBody, "reviewer output limit reduced", "the reviewer max_tokens warning must be documented")
	// Cross-store visibility (sessions/view/scan/sessions_list.go; diag/ps.go).
	require.Contains(t, rushBody, "rush sessions list --all-stores", "the cross-store listing must be documented")
	require.Contains(t, rushBody, "found in store <path>", "the cross-store found line must be documented")
	require.Contains(t, rushBody, "`rush ps` lists live process-heartbeat rows only", "the ps scope must be documented")
	// Background jobs (default_job_timeout_test.go; shellbg; batch_model_control.go).
	require.Contains(t, rushBody, "background_job_default_timeout_seconds", "the job wall config key must be documented")
	require.Contains(t, rushBody, "background_job_idle_timeout_seconds", "the job idle config key must be documented")
	require.Contains(t, rushBody, "reaction owed by the live driver", "the delegation wait wording must be pinned")
	require.Contains(t, rushBody, "`No task finished; N job(s) still running.`", "the zero-finished await wake must be pinned")
}

func loadSkillBody(t *testing.T, name string) (string, error) {
	t.Helper()
	_, body, err := targets.LoadSkillSource(name, targets.SkillTargetClaude)
	return strings.Join(strings.Fields(body), " "), err
}

func loadRawSkillBody(t *testing.T, name string) string {
	t.Helper()
	_, body, err := targets.LoadSkillSource(name, targets.SkillTargetClaude)
	require.NoError(t, err, name)
	return body
}

// ---------------------------------------------------------------------------
// Playbook mention scanner: extracts `rush ...` command mentions from the
// playbook bodies' code spans and fenced code blocks (the playbook is
// prose+tables+code fences, so prose without backticks is deliberately not
// scanned) and resolves every `rush <subcommand...>` path and every long
// flag against the REAL cobra command tree.
// ---------------------------------------------------------------------------

var (
	mentionPathTokenRe = regexp.MustCompile(`^[a-z][a-z0-9-]*$`)
	mentionLongFlagRe  = regexp.MustCompile(`--([a-z][a-z0-9-]*)`)
	mentionTokenPunct  = "\"'`[](){},.;:"
)

// scanCodeTexts returns the code text to scan: lines inside ``` fenced code
// blocks and the contents of every `code span` (including spans in table
// rows). Prose without backticks is skipped on purpose.
func scanCodeTexts(body string) []string {
	var texts []string
	inFence := false
	for _, line := range strings.Split(body, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "```") {
			inFence = !inFence
			continue
		}
		if inFence {
			texts = append(texts, line)
			continue
		}
		texts = append(texts, codeSpans(line)...)
	}
	return texts
}

// codeSpans extracts the contents of every `...` span on a line.
func codeSpans(line string) []string {
	var out []string
	for i := 0; i < len(line); {
		start := strings.IndexByte(line[i:], '`')
		if start < 0 {
			break
		}
		start += i
		rel := strings.IndexByte(line[start+1:], '`')
		if rel < 0 {
			break
		}
		end := start + 1 + rel
		if end > start+1 {
			out = append(out, line[start+1:end])
		}
		i = end + 1
	}
	return out
}

// shellSegments splits a scanned text at shell separators (`;`, `&&`, `|`)
// and cuts shell comments (line starting `#` or a ` #`).
func shellSegments(text string) []string {
	var out []string
	for _, line := range strings.Split(text, "\n") {
		t := strings.TrimSpace(line)
		if strings.HasPrefix(t, "#") {
			continue
		}
		if idx := strings.Index(t, " #"); idx >= 0 {
			t = t[:idx]
		}
		for _, bySemi := range strings.Split(t, ";") {
			for _, byAnd := range strings.Split(bySemi, "&&") {
				out = append(out, strings.Split(byAnd, "|")...)
			}
		}
	}
	return out
}

func isMentionBoundaryChar(r byte) bool {
	return (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '/'
}

// rushMentionSlices finds each `rush ` occurrence preceded by start-of-text
// or a non-[A-Za-z0-9_/] char (ignoring `/rush`, `crush`, `.rush`) and slices
// from it to the next `rush ` occurrence (or the end of the text).
func rushMentionSlices(text string) []string {
	var out []string
	for i := 0; i+5 <= len(text); {
		idx := strings.Index(text[i:], "rush ")
		if idx < 0 {
			break
		}
		pos := i + idx
		prevOk := pos == 0 || !isMentionBoundaryChar(text[pos-1])
		end := len(text)
		if rel := strings.Index(text[pos+5:], "rush "); rel >= 0 {
			end = pos + 5 + rel
		}
		if prevOk {
			out = append(out, text[pos:end])
			i = end
		} else {
			i = pos + 5
		}
	}
	return out
}

func trimMentionToken(s string) string {
	return strings.Trim(s, mentionTokenPunct)
}

// resolveMentionCommandPath walks plain lowercase child-name tokens from
// root, stopping at a flag, placeholder, quoted arg, or an unresolved name.
// Returns the resolved command and how many tokens were consumed (including
// the leading `rush`).
func resolveMentionCommandPath(root *cobra.Command, tokens []string) (*cobra.Command, int) {
	cmd := root
	i := 1
	for i < len(tokens) {
		tok := trimMentionToken(tokens[i])
		if !mentionPathTokenRe.MatchString(tok) {
			break
		}
		var child *cobra.Command
		for _, c := range cmd.Commands() {
			if c.Name() == tok {
				child = c
				break
			}
		}
		if child == nil {
			break
		}
		cmd = child
		i++
	}
	return cmd, i
}

// lookupMentionFlag resolves a flag on the command or any ancestor's
// persistent flags.
func lookupMentionFlag(cmd *cobra.Command, name string) bool {
	for c := cmd; c != nil; c = c.Parent() {
		if c.Flags().Lookup(name) != nil || c.PersistentFlags().Lookup(name) != nil {
			return true
		}
	}
	return false
}

// mentionLongFlags scans the mention's remaining tokens for long flags.
// A cleaned token that is exactly `--` stops the scan (child exec args
// follow); tokens containing `---` are skipped; shorthand flags are not
// checked.
func mentionLongFlags(mention string) []string {
	tokens := strings.Fields(mention)
	var flags []string
	for _, tok := range tokens[1:] {
		cleaned := trimMentionToken(tok)
		if cleaned == "--" {
			break
		}
		if strings.Contains(tok, "---") {
			continue
		}
		for _, m := range mentionLongFlagRe.FindAllStringSubmatch(cleaned, -1) {
			flags = append(flags, m[1])
		}
	}
	return flags
}

// TestPlaybookCommandsAndFlagsExistInRootTree fails if any `rush ...`
// command mention in the playbook bodies names a command or long flag that
// does not exist in the real CLI tree.
func TestPlaybookCommandsAndFlagsExistInRootTree(t *testing.T) {
	root := cli.NewRootCmd()
	for _, name := range []string{
		"claude_slash_command",
		"claude_crush_fallback_command",
		"claude_wrush_command",
		"claude_wcrush_command",
	} {
		body := loadRawSkillBody(t, name)
		for _, text := range scanCodeTexts(body) {
			for _, segment := range shellSegments(text) {
				for _, mention := range rushMentionSlices(segment) {
					tokens := strings.Fields(mention)
					cmd, used := resolveMentionCommandPath(root, tokens)
					if used == 1 {
						// First token after `rush` is not a root child: prose.
						continue
					}
					for _, flag := range mentionLongFlags(mention) {
						require.True(t, lookupMentionFlag(cmd, flag),
							"%s: command path %q has no flag --%s in the real CLI tree; offending mention: %q",
							name, cmd.CommandPath(), flag, mention)
					}
				}
			}
		}
	}
}

// ---------------------------------------------------------------------------
// Pinned new-feature facts across the playbook bodies, README, and docs.
// ---------------------------------------------------------------------------

func normalizedDoc(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err, path)
	return strings.Join(strings.Fields(string(data)), " ")
}

func requireCommandFlags(t *testing.T, root *cobra.Command, path []string, flag string, usageContains string) {
	t.Helper()
	cmd := root
	for _, seg := range path {
		var child *cobra.Command
		for _, c := range cmd.Commands() {
			if c.Name() == seg {
				child = c
				break
			}
		}
		require.NotNil(t, child, "command %q not found under %q", seg, cmd.CommandPath())
		cmd = child
	}
	if flag == "" {
		return
	}
	var found *pflag.Flag
	for c := cmd; c != nil && found == nil; c = c.Parent() {
		if f := c.Flags().Lookup(flag); f != nil {
			found = f
		} else if f := c.PersistentFlags().Lookup(flag); f != nil {
			found = f
		}
	}
	require.NotNil(t, found, "command %q has no flag --%s", cmd.CommandPath(), flag)
	if usageContains != "" {
		require.Contains(t, found.Usage, usageContains,
			"command %q flag --%s usage must mention %q", cmd.CommandPath(), flag, usageContains)
	}
}

func TestPlaybookAndReadmePinNewFeatureFacts(t *testing.T) {
	bodies := []string{
		loadRawSkillBody(t, "claude_slash_command"),
		loadRawSkillBody(t, "claude_crush_fallback_command"),
		loadRawSkillBody(t, "claude_wrush_command"),
		loadRawSkillBody(t, "claude_wcrush_command"),
	}
	playbook := strings.Join(strings.Fields(strings.Join(bodies, "\n")), " ")
	readme := normalizedDoc(t, filepath.Join("..", "..", "..", "..", "..", "README.md"))
	worktreeRun := normalizedDoc(t, filepath.Join("..", "..", "..", "..", "..", "docs", "worktree-run.md"))
	peakHours := normalizedDoc(t, filepath.Join("..", "..", "..", "..", "..", "docs", "peak-hours.md"))

	for _, s := range []string{
		"--wait-quota-reset",
		"quota_reset_at",
		"compare instants, never clock readings",
		"changed_files",
		"deleted_files",
		"delete_files",
		"rush worktree exec <slug> -- <read-only command>",
		"options.worktree.default_base",
		"rush queue add",
		"rush queue run --concurrent K --retries N",
		"waiting_retry",
		"waiting_quota",
		"rush sessions inject --status <message-id>",
		"ACCEPT",
		"CHANGES REQUESTED",
		"never adds `--allow-peak-hours`",
		"Continue from where you stopped. Do not redo finished work.",
		"exit code 0 for all three",
		"No numeric concurrent ceiling",
		"--verify-rounds",
		"--verify-lock",
		"--verify-env",
		"--verify-timeout",
		"verify_failed",
		"verify: [{round, rc, tail, duration_ms}]",
		"options.max_concurrent_runs",
		"RUSH_MAX_RUNS",
		"rush limits show",
		"rush limits set --max-runs",
		"rush limits clear",
		"--slot-wait",
		"slot_wait_ms",
		"slot_wait_timeout",
		"rate_limited",
		"retry_after_seconds",
		"exit_reason: \"rate_limited\"",
		"--fetch",
		"options.worktree.fetch: true",
		"rush worktree merge <slug> --into <branch>",
		"a run's agent cannot call it",
		"rush sessions list --all-stores",
		"unreadable: <reason>",
		"found in store <path>",
		"rush ps",
		"--job-timeout",
		"background_job_default_timeout_seconds",
		"background_job_idle_timeout_seconds",
		"reaction owed by the live driver",
		"--reconstruct",
		"synthesized: true",
		"review_error",
		"Only narrow forms pass the guard",
	} {
		require.Contains(t, playbook, s, "combined playbook bodies must pin %q", s)
	}
	for _, s := range []string{
		"--wait-quota-reset",
		"quota_reset_at",
		"compare instants, never clock readings",
		"changed_files",
		"deleted_files",
		"delete_files",
		"worktree exec",
		"options.worktree.default_base",
		"queue add",
		"queue run",
		"--concurrent",
		"--retries",
		"waiting_retry",
		"waiting_quota",
		"inject --status",
		"ACCEPT",
		"CHANGES REQUESTED",
		"Continue from where you stopped. Do not redo finished work.",
		"No numeric concurrent ceiling",
		"--verify",
		"--verify-rounds",
		"--verify-lock",
		"--verify-env",
		"--verify-timeout",
		"verify_failed",
		"round, rc, tail, duration_ms",
		"options.max_concurrent_runs",
		"RUSH_MAX_RUNS",
		"rush limits show",
		"rush limits set --max-runs",
		"rush limits clear",
		"--slot-wait",
		"slot_wait_ms",
		"slot_wait_timeout",
		"rate_limited",
		"retry_after_seconds",
		"exit_reason: \"rate_limited\"",
		"--fetch",
		"options.worktree.fetch: true",
		"rush worktree merge <slug> --into <branch>",
		"exits **66**",
		"rush sessions list --all-stores",
		"unreadable: <reason>",
		"found in store <path>",
		"rush ps",
		"--job-timeout",
		"background_job_default_timeout_seconds",
		"background_job_idle_timeout_seconds",
		"reaction owed by the live driver",
		"--reconstruct",
		"synthesized: true",
		"review_error",
	} {
		require.Contains(t, readme, s, "README.md must pin %q", s)
	}
	for _, s := range []string{
		"options.worktree.default_base",
		"worktree exec",
		"KILL",
		"--data-dir",
		"SLUG / BRANCH / SESSION / KILL / PATH",
		"126",
		"127",
		"--fetch",
		"options.worktree.fetch",
		"rush worktree merge <slug> --into <branch>",
		"exits **66**",
		"never pushes",
		"agent cannot call it",
		"synthesized: true",
		"--reconstruct",
		"--verify",
		"verify_failed",
		"options.max_concurrent_runs",
		"RUSH_MAX_RUNS",
		"--slot-wait",
		"slot_wait_ms",
		"slot_wait_timeout",
	} {
		require.Contains(t, worktreeRun, s, "docs/worktree-run.md must pin %q", s)
	}
	for _, s := range []string{"--wait-quota-reset", "provider_limit", "peak_hours"} {
		require.Contains(t, peakHours, s, "docs/peak-hours.md must pin %q", s)
	}
	// The playbook bodies must still carry the command+flag mentions the pin
	// table relies on — removing a mention must fail too.
	for _, s := range []string{
		"--wait-quota-reset",
		"--worktree",
		"--base",
		"--branch",
		"rush worktree exec",
		"--concurrent",
		"--retries",
		"--status",
		"--prompt-file",
		"--keep-branch",
		"--force",
	} {
		require.Contains(t, playbook, s, "combined playbook bodies must mention %q", s)
	}

	// Verify the pinned facts against the real CLI tree.
	root := cli.NewRootCmd()
	requireCommandFlags(t, root, []string{"run"}, "worktree", "--session")
	requireCommandFlags(t, root, []string{"run"}, "base", "options.worktree.default_base")
	requireCommandFlags(t, root, []string{"run"}, "branch", "slug")
	requireCommandFlags(t, root, []string{"run"}, "isolated-store", "--data-dir")
	requireCommandFlags(t, root, []string{"run"}, "wait-quota-reset", "provider_limit")
	for _, f := range []string{
		"session", "json", "role", "findings-from", "fail-on-review",
		"allow-peak-hours", "timeout", "timeout-extends-on-progress", "timeout-hard-cap",
		"stall-timeout", "idle-timeout", "on-finish", "format",
	} {
		requireCommandFlags(t, root, []string{"run"}, f, "")
	}
	findCommand(t, root, []string{"worktree", "list"})
	requireCommandFlags(t, root, []string{"worktree", "remove"}, "keep-branch", "")
	requireCommandFlags(t, root, []string{"worktree", "remove"}, "force", "live session lock")
	worktreeExec := findCommand(t, root, []string{"worktree", "exec"})
	require.True(t, worktreeExec.DisableFlagParsing, "worktree exec must disable flag parsing")

	requireCommandFlags(t, root, []string{"queue", "add"}, "worktree", "slug")
	requireCommandFlags(t, root, []string{"queue", "add"}, "base", "--worktree")
	requireCommandFlags(t, root, []string{"queue", "add"}, "branch", "--worktree")
	for _, f := range []string{"prompt-file", "role", "session", "max-cost", "max-tokens", "timeout"} {
		requireCommandFlags(t, root, []string{"queue", "add"}, f, "")
	}
	requireCommandFlags(t, root, []string{"queue", "run"}, "concurrent", "concurrently")
	requireCommandFlags(t, root, []string{"queue", "run"}, "retries", "transient")
	requireCommandFlags(t, root, []string{"queue", "run"}, "max-tasks", "")
	requireCommandFlags(t, root, []string{"queue", "run"}, "stop-on-fail", "")
	requireCommandFlags(t, root, []string{"queue", "list"}, "status", "")
	requireCommandFlags(t, root, []string{"queue", "list"}, "json", "")
	findCommand(t, root, []string{"queue", "show"})
	findCommand(t, root, []string{"queue", "rm"})
	findCommand(t, root, []string{"queue", "clear"})
	requireCommandFlags(t, root, []string{"queue", "clear"}, "status", "")

	requireCommandFlags(t, root, []string{"sessions", "inject"}, "status", "delivery status")
	requireCommandFlags(t, root, []string{"sessions", "inject"}, "session", "--status")
	for _, f := range []string{"message", "file", "interrupt", "json"} {
		requireCommandFlags(t, root, []string{"sessions", "inject"}, f, "")
	}
	requireCommandFlags(t, root, []string{"sessions", "fork"}, "cwd", "")
	requireCommandFlags(t, root, []string{"sessions", "fork"}, "session", "")
	requireCommandFlags(t, root, []string{"sessions", "kill"}, "wait", "")
	requireCommandFlags(t, root, nil, "data-dir", "")
	requireCommandFlags(t, root, []string{"sessions", "reset"}, "force", "")
	findCommand(t, root, []string{"sessions", "reap"})
	requireCommandFlags(t, root, []string{"sessions", "compact"}, "role", "")
	requireCommandFlags(t, root, []string{"sessions", "compact"}, "dry-run", "")
	requireCommandFlags(t, root, []string{"sessions", "compact"}, "force", "")
	requireCommandFlags(t, root, []string{"sessions", "compact"}, "json", "")

	for _, f := range []string{"review", "field", "json", "history", "check-capture"} {
		requireCommandFlags(t, root, []string{"result"}, f, "")
	}
	for _, f := range []string{"force-safe", "idle", "on-stuck", "timeout", "wait"} {
		requireCommandFlags(t, root, []string{"lock", "run"}, f, "")
	}
	requireCommandFlags(t, root, []string{"lock"}, "yes", "")
	for _, f := range []string{"worker", "reviewer", "smart", "fast", "global", "local"} {
		requireCommandFlags(t, root, []string{"models", "use"}, f, "")
	}
	requireCommandFlags(t, root, []string{"models", "state"}, "json", "")
	requireCommandFlags(t, root, []string{"models", "bump"}, "global", "")
	requireCommandFlags(t, root, []string{"models", "bump"}, "local", "")
	requireCommandFlags(t, root, []string{"providers", "set"}, "peak-hours", "")
	requireCommandFlags(t, root, []string{"providers", "set"}, "peak-hours-message", "")
	requireCommandFlags(t, root, []string{"providers", "set"}, "local", "")
	for _, seg := range []string{"pause", "resume", "list", "show"} {
		findCommand(t, root, []string{"providers", "peak-hours", seg})
	}
	requireCommandFlags(t, root, []string{"verify", "guards"}, "json", "")
	for _, path := range [][]string{
		{"ps"}, {"logs", "summary"}, {"batch", "add"}, {"batch", "run"}, {"batch", "show"}, {"batch", "stop"},
	} {
		findCommand(t, root, path)
	}

	// Stale sentences removed by this sweep must not come back.
	require.NotContains(t, playbook, "does not replace the session's `.out`",
		"old empty-stdout previous-envelope claim must stay removed")
	require.NotContains(t, readme, "leaves the previous latest `<session>.out` in place",
		"old mirror claim must stay removed")
	require.NotContains(t, worktreeRun, "leaves the previous latest `<session>.out` in place",
		"old mirror claim must stay removed")
	require.NotContains(t, playbook, "loop with `sleep`", "never tell the operator to sleep-loop")
	require.NotContains(t, readme, "loop with `sleep`", "never tell the operator to sleep-loop")

	// RUSH-DOCS-2 flags pinned against the real command tree.
	for _, f := range []string{"verify", "verify-rounds", "verify-lock", "verify-env", "verify-timeout", "fetch", "job-timeout", "slot-wait"} {
		requireCommandFlags(t, root, []string{"run"}, f, "")
	}
	requireCommandFlags(t, root, []string{"run"}, "verify", "verify_failed")
	requireCommandFlags(t, root, []string{"run"}, "verify-rounds", "Default 3")
	requireCommandFlags(t, root, []string{"run"}, "verify-lock", "Default: verify")
	requireCommandFlags(t, root, []string{"run"}, "verify-timeout", "Default 20m")
	requireCommandFlags(t, root, []string{"run"}, "verify-env", "KEY=VAL")
	requireCommandFlags(t, root, []string{"run"}, "fetch", "Never fetches when the branch already exists")
	requireCommandFlags(t, root, []string{"run"}, "fetch", "Requires --worktree")
	requireCommandFlags(t, root, []string{"run"}, "slot-wait", "NOT counted in --timeout")
	requireCommandFlags(t, root, []string{"run"}, "job-timeout", "30m")
	requireCommandFlags(t, root, []string{"run"}, "job-timeout", "10m")
	runCmdForDefaults := findCommand(t, root, []string{"run"})
	for flagName, want := range map[string]string{
		"verify-lock": "verify", "verify-rounds": "3", "verify-timeout": "20m0s", "slot-wait": "4h", "job-timeout": "",
	} {
		fl := runCmdForDefaults.Flags().Lookup(flagName)
		require.NotNil(t, fl, "run flag --%s missing", flagName)
		require.Equal(t, want, fl.DefValue, "run --%s default", flagName)
	}
	for _, seg := range []string{"show", "set", "clear"} {
		findCommand(t, root, []string{"limits", seg})
	}
	requireCommandFlags(t, root, []string{"limits", "set"}, "max-runs", "simultaneous rush run processes")
	findCommand(t, root, []string{"worktree", "merge"})
	requireCommandFlags(t, root, []string{"worktree", "merge"}, "into", "Target branch")
	for _, f := range []string{"dry-run", "ff", "message", "keep-conflicts", "force", "json"} {
		requireCommandFlags(t, root, []string{"worktree", "merge"}, f, "")
	}
	requireCommandFlags(t, root, []string{"result"}, "reconstruct", "Rebuild a minimal envelope")
	for _, f := range []string{"all-stores", "store", "since", "state"} {
		requireCommandFlags(t, root, []string{"sessions", "list"}, f, "")
	}
	requireCommandFlags(t, root, []string{"sessions", "list"}, "all-stores", "every discovered store")
	for _, path := range [][]string{{"sessions", "status"}, {"sessions", "last"}, {"sessions", "why"}} {
		requireCommandFlags(t, root, path, "store", "")
	}
	requireCommandFlags(t, root, []string{"queue", "add"}, "fetch", "rush run --fetch")
	for _, f := range []string{"verify", "verify-rounds", "verify-lock", "verify-env", "verify-timeout"} {
		requireCommandFlags(t, root, []string{"queue", "add"}, f, "")
	}
}

// TestConfigKeysNamedInDocsExistInConfigModel pins the config keys the
// playbook and README name against the real config model JSON tags
// (internal/config/model/config_mcp.go) by decoding a document that uses
// exactly those keys.
func TestConfigKeysNamedInDocsExistInConfigModel(t *testing.T) {
	t.Parallel()
	raw := `{
		"options": {
			"max_concurrent_runs": 3,
			"worktree": {"default_base": "origin/main", "fetch": true},
			"background_job_default_timeout_seconds": 1800,
			"background_job_idle_timeout_seconds": 600
		}
	}`
	var cfg cfgmodel.Config
	require.NoError(t, json.Unmarshal([]byte(raw), &cfg))
	require.NotNil(t, cfg.Options)
	require.Equal(t, 3, cfg.Options.MaxConcurrentRuns)
	require.NotNil(t, cfg.Options.Worktree)
	require.Equal(t, "origin/main", cfg.Options.Worktree.DefaultBase)
	require.True(t, cfg.Options.Worktree.Fetch)
	require.NotNil(t, cfg.Options.BackgroundJobDefaultTimeoutSeconds)
	require.Equal(t, 1800, *cfg.Options.BackgroundJobDefaultTimeoutSeconds)
	require.NotNil(t, cfg.Options.BackgroundJobIdleTimeoutSeconds)
	require.Equal(t, 600, *cfg.Options.BackgroundJobIdleTimeoutSeconds)
}

// TestEnvelopeFieldsNamedInDocsExistInRunResult pins every envelope field
// name the playbook and README use against app.RunResult's JSON tags.
func TestEnvelopeFieldsNamedInDocsExistInRunResult(t *testing.T) {
	t.Parallel()
	resultType := reflect.TypeOf(app.RunResult{})
	tags := jsonTagSet(resultType)
	for _, field := range []string{
		"exit_reason", "final_text", "error", "warnings", "review", "review_verdict", "review_error",
		"changed_files", "deleted_files", "last_text", "verify", "retry_after_seconds", "slot_wait_ms",
		"quota_reset_at", "resume_command",
	} {
		_, ok := tags[field]
		require.True(t, ok, "envelope field %q is named in the docs but missing from app.RunResult", field)
	}
	verifyField, ok := resultType.FieldByName("Verify")
	require.True(t, ok, "app.RunResult has no Verify field")
	verifyTags := jsonTagSet(verifyField.Type)
	for _, field := range []string{"round", "rc", "tail", "duration_ms"} {
		_, ok := verifyTags[field]
		require.True(t, ok, "verify entry field %q missing from the VerifyRound struct", field)
	}
}

// jsonTagSet collects the JSON tag names of every struct reachable from rt.
func jsonTagSet(rt reflect.Type) map[string]struct{} {
	tags, seen := map[string]struct{}{}, map[reflect.Type]bool{}
	var walk func(reflect.Type)
	walk = func(rt reflect.Type) {
		for rt.Kind() == reflect.Pointer || rt.Kind() == reflect.Slice || rt.Kind() == reflect.Array || rt.Kind() == reflect.Map {
			rt = rt.Elem()
		}
		if rt.Kind() != reflect.Struct || seen[rt] {
			return
		}
		seen[rt] = true
		for i := 0; i < rt.NumField(); i++ {
			if name, _, _ := strings.Cut(rt.Field(i).Tag.Get("json"), ","); name != "" && name != "-" {
				tags[name] = struct{}{}
			}
			walk(rt.Field(i).Type)
		}
	}
	walk(rt)
	return tags
}

// TestDocsNameOnlyRealConfigKeysAndEnvelopeFields scans EVERY mention of the
// new-feature name families in the playbook and docs, so a misspelling fails
// even when another mention spells the name right.
func TestDocsNameOnlyRealConfigKeysAndEnvelopeFields(t *testing.T) {
	t.Parallel()
	options := jsonTagSet(reflect.TypeOf(cfgmodel.Options{}))
	envelope := jsonTagSet(reflect.TypeOf(app.RunResult{}))
	envelope["slot_wait_timeout"] = struct{}{} // an exit_reason value, not a field
	docs := []string{
		loadRawSkillBody(t, "claude_slash_command"), loadRawSkillBody(t, "claude_crush_fallback_command"),
		loadRawSkillBody(t, "claude_wrush_command"), loadRawSkillBody(t, "claude_wcrush_command"),
		normalizedDoc(t, filepath.Join("..", "..", "..", "..", "..", "README.md")), normalizedDoc(t, filepath.Join("..", "..", "..", "..", "..", "docs", "worktree-run.md")),
	}
	check := func(pattern string, known map[string]struct{}, what string) {
		for _, doc := range docs {
			for _, name := range regexp.MustCompile(pattern).FindAllString(doc, -1) {
				_, ok := known[name]
				require.True(t, ok, "docs name %s %q, which does not exist in the real model", what, name)
			}
		}
	}
	check(`\b(?:background_job|max_concurrent)_[a-z_]+`, options, "config key")
	check(`\b(?:slot_wait|retry_after)_[a-z_]+`, envelope, "envelope field")
}

func findCommand(t *testing.T, root *cobra.Command, path []string) *cobra.Command {
	t.Helper()
	cmd := root
	for _, seg := range path {
		var child *cobra.Command
		for _, c := range cmd.Commands() {
			if c.Name() == seg {
				child = c
				break
			}
		}
		require.NotNil(t, child, "command %q not found under %q", seg, cmd.CommandPath())
		cmd = child
	}
	return cmd
}
