package install

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/PHPCraftdream/rush/internal/serve/cmd/admin/install/targets"

	"github.com/spf13/cobra"

	"github.com/stretchr/testify/require"
)

// runNativeInitCmdE installs the OpenCode/OMP native Markdown commands via
// the REAL cobra command constructor (not the unexported installer function):
// the command runs with --local against root as the process cwd, so output
// lands in <root>/.opencode/commands (resp. <root>/.omp/commands). This keeps
// the cross-family contract coverage on the same production entry points the
// CLI wires.
func runNativeInitCmdE(root string, newCmd func() *cobra.Command) error {
	// Run the real constructor's RunE with --local against root as the
	// process cwd (root must exist — MkdirAll first). SetArgs overrides the
	// test process's os.Args that cobra would otherwise default to; cwd is
	// captured before and restored after Execute because cmdkit.ResolveCwd
	// itself chdirs.
	if err := os.MkdirAll(root, 0o700); err != nil {
		return err
	}
	cmd := newCmd()
	cmd.SetArgs([]string{"--local"})
	prevWd, err := os.Getwd()
	if err != nil {
		return err
	}
	if err := os.Chdir(root); err != nil {
		return err
	}
	runErr := cmd.Execute()
	if chErr := os.Chdir(prevWd); chErr != nil {
		return chErr
	}
	return runErr
}

func runNativeInitCmd(t *testing.T, root string, newCmd func() *cobra.Command) {
	t.Helper()
	require.NoError(t, runNativeInitCmdE(root, newCmd))
}

func TestInstalledRushTemplatesPreserveLivenessAndCallerPolicyContract(t *testing.T) {
	temp := t.TempDir()
	t.Setenv("RUSH_GLOBAL_DATA", filepath.Join(temp, "global-data"))
	t.Setenv("RUSH_GLOBAL_CONFIG", filepath.Join(temp, "global-config"))
	t.Setenv("HOME", filepath.Join(temp, "home"))
	t.Setenv("USERPROFILE", filepath.Join(temp, "userprofile"))

	type installCase struct {
		name            string
		taskPlaceholder string
		body            func(t *testing.T, root string) string
	}
	cases := []installCase{
		{name: "claude", taskPlaceholder: "$ARGUMENTS", body: func(t *testing.T, root string) string {
			dir := filepath.Join(root, ".claude", "commands")
			require.NoError(t, installClaudeCommands(dir))
			require.NoError(t, writeWrushCommandToDir(dir))
			require.NoError(t, writeWcrushCommandToDir(dir))
			wrush := readTemplateFixture(t, filepath.Join(dir, "wrush.md"))
			wcrush := readTemplateFixture(t, filepath.Join(dir, "wcrush.md"))
			require.Contains(t, wrush, "absolute paths, subprocesses, other tools, or external workers may still access outside the worktree")
			// --worktree flag compatibility: --cwd refused, --data-dir accepted
			// and overriding the isolated per-session store.
			require.Contains(t, wrush, "is incompatible with `--cwd` (the worktree defines the working directory; `--data-dir` is not refused — an explicit `--data-dir` overrides `--isolated-store`'s per-session store)")
			require.Contains(t, wcrush, "`wrush.md` file in this same directory")
			return readTemplateFixture(t, filepath.Join(dir, "rush.md"))
		}},
		{name: "codex", taskPlaceholder: "$ARGUMENTS", body: func(t *testing.T, root string) string {
			require.NoError(t, targets.InstallCodexSkills(root))
			for _, name := range []string{"rush", "wrush", "wcrush"} {
				body := readTemplateFixture(t, filepath.Join(root, name, "SKILL.md"))
				if name == "rush" {
					require.Contains(t, body, "CI-only verification is requested")
					require.Contains(t, body, "A held child question remains answerable via `inject_agent`")
				}
				if name == "wrush" {
					require.Contains(t, body, "sibling `../rush/SKILL.md` file")
					require.Contains(t, body, "Worktree-scoped `rush run` is delegation layer one")
				}
				if name == "wcrush" {
					require.Contains(t, body, "Phase-2 verification follows caller policy")
					require.Contains(t, body, "sibling `../wrush/SKILL.md` file")
					require.Contains(t, body, "../wrush/SKILL.md's checklist")
				}
			}
			return readTemplateFixture(t, filepath.Join(root, "rush", "SKILL.md"))
		}},
		{name: "gemini", taskPlaceholder: "{{args}}", body: func(t *testing.T, root string) string {
			require.NoError(t, targets.InstallGeminiCommands(root))
			body := readTemplateFixture(t, filepath.Join(root, "rush.toml"))
			require.Contains(t, body, "CI-only verification is requested")
			return body
		}},
		{name: "grok", taskPlaceholder: "$ARGUMENTS", body: func(t *testing.T, root string) string {
			require.NoError(t, targets.InstallGrokSkills(root))
			body := readTemplateFixture(t, filepath.Join(root, "rush", "SKILL.md"))
			require.Contains(t, body, "CI-only verification is requested")
			return body
		}},
		{name: "qwen", taskPlaceholder: "{{args}}", body: func(t *testing.T, root string) string {
			require.NoError(t, targets.InstallQwenCommands(root))
			body := readTemplateFixture(t, filepath.Join(root, "rush.md"))
			require.Contains(t, body, "CI-only verification is requested")
			return body
		}},
		{name: "opencode", taskPlaceholder: "$ARGUMENTS", body: func(t *testing.T, root string) string {
			runNativeInitCmd(t, root, targets.NewOpencodeInitCmd)
			cmdDir := filepath.Join(root, ".opencode", "commands")
			body := readTemplateFixture(t, filepath.Join(cmdDir, "wcrush.md"))
			require.Contains(t, body, "Phase-2 verification follows caller policy")
			return readTemplateFixture(t, filepath.Join(cmdDir, "rush.md"))
		}},
		{name: "omp", taskPlaceholder: "$ARGUMENTS", body: func(t *testing.T, root string) string {
			runNativeInitCmd(t, root, targets.NewOmpInitCmd)
			cmdDir := filepath.Join(root, ".omp", "commands")
			body := readTemplateFixture(t, filepath.Join(cmdDir, "wcrush.md"))
			require.Contains(t, body, "Phase-2 verification follows caller policy")
			return readTemplateFixture(t, filepath.Join(cmdDir, "rush.md"))
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := tc.body(t, filepath.Join(temp, tc.name))
			for _, contract := range []string{
				"retain the handle and wait for that evidence",
				// Merged-feature facts (common blocks, all targets).
				// RUSH-DOCS-2 merged-feature facts (common blocks, all targets).
				"--verify-rounds",
				"verify_failed",
				"options.max_concurrent_runs",
				"RUSH_MAX_RUNS",
				"slot_wait_timeout",
				"rate_limited",
				"incomplete_stream",
				"retry_after_seconds",
				"options.worktree.fetch",
				"--reconstruct",
				"synthesized: true",
				"review_error",
				"rush sessions list --all-stores",
				"found in store <path>",
				"background_job_default_timeout_seconds",
				"background_job_idle_timeout_seconds",
				"reaction owed by the live driver",
				"a non-quota 429 on a later step of a multi-step",
				"--wait-quota-reset",
				"quota_reset_at",
				"compare instants, never clock readings",
				"changed_files",
				"deleted_files",
				"delete_files",
				"rush worktree exec <slug> -- <read-only command>",
				"options.worktree.default_base",
				"waiting_retry",
				"waiting_quota",
				"rush sessions inject --status <message-id>",
				"Continue from where you stopped. Do not redo finished work.",
				"exit code 0 for all three",
				"No numeric concurrent ceiling",
				"never infer physical process exit from `sessions why` saying `crashed`",
				"A top-level run can exit while other independent batch roots remain",
				"relevant owned/related batch work is terminal",
				"A held child question remains answerable via `inject_agent`",
				"`end_turn` ends an assistant turn, not necessarily the task",
				"`between_turns` means a run loop is still waiting/continuing",
				"`unknown` means the read did not establish state",
				"Output truncation and `sessions reset`/`delete` are not context compaction",
				"CI-only verification is requested",
				"Otherwise run only checks the caller authorized",
				"original supported role (`--role` is required)",
				"agent(resume_session_id=",
				"inspect_agent` reports `awaiting_answer` and `held_question` identity",
				"inject_agent(child_session_id=",
				"default six-hour (6 h) TOTAL wall-clock cap",
				"including active work and all waits",
				"progress does not reset this cap",
				"`RUSH_RUN_DEFAULT_HARD_TIMEOUT` overrides the default cap only",
				"A positive `--timeout` replaces the default cap",
				"`--timeout-extends-on-progress` extends only the per-turn stream watchdog, not the total deadline",
				"If the process remains alive 60 seconds later, the hard backstop force-kills it (exit 124)",
				"`--idle-timeout` (default `15m`)",
				"It watches turns only",
				"do not automatically raise `--timeout` or infer deadlock or its absence from a timeout",
				"`rush sessions compact <session> [--role worker|smart|fast|reviewer]` defaults to `worker`",
				"uses ordinary history summarization (`SummarizeNow`), not `Run`, a new leaf, replay, or a queue",
				"Role resolution is the session override then the matching configured slot; unavailable roles, including custom roles, error without fallback",
				"This is direct-provider-only; CLI backends are refused",
				"Combined live or unreadable activity refuses immediately under mailbox/OS-lock coordination; busy work is not killed, bypassed, queued, or automatically resumed",
				"A summary may exceed worker capacity; errors preserve original history, without a universal recovery guarantee",
				"an exact structured `context_length_exceeded` error certified before any output or usage (HTTP 400 or SSE `response.failed` or strictly guarded nested/flat `type=error` envelopes)",
				"one silent-prefix summary and continuation in that same session",
				"Partial, opaque, or uncertified output, transport errors, and NoReplay-fenced failures are never replayed",
				"captured matching worker session override/config (or covered per-call credentials)",
				"there is no silent role/provider fallback, and CLI workers are unsupported",
				"without re-executing accepted tools",
				"Missing/unavailable workers, unknown or insufficient capacity, budget caps, or failed/cancelled summaries fail truthfully",
				"history is not deleted before successful publication",
				"There is one recovery attempt and continuation; a second overflow is terminal",
				"no task size is guaranteed to fit",
				"This does not resurrect an already-exited process; an ordinary run/resume requires the matching installed release",
				"Ended external processes are not resurrected; no consumer-session mutation occurs",
				"With no session, `rush sessions compact` remains database-only SQLite `VACUUM`",
				"`--dry-run`, `--force`, and `--json` are DB-only and rejected with a session even when false; `--role` without a session is rejected",
				"Database `--dry-run` may checkpoint WAL",
				"Output truncation and `sessions reset`/`delete` are not context compaction",
				"## Time limits",
				"## Task",
			} {
				require.Contains(t, oneLine(body), contract)
			}
			taskSlot := "## Task\n\n" + tc.taskPlaceholder
			require.Equal(t, 1, strings.Count(body, taskSlot))
			if tc.taskPlaceholder == "{{args}}" {
				require.Equal(t, 1, strings.Count(body, "{{args}}"))
				require.NotContains(t, body, "$ARGUMENTS")
			} else {
				require.NotContains(t, body, "{{args}}")
			}
			require.Equal(t, 1, strings.Count(body, "## Time limits"))
			require.Equal(t, 1, strings.Count(body, "## Task"))
			require.NotContains(t, body, "`crashed` means process gone")
			require.NotContains(t, body, "Confirm process termination with `why` or `show")
		})
	}
}

func TestInstalledFallbackGuidanceDistinguishesContextCapacityFromQuota(t *testing.T) {
	temp := t.TempDir()
	t.Setenv("RUSH_GLOBAL_DATA", filepath.Join(temp, "global-data"))
	t.Setenv("RUSH_GLOBAL_CONFIG", filepath.Join(temp, "global-config"))
	t.Setenv("HOME", filepath.Join(temp, "home"))
	t.Setenv("USERPROFILE", filepath.Join(temp, "userprofile"))

	cases := []struct {
		name    string
		path    string
		install func(root string) error
	}{
		{name: "claude", path: filepath.Join(".claude", "commands", "rush-fallback.md"), install: func(root string) error {
			return installClaudeCommands(filepath.Join(root, ".claude", "commands"))
		}},
		{name: "codex", path: filepath.Join("rush-fallback", "SKILL.md"), install: targets.InstallCodexSkills},
		{name: "gemini", path: "rush-fallback.toml", install: targets.InstallGeminiCommands},
		{name: "grok", path: filepath.Join("rush-fallback", "SKILL.md"), install: targets.InstallGrokSkills},
		{name: "qwen", path: "rush-fallback.md", install: targets.InstallQwenCommands},
		{name: "opencode", path: filepath.Join(".opencode", "commands", "rush-fallback.md"), install: func(root string) error {
			return runNativeInitCmdE(root, targets.NewOpencodeInitCmd)
		}},
		{name: "omp", path: filepath.Join(".omp", "commands", "rush-fallback.md"), install: func(root string) error {
			return runNativeInitCmdE(root, targets.NewOmpInitCmd)
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := filepath.Join(temp, tc.name)
			require.NoError(t, tc.install(root))
			fallback := readTemplateFixture(t, filepath.Join(root, tc.path))
			require.Contains(t, fallback, "A context-capacity overflow is NOT account quota exhaustion and does not arm or activate fallback.")
			// Merged-feature facts every target's fallback must carry: the
			// in-run quota wait and its non-trigger phrasing.
			require.Contains(t, fallback, "--wait-quota-reset")
			require.Contains(t, fallback, "Also not triggers:")
			require.Contains(t, fallback, "never reroutes to another model/provider or adds `--allow-peak-hours`")
			require.Contains(t, fallback, "retry_after_seconds")
			require.Contains(t, fallback, `exit_reason: "rate_limited"`)
			require.Contains(t, fallback, "Follow `/rush`'s bounded context recovery or its reported refusal; do not route around terminal recovery.")
			require.NotContains(t, fallback, `"context window exceeded"`)
			require.NotContains(t, fallback, `"quota exceeded"`)
			// Recoverable issues are no longer an unconditional same-session retry
			// mandate; retry is gated on caller/operator authorization and /rush's
			// safe-resume rules.
			require.NotContains(t, fallback, "all of those mean **re-run `rush run` against the same `--session`**, not switch")
			require.Contains(t, fallback, "all of those are recoverable issues, not triggers: switch nothing, and re-run `rush run` against the same `--session` only when caller/operator-authorized")

			if tc.name == "claude" {
				require.Contains(t, fallback, "provider explicitly reports account quota exhaustion")
				require.Contains(t, fallback, "is in peak hours (")
				require.Contains(t, fallback, "rush-fallback state (persistent — do not complete)")
				// `RESUME AT: unknown` (or no usable time) means NO timed cron: no
				// CronCreate, no assumed armed cron; UNTIL is `unknown` and only
				// /rush-fallback clear or explicit operator direction (honoring
				// /rush's authorization and safe-resume rules) resumes rush run.
				require.Contains(t, fallback, "If it says `RESUME AT: unknown` or supplies no usable time, there is no timed resume: set `UNTIL: unknown` and `CRON_JOB_ID: none`, create no cron, and do not assume an active cron already exists")
				require.Contains(t, fallback, "Only with a concrete reopen time, create the one-shot auto-revert cron below and save its id as `CRON_JOB_ID`; with no timed resume, skip this step.")
				require.Contains(t, fallback, "ends a fallback with no timed resume (hard limit or `RESUME AT: unknown`)")
				require.Contains(t, fallback, "only `/rush-fallback clear` or explicit operator direction — honoring `/rush`'s caller/operator authorization and safe-resume rules — ends this state")
				require.Contains(t, fallback, "When a cron was armed, the scheduled cron owns the reopen decision; with no cron (hard-limit, or peak-hours with no timed resume), no automatic resume exists")
				require.Contains(t, fallback, "CronCreate")
				require.NotContains(t, fallback, "The scheduled cron owns reopen decision.")
				// Full guidance gives the timestamp shape only when a reopen time is
				// known; without one PeakHoursGuidance emits `RESUME AT: unknown`.
				require.Contains(t, fallback, "**Full guidance:** includes `RESUME AT:` with a local date-time and RFC3339 timestamp when a reopen time is known, or `RESUME AT: unknown` when no usable reset time exists; it also includes `peak-hours window`; emitted by Rush's peak-hours guidance (`PeakHoursGuidance`) for top-level refusal.")
				require.NotContains(t, fallback, "RESUME AT: (local date-time + RFC3339)")
				// Hard-limit section agrees with the active-state rule: clear OR
				// explicit operator direction under authorization/safe-resume rules.
				require.Contains(t, fallback, "Only `/rush-fallback clear` or explicit operator direction — honoring `/rush`'s caller/operator authorization and safe-resume rules — ends it")
				require.NotContains(t, fallback, "Only `/rush-fallback clear` ends it")
			}
		})
	}
}

func TestInstalledWrushAndWcrushRespectParentOwnershipAndCIOnly(t *testing.T) {
	temp := t.TempDir()
	t.Setenv("RUSH_GLOBAL_DATA", filepath.Join(temp, "global-data"))
	t.Setenv("RUSH_GLOBAL_CONFIG", filepath.Join(temp, "global-config"))
	t.Setenv("HOME", filepath.Join(temp, "home"))
	t.Setenv("USERPROFILE", filepath.Join(temp, "userprofile"))

	claudeDir := filepath.Join(temp, "claude", ".claude", "commands")
	require.NoError(t, writeWrushCommandToDir(claudeDir))
	require.NoError(t, writeWcrushCommandToDir(claudeDir))
	wrush := readTemplateFixture(t, filepath.Join(claudeDir, "wrush.md"))
	wcrush := readTemplateFixture(t, filepath.Join(claudeDir, "wcrush.md"))

	require.Contains(t, wrush, "Only after the `rush run` process has physically exited")
	require.Contains(t, wrush, "task's relevant owned/related batch work is terminal")
	require.Contains(t, wrush, "is incompatible with `--cwd` (the worktree defines the working directory; `--data-dir` is not refused — an explicit `--data-dir` overrides `--isolated-store`'s per-session store)",
		"--worktree rejects --cwd but accepts --data-dir overriding the isolated store")
	require.Contains(t, wrush, "The invoking parent owns any commit and worktree/branch cleanup")
	require.Contains(t, wrush, "Commit the transferred changes in the primary branch only after reviewing the staged diff")
	require.Contains(t, wrush, "After the merge is committed, remove the worktree")
	require.Contains(t, wrush, "Worktree transfer, commit, and removal are not automatic cleanup requirements")
	// Merged-feature facts: read-only inspection, default base, delete_files
	// journaling, and the in-run quota wait.
	require.Contains(t, wrush, "rush worktree exec <slug> -- <read-only command>")
	require.Contains(t, wrush, "options.worktree.default_base")
	require.Contains(t, wrush, "delete_files")
	require.Contains(t, wrush, "deleted_files")
	require.Contains(t, wrush, "--wait-quota-reset")
	require.Contains(t, wcrush, "do not commit or remove the worktree unconditionally")
	require.Contains(t, wcrush, "`/wrush`'s dedicated git worktree and no-sub-agent-commit/push rule remain in force")
	require.Contains(t, wcrush, "The invoking parent owns transfer, commit, and cleanup")
	require.Contains(t, wcrush, "authorized and after physical process plus relevant batch termination")
	require.Contains(t, wcrush, "When authorized after these gates, the parent commits only those changes before removing the worktree")
	require.Contains(t, wcrush, "when CI-only execution is requested")
	require.Contains(t, wcrush, "wrush.md's checklist")
	require.Contains(t, wcrush, "parent commits only those changes before removing the worktree")
	require.Contains(t, wrush, "--fetch")
	require.Contains(t, wrush, "options.worktree.fetch")
	require.Contains(t, wrush, "--verify")
	require.Contains(t, wrush, "verify_failed")
	require.Contains(t, wrush, "rush worktree merge <slug> --into <branch>")
	require.Contains(t, wrush, "a lane's agent cannot call it")
	require.Contains(t, wrush, "synthesized: true")
	require.Contains(t, wcrush, "--verify-rounds")
	require.Contains(t, wcrush, "verify_failed")
	require.Contains(t, wcrush, "--reconstruct")
	// Merged-feature facts: delete_files tool, envelope file lists, and
	// reading the envelope instead of peeking at git status.
	require.Contains(t, wcrush, "delete_files")
	require.Contains(t, wcrush, "changed_files")
	require.Contains(t, wcrush, "deleted_files")
	require.Contains(t, wcrush, "instead of `git status` peeking")
	require.NotContains(t, wcrush, "MUST run these memory-light checks")
	require.NotContains(t, wcrush, "go build ./...")
	require.NotContains(t, wcrush, "go vet ./...")
}

func readTemplateFixture(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	return string(data)
}
