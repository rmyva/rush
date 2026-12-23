# Rush — Development & Merge Guide

This file is the repository's working guidance. **"Upstream" in this
repository means our own repository, `PHPCraftdream/rush` (git remote
`origin`).** The project began as a fork of `charmbracelet/crush` and no
longer follows it: that project is **not tracked** — do not add it as a
remote, fetch from it, merge it, cherry-pick from it or port its commits.
The CI validation fork `rmyva/rush` (git remote `rmyva`) is a separate
thing, see "Remotes and Merge Workflow".

## The Golden Rule

**This repository's own history is the only source of truth.** Behaviour
and structure are decided here: by the plan in `docs/plans/`, by the
guards in `.githooks/`, and by the rules below. Nothing is imported from
`charmbracelet/crush`, and no commit message, branch or note refers to it
as a source.

## Review Stop Rule — When a Review Series Ends

Reviews of this repository MUST have a termination condition. Without one
they do not converge: reviewing concurrent code over shared mutable state
always yields one more reachable interleaving, and every guard added to
close one widens the state space for the next. That is not hypothetical —
it is what happened to `internal/agent/tools/mcp/init.go` between
2026-09-02 and 2026-09-09: 683 lines held steady for two weeks, then grew
to 6478 across ~150 `fix:` commits in one week, while still producing
fresh P0 defects. See `docs/plans/2026-09-09-mcp-consolidation-plan.md`.

The rule, for every review cycle:

- **P0/P1 with a reproducible failure scenario** — fix in the same cycle.
  "Reproducible" means a concrete input/state that produces a wrong result,
  a crash, or a hang; not "this interleaving looks unprotected".
- **P2/P3** — record in the backlog, **do NOT fix in the same cycle**.
  They are inputs to a future planned piece of work, not to this one.
- **A review that finds no P0/P1 ends the series.** Do not schedule the
  next round to confirm the absence.

A follow-up round is justified only by a new P0/P1, a new subsystem, or an
explicit operator request — never by "the previous review's P3 list is
still open".

## No Source File Over 1000 Lines

A hand-written `.go`, `.ts` or `.tsx` file over 1000 lines gets
decomposed. This is the operator's rule, and it is backed by checks
because the informal version of it decayed — `init.go` above is what
that looks like.

Three layers enforce it:

- `.githooks/check_file_size.sh`, run by `pre-push`, over every tracked
  `.go`/`.ts`/`.tsx` file. Generated files are skipped by their
  `Code generated … DO NOT EDIT` marker, not by name.
- `revive`'s `file-length-limit` in `.golangci.yml`, at the same 1000
  with `skipComments`/`skipBlankLines` both false so the count matches
  `wc -l`.
- `max-lines` in `web/.oxlintrc.json` for the TypeScript side.

`.githooks/file_size_allowlist.txt` is a **ratchet, not an exemption
list**: a listed file may stay over the limit but fails the moment it
grows, and fails just as loudly once it drops to the limit and is still
listed. The allowlist is the single source of truth; the `.golangci.yml`
exclusions are derived from it, and `.githooks/check_file_size_selftest.sh`
asserts that bijection in both directions. When you decompose a file,
remove it from **both** lists in the same commit.

Sprint 0 added stricter bands on top of this: `.githooks/check_file_size_900.sh`
makes the 901 to 1000-line band blocking through its own ratchet (goal: no
hand-written source file over 900 lines; lanes keep files at 880 lines or
fewer), and `.githooks/check_dir_entries.sh` and `.githooks/check_dir_files.sh`
enforce the directory rules (10 sources and 10 child directories, at most
21 files with tests per directory) with temporary ratchet rows.

**"Into a folder" means files in the same package directory, never a
sub-package.** Go treats a directory as one package, so moving a
declaration between files in it changes nothing — no visibility change,
no import change, no initialization-order change. A sub-package would
force exporting whatever crosses the new boundary, which for the MCP
package means its twelve package-level variables: the globals migration
this repository examined and rejected, arrived at through the back door.

Prove a split is a pure move before believing it:

```bash
git show HEAD:<old>.go | grep -hE '^(func|type|var|const) ' | sort > before.txt
cat <new...>.go        | grep -hE '^(func|type|var|const) ' | sort > after.txt
diff before.txt after.txt          # MUST be empty
```

For TypeScript the equivalent oracle is the sorted list of exported
names. For test files, also check the test-function count is unchanged.

## The MCP Subsystem — Read the Registry First

`internal/agent/tools/mcp` is this repository's most defect-dense subsystem and
the one where reviews stopped converging. Before changing anything in
it, read `docs/mcp-invariants.md`: 25 invariants, each anchored to the
code that enforces it and mapped to the tests that would catch its
violation. The map is maintained — the ten-file split re-anchored every
row in the same commit that moved the code, because a registry that lies
about where its law lives is worse than no registry.

Two conclusions from that work, so they are not re-litigated:

- **The package's globals are not migrating to `Owner`.** It was costed:
  `docs/plans/mcp-ownership-design.md` measured the full migration's
  benefit at 33 lines, because the identity branches degenerate into
  closing-fences rather than disappearing. 20 of the 25 invariants are
  mechanical — they constrain ordering within one owner and survive
  per-owner state unchanged, so the migration would not have prevented
  either P0 this subsystem actually produced.
- **Multi-`App` isolation is an API problem, not a state problem.**
  It is solved by the two-tier surface (methods on `*Owner`, package
  functions delegating to the process-current one) plus standalone
  owners, not by moving state.

## What This Repository IS — Identity

The project is positioned as **agent-tooling**: a CLI optimised for
delegation from Claude Code / orchestrators / scripts. The crown jewels
are:

- `rush run` non-interactive entry point + agent harness
- `sessions` subcommand family (pick / watch / tree / kill / locks /
  purge / reap / gc / grep / diff / cost / fork)
- `cliprovider` — invoke local `claude` / `gemini` / `codex` / `qwen`
  CLIs as fantasy.Provider
- `agentguard` — block sub-agents from touching shared git/state
- `agentic_fetch_tool`, `hooked_tool`, `loop_detection`,
  `stream_watchdog`, `usage_fallback`, `notify`
- `claude-init` / `claude-del` — install slash-commands + sub-agents
  into `.claude/{commands,agents}/`
- Per-model atoms + short codes (`fl`, `ox`, `s46xx`, …) in
  `internal/serve/cmd/modelctl/models/atoms/models_atoms.go`
- React web UI under `web/` (Playwright e2e); the terminal UI was removed
- Pre-push hook mirroring CI under `.githooks/pre-push`
- `/wcrush` — the two-phase delegation contract (see below)

## `/wcrush` — Write in Parallel, Verify in Series

`/wcrush` is `/wrush` plus one hard rule: **the sub-agent never runs
tests.** Phase 1 writes the code and proves it compiles — `go build`,
`go vet`, `gofmt` are required, not optional — then hands over with a
written list of what it wrote, what each test is meant to catch, and the
revert-check it intends for each. Phase 2 resumes the *same* session
(`rush run --role smart --session <id>`; omitting `--role` exits 1
immediately) once the orchestrator authorises the runs.

Two reasons, and the second is not theoretical:

- **Memory.** Two concurrent `go test -race` runs on this machine hit
  Windows `ERROR_COMMITMENT_LIMIT` (`errno=1455`) and take each other
  down. Thinking and writing cost almost nothing; the suites are the
  expensive part, so they serialise. Note this bites for heavy
  *compilation* too, not just tests — two agents each driving builds
  over a large package is enough.
- **Safety.** An agent that never runs tests never neuters production
  code to watch one fail, so it cannot die mid-revert-check and leave
  the neutering behind. That happened: an agent hung having injected a
  `lifecycleMu.Lock()` around a disk read, and only worktree isolation
  kept it out of the main checkout.

One thing the command's own body gets wrong if read literally: the
`smart` role has **no write tools** and always delegates to a worker.
Do not instruct such an agent not to spawn sub-agents — it will obey and
be unable to do the task. Give it the task and wait; how it delegates is
its own business.

### The memory ceiling is shared, not per-process

5 GB is the operator's stated ceiling for what any one heavy operation
on this machine may claim — and it is a ceiling on top of everything
else already running (other agents, the IDE, the OS), not a personal
allowance for that operation alone. Claim well under it, not up to it.

Never run a full-tree `go test ./...`, `go build ./...` or
`golangci-lint run` bare. Wrap it in `win-nice`'s `capm`, and serialise
both across packages and within them: `capm 2g go test -p 1 -parallel 1
-count=1 ./...`. `-p 2`/`-parallel 2` is not "safely under the ceiling"
once every other process on the box is counted too.

Two failures from one session established why this is a hard rule, not
a suggestion: a bare `go test ./...` crashed the Go runtime itself with
a stack overflow (`Exception 0xc00000fd`, exit 139) — not a test
failure, the test binary dying — and three separate `errno=1455`
(`ERROR_COMMITMENT_LIMIT`) kills came from ordinary-looking parallel
Go builds/lints that individually looked fine. `capm 12g`, then `capm
5g`, were both tried and both corrected downward before `capm 2g -p 1`
finally ran clean twice in a row.

One exception, measured on 2026-12-14: linking the app-sized test binaries
(`internal/serve/cmd/cli` and `internal/serve/cmd/cli/clie2etest`) needs
more than 2 GB. Under `capm 2g` the linker climbs to the cap and then
freezes without exiting (CPU flat for 8+ minutes, no error), so the
caller hangs; the same test passes in 8-14 s under `capm 3g`. Run those
packages under `capm 3g`. The same freeze was measured on 2026-12-22 for
`internal/agent` and `internal/app`. A frozen command under `rush lock run` is now
stopped by default after the idle window (`--on-stuck=auto`).

## Removed Subsystems — Do NOT Re-add

These were deliberately removed; do not bring them back:

| Removed subsystem | Notes |
|---|---|
| **Bubble Tea TUI** | `internal/tui/` does not exist; the web UI under `web/` replaces it |
| YOLO / auto-approve UI and its permission test files | removed in `b46dae6c` and `5c323b55`; only the non-interactive `rush run` auto-approve remains |
| Taskfile.yaml, swagger stub, nix, playwright temp | removed in `52bb90f8` |
| CLA bot infrastructure | not used |
| Auto-update / scheduled chores | the `.github/workflows/nightly.yml` cron is disabled; do not enable any cron (scheduled workflows were disabled to stop emails) |
| `--effort high` thinking-model variants | deprecated (`8b3707dd`); do not re-add |
| localStorage settings | settings live in the backend (`8868dced`); do not re-introduce client-side persistence |
| LSP integration | no `internal/lsp` package exists and nothing imports one; no LSP-backed agent tools (`lsp_definition`, `lsp_rename`, `lsp_call_hierarchy`, `lsp_symbols`) |

## Subsystems This Repository Owns

### Multi-client / multi-session
- Sessions use a lock-file + heartbeat model in the sessions command
  family (`internal/serve/cmd/sessions/live/locks/` and
  `internal/serve/cmd/sessions/live/`): 10s touch, 20s expiry,
  auto-clear stale locks > 60s, `kill` enforces taskkill /F /T on
  Windows. This is intentional and battle-tested.
- The multi-session engine was built for N truly concurrent `rush run`
  sessions from the start (see the "drives N concurrent web sessions"
  note in `internal/agent/coordinator.go`). Session-dispatch races in
  shared code such as `internal/agent/coordinator.go` and
  `internal/agent/agent.go` are judged against THIS session model
  (lock-file + heartbeat, N independent sessions).

### Web UI / WebSocket
- React (`web/`) + a WebSocket server; there is no terminal UI.

### Agent / coordinator / CLI provider
- Own implementations: `agentguard`, `cliprovider`, `hyper`,
  `agentic_fetch_tool`, `hooked_tool`, `loop_detection`,
  `stream_watchdog`, `usage_fallback`, `notify`, `prompt` (current paths
  are in the Quick Reference table and in `docs/modules.md`).

### Provider-model registry
- `internal/serve/cmd/modelctl/models/atoms/models_atoms.go` holds the
  atoms and short codes (`fl`/`oh`/`s46xx`/...) and a curated
  `atomRegistry`.

### Slash-commands / agents installer
- `internal/serve/cmd/admin/install/claude_init.go` and `claude_del.go`
  install `/rush` and per-model commands (`fl`, `ox`, etc.) plus
  sub-agents into `.claude/{commands,agents}/`.

### CI / hooks
- `.github/workflows/nightly.yml` (cron disabled),
  `.github/workflows/ci-security.yml` and `.githooks/pre-push`, which
  mirrors CI. Do NOT enable any cron.

## Remotes and Merge Workflow

Remotes:

- `origin` = `PHPCraftdream/rush`: our repository and the authoritative
  `main` ("upstream" in this document). Pull requests are merged here.
- `rmyva` = `rmyva/rush`: the CI validation fork. **Every new CI run goes
  there**, probes and full runs alike (operator's rule, 2026-12-23 evening;
  it replaces full runs on `origin`). `flake-probe.yml` is disabled on
  `origin`: do not enable it or rename around it. Probes share the fork's
  runners with a full run. The fork's `main` is kept level by fast-forward
  only, never forced. A local pre-push guard refuses a push to the fork while the
  account it watches has CI runs by someone else in the last two hours; our
  own runs do not count. Do not work around a refusal: wait until the time
  it names or ask the operator.
- `origin` starts a run by itself for a pull request and for a push to
  `main`: cancel your own runs there. A dispatch defaults to
  the affected tier (`full=false`, run name `ci [quick]`); a full run
  (`full=true`) is for a train and for the last head before a deploy.
- `charmbracelet/crush` is not a remote and is never fetched.

Workflow for a change:

1. Work on a lane branch in its own worktree under `worktrees/`.
2. Probe the lane in the fork (`flake-probe/<name>`), then push the train's
   head to the fork as `validation/<slug>` and run
   `gh workflow run ci.yml --repo rmyva/rush --ref validation/<slug> -f full=true`.
3. On a green run of that exact head, push the branch to `origin`, open its
   pull request and merge it there with
   `--merge --match-head-commit <sha>`. Read the job list, not only the
   failures: when `checks` fails, `tests` is skipped and proves nothing. If `origin/main` moved and
   shares a file with the pull request, merge `origin/main` into the
   branch and validate again.
4. Delete the worktree, the local branch, the `origin` branch and any
   `validation/<slug>` branch; then bring every branch level: local
   `main` contains `origin/main`, and the fork's `main` is fast-forwarded
   to `origin/main`. Always keep all branches up to date.

## Running a Wave of Lanes

Measured on 2026-12-21: twelve lanes at once exhausted the Windows commit
limit and killed three drivers, and every heavy test waited in one machine
queue. These rules follow from that.

- **At most five writing lanes at a time.** The rest wait for a free slot
  and enough free memory; more lanes only lengthen the shared queue.
- **Defects before features.** A P0/P1 found while running lanes takes the
  next free slot.
- **Locally only the linter and the formatter run** (operator's decision of
  2026-12-22). No tests, `go build`, `go vet` or mutation runs on this
  machine, for the orchestrator and for agents alike; golangci-lint also
  proves that the code compiles. Tests run in GitHub CI only. This replaces
  every older instruction here to run a test locally.
- **CI starts as soon as the diff is read and lint is clean.** Read test code
  as carefully as production code: CI is its first run. Read the log of a
  failed job as soon as that job ends, not when the run ends: a watcher that
  waits for the whole run hides it. A new head goes to a new
  `validation/<slug>-r<n>` branch, because only a dispatch on the same branch
  cancels the old run. On 2026-12-23 a green fix waited 45 minutes for an old
  run to finish under the shared name.
- **A fix explains every line of the failure.** Match each distinct assertion
  and each logged error of all failed jobs to a cause before calling it
  fixed. On 2026-12-23 a fix silenced one symptom, while the refused tool
  schema named in the same log still stopped every CLI sub-agent.
- **Lanes that touch the same shared file merge as one train.** Collect up
  to four accepted lanes in one integration branch, resolve the shared
  files and regenerate the command-tree golden once, and validate once.
- **Finish accepted lanes first, but do not idle while CI runs.** Reading,
  merging and cleanup come before launching. While a train only waits for
  its run, start independent lanes from the train's head: that head becomes
  part of `main` unchanged, because trains land as merge commits. A task is
  blocked by a train only when it edits the same files or needs its deploy.
- **A train closes when its first full run starts.** After that only fixes
  for that run go in; new lanes wait for the next train. Train 6 kept
  growing to 53 commits and 201 files while its runs failed.
- **The probe runs first, the full run after a green probe.** CI uses
  `-failfast`, so a failed run names one failure per package. Push a probe
  branch that runs the touched packages without `-failfast`, never merge it,
  and dispatch the full run when it is green. Measured on 2026-12-23: 7 of the
  last 10 full runs failed after 59 to 114 minutes each, and in all 5 pairs
  the probe gave the same verdict in 20 to 38 minutes.
- **Every lane is probed alone, right after its commit.** Do not wait for the
  train, and do not start a lane on top of one whose probe is not green yet.
  A defect found only by reading the code also needs its fix removed in the
  probe: the new test must fail there, or the defect is not proved. That
  probe names the new tests with `-run` and only their package, and lint
  proves first that it compiles. On 2026-12-23 such a check was dispatched as
  a whole affected run: it held four Windows runners while the full run of a
  train waited 28 minutes in the queue.
- **One heavy run at a time.** While a train's full run is queued or running
  in the fork, start no other full or affected run; lanes go as probes over
  the touched packages only. An affected run took 50 minutes and hides
  failures behind `-failfast`; a probe names them all.
- **The `.githooks/check_*.sh` guards run before a probe.** Lint and tests do
  not check file sizes, directories or layers: on 2026-12-23 a lane with clean
  lint and a green probe was two lines over the 900-line guard.
- **One merge base before the full run.** If `git merge-base --all origin/main
  HEAD` names more than one commit, merge `origin/main` into the train first.
  On 2026-12-23 GitHub refused PR 831 as conflicting although git merged it
  cleanly, and the validated head could not land.
- **No nested pull requests.** Never keep two open pull requests where one
  contains the other. On 2026-12-22 three nested ones ran together: their
  jobs waited 754 job-minutes and ran 572, and the middle one could not be
  merged once the first had landed. One train is one pull request.
- **One run for the merge and for the deploy.** The last train before a
  deploy is dispatched with `full=true`, so the run that
  validates it is also the full run; no second full run on `main` follows.
  The run is still named `ci [quick]`: the name reads only the pull request
  label.
- **A dormant step is done only when the real path reaches it.** A test that
  replaces the executor, the question's assignee or the tool registry proves
  everything except what it replaced. An enabling task begins with an
  end-to-end test through the public entry, written first and failing.
  LOCAL-Q looked ready to switch on and needed six more fixes because every
  earlier step was tested with a substitute.
- **Lanes are written by `sm` sub-agents** (the operator's latest decision
  of 2026-12-22; it replaces `rush run` lanes), one worktree each. They write code and tests, name for each
  test the one-line change that must break it, and commit nothing; the
  orchestrator reads the diff, runs lint and commits. Open decisions in a
  lane's report go into the plan or a task before the lane is accepted.
- **The task list shows real execution.** `in_progress` means somebody works
  on it now. A finished lane waiting for its merge is `completed`; the train
  task lists the lane and carries the merge, so a completed lane task may be
  deleted at any time. A lane whose probe fails goes back to `in_progress`.

## Subagents Working on This Repo

If you are a delegated worker (Task tool / sub-agent), in addition to
the shared-workspace git-safety clause already in your prompt:

- **Do not fetch, merge or port anything from `charmbracelet/crush`.**
  Ever; it is not tracked.
- **Do not run any tests locally.** Only the linter and the formatter;
  tests run in GitHub CI.
- **Do not touch CLAUDE.md** (this file) unless explicitly told to.
- **Do not touch `.github/workflows/`** to re-enable cron schedules.
- **Do not delete `web/dist/.gitkeep`** — it's required by
  `//go:embed all:dist` for CI builds; a web build may erase it, restore
  it and never commit its deletion.
- **Never exercise `rush models`/`rush providers`/anything that
  writes config against the machine's real global config**, even
  when told to "isolate" via `--cwd`. `--cwd` only affects
  *workspace*-scope config; it does nothing for *global*-scope writes
  (`rush models use` defaults to global scope). The only thing that
  isolates global scope is setting the `RUSH_GLOBAL_DATA` env var to
  a throwaway directory for that invocation — confirmed necessary the
  hard way multiple times in one session, when "isolated" manual
  verification in an agent's own report turned out to have silently
  overwritten the operator's real, in-use model configuration anyway.
  If your task instructions say "isolate manual CLI exercising" and
  don't spell out `RUSH_GLOBAL_DATA` explicitly, set it yourself
  before running anything that writes — don't assume `--cwd` alone is
  enough, and don't trust your own past invocation was isolated
  without re-checking the real global config file afterward.
- **`RUSH_GLOBAL_DATA` isolates only ONE of two real config paths.**
  This machine (and likely any dev machine that's run `rush` outside
  a container) also has a SEPARATE real config file reached via
  `GlobalConfig()` (gated by `RUSH_GLOBAL_CONFIG`/`XDG_CONFIG_HOME`,
  not `RUSH_GLOBAL_DATA`) — found to hold the live provider API key
  and MCP server definitions, distinct from the `GlobalConfigData()`
  path the bullet above covers. Setting `RUSH_GLOBAL_DATA` alone
  still leaks real credentials/MCP config into a "manually isolated"
  run. For genuine isolation, set BOTH `RUSH_GLOBAL_DATA` and
  `RUSH_GLOBAL_CONFIG` to throwaway directories, or better, put test
  config in a project-local `rush.json` instead of relying on either
  global path — `GlobalConfigData()`'s target behaves as an
  app-managed scratch file the app itself can rewrite/clear between
  runs, not a stable place to seed test state.

## Quick Reference — Where Things Live

| Concern | File |
|---|---|
| Atoms / short codes | `internal/serve/cmd/modelctl/models/atoms/models_atoms.go` |
| CLI providers (claude/gemini/codex/qwen) | `internal/agent/provider/cliprovider/provider.go` |
| Ping (incl. CLI providers) | `internal/serve/cmd/modelctl/ping/ping.go` |
| Sessions CLI family | `internal/serve/cmd/sessions/` (`cleanup`, `live`, `report`, `state`, `view`) |
| Slash-command / agent installer | `internal/serve/cmd/admin/install/claude_init.go`, `claude_del.go` |
| Slash-command body | `internal/serve/cmd/admin/install/claude_slash_command.yaml` |
| Agent guard rails | `internal/agent/safety/agentguard/` |
| Stream watchdog | `internal/agent/runtime/exec/watchdog/stream_watchdog.go` |
| Loop detection | `internal/agent/runtime/exec/drainctl/loop_guard.go` |
| Module registry / past moves | `docs/modules.md`, `docs/package-moves.md` |
| Web UI | `web/` |
| Pre-push hook | `.githooks/pre-push` |

## Cutting Rules for Extraction Lanes

The directory rule (10 sources + 10 child directories per directory,
21 files with tests) is enforced by ratchets in `.githooks/`. Sprint 0
showed that mechanical file moves stop working at a shared-state core
(`internal/agent`: two lanes moved zero files). Every new extraction
lane follows these rules (full text: `docs/plans/2026-11-15-sprint0-plan.md`
§10.4):

1. Cut by state ownership, not by files. The unit is a component: state
   used only by its methods, plus those methods.
2. Check before launching (read-only): (a) no other root file reads the
   candidate's state directly; (b) the port to the rest is at most 12
   members, listed by name; (c) the receiving directory has room in both
   ratchets; (d) the file leaves the root entirely. Any "no" → no lane;
   the candidate goes to the redesign backlog.
3. A partial extraction that leaves the file in the root is not merged.
4. At most one new child directory per lane, and only if the parent keeps
   at least two free slots.
5. Tests move with their code in the same PR; a test held by a shared root
   helper stays, with one ledger line saying so.
6. Folding files inside one package is allowed only where the package is
   one unit by meaning (like `mcp`), and is reported apart from extraction.
7. A lane report is a claim. Acceptance: body comparison, tests of direct
   consumers, revert checks, CI on the exact head, merge with
   `--match-head-commit`.
