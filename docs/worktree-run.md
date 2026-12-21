# Worktree delegation: `rush run --worktree` and `rush worktree`

`rush run --worktree <slug> [--base <ref>] [--branch <name>]` replaces
the manual chain: `git worktree add -b <slug> worktrees/<slug> <base>`,
`cd`, `rush run ... < prompt > main/.rush/stdin/<s>.out 2> .err`, then a
manual `git worktree remove` plus branch cleanup that on Windows
routinely leaves locked directories behind.

## Quick start

```bash
rush run --role smart --worktree "task-a" --json "refactor the parser" \
  > /tmp/out.json 2>/tmp/out.err
jq -r '.exit_reason' /tmp/out.json
rush worktree list
rush worktree remove "task-a"
```

The redirection is optional: stdout (the `--json` envelope, or the terse
final answer) and everything on stderr are additionally mirrored into
`<main>/.rush/stdin/task-a.{out,err}`.

## Semantics

- **Creation / reuse** — the main checkout is resolved via git (works
  when rush itself runs inside a linked worktree); the worktree lives at
  `<main>/worktrees/<slug>`. Default base for a NEW branch `<branch|slug>`:
  an explicit `--base` wins; else the config option
  `options.worktree.default_base` (read from global, project and
  workspace config layers; local refs only, no network, no writes);
  else the main checkout's HEAD. An unresolvable
  `options.worktree.default_base` refuses the run naming the option and
  the ref — never a silent fallback to HEAD. An existing local branch
  ignores both and is checked out instead of created (`--base` then
  only prints an ignore note when explicitly passed). After creating a
  branch, ONE stderr warning line is printed when the base is not
  contained in its locally known upstream or lags it, naming how far
  and the fix (`--base <upstream>` or set
  `options.worktree.default_base=<upstream>`); local refs only, no
  network, silent without an upstream or when git cannot answer.
  `--branch <name>` names the branch the worktree uses (created when
  missing, default `<slug>`) and is required to match when reusing a
  registered worktree that sits on another branch (clean error naming
  both branches and suggesting `--branch`). A registered worktree whose
  branch matches is reused (`reusing worktree <path> (branch <b>)` on
  stderr); an occupied path or a detached worktree are clean errors.
  `--fetch` (or `options.worktree.fetch: true`) fetches the resolved
  remote base (`<remote>/<ref>`, or an explicit `refs/remotes/` prefix)
  from its configured remote and runs `git fetch --no-tags <remote>
  <ref>` before a NEW branch is created — never when the branch already
  exists, never for a local ref, and it requires `--worktree`. The base
  ref itself is unchanged and a fetch failure refuses the run instead of
  falling back to a stale local ref.
- **Slug rules** — must match `[a-z0-9][a-z0-9._-]*`: no uppercase, no
  leading punctuation, no separators, no `..`; Windows reserved device
  names (`con`, `prn`, `aux`, `nul`, `com1-9`, `lpt1-9`) are rejected.
  A worktree can therefore only ever be created under
  `<main>/worktrees/`.
- **Session default** — without `--session`, the session id is the
  slug. Data lives in the main checkout's shared `<main>/.rush`
  (production binaries; dev builds isolate to `<wt>/.rush/dev`).
- **Mirroring** — the run's stdout and stderr are also written to
  `<main>/.rush/stdin/<session>.{out,err}`, each capped at the last
  8 MiB, so results survive `rush worktree remove`. Shell redirection
  keeps working exactly as before. A run that produces no stdout writes a
  minimal synthesized envelope for that attempt to
  `<main>/.rush/stdin/<session>.out`
  (`{exit_reason, exit_code, stderr_tail, session_id, synthesized: true}`;
  reason `no_output` when no outcome was observed, `stderr_tail` keeps
  the last 2000 bytes) and archives the previous `.out` as
  `<session>.<UTC stamp>.out`; `rush result <session-id>` reads the newest
  attempt by default and prints a `STALE` line when the envelope read is
  stale or archived. `rush result <session-id> --reconstruct` rebuilds a
  minimal read-only envelope for a session whose driver is gone
  (`exit_reason: "unknown"`, `last_text`, `usage`, `changed_files` from
  git status, `not_established`).
- **Ignore warning** — if `worktrees/` is not git-ignored (`git
  check-ignore`), a warning is printed to stderr; rush never edits
  `.gitignore` itself.
- **Flag conflicts** — incompatible with `--cwd` only;
  `--data-dir` IS accepted and takes precedence over
  `--isolated-store`'s default per-session store
  `<main>/.rush/agent-dbs/<session>/.rush`;
  `--base`/`--branch` without `--worktree` is an error. All other run
  flags work unchanged.

## Inspecting a worktree: rush worktree exec

```bash
rush worktree exec task-a -- git status --short
rush worktree exec task-a -- git diff --stat
rush worktree exec task-a -- rush sessions status <id>
```

`rush worktree exec <slug> -- <command> [args...]` runs ONE read-only
allow-listed command with cwd set to the rush-managed worktree (same
slug resolution as the other worktree subcommands). There is no shell:
arguments are passed verbatim, so `;`, `|`, `&&` and `$(...)` are inert.

Allow-list: `git status, diff, log, show, rev-parse, ls-files,
describe, cat-file, rev-list, shortlog, grep`; `git branch` (no arg, or
`--list`/`-l` plus non-flag patterns); `git stash list`; `git worktree
list`; `rush result`; `rush sessions status|last|why|show|watch|jobs|list`;
`rush worktree list`; `ls, dir, cat, type, wc, head, tail`; `find`
without `-exec`/`-execdir`/`-delete`/`-ok`/`-okdir`.

Safety rules: path-qualified programs are refused; git options before
the subcommand are refused (`git -C`, `--git-dir`, `--work-tree`, `-c`,
`--exec-path`, `--no-pager`, ...); `git diff/log/show` always run with
`--no-ext-diff --no-textconv` and refuse
`--ext-diff`/`--textconv`/`--filters`; `--output[=file]`, `-O` and
`--open-files-in-pager` are refused; `git blame` is not allowed.

Exit codes: the child's own exit code passes through; 126 = refused by
the allow-list before anything starts; 127 = program could not start.

Use this instead of a wrapper script that `cd`s into a worktree to
inspect it.

## Removal contract

`rush worktree remove <slug> [--keep-branch] [--force]` (see
`rush worktree remove --help`):

- Refuses while a live run holds a session lock: the slug-named session
  in `<main>/.rush`, the slug's isolated store
  `<main>/.rush/agent-dbs/<slug>/.rush` when it exists, or any lock in
  `<wt>/.rush/locks` — **even with `--force`**; it prints the holding
  session id plus the exact `rush sessions kill` command; stop the run
  first.
- Refuses a dirty worktree (uncommitted or untracked changes) without
  `--force`.
- Branch policy: default deletes with `git branch -d` (merged only — an
  unmerged branch is kept with a stderr notice, exit 0); `--force`
  deletes with `-D` (unmerged commits discarded); `--keep-branch` skips
  deletion; detached worktrees have no branch to delete.
- Windows: removal retries while AV/indexers hold the directory; if a
  process still holds it, the command honestly reports what remains on
  disk instead of claiming success.

`rush worktree list` prints a SLUG / BRANCH / SESSION / KILL / PATH table for
every registered worktree directly under `<main>/worktrees`. SESSION
is the live session id whose lock is held right now or `-`; KILL is
the exact `rush sessions kill ...` command (carrying `--data-dir` only
for isolated stores) or `-`; detached branches show `(detached)`.

## Verifying and merging a lane

- **Harness-run checks: `rush run --worktree <slug> --verify "<command>"`
  `[--verify-rounds N] [--verify-lock <name>] [--verify-env KEY=VAL]`
  `[--verify-timeout <duration>]`** — after the agent's turn ends cleanly
  (before the reviewer), the harness — never the agent — runs the command
  in the lane worktree's working directory under machine lock
  `--verify-lock` (default `verify`, same namespace as `rush lock run`).
  A failing round (including a round that times out at `--verify-timeout`,
  default `20m`) feeds its output tail (last 200 lines or 16 KiB) back
  into the SAME session as a fix turn, then verifies again, up to N fix
  rounds (default 3; `0` verifies once with no fix turn; negative is
  refused). The last failing round — or an unacquirable lock — exits
  nonzero with `exit_reason: "verify_failed"`; the `--json` envelope's
  `verify` array lists `{round, rc, tail, duration_ms}` (`rc: -1` for a
  timeout/lock failure). A run canceled or past `--timeout` during verify
  ends `canceled`/`timeout` with the partial round kept. Use it when the
  lane's agent is forbidden to run builds/tests; do not add it when
  caller policy forbids local checks (CI-only), and `--role reviewer`
  runs are never verified.
- **`rush worktree merge <slug> --into <branch> [--dry-run] [--ff]
  [--message <text>] [--keep-conflicts] [--force] [--json]`** — merges the
  lane branch into `<branch>` with the real `git merge` inside the
  worktree holding `<branch>` (default `--no-ff`; `--ff` allows a
  fast-forward; `--message` adds a second commit-message paragraph).
  Refusals change nothing and exit 1: unknown slug, detached lane, dirty
  lane or target worktree, missing or ambiguously checked-out `<branch>`,
  or a live session lock on the lane worktree (pass `--force`). An
  already-ancestor lane reports `already_merged` (exit 0). A real conflict
  aborts the merge (target restored), reports files with kind `content`,
  `add-add`, `delete-modify` or `rename`, and exits **66**; `--keep-conflicts`
  leaves the conflicted merge in place with a `git merge --abort` hint and
  exits 0; `--dry-run` uses `git merge-tree --write-tree` (git >= 2.38),
  touches nothing and reports `would_merge`/`would_conflict`. The merge
  commit is `Merge branch '<lane>' into <branch>` (+ `--message`). It never
  pushes, never removes the lane worktree or its branch (run
  `rush worktree remove <slug>` separately), and leaves git config
  untouched. A run's agent cannot call it: the guard allows only narrow
  `rush lock run ... -- <command>`, `rush lock list` and `rush result`
  forms.

## Serializing heavy commands

Use `rush lock run` for machine-wide FIFO serialization across checkouts and worktrees; lock names coordinate the same job everywhere:

```bash
rush lock run go-build -- go build ./...
rush lock run go-test -- go test ./...
rush lock run go-vet -- go vet ./...
rush lock run golangci-lint -- golangci-lint run
```

A holder is diagnosed from lack of CPU/I/O progress (default 10m idle), never wall-clock age alone; snapshots are recorded and printed before action. Default handling (`--on-stuck=auto`) stops a stuck holder: graceful first, then force for known build and test tools; `--on-stuck=wait` only marks and warns without killing. `--on-stuck=release` quarantines it and advances the queue while leaving its tree running; `--on-stuck=stop` requests graceful termination, with force only via `--force-safe`. `--timeout` invokes the same stuck handling, not a kill deadline. See [README: serializing heavy commands](../README.md#serializing-heavy-commands-with-rush-lock-run).

For the machine-wide run ceiling, `options.max_concurrent_runs` (global
config; `RUSH_MAX_RUNS` environment override; both `0` = unlimited) caps
simultaneous `rush run` processes; `rush limits show|set --max-runs N|clear`
manage the key. `rush run --slot-wait <duration>` (default `4h`; bare
number = minutes; `0` = no bound) bounds the FIFO wait for a slot; the
wait is NOT charged to `--timeout` (clocks start when the slot is
granted), a real wait is reported as `slot_wait_ms` in the `--json`
envelope, and expiry exits code 1 with `exit_reason: "slot_wait_timeout"`
naming the holders. No numeric ceiling is recommended.

This is git-level isolation of the workspace, **not** an OS sandbox —
see [README: Security — `rush run`
permissions](../README.md#security--rush-run-permissions).

Full flag reference: `rush run --help` (Git-worktree isolation section).
