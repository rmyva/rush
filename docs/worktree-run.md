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
  keeps working exactly as before.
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

## Serializing heavy commands

Use `rush lock run` for machine-wide FIFO serialization across checkouts and worktrees; lock names coordinate the same job everywhere:

```bash
rush lock run go-build -- go build ./...
rush lock run go-test -- go test ./...
rush lock run go-vet -- go vet ./...
rush lock run golangci-lint -- golangci-lint run
```

A holder is diagnosed from lack of CPU/I/O progress (default 10m idle), never wall-clock age alone; snapshots are recorded and printed before action. Default handling (`--on-stuck=auto`) stops a stuck holder: graceful first, then force for known build and test tools; `--on-stuck=wait` only marks and warns without killing. `--on-stuck=release` quarantines it and advances the queue while leaving its tree running; `--on-stuck=stop` requests graceful termination, with force only via `--force-safe`. `--timeout` invokes the same stuck handling, not a kill deadline. See [README: serializing heavy commands](../README.md#serializing-heavy-commands-with-rush-lock-run).

This is git-level isolation of the workspace, **not** an OS sandbox —
see [README: Security — `rush run`
permissions](../README.md#security--rush-run-permissions).

Full flag reference: `rush run --help` (Git-worktree isolation section).
