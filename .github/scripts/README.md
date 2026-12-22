# .github/scripts — active tiered CI selector and gate helpers

`ci_plan.py` implements package selection from `--base`/`--head` SHAs: it diffs merge-base..head, maps changed files to Go packages, builds reverse-dependency closures over per-OS `go list` graphs, and emits package selections, race selection, native-required prefixes, fallback reasons, and `not_run` entries. The selector and gate unit tests run in the `checks` job.

## Mode contracts (exact-full contract)

- **tier1** (default for every event, including plain pushes to `main`): runs the selected changed packages plus their reverse-dependency closure **per OS, however large** — fan-out count/ratio, core prefixes, deleted-owner ambiguity, `selector_full_patterns` hits (e.g. `*_windows_test.go`), and unknown non-Go files NEVER promote to full. `*_windows.go`/`*_windows_test.go` hits still route the affected packages to the native lanes via the GOOS/GOARCH filename check — with one exception: a Windows-pattern hit whose owner resolves to the EXACT package `internal/agent` promotes to full instead (reason `native evidence in internal/agent needs the full windows agent job`), because the Windows native leg skips that package and its Windows coverage lives only in the full Windows shards. Other packages keep tier1 + native routing. Guard/selftest script changes (`.githooks/*`) select no Go package and are tier1: the guard scripts themselves execute in the `checks` job of every run.
- **full** — exact causes only:
  1. CI machinery exactly `.github/workflows/ci.yml`, `.github/scripts/`, `.github/ci-policy.toml` (the `always_run` policy list);
  2. `go.mod` or `go.sum` (dependency manifests; `go.work*`/toolchain files are NOT causes);
  3. explicit operator trigger: `workflow_dispatch` with `full=true`, or the `full-ci` label on a main-bound PR (both set `--force-full` in the `choose validation lane` step, and `promote_plan` expands the plan to the complete per-OS inventory, full Windows shards, agent, race, web, browser-test (`web-e2e`, full mode only), and security lanes).
  There is NO full on ordinary main pushes, NO `CI: full` commit-message directive (that helper was removed from `ci_gate_decide.py`), no guard/selftest causes, no tools/docs/web unknowns, and CI machinery is NOT broadened to other workflow files.

## Files

- `ci_plan.py` — selector CLI.
- `ci_plan/` — stdlib-only implementation package (`goreader.py` is the
  static Go reader scan, see below).
- `ci_gate_decide.py` — plan preparation, gate decisions and cancellation helpers.
- `../ci-policy.toml` — selector thresholds and path lists. `always_run`,
  `native_suffixes`, and `inert_patterns` are TOP-LEVEL keys and must stay
  above the first `[[non_go_mappings]]` header: in TOML, bare keys after an
  array-of-tables header belong to that last table entry, not to the root.
  `always_run` is EXACTLY the CI machinery (`.github/workflows/ci.yml`,
  `.github/scripts/`, `.github/ci-policy.toml`); entries ending in `/` use
  prefix semantics, other entries are globs (`policy.hit_pattern`).
  `core_prefixes`, `selector_full_patterns`, and the fan-out thresholds are
  retained for documentation only — none of them promotes to full anymore.
  Guard ratchet DATA files (`.githooks/*_allowlist.txt`,
  `layer_exceptions.txt`, `layer_test_exceptions.txt`) are NOT matched by
  `always_run` and are NOT inert: they are read at runtime by native Go
  guards (`internal/serve/ops/verify/static/guards.go` `readAllow`, plus
  `pkgnames.go`/`layers.go`), so a `[[non_go_mappings]]` entry maps each
  exact data path to the reader packages (`internal/serve/ops/verify`,
  `internal/serve/ops/verify/static`); data-only edits select those owners
  plus reverse dependencies and stay tier1. Inert set is conservative and
  reader-audited: plan ledgers under
  `docs/plans/*-ledger.{tsv,md}`, `.editorconfig`, `renovate.json`, and the
  exact root `LICENSE` (deliberately NOT `LICENSE*`, which would also match
  Go test filenames; `policy.is_inert` additionally never matches a `.go`
  path) — comment references only; `README.md`, `docs/api/cli.md`, and
  `.gitignore` are deliberately NOT inert (Go tests and
  `internal/kit/fs/fsext/ls.go:197` read them); under the exact-full
  contract such files no longer force full — they either select their Go
  reader packages via the static reader scan below, or select nothing and
  stay tier1.

## Static Go reader scan for non-Go changes (`ci_plan/goreader.py`)

For every changed non-Go file that is not inert (in addition to any embed /
testdata / `[[non_go_mappings]]`
evidence, whose owners are unioned with the scan result), the selector scans
only tracked `*_test.go` files at HEAD. It recognizes exact `os.ReadFile` and
`ioutil.ReadFile` calls with one literal path, static literal components in
`filepath.Join`, or a simple non-reassigned identifier declared directly from
either form. A narrow same-file helper exception also applies: a top-level
named function with exactly one simple named `string` path parameter may read
`filepath.Join(<only literals..., filepath.FromSlash(param)>)` via an exact
`os.ReadFile` or `ioutil.ReadFile`; its package is selected only when a direct
callsite supplies a literal at the corresponding path argument (e.g.
`readPipeline(t, ".goreleaser.yml")`). Paths resolve relative to the test
package directory, and only in-repository relative paths count. The resolved,
normalized repo-relative path must exactly match the changed file; basenames
alone do not match. Comments, and mock string mentions outside a recognized
read path, do not count. Misses include helper aliases, methods/receivers,
dynamic/nonliteral callsite arguments, other helper shapes, other APIs, loops,
and config/runtime paths. A file with no matched reader and no
other evidence selects NO Go package and does NOT force full; it is listed in
`not_run` as "no Go owner". `testdata` ownership is handled separately by the
selector, not by this reader scan.

### Reader-only selection vs embed/testdata/mapping owners (exact rule)

A test-file reader match selects the reading package DIRECTLY: it is recorded
as `changed package (test-only read)` — NOT as a production change — so the
package is seeded WITHOUT the transitive reverse-dependency closure (a doc
read only by tests runs just the reading packages' tests, not their
importers'). Evidence is classified PER OWNER: an embed, `testdata`, or
`[[non_go_mappings]]` owner keeps its own production closure (package +
transitive importers), but that production evidence NEVER extends to a
different package that only test-reads the same changed file — such a reader
owner stays direct-only even when another package embeds/maps the same path,
and its importers are not selected. Conversely, a reader owner that ALSO has
same-package embed/testdata/mapping evidence is a production owner. Both
kinds of owners for one changed file are still unioned into the plan
(union behavior, covered by
`test_embed_and_literal_evidence_select_both_packages`; contrast tests:
`test_doc_read_by_tests_selects_reader_packages_without_importers`,
`test_multiple_test_readers_same_doc_direct_only_no_importers`,
`test_embed_resource_selects_embedding_package_and_importers`).


## Run

```sh
python -I -m unittest discover -s .github/scripts
python .github/scripts/ci_plan.py --base <sha> --head <sha> --dry-run
```

The active plan/check orchestration is `.github/workflows/ci.yml`: `plan`
always selects work and `checks` runs helper unit tests and all guard
scripts (tier1, every run). There is no separate active shadow planning
workflow. Prepared plans always export `heavy_allowed=true`; there is no
cheap/minimal-plan bypass. Full validation is requested ONLY by a main-bound
PR's `full-ci` label or an operator dispatch (`Actions` → `ci` → `Run
workflow` with `full` checked); ordinary main pushes and PRs stay tier1 with
the selected package sets. Final full-run concept: the orchestrator
dispatches the existing `ci` workflow with `full=true` at the end.

## Offline fork-CI handoff receipt

`lane_receipt.py` is an offline, read-only renderer for saved evidence; it does not query GitHub, execute commands, write files, retry pushes, or grant integration permission. Save the structured run list and an offline gate-receipt envelope, the watch receipt as JSON with both `run_id` (the exact run captured by the watch command/dispatch output) and integer `exit_code` (for example `{"run_id": 123456, "exit_code": 124}`), and watch stderr separately as UTF-8. The gate envelope has binding fields `repository`, `workflow`, `validation_ref`, `base`, `head`, `run_id`, and `run_attempt`, plus `gate` containing the raw `ci_gate_decide.py` JSON (exactly `verdict`, `reason`, `jobs`, and `not_run`). The binding metadata is required to qualify green; the embedded gate result is what is rendered. Explicit envelope `validation_ref` is preferred; if absent, the selected workflow run's `head_branch` supplies it. An augmented flat object is also accepted if it has the same binding fields and gate-result fields. Optional push receipt JSON accepts `remote`, `ref`, refusal text in `refusal` (or `reason`/`message`/`push_refusal`), and retry time in `retry_time` (or `retry_at`/`retry_after`/`retry`). Supplied remote/ref/refusal/retry values are displayed verbatim (credential-redacted only); authorization and proxy-authorization lines, bearer/basic credentials, token/password/secret assignments, and known GitHub token forms are redacted. When refusal is supplied, all four fields are reported and absent remote/ref/retry values are shown as `unknown` and recorded in Missing evidence. Missing refusal details do not invalidate matching CI evidence, but any refusal keeps the handoff blocked.

```sh
python .github/scripts/lane_receipt.py --repo owner/fork --workflow .github/workflows/ci.yml --base <base-sha> --head <head-sha> --attempt 2 --runs saved-runs.json --gate saved-gate.json --watch-exit watch-exit.json --watch-stderr watch.stderr [--push push-receipt.json]
```

The run receipt may be a list of workflow-run objects or an object with `workflow_runs`; each uses GitHub fields `id`, `run_attempt`, `status`, `conclusion`, `head_sha`, `path`, and repo identity (`repository`/`repo`). All supplied rows/attempts are retained in output; selection requires the exact watched `(run_id, requested_attempt)` and only that row can match the gate receipt. Missing watched run ID is explicit Missing evidence and never falls back to a candidate; disagreeing duplicate matches are ambiguous and refuse green. Watch failure/timeout stays distinct from a remote `conclusion=timed_out`. Green evidence requires completed success for the exact watched run and requested repo/workflow/head, matching gate-envelope repository/workflow/validation_ref/base/head/run id/attempt/verdict, and selected run `head_branch` matching `validation_ref`. Run base is checked when present; if absent, it is reported as `unknown` and does not imply a mismatch. The gate envelope binds the requested base. Missing evidence, changed present base, wrong identity or a push refusal does not unblock handoff; refusal details can be missing while CI remains green. Human review and the review stop rule remain required.

## macOS lane

The macOS lane (`tests / test-native (macos-latest)`, `native-lint (macos-latest)`, `purity (macos-latest)`) is switched off while hosted macOS runners are unavailable: `MACOS_LANE_ENABLED = False` in `ci_gate_decide.py` makes the plan export `macos_needed=false`, the gate stops expecting the job, `native-lint` takes its matrix from that output and `ktav-purity.yml` no longer lists macOS. To re-enable: set the constant to `True` and add `macos-latest` back to the `ktav-purity.yml` matrix (the `ci.yml` and `ci-tests.yml` matrices follow the plan output).
