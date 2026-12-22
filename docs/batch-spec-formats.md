# Batch CLI spec formats

`rush batch run` accepts JSON or Ktav specifications. The parser used by `rush batch add` accepts the same encoding for its appended items, but add is owner-process-only: a separate `rush batch add` CLI process refuses to add to an existing runner. A file ending in `.ktav` is parsed as Ktav; other filenames are JSON. With `-f -` (the default), the entire stdin payload is parsed as JSON only when it is one complete valid JSON document; otherwise it is parsed as Ktav. Invalid input fails in the selected parser; there is no fallback after JSON was selected.

Example JSON:

```json
{"mode":"parallel","items":[{"tool":"run_command","input":{"program":"git","args":["status","--short"]}}]}
```

Equivalent Ktav:

```ktav
mode: parallel
items: [
    {
        tool: run_command
        input: {
            program: git
            args: [
                status
                --short
            ]
        }
    }
]
```

A batch node accepts `mode` (`parallel`, default, or `sequential`), `notify` (`all`, the default, or `each`), `on_fail` (`stop`, the default, or `continue`; sequential only — a nonempty `on_fail` on a parallel batch is rejected) and `max_parallel`. Locally, a negative `max_parallel` is invalid; a parallel batch with `max_parallel` 0 has no cap of its own (every ready item runs up to the engine limit), a positive value is kept as requested, and a sequential batch accepts 0 or 1 but rejects any value above 1. Served intake instead keeps a positive parallel cap at or below the token binding's cap and replaces a missing, zero, negative or larger one with the binding cap, default 2, while a sequential batch is forced to 1.

A task leaf may declare P1 logic under a parallel or a sequential parent on CLI, model, REST batch create/Add and typed WebSocket `batch_add`: optional author `id` (unique among siblings), a nonempty `needs` array of sibling IDs, and an `if` predicate string. REST Add is `POST /batches/{root}/nodes/{node}/add` with a nonempty array of external task/batch items. It is token-scoped, addresses the physical append parent in the URL, and compiles P1 needs against existing plus appended siblings; authored IDs are never node addresses. REST route support is declared in the existing route table; typed client support is `AddBatchItems`. The author ID is metadata, not a physical node or control address. A leaf with `needs` waits until every named sibling is terminal; the predicate decides run or skip. With `needs` and no `if` the predicate is `success()`; an `if` without a status function gets the implicit success guard. With no `needs`, `if` alone sees an empty sibling set. Only `needs.x.result` (compared to `'completed'`, `'failed'`, `'timed_out'`, `'interrupted'`, `'cancelled'` or `'skipped'`), the four status functions, literals, `!`, `&&`, `||`, `==`/`!=` and grouping are available; `if: false` is not an expression and is rejected. Later fields retain typed `not_yet_available` diagnostics.

A task leaf may also declare `continue_on_error`, a literal boolean, on the same intakes and on the model tools; no `id` or `needs` is required. When the leaf's executor reports an ordinary failure, the leaf counts as completed for `needs`, the status functions, sequential `on_fail: stop` and the root result, and its `outcome_state` stays `failed`. Stop, deadline or question expiry, host closing, interruption, start and contract faults, unknown effects and skips are never covered. A container, `null`, a non-boolean, a duplicate and a wrong-case spelling are rejected with the same typed diagnostics as the other leaf members. An absent or `false` member leaves the spec bytes and hash unchanged.

```json
{"mode":"sequential","items":[
 {"tool":"run_command","input":{"program":"git","args":["fetch"]},"continue_on_error":true},
 {"tool":"run_command","input":{"program":"git","args":["status","--short"]}}
]}
```

```ktav
mode: sequential
items: [
    { tool: run_command, continue_on_error: true, input: { program: git, args: [fetch] } }
    { tool: run_command, input: { program: git, args: [status, --short] } }
]
```

A task leaf may declare `timeout`, a positive Go duration string (`"45s"`, `"1h30m"`), on the CLI, REST batch create and Add, and typed WebSocket `batch_add`. It limits one active attempt: waiting in `needs`, for capacity or before the first start is free. At the deadline the leaf is cancelled and ends `timed_out`; dependents see that only when it has stopped. A park, handoff and resume keep the first deadline, so a durable batch answered or resumed too late ends the leaf as timed out. There is no batch-level timeout.

For `bash` and `run_command` leaves the declared timeout replaces the default wall (30 minutes) and idle (10 minutes) limits. Served intake also keeps its ceiling: a longer value is refused, and a leaf without one gets the ceiling and keeps the shell defaults. Unlike a declared timeout, this filled-in limit does not count while the leaf is parked on a question.

Refused with a typed diagnostic (feature `timeout`): `null` (`invalid_null`), `""` (`empty_timeout`), a non-string (`invalid_type`), a malformed or too large value (`invalid_duration`), zero or negative (`non_positive_duration`), on a batch (`invalid_placement`), repeated (`duplicate_field`), `Timeout` (`wrong_case_field`), and beside a `timeout` or `timeout_seconds` in the input of `agent`, `bash` or `run_command` (`conflicting_timeout`). The typed WebSocket task also keeps its original numeric `timeout` in nanoseconds.

```json
{"mode":"parallel","items":[
 {"tool":"run_command","timeout":"45s","input":{"program":"git","args":["fetch"]}}
]}
```

```ktav
mode: parallel
items: [
    { tool: run_command, timeout: 45s, input: { program: git, args: [fetch] } }
]
```

Example JSON (both checks run; `join_checks` waits for both and skips if either fails; `diagnose` runs only on failure; `report` runs whatever happened):

```json
{"mode":"parallel","items":[
 {"id":"guide","tool":"view","input":{"file_path":"AGENTS.md"}},
 {"id":"readme","tool":"view","input":{"file_path":"README.md"}},
 {"id":"join_checks","needs":["guide","readme"],"tool":"view","input":{"file_path":"docs/modules.md"}},
 {"id":"diagnose","needs":["guide","readme"],"if":"failure()","tool":"view","input":{"file_path":"docs/jobbatch.md"}},
 {"id":"report","needs":["join_checks","diagnose"],"if":"always()","tool":"view","input":{"file_path":"docs/batch-spec-formats.md"}}
]}
```

Equivalent Ktav (`if::` is the raw-string form that forces the expression string; bare `if: false` is a boolean, not an expression, and is rejected):

```ktav
mode: parallel
items: [
    { id: guide, tool: view, input: { file_path: AGENTS.md } }
    { id: readme, tool: view, input: { file_path: README.md } }
    { id: join_checks, needs: [guide, readme], tool: view, input: { file_path: docs/modules.md } }
    { id: diagnose, needs: [guide, readme], if:: failure(), tool: view, input: { file_path: docs/jobbatch.md } }
    { id: report, needs: [join_checks, diagnose], if:: always(), tool: view, input: { file_path: docs/batch-spec-formats.md } }
]
```

Sequential parents join the sibling graph with the batch order: every direct child — including unnamed task leaves and nested batches — becomes a graph item with order-only edges `child[i] → child[i+1]`, unioned with the explicit `needs` edges. A `needs` edge that points forward past the order (an earlier `a` needing a later sibling `b`) closes a cycle and is rejected with a deterministic `dependency_cycle` diagnostic even when the predicate is `always()` or statically false; under a parallel parent a forward need stays legal. Sequential execution itself stays positional: a stop on the first failure (default `on_fail: stop`) skips every later position structurally — including `always()` leaves — with `CauseStopOnFail`, empty outcome codes and zero decision evaluations, while a skipped logic leaf is neutral: it only feeds `needs` status like any other terminal sibling, and under `on_fail: continue` legacy neighbors keep running with no implicit gating. For example (all three run in order; `deploy` runs only if `checks` completed; a forward `needs:["deploy"]` on `checks` would be rejected as a cycle):

```json
{"mode":"sequential","items":[
 {"id":"checks","tool":"view","input":{"file_path":"README.md"}},
 {"id":"build","tool":"view","input":{"file_path":"main.go"}},
 {"id":"deploy","needs":["checks"],"if":"success()","tool":"view","input":{"file_path":"docs/jobbatch.md"}}
]}
```

Equivalent Ktav:

```ktav
mode: sequential
items: [
    { id: checks, tool: view, input: { file_path: README.md } }
    { id: build, tool: view, input: { file_path: main.go } }
    { id: deploy, needs: [checks], if:: success(), tool: view, input: { file_path: docs/jobbatch.md } }
]
```

Validate offline before running:

```sh
rush batch validate checks.json
rush batch validate -f checks.json
```

Use `rush batch run -f jobs.ktav` to run a root specification. A spec for `rush batch add` has the same encoding — including `id`, `needs` and `if` — but can only be applied in the owning process; a separate CLI process cannot add to a live runner. An Add fragment may reference sibling `id`s that already exist on the target parent, and appended siblings may reference each other; a name may never be reused. For example, appending a gated follow-up from inside the owner process:

```json
{"items":[{"id":"follow_up","needs":["guide"],"if":"always()","tool":"view","input":{"file_path":"CHANGELOG.md"}}]}
```

## Static matrix (`matrix`, `matrix_bind`)

One task leaf under a `parallel` batch can stand for a fixed set of tasks:

```json
{"mode":"parallel","items":[
 {"id":"scan","matrix":{"lines":[1,3]},"matrix_bind":{"limit":"matrix.lines"},"tool":"view","input":{"file_path":"CHANGELOG.md"}},
 {"id":"after","needs":["scan"],"tool":"view","input":{"file_path":"README.md"}}
]}
```

```ktav
mode: parallel
items: [
    { id: scan, matrix: { lines: [1, 3] }, matrix_bind: { limit: matrix.lines }, tool: view, input: { file_path: CHANGELOG.md } }
    { id: after, needs: [scan], tool: view, input: { file_path: README.md } }
]
```

Accepted by `rush batch run`, `validate`, `add`, the model tools `batch_run`/`batch_add` and the served REST intake (`POST /batches` and REST Add, with its own lower node limit, see [batch intake](api/batches.md#static-matrix)). Typed WebSocket `batch_add` rejects both members with `not_yet_available`.

Expansion happens before admission. Each combination becomes an ordinary task at the template's place, so it is counted, authorized and shown as its own node, including rows that `if` will skip. Axis names are sorted, and the last axis changes fastest. `needs`, `if`, `timeout`, `continue_on_error` and the model tools' item `timeout` apply to every row.

- `matrix` is an object of 1 to 4 axes. An axis name follows the `id` rules; its value is a nonempty array of at most 16 distinct values of one type: string (at most 4096 bytes), boolean or integer.
- One template expands to at most 64 rows, one document to at most 256, and the batch's node limit (256, the root included) still applies. A dependency on a family counts one edge per row (a family that needs a family counts rows times rows), and one batch node holds at most 1024 edges (`limit_edges`).
- `matrix_bind` writes a row's value into the tool input. The only slot is `limit` of tool `view`, bound as `"matrix.<axis>"` to an integer axis within view's range. The input must not set that slot itself. Without a binding all rows have the same input.
- `if` may read the row's own `matrix.<axis>`; it is a constant of that type.
- The template needs an `id`. Its rows form a sealed family: nothing can be appended to it, and a row cannot be named. A later `batch add` may append another family under a new name.
- `needs: ["scan"]` waits for every row. `needs.scan.result` is `failed` when any row failed, timed out or was interrupted; otherwise `cancelled` when any was cancelled; otherwise `skipped` when any was skipped; otherwise `completed`. A dependant without `if` runs only after `completed`, and so does one whose `if` has no status function: to run after another result write it in, for example `always() && needs.scan.result == 'skipped'`. A tolerated row counts as completed. The root result reads the rows themselves.
- A family has no answer: `exports_answer` on a template is rejected (`invalid_placement`), and `answers.<family>` is `answer_not_exported`.

Refusals are typed: `invalid_placement` (not a task leaf under a parallel parent, `exports_answer`), `missing_id`, `missing_matrix`, `empty_matrix`, `empty_matrix_axis`, `invalid_axis_name`, `limit_matrix_axes`, `limit_matrix_values`, `limit_matrix_rows`, `limit_items`, `limit_value_bytes`, `invalid_matrix_value`, `mixed_matrix_values`, `duplicate_matrix_value`, `empty_matrix_bind`, `unsupported_bind_slot`, `invalid_bind_reference`, `unknown_matrix_axis`, `bind_type_mismatch`, `bind_out_of_range`, `bind_slot_conflict`, and the usual `invalid_type`, `invalid_null`, `duplicate_field` and `wrong_case_field`.

## Typed values (`inputs`, `outputs`, data functions)

A step can publish a typed result and a later step's `if` can read it:

```json
{"mode":"parallel","inputs":{"wanted":"skill","allowed":"[\"skill\"]"},"items":[
 {"id":"check","tool":"view","input":{"file_path":"rush://skills/rush-config/SKILL.md"},
  "outputs":{"kind":{"source":"resource_type","type":"string"}}},
 {"id":"use","needs":["check"],"if":"needs.check.outputs.kind == inputs.wanted","tool":"view","input":{"file_path":"README.md"}},
 {"id":"listed","needs":["check"],"if":"contains(fromJSON(inputs.allowed), needs.check.outputs.kind)","tool":"view","input":{"file_path":"main.go"}}
]}
```

```ktav
mode: parallel
inputs: { wanted: skill }
items: [
    { id: check, tool: view, input: { file_path: README.md }, outputs: { kind: { source: resource_type, type: string } } }
    { id: plain, needs: [check], if:: needs.check.outputs.kind == '', tool: view, input: { file_path: main.go } }
]
```

Accepted by `rush batch run`, `validate` and the model tool `batch_run`; `batch add` and `batch_add` accept `outputs` on appended items. The served REST intake and the typed WebSocket `batch_add` reject `inputs` and `outputs` with `not_yet_available`. An appended item, on any entry, may read the values the batch already has.

### Declarations

- `inputs` belongs to the root only. It is an object of 1 to 32 members; each name follows the `id` rules and each value is a string (at most 4096 bytes), a boolean or a 64-bit integer. It never changes, has no default or override, and is never written into a tool input. An append reads the root's inputs and cannot declare its own.
- `outputs` belongs to a `view` task with an `id`, at most 32 members: `{name: {source: resource_type, type: string}}`. `resource_type` is the only source: `"skill"` for a skill file, `""` for any other resource. A matrix template cannot declare outputs.

### Publication

- All declared outputs are published together, and only when the step really succeeded. They are committed in the same transaction as the step's result, apart from its response, so an expired or released output stream does not change them.
- A step that failed, timed out, was stopped, was skipped, or whose failure `continue_on_error` covered publishes nothing.
- A successful step that cannot keep its declaration ends `failed` with code `output_contract`; `continue_on_error` does not cover it.

### Reading

- `needs.<id>.outputs.<name>`: `<id>` must be a direct member of `needs` and must declare `<name>`. The value is a string, or `null` when the step published nothing. `null` is not `""`: `== ''` is false and `== null` is true for an unpublished value, and `!= ''` is true. Without a status function the implicit `success()` guard already skips the dependant of a failed step; a tolerated failure counts as success, so its dependant sees `null`.
- `inputs.<name>`: a constant of the declared type.
- `contains(text, part)`, `startsWith(text, prefix)`: two strings, case-sensitive. `contains(array, element)` also takes a `fromJSON` array and compares exactly. An argument that is an unpublished output gives `false`.
- `fromJSON(text)`: one JSON value from a string: at most 4096 bytes, 8 levels and 128 values; unique keys; integers only. It is compared with `==`/`!=` (arrays ordered, key order ignored) with another such value, a string, integer, boolean or `null`. It is never true or false by itself: write `fromJSON(inputs.flag) == true`.
- Invalid data in `inputs` or `outputs`, an unpublished value given to `fromJSON`, or too much work fails only the step that evaluates it (`condition_error`). `&&` and `||` skip what they do not need. An invalid literal such as `fromJSON('{')` is refused before anything runs.
- `answers.<id>` cannot be an argument of these functions.

Refusals are typed: `invalid_placement`, `missing_id`, `empty_inputs`, `empty_outputs`, `limit_inputs`, `limit_outputs`, `limit_value_bytes`, `invalid_input_name`, `invalid_output_name`, `invalid_output`, `unknown_output_source`, `output_type_mismatch`, `invalid_number`, `unknown_input`, `output_not_declared`, `type_argument`, `type_arity`, `invalid_json`, `limit_json_bytes`, `limit_json_depth`, `limit_json_nodes`, and the usual `invalid_type`, `invalid_null`, `duplicate_field` and `wrong_case_field`.

## Predicate environment (`env`)

`env` is a map of literal strings that only `if` reads, as `env.<name>`. The batch root declares the defaults; a task leaf may shadow them by name for its own `if`.

```json
{"mode":"parallel","env":{"target":"staging"},"items":[
 {"if":"env.target == 'staging'","tool":"view","input":{"file_path":"README.md"}},
 {"env":{"target":"prod"},"if":"env.target == 'prod'","tool":"view","input":{"file_path":"main.go"}}
]}
```

```ktav
mode: parallel
env: { target: staging }
items: [
    { if:: env.target == 'staging', tool: view, input: { file_path: README.md } }
    { env: { target: prod }, if:: env.target == 'prod', tool: view, input: { file_path: main.go } }
]
```

- It is not the process environment. Nothing is read from the environment of the `rush` process, and nothing is written into a tool input or a child process. A child process keeps inheriting the process environment as it always did.
- An `env` is an object of 1 to 32 members. Each name follows the `id` rules and is case-sensitive; each value is a string of at most 4096 bytes, and `""` is a value. Text such as `${{ env.other }}` is just text.
- The root's `env` belongs to the root: a nested batch is `invalid_placement`. A leaf's `env` is read only by that leaf's `if`, so a leaf without `if` is `env_without_if`. A neighbor never sees it.
- A name declared neither by the leaf nor by the root is refused before anything runs (`unknown_env`). A value is a string, so `env.n == 1` is `type_equality`. `answers.<id>` compares with a quoted literal only.
- The values are frozen at admission. `batch add` cannot declare a root `env`; an appended leaf reads the root's and may declare its own. A resume in another process reads the stored values.
- Every matrix row has the template's `env`. A root's `env` and `inputs` together are at most 256 KiB; a leaf's `env` counts against the 256 KiB of logic definitions.

Accepted by `rush batch run`, `validate` and `add`, the model tools, the served REST create and Add, and the typed WebSocket `batch_add` (on a task leaf). Refusals are typed: `empty_env`, `limit_env`, `invalid_env_name`, `env_without_if`, `unknown_env`, `limit_value_bytes`, and the usual `invalid_type`, `invalid_null`, `invalid_placement`, `duplicate_field` and `wrong_case_field`.

The values are stored in clear text with the batch. Do not put secrets in them.

## A later step on a person's answer (`exports_answer`, `answers.<id>`)

A durable local batch (`"resumable": true`, or `--questions durable`) may let a step branch on what a person answered:

```json
{"mode":"parallel","resumable":true,"items":[
 {"id":"review","exports_answer":true,"tool":"agent","input":{"prompt":"Check the release notes, then ask whether to publish."}},
 {"id":"publish","needs":["review"],"if":"answers.review == 'yes'","tool":"agent","input":{"prompt":"Publish the release notes."}}
]}
```

- `exports_answer: true` is allowed on a task leaf of tool `agent` that has an `id`. Its agent is told to ask the one question that matters with `answer_id` equal to that `id`. Its other questions stay private, and a second question with `answer_id` is refused.
- `answers.<id>` is a string. `<id>` must be a direct member of `needs` and must declare `exports_answer`. It is compared only with a quoted literal (`==`, `!=`); there is no index, text field, time or other member.
- The comparison is exact and case-sensitive, except that trailing line breaks of the answer are ignored. Prefer `==`: with `!=`, any other wording runs the step.
- Accepting an answer starts nothing. The asking agent consumes it and finishes; then the dependant is decided once, also when that happens in a later process.
- A step that did not complete skips its dependants as usual (`needs_not_successful`), including one whose question expired. A step that completed without an answered `answer_id` question skips them with `answer_missing`, whatever the predicate says. A stored answer that cannot be read fails the dependant with `condition_error`.
- Refused: an unattended run (`no_answer_route`), `batch add` items, the served intake, typed WebSocket input and the model tools.

## Model tools (batch_run / batch_add)

The model-facing `batch_run` and `batch_add` tools accept the same P1 logic members — `id`, `needs` and `if` — and `matrix`/`matrix_bind` (see "Static matrix") on task items, using the item schema `{tool,input,timeout}` or `{batch:{...}}`. Logic semantics and compile rules match the CLI form, but raw-walker typed diagnostics apply only to raw shapes the Params decoder accepts; wrong JSON types (for example boolean `if`) may be rejected earlier as a generic invalid-parameters decode failure. Later-lane fields, null/empty logic members, duplicate keys/arrays/batches and wrong-case gate cases accepted by Params are reported as typed diagnostics. The tools are not literally the same checker as `rush batch validate`: the model entry adds a raw-arguments gate that runs before the spec is built, and CLI validate does not see the model tool envelope. The graph (needs resolution, duplicates, cycles) is bound once against the whole sibling set of the target parent, so a `batch_add` fragment may reference existing sibling ids and later members of its own append. Items without logic members keep the previous lenient decode semantics on the model entry (case-insensitive legacy presentation aliases, last-wins duplicate structural keys); `timeout` keeps its model-tool rules (it replaces only the shell wall limit, the idle limit stays). `inputs` on the `batch_run` spec and `outputs` on a `view` item work as in "Typed values", and `env` on the spec or an item as in "Predicate environment"; `answers`, `exports_answer` and `answer_id` are rejected with a `not_yet_available` diagnostic when the raw shape reaches the gate. The served REST intake accepts `id`/`needs`/`if` on task children of parallel and sequential parents alike (see `docs/jobbatch.md`, "Served logic intake").

Example `batch_add` arguments appending a gated follow-up that needs the existing `guide` and an earlier member of its own append (one outer bind; `root_id` selects the live root):

```json
{"root_id":"<live root id>","items":[
 {"id":"next1","tool":"view","input":{"file_path":"docs/modules.md"}},
 {"id":"next2","needs":["guide","next1"],"if":"always()","tool":"view","input":{"file_path":"CHANGELOG.md"}}
]}
```

Example `batch_run` arguments (both checks run; `join` waits for both and skips if either fails; `diagnose` runs only on failure):

```json
{"spec":{"mode":"parallel","items":[
 {"id":"guide","tool":"view","input":{"file_path":"AGENTS.md"}},
 {"id":"readme","tool":"view","input":{"file_path":"README.md"}},
 {"id":"join","needs":["guide","readme"],"tool":"view","input":{"file_path":"docs/modules.md"}},
 {"id":"diagnose","needs":["guide","readme"],"if":"failure()","tool":"view","input":{"file_path":"docs/jobbatch.md"}}
]}}
```

Where the Params decoder accepts the raw shape, duplicate logic keys, duplicate `items` arrays, duplicate `batch` objects, wrong-case aliases of schema members, later-lane fields, and null/empty logic members are rejected before the spec is built with typed `code`/`path`/`offset` diagnostics; malformed types rejected by Params may instead produce a generic invalid-parameters decode failure. This includes duplicates hidden in the envelope or nested batches where a lenient decode would otherwise keep only the last value. A changed only-`if` or only-`needs` retry, a definition moved to a different nested parent/ordinal, or a retry that removed all logic fields does not attach to a live root: the reservation hash never covers logic definitions, so the model attach rebuilds the original-submit definition set with the engine's node IDs and compares it exactly against the root's durable logic image (excluding definitions recorded in the Add delta), refusing any divergence; unchanged retries (with or without logic) attach exactly as before.
