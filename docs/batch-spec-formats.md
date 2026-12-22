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

## Model tools (batch_run / batch_add)

The model-facing `batch_run` and `batch_add` tools accept the same P1 logic members — `id`, `needs` and `if` — on task items, using the item schema `{tool,input,timeout}` or `{batch:{...}}`. Logic semantics and compile rules match the CLI form, but raw-walker typed diagnostics apply only to raw shapes the Params decoder accepts; wrong JSON types (for example boolean `if`) may be rejected earlier as a generic invalid-parameters decode failure. Later-lane fields, null/empty logic members, duplicate keys/arrays/batches and wrong-case gate cases accepted by Params are reported as typed diagnostics. The tools are not literally the same checker as `rush batch validate`: the model entry adds a raw-arguments gate that runs before the spec is built, and CLI validate does not see the model tool envelope. The graph (needs resolution, duplicates, cycles) is bound once against the whole sibling set of the target parent, so a `batch_add` fragment may reference existing sibling ids and later members of its own append. Items without logic members keep the previous lenient decode semantics on the model entry (case-insensitive legacy presentation aliases, last-wins duplicate structural keys); `timeout` stays a model-only duration; `matrix`, `matrix_bind`, `outputs`, `inputs`, `env` and `answers` are rejected with a `not_yet_available` diagnostic when the raw shape reaches the gate. The served REST intake accepts `id`/`needs`/`if` on task children of parallel and sequential parents alike (see `docs/jobbatch.md`, "Served logic intake").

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
