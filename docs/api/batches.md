# Batch intake

A token with the `run` scope can hand the server work that runs without a conversation: a single prompt (`POST /api/v1/tasks`) or a batch of agent items (`POST /api/v1/batches`). The server runs it on the same batch engine as `rush batch run`, and the client polls for the result. Batches are not a chat: there is no session to talk to, and nothing is streamed over SSE in this version.

## Service session

Each token owns one hidden service session (`api-<token id>-<hash>`, origin `api_service`). Every batch the token submits belongs to it. The service session is never returned by `/sessions`, answers `404` on every session route (read, messages, runs, inject, events) and is never woken by batch events. A token sees and controls only its own batches: another token's root answers `404`.

## Routes

| Method | Path | Scope | Success |
|---|---|---|---|
| POST | `/batches` | run | `202` `{ "root_id", "state": "pending", "replayed"? }` and `Location` |
| POST | `/tasks` | run | `202`, same body: one `agent` item run as a sequential batch |
| GET | `/batches/{root}` | read | `200` batch with all nodes |
| GET | `/batches/{root}/nodes/{node}` | read | `200` one node |
| POST | `/batches/{root}/stop` | run | stop the whole root |
| POST | `/batches/{root}/nodes/{node}/stop` | run | stop one node |
| POST | `/batches/{root}/nodes/{node}/add` | run | `202` `{ "root_id", "node_id", "added": true }` |
| POST | `/batches/{root}/nodes/{node}/answer` | run | `202` `{ "node_id", "delivered" }` |

`POST /tasks` takes `{"prompt": "…", "resume_session_id"?: "…", "timeout_seconds"?: n}` (unknown fields are refused). `POST /batches` takes the external batch schema of `rush batch run` (see `rush batch run --help`) and must be a batch, not a bare task.

`POST /batches/{root}/nodes/{node}/add` takes a nonempty JSON array of external batch items (not an outer batch object), for example `[ {"id":"report","needs":["check"],"if":"success()","tool":"view","input":{"file_path":"docs/jobbatch.md"}} ]`. The root and physical batch node in the URL are token-scoped; authored `id` values only name siblings and never address nodes. App admission rechecks live owner-runtime, root, node, host, sibling graph, tool policy and remaining budgets; the REST Add path preserves API question routing. Existing sibling names may be referenced. Foreign/missing roots or nodes return 404; invalid fragment/admission returns 400.

`POST /batches` accepts P1 leaf controls in the external batch schema: optional `id` (unique sibling name), `needs` (direct sibling names), and `if` (bounded boolean predicate). For example:

```json
{"mode":"parallel","items":[{"id":"check","tool":"view","input":{"file_path":"README.md"}},{"id":"report","needs":["check"],"if":"success()","tool":"view","input":{"file_path":"docs/jobbatch.md"}}]}
```

Append leaves may use P1 logic (`id`, `needs`, `if`) under parallel and sequential parents alike and may reference existing or newly appended sibling IDs; fragments are compiled against the actual target parent's full sibling set. Under a sequential parent every direct child — including unnamed leaves and nested batches — joins the sibling graph with order-only edges `child[i] → child[i+1]`; a forward `needs` reference is rejected with a deterministic cycle diagnostic even when the predicate is `always()` or statically false (parallel forward needs stay legal), a first-failure stop skips later positions structurally regardless of `always()`, and a skipped leaf is neutral, never implicitly gating legacy `continue` neighbors. Sequential example:

```json
{"mode":"sequential","items":[{"id":"check","tool":"view","input":{"file_path":"README.md"}},{"tool":"view","input":{"file_path":"main.go"}},{"id":"deploy","needs":["check"],"if":"success()","tool":"view","input":{"file_path":"docs/jobbatch.md"}}]}
```

Logic validation returns typed diagnostics such as `not_yet_available`, `invalid_placement`, `unknown_need` and `dependency_cycle`; later-lane spellings remain unsupported. Duplicate arrays, duplicate logic keys and wrong-case P1 fields are rejected. Known limitation: Add retries are deduplicated only by author `id` — an Add fragment without author `id`s appends its items again on every retry.

A batch has `root_id`, `state`, `done`, `created_at`, `updated_at` and `nodes`. A node has `id`, `parent_id`, `kind` (`batch` or `task`), `ordinal`, `state`, `cause`, `tool`, the outcome fields (`outcome_state`, `outcome_code`, `outcome_summary`, `tolerated` (present and `true` only for a `continue_on_error` task whose ordinary failure was covered: `state` is `completed`, `outcome_state` stays `failed`)), `child_session_id`, `output`, `output_expired`, `awaiting_answer` and `question`. `done` is true once the root is in a terminal state (`completed`, `failed`, `cancelled`, `timed_out`, `interrupted`, `skipped`).

A task node that carries author logic also reports the persisted author controls: `item_id` is the author-declared sibling `id` (the `id` member itself is the physical engine node id), `needs` is the declared array of sibling names, and `if` is the declared predicate source. All three are read from the stored logic image on every GET of `/batches/{root}` and `/batches/{root}/nodes/{node}`; a leaf without an author `id`, with empty `needs` or with an implicit guard omits that member. A node without any logic omits all three, so legacy responses are unchanged. A failure reading the stored logic image fails the whole read (5xx): the API never serves a guarded leaf as unguarded by silently dropping its metadata.

`output_status` is `available`, `expired`, `not_started`, `unavailable` or `running` for task nodes, but `not_started` and `running` apply only to watched roots: a watched pending task reports `not_started` and a watched active unfinished task reports `running`. On an unwatched root no task is ever probed, so every task node — pending and active included — reports `unavailable`. The node's `output` is present (including the literal empty string) when available. Only a confirmed `agent.ErrBatchCLIOutputExpired` result sets `output_expired: true`, and timeouts or other transient read failures also report unavailable. Outcome fields remain independent of output status.

Availability is watched vs unwatched. Each submitted root is watched by a server-side watcher independent of client polling. The watcher waits for the root to settle (regardless of any client polling), attempts to settle the notice debt once, and then keeps the live output readable, best effort (a read can still report unavailable, for example on a transient read failure), for a configurable output TTL (default 10 minutes) before releasing the root, after which reads report unavailable. Settling debt is best-effort: a settle error is logged and the TTL still starts, so the debt is not guaranteed to be paid. Unwatched roots (never watched, released, or after a server restart) are never output-probed: every task node reports unavailable, even if process-local cached bytes still exist.

## What a token may submit

- Without a batch binding a token may submit only the `agent` tool. A batch-bound token may in addition name exact extra tool names; wildcards are not supported. The whole tree is checked, so a forbidden tool nested at any depth is refused with `400` before any row is written.
- A `readonly` token may submit only read-only tools. It cannot submit `agent`, `agentic_fetch` or `mcp_*` tools, because the read-only filter does not reach sub-agents.
- At most 64 nodes and a depth of 3 per submission.
- Parallelism: a sequential batch is forced to run one item at a time. For a parallel batch, a positive caller `max_parallel` at or below the binding's cap is kept as requested (equal included); a missing, zero, negative or larger value is replaced with the binding's `max_parallel` (default 2).
- Every item has a timeout: the default and the ceiling are 30 minutes.
- `resume_session_id` continues an existing child of this token's batches. A session of another token, the service session itself, an unrelated session or a missing one is refused with `400` (`not a child of this token's batches`).
- A token in `auto` permission mode runs its batch children without a prompt.

## Limits and back-pressure

- At most 2 live roots per token (a binding can set `max_roots`). Over the limit: `429` with `Retry-After: 5`.
- Each submission reserves its binding's `max_parallel` leaves (not a smaller caller-requested cap) from a process-wide API admission budget of 8 leaves shared across all tokens; a submission that would exceed it gets `429` with `Retry-After`. Retry later.
- Request bodies are capped like runs.

## Idempotency

`Idempotency-Key` (1–128 characters of letters, digits, `.`, `_`, `:`, `-`) makes a submission safe to retry. The key and a hash of the body — including the admitted custom-role contract snapshot, not just the raw bytes — are recorded in the root's submit reference, so a replay survives a server restart: the same key and body return the original root with `replayed: true`; the same key with a different body returns `422`. A replay can therefore still return `422` with the same key and byte-identical original body if the admitted role snapshot has changed (for example after editing the named custom role). Keys are scoped per token. Without a key every submission is a new root.

## Questions from a running node

When a child asks a question, its node shows `awaiting_answer: true` and the `question` text. Answer it with `POST /batches/{root}/nodes/{node}/answer` and `{"text": "…"}`. The answer continues the same node execution; it does not start another one. Answering a node that has no current question is `409`.

### Exact questions

`rush serve` does not switch this on yet: the routes below answer `404` and the text route above behaves as described. A server that stores exact questions pauses the asking step (it frees its execution slot until the answer) and adds three routes:

| Method | Path | Scope | Success |
|---|---|---|---|
| GET | `/batches/{root}/questions` | read | `200` `{ "root_id", "questions", "truncated" }` |
| POST | `/batches/{root}/nodes/{node}/answer-exact` | run | `202` accepted, `200` delivered or replayed |
| GET | `/batches/{root}/nodes/{node}/answer-exact/{ref}` | read | `200` `{ "state", "delivered", "consumed_revision"? }` |

A question is listed, and its node reports `awaiting_answer`, only once it can be answered: the asking step has to finish pausing first. An item carries `node_id`, `token`, `sequence`, `route_revision`, `question_text`, `options`, `deadline`, `phase` and `actionable`. Answer with `{"token", "sequence", "route_revision", "text"}`, copying the three decimal strings; `?wait=n` (at most 30) waits for the delivery. `delivered` is true only once the node's child has consumed the answer. Repeating the same answer is a `200` with `replayed: true`. An unanswered question fails its step after 24 hours. A server restart ends the batch as interrupted and closes its question.

| Status | Meaning on an answer |
|---|---|
| `400` | malformed body, or a number that is not a canonical decimal |
| `403` | the token lacks `run`, or the question is not routed to it |
| `404` | unknown or foreign root, node, question or `ref` |
| `409` | stale identity, not answerable now, expired, step stopping or ended, or a different answer already accepted; the `detail` says which |
| `413` | body over the limit |
| `428` | the text carries no question identity |
| `503` | the answer cannot be taken now |

The text route keeps working there: it answers the node's single waiting question and reports `delivered` from the consumption (it waits for it up to 30 seconds). It sends `Deprecation` and a `Link` header with `rel="successor-version"` naming `answer-exact`. A node holds at most one open question; with none it is `409`.

## Statuses

`400` invalid body, forbidden tool, bad resume target, too many nodes or too deep; `404` unknown or foreign root/node; `409` no question to answer (more answer statuses: [Exact questions](#exact-questions)); `422` idempotency key reused with another body, or with the same body after the admitted role snapshot changed; `429` capacity (see above); `503` batch service unavailable.

## Not in this version

No SSE events for batches. Poll `GET /batches/{root}`. Remote batch commands exist (`rush api batch run/show/wait/stop/output/answer`), and `rush tokens create --batch` binds a token to batch intake (`--tools`, `--max-roots` and `--max-parallel` adjust the binding; there is no `rush tokens --batch` form). Batch bindings live in the token store.
