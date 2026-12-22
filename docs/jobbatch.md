# Job batches in Rush: current runtime and standalone engine

Rush selects the batch-only runtime unconditionally; since the H4 cutover there
is no legacy runtime and no selector variable. Active persistence is
`.rush/rush_store_v1.db`, initialized from one embedded initial migration. A
one-time import from untouched `.rush/rush.db` occurs before destination open.

## Served logic intake

REST batch creation, token-scoped REST Add and typed WebSocket `batch_add` accept the P1 leaf members `id`, `needs` and `if` on task children of parallel and sequential parents alike. REST Add is `POST /batches/{root}/nodes/{node}/add` with a nonempty external item array; URL node IDs select the physical target, authored IDs are only sibling metadata. Existing definitions and appended fragment items are compiled as one sibling graph. Logic names address only siblings in the same parent. Under a sequential parent every direct child — including unnamed leaves and nested batches — joins the sibling graph with order-only edges `child[i] → child[i+1]`, so a forward `needs` reference is a deterministic `dependency_cycle` rejection even when the predicate is `always()` or statically false (parallel forward needs stay legal); a first-failure stop skips later positions structurally regardless of `always()`, and a skipped leaf is neutral, never implicitly gating legacy `continue` neighbors. Later-lane spellings remain rejected with a typed `not_yet_available` diagnostic.

Import durable history, settings, queues and schedules; discard old and
preparation-era execution/control state rather than resuming it. Existing
`rush_store_v1.db` always wins and is never overwritten/refreshed, even if
malformed. Import failure does not fall back to `rush.db`.

Stop old processes and automatic restarts throughout import: host enumeration is
not a registration fence. Drain/stop all preparation hosts before upgrade.
Pre-SF bare-UUID owner-stop fences have no safely inferable provenance, and
there is no hot continuity. Requeued imported work can repeat external side
effects; this is not exactly-once execution.

Rollback requires stopping new hosts, then running the previous binary against
untouched `rush.db`; that restores the old snapshot, not post-import activity.
Preserve `rush_store_v1.db` and sidecars. There is no reverse importer or
merge-back.

Current model controls are `batch_stop` and `batch_output`; stop is a durable
cancellation request, not termination confirmation. Workers may use `batch_stop`
only for batches owned by themselves or a descendant; orchestrators retain their
existing authority to stop worker-owned batches. Unknown owners and stale runner
incarnations are refused before a stop request is written. Do not describe current
ownership using `job_kill`/`job_output` or invent cross-session controls.
For migrating configurations and prompts off the removed legacy tools, and the
semantics of the three tool-name lists (`AllowedTools`,
`permissions.allowed_tools`, `options.disabled_tools`), see
[batch-runtime-migration.md](batch-runtime-migration.md).
Historical transcript display and presentation promises remain; no signoff
reductions are implied. Detailed rollout is also summarized in the
[README](../README.md#batch-runtime-rollout-and-data).

## Tolerated failures (`continue_on_error`)

The engine keeps two facts for a tolerated leaf. The node state is the effective result, `completed`; it is what `needs`, `if`, counts, sequential order, parent and root results read. The outcome (`outcome_state`, code, summary and the stored response envelope) is what the executor reported, `failed`. Nothing else produces `completed` over a failed outcome, so every view derives `tolerated` from those two columns and no column was added.

Only a reported failure with no latched cause is covered. A stop, deadline, host closing, question expiry, host loss or skip latches a cause or writes another state; a start rejection never reaches settlement. Also excluded are failures that the engine or an executor marks as not the task's own: invalid state or code, unknown effect, a child stopped by the operator, a tool panic, payload, kind, tool or binding faults, a cancelled or timed-out run context, and a failed question publication. A `bash` or `run_command` leaf ended by its own background wall or idle limit is not covered: the shell executor marks that end as the host's. Any other limit that a tool reports as an error response is an ordinary failure and is covered.

The declaration is stored in `batch_logic_definitions` as `definition_version` 2 (version 1 plus `continue_on_error`), so it survives handoff, adoption and Add without a migration. A binary that knows only version 1 refuses to adopt such a root instead of dropping the declaration.

## Matrix families (`matrix`)

The spec is in [batch spec formats](batch-spec-formats.md#static-matrix-matrix-matrix_bind). The intake expands the template, so the engine only sees ordinary leaves that share one name and carry their row number, row count and values. The engine checks on submit, Add and adoption that a name holds exactly its rows 1 to N under a parallel parent. `needs` on the name adds no node: the consumer is evaluated once all rows are terminal and reads one reduced result.

A matrix row is stored in `batch_logic_definitions` as `definition_version` 5, or 6 with `continue_on_error`, with `needs_json` holding `{"needs":[...],"family":{...}}`. An older binary refuses to adopt such a root. No migration was needed. Status views show each row as a node of its own, with the template's `id`; the REST node adds `matrix_row` and `matrix_values`.

## Typed values (`inputs`, `outputs`)

The spec is in [batch spec formats](batch-spec-formats.md#typed-values-inputs-outputs-data-functions). `inputs` is part of the root batch spec and `outputs` part of a task spec, both as canonical JSON, so they take part in the spec hash. The `view` executor reports only its resource classification; the engine checks it against the declaration when it accepts the settlement and either publishes every value or fails the leaf `output_contract`.

The declarations are stored in `batch_logic_definitions`: a producer's row, and one row for the root node holding the inputs, both with `definition_version` 9 (10 with `continue_on_error`) and `needs_json` holding `{"needs":[...],"outputs":{...}}` or `{"needs":[],"inputs":{...}}`. The published values are the `outputs` member of the node's `response_envelope`, written with the settlement. A resume reads them from there and refuses to adopt a root whose successful producer has none. An older binary refuses versions 9 and 10. No migration was needed. The stored envelope that status surfaces return includes `outputs`.

## Predicate environment (`env`)

The spec is in [batch spec formats](batch-spec-formats.md#predicate-environment-env). `env` is part of the root batch spec and of a task spec as canonical JSON, so it takes part in the spec hash. The engine keeps it for the predicates and launches every task without it. A leaf's own keys shadow the root's when the sibling graph is bound; nothing reads the process environment.

A row that declares it is stored in `batch_logic_definitions` with 16 added to its `definition_version` (17 for a plain row, 21 for a matrix row, 25 for a row that also holds `inputs` or `outputs`) and `env` inside `needs_json`. Older builds refuse to adopt such a root. No migration.

## Leaf timeout (`timeout`)

The deadline belongs to the active attempt: the Runner arms it when it starts the leaf, so waiting in `needs`, for capacity or before the first start is free. Expiry latches the `timeout` cause, the leaf goes to `cancelling` and then `timed_out`; dependents read it only once the leaf is terminal. A wake-only check-in from a tool input never stops anything. A park on a question does not stop a declared timeout. The limit that the served intake fills in for a leaf without one does stop: it counts again, with the time left, once the answer is accepted (a wait for capacity included), and it does not bound the question.

Otherwise the deadline is absolute from the first start. A question published by the leaf stores it as `hard_deadline` (whole seconds, rounded up), which also caps the answer window and resume-by. A process that adopts the root reads it back and arms only the remaining time; no migration was needed.

An external leaf that declares `timeout` runs `bash` and `run_command` without their own wall and idle limits. The model tools' item timers are unchanged.

## Answers in `if` (`exports_answer`)

The spec is in [batch spec formats](batch-spec-formats.md#a-later-step-on-a-persons-answer-exports_answer-answersid). Where the value lives and when it is read:

- The declaration is stored in `batch_logic_definitions` as `definition_version` 3, or 4 with `continue_on_error`. An older binary refuses to adopt such a root. No migration was needed.
- The question asked with `answer_id` stores it in `batch_questions.export_id`, once per (root, parent, id). The accepted text stays in `batch_answers`; only that question's answer is ever exported.
- The Runner reads the value when the exporting leaf settles, and again for finished exporters when it adopts a root. It counts only an answer the leaf's child session consumed. A failed read at adoption refuses the resume; at settlement it fails the dependant.
- The value is held in memory only. Node rows, decisions, notices, events and views carry the reason code (`answer_missing`, `condition_false`), never the answer. The predicate source, with its literals, is stored like any other `if`.
- A submit without the durable admission stamp refuses the declaration, and so does Add. An Add fragment may read an export that already exists.

A process that dies while the asking step continues leaves that step interrupted by the ordinary recovery rules; nothing is decided from the accepted answer alone.

## Durable question receipts

Question controls consult the durable resume ledger before ordinary inject, await, or resume/new-generation actions. Child-addressed controls (model and CLI `sessions inject`, inject_agent with or without interrupt, `resume_session_id`) use exact child scoping, while `await_tasks` uses owner scoping for its own children. A waiting/answered row or an answer without a consumed-message receipt blocks those actions, even if notices are absent or stale; unreadable ledger state refuses. Read-only inspect reports the durable hold as `awaiting_answer`, and finalization treats an outstanding durable question as a held-question pause (unreadable state fails closed before sealing); neither claims to answer it. The exact parked-question answer path and the legacy held-notice bridge when no durable question row exists keep their existing behavior.

The second additive migration (`20261208000002_batch_resume.sql`) installs
side tables for stored batch questions; [durable local
batches](#durable-local-batches) and the parked questions of `rush serve` and
`rush web` write them. `batch_resume_attempts`
keys a logical attempt `(root_id, node_id, logical_token)`; `batch_questions`
keys each exact ask `Q = (root_id, node_id, logical_token, question_seq)`
with an immutable ask frame (its `parent_key` scopes export uniqueness to
(root, parent): the root uses the empty-string no-parent sentinel, since real
node ids are never empty), a unique child-call index and a per-node
unresolved-ask index; `batch_answers` keys the one elected answer payload per
Q (the primary key is the compare-and-set) with a unique consumed-message
receipt FK; `batch_question_routes` holds exactly one immutable INITIAL route
assignment per Q + route revision (primary key `Q + route_revision`), written
in the same transaction as the question, with the principal kind
(session/token/human), the server-derived principal identity and the route
reason — forwarding, escalation and delivery state are later lanes;
`batch_resume_events` is the per-root ordered work ledger with
unique dedupe keys. Every row cascades from its `batch_nodes` root, so
retention removes question history with the tree; writers purge only after
the root is terminal and no active debt remains — an unresolved ask, or an
unconsumed accepted answer (phase-independent: an aborted/cancelled/expired
question's unconsumed answer is still debt). The migration ships a `+goose
Down` section (per
repository convention) that drops only these additive tables for a clean
teardown of the dormant storage; old and logic-table rows
are untouched by this migration.

## Durable question routes

Migration `20261215000001_batch_question_routes.sql` extends the existing
question and effect-decision records. Exact answers are checked against the
current assignment; forwarding and effect decisions have no client surface.
Each question carries one current assignee and monotonically increasing
assignment revision; the route rows retain the traversed ownership hops for
read authority. Only a reached principal whose current grants still permit
access may read, while a new answer must match the current assignee and revision.
Forwarding never resets the original 24-hour TTL; recipient grace is at most
five minutes, and the 72-hour resume-by window begins at acceptance. All absolute
deadlines are capped by the hard deadline, and equality counts as elapsed.
A root handed off and not taken for seven days is stopped by maintenance and its
nodes carry the outcome `handoff_expired`; its undelivered delegation joins are
deleted with that stop.

A pending stop request is a write fence, not proof of termination. A stop that
wins first rejects new answers with `stop requested`; an answer that commits
first has an immutable receipt. Expiry and accepted-but-unconsumed resume
failure have separate `question_expired` and `resume_unavailable` receipts.
An `effect_unknown` decision uses the same route chain and accepts typed defer,
stop, or a verifiable result reference; plain yes is neither a receipt nor
permission to retry a command. Neither wakes a live runtime.

## Continuation authority recheck

A resumed agent start rechecks the frozen continuation before its answer
receipt (C) is written, in a durable local batch and for a parked question of
`rush serve` and `rush web`. The
recheck compares the launch identity with the parked entry,
resolves the pinned registry and delegated tool live, looks the disk binding up
live, and compares the frozen ceiling with the owner's current role and the
admitted child role with the child's bound role. A missing or unreadable role
source refuses; a session with no bound role is a known "no role". Any
difference refuses (narrowing is not arbitrated). A continuation that carries
call credentials refuses, and no validator wired also refuses, both with
`ErrContinuationAuthority`. A refusal leaves the question `answered`, the answer
unconsumed and the child history untouched; the same attempt may be started
again. Not covered yet: a scoped credential rebind, and tenant ownership of a
disk binding (it is looked up by id only).


`rush batch run` executes the root synchronously and waits for it to settle. Its JSON result is `{root_id, owner_session_id, state, leaves}`; each task leaf includes `node_id`, `state`, `code`, `summary`, `output`, `output_status`, and optional `details`. `output_status` is always present and is `available` when the leaf's output was read (including a successful read of zero bytes), `not_started` when the leaf never ran (e.g. a sequential stop skip), or `expired` when a released leaf's cached output is no longer retained; `not_started` and `expired` leaves have empty `output`. Text output lists the root state and each leaf in the legacy line shape; only `not_started` and `expired` leaves append ` output_status=<value>`. `details` is JSON-only. See [batch CLI results and lifecycle](batch-cli-results.md) for output capture, disposal, retention, and safe recovery guidance.

Example JSON root spec:

```json
{"mode":"parallel","items":[{"tool":"run_command","input":{"program":"git","args":["status","--short"]}}]}
```

```sh
rush batch run --json -f jobs.json
rush batch run --json < jobs.json
```

Files ending in `.ktav` use Ktav; other files use JSON. Stdin is JSON only if the complete input is a valid JSON document, otherwise Ktav is selected. See [batch spec formats](batch-spec-formats.md) for equivalent examples. Omitted `mode` defaults to `parallel`; omitted `notify` defaults to `all` (`NotifyAll`). An explicit `notify: "each"` is honored by notice election (child notices under an `each` parent with no `all` ancestor; a sole child is elided when its parent settles with it), and any other `notify` value is rejected. `on_fail` is valid only for sequential batches (default `stop`) and a nonempty `on_fail` on a parallel batch is rejected. Each item is a task (`tool` + `input`) or nested batch; unknown fields and trailing JSON values are rejected. `max_agent_depth` is bounded and nested values may only narrow the inherited cap.

Standalone `rush batch run` is unattended and has no held-question answer route unless the batch is durable (below); served batch intake is the other way to answer. `--detach` is unsupported. In the owner process, `rush batch add <root-or-parent>` appends direct items to a batch root or a nested batch parent; a task leaf, unknown, ambiguous, or foreign target is refused, and the single argument resolves its root and node pair locally. This is a local operation: a separate CLI process cannot access the owner's runtime or add to a live runner. `rush batch stop` queues a cross-process cancellation request. `--wait` waits up to 30 seconds for an owner acknowledgement (`applied` means accepted, not terminated); check batch state when termination matters.

### Durable local batches

A spec with `"resumable": true`, or `rush batch run --questions durable`, keeps a task's question across processes:

```sh
rush batch run -f jobs.json        # exit 6: questions, answer and resume commands
rush batch answer <root-id> <node-id> --token T --sequence S --route-revision R --stdin < answer.txt
rush batch resume <root-id>        # exit 0 when completed, 6 when a question waits again
```

- `run` waits until every unfinished task that started waits for an answer, then pauses the root and exits 6. A sequential step that has not started does not block the pause; it starts in the resuming process.
- `answer` only stores the answer. Nothing runs until `resume`, which continues the original sub-agent with that answer as the result of its `ask_question` call. An answer that arrives while the asking turn is still stopping is consumed by `run` itself.
- A question that passed its deadline ends its step as timed out (`question_expired`), as in a live process, and `resume` runs the rest of the batch by its ordinary rules: later sequential steps and `on_fail`, `needs` and `if`, the root result and exit code. `continue_on_error` does not cover this timeout. The same applies to a question whose deadline passes while `resume` is running. A root nobody resumes stays as it was until maintenance expires it.
- An accepted answer is not bound by the question deadline: it can be delivered for 72 hours after it was accepted (less if the step's own deadline is earlier). After that the step ends as timed out too, `resume` prints `unused answer: node=<id>` (`unused_answers` with `--json`), and the answer stays stored.
- `resume` runs in a new process (a process never resumes a root it paused itself), from the same workspace and data directory, and approves the tools of the batch's session as `run` does.
- The answer belongs to the local operator. Agents cannot run `answer` or `resume`: the sub-agent guard refuses every `rush` command they are not explicitly allowed.
- Only a task's own agent can ask, at delegation depth 1, with a step that calls nothing else, and only if it has `ask_question`. In a durable batch it has it with or without a configured `worker` model; without one it stays read-only. A tool disabled by `disabled_tools` stays disabled, and a role that does not allow it cannot ask.
- No model turn of the owner session starts for a question or a completion of a durable batch.
- Exit codes: 3 denied, 6 paused, 7 stale or conflicting question, 8 the batch cannot be saved or resumed (`unavailable: <reason>`, refused before the batch is created).
- Limits: a custom disk provider or a changed set of tool names refuses a resume; a question expires 24 hours after it was asked; a root paused for 7 days is expired by maintenance. Older Rush binaries are shut out of the data directory, see [older writers](#older-writers).
- `rush batch stop` safely stops a paused root whose started leaves are confirmed parked; live or unconfirmed leaves are refused. The root becomes terminal and can then be removed with `--remove`.
- `rush batch show` marks a paused root nobody has resumed as `handed off, not taken` (`handoff` with `since` and `expires_after` in `--json`); its nodes still read as running.
- A root that keeps an unused answer is never purged by retention. `rush batch stop <root-id> --remove` deletes a finished root with its questions and answers, and prints what it deleted; sessions and their messages are kept. It cannot be undone, never runs by itself, and refuses a live root, a root a running process holds, and a root that still owes a result.

### Older writers

An older Rush build would damage durable batches: its dead-host recovery interrupts a paused root, its `sessions inject` and resume actions write into a parked child, its retention and session deletion remove questions and accepted answers (which of these applies depends on its age).

- The transaction that creates the first durable batch of a store renames the initial row of `goose_db_version` (`20261022000001`) to `99999999999999`. Every build that ever opened `rush_store_v1.db` refuses such a store at open, before writing, with `schema diverged: unknown versions [99999999999999] ... pending versions [20261022000001]`. This build reads the renamed row as the initial migration; builds that have the fence share the store as before.
- A process of an older build that is already running passed that check. A durable run or resume is refused with `writers_incompatible` while its host is alive.
- A store without a durable batch is not changed, so rolling back stays possible. After the first durable batch it is not, and the fence stays when the batch is purged. To roll back anyway, stop every Rush process and run `UPDATE goose_db_version SET version_id = 20261022000001 WHERE version_id = 99999999999999;`: the older build can then damage whatever durable batches remain.

## Rollout and rollback

### Upgrade

1. Stop every Rush process on the data directory, including automatic restarts.
2. Copy the data directory. This copy is the only way back to exactly the old state.
3. Start the new build. It applies the pending migrations (`20261208000001` to `20261217000002`) at the first open. They add tables, columns and indexes and change no existing batch, session or message row. A batch that uses none of the new members is stored and run as before.

`rush serve` and `rush web` store a sub-agent's question without any opt-in; a [durable local batch](#durable-local-batches) is chosen per batch.

### What an older build does with the upgraded store

- **After the first durable batch** it refuses the store at open, before writing ([older writers](#older-writers)).
- **Without one** it opens the store; a build that lacks some of the migrations logs `Database contains unknown migration versions, opening without migrating`. It never resumes a served or web batch and refuses to adopt a root whose definition version it does not know. Its dead-host recovery interrupts live steps as before; a stored question it leaves open is closed by the next maintenance pass of this build.
- A development build older than the guard on durable questions does not refuse `rush sessions inject` or `resume_session_id` into a child that waits on a stored question. Do not run an older binary against a data directory while a served or web question waits.
- Releases that use `rush.db` never open `rush_store_v1.db`.

### Rollback

Prefer fixing forward with this build. To go back:

1. Submit no new durable batch (`resumable`, `--questions durable`).
2. Drain. Answer and `resume` paused durable roots, or safely stop a root whose leaves are all confirmed parked with `rush batch stop <root-id>`, then remove finished roots with `--remove`. A stop refuses if a process may still be running. One nobody resumes is ended by maintenance after 7 days. Stop `rush serve` and `rush web`: their parked steps end interrupted and their questions close, at the latest when this build next starts.
3. Check what is left. Both queries must return nothing (start `rush serve` again if a stopped server left rows):

   ```sql
   SELECT root_id, state FROM batch_nodes
    WHERE node_id = root_id AND state IN ('pending', 'starting', 'running', 'cancelling');
   SELECT q.root_id, q.node_id, q.phase FROM batch_questions q
    WHERE q.phase IN ('waiting_for_answer', 'answered');
   ```

   A finished root that kept an unused answer stays listed until `rush batch stop <root-id> --remove`.
4. Stop every Rush process. If the store never held a durable batch, start the older build. If it did, either restore the copy from step 2 of the upgrade (work done since is lost), or remove the fence as in [older writers](#older-writers) after removing every durable root (`rush batch stop <root-id> --remove`).

## Layout and ownership

The standalone engine, laboratory and `batchlab` remain as documented below; this section covers only that half of the project.

| Location | Responsibility |
|---|---|
| `internal/session/jobbatch/` | Pure Engine, tree policies, admission, notices, Runner and public contracts. |
| `internal/session/jobbatch/testdata/` | Design section-0 location for deterministic core/runtime inputs; this directory is not present in the inspected worktree. |
| `internal/session/jobbatch/lab/` | Scenario loader/interpreter, controlled and process executors, journal/replay. Imports the engine; never a second scheduler. |
| `internal/session/jobbatch/lab/testdata/scenarios/` | 49 declared scenario fixtures, including invalid-loader inputs. |
| `internal/session/jobbatch/lab/testdata/process/helper/` | Portable process handshake helper used by tests. |
| `cmd/batchlab/` | Command parsing and in-process `Main`; `main` wires interrupt cancellation and exits with its result. |
| `internal/session/jobbatch/lab/acceptance_test.go` | Integration-owner cross-slice acceptance, not an A1 slice helper file. |

Contract changes belong to the integration owner. The frozen declarations are
`internal/session/jobbatch/{types,events,executor,runtime_types,errors}.go` and
`internal/session/jobbatch/lab/schema.go`. See design sections 2, 5 and 7.2 before
changing them. Slice ownership and prefixes remain Core `coreTest*`, Runtime
`runtimeTest*`, Process `processTest*`, Laboratory `labTest*`; acceptance uses
`acceptanceTest*`. Do not independently redesign the API or add Rush dependencies.

## Optional transition commit hook

`RunnerConfig.CommitHook func(context.Context, Transition) error` requires a
positive `CommitTimeout`. Nil preserves the autonomous runtime. Hooks execute
serially in transition order; Starts/timers, replies, views, feed, notices and
Done publish only after success. Cancellation, Stop and disposal containment
do not wait for the hook.

The Engine owner accepts speculative state ahead of durable publication and
never calls or waits for the hook. One serial committer receives immutable FIFO
items captured at acceptance (records, views, snapshots, summaries and reply
fences); it never reads Engine state. The owner publishes successful items in
order and dispatches their authorized Starts, while cancellation, timers,
termination reports and physical Stop slots continue independently. Noncontainment
public acceptance pauses at 1024 outstanding publication items; Stop, host
closing and executor lifetime messages remain serviceable. View/Snapshot/feed
and Wait expose only the published projection; Add/Stop/Inject/Release eligibility
uses speculative state. Recordless replies are fenced behind earlier items.
Nil hooks retain the original inline path.

Error, panic or timeout faults the Runner: `Faulted()` closes and `FaultErr()`
wraps `ErrCommitFailed`. No further Engine event or Final is accepted. Public
calls and unpublished Wait return the fault; previously published summaries
remain valid. Events drains retained records then returns the fault, with
Final zero. Close waits for containment termination/disposal, bounded by its
caller context, and always returns the fault. Unpublished Done stays open.
A timed-out hook may still execute: the owner must not reopen the writer or
retry it and must retain ownership until process exit. Production persistence
and process-exit wiring are intentionally not included here.

## Command interface

Actual syntax from `cmd/batchlab/main.go`:

```text
batchlab run scenario.json [--events events.jsonl]
batchlab replay scenario.json events.jsonl
batchlab help
```

The run parser also accepts `--events` before the scenario path. Duplicate
journal options, extra positional arguments, or an absent required argument
are invalid. Run validates the complete scenario before opening the events
file. Replay validates metadata and applies recorded events to a fresh Engine;
it constructs no executor and does not execute scenario programs.

The standalone engine/lab's release and acceptance verification is a maintainer CI policy, not a restriction on ordinary product CLI use such as `rush batch run`. This documentation update ran no builds, tests, vet, lint, typecheck, generators, probes, or executable checks. See [jobbatch-acceptance.md](jobbatch-acceptance.md) for required CI evidence.

### Exit precedence

First matching condition wins; numeric ordering is not precedence:

| Code | Meaning |
|---|---|
| 2 | Usage, unreadable input, invalid scenario or structurally invalid journal. |
| 3 | Invocation cancellation, overall/await expiry, unfinished execution, Close timeout or cleanup failure/unconfirmed disposal. |
| 5 | Journal capture incomplete because of a gap or write error. |
| 4 | Declared action expectation or scenario oracle mismatch; undeclared action error. |
| 1 | Finished with matched expectations but at least one root not Completed. |
| 0 | Finished with matched expectations and every root Completed. |

An expected failed aggregate still exits 1. A matched Close timeout/dispose
expectation still exits 3. Exit 3 can coexist with a complete closed journal;
replay cannot recover invocation cancellation or physical cleanup failures.
For example F-e's fixture eventually closes after its earlier Close timeout;
the shortened F-e harness tests an actual unfinished capture separately.

## Scenario vocabulary and fences

Scenario authors should read `internal/session/jobbatch/lab/schema.go` and copy the
fenced examples `internal/session/jobbatch/lab/testdata/scenarios/r3-one.json` (single
item) or `internal/session/jobbatch/lab/testdata/scenarios/v-b.json` (Add and outcomes),
retaining their acceptance awaits and final Close before adapting the script.

The version-1 schema rejects unknown/irrelevant fields and explicit nulls where
not permitted. Required settings include limits, positive record retention and
control timeout, and an overall `wait_bound_ms`. Named payloads are `controlled`
or `process`; process payloads specify direct `program`/`args`, optional `cwd`
and an output bound, never shell text. No variable expansion occurs.

Every Submit/Add has a nonempty file-unique `ref` (at most 128 bytes of
`[A-Za-z0-9._:-]`). Ordinary Runner refs remain optional/nonunique. A raw root
task is normalized through `jobbatch.OneItem` into an ordinary parallel/all
batch; nested and Add leaves are not wrapped. Explicit batches retain policy.
There is no raw-task notification policy knob.

Actions include Submit/Add/Stop/Inject/CapacityAvailable/Release/Close,
controlled start decisions and completion, output emission/inspection,
Stop/Dispose/read gates, state/record awaits, and async close/output with join.
The loader requires the script to end in nonasync Close or the join of async
Close. Every async action must be joined. `expect_error` names typed errors,
not raw text. `expect` can pin roots/counts, node outcomes and counters,
selected notices, accepted-overlap maximum, partial-order labels and exit code.

Physical `ReleaseStart` return and report callback return are not loop
acceptance. Await Running/Started before dependent completion, inspection or
control; await terminal/Settled before dependent post-completion actions.
Observe actual held-call entry/return before pin assertions or retries.
Low-retention cases must not use trimmed feed history as a fence. Tests use
channels/barriers or virtual time rather than sleeps.

## Public API boundaries

| API | Boundary |
|---|---|
| `NewEngine`, `Engine.Apply` | Pure ordered transitions; no executor, clock or goroutine. Invalid/stale events have no effects. Direct callers transfer event ownership. |
| `Engine.View`, `Engine.Snapshot` | Current public metadata; not historical storage. |
| `OneItem` | Shared pure root-ingress helper returning a parallel/all one-task batch. |
| `NewRunner`, `Submit`, `Add` | One serialized owner of a forest/shared budgets. Runner rejects raw task roots. Add validates atomically and returns direct child IDs. |
| `Stop`, `CapacityAvailable` | Return at request acceptance, not executor termination. Repeated terminal Stop is unrecorded before Closed. |
| `View`, `Snapshot` | Serialized live reads; frozen final reads after Closed. Snapshot discovers explicit parent/ordinal ownership. |
| `Events` | Nonconsuming cursor feed. Explicit ErrGap with recovery cursor; frozen Head=Final after Closed; ErrClosed is EOF beyond Final. |
| `Output`, `Inject` | Optional leaf capabilities; physical calls pinned through actual return. Not-started, unsupported, terminal, released and closed are distinct errors. |
| `Batch.ID`, `Done`, `Wait` | Cached aggregate; Failed/Cancelled Wait outcomes have nil wait error. Cancelling Wait does not Stop work. |
| `Release` | Terminal roots only; gives up retained handles without waiting for physical pins/disposal. Keeps root tombstone and cached Wait. |
| `Close` | Latches HostClosing once, drains confirmed termination, then waits for logical disposal results within caller bound. Never synthesizes termination. |

Starting, Running and Cancelling leaves hold admission units. Stop acknowledgement,
control failure/timeout, handle pins and disposal do not release them. A report
confirms execution termination. First accepted cancellation cause wins; batch
reducers do not inherit child causes. Each live batch has a live direct child;
no terminal batch has a live descendant. Empty batches settle immediately.

Root completion selects exactly one notice. Descendants follow NotifyEach/
NotifyAll suppression, with sole-child elision per level; Wait is not another
notification. The public feed contains already-selected notices, not a request
for consumers to reapply policy.

## Rush detached terminal output cache

The Rush integration captures terminal output before a leaf reports completion and before its handle can be disposed. This cache is App-scoped and stores only copied bytes plus task/root, cursor/truncation, and finish metadata; it does not persist output or retain execution handles. Generic leaves cache the leaf `ToolResponse.Content`; shell/argv leaves cache the process merged byte stream; agent leaves cache the terminal `jobbatch.Result` summary, which is the same bytes the live `ReadOutput` returns at completion.

Each entry expires at `finished_at + 10m` (the exact boundary is expired). It retains the newest 1 MiB of task output. `oldest_cursor` is the absolute byte offset of that suffix and `next_cursor` is the absolute end offset, so callers continue by passing the returned cursor. Pages are capped at 16 KiB; `truncated` reports that earlier bytes are unavailable. The App cache is capped at 32 MiB and evicts the entry with the oldest finish time under pressure. A 1,024-entry metadata bound also limits empty outputs. Expiry is lazy on cache access; there is no expiry goroutine. Cursor semantics are per family: generic, agent and shell clamp over-end cursors to the retained end, while argv restarts from offset 0 when a cursor exceeds MaxInt64 or the retained end.

`batch_output` first uses live Runner output and falls back only when the Runner reports `ErrReleased`; successful live output is never replaced by cache data. It returns `output_expired` when no cached entry remains and `output_truncated` when the requested data starts before the retained suffix. Capture is best-effort, so pressure eviction or process exit can end availability before ten minutes. `internal/session/jobbatch` remains independent of this Rush-owned policy.

### Web batch view and controls

The WebUI's Batches view renders the session's structured `session_batch_work` snapshot as an ordered tree of roots and nodes, including state, outcome summaries/references, held questions, and notice selection/delivery state (including delayed or suppressed notices). It refreshes from the server on session load/reconnect or explicit status refresh; the browser store is in-memory only, not local persistence. Incomplete snapshots merge conservatively so they do not erase previously seen work. The server refuses controls outside the owner runtime's supported roots; refusal is not success. Stop expresses cancellation intent, not confirmed termination. Add works only for roots owned by this process's CLI runtime: `App.BatchAdd` refuses model-created roots with the owner-process-only error, surfaced verbatim as a refusal in the UI. A live output stream is not exposed to the server: only retained outcome summary/reference is available. Drain is nonblocking, but currently refused because no public session-scoped drain API exists; the drain button never blocks other UI, and its refusal must not be treated as accepted or completed.

An accepted answer is reported separately from the question. This needs the exact-question option (`app.WithBatchExactQuestions`), which `rush web` sets: a question of a sub-agent of a chat session is stored, its step frees its execution slot, and the Batches view has an answer form. The chat model can answer it too; the first stored answer wins. A restart ends the step as interrupted. With the option, a snapshot question carries `answer` = `{state, delivered, detail?}`, read the same way as `GET /batches/{root}/nodes/{node}/answer-exact/{ref}`: `delivered` comes only from the consumption receipt. Answered questions of roots that already ended arrive in the top-level `answers` list (searched in the 8 latest answered roots of each session). The view tells apart "Saved, waiting to be delivered", "Resumed" and "Saved, cannot be delivered" (with the server's `detail` when it gives one), and reports a refused answer on the node. Consumption is not pushed to the owner session, so while an answer waits the open Batches view re-reads status every 2 seconds.

## Journal and replay limits

JSONL is a header, public records, and footer. The header hashes the decoded
scenario re-encoded with `encoding/json`, not the original file bytes. Submit/
Add record refs bind unique scenario actions. Records omit payloads, argv,
injected messages, output, raw errors, Result Summary and Details.

The footer separates capture (`complete`, `gap`, `write_error`) from outcome
(`closed`, `unfinished`). `final_cursor` and `final_sequence` are producer
boundaries; `last_cursor` is writer progress. Each root has its own
`settled_sequence`, which can precede the final sequence because of stateless
tails. One final `closed` record follows Final's event/commands/notices and is
last. Done publication follows transition-record publication.

Replay checks framing/digest/cursors, diagnostic inputs and request counts,
rebuilds accepted events, and compares commands/notices/Final and root
states/counts/settled sequences. It never fills missing history from snapshots.
An announced gap/write error is not a complete replay. An intact unfinished
prefix exits 3. A complete closed capture from an exit-3 invocation replays its
recorded outcome normally. Physical Stop/Dispose counters, cleanup results,
held-call return labels and output expectations are not recoverable from feed
metadata. An explicit exit-code oracle can still yield a replay mismatch.

## Historical verification limits

Current release verification is a CI gate for the standalone engine/lab project; it is maintainer/development policy, not a restriction on ordinary product CLI usage. No builds, tests, vet, lint, typecheck, generators, probes, or executable checks were run for this documentation change. See [jobbatch-acceptance.md](jobbatch-acceptance.md) for required CI evidence.

Observed native execution is Windows. Process tests exercise real isolated
process trees, but standalone external CLI run/replay, Unix runtime behavior,
and Rush integration are not verified by these runs. Cross-vet was not rerun
and no auditable prior command/result is attached here; it is unobserved, not a
substitute for Unix behavior. Scoped race/lint results do not certify the whole
repository. See the acceptance ledger for exact command provenance, partial
matrix rows, five restored production mutants and capture-gap exclusions.
