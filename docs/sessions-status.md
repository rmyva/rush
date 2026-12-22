# rush sessions status

`rush sessions status <id> [--json]` is the single machine-callable snapshot
for the question "what is this session doing right now": is its process still
alive, what phase is it in, how long since real activity, are there live
children, and is the associated batch work terminal.

It is strictly **read-only**: it acquires no lock, writes no database row,
and prunes nothing. One invocation reads the session row (including the
recorded `ended_reason`), the session lock fact (a real OS liveness probe of
the recorded holder PID), run-driver markers plus host lock probes, live
batch roots through the shared batch live reader (the same read
`sessions why` and `sessions jobs` use), open wake schedules, messages and
tool calls, call-tree activity across sub-agent descendants, pending
child-question notices, and the sub-session tree.

## Honesty rule

Any state the evidence could not establish is reported as the literal value
`"unknown"` — never a guess. `sources` names the snapshots that actually
contributed evidence; `notes` explains every read that failed or degraded.

## Phase vocabulary

| Phase           | Meaning                                                                   |
| --------------- | ------------------------------------------------------------------------- |
| `turn`          | The session lock is held by a live holder (a turn is running).            |
| `between_turns` | No live lock or delegation, but durable work (driver, jobs, schedules).   |
| `waiting`       | A live sub-agent delegation is keeping the session open.                  |
| `idle`          | Nothing is known to be happening and no end is recorded.                  |
| `finished`      | The session row records an `ended_reason` and nothing is live.            |
| `paused`        | The session row records `ended_reason` `peak_hours` (a provider peak-hours pause) and nothing is live. |
| `crashed`       | A real dead-PID or dead-host probe result — never inferred.               |
| `unknown`       | The shared activity read failed; see `notes`.                             |

A session with held work (a live delegation or batch root) whose `rush run`
driver marker names a provably dead host keeps its live phase, but `sessions
list` renders it as `delegating (driver dead)` or `running (driver dead)` and
the verdict description says that nothing runs the work until the session is
continued (`rush run --role <role> --session <id>`). Without that note a dead
driver is indistinguishable from a quiet live one.

`crashed` is deliberately part of this command's vocabulary beyond the
base five phases (`turn`, `between_turns`, `waiting`, `idle`,
`finished`): it is only ever set from a real dead-PID or dead-host
probe, so a script can assert on it without re-deriving a crash from
absence of evidence.

`paused` is issued only for an `ended_reason` of `peak_hours`; it renders
textually as "paused: provider peak hours". No resume time is derivable
from the session facts (an open wake marker would have kept the session
live in `between_turns`, not `ended`), so none is printed.

## JSON reference (`--json`)

| Field                        | Type                | Meaning                                                                     |
| ---------------------------- | ------------------- | --------------------------------------------------------------------------- |
| `session_id`                 | string              | The resolved session id.                                                    |
| `phase`                      | string              | The phase vocabulary above.                                                 |
| `process.alive`              | bool \| `"unknown"` | `true`/`false` only from a real probe result; otherwise the string.         |
| `process.driver_pid`         | int \| null         | The run-driver marker's PID; null when no marker is recorded.                    |
| `process.evidence`           | string              | The actual probe behind the verdict, in plain English.                      |
| `last_tool`                  | object \| null      | Newest tool call: `name`, `age_seconds`, and `step_canceled` (true, omitted otherwise) when the call's step ended `canceled`: the call never ran. Null when none ever / read failed. |
| `model_step`                 | object \| null      | The newest unfinished assistant message's step: `state` is `waiting` (no output yet), `reasoning`, `writing`, `tool_input` (arguments still streaming), `interrupted` (unfinished record; process confirmed dead), or `unknown` (liveness unavailable; current work not claimed); `tool` (name for `tool_input` only), `seconds` (age from active reasoning start when stamped), `reasoning_chars`, `text_chars`. Null when the newest assistant message is finished or none exists. A long `reasoning` step is the model working, not a stall behind `last_tool`. |
| `seconds_since_activity`     | int \| null         | Freshest of call-tree activity and lock heartbeat; null without evidence.   |
| `children.live`              | int                 | Live delegation rows in the tree.                                           |
| `children.total`             | int \| null         | Distinct descendant sessions ever; null when the walk failed.               |
| `children.held_questions`    | int \| null         | Pending child-question notices; null when the notice read failed.           |
| `batch.terminal`             | bool \| `"unknown"` | An incomplete batch read is the string, never proof of completion.          |
| `batch.roots[]`              | array               | `root_id`, `state` (cancelling/disappeared included), `held`.               |
| `exit_reason`                | string              | The recorded `ended_reason`, rendered verbatim; the text output adds a human label for known reasons ("paused: provider peak hours" for `peak_hours`); unknown reasons are never turned into `done`. Omitted when none. |
| `sources`                    | array               | Snapshots that contributed evidence, fixed order.                           |
| `notes`                      | array               | Degraded/failed reads; omitted when none.                                   |

## Delegation activity

When the classifier's verdict is `delegating` and the parent holds a batch
root, all three surfaces add one worker-activity summary: what the workers
last recorded, how recently, and whether the evidence is complete.

| Word      | What it means                                                                 |
| --------- | ----------------------------------------------------------------------------- |
| `waiting` | A known wait is named: a question, cancellation, scheduled wake or an outstanding tool (`command awaiting result`). A named wait is never turned into a stall. |
| `unknown` | The evidence cannot support a verdict: membership is incomplete, a linked child is missing, the time baseline is missing, or liveness is unavailable. The reason names the missing fact. It is never "hung". |
| `stalled?`| Every live worker has had no recorded activity for the named 15m window **since its task was assigned**, every worker's own process is confirmed alive, and no wait or fresh process pulse explains the silence. With complete evidence and no message rows at all, a known assignment at or beyond 15m and an alive child still support this word. The question mark is deliberate: a display word, not a verdict. A missing assignment or capped message baseline is `unknown`, never `stalled?`. |
| `reading` | Recent activity, and the last 60m holds only read-type calls: reads above zero and write, command, delegation and other all exactly zero. Existing calls are described, not productivity. |
| `slow`    | Recent activity plus a confirmed model step at or beyond one 30s watchdog tick, or the named worker's latest completed result-to-call gap of at least 30s. A display threshold, never a timeout. |
| `active`  | Recent worker evidence, named by the newest tool and its age or the recorded step when newer. |

Thresholds are named constants: 15m recent-activity window, 30s display tick,
30m gap window, 60m call-count window and 10m message-count window. Nothing
here kills, retries, or ends a watch.

### Evidence

- Workers are the distinct bound children of nonterminal tasks in
  nonterminal roots, including nested owners. A settled task inside a still
  live root is followed for nested work but is not counted as a live worker.
- The named worker is the live worker with the newest recorded assistant or
  tool row (parent pulses, user injections and notices are not evidence).
  Times come from `max(created_at, updated_at)`. The silence baseline starts at
  the task node's existing `created_at` (assignment); messages older than that
  are not post-assignment progress. A fresh child lock mtime pulse on a
  confirmed-alive worker (read nonblocking and passed to the reducer
  separately) defeats a stale-message stall.
- Message counts are new rows of every role in the 10m and 60m windows.
- Tool counts are distinct issued assistant calls in the hour, by exact name
  bucket (read, write, command, delegation, other). Attempted calls count;
  error results still count. Unlisted names are `other`.
- A finished assistant step whose issued call has no later result row is an
  outstanding-tool wait (`command awaiting result`), not evidence of model
  work; canceled calls are never outstanding.
- Gaps pair the last result of one step's parallel calls with the first
  issued call of the next step. Both endpoints must be inside 30m, the
  interval must contain only that step's tool results (call ids can repeat
  across steps), canceled steps are excluded, and an unfinished or
  unstamped interval is unknown rather than zero.

### Caps and unknown

The reader is bounded before aggregation: depth 16, 256 batch rows, 64
hierarchy rows, 64 workers, 512 message rows per worker, 4,096 message rows
overall, a shared 4,500-row rollup budget and 4 MiB of projected part bytes.
These are cost limits. Hitting one marks the affected field unknown: null in
JSON, `unknown` in text, never an exact zero and never "reading only". When
membership is incomplete, `live`, the message counts, the call mix and the gap
fields are all unknown/null; a complete read with no assigned workers reports
state `unknown` and an exact `live` of 0.

`alive` is `true` or `false` only from a separately sourced, nonblocking probe
of that child session's own lock. An absent, released or unreadable lock means
`alive: "unknown"`; a live batch host does not prove its child is in a turn.

### Stamps

New rows stamp `issued_at` when a tool call is delivered and `result_at` when
its result is stored. `last_tool.basis` is `issued` for a stamped call and
`recorded` for a legacy row's message time. Gaps between two steps need both
stamps; without them the gap is unknown, never derived from message spacing.
No backfill is performed.

### Surfaces

`rush sessions status` prints `<label>: <reason>` — `waiting` for the
waiting, active, reading and slow words, while `stalled?` and `unknown` name
themselves — plus one worker line and one descendants line; the same object is
additive `delegation_activity` in `--json`. `rush sessions list` appends ` · <word> <age>` to the existing
STATUS column without changing its meaning. `rush sessions watch` prints the
reason to stderr on attach and only when (state, worker, wait kind) changes,
refreshing at most once per 30s tick.

## What this does NOT prove

- A recorded `ended_reason` is a database fact, **not** proof that a process
  physically exited: `process.alive` stays `"unknown"` when that is the only
  end evidence.
- An absent or released session lock does not mean the process exited; it
  means there is nothing to probe.

## Ended reason rendering

- `peak_hours` renders as the `paused` phase and the label
  "paused: provider peak hours" — a pause, never a completion.
- The known vocabulary (`end_turn`, `stop`, `tool_use`, `max_tokens`,
  `max_cost`, `canceled`, `error`, `unknown`, `queued`, `awaiting_answer`,
  `stalled`, `timeout`, `done`, `batch_fault`, `incomplete_stream`) renders as `done` (the
  historical whole-column behavior).
- Any other reason — one a newer rush wrote that this binary does not
  know — renders verbatim, never as `done`.
- A live status with a recorded `ended_reason` is annotated
  "(exit <reason>)" in `sessions list` and `sessions why` instead of
  hiding the recorded end.

## Examples

```sh
# Human summary
rush sessions status pr-42

# Machine snapshot for an orchestrator script
rush sessions status pr-42 --json | jq '.phase, .process.alive, .batch.terminal'

# Assert nothing is pending before a retry
rush sessions status 8a3f0c --json | jq 'select(.batch.terminal == true)'
```
