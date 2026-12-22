# Web question path: a person answers on the `rush web` page (#559, step 1)

Read-only investigation of `6bbcdfee9`. No test or build was run. **[F]** = read in the code,
**[I]** = inferred, **[U]** = not checked.
Paths: `A` = `internal/agent`, `AB` = `internal/app/appbatch`, `WS` = `internal/serve/server/ws/wswork`,
`BL` = `A/runtime/batch/batchlife`, `CA` = `A/coordinator_agent_control.go`.

## Recommendation

Add the two options to the `rush web` App with its own park profile: park only asks of a
top-level chat session's sub-agents, keep the chat model able to answer, first answer wins.
It is not a flag flip: with `ServedParkResume` nothing would park, with `LocalParkResume` chat
sessions would never be woken, and the defects in §7 would break what works today.
**Implemented (step 2)**; §7 and §9 below are corrected to what the code showed.

## 1. Today

- [F] No model tool `batch_answer` exists. It is the WebSocket command of the page
  (`hub/scope.go:60`). The chat model answers with `inject_agent`.
- [F] Who can ask: a sub-agent holding `ask_question`, i.e. a worker sub-agent or a role that
  grants it (`A/runtime/exec/toolset/callconfig.go:178-186`). An `agent` call is itself a batch root.
- [F] The ask is a live hold: the child's tool call blocks and keeps its slot
  (`A/batch_exec_agent.go:297-333`). No question row is written.
- [F/I] Who is told: a `child_question` notice to the owner session and a wake of its model. The
  person sees at most the question text on the node in the Batches tab, with no answer form.
- [F] Who answers: the chat model, child-only `inject_agent`. A person only through the chat.
- [F/I] How long: until the step's context ends (its own timeout, Stop, process exit). No 24 h cap.
- WebSocket-started batches: [F] none. `batch_add` only appends typed items to an existing root.
  [I] For a model-started root they get no question route (`AB/cli.go:416`), so they cannot ask.

## 2. The chat model once questions are parked

- [F] It still gets a turn: the veto on owner turns covers only API service sessions (`AB/install.go:295`).
- [F] It **loses the ability to answer** unless fixed. Child-only `inject_agent` is refused for a
  stored question (`CA:376`). The exact address needs `root_id` and `route_revision`, which
  `inspect_agent` returns only when `ExactOnly` is true (`CA:226`), and it is false whenever some
  asks keep the live hold (`BL/facts_glue.go:100`). Fix: return them for any question with a row.
- [F] The notice and the await hint still say "child-only" (`childagent/question.go:98`,
  `BL/held_question.go:289`).
- [F] Person and model can race. Both are recorded as the same actor (the owner session). The first
  stored answer wins; a different second text is a conflict, the same text is a replay. [I] The model
  usually wins: it is woken at once. The page then shows "Resumed" without saying who answered.
- [F] The exact accept already disarms the question's notice, matched by its full header including
  the sequence (`sessionbatch/batch_pull.go`, `batchDisarmExactQuestionMarker`), so an answered
  question stops being reported and a newer one of the same child stays.
- [F] The model reads the question before the step is parked: an exact answer in that gap is
  refused as not parked yet, and the refusal says to call again.
- [F] While a question is open the chat session cannot `await_tasks` or resume that child.

## 3. Park profile

| Profile | Who parks | Assignee | Owner turns | Answer drives the step | In web |
|---|---|---|---|---|---|
| `ServedParkResume` | API service sessions | owner session | off for them | yes | parks nothing |
| `LocalParkResume` | every owner; nested asks refused | local OS user | off for all | no, store only | page cannot read the row, chat never woken |
| new `WebParkResume` | owners with no parent session | owner session | on | yes | works |

- [F] `ServiceOwnersOnly` today means three things: who parks (`AB/install.go:663`), "drive the
  answer" (`AB/install.go:756`) and "list as answerable only when parked" (`AB/cli.go:204`). Split
  it: an owner filter plus "served answers". Copying `true` or `false` is wrong either way.
- [F] Nested owners must keep the live hold: the page sends the open session's id, and the handler
  denies a root owned by a child session (`WS/batch_answer.go:325`).
- Unchanged: `rush run`, `rush batch run`/`resume`, `rush serve`, the SDK (none reads the new
  profile), nested asks (live hold, child-only `inject_agent`), unattended batches (no route).
- New for web sub-agents [F]: the ask must be alone in its step; it is refused while the child has
  running descendants; the asking child frees its slot.

## 4. Continuing after the answer

1. [F] Page: `batch_answer` -> `App.BatchOwnerAnswerExact` -> exact sink: store the answer (A1),
   drive the parked leaf. An answer before the turn has exited is driven by `DriveOnAck`.
2. [I] The runner restarts the same child from the in-memory resume registry; the resumed start
   consumes the answer (C) as the tool result. No chat-model turn is needed.
3. [F] Completion notice wakes the chat model. No push reports consumption; the page polls while an
   answer waits (`web/src/ui/livework/BatchTree.tsx:432`).

## 5. Stop, crash, restart

- [F] The resume registry is memory only and model-started roots carry no admission stamp. Restart
  does not resume: recovery interrupts the root; maintenance closes its questions.
- [I] The page (new token, log in again): the root is gone from live roots and shows as interrupted;
  an open question disappears; an accepted unused answer reads "saved, not delivered: the batch
  cannot be resumed". [U] That graceful web shutdown with a parked leaf is not "forced".
- [F] A live process fails the step after 24 h (`AB/maintenance.go:175`,
  `resume/store.go:404`). [I] A step `timeout` set by the model keeps running while parked and
  closes the question earlier; only REST intake pauses it.
- [I] A second `rush web` on the same data dir would show the question but cannot drive it.

## 6. Security

- [F] `rush web` has one per-process token and no scopes: any connected client can do everything,
  including shell, so also answer. Browser origins are limited to loopback. No read-only or pinned
  connection exists here. Nothing new is exposed.
- [F] `rush serve` WebSocket is unchanged: `batch_answer` needs `run`, pins apply. [I, existing, not
  this task] an unpinned `run` token can name another token's service session there.
- [I] The chat model may answer a question the child meant for a person (decision 1).

## 7. What breaks when switched on

Serve's three: [F] lost read routes (web mounts no REST: `server/serve.go:136`), unstopped API batch
service (web starts none) and refused tokens (no scoped tokens) have no web equivalent. These do:

| # | Break | Evidence | Fix |
|---|---|---|---|
| B1 | Answer saved, step never runs | [F] driving was tied to `ServiceOwnersOnly` | `Owners` in the profile |
| B3 | Chat model cannot answer | §2 [F] | exact fields, notice, refusal texts |
| B5 | Listed before answerable: an early click says "conflict" | [F] `BatchOwnerQuestions` has no filter | `BatchQuestionAnswerable` in `WS` |
| B6 | No push when the step parks; the form may stay absent until Refresh | [I] push marks only the session with a new message | poll while a sub-agent step is live |
| B7 | The form is only in the Batches tab | [F] `LiveWorkPanel.tsx` | count on the tab |
| B8 | A refused continuation reads "saved, not delivered" with no reason | [F] detail only for `interrupted` | detail for every ended step |

Two earlier entries were wrong.
- B2 (CLI-provider continuation). [F] The CLI bridge advertises only `bash`, `view`, `write`,
  `glob`, `grep`, `todos` and external MCP tools, and exists only inside a batch leaf. So a
  CLI-provider chat model has no rush `agent` tool and a CLI-provider sub-agent has no
  `ask_question`: **with CLI providers no question can arise**. The bridge did store the registry id
  as the toolset fingerprint; it is fixed, with no user-visible effect.
- B4 (stale "question waiting"): see §2; nothing to change.

## Decisions

Decided on 2026-12-22: the recommendation of every item below (1A, 2A, 3A, 4A, 5A, no author
label, no setting).

1. **Who may answer?** A: person and chat model, first wins, and the notice tells the model "answer
   only if the conversation already settles it, else tell the person and stop". B: person only.
   C: as now, the model answers on its own. Recommend A: smallest, keeps today's ability. B needs a
   separate assignee and owner-turn rules that model-started roots cannot express today.
2. **Which asks park?** A: sub-agents of a chat session only. B: all depths. Recommend A (B shows
   forms that answer "denied").
3. **Restart.** A: the batch ends as interrupted. B: survive it. Recommend A; B is a separate feature.
4. **Time limit.** A: 24 h, and a step's own timeout keeps running. B: pause step timeouts while
   waiting, as serve does. Recommend A.
5. **Noticing a question.** A: a count on the Batches tab. B: open the tab automatically. Recommend A.
6. **Show who answered?** Recommend not now.
7. **Setting to turn it off?** Recommend none, as in serve.

## Lanes (one pull request)

| Lane | Does | Owns |
|---|---|---|
| L0 test | end-to-end tests through `rush web` | `internal/serve/cmd/cli/clie2etest/web_question_*_test.go` |
| L1 enable | B1, `WebParkResume`, the two options | `AB/{install,cli}.go`, `cmd/cli/root.go` |
| L2 model | B3 | `CA`, `childagent/question.go`, `batchflow/batch_glue.go` |
| L3 page | B5-B8, decision 5 | `WS/batch_answer.go`, `web/src/{backend/batch,ui/livework}` |

## Tests and the change that breaks each

The end-to-end tests run a real `rush web` child process (reusing `TestExecuteHelperProcess`) and
talk over its WebSocket. Only the model is fake; what the browser renders is **not** proven by them.

| Test | One-line change that breaks it |
|---|---|
| `TestWebBatchQuestionAnsweredByPerson` | drop `WithBatchParkResume` (no form); `DrivenAccept` returns nil (never delivered) |
| `TestWebBatchQuestionPersonThenModel` | restore the `ExactOnly` condition on `inspect_agent`'s address |
| `TestWebBatchQuestionRestartInterrupts` | skip the root interrupt in dead-host recovery |
| `TestInspectAgentReportsStoredQuestionAddressUnderDurableOnlySink` | the same condition |
| `TestCoordinatorBridgeBindsToStampedInvocation` | store `inv.RegistryID` as the bridge's toolset |
| `TestBatchWorkSnapshotOffersOnlyParkedQuestion` | remove the answerable filter |
| `TestBatchWorkSnapshotReportsUnusedAnswer` | keep the detail for `interrupted` only |
| `batchWork.test.ts` (count, live step) | drop the `complete` check; count any task kind |
| `batch-controls.spec.ts` (live step) | do not start the live-step poll |

## Acceptance

1. In `rush web` a worker sub-agent asks; the form appears without pressing Refresh.
2. After Answer the page shows "Saved, not delivered", then "Resumed"; the same child session gets
   the text and finishes.
3. The chat model can answer the same kind of question; a late second answer overwrites nothing.
4. After a restart nothing claims the step resumed; the root reads interrupted.
5. `run`, `serve`, SDK and nested asks behave as before; their existing tests stay green.
6. CI green on the exact head; one manual pass in a browser by the operator.

Not covered: nested asks (unchanged code path, existing tests), a model-set step `timeout`, and
`options.finalization.enabled`, under which the chat turn pauses while a question is open.

## Riskiest assumption

[I] That a step started by the chat model's `agent` call can be continued in process: the frozen
checks (registry by id, toolset fingerprint, current roles, `A/disk_provider_capability.go`) were
found tested only for CLI and REST intakes. The end-to-end tests are the proof, and only for an
HTTP provider, which is the only kind a question can come from.
