# Served question path: REST, web, SDK (#568, for #494 / #559 / #560)

Read-only investigation of head `6c5af2e1e`. No test or build was run. **[F]** = read in the code,
**[I]** = inferred from the code, **[U]** = not verified.
"Park": the child's turn ends and its slot is released until the answer. P = park published,
Y = turn has exited and the park is acknowledged, A1 = answer accepted, C = answer consumed.
Paths: `AB` = `internal/app/appbatch`, `API` = `internal/serve/server/rest/apibatch`,
`A` = `internal/agent`, `SB` = `internal/session/batch`.

## Headline

1. None of the three is "switch it on". [F] `rush serve` sets no question option at all
   (`serveAppOptions`, `internal/serve/cmd/admin/serverctl/serve/serve.go:46`), nor does web
   (`internal/serve/cmd/cli/root.go:340`) or the SDK (`sdk/client.go:216`, `sdk/library_mode.go:317`).
   `WithBatchExactQuestions` is set only by the browser-test fixture.
2. [F] REST users **can already answer** a child's question while the server runs: a live hold plus
   `POST .../answer`. Park adds exact addressing, a delivery receipt and a freed slot. It does not
   by itself add survival of a restart.
3. Attaching the park profile as written today would **break** that working path (G3).

## Step table

"Sub" = works only with a test substitute. "Now" = production today (live hold), where different.

| # | Step | REST | Web | SDK |
|---|---|---|---|---|
| 1 | Submit | works (`API/service.go:309`) | works: the model's tool calls (`A/batch_install_ingress.go:271`) | works: `Run`, no submit API |
| 2 | Child may ask | works if `ask_question` is granted; the read-only task agent lacks it (`internal/config/model/config.go:527`) | same | same |
| 3 | Question row stored | missing: no `ParkResume`, so no `Ask` | missing | missing; in-memory SDK has no batch runtime (`internal/app/app.go`, `dataDir != ""`) |
| 4 | Park P, Y | sub | sub | sub |
| 5 | Listed | sub (route off, `API/service.go:802`) | sub (`ws/wswork/batch_answer.go:145`); refresh push [U] | sub; the host has no way to learn the root id from `RunResult` |
| 6 | Answer stored | sub | sub (`batch_answer.go:199`) | sub (`sdk/client.go:613`) |
| 7 | Parked step continues | **missing** (`AB/local_questions.go:316` only stores) | missing for the form; model `inject_agent` with exact fields drives: sub | **missing** |
| 8 | Resumed child gets the answer | sub (fake executor) | sub | sub |
| 9 | Client sees delivered/Resumed | receipt read exists; sub | label exists (`questionPhaseLabel.ts`); sub | missing: no `Delivered`, no status, no `ResumeBatch` (decision 11) |

Now: REST steps 3-8 work as live hold plus text answer and `Runner.Inject`
(`TestAPIBatchQuestion_AnswerContinuesExistingIncarnation`).

## Gaps, ranked

**G1. The answer never drives the parked leaf.** [F] `AB/local_questions.go:316` calls only the store.
The installed exact sink already accepts and drives (`A/runtime/batch/batchlife/held_question.go:718`,
drive at `:810`), with the host id and Stop preflight that the App method omits. Route the App method
through that sink.

**G2. An answer arriving between P and Y is stuck for ever.** [F] the drive returns "pending" until Y
(`.../batchexec/childagent/answer_drive.go:194`); the repair hook `YCallbackParkPort` has no
production caller, only tests wire it. [I] nothing else issues C. Affects REST and model answers.

**G3. Attaching the profile per App breaks today's answering.**
- Text route: `AnswerBatchHeldQuestion` refuses a durable question (`A/coordinator_agent_control.go:724`);
  `answerHeld` does not map that error, so **500** [F]. `rush api batch answer` uses this route.
  Decision 16 ("keeps working") needs new code.
- With the exact sink installed, **every** child-only delivery is refused, live holds included
  (`coordinator_agent_control.go:747`, `:379-390`) [F]. The question notice and await hints still tell
  the model to use child-only `inject_agent` (`childagent/question.go:96`, `held_question.go:289`).
- Ask at depth other than 1: `A/batch_exec_agent.go:295`; the tool returns a Go error
  (`childagent/question.go`, last branch), so [I] the child's turn fails instead of waiting.
- Ask beside other tool calls, or with live descendants: refused with a retry message. Allowed now.
- Durable-question guards start to bite (resume of a child, await, inspect, turn finalization:
  "An owned question is awaiting an answer", `.../batchcore/finalize/wait_loop.go:216`).

**G4. Question rows are never closed except by consumption.** [F] restart recovery
(`SB/sessionbatch/batch_reaction.go:645-760`) updates nodes only; `StopQuestionTx` has one caller,
the handed-off path (`SB/portable/control.go:194`). After restart (and [I] live stop or timeout):
the row stays `waiting_for_answer`, is listed as actionable, answering gives **503**
(`ErrBatchControlTerminal` unmapped, `API/questions.go` `answerExactFailure`), owner guards stay on,
retention keeps the root (`internal/store/db/sql/batch_recovery.sql:83`), and it counts to the
64-open-questions cap.

**G5. Nothing expires a question in a live process.** [F] no producer of `EventQuestionExpired`;
deadline reconciliation runs only in the resume gate. After the 24 h TTL the answer is refused and
[I] the node stays parked until stopped. It holds one of the token's live-root slots.

**G6. Listed before answerable.** [F] the row is written inside the ask; the park image and registry
entry appear only at P, after the turn. A fast client gets a 409 (stale) or "not ready".
[I] a client must retry; the list should show only answerable questions.

**G7. Error mapping.** Exact-sink errors (not ready, stale address, stop pending) and control-state
errors are unmapped: REST 503, web "unknown", SDK "store unavailable".

**G8. Web extras.** The App option; hints of G3 (the chat model is an answerer here); snapshot push
on park/consume [U].

**G9. SDK extras.** No option or field; no root discovery; no status or resume method. [F] a call with
`RunWithCredentials` can never continue (`batchinst/continuation_authority.go:88`): the answer is
saved and the step fails. In-memory clients have no batch runtime.

**G10.** [I, low] CLI-provider bridge delegations store the registry id as toolset fingerprint
(`A/batch_install_bridge.go:62`), the bug `6c5af2e1e` fixed for batch leaves; continuation would refuse.

## Restart with an open question (served root)

1. [F] No admission stamp, so `RecoverPortableRootTx` (`SB/resume/handoff.go:157-164`) returns false.
   The next process interrupts the root (`host_lost`); the service session is never woken.
2. [F] The question row stays open (G4).
3. **Nobody can resume it.** A stamp accepts only a human principal at `invoking_process`
   (`internal/session/jobbatch/types.go:320`); attach also requires the local OS operator
   (`AB/local_driver.go`, `reconstructLocalResumeScope`). Decision 17's token identity (the hidden
   service session, stable across restarts) cannot be expressed. The only driver is
   `ResumeLocalRoot`, reached by a fixture-only command whose production capabilities refuse.
4. [F] `Runner.Handoff` and `CommitHandoff` have no production caller, so a graceful stop hands
   nothing off either. [I] shutdown cancels parked leaves or ends forced.
5. Survival needs: a stamp vocabulary for a served session principal, a rebind proof for it, a driver
   (on answer or at startup) in the server, and G4. That is a separate feature.

## Behaviour changes for existing served users (profile attached per App)

| Case | Change |
|---|---|
| Depth above 1 | held and answerable -> child fails |
| Text answer route | 202 -> 500 |
| `inject_agent` child-only | delivers -> refused, parked and live holds alike |
| Held questions in progress at upgrade | live holds are in memory; the restart interrupts them, as today. No data migration |
| Unattended batches (`rush batch run`) | unchanged: no-route check comes first (`batch_exec_agent.go:291`), and it is another App |
| Slot use | execution slot freed at Y; token root and leaf budget still held |

**Avoid them:** park only when the leaf's owner is an API service session (the test already used by
`apiServiceOwner`, `AB/timeout_wake.go:37`), and refuse child-only delivery only for a question that
has a durable row (`RouteRevision > 0`). Those sessions run no model turns, so hints and owner guards
do not matter. Nested and chat delegations keep the live hold. This replaces the "typed refusal" for
depth above 1 on served roots; nested owners never reach that check.

## One design or three

One core: install the profile, one App "accept and drive" method (decision 9), the Y repair, closing
of rows. REST is the smallest client of it. Web adds model-facing changes. SDK differs: explicit scope
(decision 10), its own App, no switch, per-call credentials, root discovery, status. It is not a flag flip.

## Recommended cut

**Cut 1: REST batch intake, same server process.** Roots from `POST /batches` and `/tasks` only.
A restart ends the batch honestly (interrupted, question closed). Web and SDK stay as they are.
Smaller alternative: ship nothing and document the existing text answer; it has no receipt and no
exact addressing. There is no useful half of park between these.

| Lane | Owns | Does | Needs |
|---|---|---|---|
| L1 core | `AB/install.go`, `AB/local_questions.go`, `internal/app/{app,app_bridge}.go`, `A/{batch_exec_agent,batch_install_adapters,coordinator_agent_control}.go`, new `batchlife` file | option, owner gate, drive via sink (G1), Y repair (G2), live-hold delivery kept (G3) | - |
| L2 closing | `SB/resume/{route,store}.go`, `SB/sessionbatch/{batch_reaction,batch_commit}.go` | close rows on interrupt, stop, timeout; expiry producer (G4, G5) | - ; parallel with L1 |
| L3 REST | `API/{handlers,service,questions}.go`, `docs/api/{batches.md,openapi.json}`, goldens | legacy text answer resolves the single waiting question and takes the exact path, `Deprecation` header; list only answerable; error mapping (G3, G6, G7) | L1 signatures |
| L4 enable | `serve.go` `serveAppOptions`, `API/questions.go` comments, docs | set the option | L1-L3 green |

Room: `internal/app`, `AB`, `SB/resume` are at 10 sources, so no new files there; `batchlife` has one
slot, `SB/sessionbatch` is at its file ratchet (49). `batch_reaction.go` is at 880 lines and
`coordinator_agent_control.go` at 877: compact in the same lane. L2 may add an expiry call in the server's
maintenance path (`AB/maintenance.go`); that file is free of the other lanes.

Later, separately: W (web), S (SDK), R (restart survival).

## First end-to-end test (write first, expect red)

`TestAPIBatchParkedQuestion_AnswerResumesAndReportsDelivered`, appended to
`internal/serve/server/server/api_batch_question_test.go` (715 lines). Runs in GitHub CI.

Setup (all existing helpers; no machine state, no network beyond `httptest`):
`newBatchFixtureWith(t, countingProvider(questionProvider()), nil, appPkg.WithBatchExactQuestions(),
appPkg.WithBatchParkResume())` (the second option is new in L1), `grantChildQuestionTools`, a token
with `read`, `run`. Not parallel (`t.Setenv`). Register a cleanup that POSTs stop on the root, so a
failure cannot leave a parked leaf blocking shutdown. All waits are ticker+deadline, 40 s each, no sleeps.

1. `POST /tasks {"prompt":"ask me something"}` -> root.
2. Poll `GET /batches/{root}/questions` until one item: `actionable`, `waiting_for_answer`. This
   proves the park path (a live hold writes no row).
3. `POST .../nodes/{node}/answer-exact?wait=30` with the item's `token`, `sequence`,
   `route_revision`, text `8080`. Until L3 lands the client retries on 409; after L3 it must not.
4. Require 200, `delivered: true`, `consumed_revision > 0`.
5. `waitBatchDone`: `completed`; same `child_session_id`; output `child finished: 8080`.
6. `GET .../answer-exact/{ref}` -> `delivered`; questions show phase `consumed`.
7. The provider saw exactly 2 child requests; the second holds one tool result `8080` for `call-ask`.
8. Same answer again -> 200 `replayed`; different text -> 409.

Fails if (one production line each): the option does not set `ParkResume.Enable` (step 2); the App
method calls only the store (step 4); the resumed leaf starts fresh instead of from the registry
(step 7). It does **not** cover G2 deterministically: L1 needs a second test in `A` with a real Runner
that accepts before Y and delivers Y **without** wiring the callback itself. Expect further defects
here: the real agent leaf family has never resumed a parked child in any test.

## What existing tests prove

| Real step | Test |
|---|---|
| REST live hold: ask, list, text answer, same child continues (fake provider, tool granted) | `TestAPIBatchQuestion_AnswerContinuesExistingIncarnation`, `TestAPIClientWaitStopsOnAHeldQuestionAndAnswerResumes` |
| Routes absent by default | `TestAPIBatchExactQuestionsDormantByDefault`, `TestWiredRoutesExactQuestionsFlag` |

| Uses a substitute | Substituted part |
|---|---|
| `TestAPIBatchExactQuestionsRoute`, `TestAPIBatchAnswerExact*` | question seeded with `BatchPublishQuestion`; consumption written by the test |
| `web/tests/real-backend/question.spec.ts` | `/fixture/seed-question`; no park, no resume |
| `sdk/sdk_credentials_strict_test.go`, `sdk_batch_cutover_test.go`, `close_admission_test.go` | seeded question |
| `TestBatchParkResumeAttachedEndToEndRealRevision` | real Runner and accept; fake executor family, park-image stand-in, test-wired Y callback |
| `TestBatchParkResumeAttached*` (other) | recorder park port, fake turn factory |
| `TestParkResumeInstallComposition` | composition only |
| `AB/local_drive_test.go`, `local_driver_attach_test.go` | seeded parked root, fixture executor |

## Decisions (2026-12-22, delegated by the operator)

1. First release: batches from the REST batch intake, answered while the same server process runs.
2. A server restart ends such a batch as interrupted and closes its question. Served resume is a later task.
3. Only leaves owned by an API service session park. Chat and nested delegations keep the live hold.
4. The old text-only answer route finds the node's single waiting question, answers it exactly and is
   marked deprecated.
5. An unanswered question fails its step after 24 hours.
6. SDK calls with their own credentials do not park; they keep the live hold.
