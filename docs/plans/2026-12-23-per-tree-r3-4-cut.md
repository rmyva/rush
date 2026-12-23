# R3-4: нарезка «batch внутри дерева» (2026-12-23)

- Задача #643. Дополняет `2026-12-23-per-tree-r3-map.md` (R3-2, §8, реализован) и `2026-11-15-per-tree-store-plan.md` §8. Кода нет.
- Прочитано в коде на `498c738b0`. Ничего не запускалось и не собиралось. **(вывод)** — следствие, не проверенное запуском.
- Пути без префикса — от `internal/`. «Общее» — `rush_store_v1.db`, «дерево» — `trees/<hash>/tree.db`.

## 1. Что в карте R3 неверно или неполно

| Утверждение карты или пробел | Что в коде | Следствие |
|---|---|---|
| §1.3: id дочерней сессии равен id вызова инструмента | id = `<messageID>$$<toolCallID>` (`session/service/session_update.go:642`, `agent/runtime/bground/subagentrun.go:365-366`) | риска «`AddChild` молча заменит запись другого дерева» на этом пути нет |
| §2 T2 и §4: повтор того же `sequence` на записанном корне — успех | Runner не повторяет hook: первая ошибка коммита переводит его в fault (`session/jobbatch/runner_commit.go:54-139`); hook тоже не повторяет (`sessionbatch/batch_commit.go:33`) | идемпотентный повтор некому вызвать; см. решение 3 |
| пропущено: любой коммит в дерево сегодня падает, даже при выключенной финализации | `agent/batch_install_adapters.go:500-501` всегда привязывает identity к общему писателю; `sessguard/admission.go:92` требует `writer == boundDB` | блокирует часть A |
| §8.6: права финализации сравнивают только `*sql.DB` | сравнивают и указатель `*service` (`finalization_compat.go:211,379`), а `OnHandles` каждый раз даёт копию (`session_update.go:457-461`) | идентичности по id дерева мало, нужна и замена сравнения сервиса на `finalizationIdentity` |
| пропущено: кэш подготовленных batch-запросов | ключ — `*sql.DB` (`store/db/pda_batch_prepare.go`), сброс навешан только на общий пул (`store/db/facade.go:76`); пул деревьев закрывает напрямую (`store/treestore/pool.go:23-29`) | утечка записи кэша на каждое вытеснение дерева |
| пропущено: копия `message.service` на соединениях дерева не имеет `deleteGen` | `store/message/message.go:201-235`, копия в `on`; `message_crud.go:28-32` пишет в эту карту | копия годится для чтения, но удаление через неё в batch-транзакции — паника |
| §2 T6: барьер нужен в `resume/intake.go` | верно (`intake.go:246-249`; в дереве `UPDATE goose_db_version` меняет 0 строк), но `ModeResumable` при коммите пишет только stamp durable-запуска `rush batch` (`app/appbatch/cli.go:821`, `intake.go:315-325`) | барьер относится к части E2, а не к `rush run` |
| §1.1: `mcp_outputs` пишут инструменты MCP | `NewMCPOutputStore` в производстве не вызывается, `MCPOutputStore()` никто не реализует (`agent/coordinator_tools.go:428-431`) | переносить нечего |
| §4: R3-4 зависит только от R3-2 | requeue финализации идёт через очередь запусков (`batchcore/finalize/queue.go:106`), очередь в дереве отклоняется (`routed/refused.go`) | часть F зависит от R3-3 |

## 2. Читатели и писатели

### 2.1 `BatchStore` (`session/batch/sessionbatch`)

| Файл | Методы и строки |
|---|---|
| `batch_store.go` | `Reserve:208`, `ReserveIdentity:214`, `Project:366`, `Read:499`, `LiveRootsForHost:515`, `CreateControl:519`, `PendingControls:523`, `AnswerControl:527`, `DeleteRoot:531`, `RootOwner:540`, `BatchCLIIdentities:554`, `BatchCLIFind:571`, `BatchCLIGetNode:609`, `BatchCLIPollControl:613`, `BatchProbeLive:633`, `BatchDeliveryOneItemCompletion:764` |
| `batch_commit.go` | hook `:33`, `batchCommitSubmit`, `batchCommitProject:246` (`RootOwner:367`), `BatchBindChildSession:725` |
| `batch_control.go` | `BatchSettleDeadHostRoot:64`, `BatchRequestStop:99`, `BatchReadControl:143`, `BatchWaitControl:151`, `BatchPublishQuestion:296`, `BatchExportedAnswer:379`, `BatchConsumeChildAnswer:421`, `BatchResolveChildQuestions:570`, `BatchAcceptChildAnswerExact:748` |
| `batch_delivery_store.go` | `BatchDeliveryRootEnvelope:63`, `ElectInline:83`, `ElectStarted:95`, `BatchAnnounceStarted:111`, `BatchAnnounceInlineResult:155`, `BatchConsumeToolResult:227`, `BatchOwnerDeleteHistory:295`, `BatchHistoryReconcileDelivery:343`, `BatchDisposeLegacyBoundNotices:367`, `BatchSettleCLIWakeDebt:601`, `BatchCountJobsOlderThan:614`, `BatchPurgeJobsOlderThan:619` |
| `batch_history.go` | `BatchHistorySnapshot:61`, `RootViews:106`, `BatchResetOwnerHistory:197`, `BatchRerunReconcile:332`, `BatchStopOwners:531`, `BatchAnswerOwnerStop:593`, `BatchNextQuestionSequence:730`, `BatchPublishQuestionExact:771` |
| `batch_pull.go` | `BatchPullNotices:172`, `BatchRecoverRoot:572`, `BatchRecoverPass:604`, `RecoverHostsOnce:677`, `BatchAPIHeldQuestions:746` |
| `batch_reaction.go` | `BatchReaction*:186-556` (долг, реакция, попытки, `DebtOwners:266`, `SetWakeZeroForOwners:556`), `BatchRecoverDeadHost:658`, `BatchSweepDeadHosts:802`, `BatchRecoverOwnerScope:827` |
| `batch_retention.go` | `BatchCountExpired:29`, `BatchPurgeExpired:49,56`, `BatchRemoveFinishedRoot:175`, `BatchAPIRoots:267`, `BatchOwnsRows:296` |

### 2.2 Кто строит store и reader на общих соединениях (молча читают общее)

| Файл и строки | Часть |
|---|---|
| `app/appbatch/install.go:578` (store), `:602,631` (live reader), `:651` (timeout check-in) | A; check-in — R3-5 |
| `app/appbatch/cutover.go:70,86` (долг, живая работа); `:503,643,776` | A; остальное E |
| `app/appbatch/timeout_wake.go:56` (`RootOwner` для wake по завершению) | A |
| `app/app_lifecycle.go:187-191`, `app/app_run_async_wait.go:109,716` | A |
| `app/appbatch/cli.go:88,479`; `serve/cmd/admin/serverctl/queuecmd/{batch_cli.go:322,batch_questions.go:171,329}` | E2 |
| `app/appbatch/local_driver.go:261,322,330,389,482,509`; `local_questions.go:153,321,618` | E2 |
| `app/appbatch/maintenance.go:144,177,183,268` | вопросы — E1; recovery и handoff — R3-5 |
| `serve/cmd/sessions/{sesskit/facts.go:280-281,sesskit/reset.go:69-72,report/audit/sessions_batch_audit.go:44-46,report/batch/sessions_batch_act.go:86,110,143-144}` | R3-7/R3-8; `reset` уже отклоняется (`reset.go:53`) |
| `serve/server/ws/wsapi/rerun.go:23` | остаётся отклонением до R3-6 |

### 2.3 Свой SQL по `batch_*` мимо `BatchStore`

| Где (строки) | Что | Часть |
|---|---|---|
| `agent/runtime/batch/batchlife/batch_cutover_facts_node.go:308,416,490` (соединения: `:154,161,305,413,456,489,553,605`) | факты конца хода, долг, notices | A |
| `batchlife/held_question.go:234,487` (писатель `:435-556`) | held-вопросы | E1 |
| `session/batch/resume/{store.go:51-325,route.go:524,806,deadline.go:69-181,handoff.go:120-400,adopt.go:566-721,intake.go}` | вопросы, парковка, handoff, adopt | E1/E2 |
| `session/batch/portable/{adopt.go:85,control_project.go:510,expire.go:39-107,image.go:336-488}` | переносимое состояние | E2 |
| `session/batch/{findebt/finalization_debt.go:53,finalization_debt_settle.go:40-44,finfacts/finalization_facts_descendants.go:49-58}` | финализация | F |
| `session/service/components/sessguard/ancestors.go:32`; `session/service/session_update.go:541-545` | предки; удаление | A (в транзакции дерева); R3-6 |
| `store/db/{batch_logic_tx.go:196-212,batch_park_tx.go:63-77}` и `store/db/sql/batch_*.sql`, `messages.sql`, `async_hosts.sql` | вызываются с переданным handle | идут за вызывающим |
| `app/appbatch/{cli.go:181,cutover.go:570,673,854,local_driver.go:354,458-460,local_questions.go:286-443,maintenance.go:279-280}` | CLI, resume, вопросы | E1/E2 |
| `session/batch/sessionbatchread/batch_timeout_checkin.go:51-346` | таймер App | R3-5 |
| `serve/server/ws/wswork/batch_answer.go:174-175` (`db.New(a.DB())` также `batch.go:45,90`, `server/bridges_ws.go:602,633`) | web | E1; просмотр — R3-7 |
| `serve/cmd/admin/serverctl/queuecmd/batch_questions.go:232,252` | CLI-вопросы | E2 |
| `serve/cmd/sessions/{sesskit/delegation_evidence_query.go:21,31,report/audit/sessions_batch_audit.go:69,live/locks/sessions_purge.go:63,498,578,747}` | отчёты, purge | R3-6/R3-8 |

### 2.4 `files`, `read_files`, `session_drivers`, финализация

| Данные | Писатели и читатели | Часть |
|---|---|---|
| `files` | `store/history/file.go:64-205`; инструменты `agent/tools/fs/edit.go:234-322`, `write.go:250-255`; сборка `app/app.go:438` | B |
| `read_files` | `store/filetracker/service.go:39,50,83` (ошибка записи только логируется); сборка `app/app.go:455` | B |
| `session_drivers` | `session/state/sessionhosts/{host_store.go:169,session_driver.go:89-222}`; захват `app/appbatch/local_driver.go:285,406`, `drainctl/reaction_component.go:98-110,325` (для дерева сейчас отказ); чтение в финализации `finholds/finalization_facts_holds_host.go:58`; списки `app/app_accessors.go:630,719`, `serve/cmd/run/wtree/worktree_read.go:260` (деревья уже читает), очистка `session_driver.go:204` | D |
| `session_agent_*` | `session/batch/{finterm,findebt,finfacts,finholds}`, `sessguard/{admission,finalization_authority}.go`, `session/service/finalization_compat.go`, `batchcore/finalize/execution.go:256-294`, `app/appbatch/finalization_wiring.go:172`, `agent/batch_cli.go:811-823` | F |
| `batch_runner_checkpoints` | `sql/batch_commit.sql:10-30`, `batch_commit.go:129,360,595-609`, `batch_retention.go:151,254`, `resume/adopt.go:667-711` | A (запись), R3-5 (уборка), E2 (adopt) |

## 3. Что переезжает и что остаётся общим

| В дереве | В общем | В реестре |
|---|---|---|
| все `batch_*`, включая `batch_runner_checkpoints` (по строке на дерево), `files`, `read_files`, `session_drivers`, `session_agent_*` | `async_hosts`, `queue_tasks`, `session_permissions`, checkpoint переходов без корней и общих сессий | `session_index` и новая `root_index(root_id, tree_id)` |

### 3.1 Транзакции через файлы

| # | Операция | Порядок | Смерть между шагами **(вывод)** |
|---|---|---|---|
| X1 | `Submit` | `root_index` → транзакция дерева (узлы, notices, checkpoint) | лишняя запись индекса; чтение даст «не найдено», безвредно |
| X2 | переход с корнями из нескольких деревьев и общего | по транзакции на файл, по порядку id дерева | часть корней продвинута, часть нет; Runner в fault. Корни прерываются recovery по отдельности; до R3-5 это делает только следующий запуск своей сессии |
| X3 | переход без корней | только общее | как сегодня |
| X4 | дочерняя сессия | индекс → строка в дереве родителя (`session_inject.go:788-812`) | лишняя запись; повтор того же id заменит |
| X5 | stamped-резерв (часть E2) | `FenceOlderWritersSQL` в общем → транзакция дерева | барьер без данных: старые сборки не открывают каталог, данные целы. Обратный порядок недопустим |
| X6 | `HostStore.Close` → `DeleteAsyncHostIfNoNodes` | общее не видит узлы деревьев | строка хоста удаляется при живых узлах. Recovery идёт по `batch_nodes.host_id` и lock-файлу, исправление — R3-5 |
| X7 | массовые вопросы, долги, `SetWakeZero`, `DebtOwners` по списку id | разбить по деревьям | атомарность между деревьями не нужна; повтор следующим проходом |

Доставка, реакция, привязка ребёнка и сообщения лежат в одном файле с узлами и остаются атомарными.

## 4. Шов

- **Обёртка, а не правка `sessionbatch`.** Там нет места: `batch_reaction.go` 880, `batch_store.go` и `batch_pull.go` 879, `batch_commit.go` 878 строк, каталог на ratchet (49 файлов).
- В `session/service/routed` (сегодня 5 исходников из 10, 6 файлов из 21) — новые `batch.go`, `batch_commit.go`, `batch_live.go`. Тип встраивает `*sessionbatch.BatchStore` и переопределяет методы по образцу `routed.Service`: `Route` → `NewBatchStoreWithReader(tree…)` → вызов → `release`.
- Псевдонимы `session.BatchStore`, `session.BatchLiveReader` и конструкторы (`session/session_notice_store.go:75-171`) переключаются на обёртку, поэтому сигнатуры потребителей не меняются. Без переключателя это прозрачный проход.
- `TreeStore` берётся у `routed.Service` (из `App.Sessions`): `app/app.go` (879 строк) не растёт.
- **Commit hook** группирует `Changed`, `Notices`, `Logic`, `Park` по дереву корня и зовёт для каждой группы существующий `batchCommitTransition` (экспортировать переименованием, строк не добавляя) с тем же `Sequence`; флаг `closing` хранит обёртка. Ветка `Submit` маршрутизируется по `OwnerFor(spec)`.
- Для группы дерева identity строится без привязки финализации. Это безопасно, пока `BindAgentFinalization` для дерева отклоняется (до F).
- Одна операция — одна аренда дерева; сообщения берут те же handles, а не вторую аренду. Иначе при занятом пуле возможна взаимная блокировка.
- Тест-перечень: каждый экспортированный метод `BatchStore` и `BatchLiveReader` отнесён к «маршрут по owner / по root / по списку / общее / отказ». Новый метод без записи роняет тест.

## 5. Части по порядку

A → B → C → D → E1 → E2 → F. При выключенном переключателе ни одна часть ничего не меняет. Все e2e идут через бинарь `rush`, без заготовок данных, пишутся первыми и должны падать. Заменён только провайдер модели (локальный HTTP-сервер, как `layoutModel` в `project_store_e2e_test.go:219-270`): он не входит в проверяемый путь.

Места для тестов в `clie2etest` нет (21 файл из 21, `project_store_e2e_test.go` — 817 строк). Часть A заводит `serve/cmd/cli/treee2etest` (у `cli` станет 5 дочерних каталогов кода из 10) и выносит помощники запуска и модель в `cmdtest` (7 исходников из 10).

### A. Один настоящий инструмент: `run_command`

- **Что:** шов §4 для методов по owner и root; `root_index`; `Project` по деревьям; batch-транзакции с сообщениями дерева; факты конца хода; recovery своей сессии (`BatchRecoverOwnerScope`); в `RefuseTreeTools` (`toolwrap/tool_decorators.go:395-417`) — список разрешённых из одного `run_command`. Мост CLI-провайдеров (`clipmcp/mcpserver.go:187-199`) отклоняет всё, как сейчас.
- **Файлы:** новые в `session/service/routed`; `session/session_notice_store.go`; `sessionbatch/batch_commit.go` (переименование); новая миграция в `store/treestore/registry_migrations` и `rootindex.go`; `store/treestore/pool.go` + экспорт сброса кэша в `store/db/pda_batch_prepare.go`; `store/message/message.go` (`OnHandles`, общий `deleteGen` указателем), `message_crud.go`; `app/appbatch/{install,cutover,timeout_wake}.go`; `app/app_lifecycle.go`, `app_run_async_wait.go`; `batchlife/batch_cutover_facts_node.go` (647 строк, место есть); `toolwrap/tool_decorators.go`; тесты и `cmdtest`.
- **e2e 1:** `rush run --session t` под переключателем; модель вызывает `run_command`, получает вывод и отвечает им. `batch_nodes` есть в `tree.db`; в общем по этой сессии нет строк ни в одной `batch_*`, ни в `messages`; `sessions show t --with-messages` показывает результат. Второй `rush run --session t` с новым вызовом тоже проходит. Сегодня: отказ инструмента.
- **e2e 2:** команда дольше окна ожидания (режим вызова, `agent/batch_runtime.go:495-499`): результат приходит только через notices и факты. Ловит забытое чтение из общего. **Не проверено:** настраивается ли окно через публичный вход.
- **Пока отклоняется:** остальные инструменты, `rush batch`, вопросы, делегирование.
- **Не работает до R3-5:** timeout `wake_only` и периодический recovery деревьев.
- **Проверка Cutting Rules.** (а) Кроме §2.2-2.3 `batch_*` никто не читает; читатели web/CLI не переведены и для дерева показывают пусто (R3-7). (б) Порт, 11 членов: `treestore.{Reserving, Route, RouteRead, Resolve, RootTree (новый), AddRoot (новый), ReadTrees}`, `sessionbatch.{NewBatchStoreWithReader, BatchCommitTransition}`, `message.OnHandles`, `db.PdaBatchDrop`. (в) Место есть, см. выше; `treestore` 7 исходников из 10. (г) Это маршрутизация, не вынос: файлы из корней не уходят.

### B. `files`, `read_files`: `write`, `edit`, `view`, поиск

- **Что:** маршрут `history.Service` и `filetracker.Service` по `sessionID`; `ls`, `glob`, `grep`, `todos` добавляются в список разрешённых. `bash` — нет (решение 6).
- **Файлы:** новые `store/history/routed.go`, `store/filetracker/routed.go`; `app/app.go:438,455` (правка на месте); `toolwrap/tool_decorators.go`.
- **e2e:** `write`, затем в следующем `rush run --continue` `edit` того же файла (требует `read_files` из дерева); `files`, `read_files` только в дереве.
- **Проверка:** (а) вне сервисов таблицы читает только purge (R3-6). (б) Порт: `Store.{Route, RouteRead}`; `Get`/`Delete` по id файла без производственных вызовов — отказ. (в) `store/history` 2 файла, `store/filetracker` 3.

### C. Управление batch и два дерева на одном Runner

- **Что:** модельные `batch`, `wait`, `stop`, `status`, `output`; model control (`install.go:418`, получает `factory.Writer`); control pump.
- **Файлы:** `routed/batch*.go`, `batchcore/modelcontrol/*`, `app/appbatch/install.go`, `toolwrap`; `agent/batch_model_tools.go` (878) не растить.
- **e2e:** `rush serve`, две сессии одновременно, каждая batch из 12 команд. Предел 16 (`install.go:620`) заставляет завершение в одном дереве запускать узлы другого — настоящий переход через два файла. Обе получают все результаты; строки узлов в разных `tree.db`; в общем их нет. Команды ждут файла-сигнала, чтобы batch гарантированно пересеклись.
- **Проверка:** (а) web-остановка и просмотр (`wswork/batch.go`, `bridges_ws.go`) для дерева дают «не найдено» до R3-7. (б) Порт тот же, что в A. (в) `modelcontrol` 9 файлов.

### D. Делегирование и драйверы

- **Что:** `CreateTaskSession*` в дерево родителя; `BatchBindChildSession`; роли, depth, контракты ребёнка; `session_drivers` в дереве (снять отказ `treeMarkers`); списки драйверов обходят деревья; автоматический reviewer (`app_run_reviewer_outcome.go:289`).
- **Файлы:** `routed/{refused,writes}.go`, `session/state/sessionhosts`, `drainctl/reaction_component.go`, `app/app_accessors.go`, `toolwrap`.
- **e2e:** `rush run` с `DELEGATE` в новой сессии: ребёнок вызывает `run_command`, родитель получает отчёт; строки обоих только в дереве. Пока ребёнок работает, второй процесс получает отказ удаления его worktree.
- **Проверка:** (а) `session_drivers` читает финализация (F, там отказ привязки). (б) Порт: `Route`, `RouteRead`, `AddChild`, `ReadTrees`. (в) `sessionhosts` 14 файлов, новых не нужно.

### E1. Вопросы и парковка

- **Что:** `ask` из дочерних агентов, held- и exact-ответы, `parkReaders` (`install.go:825`), web-ответ, срок вопросов в maintenance (обход деревьев — без него вопрос в дереве не истекает).
- **Файлы:** `routed/`, `batchlife/held_question.go` (875: только замена соединения), `app/appbatch/{install,maintenance}.go`, `wswork/batch_answer.go`, `agent/coordinator_agent_control.go`.
- **e2e:** сценарии `run_question_process_test.go` и `web_question_process_test.go` под переключателем; вопрос и ответ только в дереве.
- **Проверка:** (а) `resume.*` берут `*sql.DB` и остаются как есть: соединение выбирает вызывающий по owner или `root_id`. (б) Порт: `Route`, `RootTree`, `ReadTrees`. (в) `batchlife` 9 исходников из 10, новых не нужно. Если вызывающих с прямым соединением окажется больше 12, часть делится на web и CLI.

### E2. `rush batch`, API batches, handoff и adopt

- **Что:** убрать `SharedRoot` (`app/appbatch/cli.go:104`, `rest/apibatch/service.go:179`) и `RequireShared` (`cli.go:114`); `BatchCLIIdentities`/`BatchCLIFind` обходят деревья; resume, handoff, adopt, portable; барьер X5. Тест `TestStoreTreeDataBatchOwnerStaysShared` меняется на обратный.
- **Файлы:** `app/appbatch/{cli,cutover,local_driver,local_questions}.go` (843-877: только замены), `queuecmd/{batch_cli,batch_questions}.go`, `rest/apibatch/service.go`, `routed/`.
- **e2e:** `rush batch run` с вопросом → `batch answer` → `batch resume`, три процесса; строки только в `tree.db`; в общем стоит маркер барьера.
- **Проверка:** (а) `rush batch` по root id использует `root_index`; поиск по префиксу обходит деревья. (б) Порт: `Route`, `RootTree`, `ReadTrees`, `FenceOlderWritersSQL`. (в) Новых файлов в `appbatch` (10 исходников из 10) не заводить.

### F. Финализация в дереве (после R3-3)

- **Что:** authority хранит id дерева, `finalizationIdentity` и `AgentFinalizationIdentity`, а соединения берёт на время операции. Сравнения `*sql.DB` и `*service` (`finalization_compat.go:77,205-213,359,379-383`, `admission.go:92,127`, `finalization_authority.go:465,547`) заменяются сравнением дерева и `finalizationIdentity`. Аренда на весь ход не держится. Terminal gate и компонент финализации получают выбор соединения по сессии.
- **Файлы:** `session/service/finalization_compat.go` (875, в каталоге нельзя добавить файл: логика уходит в `components/sessguard`), `sessguard/*`, `batchcore/finalize/execution.go`, `app/appbatch/finalization_wiring.go`, `routed/`.
- **e2e:** `options.finalization.enabled: true`, `rush run` с делегированием в дереве: финальный ответ после печати записи, записи только в дереве. Дополнительно (не вместо e2e) unit-тест с пулом на один handle: authority переживает вытеснение.
- **Проверка:** перед запуском перечислить порт по именам; если больше 12 или `finalization_compat.go` не уменьшается — не запускать, а вернуть в backlog переделки.

## 6. Самое рискованное

1. **Молчаливое чтение общего.** Забытый конструктор или запрос (§2.2-2.3) не падает: в общем «нет работы и нет долга», `rush run` завершается раньше или теряет результат. Защита: переключение псевдонима типа (один конструктор), тест-перечень, e2e 2 части A. Проверка «в общем нет строк» чтения не ловит.
2. **Fault общего Runner из-за одного дерева.** Ошибка файла или ожидание свободного handle (`pool.go`, лимит 32) входит в `CommitTimeout` и останавливает batch всех сессий процесса.
3. **Права финализации** (F): ошибка в идентичности либо ломает все ходы, либо пропускает чужую authority.

## 7. Открытые решения

| # | Вопрос | Варианты | Рекомендация |
|---|---|---|---|
| 1 | Где маршрутизировать batch | (а) обёртка в `routed` и переключение псевдонима; (б) правка каждого метода `sessionbatch`; (в) соединения в `context` | (а): (б) не помещается в лимиты, (в) молча падает в общее |
| 2 | Как по `root_id` найти дерево | (а) таблица `root_index` в реестре; (б) обход деревьев; (в) кодировать дерево в id корня | (а): нужна на каждом коммите; (в) меняет формат id |
| 3 | Ошибка на втором дереве одного перехода | (а) fault, как сегодня; recovery по корням; (б) повтор внутри hook с пропуском деревьев, чей checkpoint уже записан | (а): повтора сейчас нет и для одной базы |
| 4 | Инструменты до конца R3-4 | (а) список разрешённых растёт по частям; (б) разрешить всё сразу | (а): отказ виден модели, запись мимо — нет |
| 5 | Права финализации | (а) id дерева, соединения на операцию; (б) аренда на весь ход; (в) закрепить дерево в пуле | (а): (б) и (в) упираются в 32 handle |
| 6 | `bash` в дереве | (а) отклонять до R3-3; (б) разрешить только foreground | (а): фоновые задания и wake пишут `session_notices`/расписания, это R3-3 |
| 7 | Порядок с R3-3 | (а) A-E2 сейчас, F после R3-3; (б) весь R3-4 после R3-3 | (а) |
| 8 | Барьер старых сборок в E2 | (а) как решено в карте: в общем перед записью в дерево; (б) отложить до R3-9 | (а): дёшево и не противоречит §7 карты; цена — каталог с включённым переключателем закрывается для старых сборок раньше |

## 8. Принятые решения (2026-12-23)

Решил оркестратор по поручению оператора «решать самому»; варианты и доводы — в §7.

1. Решения 1–8: вариант (а).
2. e2e 2 части A заменён на тест «процесс убит посреди команды»: у `run_command` нет окна ожидания (он всегда синхронный). Доставка результата через notices проверяется в части C, где модельный `batch` даёт отсоединённый путь.
